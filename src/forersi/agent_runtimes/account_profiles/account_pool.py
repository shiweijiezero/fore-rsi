# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Atomic multi-account ordered pool, waterfall quota drain, and SQLite WAL seat leases."""

from __future__ import annotations

import atexit
import json
import math
import os
import re
import socket
import sqlite3
import time
import zlib
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Literal

from forersi.agent_runtimes.isolation import PAYG_API_KEY_ENV_VARS
from forersi.config import WorkflowConfig
from forersi.workflow_runtimes.exploration_pool.task_state import normalize_budget_harness_key

from .adapters import HARNESS_ORDER, short_harness_name
from .profile_store import (
    ISOLATED_PROFILE_HARNESSES,
    SIGNED_OUT_PROFILE_ID,
    SavedAccountProfile,
    active_account_profile_id,
    active_account_profile_stamp,
    list_account_profiles,
    read_stat_cached_json,
)
from .quota_ledger import (
    ProfileRunwayAssessment,
    active_profile_weighted_loads,
    evaluate_profile_runway_slack,
    is_profile_quota_healthy,
    normalize_quota_model_key,
    seat_load_weight,
)
from .session_keys import (
    SESSION_API_KEYS_FILENAME,
    CredentialMode,
    candidate_session_harness_dirs,
    configure_session_oauth_mode,
    describe_session_auth,
    infer_enclosing_session_dir,
    match_seat_assignment,
    mutate_locked_private_json,
    normalize_member_base_seat,
    session_harness_dir,
)
from .state_store import (
    account_state_db_path,
    account_state_version,
    clear_pid_occupancy,
    clear_session_occupancy,
    delete_named_pool,
    fetch_one,
    get_live_occupancy_loads_in_tx,
    get_named_pools,
    get_session_pool_rows,
    get_session_seat_leases,
    has_explicit_session_oauth_policy,
    immediate_account_tx,
    prune_dead_occupancy_in_tx,
    read_session_seat_leases_in_tx,
    refresh_pid_heartbeats,
    upsert_named_pool,
    upsert_seat_lease_in_tx,
    upsert_session_pool_row_in_tx,
)

__all__ = [
    "apply_cli_session_account_pools",
    "apply_cli_session_account_profiles",
    "bind_member_session_oauth_lease",
    "delete_named_account_pool",
    "describe_session_oauth_pool",
    "effective_account_concurrency_cap",
    "export_session_account_pool_specs",
    "export_session_account_profile_specs",
    "failover_member_oauth_profile",
    "has_healthy_session_oauth_profile",
    "has_pending_seat_assignment_switch",
    "list_named_account_pools",
    "list_session_enabled_profiles",
    "ordered_session_oauth_profiles_for_auth",
    "parse_cli_account_pool_specs",
    "parse_cli_account_profile_specs",
    "probe_session_oauth_pool_login",
    "reconcile_seat_oauth_lease_after_turn",
    "refresh_process_oauth_lease_heartbeats",
    "release_member_session_oauth_lease",
    "resolve_member_session_oauth_profile_id",
    "save_named_account_pool",
    "seed_child_session_oauth_profiles",
    "select_ephemeral_session_oauth_profile",
    "session_oauth_state_signature",
    "set_session_account_concurrency_cap",
    "unlink_process_oauth_leases",
    "unlink_session_process_oauth_leases",
    "validate_cli_account_pool_specs",
    "validate_cli_account_profile_specs",
]

SHORT_HARNESS = {harness: short_harness_name(harness) for harness in HARNESS_ORDER}
_MAX_SIBLING_COUPLED_SCAN = 128
_SPEC_HARNESS_ALIASES = {
    "agy": "antigravity",
    "antigravity": "antigravity",
    "codex": "codex",
    "claude": "claude",
    "claude_code": "claude",
    "pi": "pi",
}
_POOL_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


@dataclass(frozen=True, slots=True)
class _SeatProfileLease:
    profile_id: str
    model_key: str = "*"
    pinned_at: float = 0.0
    fingerprint: str = ""
    organization_id: str = ""
    lease_state: Literal["active", "quota_exhausted"] = "active"
    anchor_long_reset_at: int | None = None
    last_turn_at: float | None = None


@dataclass(frozen=True, slots=True)
class SessionOAuthPoolSnapshot:
    harness: str
    restrict_profiles: bool
    configured_profile_ids: tuple[str, ...]
    enabled_profiles: tuple[SavedAccountProfile, ...]
    assignments: dict[str, str]
    seat_leases: dict[str, _SeatProfileLease]
    pool_order: tuple[str, ...] = ()
    explicit_all: bool = False
    profile_pool_ranks: dict[str, int] | None = None
    updated_at: float = 0.0
    pool_configured_at: float = 0.0

    @property
    def pool_name(self) -> str | None:
        if not self.pool_order:
            return None
        return self.pool_order[0] if len(self.pool_order) == 1 else ",".join(self.pool_order)


# -------------------------------------------------------------------------
# Named ordered account pools (`named_pools`) & concurrency cap
# -------------------------------------------------------------------------


def list_named_account_pools(
    harness_key: str, *, home: Path | None = None
) -> tuple[dict[str, tuple[str, ...]], str | None]:
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return ({}, None)
    pools, default_pool, _ = get_named_pools(normalized, home=home)
    return (pools, default_pool)


def save_named_account_pool(
    harness_key: str,
    pool_name: str,
    profile_ids: Sequence[str],
    *,
    set_default: bool = False,
    home: Path | None = None,
) -> tuple[dict[str, tuple[str, ...]], str | None]:
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        raise ValueError(f"Unsupported harness {harness_key!r}.")
    clean_name = pool_name.strip()
    if not clean_name or clean_name.lower() == "all" or not _POOL_NAME_RE.match(clean_name):
        raise ValueError(
            f"Invalid pool name {pool_name!r}; use 1-64 ASCII letters, digits, '.', '_', or '-' (excluding 'all')."
        )
    saved = list_account_profiles(normalized, home=home)
    resolved_ids: list[str] = []
    for token in profile_ids:
        matched = _match_profile(saved, token)
        if matched is None:
            raise ValueError(f"Unknown {normalized} account profile {token!r}.")
        if matched.profile_id not in resolved_ids:
            resolved_ids.append(matched.profile_id)
    if not resolved_ids:
        raise ValueError("A named account pool must include at least one saved account profile.")
    upsert_named_pool(normalized, clean_name, resolved_ids, set_default=set_default, home=home)
    return list_named_account_pools(normalized, home=home)


def delete_named_account_pool(
    harness_key: str, pool_name: str, *, home: Path | None = None
) -> tuple[dict[str, tuple[str, ...]], str | None]:
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return ({}, None)
    if clean_name := pool_name.strip():
        delete_named_pool(normalized, clean_name, home=home)
    return list_named_account_pools(normalized, home=home)


def _candidate_workflow_roots(session_directory: Path | None) -> list[Path]:
    if session_directory is None:
        return []
    return list(
        dict.fromkeys(
            d.parent.parent.parent
            for d in candidate_session_harness_dirs("antigravity", session_directory)
        )
    )


def _effective_concurrency_cap_limit(session_directory: Path | None) -> float:
    """Return numeric concurrency cap limit (`math.inf` when `account_concurrency_cap == 'unlimited'`)."""
    for root in _candidate_workflow_roots(session_directory):
        record = read_stat_cached_json(
            root / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        )
        if isinstance(record, Mapping):
            raw_cap = record.get("account_concurrency_cap")
            if isinstance(raw_cap, str) and raw_cap.strip().lower() == "unlimited":
                return math.inf
            if isinstance(raw_cap, int) and not isinstance(raw_cap, bool) and raw_cap >= 1:
                return float(raw_cap)
    return float(WorkflowConfig.DEFAULT_ACCOUNT_CONCURRENCY_CAP)


def effective_account_concurrency_cap(session_directory: Path | None) -> int:
    """Return the active per-account weighted concurrency cap (default 64) for `session_directory`."""
    limit = _effective_concurrency_cap_limit(session_directory)
    if not math.isfinite(limit):
        return 1_000_000
    return max(1, int(limit))


def set_session_account_concurrency_cap(
    session_directory: Path, cap: int, *, sync_coupled_sessions: bool = True
) -> int:
    if type(cap) is not int or cap < 1:
        raise ValueError("--account-concurrency-cap must be at least 1.")
    targets = (
        coupled_session_dirs(owning_session_dir("antigravity", session_directory))
        if sync_coupled_sessions
        else (session_directory.expanduser().resolve(),)
    )
    for target_dir in targets:
        record_path = (
            target_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        )
        if record_path.is_file():
            with (
                suppress(OSError, TimeoutError),
                mutate_locked_private_json(record_path) as payload,
            ):
                payload["account_concurrency_cap"] = cap
    return cap


# -------------------------------------------------------------------------
# Cross-session occupancy heartbeats & immediate retirement release
# -------------------------------------------------------------------------


def refresh_process_oauth_lease_heartbeats(
    session_directory: Path | None = None, *, home: Path | None = None, now: float | None = None
) -> int:
    return refresh_pid_heartbeats(session_root=session_directory, now=now, home=home)


def unlink_process_oauth_leases(
    session_directory: Path | None = None, *, home: Path | None = None
) -> int:
    return clear_pid_occupancy(session_root=session_directory, home=home)


def unlink_session_process_oauth_leases(
    session_directory: Path, *, pids: Collection[int] = (), home: Path | None = None
) -> int:
    return clear_pid_occupancy(session_root=session_directory, home=home) + clear_session_occupancy(
        session_directory, pids=pids, home=home
    )


atexit.register(unlink_process_oauth_leases)


def release_member_session_oauth_lease(
    harness_key: str,
    workflow_directory: Path | None,
    workgroup_name: str,
    agent_name: str,
    *,
    keep_exhausted_lease: bool = False,
    home: Path | None = None,
) -> None:
    normalized = normalize_budget_harness_key(harness_key)
    if (
        normalized not in ISOLATED_PROFILE_HARNESSES
        or workflow_directory is None
        or not account_state_db_path(home).is_file()
    ):
        return
    resolved_dir = str(workflow_directory.expanduser().resolve())
    _, _, _, base_full = normalize_member_base_seat(workgroup_name, agent_name)
    with immediate_account_tx(home=home) as conn:
        if keep_exhausted_lease:
            conn.execute(
                "UPDATE seat_leases SET lease_state = 'quota_exhausted', pid = 0, heartbeat_at = 0.0 "
                "WHERE harness = ? AND session_dir = ? AND seat = ?",
                (normalized, resolved_dir, base_full),
            )
        else:
            conn.execute(
                "DELETE FROM seat_leases WHERE harness = ? AND session_dir = ? AND seat = ?",
                (normalized, resolved_dir, base_full),
            )


# -------------------------------------------------------------------------
# Pool discovery, read-only queries, functional ranking & atomic lease lifecycle
# -------------------------------------------------------------------------


def _expand_named_pools(
    pool_order: Sequence[str],
    named_pools: Mapping[str, tuple[str, ...]],
    by_id: Mapping[str, SavedAccountProfile],
) -> tuple[tuple[str, ...], tuple[SavedAccountProfile, ...], dict[str, int]]:
    ordered_ids: list[str] = []
    enabled: list[SavedAccountProfile] = []
    ranks: dict[str, int] = {}
    for pool_idx, pool_name in enumerate(pool_order):
        for pid in named_pools.get(pool_name, ()):
            if pid not in ranks:
                ordered_ids.append(pid)
                ranks[pid] = pool_idx
                if pid in by_id:
                    enabled.append(by_id[pid])
    return (tuple(ordered_ids), tuple(enabled), ranks)


def _rows_to_leases(rows: Sequence[Mapping[str, object]]) -> dict[str, _SeatProfileLease]:
    leases: dict[str, _SeatProfileLease] = {}
    for row in rows:
        seat_key = str(row.get("seat") or "").strip().lower()
        profile_id = str(row.get("profile_id") or "").strip()
        if not seat_key or not profile_id:
            continue
        anchor_raw = row.get("anchor_long_reset_at")
        leases[seat_key] = _SeatProfileLease(
            profile_id=profile_id,
            model_key=str(row.get("model_key") or "*"),
            pinned_at=opt_float(row.get("pinned_at")) or 0.0,
            fingerprint=str(row.get("fingerprint") or ""),
            organization_id=str(row.get("organization_id") or ""),
            lease_state=(
                "quota_exhausted"
                if str(row.get("lease_state") or "") == "quota_exhausted"
                else "active"
            ),
            anchor_long_reset_at=(
                int(anchor_raw)
                if isinstance(anchor_raw, int) and not isinstance(anchor_raw, bool)
                else None
            ),
            last_turn_at=opt_float(row.get("last_turn_at")),
        )
    return leases


def _decode_pool_row(
    row: Mapping[str, object] | None,
) -> tuple[bool, tuple[str, ...], list[str] | None, dict[str, str], float, float]:
    if row is None:
        return (False, (), None, {}, 0.0, 0.0)
    pool_order: tuple[str, ...] = ()
    if isinstance(raw_order := row.get("pool_order_json"), str) and raw_order:
        with suppress(json.JSONDecodeError):
            if parsed := _parse_str_list(json.loads(raw_order)):
                pool_order = tuple(dict.fromkeys(parsed))
    enabled_ids: list[str] | None = None
    if isinstance(raw_enabled := row.get("enabled_profiles_json"), str):
        with suppress(json.JSONDecodeError):
            enabled_ids = _parse_str_list(json.loads(raw_enabled))
    assignments: dict[str, str] = {}
    if isinstance(raw_assign := row.get("assignments_json"), str) and raw_assign:
        with suppress(json.JSONDecodeError):
            if isinstance(parsed_map := json.loads(raw_assign), Mapping):
                assignments = {
                    k: v
                    for raw_k, raw_v in parsed_map.items()
                    if isinstance(raw_k, str)
                    and isinstance(raw_v, str)
                    and (k := raw_k.strip().lower())
                    and (v := raw_v.strip())
                }
    return (
        bool(row.get("explicit_all")),
        pool_order,
        enabled_ids,
        assignments,
        opt_float(row.get("updated_at")) or 0.0,
        opt_float(row.get("pool_configured_at")) or 0.0,
    )


def _locate_pool_rows(
    normalized: str, session_directory: Path, *, home: Path | None = None
) -> tuple[Mapping[str, object] | None, Mapping[str, object] | None, dict[str, _SeatProfileLease]]:
    candidate_dirs = [
        d.parent.parent.parent
        for d in candidate_session_harness_dirs(normalized, session_directory)
    ]
    if not candidate_dirs:
        return (None, None, {})
    rows_by_dir = get_session_pool_rows(normalized, candidate_dirs, home=home)
    primary_key = str(candidate_dirs[0].expanduser().resolve())
    enclosing_key = str(_enclosing_session_dir(session_directory).expanduser().resolve())
    raw_assignments = rows_by_dir.get(enclosing_key)
    if (
        (raw_assignments is None or raw_assignments.get("assignments_json") in (None, "", "{}"))
        and primary_key != enclosing_key
        and (primary_row := rows_by_dir.get(primary_key)) is not None
        and primary_row.get("assignments_json") not in (None, "", "{}")
    ):
        raw_assignments = primary_row

    ordered_docs = [
        rows_by_dir[k]
        for d in candidate_dirs
        if (k := str(d.expanduser().resolve())) in rows_by_dir
    ]
    policy_docs = [
        (idx, doc)
        for idx, doc in enumerate(ordered_docs)
        if doc.get("explicit_all")
        or doc.get("pool_order_json") not in (None, "", "[]")
        or doc.get("enabled_profiles_json") is not None
    ]
    raw_policy = (
        max(
            policy_docs,
            key=lambda item: (opt_float(item[1].get("pool_configured_at")) or 0.0, item[0]),
        )[1]
        if policy_docs
        else (ordered_docs[-1] if ordered_docs else None)
    )
    leases = _rows_to_leases(get_session_seat_leases(normalized, candidate_dirs[0], home=home))
    return (raw_policy, raw_assignments, leases)


def describe_session_oauth_pool(
    harness_key: str,
    session_directory: Path | None = None,
    *,
    home: Path | None = None,
    now: float | None = None,
    saved_profiles_override: Sequence[SavedAccountProfile] | None = None,
) -> SessionOAuthPoolSnapshot:
    """Resolve the effective session OAuth pool snapshot across orthogonal routing fields."""
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return SessionOAuthPoolSnapshot(normalized, False, (), (), {}, {})
    saved = (
        tuple(saved_profiles_override)
        if saved_profiles_override is not None
        else list_account_profiles(normalized, home=home, now=now)
    )
    by_id = {p.profile_id: p for p in saved}
    named_pools, default_pool, pools_updated_at = get_named_pools(normalized, home=home)
    raw_policy, raw_assignments, seat_leases = (
        _locate_pool_rows(normalized, session_directory, home=home)
        if session_directory is not None
        else (None, None, {})
    )
    explicit_all, pool_order, enabled_ids, _, policy_updated, pool_configured_at = _decode_pool_row(
        raw_policy
    )
    _, _, _, assignments, assign_updated, _ = _decode_pool_row(raw_assignments)
    updated_at = max(policy_updated, assign_updated)
    all_ids = tuple(p.profile_id for p in saved)

    restrict = False
    configured_ids = all_ids
    enabled_profiles = saved
    eff_order: tuple[str, ...] = ()
    ranks = {pid: 0 for pid in all_ids}

    if explicit_all:
        pass  # Explicit `<harness>:all` always enables all saved profiles and skips `default_pool`.
    elif pool_order and (exp := _expand_named_pools(pool_order, named_pools, by_id))[0]:
        restrict, configured_ids, enabled_profiles, eff_order, ranks = (
            True,
            exp[0],
            exp[1],
            pool_order,
            exp[2],
        )
        updated_at, pool_configured_at = (
            max(updated_at, pools_updated_at),
            max(pool_configured_at, pools_updated_at),
        )
    elif enabled_ids is not None:
        restrict = True
        configured_ids = tuple(enabled_ids)
        enabled_profiles = tuple(by_id[pid] for pid in enabled_ids if pid in by_id)
        eff_order = pool_order
        ranks = {pid: 0 for pid in enabled_ids}
    elif default_pool is not None and default_pool in named_pools:
        exp_ids, exp_profiles, exp_ranks = _expand_named_pools((default_pool,), named_pools, by_id)
        if exp_profiles:
            restrict, configured_ids, enabled_profiles, eff_order, ranks = (
                True,
                exp_ids,
                exp_profiles,
                (default_pool,),
                exp_ranks,
            )
            updated_at, pool_configured_at = (
                max(updated_at, pools_updated_at),
                max(pool_configured_at, pools_updated_at),
            )

    return SessionOAuthPoolSnapshot(
        harness=normalized,
        restrict_profiles=restrict,
        configured_profile_ids=configured_ids,
        enabled_profiles=enabled_profiles,
        assignments=assignments,
        seat_leases=seat_leases,
        pool_order=eff_order,
        explicit_all=explicit_all,
        profile_pool_ranks=ranks,
        updated_at=updated_at,
        pool_configured_at=pool_configured_at,
    )


def list_session_enabled_profiles(
    harness_key: str,
    session_directory: Path | None = None,
    *,
    home: Path | None = None,
    now: float | None = None,
) -> tuple[SavedAccountProfile, ...]:
    return describe_session_oauth_pool(
        harness_key, session_directory, home=home, now=now
    ).enabled_profiles


def has_healthy_session_oauth_profile(
    harness_key: str,
    session_directory: Path | None = None,
    *,
    model: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> bool:
    normalized = normalize_budget_harness_key(harness_key)
    pool = describe_session_oauth_pool(normalized, session_directory, home=home, now=now)
    return any(
        is_profile_quota_healthy(normalized, p, model=model, home=home, now=now)
        for p in pool.enabled_profiles
    )


def ordered_session_oauth_profiles_for_auth(
    harness_key: str,
    session_directory: Path | None,
    *,
    model: str | None = None,
    home: Path | None = None,
) -> tuple[tuple[SavedAccountProfile, ...], bool]:
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return ((), False)
    pool = describe_session_oauth_pool(normalized, session_directory, home=home)
    if not pool.enabled_profiles:
        return ((), pool.restrict_profiles)
    healthy = [
        p
        for p in pool.enabled_profiles
        if is_profile_quota_healthy(normalized, p, model=model, home=home)
    ]
    exhausted = [p for p in pool.enabled_profiles if p not in healthy]
    return (tuple([*healthy, *exhausted]), pool.restrict_profiles)


async def probe_session_oauth_pool_login(
    harness_key: str,
    session_directory: Path | None,
    *,
    model: str | None,
    probe_profile: Callable[[str | None], Awaitable[bool]],
) -> bool:
    profiles, restricted = ordered_session_oauth_profiles_for_auth(
        harness_key, session_directory, model=model
    )
    if not profiles:
        return False if restricted else await probe_profile(None)
    for profile in profiles:
        if await probe_profile(profile.profile_id):
            return True
    return False


def _rank_candidates(
    normalized: str,
    candidates: Sequence[SavedAccountProfile],
    *,
    model: str | None,
    loads: Mapping[str, float],
    pool_ranks: Mapping[str, int],
    seat_weight: float,
    concurrency_cap: float,
    home: Path | None,
    now: float,
    exclude_burst_cooling: bool = False,
) -> list[ProfileRunwayAssessment]:
    """Deterministic drain ranking: non-cooling healthy first, cap spillover, `pool_order`, waterfall deadline."""
    assessed = [
        item
        for profile in candidates
        if (
            item := evaluate_profile_runway_slack(
                normalized,
                profile,
                model=model,
                active_seat_count=loads.get(profile.profile_id, 0.0),
                home=home,
                now=now,
            )
        )
        is not None
        and (not exclude_burst_cooling or item.burst_cooldown_until is None)
    ]
    if not assessed:
        return []
    unlimited = not math.isfinite(concurrency_cap) or concurrency_cap <= 0.0
    cap = math.inf if unlimited else max(1.0, float(concurrency_cap))
    weight = max(0.0, float(seat_weight))
    order_index = {item.profile.profile_id: idx for idx, item in enumerate(assessed)}

    def sort_key(item: ProfileRunwayAssessment) -> tuple[object, ...]:
        pid = item.profile.profile_id
        projected = max(0.0, item.active_seat_count) + weight
        over_cap = 0 if (unlimited or projected <= cap + 1e-9) else 1
        overflow_tier = (
            0 if (unlimited or over_cap == 0) else int(max(0.0, projected - 1e-9) // cap)
        )
        deadline = (
            item.effective_deadline_at if item.effective_deadline_at is not None else float("inf")
        )
        return (
            item.pi_tier,
            1 if item.burst_cooldown_until is not None else 0,
            over_cap,
            overflow_tier,
            projected if over_cap else 0.0,
            pool_ranks.get(pid, 0),
            deadline,
            order_index[pid],
        )

    assessed.sort(key=sort_key)
    return assessed


def _desired_seat_profile(
    normalized: str,
    pool: SessionOAuthPoolSnapshot,
    *,
    workgroup_name: str,
    agent_name: str,
    default_model: str | None,
    session_dir: Path | None,
    home: Path | None,
    now: float,
    exclude_ids: Collection[str] = (),
    allow_switch: bool = False,
    loads_override: Mapping[str, float] | None = None,
    concurrency_cap: int | float | None = None,
    saved_profiles_override: Sequence[SavedAccountProfile] | None = None,
) -> tuple[SavedAccountProfile | None, ProfileRunwayAssessment | None, bool]:
    clean_group, clean_agent, base_agent, base_full = normalize_member_base_seat(
        workgroup_name, agent_name
    )
    explicit = match_seat_assignment(
        pool.assignments,
        clean_group=clean_group,
        clean_agent=clean_agent,
        base_agent=base_agent,
        base_full_seat=base_full,
        session_scope=session_dir.name if session_dir is not None else "",
        node_label=default_node_label(),
    )
    by_id = {p.profile_id: p for p in pool.enabled_profiles}
    excluded = set(exclude_ids)

    if explicit and explicit not in excluded:
        pinned = by_id.get(explicit)
        if pinned is None:
            all_saved = (
                saved_profiles_override
                if saved_profiles_override is not None
                else list_account_profiles(normalized, home=home, now=now)
            )
            pinned = next((p for p in all_saved if p.profile_id == explicit), None)
        if pinned is not None and (
            pinned_assessment := evaluate_profile_runway_slack(
                normalized, pinned, model=default_model, home=home, now=now
            )
        ):
            return (pinned, pinned_assessment, True)

    if not pool.enabled_profiles:
        return (None, None, False)

    lease = pool.seat_leases.get(base_full)
    if (
        not allow_switch
        and lease is not None
        and lease.lease_state != "quota_exhausted"
        and lease.profile_id in by_id
        and lease.profile_id not in excluded
        and is_profile_quota_healthy(
            normalized, by_id[lease.profile_id], model=default_model, home=home, now=now
        )
    ):
        return (by_id[lease.profile_id], None, False)

    candidates = [p for p in pool.enabled_profiles if p.profile_id not in excluded]
    if not candidates:
        return (None, None, False)
    exclude_key = (
        f"{session_dir.expanduser().resolve()}::{base_full}"
        if (base_full and session_dir is not None)
        else ""
    )
    loads = (
        dict(loads_override)
        if loads_override is not None
        else active_profile_weighted_loads(normalized, exclude_key=exclude_key, home=home, now=now)
    )
    ranked = _rank_candidates(
        normalized,
        candidates,
        model=default_model,
        loads=loads,
        pool_ranks=pool.profile_pool_ranks or {},
        seat_weight=seat_load_weight(workgroup_name, agent_name),
        concurrency_cap=float(
            concurrency_cap
            if concurrency_cap is not None
            else _effective_concurrency_cap_limit(session_dir)
        ),
        home=home,
        now=now,
    )
    return (ranked[0].profile, ranked[0], False) if ranked else (None, None, False)


def resolve_member_session_oauth_profile_id(
    harness_key: str,
    workflow_directory: Path | None,
    workgroup_name: str,
    agent_name: str,
    *,
    default_model: str | None = None,
    home: Path | None = None,
    now: float | None = None,
    pool: SessionOAuthPoolSnapshot | None = None,
    saved_profiles: Sequence[SavedAccountProfile] | None = None,
) -> str:
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return "default"
    base_now = time.time() if now is None else now
    resolved_pool = (
        pool
        if pool is not None
        else describe_session_oauth_pool(normalized, workflow_directory, home=home, now=base_now)
    )
    if not resolved_pool.enabled_profiles and not resolved_pool.assignments:
        return (
            SIGNED_OUT_PROFILE_ID
            if resolved_pool.restrict_profiles
            else active_account_profile_id(normalized, home=home)
        )
    chosen, _, _ = _desired_seat_profile(
        normalized,
        resolved_pool,
        workgroup_name=workgroup_name,
        agent_name=agent_name,
        default_model=default_model,
        session_dir=workflow_directory,
        home=home,
        now=base_now,
        saved_profiles_override=saved_profiles,
    )
    if chosen is not None:
        return chosen.profile_id
    if resolved_pool.enabled_profiles:
        return resolved_pool.enabled_profiles[0].profile_id
    return (
        SIGNED_OUT_PROFILE_ID
        if resolved_pool.restrict_profiles
        else active_account_profile_id(normalized, home=home)
    )


def has_pending_seat_assignment_switch(
    harness_key: str,
    workflow_directory: Path | None,
    workgroup_name: str,
    agent_name: str,
    *,
    default_model: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> bool:
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES or workflow_directory is None:
        return False
    base_now = time.time() if now is None else now
    pool = describe_session_oauth_pool(normalized, workflow_directory, home=home, now=base_now)
    _, _, _, base_full = normalize_member_base_seat(workgroup_name, agent_name)
    if (lease := pool.seat_leases.get(base_full)) is None:
        return False
    chosen, _, is_explicit = _desired_seat_profile(
        normalized,
        pool,
        workgroup_name=workgroup_name,
        agent_name=agent_name,
        default_model=default_model,
        session_dir=workflow_directory,
        home=home,
        now=base_now,
    )
    return bool(is_explicit and chosen is not None and chosen.profile_id != lease.profile_id)


def session_oauth_state_signature(
    session_directory: Path, *, include_host_profiles: bool = True, home: Path | None = None
) -> tuple[object, ...]:
    signature: list[object] = [os.environ.get(var) for var in PAYG_API_KEY_ENV_VARS]
    if include_host_profiles:
        signature.append(account_state_version(home=home))
    for harness in HARNESS_ORDER:
        key_file = session_harness_dir(harness, session_directory) / SESSION_API_KEYS_FILENAME
        try:
            st = key_file.stat()
            signature.append((st.st_ino, st.st_mtime_ns, st.st_size))
        except OSError:
            signature.append(None)
        if include_host_profiles:
            signature.append(active_account_profile_stamp(harness, home=home))
    return tuple(signature)


@dataclass(frozen=True, slots=True)
class _SeatTx:
    conn: sqlite3.Connection
    normalized: str
    lease_dir: Path
    workgroup_name: str
    agent_name: str
    base_full: str
    model: str | None
    model_key: str
    weight: float
    cap: float
    saved: tuple[SavedAccountProfile, ...]
    pool: SessionOAuthPoolSnapshot
    loads: dict[str, float]
    existing: _SeatProfileLease | None
    home: Path | None
    now: float

    def desired(
        self, *, exclude_ids: Collection[str] = (), allow_switch: bool = False
    ) -> tuple[SavedAccountProfile | None, ProfileRunwayAssessment | None, bool]:
        return _desired_seat_profile(
            self.normalized,
            self.pool,
            workgroup_name=self.workgroup_name,
            agent_name=self.agent_name,
            default_model=self.model,
            session_dir=self.lease_dir,
            home=self.home,
            now=self.now,
            exclude_ids=exclude_ids,
            allow_switch=allow_switch,
            loads_override=self.loads,
            concurrency_cap=self.cap,
            saved_profiles_override=self.saved,
        )

    def save_lease(
        self,
        chosen: SavedAccountProfile | None,
        *,
        fallback_profile_id: str = "",
        assessment: ProfileRunwayAssessment | None = None,
        sync_occupancy: bool = True,
        lease_state: Literal["active", "quota_exhausted"] = "active",
        update_last_turn: bool = False,
    ) -> None:
        profile_id = chosen.profile_id if chosen is not None else fallback_profile_id
        is_active = lease_state == "active"
        ex = self.existing
        keep_ex = bool(
            ex is not None
            and ex.profile_id == profile_id
            and ((is_active and ex.lease_state == "active") or not is_active)
        )
        anchor = (
            assessment.long_resets_at
            if (assessment is not None and assessment.long_resets_at is not None)
            else (ex.anchor_long_reset_at if (ex and keep_ex) else None)
        )
        upsert_seat_lease_in_tx(
            self.conn,
            {
                "harness": self.normalized,
                "session_dir": str(self.lease_dir),
                "seat": self.base_full,
                "profile_id": profile_id,
                "model_key": self.model_key,
                "weight": self.weight,
                "pinned_at": ex.pinned_at if (ex and keep_ex) else self.now,
                "fingerprint": chosen.fingerprint
                if chosen
                else (ex.fingerprint if (ex and keep_ex) else ""),
                "organization_id": chosen.organization_id
                if chosen
                else (ex.organization_id if (ex and keep_ex) else ""),
                "lease_state": lease_state,
                "anchor_long_reset_at": anchor,
                "last_turn_at": self.now
                if update_last_turn
                else (ex.last_turn_at if (ex and keep_ex) else None),
                "host": socket.gethostname() if (is_active and sync_occupancy) else "",
                "pid": os.getpid() if (is_active and sync_occupancy) else 0,
                "heartbeat_at": self.now if (is_active and sync_occupancy) else 0.0,
            },
        )


def _prepare_seat_tx(
    conn: sqlite3.Connection,
    normalized: str,
    workflow_directory: Path,
    workgroup_name: str,
    agent_name: str,
    *,
    model: str | None,
    saved: tuple[SavedAccountProfile, ...],
    home: Path | None,
    now: float,
) -> _SeatTx:
    lease_dir = workflow_directory.expanduser().resolve()
    lease_dir_str = str(lease_dir)
    _, _, _, base_full = normalize_member_base_seat(workgroup_name, agent_name)
    prune_dead_occupancy_in_tx(conn, normalized, now=now)
    pool_base = describe_session_oauth_pool(
        normalized, lease_dir, home=home, now=now, saved_profiles_override=saved
    )
    leases = _rows_to_leases(read_session_seat_leases_in_tx(conn, normalized, lease_dir_str))
    loads = get_live_occupancy_loads_in_tx(
        conn, normalized, now=now, exclude_session_dir=lease_dir_str, exclude_seat=base_full
    )
    return _SeatTx(
        conn=conn,
        normalized=normalized,
        lease_dir=lease_dir,
        workgroup_name=workgroup_name,
        agent_name=agent_name,
        base_full=base_full,
        model=model,
        model_key=normalize_quota_model_key(model),
        weight=seat_load_weight(workgroup_name, agent_name),
        cap=_effective_concurrency_cap_limit(lease_dir),
        saved=saved,
        pool=replace(pool_base, seat_leases=leases),
        loads=loads,
        existing=leases.get(base_full),
        home=home,
        now=now,
    )


def bind_member_session_oauth_lease(
    harness_key: str,
    workflow_directory: Path | None,
    workgroup_name: str,
    agent_name: str,
    *,
    default_model: str | None = None,
    sync_occupancy: bool = True,
    home: Path | None = None,
    now: float | None = None,
) -> str:
    """Atomically bind/refresh a seat lease and live occupancy inside one `BEGIN IMMEDIATE` transaction."""
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return "default"
    base_now = time.time() if now is None else now
    if workflow_directory is None:
        return resolve_member_session_oauth_profile_id(
            normalized,
            None,
            workgroup_name,
            agent_name,
            default_model=default_model,
            home=home,
            now=base_now,
        )
    saved = list_account_profiles(normalized, home=home, now=base_now)
    with immediate_account_tx(home=home) as conn:
        tx = _prepare_seat_tx(
            conn,
            normalized,
            workflow_directory,
            workgroup_name,
            agent_name,
            model=default_model,
            saved=saved,
            home=home,
            now=base_now,
        )
        if not tx.pool.enabled_profiles and not tx.pool.assignments:
            return (
                SIGNED_OUT_PROFILE_ID
                if tx.pool.restrict_profiles
                else active_account_profile_id(normalized, home=home)
            )
        chosen, assessment, _ = tx.desired()
        if chosen is None:
            if tx.existing is not None:
                tx.save_lease(
                    None,
                    fallback_profile_id=tx.existing.profile_id,
                    sync_occupancy=False,
                    lease_state="quota_exhausted",
                )
            by_id = {p.profile_id: p for p in tx.pool.enabled_profiles}
            if tx.existing and tx.existing.profile_id in by_id:
                return tx.existing.profile_id
            return (
                tx.pool.enabled_profiles[0].profile_id
                if tx.pool.enabled_profiles
                else SIGNED_OUT_PROFILE_ID
            )
        tx.save_lease(chosen, assessment=assessment, sync_occupancy=sync_occupancy)
        return chosen.profile_id


def reconcile_seat_oauth_lease_after_turn(
    harness_key: str,
    workflow_directory: Path | None,
    workgroup_name: str,
    agent_name: str,
    *,
    profile_id: str,
    model: str | None = None,
    turn_completed_at: float | None = None,
    allow_conversation_switch: bool = False,
    home: Path | None = None,
) -> str | None:
    """Atomically refresh turn timestamp and yield on explicit pin or clean conversation boundary."""
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES or workflow_directory is None:
        return None
    now = time.time() if turn_completed_at is None else turn_completed_at
    saved = list_account_profiles(normalized, home=home, now=now)
    with immediate_account_tx(home=home) as conn:
        tx = _prepare_seat_tx(
            conn,
            normalized,
            workflow_directory,
            workgroup_name,
            agent_name,
            model=model,
            saved=saved,
            home=home,
            now=now,
        )
        if not tx.pool.enabled_profiles and not tx.pool.assignments:
            return None
        current_profile = next(
            (p for p in (*tx.pool.enabled_profiles, *saved) if p.profile_id == profile_id), None
        )
        desired, assessment, is_explicit = tx.desired(allow_switch=allow_conversation_switch)
        current_assessment = (
            evaluate_profile_runway_slack(
                normalized,
                current_profile,
                model=model,
                active_seat_count=tx.loads.get(current_profile.profile_id, 0.0),
                home=home,
                now=now,
            )
            if current_profile is not None
            else None
        )
        if (
            desired is not None
            and desired.profile_id != profile_id
            and (
                is_explicit
                or allow_conversation_switch
                or current_profile is None
                or current_assessment is None
            )
        ):
            tx.save_lease(desired, assessment=assessment, sync_occupancy=True)
            return desired.profile_id
        if current_profile is not None:
            tx.save_lease(
                current_profile,
                assessment=current_assessment,
                sync_occupancy=True,
                lease_state="active" if current_assessment is not None else "quota_exhausted",
                update_last_turn=True,
            )
    return None


def failover_member_oauth_profile(
    harness_key: str,
    workflow_directory: Path | None,
    workgroup_name: str,
    agent_name: str,
    *,
    exhausted_profile_id: str,
    model: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> SavedAccountProfile | None:
    """Atomically failover to the next healthy under-cap account inside `BEGIN IMMEDIATE`."""
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES or workflow_directory is None:
        return None
    base_now = time.time() if now is None else now
    saved = list_account_profiles(normalized, home=home, now=base_now)
    with immediate_account_tx(home=home) as conn:
        tx = _prepare_seat_tx(
            conn,
            normalized,
            workflow_directory,
            workgroup_name,
            agent_name,
            model=model,
            saved=saved,
            home=home,
            now=base_now,
        )
        chosen, assessment, _ = tx.desired(exclude_ids={exhausted_profile_id}, allow_switch=True)
        if chosen is None:
            old = next(
                (p for p in tx.pool.enabled_profiles if p.profile_id == exhausted_profile_id), None
            )
            tx.save_lease(
                old,
                fallback_profile_id=exhausted_profile_id,
                sync_occupancy=False,
                lease_state="quota_exhausted",
            )
            return None
        tx.save_lease(chosen, assessment=assessment, sync_occupancy=True)
        return chosen


def select_ephemeral_session_oauth_profile(
    harness_key: str,
    candidate_paths: Iterable[Path | None],
    *,
    shard_seed: str,
    default_model: str | None = None,
    exclude_profile_ids: Collection[str] = (),
    allow_unassessed_fallback: bool = True,
    exclude_burst_cooling: bool = False,
    home: Path | None = None,
    now: float | None = None,
    session_dir: Path | None = None,
) -> tuple[str, Path | None]:
    normalized = normalize_budget_harness_key(harness_key)
    base_now = time.time() if now is None else now
    resolved_session = (
        session_dir.expanduser().resolve()
        if session_dir is not None
        else infer_enclosing_session_dir(candidate_paths)
    )
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return ("default", resolved_session)
    pool = describe_session_oauth_pool(normalized, resolved_session, home=home, now=base_now)
    excluded = set(exclude_profile_ids)
    candidates = [p for p in pool.enabled_profiles if p.profile_id not in excluded]
    if not candidates:
        fallback = (
            SIGNED_OUT_PROFILE_ID
            if pool.restrict_profiles
            else active_account_profile_id(normalized, home=home)
        )
        return (fallback, resolved_session)
    ranked = _rank_candidates(
        normalized,
        candidates,
        model=default_model,
        loads=active_profile_weighted_loads(normalized, home=home, now=base_now),
        pool_ranks=pool.profile_pool_ranks or {},
        seat_weight=1.0,
        concurrency_cap=float(effective_account_concurrency_cap(resolved_session)),
        home=home,
        now=base_now,
        exclude_burst_cooling=exclude_burst_cooling,
    )
    if ranked:
        return (ranked[0].profile.profile_id, resolved_session)
    if allow_unassessed_fallback:
        return (
            candidates[zlib.crc32(shard_seed.encode()) % len(candidates)].profile_id,
            resolved_session,
        )
    return ("", resolved_session)


# -------------------------------------------------------------------------
# Session OAuth pool mutation & symmetric CLI spec parsing
# -------------------------------------------------------------------------


def configure_session_oauth_profiles(
    harness_key: str,
    session_directory: Path,
    *,
    enabled_profile_ids: Sequence[str] | None = None,
    pool_order: Sequence[str] | None = None,
    clear_pool_order: bool = False,
    explicit_all: bool | None = None,
    assignments: Mapping[str, str] | None = None,
    preserve_healthy_leases: bool = True,
    defer_lease_rebind_seats: Collection[str] = (),
    sync_coupled_sessions: bool = True,
    home: Path | None = None,
) -> SessionOAuthPoolSnapshot:
    """Atomically mutate orthogonal pool routing fields in `account_state.db`."""
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return describe_session_oauth_pool(normalized, session_directory, home=home)
    enclosing_dir = _enclosing_session_dir(session_directory)
    touches_policy = (
        enabled_profile_ids is not None
        or pool_order is not None
        or clear_pool_order
        or explicit_all is not None
    )
    owning_dir = (
        owning_session_dir(normalized, session_directory, home=home)
        if (touches_policy and sync_coupled_sessions)
        else enclosing_dir
    )
    saved = list_account_profiles(normalized, home=home)
    by_id = {p.profile_id: p for p in saved}
    named_pools, _, _ = get_named_pools(normalized, home=home)
    now = time.time()
    deferred_set = set(defer_lease_rebind_seats)
    cleaned_assign = (
        {
            k: matched.profile_id
            for raw_k, raw_v in assignments.items()
            if (k := raw_k.strip().lower()) and (matched := _match_profile(saved, raw_v))
        }
        if assignments is not None
        else None
    )

    targets: list[tuple[Path, bool, dict[str, str] | None, set[str]]] = [
        (owning_dir, True, cleaned_assign if enclosing_dir == owning_dir else None, deferred_set)
    ]
    if cleaned_assign is not None and enclosing_dir != owning_dir:
        targets.append((enclosing_dir, False, cleaned_assign, set()))
    if sync_coupled_sessions and touches_policy:
        targets.extend(
            (sibling, True, None, set())
            for sibling in coupled_session_dirs(owning_dir)
            if sibling != owning_dir
        )

    with immediate_account_tx(home=home) as conn:
        for target_dir, apply_policy, new_assign, deferred in targets:
            resolved_str = str(target_dir.expanduser().resolve())
            row = fetch_one(
                conn,
                "SELECT * FROM session_pools WHERE harness = ? AND session_dir = ?",
                (normalized, resolved_str),
            )
            next_all, cur_order, next_enabled, cur_assign, _, next_cfg_at = _decode_pool_row(
                dict(row) if row is not None else None
            )
            next_order: tuple[str, ...] | None = cur_order or None
            next_assign = cur_assign if new_assign is None else new_assign

            if apply_policy:
                if explicit_all is True:
                    next_all, next_enabled, next_order, next_cfg_at = True, None, None, now
                else:
                    if explicit_all is False:
                        next_all = False
                    if pool_order is not None:
                        clean_order = tuple(
                            dict.fromkeys(p.strip() for p in pool_order if p.strip())
                        )
                        next_order = clean_order or None
                        if clean_order:
                            next_all = False
                        next_cfg_at = now
                    elif clear_pool_order:
                        next_order = None
                    if enabled_profile_ids is not None:
                        next_enabled = list(
                            dict.fromkeys(
                                m.profile_id
                                for tok in enabled_profile_ids
                                if (m := _match_profile(saved, tok))
                            )
                        )
                        next_all, next_cfg_at = False, now

            upsert_session_pool_row_in_tx(
                conn,
                normalized,
                target_dir,
                explicit_all=next_all,
                pool_order=next_order,
                enabled_profiles=next_enabled,
                assignments=next_assign,
                updated_at=now,
                pool_configured_at=next_cfg_at,
            )
            if not apply_policy:
                continue
            if next_all:
                allowed = set(by_id)
            elif next_order:
                exp_ids, _, _ = _expand_named_pools(next_order, named_pools, by_id)
                allowed = (
                    set(exp_ids)
                    if exp_ids
                    else (set(next_enabled) if next_enabled is not None else set(by_id))
                )
            else:
                allowed = set(next_enabled) if next_enabled is not None else set(by_id)
            pinned_ids = set(next_assign.values())
            for seat, lease in _rows_to_leases(
                read_session_seat_leases_in_tx(conn, normalized, resolved_str)
            ).items():
                if seat in deferred:
                    continue
                if (lease.profile_id not in allowed and lease.profile_id not in pinned_ids) or (
                    not preserve_healthy_leases and lease.profile_id not in by_id
                ):
                    conn.execute(
                        "DELETE FROM seat_leases WHERE harness = ? AND session_dir = ? AND seat = ?",
                        (normalized, resolved_str, seat),
                    )
    return describe_session_oauth_pool(normalized, enclosing_dir, home=home)


def set_session_profile_enabled(
    harness_key: str,
    session_directory: Path,
    profile_id: str,
    *,
    enabled: bool,
    home: Path | None = None,
) -> SessionOAuthPoolSnapshot:
    normalized = normalize_budget_harness_key(harness_key)
    current = list(
        describe_session_oauth_pool(normalized, session_directory, home=home).configured_profile_ids
    )
    if enabled and profile_id not in current:
        current.append(profile_id)
    elif not enabled:
        current = [pid for pid in current if pid != profile_id]
        if not current:
            raise ValueError("Keep at least one account profile enabled in the session pool.")
    return configure_session_oauth_profiles(
        normalized,
        session_directory,
        enabled_profile_ids=current,
        clear_pool_order=True,
        explicit_all=False,
        home=home,
    )


def set_session_profile_order(
    harness_key: str,
    session_directory: Path,
    ordered_profile_ids: Sequence[str],
    *,
    home: Path | None = None,
) -> SessionOAuthPoolSnapshot:
    normalized = normalize_budget_harness_key(harness_key)
    cleaned = [pid.strip() for pid in ordered_profile_ids if pid.strip()]
    if not cleaned:
        raise ValueError("Keep at least one account profile enabled in the session pool.")
    return configure_session_oauth_profiles(
        normalized,
        session_directory,
        enabled_profile_ids=cleaned,
        clear_pool_order=True,
        explicit_all=False,
        home=home,
    )


def set_session_seat_assignment(
    harness_key: str,
    session_directory: Path,
    workgroup_name: str,
    agent_name: str,
    *,
    profile_id: str | None,
    default_model: str | None = None,
    defer_if_mid_conversation: bool = False,
    node_label: str | None = None,
    home: Path | None = None,
) -> tuple[SessionOAuthPoolSnapshot, bool]:
    normalized = normalize_budget_harness_key(harness_key)
    enclosing_dir = _enclosing_session_dir(session_directory)
    pool = describe_session_oauth_pool(normalized, session_directory, home=home)
    clean_group, clean_agent, base_agent, base_full = normalize_member_base_seat(
        workgroup_name, agent_name
    )
    selector = (
        f"{node_label.strip().lower()}:{base_full}"
        if (node_label and node_label.strip())
        else base_full
    )
    assignments = dict(pool.assignments)
    if profile_id is None:
        scope_prefix = f"{enclosing_dir.name.lower()}:"
        exact_full = f"{clean_group}/{clean_agent}" if clean_group else clean_agent
        for key in (
            selector,
            base_full,
            exact_full,
            base_agent,
            clean_agent,
            f"{scope_prefix}{base_full}",
            f"{scope_prefix}{exact_full}",
            f"{scope_prefix}{selector}",
        ):
            assignments.pop(key, None)
    else:
        assignments[selector] = profile_id
    deferred = bool(defer_if_mid_conversation and base_full in pool.seat_leases)
    snapshot = configure_session_oauth_profiles(
        normalized,
        enclosing_dir,
        assignments=assignments,
        defer_lease_rebind_seats=(base_full,) if deferred else (),
        sync_coupled_sessions=False,
        home=home,
    )
    if not deferred and profile_id is not None:
        bind_member_session_oauth_lease(
            normalized,
            session_directory,
            workgroup_name,
            agent_name,
            default_model=default_model,
            sync_occupancy=False,
            home=home,
        )
        snapshot = describe_session_oauth_pool(normalized, session_directory, home=home)
    return (snapshot, deferred)


def _split_harness_prefixed_chunks(
    specs: Sequence[str], *, default_harness: str
) -> list[tuple[str, str, str]]:
    default_norm = _SPEC_HARNESS_ALIASES.get(
        default_harness.strip().lower(), normalize_budget_harness_key(default_harness)
    )
    results: list[tuple[str, str, str]] = []
    for raw in specs:
        for group in raw.split(";"):
            active_harness = default_norm
            for chunk in re.split(r"[\s,]+", group.strip()):
                if not chunk:
                    continue
                body = chunk
                if ":" in chunk:
                    prefix, remainder = chunk.split(":", 1)
                    if (mapped := _SPEC_HARNESS_ALIASES.get(prefix.strip().lower())) is not None:
                        active_harness, body = mapped, remainder.strip()
                results.append((active_harness, body, chunk))
    return results


def _append_cli_item(items: list[str], body: str) -> None:
    if body.lower() == "all":
        items[:] = ["all"]
    else:
        if "all" in items:
            items.remove("all")
        if body not in items:
            items.append(body)


def parse_cli_account_pool_specs(
    specs: Sequence[str], *, default_harness: str = "pi"
) -> dict[str, tuple[str, ...]]:
    parsed: dict[str, list[str]] = {}
    for harness, body, chunk in _split_harness_prefixed_chunks(
        specs, default_harness=default_harness
    ):
        if not body or "=" in body:
            raise ValueError(f"Invalid --account-pool spec: {chunk!r}")
        _append_cli_item(parsed.setdefault(harness, []), body)
    return {h: tuple(names) for h, names in parsed.items() if names}


def validate_cli_account_pool_specs(
    specs: Sequence[str], *, default_harness: str = "pi", home: Path | None = None
) -> dict[str, tuple[tuple[str, ...], tuple[str, ...]]]:
    resolved: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {}
    for harness, pool_names in parse_cli_account_pool_specs(
        specs, default_harness=default_harness
    ).items():
        saved = list_account_profiles(harness, home=home)
        if pool_names == ("all",):
            resolved[harness] = (("all",), tuple(p.profile_id for p in saved))
            continue
        named_pools, _ = list_named_account_pools(harness, home=home)
        by_id = {p.profile_id: p for p in saved}
        resolved_ids: list[str] = []
        for pool_name in pool_names:
            if pool_name not in named_pools:
                available = ", ".join(sorted(named_pools)) or "none"
                raise ValueError(
                    f"Unknown {harness} account pool {pool_name!r} (available: {available})."
                )
            for pid in named_pools[pool_name]:
                if pid in by_id and pid not in resolved_ids:
                    resolved_ids.append(pid)
        if not resolved_ids:
            raise ValueError(
                f"Account pool(s) {', '.join(pool_names)!r} for {harness!r} contain no saved signed-in profiles."
            )
        resolved[harness] = (pool_names, tuple(resolved_ids))
    return resolved


def apply_cli_session_account_pools(
    session_directory: Path,
    specs: Sequence[str],
    *,
    default_harness: str = "pi",
    home: Path | None = None,
) -> None:
    for harness, (pool_names, resolved_ids) in validate_cli_account_pool_specs(
        specs, default_harness=default_harness, home=home
    ).items():
        is_all = pool_names == ("all",)
        configure_session_oauth_profiles(
            harness,
            session_directory,
            pool_order=None if is_all else pool_names,
            enabled_profile_ids=None if is_all else resolved_ids,
            explicit_all=is_all,
            home=home,
        )
        configure_session_oauth_mode(harness, session_directory)


def parse_cli_account_profile_specs(
    specs: Sequence[str], *, default_harness: str = "pi"
) -> dict[str, tuple[list[str], dict[str, str]]]:
    parsed: dict[str, tuple[list[str], dict[str, str]]] = {}
    for harness, body, chunk in _split_harness_prefixed_chunks(
        specs, default_harness=default_harness
    ):
        if not body:
            raise ValueError(f"Invalid --account-profile spec: {chunk!r}")
        profile_ids, assignments = parsed.setdefault(harness, ([], {}))
        if "=" in body:
            seat, profile_token = (part.strip() for part in body.split("=", 1))
            if not seat or not profile_token:
                raise ValueError(f"Invalid --account-profile spec: {chunk!r}")
            assignments[seat.lower()] = "" if profile_token.lower() == "all" else profile_token
        else:
            _append_cli_item(profile_ids, body)
    return parsed


def validate_cli_account_profile_specs(
    specs: Sequence[str], *, default_harness: str = "pi", home: Path | None = None
) -> dict[str, tuple[list[str], dict[str, str]]]:
    resolved: dict[str, tuple[list[str], dict[str, str]]] = {}
    for harness, (profile_ids, assignments) in parse_cli_account_profile_specs(
        specs, default_harness=default_harness
    ).items():
        saved = list_account_profiles(harness, home=home)
        if profile_ids == ["all"]:
            resolved_ids = ["all"]
        else:
            if not saved and (profile_ids or any(assignments.values())):
                raise ValueError(f"No saved account profiles found for harness {harness!r}.")
            resolved_ids = []
            for token in profile_ids:
                if (matched := _match_profile(saved, token)) is None:
                    raise ValueError(f"Unknown {harness} account profile {token!r}.")
                if matched.profile_id not in resolved_ids:
                    resolved_ids.append(matched.profile_id)
        resolved_assignments: dict[str, str] = {}
        for seat, token in assignments.items():
            if not token:
                resolved_assignments[seat] = ""
                continue
            if (matched := _match_profile(saved, token)) is None:
                raise ValueError(f"Unknown {harness} account profile {token!r} for seat {seat!r}.")
            resolved_assignments[seat] = matched.profile_id
        resolved[harness] = (resolved_ids, resolved_assignments)
    return resolved


def apply_cli_session_account_profiles(
    session_directory: Path,
    specs: Sequence[str],
    *,
    default_harness: str = "pi",
    home: Path | None = None,
) -> None:
    for harness, (profile_ids, assignments) in validate_cli_account_profile_specs(
        specs, default_harness=default_harness, home=home
    ).items():
        merged_assignments: dict[str, str] | None = None
        if assignments:
            merged_assignments = dict(
                describe_session_oauth_pool(harness, session_directory, home=home).assignments
            )
            for seat, pid in assignments.items():
                if pid:
                    merged_assignments[seat] = pid
                else:
                    merged_assignments.pop(seat, None)
        if profile_ids == ["all"]:
            configure_session_oauth_profiles(
                harness,
                session_directory,
                explicit_all=True,
                assignments=merged_assignments,
                home=home,
            )
        else:
            configure_session_oauth_profiles(
                harness,
                session_directory,
                enabled_profile_ids=profile_ids or None,
                clear_pool_order=bool(profile_ids),
                explicit_all=False if profile_ids else None,
                assignments=merged_assignments,
                home=home,
            )
        configure_session_oauth_mode(harness, session_directory)


def _has_persisted_session_oauth_config(
    session_directory: Path, *, home: Path | None = None
) -> bool:
    """Return `True` when any harness has persisted session pool or profile routing in SQLite."""
    candidate_dirs = _candidate_workflow_roots(session_directory)
    if not candidate_dirs:
        return False
    return any(
        has_explicit_session_oauth_policy(harness, candidate_dirs, home=home)
        for harness in HARNESS_ORDER
    )


def _normalize_exported_specs(
    specs: Sequence[str],
    *,
    include_assignments: bool = True,
) -> tuple[str, ...]:
    cleaned: list[str] = []
    seen: set[str] = set()
    for raw in specs:
        spec = raw.strip()
        if not spec:
            continue
        if not include_assignments and "=" in spec:
            continue
        if spec not in seen:
            seen.add(spec)
            cleaned.append(spec)
    return tuple(cleaned)


def export_session_account_pool_specs(
    session_directory: Path, *, fallback_specs: Sequence[str] = (), home: Path | None = None
) -> tuple[str, ...]:
    output: list[str] = []
    for harness in HARNESS_ORDER:
        pool = describe_session_oauth_pool(harness, session_directory, home=home)
        if pool.explicit_all:
            output.append(f"{SHORT_HARNESS[harness]}:all")
        elif pool.pool_order:
            output.append(f"{SHORT_HARNESS[harness]}:{','.join(pool.pool_order)}")
    if output:
        return _normalize_exported_specs(output)
    if _has_persisted_session_oauth_config(session_directory, home=home):
        return ()
    return _normalize_exported_specs(fallback_specs)


def export_session_account_profile_specs(
    session_directory: Path,
    *,
    fallback_specs: Sequence[str] = (),
    include_assignments: bool = True,
    home: Path | None = None,
) -> tuple[str, ...]:
    output: list[str] = []
    for harness in HARNESS_ORDER:
        pool = describe_session_oauth_pool(harness, session_directory, home=home)
        short = SHORT_HARNESS[harness]
        if pool.restrict_profiles and not pool.pool_order:
            output.extend(f"{short}:{pid}" for pid in pool.configured_profile_ids)
        if include_assignments:
            output.extend(f"{short}:{seat}={pid}" for seat, pid in sorted(pool.assignments.items()))
    if output:
        return _normalize_exported_specs(output, include_assignments=include_assignments)
    if _has_persisted_session_oauth_config(session_directory, home=home):
        return ()
    return _normalize_exported_specs(fallback_specs, include_assignments=include_assignments)


def seed_child_session_oauth_profiles(
    parent_session_directory: Path,
    child_session_directory: Path,
    *,
    fallback_specs: Sequence[str] = (),
    fallback_pool_specs: Sequence[str] = (),
    default_harness: str = "pi",
    account_concurrency_cap: int | None = None,
    home: Path | None = None,
) -> dict[str, tuple[str, ...]]:
    """Propagate outer session pool routing and concurrency cap to a child session."""
    seeded: dict[str, tuple[str, ...]] = {}
    protected: set[str] = set()
    child_prefix = f"{child_session_directory.expanduser().resolve().name.lower()}:"
    for harness in HARNESS_ORDER:
        if describe_session_auth(harness, parent_session_directory).mode == CredentialMode.API_KEY:
            protected.add(harness)
            continue
        parent_pool = describe_session_oauth_pool(harness, parent_session_directory, home=home)
        scoped_assign = {
            stripped: pid
            for key, pid in parent_pool.assignments.items()
            if key.startswith(child_prefix) and (stripped := key.removeprefix(child_prefix).strip())
        }
        if (
            parent_pool.explicit_all
            or parent_pool.pool_order
            or parent_pool.restrict_profiles
            or scoped_assign
        ):
            configure_session_oauth_profiles(
                harness,
                child_session_directory,
                pool_order=parent_pool.pool_order or None,
                enabled_profile_ids=(
                    parent_pool.configured_profile_ids
                    if (parent_pool.restrict_profiles and not parent_pool.explicit_all)
                    else None
                ),
                explicit_all=True if parent_pool.explicit_all else None,
                assignments=scoped_assign or None,
                sync_coupled_sessions=False,
                home=home,
            )
            seeded[harness] = parent_pool.configured_profile_ids
            protected.add(harness)

    for specs, is_pool_spec in ((fallback_pool_specs, True), (fallback_specs, False)):
        if not specs:
            continue
        filtered = [
            f"{short_harness_name(h)}:{body}"
            for h, body, _ in _split_harness_prefixed_chunks(specs, default_harness=default_harness)
            if h not in protected and body and (is_pool_spec or h not in seeded or "=" in body)
        ]
        if not filtered:
            continue
        (apply_cli_session_account_pools if is_pool_spec else apply_cli_session_account_profiles)(
            child_session_directory, filtered, default_harness=default_harness, home=home
        )
        for harness in HARNESS_ORDER:
            if harness in protected:
                continue
            child_pool = describe_session_oauth_pool(harness, child_session_directory, home=home)
            if child_pool.explicit_all or (
                child_pool.pool_order if is_pool_spec else child_pool.restrict_profiles
            ):
                seeded[harness] = child_pool.configured_profile_ids

    effective_cap = (
        account_concurrency_cap
        if account_concurrency_cap is not None
        else effective_account_concurrency_cap(parent_session_directory)
    )
    child_record = (
        child_session_directory.expanduser().resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.SESSION_RECORD_NAME
    )
    if child_record.is_file():
        set_session_account_concurrency_cap(
            child_session_directory, effective_cap, sync_coupled_sessions=False
        )
    return seeded


# -------------------------------------------------------------------------
# Dual-layer RSI coupled session discovery & compact internal helpers
# -------------------------------------------------------------------------


def _enclosing_session_dir(session_directory: Path) -> Path:
    current = session_directory.expanduser().resolve()
    for _ in range(4):
        if current.parent.name != WorkflowConfig.SUBWORKFLOWS_DIR_NAME:
            break
        current = current.parent.parent
    return current


def owning_session_dir(
    normalized: str, session_directory: Path, *, home: Path | None = None
) -> Path:
    candidates = [
        d.parent.parent.parent
        for d in candidate_session_harness_dirs(normalized, session_directory)
    ]
    if not candidates:
        return session_directory.expanduser().resolve()
    rows = get_session_pool_rows(normalized, candidates, home=home)
    for candidate in reversed(candidates):
        if str(candidate.expanduser().resolve()) in rows:
            return candidate
    return candidates[-1]


def coupled_session_dirs(session_directory: Path) -> tuple[Path, ...]:
    """Return coupled outer + all managed inner RSI session dirs whether queried from outer or inner."""
    from forersi.workflow_runtimes.monitoring.budget_pacing import (
        PARENT_OUTER_SESSION_FILENAME,
        find_managed_inner_directories,
        read_parent_outer_session_dir,
    )

    root = session_directory.expanduser().resolve()
    ordered: list[Path] = []
    seen: set[Path] = set()

    def add(path: Path) -> None:
        resolved = path.expanduser().resolve()
        if resolved not in seen and resolved.is_dir():
            seen.add(resolved)
            ordered.append(resolved)

    add(root)
    for d in candidate_session_harness_dirs("antigravity", root):
        add(d.parent.parent.parent)
    if (parent_outer := read_parent_outer_session_dir(root)) is not None:
        add(parent_outer)

    for candidate_outer in list(ordered):
        for managed_inner in find_managed_inner_directories(candidate_outer):
            add(managed_inner)
        if not candidate_outer.parent.is_dir():
            continue
        with suppress(OSError):
            for scanned, sibling in enumerate(
                s for s in sorted(candidate_outer.parent.iterdir()) if s.is_dir()
            ):
                if scanned >= _MAX_SIBLING_COUPLED_SCAN:
                    break
                pointer = sibling / WorkflowConfig.RUNTIME_DIR_NAME / PARENT_OUTER_SESSION_FILENAME
                if pointer.is_file() and read_parent_outer_session_dir(sibling) == candidate_outer:
                    add(sibling)
    return tuple(ordered)


def _match_profile(saved: Sequence[SavedAccountProfile], token: str) -> SavedAccountProfile | None:
    needle = token.strip().lower()
    if not needle:
        return None
    for profile in saved:
        if profile.profile_id.lower() == needle or profile.label.strip().lower() == needle:
            return profile
    return next((p for p in saved if needle in p.label.strip().lower()), None)


def normalize_node_host(raw: str | None) -> str:
    token = (raw or "").strip().rsplit("@", 1)[-1].split(":", 1)[0].strip()
    return token.split(".", 1)[0] if token else ""


def default_node_label() -> str:
    return (
        normalize_node_host(os.environ.get("FORERSI_NODE_LABEL") or socket.gethostname()) or "local"
    )


def _parse_str_list(raw: object) -> list[str] | None:
    if not isinstance(raw, list):
        return None
    return [cleaned for item in raw if isinstance(item, str) and (cleaned := item.strip())]


def opt_float(value: object) -> float | None:
    return float(value) if isinstance(value, int | float) and not isinstance(value, bool) else None
