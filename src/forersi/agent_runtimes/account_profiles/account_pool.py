# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Atomic multi-account ordered pool, waterfall quota drain, cross-session occupancy, and leases.

Single state owner for:
  - User-defined named ordered pools in `<state_root>/account_profiles/<harness>/pools.json`.
  - Orthogonal session routing in `<session>/runtime/harnesses/<harness>/account_profiles.json`:
    `pool_order`, `explicit_all`, `enabled_profiles`, `assignments` (per-seat pins), and local
    `seat_leases`, plus per-session `account_concurrency_cap` (default 25) in `workflow.json`.
  - Per-process exclusive `<state_root>/account_profiles/<harness>/leases/<host>--<pid>--<session_hash>.json`
    lease files with dead-PID pruning and immediate slot release on member retirement (`#71/#94`).
  - Pure functional drain ranking: user-specified `pool_order` first, within-pool waterfall by
    `min(weekly_reset_at, membership_expires_at)`, symmetric `projected_load <= concurrency_cap`
    packing/spillover (protecting `0.25`-weight control seats), and smooth overload spreading.
"""

from __future__ import annotations

import atexit
import json
import os
import re
import socket
import threading
import time
import zlib
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from contextlib import ExitStack, suppress
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Literal

from loguru import logger
from pydantic import BaseModel, ConfigDict

from forersi.agent_runtimes.isolation import PAYG_API_KEY_ENV_VARS
from forersi.config import WorkflowConfig
from forersi.utils.paths import exclusive_file_lock, write_private_text
from forersi.utils.process import is_pid_alive
from forersi.workflow_runtimes.exploration_pool.task_state import normalize_budget_harness_key

from .adapters import HARNESS_ORDER, short_harness_name
from .profile_store import (
    ISOLATED_PROFILE_HARNESSES,
    SIGNED_OUT_PROFILE_ID,
    SavedAccountProfile,
    account_profile_lock_path,
    active_account_profile_id,
    active_account_profile_stamp,
    harness_profiles_root,
    invalidate_stat_cached_json,
    list_account_profiles,
    quota_state_path,
    read_stat_cached_json,
    state_root_for_home,
)
from .quota_ledger import (
    AccountLockTimeoutError,
    ProfileRunwayAssessment,
    _leases_directory,
    evaluate_profile_runway_slack,
    is_profile_quota_healthy,
    normalize_quota_model_key,
    profile_burst_cooldown_until,
    read_live_occupancy_entries,
    seat_load_weight,
)
from .session_keys import (
    SESSION_API_KEYS_FILENAME,
    SESSION_OAUTH_PROFILES_FILENAME,
    CredentialMode,
    candidate_session_harness_dirs,
    configure_session_oauth_mode,
    describe_session_auth,
    infer_enclosing_session_dir,
    match_seat_assignment,
    mutate_locked_private_json,
    normalize_member_base_seat,
    resolve_owning_pool_session_dir,
    session_harness_dir,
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

_SESSION_OAUTH_PROFILES_FILENAME = SESSION_OAUTH_PROFILES_FILENAME
_NAMED_POOLS_FILENAME = "pools.json"
_HARNESS_ORDER = HARNESS_ORDER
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
_SAFE_HOST_RE = re.compile(r"[^A-Za-z0-9._-]+")
_PROCESS_LEASE_LOCK = threading.Lock()
# Keyed by (normalized_harness, resolved_session_dir, resolved_home_or_none) -> {seat: {profile_id, weight, model_key}}
_PROCESS_LEASES: dict[tuple[str, Path, Path | None], dict[str, dict[str, object]]] = {}


class _SeatProfileLease(BaseModel):
    model_config = ConfigDict(frozen=True)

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
# Named ordered account pools (`pools.json`) & concurrency cap
# -------------------------------------------------------------------------


def _named_pools_path(harness_key: str, *, home: Path | None = None) -> Path:
    return harness_profiles_root(harness_key, home=home) / _NAMED_POOLS_FILENAME


def _read_named_pools_doc(
    harness_key: str, *, home: Path | None = None
) -> tuple[dict[str, tuple[str, ...]], str | None, float]:
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return ({}, None, 0.0)
    raw = read_stat_cached_json(_named_pools_path(normalized, home=home))
    if not isinstance(raw, Mapping):
        return ({}, None, 0.0)
    raw_pools = raw.get("pools")
    pools: dict[str, tuple[str, ...]] = {}
    if isinstance(raw_pools, Mapping):
        for raw_name, raw_members in raw_pools.items():
            if not isinstance(raw_name, str) or not (clean_name := raw_name.strip()):
                continue
            members = _parse_str_list(raw_members)
            if members:
                pools[clean_name] = tuple(dict.fromkeys(members))
    raw_default = str(raw.get("default_pool") or "").strip()
    default_pool = raw_default if raw_default in pools else None
    updated_at = opt_float(raw.get("updated_at")) or 0.0
    return (pools, default_pool, updated_at)


def list_named_account_pools(
    harness_key: str, *, home: Path | None = None
) -> tuple[dict[str, tuple[str, ...]], str | None]:
    """Return `(named_pools, default_pool_name)` from `<state_root>/account_profiles/<h>/pools.json`."""
    pools, default_pool, _ = _read_named_pools_doc(harness_key, home=home)
    return (pools, default_pool)


def save_named_account_pool(
    harness_key: str,
    pool_name: str,
    profile_ids: Sequence[str],
    *,
    set_default: bool = False,
    home: Path | None = None,
) -> tuple[dict[str, tuple[str, ...]], str | None]:
    """Create or update a named ordered pool in `pools.json`."""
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
    pools_file = _named_pools_path(normalized, home=home)
    now = time.time()
    with mutate_locked_private_json(pools_file) as payload:
        existing_pools = payload.get("pools")
        pools_map: dict[str, list[str]] = (
            {
                k: list(v)
                for k, v in existing_pools.items()
                if isinstance(k, str) and isinstance(v, list)
            }
            if isinstance(existing_pools, Mapping)
            else {}
        )
        pools_map[clean_name] = resolved_ids
        payload["pools"] = pools_map
        if set_default:
            payload["default_pool"] = clean_name
        payload["updated_at"] = now
    return list_named_account_pools(normalized, home=home)


def delete_named_account_pool(
    harness_key: str,
    pool_name: str,
    *,
    home: Path | None = None,
) -> tuple[dict[str, tuple[str, ...]], str | None]:
    """Delete a named pool from `pools.json`, clearing `default_pool` if it referenced `pool_name`."""
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return ({}, None)
    clean_name = pool_name.strip()
    pools_file = _named_pools_path(normalized, home=home)
    if not pools_file.is_file():
        return ({}, None)
    now = time.time()
    with mutate_locked_private_json(pools_file) as payload:
        existing_pools = payload.get("pools")
        if isinstance(existing_pools, Mapping):
            pools_map = {
                k: list(v)
                for k, v in existing_pools.items()
                if isinstance(k, str) and k != clean_name and isinstance(v, list)
            }
            payload["pools"] = pools_map
        if str(payload.get("default_pool") or "").strip() == clean_name:
            payload.pop("default_pool", None)
        payload["updated_at"] = now
    return list_named_account_pools(normalized, home=home)


def _candidate_workflow_roots(session_directory: Path | None) -> list[Path]:
    if session_directory is None:
        return []
    roots: list[Path] = []
    for harness_dir in candidate_session_harness_dirs("antigravity", session_directory):
        root = harness_dir.parent.parent.parent
        if root not in roots:
            roots.append(root)
    return roots


def effective_account_concurrency_cap(session_directory: Path | None) -> int:
    """Return the active per-account weighted concurrency cap (default 25) for `session_directory`."""
    for root in _candidate_workflow_roots(session_directory):
        record = read_stat_cached_json(
            root / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        )
        if isinstance(record, Mapping):
            raw_cap = record.get("account_concurrency_cap")
            if isinstance(raw_cap, int) and not isinstance(raw_cap, bool) and raw_cap >= 1:
                return raw_cap
    return WorkflowConfig.DEFAULT_ACCOUNT_CONCURRENCY_CAP


def set_session_account_concurrency_cap(
    session_directory: Path,
    cap: int,
    *,
    sync_coupled_sessions: bool = True,
) -> int:
    """Persist `account_concurrency_cap` (>= 1) to `workflow.json` across `session_directory` and coupled RSI sessions."""
    if type(cap) is not int or cap < 1:
        raise ValueError("--account-concurrency-cap must be at least 1.")
    owning_dir = owning_session_dir("antigravity", session_directory)
    targets = (
        coupled_session_dirs(owning_dir)
        if sync_coupled_sessions
        else (session_directory.expanduser().resolve(),)
    )
    for target_dir in targets:
        record_path = (
            target_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        )
        if not record_path.is_file():
            continue
        with suppress(OSError, TimeoutError), mutate_locked_private_json(record_path) as payload:
            payload["account_concurrency_cap"] = cap
    return cap


# -------------------------------------------------------------------------
# Cross-session `active_occupancy.json` & immediate retirement release (#71/#94)
# -------------------------------------------------------------------------


def _safe_host_token() -> str:
    cleaned = _SAFE_HOST_RE.sub("_", socket.gethostname().strip() or "local").strip("._-")
    return (cleaned or "local")[:48]


def _session_hash_token(session_dir: Path) -> str:
    return sha256(str(session_dir.expanduser().resolve()).encode("utf-8")).hexdigest()[:12]


def _process_lease_path(
    normalized: str,
    session_dir: Path,
    *,
    pid: int | None = None,
    home: Path | None = None,
) -> Path:
    effective_pid = os.getpid() if pid is None else pid
    filename = f"{_safe_host_token()}--{effective_pid}--{_session_hash_token(session_dir)}.json"
    return _leases_directory(normalized, home=home) / filename


def _write_process_lease_file(
    normalized: str,
    resolved_session: Path,
    seats: Mapping[str, Mapping[str, object]],
    *,
    home: Path | None,
    timestamp: float,
) -> None:
    lease_path = _process_lease_path(normalized, resolved_session, home=home)
    if not seats:
        with suppress(OSError):
            lease_path.unlink(missing_ok=True)
        invalidate_stat_cached_json(lease_path)
        return
    doc: dict[str, object] = {
        "host": socket.gethostname(),
        "pid": os.getpid(),
        "session_dir": str(resolved_session),
        "heartbeat_at": timestamp,
        "seats": {seat: dict(info) for seat, info in sorted(seats.items())},
    }
    with suppress(OSError):
        write_private_text(
            lease_path,
            json.dumps(doc, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n",
        )
        invalidate_stat_cached_json(lease_path)


def _sync_seat_occupancy(
    normalized: str,
    *,
    session_dir: Path,
    base_full_seat: str,
    workgroup_name: str,
    agent_name: str,
    profile: SavedAccountProfile | None,
    model_key: str = "*",
    home: Path | None = None,
    now: float | None = None,
) -> None:
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return
    timestamp = time.time() if now is None else now
    resolved_session = session_dir.expanduser().resolve()
    resolved_home = home.expanduser().resolve() if home is not None else None
    key = (normalized, resolved_session, resolved_home)
    with _PROCESS_LEASE_LOCK:
        seats = _PROCESS_LEASES.setdefault(key, {})
        if profile is not None:
            seats[base_full_seat] = {
                "profile_id": profile.profile_id,
                "weight": seat_load_weight(workgroup_name, agent_name),
                "model_key": model_key or "*",
            }
        else:
            seats.pop(base_full_seat, None)
            if not seats:
                _PROCESS_LEASES.pop(key, None)
        _write_process_lease_file(
            normalized, resolved_session, dict(seats), home=resolved_home, timestamp=timestamp
        )


def _session_matches_root(candidate: Path, root: Path) -> bool:
    return candidate == root or candidate.is_relative_to(
        root / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
    )


def refresh_process_oauth_lease_heartbeats(
    session_directory: Path | None = None,
    *,
    home: Path | None = None,
    now: float | None = None,
) -> int:
    """Refresh `heartbeat_at` on this process's exclusive lease files (called every 60s)."""
    timestamp = time.time() if now is None else now
    target_root = (
        session_directory.expanduser().resolve() if session_directory is not None else None
    )
    target_home = home.expanduser().resolve() if home is not None else None
    refreshed = 0
    with _PROCESS_LEASE_LOCK:
        for (normalized, sess_dir, lease_home), seats in _PROCESS_LEASES.items():
            if (
                seats
                and (target_root is None or _session_matches_root(sess_dir, target_root))
                and (target_home is None or lease_home == target_home)
            ):
                _write_process_lease_file(
                    normalized, sess_dir, dict(seats), home=lease_home, timestamp=timestamp
                )
                refreshed += 1
    return refreshed


def unlink_process_oauth_leases(
    session_directory: Path | None = None,
    *,
    home: Path | None = None,
) -> int:
    """Unlink this process's exclusive lease files on normal exit or workflow shutdown."""
    target_root = (
        session_directory.expanduser().resolve() if session_directory is not None else None
    )
    target_home = home.expanduser().resolve() if home is not None else None
    removed = 0
    with _PROCESS_LEASE_LOCK:
        to_remove = [
            key
            for key in list(_PROCESS_LEASES)
            if (target_root is None or _session_matches_root(key[1], target_root))
            and (target_home is None or key[2] == target_home)
        ]
        for key in to_remove:
            _PROCESS_LEASES.pop(key, None)
            normalized, sess_dir, lease_home = key
            lease_path = _process_lease_path(normalized, sess_dir, home=lease_home)
            with suppress(OSError):
                if lease_path.exists():
                    removed += 1
                lease_path.unlink(missing_ok=True)
            invalidate_stat_cached_json(lease_path)
    return removed


def unlink_session_process_oauth_leases(
    session_directory: Path,
    *,
    pids: Collection[int] = (),
    home: Path | None = None,
) -> int:
    """Unlink lease files belonging to `session_directory` (and nested subworkflows) on stop."""
    target_root = session_directory.expanduser().resolve()
    target_pids = {int(p) for p in pids if isinstance(p, int) and p > 0}
    current_host = socket.gethostname()
    removed = unlink_process_oauth_leases(target_root, home=home)
    for harness in _HARNESS_ORDER:
        leases_dir = _leases_directory(harness, home=home)
        if not leases_dir.is_dir():
            continue
        with suppress(OSError), os.scandir(leases_dir) as entries:
            for entry in entries:
                if not entry.name.endswith(".json") or not entry.is_file():
                    continue
                lease_path = Path(entry.path)
                doc = read_stat_cached_json(lease_path)
                if not isinstance(doc, Mapping):
                    continue
                raw_sess = str(doc.get("session_dir") or "").strip()
                if not raw_sess:
                    continue
                with suppress(OSError):
                    doc_sess = Path(raw_sess).expanduser().resolve()
                    if not _session_matches_root(doc_sess, target_root):
                        continue
                    entry_host = str(doc.get("host") or "").strip()
                    raw_pid = doc.get("pid")
                    same_host = not entry_host or entry_host == current_host
                    should_unlink = not target_pids or (
                        isinstance(raw_pid, int)
                        and (raw_pid in target_pids or (same_host and not is_pid_alive(raw_pid)))
                    )
                    if should_unlink:
                        lease_path.unlink(missing_ok=True)
                        invalidate_stat_cached_json(lease_path)
                        removed += 1
    return removed


atexit.register(unlink_process_oauth_leases)


def _prune_occupancy_keys(
    normalized: str,
    occupancy_keys: Collection[str],
    *,
    home: Path | None = None,
    now: float | None = None,
) -> None:
    """Remove specific `session_dir::seat` entries from this process's own lease cache (never creates TUI ghost leases)."""
    if not occupancy_keys or normalized not in ISOLATED_PROFILE_HARNESSES:
        return
    timestamp = time.time() if now is None else now
    resolved_home = home.expanduser().resolve() if home is not None else None
    drop_set = set(occupancy_keys)
    with _PROCESS_LEASE_LOCK:
        for key in list(_PROCESS_LEASES):
            k_norm, k_sess, k_home = key
            if k_norm != normalized or k_home != resolved_home:
                continue
            seats = _PROCESS_LEASES[key]
            mutated = False
            for seat in list(seats):
                if f"{k_sess}::{seat}" in drop_set:
                    seats.pop(seat, None)
                    mutated = True
            if mutated:
                if not seats:
                    _PROCESS_LEASES.pop(key, None)
                _write_process_lease_file(
                    normalized, k_sess, dict(seats), home=resolved_home, timestamp=timestamp
                )


def release_member_session_oauth_lease(
    harness_key: str,
    workflow_directory: Path | None,
    workgroup_name: str,
    agent_name: str,
    *,
    keep_exhausted_lease: bool = False,
    home: Path | None = None,
) -> None:
    """Immediately drop active occupancy (and seat lease unless `keep_exhausted_lease=True`) (#71/#94)."""
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES or workflow_directory is None:
        return
    lease_dir = workflow_directory.expanduser().resolve()
    _, _, _, base_full = normalize_member_base_seat(workgroup_name, agent_name)
    _sync_seat_occupancy(
        normalized,
        session_dir=lease_dir,
        base_full_seat=base_full,
        workgroup_name=workgroup_name,
        agent_name=agent_name,
        profile=None,
        home=home,
    )
    pool_file = session_harness_dir(normalized, lease_dir) / _SESSION_OAUTH_PROFILES_FILENAME
    if not pool_file.is_file():
        return
    with suppress(OSError, TimeoutError), mutate_locked_private_json(pool_file) as payload:
        leases = _parse_leases(payload.get("seat_leases"))
        existing = leases.get(base_full)
        if existing is None:
            return
        if keep_exhausted_lease:
            leases[base_full] = existing.model_copy(update={"lease_state": "quota_exhausted"})
        else:
            leases.pop(base_full, None)
        _write_leases(payload, leases)


# -------------------------------------------------------------------------
# Pool discovery, read-only queries, functional ranking & lease lifecycle
# -------------------------------------------------------------------------


def _extract_pool_order(raw_policy: Mapping[str, object] | None) -> tuple[str, ...]:
    if not isinstance(raw_policy, Mapping):
        return ()
    raw_order = _parse_str_list(raw_policy.get("pool_order"))
    if raw_order:
        return tuple(dict.fromkeys(raw_order))
    legacy_name = str(raw_policy.get("pool_name") or "").strip()
    return (legacy_name,) if legacy_name else ()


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
            if pid not in ordered_ids:
                ordered_ids.append(pid)
                ranks[pid] = pool_idx
                if pid in by_id:
                    enabled.append(by_id[pid])
    return (tuple(ordered_ids), tuple(enabled), ranks)


def describe_session_oauth_pool(
    harness_key: str,
    session_directory: Path | None = None,
    *,
    home: Path | None = None,
    now: float | None = None,
) -> SessionOAuthPoolSnapshot:
    """Resolve the effective session OAuth pool snapshot cleanly across orthogonal routing fields."""
    normalized = normalize_budget_harness_key(harness_key)
    saved = (
        list_account_profiles(normalized, home=home, now=now)
        if normalized in ISOLATED_PROFILE_HARNESSES
        else ()
    )
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return SessionOAuthPoolSnapshot(normalized, False, (), (), {}, {})
    by_id = {profile.profile_id: profile for profile in saved}
    named_pools, default_pool, pools_updated_at = _read_named_pools_doc(normalized, home=home)

    raw_policy, raw_assignments, raw_leases = (
        _locate_pool_payloads(normalized, session_directory)
        if session_directory is not None
        else (None, None, None)
    )
    assignments = _parse_str_map((raw_assignments or {}).get("assignments"))
    seat_leases = _parse_leases((raw_leases or {}).get("seat_leases"))
    updated_at = opt_float((raw_policy or raw_assignments or {}).get("updated_at")) or 0.0
    pool_configured_at = opt_float((raw_policy or {}).get("pool_configured_at")) or 0.0

    explicit_all = bool((raw_policy or {}).get("explicit_all") is True)
    pool_order = _extract_pool_order(raw_policy)
    enabled_ids = _parse_str_list((raw_policy or {}).get("enabled_profiles"))

    # 1. Explicit `<harness>:all` ALWAYS enables all saved profiles and NEVER falls back to `default_pool`.
    if explicit_all:
        all_ids = tuple(profile.profile_id for profile in saved)
        return SessionOAuthPoolSnapshot(
            harness=normalized,
            restrict_profiles=False,
            configured_profile_ids=all_ids,
            enabled_profiles=saved,
            assignments=assignments,
            seat_leases=seat_leases,
            pool_order=(),
            explicit_all=True,
            profile_pool_ranks={pid: 0 for pid in all_ids},
            updated_at=updated_at,
            pool_configured_at=pool_configured_at,
        )

    # 2. Explicit named `pool_order` (from `--account-pool` or TUI selection) drains pools in exact order.
    if pool_order:
        expanded_ids, expanded_profiles, ranks = _expand_named_pools(pool_order, named_pools, by_id)
        if expanded_ids:
            return SessionOAuthPoolSnapshot(
                harness=normalized,
                restrict_profiles=True,
                configured_profile_ids=expanded_ids,
                enabled_profiles=expanded_profiles,
                assignments=assignments,
                seat_leases=seat_leases,
                pool_order=pool_order,
                explicit_all=False,
                profile_pool_ranks=ranks,
                updated_at=max(updated_at, pools_updated_at),
                pool_configured_at=max(pool_configured_at, pools_updated_at),
            )
        # Fallback to persisted `enabled_profiles` snapshot if named pool was later removed from `pools.json`.
        if enabled_ids is not None:
            enabled = tuple(by_id[pid] for pid in enabled_ids if pid in by_id)
            return SessionOAuthPoolSnapshot(
                harness=normalized,
                restrict_profiles=True,
                configured_profile_ids=tuple(enabled_ids),
                enabled_profiles=enabled,
                assignments=assignments,
                seat_leases=seat_leases,
                pool_order=pool_order,
                explicit_all=False,
                profile_pool_ranks={pid: 0 for pid in enabled_ids},
                updated_at=updated_at,
                pool_configured_at=pool_configured_at,
            )

    # 3. Explicit profile list (from `--account-profile` or TUI toggle/reorder).
    if enabled_ids is not None:
        enabled = tuple(by_id[pid] for pid in enabled_ids if pid in by_id)
        return SessionOAuthPoolSnapshot(
            harness=normalized,
            restrict_profiles=True,
            configured_profile_ids=tuple(enabled_ids),
            enabled_profiles=enabled,
            assignments=assignments,
            seat_leases=seat_leases,
            pool_order=(),
            explicit_all=False,
            profile_pool_ranks={pid: 0 for pid in enabled_ids},
            updated_at=updated_at,
            pool_configured_at=pool_configured_at,
        )

    # 4. Unconfigured session: apply `pools.json` `default_pool` if defined, else all saved profiles.
    if default_pool is not None and default_pool in named_pools:
        expanded_ids, expanded_profiles, ranks = _expand_named_pools(
            (default_pool,), named_pools, by_id
        )
        if expanded_profiles:
            return SessionOAuthPoolSnapshot(
                harness=normalized,
                restrict_profiles=True,
                configured_profile_ids=expanded_ids,
                enabled_profiles=expanded_profiles,
                assignments=assignments,
                seat_leases=seat_leases,
                pool_order=(default_pool,),
                explicit_all=False,
                profile_pool_ranks=ranks,
                updated_at=max(updated_at, pools_updated_at),
                pool_configured_at=max(pool_configured_at, pools_updated_at),
            )

    all_ids = tuple(profile.profile_id for profile in saved)
    return SessionOAuthPoolSnapshot(
        harness=normalized,
        restrict_profiles=False,
        configured_profile_ids=all_ids,
        enabled_profiles=saved,
        assignments=assignments,
        seat_leases=seat_leases,
        pool_order=(),
        explicit_all=False,
        profile_pool_ranks={pid: 0 for pid in all_ids},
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
        is_profile_quota_healthy(normalized, profile, model=model, home=home, now=now)
        for profile in pool.enabled_profiles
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
        profile
        for profile in pool.enabled_profiles
        if is_profile_quota_healthy(normalized, profile, model=model, home=home)
    ]
    cooling = [profile for profile in pool.enabled_profiles if profile not in healthy]
    return (tuple([*healthy, *cooling]), pool.restrict_profiles)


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


def _weighted_profile_loads(
    normalized: str,
    pool: SessionOAuthPoolSnapshot,
    *,
    exclude_seat: str = "",
    exclude_session_dir: Path | None = None,
    entries_override: Mapping[str, Mapping[str, object]] | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> dict[str, float]:
    """Compute per-profile weighted seat load.

    Strictly distinguishes `entries_override=None` (read disk) from `entries_override={}`
    (explicitly empty live occupancy, which NEVER falls back to stale historical `seat_leases`).
    """
    loads: dict[str, float] = {}
    exclude_occupancy_key = (
        f"{exclude_session_dir.expanduser().resolve()}::{exclude_seat}"
        if (exclude_seat and exclude_session_dir is not None)
        else ""
    )
    if entries_override is not None:
        live_entries: Mapping[str, Mapping[str, object]] = entries_override
        allow_lease_fallback = False
    else:
        leases_dir = _leases_directory(normalized, home=home)
        live_entries = read_live_occupancy_entries(normalized, home=home, now=now)
        allow_lease_fallback = not leases_dir.is_dir()

    for occ_key, entry in live_entries.items():
        if exclude_occupancy_key and occ_key == exclude_occupancy_key:
            continue
        profile_id = str(entry.get("profile_id") or "").strip()
        if not profile_id:
            continue
        weight = opt_float(entry.get("weight")) or 1.0
        loads[profile_id] = loads.get(profile_id, 0.0) + max(0.0, weight)

    if allow_lease_fallback:
        healthy_ids = {
            p.profile_id
            for p in pool.enabled_profiles
            if is_profile_quota_healthy(normalized, p, home=home, now=now)
        }
        for seat, lease in pool.seat_leases.items():
            if (
                seat != exclude_seat
                and lease.lease_state != "quota_exhausted"
                and lease.profile_id in healthy_ids
            ):
                loads[lease.profile_id] = loads.get(lease.profile_id, 0.0) + seat_load_weight(
                    "", seat
                )
    return loads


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
) -> list[ProfileRunwayAssessment]:
    """Pure deterministic ranking: user-specified `pool_order`, within-pool waterfall by `min(weekly_reset, membership_expires_at)`, symmetric concurrency-cap spillover."""
    assessed = [
        assessment
        for profile in candidates
        if (
            assessment := evaluate_profile_runway_slack(
                normalized,
                profile,
                model=model,
                active_seat_count=loads.get(profile.profile_id, 0.0),
                home=home,
                now=now,
            )
        )
        is not None
    ]
    if not assessed:
        return []
    cap = max(1.0, float(concurrency_cap))
    weight = max(0.0, float(seat_weight))
    order_index = {item.profile.profile_id: idx for idx, item in enumerate(assessed)}

    def sort_key(item: ProfileRunwayAssessment) -> tuple[object, ...]:
        pid = item.profile.profile_id
        projected = max(0.0, item.active_seat_count) + weight
        over_cap = 0 if projected <= cap + 1e-9 else 1
        overflow_tier = 0 if over_cap == 0 else int(max(0.0, projected - 1e-9) // cap)
        deadline = (
            item.effective_deadline_at if item.effective_deadline_at is not None else float("inf")
        )
        return (
            item.pi_tier,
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
    entries_override: Mapping[str, Mapping[str, object]] | None = None,
    concurrency_cap: int | None = None,
) -> tuple[SavedAccountProfile | None, ProfileRunwayAssessment | None, bool]:
    """Select the target profile for a seat, preserving healthy warm leases unless explicitly pinned or `allow_switch=True`."""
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
    by_id = {profile.profile_id: profile for profile in pool.enabled_profiles}
    lease = pool.seat_leases.get(base_full)
    excluded = set(exclude_ids)

    # Explicit seat pin is strictly orthogonal to enabled pool: allow pinning a standby saved profile too.
    if explicit and explicit not in excluded:
        pinned = by_id.get(explicit)
        if pinned is None:
            pinned = next(
                (
                    p
                    for p in list_account_profiles(normalized, home=home, now=now)
                    if p.profile_id == explicit
                ),
                None,
            )
        if pinned is not None:
            pinned_assessment = evaluate_profile_runway_slack(
                normalized, pinned, model=default_model, home=home, now=now
            )
            if pinned_assessment is not None:
                return (pinned, pinned_assessment, True)

    if not pool.enabled_profiles:
        return (None, None, False)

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

    candidates = [
        profile for profile in pool.enabled_profiles if profile.profile_id not in excluded
    ]
    if not candidates:
        return (None, None, False)
    seat_weight = seat_load_weight(workgroup_name, agent_name)
    cap = float(
        concurrency_cap
        if concurrency_cap is not None
        else effective_account_concurrency_cap(session_dir)
    )
    loads = _weighted_profile_loads(
        normalized,
        pool,
        exclude_seat=base_full,
        exclude_session_dir=session_dir,
        entries_override=entries_override,
        home=home,
        now=now,
    )
    ranked = _rank_candidates(
        normalized,
        candidates,
        model=default_model,
        loads=loads,
        pool_ranks=pool.profile_pool_ranks or {},
        seat_weight=seat_weight,
        concurrency_cap=cap,
        home=home,
        now=now,
    )
    if not ranked:
        return (None, None, False)

    return (ranked[0].profile, ranked[0], False)


def resolve_member_session_oauth_profile_id(
    harness_key: str,
    workflow_directory: Path | None,
    workgroup_name: str,
    agent_name: str,
    *,
    default_model: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> str:
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return "default"
    base_now = time.time() if now is None else now
    pool = describe_session_oauth_pool(normalized, workflow_directory, home=home, now=base_now)
    if not pool.enabled_profiles and not pool.assignments:
        return (
            SIGNED_OUT_PROFILE_ID
            if pool.restrict_profiles
            else active_account_profile_id(normalized, home=home)
        )
    chosen, _, _ = _desired_seat_profile(
        normalized,
        pool,
        workgroup_name=workgroup_name,
        agent_name=agent_name,
        default_model=default_model,
        session_dir=workflow_directory,
        home=home,
        now=base_now,
    )
    if chosen is not None:
        return chosen.profile_id
    return (
        pool.enabled_profiles[0].profile_id
        if pool.enabled_profiles
        else (
            SIGNED_OUT_PROFILE_ID
            if pool.restrict_profiles
            else active_account_profile_id(normalized, home=home)
        )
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
    lease = pool.seat_leases.get(base_full)
    if lease is None:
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
    quota_snaps_by_harness: dict[str, list[tuple[str, tuple[int, int, int]]]] = {}
    if include_host_profiles:
        quota_dir = state_root_for_home(home) / "subscription_quota"
        with suppress(OSError), os.scandir(quota_dir) as entries:
            for entry in entries:
                name = entry.name
                if not name.endswith(".json"):
                    continue
                harness_prefix = name[:-5].split("--", 1)[0]
                if harness_prefix in _HARNESS_ORDER:
                    with suppress(OSError):
                        st = entry.stat()
                        quota_snaps_by_harness.setdefault(harness_prefix, []).append(
                            (name, (st.st_ino, st.st_mtime_ns, st.st_size))
                        )
    for harness in _HARNESS_ORDER:
        harness_dir = session_harness_dir(harness, session_directory)
        for filename in (
            _SESSION_OAUTH_PROFILES_FILENAME,
            SESSION_API_KEYS_FILENAME,
        ):
            signature.append(_fast_stat(harness_dir / filename))
        if include_host_profiles:
            signature.append(active_account_profile_stamp(harness, home=home))
            signature.append(_fast_stat(_named_pools_path(harness, home=home)))
            leases_dir = _leases_directory(harness, home=home)
            lease_stats: list[tuple[str, tuple[int, int, int]]] = []
            with suppress(OSError), os.scandir(leases_dir) as entries:
                for entry in entries:
                    if entry.name.endswith(".json"):
                        with suppress(OSError):
                            st = entry.stat()
                            lease_stats.append(
                                (entry.name, (st.st_ino, st.st_mtime_ns, st.st_size))
                            )
            signature.append(tuple(sorted(lease_stats)))
            signature.append(_fast_stat(quota_state_path(harness, home=home)))
            signature.append(tuple(sorted(quota_snaps_by_harness.get(harness, ()))))
    return tuple(signature)


def _any_profile_only_burst_cooling(
    normalized: str,
    profiles: Sequence[SavedAccountProfile],
    *,
    model: str | None,
    home: Path | None,
    now: float,
) -> bool:
    return any(
        profile_burst_cooldown_until(normalized, p.profile_id, model=model, home=home, now=now)
        is not None
        for p in profiles
    )


def _write_updated_seat_lease(
    payload: dict[str, object],
    leases: dict[str, _SeatProfileLease],
    *,
    base_full_seat: str,
    model_key: str,
    chosen: SavedAccountProfile,
    assessment: ProfileRunwayAssessment | None,
    now: float,
    update_last_turn: bool = False,
) -> None:
    existing = leases.get(base_full_seat)
    same_active_lease = bool(
        existing is not None
        and existing.profile_id == chosen.profile_id
        and existing.lease_state == "active"
    )
    updated_lease = _SeatProfileLease(
        profile_id=chosen.profile_id,
        model_key=model_key,
        pinned_at=existing.pinned_at if same_active_lease else now,
        fingerprint=chosen.fingerprint,
        organization_id=chosen.organization_id,
        lease_state="active",
        anchor_long_reset_at=(
            assessment.long_resets_at
            if (assessment is not None and assessment.long_resets_at is not None)
            else (existing.anchor_long_reset_at if same_active_lease else None)
        ),
        last_turn_at=now
        if update_last_turn
        else (existing.last_turn_at if same_active_lease else None),
    )
    if existing != updated_lease:
        leases[base_full_seat] = updated_lease
        _write_leases(payload, leases)


def _finish_lease_side_effects(
    normalized: str,
    *,
    workflow_directory: Path,
    base_full_seat: str,
    workgroup_name: str,
    agent_name: str,
    model_key: str,
    chosen: SavedAccountProfile | None,
    home: Path | None,
    now: float,
    sync_occupancy: bool = True,
) -> None:
    """Sync per-process lease file strictly OUTSIDE `pool_file` lock (thinking scrub runs in `AgentRuntime` after stop)."""
    if sync_occupancy:
        _sync_seat_occupancy(
            normalized,
            session_dir=workflow_directory,
            base_full_seat=base_full_seat,
            workgroup_name=workgroup_name,
            agent_name=agent_name,
            profile=chosen,
            model_key=model_key,
            home=home,
            now=now,
        )


def _overlay_session_leases_on_occupancy(
    live_occ: Mapping[str, Mapping[str, object]] | None,
    leases: Mapping[str, _SeatProfileLease],
    *,
    session_dir: Path,
    healthy_ids: set[str],
    now: float,
    occ_file_exists: bool,
    fresh_lease_window_seconds: float = 120.0,
) -> dict[str, Mapping[str, object]]:
    """Overlay freshly locked current-session `seat_leases` onto `live_occ` to close startup TOCTOU.

    Inside the `pool_file` lock critical section, concurrent seat startups write their newly bound
    `seat_leases` before syncing per-process `leases/*.json`. Overlaying fresh current-session
    leases ensures subsequent seats immediately observe the incremented per-account load and
    respect `concurrency_cap`.
    """
    merged: dict[str, Mapping[str, object]] = dict(live_occ) if live_occ is not None else {}
    prefix = f"{session_dir.expanduser().resolve()}::"
    for seat, lease in leases.items():
        if lease.lease_state == "quota_exhausted" or lease.profile_id not in healthy_ids:
            continue
        occ_key = f"{prefix}{seat}"
        recently_bound = (now - lease.pinned_at) <= fresh_lease_window_seconds or (
            lease.last_turn_at is not None
            and (now - lease.last_turn_at) <= fresh_lease_window_seconds
        )
        if not occ_file_exists or occ_key in merged or recently_bound:
            merged[occ_key] = {
                "profile_id": lease.profile_id,
                "weight": seat_load_weight("", seat),
            }
    return merged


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
    """Bind/refresh a seat lease and cross-session occupancy with zero nested locks."""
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
    lease_dir = workflow_directory.expanduser().resolve()
    clean_group, clean_agent, base_agent, base_full = normalize_member_base_seat(
        workgroup_name, agent_name
    )
    model_key = normalize_quota_model_key(default_model)
    pool_file = session_harness_dir(normalized, lease_dir) / _SESSION_OAUTH_PROFILES_FILENAME

    # Serialize multi-session cold starts selecting a new account via a short per-harness pool lock
    # covering "read leases/ -> select & persist seat_leases -> write leases/".
    peek_pool = describe_session_oauth_pool(normalized, lease_dir, home=home, now=base_now)
    peek_by_id = {profile.profile_id: profile for profile in peek_pool.enabled_profiles}
    peek_lease = peek_pool.seat_leases.get(base_full)
    peek_explicit = match_seat_assignment(
        peek_pool.assignments,
        clean_group=clean_group,
        clean_agent=clean_agent,
        base_agent=base_agent,
        base_full_seat=base_full,
        session_scope=lease_dir.name,
        node_label=default_node_label(),
    )
    warm_healthy = bool(
        peek_lease is not None
        and peek_lease.lease_state != "quota_exhausted"
        and peek_lease.profile_id in peek_by_id
        and (not peek_explicit or peek_explicit == peek_lease.profile_id)
        and is_profile_quota_healthy(
            normalized,
            peek_by_id[peek_lease.profile_id],
            model=default_model,
            home=home,
            now=base_now,
        )
    )
    needs_pool_lock = not warm_healthy and bool(peek_pool.enabled_profiles or peek_pool.assignments)

    chosen_profile: SavedAccountProfile | None = None
    should_sync_occupancy = False
    result_profile_id: str | None = None

    try:
        with ExitStack() as bind_stack:
            if needs_pool_lock:
                bind_lock = account_profile_lock_path(
                    normalized, "lease_bind", scope="pool", home=home
                )
                bind_stack.enter_context(exclusive_file_lock(bind_lock, timeout_seconds=2.5))

            occ_file_exists = _leases_directory(normalized, home=home).is_dir()
            live_occ: Mapping[str, Mapping[str, object]] | None = (
                read_live_occupancy_entries(normalized, home=home, now=base_now)
                if occ_file_exists
                else None
            )
            cap = effective_account_concurrency_cap(lease_dir)

            with mutate_locked_private_json(pool_file) as payload:
                pool = describe_session_oauth_pool(normalized, lease_dir, home=home, now=base_now)
                if not pool.enabled_profiles and not pool.assignments:
                    return (
                        SIGNED_OUT_PROFILE_ID
                        if pool.restrict_profiles
                        else active_account_profile_id(normalized, home=home)
                    )
                leases = _parse_leases(payload.get("seat_leases"))
                healthy_ids = {
                    p.profile_id
                    for p in pool.enabled_profiles
                    if is_profile_quota_healthy(
                        normalized, p, model=default_model, home=home, now=base_now
                    )
                }
                effective_occ = _overlay_session_leases_on_occupancy(
                    live_occ,
                    leases,
                    session_dir=lease_dir,
                    healthy_ids=healthy_ids,
                    now=base_now,
                    occ_file_exists=occ_file_exists,
                )
                chosen, assessment, _ = _desired_seat_profile(
                    normalized,
                    pool,
                    workgroup_name=workgroup_name,
                    agent_name=agent_name,
                    default_model=default_model,
                    session_dir=lease_dir,
                    home=home,
                    now=base_now,
                    entries_override=effective_occ,
                    concurrency_cap=cap,
                )
                old_lease = leases.get(base_full)
                by_id = {profile.profile_id: profile for profile in pool.enabled_profiles}
                if chosen is None:
                    # Short 60s burst-429 cooldowns must NOT mark live seats `quota_exhausted`.
                    if not _any_profile_only_burst_cooling(
                        normalized,
                        pool.enabled_profiles,
                        model=default_model,
                        home=home,
                        now=base_now,
                    ):
                        if old_lease is not None:
                            leases[base_full] = old_lease.model_copy(
                                update={"model_key": model_key, "lease_state": "quota_exhausted"}
                            )
                            _write_leases(payload, leases)
                        should_sync_occupancy = True
                    result_profile_id = (
                        old_lease.profile_id
                        if (old_lease and old_lease.profile_id in by_id)
                        else (
                            pool.enabled_profiles[0].profile_id
                            if pool.enabled_profiles
                            else SIGNED_OUT_PROFILE_ID
                        )
                    )
                else:
                    _write_updated_seat_lease(
                        payload,
                        leases,
                        base_full_seat=base_full,
                        model_key=model_key,
                        chosen=chosen,
                        assessment=assessment,
                        now=base_now,
                    )
                    chosen_profile = chosen
                    should_sync_occupancy = True
                    result_profile_id = chosen.profile_id

            if should_sync_occupancy:
                _finish_lease_side_effects(
                    normalized,
                    workflow_directory=lease_dir,
                    base_full_seat=base_full,
                    workgroup_name=workgroup_name,
                    agent_name=agent_name,
                    model_key=model_key,
                    chosen=chosen_profile,
                    home=home,
                    now=base_now,
                    sync_occupancy=sync_occupancy,
                )
    except (AccountLockTimeoutError, TimeoutError) as exc:
        logger.warning(
            "Lock contention binding {} OAuth lease for {}: {}; using read-only fallback.",
            normalized,
            base_full,
            exc,
        )
        return resolve_member_session_oauth_profile_id(
            normalized,
            lease_dir,
            workgroup_name,
            agent_name,
            default_model=default_model,
            home=home,
            now=base_now,
        )

    return result_profile_id or SIGNED_OUT_PROFILE_ID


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
    """Refresh turn timestamp and yield on concurrency overflow or clean fresh-conversation boundaries."""
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES or workflow_directory is None:
        return None
    now = time.time() if turn_completed_at is None else turn_completed_at
    lease_dir = workflow_directory.expanduser().resolve()
    _, _, _, base_full = normalize_member_base_seat(workgroup_name, agent_name)
    model_key = normalize_quota_model_key(model)
    pool_file = session_harness_dir(normalized, lease_dir) / _SESSION_OAUTH_PROFILES_FILENAME

    # Phase 1 (unlocked): pre-read live occupancy and concurrency cap (zero nested locks).
    occ_file_exists = _leases_directory(normalized, home=home).is_dir()
    live_occ: Mapping[str, Mapping[str, object]] | None = (
        read_live_occupancy_entries(normalized, home=home, now=now) if occ_file_exists else None
    )
    cap = effective_account_concurrency_cap(lease_dir)

    switched_profile: SavedAccountProfile | None = None
    sync_profile: SavedAccountProfile | None = None
    should_sync = False

    # Phase 2 (short `pool_file` lock only).
    try:
        with mutate_locked_private_json(pool_file) as payload:
            pool = describe_session_oauth_pool(normalized, lease_dir, home=home, now=now)
            if not pool.enabled_profiles and not pool.assignments:
                return None
            by_id = {profile.profile_id: profile for profile in pool.enabled_profiles}
            leases = _parse_leases(payload.get("seat_leases"))
            healthy_ids = {
                p.profile_id
                for p in pool.enabled_profiles
                if is_profile_quota_healthy(normalized, p, model=model, home=home, now=now)
            }
            effective_occ = _overlay_session_leases_on_occupancy(
                live_occ,
                leases,
                session_dir=lease_dir,
                healthy_ids=healthy_ids,
                now=now,
                occ_file_exists=occ_file_exists,
            )
            existing = leases.get(base_full)
            current_profile = by_id.get(profile_id)
            if current_profile is None:
                current_profile = next(
                    (
                        p
                        for p in list_account_profiles(normalized, home=home, now=now)
                        if p.profile_id == profile_id
                    ),
                    None,
                )
            desired, assessment, is_explicit = _desired_seat_profile(
                normalized,
                pool,
                workgroup_name=workgroup_name,
                agent_name=agent_name,
                default_model=model,
                session_dir=lease_dir,
                home=home,
                now=now,
                allow_switch=allow_conversation_switch,
                entries_override=effective_occ,
                concurrency_cap=cap,
            )
            loads = _weighted_profile_loads(
                normalized,
                pool,
                exclude_seat=base_full,
                exclude_session_dir=lease_dir,
                entries_override=effective_occ,
                home=home,
                now=now,
            )
            current_assessment = (
                evaluate_profile_runway_slack(
                    normalized,
                    current_profile,
                    model=model,
                    active_seat_count=loads.get(current_profile.profile_id, 0.0),
                    home=home,
                    now=now,
                )
                if current_profile is not None
                else None
            )
            should_switch = (
                desired is not None
                and desired.profile_id != profile_id
                and (
                    is_explicit
                    or allow_conversation_switch
                    or current_profile is None
                    or current_assessment is None
                    or not is_profile_quota_healthy(
                        normalized, current_profile, model=model, home=home, now=now
                    )
                )
            )
            if should_switch and desired is not None:
                _write_updated_seat_lease(
                    payload,
                    leases,
                    base_full_seat=base_full,
                    model_key=model_key,
                    chosen=desired,
                    assessment=assessment,
                    now=now,
                )
                switched_profile = desired
                sync_profile = desired
                should_sync = True
            elif current_profile is not None:
                burst_only = current_assessment is None and (
                    profile_burst_cooldown_until(
                        normalized, current_profile.profile_id, model=model, home=home, now=now
                    )
                    is not None
                )
                lease_state: Literal["active", "quota_exhausted"] = (
                    "active"
                    if (current_assessment is not None or burst_only)
                    else "quota_exhausted"
                )
                leases[base_full] = _SeatProfileLease(
                    profile_id=current_profile.profile_id,
                    model_key=model_key,
                    pinned_at=existing.pinned_at if existing else now,
                    fingerprint=current_profile.fingerprint,
                    organization_id=current_profile.organization_id,
                    lease_state=lease_state,
                    anchor_long_reset_at=(
                        current_assessment.long_resets_at
                        if (
                            current_assessment is not None
                            and current_assessment.long_resets_at is not None
                        )
                        else (existing.anchor_long_reset_at if existing else None)
                    ),
                    last_turn_at=now,
                )
                _write_leases(payload, leases)
                sync_profile = current_profile if lease_state == "active" else None
                should_sync = True
    except AccountLockTimeoutError as exc:
        logger.warning(
            "Lock contention reconciling {} OAuth lease for {}: {}; keeping current lease.",
            normalized,
            base_full,
            exc,
        )
        return None

    # Phase 3 (unlocked): sync per-process lease file.
    if should_sync:
        _finish_lease_side_effects(
            normalized,
            workflow_directory=lease_dir,
            base_full_seat=base_full,
            workgroup_name=workgroup_name,
            agent_name=agent_name,
            model_key=model_key,
            chosen=sync_profile,
            home=home,
            now=now,
        )
    return switched_profile.profile_id if switched_profile is not None else None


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
    """Failover to next healthy account or mark `quota_exhausted` (thinking scrub runs in `AgentRuntime` after stop)."""
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES or workflow_directory is None:
        return None
    base_now = time.time() if now is None else now
    lease_dir = workflow_directory.expanduser().resolve()
    _, _, _, base_full = normalize_member_base_seat(workgroup_name, agent_name)
    model_key = normalize_quota_model_key(model)
    pool_file = session_harness_dir(normalized, lease_dir) / _SESSION_OAUTH_PROFILES_FILENAME

    # Phase 1 (unlocked): pre-read live occupancy and concurrency cap.
    occ_file_exists = _leases_directory(normalized, home=home).is_dir()
    live_occ: Mapping[str, Mapping[str, object]] | None = (
        read_live_occupancy_entries(normalized, home=home, now=base_now)
        if occ_file_exists
        else None
    )
    cap = effective_account_concurrency_cap(lease_dir)

    chosen_profile: SavedAccountProfile | None = None
    old_profile: SavedAccountProfile | None = None
    should_sync = False

    # Phase 2 (short `pool_file` lock only).
    try:
        with mutate_locked_private_json(pool_file) as payload:
            pool = describe_session_oauth_pool(normalized, lease_dir, home=home, now=base_now)
            by_id = {profile.profile_id: profile for profile in pool.enabled_profiles}
            old_profile = by_id.get(exhausted_profile_id)
            leases = _parse_leases(payload.get("seat_leases"))
            healthy_ids = {
                p.profile_id
                for p in pool.enabled_profiles
                if p.profile_id != exhausted_profile_id
                and is_profile_quota_healthy(normalized, p, model=model, home=home, now=base_now)
            }
            effective_occ = _overlay_session_leases_on_occupancy(
                live_occ,
                leases,
                session_dir=lease_dir,
                healthy_ids=healthy_ids,
                now=base_now,
                occ_file_exists=occ_file_exists,
            )
            chosen, assessment, _ = _desired_seat_profile(
                normalized,
                pool,
                workgroup_name=workgroup_name,
                agent_name=agent_name,
                default_model=model,
                session_dir=lease_dir,
                home=home,
                now=base_now,
                exclude_ids={exhausted_profile_id},
                allow_switch=True,
                entries_override=effective_occ,
                concurrency_cap=cap,
            )
            if chosen is None:
                if not _any_profile_only_burst_cooling(
                    normalized, pool.enabled_profiles, model=model, home=home, now=base_now
                ):
                    previous = leases.get(base_full)
                    leases[base_full] = _SeatProfileLease(
                        profile_id=exhausted_profile_id,
                        model_key=model_key,
                        pinned_at=previous.pinned_at if previous else base_now,
                        fingerprint=old_profile.fingerprint if old_profile else "",
                        organization_id=old_profile.organization_id if old_profile else "",
                        lease_state="quota_exhausted",
                    )
                    _write_leases(payload, leases)
                    should_sync = True
            else:
                _write_updated_seat_lease(
                    payload,
                    leases,
                    base_full_seat=base_full,
                    model_key=model_key,
                    chosen=chosen,
                    assessment=assessment,
                    now=base_now,
                )
                chosen_profile = chosen
                should_sync = True
    except AccountLockTimeoutError as exc:
        logger.warning(
            "Lock contention during {} OAuth failover for {}: {}; skipping failover write.",
            normalized,
            base_full,
            exc,
        )
        return None

    # Phase 3 (unlocked): sync per-process lease file.
    if should_sync:
        _finish_lease_side_effects(
            normalized,
            workflow_directory=lease_dir,
            base_full_seat=base_full,
            workgroup_name=workgroup_name,
            agent_name=agent_name,
            model_key=model_key,
            chosen=chosen_profile,
            home=home,
            now=base_now,
        )
    return chosen_profile


def select_ephemeral_session_oauth_profile(
    harness_key: str,
    candidate_paths: Iterable[Path | None],
    *,
    shard_seed: str,
    default_model: str | None = None,
    exclude_profile_ids: Collection[str] = (),
    allow_unassessed_fallback: bool = True,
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
    candidates = [
        profile for profile in pool.enabled_profiles if profile.profile_id not in excluded
    ]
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
        loads=_weighted_profile_loads(normalized, pool, home=home, now=base_now),
        pool_ranks=pool.profile_pool_ranks or {},
        seat_weight=1.0,
        concurrency_cap=float(effective_account_concurrency_cap(resolved_session)),
        home=home,
        now=base_now,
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
    """Mutate orthogonal pool routing fields (`pool_order`, `explicit_all`, `enabled_profiles`, `assignments`)."""
    normalized = normalize_budget_harness_key(harness_key)
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return describe_session_oauth_pool(normalized, session_directory, home=home)
    enclosing_dir = _enclosing_session_dir(session_directory)
    touches_pool_policy = (
        enabled_profile_ids is not None
        or pool_order is not None
        or clear_pool_order
        or explicit_all is not None
    )
    owning_dir = (
        owning_session_dir(normalized, session_directory)
        if (touches_pool_policy and sync_coupled_sessions)
        else enclosing_dir
    )
    saved = list_account_profiles(normalized, home=home)
    by_id = {profile.profile_id: profile for profile in saved}
    now = time.time()
    pool_file = session_harness_dir(normalized, owning_dir) / _SESSION_OAUTH_PROFILES_FILENAME
    pruned_occ_keys: list[str] = []

    def _clean_assignments(raw_assignments: Mapping[str, str]) -> dict[str, str]:
        cleaned: dict[str, str] = {}
        for raw_key, raw_value in raw_assignments.items():
            if (clean_key := raw_key.strip().lower()) and (
                matched := _match_profile(saved, raw_value)
            ):
                cleaned[clean_key] = matched.profile_id
        return cleaned

    def _apply_policy_fields(
        target_payload: dict[str, object],
        *,
        target_dir: Path,
        deferred_seats: set[str],
    ) -> None:
        if explicit_all is True:
            target_payload["explicit_all"] = True
            target_payload.pop("enabled_profiles", None)
            target_payload.pop("pool_order", None)
            target_payload.pop("pool_name", None)
            target_payload["pool_configured_at"] = now
        else:
            if explicit_all is False:
                target_payload.pop("explicit_all", None)
            if pool_order is not None:
                clean_order = list(dict.fromkeys(p.strip() for p in pool_order if p.strip()))
                if clean_order:
                    target_payload["pool_order"] = clean_order
                    target_payload.pop("pool_name", None)
                    target_payload.pop("explicit_all", None)
                else:
                    target_payload.pop("pool_order", None)
                    target_payload.pop("pool_name", None)
                target_payload["pool_configured_at"] = now
            elif clear_pool_order:
                target_payload.pop("pool_order", None)
                target_payload.pop("pool_name", None)
            if enabled_profile_ids is not None:
                resolved = [
                    matched.profile_id
                    for token in enabled_profile_ids
                    if (matched := _match_profile(saved, token))
                ]
                target_payload["enabled_profiles"] = list(dict.fromkeys(resolved))
                target_payload.pop("explicit_all", None)
                target_payload["pool_configured_at"] = now

        # Compute allowed profile IDs for lease pruning (preserving pinned seats too).
        if target_payload.get("explicit_all") is True:
            allowed: set[str] = set(by_id)
        else:
            active_order = _extract_pool_order(target_payload)
            enabled_list = _parse_str_list(target_payload.get("enabled_profiles"))
            if active_order:
                named_pools, _, _ = _read_named_pools_doc(normalized, home=home)
                expanded_ids, _, _ = _expand_named_pools(active_order, named_pools, by_id)
                allowed = (
                    set(expanded_ids)
                    if expanded_ids
                    else (set(enabled_list) if enabled_list is not None else set(by_id))
                )
            else:
                allowed = set(enabled_list) if enabled_list is not None else set(by_id)
        pinned_ids = set(_parse_str_map(target_payload.get("assignments")).values())
        leases = _parse_leases(target_payload.get("seat_leases"))
        resolved_target = str(target_dir.expanduser().resolve())
        for seat, lease in list(leases.items()):
            if seat in deferred_seats:
                continue
            if (lease.profile_id not in allowed and lease.profile_id not in pinned_ids) or (
                not preserve_healthy_leases and lease.profile_id not in by_id
            ):
                leases.pop(seat, None)
                pruned_occ_keys.append(f"{resolved_target}::{seat}")
        _write_leases(target_payload, leases)
        target_payload["updated_at"] = now

    with mutate_locked_private_json(pool_file) as payload:
        if assignments is not None and enclosing_dir == owning_dir:
            cleaned_assignments = _clean_assignments(assignments)
            if cleaned_assignments:
                payload["assignments"] = cleaned_assignments
            else:
                payload.pop("assignments", None)
        _apply_policy_fields(
            payload, target_dir=owning_dir, deferred_seats=set(defer_lease_rebind_seats)
        )

    if assignments is not None and enclosing_dir != owning_dir:
        local_pool_file = (
            session_harness_dir(normalized, enclosing_dir) / _SESSION_OAUTH_PROFILES_FILENAME
        )
        with mutate_locked_private_json(local_pool_file) as local_payload:
            cleaned_assignments = _clean_assignments(assignments)
            if cleaned_assignments:
                local_payload["assignments"] = cleaned_assignments
            else:
                local_payload.pop("assignments", None)
            local_payload["updated_at"] = now

    if sync_coupled_sessions and touches_pool_policy:
        for sibling_dir in coupled_session_dirs(owning_dir):
            if sibling_dir != owning_dir:
                sibling_file = (
                    session_harness_dir(normalized, sibling_dir) / _SESSION_OAUTH_PROFILES_FILENAME
                )
                with (
                    suppress(OSError, TimeoutError),
                    mutate_locked_private_json(sibling_file) as sibling_payload,
                ):
                    _apply_policy_fields(
                        sibling_payload, target_dir=sibling_dir, deferred_seats=set()
                    )

    # Prune stale occupancy entries strictly outside `pool_file` locks.
    if pruned_occ_keys:
        _prune_occupancy_keys(normalized, pruned_occ_keys, home=home, now=now)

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
    pool = describe_session_oauth_pool(normalized, session_directory, home=home)
    current = list(pool.configured_profile_ids)
    if enabled and profile_id not in current:
        current.append(profile_id)
    elif not enabled:
        current = [existing_id for existing_id in current if existing_id != profile_id]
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
        for candidate_key in (
            selector,
            base_full,
            exact_full,
            base_agent,
            clean_agent,
            f"{scope_prefix}{base_full}",
            f"{scope_prefix}{exact_full}",
            f"{scope_prefix}{selector}",
        ):
            assignments.pop(candidate_key, None)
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
    """Shared parser splitting specs into `(harness, body, raw_chunk)` carrying active harness across comma chunks."""
    default_normalized = _SPEC_HARNESS_ALIASES.get(
        default_harness.strip().lower(), normalize_budget_harness_key(default_harness)
    )
    results: list[tuple[str, str, str]] = []
    for raw in specs:
        for group in raw.split(";"):
            active_harness = default_normalized
            for chunk in re.split(r"[\s,]+", group.strip()):
                if not chunk:
                    continue
                body = chunk
                if ":" in chunk:
                    prefix, remainder = chunk.split(":", 1)
                    if prefix.strip().lower() in _SPEC_HARNESS_ALIASES:
                        active_harness = _SPEC_HARNESS_ALIASES[prefix.strip().lower()]
                        body = remainder.strip()
                results.append((active_harness, body, chunk))
    return results


def parse_cli_account_pool_specs(
    specs: Sequence[str], *, default_harness: str = "pi"
) -> dict[str, tuple[str, ...]]:
    """Parse `--account-pool` specs preserving explicit pool order per harness (`all` clears restriction)."""
    parsed: dict[str, list[str]] = {}
    for harness, body, chunk in _split_harness_prefixed_chunks(
        specs, default_harness=default_harness
    ):
        if not body or "=" in body:
            raise ValueError(f"Invalid --account-pool spec: {chunk!r}")
        pool_list = parsed.setdefault(harness, [])
        if body.lower() == "all":
            pool_list.clear()
            pool_list.append("all")
        else:
            if "all" in pool_list:
                pool_list.remove("all")
            if body not in pool_list:
                pool_list.append(body)
    return {harness: tuple(names) for harness, names in parsed.items() if names}


def validate_cli_account_pool_specs(
    specs: Sequence[str], *, default_harness: str = "pi", home: Path | None = None
) -> dict[str, tuple[tuple[str, ...], tuple[str, ...]]]:
    """Validate `--account-pool` specs against `pools.json`, returning `{harness: (pool_order, resolved_ids)}`."""
    parsed = parse_cli_account_pool_specs(specs, default_harness=default_harness)
    resolved: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {}
    for harness, pool_names in parsed.items():
        if pool_names == ("all",):
            saved = list_account_profiles(harness, home=home)
            resolved[harness] = (("all",), tuple(p.profile_id for p in saved))
            continue
        named_pools, _ = list_named_account_pools(harness, home=home)
        saved = list_account_profiles(harness, home=home)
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
    """Apply validated `--account-pool` specs preserving explicit pool order or `<harness>:all`."""
    for harness, (pool_names, resolved_ids) in validate_cli_account_pool_specs(
        specs, default_harness=default_harness, home=home
    ).items():
        if pool_names == ("all",):
            configure_session_oauth_profiles(
                harness,
                session_directory,
                explicit_all=True,
                home=home,
            )
        else:
            configure_session_oauth_profiles(
                harness,
                session_directory,
                pool_order=pool_names,
                enabled_profile_ids=resolved_ids,
                explicit_all=False,
                home=home,
            )
        configure_session_oauth_mode(harness, session_directory)


def parse_cli_account_profile_specs(
    specs: Sequence[str], *, default_harness: str = "pi"
) -> dict[str, tuple[list[str], dict[str, str]]]:
    """Parse `--account-profile` specs keeping bare profile order strictly orthogonal to `<seat>=<profile>` pins."""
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
        elif body.lower() == "all":
            profile_ids.clear()
            profile_ids.append("all")
        else:
            if "all" in profile_ids:
                profile_ids.remove("all")
            if body not in profile_ids:
                profile_ids.append(body)
    return parsed


def validate_cli_account_profile_specs(
    specs: Sequence[str], *, default_harness: str = "pi", home: Path | None = None
) -> dict[str, tuple[list[str], dict[str, str]]]:
    parsed = parse_cli_account_profile_specs(specs, default_harness=default_harness)
    resolved: dict[str, tuple[list[str], dict[str, str]]] = {}
    for harness, (profile_ids, assignments) in parsed.items():
        saved = list_account_profiles(harness, home=home)
        if profile_ids == ["all"]:
            resolved_ids = ["all"]
        else:
            if not saved and (profile_ids or any(assignments.values())):
                raise ValueError(f"No saved account profiles found for harness {harness!r}.")
            resolved_ids = []
            for token in profile_ids:
                matched = _match_profile(saved, token)
                if matched is None:
                    raise ValueError(f"Unknown {harness} account profile {token!r}.")
                if matched.profile_id not in resolved_ids:
                    resolved_ids.append(matched.profile_id)
        resolved_assignments: dict[str, str] = {}
        for seat, token in assignments.items():
            if not token:
                resolved_assignments[seat] = ""
                continue
            matched = _match_profile(saved, token)
            if matched is None:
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
    """Apply `--account-profile` specs without letting seat pins wipe `--account-pool` or enabled profiles."""
    for harness, (profile_ids, assignments) in validate_cli_account_profile_specs(
        specs, default_harness=default_harness, home=home
    ).items():
        existing_pool = describe_session_oauth_pool(harness, session_directory, home=home)
        merged_assignments: dict[str, str] | None = None
        if assignments:
            merged_assignments = dict(existing_pool.assignments)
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
                enabled_profile_ids=profile_ids if profile_ids else None,
                clear_pool_order=bool(profile_ids),
                explicit_all=False if profile_ids else None,
                assignments=merged_assignments,
                home=home,
            )
        configure_session_oauth_mode(harness, session_directory)


def _has_persisted_session_oauth_config(session_directory: Path) -> bool:
    """Return `True` when any harness has persisted session pool or profile routing on disk."""
    policy_keys = ("enabled_profiles", "pool_order", "pool_name", "explicit_all")
    for harness in _HARNESS_ORDER:
        raw_policy, raw_assignments, _ = _locate_pool_payloads(harness, session_directory)
        if isinstance(raw_policy, Mapping) and any(k in raw_policy for k in policy_keys):
            return True
        if isinstance(raw_assignments, Mapping) and bool(
            _parse_str_map(raw_assignments.get("assignments"))
        ):
            return True
    return False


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
    session_directory: Path,
    *,
    fallback_specs: Sequence[str] = (),
    home: Path | None = None,
) -> tuple[str, ...]:
    """Export `--account-pool` specs preserving named `pool_order` or explicit `all`."""
    output: list[str] = []
    for harness in _HARNESS_ORDER:
        pool = describe_session_oauth_pool(harness, session_directory, home=home)
        short_name = SHORT_HARNESS[harness]
        if pool.explicit_all:
            output.append(f"{short_name}:all")
        elif pool.pool_order:
            output.append(f"{short_name}:{','.join(pool.pool_order)}")
    if output:
        return _normalize_exported_specs(output)
    if _has_persisted_session_oauth_config(session_directory):
        return ()
    return _normalize_exported_specs(fallback_specs)


def export_session_account_profile_specs(
    session_directory: Path,
    *,
    fallback_specs: Sequence[str] = (),
    include_assignments: bool = True,
    home: Path | None = None,
) -> tuple[str, ...]:
    """Export `--account-profile` specs (skipping profile lists already carried by named `pool_order`)."""
    output: list[str] = []
    for harness in _HARNESS_ORDER:
        pool = describe_session_oauth_pool(harness, session_directory, home=home)
        short_name = SHORT_HARNESS[harness]
        if pool.restrict_profiles and not pool.pool_order:
            for profile_id in pool.configured_profile_ids:
                output.append(f"{short_name}:{profile_id}")
        if include_assignments:
            for seat, profile_id in sorted(pool.assignments.items()):
                output.append(f"{short_name}:{seat}={profile_id}")
    if output:
        return _normalize_exported_specs(output, include_assignments=include_assignments)
    if _has_persisted_session_oauth_config(session_directory):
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
    """Propagate outer session pool routing (`pool_order`, `explicit_all`, profiles, scoped pins, concurrency cap) to a child session."""
    seeded: dict[str, tuple[str, ...]] = {}
    protected_harnesses: set[str] = set()
    child_prefix = f"{child_session_directory.expanduser().resolve().name.lower()}:"
    for harness in _HARNESS_ORDER:
        parent_auth = describe_session_auth(harness, parent_session_directory)
        if parent_auth.mode == CredentialMode.API_KEY:
            protected_harnesses.add(harness)
            continue
        parent_pool = describe_session_oauth_pool(harness, parent_session_directory, home=home)
        scoped_child_assignments = {
            stripped: profile_id
            for key, profile_id in parent_pool.assignments.items()
            if key.startswith(child_prefix) and (stripped := key.removeprefix(child_prefix).strip())
        }
        if (
            parent_pool.explicit_all
            or parent_pool.pool_order
            or parent_pool.restrict_profiles
            or scoped_child_assignments
        ):
            configure_session_oauth_profiles(
                harness,
                child_session_directory,
                pool_order=parent_pool.pool_order if parent_pool.pool_order else None,
                enabled_profile_ids=(
                    parent_pool.configured_profile_ids
                    if (parent_pool.restrict_profiles and not parent_pool.explicit_all)
                    else None
                ),
                explicit_all=True if parent_pool.explicit_all else None,
                assignments=scoped_child_assignments or None,
                sync_coupled_sessions=False,
                home=home,
            )
            seeded[harness] = parent_pool.configured_profile_ids
            protected_harnesses.add(harness)
    if fallback_pool_specs:
        filtered_pool_specs = [
            f"{short_harness_name(harness)}:{body}"
            for harness, body, _ in _split_harness_prefixed_chunks(
                fallback_pool_specs, default_harness=default_harness
            )
            if harness not in protected_harnesses and body
        ]
        if filtered_pool_specs:
            apply_cli_session_account_pools(
                child_session_directory,
                filtered_pool_specs,
                default_harness=default_harness,
                home=home,
            )
            for harness in _HARNESS_ORDER:
                if harness in protected_harnesses:
                    continue
                child_pool = describe_session_oauth_pool(
                    harness, child_session_directory, home=home
                )
                if child_pool.pool_order or child_pool.explicit_all:
                    seeded[harness] = child_pool.configured_profile_ids
    if fallback_specs:
        filtered_profile_specs = [
            f"{short_harness_name(harness)}:{body}"
            for harness, body, _ in _split_harness_prefixed_chunks(
                fallback_specs, default_harness=default_harness
            )
            if harness not in protected_harnesses
            and body
            and (harness not in seeded or "=" in body)
        ]
        if filtered_profile_specs:
            apply_cli_session_account_profiles(
                child_session_directory,
                filtered_profile_specs,
                default_harness=default_harness,
                home=home,
            )
            for harness in _HARNESS_ORDER:
                if harness in protected_harnesses:
                    continue
                child_pool = describe_session_oauth_pool(
                    harness, child_session_directory, home=home
                )
                if child_pool.restrict_profiles or child_pool.explicit_all:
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
    """Return the enclosing session root walking up `subworkflows/` without crossing outer RSI links."""
    current = session_directory.expanduser().resolve()
    for _ in range(4):
        if current.parent.name != WorkflowConfig.SUBWORKFLOWS_DIR_NAME:
            break
        current = current.parent.parent
    return current


def owning_session_dir(normalized: str, session_directory: Path) -> Path:
    return resolve_owning_pool_session_dir(
        normalized,
        session_directory,
        filenames=(_SESSION_OAUTH_PROFILES_FILENAME,),
        prefer_enclosing_root=True,
    )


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
    for harness_dir in candidate_session_harness_dirs("antigravity", root):
        add(harness_dir.parent.parent.parent)
    if (parent_outer := read_parent_outer_session_dir(root)) is not None:
        add(parent_outer)

    for candidate_outer in list(ordered):
        for managed_inner in find_managed_inner_directories(candidate_outer):
            add(managed_inner)
        parent_container = candidate_outer.parent
        if parent_container.is_dir():
            with suppress(OSError):
                scanned = 0
                for sibling in sorted(parent_container.iterdir()):
                    if scanned >= _MAX_SIBLING_COUPLED_SCAN:
                        break
                    if not sibling.is_dir():
                        continue
                    scanned += 1
                    pointer = (
                        sibling / WorkflowConfig.RUNTIME_DIR_NAME / PARENT_OUTER_SESSION_FILENAME
                    )
                    if (
                        pointer.is_file()
                        and read_parent_outer_session_dir(sibling) == candidate_outer
                    ):
                        add(sibling)
    return tuple(ordered)


def _locate_pool_payloads(
    normalized: str, session_directory: Path
) -> tuple[Mapping[str, object] | None, Mapping[str, object] | None, Mapping[str, object] | None]:
    candidates = candidate_session_harness_dirs(normalized, session_directory)
    raw_leases = (
        doc
        if candidates
        and isinstance(
            doc := read_stat_cached_json(candidates[0] / _SESSION_OAUTH_PROFILES_FILENAME),
            Mapping,
        )
        else None
    )
    enclosing_harness_dir = session_harness_dir(
        normalized, _enclosing_session_dir(session_directory)
    )
    raw_assignments = (
        enclosing_doc
        if isinstance(
            enclosing_doc := read_stat_cached_json(
                enclosing_harness_dir / _SESSION_OAUTH_PROFILES_FILENAME
            ),
            Mapping,
        )
        else None
    )
    if (
        (raw_assignments is None or "assignments" not in raw_assignments)
        and candidates
        and candidates[0] != enclosing_harness_dir
        and raw_leases is not None
        and "assignments" in raw_leases
    ):
        raw_assignments = raw_leases
    docs = [
        doc
        for harness_dir in candidates
        if isinstance(
            doc := read_stat_cached_json(harness_dir / _SESSION_OAUTH_PROFILES_FILENAME),
            Mapping,
        )
    ]
    policy_keys = ("enabled_profiles", "pool_order", "pool_name", "explicit_all")
    policy_docs = [(idx, doc) for idx, doc in enumerate(docs) if any(k in doc for k in policy_keys)]
    if policy_docs:
        raw_policy = max(
            policy_docs,
            key=lambda item: (opt_float(item[1].get("pool_configured_at")) or 0.0, item[0]),
        )[1]
    else:
        raw_policy = docs[-1] if docs else None
    return (raw_policy, raw_assignments, raw_leases)


def _match_profile(saved: Sequence[SavedAccountProfile], token: str) -> SavedAccountProfile | None:
    needle = token.strip().lower()
    if not needle:
        return None
    for profile in saved:
        if profile.profile_id.lower() == needle or profile.label.strip().lower() == needle:
            return profile
    return next((profile for profile in saved if needle in profile.label.strip().lower()), None)


def normalize_node_host(raw: str | None) -> str:
    token = (raw or "").strip().rsplit("@", 1)[-1].split(":", 1)[0].strip()
    return token.split(".", 1)[0] if token else ""


def default_node_label() -> str:
    return (
        normalize_node_host(os.environ.get("FORERSI_NODE_LABEL") or socket.gethostname()) or "local"
    )


def _fast_stat(path: Path) -> tuple[int, int, int] | None:
    try:
        stat_result = path.stat()
        return (stat_result.st_ino, stat_result.st_mtime_ns, stat_result.st_size)
    except OSError:
        return None


def _parse_str_list(raw: object) -> list[str] | None:
    if not isinstance(raw, list):
        return None
    return [cleaned for item in raw if isinstance(item, str) and (cleaned := item.strip())]


def _parse_str_map(raw: object) -> dict[str, str]:
    if not isinstance(raw, Mapping):
        return {}
    return {
        clean_key: clean_value
        for key, value in raw.items()
        if isinstance(key, str)
        and isinstance(value, str)
        and (clean_key := key.strip().lower())
        and (clean_value := value.strip())
    }


def _parse_leases(raw: object) -> dict[str, _SeatProfileLease]:
    leases: dict[str, _SeatProfileLease] = {}
    if not isinstance(raw, Mapping):
        return leases
    for seat, value in raw.items():
        if isinstance(seat, str) and isinstance(value, Mapping):
            with suppress(ValueError):
                lease = _SeatProfileLease.model_validate(value)
                if lease.profile_id.strip():
                    leases[seat.strip().lower()] = lease
    return leases


def _write_leases(payload: dict[str, object], leases: Mapping[str, _SeatProfileLease]) -> None:
    if not leases:
        payload.pop("seat_leases", None)
        return
    payload["seat_leases"] = {
        seat: lease.model_dump(mode="json") for seat, lease in sorted(leases.items())
    }


def opt_float(value: object) -> float | None:
    return float(value) if isinstance(value, int | float) and not isinstance(value, bool) else None
