# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""TUI and `--ssh` account pool snapshot builder, disk seat scanner, health summaries, and CLI."""

from __future__ import annotations

import argparse
import asyncio
import base64
import json
import sys
import time
from collections.abc import Coroutine, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path
from typing import Any, Literal

from loguru import logger
from pydantic import BaseModel, ConfigDict, Field, model_validator

from forersi.config import AgentConfig, WorkflowConfig
from forersi.sessions.location import (
    is_remote_ssh_mirror_directory,
    owns_native_harness_storage,
    read_session_workflow_record,
)
from forersi.utils.paths import read_json_object, write_private_text
from forersi.workflow_runtimes.exploration_pool.task_state import (
    normalize_budget_harness_key,
    read_latest_task_revision,
)
from forersi.workflow_runtimes.monitoring.budget_pacing import (
    parse_quota_stop_actor_and_model,
    read_saved_paused_at_epoch,
)

from .account_pool import (
    SHORT_HARNESS,
    SessionOAuthPoolSnapshot,
    configure_session_oauth_profiles,
    coupled_session_dirs,
    default_node_label,
    delete_named_account_pool,
    describe_session_oauth_pool,
    effective_account_concurrency_cap,
    list_named_account_pools,
    list_session_enabled_profiles,
    normalize_node_host,
    opt_float,
    owning_session_dir,
    resolve_member_session_oauth_profile_id,
    save_named_account_pool,
    set_session_account_concurrency_cap,
    set_session_profile_enabled,
    set_session_profile_order,
    set_session_seat_assignment,
)
from .adapters import HARNESS_ORDER
from .profile_store import (
    ISOLATED_PROFILE_HARNESSES,
    SIGNED_OUT_PROFILE_ID,
    SavedAccountProfile,
    activate_account_profile,
    active_account_profile_id,
    active_account_profile_stamp,
    delete_account_profile,
    import_desktop_agy_account,
    infer_harnesses_from_quota_text,
    inspect_local_harness_account,
    invalidate_stat_cached_json,
    list_account_profiles,
    read_stat_cached_json,
    set_profile_membership_expiry,
    sign_out_active_profile,
)
from .quota_ledger import (
    HARNESS_QUOTA_FAMILY_SLUGS,
    AccountQuota,
    all_profiles_model_incompatible,
    classify_harness_model_quota_family,
    currency_pool_matches_model,
    earliest_profile_quota_reset,
    extract_quota_reset_timestamp,
    format_compact_eta_seconds,
    harness_model_matches_quota_key,
    has_depleted_model_bucket,
    is_profile_model_incompatible,
    is_profile_quota_healthy,
    models_match_quota_key,
    peek_cached_account_quota,
    profile_exhausted_models,
    quota_pool_matches_model,
    resolve_effective_harness_model,
)
from .session_keys import (
    CredentialMode,
    clear_session_auth_override,
    configure_session_oauth_mode,
    describe_session_auth,
    has_explicit_env_credentials,
    is_non_oauth_session_auth,
    match_seat_assignment,
    normalize_member_base_seat,
    parse_member_seat_and_generation,
    session_harness_dir,
)

__all__ = [
    "REMOTE_ACCOUNT_POOLS_FILENAME",
    "AccountPoolSnapshot",
    "SeatAccountBinding",
    "apply_account_pool_action",
    "format_seat_model_family",
    "format_session_model_family_readiness_line",
    "healthy_family_canonical_slugs",
    "infer_paused_session_harnesses",
    "inspect_paused_session_quota_state",
    "is_member_mid_conversation",
    "load_account_pool_snapshot",
    "run_remote_account_cli",
    "summarize_matched_model_bucket_quota",
    "summarize_session_model_family_readiness",
    "summarize_session_oauth_pool_health",
]

REMOTE_ACCOUNT_POOLS_FILENAME = "remote_account_pools.json"
_STOPPED_SESSION_STATES = frozenset({"stopped", "completed", "failed", "cancelled", "canceled"})
_CANONICAL_ROLE_WORKGROUP: dict[str, tuple[str, str]] = {
    "coordinator": ("global", "coordinator"),
    "lead": ("global", "lead"),
    "explorer": ("explorers", "explorer"),
    "resource-manager": ("resource_managers", "resource-manager"),
    "resource_manager": ("resource_managers", "resource-manager"),
    "resourcemanager": ("resource_managers", "resource-manager"),
    "experimenter": ("experimenters", "experimenter"),
    "checker": ("checkers", "checker"),
    "watchdog": ("watchdogs", "watchdog"),
    "knowledge": ("knowledge", "knowledge"),
    "supervisor": ("supervisors", "supervisor"),
    "auditor": ("auditors", "auditor"),
}
_WORKGROUP_DISPLAY_ORDER = {
    "global": 0,
    "explorers": 10,
    "resource_managers": 20,
    "experimenters": 20,
    "checkers": 30,
    "knowledge": 40,
    "watchdogs": 45,
}


class _OAuthPoolFamilyHealth(BaseModel):
    model_config = ConfigDict(frozen=True)

    family: str
    enabled_count: int = 0
    healthy_count: int = 0
    cooling_count: int = 0
    incompatible_count: int = 0
    all_profiles_model_incompatible: bool = False
    earliest_reset_eta: str | None = None


class _SessionOAuthPoolHealth(BaseModel):
    model_config = ConfigDict(frozen=True)

    harness: str = ""
    enabled_count: int = 0
    total_saved_count: int = 0
    healthy_count: int = 0
    cooling_count: int = 0
    earliest_reset_eta: str | None = None
    enabled_labels: tuple[str, ...] = ()
    family_pools: tuple[_OAuthPoolFamilyHealth, ...] = ()

    @property
    def has_starved_family(self) -> bool:
        return any(fp.enabled_count > 0 and fp.healthy_count == 0 for fp in self.family_pools)


class SeatAccountBinding(BaseModel):
    model_config = ConfigDict(frozen=True)

    session_directory: Path = Path(".")
    session_scope_label: str = ""
    workgroup: str = ""
    base_agent: str
    base_full_seat: str = ""
    active_agent: str = ""
    role_name: str = ""
    harness: str
    model: str | None = None
    member_state: str = "idle"
    active_item_ids: tuple[str, ...] = ()
    is_mid_conversation: bool = False
    assignment_mode: Literal["auto", "pinned"] = "auto"
    assigned_profile_id: str | None = None
    assigned_profile_label: str | None = None
    active_profile_id: str | None = None
    active_profile_label: str | None = None
    pending_boundary_switch: bool = False
    node_label: str = ""
    model_family: str = ""
    matched_quota_summary: str = ""

    @model_validator(mode="before")
    @classmethod
    def _fill_defaults(cls, value: object) -> object:
        if not isinstance(value, Mapping):
            return value
        data = dict(value)
        workgroup = str(data.get("workgroup") or "").strip()
        base_agent = str(data.get("base_agent") or "").strip()
        harness = str(data.get("harness") or "").strip()
        model = str(data.get("model") or "").strip() or None
        data["model"] = model
        if not data.get("base_full_seat"):
            data["base_full_seat"] = f"{workgroup}/{base_agent}" if workgroup else base_agent
        if not data.get("active_agent"):
            data["active_agent"] = base_agent
        if not data.get("model_family") and harness:
            data["model_family"] = format_seat_model_family(harness, model)
        if data.get("assignment_mode") not in ("auto", "pinned"):
            data["assignment_mode"] = "auto"
        return data


class _HarnessAccountPoolView(BaseModel):
    model_config = ConfigDict(frozen=True)

    harness: str
    node_label: str = "local"
    source_mode: Literal["local", "remote_ssh", "offline_snapshot"] = "local"
    has_synced_data: bool = True
    cli_installed: bool = False
    signed_in: bool = False
    has_oauth: bool = False
    has_api_key: bool = False
    identity: str = ""
    active_profile_id: str | None = None
    auth_mode: CredentialMode = CredentialMode.DEFAULT
    healthy_key_count: int = 0
    total_key_count: int = 0
    active_quota: AccountQuota | None = None
    profiles: tuple[SavedAccountProfile, ...] = ()
    enabled_profile_ids: frozenset[str] = frozenset()
    ordered_profile_ids: tuple[str, ...] = ()
    active_pool_name: str | None = None
    active_pool_order: tuple[str, ...] = ()
    explicit_all: bool = False
    named_pools: dict[str, tuple[str, ...]] = Field(default_factory=dict)
    concurrency_cap: int = WorkflowConfig.DEFAULT_ACCOUNT_CONCURRENCY_CAP
    quotas_by_profile: dict[str, AccountQuota | None] = Field(default_factory=dict)
    pool_health: _SessionOAuthPoolHealth = Field(default_factory=_SessionOAuthPoolHealth)
    seat_bindings: tuple[SeatAccountBinding, ...] = ()
    node_labels: tuple[str, ...] = ()

    @model_validator(mode="before")
    @classmethod
    def _normalize_remote_payload(cls, value: object) -> object:
        if not isinstance(value, Mapping):
            return value
        data = dict(value)
        harness, node_label = str(data.get("harness") or ""), str(data.get("node_label") or "local")
        if isinstance(raw_profiles := data.get("profiles"), Sequence) and not isinstance(
            raw_profiles, str | bytes
        ):
            data["profiles"] = [
                {"harness": harness, "config_directory": None, **item}
                if isinstance(item, Mapping)
                else item
                for item in raw_profiles
            ]
        if isinstance(health_raw := data.get("pool_health"), Mapping):
            data["pool_health"] = {"harness": harness, **health_raw}

        def _field(item: object, key: str) -> str:
            raw = item.get(key) if isinstance(item, Mapping) else getattr(item, key, None)
            return str(raw) if raw else ""

        known_ids = [pid for e in (data.get("profiles") or ()) if (pid := _field(e, "profile_id"))]
        if ("enabled_profile_ids" not in data or data["enabled_profile_ids"] is None) and known_ids:
            data["enabled_profile_ids"] = known_ids
        elif isinstance(
            raw_en := data.get("enabled_profile_ids"), Sequence | set | frozenset
        ) and not isinstance(raw_en, str | bytes):
            known_set = set(known_ids)
            data["enabled_profile_ids"] = [pid for pid in raw_en if str(pid) in known_set]
        if data.get("auth_mode") not in ("default", "oauth", "api_key"):
            data["auth_mode"] = "default"
        if not data.get("node_labels"):
            seat_nodes = [
                n for s in (data.get("seat_bindings") or ()) if (n := _field(s, "node_label"))
            ]
            data["node_labels"] = tuple(dict.fromkeys([*seat_nodes, node_label]))
        return data


class AccountPoolSnapshot(BaseModel):
    model_config = ConfigDict(frozen=True)

    node_label: str
    source_mode: Literal["local", "remote_ssh", "offline_snapshot"]
    updated_at: float
    harnesses: dict[str, _HarnessAccountPoolView]


# -------------------------------------------------------------------------
# TUI / `--ssh` snapshot bridge, control actions, and remote CLI entrypoint
# -------------------------------------------------------------------------


def _empty_pool_view(
    harness: str, node: str, source_mode: Literal["remote_ssh", "offline_snapshot"]
) -> _HarnessAccountPoolView:
    return _HarnessAccountPoolView(
        harness=harness,
        node_label=node,
        source_mode=source_mode,
        has_synced_data=False,
        pool_health=_SessionOAuthPoolHealth(harness=harness),
        node_labels=(node,),
    )


def load_account_pool_snapshot(
    session_directory: Path | None,
    *,
    remote_ssh: bool = False,
    remote_ssh_target: str | None = None,
    target_harness: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> AccountPoolSnapshot:
    base_now = time.time() if now is None else now
    node_label = normalize_node_host(remote_ssh_target) or default_node_label()
    harnesses = (normalize_budget_harness_key(target_harness),) if target_harness else HARNESS_ORDER

    if remote_ssh and session_directory is not None:
        raw: Mapping[str, object] | None = None
        owning_remote = owning_session_dir("antigravity", session_directory)
        for cand in dict.fromkeys((session_directory.expanduser().resolve(), owning_remote)):
            loaded = read_stat_cached_json(
                cand / WorkflowConfig.RUNTIME_DIR_NAME / REMOTE_ACCOUNT_POOLS_FILENAME
            )
            if isinstance(loaded, Mapping) and isinstance(loaded.get("harnesses"), Mapping):
                raw = loaded
                break
        if raw is not None and isinstance(harness_map := raw.get("harnesses"), Mapping):
            remote_node = str(raw.get("node_label") or node_label)
            views = {
                h: _hydrate_remote_view(h, harness_map.get(h), node=remote_node) for h in harnesses
            }
            return AccountPoolSnapshot(
                node_label=remote_node,
                source_mode="remote_ssh",
                updated_at=opt_float(raw.get("updated_at")) or base_now,
                harnesses=views,
            )
        return AccountPoolSnapshot(
            node_label=node_label,
            source_mode="remote_ssh",
            updated_at=0.0,
            harnesses={h: _empty_pool_view(h, node_label, "remote_ssh") for h in harnesses},
        )

    if (
        not remote_ssh
        and session_directory is not None
        and not owns_native_harness_storage(session_directory)
    ):
        return AccountPoolSnapshot(
            node_label=node_label,
            source_mode="offline_snapshot",
            updated_at=base_now,
            harnesses={h: _empty_pool_view(h, node_label, "offline_snapshot") for h in harnesses},
        )

    local_views: dict[str, _HarnessAccountPoolView] = {}
    session_cap = effective_account_concurrency_cap(session_directory)
    for harness in harnesses:
        local_acct = inspect_local_harness_account(harness, home=home)
        auth = describe_session_auth(harness, session_directory)
        profiles = list_account_profiles(harness, home=home, now=base_now)
        pool = describe_session_oauth_pool(
            harness, session_directory, home=home, now=base_now, saved_profiles_override=profiles
        )
        named_pools, _ = list_named_account_pools(harness, home=home)
        quotas = {
            p.profile_id: peek_cached_account_quota(
                harness, profile_id=p.profile_id, home=home, now=base_now
            )
            for p in profiles
        }
        active_quota = (
            quotas.get(local_acct.active_profile_id) if local_acct.active_profile_id else None
        ) or peek_cached_account_quota(harness, home=home, now=base_now)
        local_views[harness] = _HarnessAccountPoolView(
            harness=harness,
            node_label=node_label,
            source_mode="local",
            has_synced_data=True,
            cli_installed=local_acct.cli_installed,
            signed_in=local_acct.signed_in,
            has_oauth=local_acct.has_oauth,
            has_api_key=local_acct.has_api_key,
            identity=local_acct.identity,
            active_profile_id=local_acct.active_profile_id,
            auth_mode=auth.mode,
            healthy_key_count=len(auth.healthy_keys),
            total_key_count=len(auth.all_keys),
            active_quota=active_quota,
            profiles=profiles,
            enabled_profile_ids=frozenset(pool.configured_profile_ids),
            ordered_profile_ids=pool.configured_profile_ids,
            active_pool_name=pool.pool_name,
            active_pool_order=pool.pool_order,
            explicit_all=pool.explicit_all,
            named_pools=named_pools,
            concurrency_cap=session_cap,
            quotas_by_profile=quotas,
            pool_health=summarize_session_oauth_pool_health(
                harness, session_directory, home=home, now=base_now
            ),
            seat_bindings=_discover_session_seat_bindings(
                harness, session_directory, home=home, now=base_now
            ),
            node_labels=(node_label,),
        )
    return AccountPoolSnapshot(
        node_label=node_label, source_mode="local", updated_at=base_now, harnesses=local_views
    )


def _clean_str_seq(raw: object) -> list[str] | None:
    if not isinstance(raw, Sequence) or isinstance(raw, str | bytes):
        return None
    return [s for item in raw if (s := str(item).strip())]


def _ensure_oauth_and_enable_profile(
    harness: str, owning_dir: Path, profile_id: str | None = None
) -> SessionOAuthPoolSnapshot:
    if profile_id is None or describe_session_auth(harness, owning_dir).mode == "api_key":
        (
            configure_session_oauth_mode
            if has_explicit_env_credentials(harness)
            else clear_session_auth_override
        )(harness, owning_dir)
    pool = describe_session_oauth_pool(harness, owning_dir)
    if (
        profile_id
        and pool.restrict_profiles
        and all(p.profile_id != profile_id for p in pool.enabled_profiles)
    ):
        pool = set_session_profile_enabled(harness, owning_dir, profile_id, enabled=True)
    return pool


def _str_opt(payload: Mapping[str, object], *keys: str) -> str:
    for key in keys:
        if val := str(payload.get(key) or "").strip():
            return val
    return ""


def _read_session_rec(directory: Path) -> Mapping[str, object]:
    return (
        read_json_object(
            directory / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        )
        or {}
    )


def _iter_active_role_allocs(
    raw_allocs: object, fallback_harness: str
) -> list[tuple[str, str | None, int]]:
    out: list[tuple[str, str | None, int]] = []
    if not isinstance(raw_allocs, list):
        return out
    for alloc in raw_allocs:
        if not isinstance(alloc, Mapping):
            continue
        q_raw = alloc.get("quota", 1)
        if q_raw in (0, False):
            continue
        q_cnt = 1 if q_raw == "unlimited" else (int(q_raw) if isinstance(q_raw, int) else 1)
        if q_cnt <= 0:
            continue
        alloc_h = normalize_budget_harness_key(str(alloc.get("harness") or fallback_harness))
        alloc_m = str(alloc.get("model") or "").strip() or None
        out.append((alloc_h, alloc_m, q_cnt))
    return out


def apply_account_pool_action(
    session_directory: Path, action_payload: Mapping[str, object], *, remote_ssh: bool = False
) -> tuple[bool, bool, int]:
    """Execute a local or queued remote account control action returning `(ok, deferred, count)`."""
    action = _str_opt(action_payload, "action").lower()
    raw_harness = _str_opt(action_payload, "harness")
    harness = normalize_budget_harness_key(raw_harness) if raw_harness else ""
    owning_dir = owning_session_dir(harness or "antigravity", session_directory)

    if remote_ssh:
        if (
            action == "set_profile_enabled"
            and not bool(action_payload.get("enabled", True))
            and harness
        ):
            pid = _str_opt(action_payload, "profile_id")
            view = load_account_pool_snapshot(
                owning_dir, remote_ssh=True, target_harness=harness
            ).harnesses.get(harness)
            if (
                view is not None
                and view.has_synced_data
                and len(set(view.enabled_profile_ids) - {pid}) < 1
            ):
                raise ValueError("Keep at least one account profile enabled in the session pool.")
        from forersi.sessions._remote_bridge import enqueue_remote_control

        enqueue_remote_control(owning_dir, kind="account_control", payload=action_payload)
        return (True, bool(action_payload.get("is_mid_conversation", False)), 0)

    profile_id = _str_opt(action_payload, "profile_id")
    if action == "set_profile_enabled" and harness:
        if not profile_id:
            return (False, False, 0)
        pool = set_session_profile_enabled(
            harness, owning_dir, profile_id, enabled=bool(action_payload.get("enabled", True))
        )
        return (True, False, len(pool.enabled_profiles))
    if action == "activate_profile" and harness:
        if not profile_id or not activate_account_profile(harness, profile_id):
            return (False, False, 0)
        return (
            True,
            False,
            len(_ensure_oauth_and_enable_profile(harness, owning_dir, profile_id).enabled_profiles),
        )
    if action == "use_oauth_mode" and harness:
        return (
            True,
            False,
            len(_ensure_oauth_and_enable_profile(harness, owning_dir).enabled_profiles),
        )
    if action == "set_seat_assignment" and harness:
        if not (
            active_agent := _str_opt(action_payload, "active_agent", "agent_name", "base_agent")
        ):
            return (False, False, 0)
        target_dir = _resolve_seat_action_target_dir(
            owning_dir,
            seat_session_dir=_str_opt(action_payload, "seat_session_dir"),
            seat_session_name=_str_opt(action_payload, "seat_session_name"),
        )
        pool, deferred = set_session_seat_assignment(
            harness,
            target_dir,
            _str_opt(action_payload, "workgroup"),
            active_agent,
            profile_id=profile_id or None,
            default_model=_str_opt(action_payload, "model") or None,
            defer_if_mid_conversation=bool(
                action_payload.get(
                    "defer_if_mid_conversation", action_payload.get("is_mid_conversation", False)
                )
            ),
            node_label=_str_opt(action_payload, "node_label") or None,
        )
        return (True, deferred, len(pool.enabled_profiles))
    if action == "clear_seat_assignments" and harness:
        for companion in dict.fromkeys(
            c
            for d in coupled_session_dirs(owning_dir)
            for c in _iter_active_companion_state_dirs(d)
        ):
            configure_session_oauth_profiles(
                harness, companion, assignments={}, sync_coupled_sessions=False
            )
        return (True, False, len(describe_session_oauth_pool(harness, owning_dir).enabled_profiles))
    if action == "set_membership_expiry" and harness:
        updated = set_profile_membership_expiry(
            harness, profile_id, opt_float(action_payload.get("expires_at"))
        )
        return (updated, False, int(updated))
    if action == "select_pool" and harness in ISOLATED_PROFILE_HARNESSES:
        requested = _clean_str_seq(action_payload.get("pool_order"))
        if requested is None:
            requested = [
                p.strip() for p in _str_opt(action_payload, "pool_name").split(",") if p.strip()
            ]
        if not requested or requested == ["all"]:
            pool = configure_session_oauth_profiles(harness, owning_dir, explicit_all=True)
            return (True, False, len(pool.enabled_profiles))
        named_pools, _ = list_named_account_pools(harness)
        if missing := [n for n in requested if n not in named_pools]:
            raise ValueError(f"Unknown {harness} account pool(s): {', '.join(missing)}.")
        expanded = list(dict.fromkeys(pid for n in requested for pid in named_pools[n]))
        pool = configure_session_oauth_profiles(
            harness,
            owning_dir,
            pool_order=requested,
            enabled_profile_ids=expanded,
            explicit_all=False,
        )
        return (True, False, len(pool.enabled_profiles))
    if action == "set_profile_order" and harness in ISOLATED_PROFILE_HARNESSES:
        if (ordered_ids := _clean_str_seq(action_payload.get("ordered_profile_ids"))) is None:
            return (False, False, 0)
        return (
            True,
            False,
            len(set_session_profile_order(harness, owning_dir, ordered_ids).enabled_profiles),
        )
    if action == "save_pool" and harness in ISOLATED_PROFILE_HARNESSES:
        pool_name = _str_opt(action_payload, "pool_name")
        if (ids := _clean_str_seq(action_payload.get("profile_ids"))) is None:
            raise ValueError("Specify at least one profile ID to save an account pool.")
        pools, _ = save_named_account_pool(
            harness, pool_name, ids, set_default=bool(action_payload.get("set_default", False))
        )
        return (True, False, len(pools.get(pool_name, ())))
    if action == "delete_pool" and harness in ISOLATED_PROFILE_HARNESSES:
        if not (pool_name := _str_opt(action_payload, "pool_name")):
            return (False, False, 0)
        delete_named_account_pool(harness, pool_name)
        return (True, False, 1)
    if action == "set_concurrency_cap":
        raw_cap = action_payload.get("concurrency_cap")
        if isinstance(raw_cap, bool) or not isinstance(raw_cap, int) or raw_cap < 1:
            raise ValueError("--account-concurrency-cap must be at least 1.")
        return (
            True,
            False,
            set_session_account_concurrency_cap(owning_dir, raw_cap, sync_coupled_sessions=True),
        )
    if action == "delete_profile" and harness:
        return (delete_account_profile(harness, profile_id), False, 1)
    if action == "sign_out" and harness:
        return (sign_out_active_profile(harness), False, 1)
    if action == "import_desktop_agy":
        activate = bool(action_payload.get("activate", True))
        if (imported := import_desktop_agy_account(activate=activate)) is None:
            return (False, False, 0)
        if activate:
            pool = _ensure_oauth_and_enable_profile("antigravity", owning_dir, imported.profile_id)
            return (True, False, len(pool.enabled_profiles))
        if bool(action_payload.get("add_to_pool", True)):
            pool = set_session_profile_enabled(
                "antigravity", owning_dir, imported.profile_id, enabled=True
            )
            return (True, False, len(pool.enabled_profiles))
        return (True, False, 1)
    if action == "refresh_quotas":
        _snapshot_remote_account_pools(
            session_directory, refresh_quotas=True, target_harness=harness or None
        )
        return (True, False, 0)
    return (False, False, 0)


def run_remote_account_cli(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="forersi.agent_runtimes.account_profiles.pool_bridge")
    parser.add_argument("--snapshot-remote-accounts", default=None)
    parser.add_argument("--apply-account-control", nargs=2, metavar=("SESSION_DIR", "PAYLOAD_B64"))
    args = parser.parse_args(argv)
    if args.snapshot_remote_accounts:
        _snapshot_remote_account_pools(Path(args.snapshot_remote_accounts))
        return 0
    if args.apply_account_control:
        session_dir, payload_b64 = args.apply_account_control
        try:
            decoded = json.loads(base64.b64decode(payload_b64).decode("utf-8"))
            if isinstance(decoded, Mapping):
                action = str(decoded.get("action") or "").strip().lower()
                if action == "refresh_quotas":
                    _snapshot_remote_account_pools(
                        Path(session_dir),
                        refresh_quotas=True,
                        target_harness=str(decoded.get("harness") or "").strip() or None,
                    )
                else:
                    apply_account_pool_action(Path(session_dir), decoded, remote_ssh=False)
                    _snapshot_remote_account_pools(Path(session_dir), refresh_quotas=False)
        except (ValueError, OSError, TimeoutError) as error:
            print(str(error), file=sys.stderr)
            return 1
        return 0
    return 2


# -------------------------------------------------------------------------
# Pool health summaries, model-family readiness, and seat quota formatters
# -------------------------------------------------------------------------


def summarize_session_oauth_pool_health(
    harness_key: str,
    session_directory: Path | None = None,
    *,
    model: str | None = None,
    active_models: Sequence[str | None] | None = None,
    members: Sequence[Mapping[str, object]] = (),
    live_members: Sequence[Mapping[str, object]] | None = None,
    home: Path | None = None,
    now: float | None = None,
    pool: SessionOAuthPoolSnapshot | None = None,
    saved_profiles: Sequence[SavedAccountProfile] | None = None,
) -> _SessionOAuthPoolHealth:
    normalized = normalize_budget_harness_key(harness_key)
    base_now = time.time() if now is None else now
    saved = (
        tuple(saved_profiles)
        if saved_profiles is not None
        else list_account_profiles(normalized, home=home, now=base_now)
    )
    resolved_pool = (
        pool
        if pool is not None
        else describe_session_oauth_pool(normalized, session_directory, home=home, now=base_now)
    )
    enabled = resolved_pool.enabled_profiles
    enabled_ids = [p.profile_id for p in enabled]
    models = (
        tuple(active_models)
        if active_models is not None
        else (
            _collect_active_harness_models(
                normalized, session_directory, members=live_members or members
            )
            or (model,)
        )
    )
    by_family: dict[str, list[str | None]] = {}
    for mv in models:
        by_family.setdefault(
            classify_harness_model_quota_family(normalized, mv, home=home), []
        ).append(mv)

    def _health_counts(
        target_models: Sequence[str | None],
    ) -> tuple[int, int, bool, str | None]:
        healthy = sum(
            1
            for p in enabled
            if any(
                is_profile_quota_healthy(normalized, p, model=m, home=home, now=base_now)
                for m in target_models
            )
        )
        reset = earliest_profile_quota_reset(
            normalized,
            candidate_models=target_models,
            profile_ids=enabled_ids,
            home=home,
            now=base_now,
        )
        eta = (
            format_compact_eta_seconds(reset[1] - base_now)
            if (reset and reset[1] > base_now)
            else None
        )
        non_empty = [m for m in target_models if m]
        incompatible_count = (
            sum(
                1
                for profile in enabled
                if all(
                    is_profile_model_incompatible(
                        normalized, profile.profile_id, m, home=home, now=base_now
                    )
                    for m in non_empty
                )
            )
            if non_empty
            else 0
        )
        all_incompatible = bool(
            enabled
            and non_empty
            and all(
                all_profiles_model_incompatible(
                    normalized, enabled, model=m, home=home, now=base_now
                )[0]
                for m in non_empty
            )
        )
        return healthy, incompatible_count, all_incompatible, None if all_incompatible else eta

    family_health = tuple(
        _OAuthPoolFamilyHealth(
            family=fam,
            enabled_count=len(enabled),
            healthy_count=hc,
            cooling_count=max(0, len(enabled) - hc - ic),
            incompatible_count=ic,
            all_profiles_model_incompatible=all_ic,
            earliest_reset_eta=eta,
        )
        for fam, fam_models in sorted(by_family.items())
        for hc, ic, all_ic, eta in (_health_counts(fam_models),)
    )
    healthy_total, _, _, global_eta = _health_counts(models)
    return _SessionOAuthPoolHealth(
        harness=normalized,
        enabled_count=len(enabled),
        total_saved_count=len(saved),
        healthy_count=healthy_total,
        cooling_count=len(enabled) - healthy_total,
        earliest_reset_eta=global_eta,
        enabled_labels=tuple(p.label for p in enabled),
        family_pools=family_health,
    )


def summarize_session_model_family_readiness(
    session_directory: Path | None = None,
    *,
    default_harness: str | None = None,
    entry_model: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> tuple[tuple[str, str, int, int, str | None, bool], ...]:
    base_now = time.time() if now is None else now
    rows: list[tuple[str, str, int, int, str | None, bool]] = []
    for harness in HARNESS_ORDER:
        short = SHORT_HARNESS[harness]
        target_model = entry_model if harness == default_harness else None
        auth = describe_session_auth(harness, session_directory, default_model=target_model)
        if auth.mode == "api_key":
            rows.append(
                (
                    short,
                    classify_harness_model_quota_family(harness, target_model, home=home),
                    len(auth.healthy_keys),
                    len(auth.all_keys),
                    None,
                    True,
                )
            )
            continue
        if not inspect_local_harness_account(harness, home=home).cli_installed:
            continue
        health = summarize_session_oauth_pool_health(
            harness, session_directory, model=target_model, home=home, now=base_now
        )
        if health.enabled_count:
            rows.extend(
                (short, fp.family, fp.healthy_count, fp.enabled_count, fp.earliest_reset_eta, False)
                for fp in health.family_pools
            )
    return tuple(rows)


def healthy_family_canonical_slugs(
    short_harness: str,
    family: str,
    *,
    default_harness: str | None = None,
    entry_model: str | None = None,
) -> tuple[str, ...]:
    slugs = list(HARNESS_QUOTA_FAMILY_SLUGS.get((short_harness.strip().lower(), family), ()))
    if (
        entry_model
        and default_harness
        and SHORT_HARNESS.get(normalize_budget_harness_key(default_harness))
        == short_harness.strip().lower()
        and entry_model not in slugs
    ):
        slugs.insert(0, entry_model)
    return tuple(slugs)


def format_session_model_family_readiness_line(
    session_directory: Path | None = None,
    *,
    default_harness: str | None = None,
    entry_model: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> str | None:
    rows = summarize_session_model_family_readiness(
        session_directory,
        default_harness=default_harness,
        entry_model=entry_model,
        home=home,
        now=now,
    )
    if not rows:
        return None
    parts = [
        f"{sh}/{fam} {hc}/{tc}"
        + (" (key)" if is_key else (f" (reset {eta})" if hc == 0 and eta else ""))
        for sh, fam, hc, tc, eta, is_key in rows
    ]
    return "Account readiness: " + " | ".join(parts)


def format_seat_model_family(harness_key: str, model: str | None) -> str:
    return classify_harness_model_quota_family(harness_key, model)


def summarize_matched_model_bucket_quota(
    harness_key: str,
    profile: SavedAccountProfile | None,
    quota: AccountQuota | None,
    model: str | None,
    *,
    now: float | None = None,
) -> str:
    normalized, base_now = (
        normalize_budget_harness_key(harness_key),
        time.time() if now is None else now,
    )
    if profile is not None:
        future_resets: list[float] = []
        if has_depleted_model_bucket(
            normalized,
            profile,
            target_models=(model,),
            quota_override=quota,
            now=base_now,
            future_resets_out=future_resets,
        ):
            eta = format_compact_eta_seconds(min(future_resets) - base_now) if future_resets else ""
            return f"0% ({eta})" if eta else "0%"
    if quota is None or not quota.readings:
        return ""
    effective_model = resolve_effective_harness_model(
        normalized,
        model,
        profile_id=profile.profile_id if profile else None,
        profile_dir=profile.config_directory if profile else None,
    )
    pct_rows = [
        r
        for r in quota.readings
        if r.unit == "%"
        and (r.resets_at is None or r.resets_at > base_now)
        and quota_pool_matches_model(r.pool, effective_model, harness=normalized)
    ]
    if pct_rows:
        return " · ".join(
            f"{f'{r.minutes // 60}h' if (r.minutes and r.minutes < 1440) else 'wk'} {round(r.remaining)}%"
            for r in sorted(pct_rows, key=lambda item: item.minutes or 10_080)[:2]
        )
    balances = [
        r
        for r in quota.readings
        if r.unit != "%"
        and currency_pool_matches_model(
            r.pool, effective_model, profile_dir=profile.config_directory if profile else None
        )
    ]
    return f"{balances[0].unit} {balances[0].remaining:.2f}" if balances else ""


def is_member_mid_conversation(
    *,
    member_state: str,
    active_item_ids: Sequence[str] = (),
    has_saved_conversation: bool = False,
    turn_active: bool = False,
    inactive_all: bool = False,
) -> bool:
    if inactive_all:
        return False
    cleaned = member_state.strip().lower()
    if cleaned in (
        "paused",
        "retired",
        "failed",
        "completed",
        "unspawned",
        "quota_exhausted",
        "auth_required",
    ):
        return False
    if turn_active or cleaned in ("running", "queued", "waiting"):
        return True
    return has_saved_conversation and any(bool(str(item).strip()) for item in active_item_ids)


# -------------------------------------------------------------------------
# Real disk-protocol seat scanning and remote snapshot persistence helpers
# -------------------------------------------------------------------------


def _run_coro_sync[T](coro: Coroutine[Any, Any, T]) -> T:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with ThreadPoolExecutor(max_workers=1) as executor:
        return executor.submit(asyncio.run, coro).result()


def _snapshot_remote_account_pools(
    session_directory: Path, *, refresh_quotas: bool = False, target_harness: str | None = None
) -> Path:
    if refresh_quotas:
        from forersi.agent_runtimes.quota_monitor import ensure_session_pool_quotas_fresh

        harnesses = (
            (normalize_budget_harness_key(target_harness),) if target_harness else HARNESS_ORDER
        )
        targets = [
            (h, ps)
            for h in harnesses
            if (ps := list_session_enabled_profiles(h, session_directory))
        ]
        if targets:
            checked_at = time.time()

            async def _refresh_all() -> None:
                outcomes = await asyncio.gather(
                    *(
                        ensure_session_pool_quotas_fresh(
                            session_directory, h, ps, min_checked_at=checked_at
                        )
                        for h, ps in targets
                    ),
                    return_exceptions=True,
                )
                for (h, _), out in zip(targets, outcomes, strict=True):
                    if isinstance(out, Exception):
                        logger.warning(
                            "Failed to refresh remote account pool quotas for {}: {}", h, out
                        )

            _run_coro_sync(_refresh_all())
    dumped = load_account_pool_snapshot(session_directory, target_harness=None).model_dump(
        mode="json",
        exclude={"harnesses": {"__all__": {"profiles": {"__all__": {"config_directory"}}}}},
    )
    out_path = session_directory / WorkflowConfig.RUNTIME_DIR_NAME / REMOTE_ACCOUNT_POOLS_FILENAME
    write_private_text(out_path, json.dumps(dumped, ensure_ascii=False, indent=2) + "\n")
    invalidate_stat_cached_json(out_path)
    return out_path


def _iter_active_companion_state_dirs(scope_dir: Path) -> list[Path]:
    resolved_scope = scope_dir.expanduser().resolve()
    directories = [resolved_scope]
    parent_state = _str_opt(_read_session_rec(resolved_scope), "state").lower()
    if (sub_dir := resolved_scope / WorkflowConfig.SUBWORKFLOWS_DIR_NAME).is_dir():
        with suppress(OSError):
            for child in sorted(sub_dir.iterdir()):
                if not child.is_dir():
                    continue
                resolved_child = child.resolve()
                rec = _read_session_rec(resolved_child)
                child_state = _str_opt(rec, "state").lower()
                if child_state in ("completed", "failed"):
                    continue
                if parent_state == "running" and child_state not in ("running", ""):
                    stop_reason = _str_opt(rec, "stop_reason").lower()
                    if "quota" not in stop_reason and "parent session" not in stop_reason:
                        continue
                directories.append(resolved_child)
    return directories


def _has_persisted_member_conversation(
    normalized: str,
    member_dir: Path,
    workgroup: str,
    agent_name: str,
    *,
    native_session_id: str | None = None,
) -> bool:
    if native_session_id and native_session_id.strip():
        return True
    harness_dir = session_harness_dir(normalized, member_dir)
    if not harness_dir.is_dir():
        return False
    stem = f"member-{workgroup.encode().hex()}-{agent_name.encode().hex()}"
    if normalized in ("antigravity", "codex"):
        return (harness_dir / f"{stem}.id").is_file()
    if normalized == "claude":
        return (harness_dir / f"{stem}.session").is_file()
    return (harness_dir / stem / "session.jsonl").is_file()


def _extract_leased_host(raw_unit: object) -> str | None:
    text = str(raw_unit or "").strip()
    if not text:
        return None
    if text.startswith("ssh://"):
        return normalize_node_host(text)
    if "@" in text:
        return normalize_node_host(text.split(":", 1)[0])
    if (
        ":" in text
        and (head := text.split(":", 1)[0])
        and not head.lower().startswith(("gpu", "cuda", "cpu", "npu", "tpu", "slot", "unit"))
    ):
        return normalize_node_host(head)
    return None


def _collect_scope_raw_seats(
    normalized: str,
    *,
    scope_dir: Path,
    pool: SessionOAuthPoolSnapshot | None = None,
    live_members_override: tuple[Path, Sequence[Mapping[str, object]]] | None = None,
) -> tuple[dict[str, dict[str, Any]], list[str | None], str]:
    """Read real `workflow.json`, `agent_states.json`, `revision_<N>.json`, saved members, and leases."""
    rec = _read_session_rec(scope_dir)
    default_harness = normalize_budget_harness_key(_str_opt(rec, "harness") or normalized)
    default_model = _str_opt(rec, "model", "entry_model") or None
    session_state = _str_opt(rec, "state").lower()
    default_node = default_node_label()
    seats: dict[str, dict[str, Any]] = {}
    foreign_seats: set[str] = set()
    active_models: list[str | None] = []

    def _put(key: str, rank: tuple[int, int], **fields: Any) -> None:
        if (prior := seats.get(key)) is not None and prior["rank"] <= rank:
            return
        from forersi.agent_runtimes.usage.store import infer_role_name

        fields.setdefault("session_dir", scope_dir)
        fields.setdefault("model", default_model)
        fields.setdefault("item_ids", ())
        fields.setdefault("has_conversation", False)
        fields.setdefault("live_profile_id", None)
        fields.setdefault("node_label", default_node)
        fields["role_name"] = fields.get("role_name") or infer_role_name(
            str(fields["base_agent"]), {}
        )
        fields["rank"] = rank
        seats[key] = fields

    def _note_model(mv: str | None) -> None:
        if mv not in active_models:
            active_models.append(mv)

    for target_dir in _iter_active_companion_state_dirs(scope_dir):
        is_sidecar = target_dir != scope_dir
        if live_members_override is not None and target_dir.resolve() == live_members_override[0]:
            raw_members: Sequence[object] = live_members_override[1]
        else:
            loaded = read_stat_cached_json(
                target_dir / WorkflowConfig.RUNTIME_DIR_NAME / "agent_states.json"
            )
            raw_list = loaded.get("members") if isinstance(loaded, Mapping) else None
            raw_members = raw_list if isinstance(raw_list, list) else ()
        for entry in raw_members:
            if not isinstance(entry, Mapping):
                continue
            wg, ag, role = (
                _str_opt(entry, "workgroup"),
                _str_opt(entry, "agent"),
                _str_opt(entry, "role"),
            )
            state_val = (_str_opt(entry, "state") or "ready").lower()
            member_h = (
                normalize_budget_harness_key(raw_h)
                if (raw_h := _str_opt(entry, "harness"))
                else default_harness
            )
            mv = _str_opt(entry, "model") or default_model
            if member_h == normalized and state_val not in ("retired", "failed"):
                _note_model(mv)
            if not wg or not ag or (is_sidecar and (ag == "coordinator" or role == "Coordinator")):
                continue
            clean_group, _, base_agent, base_full = normalize_member_base_seat(wg, ag)
            if member_h != normalized:
                if state_val != "retired":
                    foreign_seats.add(base_full)
                continue
            raw_items = entry.get("item_ids")
            item_ids = (
                tuple(s for item in raw_items if item is not None and (s := str(item).strip()))
                if isinstance(raw_items, list)
                else ()
            )
            raw_acct = _str_opt(entry, "account_profile")
            _put(
                base_full,
                (
                    0 if state_val not in ("retired", "failed") else 1,
                    -parse_member_seat_and_generation(ag)[2],
                ),
                workgroup=clean_group,
                base_agent=base_agent,
                active_agent=ag,
                session_dir=target_dir,
                role_name=role,
                model=mv,
                state="sleeping" if state_val == "retired" else state_val,
                item_ids=item_ids,
                has_conversation=_has_persisted_member_conversation(
                    normalized,
                    target_dir,
                    wg,
                    ag,
                    native_session_id=_str_opt(entry, "native_session_id") or None,
                ),
                live_profile_id=raw_acct
                if (raw_acct and not raw_acct.startswith("api_key:"))
                else None,
                node_label=_extract_leased_host(entry.get("node") or entry.get("host"))
                or default_node,
            )

        for role_key, raw_allocs in _extract_revision_roles(
            read_latest_task_revision(target_dir)
        ).items():
            role_lower = role_key.strip().lower()
            if is_sidecar and role_lower == "coordinator":
                continue
            wg_name, stem = _CANONICAL_ROLE_WORKGROUP.get(
                role_lower, (f"{role_lower}s", role_lower)
            )
            total_slots, matching_models = 0, []
            for alloc_h, alloc_m, q_cnt in _iter_active_role_allocs(raw_allocs, default_harness):
                total_slots += q_cnt
                if alloc_h == normalized:
                    _note_model(alloc_m or default_model)
                    matching_models.extend([alloc_m] * q_cnt)
            if not matching_models:
                continue
            assigned = 0
            limit = len(matching_models) if len(matching_models) == total_slots else total_slots
            for idx in range(1, limit + 1):
                seat_ag = stem if stem in ("coordinator", "lead") else f"{stem}-{idx}"
                _, _, canon_base, base_full = normalize_member_base_seat(wg_name, seat_ag)
                if base_full in foreign_seats:
                    continue
                if base_full in seats:
                    assigned += 1
                    continue
                if assigned >= len(matching_models):
                    break
                _put(
                    base_full,
                    (2, idx),
                    workgroup=wg_name,
                    base_agent=canon_base,
                    active_agent=canon_base,
                    session_dir=target_dir,
                    role_name=role_key.strip(),
                    model=matching_models[assigned] or default_model,
                    state="paused" if session_state == "stopped" else "unspawned",
                )
                assigned += 1

    if default_harness == normalized:
        from forersi.agent_runtimes.usage.saved_transcript import discover_saved_members

        with suppress(OSError):
            for saved_wg, saved_ag in discover_saved_members(scope_dir):
                clean_group, _, base_agent, base_full = normalize_member_base_seat(
                    saved_wg, saved_ag
                )
                if base_full not in seats and base_full not in foreign_seats:
                    _put(
                        base_full,
                        (3, 0),
                        workgroup=clean_group,
                        base_agent=base_agent,
                        active_agent=saved_ag,
                        state="paused" if session_state == "stopped" else "sleeping",
                        has_conversation=_has_persisted_member_conversation(
                            normalized, scope_dir, saved_wg, saved_ag
                        ),
                    )
    if pool is not None:
        for seat_key in pool.seat_leases:
            if seat_key not in seats and seat_key not in foreign_seats and "/" in seat_key:
                wg_part, ag_part = seat_key.split("/", 1)
                _put(
                    seat_key,
                    (4, 0),
                    workgroup=wg_part,
                    base_agent=ag_part,
                    active_agent=ag_part,
                    state="paused" if session_state == "stopped" else "sleeping",
                )
    return seats, active_models, session_state


def _collect_active_harness_models(
    harness_key: str,
    session_directory: Path | None,
    *,
    members: Sequence[Mapping[str, object]] = (),
) -> tuple[str | None, ...]:
    normalized = normalize_budget_harness_key(harness_key)
    models: list[str | None] = []
    for member in members:
        if str(member.get("state") or "ready").strip().lower() in ("retired", "failed"):
            continue
        raw_h = str(member.get("harness") or "").strip()
        if raw_h and normalize_budget_harness_key(raw_h) == normalized:
            mv = str(member.get("model") or "").strip() or None
            if mv not in models:
                models.append(mv)
    if session_directory is not None and session_directory.is_dir():
        for scope_dir in coupled_session_dirs(owning_session_dir(normalized, session_directory)):
            for mv in _collect_scope_raw_seats(normalized, scope_dir=scope_dir)[1]:
                if mv not in models:
                    models.append(mv)
    return tuple(models)


def _discover_session_seat_bindings(
    harness_key: str,
    session_directory: Path | None,
    *,
    home: Path | None = None,
    now: float | None = None,
) -> tuple[SeatAccountBinding, ...]:
    if session_directory is None:
        return ()
    normalized = normalize_budget_harness_key(harness_key)
    base_now = time.time() if now is None else now
    owning_dir = owning_session_dir(normalized, session_directory)
    saved = list_account_profiles(normalized, home=home, now=base_now)
    saved_by_id = {p.profile_id: p for p in saved}
    pool = describe_session_oauth_pool(
        normalized, owning_dir, home=home, now=base_now, saved_profiles_override=saved
    )
    enabled_by_id = {p.profile_id: p for p in pool.enabled_profiles}
    quota_cache = {
        pid: peek_cached_account_quota(normalized, profile_id=pid, home=home, now=base_now)
        for pid in saved_by_id
    }
    pools_by_dir: dict[Path, SessionOAuthPoolSnapshot] = {owning_dir: pool}

    def _pool_for(target_dir: Path) -> SessionOAuthPoolSnapshot:
        resolved = target_dir.expanduser().resolve()
        if resolved not in pools_by_dir:
            pools_by_dir[resolved] = describe_session_oauth_pool(
                normalized, resolved, home=home, now=base_now, saved_profiles_override=saved
            )
        return pools_by_dir[resolved]

    bindings: list[SeatAccountBinding] = []
    for scope_dir in coupled_session_dirs(owning_dir):
        if describe_session_auth(normalized, scope_dir).mode == "api_key":
            continue
        scope_label = "" if scope_dir == owning_dir else scope_dir.name
        seat_records, _, session_state = _collect_scope_raw_seats(
            normalized, scope_dir=scope_dir, pool=_pool_for(scope_dir)
        )
        inactive_all = session_state in _STOPPED_SESSION_STATES
        ordered_keys = sorted(
            seat_records,
            key=lambda fk: (
                _WORKGROUP_DISPLAY_ORDER.get(str(seat_records[fk]["workgroup"]), 50),
                str(seat_records[fk]["workgroup"]),
                parse_member_seat_and_generation(str(seat_records[fk]["base_agent"]))[1],
                str(seat_records[fk]["base_agent"]),
            ),
        )
        for full_key in ordered_keys:
            row = seat_records[full_key]
            seat_dir = Path(row["session_dir"]).expanduser().resolve()
            seat_pool = _pool_for(seat_dir)
            wg, base_agent, active_agent = (
                str(row["workgroup"]),
                str(row["base_agent"]),
                str(row["active_agent"]),
            )
            model_name, member_state = row["model"], str(row["state"])
            item_ids, seat_node = tuple(row["item_ids"]), str(row["node_label"])
            assigned_id = match_seat_assignment(
                seat_pool.assignments,
                clean_group=wg,
                clean_agent=active_agent.lower(),
                base_agent=base_agent,
                base_full_seat=full_key,
                session_scope=seat_dir.name if seat_dir != owning_dir else scope_label,
                node_label=seat_node,
            )
            assigned_profile = (
                (enabled_by_id.get(assigned_id) or saved_by_id.get(assigned_id))
                if assigned_id
                else None
            )
            live_pid, lease = row["live_profile_id"], seat_pool.seat_leases.get(full_key)
            if live_pid and live_pid in saved_by_id:
                active_profile = saved_by_id[live_pid]
            elif lease and lease.profile_id in enabled_by_id:
                active_profile = enabled_by_id[lease.profile_id]
            else:
                res_pid = resolve_member_session_oauth_profile_id(
                    normalized,
                    seat_dir,
                    wg,
                    active_agent,
                    default_model=model_name,
                    home=home,
                    now=base_now,
                )
                active_profile = enabled_by_id.get(res_pid) or saved_by_id.get(res_pid)
            bindings.append(
                SeatAccountBinding(
                    session_directory=seat_dir,
                    session_scope_label=scope_label,
                    workgroup=wg,
                    base_agent=base_agent,
                    base_full_seat=full_key,
                    active_agent=active_agent,
                    role_name=str(row["role_name"]),
                    harness=normalized,
                    model=model_name,
                    member_state=member_state,
                    active_item_ids=item_ids,
                    is_mid_conversation=is_member_mid_conversation(
                        member_state=member_state,
                        active_item_ids=item_ids,
                        has_saved_conversation=bool(row["has_conversation"]),
                        inactive_all=inactive_all,
                    ),
                    assignment_mode="pinned" if assigned_id else "auto",
                    assigned_profile_id=assigned_profile.profile_id
                    if assigned_profile
                    else assigned_id,
                    assigned_profile_label=assigned_profile.label
                    if assigned_profile
                    else assigned_id,
                    active_profile_id=active_profile.profile_id if active_profile else None,
                    active_profile_label=active_profile.label if active_profile else None,
                    pending_boundary_switch=bool(
                        assigned_profile
                        and active_profile
                        and assigned_profile.profile_id != active_profile.profile_id
                    ),
                    node_label=seat_node,
                    model_family=format_seat_model_family(normalized, model_name),
                    matched_quota_summary=summarize_matched_model_bucket_quota(
                        normalized,
                        active_profile,
                        quota_cache.get(active_profile.profile_id) if active_profile else None,
                        model_name,
                        now=base_now,
                    ),
                )
            )
    return tuple(bindings)


def _resolve_seat_action_target_dir(
    owning_dir: Path, *, seat_session_dir: str = "", seat_session_name: str = ""
) -> Path:
    coupled = coupled_session_dirs(owning_dir)
    valid_dirs = {
        c.expanduser().resolve()
        for base in coupled
        for c in _iter_active_companion_state_dirs(base)
    }
    if seat_session_dir:
        with suppress(OSError):
            explicit = Path(seat_session_dir).expanduser().resolve()
            if explicit in valid_dirs and explicit.is_dir():
                return explicit
    if seat_session_name:
        for base in coupled:
            for cand in (
                base / WorkflowConfig.SUBWORKFLOWS_DIR_NAME / seat_session_name,
                base.parent / seat_session_name,
            ):
                if cand.is_dir():
                    return cand.resolve()
    return owning_dir


def _hydrate_remote_view(harness: str, raw: object, *, node: str) -> _HarnessAccountPoolView:
    if not isinstance(raw, Mapping):
        return _empty_pool_view(harness, node, "remote_ssh")
    payload = {
        **raw,
        "harness": harness,
        "node_label": node,
        "source_mode": "remote_ssh",
        "has_synced_data": True,
    }
    with suppress(ValueError):
        return _HarnessAccountPoolView.model_validate(payload)
    return _empty_pool_view(harness, node, "remote_ssh")


# -------------------------------------------------------------------------
# Quota-paused session inspection & auto-resume readiness
# -------------------------------------------------------------------------


def _extract_revision_roles(revision: object) -> dict[str, object]:
    if not isinstance(revision, Mapping):
        return {}
    sub = revision.get("task_submission", revision)
    team = sub.get("agent_team") if isinstance(sub, Mapping) else None
    roles = team.get("roles") if isinstance(team, Mapping) else None
    return {str(k): v for k, v in roles.items()} if isinstance(roles, Mapping) else {}


def _load_paused_session_context(
    session_directory: Path | None,
    *,
    default_harness: str | None,
    revision_payload: Mapping[str, object] | None,
) -> tuple[str, dict[str, object]]:
    raw_rec = (
        (read_session_workflow_record(session_directory) or {})
        if (session_directory is not None and default_harness is None)
        else {}
    )
    fallback = normalize_budget_harness_key(
        str(default_harness or raw_rec.get("harness") or AgentConfig.harness).strip()
    )
    rev = (
        revision_payload
        if revision_payload is not None
        else (
            read_latest_task_revision(session_directory) if session_directory is not None else None
        )
    )
    return (fallback, _extract_revision_roles(rev))


def infer_paused_session_harnesses(
    session_directory: Path | None = None,
    *,
    stop_reason: str = "",
    model_hint: str | None = None,
    default_harness: str | None = None,
    revision_payload: Mapping[str, object] | None = None,
    skip_if_zeroed: bool = False,
) -> tuple[str, ...]:
    fallback_harness, roles = _load_paused_session_context(
        session_directory, default_harness=default_harness, revision_payload=revision_payload
    )
    parsed_member, parsed_model = parse_quota_stop_actor_and_model(stop_reason)
    effective_model = (model_hint if model_hint is not None else parsed_model).strip()

    allocation_matches: list[str] = []
    unhinted_active: list[str] = []
    saw_zeroed = False
    if roles:
        target_role = next(
            (
                str(r)
                for r in roles
                if parsed_member
                and str(r).lower() == parsed_member.lower().replace("-", "").replace("_", "")
            ),
            None,
        )
        scoped = (
            {target_role: roles[target_role]}
            if (target_role is not None and not effective_model)
            else roles
        )
        for raw_allocs in scoped.values():
            for alloc in raw_allocs if isinstance(raw_allocs, list) else ():
                if not isinstance(alloc, Mapping):
                    continue
                norm_h = normalize_budget_harness_key(str(alloc.get("harness") or fallback_harness))
                alloc_m = str(alloc.get("model") or "").strip()
                zeroed = alloc.get("quota") in (0, False)
                if effective_model and alloc_m and models_match_quota_key(alloc_m, effective_model):
                    if zeroed:
                        saw_zeroed = True
                    elif norm_h not in allocation_matches:
                        allocation_matches.append(norm_h)
                elif not effective_model and not zeroed and norm_h not in unhinted_active:
                    unhinted_active.append(norm_h)
    if skip_if_zeroed and saw_zeroed and not allocation_matches:
        return ()
    return infer_harnesses_from_quota_text(
        f"{stop_reason} {effective_model}",
        fallback_harness=fallback_harness,
        matched_harnesses=allocation_matches,
        unhinted_active_harnesses=unhinted_active,
    )


def _infer_paused_session_candidate_models(
    session_directory: Path | None = None,
    harness: str = "",
    *,
    stop_reason: str = "",
    default_harness: str | None = None,
    revision_payload: Mapping[str, object] | None = None,
) -> tuple[str | None, ...]:
    from forersi.agent_runtimes.usage.store import infer_role_name

    member, raw_model = parse_quota_stop_actor_and_model(stop_reason)
    model_hint: str | None = raw_model or None
    if session_directory is None and revision_payload is None:
        return (model_hint,)
    fallback_harness, roles = _load_paused_session_context(
        session_directory, default_harness=default_harness, revision_payload=revision_payload
    )
    target_harness = normalize_budget_harness_key(harness or fallback_harness)
    candidates: list[str | None] = []
    matched_roles: list[str] = []
    if roles:
        role_lookup = {r.lower(): r for r in roles}
        if member:
            agent_part = member.rsplit("/", 1)[-1].strip()
            inferred = infer_role_name(agent_part, role_lookup) if agent_part else ""
            for cand_role in (inferred.lower(), member.lower()):
                if (resolved := role_lookup.get(cand_role)) and resolved not in matched_roles:
                    matched_roles.append(resolved)
        if not matched_roles and model_hint is not None:
            for role_name, raw_allocs in roles.items():
                if any(
                    ah == target_harness
                    and harness_model_matches_quota_key(target_harness, am, model_hint)
                    for ah, am, _ in _iter_active_role_allocs(raw_allocs, fallback_harness)
                ):
                    matched_roles.append(role_name)
        for role_name in matched_roles:
            for ah, am, _ in _iter_active_role_allocs(roles.get(role_name), fallback_harness):
                if ah == target_harness and am not in candidates:
                    candidates.append(am)
    if matched_roles and not candidates:
        return ()
    if candidates:
        if model_hint is not None and not any(
            harness_model_matches_quota_key(target_harness, c, model_hint) for c in candidates
        ):
            candidates.append(model_hint)
        return tuple(candidates)
    return (model_hint,)


def _is_active_profile_healthy_after_pause(
    harness: str,
    candidate_models: Sequence[str | None],
    *,
    session_directory: Path | None = None,
    paused_at: float | None = None,
    now: float | None = None,
) -> bool:
    if not candidate_models or paused_at is None or paused_at <= 0.0:
        return False
    if harness not in ISOLATED_PROFILE_HARNESSES:
        _, _, stamp_ns = active_account_profile_stamp(harness)
        if (stamp_ns / 1_000_000_000.0) <= paused_at or not inspect_local_harness_account(
            harness
        ).signed_in:
            return False
        exhausted = profile_exhausted_models(harness, "default", now=now)
        return any(
            not any(harness_model_matches_quota_key(harness, target, k) for k, _ in exhausted)
            for target in candidate_models
        )

    pool = describe_session_oauth_pool(harness, session_directory, now=now)
    if not pool.enabled_profiles:
        return False
    active_id, _, stamp_ns = active_account_profile_stamp(harness)
    active_switched = (
        active_id != SIGNED_OUT_PROFILE_ID and (stamp_ns / 1_000_000_000.0) > paused_at
    )
    pool_updated = pool.pool_configured_at > paused_at
    return any(
        (p.saved_at > paused_at or pool_updated or (active_switched and p.profile_id == active_id))
        and any(is_profile_quota_healthy(harness, p, model=t, now=now) for t in candidate_models)
        for p in pool.enabled_profiles
    )


def inspect_paused_session_quota_state(
    session_directory: Path | None = None,
    *,
    stop_reason: str = "",
    paused_at: float | None = None,
    now_epoch: float | None = None,
    default_harness: str | None = None,
    revision_payload: Mapping[str, object] | None = None,
    skip_if_zeroed: bool = False,
) -> tuple[tuple[str, ...], float | None, bool]:
    """Return `(still_blocked_harnesses, earliest_reset_epoch, account_switched_ready)`."""
    now = time.time() if now_epoch is None else now_epoch
    skip_local_oauth = session_directory is not None and (
        is_remote_ssh_mirror_directory(session_directory)
        or not owns_native_harness_storage(session_directory)
    )
    effective_paused_at = (
        paused_at
        if paused_at is not None
        else (
            read_saved_paused_at_epoch(session_directory) if session_directory is not None else None
        )
    )
    implicated = infer_paused_session_harnesses(
        session_directory,
        stop_reason=stop_reason,
        default_harness=default_harness,
        revision_payload=revision_payload,
        skip_if_zeroed=skip_if_zeroed,
    )
    blocked: list[str] = []
    earliest_reset: float | None = None
    saw_healthy_switch = saw_signed_out = False
    for harness in implicated:
        candidate_models = _infer_paused_session_candidate_models(
            session_directory,
            harness,
            stop_reason=stop_reason,
            default_harness=default_harness,
            revision_payload=revision_payload,
        )
        if not candidate_models:
            continue
        if not skip_local_oauth and is_non_oauth_session_auth(
            harness, session_directory, default_model=candidate_models[0]
        ):
            blocked.append(harness)
            continue
        enabled_profiles = (
            list_session_enabled_profiles(harness, session_directory, now=now)
            if (not skip_local_oauth and harness in ISOLATED_PROFILE_HARNESSES)
            else ()
        )
        if (
            not skip_local_oauth
            and harness in ISOLATED_PROFILE_HARNESSES
            and not enabled_profiles
            and active_account_profile_id(harness) == SIGNED_OUT_PROFILE_ID
        ):
            saw_signed_out = True
            blocked.append(harness)
            continue
        if not skip_local_oauth and _is_active_profile_healthy_after_pause(
            harness,
            candidate_models,
            session_directory=session_directory,
            paused_at=effective_paused_at,
            now=now,
        ):
            saw_healthy_switch = True
            continue
        blocked.append(harness)
        if not skip_local_oauth and effective_paused_at is not None and effective_paused_at > 0.0:
            allowed_ids = (
                [p.profile_id for p in enabled_profiles]
                if (harness in ISOLATED_PROFILE_HARNESSES and enabled_profiles)
                else None
            )
            found = earliest_profile_quota_reset(
                harness,
                candidate_models=candidate_models,
                max_exhausted_at=effective_paused_at,
                profile_ids=allowed_ids,
                now=now,
            )
            if found is not None and (earliest_reset is None or found[1] < earliest_reset):
                earliest_reset = found[1]
    if saw_healthy_switch:
        return ((), None, True)
    if saw_signed_out and earliest_reset is None:
        return (tuple(blocked), None, False)
    if (
        earliest_reset is None
        and blocked
        and effective_paused_at is not None
        and effective_paused_at > 0.0
    ):
        earliest_reset = extract_quota_reset_timestamp(stop_reason, now=effective_paused_at)
    return (tuple(blocked), earliest_reset, False)


if __name__ == "__main__":
    raise SystemExit(run_remote_account_cli())
