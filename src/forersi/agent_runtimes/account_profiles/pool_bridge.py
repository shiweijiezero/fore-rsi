# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""TUI and `--ssh` account pool snapshot builder, disk seat scanner, health summaries, and CLI.

Single owner for:
  - Read-only disk seat discovery across coupled outer/inner sessions (`workflow.json`,
    `agent_states.json`, `revision_<N>.json`, saved transcripts, and active leases).
  - Pool health and model-family readiness summaries consumed by workflows and TUI modals.
  - Pydantic-backed `AccountPoolSnapshot` / `SeatAccountBinding` serialization, local or queued
    remote control actions, and the direct `python -m forersi.agent_runtimes.account_profiles.pool_bridge`
    CLI invoked by `forersi.sessions._remote_bridge`.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import json
import time
from collections.abc import Coroutine, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path
from typing import Any, Literal

from loguru import logger
from pydantic import BaseModel, ConfigDict, Field, model_validator

from forersi.config import WorkflowConfig
from forersi.sessions.location import owns_native_harness_storage
from forersi.utils.paths import read_json_object, write_private_text
from forersi.workflow_runtimes.exploration_pool.task_state import (
    normalize_budget_harness_key,
    read_latest_task_revision,
)

from .account_pool import (
    HARNESS_ORDER,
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
from .profile_store import (
    ISOLATED_PROFILE_HARNESSES,
    SavedAccountProfile,
    activate_account_profile,
    delete_account_profile,
    import_desktop_agy_account,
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
    format_compact_eta_seconds,
    has_depleted_model_bucket,
    is_profile_model_incompatible,
    is_profile_quota_healthy,
    peek_cached_account_quota,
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
        return any(
            family_pool.enabled_count > 0 and family_pool.healthy_count == 0
            for family_pool in self.family_pools
        )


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
        harness = str(data.get("harness") or "")
        node_label = str(data.get("node_label") or "local")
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
        known_profile_ids = [
            profile_id
            for entry in (data.get("profiles") or ())
            if (
                profile_id := str(
                    entry["profile_id"]
                    if isinstance(entry, Mapping)
                    else getattr(entry, "profile_id", "")
                )
            )
        ]
        if (
            "enabled_profile_ids" not in data or data["enabled_profile_ids"] is None
        ) and known_profile_ids:
            data["enabled_profile_ids"] = known_profile_ids
        elif isinstance(
            raw_enabled := data.get("enabled_profile_ids"), Sequence | set | frozenset
        ) and not isinstance(raw_enabled, str | bytes):
            known_set = set(known_profile_ids)
            data["enabled_profile_ids"] = [pid for pid in raw_enabled if str(pid) in known_set]
        if data.get("auth_mode") not in ("default", "oauth", "api_key"):
            data["auth_mode"] = "default"
        if not data.get("node_labels"):
            seat_nodes = [
                node
                for seat in (data.get("seat_bindings") or ())
                if (
                    node := str(
                        seat["node_label"]
                        if isinstance(seat, Mapping)
                        else getattr(seat, "node_label", "")
                    )
                )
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


def load_account_pool_snapshot(
    session_directory: Path | None,
    *,
    remote_ssh: bool = False,
    remote_ssh_target: str | None = None,
    target_harness: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> AccountPoolSnapshot:
    """Build a read-only `AccountPoolSnapshot` from local state, synced `--ssh` JSON, or offline snapshot."""
    base_now = time.time() if now is None else now
    node_label = normalize_node_host(remote_ssh_target) or default_node_label()
    harnesses = (normalize_budget_harness_key(target_harness),) if target_harness else HARNESS_ORDER
    if remote_ssh and session_directory is not None:
        raw: object = None
        owning_remote = owning_session_dir("antigravity", session_directory)
        for candidate_dir in dict.fromkeys(
            (session_directory.expanduser().resolve(), owning_remote)
        ):
            candidate_raw = read_stat_cached_json(
                candidate_dir / WorkflowConfig.RUNTIME_DIR_NAME / REMOTE_ACCOUNT_POOLS_FILENAME
            )
            if isinstance(candidate_raw, Mapping) and isinstance(
                candidate_raw.get("harnesses"), Mapping
            ):
                raw = candidate_raw
                break
        if isinstance(raw, Mapping) and isinstance(harness_map := raw.get("harnesses"), Mapping):
            remote_node = str(raw.get("node_label") or node_label)
            views = {
                harness: _hydrate_remote_view(harness, harness_map.get(harness), node=remote_node)
                for harness in harnesses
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
            harnesses={harness: _empty_remote_view(harness, node_label) for harness in harnesses},
        )

    # Relocated/offline replay snapshots never inspect or leak the viewing machine's local accounts.
    if (
        not remote_ssh
        and session_directory is not None
        and not owns_native_harness_storage(session_directory)
    ):
        return AccountPoolSnapshot(
            node_label=node_label,
            source_mode="offline_snapshot",
            updated_at=base_now,
            harnesses={
                harness: _offline_snapshot_view(harness, node_label) for harness in harnesses
            },
        )

    local_views: dict[str, _HarnessAccountPoolView] = {}
    session_cap = effective_account_concurrency_cap(session_directory)
    for harness in harnesses:
        local_account = inspect_local_harness_account(harness, home=home)
        auth = describe_session_auth(harness, session_directory)
        pool = describe_session_oauth_pool(harness, session_directory, home=home, now=base_now)
        named_pools, _ = list_named_account_pools(harness, home=home)
        profiles = list_account_profiles(harness, home=home, now=base_now)
        quotas = {
            profile.profile_id: peek_cached_account_quota(
                harness, profile_id=profile.profile_id, home=home, now=base_now
            )
            for profile in profiles
        }
        active_quota = (
            quotas.get(local_account.active_profile_id) if local_account.active_profile_id else None
        ) or peek_cached_account_quota(harness, home=home, now=base_now)
        health = summarize_session_oauth_pool_health(
            harness, session_directory, home=home, now=base_now
        )
        seats = _discover_session_seat_bindings(harness, session_directory, home=home, now=base_now)
        local_views[harness] = _HarnessAccountPoolView(
            harness=harness,
            node_label=node_label,
            source_mode="local",
            has_synced_data=True,
            cli_installed=local_account.cli_installed,
            signed_in=local_account.signed_in,
            has_oauth=local_account.has_oauth,
            has_api_key=local_account.has_api_key,
            identity=local_account.identity,
            active_profile_id=local_account.active_profile_id,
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
            pool_health=health,
            seat_bindings=seats,
            node_labels=(node_label,),
        )
    return AccountPoolSnapshot(
        node_label=node_label, source_mode="local", updated_at=base_now, harnesses=local_views
    )


def apply_account_pool_action(
    session_directory: Path, action_payload: Mapping[str, object], *, remote_ssh: bool = False
) -> tuple[bool, bool, int]:
    """Execute a local or queued remote account control action returning `(ok, deferred, count)`."""
    action = str(action_payload.get("action") or "").strip().lower()
    raw_harness = str(action_payload.get("harness") or "").strip()
    harness = normalize_budget_harness_key(raw_harness) if raw_harness else ""
    owning_dir = owning_session_dir(harness or "antigravity", session_directory)

    if remote_ssh:
        if (
            action == "set_profile_enabled"
            and not bool(action_payload.get("enabled", True))
            and harness
        ):
            profile_id = str(action_payload.get("profile_id") or "").strip()
            cached_snapshot = load_account_pool_snapshot(
                owning_dir, remote_ssh=True, target_harness=harness
            )
            view = cached_snapshot.harnesses.get(harness)
            if (
                view is not None
                and view.has_synced_data
                and len(set(view.enabled_profile_ids) - {profile_id}) < 1
            ):
                raise ValueError("Keep at least one account profile enabled in the session pool.")
        _enqueue_remote_account_control(owning_dir, action_payload)
        return (True, bool(action_payload.get("is_mid_conversation", False)), 0)

    profile_id = str(action_payload.get("profile_id") or "").strip()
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
        if describe_session_auth(harness, owning_dir).mode == "api_key":
            (
                configure_session_oauth_mode
                if has_explicit_env_credentials(harness)
                else clear_session_auth_override
            )(harness, owning_dir)
        pool = describe_session_oauth_pool(harness, owning_dir)
        if pool.restrict_profiles and all(
            profile.profile_id != profile_id for profile in pool.enabled_profiles
        ):
            pool = set_session_profile_enabled(harness, owning_dir, profile_id, enabled=True)
        return (True, False, len(pool.enabled_profiles))
    if action == "use_oauth_mode" and harness:
        (
            configure_session_oauth_mode
            if has_explicit_env_credentials(harness)
            else clear_session_auth_override
        )(harness, owning_dir)
        pool = describe_session_oauth_pool(harness, owning_dir)
        return (True, False, len(pool.enabled_profiles))
    if action == "set_seat_assignment" and harness:
        workgroup = str(action_payload.get("workgroup") or "").strip()
        active_agent = str(
            action_payload.get("active_agent")
            or action_payload.get("agent_name")
            or action_payload.get("base_agent")
            or ""
        ).strip()
        if not active_agent:
            return (False, False, 0)
        target_dir = _resolve_seat_action_target_dir(
            owning_dir,
            seat_session_dir=str(action_payload.get("seat_session_dir") or "").strip(),
            seat_session_name=str(action_payload.get("seat_session_name") or "").strip(),
        )
        raw_model = action_payload.get("model")
        raw_node = action_payload.get("node_label")
        pool, deferred = set_session_seat_assignment(
            harness,
            target_dir,
            workgroup,
            active_agent,
            profile_id=profile_id or None,
            default_model=(
                str(raw_model).strip() if isinstance(raw_model, str) and raw_model.strip() else None
            ),
            defer_if_mid_conversation=bool(
                action_payload.get(
                    "defer_if_mid_conversation", action_payload.get("is_mid_conversation", False)
                )
            ),
            node_label=(
                str(raw_node).strip() if isinstance(raw_node, str) and raw_node.strip() else None
            ),
        )
        return (True, deferred, len(pool.enabled_profiles))
    if action == "clear_seat_assignments" and harness:
        cleared_dirs: set[Path] = set()
        for coupled_dir in coupled_session_dirs(owning_dir):
            for companion_dir in _iter_active_companion_state_dirs(coupled_dir):
                if companion_dir not in cleared_dirs:
                    cleared_dirs.add(companion_dir)
                    configure_session_oauth_profiles(
                        harness, companion_dir, assignments={}, sync_coupled_sessions=False
                    )
        pool = describe_session_oauth_pool(harness, owning_dir)
        return (True, False, len(pool.enabled_profiles))
    if action == "set_membership_expiry" and harness:
        updated = set_profile_membership_expiry(
            harness, profile_id, opt_float(action_payload.get("expires_at"))
        )
        return (updated, False, 1 if updated else 0)
    if action == "select_pool" and harness in ISOLATED_PROFILE_HARNESSES:
        raw_pool_name = str(action_payload.get("pool_name") or "").strip()
        raw_pool_order = action_payload.get("pool_order")
        if isinstance(raw_pool_order, Sequence) and not isinstance(raw_pool_order, str | bytes):
            requested_names = [str(item).strip() for item in raw_pool_order if str(item).strip()]
        else:
            requested_names = [part.strip() for part in raw_pool_name.split(",") if part.strip()]
        if not requested_names or requested_names == ["all"]:
            pool = configure_session_oauth_profiles(harness, owning_dir, explicit_all=True)
            return (True, False, len(pool.enabled_profiles))
        named_pools, _ = list_named_account_pools(harness)
        missing = [name for name in requested_names if name not in named_pools]
        if missing:
            raise ValueError(f"Unknown {harness} account pool(s): {', '.join(missing)}.")
        expanded = list(dict.fromkeys(pid for name in requested_names for pid in named_pools[name]))
        pool = configure_session_oauth_profiles(
            harness,
            owning_dir,
            pool_order=requested_names,
            enabled_profile_ids=expanded,
            explicit_all=False,
        )
        return (True, False, len(pool.enabled_profiles))
    if action == "set_profile_order" and harness in ISOLATED_PROFILE_HARNESSES:
        raw_order = action_payload.get("ordered_profile_ids")
        if not isinstance(raw_order, Sequence) or isinstance(raw_order, str | bytes):
            return (False, False, 0)
        ordered_ids = [str(item).strip() for item in raw_order if str(item).strip()]
        pool = set_session_profile_order(harness, owning_dir, ordered_ids)
        return (True, False, len(pool.enabled_profiles))
    if action == "save_pool" and harness in ISOLATED_PROFILE_HARNESSES:
        pool_name = str(action_payload.get("pool_name") or "").strip()
        raw_ids = action_payload.get("profile_ids")
        if not isinstance(raw_ids, Sequence) or isinstance(raw_ids, str | bytes):
            raise ValueError("Specify at least one profile ID to save an account pool.")
        ids = [str(item).strip() for item in raw_ids if str(item).strip()]
        pools, _ = save_named_account_pool(
            harness,
            pool_name,
            ids,
            set_default=bool(action_payload.get("set_default", False)),
        )
        return (True, False, len(pools.get(pool_name, ())))
    if action == "delete_pool" and harness in ISOLATED_PROFILE_HARNESSES:
        pool_name = str(action_payload.get("pool_name") or "").strip()
        if not pool_name:
            return (False, False, 0)
        delete_named_account_pool(harness, pool_name)
        return (True, False, 1)
    if action == "set_concurrency_cap":
        raw_cap = action_payload.get("concurrency_cap")
        if isinstance(raw_cap, bool) or not isinstance(raw_cap, int) or raw_cap < 1:
            raise ValueError("--account-concurrency-cap must be at least 1.")
        applied_cap = set_session_account_concurrency_cap(
            owning_dir, raw_cap, sync_coupled_sessions=True
        )
        return (True, False, applied_cap)
    if action == "delete_profile" and harness:
        return (delete_account_profile(harness, profile_id), False, 1)
    if action == "sign_out" and harness:
        return (sign_out_active_profile(harness), False, 1)
    if action == "import_desktop_agy":
        activate = bool(action_payload.get("activate", True))
        add_to_pool = bool(action_payload.get("add_to_pool", True))
        imported = import_desktop_agy_account(activate=activate)
        if imported is None:
            return (False, False, 0)
        if activate:
            if describe_session_auth("antigravity", owning_dir).mode == "api_key":
                (
                    configure_session_oauth_mode
                    if has_explicit_env_credentials("antigravity")
                    else clear_session_auth_override
                )("antigravity", owning_dir)
            pool = describe_session_oauth_pool("antigravity", owning_dir)
            if pool.restrict_profiles and all(
                p.profile_id != imported.profile_id for p in pool.enabled_profiles
            ):
                pool = set_session_profile_enabled(
                    "antigravity", owning_dir, imported.profile_id, enabled=True
                )
            return (True, False, len(pool.enabled_profiles))
        if add_to_pool:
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
    """Execute `--snapshot-remote-accounts` or `--apply-account-control` for `--ssh` callers."""
    parser = argparse.ArgumentParser(prog="forersi.agent_runtimes.account_profiles.pool_bridge")
    parser.add_argument("--snapshot-remote-accounts", default=None)
    parser.add_argument("--apply-account-control", nargs=2, metavar=("SESSION_DIR", "PAYLOAD_B64"))
    args = parser.parse_args(argv)
    if args.snapshot_remote_accounts:
        _snapshot_remote_account_pools(Path(args.snapshot_remote_accounts))
        return 0
    if args.apply_account_control:
        import sys

        session_dir, payload_b64 = args.apply_account_control
        try:
            decoded = json.loads(base64.b64decode(payload_b64).decode("utf-8"))
            if isinstance(decoded, Mapping):
                _apply_remote_account_control(Path(session_dir), decoded)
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
    """Summarize enabled, healthy, and cooling OAuth account counts by active model family."""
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
    for model_value in models:
        family = classify_harness_model_quota_family(normalized, model_value, home=home)
        by_family.setdefault(family, []).append(model_value)

    family_health: list[_OAuthPoolFamilyHealth] = []
    enabled_ids = [profile.profile_id for profile in enabled]
    for family, family_models in sorted(by_family.items()):
        healthy_count = sum(
            1
            for profile in enabled
            if any(
                is_profile_quota_healthy(
                    normalized, profile, model=family_model, home=home, now=base_now
                )
                for family_model in family_models
            )
        )
        reset = earliest_profile_quota_reset(
            normalized,
            candidate_models=family_models,
            profile_ids=enabled_ids,
            home=home,
            now=base_now,
        )
        eta = (
            format_compact_eta_seconds(reset[1] - base_now)
            if (reset and reset[1] > base_now)
            else None
        )
        incompatible_count = sum(
            1
            for profile in enabled
            if family_models
            and all(
                is_profile_model_incompatible(
                    normalized, profile.profile_id, family_model, home=home, now=base_now
                )
                for family_model in family_models
                if family_model
            )
            and any(bool(family_model) for family_model in family_models)
        )
        all_incompatible = bool(
            enabled
            and family_models
            and all(
                all_profiles_model_incompatible(
                    normalized, enabled, model=family_model, home=home, now=base_now
                )[0]
                for family_model in family_models
                if family_model
            )
            and any(bool(family_model) for family_model in family_models)
        )
        family_health.append(
            _OAuthPoolFamilyHealth(
                family=family,
                enabled_count=len(enabled),
                healthy_count=healthy_count,
                cooling_count=max(0, len(enabled) - healthy_count - incompatible_count),
                incompatible_count=incompatible_count,
                all_profiles_model_incompatible=all_incompatible,
                earliest_reset_eta=None if all_incompatible else eta,
            )
        )

    healthy_total = sum(
        1
        for profile in enabled
        if any(
            is_profile_quota_healthy(
                normalized, profile, model=target_model, home=home, now=base_now
            )
            for target_model in models
        )
    )
    global_reset = earliest_profile_quota_reset(
        normalized, candidate_models=models, profile_ids=enabled_ids, home=home, now=base_now
    )
    global_eta = (
        format_compact_eta_seconds(global_reset[1] - base_now)
        if (global_reset and global_reset[1] > base_now)
        else None
    )
    return _SessionOAuthPoolHealth(
        harness=normalized,
        enabled_count=len(enabled),
        total_saved_count=len(saved),
        healthy_count=healthy_total,
        cooling_count=len(enabled) - healthy_total,
        earliest_reset_eta=global_eta,
        enabled_labels=tuple(profile.label for profile in enabled),
        family_pools=tuple(family_health),
    )


def summarize_session_model_family_readiness(
    session_directory: Path | None = None,
    *,
    default_harness: str | None = None,
    entry_model: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> tuple[tuple[str, str, int, int, str | None, bool], ...]:
    """Return per-(harness, model_family) healthy/total readiness rows across installed harnesses."""
    base_now = time.time() if now is None else now
    rows: list[tuple[str, str, int, int, str | None, bool]] = []
    for harness in HARNESS_ORDER:
        short_harness = SHORT_HARNESS[harness]
        target_model = entry_model if harness == default_harness else None
        auth = describe_session_auth(harness, session_directory, default_model=target_model)
        if auth.mode == "api_key":
            family = classify_harness_model_quota_family(harness, target_model, home=home)
            rows.append(
                (short_harness, family, len(auth.healthy_keys), len(auth.all_keys), None, True)
            )
            continue
        if not inspect_local_harness_account(harness, home=home).cli_installed:
            continue
        health = summarize_session_oauth_pool_health(
            harness, session_directory, model=target_model, home=home, now=base_now
        )
        if health.enabled_count == 0:
            continue
        for family_pool in health.family_pools:
            rows.append(
                (
                    short_harness,
                    family_pool.family,
                    family_pool.healthy_count,
                    family_pool.enabled_count,
                    family_pool.earliest_reset_eta,
                    False,
                )
            )
    return tuple(rows)


def healthy_family_canonical_slugs(
    short_harness: str,
    family: str,
    *,
    default_harness: str | None = None,
    entry_model: str | None = None,
) -> tuple[str, ...]:
    """Return canonical model slugs belonging to `(short_harness, family)`."""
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
    """Format a compact one-line account readiness summary for workflow briefings."""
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
        f"{short_harness}/{family} {healthy_count}/{total_count}"
        + (
            " (key)"
            if is_api_key
            else (f" (reset {reset_eta})" if healthy_count == 0 and reset_eta else "")
        )
        for short_harness, family, healthy_count, total_count, reset_eta, is_api_key in rows
    ]
    return "Account readiness: " + " | ".join(parts)


def format_seat_model_family(harness_key: str, model: str | None) -> str:
    """Classify the display quota family label for `(harness_key, model)`."""
    return classify_harness_model_quota_family(harness_key, model)


def summarize_matched_model_bucket_quota(
    harness_key: str,
    profile: SavedAccountProfile | None,
    quota: AccountQuota | None,
    model: str | None,
    *,
    now: float | None = None,
) -> str:
    """Render a compact remaining-quota badge matching `(harness_key, model)`."""
    normalized = normalize_budget_harness_key(harness_key)
    base_now = time.time() if now is None else now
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
    percent_rows = [
        row
        for row in quota.readings
        if row.unit == "%"
        and (row.resets_at is None or row.resets_at > base_now)
        and quota_pool_matches_model(row.pool, effective_model, harness=normalized)
    ]
    if percent_rows:
        parts = []
        for row in sorted(percent_rows, key=lambda item: item.minutes or 10_080)[:2]:
            label = f"{row.minutes // 60}h" if (row.minutes and row.minutes < 1440) else "wk"
            parts.append(f"{label} {round(row.remaining)}%")
        return " · ".join(parts)
    balances = [
        row
        for row in quota.readings
        if row.unit != "%"
        and currency_pool_matches_model(
            row.pool, effective_model, profile_dir=profile.config_directory if profile else None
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
    """Return `True` strictly when a seat is mid-turn or holding an active mid-node conversation."""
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
    """Run `coro` safely from synchronous code whether or not an event loop is already running."""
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
        refresh_targets = [
            (harness, profiles)
            for harness in harnesses
            if (profiles := list_session_enabled_profiles(harness, session_directory))
        ]
        if refresh_targets:
            checked_at = time.time()

            async def _refresh_all() -> None:
                results = await asyncio.gather(
                    *(
                        ensure_session_pool_quotas_fresh(
                            session_directory, harness, profiles, min_checked_at=checked_at
                        )
                        for harness, profiles in refresh_targets
                    ),
                    return_exceptions=True,
                )
                for (harness, _), outcome in zip(refresh_targets, results, strict=True):
                    if isinstance(outcome, Exception):
                        logger.warning(
                            "Failed to refresh remote account pool quotas for {}: {}",
                            harness,
                            outcome,
                        )

            _run_coro_sync(_refresh_all())
    snapshot = load_account_pool_snapshot(session_directory, target_harness=None)
    dumped = snapshot.model_dump(
        mode="json",
        exclude={"harnesses": {"__all__": {"profiles": {"__all__": {"config_directory"}}}}},
    )
    out_path = session_directory / WorkflowConfig.RUNTIME_DIR_NAME / REMOTE_ACCOUNT_POOLS_FILENAME
    write_private_text(out_path, json.dumps(dumped, ensure_ascii=False, indent=2) + "\n")
    invalidate_stat_cached_json(out_path)
    return out_path


def _apply_remote_account_control(
    session_directory: Path, action_payload: Mapping[str, object]
) -> Path:
    if str(action_payload.get("action") or "").strip().lower() == "refresh_quotas":
        raw_harness = str(action_payload.get("harness") or "").strip()
        return _snapshot_remote_account_pools(
            session_directory, refresh_quotas=True, target_harness=raw_harness or None
        )
    apply_account_pool_action(session_directory, action_payload, remote_ssh=False)
    return _snapshot_remote_account_pools(session_directory, refresh_quotas=False)


def _enqueue_remote_account_control(
    session_directory: Path, action_payload: Mapping[str, object]
) -> None:
    from forersi.sessions._remote_bridge import enqueue_remote_control

    enqueue_remote_control(
        session_directory,
        kind="account_control",
        payload=action_payload,
    )


def _iter_active_companion_state_dirs(scope_dir: Path) -> list[Path]:
    resolved_scope = scope_dir.expanduser().resolve()
    directories = [resolved_scope]
    parent_record = (
        read_json_object(
            resolved_scope / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        )
        or {}
    )
    parent_state = str(parent_record.get("state") or "").strip().lower()
    subworkflows_dir = resolved_scope / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
    if subworkflows_dir.is_dir():
        with suppress(OSError):
            for child in sorted(subworkflows_dir.iterdir()):
                if not child.is_dir():
                    continue
                resolved_child = child.resolve()
                child_record = (
                    read_json_object(
                        resolved_child
                        / WorkflowConfig.RUNTIME_DIR_NAME
                        / WorkflowConfig.SESSION_RECORD_NAME
                    )
                    or {}
                )
                child_state = str(child_record.get("state") or "").strip().lower()
                if child_state in ("completed", "failed"):
                    continue
                if parent_state == "running" and child_state not in ("running", ""):
                    stop_reason = str(child_record.get("stop_reason") or "").strip().lower()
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
    if ":" in text:
        head, _ = text.split(":", 1)
        if head and not head.lower().startswith(
            ("gpu", "cuda", "cpu", "npu", "tpu", "slot", "unit")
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
    """Read real `workflow.json` (`state`), `agent_states.json`, `revision_<N>.json`, & saved members."""
    workflow_record = (
        read_json_object(
            scope_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        )
        or {}
    )
    default_harness = normalize_budget_harness_key(
        str(workflow_record.get("harness") or normalized)
    )
    default_model = (
        str(workflow_record.get("model") or workflow_record.get("entry_model") or "").strip()
        or None
    )
    session_state = str(workflow_record.get("state") or "").strip().lower()
    default_node = default_node_label()

    seats: dict[str, dict[str, Any]] = {}
    foreign_seats: set[str] = set()
    active_models: list[str | None] = []

    def make_seat(
        rank: tuple[int, int],
        workgroup: str,
        base_agent: str,
        active_agent: str,
        *,
        state: str,
        session_dir: Path = scope_dir,
        role_name: str = "",
        model: str | None = default_model,
        item_ids: tuple[str, ...] = (),
        has_conversation: bool = False,
        live_profile_id: str | None = None,
        node_label: str = default_node,
    ) -> dict[str, Any]:
        from forersi.agent_runtimes.usage.store import infer_role_name

        return {
            "rank": rank,
            "session_dir": session_dir,
            "workgroup": workgroup,
            "base_agent": base_agent,
            "active_agent": active_agent,
            "role_name": role_name or infer_role_name(base_agent, {}),
            "model": model,
            "state": state,
            "item_ids": item_ids,
            "has_conversation": has_conversation,
            "live_profile_id": live_profile_id,
            "node_label": node_label,
        }

    def note_model(model_value: str | None) -> None:
        if model_value not in active_models:
            active_models.append(model_value)

    for target_dir in _iter_active_companion_state_dirs(scope_dir):
        is_sidecar = target_dir != scope_dir
        if live_members_override is not None and target_dir.resolve() == live_members_override[0]:
            raw_members: Sequence[object] | None = live_members_override[1]
        else:
            loaded = read_stat_cached_json(
                target_dir / WorkflowConfig.RUNTIME_DIR_NAME / "agent_states.json"
            )
            disk_members = loaded.get("members") if isinstance(loaded, Mapping) else None
            raw_members = disk_members if isinstance(disk_members, list) else None

        if isinstance(raw_members, Sequence):
            for entry in raw_members:
                if not isinstance(entry, Mapping):
                    continue
                workgroup_raw = str(entry.get("workgroup") or "").strip()
                agent_raw = str(entry.get("agent") or "").strip()
                role_raw = str(entry.get("role") or "").strip()
                state_value = str(entry.get("state") or "ready").strip().lower()
                raw_harness = str(entry.get("harness") or "").strip()
                member_harness = (
                    normalize_budget_harness_key(raw_harness) if raw_harness else default_harness
                )
                model_value = str(entry["model"]).strip() if entry.get("model") else default_model
                if member_harness == normalized and state_value not in ("retired", "failed"):
                    note_model(model_value)
                if (
                    not workgroup_raw
                    or not agent_raw
                    or (is_sidecar and (agent_raw == "coordinator" or role_raw == "Coordinator"))
                ):
                    continue
                clean_group, _, base_agent, base_full = normalize_member_base_seat(
                    workgroup_raw, agent_raw
                )
                if member_harness != normalized:
                    if state_value != "retired":
                        foreign_seats.add(base_full)
                    continue
                rank = (
                    0 if state_value not in ("retired", "failed") else 1,
                    -parse_member_seat_and_generation(agent_raw)[2],
                )
                prior = seats.get(base_full)
                if prior is not None and prior["rank"] <= rank:
                    continue
                raw_items = entry.get("item_ids")
                item_ids = (
                    tuple(
                        str(item).strip()
                        for item in raw_items
                        if item is not None and str(item).strip()
                    )
                    if isinstance(raw_items, list)
                    else ()
                )
                native_session_id = str(entry.get("native_session_id") or "").strip() or None
                raw_account = str(entry.get("account_profile") or "").strip()
                seats[base_full] = make_seat(
                    rank,
                    clean_group,
                    base_agent,
                    agent_raw,
                    session_dir=target_dir,
                    role_name=role_raw,
                    model=model_value,
                    state="sleeping" if state_value == "retired" else state_value,
                    item_ids=item_ids,
                    has_conversation=_has_persisted_member_conversation(
                        normalized,
                        target_dir,
                        workgroup_raw,
                        agent_raw,
                        native_session_id=native_session_id,
                    ),
                    live_profile_id=(
                        raw_account
                        if (raw_account and not raw_account.startswith("api_key:"))
                        else None
                    ),
                    node_label=(
                        _extract_leased_host(entry.get("node") or entry.get("host")) or default_node
                    ),
                )

        revision = read_latest_task_revision(target_dir) or {}
        submission = (
            revision.get("task_submission")
            if isinstance(revision, Mapping)
            and isinstance(revision.get("task_submission"), Mapping)
            else revision
        )
        team = submission.get("agent_team") if isinstance(submission, Mapping) else None
        roles = team.get("roles") if isinstance(team, Mapping) else None
        if isinstance(roles, Mapping):
            for role_key, raw_allocations in roles.items():
                if not isinstance(role_key, str) or not isinstance(raw_allocations, list):
                    continue
                role_lower = role_key.strip().lower()
                if is_sidecar and role_lower == "coordinator":
                    continue
                workgroup_name, stem = _CANONICAL_ROLE_WORKGROUP.get(
                    role_lower, (f"{role_lower}s", role_lower)
                )
                total_slots = 0
                matching_models: list[str | None] = []
                for allocation in raw_allocations:
                    if not isinstance(allocation, Mapping):
                        continue
                    quota_raw = allocation.get("quota", 1)
                    if quota_raw == 0:
                        continue
                    quota_count = (
                        1
                        if quota_raw == "unlimited"
                        else (int(quota_raw) if isinstance(quota_raw, int) else 1)
                    )
                    if quota_count <= 0:
                        continue
                    allocation_harness = normalize_budget_harness_key(
                        str(allocation.get("harness") or default_harness)
                    )
                    allocation_model = (
                        str(allocation["model"]).strip() if allocation.get("model") else None
                    )
                    total_slots += quota_count
                    if allocation_harness == normalized:
                        note_model(allocation_model or default_model)
                        matching_models.extend([allocation_model] * min(quota_count, 16))
                if not matching_models:
                    continue
                slot_indices = (
                    range(1, len(matching_models) + 1)
                    if len(matching_models) == total_slots
                    else range(1, min(total_slots, 16) + 1)
                )
                assigned = 0
                for slot_index in slot_indices:
                    seat_agent = stem if stem in ("coordinator", "lead") else f"{stem}-{slot_index}"
                    _, _, canonical_base, base_full = normalize_member_base_seat(
                        workgroup_name, seat_agent
                    )
                    if base_full in foreign_seats:
                        continue
                    if base_full in seats:
                        assigned += 1
                        continue
                    if assigned >= len(matching_models):
                        break
                    slot_model = matching_models[assigned]
                    assigned += 1
                    seats[base_full] = make_seat(
                        (2, slot_index),
                        workgroup_name,
                        canonical_base,
                        canonical_base,
                        session_dir=target_dir,
                        role_name=role_key.strip(),
                        model=slot_model or default_model,
                        state="paused" if session_state == "stopped" else "unspawned",
                        node_label=default_node,
                    )

    if default_harness == normalized:
        from forersi.agent_runtimes.usage.saved_transcript import discover_saved_members

        with suppress(OSError):
            for saved_workgroup, saved_agent in discover_saved_members(scope_dir):
                clean_group, _, base_agent, base_full = normalize_member_base_seat(
                    saved_workgroup, saved_agent
                )
                if base_full in seats or base_full in foreign_seats:
                    continue
                seats[base_full] = make_seat(
                    (3, 0),
                    clean_group,
                    base_agent,
                    saved_agent,
                    state="paused" if session_state == "stopped" else "sleeping",
                    has_conversation=_has_persisted_member_conversation(
                        normalized, scope_dir, saved_workgroup, saved_agent
                    ),
                    node_label=default_node,
                )

    if pool is not None:
        for seat_key in pool.seat_leases:
            if seat_key not in seats and seat_key not in foreign_seats and "/" in seat_key:
                workgroup_part, agent_part = seat_key.split("/", 1)
                seats[seat_key] = make_seat(
                    (4, 0),
                    workgroup_part,
                    agent_part,
                    agent_part,
                    state="paused" if session_state == "stopped" else "sleeping",
                    node_label=default_node,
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
        raw_harness = str(member.get("harness") or "").strip()
        if raw_harness and normalize_budget_harness_key(raw_harness) == normalized:
            model_value = str(member.get("model") or "").strip() or None
            if model_value not in models:
                models.append(model_value)
    if session_directory is not None and session_directory.is_dir():
        owning_dir = owning_session_dir(normalized, session_directory)
        for scope_dir in coupled_session_dirs(owning_dir):
            _, scope_models, _ = _collect_scope_raw_seats(normalized, scope_dir=scope_dir)
            for model_value in scope_models:
                if model_value not in models:
                    models.append(model_value)
    return tuple(models)


def _discover_session_seat_bindings(
    harness_key: str,
    session_directory: Path | None,
    *,
    home: Path | None = None,
    now: float | None = None,
) -> tuple[SeatAccountBinding, ...]:
    normalized = normalize_budget_harness_key(harness_key)
    base_now = time.time() if now is None else now
    if session_directory is None:
        return ()
    owning_dir = owning_session_dir(normalized, session_directory)
    pool = describe_session_oauth_pool(normalized, owning_dir, home=home, now=base_now)
    saved_by_id = {
        profile.profile_id: profile
        for profile in list_account_profiles(normalized, home=home, now=base_now)
    }
    enabled_by_id = {profile.profile_id: profile for profile in pool.enabled_profiles}
    quota_cache = {
        profile_id: peek_cached_account_quota(
            normalized, profile_id=profile_id, home=home, now=base_now
        )
        for profile_id in saved_by_id
    }
    pools_by_dir: dict[Path, SessionOAuthPoolSnapshot] = {owning_dir: pool}

    def _pool_for_dir(target_dir: Path) -> SessionOAuthPoolSnapshot:
        resolved = target_dir.expanduser().resolve()
        if resolved not in pools_by_dir:
            pools_by_dir[resolved] = describe_session_oauth_pool(
                normalized, resolved, home=home, now=base_now
            )
        return pools_by_dir[resolved]

    bindings: list[SeatAccountBinding] = []
    for scope_dir in coupled_session_dirs(owning_dir):
        if describe_session_auth(normalized, scope_dir).mode == "api_key":
            continue
        scope_pool = _pool_for_dir(scope_dir)
        scope_label = "" if scope_dir == owning_dir else scope_dir.name
        seat_records, _, session_state = _collect_scope_raw_seats(
            normalized, scope_dir=scope_dir, pool=scope_pool
        )
        inactive_all = session_state in _STOPPED_SESSION_STATES
        ordered_keys = sorted(
            seat_records,
            key=lambda full_key: (
                _WORKGROUP_DISPLAY_ORDER.get(str(seat_records[full_key]["workgroup"]), 50),
                str(seat_records[full_key]["workgroup"]),
                parse_member_seat_and_generation(str(seat_records[full_key]["base_agent"]))[1],
                str(seat_records[full_key]["base_agent"]),
            ),
        )
        for full_key in ordered_keys:
            row = seat_records[full_key]
            seat_dir = Path(row["session_dir"]).expanduser().resolve()
            seat_pool = _pool_for_dir(seat_dir)
            workgroup = str(row["workgroup"])
            base_agent = str(row["base_agent"])
            active_agent = str(row["active_agent"])
            model_name = row["model"]
            member_state = str(row["state"])
            item_ids = tuple(row["item_ids"])
            seat_node = str(row["node_label"])
            mid_conversation = is_member_mid_conversation(
                member_state=member_state,
                active_item_ids=item_ids,
                has_saved_conversation=bool(row["has_conversation"]),
                inactive_all=inactive_all,
            )
            assigned_id = match_seat_assignment(
                seat_pool.assignments,
                clean_group=workgroup,
                clean_agent=active_agent.lower(),
                base_agent=base_agent,
                base_full_seat=full_key,
                session_scope=seat_dir.name if seat_dir != owning_dir else scope_label,
                node_label=seat_node,
            )
            assigned_profile = (
                enabled_by_id.get(assigned_id) or saved_by_id.get(assigned_id)
                if assigned_id
                else None
            )
            live_profile_id = row["live_profile_id"]
            lease = seat_pool.seat_leases.get(full_key)
            if live_profile_id and live_profile_id in saved_by_id:
                active_profile = saved_by_id[live_profile_id]
            elif lease and lease.profile_id in enabled_by_id:
                active_profile = enabled_by_id[lease.profile_id]
            else:
                resolved_profile_id = resolve_member_session_oauth_profile_id(
                    normalized,
                    seat_dir,
                    workgroup,
                    active_agent,
                    default_model=model_name,
                    home=home,
                    now=base_now,
                )
                active_profile = enabled_by_id.get(resolved_profile_id) or saved_by_id.get(
                    resolved_profile_id
                )
            bindings.append(
                SeatAccountBinding(
                    session_directory=seat_dir,
                    session_scope_label=scope_label,
                    workgroup=workgroup,
                    base_agent=base_agent,
                    base_full_seat=full_key,
                    active_agent=active_agent,
                    role_name=str(row["role_name"]),
                    harness=normalized,
                    model=model_name,
                    member_state=member_state,
                    active_item_ids=item_ids,
                    is_mid_conversation=mid_conversation,
                    assignment_mode="pinned" if assigned_id else "auto",
                    assigned_profile_id=(
                        assigned_profile.profile_id if assigned_profile else assigned_id
                    ),
                    assigned_profile_label=(
                        assigned_profile.label if assigned_profile else assigned_id
                    ),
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
    owning_dir: Path,
    *,
    seat_session_dir: str = "",
    seat_session_name: str = "",
) -> Path:
    """Resolve the exact owning/sidecar session directory for a `set_seat_assignment` control action."""
    coupled = coupled_session_dirs(owning_dir)
    valid_dirs: set[Path] = set()
    for base_dir in coupled:
        for companion in _iter_active_companion_state_dirs(base_dir):
            valid_dirs.add(companion.expanduser().resolve())
    if seat_session_dir:
        with suppress(OSError):
            explicit = Path(seat_session_dir).expanduser().resolve()
            if explicit in valid_dirs and explicit.is_dir():
                return explicit
    if seat_session_name:
        for base_dir in coupled:
            for candidate in (
                base_dir / WorkflowConfig.SUBWORKFLOWS_DIR_NAME / seat_session_name,
                base_dir.parent / seat_session_name,
            ):
                if candidate.is_dir():
                    return candidate.resolve()
    return owning_dir


def _offline_snapshot_view(harness: str, node: str) -> _HarnessAccountPoolView:
    return _HarnessAccountPoolView(
        harness=harness,
        node_label=node,
        source_mode="offline_snapshot",
        has_synced_data=False,
        pool_health=_SessionOAuthPoolHealth(harness=harness),
        node_labels=(node,),
    )


def _empty_remote_view(harness: str, node: str) -> _HarnessAccountPoolView:
    return _HarnessAccountPoolView(
        harness=harness,
        node_label=node,
        source_mode="remote_ssh",
        has_synced_data=False,
        pool_health=_SessionOAuthPoolHealth(harness=harness),
        node_labels=(node,),
    )


def _hydrate_remote_view(harness: str, raw: object, *, node: str) -> _HarnessAccountPoolView:
    if not isinstance(raw, Mapping):
        return _empty_remote_view(harness, node)
    payload = dict(raw)
    payload["harness"] = harness
    payload["node_label"] = node
    payload["source_mode"] = "remote_ssh"
    payload["has_synced_data"] = True
    with suppress(ValueError):
        return _HarnessAccountPoolView.model_validate(payload)
    return _empty_remote_view(harness, node)


def infer_paused_session_harnesses(
    session_directory: Path | None = None,
    *,
    stop_reason: str = "",
    model_hint: str | None = None,
    default_harness: str | None = None,
    revision_payload: Mapping[str, object] | None = None,
    skip_if_zeroed: bool = False,
) -> tuple[str, ...]:
    """Resolve normalized backend harnesses implicated by a quota-paused session."""
    from forersi.agent_runtimes.account_profiles import (
        infer_harnesses_from_quota_text,
        models_match_quota_key,
    )
    from forersi.config import AgentConfig
    from forersi.sessions.location import read_session_workflow_record
    from forersi.workflow_runtimes.exploration_pool.task_state import read_latest_task_revision
    from forersi.workflow_runtimes.monitoring.budget_pacing import (
        parse_quota_stop_actor_and_model,
    )

    raw_record = (
        (read_session_workflow_record(session_directory) or {})
        if (session_directory is not None and default_harness is None)
        else {}
    )
    raw_entry = str(default_harness or raw_record.get("harness") or AgentConfig.harness).strip()
    fallback_harness = normalize_budget_harness_key(raw_entry)
    parsed_member, parsed_model = parse_quota_stop_actor_and_model(stop_reason)
    effective_model = (model_hint if model_hint is not None else parsed_model).strip()
    revision = (
        revision_payload
        if revision_payload is not None
        else (
            read_latest_task_revision(session_directory) if session_directory is not None else None
        )
    )

    allocation_matches: list[str] = []
    unhinted_active: list[str] = []
    saw_zeroed = False
    if isinstance(revision, Mapping):
        submission = revision.get("task_submission", revision)
        roles = (
            submission.get("agent_team", {}).get("roles", {})
            if isinstance(submission, Mapping) and isinstance(submission.get("agent_team"), Mapping)
            else {}
        )
        if isinstance(roles, Mapping):
            target_role = next(
                (
                    str(role_name)
                    for role_name in roles
                    if parsed_member
                    and str(role_name).lower()
                    == parsed_member.lower().replace("-", "").replace("_", "")
                ),
                None,
            )
            scoped_roles = (
                {target_role: roles[target_role]}
                if target_role is not None and not effective_model
                else roles
            )
            for raw_allocations in scoped_roles.values():
                for allocation in raw_allocations if isinstance(raw_allocations, list) else ():
                    if not isinstance(allocation, Mapping):
                        continue
                    normalized_harness = normalize_budget_harness_key(
                        str(allocation.get("harness") or fallback_harness)
                    )
                    allocation_model = str(allocation.get("model") or "").strip()
                    zeroed = allocation.get("quota") in (0, False)
                    if (
                        effective_model
                        and allocation_model
                        and models_match_quota_key(allocation_model, effective_model)
                    ):
                        if zeroed:
                            saw_zeroed = True
                        elif normalized_harness not in allocation_matches:
                            allocation_matches.append(normalized_harness)
                    elif (
                        not effective_model
                        and not zeroed
                        and normalized_harness not in unhinted_active
                    ):
                        unhinted_active.append(normalized_harness)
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
    """Return active candidate models configured on `harness` for the quota-paused role."""
    from forersi.agent_runtimes.account_profiles import harness_model_matches_quota_key
    from forersi.agent_runtimes.usage.store import infer_role_name
    from forersi.config import AgentConfig
    from forersi.sessions.location import read_session_workflow_record
    from forersi.workflow_runtimes.exploration_pool.task_state import read_latest_task_revision
    from forersi.workflow_runtimes.monitoring.budget_pacing import (
        parse_quota_stop_actor_and_model,
    )

    member, raw_model = parse_quota_stop_actor_and_model(stop_reason)
    model_hint: str | None = raw_model or None
    if session_directory is None and revision_payload is None:
        return (model_hint,)
    raw_record = (
        (read_session_workflow_record(session_directory) or {})
        if (session_directory is not None and default_harness is None)
        else {}
    )
    fallback_harness = normalize_budget_harness_key(
        str(default_harness or raw_record.get("harness") or AgentConfig.harness).strip()
    )
    target_harness = normalize_budget_harness_key(harness or fallback_harness)
    revision = (
        revision_payload
        if revision_payload is not None
        else (
            read_latest_task_revision(session_directory) if session_directory is not None else None
        )
    )
    candidates: list[str | None] = []
    matched_roles: list[str] = []
    if isinstance(revision, Mapping):
        submission = revision.get("task_submission", revision)
        roles = (
            submission.get("agent_team", {}).get("roles", {})
            if isinstance(submission, Mapping) and isinstance(submission.get("agent_team"), Mapping)
            else {}
        )
        if isinstance(roles, Mapping) and roles:
            role_lookup = {str(role_name).lower(): str(role_name) for role_name in roles}
            if member:
                agent_part = member.rsplit("/", 1)[-1].strip()
                inferred = infer_role_name(agent_part, role_lookup) if agent_part else ""
                for candidate_role in (inferred.lower(), member.lower()):
                    if (
                        resolved := role_lookup.get(candidate_role)
                    ) and resolved not in matched_roles:
                        matched_roles.append(resolved)
            if not matched_roles and model_hint is not None:
                for role_name, raw_allocations in roles.items():
                    for allocation in raw_allocations if isinstance(raw_allocations, list) else ():
                        if not isinstance(allocation, Mapping) or allocation.get("quota") in (
                            0,
                            False,
                        ):
                            continue
                        allocation_harness = normalize_budget_harness_key(
                            str(allocation.get("harness") or fallback_harness)
                        )
                        allocation_model = str(allocation.get("model") or "").strip() or None
                        if allocation_harness == target_harness and harness_model_matches_quota_key(
                            target_harness,
                            allocation_model,
                            model_hint,
                        ):
                            matched_roles.append(str(role_name))
                            break
            for role_name in matched_roles:
                raw_allocations = roles.get(role_name)
                for allocation in raw_allocations if isinstance(raw_allocations, list) else ():
                    if not isinstance(allocation, Mapping) or allocation.get("quota") in (0, False):
                        continue
                    allocation_harness = normalize_budget_harness_key(
                        str(allocation.get("harness") or fallback_harness)
                    )
                    if allocation_harness == target_harness:
                        allocation_model = str(allocation.get("model") or "").strip() or None
                        if allocation_model not in candidates:
                            candidates.append(allocation_model)
    if matched_roles and not candidates:
        return ()
    if candidates:
        if model_hint is not None and not any(
            harness_model_matches_quota_key(target_harness, candidate, model_hint)
            for candidate in candidates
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
    """Return whether `harness` gained or switched onto a healthy enabled profile after `paused_at`."""
    from forersi.agent_runtimes.account_profiles import (
        ISOLATED_PROFILE_HARNESSES,
        SIGNED_OUT_PROFILE_ID,
        active_account_profile_stamp,
        describe_session_oauth_pool,
        harness_model_matches_quota_key,
        inspect_local_harness_account,
        profile_exhausted_models,
    )
    from forersi.agent_runtimes.quota_monitor import is_profile_quota_healthy

    if not candidate_models or paused_at is None or paused_at <= 0.0:
        return False
    if harness not in ISOLATED_PROFILE_HARNESSES:
        _, _, stamp_nanoseconds = active_account_profile_stamp(harness)
        if (stamp_nanoseconds / 1_000_000_000.0) <= paused_at:
            return False
        if not inspect_local_harness_account(harness).signed_in:
            return False
        exhausted = profile_exhausted_models(harness, "default", now=now)
        return any(
            not any(harness_model_matches_quota_key(harness, target, key) for key, _ in exhausted)
            for target in candidate_models
        )

    pool = describe_session_oauth_pool(harness, session_directory, now=now)
    if not pool.enabled_profiles:
        return False
    active_id, _, stamp_nanoseconds = active_account_profile_stamp(harness)
    active_switched = (
        active_id != SIGNED_OUT_PROFILE_ID and (stamp_nanoseconds / 1_000_000_000.0) > paused_at
    )
    pool_updated = pool.pool_configured_at > paused_at
    for profile in pool.enabled_profiles:
        profile_added_after_pause = profile.saved_at > paused_at
        if not (
            profile_added_after_pause
            or pool_updated
            or (active_switched and profile.profile_id == active_id)
        ):
            continue
        if any(
            is_profile_quota_healthy(harness, profile, model=target, now=now)
            for target in candidate_models
        ):
            return True
    return False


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
    from forersi.agent_runtimes.account_profiles import (
        ISOLATED_PROFILE_HARNESSES,
        SIGNED_OUT_PROFILE_ID,
        active_account_profile_id,
        extract_quota_reset_timestamp,
        list_session_enabled_profiles,
    )
    from forersi.sessions.location import is_remote_ssh_mirror_directory
    from forersi.workflow_runtimes.monitoring.budget_pacing import read_saved_paused_at_epoch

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
    saw_healthy_switch = False
    saw_signed_out = False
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
            harness,
            session_directory,
            default_model=candidate_models[0],
        ):
            blocked.append(harness)
            continue
        if not skip_local_oauth and harness in ISOLATED_PROFILE_HARNESSES:
            enabled_profiles = list_session_enabled_profiles(
                harness,
                session_directory,
                now=now,
            )
            if not enabled_profiles and active_account_profile_id(harness) == SIGNED_OUT_PROFILE_ID:
                saw_signed_out = True
                blocked.append(harness)
                continue
        else:
            enabled_profiles = ()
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
                if harness in ISOLATED_PROFILE_HARNESSES and enabled_profiles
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
