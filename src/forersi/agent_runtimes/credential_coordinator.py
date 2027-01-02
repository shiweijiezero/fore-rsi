# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Orthogonal member credential, OAuth lease, thinking-scrub, and standby-auth collaborator."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING

from loguru import logger

from forersi.agent_runtimes.account_profiles import (
    ISOLATED_PROFILE_HARNESSES,
    SIGNED_OUT_PROFILE_ID,
    CredentialMode,
    SessionApiKeyEntry,
    active_account_profile_stamp,
    bind_member_session_oauth_lease,
    describe_session_auth,
    has_explicit_env_credentials,
    is_non_oauth_auth_mode,
    list_session_enabled_profiles,
    probe_session_api_key_pool,
    resolve_member_session_oauth_profile_id,
    sanitize_cross_org_thinking_signatures,
    select_member_session_api_key,
    session_key_launch_overrides,
    session_member_credential_tag,
)
from forersi.agent_runtimes.quota_monitor import schedule_session_pool_quota_probe
from forersi.utils.paths import write_private_text
from forersi.workflow_runtimes.exploration_pool.task_state import normalize_budget_harness_key

if TYPE_CHECKING:
    from forersi.agent_runtimes.base_runtime import AgentRuntime

__all__ = [
    "CredentialCoordinator",
    "can_open_session_standby",
    "ensure_session_or_interactive_auth",
]


class CredentialCoordinator:
    """Manage one `AgentRuntime`'s OAuth leases, API key binding, thinking scrub, and mid-turn reloads."""

    def __init__(self, runtime: AgentRuntime) -> None:
        self._runtime = runtime

    def resolve_member_api_key_entry(self) -> SessionApiKeyEntry | None:
        rt = self._runtime
        return select_member_session_api_key(
            rt.harness_name,
            rt.workflow_directory,
            rt.workgroup_name,
            rt.agent_name,
            default_model=rt.agent_config.model,
        )

    def session_auth_mode(self) -> CredentialMode:
        rt = self._runtime
        return describe_session_auth(
            rt.harness_name, rt.workflow_directory, default_model=rt.agent_config.model
        ).mode

    def member_session_key_overrides(self) -> dict[str, str | None]:
        rt = self._runtime
        overrides = session_key_launch_overrides(
            rt.harness_name,
            rt.workflow_directory,
            entry=self.resolve_member_api_key_entry(),
            auth_mode=self.session_auth_mode(),
        )
        merged: dict[str, str | None] = dict(overrides)
        if rt.agent_name:
            merged["FORERSI_SEAT_COOKIE"] = f"{rt.workflow_directory.name}:{rt.agent_name}"
        if rt.extra_env_overrides:
            merged.update(rt.extra_env_overrides)
        return merged

    async def prepare_member_oauth_lease_and_quotas(self) -> None:
        rt = self._runtime
        normalized = normalize_budget_harness_key(rt.harness_name)
        if normalized not in ISOLATED_PROFILE_HARNESSES or is_non_oauth_auth_mode(
            self.session_auth_mode(), normalized
        ):
            return
        enabled = await asyncio.to_thread(
            list_session_enabled_profiles, normalized, rt.workflow_directory
        )
        if len(enabled) >= 2:
            schedule_session_pool_quota_probe(
                rt.workflow_directory, normalized, enabled, model=rt.agent_config.model
            )
        await asyncio.to_thread(
            bind_member_session_oauth_lease,
            normalized,
            rt.workflow_directory,
            rt.workgroup_name,
            rt.agent_name,
            default_model=rt.agent_config.model,
        )

    def resolve_member_oauth_profile_id(self) -> str:
        rt = self._runtime
        auth_mode = self.session_auth_mode()
        if auth_mode == CredentialMode.API_KEY:
            return SIGNED_OUT_PROFILE_ID
        if auth_mode == CredentialMode.DEFAULT and has_explicit_env_credentials(rt.harness_name):
            return "default"
        return resolve_member_session_oauth_profile_id(
            rt.harness_name,
            rt.workflow_directory,
            rt.workgroup_name,
            rt.agent_name,
            default_model=rt.agent_config.model,
        )

    def current_credential_stamp(self) -> tuple[str, int, int, str]:
        rt = self._runtime
        profile_id, generation, stamp_ns = active_account_profile_stamp(
            rt.harness_name, profile_id=self.resolve_member_oauth_profile_id()
        )
        cred_tag = session_member_credential_tag(
            rt.harness_name,
            rt.workflow_directory,
            rt.workgroup_name,
            rt.agent_name,
            default_model=rt.agent_config.model,
        )
        return (profile_id, generation, stamp_ns, cred_tag)

    @staticmethod
    def credential_stamp_requires_reload(
        launched: tuple[str, int, int, str], current: tuple[str, int, int, str]
    ) -> bool:
        """Ignore routine sibling OAuth token-refresh `mtime_ns` jitter on an unchanged isolated profile."""
        if current == launched:
            return False
        return not (
            current[0] == launched[0]
            and current[0] not in ("default", SIGNED_OUT_PROFILE_ID)
            and launched[1] > 0
            and current[1] == launched[1]
            and current[3] == launched[3]
        )

    def has_pending_credential_reload(self) -> bool:
        rt = self._runtime
        if rt.profile_reload_pending:
            return True
        return rt.launched_profile_stamp is not None and self.credential_stamp_requires_reload(
            rt.launched_profile_stamp, self.current_credential_stamp()
        )

    def sync_profile_reload_if_needed(self) -> bool:
        rt = self._runtime
        current = self.current_credential_stamp()
        if rt.launched_profile_stamp is None:
            rt.launched_profile_stamp = current
            rt._launched_session_key_entry = self.resolve_member_api_key_entry()
            return rt.profile_reload_pending
        if self.credential_stamp_requires_reload(rt.launched_profile_stamp, current):
            if rt.dormant:
                rt.launched_profile_stamp = current
                rt._launched_session_key_entry = self.resolve_member_api_key_entry()
                rt.on_session_credentials_updated()
                return rt.profile_reload_pending
            rt.config_restart_pending = rt.profile_reload_pending = True
            return True
        return rt.profile_reload_pending

    def _scrub_and_record_identity_sync(
        self,
        *,
        prior_stamp: tuple[str, int, int, str] | None,
        current_stamp: tuple[str, int, int, str],
    ) -> int:
        rt = self._runtime
        normalized = normalize_budget_harness_key(rt.harness_name)
        current_id = (current_stamp[0], current_stamp[3])
        marker = rt.get_agent_file_path(".cred-identity")
        persisted_id: tuple[str, str] | None = None
        if marker.is_file():
            with suppress(OSError, UnicodeError):
                if "\t" in (raw := marker.read_text(encoding="utf-8", errors="replace").strip()):
                    p, _, t = raw.partition("\t")
                    persisted_id = (p, t)
        changed = (prior_stamp is not None and (prior_stamp[0], prior_stamp[3]) != current_id) or (
            persisted_id is not None and persisted_id != current_id
        )
        scrubbed = 0
        if changed or (persisted_id is None and rt.has_saved_conversation()):
            try:
                scrubbed = sanitize_cross_org_thinking_signatures(
                    normalized,
                    rt.workflow_directory,
                    rt.workgroup_name,
                    rt.agent_name,
                    force=True,
                    raise_on_error=True,
                )
            except (OSError, UnicodeError) as error:
                logger.warning(
                    "Cross-org thinking scrub incomplete for {}/{}; retaining previous credential marker: {}",
                    rt.workgroup_name,
                    rt.agent_name,
                    error,
                )
                return 0
        if changed or persisted_id is None:
            with suppress(OSError):
                write_private_text(marker, f"{current_id[0]}\t{current_id[1]}\n")
        return scrubbed

    async def scrub_cross_org_thinking_if_credential_changed(
        self, *, prior_stamp: tuple[str, int, int, str] | None = None
    ) -> int:
        rt = self._runtime
        if normalize_budget_harness_key(rt.harness_name) not in ("claude", "pi"):
            return 0
        return await asyncio.to_thread(
            self._scrub_and_record_identity_sync,
            prior_stamp=prior_stamp,
            current_stamp=self.current_credential_stamp(),
        )

    def acknowledge_profile_reload(self) -> None:
        rt = self._runtime
        rt.launched_profile_stamp = self.current_credential_stamp()
        rt._launched_session_key_entry = self.resolve_member_api_key_entry()
        rt.config_restart_pending = rt.profile_reload_pending = False

    async def try_reload_mid_turn_credentials(self) -> bool:
        """Reload member credentials safely under canonical lock order `lifecycle -> preempt_lock -> message_lock`."""
        rt = self._runtime
        if rt.closed:
            return False
        prior_stamp = rt.launched_profile_stamp
        current_stamp = self.current_credential_stamp()
        if (
            not rt.profile_reload_pending
            and current_stamp == prior_stamp
            and rt._launched_session_key_entry is not None
        ):
            snap = describe_session_auth(
                rt.harness_name, rt.workflow_directory, default_model=rt.agent_config.model
            )
            if snap.mode == "api_key" and len(snap.all_keys) > 1:
                report = await probe_session_api_key_pool(
                    rt.harness_name,
                    rt.workflow_directory,
                    default_model=rt.agent_config.model,
                    use_cache=False,
                    persist_quarantine=True,
                )
                if report.quarantined_verdicts and report.healthy_entries:
                    logger.warning("{}", report.format_quarantine_notice(is_zh=False))
                current_stamp = self.current_credential_stamp()

        if not rt.profile_reload_pending and current_stamp == prior_stamp:
            return False
        if self.session_auth_mode() == "api_key" and self.resolve_member_api_key_entry() is None:
            return False

        rt.notify_auth_required(False)
        needs_reconnect = False
        async with rt.lifecycle:
            if rt.closed:
                return False
            if not rt.dormant and not rt.headless_active:
                rt.config_restart_pending = rt.profile_reload_pending = needs_reconnect = True
            else:
                async with rt.preempt_lock, rt.message_lock:
                    if rt.closed:
                        return False
                    if not rt.dormant:
                        await rt.suspend_to_dormant_pane()
                    await self.scrub_cross_org_thinking_if_credential_changed(
                        prior_stamp=prior_stamp
                    )
                    await asyncio.to_thread(
                        rt.prepare_dormant_identity, system_prompt=rt.effective_system_prompt()
                    )
                    self.acknowledge_profile_reload()
                    return True
        return await rt.reconnect(initial_state=rt.current_pane_state) if needs_reconnect else False


async def _probe_session_keys(
    harness_name: str,
    *,
    model: str | None = None,
    session_dir: Path | None = None,
    exit_on_empty: bool,
) -> bool | None:
    snap = describe_session_auth(harness_name, session_dir, default_model=model)
    if snap.mode != "api_key":
        return None
    report = await probe_session_api_key_pool(
        harness_name, session_dir, default_model=model, use_cache=True, persist_quarantine=True
    )
    if not report.healthy_entries:
        if exit_on_empty:
            raise SystemExit(f"forersi: {report.format_failure_summary(is_zh=False)}")
        return False
    if report.quarantined_verdicts:
        logger.warning("{}", report.format_quarantine_notice(is_zh=False))
    return True


async def can_open_session_standby(
    harness_name: str,
    executable: Path | None,
    oauth_probe: Callable[[Path], Awaitable[bool]],
    *,
    model: str | None = None,
    session_dir: Path | None = None,
    extra_exceptions: tuple[type[BaseException], ...] = (),
) -> bool:
    if executable is None:
        return False
    try:
        if (
            keys_ok := await _probe_session_keys(
                harness_name, model=model, session_dir=session_dir, exit_on_empty=False
            )
        ) is not None:
            return keys_ok
        return await oauth_probe(executable)
    except (OSError, SystemExit, *extra_exceptions):
        return False


async def ensure_session_or_interactive_auth(
    runtime_cls: type[AgentRuntime],
    executable: Path,
    oauth_probe: Callable[[Path], Awaitable[bool]],
    *,
    harness_key: str,
    model: str | None = None,
    session_dir: Path | None = None,
    sign_in_fn: Callable[[dict[str, str]], Awaitable[bool]] | None = None,
) -> None:
    from forersi.agent_runtimes.authentication import (
        CANCELLED_SIGN_IN,
        run_isolated_or_default_sign_in,
    )

    if await _probe_session_keys(
        runtime_cls.harness_name, model=model, session_dir=session_dir, exit_on_empty=True
    ):
        return
    if await oauth_probe(executable):
        return
    effective_sign_in = sign_in_fn or (
        lambda env: runtime_cls.interactive_sign_in(executable, environment=env, model=model)
    )
    if not await run_isolated_or_default_sign_in(harness_key, effective_sign_in):
        raise SystemExit(CANCELLED_SIGN_IN)
