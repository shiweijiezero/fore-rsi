# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Base lifecycle, terminal-pane coordination, and rollback contract for native agent runtimes."""

import asyncio
import json
import os
import subprocess
import sys
import time
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, suppress
from enum import StrEnum
from pathlib import Path
from typing import ClassVar, Literal, NotRequired, TypedDict

from loguru import logger

from forersi.agent_runtimes.account_profiles import (
    CredentialMode,
    SessionApiKeyEntry,
)
from forersi.agent_runtimes.credential_coordinator import (
    CredentialCoordinator,
    can_open_session_standby,
    ensure_session_or_interactive_auth,
)
from forersi.agent_runtimes.ephemeral import (
    DEFAULT_EPHEMERAL_TIMEOUT_SECONDS,
    EphemeralSubagentResult,
)
from forersi.agent_runtimes.ephemeral_executor import (
    resolve_ephemeral_subagent_auth,
)
from forersi.agent_runtimes.ephemeral_executor import (
    run_ephemeral_subagent_with_failover as _run_ephemeral_with_failover,
)
from forersi.agent_runtimes.lifecycle.context_window import resolve_auto_compact_tokens
from forersi.agent_runtimes.lifecycle.pane_activation import get_pane_activation_manager
from forersi.agent_runtimes.pane_bridge import (
    AGENT_STATE_METADATA_KEY,
    PaneBridge,
    member_pane_key,
    parse_member_pane_key,
)
from forersi.agent_runtimes.pane_bridge import (
    AGENT_WAIT_TARGET_METADATA_KEY as AGENT_WAIT_TARGET_METADATA_KEY,
)
from forersi.agent_runtimes.tools.tool_mcp import (
    AgentTool,
    ToolMcpHost,
    create_tool_mcp,
)
from forersi.agent_runtimes.usage.store import MemberUsage
from forersi.config import AgentConfig, ReasoningEffort, WorkflowConfig
from forersi.sessions.location import (
    ensure_isolated_session_cwd,
    is_isolated_session_cwd,
    member_mcp_address_path,
)
from forersi.utils.paths import (
    prune_covered_directories,
    stage_runtime_asset,
    write_private_text,
)
from forersi.utils.terminal import (
    remove_terminal_pane,
    report_terminal_metadata,
    send_terminal_agent_keys,
    wait_terminal_agent,
)

type MessageDeliveryMode = Literal["queue", "steer"]


class DeliveryMode(StrEnum):
    """Explicit message delivery mode unifying idle queue, advisory steer, and preemptive steer."""

    QUEUE = "queue"
    STEER_ADVISORY = "steer_advisory"
    STEER_PREEMPT = "steer_preempt"


def resolve_delivery_mode(
    mode: MessageDeliveryMode | DeliveryMode,
    *,
    preempt_background_wait: bool = False,
) -> DeliveryMode:
    """Normalize `(mode, preempt_background_wait)` into one explicit `DeliveryMode`."""
    if isinstance(mode, DeliveryMode):
        if mode is DeliveryMode.STEER_ADVISORY and preempt_background_wait:
            return DeliveryMode.STEER_PREEMPT
        return mode
    if mode == "queue":
        return DeliveryMode.QUEUE
    if mode == "steer":
        return (
            DeliveryMode.STEER_PREEMPT if preempt_background_wait else DeliveryMode.STEER_ADVISORY
        )
    raise ValueError(f"Unsupported message delivery mode: {mode!r}")


LOOPBACK_MCP_TIMEOUT_SECONDS = 86_400
DEFAULT_TURN_SAFETY_TIMEOUT_SECONDS = 7_200.0
_HEADLESS_DAEMON_KEEPALIVE_SECONDS = 900.0
PREEMPT_PROCESS_RECOVERY_NOTICE = (
    "Note: Your prior CLI process tree was terminated to deliver this urgent update. "
    "Any local background commands, watchers, or timers from that process were terminated "
    "and will not send completion wakeups; any remote SSH jobs may still be running detached "
    "on the remote host, so inspect and reconcile them before launching duplicates."
)


def append_preempt_process_recovery_notice(message: str) -> str:
    """Append the factual process-tree termination notice to an urgent preemption steer."""
    cleaned = message.strip()
    if not cleaned:
        return PREEMPT_PROCESS_RECOVERY_NOTICE
    if PREEMPT_PROCESS_RECOVERY_NOTICE in cleaned:
        return cleaned
    return f"{cleaned}\n\n{PREEMPT_PROCESS_RECOVERY_NOTICE}"


PAUSED_PANE_STATES: frozenset[str] = frozenset({"paused", "quota_exhausted"})
TERMINAL_PANE_STATES: frozenset[str] = frozenset({"retired", "failed"})
PRESERVED_PAUSE_MEMBER_STATES: frozenset[str] = frozenset(
    {*TERMINAL_PANE_STATES, "quota_exhausted", "auth_required"}
)
STANDBY_ENTRY_PANE_STATES: frozenset[str] = frozenset(
    {*PAUSED_PANE_STATES, *PRESERVED_PAUSE_MEMBER_STATES}
)
HIBERNATABLE_PANE_STATES: frozenset[str] = frozenset(
    {"waiting", "sleeping", *PAUSED_PANE_STATES, *TERMINAL_PANE_STATES}
)
QUIESCENT_PANE_STATES: frozenset[str] = frozenset({"ready", *HIBERNATABLE_PANE_STATES})
COMPLETED_WORKFLOW_TOKENS: frozenset[str] = frozenset({"completed", "stopped_condition"})
RESUMABLE_PAUSED_WORKFLOW_TOKENS: frozenset[str] = frozenset(
    {
        "paused",
        "paused_quota",
        "paused_quota_ready",
        "paused_auth",
        "paused_fault",
        "stopped",
        "stopped_budget",
        "stopped_deadline",
        "interrupted",
        "failed",
    }
)


def resolve_inactive_member_state(
    raw_state: str,
    *,
    completed: bool,
    fallback: str = "paused",
) -> str:
    """Resolve an inactive session's member state (`retired` when completed, keeping faults/quota/auth)."""
    if raw_state == "failed":
        return "failed"
    if completed:
        return "retired"
    if raw_state in PRESERVED_PAUSE_MEMBER_STATES:
        return raw_state
    return fallback


__all__ = [
    "AGENT_STATE_METADATA_KEY",
    "COMPLETED_WORKFLOW_TOKENS",
    "DEFAULT_TURN_SAFETY_TIMEOUT_SECONDS",
    "LOOPBACK_MCP_TIMEOUT_SECONDS",
    "PAUSED_PANE_STATES",
    "PREEMPT_PROCESS_RECOVERY_NOTICE",
    "PRESERVED_PAUSE_MEMBER_STATES",
    "RESUMABLE_PAUSED_WORKFLOW_TOKENS",
    "TERMINAL_PANE_STATES",
    "AgentRuntime",
    "DeliveryMode",
    "InboxMessage",
    "MessageDeliveryMode",
    "PromptStartTimeout",
    "SteerMessage",
    "append_preempt_process_recovery_notice",
    "member_pane_key",
    "parse_member_pane_key",
    "resolve_delivery_mode",
    "resolve_ephemeral_subagent_auth",
    "resolve_inactive_member_state",
]


class InboxMessage(TypedDict):
    """Workflow notice with its original sender, including during native delivery."""

    sender: str
    message: str


class SteerMessage(InboxMessage):
    """Buffered mid-turn steer entry binding urgent preemption and mailbox claim tokens."""

    preempt: NotRequired[bool]
    claim_token: NotRequired[str]
    claim_tokens: NotRequired[list[str]]


class PromptStartTimeout(RuntimeError):
    """The caller stopped waiting for a start that the runtime can still acknowledge."""


class AgentRuntime(ABC):
    """Manage one workflow member's native CLI conversation, MCP endpoint, and terminal pane."""

    harness_name: ClassVar[str]
    has_native_web_fetch: ClassVar[bool] = False
    supports_ephemeral_subagent: ClassVar[bool] = False
    supports_ephemeral_budget: ClassVar[bool] = False
    TERMINAL_READY_TIMEOUT_MS: ClassVar[int] = 90_000
    launched_profile_stamp: tuple[str, int, int, str] | None = None
    profile_reload_pending: bool = False
    turn_in_progress: bool = False
    pending_delivery: MessageDeliveryMode | None = None

    def __init__(
        self,
        agent_config: AgentConfig,
        workflow_directory: Path,
        *,
        workgroup_name: str,
        agent_name: str,
        tool_mcp_host: ToolMcpHost,
        tools: Sequence[AgentTool] = (),
        extra_directories: Sequence[Path] = (),
        agent_working_directory: Path | None = None,
        context_scope_root: Path | None = None,
    ) -> None:
        """Bind member identity, MCP tool definitions, and storage paths without starting processes.

        Canonical lock order: `lifecycle -> preempt_lock -> message_lock` (before any harness
        `changed` condition) so teardown, archival, preemption, and dispatch never deadlock.
        """
        self.workgroup_name = workgroup_name
        self.agent_name = agent_name
        self.inner_session_name: str | None = None
        self.pane_key = member_pane_key(workgroup_name, agent_name)
        self.pane_label = f"{workgroup_name}/{agent_name}"
        self.terminal_session_name = workflow_directory.name
        # Native session pickers list conversations across workflows; prefix with session and workgroup.
        self.session_display_name = f"{workflow_directory.name}/{workgroup_name}/{agent_name}"
        self.workflow_directory = workflow_directory
        self.agent_working_directory = (
            (agent_working_directory or Path.cwd()).expanduser().resolve()
        )
        self.context_scope_root = (
            (context_scope_root or self.agent_working_directory).expanduser().resolve()
        )
        self.extra_directories: tuple[Path, ...] = tuple(
            dict.fromkeys(Path(directory).expanduser().resolve() for directory in extra_directories)
        )
        self._frozen_accessible_directories: tuple[Path, ...] | None = None
        self.skill_directories: tuple[Path, ...] = ()
        self.extra_env_overrides: dict[str, str | None] = {}
        self.terminal_id: str | None = None
        self.agent_config = agent_config
        self.live_model_selection: tuple[str, str | None] | None = None
        self.on_model_selection_changed: Callable[[], None] | None = None
        self.on_auth_required_changed: Callable[[bool], None] | None = None
        self.on_entry_pane_activated: Callable[[], None] | None = None
        self.on_compaction_completed: Callable[[], None] | None = None
        self.on_prompt_usage_observed: Callable[[int], None] | None = None
        self.on_tool_call_observed: Callable[[str | None], None] | None = None
        self.on_seal_discarded_usage: Callable[[MemberUsage | None], None] | None = None
        self.on_steer_accepted: Callable[[Sequence[str]], None] | None = None
        self.ephemeral_subagent_count: Callable[[], int] | None = None
        self._frozen_delegate_subagent_flag: bool | None = None
        self.subagent_read_only: bool = False
        self.tool_mcp_host = tool_mcp_host
        self.allow_playwright_mcp: bool = False
        self.playwright_mcp_url: str | None = None
        self._playwright_mcp_decided: bool = False
        self.tools = tuple(tools)
        self.tool_mcp = create_tool_mcp(self.tools)
        self.harness_directory = self.harness_dir(workflow_directory)
        self.pane_id: str | None = None
        self.workspace_id: str | None = None
        self.is_entry_pane = False
        self.operator_chat_owned = False
        self.system_prompt_text: str | None = None
        self.message_lock = asyncio.Lock()
        self.pane_state_lock = asyncio.Lock()
        self.lifecycle = asyncio.Lock()
        self.failed_pane_id: str | None = None
        self.failure: str | None = None
        self.queue: deque[str] = deque()
        self.steers: deque[SteerMessage] = deque()
        self.pending_delivery: MessageDeliveryMode | None = None
        self.last_prompt_accepted = True
        self.closed = False
        self.dormant = False
        self.headless_active = False
        self.turn_in_progress = False
        self.awaiting_background_tasks = False
        self.preempt_lock = asyncio.Lock()
        self.current_pane_state = "ready"
        self.current_pane_wait_target = ""
        self.desired_pane_tool_calls = 0
        self.step_completed = False
        self._completed_exit_tool_name: str | None = None
        self._completed_exit_tool_exempted: bool = False
        self._exempted_exit_tool_call_id: str | None = None
        self.last_stream_activity_at = 0.0
        self.step_completed_event = asyncio.Event()
        self.post_completion_tool_event = asyncio.Event()
        self.last_headless_preview_at = 0.0
        self.headless_preview_dirty = False
        self.headless_preview_task: asyncio.Task[None] | None = None
        self._pushed_dormant_signature: tuple[object, ...] | None = None
        self._pushed_placeholder_live = False
        self._credentials = CredentialCoordinator(self)
        self._pane = PaneBridge(self)
        self._launched_session_key_entry: SessionApiKeyEntry | None = (
            self._credentials.resolve_member_api_key_entry()
        )
        self.launched_profile_stamp: tuple[str, int, int, str] | None = (
            self._credentials.current_credential_stamp()
        )
        self.config_restart_pending = False
        self.profile_reload_pending = False
        self.pending_missing_session_briefing_reason: str | None = None
        self._headless_keepalive_task: asyncio.Task[None] | None = None

    def read_persisted_system_prompt_prefix(self) -> str | None:
        instructions = self.get_agent_file_path(".instructions.md")
        if not instructions.is_file():
            return None
        with suppress(OSError, UnicodeDecodeError):
            return instructions.read_text(encoding="utf-8", errors="replace").strip()
        return None

    def _write_instructions_unless_frozen(self, system_prompt: str | None) -> Path:
        instructions = self.get_agent_file_path(".instructions.md")
        if system_prompt is not None and not (
            instructions.is_file() and self.has_saved_conversation()
        ):
            write_private_text(instructions, system_prompt)
        return instructions

    def consume_missing_session_briefing_reason(self) -> str | None:
        reason, self.pending_missing_session_briefing_reason = (
            self.pending_missing_session_briefing_reason,
            None,
        )
        return reason

    def bind_terminal_scope(
        self, *, terminal_session_name: str, inner_session_name: str | None = None
    ) -> None:
        self.terminal_session_name = terminal_session_name
        self.inner_session_name = inner_session_name
        base_key = member_pane_key(self.workgroup_name, self.agent_name)
        member_label = f"{self.workgroup_name}/{self.agent_name}"
        if inner_session_name:
            self.pane_key = f"forersi.inner.{inner_session_name}.{base_key}"
            self.pane_label = f"{inner_session_name}:{member_label}"
            self.session_display_name = (
                f"{terminal_session_name}/{inner_session_name}/{member_label}"
            )
        else:
            self.pane_key = base_key
            self.pane_label = member_label
            self.session_display_name = f"{terminal_session_name}/{member_label}"

    async def start(
        self,
        workspace_id: str,
        *,
        initial_state: str,
        is_entry: bool = False,
        focus_pane: bool | None = None,
        dormant: bool = False,
        system_prompt: str | None = None,
    ) -> None:
        async with self.lifecycle:
            if self.closed:
                raise RuntimeError("This runtime was closed and cannot start again.")
            await self.open_runtime(
                workspace_id,
                initial_state=initial_state,
                is_entry=is_entry,
                focus_pane=focus_pane,
                dormant=dormant,
                system_prompt=system_prompt,
            )

    def _ensure_agent_working_directory_exists(self) -> None:
        cwd = self.agent_working_directory
        if not is_isolated_session_cwd(cwd):
            return
        owner_file = ensure_isolated_session_cwd(cwd.name) / ".owner.json"
        if not owner_file.is_file():
            with suppress(OSError):
                payload = {
                    "session_dir": str(self.workflow_directory.resolve()),
                    "session_name": self.workflow_directory.name,
                    "pid": os.getpid(),
                    "created_at": time.time(),
                }
                write_private_text(owner_file, json.dumps(payload) + "\n")

    async def _launch_interactive_pane(
        self,
        workspace_id: str,
        *,
        initial_state: str,
        is_entry: bool,
        focus_pane: bool,
        publish_mcp: bool,
    ) -> None:
        executable = await self.ensure_installed()
        await asyncio.to_thread(self._ensure_agent_working_directory_exists)
        await self._credentials.prepare_member_oauth_lease_and_quotas()
        await self._credentials.scrub_cross_org_thinking_if_credential_changed(
            prior_stamp=self.launched_profile_stamp
        )
        if publish_mcp:
            await self.tool_mcp_host.publish(self.tool_mcp, address_file=self.mcp_address_file())
        await self.ensure_playwright_mcp_url()
        await self.open_conversation()
        command = self.build_launch_command(
            executable, system_prompt=self.effective_system_prompt()
        )
        claim = asyncio.create_task(
            self._pane.launch_agent_pane(
                workspace_id, command, initial_state=initial_state, is_entry=is_entry
            )
        )
        try:
            pane = await asyncio.shield(claim)
        except asyncio.CancelledError as cancellation:
            try:
                await claim
            except Exception as error:
                raise cancellation from error
            self.dormant = self.headless_active = False
            raise
        self.dormant = self.headless_active = False
        if focus_pane:
            await self._pane.focus_pane(pane["terminal_id"])
        agent = await self._pane.wait_for_terminal_ready(pane, is_entry=is_entry)
        await self.wait_for_dispatch_ready(agent)

    async def open_runtime(
        self,
        workspace_id: str,
        *,
        initial_state: str,
        is_entry: bool,
        focus_pane: bool | None,
        dormant: bool = False,
        system_prompt: str | None,
    ) -> None:
        """Acquire MCP route, native conversation, and pane while `self.lifecycle` is held."""
        if self.terminal_id is not None and not self.dormant:
            raise RuntimeError("This runtime already controls a terminal.")
        headless_only = not workspace_id
        self.workspace_id = workspace_id
        self.is_entry_pane = False if headless_only else is_entry
        self.current_pane_state = initial_state
        if system_prompt is not None:
            self.system_prompt_text = system_prompt

        await self._pane.remove_failed_pane()
        await asyncio.to_thread(self._ensure_agent_working_directory_exists)
        try:
            if headless_only or dormant or not self.is_entry_pane:
                await self._credentials.prepare_member_oauth_lease_and_quotas()
                await self._credentials.scrub_cross_org_thinking_if_credential_changed(
                    prior_stamp=self.launched_profile_stamp
                )
                await self.tool_mcp_host.publish(
                    self.tool_mcp, address_file=self.mcp_address_file()
                )
                await asyncio.to_thread(
                    self.prepare_dormant_identity, system_prompt=self.effective_system_prompt()
                )
                if headless_only:
                    self.pane_id = self.terminal_id = None
                else:
                    pane = await self._pane.mount_dormant_pane(
                        workspace_id, initial_state=initial_state
                    )
                    self.pane_id, self.terminal_id = pane["pane_id"], pane["terminal_id"]
                    if self.is_entry_pane and self.inner_session_name is None:
                        await report_terminal_metadata(
                            self.terminal_session_name,
                            "workspace",
                            pane["workspace_id"],
                            {"forersi_entry": pane["terminal_id"]},
                        )
                    get_pane_activation_manager(self.terminal_session_name).register(self)
                self.dormant, self.headless_active = True, False
            else:
                should_focus = (
                    focus_pane
                    if focus_pane is not None
                    else (is_entry and self.inner_session_name is None)
                )
                await self._launch_interactive_pane(
                    workspace_id,
                    initial_state=initial_state,
                    is_entry=is_entry,
                    focus_pane=should_focus,
                    publish_mcp=True,
                )
                get_pane_activation_manager(self.terminal_session_name).register(self)
            self.failed_pane_id = None
            self.acknowledge_profile_reload()
        except BaseException:
            await self.rollback_failed_start()
            raise

    def prepare_dormant_identity(self, *, system_prompt: str | None) -> None:
        pass

    async def open_headless_turn(self) -> bool:
        return False

    async def release_headless_for_pane_attach(self) -> None:
        pass

    def has_live_pane_process(self) -> bool:
        return self.terminal_id is not None and not self.dormant and not self.headless_active

    def has_live_headless_process(self) -> bool:
        return False

    def can_reuse_headless_turn(self) -> bool:
        if (
            not self.has_live_headless_process()
            or not self.headless_active
            or self.closed
            or self.turn_active
            or self.lifecycle.locked()
            or self.config_restart_pending
            or self.profile_reload_pending
        ):
            return False
        manager = get_pane_activation_manager(self.terminal_session_name)
        return (
            self in manager.headless_permit_holders and not manager.headless_turn_semaphore.locked()
        )

    def _cancel_headless_keepalive_timer(self) -> None:
        task, self._headless_keepalive_task = self._headless_keepalive_task, None
        if task is not None and not task.done() and task is not asyncio.current_task():
            task.cancel()

    async def _reap_expired_headless_daemon(self, delay_seconds: float) -> None:
        try:
            await asyncio.sleep(max(1.0, delay_seconds))
        except asyncio.CancelledError:
            return
        if self.closed or self.turn_in_progress or self.dormant or not self.headless_active:
            return
        async with self.lifecycle, self.preempt_lock, self.message_lock:
            if (
                not self.closed
                and not self.turn_in_progress
                and not self.dormant
                and self.headless_active
                and self.current_pane_state in HIBERNATABLE_PANE_STATES
            ):
                await self.suspend_to_dormant_pane()

    async def _sync_dormant_pane(self, *, force_full_text: bool = False) -> None:
        if not self.workspace_id:
            return
        pane = await self._pane.mount_dormant_pane(
            self.workspace_id,
            initial_state=self.current_pane_state,
            force_full_text=force_full_text,
        )
        self.pane_id, self.terminal_id = pane["pane_id"], pane["terminal_id"]

    def _is_live_entry_pane(self) -> bool:
        return (
            bool(self.workspace_id)
            and self.is_entry_pane
            and not self.dormant
            and self.has_live_pane_process()
            and not self.closed
            and self.current_pane_state not in STANDBY_ENTRY_PANE_STATES
        )

    async def ensure_turn_ready(self) -> None:
        """Wake a dormant member and hold a headless or PTY permit before dispatching a prompt."""
        manager = get_pane_activation_manager(self.terminal_session_name)
        async with self.lifecycle:
            if self.closed:
                raise RuntimeError("This runtime was closed and cannot execute a turn.")
            self._cancel_headless_keepalive_timer()
            self.turn_in_progress = True
            try:
                await asyncio.to_thread(self._ensure_agent_working_directory_exists)
                if not self.dormant:
                    self.sync_profile_reload_if_needed()
                    live_ok = (
                        self.has_live_headless_process()
                        if self.headless_active
                        else self.has_live_pane_process()
                    )
                    if self.config_restart_pending or self.profile_reload_pending or not live_ok:
                        await self.suspend_to_dormant_pane()
                    elif self.headless_active:
                        if not self.is_entry_pane:
                            await manager.acquire_headless_turn_permit(self)
                        try:
                            await self.open_headless_turn()
                        except BaseException:
                            if not self.is_entry_pane:
                                manager.release_turn_permit(self)
                            raise
                        return
                    else:
                        # Live interactive panes pass through the same reload/lease gate as headless turns.
                        await self._credentials.prepare_member_oauth_lease_and_quotas()
                        self.sync_profile_reload_if_needed()
                        if self.profile_reload_pending:
                            await self.suspend_to_dormant_pane()
                        else:
                            if not self.is_entry_pane:
                                await manager.acquire_turn_permit(self)
                            return
                if self.workspace_id is None:
                    raise RuntimeError("Start the runtime before dispatching a workflow turn.")
                await self._credentials.prepare_member_oauth_lease_and_quotas()
                await self._credentials.scrub_cross_org_thinking_if_credential_changed(
                    prior_stamp=self.launched_profile_stamp
                )
                if not self.is_entry_pane:
                    await manager.acquire_headless_turn_permit(self)
                    try:
                        await self.ensure_playwright_mcp_url()
                        if await self.open_headless_turn():
                            self.dormant, self.headless_active = False, True
                            if self.workspace_id and manager.is_pane_viewed(self.pane_id):
                                with suppress(OSError, subprocess.CalledProcessError, RuntimeError):
                                    await self._sync_dormant_pane()
                            return
                    except BaseException:
                        manager.release_turn_permit(self)
                        raise
                    manager.release_turn_permit(self)
                if not self.workspace_id:
                    raise RuntimeError(
                        f"{self.harness_name!r} does not support headless execution without a terminal workspace."
                    )
                if not self.is_entry_pane:
                    await manager.acquire_turn_permit(self)
                try:
                    await self.attach_live_pane_runtime()
                except BaseException:
                    manager.release_turn_permit(self)
                    raise
            except BaseException:
                self.turn_in_progress = False
                raise

    async def attach_live_pane_runtime(self) -> None:
        if self.workspace_id is None:
            raise RuntimeError("Workspace identity is missing for pane activation.")
        if self.headless_active:
            await self.release_headless_for_pane_attach()
        prior_pane_state = self.current_pane_state
        promoted_entry = self.is_entry_pane and prior_pane_state in STANDBY_ENTRY_PANE_STATES
        if promoted_entry:
            self.current_pane_state = "ready"
        try:
            await self._launch_interactive_pane(
                self.workspace_id,
                initial_state=self.current_pane_state,
                is_entry=self.is_entry_pane,
                focus_pane=False,
                publish_mcp=False,
            )
        except BaseException:
            if promoted_entry:
                self.current_pane_state = prior_pane_state
            try:
                await self.suspend_to_dormant_pane()
            except Exception as cleanup_error:
                logger.opt(exception=cleanup_error).warning(
                    "Could not fully suspend {} after a failed pane attach: {}",
                    self.agent_name,
                    cleanup_error,
                )
            raise
        self.failed_pane_id = None
        self.acknowledge_profile_reload()
        if promoted_entry and self.on_entry_pane_activated is not None:
            self.on_entry_pane_activated()
        get_pane_activation_manager(self.terminal_session_name).register(self)

    async def rebind_live_entry_pane(self, *, focus: bool = False) -> None:
        if self.closed or not self.workspace_id or not self.is_entry_pane:
            return
        await self.attach_live_pane_runtime()
        if focus and self.terminal_id is not None:
            await self._pane.focus_pane(self.terminal_id)

    async def activate_for_viewer(self) -> None:
        if self.closed or not self.workspace_id:
            return
        if self.has_live_pane_process():
            if self.is_entry_pane:
                self.sync_profile_reload_if_needed()
                if self.profile_reload_pending and not self.turn_active:
                    await self.reconnect(initial_state=self.current_pane_state)
            return
        async with self.lifecycle:
            if self.closed or self.workspace_id is None or self.has_live_pane_process():
                return
            if not self.is_entry_pane:
                await self._sync_dormant_pane(force_full_text=True)
                get_pane_activation_manager(self.terminal_session_name).register(self)
                return
            if (
                self.has_pending_credential_reload()
                and (self.has_saved_conversation() or bool(self.conversation_files()))
                and not await asyncio.to_thread(self.has_substantive_conversation_work)
            ):
                async with self.preempt_lock, self.message_lock:
                    await self._purge_and_seal_unsettled_locked()
                    self.last_prompt_accepted = False
                    self._pushed_dormant_signature = None
            await self.attach_live_pane_runtime()

    async def suspend_if_idle(self) -> None:
        if (
            self.closed
            or self.is_entry_pane
            or self.dormant
            or self.turn_in_progress
            or self.lifecycle.locked()
            or self.preempt_lock.locked()
            or self.message_lock.locked()
        ):
            return
        async with self.lifecycle, self.preempt_lock, self.message_lock:
            if (
                self.closed
                or self.is_entry_pane
                or self.dormant
                or self.turn_in_progress
                or self.current_pane_state not in HIBERNATABLE_PANE_STATES
            ):
                return
            manager = get_pane_activation_manager(self.terminal_session_name)
            if (
                self.headless_active
                and self.has_live_headless_process()
                and self.current_pane_state in ("waiting", "sleeping")
                and not self.config_restart_pending
                and not self.profile_reload_pending
            ):
                manager.release_turn_permit(self)
                if not manager.headless_turn_semaphore.locked():
                    if self.workspace_id:
                        await self._sync_dormant_pane()
                        manager.register(self)
                    self._cancel_headless_keepalive_timer()
                    self._headless_keepalive_task = asyncio.create_task(
                        self._reap_expired_headless_daemon(_HEADLESS_DAEMON_KEEPALIVE_SECONDS)
                    )
                    return
            await self.suspend_to_dormant_pane()

    async def _cancel_headless_preview_task(self) -> None:
        self.headless_preview_dirty = False
        task, self.headless_preview_task = self.headless_preview_task, None
        if task is not None and task is not asyncio.current_task():
            if not task.done():
                task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    async def suspend_to_dormant_pane(self) -> None:
        self._cancel_headless_keepalive_timer()
        await self._cancel_headless_preview_task()
        manager = get_pane_activation_manager(self.terminal_session_name)
        try:
            if self.workspace_id:
                if self.headless_active:
                    try:
                        await self.stop_agent_runtime(fast=True)
                    finally:
                        self.dormant, self.headless_active = True, False
                        await self._sync_dormant_pane()
                else:
                    try:
                        await self._sync_dormant_pane()
                        self.dormant = True
                    finally:
                        self.headless_active = False
                        await self.stop_agent_runtime(fast=True)
                manager.register(self)
            else:
                self.headless_active = False
                await self.stop_agent_runtime(fast=True)
        finally:
            self.dormant = True
            self.headless_active = False
            manager.release_turn_permit(self)

    async def prepare_for_conversation_reset(self) -> None:
        self._cancel_headless_keepalive_timer()
        if self.headless_active:
            try:
                await self.stop_agent_runtime(fast=True)
            finally:
                self.dormant, self.headless_active = True, False
                get_pane_activation_manager(self.terminal_session_name).release_turn_permit(self)
        elif not self.dormant:
            await self.suspend_to_dormant_pane()
        self.pending_delivery = None
        self.live_model_selection = None

    async def archive_active_conversation(self) -> bool:
        return False

    def has_substantive_conversation_work(self) -> bool:
        from forersi.agent_runtimes.usage.saved_transcript import has_substantive_saved_member_work

        return has_substantive_saved_member_work(
            self.workflow_directory,
            self.workgroup_name,
            self.agent_name,
            extra_files=self.conversation_files(),
        )

    async def purge_unsettled_conversation_files(self) -> bool:
        return False

    async def _purge_and_seal_unsettled_locked(self) -> bool:
        await self.prepare_for_conversation_reset()
        quiescent_member: MemberUsage | None = None
        if self.on_seal_discarded_usage is not None:
            from forersi.agent_runtimes.usage.summary import collect_single_member_usage

            with suppress(OSError, ValueError):
                quiescent_member = await asyncio.to_thread(
                    collect_single_member_usage,
                    self.workflow_directory,
                    workgroup=self.workgroup_name,
                    agent=self.agent_name,
                    harness=self.harness_name,
                )
        purged = await self.purge_unsettled_conversation_files()
        if purged and self.on_seal_discarded_usage is not None:
            with suppress(OSError, ValueError):
                await asyncio.to_thread(self.on_seal_discarded_usage, quiescent_member)
        return purged

    async def discard_unsettled_conversation(self, *, rebind_entry_pane: bool = True) -> bool:
        if self.closed:
            return False
        async with self.lifecycle:
            was_live_entry = self._is_live_entry_pane()
            async with self.preempt_lock, self.message_lock:
                purged = await self._purge_and_seal_unsettled_locked()
                self._frozen_accessible_directories = None
                self._playwright_mcp_decided = False
                self.last_prompt_accepted = False
                self.pending_missing_session_briefing_reason = None
                self._pushed_dormant_signature = None
                if self.workspace_id is not None and (purged or not self.dormant):
                    await self.suspend_to_dormant_pane()
            if rebind_entry_pane and was_live_entry:
                await self.rebind_live_entry_pane(focus=False)
            return purged

    async def try_reset_conversation_in_place(self) -> bool | None:
        return None

    async def reset_conversation(
        self,
        *,
        rebind_entry_pane: bool = True,
        before_rebind: Callable[[], Awaitable[None]] | None = None,
    ) -> bool:
        """Archive the active native conversation so the next turn starts from clean zero context."""
        async with self.lifecycle:
            was_live_entry = self._is_live_entry_pane()
            async with self.preempt_lock, self.message_lock:
                self._frozen_accessible_directories = None
                self._playwright_mcp_decided = False
                if (
                    self.headless_active
                    and self.has_live_headless_process()
                    and not self.is_entry_pane
                    and not self.closed
                    and not self.config_restart_pending
                    and not self.profile_reload_pending
                ):
                    in_place = await self.try_reset_conversation_in_place()
                    if in_place is not None:
                        self.pending_delivery = None
                        self._pushed_dormant_signature = None
                        return in_place
                await self.prepare_for_conversation_reset()
                archived = await self.archive_active_conversation()
                if self.workspace_id is not None and (archived or not self.dormant):
                    await self.suspend_to_dormant_pane()
            if archived and before_rebind is not None:
                await before_rebind()
            if (
                rebind_entry_pane
                and was_live_entry
                and archived
                and not self.closed
                and not self.has_live_pane_process()
            ):
                await self.rebind_live_entry_pane(focus=False)
            return archived

    async def preempt_and_steer(
        self,
        message: str,
        *,
        sender: str = "workflow",
        preempt_background_wait: bool = True,
    ) -> bool:
        """Preempt any active mid-turn stream or tool execution and inject `message` in place."""
        delivery = (
            DeliveryMode.STEER_PREEMPT if preempt_background_wait else DeliveryMode.STEER_ADVISORY
        )
        await self.send_message(message, mode=delivery, sender=sender)
        return True

    async def abort_and_archive_turn(self, *, reason: str | None = None) -> bool:
        """Kill any hung CLI process tree out-of-band on turn timeout/abort and archive its conversation."""
        _ = reason
        return await self.reset_conversation()

    def stall_timeout_category(self) -> Literal["background", "tool", "idle"]:
        return "idle"

    async def finalize_aborted_pane_and_permits(self) -> None:
        self._cancel_headless_keepalive_timer()
        await self._cancel_headless_preview_task()
        manager = get_pane_activation_manager(self.terminal_session_name)
        try:
            self.queue.clear()
            self.clear_steers()
            self.pending_delivery = None
            self.turn_in_progress = False
            self.live_model_selection = None
            self.reset_step_completion()
            self.dormant, self.headless_active = True, False
            if self.workspace_id and not self.is_entry_pane and not self.closed:
                with suppress(OSError, subprocess.CalledProcessError, RuntimeError):
                    await self._sync_dormant_pane()
                    manager.register(self)
        finally:
            self.dormant = True
            self.headless_active = False
            manager.release_turn_permit(self)

    async def wait_for_operator_turn(self) -> None:
        if self.current_pane_state not in TERMINAL_PANE_STATES:
            await self.ensure_turn_ready()

    async def send_message(
        self,
        message: str,
        mode: MessageDeliveryMode | DeliveryMode = "queue",
        *,
        sender: str = "workflow",
        preempt_background_wait: bool = False,
        claim_token: str | None = None,
    ) -> None:
        """Deliver `message` via `DeliveryMode` (`queue` / advisory / preempt)."""
        delivery = resolve_delivery_mode(mode, preempt_background_wait=preempt_background_wait)
        if not message.strip():
            raise ValueError(f"{self.harness_name} requires a non-empty {delivery.value} message.")
        await self._deliver_message(
            message,
            delivery,
            sender=sender,
            claim_token=claim_token if delivery is DeliveryMode.STEER_ADVISORY else None,
        )

    @abstractmethod
    async def _deliver_message(
        self,
        message: str,
        delivery: DeliveryMode,
        *,
        sender: str = "workflow",
        claim_token: str | None = None,
    ) -> None:
        """Harness-specific delivery for `DeliveryMode.{QUEUE,STEER_ADVISORY,STEER_PREEMPT}`."""

    def enqueue_prompt(
        self,
        message: str,
        mode: MessageDeliveryMode,
        sender: str,
        *,
        preempt: bool = False,
        claim_token: str | None = None,
    ) -> None:
        """Keep the sender, `preempt` bit, and optional mailbox `claim_token` on buffered steers."""
        if mode == "steer":
            entry: SteerMessage = {"sender": sender, "message": message}
            if preempt:
                entry["preempt"] = True
            if claim_token:
                entry["claim_token"] = claim_token
            self.steers.append(entry)
        else:
            self.queue.append(message)

    @staticmethod
    def _collect_steer_claim_tokens(entries: Sequence[SteerMessage]) -> list[str]:
        tokens: list[str] = []
        for entry in entries:
            single = entry.get("claim_token")
            if isinstance(single, str) and single and single not in tokens:
                tokens.append(single)
            for extra in entry.get("claim_tokens") or ():
                if isinstance(extra, str) and extra and extra not in tokens:
                    tokens.append(extra)
        return tokens

    def _emit_steer_accepted(self, entries: Sequence[SteerMessage]) -> None:
        if (
            self.on_steer_accepted is not None
            and entries
            and (tokens := self._collect_steer_claim_tokens(entries))
        ):
            self.on_steer_accepted(tokens)

    def next_steer_is_preempt(self) -> bool:
        return bool(self.steers) and bool(self.steers[0].get("preempt"))

    def has_preempt_steer(self) -> bool:
        return any(bool(entry.get("preempt")) for entry in self.steers)

    def coalesce_steers_for_preempt(self) -> bool:
        """Coalesce buffered advisory steers ahead of an urgent preempt steer into one entry."""
        if not self.has_preempt_steer():
            return False
        if len(self.steers) == 1:
            return True
        first_sender = str(self.steers[0].get("sender") or "workflow")
        merged = "\n\n".join(
            text for entry in self.steers if (text := str(entry.get("message") or "").strip())
        )
        collected_tokens = self._collect_steer_claim_tokens(tuple(self.steers))
        self.steers.clear()
        if merged:
            merged_entry: SteerMessage = {
                "sender": first_sender,
                "message": merged,
                "preempt": True,
            }
            if collected_tokens:
                merged_entry["claim_tokens"] = collected_tokens
            self.steers.append(merged_entry)
            return True
        return False

    @property
    def has_pending_prompt(self) -> bool:
        return bool(self.queue) or self.pending_delivery is not None

    @property
    def turn_active(self) -> bool:
        return self.turn_in_progress or self.has_pending_prompt

    def is_operator_turn_busy(self) -> bool:
        return self.turn_active

    async def latest_operator_input_unix_ms(self) -> int | None:
        return await self._pane.latest_operator_input_unix_ms()

    @property
    def has_unsettled_steers(self) -> bool:
        return bool(self.steers)

    @property
    def has_ready_steers(self) -> bool:
        return (
            self.has_unsettled_steers
            and self.pending_delivery != "steer"
            and not self.step_completed
            and self.failure is None
        )

    def begin_prompt(self, mode: MessageDeliveryMode) -> str:
        """Claim one prompt (keeping front steer until `accept_prompt`)."""
        self.pending_delivery = mode
        return self.queue.popleft() if mode == "queue" else self.steers[0]["message"]

    def accept_prompt(self) -> None:
        """Commit the current handoff and acknowledge any front steer claim tokens."""
        if self.pending_delivery == "steer":
            self._emit_steer_accepted((self.steers.popleft(),))
        elif self.pending_delivery == "queue":
            self.last_prompt_accepted = True
        self.pending_delivery = None

    def clear_steers(self) -> None:
        if self.pending_delivery == "steer":
            self.pending_delivery = None
        self.steers.clear()

    def remove_steers_matching(self, predicate: Callable[[Mapping[str, object]], bool]) -> int:
        if not self.steers:
            return 0
        front_removed = bool(predicate(self.steers[0]))
        kept = [entry for entry in self.steers if not predicate(entry)]
        removed = len(self.steers) - len(kept)
        if removed:
            self.steers.clear()
            self.steers.extend(kept)
            if front_removed and self.pending_delivery == "steer":
                self.pending_delivery = None
        return removed

    def drain_unconsumed_steers(self) -> list[str]:
        if self.pending_delivery == "steer":
            return []
        drained = list(self.steers)
        pending = [notice["message"] for notice in drained]
        self.clear_steers()
        self._emit_steer_accepted(drained)
        return pending

    @abstractmethod
    async def wait_for_settle(self) -> None: ...

    def reset_step_completion(self) -> None:
        self.step_completed = False
        self._completed_exit_tool_name = None
        self._completed_exit_tool_exempted = False
        self._exempted_exit_tool_call_id = None
        self.last_stream_activity_at = 0.0
        self.step_completed_event.clear()
        self.post_completion_tool_event.clear()

    def record_stream_activity(self, *, assistant_output: bool = False) -> None:
        _ = assistant_output
        self.last_stream_activity_at = time.monotonic()
        if (
            self.headless_active
            and self.turn_in_progress
            and not self.closed
            and bool(self.workspace_id)
            and get_pane_activation_manager(self.terminal_session_name).is_pane_viewed(self.pane_id)
        ):
            self.headless_preview_dirty = True
            if self.headless_preview_task is None or self.headless_preview_task.done():
                self.headless_preview_task = asyncio.create_task(
                    self._pane.refresh_viewed_headless_pane()
                )

    def notify_step_completed(self, *, exit_tool_name: str | None = None) -> None:
        if not self.step_completed:
            self.step_completed = True
            clean_exit = exit_tool_name.strip() if isinstance(exit_tool_name, str) else ""
            self._completed_exit_tool_name = clean_exit or None
            self._completed_exit_tool_exempted = False
            self._exempted_exit_tool_call_id = None
            self.step_completed_event.set()

    def _matches_completed_exit_tool(self, tool_name: str | None) -> bool:
        target = self._completed_exit_tool_name
        if not target or not isinstance(tool_name, str) or not (clean := tool_name.strip()):
            return False
        return (
            clean == target
            or clean.endswith((f"__{target}", f":{target}", f"/{target}"))
            or (clean.startswith("mcp_") and clean.endswith(f"_{target}"))
        )

    def notify_post_completion_tool_call(
        self, *, tool_name: str | None = None, tool_call_id: str | None = None
    ) -> None:
        if not self.step_completed or self.closed:
            return
        clean_id = tool_call_id.strip() if isinstance(tool_call_id, str) else ""
        if clean_id and clean_id == self._exempted_exit_tool_call_id:
            return
        if not self._completed_exit_tool_exempted and self._matches_completed_exit_tool(tool_name):
            self._completed_exit_tool_exempted = True
            if clean_id:
                self._exempted_exit_tool_call_id = clean_id
            return
        self.post_completion_tool_event.set()

    def notify_compaction_completed(self) -> None:
        if self.on_compaction_completed is not None and not self.closed:
            self.on_compaction_completed()

    def notify_prompt_usage(self, prompt_tokens: int) -> None:
        if prompt_tokens > 0 and self.on_prompt_usage_observed is not None and not self.closed:
            self.on_prompt_usage_observed(prompt_tokens)

    def record_tool_call(self, tool_name: str | None) -> None:
        if self.on_tool_call_observed is not None and not self.closed:
            self.on_tool_call_observed(tool_name)

    async def interrupt_completed_turn(self, *, force: bool = False) -> None:
        pass

    async def watch_post_completion_tool_calls(self) -> None:
        await self.post_completion_tool_event.wait()
        if self.closed or not self.step_completed:
            return
        logger.info(
            "{} observed a new tool call after completed step; issuing one clean turn interrupt",
            self.session_display_name,
        )
        with suppress(OSError, subprocess.CalledProcessError, RuntimeError, ValueError):
            await self.interrupt_completed_turn(force=True)

    async def close(self, *, fast: bool = False, preserve_retired_pane: bool = False) -> None:
        """Stop the agent and unpublish MCP under `lifecycle -> preempt_lock -> message_lock`."""
        async with self.lifecycle, self.preempt_lock, self.message_lock:
            self.closed = True
            await self._cancel_headless_preview_task()
            await self.release_runtime(fast=fast, preserve_retired_pane=preserve_retired_pane)

    @classmethod
    def has_saved_member(
        cls, workflow_directory: Path, workgroup_name: str, agent_name: str
    ) -> bool:
        return False

    @classmethod
    def saved_member_mtime(
        cls, workflow_directory: Path, workgroup_name: str, agent_name: str
    ) -> float:
        base = cls.member_file_path(workflow_directory, workgroup_name, agent_name)
        try:
            entries = list(base.parent.iterdir()) if base.parent.is_dir() else []
        except OSError:
            return 0.0
        latest, prefix = 0.0, base.name
        for entry in entries:
            if entry.name == prefix or entry.name.startswith(f"{prefix}."):
                with suppress(OSError):
                    latest = max(latest, entry.stat().st_mtime)
                    if entry.is_dir():
                        for child in entry.iterdir():
                            latest = max(latest, child.stat().st_mtime)
        return latest

    def has_saved_conversation(self) -> bool:
        return self.has_saved_member(self.workflow_directory, self.workgroup_name, self.agent_name)

    def resolve_member_api_key_entry(self) -> SessionApiKeyEntry | None:
        return self._credentials.resolve_member_api_key_entry()

    def session_auth_mode(self) -> CredentialMode:
        return self._credentials.session_auth_mode()

    def member_session_key_overrides(self) -> dict[str, str | None]:
        return self._credentials.member_session_key_overrides()

    def resolve_member_oauth_profile_id(self) -> str:
        return self._credentials.resolve_member_oauth_profile_id()

    def on_session_credentials_updated(self) -> None:
        """Hook called when dormant member credentials change before the next turn wakes."""

    def has_pending_credential_reload(self) -> bool:
        return self._credentials.has_pending_credential_reload()

    def sync_profile_reload_if_needed(self) -> bool:
        return self._credentials.sync_profile_reload_if_needed()

    def acknowledge_profile_reload(self) -> None:
        self._credentials.acknowledge_profile_reload()

    async def try_reload_mid_turn_credentials(self) -> bool:
        return await self._credentials.try_reload_mid_turn_credentials()

    def effective_working_directory(self) -> Path:
        """Return the directory passed as process `cwd` for panes and headless background turns."""
        return self.agent_working_directory

    async def is_healthy(self) -> bool:
        """Return whether this member's terminal pane and control transport are still live."""
        if self.closed:
            return False
        if self.dormant:
            return self.pane_id is not None or self.workspace_id == ""
        self.sync_profile_reload_if_needed()
        if self.profile_reload_pending and not self.turn_active:
            return False
        if self.headless_active:
            return self.pane_id is not None or self.workspace_id == ""
        try:
            return await self.get_agent() is not None
        except (OSError, subprocess.CalledProcessError, ValueError):
            return False

    async def reconnect(self, *, initial_state: str) -> bool:
        """Restart a disconnected member in place under `lifecycle` without stealing focus."""
        async with self.lifecycle:
            if self.closed:
                raise RuntimeError("This runtime was closed and cannot reconnect.")
            allow_fresh_profile_reload = self.profile_reload_pending and not self.turn_active
            if self.workspace_id is None or (
                not allow_fresh_profile_reload
                and self.last_prompt_accepted
                and not self.has_saved_conversation()
            ):
                return False
            prior_stamp = self.launched_profile_stamp
            was_dormant = self.dormant
            target_dormant = (not self.is_entry_pane) or was_dormant
            if self.pane_id is not None:
                self.current_pane_state = initial_state
                await self.tool_mcp_host.publish(
                    self.tool_mcp,
                    address_file=self.mcp_address_file(),
                )
                async with self.preempt_lock, self.message_lock:
                    await self.suspend_to_dormant_pane()
                if target_dormant:
                    await self._credentials.scrub_cross_org_thinking_if_credential_changed(
                        prior_stamp=prior_stamp
                    )
                    await asyncio.to_thread(
                        self.prepare_dormant_identity,
                        system_prompt=self.effective_system_prompt(),
                    )
                    self.acknowledge_profile_reload()
                else:
                    await self.attach_live_pane_runtime()
                return True
            async with self.preempt_lock, self.message_lock:
                await self.release_runtime(fast=True)
            await self.open_runtime(
                self.workspace_id,
                initial_state=initial_state,
                is_entry=self.is_entry_pane,
                focus_pane=False,
                system_prompt=self.system_prompt_text,
                dormant=target_dormant,
            )
            return True

    @classmethod
    async def can_open_standby(
        cls,
        *,
        model: str | None = None,
        session_dir: Path | None = None,
    ) -> bool:
        _ = model, session_dir
        return False

    @classmethod
    async def _can_open_session_standby(
        cls,
        executable: Path | None,
        oauth_probe: Callable[[Path], Awaitable[bool]],
        *,
        model: str | None = None,
        session_dir: Path | None = None,
        extra_exceptions: tuple[type[BaseException], ...] = (),
    ) -> bool:
        return await can_open_session_standby(
            cls.harness_name,
            executable,
            oauth_probe,
            model=model,
            session_dir=session_dir,
            extra_exceptions=extra_exceptions,
        )

    @classmethod
    async def _ensure_session_or_interactive_auth(
        cls,
        executable: Path,
        oauth_probe: Callable[[Path], Awaitable[bool]],
        *,
        harness_key: str,
        model: str | None = None,
        session_dir: Path | None = None,
        sign_in_fn: Callable[[dict[str, str]], Awaitable[bool]] | None = None,
    ) -> None:
        await ensure_session_or_interactive_auth(
            cls,
            executable,
            oauth_probe,
            harness_key=harness_key,
            model=model,
            session_dir=session_dir,
            sign_in_fn=sign_in_fn,
        )

    async def publish_agent_state_to_pane(
        self,
        state: str,
        *,
        tool_calls: int | None = None,
        wait_target: str | None = None,
    ) -> None:
        await self._pane.publish_agent_state_to_pane(
            state,
            tool_calls=tool_calls,
            wait_target=wait_target,
            quiescent_states=QUIESCENT_PANE_STATES,
        )

    def native_session_id(self) -> str | None:
        return None

    def native_active_subagents(self) -> int:
        return 0

    def notify_auth_required(self, required: bool) -> None:
        if self.on_auth_required_changed is not None:
            self.on_auth_required_changed(required)

    def model_selection(self) -> tuple[str | None, str | None]:
        return self.live_model_selection or (self.agent_config.model, self.agent_config.effort)

    def effective_auto_compact_tokens(self) -> int:
        return resolve_auto_compact_tokens(
            self.active_model_identifier(), target=self.agent_config.auto_compact_tokens
        )

    def active_model_identifier(self) -> str | None:
        return (
            self.live_model_selection[0]
            if self.live_model_selection and self.live_model_selection[0]
            else None
        ) or self.agent_config.model

    def tool_output_spill_directory(self) -> Path:
        return self.workflow_directory.resolve() / WorkflowConfig.RUNTIME_DIR_NAME / "tool_outputs"

    def record_model_selection(self, model: object, effort: object = None) -> None:
        if not isinstance(model, str):
            return
        cleaned = model.strip()
        if not cleaned or (cleaned.startswith("<") and cleaned.endswith(">")):
            return
        selection = (cleaned, (effort.strip() if isinstance(effort, str) else "") or None)
        if selection != self.live_model_selection:
            self.live_model_selection = selection
            if self.on_model_selection_changed is not None:
                self.on_model_selection_changed()

    def conversation_files(self) -> tuple[Path, ...]:
        return ()

    @classmethod
    async def remove_workflow_storage(cls, workflow_directory: Path) -> None:
        pass

    @classmethod
    @abstractmethod
    async def ensure_installed(cls) -> Path: ...

    @classmethod
    @abstractmethod
    async def ensure_authenticated(
        cls, executable: Path, *, model: str | None = None, session_dir: Path | None = None
    ) -> None: ...

    @classmethod
    async def interactive_sign_in(
        cls, executable: Path, *, environment: dict[str, str], model: str | None = None
    ) -> bool:
        return False

    async def open_conversation(self) -> None:
        pass

    @abstractmethod
    def build_launch_command(
        self, executable: Path, *, system_prompt: str | None = None
    ) -> list[str]: ...

    def effective_system_prompt(self, system_prompt: str | None = None) -> str | None:
        """Return `system_prompt` (or `self.system_prompt_text`) with any `max_subagents` policy appended."""
        base = system_prompt if system_prompt is not None else self.system_prompt_text
        if base is not None and "\n\nSubagent policy: " in base:
            base = base.split("\n\nSubagent policy: ", 1)[0]
        elif base is not None and base.startswith("Subagent policy: "):
            base = ""
        limit = (
            self.agent_config.max_subagents
            if self.agent_config.max_subagents is not None
            else AgentConfig.DEFAULT_MAX_SUBAGENTS
        )
        if limit <= 0:
            policy = (
                "Subagent policy: Subagents are disabled for this seat (`max_subagents=0`); "
                "carry out all research, coding, and verification directly in this session "
                "without invoking native CLI subagents or `delegate_subagent`."
            )
        else:
            if self._frozen_delegate_subagent_flag is None:
                self._frozen_delegate_subagent_flag = any(
                    getattr(tool, "__name__", "") == "delegate_subagent" for tool in self.tools
                )
            has_delegate = self._frozen_delegate_subagent_flag
            tool_channel = (
                "through your CLI's native subagent tool (and `delegate_subagent` when you want "
                "another model family)"
                if has_delegate
                else "through your CLI's native subagent tool"
            )
            read_only_clause = (
                " and staying read-only on this read-only seat" if self.subagent_read_only else ""
            )
            policy = (
                f"Subagent policy: Up to `max_subagents={limit}` concurrent subagents are "
                f"available {tool_channel}, inheriting your current model and reasoning effort by "
                f"default{read_only_clause}. For heavy multi-file, log, repo, paper, or wiki "
                f"sweeps, fan out 2-4 parallel read-only subagents that return concise findings "
                f"with `file:line` coordinates, and verify key source code or artifacts firsthand "
                f"before acting. Handle quick 1-3 file checks yourself, and never let concurrent "
                f"subagents edit the same working tree."
            )
        return f"{base.rstrip()}\n\n{policy}" if base and base.strip() else policy

    def accessible_directories(self) -> tuple[Path, ...]:
        """Return deduplicated `--add-dir` roots, freezing once a conversation is active for KV stability."""
        if self._frozen_accessible_directories is not None:
            return self._frozen_accessible_directories
        resolved_workflow = self.workflow_directory.resolve()
        # `extra_directories` supplied by `workflow_accessible_directories()` already owns session
        # root exposure (including `exclude_private_eval=True` splitting). Fall back to
        # `resolved_workflow` only when no `extra_directories` were provided.
        base_roots: Sequence[Path] = (
            self.extra_directories if self.extra_directories else (resolved_workflow,)
        )
        candidates = [
            directory
            for directory in (*base_roots, *self.skill_directories)
            if directory == resolved_workflow or directory.exists()
        ]
        computed = prune_covered_directories(candidates)
        if (
            self.has_saved_conversation()
            or self.has_live_headless_process()
            or self.has_live_pane_process()
        ):
            self._frozen_accessible_directories = computed
        return computed

    def set_extra_directories(self, directories: Sequence[Path]) -> None:
        """Update `extra_directories`, unfreezing only when a genuinely new external root appears."""
        normalized = prune_covered_directories(directories)
        self.extra_directories = normalized
        baseline = self._frozen_accessible_directories or tuple(
            getattr(self, "launched_directories", ())
        )
        if not baseline:
            return
        resolved_workflow = self.workflow_directory.resolve()
        for candidate in normalized:
            if not candidate.exists():
                continue
            if candidate == resolved_workflow or any(
                candidate.is_relative_to(root) for root in baseline
            ):
                continue
            # A genuinely new external root outside the baseline roots appeared on disk;
            # unfreeze and schedule a safe next-turn restart when a live process is active.
            self._frozen_accessible_directories = None
            if self.has_live_headless_process() or self.has_live_pane_process():
                self.config_restart_pending = True
            return

    def refresh_agent_config(self) -> None:
        launched_skills = getattr(self, "launched_skill_directories", None)
        if launched_skills is not None and launched_skills != self.skill_directories:
            self._frozen_accessible_directories = None

    def launch_environment(self) -> Mapping[str, str | None]:
        return {}

    async def wait_for_dispatch_ready(self, agent: dict[str, object]) -> None:
        pass

    STOP_EXIT_KEYS: ClassVar[tuple[str, ...]] = ("ctrl+c", "ctrl+c")

    async def stop_agent_runtime(self, *, fast: bool = False) -> None:
        if (agent := await self.get_agent()) is None:
            return
        await send_terminal_agent_keys(
            self.terminal_session_name, target=str(agent["terminal_id"]), keys=self.STOP_EXIT_KEYS
        )
        try:
            await wait_terminal_agent(
                self.terminal_session_name,
                target=str(agent["terminal_id"]),
                until_stopped=True,
                timeout_ms=1_500 if fast else 30_000,
            )
        except (subprocess.CalledProcessError, TimeoutError):
            if not fast:
                raise
            with suppress(OSError, subprocess.CalledProcessError):
                await remove_terminal_pane(
                    self.terminal_session_name,
                    key=self.pane_key,
                    terminal_id=str(agent["terminal_id"]),
                )

    def warm_playwright_mcp_if_allowed(self) -> None:
        if self.has_native_web_fetch or not self.allow_playwright_mcp:
            return
        from forersi.agent_runtimes.tools.playwright_mcp import resolve_playwright_mcp_server

        if (server := resolve_playwright_mcp_server(self.tool_mcp_host)) is not None:
            server.start_background()

    PLAYWRIGHT_FIRST_TURN_WAIT_SECONDS: ClassVar[float] = 2.0

    async def ensure_playwright_mcp_url(self) -> str | None:
        if self.has_native_web_fetch or not self.allow_playwright_mcp:
            self.playwright_mcp_url, self._playwright_mcp_decided = None, True
            return None
        if self._playwright_mcp_decided:
            return self.playwright_mcp_url
        from forersi.agent_runtimes.tools.playwright_mcp import resolve_playwright_mcp_server

        server = resolve_playwright_mcp_server(self.tool_mcp_host)
        if server is None or server.url is not None:
            self.playwright_mcp_url = server.url if server is not None else self.playwright_mcp_url
            self._playwright_mcp_decided = True
            return self.playwright_mcp_url
        server.start_background()
        bg_task = getattr(server, "_bg_start_task", None)
        if bg_task is not None and not bg_task.done():
            await asyncio.wait({bg_task}, timeout=self.PLAYWRIGHT_FIRST_TURN_WAIT_SECONDS)
        if server.url is not None:
            self.playwright_mcp_url = server.url
        self._playwright_mcp_decided = True
        return self.playwright_mcp_url

    def tool_stdio_server(self) -> dict[str, object]:
        bridge = stage_runtime_asset(
            Path(__file__).resolve().parent / "tools" / "tool_stdio.py", "tools"
        )
        return {
            "command": sys.executable,
            "args": ["-I", "-S", str(bridge), str(self.mcp_address_file())],
        }

    def mcp_address_file(self) -> Path:
        return member_mcp_address_path(
            self.workflow_directory, self.harness_name, self.workgroup_name, self.agent_name
        )

    @classmethod
    def harness_dir(cls, workflow_directory: Path) -> Path:
        return (
            workflow_directory
            / WorkflowConfig.RUNTIME_DIR_NAME
            / WorkflowConfig.HARNESSES_DIR_NAME
            / cls.harness_name
        )

    @classmethod
    def member_file_path(
        cls, workflow_directory: Path, workgroup_name: str, agent_name: str, suffix: str = ""
    ) -> Path:
        return (
            cls.harness_dir(workflow_directory)
            / f"member-{workgroup_name.encode().hex()}-{agent_name.encode().hex()}{suffix}"
        )

    @classmethod
    def snapshot_portable_storage(cls, workflow_directory: Path) -> None:
        pass

    @classmethod
    def reconcile_relocated_storage(cls, workflow_directory: Path) -> None:
        pass

    def get_agent_file_path(self, suffix: str) -> Path:
        return self.member_file_path(
            self.workflow_directory, self.workgroup_name, self.agent_name, suffix
        )

    async def get_agent(self) -> dict[str, object] | None:
        return await self._pane.get_agent()

    async def release_runtime(self, *, fast: bool, preserve_retired_pane: bool = False) -> None:
        self._cancel_headless_keepalive_timer()
        await self._cancel_headless_preview_task()
        get_pane_activation_manager(self.terminal_session_name).unregister(self)
        target = self.terminal_id
        try:
            await self._pane.remove_failed_pane()
            await self.stop_agent_runtime(fast=fast)
            kept_retired = False
            if preserve_retired_pane and not fast and bool(self.workspace_id):
                with suppress(OSError, subprocess.CalledProcessError, RuntimeError, ValueError):
                    await self._pane.mount_dormant_pane(
                        self.workspace_id, initial_state="retired", force_full_text=True
                    )
                    self.failed_pane_id = None
                    kept_retired = True
            if target is not None and not kept_retired:
                with suppress(OSError, subprocess.CalledProcessError):
                    await remove_terminal_pane(
                        self.terminal_session_name, key=self.pane_key, terminal_id=target
                    )
            self.pane_id = self.terminal_id = None
            self.dormant = self.headless_active = False
            self._pushed_dormant_signature, self._pushed_placeholder_live = None, False
            self.acknowledge_profile_reload()
        finally:
            await self.tool_mcp_host.unpublish(self.tool_mcp)

    async def rollback_failed_start(self) -> None:
        async def _cleanup() -> None:
            async with AsyncExitStack() as rollback:
                rollback.push_async_callback(self.tool_mcp_host.unpublish, self.tool_mcp)
                rollback.push_async_callback(self._pane.remove_failed_pane)
                await self.stop_agent_runtime(fast=True)

        cleanup_task = asyncio.create_task(_cleanup())
        cancelled = False
        try:
            try:
                await asyncio.shield(cleanup_task)
            except asyncio.CancelledError:
                cancelled = True
                await cleanup_task
        except Exception as cleanup_error:
            logger.opt(exception=cleanup_error).warning(
                "Could not fully roll back {} after a failed start: {}",
                self.agent_name,
                cleanup_error,
            )
        finally:
            get_pane_activation_manager(self.terminal_session_name).release_turn_permit(self)
            self.pane_id = self.terminal_id = None
        if cancelled:
            raise asyncio.CancelledError

    @classmethod
    async def ensure_ephemeral_standby(
        cls, *, model: str | None = None, session_dir: Path | None = None
    ) -> bool:
        return await cls.can_open_standby(model=model, session_dir=session_dir)

    @classmethod
    async def resolve_ephemeral_model(
        cls,
        executable: Path,
        *,
        model: str | None = None,
        timeout_seconds: float | None = None,
        context_scope_root: Path | None = None,
        session_dir: Path | None = None,
    ) -> str | None:
        return model.strip() if model and model.strip() else None

    @classmethod
    async def run_ephemeral_subagent(
        cls,
        executable: Path,
        *,
        prompt: str,
        cwd: Path,
        model: str | None = None,
        effort: ReasoningEffort | None = None,
        timeout_seconds: float | None = DEFAULT_EPHEMERAL_TIMEOUT_SECONDS,
        extra_directories: Sequence[Path] = (),
        skill_directories: Sequence[Path] = (),
        read_only: bool = False,
        max_cost_usd: float | None = None,
        auto_compact_tokens: int = AgentConfig.AUTO_COMPACT_TOKENS,
        context_scope_root: Path | None = None,
        profile_id: str | None = None,
        session_dir: Path | None = None,
    ) -> EphemeralSubagentResult:
        raise NotImplementedError(
            f"{cls.harness_name!r} does not expose a headless ephemeral subagent mode."
        )

    @classmethod
    async def run_ephemeral_subagent_with_failover(
        cls,
        executable: Path,
        *,
        prompt: str,
        cwd: Path,
        model: str | None = None,
        effort: ReasoningEffort | None = None,
        timeout_seconds: float | None = DEFAULT_EPHEMERAL_TIMEOUT_SECONDS,
        extra_directories: Sequence[Path] = (),
        skill_directories: Sequence[Path] = (),
        read_only: bool = False,
        max_cost_usd: float | None = None,
        auto_compact_tokens: int = AgentConfig.AUTO_COMPACT_TOKENS,
        context_scope_root: Path | None = None,
        session_dir: Path | None = None,
        on_partial_usage: Callable[[EphemeralSubagentResult], None] | None = None,
    ) -> EphemeralSubagentResult:
        return await _run_ephemeral_with_failover(
            cls,
            executable,
            prompt=prompt,
            cwd=cwd,
            model=model,
            effort=effort,
            timeout_seconds=timeout_seconds,
            extra_directories=extra_directories,
            skill_directories=skill_directories,
            read_only=read_only,
            max_cost_usd=max_cost_usd,
            auto_compact_tokens=auto_compact_tokens,
            context_scope_root=context_scope_root,
            session_dir=session_dir,
            on_partial_usage=on_partial_usage,
        )
