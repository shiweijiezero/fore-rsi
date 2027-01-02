# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Native Antigravity CLI (`agy`) runtime adapter for headless turns and visible TUI panes."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from collections.abc import Sequence
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING, Literal
from uuid import UUID

from forersi.agent_runtimes.account_profiles import (
    CredentialMode,
    apply_harness_profile_environment,
    describe_session_auth,
    harness_launch_environment_overrides,
    is_agy_adc_auth_enabled,
    resolve_host_home,
    resolve_profile_config_dir,
)
from forersi.agent_runtimes.authentication import resolve_env_home
from forersi.agent_runtimes.base_runtime import (
    LOOPBACK_MCP_TIMEOUT_SECONDS,
    AgentRuntime,
    DeliveryMode,
    MessageDeliveryMode,
    append_preempt_process_recovery_notice,
    resolve_ephemeral_subagent_auth,
)
from forersi.agent_runtimes.ephemeral import (
    DEFAULT_EPHEMERAL_TIMEOUT_SECONDS,
    EphemeralSubagentResult,
    terminate_ephemeral_tree,
    wait_for_leader_exit,
)
from forersi.agent_runtimes.installation import get_or_install_cli
from forersi.agent_runtimes.lifecycle.context_window import resolve_auto_compact_tokens

if TYPE_CHECKING:
    from forersi.agent_runtimes.lifecycle.windows_job import WindowsProcessJob
from forersi.agent_runtimes.antigravity.telemetry.record_file import (
    agy_member_conversations_dir,
    bind_agy_member_conversations,
    is_link_or_junction,
    iter_agy_profile_store_roots,
    prune_oversized_agy_step_outputs,
    purge_agy_unsettled_conversation,
    reconcile_agy_relocated_storage,
    remove_agy_workflow_storage,
    snapshot_agy_active_conversation,
    snapshot_agy_portable_storage,
)
from forersi.agent_runtimes.antigravity.telemetry.usage import (
    AgySubagentCursor,
    find_agy_transcript,
    record_agy_conversation_cost,
)
from forersi.agent_runtimes.antigravity.telemetry.webhook_events import (
    ACTIVE_TURN_STATES,
    SETTLED_COMPOSER_STATES,
    mount_agy_webhook_routes,
    sync_agy_status_from_disk,
)
from forersi.agent_runtimes.isolation import (
    agy_isolated_workflow_homes_root,
    agy_member_workspace_path,
    cwd_has_repo_local_skills,
    stage_isolated_agy_home,
)
from forersi.agent_runtimes.tools.tool_mcp import AgentTool, ToolMcpHost
from forersi.config import AgentConfig, ReasoningEffort
from forersi.sessions.location import CONTEXT_SCOPE_ROOT_ENV, is_isolated_session_cwd
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    append_unique_lines,
    write_private_text,
)
from forersi.utils.terminal import (
    send_terminal_agent_keys,
    submit_terminal_agent_prompt,
)

from .auth_gate import (
    can_open_agy_standby,
    default_agy_installed_path,
    ensure_agy_cli_authenticated,
    run_agy_interactive_sign_in,
)
from .customizations import (
    agy_base_environment,
    cleanup_agy_mcp_server_caches,
    ensure_agy_mcp_server_name,
    materialize_agy_member_workspace,
    refresh_agy_member_rules_and_skills,
    resolve_agy_model_args,
    sanitize_composer_prompt,
)
from .ephemeral import run_agy_ephemeral_subagent
from .headless import run_agy_headless_turn_loop, stop_agy_headless_turn
from .native_status import (
    stage_agy_script,
    status_line_environment,
)

__all__ = [
    "SETTLED_COMPOSER_STATES",
    "AntigravityAgentRuntime",
    "resolve_agy_model_args",
    "sanitize_composer_prompt",
]

OPERATOR_INPUT_QUIET_MS = 25_000


class AntigravityAgentRuntime(AgentRuntime):
    """Drive one native Antigravity CLI (`agy`) member via headless `stream-json` or TUI pane.

    Each member prepares an isolated `<member>.workspace/.agents/` customization tree (exposing its
    private MCP tool server, `always_on` role rule, and `PreInvocation`/`PreToolUse`/`Stop` hooks)
    plus a session-scoped `<member>.settings.json` status-line reporter. Unviewed background turns
    run PTY-lessly via `agy --print --output-format stream-json`, while focused or entry panes
    launch the interactive `agy` TUI via `agy_launch.py`.

    Startup and turn lifecycle:
        AgentRuntime.open_runtime():
            +-- non-entry dormant --> stage `.workspace/.agents` & mount zero-PTY dormant pane
            +-- entry / focused   --> `open_conversation()` --> launch `agy` TUI (`agy_launch.py`)
                                  --> `wait_for_terminal_ready` --> `wait_for_dispatch_ready`
        ensure_turn_ready() (unviewed dormant member):
            `open_headless_turn()` --> `run_agy_headless_turn_loop` (`agy --print --output-format stream-json`)
        send_message(mode) --> enqueue on `steers` (mid-turn) or `queue` (idle-only)
            --> `dispatch_prompts()` checks composer has no human draft --> `agent prompt`
        POST /turn (`PreInvocation`, `PreToolUse`, `Stop`) + POST /status (`native_status.py`)
            --> track workflow vs manual operator turns, deny unattended interactive prompts,
                enforce joint `max_subagents`, and settle turns cleanly
    """

    harness_name = "agy"
    supports_ephemeral_subagent = True
    supports_ephemeral_budget = True
    START_ACK_TIMEOUT_SECONDS = 60.0
    DISPATCH_READY_TIMEOUT_SECONDS = 150.0
    MCP_WARMUP_RETRY_INTERVAL_SECONDS = 20.0
    TUI_LIVENESS_POLL_INTERVAL_SECONDS = 20.0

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
        """Mount `/status` and `/turn` routes on `self.tool_mcp` and initialize turn state."""
        super().__init__(
            agent_config,
            workflow_directory,
            workgroup_name=workgroup_name,
            agent_name=agent_name,
            tool_mcp_host=tool_mcp_host,
            tools=tools,
            extra_directories=extra_directories,
            agent_working_directory=agent_working_directory,
            context_scope_root=context_scope_root,
        )
        mount_agy_webhook_routes(self)
        self.server_name = ""
        self.conversation_id: str | None = None
        self.transcript_published = False
        self.expected_launch_id: str | None = None
        self.member_workspace = agy_member_workspace_path(
            self.workflow_directory,
            self.get_agent_file_path("").name,
        )
        self.settings_file = self.get_agent_file_path(".settings.json")
        self.status_file = self.get_agent_file_path(".status.json")
        self.id_file = self.get_agent_file_path(".id")
        self.mcp_name_file = self.get_agent_file_path(".mcp-name")
        self.user_statusline_command: str | None = None

        self.changed = asyncio.Condition()
        self.dispatcher_task: asyncio.Task[None] | None = None
        self._snapshot_task: asyncio.Task[None] | None = None
        self.status_ready = False
        self.mcp_ready = not bool(self.tools)
        self.agent_state = "initializing"
        self.pending_input_count = 0
        self.tool_confirmation_pending = False
        self.status_active_subagents: int | None = None
        self.active_turn = False
        self.last_turn_activity_unix_ms = 0
        self.pre_invocation_seen = False
        self.idle_since: float | None = None
        self.error_since: float | None = None
        self.workflow_turn_active = False
        self.awaiting_turn_start = False
        self.awaiting_start_deadline: float | None = None
        self.subagents = AgySubagentCursor()
        self.completed_step_cancelled = False
        self.last_recorded_cost_usd: float | None = None
        self.cost_by_conversation: dict[str, float] | None = None
        self._status_cost_lock = threading.Lock()
        self._conv_sync_lock = threading.RLock()
        self.headless_executable: Path | None = None
        self.headless_runner_task: asyncio.Task[None] | None = None
        self.launched_directories: tuple[Path, ...] = ()
        self.launched_skill_directories: tuple[Path, ...] = self.skill_directories
        self.launched_auto_compact_tokens: int = self.agent_config.auto_compact_tokens
        self.has_mounted_skills = False
        self.headless_process: asyncio.subprocess.Process | None = None
        self.headless_job: WindowsProcessJob | None = None
        self.headless_in_flight_steps: set[str] = set()
        self._observed_headless_tool_keys: set[str] = set()
        self._seen_headless_checkpoint_keys: set[str] = set()
        self.headless_stop_error: str | None = None
        self.headless_steer_preempted = False
        self.headless_awaiting_background = False
        self._read_only_defined_subagents: set[str] = set()
        self.abort_in_progress = False
        self.tui_preempt_cancelled = False
        self.active_process_started_wall: float = 0.0
        self._last_inflight_conv_sync_mono: float = 0.0

    # -------------------------------------------------------------------------
    # Pre-session CLI installation, authentication, and workspace trust
    # -------------------------------------------------------------------------

    @classmethod
    async def ensure_installed(cls) -> Path:
        """Locate the `agy` launcher on `PATH` or in its user install directory, installing if absent."""
        windows = os.name == "nt"
        return await get_or_install_cli(
            "agy",
            default_agy_installed_path(),
            "https://antigravity.google/cli/install." + ("ps1" if windows else "sh"),
            shell="bash",
        )

    @classmethod
    async def can_open_standby(
        cls,
        *,
        model: str | None = None,
        session_dir: Path | None = None,
    ) -> bool:
        """Return non-interactively whether `agy` is installed and authenticated for standby."""
        return await can_open_agy_standby(model=model, session_dir=session_dir)

    @classmethod
    async def ensure_authenticated(
        cls,
        executable: Path,
        *,
        model: str | None = None,
        session_dir: Path | None = None,
    ) -> None:
        """Verify Antigravity credentials on the foreground terminal before starting a session."""
        await ensure_agy_cli_authenticated(executable, model=model, session_dir=session_dir)

    @classmethod
    async def interactive_sign_in(
        cls,
        executable: Path,
        *,
        environment: dict[str, str],
        model: str | None = None,
    ) -> bool:
        """Run interactive `agy login` scoped to `environment` and verify file-backed credentials."""
        _ = model
        return await run_agy_interactive_sign_in(executable, environment=environment)

    @classmethod
    def session_gemini_api_keys(cls, session_dir: Path | None = None) -> tuple[str, ...]:
        """Return healthy operator-authorized Gemini API keys for `session_dir` (`task_pool_workflow` bridge)."""
        snap = describe_session_auth("antigravity", session_dir)
        return tuple(entry.secret for entry in snap.healthy_keys) if snap.mode == "api_key" else ()

    # -------------------------------------------------------------------------
    # Core member lifecycle (workspace preparation, dispatch, teardown)
    # -------------------------------------------------------------------------

    @staticmethod
    def agy_environment(
        *,
        model: str | None = None,
        auto_compact_tokens: int = AgentConfig.AUTO_COMPACT_TOKENS,
    ) -> dict[str, str]:
        """Return clean `os.environ` with ForeRSI's model-clamped auto-compaction trigger default."""
        return agy_base_environment(model=model, auto_compact_tokens=auto_compact_tokens)

    def effective_auto_compact_tokens(self) -> int:
        """Return `AGY_CLI_AUTO_COMPACT_OVERRIDE` when set, else the model-clamped compact budget."""
        raw_override = os.environ.get("AGY_CLI_AUTO_COMPACT_OVERRIDE", "").strip()
        if raw_override.isdigit() and int(raw_override) > 0:
            return int(raw_override)
        return super().effective_auto_compact_tokens()

    def effective_working_directory(self) -> Path:
        """Isolate member `cwd` to `.workspace` whenever under `session-cwds/` or repo-local `.agents/skills/`."""
        if is_isolated_session_cwd(self.agent_working_directory) or cwd_has_repo_local_skills(
            self.agent_working_directory
        ):
            self.member_workspace.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
            return self.member_workspace.resolve()
        return self.agent_working_directory

    async def open_conversation(self) -> None:
        """Prepare member-scoped `.agents` customizations, reset turn state, and start dispatcher."""
        self.active_process_started_wall = time.time()
        if not self.server_name:
            self.server_name = self.ensure_mcp_server_name()
        self._ensure_active_conversation_resumable()
        if self.id_file.is_file():
            self.conversation_id = str(UUID(self.id_file.read_text(encoding="utf-8").strip()))
        self.transcript_published = False
        self.sync_owned_conversations()
        self.expected_launch_id = self.conversation_id
        self.status_file.unlink(missing_ok=True)
        self.prepare_member_customizations(system_prompt=self.effective_system_prompt())
        self.tool_mcp_host.reset_tools_listed(self.tool_mcp)
        self.subagents.reset_watermark(self.conversation_files())

        async with self.changed:
            self.status_ready = False
            self.mcp_ready = not bool(self.tools)
            self.agent_state = "initializing"
            self.pending_input_count = 0
            self.tool_confirmation_pending = False
            self.status_active_subagents = None
            self.active_turn = False
            self.pre_invocation_seen = False
            self.idle_since = None
            self.error_since = None
            self.workflow_turn_active = False
            self.awaiting_turn_start = False
            self.awaiting_start_deadline = None
            self.awaiting_background_tasks = False
            self.subagents.clear_pending_spawns()
            self.completed_step_cancelled = False
            self.failure = None
            self.changed.notify_all()

        if self.dispatcher_task is None or self.dispatcher_task.done():
            self.dispatcher_task = asyncio.create_task(self.dispatch_prompts())

    def on_session_credentials_updated(self) -> None:
        """Rewrite `<member>.settings.json` (`modelProvider`) when dormant credentials change."""
        if self.member_workspace.is_dir():
            self.prepare_member_customizations(system_prompt=self.effective_system_prompt())

    def build_launch_command(
        self,
        executable: Path,
        *,
        system_prompt: str | None = None,
    ) -> list[str]:
        """Build the replayable command launching native `agy` inside this member's terminal pane.

        Host personal skills/plugins under `~/.agents` and `~/.gemini/config/{skills,plugins}` are
        blocked by `stage_isolated_agy_home()` in `launch_environment()`. When `skill_directories`
        is empty, passes `--disable-slash-commands` (matching headless/ephemeral runs).
        """
        has_mounted_skills = self.prepare_member_customizations(system_prompt=system_prompt)
        self.acknowledge_profile_reload()
        launcher = stage_agy_script("agy_launch.py")
        accessible_dirs = self.accessible_directories()
        self.launched_directories = accessible_dirs
        self.launched_skill_directories = self.skill_directories
        self.launched_auto_compact_tokens = self.agent_config.auto_compact_tokens
        self.config_restart_pending = False
        add_dir_args: list[str] = []
        for directory in dict.fromkeys(
            (*accessible_dirs, self.agent_working_directory, self.member_workspace.resolve())
        ):
            add_dir_args.extend(["--add-dir", str(directory)])
        command = [
            sys.executable,
            "-I",
            "-S",
            "-B",
            str(launcher),
            str(self.id_file.resolve()),
            str(executable),
            "--dangerously-skip-permissions",
            *([] if has_mounted_skills else ["--disable-slash-commands"]),
            *add_dir_args,
            "--settings",
            str(self.settings_file.resolve()),
        ]
        command.extend(resolve_agy_model_args(self.agent_config.model, self.agent_config.effort))
        return command

    def launch_environment(self) -> dict[str, str | None]:
        """Return pane environment variables configuring isolated profiles, compaction, status, and hooks."""
        compact_tokens = resolve_auto_compact_tokens(
            self.agent_config.model,
            target=self.agent_config.auto_compact_tokens,
        )
        adc_enabled = (
            self.session_auth_mode() == CredentialMode.DEFAULT and is_agy_adc_auth_enabled()
        )
        profile_overrides = (
            {}
            if adc_enabled
            else harness_launch_environment_overrides(
                "antigravity",
                profile_id=self.resolve_member_oauth_profile_id(),
            )
        )
        host_home = resolve_host_home().resolve()
        source_home = resolve_env_home(profile_overrides) or host_home
        member_home_root = (
            agy_isolated_workflow_homes_root(self.workflow_directory, home=host_home)
            / self.get_agent_file_path("").name
        )
        isolated_home = stage_isolated_agy_home(source_home, member_home_root)
        isolated_home_overrides: dict[str, str | None] = {
            "FORERSI_HOST_HOME": str(host_home),
            "HOME": str(isolated_home),
        }
        if os.name == "nt":
            isolated_home_overrides["USERPROFILE"] = str(isolated_home)
        return {
            "HERDR_AGENT": self.harness_name,
            **profile_overrides,
            **isolated_home_overrides,
            **self.member_session_key_overrides(),
            CONTEXT_SCOPE_ROOT_ENV: str(self.context_scope_root),
            "AGY_ADC_AUTH": "true" if adc_enabled else None,
            "AGY_CLI_AUTO_COMPACT_OVERRIDE": os.environ.get(
                "AGY_CLI_AUTO_COMPACT_OVERRIDE", str(compact_tokens)
            ),
            "FORERSI_AGY_TURN_HOOK": str(stage_agy_script("turn_events.py")),
            "FORERSI_AGY_SETTINGS_FILE": str(self.settings_file.resolve()),
            **status_line_environment(
                self.status_file,
                id_file=self.id_file,
                mcp_address_file=self.mcp_address_file(),
                user_statusline=self.user_statusline_command,
            ),
        }

    async def wait_for_dispatch_ready(self, agent: dict[str, object]) -> None:
        """Wait for `agy` `idle` readiness and warm up its workspace MCP server via `/mcp`.

        Called by `BaseRuntime.start()` and `reconnect()` before `send_message()` accepts prompts.

        Readiness flow:
            poll `status_file` / `/status` until `agent_state == "idle"`
                --> `has_listed_tools`?
                    +-- Yes --> mark `mcp_ready`
                    +-- No  --> submit `/mcp` (`--require-idle`) --> wait `tools/list` --> `esc` --> `mcp_ready`
        """
        status_deadline = (
            None if self.is_entry_pane else time.monotonic() + self.DISPATCH_READY_TIMEOUT_SECONDS
        )
        while True:
            sync_agy_status_from_disk(self)
            async with self.changed:
                if self.failure is not None:
                    raise RuntimeError(self.failure)
                if self.status_ready:
                    break
                if status_deadline is not None:
                    remaining = status_deadline - time.monotonic()
                    if remaining <= 0:
                        raise RuntimeError(
                            "Antigravity TUI did not report idle readiness within "
                            f"{self.DISPATCH_READY_TIMEOUT_SECONDS:.0f} seconds."
                        )
                    wait_slice = min(0.25, remaining)
                else:
                    wait_slice = 0.25
                with suppress(TimeoutError):
                    await asyncio.wait_for(self.changed.wait(), timeout=wait_slice)
            if self.is_entry_pane and await self.get_agent() is None:
                raise RuntimeError("Antigravity entry pane exited before becoming ready.")

        if self.mcp_ready:
            return
        # Stage: `agy` lazily connects `.agents/mcp_config.json` servers only when `/mcp` or a
        # turn opens `mcp_manager`. Trigger `/mcp` -> `tools/list` -> `esc` at zero token cost so
        # Turn 1 always sees every ForeRSI role tool.
        target = str(agent["terminal_id"])
        mcp_deadline = time.monotonic() + self.DISPATCH_READY_TIMEOUT_SECONDS
        opened_overlay = False
        next_mcp_nudge = time.monotonic()
        if not self.tool_mcp_host.has_listed_tools(self.tool_mcp):
            try:
                await self.tool_mcp_host.wait_for_tools_listed(self.tool_mcp, timeout=1.0)
            except TimeoutError:
                await self.submit_idle_prompt(target, "/mcp", timeout=15.0)
                opened_overlay = True
                next_mcp_nudge = time.monotonic() + self.MCP_WARMUP_RETRY_INTERVAL_SECONDS
        try:
            while not self.tool_mcp_host.has_listed_tools(self.tool_mcp):
                sync_agy_status_from_disk(self)
                async with self.changed:
                    if self.failure is not None:
                        raise RuntimeError(self.failure)
                    if self.closed:
                        raise RuntimeError("Antigravity member closed before loading MCP tools.")
                now = time.monotonic()
                remaining = mcp_deadline - now
                if remaining <= 0:
                    raise RuntimeError(
                        "Antigravity did not load ForeRSI MCP tools within "
                        f"{self.DISPATCH_READY_TIMEOUT_SECONDS:.0f} seconds."
                    )
                if await self.get_agent() is None:
                    raise RuntimeError("Antigravity exited before loading ForeRSI MCP tools.")
                if now >= next_mcp_nudge and remaining > 5.0:
                    if opened_overlay:
                        await send_terminal_agent_keys(
                            self.terminal_session_name,
                            target=target,
                            keys=("esc",),
                        )
                        await asyncio.sleep(0.35)
                    with suppress(RuntimeError, TimeoutError):
                        await self.submit_idle_prompt(target, "/mcp", timeout=8.0)
                        opened_overlay = True
                    next_mcp_nudge = time.monotonic() + self.MCP_WARMUP_RETRY_INTERVAL_SECONDS
                with suppress(TimeoutError):
                    await self.tool_mcp_host.wait_for_tools_listed(
                        self.tool_mcp, timeout=min(0.25, max(0.05, mcp_deadline - time.monotonic()))
                    )
            await asyncio.sleep(0.2)
        finally:
            if opened_overlay:
                await send_terminal_agent_keys(
                    self.terminal_session_name,
                    target=target,
                    keys=("esc",),
                )
                await asyncio.sleep(0.25)
        async with self.changed:
            self.mcp_ready = True
            self.changed.notify_all()

    async def submit_idle_prompt(
        self,
        target: str,
        prompt_text: str,
        *,
        timeout: float = 10.0,
    ) -> None:
        """Submit `prompt_text` with `--require-idle` once PTY quiescence catches up with `native_status`.

        Called by `wait_for_dispatch_ready` (`/mcp`). `native_status.py` posts
        `agent_state == "idle"` immediately from `agy`'s statusline render, whereas
        `forersi-terminal` clears `agent_busy` after PTY output quiescence (~0.5-1.5s). Polls
        only while `native_status` confirms the member remains idle, failing immediately if a turn
        starts, confirmation is pending, or the terminal reports a non-busy error.
        """
        deadline = time.monotonic() + timeout
        while True:
            sync_agy_status_from_disk(self)
            async with self.changed:
                if self.failure is not None:
                    raise RuntimeError(self.failure)
                if (
                    self.closed
                    or self.active_turn
                    or self.workflow_turn_active
                    or self.awaiting_turn_start
                    or self.awaiting_background_tasks
                    or self.pending_input_count > 0
                    or self.tool_confirmation_pending
                    or self.agent_state not in SETTLED_COMPOSER_STATES
                ):
                    raise RuntimeError(
                        f"Cannot submit {prompt_text!r}: Antigravity member is not idle "
                        f"(state={self.agent_state!r})."
                    )
            try:
                await submit_terminal_agent_prompt(
                    self.terminal_session_name,
                    target=target,
                    text=prompt_text,
                    require_idle=True,
                )
                return
            except subprocess.CalledProcessError as error:
                combined = f"{error.stdout or ''}\n{error.stderr or ''}".strip()
                transient_quiescence = "agent_busy" in combined or "agent_not_ready" in combined
                if transient_quiescence and time.monotonic() < deadline:
                    await asyncio.sleep(0.2)
                    continue
                raise RuntimeError(
                    f"Failed to submit {prompt_text!r} to Antigravity pane {target}: "
                    f"{combined or error}"
                ) from error

    def prepare_dormant_identity(self, *, system_prompt: str | None) -> None:
        """Materialize `.agents/` rules/hooks and read any saved `.id` UUID before dormant mount."""
        if not self.server_name:
            self.server_name = self.ensure_mcp_server_name()
        self._ensure_active_conversation_resumable()
        if self.id_file.is_file():
            with suppress(OSError, ValueError):
                self.conversation_id = str(UUID(self.id_file.read_text(encoding="utf-8").strip()))
        self.sync_owned_conversations()
        self.prepare_member_customizations(
            system_prompt=system_prompt if system_prompt is not None else self.system_prompt_text
        )

    def _ensure_active_conversation_resumable(self) -> None:
        """Archive `.id` cleanly if its native `.db`/`.pb` store is absent under the active profile."""
        if not self.id_file.is_file():
            return
        try:
            saved_id = str(UUID(self.id_file.read_text(encoding="utf-8").strip()))
        except (OSError, ValueError):
            return
        adc_enabled = (
            self.session_auth_mode() == CredentialMode.DEFAULT and is_agy_adc_auth_enabled()
        )
        host_gem = resolve_host_home() / ".gemini"
        host_cli_store = host_gem / "antigravity-cli" / "conversations"
        extra_conv_stores = tuple(
            store_root / "conversations" for store_root in iter_agy_profile_store_roots()
        )
        if adc_enabled:
            target_store = host_cli_store
            peer_stores: tuple[Path, ...] = (
                host_gem / "antigravity" / "conversations",
                *extra_conv_stores,
            )
        else:
            target_store = (
                resolve_profile_config_dir(
                    "antigravity",
                    self.resolve_member_oauth_profile_id(),
                )
                / "conversations"
            )
            peer_stores = (host_cli_store, *extra_conv_stores)

        def _conv_store_mtime_ns(store_dir: Path) -> int:
            latest = 0
            for suffix in (".db", ".db-wal", ".pb"):
                candidate = store_dir / f"{saved_id}{suffix}"
                with suppress(OSError):
                    if candidate.is_file():
                        latest = max(latest, candidate.stat().st_mtime_ns)
            return latest

        resolved_target: Path | None = None
        with suppress(OSError):
            resolved_target = target_store.resolve()
        target_mtime_ns = _conv_store_mtime_ns(target_store)
        newest_peer: tuple[int, Path] | None = None
        for sibling_store in peer_stores:
            with suppress(OSError):
                if resolved_target is not None and sibling_store.resolve() == resolved_target:
                    continue
            if not sibling_store.is_dir():
                continue
            peer_mtime_ns = _conv_store_mtime_ns(sibling_store)
            if peer_mtime_ns > target_mtime_ns and (
                newest_peer is None or peer_mtime_ns > newest_peer[0]
            ):
                newest_peer = (peer_mtime_ns, sibling_store)
        if newest_peer is not None:
            _, best_source = newest_peer
            target_store.mkdir(mode=0o700, parents=True, exist_ok=True)
            for suffix in (".db", ".db-wal", ".db-shm", ".pb"):
                src_file = best_source / f"{saved_id}{suffix}"
                dst_file = target_store / f"{saved_id}{suffix}"
                if src_file.is_file():
                    shutil.copy2(src_file, dst_file)
                elif suffix in (".db-wal", ".db-shm"):
                    dst_file.unlink(missing_ok=True)
            return
        if target_mtime_ns > 0:
            return
        owned_conv_dir = agy_member_conversations_dir(self.id_file) / saved_id
        legacy_conv_dir = host_gem / "antigravity" / "conversations"
        had_materialized_transcript = (
            owned_conv_dir / ".system_generated" / "logs" / "transcript.jsonl"
        ).is_file() or any(
            (legacy_conv_dir / f"{saved_id}{suffix}").is_file() for suffix in (".db", ".pb")
        )
        if not owned_conv_dir.is_dir() and not had_materialized_transcript:
            return
        if self.has_substantive_conversation_work():
            if self.archive_active_id_file(saved_id) and had_materialized_transcript:
                self.pending_missing_session_briefing_reason = "missing_local_session_store"
        else:
            self._clear_active_id_state(self.conversation_files())
            purge_agy_unsettled_conversation(self.id_file, saved_id)

    async def open_headless_turn(self) -> bool:
        """Prepare PTY-less `agy --print --output-format stream-json` execution for background turns."""
        if self.has_live_headless_process():
            return True
        self.headless_executable = await self.ensure_installed()
        self.prepare_dormant_identity(system_prompt=self.effective_system_prompt())
        self.subagents.reset_watermark(self.conversation_files())
        self.failure = None
        return True

    async def release_headless_for_pane_attach(self) -> None:
        """Stop any active headless `agy` turn runner before attaching an interactive TUI pane."""
        await stop_agy_headless_turn(self)

    def record_history_id(self, conversation_id: str) -> None:
        """Append `conversation_id` into `.history-ids` once so usage stays monotonic."""
        append_unique_lines(self.get_agent_file_path(".history-ids"), (conversation_id,))

    async def archive_active_conversation(self) -> bool:
        """Archive the active `.id` into `.history-ids` so the next turn opens a clean session."""
        return self.archive_active_id_file(self.native_session_id())

    def _clear_active_id_state(self, watermark_files: Sequence[Path]) -> None:
        self.id_file.unlink(missing_ok=True)
        self.status_file.unlink(missing_ok=True)
        self.conversation_id = None
        self.transcript_published = False
        self.expected_launch_id = None
        self._seen_headless_checkpoint_keys.clear()
        self._read_only_defined_subagents.clear()
        self.subagents.reset_watermark(watermark_files)

    def archive_active_id_file(self, current_id: str | None = None) -> bool:
        """Sync owned conversations, append `current_id` to `.history-ids`, and unlink `.id`."""
        with self._conv_sync_lock:
            resolved_id = current_id if current_id is not None else self.native_session_id()
            self.sync_owned_conversations(resolved_id)
            with suppress(OSError):
                self.snapshot_active_conversation()
            if resolved_id is not None:
                self.record_history_id(resolved_id)
            self._clear_active_id_state(self.conversation_files())
            if resolved_id is not None:
                archived_dir = agy_member_conversations_dir(self.id_file) / resolved_id
                if archived_dir.is_dir() and not is_link_or_junction(archived_dir):
                    prune_oversized_agy_step_outputs(archived_dir, skip_recent_seconds=0.0)
            return resolved_id is not None

    async def purge_unsettled_conversation_files(self) -> bool:
        """Delete a zero-progress Turn-1 `.id` and its stub `conversations/<member>/<uuid>` tree."""
        with self._conv_sync_lock:
            resolved_id = self.native_session_id()
            had_binding = self.id_file.is_file() or resolved_id is not None
            self.id_file.unlink(missing_ok=True)
            self.status_file.unlink(missing_ok=True)
            self._clear_active_id_state(self.conversation_files())
        purged_dir = await asyncio.to_thread(
            self._purge_unsettled_conversation_locked,
            resolved_id,
        )
        return had_binding or purged_dir

    def _purge_unsettled_conversation_locked(self, resolved_id: str | None) -> bool:
        with self._conv_sync_lock:
            return purge_agy_unsettled_conversation(self.id_file, resolved_id)

    async def _preempt_active_turn(
        self,
        message: str,
        *,
        sender: str = "workflow",
    ) -> None:
        """Preempt active `agy` foreground tools/subagents (headless or TUI) and inject `message`."""
        async with self.preempt_lock:
            preempt_proc: asyncio.subprocess.Process | None = None
            preempt_job: WindowsProcessJob | None = None
            async with self.message_lock, self.changed:
                if (
                    self.closed
                    or self.abort_in_progress
                    or self.dormant
                    or self.step_completed
                    or self.failure is not None
                ):
                    raise RuntimeError("Antigravity member has no active workflow turn to preempt.")
                if self.headless_active:
                    if not self.workflow_turn_active and not self.awaiting_turn_start:
                        raise RuntimeError(
                            "Antigravity member has no active headless workflow turn to preempt."
                        )
                    has_live_proc = (
                        self.active_turn
                        and self.headless_process is not None
                        and self.headless_process.returncode is None
                    )
                    delivered_message = (
                        append_preempt_process_recovery_notice(message)
                        if has_live_proc
                        else message
                    )
                    self.enqueue_prompt(delivered_message, "steer", sender, preempt=True)
                    if has_live_proc:
                        self.headless_awaiting_background = False
                        self.headless_steer_preempted = True
                        preempt_proc = self.headless_process
                        preempt_job = self.headless_job
                    elif self.active_turn or self.awaiting_turn_start:
                        # Close pre-spawn race while headless command setup or spawn is running.
                        self.headless_awaiting_background = False
                        self.headless_steer_preempted = True
                    elif self.headless_runner_task is None or self.headless_runner_task.done():
                        self.awaiting_turn_start = True
                        self.awaiting_start_deadline = (
                            time.monotonic() + self.START_ACK_TIMEOUT_SECONDS
                        )
                        self.headless_runner_task = asyncio.create_task(
                            run_agy_headless_turn_loop(self)
                        )
                else:
                    if (
                        self.terminal_id is None
                        or not self.status_ready
                        or not self.mcp_ready
                        or not self.workflow_turn_active
                    ):
                        raise RuntimeError(
                            "Antigravity member has no active TUI workflow turn to preempt."
                        )
                    self.enqueue_prompt(message, "steer", sender, preempt=True)
                self.changed.notify_all()
            if preempt_proc is not None and preempt_proc.returncode is None:
                await terminate_ephemeral_tree(preempt_proc, preempt_job)

    def stall_timeout_category(self) -> Literal["background", "tool", "idle"]:
        """Classify active Antigravity wait state for centralized headless stall monitoring."""
        if self.headless_awaiting_background or self.awaiting_background_tasks:
            return "background"
        if self.headless_in_flight_steps:
            return "tool"
        return "idle"

    async def abort_and_archive_turn(self, *, reason: str | None = None) -> bool:
        """Kill any hung `agy` process tree out-of-band on turn timeout/abort, archive `.id`, and reset pane/permits atomically."""
        async with self.lifecycle, self.preempt_lock:
            had_in_flight_turn = (
                self.turn_in_progress
                or self.active_turn
                or self.workflow_turn_active
                or self.awaiting_turn_start
                or self.has_pending_prompt
            )
            current_id = self.native_session_id()
            finalized = False
            async with self.changed:
                self.abort_in_progress = True
            try:
                if (
                    self.headless_active
                    or self.headless_process is not None
                    or (
                        self.headless_runner_task is not None
                        and not self.headless_runner_task.done()
                    )
                ):
                    await stop_agy_headless_turn(self)
                elif not self.dormant:
                    with suppress(OSError, subprocess.CalledProcessError, RuntimeError):
                        await self.stop_agent_runtime(fast=True)
                async with self.message_lock:
                    archived = self.archive_active_id_file(current_id)
                    await self.finalize_aborted_pane_and_permits()
                    finalized = True
                    return archived
            finally:
                if not finalized:
                    async with self.message_lock:
                        await self.finalize_aborted_pane_and_permits()
                clean_reason = reason.strip() if isinstance(reason, str) and reason.strip() else ""
                failure_msg = (
                    f"Antigravity workflow turn terminated ({clean_reason})."
                    if clean_reason
                    else "Antigravity workflow turn terminated by wall-clock turn timeout abort."
                )
                async with self.changed:
                    self.abort_in_progress = False
                    self.failure = failure_msg if had_in_flight_turn else None
                    self.active_turn = False
                    self.workflow_turn_active = False
                    self.awaiting_turn_start = False
                    self.awaiting_start_deadline = None
                    self.awaiting_background_tasks = False
                    self.tui_preempt_cancelled = False
                    self.changed.notify_all()

    async def wait_for_operator_turn(self) -> None:
        """Wait for any running manual operator turn to settle before arming workflow step tools."""
        await super().wait_for_operator_turn()
        if self.dormant or self.headless_active:
            return
        async with self.changed:
            while (
                not self.closed
                and not self.workflow_turn_active
                and (
                    self.active_turn
                    or self.awaiting_background_tasks
                    or self.agent_state in ACTIVE_TURN_STATES
                    or self.pending_input_count > 0
                )
            ):
                await self.changed.wait()

    def is_operator_turn_busy(self) -> bool:
        """Return whether Antigravity is currently executing a workflow or interactive operator turn."""
        if not self.dormant and not self.headless_active:
            sync_agy_status_from_disk(self)
        return (
            super().is_operator_turn_busy()
            or self.active_turn
            or self.awaiting_background_tasks
            or self.agent_state in ACTIVE_TURN_STATES
            or self.pending_input_count > 0
        )

    async def _deliver_message(
        self,
        message: str,
        delivery: DeliveryMode,
        *,
        sender: str = "workflow",
        claim_token: str | None = None,
    ) -> None:
        """Enqueue `message` for idle queue / advisory steer, or preempt the active turn."""
        if delivery is DeliveryMode.STEER_PREEMPT:
            await self._preempt_active_turn(message, sender=sender)
            return
        mode: MessageDeliveryMode = "queue" if delivery is DeliveryMode.QUEUE else "steer"
        if mode == "queue":
            await self.ensure_turn_ready()
            self.last_prompt_accepted = False
        async with self.message_lock, self.changed:
            if self.closed or self.abort_in_progress:
                raise RuntimeError("Antigravity member is closed or aborting.")
            if mode == "queue" and self.dormant:
                raise RuntimeError("Antigravity member became dormant before dispatch.")
            if mode == "steer" and (
                self.dormant or self.step_completed or self.failure is not None
            ):
                raise RuntimeError("Antigravity member has no active workflow turn to steer.")
            if self.headless_active:
                if (
                    mode == "steer"
                    and not self.workflow_turn_active
                    and not self.awaiting_turn_start
                ):
                    raise RuntimeError("Antigravity member has no active workflow turn to steer.")
                if mode == "queue":
                    self.failure = None
                self.enqueue_prompt(message, mode, sender, claim_token=claim_token)
                if self.headless_runner_task is None or self.headless_runner_task.done():
                    self.awaiting_turn_start = True
                    self.awaiting_start_deadline = time.monotonic() + self.START_ACK_TIMEOUT_SECONDS
                    self.headless_runner_task = asyncio.create_task(
                        run_agy_headless_turn_loop(self)
                    )
                elif mode == "queue" and not self.active_turn:
                    self.awaiting_turn_start = True
                    self.awaiting_start_deadline = time.monotonic() + self.START_ACK_TIMEOUT_SECONDS
                self.changed.notify_all()
            else:
                if (
                    self.closed
                    or self.terminal_id is None
                    or not self.status_ready
                    or not self.mcp_ready
                ):
                    raise RuntimeError("Antigravity workflow dispatch requires a live TUI member.")
                if mode == "steer" and not self.workflow_turn_active:
                    raise RuntimeError("Antigravity member has no active workflow turn to steer.")
                if mode == "queue":
                    self.failure = None
                self.enqueue_prompt(message, mode, sender, claim_token=claim_token)
                self.changed.notify_all()

    def pop_headless_stop_error(self) -> str | None:
        """Return and clear any headless `Stop` hook error recorded for the active turn."""
        error, self.headless_stop_error = self.headless_stop_error, None
        return error

    async def wait_for_settle(self) -> None:
        """Wait until all queued/steered workflow prompts have started and settled cleanly.

        Settle state machine:
            `failure` or `closed`                      --> raise `RuntimeError`
            `headless_active` & queues/turns empty     --> return
            `awaiting_background_tasks` & `step_completed` --> clear wait & `workflow_turn_active`
            TUI process exited (`get_agent() is None`) --> clear active flags & raise `RuntimeError`
            queues empty & `!workflow_turn_active` & `!active_turn` & `idle` --> return
        """
        last_tui_liveness_check = time.monotonic()
        try:
            while True:
                if not self.headless_active:
                    sync_agy_status_from_disk(self)
                    now_mono = time.monotonic()
                    if (
                        now_mono - last_tui_liveness_check
                    ) >= self.TUI_LIVENESS_POLL_INTERVAL_SECONDS:
                        last_tui_liveness_check = now_mono
                        if not self.abort_in_progress and await self.get_agent() is None:
                            async with self.changed:
                                self.active_turn = False
                                self.workflow_turn_active = False
                                self.awaiting_turn_start = False
                                self.awaiting_start_deadline = None
                                self.awaiting_background_tasks = False
                                self.changed.notify_all()
                            raise RuntimeError(
                                "Antigravity TUI process exited before settling the workflow turn."
                            )
                async with self.changed:
                    if self.abort_in_progress:
                        await self.changed.wait()
                        continue
                    if self.failure is not None:
                        if self.pending_delivery == "queue":
                            self.pending_delivery = None
                        failure, self.failure = self.failure, None
                        raise RuntimeError(failure)
                    if self.closed or (not self.headless_active and self.terminal_id is None):
                        raise RuntimeError("Antigravity member closed before settling its turn.")
                    if self.headless_active:
                        if (
                            not self.has_ready_steers
                            and not self.has_pending_prompt
                            and not self.awaiting_turn_start
                            and not self.workflow_turn_active
                            and not self.active_turn
                        ):
                            break
                        if self.awaiting_turn_start and self.awaiting_start_deadline is not None:
                            remaining = self.awaiting_start_deadline - time.monotonic()
                            if remaining <= 0:
                                self.awaiting_turn_start = False
                                self.awaiting_start_deadline = None
                                self.workflow_turn_active = False
                                self.changed.notify_all()
                                raise RuntimeError(
                                    "Antigravity did not start the headless workflow turn within "
                                    f"{self.START_ACK_TIMEOUT_SECONDS:.0f}s."
                                )
                            with suppress(TimeoutError):
                                await asyncio.wait_for(self.changed.wait(), timeout=remaining)
                        else:
                            await self.changed.wait()
                        continue
                    if (
                        self.awaiting_background_tasks
                        and not self.active_turn
                        and not self.has_ready_steers
                        and self.pending_input_count == 0
                        and (self.step_completed or self.completed_step_cancelled)
                    ):
                        self.awaiting_background_tasks = False
                        self.workflow_turn_active = False
                        self.completed_step_cancelled = False
                        self.changed.notify_all()
                    if (
                        not self.has_ready_steers
                        and not self.has_pending_prompt
                        and not self.awaiting_turn_start
                        and not self.workflow_turn_active
                        and not self.active_turn
                        and not self.tui_preempt_cancelled
                        and self.agent_state in SETTLED_COMPOSER_STATES
                        and self.pending_input_count == 0
                    ):
                        break
                    if self.awaiting_turn_start and self.awaiting_start_deadline is not None:
                        remaining = self.awaiting_start_deadline - time.monotonic()
                        if remaining <= 0:
                            self.pending_delivery = None
                            self.awaiting_turn_start = False
                            self.awaiting_start_deadline = None
                            self.workflow_turn_active = False
                            self.status_ready = False
                            self.mcp_ready = False
                            self.changed.notify_all()
                            raise RuntimeError(
                                "Antigravity did not start the workflow turn within "
                                f"{self.START_ACK_TIMEOUT_SECONDS:.0f}s."
                            )
                        timeout = min(0.5, remaining)
                    elif self.idle_since is not None or self.error_since is not None:
                        timeout = 0.25
                    else:
                        timeout = 1.0
                    with suppress(TimeoutError):
                        await asyncio.wait_for(self.changed.wait(), timeout=timeout)
        finally:
            self._schedule_background_conversation_snapshot()

    def _schedule_background_conversation_snapshot(self) -> None:
        """Mirror the active conversation in the background without blocking next-step dispatch."""
        if self.closed or (self._snapshot_task is not None and not self._snapshot_task.done()):
            return

        async def _run() -> None:
            with suppress(OSError, RuntimeError):
                await asyncio.to_thread(self.snapshot_active_conversation)

        self._snapshot_task = asyncio.create_task(_run())

    async def interrupt_completed_turn(self, *, force: bool = False) -> None:
        """Settle a completed `agy` turn once idle (or force-abort post-exit runaway foreground work)."""
        if self.headless_active:
            process: asyncio.subprocess.Process | None = None
            job: WindowsProcessJob | None = None
            async with self.changed:
                if (
                    self.workflow_turn_active
                    and not self.awaiting_turn_start
                    and not self.has_pending_prompt
                    and (
                        force
                        or (
                            not self.headless_in_flight_steps
                            and self.native_active_subagents() == 0
                        )
                    )
                ):
                    live_proc = self.headless_process
                    if self.active_turn and live_proc is not None and live_proc.returncode is None:
                        self.completed_step_cancelled = True
                        process = live_proc
                        job = self.headless_job
                    elif (
                        not self.active_turn
                        or self.headless_runner_task is None
                        or self.headless_runner_task.done()
                    ):
                        self.active_turn = False
                        self.workflow_turn_active = False
                        self.completed_step_cancelled = False
                    self.changed.notify_all()
            if process is not None and process.returncode is None:
                if process.stdin is not None and not process.stdin.is_closing():
                    with suppress(OSError, RuntimeError):
                        process.stdin.close()
                with suppress(TimeoutError):
                    await asyncio.wait_for(
                        wait_for_leader_exit(process),
                        timeout=0.5 if force else 1.5,
                    )
                if process.returncode is None:
                    await terminate_ephemeral_tree(process, job)
            return

        sync_agy_status_from_disk(self)
        async with self.changed:
            if (
                self.terminal_id is None
                or not self.workflow_turn_active
                or self.awaiting_turn_start
                or self.has_pending_prompt
                or (
                    not force
                    and (
                        self.active_turn
                        or self.pending_input_count > 0
                        or self.agent_state in ACTIVE_TURN_STATES
                    )
                )
            ):
                return
            if not force and self.agent_state in SETTLED_COMPOSER_STATES:
                self.awaiting_background_tasks = False
                self.workflow_turn_active = False
                self.completed_step_cancelled = False
                self.changed.notify_all()
                return
            self.completed_step_cancelled = True
            target = self.terminal_id
        await send_terminal_agent_keys(
            self.terminal_session_name,
            target=target,
            keys=("esc",),
        )

    STOP_EXIT_KEYS = ("esc", "ctrl+d", "ctrl+d")

    async def stop_agent_runtime(self, *, fast: bool = False) -> None:
        """Cancel dispatch before taking its lock to clean up the runner and live pane."""
        dispatcher, self.dispatcher_task = self.dispatcher_task, None
        if dispatcher is not None:
            dispatcher.cancel()
            await asyncio.gather(dispatcher, return_exceptions=True)
        snap_task, self._snapshot_task = self._snapshot_task, None
        if snap_task is not None and not snap_task.done():
            await asyncio.gather(snap_task, return_exceptions=True)
        await stop_agy_headless_turn(self)

        async with self.changed:
            self.status_ready = False
            self.mcp_ready = False
            self.status_active_subagents = None
            self.queue.clear()
            self.pending_delivery = None
            self.awaiting_turn_start = False
            self.awaiting_start_deadline = None
            self.awaiting_background_tasks = False
            self.subagents.clear_pending_spawns()
            self.active_turn = False
            self.workflow_turn_active = False
            self.failure = None
            self.changed.notify_all()

        try:
            await super().stop_agent_runtime(fast=fast)
        finally:
            self.sync_owned_conversations()
            if self.closed and self.server_name:
                cleanup_agy_mcp_server_caches((self.server_name,))

    @classmethod
    def has_saved_member(
        cls,
        workflow_directory: Path,
        workgroup_name: str,
        agent_name: str,
    ) -> bool:
        """Return whether this Antigravity member owns an active, stashed, or historical conversation."""
        id_path = cls.member_file_path(workflow_directory, workgroup_name, agent_name, ".id")
        conv_dir = agy_member_conversations_dir(id_path)
        base = id_path.with_suffix("")
        parent = base.parent
        with suppress(OSError):
            return (
                id_path.is_file()
                or cls.member_file_path(
                    workflow_directory, workgroup_name, agent_name, ".history-ids"
                ).is_file()
                or (conv_dir.is_dir() and any(conv_dir.iterdir()))
                or (parent.is_dir() and any(parent.glob(f"{base.name}.scope-*.id")))
            )
        return False

    def has_saved_conversation(self) -> bool:
        """Return whether this Antigravity member currently has an active `.id` to `--resume`."""
        return self.id_file.is_file() or self.conversation_id is not None

    async def is_healthy(self) -> bool:
        """Return whether the native `agy` terminal pane, headless runner, or dormant state is healthy."""
        if self.dormant:
            return await super().is_healthy()
        self.sync_profile_reload_if_needed()
        if (
            (self.config_restart_pending or self.profile_reload_pending)
            and not self.turn_active
            and not self.active_turn
            and not self.workflow_turn_active
            and not self.queue
        ):
            return False
        if self.headless_active:
            return await super().is_healthy()
        return self.status_ready and self.mcp_ready and await super().is_healthy()

    def native_session_id(self) -> str | None:
        """Return this member's Antigravity `conversation_id` UUID (live or persisted in `.id`)."""
        if self.conversation_id is None and self.id_file.is_file():
            with suppress(OSError, ValueError):
                self.conversation_id = str(UUID(self.id_file.read_text(encoding="utf-8").strip()))
        return self.conversation_id

    def has_live_headless_process(self) -> bool:
        """Return True while the sticky warm `agy --no-server --input-format stream-json` daemon is alive."""
        return bool(
            self.headless_active
            and self.headless_process is not None
            and self.headless_process.returncode is None
        )

    def native_active_subagents(self) -> int:
        """Return the number of active native `agy` subagents via TUI `statusLine` or transcript fallback."""
        if self.closed or self.dormant:
            return 0
        if not self.headless_active and self.status_active_subagents is not None:
            return self.status_active_subagents + self.subagents.pending_spawn_count()
        return self.subagents.active_count_with_pending(
            self.conversation_files(),
            id_file=self.id_file,
        )

    def sync_owned_conversations(
        self,
        *extra_ids: str | None,
        in_flight: bool = False,
    ) -> None:
        """Bind native `brain/<uuid>` trees into `<session>/runtime/harnesses/agy/conversations/`."""
        with self._conv_sync_lock:
            bind_agy_member_conversations(
                self.id_file,
                self.conversation_id,
                *extra_ids,
                in_flight=in_flight,
            )

    def snapshot_active_conversation(self) -> None:
        """Mirror only this member's active Antigravity conversation and its subagents."""
        with self._conv_sync_lock:
            snapshot_agy_active_conversation(self.id_file, self.conversation_id)

    def register_conversation_id(self, raw_id: object) -> tuple[str, bool, bool] | None:
        """Pure in-memory UUID bind; return `(normalized_id, changed, in_flight)` if disk sync is needed."""
        if self.closed or not isinstance(raw_id, str) or not raw_id.strip():
            return None
        try:
            normalized = str(UUID(raw_id.strip()))
        except ValueError:
            return None
        changed = normalized != self.conversation_id
        if changed:
            self.conversation_id = normalized
            self.transcript_published = False
            self._last_inflight_conv_sync_mono = 0.0
        if not changed and self.transcript_published:
            return None
        in_flight = self.workflow_turn_active or self.active_turn
        now_mono = time.monotonic()
        if not changed and in_flight and (now_mono - self._last_inflight_conv_sync_mono) < 5.0:
            return None
        self._last_inflight_conv_sync_mono = now_mono
        return (normalized, changed, in_flight)

    def finish_conversation_sync(
        self,
        normalized_id: str,
        *,
        write_id_file: bool,
        in_flight: bool,
    ) -> bool:
        """Persist `.id`, sync owned brain trees off-loop, and return whether transcript is owned."""
        with self._conv_sync_lock:
            if self.closed or self.conversation_id != normalized_id:
                return False
            if write_id_file:
                write_private_text(self.id_file, normalized_id + "\n")
            self.sync_owned_conversations(in_flight=in_flight)
            if self.closed or self.conversation_id != normalized_id:
                return False
            resolved_wf = self.workflow_directory.resolve()
            owned_dir = agy_member_conversations_dir(self.id_file) / normalized_id
            return (owned_dir / ".system_generated" / "logs" / "transcript.jsonl").is_file() or any(
                transcript_path.resolve().is_relative_to(resolved_wf)
                for transcript_path in self.conversation_files()
            )

    def apply_conversation_sync_result(
        self,
        normalized_id: str,
        *,
        id_changed: bool,
        has_owned_transcript: bool,
    ) -> None:
        """Commit `transcript_published` and notify UI callbacks back on the event loop."""
        if self.closed or self.conversation_id != normalized_id:
            return
        if has_owned_transcript:
            self.transcript_published = True
        if (id_changed or has_owned_transcript) and self.on_model_selection_changed is not None:
            self.on_model_selection_changed()

    def bind_conversation_id(self, raw_id: object) -> bool:
        """Normalize, persist, and immediately link a newly reported `conversation_id` UUID."""
        sync_plan = self.register_conversation_id(raw_id)
        if sync_plan is None:
            return False
        normalized, changed, in_flight = sync_plan
        has_owned_transcript = self.finish_conversation_sync(
            normalized,
            write_id_file=changed,
            in_flight=in_flight,
        )
        self.apply_conversation_sync_result(
            normalized,
            id_changed=changed,
            has_owned_transcript=has_owned_transcript,
        )
        return changed

    def conversation_files(self) -> tuple[Path, ...]:
        """Return workflow-owned (or first-turn native) `transcript.jsonl` for `conversation_id`."""
        conversation_id = self.native_session_id()
        if conversation_id is None:
            return ()
        transcript_path = find_agy_transcript(
            conversation_id,
            agy_dir=self.id_file.parent,
            member_stem=self.id_file.stem,
        )
        return (transcript_path,) if transcript_path is not None else ()

    @classmethod
    async def remove_workflow_storage(cls, workflow_directory: Path) -> None:
        """Delete `.db`/`.pb` conversation stores, `brain/<uuid>` trees, summaries, and `frsi_*` MCP caches."""
        remove_agy_workflow_storage(workflow_directory, cls.harness_dir(workflow_directory))

    @classmethod
    def snapshot_portable_storage(cls, workflow_directory: Path) -> None:
        """Mirror unlinked `~/.gemini/*/brain/<uuid>` root and subagent logs into `<session>/runtime/harnesses/agy/`."""
        snapshot_agy_portable_storage(cls.harness_dir(workflow_directory))

    @classmethod
    def reconcile_relocated_storage(cls, workflow_directory: Path) -> None:
        """Link relocated `conversations/<member>/<uuid>` trees and archive missing or foreign IDs."""
        reconcile_agy_relocated_storage(workflow_directory, cls.harness_dir(workflow_directory))

    # -------------------------------------------------------------------------
    # Private prompt dispatcher, `/status` & `/turn` routes, and config helpers
    # -------------------------------------------------------------------------

    async def dispatch_prompts(self) -> None:
        """Deliver queued and mid-turn steering prompts to native `agy` via `forersi-terminal`.

        Dispatch loop:
            wait for `status_ready` & `mcp_ready` & (`steers` or idle `queue`)
                +-- active steer --> `agent prompt <target> <steer>` mid-turn
                +-- operator draft in composer --> sleep 0.4s & re-check without clobbering
                +-- idle `queue` --> arm `workflow_turn_active` & `awaiting_turn_start` --> `agent prompt`
        """

        def queue_ready() -> bool:
            return (
                bool(self.queue)
                and not self.workflow_turn_active
                and not self.active_turn
                and self.agent_state in SETTLED_COMPOSER_STATES
                and self.pending_input_count == 0
            )

        def claim(mode: MessageDeliveryMode) -> str:
            prompt = self.begin_prompt(mode)
            self.completed_step_cancelled = False
            self.awaiting_background_tasks = False
            self.workflow_turn_active = True
            self.awaiting_turn_start = True
            if mode == "queue":
                self.awaiting_start_deadline = time.monotonic() + self.START_ACK_TIMEOUT_SECONDS
            self.changed.notify_all()
            return prompt

        while not self.closed:
            async with self.changed:
                await self.changed.wait_for(
                    lambda: (
                        self.closed
                        or (
                            self.status_ready
                            and self.mcp_ready
                            and self.terminal_id is not None
                            and not self.awaiting_turn_start
                            and (
                                (self.workflow_turn_active and self.has_ready_steers)
                                or queue_ready()
                            )
                        )
                    )
                )
                if self.closed or self.terminal_id is None:
                    return
                target = self.terminal_id
                steering = self.workflow_turn_active
                preempt_esc = False
                if steering:
                    preempt_esc = self.has_preempt_steer()
                    if preempt_esc:
                        self.coalesce_steers_for_preempt()
                        self.tui_preempt_cancelled = True
                    raw_message = claim("steer")

            if not steering:
                if await self.has_recent_operator_input():
                    await asyncio.sleep(0.4)
                    continue
                async with self.changed:
                    if self.closed or self.awaiting_turn_start or not queue_ready():
                        continue
                    raw_message = claim("queue")

            if steering and preempt_esc:
                with suppress(OSError, RuntimeError, subprocess.CalledProcessError):
                    await send_terminal_agent_keys(
                        self.terminal_session_name,
                        target=target,
                        keys=("esc",),
                    )
                esc_deadline = time.monotonic() + 1.0
                while time.monotonic() < esc_deadline and not self.closed:
                    sync_agy_status_from_disk(self)
                    if not self.active_turn and self.agent_state in SETTLED_COMPOSER_STATES:
                        break
                    await asyncio.sleep(0.05)

            # The PTY can synchronously call back into a hook that needs self.changed; deliver
            # over pooled persistent JSON-RPC (or stdin JSON-RPC fallback) with zero argv limit.
            try:
                await submit_terminal_agent_prompt(
                    self.terminal_session_name,
                    target=target,
                    text=sanitize_composer_prompt(raw_message),
                    require_idle=not steering,
                )
            except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
                detail = str(error)
                if isinstance(error, subprocess.CalledProcessError):
                    detail = f"{error.stdout or ''}\n{error.stderr or ''}".strip() or detail
                busy = not steering and "agent_busy" in detail
                async with self.changed:
                    self.tui_preempt_cancelled = False
                    self.pending_delivery = None
                    self.awaiting_turn_start = False
                    self.awaiting_start_deadline = None
                    self.workflow_turn_active = False
                    if busy:
                        self.queue.appendleft(raw_message)
                    else:
                        self.failure = f"Failed to submit prompt to Antigravity: {detail}"
                    self.changed.notify_all()
                if busy:
                    await asyncio.sleep(0.25)
                continue
            if steering:
                async with self.changed:
                    self.accept_prompt()
                    # Arm `awaiting_turn_start` + 30s start deadline ONLY when `Esc` preempted the
                    # active turn or no turn is currently active; non-preempt mid-turn advisory
                    # steers do not emit a fresh `PreInvocation` and must not 30s-kill healthy turns.
                    self.awaiting_turn_start = self.workflow_turn_active and (
                        preempt_esc or not self.active_turn
                    )
                    if self.awaiting_turn_start:
                        self.awaiting_start_deadline = (
                            time.monotonic() + self.START_ACK_TIMEOUT_SECONDS
                        )
                    else:
                        self.awaiting_start_deadline = None
                    self.changed.notify_all()

    def acknowledge_turn_start(self) -> None:
        """Only the PTY can confirm a steer while the previous invocation is ending."""
        if not self.headless_active and self.pending_delivery == "steer":
            return
        self.awaiting_turn_start = False
        self.awaiting_start_deadline = None
        self.accept_prompt()

    async def has_recent_operator_input(self) -> bool:
        """Return `True` when native `forersi-terminal` reports recent human PTY input on this entry pane."""
        if not self.is_entry_pane:
            return False
        last_input_ms = await self.latest_operator_input_unix_ms()
        if last_input_ms is None or last_input_ms <= self.last_turn_activity_unix_ms:
            return False
        now_ms = int(time.time() * 1000)
        return 0 <= (now_ms - last_input_ms) < OPERATOR_INPUT_QUIET_MS

    def read_persisted_system_prompt_prefix(self) -> str | None:
        """Return the frozen on-disk `.agents/rules/forersi-role.md` body if already materialized."""
        rule_path = self.member_workspace / ".agents" / "rules" / "forersi-role.md"
        if not rule_path.is_file():
            return None
        with suppress(OSError, UnicodeDecodeError):
            text = rule_path.read_text(encoding="utf-8", errors="replace")
            if text.startswith("---\n"):
                parts = text.split("---\n", 2)
                if len(parts) == 3:
                    return parts[2].strip()
            return text.strip()
        return None

    def prepare_member_customizations(self, *, system_prompt: str | None) -> bool:
        """Materialize member-private `.agents/` files (`mcp_config.json`, rules, `hooks.json`) and settings.

        Freezes existing `.agents/rules/forersi-role.md` bytes whenever this member already has a
        saved conversation so cross-process resume never invalidates cloud KV-cache prefixes.
        Returns `True` when at least one valid leaf skill was written to `.agents/skills.json`.
        """
        if not self.server_name:
            self.server_name = self.ensure_mcp_server_name()
        freeze_role_rule = bool(self.native_session_id() or self.has_saved_conversation())
        self.user_statusline_command, self.has_mounted_skills = materialize_agy_member_workspace(
            member_workspace=self.member_workspace,
            settings_file=self.settings_file,
            agent_working_directory=self.agent_working_directory,
            server_name=self.server_name,
            has_tools=bool(self.tools),
            stdio_server_descriptor=self.tool_stdio_server(),
            skill_directories=self.skill_directories,
            effective_prompt=self.effective_system_prompt(system_prompt),
            use_gemini_api_key=(self.resolve_member_api_key_entry() is not None),
            freeze_existing_role_rule=freeze_role_rule,
        )
        self.sync_member_mcp_config()
        return self.has_mounted_skills

    def sync_member_mcp_config(self) -> None:
        """Sync `.agents/mcp_config.json` from live tools and Playwright URL without touching rules."""
        agents_root = self.member_workspace / ".agents"
        if not agents_root.is_dir():
            return
        mcp_path = agents_root / "mcp_config.json"
        servers: dict[str, object] = {}
        if self.tools:
            if not self.server_name:
                self.server_name = self.ensure_mcp_server_name()
            servers[self.server_name] = {
                **self.tool_stdio_server(),
                "timeoutSeconds": LOOPBACK_MCP_TIMEOUT_SECONDS,
            }
        if self.playwright_mcp_url:
            servers["playwright"] = {"url": self.playwright_mcp_url}
        if not servers:
            mcp_path.unlink(missing_ok=True)
            return
        rendered = json.dumps({"mcpServers": servers}, ensure_ascii=False, indent=2) + "\n"
        encoded = rendered.encode("utf-8")
        if mcp_path.is_file():
            with suppress(OSError):
                if mcp_path.read_bytes() == encoded:
                    return
        write_private_text(mcp_path, rendered)

    def refresh_agent_config(self) -> None:
        """Update `.agents/skills.json` and role rule (freezing resumed prefix) and schedule restart on drift."""
        super().refresh_agent_config()
        if (
            self.launched_directories != self.accessible_directories()
            or self.launched_skill_directories != self.skill_directories
            or self.launched_auto_compact_tokens != self.agent_config.auto_compact_tokens
        ):
            self.config_restart_pending = True
        self.sync_profile_reload_if_needed()
        freeze_role_rule = bool(self.native_session_id() or self.has_saved_conversation())
        refresh_agy_member_rules_and_skills(
            self.member_workspace,
            skill_directories=self.skill_directories,
            effective_prompt=self.effective_system_prompt(),
            freeze_existing_role_rule=freeze_role_rule,
        )

    def ensure_mcp_server_name(self) -> str:
        """Return a deterministic per-member MCP server identifier (`frsi_<10hex>`)."""
        return ensure_agy_mcp_server_name(
            self.workflow_directory,
            self.workgroup_name,
            self.agent_name,
            name_file=self.mcp_name_file,
        )

    def record_status_cost(self, total_usd: float) -> None:
        """Persist cumulative USD cost across active and rotated `agy` conversations to `<member>.cost.json`."""
        with self._status_cost_lock:
            self.cost_by_conversation, self.last_recorded_cost_usd = record_agy_conversation_cost(
                self.get_agent_file_path(".cost.json"),
                conversation_key=(self.native_session_id() or self.conversation_id or "_active"),
                total_usd=total_usd,
                cost_by_conversation=self.cost_by_conversation,
                last_recorded_cost_usd=self.last_recorded_cost_usd,
            )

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
        """Resolve effective Antigravity model slug for ephemeral USD budget checks."""
        _ = executable, timeout_seconds, context_scope_root, session_dir
        model_args = resolve_agy_model_args(model, None)
        if "--model" in model_args:
            return model_args[model_args.index("--model") + 1]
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
        """Execute `agy --print --output-format json` and clean up transient host conversations."""
        from forersi.agent_runtimes.account_profiles import (
            CredentialMode,
            infer_enclosing_session_dir,
            is_agy_adc_auth_enabled,
        )

        model_args = resolve_agy_model_args(model, effort)
        resolved_model = (
            model_args[model_args.index("--model") + 1] if "--model" in model_args else model
        )
        effective_prompt = sanitize_composer_prompt(prompt) if skill_directories else prompt
        environment = agy_base_environment(
            model=resolved_model,
            auto_compact_tokens=auto_compact_tokens,
        )
        inferred_session = (
            session_dir
            if session_dir is not None
            else infer_enclosing_session_dir((context_scope_root, cwd))
        )
        session_auth_mode = describe_session_auth(
            "antigravity",
            inferred_session,
            default_model=resolved_model,
        ).mode
        # Session-level API key / OAuth policy always takes precedence over ambient `AGY_ADC_AUTH`.
        if session_auth_mode != CredentialMode.DEFAULT or not is_agy_adc_auth_enabled(environment):
            if session_auth_mode == CredentialMode.API_KEY:
                environment.pop("AGY_ADC_AUTH", None)
            _, _, effective_profile, key_overrides = resolve_ephemeral_subagent_auth(
                "antigravity",
                cwd=cwd,
                context_scope_root=context_scope_root,
                extra_directories=extra_directories,
                prompt=prompt,
                model=resolved_model,
                profile_id=profile_id,
                session_dir=session_dir,
            )
            environment = apply_harness_profile_environment(
                "antigravity",
                environment,
                profile_id=effective_profile,
                extra_overrides=key_overrides,
            )
        return await run_agy_ephemeral_subagent(
            executable,
            prompt=effective_prompt,
            cwd=cwd,
            model=resolved_model,
            model_args=model_args,
            environment=environment,
            timeout_seconds=timeout_seconds,
            extra_directories=extra_directories,
            skill_directories=skill_directories,
            read_only=read_only,
            max_cost_usd=max_cost_usd,
            context_scope_root=context_scope_root,
        )
