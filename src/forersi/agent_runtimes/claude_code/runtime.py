# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Claude Code CLI runtime adapter streaming prompts and turn lifecycle events via `turn_events`."""

import asyncio
import json
import math
import os
import shlex
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, Literal
from uuid import UUID, uuid4

from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse

from forersi.agent_runtimes.account_profiles import (
    SIGNED_OUT_PROFILE_ID,
    apply_harness_profile_environment,
    default_harness_config_dir,
    describe_session_auth,
    find_claude_cli,
    harness_launch_environment_overrides,
    probe_session_oauth_pool_login,
    resolve_profile_config_dir,
    session_key_launch_overrides,
)
from forersi.agent_runtimes.authentication import (
    cached_account_auth_probe,
    prompt_login_choice,
    role_tool_permission_flags,
    run_auth_probe,
    run_interactive_login,
)
from forersi.agent_runtimes.base_runtime import (
    LOOPBACK_MCP_TIMEOUT_SECONDS,
    AgentRuntime,
    DeliveryMode,
    MessageDeliveryMode,
    PromptStartTimeout,
    append_preempt_process_recovery_notice,
    resolve_ephemeral_subagent_auth,
)
from forersi.agent_runtimes.claude_code.context_window import (
    CLAUDE_1M_OPT_IN_SLUGS,
    build_claude_isolated_settings_payload,
    resolve_claude_effective_compact_tokens,
    resolve_claude_launch_context,
    same_claude_model_family,
)
from forersi.agent_runtimes.claude_code.record_file import (
    bind_session_transcript,
    heal_dangling_claude_tool_uses,
    is_bound_claude_transcript,
    prepare_claude_session,
    reconcile_claude_relocated_storage,
    remove_claude_workflow_storage,
    remove_project_link,
    session_directory,
    snapshot_claude_member_transcript,
    snapshot_claude_portable_storage,
)
from forersi.agent_runtimes.claude_code.usage import extract_claude_cache_write_tokens
from forersi.agent_runtimes.ephemeral import (
    DEFAULT_EPHEMERAL_TIMEOUT_SECONDS,
    EphemeralSubagentError,
    EphemeralSubagentResult,
    iter_jsonl_dicts,
    run_headless_cli,
    spawn_headless_tree,
    stop_headless_runner,
    terminate_ephemeral_tree,
    wait_for_leader_exit,
)
from forersi.agent_runtimes.installation import (
    get_or_install_cli,
    resolve_cli_executable,
)
from forersi.agent_runtimes.isolation import (
    CLAUDE_SECRET_ENV_KEYS,
    isolated_harness_cli_flags,
)
from forersi.agent_runtimes.lifecycle.context_window import normalize_model_slug
from forersi.agent_runtimes.tools.tool_mcp import (
    AgentTool,
    ToolMcpHost,
)
from forersi.agent_runtimes.usage.pricing import estimate_call_cost, float_field, int_field
from forersi.config import AgentConfig, ReasoningEffort
from forersi.sessions.location import is_isolated_session_cwd
from forersi.utils.paths import (
    agent_accessible_temp_dir,
    append_unique_lines,
    stage_runtime_asset,
    write_private_text,
)
from forersi.utils.process import shield_async_cleanup

if TYPE_CHECKING:
    from forersi.agent_runtimes.lifecycle.windows_job import WindowsProcessJob

__all__ = [
    "ClaudeCodeAgentRuntime",
]


class ClaudeCodeAgentRuntime(AgentRuntime):
    """Drive one visible Claude Code TUI session over private `/inputs` and `/turn` HTTP routes.

    Each member mounts two custom Starlette routes alongside its MCP endpoint on `self.tool_mcp`:
    the bundled `turn_events` plugin opens a long-lived `GET /inputs` NDJSON stream to pull
    workflow prompts without touching the operator's prompt box, and posts `POST /turn` events
    (`session`, `start`, `complete`, `failed`) as Claude Code executes turns.

    Prompt stream & turn state machine:
        turn_events plugin --> GET /inputs (marks `connected = True`)
        send_message(mode) --> enqueue on `steers` (priority) or `queue` (idle-only)
                           --> `open_inputs` yields `{mode, text}` when `!pending_delivery`
                               and (`steers` non-empty or `active_turn is None`)
        POST /turn:
            +-- "session"  --> bind_session_transcript (link native transcript to workflow store)
            +-- "start"    --> set `active_turn`; if `workflow`, set `workflow_turn` & clear `pending_delivery`
            +-- "complete" --> clear matching turn; latch `failure` if reason not in {"answer", "steered"}
            +-- "failed"   --> latch `failure` and wake `wait_for_settle()`
    """

    harness_name = "claude"
    has_native_web_fetch: ClassVar[bool] = True
    supports_ephemeral_subagent = True
    supports_ephemeral_budget = True
    START_ACK_TIMEOUT_SECONDS = 30.0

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
        """Mount `/inputs` and `/turn` routes on `self.tool_mcp` and initialize turn queues."""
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
        self.tool_mcp.custom_route("/inputs", methods=["GET"])(self.open_inputs)
        self.tool_mcp.custom_route("/turn", methods=["POST"])(self.on_turn_event)
        self.tool_mcp.custom_route("/headless-steer", methods=["POST"])(self.on_headless_steer)
        self.headless_steer_sentinel: Path = self.get_agent_file_path(".steer-pending")
        self.profile_environment: dict[str, str] = {}
        self.conversation_id: str | None = None
        self.changed = asyncio.Condition()
        self.active_input_stream: object | None = None
        self.awaiting_start_deadline: float | None = None
        self.complete_step_requested = False
        self.active_turn: str | None = None
        self.workflow_turn: str | None = None
        self.launched_max_subagents: int | None = agent_config.max_subagents
        self.launched_context_settings: int = agent_config.auto_compact_tokens
        self.launched_tool_names: tuple[str, ...] = tuple(tool.__name__ for tool in self.tools)
        self.launched_directories: tuple[Path, ...] = ()
        self.launched_skill_directories: tuple[Path, ...] = self.skill_directories
        self.headless_executable: Path | None = None
        self.headless_runner_task: asyncio.Task[None] | None = None
        self.headless_process: asyncio.subprocess.Process | None = None
        self.headless_job = None
        self.headless_in_flight_tool_ids: set[str] = set()
        self.headless_subagent_tool_ids: set[str] = set()
        self.headless_compacting = False
        self.interactive_subagent_turns: set[tuple[str, str]] = set()
        self.headless_preempt_requested = False
        self.abort_in_progress = False
        self._headless_stdin_lock = asyncio.Lock()
        self._headless_turn_result_seq: int = 0
        self._headless_control_error_ids: set[str] = set()

    @property
    def connected(self) -> bool:
        """Return whether an active `turn_events` `/inputs` stream is attached."""
        return self.active_input_stream is not None

    # -------------------------------------------------------------------------
    # Pre-session CLI installation and interactive authentication
    # -------------------------------------------------------------------------

    @classmethod
    async def ensure_installed(cls) -> Path:
        """Resolve `$FORERSI_CLAUDE_EXECUTABLE` if set, or locate/install the official `claude` CLI.

        Called by `sessions.host` before session creation and by `AgentRuntime.start()`.
        """
        if launcher := os.environ.get("FORERSI_CLAUDE_EXECUTABLE"):
            executable = resolve_cli_executable(os.path.expanduser(launcher))
            if executable is None:
                raise FileNotFoundError(
                    f"FORERSI_CLAUDE_EXECUTABLE is not an executable: {launcher!r}"
                )
            return executable
        return await get_or_install_cli(
            cls.harness_name,
            Path.home() / ".local" / "bin" / ("claude.exe" if os.name == "nt" else "claude"),
            "https://claude.ai/install.ps1" if os.name == "nt" else "https://claude.ai/install.sh",
            shell="bash",
        )

    @classmethod
    async def _has_session_oauth_login(
        cls,
        executable: Path,
        *,
        model: str | None,
        session_dir: Path | None,
    ) -> bool:
        auth_mode = describe_session_auth("claude", session_dir, default_model=model).mode
        extra = session_key_launch_overrides("claude", session_dir, entry=None, auth_mode=auth_mode)

        async def _probe_one(profile_id: str | None) -> bool:
            env = apply_harness_profile_environment(
                "claude",
                extra_overrides=extra,
                profile_id=profile_id,
            )
            return await cls.is_authenticated(executable, env)

        return await probe_session_oauth_pool_login(
            "claude",
            session_dir,
            model=model,
            probe_profile=_probe_one,
        )

    @classmethod
    async def ensure_authenticated(
        cls,
        executable: Path,
        *,
        model: str | None = None,
        session_dir: Path | None = None,
    ) -> None:
        """Check `claude auth status --json` (or 1-token session keys) across the session pool and guide interactive login."""
        await cls._ensure_session_or_interactive_auth(
            executable,
            lambda exe: cls._has_session_oauth_login(exe, model=model, session_dir=session_dir),
            harness_key="claude",
            model=model,
            session_dir=session_dir,
        )

    @classmethod
    async def interactive_sign_in(
        cls,
        executable: Path,
        *,
        environment: dict[str, str],
        model: str | None = None,
    ) -> bool:
        """Run interactive `claude auth login` scoped to `environment`."""
        _ = model
        choice = await prompt_login_choice(
            "Choose how to authenticate Claude Code:",
            (
                "Sign in with Claude subscription",
                "Sign in with Anthropic Console (API billing)",
            ),
        )
        flag = "--claudeai" if choice == 0 else "--console"
        return_code = await run_interactive_login(
            [str(executable), "auth", "login", flag],
            environment=environment,
        )
        return return_code == 0 and await cls.is_authenticated(executable, environment)

    @classmethod
    async def can_open_standby(
        cls,
        *,
        model: str | None = None,
        session_dir: Path | None = None,
    ) -> bool:
        """Return non-interactively whether `claude` is installed and signed in."""
        return await cls._can_open_session_standby(
            find_claude_cli(),
            lambda exe: cls._has_session_oauth_login(exe, model=model, session_dir=session_dir),
            model=model,
            session_dir=session_dir,
        )

    # -------------------------------------------------------------------------
    # Core member lifecycle (launch command, prompt dispatch, settlement)
    # -------------------------------------------------------------------------

    def prepare_claude_command_options(
        self,
        *,
        system_prompt: str | None,
        disable_slash_commands_when_no_skills: bool = True,
        headless: bool = False,
    ) -> tuple[list[str], Path, Path]:
        """Bind the member's Claude session/context state and return `(common_options, profile, instructions)`."""
        profile = resolve_profile_config_dir(
            "claude",
            self.resolve_member_oauth_profile_id(),
        ).resolve()
        self.profile_environment = {}
        session_arguments, self.conversation_id = prepare_claude_session(
            self.get_agent_file_path(""), profile
        )
        selected_model, auto_compact_window, context_env = resolve_claude_launch_context(
            profile,
            self.agent_working_directory,
            requested_model=self.agent_config.model,
            resuming_in_place="--resume" in session_arguments,
            auto_compact_tokens=self.agent_config.auto_compact_tokens,
            session_env_overrides=self.member_session_key_overrides(),
        )
        self.profile_environment.update(context_env)
        skill_plugin_dir: Path | None = None
        if self.skill_directories:
            from forersi.workflow_runtimes.knowledge.skills import (
                ensure_claude_skill_plugin_dir,
                session_skills_root,
            )

            skill_plugin_dir = ensure_claude_skill_plugin_dir(
                self.skill_directories,
                base_root=session_skills_root(self.workflow_directory),
            )
        disallowed_tools = ["EnterPlanMode", "ExitPlanMode", "AskUserQuestion"]
        if self.agent_config.max_subagents == 0:
            disallowed_tools.extend(["Task", "Agent"])
        if self.subagent_read_only:
            disallowed_tools.extend(["Edit", "Write", "MultiEdit", "NotebookEdit"])
        allowed_mcp_tools = tuple(
            dict.fromkeys(
                (
                    *(f"mcp__forersi__{tool.__name__}" for tool in self.tools),
                    *(
                        ("mcp__forersi__delegate_subagent",)
                        if self.agent_config.max_subagents != 0
                        else ()
                    ),
                )
            )
        )
        permission_flags = role_tool_permission_flags(
            "claude",
            writable=True,
            allow_skills=skill_plugin_dir is not None,
            extra_allowed=allowed_mcp_tools,
            extra_disallowed=disallowed_tools,
        )
        self.launched_max_subagents = self.agent_config.max_subagents
        self.launched_context_settings = self.agent_config.auto_compact_tokens
        self.launched_tool_names = tuple(tool.__name__ for tool in self.tools)
        self.launched_directories = self.accessible_directories()
        self.launched_skill_directories = self.skill_directories
        self.config_restart_pending = False
        self.acknowledge_profile_reload()
        options = [
            *session_arguments,
            *(("--allow-account-switch",) if "--resume" in session_arguments else ()),
            *permission_flags,
            *isolated_harness_cli_flags("claude"),
            *self.claude_add_dir_args(),
            "--name",
            self.session_display_name,
        ]
        settings_file = self.get_agent_file_path(".settings.json")
        settings_payload = build_claude_isolated_settings_payload(
            profile,
            self.context_scope_root,
            writable=not self.subagent_read_only,
        )
        if self.subagent_read_only:
            _inject_claude_read_only_subagent_hook(settings_payload)
        if headless:
            self.profile_environment["FORERSI_CLAUDE_HEADLESS"] = "1"
            self.profile_environment["FORERSI_CLAUDE_STEER_SENTINEL"] = str(
                self.headless_steer_sentinel.resolve()
            )
            _inject_claude_headless_steer_hook(settings_payload)
        if settings_payload:
            write_private_text(
                settings_file,
                json.dumps(settings_payload, ensure_ascii=False) + "\n",
            )
            options.extend(["--settings", str(settings_file.resolve())])
        else:
            settings_file.unlink(missing_ok=True)
        if selected_model is not None:
            options.extend(["--model", selected_model])
        if auto_compact_window is not None:
            options.extend(["--autocompact", str(auto_compact_window)])
        if self.agent_config.effort is not None:
            options.extend(["--effort", self.agent_config.effort])
        if skill_plugin_dir is not None:
            options.extend(["--plugin-dir", str(skill_plugin_dir)])
            if not any(
                skill_plugin_dir.is_relative_to(accessible)
                for accessible in self.launched_directories
            ):
                options.extend(["--add-dir", str(skill_plugin_dir)])
        if disable_slash_commands_when_no_skills and skill_plugin_dir is None:
            options.append("--disable-slash-commands")
        instructions = self._write_instructions_unless_frozen(system_prompt)
        return options, profile, instructions

    HEADLESS_STDIN_WRITE_TIMEOUT_SECONDS: ClassVar[float] = 15.0
    HEADLESS_INTERRUPT_TIMEOUT_SECONDS: ClassVar[float] = 2.5
    HEADLESS_STREAM_POLL_INTERVAL_SECONDS: ClassVar[float] = 30.0
    HEADLESS_POST_EXIT_LINGER_SECONDS: ClassVar[float] = 20.0
    HEADLESS_LEADER_EXIT_TIMEOUT_SECONDS: ClassVar[float] = 3.0
    HEADLESS_STDERR_DRAIN_TIMEOUT_SECONDS: ClassVar[float] = 2.0
    HEADLESS_PROCESS_WAIT_TIMEOUT_SECONDS: ClassVar[float] = 2.0

    def has_live_headless_process(self) -> bool:
        """Return whether the sticky warm persistent `claude` stream-json daemon is alive."""
        return (
            self.headless_active
            and self.headless_process is not None
            and self.headless_process.returncode is None
        )

    def build_launch_command(
        self,
        executable: Path,
        *,
        system_prompt: str | None = None,
    ) -> list[str]:
        """Prepare the member's session binding and return the replayable `claude` CLI command."""
        options, _, instructions = self.prepare_claude_command_options(system_prompt=system_prompt)
        plugin_dir = stage_runtime_asset(
            Path(__file__).resolve().with_name("turn_events"), "claude_code"
        )
        options.extend(["--plugin-dir", str(plugin_dir)])
        if instructions.is_file():
            self.profile_environment["FORERSI_ROLE_FILE"] = str(instructions)
        return [str(executable), *self.tool_mcp_args(), *options]

    def prepare_dormant_identity(self, *, system_prompt: str | None) -> None:
        """Allocate `.session` UUID and `.instructions.md` so `native_session_id` resolves while dormant."""
        profile = resolve_profile_config_dir(
            "claude",
            self.resolve_member_oauth_profile_id(),
        ).resolve()
        self.profile_environment = {}
        _, self.conversation_id = prepare_claude_session(self.get_agent_file_path(""), profile)
        self._write_instructions_unless_frozen(system_prompt)

    async def open_headless_turn(self) -> bool:
        """Prepare PTY-less persistent `claude -p --input-format stream-json` execution."""
        if self.has_live_headless_process():
            return True
        self.headless_executable = await self.ensure_installed()
        self.prepare_dormant_identity(system_prompt=self.effective_system_prompt())
        self.failure = None
        return True

    async def release_headless_for_pane_attach(self) -> None:
        """Stop any lingering headless Claude daemon cleanly before attaching an interactive TUI pane."""
        await self.stop_headless_turn()

    def build_headless_command(self, executable: Path) -> tuple[list[str], Path]:
        """Build a persistent `claude -p --input-format stream-json` command and return `(argv, profile)`."""
        common_options, profile, instructions = self.prepare_claude_command_options(
            system_prompt=self.effective_system_prompt(),
            disable_slash_commands_when_no_skills=True,
            headless=True,
        )
        options = [
            "-p",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--verbose",
            "--include-hook-events",
            "--forward-subagent-text",
            *common_options,
        ]
        if instructions.is_file() and instructions.stat().st_size > 0:
            options.extend(["--append-system-prompt-file", str(instructions)])
        return [str(executable), *self.tool_mcp_args(), *options], profile

    async def run_headless_turn_loop(self) -> None:
        """Drive a sticky warm persistent `claude -p --input-format stream-json` daemon across turns.

        Persistent daemon loop:
            claim initial `queue`/`steer` --> `build_headless_command` --> `spawn_headless_tree`
                --> write NDJSON `{"type":"user",...}` (keeping `stdin` open)
                --> stream NDJSON events (`system`, `assistant`, `user`, `control_response`, `result`)
                --> on `result`: sync transcript, release `wait_for_settle()`, flush steers or park at 0 CPU
                --> on next turn: write next NDJSON `user` line (resetting stall timers)
                --> on restart/reload/failure/close: close `stdin`, reap tree, heal dangling tools only if crashed
        """
        current_task = asyncio.current_task()
        cancelled = False
        try:
            while not self.closed:
                async with self.changed:
                    has_pending_steer = bool(self.steers) and not self.step_completed
                    if self.failure is not None or (not has_pending_steer and not self.queue):
                        self.pending_delivery = None
                        self.awaiting_start_deadline = None
                        self.active_turn = None
                        self.workflow_turn = None
                        if self.headless_runner_task is current_task:
                            self.headless_runner_task = None
                        self.changed.notify_all()
                        return
                    dispatched_mode: MessageDeliveryMode = "queue" if self.queue else "steer"
                    prompt = self.begin_prompt(dispatched_mode)
                    self._begin_headless_turn_state()

                executable = self.headless_executable or await self.ensure_installed()
                self.headless_executable = executable
                command, profile = await asyncio.to_thread(self.build_headless_command, executable)
                environment = apply_harness_profile_environment(
                    "claude",
                    profile_id=self.resolve_member_oauth_profile_id(),
                    extra_overrides=self.launch_environment(),
                )
                process, job = await spawn_headless_tree(
                    command,
                    cwd=self.agent_working_directory,
                    env=environment,
                    stdin_mode=asyncio.subprocess.PIPE,
                    stdout_mode=asyncio.subprocess.PIPE,
                    stderr_mode=asyncio.subprocess.PIPE,
                )
                merged_steer_ids: set[int] = set()
                async with self.changed:
                    self.headless_process = process
                    self.headless_job = job
                    if self.headless_preempt_requested:
                        self.headless_preempt_requested = False
                        if self.steers:
                            if dispatched_mode == "queue":
                                merged_steer_ids = {id(entry) for entry in self.steers}
                                steered_notes = "\n\n".join(
                                    entry["message"]
                                    for entry in self.steers
                                    if entry.get("message")
                                )
                                if steered_notes:
                                    prompt = f"{prompt}\n\n{steered_notes}"
                            else:
                                self.coalesce_steers_for_preempt()
                                if self.steers:
                                    prompt = str(self.steers[0].get("message") or prompt)
                    self.changed.notify_all()
                assert process.stdout is not None and process.stderr is not None
                stderr_task = asyncio.create_task(process.stderr.read())
                err_bytes = b""
                turn_in_flight = True
                active_prompt = prompt
                active_mode: MessageDeliveryMode = dispatched_mode
                result_error: str | None = None
                body_aborted = False
                try:
                    try:
                        await self._write_headless_line(
                            process,
                            _format_claude_stream_user_input(prompt),
                            timeout=self.HEADLESS_STDIN_WRITE_TIMEOUT_SECONDS,
                        )
                        if merged_steer_ids:
                            async with self.changed:
                                # Remove ONLY the exact merged entries by object identity so
                                # newly arrived identical steers are never dropped.
                                accepted_entries = [
                                    entry for entry in self.steers if id(entry) in merged_steer_ids
                                ]
                                remaining_after_merge = [
                                    entry
                                    for entry in self.steers
                                    if id(entry) not in merged_steer_ids
                                ]
                                self.steers.clear()
                                self.steers.extend(remaining_after_merge)
                                self._emit_steer_accepted(accepted_entries)
                                self._sync_headless_steer_sentinel()
                    except (BrokenPipeError, ConnectionResetError, OSError, TimeoutError):
                        _close_headless_stdin(process)
                    (
                        turn_in_flight,
                        active_prompt,
                        active_mode,
                        result_error,
                    ) = await self._stream_headless_daemon(
                        process,
                        profile=profile,
                        initial_prompt=prompt,
                        initial_mode=dispatched_mode,
                    )
                except BaseException:
                    body_aborted = True
                    raise
                finally:
                    # Close stdin and reap the process tree with bounded timeouts so slots never hang.
                    cleanup_cancelled = False
                    _close_headless_stdin(process)
                    try:
                        if not body_aborted:
                            try:
                                await asyncio.wait_for(
                                    wait_for_leader_exit(process),
                                    timeout=self.HEADLESS_LEADER_EXIT_TIMEOUT_SECONDS,
                                )
                            except TimeoutError:
                                pass
                            except asyncio.CancelledError:
                                cleanup_cancelled = True
                        try:
                            await shield_async_cleanup(terminate_ephemeral_tree(process, job))
                        except asyncio.CancelledError:
                            cleanup_cancelled = True
                        if not body_aborted and not cleanup_cancelled:
                            try:
                                err_bytes = await asyncio.wait_for(
                                    stderr_task,
                                    timeout=self.HEADLESS_STDERR_DRAIN_TIMEOUT_SECONDS,
                                )
                            except asyncio.CancelledError:
                                cleanup_cancelled = True
                                err_bytes = b""
                            except (TimeoutError, OSError, RuntimeError):
                                err_bytes = b""
                        if not stderr_task.done():
                            stderr_task.cancel()
                        with suppress(asyncio.CancelledError, OSError, RuntimeError):
                            await stderr_task
                        if process.returncode is None and not cleanup_cancelled:
                            try:
                                await asyncio.wait_for(
                                    process.wait(),
                                    timeout=self.HEADLESS_PROCESS_WAIT_TIMEOUT_SECONDS,
                                )
                            except asyncio.CancelledError:
                                cleanup_cancelled = True
                            except (TimeoutError, OSError, RuntimeError):
                                pass
                    finally:
                        if not stderr_task.done():
                            stderr_task.cancel()
                        self.headless_process = None
                        self.headless_job = None
                        self.headless_in_flight_tool_ids.clear()
                        self.headless_compacting = False
                        self._headless_control_error_ids.clear()
                        had_subs = bool(self.headless_subagent_tool_ids)
                        self.headless_subagent_tool_ids.clear()
                        if had_subs and self.on_model_selection_changed is not None:
                            self.on_model_selection_changed()
                    if not cleanup_cancelled:
                        try:
                            await asyncio.to_thread(self.sync_headless_transcript, profile)
                        except asyncio.CancelledError:
                            cleanup_cancelled = True
                    # Heal dangling tool_use blocks ONLY on crash/kill/broken-pipe mid-turn.
                    if (
                        not cleanup_cancelled
                        and turn_in_flight
                        and (
                            self.headless_preempt_requested
                            or result_error is not None
                            or (process.returncode or 0) != 0
                        )
                        and self.conversation_id is not None
                    ):
                        owned_path = (
                            session_directory(self.get_agent_file_path(""))
                            / f"{self.conversation_id}.jsonl"
                        )
                        heal_reason = (
                            "Preempted mid-turn by workflow supervisor to deliver an urgent factual update."
                            if self.headless_preempt_requested
                            else "Interrupted mid-turn because the Claude Code process exited unexpectedly."
                        )
                        with suppress(OSError):
                            await asyncio.to_thread(
                                heal_dangling_claude_tool_uses,
                                owned_path,
                                reason=heal_reason,
                            )
                    if cleanup_cancelled:
                        raise asyncio.CancelledError

                if turn_in_flight:
                    rc = process.returncode or 0
                    async with self.changed:
                        self.active_turn = None
                        self.workflow_turn = None
                        was_completed_step = self.complete_step_requested
                        was_preempted = self.headless_preempt_requested
                        self.complete_step_requested = False
                        self.headless_preempt_requested = False
                        if was_preempted and self.pending_delivery is not None:
                            self._requeue_preempted_unstarted_prompt(active_prompt, active_mode)
                        if not was_completed_step and not was_preempted and not self.closed:
                            if result_error:
                                self.failure = result_error
                            elif rc != 0:
                                err_tail = err_bytes.decode("utf-8", errors="replace").strip()[
                                    -800:
                                ]
                                self.failure = (
                                    f"Claude Code headless turn failed: {err_tail}"
                                    if err_tail
                                    else f"Claude Code headless turn exited with status {rc}"
                                )
                            elif self.pending_delivery is not None:
                                self.failure = "Claude Code exited before starting the turn."
                        self.changed.notify_all()
        except asyncio.CancelledError:
            cancelled = True
            async with self.changed:
                self.pending_delivery = None
                self.awaiting_start_deadline = None
                self.active_turn = None
                self.workflow_turn = None
                self.complete_step_requested = False
                self.headless_preempt_requested = False
                self.headless_in_flight_tool_ids.clear()
                self.headless_subagent_tool_ids.clear()
                self.headless_compacting = False
                self._headless_control_error_ids.clear()
                self.changed.notify_all()
            raise
        except Exception as error:
            async with self.changed:
                if not self.closed and self.failure is None:
                    self.failure = str(error) or type(error).__name__
                self.awaiting_start_deadline = None
                self.active_turn = None
                self.workflow_turn = None
                self.complete_step_requested = False
                self.headless_preempt_requested = False
                self.changed.notify_all()
        finally:
            async with self.changed:
                if self.headless_runner_task is current_task:
                    self.headless_runner_task = None
                    self.pending_delivery = None
                    self.awaiting_start_deadline = None
                    if (
                        not cancelled
                        and not self.closed
                        and self.headless_active
                        and self.failure is None
                        and (self.queue or self.has_ready_steers)
                    ):
                        next_mode: MessageDeliveryMode = "queue" if self.queue else "steer"
                        self.pending_delivery = next_mode
                        self.awaiting_start_deadline = (
                            time.monotonic() + self.START_ACK_TIMEOUT_SECONDS
                        )
                        self.headless_runner_task = asyncio.create_task(
                            self.run_headless_turn_loop()
                        )
                self.changed.notify_all()

    def _begin_headless_turn_state(self) -> None:
        """Reset per-turn tracking fields while holding `self.changed`."""
        self.awaiting_start_deadline = time.monotonic() + self.START_ACK_TIMEOUT_SECONDS
        turn_id = f"headless-{uuid4().hex}"
        self.active_turn = turn_id
        self.workflow_turn = turn_id
        self.complete_step_requested = False
        self.headless_preempt_requested = False
        self.headless_in_flight_tool_ids.clear()
        self.headless_subagent_tool_ids.clear()
        self.headless_compacting = False
        self._headless_control_error_ids.clear()
        self._sync_headless_steer_sentinel()
        self.changed.notify_all()

    def _requeue_preempted_unstarted_prompt(
        self,
        prompt: str,
        dispatched_mode: MessageDeliveryMode,
    ) -> None:
        """Combine an unstarted queued prompt with pending steers while holding `self.changed`."""
        if dispatched_mode == "queue":
            merged_entries = list(self.steers)
            steered_notes = "\n\n".join(
                entry["message"] for entry in merged_entries if entry.get("message")
            )
            self.clear_steers()
            self._emit_steer_accepted(merged_entries)
            self.pending_delivery = None
            self.queue.appendleft(f"{prompt}\n\n{steered_notes}" if steered_notes else prompt)
        else:
            self.pending_delivery = None

    async def _write_headless_line(
        self,
        process: asyncio.subprocess.Process,
        payload: str,
        *,
        timeout: float,
    ) -> None:
        """Write one NDJSON line to `process.stdin` under `_headless_stdin_lock` without closing."""
        async with self._headless_stdin_lock:
            if (
                process.stdin is None
                or process.stdin.is_closing()
                or process.returncode is not None
            ):
                raise BrokenPipeError("Claude Code headless stdin pipe is closed.")
            encoded = (payload.rstrip("\r\n") + "\n").encode("utf-8")
            process.stdin.write(encoded)
            await asyncio.wait_for(process.stdin.drain(), timeout=timeout)

    async def _attach_recovery_notice_to_pending_steers(self) -> None:
        """Append the process-tree termination notice to the latest queued steer before tree kill."""
        async with self.changed:
            if self.steers:
                last = self.steers[-1]
                last["message"] = append_preempt_process_recovery_notice(
                    str(last.get("message") or "")
                )

    async def _interrupt_headless_turn(
        self,
        process: asyncio.subprocess.Process,
        job: "WindowsProcessJob | None",
        *,
        target_turn_id: str | None,
        target_result_seq: int,
        annotate_tree_kill: bool = False,
    ) -> None:
        """Send native `control_request` (`interrupt`) on stdin, falling back to tree kill on timeout."""
        request_id = f"interrupt-{uuid4().hex}"
        payload = _format_claude_control_interrupt(request_id)
        try:
            async with self._headless_stdin_lock:
                async with self.changed:
                    if (
                        self.headless_process is not process
                        or process.returncode is not None
                        or self._headless_turn_result_seq != target_result_seq
                        or (target_turn_id is not None and self.workflow_turn != target_turn_id)
                    ):
                        return
                if process.stdin is None or process.stdin.is_closing():
                    raise BrokenPipeError("Claude Code headless stdin pipe is closed.")
                process.stdin.write((payload + "\n").encode("utf-8"))
                await asyncio.wait_for(
                    process.stdin.drain(),
                    timeout=self.HEADLESS_INTERRUPT_TIMEOUT_SECONDS,
                )
        except (BrokenPipeError, ConnectionResetError, OSError, TimeoutError):
            if annotate_tree_kill:
                await self._attach_recovery_notice_to_pending_steers()
            await terminate_ephemeral_tree(process, job)
            return

        deadline = time.monotonic() + self.HEADLESS_INTERRUPT_TIMEOUT_SECONDS
        async with self.changed:
            while True:
                if (
                    self.headless_process is not process
                    or process.returncode is not None
                    or self._headless_turn_result_seq != target_result_seq
                    or (target_turn_id is not None and self.workflow_turn != target_turn_id)
                ):
                    return
                if request_id in self._headless_control_error_ids:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                with suppress(TimeoutError):
                    await asyncio.wait_for(self.changed.wait(), timeout=remaining)
            # Re-verify under `self.changed` right before tree kill in case the turn just settled.
            if (
                self.headless_process is not process
                or process.returncode is not None
                or self._headless_turn_result_seq != target_result_seq
                or (target_turn_id is not None and self.workflow_turn != target_turn_id)
            ):
                return
        if annotate_tree_kill:
            await self._attach_recovery_notice_to_pending_steers()
        await terminate_ephemeral_tree(process, job)

    async def _stream_headless_daemon(
        self,
        process: asyncio.subprocess.Process,
        *,
        profile: Path,
        initial_prompt: str,
        initial_mode: MessageDeliveryMode,
    ) -> tuple[bool, str, MessageDeliveryMode, str | None]:
        """Read NDJSON turns from a persistent `claude` daemon, parking at 0 CPU between turns.

        Non-preemptive `STEER_ADVISORY` prompts inject mid-turn via the zero-Python-fast-path
        `PostToolUse` hook, with the `result` boundary preserved as sequential stdin fallback.
        """
        stdout = process.stdout
        assert stdout is not None
        active_prompt = initial_prompt
        active_mode: MessageDeliveryMode = initial_mode
        result_error: str | None = None
        buffer = bytearray()
        last_stdout_mono = time.monotonic()
        post_exit_seen_mono: float | None = None
        while True:
            poll_timeout = (
                min(self.HEADLESS_STREAM_POLL_INTERVAL_SECONDS, 5.0)
                if self.step_completed
                else self.HEADLESS_STREAM_POLL_INTERVAL_SECONDS
            )
            try:
                chunk = await asyncio.wait_for(stdout.read(16384), timeout=poll_timeout)
            except TimeoutError:
                if process.returncode is not None:
                    return True, active_prompt, active_mode, result_error
                now = time.monotonic()
                if self.step_completed:
                    if post_exit_seen_mono is None:
                        post_exit_seen_mono = now
                    latest_activity = max(
                        post_exit_seen_mono,
                        last_stdout_mono,
                        self.last_stream_activity_at or 0.0,
                    )
                    if (now - latest_activity) >= self.HEADLESS_POST_EXIT_LINGER_SECONDS:
                        async with self.changed:
                            self.complete_step_requested = True
                            self._sync_headless_steer_sentinel()
                            self.changed.notify_all()
                        return True, active_prompt, active_mode, None
                    continue
                post_exit_seen_mono = None
                continue
            if not chunk:
                if buffer:
                    tail_line = buffer.decode("utf-8", errors="replace")
                    saw_result, stream_error = await self._apply_headless_raw_line(tail_line)
                    if stream_error:
                        result_error = stream_error
                    if saw_result:
                        await self._settle_headless_daemon_result(
                            profile=profile,
                            active_prompt=active_prompt,
                            active_mode=active_mode,
                            result_error=result_error,
                        )
                        return False, active_prompt, active_mode, None
                return True, active_prompt, active_mode, result_error
            last_stdout_mono = time.monotonic()
            buffer.extend(chunk)
            while (nl := buffer.find(b"\n")) != -1:
                raw_line = bytes(buffer[:nl]).decode("utf-8", errors="replace")
                del buffer[: nl + 1]
                saw_result, stream_error = await self._apply_headless_raw_line(raw_line)
                if stream_error:
                    result_error = stream_error
                if saw_result:
                    await self._settle_headless_daemon_result(
                        profile=profile,
                        active_prompt=active_prompt,
                        active_mode=active_mode,
                        result_error=result_error,
                    )
                    result_error = None
                    next_turn = await self._park_and_dispatch_next_headless_turn(process)
                    if next_turn is None:
                        return False, active_prompt, active_mode, None
                    active_prompt, active_mode = next_turn
                    last_stdout_mono = time.monotonic()
                    post_exit_seen_mono = None

    async def _settle_headless_daemon_result(
        self,
        *,
        profile: Path,
        active_prompt: str,
        active_mode: MessageDeliveryMode,
        result_error: str | None,
    ) -> None:
        """Sync transcript and settle one completed/interrupted turn on the warm daemon."""
        await asyncio.to_thread(self.sync_headless_transcript, profile)
        async with self.changed:
            self._headless_turn_result_seq += 1
            was_completed_step = self.complete_step_requested
            was_preempted = self.headless_preempt_requested
            self.complete_step_requested = False
            self.headless_preempt_requested = False
            self.active_turn = None
            if was_preempted and self.pending_delivery is not None:
                self._requeue_preempted_unstarted_prompt(active_prompt, active_mode)
            if not was_completed_step and not was_preempted and not self.closed:
                if result_error:
                    self.failure = result_error
                elif self.pending_delivery is not None:
                    self.failure = "Claude Code exited before starting the turn."
            if self.failure is not None or (not self.has_ready_steers and not self.queue):
                self.workflow_turn = None
                self.awaiting_start_deadline = None
            self._sync_headless_steer_sentinel()
            self.changed.notify_all()

    async def _park_and_dispatch_next_headless_turn(
        self,
        process: asyncio.subprocess.Process,
    ) -> tuple[str, MessageDeliveryMode] | None:
        """Park the warm daemon purely event-driven (0 CPU, 0 polling) until next prompt or exit."""
        while True:
            self.sync_profile_reload_if_needed()
            if (
                self.closed
                or not self.headless_active
                or self.failure is not None
                or self.config_restart_pending
                or self.profile_reload_pending
                or process.returncode is not None
                or process.stdin is None
                or process.stdin.is_closing()
            ):
                _close_headless_stdin(process)
                return None

            next_prompt: str | None = None
            next_mode: MessageDeliveryMode = "queue"
            wait_needed = False
            async with self.changed:
                if self.closed or not self.headless_active or self.failure is not None:
                    _close_headless_stdin(process)
                    return None
                has_pending_steer = bool(self.steers) and not self.step_completed
                if self.queue or has_pending_steer:
                    next_mode = "queue" if self.queue else "steer"
                    next_prompt = self.begin_prompt(next_mode)
                    self._begin_headless_turn_state()
                else:
                    wait_needed = True

            if wait_needed:

                async def _wait_for_state_change() -> None:
                    async with self.changed:
                        if (
                            self.closed
                            or not self.headless_active
                            or self.failure is not None
                            or self.config_restart_pending
                            or self.profile_reload_pending
                            or self.queue
                            or (bool(self.steers) and not self.step_completed)
                        ):
                            return
                        await self.changed.wait()

                change_task = asyncio.create_task(_wait_for_state_change())
                exit_task = asyncio.create_task(process.wait())
                try:
                    await asyncio.wait(
                        (change_task, exit_task),
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    for task in (change_task, exit_task):
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(change_task, exit_task, return_exceptions=True)
                continue

            if next_prompt is not None:
                try:
                    await self._write_headless_line(
                        process,
                        _format_claude_stream_user_input(next_prompt),
                        timeout=self.HEADLESS_STDIN_WRITE_TIMEOUT_SECONDS,
                    )
                    return next_prompt, next_mode
                except (BrokenPipeError, ConnectionResetError, OSError, TimeoutError):
                    async with self.changed:
                        if next_mode == "queue":
                            self.queue.appendleft(next_prompt)
                        self.pending_delivery = None
                        self.awaiting_start_deadline = None
                        self.active_turn = None
                        self.workflow_turn = None
                        self.changed.notify_all()
                    _close_headless_stdin(process)
                    return None

    async def _apply_headless_raw_line(self, raw_line: str) -> tuple[bool, str | None]:
        """Decode one NDJSON line and return `(is_result_event, error_message)`."""
        stripped = raw_line.strip()
        if not stripped.startswith("{"):
            return False, None
        try:
            event = json.loads(stripped)
        except ValueError:
            return False, None
        if not isinstance(event, dict):
            return False, None
        is_result = event.get("type") == "result"
        return is_result, await self.apply_headless_stream_event(event)

    async def _accept_headless_turn_started(self) -> None:
        """Mark the pending turn prompt as accepted by the warm daemon once turn output starts."""
        if self.pending_delivery is None or self.headless_preempt_requested:
            return
        async with self.changed:
            if self.pending_delivery is not None and not self.headless_preempt_requested:
                self.accept_prompt()
                self.awaiting_start_deadline = None
                self.changed.notify_all()

    async def apply_headless_stream_event(self, event: dict[str, object]) -> str | None:
        """Update model selection, stream activity, compaction, and tool state; return `result` error."""
        kind = event.get("type")
        is_root_event = not event.get("parent_tool_use_id") and not event.get("parentToolUseID")
        if kind == "control_response":
            response = event.get("response")
            if isinstance(response, dict) and response.get("subtype") == "error":
                req_id = response.get("request_id")
                if isinstance(req_id, str) and req_id:
                    async with self.changed:
                        self._headless_control_error_ids.add(req_id)
                        self.changed.notify_all()
            return None
        if kind == "system":
            subtype = event.get("subtype")
            if subtype == "init" or subtype in (
                "hook_started",
                "hook_progress",
                "hook_response",
                "task_started",
            ):
                await self._accept_headless_turn_started()
            hook_event = str(event.get("hook_event") or event.get("hook_name") or "")
            if (
                subtype in ("pre_compact", "PreCompact", "compacting")
                or (subtype == "status" and event.get("status") == "compacting")
                or (subtype == "hook_started" and "PreCompact" in hook_event)
            ):
                self.headless_compacting = True
            elif (
                subtype in ("compact_boundary", "post_compact", "PostCompact")
                or (
                    subtype == "status" and event.get("status") is None and self.headless_compacting
                )
                or (subtype in ("hook_started", "hook_response") and "PostCompact" in hook_event)
            ):
                self.headless_compacting = False
                if subtype == "compact_boundary" and is_root_event:
                    self.notify_compaction_completed()
            if is_root_event and isinstance(model := event.get("model"), str) and model:
                self.record_model_selection(model, self.agent_config.effort)
            self.record_stream_activity(assistant_output=False)
        elif kind == "assistant":
            await self._accept_headless_turn_started()
            msg = event.get("message")
            if isinstance(msg, dict):
                if is_root_event and isinstance(model := msg.get("model"), str) and model:
                    prior = self.live_model_selection[0] if self.live_model_selection else ""
                    effective_model = (
                        f"{model.strip()}[1m]"
                        if "[1m]" in prior.lower()
                        and "[1m]" not in model.lower()
                        and same_claude_model_family(model, prior)
                        and normalize_model_slug(model) in CLAUDE_1M_OPT_IN_SLUGS
                        else model
                    )
                    self.record_model_selection(effective_model, self.agent_config.effort)
                if is_root_event and isinstance(usage := msg.get("usage"), dict):
                    prompt_tokens = (
                        int(usage.get("input_tokens") or 0)
                        + int(usage.get("cache_creation_input_tokens") or 0)
                        + int(usage.get("cache_read_input_tokens") or 0)
                    )
                    if prompt_tokens > 0:
                        self.notify_prompt_usage(prompt_tokens)
                content = msg.get("content")
                saw_tool = False
                sub_before = len(self.headless_subagent_tool_ids)
                if is_root_event and isinstance(content, list):
                    for idx, block in enumerate(content):
                        if isinstance(block, dict) and block.get("type") in (
                            "tool_use",
                            "server_tool_use",
                        ):
                            saw_tool = True
                            tool_id = str(block.get("id") or f"anon-{time.monotonic_ns()}-{idx}")
                            tool_name = str(block.get("name") or "") or None
                            if tool_id not in self.headless_in_flight_tool_ids:
                                self.record_tool_call(tool_name)
                            self.headless_in_flight_tool_ids.add(tool_id)
                            if tool_name in ("Task", "Agent"):
                                self.headless_subagent_tool_ids.add(tool_id)
                            if self.step_completed:
                                self.notify_post_completion_tool_call(
                                    tool_name=tool_name,
                                    tool_call_id=tool_id,
                                )
                if (
                    self.on_model_selection_changed is not None
                    and len(self.headless_subagent_tool_ids) != sub_before
                ):
                    self.on_model_selection_changed()
                if saw_tool or not is_root_event:
                    self.record_stream_activity(assistant_output=False)
                else:
                    self.record_stream_activity(assistant_output=True)
            else:
                self.record_stream_activity(assistant_output=is_root_event)
        elif kind == "user":
            await self._accept_headless_turn_started()
            if is_root_event:
                msg = event.get("message")
                content = msg.get("content") if isinstance(msg, dict) else None
                matched_any = False
                sub_before = len(self.headless_subagent_tool_ids)
                if isinstance(content, list):
                    for block in content:
                        if isinstance(block, dict) and block.get("type") in (
                            "tool_result",
                            "mcp_tool_result",
                        ):
                            matched_any = True
                            if tool_id := str(block.get("tool_use_id") or ""):
                                self.headless_in_flight_tool_ids.discard(tool_id)
                                self.headless_subagent_tool_ids.discard(tool_id)
                            elif self.headless_in_flight_tool_ids:
                                popped = self.headless_in_flight_tool_ids.pop()
                                self.headless_subagent_tool_ids.discard(popped)
                if not matched_any and self.headless_in_flight_tool_ids:
                    popped = self.headless_in_flight_tool_ids.pop()
                    self.headless_subagent_tool_ids.discard(popped)
                if (
                    self.on_model_selection_changed is not None
                    and len(self.headless_subagent_tool_ids) != sub_before
                ):
                    self.on_model_selection_changed()
            self.record_stream_activity(assistant_output=False)
        elif kind == "result":
            if not self.headless_preempt_requested and not self.complete_step_requested:
                await self._accept_headless_turn_started()
            self.headless_in_flight_tool_ids.clear()
            self.headless_compacting = False
            if self.headless_subagent_tool_ids:
                self.headless_subagent_tool_ids.clear()
                if self.on_model_selection_changed is not None:
                    self.on_model_selection_changed()
            self.record_stream_activity(assistant_output=True)
            if event.get("is_error") is True:
                return str(event.get("result") or "Claude Code headless turn returned an error.")
        return None

    def sync_headless_transcript(self, profile: Path) -> None:
        """Bind `<profile>/projects/*/<conversation_id>.jsonl` into workflow storage once written."""
        conv_id = self.conversation_id
        if conv_id is None:
            return
        member_base = self.get_agent_file_path("")
        owned = session_directory(member_base) / f"{conv_id}.jsonl"
        already_linked = False
        record = member_base.with_suffix(".session")
        if owned.is_file() and record.is_file():
            with suppress(OSError, ValueError):
                binding = json.loads(record.read_bytes())
                raw_link = binding.get("transcript_link") if isinstance(binding, dict) else None
                if isinstance(raw_link, str) and raw_link:
                    link_candidate = Path(raw_link)
                    already_linked = is_bound_claude_transcript(link_candidate, owned)
        if not already_linked:
            projects_root = profile / "projects"
            if projects_root.is_dir():
                for candidate in projects_root.glob(f"*/{conv_id}.jsonl"):
                    if candidate.is_file():
                        with suppress(OSError, ValueError):
                            bind_session_transcript(member_base, candidate)
                        break
        with suppress(OSError):
            self.snapshot_active_transcript(profile)

    async def stop_headless_turn(self) -> None:
        """Close stdin cleanly, cancel any active headless Claude daemon, and reap its tree."""
        task, self.headless_runner_task = self.headless_runner_task, None
        process, self.headless_process = self.headless_process, None
        job, self.headless_job = self.headless_job, None
        if process is not None:
            _close_headless_stdin(process)
        await stop_headless_runner(task, process, job)
        with suppress(OSError):
            self.headless_steer_sentinel.unlink(missing_ok=True)
        async with self.changed:
            self.headless_in_flight_tool_ids.clear()
            self.headless_subagent_tool_ids.clear()
            self.headless_compacting = False
            self._headless_control_error_ids.clear()
            if self.headless_active:
                self.queue.clear()
                self.pending_delivery = None
                self.awaiting_start_deadline = None
                self.active_turn = None
                self.workflow_turn = None
                self.changed.notify_all()

    def record_session_history(self, parsed: dict[str, object]) -> None:
        """Record materialized `parsed` session metadata in `.history-sessions` so usage stays monotonic."""
        session_id = parsed.get("id")
        if not (isinstance(session_id, str) and session_id.strip()):
            return
        owned_jsonl = (
            session_directory(self.get_agent_file_path("")) / f"{session_id.strip()}.jsonl"
        )
        if "transcript_link" not in parsed and not owned_jsonl.is_file():
            return
        append_unique_lines(
            self.get_agent_file_path(".history-sessions"),
            (json.dumps(parsed, separators=(",", ":")),),
        )

    async def archive_active_conversation(self) -> bool:
        """Archive `.session` while keeping prior `<uuid>.jsonl` transcripts for monotonic usage."""
        had_session = self.archive_active_session_file()
        if self.workspace_id is not None and (had_session or not self.dormant):
            self.prepare_dormant_identity(system_prompt=self.effective_system_prompt())
        return had_session

    def archive_active_session_file(self) -> bool:
        """Record active `.session` into `.history-sessions`, unlink `.session`, and clear ID."""
        session_file = self.get_agent_file_path(".session")
        had_session = session_file.is_file()
        if had_session:
            with suppress(OSError, ValueError):
                parsed = json.loads(session_file.read_text(encoding="utf-8"))
                if isinstance(parsed, dict) and parsed.get("id"):
                    self.record_session_history(parsed)
        session_file.unlink(missing_ok=True)
        self.conversation_id = None
        return had_session

    async def purge_unsettled_conversation_files(self) -> bool:
        """Delete a zero-progress Turn-1 `.session` binding without recording `.history-sessions`."""
        from loguru import logger

        from forersi.sessions.location import owns_native_harness_storage

        session_file = self.get_agent_file_path(".session")
        had_session = session_file.is_file()
        conv_id = self.native_session_id()
        candidate_links: list[Path] = []
        native_profiles: list[Path] = []
        if had_session:
            with suppress(OSError, ValueError):
                parsed = json.loads(session_file.read_text(encoding="utf-8"))
                if isinstance(parsed, dict):
                    raw_id = parsed.get("id")
                    if isinstance(raw_id, str) and raw_id.strip():
                        conv_id = raw_id.strip()
                    raw_link = parsed.get("transcript_link")
                    if isinstance(raw_link, str) and raw_link:
                        candidate_links.append(Path(raw_link))
                    raw_prev = parsed.get("previous_transcript_links")
                    if isinstance(raw_prev, list):
                        for item in raw_prev:
                            if isinstance(item, str) and item:
                                candidate_links.append(Path(item))
                    raw_prof = parsed.get("native_profile")
                    if isinstance(raw_prof, str) and raw_prof.strip():
                        native_profiles.append(Path(raw_prof.strip()).expanduser())
        if conv_id:
            owned_jsonl = session_directory(self.get_agent_file_path("")) / f"{conv_id}.jsonl"
            for link_path in candidate_links:
                remove_project_link(link_path, owned_jsonl)
            if owns_native_harness_storage(self.workflow_directory):
                active_prof = resolve_profile_config_dir(
                    "claude",
                    self.resolve_member_oauth_profile_id(),
                )
                if active_prof not in native_profiles:
                    native_profiles.append(active_prof)
                for prof_dir in native_profiles:
                    projects_root = prof_dir / "projects"
                    if not projects_root.is_dir():
                        continue
                    for unbound in projects_root.glob(f"*/{conv_id}.jsonl"):
                        try:
                            if unbound.is_symlink() or unbound.is_file():
                                unbound.unlink(missing_ok=True)
                        except OSError as error:
                            logger.debug(
                                "Failed to unlink unbound Claude transcript {}: {}", unbound, error
                            )
            owned_jsonl.unlink(missing_ok=True)
        session_file.unlink(missing_ok=True)
        self.conversation_id = None
        return had_session

    async def _preempt_active_turn(
        self,
        message: str,
        *,
        sender: str = "workflow",
    ) -> None:
        """Interrupt Claude's active headless turn via `control_request`/tree-kill (or TUI preempt) and inject `message`."""
        async with self.preempt_lock:
            if not self.headless_active:
                async with self.message_lock, self.changed:
                    if (
                        self.closed
                        or self.abort_in_progress
                        or self.dormant
                        or self.step_completed
                        or self.failure is not None
                        or not self.connected
                        or self.terminal_id is None
                        or (self.workflow_turn is None and not self.pending_delivery)
                    ):
                        raise RuntimeError(
                            "Claude Code member has no active TUI workflow turn to preempt."
                        )
                    self.enqueue_prompt(message, "steer", sender, preempt=True)
                    self.changed.notify_all()
                return
            process: asyncio.subprocess.Process | None = None
            job = None
            target_turn_id: str | None = None
            target_result_seq = 0
            async with self.message_lock, self.changed:
                if (
                    self.closed
                    or self.abort_in_progress
                    or self.dormant
                    or self.step_completed
                    or self.failure is not None
                    or (
                        self.workflow_turn is None
                        and self.pending_delivery is None
                        and not self.queue
                    )
                ):
                    raise RuntimeError(
                        "Claude Code member has no active headless workflow turn to preempt."
                    )
                self.enqueue_prompt(message, "steer", sender, preempt=True)
                self.coalesce_steers_for_preempt()
                if self.active_turn is not None:
                    self.headless_preempt_requested = True
                    if (
                        self.headless_process is not None
                        and self.headless_process.returncode is None
                    ):
                        process = self.headless_process
                        job = self.headless_job
                        target_turn_id = self.workflow_turn
                        target_result_seq = self._headless_turn_result_seq
                elif self.headless_runner_task is None or self.headless_runner_task.done():
                    self.pending_delivery = "steer"
                    self.awaiting_start_deadline = time.monotonic() + self.START_ACK_TIMEOUT_SECONDS
                    self.headless_runner_task = asyncio.create_task(self.run_headless_turn_loop())
                self._sync_headless_steer_sentinel()
                self.changed.notify_all()
            if process is not None:
                await self._interrupt_headless_turn(
                    process,
                    job,
                    target_turn_id=target_turn_id,
                    target_result_seq=target_result_seq,
                    annotate_tree_kill=True,
                )

    def stall_timeout_category(self) -> Literal["background", "tool", "idle"]:
        """Classify active Claude Code wait state for centralized headless stall monitoring."""
        if (
            self.headless_compacting
            or self.headless_in_flight_tool_ids
            or self.headless_subagent_tool_ids
        ):
            return "tool"
        return "idle"

    def _sync_headless_steer_sentinel(self) -> None:
        """Keep `<member>.steer-pending` synced with buffered headless advisory steers."""
        sentinel = self.headless_steer_sentinel
        should_exist = (
            self.headless_active
            and not self.closed
            and self.has_ready_steers
            and not self.headless_preempt_requested
            and not self.complete_step_requested
            and not self.has_preempt_steer()
        )
        if should_exist:
            with suppress(OSError):
                sentinel.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                sentinel.touch(exist_ok=True)
        else:
            with suppress(OSError):
                sentinel.unlink(missing_ok=True)

    def clear_steers(self) -> None:
        """Release buffered steers and remove the headless `PostToolUse` steer sentinel."""
        super().clear_steers()
        with suppress(OSError):
            self.headless_steer_sentinel.unlink(missing_ok=True)

    def remove_steers_matching(self, predicate: Callable[[Mapping[str, object]], bool]) -> int:
        """Remove matching buffered steers and keep the headless `PostToolUse` sentinel synced."""
        removed = super().remove_steers_matching(predicate)
        if removed:
            self._sync_headless_steer_sentinel()
        return removed

    def accept_prompt(self) -> None:
        """Commit the current handoff and keep the headless steer sentinel in sync."""
        super().accept_prompt()
        self._sync_headless_steer_sentinel()

    def notify_step_completed(self, *, exit_tool_name: str | None = None) -> None:
        """Mark step completion and remove any pending headless advisory steer sentinel."""
        super().notify_step_completed(exit_tool_name=exit_tool_name)
        self._sync_headless_steer_sentinel()

    async def abort_and_archive_turn(self, *, reason: str | None = None) -> bool:
        """Kill any hung Claude process tree out-of-band on turn timeout/abort and archive `.session` to history."""
        async with self.lifecycle, self.preempt_lock:
            had_in_flight_turn = (
                self.turn_in_progress
                or self.active_turn is not None
                or self.workflow_turn is not None
                or self.has_pending_prompt
            )
            profile_dir = resolve_profile_config_dir(
                "claude",
                self.resolve_member_oauth_profile_id(),
            )
            finalized = False
            async with self.changed:
                self.abort_in_progress = True
            try:
                if self.headless_active or self.headless_process is not None:
                    await self.stop_headless_turn()
                    with suppress(OSError):
                        await asyncio.to_thread(self.sync_headless_transcript, profile_dir)
                elif not self.dormant:
                    with suppress(OSError):
                        await asyncio.to_thread(self.snapshot_active_transcript, profile_dir)
                    await self.disconnect()
                    with suppress(OSError, subprocess.CalledProcessError, RuntimeError):
                        await super().stop_agent_runtime(fast=True)
                else:
                    with suppress(OSError):
                        await asyncio.to_thread(self.snapshot_active_transcript, profile_dir)
                async with self.message_lock:
                    had_session = self.archive_active_session_file()
                    await self.finalize_aborted_pane_and_permits()
                    finalized = True
                    return had_session
            finally:
                if not finalized:
                    async with self.message_lock:
                        await self.finalize_aborted_pane_and_permits()
                with suppress(OSError):
                    self.headless_steer_sentinel.unlink(missing_ok=True)
                clean_reason = reason.strip() if isinstance(reason, str) and reason.strip() else ""
                failure_msg = (
                    f"Claude Code workflow turn terminated ({clean_reason})."
                    if clean_reason
                    else "Claude Code workflow turn terminated by wall-clock turn timeout abort."
                )
                async with self.changed:
                    self.failure = failure_msg if had_in_flight_turn else None
                    self.active_turn = None
                    self.workflow_turn = None
                    self.pending_delivery = None
                    self.awaiting_start_deadline = None
                    self.abort_in_progress = False
                    self.changed.notify_all()

    def refresh_agent_config(self) -> None:
        """Rewrite `.instructions.md` (unless frozen on a saved session) and flag restart on drift."""
        super().refresh_agent_config()
        self.sync_profile_reload_if_needed()
        instructions = self.get_agent_file_path(".instructions.md")
        if (
            instructions.is_file()
            and not self.has_saved_conversation()
            and (prompt := self.effective_system_prompt()) is not None
        ):
            write_private_text(instructions, prompt)
        current_tools = tuple(tool.__name__ for tool in self.tools)
        current_context = self.agent_config.auto_compact_tokens
        if (
            self.launched_max_subagents != self.agent_config.max_subagents
            or self.launched_context_settings != current_context
            or self.launched_tool_names != current_tools
            or self.launched_skill_directories != self.skill_directories
        ):
            self.config_restart_pending = True

    def claude_add_dir_args(self) -> list[str]:
        """Return repeatable `--add-dir <dir>` arguments for all `accessible_directories()`."""
        args: list[str] = []
        for directory in self.accessible_directories():
            args.extend(["--add-dir", str(directory)])
        return args

    def launch_environment(self) -> dict[str, str | None]:
        """Return pane environment variables configuring MCP routing, timeout, and key isolation."""
        effective_max_subagents = (
            self.agent_config.max_subagents
            if self.agent_config.max_subagents is not None
            else AgentConfig.DEFAULT_MAX_SUBAGENTS
        )
        environment: dict[str, str | None] = {
            **harness_launch_environment_overrides(
                "claude",
                profile_id=self.resolve_member_oauth_profile_id(),
            ),
            **self.member_session_key_overrides(),
            "FORERSI_MCP_ADDRESS_FILE": str(self.mcp_address_file()),
            "FORERSI_PYTHON": sys.executable,
            "MCP_TOOL_TIMEOUT": str(LOOPBACK_MCP_TIMEOUT_SECONDS * 1000),
            **(
                {"CLAUDE_CODE_MAX_CONCURRENT_SUBAGENTS": str(effective_max_subagents)}
                if effective_max_subagents > 0
                else {}
            ),
        }
        return environment | self.profile_environment

    async def wait_for_dispatch_ready(self, agent: dict[str, object]) -> None:
        """Wait up to 30 seconds for the `turn_events` plugin to connect to `GET /inputs`.

        Called by `AgentRuntime.start()` after the terminal pane becomes ready.
        """
        try:
            async with asyncio.timeout(30), self.changed:
                await self.changed.wait_for(lambda: self.connected or self.failure is not None)
        except TimeoutError as error:
            raise RuntimeError(
                "Claude Code did not connect its ForeRSI turn plugin. Check the member terminal."
            ) from error
        if not self.connected:
            raise RuntimeError(self.failure)

    async def _deliver_message(
        self,
        message: str,
        delivery: DeliveryMode,
        *,
        sender: str = "workflow",
        claim_token: str | None = None,
    ) -> None:
        """Enqueue `message` on `self.steers` or `self.queue`, or preempt an active turn."""
        if delivery is DeliveryMode.STEER_PREEMPT:
            await self._preempt_active_turn(message, sender=sender)
            return
        mode: MessageDeliveryMode = "queue" if delivery is DeliveryMode.QUEUE else "steer"
        if mode == "queue":
            await self.ensure_turn_ready()
            self.last_prompt_accepted = False
        async with self.message_lock, self.changed:
            if self.closed or self.abort_in_progress:
                raise RuntimeError("Claude Code member is closed or aborting.")
            if mode == "queue" and self.dormant:
                raise RuntimeError("Claude Code member became dormant before dispatch.")
            if mode == "steer" and (
                self.dormant
                or self.step_completed
                or self.failure is not None
                or (self.workflow_turn is None and not self.pending_delivery)
            ):
                raise RuntimeError("Claude Code member has no active workflow turn to steer.")
            if not self.headless_active and (not self.connected or self.terminal_id is None):
                raise RuntimeError("Claude Code's input channel is not connected.")
            if mode == "queue":
                self.failure = None
            self.enqueue_prompt(message, mode, sender, claim_token=claim_token)
            if self.headless_active and (
                self.headless_runner_task is None or self.headless_runner_task.done()
            ):
                self.pending_delivery = mode
                self.awaiting_start_deadline = time.monotonic() + self.START_ACK_TIMEOUT_SECONDS
                self.headless_runner_task = asyncio.create_task(self.run_headless_turn_loop())
            self._sync_headless_steer_sentinel()
            self.changed.notify_all()

    @property
    def turn_active(self) -> bool:
        """Return whether an interactive or headless Claude turn is active or queued."""
        return self.turn_in_progress or self.active_turn is not None or self.has_pending_prompt

    @property
    def start_ack_remaining(self) -> float | None:
        """Time left for the current prompt to start, or None when no start is due."""
        if self.awaiting_start_deadline is None:
            return None
        return max(0.0, self.awaiting_start_deadline - time.monotonic())

    async def wait_for_settle(self) -> None:
        """Wait until all queued/steered prompts have started and `self.workflow_turn` completes.

        Called by `BaseAgent.wait_for_settle`. Enforces `START_ACK_TIMEOUT_SECONDS` while a
        streamed prompt awaits `turn.start` (`self.pending_delivery`) so paused plugin prompts raise
        a descriptive `RuntimeError` instead of stalling forever, while letting active workflow
        and manual operator turns run without a wall-clock deadline.
        """
        async with self.changed:
            while True:
                if self.abort_in_progress:
                    await self.changed.wait()
                    continue
                if self.failure is not None:
                    failure, self.failure = self.failure, None
                    raise RuntimeError(failure)
                if not self.connected and not self.headless_active:
                    raise RuntimeError("Claude Code's input channel closed.")
                if (
                    not self.has_ready_steers
                    and not self.has_pending_prompt
                    and self.workflow_turn is None
                ):
                    return
                remaining = self.start_ack_remaining
                if remaining == 0:
                    raise PromptStartTimeout(
                        "Claude Code did not start the workflow turn within "
                        f"{self.START_ACK_TIMEOUT_SECONDS:.0f}s; plugin input may be paused."
                    )
                try:
                    await asyncio.wait_for(self.changed.wait(), timeout=remaining)
                except TimeoutError:
                    continue

    def reset_step_completion(self) -> None:
        """Clear post-submission turn-completion flags before dispatching a new workflow turn."""
        super().reset_step_completion()
        self.complete_step_requested = False

    def is_operator_turn_busy(self) -> bool:
        """Return whether Claude Code is executing a workflow turn or manual operator turn."""
        return super().is_operator_turn_busy() or self.active_turn is not None

    async def wait_for_operator_turn(self) -> None:
        """Wait for any running manual operator turn in the interactive Claude Code pane to settle."""
        await super().wait_for_operator_turn()
        if self.dormant or self.headless_active:
            return
        async with self.changed:
            while not self.closed and self.workflow_turn is None and self.active_turn is not None:
                await self.changed.wait()

    async def interrupt_completed_turn(self, *, force: bool = False) -> None:
        """Interrupt the idle (or forced post-exit) workflow turn in place once step deliverables commit."""
        if self.headless_active:
            process: asyncio.subprocess.Process | None = None
            job = None
            target_turn_id: str | None = None
            target_result_seq = 0
            async with self.changed:
                if (
                    self.workflow_turn is not None
                    and not self.pending_delivery
                    and not self.headless_compacting
                    and (force or not self.headless_in_flight_tool_ids)
                ):
                    self.complete_step_requested = True
                    self._sync_headless_steer_sentinel()
                    if (
                        self.active_turn is not None
                        and self.headless_process is not None
                        and self.headless_process.returncode is None
                    ):
                        process = self.headless_process
                        job = self.headless_job
                        target_turn_id = self.workflow_turn
                        target_result_seq = self._headless_turn_result_seq
                    self.changed.notify_all()
            if process is not None:
                await self._interrupt_headless_turn(
                    process,
                    job,
                    target_turn_id=target_turn_id,
                    target_result_seq=target_result_seq,
                )
            return
        async with self.changed:
            if (
                self.connected
                and self.workflow_turn is not None
                and (force or not self.pending_delivery)
            ):
                self.complete_step_requested = True
                self.changed.notify_all()

    async def stop_agent_runtime(self, *, fast: bool = False) -> None:
        """Stop any headless runner, close `/inputs`, stop the TUI pane, and clear latched errors."""
        await self.stop_headless_turn()
        await self.disconnect()
        await super().stop_agent_runtime(fast=fast)
        self.failure = None

    @classmethod
    def has_saved_member(
        cls,
        workflow_directory: Path,
        workgroup_name: str,
        agent_name: str,
    ) -> bool:
        """Return whether this Claude member owns an active, stashed, or historical session binding."""
        base = cls.member_file_path(workflow_directory, workgroup_name, agent_name)
        with suppress(OSError):
            if (
                base.with_suffix(".session").is_file()
                or base.with_suffix(".history-sessions").is_file()
            ):
                return True
            parent = base.parent
            return parent.is_dir() and any(parent.glob(f"{base.name}.scope-*.session"))
        return False

    def has_saved_conversation(self) -> bool:
        """Return whether this Claude member currently has a materialized `<uuid>.jsonl` to `--resume`."""
        return bool(self.conversation_files())

    async def is_healthy(self) -> bool:
        """Return whether the pane or headless channel is live and no CLI flag or profile restart is pending."""
        if self.dormant:
            return await super().is_healthy()
        self.sync_profile_reload_if_needed()
        if self.config_restart_pending and not self.turn_active:
            return False
        return (
            self.start_ack_remaining != 0
            and (self.headless_active or self.connected)
            and await super().is_healthy()
        )

    def effective_auto_compact_tokens(self) -> int:
        """Return Claude Code's active auto-compaction token budget across aliases and overrides."""
        profile = resolve_profile_config_dir(
            "claude",
            self.resolve_member_oauth_profile_id(),
        ).resolve()
        return resolve_claude_effective_compact_tokens(
            profile,
            self.agent_working_directory,
            requested_model=self.agent_config.model,
            live_model=self.live_model_selection[0] if self.live_model_selection else None,
            auto_compact_tokens=self.agent_config.auto_compact_tokens,
            session_env_overrides=self.member_session_key_overrides(),
        )

    def native_session_id(self) -> str | None:
        """Return this member's Claude Code session UUID (live or persisted in `.session`)."""
        if self.conversation_id is None:
            record = self.get_agent_file_path(".session")
            if record.is_file():
                try:
                    parsed = json.loads(record.read_bytes())
                    raw = parsed.get("id") if isinstance(parsed, dict) else None
                    if isinstance(raw, str) and raw.strip():
                        self.conversation_id = str(UUID(raw.strip()))
                except (OSError, ValueError, TypeError):
                    pass
        return self.conversation_id

    def native_active_subagents(self) -> int:
        """Return the number of native Claude `Task`/`Agent` subagents currently running."""
        if self.closed or self.dormant:
            return 0
        if self.headless_active:
            return len(self.headless_subagent_tool_ids)
        return len({aid for aid, _ in self.interactive_subagent_turns if aid})

    def conversation_files(self) -> tuple[Path, ...]:
        """Return this member's workflow-owned `<conversation_id>.jsonl` transcript if present."""
        conv_id = self.native_session_id()
        if conv_id is None:
            return ()
        path = session_directory(self.get_agent_file_path("")) / f"{conv_id}.jsonl"
        return (path.resolve(),) if path.is_file() else ()

    @classmethod
    async def remove_workflow_storage(cls, workflow_directory: Path) -> None:
        """Unlink profile-level transcript links pointing into `workflow_directory`."""
        remove_claude_workflow_storage(workflow_directory, cls.harness_dir(workflow_directory))

    def snapshot_active_transcript(self, profile: Path | None = None) -> None:
        """Mirror only this member's active Claude session and its active subagents."""
        snapshot_claude_member_transcript(
            self.workflow_directory,
            self.harness_dir(self.workflow_directory),
            self.get_agent_file_path(""),
            conversation_id=self.conversation_id,
            profile=profile,
        )

    @classmethod
    def snapshot_portable_storage(cls, workflow_directory: Path) -> None:
        """Mirror unbound turn-1 headless transcripts and native subagent JSONLs into `workflow_directory`."""
        snapshot_claude_portable_storage(workflow_directory, cls.harness_dir(workflow_directory))

    @classmethod
    def reconcile_relocated_storage(cls, workflow_directory: Path) -> None:
        """Archive relocated `member-*.session` bindings whose native profile or transcript differs."""
        reconcile_claude_relocated_storage(workflow_directory, cls.harness_dir(workflow_directory))

    # -------------------------------------------------------------------------
    # Custom HTTP routes (`/inputs`, `/turn`) and MCP / auth helpers
    # -------------------------------------------------------------------------

    async def open_inputs(self, request: Request) -> Response:
        """Stream NDJSON `{mode, text}` prompts to this member's `turn_events` plugin.

        Mounted at `GET /inputs` on `self.tool_mcp`. Rejects duplicate connections with HTTP 409,
        binds a unique `stream_token` so a closing prior stream after `reconnect()` cannot clobber
        a newly attached stream, holds ordinary `"queue"` messages until `self.active_turn is None`
        (so manual foreground turns finish uninterrupted), and calls `disconnect(stream_token)` on
        exit.

        Stream delivery flow:
            `GET /inputs` --> bind `stream_token` (409 if already attached)
                --> wait for `!pending_delivery` & (`complete_step_requested` | `steers` | idle `queue`)
                --> emit NDJSON `{mode, text}` --> on EOF/cancel: `disconnect(stream_token)`
        """
        if self.active_input_stream is not None:
            return Response(status_code=409)
        stream_token = object()
        self.active_input_stream = stream_token

        def input_ready() -> bool:
            if self.active_input_stream is not stream_token:
                return True
            if self.pending_delivery is not None:
                return False
            return (
                self.complete_step_requested
                or (self.workflow_turn is not None and self.has_ready_steers)
                or (self.active_turn is None and (self.has_ready_steers or bool(self.queue)))
            )

        async def inputs() -> AsyncIterator[bytes]:
            try:
                async with self.changed:
                    self.changed.notify_all()
                while self.active_input_stream is stream_token:
                    async with self.changed:
                        await self.changed.wait_for(input_ready)
                        if self.active_input_stream is not stream_token:
                            return
                        if self.complete_step_requested:
                            self.complete_step_requested = False
                            if self.workflow_turn is None or self.has_ready_steers:
                                continue
                            line = json.dumps({"mode": "complete_step", "text": ""}) + "\n"
                        else:
                            preempting_active = (
                                self.workflow_turn is not None
                                and self.has_ready_steers
                                and self.has_preempt_steer()
                            )
                            if preempting_active:
                                self.coalesce_steers_for_preempt()
                                wire_mode = "preempt"
                                text = self.begin_prompt("steer")
                            elif self.has_ready_steers:
                                wire_mode = "preempt" if self.next_steer_is_preempt() else "steer"
                                text = self.begin_prompt("steer")
                            else:
                                wire_mode = "queue"
                                text = self.begin_prompt("queue")
                            # Non-preempt mid-turn `mode="steer"` appends to the active turn without
                            # triggering a new `event="start"` callback from `register.js`: accept
                            # immediately and NEVER arm the 30s `awaiting_start_deadline` (which
                            # would falsely kill healthy long-running tool turns).
                            if wire_mode == "steer" and self.active_turn is not None:
                                self.accept_prompt()
                                self.awaiting_start_deadline = None
                            else:
                                self.awaiting_start_deadline = (
                                    time.monotonic() + self.START_ACK_TIMEOUT_SECONDS
                                )
                            self.changed.notify_all()
                            line = json.dumps({"mode": wire_mode, "text": text}) + "\n"
                    yield line.encode()
            finally:
                await self.disconnect(stream_token)

        return StreamingResponse(inputs(), media_type="application/x-ndjson")

    async def on_turn_event(self, request: Request) -> Response:
        """Process native session, model, and turn notifications from the Claude mod.

        Mounted at `POST /turn` on `self.tool_mcp`. Distinguishes automated workflow turns
        (`event["workflow"] == True`) from manual operator turns typed directly into the TUI, so
        manual turns reserve `active_turn` without satisfying or failing `wait_for_settle()`.
        """
        event = await request.json()
        if event["session_id"] != self.conversation_id:
            return Response(status_code=409)
        kind = event.get("event")
        if kind == "model":
            model = event.get("model")
            previous_model, effort = self.model_selection()
            if self.live_model_selection is not None and model != previous_model:
                effort = None
            self.record_model_selection(model, effort)
            return Response(status_code=200)
        sub_before = self.native_active_subagents()
        async with self.changed:
            if kind == "session":
                bind_session_transcript(self.get_agent_file_path(""), Path(event["transcript"]))
            elif kind == "subagent_start":
                agent_id = str(event.get("agentId") or "")
                turn_id = str(event.get("turnId") or "turn")
                if agent_id:
                    self.interactive_subagent_turns.add((agent_id, turn_id))
            elif kind == "subagent_complete":
                agent_id = str(event.get("agentId") or "")
                turn_id = str(event.get("turnId") or "turn")
                self.interactive_subagent_turns.discard((agent_id, turn_id))
            elif kind == "start":
                self.active_turn = event["turnId"]
                if event["workflow"]:
                    self.workflow_turn = self.active_turn
                    self.accept_prompt()
                    self.awaiting_start_deadline = None
            elif kind == "complete":
                turn = event["turnId"]
                if self.active_turn == turn:
                    self.active_turn = None
                if self.workflow_turn == turn:
                    self.workflow_turn = None
                    self.complete_step_requested = False
                    if event["reason"] not in {"answer", "steered", "completed_step"}:
                        self.failure = f"Claude Code turn ended: {event['reason']}"
            elif kind == "tool_start":
                tool_name = str(event.get("toolName") or "") or None
                self.record_stream_activity(assistant_output=False)
                self.record_tool_call(tool_name)
                if self.step_completed:
                    self.notify_post_completion_tool_call(
                        tool_name=tool_name,
                        tool_call_id=str(event.get("toolUseId") or "") or None,
                    )
            elif kind == "compacted":
                self.notify_compaction_completed()
            elif kind == "failed":
                self.failure = event["error"]
                self.pending_delivery = None
                self.awaiting_start_deadline = None
                self.active_turn = None
                self.workflow_turn = None
                self.complete_step_requested = False
                self.interactive_subagent_turns.clear()
            self.changed.notify_all()
        if (
            self.on_model_selection_changed is not None
            and self.native_active_subagents() != sub_before
        ):
            self.on_model_selection_changed()
        if kind in ("subagent_complete", "complete", "failed"):
            with suppress(OSError):
                await asyncio.to_thread(self.snapshot_active_transcript)
        return Response(status_code=200)

    async def on_headless_steer(self, request: Request) -> Response:
        """Atomically drain ready headless advisory steers for Claude's `PostToolUse` hook."""
        _ = request
        async with self.changed:
            if (
                not self.headless_active
                or self.closed
                or not self.has_ready_steers
                or self.headless_preempt_requested
                or self.complete_step_requested
                or self.has_preempt_steer()
            ):
                self._sync_headless_steer_sentinel()
                return JSONResponse({})
            messages = [
                text.strip()
                for text in self.drain_unconsumed_steers()
                if isinstance(text, str) and text.strip()
            ]
            self._sync_headless_steer_sentinel()
            self.changed.notify_all()
        if not messages:
            return JSONResponse({})
        return JSONResponse(
            {
                "hookSpecificOutput": {
                    "hookEventName": "PostToolUse",
                    "additionalContext": "\n\n".join(messages),
                }
            }
        )

    async def disconnect(self, stream_token: object | None = None) -> None:
        """Detach the matching stream, preserve unsent steers, and wake all turn waiters.

        When `stream_token` is supplied by `open_inputs`, leaves state untouched if a newer
        reconnected stream has already replaced it.
        """
        had_subs = False
        async with self.changed:
            if stream_token is not None and self.active_input_stream is not stream_token:
                return
            had_subs = bool(self.interactive_subagent_turns)
            self.interactive_subagent_turns.clear()
            self.active_input_stream = None
            self.queue.clear()
            self.complete_step_requested = False
            self.pending_delivery = None
            self.awaiting_start_deadline = None
            self.active_turn = self.workflow_turn = None
            self.changed.notify_all()
        if had_subs and self.on_model_selection_changed is not None:
            self.on_model_selection_changed()

    def tool_mcp_args(self) -> list[str]:
        """Build `--mcp-config` for this member's loopback ForeRSI role tools."""
        if not self.tools:
            return []
        config = {
            "mcpServers": {
                "forersi": {
                    **self.tool_stdio_server(),
                    "timeout": LOOPBACK_MCP_TIMEOUT_SECONDS * 1000,
                }
            }
        }
        return [f"--mcp-config={json.dumps(config, ensure_ascii=False)}"]

    @classmethod
    async def is_authenticated(cls, executable: Path, environment: dict[str, str]) -> bool:
        """Return whether `claude auth status --json` reports `loggedIn: true`."""
        config_dir = (
            Path(environment["CLAUDE_CONFIG_DIR"]).expanduser()
            if environment.get("CLAUDE_CONFIG_DIR")
            else resolve_profile_config_dir("claude")
        )
        is_default = config_dir.resolve() == default_harness_config_dir("claude").resolve()
        has_path = any(key.upper() == "PATH" for key in environment)
        effective_environment = (
            environment
            if has_path
            else apply_harness_profile_environment(
                "claude",
                os.environ,
                profile_id="default" if is_default else SIGNED_OUT_PROFILE_ID,
            )
        )
        if "CLAUDE_CONFIG_DIR" in environment:
            effective_environment = {
                **effective_environment,
                "CLAUDE_CONFIG_DIR": environment["CLAUDE_CONFIG_DIR"],
            }

        async def probe() -> bool:
            returncode, stdout, _ = await run_auth_probe(
                [str(executable), "auth", "status", "--json"],
                environment=effective_environment,
            )
            if returncode != 0:
                return False
            start = stdout.find("{")
            end = stdout.rfind("}")
            if start == -1 or end == -1 or end < start:
                return False
            try:
                return json.loads(stdout[start : end + 1]).get("loggedIn") is True
            except json.JSONDecodeError:
                return False

        if any(effective_environment.get(key) for key in CLAUDE_SECRET_ENV_KEYS):
            return await probe()
        watched = (
            config_dir / "settings.json",
            config_dir / ".claude.json",
            config_dir / ".credentials.json",
            *([Path.home() / ".claude.json"] if is_default else []),
        )
        cache_key = "claude:default" if is_default else f"claude:{config_dir.name}"
        return await cached_account_auth_probe(cache_key, executable, watched, probe)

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
        """Resolve Claude Code's effective model locally from profile config without spawning a CLI."""
        _ = executable, timeout_seconds
        cwd = (context_scope_root or Path.cwd()).expanduser().resolve()
        _, _, effective_profile, key_overrides = resolve_ephemeral_subagent_auth(
            "claude",
            cwd=cwd,
            context_scope_root=context_scope_root,
            extra_directories=(),
            prompt="resolve_ephemeral_model",
            model=model,
            profile_id=None,
            session_dir=session_dir,
        )
        profile = resolve_profile_config_dir("claude", effective_profile).resolve()
        selected_model, _, _ = resolve_claude_launch_context(
            profile,
            cwd,
            requested_model=model,
            resuming_in_place=False,
            session_env_overrides=key_overrides,
        )
        if selected_model:
            return selected_model
        if model and model.strip():
            return model.strip()
        from forersi.agent_runtimes.claude_code.context_window import load_claude_context_settings

        settings, effective_env, _ = load_claude_context_settings(
            profile,
            cwd,
            session_env_overrides=key_overrides,
        )
        raw_default = (
            effective_env.get("ANTHROPIC_MODEL")
            or settings.get("model")
            or effective_env.get("ANTHROPIC_DEFAULT_MODEL")
        )
        return raw_default.strip() if isinstance(raw_default, str) and raw_default.strip() else None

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
        """Execute `claude -p --output-format stream-json --verbose --no-session-persistence`."""
        resolved_cwd = cwd.resolve()
        scope_root = (context_scope_root or resolved_cwd).expanduser().resolve()
        key_entry, _, effective_profile, key_overrides = resolve_ephemeral_subagent_auth(
            "claude",
            cwd=cwd,
            context_scope_root=context_scope_root,
            extra_directories=extra_directories,
            prompt=prompt,
            model=model,
            profile_id=profile_id,
            session_dir=session_dir,
        )
        profile = resolve_profile_config_dir("claude", effective_profile).resolve()
        selected_model, auto_compact_window, context_env = resolve_claude_launch_context(
            profile,
            resolved_cwd,
            requested_model=model,
            resuming_in_place=False,
            auto_compact_tokens=auto_compact_tokens,
            session_env_overrides=key_overrides,
        )
        writable = not read_only
        disallowed = ["EnterPlanMode", "ExitPlanMode", "AskUserQuestion", "Task", "Agent"]
        if read_only:
            disallowed.extend(["WebSearch", "WebFetch"])
        settings_payload = build_claude_isolated_settings_payload(
            profile,
            scope_root,
            writable=writable,
        )
        with agent_accessible_temp_dir(prefix="forersi-claude-sub-") as tmp_path:
            skill_plugin_dir: Path | None = None
            if skill_directories:
                from forersi.workflow_runtimes.knowledge.skills import (
                    ensure_claude_skill_plugin_dir,
                )

                skill_plugin_dir = ensure_claude_skill_plugin_dir(
                    skill_directories,
                    base_root=tmp_path / "skills-plugin",
                )
            extra_candidates = (
                (*extra_directories, skill_plugin_dir)
                if skill_plugin_dir is not None
                else tuple(extra_directories)
            )
            resolved_extra_dirs = tuple(
                Path(item).expanduser().resolve()
                for item in extra_candidates
                if Path(item).exists()
            )
            add_dir_args: list[str] = []
            for directory in dict.fromkeys(resolved_extra_dirs):
                add_dir_args.extend(["--add-dir", str(directory)])
            if skill_plugin_dir is not None:
                add_dir_args.extend(["--plugin-dir", str(skill_plugin_dir)])
            has_readable_targets = bool(
                resolved_extra_dirs
                or skill_plugin_dir is not None
                or (resolved_cwd.exists() and not is_isolated_session_cwd(resolved_cwd))
            )
            if read_only and not has_readable_targets:
                permission_flags: tuple[str, ...] = ("--permission-mode", "dontAsk", "--tools", "")
            else:
                permission_flags = role_tool_permission_flags(
                    "claude",
                    writable=writable,
                    allow_skills=skill_plugin_dir is not None,
                    extra_disallowed=disallowed,
                )
            effective_env = apply_harness_profile_environment(
                "claude",
                profile_id=effective_profile,
                extra_overrides={**context_env, **key_overrides},
            )
            use_bare = (
                key_entry is not None
                and bool(effective_env.get("ANTHROPIC_API_KEY", "").strip())
                and not effective_env.get("ANTHROPIC_AUTH_TOKEN", "").strip()
                and not skill_directories
            )
            launch_cmd = [
                str(executable),
                "-p",
                "--output-format",
                "stream-json",
                "--verbose",
                "--no-session-persistence",
                *(("--bare",) if use_bare else ()),
                *(("--max-budget-usd", f"{max_cost_usd:.6f}") if max_cost_usd is not None else ()),
                *permission_flags,
                *isolated_harness_cli_flags("claude"),
                *add_dir_args,
                *([] if skill_plugin_dir is not None else ["--disable-slash-commands"]),
            ]
            if selected_model is not None:
                launch_cmd.extend(["--model", selected_model])
            if auto_compact_window is not None:
                launch_cmd.extend(["--autocompact", str(auto_compact_window)])
            if effort is not None:
                launch_cmd.extend(["--effort", effort])
            if settings_payload:
                settings_file = tmp_path / "settings.json"
                write_private_text(
                    settings_file,
                    json.dumps(settings_payload, ensure_ascii=False) + "\n",
                )
                launch_cmd.extend(["--settings", str(settings_file.resolve())])
            stdout, stderr, code, timed_out = await run_headless_cli(
                launch_cmd,
                cwd=cwd,
                stdin_text=prompt,
                env=effective_env,
                timeout_seconds=timeout_seconds,
            )
        effective_fallback = selected_model or model
        parsed = parse_claude_ephemeral_json(stdout, fallback_model=effective_fallback)
        if parsed.budget_exceeded:
            return parsed
        if timed_out:
            return replace(parsed, timed_out=True)
        if parsed.error_message or code != 0:
            detail = (
                parsed.error_message or (stderr or stdout).strip()[-1200:] or f"exit status {code}"
            )
            raise EphemeralSubagentError(
                f"Ephemeral `claude -p` failed: {detail}",
                partial_result=parsed,
            )
        return parsed


_CLAUDE_SUBAGENT_READ_ONLY_HOOK_SCRIPT = (
    "import json,sys; "
    "raw=sys.stdin.read(); "
    "d=json.loads(raw) if raw.lstrip().startswith('{') else {}; "
    "isinstance(d,dict) and any(d.get(k) for k in "
    "('agent_id','agentId','is_subagent','isSubagent','subagent_type','agent_type')) "
    "and print(json.dumps({'hookSpecificOutput':{'hookEventName':'PreToolUse',"
    "'permissionDecision':'deny',"
    "'permissionDecisionReason':'Read-only seat subagents cannot execute mutating tool ' "
    "+ repr(str(d.get('tool_name') or d.get('toolName') or 'mutating tool')) + '.'}}))"
)


def _inject_claude_read_only_subagent_hook(settings_payload: dict[str, object]) -> None:
    """Inject a native `hooks.PreToolUse` gate denying mutating tools for subagents on read-only seats."""
    argv = [sys.executable, "-I", "-S", "-c", _CLAUDE_SUBAGENT_READ_ONLY_HOOK_SCRIPT]
    command = subprocess.list2cmdline(argv) if os.name == "nt" else shlex.join(argv)
    hook_entry: dict[str, object] = {
        "matcher": "Bash|Edit|Write|MultiEdit|NotebookEdit",
        "hooks": [{"type": "command", "command": command}],
    }
    raw_hooks = settings_payload.get("hooks")
    hooks: dict[str, object] = dict(raw_hooks) if isinstance(raw_hooks, dict) else {}
    existing = hooks.get("PreToolUse")
    pre_tool_use = list(existing) if isinstance(existing, list) else []
    pre_tool_use.append(hook_entry)
    hooks["PreToolUse"] = pre_tool_use
    settings_payload["hooks"] = hooks


_CLAUDE_HEADLESS_STEER_HOOK_SCRIPT = (
    "import json,os,sys;"
    "from urllib.parse import urlsplit;"
    "from urllib.request import ProxyHandler,Request,build_opener;"
    "exec("
    "'try:\\n'"
    "' raw=sys.stdin.read()\\n'"
    "' d=json.loads(raw) if raw.lstrip().startswith(chr(123)) else {}\\n'"
    "' sub=isinstance(d,dict) and any(d.get(k) for k in "
    "(\\'agent_id\\',\\'agentId\\',\\'is_subagent\\',\\'isSubagent\\',\\'subagent_type\\',\\'agent_type\\'))\\n'"
    "' p=os.environ.get(\\'FORERSI_MCP_ADDRESS_FILE\\',\\'\\').strip()\\n'"
    "' if not sub and p and os.path.isfile(p):\\n'"
    "'  with open(p,encoding=\\'utf-8\\') as fh: a=urlsplit(fh.read().strip())\\n'"
    "'  if a.scheme==\\'http\\' and a.hostname==\\'127.0.0.1\\' and a.port:\\n'"
    "'   u=f\\'http://127.0.0.1:{a.port}{a.path.rsplit(chr(47),1)[0]}/headless-steer\\'\\n'"
    "'   req=Request(u,data=b\\'{}\\',headers={\\'Content-Type\\':\\'application/json\\'},method=\\'POST\\')\\n'"
    "'   with build_opener(ProxyHandler({})).open(req,timeout=2.0) as resp: "
    "body=resp.read().decode(\\'utf-8\\',\\'replace\\').strip()\\n'"
    "'   if body.startswith(chr(123)): print(body)\\n'"
    "'except Exception: pass\\n'"
    ")"
)


def _inject_claude_headless_steer_hook(settings_payload: dict[str, object]) -> None:
    """Inject a zero-Python-fast-path `hooks.PostToolUse` hook for headless advisory steers."""
    argv = [sys.executable, "-I", "-S", "-c", _CLAUDE_HEADLESS_STEER_HOOK_SCRIPT]
    if os.name == "nt":
        py_cmd = subprocess.list2cmdline(argv)
        command = (
            'if "%FORERSI_CLAUDE_HEADLESS%"=="1" '
            'if not "%FORERSI_CLAUDE_STEER_SENTINEL%"=="" '
            'if exist "%FORERSI_CLAUDE_STEER_SENTINEL%" '
            f"{py_cmd}"
        )
    else:
        py_cmd = shlex.join(argv)
        command = (
            '[ "${FORERSI_CLAUDE_HEADLESS:-}" = "1" ] '
            '&& [ -n "${FORERSI_CLAUDE_STEER_SENTINEL:-}" ] '
            '&& [ -f "$FORERSI_CLAUDE_STEER_SENTINEL" ] '
            f"|| exit 0; exec {py_cmd}"
        )
    hook_entry: dict[str, object] = {
        "matcher": ".*",
        "hooks": [{"type": "command", "command": command}],
    }
    raw_hooks = settings_payload.get("hooks")
    hooks: dict[str, object] = dict(raw_hooks) if isinstance(raw_hooks, dict) else {}
    existing = hooks.get("PostToolUse")
    post_tool_use = list(existing) if isinstance(existing, list) else []
    post_tool_use.append(hook_entry)
    hooks["PostToolUse"] = post_tool_use
    settings_payload["hooks"] = hooks


def _valid_claude_model_name(raw: object) -> str | None:
    """Return a non-empty real Claude model name, filtering synthetic `<...>` placeholders."""
    if not isinstance(raw, str):
        return None
    cleaned = raw.strip()
    if not cleaned or (cleaned.startswith("<") and cleaned.endswith(">")):
        return None
    return cleaned


def parse_claude_ephemeral_json(
    stdout: str,
    *,
    fallback_model: str | None = None,
) -> EphemeralSubagentResult:
    """Extract text, model, deduplicated per-`message.id` tokens, cost, and error from Claude JSON/stream-json."""
    raw_text = stdout.strip()
    events = list(iter_jsonl_dicts(raw_text))
    if not events and raw_text.startswith("{"):
        with suppress(ValueError):
            loaded = json.loads(raw_text)
            if isinstance(loaded, dict):
                events = [loaded]
    if not events:
        return EphemeralSubagentResult(harness="claude", model=fallback_model, output=raw_text)

    detected_model = fallback_model
    # Deduplicate streaming assistant updates by `message.id` (taking per-field max so trailing
    # zero frames never overwrite earlier non-zero counts on timeout/crash).
    usage_by_msg_id: dict[str, tuple[int, int, int, int, int]] = {}
    assistant_texts: list[str] = []
    result_event: dict[str, object] | None = None
    last_error: str | None = None

    for idx, event in enumerate(events):
        event_type = event.get("type")
        if event_type == "system":
            if valid_model := _valid_claude_model_name(event.get("model")):
                detected_model = valid_model
        elif event_type == "assistant" and isinstance(msg := event.get("message"), dict):
            if valid_model := _valid_claude_model_name(msg.get("model")):
                detected_model = valid_model
            msg_id = str(msg.get("id") or event.get("uuid") or f"assistant-{idx}")
            if isinstance(msg_usage := msg.get("usage"), dict):
                prior = usage_by_msg_id.get(msg_id, (0, 0, 0, 0, 0))
                msg_cw, msg_cw_1h = extract_claude_cache_write_tokens(msg_usage)
                usage_by_msg_id[msg_id] = (
                    max(prior[0], max(0, int_field(msg_usage, "input_tokens"))),
                    max(prior[1], max(0, int_field(msg_usage, "cache_read_input_tokens"))),
                    max(prior[2], msg_cw),
                    max(prior[3], msg_cw_1h),
                    max(prior[4], max(0, int_field(msg_usage, "output_tokens"))),
                )
            content = msg.get("content")
            if isinstance(content, list):
                chunks = [
                    str(part.get("text") or "").strip()
                    for part in content
                    if isinstance(part, dict) and part.get("type") == "text"
                ]
                joined = "\n".join(c for c in chunks if c)
                if joined:
                    assistant_texts.append(joined)
            if event.get("is_error") is True or bool(event.get("error")):
                err_obj = event.get("error")
                if isinstance(err_obj, dict) and isinstance(err_obj.get("message"), str):
                    last_error = str(err_obj["message"]).strip()
                else:
                    last_error = (
                        str(
                            event.get("message") if isinstance(event.get("message"), str) else ""
                        ).strip()
                        or str(err_obj or "Claude assistant error").strip()
                    )
        elif event_type == "result" or ("result" in event and "is_error" in event):
            result_event = event
        elif event_type == "error" or event.get("is_error") is True or bool(event.get("error")):
            err_obj = event.get("error")
            if isinstance(err_obj, dict) and isinstance(err_obj.get("message"), str):
                last_error = str(err_obj["message"]).strip()
            else:
                last_error = str(
                    event.get("message") or event.get("result") or err_obj or "Claude stream error"
                ).strip()

    stream_in = sum(row[0] for row in usage_by_msg_id.values())
    stream_cr = sum(row[1] for row in usage_by_msg_id.values())
    stream_cw = sum(row[2] for row in usage_by_msg_id.values())
    stream_cw_1h = sum(row[3] for row in usage_by_msg_id.values())
    stream_out = sum(row[4] for row in usage_by_msg_id.values())

    provider_cost: float | None = None
    result_text = assistant_texts[-1] if assistant_texts else ""
    final_in, final_cr, final_cw, final_cw_1h, final_out = (
        stream_in,
        stream_cr,
        stream_cw,
        stream_cw_1h,
        stream_out,
    )
    model_usage: dict[str, object] | None = None
    num_turns = max(1, len(usage_by_msg_id))
    budget_exceeded = False

    if result_event is not None:
        if isinstance(raw_mu := result_event.get("modelUsage"), dict) and raw_mu:
            model_usage = raw_mu
            for candidate_model in model_usage:
                if valid_model := _valid_claude_model_name(candidate_model):
                    detected_model = valid_model
                    break
        elif valid_model := _valid_claude_model_name(result_event.get("model")):
            detected_model = valid_model

        if isinstance(res_usage := result_event.get("usage"), dict):
            res_in = max(0, int_field(res_usage, "input_tokens"))
            res_cr = max(0, int_field(res_usage, "cache_read_input_tokens"))
            res_cw, res_cw_1h = extract_claude_cache_write_tokens(res_usage)
            res_out = max(0, int_field(res_usage, "output_tokens"))
            if (res_in + res_cr + res_cw + res_out) >= (
                stream_in + stream_cr + stream_cw + stream_out
            ):
                final_in, final_cr, final_cw, final_cw_1h, final_out = (
                    res_in,
                    res_cr,
                    res_cw,
                    res_cw_1h,
                    res_out,
                )

        if isinstance(result_event.get("total_cost_usd"), (int, float)):
            candidate_cost = float_field(result_event, "total_cost_usd")
            if candidate_cost > 0.0:
                provider_cost = candidate_cost
        num_turns = max(1, int_field(result_event, "num_turns", num_turns))

        res_str = str(result_event.get("result") or "").strip()
        if res_str:
            result_text = res_str
        subtype = str(result_event.get("subtype") or "").strip()
        budget_exceeded = subtype.lower() == "error_max_budget_usd"
        if not budget_exceeded and (
            result_event.get("is_error") is True or subtype.startswith("error")
        ):
            raw_errors = result_event.get("errors")
            errors_joined = (
                "; ".join(str(item).strip() for item in raw_errors if str(item).strip())
                if isinstance(raw_errors, list)
                else ""
            )
            last_error = (
                errors_joined
                or res_str
                or str(result_event.get("error") or "").strip()
                or subtype
                or "Claude returned an error result"
            )

    total_input = final_in + final_cr + final_cw
    peak_input = (
        math.ceil(total_input / num_turns)
        if (num_turns > 1 and total_input > 0)
        else (total_input if total_input > 0 else None)
    )
    accumulated_cost: float | None = None
    is_priced = True
    if provider_cost is None and (total_input + final_out) > 0:
        if model_usage:
            cost_sum = 0.0
            all_priced = True
            has_any = False
            for m_name, m_entry in model_usage.items():
                if not isinstance(m_name, str) or not isinstance(m_entry, dict):
                    continue
                m_cost = float_field(m_entry, "costUSD")
                m_in = max(0, int_field(m_entry, "inputTokens"))
                m_cr = max(0, int_field(m_entry, "cacheReadInputTokens"))
                m_cw = max(0, int_field(m_entry, "cacheCreationInputTokens"))
                m_out = max(0, int_field(m_entry, "outputTokens"))
                m_total_in = m_in + m_cr + m_cw
                if m_total_in + m_out <= 0 and m_cost <= 0.0:
                    continue
                has_any = True
                if m_cost > 0.0:
                    cost_sum += m_cost
                    continue
                m_cw_1h = (
                    round(final_cw_1h * (m_cw / final_cw))
                    if (final_cw > 0 and final_cw_1h > 0)
                    else 0
                )
                m_peak = math.ceil(m_total_in / num_turns) if num_turns > 1 else m_total_in
                est_c, est_ok = estimate_call_cost(
                    m_name,
                    input_tokens=m_in,
                    cache_read_tokens=m_cr,
                    cache_write_tokens=m_cw,
                    cache_write_1h_tokens=m_cw_1h,
                    output_tokens=m_out,
                    peak_input_tokens=m_peak,
                )
                cost_sum += est_c
                if not est_ok:
                    all_priced = False
            if has_any:
                accumulated_cost = cost_sum
                is_priced = all_priced
        if accumulated_cost is None:
            est_c, est_ok = estimate_call_cost(
                detected_model,
                input_tokens=final_in,
                cache_read_tokens=final_cr,
                cache_write_tokens=final_cw,
                cache_write_1h_tokens=final_cw_1h,
                output_tokens=final_out,
                peak_input_tokens=peak_input,
            )
            accumulated_cost = est_c
            is_priced = est_ok

    return EphemeralSubagentResult(
        harness="claude",
        model=detected_model,
        output=result_text,
        input_tokens=final_in,
        cache_read_tokens=final_cr,
        cache_write_tokens=final_cw,
        cache_write_1h_tokens=final_cw_1h,
        output_tokens=final_out,
        provider_cost_usd=provider_cost,
        completed_rounds=num_turns,
        budget_exceeded=budget_exceeded,
        accumulated_cost_usd=accumulated_cost,
        is_priced=is_priced,
        peak_input_tokens=peak_input,
        error_message=last_error,
    )


def _format_claude_stream_user_input(prompt: str) -> str:
    """Format one user turn as a single NDJSON line for `claude --input-format stream-json`."""
    return json.dumps(
        {"type": "user", "message": {"role": "user", "content": prompt}},
        ensure_ascii=False,
    )


def _format_claude_control_interrupt(request_id: str) -> str:
    """Format a native `control_request` (`interrupt`) line for `claude --input-format stream-json`."""
    return json.dumps(
        {
            "type": "control_request",
            "request_id": request_id,
            "request": {"subtype": "interrupt"},
        },
        ensure_ascii=False,
    )


def _close_headless_stdin(process: asyncio.subprocess.Process) -> None:
    """Close `process.stdin` idempotently so persistent `claude --input-format stream-json` exits cleanly."""
    if process.stdin is None:
        return
    with suppress(OSError):
        if not process.stdin.is_closing():
            process.stdin.close()
