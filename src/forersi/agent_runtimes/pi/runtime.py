# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Native Pi CLI runtime adapter driving headless turns over `pi --mode rpc` stdio JSONL."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import time
from collections import deque
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any, Literal
from uuid import uuid4

from starlette.requests import ClientDisconnect, Request
from starlette.responses import Response

from forersi.agent_runtimes.account_profiles import (
    PI_AMBIENT_KEY_ENV_VARS,
    CredentialMode,
    adapt_pi_google_model_provider,
    apply_harness_profile_environment,
    default_harness_config_dir,
    describe_session_auth,
    harness_launch_environment_overrides,
    has_explicit_env_credentials,
    has_local_pi_credentials,
    ordered_session_oauth_profiles_for_auth,
    session_key_launch_overrides,
)
from forersi.agent_runtimes.authentication import (
    run_auth_probe,
    run_interactive_login,
)
from forersi.agent_runtimes.base_runtime import (
    AgentRuntime,
    DeliveryMode,
    MessageDeliveryMode,
    append_preempt_process_recovery_notice,
    resolve_ephemeral_subagent_auth,
)
from forersi.agent_runtimes.ephemeral import (
    DEFAULT_EPHEMERAL_TIMEOUT_SECONDS,
    EphemeralSubagentError,
    EphemeralSubagentResult,
    iter_ndjson_objects,
    run_headless_cli,
    spawn_headless_tree,
    terminate_ephemeral_tree,
    unpriced_budget_model_error,
)
from forersi.agent_runtimes.installation import find_installed_cli, get_or_install_cli
from forersi.agent_runtimes.isolation import (
    build_isolated_harness_env,
    isolated_harness_cli_flags,
)
from forersi.agent_runtimes.pi.ephemeral import PiEphemeralStreamAccumulator
from forersi.agent_runtimes.pi.usage import resolve_active_pi_transcript
from forersi.agent_runtimes.tools.tool_mcp import AgentTool, ToolMcpHost
from forersi.agent_runtimes.usage.pricing import int_field, load_pricing_overrides
from forersi.config import AgentConfig, ReasoningEffort
from forersi.sessions.location import CONTEXT_SCOPE_ROOT_ENV
from forersi.utils.paths import replace_path, stage_runtime_asset, write_private_text
from forersi.utils.process import read_stream_line, terminate_process_tree
from forersi.utils.terminal import send_terminal_agent_keys, submit_terminal_agent_prompt

if TYPE_CHECKING:
    from forersi.agent_runtimes.lifecycle.windows_job import WindowsProcessJob

__all__ = [
    "PI_AMBIENT_KEY_ENV_VARS",
    "PiAgentRuntime",
    "has_local_pi_credentials",
]

_RPC_BLOCKING_UI_METHODS: frozenset[str] = frozenset({"select", "confirm", "input", "editor"})


class PiAgentRuntime(AgentRuntime):
    """Run one workflow member via native `pi --mode rpc` stdio (headless) or Pi TUI pane.

    Headless background members speak Pi's native NDJSON RPC protocol directly over `stdin`/`stdout`
    (`get_state`, `prompt`, `steer`, `abort`, `new_session`) with zero local HTTP server or bearer
    token files. Interactive entry panes load `herdr-agent-state.ts` and deliver prompts via
    `forersi-terminal`. Both modes load `context_window.ts` (scoping `AGENTS.md`/`CLAUDE.md` to
    `FORERSI_CONTEXT_SCOPE_ROOT` and tuning auto-compaction) and `tool_mcp.ts` (binding ForeRSI
    role tools via `.mcp-url`).

    Headless RPC turn lifecycle:
        open_headless_turn()
            --> spawn `pi --mode rpc` (`stdin=PIPE`, `stdout=PIPE`)
            --> start `_read_rpc_events()` background reader --> RPC `get_state`
        send_message(text, mode)
            +-- QUEUE          --> RPC `prompt(message, streamingBehavior="followUp")`
            +-- STEER_ADVISORY --> RPC `steer(message)`
            +-- STEER_PREEMPT  --> RPC `abort` --> await `agent_settled` --> RPC `prompt(message)`
        wait_for_settle()
            --> wait on `_rpc_changed` until `agent_settled` advances `_settled_seq`
        try_reset_conversation_in_place()
            --> archive active `.jsonl` --> RPC `new_session` + `get_state` (zero process restart)
    """

    harness_name = "pi"
    supports_ephemeral_subagent = True
    supports_ephemeral_budget = True
    readiness_timeout_seconds = 30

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
        """Initialize member storage paths and native RPC stream state."""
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
        self.pending_settled_seq: int | None = None
        self.session_id: str | None = None
        self.live_auto_compact_tokens: int | None = None
        self.launched_auto_compact_tokens: int = agent_config.auto_compact_tokens
        self.launched_max_subagents: int | None = agent_config.max_subagents
        self.launched_system_prompt: str | None = None
        self.launched_skill_directories: tuple[Path, ...] = ()
        self._launched_playwright_mcp_url: str | None = None
        self.headless_process: asyncio.subprocess.Process | None = None
        self.headless_job: WindowsProcessJob | None = None
        self._rpc_reader_task: asyncio.Task[None] | None = None
        self._rpc_stderr_task: asyncio.Task[None] | None = None
        self._rpc_stderr_lines: deque[str] = deque(maxlen=64)
        self._rpc_write_lock = asyncio.Lock()
        self._rpc_changed = asyncio.Condition()
        self._rpc_pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._rpc_seq: int = 0
        self._rpc_generation: int = 0
        self._rpc_eof: bool = False
        self._settled_seq: int = 0
        self._settled_aborted: bool = False
        self._settled_error: str | None = None
        self._last_run_error: str | None = None
        self._input_required: str | None = None
        self._completed_step_abort: bool = False
        self._preempt_abort: bool = False
        self._in_flight_tool_ids: set[str] = set()
        self._tui_turn_active: bool = False
        self._tui_turn_baseline_offset: int = 0
        self.preempt_restart_event: asyncio.Event | None = None
        self.abort_in_progress = False
        self.abort_done_event = asyncio.Event()
        self.abort_done_event.set()
        self.aborted_in_flight = False
        self._abort_reason: str | None = None
        self.remote_compacting = False
        self.remote_idle = True
        self._in_flight_subagent_tool_ids: set[str] = set()
        self.tool_mcp.custom_route("/model", methods=["POST"])(self.on_model_event)
        self.session_directory = self.get_agent_file_path("").resolve()
        self._active_session_file: Path | None = None
        self.subagent_session_directory = (
            self.harness_directory / "subagents" / self.session_directory.name
        ).resolve()

    # -------------------------------------------------------------------------
    # Pre-session CLI installation and interactive authentication
    # -------------------------------------------------------------------------

    @classmethod
    async def ensure_installed(cls) -> Path:
        """Locate the `pi` launcher on `PATH` or under `~/.pi/agent/bin`, installing if absent."""
        return await get_or_install_cli(
            cls.harness_name,
            default_harness_config_dir("pi") / "bin" / ("pi.cmd" if os.name == "nt" else "pi"),
            "https://pi.dev/install.ps1" if os.name == "nt" else "https://pi.dev/install.sh",
        )

    @classmethod
    async def _check_session_oauth_credentials(
        cls,
        executable: Path,
        *,
        model: str | None,
        session_dir: Path | None,
    ) -> tuple[bool, str | None]:
        auth_mode = describe_session_auth("pi", session_dir, default_model=model).mode
        extra = session_key_launch_overrides("pi", session_dir, entry=None, auth_mode=auth_mode)
        ordered, restricted = await asyncio.to_thread(
            ordered_session_oauth_profiles_for_auth,
            "pi",
            session_dir,
            model=model,
        )
        env_mode = "oauth" if auth_mode == "oauth" else "default"
        if ordered:
            last_provider: str | None = None
            for candidate in ordered:
                cand_mode = (
                    "oauth"
                    if (auth_mode == "oauth" or candidate.profile_id != "default")
                    else "default"
                )
                env = apply_harness_profile_environment(
                    "pi",
                    extra_overrides=extra,
                    profile_id=candidate.profile_id,
                    isolation_mode=cand_mode,
                )
                ready, provider = await cls.check_credentials(
                    executable, model=model, environment=env
                )
                if ready:
                    return (True, provider)
                if provider is not None:
                    last_provider = provider
            return (False, last_provider)
        if restricted:
            return (False, None)
        environment = apply_harness_profile_environment(
            "pi",
            extra_overrides=extra,
            isolation_mode=env_mode,
        )
        return await cls.check_credentials(executable, model=model, environment=environment)

    @classmethod
    async def ensure_authenticated(
        cls,
        executable: Path,
        *,
        model: str | None = None,
        session_dir: Path | None = None,
    ) -> None:
        """Verify Pi provider credentials across the session pool and launch Pi's selector if missing."""
        detected_provider: list[str | None] = [None]

        async def _probe(exe: Path) -> bool:
            ready, detected_provider[0] = await cls._check_session_oauth_credentials(
                exe,
                model=model,
                session_dir=session_dir,
            )
            return ready

        await cls._ensure_session_or_interactive_auth(
            executable,
            _probe,
            harness_key="pi",
            model=model,
            session_dir=session_dir,
            sign_in_fn=lambda env: cls.interactive_sign_in(
                executable,
                environment=env,
                model=model,
                provider=detected_provider[0],
            ),
        )

    @classmethod
    async def interactive_sign_in(
        cls,
        executable: Path,
        *,
        environment: dict[str, str],
        model: str | None = None,
        provider: str | None = None,
        direct_provider_login: bool = False,
    ) -> bool:
        """Open Pi's `login.ts` provider picker (or direct `pi auth login`) inside `environment`."""
        if direct_provider_login and provider is not None:
            if (
                await run_interactive_login(
                    [str(executable), "auth", "login", provider],
                    environment=environment,
                )
                != 0
            ):
                return False
            check_target = f"{provider}/{model}" if model and "/" not in model else model
            if check_target is not None:
                ready, _ = await cls.check_credentials(
                    executable, model=check_target, environment=environment
                )
                return ready
            _, stdout, _ = await run_auth_probe(
                [
                    str(executable),
                    "auth",
                    "check",
                    "--provider",
                    provider,
                    "--no-refresh",
                    "--json",
                ],
                environment={**environment, "PI_OFFLINE": "1"},
            )
            with suppress(json.JSONDecodeError):
                return json.loads(stdout).get("status") == "ready"
            return False

        with TemporaryDirectory(prefix="forersi-pi-login-") as directory:
            choice_file = Path(directory) / "choice.json"
            selector_command = [
                str(executable),
                "--offline",
                "--no-session",
                "--no-approve",
                "--no-tools",
                "--no-context-files",
                *isolated_harness_cli_flags("pi"),
                "--extension",
                str(stage_runtime_asset(Path(__file__).resolve().with_name("login.ts"), "pi")),
                "--forersi-login-output",
                str(choice_file),
            ]
            if provider is not None:
                selector_command.extend(["--forersi-login-provider", provider])
            if await run_interactive_login(selector_command, environment=environment) != 0:
                return False
            if not choice_file.is_file():
                if provider is not None:
                    await run_interactive_login(
                        [str(executable), "auth", "login", provider],
                        environment=environment,
                    )
                return False
            choice = json.loads(choice_file.read_bytes())

        login_command = [str(executable), "auth", "login", str(choice["provider"])]
        if choice.get("api_key"):
            login_command.append("--api-key")
        if await run_interactive_login(login_command, environment=environment) != 0:
            return False
        ready, _ = await cls.check_credentials(executable, model=model, environment=environment)
        return ready

    @classmethod
    async def can_open_standby(
        cls,
        *,
        model: str | None = None,
        session_dir: Path | None = None,
    ) -> bool:
        """Return non-interactively whether `pi` is installed and has configured credentials."""
        executable = find_installed_cli(
            cls.harness_name,
            default_harness_config_dir("pi") / "bin" / ("pi.cmd" if os.name == "nt" else "pi"),
        )

        async def _probe(exe: Path) -> bool:
            ready, _ = await cls._check_session_oauth_credentials(
                exe,
                model=model,
                session_dir=session_dir,
            )
            return ready

        return await cls._can_open_session_standby(
            executable,
            _probe,
            model=model,
            session_dir=session_dir,
        )

    # -------------------------------------------------------------------------
    # Core member lifecycle (launch command, native RPC stdio, prompt dispatch)
    # -------------------------------------------------------------------------

    def _resolve_pi_isolation_mode(self, profile_id: str | None) -> str:
        """Return explicit `'oauth' | 'api_key' | 'ambient'` mode (never `'default'` in OAuth mode)."""
        return _pi_isolation_mode(
            auth_mode=self.session_auth_mode(),
            has_key_entry=(self.resolve_member_api_key_entry() is not None),
            profile_id=profile_id,
        )

    def build_launch_command(
        self,
        executable: Path,
        *,
        system_prompt: str | None = None,
        headless: bool = False,
    ) -> list[str]:
        """Build the replayable `pi` command loading scoped context, MCP tools, and RPC/TUI mode."""
        self.harness_directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        integrations = Path(__file__).resolve().parent
        context_extension = stage_runtime_asset(integrations / "context_window.ts", "pi")
        self.launched_auto_compact_tokens = self.agent_config.auto_compact_tokens
        self.launched_max_subagents = self.agent_config.max_subagents
        self.launched_system_prompt = system_prompt
        self.launched_skill_directories = self.skill_directories
        excluded_tools = [
            "ask_question",
            "ask_user",
            "ask_user_question",
            "question",
            "questionnaire",
            "request_user_input",
            "enter_plan_mode",
            "exit_plan_mode",
        ]
        if self.agent_config.max_subagents == 0:
            excluded_tools.append("subagent")
        if self.subagent_read_only:
            tool_flags = ["--tools", "read,grep,find,ls"]
        else:
            tool_flags = ["--exclude-tools", ",".join(excluded_tools)]
        launch_arguments = [
            "--name",
            self.session_display_name,
            *tool_flags,
            "--extension",
            str(context_extension),
            "--forersi-auto-compact-tokens",
            str(self.agent_config.auto_compact_tokens),
        ]
        if self.agent_config.max_subagents != 0:
            subagent_extension = stage_runtime_asset(integrations / "subagent_ext.ts", "pi")
            launch_arguments.extend(["--extension", str(subagent_extension)])
        member_profile_id = self.resolve_member_oauth_profile_id()
        effective_env = apply_harness_profile_environment(
            "pi",
            profile_id=member_profile_id,
            extra_overrides=self.launch_environment(),
            isolation_mode=self._resolve_pi_isolation_mode(member_profile_id),
        )
        if headless:
            launch_arguments.extend(["--mode", "rpc"])
        else:
            hook = stage_runtime_asset(integrations / "herdr-agent-state.ts", "pi")
            launch_arguments.extend(["--extension", str(hook)])

        launch_arguments.extend(
            [
                "--session-dir",
                str(self.session_directory),
                "--session",
                str(self.record_file),
                *isolated_harness_cli_flags("pi"),
            ]
        )
        for skill_dir in dict.fromkeys(self.skill_directories):
            if skill_dir.is_dir():
                launch_arguments.extend(["--skill", str(skill_dir)])
        effective_model = adapt_pi_google_model_provider(
            self.agent_config.model,
            environment=effective_env,
        )
        if effective_model is not None:
            launch_arguments.extend(["--model", effective_model])
        if self.agent_config.effort is not None:
            launch_arguments.extend(["--thinking", self.agent_config.effort])
        instructions = self._write_instructions_unless_frozen(system_prompt)
        if instructions.is_file():
            launch_arguments.extend(["--append-system-prompt", str(instructions)])
        self.acknowledge_profile_reload()
        return [str(executable), *launch_arguments, *self.tool_mcp_args()]

    def has_live_headless_process(self) -> bool:
        """Return whether the native `pi --mode rpc` stdio daemon is live and readable."""
        return (
            self.headless_process is not None
            and self.headless_process.returncode is None
            and not self._rpc_eof
        )

    async def open_headless_turn(self) -> bool:
        """Start a PTY-less native `pi --mode rpc` stdio daemon directly without HTTP IPC."""
        if self.has_live_headless_process():
            return True
        await self.stop_headless_process()
        executable = await self.ensure_installed()
        self.prepare_dormant_identity(system_prompt=self.effective_system_prompt())
        command = self.build_launch_command(
            executable,
            system_prompt=self.effective_system_prompt(),
            headless=True,
        )
        member_profile_id = self.resolve_member_oauth_profile_id()
        environment = apply_harness_profile_environment(
            "pi",
            profile_id=member_profile_id,
            extra_overrides=self.launch_environment(),
            isolation_mode=self._resolve_pi_isolation_mode(member_profile_id),
        )
        self._launched_playwright_mcp_url = environment.get("FORERSI_PLAYWRIGHT_MCP_URL") or None
        self._reset_rpc_runtime_state()
        process, job = await spawn_headless_tree(
            command,
            cwd=self.agent_working_directory,
            env=environment,
            stdin_mode=asyncio.subprocess.PIPE,
            stdout_mode=asyncio.subprocess.PIPE,
            stderr_mode=asyncio.subprocess.PIPE,
        )
        self.headless_process = process
        self.headless_job = job
        self._rpc_generation += 1
        self._rpc_stderr_lines.clear()
        self._rpc_stderr_task = asyncio.create_task(self._drain_rpc_stderr(process))
        self._rpc_reader_task = asyncio.create_task(self._read_rpc_events(process))
        try:
            state = await self._rpc_request("get_state", timeout=self.readiness_timeout_seconds)
            self._sync_rpc_state(state)
            return True
        except BaseException:
            await self.stop_headless_process()
            raise

    async def release_headless_for_pane_attach(self) -> None:
        """Shut down the headless `pi --mode rpc` stdio daemon cleanly before interactive PTY attach."""
        await self.stop_headless_process()

    async def stop_headless_process(self) -> None:
        """Flush stdin, stop the RPC reader, and reap any running `pi --mode rpc` process tree."""
        reader, self._rpc_reader_task = self._rpc_reader_task, None
        stderr_task, self._rpc_stderr_task = self._rpc_stderr_task, None
        process, self.headless_process = self.headless_process, None
        job, self.headless_job = self.headless_job, None
        self._rpc_eof = True
        self._fail_pending_rpc_futures("Headless Pi RPC daemon stopped.")
        if process is not None:
            if process.stdin is not None:
                with suppress(OSError):
                    process.stdin.close()
            await terminate_process_tree(process, timeout=0.5, job=job)
        elif job is not None:
            with suppress(OSError):
                job.close()
        for task in (reader, stderr_task):
            if task is not None:
                if not task.done():
                    task.cancel()
                with suppress(asyncio.CancelledError, OSError):
                    await task
        self._in_flight_tool_ids.clear()
        self._in_flight_subagent_tool_ids.clear()
        self.remote_compacting = False
        self.remote_idle = True
        self._launched_playwright_mcp_url = None
        async with self._rpc_changed:
            self._rpc_changed.notify_all()

    def prepare_dormant_identity(self, *, system_prompt: str | None) -> None:
        """Persist `.instructions.md` (unless frozen) and session directory before dormant mount."""
        self.harness_directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.session_directory.mkdir(parents=True, mode=0o700, exist_ok=True)
        self._write_instructions_unless_frozen(system_prompt)

    async def try_reset_conversation_in_place(self) -> bool | None:
        """Issue native `new_session` on the warm `pi --mode rpc` daemon, then archive prior `.jsonl`."""
        if not self.has_live_headless_process() or self.turn_active:
            return None
        if self.allow_playwright_mcp and (
            not self._launched_playwright_mcp_url
            or self._launched_playwright_mcp_url != self.playwright_mcp_url
        ):
            return None
        old_active = self._active_session_file.resolve() if self._active_session_file else None
        prior_files = self._active_session_candidates()
        # Clear per-session compaction watermark and transient RPC state BEFORE `new_session`.
        self.live_auto_compact_tokens = None
        self.pending_settled_seq = None
        self._settled_aborted = False
        self._settled_error = None
        self._last_run_error = None
        self._input_required = None
        self._completed_step_abort = False
        self._preempt_abort = False
        self._in_flight_tool_ids.clear()
        self._in_flight_subagent_tool_ids.clear()
        self.remote_compacting = False
        try:
            resp = await self._rpc_request("new_session", timeout=self.readiness_timeout_seconds)
            if isinstance(resp, dict) and resp.get("cancelled") is True:
                return None
            state = await self._rpc_request("get_state", timeout=self.readiness_timeout_seconds)
            self._sync_rpc_state(state)
            new_active = self._active_session_file.resolve() if self._active_session_file else None
            if new_active is None or (
                old_active is not None
                and os.path.normcase(str(new_active)) == os.path.normcase(str(old_active))
            ):
                await self.stop_headless_process()
                return None
            return await self._archive_session_files(
                candidates=prior_files,
                exclude=new_active,
            )
        except (OSError, TimeoutError, RuntimeError):
            await self.stop_headless_process()
            return None

    def _active_session_candidates(self) -> list[Path]:
        """Return existing non-archive, non-scope `.jsonl` files under `self.session_directory`."""
        if not self.session_directory.is_dir():
            return []
        return [
            candidate
            for candidate in sorted(self.session_directory.glob("*.jsonl"))
            if (
                candidate.is_file()
                and not candidate.name.startswith("archive-")
                and not candidate.name.startswith("scope-")
            )
        ]

    async def _archive_session_files(
        self,
        *,
        candidates: Sequence[Path],
        exclude: Path | None = None,
    ) -> bool:
        """Move `candidates` (excluding `exclude` if present) to `archive-<hex>.jsonl`."""
        archived_any = False
        excluded_norm = os.path.normcase(str(exclude.resolve())) if exclude is not None else None
        for candidate in candidates:
            if not candidate.is_file():
                continue
            if excluded_norm is not None and (
                os.path.normcase(str(candidate.resolve())) == excluded_norm
            ):
                continue
            archive_path = self.session_directory / f"archive-{uuid4().hex}.jsonl"
            await asyncio.to_thread(replace_path, candidate, archive_path)
            archived_any = True
        return archived_any

    async def _archive_active_session_files(self) -> bool:
        """Move any active non-archive `.jsonl` transcript(s) in `session_directory` to `archive-*.jsonl`."""
        self.session_id = None
        self.live_auto_compact_tokens = None
        archived_any = await self._archive_session_files(
            candidates=self._active_session_candidates()
        )
        self._active_session_file = None
        return archived_any

    async def archive_active_conversation(self) -> bool:
        """Move active `.jsonl` transcript(s) to `archive-<hex>.jsonl` and clear session watermarks."""
        return await self._archive_active_session_files()

    async def purge_unsettled_conversation_files(self) -> bool:
        """Delete a zero-progress Turn-1 `.jsonl` stub without creating `archive-*.jsonl`."""
        self.session_id = None
        self.live_auto_compact_tokens = None
        self.pending_settled_seq = None
        existed = False
        if self.session_directory.is_dir():
            for candidate in sorted(self.session_directory.glob("*.jsonl")):
                if (
                    candidate.is_file()
                    and not candidate.name.startswith("archive-")
                    and not candidate.name.startswith("scope-")
                ):
                    candidate.unlink(missing_ok=True)
                    existed = True
        self._active_session_file = None
        return existed

    async def _preempt_active_turn(
        self,
        message: str,
        *,
        sender: str = "workflow",
    ) -> None:
        """Abort Pi's active mid-turn stream/tool in place via native RPC `abort` (or TUI `esc`) and steer."""
        _ = sender
        async with self.preempt_lock:
            if self.closed or self.dormant or not self.turn_active:
                raise RuntimeError("Pi member has no active workflow turn to preempt.")
            if not self.headless_active:
                agent = await self.get_agent()
                if agent is None:
                    raise RuntimeError("Pi TUI pane is unavailable for preemption.")
                target = str(agent["terminal_id"])
                await send_terminal_agent_keys(
                    self.terminal_session_name,
                    target=target,
                    keys=("esc",),
                )
                await asyncio.sleep(0.35)
                await submit_terminal_agent_prompt(
                    self.terminal_session_name,
                    target=target,
                    text=message,
                    require_idle=False,
                )
                return

            if self.has_live_headless_process():
                in_place_gate = asyncio.Event()
                self.preempt_restart_event = in_place_gate
                try:
                    before_seq = self._settled_seq
                    self._preempt_abort = True
                    with suppress(OSError, TimeoutError, RuntimeError):
                        await self._rpc_request("clear_queue", timeout=2.0)
                    await self._rpc_request("abort", timeout=2.0)
                    async with asyncio.timeout(2.0), self._rpc_changed:
                        await self._rpc_changed.wait_for(
                            lambda: self._rpc_eof or self._settled_seq > before_seq
                        )
                    if self.has_live_headless_process():
                        after = self._settled_seq
                        resp = await self._rpc_request(
                            "prompt",
                            message=message,
                            streamingBehavior="followUp",
                            timeout=self.readiness_timeout_seconds,
                        )
                        disposition = (
                            str(resp.get("disposition") or "") if isinstance(resp, dict) else ""
                        )
                        async with self.message_lock:
                            if disposition == "handled":
                                self._settled_seq += 1
                                self._settled_aborted = False
                                self._settled_error = None
                                self.remote_idle = True
                            else:
                                self._settled_aborted = False
                                self._settled_error = None
                                self.remote_idle = False
                                if self.pending_settled_seq is not None:
                                    self.pending_settled_seq = max(self.pending_settled_seq, after)
                        async with self._rpc_changed:
                            self._rpc_changed.notify_all()
                        return
                except (OSError, TimeoutError, RuntimeError):
                    self._preempt_abort = False
                    if self.closed:
                        raise RuntimeError("Pi member closed during preemption.") from None
                finally:
                    self.preempt_restart_event = None
                    in_place_gate.set()

            restart_gate = asyncio.Event()
            self.preempt_restart_event = restart_gate
            try:
                await self.stop_headless_process()
                if self.closed or not self.headless_active:
                    raise RuntimeError("Pi member closed during preemption.")
                await self.open_headless_turn()
                if self.closed or self.abort_in_progress or not self.headless_active:
                    await self.stop_headless_process()
                    raise RuntimeError("Pi member closed during preemption.")
                recovery_message = append_preempt_process_recovery_notice(message)
                after = self._settled_seq
                resp = await self._rpc_request(
                    "prompt",
                    message=recovery_message,
                    streamingBehavior="followUp",
                    timeout=self.readiness_timeout_seconds,
                )
                disposition = str(resp.get("disposition") or "") if isinstance(resp, dict) else ""
                async with self.message_lock:
                    if disposition == "handled":
                        self._settled_seq += 1
                        self._settled_aborted = False
                        self._settled_error = None
                        self.pending_settled_seq = after
                        self.remote_idle = True
                    else:
                        self._settled_aborted = False
                        self._settled_error = None
                        self.remote_idle = False
                        self.pending_settled_seq = after
                async with self._rpc_changed:
                    self._rpc_changed.notify_all()
            finally:
                self.preempt_restart_event = None
                restart_gate.set()

    def stall_timeout_category(self) -> Literal["background", "tool", "idle"]:
        """Classify active Pi wait state for centralized headless stall monitoring."""
        if self.remote_compacting or self._in_flight_tool_ids or self._in_flight_subagent_tool_ids:
            return "tool"
        return "idle"

    def _format_aborted_turn_error(self) -> str:
        """Consume any recorded abort reason and return a factual termination message."""
        reason, self._abort_reason = self._abort_reason, None
        clean = reason.strip() if isinstance(reason, str) and reason.strip() else ""
        if clean:
            return f"Pi workflow turn terminated ({clean})."
        return "Pi workflow turn terminated by wall-clock turn timeout abort."

    async def abort_and_archive_turn(self, *, reason: str | None = None) -> bool:
        """Kill any hung Pi process tree out-of-band on turn timeout/abort and archive active `.jsonl`."""
        async with self.lifecycle, self.preempt_lock:
            self.abort_in_progress = True
            self.abort_done_event.clear()
            self.aborted_in_flight = (
                self.turn_in_progress
                or self.pending_settled_seq is not None
                or self._tui_turn_active
            )
            self._abort_reason = reason if self.aborted_in_flight else None
            self.pending_settled_seq = None
            self._tui_turn_active = False
            finalized = False
            try:
                if self.headless_active or self.headless_process is not None:
                    await self.stop_headless_process()
                elif not self.dormant:
                    await self.stop_agent_runtime(fast=True)
                async with self.message_lock:
                    archived = await self.archive_active_conversation()
                    await self.finalize_aborted_pane_and_permits()
                    finalized = True
                    return archived
            finally:
                try:
                    if not finalized:
                        async with self.message_lock:
                            await self.finalize_aborted_pane_and_permits()
                finally:
                    self.abort_in_progress = False
                    self.abort_done_event.set()

    def on_session_credentials_updated(self) -> None:
        """Clear cached Pi compaction budget when dormant credentials change."""
        self.live_auto_compact_tokens = None

    def refresh_agent_config(self) -> None:
        """Refresh instructions and schedule restart when the live daemon needs new launch settings."""
        super().refresh_agent_config()
        if self.sync_profile_reload_if_needed():
            self.on_session_credentials_updated()
        instructions = self.get_agent_file_path(".instructions.md")
        prompt = self.effective_system_prompt()
        if instructions.is_file() and not self.has_saved_conversation() and prompt is not None:
            write_private_text(instructions, prompt)
        if (
            self.launched_skill_directories != self.skill_directories
            or self.launched_max_subagents != self.agent_config.max_subagents
            or (self.headless_active and self.launched_system_prompt != prompt)
        ):
            self.config_restart_pending = True
        if self.launched_auto_compact_tokens != self.agent_config.auto_compact_tokens:
            self.live_auto_compact_tokens = None
            self.config_restart_pending = True

    def launch_environment(self) -> dict[str, str | None]:
        """Expose `PI_CODING_AGENT_DIR`, session key overrides, context scope, subagent config, and entry flag."""
        max_subagents = (
            self.agent_config.max_subagents
            if self.agent_config.max_subagents is not None
            else AgentConfig.DEFAULT_MAX_SUBAGENTS
        )
        return {
            **harness_launch_environment_overrides(
                "pi",
                profile_id=self.resolve_member_oauth_profile_id(),
            ),
            **self.member_session_key_overrides(),
            CONTEXT_SCOPE_ROOT_ENV: str(self.context_scope_root),
            "FORERSI_PI_INTERACTIVE_ENTRY": "1" if self.is_entry_pane else "0",
            "FORERSI_PLAYWRIGHT_MCP_URL": self.playwright_mcp_url,
            "FORERSI_MAX_SUBAGENTS": str(max_subagents),
            "FORERSI_PI_SUBAGENT_SESSION_DIR": (
                str(self.subagent_session_directory) if max_subagents > 0 else None
            ),
            "FORERSI_SUBAGENT_READ_ONLY": "1" if self.subagent_read_only else None,
            "FORERSI_PI_ALLOW_OPUS": (
                "1" if "opus" in (self.agent_config.model or "").lower() else None
            ),
        }

    def native_active_subagents(self) -> int:
        """Return the number of native Pi subagent tool calls currently in flight via RPC."""
        if not self.has_live_headless_process():
            return 0
        return len(self._in_flight_subagent_tool_ids)

    def has_active_foreground_work(self) -> bool:
        """Return whether Pi is actively running a foreground tool or context compaction."""
        return self.remote_compacting or bool(self._in_flight_tool_ids)

    def is_compacting(self) -> bool:
        """Return whether Pi is currently compacting conversation context."""
        return self.remote_compacting

    def is_operator_turn_busy(self) -> bool:
        """Return whether Pi is running a workflow turn, manual operator turn, or compaction."""
        return super().is_operator_turn_busy() or self.remote_compacting or not self.remote_idle

    async def wait_for_operator_turn(self) -> None:
        """Wait for any running manual operator turn in the interactive Pi pane."""
        await super().wait_for_operator_turn()
        if self.dormant or self.headless_active or self._tui_turn_active:
            return
        while not self.closed and not self._tui_turn_active:
            agent = await self.get_agent()
            if agent is None:
                return
            if str(agent.get("state") or "idle") != "working":
                return
            await asyncio.sleep(0.25)

    async def wait_for_dispatch_ready(self, agent: dict[str, object]) -> None:
        """Wait for `herdr-agent-state.ts` to report this member's bound `.jsonl` transcript."""
        target_record = os.path.normcase(str(self.record_file.resolve()))
        try:
            async with asyncio.timeout(self.readiness_timeout_seconds):
                current = agent
                while True:
                    session = current.get("agent_session")
                    if (
                        isinstance(session, dict)
                        and session.get("kind") == "path"
                        and os.path.normcase(str(Path(str(session.get("value") or "")).resolve()))
                        == target_record
                    ):
                        return
                    await asyncio.sleep(0.05)
                    refreshed = await self.get_agent()
                    if refreshed is None:
                        raise RuntimeError("Pi terminal pane exited before becoming ready.")
                    current = refreshed
        except TimeoutError as error:
            raise RuntimeError(
                "Pi terminal pane did not report its bound session transcript within "
                f"{self.readiness_timeout_seconds}s."
            ) from error

    def _current_tui_transcript_offset(self) -> int:
        """Return current byte size of `self.record_file`, or `0` if not yet materialized."""
        record = self.record_file
        with suppress(OSError):
            if record.is_file():
                return record.stat().st_size
        return 0

    def _read_tui_transcript_delta_state(
        self,
        offset: int,
    ) -> tuple[int, bool, str | None, str | None]:
        """Incrementally scan bytes appended to `self.record_file` after `offset` in O(delta).

        Returns `(new_offset, saw_terminal_assistant, last_stop_reason, last_error_message)`
        considering only complete JSONL lines appended after `offset` whose `role == "assistant"`.
        Only terminal assistant records (`stopReason != "toolUse"`) set `saw_terminal_assistant`.
        """
        record = self.record_file
        if not record.is_file():
            return offset, False, None, None
        saw_terminal_assistant = False
        last_stop: str | None = None
        last_err: str | None = None
        new_offset = offset
        with suppress(OSError):
            size = record.stat().st_size
            if size <= offset:
                return offset, False, None, None
            with record.open("rb") as handle:
                handle.seek(offset)
                chunk = handle.read(size - offset)
            if not chunk:
                return offset, False, None, None
            last_nl = chunk.rfind(b"\n")
            if last_nl < 0:
                return offset, False, None, None
            complete = chunk[: last_nl + 1]
            new_offset = offset + len(complete)
            for raw_line in complete.decode("utf-8", errors="replace").splitlines():
                stripped = raw_line.strip()
                if not stripped:
                    continue
                with suppress(json.JSONDecodeError):
                    parsed = json.loads(stripped)
                    if not isinstance(parsed, dict):
                        continue
                    msg = parsed.get("message")
                    if isinstance(msg, dict) and msg.get("role") == "assistant":
                        raw_stop = msg.get("stopReason")
                        stop_str = str(raw_stop) if isinstance(raw_stop, str) else None
                        last_stop = stop_str
                        raw_err = msg.get("errorMessage")
                        last_err = str(raw_err) if isinstance(raw_err, str) and raw_err else None
                        if stop_str != "toolUse":
                            saw_terminal_assistant = True
        return new_offset, saw_terminal_assistant, last_stop, last_err

    async def _deliver_message(
        self,
        message: str,
        delivery: DeliveryMode,
        *,
        sender: str = "workflow",
        claim_token: str | None = None,
    ) -> None:
        """Dispatch `message` over native `pi --mode rpc` stdio (headless) or `forersi-terminal` (TUI)."""
        _ = claim_token
        if delivery is DeliveryMode.STEER_PREEMPT:
            await self._preempt_active_turn(message, sender=sender)
            return
        mode: MessageDeliveryMode = "queue" if delivery is DeliveryMode.QUEUE else "steer"
        if self.dormant and mode == "steer":
            raise RuntimeError("Pi member has no active workflow turn to steer.")
        if mode == "queue":
            self.aborted_in_flight = False
            self._abort_reason = None
            await self.ensure_turn_ready()
            self.last_prompt_accepted = False
        async with self.message_lock:
            if self.closed or self.abort_in_progress or self.dormant:
                raise RuntimeError("Pi member is closed, aborting, or dormant.")
            if self.headless_active:
                if mode == "steer" and self.pending_settled_seq is None:
                    raise RuntimeError("Pi member has no active workflow turn to steer.")
                if not self.has_live_headless_process():
                    raise RuntimeError("Headless Pi RPC process is no longer running.")
                if mode == "steer":
                    await self._rpc_request(
                        "steer",
                        message=message,
                        timeout=self.readiness_timeout_seconds,
                    )
                else:
                    after = self._settled_seq
                    resp = await self._rpc_request(
                        "prompt",
                        message=message,
                        streamingBehavior="followUp",
                        timeout=self.readiness_timeout_seconds,
                    )
                    disposition = (
                        str(resp.get("disposition") or "") if isinstance(resp, dict) else ""
                    )
                    self.last_prompt_accepted = True
                    if disposition == "handled":
                        self._settled_seq += 1
                        self._settled_aborted = False
                        self._settled_error = None
                        self.pending_settled_seq = after
                        self.remote_idle = True
                        async with self._rpc_changed:
                            self._rpc_changed.notify_all()
                    else:
                        self._settled_aborted = False
                        self._settled_error = None
                        self.pending_settled_seq = after
                        self.remote_idle = False
                return

            agent = await self.get_agent()
            if agent is None:
                raise RuntimeError("Start the Pi member before sending a message.")
            if mode == "steer" and not self._tui_turn_active:
                raise RuntimeError("Pi member has no active workflow turn to steer.")
            target = str(agent["terminal_id"])
            if mode == "queue":
                self._tui_turn_baseline_offset = self._current_tui_transcript_offset()
            else:
                # Clear any unsent composer draft before steering into a running TUI turn.
                await send_terminal_agent_keys(
                    self.terminal_session_name,
                    target=target,
                    keys=("ctrl+u",),
                )
            await submit_terminal_agent_prompt(
                self.terminal_session_name,
                target=target,
                text=message,
                require_idle=(mode == "queue"),
            )
            if mode == "queue":
                self._tui_turn_active = True
                self.last_prompt_accepted = True

    @property
    def turn_active(self) -> bool:
        """Return whether a Pi turn is currently preparing, in flight, or queued."""
        return (
            self.turn_in_progress
            or self.pending_settled_seq is not None
            or self._tui_turn_active
            or self.has_pending_prompt
        )

    async def wait_for_settle(self) -> None:
        """Wait until `pi --mode rpc` emits `agent_settled` (or TUI `herdr:pi` + `.jsonl` settles)."""
        if self.abort_in_progress:
            await self.abort_done_event.wait()
        if not self.headless_active:
            if not self._tui_turn_active:
                if self.aborted_in_flight:
                    self.aborted_in_flight = False
                    raise RuntimeError(self._format_aborted_turn_error())
                raise RuntimeError("Submit a Pi message before waiting for settle.")
            try:
                saw_working = False
                saw_new_assistant = False
                last_stop_reason: str | None = None
                last_stop_error: str | None = None
                read_offset = self._tui_turn_baseline_offset
                start_mono = time.monotonic()
                while not self.closed and self._tui_turn_active:
                    if self.abort_in_progress:
                        await self.abort_done_event.wait()
                        continue
                    agent = await self.get_agent()
                    if agent is None:
                        raise RuntimeError("Pi terminal pane closed before settling its turn.")
                    state = str(agent.get("state") or "idle")
                    if state == "blocked":
                        detail = str(agent.get("message") or "Pi requires terminal input.")
                        raise RuntimeError(detail)
                    (
                        read_offset,
                        delta_terminal_assistant,
                        delta_stop_reason,
                        delta_stop_error,
                    ) = self._read_tui_transcript_delta_state(read_offset)
                    if delta_stop_reason is not None:
                        last_stop_reason = delta_stop_reason
                        last_stop_error = delta_stop_error
                    if delta_terminal_assistant:
                        saw_new_assistant = True
                    if state == "working":
                        saw_working = True
                    elif saw_working or saw_new_assistant:
                        if last_stop_reason == "error":
                            raise RuntimeError(last_stop_error or "Pi assistant request failed.")
                        if last_stop_reason == "aborted":
                            raise RuntimeError("Pi's workflow turn was aborted.")
                        return
                    elif (time.monotonic() - start_mono) >= self.readiness_timeout_seconds:
                        raise RuntimeError(
                            "Pi terminal pane did not start processing the submitted prompt "
                            f"within {self.readiness_timeout_seconds}s."
                        )
                    await asyncio.sleep(0.15)
            finally:
                self._tui_turn_active = False
            return

        if self.pending_settled_seq is None:
            if self.aborted_in_flight:
                self.aborted_in_flight = False
                raise RuntimeError(self._format_aborted_turn_error())
            raise RuntimeError("Submit a Pi message before waiting for settle.")

        while (after := self.pending_settled_seq) is not None:
            if self.abort_in_progress:
                await self.abort_done_event.wait()
                continue
            restart_gate = self.preempt_restart_event
            if restart_gate is not None:
                await restart_gate.wait()
                continue
            gen = self._rpc_generation
            async with self._rpc_changed:
                await self._rpc_changed.wait_for(
                    lambda expected_gen=gen, expected_after=after: (
                        self.abort_in_progress
                        or self.preempt_restart_event is not None
                        or self._rpc_generation != expected_gen
                        or self._settled_seq > expected_after
                        or self._input_required is not None
                        or self._rpc_eof
                    )
                )
            if self.abort_in_progress:
                await self.abort_done_event.wait()
            if self.preempt_restart_event is not None:
                await self.preempt_restart_event.wait()
                continue
            if self._rpc_generation != gen:
                continue
            async with self.message_lock:
                if self.aborted_in_flight:
                    self.aborted_in_flight = False
                    self.pending_settled_seq = None
                    raise RuntimeError(self._format_aborted_turn_error())
                if self.pending_settled_seq != after:
                    continue
                if self._input_required is not None:
                    problem, self._input_required = self._input_required, None
                    self.pending_settled_seq = None
                    raise RuntimeError(problem)
                if self._settled_seq > after:
                    self.pending_settled_seq = None
                    self.remote_compacting = False
                    self._in_flight_tool_ids.clear()
                    self.remote_idle = True
                    if self._settled_error:
                        err = self._settled_error
                        self._settled_error = None
                        raise RuntimeError(err)
                    if self._settled_aborted:
                        self._settled_aborted = False
                        raise RuntimeError("Pi's workflow turn was aborted.")
                    return
                if self._rpc_eof:
                    self.pending_settled_seq = None
                    detail = self._format_rpc_stderr_tail()
                    suffix = f" stderr: {detail}" if detail else ""
                    raise RuntimeError(
                        f"Headless Pi RPC process exited before settling the turn.{suffix}"
                    )

    async def interrupt_completed_turn(self, *, force: bool = False) -> None:
        """Settle an idle (or forced post-exit) Pi turn in place via native RPC `abort` or TUI `esc`."""
        if not self.headless_active:
            if not self._tui_turn_active:
                return
            agent = await self.get_agent()
            if agent is not None:
                with suppress(OSError, subprocess.CalledProcessError, RuntimeError):
                    await send_terminal_agent_keys(
                        self.terminal_session_name,
                        target=str(agent["terminal_id"]),
                        keys=("esc",),
                    )
            return
        if self.pending_settled_seq is None or not self.has_live_headless_process():
            return
        if self.remote_compacting or (not force and self._in_flight_tool_ids):
            return
        self._completed_step_abort = True
        with suppress(OSError, TimeoutError, RuntimeError):
            await self._rpc_request("abort", timeout=2.0)

    async def stop_agent_runtime(self, *, fast: bool = False) -> None:
        """Stop the Pi pane or headless `pi --mode rpc` daemon cleanly."""
        await self.stop_headless_process()
        await super().stop_agent_runtime(fast=fast)

    @classmethod
    def has_saved_member(
        cls,
        workflow_directory: Path,
        workgroup_name: str,
        agent_name: str,
    ) -> bool:
        """Return whether this Pi member owns an active, stashed, or archived `.jsonl` conversation."""
        directory = cls.member_file_path(workflow_directory, workgroup_name, agent_name)
        try:
            if not directory.is_dir():
                return False
            for entry in directory.iterdir():
                with suppress(OSError):
                    if entry.is_file() and entry.suffix == ".jsonl":
                        return True
        except OSError:
            return False
        return False

    def has_saved_conversation(self) -> bool:
        """Return whether this Pi member currently has an active `.jsonl` transcript to resume."""
        return self.record_file.is_file()

    def record_model_selection(
        self,
        model: object,
        effort: object = None,
        *,
        auto_compact_tokens: int | None = None,
    ) -> None:
        """Update cached Pi compaction threshold alongside the active model selection."""
        prior_selection = self.live_model_selection
        prior_model = prior_selection[0] if prior_selection else None
        prior_compact = self.live_auto_compact_tokens
        cleaned = model.strip() if isinstance(model, str) else ""
        if auto_compact_tokens is not None:
            self.live_auto_compact_tokens = auto_compact_tokens
        elif (
            cleaned
            and not (cleaned.startswith("<") and cleaned.endswith(">"))
            and cleaned != prior_model
        ):
            self.live_auto_compact_tokens = None
        super().record_model_selection(model, effort)
        if (
            self.live_auto_compact_tokens != prior_compact
            and self.live_model_selection == prior_selection
            and self.on_model_selection_changed is not None
        ):
            self.on_model_selection_changed()

    def effective_auto_compact_tokens(self) -> int:
        """Return the live Pi extension's reported compaction threshold, or the configured target."""
        if self.live_auto_compact_tokens is not None:
            return self.live_auto_compact_tokens
        return super().effective_auto_compact_tokens()

    async def on_model_event(self, request: Request) -> Response:
        """Accept a model selection from this member's Pi extension over its private endpoint."""
        try:
            selection = await request.json()
        except (ClientDisconnect, ValueError):
            return Response(status_code=400)
        if not isinstance(selection, dict):
            return Response(status_code=400)
        raw_compact = selection.get("autoCompactTokens")
        compact = (
            raw_compact
            if isinstance(raw_compact, int)
            and not isinstance(raw_compact, bool)
            and raw_compact > 0
            else None
        )
        self.record_model_selection(
            selection.get("model"),
            selection.get("effort"),
            auto_compact_tokens=compact,
        )
        return Response(status_code=204)

    async def is_healthy(self) -> bool:
        """Return whether the Pi pane or headless `pi --mode rpc` daemon is live and responsive."""
        if self.dormant:
            return await super().is_healthy()
        self.sync_profile_reload_if_needed()
        if self.config_restart_pending and not self.turn_active:
            return False
        if not await super().is_healthy():
            return False
        if self.headless_active:
            if not self.has_live_headless_process():
                return False
            try:
                state = await self._rpc_request("get_state", timeout=5.0)
                self._sync_rpc_state(state)
                return True
            except (OSError, TimeoutError, RuntimeError):
                return False
        return True

    def native_session_id(self) -> str | None:
        """Return this member's bound Pi session ID (live or `.jsonl` session header)."""
        if self.session_id is not None:
            return self.session_id
        for path in self.conversation_files():
            try:
                with path.open("r", encoding="utf-8", errors="replace") as handle:
                    for raw_line in handle:
                        stripped = raw_line.strip()
                        if not stripped:
                            continue
                        parsed = json.loads(stripped)
                        if (
                            isinstance(parsed, dict)
                            and parsed.get("type") == "session"
                            and isinstance(sid := parsed.get("id"), str)
                            and sid.strip()
                        ):
                            self.session_id = sid.strip()
                            return self.session_id
                        break
            except (OSError, json.JSONDecodeError):
                continue
        return None

    def conversation_files(self) -> tuple[Path, ...]:
        """Return this member's bound active `.jsonl` transcript once materialized."""
        path = self.record_file
        return (path.resolve(),) if path.is_file() else ()

    @property
    def record_file(self) -> Path:
        """Return the active `.jsonl` transcript path for this member."""
        if self._active_session_file is not None:
            return self._active_session_file
        if active := resolve_active_pi_transcript(self.session_directory):
            return active
        return self.session_directory / "session.jsonl"

    # -------------------------------------------------------------------------
    # Native `pi --mode rpc` stdio transport helpers
    # -------------------------------------------------------------------------

    def _reset_rpc_runtime_state(self) -> None:
        """Reset transient RPC tracking state before launching a fresh headless daemon."""
        self._rpc_eof = False
        self._settled_seq = 0
        self._settled_aborted = False
        self._settled_error = None
        self._last_run_error = None
        self._input_required = None
        self._completed_step_abort = False
        self._preempt_abort = False
        self._in_flight_tool_ids.clear()
        self._in_flight_subagent_tool_ids.clear()
        self.remote_compacting = False
        self.remote_idle = True

    def _fail_pending_rpc_futures(self, detail: str) -> None:
        """Fail all awaiting RPC response futures cleanly when the daemon exits."""
        pending = list(self._rpc_pending.values())
        self._rpc_pending.clear()
        for fut in pending:
            if not fut.done():
                fut.set_exception(RuntimeError(detail))

    def _sync_rpc_state(self, state: object) -> None:
        """Synchronize session file, session ID, model, and idle/compaction flags from `get_state`."""
        if not isinstance(state, dict):
            return
        if isinstance(raw_file := state.get("sessionFile"), str) and raw_file.strip():
            self._active_session_file = Path(raw_file.strip()).resolve()
        if isinstance(raw_id := state.get("sessionId"), str) and raw_id.strip():
            self.session_id = raw_id.strip()
        if isinstance(raw_streaming := state.get("isStreaming"), bool):
            self.remote_idle = not raw_streaming
        if isinstance(raw_compacting := state.get("isCompacting"), bool):
            self.remote_compacting = raw_compacting
        model_obj = state.get("model")
        if isinstance(model_obj, dict) and isinstance(raw_mid := model_obj.get("id"), str):
            provider = str(model_obj.get("provider") or "").strip()
            mid = raw_mid.strip()
            qualified = f"{provider}/{mid}" if (provider and "/" not in mid) else mid
            effort = state.get("thinkingLevel")
            self.record_model_selection(qualified, effort if isinstance(effort, str) else None)

    async def _write_rpc_payload(self, payload: dict[str, object]) -> None:
        """Write one JSONL frame to `headless_process.stdin` under `_rpc_write_lock`."""
        process = self.headless_process
        if process is None or process.stdin is None or process.returncode is not None:
            raise RuntimeError("Headless Pi RPC process is not running.")
        encoded = (json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n").encode(
            "utf-8"
        )
        async with self._rpc_write_lock:
            if process.stdin.is_closing() or process.returncode is not None:
                raise RuntimeError("Headless Pi RPC stdin is closed.")
            process.stdin.write(encoded)
            await process.stdin.drain()

    async def _rpc_request(
        self,
        command_type: str,
        *,
        timeout: float | None = None,
        **fields: object,
    ) -> Any:
        """Send one correlated RPC command to `pi --mode rpc` and return its response `data`."""
        self._rpc_seq += 1
        req_id = f"rpc-{self._rpc_seq}"
        loop = asyncio.get_running_loop()
        future: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._rpc_pending[req_id] = future
        try:
            await self._write_rpc_payload({"id": req_id, "type": command_type, **fields})
            if timeout is not None:
                async with asyncio.timeout(timeout):
                    response = await future
            else:
                response = await future
        finally:
            self._rpc_pending.pop(req_id, None)
        if not response.get("success"):
            detail = str(response.get("error") or f"Pi RPC command {command_type!r} failed.")
            raise RuntimeError(detail)
        return response.get("data")

    async def _drain_rpc_stderr(self, process: asyncio.subprocess.Process) -> None:
        """Drain `pi --mode rpc` stderr continuously into a bounded 64-line (~32 KiB) ring buffer."""
        stderr = process.stderr
        if stderr is None:
            return
        with suppress(OSError, asyncio.CancelledError):
            while raw := await read_stream_line(stderr):
                line = raw.decode("utf-8", errors="replace").strip()
                if line:
                    self._rpc_stderr_lines.append(line[:512])

    def _format_rpc_stderr_tail(self, *, max_lines: int = 6) -> str:
        """Return the last few non-empty stderr lines captured from `pi --mode rpc`."""
        if not self._rpc_stderr_lines:
            return ""
        tail = list(self._rpc_stderr_lines)[-max_lines:]
        return " | ".join(tail)

    async def _read_rpc_events(self, process: asyncio.subprocess.Process) -> None:
        """Read NDJSON responses and `AgentSessionEvent` notifications from `pi --mode rpc` stdout."""
        stdout = process.stdout
        assert stdout is not None
        try:
            while raw := await read_stream_line(stdout):
                stripped = raw.decode("utf-8", errors="replace").strip()
                if not stripped.startswith("{"):
                    continue
                try:
                    frame = json.loads(stripped)
                except json.JSONDecodeError:
                    continue
                if not isinstance(frame, dict):
                    continue
                await self._handle_rpc_frame(frame)
        finally:
            if self.headless_process is process:
                self._rpc_eof = True
                self.remote_compacting = False
                self._in_flight_tool_ids.clear()
                self._in_flight_subagent_tool_ids.clear()
                self.remote_idle = True
                stderr_tail = self._format_rpc_stderr_tail()
                exit_detail = (
                    f"Headless Pi RPC process exited (stderr: {stderr_tail})."
                    if stderr_tail
                    else "Headless Pi RPC process exited."
                )
                self._fail_pending_rpc_futures(exit_detail)
                async with self._rpc_changed:
                    self._rpc_changed.notify_all()

    async def _handle_rpc_frame(self, frame: dict[str, Any]) -> None:
        """Dispatch one parsed JSONL frame from `pi --mode rpc` stdout."""
        kind = frame.get("type")
        if kind == "response":
            req_id = frame.get("id")
            if (
                isinstance(req_id, str)
                and (fut := self._rpc_pending.pop(req_id, None)) is not None
                and not fut.done()
            ):
                fut.set_result(frame)
            return

        if kind == "agent_start":
            self._last_run_error = None
            self._completed_step_abort = False
            self._in_flight_tool_ids.clear()
            self.remote_idle = False
            self.record_stream_activity(assistant_output=False)
            return

        if kind in ("turn_start", "message_start", "message_update"):
            self.remote_idle = False
            self.record_stream_activity(assistant_output=(kind == "message_update"))
            return

        if kind == "tool_execution_start":
            tool_name = str(frame.get("toolName") or "").strip() or None
            raw_tool_id = str(frame.get("toolCallId") or "").strip() or None
            tool_id = raw_tool_id or f"tool-{len(self._in_flight_tool_ids)}"
            self._in_flight_tool_ids.add(tool_id)
            if (tool_name or "").lower() == "subagent":
                self._in_flight_subagent_tool_ids.add(tool_id)
            self.record_tool_call(tool_name)
            self.notify_post_completion_tool_call(
                tool_name=tool_name,
                tool_call_id=raw_tool_id,
            )
            self.record_stream_activity(assistant_output=False)
            return

        if kind == "tool_execution_end":
            tool_id = str(frame.get("toolCallId") or "")
            if tool_id:
                self._in_flight_tool_ids.discard(tool_id)
                self._in_flight_subagent_tool_ids.discard(tool_id)
            elif self._in_flight_tool_ids:
                self._in_flight_tool_ids.pop()
            if (
                not tool_id
                and str(frame.get("toolName") or "").strip().lower() == "subagent"
                and self._in_flight_subagent_tool_ids
            ):
                self._in_flight_subagent_tool_ids.pop()
            self.record_stream_activity(assistant_output=False)
            return

        if kind == "compaction_start":
            self.remote_compacting = True
            self.record_stream_activity(assistant_output=False)
            return

        if kind == "compaction_end":
            self.remote_compacting = False
            self.record_stream_activity(assistant_output=False)
            self.notify_compaction_completed()
            return

        if kind == "message_end":
            msg = frame.get("message")
            if isinstance(msg, dict) and msg.get("role") == "assistant":
                if msg.get("stopReason") == "error":
                    self._last_run_error = str(
                        msg.get("errorMessage") or "Pi assistant request failed."
                    )
                else:
                    self._last_run_error = None
                if isinstance(usage := msg.get("usage"), dict):
                    prompt_tokens = (
                        max(0, int_field(usage, "input"))
                        + max(0, int_field(usage, "cacheRead"))
                        + max(0, int_field(usage, "cacheWrite"))
                    )
                    if prompt_tokens > 0:
                        self.notify_prompt_usage(prompt_tokens)
            self.record_stream_activity(assistant_output=True)
            return

        if kind == "agent_settled":
            self.remote_compacting = False
            self._in_flight_tool_ids.clear()
            self._in_flight_subagent_tool_ids.clear()
            self.remote_idle = True
            was_completed_step = self._completed_step_abort
            was_preempt = self._preempt_abort
            self._completed_step_abort = False
            self._preempt_abort = False
            self._settled_seq += 1
            self._settled_aborted = (
                bool(frame.get("aborted")) and not was_completed_step and not was_preempt
            )
            self._settled_error = self._last_run_error
            async with self._rpc_changed:
                self._rpc_changed.notify_all()
            return

        if kind == "extension_ui_request":
            method = str(frame.get("method") or "")
            req_id = frame.get("id")
            if method in _RPC_BLOCKING_UI_METHODS and isinstance(req_id, str) and req_id:
                with suppress(OSError, RuntimeError):
                    await self._write_rpc_payload(
                        {"type": "extension_ui_response", "id": req_id, "cancelled": True}
                    )
                title = str(frame.get("title") or "").strip()
                self._input_required = (
                    f"Pi requires terminal input ({method}{f': {title}' if title else ''})."
                )
                async with self._rpc_changed:
                    self._rpc_changed.notify_all()

    def tool_mcp_args(self) -> list[str]:
        """Return CLI arguments loading `tool_mcp.ts` pointed at the member's `.mcp-url` file."""
        integrations = Path(__file__).resolve().parent
        stage_runtime_asset(integrations / "context_window.ts", "pi")
        extension = stage_runtime_asset(integrations / "tool_mcp.ts", "pi")
        return [
            "--extension",
            str(extension),
            "--forersi-mcp-file",
            str(self.mcp_address_file()),
        ]

    # -------------------------------------------------------------------------
    # Credential checks and ephemeral subagent execution
    # -------------------------------------------------------------------------

    @classmethod
    async def check_credentials(
        cls,
        executable: Path,
        *,
        model: str | None,
        environment: dict[str, str],
    ) -> tuple[bool, str | None]:
        """Probe offline whether Pi has valid credentials, returning `(ready, required_provider)`."""
        model = adapt_pi_google_model_provider(model, environment=environment)
        if model is not None:
            _, stdout, stderr = await run_auth_probe(
                [str(executable), "auth", "check", "--model", model, "--no-refresh", "--json"],
                environment={**environment, "PI_OFFLINE": "1"},
            )
            try:
                status = json.loads(stdout)
            except json.JSONDecodeError:
                detail = (stderr or stdout).strip() or f"Pi could not resolve model {model!r}."
                raise SystemExit(f"forersi: {detail}") from None
            if status.get("status") == "ready":
                return True, None
            if (
                status.get("status") == "not_ready"
                and status.get("reason") == "credentials_not_configured"
            ):
                provider = status.get("provider")
                return False, provider if isinstance(provider, str) else None
            if status.get("status") == "invalid" and status.get("reason") == "invalid_state":
                if "/" in model:
                    provider_prefix, raw_model_id = model.split("/", 1)
                    provider_clean = provider_prefix.strip()
                    base_model = (
                        raw_model_id.rsplit(":", 1)[0] if ":" in raw_model_id else raw_model_id
                    ).strip()
                    if base_model:
                        list_rc, list_out, _ = await run_auth_probe(
                            [str(executable), "--offline", "--list-models", base_model],
                            environment=environment,
                        )
                        if list_rc == 0 and pi_list_models_matches(
                            list_out,
                            base_model=base_model,
                            provider=provider_clean,
                        ):
                            return True, None
                    if provider_clean:
                        _, prov_out, _ = await run_auth_probe(
                            [
                                str(executable),
                                "auth",
                                "check",
                                "--provider",
                                provider_clean,
                                "--no-refresh",
                                "--json",
                            ],
                            environment={**environment, "PI_OFFLINE": "1"},
                        )
                        with suppress(json.JSONDecodeError):
                            prov_status = json.loads(prov_out)
                            if prov_status.get("status") == "ready":
                                return True, None
                            if (
                                prov_status.get("status") == "not_ready"
                                and prov_status.get("reason") == "credentials_not_configured"
                            ):
                                return False, provider_clean
                else:
                    base_model = model.rsplit(":", 1)[0] if ":" in model else model
                    list_rc, list_out, list_err = await run_auth_probe(
                        [str(executable), "--offline", "--list-models", base_model],
                        environment=environment,
                    )
                    if list_rc != 0:
                        detail = (
                            list_err or list_out
                        ).strip() or f"Pi could not resolve model {model!r}."
                        raise SystemExit(f"forersi: {detail}")
                    return pi_list_models_matches(list_out, base_model=base_model), None
            detail = (
                stderr or stdout
            ).strip() or f"Pi credentials for model {model!r} are invalid."
            raise SystemExit(f"forersi: {detail}")

        if has_local_pi_credentials(environment):
            return True, None

        returncode, stdout, stderr = await run_auth_probe(
            [str(executable), "--offline", "--list-models"],
            environment=environment,
        )
        if returncode != 0:
            detail = (stderr or stdout).strip() or "Pi could not list configured models."
            raise SystemExit(f"forersi: {detail}")
        has_models = bool(stdout.strip()) and not stdout.lstrip().startswith("No models available.")
        return has_models, None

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
        """Query offline `pi --mode rpc` `get_state` for the authoritative `provider/id` model."""
        with TemporaryDirectory(prefix="forersi-pi-keyslot-") as keyslot_tmp:
            key_entry, resolved_session_dir, effective_profile, key_overrides = (
                resolve_ephemeral_subagent_auth(
                    "pi",
                    cwd=Path.cwd(),
                    context_scope_root=context_scope_root,
                    extra_directories=(),
                    prompt="resolve_ephemeral_model",
                    model=model,
                    profile_id=None,
                    session_dir=session_dir,
                    slot_root=Path(keyslot_tmp),
                )
            )
            auth_mode = describe_session_auth("pi", resolved_session_dir, default_model=model).mode
            pi_mode = _pi_isolation_mode(
                auth_mode=auth_mode,
                has_key_entry=(key_entry is not None),
                profile_id=effective_profile,
            )
            environment = build_isolated_harness_env(
                "pi",
                mode=pi_mode,
                base_env=apply_harness_profile_environment(
                    "pi",
                    profile_id=effective_profile,
                    extra_overrides=key_overrides,
                ),
            )
            clean_model = adapt_pi_google_model_provider(model, environment=environment)
            probe_timeout = (
                min(15.0, max(0.1, timeout_seconds)) if timeout_seconds is not None else 15.0
            )
            command = [
                str(executable),
                "--offline",
                "--mode",
                "rpc",
                "--no-session",
                "--no-tools",
                "--no-context-files",
                *isolated_harness_cli_flags("pi"),
            ]
            if clean_model is not None:
                command.extend(["--model", clean_model])

            process, job = await spawn_headless_tree(
                command,
                cwd=Path.cwd(),
                env=environment,
                stdin_mode=asyncio.subprocess.PIPE,
                stdout_mode=asyncio.subprocess.PIPE,
                stderr_mode=asyncio.subprocess.PIPE,
            )
            stderr_ring: deque[str] = deque(maxlen=64)

            async def _drain_probe_stderr() -> None:
                if process.stderr is None:
                    return
                with suppress(OSError, asyncio.CancelledError):
                    while raw_err := await read_stream_line(process.stderr):
                        text = raw_err.decode("utf-8", errors="replace").strip()
                        if text:
                            stderr_ring.append(text[:512])

            stderr_task = asyncio.create_task(_drain_probe_stderr())
            try:
                async with asyncio.timeout(probe_timeout):
                    if process.stdin is not None:
                        with suppress(BrokenPipeError, ConnectionResetError, OSError):
                            process.stdin.write(b'{"id":"1","type":"get_state"}\n')
                            await process.stdin.drain()
                    assert process.stdout is not None
                    async for event in iter_ndjson_objects(process.stdout):
                        if event.get("type") != "response" or event.get("command") != "get_state":
                            continue
                        if not event.get("success"):
                            return None
                        data = event.get("data")
                        model_obj = data.get("model") if isinstance(data, dict) else None
                        if not isinstance(model_obj, dict):
                            return None
                        raw_id = model_obj.get("id")
                        raw_provider = model_obj.get("provider")
                        model_id = raw_id.strip() if isinstance(raw_id, str) else ""
                        provider = raw_provider.strip() if isinstance(raw_provider, str) else ""
                        if not model_id or model_id == "unknown":
                            return None
                        if (
                            provider
                            and provider != "unknown"
                            and not model_id.startswith(f"{provider}/")
                        ):
                            return f"{provider}/{model_id}"
                        return model_id
            finally:
                if process.stdin is not None:
                    with suppress(OSError):
                        process.stdin.close()
                try:
                    await asyncio.shield(terminate_ephemeral_tree(process, job))
                    with suppress(OSError, ProcessLookupError, RuntimeError):
                        async with asyncio.timeout(1.0):
                            await process.wait()
                    if process.stdin is not None:
                        with suppress(OSError, ProcessLookupError, RuntimeError):
                            async with asyncio.timeout(0.5):
                                await process.stdin.wait_closed()
                finally:
                    if not stderr_task.done():
                        stderr_task.cancel()
                    with suppress(asyncio.CancelledError, OSError):
                        await stderr_task
                    if job is not None:
                        job.close()
            if clean_model is not None and not any(ch in clean_model for ch in ("*", "?", "[")):
                return clean_model
            return None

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
        """Execute `pi -p --mode json --no-session --no-approve --no-mcp`."""
        excluded = [
            "ask_question",
            "ask_user",
            "ask_user_question",
            "question",
            "questionnaire",
            "request_user_input",
            "enter_plan_mode",
            "exit_plan_mode",
            "subagent",
        ]
        resolved_skill_dirs = tuple(
            dict.fromkeys(
                Path(item).expanduser().resolve()
                for item in skill_directories
                if Path(item).expanduser().is_dir()
            )
        )
        skill_flags: list[str] = []
        for skill_dir in resolved_skill_dirs:
            skill_flags.extend(["--skill", str(skill_dir)])
        if read_only:
            tool_flags = ["--tools", "read,grep,find,ls"]
        else:
            tool_flags = ["--exclude-tools", ",".join(excluded)]
        context_extension = stage_runtime_asset(
            Path(__file__).resolve().with_name("context_window.ts"), "pi"
        )
        cmd = [
            str(executable),
            "-p",
            "--mode",
            "json",
            "--no-session",
            "--no-approve",
            *isolated_harness_cli_flags("pi"),
            "--extension",
            str(context_extension),
            "--forersi-auto-compact-tokens",
            str(auto_compact_tokens),
            *skill_flags,
            *tool_flags,
        ]
        scope_root = (context_scope_root or cwd).expanduser().resolve()
        with TemporaryDirectory(prefix="forersi-pi-keyslot-") as keyslot_tmp:
            key_entry, resolved_session_dir, effective_profile, key_overrides = (
                resolve_ephemeral_subagent_auth(
                    "pi",
                    cwd=cwd,
                    context_scope_root=context_scope_root,
                    extra_directories=extra_directories,
                    prompt=prompt,
                    model=model,
                    profile_id=profile_id,
                    session_dir=session_dir,
                    slot_root=Path(keyslot_tmp),
                )
            )
            auth_mode = describe_session_auth("pi", resolved_session_dir, default_model=model).mode
            pi_mode = _pi_isolation_mode(
                auth_mode=auth_mode,
                has_key_entry=(key_entry is not None),
                profile_id=effective_profile,
            )
            environment = build_isolated_harness_env(
                "pi",
                mode=pi_mode,
                base_env=apply_harness_profile_environment(
                    "pi",
                    profile_id=effective_profile,
                    extra_overrides={CONTEXT_SCOPE_ROOT_ENV: str(scope_root), **key_overrides},
                ),
            )
            effective_model = adapt_pi_google_model_provider(model, environment=environment)
            if effective_model is not None:
                cmd.extend(["--model", effective_model])
            if effort is not None:
                cmd.extend(["--thinking", effort])
            accumulator = PiEphemeralStreamAccumulator(
                fallback_model=effective_model,
                max_cost_usd=max_cost_usd,
                pricing_overrides=load_pricing_overrides(),
            )
            stdout, stderr, code, timed_out = await run_headless_cli(
                cmd,
                cwd=cwd,
                stdin_text=prompt,
                env=environment,
                timeout_seconds=timeout_seconds,
                stop_on_stdout_line=accumulator.observe_line,
            )
        if accumulator.unpriced_model is not None and max_cost_usd is not None:
            raise unpriced_budget_model_error(repr(accumulator.unpriced_model))
        parsed = accumulator.build_result(stdout)
        if parsed.budget_exceeded:
            return parsed
        if timed_out:
            return replace(parsed, timed_out=True)
        if accumulator.last_error or code != 0:
            detail = (
                accumulator.last_error
                or (stderr or stdout).strip()[-1200:]
                or f"exit status {code}"
            )
            raise EphemeralSubagentError(
                f"Ephemeral `pi -p` failed: {detail}",
                partial_result=parsed,
            )
        return parsed


def _pi_isolation_mode(
    *,
    auth_mode: CredentialMode | str,
    has_key_entry: bool,
    profile_id: str | None,
) -> Literal["oauth", "api_key", "ambient"]:
    """Resolve explicit Pi isolation mode (`'oauth' | 'api_key' | 'ambient'`), never `'default'` in OAuth."""
    if has_key_entry or auth_mode == CredentialMode.API_KEY:
        return "api_key"
    if (
        auth_mode == CredentialMode.OAUTH_SUBSCRIPTION
        or (profile_id is not None and profile_id != "default")
        or not has_explicit_env_credentials("pi")
    ):
        return "oauth"
    return "ambient"


def pi_list_models_matches(
    stdout: str,
    *,
    base_model: str,
    provider: str | None = None,
) -> bool:
    """Return whether `pi --offline --list-models` output lists `base_model` (and `provider` when given)."""
    stripped = stdout.lstrip()
    if not stripped or stripped.startswith(("No models available.", "No models matching ")):
        return False
    if provider is None:
        return True
    provider_lower = provider.strip().lower()
    model_lower = base_model.strip().lower()
    for line in stripped.splitlines():
        parts = line.split()
        if len(parts) < 2 or (parts[0].lower() == "provider" and parts[1].lower() == "model"):
            continue
        if parts[0].lower() == provider_lower and parts[1].lower() == model_lower:
            return True
    return False
