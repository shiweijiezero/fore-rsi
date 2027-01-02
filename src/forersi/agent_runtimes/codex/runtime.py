# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Codex CLI runtime adapter coordinating a member-local `app-server` and attached TUI pane."""

import asyncio
import json
import os
import platform
import re
import sqlite3
import subprocess
import tomllib
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from typing import Any, ClassVar, Literal

from loguru import logger
from websockets.exceptions import WebSocketException

from forersi.agent_runtimes.account_profiles import (
    apply_harness_profile_environment,
    default_harness_config_dir,
    describe_session_auth,
    harness_launch_environment_overrides,
    inspect_profile_directory,
    materialize_session_key_home,
    probe_session_oauth_pool_login,
    resolve_host_home,
    resolve_profile_config_dir,
)
from forersi.agent_runtimes.authentication import (
    prompt_login_choice,
    prompt_secret,
    run_interactive_login,
)
from forersi.agent_runtimes.base_runtime import (
    LOOPBACK_MCP_TIMEOUT_SECONDS,
    AgentRuntime,
    DeliveryMode,
    MessageDeliveryMode,
    append_preempt_process_recovery_notice,
    resolve_ephemeral_subagent_auth,
)
from forersi.agent_runtimes.codex.app_server import (
    CodexAppServer,
    CodexAppServerError,
    codex_context_config_overrides,
    configured_codex_model,
    read_codex_config_toml,
    resolve_codex_auto_compact_tokens,
)
from forersi.agent_runtimes.codex.threads import (
    CodexThread,
    archive_member_thread,
    discard_member_thread,
    find_mirrored_codex_rollouts,
    member_record_files,
    member_thread_id,
    open_thread_index,
    reconcile_codex_relocated_storage,
    recorded_member_sqlite_home,
    register_subagent_thread,
    remove_codex_workflow_storage,
    resolve_recorded_codex_home,
    sanitize_codex_thread_encrypted_content,
    snapshot_codex_member_thread,
    snapshot_codex_portable_storage,
)
from forersi.agent_runtimes.ephemeral import (
    DEFAULT_EPHEMERAL_TIMEOUT_SECONDS,
    EphemeralSubagentError,
    EphemeralSubagentResult,
    iter_jsonl_dicts,
    run_headless_cli,
)
from forersi.agent_runtimes.installation import find_installed_cli, get_or_install_cli
from forersi.agent_runtimes.isolation import stage_merged_codex_home
from forersi.agent_runtimes.tools.tool_mcp import AgentTool, ToolMcpHost
from forersi.agent_runtimes.usage.pricing import estimate_call_cost, int_field
from forersi.config import AgentConfig, ReasoningEffort
from forersi.utils.paths import (
    agent_accessible_temp_dir,
    read_unique_lines,
    write_private_text,
)

__all__ = [
    "CodexAgentRuntime",
    "unwrap_windows_codex_shim",
]

SHIM_CODEX_PACKAGE_RE = re.compile(
    r'(?:"([^"\r\n]*?@openai[\\/]+codex)(?:[\\/][^"\r\n]*)?"|'
    r"(?:^|(?<=[\s\"'\r\n]))([^\s\"'\r\n]*?@openai[\\/]+codex)(?:[\\/][^\s\"'\r\n]*)?)",
    re.IGNORECASE,
)


class CodexAgentRuntime(AgentRuntime):
    """Run one workflow member against a private `codex app-server` with an attached TUI pane.

    ForeRSI spawns a dedicated authenticated loopback `codex app-server` per active member so
    MCP role tools, developer instructions, and turn events stay isolated to that member. Once
    the thread is created or resumed and named on the server, the visible pane attaches via
    `codex --remote <ws_url> resume <thread_id>`.

    Member startup & turn lifecycle:
        AgentRuntime.open_runtime() --> open_conversation()
            --> launch `CodexAppServer` with `-c mcp_servers.forersi.*`
            --> server.open_member() with developer instructions --> register thread in SQLite index
            --> name thread & persist empty history
            --> attach TUI pane (`codex --remote ... resume <thread_id>`)
        send_message(mode) --> wait for idle + `turn/start` ("queue") or `turn/steer` ("steer")
        wait_for_settle()  --> wait until `CodexAppServer` clears all `pending_inputs`
        stop_agent_runtime --> stop the TUI pane --> close `CodexAppServer` and its process tree
    """

    harness_name = "codex"
    has_native_web_fetch: ClassVar[bool] = True
    supports_ephemeral_subagent = True
    supports_ephemeral_budget = True
    DISPATCH_TIMEOUT_SECONDS = 30.0
    NON_INTERACTIVE_SETTINGS = (
        "-c",
        "features.default_mode_request_user_input=false",
        "-c",
        "features.send_message_to_user_async=false",
        "-c",
        "tools.experimental_request_user_input.enabled=false",
        "-c",
        "include_collaboration_mode_instructions=false",
    )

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
        """Initialize empty `app_server` and `thread` handles for this workflow member."""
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
        self.app_server: CodexAppServer | None = None
        self.thread: CodexThread | None = None
        self.saved_thread_id: str | None = None
        self.pending_subagent_thread_ids: set[str] = set()
        self.launched_max_subagents: int | None = agent_config.max_subagents
        self.launched_context_settings: int = agent_config.auto_compact_tokens
        self.launched_auto_compact_tokens: int | None = None
        self.last_native_config: dict[str, Any] | None = None
        self.last_codex_home: Path | None = None
        self.last_profile_home: Path | None = None
        self.launched_system_prompt: str | None = None
        self.launched_directories: tuple[Path, ...] = ()
        self.launched_skill_directories: tuple[Path, ...] = self.skill_directories
        self.abort_in_progress = False
        self.abort_done_event = asyncio.Event()
        self.abort_done_event.set()
        self.preempt_restart_event: asyncio.Event | None = None

    # -------------------------------------------------------------------------
    # Pre-session CLI installation and interactive authentication
    # -------------------------------------------------------------------------

    @classmethod
    async def ensure_installed(cls) -> Path:
        """Locate the `codex` binary on `PATH` or in its user install directory, installing if missing.

        Called by `sessions.host`, `start_app_server()`, and `remove_workflow_storage()`.
        """
        if executable := cls.find_executable():
            return executable
        installed = cls.default_bin_directory() / ("codex.exe" if os.name == "nt" else "codex")
        fallback = await get_or_install_cli(
            cls.harness_name,
            installed,
            (
                "https://chatgpt.com/codex/install.ps1"
                if os.name == "nt"
                else "https://chatgpt.com/codex/install.sh"
            ),
            environment={"CODEX_NON_INTERACTIVE": "1"},
        )
        return cls.find_executable() or fallback

    @classmethod
    async def _has_session_oauth_login(
        cls,
        executable: Path,
        *,
        model: str | None,
        session_dir: Path | None,
    ) -> bool:
        explicit_oauth = (
            describe_session_auth("codex", session_dir, default_model=model).mode == "oauth"
        )

        async def _probe_one(profile_id: str | None) -> bool:
            candidate_home = (
                resolve_profile_config_dir("codex", profile_id) if profile_id is not None else None
            )
            return await cls.is_authenticated(
                executable,
                codex_home=candidate_home,
                ignore_ambient_api_key=explicit_oauth,
            )

        return await probe_session_oauth_pool_login(
            "codex",
            session_dir,
            model=model,
            probe_profile=_probe_one,
        )

    @classmethod
    async def can_open_standby(
        cls,
        *,
        model: str | None = None,
        session_dir: Path | None = None,
    ) -> bool:
        """Return non-interactively whether `codex` is installed and authenticated."""
        return await cls._can_open_session_standby(
            cls.find_executable(),
            lambda exe: cls._has_session_oauth_login(exe, model=model, session_dir=session_dir),
            model=model,
            session_dir=session_dir,
            extra_exceptions=(ValueError, TimeoutError, WebSocketException, CodexAppServerError),
        )

    @classmethod
    def default_bin_directory(
        cls,
        *,
        home: Path | None = None,
        env: Mapping[str, str] | None = None,
    ) -> Path:
        """Return the default user installation directory for the `codex` executable."""
        environ = os.environ if env is None else env
        if install_dir := environ.get("CODEX_INSTALL_DIR", "").strip():
            return Path(install_dir).expanduser()
        host_home = resolve_host_home(home)
        if os.name == "nt":
            local_app_data = (
                environ.get("LOCALAPPDATA", "").strip() if (env is not None or home is None) else ""
            )
            base = Path(local_app_data) if local_app_data else (host_home / "AppData" / "Local")
            return base / "Programs" / "OpenAI" / "Codex" / "bin"
        return host_home / ".local" / "bin"

    @classmethod
    def find_executable(cls) -> Path | None:
        """Resolve the native CLI for startup, standby checks, and native-thread cleanup.

        Windows npm/pnpm/Yarn shims invoke `cmd.exe`, whose 8,191-char limit and quote parsing
        can corrupt `-c mcp_servers.forersi.*`. Unwrap package
        manager shims to their bundled `codex.exe`, then prefer a native `codex.exe` on `PATH`
        before falling back to a standalone `.cmd`/`.bat` wrapper.
        """
        installed = cls.default_bin_directory() / ("codex.exe" if os.name == "nt" else "codex")
        executable = find_installed_cli(cls.harness_name, installed)
        if executable is None or os.name != "nt" or executable.suffix.lower() == ".exe":
            return executable
        if native := unwrap_windows_codex_shim(executable):
            return native
        return find_installed_cli("codex.exe", installed) or executable

    @classmethod
    async def ensure_authenticated(
        cls,
        executable: Path,
        *,
        model: str | None = None,
        session_dir: Path | None = None,
    ) -> None:
        """Probe Codex account/provider readiness and run `codex login` if unauthenticated."""
        await cls._ensure_session_or_interactive_auth(
            executable,
            lambda exe: cls._has_session_oauth_login(exe, model=model, session_dir=session_dir),
            harness_key="codex",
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
        """Run interactive `codex login` (browser, device code, or API key) inside `environment`."""
        _ = model
        headless = bool(
            environment.get("SSH_CONNECTION")
            or environment.get("SSH_TTY")
            or (
                platform.system() == "Linux"
                and not environment.get("DISPLAY")
                and not environment.get("WAYLAND_DISPLAY")
            )
        )
        choice = await prompt_login_choice(
            "Choose how to authenticate Codex:",
            (
                "Sign in with ChatGPT (browser)",
                "Sign in with ChatGPT (device code)",
                "Sign in with OpenAI API key",
            ),
            default_index=1 if headless else 0,
        )
        if choice == 2:
            api_key = await prompt_secret("OpenAI API key: ")
            return_code = await run_interactive_login(
                [str(executable), "login", "--with-api-key"],
                environment=environment,
                stdin_text=f"{api_key}\n",
            )
        else:
            command = [str(executable), "login", *(["--device-auth"] if choice == 1 else [])]
            return_code = await run_interactive_login(command, environment=environment)
        target_home = Path(environment["CODEX_HOME"]) if "CODEX_HOME" in environment else None
        return return_code == 0 and await cls.is_authenticated(executable, codex_home=target_home)

    # -------------------------------------------------------------------------
    # Core member lifecycle (thread open, dispatch, app-server teardown)
    # -------------------------------------------------------------------------

    async def release_headless_for_pane_attach(self) -> None:
        """Close the headless `CodexAppServer` cleanly before `attach_live_pane_runtime` opens a live TUI pane."""
        await self.close_app_server()

    async def open_conversation(self) -> None:
        """Start the member-private app-server, then create or resume its Codex thread.

        Called by `open_runtime()`, `attach_live_pane_runtime()`, and `open_headless_turn()` while
        `self.lifecycle` is held, closing `self.app_server` immediately if thread binding fails.
        Shielding `bind_conversation` guarantees a newly allocated native thread ID is always
        recorded in `open_thread_index()` even if startup is cancelled mid-flight.
        """
        if self.app_server is not None:
            raise RuntimeError("This runtime already owns a Codex app-server.")
        try:
            server = await self.start_app_server()
            existing = member_thread_id(self.workflow_directory, self.get_agent_file_path(".id"))
            opening = asyncio.create_task(self.bind_conversation(server, existing))
            try:
                await asyncio.shield(opening)
            except asyncio.CancelledError:
                await opening
                raise
        except BaseException:
            await self.close_app_server()
            raise

    async def start_app_server(self) -> CodexAppServer:
        """Launch this member's `CodexAppServer` with its MCP bridge."""
        if self.app_server is not None:
            raise RuntimeError("This runtime already owns a Codex app-server.")
        writable_roots = [str(directory) for directory in self.accessible_directories()]
        server = self.app_server = CodexAppServer(
            on_activity=lambda assistant: self.record_stream_activity(assistant_output=assistant),
            on_prompt_accepted=self.mark_prompt_accepted,
            on_model_selection=self.record_model_selection,
            on_subagent_changed=self.notify_subagent_activity,
            on_subagent_thread=self.record_subagent_thread,
            on_tool_call_started=self._on_app_server_tool_call_started,
            on_compaction_completed=self.notify_compaction_completed,
            on_prompt_usage=self.notify_prompt_usage,
            writable_roots=() if self.subagent_read_only else writable_roots,
            read_only=self.subagent_read_only,
        )
        key_entry = self.resolve_member_api_key_entry()
        member_profile_id = self.resolve_member_oauth_profile_id()
        profile_home = (
            materialize_session_key_home("codex", self.workflow_directory, key_entry)
            if key_entry is not None
            else resolve_profile_config_dir("codex", member_profile_id)
        )
        member_home_root = (
            self.harness_dir(self.workflow_directory) / "homes" / self.get_agent_file_path("").name
        )
        # Removing stale plugins can block other members' listener handshakes on slow disks.
        staging = asyncio.create_task(
            asyncio.to_thread(
                stage_merged_codex_home,
                profile_home,
                member_home_root,
                self.skill_directories,
                isolate_skills=True,
                cwd=self.agent_working_directory,
            )
        )
        try:
            isolated_home = await asyncio.shield(staging)
        except asyncio.CancelledError:
            # Keep lifecycle ownership until the worker stops writing to this member's home.
            await staging
            raise
        resolved_profile_home = profile_home.resolve()
        self.last_profile_home = resolved_profile_home
        self._prepare_cross_workspace_resume_if_needed(
            profile_home=resolved_profile_home,
            isolated_home=isolated_home,
        )
        settings = [
            *self.NON_INTERACTIVE_SETTINGS,
            "-c",
            "allow_symlinked_codex_home=true",
            *_codex_project_doc_isolation_args(
                self.agent_working_directory,
                self.context_scope_root,
            ),
            *self.permission_settings(),
            *self.subagent_settings(),
            *self.tool_mcp_args(),
        ]
        if (
            "CODEX_SQLITE_HOME" not in os.environ
            and isolated_home.resolve() != resolved_profile_home
        ):
            resolved_profile_home.mkdir(mode=0o700, parents=True, exist_ok=True)
            settings.extend(["-c", f"sqlite_home={json.dumps(str(resolved_profile_home))}"])
        self.launched_max_subagents = self.agent_config.max_subagents
        self.launched_context_settings = self.agent_config.auto_compact_tokens
        self.launched_system_prompt = self.effective_system_prompt()
        self.launched_directories = self.accessible_directories()
        self.launched_skill_directories = self.skill_directories
        self.acknowledge_profile_reload()
        profile_env_overrides = {
            k: v
            for k, v in harness_launch_environment_overrides(
                "codex", profile_id=member_profile_id
            ).items()
            if k != "CODEX_HOME"
        }
        session_key_overrides = {
            k: v for k, v in self.member_session_key_overrides().items() if k != "CODEX_HOME"
        }
        # Skills are materialized directly into `isolated_home/skills/` by `stage_merged_codex_home`.
        await server.start(
            await self.ensure_installed(),
            settings,
            codex_home=str(isolated_home),
            cwd=self.agent_working_directory,
            env_overrides={**profile_env_overrides, **session_key_overrides},
        )
        return server

    def permission_settings(self) -> list[str]:
        """Return native Codex `-c` sandbox overrides (read-only lock or writable roots)."""
        if self.subagent_read_only:
            return ["-c", 'sandbox_mode="read-only"']
        writable_roots = [str(directory) for directory in self.accessible_directories()]
        if not writable_roots:
            return []
        return [
            "-c",
            f"sandbox_workspace_write.writable_roots={json.dumps(writable_roots)}",
        ]

    def subagent_settings(self) -> list[str]:
        """Return native Codex `-c` overrides enforcing `max_subagents` and single-level depth."""
        limit = (
            self.agent_config.max_subagents
            if self.agent_config.max_subagents is not None
            else AgentConfig.DEFAULT_MAX_SUBAGENTS
        )
        if limit <= 0:
            return [
                "-c",
                "features.multi_agent=false",
                "-c",
                "features.multi_agent_v2=false",
            ]
        return ["-c", f"agents.max_threads={limit}", "-c", "agents.max_depth=1"]

    def build_launch_command(
        self,
        executable: Path,
        *,
        system_prompt: str | None = None,
    ) -> list[str]:
        """Return the `codex --remote ... resume <thread_id>` argv attaching the TUI to `app_server`."""
        if (
            self.app_server is None
            or self.app_server.url is None
            or self.app_server.thread_id is None
        ):
            raise RuntimeError("Open the Codex member's thread before attaching the TUI.")
        return [
            str(executable),
            *self.NON_INTERACTIVE_SETTINGS,
            "--remote",
            self.app_server.url,
            "--remote-auth-token-env",
            CodexAppServer.TOKEN_ENV,
            "resume",
            self.app_server.thread_id,
        ]

    def on_session_credentials_updated(self) -> None:
        """Clear cached native `app-server` config when dormant credentials change."""
        self.launched_auto_compact_tokens = None
        self.last_native_config = None
        self.last_codex_home = None

    def refresh_agent_config(self) -> None:
        """Schedule an `app_server` restart on the next idle boundary when subagent, compaction, directory, prompt, or account profile changes."""
        super().refresh_agent_config()
        if self.sync_profile_reload_if_needed():
            self.on_session_credentials_updated()
        current_context = self.agent_config.auto_compact_tokens
        if self.launched_context_settings != current_context:
            self.launched_auto_compact_tokens = None
        if self.app_server is not None and (
            self.launched_max_subagents != self.agent_config.max_subagents
            or self.launched_context_settings != current_context
            or self.launched_system_prompt != self.effective_system_prompt()
            or self.launched_skill_directories != self.skill_directories
        ):
            self.config_restart_pending = True

    def launch_environment(self) -> dict[str, str | None]:
        """Pass `CODEX_HOME`, session key or isolated profile overrides, and the WebSocket token."""
        # Cache telemetry can sample the runtime before the initialize reply supplies codexHome.
        if self.app_server is None or not hasattr(self.app_server, "codex_home"):
            raise RuntimeError("Start the Codex app-server before attaching the TUI.")
        return {
            **harness_launch_environment_overrides(
                "codex",
                profile_id=self.resolve_member_oauth_profile_id(),
            ),
            **self.member_session_key_overrides(),
            "CODEX_HOME": str(self.app_server.codex_home),
            CodexAppServer.TOKEN_ENV: self.app_server.token,
        }

    def has_live_headless_process(self) -> bool:
        """Return whether the codex daemon can accept another turn."""
        return (
            self.app_server is not None
            and self.app_server.connection is not None
            and self.app_server.mcp_startup_error is None
        )

    async def open_headless_turn(self) -> bool:
        """Start `CodexAppServer` directly without spawning a `codex --remote` PTY client."""
        if self.app_server is not None and (
            self.app_server.connection is None or self.app_server.mcp_startup_error is not None
        ):
            await self.close_app_server()
        if self.app_server is None:
            await self.open_conversation()
            return True
        if self.app_server.thread_id is None:
            server = self.app_server
            accessible = self.accessible_directories()
            server.writable_roots = (
                ()
                if self.subagent_read_only
                else tuple(dict.fromkeys(str(directory) for directory in accessible))
            )
            self.launched_directories = accessible
            self.launched_system_prompt = self.effective_system_prompt()
            if self.last_profile_home is not None:
                self._prepare_cross_workspace_resume_if_needed(
                    profile_home=self.last_profile_home,
                    isolated_home=server.codex_home,
                )
            try:
                opening = asyncio.create_task(self.bind_conversation(server, existing=None))
                try:
                    await asyncio.shield(opening)
                except asyncio.CancelledError:
                    await opening
                    raise
            except BaseException:
                await self.close_app_server()
                raise
        return True

    def _clear_thread_handles(self) -> None:
        self.thread = None
        self.saved_thread_id = None
        self.launched_auto_compact_tokens = None
        with suppress(OSError):
            self.get_agent_file_path(".workspace-scope").unlink(missing_ok=True)
        with suppress(OSError):
            self.get_agent_file_path(".instructions.md").unlink(missing_ok=True)

    def _prepare_cross_workspace_resume_if_needed(
        self,
        *,
        profile_home: Path,
        isolated_home: Path,
    ) -> None:
        """Strip foreign-Workspace `encrypted_content` before resuming an existing thread on a new account."""
        id_record = self.get_agent_file_path(".id")
        try:
            existing_tid = member_thread_id(self.workflow_directory, id_record)
        except (OSError, ValueError, sqlite3.Error):
            existing_tid = None
        current_scope = _codex_workspace_scope_id(profile_home)
        scope_file = self.get_agent_file_path(".workspace-scope")
        if existing_tid is not None:
            prior_scope = (
                scope_file.read_text(encoding="utf-8", errors="replace").strip()
                if scope_file.is_file()
                else ""
            )
            prior_sqlite = None
            with suppress(OSError, sqlite3.Error):
                prior_sqlite = recorded_member_sqlite_home(self.workflow_directory, id_record)
            sqlite_switched = False
            if prior_sqlite is not None:
                with suppress(OSError):
                    sqlite_switched = prior_sqlite.resolve() != profile_home.resolve()
            scope_switched = bool(prior_scope and current_scope and prior_scope != current_scope)
            if scope_switched or (sqlite_switched and not prior_scope):
                stem = id_record.name.split(".", 1)[0]
                sub_ids = read_unique_lines(
                    self.harness_dir(self.workflow_directory) / f"{stem}.subagent-ids"
                )
                sanitize_codex_thread_encrypted_content(
                    (existing_tid, *sub_ids),
                    homes=(
                        profile_home,
                        isolated_home,
                        default_harness_config_dir("codex"),
                        self.harness_dir(self.workflow_directory),
                    ),
                    sqlite_homes=(
                        profile_home,
                        *([prior_sqlite] if prior_sqlite is not None else []),
                    ),
                )
        if current_scope:
            try:
                write_private_text(scope_file, current_scope + "\n")
            except OSError as error:
                logger.warning("Failed to persist Codex workspace scope {}: {}", scope_file, error)

    async def _sanitize_active_thread_after_encrypted_content_error(self) -> None:
        """Strip `encrypted_content` and close `app_server` when OpenAI rejects foreign ciphertext."""
        tid = self.native_session_id()
        if not tid:
            return
        id_record = self.get_agent_file_path(".id")
        stem = id_record.name.split(".", 1)[0]
        sub_ids = read_unique_lines(
            self.harness_dir(self.workflow_directory) / f"{stem}.subagent-ids"
        )
        homes: list[Path] = [
            default_harness_config_dir("codex"),
            self.harness_dir(self.workflow_directory),
        ]
        if self.last_profile_home is not None:
            homes.insert(0, self.last_profile_home)
        if self.last_codex_home is not None:
            homes.insert(0, self.last_codex_home)
        await asyncio.to_thread(
            sanitize_codex_thread_encrypted_content,
            (tid, *sub_ids),
            homes=tuple(homes),
            sqlite_homes=tuple(homes),
        )
        await self.close_app_server()

    async def try_reset_conversation_in_place(self) -> bool | None:
        """Archive the active Codex thread and detach thread state on the warm `app-server`.

        Defers `bind_conversation` (including refreshing `writable_roots`, system prompt, and
        `.workspace-scope`) until `open_headless_turn()` sees `thread_id is None` on the next turn.
        """
        server = self.app_server
        if server is None or not self.has_live_headless_process() or self.turn_active:
            return None
        try:
            with suppress(OSError):
                await asyncio.to_thread(self.snapshot_active_thread)
            archived = await self.archive_active_conversation()
            self.pending_subagent_thread_ids.clear()
            server.reset_thread_state()
            return archived
        except (OSError, TimeoutError, WebSocketException, CodexAppServerError, sqlite3.Error):
            await self.close_app_server()
            return None

    async def archive_active_conversation(self) -> bool:
        """Archive the active Codex thread and clear in-memory thread handles."""
        archived = archive_member_thread(
            self.workflow_directory,
            self.get_agent_file_path(".id"),
        )
        self._clear_thread_handles()
        return archived

    async def purge_unsettled_conversation_files(self) -> bool:
        """Delete a zero-progress Turn-1 Codex thread binding without recording history."""
        await self.close_app_server()
        removed = await asyncio.to_thread(
            discard_member_thread,
            self.workflow_directory,
            self.get_agent_file_path(".id"),
        )
        self._clear_thread_handles()
        return removed

    def _on_app_server_tool_call_started(
        self,
        tool_name: str | None = None,
        tool_call_id: str | None = None,
    ) -> None:
        """Forward started Codex tool calls to turn telemetry and post-completion stray-tool guards."""
        self.record_tool_call(tool_name)
        self.notify_post_completion_tool_call(
            tool_name=tool_name,
            tool_call_id=tool_call_id,
        )

    def stall_timeout_category(self) -> Literal["background", "tool", "idle"]:
        """Classify active Codex wait state for centralized headless stall monitoring."""
        if self.app_server is not None and (
            bool(self.app_server.in_flight_items)
            or self.app_server.compacting
            or self.app_server.active_subagents_count() > 0
        ):
            return "tool"
        return "idle"

    async def abort_and_archive_turn(self, *, reason: str | None = None) -> bool:
        """Kill `codex app-server` and its child tool/subagent tree out-of-band on turn timeout/abort and archive thread."""
        if reason:
            logger.debug("Aborting Codex turn for {} (reason={})", self.agent_name, reason)
        async with self.lifecycle, self.preempt_lock:
            self.abort_in_progress = True
            self.abort_done_event.clear()
            finalized = False
            try:
                with suppress(OSError):
                    await asyncio.to_thread(self.snapshot_active_thread)
                if not self.headless_active and not self.dormant:
                    with suppress(OSError, subprocess.CalledProcessError, RuntimeError):
                        await super().stop_agent_runtime(fast=True)
                await self.close_app_server()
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

    async def _deliver_message(
        self,
        message: str,
        delivery: DeliveryMode,
        *,
        sender: str = "workflow",
        claim_token: str | None = None,
    ) -> None:
        """Register and submit a queue, advisory steer, or preemptive steer over `self.app_server`."""
        _ = sender, claim_token
        if delivery is DeliveryMode.STEER_PREEMPT:
            needs_restart = False
            async with self.preempt_lock:
                server = self.app_server
                if (
                    self.closed
                    or self.abort_in_progress
                    or self.dormant
                    or server is None
                    or not self.turn_active
                ):
                    raise RuntimeError("Codex member has no active workflow turn to preempt.")
                try:
                    await server.preempt_and_steer_turn(message)
                    return
                except CodexAppServerError as error:
                    if not (
                        self.headless_active
                        and "turn/interrupt did not settle" in str(error).lower()
                    ):
                        raise
                    needs_restart = True
            if needs_restart:
                # Fallback for wedged foreground tools that ignored `turn/interrupt`: release
                # `preempt_lock` first, then acquire canonical `lifecycle -> preempt_lock -> message_lock`.
                restart_gate = asyncio.Event()
                async with self.lifecycle, self.preempt_lock, self.message_lock:
                    if self.closed or not self.headless_active or self.app_server is not server:
                        raise RuntimeError("Codex member closed or restarted during preemption.")
                    self.preempt_restart_event = restart_gate
                    try:
                        await self.close_app_server()
                        if self.closed or not self.headless_active:
                            raise RuntimeError("Codex member closed during preemption.")
                        await self.open_headless_turn()
                        reopened = self.app_server
                        if reopened is None or self.closed:
                            raise RuntimeError(
                                "Codex app-server failed to restart during preemption."
                            )
                        recovery_message = append_preempt_process_recovery_notice(message)
                        async with reopened.register_input() as client_id:
                            await reopened.submit_message(client_id, recovery_message, "start")
                    finally:
                        self.preempt_restart_event = None
                        restart_gate.set()
            return
        mode: MessageDeliveryMode = "queue" if delivery is DeliveryMode.QUEUE else "steer"
        if self.dormant and mode == "steer":
            raise RuntimeError("Codex member has no active workflow turn to steer.")
        if mode == "queue":
            # EOF or MCP startup failure may arrive after the previous wait_for_settle returned.
            if self.app_server is not None and (
                self.app_server.connection is None or self.app_server.mcp_startup_error is not None
            ):
                await self.recover_idle_server(self.app_server)
            await self.ensure_turn_ready()
            self.last_prompt_accepted = False
        server = self.app_server
        if server is None:
            raise RuntimeError("Start the Codex member before sending a message.")
        try:
            if mode == "steer":
                async with server.register_input() as client_id, self.message_lock:
                    if (
                        self.closed
                        or self.abort_in_progress
                        or self.dormant
                        or self.app_server is not server
                    ):
                        raise RuntimeError("The Codex member is no longer running.")
                    if not self.headless_active and await self.get_agent() is None:
                        raise RuntimeError("The Codex member is no longer running.")
                    # The workflow already bounds steering and queues undelivered notices.
                    await server.submit_message(client_id, message, "steer")
                    return
            async with asyncio.timeout(self.DISPATCH_TIMEOUT_SECONDS):
                while True:
                    # Wait for any preceding active/manual turn outside `message_lock` so
                    # concurrent steers or lifecycle recovery cannot deadlock.
                    await server.wait_for_idle_turn()
                    async with self.message_lock:
                        if (
                            self.closed
                            or self.abort_in_progress
                            or self.dormant
                            or self.app_server is not server
                        ):
                            raise RuntimeError("The Codex member is no longer running.")
                        if server.has_active_turn():
                            continue
                        if not self.headless_active and await self.get_agent() is None:
                            raise RuntimeError("The Codex member is no longer running.")
                        async with server.register_input() as client_id:
                            await server.submit_message(client_id, message, "start")
                            return
        except BaseException as error:
            if mode == "queue":
                timed_out = isinstance(error, TimeoutError)
                await asyncio.shield(self.recover_idle_server(server, timed_out=timed_out))
                if timed_out:
                    raise CodexAppServerError("Codex worker dispatch timed out.") from None
            raise

    async def recover_idle_server(self, server: CodexAppServer, *, timed_out: bool = False) -> None:
        """Release idle headless workers or let the workflow reconnect an unresponsive pane."""
        async with self.lifecycle, self.preempt_lock, self.message_lock:
            if (
                self.app_server is not server
                or self.closed
                or server.pending_inputs
                or server.in_flight_items
                or server.active_subagents_count()
            ):
                return
            if self.headless_active:
                await self.suspend_to_dormant_pane()
            elif timed_out or server.mcp_startup_error is not None:
                await self.close_app_server()

    @property
    def has_pending_prompt(self) -> bool:
        """Keep notices attached while a registered input has no native turn ID."""
        return self.app_server is not None and None in self.app_server.pending_inputs.values()

    @property
    def turn_active(self) -> bool:
        """Return whether `CodexAppServer` currently has queued or running workflow/operator items."""
        return self.turn_in_progress or (
            self.app_server is not None
            and (
                bool(self.app_server.pending_inputs)
                or bool(self.app_server.in_flight_items)
                or self.app_server.compacting
                or self.app_server.has_manual_active_turn()
            )
        )

    def mark_prompt_accepted(self) -> None:
        """Record that `CodexAppServer` committed the queued user message into its native thread."""
        self.last_prompt_accepted = True

    async def wait_for_settle(self) -> None:
        """Wait until `self.app_server` observes completion of all registered workflow inputs."""
        if self.abort_in_progress:
            await self.abort_done_event.wait()
        while True:
            if self.preempt_restart_event is not None:
                await self.preempt_restart_event.wait()
            server = self.app_server
            if server is None:
                raise RuntimeError("Submit a Codex message before waiting for settle.")
            try:
                await server.wait_for_settle()
                if self.preempt_restart_event is not None:
                    await self.preempt_restart_event.wait()
                    continue
                break
            except CodexAppServerError as error:
                if self.preempt_restart_event is not None:
                    await self.preempt_restart_event.wait()
                    continue
                if _is_encrypted_content_rejection(error):
                    await asyncio.shield(
                        self._sanitize_active_thread_after_encrypted_content_error()
                    )
                raise
            finally:
                if self.abort_in_progress:
                    await self.abort_done_event.wait()
                with suppress(OSError):
                    await asyncio.to_thread(self.snapshot_active_thread)
                if (
                    self.preempt_restart_event is None
                    and self.headless_active
                    and (server.connection is None or server.mcp_startup_error is not None)
                ):
                    await self.recover_idle_server(server)

    def is_operator_turn_busy(self) -> bool:
        """Return whether Codex is executing a workflow turn or an interactive manual operator turn."""
        return super().is_operator_turn_busy() or (
            self.app_server is not None and self.app_server.has_manual_active_turn()
        )

    async def wait_for_operator_turn(self) -> None:
        """Wait for any running manual operator turn on `CodexAppServer` to settle."""
        await super().wait_for_operator_turn()
        if self.dormant or self.headless_active or self.app_server is None:
            return
        await self.app_server.wait_for_manual_turns()

    async def interrupt_completed_turn(self, *, force: bool = False) -> None:
        """Interrupt an idle (or forced post-exit) Codex turn in place via `turn/interrupt`."""
        if self.app_server is not None:
            await self.app_server.interrupt_completed_turns(force=force)

    async def stop_agent_runtime(self, *, fast: bool = False) -> None:
        """Stop the attached TUI pane, then close the member `CodexAppServer` and its tool processes.

        Runs on close, reconnect, and failed-start rollback; the thread stays on disk for resume.
        """
        try:
            await super().stop_agent_runtime(fast=fast)
        finally:
            await self.close_app_server()

    async def close_app_server(self) -> None:
        """Detach the server before shutdown so later dispatches cannot reuse it."""
        server, self.app_server = self.app_server, None
        if server is not None:
            await server.close()

    @classmethod
    def has_saved_member(
        cls,
        workflow_directory: Path,
        workgroup_name: str,
        agent_name: str,
    ) -> bool:
        """Return whether this Codex member owns an active, stashed, or archived native thread."""
        record = cls.member_file_path(workflow_directory, workgroup_name, agent_name, ".id")
        with suppress(OSError, sqlite3.Error, ValueError):
            if member_thread_id(workflow_directory, record) is not None:
                return True
        base = record.with_suffix("")
        parent = base.parent
        with suppress(OSError):
            if parent.is_dir():
                if (
                    any(parent.glob(f"{base.name}.scope-*.id"))
                    or (parent / f"{base.name}.history-ids").is_file()
                ):
                    return True
                sessions_mirror = parent / "sessions"
                if record.is_file() and sessions_mirror.is_dir():
                    saved_id = record.read_text(encoding="utf-8", errors="replace").strip()
                    if saved_id and find_mirrored_codex_rollouts(sessions_mirror, (saved_id,)):
                        return True
        with suppress(OSError, sqlite3.Error), open_thread_index() as index:
            row = index.execute(
                "SELECT 1 FROM codex_thread_history WHERE workflow = ? AND member = ? LIMIT 1",
                (str(workflow_directory), record.name),
            ).fetchone()
            return row is not None
        return False

    def has_saved_conversation(self) -> bool:
        """Return whether this Codex member currently has an active thread in `codex_threads`."""
        try:
            record = self.get_agent_file_path(".id")
            return member_thread_id(self.workflow_directory, record) is not None
        except ValueError:
            return False

    async def is_healthy(self) -> bool:
        """Return whether `CodexAppServer`'s WebSocket and pane (or dormant state) are healthy."""
        if self.dormant:
            return await super().is_healthy()
        self.sync_profile_reload_if_needed()
        if self.config_restart_pending and not self.turn_active:
            return False
        if self.headless_active:
            return self.has_live_headless_process()
        return (
            self.app_server is not None
            and self.app_server.connection is not None
            and self.app_server.mcp_startup_error is None
            and await super().is_healthy()
        )

    def native_session_id(self) -> str | None:
        """Return this member's Codex `thread_id` (live on `self.thread` or persisted in `.id`)."""
        if self.thread is not None:
            self.saved_thread_id = self.thread.id
            return self.thread.id
        if self.saved_thread_id is not None:
            return self.saved_thread_id
        record = self.get_agent_file_path(".id")
        if not record.is_file():
            return None
        try:
            resolved = member_thread_id(self.workflow_directory, record)
        except (OSError, ValueError, sqlite3.Error):
            return None
        if resolved is not None:
            self.saved_thread_id = resolved
        return resolved

    def native_active_subagents(self) -> int:
        """Return the number of native Codex subagent threads currently running inside `app_server`."""
        if self.closed or self.dormant or self.app_server is None:
            return 0
        return self.app_server.active_subagents_count()

    def notify_subagent_activity(self) -> None:
        """Publish updated live subagent counts when native Codex subagent threads start or finish."""
        if self.on_model_selection_changed is not None:
            self.on_model_selection_changed()

    def record_subagent_thread(self, subagent_thread_id: str) -> None:
        """Persist a native child subagent `thread_id` under this member for usage and cleanup."""
        if self.thread is None:
            self.pending_subagent_thread_ids.add(subagent_thread_id)
            return
        with suppress(OSError, sqlite3.Error):
            register_subagent_thread(
                self.workflow_directory,
                self.get_agent_file_path(".id"),
                subagent_thread_id,
                self.thread,
            )

    def conversation_files(self) -> tuple[Path, ...]:
        """Return rollout files belonging exclusively to this member's Codex thread(s)."""
        if self.thread is not None:
            return self.thread.record_files()
        try:
            return member_record_files(self.workflow_directory, self.get_agent_file_path(".id"))
        except (OSError, sqlite3.Error, ValueError):
            return ()

    def record_model_selection(self, model: object, effort: object = None) -> None:
        """Invalidate cached `app-server` compact budget when the active Codex model changes live."""
        prior_model = self.live_model_selection[0] if self.live_model_selection else None
        cleaned = model.strip() if isinstance(model, str) else ""
        if (
            cleaned
            and not (cleaned.startswith("<") and cleaned.endswith(">"))
            and cleaned != prior_model
        ):
            self.launched_auto_compact_tokens = None
        super().record_model_selection(model, effort)

    def effective_auto_compact_tokens(self) -> int:
        """Return Codex's effective auto-compaction threshold from `config/read`, or the target."""
        if self.launched_auto_compact_tokens is not None:
            return self.launched_auto_compact_tokens
        if self.last_native_config is not None:
            codex_home = self.last_codex_home or resolve_profile_config_dir(
                "codex",
                self.resolve_member_oauth_profile_id(),
            )
            active_model = configured_codex_model(
                self.last_native_config, self.model_selection()[0]
            )
            return resolve_codex_auto_compact_tokens(
                self.last_native_config,
                codex_home,
                active_model,
                auto_compact_tokens=self.agent_config.auto_compact_tokens,
            )
        return super().effective_auto_compact_tokens()

    @classmethod
    async def remove_workflow_storage(cls, workflow_directory: Path) -> None:
        """Delete native Codex threads owned by `workflow_directory` in reverse creation order."""
        executable = cls.find_executable()

        async def delete_group(
            home: str,
            sqlite_home: str,
            log_dir: str | None,
            thread_ids: Sequence[str],
        ) -> None:
            assert executable is not None
            resolved_target = resolve_recorded_codex_home(home, sqlite_home)
            if not resolved_target.is_dir():
                return
            server = CodexAppServer()
            settings = ["-c", f"sqlite_home={json.dumps(sqlite_home)}"]
            if log_dir is not None:
                settings.extend(["-c", f"log_dir={json.dumps(log_dir)}"])
            try:
                await server.start(executable, settings, codex_home=str(resolved_target))
                for thread_id in thread_ids:
                    try:
                        await server.request("thread/delete", {"threadId": thread_id})
                    except CodexAppServerError as error:
                        if str(error) != f"thread not found: {thread_id}":
                            raise
            finally:
                await server.close()

        await remove_codex_workflow_storage(
            workflow_directory,
            delete_external_threads=delete_group if executable is not None else None,
        )

    # -------------------------------------------------------------------------
    # Thread binding, MCP configuration, and credential probe helpers
    # -------------------------------------------------------------------------

    async def bind_conversation(
        self,
        server: CodexAppServer,
        existing: str | None,
    ) -> None:
        """Open and register the native thread, then persist it before attaching the TUI pane.

        Called under the startup cancellation shield by `open_conversation`. Registration precedes
        history persistence so cleanup retains ownership if preparing an empty thread fails.

        Binding flow:
            open thread --> register ownership --> name and persist history --> attach-ready
        """
        instructions_path = self.get_agent_file_path(".instructions.md")
        # Freeze `developerInstructions` across `thread/resume` so resumed Codex seats keep
        # their original cloud KV prompt prefix intact (deltas arrive as tail input instead).
        resume_developer_instructions = self.launched_system_prompt if existing is None else None
        thread = await server.open_member(
            thread_id=existing,
            developer_instructions=resume_developer_instructions,
            model=self.agent_config.model,
            effort=self.agent_config.effort,
            auto_compact_tokens=self.agent_config.auto_compact_tokens,
            working_directory=self.agent_working_directory,
        )
        if self.launched_system_prompt is not None and not (
            existing is not None and instructions_path.is_file()
        ):
            with suppress(OSError):
                write_private_text(instructions_path, self.launched_system_prompt)
        self.last_native_config = server.native_config
        self.last_codex_home = server.codex_home
        self.launched_auto_compact_tokens = server.last_auto_compact_tokens
        if existing is None:
            try:
                thread.register(self.workflow_directory, self.get_agent_file_path(".id"))
            except Exception:
                await server.request("thread/delete", {"threadId": thread.id})
                raise
        else:
            thread.register(
                self.workflow_directory,
                self.get_agent_file_path(".id"),
                replace_existing=True,
            )
        self.thread = thread
        if self.pending_subagent_thread_ids:
            queued_ids = tuple(self.pending_subagent_thread_ids)
            self.pending_subagent_thread_ids.clear()
            for child_thread_id in queued_ids:
                self.record_subagent_thread(child_thread_id)
        await server.prepare_thread(thread, self.session_display_name)

    def tool_mcp_args(self) -> list[str]:
        """Build `-c mcp_servers.forersi.*` overrides without modifying the user's `config.toml`."""
        options: list[str] = []
        for key, value in self.tool_stdio_server().items():
            options.extend(
                [
                    "-c",
                    f"mcp_servers.forersi.{key}={json.dumps(value, ensure_ascii=False)}",
                ]
            )
        if self.tools:
            options.extend(
                [
                    "-c",
                    f"mcp_servers.forersi.tool_timeout_sec={LOOPBACK_MCP_TIMEOUT_SECONDS}",
                ]
            )
        return options

    def snapshot_active_thread(self) -> None:
        """Mirror only this member's active Codex thread and its subagents into workflow storage."""
        snapshot_codex_member_thread(
            self.workflow_directory,
            self.harness_dir(self.workflow_directory),
            self.get_agent_file_path(".id"),
            active_thread=self.thread,
            pending_subagent_ids=self.pending_subagent_thread_ids,
        )

    @classmethod
    def snapshot_portable_storage(cls, workflow_directory: Path) -> None:
        """Snapshot external Codex rollout JSONL files and thread history into `workflow_directory`."""
        snapshot_codex_portable_storage(workflow_directory, cls.harness_dir(workflow_directory))

    @classmethod
    def reconcile_relocated_storage(cls, workflow_directory: Path) -> None:
        """Reconcile relocated `member-*.id` files against `codex_threads` and local rollout files."""
        reconcile_codex_relocated_storage(workflow_directory, cls.harness_dir(workflow_directory))

    @classmethod
    async def is_authenticated(
        cls,
        executable: Path,
        *,
        codex_home: Path | None = None,
        ignore_ambient_api_key: bool = False,
    ) -> bool:
        """Check local Codex credentials/config first, falling back to a short-lived `CodexAppServer`."""
        profile_home = codex_home if codex_home is not None else resolve_profile_config_dir("codex")
        profile_home.mkdir(mode=0o700, parents=True, exist_ok=True)
        local_status = check_local_codex_auth(
            profile_home, ignore_ambient_api_key=ignore_ambient_api_key
        )
        if local_status is not None:
            return local_status
        is_default_home = True
        with suppress(OSError):
            is_default_home = (
                profile_home.resolve() == default_harness_config_dir("codex").resolve()
            )
        server = CodexAppServer()
        try:
            await server.start(
                executable,
                [],
                codex_home=str(profile_home),
                isolation_mode=(
                    "oauth" if (ignore_ambient_api_key or not is_default_home) else "default"
                ),
            )
            config = (await server.request("config/read", {"cwd": str(Path.cwd())}))["config"]
            provider_name = config.get("model_provider")
            if isinstance(provider_name, str):
                providers = config.get("model_providers") or {}
                env_key = (
                    (providers.get(provider_name) or {}).get("env_key")
                    if isinstance(providers, dict)
                    else None
                )
                if isinstance(env_key, str) and env_key and not os.environ.get(env_key):
                    raise SystemExit(
                        f"forersi: Codex model provider {provider_name!r} "
                        f"requires environment variable {env_key}."
                    )
            account = await server.request("account/read", {"refreshToken": False})
            return not account.get("requiresOpenaiAuth") or account.get("account") is not None
        finally:
            await server.close()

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
        """Resolve effective Codex model from explicit argument or isolated `CODEX_HOME/config.toml`."""
        _ = executable, timeout_seconds, context_scope_root, session_dir
        if model and model.strip():
            return model.strip()
        codex_home = resolve_profile_config_dir("codex")
        native = read_codex_config_toml(codex_home, ignore_project_config=True)
        return configured_codex_model(native, model)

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
        """Execute `codex exec --ephemeral --json` without persisting host threads."""
        resolved_cwd = cwd.resolve()
        resolved_scope = (context_scope_root or resolved_cwd).expanduser().resolve()
        effective_skills = tuple(
            dict.fromkeys(
                Path(d).expanduser().resolve()
                for d in skill_directories
                if Path(d).expanduser().is_dir()
            )
        )
        add_dir_args: list[str] = []
        for item in dict.fromkeys(
            (
                *(Path(d).expanduser().resolve() for d in extra_directories if Path(d).exists()),
                *effective_skills,
            )
        ):
            if item != resolved_cwd:
                add_dir_args.extend(["--add-dir", str(item)])
        sandbox_mode = "read-only" if read_only else "workspace-write"
        with agent_accessible_temp_dir(prefix="forersi-codex-sub-") as tmp_path:
            key_entry, resolved_session_dir, effective_profile, key_overrides = (
                resolve_ephemeral_subagent_auth(
                    "codex",
                    cwd=cwd,
                    context_scope_root=context_scope_root,
                    extra_directories=extra_directories,
                    prompt=prompt,
                    model=model,
                    profile_id=profile_id,
                    session_dir=session_dir,
                    slot_root=tmp_path,
                )
            )
            if key_entry is not None:
                raw_key_home = key_overrides.get("CODEX_HOME")
                codex_home = (
                    Path(raw_key_home)
                    if raw_key_home
                    else materialize_session_key_home(
                        "codex",
                        resolved_session_dir,
                        key_entry,
                        slot_root=tmp_path if resolved_session_dir is None else None,
                    )
                )
            else:
                codex_home = resolve_profile_config_dir("codex", effective_profile)
            resolved_codex_home = codex_home.resolve()
            last_msg_file = tmp_path / "last_message.txt"
            env_overrides: dict[str, str | None] = dict(key_overrides)
            merged_home = stage_merged_codex_home(
                codex_home,
                tmp_path,
                effective_skills,
                isolate_skills=True,
                cwd=resolved_cwd,
            )
            env_overrides["CODEX_HOME"] = str(merged_home)
            native = read_codex_config_toml(merged_home, ignore_project_config=True)
            effective_model = configured_codex_model(native, model)
            context_overrides = codex_context_config_overrides(
                native,
                merged_home,
                effective_model,
                auto_compact_tokens=auto_compact_tokens,
            )
            context_args: list[str] = []
            for key, value in context_overrides.items():
                context_args.extend(["-c", f"{key}={value}"])
            context_args.extend(_codex_project_doc_isolation_args(resolved_cwd, resolved_scope))
            if read_only:
                context_args.extend(["-c", 'web_search="disabled"'])
            context_args.extend(["-c", "allow_symlinked_codex_home=true"])
            if "CODEX_SQLITE_HOME" not in os.environ:
                resolved_codex_home.mkdir(mode=0o700, parents=True, exist_ok=True)
                context_args.extend(["-c", f"sqlite_home={json.dumps(str(resolved_codex_home))}"])
            cmd = [
                str(executable),
                "exec",
                "--ephemeral",
                "--json",
                "--ignore-rules",
                "--skip-git-repo-check",
                "-C",
                str(cwd),
                *add_dir_args,
                "-s",
                sandbox_mode,
                "-o",
                str(last_msg_file),
                "-c",
                "features.multi_agent=false",
                "-c",
                "features.multi_agent_v2=false",
                *cls.NON_INTERACTIVE_SETTINGS,
                *context_args,
            ]
            if model is not None:
                cmd.extend(["-m", model])
            if effort is not None:
                cmd.extend(["-c", f"model_reasoning_effort={json.dumps(effort)}"])
            cmd.append("-")
            budget_exceeded = False
            live_cost_usd = 0.0
            live_model = effective_model

            def _observe_codex_budget(raw_line: str) -> bool:
                nonlocal budget_exceeded, live_cost_usd, live_model
                if max_cost_usd is None:
                    return False
                stripped = raw_line.strip()
                if not stripped.startswith("{"):
                    return False
                try:
                    event = json.loads(stripped)
                except ValueError:
                    return False
                if not isinstance(event, dict):
                    return False
                if isinstance(raw_m := event.get("model"), str) and raw_m.strip():
                    live_model = raw_m.strip()
                if event.get("type") == "turn.completed" and isinstance(
                    usage := event.get("usage"), dict
                ):
                    raw_in = int_field(usage, "input_tokens")
                    cr = max(0, int_field(usage, "cached_input_tokens"))
                    cw = max(0, int_field(usage, "cache_write_input_tokens"))
                    turn_in = max(0, raw_in - cr - cw)
                    turn_out = max(0, int_field(usage, "output_tokens"))
                    if turn_in + cr + cw + turn_out > 0:
                        turn_cost, priced = estimate_call_cost(
                            live_model,
                            input_tokens=turn_in,
                            cache_read_tokens=cr,
                            cache_write_tokens=cw,
                            output_tokens=turn_out,
                            peak_input_tokens=turn_in + cr + cw,
                        )
                        if priced:
                            live_cost_usd += turn_cost
                            if live_cost_usd > max_cost_usd:
                                budget_exceeded = True
                                return True
                return False

            stdout, stderr, code, timed_out = await run_headless_cli(
                cmd,
                cwd=cwd,
                stdin_text=prompt,
                env=apply_harness_profile_environment(
                    "codex",
                    profile_id=effective_profile,
                    extra_overrides=env_overrides,
                ),
                timeout_seconds=timeout_seconds,
                stop_on_stdout_line=_observe_codex_budget if max_cost_usd is not None else None,
            )
            last_msg = (
                last_msg_file.read_text(encoding="utf-8", errors="replace").strip()
                if last_msg_file.is_file()
                else ""
            )
        parsed = parse_codex_ephemeral_jsonl(
            stdout, fallback_model=effective_model, fallback_text=last_msg
        )
        if budget_exceeded:
            return replace(parsed, budget_exceeded=True)
        if timed_out:
            return replace(parsed, timed_out=True)
        if parsed.error_message or code != 0:
            detail = (
                parsed.error_message or (stderr or stdout).strip()[-1200:] or f"exit status {code}"
            )
            raise EphemeralSubagentError(
                f"Ephemeral `codex exec` failed: {detail}",
                partial_result=parsed,
            )
        return parsed


def _codex_project_doc_isolation_args(cwd: Path, scope_root: Path) -> tuple[str, ...]:
    """Return `-c project_doc_max_bytes=0` when `cwd` lacks its own doc/git root inside `scope_root`."""
    resolved_cwd = cwd.expanduser().resolve()
    resolved_scope = scope_root.expanduser().resolve()
    scoped_dirs = [
        directory
        for directory in (resolved_cwd, *resolved_cwd.parents)
        if directory.is_relative_to(resolved_scope)
    ]
    if not any((directory / ".git").exists() for directory in scoped_dirs) and not any(
        (directory / doc_name).is_file()
        for directory in scoped_dirs
        for doc_name in ("AGENTS.md", "AGENTS.override.md")
    ):
        return ("-c", "project_doc_max_bytes=0")
    return ()


def unwrap_windows_codex_shim(executable: Path, *, machine: str | None = None) -> Path | None:
    """Resolve the bundled native `codex.exe` behind a Windows npm, pnpm, or Yarn `.cmd`/`.bat` shim.

    Called by `CodexAgentRuntime.find_executable()`. Inspects both the sibling `node_modules`
    layout next to `executable` and any `@openai/codex` package root referenced inside the batch
    shim (resolving pnpm/Yarn junctions so sibling `@openai/codex-win32-*` packages are found).
    Returns `None` when `executable` is a standalone wrapper without a bundled `codex.exe`.
    """
    raw_arch = (machine if machine is not None else platform.machine()).lower()
    architecture = "arm64" if raw_arch in {"arm64", "aarch64"} else "x64"
    triple = "aarch64" if architecture == "arm64" else "x86_64"

    raw_packages: list[Path] = [executable.parent / "node_modules" / "@openai" / "codex"]
    if executable.suffix.lower() in {".cmd", ".bat"} and executable.is_file():
        with suppress(OSError):
            shim_text = executable.read_text(encoding="utf-8", errors="ignore")[:16384]
            shim_dir = f"{executable.parent}{os.sep}"
            for match in SHIM_CODEX_PACKAGE_RE.finditer(shim_text):
                raw_ref = match.group(1) or match.group(2)
                if not raw_ref:
                    continue
                expanded = re.sub(
                    r"%(?:~dp0|dp0%)[\\/]*",
                    lambda _: shim_dir,
                    raw_ref,
                    flags=re.IGNORECASE,
                )
                expanded = os.path.expandvars(expanded).replace("\\", "/")
                candidate = Path(expanded)
                if not candidate.is_absolute():
                    candidate = executable.parent / candidate
                raw_packages.append(Path(os.path.normpath(candidate)))

    package_dirs: list[Path] = []
    for package_path in raw_packages:
        if package_path not in package_dirs:
            package_dirs.append(package_path)
        with suppress(OSError):
            resolved = package_path.resolve()
            if resolved not in package_dirs:
                package_dirs.append(resolved)

    for package_dir in package_dirs:
        module_roots = [package_dir / "node_modules"]
        if package_dir.parent.name.lower() == "@openai":
            module_roots.append(package_dir.parent.parent)
        for root in module_roots:
            native = (
                root
                / "@openai"
                / f"codex-win32-{architecture}"
                / "vendor"
                / f"{triple}-pc-windows-msvc"
                / "bin"
                / "codex.exe"
            )
            if native.is_file():
                return native.absolute()
        for vendor_subdir in ("bin", "codex"):
            vendor_exe = (
                package_dir / "vendor" / f"{triple}-pc-windows-msvc" / vendor_subdir / "codex.exe"
            )
            if vendor_exe.is_file():
                return vendor_exe.absolute()
    return None


def parse_codex_ephemeral_jsonl(
    stdout: str,
    *,
    fallback_model: str | None = None,
    fallback_text: str = "",
) -> EphemeralSubagentResult:
    """Extract final assistant text, error state, and normalized per-turn usage from `codex exec --json`."""
    import math

    detected_model = fallback_model
    messages: list[str] = []
    last_error: str | None = None
    input_tokens = 0
    cache_read_tokens = 0
    cache_write_tokens = 0
    output_tokens = 0
    accumulated_cost_usd = 0.0
    has_priced_turn = False
    all_turns_priced = True
    completed_rounds = 0
    overall_peak_input = 0

    turn_peak_prompt = 0
    turn_reasoning_items = 0
    turn_tool_items = 0
    turn_agent_messages = 0
    saw_tool_since_last_assistant = False

    def _reset_turn_counters() -> None:
        nonlocal turn_peak_prompt, turn_reasoning_items, turn_tool_items
        nonlocal turn_agent_messages, saw_tool_since_last_assistant
        turn_peak_prompt = 0
        turn_reasoning_items = 0
        turn_tool_items = 0
        turn_agent_messages = 0
        saw_tool_since_last_assistant = False

    for event in iter_jsonl_dicts(stdout):
        event_type = event.get("type")
        if isinstance(raw_model := event.get("model"), str) and raw_model:
            detected_model = raw_model
        if event_type == "turn.started":
            _reset_turn_counters()
        elif event_type in ("error", "turn.failed"):
            err_field = event.get("error")
            if isinstance(err_field, dict) and isinstance(err_field.get("message"), str):
                detail = str(err_field["message"]).strip()
            else:
                detail = str(event.get("message") or err_field or f"Codex {event_type}").strip()
            if detail:
                last_error = detail
        elif event_type == "item.completed" and isinstance(item := event.get("item"), dict):
            item_type = str(item.get("type") or "")
            if item_type in ("agent_message", "message"):
                turn_agent_messages += 1
                saw_tool_since_last_assistant = False
                if isinstance(item_text := item.get("text"), str):
                    messages.append(item_text.strip())
            elif item_type == "reasoning":
                turn_reasoning_items += 1
                saw_tool_since_last_assistant = False
            elif item_type in (
                "command_execution",
                "mcp_tool_call",
                "file_change",
                "web_search",
                "tool_call",
                "function_call",
            ):
                turn_tool_items += 1
                saw_tool_since_last_assistant = True
        elif event_type == "turn.completed" and isinstance(usage := event.get("usage"), dict):
            raw_input_tokens = int_field(usage, "input_tokens")
            cached_read = max(0, int_field(usage, "cached_input_tokens"))
            cached_write = max(0, int_field(usage, "cache_write_input_tokens"))
            turn_input = max(0, raw_input_tokens - cached_read - cached_write)
            turn_output = max(0, int_field(usage, "output_tokens"))
            input_tokens += turn_input
            cache_read_tokens += cached_read
            cache_write_tokens += cached_write
            output_tokens += turn_output

            # `turn.completed` summarizes an entire multi-tool turn; determine single-call peak
            # prompt size so multi-round turns never falsely trip 272K+ long-context pricing.
            explicit_peak = max(
                turn_peak_prompt,
                int_field(usage, "last_input_tokens"),
                int_field(usage, "peak_input_tokens"),
                int_field(usage, "max_input_tokens"),
            )
            if isinstance(last_u := usage.get("last_token_usage"), dict):
                explicit_peak = max(explicit_peak, int_field(last_u, "input_tokens"))
            if turn_reasoning_items > 0:
                est_rounds = turn_reasoning_items + (1 if saw_tool_since_last_assistant else 0)
            elif turn_tool_items > 0:
                est_rounds = turn_tool_items + max(1, turn_agent_messages)
            else:
                est_rounds = max(1, turn_agent_messages)
            completed_rounds += est_rounds
            if explicit_peak > 0:
                turn_tier_peak = min(raw_input_tokens, explicit_peak)
            elif est_rounds > 1:
                turn_tier_peak = math.ceil(raw_input_tokens / est_rounds)
            else:
                turn_tier_peak = raw_input_tokens
            overall_peak_input = max(overall_peak_input, turn_tier_peak)

            if turn_input + cached_read + cached_write + turn_output > 0:
                turn_cost, turn_priced = estimate_call_cost(
                    detected_model,
                    input_tokens=turn_input,
                    cache_read_tokens=cached_read,
                    cache_write_tokens=cached_write,
                    output_tokens=turn_output,
                    peak_input_tokens=turn_tier_peak,
                )
                accumulated_cost_usd += turn_cost
                has_priced_turn = True
                if not turn_priced:
                    all_turns_priced = False
            _reset_turn_counters()
        elif event_type == "event_msg" and isinstance(payload := event.get("payload"), dict):
            payload_type = payload.get("type")
            if payload_type == "agent_message" and isinstance(
                message_text := payload.get("message"), str
            ):
                messages.append(message_text.strip())
            elif (
                payload_type == "token_count"
                and isinstance(info := payload.get("info"), dict)
                and isinstance(last_usage := info.get("last_token_usage"), dict)
            ):
                turn_peak_prompt = max(turn_peak_prompt, int_field(last_usage, "input_tokens"))
            elif payload_type == "error":
                err_msg = str(payload.get("message") or payload.get("error") or "").strip()
                if err_msg:
                    last_error = err_msg

    final_text = fallback_text.strip() or (
        "\n\n".join(message for message in messages if message) if messages else ""
    )
    return EphemeralSubagentResult(
        harness="codex",
        model=detected_model,
        output=final_text,
        input_tokens=input_tokens,
        cache_read_tokens=cache_read_tokens,
        cache_write_tokens=cache_write_tokens,
        output_tokens=output_tokens,
        completed_rounds=completed_rounds,
        accumulated_cost_usd=accumulated_cost_usd if has_priced_turn else None,
        is_priced=all_turns_priced,
        peak_input_tokens=overall_peak_input if overall_peak_input > 0 else None,
        error_message=last_error,
    )


def check_local_codex_auth(
    codex_home: Path | None = None,
    *,
    ignore_ambient_api_key: bool = False,
) -> bool | None:
    """Inspect `$CODEX_HOME/{config.toml,auth.json}` directly when unambiguous; return `None` to fall back."""
    resolved_home = codex_home if codex_home is not None else resolve_profile_config_dir("codex")
    if (Path.cwd() / ".codex" / "config.toml").is_file():
        return None
    config: dict[str, object] = {}
    config_file = resolved_home / "config.toml"
    if config_file.is_file():
        try:
            config = tomllib.loads(config_file.read_text(encoding="utf-8"))
        except (OSError, tomllib.TOMLDecodeError):
            return None

    provider_name = config.get("model_provider")
    if isinstance(provider_name, str) and provider_name != "openai":
        providers = config.get("model_providers")
        provider_cfg = providers.get(provider_name) if isinstance(providers, dict) else None
        if not isinstance(provider_cfg, dict):
            return None
        env_key = provider_cfg.get("env_key")
        if isinstance(env_key, str) and env_key:
            if not os.environ.get(env_key):
                raise SystemExit(
                    f"forersi: Codex model provider {provider_name!r} "
                    f"requires environment variable {env_key}."
                )
            return True
        if provider_cfg.get("requires_openai_auth") is False:
            return True

    is_default_home = True
    with suppress(OSError):
        is_default_home = resolved_home.resolve() == default_harness_config_dir("codex").resolve()
    if (
        is_default_home
        and not ignore_ambient_api_key
        and os.environ.get("OPENAI_API_KEY", "").strip()
    ):
        return True
    if not is_default_home and not (resolved_home / "auth.json").is_file():
        return False
    if config.get("cli_auth_credentials_store") == "keyring":
        return None
    auth_file = resolved_home / "auth.json"
    if not auth_file.is_file():
        return None
    try:
        auth = json.loads(auth_file.read_bytes())
    except (OSError, ValueError):
        return None
    if not isinstance(auth, dict):
        return None
    api_key = auth.get("OPENAI_API_KEY")
    if isinstance(api_key, str) and api_key.strip():
        return True
    tokens = auth.get("tokens")
    if isinstance(tokens, dict) and any(
        isinstance(tokens.get(k), str) and tokens[k].strip()
        for k in ("access_token", "refresh_token", "id_token")
    ):
        return True
    return None


def _codex_workspace_scope_id(profile_home: Path) -> str:
    """Return a deterministic OpenAI Workspace or credential digest for `profile_home`."""
    auth_file = profile_home / "auth.json"
    if auth_file.is_file():
        with suppress(OSError, ValueError):
            auth = json.loads(auth_file.read_bytes())
            if isinstance(auth, dict):
                tokens = auth.get("tokens")
                if isinstance(tokens, dict):
                    account_id = str(tokens.get("account_id") or "").strip()
                    if account_id:
                        return f"ws:{account_id}"
    is_default = True
    with suppress(OSError):
        is_default = profile_home.resolve() == default_harness_config_dir("codex").resolve()
    digest = inspect_profile_directory("codex", profile_home, is_default=is_default).fingerprint
    return f"fp:{digest}" if digest else ""


def _is_encrypted_content_rejection(error: BaseException) -> bool:
    """Return whether `error` indicates a cross-Workspace `encrypted_content` 400 API rejection."""
    detail = str(error).lower()
    return "encrypted_content" in detail or (
        "encrypted" in detail and ("reasoning" in detail or "decrypt" in detail or "400" in detail)
    )
