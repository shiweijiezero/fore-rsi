# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Prepare a new ForeRSI session, spawn detached hosts, and lazily hydrate retired member panes."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import tempfile
from collections.abc import Callable, Mapping, Sequence
from contextlib import ExitStack, suppress
from dataclasses import asdict, replace
from pathlib import Path
from threading import Thread
from time import monotonic
from typing import IO, TYPE_CHECKING, cast

import psutil
from loguru import logger

from forersi.agent_runtimes.usage.saved_transcript import (
    MAX_HYDRATED_MEMBER_PANES,
    cancel_lazy_pane_hydration,
)
from forersi.cli.validation import CliUsageError
from forersi.config import CanonicalHarness, Config, LoggingConfig, WorkflowConfig
from forersi.logging import setup_logging, validate_log_file_path
from forersi.sessions.location import (
    cleanup_session_agent_working_directories,
    discover_managed_inner_session_dirs,
    ensure_saved_session_agent_working_directory,
    resolve_local_workflow_spec_dir,
    split_workflow_spec_class_suffix,
)
from forersi.sessions.manager import (
    SessionLockedError,
    bind_session_storage,
    find_terminal_session,
    resolve_session_storage,
    session_startup,
    unbind_session_storage,
)
from forersi.sessions.portability import rebase_relocated_session_directory
from forersi.utils.paths import (
    remove_directory_tree,
    resolve_project_path,
    safe_expanduser,
    write_private_bytes,
)
from forersi.utils.process import (
    BACKGROUND_PROCESS_FLAGS,
    process_create_time,
    terminate_local_pid_tree_sync,
)
from forersi.utils.terminal import (
    run_terminal,
    send_forersi_command,
    terminal_attached_clients,
)
from forersi.workflow_runtimes.types import WorkflowState
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

if TYPE_CHECKING:
    from forersi.ui.tui.tui_runner import TuiRunner

__all__ = [
    "HOST_STARTUP_TIMEOUT_SECONDS",
    "MAX_HYDRATED_MEMBER_PANES",
    "cancel_lazy_pane_hydration",
    "detached_session_process_env",
    "mount_saved_member_panes",
    "reset_stopped_terminal_session",
    "resume_existing_workflow",
    "run_new_workflow",
    "spawn_detached_session_resume",
    "start_interactive_host",
    "strip_pause_after_cost_args",
    "validate_saved_session_budget_limits",
]

HOST_CONFIG_ENV_VAR = "FORERSI_HOST_CONFIG"
HOST_STARTUP_TIMEOUT_SECONDS = 60.0


async def run_new_workflow(
    config: Config,
    terminal: TuiRunner,
    arguments: Sequence[str],
    *,
    lock_held: bool = False,
    prevalidated_workflow: bool = False,
    prevalidated_references: bool = False,
) -> None:
    """Validate a new session, prepare CLI credentials, and start the detached workflow host.

    Startup flow:
        lock session name --> validate workflow, references, accounts & unused terminal
                          --> ensure CLI installed --> auth check || start terminal server
                          --> commit session account overrides & bind storage
                          --> prepare Work progress pane --> spawn detached host
                          --> wait for runtime/workflow.json
        [any startup error] --> rollback_failed_launch
    """
    from forersi.agent_runtimes import get_agent_runtime_class
    from forersi.workflow_runtimes.loader import (
        validate_workflow_spec,
        workflow_requires_agent_runtime,
    )

    name = cast(str, config.session)
    with ExitStack() as startup:
        if not lock_held:
            startup.enter_context(session_startup(name))
        config.output_dir = resolve_session_storage(name, config.output_dir)
        config.cache_dir = resolve_project_path(config.cache_dir)
        if config.logging.file is not None:
            config.logging.file = validate_log_file_path(resolve_project_path(config.logging.file))
        record = WorkflowRunner.session_record_path(config.output_dir, name)
        if record.exists():
            raise CliUsageError(
                f"Session {name!r} already exists; use 'forersi resume' or choose a new session name."
            )
        if not prevalidated_workflow:
            validate_workflow_spec(config.workflow.workflow_name)
        if not prevalidated_references and config.workflow.references:
            WorkflowRunner.resolve_reference_sessions(
                config.workflow.references,
                config.output_dir,
                cache_dir=config.cache_dir if "--cache-dir" in config.explicit_fields else None,
            )
        snapshot = await _ensure_unused_terminal_session(name)

        setup_logging(replace(config.logging, file=None))
        needs_runtime = workflow_requires_agent_runtime(config.workflow.workflow_name)
        if (
            needs_runtime
            and config.workflow.harness is None
            and not config.detach
            and sys.stdin.isatty()
            and (sys.stderr.isatty() or sys.stdout.isatty())
        ):
            config.workflow.harness = await _prompt_initial_harness_choice()
        _validate_cli_account_overrides(
            config,
            default_harness=config.workflow.harness_or_default,
            supplied_options=config.explicit_fields,
            require_explicit=False,
        )
        runtime_class = get_agent_runtime_class(config.workflow.harness_or_default)
        executable = await runtime_class.ensure_installed() if needs_runtime else Path()
        if (task := config.workflow.task) is not None:
            from forersi.workflow_runtimes.exploration_pool.starter_tasks import (
                builtin_task_name_for_path,
                resolve_task_path,
            )

            resolved_task = (
                task
                if (task.is_absolute() and task.is_file())
                else (resolve_task_path(task) or task.resolve())
            )
            config.workflow.task = resolved_task
            if builtin_task_name_for_path(resolved_task) is not None:
                config.workflow.workflow_name = _resolve_local_workflow_spec_for_host(
                    config.workflow.workflow_name
                )
                config.workflow.references = tuple(
                    str(safe_expanduser(ref).resolve()) if safe_expanduser(ref).is_dir() else ref
                    for ref in config.workflow.references
                )

        started = bound = False
        session_dir = WorkflowRunner.session_directory(config.output_dir, name)
        session_dir_existed = session_dir.exists()
        session_dir_was_empty = (
            session_dir_existed and session_dir.is_dir() and not any(session_dir.iterdir())
        )
        runtime_dir_existed = WorkflowRunner.runtime_directory(session_dir).exists()
        harnesses_dir_existed = WorkflowRunner.harnesses_directory(session_dir).exists()
        restore_account_overrides = _stage_cli_account_overrides(
            config,
            session_dir,
            default_harness=config.workflow.harness_or_default,
            supplied_options=config.explicit_fields,
            require_explicit=False,
        )
        try:
            if needs_runtime:
                ready, _ = await asyncio.gather(
                    runtime_class.can_open_standby(
                        model=config.workflow.entry_model,
                        session_dir=session_dir,
                    ),
                    _start_terminal_server_shielded(terminal),
                )
                if not ready:
                    if config.detach:
                        raise RuntimeError(
                            f"Detached startup requires pre-authenticated {runtime_class.harness_name!r} "
                            "credentials; sign in interactively first."
                        )
                    await runtime_class.ensure_authenticated(
                        executable,
                        model=config.workflow.entry_model,
                        session_dir=session_dir,
                    )
            else:
                await _start_terminal_server_shielded(terminal)
            bound = bind_session_storage(name, config.output_dir)
            workspace_id = await terminal.prepare()
            if config.pause_after_cost is not None:
                from forersi.workflow_runtimes.monitoring.budget_pacing import (
                    arm_operator_pause_after_cost,
                    collect_richer_session_usage,
                )

                initial_cost = (
                    collect_richer_session_usage(Path(config.workflow.attach_inner)).total.cost_usd
                    if config.workflow.attach_inner and Path(config.workflow.attach_inner).is_dir()
                    else 0.0
                )
                arm_operator_pause_after_cost(
                    session_dir,
                    config.pause_after_cost,
                    current_cost_usd=initial_cost,
                )
            await start_interactive_host(config, record, workspace_id, arguments, mode="run")
            started = True
            startup.close()
        finally:
            if not started:
                restore_account_overrides()
                await _rollback_failed_launch(
                    name,
                    config.output_dir,
                    record=record,
                    snapshot=snapshot,
                    bound=bound,
                    session_dir_existed=session_dir_existed,
                    session_dir_was_empty=session_dir_was_empty,
                    runtime_dir_existed=runtime_dir_existed,
                    harnesses_dir_existed=harnesses_dir_existed,
                )


async def resume_existing_workflow(
    config: Config,
    terminal: TuiRunner,
    arguments: Sequence[str],
    *,
    activate: bool = True,
    lock_held: bool = False,
) -> bool:
    """Attach to a running session, open a stopped session offline, or spawn a resumed host.

    Pure binary lifecycle: either 1 live host owns the session (`RUNNING`), or 0 hosts are alive.
    Opening a non-running session with `activate=False` starts only offline `Work progress` plus
    lazy dormant member panes (`return False`) with zero host process or `ToolMcpHost`.
    """
    from forersi.workflow_runtimes.loader import (
        validate_saved_workflow_session,
        validate_workflow_spec,
    )

    name = cast(str, config.session)
    supplied_options = config.explicit_fields

    with ExitStack() as startup:
        if not lock_held:
            startup.enter_context(session_startup(name))
        config.output_dir = resolve_session_storage(name, config.output_dir)
        session_dir = WorkflowRunner.session_directory(config.output_dir, name)
        rebase_relocated_session_directory(
            session_dir,
            output_dir=config.output_dir,
            cache_dir=config.cache_dir if "--cache-dir" in supplied_options else None,
        )
        record = WorkflowRunner.session_record_path(config.output_dir, name)
        try:
            session = WorkflowRunner.read_workflow_session(session_dir)
        except ValueError as error:
            raise RuntimeError(str(error)) from error
        if session is None:
            raise CliUsageError(f"Session {name!r} does not exist.")
        if session["session_name"] != name:
            raise CliUsageError(f"The saved workflow record does not belong to session {name!r}.")
        try:
            observed_state = WorkflowState(str(session.get("state", WorkflowState.UNKNOWN)))
        except ValueError as error:
            raise RuntimeError(str(error)) from error
        if observed_state == WorkflowState.UNKNOWN:
            raise CliUsageError(f"Session {name!r} has no known workflow state.")

        if config.logging.file is not None:
            config.logging.file = validate_log_file_path(resolve_project_path(config.logging.file))

        # Already running: validate read-only first, then commit overrides and wake live standby host.
        if observed_state == WorkflowState.RUNNING:
            if activate:
                default_harness = str(session.get("harness") or config.workflow.harness_or_default)
                validate_saved_session_budget_limits(config, session_dir)
                _validate_cli_account_overrides(
                    config,
                    default_harness=default_harness,
                    supplied_options=supplied_options,
                    require_explicit=True,
                )
                _apply_saved_session_budget_and_pause_state(config, session_dir)
                _apply_cli_account_overrides(
                    config,
                    session_dir,
                    default_harness=default_harness,
                    supplied_options=supplied_options,
                    require_explicit=True,
                    apply_concurrency_cap=True,
                )
            from forersi.cli.validation import RESUME_OVERRIDE_OPTIONS

            applied_live = (
                frozenset(
                    {
                        "--account-pool",
                        "--account-concurrency-cap",
                        "--account-profile",
                        "--budget",
                        "--timeout",
                        "--pause-after-cost",
                    }
                )
                if activate
                else frozenset()
            )
            ignored_flags = sorted(supplied_options & (RESUME_OVERRIDE_OPTIONS - applied_live))
            if ignored_flags:
                print(
                    f"forersi: warning: session {name!r} is already running; "
                    f"ignoring {', '.join(ignored_flags)}.",
                    file=sys.stderr,
                )
            setup_logging(config.logging)
            await terminal.start_server(saved=True)
            bind_session_storage(name, config.output_dir)
            await terminal.prepare()
            if activate:
                await send_forersi_command(name, "resume", session_dir=session_dir)
            return True

        try:
            _, workflow_spec, merged_workflow, resolved_cache = WorkflowRunner.resolve_saved_config(
                record,
                config.workflow,
                supplied_options,
                default_cache_dir=config.cache_dir if "--cache-dir" in supplied_options else None,
            )
        except ValueError as error:
            raise RuntimeError(str(error)) from error
        config.workflow = merged_workflow
        config.cache_dir = resolved_cache
        try:
            validate_workflow_spec(workflow_spec)
            validate_saved_workflow_session(workflow_spec, session_dir)
        except ValueError as error:
            raise RuntimeError(str(error)) from error
        if (
            isinstance(saved_wd := session.get("working_directory"), str)
            and Path(saved_wd).is_dir()
        ):
            os.chdir(saved_wd)

        setup_logging(replace(config.logging, file=None))
        if not activate:
            await reset_stopped_terminal_session(name)
            await terminal.start_server(saved=True)
            bind_session_storage(name, config.output_dir)
            workspace_id = await terminal.prepare()
            await mount_saved_member_panes(
                name,
                session_dir,
                workspace_id,
                workflow_state=observed_state.value,
                start_watcher=False,
            )
            return False

        # Validate budget/timeout and account specs read-only BEFORE auth; stage account-pool /
        # account-profile overrides with exact byte-level rollback so auth probes the requested
        # profiles cleanly, and commit concurrency cap + CWD + budget/pause strictly post-auth.
        default_harness = str(session.get("harness") or config.workflow.harness_or_default)
        validate_saved_session_budget_limits(config, session_dir)
        _validate_cli_account_overrides(
            config,
            default_harness=default_harness,
            supplied_options=supplied_options,
            require_explicit=True,
        )

        def _commit_post_auth_resume_state() -> None:
            ensure_saved_session_agent_working_directory(session_dir)
            if "--account-concurrency-cap" in supplied_options:
                from forersi.agent_runtimes.account_profiles import (
                    set_session_account_concurrency_cap,
                )

                set_session_account_concurrency_cap(
                    session_dir,
                    config.workflow.account_concurrency_cap,
                    sync_coupled_sessions=True,
                )
            _apply_saved_session_budget_and_pause_state(config, session_dir)

        restore_account_overrides = _stage_cli_account_overrides(
            config,
            session_dir,
            default_harness=default_harness,
            supplied_options=supplied_options,
            require_explicit=True,
        )
        started = False
        try:
            await _prepare_resume_runtimes(
                name,
                config,
                terminal,
                session_dir,
                workflow_spec=workflow_spec,
                merged_workflow=merged_workflow,
                post_auth_commit=_commit_post_auth_resume_state,
            )
            bind_session_storage(name, config.output_dir)
            workspace_id = await terminal.prepare()
            await start_interactive_host(
                config,
                record,
                workspace_id,
                arguments,
                mode="resume",
            )
            started = True
        finally:
            if not started:
                restore_account_overrides()
                try:
                    current = await find_terminal_session(name)
                    if current and (
                        current["running"] or current.get("connection_error") is not None
                    ):
                        await run_terminal(["session", "stop", "--", name], capture_output=True)
                except (OSError, subprocess.CalledProcessError):
                    logger.exception("Could not stop terminal after resume failed for {}", name)
        return True


async def mount_saved_member_panes(
    terminal_session_name: str,
    session_directory: Path,
    workspace_id: str,
    *,
    workflow_state: str = WorkflowState.STOPPED.value,
    max_hydrated: int = MAX_HYDRATED_MEMBER_PANES,
    start_watcher: bool = True,
) -> None:
    """Delegate offline saved-member mounting to the single lazy + LRU `saved_transcript` channel (#109)."""
    from forersi.agent_runtimes.usage.saved_transcript import (
        discover_saved_members,
    )
    from forersi.agent_runtimes.usage.saved_transcript import (
        mount_saved_member_panes as mount_lazy_saved_member_panes,
    )
    from forersi.workflow_runtimes.handoffs.roster import resolve_external_session_member_roster

    def _load_roster() -> list[tuple[str, str, str, str, str, int]]:
        pairs = discover_saved_members(session_directory)
        return resolve_external_session_member_roster(
            session_directory,
            workflow_state=workflow_state,
            session_live=False,
            saved_pairs=pairs,
        )

    roster = await asyncio.to_thread(_load_roster)
    if not roster:
        return
    member_states = {(wg, ag): state for wg, ag, state, _badge, _tp, _steps in roster}
    member_models = {(wg, ag): badge for wg, ag, _state, badge, _tp, _steps in roster}
    member_steps = {(wg, ag): max(0, int(steps)) for wg, ag, _state, _badge, _tp, steps in roster}
    await mount_lazy_saved_member_panes(
        terminal_session_name,
        session_directory,
        workspace_id,
        member_states=member_states,
        member_models=member_models,
        member_tool_calls=member_steps,
        max_hydrated=max_hydrated,
        start_watcher=start_watcher,
    )


def _open_private_binary_log(path: Path, *, append: bool) -> IO[bytes]:
    """Open a binary host log file with `0o600` permissions on POSIX."""
    flags = os.O_WRONLY | os.O_CREAT | (os.O_APPEND if append else os.O_TRUNC)
    flags |= int(getattr(os, "O_BINARY", 0))
    fd = os.open(path, flags, 0o600)
    try:
        if os.name != "nt":
            with suppress(OSError):
                os.chmod(path, 0o600)
        return os.fdopen(fd, "ab" if append else "wb")
    except BaseException:
        os.close(fd)
        raise


async def start_interactive_host(
    config: Config,
    record: Path,
    workspace_id: str,
    arguments: Sequence[str],
    *,
    mode: str = "run",
) -> None:
    """Spawn the detached workflow host subprocess and wait until it publishes `runtime/workflow.json`."""
    session_dir = WorkflowRunner.session_directory(config.output_dir, cast(str, config.session))
    log_path = validate_log_file_path(
        config.logging.file or WorkflowRunner.host_log_path(session_dir)
    )
    boot_log_path = log_path.with_name(".workflow-boot.log")
    host_env = detached_session_process_env(
        extra={HOST_CONFIG_ENV_VAR: _serialize_host_config(config)}
    )
    sanitized_args = strip_pause_after_cost_args(arguments)
    with _open_private_binary_log(boot_log_path, append=False) as boot_diagnostics:
        host = subprocess.Popen(
            [sys.executable, "-P", "-m", __name__, mode, workspace_id, *sanitized_args],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=boot_diagnostics,
            env=host_env,
            start_new_session=os.name != "nt",
            creationflags=subprocess.DETACHED_PROCESS if os.name == "nt" else 0,
        )

    try:
        expected_created_at: float | None = process_create_time(psutil.Process(host.pid))
    except psutil.Error:
        expected_created_at = None

    def record_published() -> bool:
        if not record.is_file():
            return False
        try:
            data = json.loads(record.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return False
        published_pid = data.get("pid")
        if published_pid == host.pid:
            if (
                expected_created_at is not None
                and data.get("process_created_at") != expected_created_at
            ):
                return False
        elif os.name == "nt" and isinstance(published_pid, int) and published_pid > 0:
            try:
                published = psutil.Process(published_pid)
                if process_create_time(published) != data.get("process_created_at") or not any(
                    parent.pid == host.pid
                    and (
                        expected_created_at is None
                        or process_create_time(parent) == expected_created_at
                    )
                    for parent in published.parents()
                ):
                    return False
            except psutil.Error:
                return False
        else:
            return False
        return data.get("state") in (
            WorkflowState.RUNNING.value,
            WorkflowState.COMPLETED.value,
            WorkflowState.STOPPED.value,
        )

    async def wait_for_record(*, deadline: float | None) -> bool:
        interval = 0.015
        while not record_published() and host.poll() is None:
            if deadline is not None and monotonic() >= deadline:
                return False
            await asyncio.sleep(interval)
            interval = min(WorkflowConfig.STOP_POLL_INTERVAL_SECONDS, interval * 1.8)
        return record_published()

    async def terminate_unstarted_host() -> None:
        if host.poll() is None:
            await asyncio.to_thread(
                terminate_local_pid_tree_sync,
                host.pid,
                grace_seconds=2.0,
                expected_create_time=expected_created_at,
            )
        with suppress(OSError):
            await asyncio.to_thread(host.wait)

    published = timed_out = False
    try:
        published = await wait_for_record(deadline=monotonic() + HOST_STARTUP_TIMEOUT_SECONDS)
        if not published and host.poll() is None:
            timed_out = True
            await terminate_unstarted_host()
    except asyncio.CancelledError:
        if os.name == "nt":
            await wait_for_record(deadline=monotonic() + 2.0)
            if record_published():
                await WorkflowRunner.stop_workflow_session(
                    cast(str, config.session), config.output_dir
                )
        await terminate_unstarted_host()
        raise

    status = host.poll()
    if timed_out or not published or (status is not None and status != 0):
        with suppress(OSError):
            if boot_log_path.is_file() and (boot_bytes := boot_log_path.read_bytes()):
                with _open_private_binary_log(log_path, append=True) as log_stream:
                    log_stream.write(boot_bytes)
            boot_log_path.unlink(missing_ok=True)
        if timed_out:
            raise RuntimeError(
                f"Workflow host did not publish startup state within {HOST_STARTUP_TIMEOUT_SECONDS:.0f}s; "
                f"see {log_path}."
            )
        raise RuntimeError(
            f"Workflow host exited with status {status} before startup finished; see {log_path}."
        )
    with suppress(OSError):
        boot_log_path.unlink(missing_ok=True)
    Thread(target=host.wait, daemon=True).start()


async def reset_stopped_terminal_session(name: str) -> None:
    """Stop any lingering terminal server for `name` and remove stale session/history snapshots (#64)."""
    result = await run_terminal(["session", "info", "--json"], name, capture_output=True)
    existing = json.loads(result.stdout)
    if existing["running"] or existing.get("connection_error") is not None:
        await run_terminal(["session", "stop", "--", name], capture_output=True)
    session_dir = Path(existing["session_dir"])
    (session_dir / "session.json").unlink(missing_ok=True)
    # `forersi-terminal` persists pane screen history at `session-history.json`, not `history.json`.
    (session_dir / "session-history.json").unlink(missing_ok=True)


async def _run_interactive_host(mode: str, workspace_id: str) -> None:
    """Run or resume the selected workflow inside `workspace_id` from the detached host subprocess."""
    from forersi.ui.tui.work_progress.runtime import consume_staged_runtime_pythonpath
    from forersi.workflow_runtimes.loader import create_workflow_runner

    consume_staged_runtime_pythonpath()
    serialized = os.environ.pop(HOST_CONFIG_ENV_VAR, None)
    if not serialized:
        raise RuntimeError(f"Missing {HOST_CONFIG_ENV_VAR} in detached workflow host.")
    config = _deserialize_host_config(serialized)
    if config.session is None:
        config.session = Config.DEFAULT_SESSION_NAME
    config.output_dir = resolve_session_storage(
        config.session, resolve_project_path(config.output_dir)
    )
    config.cache_dir = resolve_project_path(config.cache_dir)
    session_dir = WorkflowRunner.session_directory(config.output_dir, config.session)
    record = WorkflowRunner.session_record_path(config.output_dir, config.session)
    setup_logging(config.logging, interactive_log=WorkflowRunner.host_log_path(session_dir))
    with suppress(OSError), open(os.devnull, "wb") as null_stream:
        os.dup2(null_stream.fileno(), 2)
    supplied = config.explicit_fields
    explicit_elastic_slots = bool({"--elastic-slots", "--no-elastic-slots"} & supplied)
    explicit_drain_on_budget = bool({"--drain-on-budget", "--no-drain-on-budget"} & supplied)
    resume = mode == "resume"
    if resume:
        from forersi.workflow_runtimes.monitoring.budget_pacing import (
            clear_triggered_operator_pause_state,
        )

        clear_triggered_operator_pause_state(session_dir)
        if (saved := WorkflowRunner.read_workflow_session(session_dir)) is not None:
            saved_wd = saved.get("working_directory")
            if isinstance(saved_wd, str) and Path(saved_wd).is_dir():
                os.chdir(saved_wd)
        ensure_saved_session_agent_working_directory(session_dir)
        _, _, config.workflow, config.cache_dir = WorkflowRunner.resolve_saved_config(
            record,
            config.workflow,
            supplied,
            default_cache_dir=config.cache_dir if "--cache-dir" in supplied else None,
        )
    elif (task := config.workflow.task) is not None:
        from forersi.workflow_runtimes.exploration_pool.starter_tasks import (
            builtin_task_name_for_path,
            resolve_task_path,
        )

        resolved_task = resolve_task_path(task) or task.resolve()
        config.workflow.task = resolved_task
        if builtin_task_name_for_path(resolved_task) is not None:
            config.workflow.workflow_name = _resolve_local_workflow_spec_for_host(
                config.workflow.workflow_name
            )
    try:
        runner = create_workflow_runner(
            config,
            resume=resume,
            elastic_slots_configured=explicit_elastic_slots,
            drain_on_budget_configured=explicit_drain_on_budget,
        )
        await runner.run(workspace_id)
    except asyncio.CancelledError:
        raise
    except BaseException:
        logger.exception("Unhandled exception in detached workflow host for {!r}", config.session)
        raise
    finally:
        await cancel_lazy_pane_hydration(config.session)
        await _stop_unattached_terminal_on_host_exit(config.session, session_dir)


async def _prepare_resume_runtimes(
    name: str,
    config: Config,
    terminal: TuiRunner,
    session_dir: Path,
    *,
    workflow_spec: str,
    merged_workflow: WorkflowConfig,
    post_auth_commit: Callable[[], None] | None = None,
) -> None:
    """Validate CLI runtimes/auth and start a fresh terminal server before spawning resumed host."""
    from forersi.agent_runtimes import canonical_harness_name, get_agent_runtime_class
    from forersi.workflow_runtimes.exploration_pool.task import Task
    from forersi.workflow_runtimes.loader import workflow_requires_agent_runtime

    needs_runtime = workflow_requires_agent_runtime(workflow_spec)
    default_harness = canonical_harness_name(merged_workflow.harness_or_default)
    targets: list[tuple[str, str | None]] = (
        [(default_harness, merged_workflow.entry_model if default_harness == "pi" else None)]
        if needs_runtime
        else []
    )
    saved_rev = Task(session_dir, auto_start_clock=False).current_task if needs_runtime else None
    if needs_runtime and saved_rev is not None:
        for role_name, allocations in saved_rev.task_submission.agent_team.roles.items():
            if role_name == "Coordinator":
                continue
            for alloc in allocations:
                if alloc.quota != 0:
                    role_h = (
                        canonical_harness_name(alloc.harness)
                        if alloc.harness is not None
                        else default_harness
                    )
                    pair = (role_h, alloc.model if role_h == "pi" else None)
                    if pair not in targets:
                        targets.append(pair)

    resolved_targets = [
        (rt := get_agent_runtime_class(h), await rt.ensure_installed(), tm) for h, tm in targets
    ]
    await reset_stopped_terminal_session(name)
    *auth_ok, _ = await asyncio.gather(
        *(rt.can_open_standby(model=tm, session_dir=session_dir) for rt, _, tm in resolved_targets),
        _start_terminal_server_shielded(terminal),
    )
    for (rt, executable, tm), ok in zip(resolved_targets, auth_ok, strict=True):
        if not ok:
            if config.detach:
                raise RuntimeError(
                    f"Detached resume requires pre-authenticated {rt.harness_name!r} "
                    "credentials; sign in interactively first."
                )
            await rt.ensure_authenticated(executable, model=tm, session_dir=session_dir)

    if post_auth_commit is not None:
        post_auth_commit()


async def _ensure_unused_terminal_session(name: str) -> Path:
    result = await run_terminal(["session", "info", "--json"], name, capture_output=True)
    existing = json.loads(result.stdout)
    snapshot = Path(existing["session_dir"]) / "session.json"
    if (
        existing["running"]
        or existing.get("connection_error") is not None
        or snapshot.exists()
        or snapshot.is_symlink()
    ):
        raise SystemExit(
            f"forersi: A terminal session named {name!r} already exists; choose a new session name."
        )
    return snapshot


async def _start_terminal_server_shielded(terminal: TuiRunner) -> None:
    server = asyncio.create_task(terminal.start_server())
    try:
        await asyncio.shield(server)
    except asyncio.CancelledError:
        await asyncio.gather(server, return_exceptions=True)
        raise


def strip_pause_after_cost_args(arguments: Sequence[str]) -> list[str]:
    """Strip `--pause-after-cost` from argv before spawning detached or GPU-terminal child processes."""
    stripped: list[str] = []
    skip_next = False
    for token in arguments:
        if skip_next:
            skip_next = False
            continue
        opt, has_eq, _ = token.partition("=")
        if opt.replace("_", "-") == "--pause-after-cost":
            skip_next = not has_eq
            continue
        stripped.append(token)
    return stripped


def _serialize_host_config(config: Config) -> str:
    raw = asdict(config)
    # Operator-only spend pause state is already persisted outside `<session>/`; never expose in env.
    raw["pause_after_cost"] = None
    raw["output_dir"] = str(config.output_dir)
    raw["cache_dir"] = str(config.cache_dir)
    raw["workflow"]["task"] = (
        str(config.workflow.task) if config.workflow.task is not None else None
    )
    for key in ("references", "skills", "knowledge", "account_profiles", "account_pools"):
        raw["workflow"][key] = list(getattr(config.workflow, key))
    raw["logging"]["file"] = str(config.logging.file) if config.logging.file is not None else None
    raw["explicit_fields"] = sorted(
        field_name for field_name in config.explicit_fields if field_name != "--pause-after-cost"
    )
    return json.dumps(raw)


def _deserialize_host_config(payload: str) -> Config:
    raw = json.loads(payload)
    wf, lg = raw["workflow"], raw["logging"]
    return Config(
        session_action=raw.get("session_action"),
        session=raw.get("session"),
        ssh=raw.get("ssh"),
        output_dir=Path(raw["output_dir"]),
        cache_dir=Path(raw["cache_dir"]),
        detach=bool(raw.get("detach", False)),
        timeout=raw.get("timeout"),
        budget=raw.get("budget"),
        pause_after_cost=raw.get("pause_after_cost"),
        workflow=WorkflowConfig(
            workflow_name=wf["workflow_name"],
            task=Path(wf["task"]) if wf.get("task") is not None else None,
            references=tuple(wf.get("references") or ()),
            attach_inner=wf.get("attach_inner"),
            skills=tuple(wf.get("skills") or ()),
            knowledge=tuple(wf.get("knowledge") or ()),
            account_profiles=tuple(wf.get("account_profiles") or ()),
            account_pools=tuple(wf.get("account_pools") or ()),
            account_concurrency_cap=int(
                wf.get("account_concurrency_cap", WorkflowConfig.DEFAULT_ACCOUNT_CONCURRENCY_CAP)
            ),
            harness=wf.get("harness"),
            entry_model=wf.get("entry_model"),
            entry_effort=wf.get("entry_effort"),
            max_attempts=int(wf["max_attempts"]),
            elastic_slots=bool(wf.get("elastic_slots", False)),
            drain_on_budget=bool(wf.get("drain_on_budget", False)),
        ),
        logging=LoggingConfig(
            level=lg["level"],
            file=Path(lg["file"]) if lg.get("file") is not None else None,
            format=lg["format"],
        ),
        explicit_fields=frozenset(raw.get("explicit_fields") or ()),
    )


def detached_session_process_env(
    *,
    extra: Mapping[str, str] | None = None,
) -> dict[str, str] | None:
    """Build sanitized background-process environment preserving active macOS runtime `PYTHONPATH`."""
    from forersi.ui.tui.tui_runner import sanitized_terminal_env
    from forersi.ui.tui.work_progress.runtime import resolve_active_progress_runtime

    merged_extra: dict[str, str] = dict(extra) if extra else {}
    runtime_entry = resolve_active_progress_runtime()
    if runtime_entry is not None:
        archive_entry = str(runtime_entry)
        existing_pythonpath = merged_extra.get("PYTHONPATH") or os.environ.get("PYTHONPATH", "")
        existing_parts = [part for part in existing_pythonpath.split(os.pathsep) if part]
        if archive_entry not in existing_parts:
            merged_pythonpath = os.pathsep.join([archive_entry, *existing_parts])
        else:
            merged_pythonpath = existing_pythonpath
        merged_extra["PYTHONPATH"] = merged_pythonpath
    return sanitized_terminal_env(
        extra=merged_extra or None,
        strip_forersi_pane=True,
    )


def spawn_detached_session_resume(session_name: str, output_dir: Path) -> bool:
    """Launch `forersi resume --detach` for standalone `session_name` in a background process."""
    resolved_output = output_dir.resolve()
    if resolved_output.name == WorkflowConfig.SUBWORKFLOWS_DIR_NAME:
        return False
    try:
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "forersi",
                "resume",
                "--detach",
                "--session",
                session_name,
                "--output-dir",
                str(resolved_output),
            ],
            cwd=tempfile.gettempdir(),
            env=detached_session_process_env(),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=(os.name != "nt"),
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
        Thread(target=process.wait, name=f"forersi-reap-{process.pid}", daemon=True).start()
        return True
    except OSError:
        return False


def _resolve_local_workflow_spec_for_host(workflow_spec: str) -> str:
    local_dir = resolve_local_workflow_spec_dir(workflow_spec)
    if local_dir is None:
        return workflow_spec
    _, class_suffix = split_workflow_spec_class_suffix(workflow_spec)
    return (
        f"{(local_dir / 'workflow.py').resolve()}{class_suffix}" if class_suffix else str(local_dir)
    )


async def _prompt_initial_harness_choice() -> CanonicalHarness:
    """Prompt the operator on an interactive TTY to choose a harness when zero CLIs are installed."""
    from forersi.agent_runtimes.authentication import prompt_login_choice

    options: tuple[tuple[CanonicalHarness, str], ...] = (
        ("antigravity", "agy — Antigravity CLI"),
        ("claude", "claude — Claude Code CLI"),
        ("codex", "codex — OpenAI Codex CLI"),
        ("pi", "pi — Pi Coding Agent CLI"),
    )
    selected = await prompt_login_choice(
        "No supported coding agent CLI was detected on PATH. Choose a harness to install:",
        [label for _, label in options],
        default_index=0,
    )
    return options[selected][0]


def _cleanup_failed_new_session_dir(
    session_dir: Path,
    *,
    session_dir_existed: bool,
    session_dir_was_empty: bool,
    runtime_dir_existed: bool,
    harnesses_dir_existed: bool,
) -> None:
    """Remove freshly created harness/runtime startup residue when a new launch fails before `workflow.json`."""
    if not session_dir.is_dir():
        return
    harnesses_dir = WorkflowRunner.harnesses_directory(session_dir)
    if not harnesses_dir_existed and harnesses_dir.exists():
        remove_directory_tree(harnesses_dir, ignore_errors=True)
    runtime_dir = WorkflowRunner.runtime_directory(session_dir)
    if not runtime_dir_existed and runtime_dir.exists():
        remove_directory_tree(runtime_dir, ignore_errors=True)
    if not session_dir_existed:
        remove_directory_tree(session_dir, ignore_errors=True)
    elif session_dir_was_empty:
        with suppress(OSError):
            for entry in list(session_dir.iterdir()):
                if entry.is_dir() and not entry.is_symlink():
                    remove_directory_tree(entry, ignore_errors=True)
                else:
                    entry.unlink(missing_ok=True)


async def _rollback_failed_launch(
    name: str,
    output_dir: Path,
    *,
    record: Path,
    snapshot: Path,
    bound: bool,
    session_dir_existed: bool = True,
    session_dir_was_empty: bool = False,
    runtime_dir_existed: bool = True,
    harnesses_dir_existed: bool = True,
) -> None:
    try:
        current = await find_terminal_session(name)
        if current and (current["running"] or current.get("connection_error") is not None):
            await run_terminal(["session", "stop", "--", name], capture_output=True)
        if not record.exists():
            from forersi.workflow_runtimes.monitoring.budget_pacing import (
                operator_pause_state_path,
            )

            snapshot.unlink(missing_ok=True)
            session_dir = WorkflowRunner.session_directory(output_dir, name)
            operator_pause_state_path(session_dir).unlink(missing_ok=True)
            cleanup_session_agent_working_directories(session_dir)
            if bound:
                unbind_session_storage(name, output_dir)
            _cleanup_failed_new_session_dir(
                session_dir,
                session_dir_existed=session_dir_existed,
                session_dir_was_empty=session_dir_was_empty,
                runtime_dir_existed=runtime_dir_existed,
                harnesses_dir_existed=harnesses_dir_existed,
            )
    except (OSError, subprocess.CalledProcessError):
        logger.exception("Could not stop terminal after startup failed for {}", name)


def validate_saved_session_budget_limits(config: Config, session_dir: Path) -> None:
    """Validate `--budget` and `--timeout` bounds read-only before mutating any session files."""
    if config.budget is None and config.timeout is None:
        return
    from forersi.workflow_runtimes.exploration_pool.task import Task
    from forersi.workflow_runtimes.monitoring.budget_pacing import (
        resolve_effective_session_budget_and_usage,
    )

    task_store = Task(session_dir, auto_start_clock=False)
    effective = resolve_effective_session_budget_and_usage(session_dir)
    used_cost = max(task_store.used_cost_usd, effective.combined_usage.total.cost_usd)
    used_elapsed = max(task_store.elapsed_seconds, effective.effective_elapsed_seconds)
    if config.budget is not None and config.budget <= used_cost:
        raise CliUsageError(
            f"--budget (${config.budget:g}) must exceed current session spend (${used_cost:.2f})."
        )
    if config.timeout is not None and config.timeout <= used_elapsed:
        raise CliUsageError(
            f"--timeout ({config.timeout:g}s) must exceed active runtime ({used_elapsed:.1f}s)."
        )


def _validate_cli_account_overrides(
    config: Config,
    *,
    default_harness: str,
    supplied_options: frozenset[str],
    require_explicit: bool,
) -> None:
    """Validate `--account-pool` and `--account-profile` specs read-only before auth or disk writes."""
    if config.workflow.account_pools and (
        not require_explicit or "--account-pool" in supplied_options
    ):
        from forersi.agent_runtimes.account_profiles import validate_cli_account_pool_specs

        try:
            validate_cli_account_pool_specs(
                config.workflow.account_pools,
                default_harness=default_harness,
            )
        except ValueError as error:
            raise CliUsageError(str(error)) from error
    if config.workflow.account_profiles and (
        not require_explicit or "--account-profile" in supplied_options
    ):
        from forersi.agent_runtimes.account_profiles import validate_cli_account_profile_specs

        try:
            validate_cli_account_profile_specs(
                config.workflow.account_profiles,
                default_harness=default_harness,
            )
        except ValueError as error:
            raise CliUsageError(str(error)) from error


_STAGED_ACCOUNT_AUTH_FILENAMES: tuple[str, ...] = (
    "account_profiles.json",
    "api_keys.json",
    "api_key",
    ".env_api_keys_disabled.json",
    "auth.json",
)


def _stage_cli_account_overrides(
    config: Config,
    session_dir: Path,
    *,
    default_harness: str,
    supplied_options: frozenset[str],
    require_explicit: bool,
) -> Callable[[], None]:
    """Snapshot harness auth/pool files, apply CLI overrides for auth probing, and return rollback."""
    has_pools = bool(
        config.workflow.account_pools
        and (not require_explicit or "--account-pool" in supplied_options)
    )
    has_profiles = bool(
        config.workflow.account_profiles
        and (not require_explicit or "--account-profile" in supplied_options)
    )
    if not has_pools and not has_profiles:
        return lambda: None

    from forersi.agent_runtimes import HARNESS_STORAGE_DIRS
    from forersi.agent_runtimes.account_profiles.session_keys import (
        candidate_session_harness_dirs,
        invalidate_stat_cached_json,
    )

    candidate_dirs: list[Path] = []
    seen_dirs: set[Path] = set()
    roots = [session_dir.resolve(), *discover_managed_inner_session_dirs(session_dir)]
    for root in roots:
        for harness_key in HARNESS_STORAGE_DIRS:
            for hdir in candidate_session_harness_dirs(harness_key, root):
                resolved_hdir = hdir.resolve()
                if resolved_hdir not in seen_dirs:
                    seen_dirs.add(resolved_hdir)
                    candidate_dirs.append(resolved_hdir)

    preexisting_dirs = {hdir for hdir in candidate_dirs if hdir.is_dir()}
    snapshots: dict[Path, bytes | None] = {}
    for hdir in candidate_dirs:
        for fname in _STAGED_ACCOUNT_AUTH_FILENAMES:
            fpath = hdir / fname
            snapshots[fpath] = fpath.read_bytes() if fpath.is_file() else None

    def _restore() -> None:
        for fpath, prior_bytes in snapshots.items():
            with suppress(OSError):
                if prior_bytes is not None:
                    write_private_bytes(fpath, prior_bytes)
                else:
                    fpath.unlink(missing_ok=True)
                invalidate_stat_cached_json(fpath)
        for hdir in candidate_dirs:
            if hdir not in preexisting_dirs and hdir.is_dir():
                with suppress(OSError):
                    if not any(hdir.iterdir()):
                        hdir.rmdir()

    try:
        _apply_cli_account_overrides(
            config,
            session_dir,
            default_harness=default_harness,
            supplied_options=supplied_options,
            require_explicit=require_explicit,
            apply_concurrency_cap=False,
        )
    except BaseException:
        _restore()
        raise
    return _restore


def _apply_cli_account_overrides(
    config: Config,
    session_dir: Path,
    *,
    default_harness: str,
    supplied_options: frozenset[str],
    require_explicit: bool,
    apply_concurrency_cap: bool,
) -> None:
    """Persist validated `--account-pool`, `--account-concurrency-cap`, and `--account-profile` settings."""
    if config.workflow.account_pools and (
        not require_explicit or "--account-pool" in supplied_options
    ):
        from forersi.agent_runtimes.account_profiles import apply_cli_session_account_pools

        apply_cli_session_account_pools(
            session_dir,
            config.workflow.account_pools,
            default_harness=default_harness,
        )
    if apply_concurrency_cap and "--account-concurrency-cap" in supplied_options:
        from forersi.agent_runtimes.account_profiles import (
            set_session_account_concurrency_cap,
        )

        set_session_account_concurrency_cap(
            session_dir,
            config.workflow.account_concurrency_cap,
            sync_coupled_sessions=True,
        )
    if config.workflow.account_profiles and (
        not require_explicit or "--account-profile" in supplied_options
    ):
        from forersi.agent_runtimes.account_profiles import apply_cli_session_account_profiles

        apply_cli_session_account_profiles(
            session_dir,
            config.workflow.account_profiles,
            default_harness=default_harness,
        )


def _apply_saved_session_budget_and_pause_state(config: Config, session_dir: Path) -> None:
    """Validate and apply `--budget`, `--timeout`, and `--pause-after-cost` via shared `sessions.controls`."""
    from forersi.sessions.controls import apply_session_budget_and_pause_overrides

    try:
        apply_session_budget_and_pause_overrides(
            session_dir,
            budget=config.budget,
            timeout=config.timeout,
            pause_after_cost=config.pause_after_cost,
            clear_triggered_pause=(config.session_action == "resume"),
        )
    except ValueError as error:
        raise CliUsageError(str(error)) from error


async def _stop_unattached_terminal_on_host_exit(session_name: str, session_dir: Path) -> None:
    try:
        with session_startup(session_name):
            with suppress(OSError, ValueError, TypeError, KeyError):
                current = WorkflowRunner.read_workflow_session(session_dir)
                if current is not None and current.get("state") == WorkflowState.RUNNING.value:
                    return
            if await terminal_attached_clients(session_name) == 0:
                with suppress(OSError, subprocess.CalledProcessError):
                    await run_terminal(["session", "stop", "--", session_name], capture_output=True)
    except SessionLockedError:
        return


if __name__ == "__main__":
    from forersi.__main__ import run_with_shutdown_signals

    raise SystemExit(
        asyncio.run(
            run_with_shutdown_signals(lambda: _run_interactive_host(sys.argv[1], sys.argv[2]))
        )
    )
