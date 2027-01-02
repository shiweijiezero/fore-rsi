# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Terminal-pane registration and embedded entry point for the `Work progress` viewer."""

from __future__ import annotations

import asyncio
import atexit
import os
import signal
import subprocess
import sys
import time
from contextlib import suppress
from pathlib import Path

import psutil
from loguru import logger

from forersi.config import Config, user_state_dir
from forersi.sessions.manager import get_workflow_session_directory
from forersi.utils.paths import write_private_text
from forersi.utils.process import process_create_time
from forersi.utils.terminal import (
    ensure_terminal_pane,
    set_terminal_sidebar_model,
    terminal_session_snapshot,
    terminal_socket_path,
)

__all__ = [
    "enclosing_viewer_pane_alive",
    "ensure_work_progress_pane",
    "run_embedded_page",
]

RESUMABLE_STATES = frozenset({"stopped", "completed", "failed", "interrupted"})
_VIEWER_INSTANCE_FILENAME = ".work-progress-viewer.pid"
_SHUTDOWN_SIGNAL_RECEIVED = False
_CRASH_STATE_ENV = "FORERSI_VIEWER_CRASH_STATE"
_MAX_RAPID_CRASHES = 3
_CRASH_WINDOW_SECONDS = 60.0
_HEALTHY_RUN_SECONDS = 15.0


async def ensure_work_progress_pane(session_name: str, archive: Path | None) -> str:
    """Create or reuse the session's `Work progress` pane and return its `workspace_id`."""
    from forersi.config import read_ui_language, ui_language_path
    from forersi.ui.tui.work_progress.panels.sidebar_controls import format_sidebar_workflow_status
    from forersi.ui.tui.work_progress.panels.sidebar_model import build_sidebar_view_model
    from forersi.ui.tui.work_progress.session.pause_recovery import (
        diagnose_session_pause,
        resolve_sidebar_budget_attention,
    )
    from forersi.workflow_runtimes.exploration_pool.task_state import read_task_stop
    from forersi.workflow_runtimes.monitoring.view_state import read_view_state_snapshot
    from forersi.workflow_runtimes.types import WorkflowState
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    entry = [str(archive)] if archive is not None else ["-m", __name__]

    def _load_initial_sidebar_state() -> tuple[Path, str, str, bool, bool, bool]:
        resolved_session_dir = get_workflow_session_directory(session_name).resolve()
        wf = WorkflowRunner.read_workflow_session(resolved_session_dir)
        state = str(wf.get("state")) if wf is not None else ""
        wf_state = WorkflowState(state) if state in {s.value for s in WorkflowState} else None
        stop_reason = str(wf.get("stop_reason")) if wf and wf.get("stop_reason") else None
        raw_stopping = wf.get("stopping_mode") if wf else None
        stopping_mode: str | None = (
            raw_stopping
            if wf_state == WorkflowState.RUNNING
            and isinstance(raw_stopping, str)
            and raw_stopping in ("pause", "finish")
            else None
        )
        stop = read_task_stop(resolved_session_dir)
        diag = diagnose_session_pause(
            resolved_session_dir,
            state_value=state or None,
            stop_reason=stop_reason,
            task_stop=stop,
            language=read_ui_language(ui_language_path()),
        )
        wf_status = format_sidebar_workflow_status(
            workflow_state=wf_state,
            task_stop=stop,
            stopping_mode=stopping_mode,
            pause_diagnostic=diag,
        )
        budget_attn = resolve_sidebar_budget_attention(
            root_diag=diag,
            child_diag=None,
            quota_notices=(),
        )
        c_resume = stopping_mode is None and (
            state in RESUMABLE_STATES
            or (state == "running" and stop is not None and stop.is_budget_limit)
        )
        c_pause = state == "running" and stop is None and stopping_mode is None
        c_finish = (
            stopping_mode is None
            and (stop is None or stop.is_budget_limit)
            and state in {"running", "stopped", "failed", "interrupted"}
        )
        return resolved_session_dir, wf_status, budget_attn, c_resume, c_pause, c_finish

    (
        session_dir,
        workflow_status,
        budget_attention,
        can_resume,
        can_pause,
        can_finish,
    ) = await asyncio.to_thread(_load_initial_sidebar_state)
    pane_env: dict[str, str | None] = {
        "HERDR_SESSION": session_name,
        **({"PYTHONPATH": str(archive)} if archive is not None else {}),
    }
    pane = await ensure_terminal_pane(
        session_name,
        key=Config.WORK_PROGRESS_PANE_KEY,
        working_directory=(archive.parent if archive is not None else Path.cwd()),
        label=Config.WORK_PROGRESS_LABEL,
        tokens={
            "forersi_view": "progress",
        },
        command=[sys.executable, "-P", *entry, session_name],
        environment=pane_env,
    )
    with suppress(OSError, ValueError):
        snap = await terminal_session_snapshot(session_name)
        raw_panes = snap.get("panes") if isinstance(snap, dict) else None
        panes_list = (
            [p for p in raw_panes if isinstance(p, dict)] if isinstance(raw_panes, list) else []
        )
        root_vs = await asyncio.to_thread(read_view_state_snapshot, session_dir)
        seed_model = build_sidebar_view_model(
            root_session_directory=session_dir,
            progress_pane_id=str(pane.get("pane_id") or ""),
            raw_terminal_panes=panes_list,
            workflow_status=workflow_status,
            budget_attention=budget_attention,
            can_resume=can_resume,
            can_pause=can_pause,
            can_finish=can_finish,
            view_state=root_vs,
        )
        has_seeded_members = bool(seed_model.get("groups")) or any(
            isinstance(inner, dict) and bool(inner.get("groups"))
            for inner in (seed_model.get("inner_sessions") or ())
        )
        if has_seeded_members:
            await set_terminal_sidebar_model(session_name, seed_model)
    return pane["workspace_id"]


def enclosing_viewer_pane_alive(
    session_name: str, initial_ppid: int, *, in_managed_pane: bool = True, require_tty: bool = False
) -> bool:
    """Return `True` while the owning terminal server, PTY, and single-viewer lock stay valid."""
    from forersi.ui.tui.tui_runner import active_terminal_session_name

    if _SHUTDOWN_SIGNAL_RECEIVED:
        return False
    if require_tty and not (os.isatty(0) and os.isatty(1)):
        return False
    if not in_managed_pane:
        return True
    if initial_ppid > 1 and os.getppid() != initial_ppid:
        return False
    hs = active_terminal_session_name(session_name)
    if os.name != "nt" and not terminal_socket_path(hs).exists():
        return False
    owner = _read_viewer_owner(user_state_dir() / "sessions" / hs / _VIEWER_INSTANCE_FILENAME)
    return owner is None or owner[0] == os.getpid()


def run_embedded_page() -> None:
    """Run `WorkProgressApp` inside a ForeRSI terminal pane with strict single-instance lifecycle."""
    import sqlite3

    from pydantic import ValidationError

    from forersi.__main__ import configure_utf8_stdio
    from forersi.ui.tui.tui_runner import active_terminal_session_name, inside_forersi_pane
    from forersi.ui.tui.work_progress.app import WorkProgressApp
    from forersi.ui.tui.work_progress.runtime import resolve_active_progress_runtime

    global _SHUTDOWN_SIGNAL_RECEIVED
    _SHUTDOWN_SIGNAL_RECEIVED = False
    configure_utf8_stdio()
    (session_name,) = sys.argv[1:]
    os.environ.pop("TEXTUAL_ALLOW_SIGNALS", None)

    active_app: WorkProgressApp | None = None

    def _on_shutdown(_signum: int, _frame: object) -> None:
        global _SHUTDOWN_SIGNAL_RECEIVED
        _SHUTDOWN_SIGNAL_RECEIVED = True
        app_ref = active_app
        if app_ref is not None:
            loop = getattr(app_ref, "_loop", None)
            if loop is not None and not loop.is_closed():
                with suppress(RuntimeError):
                    loop.call_soon_threadsafe(app_ref.exit, None)

    shutdown_signals = [signal.SIGTERM]
    if hasattr(signal, "SIGHUP"):
        shutdown_signals.append(signal.SIGHUP)
    if hasattr(signal, "SIGBREAK"):
        shutdown_signals.append(signal.SIGBREAK)
    for sig in shutdown_signals:
        with suppress(OSError, ValueError):
            signal.signal(sig, _on_shutdown)

    initial_ppid, had_tty, in_pane = (
        os.getppid(),
        (os.isatty(0) and os.isatty(1)),
        inside_forersi_pane(),
    )
    pid_file: Path | None = None
    if in_pane:
        pid_file = _claim_viewer_instance(active_terminal_session_name(session_name))
        atexit.register(_release_viewer_instance, pid_file)

    def _alive() -> bool:
        return not _SHUTDOWN_SIGNAL_RECEIVED and enclosing_viewer_pane_alive(
            session_name, initial_ppid, in_managed_pane=in_pane, require_tty=had_tty
        )

    session_dir, entry = (
        get_workflow_session_directory(session_name),
        resolve_active_progress_runtime(),
    )
    while _alive():
        started_at = time.monotonic()
        try:
            app = WorkProgressApp(session_dir)
            active_app = app
            try:
                result = app.run()
            finally:
                active_app = None
        except SystemExit:
            break
        except (ValidationError, sqlite3.Error):
            logger.exception(
                "Session {!r} storage or schema could not be read; stopping viewer.",
                session_name,
            )
            _clear_crash_state()
            break
        except Exception:
            if not _alive():
                break
            run_elapsed = time.monotonic() - started_at
            crash_count, delay = _record_rapid_crash(run_elapsed)
            if crash_count >= _MAX_RAPID_CRASHES:
                logger.exception(
                    "Work progress viewer crashed {} times within {:.0f}s; stopping to prevent a restart loop.",
                    crash_count,
                    _CRASH_WINDOW_SECONDS,
                )
                _clear_crash_state()
                break
            logger.exception(
                "Work progress viewer crashed with an unexpected UI error ({}/{}); restarting in {:.1f}s.",
                crash_count,
                _MAX_RAPID_CRASHES,
                delay,
            )
            time.sleep(delay)
            if not _alive():
                break
            if os.name != "nt" and (entry is None or is_valid_runtime_entry(entry)):
                _relaunch_viewer_process(entry, pid_file=pid_file)
            continue
        if not _alive():
            break
        if result == "reload":
            _clear_crash_state()
            if entry is None or is_valid_runtime_entry(entry):
                _relaunch_viewer_process(entry, pid_file=pid_file)
            time.sleep(0.3)
            continue
        if app.return_code not in (None, 0):
            run_elapsed = time.monotonic() - started_at
            crash_count, delay = _record_rapid_crash(run_elapsed)
            if crash_count >= _MAX_RAPID_CRASHES:
                logger.error(
                    "Work progress viewer exited with return_code={} ({} times within {:.0f}s); stopping.",
                    app.return_code,
                    crash_count,
                    _CRASH_WINDOW_SECONDS,
                )
                _clear_crash_state()
                break
            logger.warning(
                "Work progress viewer exited with return_code={} ({}/{}); restarting in {:.1f}s.",
                app.return_code,
                crash_count,
                _MAX_RAPID_CRASHES,
                delay,
            )
            time.sleep(delay)
            if not _alive():
                break
            if os.name != "nt" and (entry is None or is_valid_runtime_entry(entry)):
                _relaunch_viewer_process(entry, pid_file=pid_file)
            continue
        _clear_crash_state()
        break


def _clear_crash_state() -> None:
    os.environ.pop(_CRASH_STATE_ENV, None)


def _record_rapid_crash(run_elapsed_seconds: float) -> tuple[int, float]:
    """Track consecutive rapid crashes across restarts and return `(crash_count, backoff_seconds)`."""
    now = time.time()
    prev_count = 0
    window_start = now
    if run_elapsed_seconds < _HEALTHY_RUN_SECONDS:
        raw = os.environ.get(_CRASH_STATE_ENV, "").strip()
        if ":" in raw:
            c_str, ts_str = raw.split(":", 1)
            with suppress(ValueError):
                parsed_count = int(c_str)
                parsed_ts = float(ts_str)
                if parsed_count > 0 and (now - parsed_ts) <= _CRASH_WINDOW_SECONDS:
                    prev_count = parsed_count
                    window_start = parsed_ts
    next_count = prev_count + 1
    os.environ[_CRASH_STATE_ENV] = f"{next_count}:{window_start:.3f}"
    backoff = min(4.0, float(1 << (next_count - 1)))
    return next_count, backoff


def _release_viewer_instance(pid_file: Path) -> None:
    if (_read_viewer_owner(pid_file) or (os.getpid(),))[0] == os.getpid():
        pid_file.unlink(missing_ok=True)


def _relaunch_viewer_process(entry: Path | None, *, pid_file: Path | None) -> None:
    """Replace the viewer process in-place on POSIX, or run a synchronous reload child on Windows."""
    ensure_runtime_entry_pythonpath(entry)
    argv = [sys.executable, "-P", *sys.argv]
    if os.name != "nt":
        os.execv(sys.executable, argv)
    # Windows CRT `_execv` spawns an async child and exits the parent immediately, detaching
    # the console and terminating the enclosing pane; run synchronously instead.
    if pid_file is not None:
        _release_viewer_instance(pid_file)
    completed = subprocess.run(argv, check=False)
    raise SystemExit(completed.returncode)


def _read_viewer_owner(record_path: Path) -> tuple[int, float] | None:
    with suppress(OSError, ValueError, IndexError):
        parts = record_path.read_text(encoding="utf-8").split()
        if (pid := int(parts[0])) > 0:
            return (pid, float(parts[1]) if len(parts) > 1 else 0.0)
    return None


def _is_viewer_process(proc: psutil.Process) -> bool:
    with suppress(psutil.Error, OSError):
        return any(
            (
                "work-progress-runtime" in a
                or "work_progress.runner" in a
                or "work_progress_runner" in a
            )
            for a in proc.cmdline()
        )
    return False


def _claim_viewer_instance(herdr_session: str) -> Path:
    record_path = user_state_dir() / "sessions" / herdr_session / _VIEWER_INSTANCE_FILENAME
    my_pid = os.getpid()
    if (prior := _read_viewer_owner(record_path)) is not None and prior[0] != my_pid:
        with suppress(psutil.Error, OSError):
            proc = psutil.Process(prior[0])
            if _is_viewer_process(proc) and (
                prior[1] <= 0.0 or abs(process_create_time(proc) - prior[1]) <= 2.0
            ):
                proc.terminate()
                _, alive = psutil.wait_procs([proc], timeout=0.3)
                for p in alive:
                    p.kill()
    my_ctime = 0.0
    with suppress(psutil.Error, OSError):
        my_ctime = process_create_time(psutil.Process(my_pid))
    with suppress(OSError):
        record_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        write_private_text(record_path, f"{my_pid} {my_ctime:.6f}\n")
    return record_path


def is_valid_runtime_entry(entry_path: Path | None) -> bool:
    return entry_path is not None and entry_path.is_dir() and (entry_path / "__main__.py").is_file()


def ensure_runtime_entry_pythonpath(entry_path: Path | None) -> None:
    if entry_path is None or not entry_path.is_dir():
        return
    es = str(entry_path.resolve())
    os.environ["PYTHONPATH"] = os.pathsep.join(
        [es, *(x for x in os.environ.get("PYTHONPATH", "").split(os.pathsep) if x and x != es)]
    )


if __name__ == "__main__":
    run_embedded_page()
