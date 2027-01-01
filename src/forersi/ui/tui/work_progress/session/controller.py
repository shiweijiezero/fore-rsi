# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single-owner control plane separated from `WorkProgressApp` declarative presentation."""

from __future__ import annotations

import asyncio
import os
import sqlite3
import subprocess
import time
from collections.abc import Coroutine, Sequence
from pathlib import Path
from typing import Any, Literal

from forersi.agent_runtimes.usage.summary import SessionUsageSummary
from forersi.config import UiLanguage, WorkflowConfig
from forersi.sessions.controls import (
    extend_paused_session_budget,
    resume_child_session,
    resume_root_session,
    terminate_root_session,
    write_coordinator_rotate_request,
)
from forersi.ui.tui.tui_runner import active_terminal_session_name, inside_forersi_pane
from forersi.ui.tui.work_progress.graphs.charts_view import hide_charts_overlay
from forersi.ui.tui.work_progress.i18n import PauseDiagnostic
from forersi.ui.tui.work_progress.panels.sidebar_controls import (
    consume_sidebar_request_file,
    format_sidebar_workflow_status,
    query_terminal_client_presence,
    resolve_viewed_inner_session_name,
    sync_terminal_sidebar_model,
)
from forersi.ui.tui.work_progress.runner import enclosing_viewer_pane_alive
from forersi.ui.tui.work_progress.runtime import (
    progress_runtime_stamp_path,
    resolve_active_progress_runtime,
)
from forersi.ui.tui.work_progress.session.inner_panes import InnerSessionPaneRegistry
from forersi.ui.tui.work_progress.session.pause_recovery import (
    PauseAlertResolution,
    resolve_sidebar_budget_attention,
    toggle_pause_alert_autoresume,
)
from forersi.ui.tui.work_progress.session.read_model import SessionViewSnapshot
from forersi.ui.tui.work_progress.session.subworkflows import InnerSessionSummary
from forersi.ui.tui.work_progress.session.team_snapshot import AgentTeamSnapshot
from forersi.workflow_runtimes.exploration_pool.task_state import TaskStop
from forersi.workflow_runtimes.monitoring.view_state import ViewStateSnapshot
from forersi.workflow_runtimes.types import WorkflowState
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

__all__ = ["SessionControlPlane"]


class SessionControlPlane:
    """Own auto-resume, sidebar host orchestration, inner PTY sync, and runtime liveness.

    Keeps `WorkProgressApp` thin and purely declarative while centralizing all side-effecting
    host actions, sidebar IPC files/tokens, quota auto-resume deduplication, and inner-pane
    synchronization under one lifecycle owner.
    """

    def __init__(self, root_session_directory: Path) -> None:
        self.root_session_directory = root_session_directory.resolve()
        self.inner_panes = InnerSessionPaneRegistry()
        self.entry_archive_path = resolve_active_progress_runtime()
        self.entry_stamp_path = progress_runtime_stamp_path(self.entry_archive_path)
        self.entry_archive_sig: tuple[int, int] | None = None
        self.ui_package_mtime_ns = 0

        self.stopping_mode: Literal["pause", "finish"] | None = None
        self.resuming_session = False
        self.published_sidebar_digest: str | None = None
        self.auto_resumed_quota_sigs: set[tuple[int, int]] = set()
        self.auto_resumed_child_quota_sigs: set[tuple[str, tuple[int, int]]] = set()
        self.last_pause_toast_at = 0.0
        self.presence_poll_tick = 0
        self._initial_ppid = os.getppid()
        self._background_tasks: set[asyncio.Task[object]] = set()

    def spawn(self, coro: Coroutine[Any, Any, object]) -> asyncio.Task[object]:
        """Track a fire-and-forget control-plane coroutine for clean teardown on exit."""
        task: asyncio.Task[object] = asyncio.create_task(coro)
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        return task

    async def aclose(self) -> None:
        """Cancel all tracked control-plane tasks, detach focus listeners, and hide chart overlays."""
        pending = tuple(self._background_tasks)
        for task in pending:
            if not task.done():
                task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self._background_tasks.clear()
        await self.inner_panes.close()
        if inside_forersi_pane():
            await asyncio.to_thread(hide_charts_overlay, self.root_session_directory, force=True)

    async def enclosing_terminal_lost(self) -> bool:
        """Return `True` when the owning terminal server, PTY, or single-viewer claim is gone."""
        fallback = self.root_session_directory.name
        ppid = self._initial_ppid

        def _pane_alive() -> bool:
            return enclosing_viewer_pane_alive(
                active_terminal_session_name(fallback),
                ppid,
                in_managed_pane=inside_forersi_pane(),
            )

        return not await asyncio.to_thread(_pane_alive)

    def check_reload_needed(self, snap: SessionViewSnapshot) -> bool:
        """Track staged runtime stamp and package mtimes; return `True` when hot reload is due."""
        if self.entry_archive_sig is None:
            self.entry_archive_sig = snap.archive_stamp_sig
        elif (
            snap.archive_stamp_sig is not None and snap.archive_stamp_sig != self.entry_archive_sig
        ):
            return True
        if self.ui_package_mtime_ns == 0:
            self.ui_package_mtime_ns = snap.ui_package_mtime_ns
        elif snap.ui_package_mtime_ns > self.ui_package_mtime_ns:
            return True
        return False

    def should_notify_pause_toast(
        self,
        *,
        pause_diagnostic: PauseDiagnostic | None,
        prev_state: WorkflowState | None,
        prev_workflow_sig: tuple[int, int] | None,
        snap: SessionViewSnapshot,
    ) -> str | None:
        """Return a rate-limited warning toast when a new actionable pause/quota/budget fault hits."""
        if (
            pause_diagnostic is not None
            and pause_diagnostic.kind in ("quota", "auth", "budget", "deadline")
            and prev_workflow_sig is not None
            and snap.workflow_signature != prev_workflow_sig
            and (prev_state == WorkflowState.RUNNING or not snap.standby_live)
            and (time.monotonic() - self.last_pause_toast_at) > 3.5
        ):
            self.last_pause_toast_at = time.monotonic()
            return pause_diagnostic.toast
        return None

    def reconcile_stopping_mode(
        self,
        *,
        root_workflow_state: WorkflowState | None,
        root_task_stop: TaskStop | None,
        root_standby_live: bool,
        root_stopping_mode: Literal["pause", "finish"] | None,
    ) -> bool:
        """Clear local `stopping_mode` once the root workflow reaches its target stopped state."""
        if (self.stopping_mode == "pause" and root_workflow_state != WorkflowState.RUNNING) or (
            self.stopping_mode == "finish"
            and (
                (root_task_stop is not None and not root_task_stop.is_budget_limit)
                or root_workflow_state in (WorkflowState.COMPLETED, WorkflowState.FAILED)
                or (
                    root_workflow_state != WorkflowState.RUNNING
                    and not root_standby_live
                    and root_stopping_mode is None
                )
            )
        ):
            self.stopping_mode = None
            return True
        return False

    def schedule_due_auto_resumes(
        self,
        *,
        root_pause_diag: PauseDiagnostic | None,
        snap: SessionViewSnapshot,
        can_resume_root: bool,
        effective_stopping_mode: Literal["pause", "finish"] | None,
    ) -> bool:
        """Launch due child quota auto-resumes and report whether root auto-resume should run."""
        trigger_root = False
        if (
            root_pause_diag is not None
            and root_pause_diag.auto_resume_ready
            and snap.root_workflow_signature is not None
            and snap.root_workflow_signature not in self.auto_resumed_quota_sigs
            and can_resume_root
            and not self.resuming_session
            and self.stopping_mode is None
            and inside_forersi_pane()
        ):
            self.auto_resumed_quota_sigs.add(snap.root_workflow_signature)
            trigger_root = True

        if effective_stopping_mode is None and inside_forersi_pane():
            for cname, cparent, dsig in snap.due_child_auto_resumes:
                if (cname, dsig) not in self.auto_resumed_child_quota_sigs:
                    self.auto_resumed_child_quota_sigs.add((cname, dsig))
                    self.spawn(resume_child_session(cparent / cname))
        return trigger_root

    async def poll_viewer_presence(
        self, *, viewer_active: bool, force: bool = False
    ) -> tuple[bool, bool] | None:
        """Query terminal client visibility every 3 ticks (or immediately when hidden/forced)."""
        if not force:
            self.presence_poll_tick += 1
            if self.presence_poll_tick < 3 and viewer_active:
                return None
        self.presence_poll_tick = 0
        return await query_terminal_client_presence(self.root_session_directory)

    async def sync_sidebar_metadata(
        self,
        *,
        viewed_session_directory: Path,
        root_inner_sessions: Sequence[InnerSessionSummary],
        effective_root_workflow_state: WorkflowState | None,
        effective_root_task_stop: TaskStop | None,
        effective_stopping_mode: Literal["pause", "finish"] | None,
        root_pause_diagnostic: PauseDiagnostic | None,
        pause_alerts: PauseAlertResolution,
        team_snapshot: AgentTeamSnapshot,
        show_live_progress: bool,
        can_resume_session: bool,
        can_pause_session: bool,
        can_finish_session: bool,
        language: UiLanguage,
        view_state: ViewStateSnapshot | None = None,
        prior_digest: str | None = None,
    ) -> str | None:
        """Publish canonical sidebar model to `forersi-terminal` via `sidebar.model.set`."""
        _ = language
        ws = format_sidebar_workflow_status(
            workflow_state=effective_root_workflow_state,
            task_stop=effective_root_task_stop,
            stopping_mode=effective_stopping_mode,
            pause_diagnostic=root_pause_diagnostic,
        )
        viewed_inner = await asyncio.to_thread(
            resolve_viewed_inner_session_name,
            self.root_session_directory,
            viewed_session_directory,
            root_inner_sessions,
        )
        attn = resolve_sidebar_budget_attention(
            root_diag=root_pause_diagnostic,
            child_diag=(
                pause_alerts.child_target.diagnostic
                if pause_alerts.child_target is not None
                else None
            ),
            quota_notices=team_snapshot.quota_notices if show_live_progress else (),
            oauth_pools=team_snapshot.oauth_pools if show_live_progress else (),
        )
        self.published_sidebar_digest = await sync_terminal_sidebar_model(
            self.root_session_directory,
            can_resume=(
                can_resume_session and not self.resuming_session and effective_stopping_mode is None
            ),
            can_pause=(can_pause_session and effective_stopping_mode is None),
            can_finish=(
                can_finish_session and not self.resuming_session and effective_stopping_mode is None
            ),
            workflow_status=ws,
            budget_attention=attn,
            alert_target=pause_alerts.global_alert_target,
            viewed_inner=viewed_inner,
            inner_sessions=root_inner_sessions,
            view_state=view_state,
            prior_digest=(
                prior_digest if prior_digest is not None else self.published_sidebar_digest
            ),
        )
        return self.published_sidebar_digest

    async def sync_inner_panes(
        self,
        *,
        inner_sessions: Sequence[InnerSessionSummary],
        language: UiLanguage,
        on_focus_change: Any,
    ) -> None:
        """Ensure focus subscription via `TerminalFocusHub` and synchronize subordinate inner panes."""
        if not (
            inner_sessions
            or self.inner_panes.has_mounted_panes
            or not self.inner_panes.reconciled_server_panes
        ):
            return
        if inside_forersi_pane():
            self.inner_panes.ensure_focus_listener(
                active_terminal_session_name(self.root_session_directory.name),
                on_focus_change,
            )
        await self.inner_panes.sync(
            root_session_directory=self.root_session_directory,
            inner_sessions=inner_sessions,
            language=language,
            entry_archive_path=self.entry_archive_path,
        )

    async def consume_view_request(self) -> str:
        """Atomically read and unlink `<root>/runtime/.view-request`."""
        req = self.root_session_directory / WorkflowConfig.RUNTIME_DIR_NAME / ".view-request"
        return await asyncio.to_thread(consume_sidebar_request_file, req)

    async def consume_resume_request(
        self,
        *,
        can_resume: bool,
        root_standby_live: bool,
        effective_root_workflow_state: WorkflowState | None,
    ) -> bool:
        """Consume a sidebar resume request file when the root host is stopped and resumable."""
        if (
            not can_resume
            or root_standby_live
            or effective_root_workflow_state == WorkflowState.RUNNING
            or self.resuming_session
        ):
            return False
        req = WorkflowRunner.resume_request_path(self.root_session_directory)
        return bool(await asyncio.to_thread(consume_sidebar_request_file, req))

    async def consume_stop_request(
        self,
        *,
        root_standby_live: bool,
        root_workflow_state: WorkflowState | None,
        can_finish: bool,
    ) -> str:
        """Consume a sidebar stop/finish request file when no live host owns the request."""
        if (
            root_standby_live
            or root_workflow_state == WorkflowState.RUNNING
            or self.stopping_mode is not None
        ):
            return ""
        req = WorkflowRunner.stop_request_path(self.root_session_directory)
        mode = (await asyncio.to_thread(consume_sidebar_request_file, req)).lower()
        return mode if (mode == "finish" and can_finish) else ""

    async def execute_terminate_root(
        self,
        *,
        root_workflow_state: WorkflowState | None,
        root_standby_live: bool,
    ) -> tuple[bool, str | None]:
        """Terminate a paused/detached root session cleanly and return `(ok, error_message)`."""
        self.stopping_mode = "finish"
        try:
            await terminate_root_session(
                self.root_session_directory,
                root_workflow_state=root_workflow_state,
                root_standby_live=root_standby_live,
            )
            return True, None
        except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
            self.stopping_mode = None
            return False, str(exc)

    async def execute_resume_root(
        self,
        *,
        can_resume: bool,
        root_standby_live: bool,
        effective_root_workflow_state: WorkflowState | None,
        wake_running_host: bool = False,
    ) -> tuple[float | None, str | None]:
        """Start or wake the root workflow host and return `(refresh_delay, error_message)`."""
        can_wake_live = wake_running_host and effective_root_workflow_state == WorkflowState.RUNNING
        if (
            (not can_resume and not can_wake_live)
            or self.resuming_session
            or self.stopping_mode is not None
        ):
            return None, None
        self.resuming_session = True
        try:
            delay = await resume_root_session(
                self.root_session_directory,
                root_standby_live=root_standby_live,
                wake_running_host=wake_running_host,
            )
            return delay, None
        except (OSError, subprocess.SubprocessError, ValueError, RuntimeError) as exc:
            return None, str(exc)
        finally:
            self.resuming_session = False

    async def execute_resume_child(
        self, target_dir: Path, *, wake_running_host: bool = False
    ) -> bool:
        """Resume an independently actionable child session."""
        self.last_pause_toast_at = 0.0
        return await resume_child_session(target_dir, wake_running_host=wake_running_host)

    async def execute_extend_budget(
        self,
        target_dir: Path,
        *,
        diagnostic_kind: str,
        viewed_directory: Path,
        viewed_usage: SessionUsageSummary,
    ) -> str | None:
        """Extend a paused session's budget/deadline limit before resuming."""
        return await extend_paused_session_budget(
            target_dir,
            diagnostic_kind=diagnostic_kind,
            viewed_directory=viewed_directory,
            viewed_usage=viewed_usage,
        )

    def request_coordinator_rotation(self, session_directory: Path, agent_name: str) -> None:
        """Write an in-place Coordinator rotation request off the UI event loop."""
        self.spawn(
            asyncio.to_thread(write_coordinator_rotate_request, session_directory, agent_name)
        )

    async def toggle_autoresume(
        self,
        pause_alerts: PauseAlertResolution,
        *,
        viewed_directory: Path,
        viewed_auto_resume: bool,
    ) -> tuple[Path, bool, PauseAlertResolution]:
        """Toggle quota auto-resume persistence for the active pause alert target."""
        return await toggle_pause_alert_autoresume(
            pause_alerts,
            viewed_directory=viewed_directory,
            viewed_auto_resume=viewed_auto_resume,
        )
