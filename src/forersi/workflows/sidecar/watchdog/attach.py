# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Resident lifecycle mounting `SidecarWatchdogWorkflow` onto `TaskPoolWorkflow` parents."""

from __future__ import annotations

import asyncio
import sqlite3
import time
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from loguru import logger

from forersi.agent_runtimes import canonical_harness_name
from forersi.agent_runtimes.authentication import (
    default_effort_for_harness_model,
    default_harness_allocation_model,
)
from forersi.agent_runtimes.usage.summary import SessionUsageSummary
from forersi.config import WorkflowConfig
from forersi.workflow_runtimes._run_settlement import drain_tasks_uncancelled
from forersi.workflow_runtimes.agent_scheduler import AgentAllocation, infer_model_family
from forersi.workflow_runtimes.exploration_pool.task import TaskRevision, TaskSubmission
from forersi.workflow_runtimes.mailbox import CONTROL_CHANNEL_WATCHDOG_INNER
from forersi.workflow_runtimes.monitoring.budget_pacing import (
    is_outer_supervising_session,
    read_parent_outer_session_dir,
)
from forersi.workflow_runtimes.subworkflows import (
    clear_local_budget_constraints,
    is_attached_parent_stopping,
    reclaim_disabled_subworkflow_if_empty,
    stop_attached_subworkflow_task,
    subworkflows_directory,
)
from forersi.workflow_runtimes.types import WorkflowState
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

from .tools import WatchdogAgent
from .watchdog_loop import consume_cross_process_watchdog_inbox
from .workflow import SidecarWatchdogWorkflow

if TYPE_CHECKING:
    from collections.abc import Sequence

    from forersi.agent_runtimes.tools.tool_mcp import AgentTool
    from forersi.workflow_runtimes.base_agent import BaseAgent
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow
    from forersi.workflow_runtimes.task_pool_workflow import TaskPoolWorkflow

__all__ = [
    "ATTACHED_WATCHDOG_SIDECAR_NAME",
    "build_watchdog_sidecar_submission",
    "resolve_attached_watchdog_extra_tools",
    "run_attached_watchdog_sidecar",
]

ATTACHED_WATCHDOG_SIDECAR_NAME = "sidecar-watchdog"
_OUTER_WATCHDOG_INBOX_POLL_SECONDS = 1.5
_OUTER_SUPERVISION_RECHECK_SECONDS = 3.0
_OUTER_RESTART_GRACE_SECONDS = 60.0
_MUTATING_EXTRA_TOOL_PREFIXES: tuple[str, ...] = (
    "submit_",
    "commit_",
    "claim_",
    "release_",
    "record_",
    "write_",
    "update_",
    "delete_",
    "remove_",
    "set_",
    "stop_",
    "resume_",
    "switch_",
    "request_",
    "complete_",
)


class _ReadOnlyCheckerRoleProbe:
    """Delegate attribute access to `WatchdogAgent` while probing `role_name == 'Checker'` inspection tools."""

    role_name = "Checker"
    activity_kind = "verification"

    def __init__(self, agent: BaseAgent) -> None:
        self._agent = agent

    def __getattr__(self, name: str) -> object:
        return getattr(self._agent, name)


def resolve_attached_watchdog_extra_tools(
    parent: TaskPoolWorkflow | None,
    agent: BaseAgent,
) -> tuple[AgentTool, ...]:
    """Forward read-only inspection tools exposed by `parent.extra_role_tools(...)` onto attached `Watchdog`.

    Checks `parent.extra_role_tools(agent)` directly first (`role_name == 'Watchdog'`). When empty,
    falls back to probing `role_name == 'Checker'` so custom workflows that gated read-only
    sandbox inspection helpers on `'Checker'` also equip `Watchdog` without leaking `'Explorer'`
    mutation tools.
    """
    if parent is None:
        return ()
    raw_tools: Sequence[AgentTool] = tuple(parent.extra_role_tools(agent))
    used_checker_fallback = False
    if not raw_tools:
        checker_probe: Any = _ReadOnlyCheckerRoleProbe(agent)
        raw_tools = tuple(parent.extra_role_tools(checker_probe))
        used_checker_fallback = True
    selected: list[AgentTool] = []
    seen_names: set[str] = set()
    for tool in raw_tools:
        if not callable(tool):
            continue
        if getattr(tool, "readonly", True) is False:
            continue
        name = getattr(tool, "__name__", "")
        if not name or name in seen_names:
            continue
        if used_checker_fallback and name.lower().startswith(_MUTATING_EXTRA_TOOL_PREFIXES):
            continue
        seen_names.add(name)
        selected.append(tool)
    return tuple(selected)


async def run_attached_watchdog_sidecar(parent: TaskPoolWorkflow) -> None:
    """Supervise `<session>/subworkflows/sidecar-watchdog/` whenever `parent` allocates `Watchdog` quota.

    Called as a background coroutine by `TaskDefaultWorkflow.run_workflow` and
    `LeadCheckerPoolWorkflow.run_lead_subflow`. Sleeps at zero tokens whenever `Watchdog` quota is
    `0` and stops the attached subworkflow cleanly when the parent session pauses or concludes:

        build_watchdog_sidecar_submission(parent, revision)
            +-- [Watchdog quota == 0] --> 0-token wait on quota_epoch / stop_requested
            +-> [Watchdog quota >= 1] --> parent.run_subworkflow(SidecarWatchdogWorkflow)
                                              --> stop cleanly on parent stop or await quota_epoch
    """
    while not is_attached_parent_stopping(parent):
        seen_quota_epoch = parent.agent_scheduler.quota_epoch
        revision = parent.task.current_task
        submission = (
            build_watchdog_sidecar_submission(parent, revision) if revision is not None else None
        )
        if submission is None:
            wd_ch_event = parent.wake_bus.channel_event(CONTROL_CHANNEL_WATCHDOG_INNER)
            wd_ch_event.clear()
            if _is_supervised_by_outer_watchdog(parent) or parent.mailbox.peek_commands(
                CONTROL_CHANNEL_WATCHDOG_INNER
            ):
                try:
                    await consume_cross_process_watchdog_inbox(parent)
                except (OSError, sqlite3.Error, ValueError, RuntimeError) as inbox_err:
                    logger.opt(exception=True).warning(
                        "Cross-process watchdog inbox poll failed on {}: {}",
                        parent.session_directory,
                        inbox_err,
                    )
            with suppress(TimeoutError):
                await asyncio.wait_for(
                    parent.wait_for_first_signal(
                        wd_ch_event.wait(),
                        parent.agent_scheduler.wait_for_quota_change(seen_quota_epoch),
                        parent.stop_requested.wait(),
                        parent.task.wait_for_stop(),
                    ),
                    timeout=_OUTER_WATCHDOG_INBOX_POLL_SECONDS,
                )
            continue

        if not _watchdog_has_healthy_quota(parent, submission):
            wd_ch_event = parent.wake_bus.channel_event(CONTROL_CHANNEL_WATCHDOG_INNER)
            wd_ch_event.clear()
            if _is_supervised_by_outer_watchdog(parent) or parent.mailbox.peek_commands(
                CONTROL_CHANNEL_WATCHDOG_INNER
            ):
                try:
                    await consume_cross_process_watchdog_inbox(parent)
                except (OSError, sqlite3.Error, ValueError, RuntimeError) as inbox_err:
                    logger.opt(exception=True).warning(
                        "Cross-process watchdog inbox poll failed on {}: {}",
                        parent.session_directory,
                        inbox_err,
                    )
            with suppress(TimeoutError):
                await asyncio.wait_for(
                    parent.wait_for_first_signal(
                        wd_ch_event.wait(),
                        parent.agent_scheduler.wait_for_quota_change(seen_quota_epoch),
                        parent.stop_requested.wait(),
                        parent.task.wait_for_stop(),
                    ),
                    timeout=_OUTER_SUPERVISION_RECHECK_SECONDS,
                )
            continue

        active_prompts_fn = getattr(parent, "active_prompts_dirs", None)
        prompts_dirs = (
            tuple(Path(p).resolve() for p in active_prompts_fn())
            if callable(active_prompts_fn)
            else tuple(Path(p).resolve() for p in parent.prompts_dirs)
        )
        mounted: list[SidecarWatchdogWorkflow] = []

        def configure(
            sub_base: BaseWorkflow,
            *,
            bound_prompts: tuple[Path, ...] = prompts_dirs,
            bound_rev: int = revision.revision_number if revision else -1,
            bound_allocs: tuple[Any, ...] = tuple(
                submission.agent_team.roles.get(WatchdogAgent.role_name, ())
            ),
            bound_mounted: list[SidecarWatchdogWorkflow] = mounted,
        ) -> None:
            assert isinstance(sub_base, SidecarWatchdogWorkflow)
            sub_base.attached_parent = parent
            sub_base.parent_prompts_dirs = bound_prompts
            sub_base.synced_parent_revision = bound_rev
            sub_base.synced_watchdog_allocations = bound_allocs
            sub_base.synced_parent_prompts = bound_prompts
            bound_mounted.append(sub_base)

        existing_record = (
            subworkflows_directory(parent.session_directory)
            / ATTACHED_WATCHDOG_SIDECAR_NAME
            / WorkflowConfig.RUNTIME_DIR_NAME
            / WorkflowConfig.SESSION_RECORD_NAME
        )
        mark_running = getattr(parent, "mark_watchdog_sidecar_running", None)
        if callable(mark_running):
            mark_running(running=True)
        run_task = asyncio.create_task(
            parent.run_subworkflow(
                SidecarWatchdogWorkflow,
                task=submission,
                name=ATTACHED_WATCHDOG_SIDECAR_NAME,
                resume=True if existing_record.is_file() else None,
                configure_workflow=configure,
            )
        )
        stop_watcher = asyncio.create_task(
            parent.wait_for_first_signal(
                parent.stop_requested.wait(),
                parent.task.wait_for_stop(),
            )
        )
        try:
            done, _ = await asyncio.wait(
                {run_task, stop_watcher},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stop_watcher in done and not run_task.done():
                await stop_attached_subworkflow_task(
                    mounted[0] if mounted else None,
                    run_task,
                    reason="Parent session stopping",
                    completed=parent.is_concluding_as_completed(),
                )
            elif run_task in done:
                try:
                    await run_task
                except Exception as sidecar_err:
                    if callable(mark_running):
                        mark_running(running=False)
                    if is_attached_parent_stopping(parent):
                        return
                    logger.warning(
                        "Attached sidecar-watchdog exited with fault ({}); cooling down 30s without interrupting parent workers.",
                        sidecar_err,
                    )
                    with suppress(TimeoutError):
                        await asyncio.wait_for(
                            parent.wait_for_first_signal(
                                parent.stop_requested.wait(),
                                parent.task.wait_for_stop(),
                            ),
                            timeout=30.0,
                        )
                    continue
                if callable(mark_running):
                    mark_running(running=False)
                disabled_by_parent = bool(mounted and mounted[0].attached_close_event.is_set())
                if disabled_by_parent and not is_attached_parent_stopping(parent):
                    await reclaim_disabled_subworkflow_if_empty(
                        parent.session_directory,
                        ATTACHED_WATCHDOG_SIDECAR_NAME,
                        terminal_session_name=(
                            parent.terminal_session_name if parent.active_workspace_id else None
                        ),
                    )
                    continue
                if not is_attached_parent_stopping(parent):
                    if _is_supervised_by_outer_watchdog(parent):
                        continue
                    # Refresh `seen_quota_epoch` after exit so a quota change that caused Watchdog
                    # to exhaust during `run_task` does not trigger an immediate 0ms respawn loop,
                    # and ignore unrelated seats' 429 epochs until Watchdog's own quota recovers.
                    seen_quota_epoch = parent.agent_scheduler.quota_epoch
                    if not _watchdog_has_healthy_quota(parent, submission):
                        while not is_attached_parent_stopping(
                            parent
                        ) and not _is_supervised_by_outer_watchdog(parent):
                            latest_rev = parent.task.current_task
                            latest_sub = (
                                build_watchdog_sidecar_submission(parent, latest_rev)
                                if latest_rev is not None
                                else None
                            )
                            if latest_sub is None or _watchdog_has_healthy_quota(
                                parent, latest_sub
                            ):
                                break
                            seen_quota_epoch = parent.agent_scheduler.quota_epoch
                            with suppress(TimeoutError):
                                await asyncio.wait_for(
                                    parent.wait_for_first_signal(
                                        parent.agent_scheduler.wait_for_quota_change(
                                            seen_quota_epoch
                                        ),
                                        parent.stop_requested.wait(),
                                        parent.task.wait_for_stop(),
                                    ),
                                    timeout=_OUTER_SUPERVISION_RECHECK_SECONDS,
                                )
                    else:
                        with suppress(TimeoutError):
                            await asyncio.wait_for(
                                parent.wait_for_first_signal(
                                    parent.agent_scheduler.wait_for_quota_change(seen_quota_epoch),
                                    parent.stop_requested.wait(),
                                    parent.task.wait_for_stop(),
                                ),
                                timeout=_OUTER_SUPERVISION_RECHECK_SECONDS,
                            )
        except asyncio.CancelledError:
            await stop_attached_subworkflow_task(
                mounted[0] if mounted else None,
                run_task,
                reason="Parent session stopping",
                completed=parent.is_concluding_as_completed(),
            )
            raise
        finally:
            if callable(mark_running):
                mark_running(running=False)
            await drain_tasks_uncancelled((stop_watcher,), cancel=True)
            await stop_attached_subworkflow_task(
                mounted[0] if mounted else None,
                run_task,
                reason="Parent session stopping",
                completed=parent.is_concluding_as_completed(),
                timeout_seconds=0.0,
            )


def _watchdog_has_healthy_quota(
    parent: TaskPoolWorkflow,
    submission: TaskSubmission,
) -> bool:
    """Return whether at least one Watchdog allocation in `submission` has unexhausted quota."""
    allocs = submission.agent_team.roles.get(WatchdogAgent.role_name, ())
    if not allocs:
        return False
    default_harness = canonical_harness_name(parent.default_agent_config.harness)
    for alloc in allocs:
        harness = (
            canonical_harness_name(alloc.harness) if alloc.harness is not None else default_harness
        )
        if not parent.agent_scheduler.is_pair_exhausted(harness, alloc.model):
            return True
    return False


def _outer_record_recently_active(outer_dir: Path, outer_rec: dict[str, Any] | None) -> bool:
    """Return whether `outer_dir` was updated or paused within `_OUTER_RESTART_GRACE_SECONDS`."""
    now_epoch = time.time()
    if isinstance(outer_rec, dict):
        for key in ("updated_at", "paused_at", "started_at"):
            raw_ts = outer_rec.get(key)
            if isinstance(raw_ts, int | float) and not isinstance(raw_ts, bool):
                age = now_epoch - float(raw_ts)
                if 0.0 <= age <= _OUTER_RESTART_GRACE_SECONDS:
                    return True
            elif isinstance(raw_ts, str) and raw_ts.strip():
                with suppress(ValueError):
                    parsed = datetime.fromisoformat(raw_ts.strip().replace("Z", "+00:00"))
                    if parsed.tzinfo is None:
                        parsed = parsed.replace(tzinfo=UTC)
                    age = now_epoch - parsed.timestamp()
                    if 0.0 <= age <= _OUTER_RESTART_GRACE_SECONDS:
                        return True
    record_path = outer_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
    with suppress(OSError):
        if record_path.is_file():
            age = now_epoch - record_path.stat().st_mtime
            if 0.0 <= age <= _OUTER_RESTART_GRACE_SECONDS:
                return True
    return False


def _is_supervised_by_outer_watchdog(parent: TaskPoolWorkflow) -> bool:
    """Return `True` when an enclosing Layer-2 `rsi-default` session owns Watchdog (including brief restarts)."""
    outer_dir = read_parent_outer_session_dir(parent.session_directory)
    if outer_dir is None or outer_dir.resolve() == parent.session_directory.resolve():
        return False
    has_outer_watchdog = (
        outer_dir / "subworkflows" / ATTACHED_WATCHDOG_SIDECAR_NAME
    ).is_dir() or is_outer_supervising_session(outer_dir, SessionUsageSummary())
    if not has_outer_watchdog:
        return False
    outer_rec = WorkflowRunner.read_workflow_session(outer_dir)
    if not isinstance(outer_rec, dict):
        # Transient mid-write or startup window for a real enclosing RSI session.
        return _outer_record_recently_active(outer_dir, None)
    state = str(outer_rec.get("state") or "").strip().lower()
    if state in (WorkflowState.COMPLETED.value, WorkflowState.FAILED.value):
        return False
    if state == WorkflowState.RUNNING.value and WorkflowRunner.has_valid_process_identity(
        outer_rec.get("pid"), outer_rec.get("process_created_at")
    ):
        return True
    # Hold off spawning a duplicate inner Watchdog across brief outer RSI restart/resume windows.
    return _outer_record_recently_active(outer_dir, outer_rec)


def build_watchdog_sidecar_submission(
    parent: TaskPoolWorkflow,
    revision: TaskRevision,
    *,
    allow_zero_quota: bool = False,
) -> TaskSubmission | None:
    """Derive a budget-neutral `TaskSubmission` for `SidecarWatchdogWorkflow`, or `None` if disabled.

    Enforces cross-family `Watchdog` oversight when 2+ healthy model families exist even when
    `Coordinator` explicitly passes `agent_team.roles`, and skips spawning a duplicate inner
    Watchdog when an enclosing Layer-2 `rsi-default` session already supervises both layers with
    one unified Watchdog.
    """
    if _is_supervised_by_outer_watchdog(parent) and not allow_zero_quota:
        return None
    parent_sub = revision.task_submission
    effective_roles = parent.effective_revision_team_roles(revision)
    raw_watchdog_allocs = list(effective_roles.get("Watchdog", ()))
    had_nonzero_watchdog = any(alloc.quota != 0 for alloc in raw_watchdog_allocs)
    if not had_nonzero_watchdog and not allow_zero_quota:
        return None

    default_harness = canonical_harness_name(parent.default_agent_config.harness)

    def _alloc_key(alloc: AgentAllocation) -> tuple[str, str | None, str | None]:
        return (
            canonical_harness_name(alloc.harness) if alloc.harness is not None else default_harness,
            alloc.model,
            alloc.effort,
        )

    def _alloc_family(alloc: AgentAllocation) -> str:
        harness = (
            canonical_harness_name(alloc.harness) if alloc.harness is not None else default_harness
        )
        return infer_model_family(harness, alloc.model)

    def _strip_alloc(alloc: AgentAllocation, *, quota: int) -> AgentAllocation:
        return alloc.model_copy(
            update={"quota": quota, "specialty": "", "skills": (), "knowledge": ()}
        )

    author_allocs = [
        alloc
        for author_role in ("Explorer", "Supervisor", "Maintainer", "Knowledge")
        for alloc in effective_roles.get(author_role, ())
        if alloc.quota != 0
    ]
    authorized_donors = [
        alloc
        for donor_role in (
            "Explorer",
            "Supervisor",
            "Maintainer",
            "Knowledge",
            "Checker",
            "ResourceManager",
            "Experimenter",
        )
        for alloc in effective_roles.get(donor_role, ())
        if alloc.quota != 0
    ]
    eligible_donors = authorized_donors
    author_families = list(
        dict.fromkeys(_alloc_family(alloc) for alloc in (author_allocs or eligible_donors))
    )

    active_watchdogs = [
        _strip_alloc(alloc, quota=1) for alloc in raw_watchdog_allocs if alloc.quota != 0
    ]
    backup_watchdogs = [
        _strip_alloc(alloc, quota=0) for alloc in raw_watchdog_allocs if alloc.quota == 0
    ]

    # Enforce cross-family oversight when all active Watchdogs match the sole author family and
    # another healthy model family is authorized on the team.
    if had_nonzero_watchdog and len(author_families) == 1 and active_watchdogs:
        only_author_family = author_families[0]
        if all(_alloc_family(alloc) == only_author_family for alloc in active_watchdogs):
            cross = next(
                (
                    alloc
                    for alloc in eligible_donors
                    if _alloc_family(alloc) != only_author_family
                    and not parent.agent_scheduler.is_pair_exhausted(
                        canonical_harness_name(alloc.harness)
                        if alloc.harness is not None
                        else default_harness,
                        alloc.model,
                    )
                ),
                None,
            )
            if cross is not None:
                backup_watchdogs = [
                    *(_strip_alloc(alloc, quota=0) for alloc in active_watchdogs),
                    *backup_watchdogs,
                ]
                active_watchdogs = [_strip_alloc(cross, quota=1)]

    watchdog_allocs: list[AgentAllocation] = []
    seen_models: set[tuple[str, str | None, str | None]] = set()
    for alloc in (*active_watchdogs, *backup_watchdogs):
        key = _alloc_key(alloc)
        if key in seen_models:
            continue
        seen_models.add(key)
        watchdog_allocs.append(alloc)

    for donor_role, donor_allocs in effective_roles.items():
        if donor_role in ("Coordinator", "Watchdog"):
            continue
        for donor in donor_allocs:
            donor_key = _alloc_key(donor)
            if donor_key in seen_models:
                continue
            seen_models.add(donor_key)
            watchdog_allocs.append(_strip_alloc(donor, quota=0))
    if not watchdog_allocs:
        fallback_model = parent.config.entry_model or default_harness_allocation_model(
            default_harness,
            session_directory=parent.session_directory,
        )
        watchdog_allocs.append(
            AgentAllocation(
                harness=default_harness,
                model=fallback_model,
                effort=parent.config.entry_effort
                or default_effort_for_harness_model(
                    default_harness,
                    fallback_model,
                    session_directory=parent.session_directory,
                ),
                quota=0,
            )
        )
    sidecar_team = parent_sub.agent_team.model_copy(
        update={
            "roles": {
                WatchdogAgent.role_name: watchdog_allocs,
            },
        }
    )
    sidecar_constraints = clear_local_budget_constraints(parent_sub.constraints)
    return parent_sub.model_copy(
        update={"agent_team": sidecar_team, "constraints": sidecar_constraints}
    )
