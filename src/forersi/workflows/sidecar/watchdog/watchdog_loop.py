# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Continuous KV-cached `Watchdog` patrol loop, `#0` opening reality check, and action execution."""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import sqlite3
import time
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import psutil
from loguru import logger
from pydantic import ValidationError

from forersi.config import WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    exclusive_file_lock,
    replace_path,
    write_private_text,
)
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes.base_agent import AgentState, BaseAgent
from forersi.workflow_runtimes.coordinator_agent import operator_intent_file_path
from forersi.workflow_runtimes.evaluation.report import (
    contains_private_eval_reference,
    private_eval_directory_for_session,
    resolve_existing_private_eval_directory,
    sanitize_private_eval_text,
)
from forersi.workflow_runtimes.exploration_pool import (
    SETTLED_EXPLORATION_STATUSES,
    ExplorationPool,
    find_affected_descendants,
)
from forersi.workflow_runtimes.exploration_pool.task_state import (
    read_latest_task_revision,
    resolve_effective_time_budget,
)
from forersi.workflow_runtimes.handoffs.history import session_transcript_text_views_directory
from forersi.workflow_runtimes.handoffs.turn_errors import (
    AgentQuotaExhaustedError,
    AgentStepSubmissionError,
    AgentTurnError,
    is_closed_runtime_turn_race,
    is_conversation_local_turn_fault,
    isolate_local_worker_fault,
)
from forersi.workflow_runtimes.mailbox import (
    CONTROL_CHANNEL_WATCHDOG_INNER,
    SessionMailbox,
)
from forersi.workflow_runtimes.monitoring.session_snapshot import (
    SessionSnapshot,
    capture_session_snapshot,
    format_session_snapshot,
    read_agent_state_rows,
    read_pool_items_safe,
)
from forersi.workflow_runtimes.monitoring.watchdog_reports import WatchdogReports
from forersi.workflow_runtimes.standards import resolve_principle_paths
from forersi.workflow_runtimes.state_graph import (
    format_direct_speaker_note,
    strip_self_speaker_prefix,
)
from forersi.workflow_runtimes.types import WorkflowState
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

from .checkpoint import (
    DEFAULT_PATROL_INTERVAL_SECONDS,
    MAX_PATROL_INTERVAL_SECONDS,
    MIN_PATROL_INTERVAL_SECONDS,
    WATCHDOG_CAUSAL_RESET_FILENAME,
    WatchdogActionKind,
    format_watchdog_self_telemetry,
)
from .tools import WatchdogAgent, WatchdogDecision, resolve_target_task_declaration_path

if TYPE_CHECKING:
    from forersi.workflow_runtimes.task_pool_workflow import TaskPoolWorkflow

    from .workflow import SidecarWatchdogWorkflow

__all__ = [
    "consume_cross_process_watchdog_inbox",
    "run_watchdog_loop",
]

_WATCHDOG_INBOX_FILENAME = "watchdog_inbox.jsonl"
_WATCHDOG_WAKE_QUEUE_FILENAME = "watchdog_wake_queue.jsonl"
_OPENING_POLL_SECONDS = 3.0
_INNER_WAKE_POLL_SECONDS = 5.0
_WATCHDOG_REFLECTION_INTERVAL = 5


def _consume_watchdog_wake_queue(
    session_dir: Path,
    *,
    prefix: str = "",
) -> list[str]:
    """Atomically drain `<session>/runtime/workflow/watchdog_wake_queue.jsonl` for cross-process wakes."""
    queue_path = (
        session_dir
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / _WATCHDOG_WAKE_QUEUE_FILENAME
    )
    if not queue_path.is_file():
        return []
    raw_lines: list[str] = []
    try:
        with exclusive_file_lock(queue_path.with_suffix(".jsonl.lock")):
            if not queue_path.is_file():
                return []
            raw_lines = queue_path.read_text(encoding="utf-8", errors="replace").splitlines()
            with suppress(OSError):
                queue_path.unlink(missing_ok=True)
    except OSError:
        return []
    reasons: list[str] = []
    for raw_line in raw_lines:
        stripped = raw_line.strip()
        if not stripped:
            continue
        reason_text = ""
        try:
            parsed = json.loads(stripped)
            if isinstance(parsed, dict):
                reason_text = str(parsed.get("reason") or "").strip()
            elif isinstance(parsed, str):
                reason_text = parsed.strip()
        except json.JSONDecodeError:
            reason_text = stripped
        if not reason_text:
            continue
        formatted = (
            f"{prefix}{reason_text}"
            if (prefix and not reason_text.startswith(prefix))
            else reason_text
        )
        if formatted not in reasons:
            reasons.append(formatted)
    return reasons


def _classify_watchdog_action(decision: WatchdogDecision) -> WatchdogActionKind:
    """Derive the canonical structured action kind for `decision` (highest-severity first)."""
    if (decision.pause_session_reason or "").strip():
        return "pause_session"
    if decision.invalidate_nodes or decision.restore_node_ids:
        return "repair_pool"
    if any(msg.urgent for msg in decision.messages):
        return "urgent_message"
    if decision.messages:
        return "message"
    if decision.role_quotas or (decision.upstream_graduation_note or "").strip():
        return "policy_update"
    return "observe"


def _extract_decision_targets(decision: WatchdogDecision) -> tuple[list[str], list[str]]:
    """Extract deduplicated structured target node IDs and seat names from `decision`."""
    nodes: list[str] = []
    for inv in decision.invalidate_nodes:
        nid = inv.node_id.strip().lstrip("#")
        if nid and nid not in nodes:
            nodes.append(nid)
    for raw_restore in decision.restore_node_ids:
        nid = raw_restore.rsplit(":", 1)[-1].strip().lstrip("#")
        if nid and nid not in nodes:
            nodes.append(nid)
    seats: list[str] = []
    for target in (m.target for m in decision.messages):
        short = target.rsplit("/", 1)[-1].strip()
        if short and short not in seats:
            seats.append(short)
    return nodes[:3], seats[:2]


def _is_baseline_settled_lightweight(target_dir: Path) -> bool:
    """WAL-token-cached O(1) check for `#0` first result without scanning usage or reports."""
    for item in read_pool_items_safe(target_dir):
        if item.exploration_id != BASELINE_ID:
            continue
        return (
            item.status in SETTLED_EXPLORATION_STATUSES
            or item.has_clean_experiment_result()
            or any(
                m.status in ("valid", "reference") and m.value is not None
                for m in item.measurements
            )
        )
    return False


def _default_patrol_interval_seconds(
    workflow: SidecarWatchdogWorkflow,
    target_dir: Path,
) -> int:
    """Return transparent default patrol interval when Watchdog omits `next_check_after_seconds`."""
    parent = workflow.attached_parent
    time_budget: float | None = None
    configured_default = DEFAULT_PATROL_INTERVAL_SECONDS
    if parent is not None:
        if (parent_rev := parent.task.current_task) is not None:
            time_budget = parent_rev.task_submission.constraints.time_budget
            raw_wd_interval = parent_rev.task_submission.agent_team.watchdog_interval_seconds
            if raw_wd_interval is not None:
                configured_default = int(raw_wd_interval)
    else:
        raw_rev = read_latest_task_revision(target_dir)
        if isinstance(raw_rev, dict):
            raw_team = raw_rev.get("agent_team")
            if isinstance(raw_team, dict):
                raw_wd_interval = raw_team.get("watchdog_interval_seconds")
                if (
                    isinstance(raw_wd_interval, int)
                    and not isinstance(raw_wd_interval, bool)
                    and raw_wd_interval > 0
                ):
                    configured_default = raw_wd_interval
    if time_budget is None:
        time_budget = resolve_effective_time_budget(target_dir)
    default_interval = (
        min(configured_default, max(MIN_PATROL_INTERVAL_SECONDS, int(time_budget / 3)))
        if time_budget is not None and time_budget > 0
        else configured_default
    )
    return max(MIN_PATROL_INTERVAL_SECONDS, min(MAX_PATROL_INTERVAL_SECONDS, default_interval))


async def _wait_for_watchdog_patrol(
    workflow: SidecarWatchdogWorkflow,
    target_dir: Path,
) -> list[str]:
    """Sleep at 0 LLM tokens until `#0` opening reality check, scheduled patrol, or explicit signal.

    `#0` opening reality check wakes immediately on `#0`'s first settled result via WAL-token-cached
    SQLite checks, while NEVER blocking Phase-2 scheduled patrol if `#0` stalls or the target
    workflow (`rsi-default`) has no `#0` exploration baseline.
    """
    parent = workflow.attached_parent
    ckpt = workflow.checkpoint
    expects_baseline = bool(getattr(parent, "owns_exploration_pool", True)) if parent else True
    default_patrol = await asyncio.to_thread(_default_patrol_interval_seconds, workflow, target_dir)
    if ckpt.next_check_at_epoch is None:
        initial_interval = (
            ckpt.next_check_after_seconds
            if ckpt.next_check_after_seconds is not None and ckpt.next_check_after_seconds > 0
            else default_patrol
        )
        ckpt.next_check_at_epoch = time.time() + float(initial_interval)

    while (
        not workflow.shutting_down
        and not workflow.attached_close_event.is_set()
        and not workflow.stop_requested.is_set()
        and not workflow.task.should_stop
    ):
        if parent is not None:
            prev_synced_rev = workflow.synced_parent_revision
            await workflow.sync_from_attached_parent()
            if workflow.synced_parent_revision != prev_synced_rev:
                new_default_patrol = await asyncio.to_thread(
                    _default_patrol_interval_seconds,
                    workflow,
                    target_dir,
                )
                if ckpt.next_check_after_seconds is not None and (
                    new_default_patrol < default_patrol
                    or ckpt.next_check_after_seconds > new_default_patrol
                ):
                    ckpt.next_check_after_seconds = min(
                        ckpt.next_check_after_seconds,
                        new_default_patrol,
                    )
                default_patrol = new_default_patrol
            if (
                workflow.shutting_down
                or workflow.attached_close_event.is_set()
                or workflow.stop_requested.is_set()
                or workflow.task.should_stop
                or parent.shutting_down
                or parent.stop_requested.is_set()
                or parent.task.should_stop
            ):
                return []

        fault_until = ckpt.fault_backoff_until_epoch
        if fault_until is not None:
            now_fault = time.time()
            fault_remaining = fault_until - now_fault
            if fault_remaining > 120.0:
                fault_until = now_fault + 120.0
                ckpt.fault_backoff_until_epoch = fault_until
                fault_remaining = 120.0
            if fault_remaining > 0.0:
                await _sleep_until_signal(
                    workflow,
                    timeout=min(fault_remaining, 15.0),
                    include_wake_signals=False,
                )
                continue
            ckpt.fault_backoff_until_epoch = None

        workflow.operator_interrupt.clear()
        reasons: list[str] = list(ckpt.pending_wake_reasons)
        ckpt.pending_wake_reasons.clear()
        if ckpt.pending_feedback and "operator_steering" not in reasons:
            reasons.append("operator_steering")
        if (
            await asyncio.to_thread(workflow.mailbox.has_pending, "watchdogs/watchdog-1")
            and "team_message_received" not in reasons
        ):
            reasons.append("team_message_received")
        if parent is not None:
            if callable(consume_fn := getattr(parent, "consume_watchdog_wake_reasons", None)):
                reasons.extend(consume_fn())
            if callable(consume_urgent := getattr(parent, "consume_watchdog_urgent_reasons", None)):
                for urgent_reason in consume_urgent():
                    if urgent_reason not in reasons:
                        reasons.append(urgent_reason)

        inner_dir_for_baseline = workflow.resolve_managed_inner_session_dir(target_dir)
        if (
            parent is not None
            and inner_dir_for_baseline is not None
            and inner_dir_for_baseline.is_dir()
        ):
            inner_wake_reasons = await asyncio.to_thread(
                _consume_watchdog_wake_queue,
                inner_dir_for_baseline,
                prefix="inner:",
            )
            for inner_reason in inner_wake_reasons:
                if inner_reason not in reasons:
                    reasons.append(inner_reason)

        if reasons:
            return list(dict.fromkeys(reasons))

        # Phase 1 (non-blocking): wake immediately on `#0` first result without starving patrol timer.
        is_rsi_outer = (
            getattr(parent, "workflow_name", "") == "rsi-default"
            or inner_dir_for_baseline is not None
        )
        baseline_check_dir = inner_dir_for_baseline if is_rsi_outer else target_dir
        if (
            expects_baseline
            and not ckpt.opening_reality_check_done
            and baseline_check_dir is not None
            and await asyncio.to_thread(_is_baseline_settled_lightweight, baseline_check_dir)
        ):
            return ["opening_reality_check_#0"]

        # Phase 2: Gentle scheduled patrol at 0 idle tokens (always active even if `#0` is pending).
        now = time.time()
        max_interval = float(
            ckpt.next_check_after_seconds
            if ckpt.next_check_after_seconds is not None and ckpt.next_check_after_seconds > 0
            else default_patrol
        )
        due_at = ckpt.next_check_at_epoch
        if due_at is None or (due_at - now) > max_interval:
            due_at = now + max_interval
            ckpt.next_check_at_epoch = due_at
        remaining = due_at - now
        if remaining <= 0.0:
            return ["scheduled_patrol"]
        if expects_baseline and not ckpt.opening_reality_check_done:
            poll_cap = _OPENING_POLL_SECONDS
        elif inner_dir_for_baseline is not None:
            poll_cap = _INNER_WAKE_POLL_SECONDS
        else:
            poll_cap = 15.0
        await _sleep_until_signal(workflow, timeout=min(remaining, poll_cap))
    return []


async def _sleep_until_signal(
    workflow: SidecarWatchdogWorkflow,
    *,
    timeout: float,
    include_wake_signals: bool = True,
) -> None:
    """Block cleanly until `timeout`, operator/inbox interrupt, parent wake event, or stop signal."""
    waiters = [
        workflow.stop_requested.wait(),
        workflow.attached_close_event.wait(),
        workflow.task.wait_for_stop(),
    ]
    if include_wake_signals:
        waiters.append(workflow.operator_interrupt.wait())
        wd_seat_event = workflow.wake_bus.seat_event("watchdogs/watchdog-1")
        wd_seat_event.clear()
        if await asyncio.to_thread(workflow.mailbox.has_pending, "watchdogs/watchdog-1"):
            return
        waiters.append(wd_seat_event.wait())
    parent = workflow.attached_parent
    if parent is not None:
        waiters.append(parent.stop_requested.wait())
        waiters.append(parent.task.wait_for_stop())
        if include_wake_signals and hasattr(parent, "watchdog_wake"):
            waiters.append(parent.watchdog_wake.wait())
    with suppress(TimeoutError):
        await asyncio.wait_for(workflow.wait_for_first_signal(*waiters), timeout=max(0.1, timeout))


async def run_watchdog_loop(workflow: SidecarWatchdogWorkflow, workspace_id: str) -> None:
    """Drive the continuous KV-cached `Watchdog` patrol loop with periodic strategic self-audit.

    Lifecycle:
        _wait_for_watchdog_patrol() (0-token sleep until `#0` first result, timer, or urgent wake)
            --> ensure_lead_member() + check causal reset / lossless 2x512K-55% shift rotation
            --> capture single read-only SQLite `SessionSnapshot` (1-2 KB factual index)
            --> render `watchdog/review.j2` (+ `watchdog/owner_reflection.j2` every N-th check-in)
            --> request_submission(`submit_watchdog_audit`)
            --> _apply_watchdog_decision() + schedule gentle next patrol
    """
    standalone_one_shot = workflow.attached_parent is None
    rapid_retry_streak = 0
    while (
        not workflow.shutting_down
        and not workflow.attached_close_event.is_set()
        and not workflow.stop_requested.is_set()
        and not workflow.task.should_stop
    ):
        await workflow.sync_from_attached_parent()
        target_dir = workflow.resolve_target_session_dir()
        if target_dir is None or not target_dir.is_dir():
            return

        if standalone_one_shot:
            rec = WorkflowRunner.read_workflow_session(target_dir)
            target_live = isinstance(rec, dict) and rec.get("state") == WorkflowState.RUNNING.value
            wake_reasons = (
                await _wait_for_watchdog_patrol(workflow, target_dir)
                if target_live
                else ["standalone_forensic_audit"]
            )
        else:
            wake_reasons = await _wait_for_watchdog_patrol(workflow, target_dir)

        if not wake_reasons or workflow.shutting_down:
            return
        if workflow.attached_parent is not None:
            await workflow.sync_from_attached_parent()
            if (
                workflow.shutting_down
                or workflow.attached_close_event.is_set()
                or workflow.stop_requested.is_set()
                or workflow.task.should_stop
                or not workflow._has_active_role_quota(WatchdogAgent)
            ):
                return

        rev_num = workflow.checkpoint.review_number + 1
        is_opening_check = (
            not workflow.checkpoint.opening_reality_check_done
            and "opening_reality_check_#0" in wake_reasons
        )
        try:
            watchdog = await workflow.ensure_lead_member(workspace_id)
            watchdog = await _maybe_rotate_or_reset_watchdog(
                workflow,
                watchdog,
                target_dir,
                workspace_id=workspace_id,
            )
            dispatched_feedback = workflow.checkpoint.pending_feedback
            if dispatched_feedback:
                watchdog.add_to_inbox(
                    format_direct_speaker_note("coordinator", dispatched_feedback),
                    sender="coordinator",
                    coalesce_key="operator_steering",
                )

            inner_target_dir = workflow.resolve_managed_inner_session_dir(target_dir)
            watchdog.sync_accessible_directories()
            text_view_dir = session_transcript_text_views_directory(workflow.session_directory)
            snapshot = await asyncio.to_thread(capture_session_snapshot, target_dir)
            snapshot_brief = await asyncio.to_thread(
                format_session_snapshot,
                snapshot,
                include_spend=True,
                transcript_text_view_dir=text_view_dir,
            )
            inner_snap: SessionSnapshot | None = None
            inner_brief = ""
            if inner_target_dir is not None:
                inner_snap = await asyncio.to_thread(capture_session_snapshot, inner_target_dir)
                inner_brief = await asyncio.to_thread(
                    format_session_snapshot,
                    inner_snap,
                    include_spend=True,
                    transcript_text_view_dir=text_view_dir,
                )

            is_reflection = bool(
                rev_num > 1
                and (rev_num - workflow.checkpoint.last_reflection_review_number)
                >= _WATCHDOG_REFLECTION_INTERVAL
            )
            reflection_cycle = (workflow.checkpoint.reflection_count + 1) if is_reflection else 0

            self_telemetry = await asyncio.to_thread(
                format_watchdog_self_telemetry,
                workflow.checkpoint,
                target_dir=target_dir,
                sidecar_dir=workflow.session_directory,
                inner_dir=inner_target_dir,
                review_number=rev_num,
                reflection_interval=_WATCHDOG_REFLECTION_INTERVAL,
            )
            intent_path = operator_intent_file_path(target_dir)
            raw_decl_path = resolve_target_task_declaration_path(target_dir) or (
                target_dir / WorkflowConfig.RUNTIME_DIR_NAME / "task" / "revision_1.json"
            )
            standards = [str(p) for p in resolve_principle_paths(("code_style",))]
            review_body = workflow.render_role_prompt(
                "watchdog/review.j2",
                {
                    "review_number": rev_num,
                    "is_opening_check": is_opening_check,
                    "is_reflection": is_reflection,
                    "reflection_cycle": reflection_cycle,
                    "reflection_interval": _WATCHDOG_REFLECTION_INTERVAL,
                    "standalone_readonly_mode": standalone_one_shot,
                    "target_session_directory": target_dir,
                    "inner_session_directory": inner_target_dir,
                    "snapshot_brief": snapshot_brief,
                    "inner_snapshot_brief": inner_brief,
                    "eval_workers_dir": snapshot.eval_workers_dir
                    or (inner_snap.eval_workers_dir if inner_snap is not None else None),
                    "private_eval_dir": snapshot.private_eval_dir
                    or (inner_snap.private_eval_dir if inner_snap is not None else None),
                    "checker_review_history_dir": snapshot.checker_review_history_dir
                    or (inner_snap.checker_review_history_dir if inner_snap is not None else None),
                    "session_knowledge_dir": snapshot.session_knowledge_dir
                    or (inner_snap.session_knowledge_dir if inner_snap is not None else None),
                    "watchdog_self_telemetry": self_telemetry,
                    "operator_intent_path": intent_path,
                    "operator_intent_exists": intent_path.is_file(),
                    "raw_task_declaration_path": raw_decl_path,
                    "wake_reasons": wake_reasons,
                    "reversible_invalidations": _collect_active_invalidation_labels(
                        workflow.attached_parent, inner_target_dir
                    ),
                    "principle_paths": standards,
                },
            )
            user_hdr = workflow.render_role_prompt(
                "common/user.j2",
                {
                    "viewer_workgroup": watchdog.workgroup.workgroup_name,
                    "viewer_member": watchdog.get_full_name(),
                },
            )
            outbound_prompt = merge_prompts([user_hdr, review_body])

            watchdog.pending_decision = None
            try:
                ok = await watchdog.request_submission(
                    outbound_prompt,
                    watchdog.audit_tools,
                    retry_prompt=(
                        "Your oversight findings are already in context: call "
                        "`submit_watchdog_audit` directly now."
                    ),
                )
                if not ok or watchdog.pending_decision is None:
                    raise AgentStepSubmissionError(
                        f"{watchdog.get_full_name()} did not call `submit_watchdog_audit`.",
                        agent=watchdog,
                        step=watchdog.audit_tools.step,
                    )
            except AgentQuotaExhaustedError as quota_error:
                if await workflow.failover_exhausted_agent(
                    quota_error,
                    required_roles=(WatchdogAgent,),
                ):
                    continue
                raise
            except AgentTurnError as turn_err:
                if not is_conversation_local_turn_fault(
                    turn_err,
                    model_verified=watchdog.ensure_model_verified_from_history(),
                    include_exhausted_transient=True,
                ):
                    raise
                await isolate_local_worker_fault(watchdog, reason=f"watchdog_review: {turn_err}")
                if standalone_one_shot:
                    raise
                cooldown_until = time.time() + 120.0
                workflow.checkpoint.next_check_at_epoch = cooldown_until
                workflow.checkpoint.fault_backoff_until_epoch = cooldown_until
                workflow.save_checkpoint()
                continue
            except RuntimeError as rt_err:
                if is_closed_runtime_turn_race(
                    rt_err,
                    watchdog,
                    workflow_stopping=(
                        workflow.shutting_down
                        or workflow.stop_requested.is_set()
                        or workflow.task.should_stop
                    ),
                ):
                    if watchdog.agent_name in watchdog.workgroup.agents:
                        await watchdog.workgroup.discard_member(watchdog)
                    rapid_retry_streak += 1
                    await _sleep_until_signal(
                        workflow,
                        timeout=min(5.0, 2.0 * rapid_retry_streak),
                        include_wake_signals=False,
                    )
                    continue
                raise

            rapid_retry_streak = 0
            decision = watchdog.pending_decision
            action_kind = _classify_watchdog_action(decision)
            target_nodes, target_seats = _extract_decision_targets(decision)
            published_report = await _apply_watchdog_decision(
                workflow,
                watchdog,
                decision,
                target_dir=target_dir,
                snapshot=snapshot,
                review_number=rev_num,
                inner_target_dir=inner_target_dir,
            )

            now_wall = time.time()
            if decision.next_check_after_seconds is not None:
                next_interval = max(
                    MIN_PATROL_INTERVAL_SECONDS,
                    min(MAX_PATROL_INTERVAL_SECONDS, int(decision.next_check_after_seconds)),
                )
            else:
                next_interval = await asyncio.to_thread(
                    _default_patrol_interval_seconds,
                    workflow,
                    target_dir,
                )
            ckpt = workflow.checkpoint
            ckpt.review_number = rev_num
            is_rsi_outer = (
                getattr(workflow.attached_parent, "workflow_name", "") == "rsi-default"
                or snapshot.workflow_spec == "rsi-default"
                or inner_target_dir is not None
            )
            if is_opening_check or (
                inner_snap.baseline_settled
                if is_rsi_outer and inner_snap is not None
                else (not is_rsi_outer and snapshot.baseline_settled)
            ):
                ckpt.opening_reality_check_done = True
            ckpt.next_check_after_seconds = next_interval
            ckpt.next_check_at_epoch = now_wall + float(next_interval)
            ckpt.fault_backoff_until_epoch = None
            ckpt.last_summary = decision.summary.strip()[:240]
            if dispatched_feedback and ckpt.pending_feedback == dispatched_feedback:
                ckpt.pending_feedback = None
            ckpt.record_checkin(
                review_number=rev_num,
                wall_epoch=now_wall,
                is_reflection=is_reflection,
                had_intervention=decision.has_intervention,
                action_kind=action_kind,
                report_published=published_report is not None,
                report_name=published_report.name if published_report is not None else "",
                next_check_seconds=next_interval,
                wake_reasons=wake_reasons,
                target_nodes=target_nodes,
                target_seats=target_seats,
            )
            workflow.save_checkpoint()
            cleaned_pause = (decision.pause_session_reason or "").strip()
            if cleaned_pause and workflow.attached_parent is not None:
                workflow.attached_parent.request_operator_stop(
                    cleaned_pause,
                    finish_task=False,
                    source="watchdog",
                )
                return
            await workflow.rotate_lead_if_needed(watchdog, allow_active_worktree_relay=True)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if standalone_one_shot:
                raise
            logger.opt(exception=True).warning(
                "Watchdog check-in #{} fault isolated ({}); cooling down 60s without affecting parent.",
                rev_num,
                exc,
            )
            cooldown_until = time.time() + 60.0
            workflow.checkpoint.next_check_at_epoch = cooldown_until
            workflow.checkpoint.fault_backoff_until_epoch = cooldown_until
            workflow.save_checkpoint()

        if standalone_one_shot:
            rec = WorkflowRunner.read_workflow_session(target_dir)
            if not isinstance(rec, dict) or rec.get("state") != WorkflowState.RUNNING.value:
                return


async def _maybe_rotate_or_reset_watchdog(
    workflow: SidecarWatchdogWorkflow,
    watchdog: WatchdogAgent,
    target_dir: Path,
    *,
    workspace_id: str,
) -> WatchdogAgent:
    """Apply outer causal reset if requested, or unified lossless 2x512K-55% shift rotation."""
    reset_marker = target_dir / WorkflowConfig.RUNTIME_DIR_NAME / WATCHDOG_CAUSAL_RESET_FILENAME
    if reset_marker.is_file():
        note = ""
        with suppress(OSError):
            note = reset_marker.read_text(encoding="utf-8", errors="replace").strip()
            reset_marker.unlink(missing_ok=True)
        workflow.checkpoint.reset_for_causal_replacement()
        await watchdog.reset_conversation(preserve_heritage=False)
        if note:
            watchdog.add_to_inbox(
                format_direct_speaker_note("supervisor", note),
                sender="supervisor",
                coalesce_key="causal_reset",
            )
        return watchdog

    if await workflow.rotate_lead_if_needed(watchdog, allow_active_worktree_relay=True):
        return await workflow.ensure_lead_member(workspace_id)
    return watchdog


async def _apply_watchdog_decision(
    workflow: SidecarWatchdogWorkflow,
    watchdog: WatchdogAgent,
    decision: WatchdogDecision,
    *,
    target_dir: Path,
    snapshot: SessionSnapshot,
    review_number: int,
    inner_target_dir: Path | None = None,
) -> Path | None:
    """Execute `WatchdogDecision` actions cleanly across outer and managed inner sessions."""
    parent = workflow.attached_parent
    resolved_inner_dir = inner_target_dir or workflow.resolve_managed_inner_session_dir(target_dir)
    _ = snapshot
    report_lines: list[str] = []

    private_dirs = tuple(
        dict.fromkeys(
            p
            for sdir in (target_dir, resolved_inner_dir)
            if sdir is not None
            for p in (
                private_eval_directory_for_session(sdir),
                resolve_existing_private_eval_directory(sdir),
            )
            if p is not None
        )
    )

    def _redact_public_text(raw_text: str) -> str:
        text_out = raw_text
        for pdir in private_dirs:
            text_out = sanitize_private_eval_text(text_out, private_eval_dir=pdir)
        return sanitize_private_eval_text(text_out)

    def _is_private_path_str(raw_path: str) -> bool:
        return contains_private_eval_reference(raw_path) or any(
            contains_private_eval_reference(raw_path, private_eval_dir=pdir)
            for pdir in private_dirs
        )

    # 1. Direct natural human messages to any seat (independent high-priority Watchdog channel).
    for idx, msg_entry in enumerate(decision.messages, start=1):
        plain_text = strip_self_speaker_prefix(watchdog.get_full_name(), msg_entry.message)
        delivered = await _deliver_watchdog_message(
            workflow,
            target=msg_entry.target,
            message=plain_text,
            urgent=msg_entry.urgent,
            sender=watchdog.get_full_name(),
            coalesce_key=f"watchdog:{review_number}:{idx}",
            layer=msg_entry.layer,
            inner_dir=resolved_inner_dir,
        )
        mode_lbl = "urgent interrupt" if msg_entry.urgent else "queued note"
        report_lines.append(
            f"- Sent {mode_lbl} to `{msg_entry.target}` (delivered={delivered}): {plain_text}"
        )

    # 2. Reversible whole-node or per-(node_id, label) invalidation with descendant recalibration alerts.
    if decision.invalidate_nodes and parent is not None:
        outer_whole_ids: list[str] = []
        outer_label_map: dict[str, list[str]] = {}
        outer_reasons: list[str] = []
        inner_whole_ids: list[str] = []
        inner_label_map: dict[str, list[str]] = {}
        inner_reasons: list[str] = []
        outer_pool = getattr(parent, "exploration_pool", None)
        inner_pool_ro = (
            ExplorationPool(resolved_inner_dir, read_only=True)
            if resolved_inner_dir is not None and resolved_inner_dir.is_dir()
            else None
        )
        for entry in decision.invalidate_nodes:
            nid = entry.node_id.strip().lstrip("#")
            if not nid:
                continue
            clean_labels = [lbl.strip() for lbl in entry.labels if lbl.strip()]
            if nid == BASELINE_ID and not clean_labels:
                continue
            target_layer = (
                "inner" if (entry.layer == "inner" and resolved_inner_dir is not None) else "outer"
            )
            source_pool = inner_pool_ro if target_layer == "inner" else outer_pool
            if source_pool is None:
                logger.warning(
                    "Skipping Watchdog invalidation of {}:{} because its pool is unavailable.",
                    target_layer,
                    nid,
                )
                report_lines.append(
                    f"- Skipped invalidating {target_layer}:#{nid} (pool unavailable): {entry.evidence}"
                )
                continue
            try:
                source_pool.get(nid)
            except (OSError, sqlite3.Error, ValueError) as lookup_err:
                logger.warning(
                    "Aborting Watchdog invalidation of {}:{} because node lookup failed: {}",
                    target_layer,
                    nid,
                    lookup_err,
                )
                report_lines.append(
                    f"- Aborted invalidating {target_layer}:#{nid} (node lookup failed: {lookup_err})"
                )
                continue
            label_tag = f" labels={clean_labels}" if clean_labels else ""
            safe_evidence = _redact_public_text(entry.evidence)
            if target_layer == "inner":
                if clean_labels:
                    bucket = inner_label_map.setdefault(nid, [])
                    for lbl in clean_labels:
                        if lbl not in bucket:
                            bucket.append(lbl)
                elif nid not in inner_whole_ids:
                    inner_whole_ids.append(nid)
                inner_reasons.append(f"inner:#{nid}{label_tag}: {safe_evidence}")
            else:
                if clean_labels:
                    bucket = outer_label_map.setdefault(nid, [])
                    for lbl in clean_labels:
                        if lbl not in bucket:
                            bucket.append(lbl)
                elif nid not in outer_whole_ids:
                    outer_whole_ids.append(nid)
                outer_reasons.append(f"#{nid}{label_tag}: {safe_evidence}")

        if outer_whole_ids or outer_label_map:
            reason_text = "; ".join(outer_reasons)
            repair_hook = getattr(parent, "execute_watchdog_pool_repair", None)
            if callable(repair_hook):
                hook_params = inspect.signature(repair_hook).parameters
                if "invalidate_node_labels" in hook_params:
                    await repair_hook(
                        invalidate_node_ids=outer_whole_ids,
                        demote_mature_node_ids=outer_whole_ids,
                        role_quotas={},
                        reason=reason_text,
                        invalidate_node_labels=outer_label_map,
                    )
                else:
                    if outer_whole_ids:
                        await repair_hook(
                            invalidate_node_ids=outer_whole_ids,
                            demote_mature_node_ids=outer_whole_ids,
                            role_quotas={},
                            reason=reason_text,
                        )
                    if outer_label_map and outer_pool is not None:
                        for nid, lbls in outer_label_map.items():
                            with suppress(OSError, sqlite3.Error, ValueError):
                                outer_pool.invalidate_measurements(
                                    nid,
                                    reason_text,
                                    conditions=lbls,
                                    retire=False,
                                    invalidated_by=watchdog.get_full_name(),
                                )
            elif outer_pool is not None:
                for nid in outer_whole_ids:
                    with suppress(OSError, sqlite3.Error, ValueError):
                        outer_pool.invalidate_measurements(
                            nid,
                            reason_text,
                            retire=True,
                            invalidated_by=watchdog.get_full_name(),
                        )
                for nid, lbls in outer_label_map.items():
                    with suppress(OSError, sqlite3.Error, ValueError):
                        outer_pool.invalidate_measurements(
                            nid,
                            reason_text,
                            conditions=lbls,
                            retire=False,
                            invalidated_by=watchdog.get_full_name(),
                        )
            report_lines.append(
                f"- Invalidated nodes (reversible SQLite backup saved): {reason_text}"
            )
            if outer_pool is not None:
                affected = find_affected_descendants(
                    outer_pool.list(),
                    [*outer_whole_ids, *outer_label_map],
                )
                if affected:
                    desc_txt = ", ".join(
                        f"`#{d.exploration_id}` ({d.status}: {d.name})"
                        for d in affected
                        if d.exploration_id
                    )
                    report_lines.append(
                        f"- Affected descendants flagged for recalibration/review: {desc_txt}"
                    )

        if (inner_whole_ids or inner_label_map) and resolved_inner_dir is not None:
            reason_text = "; ".join(inner_reasons)
            inner_rec = WorkflowRunner.read_workflow_session(resolved_inner_dir)
            inner_running = (
                isinstance(inner_rec, dict)
                and str(inner_rec.get("state") or "").strip().lower() == WorkflowState.RUNNING.value
            )
            if inner_running:
                await asyncio.to_thread(
                    _enqueue_cross_process_watchdog_action,
                    resolved_inner_dir,
                    {
                        "action": "invalidate_nodes",
                        "sender": watchdog.get_full_name(),
                        "node_ids": inner_whole_ids,
                        "node_labels": inner_label_map,
                        "reason": reason_text,
                    },
                )
            else:
                inner_pool_rw = ExplorationPool(resolved_inner_dir)
                for nid in inner_whole_ids:
                    with suppress(OSError, sqlite3.Error, ValueError):
                        inner_pool_rw.invalidate_measurements(
                            nid,
                            reason_text,
                            retire=True,
                            invalidated_by=watchdog.get_full_name(),
                        )
                for nid, lbls in inner_label_map.items():
                    with suppress(OSError, sqlite3.Error, ValueError):
                        inner_pool_rw.invalidate_measurements(
                            nid,
                            reason_text,
                            conditions=lbls,
                            retire=False,
                            invalidated_by=watchdog.get_full_name(),
                        )
            report_lines.append(
                f"- Invalidated inner nodes (reversible SQLite backup saved): {reason_text}"
            )
            if inner_pool_ro is not None:
                affected_inner = find_affected_descendants(
                    inner_pool_ro.list(),
                    [*inner_whole_ids, *inner_label_map],
                )
                if affected_inner:
                    desc_txt = ", ".join(
                        f"`inner:#{d.exploration_id}` ({d.status}: {d.name})"
                        for d in affected_inner
                        if d.exploration_id
                    )
                    report_lines.append(
                        f"- Affected inner descendants flagged for recalibration/review: {desc_txt}"
                    )

    # 3. Reversible restoration of any falsely invalidated node from SQLite `invalidated_node_backups`.
    if decision.restore_node_ids and parent is not None:
        outer_pool = getattr(parent, "exploration_pool", None)
        restore_reason = f"Reversed Watchdog invalidation at check-in #{review_number}."
        for backup_key in decision.restore_node_ids:
            if ":" in backup_key:
                layer_name, nid = backup_key.split(":", 1)
            else:
                layer_name, nid = "outer", backup_key
            nid = nid.strip().lstrip("#")
            if not nid:
                continue
            if layer_name == "inner" and resolved_inner_dir is not None:
                inner_rec = WorkflowRunner.read_workflow_session(resolved_inner_dir)
                inner_running = (
                    isinstance(inner_rec, dict)
                    and str(inner_rec.get("state") or "").strip().lower()
                    == WorkflowState.RUNNING.value
                )
                if inner_running:
                    await asyncio.to_thread(
                        _enqueue_cross_process_watchdog_action,
                        resolved_inner_dir,
                        {
                            "action": "restore_node",
                            "sender": watchdog.get_full_name(),
                            "node_id": nid,
                            "reason": restore_reason,
                        },
                    )
                    restored_ok = True
                else:
                    restored_ok = await asyncio.to_thread(
                        ExplorationPool(resolved_inner_dir).restore_node,
                        nid,
                        reason=restore_reason,
                    )
                if restored_ok:
                    report_lines.append(f"- Restored inner node `#{nid}` from SQLite backup.")
            elif outer_pool is not None:
                restored_ok = await asyncio.to_thread(
                    outer_pool.restore_node,
                    nid,
                    reason=restore_reason,
                )
                if restored_ok:
                    report_lines.append(f"- Restored node `#{nid}` from SQLite backup.")

    # 4. Adjust role quotas / halt low-ROI sidecars.
    if decision.role_quotas and parent is not None:
        outer_quotas: dict[str, int | str] = {}
        inner_quotas: dict[str, int | str] = {}
        for entry in decision.role_quotas:
            if resolved_inner_dir is not None and (
                entry.layer == "inner"
                or (entry.layer is None and entry.role in ("Explorer", "Experimenter", "Knowledge"))
            ):
                inner_quotas[entry.role] = entry.quota
            else:
                outer_quotas[entry.role] = entry.quota
        quota_reason = decision.summary.strip() or "Watchdog role quota adjustment"
        if outer_quotas:
            repair_hook = getattr(parent, "execute_watchdog_pool_repair", None)
            if callable(repair_hook):
                await repair_hook(
                    invalidate_node_ids=(),
                    demote_mature_node_ids=(),
                    role_quotas=outer_quotas,
                    reason=quota_reason,
                )
            report_lines.append(f"- Adjusted role quotas: {outer_quotas}")
        if inner_quotas and resolved_inner_dir is not None:
            await asyncio.to_thread(
                _enqueue_cross_process_watchdog_action,
                resolved_inner_dir,
                {
                    "action": "role_quotas",
                    "sender": watchdog.get_full_name(),
                    "role_quotas": inner_quotas,
                    "reason": quota_reason,
                },
            )
            report_lines.append(f"- Adjusted inner role quotas: {inner_quotas}")

    # 6. Record verified platform issues into `<session>/upstream_issues.md`.
    cleaned_grad = _redact_public_text((decision.upstream_graduation_note or "").strip())
    if cleaned_grad and parent is not None:
        public_inspected_paths = [
            p for p in decision.inspected_paths if not _is_private_path_str(p)
        ]
        grad_path = await asyncio.to_thread(
            parent.record_upstream_graduation_note,
            cleaned_grad,
            source=watchdog.get_full_name(),
            review_number=review_number,
            inspected_paths=public_inspected_paths,
        )
        report_lines.append(f"- Recorded platform gap in `{grad_path}`: {cleaned_grad}")

    # 7. Record pause note in the Watchdog report before `run_watchdog_loop` saves checkpoint & pauses parent.
    cleaned_pause = (decision.pause_session_reason or "").strip()
    if cleaned_pause and parent is not None:
        report_lines.append(f"- Paused session for human review: {cleaned_pause}")

    # Never write routine peace-day reports when healthy and silent.
    cleaned_summary = decision.summary.strip()
    should_publish = bool(parent is None or decision.has_intervention or cleaned_summary)
    if not should_publish:
        return None

    def _publish_report_sync() -> Path:
        report_root = target_dir if parent is not None else workflow.session_directory
        reports = WatchdogReports(report_root)
        report_num = reports.next_available_review_number(watchdog.agent_name, review_number)
        draft_path = reports.start_review(watchdog.agent_name, report_num)

        safe_inspected: list[str] = []
        redacted_private_count = 0
        for raw_p in decision.inspected_paths:
            if _is_private_path_str(raw_p):
                redacted_private_count += 1
            else:
                safe_inspected.append(f"`{raw_p}`")
        if redacted_private_count > 0:
            safe_inspected.append(
                f"`[private_eval redacted: {redacted_private_count} restricted file(s)]`"
            )

        lines = [f"# Review #{report_num}", ""]
        if cleaned_summary:
            lines.append(_redact_public_text(cleaned_summary))
            lines.append("")
        lines.append("Inspected primary files: " + ", ".join(safe_inspected))
        if report_lines:
            lines.append("")
            lines.extend(_redact_public_text(line) for line in report_lines)
        write_private_text(
            draft_path,
            "\n".join(lines).rstrip() + "\n",
            dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
        )
        return reports.publish(
            draft_path,
            draft_path,
            is_intervention=decision.has_intervention,
        )

    return await asyncio.to_thread(_publish_report_sync)


async def _deliver_watchdog_message_on_workflow(
    parent: TaskPoolWorkflow,
    *,
    target: str,
    message: str,
    urgent: bool,
    sender: str,
    coalesce_key: str,
) -> bool:
    """Deliver a shell-free Watchdog message onto `parent` (live, dormant, or unstarted sidecar)."""
    plain_text = strip_self_speaker_prefix(sender, message)
    if not plain_text:
        return False
    short = target.rsplit("/", 1)[-1].strip().lower()
    if short == "coordinator" or target.lower() == "global/coordinator":
        if parent.coordinator is not None and not parent.coordinator.agent_runtime.closed:
            if (
                urgent
                and parent.coordinator.state == AgentState.RUNNING
                and await parent.coordinator.preempt_and_steer(
                    plain_text,
                    sender=sender,
                    queue_if_idle=False,
                )
            ):
                return True
            effective_key = coalesce_key or "watchdog_message"
            if parent.is_resident_coordinator_enabled():
                parent.emit_coordinator_event(
                    kind="escalation_request",
                    source=sender,
                    coalesce_key=effective_key,
                    summary=plain_text,
                )
            else:
                parent.coordinator.deliver_inbox_message(
                    plain_text,
                    sender=sender,
                    coalesce_key=effective_key,
                )
            return True
        parent.notify_intent_ambiguity(plain_text, source=sender)
        return True

    # Attached Checker & Knowledge sidecars always route through `enqueue_watchdog_note` FIRST so
    # wake/steering state stays consistent whether seats are busy, sleeping, or not yet started.
    wg_prefix, _, _ = target.partition("/")
    kb_sidecar = getattr(parent, "knowledge_live_sidecar", None)
    kb_wf = getattr(kb_sidecar, "subworkflow", None) if kb_sidecar is not None else None
    if wg_prefix == "knowledge" or short.startswith("knowledge"):
        is_enabled_fn = getattr(kb_sidecar, "is_enabled", None)
        if kb_sidecar is not None and callable(is_enabled_fn) and not is_enabled_fn():
            return False
        enqueue_fn = getattr(kb_sidecar, "enqueue_watchdog_note", None)
        if callable(enqueue_fn):
            return bool(await enqueue_fn(plain_text, urgent=urgent, sender=sender))
        if kb_wf is not None and callable(wake_fn := getattr(kb_wf, "wake_lead_member", None)):
            await wake_fn("watchdog_guidance", plain_text, steer=urgent, sender=sender)
            return True

    checker_sidecar = getattr(parent, "checker_sidecar", None)
    checker_wf = (
        getattr(checker_sidecar, "subworkflow", None) if checker_sidecar is not None else None
    )
    if wg_prefix == "checkers" or short.startswith("checker"):
        enqueue_fn = getattr(checker_sidecar, "enqueue_watchdog_note", None)
        if callable(enqueue_fn):
            return bool(await enqueue_fn(plain_text, urgent=urgent, sender=sender))
        if checker_wf is not None and callable(
            wake_fn := getattr(checker_wf, "wake_lead_member", None)
        ):
            await wake_fn("watchdog_guidance", plain_text, steer=urgent, sender=sender)
            return True

    # Direct search across parent workgroups and running attached sidecars (Checker, Knowledge).
    search_workflows = [parent]
    for sub_attr in ("checker_sidecar", "knowledge_live_sidecar"):
        sidecar = getattr(parent, sub_attr, None)
        sub_wf = getattr(sidecar, "subworkflow", None) if sidecar is not None else None
        if sub_wf is not None:
            search_workflows.append(sub_wf)

    matched_agent: BaseAgent | None = None
    matched_owner = parent
    for owner in search_workflows:
        for wg in tuple(owner.workgroups.values()):
            if owner is parent and checker_sidecar is not None and wg.workgroup_name == "checkers":
                continue
            for member in tuple(wg.agents.values()):
                if member.agent_runtime.closed or member.state in (
                    AgentState.RETIRED,
                    AgentState.FAILED,
                ):
                    continue
                if (
                    owner is parent
                    and checker_sidecar is not None
                    and member.role_name == "Checker"
                ):
                    continue
                if member.get_full_name() == target or member.agent_name == target:
                    matched_agent = member
                    matched_owner = owner
                    break
            if matched_agent is not None:
                break
        if matched_agent is not None:
            break

    if matched_agent is not None:
        if matched_owner is kb_wf and callable(
            enqueue_fn := getattr(kb_sidecar, "enqueue_watchdog_note", None)
        ):
            return bool(await enqueue_fn(plain_text, urgent=urgent, sender=sender))
        if (
            urgent
            and matched_agent.state == AgentState.RUNNING
            and await matched_agent.preempt_and_steer(
                plain_text,
                sender=sender,
                queue_if_idle=False,
            )
        ):
            return True
        delivered = await matched_owner.deliver_agent_notice(
            matched_agent,
            plain_text,
            sender=sender,
            steer=False,
            coalesce_key=coalesce_key,
            recipient=matched_agent.get_full_name(),
        )
        if delivered:
            matched_owner.notify_team_message_received(
                direct=True,
                urgent=urgent,
                target=matched_agent.get_full_name(),
            )
            if callable(notify_int := getattr(matched_owner, "notify_operator_interrupt", None)):
                notify_int()
        return delivered

    # Idle, unstarted, or reclaimed Checker sidecar: wake live or buffer until startup.
    if wg_prefix == "checkers" or short.startswith("checker"):
        checker_sidecar = getattr(parent, "checker_sidecar", None)
        enqueue_fn = getattr(checker_sidecar, "enqueue_watchdog_note", None)
        if callable(enqueue_fn):
            return bool(await enqueue_fn(plain_text, urgent=urgent, sender=sender))
        checker_wf = getattr(checker_sidecar, "subworkflow", None) if checker_sidecar else None
        if checker_wf is not None and callable(
            wake_fn := getattr(checker_wf, "wake_lead_member", None)
        ):
            await wake_fn("watchdog_guidance", plain_text, steer=urgent, sender=sender)
            return True

    # Fallback to parent's saved/uninstantiated seat steering hook.
    steer_hook = getattr(parent, "execute_watchdog_steers", None)
    if callable(steer_hook):
        delivered = await steer_hook({target: plain_text}, sender=sender, preempt=urgent)
        if delivered:
            return True
    return False


def _target_belongs_to_inner_session(inner_dir: Path, target: str) -> bool:
    """Return `True` when `target` matches a live/known seat or inner worker role in `inner_dir`."""
    cleaned = target.strip()
    if not cleaned:
        return False
    low = cleaned.lower()
    if low.startswith(("supervisors/", "watchdogs/")):
        return False
    for row in read_agent_state_rows(inner_dir, include_subworkflows=True):
        wg = str(row.get("workgroup") or "").strip()
        ag = str(row.get("agent") or "").strip()
        full = str(row.get("member") or (f"{wg}/{ag}" if wg and ag else ag)).strip()
        if cleaned in (full, ag):
            return True
    wg_prefix = low.partition("/")[0]
    short = low.rsplit("/", 1)[-1]
    return wg_prefix in ("explorers", "experimenters", "checkers", "knowledge") or short.startswith(
        ("explorer", "experimenter", "checker", "knowledge")
    )


def _enqueue_cross_process_watchdog_action(inner_dir: Path, payload: dict[str, object]) -> None:
    """Atomically enqueue one structured Watchdog action into `<inner>/runtime/mailbox.sqlite3`."""
    row = {"timestamp_utc": datetime.now(UTC).isoformat(), **payload}
    kind = str(payload.get("action") or "message").strip().lower() or "message"
    sender = str(payload.get("sender") or "watchdogs/watchdog-1").strip()
    mb = SessionMailbox(inner_dir)
    try:
        mb.enqueue_command(
            CONTROL_CHANNEL_WATCHDOG_INNER,
            kind,
            source=sender,
            payload=row,
        )
    finally:
        mb.close()


async def consume_cross_process_watchdog_inbox(parent: TaskPoolWorkflow) -> int:
    """Atomically claim and execute outer `Watchdog` actions from `mailbox.sqlite3` (plus legacy JSONL)."""
    total_delivered = 0
    # 1. Drain unified SQLite WAL `control_commands` channel in strict FIFO order.
    claim_token, commands = parent.mailbox.claim_commands(
        CONTROL_CHANNEL_WATCHDOG_INNER,
        limit=64,
    )
    if commands:
        processed_ids: list[int] = []
        try:
            for idx, cmd in enumerate(commands, start=1):
                if await _execute_cross_process_watchdog_action(parent, cmd.payload, idx=idx):
                    total_delivered += 1
                processed_ids.append(cmd.command_id)
        except BaseException:
            if processed_ids:
                parent.mailbox.ack_commands(command_ids=processed_ids)
            unprocessed_ids = [c.command_id for c in commands if c.command_id not in processed_ids]
            if unprocessed_ids:
                parent.mailbox.nack_commands(command_ids=unprocessed_ids)
            raise
        parent.mailbox.ack_commands(claim_token=claim_token)

    # 2. Backward-compatibility fallback for any legacy `watchdog_inbox.jsonl` written pre-upgrade.
    inbox_path = (
        parent.session_directory
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / _WATCHDOG_INBOX_FILENAME
    )
    processing_prefix = f"{_WATCHDOG_INBOX_FILENAME}.processing."
    candidate_files: list[Path] = []

    if inbox_path.parent.is_dir():
        now_s = time.time()
        with suppress(OSError):
            for entry in sorted(inbox_path.parent.iterdir()):
                if not entry.name.startswith(processing_prefix) or not entry.is_file():
                    continue
                tail = entry.name[len(processing_prefix) :]
                pid_str, _, _ = tail.partition(".")
                owner_alive = False
                if pid_str.isdigit():
                    old_pid = int(pid_str)
                    if old_pid == os.getpid():
                        owner_alive = True
                    else:
                        with suppress(OSError, ValueError):
                            owner_alive = bool(psutil.pid_exists(old_pid))
                try:
                    age_s = now_s - entry.stat().st_mtime
                except OSError:
                    continue
                if not owner_alive or age_s > 60.0:
                    recovered = inbox_path.with_name(
                        f"{processing_prefix}{os.getpid()}.{time.time_ns()}"
                    )
                    try:
                        replace_path(entry, recovered)
                        candidate_files.append(recovered)
                    except OSError:
                        continue

    if inbox_path.is_file():
        processing_path = inbox_path.with_name(f"{processing_prefix}{os.getpid()}.{time.time_ns()}")
        try:
            replace_path(inbox_path, processing_path)
            candidate_files.append(processing_path)
        except FileNotFoundError:
            pass
        except OSError as exc:
            logger.warning("Failed to claim cross-process watchdog inbox {}: {}", inbox_path, exc)

    for processing_path in candidate_files:
        total_delivered += await _drain_claimed_watchdog_inbox_file(
            parent,
            inbox_path=inbox_path,
            processing_path=processing_path,
        )
    return total_delivered


async def _drain_claimed_watchdog_inbox_file(
    parent: TaskPoolWorkflow,
    *,
    inbox_path: Path,
    processing_path: Path,
) -> int:
    try:
        raw_text = await asyncio.to_thread(
            processing_path.read_text,
            encoding="utf-8",
            errors="replace",
        )
    except OSError as exc:
        logger.warning("Failed to read claimed watchdog inbox {}: {}", processing_path, exc)
        return 0

    lines = raw_text.splitlines()
    processed_count = 0
    delivered_count = 0
    try:
        for idx, line in enumerate(lines, start=1):
            stripped = line.strip()
            if not stripped:
                processed_count = idx
                continue
            try:
                payload = json.loads(stripped)
            except json.JSONDecodeError:
                processed_count = idx
                continue
            if not isinstance(payload, dict):
                processed_count = idx
                continue
            if await _execute_cross_process_watchdog_action(parent, payload, idx=idx):
                delivered_count += 1
            processed_count = idx
    except BaseException:
        remaining_lines = [ln for ln in lines[processed_count:] if ln.strip()]
        if remaining_lines:
            encoded = ("\n".join(remaining_lines) + "\n").encode("utf-8")
            requeued = False
            with suppress(OSError):
                inbox_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                fd = os.open(inbox_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
                try:
                    os.write(fd, encoded)
                    requeued = True
                finally:
                    os.close(fd)
            if requeued:
                with suppress(OSError):
                    processing_path.unlink(missing_ok=True)
            else:
                with suppress(OSError):
                    write_private_text(processing_path, "\n".join(remaining_lines) + "\n")
        else:
            with suppress(OSError):
                processing_path.unlink(missing_ok=True)
        raise
    with suppress(OSError):
        processing_path.unlink(missing_ok=True)
    return delivered_count


async def _execute_cross_process_watchdog_action(
    parent: TaskPoolWorkflow,
    payload: dict[str, object],
    *,
    idx: int,
) -> bool:
    """Execute one parsed cross-process Watchdog inbox row and return whether it took effect."""
    action = str(payload.get("action") or "message").strip().lower()
    sender = str(payload.get("sender") or "watchdogs/watchdog-1").strip()

    if action == "invalidate_nodes":
        raw_ids = payload.get("node_ids")
        node_ids = (
            [str(nid).strip().lstrip("#") for nid in raw_ids if str(nid).strip().lstrip("#")]
            if isinstance(raw_ids, list)
            else []
        )
        raw_labels = payload.get("node_labels")
        node_labels: dict[str, list[str]] = {}
        if isinstance(raw_labels, dict):
            for raw_k, raw_v in raw_labels.items():
                cid = str(raw_k).strip().lstrip("#")
                if not cid or not isinstance(raw_v, list):
                    continue
                lbls = [str(lbl).strip() for lbl in raw_v if str(lbl).strip()]
                if lbls:
                    node_labels[cid] = lbls
        reason = sanitize_private_eval_text(
            str(payload.get("reason") or "Watchdog node invalidation").strip(),
            private_eval_dir=private_eval_directory_for_session(parent.session_directory),
        )
        repair_hook = getattr(parent, "execute_watchdog_pool_repair", None)
        if (not node_ids and not node_labels) or not callable(repair_hook):
            return False
        try:
            hook_params = inspect.signature(repair_hook).parameters
            if "invalidate_node_labels" in hook_params:
                await repair_hook(
                    invalidate_node_ids=node_ids,
                    demote_mature_node_ids=node_ids,
                    role_quotas={},
                    reason=reason,
                    invalidate_node_labels=node_labels,
                )
            else:
                if node_ids:
                    await repair_hook(
                        invalidate_node_ids=node_ids,
                        demote_mature_node_ids=node_ids,
                        role_quotas={},
                        reason=reason,
                    )
                pool = getattr(parent, "exploration_pool", None)
                if node_labels and pool is not None:
                    for cid, lbls in node_labels.items():
                        with suppress(FileNotFoundError):
                            pool.invalidate_measurements(
                                cid,
                                f"Watchdog invalidated label(s) {', '.join(lbls)}: {reason}",
                                conditions=lbls,
                                retire=False,
                                invalidated_by=sender,
                            )
            return True
        except (ValidationError, ValueError, OSError, sqlite3.Error, RuntimeError) as exc:
            logger.opt(exception=True).warning(
                "Cross-process Watchdog invalidation {} / {} failed: {}",
                node_ids,
                node_labels,
                exc,
            )
            return False

    if action == "restore_node":
        pool = getattr(parent, "exploration_pool", None)
        raw_nid = str(payload.get("node_id") or "").strip().lstrip("#")
        raw_backup = payload.get("backup")
        if not raw_nid and isinstance(raw_backup, dict):
            raw_nid = str(raw_backup.get("node_id") or "").strip().lstrip("#")
        reason = str(
            payload.get("reason") or "Restored prior node state after invalidation reversal."
        ).strip()
        if not raw_nid or pool is None:
            return False
        try:
            if await asyncio.to_thread(pool.restore_node, raw_nid, reason=reason):
                parent.request_report_refresh()
                if callable(save_fn := getattr(parent, "save_checkpoint", None)):
                    save_fn()
                return True
        except (ValidationError, ValueError, OSError, sqlite3.Error, RuntimeError) as exc:
            logger.opt(exception=True).warning("Cross-process Watchdog restore failed: {}", exc)
        return False

    if action == "role_quotas":
        raw_quotas = payload.get("role_quotas")
        repair_hook = getattr(parent, "execute_watchdog_pool_repair", None)
        if not isinstance(raw_quotas, dict) or not raw_quotas or not callable(repair_hook):
            return False
        reason = str(payload.get("reason") or "Watchdog role quota adjustment").strip()
        try:
            await repair_hook(
                invalidate_node_ids=(),
                demote_mature_node_ids=(),
                role_quotas=raw_quotas,
                reason=reason,
            )
            return True
        except (ValidationError, ValueError, OSError, sqlite3.Error, RuntimeError) as exc:
            logger.opt(exception=True).warning(
                "Cross-process Watchdog role_quotas {} failed: {}", raw_quotas, exc
            )
            return False

    target = str(payload.get("target") or "").strip()
    msg = str(payload.get("message") or "").strip()
    if not target or not msg:
        return False
    urgent = bool(payload.get("urgent", False))
    coalesce_key = (
        str(payload.get("coalesce_key") or "").strip()
        or f"watchdog:cross_process:{time.time_ns()}:{idx}"
    )
    ok = await _deliver_watchdog_message_on_workflow(
        parent,
        target=target,
        message=msg,
        urgent=urgent,
        sender=sender,
        coalesce_key=coalesce_key,
    )
    if not ok:
        logger.warning(
            "Cross-process Watchdog message for `{}` on {} could not match an active seat.",
            target,
            parent.session_directory,
        )
    return ok


async def _deliver_watchdog_message(
    workflow: SidecarWatchdogWorkflow,
    *,
    target: str,
    message: str,
    urgent: bool,
    sender: str,
    coalesce_key: str,
    layer: str | None = None,
    inner_dir: Path | None = None,
) -> bool:
    """Deliver a shell-free direct message to any live, dormant, unstarted, or inner-layer seat."""
    parent = workflow.attached_parent
    if parent is None:
        return False

    resolved_inner = inner_dir or workflow.resolve_managed_inner_session_dir()
    if layer == "inner" and resolved_inner is not None and resolved_inner.is_dir():
        await asyncio.to_thread(
            _enqueue_cross_process_watchdog_action,
            resolved_inner,
            {
                "action": "message",
                "sender": sender,
                "target": target,
                "message": message,
                "urgent": urgent,
                "coalesce_key": coalesce_key,
            },
        )
        return True

    if await _deliver_watchdog_message_on_workflow(
        parent,
        target=target,
        message=message,
        urgent=urgent,
        sender=sender,
        coalesce_key=coalesce_key,
    ):
        return True

    # Cross-process delivery to a managed inner session under two-layer `rsi-default`.
    if (
        layer != "outer"
        and resolved_inner is not None
        and resolved_inner.is_dir()
        and _target_belongs_to_inner_session(resolved_inner, target)
    ):
        await asyncio.to_thread(
            _enqueue_cross_process_watchdog_action,
            resolved_inner,
            {
                "action": "message",
                "sender": sender,
                "target": target,
                "message": message,
                "urgent": urgent,
                "coalesce_key": coalesce_key,
            },
        )
        return True
    return False


def _collect_active_invalidation_labels(
    parent: object | None,
    inner_target_dir: Path | None,
) -> list[str]:
    """List active reversible invalidation labels from outer and optional inner SQLite pools."""
    labels: list[str] = []
    outer_pool = getattr(parent, "exploration_pool", None) if parent is not None else None
    if outer_pool is not None:
        for entry in outer_pool.list_active_invalidation_backups():
            nid = str(entry["exploration_id"])
            labels.append(f"outer:#{nid}" if inner_target_dir is not None else nid)
    if inner_target_dir is not None and inner_target_dir.is_dir():
        for entry in ExplorationPool(
            inner_target_dir, read_only=True
        ).list_active_invalidation_backups():
            labels.append(f"inner:#{entry['exploration_id']}")
    return labels
