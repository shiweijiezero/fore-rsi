# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Continuous KV-cached `Watchdog` patrol loop, overdue-node supervision, and unified `WatchdogTargetAdapter`."""

from __future__ import annotations

import asyncio
import sqlite3
import time
from collections.abc import Mapping, Sequence
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Literal, Protocol

from loguru import logger
from pydantic import ValidationError

from forersi.config import WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    write_private_text,
)
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes.base_agent import AgentState, BaseAgent
from forersi.workflow_runtimes.coordinator_agent import operator_intent_file_path
from forersi.workflow_runtimes.evaluation.report import (
    private_eval_directory_for_session,
    resolve_existing_private_eval_directory,
    sanitize_private_eval_text,
)
from forersi.workflow_runtimes.exploration_pool import (
    SETTLED_EXPLORATION_STATUSES,
    ExplorationPool,
    compute_search_shape_snapshot,
    find_affected_descendants,
    format_search_shape_snapshot,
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
from forersi.workflow_runtimes.mailbox import CONTROL_CHANNEL_WATCHDOG_INNER, SessionMailbox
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
    strip_self_speaker_prefix,
)
from forersi.workflow_runtimes.types import WatchdogPoolRepairResult, WorkflowState
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

from .checkpoint import (
    DEFAULT_PATROL_INTERVAL_SECONDS,
    MAX_PATROL_INTERVAL_SECONDS,
    MIN_PATROL_INTERVAL_SECONDS,
    OVERDUE_EXPLORING_NODE_STEP_SECONDS,
    WatchdogActionKind,
    format_watchdog_self_telemetry,
)
from .tools import WatchdogAgent, WatchdogDecision, resolve_target_task_declaration_path

if TYPE_CHECKING:
    from forersi.workflow_runtimes.task_pool_workflow import TaskPoolWorkflow

    from .workflow import SidecarWatchdogWorkflow

__all__ = [
    "WatchdogTargetAdapter",
    "consume_cross_process_watchdog_inbox",
    "run_watchdog_loop",
]

_OPENING_POLL_SECONDS = 3.0
_INNER_WAKE_POLL_SECONDS = 5.0


# ------------------------------------------------------------------
# Unified Outer / Inner `WatchdogTargetAdapter`
# ------------------------------------------------------------------


class WatchdogTargetAdapter(Protocol):
    """Single uniform action interface for both in-process outer and cross-process inner targets."""

    layer_label: str

    async def deliver_message(
        self,
        *,
        target: str,
        message: str,
        urgent: bool,
        sender: str,
        coalesce_key: str,
    ) -> bool: ...

    async def retire_active_node(
        self,
        node_id: str,
        *,
        reason: str,
        sender: str,
    ) -> bool: ...

    async def invalidate_nodes(
        self,
        whole_ids: Sequence[str],
        label_map: Mapping[str, Sequence[str]],
        *,
        reason: str,
        sender: str,
    ) -> tuple[WatchdogPoolRepairResult, bool]: ...

    async def restore_node(
        self,
        node_id: str,
        *,
        reason: str,
        sender: str,
    ) -> tuple[bool, bool]: ...

    async def update_role_quotas(
        self,
        role_quotas: Mapping[str, int | Literal["unlimited"]],
        *,
        reason: str,
        sender: str,
    ) -> tuple[WatchdogPoolRepairResult, bool]: ...


class _InProcessTargetAdapter:
    """Execute Watchdog interventions directly against an attached in-process `TaskPoolWorkflow`."""

    layer_label = "outer"

    def __init__(self, parent: TaskPoolWorkflow) -> None:
        self.parent = parent

    async def deliver_message(
        self,
        *,
        target: str,
        message: str,
        urgent: bool,
        sender: str,
        coalesce_key: str,
    ) -> bool:
        return await _deliver_watchdog_message_on_workflow(
            self.parent,
            target=target,
            message=message,
            urgent=urgent,
            sender=sender,
            coalesce_key=coalesce_key,
        )

    async def retire_active_node(
        self,
        node_id: str,
        *,
        reason: str,
        sender: str,
    ) -> bool:
        return await _retire_active_node_on_workflow(
            self.parent,
            node_id,
            reason=reason,
            sender=sender,
        )

    async def invalidate_nodes(
        self,
        whole_ids: Sequence[str],
        label_map: Mapping[str, Sequence[str]],
        *,
        reason: str,
        sender: str,
    ) -> tuple[WatchdogPoolRepairResult, bool]:
        repair_hook = getattr(self.parent, "execute_watchdog_pool_repair", None)
        if callable(repair_hook):
            result: WatchdogPoolRepairResult = await repair_hook(
                invalidate_node_ids=whole_ids,
                demote_mature_node_ids=(),
                role_quotas={},
                reason=reason,
                invalidate_node_labels=label_map,
            )
            return result, False
        pool = getattr(self.parent, "exploration_pool", None)
        if pool is None:
            return WatchdogPoolRepairResult(), False
        effective_whole, effective_partial = _invalidate_pool_directly(
            pool, whole_ids, label_map, reason=reason, sender=sender
        )
        return (
            WatchdogPoolRepairResult(
                invalidated_node_ids=tuple(effective_whole),
                partially_invalidated_node_labels={
                    k: tuple(v) for k, v in effective_partial.items()
                },
            ),
            False,
        )

    async def restore_node(
        self,
        node_id: str,
        *,
        reason: str,
        sender: str,
    ) -> tuple[bool, bool]:
        _ = sender
        pool = getattr(self.parent, "exploration_pool", None)
        if pool is None:
            return False, False
        restored = await asyncio.to_thread(pool.restore_node, node_id, reason=reason)
        if restored:
            self.parent.request_report_refresh()
            self.parent.notify_knowledge_curation_progress()
            if callable(save_async := getattr(self.parent, "save_checkpoint_async", None)):
                await save_async()
            elif callable(save_sync := getattr(self.parent, "save_checkpoint", None)):
                save_sync()
        return bool(restored), False

    async def update_role_quotas(
        self,
        role_quotas: Mapping[str, int | Literal["unlimited"]],
        *,
        reason: str,
        sender: str,
    ) -> tuple[WatchdogPoolRepairResult, bool]:
        _ = sender
        repair_hook = getattr(self.parent, "execute_watchdog_pool_repair", None)
        if not callable(repair_hook):
            return WatchdogPoolRepairResult(), False
        result: WatchdogPoolRepairResult = await repair_hook(
            invalidate_node_ids=(),
            demote_mature_node_ids=(),
            role_quotas=role_quotas,
            reason=reason,
        )
        return result, False


class _CrossProcessTargetAdapter:
    """Execute Watchdog interventions against a managed inner session via `mailbox.sqlite3` or offline SQLite."""

    layer_label = "inner"

    def __init__(self, session_dir: Path) -> None:
        self.session_dir = session_dir

    def _is_running(self) -> bool:
        return _is_session_process_running(WorkflowRunner.read_workflow_session(self.session_dir))

    async def deliver_message(
        self,
        *,
        target: str,
        message: str,
        urgent: bool,
        sender: str,
        coalesce_key: str,
    ) -> bool:
        await asyncio.to_thread(
            _enqueue_cross_process_watchdog_action,
            self.session_dir,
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

    async def retire_active_node(
        self,
        node_id: str,
        *,
        reason: str,
        sender: str,
    ) -> bool:
        if self._is_running():
            await asyncio.to_thread(
                _enqueue_cross_process_watchdog_action,
                self.session_dir,
                {
                    "action": "retire_active_node",
                    "sender": sender,
                    "node_id": node_id,
                    "reason": reason,
                },
            )
            return True

        def _retire_offline() -> bool:
            pool = ExplorationPool(self.session_dir)
            with suppress(FileNotFoundError):
                item = pool.get(node_id)
                if item.status in ("exploring", "queued_for_experiment", "experimenting"):
                    pool.update(
                        node_id,
                        status="retired",
                        branch_stop_reason=f"Active node retirement ({sender}): {reason}",
                        checker_conclusion=f"Retired by {sender}: {reason}",
                        checker_name=sender,
                    )
                    return True
            return False

        return await asyncio.to_thread(_retire_offline)

    async def invalidate_nodes(
        self,
        whole_ids: Sequence[str],
        label_map: Mapping[str, Sequence[str]],
        *,
        reason: str,
        sender: str,
    ) -> tuple[WatchdogPoolRepairResult, bool]:
        if self._is_running():
            await asyncio.to_thread(
                _enqueue_cross_process_watchdog_action,
                self.session_dir,
                {
                    "action": "invalidate_nodes",
                    "sender": sender,
                    "node_ids": list(whole_ids),
                    "node_labels": {k: list(v) for k, v in label_map.items()},
                    "reason": reason,
                },
            )
            return (
                WatchdogPoolRepairResult(
                    invalidated_node_ids=tuple(whole_ids),
                    partially_invalidated_node_labels={k: tuple(v) for k, v in label_map.items()},
                ),
                True,
            )

        def _apply_offline() -> WatchdogPoolRepairResult:
            pool = ExplorationPool(self.session_dir)
            eff_whole, eff_partial = _invalidate_pool_directly(
                pool, whole_ids, label_map, reason=reason, sender=sender
            )
            return WatchdogPoolRepairResult(
                invalidated_node_ids=tuple(eff_whole),
                partially_invalidated_node_labels={k: tuple(v) for k, v in eff_partial.items()},
            )

        return await asyncio.to_thread(_apply_offline), False

    async def restore_node(
        self,
        node_id: str,
        *,
        reason: str,
        sender: str,
    ) -> tuple[bool, bool]:
        if self._is_running():
            await asyncio.to_thread(
                _enqueue_cross_process_watchdog_action,
                self.session_dir,
                {
                    "action": "restore_node",
                    "sender": sender,
                    "node_id": node_id,
                    "reason": reason,
                },
            )
            return True, True
        restored = await asyncio.to_thread(
            ExplorationPool(self.session_dir).restore_node,
            node_id,
            reason=reason,
        )
        return bool(restored), False

    async def update_role_quotas(
        self,
        role_quotas: Mapping[str, int | Literal["unlimited"]],
        *,
        reason: str,
        sender: str,
    ) -> tuple[WatchdogPoolRepairResult, bool]:
        await asyncio.to_thread(
            _enqueue_cross_process_watchdog_action,
            self.session_dir,
            {
                "action": "role_quotas",
                "sender": sender,
                "role_quotas": dict(role_quotas),
                "reason": reason,
            },
        )
        return WatchdogPoolRepairResult(updated_role_quotas=dict(role_quotas)), True


def _invalidate_pool_directly(
    pool: ExplorationPool,
    whole_ids: Sequence[str],
    label_map: Mapping[str, Sequence[str]],
    *,
    reason: str,
    sender: str,
) -> tuple[list[str], dict[str, list[str]]]:
    eff_whole: list[str] = []
    eff_partial: dict[str, list[str]] = {}
    for nid in whole_ids:
        try:
            pool.invalidate_measurements(nid, reason, retire=True, invalidated_by=sender)
            eff_whole.append(nid)
        except (OSError, sqlite3.Error, ValueError) as inv_err:
            logger.warning("Watchdog invalidation of #{} failed: {}", nid, inv_err)
    for nid, lbls in label_map.items():
        try:
            affected = pool.invalidate_measurements(
                nid, reason, conditions=list(lbls), retire=False, invalidated_by=sender
            )
            if affected:
                eff_partial[nid] = affected
        except (OSError, sqlite3.Error, ValueError) as inv_err:
            logger.warning("Watchdog label invalidation of #{} ({}) failed: {}", nid, lbls, inv_err)
    return eff_whole, eff_partial


# ------------------------------------------------------------------
# Patrol wakeup, overdue active-node detection, and main loop
# ------------------------------------------------------------------


def _is_session_process_running(rec: object) -> bool:
    return (
        isinstance(rec, dict)
        and str(rec.get("state") or "").strip().lower() == WorkflowState.RUNNING.value
        and WorkflowRunner.has_valid_process_identity(
            rec.get("pid"),
            rec.get("process_created_at"),
        )
    )


def _requeue_non_scheduled_wake_reasons(
    workflow: SidecarWatchdogWorkflow,
    wake_reasons: Sequence[str],
) -> None:
    """Re-enqueue non-scheduled wake reasons into `mailbox.sqlite3` across transient retries."""
    from forersi.workflow_runtimes.mailbox import CONTROL_CHANNEL_WATCHDOG

    for reason in wake_reasons:
        cleaned = reason.strip()
        if cleaned and cleaned != "scheduled_patrol":
            workflow.mailbox.enqueue_command(
                CONTROL_CHANNEL_WATCHDOG,
                "wake",
                source="sidecar-watchdog",
                payload={"reason": cleaned, "urgent": False},
                coalesce_key=f"wd_wake:{cleaned[:120]}",
            )


def _consume_watchdog_mailbox_wakes(
    session_dir: Path,
    *,
    prefix: str = "",
) -> list[str]:
    """Atomically drain Watchdog wake commands from `<session>/runtime/mailbox.sqlite3`."""
    from forersi.workflow_runtimes.mailbox import (
        CONTROL_CHANNEL_WATCHDOG,
        SessionMailbox,
        mailbox_db_path,
    )

    if not mailbox_db_path(session_dir).is_file():
        return []
    reasons: list[str] = []
    mb = SessionMailbox(session_dir)
    try:
        with mb.lease_control_commands(CONTROL_CHANNEL_WATCHDOG, kinds=("wake",)) as cmds:
            for cmd in cmds:
                raw_reason = str(cmd.payload.get("reason") or "").strip()
                if not raw_reason:
                    continue
                formatted = (
                    f"{prefix}{raw_reason}"
                    if (prefix and not raw_reason.startswith(prefix))
                    else raw_reason
                )
                if formatted not in reasons:
                    reasons.append(formatted)
    finally:
        mb.close()
    return reasons


def _classify_watchdog_action(decision: WatchdogDecision) -> WatchdogActionKind:
    if (decision.pause_session_reason or "").strip():
        return "pause_session"
    if decision.invalidate_nodes or decision.restore_node_ids:
        return "repair_pool"
    if decision.retire_active_nodes:
        return "retire_node"
    if any(msg.urgent for msg in decision.messages):
        return "urgent_message"
    if decision.messages:
        return "message"
    if decision.role_quotas or (decision.upstream_issue or "").strip():
        return "policy_update"
    return "observe"


def _extract_decision_targets(decision: WatchdogDecision) -> tuple[list[str], list[str]]:
    nodes: list[str] = []
    for nid_raw in (
        *(r.node_id for r in decision.retire_active_nodes),
        *(inv.node_id for inv in decision.invalidate_nodes),
        *(raw.rsplit(":", 1)[-1] for raw in decision.restore_node_ids),
    ):
        nid = nid_raw.strip().lstrip("#")
        if nid and nid not in nodes:
            nodes.append(nid)
    seats: list[str] = []
    for target in (m.target for m in decision.messages):
        short = target.rsplit("/", 1)[-1].strip()
        if short and short not in seats:
            seats.append(short)
    return nodes[:3], seats[:2]


def _is_baseline_settled_lightweight(target_dir: Path) -> bool:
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


def _detect_overdue_exploring_nodes(
    session_dir: Path,
    *,
    milestones: dict[str, int],
    accumulated_seconds: dict[str, float],
    delta_seconds: float,
    prefix: str = "",
) -> list[str]:
    """Track pure `exploring` time and emit 30m / 60m / +30m overdue alerts per active node."""
    items = read_pool_items_safe(session_dir)
    alerts: list[str] = []
    live_keys: set[str] = set()
    for item in items:
        eid = (item.exploration_id or "").strip()
        if not eid:
            continue
        key = f"{prefix}{eid}"
        if item.status in SETTLED_EXPLORATION_STATUSES:
            milestones.pop(key, None)
            accumulated_seconds.pop(key, None)
            continue
        live_keys.add(key)
        if item.status != "exploring":
            continue
        base_active = float(item.active_work_seconds or 0.0)
        prev_acc = max(base_active, accumulated_seconds.get(key, 0.0))
        cur_active = round(prev_acc + max(0.0, delta_seconds), 3)
        accumulated_seconds[key] = cur_active
        milestone = int(cur_active // OVERDUE_EXPLORING_NODE_STEP_SECONDS)
        if milestone >= 1 and milestone > milestones.get(key, 0):
            milestones[key] = milestone
            minutes = milestone * (OVERDUE_EXPLORING_NODE_STEP_SECONDS // 60)
            alerts.append(f"{prefix}overdue_exploring_node:#{eid} ({minutes}m)")

    def _owned_by_prefix(k: str) -> bool:
        return k.startswith(prefix) if prefix else ":" not in k

    stale_keys = [
        k
        for k in tuple(set(accumulated_seconds) | set(milestones))
        if _owned_by_prefix(k) and k not in live_keys
    ]
    for k in stale_keys:
        accumulated_seconds.pop(k, None)
        milestones.pop(k, None)
    return alerts


def _default_patrol_interval_seconds(
    workflow: SidecarWatchdogWorkflow,
    target_dir: Path,
) -> int:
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
    *,
    exploring_accumulators: dict[str, float],
) -> list[str]:
    """Sleep at 0 LLM tokens until `#0` opening check, 30m overdue exploring node, scheduled patrol, or signal."""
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

    last_elapsed: float | None = float(parent.task.elapsed_seconds) if parent is not None else None
    last_wall = time.monotonic()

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
                    _default_patrol_interval_seconds, workflow, target_dir
                )
                if ckpt.next_check_after_seconds is not None and (
                    new_default_patrol < default_patrol
                    or ckpt.next_check_after_seconds > new_default_patrol
                ):
                    ckpt.next_check_after_seconds = min(
                        ckpt.next_check_after_seconds, new_default_patrol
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
            fault_remaining = min(fault_until - now_fault, 120.0)
            if fault_remaining > 0.0:
                ckpt.fault_backoff_until_epoch = now_fault + fault_remaining
                await _sleep_until_signal(
                    workflow,
                    timeout=min(fault_remaining, 15.0),
                    include_wake_signals=False,
                )
                continue
            ckpt.fault_backoff_until_epoch = None

        workflow.operator_interrupt.clear()
        reasons: list[str] = []
        if parent is not None:
            parent.watchdog_wake.clear()
        for mb_reason in await asyncio.to_thread(
            _consume_watchdog_mailbox_wakes,
            workflow.session_directory,
        ):
            if mb_reason not in reasons:
                reasons.append(mb_reason)
        if (
            await asyncio.to_thread(workflow.mailbox.has_pending, "watchdogs/watchdog-1")
            and "team_message_received" not in reasons
        ):
            reasons.append("team_message_received")

        inner_dir = workflow.resolve_managed_inner_session_dir(target_dir)
        if parent is not None:
            if target_dir.resolve() != workflow.session_directory.resolve():
                for queue_reason in await asyncio.to_thread(
                    _consume_watchdog_mailbox_wakes,
                    target_dir,
                ):
                    if queue_reason not in reasons:
                        reasons.append(queue_reason)
            if inner_dir is not None and inner_dir.is_dir():
                for inner_reason in await asyncio.to_thread(
                    _consume_watchdog_mailbox_wakes,
                    inner_dir,
                    prefix="inner:",
                ):
                    if inner_reason not in reasons:
                        reasons.append(inner_reason)

        # Event-driven 30m+ overdue active `exploring` node supervision (replacing Checker.spot_check).
        now_mono = time.monotonic()
        if parent is not None:
            cur_elapsed = float(parent.task.elapsed_seconds)
            delta_s = max(0.0, cur_elapsed - last_elapsed) if last_elapsed is not None else 0.0
            last_elapsed = cur_elapsed
        else:
            delta_s = max(0.0, now_mono - last_wall)
        last_wall = now_mono

        if parent is not None and getattr(parent, "owns_exploration_pool", True):
            overdue_outer = await asyncio.to_thread(
                _detect_overdue_exploring_nodes,
                target_dir,
                milestones=ckpt.overdue_node_milestones,
                accumulated_seconds=exploring_accumulators,
                delta_seconds=delta_s,
            )
            for alert in overdue_outer:
                if alert not in reasons:
                    reasons.append(alert)
        if inner_dir is not None and inner_dir.is_dir():
            overdue_inner = await asyncio.to_thread(
                _detect_overdue_exploring_nodes,
                inner_dir,
                milestones=ckpt.overdue_node_milestones,
                accumulated_seconds=exploring_accumulators,
                delta_seconds=delta_s,
                prefix="inner:",
            )
            for alert in overdue_inner:
                if alert not in reasons:
                    reasons.append(alert)

        if reasons:
            return list(dict.fromkeys(reasons))

        # Opening check on `#0` first result without starving scheduled patrol.
        is_rsi_outer = (
            getattr(parent, "workflow_name", "") == "rsi-default" or inner_dir is not None
        )
        baseline_check_dir = inner_dir if is_rsi_outer else target_dir
        if (
            expects_baseline
            and not ckpt.opening_reality_check_done
            and baseline_check_dir is not None
            and await asyncio.to_thread(_is_baseline_settled_lightweight, baseline_check_dir)
        ):
            return ["opening_reality_check_#0"]

        # Adaptive periodic patrol (reset automatically on every wake).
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
        poll_cap = (
            _OPENING_POLL_SECONDS
            if (expects_baseline and not ckpt.opening_reality_check_done)
            else (_INNER_WAKE_POLL_SECONDS if inner_dir is not None else 15.0)
        )
        await _sleep_until_signal(workflow, timeout=min(remaining, poll_cap))
    return []


async def _sleep_until_signal(
    workflow: SidecarWatchdogWorkflow,
    *,
    timeout: float,
    include_wake_signals: bool = True,
) -> None:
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
    """Drive the continuous KV-cached `Watchdog` patrol and event-driven overdue-node loop."""
    standalone_one_shot = workflow.attached_parent is None
    rapid_retry_streak = 0
    exploring_accumulators: dict[str, float] = {}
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
            target_live = _is_session_process_running(rec)
            wake_reasons = (
                await _wait_for_watchdog_patrol(
                    workflow, target_dir, exploring_accumulators=exploring_accumulators
                )
                if target_live
                else ["standalone_forensic_audit"]
            )
        else:
            wake_reasons = await _wait_for_watchdog_patrol(
                workflow, target_dir, exploring_accumulators=exploring_accumulators
            )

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
        overdue_reasons = [r for r in wake_reasons if "overdue_exploring_node:" in r]
        try:
            watchdog = await workflow.ensure_lead_member(workspace_id)
            if await workflow.rotate_lead_if_needed(watchdog, allow_active_worktree_relay=True):
                watchdog = await workflow.ensure_lead_member(workspace_id)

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

            def _read_search_shape_brief(session_dir: Path) -> str:
                pool_items = read_pool_items_safe(session_dir)
                if not pool_items:
                    return ""
                return format_search_shape_snapshot(
                    compute_search_shape_snapshot(
                        ExplorationPool(session_dir, read_only=True),
                        items=pool_items,
                    )
                )

            search_shape_summary = await asyncio.to_thread(_read_search_shape_brief, target_dir)
            inner_snap: SessionSnapshot | None = None
            inner_brief = ""
            inner_search_shape_summary = ""
            if inner_target_dir is not None:
                inner_snap = await asyncio.to_thread(capture_session_snapshot, inner_target_dir)
                inner_brief = await asyncio.to_thread(
                    format_session_snapshot,
                    inner_snap,
                    include_spend=True,
                    transcript_text_view_dir=text_view_dir,
                )
                inner_search_shape_summary = await asyncio.to_thread(
                    _read_search_shape_brief, inner_target_dir
                )

            self_telemetry = await asyncio.to_thread(
                format_watchdog_self_telemetry,
                workflow.checkpoint,
                target_dir=target_dir,
                sidecar_dir=workflow.session_directory,
                inner_dir=inner_target_dir,
                review_number=rev_num,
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
                    "overdue_node_alerts": overdue_reasons,
                    "standalone_readonly_mode": standalone_one_shot,
                    "target_session_directory": target_dir,
                    "inner_session_directory": inner_target_dir,
                    "snapshot_brief": snapshot_brief,
                    "search_shape_summary": search_shape_summary,
                    "inner_snapshot_brief": inner_brief,
                    "inner_search_shape_summary": inner_search_shape_summary,
                    "resources_dir": snapshot.resources_dir
                    or (inner_snap.resources_dir if inner_snap is not None else None),
                    "infra_dir": snapshot.infra_dir
                    or (inner_snap.infra_dir if inner_snap is not None else None),
                    "profiling_dir": snapshot.profiling_dir
                    or (inner_snap.profiling_dir if inner_snap is not None else None),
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
                    _requeue_non_scheduled_wake_reasons(workflow, wake_reasons)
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
                _requeue_non_scheduled_wake_reasons(workflow, wake_reasons)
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
                    _requeue_non_scheduled_wake_reasons(workflow, wake_reasons)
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
                    _default_patrol_interval_seconds, workflow, target_dir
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
            ckpt.last_summary = decision.report.strip()[:240]
            ckpt.record_checkin(
                review_number=rev_num,
                wall_epoch=now_wall,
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
            _requeue_non_scheduled_wake_reasons(workflow, wake_reasons)
            cooldown_until = time.time() + 60.0
            workflow.checkpoint.next_check_at_epoch = cooldown_until
            workflow.checkpoint.fault_backoff_until_epoch = cooldown_until
            workflow.save_checkpoint()

        if standalone_one_shot:
            rec = WorkflowRunner.read_workflow_session(target_dir)
            if not _is_session_process_running(rec):
                return


async def _apply_watchdog_decision(
    workflow: SidecarWatchdogWorkflow,
    watchdog: WatchdogAgent,
    decision: WatchdogDecision,
    *,
    target_dir: Path,
    review_number: int,
    inner_target_dir: Path | None = None,
) -> Path | None:
    """Execute `WatchdogDecision` actions cleanly through unified `WatchdogTargetAdapter`s."""
    parent = workflow.attached_parent
    resolved_inner_dir = inner_target_dir or workflow.resolve_managed_inner_session_dir(target_dir)
    report_lines: list[str] = []

    adapters: dict[str, WatchdogTargetAdapter] = {}
    if parent is not None:
        adapters["outer"] = _InProcessTargetAdapter(parent)
    if resolved_inner_dir is not None and resolved_inner_dir.is_dir():
        adapters["inner"] = _CrossProcessTargetAdapter(resolved_inner_dir)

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

    # 1. Direct 1-to-1 human messages to any seat.
    for idx, msg_entry in enumerate(decision.messages, start=1):
        plain_text = strip_self_speaker_prefix(watchdog.get_full_name(), msg_entry.message)
        layer_key = msg_entry.layer or "outer"
        adapter = adapters.get(layer_key)
        delivered = False
        if adapter is not None:
            delivered = await adapter.deliver_message(
                target=msg_entry.target,
                message=plain_text,
                urgent=msg_entry.urgent,
                sender=watchdog.get_full_name(),
                coalesce_key=f"watchdog:{review_number}:{idx}",
            )
            if (
                not delivered
                and msg_entry.layer is None
                and "inner" in adapters
                and resolved_inner_dir is not None
                and _target_belongs_to_inner_session(resolved_inner_dir, msg_entry.target)
            ):
                delivered = await adapters["inner"].deliver_message(
                    target=msg_entry.target,
                    message=plain_text,
                    urgent=msg_entry.urgent,
                    sender=watchdog.get_full_name(),
                    coalesce_key=f"watchdog:{review_number}:{idx}",
                )
        mode_lbl = "urgent interrupt" if msg_entry.urgent else "queued note"
        report_lines.append(
            f"- Sent {mode_lbl} to `{msg_entry.target}` (delivered={delivered}): {plain_text}"
        )

    # 2. Direct stop-loss retirement of spinning/looping/cheating active non-`#0` nodes.
    for retire_entry in decision.retire_active_nodes:
        layer_key = retire_entry.layer or "outer"
        adapter = adapters.get(layer_key)
        if adapter is None:
            continue
        safe_reason = _redact_public_text(retire_entry.reason)
        retired_ok = await adapter.retire_active_node(
            retire_entry.node_id,
            reason=safe_reason,
            sender=watchdog.get_full_name(),
        )
        prefix = "inner:" if layer_key == "inner" else ""
        status_txt = "retired" if retired_ok else "no-op (already settled)"
        report_lines.append(
            f"- Active node `{prefix}#{retire_entry.node_id}` ({status_txt}): {safe_reason}"
        )

    # 3. Reversible whole-node or label-scoped invalidation grouped cleanly by layer.
    if decision.invalidate_nodes:
        grouped_inv: dict[str, tuple[list[str], dict[str, list[str]], list[str]]] = {}
        for entry in decision.invalidate_nodes:
            nid = entry.node_id.strip().lstrip("#")
            if not nid or (nid == BASELINE_ID and not entry.labels):
                continue
            layer_key = "inner" if (entry.layer == "inner" and "inner" in adapters) else "outer"
            whole_ids, label_map, reasons = grouped_inv.setdefault(layer_key, ([], {}, []))
            safe_ev = _redact_public_text(entry.evidence)
            lbl_tag = f" labels={entry.labels}" if entry.labels else ""
            if entry.labels:
                bucket = label_map.setdefault(nid, [])
                for lbl in entry.labels:
                    if lbl not in bucket:
                        bucket.append(lbl)
            elif nid not in whole_ids:
                whole_ids.append(nid)
            prefix = "inner:" if layer_key == "inner" else ""
            reasons.append(f"{prefix}#{nid}{lbl_tag}: {safe_ev}")

        for layer_key, (whole_ids, label_map, reasons) in grouped_inv.items():
            adapter = adapters.get(layer_key)
            if adapter is None or not (whole_ids or label_map):
                continue
            reason_text = "; ".join(reasons)
            repair_res, queued = await adapter.invalidate_nodes(
                whole_ids,
                label_map,
                reason=reason_text,
                sender=watchdog.get_full_name(),
            )
            effective_all = list(
                dict.fromkeys(
                    (
                        *repair_res.invalidated_node_ids,
                        *repair_res.partially_invalidated_node_labels,
                    )
                )
            )
            prefix = "inner:" if layer_key == "inner" else ""
            if queued:
                report_lines.append(
                    f"- Enqueued {layer_key} node invalidations (reversible SQLite backup saved on delivery): {reason_text}"
                )
            elif effective_all:
                parts = [f"{prefix}#{nid}" for nid in repair_res.invalidated_node_ids]
                parts.extend(
                    f"{prefix}#{nid} labels={list(lbls)}"
                    for nid, lbls in repair_res.partially_invalidated_node_labels.items()
                )
                report_lines.append(
                    f"- Invalidated nodes ({', '.join(parts)}; reversible SQLite backup saved): {reason_text}"
                )
            else:
                report_lines.append(
                    f"- No {layer_key} node invalidations took effect for: {reason_text}"
                )
            for rb_note in repair_res.rollback_notes:
                report_lines.append(f"- Rollback status: {rb_note}")
            pool_dir = resolved_inner_dir if layer_key == "inner" else target_dir
            if pool_dir is not None and effective_all:
                affected = find_affected_descendants(
                    read_pool_items_safe(pool_dir),
                    effective_all,
                )
                if affected:
                    desc_txt = ", ".join(
                        f"`{prefix}#{d.exploration_id}` ({d.status}: {d.name})"
                        for d in affected
                        if d.exploration_id
                    )
                    report_lines.append(
                        f"- Affected descendants flagged for recalibration/review: {desc_txt}"
                    )

    # 4. Reversible restoration from SQLite `invalidated_node_backups`.
    if decision.restore_node_ids:
        restore_reason = f"Reversed Watchdog invalidation at check-in #{review_number}."
        for backup_key in decision.restore_node_ids:
            layer_key, nid = (
                backup_key.split(":", 1) if ":" in backup_key else ("outer", backup_key)
            )
            nid = nid.strip().lstrip("#")
            adapter = adapters.get(layer_key)
            if not nid or adapter is None:
                continue
            restored_ok, queued = await adapter.restore_node(
                nid,
                reason=restore_reason,
                sender=watchdog.get_full_name(),
            )
            prefix = "inner " if layer_key == "inner" else ""
            if queued:
                report_lines.append(
                    f"- Enqueued {prefix}node `#{nid}` restoration from SQLite backup."
                )
            elif restored_ok:
                report_lines.append(f"- Restored {prefix}node `#{nid}` from SQLite backup.")
            else:
                report_lines.append(
                    f"- Failed to restore {prefix}node `#{nid}` from SQLite backup."
                )

    # 5. Adjust role quotas / halt low-ROI sidecars grouped cleanly by layer.
    if decision.role_quotas:
        grouped_quotas: dict[str, dict[str, int | Literal["unlimited"]]] = {}
        for entry in decision.role_quotas:
            layer_key = (
                "inner"
                if (
                    "inner" in adapters
                    and (
                        entry.layer == "inner"
                        or (
                            entry.layer is None
                            and entry.role
                            in ("Explorer", "ResourceManager", "Experimenter", "Knowledge")
                        )
                    )
                )
                else "outer"
            )
            grouped_quotas.setdefault(layer_key, {})[entry.role] = entry.quota
        quota_reason = decision.report.strip() or "Watchdog role quota adjustment"
        for layer_key, quotas in grouped_quotas.items():
            adapter = adapters.get(layer_key)
            if adapter is None or not quotas:
                continue
            repair_res, queued = await adapter.update_role_quotas(
                quotas,
                reason=quota_reason,
                sender=watchdog.get_full_name(),
            )
            if queued:
                report_lines.append(f"- Enqueued {layer_key} role quota adjustments: {quotas}")
            elif repair_res.updated_role_quotas:
                report_lines.append(
                    f"- Adjusted {layer_key} role quotas: {repair_res.updated_role_quotas}"
                )
            else:
                report_lines.append(
                    f"- Role quota adjustment on {layer_key} had no effect for: {quotas}"
                )

    # 6. Record verified platform issues into `<session>/upstream_issues.md`.
    cleaned_issue = _redact_public_text((decision.upstream_issue or "").strip())
    if cleaned_issue and parent is not None:
        grad_path = await asyncio.to_thread(
            parent.record_upstream_graduation_note,
            cleaned_issue,
            source=watchdog.get_full_name(),
            review_number=review_number,
        )
        report_lines.append(f"- Recorded platform gap in `{grad_path}`: {cleaned_issue}")

    # 7. Record pause note in the Watchdog report before loop saves checkpoint & pauses parent.
    cleaned_pause = (decision.pause_session_reason or "").strip()
    if cleaned_pause and parent is not None:
        report_lines.append(f"- Paused session for human review: {cleaned_pause}")

    cleaned_report = decision.report.strip()
    if not (parent is None or decision.has_intervention or cleaned_report):
        return None

    def _publish_report_sync() -> Path:
        report_root = target_dir if parent is not None else workflow.session_directory
        reports = WatchdogReports(report_root)
        report_num = reports.next_available_review_number(watchdog.agent_name, review_number)
        draft_path = reports.start_review(watchdog.agent_name, report_num)
        lines = [f"# Review #{report_num}", ""]
        if cleaned_report:
            lines.append(_redact_public_text(cleaned_report))
            lines.append("")
        if report_lines:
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


async def _retire_active_node_on_workflow(
    parent: TaskPoolWorkflow,
    exploration_id: str,
    *,
    reason: str,
    sender: str,
) -> bool:
    """Cleanly retire an active non-`#0` node on `parent` (freeing Explorer slot & queue immediately)."""
    if exploration_id == BASELINE_ID:
        return False
    retire_fn = getattr(parent, "retire_active_node", None)
    if callable(retire_fn):
        return bool(await retire_fn(exploration_id, reason=reason, sender=sender))
    explorers_drv = getattr(parent, "explorers", None)
    driver_retire_fn = (
        getattr(explorers_drv, "retire_active_node", None) if explorers_drv is not None else None
    )
    if callable(driver_retire_fn):
        return bool(await driver_retire_fn(exploration_id, reason=reason, sender=sender))
    pool = getattr(parent, "exploration_pool", None)
    if pool is None:
        return False
    with suppress(FileNotFoundError):
        live_item = pool.get(exploration_id)
        if live_item.status in ("exploring", "queued_for_experiment", "experimenting"):
            pool.update(
                exploration_id,
                status="retired",
                branch_stop_reason=f"Active node retirement ({sender}): {reason}",
                checker_conclusion=f"Retired by {sender}: {reason}",
                checker_name=sender,
            )
            notify_exp = getattr(parent, "notify_experimenters_of_node_retirement", None)
            if callable(notify_exp):
                await notify_exp(exploration_id, reason=reason, sender=sender)
            experiments = getattr(parent, "experiments", None)
            if experiments is not None:
                experiments.remove_from_queue(exploration_id)
            parent.notify_knowledge_curation_progress()
            parent.request_report_refresh()
            parent.request_workspace_reclamation()
            return True
    return False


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

    steer_hook = getattr(parent, "execute_watchdog_steers", None)
    if callable(steer_hook):
        return bool(await steer_hook({target: plain_text}, sender=sender, preempt=urgent))
    return False


def _target_belongs_to_inner_session(inner_dir: Path, target: str) -> bool:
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
    return wg_prefix in (
        "explorers",
        "resource_managers",
        "experimenters",
        "checkers",
        "knowledge",
    ) or short.startswith(
        ("explorer", "resource-manager", "resource_manager", "experimenter", "checker", "knowledge")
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
    """Atomically claim and execute outer `Watchdog` actions from `mailbox.sqlite3`."""
    total_delivered = 0
    adapter = _InProcessTargetAdapter(parent)
    with parent.mailbox.lease_control_commands(
        CONTROL_CHANNEL_WATCHDOG_INNER, limit=64
    ) as commands:
        for idx, cmd in enumerate(commands, start=1):
            if await _execute_cross_process_watchdog_action(parent, adapter, cmd.payload, idx=idx):
                total_delivered += 1
    return total_delivered


async def _execute_cross_process_watchdog_action(
    parent: TaskPoolWorkflow,
    adapter: _InProcessTargetAdapter,
    payload: dict[str, object],
    *,
    idx: int,
) -> bool:
    """Execute one cross-process Watchdog command through `_InProcessTargetAdapter`."""
    action = str(payload.get("action") or "message").strip().lower()
    sender = str(payload.get("sender") or "watchdogs/watchdog-1").strip()

    if action == "retire_active_node":
        raw_nid = str(payload.get("node_id") or "").strip().lstrip("#")
        reason = sanitize_private_eval_text(
            str(payload.get("reason") or "Watchdog active node retirement").strip(),
            private_eval_dir=private_eval_directory_for_session(parent.session_directory),
        )
        if not raw_nid:
            return False
        try:
            return await adapter.retire_active_node(raw_nid, reason=reason, sender=sender)
        except (ValidationError, ValueError, OSError, sqlite3.Error, RuntimeError) as exc:
            logger.opt(exception=True).warning(
                "Cross-process Watchdog retire_active_node #{} failed: {}", raw_nid, exc
            )
            return False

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
                if cid and isinstance(raw_v, list):
                    lbls = [str(lbl).strip() for lbl in raw_v if str(lbl).strip()]
                    if lbls:
                        node_labels[cid] = lbls
        reason = sanitize_private_eval_text(
            str(payload.get("reason") or "Watchdog node invalidation").strip(),
            private_eval_dir=private_eval_directory_for_session(parent.session_directory),
        )
        if not node_ids and not node_labels:
            return False
        try:
            await adapter.invalidate_nodes(node_ids, node_labels, reason=reason, sender=sender)
            return True
        except (ValidationError, ValueError, OSError, sqlite3.Error, RuntimeError) as exc:
            logger.opt(exception=True).warning(
                "Cross-process Watchdog invalidation {} / {} failed: {}", node_ids, node_labels, exc
            )
            return False

    if action == "restore_node":
        raw_nid = str(payload.get("node_id") or "").strip().lstrip("#")
        if not raw_nid and isinstance(raw_backup := payload.get("backup"), dict):
            raw_nid = str(raw_backup.get("node_id") or "").strip().lstrip("#")
        reason = str(
            payload.get("reason") or "Restored prior node state after invalidation reversal."
        ).strip()
        if not raw_nid:
            return False
        try:
            ok, _ = await adapter.restore_node(raw_nid, reason=reason, sender=sender)
            return ok
        except (ValidationError, ValueError, OSError, sqlite3.Error, RuntimeError) as exc:
            logger.opt(exception=True).warning("Cross-process Watchdog restore failed: {}", exc)
            return False

    if action == "role_quotas":
        raw_quotas = payload.get("role_quotas")
        if not isinstance(raw_quotas, dict) or not raw_quotas:
            return False
        reason = str(payload.get("reason") or "Watchdog role quota adjustment").strip()
        try:
            await adapter.update_role_quotas(raw_quotas, reason=reason, sender=sender)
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
    ok = await adapter.deliver_message(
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
