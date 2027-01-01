# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Declarative 3-state `RSI_STATE_GRAPH` supervision loop with pause-safe timers and auto-rollback."""

from __future__ import annotations

import asyncio
import shlex
import sqlite3
import sys
from collections.abc import Sequence
from contextlib import suppress
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any

from loguru import logger

from forersi.agent_runtimes import canonical_harness_name, get_agent_runtime_class
from forersi.agent_runtimes.account_profiles import (
    effective_account_concurrency_cap,
    export_session_account_pool_specs,
    export_session_account_profile_specs,
)
from forersi.config import WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.sessions.manager import (
    find_terminal_session,
    read_session_bindings,
    stop_workflow_and_terminal,
    unbind_session_storage,
)
from forersi.utils.paths import AGENT_ACCESSIBLE_DIR_MODE, remove_directory_tree, write_private_text
from forersi.utils.prompt_renderer import merge_prompts
from forersi.utils.terminal import run_terminal
from forersi.workflow_runtimes.coordinator_agent import operator_intent_file_path
from forersi.workflow_runtimes.evaluation.metrics import EXPLORATION_MAP_FILENAME
from forersi.workflow_runtimes.exploration_pool import (
    ACTIVE_EXPLORATION_STATUSES,
    EXPLORATION_DB_FILENAME,
    EXPLORATIONS_DIR_NAME,
    SETTLED_EXPLORATION_STATUSES,
    ExplorationPool,
)
from forersi.workflow_runtimes.exploration_pool.task import read_task_active_windows
from forersi.workflow_runtimes.exploration_pool.task_state import read_task_stop
from forersi.workflow_runtimes.handoffs.prompt_filters import format_human_metrics_summary
from forersi.workflow_runtimes.handoffs.turn_errors import (
    AgentQuotaExhaustedError,
    is_closed_runtime_turn_race,
)
from forersi.workflow_runtimes.knowledge.shared_docs import (
    UPSTREAM_ISSUES_FILENAME,
    resolve_session_brief_path,
)
from forersi.workflow_runtimes.monitoring.budget_pacing import (
    ensure_inner_session_attachable,
    is_owned_by_outer_session,
    parent_outer_session_path,
)
from forersi.workflow_runtimes.monitoring.session_snapshot import (
    build_checker_header,
    build_status_header,
    capture_session_snapshot,
    resolve_monitored_session_target,
)
from forersi.workflow_runtimes.monitoring.sidebar_panes import sync_workflow_sidebar_panes
from forersi.workflow_runtimes.standards import resolve_principle_paths
from forersi.workflow_runtimes.state_graph import StateGraph, StepSpec
from forersi.workflow_runtimes.types import WorkflowState
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

from .tools import (
    CheckerAgent,
    SupervisionTurnDecision,
    SupervisorAgent,
    WorkflowCheckDecision,
    allocate_workflow_candidate,
    commit_supervision_turn,
    read_inner_previous_workflow_dir,
    read_inner_workflow_dir,
    reload_inner_session_with_workflow,
    run_detached_inner_cli,
    snapshot_inner_non_baseline_ids,
    stage_managed_inner_session_files,
    supervisor_principle_file_paths,
    validate_non_recursive_inner_session,
    validate_workflow_check,
)

if TYPE_CHECKING:
    from .workflow import RsiDefaultWorkflow

__all__ = [
    "RSI_STATE_GRAPH",
    "RsiStep",
    "compute_remaining_sleep_seconds",
    "run_supervision_subflow",
]

_GENTLE_POLL_SECONDS = 2.0


class RsiStep(StrEnum):
    """Minimal 3-state supervision graph for Workflow-layer `RsiDefaultWorkflow`."""

    SUPERVISE = "supervise"
    SLEEP_MONITOR_INNER = "sleep_monitor_inner"
    BLIND_CHECK = "blind_check"


RSI_STATE_GRAPH: StateGraph[RsiStep] = StateGraph(
    "rsi-default/supervisor",
    (
        StepSpec(
            RsiStep.SUPERVISE,
            "Inspect firsthand inner trajectories, observe healthy runs, or evolve immutable workflow versions.",
            "supervisor/supervise.j2",
            frozenset({SupervisionTurnDecision.tool_name}),
            frozenset({RsiStep.SLEEP_MONITOR_INNER, RsiStep.BLIND_CHECK, RsiStep.SUPERVISE}),
        ),
        StepSpec(
            RsiStep.SLEEP_MONITOR_INNER,
            "Sleep at 0 tokens preserving elapsed time across pauses until timer, wave, or fault.",
            None,
            frozenset(),
            frozenset({RsiStep.SUPERVISE}),
        ),
        StepSpec(
            RsiStep.BLIND_CHECK,
            "Zero-history blind Checker audit comparing candidate against clean v0 and inner evidence.",
            None,
            frozenset(),
            frozenset({RsiStep.SLEEP_MONITOR_INNER, RsiStep.SUPERVISE}),
        ),
    ),
    reset_origins=frozenset({RsiStep.SUPERVISE}),
)


def _enter_stage(workflow: RsiDefaultWorkflow, current: RsiStep, target: RsiStep) -> RsiStep:
    RSI_STATE_GRAPH.validate_transition(current, target)
    if target == RsiStep.SLEEP_MONITOR_INNER:
        workflow.checkpoint.sleep_started_elapsed_seconds = round(workflow.task.elapsed_seconds, 3)
    workflow.checkpoint.current_stage = target.value
    workflow.save_checkpoint()
    return target


def _merge_feedback(*parts: str | None) -> str | None:
    """Concatenate distinct non-empty steering/rollback feedback blocks without dropping any."""
    merged: list[str] = []
    for raw in parts:
        cleaned = (raw or "").strip()
        if cleaned and cleaned not in merged:
            merged.append(cleaned)
    return "\n\n".join(merged) if merged else None


async def run_supervision_subflow(workflow: RsiDefaultWorkflow, workspace_id: str) -> bool:
    """Drive `RSI_STATE_GRAPH` with 0-token bootstrap/attach, pause-safe sleep timers, and auto-rollback."""
    bootstrap_mode = await _bootstrap_inner_zero_token(workflow)
    no_pending_interrupts = not (
        workflow.checkpoint.pending_wake_reasons
        or workflow.checkpoint.pending_feedback
        or workflow.checkpoint.pending_closeout_due
        or workflow.has_pending_lead_wakeup()
    )
    resumed_inner_elapsed = await asyncio.to_thread(
        _read_inner_elapsed_seconds, _resolve_active_inner_dir(workflow)
    )
    resumed_mid_sleep = (
        not workflow.exploration_pool.is_empty()
        and workflow.checkpoint.current_stage == RsiStep.SLEEP_MONITOR_INNER.value
        and workflow.checkpoint.sleep_started_elapsed_seconds is not None
        and compute_remaining_sleep_seconds(workflow, inner_elapsed_seconds=resumed_inner_elapsed)
        > 0.5
        and no_pending_interrupts
    )
    if bootstrap_mode == "sleep":
        workflow.checkpoint.pending_wake_reasons.clear()
        workflow.save_checkpoint()
        state = RsiStep.SLEEP_MONITOR_INNER
    elif bootstrap_mode == "supervise":
        state = RsiStep.SUPERVISE
    elif resumed_mid_sleep or (
        not workflow.exploration_pool.is_empty()
        and (
            workflow.has_live_running_inner_session() or workflow.is_in_inner_resume_grace_window()
        )
        and no_pending_interrupts
    ):
        state = RsiStep.SLEEP_MONITOR_INNER
    else:
        state = RsiStep.SUPERVISE

    wake_reasons = _drain_wake_reasons(workflow, ("initial_supervision_entry",))
    feedback, workflow.checkpoint.pending_feedback = workflow.checkpoint.pending_feedback, None
    last_pre_paused_alert: tuple[str, str] | None = None
    if feedback is not None:
        workflow.save_checkpoint()

    if workflow.checkpoint.pending_closeout_due:
        approved, resumed_fb = await workflow.await_coordinator_closeout_verdict(
            candidate_id=workflow.checkpoint.pending_closeout_candidate_id,
            stop_condition=workflow.checkpoint.pending_closeout_stop_condition,
            evidence=workflow.checkpoint.pending_closeout_evidence or "Resumed RSI closeout.",
            summary=workflow.describe_pending_closeout_request(),
        )
        if approved:
            return True
        queued_fb, workflow.checkpoint.pending_feedback = workflow.checkpoint.pending_feedback, None
        wake_reasons = _drain_wake_reasons(workflow, ("coordinator_closeout_rejected",))
        feedback = _merge_feedback(feedback, queued_fb, resumed_fb)
        state = RsiStep.SUPERVISE
        workflow.save_checkpoint()

    while not (
        workflow.shutting_down or workflow.stop_requested.is_set() or workflow.task.should_stop
    ):
        rev = workflow.task.current_task
        assert rev is not None
        if state == RsiStep.SLEEP_MONITOR_INNER:
            if workflow.has_pending_lead_wakeup():
                workflow.operator_interrupt.clear()
                wake_reasons = _drain_wake_reasons(workflow, ("operator_steering",))
                pending_fb, workflow.checkpoint.pending_feedback = (
                    workflow.checkpoint.pending_feedback,
                    None,
                )
                feedback = _merge_feedback(feedback, pending_fb)
            else:
                (
                    wake_reasons,
                    rollback_note,
                    last_pre_paused_alert,
                ) = await _sleep_until_macro_wakeup(
                    workflow,
                    last_pre_paused_alert=last_pre_paused_alert,
                )
                if (
                    workflow.shutting_down
                    or workflow.stop_requested.is_set()
                    or workflow.task.should_stop
                ):
                    return False
                pending_fb, workflow.checkpoint.pending_feedback = (
                    workflow.checkpoint.pending_feedback,
                    None,
                )
                feedback = _merge_feedback(feedback, rollback_note, pending_fb)
            workflow.checkpoint.sleep_started_elapsed_seconds = None
            state = _enter_stage(workflow, state, RsiStep.SUPERVISE)
            continue

        supervisor = await workflow.ensure_lead_member(workspace_id)
        if await workflow.rotate_lead_if_needed(supervisor):
            supervisor = await workflow.ensure_lead_member(workspace_id)
        supervisor.refresh_system_prompt()
        inner_dir = _resolve_active_inner_dir(workflow)
        live_inner_wf_raw = (
            await asyncio.to_thread(read_inner_workflow_dir, inner_dir) if inner_dir else None
        )
        live_inner_wf_dir = Path(live_inner_wf_raw).resolve() if live_inner_wf_raw else None
        prompt_ctx: dict[str, Any] = {
            "revision": rev.revision_number,
            "task_file": rev.revision_file_path.resolve(),
            "output_directory": workflow.session_directory.parent.resolve(),
            "active_inner_session": workflow.checkpoint.active_inner_session,
            "inner_session_directory": inner_dir,
            "inner_exploration_map_path": (
                (inner_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_MAP_FILENAME).resolve()
                if inner_dir
                else None
            ),
            "inner_checkpoint_path": (
                (
                    inner_dir
                    / WorkflowConfig.RUNTIME_DIR_NAME
                    / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
                    / "checkpoint.json"
                ).resolve()
                if inner_dir
                else None
            ),
            "live_inner_workflow_dir": str(live_inner_wf_dir) if live_inner_wf_dir else None,
            "managed_inner_sessions": workflow.checkpoint.managed_inner_sessions,
            "inner_launch_defaults": _inner_launch_defaults(workflow),
            "observing_candidate_id": workflow.checkpoint.observing_candidate_id,
            "first_lap_hypothesis": workflow.checkpoint.first_lap_hypothesis.model_dump(mode="json")
            if workflow.checkpoint.first_lap_hypothesis
            else None,
            "wake_reasons": wake_reasons,
            "feedback": feedback,
            "pool_items": workflow.exploration_pool.list(),
            "spend_telemetry": workflow.combined_spend_telemetry(),
            "workspaces_directory": workflow.workspaces_directory.resolve(),
            "upstream_issues_path": workflow.upstream_issues_path(),
            "operator_intent_path": operator_intent_file_path(workflow.session_directory),
            "principle_paths": supervisor_principle_file_paths(),
            "stop_conditions": list(rev.task_submission.constraints.stop_conditions),
            "inner_telemetry_header": await asyncio.to_thread(
                build_status_header, inner_dir, wake_reasons=wake_reasons
            )
            if inner_dir
            else "No active inner task session bound yet.",
            "create_tool": "create_workflow_candidate",
            "tool": SupervisionTurnDecision.tool_name,
        }
        try:
            workflow.checkpoint.current_stage = RsiStep.SUPERVISE.value
            workflow.save_checkpoint()
            user_hdr = workflow.render_role_prompt(
                "common/user.j2",
                {
                    "viewer_workgroup": supervisor.workgroup.workgroup_name,
                    "viewer_member": supervisor.get_full_name(),
                },
            )
            decision = await supervisor.ask(
                merge_prompts(
                    [user_hdr, workflow.render_role_prompt("supervisor/supervise.j2", prompt_ctx)]
                ),
                SupervisionTurnDecision,
                step=RsiStep.SUPERVISE.value,
                validate=lambda item, sup=supervisor: commit_supervision_turn(sup, item),
                retry_prompt=f"Call `{SupervisionTurnDecision.tool_name}` directly now.",
            )
        except AgentQuotaExhaustedError as quota_err:
            if await workflow.failover_exhausted_agent(
                quota_err, required_roles=(SupervisorAgent,)
            ):
                wake_reasons = ["quota_failover_retry"]
                workflow.save_checkpoint()
                continue
            raise
        except RuntimeError as rt_err:
            if is_closed_runtime_turn_race(
                rt_err,
                supervisor,
                workflow_stopping=(
                    workflow.shutting_down
                    or workflow.stop_requested.is_set()
                    or workflow.task.should_stop
                ),
            ):
                if supervisor.agent_name in supervisor.workgroup.agents:
                    await supervisor.workgroup.discard_member(supervisor)
                continue
            raise

        workflow.checkpoint.supervisor_review_number += 1
        workflow.checkpoint.wake_after_inner_events = decision.wake_after_inner_events
        workflow.checkpoint.last_review_elapsed_seconds = round(workflow.task.elapsed_seconds, 3)
        workflow.checkpoint.last_reviewed_issues_bytes = _inner_issues_bytes(inner_dir)
        if decision.first_lap_hypothesis is not None:
            new_hyp = decision.first_lap_hypothesis
            prev_hyp = workflow.checkpoint.first_lap_hypothesis
            same_switched_dir = (
                prev_hyp is not None
                and Path(prev_hyp.switched_workflow_dir).expanduser().resolve()
                == Path(new_hyp.switched_workflow_dir).expanduser().resolve()
            )
            hyp_updates: dict[str, object] = {}
            if new_hyp.switched_at_elapsed <= 0.0:
                preserved_elapsed: float | None = None
                if (
                    same_switched_dir
                    and prev_hyp is not None
                    and prev_hyp.switched_at_elapsed > 0.0
                ):
                    preserved_elapsed = prev_hyp.switched_at_elapsed
                else:
                    preserved_elapsed = await asyncio.to_thread(
                        _read_inner_elapsed_seconds, inner_dir
                    )
                if preserved_elapsed is not None and preserved_elapsed > 0.0:
                    hyp_updates["switched_at_elapsed"] = round(float(preserved_elapsed), 3)
            if not new_hyp.pre_switch_node_ids:
                if same_switched_dir and prev_hyp is not None and prev_hyp.pre_switch_node_ids:
                    hyp_updates["pre_switch_node_ids"] = list(prev_hyp.pre_switch_node_ids)
                else:
                    hyp_updates["pre_switch_node_ids"] = await asyncio.to_thread(
                        snapshot_inner_non_baseline_ids, inner_dir
                    )
            if hyp_updates:
                new_hyp = new_hyp.model_copy(update=hyp_updates)
            workflow.checkpoint.first_lap_hypothesis = new_hyp
        if decision.observing_candidate_id is not None:
            workflow.checkpoint.observing_candidate_id = decision.observing_candidate_id
        active_hyp = workflow.checkpoint.first_lap_hypothesis
        if decision.next_check_after_seconds is not None:
            workflow.checkpoint.next_check_after_seconds = decision.next_check_after_seconds
        elif active_hyp is None:
            workflow.checkpoint.next_check_after_seconds = None
        if active_hyp is not None:
            cur_next = workflow.checkpoint.next_check_after_seconds
            workflow.checkpoint.next_check_after_seconds = (
                min(cur_next, active_hyp.verification_horizon_sec)
                if cur_next is not None
                else active_hyp.verification_horizon_sec
            )
        concluded, state, feedback, wake_reasons = await _apply_decision(
            workflow, workspace_id, supervisor, decision, state
        )
        if concluded:
            return True
    return False


def _resolve_rollback_target(
    workflow: RsiDefaultWorkflow,
    *,
    inner_dir: Path,
    disallowed_dir: Path | None,
    previous_hint: str | None,
) -> tuple[Path | None, Path | None, str]:
    """Resolve `(fallback_dir, next_previous_dir, human_label)` distinguishing previous version vs `v0`."""
    base_dir = workflow.baseline_workspace_path()
    disallowed = disallowed_dir.resolve() if disallowed_dir is not None else None
    candidates: list[Path] = []
    if previous_hint and previous_hint.strip():
        candidates.append(Path(previous_hint.strip()).expanduser().resolve())
    if persisted_prev := read_inner_previous_workflow_dir(inner_dir):
        candidates.append(persisted_prev.resolve())
    if base_dir is not None and base_dir.is_dir():
        candidates.append(base_dir.resolve())

    fallback_dir: Path | None = None
    for cand in candidates:
        if cand.is_dir() and (disallowed is None or cand != disallowed):
            fallback_dir = cand
            break
    if fallback_dir is None:
        return None, None, ""
    is_v0 = base_dir is not None and base_dir.is_dir() and fallback_dir == base_dir.resolve()
    rollback_prev = (
        base_dir.resolve() if (base_dir is not None and base_dir.is_dir() and not is_v0) else None
    )
    label = f"v0 baseline `{fallback_dir}`" if is_v0 else f"previous version `{fallback_dir}`"
    return fallback_dir, rollback_prev, label


async def _rollback_observing_candidate_if_active(
    workflow: RsiDefaultWorkflow, candidate_id: str
) -> str | None:
    """When retiring/rejecting a live or observed candidate, switch inner back to previous/v0 first."""
    hyp = workflow.checkpoint.first_lap_hypothesis
    inner_dir = _resolve_active_inner_dir(workflow)
    cand_dir: Path | None = None
    with suppress(FileNotFoundError):
        raw_ws = workflow.exploration_pool.get(candidate_id).code_workspace_path
        if raw_ws:
            cand_dir = Path(raw_ws).resolve()
    current_dir = await asyncio.to_thread(read_inner_workflow_dir, inner_dir) if inner_dir else None
    is_live_in_inner = bool(
        cand_dir is not None and current_dir is not None and Path(current_dir).resolve() == cand_dir
    )
    is_observed = workflow.checkpoint.observing_candidate_id == candidate_id
    matches_hyp = bool(
        hyp is not None
        and cand_dir is not None
        and Path(hyp.switched_workflow_dir).resolve() == cand_dir
    )
    if not (is_live_in_inner or is_observed or matches_hyp):
        return None

    note: str | None = None
    if inner_dir is not None and is_live_in_inner and cand_dir is not None:
        fallback_dir, rollback_prev, target_label = await asyncio.to_thread(
            _resolve_rollback_target,
            workflow,
            inner_dir=inner_dir,
            disallowed_dir=cand_dir,
            previous_hint=hyp.previous_workflow_dir if hyp else None,
        )
        if fallback_dir is not None:
            rb_ok, rb_err = await reload_inner_session_with_workflow(
                inner_dir,
                target_workflow_dir=fallback_dir,
                previous_workflow_dir=rollback_prev,
            )
            note = (
                f"Auto-rolled inner `{inner_dir.name}` back to {target_label}."
                if rb_ok
                else f"Failed to auto-roll inner `{inner_dir.name}` back to {target_label}: {rb_err}"
            )
    if is_observed:
        workflow.checkpoint.observing_candidate_id = None
    if is_observed or matches_hyp or is_live_in_inner:
        workflow.checkpoint.first_lap_hypothesis = None
    workflow.save_checkpoint()
    return note


async def _apply_decision(
    workflow: RsiDefaultWorkflow,
    workspace_id: str,
    supervisor: SupervisorAgent,
    decision: SupervisionTurnDecision,
    state: RsiStep,
) -> tuple[bool, RsiStep, str | None, list[str]]:
    if decision.action == "observe":
        await workflow.rotate_lead_if_needed(supervisor)
        return False, _enter_stage(workflow, state, RsiStep.SLEEP_MONITOR_INNER), None, []
    if decision.action == "retire_candidate":
        cid = (decision.candidate_id or supervisor.active_candidate_id or "").strip().lstrip("#")
        rb_note: str | None = None
        if cid and cid != BASELINE_ID:
            rb_note = await _rollback_observing_candidate_if_active(workflow, cid)
            workflow.exploration_pool.update(
                cid,
                status="retired",
                branch_stop_reason=decision.analysis_summary or "Retired by Supervisor",
                analysis_summary=decision.analysis_summary,
            )
        supervisor.active_candidate_id = None
        await workflow.rotate_lead_if_needed(supervisor)
        return (
            False,
            _enter_stage(
                workflow,
                state,
                RsiStep.SUPERVISE if decision.continue_immediately else RsiStep.SLEEP_MONITOR_INNER,
            ),
            rb_note,
            ["retired_candidate_rolled_back"] if rb_note else [],
        )

    cid = (
        decision.candidate_id
        or supervisor.active_candidate_id
        or workflow.checkpoint.observing_candidate_id
        or ""
    ).strip().lstrip("#") or None
    if cid is not None and decision.candidate_id != cid:
        decision = decision.model_copy(update={"candidate_id": cid})
    prior_status: str | None = None
    if cid:
        with suppress(FileNotFoundError):
            if (
                cand := workflow.exploration_pool.get(cid)
            ).status in ACTIVE_EXPLORATION_STATUSES and cand.status != "pending_confirmation":
                prior_status = cand.status
                workflow.exploration_pool.update(cid, status="pending_confirmation")

    workflow.checkpoint.blind_check_candidate_id = cid or BASELINE_ID
    _enter_stage(workflow, state, RsiStep.BLIND_CHECK)
    supervisor.awaiting_blind_check, supervisor.blind_check_candidate_id = True, cid or BASELINE_ID
    workflow.publish_agent_states()
    try:
        checker, verdict = await _run_blind_checker(workflow, workspace_id, decision)
    except BaseException:
        if cid and prior_status is not None:
            with suppress(FileNotFoundError):
                if workflow.exploration_pool.get(cid).status == "pending_confirmation":
                    workflow.exploration_pool.update(cid, status=prior_status)
        raise
    finally:
        workflow.checkpoint.blind_check_candidate_id = None
        workflow.save_checkpoint()
        supervisor.awaiting_blind_check, supervisor.blind_check_candidate_id = False, None
        workflow.publish_agent_states()

    if verdict.approved:
        workflow.checkpoint.first_lap_hypothesis = None
        if workflow.checkpoint.observing_candidate_id == cid:
            workflow.checkpoint.observing_candidate_id = None
        if cid:
            item = workflow.exploration_pool.get(cid)
            workflow.exploration_pool.update(
                cid,
                status="mature",
                analysis_summary=decision.analysis_summary,
                checker_conclusion=verdict.reason,
                experiment_summary=decision.experiment_summary,
                measurements=decision.measurements or item.measurements,
                checker_name=checker.get_full_name(),
                checker_model=checker.agent_runtime.agent_config.model,
            )
        supervisor.active_candidate_id = None
        if (
            verdict.confirmed_stop_condition
            or decision.finalize_session
            or decision.action == "finish"
        ):
            ok_close, close_fb = await workflow.await_coordinator_closeout_verdict(
                candidate_id=cid,
                stop_condition=verdict.confirmed_stop_condition
                or decision.confirmed_stop_condition,
                evidence=verdict.reason,
                summary=f"Blind Checker approved closeout on #{cid or '0'}: {verdict.reason}",
            )
            if ok_close:
                workflow.checkpoint.current_stage = None
                workflow.save_checkpoint()
                return True, RsiStep.BLIND_CHECK, None, []
            queued_fb, workflow.checkpoint.pending_feedback = (
                workflow.checkpoint.pending_feedback,
                None,
            )
            rej_reasons = _drain_wake_reasons(workflow, ("coordinator_closeout_rejected",))
            return (
                False,
                _enter_stage(workflow, RsiStep.BLIND_CHECK, RsiStep.SUPERVISE),
                _merge_feedback(queued_fb, close_fb),
                rej_reasons,
            )
        await workflow.rotate_lead_if_needed(supervisor)
        return (
            False,
            _enter_stage(workflow, RsiStep.BLIND_CHECK, RsiStep.SLEEP_MONITOR_INNER),
            None,
            [],
        )

    rb_note: str | None = None
    if cid and cid != BASELINE_ID and verdict.rejection_kind == "premise_or_bloat":
        rb_note = await _rollback_observing_candidate_if_active(workflow, cid)
        workflow.exploration_pool.update(
            cid,
            status="retired",
            checker_conclusion=verdict.reason,
            branch_stop_reason=f"Blind Checker rejected (premise/bloat): {verdict.reason}",
            checker_name=checker.get_full_name(),
            checker_model=checker.agent_runtime.agent_config.model,
        )
        supervisor.active_candidate_id = None
    elif cid and prior_status is not None:
        with suppress(FileNotFoundError):
            if workflow.exploration_pool.get(cid).status == "pending_confirmation":
                workflow.exploration_pool.update(cid, status=prior_status)
    reject_msg = f"Blind Checker rejected #{cid or '0'}: {verdict.reason}"
    if rb_note:
        reject_msg = f"{reject_msg}\n{rb_note}"
    prior_fb_path = _prior_checker_feedback_path(workflow, cid)
    await asyncio.to_thread(
        _append_prior_checker_feedback,
        prior_fb_path,
        round_number=workflow.checkpoint.supervisor_review_number,
        rejection_kind=verdict.rejection_kind or "local_defect",
        reason=verdict.reason,
    )
    return (
        False,
        _enter_stage(workflow, RsiStep.BLIND_CHECK, RsiStep.SUPERVISE),
        reject_msg,
        ["checker_rework_requested"],
    )


def _prior_checker_feedback_path(workflow: RsiDefaultWorkflow, candidate_id: str | None) -> Path:
    slug = f"candidate_{candidate_id}" if candidate_id else "finish_signoff"
    return (
        workflow.workflow_runtime_directory / "checker_claims" / f"prior_feedback_{slug}.md"
    ).resolve()


def _append_prior_checker_feedback(
    path: Path,
    *,
    round_number: int,
    rejection_kind: str,
    reason: str,
) -> None:
    existing = ""
    if path.is_file():
        with suppress(OSError):
            existing = path.read_text(encoding="utf-8")
    header = (
        "# Prior Blind Checker Rejection Feedback\n\n"
        "Inspect firsthand candidate code, `v0` baseline, and raw inner session evidence "
        "BEFORE opening this file.\n"
    )
    entry = f"\n## Review Round {round_number} Rejected (`{rejection_kind}`)\n\n{reason.strip()}\n"
    content = (existing.rstrip() + "\n" + entry) if existing.strip() else (header + entry)
    write_private_text(path, content, dir_mode=AGENT_ACCESSIBLE_DIR_MODE)


async def _run_blind_checker(
    workflow: RsiDefaultWorkflow, workspace_id: str, decision: SupervisionTurnDecision
) -> tuple[CheckerAgent, WorkflowCheckDecision]:
    """Run zero-history blind `Checker` with First-Screen Physical Inversion and `proposed_measurements` (#107)."""
    rev = workflow.task.current_task
    assert rev is not None
    cid = decision.candidate_id
    candidate = workflow.exploration_pool.get(cid) if cid else None
    cand_dir = (
        Path(candidate.code_workspace_path).resolve()
        if candidate
        and candidate.code_workspace_path
        and Path(candidate.code_workspace_path).is_dir()
        else None
    )
    base_dir = workflow.baseline_workspace_path()
    inner_dir = _resolve_active_inner_dir(workflow)
    inner_header = (
        await asyncio.to_thread(build_checker_header, inner_dir)
        if inner_dir
        else "No active inner task session on disk."
    )
    author_claim_path: Path | None = None
    cleaned_author_summary = (decision.analysis_summary or "").strip()
    cleaned_stop_claim = (decision.confirmed_stop_condition or "").strip()
    proposed_measurements = list(decision.measurements)
    if cleaned_author_summary or cleaned_stop_claim or proposed_measurements:
        claim_dir = workflow.workflow_runtime_directory / "checker_claims"
        claim_slug = f"candidate_{cid}" if cid else "finish_signoff"
        author_claim_path = (claim_dir / f"{claim_slug}.md").resolve()
        claim_sections = [
            f"# Author Unverified Claims ({claim_slug})",
            "",
            "Inspect firsthand candidate code, `v0` baseline, and raw inner session evidence "
            "BEFORE opening this file.",
        ]
        if cleaned_stop_claim:
            claim_sections.extend(["", f"Claimed stop condition: `{cleaned_stop_claim}`"])
        if proposed_measurements:
            claim_sections.extend(
                [
                    "",
                    "Proposed measurements (unverified author claims): "
                    + format_human_metrics_summary(proposed_measurements),
                ]
            )
        if cleaned_author_summary:
            claim_sections.extend(["", cleaned_author_summary])
        await asyncio.to_thread(
            write_private_text,
            author_claim_path,
            "\n".join(claim_sections) + "\n",
            dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
        )

    prior_fb_candidate = _prior_checker_feedback_path(workflow, cid)
    prior_checker_feedback_path = prior_fb_candidate if prior_fb_candidate.is_file() else None

    async def invoke(checker: CheckerAgent) -> WorkflowCheckDecision:
        checker.clear_pending_inbox(preserve_oversight=True)
        await checker.reset_conversation()
        checker.clear_pending_inbox(preserve_oversight=True)
        checker.active_candidate_id = cid or BASELINE_ID
        workflow.publish_agent_states()
        try:
            prompt = workflow.render_role_prompt(
                "checker/review.j2",
                {
                    "inner_telemetry_header": inner_header,
                    "revision": rev.revision_number,
                    "task_file": rev.revision_file_path.resolve(),
                    "is_finish": decision.action == "finish",
                    "candidate": candidate,
                    "baseline_path": base_dir,
                    "operator_intent_path": operator_intent_file_path(workflow.session_directory),
                    "principle_paths": resolve_principle_paths(("code_review", "code_style")),
                    "active_inner_session": workflow.checkpoint.active_inner_session,
                    "output_directory": workflow.session_directory.parent.resolve(),
                    "author_claim_path": author_claim_path,
                    "prior_checker_feedback_path": prior_checker_feedback_path,
                    "stop_conditions": list(rev.task_submission.constraints.stop_conditions),
                    "tool": WorkflowCheckDecision.tool_name,
                },
            )
            return await checker.ask(
                prompt,
                WorkflowCheckDecision,
                step=RsiStep.BLIND_CHECK.value,
                validate=lambda item: asyncio.to_thread(
                    validate_workflow_check, workflow, item, audit_candidate_dir=cand_dir
                ),
                retry_prompt=f"Call `{WorkflowCheckDecision.tool_name}` directly now.",
            )
        finally:
            checker.active_candidate_id = None
            workflow.publish_agent_states()

    return await workflow.run_resilient_checker_turn(workspace_id, invoke)


def _default_outer_sleep_seconds(workflow: RsiDefaultWorkflow) -> float:
    """Return transparent default outer sleep window when Supervisor omits `next_check_after_seconds`."""
    rev = workflow.task.current_task
    time_budget = rev.task_submission.constraints.time_budget if rev is not None else None
    return float(min(1800, max(60, int(time_budget / 3))) if time_budget else 1800)


def _read_inner_elapsed_seconds(inner_dir: Path | None) -> float | None:
    """Read the managed inner session's active `elapsed_seconds` clock from `elapsed.json`."""
    if inner_dir is None or not inner_dir.is_dir():
        return None
    with suppress(OSError, ValueError, RuntimeError):
        raw, _ = read_task_active_windows(inner_dir)
        if raw is not None:
            return max(0.0, float(raw))
    return None


def compute_remaining_sleep_seconds(
    workflow: RsiDefaultWorkflow,
    *,
    inner_elapsed_seconds: float | None = None,
) -> float:
    """Compute remaining sleep horizon preserving elapsed active time across pauses (#70).

    When an active `FirstLapHypothesis` is being verified on a managed inner session, its
    `verification_horizon_sec` is measured against the inner session's `elapsed_seconds` clock so
    inner quota pauses do not prematurely expire the hypothesis window.
    """
    hyp = workflow.checkpoint.first_lap_hypothesis
    if hyp is not None and inner_elapsed_seconds is not None:
        inner_since_switch = max(0.0, float(inner_elapsed_seconds) - float(hyp.switched_at_elapsed))
        hyp_remaining = max(0.0, float(hyp.verification_horizon_sec) - inner_since_switch)
        raw_configured = workflow.checkpoint.next_check_after_seconds
        if raw_configured is None or int(raw_configured) >= int(hyp.verification_horizon_sec):
            return hyp_remaining
        if (started := workflow.checkpoint.sleep_started_elapsed_seconds) is None:
            workflow.checkpoint.sleep_started_elapsed_seconds = round(
                workflow.task.elapsed_seconds, 3
            )
            workflow.save_checkpoint()
            return min(float(max(60, int(raw_configured))), hyp_remaining)
        outer_rem = max(
            0.0,
            float(max(60, int(raw_configured)))
            - max(0.0, workflow.task.elapsed_seconds - float(started)),
        )
        return min(outer_rem, hyp_remaining)
    raw_configured = workflow.checkpoint.next_check_after_seconds
    configured = (
        float(max(60, int(raw_configured)))
        if raw_configured is not None
        else _default_outer_sleep_seconds(workflow)
    )
    if (started := workflow.checkpoint.sleep_started_elapsed_seconds) is None:
        workflow.checkpoint.sleep_started_elapsed_seconds = round(workflow.task.elapsed_seconds, 3)
        workflow.save_checkpoint()
        return configured
    return max(0.0, configured - max(0.0, workflow.task.elapsed_seconds - float(started)))


async def _sleep_until_macro_wakeup(
    workflow: RsiDefaultWorkflow,
    *,
    last_pre_paused_alert: tuple[str, str] | None = None,
) -> tuple[list[str], str | None, tuple[str, str] | None]:
    """Sleep at 0 tokens preserving elapsed time across pauses, waking on timer, wave, or fault."""
    workflow.checkpoint.current_stage = RsiStep.SLEEP_MONITOR_INNER.value
    workflow.save_checkpoint()
    workflow.operator_interrupt.clear()
    workflow.publish_agent_states()
    await sync_workflow_sidebar_panes(workflow)

    inner_dir = _resolve_active_inner_dir(workflow)
    pre_settled_ids = await asyncio.to_thread(_settled_non_baseline_ids, inner_dir)
    wave_target = max(1, int(workflow.checkpoint.wake_after_inner_events))
    was_running = workflow.has_live_running_inner_session()
    if was_running:
        last_pre_paused_alert = None

    while not (
        workflow.shutting_down or workflow.stop_requested.is_set() or workflow.task.should_stop
    ):
        await workflow.refresh_combined_budget_usage_async()
        if workflow.shutting_down or workflow.stop_requested.is_set() or workflow.task.should_stop:
            return [], None, last_pre_paused_alert
        if workflow.operator_interrupt.is_set() or workflow.has_pending_lead_wakeup():
            workflow.operator_interrupt.clear()
            return (
                _drain_wake_reasons(workflow, ("operator_steering",)),
                None,
                last_pre_paused_alert,
            )
        inner_dir = _resolve_active_inner_dir(workflow)
        if (
            await asyncio.to_thread(_inner_issues_bytes, inner_dir)
            > workflow.checkpoint.last_reviewed_issues_bytes
        ):
            return ["inner_upstream_issues_updated"], None, last_pre_paused_alert
        snap = (
            await asyncio.to_thread(capture_session_snapshot, inner_dir)
            if inner_dir is not None
            else None
        )
        if snap is not None:
            hyp = workflow.checkpoint.first_lap_hypothesis
            crashed_switched_dir: Path | None = None
            crashed_prev_hint: str | None = None
            if (
                inner_dir
                and snap.state in (WorkflowState.FAILED.value, WorkflowState.INTERRUPTED.value)
                and not (
                    workflow.is_in_inner_resume_grace_window()
                    and snap.state == WorkflowState.INTERRUPTED.value
                )
                and await asyncio.to_thread(read_task_stop, inner_dir) is None
            ):
                if hyp is not None:
                    crashed_switched_dir = Path(hyp.switched_workflow_dir).expanduser().resolve()
                    crashed_prev_hint = hyp.previous_workflow_dir
                else:
                    live_wf_raw = await asyncio.to_thread(read_inner_workflow_dir, inner_dir)
                    if live_wf_raw:
                        live_wf_resolved = Path(live_wf_raw).expanduser().resolve()
                        base_dir = workflow.baseline_workspace_path()
                        if base_dir is None or live_wf_resolved != base_dir.resolve():
                            for item in workflow.exploration_pool.list():
                                if (
                                    item.exploration_id != BASELINE_ID
                                    and item.status in ACTIVE_EXPLORATION_STATUSES
                                    and item.code_workspace_path
                                    and Path(item.code_workspace_path).resolve() == live_wf_resolved
                                ):
                                    crashed_switched_dir = live_wf_resolved
                                    break
            if crashed_switched_dir is not None and inner_dir is not None:
                prev_dir, rollback_prev, target_label = await asyncio.to_thread(
                    _resolve_rollback_target,
                    workflow,
                    inner_dir=inner_dir,
                    disallowed_dir=crashed_switched_dir,
                    previous_hint=crashed_prev_hint,
                )
                if prev_dir is not None:
                    rb_ok, rb_err = await reload_inner_session_with_workflow(
                        inner_dir,
                        target_workflow_dir=prev_dir,
                        previous_workflow_dir=rollback_prev,
                    )
                    workflow.checkpoint.observing_candidate_id = None
                    workflow.checkpoint.first_lap_hypothesis = None
                    workflow.save_checkpoint()
                    if rb_ok:
                        return (
                            ["switched_workflow_crashed_rolled_back"],
                            f"Switched workflow `{crashed_switched_dir}` crashed ({snap.stop_reason or snap.state}) and rolled back to {target_label}.",
                            None,
                        )
                    return (
                        ["switched_workflow_crash_rollback_failed"],
                        f"Switched workflow `{crashed_switched_dir}` crashed ({snap.stop_reason or snap.state}) and rollback to {target_label} failed: {rb_err}",
                        None,
                    )
            if was_running and snap.state != WorkflowState.RUNNING.value:
                return [f"inner_session_{snap.state}"], None, None
            if snap.state == WorkflowState.RUNNING.value:
                was_running = True
                last_pre_paused_alert = None
                workflow.clear_inner_resume_grace_window()
            elif (
                not was_running
                and inner_dir is not None
                and snap.state == WorkflowState.COMPLETED.value
            ):
                alert_key = (str(inner_dir), snap.state)
                if alert_key != last_pre_paused_alert:
                    return ["inner_session_completed"], None, alert_key
            elif (
                not was_running
                and inner_dir is not None
                and snap.state
                in (
                    WorkflowState.STOPPED.value,
                    WorkflowState.INTERRUPTED.value,
                    WorkflowState.FAILED.value,
                )
                and not (
                    workflow.is_in_inner_resume_grace_window()
                    and snap.state in (WorkflowState.STOPPED.value, WorkflowState.INTERRUPTED.value)
                )
                and await asyncio.to_thread(read_task_stop, inner_dir) is None
            ):
                alert_key = (str(inner_dir), snap.state)
                if alert_key != last_pre_paused_alert:
                    return [f"inner_session_pre_{snap.state}"], None, alert_key
        active_hyp = workflow.checkpoint.first_lap_hypothesis
        # When observing a switched candidate `v1`, exclude all `v0`-era nodes that existed before
        # the switch so in-flight `v0` waves settling after the switch never pollute `v1`'s count.
        excluded_ids = (
            frozenset(active_hyp.pre_switch_node_ids)
            if (active_hyp is not None and active_hyp.pre_switch_node_ids)
            else pre_settled_ids
        )
        current_settled_ids = await asyncio.to_thread(_settled_non_baseline_ids, inner_dir)
        if len(current_settled_ids - excluded_ids) >= wave_target:
            return [f"inner_wave_settled(+{wave_target})"], None, last_pre_paused_alert
        inner_elapsed = await asyncio.to_thread(_read_inner_elapsed_seconds, inner_dir)
        if (
            active_hyp is not None
            and inner_elapsed is not None
            and (inner_elapsed - float(active_hyp.switched_at_elapsed))
            >= float(active_hyp.verification_horizon_sec)
        ):
            return ["first_lap_hypothesis_horizon_reached"], None, last_pre_paused_alert
        if (
            remaining := compute_remaining_sleep_seconds(
                workflow, inner_elapsed_seconds=inner_elapsed
            )
        ) <= 0.5:
            return ["scheduled_check_window"], None, last_pre_paused_alert
        with suppress(TimeoutError):
            await asyncio.wait_for(
                workflow.operator_interrupt.wait(), timeout=min(_GENTLE_POLL_SECONDS, remaining)
            )
    return [], None, last_pre_paused_alert


def _resolve_active_inner_dir(workflow: RsiDefaultWorkflow) -> Path | None:
    if not workflow.checkpoint.active_inner_session:
        return None
    target = resolve_monitored_session_target(
        workflow.session_directory.parent.resolve(), workflow.checkpoint.active_inner_session
    )[2].resolve()
    return (
        target
        if target.is_dir()
        and target != workflow.session_directory.resolve()
        and target not in workflow.reference_session_directories()
        and is_owned_by_outer_session(target, workflow.session_directory)
        else None
    )


def _inner_issues_bytes(inner_dir: Path | None) -> int:
    if inner_dir is None:
        return 0
    for name in (UPSTREAM_ISSUES_FILENAME, "upstream_graduation.md"):
        if (p := resolve_session_brief_path(inner_dir, name)).is_file():
            with suppress(OSError):
                return max(0, int(p.stat().st_size))
    return 0


def _settled_non_baseline_ids(inner_dir: Path | None) -> frozenset[str]:
    if (
        inner_dir is None
        or not (inner_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME).is_file()
    ):
        return frozenset()
    with suppress(OSError, sqlite3.Error, ValueError):
        return frozenset(
            it.exploration_id
            for it in ExplorationPool(inner_dir, read_only=True).list()
            if it.exploration_id
            and it.exploration_id != BASELINE_ID
            and it.status in SETTLED_EXPLORATION_STATUSES
        )
    return frozenset()


def _drain_wake_reasons(workflow: RsiDefaultWorkflow, base: Sequence[str]) -> list[str]:
    queued = [r.strip() for r in workflow.checkpoint.pending_wake_reasons if r and r.strip()]
    workflow.checkpoint.pending_wake_reasons.clear()
    return list(dict.fromkeys([*base, *queued]))


def _inner_domain_knowledge_specs(workflow: RsiDefaultWorkflow) -> list[str]:
    """Collect deduplicated domain `--knowledge` specs for inner task runs (excluding outer `workflows`)."""
    from .tools import is_outer_workflows_knowledge_spec

    specs: list[str] = []
    seen: set[str] = set()

    def _add(raw: object) -> None:
        if not isinstance(raw, str):
            return
        cleaned = raw.strip()
        if not cleaned:
            return
        if is_outer_workflows_knowledge_spec(cleaned, working_directory=workflow.working_directory):
            return
        if cleaned not in seen:
            seen.add(cleaned)
            specs.append(cleaned)

    for entry in workflow.config.knowledge:
        _add(entry)
    if (rev := workflow.task.current_task) is not None:
        for entry in rev.task_submission.extra_knowledge:
            _add(entry)
    for allocs in workflow.checkpoint.staged_inner_roles.values():
        for alloc in allocs:
            raw_kbs = alloc.get("knowledge")
            if isinstance(raw_kbs, list | tuple):
                for entry in raw_kbs:
                    _add(entry)
    return specs


def _inner_launch_tokens(workflow: RsiDefaultWorkflow) -> list[str]:
    out_dir = str(workflow.session_directory.parent.resolve())
    cache_dir = str(workflow.cache_directory.resolve())
    harness = canonical_harness_name(
        workflow.config.harness or workflow.default_agent_config.harness
    )
    wf_target = (
        str(p)
        if (p := workflow.baseline_workspace_path())
        else (
            workflow.checkpoint.staged_inner_workflow
            or workflow.resolve_live_coupled_inner_workflow_spec()
            or WorkflowConfig.LEGACY_SAVED_WORKFLOW_FALLBACK
        )
    )
    tokens = [
        "--workflow",
        wf_target,
        "--output-dir",
        out_dir,
        "--cache-dir",
        cache_dir,
        "--harness",
        harness,
    ]
    if workflow.config.entry_model:
        tokens.extend(["--model", workflow.config.entry_model])
    if workflow.config.entry_effort:
        tokens.extend(["--effort", str(workflow.config.entry_effort)])
    seen_refs: set[Path] = set()
    outer_root = workflow.session_directory.resolve()
    ref_dirs = [ref.directory for ref in workflow.reference_sessions] or sorted(
        workflow.reference_session_directories()
    )
    for raw_ref_dir in ref_dirs:
        resolved_ref = raw_ref_dir.expanduser().resolve()
        if resolved_ref != outer_root and resolved_ref not in seen_refs:
            seen_refs.add(resolved_ref)
            tokens.extend(["--reference", str(resolved_ref)])
    for kb_spec in _inner_domain_knowledge_specs(workflow):
        tokens.extend(["--knowledge", kb_spec])
    if workflow.session_skills:
        for skill in workflow.session_skills:
            if skill.skill_file.is_file():
                tokens.extend(["--skill", str(skill.directory.resolve())])
    else:
        for skill_spec in dict.fromkeys(
            s.strip() for s in workflow.config.skills if s and s.strip()
        ):
            tokens.extend(["--skill", skill_spec])
    if workflow.config.elastic_slots:
        tokens.append("--elastic-slots")
    return tokens


def _inner_launch_defaults(workflow: RsiDefaultWorkflow) -> dict[str, str]:
    tokens = _inner_launch_tokens(workflow)
    return {
        "workflow": tokens[1],
        "output_dir": tokens[3],
        "cache_dir": tokens[5],
        "harness": tokens[7],
        "cli_flags": " ".join(shlex.quote(t) for t in tokens),
    }


def _inner_exploration_count(inner_dir: Path) -> int:
    """Return total explorations recorded in `<inner>/explorations/lineage.sqlite3`, or 0 if absent."""
    db_path = inner_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
    if not db_path.is_file():
        return 0
    with suppress(OSError, sqlite3.Error, ValueError):
        return len(ExplorationPool(inner_dir, read_only=True).list())
    return 0


async def _adopt_existing_inner_zero_token(
    workflow: RsiDefaultWorkflow,
    target_ref: str,
) -> str | None:
    """Adopt an existing mid-run Task-layer session cleanly into a fresh outer `rsi-default` session."""
    ckpt = workflow.checkpoint
    ws0_dir: Path | None = None
    inner_dir: Path | None = None
    parent_pointer_existed = False
    prev_active_inner = ckpt.active_inner_session
    prev_managed_inners = list(ckpt.managed_inner_sessions)
    prev_candidate_inners = {k: list(v) for k, v in ckpt.candidate_inner_sessions.items()}
    try:
        inner_dir, inner_wf_name = await validate_non_recursive_inner_session(
            workflow, target_ref, require_existing_record=True
        )
        parent_pointer_existed = parent_outer_session_path(inner_dir).is_file()
        if inner_dir.resolve() in workflow.reference_session_directories():
            raise ValueError(f"Refusing to adopt read-only `--reference` session `{target_ref}`.")
        ensure_inner_session_attachable(inner_dir, workflow.session_directory)

        explicit_wf = (
            ckpt.staged_inner_workflow.strip()
            if ckpt.staged_inner_workflow and ckpt.staged_inner_workflow.strip()
            else None
        )
        current_wf_dir = read_inner_workflow_dir(inner_dir)
        inner_rec = WorkflowRunner.read_workflow_session(inner_dir) or {}
        saved_spec = str(inner_rec.get("workflow_spec") or "").strip() or None
        source_wf = (
            explicit_wf
            or current_wf_dir
            or saved_spec
            or inner_wf_name
            or WorkflowConfig.LEGACY_SAVED_WORKFLOW_FALLBACK
        )
        seeded = await allocate_workflow_candidate(
            workflow,
            source_workflow=source_wf,
            actor_name="host-bootstrap",
            actor_model=workflow.config.entry_model,
        )
        ws0_dir = Path(str(seeded["workspace_path"])).resolve()
        workflow.register_managed_inner_session(str(inner_dir), make_active=True)
        workflow.record_candidate_inner_session(BASELINE_ID, str(inner_dir), register_managed=True)
        workflow.reanchor_operator_pause_for_attached_inner()

        if explicit_wf is not None and (
            current_wf_dir is None or Path(current_wf_dir).resolve() != ws0_dir
        ):
            ok, err = await reload_inner_session_with_workflow(
                inner_dir,
                target_workflow_dir=ws0_dir,
                previous_workflow_dir=Path(current_wf_dir) if current_wf_dir else None,
            )
            if not ok:
                logger.warning(
                    "Attached inner session `{}` kept its existing workflow after switch error: {}",
                    inner_dir.name,
                    err,
                )
        else:
            is_live = (
                str(inner_rec.get("state") or "").strip().lower() == WorkflowState.RUNNING.value
            )
            if not is_live:
                await workflow.resume_paused_managed_inner_sessions()

        ckpt.last_reviewed_issues_bytes = await asyncio.to_thread(_inner_issues_bytes, inner_dir)
        has_midrun_history = (await asyncio.to_thread(_inner_exploration_count, inner_dir)) >= 1
        if has_midrun_history:
            ckpt.pending_wake_reasons.append("attached_existing_inner_session")
        workflow.save_checkpoint()
        workflow.publish_agent_states()
        await sync_workflow_sidebar_panes(workflow)
        return "supervise" if has_midrun_history else "sleep"
    except Exception as error:
        logger.warning("Zero-token existing-inner adoption fell back to SUPERVISE: {}", error)
        ckpt.active_inner_session = prev_active_inner
        ckpt.managed_inner_sessions = prev_managed_inners
        ckpt.candidate_inner_sessions = prev_candidate_inners
        if inner_dir is not None and not parent_pointer_existed:
            with suppress(OSError):
                parent_outer_session_path(inner_dir).unlink(missing_ok=True)
        if (
            workflow.exploration_pool.remove_unsettled_baseline(allow_settled_bootstrap=True)
            and ws0_dir
        ):
            remove_directory_tree(ws0_dir, ignore_errors=True)
        workflow.save_checkpoint()
        return None


async def _bootstrap_inner_zero_token(workflow: RsiDefaultWorkflow) -> str | None:
    """Seed `#0` (`v0`) and attach an existing mid-run inner session or launch a new inner session."""
    ckpt = workflow.checkpoint
    attach_target = (ckpt.staged_inner_session or workflow.config.attach_inner or "").strip()
    if (
        not workflow.exploration_pool.is_empty()
        or ckpt.active_inner_session
        or ckpt.managed_inner_sessions
        or ckpt.pending_closeout_due
        or workflow.task.current_task is None
    ):
        return None
    if attach_target:
        workflow.inner_bootstrap_in_progress = True
        try:
            return await _adopt_existing_inner_zero_token(workflow, attach_target)
        finally:
            workflow.inner_bootstrap_in_progress = False
    if ckpt.auto_launch_inner_session is False or (
        ckpt.auto_launch_inner_session is None
        and not (
            ckpt.staged_inner_workflow or ckpt.staged_inner_roles or ckpt.staged_inner_task_file
        )
        and bool(workflow.reference_sessions)
    ):
        return None
    workflow.inner_bootstrap_in_progress = True
    try:
        harness = canonical_harness_name(
            workflow.config.harness or workflow.default_agent_config.harness
        )
        with suppress(OSError, ValueError, RuntimeError):
            if not await get_agent_runtime_class(harness).can_open_standby(
                model=workflow.config.entry_model, session_dir=workflow.session_directory
            ):
                return None
        output_root = workflow.session_directory.parent.resolve()
        bound: set[str] = set()
        with suppress(OSError, sqlite3.Error):
            bound = set(read_session_bindings())
        inner_name, suffix = f"{workflow.session_directory.name}-inner", 2
        while (output_root / inner_name).exists() or inner_name in bound:
            inner_name, suffix = f"{workflow.session_directory.name}-inner-{suffix}", suffix + 1
        inner_dir, ws0_dir = (output_root / inner_name).resolve(), None
        try:
            source_wf = (
                ckpt.staged_inner_workflow
                or workflow.resolve_live_coupled_inner_workflow_spec()
                or WorkflowConfig.LEGACY_SAVED_WORKFLOW_FALLBACK
            )
            seeded = await allocate_workflow_candidate(
                workflow,
                source_workflow=source_wf,
                actor_name="host-bootstrap",
                actor_model=workflow.config.entry_model,
            )
            ws0_dir = Path(str(seeded["workspace_path"])).resolve()
            staged = await stage_managed_inner_session_files(
                workflow,
                inner_name,
                candidate_id=BASELINE_ID,
                inner_task_file=ckpt.staged_inner_task_file,
                register_managed=False,
            )
            cmd = [
                sys.executable,
                "-m",
                "forersi",
                "run",
                "--detach",
                "--session",
                inner_name,
                *_inner_launch_tokens(workflow),
            ]
            if isinstance(dt := staged.get("inner_task_file"), str) and Path(dt).is_file():
                cmd.extend(["--task", dt])
            elif workflow.config.task and workflow.config.task.is_file():
                cmd.extend(["--task", str(workflow.config.task.resolve())])
            for spec in export_session_account_pool_specs(
                workflow.session_directory,
                fallback_specs=workflow.config.account_pools,
            ):
                cmd.extend(["--account-pool", spec])
            for spec in export_session_account_profile_specs(
                workflow.session_directory,
                fallback_specs=workflow.config.account_profiles,
                include_assignments=False,
            ):
                cmd.extend(["--account-profile", spec])
            live_cap = effective_account_concurrency_cap(workflow.session_directory)
            if live_cap != WorkflowConfig.DEFAULT_ACCOUNT_CONCURRENCY_CAP:
                cmd.extend(["--account-concurrency-cap", str(live_cap)])
            ok, _ = await run_detached_inner_cli(inner_dir, cmd, cwd=workflow.working_directory)
            if not ok:
                raise RuntimeError("Detached inner bootstrap did not reach RUNNING.")
        except Exception as error:
            logger.warning("Zero-token inner bootstrap fell back to SUPERVISE: {}", error)
            with suppress(Exception):
                term = await find_terminal_session(inner_name)
                await stop_workflow_and_terminal(
                    inner_name, output_root, term, best_effort=True, allow_relocated_record=True
                )
                if term is not None:
                    await run_terminal(["session", "delete", "--", inner_name], capture_output=True)
            with suppress(OSError, sqlite3.Error, ValueError, RuntimeError):
                unbind_session_storage(inner_name, output_root)
            if inner_dir.is_dir():
                remove_directory_tree(inner_dir, ignore_errors=True)
            if (
                workflow.exploration_pool.remove_unsettled_baseline(allow_settled_bootstrap=True)
                and ws0_dir
            ):
                remove_directory_tree(ws0_dir, ignore_errors=True)
            workflow.save_checkpoint()
            return None
        workflow.register_managed_inner_session(inner_name, make_active=True)
        workflow.record_candidate_inner_session(BASELINE_ID, inner_name, register_managed=True)
        ckpt.last_reviewed_issues_bytes = _inner_issues_bytes(inner_dir)
        workflow.save_checkpoint()
        workflow.publish_agent_states()
        await sync_workflow_sidebar_panes(workflow)
        return "sleep"
    finally:
        workflow.inner_bootstrap_in_progress = False
