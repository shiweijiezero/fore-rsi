# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Declarative 3-state `RSI_STATE_GRAPH` event-driven supervision loop with atomic rollback."""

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
    is_unprobed_draft_retirement,
)
from forersi.workflow_runtimes.exploration_pool.task import read_task_active_windows
from forersi.workflow_runtimes.exploration_pool.task_state import read_task_stop
from forersi.workflow_runtimes.handoffs.prompt_filters import format_human_metrics_summary
from forersi.workflow_runtimes.handoffs.turn_errors import (
    AgentQuotaExhaustedError,
    is_closed_runtime_turn_race,
)
from forersi.workflow_runtimes.loader import read_active_workflow_state
from forersi.workflow_runtimes.monitoring.budget_pacing import (
    ensure_inner_session_attachable,
    is_owned_by_outer_session,
    parent_outer_session_path,
)
from forersi.workflow_runtimes.monitoring.session_snapshot import (
    build_status_header,
    read_pool_items_safe,
    resolve_monitored_session_target,
)
from forersi.workflow_runtimes.monitoring.sidebar_panes import sync_workflow_sidebar_panes
from forersi.workflow_runtimes.standards import resolve_principle_paths
from forersi.workflow_runtimes.state_graph import StateGraph, StepSpec
from forersi.workflow_runtimes.types import WorkflowState

from .checkpoint import FirstLapHypothesis
from .tools import (
    CheckerAgent,
    SupervisionTurnDecision,
    SupervisorAgent,
    WorkflowCheckDecision,
    allocate_workflow_candidate,
    build_rollback_chain,
    cleanup_readonly_review_snapshot,
    commit_supervision_turn,
    normalize_candidate_id,
    observe_inner_session_state,
    provision_readonly_review_snapshot,
    read_inner_workflow_dir,
    resolve_inner_builtin_fallback,
    run_detached_inner_cli,
    same_workflow_dir,
    same_workflow_target,
    snapshot_inner_non_baseline_ids,
    stage_managed_inner_session_files,
    supervisor_principle_file_paths,
    switch_inner_session_workflow_atomic,
    validate_non_recursive_inner_session,
    validate_workflow_check,
)

if TYPE_CHECKING:
    from .workflow import RsiDefaultWorkflow

__all__ = [
    "RSI_STATE_GRAPH",
    "RsiStep",
    "run_supervision_subflow",
]

_EVENT_WAIT_TICK_SECONDS = 2.0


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
            "Sleep at 0 tokens until Watchdog escalation, clean post-switch vN sample batch, or inner fault/human input.",
            None,
            frozenset(),
            frozenset({RsiStep.SUPERVISE}),
        ),
        StepSpec(
            RsiStep.BLIND_CHECK,
            "Zero-history read-only blind Checker audit comparing isolated candidate snapshot against v0.",
            None,
            frozenset(),
            frozenset({RsiStep.SLEEP_MONITOR_INNER, RsiStep.SUPERVISE}),
        ),
    ),
    reset_origins=frozenset({RsiStep.SUPERVISE}),
)


def _enter_stage(workflow: RsiDefaultWorkflow, current: RsiStep, target: RsiStep) -> RsiStep:
    RSI_STATE_GRAPH.validate_transition(current, target)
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
    """Drive `RSI_STATE_GRAPH` with 0-token bootstrap/attach, pure event-driven sleep, and atomic rollback.

    Event-driven wakeup model (0 tokens while idle; zero fixed short timers):
        SLEEP_MONITOR_INNER
            +-- (1) Unified Watchdog escalates recurring cross-node workflow defects -> SUPERVISE
            +-- (2) Switched `vN/` accumulates a full batch of clean settled samples
            |       (`started_at_seconds >= switched_at_elapsed`)                     -> SUPERVISE
            +-- (3) Inner crash/stop/complete (observed via `workflow.json` +
                    `observe_workflow_state`) or explicit human intervention          -> SUPERVISE
                    (crashed live `vN/` auto-rolls back via `[prev, v0, builtin]` first)
    """
    bootstrap_mode = await _bootstrap_inner_zero_token(workflow)
    no_pending_interrupts = not workflow.has_pending_lead_wakeup()
    if bootstrap_mode == "sleep":
        workflow.save_checkpoint()
        state = RsiStep.SLEEP_MONITOR_INNER
    elif bootstrap_mode == "supervise":
        state = RsiStep.SUPERVISE
    elif (
        not workflow.exploration_pool.is_empty()
        and (
            workflow.has_live_running_inner_session() or workflow.is_in_inner_resume_grace_window()
        )
        and no_pending_interrupts
    ):
        state = RsiStep.SLEEP_MONITOR_INNER
    else:
        state = RsiStep.SUPERVISE

    wake_reasons: list[str] = []
    feedback: str | None = None
    last_pre_paused_alert: tuple[str, ...] | None = None
    if state == RsiStep.SUPERVISE:
        wake_reasons = _drain_wake_reasons(workflow, ("initial_supervision_entry",))

    while not (
        workflow.shutting_down or workflow.stop_requested.is_set() or workflow.task.should_stop
    ):
        rev = workflow.task.current_task
        assert rev is not None
        if state == RsiStep.SLEEP_MONITOR_INNER:
            if workflow.has_pending_lead_wakeup():
                workflow.operator_interrupt.clear()
                wake_reasons = _drain_wake_reasons(workflow, ("operator_steering",))
            else:
                (
                    wake_reasons,
                    rollback_note,
                    last_pre_paused_alert,
                ) = await _sleep_until_event_wakeup(
                    workflow,
                    last_pre_paused_alert=last_pre_paused_alert,
                )
                if (
                    workflow.shutting_down
                    or workflow.stop_requested.is_set()
                    or workflow.task.should_stop
                ):
                    return False
                feedback = _merge_feedback(feedback, rollback_note)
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
        active_wf_status, active_wf_effective_dir, active_wf_error = (
            await asyncio.to_thread(read_active_workflow_state, inner_dir)
            if inner_dir
            else (None, None, None)
        )
        inner_observed_state, _ = (
            await asyncio.to_thread(observe_inner_session_state, inner_dir)
            if inner_dir
            else (WorkflowState.UNKNOWN, None)
        )
        prompt_ctx: dict[str, Any] = {
            "revision": rev.revision_number,
            "task_file": rev.revision_file_path.resolve(),
            "output_directory": workflow.session_directory.parent.resolve(),
            "active_inner_session": workflow.checkpoint.active_inner_session,
            "inner_session_directory": inner_dir,
            "inner_observed_state": inner_observed_state.value if inner_dir else None,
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
            "active_workflow_status": active_wf_status,
            "active_workflow_effective_dir": active_wf_effective_dir,
            "active_workflow_error": active_wf_error,
            "managed_inner_sessions": workflow.checkpoint.managed_inner_sessions,
            "inner_launch_defaults": _inner_launch_defaults(workflow),
            "observing_candidate_id": workflow.checkpoint.observing_candidate_id,
            "wake_after_inner_events": workflow.checkpoint.wake_after_inner_events,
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
                build_status_header,
                inner_dir,
                include_private_eval=False,
                wake_reasons=wake_reasons,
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
        if decision.first_lap_hypothesis is not None:
            new_hyp = decision.first_lap_hypothesis
            prev_hyp = workflow.checkpoint.first_lap_hypothesis
            same_switched_dir = prev_hyp is not None and same_workflow_dir(
                prev_hyp.switched_workflow_dir, new_hyp.switched_workflow_dir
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
            if (
                not new_hyp.reviewed_sample_ids
                and same_switched_dir
                and prev_hyp is not None
                and prev_hyp.reviewed_sample_ids
            ):
                hyp_updates["reviewed_sample_ids"] = list(prev_hyp.reviewed_sample_ids)
            if hyp_updates:
                new_hyp = new_hyp.model_copy(update=hyp_updates)
            workflow.checkpoint.first_lap_hypothesis = new_hyp
        if decision.observing_candidate_id is not None:
            workflow.checkpoint.observing_candidate_id = normalize_candidate_id(
                decision.observing_candidate_id
            )
        concluded, state, feedback, wake_reasons = await _apply_decision(
            workflow, workspace_id, supervisor, decision, state
        )
        if concluded:
            return True
    return False


async def _rollback_live_candidate_workflow(
    workflow: RsiDefaultWorkflow,
    *,
    inner_dir: Path,
    disallowed_dir: Path,
    previous_hint: str | None = None,
) -> tuple[bool, str | None, str]:
    """Roll `inner_dir` back from `disallowed_dir` through `[prev, v0, builtin]` atomically."""
    base_dir = workflow.baseline_workspace_path()
    chain = await asyncio.to_thread(
        build_rollback_chain,
        inner_dir,
        disallowed_target=disallowed_dir,
        previous_hints=(previous_hint,),
        baseline_dir=base_dir,
        builtin_fallback=resolve_inner_builtin_fallback(workflow, inner_dir),
    )
    if not chain:
        return False, None, "No safe fallback target available in `[prev, v0, builtin]` chain."
    primary_target = chain[0]
    fallback_chain = chain[1:]
    base_resolved = base_dir.resolve() if base_dir is not None and base_dir.is_dir() else None
    next_prev = (
        base_resolved
        if (base_resolved is not None and not same_workflow_target(base_resolved, primary_target))
        else None
    )
    res = await switch_inner_session_workflow_atomic(
        inner_dir,
        target_workflow=primary_target,
        rollback_chain=fallback_chain,
        previous_workflow_dir=next_prev,
        action="rollback",
    )
    if res.ok or res.rolled_back:
        return True, res.active_target, ""
    return False, None, res.error


async def _rollback_observing_candidate_if_active(
    workflow: RsiDefaultWorkflow, candidate_id: str
) -> tuple[bool, str | None]:
    """Roll back live candidate via `[prev, v0, builtin]`; never clear `observing_candidate_id` on failure."""
    cid = normalize_candidate_id(candidate_id) or candidate_id
    hyp = workflow.checkpoint.first_lap_hypothesis
    inner_dir = _resolve_active_inner_dir(workflow)
    cand_dir: Path | None = None
    with suppress(FileNotFoundError):
        raw_ws = workflow.exploration_pool.get(cid).code_workspace_path
        if raw_ws:
            cand_dir = Path(raw_ws).resolve()
    current_dir = await asyncio.to_thread(read_inner_workflow_dir, inner_dir) if inner_dir else None
    active_wf_status = (
        (await asyncio.to_thread(read_active_workflow_state, inner_dir))[0] if inner_dir else None
    )
    is_live_in_inner = bool(
        cand_dir is not None
        and current_dir is not None
        and same_workflow_dir(current_dir, cand_dir)
    )
    is_observed = normalize_candidate_id(workflow.checkpoint.observing_candidate_id) == cid
    matches_hyp = bool(
        hyp is not None
        and cand_dir is not None
        and same_workflow_dir(hyp.switched_workflow_dir, cand_dir)
    )
    if not (is_live_in_inner or is_observed or matches_hyp):
        return True, None

    needs_inner_rollback = is_live_in_inner or (
        active_wf_status == "rollback_failed" and (is_observed or matches_hyp)
    )
    note: str | None = None
    if inner_dir is not None and needs_inner_rollback and cand_dir is not None:
        rb_ok, active_target, rb_err = await _rollback_live_candidate_workflow(
            workflow,
            inner_dir=inner_dir,
            disallowed_dir=cand_dir,
            previous_hint=hyp.previous_workflow_dir if hyp else None,
        )
        if not rb_ok:
            # Invariant: never clear `observing_candidate_id` or `first_lap_hypothesis` when
            # rollback fails so `live_protected_workspace_ids()` keeps protecting the live tree.
            return (
                False,
                f"Failed to auto-roll inner `{inner_dir.name}` back from `{cand_dir}`: {rb_err}",
            )
        note = f"Auto-rolled inner `{inner_dir.name}` back to `{active_target}`."

    if is_observed:
        workflow.checkpoint.observing_candidate_id = None
    if is_observed or matches_hyp or is_live_in_inner:
        workflow.checkpoint.first_lap_hypothesis = None
    workflow.save_checkpoint()
    return True, note


async def _apply_decision(
    workflow: RsiDefaultWorkflow,
    workspace_id: str,
    supervisor: SupervisorAgent,
    decision: SupervisionTurnDecision,
    state: RsiStep,
) -> tuple[bool, RsiStep, str | None, list[str]]:
    if decision.action == "observe":
        hyp = workflow.checkpoint.first_lap_hypothesis
        inner_dir = _resolve_active_inner_dir(workflow)
        if workflow.checkpoint.observing_candidate_id and hyp is not None and inner_dir is not None:
            seen_clean = await asyncio.to_thread(
                _settled_clean_candidate_sample_ids, inner_dir, hyp
            )
            merged_seen = sorted(set(hyp.reviewed_sample_ids) | set(seen_clean))
            if merged_seen != hyp.reviewed_sample_ids:
                workflow.checkpoint.first_lap_hypothesis = hyp.model_copy(
                    update={"reviewed_sample_ids": merged_seen}
                )
                workflow.save_checkpoint()
        await workflow.rotate_lead_if_needed(supervisor)
        return False, _enter_stage(workflow, state, RsiStep.SLEEP_MONITOR_INNER), None, []

    if decision.action == "retire_candidate":
        cid = (decision.candidate_id or supervisor.active_candidate_id or "").strip().lstrip("#")
        rb_ok = True
        rb_note: str | None = None
        if cid and cid != BASELINE_ID:
            rb_ok, rb_note = await _rollback_observing_candidate_if_active(workflow, cid)
            if not rb_ok:
                return (
                    False,
                    _enter_stage(workflow, state, RsiStep.SUPERVISE),
                    rb_note,
                    ["candidate_rollback_failed"],
                )
            from forersi.workflow_runtimes.exploration_pool import StaleNodeStateError

            with suppress(FileNotFoundError, StaleNodeStateError):
                retire_item = workflow.exploration_pool.get(cid)
                if retire_item.status in ACTIVE_EXPLORATION_STATUSES:
                    workflow.exploration_pool.transition_status(
                        cid,
                        expected_status=retire_item.status,
                        expected_row_version=retire_item.row_version,
                        next_status="retired",
                        updates={
                            "branch_stop_reason": decision.analysis_summary
                            or "Retired by Supervisor",
                            "analysis_summary": decision.analysis_summary,
                        },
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

    from forersi.workflow_runtimes.exploration_pool import (
        ExplorationItemStatus,
        StaleNodeStateError,
    )

    cid = (
        decision.candidate_id
        or supervisor.active_candidate_id
        or workflow.checkpoint.observing_candidate_id
        or ""
    ).strip().lstrip("#") or None
    if cid is not None and decision.candidate_id != cid:
        decision = decision.model_copy(update={"candidate_id": cid})
    prior_status: ExplorationItemStatus | None = None
    if cid:
        with suppress(FileNotFoundError, StaleNodeStateError):
            if (
                cand := workflow.exploration_pool.get(cid)
            ).status in ACTIVE_EXPLORATION_STATUSES and cand.status != "pending_confirmation":
                prior_status = cand.status
                workflow.exploration_pool.transition_status(
                    cid,
                    expected_status=cand.status,
                    expected_row_version=cand.row_version,
                    next_status="pending_confirmation",
                )

    workflow.checkpoint.blind_check_candidate_id = cid or BASELINE_ID
    _enter_stage(workflow, state, RsiStep.BLIND_CHECK)
    supervisor.awaiting_blind_check, supervisor.blind_check_candidate_id = True, cid or BASELINE_ID
    workflow.publish_agent_states()
    try:
        checker, verdict = await _run_blind_checker(workflow, workspace_id, decision)
    except BaseException:
        if cid and prior_status is not None:
            with suppress(FileNotFoundError, StaleNodeStateError):
                live_err = workflow.exploration_pool.get(cid)
                if live_err.status == "pending_confirmation":
                    workflow.exploration_pool.transition_status(
                        cid,
                        expected_status="pending_confirmation",
                        expected_row_version=live_err.row_version,
                        next_status=prior_status,
                    )
        raise
    finally:
        workflow.checkpoint.blind_check_candidate_id = None
        workflow.save_checkpoint()
        supervisor.awaiting_blind_check, supervisor.blind_check_candidate_id = False, None
        workflow.publish_agent_states()

    if verdict.approved:
        if cid is not None and workflow.checkpoint.observing_candidate_id == cid:
            workflow.checkpoint.observing_candidate_id = None
            workflow.checkpoint.first_lap_hypothesis = None
        if cid and cid != BASELINE_ID:
            with suppress(FileNotFoundError, StaleNodeStateError):
                item = workflow.exploration_pool.get(cid)
                if item.status == "pending_confirmation":
                    workflow.exploration_pool.transition_status(
                        cid,
                        expected_status="pending_confirmation",
                        expected_row_version=item.row_version,
                        next_status="mature",
                        updates={
                            "analysis_summary": decision.analysis_summary or item.analysis_summary,
                            "checker_conclusion": verdict.reason,
                            "experiment_summary": decision.experiment_summary
                            or item.experiment_summary,
                            "measurements": decision.measurements or item.measurements,
                            "checker_name": checker.get_full_name(),
                            "checker_model": checker.agent_runtime.agent_config.model,
                        },
                    )
        supervisor.active_candidate_id = None
        if (
            verdict.confirmed_stop_condition
            or decision.finalize_session
            or decision.action == "finish"
        ):
            await workflow.await_coordinator_closeout_verdict(
                candidate_id=cid,
                stop_condition=verdict.confirmed_stop_condition
                or decision.confirmed_stop_condition,
                evidence=verdict.reason,
                summary=f"Blind Checker approved closeout on #{cid or '0'}: {verdict.reason}",
            )
            workflow.checkpoint.current_stage = None
            workflow.save_checkpoint()
            return True, RsiStep.BLIND_CHECK, None, []
        await workflow.rotate_lead_if_needed(supervisor)
        return (
            False,
            _enter_stage(workflow, RsiStep.BLIND_CHECK, RsiStep.SLEEP_MONITOR_INNER),
            None,
            [],
        )

    rb_note: str | None = None
    rb_ok = True
    if cid and cid != BASELINE_ID and verdict.rejection_kind == "premise_or_bloat":
        rb_ok, rb_note = await _rollback_observing_candidate_if_active(workflow, cid)
        if rb_ok:
            with suppress(FileNotFoundError, StaleNodeStateError):
                rej_item = workflow.exploration_pool.get(cid)
                if rej_item.status in ACTIVE_EXPLORATION_STATUSES:
                    workflow.exploration_pool.transition_status(
                        cid,
                        expected_status=rej_item.status,
                        expected_row_version=rej_item.row_version,
                        next_status="retired",
                        updates={
                            "checker_conclusion": verdict.reason,
                            "branch_stop_reason": f"Blind Checker rejected (premise/bloat): {verdict.reason}",
                            "checker_name": checker.get_full_name(),
                            "checker_model": checker.agent_runtime.agent_config.model,
                        },
                    )
            supervisor.active_candidate_id = None
        elif prior_status is not None:
            with suppress(FileNotFoundError, StaleNodeStateError):
                live_rb = workflow.exploration_pool.get(cid)
                if live_rb.status == "pending_confirmation":
                    workflow.exploration_pool.transition_status(
                        cid,
                        expected_status="pending_confirmation",
                        expected_row_version=live_rb.row_version,
                        next_status=prior_status,
                    )
    elif cid and prior_status is not None:
        with suppress(FileNotFoundError, StaleNodeStateError):
            live_back = workflow.exploration_pool.get(cid)
            if live_back.status == "pending_confirmation":
                workflow.exploration_pool.transition_status(
                    cid,
                    expected_status="pending_confirmation",
                    expected_row_version=live_back.row_version,
                    next_status=prior_status,
                )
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
    wake_list = (
        ["checker_rework_requested", "candidate_rollback_failed"]
        if not rb_ok
        else ["checker_rework_requested"]
    )
    return (
        False,
        _enter_stage(workflow, RsiStep.BLIND_CHECK, RsiStep.SUPERVISE),
        reject_msg,
        wake_list,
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
    """Run zero-history read-only blind `Checker` against an isolated immutable snapshot."""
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
        await asyncio.to_thread(
            build_status_header,
            inner_dir,
            include_spend=False,
            include_private_eval=False,
        )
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
    snapshot = await asyncio.to_thread(
        provision_readonly_review_snapshot,
        workflow,
        candidate_id=cid,
        candidate_dir=cand_dir,
        baseline_dir=base_dir,
    )

    async def invoke(checker: CheckerAgent) -> WorkflowCheckDecision:
        checker.clear_pending_inbox(preserve_oversight=True)
        await checker.reset_conversation()
        checker.clear_pending_inbox(preserve_oversight=True)
        checker.active_candidate_id = cid or BASELINE_ID
        checker.active_review_snapshot_dir = snapshot.root_dir
        checker.sync_accessible_directories()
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
                    "candidate_review_dir": snapshot.candidate_dir,
                    "baseline_path": snapshot.baseline_dir,
                    "operator_intent_path": snapshot.operator_intent_path
                    or operator_intent_file_path(workflow.session_directory),
                    "principle_paths": resolve_principle_paths(("code_review", "code_style")),
                    "active_inner_session": workflow.checkpoint.active_inner_session,
                    "inner_session_directory": inner_dir,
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
                    validate_workflow_check,
                    workflow,
                    item,
                    audit_candidate_dir=cand_dir,
                    audit_snapshot_dir=snapshot.candidate_dir,
                    baseline_snapshot_dir=snapshot.baseline_dir,
                    baseline_dir=base_dir,
                    inner_session_dir=inner_dir,
                ),
                retry_prompt=f"Call `{WorkflowCheckDecision.tool_name}` directly now.",
            )
        finally:
            checker.active_candidate_id = None
            checker.active_review_snapshot_dir = None
            checker.sync_accessible_directories()
            workflow.publish_agent_states()

    try:
        return await workflow.run_resilient_checker_turn(workspace_id, invoke)
    finally:
        await asyncio.to_thread(cleanup_readonly_review_snapshot, snapshot.root_dir)


def _read_inner_elapsed_seconds(inner_dir: Path | None) -> float | None:
    """Read the managed inner session's active `elapsed_seconds` clock from `elapsed.json`."""
    if inner_dir is None or not inner_dir.is_dir():
        return None
    with suppress(OSError, ValueError, RuntimeError):
        raw, _ = read_task_active_windows(inner_dir)
        if raw is not None:
            return max(0.0, float(raw))
    return None


def _settled_clean_candidate_sample_ids(
    inner_dir: Path | None,
    hypothesis: FirstLapHypothesis | None,
) -> frozenset[str]:
    """Return settled non-baseline inner node IDs genuinely born under `vN/` (`started_at >= switched_at`)."""
    if (
        inner_dir is None
        or hypothesis is None
        or not (inner_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME).is_file()
    ):
        return frozenset()
    pre_switch = frozenset(hypothesis.pre_switch_node_ids)
    switched_at = float(hypothesis.switched_at_elapsed)
    items = read_pool_items_safe(inner_dir)
    return frozenset(
        it.exploration_id
        for it in items
        if it.exploration_id
        and it.exploration_id != BASELINE_ID
        and it.exploration_id not in pre_switch
        and it.reused_from is None
        and it.status in SETTLED_EXPLORATION_STATUSES
        and not is_unprobed_draft_retirement(it)
        and it.started_at_seconds is not None
        and float(it.started_at_seconds) >= switched_at
    )


async def _sleep_until_event_wakeup(
    workflow: RsiDefaultWorkflow,
    *,
    last_pre_paused_alert: tuple[str, ...] | None = None,
) -> tuple[list[str], str | None, tuple[str, ...] | None]:
    """Sleep at 0 tokens waking strictly on Watchdog escalation, clean `vN/` batch, or inner fault/human input."""
    workflow.checkpoint.current_stage = RsiStep.SLEEP_MONITOR_INNER.value
    workflow.save_checkpoint()
    workflow.operator_interrupt.clear()
    workflow.publish_agent_states()
    await sync_workflow_sidebar_panes(workflow)

    wave_target = max(1, int(workflow.checkpoint.wake_after_inner_events))
    initial_inner = _resolve_active_inner_dir(workflow)
    was_running = (
        (await asyncio.to_thread(observe_inner_session_state, initial_inner))[0]
        == WorkflowState.RUNNING
        if initial_inner is not None
        else False
    )
    if was_running:
        last_pre_paused_alert = None

    while not (
        workflow.shutting_down or workflow.stop_requested.is_set() or workflow.task.should_stop
    ):
        await workflow.refresh_combined_budget_usage_async()
        if workflow.shutting_down or workflow.stop_requested.is_set() or workflow.task.should_stop:
            return [], None, last_pre_paused_alert

        # Event (1) Watchdog escalation & Event (3b) explicit human / Coordinator intervention.
        if workflow.operator_interrupt.is_set() or workflow.has_pending_lead_wakeup():
            workflow.operator_interrupt.clear()
            return (
                _drain_wake_reasons(workflow, ("operator_steering",)),
                None,
                last_pre_paused_alert,
            )

        inner_dir = _resolve_active_inner_dir(workflow)
        if inner_dir is not None:
            # Event (3a) inner session state observed strictly via `workflow.json` + `observe_workflow_state`.
            inner_state, inner_rec = await asyncio.to_thread(observe_inner_session_state, inner_dir)
            stop_reason = (
                str(inner_rec.get("stop_reason") or "").strip()
                if isinstance(inner_rec, dict)
                else ""
            )
            hyp = workflow.checkpoint.first_lap_hypothesis
            crashed_switched_dir: Path | None = None
            crashed_prev_hint: str | None = None
            if (
                inner_state in (WorkflowState.FAILED, WorkflowState.INTERRUPTED)
                and not (
                    workflow.is_in_inner_resume_grace_window()
                    and inner_state == WorkflowState.INTERRUPTED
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
                        if base_dir is None or not same_workflow_dir(live_wf_resolved, base_dir):
                            for item in workflow.exploration_pool.list():
                                if (
                                    item.exploration_id != BASELINE_ID
                                    and item.status in ACTIVE_EXPLORATION_STATUSES
                                    and item.code_workspace_path
                                    and same_workflow_dir(
                                        item.code_workspace_path, live_wf_resolved
                                    )
                                ):
                                    crashed_switched_dir = live_wf_resolved
                                    break
            suppress_pre_paused = False
            if crashed_switched_dir is not None:
                rb_alert_key = (
                    str(inner_dir),
                    str(crashed_switched_dir),
                    inner_state.value,
                )
                active_wf_status, _, active_wf_err = await asyncio.to_thread(
                    read_active_workflow_state, inner_dir
                )
                if last_pre_paused_alert == rb_alert_key:
                    suppress_pre_paused = True
                elif active_wf_status == "rollback_failed":
                    return (
                        ["switched_workflow_crash_rollback_failed"],
                        f"Switched workflow `{crashed_switched_dir}` remains in `rollback_failed` "
                        f"({active_wf_err or stop_reason or inner_state.value}); waiting for "
                        f"operator, Watchdog, or inner recovery.",
                        rb_alert_key,
                    )
                else:
                    rb_ok, active_target, rb_err = await _rollback_live_candidate_workflow(
                        workflow,
                        inner_dir=inner_dir,
                        disallowed_dir=crashed_switched_dir,
                        previous_hint=crashed_prev_hint,
                    )
                    if rb_ok:
                        workflow.checkpoint.observing_candidate_id = None
                        workflow.checkpoint.first_lap_hypothesis = None
                        workflow.save_checkpoint()
                        return (
                            ["switched_workflow_crashed_rolled_back"],
                            f"Switched workflow `{crashed_switched_dir}` crashed "
                            f"({stop_reason or inner_state.value}) and rolled back to `{active_target}`.",
                            None,
                        )
                    # Preserve `observing_candidate_id` / `first_lap_hypothesis` and suppress repeat
                    # 3-tier rollback retries until Watchdog/operator intervenes or inner recovers.
                    workflow.save_checkpoint()
                    return (
                        ["switched_workflow_crash_rollback_failed"],
                        f"Switched workflow `{crashed_switched_dir}` crashed "
                        f"({stop_reason or inner_state.value}) and rollback failed: {rb_err}",
                        rb_alert_key,
                    )

            if was_running and inner_state != WorkflowState.RUNNING:
                return (
                    [f"inner_session_{inner_state.value}"],
                    None,
                    (str(inner_dir), inner_state.value),
                )
            if inner_state == WorkflowState.RUNNING:
                was_running = True
                last_pre_paused_alert = None
                workflow.clear_inner_resume_grace_window()
            elif not was_running and inner_state == WorkflowState.COMPLETED:
                alert_key = (str(inner_dir), inner_state.value)
                if alert_key != last_pre_paused_alert:
                    return ["inner_session_completed"], None, alert_key
            elif (
                not was_running
                and not suppress_pre_paused
                and inner_state
                in (WorkflowState.STOPPED, WorkflowState.INTERRUPTED, WorkflowState.FAILED)
                and not (
                    workflow.is_in_inner_resume_grace_window()
                    and inner_state in (WorkflowState.STOPPED, WorkflowState.INTERRUPTED)
                )
                and await asyncio.to_thread(read_task_stop, inner_dir) is None
            ):
                alert_key = (str(inner_dir), inner_state.value)
                if alert_key != last_pre_paused_alert:
                    return [f"inner_session_pre_{inner_state.value}"], None, alert_key

            # Event (2) switched candidate `vN/` accumulated a full clean batch of post-switch samples.
            active_hyp = workflow.checkpoint.first_lap_hypothesis
            if workflow.checkpoint.observing_candidate_id and active_hyp is not None:
                clean_samples = await asyncio.to_thread(
                    _settled_clean_candidate_sample_ids, inner_dir, active_hyp
                )
                unreviewed_samples = clean_samples - frozenset(active_hyp.reviewed_sample_ids)
                if len(unreviewed_samples) >= wave_target:
                    return (
                        [f"candidate_wave_settled(+{len(unreviewed_samples)})"],
                        None,
                        last_pre_paused_alert,
                    )

        with suppress(TimeoutError):
            await asyncio.wait_for(
                workflow.operator_interrupt.wait(),
                timeout=_EVENT_WAIT_TICK_SECONDS,
            )
    return [], None, last_pre_paused_alert


def _resolve_active_inner_dir(workflow: RsiDefaultWorkflow) -> Path | None:
    if not workflow.checkpoint.active_inner_session:
        return None
    with suppress(OSError, ValueError):
        target = resolve_monitored_session_target(
            workflow.session_directory.parent.resolve(), workflow.checkpoint.active_inner_session
        )[2].resolve()
        if (
            target.is_dir()
            and target != workflow.session_directory.resolve()
            and target not in workflow.reference_session_directories()
            and is_owned_by_outer_session(target, workflow.session_directory)
        ):
            return target
    return None


def _drain_wake_reasons(workflow: RsiDefaultWorkflow, base: Sequence[str]) -> list[str]:
    queued = workflow.drain_lead_wake_reasons()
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
        inner_state, inner_rec = observe_inner_session_state(inner_dir)
        saved_spec = str((inner_rec or {}).get("workflow_spec") or "").strip() or None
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
            current_wf_dir is None or not same_workflow_dir(current_wf_dir, ws0_dir)
        ):
            rollback_chain = await asyncio.to_thread(
                build_rollback_chain,
                inner_dir,
                disallowed_target=ws0_dir,
                previous_hints=(current_wf_dir,),
                baseline_dir=ws0_dir,
                builtin_fallback=resolve_inner_builtin_fallback(workflow, inner_dir),
            )
            switch_res = await switch_inner_session_workflow_atomic(
                inner_dir,
                target_workflow=ws0_dir,
                rollback_chain=rollback_chain,
                previous_workflow_dir=Path(current_wf_dir) if current_wf_dir else None,
                action="switch",
            )
            if not switch_res.ok:
                logger.warning(
                    "Attached inner session `{}` kept its existing workflow after switch error: {}",
                    inner_dir.name,
                    switch_res.error,
                )
        elif inner_state != WorkflowState.RUNNING:
            await workflow.resume_paused_managed_inner_sessions()

        has_midrun_history = (await asyncio.to_thread(_inner_exploration_count, inner_dir)) >= 1
        if has_midrun_history:
            workflow.enqueue_lead_wake_reason("attached_existing_inner_session")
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
        workflow.save_checkpoint()
        workflow.publish_agent_states()
        await sync_workflow_sidebar_panes(workflow)
        return "sleep"
    finally:
        workflow.inner_bootstrap_in_progress = False
