# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Declarative `RSI_STATE_GRAPH` evolution loop with `Zero-Prose Telemetry Header` and zero `settled==0` lock."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Sequence
from contextlib import suppress
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any

from forersi.config import WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes.base_agent import (
    AgentKickedTurnError,
    AgentQuotaExhaustedError,
    ExpectedToolCalls,
)
from forersi.workflow_runtimes.exploration_pool import (
    EXPLORATION_DB_FILENAME,
    EXPLORATIONS_DIR_NAME,
    ExplorationPool,
)
from forersi.workflow_runtimes.quota_recovery import is_quota_auto_resume_enabled
from forersi.workflow_runtimes.session_monitor import (
    build_monitored_session_context,
    resolve_monitored_session_target,
)
from forersi.workflow_runtimes.state_graph import StateGraph, StepSpec
from forersi.workflow_runtimes.task_pool_workflow import (
    append_decision_ledger_entry,
    decision_ledger_file_path,
    operator_intent_file_path,
)
from forersi.workflow_runtimes.task_state import TaskStop
from forersi.workflow_runtimes.telemetry_header import build_zero_prose_telemetry_header
from forersi.workflow_runtimes.turn1_briefing import (
    TURN1_DISK_VERIFICATION_CONTRACT,
    DeadEndAutopsy,
    KickDirective,
    Turn1Briefing,
    VerifiedFact,
)
from forersi.workflow_runtimes.working_register import append_working_register_reminder
from forersi.workflows.principles import resolve_principle_paths
from forersi.workflows.rsi.change_ledger import compute_directory_overlay_ledger

from .checkpoint import FirstLapHypothesis
from .tools import (
    CheckerAgent,
    SupervisionTurnDecision,
    SupervisorAgent,
    WorkflowCheckDecision,
)

if TYPE_CHECKING:
    from .workflow import RsiDefaultWorkflow

__all__ = [
    "RSI_STATE_GRAPH",
    "RsiStep",
    "compute_first_lap_slot_summary",
    "run_supervision_subflow",
]


class RsiStep(StrEnum):
    """Explicit small-step cognitive states for Workflow-layer `RsiDefaultWorkflow`."""

    BOOTSTRAP_BASELINE = "bootstrap_baseline"
    SLEEP_MONITOR_INNER = "sleep_monitor_inner"
    DIAGNOSE_INNER = "diagnose_inner"
    EVOLVE_OR_OBSERVE = "evolve_or_observe"
    BLIND_CHECK = "blind_check"


RSI_STATE_GRAPH: StateGraph[RsiStep] = StateGraph(
    "rsi-default/supervisor",
    (
        StepSpec(
            state=RsiStep.BOOTSTRAP_BASELINE,
            purpose="Register #0 workflow baseline and attach or launch the monitored inner task session.",
            template="supervisor/supervise.j2",
            exit_tools=frozenset({"submit_supervision_turn"}),
            allowed_next=frozenset({RsiStep.SLEEP_MONITOR_INNER, RsiStep.BLIND_CHECK}),
        ),
        StepSpec(
            state=RsiStep.SLEEP_MONITOR_INNER,
            purpose="Sleep at 0 LLM tokens until SessionMonitor or InFlightPulseMonitor fires an inner inflection or anomaly.",
            template=None,
            exit_tools=frozenset(),
            allowed_next=frozenset({RsiStep.DIAGNOSE_INNER}),
        ),
        StepSpec(
            state=RsiStep.DIAGNOSE_INNER,
            purpose="Inspect Zero-Prose Telemetry Header and raw inner SQLite/transcripts to scope single-mechanism workflow evolution.",
            template="supervisor/inspect_and_diagnose.j2",
            exit_tools=frozenset({"submit_evidence_and_dynamics_review"}),
            allowed_next=frozenset({RsiStep.EVOLVE_OR_OBSERVE}),
        ),
        StepSpec(
            state=RsiStep.EVOLVE_OR_OBSERVE,
            purpose="Observe healthy inner run or author delta-only workflow candidate and stage .workflow-switch.",
            template="supervisor/decide_turn.j2",
            exit_tools=frozenset({"submit_supervision_turn"}),
            allowed_next=frozenset(
                {
                    RsiStep.SLEEP_MONITOR_INNER,
                    RsiStep.DIAGNOSE_INNER,
                    RsiStep.BLIND_CHECK,
                }
            ),
        ),
        StepSpec(
            state=RsiStep.BLIND_CHECK,
            purpose="2-pass fresh cross-family blind Checker audit of candidate workflow craft and inner primary evidence.",
            template=None,
            exit_tools=frozenset(),
            allowed_next=frozenset({RsiStep.SLEEP_MONITOR_INNER, RsiStep.DIAGNOSE_INNER}),
        ),
    ),
    reset_origins=frozenset({RsiStep.DIAGNOSE_INNER}),
)


# ------------------------------------------------------------------
# Primary state-driven supervision loop and 2-pass blind Checker
# ------------------------------------------------------------------


async def run_supervision_subflow(workflow: RsiDefaultWorkflow, workspace_id: str) -> bool:
    """Drive `RsiDefaultWorkflow` across `RSI_STATE_GRAPH` with reactive inner pulse wakeups.

    Called by `RsiDefaultWorkflow.run_lead_subflow`. Returns `True` when a verified whole-task stop
    condition or explicit session finalization settles cleanly, and `False` on pause/shutdown.

    Supervision loop:
        BOOTSTRAP_BASELINE (register #0 workflow snapshot & bind inner session)
            --> SLEEP_MONITOR_INNER (0-token SessionMonitor / InFlightPulseMonitor wait)
                --> DIAGNOSE_INNER (Zero-Prose Telemetry Header -> submit_evidence_and_dynamics_review)
                    --> EVOLVE_OR_OBSERVE (create_workflow_candidate / switch_inner_workflow / observe)
                        +-- observe / retire_candidate --> SLEEP_MONITOR_INNER | DIAGNOSE_INNER
                        +-> promote_candidate / finish --> 2-pass BLIND_CHECK
                                                               +-- approved --> mature + graduation handoff
                                                               +-> rejected --> kick/rework -> DIAGNOSE_INNER
    """
    resolve_active_inner_dir(workflow)
    state = (
        RsiStep.BOOTSTRAP_BASELINE
        if workflow.exploration_pool.is_empty()
        else RsiStep.DIAGNOSE_INNER
    )
    wake_reasons: list[str] = ["initial_supervision_entry"]
    feedback: str | None = workflow.checkpoint.pending_feedback
    workflow.checkpoint.pending_feedback = None

    while (
        not workflow.shutting_down
        and not workflow.stop_requested.is_set()
        and not workflow.task.should_stop
    ):
        rev = workflow.task.current_task
        assert rev is not None

        if state == RsiStep.SLEEP_MONITOR_INNER:
            workflow.operator_interrupt.clear()
            _, reasons = await workflow.inner_monitor.wait_for_wakeup(
                workflow.checkpoint.active_inner_session,
                extra_session_refs=workflow.checkpoint.managed_inner_sessions,
                timeout_seconds=float(max(10, workflow.checkpoint.next_check_after_seconds)),
                wake_after_events=max(1, workflow.checkpoint.wake_after_inner_events),
                wake_on_inflight_pulses=True,
                interrupt_event=workflow.operator_interrupt,
                on_poll=workflow.refresh_combined_budget_usage,
            )
            if (
                workflow.shutting_down
                or workflow.stop_requested.is_set()
                or workflow.task.should_stop
            ):
                return False
            wake_reasons = reasons
            feedback = workflow.checkpoint.pending_feedback
            workflow.checkpoint.pending_feedback = None
            RSI_STATE_GRAPH.validate_transition(state, RsiStep.DIAGNOSE_INNER)
            state = RsiStep.DIAGNOSE_INNER
            continue

        supervisor = await workflow.ensure_supervisor_member(workspace_id)
        inner_dir = resolve_active_inner_dir(workflow)
        pulses = (
            await workflow.inner_monitor.sample_inflight_pulses_async(
                workflow.checkpoint.active_inner_session
            )
            if workflow.checkpoint.active_inner_session
            else ()
        )
        first_lap_summary = compute_first_lap_slot_summary(
            inner_dir, workflow.checkpoint.first_lap_hypothesis
        )
        rsi_principle_paths = [
            operator_intent_file_path(workflow.session_directory),
            *resolve_principle_paths(("oversight", "eval", "code_style")),
        ]
        inner_header = (
            build_zero_prose_telemetry_header(
                inner_dir,
                pulses=pulses,
                wake_reasons=wake_reasons,
                first_lap_summary=first_lap_summary,
                principle_reanchor_paths=[str(p) for p in rsi_principle_paths],
            )
            if inner_dir is not None
            else "## Zero-Prose Physical Telemetry Header\n- No active inner session bound yet."
        )
        user_hdr = workflow.render_role_prompt(
            "common/user.j2",
            {
                "viewer_workgroup": supervisor.workgroup.workgroup_name,
                "viewer_member": supervisor.get_full_name(),
            },
        )
        output_root = workflow.session_directory.parent.resolve()
        inner_snap = (
            await workflow.inner_monitor.snapshot_async(workflow.checkpoint.active_inner_session)
            if workflow.checkpoint.active_inner_session
            else None
        )
        inner_ctx = (
            build_monitored_session_context(output_root, str(inner_dir))
            or {"session_directory": str(inner_dir)}
            if inner_dir is not None
            else {}
        )
        intent_path = operator_intent_file_path(workflow.session_directory)
        common_ctx: dict[str, Any] = {
            "revision": rev.revision_number,
            "task_file": rev.revision_file_path.resolve(),
            "output_directory": output_root,
            "active_inner_session": workflow.checkpoint.active_inner_session,
            "managed_inner_sessions": workflow.checkpoint.managed_inner_sessions,
            "auto_resume_on_quota_reset": bool(
                workflow.config.auto_resume_on_quota_reset
                or is_quota_auto_resume_enabled(workflow.session_directory)
            ),
            "observing_candidate_id": workflow.checkpoint.observing_candidate_id,
            "first_lap_hypothesis": first_lap_summary,
            "principle_reanchor_due": (
                supervisor.observed_compaction_events > 0
                or workflow.checkpoint.supervisor_review_number >= 2
            ),
            "principle_reanchor_paths": rsi_principle_paths,
            "wake_reasons": wake_reasons,
            "feedback": feedback,
            "pool_items": workflow.exploration_pool.list(),
            "spend_telemetry": workflow.combined_spend_telemetry(),
            "budget_status": workflow.combined_spend_telemetry(),
            "workspaces_directory": workflow.workspaces_directory.resolve(),
            "stop_conditions": list(rev.task_submission.constraints.stop_conditions),
            "inner_snapshot": inner_snap.to_dict() if inner_snap is not None else None,
            "inner_context": inner_ctx,
            "coordinator_transcript_paths": (
                list(raw_coord_tx)
                if isinstance(
                    raw_coord_tx := inner_ctx.get("coordinator_transcript_paths"),
                    list,
                )
                else []
            ),
            "operator_intent_path": intent_path,
            "operator_intent_exists": intent_path.is_file(),
            "decision_ledger_path": decision_ledger_file_path(workflow.session_directory),
        }

        try:
            reanchor_due = bool(common_ctx["principle_reanchor_due"])
            if state == RsiStep.BOOTSTRAP_BASELINE:
                supervisor.pending_turn_decision = None
                body = workflow.render_role_prompt(
                    "supervisor/supervise.j2",
                    {
                        **common_ctx,
                        "create_tool": "create_workflow_candidate",
                        "tool": "submit_supervision_turn",
                    },
                )
                await supervisor.request_submission(
                    append_rsi_working_register(
                        merge_prompts([user_hdr, inner_header, body]),
                        workflow=workflow,
                        supervisor=supervisor,
                        step_label=RsiStep.BOOTSTRAP_BASELINE.value,
                        inner_dir=inner_dir,
                        wake_reasons=wake_reasons,
                        first_lap_summary=first_lap_summary,
                        principle_reanchor_due=reanchor_due,
                        feedback=feedback,
                    ),
                    RSI_STATE_GRAPH.get(RsiStep.BOOTSTRAP_BASELINE).expected_tool_calls(),
                    retry_prompt="Register `#0` via `create_workflow_candidate` and call `submit_supervision_turn`.",
                )
                decision = supervisor.pending_turn_decision
                assert decision is not None
            else:
                # Stage 1: DIAGNOSE_INNER
                supervisor.current_review = None
                s1_body = workflow.render_role_prompt(
                    "supervisor/inspect_and_diagnose.j2",
                    {
                        **common_ctx,
                        "step_tool": "submit_evidence_and_dynamics_review",
                    },
                )
                await supervisor.request_submission(
                    append_rsi_working_register(
                        merge_prompts([user_hdr, inner_header, s1_body]),
                        workflow=workflow,
                        supervisor=supervisor,
                        step_label=RsiStep.DIAGNOSE_INNER.value,
                        inner_dir=inner_dir,
                        wake_reasons=wake_reasons,
                        first_lap_summary=first_lap_summary,
                        principle_reanchor_due=reanchor_due,
                        feedback=feedback,
                    ),
                    RSI_STATE_GRAPH.get(RsiStep.DIAGNOSE_INNER).expected_tool_calls(),
                    retry_prompt="Call `submit_evidence_and_dynamics_review` now.",
                )
                RSI_STATE_GRAPH.validate_transition(
                    RsiStep.DIAGNOSE_INNER, RsiStep.EVOLVE_OR_OBSERVE
                )
                state = RsiStep.EVOLVE_OR_OBSERVE

                # Stage 2: EVOLVE_OR_OBSERVE
                supervisor.pending_turn_decision = None
                s2_body = workflow.render_role_prompt(
                    "supervisor/decide_turn.j2",
                    {
                        **common_ctx,
                        "review": supervisor.current_review,
                        "step1_review": supervisor.current_review,
                        "review_path": workflow.shared_directory / "latest_rsi_review.md",
                        "requires_workflow_change": bool(
                            supervisor.current_review
                            and supervisor.current_review.requires_workflow_change
                        ),
                        "create_tool": "create_workflow_candidate",
                        "tool": "submit_supervision_turn",
                    },
                )
                await supervisor.request_submission(
                    append_rsi_working_register(
                        s2_body,
                        workflow=workflow,
                        supervisor=supervisor,
                        step_label=RsiStep.EVOLVE_OR_OBSERVE.value,
                        inner_dir=inner_dir,
                        wake_reasons=wake_reasons,
                        first_lap_summary=first_lap_summary,
                        principle_reanchor_due=reanchor_due,
                        feedback=feedback,
                    ),
                    ExpectedToolCalls(
                        step="evolve_or_observe",
                        tools=frozenset({"submit_supervision_turn"}),
                    ),
                    retry_prompt="Call `submit_supervision_turn` now.",
                )
                decision = supervisor.pending_turn_decision
                assert decision is not None
        except AgentKickedTurnError:
            state = (
                RsiStep.BOOTSTRAP_BASELINE
                if workflow.exploration_pool.is_empty()
                else RsiStep.DIAGNOSE_INNER
            )
            wake_reasons = ["supervisor_kicked_respawn"]
            workflow.save_checkpoint()
            continue
        except AgentQuotaExhaustedError as quota_error:
            if await workflow.failover_exhausted_agent(
                quota_error,
                required_roles=(SupervisorAgent,),
            ):
                state = (
                    RsiStep.BOOTSTRAP_BASELINE
                    if workflow.exploration_pool.is_empty()
                    else RsiStep.DIAGNOSE_INNER
                )
                wake_reasons = ["quota_failover_retry"]
                workflow.save_checkpoint()
                continue
            raise

        workflow.checkpoint.next_check_after_seconds = decision.next_check_after_seconds
        workflow.checkpoint.wake_after_inner_events = decision.wake_after_inner_events
        if decision.first_lap_hypothesis is not None:
            workflow.checkpoint.first_lap_hypothesis = decision.first_lap_hypothesis
        active_hyp = workflow.checkpoint.first_lap_hypothesis
        if active_hyp is not None and decision.action == "observe":
            workflow.checkpoint.next_check_after_seconds = min(
                workflow.checkpoint.next_check_after_seconds,
                active_hyp.verification_horizon_sec,
            )
            workflow.checkpoint.wake_after_inner_events = min(
                workflow.checkpoint.wake_after_inner_events, 1
            )
        elif decision.action in ("retire_candidate", "promote_candidate", "finish"):
            workflow.checkpoint.first_lap_hypothesis = None
        if decision.observing_candidate_id is not None:
            workflow.checkpoint.observing_candidate_id = decision.observing_candidate_id

        if decision.action == "observe":
            feedback = None
            RSI_STATE_GRAPH.validate_transition(state, RsiStep.SLEEP_MONITOR_INNER)
            state = RsiStep.SLEEP_MONITOR_INNER
            workflow.save_checkpoint()
            await workflow.rotate_lead_if_needed(
                supervisor,
                allow_active_worktree_relay=True,
                relay_briefing=build_supervisor_observe_briefing(workflow, inner_dir=inner_dir),
            )
            continue

        if decision.action == "retire_candidate":
            cid = (
                (decision.candidate_id or supervisor.active_candidate_id or "").strip().lstrip("#")
            )
            if cid and cid != BASELINE_ID:
                workflow.exploration_pool.update(
                    cid,
                    status="retired",
                    branch_stop_reason=decision.analysis_summary or "Retired by Supervisor",
                    analysis_summary=decision.analysis_summary,
                )
            supervisor.active_candidate_id = None
            next_s = (
                RsiStep.DIAGNOSE_INNER
                if decision.continue_immediately
                else RsiStep.SLEEP_MONITOR_INNER
            )
            RSI_STATE_GRAPH.validate_transition(state, next_s)
            state = next_s
            workflow.save_checkpoint()
            await workflow.rotate_lead_if_needed(supervisor)
            continue

        # Stage: `promote_candidate` or `finish` -> 2-pass blind `Checker` verification.
        RSI_STATE_GRAPH.validate_transition(state, RsiStep.BLIND_CHECK)
        state = RsiStep.BLIND_CHECK
        checker, verdict = await run_blind_rsi_checker(workflow, workspace_id, decision)
        cid = decision.candidate_id

        if verdict.approved:
            if cid:
                cand_item = workflow.exploration_pool.get(cid)
                workflow.exploration_pool.update(
                    cid,
                    status="mature",
                    analysis_summary=decision.analysis_summary or verdict.reason,
                    experiment_summary=decision.experiment_summary,
                    measurements=decision.measurements or cand_item.measurements,
                    checker_name=checker.get_full_name(),
                    checker_model=checker.agent_runtime.agent_config.model,
                )
                append_decision_ledger_entry(
                    workflow.session_directory,
                    candidate_id=cid,
                    title=cand_item.name,
                    outcome="mature",
                    rationale=verdict.reason,
                )
            supervisor.active_candidate_id = None
            workflow.write_upstream_graduation_handoff()
            if verdict.confirmed_stop_condition:
                workflow.task.record_stop(
                    TaskStop(
                        cause="condition",
                        reason=verdict.confirmed_stop_condition,
                        revision_number=rev.revision_number,
                        evidence=verdict.reason,
                    )
                )
                workflow.save_checkpoint()
                return True
            if decision.finalize_session or decision.action == "finish":
                workflow.save_checkpoint()
                return True
            feedback = None
            RSI_STATE_GRAPH.validate_transition(RsiStep.BLIND_CHECK, RsiStep.SLEEP_MONITOR_INNER)
            state = RsiStep.SLEEP_MONITOR_INNER
            workflow.save_checkpoint()
            await workflow.rotate_lead_if_needed(supervisor)
            continue

        if cid and cid != BASELINE_ID and verdict.rejection_kind == "premise_or_bloat":
            cand_item = workflow.exploration_pool.get(cid)
            workflow.exploration_pool.update(
                cid,
                status="retired",
                branch_stop_reason=f"Blind RSI Checker rejected: {verdict.reason}",
                checker_name=checker.get_full_name(),
                checker_model=checker.agent_runtime.agent_config.model,
            )
            supervisor.active_candidate_id = None
            await supervisor.kick_and_respawn(
                KickDirective(
                    reason=f"RSI Checker Option-A rejection on #{cid}: {verdict.reason[:180]}",
                    sender=checker.get_full_name(),
                    briefing=Turn1Briefing(
                        kind="kick",
                        attribution_categories=("stochastic_worker_drift",),
                        clarified_stage_goal=(
                            "Diagnose inner primary evidence from a blank sheet and author a minimal, "
                            "task-agnostic delta-only workflow overlay."
                        ),
                        applicable_principles=(
                            "Store only delta files in candidate overlays with zero bloat or hardcoded task answers.",
                        ),
                        observed_defect_phenomena=(verdict.reason[:400],),
                        falsified_dead_ends=(
                            DeadEndAutopsy(
                                attempted_route=f"#{cid} ({cand_item.name})",
                                physical_falsification=verdict.reason,
                            ),
                        ),
                    ),
                )
            )
            feedback = None
        else:
            feedback = f"Blind RSI Checker requested fixes: {verdict.reason}"

        wake_reasons = ["checker_rework_requested"]
        RSI_STATE_GRAPH.validate_transition(RsiStep.BLIND_CHECK, RsiStep.DIAGNOSE_INNER)
        state = RsiStep.DIAGNOSE_INNER
    return False


async def run_blind_rsi_checker(
    workflow: RsiDefaultWorkflow,
    workspace_id: str,
    decision: SupervisionTurnDecision,
) -> tuple[CheckerAgent, WorkflowCheckDecision]:
    """Execute fresh-context 2-pass cross-family blind `Checker` verification."""
    rev = workflow.task.current_task
    assert rev is not None
    cid = decision.candidate_id
    candidate = workflow.exploration_pool.get(cid) if cid else None
    cand_dir = (
        Path(candidate.code_workspace_path).resolve()
        if (
            candidate
            and candidate.code_workspace_path
            and Path(candidate.code_workspace_path).is_dir()
        )
        else None
    )
    base_dir = workflow.baseline_workspace_path()
    ledger_headline = "Objective change ledger: session finish review"
    if cand_dir is not None and base_dir is not None and cand_dir != base_dir:
        ledger = compute_directory_overlay_ledger(
            cand_dir,
            base_dir,
            effective_j2_delta_bytes=None,
        )
        ledger_headline = ledger.format_headline()

    inner_dir = resolve_active_inner_dir(workflow)
    inner_header = (
        build_zero_prose_telemetry_header(inner_dir)
        if inner_dir is not None
        else "## Zero-Prose Physical Telemetry Header\n- No active inner session on disk."
    )
    output_root = workflow.session_directory.parent.resolve()
    inner_ctx = (
        build_monitored_session_context(output_root, str(inner_dir))
        or {"session_directory": str(inner_dir)}
        if inner_dir is not None
        else {}
    )

    async def invoke(checker: CheckerAgent) -> WorkflowCheckDecision:
        await checker.reset_conversation()
        checker.pending_pass1 = None
        checker.pending_pass2 = None
        checker.audit_candidate_dir = cand_dir

        p1_body = workflow.render_role_prompt(
            "checker/pass1_code_and_craft.j2",
            {
                "change_ledger_headline": ledger_headline,
                "revision": rev.revision_number,
                "task_file": rev.revision_file_path.resolve(),
                "is_finish": decision.action == "finish",
                "candidate": candidate,
                "baseline_path": base_dir,
                "operator_intent_path": operator_intent_file_path(workflow.session_directory),
                "decision_ledger_path": decision_ledger_file_path(workflow.session_directory),
                "principle_paths": resolve_principle_paths(
                    ("code_review", "code_style", "oversight")
                ),
                "pool_items": workflow.exploration_pool.list(),
                "step_tool": "submit_workflow_code_and_craft_audit",
            },
        )
        await checker.request_submission(
            p1_body,
            checker.pass1_tools,
            retry_prompt="Call `submit_workflow_code_and_craft_audit` now.",
        )

        p2_body = merge_prompts(
            [
                inner_header,
                workflow.render_role_prompt(
                    "checker/pass2_evidence_and_verdict.j2",
                    {
                        "revision": rev.revision_number,
                        "task_file": rev.revision_file_path.resolve(),
                        "is_finish": decision.action == "finish",
                        "candidate": candidate,
                        "pass1": checker.pending_pass1,
                        "active_inner_session": workflow.checkpoint.active_inner_session,
                        "output_directory": workflow.session_directory.parent.resolve(),
                        "managed_inner_sessions": workflow.checkpoint.managed_inner_sessions,
                        "candidate_inner_sessions": workflow.checkpoint.candidate_inner_sessions,
                        "spend_telemetry": workflow.combined_spend_telemetry(),
                        "inner_context": inner_ctx,
                        "stop_conditions": list(rev.task_submission.constraints.stop_conditions),
                        "confirmed_stop_condition": decision.confirmed_stop_condition,
                        "step_tool": "submit_workflow_check",
                        "tool": "submit_workflow_check",
                    },
                ),
            ]
        )
        await checker.request_submission(
            p2_body,
            checker.pass2_tools,
            retry_prompt="Call `submit_workflow_check` now.",
        )
        if checker.pending_pass2 is None:
            raise RuntimeError("RSI Checker did not call `submit_workflow_check`.")
        return checker.pending_pass2

    return await workflow.run_resilient_checker_turn(workspace_id, invoke)


# ------------------------------------------------------------------
# Read-only inner-session, first-lap telemetry, briefing, and register helpers
# ------------------------------------------------------------------


def compute_first_lap_slot_summary(
    inner_dir: Path | None,
    hypothesis: FirstLapHypothesis | None,
) -> dict[str, object] | None:
    """Summarize active vs legacy workflow slot transition counts for an active `FirstLapHypothesis`."""
    if hypothesis is None:
        return None
    active_dir = hypothesis.switched_workflow_dir.strip()
    on_active = 0
    on_legacy = 0
    if inner_dir is not None and inner_dir.is_dir():
        active_wf_file = inner_dir / WorkflowConfig.RUNTIME_DIR_NAME / "active_workflow.json"
        if active_wf_file.is_file():
            with suppress(OSError, json.JSONDecodeError):
                raw_aw = json.loads(active_wf_file.read_text(encoding="utf-8"))
                if isinstance(raw_aw, dict) and raw_aw.get("workflow_dir"):
                    active_dir = str(raw_aw["workflow_dir"]).strip() or active_dir
        items_by_id = {}
        db_file = inner_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
        if db_file.is_file():
            with suppress(OSError, ValueError, sqlite3.Error):
                items_by_id = {
                    it.exploration_id: it
                    for it in ExplorationPool(inner_dir, read_only=True).list()
                    if it.exploration_id
                }
        states_file = inner_dir / WorkflowConfig.RUNTIME_DIR_NAME / "agent_states.json"
        if states_file.is_file():
            with suppress(OSError, json.JSONDecodeError):
                raw_states = json.loads(states_file.read_text(encoding="utf-8"))
                members = raw_states.get("members") if isinstance(raw_states, dict) else None
                if isinstance(members, list):
                    for entry in members:
                        if not isinstance(entry, dict) or entry.get("role") != "Explorer":
                            continue
                        item_ids = entry.get("item_ids") or []
                        if not item_ids:
                            on_active += 1
                            continue
                        item = items_by_id.get(str(item_ids[0]))
                        if item is not None and active_dir and item.workflow_source == active_dir:
                            on_active += 1
                        else:
                            on_legacy += 1
    return {
        "switched_workflow_dir": active_dir,
        "target_mechanism": hypothesis.target_mechanism,
        "expected_observable_delta": hypothesis.expected_observable_delta,
        "falsification_signal": hypothesis.falsification_signal,
        "verification_horizon_sec": hypothesis.verification_horizon_sec,
        "switched_at_elapsed": hypothesis.switched_at_elapsed,
        "slots_on_active_workflow": on_active,
        "slots_pinned_to_legacy_workflow": on_legacy,
    }


def resolve_active_inner_dir(workflow: RsiDefaultWorkflow) -> Path | None:
    """Resolve the monitored inner session directory on disk when configured or referenced."""
    if workflow.checkpoint.active_inner_session:
        _, _, target = resolve_monitored_session_target(
            workflow.session_directory.parent.resolve(),
            workflow.checkpoint.active_inner_session,
        )
        if target.is_dir():
            return target
    if workflow.reference_sessions:
        ref_dir = workflow.reference_sessions[0].directory.resolve()
        workflow.bind_active_inner_session(ref_dir.name)
        return ref_dir
    return None


def build_supervisor_observe_briefing(
    workflow: RsiDefaultWorkflow,
    *,
    inner_dir: Path | None,
) -> Turn1Briefing:
    """Build a clean-boundary Turn-1 briefing preserving active `observing_candidate_id` and `first_lap_hypothesis`."""
    facts: list[VerifiedFact] = []
    if inner_dir is not None:
        facts.append(
            VerifiedFact(
                source=str(inner_dir),
                fact=f"Monitored inner session `{workflow.checkpoint.active_inner_session or inner_dir.name}`.",
            )
        )
    obs_id = workflow.checkpoint.observing_candidate_id
    if obs_id:
        with suppress(FileNotFoundError):
            cand = workflow.exploration_pool.get(obs_id)
            if cand.code_workspace_path:
                facts.append(
                    VerifiedFact(
                        source=str(cand.code_workspace_path),
                        fact=f"In-flight observing workflow candidate `#{obs_id}` (`{cand.name}`).",
                    )
                )
    hyp = workflow.checkpoint.first_lap_hypothesis
    invariants = [TURN1_DISK_VERIFICATION_CONTRACT]
    if hyp is not None:
        invariants.append(
            f"Active First-Lap Hypothesis on `{hyp.switched_workflow_dir}`: "
            f"mechanism=`{hyp.target_mechanism}`, expected_delta=`{hyp.expected_observable_delta}`, "
            f"falsification_signal=`{hyp.falsification_signal}`. Do not prematurely roll back "
            "this candidate without primary inner falsification evidence."
        )
    return Turn1Briefing(
        kind="boundary",
        clarified_stage_goal=(
            "Resume Workflow-layer inner session supervision from a clean observation boundary "
            "with all staged workflow overlays and first-lap verification hypotheses intact."
        ),
        applicable_principles=(
            "Judge inner progress strictly from Zero-Prose Telemetry Header, raw SQLite lineage, "
            "and primary inner transcripts before reading worker narratives.",
            "Keep workflow overlays minimal, task-agnostic, and delta-only.",
        ),
        verified_code_and_env_facts=tuple(facts),
        invariants_and_acceptance=tuple(invariants),
    )


def append_rsi_working_register(
    raw_prompt: str,
    *,
    workflow: RsiDefaultWorkflow,
    supervisor: SupervisorAgent,
    step_label: str,
    inner_dir: Path | None,
    wake_reasons: Sequence[str],
    first_lap_summary: dict[str, object] | None,
    principle_reanchor_due: bool,
    feedback: str | None,
) -> str:
    """Attach the Workflow-layer Live Working Register `<system-reminder>` to `Supervisor` step prompts."""
    active_cand_ws: Path | None = None
    active_cand_touched: list[Path] = []
    cand_id = supervisor.active_candidate_id or workflow.checkpoint.observing_candidate_id
    if cand_id:
        with suppress(FileNotFoundError):
            reg_cand = workflow.exploration_pool.get(cand_id)
            if reg_cand.code_workspace_path and Path(reg_cand.code_workspace_path).is_dir():
                active_cand_ws = Path(reg_cand.code_workspace_path).resolve()
                active_cand_touched = [
                    p
                    for p in active_cand_ws.rglob("*")
                    if p.is_file() and p.suffix in {".py", ".j2", ".md"}
                ][:24]

    rsi_dyn_rows: list[str] = [
        (
            f"- Monitored inner session: `{workflow.checkpoint.active_inner_session or 'none'}` "
            f"(`{inner_dir}`)"
            if inner_dir is not None
            else "- Monitored inner session: `none`"
        ),
        f"- Wake reasons: {list(wake_reasons)}",
        f"- Active/observing workflow candidate: `{cand_id or 'none'}`",
    ]
    if first_lap_summary is not None:
        rsi_dyn_rows.append(
            f"- Active First-Lap Hypothesis: `{first_lap_summary['target_mechanism']}` | "
            f"expected_delta=`{first_lap_summary['expected_observable_delta']}` | "
            f"slots_active={first_lap_summary['slots_on_active_workflow']}, "
            f"slots_legacy={first_lap_summary['slots_pinned_to_legacy_workflow']}"
        )
    return append_working_register_reminder(
        raw_prompt,
        workflow.session_directory,
        active_step=step_label,
        active_member=supervisor.get_full_name(),
        compaction_events=supervisor.observed_compaction_events,
        compaction_reanchor_due=principle_reanchor_due,
        latest_steers=[feedback] if feedback else (),
        dynamic_sections=(("Workflow-Layer Supervision State", rsi_dyn_rows),),
        touched_paths=active_cand_touched,
        active_workspace=active_cand_ws,
        default_topics=("oversight", "eval", "code_style"),
    )
