# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""`SupervisorAgent` driving unified workflow authoring, live inner-session oversight, and promotion."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from forersi.agent_runtimes.tool_mcp import register_agent_tool
from forersi.config import AgentConfig
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes.base_agent import BaseAgent
from forersi.workflow_runtimes.exploration_pool import ExplorationItem
from forersi.workflow_runtimes.session_monitor import (
    SessionSnapshot,
    build_monitored_session_context,
)
from forersi.workflow_runtimes.task import TaskRevision
from forersi.workflow_runtimes.task_pool_workflow import (
    coordinator_transcript_paths,
    operator_intent_file_path,
)
from forersi.workflow_runtimes.watchdog_reports import WatchdogReports
from forersi.workflow_runtimes.workgroup import Workgroup

from .tools import (
    DeepIssueExcavation,
    PrimaryEvidenceCheck,
    ResearchDynamicsDiagnosis,
    SupervisionTurnDecision,
    WorkflowChangeExecution,
    WorkflowDesignPlan,
    commit_supervision_turn,
    create_workflow_candidate,
    validate_deep_issue_excavation,
    validate_primary_evidence_check,
    validate_research_dynamics_diagnosis,
    validate_workflow_change_execution,
    validate_workflow_design_plan,
)

if TYPE_CHECKING:
    from ...workflow import RsiDefaultWorkflow

__all__ = ["SupervisorAgent"]


class SupervisorAgent(BaseAgent):
    """Unified workflow architect and live inner-session lead in `RsiDefaultWorkflow`.

    `Supervisor` keeps one continuous auto-compacted conversation across multi-step supervision
    cycles, direct workflow editing under `workspaces/<id>-<slug>/`, and Bash-native inner-session
    operations while relying on an independent blind `Checker` for `mature` promotion and `finish`:

        [ExplorationPool empty: initial bootstrap]
            --> `supervisor/supervise.j2` (`create_workflow_candidate` `#0` + launch inner run)
                --> `ask(SupervisionTurnDecision)`

        [ExplorationPool non-empty: multi-step state machine]
            --> Step 1 `supervisor/inspect_evidence.j2`
                --> `ask(PrimaryEvidenceCheck)` (raw transcripts, evaluation completeness, `discovered_issues`)
            --> Step 2 `supervisor/diagnose_bottlenecks.j2`
                --> `ask(ResearchDynamicsDiagnosis)` (depth, synthesis, speed, resources, `discovered_issues`)
                +-- ANY issue / anomaly / correction / `requires_workflow_change=True` discovered:
                |     --> Deep-Sweep Step `supervisor/excavate_deeper_issues.j2`
                |         --> `ask(DeepIssueExcavation)` (sweep untouched sibling roles & earlier nodes)
                +-- `requires_workflow_change=True`:
                |     --> Design Step `supervisor/plan_workflow_design.j2`
                |         --> `ask(WorkflowDesignPlan)` (principle-guided blank-slate design & deletion plan)
                |     --> Repair Step `supervisor/evolve_workflow.j2`
                |         --> `ask(WorkflowChangeExecution)` (edit candidate, verify in Bash, deploy)
                |     --> Settlement Step `supervisor/decide_turn.j2` --> `ask(SupervisionTurnDecision)`
                +-- `requires_workflow_change=False`:
                      --> Settlement Step `supervisor/decide_turn.j2` --> `ask(SupervisionTurnDecision)`
    """

    role_name = "Supervisor"
    step_models = (
        PrimaryEvidenceCheck,
        ResearchDynamicsDiagnosis,
        DeepIssueExcavation,
        WorkflowDesignPlan,
        WorkflowChangeExecution,
        SupervisionTurnDecision,
    )

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: RsiDefaultWorkflow,
    ) -> None:
        """Bind candidate allocation and typed multi-step submission tools."""
        self.workflow = workflow
        self.reports = WatchdogReports(workflow.session_directory)
        self.review_number = workflow.checkpoint.supervisor_review_number
        self.review_path: Path | None = None
        self.active_candidate_id: str | None = None
        self.current_evidence: PrimaryEvidenceCheck | None = None
        self.current_diagnosis: ResearchDynamicsDiagnosis | None = None
        self.current_excavation: DeepIssueExcavation | None = None
        self.current_design_plan: WorkflowDesignPlan | None = None
        self.current_evolution: WorkflowChangeExecution | None = None
        tools = [
            register_agent_tool(create_workflow_candidate, supervisor=self),
        ]
        super().__init__(agent_name, workgroup, agent_config, workflow=workflow, tools=tools)
        self.system_prompt = merge_prompts(
            [
                workflow.render_role_prompt("common/system.j2"),
                workflow.render_role_prompt(
                    "supervisor/system.j2",
                    {"role_name": self.role_name},
                ),
            ]
        )

    def active_usage_node_ids(self) -> tuple[str, ...]:
        """Attribute supervision and authoring token spend to the active or observed candidate."""
        candidate_id = self.active_candidate_id or self.workflow.checkpoint.observing_candidate_id
        return (candidate_id,) if candidate_id else ()

    async def run_supervision_turn(
        self,
        revision: TaskRevision,
        *,
        wake_reasons: tuple[str, ...],
        inner_snapshot: SessionSnapshot | None,
        feedback: str | None = None,
    ) -> SupervisionTurnDecision:
        """Execute bootstrap or the multi-step excavation, design, repair, and settlement state machine."""
        outer_intent_path = operator_intent_file_path(self.workflow.session_directory)
        intent_mtime_ns = outer_intent_path.stat().st_mtime_ns if outer_intent_path.is_file() else 0
        inner_signature: list[object] | None = (
            [
                inner_snapshot.session_name,
                inner_snapshot.state,
                inner_snapshot.active_workflow_status or "",
                inner_snapshot.settled_items,
                inner_snapshot.mature_items,
                inner_snapshot.failed_attempts,
                inner_snapshot.watchdog_reports_count,
            ]
            if inner_snapshot is not None
            else None
        )
        started_steering_revision = int(self.workflow.checkpoint.steering_revision)
        cycle_signature: list[object] = [
            int(revision.revision_number),
            feedback or "",
            intent_mtime_ns,
            started_steering_revision,
            inner_signature,
        ]
        saved_cycle: dict[str, object] = dict(self.workflow.checkpoint.pending_cycle_state)
        if saved_cycle.get("context_signature") != cycle_signature:
            saved_cycle = {
                "revision_number": int(revision.revision_number),
                "context_signature": cycle_signature,
            }
            self.workflow.checkpoint.pending_cycle_state = dict(saved_cycle)

        saved_review_path = saved_cycle.get("review_path")
        saved_review_number = saved_cycle.get("review_number")
        if (
            isinstance(saved_review_path, str)
            and saved_review_path
            and isinstance(saved_review_number, int)
            and saved_review_number > 0
        ):
            self.review_number = saved_review_number
            review_path = Path(saved_review_path)
        else:
            self.review_number = len(self.reports.published_names()) + 1
            review_path = self.reports.start_review(self.agent_name, self.review_number)
            saved_cycle["review_number"] = self.review_number
            saved_cycle["review_path"] = str(review_path)
            self.workflow.persist_cycle_step(
                saved_cycle,
                expected_steering_revision=started_steering_revision,
            )

        self.review_path = review_path
        self.active_candidate_id = self.workflow.checkpoint.observing_candidate_id
        self.current_evidence = None
        self.current_diagnosis = None
        self.current_excavation = None
        self.current_design_plan = None
        self.current_evolution = None

        await self.workflow.ensure_fresh_report()
        pool_items: list[ExplorationItem] = self.workflow.exploration_pool.list()
        # Break import cycle with `subflows.supervision_subflow`.
        from ...subflows.supervision_subflow import evaluate_rsi_stage_machine

        inner_context = build_monitored_session_context(
            self.workflow.session_directory.parent,
            self.workflow.checkpoint.active_inner_session,
        )
        pre_deadline_woken = "approaching_outer_time_budget" in wake_reasons
        rsi_stage = evaluate_rsi_stage_machine(
            self.workflow,
            inner_snapshot,
            inner_context,
            pre_deadline_woken=pre_deadline_woken,
        )
        self.workflow.checkpoint.current_stage = str(rsi_stage["stage"])
        base_context: dict[str, object] = {
            "revision": revision.revision_number,
            "task_file": revision.revision_file_path.resolve(),
            "operator_intent_path": outer_intent_path,
            "operator_intent_exists": outer_intent_path.is_file(),
            "coordinator_transcript_paths": coordinator_transcript_paths(
                self.workflow.session_directory
            ),
            "wake_reasons": wake_reasons,
            "rsi_stage": rsi_stage,
            "inner_snapshot": inner_snapshot.to_dict() if inner_snapshot is not None else None,
            "inner_context": inner_context,
            "active_inner_session": self.workflow.checkpoint.active_inner_session,
            "managed_inner_sessions": tuple(self.workflow.checkpoint.managed_inner_sessions),
            "observing_candidate_id": self.workflow.checkpoint.observing_candidate_id,
            "auto_resume_on_quota_reset": self.workflow.config.auto_resume_on_quota_reset,
            "feedback": feedback,
            "baseline_path": self.workflow.baseline_workspace_path(),
            "pool_items": pool_items,
            "review_path": review_path,
            "workspaces_directory": self.workflow.workspaces_directory,
            "output_directory": self.workflow.session_directory.parent.resolve(),
            "reference_sessions": self.workflow.reference_sessions,
            "stop_conditions": tuple(revision.task_submission.constraints.stop_conditions),
            "budget_status": self.workflow.task.budget_status(),
            "spend_telemetry": self.workflow.combined_spend_telemetry(),
            "create_tool": create_workflow_candidate.__name__,
            "tool": SupervisionTurnDecision.tool_name,
        }
        user_header = self.workflow.render_role_prompt(
            "common/user.j2",
            {
                "viewer_workgroup": self.workgroup.workgroup_name,
                "viewer_member": self.get_full_name(),
            },
        )

        # Initial `#0` bootstrap runs in one clean setup step when `ExplorationPool` is empty.
        if not pool_items:
            bootstrap_prompt = merge_prompts(
                [
                    user_header,
                    self.workflow.render_role_prompt("supervisor/supervise.j2", base_context),
                ]
            )
            decision = await self.ask(
                bootstrap_prompt,
                SupervisionTurnDecision,
                step="bootstrap_workflow",
                validate=lambda item: commit_supervision_turn(self, item),
                retry_prompt=(
                    f"Initialize `#0` and submit via `{SupervisionTurnDecision.tool_name}`."
                ),
            )
            self.workflow.checkpoint.pending_cycle_state.clear()
            return decision

        has_inner_records = bool(
            isinstance(inner_context, dict)
            and (inner_context.get("all_transcript_paths") or inner_context.get("nodes_summary"))
        )
        stagnating_on_current_workflow = bool(rsi_stage.get("stagnating_on_current_workflow"))
        header_emitted = False

        def prefix_user_header_once(rendered_step: str) -> str:
            nonlocal header_emitted
            if header_emitted:
                return rendered_step
            header_emitted = True
            return merge_prompts([user_header, rendered_step])

        try:
            # Step 1: Primary evidence inspection (raw transcripts, evaluation completeness, any spotted issues).
            raw_evidence = saved_cycle.get("evidence")
            if isinstance(raw_evidence, dict):
                evidence = PrimaryEvidenceCheck.model_validate(raw_evidence)
            else:
                step1_prompt = prefix_user_header_once(
                    self.workflow.render_role_prompt(
                        "supervisor/inspect_evidence.j2",
                        {
                            **base_context,
                            "step_tool": PrimaryEvidenceCheck.tool_name,
                        },
                    )
                )
                evidence = await self.ask(
                    step1_prompt,
                    PrimaryEvidenceCheck,
                    step="inspect_primary_evidence",
                    validate=lambda item: validate_primary_evidence_check(
                        self,
                        item,
                        has_inner_records=has_inner_records,
                    ),
                    retry_prompt=(
                        f"Read real inner transcripts/artifacts and submit `{PrimaryEvidenceCheck.tool_name}`."
                    ),
                )
                saved_cycle["evidence"] = evidence.model_dump(mode="json")
                self.workflow.persist_cycle_step(
                    saved_cycle,
                    expected_steering_revision=started_steering_revision,
                )
            self.current_evidence = evidence

            # Step 2: 4-dimension research dynamics diagnosis (blocks passive observe on stagnation).
            raw_diagnosis = saved_cycle.get("diagnosis")
            if isinstance(raw_diagnosis, dict):
                diagnosis = ResearchDynamicsDiagnosis.model_validate(raw_diagnosis)
            else:
                step2_prompt = prefix_user_header_once(
                    self.workflow.render_role_prompt(
                        "supervisor/diagnose_bottlenecks.j2",
                        {
                            **base_context,
                            "evidence": evidence.model_dump(),
                            "step_tool": ResearchDynamicsDiagnosis.tool_name,
                        },
                    )
                )
                diagnosis = await self.ask(
                    step2_prompt,
                    ResearchDynamicsDiagnosis,
                    step="diagnose_research_dynamics",
                    validate=lambda item: validate_research_dynamics_diagnosis(
                        self,
                        item,
                        evidence=evidence,
                        stagnating_on_current_workflow=stagnating_on_current_workflow,
                        pre_deadline_woken=pre_deadline_woken,
                    ),
                    retry_prompt=(
                        f"Complete all four diagnostic dimensions and submit `{ResearchDynamicsDiagnosis.tool_name}`."
                    ),
                )
                saved_cycle["diagnosis"] = diagnosis.model_dump(mode="json")
                self.workflow.persist_cycle_step(
                    saved_cycle,
                    expected_steering_revision=started_steering_revision,
                )
            self.current_diagnosis = diagnosis

            # Deep-Issue Excavation Step: triggered whenever ANY problem at all is discovered
            # (even a single spotted flaw in `discovered_issues`, evaluation issue, anomaly,
            # stagnation, or Checker/operator correction), because finding one problem indicates
            # earlier passes likely missed a wider cluster of sibling problems.
            any_issue_discovered = bool(
                evidence.discovered_issues
                or diagnosis.discovered_issues
                or diagnosis.requires_workflow_change
                or not evidence.evaluation_complete_and_accurate
                or evidence.inaccurate_node_ids
                or rsi_stage.get("anomalies")
                or (feedback and feedback.strip())
                or "operator_steering" in wake_reasons
            )
            if any_issue_discovered and (
                diagnosis.requires_workflow_change or not pre_deadline_woken
            ):
                raw_excavation = saved_cycle.get("excavation")
                if isinstance(raw_excavation, dict):
                    excavation = DeepIssueExcavation.model_validate(raw_excavation)
                else:
                    excavate_prompt = prefix_user_header_once(
                        self.workflow.render_role_prompt(
                            "supervisor/excavate_deeper_issues.j2",
                            {
                                **base_context,
                                "pool_items": self.workflow.exploration_pool.list(),
                                "evidence": evidence.model_dump(),
                                "diagnosis": diagnosis.model_dump(),
                                "step_tool": DeepIssueExcavation.tool_name,
                            },
                        )
                    )
                    excavation = await self.ask(
                        excavate_prompt,
                        DeepIssueExcavation,
                        step="excavate_earlier_and_deeper_issues",
                        validate=lambda item: validate_deep_issue_excavation(
                            self,
                            item,
                            diagnosis=diagnosis,
                            has_inner_records=has_inner_records,
                        ),
                        retry_prompt=(
                            f"Audit untouched collaborating roles and earlier records for missed issues and submit `{DeepIssueExcavation.tool_name}`."
                        ),
                    )
                    saved_cycle["excavation"] = excavation.model_dump(mode="json")
                    self.workflow.persist_cycle_step(
                        saved_cycle,
                        expected_steering_revision=started_steering_revision,
                    )
                self.current_excavation = excavation

            should_evolve = bool(
                diagnosis.requires_workflow_change
                or (
                    self.current_excavation is not None
                    and self.current_excavation.requires_workflow_change
                )
            )

            # Principle-Guided Blank-Slate Design Step + Repair & Verification Step (when action required).
            if should_evolve:
                raw_design_plan = saved_cycle.get("design_plan")
                if isinstance(raw_design_plan, dict):
                    design_plan = WorkflowDesignPlan.model_validate(raw_design_plan)
                else:
                    design_prompt = prefix_user_header_once(
                        self.workflow.render_role_prompt(
                            "supervisor/plan_workflow_design.j2",
                            {
                                **base_context,
                                "pool_items": self.workflow.exploration_pool.list(),
                                "evidence": evidence.model_dump(),
                                "diagnosis": diagnosis.model_dump(),
                                "excavation": (
                                    self.current_excavation.model_dump()
                                    if self.current_excavation is not None
                                    else None
                                ),
                                "step_tool": WorkflowDesignPlan.tool_name,
                            },
                        )
                    )
                    design_plan = await self.ask(
                        design_prompt,
                        WorkflowDesignPlan,
                        step="plan_workflow_design",
                        validate=lambda item: validate_workflow_design_plan(self, item),
                        retry_prompt=(
                            f"Design the complete principle-guided blank-slate upgrade and submit `{WorkflowDesignPlan.tool_name}`."
                        ),
                    )
                    saved_cycle["design_plan"] = design_plan.model_dump(mode="json")
                    self.workflow.persist_cycle_step(
                        saved_cycle,
                        expected_steering_revision=started_steering_revision,
                    )
                self.current_design_plan = design_plan

                raw_evolution = saved_cycle.get("evolution")
                if isinstance(raw_evolution, dict):
                    evolution = WorkflowChangeExecution.model_validate(raw_evolution)
                    self.active_candidate_id = evolution.candidate_id
                else:
                    evolve_prompt = prefix_user_header_once(
                        self.workflow.render_role_prompt(
                            "supervisor/evolve_workflow.j2",
                            {
                                **base_context,
                                "pool_items": self.workflow.exploration_pool.list(),
                                "evidence": evidence.model_dump(),
                                "diagnosis": diagnosis.model_dump(),
                                "excavation": (
                                    self.current_excavation.model_dump()
                                    if self.current_excavation is not None
                                    else None
                                ),
                                "design_plan": design_plan.model_dump(),
                                "step_tool": WorkflowChangeExecution.tool_name,
                            },
                        )
                    )
                    evolution = await self.ask(
                        evolve_prompt,
                        WorkflowChangeExecution,
                        step="evolve_and_verify_workflow",
                        validate=lambda item: validate_workflow_change_execution(self, item),
                        retry_prompt=(
                            f"Author/refine the candidate workflow per your design plan, verify it in Bash, and submit `{WorkflowChangeExecution.tool_name}`."
                        ),
                    )
                    saved_cycle["evolution"] = evolution.model_dump(mode="json")
                    self.workflow.persist_cycle_step(
                        saved_cycle,
                        expected_steering_revision=started_steering_revision,
                    )
                self.current_evolution = evolution

            # Final turn settlement (`observe`, `promote_candidate`, `retire_candidate`, or `finish`).
            decide_prompt = prefix_user_header_once(
                self.workflow.render_role_prompt(
                    "supervisor/decide_turn.j2",
                    {
                        **base_context,
                        "pool_items": self.workflow.exploration_pool.list(),
                        "evidence": evidence.model_dump(),
                        "diagnosis": diagnosis.model_dump(),
                        "excavation": (
                            self.current_excavation.model_dump()
                            if self.current_excavation is not None
                            else None
                        ),
                        "design_plan": (
                            self.current_design_plan.model_dump()
                            if self.current_design_plan is not None
                            else None
                        ),
                        "evolution": (
                            self.current_evolution.model_dump()
                            if self.current_evolution is not None
                            else None
                        ),
                        "tool": SupervisionTurnDecision.tool_name,
                    },
                )
            )
            decision = await self.ask(
                decide_prompt,
                SupervisionTurnDecision,
                step="commit_supervision_decision",
                validate=lambda item: commit_supervision_turn(self, item),
                retry_prompt=(
                    f"Submit your final turn settlement via `{SupervisionTurnDecision.tool_name}`."
                ),
            )
            self.workflow.checkpoint.pending_cycle_state.clear()
            return decision
        finally:
            self.workflow.sync_inner_session_candidate_bindings()
            self.current_evidence = None
            self.current_diagnosis = None
            self.current_excavation = None
            self.current_design_plan = None
            self.current_evolution = None
