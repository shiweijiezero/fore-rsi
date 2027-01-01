# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Built-in `sidecar-knowledge-survey` workflow for multi-source deep survey and wiki authoring."""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from pathlib import Path
from typing import ClassVar

from pydantic import Field

from forersi.workflow_runtimes.base_agent import BaseAgent
from forersi.workflow_runtimes.handoffs.turn_errors import (
    AgentQuotaExhaustedError,
    AgentStepSubmissionError,
)
from forersi.workflow_runtimes.state_graph import StateGraph, StepSpec

from ..agents import (
    KnowledgeCheckpointBase,
    KnowledgeCoordinatorAgent,
    KnowledgeWorkflowBase,
    SurveyKnowledgeAgent,
)
from . import COMMON_PROMPTS_DIR, PROMPTS_DIR

__all__ = [
    "SURVEY_KNOWLEDGE_GRAPH",
    "SidecarKnowledgeSurveyCheckpoint",
    "SidecarKnowledgeSurveyWorkflow",
    "SurveyStep",
]


class SidecarKnowledgeSurveyCheckpoint(KnowledgeCheckpointBase):
    """Durable checkpoint persisted at `<session>/runtime/workflow/checkpoint.json`."""

    screening_completed: bool = False
    screened_topics: list[str] = Field(default_factory=list)
    cached_repos: list[str] = Field(default_factory=list)
    cached_literature: list[str] = Field(default_factory=list)
    credibility_plan: str = ""


class SurveyStep(StrEnum):
    """Declarative two-stage survey pipeline for `SurveyKnowledgeAgent`."""

    SURVEY_AND_SCREEN = "survey_and_screen"
    AUTHOR_KNOWLEDGE = "author_knowledge"


SURVEY_KNOWLEDGE_GRAPH: StateGraph[SurveyStep] = StateGraph(
    name="sidecar-knowledge-survey/knowledge",
    reset_origins=frozenset({SurveyStep.SURVEY_AND_SCREEN}),
    specs={
        SurveyStep.SURVEY_AND_SCREEN: StepSpec(
            SurveyStep.SURVEY_AND_SCREEN,
            template="knowledge/survey_and_screen.j2",
            purpose=(
                "Pull full papers, official docs, cloned open-source repositories, and failure-boundary "
                "Issues/PRs into `<session>/runtime/research/{literature,repos}/` and audit credibility."
            ),
            exit_tools=frozenset({"complete_survey_screening"}),
            allowed_next=frozenset({SurveyStep.AUTHOR_KNOWLEDGE}),
        ),
        SurveyStep.AUTHOR_KNOWLEDGE: StepSpec(
            SurveyStep.AUTHOR_KNOWLEDGE,
            template="knowledge/author_knowledge.j2",
            purpose=(
                "Merge, rewrite, retire, or author 9-section Markdown cards directly in the target "
                "knowledge directory and rebuild recursive per-directory indexes atomically."
            ),
            exit_tools=frozenset({"submit_knowledge_turn"}),
            allowed_next=frozenset({SurveyStep.SURVEY_AND_SCREEN}),
        ),
    },
)


class SidecarKnowledgeSurveyWorkflow(
    KnowledgeWorkflowBase[SidecarKnowledgeSurveyCheckpoint, SurveyKnowledgeAgent]
):
    """Run one-shot multi-source literature + OSS code survey into a 9-section knowledge package."""

    workflow_name = "sidecar-knowledge-survey"
    prompts_dirs: ClassVar[tuple[Path, ...]] = (PROMPTS_DIR, COMMON_PROMPTS_DIR)
    agent_roles: ClassVar[Mapping[str, type[BaseAgent]]] = {
        KnowledgeCoordinatorAgent.role_name: KnowledgeCoordinatorAgent,
        SurveyKnowledgeAgent.role_name: SurveyKnowledgeAgent,
    }
    checkpoint_cls = SidecarKnowledgeSurveyCheckpoint
    lead_role_cls = SurveyKnowledgeAgent
    checker_role_cls = SurveyKnowledgeAgent
    session_concluded_reason = "Multi-source knowledge survey completed."

    async def run_lead_subflow(self, workspace_id: str) -> None:
        """Execute `SURVEY_AND_SCREEN` -> `AUTHOR_KNOWLEDGE` directly into `target_knowledge_dir`, then exit."""
        agent = await self.ensure_lead_member(workspace_id)
        target_kb_dir = self.resolve_target_knowledge_dir()

        if not self.checkpoint.screening_completed:
            agent = await self._execute_screening_step(agent, target_kb_dir)
            if self.shutting_down or self.stop_requested.is_set() or self.task.should_stop:
                return
        if await self.rotate_lead_if_needed(agent):
            agent = await self.ensure_lead_member(workspace_id)
        if self.shutting_down or self.stop_requested.is_set() or self.task.should_stop:
            return

        await self.execute_knowledge_turn(
            agent,
            template_name="knowledge/author_knowledge.j2",
            expected_tools=agent.curation_tools,
            prompt_context={
                "screened_topics": list(self.checkpoint.screened_topics),
                "cached_repos": list(self.checkpoint.cached_repos),
                "cached_literature": list(self.checkpoint.cached_literature),
                "credibility_plan": self.checkpoint.credibility_plan,
                "literature_cache_dir": self.research_literature_dir.resolve(),
                "repos_cache_dir": self.research_repos_dir.resolve(),
            },
        )

    async def _execute_screening_step(
        self,
        agent: SurveyKnowledgeAgent,
        target_kb_dir: Path,
    ) -> SurveyKnowledgeAgent:
        """Run Phase 1 (`SURVEY_AND_SCREEN`) pulling multi-source evidence into session research."""
        paired_overlay_dir = self.resolve_paired_overlay_dir(target_kb_dir)
        lit_dir = self.research_literature_dir.resolve()
        repos_dir = self.research_repos_dir.resolve()
        async def _build_prompt(
            target_agent: SurveyKnowledgeAgent,
        ) -> tuple[str, str | None]:
            return await self._build_knowledge_step_prompt(
                target_agent,
                template_name="knowledge/survey_and_screen.j2",
                tool_name="complete_survey_screening",
                target_dir=target_kb_dir,
                paired_overlay_dir=paired_overlay_dir,
                prompt_context={"literature_cache_dir": lit_dir, "repos_cache_dir": repos_dir},
            )

        current_agent = agent
        outbound, feedback = await _build_prompt(current_agent)
        current_agent.pending_screening = None
        while True:
            try:
                ok = await current_agent.request_submission(
                    outbound,
                    current_agent.screening_tools,
                    retry_prompt=(
                        "Your multi-source screening notes are already in context: call "
                        "`complete_survey_screening` directly now."
                    ),
                )
                break
            except AgentQuotaExhaustedError as quota_error:
                failed_over = await self.failover_exhausted_agent(
                    quota_error,
                    required_roles=(type(current_agent),),
                )
                if self.attached_parent is not None:
                    await self.attached_parent.agent_scheduler.sync_exhaustion_from(
                        self.agent_scheduler
                    )
                if not failed_over:
                    raise
                ws_id = getattr(self, "active_workspace_id", "")
                current_agent = await self.ensure_lead_member(ws_id)
                current_agent.pending_screening = None
                outbound, feedback = await _build_prompt(current_agent)
        if not ok or current_agent.pending_screening is None:
            raise AgentStepSubmissionError(
                f"{current_agent.get_full_name()} did not call `complete_survey_screening`.",
                agent=current_agent,
                step=SurveyStep.SURVEY_AND_SCREEN.value,
            )
        sc = current_agent.pending_screening
        async with self._steering_lock:
            self.consume_pending_feedback_blocks(feedback)
            self.checkpoint.screening_completed = True
            self.checkpoint.screened_topics = list(sc.topics)
            self.checkpoint.cached_repos = list(sc.cached_repos)
            self.checkpoint.cached_literature = list(sc.cached_literature)
            self.checkpoint.credibility_plan = sc.credibility_plan
            self.save_checkpoint()
        await self.rotate_lead_if_needed(current_agent, allow_active_worktree_relay=True)
        return current_agent
