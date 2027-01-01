# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Built-in `sidecar-knowledge-survey` workflow with whole-batch independent blind review."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import ClassVar

from forersi.workflow_runtimes.base_agent import BaseAgent
from forersi.workflow_runtimes.lead_checker_workflow import CHECKERS_WORKGROUP_NAME

from ..agents import (
    KnowledgeAgent,
    KnowledgeCheckerAgent,
    KnowledgeCheckpointBase,
    KnowledgeCoordinatorAgent,
    KnowledgeWorkflowBase,
)
from . import COMMON_PROMPTS_DIR, PROMPTS_DIR

__all__ = [
    "SidecarKnowledgeSurveyCheckpoint",
    "SidecarKnowledgeSurveyWorkflow",
]


class SidecarKnowledgeSurveyCheckpoint(KnowledgeCheckpointBase):
    """Durable checkpoint persisted at `<session>/runtime/workflow/checkpoint.json`."""


class SidecarKnowledgeSurveyWorkflow(
    KnowledgeWorkflowBase[SidecarKnowledgeSurveyCheckpoint, KnowledgeAgent]
):
    """Run multi-source literature + OSS code survey with whole-batch zero-context blind review."""

    workflow_name = "sidecar-knowledge-survey"
    prompts_dirs: ClassVar[tuple[Path, ...]] = (PROMPTS_DIR, COMMON_PROMPTS_DIR)
    agent_roles: ClassVar[Mapping[str, type[BaseAgent]]] = {
        KnowledgeCoordinatorAgent.role_name: KnowledgeCoordinatorAgent,
        KnowledgeAgent.role_name: KnowledgeAgent,
        KnowledgeCheckerAgent.role_name: KnowledgeCheckerAgent,
    }
    checkpoint_cls = SidecarKnowledgeSurveyCheckpoint
    lead_role_cls = KnowledgeAgent
    checker_role_cls = KnowledgeCheckerAgent
    checker_workgroup_name = CHECKERS_WORKGROUP_NAME
    session_concluded_reason = "Multi-source knowledge survey completed."

    async def run_lead_subflow(self, workspace_id: str) -> None:
        """Research primary sources, author the whole target batch, and settle via batch blind review."""
        lit_dir = self.research_literature_dir.resolve()
        repos_dir = self.research_repos_dir.resolve()
        await self.run_reviewed_batch_curation(
            workspace_id,
            template_name="knowledge/author_knowledge.j2",
            prompt_context={
                "literature_cache_dir": lit_dir,
                "repos_cache_dir": repos_dir,
            },
            register_lines=(
                f"- Literature cache: `{lit_dir}`",
                f"- Repository cache: `{repos_dir}`",
            ),
            mode_label="Multi-source knowledge survey",
        )
