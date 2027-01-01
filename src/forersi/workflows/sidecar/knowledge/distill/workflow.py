# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Built-in `sidecar-knowledge-distill` workflow with whole-batch independent blind review."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import ClassVar, Literal

from pydantic import Field

from forersi.workflow_runtimes.base_agent import BaseAgent
from forersi.workflow_runtimes.lead_checker_workflow import CHECKERS_WORKGROUP_NAME
from forersi.workflow_runtimes.types import WorkflowState

from ..agents import (
    KnowledgeAgent,
    KnowledgeCheckerAgent,
    KnowledgeCheckpointBase,
    KnowledgeCoordinatorAgent,
    KnowledgeWorkflowBase,
)
from ..common import (
    collect_reference_evidence_lines,
    ensure_rotated_knowledge_lead,
    update_knowledge_checkpoint,
)
from . import COMMON_PROMPTS_DIR, PROMPTS_DIR

__all__ = ["SidecarKnowledgeDistillCheckpoint", "SidecarKnowledgeDistillWorkflow"]


class SidecarKnowledgeDistillCheckpoint(KnowledgeCheckpointBase):
    """Durable checkpoint persisted at `<session>/runtime/workflow/checkpoint.json`."""

    distilled_session_dirs: list[str] = Field(default_factory=list)


class SidecarKnowledgeDistillWorkflow(
    KnowledgeWorkflowBase[SidecarKnowledgeDistillCheckpoint, KnowledgeAgent]
):
    """Distill `--reference` session primary evidence into a 5-tier package with batch blind review."""

    workflow_name = "sidecar-knowledge-distill"
    requires_reference: ClassVar[bool] = True
    prompts_dirs: ClassVar[tuple[Path, ...]] = (PROMPTS_DIR, COMMON_PROMPTS_DIR)
    agent_roles: ClassVar[Mapping[str, type[BaseAgent]]] = {
        KnowledgeCoordinatorAgent.role_name: KnowledgeCoordinatorAgent,
        KnowledgeAgent.role_name: KnowledgeAgent,
        KnowledgeCheckerAgent.role_name: KnowledgeCheckerAgent,
    }
    checkpoint_cls = SidecarKnowledgeDistillCheckpoint
    lead_role_cls = KnowledgeAgent
    checker_role_cls = KnowledgeCheckerAgent
    checker_workgroup_name = CHECKERS_WORKGROUP_NAME
    session_concluded_reason = "Reference knowledge distillation completed."

    def _validate_reference_sessions(self) -> tuple[Path, ...]:
        """Return validated external `--reference` / parent session directories (post `bind_reference_sessions`)."""
        own_dir = self.session_directory.resolve()
        ref_dirs = tuple(
            ref_dir
            for ref_dir in self.resolve_all_reference_session_dirs()
            if ref_dir.resolve() != own_dir
        )
        if not ref_dirs:
            raise ValueError(
                "`sidecar-knowledge-distill` requires at least one `--reference <session>` to distill."
            )
        return ref_dirs

    async def run_workflow(self, workspace_id: str) -> Literal[WorkflowState.STOPPED] | None:
        """Validate bound `--reference` sessions after `bind_reference_sessions` before running."""
        self._validate_reference_sessions()
        return await super().run_workflow(workspace_id)

    async def run_lead_subflow(self, workspace_id: str) -> None:
        """Distill `--reference` sessions in one batch and verify via zero-context batch blind review."""
        ref_dirs = self._validate_reference_sessions()
        primary_lines, record_lines, ref_kb_dirs = await collect_reference_evidence_lines(
            ref_dirs,
            max_recent_per_session=20,
        )
        await self.run_reviewed_batch_curation(
            workspace_id,
            template_name="knowledge/distill_reference.j2",
            prompt_context={
                "reference_session_dirs": list(ref_dirs),
                "reference_knowledge_dirs": ref_kb_dirs,
                "primary_node_lines": primary_lines,
                "record_claim_lines": record_lines,
            },
            register_lines=(f"- Reference session(s): {', '.join(f'`{d}`' for d in ref_dirs)}",),
            mode_label="Reference knowledge distillation",
        )
        await update_knowledge_checkpoint(
            self,
            lambda ckpt: setattr(ckpt, "distilled_session_dirs", [str(d) for d in ref_dirs]),
        )
