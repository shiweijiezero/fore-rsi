# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Independent blind `CheckerAgent` verifying high-impact `Auditor` interventions before commit."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from forersi.config import AgentConfig
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes.base_agent import BaseAgent
from forersi.workflow_runtimes.task import TaskRevision
from forersi.workflow_runtimes.workgroup import Workgroup

from ..auditor.tools import WatchdogAuditDecision, target_knowledge_was_modified
from .tools import InterventionCheckDecision, validate_intervention_check

if TYPE_CHECKING:
    from ...workflow import SidecarWatchdogWorkflow

__all__ = ["CheckerAgent"]


class CheckerAgent(BaseAgent):
    """Independent blind auditor gating high-impact `Auditor` interventions (`action='intervene'`).

    `Checker` resets its conversation before every intervention review (`reset_conversation`) so
    overstated `knowledge_base/` impossibility claims, false-positive measurement invalidations,
    premature experiment cancellations, or unbalanced quota changes are blocked before they touch
    the live target session.
    """

    role_name = "Checker"
    step_models = (InterventionCheckDecision,)

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: SidecarWatchdogWorkflow,
    ) -> None:
        """Pre-declare `InterventionCheckDecision` and render Checker instructions."""
        self.workflow = workflow
        super().__init__(agent_name, workgroup, agent_config, workflow=workflow)
        self.system_prompt = merge_prompts(
            [
                workflow.render_role_prompt("common/system.j2"),
                workflow.render_role_prompt(
                    "checker/system.j2",
                    {"role_name": self.role_name},
                ),
            ]
        )

    def extra_accessible_directories(self) -> tuple[Path, ...]:
        """Expose `<target_session>` and external target workspaces to `Checker` via `--add-dir`."""
        return self.workflow.target_accessible_directories()

    async def review_intervention(
        self,
        *,
        revision: TaskRevision,
        target_session_dir: Path,
        draft_report_path: Path,
        decision: WatchdogAuditDecision,
        target_kb_dir: Path | None,
        target_context: dict[str, object],
    ) -> InterventionCheckDecision:
        """Run a fresh-context blind audit on `decision` (`action='intervene'`)."""
        self.sync_accessible_directories()
        await self.agent_runtime.reset_conversation()
        kb_modified = (
            target_kb_dir is not None
            and target_kb_dir.is_dir()
            and target_knowledge_was_modified(decision.modified_paths, target_kb_dir)
        )
        context = {
            "revision": revision.revision_number,
            "task_file": revision.revision_file_path.resolve(),
            "target_session_dir": target_session_dir.resolve(),
            "draft_report_path": draft_report_path.resolve(),
            "decision": decision.model_dump(mode="json", exclude_none=True),
            "modified_paths": list(decision.modified_paths),
            "target_kb_dir": target_kb_dir.resolve() if target_kb_dir is not None else None,
            "target_context": target_context,
            "tool": InterventionCheckDecision.tool_name,
        }
        prompt = merge_prompts(
            [
                self.workflow.render_role_prompt(
                    "common/user.j2",
                    {
                        "viewer_workgroup": self.workgroup.workgroup_name,
                        "viewer_member": self.get_full_name(),
                        "include_shared_messages": False,
                    },
                ),
                self.workflow.render_role_prompt("checker/check_intervention.j2", context),
            ]
        )
        has_primary_records = bool(
            decision.modified_paths
            or target_context.get("all_transcript_paths")
            or (target_session_dir / "explorations" / "lineage.sqlite3").is_file()
        )
        return await self.ask(
            prompt,
            InterventionCheckDecision,
            step="check_watchdog_intervention",
            validate=lambda item: validate_intervention_check(
                target_kb_dir=target_kb_dir if kb_modified else None,
                decision=item,
                target_dir=target_session_dir,
                require_primary_inspection=has_primary_records,
            ),
            retry_prompt=(
                "Inspect underlying primary target and modified files directly (recording them in "
                f"`inspected_primary_paths`) and submit `{InterventionCheckDecision.tool_name}`."
            ),
        )
