# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Built-in `sidecar-knowledge-live` workflow for in-session empirical knowledge curation."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import ClassVar

from loguru import logger

from forersi.config import WorkflowConfig
from forersi.workflow_runtimes.base_agent import BaseAgent
from forersi.workflow_runtimes.exploration_pool import (
    EXPLORATION_DB_FILENAME,
    EXPLORATIONS_DIR_NAME,
    ExplorationPool,
)
from forersi.workflow_runtimes.run_state import WorkflowState
from forersi.workflow_runtimes.task_state import resolve_exploration_cadence_policy
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

from ..agents import (
    KNOWLEDGE_WORKGROUP_NAME,
    KnowledgeAgent,
    KnowledgeCoordinatorAgent,
    KnowledgeTurnOutcome,
    KnowledgeWorkflowBase,
)
from ..dossier import collect_settled_empirical_node_ids, write_empirical_dossier
from . import COMMON_PROMPTS_DIR, PROMPTS_DIR
from .checkpoint import SidecarKnowledgeLiveCheckpoint

__all__ = ["SidecarKnowledgeLiveCheckpoint", "SidecarKnowledgeLiveWorkflow"]

_MAX_UNAPPROVED_CURATION_ATTEMPTS = 2


class SidecarKnowledgeLiveWorkflow(
    KnowledgeWorkflowBase[SidecarKnowledgeLiveCheckpoint, KnowledgeAgent]
):
    """Curate `<session>/knowledge/` incrementally as empirical `ExplorationPool` nodes settle."""

    workflow_name = "sidecar-knowledge-live"
    prompts_dirs: ClassVar[tuple[Path, ...]] = (PROMPTS_DIR, COMMON_PROMPTS_DIR)
    agent_roles: ClassVar[Mapping[str, type[BaseAgent]]] = {
        KnowledgeCoordinatorAgent.role_name: KnowledgeCoordinatorAgent,
        KnowledgeAgent.role_name: KnowledgeAgent,
    }
    checkpoint_cls = SidecarKnowledgeLiveCheckpoint
    lead_role_cls = KnowledgeAgent
    checker_role_cls = KnowledgeAgent
    lead_workgroup_name = KNOWLEDGE_WORKGROUP_NAME
    checker_workgroup_name = KNOWLEDGE_WORKGROUP_NAME
    knowledge_review_mode = "live"
    session_concluded_reason = "Live knowledge curation concluded."

    def __init__(
        self,
        config: WorkflowConfig,
        session_directory: Path,
        *,
        cache_directory: Path | None = None,
    ) -> None:
        super().__init__(config, session_directory, cache_directory=cache_directory)
        self.active_workspace_id = ""
        self.attached_ready = asyncio.Event()
        self.attached_close_event = asyncio.Event()
        self.on_operator_interrupt: Callable[[], None] | None = None

    def notify_operator_interrupt(self) -> None:
        """Wake standalone polling or forward attached steering interrupts to `AttachedKnowledgeLiveSidecar`."""
        super().notify_operator_interrupt()
        if self.on_operator_interrupt is not None:
            self.on_operator_interrupt()

    async def run_lead_subflow(self, workspace_id: str) -> None:
        """Serve attached parent batch wakes, or watch a `--reference` session standalone."""
        self.active_workspace_id = workspace_id
        if self.attached_parent is not None:
            self.attached_ready.set()
            await self.wait_for_first_signal(
                self.attached_close_event.wait(),
                self.stop_requested.wait(),
                self.task.wait_for_stop(),
            )
            return

        target_dir = self.resolve_target_session_dir()
        db_file = target_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
        saw_target_stopped = False
        while (
            not self.shutting_down
            and not self.stop_requested.is_set()
            and not self.task.should_stop
        ):
            self.operator_interrupt.clear()
            rec = WorkflowRunner.read_workflow_session(target_dir)
            target_live = isinstance(rec, dict) and rec.get("state") == WorkflowState.RUNNING.value
            settled_ids: list[str] = []
            if db_file.is_file():
                items = await asyncio.to_thread(
                    lambda: ExplorationPool(target_dir, read_only=True).list()
                )
                settled_ids = collect_settled_empirical_node_ids(items)
                if (
                    not settled_ids
                    and not target_live
                    and self.checkpoint.curation_turn_number == 0
                    and not self.checkpoint.processed_node_ids
                ):
                    settled_ids = collect_settled_empirical_node_ids(items, include_reused=True)
            unprocessed = [
                nid for nid in settled_ids if nid not in set(self.checkpoint.processed_node_ids)
            ]
            interval = resolve_exploration_cadence_policy(
                self.session_directory
            ).knowledge_curation_interval
            has_steering = bool((self.checkpoint.pending_feedback or "").strip())
            if (
                interval > 0 and unprocessed and (len(unprocessed) >= interval or not target_live)
            ) or has_steering:
                saw_target_stopped = False
                outcome = await self.curate_settled_batch(workspace_id, unprocessed)
                if outcome.approved or not target_live:
                    continue
            if not target_live:
                if saw_target_stopped:
                    return
                saw_target_stopped = True
                continue
            saw_target_stopped = False
            with suppress(TimeoutError):
                await asyncio.wait_for(
                    self.wait_for_first_signal(
                        self.operator_interrupt.wait(),
                        self.stop_requested.wait(),
                        self.task.wait_for_stop(),
                    ),
                    timeout=2.0,
                )

    async def curate_settled_batch(
        self,
        workspace_id: str,
        batch_node_ids: Sequence[str],
    ) -> KnowledgeTurnOutcome:
        """Build `0..N` dossier for `batch_node_ids`, run `knowledge-1` + `Checker`, and advance watermark."""
        clean_batch = [nid.strip() for nid in batch_node_ids if nid.strip()]
        target_session = self.resolve_target_session_dir()
        target_kb_dir = self.resolve_target_knowledge_dir()
        dossier_file = (
            self.workflow_runtime_directory
            / "dossiers"
            / f"live-turn-{self.checkpoint.curation_turn_number + 1:03d}.md"
        )
        dossier_path, evidence_paths = await asyncio.to_thread(
            write_empirical_dossier,
            dossier_file,
            target_sessions=(target_session,),
            target_knowledge_dir=target_kb_dir,
            focus_node_ids=clean_batch,
            mode_label="live",
        )
        agent = await self.ensure_lead_member(workspace_id)
        if await self.rotate_lead_if_needed(agent):
            agent = await self.ensure_lead_member(workspace_id)
        batch_summary = (
            ", ".join(f"`#{n}`" for n in clean_batch) or "none (operator-steered curation pass)"
        )
        outcome = await self.execute_knowledge_turn_with_review(
            agent,
            template_name="knowledge/curate_batch.j2",
            prompt_context={
                "batch_node_ids": clean_batch,
                "processed_node_ids": list(self.checkpoint.processed_node_ids),
                "dossier_path": dossier_path,
            },
            dossier_path=dossier_path,
            evidence_paths=evidence_paths,
            register_lines=(
                f"- Newly settled empirical batch: {batch_summary}",
                f"- Previously processed nodes: `{len(self.checkpoint.processed_node_ids)}`",
                f"- Dossier on disk: `{dossier_path}`",
            ),
        )
        async with self._steering_lock:
            seen = set(self.checkpoint.processed_node_ids)
            if outcome.approved:
                for nid in clean_batch:
                    self.checkpoint.failed_node_attempts.pop(nid, None)
                    if nid not in seen:
                        self.checkpoint.processed_node_ids.append(nid)
                        seen.add(nid)
            else:
                for nid in clean_batch:
                    attempts = self.checkpoint.failed_node_attempts.get(nid, 0) + 1
                    if attempts >= _MAX_UNAPPROVED_CURATION_ATTEMPTS:
                        self.checkpoint.failed_node_attempts.pop(nid, None)
                        if nid not in seen:
                            self.checkpoint.processed_node_ids.append(nid)
                            seen.add(nid)
                        logger.warning(
                            "Advancing live knowledge watermark past #{} after {} unapproved curation attempts.",
                            nid,
                            attempts,
                        )
                    else:
                        self.checkpoint.failed_node_attempts[nid] = attempts
            self.save_checkpoint()
        await self.rotate_lead_if_needed(agent)
        return outcome
