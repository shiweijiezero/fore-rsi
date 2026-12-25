# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Resident single-coroutine attachment mounting `SidecarKnowledgeLiveWorkflow` onto parent sessions."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from typing import TYPE_CHECKING

from loguru import logger

from forersi.agent_runtimes import canonical_harness_name
from forersi.config import WorkflowConfig
from forersi.workflow_runtimes.subworkflows import subworkflows_directory
from forersi.workflow_runtimes.task import TaskRevision, TaskSubmission
from forersi.workflow_runtimes.task_state import resolve_exploration_cadence_policy

from ..agents import KnowledgeAgent
from ..dossier import collect_settled_empirical_node_ids
from .workflow import SidecarKnowledgeLiveWorkflow

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow
    from forersi.workflow_runtimes.subworkflows import SubworkflowResult
    from forersi.workflow_runtimes.task_pool_workflow import TaskPoolWorkflow
    from forersi.workflows.sidecar.checker.attach import AttachedCheckerSidecar

__all__ = [
    "ATTACHED_KNOWLEDGE_LIVE_SIDECAR_NAME",
    "AttachedKnowledgeLiveSidecar",
    "build_knowledge_live_sidecar_submission",
]

ATTACHED_KNOWLEDGE_LIVE_SIDECAR_NAME = "sidecar-knowledge-live"


class AttachedKnowledgeLiveSidecar:
    """Drive `<session>/subworkflows/sidecar-knowledge-live/` via one background `while` coroutine."""

    def __init__(
        self,
        parent: TaskPoolWorkflow,
        *,
        checker_sidecar: AttachedCheckerSidecar | None = None,
    ) -> None:
        self.parent = parent
        self.checker_sidecar = checker_sidecar
        self.wake_event = asyncio.Event()
        self.flush_event = asyncio.Event()
        self._start_lock = asyncio.Lock()
        self._curation_lock = asyncio.Lock()
        self.subworkflow: SidecarKnowledgeLiveWorkflow | None = None
        self.runner_task: asyncio.Task[SubworkflowResult] | None = None
        self.closing = False

    def notify_progress(self) -> None:
        """Signal that a parent empirical node settled or `knowledge_curation_interval` changed."""
        self.wake_event.set()

    def request_flush(self) -> None:
        """Request an immediate curation pass over all currently unsettled empirical nodes."""
        self.flush_event.set()
        self.wake_event.set()

    async def run(self) -> None:
        """Single background `while` loop comparing settled pool IDs against `processed_node_ids`."""
        self.wake_event.set()
        while (
            not self.closing
            and not self.parent.shutting_down
            and not self.parent.stop_requested.is_set()
            and not self.parent.task.should_stop
        ):
            await self.parent.wait_for_first_signal(
                self.wake_event.wait(),
                self.parent.stop_requested.wait(),
                self.parent.task.wait_for_stop(),
            )
            self.wake_event.clear()
            explicit = self.flush_event.is_set()
            self.flush_event.clear()
            with suppress(Exception):
                await self.maybe_curate(explicit_flush=explicit)

    async def flush_tail_before_closeout(self) -> bool:
        """Flush any remaining unprocessed settled empirical nodes before final task closeout."""
        if self.closing or self.parent.shutting_down or self.parent.stop_requested.is_set():
            return False
        interval = resolve_exploration_cadence_policy(
            self.parent.session_directory
        ).knowledge_curation_interval
        if interval <= 0 and not self.flush_event.is_set():
            return False
        self.flush_event.clear()
        try:
            return await self.maybe_curate(explicit_flush=True)
        except Exception as error:
            logger.warning("Closeout tail knowledge flush skipped after fault: {}", error)
            return False

    async def maybe_curate(self, *, explicit_flush: bool = False) -> bool:
        """Run one `curate_settled_batch` pass when `len(unprocessed) >= interval` or flushed."""
        async with self._curation_lock:
            if self.closing or self.parent.shutting_down or self.parent.task.current_task is None:
                return False
            interval = resolve_exploration_cadence_policy(
                self.parent.session_directory
            ).knowledge_curation_interval
            if interval <= 0 and not explicit_flush:
                return False
            settled_ids = await asyncio.to_thread(
                lambda: collect_settled_empirical_node_ids(self.parent.exploration_pool.list())
            )
            if not settled_ids:
                return False
            sub_wf = await self._ensure_started()
            if sub_wf is None:
                return False
            done_set = set(sub_wf.checkpoint.processed_node_ids)
            unprocessed = [nid for nid in settled_ids if nid not in done_set]
            if not unprocessed or (not explicit_flush and len(unprocessed) < interval):
                return False
            await sub_wf.curate_settled_batch(sub_wf.active_workspace_id, unprocessed)
            return True

    async def close(self) -> None:
        """Stop the resident `SidecarKnowledgeLiveWorkflow` cleanly when parent exits."""
        self.closing = True
        self.wake_event.set()
        sub_wf = self.subworkflow
        if sub_wf is not None:
            sub_wf.attached_close_event.set()
            sub_wf.request_operator_stop("Parent session closing")
        if self.runner_task is not None and not self.runner_task.done():
            with suppress(TimeoutError, asyncio.CancelledError, OSError, RuntimeError):
                await asyncio.wait_for(self.runner_task, timeout=10.0)
            if not self.runner_task.done():
                self.runner_task.cancel()
                await asyncio.gather(self.runner_task, return_exceptions=True)
        self.runner_task = None
        self.subworkflow = None

    async def _ensure_started(self) -> SidecarKnowledgeLiveWorkflow | None:
        """Lazily start `<session>/subworkflows/sidecar-knowledge-live/` on first curation batch."""
        async with self._start_lock:
            revision = self.parent.task.current_task
            if revision is None or self.closing:
                return None
            if (
                self.subworkflow is not None
                and self.runner_task is not None
                and not self.runner_task.done()
                and not self.subworkflow.shutting_down
            ):
                return self.subworkflow

            submission = build_knowledge_live_sidecar_submission(self.parent, revision)
            if submission is None:
                return None

            def configure(sub_base: BaseWorkflow) -> None:
                assert isinstance(sub_base, SidecarKnowledgeLiveWorkflow)
                sub_base.attached_parent = self.parent
                sub_base.parent_checker_sidecar = self.checker_sidecar
                sub_base.cached_standby_targets = self.parent.cached_standby_targets
                self.subworkflow = sub_base

            existing_record = (
                subworkflows_directory(self.parent.session_directory)
                / ATTACHED_KNOWLEDGE_LIVE_SIDECAR_NAME
                / WorkflowConfig.RUNTIME_DIR_NAME
                / WorkflowConfig.SESSION_RECORD_NAME
            )
            self.runner_task = asyncio.create_task(
                self.parent.run_subworkflow(
                    SidecarKnowledgeLiveWorkflow,
                    task=submission,
                    name=ATTACHED_KNOWLEDGE_LIVE_SIDECAR_NAME,
                    resume=True if existing_record.is_file() else None,
                    configure_workflow=configure,
                )
            )
            loop = asyncio.get_running_loop()
            deadline = loop.time() + 30.0
            while True:
                if self.subworkflow is not None and self.subworkflow.attached_ready.is_set():
                    return self.subworkflow
                if self.runner_task.done():
                    self.runner_task.result()
                    return None
                if loop.time() >= deadline:
                    raise TimeoutError("Timed out waiting for `sidecar-knowledge-live` startup.")
                await asyncio.sleep(0.02)


def build_knowledge_live_sidecar_submission(
    parent: TaskPoolWorkflow,
    revision: TaskRevision,
) -> TaskSubmission | None:
    """Derive a budget-neutral `TaskSubmission` for `SidecarKnowledgeLiveWorkflow`."""
    parent_sub = revision.task_submission
    effective_roles = parent.effective_team_roles(parent_sub.agent_team.roles)
    companion_allocs = parent.agent_scheduler.companion_allocations.get("Knowledge", ())
    raw_allocs = list(companion_allocs or effective_roles.get("Knowledge", ()))
    if raw_allocs and not any(a.quota != 0 for a in raw_allocs):
        return None
    if not raw_allocs:
        donors = [
            a
            for donor_role in ("Explorer", "Watchdog", "Supervisor", "Maintainer", "Experimenter")
            for a in effective_roles.get(donor_role, ())
            if a.quota != 0
        ]
        if not donors:
            return None
        raw_allocs = [
            donors[0].model_copy(
                update={"quota": 1, "specialty": "", "skills": (), "knowledge": ()}
            )
        ]

    knowledge_allocs = [
        alloc.model_copy(update={"quota": 1 if alloc.quota != 0 else 0})
        for alloc in raw_allocs
    ]
    default_harness = canonical_harness_name(parent.default_agent_config.harness)
    seen_models = {
        (
            canonical_harness_name(a.harness) if a.harness is not None else default_harness,
            a.model,
            a.effort,
        )
        for a in knowledge_allocs
    }
    for donor_role, donor_allocs in effective_roles.items():
        if donor_role in ("Coordinator", "Knowledge"):
            continue
        for donor in donor_allocs:
            donor_key = (
                canonical_harness_name(donor.harness)
                if donor.harness is not None
                else default_harness,
                donor.model,
                donor.effort,
            )
            if donor_key in seen_models:
                continue
            seen_models.add(donor_key)
            knowledge_allocs.append(
                donor.model_copy(
                    update={"quota": 0, "specialty": "", "skills": (), "knowledge": ()}
                )
            )

    sidecar_team = parent_sub.agent_team.model_copy(
        update={"roles": {KnowledgeAgent.role_name: knowledge_allocs}}
    )
    sidecar_constraints = parent_sub.constraints.model_copy(
        update={"time_budget": None, "token_budget": None, "cost_budget": None}
    )
    return parent_sub.model_copy(
        update={"agent_team": sidecar_team, "constraints": sidecar_constraints}
    )
