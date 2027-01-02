# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Task-layer `TaskDefaultWorkflow` uniting 3-step `Explorer` self-run loops, `ResourceManager`, and Stigmergy.

Coordinator (submit_task)
    --> ExplorerPoolDriver (EXPLORE <-> REFLECT + BLIND_CHECK, t = 0 full concurrency)
        +-- ResourceManagerDriver (MANAGE_RESOURCES <-> AWAIT_EVENT + <1s/$0 ResourceBroker)
        +-- AttachedCheckerSidecar (fresh cross-family blind promotion & stop checks)
        +-- AttachedWatchdogSidecar (anomaly-triggered steer & pool repair)
        +-> AttachedKnowledgeLiveSidecar (zero-idle-token empirical knowledge curation)
"""

from __future__ import annotations

import asyncio
import os
import sqlite3
import sys
from collections.abc import Awaitable, Callable, Coroutine, Mapping, Sequence
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from typing import Any, ClassVar, Literal, cast

from forersi.agent_runtimes import canonical_harness_name
from forersi.agent_runtimes.tools.tool_mcp import AgentTool, register_agent_tool
from forersi.agent_runtimes.usage.store import (
    resolve_canonical_member_target,
)
from forersi.config import AgentConfig, WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.utils.paths import remove_directory_tree
from forersi.utils.prompt_renderer import render_prompt_from_dirs
from forersi.workflow_runtimes import HandoffSection
from forersi.workflow_runtimes._run_settlement import (
    drain_tasks_uncancelled,
    run_teardown_sequence,
)
from forersi.workflow_runtimes._supervision import (
    FatalSessionError,
    OneForOneSupervisor,
    RestartPolicy,
)
from forersi.workflow_runtimes.agent_scheduler import AgentAllocation
from forersi.workflow_runtimes.base_agent import AgentState, BaseAgent
from forersi.workflow_runtimes.base_workflow import redact_worker_budget_figures
from forersi.workflow_runtimes.evaluation.report import (
    ExperimentResultRecord,
    private_eval_directory_for_session,
)
from forersi.workflow_runtimes.exploration_pool import (
    ACTIVE_EXPLORATION_STATUSES,
    SETTLED_EXPLORATION_STATUSES,
    ExplorationItem,
    ExplorationSubmission,
    find_affected_descendants,
)
from forersi.workflow_runtimes.exploration_pool import (
    record_markdown as render_exploration_record_markdown,
)
from forersi.workflow_runtimes.exploration_pool.task import TaskRevision, TaskStop
from forersi.workflow_runtimes.exploration_pool.task_state import (
    ExplorationCadencePolicy,
    resolve_default_knowledge_curation_interval,
    resolve_exploration_cadence_policy,
)
from forersi.workflow_runtimes.handoffs.turn_errors import AgentQuotaExhaustedError
from forersi.workflow_runtimes.knowledge.shared_docs import (
    NETWORK_REACHABILITY_ENV_VAR,
)
from forersi.workflow_runtimes.mailbox import CONTROL_CHANNEL_SESSION
from forersi.workflow_runtimes.monitoring.member_snapshot import build_saved_member_state_entry
from forersi.workflow_runtimes.monitoring.sidebar_panes import sync_workflow_sidebar_panes
from forersi.workflow_runtimes.task_pool_workflow import (
    SESSION_RECOVERY_COALESCE_KEY,
    TaskPoolWorkflow,
)
from forersi.workflow_runtimes.types import WatchdogPoolRepairResult, WorkflowState
from forersi.workflow_runtimes.workspaces.provisioning import (
    compute_workspace_fingerprint,
)
from forersi.workflow_runtimes.workspaces.reclamation import (
    reclaim_retired_workspaces,
)
from forersi.workflows.sidecar.checker.attach import AttachedCheckerSidecar
from forersi.workflows.sidecar.checker.checker import CheckerOutcome
from forersi.workflows.sidecar.knowledge.live.attach import AttachedKnowledgeLiveSidecar
from forersi.workflows.sidecar.watchdog.attach import run_attached_watchdog_sidecar

from . import KNOWLEDGE_DIR, PROMPTS_DIR
from .checkpoint import (
    EXPLORERS_WORKGROUP_NAME,
    RESOURCE_MANAGERS_WORKGROUP_NAME,
    TaskDefaultWorkflowCheckpoint,
    load_checkpoint,
    save_checkpoint,
)
from .explorer_driver import ExplorerPoolDriver
from .resource_manager_driver import (
    ResourceManagerDriver,
    cleanup_resource_managers_on_stop,
    clear_resource_cleanup_marker,
    grant_resource_cleanup_trust,
    reap_session_seat_cookies,
)
from .state_machine import ExplorerSlot, ExplorerStep, ResourceManagerStep
from .tools import CoordinatorAgent, ExplorerAgent, ResourceManagerAgent

__all__ = [
    "TaskDefaultWorkflow",
    "WorkflowValidationError",
]


class WorkflowValidationError(ValueError):
    """Intentional workflow submission rejection raised by `validate_*` hooks."""


class TaskDefaultWorkflow(TaskPoolWorkflow):
    """Task-layer workflow driven by 3-step `Explorer` self-run loops, `ResourceManager`, and Stigmergy."""

    workflow_name = "task-default"
    OPERATOR_INTENT_FILENAME: ClassVar[str] = "operator_intent.md"
    TARGET_PROFILE_FILENAME: ClassVar[str] = "target_profile.md"
    REFERENCE_LANDMARKS_FILENAME: ClassVar[str] = "reference_landmarks.json"
    prompts_dirs: ClassVar[tuple[Path, ...]] = (PROMPTS_DIR,)
    knowledge: ClassVar[tuple[str | Path, ...]] = ("general",)
    knowledge_dirs: ClassVar[tuple[Path, ...]] = (KNOWLEDGE_DIR,)
    uses_resident_coordinator: ClassVar[bool] = True
    supports_task_pool_controls: ClassVar[bool] = True
    declares_explicit_startup_ready: ClassVar[bool] = True
    explorer_quota_cap: int | None = None
    companion_role_names: ClassVar[frozenset[str]] = frozenset({"Checker", "Watchdog", "Knowledge"})
    required_team_role_names: ClassVar[tuple[str, ...]] = ("Explorer", "Checker")
    watchdog_preemptable_role_names: ClassVar[frozenset[str]] = frozenset(
        {
            ExplorerAgent.role_name,
            ResourceManagerAgent.role_name,
        }
    )

    exploration_roles = (ExplorerAgent,)
    agent_roles: ClassVar[Mapping[str, type[BaseAgent]]] = {
        CoordinatorAgent.role_name: CoordinatorAgent,
        ExplorerAgent.role_name: ExplorerAgent,
        ResourceManagerAgent.role_name: ResourceManagerAgent,
    }

    def __init__(
        self,
        config: WorkflowConfig,
        session_directory: Path,
        *,
        cache_directory: Path | None = None,
    ) -> None:
        super().__init__(config, session_directory, cache_directory=cache_directory)
        self.operator_intent_path = (
            self.session_directory / self.OPERATOR_INTENT_FILENAME
        ).resolve()
        self.target_profile_path = (self.session_directory / self.TARGET_PROFILE_FILENAME).resolve()
        self.reference_landmarks_path = (
            self.session_directory / self.REFERENCE_LANDMARKS_FILENAME
        ).resolve()
        self.private_eval_directory = private_eval_directory_for_session(self.session_directory)
        self.checkpoint = TaskDefaultWorkflowCheckpoint()
        self.coordinator: CoordinatorAgent | None = None

        self.explorer_quota_cap: int | None = type(self).explorer_quota_cap

        self.checker_sidecar = AttachedCheckerSidecar(
            self,
            parent_prompts_getter=self.active_prompts_dirs,
            validate_conclusion_fn=lambda item, outcome, summary: (
                self.validate_conclusion_submission(
                    item,
                    outcome=outcome,
                    analysis_summary=summary,
                )
            ),
        )
        self.knowledge_live_sidecar = AttachedKnowledgeLiveSidecar(self)
        self.resources = ResourceManagerDriver(self)
        self.explorers = ExplorerPoolDriver(self)
        self._active_pool_workspace_id: str | None = None
        self._pool_supervisor: OneForOneSupervisor | None = None
        self._pool_stop_event = asyncio.Event()

    # ------------------------------------------------------------------
    # Primary lifecycle entry points and offline session recovery
    # ------------------------------------------------------------------

    async def run_workflow(self, workspace_id: str) -> Literal[WorkflowState.STOPPED] | None:
        """Coordinate startup intake, resume recovery, dynamic worker pools, and attached sidecars."""
        if self.task.current_task is not None and not self.subworkflow_reparse_task:
            await self.apply_saved_task_quotas(self.task.current_task)
        if self.resume:
            self.restore_saved_state()
            if self.task.current_task is not None and not self.subworkflow_reparse_task:
                await self.apply_saved_task_quotas(self.task.current_task)

        needs_operator_update = (
            bool(workspace_id)
            and self.subworkflow_pane_prefix is None
            and self.resume
            and (self.task.recorded_stop is not None or self.prior_state == WorkflowState.COMPLETED)
        )
        self.awaiting_operator_update = needs_operator_update
        self.can_clear_task_stop = bool(self.resume)

        coordinator = await self.start_coordinator(
            CoordinatorAgent,
            workspace_id,
            saved_coordinator_name=self.checkpoint.coordinator_name,
        )
        if self.resume and not needs_operator_update:
            coordinator.add_to_inbox(
                self.build_resume_notice(needs_operator_update),
                coalesce_key=SESSION_RECOVERY_COALESCE_KEY,
            )

        self.subflow_tasks.spawn(
            "watch_session_maintenance",
            self.watch_session_maintenance,
            policy=RestartPolicy.PERMANENT,
        )
        self.subflow_tasks.spawn(
            "publish_task_reports",
            self.publish_task_reports,
            policy=RestartPolicy.PERMANENT,
        )
        needs_reparse = bool(self.subworkflow_reparse_task)
        if self.is_resident_coordinator_enabled():
            receive_task_worker = (
                self.spawn_coordinator_background_task(coordinator.receive_task())
                if needs_reparse
                else None
            )
            if not needs_reparse:
                self.start_resident_coordinator_loop(coordinator)
        else:
            receive_task_worker = self.spawn_coordinator_background_task(coordinator.receive_task())
        if needs_operator_update:
            self.spawn_coordinator_background_task(self.prompt_coordinator_for_resume_decision())

        if not needs_operator_update and (
            (self.task.current_task is not None and not needs_reparse)
            or self.config.task is not None
        ):
            await self.activate_from_coordinator()

        self.mark_startup_ready()
        await self.wait_until_active()
        if self.shutting_down or self.stop_requested.is_set():
            if (
                self.was_activated
                and self.task.recorded_stop is not None
                and not self.task.recorded_stop.is_budget_limit
                and not self.storage_abandoned
            ):
                return await self._finalize_pre_pool_terminal_stop()
            if not self.was_activated and self.prior_state is not None:
                return cast("Literal[WorkflowState.STOPPED] | None", self.prior_state)
            return WorkflowState.STOPPED

        if needs_reparse and receive_task_worker is not None:
            stop_task = asyncio.create_task(self.stop_requested.wait())
            try:
                await asyncio.wait(
                    {receive_task_worker, stop_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                stop_task.cancel()
                await asyncio.gather(stop_task, return_exceptions=True)
            if receive_task_worker.done() and not receive_task_worker.cancelled():
                if (err := receive_task_worker.exception()) is not None:
                    raise err
                self.subworkflow_reparse_task = False
                if self.is_resident_coordinator_enabled():
                    self.start_resident_coordinator_loop(coordinator)

        revision = self.task.current_task or await self.task.wait_for_revision()
        if revision is None or self.shutting_down or self.stop_requested.is_set():
            if (
                self.was_activated
                and self.task.recorded_stop is not None
                and not self.task.recorded_stop.is_budget_limit
                and not self.storage_abandoned
            ):
                return await self._finalize_pre_pool_terminal_stop()
            if not self.was_activated and self.prior_state is not None:
                return cast("Literal[WorkflowState.STOPPED] | None", self.prior_state)
            return WorkflowState.STOPPED

        self.was_activated = True
        self.awaiting_operator_update = False
        self.can_clear_task_stop = False
        clear_resource_cleanup_marker(self.session_directory)
        grant_resource_cleanup_trust(self.session_directory)
        if not self.subworkflow_reparse_task:
            await self.apply_saved_task_quotas(revision)
        self.sync_exploration_policy_from_revision()
        self._reconcile_unspawned_pool_quotas()
        self.task.start_clock()
        self.save_checkpoint()
        self.request_report_refresh()

        self._active_pool_workspace_id = workspace_id
        self._pool_stop_event = asyncio.Event()
        pool_supervisor = OneForOneSupervisor(
            name="task-default:pool",
            stop_event=self._pool_stop_event,
            cancel_on_exit=True,
            fatal_exceptions=(FatalSessionError, AgentQuotaExhaustedError),
        )
        self._pool_supervisor = pool_supervisor
        stop_waiter = asyncio.create_task(
            self.wait_for_first_signal(
                self.task.wait_for_stop(),
                self.stop_requested.wait(),
            )
        )
        settled_return: Literal[WorkflowState.STOPPED] | None = None
        try:
            async with pool_supervisor:
                self.ensure_worker_pool_capacity()
                self.publish_agent_states()
                await sync_workflow_sidebar_panes(self)
                await self.checker_sidecar.ensure_ready_if_enabled(revision)
                if not self.should_stop_execution():
                    pool_supervisor.spawn(
                        "attached-watchdog",
                        lambda: run_attached_watchdog_sidecar(self),
                        policy=RestartPolicy.PERMANENT,
                    )
                    pool_supervisor.spawn(
                        "attached-knowledge-live",
                        self.knowledge_live_sidecar.run,
                        policy=RestartPolicy.PERMANENT,
                    )
                    pool_supervisor.spawn(
                        "checker-spot-check-scheduler",
                        self.checker_sidecar.run_spot_check_scheduler,
                        policy=RestartPolicy.PERMANENT,
                    )
                    for idx, extra_coro in enumerate(
                        self.extra_subflow_workers(workspace_id, revision)
                    ):
                        pool_supervisor.create_task(extra_coro, name=f"extra-subflow-{idx}")

                fatal_waiter = asyncio.create_task(pool_supervisor.wait_fatal())
                try:
                    await asyncio.wait(
                        {stop_waiter, fatal_waiter},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    if not fatal_waiter.done():
                        fatal_waiter.cancel()
                        await asyncio.gather(fatal_waiter, return_exceptions=True)
                if pool_supervisor.fatal_error is not None:
                    raise pool_supervisor.fatal_error

                if (
                    self.config.drain_on_budget
                    and not self.shutting_down
                    and not self.stop_requested.is_set()
                    and self.task.recorded_stop is not None
                    and self.task.recorded_stop.is_budget_limit
                ):
                    pool_supervisor.disable_restarts()
                    self.subflow_tasks.disable_restarts()
                    active_workers = set(
                        (
                            *self.explorers.active_slot_tasks(),
                            *self.resources.active_worker_tasks(),
                        )
                    )
                    if active_workers:
                        operator_stop = asyncio.create_task(self.stop_requested.wait())
                        try:
                            while (
                                active_workers
                                and not self.shutting_down
                                and not self.stop_requested.is_set()
                            ):
                                done, _ = await asyncio.wait(
                                    {*active_workers, operator_stop},
                                    return_when=asyncio.FIRST_COMPLETED,
                                )
                                if operator_stop in done:
                                    break
                                for finished in done:
                                    active_workers.discard(finished)
                        finally:
                            if not operator_stop.done():
                                operator_stop.cancel()
                                await asyncio.gather(operator_stop, return_exceptions=True)
                self._pool_stop_event.set()
        finally:
            self._active_pool_workspace_id = None
            self._pool_supervisor = None
            self._pool_stop_event.set()
            active_exc = sys.exc_info()[1]
            self._latch_pool_primary_exit(active_exc)
            if active_exc is not None and not self._run_settlement.is_completed:
                self.pausing_on_shutdown = True
            self.explorers.clear_slot_tasks()
            wave_handles = self.resources.clear_worker_tasks()
            concluding_completed = self.is_concluding_as_completed(active_exc)

            async def _finalize_if_clean_exit() -> None:
                nonlocal settled_return
                if active_exc is None or (
                    isinstance(active_exc, asyncio.CancelledError) and not self.storage_abandoned
                ):
                    settled_return = await self.finalize_run_outcome()

            await run_teardown_sequence(
                lambda: drain_tasks_uncancelled((stop_waiter, *wave_handles), cancel=True),
                lambda: self.knowledge_live_sidecar.close(completed=concluding_completed),
                lambda: self.checker_sidecar.close(completed=concluding_completed),
                _finalize_if_clean_exit,
            )

        return settled_return

    async def _finalize_pre_pool_terminal_stop(self) -> Literal[WorkflowState.STOPPED] | None:
        self._latch_pool_primary_exit(None)
        settled_return: Literal[WorkflowState.STOPPED] | None = WorkflowState.STOPPED

        async def _finalize() -> None:
            nonlocal settled_return
            settled_return = await self.finalize_run_outcome()

        await run_teardown_sequence(_finalize)
        return settled_return

    def _latch_pool_primary_exit(self, active_exception: BaseException | None) -> None:
        if active_exception is not None:
            self._run_settlement.latch_exception(self, active_exception)
            return
        task_stop = self.task.recorded_stop
        if task_stop is None:
            outcome_text = (
                None
                if self._silent_operator_pause
                else (
                    self.operator_pause_reason
                    or "Workflow paused before completion. Run `forersi resume` to continue."
                )
            )
            self._run_settlement.latch_outcome(self, completed=False, report_outcome=outcome_text)
            return
        if task_stop.is_budget_limit:
            self._run_settlement.latch_outcome(
                self,
                completed=False,
                report_outcome=task_stop.reason,
            )
            self.mark_session_stopping_mode("pause")
            self.publish_agent_states(paused_all=True)
            return
        outcome_text = (
            f"{task_stop.reason}\n\n{task_stop.evidence}"
            if task_stop.evidence
            else task_stop.reason
        )
        self._run_settlement.latch_outcome(
            self,
            completed=task_stop.cause != "operator",
            report_outcome=outcome_text,
        )

    async def finalize_run_outcome(self) -> Literal[WorkflowState.STOPPED] | None:
        task_stop = self.task.recorded_stop
        if task_stop is None:
            self.save_checkpoint()
            if not self._silent_operator_pause:
                self.report_outcome = (
                    self.operator_pause_reason
                    or "Workflow paused before completion. Run `forersi resume` to continue."
                )
            return WorkflowState.STOPPED

        if task_stop.is_budget_limit:
            self.save_checkpoint()
            self.report_outcome = task_stop.reason
            return WorkflowState.STOPPED

        reason = task_stop.reason
        await self.cleanup_stopped_session_resources(
            self.session_directory,
            reason=f"Workflow finalized ({task_stop.cause}): {reason}",
            retire=False,
            reap_seat_cookies=False,
        )
        self.resources.clear_pending_timers()
        worker_reason = redact_worker_budget_figures(reason)
        for item in self.exploration_pool.list():
            if item.exploration_id and item.status in ACTIVE_EXPLORATION_STATUSES:
                baseline_ok = item.exploration_id == BASELINE_ID and (
                    not item.experiment_spec
                    or any(m.status == "valid" and m.value is not None for m in item.measurements)
                    or item.has_clean_experiment_result()
                )
                self.exploration_pool.update(
                    item.exploration_id,
                    status="mature" if baseline_ok else "retired",
                    branch_stop_reason=None if baseline_ok else worker_reason,
                )
        self.workgroups.clear_pending_inboxes()
        self.save_checkpoint()
        self.report_outcome = f"{reason}\n\n{task_stop.evidence}" if task_stop.evidence else reason
        reclaim_task = asyncio.create_task(
            asyncio.to_thread(
                reclaim_retired_workspaces,
                self.exploration_pool,
                self.workspaces_directory,
                shared_cache=self.shared_cache,
            )
        )
        await drain_tasks_uncancelled((reclaim_task,), cancel=False)
        return WorkflowState.STOPPED if task_stop.cause == "operator" else None

    async def after_run_teardown(self) -> None:
        """Sweep straggler session `FORERSI_SEAT_COOKIE` processes strictly after members close."""
        await super().after_run_teardown()
        task_stop = self.task.recorded_stop
        if not self.pausing_on_shutdown and task_stop is not None and not task_stop.is_budget_limit:
            await asyncio.to_thread(reap_session_seat_cookies, self.session_directory)

    async def close_workflow(self) -> None:
        self.watchdog_wake.set()
        concluding_completed = self.is_concluding_as_completed()
        await run_teardown_sequence(
            lambda: self.knowledge_live_sidecar.close(completed=concluding_completed),
            lambda: self.checker_sidecar.close(completed=concluding_completed),
            super().close_workflow,
        )

    @classmethod
    def validate_saved_session(cls, session_directory: Path) -> None:
        super().validate_saved_session(session_directory)
        try:
            load_checkpoint(session_directory)
        except (OSError, ValueError, KeyError, TypeError) as error:
            raise ValueError(
                f"Session {session_directory.name!r} uses an incompatible or corrupted saved format "
                f"({error}); delete it with 'forersi delete --session {session_directory.name}'."
            ) from error

    @classmethod
    async def cleanup_stopped_session_resources(
        cls,
        session_directory: Path,
        *,
        reason: str,
        retire: bool = False,
        reap_seat_cookies: bool = True,
    ) -> None:
        """Run optional stop-only `ResourceManager` cleanup and cookie reaping on explicit stop/delete."""
        await super().cleanup_stopped_session_resources(
            session_directory,
            reason=reason,
            retire=retire,
        )
        await cleanup_resource_managers_on_stop(
            session_directory,
            reason=reason,
            reap_seat_cookies=reap_seat_cookies,
        )
        if retire:
            priv_dir = private_eval_directory_for_session(session_directory)
            if priv_dir.exists():
                await asyncio.to_thread(remove_directory_tree, priv_dir, ignore_errors=True)

    @classmethod
    def _reset_paused_stop_checkpoint(cls, session_directory: Path) -> None:
        from forersi.workflow_runtimes.mailbox import SessionMailbox

        mailbox = SessionMailbox(session_directory)
        try:
            if mailbox.exists:
                mailbox.clear_pending()
        finally:
            mailbox.close()
        ckpt = load_checkpoint(session_directory)
        ckpt.pending_agent_inboxes.clear()
        ckpt.explorer_active_steps.clear()
        ckpt.slot_feedbacks.clear()
        ckpt.unbound_slot_steps.clear()
        save_checkpoint(session_directory, ckpt)

    # ------------------------------------------------------------------
    # Read-only session, quota, TUI, telemetry, and briefing queries
    # ------------------------------------------------------------------

    @property
    def active_pool_workspace_id(self) -> str | None:
        return self._active_pool_workspace_id

    def spawn_pool_worker_task(
        self,
        target: Coroutine[Any, Any, Any] | Callable[[], Awaitable[Any]],
        *,
        name: str | None = None,
        policy: RestartPolicy = RestartPolicy.TEMPORARY,
        on_crash_cleanup: Callable[[Exception], Awaitable[Any]] | None = None,
        group: str | None = None,
        escalate_when_group_empty: bool = False,
    ) -> asyncio.Task[Any]:
        """Register a supervised worker coroutine or factory inside `OneForOneSupervisor`."""
        sup = self._pool_supervisor
        if callable(target):
            factory = cast("Callable[[], Awaitable[Any]]", target)
            if sup is not None:
                return sup.spawn(
                    name or "pool-worker",
                    factory,
                    policy=policy,
                    on_crash_cleanup=on_crash_cleanup,
                    group=group,
                    escalate_when_group_empty=escalate_when_group_empty,
                )

            async def _run_factory() -> Any:
                return await factory()

            return asyncio.create_task(_run_factory(), name=name)
        coro = cast("Coroutine[Any, Any, Any]", target)
        if sup is not None:
            return sup.create_task(coro, name=name)
        return asyncio.create_task(coro, name=name)

    def has_settled_baseline(self) -> bool:
        """Return `True` when `#0` exists and has settled in `lineage.sqlite3`."""
        try:
            return self.exploration_pool.get(BASELINE_ID).status in SETTLED_EXPLORATION_STATUSES
        except FileNotFoundError:
            return False

    def enqueue_requested_direction(self, direction: str) -> None:
        """Persist one Coordinator/operator requested direction into `mailbox.sqlite3`."""
        cleaned = direction.strip()
        if not cleaned or self.storage_abandoned:
            return
        self.mailbox.enqueue_command(
            CONTROL_CHANNEL_SESSION,
            "requested_direction",
            source="coordinator",
            payload={"direction": cleaned},
            coalesce_key=f"requested_direction:{cleaned[:120]}",
        )

    def list_requested_directions(self) -> list[str]:
        """Return queued requested directions from `mailbox.sqlite3` in FIFO order."""
        if self.storage_abandoned:
            return []
        cmds = self.mailbox.peek_commands(
            CONTROL_CHANNEL_SESSION,
            kinds=("requested_direction",),
        )
        out: list[str] = []
        for cmd in cmds:
            raw_d = str(cmd.payload.get("direction") or "").strip()
            if raw_d and raw_d not in out:
                out.append(raw_d)
        return out

    def consume_requested_direction(self, direction: str) -> bool:
        """Acknowledge `direction` from `mailbox.sqlite3` once an Explorer opens a node for it."""
        cleaned = direction.strip()
        if not cleaned or self.storage_abandoned:
            return False
        cmds = self.mailbox.peek_commands(
            CONTROL_CHANNEL_SESSION,
            kinds=("requested_direction",),
        )
        matched = [
            cmd.command_id
            for cmd in cmds
            if str(cmd.payload.get("direction") or "").strip() == cleaned
        ]
        if not matched:
            return False
        return self.mailbox.ack_commands(command_ids=matched) > 0

    def ensure_worker_pool_capacity(self) -> None:
        """Align `ExplorerSlot` and `ResourceManager` coroutines and live `Explorer` extra tools with quotas."""
        self.explorers.ensure_slot_capacity(self.authorized_explorer_slots())
        if self.resources.ensure_worker_capacity(self.authorized_resource_manager_slots()):
            self.save_checkpoint()
        for slot in tuple(self.explorers.slots):
            live_agent = slot.agent
            if (
                live_agent is not None
                and not live_agent.agent_runtime.closed
                and not live_agent.state.is_terminal
            ):
                live_agent.sync_extra_role_tools(self.extra_role_tools(live_agent))

    def should_stop_execution(self) -> bool:
        return self.shutting_down or self.stop_requested.is_set() or self.task.should_stop

    def has_baseline_item(self) -> bool:
        try:
            self.exploration_pool.get(BASELINE_ID)
            return True
        except FileNotFoundError:
            return False

    def has_team_resource_manager(self) -> bool:
        """Return `True` when `ResourceManager` holds active quota in the current `TaskRevision`."""
        rev = self.task.current_task
        if rev is None:
            return self.workflow_name == "task-inference"
        eff = self.effective_revision_team_roles(rev)
        return any(a.quota != 0 for a in eff.get(ResourceManagerAgent.role_name, ()))

    def authorized_explorer_slots(self) -> int:
        raw_cap = self.agent_scheduler.max_role_slots(ExplorerAgent)
        cap = 4 if raw_cap is None else max(0, int(raw_cap))
        if self.explorer_quota_cap is not None:
            cap = min(cap, max(0, int(self.explorer_quota_cap)))
        return cap

    def authorized_resource_manager_slots(self) -> int:
        if not self.has_team_resource_manager():
            return 0
        raw_base = self.agent_scheduler.max_concurrent_role(ResourceManagerAgent)
        return 1 if raw_base == "unlimited" else max(0, int(raw_base))

    def effective_exploration_policy(self) -> ExplorationCadencePolicy:
        rev = self.task.current_task
        ckpt_data = self.checkpoint.model_dump(mode="json")
        policy = resolve_exploration_cadence_policy(
            self.session_directory,
            revision_payload=rev.task_submission.model_dump(mode="json")
            if rev is not None
            else None,
            revision_number=rev.revision_number if rev is not None else 0,
            checkpoint_data=ckpt_data,
        )
        if self.checkpoint.knowledge_curation_interval_override is None and (
            rev is None or rev.task_submission.constraints.knowledge_curation_interval is None
        ):
            dyn_kb = resolve_default_knowledge_curation_interval(
                self.session_directory,
                payload=rev.task_submission.model_dump(mode="json") if rev is not None else None,
                explorer_slots=self.authorized_explorer_slots(),
            )
            if dyn_kb != policy.knowledge_curation_interval:
                return replace(policy, knowledge_curation_interval=dyn_kb)
        return policy

    def sync_exploration_policy_from_revision(
        self,
        *,
        previous: TaskRevision | None = None,
        current: TaskRevision | None = None,
    ) -> None:
        self._sync_checkpoint_cadence_overrides(
            (
                "max_inflight_syntheses",
                "min_non_merge_nodes_between_syntheses",
                "knowledge_curation_interval",
            ),
            previous=previous,
            current=current,
        )
        if self.explorers.reset_slot_fault_counters():
            self.ensure_worker_pool_capacity()

    def apply_watchdog_exploration_policy(
        self,
        *,
        max_inflight_syntheses: int | None = None,
        min_non_merge_nodes_between_syntheses: int | None = None,
        knowledge_curation_interval: int | None = None,
    ) -> dict[str, int]:
        applied = self._apply_watchdog_cadence_overrides(
            max_inflight_syntheses=max_inflight_syntheses,
            min_non_merge_nodes_between_syntheses=min_non_merge_nodes_between_syntheses,
            knowledge_curation_interval=knowledge_curation_interval,
            persist_synthesis_fields=True,
        )
        if applied:
            self.explorers.wake_all()
            self.request_report_refresh()
        return applied

    async def retire_active_node(
        self,
        exploration_id: str,
        *,
        reason: str,
        sender: str,
    ) -> bool:
        return await self.explorers.retire_active_node(
            exploration_id,
            reason=reason,
            sender=sender,
        )

    def on_turn_active_work_committed(
        self,
        agent: BaseAgent,
        *,
        node_ids: Sequence[str],
        duration_seconds: float,
        step: str = "",
    ) -> None:
        """Buffer pre-node Explorer study time in memory; bound-node work lives in `activity.jsonl`."""
        _ = step
        if (
            self.storage_abandoned
            or agent.role_name != ExplorerAgent.role_name
            or duration_seconds <= 0.0
        ):
            return
        clean_ids = tuple(
            dict.fromkeys(nid.strip().lstrip("#") for nid in node_ids if nid and nid.strip())
        )
        if not clean_ids:
            self.explorers.record_prenode_work_seconds(agent, float(duration_seconds))

    def on_coordinator_resumed(self) -> None:
        if self.explorers.reset_slot_fault_counters():
            self.ensure_worker_pool_capacity()
        self.explorers.wake_all()
        self.resources.notify_event("workflow_resumed")

    def request_watchdog_review(self, reason: str, *, urgent: bool = False) -> None:
        """Enqueue a durable Watchdog wake in `mailbox.sqlite3` and signal `watchdog_wake`."""
        super().request_watchdog_review(reason, urgent=urgent)

    async def handle_approved_candidate_closeout(
        self,
        eid: str,
        item: ExplorationItem,
        *,
        is_base: bool,
        stop_confirmation: Any,
        reason: str,
    ) -> None:
        _ = eid, item, is_base
        if stop_confirmation is None:
            return
        cond = getattr(stop_confirmation, "stop_condition", None)
        ev = getattr(stop_confirmation, "reason", None) or reason
        await self.knowledge_live_sidecar.flush_tail_before_closeout()
        rev = self.task.current_task
        self.task.record_stop(
            TaskStop(
                cause="condition",
                reason=cond or "Verified final candidate deliverable",
                revision_number=rev.revision_number if rev is not None else 1,
                evidence=ev,
            )
        )
        self.save_checkpoint()

    def _iter_active_saved_member_specs(
        self,
    ) -> list[tuple[str, str, str, str, str | None, tuple[str, ...]]]:
        specs: list[tuple[str, str, str, str, str | None, tuple[str, ...]]] = []
        seen: set[tuple[str, str]] = set()
        desired_exp_slots = (
            self.explorers.desired_active_slots() if self.task.current_task is not None else 0
        )

        def add_explorer_spec(
            explorer_name: str,
            step_val: str | None,
            is_waiting: bool,
            active_id: str | None,
        ) -> None:
            pair = (EXPLORERS_WORKGROUP_NAME, explorer_name)
            if not explorer_name or pair in seen:
                return
            seen.add(pair)
            specs.append(
                (
                    EXPLORERS_WORKGROUP_NAME,
                    explorer_name,
                    ExplorerAgent.role_name,
                    "waiting" if is_waiting else "sleeping",
                    step_val if is_waiting else None,
                    (active_id,) if active_id else (),
                )
            )

        if self.explorers.slots:
            for slot in tuple(self.explorers.slots):
                if slot.agent is not None:
                    if slot.agent.state in (AgentState.RETIRED, AgentState.FAILED):
                        continue
                    explorer_name = slot.agent.agent_name
                else:
                    if not (
                        bool(slot.saved_agent_name)
                        or slot.active_item_id is not None
                        or slot.slot_index < desired_exp_slots
                    ):
                        continue
                    explorer_name = self.explorers.resolve_slot_seat_name(
                        slot.slot_index,
                        slot.saved_agent_name,
                    )
                add_explorer_spec(
                    explorer_name,
                    str(slot.state),
                    slot.is_waiting_externally,
                    slot.active_item_id,
                )
        else:
            saved_names = list(self.checkpoint.explorer_pool_agents)
            for idx in range(max(len(saved_names), desired_exp_slots)):
                explicit = saved_names[idx] if idx < len(saved_names) else None
                add_explorer_spec(
                    self.explorers.resolve_slot_seat_name(idx, explicit or None),
                    None,
                    False,
                    None,
                )

        if self.has_team_resource_manager():
            rm_names = self.resources.active_slot_agent_names() or list(
                self.checkpoint.resource_manager_pool_agents
            )
            for rm_name in rm_names:
                if not rm_name:
                    continue
                pair = (RESOURCE_MANAGERS_WORKGROUP_NAME, rm_name)
                if pair in seen:
                    continue
                seen.add(pair)
                is_waiting = self.resources.has_pending_checkin(rm_name)
                specs.append(
                    (
                        RESOURCE_MANAGERS_WORKGROUP_NAME,
                        rm_name,
                        ResourceManagerAgent.role_name,
                        "waiting" if is_waiting else "sleeping",
                        ResourceManagerStep.MANAGE_RESOURCES.value if is_waiting else None,
                        (),
                    )
                )
        return specs

    def paused_checkpoint_members(self) -> set[tuple[str, str]]:
        if self.prior_state == WorkflowState.COMPLETED and not self.active_event.is_set():
            return set()
        paused: set[tuple[str, str]] = set()
        coord_name = (
            self.coordinator.agent_name
            if self.coordinator is not None
            else self.checkpoint.coordinator_name
        )
        if coord_name:
            paused.add((self.config.GLOBAL_WORKGROUP_NAME, coord_name))
        for wg_name, ag_name, _, _, _, _ in self._iter_active_saved_member_specs():
            paused.add((wg_name, ag_name))
        return paused

    def saved_live_member_states(self) -> dict[tuple[str, str], str]:
        if self.prior_state == WorkflowState.COMPLETED and not self.active_event.is_set():
            return {}
        states: dict[tuple[str, str], str] = {}
        coord_name = (
            self.coordinator.agent_name
            if self.coordinator is not None
            else self.checkpoint.coordinator_name
        )
        if coord_name:
            states[self.config.GLOBAL_WORKGROUP_NAME, coord_name] = "ready"
        worker_paused = self.workers_paused_awaiting_resume
        for wg_name, ag_name, _, live_state, _, _ in self._iter_active_saved_member_specs():
            states[wg_name, ag_name] = "paused" if worker_paused else live_state
        return states

    def uninstantiated_member_state_entries(
        self,
        *,
        paused_all: bool = False,
    ) -> Sequence[dict[str, object]]:
        if self.prior_state == WorkflowState.COMPLETED and not self.active_event.is_set():
            return ()
        entries: list[dict[str, object]] = []
        for (
            wg_name,
            ag_name,
            role_name,
            live_state,
            step,
            item_ids,
        ) in self._iter_active_saved_member_specs():
            group = self.workgroups.workgroups_by_name.get(wg_name)
            if group is not None and ag_name in group.agents:
                continue
            entries.append(
                build_saved_member_state_entry(
                    self,
                    workgroup=wg_name,
                    agent_name=ag_name,
                    role_name=role_name,
                    state=live_state,
                    step=step,
                    item_ids=item_ids,
                    paused_all=paused_all,
                )
            )
        return entries

    def owns_workgroup_member_names_externally(self, workgroup_name: str) -> bool:
        return workgroup_name in (EXPLORERS_WORKGROUP_NAME, RESOURCE_MANAGERS_WORKGROUP_NAME)

    def bound_unspawned_member_names(self, workgroup_name: str) -> tuple[str, ...]:
        names: list[str] = list(super().bound_unspawned_member_names(workgroup_name))
        group = self.workgroups.workgroups_by_name.get(workgroup_name)
        if workgroup_name == EXPLORERS_WORKGROUP_NAME:
            if self.explorers.slots:
                names.extend(
                    slot.saved_agent_name for slot in self.explorers.slots if slot.saved_agent_name
                )
            else:
                names.extend(name for name in self.checkpoint.explorer_pool_agents if name)
        elif (
            workgroup_name == RESOURCE_MANAGERS_WORKGROUP_NAME and self.has_team_resource_manager()
        ):
            if self.resources.saved_agent_names:
                names.extend(self.resources.saved_agent_names)
            else:
                names.extend(self.checkpoint.resource_manager_pool_agents)
        return tuple(
            dict.fromkeys(
                name
                for name in names
                if name and (group is None or not group.is_member_retired(name))
            )
        )

    def saved_workgroup_member_names(self, workgroup_name: str) -> tuple[str, ...]:
        names: list[str] = list(self.bound_unspawned_member_names(workgroup_name))
        group = self.workgroups.workgroups_by_name.get(workgroup_name)
        if workgroup_name == EXPLORERS_WORKGROUP_NAME:
            names.extend(self.explorers.active_slot_agent_names())
        elif (
            workgroup_name == RESOURCE_MANAGERS_WORKGROUP_NAME and self.has_team_resource_manager()
        ):
            names.extend(self.resources.active_slot_agent_names())
        return tuple(
            dict.fromkeys(
                name
                for name in names
                if name and (group is None or not group.is_member_retired(name))
            )
        )

    def logical_workgroup_names(self) -> tuple[str, ...]:
        extra = [EXPLORERS_WORKGROUP_NAME]
        if self.has_team_resource_manager():
            extra.append(RESOURCE_MANAGERS_WORKGROUP_NAME)
        return tuple(dict.fromkeys((*super().logical_workgroup_names(), *extra)))

    def team_graph_metadata(self) -> dict[str, object]:
        items = self.exploration_pool.list()
        running_explorer_item_ids = {
            slot.active_item_id
            for slot in self.explorers.slots
            if slot.active_item_id
            and slot.agent is not None
            and slot.agent.state == AgentState.RUNNING
        }
        pending_conclusions = [
            it.exploration_id
            for it in items
            if it.exploration_id
            and it.status == "exploring"
            and (
                bool(it.experiment_result)
                or bool(it.measurements)
                or it.measured_at_seconds is not None
            )
            and it.exploration_id not in running_explorer_item_ids
        ]
        pending_reviews = [
            f"#{it.exploration_id}"
            for it in items
            if it.exploration_id and it.status == "pending_confirmation"
        ]
        authors = {
            it.exploration_id: it.explorer_name
            for it in items
            if it.exploration_id and it.explorer_name
        }
        desired = self.explorers.desired_active_slots() if self.task.current_task else 0
        active_explorers = sum(
            1
            for s in self.explorers.slots
            if s.agent is not None and s.agent.state == AgentState.RUNNING
        )
        meta: dict[str, object] = {
            "pending_explorer_slots": max(0, desired - len(self.explorers.slots)),
            "queued_experiment_ids": [],
            "pending_conclusion_ids": pending_conclusions,
            "experiment_authors": authors,
            "authored_workgroups": [EXPLORERS_WORKGROUP_NAME],
            "control_pools": ["watchdogs", "checkers", "knowledge"],
            "active_resource_leases": self.resources.broker.active_lease_count(),
        }
        if self.task.current_task is not None:
            meta["explorer_slots"] = [active_explorers, self.authorized_explorer_slots()]
        pool_queues: dict[str, list[str]] = {}
        if pending_reviews:
            pool_queues["checkers"] = pending_reviews
        if pending_reqs := self.resources.broker.pending_requests_snapshot():
            pool_queues[RESOURCE_MANAGERS_WORKGROUP_NAME] = [
                f"{r['requester_seat']}:{r['need']}" for r in pending_reqs
            ]
        if pool_queues:
            meta["pool_queues"] = pool_queues
        return meta

    def active_workflow_source(self) -> str:
        return str(self.config.workflow_name)

    def active_prompts_dirs(self) -> tuple[Path, ...]:
        return tuple(Path(p).resolve() for p in self.prompts_dirs)

    def default_compaction_reanchor_paths(self, target_agent: BaseAgent) -> tuple[Path, ...]:
        priority = [
            path
            for path in (
                self.target_profile_path,
                self.knowledge_store.session_index_path,
                self.reference_landmarks_path,
                self.exploration_map_path,
            )
            if path.is_file()
        ]
        for extra in super().compaction_reanchor_paths(target_agent):
            if len(priority) >= 6:
                break
            if extra not in priority:
                priority.append(extra)
        return tuple(priority)

    # ------------------------------------------------------------------
    # State mutations, checkpointing, and Watchdog actions
    # ------------------------------------------------------------------

    def live_protected_workspace_ids(self) -> set[str]:
        protected = super().live_protected_workspace_ids()
        for slot in tuple(self.explorers.slots):
            if slot.active_item_id:
                protected.add(slot.active_item_id)
        checker_sidecar = getattr(self, "checker_sidecar", None)
        if checker_sidecar is not None and hasattr(checker_sidecar, "active_review_node_ids"):
            protected.update(checker_sidecar.active_review_node_ids())
        return protected

    def resolve_saved_member_agent_config(
        self,
        role_name: str,
        agent_name: str,
        *,
        preferred_harness: str | None = None,
    ) -> AgentConfig | None:
        base_cfg = super().resolve_saved_member_agent_config(
            role_name,
            agent_name,
            preferred_harness=preferred_harness,
        )
        if preferred_harness is not None or role_name not in (
            ExplorerAgent.role_name,
            ResourceManagerAgent.role_name,
        ):
            return base_cfg
        is_explorer = role_name == ExplorerAgent.role_name
        role_cls = ExplorerAgent if is_explorer else ResourceManagerAgent
        role_quotas = self.agent_scheduler.role_quotas_snapshot(role_cls)
        first_healthy = next(
            (
                s
                for s, lim in tuple(role_quotas.items())
                if lim != 0 and not self.agent_scheduler.is_pair_exhausted(s[0], s[1])
            ),
            None,
        )
        if not is_explorer:
            rm_slot = next(
                (
                    s
                    for s in tuple(self.resources._slots.values())
                    if s.seat_name == agent_name or s.saved_agent_name == agent_name
                ),
                None,
            )
            pref = (
                rm_slot.preferred_settings[0]
                if (rm_slot is not None and rm_slot.preferred_settings is not None)
                else None
            )
            prof = (
                rm_slot.preferred_settings[1]
                if (rm_slot is not None and rm_slot.preferred_settings is not None)
                else None
            )
            if pref is None and base_cfg is not None:
                pref = (canonical_harness_name(base_cfg.harness), base_cfg.model, base_cfg.effort)
            chosen = (
                pref
                if (
                    pref is not None
                    and role_quotas.get(pref, 0) != 0
                    and not self.agent_scheduler.is_pair_exhausted(pref[0], pref[1])
                )
                else (first_healthy or pref)
            )
            if chosen is None or chosen[1] is None:
                return base_cfg
            return AgentConfig(
                harness=chosen[0],
                model=chosen[1],
                effort=chosen[2],
                max_subagents=base_cfg.max_subagents if base_cfg is not None else None,
                auto_compact_tokens=self.agent_scheduler.auto_compact_tokens,
                specialty=prof[0] if prof is not None else (base_cfg.specialty if base_cfg else ""),
                skills=prof[1] if prof is not None else (base_cfg.skills if base_cfg else ()),
                knowledge=prof[2] if prof is not None else (base_cfg.knowledge if base_cfg else ()),
            )
        slot = next(
            (
                s
                for s in tuple(self.explorers.slots)
                if self.explorers.resolve_slot_seat_name(s.slot_index, s.saved_agent_name)
                == agent_name
            ),
            None,
        )
        if slot is None and not any(s[1] is not None for s in tuple(role_quotas)):
            return base_cfg
        pref = slot.preferred_settings if slot is not None else None
        if pref is None and slot is not None and slot.active_item_id:
            with suppress(FileNotFoundError):
                if m := self.exploration_pool.get(slot.active_item_id).explorer_model:
                    pref = next(
                        (s for s, lim in tuple(role_quotas.items()) if lim != 0 and s[1] == m),
                        None,
                    )
        if pref is None and base_cfg is not None:
            pref = (canonical_harness_name(base_cfg.harness), base_cfg.model, base_cfg.effort)
        chosen = (
            pref
            if (
                pref is not None
                and role_quotas.get(pref, 0) != 0
                and not self.agent_scheduler.is_pair_exhausted(pref[0], pref[1])
            )
            else (first_healthy or pref)
        )
        if chosen is None or chosen[1] is None:
            return base_cfg
        prof = slot.preferred_profile if slot is not None else None
        return AgentConfig(
            harness=chosen[0],
            model=chosen[1],
            effort=chosen[2],
            max_subagents=base_cfg.max_subagents if base_cfg is not None else None,
            auto_compact_tokens=self.agent_scheduler.auto_compact_tokens,
            specialty=prof[0] if prof is not None else (base_cfg.specialty if base_cfg else ""),
            skills=prof[1] if prof is not None else (base_cfg.skills if base_cfg else ()),
            knowledge=prof[2] if prof is not None else (base_cfg.knowledge if base_cfg else ()),
        )

    def snapshot_checkpoint_for_save(self) -> TaskDefaultWorkflowCheckpoint | None:
        if self.storage_abandoned:
            return None
        retired_records = self._collect_checkpoint_retired_records(self.checkpoint.retired_records)
        self.checkpoint = self.checkpoint.model_copy(
            update={
                "agent_name_counters": dict(self.agent_scheduler.agent_name_counters),
                "coordinator_name": self.workgroups.global_workgroup.saved_agent_names.get(
                    CoordinatorAgent.role_name,
                    self.checkpoint.coordinator_name,
                ),
                "resource_manager_initialized": self.resources.initialized,
                "resource_manager_pool_agents": self.resources.snapshot_agent_names(),
                "explorer_pool_agents": self.explorers.snapshot_agent_names(),
                "explorer_active_steps": self.explorers.snapshot_active_steps(),
                "unbound_slot_steps": self.explorers.snapshot_unbound_slot_steps(),
                "slot_feedbacks": self.explorers.snapshot_slot_feedbacks(),
                "pending_agent_inboxes": self.workgroups.snapshot_pending_inboxes(),
                "retired_records": retired_records,
                "coordinator_settled_event_ids": list(self.coordinator_settled_event_ids),
                "coordinator_decision_log": list(self.coordinator_decision_log),
            }
        )
        return self.checkpoint

    def flush_checkpoint_snapshot(self, snapshot: TaskDefaultWorkflowCheckpoint) -> None:
        if self.storage_abandoned:
            return
        self.task.flush_elapsed()
        save_checkpoint(self.session_directory, snapshot)

    def save_checkpoint(self) -> None:
        snapshot = self.snapshot_checkpoint_for_save()
        if snapshot is not None:
            self.flush_checkpoint_snapshot(snapshot)

    async def save_checkpoint_async(self) -> None:
        snapshot = self.snapshot_checkpoint_for_save()
        if snapshot is not None:
            await asyncio.to_thread(self.flush_checkpoint_snapshot, snapshot)

    def enqueue_coordinator_followup_directions(
        self,
        directions: Sequence[str],
        *,
        source_summary: str = "",
    ) -> None:
        """Push resident `Coordinator` follow-up directions into `mailbox.sqlite3` and wake slots."""
        cleaned = [d.strip() for d in directions if d and d.strip()]
        if not cleaned:
            return
        claimed = {
            s.suggested_direction
            for s in tuple(self.explorers.slots)
            if s.active_item_id is None and s.suggested_direction
        }
        for direction in cleaned:
            if direction not in claimed:
                self.enqueue_requested_direction(direction)
        _ = source_summary
        self.explorers.wake_all()

    def restore_saved_state(self) -> None:
        self.checkpoint = load_checkpoint(self.session_directory)
        self._restore_common_checkpoint_fields(
            self.checkpoint,
            coordinator_role_name=CoordinatorAgent.role_name,
        )
        self.sync_exploration_policy_from_revision()
        self.resources.restore_from_checkpoint()
        self.explorers.restore_from_checkpoint()
        if any(slot.saved_agent_name for slot in self.explorers.slots):
            self.workgroups.ensure(EXPLORERS_WORKGROUP_NAME)
        if self.resources.saved_agent_names:
            self.workgroups.ensure(RESOURCE_MANAGERS_WORKGROUP_NAME)

    async def relay_operator_intent_update(
        self,
        notice: str,
        *,
        sender: str = "coordinator",
    ) -> list[str]:
        from forersi.workflow_runtimes.mailbox import MessagePriority

        cleaned = notice.strip()
        if not cleaned or self.shutting_down:
            return []
        delivered: list[str] = []
        for slot in tuple(self.explorers.slots):
            if slot.agent is not None and not slot.agent.agent_runtime.closed:
                full_name = slot.agent.get_full_name()
                slot.agent.add_to_inbox(
                    cleaned,
                    sender=sender,
                    coalesce_key="operator_intent_update",
                    recipient=full_name,
                    priority=MessagePriority.OPERATOR,
                )
                delivered.append(full_name)
            else:
                seat_short = self.explorers.resolve_slot_seat_name(
                    slot.slot_index,
                    slot.saved_agent_name,
                )
                full_name = f"{EXPLORERS_WORKGROUP_NAME}/{seat_short}"
                self.mailbox.enqueue_message(
                    full_name,
                    sender=sender,
                    body=cleaned,
                    recipient=full_name,
                    priority=MessagePriority.OPERATOR,
                    coalesce_key="operator_intent_update",
                )
                delivered.append(full_name)
        for seat_name in self.resources.active_slot_agent_names():
            full_name = f"{RESOURCE_MANAGERS_WORKGROUP_NAME}/{seat_name}"
            self.mailbox.enqueue_message(
                full_name,
                sender=sender,
                body=cleaned,
                recipient=full_name,
                priority=MessagePriority.OPERATOR,
                coalesce_key="operator_intent_update",
            )
            delivered.append(full_name)
        if self.watchdog_sidecar_running:
            self.request_watchdog_review("operator_intent_updated")
        self.explorers.wake_all()
        self.resources.notify_event("operator_intent_updated")
        self.save_checkpoint()
        return delivered

    def notify_operator_direction_queued(
        self,
        notice: str,
        *,
        sender: str = "coordinator",
    ) -> list[str]:
        _ = sender
        if not notice.strip() or self.shutting_down:
            return []
        self.explorers.wake_all()
        self.save_checkpoint()
        return []

    async def reconcile_live_quota_recovery(self) -> bool:
        recovered = await super().reconcile_live_quota_recovery()
        if not recovered or self.shutting_down:
            return recovered
        if (checker_sub := self.checker_sidecar.subworkflow) is not None:
            await checker_sub.agent_scheduler.sync_exhaustion_from(self.agent_scheduler)
            if hasattr(checker_sub, "notify_checker_pool_waiters"):
                await checker_sub.notify_checker_pool_waiters()
        if self.knowledge_live_sidecar.subworkflow is not None:
            await self.knowledge_live_sidecar.subworkflow.agent_scheduler.sync_exhaustion_from(
                self.agent_scheduler
            )
        self.notify_knowledge_curation_progress()
        await self.explorers.rotate_over_quota_idle_agents()
        await self.resources.rotate_over_quota_idle_agents()
        self.explorers.wake_all()
        self.resources.notify_event("quota_recovered")
        self.coordinator_wake_event.set()
        return True

    async def _notify_experiment_resources_updated(self, revision: TaskRevision) -> None:
        if not self.has_team_resource_manager() or self.shutting_down:
            return
        units = revision.task_submission.constraints.resources.experiment_resources.units
        if units:
            unit_list = ", ".join(f"`{uid}`" for uid in sorted(units))
            units_clause = f" ({len(units)} unit(s): {unit_list})"
        else:
            units_clause = " (no explicit units declared)"
        notice = (
            f"Task revision #{revision.revision_number} updated "
            f"`constraints.resources.experiment_resources`{units_clause}. "
            "Re-probe hardware and update `publish_resource_catalog` accordingly."
        )
        rm_group = self.workgroups.ensure(RESOURCE_MANAGERS_WORKGROUP_NAME)
        live_by_name: dict[str, BaseAgent] = {
            member.agent_name: member
            for member in rm_group.agents.values()
            if not member.agent_runtime.closed
            and member.state not in (AgentState.RETIRED, AgentState.FAILED)
        }
        notified: set[str] = set()
        for agent_name, member in live_by_name.items():
            full_name = member.get_full_name()
            await self.deliver_agent_notice(
                member,
                notice,
                sender="coordinator",
                steer=False,
                recipient=full_name,
            )
            notified.add(agent_name)
        for seat_name in self.resources.active_slot_agent_names():
            if not seat_name or seat_name in notified:
                continue
            rm_group.stash_saved_inbox(
                seat_name,
                [
                    {
                        "sender": "coordinator",
                        "message": notice,
                        "recipient": f"{RESOURCE_MANAGERS_WORKGROUP_NAME}/{seat_name}",
                    }
                ],
            )
            notified.add(seat_name)
        self.resources.notify_event("experiment_resources_updated")

    async def on_coordinator_task_revised(
        self,
        previous: TaskRevision,
        current: TaskRevision,
    ) -> None:
        self.sync_exploration_policy_from_revision(previous=previous, current=current)
        self.ensure_worker_pool_capacity()
        await self.checker_sidecar.ensure_ready_if_enabled(current)
        await self.knowledge_live_sidecar.sync_with_parent(current)
        self.notify_knowledge_curation_progress()
        await self.explorers.rotate_over_quota_idle_agents()
        await self.resources.rotate_over_quota_idle_agents()
        resources_changed = (
            previous.task_submission.constraints.resources.experiment_resources
            != current.task_submission.constraints.resources.experiment_resources
        )
        if resources_changed:
            await self._notify_experiment_resources_updated(current)
        self.watchdog_wake.set()
        if not self.same_task_requirements(previous, current):
            notice = (
                f"Task requirements updated to revision #{current.revision_number} in "
                f"`{self.operator_intent_path}`."
            )
            await self.relay_operator_intent_update(notice, sender="coordinator")
            return
        self.explorers.wake_all()
        self.resources.notify_event()
        self.save_checkpoint()

    def _reconcile_unspawned_pool_quotas(self) -> None:
        if self.task.current_task is None or self.subworkflow_reparse_task:
            return
        self.explorers._trim_idle_slots(self.authorized_explorer_slots())
        self.checkpoint.explorer_pool_agents = self.explorers.snapshot_agent_names()
        desired_rm = self.authorized_resource_manager_slots()
        trimmed = self.resources._trim_unspawned_over_quota_saved_names(desired_rm)
        scaled_up = self.resources.ensure_saved_slot_names(desired_rm)
        if trimmed or scaled_up:
            self.checkpoint.resource_manager_pool_agents = list(self.resources.saved_agent_names)
            self.save_checkpoint()

    async def on_paused_external_task_revision(self, revision: TaskRevision) -> None:
        prior_revision = (
            self.task.task_revisions[-2] if len(self.task.task_revisions) >= 2 else None
        )
        await self.apply_saved_task_quotas(revision)
        self.sync_exploration_policy_from_revision(previous=prior_revision, current=revision)
        self._reconcile_unspawned_pool_quotas()
        self.publish_agent_states()
        await sync_workflow_sidebar_panes(self)

    async def on_external_task_revision(self, revision: TaskRevision) -> None:
        prior_revision = (
            self.task.task_revisions[-2] if len(self.task.task_revisions) >= 2 else None
        )
        await super().on_external_task_revision(revision)
        self.sync_exploration_policy_from_revision(previous=prior_revision, current=revision)
        self.ensure_worker_pool_capacity()
        await self.checker_sidecar.ensure_ready_if_enabled(revision)
        await self.knowledge_live_sidecar.sync_with_parent(revision)
        self.notify_knowledge_curation_progress()
        await self.explorers.rotate_over_quota_idle_agents()
        await self.resources.rotate_over_quota_idle_agents()
        resources_changed = (
            prior_revision is not None
            and prior_revision.task_submission.constraints.resources.experiment_resources
            != revision.task_submission.constraints.resources.experiment_resources
        )
        if resources_changed:
            await self._notify_experiment_resources_updated(revision)
        self.watchdog_wake.set()
        self.explorers.wake_all()
        self.resources.notify_event()
        self.save_checkpoint()

    def notify_team_message_received(
        self,
        *,
        direct: bool,
        urgent: bool,
        target: str | None = None,
    ) -> None:
        if not direct:
            return
        wg_part, sep, _ = (target or "").partition("/")
        clean_wg = wg_part.strip() if sep else ""
        if clean_wg == self.config.GLOBAL_WORKGROUP_NAME:
            super().notify_team_message_received(direct=direct, urgent=urgent, target=target)
        elif clean_wg == EXPLORERS_WORKGROUP_NAME:
            self.explorers.wake_all()
        elif clean_wg == RESOURCE_MANAGERS_WORKGROUP_NAME:
            self.resources.notify_event("teammate_message")
        else:
            super().notify_team_message_received(direct=direct, urgent=urgent, target=target)
            self.explorers.wake_all()
            self.resources.notify_event("teammate_message")

    async def execute_watchdog_steers(
        self,
        steers: Mapping[str, str],
        *,
        sender: str,
        preempt: bool = True,
    ) -> list[str]:
        delivered: list[str] = []
        woke_explorer = False
        woke_rm = False
        workgroup_members = tuple(
            member for wg in tuple(self.workgroups.values()) for member in wg.agents.values()
        )
        eligible_members = tuple(
            m
            for m in dict.fromkeys(
                (
                    *tuple(self.agent_scheduler.active_agents),
                    *workgroup_members,
                )
            )
            if not m.agent_runtime.closed
            and m.state not in (AgentState.RETIRED, AgentState.FAILED)
            and m.role_name in self.watchdog_preemptable_role_names
        )
        members_by_full = {m.get_full_name(): m for m in eligible_members}
        live_canonical = tuple(members_by_full)
        for raw_target, text in steers.items():
            target = raw_target.strip().strip("\"'`").strip()
            matched_full = resolve_canonical_member_target(target, live_canonical)
            member = members_by_full.get(matched_full) if matched_full is not None else None
            if member is not None:
                full_name = member.get_full_name()
                if preempt:
                    await member.preempt_and_steer(text, sender=sender)
                    delivered.append(full_name)
                elif await self.deliver_agent_notice(
                    member,
                    text,
                    sender=sender,
                    steer=False,
                    recipient=full_name,
                ):
                    delivered.append(full_name)
                if member.role_name == ExplorerAgent.role_name:
                    woke_explorer = True
                elif member.role_name == ResourceManagerAgent.role_name:
                    woke_rm = True
                continue

            slot = self._match_watchdog_explorer_slot(target)
            if slot is not None:
                saved_short = self.explorers.resolve_slot_seat_name(
                    slot.slot_index,
                    slot.saved_agent_name,
                )
                slot.saved_agent_name = saved_short
                full_name = f"{EXPLORERS_WORKGROUP_NAME}/{saved_short}"
                exp_group = self.workgroups.ensure(EXPLORERS_WORKGROUP_NAME)
                exp_group.stash_saved_inbox(
                    saved_short,
                    [{"sender": sender, "message": text, "recipient": full_name}],
                )
                self.save_checkpoint()
                delivered.append(full_name)
                woke_explorer = True
                continue

            rm_short = self._match_watchdog_resource_manager_seat(target)
            if rm_short is not None:
                if (worker_idx := self.resources._worker_index_for_seat(rm_short)) is not None:
                    self.resources._set_worker_saved_agent_name(worker_idx, rm_short)
                full_name = f"{RESOURCE_MANAGERS_WORKGROUP_NAME}/{rm_short}"
                rm_group = self.workgroups.ensure(RESOURCE_MANAGERS_WORKGROUP_NAME)
                rm_group.stash_saved_inbox(
                    rm_short,
                    [{"sender": sender, "message": text, "recipient": full_name}],
                )
                self.save_checkpoint()
                delivered.append(full_name)
                woke_rm = True
        if woke_explorer:
            self.explorers.wake_all()
        if woke_rm:
            self.resources.notify_event("watchdog_steer")
        return delivered

    def _match_watchdog_explorer_slot(self, target: str) -> ExplorerSlot | None:
        if ExplorerAgent.role_name not in self.watchdog_preemptable_role_names:
            return None
        clean = target.strip().strip("\"'`").strip()
        if not clean:
            return None
        item_token = clean.lstrip("#") if clean.startswith("#") else ""
        slots = tuple(self.explorers.slots)
        slot_by_canonical: dict[str, ExplorerSlot] = {}
        for slot in slots:
            if slot.agent is not None and clean in (
                slot.agent.get_full_name(),
                slot.agent.agent_name,
            ):
                return slot
            default_short = (
                slot.agent.agent_name
                if slot.agent is not None
                and slot.agent.state not in (AgentState.RETIRED, AgentState.FAILED)
                else self.explorers.resolve_slot_seat_name(slot.slot_index, slot.saved_agent_name)
            )
            full_key = f"{EXPLORERS_WORKGROUP_NAME}/{default_short}"
            slot_by_canonical[full_key] = slot
            aliases = {
                default_short,
                full_key,
                f"slot-{slot.slot_index}",
                f"{EXPLORERS_WORKGROUP_NAME}/slot-{slot.slot_index}",
                f"explorer-{slot.slot_index + 1}",
                f"{EXPLORERS_WORKGROUP_NAME}/explorer-{slot.slot_index + 1}",
            }
            if clean in aliases:
                return slot
            if item_token and slot.active_item_id == item_token:
                return slot
        resolved_full = resolve_canonical_member_target(clean, tuple(slot_by_canonical))
        return slot_by_canonical.get(resolved_full) if resolved_full is not None else None

    def _match_watchdog_resource_manager_seat(self, target: str) -> str | None:
        if ResourceManagerAgent.role_name not in self.watchdog_preemptable_role_names:
            return None
        clean = target.strip().strip("\"'`").strip()
        if not clean:
            return None
        slot_names = self.resources.active_slot_agent_names()
        if not slot_names:
            return None
        canonical_by_full = {
            f"{RESOURCE_MANAGERS_WORKGROUP_NAME}/{short_name}": short_name
            for short_name in slot_names
        }
        resolved_full = resolve_canonical_member_target(clean, tuple(canonical_by_full))
        return canonical_by_full.get(resolved_full) if resolved_full is not None else None

    async def execute_watchdog_pool_repair(
        self,
        *,
        invalidate_node_ids: Sequence[str],
        demote_mature_node_ids: Sequence[str],
        role_quotas: Mapping[str, int | Literal["unlimited"]],
        reason: str,
        invalidate_node_labels: Mapping[str, Sequence[str]] | None = None,
    ) -> WatchdogPoolRepairResult:
        """Apply verified whole-node or label-scoped invalidation, `mature` demotion, or quota repair."""
        invalidated, demoted = self._apply_watchdog_pool_mutations(
            invalidate_node_ids=invalidate_node_ids,
            demote_mature_node_ids=demote_mature_node_ids,
            reason=reason,
        )
        partially_invalidated: dict[str, tuple[str, ...]] = {}
        for raw_id, raw_labels in (invalidate_node_labels or {}).items():
            eid = raw_id.strip().lstrip("#")
            clean_labels = [lbl.strip() for lbl in raw_labels if str(lbl).strip()]
            if not eid or not clean_labels:
                continue
            with suppress(FileNotFoundError):
                affected_conds = self.exploration_pool.invalidate_measurements(
                    eid,
                    f"Watchdog invalidated label(s) {', '.join(clean_labels)}: {reason}",
                    conditions=clean_labels,
                    retire=False,
                    invalidated_by="watchdogs/watchdog",
                )
                if affected_conds:
                    partially_invalidated[eid] = tuple(affected_conds)
        if invalidated:
            await self.explorers.handle_invalidated_nodes(
                invalidated,
                reason=reason,
                sender="watchdogs/watchdog",
            )
        updated_quotas = await self.apply_watchdog_role_quotas(
            role_quotas,
            required_role_names=self.required_team_role_names,
        )
        if updated_quotas:
            self.explorers.reset_slot_fault_counters()
            self.ensure_worker_pool_capacity()
            if rev := self.task.current_task:
                await self.checker_sidecar.ensure_ready_if_enabled(rev)
            self.notify_knowledge_curation_progress()
            self.watchdog_wake.set()
            await self.explorers.rotate_over_quota_idle_agents()
            await self.resources.rotate_over_quota_idle_agents()
            self.resources.notify_event("quota_updated")
        self.explorers.wake_all()
        if invalidated or demoted or partially_invalidated or updated_quotas:
            self.save_checkpoint()
        if demoted or partially_invalidated:
            self.notify_knowledge_curation_progress()
            self.request_report_refresh()
        all_mutated = [*invalidated, *demoted, *partially_invalidated]
        descendants = (
            tuple(
                f"#{d.exploration_id} ({d.status})"
                for d in find_affected_descendants(self.exploration_pool.list(), all_mutated)
                if d.exploration_id
            )
            if all_mutated
            else ()
        )
        return WatchdogPoolRepairResult(
            invalidated_node_ids=tuple(invalidated),
            demoted_mature_node_ids=tuple(demoted),
            partially_invalidated_node_labels=partially_invalidated,
            affected_descendants=descendants,
            updated_role_quotas=dict(updated_quotas),
        )

    # ------------------------------------------------------------------
    # Public Custom Workflow SDK hooks (`docs/workflows.md`)
    # ------------------------------------------------------------------

    def compaction_reanchor_paths(self, agent: BaseAgent) -> tuple[Path, ...]:
        if agent.role_name == "Checker":
            return ()
        return self.default_compaction_reanchor_paths(agent)

    def handoff_sections(self, agent: BaseAgent) -> tuple[HandoffSection, ...]:
        if agent.role_name == "Checker":
            return ()
        return super().handoff_sections(agent)

    def effective_team_roles(
        self,
        roles: Mapping[str, Sequence[AgentAllocation]],
    ) -> dict[str, list[AgentAllocation]]:
        return {
            name: list(allocs)
            for name, allocs in roles.items()
            if name != CoordinatorAgent.role_name
        }

    def extra_role_tools(self, agent: BaseAgent) -> Sequence[AgentTool]:
        """Mount `request_resource`/`release_resource` onto `Explorer` ONLY when `ResourceManager` is active."""
        extra = list(super().extra_role_tools(agent))
        if isinstance(agent, ExplorerAgent) and self.has_team_resource_manager():
            extra.append(register_agent_tool(agent.request_resource))
            extra.append(register_agent_tool(agent.release_resource))
        return tuple(extra)

    def extra_subflow_workers(
        self,
        workspace_id: str,
        start_revision: TaskRevision,
    ) -> Sequence[Coroutine[Any, Any, object]]:
        _ = workspace_id, start_revision
        return ()

    def validate_direction_submission(
        self,
        submission: ExplorationSubmission,
        record_markdown: str | None = None,
    ) -> None:
        effective_record = (
            render_exploration_record_markdown(
                ExplorationItem(**submission.model_dump(), status="exploring")
            )
            if record_markdown is None
            else record_markdown
        )
        if not effective_record.strip():
            raise WorkflowValidationError(
                "Provide a non-empty mechanism hypothesis and expected net delta in `description`."
            )
        if (
            submission.code_workspace_path is not None
            and not Path(submission.code_workspace_path).expanduser().is_dir()
        ):
            raise WorkflowValidationError(
                f"Declared `code_workspace_path` does not exist on disk: `{submission.code_workspace_path}`."
            )

    def validate_conclusion_submission(
        self,
        item: ExplorationItem,
        *,
        outcome: CheckerOutcome | None = None,
        analysis_summary: str = "",
        conclusion_markdown: str | None = None,
        allow_drifted_retirement: bool = False,
    ) -> None:
        """Validate workspace integrity, post-measurement `git write-tree` drift, and promotion gates."""
        _ = analysis_summary, conclusion_markdown
        if outcome in ("retire", "revise"):
            return

        bypass_precheck_drift = outcome is None and allow_drifted_retirement
        retire_hint = (
            " Or pass `for_retirement=True` to `submit_for_check` if abandoning this branch for "
            "blind Checker `retire`."
            if outcome is None
            else ""
        )
        action_label = (
            "submit"
            if outcome is None
            else ("promote" if outcome == "mature" else f"settle as `{outcome}`")
        )
        if not bypass_precheck_drift and item.drifted_during_measurement():
            raise WorkflowValidationError(
                f"Cannot {action_label} `#{item.exploration_id}` because its workspace "
                "fingerprint drifted from the measured checkout. Re-run evaluation and call "
                f"`submit_result` on the current code first.{retire_hint}"
            )

        live_fp: str | None = None
        if item.code_workspace_path:
            ws_dir = Path(item.code_workspace_path).expanduser()
            if not ws_dir.is_dir():
                if not bypass_precheck_drift:
                    raise WorkflowValidationError(
                        f"Cannot {action_label} `#{item.exploration_id}` because its checkout "
                        f"`{item.code_workspace_path}` is missing on disk.{retire_hint}"
                    )
            else:
                latest_res_fp = next(
                    (
                        rec.workspace_fingerprint
                        for rec in reversed(item.experiment_results)
                        if rec.workspace_fingerprint
                    ),
                    None,
                )
                has_eval_evidence = bool(
                    item.verified_workspace_fingerprint
                    or latest_res_fp
                    or item.submitted_workspace_fingerprint
                    or item.measurements
                    or item.experiment_results
                )
                if has_eval_evidence and not bypass_precheck_drift:
                    live_fp = compute_workspace_fingerprint(ws_dir.resolve())
                    if (
                        item.verified_workspace_fingerprint
                        and live_fp != item.verified_workspace_fingerprint
                    ):
                        raise WorkflowValidationError(
                            f"Cannot {action_label} `#{item.exploration_id}` because live "
                            f"checkout `{ws_dir}` (`{live_fp}`) was edited after the last "
                            f"`submit_result` (`{item.verified_workspace_fingerprint}`). Re-run "
                            f"and call `submit_result` or revert unmeasured edits first.{retire_hint}"
                        )
                    if latest_res_fp and live_fp != latest_res_fp:
                        raise WorkflowValidationError(
                            f"Cannot {action_label} `#{item.exploration_id}` because live "
                            f"checkout `{ws_dir}` (`{live_fp}`) was edited after the latest "
                            f"`submit_result` (`{latest_res_fp}`). Re-run and call `submit_result` "
                            f"or revert unmeasured edits first.{retire_hint}"
                        )
                    if (
                        item.submitted_workspace_fingerprint
                        and (outcome is not None or item.measurements or item.experiment_results)
                        and live_fp != item.submitted_workspace_fingerprint
                    ):
                        raise WorkflowValidationError(
                            f"Cannot {action_label} `#{item.exploration_id}` because live "
                            f"checkout `{ws_dir}` (`{live_fp}`) differs from submitted fingerprint "
                            f"(`{item.submitted_workspace_fingerprint}`). Re-run `submit_result` "
                            f"or revert unmeasured edits first.{retire_hint}"
                        )

        if outcome is None:
            return

        if outcome == "reference":
            has_valid_measurement = any(
                m.status == "valid" and m.value is not None for m in item.measurements
            )
            if (
                has_valid_measurement
                and item.code_workspace_path
                and (
                    item.verified_workspace_fingerprint is None
                    or (live_fp is not None and live_fp != item.verified_workspace_fingerprint)
                )
            ):
                raise WorkflowValidationError(
                    f"Cannot settle `#{item.exploration_id}` as `reference` while retaining "
                    "`valid` measurements without a matching verified workspace fingerprint "
                    f"(`live={live_fp}`, `verified={item.verified_workspace_fingerprint}`)."
                )
            return

        # `outcome == "mature"` hard gates:
        has_results = bool(item.experiment_results)
        has_measurements = bool(item.measurements)
        if (
            not has_results
            and has_measurements
            and not any(m.status == "valid" and m.value is not None for m in item.measurements)
        ):
            raise WorkflowValidationError(
                f"Cannot promote `#{item.exploration_id}` to `mature` when recorded "
                "measurements contain only diagnostic/`reference`, failed, or empty values; "
                "settle as `reference` or send back with `revise` for a full canonical evaluation."
            )
        if has_results:
            latest_non_diagnostic_by_label: dict[str, ExperimentResultRecord] = {}
            for rec in item.experiment_results:
                if rec.kind != "diagnostic":
                    latest_non_diagnostic_by_label[rec.label] = rec
            has_passing_canonical = any(
                rec.kind == "canonical"
                and not rec.workspace_drifted
                and not any(v is False for v in rec.checks.values())
                for rec in latest_non_diagnostic_by_label.values()
            )
            if not has_passing_canonical:
                raise WorkflowValidationError(
                    f"Cannot promote `#{item.exploration_id}` to `mature` without at least one "
                    "passing `kind='canonical'` experiment result (diagnostic, fast-screen, "
                    "early-stopped, or failing runs settle as `reference` or `revise`)."
                )
            failed_non_diagnostic = [
                label
                for label, rec in latest_non_diagnostic_by_label.items()
                if rec.kind != "canonical"
                or rec.workspace_drifted
                or any(v is False for v in rec.checks.values())
            ]
            if failed_non_diagnostic:
                labels_text = ", ".join(f"`{lbl}`" for lbl in failed_non_diagnostic)
                raise WorkflowValidationError(
                    f"Cannot promote `#{item.exploration_id}` to `mature` because the latest "
                    f"non-diagnostic experiment result for {labels_text} was `early_stopped`, "
                    "drifted, or had failing checks."
                )

    def effective_sidebar_wait_target(
        self,
        agent: BaseAgent,
        state: str | None = None,
    ) -> str:
        if self.shutting_down:
            return ""
        eff_state = state if state is not None else self.effective_sidebar_state(agent)
        if eff_state not in ("waiting", "queued", "sleeping"):
            return ""
        for slot in tuple(self.explorers.slots):
            if slot.agent is agent:
                nid = slot.active_item_id
                if slot.state == ExplorerStep.BLIND_CHECK and nid:
                    return f"review:#{nid}"
                if eff_state == "queued":
                    return "slot"
                break
        if agent.role_name == ResourceManagerAgent.role_name and eff_state in ("waiting", "queued"):
            return "resources"
        if agent.role_name == "Checker" and eff_state in ("waiting", "queued"):
            with suppress(OSError, sqlite3.Error):
                for it in self.exploration_pool.list():
                    if it.exploration_id and it.status == "pending_confirmation":
                        return f"review:#{it.exploration_id}"
            return "review"
        return super().effective_sidebar_wait_target(agent, eff_state)

    def extra_prompt_context(self) -> dict[str, object]:
        policy = self.effective_exploration_policy()
        return {
            "session_directory": self.session_directory,
            "workspaces_directory": self.workspaces_directory,
            "exploration_map_path": self.exploration_map_path,
            "pool_directory": self.exploration_pool.directory.resolve(),
            "shared_cache": self.shared_cache,
            "research_dir": self.research_directory,
            "research_repos_dir": self.research_repos_dir,
            "research_literature_dir": self.research_literature_dir,
            "research_manifest_path": (self.research_directory / "manifest.jsonl").resolve(),
            "infra_dir": self.infra_directory,
            "profiling_dir": self.profiling_directory,
            "resources_dir": self.resources.broker.resources_dir,
            "catalog_path": self.resources.broker.catalog_path,
            "operator_intent_path": self.operator_intent_path,
            "operator_intent_exists": self.operator_intent_path.is_file(),
            "target_profile_path": self.target_profile_path,
            "target_profile_exists": self.target_profile_path.is_file(),
            "reference_landmarks_path": self.reference_landmarks_path,
            "reference_landmarks_exists": self.reference_landmarks_path.is_file(),
            "knowledge_index_exists": self.knowledge_store.session_index_path.is_file(),
            "network_reachability": (
                os.environ.get(NETWORK_REACHABILITY_ENV_VAR, "").strip().lower()
                or (
                    self.checkpoint.network_reachability
                    if self.checkpoint.network_reachability != "offline"
                    else ""
                )
                or "unknown"
            ),
            "knowledge_store": self.knowledge_store,
            "reference_sessions": self.reference_sessions,
            "session_skills": self.session_skills,
            "session_skills_directory": (
                (self.session_skills_root / "skills").resolve() if self.session_skills else None
            ),
            "session_knowledge": self.session_knowledge,
            "session_knowledge_directory": (
                self.session_knowledge_root.resolve() if self.session_knowledge else None
            ),
            "has_resource_manager": self.has_team_resource_manager(),
            "exploration_policy": policy,
            "max_inflight_syntheses": policy.max_inflight_syntheses,
            "min_non_merge_nodes_between_syntheses": policy.min_non_merge_nodes_between_syntheses,
            "knowledge_curation_interval": policy.knowledge_curation_interval,
        }

    def render_role_prompt(
        self,
        template: str,
        context: Mapping[str, object] | None = None,
        *,
        exploration_id: str | None = None,
    ) -> str:
        _ = exploration_id
        merged: dict[str, object] = {
            **self.extra_prompt_context(),
            **(context or {}),
        }
        self._apply_coordinator_prompt_defaults(template, merged)
        return render_prompt_from_dirs(template, self.prompts_dirs, merged)
