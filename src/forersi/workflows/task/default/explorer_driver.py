# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""5-step `EXPLORER_STATE_GRAPH` driver with single-source SQLite recovery and blind-check gating.

Drives `1..20` symmetric `ExplorerSlot` coroutines across `STUDY <-> REFLECT <-> WORK <-> AWAIT_EXPERIMENT`
plus sole settlement gate `BLIND_CHECK -> (STUDY | REFLECT | WORK)`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Collection
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING, Any

from loguru import logger

from forersi.agent_runtimes import canonical_harness_name
from forersi.agent_runtimes.usage.transcript_heritage import resolve_logical_seat_identity
from forersi.reporting import BASELINE_ID
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes._supervision import RestartPolicy
from forersi.workflow_runtimes.base_agent import AgentState, BaseAgent
from forersi.workflow_runtimes.exploration_pool import (
    ACTIVE_EXPLORATION_STATUSES,
    SETTLED_EXPLORATION_STATUSES,
    ExplorationItem,
    StaleNodeStateError,
)
from forersi.workflow_runtimes.exploration_pool import task_state as _ts
from forersi.workflow_runtimes.handoffs import briefing as _br
from forersi.workflow_runtimes.handoffs import turn_errors as _te
from forersi.workflow_runtimes.knowledge.shared_docs import (
    NATIVE_SEARCH_HARNESSES,
    probe_network_reachability,
)
from forersi.workflow_runtimes.monitoring.sidebar_panes import sync_workflow_sidebar_panes
from forersi.workflow_runtimes.workspaces import provisioning as _prov
from forersi.workflow_runtimes.workspaces import reclamation as _reclaim
from forersi.workflows.sidecar.checker.checker import PublicationCandidateSpec

from .checkpoint import (
    EXPERIMENTERS_WORKGROUP_NAME,
    EXPLORERS_WORKGROUP_NAME,
)
from .state_machine import (
    EXPLORER_STATE_GRAPH,
    ExplorerSlot,
    ExplorerStep,
    PendingCheckSubmission,
    collect_peer_slot_activities,
    compute_desired_active_explorers,
)
from .tools import ExplorerAgent

if TYPE_CHECKING:
    from .workflow import TaskDefaultWorkflow

__all__ = ["ExplorerPoolDriver"]

_MAX_FAULT_BACKOFF_SECONDS = 60.0


class ExplorerPoolDriver:
    """Single owner of `ExplorerSlot` coroutines, slot scaling, and 5-step `EXPLORER_STATE_GRAPH` turns."""

    def __init__(self, workflow: TaskDefaultWorkflow) -> None:
        self.workflow = workflow
        self.slots: list[ExplorerSlot] = []
        self._slot_wake = asyncio.Event()
        self._slot_tasks: dict[int, asyncio.Task[None]] = {}
        self._slot_locks: dict[int, asyncio.Lock] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self.node_allocation_lock = asyncio.Lock()
        self._checker_fault_streaks: dict[str, int] = {}

    def _capture_loop(self) -> asyncio.AbstractEventLoop | None:
        with suppress(RuntimeError):
            loop = asyncio.get_running_loop()
            if not loop.is_closed():
                self._loop = loop
                return loop
        return self._loop

    def _run_on_loop_threadsafe(self, callback: Callable[[], object]) -> None:
        running: asyncio.AbstractEventLoop | None = None
        with suppress(RuntimeError):
            running = asyncio.get_running_loop()
        if running is not None:
            if not running.is_closed():
                self._loop = running
            callback()
            return
        loop = self._loop
        if loop is not None and not loop.is_closed():
            with suppress(RuntimeError):
                loop.call_soon_threadsafe(callback)
            return
        callback()

    def _slot_lock(self, slot_index: int) -> asyncio.Lock:
        return self._slot_locks.setdefault(slot_index, asyncio.Lock())

    # Primary 5-step slot loop

    async def run_slot_loop(self, slot: ExplorerSlot, workspace_id: str) -> None:
        """Drive `slot` across `STUDY <-> REFLECT <-> WORK <-> AWAIT_EXPERIMENT` and `BLIND_CHECK`."""
        self._capture_loop()
        wf, guard = self.workflow, _te.MemberTurnFaultGuard()
        try:
            while not wf.should_stop_execution() and slot in self.slots:
                if await self._sleep_if_ineligible(slot, wake=self._slot_wake):
                    continue
                if slot.state == ExplorerStep.AWAIT_EXPERIMENT:
                    await self._run_await_experiment_step(slot)
                    continue
                if slot.state == ExplorerStep.BLIND_CHECK:
                    if slot.agent is not None:
                        slot.agent.bound_slot, slot.agent.step_next_state = slot, None
                    wf.publish_agent_states()
                    await self.execute_blind_check_step(slot, slot.agent)
                    wf.save_checkpoint()
                    wf.publish_agent_states()
                    continue
                if (agent := await self._acquire_runnable_agent(slot, workspace_id)) is None:
                    continue
                if slot.state == ExplorerStep.REFLECT and await self._rotate_slot_agent_if_needed(
                    slot, agent
                ):
                    continue
                agent.bound_slot, agent.step_next_state = slot, None
                if (
                    slot.state in (ExplorerStep.STUDY, ExplorerStep.REFLECT)
                    and slot.active_item_id is None
                    and slot.suggested_direction is None
                    and (queued_dirs := wf.list_requested_directions())
                ):
                    claimed_dirs = {
                        s.suggested_direction
                        for s in self.slots
                        if s is not slot and s.active_item_id is None and s.suggested_direction
                    }
                    next_dir = next(
                        (d for d in queued_dirs if d not in claimed_dirs),
                        None,
                    )
                    if next_dir is not None:
                        slot.suggested_direction = next_dir
                await self._run_llm_step_turn(slot, agent, fault_guard=guard)
        except Exception as err:
            if not wf.should_stop_execution():
                self._handoff_baseline_owner_if_phase_a(
                    slot,
                    reason=f"terminal slot loop failure: {err}",
                )
            raise
        finally:
            returned_dir = slot.active_item_id is None and self._return_direction(slot)
            if returned_dir and not wf.should_stop_execution():
                self.wake_all()

    def _baseline_startup_state(self) -> tuple[bool, bool]:
        """Derive `(baseline_runnable, baseline_settled)` strictly from SQLite `#0`."""
        pool = self.workflow.exploration_pool
        item: ExplorationItem | None = None
        with suppress(FileNotFoundError):
            item = pool.get(BASELINE_ID)
        if item is None:
            return False, False
        baseline_settled = item.status in SETTLED_EXPLORATION_STATUSES
        if baseline_settled:
            return True, True
        baseline_runnable = bool(
            item.status != "exploring"
            or item.measurements
            or item.experiment_results
            or item.has_clean_experiment_result()
            or _prov.is_populated_checkout_directory(item.code_workspace_path)
            or _reclaim.resolve_parent_checkout_source(pool, BASELINE_ID) is not None
        )
        return baseline_runnable, False

    def _effective_baseline_owner_slot_index(self, authorized_slots: int) -> int:
        """Return the valid Phase-A baseline owner slot index within `[0, authorized_slots)`."""
        if authorized_slots <= 1:
            return 0
        raw = int(self.workflow.checkpoint.baseline_owner_slot_index)
        if 0 <= raw < authorized_slots:
            return raw
        return 0

    def _handoff_baseline_owner_if_phase_a(
        self,
        failed_slot: ExplorerSlot,
        *,
        reason: str,
    ) -> bool:
        """Transfer Phase-A `#0` ownership to the next healthy slot if the owner seat faults."""
        wf = self.workflow
        baseline_runnable, _ = self._baseline_startup_state()
        if baseline_runnable:
            return False
        auth = wf.authorized_explorer_slots()
        if auth <= 1:
            return False
        current_owner = self._effective_baseline_owner_slot_index(auth)
        if failed_slot.slot_index != current_owner:
            return False
        by_index = {s.slot_index: s for s in self.slots}
        candidates = [(current_owner + offset) % auth for offset in range(1, auth)]

        def _health_rank(idx: int) -> tuple[int, int, int]:
            cand = by_index.get(idx)
            if cand is None:
                return (0, 0, candidates.index(idx))
            is_terminal = int(
                cand.agent is not None
                and (cand.agent.agent_runtime.closed or cand.agent.state.is_terminal)
            )
            return (is_terminal, cand.consecutive_local_isolations, candidates.index(idx))

        next_owner = min(candidates, key=_health_rank)
        wf.checkpoint.baseline_owner_slot_index = next_owner
        if failed_slot.active_item_id == BASELINE_ID:
            target_slot = by_index.get(next_owner)
            if target_slot is not None and target_slot.active_item_id is None:
                target_slot.active_item_id = BASELINE_ID
                target_slot.state = ExplorerStep.WORK
                target_slot.feedback = (
                    f"Took over baseline #0 from slot #{failed_slot.slot_index} ({reason})."
                )
                failed_slot.active_item_id = None
                failed_slot.pending_check = None
                failed_slot.experiment_return_step = None
                failed_slot.state = self.default_reset_origin()
        wf.save_checkpoint()
        wf.publish_agent_states()
        self.wake_all()
        logger.warning(
            "Handed off Phase-A baseline #0 ownership from slot #{} to slot #{}: {}",
            current_owner,
            next_owner,
            reason,
        )
        return True

    async def _sleep_if_ineligible(self, slot: ExplorerSlot, *, wake: asyncio.Event) -> bool:
        """Park `slot` at 0 tokens when over cap, gated in Phase A, or awaiting closeout."""
        wf = self.workflow
        auth = wf.authorized_explorer_slots()
        baseline_runnable, baseline_settled = self._baseline_startup_state()
        desired = self._desired_active_slots_for(
            authorized_max_slots=auth,
            baseline_runnable=baseline_runnable,
            baseline_settled=baseline_settled,
        )
        owner_idx = self._effective_baseline_owner_slot_index(auth)
        group = wf.workgroups.workgroups_by_name.get(EXPLORERS_WORKGROUP_NAME)
        seat = (
            slot.agent.agent_name
            if slot.agent
            else self.resolve_slot_seat_name(slot.slot_index, slot.saved_agent_name)
        )
        reserved = wf.saved_workgroup_member_names(EXPLORERS_WORKGROUP_NAME)
        has_mail = baseline_runnable and (
            bool(slot.agent and slot.agent.inbox)
            or bool(
                group
                and group.has_saved_inbox_for(
                    seat, role_prefix="explorer", extra_reserved_names=reserved
                )
            )
        )
        idle = slot.active_item_id is None
        paused_by_zero_quota = auth <= 0 and not slot.state.is_external_wait
        if paused_by_zero_quota:
            over_cap = True
        elif not baseline_runnable:
            over_cap = idle and slot.slot_index != owner_idx
        else:
            over_cap = (
                idle and slot.slot_index >= desired and not (has_mail and slot.slot_index < auth)
            )
        if not over_cap:
            return False

        if idle and self._return_direction(slot):
            wf.save_checkpoint()
            self.wake_all()
        is_overflow = idle and slot.slot_index >= auth
        if slot.agent and (
            is_overflow
            or paused_by_zero_quota
            or wf.agent_scheduler.is_agent_over_quota(slot.agent)
        ):
            async with self._slot_lock(slot.slot_index):
                if (
                    paused_by_zero_quota
                    and slot.active_item_id is not None
                    and slot.agent is not None
                ):
                    ag = slot.agent
                    if not (
                        ag.foreground_turn_lock.locked()
                        or ag.agent_runtime.turn_active
                        or ag.state.is_terminal
                    ):
                        await self._handoff_slot_seat(
                            slot,
                            ag,
                            reason=(
                                f"Explorer quota paused to 0 while holding #{slot.active_item_id}"
                            ),
                            planned=False,
                        )
                        slot.preferred_settings = slot.preferred_profile = None
                else:
                    await self._retire_slot_agent_if_over_quota(
                        slot, force_overflow=(is_overflow or paused_by_zero_quota)
                    )
        if is_overflow and slot.agent is None and self.slots and self.slots[-1] is slot:
            self._trim_idle_slots(auth, allow_current_task=True)
            wf.save_checkpoint()
            wf.publish_agent_states()
            await sync_workflow_sidebar_panes(wf)
            return True
        wf.publish_agent_states()
        if slot.agent is None:
            await sync_workflow_sidebar_panes(wf)
        await wf.wait_for_first_signal(
            wake.wait(), wf.stop_requested.wait(), wf.task.wait_for_stop()
        )
        return True

    async def _acquire_runnable_agent(
        self, slot: ExplorerSlot, workspace_id: str
    ) -> ExplorerAgent | None:
        wf = self.workflow
        try:
            agent = await self.ensure_slot_agent(slot, workspace_id)
            if (
                slot.state in (ExplorerStep.STUDY, ExplorerStep.REFLECT)
                and slot.active_item_id is None
                and agent.needs_boundary_seat_account_switch()
            ):
                await agent.apply_pending_seat_account_switch()
        except _te.AgentQuotaExhaustedError as err:
            if isinstance(err.agent, ExplorerAgent):
                await self.handle_explorer_quota_failover(slot, err.agent, err)
                return None
            wf.save_checkpoint()
            wf.publish_agent_states()
            if wf.agent_scheduler.has_healthy_role_quota(ExplorerAgent):
                return None
            raise
        if slot.agent is not agent or agent.agent_runtime.closed or agent.state.is_terminal:
            slot.agent = None if slot.agent is agent else slot.agent
            return None
        return agent

    async def retire_active_node(
        self,
        exploration_id: str,
        *,
        reason: str,
        sender: str,
    ) -> bool:
        """Retire an active non-baseline node cleanly under single-owner slot locking."""
        if exploration_id == BASELINE_ID:
            return False
        wf = self.workflow
        pool = wf.exploration_pool
        try:
            live_item = pool.get(exploration_id)
        except FileNotFoundError:
            return False
        if live_item.status not in ("exploring", "queued_for_experiment", "experimenting"):
            return False
        stop_reason = f"Spot-check retirement ({sender}): {reason}"

        # Snapshot actively claimed Experimenters before retiring SQLite/queue rows so we can
        # cleanly preempt solo evaluators (reclaiming remote process trees) without breaking batches.
        claimed_experimenters: list[tuple[BaseAgent, list[str]]] = []
        exp_group = wf.workgroups.get(EXPERIMENTERS_WORKGROUP_NAME)
        if exp_group is not None:
            for exp_agent in tuple(exp_group.agents.values()):
                if exp_agent.agent_runtime.closed:
                    continue
                claimed = wf.experiments.claimed_candidate_ids_for_seat(exp_agent.agent_name)
                if exploration_id in claimed:
                    other_claimed = [cid for cid in claimed if cid != exploration_id]
                    claimed_experimenters.append((exp_agent, other_claimed))

        try:
            updated_retired = pool.transition_status(
                exploration_id,
                expected_status=live_item.status,
                expected_row_version=live_item.row_version,
                next_status="retired",
                updates={
                    "branch_stop_reason": stop_reason,
                    "checker_conclusion": f"Spot-check retired: {reason}",
                    "checker_name": sender,
                },
            )
        except StaleNodeStateError:
            return False
        await asyncio.to_thread(_reclaim.archive_pool_item_workspace, pool, updated_retired)
        wf.experiments.remove_from_queue(exploration_id)
        notice = (
            f"Node #{exploration_id} was retired by independent Checker spot-check: "
            f"{reason}. Move on to a fresh direction."
        )
        matched_slots = [
            slot for slot in tuple(self.slots) if slot.active_item_id == exploration_id
        ]
        for slot in matched_slots:
            async with self._slot_lock(slot.slot_index):
                if slot.active_item_id == exploration_id:
                    slot.active_item_id = None
                    slot.pending_check = None
                    slot.experiment_return_step = None
                    slot.feedback = notice
                    slot.state = self.default_reset_origin()
                slot_agent = slot.agent
            wf.save_checkpoint()
            mid_turn = (
                slot_agent is not None
                and not slot_agent.agent_runtime.closed
                and (
                    slot_agent.state in (AgentState.RUNNING, AgentState.QUEUED)
                    or slot_agent.foreground_turn_lock.locked()
                    or bool(getattr(slot_agent.agent_runtime, "turn_active", False))
                )
            )
            if mid_turn and slot_agent is not None:
                await slot_agent.abort_cancelled_turn(reason="spot_check_retired")

        for exp_agent, other_claimed in claimed_experimenters:
            if exp_agent.agent_runtime.closed:
                continue
            if other_claimed:
                others_txt = ", ".join(f"#{cid}" for cid in other_claimed)
                exp_notice = (
                    f"Node #{exploration_id} was retired ({reason}). Drop #{exploration_id} from "
                    f"your active batch; other claimed candidates ({others_txt}) remain valid and "
                    "can still be submitted normally via `submit_result`."
                )
                await wf.deliver_agent_notice(
                    exp_agent,
                    exp_notice,
                    sender=sender,
                    steer=False,
                )
            else:
                exp_notice = (
                    f"Node #{exploration_id} was retired ({reason}). Stop evaluating "
                    f"#{exploration_id}, cleanly reclaim any local or remote process trees it "
                    "spawned, and move on to any remaining queued candidates."
                )
                await wf.deliver_agent_notice(
                    exp_agent,
                    exp_notice,
                    sender=sender,
                    preempt=True,
                )

        self.wake_all()
        wf.notify_knowledge_curation_progress()
        wf.request_workspace_reclamation()
        wf.request_report_refresh()
        return True

    async def handle_invalidated_nodes(
        self,
        invalidated_ids: Collection[str],
        *,
        reason: str,
        sender: str,
    ) -> None:
        """Single-owner slot unbinding and preemption when Watchdog invalidates active nodes."""
        inv_set = set(invalidated_ids)
        if not inv_set:
            return
        for slot in tuple(self.slots):
            if slot.active_item_id not in inv_set:
                continue
            async with self._slot_lock(slot.slot_index):
                old_eid = slot.active_item_id
                if old_eid not in inv_set:
                    continue
                slot_task = self._slot_tasks.get(slot.slot_index)
                slot_task_running = slot_task is not None and not slot_task.done()
                notice = f"Watchdog invalidated node #{old_eid}: {reason}"
                if slot_task_running and slot.state == ExplorerStep.BLIND_CHECK:
                    continue
                if slot_task_running and slot.state == ExplorerStep.AWAIT_EXPERIMENT:
                    slot.feedback = notice
                    continue
                live_agent = slot.agent
                if (
                    slot_task_running
                    and live_agent is not None
                    and live_agent.state in (AgentState.RUNNING, AgentState.QUEUED)
                ):
                    slot.feedback = notice
                    if live_agent.state == AgentState.QUEUED:
                        slot.active_item_id = None
                        slot.pending_check = None
                        slot.experiment_return_step = None
                        slot.state = self.default_reset_origin()
                    await live_agent.preempt_and_steer(
                        notice,
                        sender=sender,
                    )
                    continue
                slot.active_item_id = None
                slot.pending_check = None
                slot.experiment_return_step = None
                slot.feedback = notice
                slot.state = self.default_reset_origin()

    def _release_slot_if_active_item_settled(
        self,
        slot: ExplorerSlot,
        *,
        default_feedback: str | None = None,
    ) -> bool:
        """Release `slot` cleanly to `default_reset_origin()` if its bound node was settled externally."""
        eid = slot.active_item_id
        if not eid:
            return False
        live_item: ExplorationItem | None = None
        with suppress(FileNotFoundError):
            live_item = self.workflow.exploration_pool.get(eid)
        if live_item is not None and live_item.status not in SETTLED_EXPLORATION_STATUSES:
            return False
        reason = (
            (live_item.branch_stop_reason or live_item.checker_conclusion or "").strip()
            if live_item is not None
            else ""
        ) or (default_feedback or "").strip()
        slot.active_item_id = None
        slot.pending_check = None
        slot.experiment_return_step = None
        if reason:
            slot.feedback = reason
        slot.state = self.default_reset_origin()
        self.workflow.save_checkpoint()
        self.wake_all()
        return True

    async def _run_llm_step_turn(
        self, slot: ExplorerSlot, agent: ExplorerAgent, *, fault_guard: _te.MemberTurnFaultGuard
    ) -> None:
        """Execute one `STUDY`, `REFLECT`, or `WORK` turn and validate its state transition."""
        if self._release_slot_if_active_item_settled(slot):
            fault_guard.reset()
            return
        if slot.state == ExplorerStep.WORK and slot.active_item_id is None:
            slot.pending_check = None
            slot.experiment_return_step = None
            slot.state = self.default_reset_origin()
            self.workflow.save_checkpoint()
            fault_guard.reset()
            return
        initial_state, initial_eid = slot.state, slot.active_item_id

        def _slot_invalidated_externally() -> bool:
            return (
                slot.state != initial_state
                or (initial_eid is not None and slot.active_item_id != initial_eid)
                or self._release_slot_if_active_item_settled(slot)
            )

        wf, spec = self.workflow, EXPLORER_STATE_GRAPH.get(initial_state)
        assert spec.template is not None
        agent.refresh_system_prompt(exploration_id=initial_eid)
        try:
            if (
                agent.state == AgentState.SLEEPING
                and not agent.pending_tool_refresh
                and agent.agent_runtime.can_reuse_headless_turn()
            ):
                await agent.set_state(AgentState.QUEUED)
            prompt = await self.build_slot_step_prompt(slot, agent, template=spec.template)
            if slot.agent is not agent or agent.agent_runtime.closed or agent.state.is_terminal:
                slot.agent = None if slot.agent is agent else slot.agent
                return
            if _slot_invalidated_externally():
                fault_guard.reset()
                return
            if initial_state in (ExplorerStep.STUDY, ExplorerStep.REFLECT) and initial_eid is None:
                self._latch_slot_study_cycle_start(slot, agent=agent)
            prior_bound, eid = agent.temporary_bound_node_ids, slot.active_item_id
            agent.temporary_bound_node_ids = (eid,) if eid else ()
            try:
                submitted = await agent.request_submission(
                    prompt,
                    spec.expected_tool_calls(),
                    should_abort=_slot_invalidated_externally,
                )
            finally:
                agent.temporary_bound_node_ids = prior_bound
            if _slot_invalidated_externally():
                fault_guard.reset()
                return
            if not submitted or agent.step_next_state is None:
                msg = f"{agent.get_full_name()} did not call {sorted(spec.exit_tools)} in `{slot.state}`."
                raise _te.AgentStepSubmissionError(msg, agent=agent, step=str(slot.state))
            fault_guard.reset()
            slot.consecutive_local_isolations = 0
            nxt = agent.step_next_state
            agent.step_next_state = None
            EXPLORER_STATE_GRAPH.validate_transition(slot.state, nxt, trigger=str(slot.state))
            slot.state = nxt
            if (
                nxt in (ExplorerStep.AWAIT_EXPERIMENT, ExplorerStep.BLIND_CHECK)
                or initial_eid == BASELINE_ID
                or slot.active_item_id == BASELINE_ID
            ):
                self.wake_all()
            wf.save_checkpoint()
            if (post_err := agent.post_submission_quota_error) is not None:
                agent.post_submission_quota_error = None
                await self.handle_explorer_quota_failover(slot, agent, post_err)
        except _te.AgentTransientTurnError as err:
            if _slot_invalidated_externally():
                fault_guard.reset()
                return
            if fault_guard.should_backoff_transient(max_attempts=wf.config.max_attempts):
                await asyncio.sleep(1.0)
                return
            with suppress(OSError, ValueError):
                ids = agent.active_usage_node_ids() or agent.temporary_bound_node_ids
                wf.record_member_turn_usage(agent, node_ids=ids)
            tag = f"explorer_transient_fault_paused(node=#{slot.active_item_id or 'unbound'},step={slot.state})"
            wf.request_watchdog_review(tag, urgent=True)
            wf.save_checkpoint()
            raise err
        except _te.AgentQuotaExhaustedError as err:
            await self.handle_explorer_quota_failover(slot, agent, err)
        except _te.AgentTurnError as err:
            if _slot_invalidated_externally():
                fault_guard.reset()
                return
            if not _te.is_conversation_local_turn_fault(
                err, model_verified=agent.ensure_model_verified_from_history()
            ):
                raise
            await self._isolate_slot_turn_fault(slot, agent, err, fault_guard=fault_guard)
        except RuntimeError as err:
            if _slot_invalidated_externally():
                fault_guard.reset()
                return
            if _te.is_closed_runtime_turn_race(
                err, agent, workflow_stopping=wf.should_stop_execution()
            ):
                slot.agent = None if slot.agent is agent else slot.agent
                return
            raise
        finally:
            if agent.state == AgentState.QUEUED:
                await agent.set_state(agent.idle_state)

    async def _run_await_experiment_step(self, slot: ExplorerSlot) -> None:
        """Zero-token wait until `Experimenter.submit_result` or `return_experiment` wakes `slot` to `WORK`."""
        wf, wid = self.workflow, slot.active_item_id
        if wid is None:
            slot.state = ExplorerStep.STUDY
            return
        if slot.agent:
            slot.agent.step_next_state = None
            if slot.agent.can_retire_if_over_quota():
                async with self._slot_lock(slot.slot_index):
                    await self._retire_slot_agent_if_over_quota(slot)
        if slot.agent is None and not slot.saved_agent_name:
            bound = None
            with suppress(FileNotFoundError):
                bound = wf.exploration_pool.get(wid).explorer_name
            slot.saved_agent_name = self.resolve_slot_seat_name(slot.slot_index, bound)
        wf.publish_agent_states()
        if slot.agent is None:
            await sync_workflow_sidebar_panes(wf)
        await wf.experiments.wait_until_measured(wid)
        if wf.should_stop_execution():
            return
        if slot.state == ExplorerStep.AWAIT_EXPERIMENT and slot.active_item_id == wid:
            item: ExplorationItem | None = None
            with suppress(FileNotFoundError):
                item = wf.exploration_pool.get(wid)
            settled_externally = item is None or item.status in SETTLED_EXPLORATION_STATUSES
            if settled_externally:
                stop_reason = (item.branch_stop_reason or "").strip() if item is not None else ""
                checker_note = (item.checker_conclusion or "").strip() if item is not None else ""
                detail = stop_reason or checker_note
                if item is None:
                    slot.feedback = f"Node #{wid} was removed from the exploration pool while awaiting experiment."
                elif detail:
                    slot.feedback = f"Node #{wid} ({item.status}): {detail}"
                else:
                    slot.feedback = (
                        f"Node #{wid} became `{item.status}` externally while awaiting experiment."
                    )
                slot.active_item_id = None
                slot.pending_check = None
                nxt = ExplorerStep.STUDY
            else:
                assert item is not None
                if item.experiment_summary and (
                    not item.experiment_result
                    or item.experiment_summary.lower().startswith("returned:")
                ):
                    slot.feedback = item.experiment_summary
                nxt = (
                    ExplorerStep.STUDY
                    if slot.experiment_return_step == ExplorerStep.STUDY
                    else ExplorerStep.WORK
                )
            slot.experiment_return_step = None
            EXPLORER_STATE_GRAPH.validate_transition(slot.state, nxt)
            slot.state = nxt
            wf.save_checkpoint()
            if settled_externally or wid == BASELINE_ID:
                self.wake_all()

    # Unique BLIND_CHECK exit gate (Checker decides STUDY | REFLECT | WORK)

    async def execute_blind_check_step(
        self, slot: ExplorerSlot, agent: ExplorerAgent | None
    ) -> None:
        """Run blind `Checker` review and settle into `mature`, `reference`, `retired`, or `exploring`."""
        wf, pending = self.workflow, slot.pending_check
        if pending is None or slot.active_item_id is None:
            slot.state = ExplorerStep.WORK if slot.active_item_id else ExplorerStep.STUDY
            return
        eid, pool = pending.exploration_id, wf.exploration_pool
        item: ExplorationItem | None = None
        with suppress(FileNotFoundError):
            item = pool.get(eid)
        if item is None or item.status in SETTLED_EXPLORATION_STATUSES:
            live_status = item.status if item is not None else "retired"
            slot.active_item_id = None
            slot.pending_check = None
            slot.experiment_return_step = None
            slot.feedback = f"Node #{eid} became `{live_status}` before blind check."
            EXPLORER_STATE_GRAPH.validate_transition(ExplorerStep.BLIND_CHECK, ExplorerStep.STUDY)
            slot.state = ExplorerStep.STUDY
            self.wake_all()
            return
        is_base = eid == BASELINE_ID
        spec = PublicationCandidateSpec(
            exploration_id=eid,
            is_baseline=is_base,
            author_claim_headline=pending.summary,
            submission_token=pending.submission_token,
            reusable_contributions=pending.reusable_contributions or (),
        )
        try:
            check, c_name, c_model = await wf.checker_sidecar.review_publication(
                [spec], author=agent
            )
            self._checker_fault_streaks.pop(eid, None)
        except _te.AgentQuotaExhaustedError:
            slot.active_item_id, slot.pending_check = eid, pending
            slot.state = ExplorerStep.BLIND_CHECK
            wf.save_checkpoint()
            wf.publish_agent_states()
            raise
        except _te.AgentTurnError as err:
            streak = self._checker_fault_streaks[eid] = self._checker_fault_streaks.get(eid, 0) + 1
            max_faults = max(2, wf.config.max_attempts)
            live_err_item: ExplorationItem | None = None
            with suppress(FileNotFoundError):
                live_err_item = pool.get(eid)
            if live_err_item is None or live_err_item.status in SETTLED_EXPLORATION_STATUSES:
                self._checker_fault_streaks.pop(eid, None)
                live_status = live_err_item.status if live_err_item is not None else "retired"
                slot.active_item_id = None
                slot.pending_check = None
                slot.experiment_return_step = None
                slot.feedback = f"Node #{eid} became `{live_status}` during blind check."
                EXPLORER_STATE_GRAPH.validate_transition(
                    ExplorerStep.BLIND_CHECK, ExplorerStep.STUDY
                )
                slot.state = ExplorerStep.STUDY
                wf.save_checkpoint()
                self.wake_all()
                return
            if streak >= max_faults:
                self._checker_fault_streaks.pop(eid, None)
                next_step_after_fault = ExplorerStep.WORK
                if live_err_item.status == "pending_confirmation":
                    current_err_item: ExplorationItem | None = live_err_item
                    for _attempt in range(2):
                        if (
                            current_err_item is None
                            or current_err_item.status != "pending_confirmation"
                        ):
                            break
                        try:
                            pool.transition_status(
                                eid,
                                expected_status="pending_confirmation",
                                expected_row_version=current_err_item.row_version,
                                next_status="exploring",
                            )
                            break
                        except StaleNodeStateError:
                            current_err_item = None
                            with suppress(FileNotFoundError):
                                current_err_item = pool.get(eid)
                            if (
                                current_err_item is None
                                or current_err_item.status in SETTLED_EXPLORATION_STATUSES
                            ):
                                slot.active_item_id = None
                                slot.pending_check = None
                                slot.experiment_return_step = None
                                slot.state = ExplorerStep.STUDY
                                wf.save_checkpoint()
                                self.wake_all()
                                return
                            if current_err_item.status in (
                                "queued_for_experiment",
                                "experimenting",
                            ):
                                next_step_after_fault = ExplorerStep.AWAIT_EXPERIMENT
                                break
                elif live_err_item.status in ("queued_for_experiment", "experimenting"):
                    next_step_after_fault = ExplorerStep.AWAIT_EXPERIMENT
                slot.pending_check = None
                slot.feedback = (
                    f"Blind Checker failed {streak} consecutive times on #{eid} ({err}); "
                    "returning branch so you can simplify/verify artifacts or retry submission."
                )
                nxt = next_step_after_fault
                EXPLORER_STATE_GRAPH.validate_transition(ExplorerStep.BLIND_CHECK, nxt)
                slot.state = nxt
                wf.save_checkpoint()
                wf.request_watchdog_review(
                    f"blind_checker_turn_fault_exhausted(node=#{eid},streak={streak})",
                    urgent=True,
                )
                logger.error(
                    "Blind Checker turn fault exhausted on #{} after {} consecutive attempts; returning branch to {}: {}",
                    eid,
                    streak,
                    nxt,
                    err,
                )
                return
            slot.active_item_id, slot.pending_check = eid, pending
            slot.state = ExplorerStep.BLIND_CHECK
            wf.save_checkpoint()
            wf.request_watchdog_review(
                f"blind_checker_turn_fault(node=#{eid},streak={streak}/{max_faults})",
                urgent=True,
            )
            backoff_s = min(30.0, 2.0 * (2 ** min(streak - 1, 4)))
            logger.warning(
                "Blind Checker turn fault on #{} (streak={}/{}); isolating without crashing workflow and retrying in {:.0f}s: {}",
                eid,
                streak,
                max_faults,
                backoff_s,
                err,
            )
            if not wf.should_stop_execution():
                await wf.wait_for_first_signal(
                    asyncio.sleep(backoff_s),
                    wf.stop_requested.wait(),
                    wf.task.wait_for_stop(),
                )
            return

        verdict = check.verdicts[0]
        raw_out, raw_next = verdict.outcome, verdict.next_step
        feedback = (verdict.feedback or verdict.reason).strip()
        is_mature = raw_out == "mature"
        is_reference = not is_base and raw_out == "reference"
        is_ret = not is_base and raw_out == "retire"
        meta: dict[str, Any] = {
            "checker_name": c_name,
            "checker_model": c_model,
            "checker_conclusion": verdict.reason.strip(),
        }
        settled = is_mature or is_reference or is_ret
        if settled and not is_base and item.name == f"Node #{eid}":
            raw_title = (item.analysis_summary or verdict.reason or "").strip()
            first_line = next((ln.strip() for ln in raw_title.splitlines() if ln.strip()), "")
            concise = " ".join(first_line.split()).strip(" .:-")
            if concise:
                meta["name"] = concise[:72].rstrip(" ,;:-") if len(concise) > 72 else concise

        live_item: ExplorationItem | None = None
        with suppress(FileNotFoundError):
            live_item = pool.get(eid)
        externally_settled = live_item is None or live_item.status in SETTLED_EXPLORATION_STATUSES
        if not externally_settled and (is_mature or is_reference):
            assert live_item is not None
            try:
                await asyncio.to_thread(
                    wf.validate_conclusion_submission,
                    live_item,
                    outcome="mature" if is_mature else "reference",
                    analysis_summary=live_item.analysis_summary or "",
                )
            except ValueError as validation_err:
                logger.warning(
                    "Post-Checker revalidation rejected `{}` on #{} (likely concurrent invalidation or drift); returning to WORK: {}",
                    raw_out,
                    eid,
                    validation_err,
                )
                is_mature = False
                is_reference = False
                settled = False
                raw_out = "revise"
                raw_next = "work"
                feedback = (
                    f"Post-check revalidation blocked settlement on #{eid}: {validation_err}"
                    + (f" | Checker note: {feedback}" if feedback else "")
                )

        checker_verified_reusable = verdict.verified_reusable_contributions
        verified_reusable_list = (
            [
                " ".join(str(entry).split())
                for entry in checker_verified_reusable
                if str(entry).strip()
            ]
            if isinstance(checker_verified_reusable, (list, tuple))
            else []
        )
        closeout_item: ExplorationItem | None = None
        if externally_settled:
            live_status = live_item.status if live_item is not None else "retired"
            if live_item is not None:
                if live_status == "retired":
                    await asyncio.to_thread(_reclaim.archive_pool_item_workspace, pool, live_item)
                existing_stop = (live_item.branch_stop_reason or "").strip()
                if existing_stop and existing_stop not in feedback:
                    feedback = f"{existing_stop} | {feedback}".strip(" |")
            is_mature, is_reference, is_ret, settled = False, False, False, True
            raw_out = live_status
        else:
            assert live_item is not None
            if is_mature:
                next_pool_status: Any = "mature"
                cas_updates: dict[str, Any] = {
                    **meta,
                    "reusable_contributions": verified_reusable_list,
                }
            elif is_reference:
                next_pool_status = "reference"
                cas_updates = {
                    **meta,
                    "reusable_contributions": verified_reusable_list,
                }
            elif is_ret:
                next_pool_status = "retired"
                cas_updates = {
                    **meta,
                    "reusable_contributions": [],
                }
            else:
                next_pool_status = "exploring"
                cas_updates = dict(meta)
            updated_item: ExplorationItem | None = None
            cas_target_item = live_item
            for _cas_attempt in range(2):
                try:
                    updated_item = pool.transition_status(
                        eid,
                        expected_status="pending_confirmation",
                        expected_row_version=cas_target_item.row_version,
                        next_status=next_pool_status,
                        updates=cas_updates,
                    )
                    break
                except StaleNodeStateError as cas_err:
                    logger.info(
                        "Blind check CAS observed concurrent state change on #{} ({}); re-reading live SQLite row.",
                        eid,
                        cas_err,
                    )
                    refreshed_item: ExplorationItem | None = None
                    with suppress(FileNotFoundError):
                        refreshed_item = pool.get(eid)
                    if (
                        refreshed_item is None
                        or refreshed_item.status in SETTLED_EXPLORATION_STATUSES
                    ):
                        live_status = (
                            refreshed_item.status if refreshed_item is not None else "retired"
                        )
                        if refreshed_item is not None and live_status == "retired":
                            await asyncio.to_thread(
                                _reclaim.archive_pool_item_workspace, pool, refreshed_item
                            )
                        externally_settled = True
                        is_mature, is_reference, is_ret, settled = False, False, False, True
                        raw_out = live_status
                        break
                    if refreshed_item.status == "pending_confirmation":
                        same_submission = (
                            not pending.submission_token
                            or refreshed_item.submission_token == pending.submission_token
                        )
                        if same_submission and _cas_attempt == 0:
                            cas_target_item = refreshed_item
                            continue
                        with suppress(StaleNodeStateError, FileNotFoundError):
                            pool.transition_status(
                                eid,
                                expected_status="pending_confirmation",
                                expected_row_version=refreshed_item.row_version,
                                next_status="exploring",
                            )
                        slot.pending_check, slot.feedback = None, feedback
                        settled = False
                        raw_next = "work"
                        break
                    if refreshed_item.status in ("queued_for_experiment", "experimenting"):
                        slot.pending_check, slot.feedback = None, feedback
                        settled = False
                        raw_next = "await_experiment"
                        break
                    slot.pending_check, slot.feedback = None, feedback
                    settled = False
                    raw_next = "work"
                    break
            if updated_item is not None:
                if is_mature:
                    await asyncio.to_thread(
                        _reclaim.archive_pool_item_workspace, pool, updated_item
                    )
                    closeout_item = updated_item
                elif is_reference or is_ret:
                    await asyncio.to_thread(
                        _reclaim.archive_pool_item_workspace, pool, updated_item
                    )
                else:
                    slot.pending_check, slot.feedback = None, feedback

        if not externally_settled:
            if verdict.falsified_landmark_labels:
                from forersi.workflow_runtimes.exploration_pool.task_state import (
                    mark_landmarks_falsified_by_checker,
                )

                marked = await asyncio.to_thread(
                    mark_landmarks_falsified_by_checker,
                    wf.session_directory,
                    verdict.falsified_landmark_labels,
                    node_id=eid,
                )
                if marked > 0:
                    wf.request_report_refresh()
            if verdict.recalibration_targets:
                targets_str = ", ".join(
                    f"#{t.strip().lstrip('#')}"
                    for t in verdict.recalibration_targets
                    if t.strip().lstrip("#")
                )
                if targets_str:
                    wf.request_watchdog_review(
                        reason=f"Checker #{eid} ({raw_out}) flagged recalibration targets: {targets_str}",
                        urgent=True,
                    )

        if settled:
            wf.notify_knowledge_curation_progress()
            slot.active_item_id, slot.pending_check, slot.experiment_return_step = None, None, None
            slot.feedback = (
                f"Node #{eid} ({raw_out}) Checker feedback: {feedback}" if feedback else None
            )
            nxt = ExplorerStep.REFLECT if raw_next == "reflect" else ExplorerStep.STUDY
        else:
            if raw_next == "study":
                nxt = ExplorerStep.STUDY
            elif raw_next == "reflect":
                nxt = ExplorerStep.REFLECT
            elif raw_next == "await_experiment":
                nxt = ExplorerStep.AWAIT_EXPERIMENT
            else:
                nxt = ExplorerStep.WORK
        EXPLORER_STATE_GRAPH.validate_transition(ExplorerStep.BLIND_CHECK, nxt)
        slot.state = nxt
        if settled:
            self.wake_all()
        if closeout_item is not None:
            await wf.handle_approved_candidate_closeout(
                eid,
                closeout_item,
                is_base=is_base,
                stop_confirmation=check.stop_confirmation,
                reason=verdict.reason,
            )

    # Single-source SQLite recovery, scaling, and prompt assembly

    def restore_from_checkpoint(self) -> None:
        """Restore seat names and active steps from `checkpoint.json` with 3-tier slot matching."""
        wf, pool, dstep = self.workflow, self.workflow.exploration_pool, self.default_reset_origin()
        self.slots = [
            ExplorerSlot(
                slot_index=i,
                saved_agent_name=self.resolve_slot_seat_name(i, n or None),
                state=dstep,
            )
            for i, n in enumerate(wf.checkpoint.explorer_pool_agents)
        ]
        saved_active_steps = wf.checkpoint.explorer_active_steps or {}
        pending_assignments: list[
            tuple[
                ExplorationItem,
                ExplorerStep,
                PendingCheckSubmission | None,
                ExplorerStep | None,
            ]
        ] = []
        for item in pool.list():
            eid = item.exploration_id
            if not eid or item.status not in ACTIVE_EXPLORATION_STATUSES:
                continue
            restored_pending: PendingCheckSubmission | None = None
            restored_return_step: ExplorerStep | None = None
            saved_step = saved_active_steps.get(eid)
            if item.status == "pending_confirmation":
                if item.submission_token:
                    restored_pending = PendingCheckSubmission(
                        exploration_id=eid,
                        summary=(item.analysis_summary or "").strip(),
                        reusable_contributions=(
                            tuple(item.reusable_contributions)
                            if item.reusable_contributions
                            else None
                        ),
                        submission_token=item.submission_token,
                    )
                    step = ExplorerStep.BLIND_CHECK
                else:
                    with suppress(StaleNodeStateError, FileNotFoundError):
                        pool.transition_status(
                            eid,
                            expected_status="pending_confirmation",
                            expected_row_version=item.row_version,
                            next_status="exploring",
                        )
                    step = ExplorerStep.WORK
            elif item.status in ("queued_for_experiment", "experimenting"):
                step = ExplorerStep.AWAIT_EXPERIMENT
                saved_ret = (wf.checkpoint.experiment_return_steps or {}).get(eid)
                if saved_ret in (str(ExplorerStep.STUDY), str(ExplorerStep.WORK)):
                    restored_return_step = ExplorerStep(saved_ret)
                else:
                    restored_return_step = ExplorerStep.WORK
            else:
                if saved_step in (
                    str(ExplorerStep.STUDY),
                    str(ExplorerStep.REFLECT),
                    str(ExplorerStep.WORK),
                ):
                    step = ExplorerStep(saved_step)
                else:
                    step = ExplorerStep.WORK
            pending_assignments.append((item, step, restored_pending, restored_return_step))

        def _logical_seat(name: str | None) -> str:
            cleaned = (name or "").strip()
            if not cleaned:
                return ""
            return resolve_logical_seat_identity(EXPLORERS_WORKGROUP_NAME, cleaned)[0]

        def _bind_to_slot(
            target: ExplorerSlot,
            item: ExplorationItem,
            step: ExplorerStep,
            restored_pending: PendingCheckSubmission | None,
            restored_return_step: ExplorerStep | None,
            *,
            claimed_logical_seats: set[str] | None = None,
        ) -> None:
            target.active_item_id = item.exploration_id
            target.state = step
            target.pending_check = restored_pending
            target.experiment_return_step = restored_return_step
            if not target.saved_agent_name:
                preferred = item.explorer_name
                if preferred and claimed_logical_seats is not None:
                    pref_logical = _logical_seat(preferred)
                    if pref_logical and pref_logical in claimed_logical_seats:
                        preferred = None
                target.saved_agent_name = self.resolve_slot_seat_name(target.slot_index, preferred)
            if (
                claimed_logical_seats is not None
                and target.saved_agent_name
                and (seat_key := _logical_seat(target.saved_agent_name))
            ):
                claimed_logical_seats.add(seat_key)

        claimed_logical_seats: set[str] = {
            seat_key
            for s in self.slots
            if s.saved_agent_name and (seat_key := _logical_seat(s.saved_agent_name))
        }

        # Tier 1: exact generation seat name match.
        unassigned: list[
            tuple[
                ExplorationItem,
                ExplorerStep,
                PendingCheckSubmission | None,
                ExplorerStep | None,
            ]
        ] = []
        for entry in pending_assignments:
            item, step, restored_pending, restored_return_step = entry
            exact = next(
                (
                    s
                    for s in self.slots
                    if s.active_item_id is None
                    and item.explorer_name
                    and s.saved_agent_name == item.explorer_name
                ),
                None,
            )
            if exact is not None:
                _bind_to_slot(
                    exact,
                    item,
                    step,
                    restored_pending,
                    restored_return_step,
                    claimed_logical_seats=claimed_logical_seats,
                )
            else:
                unassigned.append(entry)

        # Tier 2: logical seat match (preserves slot ownership across `-2 -> -3` rotations).
        orphans: list[
            tuple[
                ExplorationItem,
                ExplorerStep,
                PendingCheckSubmission | None,
                ExplorerStep | None,
            ]
        ] = []
        for entry in unassigned:
            item, step, restored_pending, restored_return_step = entry
            item_logical = _logical_seat(item.explorer_name)
            logical_match = (
                next(
                    (
                        s
                        for s in self.slots
                        if s.active_item_id is None
                        and _logical_seat(
                            s.saved_agent_name or self.resolve_slot_seat_name(s.slot_index, None)
                        )
                        == item_logical
                    ),
                    None,
                )
                if item_logical
                else None
            )
            if logical_match is not None:
                _bind_to_slot(
                    logical_match,
                    item,
                    step,
                    restored_pending,
                    restored_return_step,
                    claimed_logical_seats=claimed_logical_seats,
                )
            else:
                orphans.append(entry)

        # Tier 3: fallback only for genuinely orphaned items (e.g. shrunk slot quota).
        for item, step, restored_pending, restored_return_step in orphans:
            item_logical = _logical_seat(item.explorer_name)
            target = (
                next(
                    (
                        s
                        for s in self.slots
                        if s.active_item_id is None
                        and _logical_seat(self.resolve_slot_seat_name(s.slot_index, None))
                        == item_logical
                    ),
                    None,
                )
                if item_logical
                else None
            )
            if target is None:
                target = next((s for s in self.slots if s.active_item_id is None), None)
            if target is None:
                target = ExplorerSlot(slot_index=len(self.slots), state=step)
                self.slots.append(target)
            _bind_to_slot(
                target,
                item,
                step,
                restored_pending,
                restored_return_step,
                claimed_logical_seats=claimed_logical_seats,
            )

        saved_unbound_steps = wf.checkpoint.unbound_slot_steps or {}
        saved_feedbacks = wf.checkpoint.slot_feedbacks or {}
        for slot in self.slots:
            if slot.active_item_id is None:
                raw_unbound = saved_unbound_steps.get(str(slot.slot_index))
                if raw_unbound in (str(ExplorerStep.STUDY), str(ExplorerStep.REFLECT)):
                    slot.state = ExplorerStep(raw_unbound)
                fb = saved_feedbacks.get(f"slot:{slot.slot_index}")
                if fb:
                    slot.feedback = fb
            else:
                fb = saved_feedbacks.get(f"node:{slot.active_item_id}")
                if fb:
                    slot.feedback = fb

        self._trim_idle_slots(wf.authorized_explorer_slots())

    def snapshot_unbound_slot_steps(self) -> dict[str, str]:
        """Serialize cognitive steps (`study`, `reflect`) for unbound Explorer slots across pause/resume."""
        persistable = (ExplorerStep.STUDY, ExplorerStep.REFLECT)
        out: dict[str, str] = {}
        for slot in self.slots:
            if slot.active_item_id is not None:
                continue
            step = (
                slot.agent.step_next_state
                if (slot.agent is not None and slot.agent.step_next_state is not None)
                else slot.state
            )
            if step in persistable:
                out[str(slot.slot_index)] = str(step)
        return out

    def snapshot_slot_feedbacks(self) -> dict[str, str]:
        """Serialize active rework/Checker feedback for bound and unbound slots across pause/resume."""
        out: dict[str, str] = {}
        for slot in self.slots:
            fb = (slot.feedback or "").strip()
            if not fb:
                continue
            key = (
                f"node:{slot.active_item_id}" if slot.active_item_id else f"slot:{slot.slot_index}"
            )
            out[key] = fb
        return out

    def snapshot_active_steps(self) -> dict[str, str]:
        """Serialize active Explorer cognitive steps (`study`, `reflect`, `work`)."""
        persistable = (
            ExplorerStep.STUDY,
            ExplorerStep.REFLECT,
            ExplorerStep.WORK,
        )
        out: dict[str, str] = {}
        for slot in self.slots:
            if slot.active_item_id is None:
                continue
            step = (
                slot.agent.step_next_state
                if (slot.agent is not None and slot.agent.step_next_state is not None)
                else slot.state
            )
            if step in persistable:
                out[slot.active_item_id] = str(step)
        return out

    def snapshot_experiment_return_steps(self) -> dict[str, str]:
        """Serialize active and mid-turn `AWAIT_EXPERIMENT` return steps for pause/resume continuity."""
        out: dict[str, str] = {}
        for slot in self.slots:
            if (
                slot.active_item_id is not None
                and slot.experiment_return_step is not None
                and (
                    slot.state == ExplorerStep.AWAIT_EXPERIMENT
                    or (
                        slot.agent is not None
                        and slot.agent.step_next_state == ExplorerStep.AWAIT_EXPERIMENT
                    )
                )
            ):
                out[slot.active_item_id] = str(slot.experiment_return_step)
        return out

    def snapshot_agent_names(self) -> list[str]:
        """Serialize ordered Explorer seat names preserving positional indices (trim trailing empties only)."""
        out: list[str] = []
        for s in self.slots:
            if s.agent and not s.agent.state.is_terminal:
                out.append(s.agent.agent_name)
            elif s.saved_agent_name or s.active_item_id is not None:
                out.append(s.saved_agent_name or self.resolve_slot_seat_name(s.slot_index))
            else:
                out.append("")
        while out and not out[-1]:
            out.pop()
        return out

    def _desired_active_slots_for(
        self,
        *,
        authorized_max_slots: int,
        baseline_runnable: bool,
        baseline_settled: bool,
    ) -> int:
        wf = self.workflow
        if authorized_max_slots <= 0:
            return 0
        raw_base = wf.agent_scheduler.max_concurrent_role(ExplorerAgent)
        base_q = (
            authorized_max_slots
            if raw_base == "unlimited"
            else max(0, min(authorized_max_slots, int(raw_base)))
        )
        if base_q <= 0:
            return 0
        elastic = wf.agent_scheduler.is_role_elastic(ExplorerAgent)
        return compute_desired_active_explorers(
            authorized_max_slots=authorized_max_slots,
            baseline_ready=baseline_settled,
            baseline_runnable=baseline_runnable,
            has_reference=bool(wf.reference_sessions),
            requested_directions_count=self._pending_directions_count(),
            in_flight_bound_slots=sum(1 for s in self.slots if s.active_item_id is not None),
            base_role_quota=base_q,
            passive_waiting_slots=sum(1 for s in self.slots if s.is_waiting_externally)
            if elastic
            else 0,
            elastic_slots=elastic,
        )

    def desired_active_slots(self) -> int:
        """Compute current dynamic active `Explorer` slot target (`0..authorized_max`)."""
        max_s = self.workflow.authorized_explorer_slots()
        if max_s <= 0:
            return 0
        baseline_runnable, baseline_settled = self._baseline_startup_state()
        return self._desired_active_slots_for(
            authorized_max_slots=max_s,
            baseline_runnable=baseline_runnable,
            baseline_settled=baseline_settled,
        )

    def resolve_slot_seat_name(self, slot_index: int, explicit_name: str | None = None) -> str:
        return self.workflow.resolve_workgroup_seat_name(
            EXPLORERS_WORKGROUP_NAME, "explorer", slot_index + 1, explicit_name=explicit_name
        )

    def active_slot_agent_names(self) -> list[str]:
        """Return logical `Explorer` seat names across live workers and sleeping/waiting slots."""
        wf = self.workflow
        auth = wf.authorized_explorer_slots() if wf.task.current_task is not None else 0
        baseline_runnable, baseline_settled = (
            self._baseline_startup_state() if auth > 0 else (False, False)
        )
        desired = (
            self._desired_active_slots_for(
                authorized_max_slots=auth,
                baseline_runnable=baseline_runnable,
                baseline_settled=baseline_settled,
            )
            if auth > 0
            else 0
        )
        owner_idx = self._effective_baseline_owner_slot_index(auth)
        raw: list[str] = []
        if self.slots:
            for s in tuple(self.slots):
                admitted = (
                    (s.slot_index == owner_idx if auth > 0 else False)
                    if not baseline_runnable
                    else s.slot_index < desired
                )
                if s.agent and not s.agent.agent_runtime.closed and not s.agent.state.is_terminal:
                    raw.append(s.agent.agent_name)
                elif s.saved_agent_name or s.active_item_id is not None or admitted:
                    raw.append(self.resolve_slot_seat_name(s.slot_index, s.saved_agent_name))
        else:
            saved = list(wf.checkpoint.explorer_pool_agents)
            if not baseline_runnable and auth > 0:
                indices = sorted({*range(len(saved)), owner_idx})
            else:
                indices = list(range(max(len(saved), desired)))
            for i in indices:
                raw.append(self.resolve_slot_seat_name(i, saved[i] if i < len(saved) else None))
        return list(dict.fromkeys(n for n in raw if n))

    async def _cleanup_crashed_slot(self, slot: ExplorerSlot, exc: Exception) -> None:
        """Close broken agent, hand off `#0` without killing siblings, and sync slot against SQLite truth."""
        wf = self.workflow
        if not wf.should_stop_execution():
            self._handoff_baseline_owner_if_phase_a(
                slot,
                reason=f"slot crash recovery: {exc}",
            )
        if slot.agent is not None:
            broken_agent = slot.agent
            slot.agent = None
            with suppress(Exception):
                await broken_agent.close()
        if slot.active_item_id is not None:
            live: ExplorationItem | None = None
            with suppress(FileNotFoundError):
                live = wf.exploration_pool.get(slot.active_item_id)
            if live is None or live.status in SETTLED_EXPLORATION_STATUSES:
                slot.active_item_id = None
                slot.pending_check = None
                slot.experiment_return_step = None
                slot.state = ExplorerStep.STUDY
            elif live.status == "pending_confirmation" and not live.submission_token:
                with suppress(StaleNodeStateError, FileNotFoundError):
                    wf.exploration_pool.transition_status(
                        slot.active_item_id,
                        expected_status="pending_confirmation",
                        expected_row_version=live.row_version,
                        next_status="exploring",
                    )
                slot.pending_check = None
                slot.state = ExplorerStep.WORK
        wf.save_checkpoint()
        wf.publish_agent_states()

    def ensure_slot_capacity(self, max_slots: int) -> None:
        """Align `self.slots` with `max_slots` and spawn OTP-supervised `TRANSIENT` slot loops."""
        wf, cap = self.workflow, max(0, int(max_slots))
        self._trim_idle_slots(cap)
        while len(self.slots) < cap:
            self.slots.append(ExplorerSlot(slot_index=len(self.slots), state=ExplorerStep.STUDY))
        if (wid := wf.active_pool_workspace_id) is None or wf.should_stop_execution():
            return
        for s in sorted(self.slots, key=lambda x: (x.active_item_id is None, x.slot_index)):
            if (ex := self._slot_tasks.get(s.slot_index)) is None or ex.done():
                self._slot_tasks[s.slot_index] = wf.spawn_pool_worker_task(
                    lambda slot_ref=s, workspace_ref=wid: self.run_slot_loop(
                        slot_ref, workspace_ref
                    ),
                    name=f"explorer-slot-{s.slot_index}",
                    policy=RestartPolicy.TRANSIENT,
                    on_crash_cleanup=lambda err, slot_ref=s: self._cleanup_crashed_slot(
                        slot_ref, err
                    ),
                    group="explorers",
                    escalate_when_group_empty=True,
                )

    def active_slot_tasks(self) -> tuple[asyncio.Task[None], ...]:
        """Return currently tracked live Explorer slot tasks."""
        return tuple(task for task in self._slot_tasks.values() if not task.done())

    def clear_slot_tasks(self) -> None:
        self._slot_tasks.clear()

    def reset_slot_fault_counters(self) -> int:
        """Reset consecutive local-isolation backoff counters after recovery or quota changes."""
        reset_count = 0
        for slot in self.slots:
            if slot.consecutive_local_isolations:
                slot.consecutive_local_isolations = 0
                reset_count += 1
        return reset_count

    def wake_all(self) -> None:
        """Wake waiting `ExplorerSlot` coroutines safely across threads."""

        def _do_wake() -> None:
            prior, self._slot_wake = self._slot_wake, asyncio.Event()
            prior.set()

        self._run_on_loop_threadsafe(_do_wake)

    async def build_slot_step_prompt(
        self, slot: ExplorerSlot, agent: ExplorerAgent, *, template: str
    ) -> str:
        """Assemble the active 5-step prompt with mtime-sorted `SharedCache` and visible peer state."""
        wf, pool = self.workflow, self.workflow.exploration_pool
        has_native_search = (
            canonical_harness_name(agent.agent_runtime.agent_config.harness)
            in NATIVE_SEARCH_HARNESSES
        )
        net_state = await asyncio.to_thread(
            probe_network_reachability,
            has_native_search=has_native_search,
        )
        if net_state != "offline":
            wf.checkpoint.network_reachability = net_state
        elif wf.checkpoint.network_reachability == "offline":
            wf.checkpoint.network_reachability = ""
        items = pool.list()
        hdr = {
            "viewer_workgroup": agent.workgroup.workgroup_name,
            "viewer_member": agent.get_full_name(),
        }
        user_hdr = wf.render_role_prompt("common/user.j2", hdr, exploration_id=slot.active_item_id)
        active = next((i for i in items if i.exploration_id == slot.active_item_id), None)
        is_opening_baseline = not wf.has_baseline_item()
        slot.turn_saw_baseline = not is_opening_baseline
        ctx: dict[str, Any] = {
            "feedback": slot.feedback,
            "network_reachability": net_state,
            **agent.seat_prompt_knowledge_context(wf.knowledge_store),
            "peer_slot_activities": collect_peer_slot_activities(
                self.slots, items, viewer_slot_index=slot.slot_index
            ),
            "reference_directories": [str(r.directory.resolve()) for r in wf.reference_sessions],
            "time_budget_seconds": _ts.resolve_effective_time_budget(wf.session_directory),
            "has_baseline": not is_opening_baseline,
        }
        ws_str = active.code_workspace_path if active else ""
        ws = Path(ws_str).resolve() if (ws_str and Path(ws_str).is_dir()) else None
        active_item_dir = (
            pool.item_directory(slot.active_item_id)
            if (active is not None and slot.active_item_id)
            else None
        )
        if slot.state == ExplorerStep.STUDY:
            ctx.update(
                study_rounds=wf.checkpoint.study_rounds,
                suggested_direction=slot.suggested_direction,
                active_item=active,
                active_workspace_path=str(ws) if ws else None,
                artifacts_directory=(active_item_dir / "artifacts") if active_item_dir else None,
                experiment_results=active.experiment_results if active else [],
            )
        elif slot.state == ExplorerStep.REFLECT:
            ctx.update(
                suggested_direction=slot.suggested_direction,
                active_item=active,
                active_workspace_path=str(ws) if ws else None,
                artifacts_directory=(active_item_dir / "artifacts") if active_item_dir else None,
                experiment_results=active.experiment_results if active else [],
            )
        elif slot.state == ExplorerStep.WORK and active and slot.active_item_id:
            assert active_item_dir is not None
            by_id = {i.exploration_id: i for i in items if i.exploration_id}
            p_ws = [
                (pid, p.code_workspace_path)
                for pid in active.parent_exploration_ids
                if (p := by_id.get(pid))
                and p.code_workspace_path
                and Path(p.code_workspace_path).is_dir()
            ]
            ctx.update(
                exploration_item=active,
                exploration_record_path=active_item_dir / active.exploration_record_path,
                artifacts_directory=active_item_dir / "artifacts",
                parent_workspaces=p_ws,
                provisioned_from_parent_id=active.provisioned_from_parent_id,
                experiment_results=active.experiment_results,
            )
        body = wf.render_role_prompt(template, ctx, exploration_id=slot.active_item_id)
        return merge_prompts([user_hdr, body])

    # Seat lifecycle, compaction rotation, and quota failover

    def default_reset_origin(self) -> ExplorerStep:
        return ExplorerStep.STUDY

    async def ensure_slot_agent(
        self, slot: ExplorerSlot, workspace_id: str, *, park_idle: bool = False
    ) -> ExplorerAgent:
        """Ensure one live quota-eligible `ExplorerAgent` bound to `slot`."""
        wf = self.workflow
        async with self._slot_lock(slot.slot_index):
            group = wf.workgroups.ensure(EXPLORERS_WORKGROUP_NAME)
            await group.reactivate_members(wf)
            if (ex := slot.agent) is not None:
                alive = not ex.agent_runtime.closed and not ex.state.is_terminal
                if alive and not await self._retire_slot_agent_if_over_quota(slot):
                    group.drain_saved_inbox_into(
                        ex,
                        role_prefix="explorer",
                        extra_reserved_names=wf.saved_workgroup_member_names(
                            EXPLORERS_WORKGROUP_NAME
                        ),
                    )
                    return ex
                if not alive:
                    slot.agent = None
            pref_s, pref_p = slot.preferred_settings, slot.preferred_profile
            if (pref_s is None or pref_p is None) and slot.saved_agent_name:
                cfg = wf.resolve_saved_member_agent_config(
                    ExplorerAgent.role_name, slot.saved_agent_name
                )
                if cfg is not None:
                    pref_s = pref_s or (canonical_harness_name(cfg.harness), cfg.model, cfg.effort)
                    if pref_p is None and (cfg.specialty or cfg.skills or cfg.knowledge):
                        pref_p = (cfg.specialty, cfg.skills, cfg.knowledge)
            init_st = (
                AgentState.WAITING
                if slot.is_waiting_externally
                else (AgentState.SLEEPING if park_idle else None)
            )
            seat_name = self.resolve_slot_seat_name(slot.slot_index, slot.saved_agent_name)
            created = await wf.agent_scheduler.create_agent(
                agent_class=ExplorerAgent,
                workgroup=group,
                workflow=wf,
                workspace_id=workspace_id,
                is_entry_agent=False,
                initial_state=init_st,
                saved_agent_name=seat_name,
                preferred_settings=pref_s,
                preferred_profile=pref_p,
            )
            slot.agent = created
            slot.saved_agent_name = created.agent_name
            created.bound_slot = slot
            if slot.active_item_id is not None:
                with suppress(FileNotFoundError):
                    bound = wf.exploration_pool.get(slot.active_item_id)
                    if (
                        bound.status in ACTIVE_EXPLORATION_STATUSES
                        and bound.explorer_name != created.agent_name
                    ):
                        rt = created.agent_runtime
                        model = (
                            rt.model_selection()[0] or rt.agent_config.model or bound.explorer_model
                        )
                        wf.exploration_pool.update(
                            slot.active_item_id,
                            explorer_name=created.agent_name,
                            explorer_model=model,
                        )
                        wf.request_report_refresh()
            wf.save_checkpoint()
            wf.publish_agent_states()
            return created

    async def rotate_over_quota_idle_agents(self) -> None:
        """Retire idle over-quota `Explorer` agents and wake slot loops asynchronously."""
        wf, desired = (
            self.workflow,
            self.desired_active_slots(),
        )
        retired = False
        order = sorted(
            tuple(self.slots),
            key=lambda s: (s.active_item_id is not None or s.slot_index < desired, -s.slot_index),
        )
        for slot in order:
            if (ag := slot.agent) is None:
                continue
            if ag.agent_runtime.closed:
                slot.agent = None
                continue
            if not ag.can_retire_if_over_quota():
                continue
            async with self._slot_lock(slot.slot_index):
                if await self._retire_slot_agent_if_over_quota(slot):
                    retired = True
        if retired:
            self._trim_idle_slots(wf.authorized_explorer_slots())
            wf.save_checkpoint()
            wf.publish_agent_states()
            self.wake_all()

    async def handle_explorer_quota_failover(
        self, slot: ExplorerSlot, agent: ExplorerAgent, error: _te.AgentQuotaExhaustedError
    ) -> None:
        """Fail over onto backup quota or pause `agent` without losing in-flight node state."""
        wf, prior_full, prior_short = self.workflow, agent.get_full_name(), agent.agent_name
        successor, had_history = "", False

        async def _prepare() -> None:
            nonlocal successor, had_history
            slot.agent = None
            slot.preferred_settings = slot.preferred_profile = None
            had_history, successor = await _br.prepare_quota_failover_successor(
                wf, agent, force_history=(slot.active_item_id is not None)
            )
            slot.saved_agent_name = successor

        live = agent if prior_short in agent.workgroup.agents else None
        if not await wf.resolve_quota_exhaustion(
            live, error, required_roles=(ExplorerAgent,), before_replace=_prepare
        ):
            raise error
        if had_history:
            await _br.finalize_quota_failover_handoff(
                wf,
                agent,
                prior_short=prior_short,
                prior_full=prior_full,
                successor_short=successor,
                error=error,
            )

    def _pending_directions_count(self) -> int:
        pending = set(self.workflow.list_requested_directions())
        for s in self.slots:
            if s.active_item_id is None and s.suggested_direction:
                pending.add(s.suggested_direction)
        return len(pending)

    def _return_direction(self, slot: ExplorerSlot) -> bool:
        if not (direction := slot.suggested_direction):
            return False
        slot.suggested_direction = None
        self.workflow.enqueue_requested_direction(direction)
        return True

    def _slot_logical_seat(self, slot: ExplorerSlot, *, agent: BaseAgent | None = None) -> str:
        raw_name = (
            agent.agent_name
            if agent is not None
            else (
                slot.agent.agent_name
                if slot.agent is not None
                else (slot.saved_agent_name or self.resolve_slot_seat_name(slot.slot_index, None))
            )
        )
        return resolve_logical_seat_identity(EXPLORERS_WORKGROUP_NAME, raw_name)[1]

    def _latch_slot_study_cycle_start(
        self, slot: ExplorerSlot, *, agent: BaseAgent | None = None
    ) -> None:
        """Latch pre-node `STUDY` cycle start timestamp once per unbound cycle when a real turn begins."""
        if slot.active_item_id is not None:
            return
        wf = self.workflow
        logical_seat = self._slot_logical_seat(slot, agent=agent)
        if logical_seat in wf.checkpoint.slot_cycle_started_at:
            return
        elapsed = round(max(0.0, float(wf.task.elapsed_seconds)), 3)
        wf.checkpoint.slot_cycle_started_at[logical_seat] = elapsed
        wf.save_checkpoint()

    def consume_slot_prenode_timing(self, slot: ExplorerSlot) -> tuple[float | None, float]:
        """Pop `(study_started_at_seconds, prenode_work_seconds)` for `slot`'s logical seat and persist."""
        wf = self.workflow
        logical_seat = self._slot_logical_seat(slot)
        raw_started = wf.checkpoint.slot_cycle_started_at.pop(logical_seat, None)
        raw_work = wf.checkpoint.slot_prenode_work_seconds.pop(logical_seat, 0.0)
        study_started = (
            round(max(0.0, float(raw_started)), 3)
            if isinstance(raw_started, int | float)
            and not isinstance(raw_started, bool)
            and float(raw_started) >= 0.0
            else None
        )
        prenode_work = (
            round(max(0.0, float(raw_work)), 3)
            if isinstance(raw_work, int | float)
            and not isinstance(raw_work, bool)
            and float(raw_work) > 0.0
            else 0.0
        )
        if raw_started is not None or raw_work:
            wf.save_checkpoint()
        return study_started, prenode_work

    def record_prenode_work_seconds(self, agent: BaseAgent, duration_seconds: float) -> None:
        """Accumulate completed unbound Explorer turn seconds into `slot_prenode_work_seconds`."""
        delta = round(float(duration_seconds), 3)
        if delta <= 0.0:
            return
        slot = getattr(agent, "bound_slot", None)
        if slot is None:
            slot = next((s for s in self.slots if s.agent is agent), None)
        if slot is None or slot.active_item_id is not None:
            return
        logical_seat = self._slot_logical_seat(slot, agent=agent)
        wf = self.workflow
        prev = float(wf.checkpoint.slot_prenode_work_seconds.get(logical_seat, 0.0))
        wf.checkpoint.slot_prenode_work_seconds[logical_seat] = round(prev + delta, 3)
        wf.save_checkpoint()

    def _discard_unbound_slot_prenode_state(
        self,
        slot: ExplorerSlot,
        *,
        agent_name: str | None = None,
    ) -> None:
        """Clear pending pre-node timing/usage and advance watermark when discarding an unbound slot."""
        if slot.active_item_id is not None:
            return
        wf = self.workflow
        raw_name = (
            agent_name
            or (slot.agent.agent_name if slot.agent is not None else None)
            or slot.saved_agent_name
            or self.resolve_slot_seat_name(slot.slot_index, None)
        )
        logical_seat = resolve_logical_seat_identity(EXPLORERS_WORKGROUP_NAME, raw_name)[1]
        had_cycle = logical_seat in wf.checkpoint.slot_cycle_started_at
        had_work = logical_seat in wf.checkpoint.slot_prenode_work_seconds
        wf.checkpoint.slot_cycle_started_at.pop(logical_seat, None)
        wf.checkpoint.slot_prenode_work_seconds.pop(logical_seat, None)
        elapsed = round(max(0.0, float(wf.task.elapsed_seconds)), 3)
        if elapsed > 0.0:
            prev_wm = float(wf.checkpoint.prenode_settled_by_seat.get(logical_seat, 0.0))
            if elapsed > prev_wm:
                wf.checkpoint.prenode_settled_by_seat[logical_seat] = elapsed
        wf.discard_explorer_prenode_usage(EXPLORERS_WORKGROUP_NAME, raw_name)
        if had_cycle or had_work:
            wf.save_checkpoint()

    def _trim_idle_slots(self, max_slots: int, *, allow_current_task: bool = False) -> None:
        cap, current, returned = max(0, int(max_slots)), None, False
        with suppress(RuntimeError):
            current = asyncio.current_task()
        while len(self.slots) > cap:
            tail = self.slots[-1]
            lock, worker = (
                self._slot_locks.get(tail.slot_index),
                self._slot_tasks.get(tail.slot_index),
            )
            busy = (
                tail.active_item_id is not None
                or tail.agent is not None
                or bool(lock and lock.locked())
            )
            if busy or (not allow_current_task and worker is current):
                break
            self.slots.pop()
            self._discard_unbound_slot_prenode_state(tail)
            if tail.saved_agent_name:
                _br.archive_unspawned_member_retirement(
                    self.workflow, EXPLORERS_WORKGROUP_NAME, tail.saved_agent_name
                )
            returned = self._return_direction(tail) or returned
            self._slot_tasks.pop(tail.slot_index, None)
            self._slot_locks.pop(tail.slot_index, None)
            if worker and worker is not current and not worker.done():
                worker.cancel()
        if returned:
            self.wake_all()

    async def _isolate_slot_turn_fault(
        self,
        slot: ExplorerSlot,
        agent: ExplorerAgent,
        error: _te.AgentTurnError,
        *,
        fault_guard: _te.MemberTurnFaultGuard,
    ) -> None:
        wf = self.workflow
        eid = slot.active_item_id
        streak = fault_guard.record_local_fault(f"{slot.state}:{eid or 'unbound'}")
        reason = f"Conversation turn fault in {slot.state}: {error}"
        if streak == 1:
            await _te.isolate_local_worker_fault(agent, reason=f"{slot.state}: {error}")
            wf.save_checkpoint()
            return
        if eid and streak == 2 and eid != BASELINE_ID:
            cfg = agent.agent_runtime.agent_config
            active = wf.agent_scheduler.active_agents.get(agent)
            fallback = (canonical_harness_name(cfg.harness), cfg.model, cfg.effort)
            slot.preferred_settings = active[1] if active else fallback
            slot.preferred_profile = (agent.specialty, cfg.skills, cfg.knowledge)
            await self._handoff_slot_seat(slot, agent, reason=reason, planned=False)
            return

        # Never permanently park or crash sibling Explorer slots on a conversation-local fault:
        # cleanly retire the faulted branch/seat, alert Watchdog urgently, apply short capped
        # exponential backoff, and keep the slot alive for the next round.
        fault_guard.reset()
        slot.consecutive_local_isolations += 1
        isolations = slot.consecutive_local_isolations
        isolation_reason = (
            f"Isolated after {streak} consecutive conversation-local faults in "
            f"{slot.state} (isolation #{isolations}): {error}"
        )

        owner_idx = self._effective_baseline_owner_slot_index(wf.authorized_explorer_slots())
        is_baseline_slot = (eid == BASELINE_ID) or (
            slot.slot_index == owner_idx and not wf.has_baseline_item()
        )
        if eid and not is_baseline_slot:
            retired_fault_item: ExplorationItem | None = None
            with suppress(FileNotFoundError):
                live_item = wf.exploration_pool.get(eid)
                if live_item.status not in SETTLED_EXPLORATION_STATUSES:
                    retired_fault_item = wf.exploration_pool.update(
                        eid,
                        status="retired",
                        branch_stop_reason=isolation_reason,
                    )
            if retired_fault_item is not None:
                await asyncio.to_thread(
                    _reclaim.archive_pool_item_workspace,
                    wf.exploration_pool,
                    retired_fault_item,
                )
            wf.experiments.remove_from_queue(eid)
            slot.active_item_id = None
            slot.pending_check = None
            slot.experiment_return_step = None
            slot.state = self.default_reset_origin()
            slot.feedback = (
                f"Previous branch #{eid} was retired after repeated local turn faults ({error}). "
                "Start a fresh direction."
            )
            wf.request_workspace_reclamation()
            wf.request_report_refresh()

        self._handoff_baseline_owner_if_phase_a(slot, reason=isolation_reason)

        if agent.agent_name in agent.workgroup.agents and not agent.state.is_terminal:
            await self._handoff_slot_seat(
                slot,
                agent,
                reason=isolation_reason,
                planned=False,
            )
        else:
            await _te.isolate_local_worker_fault(agent, reason=isolation_reason)
            if slot.agent is agent:
                slot.agent = None

        node_tag = f"#{eid}" if eid else ("pre-#0" if is_baseline_slot else "unbound")
        wf.request_watchdog_review(
            f"explorer_local_fault_isolated(slot={slot.slot_index},node={node_tag},"
            f"streak={streak},isolations={isolations}): {error}",
            urgent=True,
        )
        wf.save_checkpoint()
        wf.publish_agent_states()
        self.wake_all()
        backoff_s = min(_MAX_FAULT_BACKOFF_SECONDS, 5.0 * (2 ** min(isolations - 1, 4)))
        if not wf.should_stop_execution():
            await wf.wait_for_first_signal(
                asyncio.sleep(backoff_s),
                wf.stop_requested.wait(),
                wf.task.wait_for_stop(),
            )

    async def _handoff_slot_seat(
        self,
        slot: ExplorerSlot,
        agent: ExplorerAgent,
        *,
        reason: str,
        note: str = "",
        planned: bool = True,
    ) -> str:
        successor = await _br.retire_agent_onto_successor_seat(
            agent, reason=reason, note=note, planned=planned
        )
        slot.agent, slot.saved_agent_name = None, successor
        self.workflow.save_checkpoint()
        self.workflow.publish_agent_states()
        return successor

    async def _retire_slot_agent_if_over_quota(
        self, slot: ExplorerSlot, *, force_overflow: bool = False
    ) -> bool:
        if (ag := slot.agent) is None:
            return False
        if force_overflow:
            busy = (
                ag.foreground_turn_lock.locked()
                or ag.agent_runtime.turn_active
                or ag.state.is_terminal
            )
            if busy:
                return False
            ag_name = ag.agent_name
            await ag.workgroup.discard_member(ag, forget_saved_name=True, record_retired=True)
            if slot.active_item_id is None:
                self._discard_unbound_slot_prenode_state(slot, agent_name=ag_name)
            slot.agent = slot.saved_agent_name = None
        else:
            if not ag.can_retire_if_over_quota():
                return False
            if slot.active_item_id is not None:
                # Preserve agents holding an active in-flight node across headcount shrinks;
                # only hand off mid-node when the agent's model was removed (quota == 0) or depleted.
                sched = self.workflow.agent_scheduler
                sched_slot = sched.active_agents.get(ag)
                if sched_slot is not None:
                    role_cls, settings = sched_slot
                    limit = sched.slot_quota(role_cls, settings)
                    if limit != 0 and not sched.is_pair_exhausted(settings[0], settings[1]):
                        return False
            if (
                slot.slot_index < self.workflow.authorized_explorer_slots()
                or slot.active_item_id is not None
            ):
                reason = f"Live model switch from {ag.get_full_name()}"
                await self._handoff_slot_seat(slot, ag, reason=reason, planned=False)
            else:
                if not await ag.retire_if_over_quota():
                    return False
                if slot.active_item_id is None:
                    self._discard_unbound_slot_prenode_state(slot, agent_name=ag.agent_name)
                slot.agent = slot.saved_agent_name = None
                self.workflow.save_checkpoint()
        slot.preferred_settings = slot.preferred_profile = None
        return True

    async def _rotate_slot_agent_if_needed(self, slot: ExplorerSlot, agent: ExplorerAgent) -> bool:
        """Open a fresh Explorer seat ONLY when entering `REFLECT` with `compactions >= 3`.

        Never mechanically rotates a winning Explorer between nodes or mid-`STUDY`/`WORK`.
        """
        if slot.state != ExplorerStep.REFLECT:
            return False
        if agent.agent_runtime.closed or agent.state.is_terminal:
            return False
        decision = agent.evaluate_explorer_reflect_rotation_decision()
        if not decision.should_recycle:
            return False
        reason = (
            decision.reason
            or f"explorer_reflect_fresh_brain(compactions={agent.observed_compaction_events})"
        )
        wf = self.workflow
        async with self._slot_lock(slot.slot_index):
            if (
                slot.agent is not agent
                or agent.state.is_terminal
                or slot.state != ExplorerStep.REFLECT
            ):
                return False
            cfg = agent.agent_runtime.agent_config
            active = wf.agent_scheduler.active_agents.get(agent)
            fallback = (canonical_harness_name(cfg.harness), cfg.model, cfg.effort)
            slot.preferred_settings = active[1] if active else fallback
            slot.preferred_profile = (agent.specialty, cfg.skills, cfg.knowledge)
            await self._handoff_slot_seat(slot, agent, reason=reason, planned=True)
            return True
