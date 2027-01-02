# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single-step control-plane `ResourceManagerDriver` (`MANAGE_RESOURCES <-> AWAIT_EVENT`).

Delegates hardware catalog persistence, `<1s/$0` live probing, lease serialization, and
verified UID+Cookie process cleanup to the pure data-plane module `resource_broker.py`, while
owning `ResourceManager` seat slots, event/timer wakeups, compaction rotations, and quota
failovers.
"""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Callable, Coroutine
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from forersi.agent_runtimes import canonical_harness_name
from forersi.agent_runtimes.usage.store import parse_member_seat_and_generation
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes._supervision import RestartPolicy
from forersi.workflow_runtimes.agent_scheduler import AllocationProfileTuple, ModelSettings
from forersi.workflow_runtimes.base_agent import AgentState
from forersi.workflow_runtimes.handoffs.briefing import (
    archive_unspawned_member_retirement,
    check_boundary_rotation_due,
    finalize_quota_failover_handoff,
    has_pending_turn1_briefing,
    prepare_quota_failover_successor,
    retire_agent_onto_successor_seat,
)
from forersi.workflow_runtimes.handoffs.turn_errors import (
    AgentQuotaExhaustedError,
    AgentStepSubmissionError,
    AgentTurnError,
    MemberTurnFaultGuard,
    is_closed_runtime_turn_race,
    is_conversation_local_turn_fault,
    isolate_local_worker_fault,
)

from .checkpoint import RESOURCE_MANAGERS_WORKGROUP_NAME
from .resource_broker import (
    CATALOG_FILENAME,
    LEASES_FILENAME,
    RESOURCES_DIR_NAME,
    ResourceBroker,
    ResourceCatalog,
    ResourceLease,
    ResourceUnitSpec,
    cleanup_resource_managers_on_stop,
    clear_resource_cleanup_marker,
    grant_resource_cleanup_trust,
    has_resource_cleanup_trust,
    reap_cookie_processes,
    reap_session_seat_cookies,
    revoke_resource_cleanup_trust,
)
from .state_machine import RESOURCE_MANAGER_STATE_GRAPH, ResourceManagerStep

if TYPE_CHECKING:
    from .tools import ResourceManagerAgent
    from .workflow import TaskDefaultWorkflow

__all__ = [
    "CATALOG_FILENAME",
    "LEASES_FILENAME",
    "RESOURCES_DIR_NAME",
    "ResourceBroker",
    "ResourceCatalog",
    "ResourceLease",
    "ResourceManagerDriver",
    "ResourceManagerSlot",
    "ResourceUnitSpec",
    "cleanup_resource_managers_on_stop",
    "clear_resource_cleanup_marker",
    "grant_resource_cleanup_trust",
    "has_resource_cleanup_trust",
    "reap_cookie_processes",
    "reap_session_seat_cookies",
    "revoke_resource_cleanup_trust",
]


@dataclass(slots=True)
class ResourceManagerSlot:
    """Single-owner in-memory handle for one `ResourceManager` worker seat."""

    worker_index: int
    saved_agent_name: str = ""
    agent: ResourceManagerAgent | None = None
    task: asyncio.Task[None] | None = None
    wake_event: asyncio.Event = field(default_factory=asyncio.Event)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    running: bool = False
    turn_active: bool = False
    last_active_at: float = 0.0
    preferred_settings: tuple[ModelSettings, AllocationProfileTuple] | None = None

    @property
    def seat_name(self) -> str:
        if self.agent is not None:
            return self.agent.agent_name
        return self.saved_agent_name or f"resource-manager-{self.worker_index + 1}"


@dataclass(frozen=True, slots=True)
class _CheckinTimer:
    wake_at_monotonic: float
    note: str


class ResourceManagerDriver:
    """Single owner of `ResourceManager` seats, host `ResourceBroker`, and single-step event loop."""

    def __init__(self, workflow: TaskDefaultWorkflow) -> None:
        self.workflow = workflow
        self.initialized: bool = False
        self._slots: dict[int, ResourceManagerSlot] = {}
        self._checkin_timers: dict[str, _CheckinTimer] = {}
        self._pending_event_reasons: list[str] = []
        self._state_lock = threading.RLock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self.broker = ResourceBroker(
            workflow.session_directory,
            on_event_wake=self.notify_event,
        )

    @property
    def saved_agent_names(self) -> list[str]:
        with self._state_lock:
            if not self._slots:
                return []
            max_idx = max(self._slots)
            names = [
                self._slots[idx].saved_agent_name if idx in self._slots else ""
                for idx in range(max_idx + 1)
            ]
        while names and not names[-1]:
            names.pop()
        return names

    def resources_dir(self) -> Path:
        path = self.broker.resources_dir
        path.mkdir(mode=0o755, parents=True, exist_ok=True)
        return path

    def private_eval_dir(self) -> Path:
        return self.workflow.private_eval_directory

    def has_pending_checkin(self, seat_name: str) -> bool:
        with self._state_lock:
            return _logical_rm_seat(seat_name) in self._checkin_timers

    def checkin_note(self, seat_name: str) -> str:
        with self._state_lock:
            if (timer := self._checkin_timers.get(_logical_rm_seat(seat_name))) is not None:
                return timer.note or "periodic health check"
        return ""

    def active_slot_agent_names(self) -> list[str]:
        max_rm = self.workflow.authorized_resource_manager_slots()
        with self._state_lock:
            count = max(max_rm, (max(self._slots) + 1) if self._slots else 0)
            names: list[str] = []
            for idx in range(count):
                slot = self._slots.get(idx)
                if slot is not None and slot.agent is not None and not slot.agent.state.is_terminal:
                    names.append(slot.agent.agent_name)
                elif slot is not None and slot.saved_agent_name:
                    names.append(slot.saved_agent_name)
                elif idx < max_rm:
                    names.append(f"resource-manager-{idx + 1}")
        return list(dict.fromkeys(names))

    def snapshot_agent_names(self) -> list[str]:
        return self.saved_agent_names

    def clear_pending_timers(self) -> None:
        with self._state_lock:
            self._checkin_timers.clear()

    def notify_event(self, reason: str = "") -> None:
        """Wake `ResourceManager` on an event and automatically reset fallback periodic timers."""
        cleaned = reason.strip()

        def _do_notify() -> None:
            with self._state_lock:
                if cleaned and cleaned not in self._pending_event_reasons:
                    self._pending_event_reasons.append(cleaned)
                if cleaned:
                    self._checkin_timers.clear()
                all_slots = tuple(self._slots.values())
            for slot in all_slots:
                slot.wake_event.set()

        self._run_on_loop_threadsafe(_do_notify)

    def schedule_checkin(
        self,
        seat_name: str,
        *,
        wake_after_seconds: float,
        note: str = "",
    ) -> dict[str, object]:
        """Arm or clear the fallback periodic check-in timer (auto-reset on any event wake)."""
        logical = _logical_rm_seat(seat_name)
        cleaned_note = note.strip()
        if wake_after_seconds <= 0:
            with self._state_lock:
                self._checkin_timers.pop(logical, None)
            return {"seat": logical, "scheduled": False}
        seconds = max(10.0, float(wake_after_seconds))
        with self._state_lock:
            self._checkin_timers[logical] = _CheckinTimer(
                wake_at_monotonic=time.monotonic() + seconds,
                note=cleaned_note,
            )
        return {
            "seat": logical,
            "scheduled": True,
            "wake_after_seconds": round(seconds, 1),
            "note": cleaned_note,
        }

    def ensure_saved_slot_names(self, max_workers: int) -> bool:
        changed = False
        for idx in range(max(0, int(max_workers))):
            slot = self._slot(idx)
            if not slot.saved_agent_name:
                slot.saved_agent_name = self._seat_name(idx)
                changed = True
        return changed

    def ensure_worker_capacity(self, max_workers: int) -> bool:
        cap = max(0, int(max_workers))
        scaled_up = self.ensure_saved_slot_names(cap)
        if (workspace_id := self.workflow.active_pool_workspace_id) is None:
            return scaled_up
        for idx in range(cap):
            slot = self._slot(idx)
            if slot.task is None or slot.task.done():
                slot.task = self.workflow.spawn_pool_worker_task(
                    lambda slot_index=idx, ws_id=workspace_id: self.run_resource_manager_worker(
                        slot_index, ws_id
                    ),
                    name=f"resource_manager:{idx}",
                    policy=RestartPolicy.PERMANENT,
                )
        return scaled_up

    def active_worker_tasks(self) -> tuple[asyncio.Task[None], ...]:
        return tuple(
            slot.task
            for slot in self._slots.values()
            if slot.task is not None and not slot.task.done()
        )

    def clear_worker_tasks(self) -> tuple[asyncio.Task[None], ...]:
        tasks = tuple(slot.task for slot in self._slots.values() if slot.task is not None)
        for slot in self._slots.values():
            slot.task = None
        return tasks

    def restore_from_checkpoint(self) -> None:
        ckpt = self.workflow.checkpoint
        with self._state_lock:
            for slot in self._slots.values():
                slot.saved_agent_name = ""
            for idx, name in enumerate(ckpt.resource_manager_pool_agents):
                if name:
                    self._slot(idx).saved_agent_name = name
            self._checkin_timers.clear()
        self.initialized = (
            bool(ckpt.resource_manager_initialized) or self.broker.catalog_path.is_file()
        )

    async def run_resource_manager_worker(self, worker_index: int, workspace_id: str) -> None:
        """Drive one `ResourceManager` seat across `MANAGE_RESOURCES <-> AWAIT_EVENT`."""
        self._capture_loop()
        slot = self._slot(worker_index)
        state = (
            ResourceManagerStep.MANAGE_RESOURCES
            if (worker_index == 0 and not self.initialized)
            else ResourceManagerStep.AWAIT_EVENT
        )
        agent: ResourceManagerAgent | None = None
        fault_guard = MemberTurnFaultGuard()
        wake_reason = (
            "initial resource setup" if state == ResourceManagerStep.MANAGE_RESOURCES else ""
        )
        slot.running = True
        try:
            while not self.workflow.should_stop_execution():
                agent = slot.agent if slot.agent is not None else agent
                if agent is not None and (agent.agent_runtime.closed or agent.state.is_terminal):
                    if slot.agent is agent:
                        slot.agent = None
                    agent = None

                desired = self.workflow.authorized_resource_manager_slots()
                seat_name = agent.agent_name if agent is not None else slot.seat_name
                logical_seat = _logical_rm_seat(seat_name)

                if worker_index >= desired:
                    if agent is not None and self.workflow.agent_scheduler.is_agent_over_quota(
                        agent
                    ):
                        async with slot.lock:
                            if await self._retire_worker_if_over_quota(
                                worker_index, agent, preserve_seat=False
                            ):
                                agent = None
                    slot.wake_event.clear()
                    await self._sleep_until_wake(worker_index, timeout=None)
                    continue

                if state == ResourceManagerStep.AWAIT_EVENT:
                    slot.wake_event.clear()
                    if agent is not None and agent.needs_boundary_seat_account_switch():
                        await agent.apply_pending_seat_account_switch()
                    has_inbox = self._has_inbox_for(agent, seat_name)
                    has_pending_briefing = agent is not None and has_pending_turn1_briefing(agent)
                    pending_reqs = self.broker.pending_requests_snapshot()
                    now = time.monotonic()
                    with self._state_lock:
                        event_reasons = list(self._pending_event_reasons)
                        timer = self._checkin_timers.get(logical_seat)
                        timer_due = timer is not None and now >= timer.wake_at_monotonic
                        should_wake = bool(
                            pending_reqs
                            or event_reasons
                            or has_inbox
                            or has_pending_briefing
                            or timer_due
                            or (worker_index == 0 and not self.initialized)
                        )
                        if should_wake:
                            self._pending_event_reasons.clear()
                            if timer_due:
                                self._checkin_timers.pop(logical_seat, None)
                    if should_wake:
                        reasons: list[str] = []
                        if worker_index == 0 and not self.initialized:
                            reasons.append("initial resource setup")
                        if pending_reqs:
                            reasons.append(f"{len(pending_reqs)} contended resource request(s)")
                        reasons.extend(event_reasons)
                        if has_inbox:
                            reasons.append("teammate message")
                        if timer_due and timer is not None:
                            reasons.append(f"periodic check-in: {timer.note or 'health check'}")
                        wake_reason = "; ".join(dict.fromkeys(reasons))
                        RESOURCE_MANAGER_STATE_GRAPH.validate_transition(
                            state, ResourceManagerStep.MANAGE_RESOURCES
                        )
                        state = ResourceManagerStep.MANAGE_RESOURCES
                        continue

                    if agent is not None:
                        await agent.set_state(
                            AgentState.WAITING if timer is not None else AgentState.SLEEPING
                        )
                        self.workflow.publish_agent_states()
                    sleep_timeout = (
                        max(1.0, timer.wake_at_monotonic - now) if timer is not None else None
                    )
                    await self._sleep_until_wake(worker_index, timeout=sleep_timeout)
                    continue

                is_initial = not self.initialized
                with self._state_lock:
                    slot.turn_active = True
                    slot.last_active_at = time.monotonic()
                try:
                    agent = await self._ensure_worker_agent(worker_index, workspace_id, agent)
                    if await self._rotate_worker_if_needed(worker_index, agent) is None:
                        agent = await self._ensure_worker_agent(worker_index, workspace_id, None)
                    agent.reset_turn_tracking()
                    lease_state = await self.broker.list_leases_and_probe()
                    prompt = await self._build_prompt(
                        agent,
                        "resource_manager/manage_resources.j2",
                        {
                            "is_initial_setup": is_initial,
                            "wake_reason": wake_reason,
                            "lease_state": lease_state,
                        },
                    )
                    wake_reason = ""
                    ok, agent = await self._run_turn(
                        worker_index=worker_index,
                        agent=agent,
                        prompt=prompt,
                        fault_guard=fault_guard,
                    )
                    if ok:
                        if is_initial:
                            self.initialized = True
                            self.workflow.checkpoint.resource_manager_initialized = True
                            self.workflow.save_checkpoint()
                        if agent is not None:
                            agent = await self._rotate_worker_if_needed(worker_index, agent)
                finally:
                    with self._state_lock:
                        slot.turn_active = False
                        slot.last_active_at = time.monotonic()
                RESOURCE_MANAGER_STATE_GRAPH.validate_transition(
                    state, ResourceManagerStep.AWAIT_EVENT
                )
                state = ResourceManagerStep.AWAIT_EVENT
        finally:
            with self._state_lock:
                slot.running = False
                slot.turn_active = False

    async def rotate_over_quota_idle_agents(self) -> None:
        desired = self.workflow.authorized_resource_manager_slots()
        retired_any = False
        ordered = sorted(
            (
                (slot.worker_index, slot)
                for slot in tuple(self._slots.values())
                if slot.agent is not None
            ),
            key=lambda pair: (pair[0] < desired, -pair[0]),
        )
        for w_idx, slot in ordered:
            current = slot.agent
            if current is None:
                continue
            if current.agent_runtime.closed or current.state.is_terminal:
                slot.agent = None
                continue
            if (
                not self.workflow.agent_scheduler.is_agent_over_quota(current)
                or current.foreground_turn_lock.locked()
                or current.agent_runtime.turn_active
            ):
                continue
            async with slot.lock:
                if slot.agent is current and await self._retire_worker_if_over_quota(
                    w_idx, current, preserve_seat=(w_idx < desired)
                ):
                    retired_any = True
        if self._trim_unspawned_over_quota_saved_names(desired):
            retired_any = True
        if retired_any:
            self.workflow.save_checkpoint()
            self.workflow.publish_agent_states()
        self.notify_event()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _slot(self, worker_index: int) -> ResourceManagerSlot:
        with self._state_lock:
            return self._slots.setdefault(
                worker_index, ResourceManagerSlot(worker_index=worker_index)
            )

    def _seat_name(self, worker_index: int) -> str:
        slot = self._slots.get(worker_index)
        if slot is not None and slot.saved_agent_name:
            return slot.saved_agent_name
        return f"resource-manager-{worker_index + 1}"

    def _set_worker_saved_agent_name(self, worker_index: int, agent_name: str) -> None:
        self._slot(worker_index).saved_agent_name = agent_name

    def _worker_index_for_seat(self, seat_name: str) -> int | None:
        logical = _logical_rm_seat(seat_name)
        with self._state_lock:
            for w_idx, slot in self._slots.items():
                if slot.agent is not None and _logical_rm_seat(slot.agent.agent_name) == logical:
                    return w_idx
            max_slots = max(
                (max(self._slots) + 1) if self._slots else 0,
                self.workflow.authorized_resource_manager_slots(),
            )
            for w_idx in range(max_slots):
                if _logical_rm_seat(self._seat_name(w_idx)) == logical:
                    return w_idx
        _, seat_num, _ = parse_member_seat_and_generation(seat_name)
        return seat_num - 1 if seat_num >= 1 else None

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

    def _has_inbox_for(self, agent: ResourceManagerAgent | None, seat_name: str) -> bool:
        if agent is not None and agent.inbox:
            return True
        group = self.workflow.workgroups.workgroups_by_name.get(RESOURCE_MANAGERS_WORKGROUP_NAME)
        if group is None:
            return False
        reserved = self.workflow.saved_workgroup_member_names(RESOURCE_MANAGERS_WORKGROUP_NAME)
        return group.has_saved_inbox_for(
            seat_name,
            role_prefix="resource-manager",
            extra_reserved_names=reserved,
        )

    def _trim_unspawned_over_quota_saved_names(self, desired_workers: int) -> bool:
        trimmed = False
        for w_idx in sorted(self._slots, reverse=True):
            if w_idx < desired_workers:
                continue
            slot = self._slots[w_idx]
            live = slot.agent
            if (
                live is not None and not live.agent_runtime.closed and not live.state.is_terminal
            ) or not (saved := slot.saved_agent_name):
                continue
            slot.saved_agent_name = ""
            archive_unspawned_member_retirement(
                self.workflow, RESOURCE_MANAGERS_WORKGROUP_NAME, saved
            )
            trimmed = True
        return trimmed

    async def _build_prompt(
        self,
        agent: ResourceManagerAgent,
        template: str,
        extra: dict[str, object],
    ) -> str:
        wf = self.workflow
        user_hdr = wf.render_role_prompt(
            "common/user.j2",
            {
                "viewer_workgroup": agent.workgroup.workgroup_name,
                "viewer_member": agent.get_full_name(),
            },
        )
        rev = wf.task.current_task
        experiment_resources = (
            rev.task_submission.constraints.resources.experiment_resources
            if rev is not None
            else None
        )
        base_ctx: dict[str, object] = {
            "resources_dir": self.resources_dir(),
            "catalog_path": self.broker.catalog_path,
            "infra_dir": wf.infra_directory,
            "profiling_dir": wf.profiling_directory,
            "private_eval_dir": self.private_eval_dir(),
            "experiment_resources": experiment_resources,
            **extra,
        }
        body = wf.render_role_prompt(template, base_ctx)
        return merge_prompts([user_hdr, body])

    async def _sleep_until_wake(self, worker_index: int, *, timeout: float | None) -> None:
        self._capture_loop()
        waiters: list[Coroutine[Any, Any, Any]] = [
            self._slot(worker_index).wake_event.wait(),
            self.workflow.stop_requested.wait(),
            self.workflow.task.wait_for_stop(),
        ]
        if timeout is not None:
            waiters.append(asyncio.sleep(timeout))
        await self.workflow.wait_for_first_signal(*waiters)

    async def _run_turn(
        self,
        *,
        worker_index: int,
        agent: ResourceManagerAgent,
        prompt: str,
        fault_guard: MemberTurnFaultGuard,
    ) -> tuple[bool, ResourceManagerAgent | None]:
        step = ResourceManagerStep.MANAGE_RESOURCES
        expected = RESOURCE_MANAGER_STATE_GRAPH.get(step).expected_tool_calls()

        def _is_step_complete() -> bool:
            if agent.made_progress_in_turn:
                return True
            calls = agent.step_tool_calls
            return bool(
                calls is not None and calls.expected is expected and calls.has_expected_tool_calls()
            )

        try:
            submitted = await agent.request_submission(
                prompt,
                expected,
                retry_prompt=(
                    "Call `publish_resource_catalog`, `manage_resource_lease`, or `schedule_checkin`."
                ),
                is_step_complete=_is_step_complete,
            )
            if not submitted:
                if (
                    self.workflow.should_stop_execution()
                    or agent.agent_runtime.closed
                    or agent.state.is_terminal
                ):
                    return False, None
                if (post_err := agent.post_submission_quota_error) is not None:
                    agent.post_submission_quota_error = None
                    await self._handle_quota_failover(worker_index, agent, post_err)
                    return False, None
                raise AgentStepSubmissionError(
                    f"{agent.get_full_name()} did not call {sorted(expected.tools)} in `{step}`.",
                    agent=agent,
                    step=str(step),
                    expected_tools=tuple(sorted(expected.tools)),
                )
            fault_guard.reset()
            if (post_err := agent.post_submission_quota_error) is not None:
                agent.post_submission_quota_error = None
                await self._handle_quota_failover(worker_index, agent, post_err)
                return True, None
            return True, agent
        except AgentQuotaExhaustedError as quota_err:
            await self._handle_quota_failover(worker_index, agent, quota_err)
            return False, None
        except AgentTurnError as err:
            if is_conversation_local_turn_fault(err, include_exhausted_transient=True):
                streak = fault_guard.record_local_fault(str(step))
                if streak < 3:
                    await isolate_local_worker_fault(agent, reason=f"{step}: {err}")
                    if not self.workflow.should_stop_execution():
                        await self.workflow.wait_for_first_signal(
                            asyncio.sleep(min(15.0, 2.0 * streak)),
                            self.workflow.stop_requested.wait(),
                            self.workflow.task.wait_for_stop(),
                        )
                    return False, agent
                self.workflow.request_watchdog_review(
                    f"resource_manager_turn_fault_exhausted(seat={agent.agent_name})",
                    urgent=True,
                )
                self.workflow.save_checkpoint()
            raise
        except RuntimeError as rt_err:
            if is_closed_runtime_turn_race(
                rt_err,
                agent,
                workflow_stopping=self.workflow.should_stop_execution(),
            ):
                slot = self._slot(worker_index)
                if slot.agent is agent:
                    slot.agent = None
                return False, None
            raise

    async def _ensure_worker_agent(
        self,
        worker_index: int,
        workspace_id: str,
        current: ResourceManagerAgent | None,
    ) -> ResourceManagerAgent:
        slot = self._slot(worker_index)
        async with slot.lock:
            group = self.workflow.workgroups.ensure(RESOURCE_MANAGERS_WORKGROUP_NAME)
            await group.reactivate_members(self.workflow)
            active = slot.agent if slot.agent is not None else current
            if (
                active is not None
                and not active.agent_runtime.closed
                and not active.state.is_terminal
                and not await self._retire_worker_if_over_quota(worker_index, active)
            ):
                group.drain_saved_inbox_into(
                    active,
                    role_prefix="resource-manager",
                    extra_reserved_names=self.workflow.saved_workgroup_member_names(
                        RESOURCE_MANAGERS_WORKGROUP_NAME
                    ),
                )
                slot.agent = active
                return active
            if active is not None and slot.agent is active:
                slot.agent = None
            with suppress(OSError):
                self.private_eval_dir().mkdir(mode=0o700, parents=True, exist_ok=True)
            pref = slot.preferred_settings
            from .tools import ResourceManagerAgent

            created = await self.workflow.agent_scheduler.create_agent(
                agent_class=ResourceManagerAgent,
                workgroup=group,
                workflow=self.workflow,
                workspace_id=workspace_id,
                is_entry_agent=False,
                saved_agent_name=self._seat_name(worker_index),
                preferred_settings=pref[0] if pref else None,
                preferred_profile=pref[1] if pref else None,
            )
            slot.agent = created
            slot.saved_agent_name = created.agent_name
            self.workflow.save_checkpoint()
            self.workflow.publish_agent_states()
            return created

    async def _handoff_worker_seat(
        self,
        worker_index: int,
        agent: ResourceManagerAgent,
        *,
        reason: str,
        note: str = "",
        planned: bool = True,
    ) -> str:
        successor = await retire_agent_onto_successor_seat(
            agent, reason=reason, note=note, planned=planned
        )
        slot = self._slot(worker_index)
        slot.agent = None
        slot.saved_agent_name = successor
        self.workflow.save_checkpoint()
        self.workflow.publish_agent_states()
        return successor

    async def _retire_worker_if_over_quota(
        self,
        worker_index: int,
        agent: ResourceManagerAgent,
        *,
        preserve_seat: bool = True,
    ) -> bool:
        if not agent.can_retire_if_over_quota():
            return False
        if preserve_seat:
            await self._handoff_worker_seat(
                worker_index,
                agent,
                reason=f"Live model switch from {agent.get_full_name()}",
                planned=False,
            )
            self._slot(worker_index).preferred_settings = None
            return True
        if not await agent.retire_if_over_quota():
            return False
        prior = agent.agent_name
        slot = self._slot(worker_index)
        with self._state_lock:
            slot.agent = None
            slot.preferred_settings = None
            if slot.saved_agent_name == prior:
                slot.saved_agent_name = ""
        return True

    async def _rotate_worker_if_needed(
        self,
        worker_index: int,
        agent: ResourceManagerAgent,
    ) -> ResourceManagerAgent | None:
        if (reason := check_boundary_rotation_due(agent)) is None:
            return agent
        worker_slot = self._slot(worker_index)
        async with worker_slot.lock:
            if agent.state.is_terminal:
                return None
            cfg = agent.agent_runtime.agent_config
            sched_slot = self.workflow.agent_scheduler.active_agents.get(agent)
            settings: ModelSettings = (
                sched_slot[1]
                if sched_slot
                else (canonical_harness_name(cfg.harness), cfg.model, cfg.effort)
            )
            worker_slot.preferred_settings = (
                settings,
                (agent.specialty, cfg.skills, cfg.knowledge),
            )
            await self._handoff_worker_seat(
                worker_index,
                agent,
                reason=reason,
                note=(
                    f"Continue resource management from `{self.resources_dir()}` without "
                    "disturbing shared warm daemons or active Explorer leases."
                ),
            )
            return None

    async def _handle_quota_failover(
        self,
        worker_index: int,
        agent: ResourceManagerAgent | None,
        error: AgentQuotaExhaustedError,
    ) -> None:
        from .tools import ResourceManagerAgent

        target = (error.agent if isinstance(error.agent, ResourceManagerAgent) else None) or agent
        prior_short = target.agent_name if target else ""
        prior_full = target.get_full_name() if target else ""
        successor_short, had_history = "", False

        async def _prepare() -> None:
            nonlocal successor_short, had_history
            self._slot(worker_index).preferred_settings = None
            if target is None:
                return
            for slot in self._slots.values():
                if slot.agent is target:
                    slot.agent = None
                    slot.preferred_settings = None
            had_history, successor_short = await prepare_quota_failover_successor(
                self.workflow, target
            )
            if successor_short:
                self._set_worker_saved_agent_name(worker_index, successor_short)

        live_discard = (
            target
            if (target is not None and target.agent_name in target.workgroup.agents)
            else None
        )
        if not await self.workflow.resolve_quota_exhaustion(
            live_discard, error, required_roles=(ResourceManagerAgent,), before_replace=_prepare
        ):
            raise error
        if target is not None and had_history:
            await finalize_quota_failover_handoff(
                self.workflow,
                target,
                prior_short=prior_short,
                prior_full=prior_full,
                successor_short=successor_short,
                error=error,
            )
        self.notify_event()


def _logical_rm_seat(seat_name: str) -> str:
    cleaned = seat_name.strip()
    if not cleaned:
        return "resource-manager-1"
    role_prefix, seat_num, _ = parse_member_seat_and_generation(cleaned)
    return f"{role_prefix}-{seat_num}" if (role_prefix and seat_num >= 1) else cleaned
