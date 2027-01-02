# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Declarative 5-step small-step state graphs and slot scaling for `TaskDefaultWorkflow`.

All legal cognitive steps, Jinja2 templates, mandatory MCP exit tools, and outgoing transitions
for `Explorer` and `Experimenter` live in `EXPLORER_STATE_GRAPH` and `EXPERIMENTER_STATE_GRAPH`.

Explorer nonlinear 5-step graph:
    STUDY <--> REFLECT <--> WORK <--> AWAIT_EXPERIMENT
      ^          ^           |          ^
      |          |           +----------+
      |          +--- BLIND_CHECK <-----+
      +--------------------|
                           +--> STUDY   (accepted cleanly / next direction)
                           +--> REFLECT (Checker-routed expectation/assumption check)
                           +--> WORK    (revise / fix bug / keep attacking)
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from forersi.workflow_runtimes.exploration_pool import (
    ACTIVE_EXPLORATION_STATUSES,
    ExplorationItem,
    resolve_top_level_root_map,
)
from forersi.workflow_runtimes.state_graph import StateGraph, StepSpec

if TYPE_CHECKING:
    from .tools import ExplorerAgent

__all__ = [
    "EXPERIMENTER_STATE_GRAPH",
    "EXPLORER_STATE_GRAPH",
    "ExperimenterStep",
    "ExplorerSlot",
    "ExplorerStep",
    "PendingCheckSubmission",
    "collect_peer_slot_activities",
    "compute_desired_active_explorers",
]


class ExplorerStep(StrEnum):
    """Explicit 5-step nonlinear cognitive states for each autonomous `ExplorerSlot`."""

    STUDY = "study"
    REFLECT = "reflect"
    WORK = "work"
    AWAIT_EXPERIMENT = "await_experiment"
    BLIND_CHECK = "blind_check"

    @property
    def is_external_wait(self) -> bool:
        """Return `True` for zero-token passive waits on `Experimenter` or blind `Checker`."""
        return self in (ExplorerStep.AWAIT_EXPERIMENT, ExplorerStep.BLIND_CHECK)


class ExperimenterStep(StrEnum):
    """Explicit small-step cognitive states for each `Experimenter` worker."""

    STUDY_ENVIRONMENT = "study_environment"
    AWAIT_QUEUE = "await_queue"
    RUN_EXPERIMENT = "run_experiment"


EXPLORER_STATE_GRAPH: StateGraph[ExplorerStep] = StateGraph(
    "task-default/explorer",
    (
        StepSpec(
            state=ExplorerStep.STUDY,
            purpose=(
                "Lock-free primary research and direction framing: inspect frontier, raw artifacts, "
                "primary docs/repos/papers, and peer directions, update target_profile.md or "
                "landmarks, then open a real exploring node directly into WORK via `open_node` "
                "(or return to an already-open node via `complete_study(next_step='work')`)."
            ),
            template="explorer/study.j2",
            exit_tools=frozenset(
                {
                    "open_node",
                    "complete_study",
                    "enter_reflect",
                    "submit_experiment",
                    "submit_for_check",
                }
            ),
            allowed_next=frozenset(
                {
                    ExplorerStep.STUDY,
                    ExplorerStep.REFLECT,
                    ExplorerStep.WORK,
                    ExplorerStep.AWAIT_EXPERIMENT,
                    ExplorerStep.BLIND_CHECK,
                }
            ),
        ),
        StepSpec(
            state=ExplorerStep.REFLECT,
            purpose=(
                "Lock-free focused reflection (on-demand via Explorer or routed by Checker): "
                "reconcile expectation vs reality, update assumptions, notify peers or "
                "knowledge-1 if useful, then route via `open_node`, `complete_reflection` "
                "(WORK or STUDY), or `submit_for_check` (BLIND_CHECK)."
            ),
            template="explorer/reflect.j2",
            exit_tools=frozenset(
                {
                    "open_node",
                    "complete_reflection",
                    "submit_for_check",
                }
            ),
            allowed_next=frozenset(
                {
                    ExplorerStep.WORK,
                    ExplorerStep.STUDY,
                    ExplorerStep.AWAIT_EXPERIMENT,
                    ExplorerStep.BLIND_CHECK,
                }
            ),
        ),
        StepSpec(
            state=ExplorerStep.WORK,
            purpose=(
                "Implement, run local diagnostics, optionally update parent metadata "
                "(`set_parents`), inspect raw experiment results, then enter STUDY or REFLECT, "
                "queue an experiment (AWAIT_EXPERIMENT), or submit to BLIND_CHECK."
            ),
            template="explorer/work.j2",
            exit_tools=frozenset(
                {
                    "enter_study",
                    "enter_reflect",
                    "submit_experiment",
                    "submit_for_check",
                }
            ),
            allowed_next=frozenset(
                {
                    ExplorerStep.STUDY,
                    ExplorerStep.REFLECT,
                    ExplorerStep.AWAIT_EXPERIMENT,
                    ExplorerStep.BLIND_CHECK,
                }
            ),
        ),
        StepSpec(
            state=ExplorerStep.AWAIT_EXPERIMENT,
            purpose="Zero-token wait until Experimenter submits objective results or returns a crash.",
            template=None,
            exit_tools=frozenset(),
            allowed_next=frozenset(
                {
                    ExplorerStep.WORK,
                    ExplorerStep.STUDY,
                }
            ),
        ),
        StepSpec(
            state=ExplorerStep.BLIND_CHECK,
            purpose=(
                "Unique settlement/exit gate: independent blind Checker verifies firsthand code "
                "and artifacts and decides next step (STUDY, REFLECT, or WORK)."
            ),
            template=None,
            exit_tools=frozenset(),
            allowed_next=frozenset(
                {
                    ExplorerStep.STUDY,
                    ExplorerStep.REFLECT,
                    ExplorerStep.WORK,
                    ExplorerStep.AWAIT_EXPERIMENT,
                }
            ),
        ),
    ),
    reset_origins=frozenset({ExplorerStep.STUDY}),
)


EXPERIMENTER_STATE_GRAPH: StateGraph[ExperimenterStep] = StateGraph(
    "task-default/experimenter",
    (
        StepSpec(
            state=ExperimenterStep.STUDY_ENVIRONMENT,
            purpose=(
                "Prepare runtime/eval/workers/<seat>/, check machines and dependencies, "
                "and optionally run and submit baseline #0 in the same turn once ready."
            ),
            template="experimenter/study_framework.j2",
            exit_tools=frozenset(
                {"complete_environment_study", "submit_result", "schedule_checkin"}
            ),
            allowed_next=frozenset({ExperimenterStep.AWAIT_QUEUE}),
            allow_multiple=True,
        ),
        StepSpec(
            state=ExperimenterStep.AWAIT_QUEUE,
            purpose="Zero-token sleep until queued experiments, peer messages, or a self-scheduled check-in timer arrives.",
            template=None,
            exit_tools=frozenset(),
            allowed_next=frozenset(
                {
                    ExperimenterStep.STUDY_ENVIRONMENT,
                    ExperimenterStep.RUN_EXPERIMENT,
                }
            ),
        ),
        StepSpec(
            state=ExperimenterStep.RUN_EXPERIMENT,
            purpose="Run single, batched, tiered, or ad-hoc evaluations, check background jobs, and submit objective results.",
            template="experimenter/run_experiment.j2",
            exit_tools=frozenset(
                {
                    "submit_result",
                    "schedule_checkin",
                    "return_experiment",
                }
            ),
            allowed_next=frozenset(
                {
                    ExperimenterStep.AWAIT_QUEUE,
                    ExperimenterStep.RUN_EXPERIMENT,
                }
            ),
            allow_multiple=True,
        ),
    ),
    reset_origins=frozenset({ExperimenterStep.AWAIT_QUEUE, ExperimenterStep.STUDY_ENVIRONMENT}),
)


@dataclass(frozen=True, slots=True)
class PendingCheckSubmission:
    """In-memory submission payload passed from `WORK` into `BLIND_CHECK`."""

    exploration_id: str
    summary: str = ""
    reusable_contributions: tuple[str, ...] | None = None
    submission_token: str = ""


@dataclass(slots=True)
class ExplorerSlot:
    """Single natural in-memory state owner for one concurrent `Explorer` worker slot."""

    slot_index: int
    saved_agent_name: str | None = None
    agent: ExplorerAgent | None = None
    state: ExplorerStep = ExplorerStep.STUDY
    active_item_id: str | None = None
    experiment_return_step: ExplorerStep | None = None
    suggested_direction: str | None = None
    feedback: str | None = None
    preferred_settings: Any = None
    preferred_profile: tuple[str, tuple[str, ...], tuple[str, ...]] | None = None
    pending_check: PendingCheckSubmission | None = None
    consecutive_local_isolations: int = 0
    turn_saw_baseline: bool = True

    def is_waiting_externally_at(self, step: ExplorerStep | None = None) -> bool:
        """Return `True` when bound to an in-flight candidate at an external wait `step`."""
        active_step = self.state if step is None else step
        return self.active_item_id is not None and active_step.is_external_wait

    @property
    def is_waiting_externally(self) -> bool:
        """Return `True` when bound to an in-flight candidate in `AWAIT_EXPERIMENT` or `BLIND_CHECK`."""
        return self.is_waiting_externally_at()


def compute_desired_active_explorers(
    *,
    authorized_max_slots: int,
    baseline_ready: bool,
    requested_directions_count: int,
    in_flight_bound_slots: int,
    base_role_quota: int | None = None,
    passive_waiting_slots: int = 0,
    elastic_slots: bool = False,
    baseline_runnable: bool | None = None,
    has_reference: bool = False,
) -> int:
    """Compute the live desired active `Explorer` slot count (`0..authorized_max_slots`).

    2-phase `#0` startup ramp plus steady-state scaling:
      1. Return `0` immediately when `authorized_max_slots <= 0` or `base_role_quota <= 0` so
         dynamically setting `Explorer` quota to `0` pauses exploration cleanly.
      2. Never exceed `authorized_max_slots` (or `base_role_quota` when `elastic_slots=False`).
      3. Phase A (`not baseline_runnable`): admit strictly 1 slot (the `baseline_owner_slot_index`
         seat) so peers stay asleep at `$0` until `#0` has runnable code/measurements/queue.
      4. Phase B (`baseline_runnable and not baseline_ready`): admit
         `max(in_flight_bound_slots, min(base_cap, 3 + (1 if has_reference else 0)))` slots.
      5. Phase C (`baseline_ready`): release full `base_cap` concurrency, expanding onto passive
         waiting headroom strictly when `elastic_slots=True`.
    """
    _ = requested_directions_count
    raw_cap = int(authorized_max_slots)
    if raw_cap <= 0:
        return 0
    if base_role_quota is not None and int(base_role_quota) <= 0:
        return 0
    cap = raw_cap
    quota_floor = max(0, int(base_role_quota)) if base_role_quota is not None else 0
    if not elastic_slots and base_role_quota is not None:
        cap = min(cap, max(1, quota_floor))
    if cap == 1:
        return 1
    base_cap = min(cap, max(1, quota_floor)) if quota_floor > 0 else cap
    bound = max(0, int(in_flight_bound_slots))
    runnable = (
        bool(baseline_ready)
        if baseline_runnable is None
        else bool(baseline_runnable or baseline_ready)
    )
    if not runnable:
        return min(cap, max(1, bound))
    if not baseline_ready:
        phase_b_target = min(base_cap, 3 + (1 if has_reference else 0))
        return min(cap, max(bound, phase_b_target))
    passive_waiting = max(0, min(bound, int(passive_waiting_slots))) if elastic_slots else 0
    return min(
        cap,
        max(
            1,
            base_cap + passive_waiting,
            bound,
        ),
    )


def _format_peer_item_activity(
    label: str,
    item: ExplorationItem,
    *,
    step_label: str,
    root_id: str | None = None,
    focus_snippet: str = "",
) -> str:
    """Format one active peer node with untruncated description, workspace path, parents, and focus."""
    parents = ", ".join(f"#{pid}" for pid in dict.fromkeys(item.parent_exploration_ids)) or "root"
    root_part = f", root `#{root_id}`" if root_id else ""
    workspace_part = (
        f", workspace `{item.code_workspace_path}`"
        if item.code_workspace_path and item.code_workspace_path.strip()
        else ""
    )
    hypothesis = " ".join((item.description or "").split())
    hypothesis_part = f", hypothesis: {hypothesis}" if hypothesis else ""
    focus_part = f", focus: {focus_snippet}" if focus_snippet else ""
    return (
        f"`explorers/{label}` on `#{item.exploration_id}` ({item.name}, "
        f"parents: {parents}{root_part}, step `{step_label}`{workspace_part}"
        f"{hypothesis_part}{focus_part})"
    )


def collect_peer_slot_activities(
    slots: Sequence[ExplorerSlot],
    items: Sequence[ExplorationItem],
    *,
    viewer_slot_index: int,
) -> list[str]:
    """List sibling Explorer seats and their current SQLite directions for direct coordination."""
    by_id = {it.exploration_id: it for it in items if it.exploration_id}
    root_map = resolve_top_level_root_map(items)
    viewer_item_id = next(
        (s.active_item_id for s in slots if s.slot_index == viewer_slot_index),
        None,
    )
    seen_item_ids: set[str] = set()
    if viewer_item_id:
        seen_item_ids.add(viewer_item_id)
    activities: list[str] = []
    for peer in slots:
        if peer.slot_index == viewer_slot_index:
            continue
        label = (
            peer.agent.agent_name
            if peer.agent is not None
            else (peer.saved_agent_name or f"explorer-{peer.slot_index + 1}")
        )
        focus_snippet = (
            " ".join(peer.feedback.split())
            if (peer.feedback and peer.state in (ExplorerStep.STUDY, ExplorerStep.REFLECT))
            else ""
        )
        if (active_it := by_id.get(peer.active_item_id or "")) is not None:
            if active_it.status not in ACTIVE_EXPLORATION_STATUSES:
                continue
            if peer.active_item_id:
                seen_item_ids.add(peer.active_item_id)
            activities.append(
                _format_peer_item_activity(
                    label,
                    active_it,
                    step_label=str(peer.state),
                    root_id=root_map.get(active_it.exploration_id or ""),
                    focus_snippet=focus_snippet,
                )
            )
        elif peer.state == ExplorerStep.STUDY and (
            (
                peer.agent is not None
                and not peer.agent.state.is_terminal
                and str(peer.agent.state) != "sleeping"
            )
            or (peer.agent is None and bool(peer.suggested_direction or focus_snippet))
        ):
            hint_text = focus_snippet or (
                " ".join(peer.suggested_direction.split()) if peer.suggested_direction else ""
            )
            hint = f": {hint_text}" if hint_text else ""
            activities.append(f"`explorers/{label}` in `study`{hint}")
        elif peer.state == ExplorerStep.REFLECT and (
            peer.agent is not None
            and not peer.agent.state.is_terminal
            and str(peer.agent.state) != "sleeping"
        ):
            hint = f": {focus_snippet}" if focus_snippet else ""
            activities.append(f"`explorers/{label}` in `reflect`{hint}")
    for it in items:
        if (
            not it.exploration_id
            or it.exploration_id in seen_item_ids
            or it.status not in ACTIVE_EXPLORATION_STATUSES
        ):
            continue
        seen_item_ids.add(it.exploration_id)
        label = it.explorer_name or "peer"
        activities.append(
            _format_peer_item_activity(
                label,
                it,
                step_label=it.status,
                root_id=root_map.get(it.exploration_id),
            )
        )
    return activities
