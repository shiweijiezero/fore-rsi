# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Declarative 3-step `Explorer` and single-step `ResourceManager` state graphs for `TaskDefaultWorkflow`.

All legal cognitive steps, Jinja2 templates, mandatory MCP exit tools, and outgoing transitions
for `Explorer` and `ResourceManager` live in `EXPLORER_STATE_GRAPH` and
`RESOURCE_MANAGER_STATE_GRAPH`.

Explorer 3-step graph:
    EXPLORE <--> REFLECT
       |            |
       +---> BLIND_CHECK ---> EXPLORE | REFLECT

ResourceManager single-step graph:
    MANAGE_RESOURCES <--> AWAIT_EVENT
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
    "EXPLORER_STATE_GRAPH",
    "RESOURCE_MANAGER_STATE_GRAPH",
    "ExplorerSlot",
    "ExplorerStep",
    "PendingCheckSubmission",
    "ResourceManagerStep",
    "collect_peer_slot_activities",
    "compute_desired_active_explorers",
]


class ExplorerStep(StrEnum):
    """Explicit 3-step cognitive states for each autonomous `ExplorerSlot`."""

    EXPLORE = "explore"
    REFLECT = "reflect"
    BLIND_CHECK = "blind_check"

    @property
    def is_external_wait(self) -> bool:
        """Return `True` for zero-token passive wait on blind `Checker`."""
        return self == ExplorerStep.BLIND_CHECK


class ResourceManagerStep(StrEnum):
    """Single-step event-driven states for each `ResourceManager` worker."""

    MANAGE_RESOURCES = "manage_resources"
    AWAIT_EVENT = "await_event"


EXPLORER_STATE_GRAPH: StateGraph[ExplorerStep] = StateGraph(
    "task-default/explorer",
    (
        StepSpec(
            state=ExplorerStep.EXPLORE,
            purpose=(
                "Unified end-to-end exploration turn: research primary sources and bottlenecks, "
                "open a node in-turn via `open_node`, implement cleanly, acquire shared hardware "
                "when needed (`request_resource`/`release_resource`), run diagnostics and canonical "
                "evaluations, record objective measurements via `submit_result`, and exit via "
                "`enter_reflect` or `submit_for_check`."
            ),
            template="explorer/explore.j2",
            exit_tools=frozenset(
                {
                    "enter_reflect",
                    "submit_for_check",
                }
            ),
            allowed_next=frozenset(
                {
                    ExplorerStep.EXPLORE,
                    ExplorerStep.REFLECT,
                    ExplorerStep.BLIND_CHECK,
                }
            ),
        ),
        StepSpec(
            state=ExplorerStep.REFLECT,
            purpose=(
                "Read-only focused reflection (on-demand via Explorer or routed by Checker): "
                "reconcile expectation vs reality, diagnose true dominant bottleneck gaps, update "
                "assumptions, then route via `complete_reflection` back to `EXPLORE` or settle via "
                "`submit_for_check`."
            ),
            template="explorer/reflect.j2",
            exit_tools=frozenset(
                {
                    "complete_reflection",
                    "submit_for_check",
                }
            ),
            allowed_next=frozenset(
                {
                    ExplorerStep.EXPLORE,
                    ExplorerStep.BLIND_CHECK,
                }
            ),
        ),
        StepSpec(
            state=ExplorerStep.BLIND_CHECK,
            purpose=(
                "Unique settlement/exit gate: independent blind Checker verifies firsthand code "
                "and raw artifacts and routes next step (`EXPLORE` or `REFLECT`)."
            ),
            template=None,
            exit_tools=frozenset(),
            allowed_next=frozenset(
                {
                    ExplorerStep.EXPLORE,
                    ExplorerStep.REFLECT,
                }
            ),
        ),
    ),
    reset_origins=frozenset({ExplorerStep.EXPLORE}),
)


RESOURCE_MANAGER_STATE_GRAPH: StateGraph[ResourceManagerStep] = StateGraph(
    "task-default/resource_manager",
    (
        StepSpec(
            state=ResourceManagerStep.MANAGE_RESOURCES,
            purpose=(
                "Probe hardware, publish `<1s` probe script and resource catalog, maintain shared "
                "infra & `.private_eval/` aggregate wrapper, resolve contended resource requests, "
                "reclaim leaked leases, and arm fallback periodic check-ins."
            ),
            template="resource_manager/manage_resources.j2",
            exit_tools=frozenset(
                {
                    "publish_resource_catalog",
                    "manage_resource_lease",
                    "schedule_checkin",
                }
            ),
            allowed_next=frozenset(
                {
                    ResourceManagerStep.AWAIT_EVENT,
                    ResourceManagerStep.MANAGE_RESOURCES,
                }
            ),
            allow_multiple=True,
        ),
        StepSpec(
            state=ResourceManagerStep.AWAIT_EVENT,
            purpose=(
                "Zero-token sleep until a contended resource request, lease anomaly, teammate "
                "message, resource revision, or fallback check-in timer arrives."
            ),
            template=None,
            exit_tools=frozenset(),
            allowed_next=frozenset(
                {
                    ResourceManagerStep.MANAGE_RESOURCES,
                }
            ),
        ),
    ),
    reset_origins=frozenset(
        {ResourceManagerStep.AWAIT_EVENT, ResourceManagerStep.MANAGE_RESOURCES}
    ),
)


@dataclass(frozen=True, slots=True)
class PendingCheckSubmission:
    """In-memory submission payload passed from `EXPLORE`/`REFLECT` into `BLIND_CHECK`."""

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
    state: ExplorerStep = ExplorerStep.EXPLORE
    active_item_id: str | None = None
    suggested_direction: str | None = None
    feedback: str | None = None
    preferred_settings: Any = None
    preferred_profile: tuple[str, tuple[str, ...], tuple[str, ...]] | None = None
    pending_check: PendingCheckSubmission | None = None
    consecutive_local_isolations: int = 0
    turn_saw_baseline: bool = True

    def is_waiting_externally_at(self, step: ExplorerStep | None = None) -> bool:
        """Return `True` when bound to an in-flight candidate in `BLIND_CHECK`."""
        active_step = self.state if step is None else step
        return self.active_item_id is not None and active_step.is_external_wait

    @property
    def is_waiting_externally(self) -> bool:
        """Return `True` when bound to an in-flight candidate in `BLIND_CHECK`."""
        return self.is_waiting_externally_at()


def compute_desired_active_explorers(
    *,
    authorized_max_slots: int,
    in_flight_bound_slots: int,
    base_role_quota: int | None = None,
    passive_waiting_slots: int = 0,
    elastic_slots: bool = False,
) -> int:
    """Compute desired active `Explorer` slots (`0..authorized_max_slots`) with immediate `t = 0` concurrency.

    Zero startup-phase throttling: at `t = 0`, all authorized Explorer slots launch in parallel
    (Slot 0 establishing `#0` while Slots `1..N` launch independent roots off virtual `start`).
    """
    raw_cap = int(authorized_max_slots)
    if raw_cap <= 0:
        return 0
    if base_role_quota is not None and int(base_role_quota) <= 0:
        return 0
    cap = raw_cap
    quota_floor = max(0, int(base_role_quota)) if base_role_quota is not None else 0
    if not elastic_slots and base_role_quota is not None:
        cap = min(cap, max(1, quota_floor))
    base_cap = min(cap, max(1, quota_floor)) if quota_floor > 0 else cap
    bound = max(0, int(in_flight_bound_slots))
    passive_waiting = max(0, min(bound, int(passive_waiting_slots))) if elastic_slots else 0
    return min(cap, max(1, base_cap + passive_waiting, bound))


def _format_peer_item_activity(
    label: str,
    item: ExplorationItem,
    *,
    step_label: str,
    root_id: str | None = None,
    focus_snippet: str = "",
) -> str:
    """Format one active peer node with untruncated description, workspace path, parents, and focus."""
    parents = ", ".join(f"#{pid}" for pid in dict.fromkeys(item.parent_exploration_ids)) or "start"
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
            if (peer.feedback and peer.state in (ExplorerStep.EXPLORE, ExplorerStep.REFLECT))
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
        elif peer.state == ExplorerStep.EXPLORE and (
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
            activities.append(f"`explorers/{label}` in `explore`{hint}")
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
