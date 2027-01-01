# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Built-in `sidecar-knowledge-live` workflow for non-blocking live wiki curation and external scouting."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar

from pydantic import Field

from forersi.config import WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.workflow_runtimes.evaluation.metrics import EXPLORATION_MAP_FILENAME
from forersi.workflow_runtimes.exploration_pool import (
    EXPLORATION_DB_FILENAME,
    EXPLORATIONS_DIR_NAME,
    SETTLED_EXPLORATION_STATUSES,
    ExplorationItem,
    ExplorationPool,
    is_unprobed_draft_retirement,
)
from forersi.workflow_runtimes.handoffs.prompt_filters import format_single_wake_reason
from forersi.workflow_runtimes.knowledge.shared_docs import (
    TARGET_PROFILE_FILENAME,
    probe_network_reachability,
    resolve_session_brief_path,
)
from forersi.workflow_runtimes.monitoring.session_snapshot import (
    read_pool_items_safe,
)
from forersi.workflow_runtimes.types import WorkflowState
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

from ..agents import (
    KnowledgeAgent,
    KnowledgeCheckpointBase,
    KnowledgeTurnOutcome,
    KnowledgeWorkflowBase,
    collect_primary_node_coordinates,
)
from . import COMMON_PROMPTS_DIR, PROMPTS_DIR

__all__ = [
    "DEFAULT_LIVE_KNOWLEDGE_INTERVAL_SECONDS",
    "LiveWakeEvaluation",
    "SidecarKnowledgeLiveCheckpoint",
    "SidecarKnowledgeLiveWorkflow",
    "count_positive_settled_nodes",
    "count_settled_nodes",
    "evaluate_live_wake",
    "has_settled_baseline",
    "normalize_focus_note",
    "resolve_last_positive_settled_count",
    "resolve_live_wake_reason",
]

DEFAULT_LIVE_KNOWLEDGE_INTERVAL_SECONDS = 1800.0
_POSITIVE_SETTLED_STATUSES = ("mature", "reference")
_ALL_SETTLED_STATUSES = ("mature", "reference", "retired")


class SidecarKnowledgeLiveCheckpoint(KnowledgeCheckpointBase):
    """Durable checkpoint persisted at `<sidecar>/runtime/workflow/checkpoint.json`."""

    opening_pioneer_done: bool = False
    last_seen_settled_count: int = 0
    last_positive_settled_count: int | None = None
    last_turn_epoch: float = 0.0
    pending_focuses: list[str] = Field(default_factory=list)


@dataclass(frozen=True, slots=True)
class LiveWakeEvaluation:
    """Computed settlement deltas and 3-way semantic wake readiness for `sidecar-knowledge-live`."""

    settled_count: int
    positive_settled_count: int
    settled_delta: int
    positive_delta: int
    baseline_settled: bool
    opening_due: bool
    periodic_due: bool
    wait_interval_seconds: float | None


def normalize_focus_note(raw_focus: str | None) -> str:
    """Collapse whitespace on an explicit colleague or Watchdog focus note."""
    if not raw_focus:
        return ""
    return " ".join(str(raw_focus).strip().split())


def has_settled_baseline(items: Sequence[ExplorationItem]) -> bool:
    """Return `True` once `#0` baseline produced in the active session has settled or recorded valid/reference results."""
    for item in items:
        if (
            (item.exploration_id or "").strip() == BASELINE_ID
            and item.reused_from is None
            and (
                item.status in SETTLED_EXPLORATION_STATUSES
                or item.has_clean_experiment_result()
                or any(
                    m.status in ("valid", "reference") and m.value is not None
                    for m in item.measurements
                )
            )
        ):
            return True
    return False


def _active_session_settled_items(items: Sequence[ExplorationItem]) -> list[ExplorationItem]:
    """Return non-baseline settled items produced in the active session (excluding `--reference` imports and unprobed draft retirements)."""
    return [
        item
        for item in items
        if (eid := (item.exploration_id or "").strip())
        and eid != BASELINE_ID
        and item.reused_from is None
        and item.status in _ALL_SETTLED_STATUSES
        and not is_unprobed_draft_retirement(item)
    ]


def _order_by_settlement_time(items: Sequence[ExplorationItem]) -> list[ExplorationItem]:
    """Order settled items chronologically by `completed_at_seconds`, preserving list order on ties or `None`."""
    return [
        item
        for _, item in sorted(
            enumerate(items),
            key=lambda pair: (
                float(pair[1].completed_at_seconds)
                if pair[1].completed_at_seconds is not None
                else -1.0,
                pair[0],
            ),
        )
    ]


def count_settled_nodes(items: Sequence[ExplorationItem]) -> int:
    """Count non-baseline settled nodes produced in the active session (excluding `--reference` imports)."""
    return len(_active_session_settled_items(items))


def count_positive_settled_nodes(items: Sequence[ExplorationItem]) -> int:
    """Count non-baseline `mature` and `reference` nodes produced in the active session."""
    return sum(
        1
        for item in _active_session_settled_items(items)
        if item.status in _POSITIVE_SETTLED_STATUSES
    )


def resolve_last_positive_settled_count(
    checkpoint: SidecarKnowledgeLiveCheckpoint,
    items: Sequence[ExplorationItem],
) -> tuple[int, bool]:
    """Resolve `last_positive_settled_count`, migrating legacy checkpoints cleanly on first read."""
    if checkpoint.last_positive_settled_count is not None:
        return max(0, checkpoint.last_positive_settled_count), False
    if not checkpoint.opening_pioneer_done and checkpoint.last_seen_settled_count <= 0:
        return 0, False
    ordered = _order_by_settlement_time(_active_session_settled_items(items))
    seen_prefix = ordered[: max(0, checkpoint.last_seen_settled_count)]
    inferred = sum(1 for item in seen_prefix if item.status in _POSITIVE_SETTLED_STATUSES)
    checkpoint.last_positive_settled_count = inferred
    return inferred, True


def evaluate_live_wake(
    items: Sequence[ExplorationItem],
    *,
    last_seen_settled_count: int,
    last_positive_settled_count: int,
    last_turn_epoch: float,
    opening_pioneer_done: bool,
    interval_seconds: float = DEFAULT_LIVE_KNOWLEDGE_INTERVAL_SECONDS,
    periodic_enabled: bool = True,
    now: float | None = None,
) -> LiveWakeEvaluation:
    """Evaluate 3-way semantic wake readiness for `sidecar-knowledge-live`.

    Wakes cleanly on three orthogonal triggers:
      1. `#0` baseline first result (`not opening_pioneer_done` and `has_settled_baseline(items)`).
      2. Explicit signal (direct message/steer from teammate, `Watchdog`, or `Coordinator`, handled by caller).
      3. Calm periodic digest: `>= interval_seconds` (default 1800s) elapsed AND `>= 1` new
         `mature`/`reference` node settled (`positive_delta >= 1`).
    """
    settled_items = _active_session_settled_items(items)
    settled_count = len(settled_items)
    positive_settled_count = sum(
        1 for item in settled_items if item.status in _POSITIVE_SETTLED_STATUSES
    )
    settled_delta = max(0, settled_count - max(0, last_seen_settled_count))
    positive_delta = max(0, positive_settled_count - max(0, last_positive_settled_count))
    baseline_settled = has_settled_baseline(items)
    opening_due = periodic_enabled and (not opening_pioneer_done) and baseline_settled

    eff_interval = max(60.0, float(interval_seconds))
    current_epoch = time.time() if now is None else now
    elapsed = max(0.0, current_epoch - float(last_turn_epoch))
    periodic_due = False
    wait_interval_seconds: float | None = None
    if periodic_enabled and opening_pioneer_done and positive_delta >= 1:
        if last_turn_epoch <= 0.0 or elapsed >= eff_interval:
            periodic_due = True
        else:
            wait_interval_seconds = eff_interval

    return LiveWakeEvaluation(
        settled_count=settled_count,
        positive_settled_count=positive_settled_count,
        settled_delta=settled_delta,
        positive_delta=positive_delta,
        baseline_settled=baseline_settled,
        opening_due=opening_due,
        periodic_due=periodic_due,
        wait_interval_seconds=wait_interval_seconds,
    )


def resolve_live_wake_reason(
    *,
    has_message: bool,
    resumed_draft_due: bool,
    opening_due: bool,
    closeout_due: bool = False,
    explicit_flush: bool = False,
) -> str:
    """Resolve the canonical wake reason label shared by attached and standalone live loops."""
    if has_message:
        return "teammate_or_watchdog_message"
    if resumed_draft_due:
        return "resumed_unfinished_draft"
    if opening_due:
        return "opening_pioneer_after_baseline"
    if closeout_due:
        return "closeout_flush"
    if explicit_flush:
        return "explicit_flush"
    return "periodic_curation"


class SidecarKnowledgeLiveWorkflow(
    KnowledgeWorkflowBase[SidecarKnowledgeLiveCheckpoint, KnowledgeAgent]
):
    """Curate `<session>/knowledge/` asynchronously as the sole writer with private-draft atomic publish.

    Non-blocking lifecycle:
        `#0` baseline produces results --> async opening pioneer turn (1-3 high-leverage cards)
            --> rest at 0 tokens until gentle periodic timer (with new progress) or direct
                teammate/`Watchdog`/`Coordinator` message
            --> inspect primary workspaces/`artifacts/`/transcripts/`cache/` first, scout external
                blind spots, send 1-line tips to relevant explorers when warranted, edit private
                `draft/` workspace (merge/rewrite/retire first), atomically publish & clear shadows
            --> unified 4-compaction 55% (force 5) lossless rotation via `rotate_lead_if_needed`
    """

    workflow_name = "sidecar-knowledge-live"
    prompts_dirs: ClassVar[tuple[Path, ...]] = (PROMPTS_DIR, COMMON_PROMPTS_DIR)
    checkpoint_cls = SidecarKnowledgeLiveCheckpoint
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
        """Wake standalone polling or forward attached messages/steers to `AttachedKnowledgeLiveSidecar`."""
        super().notify_operator_interrupt()
        if self.on_operator_interrupt is not None:
            self.on_operator_interrupt()

    def enqueue_focus(self, focus: str) -> bool:
        """Persist an explicit colleague or Watchdog focus note if not already queued."""
        cleaned = normalize_focus_note(focus)
        if not cleaned:
            return False
        if cleaned not in self.checkpoint.pending_focuses:
            self.checkpoint.pending_focuses.append(cleaned)
            self.save_checkpoint()
        return True

    def has_pending_explicit_signal(self) -> bool:
        """Return `True` when a direct teammate, Watchdog, or Coordinator message/focus awaits curation."""
        return bool(
            self.checkpoint.pending_feedback
            or self.checkpoint.pending_focuses
            or self.has_pending_lead_wakeup()
        )

    async def run_lead_subflow(self, workspace_id: str) -> None:
        """Serve attached parent wakes, or monitor a `--reference` session standalone."""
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
        ran_after_stop = False
        while (
            not self.shutting_down
            and not self.stop_requested.is_set()
            and not self.task.should_stop
        ):
            self.operator_interrupt.clear()
            rec = WorkflowRunner.read_workflow_session(target_dir)
            target_live = isinstance(rec, dict) and rec.get("state") == WorkflowState.RUNNING.value
            items: list[ExplorationItem] = []
            if db_file.is_file():
                items = await asyncio.to_thread(
                    lambda: ExplorationPool(target_dir, read_only=True).list()
                )
            baseline_positive, migrated = resolve_last_positive_settled_count(
                self.checkpoint,
                items,
            )
            if migrated:
                self.save_checkpoint()
            wake_eval = evaluate_live_wake(
                items,
                last_seen_settled_count=self.checkpoint.last_seen_settled_count,
                last_positive_settled_count=baseline_positive,
                last_turn_epoch=self.checkpoint.last_turn_epoch,
                opening_pioneer_done=self.checkpoint.opening_pioneer_done,
                interval_seconds=DEFAULT_LIVE_KNOWLEDGE_INTERVAL_SECONDS,
            )
            has_message = self.has_pending_explicit_signal()
            opening_due = not self.checkpoint.opening_pioneer_done and (
                wake_eval.baseline_settled or not target_live
            )
            periodic_due = (
                wake_eval.periodic_due
                if target_live
                else (self.checkpoint.opening_pioneer_done and wake_eval.settled_delta > 0)
            )
            resumed_draft_due = self.has_unfinished_draft()
            if has_message or resumed_draft_due or opening_due or periodic_due:
                wake_reason = resolve_live_wake_reason(
                    has_message=has_message,
                    resumed_draft_due=resumed_draft_due,
                    opening_due=opening_due,
                )
                await self.curate_live_turn(
                    workspace_id,
                    wake_reason=wake_reason,
                    focuses=tuple(self.checkpoint.pending_focuses),
                    settled_count=wake_eval.settled_count,
                    positive_settled_count=wake_eval.positive_settled_count,
                    baseline_settled=wake_eval.baseline_settled,
                )
                if not target_live:
                    ran_after_stop = True
                    return
                continue
            if not target_live:
                if ran_after_stop or self.checkpoint.curation_turn_number > 0:
                    return
                await self.curate_live_turn(
                    workspace_id,
                    wake_reason="standalone_reference_pass",
                    focuses=tuple(self.checkpoint.pending_focuses),
                    settled_count=wake_eval.settled_count,
                    positive_settled_count=wake_eval.positive_settled_count,
                    baseline_settled=wake_eval.baseline_settled,
                )
                return
            with suppress(TimeoutError):
                await asyncio.wait_for(
                    self.wait_for_first_signal(
                        self.operator_interrupt.wait(),
                        self.stop_requested.wait(),
                        self.task.wait_for_stop(),
                    ),
                    timeout=min(30.0, DEFAULT_LIVE_KNOWLEDGE_INTERVAL_SECONDS),
                )

    async def curate_live_turn(
        self,
        workspace_id: str,
        *,
        wake_reason: str = "periodic_curation",
        focuses: Sequence[str] = (),
        settled_count: int = 0,
        positive_settled_count: int = 0,
        network_reachability: str | None = None,
        baseline_settled: bool | None = None,
    ) -> KnowledgeTurnOutcome:
        """Execute one live `knowledge-1` turn inside the private draft workspace and publish atomically."""
        target_session = self.resolve_target_session_dir()
        baseline_ready = (
            baseline_settled
            if baseline_settled is not None
            else await asyncio.to_thread(
                lambda: has_settled_baseline(read_pool_items_safe(target_session))
            )
        )
        clean_net = (network_reachability or "").strip()
        net_state = clean_net or await asyncio.to_thread(probe_network_reachability)
        primary_lines, record_lines = await asyncio.to_thread(
            collect_primary_node_coordinates,
            target_session,
        )
        exploration_map_path = (
            target_session / EXPLORATIONS_DIR_NAME / EXPLORATION_MAP_FILENAME
        ).resolve()
        reference_landmarks_path = resolve_session_brief_path(
            target_session, "reference_landmarks.json"
        ).resolve()
        teammates = self.active_teammate_names()
        clean_focuses = [foc for raw in focuses if (foc := normalize_focus_note(raw))]

        agent = await self.ensure_lead_member(workspace_id)
        if await self.rotate_lead_if_needed(agent):
            agent = await self.ensure_lead_member(workspace_id)
        consumed_wake_reasons = set(self.checkpoint.pending_wake_reasons)
        prev_positive = self.checkpoint.last_positive_settled_count or 0
        human_wake_reason = format_single_wake_reason(wake_reason) or wake_reason.replace("_", " ")

        register_lines = [
            f"- Wake trigger: {human_wake_reason}",
            (
                f"- Settled empirical nodes seen: {settled_count} "
                f"(previous turn: {self.checkpoint.last_seen_settled_count}; "
                f"positive mature/reference: {positive_settled_count}, previous: {prev_positive})"
            ),
            f"- Raw transcripts directory: `{(target_session / 'runtime' / 'harnesses').resolve()}`",
        ]
        if clean_focuses:
            register_lines.append("- Focus notes: " + " | ".join(clean_focuses))

        outcome = await self.execute_knowledge_turn(
            agent,
            template_name="knowledge/curate_batch.j2",
            prompt_context={
                "wake_reason": wake_reason,
                "focus_notes": clean_focuses,
                "network_reachability": net_state,
                "transcripts_dir": (target_session / "runtime" / "harnesses").resolve(),
                "exploration_map_path": exploration_map_path,
                "reference_landmarks_path": (
                    reference_landmarks_path if reference_landmarks_path.is_file() else None
                ),
                "primary_node_lines": primary_lines,
                "record_claim_lines": record_lines,
                "active_teammates": teammates,
                "target_profile_exists": resolve_session_brief_path(
                    target_session, TARGET_PROFILE_FILENAME
                ).is_file(),
            },
            register_lines=tuple(register_lines),
        )

        live_agent = (
            outcome.active_agent if isinstance(outcome.active_agent, KnowledgeAgent) else agent
        )
        async with self._steering_lock:
            self.checkpoint.pending_wake_reasons = [
                r for r in self.checkpoint.pending_wake_reasons if r not in consumed_wake_reasons
            ]
            # Keep wakeup armed if a teammate/Watchdog message arrived in inbox mid-turn.
            if (
                self.has_pending_lead_wakeup(live_agent)
                and "team_message_received" not in self.checkpoint.pending_wake_reasons
            ):
                lead_group = self.workgroups.workgroups_by_name.get(self.lead_workgroup_name)
                if live_agent.inbox or (lead_group is not None and lead_group.saved_inboxes):
                    self.checkpoint.pending_wake_reasons.append("team_message_received")
            if baseline_ready:
                self.checkpoint.opening_pioneer_done = True
            self.checkpoint.last_seen_settled_count = max(
                self.checkpoint.last_seen_settled_count,
                settled_count,
            )
            self.checkpoint.last_positive_settled_count = max(
                self.checkpoint.last_positive_settled_count or 0,
                positive_settled_count,
            )
            self.checkpoint.last_turn_epoch = time.time()
            if clean_focuses:
                consumed = set(clean_focuses)
                self.checkpoint.pending_focuses = [
                    foc
                    for foc in self.checkpoint.pending_focuses
                    if normalize_focus_note(foc) not in consumed
                ]
            self.save_checkpoint()

        await self.rotate_lead_if_needed(live_agent)
        return outcome
