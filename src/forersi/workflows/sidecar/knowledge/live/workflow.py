# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Built-in `sidecar-knowledge-live` workflow for pure event-driven live wiki curation."""

from __future__ import annotations

import asyncio
import os
import re
from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar

from pydantic import Field

from forersi.agent_runtimes import canonical_harness_name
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
from forersi.workflow_runtimes.exploration_pool.task_state import (
    DEFAULT_KNOWLEDGE_CURATION_INTERVAL,
)
from forersi.workflow_runtimes.knowledge.research_corpus import (
    NATIVE_SEARCH_HARNESSES,
    NETWORK_REACHABILITY_ENV_VAR,
    probe_network_reachability,
)
from forersi.workflow_runtimes.knowledge.session_briefs import (
    TARGET_PROFILE_FILENAME,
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
    "DEFAULT_KNOWLEDGE_CURATION_INTERVAL",
    "LiveWakeEvaluation",
    "SidecarKnowledgeLiveCheckpoint",
    "SidecarKnowledgeLiveWorkflow",
    "count_positive_settled_nodes",
    "count_settled_nodes",
    "evaluate_live_wake",
    "has_settled_baseline",
    "is_pure_acknowledgement_message",
    "normalize_focus_note",
    "resolve_last_positive_settled_count",
    "resolve_live_wake_reason",
]

_POSITIVE_SETTLED_STATUSES = ("mature", "reference")
_ALL_SETTLED_STATUSES = ("mature", "reference", "retired")
_PURE_ACK_MAX_CHARS = 80
_PURE_ACK_PHRASE_RE = re.compile(
    r"^(?:"
    r"thanks(?:\s+(?:a\s+lot|so\s+much|very\s+much|again|for\s+(?:the\s+)?(?:tip|heads[\s-]up|note|update|info)))?"
    r"|thank\s+you(?:\s+(?:so\s+much|very\s+much|again|for\s+(?:the\s+)?(?:tip|heads[\s-]up|note|update|info)))?"
    r"|many\s+thanks|thx|ty|tysm"
    r"|got\s+it|noted|ack|acknowledged|understood|roger|copy(?:\s+that)?"
    r"|sounds\s+good|will\s+do|appreciate\s+it|much\s+appreciated|cheers|ok|okay|k"
    r"|收到|好的|好哒|谢谢|多谢|感谢|明白|了解|知道了|收到谢谢|好的谢谢|感谢提醒|谢谢提醒"
    r")$",
    re.IGNORECASE,
)
_SUBSTANTIVE_TOKEN_RE = re.compile(r"(?:/|#\d+|`|\.py\b|\.md\b|\.sh\b|http://|https://)")


def is_pure_acknowledgement_message(text: str | None) -> bool:
    """Return `True` for short pure-courtesy replies (`Thanks`, `Got it`, `收到`) with zero technical content."""
    cleaned = " ".join((text or "").strip().split())
    if not cleaned or len(cleaned) > _PURE_ACK_MAX_CHARS:
        return False
    if _SUBSTANTIVE_TOKEN_RE.search(cleaned):
        return False
    stripped = cleaned.strip(" .!?,;~—-()[]\"'。！？，、～")
    if not stripped:
        return True
    if _PURE_ACK_PHRASE_RE.match(stripped):
        return True
    parts = [p.strip() for p in re.split(r"[,;!！。，、]+", stripped) if p.strip()]
    return bool(parts) and all(_PURE_ACK_PHRASE_RE.match(p) for p in parts)


class SidecarKnowledgeLiveCheckpoint(KnowledgeCheckpointBase):
    """Durable checkpoint persisted at `<sidecar>/runtime/workflow/checkpoint.json`."""

    opening_pioneer_done: bool = False
    last_seen_settled_count: int = 0
    last_positive_settled_count: int | None = None
    pending_focuses: list[str] = Field(default_factory=list)


@dataclass(frozen=True, slots=True)
class LiveWakeEvaluation:
    """Pure event-driven settlement counters for `sidecar-knowledge-live` (zero wall-clock timers)."""

    settled_count: int
    positive_settled_count: int
    settled_delta: int
    positive_delta: int
    milestone_due: bool
    stall_due: bool = False
    first_positive_due: bool = False


def normalize_focus_note(raw_focus: str | None) -> str:
    """Collapse whitespace on an explicit colleague or Watchdog focus note."""
    if not raw_focus:
        return ""
    return " ".join(str(raw_focus).strip().split())


def has_settled_baseline(items: Sequence[ExplorationItem]) -> bool:
    """Return `True` once `#0` baseline (fresh or reused via `--reference`) has settled or recorded real results."""
    for item in items:
        if (item.exploration_id or "").strip() == BASELINE_ID and (
            item.status in SETTLED_EXPLORATION_STATUSES
            or item.has_clean_experiment_result()
            or any(
                m.status in ("valid", "reference") and m.value is not None
                for m in item.measurements
            )
        ):
            return True
    return False


def _active_session_settled_items(items: Sequence[ExplorationItem]) -> list[ExplorationItem]:
    """Return non-baseline settled items produced in the active session (excluding `--reference` imports)."""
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
    """Order settled items chronologically by `completed_at_seconds`, preserving list order on ties."""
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
    opening_pioneer_done: bool,
    kb_interval: int | None = None,
) -> LiveWakeEvaluation:
    """Evaluate pure event-driven wake readiness (zero wall-clock timers).

    Wakes strictly on semantic triggers:
      1. Direct message / focus notice (handled by caller), or
      2. Empirical milestone: `#0` first real measurement (opening turn once, including reused
         `--reference` baselines), then every `kb_interval` (default `5`; `0` disables count-based
         wakes) new positive (`mature`/`reference`) settlements OR `kb_interval` new non-positive
         (`retired`) settlements during a losing/stall streak.
    """
    settled_items = _active_session_settled_items(items)
    settled_count = len(settled_items)
    positive_settled_count = sum(
        1 for item in settled_items if item.status in _POSITIVE_SETTLED_STATUSES
    )
    settled_delta = max(0, settled_count - max(0, last_seen_settled_count))
    positive_delta = max(0, positive_settled_count - max(0, last_positive_settled_count))
    retired_delta = max(0, settled_delta - positive_delta)

    effective_interval = (
        DEFAULT_KNOWLEDGE_CURATION_INTERVAL if kb_interval is None else max(0, int(kb_interval))
    )
    first_positive_due = (
        effective_interval > 0
        and opening_pioneer_done
        and max(0, last_positive_settled_count) == 0
        and positive_settled_count >= 1
    )
    positive_due = (
        effective_interval > 0 and opening_pioneer_done and positive_delta >= effective_interval
    )
    stall_due = (
        effective_interval > 0
        and opening_pioneer_done
        and not first_positive_due
        and not positive_due
        and retired_delta >= effective_interval
    )
    milestone_due = first_positive_due or positive_due or stall_due
    return LiveWakeEvaluation(
        settled_count=settled_count,
        positive_settled_count=positive_settled_count,
        settled_delta=settled_delta,
        positive_delta=positive_delta,
        milestone_due=milestone_due,
        stall_due=stall_due,
        first_positive_due=first_positive_due,
    )


def resolve_live_wake_reason(
    *,
    has_message: bool,
    opening_due: bool,
    closeout_due: bool = False,
    explicit_flush: bool = False,
    stall_due: bool = False,
    first_positive_due: bool = False,
) -> str:
    """Resolve the canonical wake reason label shared by attached and standalone live loops."""
    if has_message:
        return "teammate_or_watchdog_message"
    if opening_due:
        return "opening_pioneer_after_baseline"
    if closeout_due:
        return "closeout_flush"
    if explicit_flush:
        return "explicit_flush"
    if first_positive_due:
        return "first_positive_gain_after_baseline"
    if stall_due:
        return "stall_streak_after_retirements"
    return "settled_milestone"


class SidecarKnowledgeLiveWorkflow(
    KnowledgeWorkflowBase[SidecarKnowledgeLiveCheckpoint, KnowledgeAgent]
):
    """Curate `<session>/knowledge/` asynchronously on pure events (message or `#0` / `N`-settlement milestone).

    Non-blocking lifecycle:
        sleep at 0 tokens until:
          (1) direct message from teammate / `Watchdog` / `Coordinator` / operator, OR
          (2) `#0` first real measurement (opening turn once) or every `N` (default 5) new `mature`/`reference` settlements
        --> inspect primary workspaces / `artifacts/` / transcripts / `runtime/research/manifest.jsonl`
        --> edit target `knowledge/` directly (merge/rewrite/retire first), rebuild indexes & sync FTS5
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

    async def enqueue_focus(self, focus: str) -> bool:
        """Persist an explicit colleague or Watchdog focus note atomically under `_steering_lock`."""
        cleaned = normalize_focus_note(focus)
        if not cleaned:
            return False
        async with self._steering_lock:
            if cleaned not in self.checkpoint.pending_focuses:
                self.checkpoint.pending_focuses.append(cleaned)
                self.save_checkpoint()
        return True

    def has_pending_live_message(self) -> bool:
        """Return `True` whenever a substantive teammate, Watchdog, Coordinator, or operator message awaits."""
        if (
            self.checkpoint.pending_feedback
            or self.checkpoint.pending_focuses
            or self.checkpoint.pending_wake_reasons
            or self.has_pending_lead_wakeup()
        ):
            return True
        seat_key = f"{self.lead_workgroup_name}/knowledge-1"
        pending = self.mailbox.peek_pending(seat_key)
        if not pending:
            return False
        has_substantive = any(
            msg.sender.startswith(("watchdogs/", "global/", "operator"))
            or not is_pure_acknowledgement_message(msg.body)
            for msg in pending
        )
        if has_substantive:
            return True
        if not self.mailbox.read_only:
            with suppress(OSError, RuntimeError, ValueError):
                token, claimed = self.mailbox.claim_pending(seat_key, max_messages=len(pending))
                if claimed:
                    claimed_substantive = any(
                        msg.sender.startswith(("watchdogs/", "global/", "operator"))
                        or not is_pure_acknowledgement_message(msg.body)
                        for msg in claimed
                    )
                    if claimed_substantive:
                        self.mailbox.nack_messages(claim_token=token, notify=False)
                        return True
                    self.mailbox.ack_messages(claim_token=token)
        return False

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
            async with self._steering_lock:
                baseline_positive, migrated = resolve_last_positive_settled_count(
                    self.checkpoint,
                    items,
                )
                if migrated:
                    self.save_checkpoint()
            rev = self.task.current_task
            raw_kb_interval = (
                rev.task_submission.constraints.knowledge_curation_interval
                if rev is not None
                else None
            )
            kb_interval = (
                DEFAULT_KNOWLEDGE_CURATION_INTERVAL
                if raw_kb_interval is None
                else max(0, int(raw_kb_interval))
            )
            wake_eval = evaluate_live_wake(
                items,
                last_seen_settled_count=self.checkpoint.last_seen_settled_count,
                last_positive_settled_count=baseline_positive,
                opening_pioneer_done=self.checkpoint.opening_pioneer_done,
                kb_interval=kb_interval,
            )
            baseline_settled = has_settled_baseline(items)
            has_message = self.has_pending_live_message()
            opening_due = (
                kb_interval > 0
                and not self.checkpoint.opening_pioneer_done
                and (baseline_settled or not target_live)
            )
            milestone_due = (
                wake_eval.milestone_due
                if target_live
                else (self.checkpoint.opening_pioneer_done and wake_eval.settled_delta > 0)
            )
            if has_message or opening_due or milestone_due:
                wake_reason = resolve_live_wake_reason(
                    has_message=has_message,
                    opening_due=opening_due,
                    closeout_due=not target_live and self.checkpoint.opening_pioneer_done,
                    stall_due=wake_eval.stall_due,
                    first_positive_due=wake_eval.first_positive_due,
                )
                await self.curate_live_turn(
                    workspace_id,
                    wake_reason=wake_reason,
                    focuses=tuple(self.checkpoint.pending_focuses),
                    settled_count=wake_eval.settled_count,
                    positive_settled_count=wake_eval.positive_settled_count,
                    baseline_settled=baseline_settled,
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
                    baseline_settled=baseline_settled,
                )
                return
            with suppress(TimeoutError):
                await asyncio.wait_for(
                    self.wait_for_first_signal(
                        self.operator_interrupt.wait(),
                        self.stop_requested.wait(),
                        self.task.wait_for_stop(),
                    ),
                    timeout=30.0,
                )

    async def curate_live_turn(
        self,
        workspace_id: str,
        *,
        wake_reason: str = "settled_milestone",
        focuses: Sequence[str] = (),
        settled_count: int = 0,
        positive_settled_count: int = 0,
        network_reachability: str | None = None,
        baseline_settled: bool | None = None,
    ) -> KnowledgeTurnOutcome:
        """Execute one live `knowledge-1` turn editing `target_dir` directly with atomic index rebuilds."""
        target_session = self.resolve_target_session_dir()
        baseline_ready = (
            baseline_settled
            if baseline_settled is not None
            else await asyncio.to_thread(
                lambda: has_settled_baseline(read_pool_items_safe(target_session))
            )
        )
        env_net = os.environ.get(NETWORK_REACHABILITY_ENV_VAR, "").strip().lower()
        if env_net in ("open", "search_only", "offline"):
            net_state = env_net
        else:
            clean_net = (network_reachability or "").strip()
            if clean_net == "offline":
                clean_net = ""
            has_native_search = (
                canonical_harness_name(self.default_agent_config.harness) in NATIVE_SEARCH_HARNESSES
            )
            net_state = clean_net or await asyncio.to_thread(
                probe_network_reachability,
                has_native_search=has_native_search,
            )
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
        )

        live_agent = (
            outcome.active_agent if isinstance(outcome.active_agent, KnowledgeAgent) else agent
        )
        async with self._steering_lock:
            self.checkpoint.pending_wake_reasons = [
                r for r in self.checkpoint.pending_wake_reasons if r not in consumed_wake_reasons
            ]
            # Keep wakeup armed if a teammate/Watchdog message arrived in mailbox mid-turn.
            if (
                self.has_pending_lead_wakeup(live_agent)
                and "team_message_received" not in self.checkpoint.pending_wake_reasons
                and live_agent.has_pending_inbox()
            ):
                self.checkpoint.pending_wake_reasons.append("team_message_received")
            if baseline_ready:
                self.checkpoint.opening_pioneer_done = True
            self.checkpoint.last_seen_settled_count = settled_count
            self.checkpoint.last_positive_settled_count = positive_settled_count
            self.checkpoint.last_turn_added = list(outcome.turn_diff.added)
            self.checkpoint.last_turn_modified = list(outcome.turn_diff.modified)
            self.checkpoint.last_turn_removed = list(outcome.turn_diff.removed)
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
