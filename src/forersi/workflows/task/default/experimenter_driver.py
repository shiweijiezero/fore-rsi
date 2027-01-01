# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Minimal `ExperimenterDriver` backed by SQLite `ExplorationPool` and stateless check-in sleep.

SQLite `ExplorationPool` is the sole atomic source of truth for the experiment queue, claim
ownership (`experiment_claimed_by`), requested label (`experiment_requested_label`), run
sequence (`experiment_run_seq`), and start clock (`experiment_started_at_elapsed`).

Physical boundaries owned here:
  - Per-seat dirs `<session>/runtime/eval/workers/<logical_seat>/` (stable across rotations;
    optional `cleanup.sh` runs ONLY on explicit stop/delete with host trust grant, never pause).
  - Isolated holdout dir `<output_dir>/.private_eval/<session>/` (outside `<session>`, hidden
    from `Explorer`).
  - Objective `submit_result` writes into SQLite with explicit `kind` and per-metric `direction`.
  - Thin stateless `$0` `schedule_checkin` waking on enqueue, PID exit, done-path, inbox, or timer.

Worker lifecycle:
    STUDY_ENVIRONMENT (worker 0 prepares runtime/eval/workers/<seat>/ and unblocks #0)
        --> AWAIT_QUEUE ($0 sleep until SQLite queue item, inbox, watch event, or timer fires)
            --> RUN_EXPERIMENT (SQLite queue -> claim / submit_result / schedule_checkin / return)
                --> idle batch boundary rotation check --> AWAIT_QUEUE
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import posixpath
import re
import shutil
import signal
import sys
import threading
import time
from collections.abc import Callable, Coroutine, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import psutil
from loguru import logger

from forersi.agent_runtimes import canonical_harness_name
from forersi.agent_runtimes.usage.store import parse_member_seat_and_generation
from forersi.config import WorkflowConfig, user_state_dir
from forersi.reporting import BASELINE_ID
from forersi.utils.paths import exclusive_file_lock, write_private_text
from forersi.utils.process import (
    BACKGROUND_PROCESS_FLAGS,
    process_create_time,
    terminate_process_tree,
)
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes.agent_scheduler import AllocationProfileTuple, ModelSettings
from forersi.workflow_runtimes.base_agent import AgentState
from forersi.workflow_runtimes.evaluation.report import (
    ExperimentMetricResult,
    ExperimentResultRecord,
    _is_private_eval_path,
    format_explorer_result_block,
)
from forersi.workflow_runtimes.exploration_pool.task_state import read_reference_landmarks
from forersi.workflow_runtimes.handoffs.briefing import (
    Turn1Briefing,
    VerifiedFact,
    archive_unspawned_member_retirement,
    build_default_boundary_briefing,
    check_boundary_rotation_due,
    finalize_quota_failover_handoff,
    has_pending_turn1_briefing,
    prepare_quota_failover_successor,
    retire_agent_onto_successor_seat,
)
from forersi.workflow_runtimes.handoffs.register import append_working_register_reminder
from forersi.workflow_runtimes.handoffs.turn_errors import (
    AgentQuotaExhaustedError,
    AgentStepSubmissionError,
    AgentTurnError,
    MemberTurnFaultGuard,
    is_closed_runtime_turn_race,
    is_conversation_local_turn_fault,
    isolate_local_worker_fault,
)
from forersi.workflow_runtimes.standards import resolve_principle_paths
from forersi.workflow_runtimes.workspaces.provisioning import compute_workspace_fingerprint

from .checkpoint import EXPERIMENTERS_WORKGROUP_NAME, EvaluationMode
from .state_machine import EXPERIMENTER_STATE_GRAPH, ExperimenterStep
from .tools import ExperimenterAgent

if TYPE_CHECKING:
    from forersi.workflow_runtimes.exploration_pool import ExplorationItem

    from .workflow import TaskDefaultWorkflow

__all__ = [
    "CLEANUP_SCRIPT_NAME",
    "EVAL_DIR_NAME",
    "EVAL_WORKERS_DIR_NAME",
    "PRIVATE_EVAL_DIR_NAME",
    "ExperimentResultRecord",
    "ExperimenterDriver",
    "ExperimenterSlot",
    "cleanup_eval_workers_on_stop",
    "clear_eval_cleanup_marker",
    "grant_eval_cleanup_trust",
    "has_eval_cleanup_trust",
    "revoke_eval_cleanup_trust",
]

EVAL_DIR_NAME = "eval"
EVAL_WORKERS_DIR_NAME = "workers"
PRIVATE_EVAL_DIR_NAME = "private_eval"
CLEANUP_SCRIPT_NAME = "cleanup.sh"
_CLEANUP_DONE_MARKER_NAME = ".cleanup_done"
_EVAL_CLEANUP_GRANTS_DIR_NAME = "eval-cleanup-grants"
_WATCHED_PIDS_FILENAME = ".watched_pids.json"
_CLEANUP_TIMEOUT_SECONDS = 30.0
_ACTIVE_EVAL_STATUSES = ("queued_for_experiment", "experimenting")
_RUN_DIR_NAME_RE = re.compile(r"^run-(\d+)$")


@dataclass(slots=True)
class ExperimenterSlot:
    """Single-owner in-memory handle for one `Experimenter` worker seat."""

    worker_index: int
    saved_agent_name: str = ""
    agent: ExperimenterAgent | None = None
    task: asyncio.Task[None] | None = None
    wake_event: asyncio.Event = field(default_factory=asyncio.Event)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    running: bool = False
    turn_active: bool = False
    probing_unclaimed: bool = False
    preferred_settings: tuple[ModelSettings, AllocationProfileTuple] | None = None

    @property
    def seat_name(self) -> str:
        """Return the live or saved seat name for this worker slot."""
        if self.agent is not None:
            return self.agent.agent_name
        return self.saved_agent_name or f"experimenter-{self.worker_index + 1}"


@dataclass(frozen=True, slots=True)
class _CheckinTimer:
    """Stateless `$0` sleep target for one `schedule_checkin` call."""

    wake_at_monotonic: float | None
    note: str
    known_unclaimed_ids: frozenset[str] = frozenset()
    watch_pids: tuple[int, ...] = ()
    watch_done_paths: tuple[tuple[Path, tuple[int, int, int] | None], ...] = ()


class ExperimenterDriver:
    """Single owner of `Experimenter` seats, per-seat eval dirs, and SQLite-backed eval queue."""

    def __init__(self, workflow: TaskDefaultWorkflow) -> None:
        self.workflow = workflow
        self.env_ready: bool = False
        self.study_in_progress: bool = False
        self._slots: dict[int, ExperimenterSlot] = {}
        self._checkin_timers: dict[str, _CheckinTimer] = {}
        self._item_events: dict[str, asyncio.Event] = {}
        self._state_lock = threading.RLock()
        self._loop: asyncio.AbstractEventLoop | None = None

    # ------------------------------------------------------------------
    # Read-only queries, per-seat eval dirs, and `private_eval/` paths
    # ------------------------------------------------------------------

    @property
    def saved_agent_names(self) -> list[str]:
        """Return ordered saved seat names across slots with trailing empty slots trimmed."""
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

    def eval_workers_root(self) -> Path:
        """Return `<session>/runtime/eval/workers`."""
        return (self.workflow.runtime_directory / EVAL_DIR_NAME / EVAL_WORKERS_DIR_NAME).resolve()

    def worker_dir(self, seat_name: str) -> Path:
        """Return and ensure `<session>/runtime/eval/workers/<logical_seat>` (stable across rotations)."""
        path = (self.eval_workers_root() / _logical_seat_name(seat_name)).resolve()
        path.mkdir(mode=0o755, parents=True, exist_ok=True)
        return path

    def private_eval_dir(self) -> Path:
        """Return `<session.parent>/.private_eval/<session.name>` (outside `<session>`, invisible to `Explorer`)."""
        return self.workflow.private_eval_directory

    def peer_worker_dirs(self, own_seat: str) -> list[dict[str, str]]:
        """List peer Experimenter logical seats and their readable working directories."""
        own_logical = _logical_seat_name(own_seat)
        seats = [_logical_seat_name(s) for s in self.active_slot_agent_names()]
        root = self.eval_workers_root()
        if root.is_dir():
            seats.extend(
                _logical_seat_name(entry.name) for entry in sorted(root.iterdir()) if entry.is_dir()
            )
        return [
            {"seat": seat, "dir": str(self.worker_dir(seat))}
            for seat in dict.fromkeys(seats)
            if seat and seat != own_logical
        ]

    def queued_candidate_ids(self) -> tuple[str, ...]:
        """Return active queued and experimenting candidate IDs directly from SQLite."""
        return tuple(
            it.exploration_id
            for it in self.workflow.exploration_pool.list_experiment_queue()
            if it.exploration_id
        )

    def claimed_candidate_ids_for_seat(self, seat_name: str) -> tuple[str, ...]:
        """Return candidate IDs owned by `seat_name`'s logical seat directly from SQLite."""
        logical = _logical_seat_name(seat_name)
        return tuple(
            it.exploration_id
            for it in self.workflow.exploration_pool.list_experiment_queue()
            if it.exploration_id
            and it.experiment_claimed_by
            and _logical_seat_name(it.experiment_claimed_by) == logical
        )

    def first_unclaimed_candidate_id(self, seat_name: str) -> str | None:
        """Return the first queued candidate in SQLite not claimed by another Experimenter seat."""
        logical = _logical_seat_name(seat_name)
        for item in self.workflow.exploration_pool.list_experiment_queue():
            if not item.exploration_id:
                continue
            if (
                not item.experiment_claimed_by
                or _logical_seat_name(item.experiment_claimed_by) == logical
            ):
                return item.exploration_id
        return None

    def active_claimed_workspace_ids(self) -> set[str]:
        """Return candidate IDs queued, experimenting, or actively inspected by live Experimenters."""
        protected = set(self.queued_candidate_ids())
        with self._state_lock:
            for slot in tuple(self._slots.values()):
                if slot.agent is not None and not slot.agent.agent_runtime.closed:
                    protected.update(slot.agent.active_usage_node_ids())
        return protected

    def has_pending_checkin(self, seat_name: str) -> bool:
        """Return `True` when `seat_name`'s logical seat has an active `$0` check-in sleep."""
        with self._state_lock:
            return _logical_seat_name(seat_name) in self._checkin_timers

    def checkin_note(self, seat_name: str) -> str:
        """Return any active background check-in note for `seat_name`'s logical seat."""
        with self._state_lock:
            if (timer := self._checkin_timers.get(_logical_seat_name(seat_name))) is not None:
                return timer.note or "background run"
        return ""

    def active_slot_agent_names(self) -> list[str]:
        """Return ordered seat names for active or saved Experimenter slots."""
        max_exp = self.workflow.authorized_experimenter_slots()
        with self._state_lock:
            count = max(max_exp, (max(self._slots) + 1) if self._slots else 0)
            names: list[str] = []
            for idx in range(count):
                slot = self._slots.get(idx)
                if slot is not None and slot.agent is not None and not slot.agent.state.is_terminal:
                    names.append(slot.agent.agent_name)
                elif slot is not None and slot.saved_agent_name:
                    names.append(slot.saved_agent_name)
                elif idx < max_exp:
                    names.append(f"experimenter-{idx + 1}")
        return list(dict.fromkeys(names))

    def snapshot_agent_names(self) -> list[str]:
        """Serialize saved seat names for `checkpoint.json`."""
        return self.saved_agent_names

    def list_queue(self, *, observer_seat: str | None = None) -> list[dict[str, object]]:
        """Return full queue view across all queued and experimenting candidates from SQLite."""
        _ = observer_seat
        return self._build_queue_entries(self.workflow.exploration_pool.list())

    # ------------------------------------------------------------------
    # SQLite-backed queue mutations, claims, results, and check-in sleep
    # ------------------------------------------------------------------

    def notify_queue(
        self,
        *,
        worker_index: int | None = None,
        force_recheck: bool = False,
    ) -> None:
        """Wake sleeping Experimenter seat(s) safely across threads."""
        _ = force_recheck

        def _do_notify() -> None:
            with self._state_lock:
                targets = (
                    (self._slot(worker_index),)
                    if worker_index is not None
                    else tuple(self._slots.values())
                )
            for slot in targets:
                slot.wake_event.set()

        self._run_on_loop_threadsafe(_do_notify)

    def clear_pending_timers(self) -> None:
        """Clear in-memory check-in timers when the workflow reaches terminal stop."""
        with self._state_lock:
            self._checkin_timers.clear()

    def notify_experiment_enqueued(self, exploration_id: str) -> None:
        """Wake Experimenters after an atomic SQLite enqueue, draining immediately when quota is 0."""
        if not (eid := exploration_id.strip().lstrip("#")):
            return
        self._signal_item_event(eid)
        if self.workflow.authorized_experimenter_slots() == 0:
            self.drain_queue_when_zero_experimenter_quota()
            return
        self.notify_queue()

    def enqueue_experiment(
        self,
        exploration_id: str,
        *,
        evaluation_mode: EvaluationMode = "full",
    ) -> None:
        """Atomically enqueue `exploration_id` in SQLite and wake Experimenters."""
        if not (eid := exploration_id.strip().lstrip("#")):
            return
        normalized_mode = (evaluation_mode or "full").strip() or "full"
        self.workflow.exploration_pool.enqueue_experiment_item(
            eid,
            requested_label=normalized_mode,
            min_run_seq=self.existing_disk_run_seq(eid),
        )
        self.notify_experiment_enqueued(eid)

    def reconcile_quota_claims(self, desired_workers: int) -> None:
        """Drain queue when quota is 0, or release orphaned SQLite claims held by over-quota seats."""
        cap = max(0, int(desired_workers))
        if cap == 0:
            self.drain_queue_when_zero_experimenter_quota()
            return
        authorized_seats = {f"experimenter-{idx + 1}" for idx in range(cap)}
        active_busy_seats: set[str] = set()
        with self._state_lock:
            for slot in self._slots.values():
                if slot.running and slot.turn_active:
                    active_busy_seats.add(_logical_seat_name(slot.seat_name))
        orphaned_raw_owners: set[str] = set()
        orphaned_logical: set[str] = set()
        for item in self.workflow.exploration_pool.list_experiment_queue():
            if not item.experiment_claimed_by:
                continue
            logical = _logical_seat_name(item.experiment_claimed_by)
            if logical not in authorized_seats and logical not in active_busy_seats:
                orphaned_raw_owners.add(item.experiment_claimed_by)
                orphaned_logical.add(logical)
        if not orphaned_raw_owners:
            return
        for logical in sorted(orphaned_logical):
            with self._state_lock:
                had_timer = self._checkin_timers.pop(logical, None) is not None
            if had_timer:
                _persist_watched_pids(self.worker_dir(logical), ())
        released_any = False
        for raw_owner in sorted(orphaned_raw_owners):
            if self.workflow.exploration_pool.release_experiment_claims(seat_name=raw_owner):
                released_any = True
        if released_any:
            self.workflow.request_report_refresh()
            self.notify_queue()

    def drain_queue_when_zero_experimenter_quota(self) -> list[str]:
        """Auto-return queued/experimenting candidates when Experimenter quota drops to 0."""
        if self.workflow.authorized_experimenter_slots() > 0:
            return []
        reason = (
            "Experimenter quota reduced to 0; run or verify this candidate locally in WORK "
            "or wait until Experimenter capacity is restored."
        )
        returned_summary = f"Returned: {reason}"[:240]
        queue_items = self.workflow.exploration_pool.list_experiment_queue()
        with self._state_lock:
            cleared_timers = bool(self._checkin_timers)
            self._checkin_timers.clear()
        drained: list[str] = []
        for item in queue_items:
            if not item.exploration_id:
                continue
            restore_status = "exploring" if item.direction_committed else "selecting"
            preserved_result = (
                "\n\n".join(format_explorer_result_block(r) for r in item.experiment_results)
                if item.experiment_results
                else None
            )
            self.workflow.exploration_pool.update(
                item.exploration_id,
                status=restore_status,
                experiment_result=preserved_result,
                experiment_summary=returned_summary,
            )
            drained.append(item.exploration_id)
            self._signal_item_event(item.exploration_id)
        if drained or cleared_timers:
            self.workflow.request_report_refresh()
            self.notify_queue()
            self.workflow.explorers.wake_all()
        return drained

    def remove_from_queue(self, exploration_id: str) -> None:
        """Release any SQLite experiment claim on `exploration_id` and wake waiters."""
        eid = exploration_id.strip().lstrip("#")
        if not eid:
            return
        released = self.workflow.exploration_pool.release_experiment_claims(candidate_ids=[eid])
        self._signal_item_event(eid)
        if released:
            self.notify_queue()

    def claim_candidates(
        self,
        seat_name: str,
        candidate_ids: Sequence[str],
    ) -> dict[str, object]:
        """Atomically claim queued candidate IDs in SQLite (`BEGIN IMMEDIATE`) for `seat_name`."""
        logical_seat = _logical_seat_name(seat_name)
        claimed_items, already_claimed_by, not_queued = (
            self.workflow.exploration_pool.claim_experiments(
                logical_seat,
                candidate_ids,
                started_at_elapsed=float(self.workflow.task.elapsed_seconds),
            )
        )
        claimed_ids: list[str] = []
        run_directories: dict[str, str] = {}
        for item in claimed_items:
            assert item.exploration_id is not None
            eid = item.exploration_id
            claimed_ids.append(eid)
            run_dir = self._run_dir_path(eid, max(1, item.experiment_run_seq))
            with suppress(OSError):
                run_dir.mkdir(parents=True, exist_ok=True)
            run_directories[eid] = str(run_dir)
        if claimed_ids:
            self.workflow.request_report_refresh()
        out: dict[str, object] = {
            "owner": logical_seat,
            "claimed": claimed_ids,
            "already_claimed_by": already_claimed_by,
            "not_queued": not_queued,
        }
        if run_directories:
            out["run_directories"] = run_directories
        return out

    async def wait_until_measured(self, exploration_id: str) -> None:
        """Zero-token wait until `exploration_id` leaves `queued_for_experiment`/`experimenting`."""
        self._capture_loop()
        eid = exploration_id.strip().lstrip("#")
        with self._state_lock:
            event = self._item_events.setdefault(eid, asyncio.Event())
        while not self.workflow.should_stop_execution():
            event.clear()
            try:
                status = await asyncio.to_thread(
                    lambda: self.workflow.exploration_pool.get(eid).status
                )
                if status not in _ACTIVE_EVAL_STATUSES:
                    return
            except FileNotFoundError:
                return
            await self.workflow.wait_for_first_signal(
                event.wait(),
                self.workflow.stop_requested.wait(),
                self.workflow.task.wait_for_stop(),
                asyncio.sleep(5.0),
            )

    def record_result(
        self,
        record: ExperimentResultRecord,
        *,
        experimenter_name: str,
        experimenter_model: str | None = None,
        keep_queued: bool = False,
    ) -> dict[str, object]:
        """Persist pure objective `ExperimentResultRecord` in SQLite and optionally wake Explorer."""
        cid = record.candidate_id.strip().lstrip("#")
        item = self.workflow.exploration_pool.get(cid, viewer="experimenter")
        (self.workflow.exploration_pool.item_directory(cid) / "artifacts").mkdir(
            parents=True, exist_ok=True
        )

        # Stage 1: Isolate `hidden_detail_paths` strictly under `private_eval_dir()` and reject leaks.
        private_root = self.private_eval_dir()
        cleaned_hidden = _resolve_private_hidden_paths(record.hidden_detail_paths, private_root)
        submitted_by = record.submitted_by.strip() or experimenter_name
        logical_submitter = _logical_seat_name(submitted_by)
        artifact_base_dirs = (
            self.workflow.session_directory.resolve(),
            self.worker_dir(submitted_by).resolve(),
            (self.workflow.exploration_pool.item_directory(cid) / "artifacts").resolve(),
        )
        if leaked := [
            p
            for p in record.artifacts
            if _is_private_eval_path(p, base_directories=artifact_base_dirs)
        ]:
            raise ValueError(
                "Public `artifacts` must not point to or symlink into the isolated private "
                f"holdout directory: {', '.join(leaked)}."
            )
        submitted_at = record.submitted_at.strip() or datetime.now(UTC).isoformat(
            timespec="seconds"
        )
        normalized_record = record.model_copy(
            update={
                "candidate_id": cid,
                "hidden_detail_paths": cleaned_hidden,
                "submitted_by": submitted_by,
                "submitted_at": submitted_at,
            }
        )
        if cleaned_hidden:
            private_root.mkdir(mode=0o700, parents=True, exist_ok=True)
            results_path = private_root / "results.jsonl"
            encoded = (normalized_record.model_dump_json() + "\n").encode("utf-8")
            with exclusive_file_lock(results_path.with_suffix(".jsonl.lock")):
                fd = os.open(results_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
                with os.fdopen(fd, "ab") as fh:
                    fh.write(encoded)
                    fh.flush()

        # Stage 2: Load declared landmarks once (fallback only when a legacy record omits direction/unit).
        landmarks = ()
        with suppress(OSError, ValueError):
            landmarks = tuple(read_reference_landmarks(self.workflow.session_directory))

        all_checks_ok = all(normalized_record.checks.values()) if normalized_record.checks else True
        is_canonical = normalized_record.kind == "canonical"
        public_artifacts = [p.strip() for p in normalized_record.artifacts if p.strip()]
        evidence = public_artifacts[0] if public_artifacts else str(self.worker_dir(submitted_by))
        summary_line = " ".join(normalized_record.summary.split()) or (
            f"[{normalized_record.label}] "
            + (
                ", ".join(f"{k}={v:g}" for k, v in normalized_record.metrics.items())
                if normalized_record.metrics
                else ("checks passed" if all_checks_ok else "checks failed")
            )
        )
        elapsed_snapshot = round(self.workflow.task.elapsed_seconds, 3)
        workspace_fingerprint = (
            compute_workspace_fingerprint(Path(item.code_workspace_path))
            if item.code_workspace_path and Path(item.code_workspace_path).is_dir()
            else None
        )
        next_run_seq_box: list[int] = []

        def _merge_in_transaction(
            current_item: ExplorationItem,
            all_records: list[ExperimentResultRecord],
        ) -> dict[str, Any]:
            merged = {(m.condition, m.metric): m for m in current_item.measurements}
            metric_status: Literal["valid", "reference", "failed"] = (
                "failed" if not all_checks_ok else ("valid" if is_canonical else "reference")
            )
            if not all_checks_ok and is_canonical:
                for m_key, existing_m in list(merged.items()):
                    if m_key[0] == normalized_record.label and existing_m.status in (
                        "valid",
                        "reference",
                    ):
                        merged[m_key] = existing_m.model_copy(
                            update={"status": "failed", "value": None, "evidence": evidence}
                        )
            for name, val in normalized_record.metrics.items():
                fb_dir, fb_unit = _fallback_metric_meta(
                    normalized_record.label,
                    name,
                    current_item.target_metrics,
                    landmarks,
                )
                direction = normalized_record.metric_directions.get(name) or fb_dir
                unit = normalized_record.metric_units.get(name) or fb_unit
                existing_m = merged.get((normalized_record.label, name))
                if not is_canonical and existing_m is not None and existing_m.status == "valid":
                    continue
                merged[normalized_record.label, name] = ExperimentMetricResult(
                    condition=normalized_record.label,
                    metric=name,
                    unit=unit,
                    direction=direction,
                    status=metric_status,
                    value=None if metric_status == "failed" else val,
                    evidence=evidence,
                )

            updates: dict[str, Any] = {
                "experiment_result": "\n\n".join(
                    format_explorer_result_block(r) for r in all_records
                ),
                "experiment_summary": summary_line[:240],
                "measurements": list(merged.values()),
                "experimenter_name": submitted_by,
                "experimenter_model": experimenter_model,
                "measured_at_seconds": elapsed_snapshot,
            }
            if keep_queued or not (cid == BASELINE_ID and not is_canonical):
                if (
                    normalized_record.elapsed_seconds is not None
                    and normalized_record.elapsed_seconds >= 0
                ):
                    updates["experiment_duration_seconds"] = max(
                        1, round(normalized_record.elapsed_seconds)
                    )
                elif (
                    current_item.experiment_started_at_elapsed is not None
                    and elapsed_snapshot >= current_item.experiment_started_at_elapsed
                ):
                    updates["experiment_duration_seconds"] = max(
                        1, round(elapsed_snapshot - current_item.experiment_started_at_elapsed)
                    )
            if not all_checks_ok:
                if is_canonical:
                    updates["verified_workspace_fingerprint"] = None
            elif workspace_fingerprint is not None and normalized_record.kind != "early_stopped":
                updates["verified_workspace_fingerprint"] = workspace_fingerprint

            if keep_queued:
                next_seq = max(current_item.experiment_run_seq, 1) + 1
                next_run_seq_box.clear()
                next_run_seq_box.append(next_seq)
                updates["estimated_seconds"] = None
                if current_item.status in _ACTIVE_EVAL_STATUSES:
                    updates["status"] = "experimenting"
                    updates["experiment_claimed_by"] = (
                        current_item.experiment_claimed_by or logical_submitter
                    )
                    updates["experiment_run_seq"] = next_seq
                    updates["experiment_started_at_elapsed"] = elapsed_snapshot
            elif current_item.status in _ACTIVE_EVAL_STATUSES:
                updates["status"] = "exploring" if current_item.direction_committed else "selecting"
            return updates

        self.workflow.exploration_pool.append_experiment_results(
            normalized_record,
            transition_to_exploring=not keep_queued,
            extra_updates_fn=_merge_in_transaction,
        )

        next_run_directory: str | None = None
        if keep_queued and next_run_seq_box:
            next_dir = self._run_dir_path(cid, next_run_seq_box[0])
            with suppress(OSError):
                next_dir.mkdir(parents=True, exist_ok=True)
            next_run_directory = str(next_dir)
        elif not keep_queued:
            self._signal_item_event(cid)
            self.notify_queue()
        self.workflow.request_report_refresh()
        self.workflow.explorers.wake_all()

        outcome: dict[str, object] = {
            "candidate_id": cid,
            "label": normalized_record.label,
            "kind": normalized_record.kind,
            "keep_queued": keep_queued,
            "metrics_recorded": len(normalized_record.metrics),
            "checks_recorded": len(normalized_record.checks),
            "hidden_details_stored": len(cleaned_hidden),
        }
        if next_run_directory is not None:
            outcome["next_run_directory"] = next_run_directory
        return outcome

    def return_experiment(
        self,
        exploration_id: str,
        *,
        reason: str,
        experimenter_name: str,
    ) -> dict[str, object]:
        """Return a crashing or unrunnable candidate to its `Explorer` immediately via SQLite."""
        eid = exploration_id.strip().lstrip("#")
        if not (cleaned := " ".join(reason.split())):
            raise ValueError("`reason` must describe the observed failure factually.")
        item = self.workflow.exploration_pool.get(eid)
        if item.status not in _ACTIVE_EVAL_STATUSES:
            raise ValueError(f"Candidate `#{eid}` is `{item.status}`, not awaiting evaluation.")
        caller_seat = _logical_seat_name(experimenter_name)
        if (
            item.experiment_claimed_by
            and _logical_seat_name(item.experiment_claimed_by) != caller_seat
        ):
            raise ValueError(
                f"Candidate `#{eid}` is currently claimed by `{item.experiment_claimed_by}`; "
                "coordinate directly instead of returning another seat's active run."
            )
        restore_status = "exploring" if item.direction_committed else "selecting"
        preserved_result = (
            "\n\n".join(format_explorer_result_block(r) for r in item.experiment_results)
            if item.experiment_results
            else None
        )
        returned_summary = (
            cleaned if cleaned.lower().startswith("returned:") else f"Returned: {cleaned}"
        )
        self.workflow.exploration_pool.update(
            eid,
            status=restore_status,
            experiment_result=preserved_result,
            experiment_summary=returned_summary[:240],
            experimenter_name=experimenter_name,
        )
        self._signal_item_event(eid)
        self.notify_queue()
        self.workflow.explorers.wake_all()
        return {"candidate_id": eid, "returned": True, "reason": cleaned}

    def schedule_checkin(
        self,
        seat_name: str,
        *,
        wake_after_seconds: float,
        note: str = "",
        estimated_seconds_by_candidate: Mapping[str, int] | None = None,
        watch_pids: Sequence[int] | None = None,
        watch_done_paths: Sequence[str] | None = None,
    ) -> dict[str, object]:
        """Stateless `$0` sleep primitive waking on enqueue, PID exit, done-path, inbox, or timeout."""
        logical_seat = _logical_seat_name(seat_name)
        worker_root = self.worker_dir(seat_name)
        queue_items = self.workflow.exploration_pool.list_experiment_queue()
        active_ids = {it.exploration_id for it in queue_items if it.exploration_id}

        updated_estimates = self._apply_estimated_seconds(
            active_ids, estimated_seconds_by_candidate
        )
        clean_pids = tuple(
            dict.fromkeys(
                int(p)
                for p in (watch_pids or ())
                if not isinstance(p, bool) and isinstance(p, int) and p > 1
            )
        )
        clean_done_paths = _resolve_done_paths(worker_root, watch_done_paths)
        own_claimed = [
            it.exploration_id
            for it in queue_items
            if it.exploration_id
            and it.experiment_claimed_by
            and _logical_seat_name(it.experiment_claimed_by) == logical_seat
        ]
        unclaimed = [
            it.exploration_id
            for it in queue_items
            if it.exploration_id and not it.experiment_claimed_by
        ]

        if wake_after_seconds <= 0 and not clean_pids and not clean_done_paths:
            if own_claimed:
                ids_txt = ", ".join(f"#{c}" for c in own_claimed)
                raise ValueError(
                    f"Cannot sleep indefinitely while `{logical_seat}` still owns claimed "
                    f"candidate(s) {ids_txt}. Call `submit_result`, `return_experiment`, or "
                    "`schedule_checkin(wake_after_seconds>0, watch_pids=..., watch_done_paths=...)`."
                )
            if unclaimed:
                ids_txt = ", ".join(f"#{c}" for c in unclaimed)
                raise ValueError(
                    f"Cannot sleep indefinitely while unclaimed candidate(s) await evaluation: "
                    f"{ids_txt}. Claim and run them (or return unrunnable items) before sleeping."
                )
            with self._state_lock:
                self._checkin_timers.pop(logical_seat, None)
            _persist_watched_pids(worker_root, ())
            return {"seat": logical_seat, "scheduled": False}

        now_mono = time.monotonic()
        already_exited_pids = [pid for pid in clean_pids if not _is_pid_alive(pid)]
        done_entries = tuple((p, _path_sentinel_sig_or_none(p)) for p in clean_done_paths)
        seconds = max(1.0, float(wake_after_seconds)) if wake_after_seconds > 0 else None
        wake_at = (
            now_mono
            if already_exited_pids
            else (now_mono + seconds if seconds is not None else None)
        )
        cleaned_note = note.strip()
        with self._state_lock:
            self._checkin_timers[logical_seat] = _CheckinTimer(
                wake_at_monotonic=wake_at,
                note=cleaned_note,
                known_unclaimed_ids=frozenset(unclaimed),
                watch_pids=clean_pids,
                watch_done_paths=done_entries,
            )
        _persist_watched_pids(worker_root, clean_pids)

        out: dict[str, object] = {
            "seat": logical_seat,
            "scheduled": True,
            "wake_after_seconds": round(max(0.0, wake_at - now_mono), 1)
            if wake_at is not None
            else None,
            "note": cleaned_note,
        }
        if updated_estimates:
            out["updated_estimates"] = updated_estimates
        if clean_pids:
            out["watch_pids"] = list(clean_pids)
        if clean_done_paths:
            out["watch_done_paths"] = [str(p) for p in clean_done_paths]
        if already_exited_pids:
            out["already_exited_pids"] = already_exited_pids
        if preexisting := [str(p) for p, sig in done_entries if sig is not None]:
            out["preexisting_done_paths"] = preexisting
        return out

    def _apply_estimated_seconds(
        self,
        active_ids: set[str],
        estimates: Mapping[str, int] | None,
    ) -> dict[str, int]:
        updated: dict[str, int] = {}
        for raw_cid, raw_sec in (estimates or {}).items():
            cid = str(raw_cid).strip().lstrip("#")
            if (
                cid in active_ids
                and isinstance(raw_sec, int)
                and not isinstance(raw_sec, bool)
                and raw_sec > 0
            ):
                with suppress(FileNotFoundError):
                    self.workflow.exploration_pool.update(cid, estimated_seconds=raw_sec)
                    updated[cid] = raw_sec
        return updated

    # ------------------------------------------------------------------
    # Worker pool lifecycle, checkpoint restore, rotation, and failover
    # ------------------------------------------------------------------

    def ensure_saved_slot_names(self, max_workers: int) -> bool:
        """Populate default logical seat names for authorized slots `0..max_workers-1`."""
        changed = False
        for idx in range(max(0, int(max_workers))):
            slot = self._slot(idx)
            if not slot.saved_agent_name:
                slot.saved_agent_name = self._seat_name(idx)
                changed = True
        return changed

    def ensure_worker_capacity(self, max_workers: int) -> bool:
        """Ensure worker coroutines exist for `0..max_workers-1` and reconcile over-quota SQLite claims."""
        cap = max(0, int(max_workers))
        scaled_up = self.ensure_saved_slot_names(cap)
        self.reconcile_quota_claims(cap)
        if (workspace_id := self.workflow.active_pool_workspace_id) is None:
            return scaled_up
        for idx in range(cap):
            slot = self._slot(idx)
            if slot.task is None or slot.task.done():
                slot.task = self.workflow.spawn_pool_worker_task(
                    self.run_experimenter_worker(idx, workspace_id)
                )
        return scaled_up

    def active_worker_tasks(self) -> tuple[asyncio.Task[None], ...]:
        """Return currently tracked live Experimenter worker tasks."""
        return tuple(
            slot.task
            for slot in self._slots.values()
            if slot.task is not None and not slot.task.done()
        )

    def clear_worker_tasks(self) -> tuple[asyncio.Task[None], ...]:
        """Detach and return tracked worker task handles on workflow exit."""
        tasks = tuple(slot.task for slot in self._slots.values() if slot.task is not None)
        for slot in self._slots.values():
            slot.task = None
        return tasks

    def restore_from_checkpoint(self) -> None:
        """Restore saved seat names and `env_ready` (SQLite owns all queue & claim state)."""
        ckpt = self.workflow.checkpoint
        with self._state_lock:
            for slot in self._slots.values():
                slot.saved_agent_name = ""
            for idx, name in enumerate(ckpt.experimenter_pool_agents):
                if name:
                    self._slot(idx).saved_agent_name = name
            self._checkin_timers.clear()
        env_ready = bool(ckpt.experimenter_env_ready)
        if not env_ready:
            pool_items = self.workflow.exploration_pool.list()
            has_eval_history = bool(ckpt.baseline_settled) or any(
                it.status == "experimenting"
                or bool(it.experiment_results)
                or bool(it.measurements)
                or bool(it.experiment_result)
                for it in pool_items
            )
            workers_root = self.eval_workers_root()
            has_worker_files = workers_root.is_dir() and any(
                child.is_file()
                for seat_dir in workers_root.iterdir()
                if seat_dir.is_dir()
                for child in seat_dir.iterdir()
            )
            if has_eval_history or has_worker_files:
                env_ready = True
                ckpt.experimenter_env_ready = True
        self.env_ready = env_ready

    async def run_experimenter_worker(self, worker_index: int, workspace_id: str) -> None:
        """Drive one `Experimenter` seat across `STUDY_ENVIRONMENT -> AWAIT_QUEUE <-> RUN_EXPERIMENT`."""
        self._capture_loop()
        slot = self._slot(worker_index)
        state = (
            ExperimenterStep.STUDY_ENVIRONMENT
            if (worker_index == 0 and not self.env_ready)
            else ExperimenterStep.AWAIT_QUEUE
        )
        agent: ExperimenterAgent | None = None
        fault_guard = MemberTurnFaultGuard()
        pending_checkin_note = ""
        fired_timer: _CheckinTimer | None = None
        slot.running = True
        try:
            while not self.workflow.should_stop_execution():
                agent = slot.agent if slot.agent is not None else agent
                if agent is not None and (agent.agent_runtime.closed or agent.state.is_terminal):
                    if slot.agent is agent:
                        slot.agent = None
                    agent = None

                desired = self.workflow.authorized_experimenter_slots()
                seat_name = agent.agent_name if agent is not None else slot.seat_name
                logical_seat = _logical_seat_name(seat_name)

                if worker_index >= desired and state != ExperimenterStep.STUDY_ENVIRONMENT:
                    await self._release_seat_claims_and_timer(logical_seat)
                    if desired == 0:
                        await asyncio.to_thread(self.drain_queue_when_zero_experimenter_quota)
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

                if state == ExperimenterStep.STUDY_ENVIRONMENT:
                    if self.env_ready or self.study_in_progress:
                        state = ExperimenterStep.AWAIT_QUEUE
                        continue
                    self.study_in_progress = True
                    try:
                        agent = await self._ensure_worker_agent(worker_index, workspace_id, agent)
                        if await self._rotate_worker_if_needed(worker_index, agent) is None:
                            agent = await self._ensure_worker_agent(
                                worker_index, workspace_id, None
                            )
                        agent.reset_turn_tracking()
                        base = (
                            await asyncio.to_thread(self.workflow.exploration_pool.get, BASELINE_ID)
                            if self.workflow.has_baseline_item()
                            else None
                        )
                        prompt = await self._build_prompt(
                            agent,
                            "experimenter/study_framework.j2",
                            {
                                "baseline_registered": base is not None,
                                "baseline_workspace_path": base.code_workspace_path
                                if base
                                else None,
                                "baseline_experiment_spec": base.experiment_spec if base else None,
                            },
                            step=ExperimenterStep.STUDY_ENVIRONMENT,
                        )
                        ok, agent = await self._run_turn(
                            worker_index=worker_index,
                            agent=agent,
                            prompt=prompt,
                            step=ExperimenterStep.STUDY_ENVIRONMENT,
                            retry_prompt="Finish environment setup and call `complete_environment_study`.",
                            fault_guard=fault_guard,
                        )
                        if ok:
                            self.env_ready = True
                            EXPERIMENTER_STATE_GRAPH.validate_transition(
                                state, ExperimenterStep.AWAIT_QUEUE
                            )
                            state = ExperimenterStep.AWAIT_QUEUE
                            self.notify_queue()
                            self.workflow.explorers.wake_all()
                            if agent is not None:
                                agent = await self._rotate_worker_if_needed(worker_index, agent)
                    finally:
                        self.study_in_progress = False
                        self.notify_queue()
                    continue

                if state == ExperimenterStep.AWAIT_QUEUE:
                    slot.wake_event.clear()
                    if worker_index > 0 and (not self.env_ready or self.study_in_progress):
                        await self._sleep_until_wake(worker_index, timeout=None)
                        continue
                    if agent is not None and agent.needs_boundary_seat_account_switch():
                        await agent.apply_pending_seat_account_switch()

                    queue_items = await asyncio.to_thread(
                        self.workflow.exploration_pool.list_experiment_queue
                    )
                    own_claimed = [
                        it.exploration_id
                        for it in queue_items
                        if it.exploration_id
                        and it.experiment_claimed_by
                        and _logical_seat_name(it.experiment_claimed_by) == logical_seat
                    ]
                    unclaimed = [
                        it.exploration_id
                        for it in queue_items
                        if it.exploration_id and not it.experiment_claimed_by
                    ]
                    has_inbox = self._has_inbox_for(agent, seat_name)
                    has_pending_briefing = agent is not None and has_pending_turn1_briefing(agent)
                    with self._state_lock:
                        timer = self._checkin_timers.get(logical_seat)
                        other_probing = sum(
                            1
                            for s in self._slots.values()
                            if s.worker_index != worker_index and s.probing_unclaimed
                        )
                        has_idle_peer = desired > 1 and self._has_idle_peer_worker_locked(
                            worker_index, desired
                        )

                    now = time.monotonic()
                    watch_reason = (
                        await asyncio.to_thread(_check_timer_watch_triggered, timer)
                        if timer is not None
                        else None
                    )
                    deadline_due = (
                        timer is not None
                        and timer.wake_at_monotonic is not None
                        and now >= timer.wake_at_monotonic
                    )
                    timer_due = timer is not None and (deadline_due or watch_reason is not None)
                    if timer is None:
                        new_queue = bool(unclaimed) and len(unclaimed) > other_probing
                        should_wake = bool(
                            own_claimed or new_queue or has_inbox or has_pending_briefing
                        )
                    else:
                        new_unclaimed = set(unclaimed) - timer.known_unclaimed_ids
                        new_queue = (
                            bool(new_unclaimed)
                            and not has_idle_peer
                            and len(new_unclaimed) > other_probing
                        )
                        should_wake = bool(
                            timer_due or new_queue or has_inbox or has_pending_briefing
                        )

                    if should_wake:
                        pending_checkin_note = ""
                        fired_timer = None
                        if timer_due and timer is not None:
                            pending_checkin_note = (
                                f"{watch_reason} {timer.note}".strip()
                                if watch_reason
                                else timer.note
                            )
                            fired_timer = timer
                        with self._state_lock:
                            slot.turn_active = True
                            slot.probing_unclaimed = bool(new_queue and not own_claimed)
                        EXPERIMENTER_STATE_GRAPH.validate_transition(
                            state, ExperimenterStep.RUN_EXPERIMENT
                        )
                        state = ExperimenterStep.RUN_EXPERIMENT
                        continue

                    if agent is not None:
                        if timer is None:
                            agent.reset_turn_tracking()
                        await agent.set_state(
                            AgentState.WAITING if timer is not None else AgentState.SLEEPING
                        )
                        self.workflow.publish_agent_states()
                    sleep_timeout: float | None = None
                    if timer is not None:
                        has_watches = bool(timer.watch_pids or timer.watch_done_paths)
                        if timer.wake_at_monotonic is not None:
                            rem = max(0.5, timer.wake_at_monotonic - now)
                            sleep_timeout = min(5.0, rem) if has_watches else rem
                        elif has_watches:
                            sleep_timeout = 5.0
                    await self._sleep_until_wake(worker_index, timeout=sleep_timeout)
                    continue

                # RUN_EXPERIMENT
                with self._state_lock:
                    slot.turn_active = True
                    timer_before = self._checkin_timers.get(logical_seat)
                try:
                    agent = await self._ensure_worker_agent(worker_index, workspace_id, agent)
                    if await self._rotate_worker_if_needed(worker_index, agent) is None:
                        agent = await self._ensure_worker_agent(worker_index, workspace_id, None)
                    active_seat = _logical_seat_name(agent.agent_name)
                    queue_snapshot = await asyncio.to_thread(self.list_queue)
                    own_ids = tuple(
                        str(e["candidate_id"])
                        for e in queue_snapshot
                        if str(e.get("claimed_by") or "") == active_seat
                    )
                    first_unclaimed = next(
                        (
                            str(e["candidate_id"])
                            for e in queue_snapshot
                            if not str(e.get("claimed_by") or "")
                        ),
                        None,
                    )
                    agent.reset_turn_tracking(
                        fallback_candidate_ids=(
                            own_ids
                            if own_ids
                            else ((first_unclaimed,) if first_unclaimed is not None else ())
                        )
                    )
                    prompt = await self._build_prompt(
                        agent,
                        "experimenter/run_experiment.j2",
                        {
                            "queue_entries": queue_snapshot,
                            "checkin_note": pending_checkin_note,
                        },
                        step=ExperimenterStep.RUN_EXPERIMENT,
                    )
                    pending_checkin_note = ""
                    ok, agent = await self._run_turn(
                        worker_index=worker_index,
                        agent=agent,
                        prompt=prompt,
                        step=ExperimenterStep.RUN_EXPERIMENT,
                        retry_prompt="Call `submit_result`, `schedule_checkin`, or `return_experiment`.",
                        fault_guard=fault_guard,
                    )
                    if ok:
                        remaining_own = await asyncio.to_thread(
                            self.claimed_candidate_ids_for_seat, active_seat
                        )
                        with self._state_lock:
                            current_timer = self._checkin_timers.get(active_seat)
                            unchanged_timer = current_timer is timer_before
                            if unchanged_timer and (
                                (fired_timer is not None and current_timer is fired_timer)
                                or not remaining_own
                            ):
                                self._checkin_timers.pop(active_seat, None)
                                clear_pids = True
                            else:
                                clear_pids = False
                        if clear_pids:
                            _persist_watched_pids(self.worker_dir(active_seat), ())
                        if agent is not None:
                            agent = await self._rotate_worker_if_needed(worker_index, agent)
                finally:
                    fired_timer = None
                    with self._state_lock:
                        slot.turn_active = False
                        slot.probing_unclaimed = False
                    if agent is not None:
                        agent.reset_turn_tracking()
                    self.notify_queue()
                EXPERIMENTER_STATE_GRAPH.validate_transition(state, ExperimenterStep.AWAIT_QUEUE)
                state = ExperimenterStep.AWAIT_QUEUE
        finally:
            slot.running = False

    async def rotate_over_quota_idle_agents(self) -> None:
        """Retire idle over-quota `Experimenter` workers and release scheduler capacity."""
        desired = self.workflow.authorized_experimenter_slots()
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
        if desired == 0:
            await asyncio.to_thread(self.drain_queue_when_zero_experimenter_quota)
        if retired_any:
            self.workflow.save_checkpoint()
            self.workflow.publish_agent_states()
        self.notify_queue()

    # ------------------------------------------------------------------
    # Internal helpers: queue projection, turn execution, rotation, failover
    # ------------------------------------------------------------------

    def _slot(self, worker_index: int) -> ExperimenterSlot:
        with self._state_lock:
            return self._slots.setdefault(worker_index, ExperimenterSlot(worker_index=worker_index))

    def _seat_name(self, worker_index: int) -> str:
        slot = self._slots.get(worker_index)
        if slot is not None and slot.saved_agent_name:
            return slot.saved_agent_name
        return f"experimenter-{worker_index + 1}"

    def _set_worker_saved_agent_name(self, worker_index: int, agent_name: str) -> None:
        self._slot(worker_index).saved_agent_name = agent_name

    def _worker_index_for_seat(self, seat_name: str) -> int | None:
        logical = _logical_seat_name(seat_name)
        with self._state_lock:
            for w_idx, slot in self._slots.items():
                if slot.agent is not None and _logical_seat_name(slot.agent.agent_name) == logical:
                    return w_idx
            max_slots = max(
                (max(self._slots) + 1) if self._slots else 0,
                self.workflow.authorized_experimenter_slots(),
            )
            for w_idx in range(max_slots):
                if _logical_seat_name(self._seat_name(w_idx)) == logical:
                    return w_idx
        _, seat_num, _ = parse_member_seat_and_generation(seat_name)
        return seat_num - 1 if seat_num >= 1 else None

    def _claim_owner_for_candidate(self, candidate_id: str) -> str:
        """Return logical owner seat for `candidate_id` from SQLite, or `""` when unclaimed."""
        with suppress(FileNotFoundError):
            item = self.workflow.exploration_pool.get(candidate_id)
            if item.status in _ACTIVE_EVAL_STATUSES and item.experiment_claimed_by:
                return _logical_seat_name(item.experiment_claimed_by)
        return ""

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

    def _signal_item_event(self, exploration_id: str) -> None:
        eid = exploration_id.strip().lstrip("#")
        if not eid:
            return

        def _do_signal() -> None:
            with self._state_lock:
                event = self._item_events.get(eid)
            if event is not None:
                event.set()

        self._run_on_loop_threadsafe(_do_signal)

    def _ensure_private_eval_dir(self) -> None:
        with suppress(OSError):
            self.private_eval_dir().mkdir(mode=0o700, parents=True, exist_ok=True)

    def _run_dir_path(self, exploration_id: str, run_seq: int) -> Path:
        return (
            self.workflow.exploration_pool.item_directory(exploration_id)
            / "artifacts"
            / f"run-{max(1, run_seq):02d}"
        ).resolve()

    def existing_disk_run_seq(self, exploration_id: str) -> int:
        """Return the highest existing `artifacts/run-NN` sequence index on disk for `exploration_id`."""
        artifacts_dir = (
            self.workflow.exploration_pool.item_directory(exploration_id) / "artifacts"
        ).resolve()
        max_index = 0
        if artifacts_dir.is_dir():
            with suppress(OSError):
                for entry in artifacts_dir.iterdir():
                    if (match := _RUN_DIR_NAME_RE.fullmatch(entry.name)) is not None:
                        max_index = max(max_index, int(match.group(1)))
        return max_index

    def _has_idle_peer_worker_locked(self, worker_index: int, desired: int) -> bool:
        for other_idx in range(desired):
            if other_idx == worker_index:
                continue
            other = self._slots.get(other_idx)
            if other is None or not other.running or other.turn_active:
                continue
            if other_idx > 0 and (not self.env_ready or self.study_in_progress):
                continue
            if _logical_seat_name(other.seat_name) in self._checkin_timers:
                continue
            return True
        return False

    def _has_inbox_for(self, agent: ExperimenterAgent | None, seat_name: str) -> bool:
        if agent is not None and agent.inbox:
            return True
        group = self.workflow.workgroups.workgroups_by_name.get(EXPERIMENTERS_WORKGROUP_NAME)
        if group is None:
            return False
        reserved = self.workflow.saved_workgroup_member_names(EXPERIMENTERS_WORKGROUP_NAME)
        return group.has_saved_inbox_for(
            seat_name,
            role_prefix="experimenter",
            extra_reserved_names=reserved,
        )

    async def _release_seat_claims_and_timer(self, logical_seat: str) -> None:
        with self._state_lock:
            had_timer = self._checkin_timers.pop(logical_seat, None) is not None
        if had_timer:
            _persist_watched_pids(self.worker_dir(logical_seat), ())
        released = await asyncio.to_thread(
            self.workflow.exploration_pool.release_experiment_claims,
            seat_name=logical_seat,
        )
        if released:
            self.workflow.request_report_refresh()
            self.notify_queue()

    def _build_queue_entries(self, items: Sequence[ExplorationItem]) -> list[dict[str, object]]:
        by_id = {it.exploration_id: it for it in items if it.exploration_id}
        queued = [it for it in items if it.exploration_id and it.status in _ACTIVE_EVAL_STATUSES]
        queued.sort(key=lambda it: 0 if it.exploration_id == BASELINE_ID else 1)

        entries: list[dict[str, object]] = []
        now_elapsed = float(self.workflow.task.elapsed_seconds)
        for item in queued:
            assert item.exploration_id is not None
            eid = item.exploration_id
            item_dir = self.workflow.exploration_pool.item_directory(eid).resolve()
            artifacts_dir = (item_dir / "artifacts").resolve()
            run_seq = max(1, item.experiment_run_seq or self.existing_disk_run_seq(eid) or 1)
            run_dir = (artifacts_dir / f"run-{run_seq:02d}").resolve()
            with suppress(OSError):
                run_dir.mkdir(parents=True, exist_ok=True)
            declared_est = (
                int(item.expected_duration_seconds)
                if item.expected_duration_seconds and item.expected_duration_seconds > 0
                else None
            )
            est_sec = (
                int(item.estimated_seconds)
                if item.estimated_seconds and item.estimated_seconds > 0
                else declared_est
            )
            elapsed_sec = (
                max(0, round(now_elapsed - float(item.experiment_started_at_elapsed)))
                if item.experiment_started_at_elapsed is not None
                else None
            )
            anchor_parts: list[str] = []
            for pid in dict.fromkeys(
                [*(item.parent_exploration_ids or ()), BASELINE_ID] if eid != BASELINE_ID else []
            ):
                p_item = by_id.get(pid)
                if p_item is None:
                    continue
                p_metrics = [
                    f"{m.condition}/{m.metric}={m.value:g}"
                    for m in p_item.measurements
                    if m.status in ("valid", "reference") and m.value is not None
                ][:4]
                p_dur = p_item.current_experiment_seconds()
                if p_metrics or p_dur > 0:
                    dur_s = f" ({p_dur}s)" if p_dur > 0 else ""
                    anchor_parts.append(f"#{pid}: {', '.join(p_metrics) or 'measured'}{dur_s}")
                if len(anchor_parts) >= 2:
                    break
            entries.append(
                {
                    "candidate_id": eid,
                    "name": item.name,
                    "status": item.status,
                    "claimed_by": _logical_seat_name(item.experiment_claimed_by)
                    if item.experiment_claimed_by
                    else "",
                    "requested_label": item.experiment_requested_label or "full",
                    "estimated_seconds": est_sec,
                    "elapsed_seconds": elapsed_sec,
                    "parents": list(item.parent_exploration_ids),
                    "parent_anchors": "; ".join(anchor_parts),
                    "author": item.explorer_name or "",
                    "code_workspace_path": item.code_workspace_path or "",
                    "item_directory": str(item_dir),
                    "artifacts_directory": str(artifacts_dir),
                    "run_directory": str(run_dir),
                    "record_path": str((item_dir / item.exploration_record_path).resolve()),
                    "experiment_spec": item.experiment_spec or "",
                    "target_metrics": [tm.model_dump(mode="json") for tm in item.target_metrics],
                    "submitted_results": [
                        {
                            "label": rec.label,
                            "kind": rec.kind,
                            "metrics": dict(rec.metrics),
                            "checks": dict(rec.checks),
                            "early_stopped": rec.early_stopped,
                            "elapsed_seconds": rec.elapsed_seconds,
                            "summary": rec.summary,
                            "submitted_by": rec.submitted_by,
                        }
                        for rec in item.results_for_viewer("experimenter")
                    ],
                }
            )
        return entries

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
            archive_unspawned_member_retirement(self.workflow, EXPERIMENTERS_WORKGROUP_NAME, saved)
            trimmed = True
        self.reconcile_quota_claims(desired_workers)
        return trimmed

    async def _build_prompt(
        self,
        agent: ExperimenterAgent,
        template: str,
        extra: dict[str, object],
        *,
        step: ExperimenterStep,
    ) -> str:
        wf = self.workflow
        user_hdr = wf.render_role_prompt(
            "common/user.j2",
            {
                "viewer_workgroup": agent.workgroup.workgroup_name,
                "viewer_member": agent.get_full_name(),
            },
        )
        reanchor_due, compaction_due = agent.reanchor_due, agent.compaction_reanchor_due
        agent.dispatched_step_turns += 1
        reanchor = [
            wf.operator_intent_path,
            *resolve_principle_paths(("eval", "oversight", "code_style", "ui_copy")),
        ]
        if wf.reference_landmarks_path.is_file():
            reanchor.insert(1, wf.reference_landmarks_path)
        wdir = self.worker_dir(agent.agent_name)
        base_ctx: dict[str, object] = {
            "eval_worker_dir": wdir,
            "eval_workers_root": self.eval_workers_root(),
            "private_eval_dir": self.private_eval_dir(),
            "peer_experimenters": self.peer_worker_dirs(agent.agent_name),
            "compaction_reanchor_due": compaction_due,
            "principle_reanchor_paths": reanchor,
            **extra,
        }
        body = wf.render_role_prompt(template, base_ctx)
        return await asyncio.to_thread(
            append_working_register_reminder,
            merge_prompts([user_hdr, body]),
            wf.session_directory,
            active_step=str(step),
            active_member=agent.get_full_name(),
            compaction_events=agent.observed_compaction_events,
            compaction_reanchor_due=reanchor_due,
            active_workspace=wdir,
            default_topics=("eval", "oversight", "code_style", "ui_copy"),
        )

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
        agent: ExperimenterAgent,
        prompt: str,
        step: ExperimenterStep,
        retry_prompt: str,
        fault_guard: MemberTurnFaultGuard,
    ) -> tuple[bool, ExperimenterAgent | None]:
        expected = EXPERIMENTER_STATE_GRAPH.get(step).expected_tool_calls()
        try:
            submitted = await agent.request_submission(prompt, expected, retry_prompt=retry_prompt)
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
                    f"experimenter_turn_fault_exhausted(seat={agent.agent_name},step={step})",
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
        current: ExperimenterAgent | None,
    ) -> ExperimenterAgent:
        slot = self._slot(worker_index)
        async with slot.lock:
            group = self.workflow.workgroups.ensure(EXPERIMENTERS_WORKGROUP_NAME)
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
                    role_prefix="experimenter",
                    extra_reserved_names=self.workflow.saved_workgroup_member_names(
                        EXPERIMENTERS_WORKGROUP_NAME
                    ),
                )
                slot.agent = active
                return active
            if active is not None and slot.agent is active:
                slot.agent = None
            await asyncio.to_thread(self._ensure_private_eval_dir)
            pref = slot.preferred_settings
            created = await self.workflow.agent_scheduler.create_agent(
                agent_class=ExperimenterAgent,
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
        agent: ExperimenterAgent,
        *,
        reason: str,
        briefing: Turn1Briefing,
        planned: bool = True,
    ) -> str:
        successor = await retire_agent_onto_successor_seat(
            agent, reason=reason, briefing=briefing, planned=planned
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
        agent: ExperimenterAgent,
        *,
        preserve_seat: bool = True,
    ) -> bool:
        if not agent.can_retire_if_over_quota():
            return False
        if preserve_seat:
            briefing = await asyncio.to_thread(
                build_default_boundary_briefing, agent, kind="boundary"
            )
            await self._handoff_worker_seat(
                worker_index,
                agent,
                reason=f"Live model switch from {agent.get_full_name()}",
                briefing=briefing,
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
        await self._release_seat_claims_and_timer(_logical_seat_name(prior))
        return True

    async def _rotate_worker_if_needed(
        self,
        worker_index: int,
        agent: ExperimenterAgent,
    ) -> ExperimenterAgent | None:
        """Rotate `Experimenter` ONLY at clean idle batch boundaries (zero SQLite-claimed items)."""
        if await asyncio.to_thread(self.claimed_candidate_ids_for_seat, agent.agent_name):
            return agent
        if (reason := check_boundary_rotation_due(agent)) is None:
            return agent
        worker_slot = self._slot(worker_index)
        async with worker_slot.lock:
            if await asyncio.to_thread(self.claimed_candidate_ids_for_seat, agent.agent_name):
                return agent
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
            wdir = self.worker_dir(agent.agent_name)
            facts = tuple(
                VerifiedFact(source=str(wdir), fact=line.lstrip("- ").strip())
                for line in agent.handoff_state_lines()
                if line.strip()
            )
            briefing = Turn1Briefing(
                kind="boundary",
                clarified_stage_goal=(
                    f"Continue evaluation work from `{wdir}` without disturbing running background jobs."
                ),
                verified_code_and_env_facts=facts,
            )
            await self._handoff_worker_seat(worker_index, agent, reason=reason, briefing=briefing)
            return None

    async def _handle_quota_failover(
        self,
        worker_index: int,
        agent: ExperimenterAgent | None,
        error: AgentQuotaExhaustedError,
    ) -> None:
        target = (error.agent if isinstance(error.agent, ExperimenterAgent) else None) or agent
        prior_short = target.agent_name if target else ""
        prior_full = target.get_full_name() if target else ""
        successor_short, briefing, had_history = "", None, False

        async def _prepare() -> None:
            nonlocal successor_short, briefing, had_history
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
            if had_history:
                briefing = await asyncio.to_thread(
                    build_default_boundary_briefing, target, kind="boundary"
                )
            if successor_short:
                self._set_worker_saved_agent_name(worker_index, successor_short)

        live_discard = (
            target
            if (target is not None and target.agent_name in target.workgroup.agents)
            else None
        )
        if not await self.workflow.resolve_quota_exhaustion(
            live_discard, error, required_roles=(ExperimenterAgent,), before_replace=_prepare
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
                briefing=briefing,
            )
        self.notify_queue()


# ------------------------------------------------------------------
# Stop-only `cleanup.sh` trust grants, process-group reaping, and watch helpers
# ------------------------------------------------------------------


def grant_eval_cleanup_trust(session_directory: Path) -> Path:
    """Record a host-side grant authorizing `cleanup.sh` on explicit stop/delete for this session."""
    resolved = session_directory.expanduser().resolve()
    grant_path = _eval_cleanup_grant_path(resolved)
    grant_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if os.name != "nt":
        with suppress(OSError):
            grant_path.parent.chmod(0o700)
    write_private_text(
        grant_path,
        f"session_directory: {resolved}\n"
        f"granted_at_utc: {datetime.now(UTC).isoformat(timespec='seconds')}\n",
    )
    if os.name != "nt":
        with suppress(OSError):
            grant_path.chmod(0o600)
    return grant_path


def has_eval_cleanup_trust(session_directory: Path) -> bool:
    """Return `True` when this host recorded a live execution grant for `session_directory`."""
    grant_path = _eval_cleanup_grant_path(session_directory)
    return grant_path.is_file() and not grant_path.is_symlink()


def revoke_eval_cleanup_trust(session_directory: Path) -> None:
    """Remove any host-side `cleanup.sh` execution grant for `session_directory`."""
    with suppress(OSError):
        _eval_cleanup_grant_path(session_directory).unlink(missing_ok=True)


def clear_eval_cleanup_marker(session_directory: Path) -> None:
    """Clear the stop-cleanup marker when a session activates or resumes."""
    with suppress(OSError):
        _cleanup_done_marker_path(session_directory).unlink(missing_ok=True)


async def cleanup_eval_workers_on_stop(
    session_directory: Path,
    *,
    reason: str,
    timeout_seconds: float = _CLEANUP_TIMEOUT_SECONDS,
) -> list[tuple[str, bool, str]]:
    """Run optional `cleanup.sh` scripts and reap surviving local eval process trees once on explicit stop/delete.

    Never invoked on `--pause-after-cost`, operator pause, or standby. Executes `cleanup.sh` and
    trusts `*.pid` files only when this host recorded a grant via `grant_eval_cleanup_trust`.
    Idempotent across host finalization, `forersi stop`, and `forersi delete` via `.cleanup_done`.
    """
    marker_path = _cleanup_done_marker_path(session_directory)
    if marker_path.is_file():
        revoke_eval_cleanup_trust(session_directory)
        return []
    workers_root = (
        session_directory.resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / EVAL_DIR_NAME
        / EVAL_WORKERS_DIR_NAME
    )
    scripts = (
        [
            (entry.name, entry.resolve(), script.resolve())
            for entry in sorted(workers_root.iterdir())
            if entry.is_dir()
            and not entry.is_symlink()
            and (script := entry / CLEANUP_SCRIPT_NAME).is_file()
            and not script.is_symlink()
        ]
        if workers_root.is_dir()
        else []
    )
    if not has_eval_cleanup_trust(session_directory):
        if scripts:
            logger.info(
                "Skipping {} untrusted eval cleanup.sh script(s) for {} (no host-side execution grant).",
                len(scripts),
                session_directory.resolve(),
            )
        reaped = await asyncio.to_thread(
            _reap_local_eval_processes,
            session_directory,
            workers_root,
            trust_pid_files=False,
        )
        return [("local_process_reap", True, f"reaped_{len(reaped)}")] if reaped else []

    with suppress(OSError):
        write_private_text(
            marker_path,
            f"reason: {reason}\ncompleted_at_utc: {datetime.now(UTC).isoformat(timespec='seconds')}\n",
        )

    async def _run_one(seat: str, worker_dir: Path, script: Path) -> tuple[str, bool, str]:
        env = {**os.environ, "PYTHONUTF8": "1", "SESSION_DIR": str(session_directory.resolve())}
        bash_bin = _resolve_cleanup_bash_executable()
        if bash_bin is None:
            with suppress(OSError):
                write_private_text(
                    worker_dir / "cleanup.log",
                    f"seat: {seat}\nreason: {reason}\nskipped: Git Bash not available on Windows\n",
                )
            return seat, True, "skipped_no_bash"
        argv = [bash_bin, str(script)]
        timed_out, exit_code, output, launch_err = False, None, "", ""
        try:
            proc = await asyncio.create_subprocess_exec(
                *argv,
                cwd=str(worker_dir),
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                env=env,
                start_new_session=(sys.platform != "win32"),
                creationflags=BACKGROUND_PROCESS_FLAGS,
            )
            try:
                async with asyncio.timeout(timeout_seconds):
                    raw_out, _ = await proc.communicate()
                output, exit_code = raw_out.decode("utf-8", errors="replace"), proc.returncode
            except TimeoutError:
                timed_out = True
                await terminate_process_tree(proc, timeout=1.0)
                exit_code = proc.returncode
            finally:
                if proc.returncode is None:
                    await terminate_process_tree(proc, timeout=1.0)
        except OSError as exc:
            launch_err = str(exc)

        with suppress(OSError):
            write_private_text(
                worker_dir / "cleanup.log",
                f"seat: {seat}\nreason: {reason}\ntimed_out: {timed_out}\nexit_code: {exit_code}\n"
                + (f"launch_error: {launch_err}\n" if launch_err else "")
                + f"--- output ---\n{output.rstrip()}\n",
            )
        if launch_err:
            return seat, False, f"launch_error: {launch_err}"
        if timed_out:
            return seat, False, f"timed_out after {timeout_seconds:.0f}s"
        return seat, exit_code == 0, f"exit_{exit_code}"

    try:
        outcomes: list[tuple[str, bool, str]] = (
            list(await asyncio.gather(*(_run_one(*item) for item in scripts))) if scripts else []
        )
        reaped = await asyncio.to_thread(
            _reap_local_eval_processes,
            session_directory,
            workers_root,
            trust_pid_files=True,
        )
        if reaped:
            with suppress(OSError):
                write_private_text(
                    session_directory.resolve()
                    / WorkflowConfig.RUNTIME_DIR_NAME
                    / EVAL_DIR_NAME
                    / "cleanup_reap.log",
                    f"reason: {reason}\nreaped_pids: {', '.join(str(p) for p in reaped)}\n",
                )
            outcomes.append(("local_process_reap", True, f"reaped_{len(reaped)}"))
        return outcomes
    finally:
        revoke_eval_cleanup_trust(session_directory)


def _logical_seat_name(seat_name: str) -> str:
    """Map generational seat names (e.g. `experimenter-1-2`) to their logical seat (`experimenter-1`)."""
    cleaned = seat_name.strip()
    if not cleaned:
        return "experimenter-1"
    role_prefix, seat_num, _ = parse_member_seat_and_generation(cleaned)
    return f"{role_prefix}-{seat_num}" if (role_prefix and seat_num >= 1) else cleaned


def _fallback_metric_meta(
    condition: str,
    metric: str,
    target_metrics: Sequence[Any],
    landmarks: Sequence[Any],
) -> tuple[Literal["higher", "lower"], str]:
    """Read declared direction/unit from `target_metrics` or `reference_landmarks` when omitted on legacy records."""
    cond_low = condition.strip().lower()
    metric_low = metric.strip().lower()
    direction: Literal["higher", "lower"] | None = None
    unit = ""
    for source in (target_metrics, landmarks):
        for exact_cond in (True, False):
            for entry in source:
                if entry.metric.strip().lower() != metric_low:
                    continue
                if exact_cond and entry.condition.strip().lower() != cond_low:
                    continue
                if direction is None and entry.direction in ("higher", "lower"):
                    direction = entry.direction
                if not unit and entry.unit.strip():
                    unit = entry.unit.strip()
    return (direction or "higher"), (unit or "score")


def _resolve_done_paths(worker_root: Path, raw_paths: Sequence[str] | None) -> tuple[Path, ...]:
    resolved: list[Path] = []
    for raw in raw_paths or ():
        if isinstance(raw, str) and (stripped := raw.strip()):
            cand = Path(stripped).expanduser()
            resolved.append(
                cand.resolve() if cand.is_absolute() else (worker_root / cand).resolve()
            )
    return tuple(dict.fromkeys(resolved))


def _resolve_private_hidden_paths(raw_paths: Sequence[str], private_root: Path) -> list[str]:
    cleaned: list[str] = []
    for raw in raw_paths:
        if not (text := raw.strip()):
            continue
        cand = Path(text).expanduser()
        if cand.is_absolute():
            resolved = cand.resolve()
        else:
            parts = [
                part
                for part in posixpath.normpath(text.replace("\\", "/")).split("/")
                if part and part != "."
            ]
            low = [part.lower() for part in parts]
            if len(low) >= 2 and low[0] == "runtime" and low[1] == "private_eval":
                resolved = (
                    private_root / (Path(*parts[2:]) if len(parts) > 2 else Path("."))
                ).resolve()
            elif low and low[0] == "private_eval":
                resolved = (
                    private_root / (Path(*parts[1:]) if len(parts) > 1 else Path("."))
                ).resolve()
            else:
                resolved = (private_root / cand).resolve()
        if not resolved.is_relative_to(private_root):
            raise ValueError(f"`hidden_detail_paths` entry {raw!r} must lie in `{private_root}`.")
        cleaned.append(str(resolved))
    return cleaned


def _path_sentinel_sig_or_none(path: Path) -> tuple[int, int, int] | None:
    with suppress(OSError):
        st = path.stat()
        return (st.st_ino, st.st_mtime_ns, st.st_size)
    return None


def _is_pid_alive(pid: int) -> bool:
    if pid <= 1:
        return False
    try:
        return psutil.Process(pid).status() != psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        return False
    except psutil.Error:
        return True


def _done_path_triggered(path: Path, initial_sig: tuple[int, int, int] | None) -> str | None:
    current_sig = _path_sentinel_sig_or_none(path)
    if current_sig is None:
        return None
    if initial_sig is None:
        return f"Watched completion sentinel appeared: {path}."
    init_ino, init_mtime_ns, init_size = initial_sig
    cur_ino, cur_mtime_ns, cur_size = current_sig
    if init_ino and cur_ino and cur_ino != init_ino:
        return f"Watched completion sentinel replaced: {path}."
    if cur_mtime_ns > init_mtime_ns or cur_size != init_size:
        return f"Watched completion sentinel updated: {path}."
    return None


def _check_timer_watch_triggered(timer: _CheckinTimer) -> str | None:
    for pid in timer.watch_pids:
        if pid > 1 and not _is_pid_alive(pid):
            return f"Watched background process PID {pid} exited."
    for path, initial_sig in timer.watch_done_paths:
        if (reason := _done_path_triggered(path, initial_sig)) is not None:
            return reason
    return None


def _cleanup_done_marker_path(session_directory: Path) -> Path:
    return (
        session_directory.resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / EVAL_DIR_NAME
        / _CLEANUP_DONE_MARKER_NAME
    )


def _eval_cleanup_grant_path(session_directory: Path) -> Path:
    resolved = str(session_directory.expanduser().resolve())
    digest = hashlib.sha256(resolved.encode("utf-8")).hexdigest()[:32]
    return user_state_dir() / _EVAL_CLEANUP_GRANTS_DIR_NAME / f"{digest}.grant"


def _ancestor_pids(pid: int) -> set[int]:
    protected = {pid}
    with suppress(psutil.Error, OSError):
        proc = psutil.Process(pid)
        while (parent := proc.parent()) is not None and parent.pid not in protected:
            protected.add(parent.pid)
            proc = parent
    return protected


def _persist_watched_pids(worker_dir: Path, pids: Sequence[int]) -> None:
    records: list[dict[str, object]] = []
    for pid in dict.fromkeys(pids):
        if pid <= 1:
            continue
        with suppress(psutil.Error, OSError):
            proc = psutil.Process(pid)
            if proc.status() == psutil.STATUS_ZOMBIE:
                continue
            pgid = os.getpgid(pid) if sys.platform != "win32" else None
            records.append(
                {
                    "pid": pid,
                    "create_time": float(proc.create_time()),
                    "pgid": pgid,
                }
            )
    target = worker_dir / _WATCHED_PIDS_FILENAME
    if not records:
        with suppress(OSError):
            target.unlink(missing_ok=True)
        return
    with suppress(OSError):
        worker_dir.mkdir(parents=True, exist_ok=True)
        write_private_text(target, json.dumps({"pids": records}, ensure_ascii=False) + "\n")


def _parse_pid_file_entries(pid_file: Path) -> list[tuple[int, float | None]]:
    """Parse `(pid, optional_create_time)` entries from plain-integer or JSON `.pid` files."""
    raw = pid_file.read_text(encoding="utf-8", errors="ignore").strip()
    if not raw:
        return []
    if raw.startswith(("{", "[")):
        with suppress(ValueError):
            parsed = json.loads(raw)
            rows = parsed if isinstance(parsed, list) else [parsed]
            entries: list[tuple[int, float | None]] = []
            for row in rows:
                if not isinstance(row, Mapping):
                    continue
                raw_pid = row.get("pid")
                if isinstance(raw_pid, int) and not isinstance(raw_pid, bool) and raw_pid > 1:
                    raw_ct = row.get("create_time", row.get("process_created_at"))
                    ct = (
                        float(raw_ct)
                        if isinstance(raw_ct, int | float) and not isinstance(raw_ct, bool)
                        else None
                    )
                    entries.append((raw_pid, ct))
            if entries:
                return entries
    entries = []
    for line in raw.splitlines():
        tokens = line.split()
        if not tokens:
            continue
        if len(tokens) == 2 and tokens[0].isdigit():
            pid = int(tokens[0])
            if pid > 1:
                parsed_ct: float | None = None
                with suppress(ValueError):
                    cand = float(tokens[1])
                    if math.isfinite(cand) and cand >= 1_000_000_000.0:
                        parsed_ct = cand
                if parsed_ct is not None:
                    entries.append((pid, parsed_ct))
                    continue
        for tok in tokens:
            if tok.isdigit() and (pid := int(tok)) > 1:
                entries.append((pid, None))
    return entries


def _is_verified_session_eval_process(
    proc: psutil.Process,
    *,
    session_root: Path,
    scoped_roots: tuple[Path, ...],
    expected_create_time: float | None,
    pid_file_mtime: float | None,
) -> bool:
    """Verify `proc` belongs to `session_root` so recycled sibling-session PIDs are never killed."""
    try:
        actual_ct = process_create_time(proc)
    except psutil.Error:
        return False
    if expected_create_time is not None:
        if abs(actual_ct - expected_create_time) > 1.0:
            return False
    elif pid_file_mtime is not None and actual_ct > pid_file_mtime + 2.0:
        # Process started strictly after the `.pid` file was written -> recycled PID.
        return False

    env_session_match: bool | None = None
    with suppress(psutil.Error):
        proc_env = proc.environ()
        tagged = proc_env.get("FORERSI_EVAL_SESSION", "").strip()
        if tagged:
            if tagged in {session_root.name, str(session_root)}:
                env_session_match = True
            else:
                return False

    if expected_create_time is not None or env_session_match is True:
        return True

    with suppress(psutil.Error, OSError, ValueError):
        raw_cwd = proc.cwd()
        if raw_cwd:
            cwd_path = Path(raw_cwd).resolve()
            if cwd_path.is_relative_to(session_root) or any(
                cwd_path.is_relative_to(root) for root in scoped_roots
            ):
                return True

    session_markers = (str(session_root), *(str(root) for root in scoped_roots))
    with suppress(psutil.Error):
        cmdline = proc.cmdline()
        if any(marker in arg for arg in cmdline for marker in session_markers):
            return True

    return False


def _resolve_cleanup_bash_executable() -> str | None:
    """Resolve a non-WSL `bash` executable (`Git Bash` on Windows, skipping `System32\\bash.exe`)."""
    if sys.platform != "win32":
        return shutil.which("bash") or "/bin/bash"

    def _is_wsl_stub(candidate: str) -> bool:
        norm = candidate.replace("/", "\\").lower()
        return "\\system32\\bash.exe" in norm or "\\sysnative\\bash.exe" in norm

    if (found := shutil.which("bash")) and not _is_wsl_stub(found):
        return found

    candidates: list[Path] = []
    if git_exe := shutil.which("git"):
        git_root = Path(git_exe).resolve().parent.parent
        candidates.extend((git_root / "bin" / "bash.exe", git_root / "usr" / "bin" / "bash.exe"))
    for env_key in ("PROGRAMFILES", "ProgramFiles", "PROGRAMW6432", "PROGRAMFILES(X86)"):
        if root := os.environ.get(env_key, "").strip():
            base = Path(root) / "Git"
            candidates.extend((base / "bin" / "bash.exe", base / "usr" / "bin" / "bash.exe"))
    if local_app_data := os.environ.get("LOCALAPPDATA", "").strip():
        base = Path(local_app_data) / "Programs" / "Git"
        candidates.extend((base / "bin" / "bash.exe", base / "usr" / "bin" / "bash.exe"))
    for path in candidates:
        if path.is_file():
            return str(path)
    return None


def _reap_local_eval_processes(
    session_directory: Path,
    workers_root: Path,
    *,
    trust_pid_files: bool = True,
) -> list[int]:
    session_root = session_directory.resolve()
    workspaces_root = (session_root / WorkflowConfig.WORKSPACES_DIR_NAME).resolve()
    explorations_root = (session_root / "explorations").resolve()
    scoped_roots = tuple(
        p for p in (workers_root, workspaces_root, explorations_root) if p.is_dir()
    )
    protected_pids = _ancestor_pids(os.getpid())
    protected_pgids: set[int] = set()
    if sys.platform != "win32":
        for p in protected_pids:
            with suppress(OSError):
                protected_pgids.add(os.getpgid(p))
        with suppress(OSError):
            protected_pgids.add(os.getpgrp())
    matched: dict[int, psutil.Process] = {}
    tracked_pgids: set[int] = set()

    if workers_root.is_dir():
        for watched_file in workers_root.glob(f"*/{_WATCHED_PIDS_FILENAME}"):
            if watched_file.is_symlink() or not watched_file.is_file():
                continue
            with suppress(OSError, ValueError, json.JSONDecodeError):
                payload = json.loads(watched_file.read_text(encoding="utf-8"))
                for entry in payload.get("pids", ()) if isinstance(payload, dict) else ():
                    if not isinstance(entry, Mapping):
                        continue
                    raw_pid = entry.get("pid")
                    raw_ct = entry.get("create_time")
                    raw_pgid = entry.get("pgid")
                    if not isinstance(raw_pid, int) or raw_pid <= 1 or raw_pid in protected_pids:
                        continue
                    with suppress(psutil.Error):
                        proc = psutil.Process(raw_pid)
                        if (
                            isinstance(raw_ct, (int, float))
                            and abs(float(proc.create_time()) - float(raw_ct)) > 2.0
                        ):
                            continue
                        matched[raw_pid] = proc
                        if (
                            sys.platform != "win32"
                            and isinstance(raw_pgid, int)
                            and raw_pgid > 1
                            and raw_pgid not in protected_pgids
                        ):
                            tracked_pgids.add(raw_pgid)
            with suppress(OSError):
                watched_file.unlink(missing_ok=True)

    if trust_pid_files and workers_root.is_dir():
        for pid_file in workers_root.glob("*/*.pid"):
            if pid_file.is_symlink() or not pid_file.is_file():
                continue
            with suppress(OSError, ValueError):
                pid_file_mtime = pid_file.stat().st_mtime
                for pid, expected_ct in _parse_pid_file_entries(pid_file):
                    if pid <= 1 or pid in protected_pids or pid in matched:
                        continue
                    with suppress(psutil.Error):
                        proc = psutil.Process(pid)
                        if _is_verified_session_eval_process(
                            proc,
                            session_root=session_root,
                            scoped_roots=scoped_roots,
                            expected_create_time=expected_ct,
                            pid_file_mtime=pid_file_mtime,
                        ):
                            matched[pid] = proc
    if scoped_roots:
        for proc in psutil.process_iter(["pid", "cwd"]):
            pid = proc.pid
            if pid <= 1 or pid in protected_pids or pid in matched:
                continue
            raw_cwd = proc.info.get("cwd")
            if isinstance(raw_cwd, str) and raw_cwd:
                with suppress(OSError, ValueError):
                    cwd_path = Path(raw_cwd).resolve()
                    if any(cwd_path.is_relative_to(root) for root in scoped_roots):
                        matched[pid] = proc

    if not matched and not tracked_pgids:
        return []

    to_terminate: dict[int, psutil.Process] = {}
    for pid, proc in matched.items():
        with suppress(psutil.Error):
            for child in proc.children(recursive=True):
                if child.pid not in protected_pids:
                    to_terminate[child.pid] = child
        to_terminate[pid] = proc

    reaped_pids = sorted(to_terminate)
    signaled_pgids: set[int] = set()
    if sys.platform != "win32":
        candidate_pgids = set(tracked_pgids)
        for pid in reaped_pids:
            with suppress(OSError):
                pgid = os.getpgid(pid)
                if pgid > 1 and pgid not in protected_pgids:
                    candidate_pgids.add(pgid)
        for pgid in candidate_pgids:
            with suppress(OSError):
                os.killpg(pgid, signal.SIGTERM)
                signaled_pgids.add(pgid)
    for proc in to_terminate.values():
        with suppress(psutil.Error):
            proc.terminate()

    _, alive = psutil.wait_procs(list(to_terminate.values()), timeout=2.0)
    if alive:
        if sys.platform != "win32":
            for pgid in signaled_pgids:
                with suppress(OSError):
                    os.killpg(pgid, signal.SIGKILL)
        for proc in alive:
            with suppress(psutil.Error):
                proc.kill()
        psutil.wait_procs(alive, timeout=1.0)
    return reaped_pids
