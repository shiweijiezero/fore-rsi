# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Lightweight in-memory per-turn activity slice tracker for `runtime/activity.jsonl` and live UI.

`TurnActiveWorkTracker` brackets active LLM turn attempts on the session clock and splits
in-memory activity slices whenever bound node IDs change mid-turn, emitting completed slices to
append-only `runtime/activity.jsonl` with zero SQLite write locks.
"""

from __future__ import annotations

import ctypes
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow

__all__ = ["TurnActiveWorkTracker"]


@dataclass
class TurnActiveWorkTracker:
    """Own lightweight in-memory turn timing slices for live member state and `activity.jsonl`."""

    attempt_active: bool = False
    attempt_started_clock: float = 0.0
    attempt_started_monotonic: float = 0.0
    started_before_clock: bool = False
    activity_slice_start: float = 0.0
    activity_slice_ids: tuple[str, ...] = ()
    completed_activity_slices: list[tuple[tuple[str, ...], float, float, float]] = field(
        default_factory=list
    )

    def drain_activity_slices(self) -> tuple[tuple[tuple[str, ...], float, float, float], ...]:
        """Return and clear `(node_ids, start_clock, end_clock, pre_clock_seconds)` slices."""
        drained = tuple(self.completed_activity_slices)
        self.completed_activity_slices.clear()
        return drained

    def begin_attempt(
        self,
        workflow: BaseWorkflow,
        initial_raw_ids: Sequence[str],
    ) -> None:
        """Open lightweight in-memory activity timing at the start of one LLM turn attempt."""
        now = workflow.sample_active_work_clock()
        clean_initial = tuple(dict.fromkeys(node_id for node_id in initial_raw_ids if node_id))
        self.attempt_active = True
        self.attempt_started_clock = now
        self.attempt_started_monotonic = _sample_suspend_free_monotonic()
        self.started_before_clock = not workflow.is_active_work_clock_running()
        self.activity_slice_start = now
        self.activity_slice_ids = clean_initial
        self.completed_activity_slices.clear()

    def sync_bindings(
        self,
        workflow: BaseWorkflow,
        new_raw_ids: Sequence[str],
    ) -> None:
        """Split the in-memory activity slice whenever bound node IDs change mid-turn."""
        if not self.attempt_active:
            return
        new_ids = tuple(dict.fromkeys(node_id for node_id in new_raw_ids if node_id))
        if new_ids == self.activity_slice_ids:
            return
        now = workflow.sample_active_work_clock()
        if not self.activity_slice_ids and new_ids:
            self.activity_slice_ids = new_ids
            return
        slice_pre_clock = 0.0
        if self.started_before_clock and self.activity_slice_start == 0.0:
            wall_elapsed = max(
                0.0, _sample_suspend_free_monotonic() - self.attempt_started_monotonic
            )
            clock_elapsed = max(0.0, now - self.attempt_started_clock)
            slice_pre_clock = max(0.0, wall_elapsed - clock_elapsed)
            self.started_before_clock = False
        if now > self.activity_slice_start or slice_pre_clock > 0.0:
            self.completed_activity_slices.append(
                (self.activity_slice_ids, self.activity_slice_start, now, slice_pre_clock)
            )
        self.activity_slice_start = now
        self.activity_slice_ids = new_ids

    def end_attempt(
        self,
        workflow: BaseWorkflow,
        current_raw_ids: Sequence[str],
    ) -> tuple[float, float]:
        """Close the active turn attempt and return `(started_clock, ended_clock)`."""
        self.sync_bindings(workflow, current_raw_ids)
        now = workflow.sample_active_work_clock()
        pre_clock_seconds = 0.0
        if self.started_before_clock and self.attempt_started_clock == 0.0:
            wall_elapsed = max(
                0.0, _sample_suspend_free_monotonic() - self.attempt_started_monotonic
            )
            clock_elapsed = max(0.0, now - self.attempt_started_clock)
            pre_clock_seconds = max(0.0, wall_elapsed - clock_elapsed)
        if now > self.activity_slice_start or pre_clock_seconds > 0.0:
            self.completed_activity_slices.append(
                (self.activity_slice_ids, self.activity_slice_start, now, pre_clock_seconds)
            )
        started_clock = self.attempt_started_clock
        self.attempt_active = False
        self.started_before_clock = False
        return started_clock, now


def _sample_suspend_free_monotonic() -> float:
    """Sample a monotonic clock in seconds that excludes host sleep/hibernate time."""
    if sys.platform == "win32":
        ticks = ctypes.c_uint64(0)
        try:
            if ctypes.windll.kernel32.QueryUnbiasedInterruptTime(ctypes.byref(ticks)):
                return float(ticks.value) / 10_000_000.0
        except (AttributeError, OSError):
            pass
    return time.monotonic()
