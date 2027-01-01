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

__all__ = [
    "TurnActiveWorkTracker",
    "claim_uncovered_active_work_window",
    "interval_union_seconds",
    "latest_closed_overlap_end",
    "merge_closed_active_work_interval",
    "subtract_active_work_intervals",
]


def merge_closed_active_work_interval(
    intervals: Sequence[tuple[float, float]],
    start: float,
    end: float,
) -> list[tuple[float, float]]:
    """Merge `[start, end]` into sorted non-overlapping 1D closed intervals."""
    lower_bound = round(max(0.0, min(float(start), float(end))), 3)
    upper_bound = round(max(lower_bound, max(float(start), float(end))), 3)
    if upper_bound <= lower_bound:
        return list(intervals)
    merged: list[tuple[float, float]] = []
    inserted = False
    for interval_start, interval_end in intervals:
        if interval_end < lower_bound:
            merged.append((interval_start, interval_end))
        elif interval_start > upper_bound:
            if not inserted:
                merged.append((lower_bound, upper_bound))
                inserted = True
            merged.append((interval_start, interval_end))
        else:
            lower_bound = min(lower_bound, interval_start)
            upper_bound = max(upper_bound, interval_end)
    if not inserted:
        merged.append((lower_bound, upper_bound))
    return merged


def claim_uncovered_active_work_window(
    intervals: Sequence[tuple[float, float]],
    start: float,
    end: float,
    *,
    max_seconds: float | None = None,
) -> tuple[float, list[tuple[float, float]]]:
    """Claim up to `max_seconds` of uncovered 1D time inside `[start, end]` and merge claimed slices."""
    lower_bound = round(max(0.0, float(start)), 3)
    upper_bound = round(max(lower_bound, float(end)), 3)
    budget = (
        upper_bound - lower_bound
        if max_seconds is None
        else max(0.0, min(upper_bound - lower_bound, float(max_seconds)))
    )
    if upper_bound <= lower_bound or budget <= 0.0:
        return 0.0, list(intervals)
    remaining = budget
    claimed = 0.0
    cursor = lower_bound
    claimed_slices: list[tuple[float, float]] = []
    for interval_start, interval_end in intervals:
        if interval_end <= cursor:
            continue
        if interval_start >= upper_bound:
            break
        if interval_start > cursor and remaining > 0.0:
            gap_end = min(upper_bound, interval_start)
            take = min(remaining, gap_end - cursor)
            if take > 0.0:
                claimed_slices.append((cursor, round(cursor + take, 3)))
                claimed += take
                remaining -= take
        cursor = max(cursor, interval_end)
    if cursor < upper_bound and remaining > 0.0:
        take = min(remaining, upper_bound - cursor)
        if take > 0.0:
            claimed_slices.append((cursor, round(cursor + take, 3)))
            claimed += take
    updated = list(intervals)
    for slice_start, slice_end in claimed_slices:
        updated = merge_closed_active_work_interval(updated, slice_start, slice_end)
    return round(claimed, 3), updated


def latest_closed_overlap_end(
    intervals: Sequence[tuple[float, float]],
    start: float,
    *,
    upper_bound: float | None = None,
) -> float | None:
    """Return the latest closed-interval end strictly after `start` (optionally starting `< upper_bound`)."""
    matched = [
        interval_end
        for interval_start, interval_end in intervals
        if interval_end > start and (upper_bound is None or interval_start < upper_bound)
    ]
    return max(matched) if matched else None


def interval_union_seconds(intervals: Sequence[tuple[float, float]]) -> float:
    """Measure exact 1D union length across possibly overlapping `(start, end)` intervals."""
    ordered = sorted((float(s), float(e)) for s, e in intervals if float(e) > float(s))
    if not ordered:
        return 0.0
    total = 0.0
    cur_start, cur_end = ordered[0]
    for s, e in ordered[1:]:
        if s <= cur_end:
            cur_end = max(cur_end, e)
        else:
            total += cur_end - cur_start
            cur_start, cur_end = s, e
    return total + (cur_end - cur_start)


def subtract_active_work_intervals(
    base: Sequence[tuple[float, float]],
    carveouts: Sequence[tuple[float, float]],
) -> list[tuple[float, float]]:
    """Subtract 1D `carveouts` from `base` intervals, dropping sub-microsecond slivers."""
    remaining = list(base)
    for carve_start, carve_end in carveouts:
        if carve_end <= carve_start or not remaining:
            continue
        next_segments: list[tuple[float, float]] = []
        for base_start, base_end in remaining:
            if base_end <= carve_start or base_start >= carve_end:
                next_segments.append((base_start, base_end))
            else:
                if base_start < carve_start:
                    next_segments.append((base_start, carve_start))
                if carve_end < base_end:
                    next_segments.append((carve_end, base_end))
        remaining = next_segments
    return [seg for seg in remaining if seg[1] - seg[0] > 1e-6]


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
