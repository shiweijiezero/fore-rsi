# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Structured per-member turn and node-segment activity ledger (`runtime/activity.jsonl`).

`BaseAgent` and `BaseWorkflow` are the sole writers of `<session>/runtime/activity.jsonl`,
recording exact `[start_seconds, end_seconds]` intervals on the pause-excluded session active
clock whenever an LLM turn attempt or mid-turn node binding segment closes. Attached sidecars
(`sidecar-watchdog`, `sidecar-checker`) write directly to their parent session's ledger on the
parent's active clock so `reporting.activity_lanes` never parses `workflow.log` prose or
private harness transcript files.
"""

from __future__ import annotations

import json
import math
import os
import threading
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from loguru import logger

from forersi.config import WorkflowConfig
from forersi.utils.paths import exclusive_file_lock, write_private_bytes
from forersi.workflow_runtimes.monitoring.active_work import interval_union_seconds
from forersi.workflow_runtimes.types import VALID_ROLE_ACTIVITY_KINDS, RoleActivityKind

ACTIVITY_LOG_FILENAME = "activity.jsonl"
_MAX_ACTIVITY_LOG_BYTES = 16 * 1024 * 1024
_COMPACTED_ACTIVITY_LOG_BYTES = 8 * 1024 * 1024
_ACTIVITY_APPEND_LOCK = threading.Lock()
_SPOT_CHECK_STEP_NAMES: frozenset[str] = frozenset({"spot_check_node", "spot_check"})

__all__ = [
    "ACTIVITY_LOG_FILENAME",
    "ActivityRecord",
    "append_activity_record",
    "normalize_role_activity_kind",
    "read_activity_records",
    "summarize_checker_review_durations",
    "summarize_node_active_work_seconds",
]


@dataclass(frozen=True, slots=True)
class ActivityRecord:
    """One runtime-recorded active interval for `(workgroup, agent)` on the session active clock."""

    workgroup: str
    agent: str
    role: str
    kind: RoleActivityKind
    step: str
    node_ids: tuple[str, ...]
    start_seconds: float
    end_seconds: float
    is_intervention: bool = False
    pre_clock_seconds: float = 0.0


def normalize_role_activity_kind(
    raw: object, *, default: RoleActivityKind = "working"
) -> RoleActivityKind:
    """Validate `raw` against `VALID_ROLE_ACTIVITY_KINDS`, falling back to `default`."""
    if isinstance(raw, str) and raw in VALID_ROLE_ACTIVITY_KINDS:
        return cast("RoleActivityKind", raw)
    return default


def _compact_activity_log(target: Path, file_size: int) -> None:
    """Keep the newest newline-aligned tail when `activity.jsonl` exceeds `_MAX_ACTIVITY_LOG_BYTES`."""
    keep_bytes = min(file_size, _COMPACTED_ACTIVITY_LOG_BYTES)
    offset = max(0, file_size - keep_bytes)
    with target.open("rb") as stream:
        stream.seek(offset)
        tail = stream.read()
    if offset > 0:
        nl_idx = tail.find(b"\n")
        if nl_idx == -1:
            return
        tail = tail[nl_idx + 1 :]
    if tail:
        write_private_bytes(target, tail)


def append_activity_record(runtime_directory: Path, record: ActivityRecord) -> None:
    """Append one structured `ActivityRecord` line to `<runtime_directory>/activity.jsonl`."""
    pre_clock = (
        max(0.0, float(record.pre_clock_seconds))
        if math.isfinite(float(record.pre_clock_seconds))
        else 0.0
    )
    if record.end_seconds <= record.start_seconds and pre_clock <= 0.0:
        return
    payload: dict[str, object] = {
        "workgroup": record.workgroup,
        "agent": record.agent,
        "role": record.role,
        "kind": record.kind,
        "step": record.step,
        "node_ids": list(record.node_ids),
        "start_seconds": round(float(record.start_seconds), 3),
        "end_seconds": round(float(record.end_seconds), 3),
    }
    if record.is_intervention:
        payload["is_intervention"] = True
    if pre_clock > 0.0:
        payload["pre_clock_seconds"] = round(pre_clock, 3)
    encoded = (
        json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n"
    ).encode("utf-8")

    target = runtime_directory / ACTIVITY_LOG_FILENAME
    lock_path = runtime_directory / f".{ACTIVITY_LOG_FILENAME}.lock"
    with _ACTIVITY_APPEND_LOCK:
        try:
            runtime_directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            with exclusive_file_lock(lock_path, timeout_seconds=10.0):
                flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_BINARY", 0)
                fd = os.open(target, flags, 0o600)
                file_size = 0
                try:
                    view = memoryview(encoded)
                    written = 0
                    while written < len(view):
                        chunk_written = os.write(fd, view[written:])
                        if chunk_written <= 0:
                            raise OSError("Short write (0 bytes) while appending activity record")
                        written += chunk_written
                    file_size = os.fstat(fd).st_size
                finally:
                    os.close(fd)
                if file_size > _MAX_ACTIVITY_LOG_BYTES:
                    _compact_activity_log(target, file_size)
        except (OSError, TimeoutError) as error:
            logger.warning("Failed to append activity record to {}: {}", target, error)


def read_activity_records(session_directory: Path) -> tuple[ActivityRecord, ...]:
    """Read structured `ActivityRecord` rows from `<session_directory>/runtime/activity.jsonl`."""
    path = session_directory / WorkflowConfig.RUNTIME_DIR_NAME / ACTIVITY_LOG_FILENAME
    if not path.is_file():
        return ()
    records: list[ActivityRecord] = []
    try:
        with path.open("r", encoding="utf-8", errors="replace") as stream:
            for raw_line in stream:
                stripped = raw_line.strip()
                if not stripped:
                    continue
                try:
                    obj = json.loads(stripped)
                except ValueError:
                    continue
                if not isinstance(obj, dict):
                    continue
                workgroup = str(obj.get("workgroup") or "").strip()
                agent = str(obj.get("agent") or "").strip()
                role = str(obj.get("role") or "").strip()
                start_raw = obj.get("start_seconds")
                end_raw = obj.get("end_seconds")
                if (
                    not workgroup
                    or not agent
                    or not isinstance(start_raw, int | float)
                    or not isinstance(end_raw, int | float)
                ):
                    continue
                start_s = max(0.0, float(start_raw))
                end_s = float(end_raw)
                pre_raw = obj.get("pre_clock_seconds", 0.0)
                pre_clock_s = (
                    max(0.0, float(pre_raw))
                    if isinstance(pre_raw, int | float) and math.isfinite(float(pre_raw))
                    else 0.0
                )
                if end_s <= start_s and pre_clock_s <= 0.0:
                    continue
                raw_nodes = obj.get("node_ids")
                node_ids = (
                    tuple(
                        str(nid).strip().lstrip("#")
                        for nid in raw_nodes
                        if isinstance(nid, str | int) and str(nid).strip()
                    )
                    if isinstance(raw_nodes, list)
                    else ()
                )
                records.append(
                    ActivityRecord(
                        workgroup=workgroup,
                        agent=agent,
                        role=role or agent,
                        kind=normalize_role_activity_kind(obj.get("kind")),
                        step=str(obj.get("step") or ""),
                        node_ids=node_ids,
                        start_seconds=start_s,
                        end_seconds=end_s,
                        is_intervention=bool(obj.get("is_intervention", False)),
                        pre_clock_seconds=pre_clock_s,
                    )
                )
    except OSError:
        return ()
    return tuple(records)


def _logical_seat_key(workgroup: str, agent: str) -> str:
    from forersi.agent_runtimes.usage.transcript_heritage import resolve_logical_seat_identity

    return resolve_logical_seat_identity(workgroup, agent)[1].lower()


def summarize_node_active_work_seconds(
    records: Sequence[ActivityRecord],
    *,
    prenode_watermarks: Mapping[str, float] | None = None,
    include_prenode: bool = True,
) -> dict[str, float]:
    """Compute exact Explorer/working active seconds per `exploration_id` from `activity.jsonl`.

    When `include_prenode=True`, includes unbound pre-node `STUDY` intervals transferred onto the
    next node opened by the same logical seat (using `resolve_logical_seat_identity` and respecting
    `prenode_watermarks` when provided, matching `node_timing.py`), so `prenode_work + bound_work`
    is exact and idempotent across repeated flushes. Pass `include_prenode=False` for pure
    post-`open_node` active work (e.g. `sidecar-checker` `spot_check`).
    """
    single_intervals: dict[str, list[tuple[float, float]]] = defaultdict(list)
    extra_credit: dict[str, float] = defaultdict(float)
    pending_prenode: dict[str, list[tuple[float, float, float]]] = defaultdict(list)
    claimed_prenode_nodes: set[str] = set()
    watermarks: dict[str, float] = {}
    if include_prenode and prenode_watermarks:
        for raw_key, raw_wm in prenode_watermarks.items():
            if isinstance(raw_key, str) and raw_key.strip() and raw_wm > 0.0:
                if "/" in raw_key:
                    wg, ag = raw_key.split("/", 1)
                    sk = _logical_seat_key(wg, ag)
                else:
                    sk = _logical_seat_key("explorers", raw_key)
                watermarks[sk] = max(watermarks.get(sk, 0.0), float(raw_wm))

    for rec in records:
        if rec.kind not in ("working", "supervising"):
            continue
        span = max(0.0, rec.end_seconds - rec.start_seconds)
        pre = max(0.0, rec.pre_clock_seconds)
        if span <= 0.0 and pre <= 0.0:
            continue
        if not rec.node_ids:
            if include_prenode:
                seat_key = _logical_seat_key(rec.workgroup, rec.agent)
                pending_prenode[seat_key].append((rec.start_seconds, rec.end_seconds, pre))
            continue
        if len(rec.node_ids) == 1:
            nid = rec.node_ids[0]
            if include_prenode and nid not in claimed_prenode_nodes:
                seat_key = _logical_seat_key(rec.workgroup, rec.agent)
                if pending_prenode.get(seat_key):
                    claimed_prenode_nodes.add(nid)
                    wm = watermarks.get(seat_key, 0.0)
                    for ps, pe, ppre in pending_prenode.pop(seat_key, ()):
                        if wm > 0.0 and rec.start_seconds > wm:
                            if pe > wm + 1e-3:
                                single_intervals[nid].append((max(ps, wm), pe))
                        elif pe > ps:
                            single_intervals[nid].append((ps, pe))
                        if ppre > 0.0 and (wm <= 0.0 or pe > wm + 1e-3):
                            extra_credit[nid] += ppre
            if span > 0.0:
                single_intervals[nid].append((rec.start_seconds, rec.end_seconds))
            if pre > 0.0:
                extra_credit[nid] += pre
        else:
            if include_prenode:
                pending_prenode.pop(_logical_seat_key(rec.workgroup, rec.agent), None)
            share = (span + pre) / len(rec.node_ids)
            for nid in rec.node_ids:
                extra_credit[nid] += share

    totals: dict[str, float] = {}
    for nid in set(single_intervals) | set(extra_credit):
        total = interval_union_seconds(single_intervals.get(nid, ())) + extra_credit.get(nid, 0.0)
        if total > 0.0:
            totals[nid] = round(total, 3)
    return totals


def summarize_checker_review_durations(
    records: Sequence[ActivityRecord],
) -> tuple[list[float], list[float]]:
    """Extract `(blind_check_durations, spot_check_durations)` in seconds from `activity.jsonl`."""
    blind_durations: list[float] = []
    spot_durations: list[float] = []
    for rec in records:
        if rec.kind != "reviewing" and rec.role.lower() != "checker":
            continue
        dur = max(0.0, rec.end_seconds - rec.start_seconds) + max(0.0, rec.pre_clock_seconds)
        if dur <= 0.0:
            continue
        step_low = rec.step.strip().lower()
        if step_low in _SPOT_CHECK_STEP_NAMES:
            spot_durations.append(round(dur, 1))
        else:
            blind_durations.append(round(dur, 1))
    return blind_durations, spot_durations
