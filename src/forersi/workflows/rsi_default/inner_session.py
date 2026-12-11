# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Zero-LLM inner-session monitor and ground-truth disk context builder for `RsiDefaultWorkflow`.

`InnerSessionMonitor` watches supervised Layer-1 session directories on disk with zero LLM token
spend, waking `Supervisor` immediately on lifecycle state transitions (`overlay_rejected`,
`overlay_rolled_back`, or inner session exit) and on debounced progress (`#0` settlement, settled or
failed inner nodes advancing, inner Watchdog publication, or `next_check_after_seconds` elapsing).
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import asdict, dataclass
from pathlib import Path
from time import monotonic

from forersi.agent_runtimes.saved_transcript import (
    discover_saved_members,
    list_saved_member_transcript_files,
)
from forersi.agent_runtimes.usage import collect_session_usage
from forersi.config import WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.reporting.frontier_brief import FRONTIER_BRIEF_FILENAME
from forersi.workflow_runtimes.exploration_pool import (
    EXPLORATION_DB_FILENAME,
    EXPLORATIONS_DIR_NAME,
    ExplorationPool,
)
from forersi.workflow_runtimes.task import TASK_DIR_NAME, Task
from forersi.workflow_runtimes.watchdog_reports import WatchdogReports
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

__all__ = [
    "InnerSessionMonitor",
    "InnerSessionSnapshot",
    "build_inner_session_context",
    "capture_inner_snapshot",
    "evaluate_wakeup_reasons",
    "resolve_inner_session_target",
    "summarize_inner_agent_conversations",
]

MONITOR_POLL_SECONDS = 0.5


@dataclass(frozen=True, slots=True)
class InnerSessionSnapshot:
    """O(1) deterministic disk status snapshot of one supervised Layer-1 session."""

    session_name: str
    session_directory: str
    exists: bool = False
    state: str = "missing"
    workflow_spec: str | None = None
    stop_reason: str | None = None
    active_workflow_status: str | None = None
    active_workflow_dir: str | None = None
    active_workflow_error: str | None = None
    live_running_agents: int = 0
    baseline_settled: bool = False
    total_items: int = 0
    settled_items: int = 0
    mature_items: int = 0
    failed_attempts: int = 0
    watchdog_reports_count: int = 0

    def to_dict(self) -> dict[str, object]:
        """Convert this snapshot into a JSON-serializable dictionary."""
        return asdict(self)


class InnerSessionMonitor:
    """Zero-token reactive watcher over one or more supervised Layer-1 session directories.

    Wakeup flow:
        capture baseline `InnerSessionSnapshot` per monitored target
            --> loop every `MONITOR_POLL_SECONDS` until deadline or `interrupt_event`:
                +-- `interrupt_event` set                  --> wake (`operator_or_stop_signal`)
                +-- `active_workflow` rolled_back/rejected --> wake (`overlay_*`)
                +-- inner `running` -> terminal/stopped    --> wake (`inner_session_*`)
                +-- `#0` baseline settled                  --> wake (`baseline_settled`)
                +-- new inner Watchdog review published    --> wake (`inner_watchdog_report_published`)
                +-- settled + failed >= `wake_after_events`--> wake (`inner_progress_advanced`)
                +-- monotonic() >= deadline                --> wake (`scheduled_check_window`)
    """

    def __init__(self, output_dir: Path) -> None:
        """Bind default `output_dir` holding sibling/child Layer-1 session directories."""
        self.output_dir = output_dir.resolve()
        self.seen_baseline_settled_sessions: set[str] = set()

    def snapshot(self, session_ref: str | None) -> InnerSessionSnapshot | None:
        """Capture the current `InnerSessionSnapshot` for `session_ref`, or `None` when unset."""
        if not session_ref or not session_ref.strip():
            return None
        name, out_root, _ = resolve_inner_session_target(self.output_dir, session_ref.strip())
        return capture_inner_snapshot(out_root, name)

    async def wait_for_wakeup(
        self,
        session_ref: str | None,
        *,
        extra_session_refs: Sequence[str] = (),
        timeout_seconds: float,
        wake_after_events: int = 1,
        min_routine_interval_seconds: float = 0.0,
        interrupt_event: asyncio.Event | None = None,
        on_poll: object | None = None,
    ) -> tuple[InnerSessionSnapshot | None, list[str]]:
        """Block with zero LLM spend until an urgent fault, debounced progress delta, or `timeout_seconds`."""
        bounded_timeout = max(0.2, float(timeout_seconds))
        event_target = max(1, int(wake_after_events))
        targets: list[str] = []
        for candidate in (session_ref, *extra_session_refs):
            if candidate and candidate.strip() and candidate.strip() not in targets:
                targets.append(candidate.strip())

        baselines: dict[str, InnerSessionSnapshot] = {}
        for ref in targets:
            snap = self.snapshot(ref)
            if snap is not None:
                baselines[ref] = snap
                if snap.baseline_settled:
                    self.seen_baseline_settled_sessions.add(snap.session_directory)

        started_at = monotonic()
        routine_ready_at = started_at + max(
            0.0,
            min(float(min_routine_interval_seconds), bounded_timeout),
        )
        deadline = started_at + bounded_timeout
        while True:
            if callable(on_poll):
                on_poll()
            if interrupt_event is not None and interrupt_event.is_set():
                return self.snapshot(session_ref), ["operator_or_stop_signal"]

            now = monotonic()
            allow_routine = now >= routine_ready_at
            for ref in targets:
                baseline = baselines.get(ref)
                current = self.snapshot(ref)
                if baseline is None or current is None:
                    continue
                reasons = evaluate_wakeup_reasons(
                    baseline,
                    current,
                    event_target=event_target,
                    baseline_already_seen=(
                        current.session_directory in self.seen_baseline_settled_sessions
                    ),
                    allow_routine=allow_routine or now >= deadline,
                )
                if reasons:
                    if "baseline_settled" in reasons:
                        self.seen_baseline_settled_sessions.add(current.session_directory)
                    prefix = (
                        f"[{current.session_name}] "
                        if len(targets) > 1 and ref != session_ref
                        else ""
                    )
                    tagged = [f"{prefix}{r}" if prefix else r for r in reasons]
                    return current, tagged

            if now >= deadline:
                return self.snapshot(session_ref), ["scheduled_check_window"]

            sleep_slice = min(MONITOR_POLL_SECONDS, max(0.05, deadline - now))
            if interrupt_event is not None:
                try:
                    await asyncio.wait_for(interrupt_event.wait(), timeout=sleep_slice)
                    return self.snapshot(session_ref), ["operator_or_stop_signal"]
                except TimeoutError:
                    pass
            else:
                await asyncio.sleep(sleep_slice)


def evaluate_wakeup_reasons(
    baseline: InnerSessionSnapshot,
    current: InnerSessionSnapshot,
    *,
    event_target: int,
    baseline_already_seen: bool = False,
    allow_routine: bool = True,
) -> list[str]:
    """Compare `current` against `baseline`, separating immediate lifecycle faults from progress deltas."""
    reasons: list[str] = []
    if (
        current.active_workflow_status in ("rolled_back", "rejected")
        and current.active_workflow_status != baseline.active_workflow_status
    ):
        reasons.append(f"overlay_{current.active_workflow_status}")

    if baseline.state == "running" and current.state != "running":
        reasons.append(f"inner_session_{current.state}")

    if not allow_routine:
        return reasons

    if not baseline_already_seen and not baseline.baseline_settled and current.baseline_settled:
        reasons.append("baseline_settled")

    if current.watchdog_reports_count > baseline.watchdog_reports_count:
        reasons.append("inner_watchdog_report_published")

    settled_delta = max(0, current.settled_items - baseline.settled_items)
    failed_delta = max(0, current.failed_attempts - baseline.failed_attempts)
    if settled_delta + failed_delta >= event_target:
        reasons.append(f"inner_progress_advanced(settled=+{settled_delta},failed=+{failed_delta})")
    return reasons


def resolve_inner_session_target(
    default_output_dir: Path,
    session_ref: str,
) -> tuple[str, Path, Path]:
    """Resolve `session_ref` (bare name or explicit session directory path) to `(name, out_dir, session_dir)`."""
    cleaned = session_ref.strip()
    if not cleaned or cleaned in {".", ".."}:
        raise ValueError(f"Invalid inner session reference: {session_ref!r}")
    raw_path = Path(cleaned).expanduser()
    if raw_path.is_absolute() or len(raw_path.parts) > 1:
        resolved_session = raw_path.resolve()
        name = resolved_session.name
        if not name or name in {".", ".."}:
            raise ValueError(f"Invalid inner session path: {session_ref!r}")
        return name, resolved_session.parent.resolve(), resolved_session
    out_root = default_output_dir.resolve()
    return cleaned, out_root, WorkflowRunner.session_directory(out_root, cleaned).resolve()


def read_runtime_files(session_dir: Path) -> tuple[dict[str, object], list[dict[str, object]]]:
    """Read `runtime/session.json`, `active_workflow.json`, and `agent_states.json` without mutating disk."""
    runtime_dir = WorkflowRunner.runtime_directory(session_dir)
    session_info: dict[str, object] = {}
    record: dict[str, object] | None = None
    try:
        record = WorkflowRunner.read_workflow_session(session_dir)
    except (OSError, UnicodeError, json.JSONDecodeError, KeyError, TypeError, ValueError):
        raw_rec_file = runtime_dir / WorkflowConfig.SESSION_RECORD_NAME
        if raw_rec_file.is_file():
            with suppress(OSError, UnicodeError, json.JSONDecodeError):
                parsed = json.loads(raw_rec_file.read_text(encoding="utf-8"))
                if isinstance(parsed, dict):
                    record = parsed
    if record is not None:
        session_info["state"] = record.get("state")
        session_info["workflow_spec"] = record.get("workflow_spec")
        if record.get("stop_reason"):
            session_info["stop_reason"] = record.get("stop_reason")

    active_wf_file = runtime_dir / "active_workflow.json"
    if active_wf_file.is_file():
        with suppress(OSError, UnicodeError, json.JSONDecodeError):
            parsed_wf = json.loads(active_wf_file.read_text(encoding="utf-8"))
            if isinstance(parsed_wf, dict):
                session_info["active_workflow"] = parsed_wf

    live_agents: list[dict[str, object]] = []
    states_file = runtime_dir / "agent_states.json"
    if states_file.is_file():
        with suppress(OSError, UnicodeError, json.JSONDecodeError):
            payload = json.loads(states_file.read_text(encoding="utf-8"))
            members = payload.get("members") if isinstance(payload, dict) else None
            if isinstance(members, list):
                for row in members:
                    if not isinstance(row, dict):
                        continue
                    wg = str(row.get("workgroup") or "").strip()
                    ag = str(row.get("agent") or "").strip()
                    if wg and ag:
                        live_agents.append(
                            {
                                "member": f"{wg}/{ag}",
                                "role": row.get("role"),
                                "state": row.get("state"),
                                "step": row.get("step"),
                                "item_ids": row.get("item_ids") or [],
                                "model": row.get("model"),
                                "transcript_path": row.get("transcript_path"),
                            }
                        )
    return session_info, live_agents


def capture_inner_snapshot(output_dir: Path, session_ref: str) -> InnerSessionSnapshot:
    """Read deterministic disk-level status, overlay state, and `ExplorationPool` counters in O(1)."""
    session_name, _, session_dir = resolve_inner_session_target(output_dir, session_ref)
    if not session_dir.is_dir():
        return InnerSessionSnapshot(
            session_name=session_name,
            session_directory=str(session_dir),
            exists=False,
        )

    session_info, live_agents = read_runtime_files(session_dir)
    state = str(session_info.get("state") or "unknown")
    wf_spec = str(session_info["workflow_spec"]) if session_info.get("workflow_spec") else None
    stop_reason = str(session_info["stop_reason"]) if session_info.get("stop_reason") else None

    active_wf = session_info.get("active_workflow")
    aw_status = (
        str(active_wf.get("status"))
        if isinstance(active_wf, dict) and active_wf.get("status")
        else None
    )
    aw_dir = (
        str(active_wf.get("workflow_dir"))
        if isinstance(active_wf, dict) and active_wf.get("workflow_dir")
        else None
    )
    aw_err = (
        str(active_wf.get("error"))
        if isinstance(active_wf, dict) and active_wf.get("error")
        else None
    )
    running_agents = sum(1 for row in live_agents if row.get("state") in ("running", "queued"))

    total_items = 0
    settled_items = 0
    mature_items = 0
    failed_attempts = 0
    baseline_settled = False
    db_path = session_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
    if db_path.is_file():
        with suppress(Exception):
            pool = ExplorationPool(session_dir, read_only=True)
            items = pool.list()
            total_items = len(items)
            for item in items:
                eid = item.exploration_id or ""
                if eid == BASELINE_ID and item.status in ("mature", "retired"):
                    baseline_settled = True
                if item.status == "mature":
                    mature_items += 1
                    if eid != BASELINE_ID:
                        settled_items += 1
                elif item.status in ("retired", "rejected"):
                    settled_items += 1
                if eid:
                    failed_attempts += pool.archived_attempt_count(eid, name=item.name)

    wd_count = len(WatchdogReports(session_dir).published_names())
    return InnerSessionSnapshot(
        session_name=session_name,
        session_directory=str(session_dir),
        exists=True,
        state=state,
        workflow_spec=wf_spec,
        stop_reason=stop_reason,
        active_workflow_status=aw_status,
        active_workflow_dir=aw_dir,
        active_workflow_error=aw_err,
        live_running_agents=running_agents,
        baseline_settled=baseline_settled,
        total_items=total_items,
        settled_items=settled_items,
        mature_items=mature_items,
        failed_attempts=failed_attempts,
        watchdog_reports_count=wd_count,
    )


def summarize_inner_agent_conversations(session_dir: Path) -> list[dict[str, object]]:
    """List per-member conversation JSONL paths on disk across all agent harnesses (`pi`, `codex`, `claude`, `agy`)."""
    rows: list[dict[str, object]] = []
    for wg, ag in sorted(discover_saved_members(session_dir)):
        transcripts = list_saved_member_transcript_files(session_dir, wg, ag)
        if not transcripts:
            continue
        ordered_paths = [str(p) for p in transcripts]
        rows.append(
            {
                "member": f"{wg}/{ag}",
                "conversation_count": len(ordered_paths),
                "latest_transcript_path": ordered_paths[-1],
                "recent_transcript_paths": ordered_paths[-3:],
            }
        )
    return rows


def build_inner_session_context(
    default_output_dir: Path,
    session_ref: str | None,
) -> dict[str, object] | None:
    """Return objective ground-truth file paths, metric catalog, usage, and transcript paths for `session_ref`."""
    if not session_ref or not session_ref.strip():
        return None
    with suppress(Exception):
        _, _, session_dir = resolve_inner_session_target(default_output_dir, session_ref.strip())
        if not session_dir.is_dir():
            return None
        _, live_agents = read_runtime_files(session_dir)
        db_path = session_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
        items = []
        metric_progress = []
        if db_path.is_file():
            inner_pool = ExplorationPool(session_dir, read_only=True)
            items = inner_pool.list()
            metric_progress = inner_pool.comparison_catalog()
        usage = collect_session_usage(session_dir, items=items)
        active_secs = usage.active_seconds or 0.0
        configured_units = 0
        if (session_dir / WorkflowConfig.RUNTIME_DIR_NAME / TASK_DIR_NAME).is_dir():
            with suppress(Exception):
                saved_task = Task(session_dir, auto_start_clock=False)
                if (cur_rev := saved_task.current_task) is not None:
                    configured_units = len(
                        cur_rev.task_submission.constraints.resources.experiment_resources.units
                    )
        unit_utilization = (
            round(min(1.0, usage.experiment_unit_seconds / (active_secs * configured_units)), 3)
            if active_secs >= 1.0 and configured_units >= 1
            else None
        )
        return {
            "session_directory": str(session_dir),
            "report_path": str((session_dir / "report.md").resolve()),
            "frontier_brief_path": str(
                (session_dir / EXPLORATIONS_DIR_NAME / FRONTIER_BRIEF_FILENAME).resolve()
            ),
            "database_path": str(db_path.resolve()),
            "workflow_log_path": str(WorkflowRunner.host_log_path(session_dir).resolve()),
            "metric_progress": metric_progress,
            "usage": {
                "active_seconds": round(active_secs, 1) if active_secs > 0 else 0.0,
                "configured_resource_units": configured_units,
                "time_weighted_unit_utilization": unit_utilization,
                "total_turns": usage.total.turns,
                "cost_usd": round(usage.total.cost_usd, 4),
                "by_role": {
                    role: {
                        "turns": stats.turns,
                        "total_tokens": stats.total_tokens,
                        "cost_usd": round(stats.cost_usd, 4),
                    }
                    for role, stats in usage.by_role.items()
                },
            },
            "live_agents": live_agents,
            "agent_conversations": summarize_inner_agent_conversations(session_dir),
        }
    return None
