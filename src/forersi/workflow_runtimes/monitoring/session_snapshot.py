# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single read-only SQLite and disk snapshot view shared by Watchdog, Checker, Coordinator, and TUI.

Replaces the four legacy duplicate monitors (`host_pulse`, `activity_pulse`, `session_monitor`,
`status_header`) with one thin WAL-token-cached view free of bash-slice regexes and heuristic
counters, aggregating both the target session and its attached `subworkflows/*` seats.
"""

from __future__ import annotations

import json
import math
import os
import re
import sqlite3
import subprocess
import threading
from collections import Counter, OrderedDict
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import asdict, dataclass
from pathlib import Path
from statistics import median
from typing import TYPE_CHECKING, NamedTuple

from forersi.agent_runtimes.usage.saved_transcript import count_member_tool_calls
from forersi.agent_runtimes.usage.summary import (
    SessionUsageSummary,
    collect_session_usage,
    format_token_count,
    format_usd,
)
from forersi.agent_runtimes.usage.transcript_heritage import (
    format_transcript_file_stats,
    materialize_transcript_text_view,
    resolve_logical_seat_identity,
)
from forersi.config import WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.sessions.location import is_foreign_os_path, read_session_workflow_record
from forersi.utils.paths import prune_covered_directories, write_private_text
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS
from forersi.workflow_runtimes.evaluation.metrics import (
    ComparisonKey,
    match_active_landmarks_for_key,
)
from forersi.workflow_runtimes.evaluation.report import (
    PRIVATE_EVAL_CONTAINER_NAME,
    classify_experiment_result_metric_status,
    read_private_eval_hidden_detail_paths,
    resolve_existing_private_eval_directory,
    sanitize_private_eval_text,
)
from forersi.workflow_runtimes.exploration_pool import (
    EXPLORATION_DB_FILENAME,
    EXPLORATIONS_DIR_NAME,
    SETTLED_EXPLORATION_STATUSES,
    DatabaseCommitToken,
    ExplorationItem,
    ExplorationPool,
    database_commit_token,
    is_unprobed_draft_retirement,
)
from forersi.workflow_runtimes.exploration_pool.task_state import (
    REFERENCE_LANDMARKS_FILENAME,
    read_reference_landmarks,
)
from forersi.workflow_runtimes.knowledge.shared_docs import resolve_session_brief_path
from forersi.workflow_runtimes.loader import read_active_workflow_state
from forersi.workflow_runtimes.monitoring.activity_log import (
    read_activity_records,
    summarize_node_active_work_seconds,
)
from forersi.workflow_runtimes.monitoring.watchdog_reports import WatchdogReports

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow

__all__ = [
    "READ_TOOL_TOKENS",
    "CacheSubdirs",
    "MemberSnapshot",
    "NodeSnapshot",
    "SessionSnapshot",
    "build_checker_header",
    "build_monitored_session_context",
    "build_session_overview",
    "build_status_header",
    "capture_session_snapshot",
    "collect_target_accessible_directories",
    "compute_touched_file_line_deltas",
    "count_member_tool_calls",
    "extract_dead_end_triples",
    "filter_non_report_primary_paths",
    "format_session_snapshot",
    "read_agent_state_rows",
    "read_pool_items_safe",
    "resolve_cache_subdirs",
    "resolve_monitored_session_target",
    "summarize_external_landmarks",
    "write_workflow_telemetry_summary",
]

WORKFLOW_TELEMETRY_SUMMARY_FILENAME = "telemetry_summary.json"
READ_TOOL_TOKENS: frozenset[str] = frozenset(
    {
        "read",
        "read_file",
        "grep",
        "rg",
        "glob",
        "find",
        "find_by_name",
        "grep_search",
        "ls",
        "list_dir",
        "search",
        "view",
        "view_file",
        "inspect",
    }
)
DERIVED_SUMMARY_REPORT_FILENAMES: frozenset[str] = frozenset(
    {"experiment_report.md", "exploration_map.md", "frontier_brief.md", "record.md", "report.md"}
)
_MAX_POOL_CACHE = 64
_POOL_CACHE_LOCK = threading.Lock()
_POOL_CACHE: OrderedDict[Path, tuple[DatabaseCommitToken, tuple[ExplorationItem, ...]]] = (
    OrderedDict()
)


@dataclass(frozen=True, slots=True)
class MemberSnapshot:
    """Thin factual row for one seat loaded from `runtime/agent_states.json` or `subworkflows/*`."""

    member: str
    role: str
    state: str
    step: str
    item_ids: tuple[str, ...]
    turn_started_at_seconds: float | None = None
    transcript_path: str = ""
    tool_calls: int = 0
    model: str = ""
    effort: str = ""
    subworkflow: str = ""
    harness: str = ""
    prenode_study_elapsed_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class NodeSnapshot:
    """Thin factual row for one exploration node loaded from `explorations/lineage.sqlite3`."""

    exploration_id: str
    name: str
    status: str
    parent_ids: tuple[str, ...]
    metrics: tuple[tuple[str, float | None, str], ...]
    code_workspace_path: str = ""
    checker_name: str = ""
    branch_stop_reason: str = ""
    active_work_seconds: float | None = None
    experiment_count: int = 0
    last_spot_check: str = ""


@dataclass(frozen=True, slots=True)
class SessionSnapshot:
    """Unified read-only SQLite + disk snapshot shared by Watchdog, Checker, Coordinator, and TUI."""

    session_directory: Path
    session_name: str
    exists: bool
    state: str
    workflow_spec: str
    stop_reason: str
    baseline_settled: bool
    nodes: tuple[NodeSnapshot, ...]
    members: tuple[MemberSnapshot, ...]
    usage: SessionUsageSummary
    eval_workers_dir: Path | None
    private_eval_dir: Path | None
    checker_review_history_dir: Path | None
    session_knowledge_dir: Path | None
    watchdog_reports_count: int
    resources_dir: Path | None = None
    infra_dir: Path | None = None
    profiling_dir: Path | None = None
    knowledge_card_count: int = 0
    recent_knowledge_changes: tuple[str, ...] = ()
    settled_node_p50_seconds: float = 0.0
    hardware_settled_items: int = 0
    active_workflow_status: str | None = None
    active_workflow_dir: str | None = None
    active_workflow_error: str | None = None
    pool_read_error: str = ""
    external_landmark_lines: tuple[str, ...] = ()

    @property
    def total_items(self) -> int:
        return len(self.nodes)

    @property
    def total_nodes(self) -> int:
        return len(self.nodes)

    @property
    def mature_nodes(self) -> tuple[NodeSnapshot, ...]:
        return tuple(n for n in self.nodes if n.status == "mature")

    @property
    def reference_nodes(self) -> tuple[NodeSnapshot, ...]:
        return tuple(n for n in self.nodes if n.status == "reference")

    @property
    def mature_items(self) -> int:
        return len(self.mature_nodes)

    @property
    def settled_nodes(self) -> tuple[NodeSnapshot, ...]:
        return tuple(n for n in self.nodes if n.status in SETTLED_EXPLORATION_STATUSES)

    @property
    def settled_items(self) -> int:
        return len(self.settled_nodes)

    @property
    def active_nodes(self) -> tuple[NodeSnapshot, ...]:
        return tuple(n for n in self.nodes if n.status not in SETTLED_EXPLORATION_STATUSES)

    @property
    def live_running_agents(self) -> int:
        return sum(1 for m in self.members if m.state == "running")

    def to_dict(self) -> dict[str, object]:
        data = asdict(self)
        data["session_directory"] = str(self.session_directory)
        return data


def read_pool_items_safe(session_directory: Path) -> list[ExplorationItem]:
    """Read `ExplorationItem` rows from SQLite using a WAL-token cache without raising on locks."""
    resolved = session_directory.resolve()
    db_path = resolved / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
    if not db_path.is_file():
        return []
    token = database_commit_token(db_path)
    if token is not None:
        with _POOL_CACHE_LOCK:
            cached = _POOL_CACHE.get(db_path)
            if cached is not None and cached[0] == token:
                _POOL_CACHE.move_to_end(db_path)
                return list(cached[1])
    try:
        items = tuple(ExplorationPool(resolved, read_only=True).list())
    except (OSError, sqlite3.Error, ValueError):
        return []
    if token is not None:
        with _POOL_CACHE_LOCK:
            _POOL_CACHE[db_path] = (token, items)
            _POOL_CACHE.move_to_end(db_path)
            while len(_POOL_CACHE) > _MAX_POOL_CACHE:
                _POOL_CACHE.popitem(last=False)
    return list(items)


def _read_single_agent_states_file(
    states_file: Path,
    *,
    subworkflow: str = "",
) -> list[dict[str, object]]:
    """Read and normalize rows from one `agent_states.json`, always populating `member`."""
    if not states_file.is_file():
        return []
    rows: list[dict[str, object]] = []
    with suppress(OSError, UnicodeError, json.JSONDecodeError):
        payload = json.loads(states_file.read_text(encoding="utf-8"))
        raw_members = payload.get("members") if isinstance(payload, dict) else None
        if not isinstance(raw_members, list):
            return []
        for entry in raw_members:
            if not isinstance(entry, dict):
                continue
            wg = str(entry.get("workgroup") or "").strip()
            ag = str(entry.get("agent") or "").strip()
            full = str(entry.get("member") or (f"{wg}/{ag}" if wg and ag else ag)).strip()
            if not full:
                continue
            normalized = dict(entry)
            normalized["member"] = full
            if subworkflow and not normalized.get("subworkflow"):
                normalized["subworkflow"] = subworkflow
            rows.append(normalized)
    return rows


def read_agent_state_rows(
    session_directory: Path,
    *,
    include_subworkflows: bool = True,
) -> list[dict[str, object]]:
    """Read live seat rows across `<session>/runtime/agent_states.json` and `subworkflows/*`."""
    resolved = session_directory.resolve()
    rows = _read_single_agent_states_file(
        resolved / WorkflowConfig.RUNTIME_DIR_NAME / "agent_states.json"
    )
    if include_subworkflows:
        sub_root = resolved / "subworkflows"
        if sub_root.is_dir():
            for child in sorted(sub_root.iterdir()):
                if not child.is_dir():
                    continue
                sub_rows = _read_single_agent_states_file(
                    child / WorkflowConfig.RUNTIME_DIR_NAME / "agent_states.json",
                    subworkflow=child.name,
                )
                rows.extend(sub_rows)
    return rows


def capture_session_snapshot(session_directory: Path) -> SessionSnapshot:
    """Capture one WAL-cached read-only snapshot directly from SQLite and runtime JSON files."""
    resolved = session_directory.resolve()
    if not resolved.is_dir():
        return SessionSnapshot(
            session_directory=resolved,
            session_name=resolved.name,
            exists=False,
            state="missing",
            workflow_spec="",
            stop_reason="",
            baseline_settled=False,
            nodes=(),
            members=(),
            usage=SessionUsageSummary(),
            eval_workers_dir=None,
            private_eval_dir=None,
            checker_review_history_dir=None,
            session_knowledge_dir=None,
            watchdog_reports_count=0,
        )

    rec = read_session_workflow_record(resolved) or {}
    state = str(rec.get("state") or "unknown")
    workflow_spec = str(rec.get("workflow_spec") or rec.get("workflow_name") or "").strip()
    stop_reason = str(rec.get("stop_reason") or "")

    active_wf_status, active_wf_dir, active_wf_err = read_active_workflow_state(resolved)

    pool_error = ""
    items: list[ExplorationItem] = []
    db_path = resolved / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
    if db_path.is_file():
        items = read_pool_items_safe(resolved)
        if not items:
            try:
                ExplorationPool(resolved, read_only=True).list()
            except (OSError, sqlite3.Error, ValueError) as exc:
                pool_error = str(exc)

    usage = collect_session_usage(resolved)
    spot_checks_dir = (
        resolved
        / "subworkflows"
        / "sidecar-checker"
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "spot_checks"
    )
    nodes: list[NodeSnapshot] = []
    baseline_settled = False
    live_active_work = summarize_node_active_work_seconds(read_activity_records(resolved))
    for it in items:
        eid = (it.exploration_id or "").strip()
        if not eid:
            continue
        metrics_list = [
            (
                f"{m.condition}/{m.metric}"
                if (m.condition and m.metric)
                else (m.metric or m.condition or "metric"),
                m.value,
                m.status,
            )
            for m in it.measurements
        ]
        if not metrics_list and it.experiment_results:
            for exp_rec in it.experiment_results:
                rec_status = classify_experiment_result_metric_status(exp_rec)
                for mk, mv in exp_rec.metrics.items():
                    metrics_list.append(
                        (f"{exp_rec.label}:{mk}" if exp_rec.label else mk, mv, rec_status)
                    )
        metrics_tuple = tuple(metrics_list)
        if eid == BASELINE_ID and (
            it.status in SETTLED_EXPLORATION_STATUSES
            or it.has_clean_experiment_result()
            or any(
                m.status in ("valid", "reference") and m.value is not None for m in it.measurements
            )
        ):
            baseline_settled = True
        raw_dur = it.node_duration_seconds(current_elapsed_seconds=usage.active_seconds)
        activity_dur = live_active_work.get(eid)
        if activity_dur is not None and activity_dur > 0.0:
            active_work_s: float | None = max(float(raw_dur or 0.0), float(activity_dur))
        else:
            active_work_s = float(raw_dur) if raw_dur is not None else None
        last_spot = ""
        spot_file = spot_checks_dir / f"node-{eid}.jsonl"
        if spot_file.is_file():
            with suppress(OSError, UnicodeError, json.JSONDecodeError):
                last_line = ""
                for raw_ln in spot_file.read_text(encoding="utf-8", errors="replace").splitlines():
                    if raw_ln.strip():
                        last_line = raw_ln.strip()
                if last_line:
                    parsed_spot = json.loads(last_line)
                    if isinstance(parsed_spot, dict):
                        act = str(parsed_spot.get("action") or "").strip()
                        rnd = parsed_spot.get("round")
                        if act:
                            last_spot = (
                                f"{act}#r{rnd}"
                                if isinstance(rnd, int) and not isinstance(rnd, bool)
                                else act
                            )
        nodes.append(
            NodeSnapshot(
                exploration_id=eid,
                name=it.name,
                status=it.status,
                parent_ids=tuple(it.parent_exploration_ids),
                metrics=metrics_tuple,
                code_workspace_path=it.code_workspace_path or "",
                checker_name=str(it.checker_name or "").strip(),
                branch_stop_reason=str(it.branch_stop_reason or "").strip(),
                active_work_seconds=active_work_s,
                experiment_count=len(it.experiment_results),
                last_spot_check=last_spot,
            )
        )

    slot_cycle_started_at: dict[str, float] = {}
    ckpt_path = (
        resolved
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "checkpoint.json"
    )
    if ckpt_path.is_file():
        with suppress(OSError, UnicodeError, json.JSONDecodeError):
            raw_ckpt = json.loads(ckpt_path.read_text(encoding="utf-8"))
            raw_cycles = (
                raw_ckpt.get("slot_cycle_started_at") if isinstance(raw_ckpt, dict) else None
            )
            if isinstance(raw_cycles, dict):
                for raw_seat, raw_started in raw_cycles.items():
                    if (
                        isinstance(raw_seat, str)
                        and raw_seat.strip()
                        and isinstance(raw_started, int | float)
                        and not isinstance(raw_started, bool)
                        and math.isfinite(float(raw_started))
                        and float(raw_started) >= 0.0
                    ):
                        slot_cycle_started_at[raw_seat.strip()] = float(raw_started)

    members: list[MemberSnapshot] = []
    for row in read_agent_state_rows(resolved, include_subworkflows=True):
        full = str(row.get("member") or "").strip()
        if not full:
            continue
        raw_ids = row.get("item_ids")
        item_ids = (
            tuple(str(cid).strip() for cid in raw_ids if str(cid).strip())
            if isinstance(raw_ids, list)
            else ()
        )
        raw_ts = row.get("turn_started_at_seconds")
        turn_ts = (
            float(raw_ts)
            if isinstance(raw_ts, int | float) and not isinstance(raw_ts, bool)
            else None
        )
        raw_tools = row.get("tool_calls")
        tool_calls = (
            int(raw_tools) if isinstance(raw_tools, int) and not isinstance(raw_tools, bool) else 0
        )
        role_str = str(row.get("role") or "").strip()
        state_str = str(row.get("state") or "unknown").strip()
        step_str = str(row.get("step") or "").strip()
        sub_str = str(row.get("subworkflow") or "").strip()
        prenode_study_elapsed: float | None = None
        if (
            not sub_str
            and not item_ids
            and state_str not in ("retired", "failed")
            and usage.active_seconds is not None
        ):
            wg_part = str(row.get("workgroup") or "").strip()
            ag_part = str(row.get("agent") or "").strip() or full
            logical_seat = resolve_logical_seat_identity(wg_part, ag_part)[1]
            cycle_start = slot_cycle_started_at.get(logical_seat)
            if cycle_start is None and (
                role_str == "Explorer"
                and state_str == "running"
                and step_str.lower() in ("explore", "study", "reflect")
                and turn_ts is not None
            ):
                cycle_start = turn_ts
            if cycle_start is not None and usage.active_seconds >= cycle_start:
                prenode_study_elapsed = round(
                    max(0.0, float(usage.active_seconds) - float(cycle_start)), 1
                )
        members.append(
            MemberSnapshot(
                member=full,
                role=role_str,
                state=state_str,
                step=step_str,
                item_ids=item_ids,
                turn_started_at_seconds=turn_ts,
                transcript_path=str(row.get("transcript_path") or "").strip(),
                tool_calls=tool_calls,
                model=str(row.get("model") or "").strip(),
                effort=str(row.get("effort") or "").strip(),
                subworkflow=sub_str,
                harness=str(row.get("harness") or "").strip(),
                prenode_study_elapsed_seconds=prenode_study_elapsed,
            )
        )

    runtime_dir = resolved / WorkflowConfig.RUNTIME_DIR_NAME
    resources_dir = runtime_dir / "resources"
    infra_dir = runtime_dir / "infra"
    profiling_dir = runtime_dir / "profiling"
    eval_workers = runtime_dir / "eval" / "workers"
    private_eval = resolve_existing_private_eval_directory(resolved)
    checker_hist = (
        resolved
        / "subworkflows"
        / "sidecar-checker"
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "review_history"
    )
    kb_dir = resolved / "knowledge"
    kb_card_count, kb_recent_changes = _collect_session_knowledge_observability(resolved, kb_dir)
    wd_count = len(WatchdogReports(resolved).published_names())

    med_dur, _ = summarize_full_evaluation_durations(items)
    hw_settled = sum(
        1
        for it in items
        if it.exploration_id != BASELINE_ID
        and it.reused_from is None
        and it.status in SETTLED_EXPLORATION_STATUSES
        and not is_unprobed_draft_retirement(it)
    )
    landmark_lines, _ = summarize_external_landmarks(resolved, items=items)
    return SessionSnapshot(
        session_directory=resolved,
        session_name=resolved.name,
        exists=True,
        state=state,
        workflow_spec=workflow_spec,
        stop_reason=stop_reason,
        baseline_settled=baseline_settled,
        nodes=tuple(nodes),
        members=tuple(members),
        usage=usage,
        eval_workers_dir=eval_workers.resolve() if eval_workers.is_dir() else None,
        resources_dir=resources_dir.resolve() if resources_dir.is_dir() else None,
        infra_dir=infra_dir.resolve() if infra_dir.is_dir() else None,
        profiling_dir=profiling_dir.resolve() if profiling_dir.is_dir() else None,
        private_eval_dir=private_eval,
        checker_review_history_dir=checker_hist.resolve() if checker_hist.is_dir() else None,
        session_knowledge_dir=kb_dir.resolve() if kb_dir.is_dir() else None,
        watchdog_reports_count=wd_count,
        knowledge_card_count=kb_card_count,
        recent_knowledge_changes=kb_recent_changes,
        settled_node_p50_seconds=med_dur or 0.0,
        hardware_settled_items=hw_settled,
        active_workflow_status=active_wf_status,
        active_workflow_dir=active_wf_dir,
        active_workflow_error=active_wf_err,
        pool_read_error=pool_error,
        external_landmark_lines=landmark_lines,
    )


def _collect_session_knowledge_observability(
    session_dir: Path,
    kb_dir: Path,
) -> tuple[int, tuple[str, ...]]:
    """Count session knowledge cards and summarize latest curation-turn changes for Watchdog."""
    card_count = 0
    if kb_dir.is_dir() and not kb_dir.is_symlink():
        stack: list[tuple[Path, bool]] = [(kb_dir, True)]
        while stack:
            cur, is_root = stack.pop()
            md_stems: set[str] = set()
            subdirs: list[Path] = []
            try:
                with os.scandir(cur) as it:
                    for entry in it:
                        name = entry.name
                        if name.startswith(".") or entry.is_symlink():
                            continue
                        if entry.is_file(follow_symlinks=False):
                            if not is_root and name.endswith(".md") and name != "index.md":
                                card_count += 1
                                md_stems.add(name[:-3])
                        elif entry.is_dir(follow_symlinks=False):
                            subdirs.append(Path(entry.path))
            except OSError:
                continue
            for subdir in subdirs:
                if subdir.name not in md_stems:
                    stack.append((subdir, False))

    recent_changes: list[str] = []
    ckpt_path = (
        session_dir
        / "subworkflows"
        / "sidecar-knowledge-live"
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "checkpoint.json"
    )
    if ckpt_path.is_file():
        with suppress(OSError, UnicodeError, json.JSONDecodeError):
            raw = json.loads(ckpt_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                for prefix, field_name in (
                    ("+", "last_turn_added"),
                    ("~", "last_turn_modified"),
                    ("-", "last_turn_removed"),
                ):
                    raw_list = raw.get(field_name)
                    if isinstance(raw_list, list):
                        for rel in raw_list:
                            clean_rel = str(rel or "").strip()
                            if clean_rel:
                                recent_changes.append(f"{prefix}`{clean_rel}`")
    return card_count, tuple(recent_changes)


def summarize_external_landmarks(
    session_directory: Path,
    *,
    items: Sequence[ExplorationItem] | None = None,
) -> tuple[tuple[str, ...], bool]:
    """Summarize active external landmarks (including unmatched axes) and whether any remain unbeaten."""
    resolved = session_directory.expanduser().resolve()
    active_landmarks = [
        lm
        for lm in read_reference_landmarks(resolved)
        if not lm.falsified_by_checker
        and (
            lm.kind not in ("oss_floor", "official_reference")
            or lm.reproducible_in_env is not False
        )
    ]
    if not active_landmarks:
        return (), False

    resolved_items = list(items) if items is not None else read_pool_items_safe(resolved)
    best_by_key: dict[ComparisonKey, float] = {}
    for item in resolved_items:
        eid = (item.exploration_id or "").strip()
        is_settled_or_baseline = item.status in ("mature", "reference") or (
            eid == BASELINE_ID and item.status not in ("retired", "rejected")
        )
        if not is_settled_or_baseline:
            continue
        for meas in item.measurements:
            if meas.status != "valid" or meas.value is None or not math.isfinite(meas.value):
                continue
            key: ComparisonKey = (meas.condition, meas.metric, meas.unit, meas.direction)
            val = float(meas.value)
            prev = best_by_key.get(key)
            if prev is None or (val > prev if meas.direction == "higher" else val < prev):
                best_by_key[key] = val

    kind_priority = {
        "leaderboard_target": 0,
        "paper_sota": 1,
        "oss_floor": 2,
        "theoretical_bound": 3,
        "official_reference": 4,
    }
    scored_entries: list[tuple[tuple[int, int, int], str]] = []
    has_unbeaten = False
    for idx, lm in enumerate(active_landmarks):
        axis = (
            f"{lm.condition}/{lm.metric}"
            if lm.condition and lm.metric
            else (lm.metric or lm.condition or "metric")
        )
        unit_suffix = f" {lm.unit}" if lm.unit else ""
        dir_part = f", {lm.direction}" if lm.direction else ""
        matched_keys = [
            key for key in best_by_key if lm in match_active_landmarks_for_key(key, (lm,))
        ]
        kp = kind_priority.get(lm.kind, 3)
        if matched_keys:
            direction = lm.direction or matched_keys[0][3]
            best_val = (
                max(best_by_key[k] for k in matched_keys)
                if direction == "higher"
                else min(best_by_key[k] for k in matched_keys)
            )
            beaten = (best_val >= lm.value) if direction == "higher" else (best_val <= lm.value)
            if not beaten:
                has_unbeaten = True
            scored_entries.append(
                (
                    (1 if beaten else 0, kp, idx),
                    f"{lm.label}={lm.value:g}{unit_suffix} ({axis}{dir_part}, {lm.kind}; "
                    f"best={best_val:g}, {'beaten' if beaten else 'unbeaten'})",
                )
            )
        else:
            has_unbeaten = True
            scored_entries.append(
                (
                    (0, kp, idx),
                    f"{lm.label}={lm.value:g}{unit_suffix} ({axis}{dir_part}, {lm.kind}; unmatched)",
                )
            )
    scored_entries.sort(key=lambda pair: pair[0])
    return tuple(text for _, text in scored_entries), has_unbeaten


def _top_level_root_id(
    node_id: str,
    parent_map: Mapping[str, tuple[str, ...]],
) -> str:
    """Resolve the top-level non-baseline root branch ancestor for `node_id`."""
    cur = node_id
    seen: set[str] = {cur}
    while True:
        parents = [p for p in parent_map.get(cur, ()) if p and p != BASELINE_ID]
        if not parents:
            return cur
        nxt = parents[0]
        if nxt in seen or nxt not in parent_map:
            return cur
        seen.add(nxt)
        cur = nxt


def _format_lineage_summary(nodes: Sequence[NodeSnapshot]) -> str:
    """Render a compact single-line root-lineage concentration summary for non-baseline nodes."""
    non_baseline = [n for n in nodes if n.exploration_id != BASELINE_ID and n.status != "rejected"]
    if not non_baseline:
        return ""
    parent_map = {n.exploration_id: n.parent_ids for n in nodes if n.status != "rejected"}
    roots_by_id = {
        n.exploration_id: _top_level_root_id(n.exploration_id, parent_map) for n in non_baseline
    }

    last_new_root_idx: int | None = None
    for idx, node in enumerate(non_baseline):
        if roots_by_id[node.exploration_id] == node.exploration_id:
            last_new_root_idx = idx
    since_last_root = (
        len(non_baseline) - 1 - last_new_root_idx
        if last_new_root_idx is not None
        else len(non_baseline)
    )

    parts: list[str] = []
    active = [n for n in non_baseline if n.status not in SETTLED_EXPLORATION_STATUSES]
    if active:
        active_counts = Counter(roots_by_id[n.exploration_id] for n in active)
        top_root, top_count = active_counts.most_common(1)[0]
        root_word = "root" if len(active_counts) == 1 else "roots"
        parts.append(
            f"{top_count}/{len(active)} active on root #{top_root} across {len(active_counts)} {root_word}"
        )
    all_settled = [n for n in non_baseline if n.status in SETTLED_EXPLORATION_STATUSES]
    recent_settled = all_settled[-10:]
    if recent_settled:
        settled_counts = Counter(roots_by_id[n.exploration_id] for n in recent_settled)
        top_root, top_count = settled_counts.most_common(1)[0]
        root_word = "root" if len(settled_counts) == 1 else "roots"
        window_note = (
            f"latest {len(recent_settled)} of {len(all_settled)} settled"
            if len(all_settled) > len(recent_settled)
            else f"{len(recent_settled)} settled"
        )
        parts.append(
            f"{top_count}/{len(recent_settled)} {window_note} on root #{top_root} "
            f"across {len(settled_counts)} {root_word}"
        )
    parts.append(f"{since_last_root} node(s) since last new root")
    return "Lineage: " + ", ".join(parts) + "."


def _format_model_families_summary(members: Sequence[MemberSnapshot]) -> str:
    """Render active builder vs Checker model families so Watchdog spots same-family fallback immediately."""
    live = [m for m in members if m.state not in ("retired", "failed")]
    builder_roles = ("Explorer", "Supervisor", "Maintainer")
    builders = [m for m in live if m.role in builder_roles]
    checkers = [m for m in live if m.role == "Checker"]
    if not builders or not checkers:
        return ""
    from forersi.workflow_runtimes.agent_scheduler import infer_model_family

    builder_label = "/".join(dict.fromkeys(m.role for m in builders))
    builder_fams = sorted(
        {
            fam
            for m in builders
            if (fam := infer_model_family(m.harness, m.model)) and fam != "unknown"
        }
    )
    checker_fams = sorted(
        {
            fam
            for m in checkers
            if (fam := infer_model_family(m.harness, m.model)) and fam != "unknown"
        }
    )
    if not builder_fams or not checker_fams:
        return ""
    overlap = sorted(set(builder_fams) & set(checker_fams))
    status = f"same-family overlap: {', '.join(overlap)}" if overlap else "cross-family"
    return (
        f"Model families: {builder_label}={','.join(builder_fams)}, "
        f"Checker={','.join(checker_fams)} ({status})."
    )


def _read_subworkflow_elapsed_seconds(session_dir: Path, subworkflow: str) -> float | None:
    """Read active elapsed seconds from `<session>/subworkflows/<subworkflow>/runtime/task/elapsed.json`."""
    elapsed_file = (
        session_dir
        / "subworkflows"
        / subworkflow
        / WorkflowConfig.RUNTIME_DIR_NAME
        / "task"
        / "elapsed.json"
    )
    if not elapsed_file.is_file():
        return None
    with suppress(OSError, UnicodeError, json.JSONDecodeError, ValueError):
        raw = json.loads(elapsed_file.read_text(encoding="utf-8"))
        val = raw.get("elapsed_seconds") if isinstance(raw, dict) else None
        if (
            isinstance(val, int | float)
            and not isinstance(val, bool)
            and math.isfinite(float(val))
            and float(val) >= 0.0
        ):
            return float(val)
    return None


def _format_turn_age_clause(
    member: MemberSnapshot,
    *,
    snapshot: SessionSnapshot,
    sub_elapsed_cache: dict[str, float | None],
) -> str:
    """Format ` turn=Xm` (or ` turn=Xs`) for a running seat with a recorded turn start timestamp."""
    if member.state != "running" or member.turn_started_at_seconds is None:
        return ""
    current_elapsed = snapshot.usage.active_seconds
    if member.subworkflow:
        if member.subworkflow not in sub_elapsed_cache:
            sub_elapsed_cache[member.subworkflow] = _read_subworkflow_elapsed_seconds(
                snapshot.session_directory, member.subworkflow
            )
        if sub_elapsed_cache[member.subworkflow] is not None:
            current_elapsed = sub_elapsed_cache[member.subworkflow]
    if current_elapsed is None or current_elapsed < member.turn_started_at_seconds:
        return ""
    age_seconds = max(0.0, current_elapsed - member.turn_started_at_seconds)
    if age_seconds >= 60.0:
        return f", running for {int(age_seconds // 60)}m"
    return f", running for {round(age_seconds)}s"


def _read_text_view_and_cached_full_stats(text_view: Path, full_raw: Path) -> tuple[str, str]:
    """Compute `(text_stats, full_stats)` from a single read of `text_view` (zero re-reads of `full_raw`)."""
    raw = b""
    with suppress(OSError):
        raw = text_view.read_bytes()
    text_size = len(raw)
    text_lines = raw.count(b"\n") + (1 if raw and not raw.endswith(b"\n") else 0)
    text_size_label = f"{round(text_size / 1_024):,}KB" if text_size >= 1_024 else f"{text_size:,}B"
    text_stats = f"({text_lines}L, {text_size_label})"

    full_stats = ""
    for raw_line in raw.split(b"\n", 4)[:4]:
        line = raw_line.decode("utf-8", errors="replace").strip()
        if line.startswith("- Complete raw transcript: "):
            _, sep, tail = line.rpartition("` ")
            if sep and tail.startswith("(") and tail.endswith(")"):
                full_stats = tail
            break
    if not full_stats:
        full_size = 0
        with suppress(OSError):
            full_size = full_raw.stat().st_size
        full_size_label = (
            f"{round(full_size / 1_024):,}KB" if full_size >= 1_024 else f"{full_size:,}B"
        )
        full_stats = f"({full_size_label})"
    return text_stats, full_stats


def format_session_snapshot(
    snapshot: SessionSnapshot,
    *,
    include_spend: bool = True,
    include_private_eval: bool = True,
    focus_node_ids: Sequence[str] = (),
    verification_workspaces: Mapping[str, Path] | None = None,
    transcript_text_view_dir: Path | None = None,
) -> str:
    """Render a compact 1-2 KB pure-fact index in natural prose for oversight roles and TUI."""

    def _scrub(text: str) -> str:
        if include_private_eval or not text:
            return text
        return sanitize_private_eval_text(text, private_eval_dir=snapshot.private_eval_dir)

    baseline_note = "baseline #0 settled" if snapshot.baseline_settled else "baseline #0 pending"
    lines: list[str] = [
        f"Session `{snapshot.session_name}` (`{snapshot.session_directory}`): "
        f"{snapshot.state}, workflow `{snapshot.workflow_spec or 'unknown'}`, {baseline_note}, "
        f"{snapshot.total_nodes} node(s) ({len(snapshot.mature_nodes)} mature, "
        f"{len(snapshot.reference_nodes)} reference, {len(snapshot.active_nodes)} active)."
    ]
    if include_spend:
        total = snapshot.usage.total
        lines.append(
            f"Spend: {format_usd(total.cost_usd)} ({format_token_count(total.total_tokens)} tokens, "
            f"{round(snapshot.usage.active_seconds or 0.0)}s active)."
        )
    if lineage_line := _format_lineage_summary(snapshot.nodes):
        lines.append(_scrub(lineage_line))
    if snapshot.external_landmark_lines:
        shown_lm = [_scrub(line) for line in snapshot.external_landmark_lines[:8]]
        omitted_lm = len(snapshot.external_landmark_lines) - len(shown_lm)
        lm_more = f" (+{omitted_lm} more in `reference_landmarks.json`)" if omitted_lm > 0 else ""
        lines.append("External landmarks: " + "; ".join(shown_lm) + lm_more + ".")
    if fam_line := _format_model_families_summary(snapshot.members):
        lines.append(fam_line)
    if snapshot.pool_read_error:
        lines.append(f"SQLite pool warning: {_scrub(snapshot.pool_read_error)}")
    if snapshot.resources_dir is not None:
        lines.append(f"Resource catalog & leases directory: `{snapshot.resources_dir}`")
    if snapshot.infra_dir is not None:
        lines.append(f"Shared infra directory: `{snapshot.infra_dir}`")
    if snapshot.profiling_dir is not None:
        lines.append(f"Shared profiling directory: `{snapshot.profiling_dir}`")
    if snapshot.eval_workers_dir is not None:
        lines.append(f"Legacy eval workers directory: `{snapshot.eval_workers_dir}`")
    if include_private_eval and snapshot.private_eval_dir is not None:
        lines.append(f"Private holdout eval directory (restricted): `{snapshot.private_eval_dir}`")
        node_private_bits: list[str] = []
        for node in snapshot.nodes[-8:]:
            if hidden_paths := read_private_eval_hidden_detail_paths(
                snapshot.session_directory, node.exploration_id
            ):
                formatted_hidden = ", ".join(f"`{hp}`" for hp in hidden_paths[:3])
                more = f" (+{len(hidden_paths) - 3} more)" if len(hidden_paths) > 3 else ""
                node_private_bits.append(f"#{node.exploration_id}: {formatted_hidden}{more}")
        if node_private_bits:
            lines.append(
                "Private holdout detail files by node (restricted): " + "; ".join(node_private_bits)
            )
    exploration_map_path = (
        snapshot.session_directory / "explorations" / "exploration_map.md"
    ).resolve()
    if exploration_map_path.is_file():
        lines.append(f"Global exploration map (full DAG & slice table): `{exploration_map_path}`")
    landmarks_path = resolve_session_brief_path(
        snapshot.session_directory, REFERENCE_LANDMARKS_FILENAME
    ).resolve()
    if landmarks_path.is_file():
        lines.append(f"External landmarks file: `{landmarks_path}`")
    if snapshot.checker_review_history_dir is not None:
        lines.append(f"Checker verdict history directory: `{snapshot.checker_review_history_dir}`")
    spot_checks_dir = (
        snapshot.session_directory
        / "subworkflows"
        / "sidecar-checker"
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "spot_checks"
    ).resolve()
    if spot_checks_dir.is_dir():
        lines.append(f"Checker spot-check history directory: `{spot_checks_dir}`")
    if snapshot.session_knowledge_dir is not None:
        kb_line = f"Session knowledge dir: `{snapshot.session_knowledge_dir}` ({snapshot.knowledge_card_count} cards"
        if snapshot.recent_knowledge_changes:
            shown_changes = ", ".join(snapshot.recent_knowledge_changes[:6])
            more_changes = (
                f", +{len(snapshot.recent_knowledge_changes) - 6} more"
                if len(snapshot.recent_knowledge_changes) > 6
                else ""
            )
            kb_line += f"; latest turn changes: {shown_changes}{more_changes}"
        kb_line += ")"
        lines.append(kb_line)

    live_members = [m for m in snapshot.members if m.state not in ("retired", "failed")]
    if live_members:
        lines.append("Seats:")
        sub_elapsed_cache: dict[str, float | None] = {}
        nodes_by_id = {n.exploration_id: n for n in snapshot.nodes}
        for m in live_members:
            item_parts: list[str] = []
            for iid in m.item_ids:
                n = nodes_by_id.get(iid)
                if n is not None:
                    work_clause = (
                        f", work {round(n.active_work_seconds)}s"
                        if n.active_work_seconds is not None
                        else ""
                    )
                    exp_clause = f", {n.experiment_count} exp" if n.experiment_count else ""
                    spot_clause = f", spot-check {n.last_spot_check}" if n.last_spot_check else ""
                    item_parts.append(f"#{iid} ({n.status}{work_clause}{exp_clause}{spot_clause})")
                else:
                    item_parts.append(f"#{iid}")
            item_clause = f", working on {', '.join(item_parts)}" if item_parts else ""
            step_clause = f", step `{m.step}`" if m.step else ""
            turn_clause = _format_turn_age_clause(
                m, snapshot=snapshot, sub_elapsed_cache=sub_elapsed_cache
            )
            prenode_clause = ""
            if m.prenode_study_elapsed_seconds is not None and not m.item_ids:
                p_secs = m.prenode_study_elapsed_seconds
                prenode_clause = (
                    f", pre-node study {int(p_secs // 60)}m"
                    if p_secs >= 60.0
                    else f", pre-node study {round(p_secs)}s"
                )
            sub_clause = f" ({m.subworkflow})" if m.subworkflow else ""
            tx_clause = ""
            if m.transcript_path:
                tx_file = Path(m.transcript_path)
                if transcript_text_view_dir is not None and tx_file.is_file():
                    text_view, full_raw = materialize_transcript_text_view(
                        tx_file,
                        output_dir=transcript_text_view_dir,
                        stem_hint=f"{snapshot.session_name}_{m.member}",
                    )
                    if text_view is not None and text_view.is_file():
                        text_stats, full_stats = _read_text_view_and_cached_full_stats(
                            text_view, full_raw
                        )
                        tx_clause = (
                            f", filtered view `{text_view}` {text_stats}, "
                            f"full transcript `{full_raw}` {full_stats}"
                        )
                    else:
                        full_stats = format_transcript_file_stats(full_raw)
                        tx_clause = f", transcript `{full_raw}` {full_stats}"
                else:
                    tx_clause = f", transcript `{m.transcript_path}`"
            lines.append(
                f"  - `{m.member}`{sub_clause} ({m.role or 'seat'}, {m.state}{step_clause}"
                f"{turn_clause}{prenode_clause}{item_clause}, {m.tool_calls} tool call(s){tx_clause})"
            )

    focus_set = {cid.strip().lstrip("#") for cid in focus_node_ids if cid.strip()}
    if focus_set or verification_workspaces:
        target_ids = focus_set | set(
            verification_workspaces.keys() if verification_workspaces else ()
        )
        focus_nodes = [n for n in snapshot.nodes if n.exploration_id in target_ids]
        if focus_nodes:
            lines.append("Focus nodes (inspect firsthand files directly):")
            for node in focus_nodes:
                parents = ", ".join(f"#{p}" for p in node.parent_ids) if node.parent_ids else "root"
                ws = (
                    str(verification_workspaces[node.exploration_id])
                    if verification_workspaces and node.exploration_id in verification_workspaces
                    else node.code_workspace_path
                )
                ws_clause = f", workspace `{ws}`" if ws else ""
                priv_clause = ""
                if (
                    include_private_eval
                    and snapshot.private_eval_dir is not None
                    and (
                        hidden_paths := read_private_eval_hidden_detail_paths(
                            snapshot.session_directory, node.exploration_id
                        )
                    )
                ):
                    priv_clause = ", private details: " + ", ".join(
                        f"`{hp}`" for hp in hidden_paths
                    )
                lines.append(
                    f"  - `#{node.exploration_id}` {_scrub(node.name)} ({node.status}, from {parents}){ws_clause}{priv_clause}"
                )
    return "\n".join(lines)


def build_status_header(
    session_directory: Path,
    *,
    candidate_ids: Sequence[str] = (),
    include_spend: bool = True,
    include_private_eval: bool = True,
    verification_workspaces: Mapping[str, Path] | None = None,
    first_lap_summary: Mapping[str, object] | None = None,
    **_unused: object,
) -> str:
    """Thin entry point projecting `capture_session_snapshot` into a compact factual header."""
    snapshot = capture_session_snapshot(session_directory)
    text = format_session_snapshot(
        snapshot,
        include_spend=include_spend,
        include_private_eval=include_private_eval,
        focus_node_ids=candidate_ids,
        verification_workspaces=verification_workspaces,
    )
    summary_file = (
        session_directory.resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / WORKFLOW_TELEMETRY_SUMMARY_FILENAME
    )
    if summary_file.is_file():
        with suppress(OSError, UnicodeError, json.JSONDecodeError):
            raw_summary = json.loads(summary_file.read_text(encoding="utf-8"))
            raw_lines = raw_summary.get("summary_lines") if isinstance(raw_summary, dict) else None
            if isinstance(raw_lines, list):
                extra_lines = [str(line).strip() for line in raw_lines if str(line).strip()]
                if not include_private_eval:
                    extra_lines = [
                        sanitize_private_eval_text(line, private_eval_dir=snapshot.private_eval_dir)
                        for line in extra_lines
                    ]
                if extra_lines:
                    text = f"{text}\n" + "\n".join(f"- {line}" for line in extra_lines)
    if isinstance(first_lap_summary, Mapping) and first_lap_summary:
        on_new = first_lap_summary.get("slots_on_active_workflow", 0)
        on_old = first_lap_summary.get("slots_pinned_to_legacy_workflow", 0)
        mech = str(first_lap_summary.get("target_mechanism") or "").strip()
        if not include_private_eval and mech:
            mech = sanitize_private_eval_text(mech, private_eval_dir=snapshot.private_eval_dir)
        text = (
            f"{text}\nWorkflow-switch first-lap: {on_new} slot(s) on new workflow, "
            f"{on_old} on prior workflow ({mech})."
        )
    return text


def build_checker_header(
    session_directory: Path,
    *,
    candidate_ids: Sequence[str] = (),
    verification_workspaces: Mapping[str, Path] | None = None,
) -> str:
    """Spend-free factual snapshot header for blind Checker turns."""
    return build_status_header(
        session_directory,
        candidate_ids=candidate_ids,
        include_spend=False,
        verification_workspaces=verification_workspaces,
    )


def build_session_overview(workflow: BaseWorkflow) -> str:
    """Render a concise factual overview of `workflow.session_directory` for Coordinator."""
    return format_session_snapshot(
        capture_session_snapshot(workflow.session_directory),
        include_private_eval=False,
    )


def write_workflow_telemetry_summary(
    session_directory: Path,
    summary_lines: Sequence[str],
    *,
    uses_experimenter: bool = False,
    uses_resource_manager: bool = False,
) -> Path:
    """Write lightweight `<session>/runtime/workflow/telemetry_summary.json`."""
    out_dir = (
        session_directory.resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
    )
    out_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    target = out_dir / WORKFLOW_TELEMETRY_SUMMARY_FILENAME
    payload = {
        "uses_experimenter": bool(uses_experimenter),
        "uses_resource_manager": bool(uses_resource_manager),
        "summary_lines": [str(line) for line in summary_lines if str(line).strip()],
    }
    write_private_text(target, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    return target


def build_monitored_session_context(
    output_dir: Path,
    session_ref: str,
) -> dict[str, object] | None:
    """Build a compact JSON-serializable snapshot dictionary for a monitored session."""
    _, _, session_dir = resolve_monitored_session_target(output_dir, session_ref)
    snap = capture_session_snapshot(session_dir)
    if not snap.exists:
        return None
    return snap.to_dict()


def resolve_monitored_session_target(output_dir: Path, session_ref: str) -> tuple[str, Path, Path]:
    """Resolve `session_ref` (session name or directory path) into `(name, parent_dir, resolved_dir)`."""
    cleaned = session_ref.strip()
    raw_path = Path(cleaned).expanduser()
    if raw_path.is_absolute() or "/" in cleaned or "\\" in cleaned:
        resolved = raw_path.resolve()
        return resolved.name, resolved.parent, resolved
    root = output_dir.resolve()
    resolved = (root / cleaned).resolve()
    return cleaned, root, resolved


def collect_target_accessible_directories(
    target_dir: Path | None,
    *,
    pool: ExplorationPool | None = None,
    exclude_private_eval: bool = False,
    include_private_eval: bool = False,
) -> tuple[Path, ...]:
    """Collect safe readable directories inside `target_dir`, skipping foreign-OS paths and optionally isolating `private_eval`."""
    if target_dir is None or not target_dir.is_dir():
        return ()
    resolved_target = target_dir.resolve()
    legacy_private = resolved_target / WorkflowConfig.RUNTIME_DIR_NAME / "private_eval"
    resolved_legacy_private = legacy_private.resolve()
    existing_private_eval = (
        resolve_existing_private_eval_directory(resolved_target) if exclude_private_eval else None
    )

    def _points_to_private_eval(candidate: Path) -> bool:
        try:
            resolved_cand = candidate.resolve()
        except OSError:
            return True
        return (
            PRIVATE_EVAL_CONTAINER_NAME in resolved_cand.parts
            or resolved_cand.is_relative_to(resolved_legacy_private)
            or (
                existing_private_eval is not None
                and resolved_cand.is_relative_to(existing_private_eval)
            )
        )

    if exclude_private_eval and _points_to_private_eval(resolved_target):
        return ()

    dirs: list[Path] = []
    private_hits: set[Path] = set()
    if exclude_private_eval:
        if legacy_private.exists() or legacy_private.is_symlink():
            private_hits.add(legacy_private)
        runtime_root = resolved_target / WorkflowConfig.RUNTIME_DIR_NAME
        workers_root = runtime_root / "eval" / "workers"
        scan_dirs: list[Path] = [
            resolved_target,
            runtime_root,
            workers_root,
        ]
        if workers_root.is_dir() and not workers_root.is_symlink():
            with suppress(OSError):
                for worker_child in workers_root.iterdir():
                    if worker_child.is_dir() or worker_child.is_symlink():
                        scan_dirs.append(worker_child)
        explorations_root = resolved_target / EXPLORATIONS_DIR_NAME
        if explorations_root.is_dir() and not explorations_root.is_symlink():
            with suppress(OSError):
                for exp_child in explorations_root.iterdir():
                    if exp_child.is_symlink():
                        scan_dirs.append(exp_child)
                        continue
                    art_dir = exp_child / "artifacts"
                    if art_dir.is_dir() or art_dir.is_symlink():
                        scan_dirs.append(art_dir)
        for scan_dir in scan_dirs:
            if scan_dir.is_symlink() and _points_to_private_eval(scan_dir):
                private_hits.add(scan_dir)
                continue
            if not scan_dir.is_dir():
                continue
            with suppress(OSError):
                for entry in scan_dir.iterdir():
                    if entry.is_symlink() and _points_to_private_eval(entry):
                        private_hits.add(entry)

    if exclude_private_eval and private_hits:
        # Session contains legacy `runtime/private_eval` or nested private symlinks;
        # split strictly along ancestor chains of every hit so safe sibling subtrees stay exposed.
        split_ancestors: set[Path] = {resolved_target}
        for hit in private_hits:
            cursor = hit.parent
            while cursor != resolved_target and cursor.is_relative_to(resolved_target):
                split_ancestors.add(cursor)
                cursor = cursor.parent

        def _append_safe_split_dirs(current: Path) -> None:
            with suppress(OSError):
                for child in sorted(current.iterdir()):
                    if child in private_hits:
                        continue
                    if child.is_symlink() and _points_to_private_eval(child):
                        continue
                    if not child.is_dir():
                        continue
                    if child in split_ancestors:
                        _append_safe_split_dirs(child)
                    elif not _points_to_private_eval(child):
                        dirs.append(child.resolve())

        _append_safe_split_dirs(resolved_target)
    else:
        dirs.append(resolved_target)

    items = pool.list() if pool is not None else read_pool_items_safe(resolved_target)
    for item in items:
        raw_ws = (item.code_workspace_path or "").strip()
        if not raw_ws or is_foreign_os_path(raw_ws):
            continue
        ws_path = Path(raw_ws)
        if ws_path.is_dir():
            if exclude_private_eval and _points_to_private_eval(ws_path):
                continue
            dirs.append(ws_path.resolve())
    if (
        include_private_eval
        and not exclude_private_eval
        and (priv_dir := resolve_existing_private_eval_directory(resolved_target)) is not None
    ):
        dirs.append(priv_dir)
    return prune_covered_directories(dirs)


def filter_non_report_primary_paths(paths: Sequence[str]) -> list[str]:
    """Filter `paths` down to genuine primary files, excluding derived summary reports."""
    primary: list[str] = []
    for raw in paths:
        cleaned = raw.strip()
        if not cleaned:
            continue
        if Path(cleaned).name.lower() in DERIVED_SUMMARY_REPORT_FILENAMES:
            continue
        primary.append(cleaned)
    return primary


class CacheSubdirs(NamedTuple):
    """Resolved shared cache subdirectories (`repos_dir`, `literature_dir`) for a session."""

    repos_dir: Path
    literature_dir: Path


def resolve_cache_subdirs(session_directory: Path) -> CacheSubdirs:
    """Resolve `CacheSubdirs(repos_dir, literature_dir)` preferring session-scoped `runtime/research`."""
    for base in (
        session_directory / "runtime" / "research",
        session_directory / "cache",
    ):
        if base.is_dir():
            return CacheSubdirs(
                repos_dir=(base / "repos").resolve(),
                literature_dir=(base / "literature").resolve(),
            )
    default_base = (session_directory / "runtime" / "research").resolve()
    return CacheSubdirs(
        repos_dir=default_base / "repos",
        literature_dir=default_base / "literature",
    )


def summarize_full_evaluation_durations(
    items: Sequence[ExplorationItem],
    *,
    active_seconds: float = 0.0,
) -> tuple[float | None, int]:
    """Return `(median_seconds, sample_count)` for completed evaluations."""
    _ = active_seconds
    durations = [float(dur) for it in items if (dur := it.total_experiment_seconds()) > 0]
    if not durations:
        return None, 0
    return float(median(durations)), len(durations)


_DEAD_END_HEADING_RE = re.compile(r"^\s*#{1,6}\s*")
_DEAD_END_LIST_PREFIX_RE = re.compile(r"^\s*(?:[-*+]|(?:\d+[.)]))\s+")
_DEAD_END_BOILERPLATE_PREFIX_RE = re.compile(
    r"^(?:"
    r"spot-check\s+retired(?:\s*\([^)]*\))?"
    r"|spot-check\s+retirement(?:\s*\([^)]*\))?"
    r"|checker\s+(?:conclusion|verdict|summary|feedback)"
    r"|verdict|outcome|conclusion|summary|reason|rationale|status"
    r"|retire(?:d)?|reject(?:ed)?"
    r"|结论|判定|总结|原因|抽检退役"
    r")\s*[:：\-—.]\s*",
    re.IGNORECASE,
)


def _strip_dead_end_boilerplate(line: str) -> str:
    """Strip Markdown emphasis/bullets and boilerplate verdict prefixes from one line."""
    cleaned = _DEAD_END_LIST_PREFIX_RE.sub("", line.strip())
    cleaned = cleaned.replace("**", "").replace("__", "").strip()
    while True:
        updated = _DEAD_END_BOILERPLATE_PREFIX_RE.sub("", cleaned).strip()
        if updated == cleaned:
            break
        cleaned = updated
    return " ".join(cleaned.split())


def _extract_clean_disproof_text(raw: str | None) -> str:
    """Extract the first substantive physical disproof body line, skipping headings and boilerplate."""
    if not raw or not raw.strip():
        return ""
    heading_fallback = ""
    for raw_line in raw.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("```") or set(stripped) <= {"-", "=", "*", "_"}:
            continue
        if stripped.startswith("#"):
            if not heading_fallback:
                heading_body = _strip_dead_end_boilerplate(_DEAD_END_HEADING_RE.sub("", stripped))
                if heading_body and heading_body.lower() not in {
                    "verdict",
                    "conclusion",
                    "summary",
                    "retire",
                    "retired",
                    "rejected",
                    "rationale",
                    "reason",
                }:
                    heading_fallback = heading_body
            continue
        body = _strip_dead_end_boilerplate(stripped)
        if body:
            return body
    return heading_fallback


def extract_dead_end_triples(
    items: Sequence[ExplorationItem],
    items_by_id: Mapping[str, ExplorationItem] | None = None,
    *,
    limit: int = 4,
) -> list[str]:
    """Return concise `(node, parent, stop_reason)` lines for recent retired/rejected nodes."""
    lookup = items_by_id or {it.exploration_id: it for it in items if it.exploration_id}
    out: list[str] = []
    for it in reversed(items):
        if it.status not in ("retired", "rejected") or it.exploration_id == BASELINE_ID:
            continue
        short_reason = (
            _extract_clean_disproof_text(it.branch_stop_reason)
            or _extract_clean_disproof_text(it.checker_conclusion)
            or _extract_clean_disproof_text(it.causal_notes)
            or it.status
        )
        clean_parent_ids = list(
            dict.fromkeys(
                cleaned
                for raw_pid in it.parent_exploration_ids
                if isinstance(raw_pid, str) and (cleaned := raw_pid.strip().lstrip("#"))
            )
        )
        if clean_parent_ids:
            known = [f"#{pid}" for pid in clean_parent_ids if pid in lookup]
            parents = ",".join(known) if known else ",".join(f"#{pid}" for pid in clean_parent_ids)
        else:
            parents = "root"
        out.append(f"#{it.exploration_id} ({it.name} <- {parents}): {short_reason}")
        if len(out) >= limit:
            break
    return out


def compute_touched_file_line_deltas(
    repo_root: Path,
    *,
    diff_target: str,
    changed_rel_paths: Sequence[str],
) -> list[tuple[str, int, int, str]]:
    """Return `(rel_path, base_lines, current_lines, state_tag)` for touched files against `diff_target`."""
    results: list[tuple[str, int, int, str]] = []
    for rel in changed_rel_paths:
        clean_rel = rel.strip()
        if not clean_rel:
            continue
        cur_path = repo_root / clean_rel
        cur_lines = cur_path.read_bytes().count(b"\n") if cur_path.is_file() else 0
        base_lines = 0
        existed_in_base = False
        proc = subprocess.run(
            ["git", "show", f"{diff_target}:{clean_rel}"],
            cwd=str(repo_root),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=False,
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
        if proc.returncode == 0:
            existed_in_base = True
            base_lines = proc.stdout.count(b"\n")
        if not existed_in_base and cur_path.is_file():
            tag = "new"
        elif existed_in_base and not cur_path.is_file():
            tag = "deleted"
        else:
            tag = "modified"
        results.append((clean_rel, base_lines, cur_lines, tag))
    return results
