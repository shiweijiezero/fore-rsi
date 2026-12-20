# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Deterministic Zero-Prose Telemetry Header and read-only Global Situation Snapshot builders.

Eliminates sycophancy bias and information blind spots with zero LLM token overhead:
  1. `build_zero_prose_telemetry_header(...)` feeds `Checker`, `Watchdog`, and `RsiDefaultWorkflow`
     a strictly factual first-screen physical ledger (`#0` vs frontier metric deltas, per-node
     duration/token/USD and cost-per-1% gain, raw `git diff --numstat` + untracked files, raw
     experiment exit statuses, and live `InFlightPulseMonitor` tool/error streaks) completely free
     of author self-praise or narrative summaries.
  2. `build_global_situation_snapshot(...)` projects the shared on-disk Stigmergy state onto a
     concise read-only blackboard for `Coordinator` whenever the human operator interacts or tasks
     are revised, without placing `Coordinator` in the critical path of concurrent worker slots.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from statistics import median
from typing import TYPE_CHECKING

from forersi.agent_runtimes.usage import collect_session_usage, format_token_count, format_usd
from forersi.config import WorkflowConfig
from forersi.reporting import (
    BASELINE_ID,
    comparable_groups,
    comparison_baseline,
    format_improvement_percent,
    group_measurements,
    improvement_percent,
)
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS
from forersi.utils.research_fetch import (
    NETWORK_REACHABILITY_ENV_VAR,
    count_cached_corpus_entries,
    extract_session_untested_leads,
)
from forersi.workflow_runtimes.experiment_report import EXPERIMENT_REPORT_FILENAME
from forersi.workflow_runtimes.exploration_pool import (
    ACTIVE_EXPLORATION_STATUSES,
    EXPLORATION_DB_FILENAME,
    EXPLORATIONS_DIR_NAME,
    ExplorationItem,
    ExplorationPool,
    collect_workspace_code_footprint,
    compute_settled_since_primary_advance,
)
from forersi.workflow_runtimes.inflight_pulse import MemberInFlightPulse
from forersi.workflow_runtimes.knowledge_base import KnowledgeBase
from forersi.workflow_runtimes.shared_docs import SHARED_DIR_NAME
from forersi.workflow_runtimes.task_state import read_task_budgets, read_task_stop
from forersi.workflow_runtimes.watchdog_reports import WatchdogReports

if TYPE_CHECKING:
    from forersi.workflow_runtimes.task_pool_workflow import TaskPoolWorkflow

__all__ = [
    "build_global_situation_snapshot",
    "build_zero_prose_telemetry_header",
    "collect_session_telemetry_metrics",
    "collect_workspace_code_footprint",
    "collect_workspace_numstat_lines",
]

PROFILE_URL_OR_ARXIV_RE = re.compile(
    r"(?:https?://[^\s<>()\[\]\"'`,;]+|arXiv:\d{4}\.\d{4,5})",
    re.IGNORECASE,
)


def resolve_cache_subdirs(session_dir: Path) -> tuple[Path, Path]:
    """Resolve `cache/literature` and `cache/repos` from `workflow.json` or standard project layout."""
    record_candidates = [
        session_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME,
    ]
    if session_dir.parent.name == "subworkflows":
        record_candidates.append(
            session_dir.parent.parent
            / WorkflowConfig.RUNTIME_DIR_NAME
            / WorkflowConfig.SESSION_RECORD_NAME
        )
    for rec_file in record_candidates:
        if not rec_file.is_file():
            continue
        with suppress(OSError, json.JSONDecodeError):
            record = json.loads(rec_file.read_text(encoding="utf-8"))
            if isinstance(record, dict):
                saved_cache = record.get("cache_dir")
                if isinstance(saved_cache, str) and saved_cache.strip():
                    cache_root = Path(saved_cache.strip()).expanduser().resolve()
                    return cache_root / "literature", cache_root / "repos"

    project_sibling_cache = session_dir.parent.parent / "cache"
    parent_cache = session_dir.parent / "cache"
    local_cache = session_dir / "cache"
    for candidate in (project_sibling_cache, parent_cache, local_cache):
        if candidate.is_dir():
            return candidate / "literature", candidate / "repos"
    return project_sibling_cache / "literature", project_sibling_cache / "repos"


def read_checkpoint_json(session_dir: Path) -> dict[str, object]:
    """Read `<session>/runtime/workflow/checkpoint.json` if present without mutating state."""
    ckpt = (
        session_dir
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "checkpoint.json"
    )
    if not ckpt.is_file():
        return {}
    with suppress(OSError, json.JSONDecodeError):
        raw = json.loads(ckpt.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            return {str(k): v for k, v in raw.items()}
    return {}


def coerce_int(raw: object) -> int:
    """Convert numeric JSON values safely to integers."""
    if isinstance(raw, bool):
        return 0
    if isinstance(raw, int):
        return raw
    if isinstance(raw, float):
        return int(raw)
    if isinstance(raw, str) and raw.strip().lstrip("-").isdigit():
        return int(raw.strip())
    return 0


def collect_session_telemetry_metrics(
    session_directory: Path,
    *,
    pulses: Sequence[MemberInFlightPulse] = (),
    network_reachability: str | None = None,
) -> dict[str, int | float | str]:
    """Collect deterministic numeric telemetry metrics for pacing, research hygiene, and delta diffs."""
    resolved = session_directory.expanduser().resolve()
    db_path = resolved / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
    items: list[ExplorationItem] = []
    if db_path.is_file():
        with suppress(Exception):
            items = ExplorationPool(resolved, read_only=True).list()
    usage = collect_session_usage(resolved, items=items)
    budgets = read_task_budgets(resolved)
    ckpt = read_checkpoint_json(resolved)

    elapsed = int(usage.active_seconds or 0)
    settled = [
        it
        for it in items
        if it.exploration_id != BASELINE_ID and it.status in ("mature", "retired")
    ]
    mature_non_baseline = sum(1 for it in settled if it.status == "mature")
    stagnant = compute_settled_since_primary_advance(items)
    families = {it.mechanism_family.strip().lower() for it in items if it.mechanism_family.strip()}

    corpus_path = resolved / SHARED_DIR_NAME / "research_corpus.md"
    untested_leads = len(extract_session_untested_leads(corpus_path, items))

    profile_path = resolved / SHARED_DIR_NAME / "target_profile.md"
    profile_urls = 0
    if profile_path.is_file():
        with suppress(OSError, UnicodeError):
            profile_urls = len(
                {
                    m.lower()
                    for m in PROFILE_URL_OR_ARXIV_RE.findall(profile_path.read_text("utf-8"))
                }
            )

    literature_dir, repos_dir = resolve_cache_subdirs(resolved)
    cached_papers, cached_repos = count_cached_corpus_entries(
        literature_dir=literature_dir,
        repos_dir=repos_dir,
    )

    ext_research = sum(p.external_research_calls for p in pulses)
    ext_fetch = sum(p.external_fetch_commands for p in pulses)
    file_slices = sum(p.file_slice_reads for p in pulses)
    micro_slices = sum(p.micro_slice_reads for p in pulses)
    vis_generated = sum(p.visual_assets_generated for p in pulses)
    vis_reads = sum(p.visual_asset_reads for p in pulses)
    compactions = sum(p.compaction_events for p in pulses)
    compactions_since_principle = max(
        (p.compactions_since_principle_read for p in pulses),
        default=0,
    )
    max_calls_since_principle = max(
        (p.calls_since_principle_read for p in pulses),
        default=0,
    )
    durations = [
        d
        for it in settled
        if (d := it.node_duration_seconds(usage.active_seconds)) is not None and d >= 0
    ]
    node_p50 = round(float(median(durations)), 1) if durations else 0.0
    pace_per_min = round(len(settled) / max(elapsed / 60.0, 1.0), 3) if elapsed > 0 else 0.0

    env_net = os.environ.get(NETWORK_REACHABILITY_ENV_VAR, "").strip().lower()
    net_state = (
        network_reachability
        or env_net
        or str(ckpt.get("network_reachability") or "").strip()
        or "unknown"
    )
    time_left = (
        max(0, int(budgets.time_budget - elapsed)) if budgets.time_budget is not None else -1
    )

    return {
        "elapsed_seconds": elapsed,
        "budget_remaining_seconds": time_left,
        "nodes_total": len(items),
        "settled_nodes": len(settled),
        "mature_non_baseline": mature_non_baseline,
        "settled_since_primary_advance": stagnant,
        "distinct_mechanism_families": len(families),
        "untested_corpus_leads": untested_leads,
        "study_rounds": coerce_int(ckpt.get("study_rounds")),
        "network_reachability": net_state,
        "cached_fulltext_papers": cached_papers,
        "cached_external_repos": cached_repos,
        "profile_external_urls": profile_urls,
        "external_research_calls": ext_research,
        "external_fetch_commands": ext_fetch,
        "file_slice_reads": file_slices,
        "micro_slice_reads": micro_slices,
        "micro_slice_ratio": round(micro_slices / file_slices, 3) if file_slices else 0.0,
        "visual_assets_generated": vis_generated,
        "visual_asset_reads": vis_reads,
        "compactions": compactions,
        "compactions_since_principle_read": compactions_since_principle,
        "max_calls_since_principle_read": max_calls_since_principle,
        "node_duration_p50_sec": node_p50,
        "pace_settled_per_min": pace_per_min,
        "total_tokens": usage.total.total_tokens,
        "total_cost_usd": round(usage.total.cost_usd, 4),
    }


def format_checkin_reconciliation_lines(
    metrics: Mapping[str, int | float | str],
    prior_expectation: Mapping[str, object],
) -> list[str]:
    """Render side-by-side prior check-in expectation vs actual elapsed physical deltas."""
    expected_text = (
        str(prior_expectation.get("expected_delta_evidence") or "").strip() or "(none recorded)"
    )
    prior_reason = str(prior_expectation.get("prior_due_reason") or "").strip() or "initial"
    prev_raw = prior_expectation.get("last_checkin_metrics")
    prev = prev_raw if isinstance(prev_raw, Mapping) else {}

    def int_delta(key: str) -> str:
        cur = coerce_int(metrics.get(key))
        old = coerce_int(prev.get(key))
        diff = cur - old
        sign = "+" if diff >= 0 else ""
        return f"{sign}{diff} (now {cur})"

    lines = [
        "### [CHECK-IN RECONCILIATION] (Prior Expectation vs Actual Physical Delta)",
        f"- Prior wake trigger: `{prior_reason}` | Prior expected delta: {expected_text}",
        "- Observed delta: "
        f"elapsed={int_delta('elapsed_seconds')}s | "
        f"nodes={int_delta('nodes_total')} | "
        f"settled={int_delta('settled_nodes')} | "
        f"mature={int_delta('mature_non_baseline')} | "
        f"ext_research={int_delta('external_research_calls')} | "
        f"ext_fetch={int_delta('external_fetch_commands')} | "
        f"cached_papers={int_delta('cached_fulltext_papers')} | "
        f"cached_repos={int_delta('cached_external_repos')} | "
        f"vis_reads={int_delta('visual_asset_reads')} | "
        f"compactions={int_delta('compactions')}",
    ]
    return lines


def collect_workspace_numstat_lines(workspace_path: Path, *, max_files: int = 16) -> list[str]:
    """Return raw `git diff --numstat HEAD` and untracked-file lines for `workspace_path`."""
    if not workspace_path.is_dir():
        return [f"- workspace `{workspace_path}`: (not present on disk)"]
    lines: list[str] = []
    try:
        numstat = subprocess.run(
            ["git", "-C", str(workspace_path), "diff", "--numstat", "HEAD"],
            capture_output=True,
            text=True,
            timeout=4.0,
            check=False,
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
        raw_rows = [row.strip() for row in numstat.stdout.splitlines() if row.strip()]
        total_added = 0
        total_deleted = 0
        file_summaries: list[str] = []
        for row in raw_rows:
            parts = row.split("\t", 2)
            if len(parts) == 3:
                add_s, del_s, rel_file = parts
                added = int(add_s) if add_s.isdigit() else 0
                deleted = int(del_s) if del_s.isdigit() else 0
                total_added += added
                total_deleted += deleted
                if len(file_summaries) < max_files:
                    file_summaries.append(f"`{rel_file}` (+{added}/-{deleted})")
        untracked_proc = subprocess.run(
            ["git", "-C", str(workspace_path), "ls-files", "--others", "--exclude-standard"],
            capture_output=True,
            text=True,
            timeout=4.0,
            check=False,
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
        untracked = [u.strip() for u in untracked_proc.stdout.splitlines() if u.strip()]
        lines.append(
            f"- diff vs HEAD: {len(raw_rows)} tracked file(s) (+{total_added}/-{total_deleted} lines), "
            f"{len(untracked)} untracked new file(s)"
        )
        if file_summaries:
            suffix = (
                f" (+{len(raw_rows) - len(file_summaries)} more)"
                if len(raw_rows) > len(file_summaries)
                else ""
            )
            lines.append("  tracked: " + ", ".join(file_summaries) + suffix)
        if untracked:
            shown_u = ", ".join(f"`{u}`" for u in untracked[:8])
            more_u = f" (+{len(untracked) - 8} more)" if len(untracked) > 8 else ""
            lines.append(f"  untracked: {shown_u}{more_u}")
    except (OSError, subprocess.SubprocessError):
        lines.append(f"- workspace `{workspace_path}`: (git numstat unavailable)")
    return lines


def list_recent_shared_files(shared_directory: Path, *, limit: int = 5) -> list[str]:
    """Return relative POSIX names of the most recently modified regular files under `shared/`."""
    if not shared_directory.is_dir():
        return []
    entries: list[tuple[int, str]] = []
    with suppress(OSError):
        for path in shared_directory.rglob("*"):
            if not path.is_file() or path.is_symlink():
                continue
            rel_parts = path.relative_to(shared_directory).parts
            if any(part.startswith(".") or part == "__pycache__" for part in rel_parts):
                continue
            entries.append((path.stat().st_mtime_ns, path.relative_to(shared_directory).as_posix()))
    entries.sort(key=lambda item: (-item[0], item[1]))
    return [name for _, name in entries[:limit]]


def summarize_frontier_ledger(
    items: Sequence[ExplorationItem],
) -> tuple[list[str], dict[str, float]]:
    """Build `#0` vs best frontier metric rows and map `item_id -> best_gain_pct`."""
    item_list = list(items)
    if not item_list:
        return ["- ExplorationPool: empty (no nodes registered yet)"], {}
    baseline_index, groups = group_measurements(item_list, include_stage_history=False)
    groups = comparable_groups(item_list, groups)
    rows: list[str] = []
    best_gain_by_item: dict[str, float] = {}
    for key, observations in groups.items():
        valid_obs = [o for o in observations if o.measurement.value is not None]
        if not valid_obs:
            continue
        condition, metric, unit, direction = key
        base = comparison_baseline(observations, baseline_index)
        higher = direction == "higher"
        best_obs = max(
            valid_obs,
            key=lambda o: (
                float(o.measurement.value or 0.0) if higher else -float(o.measurement.value or 0.0)
            ),
        )
        best_val = float(best_obs.measurement.value or 0.0)
        gain = improvement_percent(best_obs.measurement, base) if base is not None else None
        gain_str = (
            f" ({format_improvement_percent(gain)} vs #{base.source.exploration_id})"
            if (gain is not None and base is not None)
            else ""
        )
        base_str = (
            f"{base.value:g} {unit} (#{base.source.exploration_id})" if base is not None else "n/a"
        )
        rows.append(
            f"- `{condition}` / `{metric}` ({direction} better): "
            f"baseline={base_str} | best={best_val:g} {unit} on #{best_obs.exploration_id}{gain_str}"
        )
        if base is not None:
            for obs in valid_obs:
                obs_gain = improvement_percent(obs.measurement, base)
                if obs_gain is not None:
                    prev = best_gain_by_item.get(obs.exploration_id)
                    if prev is None or obs_gain > prev:
                        best_gain_by_item[obs.exploration_id] = obs_gain
    return rows or ["- Valid comparable measurements: none recorded yet"], best_gain_by_item


def read_raw_experiment_outcome_line(pool: ExplorationPool, item: ExplorationItem) -> str:
    """Read raw commands/status from `<item>/experiment_report.json` without narrative prose."""
    eid = item.exploration_id
    if not eid:
        return "no exploration_id"
    report_json = pool.item_file(eid, EXPERIMENT_REPORT_FILENAME, name=item.name)
    cmd_count = 0
    if report_json.is_file():
        with suppress(OSError, json.JSONDecodeError):
            payload = json.loads(report_json.read_text(encoding="utf-8"))
            if isinstance(payload, Mapping):
                cmds = payload.get("experiment_commands")
                if isinstance(cmds, list):
                    cmd_count = len(cmds)
    if not item.measurements:
        return f"measurements=0 (commands_logged={cmd_count})"
    parts = []
    for m in item.measurements[:4]:
        val_txt = f"{m.value:g} {m.unit}" if m.value is not None else "null"
        parts.append(f"{m.condition}/{m.metric}:{m.status}={val_txt} (evidence={m.evidence})")
    return f"commands={cmd_count} | " + "; ".join(parts)


def build_zero_prose_telemetry_header(
    session_directory: Path,
    *,
    candidate_ids: Sequence[str] = (),
    pulses: Sequence[MemberInFlightPulse] = (),
    wake_reasons: Sequence[str] = (),
    prior_expectation: Mapping[str, object] | None = None,
    first_lap_summary: Mapping[str, object] | None = None,
    network_reachability: str | None = None,
    principle_reanchor_paths: Sequence[str] = (),
) -> str:
    """Render an objective, prose-free physical telemetry header for blind review and oversight."""
    resolved = session_directory.expanduser().resolve()
    db_path = resolved / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
    items: list[ExplorationItem] = []
    pool: ExplorationPool | None = None
    if db_path.is_file():
        with suppress(Exception):
            pool = ExplorationPool(resolved, read_only=True)
            items = pool.list()
    usage = collect_session_usage(resolved, items=items)
    metrics = collect_session_telemetry_metrics(
        resolved,
        pulses=pulses,
        network_reachability=network_reachability,
    )
    frontier_rows, gain_by_item = summarize_frontier_ledger(items)

    settled_candidates = [
        it
        for it in items
        if it.exploration_id != BASELINE_ID and it.status in ("mature", "retired")
    ]
    mature_candidates = [it for it in settled_candidates if it.status == "mature"]
    promo_rate = (
        f"{len(mature_candidates)}/{len(settled_candidates)}" if settled_candidates else "0/0"
    )

    lines = [
        "## Zero-Prose Physical Telemetry Header (Inspect Raw Code & Artifacts Before Any Author Text)",
        f"- Session: `{resolved.name}` | Active elapsed: {usage.active_seconds or 0}s | "
        f"Total LLM usage: {format_token_count(usage.total.total_tokens)} tokens "
        f"({format_usd(usage.total.cost_usd)}) | Candidate promotion rate: {promo_rate}",
    ]
    if wake_reasons:
        lines.append("- Trigger signals: " + ", ".join(f"`{r}`" for r in wake_reasons))

    if prior_expectation:
        lines.extend(format_checkin_reconciliation_lines(metrics, prior_expectation))

    budget_left = coerce_int(metrics["budget_remaining_seconds"])
    budget_left_txt = f"{budget_left}s" if budget_left >= 0 else "unbounded"
    slot_comp = (
        ", ".join(f"{p.member}={p.compaction_events}" for p in pulses if p.compaction_events > 0)
        or "none"
    )
    recent_mechs = (
        ", ".join(
            f"#{it.exploration_id}:{(it.mechanism_family.strip() or 'unspecified')}"
            for it in settled_candidates[-5:]
        )
        or "none"
    )
    lines.extend(
        [
            "### [PACE & BUDGET] / [RESEARCH & READ HYGIENE] / [FRONTIER DIVERSITY]",
            f"- [PACE & BUDGET] elapsed={metrics['elapsed_seconds']}s | budget_remaining={budget_left_txt} | "
            f"pace={metrics['pace_settled_per_min']}/min | settled_node_p50={metrics['node_duration_p50_sec']}s | "
            f"slot_compactions=[{slot_comp}]",
            f"- [RESEARCH & READ HYGIENE] network=`{metrics['network_reachability']}` | "
            f"study_rounds={metrics['study_rounds']} | cached_fulltext_papers={metrics['cached_fulltext_papers']} | "
            f"cached_repos={metrics['cached_external_repos']} | profile_external_urls={metrics['profile_external_urls']} | "
            f"ext_research_calls={metrics['external_research_calls']} | ext_fetch_cmds={metrics['external_fetch_commands']} | "
            f"micro_slice_ratio={metrics['micro_slice_ratio']} ({metrics['micro_slice_reads']}/{metrics['file_slice_reads']}) | "
            f"visual_asset_reads={metrics['visual_asset_reads']}/{metrics['visual_assets_generated']} | "
            f"compactions_since_principle_read={metrics['compactions_since_principle_read']} | "
            f"calls_since_principle_read={metrics['max_calls_since_principle_read']}",
            f"- [FRONTIER DIVERSITY & STAGNATION] distinct_mechanism_families={metrics['distinct_mechanism_families']} | "
            f"untested_corpus_leads={metrics['untested_corpus_leads']} | "
            f"settled_since_primary_advance={metrics['settled_since_primary_advance']} | "
            f"mature_non_baseline={metrics['mature_non_baseline']} | "
            f"recent_mechanisms=[{recent_mechs}]",
        ]
    )
    baseline_item = next((it for it in items if it.exploration_id == BASELINE_ID), None)
    base_ws_lines: int | None = None
    if baseline_item and baseline_item.code_workspace_path:
        base_fp = collect_workspace_code_footprint(Path(baseline_item.code_workspace_path))
        if coerce_int(base_fp["source_files"]) > 0:
            base_ws_lines = coerce_int(base_fp["total_lines"])
    lead_item = next(
        (
            it
            for it in reversed(items)
            if it.exploration_id != BASELINE_ID
            and it.status in ("mature", "exploring", "queued_for_experiment")
            and it.code_workspace_path
            and Path(it.code_workspace_path).is_dir()
        ),
        baseline_item,
    )
    shared_dir = resolved / SHARED_DIR_NAME
    recent_shared = list_recent_shared_files(shared_dir)
    recent_shared_txt = f" | recent_shared=[{', '.join(recent_shared)}]" if recent_shared else ""
    if lead_item is not None and lead_item.code_workspace_path:
        fp = collect_workspace_code_footprint(
            Path(lead_item.code_workspace_path),
            shared_directory=shared_dir,
            baseline_total_lines=base_ws_lines,
        )
        raw_top = fp["top_largest_files"]
        top_txt = (
            ", ".join(f"{name}:{cnt}L" for name, cnt in raw_top)
            if isinstance(raw_top, list) and raw_top
            else "none"
        )
        delta_val = fp["delta_vs_baseline_lines"]
        delta_txt = (
            f" (vs_#0={'+' if int(delta_val) >= 0 else ''}{delta_val}L)"
            if isinstance(delta_val, int)
            else ""
        )
        lines.append(
            f"- [WORKSPACE CODE FOOTPRINT] node=`#{lead_item.exploration_id}` | "
            f"source_files={fp['source_files']} | total_lines={fp['total_lines']}{delta_txt} | "
            f"largest_files=[{top_txt}] | shared_files={fp['shared_files']} ({fp['shared_total_lines']}L){recent_shared_txt}"
        )
    elif shared_dir.is_dir():
        fp = collect_workspace_code_footprint(None, shared_directory=shared_dir)
        lines.append(
            f"- [WORKSPACE CODE FOOTPRINT] shared_files={fp['shared_files']} ({fp['shared_total_lines']}L){recent_shared_txt}"
        )
    reanchor_members = [p.member for p in pulses if p.compactions_since_principle_read >= 1]
    if reanchor_members:
        paths_txt = (
            ", ".join(f"`{p}`" for p in principle_reanchor_paths)
            or "primary principles & `shared/operator_intent.md`"
        )
        lines.append(
            f"- [PRINCIPLE RE-ANCHOR DUE] members={reanchor_members} compacted without re-reading {paths_txt}"
        )
    if first_lap_summary:
        lines.append(
            "- [FIRST-LAP HYPOTHESIS] "
            f"workflow=`{first_lap_summary.get('switched_workflow_dir', '')}` | "
            f"target_mechanism={first_lap_summary.get('target_mechanism', '')} | "
            f"expected={first_lap_summary.get('expected_observable_delta', '')} | "
            f"falsification={first_lap_summary.get('falsification_signal', '')} | "
            f"horizon={first_lap_summary.get('verification_horizon_sec', 0)}s | "
            f"slots_on_active_workflow={first_lap_summary.get('slots_on_active_workflow', 0)} | "
            f"slots_pinned_to_legacy_workflow={first_lap_summary.get('slots_pinned_to_legacy_workflow', 0)}"
        )

    lines.append("### Frontier vs `#0` Baseline Ledger")
    lines.extend(frontier_rows)

    target_set = {str(cid) for cid in candidate_ids if str(cid).strip()}
    inspected_items = (
        [it for it in items if it.exploration_id in target_set]
        if target_set
        else [it for it in items if it.status in ACTIVE_EXPLORATION_STATUSES or it in items[-4:]]
    )
    if inspected_items and pool is not None:
        lines.append(
            "### Raw Node Cost, Workspace Diff (`git diff --numstat`) & Measurement Exit Ledger"
        )
        for item in inspected_items:
            eid = item.exploration_id or "?"
            node_usage = usage.by_node.get(eid)
            tok_txt = format_token_count(node_usage.total_tokens) if node_usage else "0"
            usd_val = node_usage.cost_usd if node_usage else 0.0
            gain = gain_by_item.get(eid)
            cost_per_pct = (
                f", cost/1%={format_usd(usd_val / gain)}"
                if (gain is not None and gain > 0.01 and usd_val > 0)
                else ""
            )
            dur_s = item.node_duration_seconds(usage.active_seconds)
            dur_txt = f"{dur_s:.1f}s" if dur_s is not None else "0.0s"
            lines.append(
                f"- Node `#{eid}` (`status={item.status}`, `parents={list(item.parent_exploration_ids)}`, "
                f"`adopted_conditions={list(item.adopted_conditions)}`): "
                f"active_time={dur_txt}, tokens={tok_txt}, cost={format_usd(usd_val)}{cost_per_pct}"
            )
            lines.append(f"  raw_eval: {read_raw_experiment_outcome_line(pool, item)}")
            if item.code_workspace_path:
                for diff_line in collect_workspace_numstat_lines(Path(item.code_workspace_path)):
                    lines.append("  " + diff_line)

    if pulses:
        lines.append(
            "### Live In-Flight Member Pulses (Incremental JSONL & Unprobed Diff Telemetry)"
        )
        for pulse in pulses:
            degraded_tag = (
                " [DEGRADED: multi-compaction context rot]" if pulse.compaction_events >= 2 else ""
            )
            lines.append(
                f"- `{pulse.member}` (`state={pulse.state}`, `step={pulse.step}`, `items={list(pulse.item_ids)}`){degraded_tag}: "
                f"tokens={format_token_count(pulse.active_tokens)}, calls={pulse.call_count}, compactions={pulse.compaction_events}, "
                f"tools(read={pulse.read_calls}, write={pulse.write_calls}, exec={pulse.exec_calls}, mcp={pulse.mcp_calls}, "
                f"ext_research={pulse.external_research_calls}, ext_fetch={pulse.external_fetch_commands}, "
                f"micro_slice={pulse.micro_slice_reads}/{pulse.file_slice_reads}, vis_reads={pulse.visual_asset_reads}/{pulse.visual_assets_generated}, "
                f"comp_since_principle={pulse.compactions_since_principle_read}), "
                f"unprobed_writes={pulse.writes_since_last_exec}, error_streak={pulse.consecutive_tool_error_streak}, "
                f"diff=+{pulse.workspace_added_lines}/-{pulse.workspace_deleted_lines} across {pulse.workspace_files_changed} file(s) "
                f"(+{pulse.workspace_untracked_files} untracked)"
            )
    return "\n".join(lines)


def build_global_situation_snapshot(workflow: TaskPoolWorkflow) -> str:
    """Build a zero-LLM read-only global Stigmergy snapshot for `Coordinator` operator turns."""
    session_dir = workflow.session_directory
    items = (
        workflow.exploration_pool.list()
        if not workflow.exploration_pool.read_only
        or (session_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME).is_file()
        else []
    )
    usage = workflow.cached_usage_summary or collect_session_usage(session_dir, items=items)
    budgets = read_task_budgets(session_dir)
    stop = read_task_stop(session_dir)
    frontier_rows, _ = summarize_frontier_ledger(items)

    status_counts: dict[str, int] = {}
    recent_retired: list[str] = []
    for item in items:
        status_counts[item.status] = status_counts.get(item.status, 0) + 1
        if item.status == "retired" and item.exploration_id != BASELINE_ID:
            reason = " ".join((item.branch_stop_reason or "falsified or retired").split())[:140]
            recent_retired.append(f"- `#{item.exploration_id}` ({item.name}): {reason}")

    budget_parts = [
        f"elapsed={workflow.task.elapsed_seconds:.0f}s"
        + (f"/{budgets.time_budget:.0f}s" if budgets.time_budget else ""),
        f"tokens={format_token_count(usage.total.total_tokens)}"
        + (f"/{format_token_count(budgets.token_budget)}" if budgets.token_budget else ""),
        f"cost={format_usd(usage.total.cost_usd)}"
        + (f"/{format_usd(budgets.cost_budget)}" if budgets.cost_budget else ""),
    ]

    agent_lines: list[str] = []
    states_file = session_dir / WorkflowConfig.RUNTIME_DIR_NAME / "agent_states.json"
    if states_file.is_file():
        with suppress(OSError, json.JSONDecodeError):
            payload = json.loads(states_file.read_text(encoding="utf-8"))
            raw_agents = payload.get("members") if isinstance(payload, Mapping) else None
            if isinstance(raw_agents, list):
                for entry in raw_agents:
                    if isinstance(entry, Mapping) and entry.get("role") != "Coordinator":
                        agent_lines.append(
                            f"- `{entry.get('workgroup')}/{entry.get('agent')}` "
                            f"(`{entry.get('role')}`): state=`{entry.get('state')}`, "
                            f"step=`{entry.get('step') or 'idle'}`, items={entry.get('item_ids') or []}"
                        )

    kb = KnowledgeBase(session_dir, builtin_roots=workflow.knowledge_base_dirs)
    session_kb_entries = len(kb.list_session("knowledge")) + len(kb.list_session("meta-knowledge"))
    wd_count = len(WatchdogReports(session_dir).list())

    lines = [
        "## Live Global Situation Blackboard (Read-Only Stigmergy Snapshot)",
        f"- Budgets & spend: {' | '.join(budget_parts)}",
        "- Lineage counts: "
        + (", ".join(f"{k}={v}" for k, v in sorted(status_counts.items())) or "empty")
        + f" | Session KB articles: {session_kb_entries} | Watchdog reviews: {wd_count}",
    ]
    if stop is not None:
        lines.append(f"- Recorded stop: `{stop.cause}` ({stop.reason})")
    lines.append("### `#0` Baseline vs Active Frontier")
    lines.extend(frontier_rows)
    if agent_lines:
        lines.append("### Live Team Slots & Current Small-Step States")
        lines.extend(agent_lines)
    if recent_retired:
        lines.append("### Recent Falsified / Retired Branches")
        lines.extend(recent_retired[-4:])
    return "\n".join(lines)
