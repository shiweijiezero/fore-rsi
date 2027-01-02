# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Bounded human-readable Markdown index writer for `<session>/explorations/exploration_map.md`."""

from __future__ import annotations

import ast
import json
import re
import stat
from collections import Counter
from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from contextlib import suppress
from pathlib import Path

from forersi.agent_runtimes.usage.summary import (
    SessionUsageSummary,
    format_token_count,
    normalize_harness_usage_map,
)
from forersi.utils.math_text import contains_cjk
from forersi.utils.paths import AGENT_ACCESSIBLE_DIR_MODE, write_private_text
from forersi.workflow_runtimes.exploration_pool import (
    ACTIVE_EXPLORATION_STATUSES,
    EXPLORATION_RECORD_FILENAME,
    ExplorationItem,
    ExplorationItemStatus,
    ExplorationPool,
    collect_workspace_code_footprint,
    find_unabsorbed_adoptable_nodes,
    format_seconds,
    format_synthesis_cadence_summary,
    resolve_top_level_root_map,
)
from forersi.workflow_runtimes.exploration_pool.lineage_queries import (
    UnabsorbedAdoptableNodes,
    build_comparison_catalog,
)
from forersi.workflow_runtimes.exploration_pool.task_state import (
    ExplorationCadencePolicy,
    read_reference_landmarks,
    resolve_exploration_cadence_policy,
)
from forersi.workflow_runtimes.knowledge.store import KnowledgeStore
from forersi.workflow_runtimes.monitoring.budget_pacing import (
    resolve_effective_session_budget_and_usage,
)
from forersi.workflow_runtimes.monitoring.session_snapshot import (
    extract_dead_end_triples,
    read_agent_state_rows,
)
from forersi.workflow_runtimes.workspaces.provisioning import (
    is_imported_code_snapshot,
    is_populated_checkout_directory,
)

from . import (
    BASELINE_ID,
    CatalogMetricEntry,
    ComparisonKey,
    compact_report_cell,
    compute_ancestors_map,
    extract_unmatched_catalog_landmarks,
    format_catalog_external_anchor_clauses,
    format_catalog_metric_value,
    format_catalog_unbeaten_streak,
    format_report_outcome,
    parse_catalog_entries,
    resolve_catalog_leader_ids,
)
from .frontier_lineage import (
    FrontierMetricSummary,
    format_mature_brief_metrics,
    is_stepping_stone_mature,
    rank_mature_frontier_nodes,
    render_frontier_lineage_graph,
    summarize_frontier_metrics,
    summarize_item_code_footprint,
)

__all__ = [
    "EXPLORATION_MAP_FILENAME",
    "MAX_EXPLORATION_MAP_BYTES",
    "write_exploration_map",
]

EXPLORATION_MAP_FILENAME = "exploration_map.md"
MAX_EXPLORATION_MAP_BYTES = 65_536
MAX_MAP_CATALOG_ITEMS = 20
MAX_MAP_CAUSAL_ROWS = 28
MAX_MAP_GRAPH_LINES = 48
MAX_MAP_MATURE_ITEMS = 20
MAX_MAP_REFERENCE_ITEMS = 12
MAX_MAP_ACTIVE_ITEMS = 16
MAX_MAP_SETTLED_ITEMS = 16
MAX_MAP_UNMERGED_LEAVES = 16
MAX_MAP_SYNTHESIS_ATTEMPTS = 12
MAX_MAP_KNOWLEDGE_ENTRIES = 12
MAX_MAP_INFRA_ENTRIES = 10

_INFRA_INDEX_SUFFIXES: frozenset[str] = frozenset({".py", ".sh", ".md"})
_INFRA_HTML_COMMENT_RE = re.compile(r"<!--.*?-->", re.DOTALL)

_MAX_GOAL_CHARS = 800
_MAX_NODE_NAME_CHARS = 64
_MAX_NODE_DESC_CHARS = 95
_MAX_NODE_METRICS_CHARS = 110
_MAX_ACTIVE_DESC_CHARS = 140
_MAX_SETTLED_NOTE_CHARS = 95

_ACTIVE_STATUS_PRIORITY: Mapping[str, int] = {
    "pending_confirmation": 0,
    "experimenting": 1,
    "queued_for_experiment": 2,
    "exploring": 3,
    "approved": 4,
    "selecting": 5,
}


def write_exploration_map(
    pool: ExplorationPool,
    goal: str,
    *,
    outcome: str | None = None,
    items: Sequence[ExplorationItem] | None = None,
    usage: SessionUsageSummary | None = None,
    knowledge_store: KnowledgeStore | None = None,
    filename: str = EXPLORATION_MAP_FILENAME,
) -> Path:
    """Write a single-pass structurally bounded `<session>/explorations/exploration_map.md`."""
    directory = pool.directory.parent
    pool.directory.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    map_path = pool.directory / filename

    resolved = list(items) if items is not None else pool.list()
    is_zh = contains_cjk(goal)
    counts: Counter[ExplorationItemStatus] = Counter(it.status for it in resolved)
    active_count = sum(counts[st] for st in ACTIVE_EXPLORATION_STATUSES)
    budget_line = _format_budget_line(directory, pool=pool, usage=usage, is_zh=is_zh)
    exec_line: str | None = None
    cadence = resolve_exploration_cadence_policy(directory)
    cadence_line = (
        f"探索与合流节律策略：{cadence.format_summary(is_zh=True)}"
        if is_zh
        else f"Exploration cadence policy: {cadence.format_summary(is_zh=False)}"
    )

    raw_catalog = list(
        build_comparison_catalog(resolved, landmarks=read_reference_landmarks(directory))
    )
    catalog = parse_catalog_entries(raw_catalog)
    unmatched_landmarks = extract_unmatched_catalog_landmarks(raw_catalog)
    valid_leaders, ref_leaders = resolve_catalog_leader_ids(catalog)
    all_leaders = valid_leaders | ref_leaders
    ancestors = compute_ancestors_map(resolved)
    metrics = summarize_frontier_metrics(resolved)
    mature = [it for it in resolved if it.status == "mature" and it.exploration_id is not None]
    reference = [
        it for it in resolved if it.status == "reference" and it.exploration_id is not None
    ]
    footprints = {
        it.exploration_id: summarize_item_code_footprint(it)
        for it in (*mature, *reference)
        if it.exploration_id is not None
    }
    selected_mature = [
        *[it for it in mature if it.exploration_id == BASELINE_ID],
        *rank_mature_frontier_nodes(
            resolved, metrics=metrics, include_baseline=False, footprint_cache=footprints
        ),
    ]
    ranked_mature_ids = tuple(
        it.exploration_id for it in selected_mature if it.exploration_id is not None
    )

    active = [it for it in resolved if it.status in ACTIVE_EXPLORATION_STATUSES]
    by_id = {it.exploration_id: it for it in resolved if it.exploration_id is not None}
    imported_ids = frozenset(
        eid
        for eid, it in by_id.items()
        if it.status == "retired" and is_imported_code_snapshot(pool, it)
    )
    settled = [
        it
        for it in resolved
        if it.status in ("retired", "rejected") and it.exploration_id is not None
    ]
    kb = knowledge_store if knowledge_store is not None else KnowledgeStore(directory)

    root_map = resolve_top_level_root_map(resolved)
    unabs = find_unabsorbed_adoptable_nodes(resolved)
    unabs_ids = {
        it.exploration_id
        for it in (*unabs.stepping_stones, *unabs.orthogonal_mature)
        if it.exploration_id is not None
    }
    displayed_mature = _select_bounded_nodes(
        selected_mature,
        limit=MAX_MAP_MATURE_ITEMS,
        pinned_ids={BASELINE_ID, *valid_leaders, *metrics.pareto_ids, *unabs_ids},
    )
    displayed_reference = _select_bounded_nodes(
        list(reversed(reference)),
        limit=MAX_MAP_REFERENCE_ITEMS,
        pinned_ids={*ref_leaders, *unabs_ids},
    )
    displayed_settled = _select_bounded_nodes(
        list(reversed(settled)),
        limit=MAX_MAP_SETTLED_ITEMS,
        pinned_ids=imported_ids,
    )
    workspace_hints: dict[str, str] = {
        it.exploration_id: _workspace_hint(pool, directory, it, footprints.get(it.exploration_id))
        for it in (*displayed_mature, *displayed_reference, *displayed_settled)
        if it.exploration_id is not None
    }
    spot_check_ids = _read_active_spot_check_node_ids(directory)
    unbound_study_lines = _read_unbound_study_seats(directory, is_zh=is_zh)
    target_metric_order = _collect_target_metric_priority(resolved)

    lines = _render_header(
        goal,
        len(resolved),
        counts,
        active_count,
        budget_line,
        exec_line,
        cadence_line,
        outcome,
        _MAX_GOAL_CHARS,
        is_zh,
    )
    lines.extend(
        _render_hot_index(
            resolved,
            by_id,
            directory,
            is_zh,
            root_map=root_map,
            unabs=unabs,
            metrics=metrics,
            leader_ids=all_leaders,
        )
    )
    lines.extend(
        _render_catalog(
            catalog,
            MAX_MAP_CATALOG_ITEMS,
            is_zh,
            unmatched_landmarks=unmatched_landmarks,
            target_metric_order=target_metric_order,
        )
    )
    lines.extend(
        _render_causal_table(
            resolved,
            metrics=metrics,
            leader_ids=all_leaders,
            limit=MAX_MAP_CAUSAL_ROWS,
            is_zh=is_zh,
            root_map=root_map,
            spot_check_ids=spot_check_ids,
            target_metric_order=target_metric_order,
        )
    )
    lines.extend(
        render_frontier_lineage_graph(
            resolved,
            ancestors_by_id=ancestors,
            pareto_ids=metrics.pareto_ids,
            leader_ids=valid_leaders,
            reference_leader_ids=ref_leaders,
            imported_snapshot_ids=imported_ids,
            ranked_mature_ids=ranked_mature_ids,
            is_zh=is_zh,
            max_tree_lines=MAX_MAP_GRAPH_LINES,
        )
    )
    lines.extend(
        _render_mature_lines(
            displayed_mature,
            len(selected_mature),
            pool,
            directory,
            metrics,
            workspace_hints,
            is_zh,
        )
    )
    lines.extend(
        _render_reference_lines(
            displayed_reference,
            len(reference),
            pool,
            directory,
            metrics,
            workspace_hints,
            is_zh,
        )
    )
    lines.extend(
        _render_active_lines(
            active,
            is_zh,
            spot_check_ids=spot_check_ids,
            unbound_study_lines=unbound_study_lines,
        )
    )
    lines.extend(
        _render_settled_lines(
            displayed_settled,
            len(settled),
            pool,
            directory,
            imported_ids,
            workspace_hints,
            is_zh,
        )
    )
    lines.extend(
        _render_synthesis_lines(
            resolved,
            mature_items=mature,
            ancestors_by_id=ancestors,
            pool=pool,
            is_zh=is_zh,
            unabs=unabs,
            cadence_policy=cadence,
        )
    )
    lines.extend(
        _render_footprint_lines(
            resolved,
            selected_mature=selected_mature,
            reference_items=reference,
            valid_leaders=valid_leaders,
            footprints=footprints,
            is_zh=is_zh,
        )
    )
    lines.extend(
        _render_knowledge_lines(
            kb,
            directory,
            is_zh,
            MAX_MAP_KNOWLEDGE_ENTRIES,
        )
    )
    lines.extend(
        _render_shared_infra_lines(
            directory,
            is_zh=is_zh,
            limit=MAX_MAP_INFRA_ENTRIES,
        )
    )

    rendered = "\n".join(lines).rstrip() + "\n"
    if len(rendered.encode("utf-8")) > MAX_EXPLORATION_MAP_BYTES:
        rendered = _trim_to_byte_budget(rendered, is_zh=is_zh)
    write_private_text(map_path, rendered)
    return map_path


def _read_active_spot_check_node_ids(session_dir: Path) -> frozenset[str]:
    """Return node IDs currently under non-blocking Checker spot-check (read-only projection)."""
    ids: set[str] = set()
    for row in read_agent_state_rows(session_dir, include_subworkflows=True):
        state = str(row.get("state") or "").strip().lower()
        step = str(row.get("step") or "").strip().lower()
        if state not in ("running", "queued") or step not in ("spot_check_node", "spot_check"):
            continue
        raw_ids = row.get("item_ids")
        if isinstance(raw_ids, list):
            for cid in raw_ids:
                cleaned = str(cid or "").strip().lstrip("#")
                if cleaned:
                    ids.add(cleaned)
    return frozenset(ids)


def _read_unbound_study_seats(session_dir: Path, *, is_zh: bool) -> list[str]:
    """Return concise lines for active unbound Explorer seats currently in `study` or `reflect`."""
    ckpt_feedbacks: dict[str, str] = {}
    ckpt_agents: list[str] = []
    ckpt_path = session_dir / "runtime" / "workflow" / "checkpoint.json"
    if ckpt_path.is_file():
        with suppress(OSError, UnicodeError, json.JSONDecodeError):
            raw_ckpt = json.loads(ckpt_path.read_text(encoding="utf-8"))
            if isinstance(raw_ckpt, Mapping):
                raw_fb = raw_ckpt.get("slot_feedbacks")
                if isinstance(raw_fb, Mapping):
                    ckpt_feedbacks = {
                        str(k): str(v)
                        for k, v in raw_fb.items()
                        if isinstance(v, str) and v.strip()
                    }
                raw_agents = raw_ckpt.get("explorer_pool_agents")
                if isinstance(raw_agents, list):
                    ckpt_agents = [str(a) for a in raw_agents if isinstance(a, str)]

    lines: list[str] = []
    for row in read_agent_state_rows(session_dir, include_subworkflows=False):
        wg = str(row.get("workgroup") or "").strip().lower()
        if wg != "explorers":
            continue
        state = str(row.get("state") or "").strip().lower()
        if state not in ("running", "queued"):
            continue
        raw_ids = row.get("item_ids")
        if isinstance(raw_ids, list) and any(str(cid or "").strip() for cid in raw_ids):
            continue
        step = str(row.get("step") or "").strip().lower() or "study"
        if step not in ("study", "reflect"):
            continue
        member = str(row.get("member") or row.get("agent") or "").strip()
        agent_short = str(row.get("agent") or member.rsplit("/", 1)[-1]).strip()
        if not member:
            continue
        focus = ""
        if agent_short in ckpt_agents:
            slot_idx = ckpt_agents.index(agent_short)
            focus = ckpt_feedbacks.get(f"slot:{slot_idx}", "")
        focus_clean = compact_report_cell(focus, max_chars=96) if focus else ""
        if is_zh:
            suffix = f"：{focus_clean}" if focus_clean else ""
            lines.append(f"- `{member}`（在途未建节点 `{step}`）{suffix}")
        else:
            suffix = f": {focus_clean}" if focus_clean else ""
            lines.append(f"- `{member}` (unbound `{step}`){suffix}")
    return lines


def _collect_target_metric_priority(items: Sequence[ExplorationItem]) -> tuple[ComparisonKey, ...]:
    """Return deduplicated declared `target_metrics` keys in priority order (non-rejected items first)."""
    ordered: list[ComparisonKey] = []
    seen: set[ComparisonKey] = set()
    prioritized = [
        *[it for it in items if it.exploration_id == BASELINE_ID and it.status != "rejected"],
        *[it for it in items if it.exploration_id != BASELINE_ID and it.status != "rejected"],
    ]
    for it in prioritized:
        for tm in it.target_metrics:
            key = tm.comparison_key()
            if key not in seen:
                seen.add(key)
                ordered.append(key)
    return tuple(ordered)


def _metric_priority_rank(
    key: ComparisonKey,
    target_order: Sequence[ComparisonKey],
) -> tuple[int, int, ComparisonKey]:
    """Rank `key` by `target_metrics` declaration order (exact -> cond+metric -> metric -> other)."""
    if not target_order:
        return (3, 0, key)
    k_cond = key[0].strip().lower()
    k_metric = key[1].strip().lower()
    best: tuple[int, int] | None = None
    for idx, tkey in enumerate(target_order):
        if key == tkey:
            cand = (0, idx)
        elif (k_cond, k_metric) == (tkey[0].strip().lower(), tkey[1].strip().lower()):
            cand = (1, idx)
        elif k_metric == tkey[1].strip().lower():
            cand = (2, idx)
        else:
            continue
        if best is None or cand < best:
            best = cand
    if best is not None:
        return (best[0], best[1], key)
    return (3, len(target_order), key)


def _select_bounded_nodes(
    items: Sequence[ExplorationItem],
    *,
    limit: int,
    pinned_ids: AbstractSet[str],
) -> list[ExplorationItem]:
    """Select up to `limit` items in input priority order, pinning frontier/unabsorbed nodes first."""
    if len(items) <= limit:
        return list(items)
    pinned = [
        it for it in items if it.exploration_id is not None and it.exploration_id in pinned_ids
    ]
    if len(pinned) >= limit:
        return pinned[:limit]
    keep = {it.exploration_id for it in pinned if it.exploration_id is not None}
    for it in items:
        if len(keep) >= limit:
            break
        if it.exploration_id is not None:
            keep.add(it.exploration_id)
    return [it for it in items if it.exploration_id is not None and it.exploration_id in keep]


def _render_causal_table(
    items: Sequence[ExplorationItem],
    *,
    metrics: FrontierMetricSummary,
    leader_ids: AbstractSet[str],
    limit: int,
    is_zh: bool,
    root_map: Mapping[str, str] | None = None,
    spot_check_ids: AbstractSet[str] = frozenset(),
    target_metric_order: Sequence[ComparisonKey] = (),
) -> list[str]:
    """Render a compact 5-second objective causal table straight from SQLite exploration rows."""
    ordered = [it for it in items if it.exploration_id is not None]
    if not ordered:
        return []
    if len(ordered) > limit:
        resolved_root_map = (
            root_map if root_map is not None else resolve_top_level_root_map(ordered)
        )
        latest_settled_by_root: dict[str, str] = {}
        for it in ordered:
            eid = it.exploration_id or ""
            if eid != BASELINE_ID and it.status in ("mature", "reference"):
                root_id = resolved_root_map.get(eid) or eid
                latest_settled_by_root[root_id] = eid

        keep: set[str] = set()

        def _add_until(candidates: Sequence[str], cap: int) -> None:
            for cid in candidates:
                if len(keep) >= cap:
                    break
                if cid:
                    keep.add(cid)

        _add_until(
            [it.exploration_id for it in ordered if it.exploration_id == BASELINE_ID],
            limit,
        )
        _add_until(
            [
                it.exploration_id
                for it in ordered
                if it.exploration_id is not None
                and (it.exploration_id in leader_ids or it.exploration_id in metrics.pareto_ids)
            ],
            limit,
        )
        settled_root_tips = [
            eid for eid in reversed(list(latest_settled_by_root.values())) if eid not in keep
        ]
        active_prioritized = [
            it.exploration_id
            for _, it in sorted(
                (
                    (idx, it)
                    for idx, it in enumerate(ordered)
                    if it.exploration_id is not None and it.status in ACTIVE_EXPLORATION_STATUSES
                ),
                key=lambda pair: (_ACTIVE_STATUS_PRIORITY.get(pair[1].status, 6), pair[0]),
            )
            if it.exploration_id is not None
        ]
        # Reserve room for settled root tips so bursts of active branches never crowd out settled roots.
        reserve_for_roots = min(len(settled_root_tips), max(0, limit - len(keep)) // 2)
        _add_until(active_prioritized, max(len(keep), limit - reserve_for_roots))
        _add_until(settled_root_tips, limit)
        _add_until(
            [
                it.exploration_id
                for it in reversed(ordered)
                if it.exploration_id is not None and it.status in ("mature", "reference")
            ],
            limit,
        )
        _add_until(active_prioritized, limit)
        _add_until(
            [it.exploration_id for it in reversed(ordered) if it.exploration_id is not None],
            limit,
        )
        shown = [it for it in ordered if it.exploration_id in keep][:limit]
    else:
        shown = ordered

    lines = [
        "## 探索总览表" if is_zh else "## Exploration Map Table",
        "",
        "| 节点 | 父节点 | 状态 | 方案一句话 | 立项预期 | 客观分项变化 | 官方结论 |"
        if is_zh
        else "| Node | Parents | Status | Approach | Expected | Metric Delta | Official Conclusion |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    for it in shown:
        eid = it.exploration_id or ""
        safe_eid = _escape_table_cell(eid)
        parents = _escape_table_cell(", ".join(f"#{p}" for p in it.parent_exploration_ids) or "—")
        approach = _escape_table_cell(compact_report_cell(it.name or it.description, max_chars=44))
        expected_txt = _escape_table_cell(
            compact_report_cell(it.expected_outcome or "—", max_chars=52)
        )
        nm = metrics.by_node.get(eid)
        if nm and nm.headlines:
            if target_metric_order and len(nm.oriented) == len(nm.headlines):
                ordered_headlines = [
                    headline
                    for _, headline in sorted(
                        zip(nm.oriented.keys(), nm.headlines, strict=True),
                        key=lambda pair: _metric_priority_rank(pair[0], target_metric_order),
                    )
                ]
            else:
                ordered_headlines = list(nm.headlines)
            metric_txt = compact_report_cell("; ".join(ordered_headlines[:2]), max_chars=72)
        elif it.status == "reference":
            metric_txt = compact_report_cell(
                format_mature_brief_metrics(eid, item=it, metrics=metrics, is_zh=is_zh),
                max_chars=72,
            )
        else:
            metric_txt = compact_report_cell(it.experiment_summary or "—", max_chars=48)
        conclusion_raw = (
            it.checker_conclusion
            or (it.branch_stop_reason if it.checker_name else None)
            or (
                ("Checker 已批准入树" if is_zh else "Checker approved")
                if it.status in ("mature", "reference") and it.checker_name
                else (
                    it.branch_stop_reason
                    or (
                        ("待 Checker 审核" if is_zh else "pending Checker review")
                        if it.status == "pending_confirmation"
                        else "—"
                    )
                )
            )
        )
        conclusion = _escape_table_cell(compact_report_cell(conclusion_raw, max_chars=72))
        status_cell = f"`{it.status}`" + (
            (" (抽检中)" if is_zh else " (spot-checking)") if eid in spot_check_ids else ""
        )
        lines.append(
            f"| `#{safe_eid}` | {parents} | {status_cell} | {approach} | {expected_txt} | {_escape_table_cell(metric_txt)} | {conclusion} |"
        )
    if len(ordered) > len(shown):
        om = len(ordered) - len(shown)
        lines.append("")
        lines.append(
            f"（其余 {om} 个历史节点已折叠，完整记录详见 `explorations/lineage.sqlite3`。）"
            if is_zh
            else f"({om} earlier nodes folded; query `explorations/lineage.sqlite3` for full history.)"
        )
    lines.append("")
    return lines


def _balance_backticks(text: str) -> str:
    if text.count("`") % 2 == 0:
        return text
    for suffix in ("...", "…"):
        if text.endswith(suffix):
            stem = text[: -len(suffix)]
            if stem.endswith("`"):
                return stem[:-1] + suffix
            return f"{stem}`{suffix}"
    if text.endswith("`"):
        return text[:-1]
    return f"{text}`"


def _escape_table_cell(text: str) -> str:
    collapsed = " ".join(text.split())
    escaped = re.sub(r"(?<!\\)((?:\\\\)*)\|", r"\1\\|", collapsed)
    return _balance_backticks(escaped)


def _trim_to_byte_budget(rendered: str, *, is_zh: bool) -> str:
    footer = (
        "\n（完整记录详见 `report.md` 与 `explorations/lineage.sqlite3`。）\n"
        if is_zh
        else "\n(See `report.md` and `explorations/lineage.sqlite3` for full history.)\n"
    )
    footer_bytes = len(footer.encode("utf-8"))
    budget = max(256, MAX_EXPLORATION_MAP_BYTES - footer_bytes)
    out: list[str] = []
    used = 0
    for line in rendered.splitlines():
        sz = len((line + "\n").encode("utf-8"))
        if used + sz > budget:
            break
        out.append(line)
        used += sz
    open_fence_idx: int | None = None
    for idx, line in enumerate(out):
        if line.lstrip().startswith("```"):
            open_fence_idx = idx if open_fence_idx is None else None
    if open_fence_idx is not None:
        del out[open_fence_idx:]
    result = "\n".join(out).rstrip() + footer
    if len(result.encode("utf-8")) > MAX_EXPLORATION_MAP_BYTES:
        result = (
            result.encode("utf-8")[: max(0, MAX_EXPLORATION_MAP_BYTES - footer_bytes)]
            .decode("utf-8", errors="ignore")
            .rstrip()
            + footer
        )
    return result


def _render_header(
    goal: str,
    total: int,
    counts: Counter[ExplorationItemStatus],
    active_count: int,
    budget_line: str | None,
    exec_line: str | None,
    cadence_line: str | None,
    outcome: str | None,
    goal_max_chars: int | None,
    is_zh: bool,
) -> list[str]:
    goal_txt = (
        compact_report_cell(goal.strip(), max_chars=goal_max_chars)
        if goal_max_chars
        else goal.strip()
    )
    lines = [
        "# 会话探索地图" if is_zh else "# Session Exploration Map",
        "",
        f"目标：{goal_txt}" if is_zh else f"Goal: {goal_txt}",
        (
            f"探索池汇总：共 {total} 个节点（成熟 {counts['mature']}、参考 {counts['reference']}、在途 {active_count}、已退役 {counts['retired']}、已驳回 {counts['rejected']}）"
            if is_zh
            else f"Pool summary: {total} total ({counts['mature']} mature, {counts['reference']} reference, {active_count} active, {counts['retired']} retired, {counts['rejected']} rejected)"
        ),
        (
            "目录约定：节点记录 `explorations/<id>/record.md`、节点代码目录 `workspaces/<id>/`、知识目录 `knowledge/`。"
            if is_zh
            else "Directory layout: records `explorations/<id>/record.md`, checkouts `workspaces/<id>/`, knowledge `knowledge/`."
        ),
    ]
    for opt in (budget_line, exec_line, cadence_line):
        if opt:
            lines.append(opt)
    if outcome:
        fmt_out = format_report_outcome(outcome, is_zh=is_zh) or outcome
        lines.append(
            f"当前状态：{compact_report_cell(fmt_out, max_chars=180)}"
            if is_zh
            else f"Outcome: {compact_report_cell(fmt_out, max_chars=180)}"
        )
    lines.append("")
    return lines


def _format_lineage_diversity_line(
    items: Sequence[ExplorationItem],
    by_id: dict[str, ExplorationItem],
    *,
    is_zh: bool,
    root_map: Mapping[str, str] | None = None,
) -> str | None:
    """Summarize active and settled node counts per top-level root above unabsorbed stepping stones."""
    resolved_root_map = root_map if root_map is not None else resolve_top_level_root_map(items)
    if not resolved_root_map:
        return None
    buckets: dict[str, list[int]] = {}
    for it in items:
        eid = it.exploration_id
        if not eid or eid not in resolved_root_map:
            continue
        rid = resolved_root_map[eid]
        counts = buckets.setdefault(rid, [0, 0, 0, 0])
        if it.status in ACTIVE_EXPLORATION_STATUSES:
            counts[0] += 1
        elif it.status == "mature":
            counts[1] += 1
        elif it.status == "reference":
            counts[2] += 1
        elif it.status == "retired":
            counts[3] += 1
    if not buckets:
        return None
    ranked = sorted(
        buckets.items(),
        key=lambda kv: (
            -kv[1][0],
            -(kv[1][1] + kv[1][2]),
            -sum(kv[1]),
            int(kv[0]) if kv[0].isdigit() else 10**9,
            kv[0],
        ),
    )
    parts: list[str] = []
    for rid, (act, mat, ref, ret) in ranked[:6]:
        r_item = by_id.get(rid)
        r_name = compact_report_cell(r_item.name, max_chars=24) if r_item else ""
        tag = f"`#{rid}` ({r_name})" if r_name else f"`#{rid}`"
        if is_zh:
            parts.append(f"{tag}: 在途 {act} / 成熟 {mat} / 参考 {ref} / 已退役 {ret}")
        else:
            parts.append(f"{tag}: {act} active / {mat} mature / {ref} ref / {ret} retired")
    if len(ranked) > 6:
        om = len(ranked) - 6
        parts.append(f"其余 {om} 条顶层分支" if is_zh else f"+{om} more root(s)")
    sep = "；" if is_zh else "; "
    if is_zh:
        return f"- 谱系分布（共 {len(ranked)} 条顶层分支）：{sep.join(parts)}"
    return f"- Lineage distribution ({len(ranked)} top-level roots): {sep.join(parts)}"


def _render_hot_index(
    items: Sequence[ExplorationItem],
    by_id: dict[str, ExplorationItem],
    session_dir: Path,
    is_zh: bool,
    *,
    root_map: Mapping[str, str] | None = None,
    unabs: UnabsorbedAdoptableNodes | None = None,
    metrics: FrontierMetricSummary | None = None,
    leader_ids: AbstractSet[str] = frozenset(),
) -> list[str]:
    _ = session_dir
    rows: list[str] = []
    resolved_root_map = root_map if root_map is not None else resolve_top_level_root_map(items)
    if lineage_line := _format_lineage_diversity_line(
        items, by_id, is_zh=is_zh, root_map=resolved_root_map
    ):
        rows.append(lineage_line)

    # 1) Unextended frontier tips (settled mature/reference leaves with zero non-rejected children).
    parent_ids_with_children: set[str] = set()
    for it in items:
        if it.status == "rejected":
            continue
        for pid in it.parent_exploration_ids:
            clean_pid = pid.strip().lstrip("#")
            if clean_pid:
                parent_ids_with_children.add(clean_pid)
    pareto_set = metrics.pareto_ids if metrics is not None else frozenset()
    frontier_tips = [
        it
        for it in reversed(items)
        if it.exploration_id not in (None, BASELINE_ID)
        and it.status in ("mature", "reference")
        and not it.cleanup_pending
        and it.exploration_id not in parent_ids_with_children
    ]
    if frontier_tips:
        frontier_tips.sort(
            key=lambda it: (
                0 if it.exploration_id in leader_ids else 1,
                0 if it.exploration_id in pareto_set else 1,
                0 if it.status == "mature" else 1,
            )
        )
        tip_tags = ", ".join(
            f"`#{it.exploration_id}` ({compact_report_cell(it.name, max_chars=36)})"
            for it in frontier_tips[:6]
        )
        extra_tips = len(frontier_tips) - min(6, len(frontier_tips))
        if is_zh:
            more = (
                f" 等共 {len(frontier_tips)} 个"
                if extra_tips > 0
                else f"（共 {len(frontier_tips)} 个）"
            )
            rows.append(f"- 未延展前沿末梢{more}：{tip_tags}")
        else:
            more = f" (+{extra_tips} more)" if extra_tips > 0 else ""
            rows.append(f"- Unextended frontier tips ({len(frontier_tips)}): {tip_tags}{more}")

    # 2) Active per-parent crowding count.
    active_by_parent: dict[str, list[str]] = {}
    for it in items:
        eid = it.exploration_id
        if not eid or eid == BASELINE_ID or it.status not in ACTIVE_EXPLORATION_STATUSES:
            continue
        clean_parents = [
            p.strip().lstrip("#")
            for p in dict.fromkeys(it.parent_exploration_ids)
            if isinstance(p, str) and p.strip().lstrip("#")
        ]
        for p_key in clean_parents or ["root"]:
            active_by_parent.setdefault(p_key, []).append(eid)
    if active_by_parent:
        ranked_crowding = sorted(
            active_by_parent.items(),
            key=lambda kv: (-len(kv[1]), int(kv[0]) if kv[0].isdigit() else 10**9, kv[0]),
        )
        crowd_parts: list[str] = []
        for p_key, child_ids in ranked_crowding[:6]:
            p_lbl = "root" if p_key == "root" else f"`#{p_key}`"
            c_txt = ", ".join(f"`#{cid}`" for cid in child_ids[:4]) + (
                f" +{len(child_ids) - 4}" if len(child_ids) > 4 else ""
            )
            if is_zh:
                crowd_parts.append(f"{p_lbl}（{len(child_ids)} 路：{c_txt}）")
            else:
                crowd_parts.append(f"{p_lbl} ({len(child_ids)}: {c_txt})")
        sep = "；" if is_zh else "; "
        rows.append(
            f"- 在途父节点拥挤度：{sep.join(crowd_parts)}"
            if is_zh
            else f"- Active per-parent crowding: {sep.join(crowd_parts)}"
        )

    # 3) Trunk concentration ratio.
    resolved_unabs = unabs if unabs is not None else find_unabsorbed_adoptable_nodes(items)
    if resolved_root_map:
        root_counts = Counter(resolved_root_map.values())
        total_non_base = sum(root_counts.values())
        if total_non_base > 0:
            lead_root = resolved_root_map.get(resolved_unabs.primary_leader_id)
            if lead_root is None:
                lead_root = max(
                    root_counts.items(),
                    key=lambda kv: (kv[1], -(int(kv[0]) if kv[0].isdigit() else 10**9)),
                )[0]
            lead_cnt = root_counts.get(lead_root, 0)
            pct = round(100.0 * lead_cnt / total_non_base)
            if is_zh:
                rows.append(
                    f"- 主干集中度：{lead_cnt}/{total_non_base}（{pct}%）位于顶层分支 `#{lead_root}`（共 {len(root_counts)} 条顶层分支）"
                )
            else:
                rows.append(
                    f"- Trunk concentration: {lead_cnt}/{total_non_base} ({pct}%) under top-level root `#{lead_root}` across {len(root_counts)} root(s)"
                )

    if resolved_unabs.has_any:
        bits = [
            f"{lbl}: {', '.join(f'`#{it.exploration_id}` ({compact_report_cell(it.name, max_chars=_MAX_NODE_NAME_CHARS)})' for it in group[:4])}"
            for lbl, group in (
                (
                    "待合流垫脚石" if is_zh else "stepping stones",
                    resolved_unabs.stepping_stones,
                ),
                (
                    "未合流正交分支" if is_zh else "orthogonal mature",
                    resolved_unabs.orthogonal_mature,
                ),
            )
            if group
        ]
        if bits:
            rows.append(
                f"- 待合流垫脚石与可复用资产（未并入 `#{resolved_unabs.primary_leader_id}`）：{'; '.join(bits)}"
                if is_zh
                else f"- Unabsorbed stepping stones & reusable assets (outside `#{resolved_unabs.primary_leader_id}`): {'; '.join(bits)}"
            )
    if triples := extract_dead_end_triples(items, by_id, limit=10):
        rows.append("- 最近已证伪死路三元组：" if is_zh else "- Recent falsified dead-end triples:")
        rows.extend(f"  {t}" for t in triples)
    return (["## 当前要点" if is_zh else "## Current Snapshot", "", *rows, ""]) if rows else []


def _render_catalog(
    entries: Sequence[CatalogMetricEntry],
    limit: int,
    is_zh: bool,
    *,
    unmatched_landmarks: Sequence[Mapping[str, object]] = (),
    target_metric_order: Sequence[ComparisonKey] = (),
) -> list[str]:
    if not entries and not unmatched_landmarks:
        return []
    op, cp, sep = ("（", "）", "，") if is_zh else (" (", ")", ", ")
    shown = sorted(
        entries,
        key=lambda e: (
            not e.is_canonical_series,
            _metric_priority_rank(
                (e.condition, e.metric, e.unit, e.direction), target_metric_order
            ),
        ),
    )[:limit]

    def _val_u(val: object, unit: str) -> str:
        t, u = format_catalog_metric_value(val), unit.strip()
        return f"{t}{u}" if u == "%" else (f"{t} {u}" if u else t)

    def _bullet(e: CatalogMetricEntry) -> str:
        if e.baseline_value is not None:
            bsrc = (
                (e.baseline_source or "")
                .strip()
                .replace(" (reference)", "，参考" if is_zh else ", reference")
            )
            base_note = f"{_val_u(e.baseline_value, e.unit)}{op}{bsrc}{cp}"
        else:
            base_note = (
                ("#0 未测此项" if is_zh else "not measured on #0")
                if e.baseline_settled
                else ("待 #0 实验" if is_zh else "pending #0")
            )
        ref_only = ""
        ref_clause = ""
        if e.best_reference_value is not None and e.best_reference_source is not None:
            rd = (
                (
                    f"，较基线 {e.best_reference_vs_baseline}"
                    if is_zh
                    else f", {e.best_reference_vs_baseline} vs baseline"
                )
                if e.best_reference_vs_baseline
                else ""
            )
            ref_only = (
                f"{_val_u(e.best_reference_value, e.unit)}{op}{e.best_reference_source}{rd}{cp}"
            )
            ref_clause = f"；另有快筛参考 {ref_only}" if is_zh else f"; ladder reference {ref_only}"
        if e.best_value is not None and e.best_source is not None:
            dd = (
                (
                    f"，较基线 {e.best_vs_baseline}"
                    if is_zh
                    else f", {e.best_vs_baseline} vs baseline"
                )
                if e.best_vs_baseline
                else ""
            )
            st = format_catalog_unbeaten_streak(
                e.settled_since_best, e.mature_since_best, is_zh=is_zh, style="brief"
            )
            best_note = f"{_val_u(e.best_value, e.unit)}{op}{e.best_source}{dd}{sep + st if st else ''}{cp}{ref_clause}"
        else:
            best_note = (
                ref_only
                if (not e.is_canonical_series and ref_only)
                else (("暂无正式评测结果" if is_zh else "no canonical run yet") + ref_clause)
            )
        scope = (
            (f"[作用域: {e.scope}] " if is_zh else f"[scope: {e.scope}] ")
            if e.scope and e.scope.lower() != "global"
            else ""
        )
        ext = format_catalog_external_anchor_clauses(e, is_zh=is_zh)
        ext_s = f" | {' | '.join(ext)}" if ext else ""
        if is_zh:
            lbl = "已入树最高" if e.is_canonical_series else "当前最佳观测"
            return f"- {scope}`{e.condition} / {e.metric}`（{e.unit}，{'越高越好' if e.direction == 'higher' else '越低越好'}）：初始基线 {base_note} | {lbl} {best_note}{ext_s}"
        lbl = "Best settled" if e.is_canonical_series else "Best observed"
        return f"- {scope}`{e.condition} / {e.metric}` ({e.unit}, {e.direction} is better): Baseline {base_note} | {lbl} {best_note}{ext_s}"

    canon = [e for e in shown if e.is_canonical_series]
    scoped = [e for e in shown if not e.is_canonical_series]
    lines = ["## 核心指标进展" if is_zh else "## Metric Progress", ""]
    lines.extend(_bullet(e) for e in canon)
    if scoped:
        if canon:
            lines.extend(
                ["", "### 辅助与快筛指标" if is_zh else "### Supporting & Fast-Screen Metrics", ""]
            )
        lines.extend(_bullet(e) for e in scoped)
    if len(entries) > len(shown):
        om = len(entries) - len(shown)
        lines.append(
            f"- （其余 {om} 项指标已折叠，详见 `report.md`。）"
            if is_zh
            else f"- ({om} more metrics omitted; see `report.md`.)"
        )
    if unmatched_landmarks:
        lm_parts: list[str] = []
        for lm in unmatched_landmarks:
            lbl = str(lm.get("label") or "").strip() or ("外部锚点" if is_zh else "external")
            cond = str(lm.get("condition") or "").strip() or ("默认" if is_zh else "default")
            met = str(lm.get("metric") or "").strip() or ("指标" if is_zh else "metric")
            val_txt = format_catalog_metric_value(lm.get("value"))
            unit = str(lm.get("unit") or "").strip()
            val_u = (
                f"{val_txt}{unit}" if unit == "%" else (f"{val_txt} {unit}" if unit else val_txt)
            )
            kind = str(lm.get("kind") or "").strip()
            if is_zh and kind:
                kind = {
                    "oss_floor": "开源基线",
                    "official_reference": "官方参考",
                    "leaderboard_target": "榜单目标",
                    "theoretical_bound": "理论边界",
                    "floor": "外部基线",
                    "target": "目标参考",
                }.get(kind.lower(), kind)
            kind_s = f", {kind}" if kind else ""
            lm_parts.append(f"{lbl} (`{cond} / {met}`={val_u}{kind_s})")
        lines.append(
            f"- 外部参考锚点（未匹配本地拆分/指标名）：{'；'.join(lm_parts)}"
            if is_zh
            else f"- External landmarks (unmatched split/metric): {'; '.join(lm_parts)}"
        )
    lines.append("")
    return lines


def _format_node_summary_body(
    eid: str,
    *,
    item: ExplorationItem,
    metrics: FrontierMetricSummary,
    is_zh: bool,
) -> str:
    raw_metrics = format_mature_brief_metrics(eid, item=item, metrics=metrics, is_zh=is_zh)
    m_txt = compact_report_cell(raw_metrics, max_chars=_MAX_NODE_METRICS_CHARS)
    conclusion = (item.checker_conclusion or "").strip()
    raw_desc = (
        item.description
        if (conclusion and raw_metrics.strip() == conclusion)
        else (conclusion or item.description)
    )
    desc = compact_report_cell(raw_desc, max_chars=_MAX_NODE_DESC_CHARS)
    return f"{m_txt}; {desc}" if (desc and desc != m_txt) else m_txt


def _section_heading(
    shown_count: int,
    total_count: int,
    *,
    zh_title: str,
    en_title: str,
    zh_subset: str,
    en_subset: str,
    zh_suffix: str = "",
    en_suffix: str = "",
    is_zh: bool,
) -> str:
    if is_zh:
        span = (
            f"{zh_subset} {shown_count} / 共 {total_count} 个"
            if shown_count < total_count
            else f"全量 {total_count} 个"
        )
        return f"## {zh_title}（{span}{zh_suffix}）"
    span = (
        f"{en_subset}{shown_count} / {total_count} total"
        if shown_count < total_count
        else f"{total_count} total"
    )
    return f"## {en_title} ({span}{en_suffix})"


def _render_mature_lines(
    shown: Sequence[ExplorationItem],
    total_count: int,
    pool: ExplorationPool,
    directory: Path,
    metrics: FrontierMetricSummary,
    workspace_hints: Mapping[str, str],
    is_zh: bool,
) -> list[str]:
    if not shown:
        return []
    lines = [
        _section_heading(
            len(shown),
            total_count,
            zh_title="成熟节点",
            en_title="Mature Nodes",
            zh_subset="前沿",
            en_subset="",
            is_zh=is_zh,
        ),
        "",
    ]
    for item in shown:
        eid = item.exploration_id or ""
        badges: list[str] = []
        if eid in metrics.pareto_ids:
            badges.append("Pareto")
        if is_stepping_stone_mature(item):
            badges.append("里程碑" if is_zh else "milestone")
        badge_s = f" [{' | '.join(badges)}]" if badges else ""
        body = _format_node_summary_body(eid, item=item, metrics=metrics, is_zh=is_zh)
        name = compact_report_cell(item.name, max_chars=_MAX_NODE_NAME_CHARS)
        rec = _rel_record(pool, directory, eid)
        ws = workspace_hints.get(eid, "")
        lines.append(
            f"- `#{eid}` {name} ({_parent_clause(item.parent_exploration_ids, is_zh)}){badge_s}: {body} [record: `{rec}`{ws}]"
        )
    if total_count > len(shown):
        om = total_count - len(shown)
        lines.append(
            f"- （其余 {om} 个成熟节点已折叠，详见 `explorations/<id>/record.md` 与 `explorations/lineage.sqlite3`。）"
            if is_zh
            else f"- ({om} other mature nodes folded; see `explorations/<id>/record.md` and `explorations/lineage.sqlite3`.)"
        )
    lines.append("")
    return lines


def _render_reference_lines(
    shown: Sequence[ExplorationItem],
    total_count: int,
    pool: ExplorationPool,
    directory: Path,
    metrics: FrontierMetricSummary,
    workspace_hints: Mapping[str, str],
    is_zh: bool,
) -> list[str]:
    if not shown:
        return []
    lines = [
        _section_heading(
            len(shown),
            total_count,
            zh_title="参考节点",
            en_title="Reference Nodes",
            zh_subset="展示",
            en_subset="",
            zh_suffix="，保留代码与谱系",
            en_suffix=", preserved workspaces",
            is_zh=is_zh,
        ),
        "",
    ]
    for item in shown:
        eid = item.exploration_id or ""
        body = _format_node_summary_body(eid, item=item, metrics=metrics, is_zh=is_zh)
        name = compact_report_cell(item.name, max_chars=_MAX_NODE_NAME_CHARS)
        rec = _rel_record(pool, directory, eid)
        ws = workspace_hints.get(eid, "")
        lines.append(
            f"- `#{eid}` {name} ({_parent_clause(item.parent_exploration_ids, is_zh)}): {body} [record: `{rec}`{ws}]"
        )
    if total_count > len(shown):
        om = total_count - len(shown)
        lines.append(
            f"- （其余 {om} 个参考节点已折叠，详见 `explorations/<id>/record.md` 与 `explorations/lineage.sqlite3`。）"
            if is_zh
            else f"- ({om} earlier reference nodes folded; see `explorations/<id>/record.md` and `explorations/lineage.sqlite3`.)"
        )
    lines.append("")
    return lines


def _render_active_lines(
    active: Sequence[ExplorationItem],
    is_zh: bool,
    *,
    spot_check_ids: AbstractSet[str] = frozenset(),
    unbound_study_lines: Sequence[str] = (),
) -> list[str]:
    if not active and not unbound_study_lines:
        return []
    lines = ["## 在途活跃分支" if is_zh else "## Live In-Flight Branches", ""]
    if len(active) > MAX_MAP_ACTIVE_ITEMS:
        # Prioritize oldest in-flight pending_confirmation/experimenting/queued/exploring branches.
        prioritized = sorted(
            enumerate(active),
            key=lambda pair: (_ACTIVE_STATUS_PRIORITY.get(pair[1].status, 6), pair[0]),
        )
        keep_idx = {idx for idx, _ in prioritized[:MAX_MAP_ACTIVE_ITEMS]}
        shown = tuple(it for idx, it in enumerate(active) if idx in keep_idx)
    else:
        shown = tuple(active)
    for item in shown:
        eid = item.exploration_id or ""
        name = compact_report_cell(item.name, max_chars=_MAX_NODE_NAME_CHARS)
        owner = item.explorer_name or item.workgroup_name or ("未分配" if is_zh else "unassigned")
        spot_tag = (" (抽检中)" if is_zh else " (spot-checking)") if eid in spot_check_ids else ""
        lines.append(
            f"- `#{eid}` {name} (`{item.status}`{spot_tag}, {owner}, {_parent_clause(item.parent_exploration_ids, is_zh)}): {compact_report_cell(item.description, max_chars=_MAX_ACTIVE_DESC_CHARS)}"
        )
    if len(active) > len(shown):
        om = len(active) - len(shown)
        lines.append(
            f"- （其余 {om} 个在途分支详见 `explorations/lineage.sqlite3`。）"
            if is_zh
            else f"- ({om} earlier active branches omitted; see `explorations/lineage.sqlite3`.)"
        )
    lines.extend(unbound_study_lines)
    lines.append("")
    return lines


def _render_settled_lines(
    shown: Sequence[ExplorationItem],
    total_count: int,
    pool: ExplorationPool,
    directory: Path,
    imported_ids: frozenset[str],
    workspace_hints: Mapping[str, str],
    is_zh: bool,
) -> list[str]:
    if not shown:
        return []
    lines = [
        _section_heading(
            len(shown),
            total_count,
            zh_title="已退役与已驳回历史",
            en_title="Retired & Rejected History",
            zh_subset="最近",
            en_subset="recent ",
            is_zh=is_zh,
        ),
        "",
    ]
    for item in shown:
        eid = item.exploration_id or ""
        rec = _rel_record(pool, directory, eid)
        hint = workspace_hints.get(eid, "")
        if eid in imported_ids:
            tag = (
                f"导入只读快照 ({item.reused_from})"
                if is_zh
                else f"imported snapshot ({item.reused_from})"
            )
            badge = f" [{tag} | record: `{rec}`{hint}]"
        elif item.status == "retired" and not item.measurements and item.checker_name is None:
            badge = f" [{'未复核单方退役' if is_zh else 'unverified self-retirement'} | record: `{rec}`{hint}]"
        else:
            badge = f" [record: `{rec}`{hint}]"
        note = compact_report_cell(_settled_summary(item), max_chars=_MAX_SETTLED_NOTE_CHARS)
        name = compact_report_cell(item.name, max_chars=_MAX_NODE_NAME_CHARS)
        lines.append(
            f"- `#{eid}` {name} (`{item.status}`, {_parent_clause(item.parent_exploration_ids, is_zh)}){badge}: {note}"
        )
    if total_count > len(shown):
        om = total_count - len(shown)
        lines.append(
            f"- （其余 {om} 个历史已退役/已驳回节点已折叠，详见 `explorations/<id>/record.md` 与 `explorations/lineage.sqlite3`。）"
            if is_zh
            else f"- ({om} earlier retired/rejected nodes folded; see `explorations/<id>/record.md` and `explorations/lineage.sqlite3`.)"
        )
    lines.append("")
    return lines


def _format_budget_line(
    session_dir: Path,
    *,
    pool: ExplorationPool,
    usage: SessionUsageSummary | None,
    is_zh: bool,
) -> str | None:
    eff = resolve_effective_session_budget_and_usage(session_dir, own_usage=usage)
    b = eff.budgets
    if b is None or not b.has_any:
        return None
    elapsed = (
        eff.effective_elapsed_seconds
        if eff.effective_elapsed_seconds > 0.0
        else (pool.sample_elapsed_seconds() or 0.0)
    )
    clauses: list[str] = []
    if b.cost_budget is not None:
        spent_usd = eff.combined_usage.total.cost_usd if eff.combined_usage.total else 0.0
        rem_usd = max(0.0, b.cost_budget - spent_usd)
        clauses.append(
            f"预算剩余 ${rem_usd:.2f} / ${b.cost_budget:.2f}"
            if is_zh
            else f"budget remaining ${rem_usd:.2f} / ${b.cost_budget:.2f}"
        )
    if b.time_budget is not None:
        rem = max(0, round(b.time_budget - elapsed))
        clauses.append(
            f"时长剩余 {format_seconds(rem)} / {format_seconds(round(b.time_budget))}"
            if is_zh
            else f"time remaining {format_seconds(rem)} / {format_seconds(round(b.time_budget))}"
        )
    if b.token_budget is not None:
        rem_t = max(
            0,
            b.token_budget
            - (eff.combined_usage.total.total_tokens if eff.combined_usage.total else 0),
        )
        clauses.append(
            f"Token 剩余 {format_token_count(rem_t)} / {format_token_count(b.token_budget)}"
            if is_zh
            else f"tokens remaining {format_token_count(rem_t)} / {format_token_count(b.token_budget)}"
        )
    by_h = normalize_harness_usage_map(eff.combined_usage.by_harness)
    for hk, spec in b.harness_budgets.items():
        if spec.cost_budget is not None:
            used_c = by_h[hk].cost_usd if hk in by_h else 0.0
            rem_c = max(0.0, spec.cost_budget - used_c)
            clauses.append(
                f"{hk}: 预算剩余 ${rem_c:.2f} / ${spec.cost_budget:.2f}"
                if is_zh
                else f"{hk}: budget remaining ${rem_c:.2f} / ${spec.cost_budget:.2f}"
            )
        if spec.token_budget is not None:
            rem_h = max(0, spec.token_budget - (by_h[hk].total_tokens if hk in by_h else 0))
            clauses.append(
                f"{hk}: Token 剩余 {format_token_count(rem_h)} / {format_token_count(spec.token_budget)}"
                if is_zh
                else f"{hk}: tokens remaining {format_token_count(rem_h)} / {format_token_count(spec.token_budget)}"
            )
    return (
        (("预算余量：" if is_zh else "Budget status: ") + " | ".join(clauses)) if clauses else None
    )


def _render_synthesis_lines(
    items: Sequence[ExplorationItem],
    *,
    mature_items: Sequence[ExplorationItem],
    ancestors_by_id: dict[str, frozenset[str]],
    pool: ExplorationPool,
    is_zh: bool,
    unabs: UnabsorbedAdoptableNodes | None = None,
    cadence_policy: ExplorationCadencePolicy | None = None,
) -> list[str]:
    m_anc = {
        aid
        for it in mature_items
        if it.exploration_id
        for aid in ancestors_by_id.get(it.exploration_id, ())
        if aid != BASELINE_ID
    }
    unmerged = [
        it
        for it in items
        if it.exploration_id not in (None, BASELINE_ID)
        and it.exploration_id not in m_anc
        and it.status == "mature"
    ]
    attempts = [
        it
        for it in items
        if it.exploration_id and it.status != "rejected" and len(it.parent_exploration_ids) >= 2
    ]
    resolved_unabs = unabs if unabs is not None else find_unabsorbed_adoptable_nodes(items)
    lead_id = resolved_unabs.primary_leader_id or BASELINE_ID
    unabs_mature = [*resolved_unabs.stepping_stones, *resolved_unabs.orthogonal_mature]
    if len(unmerged) < 2 and not unabs_mature and not attempts:
        return []

    out = ["## 合流参考" if is_zh else "## Synthesis Reference", ""]
    cp = (
        cadence_policy
        if cadence_policy is not None
        else resolve_exploration_cadence_policy(pool.directory.parent)
    )
    cad_txt = format_synthesis_cadence_summary(
        items,
        max_inflight_merges=cp.max_inflight_syntheses,
        min_non_merge_spacing=cp.min_non_merge_nodes_between_syntheses,
    )
    out.append(
        f"- 当前合流节律策略：{cp.format_summary(is_zh=True)}（{cad_txt}）。"
        if is_zh
        else f"- Active synthesis cadence: {cp.format_summary(is_zh=False)} ({cad_txt})."
    )
    if unabs_mature:
        tags = ", ".join(
            f"`#{it.exploration_id}` ({compact_report_cell(it.name, max_chars=_MAX_NODE_NAME_CHARS)})"
            for it in unabs_mature[:MAX_MAP_UNMERGED_LEAVES]
        )
        out.append(
            f"- 尚未并入 `#{lead_id}` 的垫脚石或正交成熟分支：{tags}。"
            if is_zh
            else f"- Unabsorbed stepping stones / orthogonal mature branches (outside `#{lead_id}`): {tags}."
        )
    elif len(unmerged) >= 2:
        tags = ", ".join(
            f"`#{it.exploration_id}` ({compact_report_cell(it.name, max_chars=_MAX_NODE_NAME_CHARS)})"
            for it in unmerged[-MAX_MAP_UNMERGED_LEAVES:]
        )
        out.append(
            f"- 尚未合流的独立成熟分支：{tags}。"
            if is_zh
            else f"- Independent unmerged mature branches: {tags}."
        )
    if attempts:
        out.append(
            "- 已记录的多父合流尝试：" if is_zh else "- Recorded multi-parent synthesis attempts:"
        )
        for it in attempts[-MAX_MAP_SYNTHESIS_ATTEMPTS:]:
            ps = " ".join(f"#{p}" for p in dict.fromkeys(it.parent_exploration_ids))
            out.append(
                f"  - `#{it.exploration_id}` ({ps}, `{it.status}`): {compact_report_cell(_settled_summary(it), max_chars=140)}"
            )
    out.append("")
    return out


def _render_footprint_lines(
    items: Sequence[ExplorationItem],
    *,
    selected_mature: Sequence[ExplorationItem] = (),
    reference_items: Sequence[ExplorationItem] = (),
    valid_leaders: AbstractSet[str] = frozenset(),
    footprints: Mapping[str, tuple[int, str, int] | None] = {},
    is_zh: bool,
) -> list[str]:
    base_item = next((it for it in items if it.exploration_id == BASELINE_ID), None)
    base_fp = (
        footprints.get(BASELINE_ID)
        if BASELINE_ID in footprints
        else (summarize_item_code_footprint(base_item) if base_item else None)
    )
    lead: ExplorationItem | None = None
    for cand in selected_mature:
        eid = cand.exploration_id or ""
        if eid != BASELINE_ID and eid in valid_leaders and footprints.get(eid) is not None:
            lead = cand
            break
    if lead is None:
        for cand in selected_mature:
            eid = cand.exploration_id or ""
            if eid != BASELINE_ID and footprints.get(eid) is not None:
                lead = cand
                break
    if lead is None:
        for cand in reversed(reference_items):
            eid = cand.exploration_id or ""
            if footprints.get(eid) is not None:
                lead = cand
                break
    if lead is None and base_item is not None and base_fp is not None:
        lead = base_item
    if lead is None:
        lead = next(
            (
                it
                for it in reversed(items)
                if it.exploration_id != BASELINE_ID
                and it.status in ("mature", "reference")
                and is_populated_checkout_directory(it.code_workspace_path)
            ),
            base_item
            if (
                base_item is not None
                and is_populated_checkout_directory(base_item.code_workspace_path)
            )
            else None,
        )
    if not (lead and lead.code_workspace_path):
        return []
    sfp = (
        (lead.verified_workspace_fingerprint or lead.submitted_workspace_fingerprint)
        if lead.status in ("mature", "reference", "retired")
        else None
    )
    fp = collect_workspace_code_footprint(
        Path(lead.code_workspace_path),
        baseline_total_lines=base_fp[0] if base_fp else None,
        workspace_fingerprint=sfp,
    )
    raw_top = fp.get("top_largest_files")
    top_n = len(raw_top) if isinstance(raw_top, list) else 0
    top_txt = (
        f"Top-{top_n}: " + ", ".join(f"`{n}` ({c}L)" for n, c in raw_top)
        if isinstance(raw_top, list) and raw_top
        else ("无" if is_zh else "none")
    )
    dv = fp.get("delta_vs_baseline_lines")
    dt = (
        (
            f"（较 #0 {'+' if dv >= 0 else ''}{dv}L）"
            if is_zh
            else f" (vs #0 {'+' if dv >= 0 else ''}{dv}L)"
        )
        if isinstance(dv, int)
        else ""
    )
    fp_line = (
        f"- 参考工作区体量（`#{lead.exploration_id}`）：{fp['source_files']} 个源码文件、共 {fp['total_lines']} 行{dt}；{top_txt}"
        if is_zh
        else f"- Reference workspace footprint (`#{lead.exploration_id}`): {fp['source_files']} source file(s), {fp['total_lines']} lines{dt}; {top_txt}"
    )
    return [
        "## 参考工作区体量" if is_zh else "## Workspace Code Footprint",
        "",
        fp_line,
        "",
    ]


def _render_knowledge_lines(
    kb: KnowledgeStore,
    session_dir: Path,
    is_zh: bool,
    max_entries: int,
) -> list[str]:
    """Render concise `path` + `title` pointers for session knowledge without inlining long summaries."""
    resolved_sess = list(kb.list_session(include_companions=False))
    resolved_pkg = list(kb.list_packages(include_companions=False))
    if not (resolved_sess or resolved_pkg):
        return []
    if max_entries <= 0:
        n = len(resolved_sess) + len(resolved_pkg)
        idx = _rel_posix(kb.session_index_path, session_dir)
        return [
            f"（知识索引共 {n} 条，详见 `{idx}` 与 `search_knowledge`。）"
            if is_zh
            else f"(Knowledge index: {n} entries; inspect `{idx}` or call `search_knowledge`.)",
            "",
        ]
    out = ["## 知识索引" if is_zh else "## Knowledge Index", ""]
    if resolved_sess:
        idx = _rel_posix(kb.session_index_path, session_dir)
        total_sess = len(resolved_sess)
        shown_sess = resolved_sess[:max_entries]
        if total_sess > max_entries:
            count_note = (
                f"展示 {max_entries} / 共 {total_sess} 张"
                if is_zh
                else f"{max_entries} of {total_sess} cards"
            )
        else:
            count_note = f"共 {total_sess} 张" if is_zh else f"{total_sess} cards"
        out.append(
            f"- [本场知识] {count_note}，索引：`{idx}`（按需用 `search_knowledge` 检索）"
            if is_zh
            else f"- [session knowledge] {count_note}, index: `{idx}` (use `search_knowledge` to query on demand)"
        )
        for entry in shown_sess:
            rel_path = _rel_posix(entry.path, session_dir)
            title = compact_report_cell(entry.title, max_chars=80)
            out.append(f"  - `{rel_path}`: {title}")
    if resolved_pkg:
        cats = Counter(
            f"{e.package_name}/{e.category}" if e.package_name else e.category for e in resolved_pkg
        )
        cat_s = ", ".join(f"{k}: {v}" for k, v in sorted(cats.items()))
        idxs = ", ".join(f"`{_rel_posix(p, session_dir)}`" for p in kb.active_package_index_paths())
        out.append(
            f"- [挂载知识包] 共 {len(resolved_pkg)} 条（{cat_s}），索引：{idxs}"
            if is_zh
            else f"- [mounted knowledge] {len(resolved_pkg)} entries ({cat_s}), index: {idxs}"
        )
    out.append("")
    return out


def _extract_infra_one_line_summary(path: Path) -> str:
    """Extract a 1-line summary for one `runtime/infra/*.{py,sh,md}` artifact."""
    try:
        with path.open("rb") as fh:
            raw_bytes = fh.read(65_536)
    except OSError:
        return ""
    text = raw_bytes.decode("utf-8", errors="replace").lstrip("\ufeff")
    suffix = path.suffix.lower()
    if suffix == ".py":
        try:
            tree = ast.parse(text)
            doc = ast.get_docstring(tree)
        except SyntaxError:
            doc = None
        if doc:
            for line in doc.splitlines():
                if cleaned := line.strip():
                    return compact_report_cell(cleaned, max_chars=120)
        return ""
    if suffix == ".sh":
        for line in text.splitlines():
            stripped = line.strip()
            if not stripped.startswith("#") or stripped.startswith("#!"):
                continue
            if "spdx-" in stripped.lower():
                continue
            comment_body = stripped.lstrip("#").strip()
            if comment_body:
                return compact_report_cell(comment_body, max_chars=120)
        return ""
    if suffix == ".md":
        cleaned_md = _INFRA_HTML_COMMENT_RE.sub("", text)
        first_body = ""
        for line in cleaned_md.splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            if stripped.startswith("# ") and not stripped.startswith("## "):
                heading = stripped[2:].strip()
                if heading:
                    return compact_report_cell(heading, max_chars=120)
            if not first_body:
                first_body = stripped
        return compact_report_cell(first_body, max_chars=120) if first_body else ""
    return ""


def _render_shared_infra_lines(
    session_dir: Path,
    *,
    is_zh: bool,
    limit: int = MAX_MAP_INFRA_ENTRIES,
) -> list[str]:
    """Auto-index `<session>/runtime/infra/*.{py,sh,md}` sorted by `mtime` descending (zero manifest)."""
    infra_dir = session_dir / "runtime" / "infra"
    if not infra_dir.is_dir() or infra_dir.is_symlink():
        return []
    entries: list[tuple[int, str, Path]] = []
    with suppress(OSError):
        for child in infra_dir.iterdir():
            name = child.name
            if name.startswith(".") or child.is_symlink():
                continue
            if child.suffix.lower() not in _INFRA_INDEX_SUFFIXES:
                continue
            with suppress(OSError):
                st = child.stat(follow_symlinks=False)
                if stat.S_ISREG(st.st_mode):
                    entries.append((st.st_mtime_ns, name, child))
    if not entries:
        return []
    entries.sort(key=lambda row: (-row[0], row[1]))
    total = len(entries)
    shown = entries[:limit]
    if is_zh:
        heading = (
            f"## 共享基础设施（runtime/infra/，最新 {len(shown)} / 共 {total} 项）"
            if total > limit
            else "## 共享基础设施（runtime/infra/）"
        )
    else:
        heading = (
            f"## Shared Infra (runtime/infra/) ({len(shown)} of {total})"
            if total > limit
            else "## Shared Infra (runtime/infra/)"
        )
    out = [heading, ""]
    for _, name, child in shown:
        summary = _extract_infra_one_line_summary(child)
        if summary:
            out.append(f"- `runtime/infra/{name}`: {summary}")
        else:
            out.append(f"- `runtime/infra/{name}`")
    out.append("")
    return out


def _settled_summary(item: ExplorationItem) -> str:
    causal = (item.checker_conclusion or item.branch_stop_reason or "").strip()
    exp = (item.experiment_summary or "").strip()
    if causal:
        return f"{causal} ({exp})" if (exp and exp not in causal and len(exp) <= 96) else causal
    return exp or item.description


def _parent_clause(parent_ids: Sequence[str], is_zh: bool) -> str:
    ps = ", ".join(f"#{p}" for p in parent_ids) or ("根节点" if is_zh else "root")
    return f"{'父节点' if is_zh else 'parents'}: {ps}"


def _rel_record(pool: ExplorationPool, session_dir: Path, eid: str) -> str:
    return (
        pool.item_directory(eid).relative_to(session_dir) / EXPLORATION_RECORD_FILENAME
    ).as_posix()


def _workspace_hint(
    pool: ExplorationPool,
    session_dir: Path,
    item: ExplorationItem,
    footprint: tuple[int, str, int] | None = None,
) -> str:
    eid = item.exploration_id or ""
    if is_populated_checkout_directory(item.code_workspace_path):
        assert item.code_workspace_path is not None
        rel_ws = _rel_posix(Path(item.code_workspace_path), session_dir)
        if footprint is not None:
            tot_l, max_f, max_l = footprint
            return f" | code: `{rel_ws}` | LOC: {tot_l}L{f', max: `{max_f}` {max_l}L' if max_f else ''}"
        return f" | code: `{rel_ws}`"
    from forersi.workflow_runtimes.exploration_pool.git_lineage import resolve_node_snapshot_ref

    snap = resolve_node_snapshot_ref(pool, eid) if eid else None
    return f" | git ref: `{snap.ref_name}`" if snap is not None else ""


def _rel_posix(path: Path, base: Path) -> str:
    return path.relative_to(base).as_posix() if path.is_relative_to(base) else path.as_posix()
