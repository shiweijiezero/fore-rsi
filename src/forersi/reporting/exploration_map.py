# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Pure derived lineage tree and metrics index writer for `<session>/explorations/exploration_map.md`."""

from __future__ import annotations

import json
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
    format_seconds,
)
from forersi.workflow_runtimes.exploration_pool.lineage_queries import build_comparison_catalog
from forersi.workflow_runtimes.exploration_pool.task_state import read_reference_landmarks
from forersi.workflow_runtimes.monitoring.budget_pacing import (
    resolve_effective_session_budget_and_usage,
)
from forersi.workflow_runtimes.monitoring.session_snapshot import read_agent_state_rows
from forersi.workflow_runtimes.workspaces.provisioning import (
    is_imported_code_snapshot,
    is_populated_checkout_directory,
)

from . import (
    BASELINE_ID,
    CatalogMetricEntry,
    ComparisonKey,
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
MAX_MAP_GRAPH_LINES = 48
MAX_MAP_MATURE_ITEMS = 20
MAX_MAP_REFERENCE_ITEMS = 12
MAX_MAP_SETTLED_ITEMS = 16


def write_exploration_map(
    pool: ExplorationPool,
    goal: str,
    *,
    outcome: str | None = None,
    items: Sequence[ExplorationItem] | None = None,
    usage: SessionUsageSummary | None = None,
    filename: str = EXPLORATION_MAP_FILENAME,
) -> Path:
    """Write a pure derived tree and metrics index to `<session>/explorations/exploration_map.md`."""
    directory = pool.directory.parent
    pool.directory.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    map_path = pool.directory / filename

    resolved = list(items) if items is not None else pool.list()
    is_zh = contains_cjk(goal)
    counts: Counter[ExplorationItemStatus] = Counter(it.status for it in resolved)
    active_count = sum(counts[st] for st in ACTIVE_EXPLORATION_STATUSES)
    budget_line = _format_budget_line(directory, pool=pool, usage=usage, is_zh=is_zh)

    raw_catalog = list(
        build_comparison_catalog(resolved, landmarks=read_reference_landmarks(directory))
    )
    catalog = parse_catalog_entries(raw_catalog)
    unmatched_landmarks = extract_unmatched_catalog_landmarks(raw_catalog)
    valid_leaders, ref_leaders = resolve_catalog_leader_ids(catalog)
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

    displayed_mature = _select_bounded_nodes(
        selected_mature,
        limit=MAX_MAP_MATURE_ITEMS,
        pinned_ids={BASELINE_ID, *valid_leaders, *metrics.pareto_ids},
    )
    displayed_reference = _select_bounded_nodes(
        list(reversed(reference)),
        limit=MAX_MAP_REFERENCE_ITEMS,
        pinned_ids=set(ref_leaders),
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
        outcome,
        is_zh,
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

    rendered = "\n".join(lines).rstrip() + "\n"
    if len(rendered.encode("utf-8")) > MAX_EXPLORATION_MAP_BYTES:
        rendered = _trim_to_byte_budget(rendered, is_zh=is_zh)
    write_private_text(map_path, rendered)
    return map_path


def _normalize_inline_text(text: str) -> str:
    return " ".join(text.split())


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
        focus_clean = _normalize_inline_text(focus) if focus else ""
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
    """Select up to `limit` items in input priority order, pinning frontier nodes first."""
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
    outcome: str | None,
    is_zh: bool,
) -> list[str]:
    goal_txt = _normalize_inline_text(goal)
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
    if budget_line:
        lines.append(budget_line)
    if outcome:
        fmt_out = _normalize_inline_text(format_report_outcome(outcome, is_zh=is_zh) or outcome)
        lines.append(f"当前状态：{fmt_out}" if is_zh else f"Outcome: {fmt_out}")
    lines.append("")
    return lines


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
    m_txt = _normalize_inline_text(raw_metrics)
    conclusion = (item.checker_conclusion or "").strip()
    raw_desc = (
        item.description
        if (conclusion and raw_metrics.strip() == conclusion)
        else (conclusion or item.description)
    )
    desc = _normalize_inline_text(raw_desc)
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
        name = _normalize_inline_text(item.name)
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
        name = _normalize_inline_text(item.name)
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
    for item in active:
        eid = item.exploration_id or ""
        name = _normalize_inline_text(item.name)
        owner = item.explorer_name or item.workgroup_name or ("未分配" if is_zh else "unassigned")
        spot_tag = (" (抽检中)" if is_zh else " (spot-checking)") if eid in spot_check_ids else ""
        desc = _normalize_inline_text(item.description)
        lines.append(
            f"- `#{eid}` {name} (`{item.status}`{spot_tag}, {owner}, {_parent_clause(item.parent_exploration_ids, is_zh)}): {desc}"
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
        note = _normalize_inline_text(_settled_summary(item))
        name = _normalize_inline_text(item.name)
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


def _settled_summary(item: ExplorationItem) -> str:
    causal = (item.checker_conclusion or item.branch_stop_reason or "").strip()
    exp = (item.experiment_summary or "").strip()
    if causal:
        return f"{causal} ({exp})" if (exp and exp not in causal) else causal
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
