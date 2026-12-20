# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Shared baseline comparison re-exports, catalog models, and Markdown cell formatting for reports and UI views."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from forersi.workflow_runtimes.metric_comparisons import (
    BASELINE_ID,
    ComparisonKey,
    MeasuredBaseline,
    Observation,
    comparable_groups,
    comparison_baseline,
    comparison_key,
    compute_ancestors_map,
    format_improvement_percent,
    group_measurements,
    improvement_percent,
    relative_improvement_percent,
)

__all__ = [
    "BASELINE_ID",
    "CatalogMetricEntry",
    "ComparisonKey",
    "MeasuredBaseline",
    "Observation",
    "compact_report_cell",
    "comparable_groups",
    "comparison_baseline",
    "comparison_key",
    "compute_ancestors_map",
    "format_catalog_unbeaten_streak",
    "format_improvement_percent",
    "group_measurements",
    "improvement_percent",
    "parse_catalog_entries",
    "relative_improvement_percent",
    "resolve_catalog_leader_ids",
]


@dataclass(frozen=True, slots=True)
class CatalogMetricEntry:
    """Typed comparison-catalog entry shared by `report.md` and `frontier_brief.md`."""

    condition: str
    metric: str
    unit: str
    direction: str
    baseline_value: object
    baseline_source: str | None
    best_value: object
    best_source: str | None
    best_vs_baseline: str | None
    settled_since_best: int
    mature_since_best: int
    best_reference_value: object
    best_reference_source: str | None
    best_reference_vs_baseline: str | None


def compact_report_cell(text: str, *, max_chars: int = 220) -> str:
    """Collapse whitespace and cap overview cells or brief lines cleanly at `max_chars`.

    Called across `reporting/` and `ui/tui/` to produce single-line summaries without mid-clause
    truncation when natural punctuation appears in the final third of the budget. Pure string
    helper with no side effects.
    """
    collapsed = " ".join(text.split())
    if len(collapsed) <= max_chars:
        return collapsed
    cut = collapsed[: max(1, max_chars - 1)].rstrip()
    for sep in ("；", "。", "，", "; ", ". ", ", ", " "):
        idx = cut.rfind(sep)
        if idx >= max_chars * 2 // 3:
            cut = cut[: idx + (1 if sep in {"；", "。"} else 0)].rstrip(" ,;，；")
            break
    return f"{cut}…"


def parse_catalog_entries(
    catalog: Sequence[Mapping[str, object]],
) -> tuple[CatalogMetricEntry, ...]:
    """Normalize `ExplorationPool.comparison_catalog()` dicts into typed `CatalogMetricEntry` records.

    Called by `write_task_report` and `write_frontier_brief` once per snapshot so downstream
    formatters never repeat raw dictionary parsing or integer coercions.
    """
    entries: list[CatalogMetricEntry] = []
    for raw in catalog:
        raw_settled = raw.get("settled_since_best")
        settled_since = (
            int(raw_settled)
            if isinstance(raw_settled, int | float | str) and raw_settled != ""
            else 0
        )
        raw_mature = raw.get("mature_since_best")
        mature_since = (
            int(raw_mature) if isinstance(raw_mature, int | float | str) and raw_mature != "" else 0
        )
        bsrc = raw.get("baseline_source")
        best_src = raw.get("best_source")
        best_delta = raw.get("best_vs_baseline")
        ref_src = raw.get("best_reference_source")
        ref_delta = raw.get("best_reference_vs_baseline")
        entries.append(
            CatalogMetricEntry(
                condition=str(raw.get("condition") or ""),
                metric=str(raw.get("metric") or ""),
                unit=str(raw.get("unit") or ""),
                direction=str(raw.get("direction") or "higher"),
                baseline_value=raw.get("baseline_value"),
                baseline_source=str(bsrc) if bsrc is not None else None,
                best_value=raw.get("best_value"),
                best_source=str(best_src) if best_src is not None else None,
                best_vs_baseline=str(best_delta) if best_delta else None,
                settled_since_best=settled_since,
                mature_since_best=mature_since,
                best_reference_value=raw.get("best_reference_value"),
                best_reference_source=str(ref_src) if ref_src is not None else None,
                best_reference_vs_baseline=str(ref_delta) if ref_delta else None,
            )
        )
    return tuple(entries)


def resolve_catalog_leader_ids(
    entries: Sequence[CatalogMetricEntry],
) -> tuple[frozenset[str], frozenset[str]]:
    """Return `(valid_leader_ids, reference_leader_ids)` excluding `#0` from `entries`.

    Called by `write_task_report` and `write_frontier_brief` to pin metric-leading branches in
    bounded tables, lineage graphs, and synthesis summaries.
    """
    valid_leaders = {
        norm
        for entry in entries
        if entry.best_source
        and (norm := entry.best_source.strip().lstrip("#"))
        and norm != BASELINE_ID
    }
    reference_leaders = {
        norm
        for entry in entries
        if entry.best_reference_source
        and (norm := entry.best_reference_source.strip().lstrip("#"))
        and norm != BASELINE_ID
        and norm not in valid_leaders
    }
    return frozenset(valid_leaders), frozenset(reference_leaders)


def format_catalog_unbeaten_streak(
    settled_since_best: int,
    mature_since_best: int,
    *,
    is_zh: bool,
    style: str = "report",
) -> str:
    """Format localized unbeaten-streak notes when a metric leader holds for `>= 3` settled nodes."""
    if settled_since_best < 3:
        return ""
    if is_zh:
        return (
            f"此后 {settled_since_best} 个结项、{mature_since_best} 个成熟节点未刷新"
            if mature_since_best > 0
            else f"此后 {settled_since_best} 个结项节点未刷新"
        )
    if style == "brief":
        mature_clause = f", {mature_since_best} mature" if mature_since_best > 0 else ""
        return f"unbeaten across {settled_since_best} subsequent settled nodes{mature_clause}"
    return (
        f"unbeaten for {settled_since_best} settled / {mature_since_best} mature nodes"
        if mature_since_best > 0
        else f"unbeaten for {settled_since_best} nodes"
    )
