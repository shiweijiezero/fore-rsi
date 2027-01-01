# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Lazy reporting package exports keeping off-process `_chart_worker` startup free of runtime imports."""

from __future__ import annotations

from pkgutil import resolve_name
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from forersi.reporting.catalog import (
        BASELINE_ID,
        STATUS_LABELS_EN,
        STATUS_LABELS_ZH,
        AnchorDelta,
        AnchorGapSummary,
        CatalogMetricEntry,
        ComparisonKey,
        MeasuredBaseline,
        Observation,
        ParentComparisonSummary,
        ParentMetricAnchor,
        collect_disproved_knowledge_cards,
        compact_report_cell,
        comparable_groups,
        comparison_baseline,
        comparison_key,
        compute_ancestors_map,
        evaluate_landmark_gaps,
        extract_unmatched_catalog_landmarks,
        format_catalog_external_anchor_clauses,
        format_catalog_metric_value,
        format_catalog_unbeaten_streak,
        format_improvement_percent,
        format_landmark_number,
        format_report_outcome,
        group_measurements,
        improvement_percent,
        match_active_landmarks_for_key,
        parse_catalog_entries,
        relative_improvement_percent,
        resolve_catalog_leader_ids,
        resolve_parent_metric_anchors,
    )

__all__ = [
    "BASELINE_ID",
    "STATUS_LABELS_EN",
    "STATUS_LABELS_ZH",
    "AnchorDelta",
    "AnchorGapSummary",
    "CatalogMetricEntry",
    "ComparisonKey",
    "MeasuredBaseline",
    "Observation",
    "ParentComparisonSummary",
    "ParentMetricAnchor",
    "collect_disproved_knowledge_cards",
    "compact_report_cell",
    "comparable_groups",
    "comparison_baseline",
    "comparison_key",
    "compute_ancestors_map",
    "evaluate_landmark_gaps",
    "extract_unmatched_catalog_landmarks",
    "format_catalog_external_anchor_clauses",
    "format_catalog_metric_value",
    "format_catalog_unbeaten_streak",
    "format_improvement_percent",
    "format_landmark_number",
    "format_report_outcome",
    "group_measurements",
    "improvement_percent",
    "match_active_landmarks_for_key",
    "parse_catalog_entries",
    "relative_improvement_percent",
    "resolve_catalog_leader_ids",
    "resolve_parent_metric_anchors",
]

_LAZY_EXPORTS = {name: f"forersi.reporting.catalog:{name}" for name in __all__}


def __getattr__(name: str) -> object:
    """Resolve catalog and comparison helpers lazily so `_chart_worker` avoids eager runtime imports."""
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = resolve_name(target)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    """Return sorted reporting package attributes including lazy catalog exports."""
    return sorted([*globals(), *_LAZY_EXPORTS])
