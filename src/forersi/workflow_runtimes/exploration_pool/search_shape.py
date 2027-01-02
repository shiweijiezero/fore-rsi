# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Read-only SQLite search-portfolio shape snapshot and plain-text formatter.

Computes four objective portfolio facts directly from `explorations/lineage.sqlite3` without
writing disk files or counting source lines:
1. Live active mix (`roots_d1`, `trunk_deepening`, `reference_deepening`, `multi_parent`).
2. Per-lineage recent marginal return slopes and zero-child starved `reference` bases.
3. Recent multi-parent merge share and settlement success rate.
4. Recent node churn / settlement efficiency (`retired` vs `mature`/`reference`).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from forersi.workflow_runtimes.evaluation.metrics import (
    BASELINE_ID,
    comparable_groups,
    comparison_baseline,
    group_measurements,
    improvement_percent,
    relative_improvement_percent,
    resolve_parent_metric_anchors,
)
from forersi.workflow_runtimes.exploration_pool.lineage_queries import (
    is_multi_parent_synthesis,
    item_settlement_order_key,
    resolve_top_level_root_map,
    unique_parent_ids,
)
from forersi.workflow_runtimes.exploration_pool.models import (
    ACTIVE_EXPLORATION_STATUSES,
    ExplorationItem,
)

if TYPE_CHECKING:
    from forersi.workflow_runtimes.exploration_pool.pool import ExplorationPool

__all__ = [
    "DEFAULT_LINEAGE_SLOPE_WINDOW",
    "DEFAULT_RECENT_WINDOW",
    "ActiveSearchMix",
    "LineageSlopeSummary",
    "MergeRateSummary",
    "SearchShapeSnapshot",
    "SettlementEfficiencySummary",
    "StarvedReferenceBase",
    "compute_search_shape_snapshot",
    "format_search_shape_snapshot",
]

DEFAULT_RECENT_WINDOW = 12
DEFAULT_LINEAGE_SLOPE_WINDOW = 3
_MAX_DISPLAYED_LINEAGES = 4
_MAX_DISPLAYED_STARVED_REFS = 6


@dataclass(frozen=True, slots=True)
class ActiveSearchMix:
    """Live active non-baseline node IDs partitioned into four disjoint structural buckets."""

    roots_d1: tuple[str, ...] = ()
    trunk_deepening: tuple[str, ...] = ()
    reference_deepening: tuple[str, ...] = ()
    multi_parent: tuple[str, ...] = ()

    @property
    def total_active(self) -> int:
        """Total live active non-baseline nodes across all four buckets."""
        return (
            len(self.roots_d1)
            + len(self.trunk_deepening)
            + len(self.reference_deepening)
            + len(self.multi_parent)
        )


@dataclass(frozen=True, slots=True)
class LineageSlopeSummary:
    """Recent marginal return slope across the latest `k` measured settled steps on one root."""

    root_id: str
    root_name: str
    active_count: int
    mature_count: int
    reference_count: int
    retired_count: int
    recent_step_deltas_pct: tuple[tuple[str, float], ...] = ()
    mean_recent_delta_pct: float | None = None

    @property
    def is_flat_plateau(self) -> bool:
        """Return `True` when at least 2 recent measured steps average non-positive marginal gain."""
        return (
            len(self.recent_step_deltas_pct) >= 2
            and self.mean_recent_delta_pct is not None
            and self.mean_recent_delta_pct <= 0.0
        )


@dataclass(frozen=True, slots=True)
class StarvedReferenceBase:
    """Settled `reference` node that currently has zero non-rejected children."""

    exploration_id: str
    name: str


@dataclass(frozen=True, slots=True)
class MergeRateSummary:
    """Recent multi-parent merge share and session-wide settled merge outcome breakdown."""

    recent_window_count: int
    recent_merge_count: int
    recent_merge_share: float
    settled_merge_count: int
    mature_merge_count: int
    reference_merge_count: int
    retired_merge_count: int

    @property
    def kept_rate(self) -> float | None:
        """Share of settled multi-parent merges that landed as `mature` or `reference`."""
        if self.settled_merge_count <= 0:
            return None
        return (self.mature_merge_count + self.reference_merge_count) / self.settled_merge_count


@dataclass(frozen=True, slots=True)
class SettlementEfficiencySummary:
    """Recent and session-wide settled non-baseline node churn (`retired` vs kept)."""

    recent_window_count: int
    recent_mature_count: int
    recent_reference_count: int
    recent_retired_count: int
    total_mature_count: int
    total_reference_count: int
    total_retired_count: int

    @property
    def recent_kept_rate(self) -> float | None:
        """Share of recently settled non-baseline nodes kept as `mature` or `reference`."""
        if self.recent_window_count <= 0:
            return None
        return (self.recent_mature_count + self.recent_reference_count) / self.recent_window_count


@dataclass(frozen=True, slots=True)
class SearchShapeSnapshot:
    """Read-only SQLite summary of search portfolio balance and settlement dynamics."""

    total_nodes: int
    non_baseline_nodes: int
    mature_nodes: int
    reference_nodes: int
    active_nodes: int
    retired_nodes: int
    active_mix: ActiveSearchMix
    lineage_slopes: tuple[LineageSlopeSummary, ...]
    starved_references: tuple[StarvedReferenceBase, ...]
    merge_rate: MergeRateSummary
    settlement_efficiency: SettlementEfficiencySummary


def compute_search_shape_snapshot(
    pool: ExplorationPool,
    *,
    items: Sequence[ExplorationItem] | None = None,
    recent_window: int = DEFAULT_RECENT_WINDOW,
    lineage_slope_window: int = DEFAULT_LINEAGE_SLOPE_WINDOW,
) -> SearchShapeSnapshot:
    """Compute a pure read-only `SearchShapeSnapshot` directly from `pool` (zero disk writes)."""
    resolved = list(items) if items is not None else list(pool.snapshot_items())
    items_by_id = {eid: it for it in resolved if (eid := (it.exploration_id or "").strip())}
    window = max(1, int(recent_window))
    slope_k = max(1, int(lineage_slope_window))

    total_nodes = len(items_by_id)
    non_baseline = [
        it
        for it in resolved
        if (eid := (it.exploration_id or "").strip())
        and eid != BASELINE_ID
        and it.status != "rejected"
    ]
    mature_total = sum(1 for it in resolved if it.status == "mature")
    reference_total = sum(1 for it in resolved if it.status == "reference")
    active_total = sum(1 for it in resolved if it.status in ACTIVE_EXPLORATION_STATUSES)
    retired_total = sum(1 for it in resolved if it.status == "retired")

    active_mix = _compute_active_mix(non_baseline, items_by_id)
    lineage_slopes = _compute_lineage_slopes(resolved, items_by_id, slope_window=slope_k)
    starved_refs = _find_starved_reference_bases(resolved)
    merge_rate = _compute_merge_rate(non_baseline, items_by_id, recent_window=window)
    settlement_eff = _compute_settlement_efficiency(resolved, recent_window=window)

    return SearchShapeSnapshot(
        total_nodes=total_nodes,
        non_baseline_nodes=len(non_baseline),
        mature_nodes=mature_total,
        reference_nodes=reference_total,
        active_nodes=active_total,
        retired_nodes=retired_total,
        active_mix=active_mix,
        lineage_slopes=lineage_slopes,
        starved_references=starved_refs,
        merge_rate=merge_rate,
        settlement_efficiency=settlement_eff,
    )


def format_search_shape_snapshot(snapshot: SearchShapeSnapshot) -> str:
    """Format `snapshot` as a concise 6-8 line plain-text summary for Explorer and Watchdog prompts."""
    if snapshot.non_baseline_nodes <= 0:
        return ""

    lines: list[str] = [
        (
            f"Search shape (SQLite live, {snapshot.total_nodes} nodes: "
            f"{snapshot.mature_nodes} mature, {snapshot.reference_nodes} ref, "
            f"{snapshot.active_nodes} active, {snapshot.retired_nodes} retired):"
        )
    ]

    mix = snapshot.active_mix
    root_label = "depth-1 root" if len(mix.roots_d1) == 1 else "depth-1 roots"
    lines.append(
        f"- Active mix ({mix.total_active} non-#0): "
        f"{_fmt_bucket(root_label, mix.roots_d1)}, "
        f"{_fmt_bucket('trunk deepening', mix.trunk_deepening)}, "
        f"{_fmt_bucket('ref deepening', mix.reference_deepening)}, "
        f"{_fmt_bucket('multi-parent', mix.multi_parent)}."
    )

    if snapshot.lineage_slopes:
        shown_lineages = snapshot.lineage_slopes[:_MAX_DISPLAYED_LINEAGES]
        omitted = len(snapshot.lineage_slopes) - len(shown_lineages)
        if len(shown_lineages) <= 2:
            joined = "; ".join(_fmt_lineage_slope(ls) for ls in shown_lineages)
            more = f" (+{omitted} more roots)" if omitted > 0 else ""
            lines.append(f"- Lineage marginal slopes: {joined}{more}.")
        else:
            header_more = (
                f" (top {len(shown_lineages)} of {len(snapshot.lineage_slopes)} roots)"
                if omitted > 0
                else ""
            )
            lines.append(f"- Lineage marginal slopes{header_more}:")
            lines.append("  " + "; ".join(_fmt_lineage_slope(ls) for ls in shown_lineages[:2]))
            lines.append("  " + "; ".join(_fmt_lineage_slope(ls) for ls in shown_lineages[2:]))
    else:
        lines.append("- Lineage marginal slopes: no settled non-#0 lineages yet.")

    if snapshot.starved_references:
        shown_refs = snapshot.starved_references[:_MAX_DISPLAYED_STARVED_REFS]
        ref_tags = ", ".join(
            f"#{ref.exploration_id} ({_clean_short_name(ref.name)})" for ref in shown_refs
        )
        more_refs = (
            f" (+{len(snapshot.starved_references) - len(shown_refs)} more)"
            if len(snapshot.starved_references) > len(shown_refs)
            else ""
        )
        lines.append(
            f"- Starved reference bases (0 children, {len(snapshot.starved_references)}): "
            f"{ref_tags}{more_refs}."
        )
    else:
        lines.append("- Starved reference bases (0 children): none.")

    mr = snapshot.merge_rate
    if mr.recent_window_count > 0:
        share_pct = round(100.0 * mr.recent_merge_share)
        if mr.settled_merge_count > 0 and mr.kept_rate is not None:
            kept_pct = round(100.0 * mr.kept_rate)
            merge_outcome = (
                f"settled {mr.mature_merge_count} mature, {mr.reference_merge_count} ref, "
                f"{mr.retired_merge_count} retired ({kept_pct}% kept)"
            )
        else:
            merge_outcome = "no settled merges yet"
        lines.append(
            f"- Multi-parent merges (last {mr.recent_window_count} nodes): "
            f"{mr.recent_merge_count}/{mr.recent_window_count} ({share_pct}% share); {merge_outcome}."
        )
    else:
        lines.append("- Multi-parent merges: no current-session non-#0 nodes yet.")

    eff = snapshot.settlement_efficiency
    if eff.recent_window_count > 0 and eff.recent_kept_rate is not None:
        kept_pct = round(100.0 * eff.recent_kept_rate)
        retired_pct = 100 - kept_pct
        total_settled = eff.total_mature_count + eff.total_reference_count + eff.total_retired_count
        total_clause = (
            f"; all {total_settled}: {eff.total_mature_count}M/{eff.total_reference_count}R/{eff.total_retired_count}ret"
            if total_settled > eff.recent_window_count
            else ""
        )
        lines.append(
            f"- Settlement efficiency (last {eff.recent_window_count} settled): "
            f"{eff.recent_mature_count} mature, {eff.recent_reference_count} ref, "
            f"{eff.recent_retired_count} retired ({kept_pct}% kept, {retired_pct}% retired{total_clause})."
        )
    else:
        lines.append("- Settlement efficiency: no settled non-#0 nodes yet.")

    return "\n".join(lines)


def _compute_active_mix(
    non_baseline: Sequence[ExplorationItem],
    items_by_id: Mapping[str, ExplorationItem],
) -> ActiveSearchMix:
    roots_d1: list[str] = []
    trunk_deepening: list[str] = []
    reference_deepening: list[str] = []
    multi_parent: list[str] = []

    for item in non_baseline:
        eid = (item.exploration_id or "").strip()
        if not eid or item.status not in ACTIVE_EXPLORATION_STATUSES:
            continue
        parents = unique_parent_ids(item)
        non_base_parents = tuple(p for p in parents if p != BASELINE_ID)
        if is_multi_parent_synthesis(parents, items_by_id):
            multi_parent.append(eid)
        elif not non_base_parents:
            roots_d1.append(eid)
        else:
            prov = (item.provisioned_from_parent_id or "").strip().lstrip("#")
            primary_pid = prov if (prov and prov in non_base_parents) else non_base_parents[0]
            primary_item = items_by_id.get(primary_pid)
            if primary_item is not None and primary_item.status == "reference":
                reference_deepening.append(eid)
            else:
                trunk_deepening.append(eid)

    return ActiveSearchMix(
        roots_d1=tuple(roots_d1),
        trunk_deepening=tuple(trunk_deepening),
        reference_deepening=tuple(reference_deepening),
        multi_parent=tuple(multi_parent),
    )


def _compute_lineage_slopes(
    all_items: list[ExplorationItem],
    items_by_id: Mapping[str, ExplorationItem],
    *,
    slope_window: int,
) -> tuple[LineageSlopeSummary, ...]:
    root_map = resolve_top_level_root_map(all_items)
    if not root_map:
        return ()

    measured_items = list(items_by_id.values())
    base_idx, grouped = group_measurements(measured_items)
    comparable = comparable_groups(measured_items, grouped)
    baselines = {k: comparison_baseline(obs, base_idx) for k, obs in comparable.items()}

    buckets: dict[str, list[tuple[int, ExplorationItem]]] = {}
    for idx, item in enumerate(all_items):
        eid = (item.exploration_id or "").strip()
        if not eid or eid == BASELINE_ID or item.status == "rejected":
            continue
        rid = root_map.get(eid, eid)
        buckets.setdefault(rid, []).append((idx, item))

    summaries: list[tuple[tuple[int, int, int, int, str], LineageSlopeSummary]] = []
    for root_id, entries in buckets.items():
        active_cnt = sum(1 for _, it in entries if it.status in ACTIVE_EXPLORATION_STATUSES)
        mature_cnt = sum(1 for _, it in entries if it.status == "mature")
        ref_cnt = sum(1 for _, it in entries if it.status == "reference")
        retired_cnt = sum(1 for _, it in entries if it.status == "retired")

        settled_kept = [(idx, it) for idx, it in entries if it.status in ("mature", "reference")]
        settled_kept.sort(key=lambda pair: item_settlement_order_key(pair[0], pair[1]))

        step_deltas: list[tuple[str, float]] = []
        for _, item in settled_kept:
            eid = (item.exploration_id or "").strip()
            marginal_gains: list[float] = []
            for meas in item.measurements:
                if meas.status != "valid" or meas.value is None:
                    continue
                key = (meas.condition, meas.metric, meas.unit, meas.direction)
                parent_anchor = resolve_parent_metric_anchors(
                    item, key, items_by_id
                ).strongest_parent
                if parent_anchor is not None:
                    if (pg := relative_improvement_percent(meas, parent_anchor.value)) is not None:
                        marginal_gains.append(pg)
                elif (bg := improvement_percent(meas, baselines.get(key))) is not None:
                    marginal_gains.append(bg)
            if marginal_gains:
                step_deltas.append((eid, round(sum(marginal_gains) / len(marginal_gains), 2)))

        recent_deltas = tuple(step_deltas[-slope_window:])
        mean_recent = (
            round(sum(d for _, d in recent_deltas) / len(recent_deltas), 2)
            if recent_deltas
            else None
        )
        root_item = items_by_id.get(root_id)
        root_name = root_item.name if root_item is not None else f"Node #{root_id}"
        latest_idx = max(idx for idx, _ in entries)
        summary = LineageSlopeSummary(
            root_id=root_id,
            root_name=root_name,
            active_count=active_cnt,
            mature_count=mature_cnt,
            reference_count=ref_cnt,
            retired_count=retired_cnt,
            recent_step_deltas_pct=recent_deltas,
            mean_recent_delta_pct=mean_recent,
        )
        rank = (
            -active_cnt,
            -(mature_cnt + ref_cnt),
            -len(entries),
            -latest_idx,
            root_id,
        )
        summaries.append((rank, summary))

    summaries.sort(key=lambda pair: pair[0])
    return tuple(summary for _, summary in summaries)


def _find_starved_reference_bases(
    all_items: Sequence[ExplorationItem],
) -> tuple[StarvedReferenceBase, ...]:
    parent_ids_with_children: set[str] = set()
    for item in all_items:
        if item.status == "rejected":
            continue
        for pid in unique_parent_ids(item):
            parent_ids_with_children.add(pid)

    starved: list[StarvedReferenceBase] = []
    for item in all_items:
        eid = (item.exploration_id or "").strip()
        if (
            not eid
            or eid == BASELINE_ID
            or item.status != "reference"
            or item.cleanup_pending
            or eid in parent_ids_with_children
        ):
            continue
        starved.append(StarvedReferenceBase(exploration_id=eid, name=item.name))
    return tuple(starved)


def _chronological_open_order_key(
    index: int, item: ExplorationItem
) -> tuple[int, float, int, int, str]:
    eid = (item.exploration_id or "").strip()
    numeric_id = int(eid) if eid.isdigit() else 10**9
    if item.started_at_seconds is not None:
        return (0, float(item.started_at_seconds), numeric_id, index, eid)
    return (1, float(numeric_id), numeric_id, index, eid)


def _compute_merge_rate(
    non_baseline: Sequence[ExplorationItem],
    items_by_id: Mapping[str, ExplorationItem],
    *,
    recent_window: int,
) -> MergeRateSummary:
    session_nodes = [(idx, it) for idx, it in enumerate(non_baseline) if it.reused_from is None]
    session_nodes.sort(key=lambda pair: _chronological_open_order_key(pair[0], pair[1]))
    recent_slice = [it for _, it in session_nodes[-recent_window:]]
    recent_merge_cnt = sum(
        1 for it in recent_slice if is_multi_parent_synthesis(unique_parent_ids(it), items_by_id)
    )
    recent_n = len(recent_slice)
    share = (recent_merge_cnt / recent_n) if recent_n > 0 else 0.0

    mature_m = 0
    ref_m = 0
    retired_m = 0
    for _, it in session_nodes:
        if not is_multi_parent_synthesis(unique_parent_ids(it), items_by_id):
            continue
        if it.status == "mature":
            mature_m += 1
        elif it.status == "reference":
            ref_m += 1
        elif it.status == "retired":
            retired_m += 1

    return MergeRateSummary(
        recent_window_count=recent_n,
        recent_merge_count=recent_merge_cnt,
        recent_merge_share=share,
        settled_merge_count=mature_m + ref_m + retired_m,
        mature_merge_count=mature_m,
        reference_merge_count=ref_m,
        retired_merge_count=retired_m,
    )


def _compute_settlement_efficiency(
    all_items: Sequence[ExplorationItem],
    *,
    recent_window: int,
) -> SettlementEfficiencySummary:
    settled_session = [
        (idx, it)
        for idx, it in enumerate(all_items)
        if (eid := (it.exploration_id or "").strip())
        and eid != BASELINE_ID
        and it.reused_from is None
        and it.status in ("mature", "reference", "retired")
    ]
    settled_session.sort(key=lambda pair: item_settlement_order_key(pair[0], pair[1]))
    recent_slice = [it for _, it in settled_session[-recent_window:]]

    return SettlementEfficiencySummary(
        recent_window_count=len(recent_slice),
        recent_mature_count=sum(1 for it in recent_slice if it.status == "mature"),
        recent_reference_count=sum(1 for it in recent_slice if it.status == "reference"),
        recent_retired_count=sum(1 for it in recent_slice if it.status == "retired"),
        total_mature_count=sum(1 for _, it in settled_session if it.status == "mature"),
        total_reference_count=sum(1 for _, it in settled_session if it.status == "reference"),
        total_retired_count=sum(1 for _, it in settled_session if it.status == "retired"),
    )


def _fmt_bucket(label: str, node_ids: Sequence[str]) -> str:
    if not node_ids:
        return f"0 {label}"
    ids_txt = ", ".join(f"#{eid}" for eid in node_ids)
    return f"{len(node_ids)} {label} ({ids_txt})"


def _clean_short_name(name: str) -> str:
    return " ".join(name.split())


def _fmt_signed_pct(val: float) -> str:
    if abs(val) < 0.05:
        return "0.0%"
    return f"{val:+.1f}%"


def _fmt_lineage_slope(ls: LineageSlopeSummary) -> str:
    counts = f"{ls.mature_count}M/{ls.reference_count}R/{ls.retired_count}ret"
    if ls.active_count > 0:
        counts = f"{ls.active_count}act, {counts}"
    if ls.recent_step_deltas_pct and ls.mean_recent_delta_pct is not None:
        steps = " -> ".join(f"#{eid} {_fmt_signed_pct(d)}" for eid, d in ls.recent_step_deltas_pct)
        plateau_tag = ", flat/plateau" if ls.is_flat_plateau else ""
        return (
            f"root #{ls.root_id} ({_clean_short_name(ls.root_name)}): "
            f"{steps} (avg {_fmt_signed_pct(ls.mean_recent_delta_pct)}/step{plateau_tag}; {counts})"
        )
    return (
        f"root #{ls.root_id} ({_clean_short_name(ls.root_name)}): no scalar deltas yet ({counts})"
    )
