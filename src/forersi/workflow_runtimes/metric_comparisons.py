# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Workflow-neutral baseline, reference-landmark, expectation-gap, and condition-lag primitives.

Owns the `(condition, metric, unit, direction)` comparison primitives, external landmark gap
evaluation (`AnchorGapSummary`, `evaluate_landmark_gaps`), candidate expectation-vs-actual checks
(`ExpectationGap`, `evaluate_expectation_gaps`), sibling-condition lag detection
(`ConditionLagAlert`, `detect_multi_condition_lag`), and `<session>/explorations/` artifact
filename constants shared between `workflow_runtimes` (`ExplorationPool`, `SessionMonitor`,
`TaskPoolWorkflow`, `telemetry_header`) and read-only presentation layers (`reporting`, `ui/tui`,
`ui/web`), so `workflow_runtimes` never imports backward from `forersi.reporting`.
"""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from typing import TYPE_CHECKING, Literal

from forersi.workflow_runtimes.types import BASELINE_ID

if TYPE_CHECKING:
    from forersi.workflow_runtimes.experiment_report import (
        ExperimentMetricResult,
        ParentMetricValue,
    )
    from forersi.workflow_runtimes.exploration_pool import ExplorationItem
    from forersi.workflow_runtimes.task_state import ReferenceLandmark

type ComparisonKey = tuple[str, str, str, str]
type AnchorVerdict = Literal["BEAT", "MATCHED", "BEHIND", "GAP"]
type ExpectationVerdict = Literal["EXCEEDED", "MET", "MISSED"]

FRONTIER_BRIEF_FILENAME = "frontier_brief.md"

__all__ = [
    "BASELINE_ID",
    "FRONTIER_BRIEF_FILENAME",
    "AnchorDelta",
    "AnchorGapSummary",
    "AnchorVerdict",
    "ComparisonKey",
    "ConditionLagAlert",
    "ExpectationGap",
    "ExpectationVerdict",
    "MeasuredBaseline",
    "Observation",
    "ParentComparisonSummary",
    "ParentMetricAnchor",
    "build_reference_match_tokens",
    "comparable_groups",
    "comparison_baseline",
    "comparison_key",
    "compute_ancestors_map",
    "count_nodes_referencing_token",
    "detect_multi_condition_lag",
    "evaluate_expectation_gaps",
    "evaluate_landmark_gaps",
    "format_condition_lag_summary",
    "format_expectation_gaps_summary",
    "format_improvement_percent",
    "format_landmark_number",
    "group_measurements",
    "improvement_percent",
    "match_active_landmarks_for_key",
    "match_landmarks_for_key",
    "node_references_token",
    "relative_improvement_percent",
    "resolve_parent_metric_anchors",
]


@dataclass(frozen=True)
class Observation:
    """One recorded `ExperimentMetricResult` paired with its pool order, timing, and lineage."""

    exploration_id: str
    index: int
    measurement: ExperimentMetricResult
    adopted: bool
    parent_ids: list[str]
    ancestor_ids: frozenset[str] = frozenset()
    item_name: str = ""
    measured_at_seconds: float | None = None
    evaluation_step: int | None = None
    node_duration_seconds: int | None = None
    experiment_unit_seconds: int | None = None
    reused_from: str | None = None
    stage: int | None = None


@dataclass(frozen=True)
class MeasuredBaseline:
    """Reference numeric value for `#0` and the `Observation` that reported it in pool order."""

    value: float
    source: Observation


@dataclass(frozen=True, slots=True)
class AnchorDelta:
    """Signed physical delta and anchor-denominator relative gap against one external landmark."""

    anchor: ReferenceLandmark
    role: Literal["floor", "target"]
    unit: str
    candidate_value: float
    signed_delta: float
    relative_vs_anchor_pct: float | None
    verdict: AnchorVerdict

    @property
    def is_behind(self) -> bool:
        """Return True when `candidate_value` has not yet reached `anchor.value`."""
        return self.verdict in ("BEHIND", "GAP")

    def format_delta_only(self, *, is_zh: bool = False) -> str:
        """Format `BEHIND by +20880 ms (-21.51% vs floor)` without repeating the anchor label."""
        unit_suffix = f" {self.unit}" if self.unit else ""
        delta_txt = format_landmark_number(self.signed_delta, signed=True)
        pct_txt = (
            "0%"
            if (
                self.relative_vs_anchor_pct is not None and abs(self.relative_vs_anchor_pct) < 0.005
            )
            else (
                f"{self.relative_vs_anchor_pct:+.2f}%"
                if self.relative_vs_anchor_pct is not None
                else "n/a"
            )
        )
        if is_zh:
            if self.verdict == "BEAT":
                return f"领先 {delta_txt}{unit_suffix}（{pct_txt}）"
            if self.verdict == "MATCHED":
                return "持平"
            if self.verdict == "BEHIND":
                return f"落后 {delta_txt}{unit_suffix}（{pct_txt}）"
            return f"差距 {delta_txt}{unit_suffix}（{pct_txt}）"

        role_word = "floor" if self.role == "floor" else "target"
        if self.verdict == "BEAT":
            return f"ahead of {role_word} by {delta_txt}{unit_suffix} ({pct_txt})"
        if self.verdict == "MATCHED":
            return f"on par with {role_word}"
        if self.verdict == "BEHIND":
            return f"trails floor by {delta_txt}{unit_suffix} ({pct_txt})"
        return f"gap to target {delta_txt}{unit_suffix} ({pct_txt})"

    def format_clause(
        self,
        *,
        include_label: bool = True,
        include_source: bool = False,
        is_zh: bool = False,
    ) -> str:
        """Format a complete human/agent-readable anchor comparison clause."""
        delta_clause = self.format_delta_only(is_zh=is_zh)
        if not include_label:
            return delta_clause
        unit_suffix = f" {self.unit}" if self.unit else ""
        anchor_val_txt = format_landmark_number(self.anchor.value)
        src_clause = (
            f", {self.anchor.source_ref}" if (include_source and self.anchor.source_ref) else ""
        )
        if is_zh:
            return (
                f"{self.anchor.label}（{anchor_val_txt}{unit_suffix}{src_clause}）：{delta_clause}"
            )
        return f"{self.anchor.label} ({anchor_val_txt}{unit_suffix}{src_clause}): {delta_clause}"

    def to_dict(self) -> dict[str, object]:
        """Serialize this anchor comparison into JSON-safe primitives for prompt catalogs."""
        return {
            "label": self.anchor.label,
            "kind": self.anchor.kind,
            "anchor_value": self.anchor.value,
            "source_ref": self.anchor.source_ref,
            "reproducible_in_env": self.anchor.reproducible_in_env,
            "falsified_by_checker": self.anchor.falsified_by_checker,
            "signed_delta": round(self.signed_delta, 8),
            "relative_vs_anchor_pct": (
                round(self.relative_vs_anchor_pct, 4)
                if self.relative_vs_anchor_pct is not None
                else None
            ),
            "verdict": self.verdict,
            "summary": self.format_clause(include_label=True, is_zh=False),
            "summary_zh": self.format_clause(include_label=True, is_zh=True),
        }


@dataclass(frozen=True, slots=True)
class AnchorGapSummary:
    """Strongest reproducible floor, strongest target/bound, and all landmark gap deltas on `key`."""

    key: ComparisonKey
    matched_landmarks: tuple[ReferenceLandmark, ...] = ()
    strongest_floor: ReferenceLandmark | None = None
    strongest_target: ReferenceLandmark | None = None
    vs_floor: AnchorDelta | None = None
    vs_target: AnchorDelta | None = None
    all_deltas: tuple[AnchorDelta, ...] = ()


@dataclass(frozen=True, slots=True)
class ParentMetricAnchor:
    """Resolved non-`#0` parent (or nearest measured non-`#0` ancestor) benchmark on one `ComparisonKey`."""

    direct_parent_id: str
    resolved_id: str
    value: float
    status: Literal["valid", "reference"]
    is_ancestor_fallback: bool = False


@dataclass(frozen=True, slots=True)
class ParentComparisonSummary:
    """Deduplicated parent/ancestor anchors, per-direct-parent lookup, and strongest parent on `key`."""

    key: ComparisonKey
    anchors: tuple[ParentMetricAnchor, ...] = ()
    by_direct_parent: Mapping[str, ParentMetricAnchor] = field(default_factory=dict)
    strongest_parent: ParentMetricAnchor | None = None


@dataclass(frozen=True, slots=True)
class ExpectationGap:
    """Measured actual value compared against a candidate's upfront `MetricTarget.expected_value`."""

    condition: str
    metric: str
    unit: str
    direction: str
    status: str
    expected_value: float
    actual_value: float
    signed_delta: float
    relative_gap_pct: float | None
    verdict: ExpectationVerdict

    @property
    def is_missed(self) -> bool:
        """Return `True` when the measured value fell short of `expected_value`."""
        return self.verdict == "MISSED"

    def format_clause(self) -> str:
        """Format a compact expectation-vs-actual clause in plain English."""
        unit_suffix = f" {self.unit}" if self.unit else ""
        act_txt = format_landmark_number(self.actual_value)
        exp_txt = format_landmark_number(self.expected_value)
        delta_txt = format_landmark_number(self.signed_delta, signed=True)
        pct_txt = (
            format_improvement_percent(self.relative_gap_pct)
            if self.relative_gap_pct is not None
            else "n/a"
        )
        status_tag = " [reference]" if self.status == "reference" else ""
        if self.verdict == "MET":
            outcome = "met"
        elif self.verdict == "EXCEEDED":
            outcome = f"exceeded by {delta_txt}{unit_suffix} / {pct_txt}"
        else:
            outcome = f"missed by {delta_txt}{unit_suffix} / {pct_txt}"
        return (
            f"`{self.condition} / {self.metric}`{status_tag}: "
            f"actual {act_txt}{unit_suffix} vs expected {exp_txt}{unit_suffix} ({outcome})"
        )


@dataclass(frozen=True, slots=True)
class ConditionLagAlert:
    """One condition whose frontier gain over `#0` trails a sibling condition on the same metric."""

    metric: str
    unit: str
    direction: str
    lagging_condition: str
    lagging_gain_pct: float
    lagging_best_id: str
    leader_condition: str
    leader_gain_pct: float
    leader_best_id: str
    deficit_pp: float

    def format_clause(self) -> str:
        """Format a compact sibling-condition lag clause in plain English."""
        return (
            f"`{self.lagging_condition}` ({format_improvement_percent(self.lagging_gain_pct)} on "
            f"#{self.lagging_best_id}) trails `{self.leader_condition}` "
            f"({format_improvement_percent(self.leader_gain_pct)} on #{self.leader_best_id}) "
            f"by {self.deficit_pp:.1f}pp"
        )


WILDCARD_LANDMARK_CONDITIONS: frozenset[str] = frozenset({"", "default", "*"})


def match_landmarks_for_key(
    key: ComparisonKey,
    landmarks: Sequence[ReferenceLandmark],
) -> tuple[ReferenceLandmark, ...]:
    """Match external landmarks to `(condition, metric, unit, direction)` without substring guessing.

    Matching proceeds across three explicit structural tiers after verifying compatible `direction`
    and `unit`:
      1. Exact `(condition, metric)` match (case-folded, trimmed).
      2. Wildcard/default condition (`""`, `"default"`, `"*"`) paired with an exact `metric` match.
      3. Explicit composite `<sub_benchmark>_<sub_metric>` or `<sub_benchmark>/<sub_metric>` join
         when a multi-benchmark suite records per-benchmark metrics under one evaluation condition
         (for example `condition="kaggle_full", metric="dfthcsos_ratio"` paired with a landmark
         declaring `condition="dfthcsos", metric="ratio"` or `metric="dfthcsos_ratio"`).
    """
    condition, metric, unit, direction = key
    condition_clean = condition.strip().lower()
    metric_clean = metric.strip().lower()
    unit_clean = unit.strip().lower()

    compatible = [
        landmark
        for landmark in landmarks
        if (landmark.direction is None or landmark.direction == direction)
        and (not landmark.unit or not unit_clean or landmark.unit.strip().lower() == unit_clean)
    ]
    if not compatible:
        return ()

    exact = tuple(
        landmark
        for landmark in compatible
        if landmark.condition.strip().lower() == condition_clean
        and landmark.metric.strip().lower() == metric_clean
    )
    if exact:
        return exact

    wildcard_condition = tuple(
        landmark
        for landmark in compatible
        if landmark.metric.strip().lower() == metric_clean
        and (
            landmark.condition.strip().lower() in WILDCARD_LANDMARK_CONDITIONS
            or condition_clean in WILDCARD_LANDMARK_CONDITIONS
        )
    )
    if wildcard_condition:
        return wildcard_condition

    composite_scoped: list[ReferenceLandmark] = []
    measurement_joined = {
        f"{condition_clean}_{metric_clean}",
        f"{condition_clean}/{metric_clean}",
        f"{condition_clean}.{metric_clean}",
    }
    for landmark in compatible:
        landmark_condition = landmark.condition.strip().lower()
        landmark_metric = landmark.metric.strip().lower()
        if not landmark_metric:
            continue
        landmark_joined = (
            {
                f"{landmark_condition}_{landmark_metric}",
                f"{landmark_condition}/{landmark_metric}",
                f"{landmark_condition}.{landmark_metric}",
            }
            if landmark_condition and landmark_condition not in WILDCARD_LANDMARK_CONDITIONS
            else set()
        )
        same_condition_scoped_tail = landmark_condition == condition_clean and any(
            metric_clean == f"{condition_clean}{sep}{landmark_metric}" for sep in ("/", "_", ".")
        )
        if (
            metric_clean in landmark_joined
            or landmark_metric in measurement_joined
            or same_condition_scoped_tail
        ):
            composite_scoped.append(landmark)
    return tuple(composite_scoped)


def match_active_landmarks_for_key(
    key: ComparisonKey,
    landmarks: Sequence[ReferenceLandmark],
) -> tuple[ReferenceLandmark, ...]:
    """Return unfalsified landmarks matching `key`, requiring floor reproducibility in env."""
    return tuple(
        landmark
        for landmark in match_landmarks_for_key(key, landmarks)
        if not landmark.falsified_by_checker
        and (
            landmark.kind not in ("oss_floor", "official_reference")
            or landmark.reproducible_in_env is not False
        )
    )


def build_reference_match_tokens(raw_reference: str) -> tuple[str, ...]:
    """Derive case-folded identifier tokens (`owner__repo`, `owner/repo`, `repo`) for citation checks."""
    cleaned = raw_reference.strip().strip("/").lower()
    if not cleaned:
        return ()
    for prefix in ("https://", "http://"):
        if cleaned.startswith(prefix):
            cleaned = cleaned.removeprefix(prefix)
    for host_prefix in ("github.com/", "www.github.com/", "gitlab.com/", "huggingface.co/"):
        if cleaned.startswith(host_prefix):
            cleaned = cleaned.removeprefix(host_prefix)
    cleaned = cleaned.removesuffix(".git").strip("/")
    if not cleaned:
        return ()

    tokens: list[str] = [cleaned]
    parts = [segment for segment in cleaned.split("/") if segment]
    if len(parts) >= 2:
        owner_repo = f"{parts[0]}/{parts[1]}"
        tokens.append(owner_repo)
        tokens.append(f"{parts[0]}__{parts[1]}")
        if len(parts[1]) >= 5:
            tokens.append(parts[1])
    base = parts[-1]
    tokens.append(base)
    if "__" in base:
        owner, repo = base.split("__", 1)
        if owner and repo:
            tokens.append(f"{owner}/{repo}")
            if len(repo) >= 5:
                tokens.append(repo)
    return tuple(dict.fromkeys(token for token in tokens if len(token) >= 4))


def node_references_token(item: ExplorationItem, raw_reference: str) -> bool:
    """Return `True` when `item` cites `raw_reference` in `external_refs` or primary node fields."""
    variants = build_reference_match_tokens(raw_reference)
    if not variants:
        return False
    haystack = " ".join(
        [
            item.name,
            item.description,
            item.analysis_summary or "",
            item.branch_stop_reason or "",
            *item.external_refs,
        ]
    ).lower()
    return any(token in haystack for token in variants)


def count_nodes_referencing_token(
    nodes: Sequence[ExplorationItem],
    raw_reference: str,
) -> int:
    """Count how many `nodes` cite `raw_reference` (or its normalized `owner/repo` slug)."""
    return sum(1 for item in nodes if node_references_token(item, raw_reference))


def evaluate_landmark_gaps(
    key: ComparisonKey,
    candidate_value: float | None,
    landmarks: Sequence[ReferenceLandmark],
) -> AnchorGapSummary:
    """Select `strongest_floor` and `strongest_target` on `key` and compute anchor-denominator gaps.

    Floor selection picks the best landmark with `kind in ('oss_floor', 'official_reference')`,
    `reproducible_in_env is not False`, and `not falsified_by_checker`. Target selection picks the
    best landmark with `kind in ('leaderboard_target', 'theoretical_bound')` and
    `not falsified_by_checker`. Relative percentage gaps divide by `abs(anchor.value)` so trailing
    a fast anchor (such as `117,952 ms` vs `97,072 ms`) reports an uncompressed deficit
    (`BEHIND by +20880 ms (-21.51% vs floor)`).
    """
    if not landmarks:
        return AnchorGapSummary(key=key)

    _, _, unit, direction = key
    higher_is_better = direction == "higher"
    matched = match_active_landmarks_for_key(key, landmarks)
    if not matched:
        return AnchorGapSummary(key=key)

    floor_candidates = [
        landmark for landmark in matched if landmark.kind in ("oss_floor", "official_reference")
    ]
    target_candidates = [
        landmark
        for landmark in matched
        if landmark.kind in ("leaderboard_target", "theoretical_bound")
    ]

    def orient(landmark: ReferenceLandmark) -> float:
        return landmark.value if higher_is_better else -landmark.value

    strongest_floor = max(floor_candidates, key=orient) if floor_candidates else None
    strongest_target = max(target_candidates, key=orient) if target_candidates else None

    if candidate_value is None or not math.isfinite(candidate_value):
        return AnchorGapSummary(
            key=key,
            matched_landmarks=matched,
            strongest_floor=strongest_floor,
            strongest_target=strongest_target,
        )

    vs_floor = (
        compute_single_anchor_delta(
            anchor=strongest_floor,
            role="floor",
            unit=unit or strongest_floor.unit,
            direction=direction,
            candidate_value=float(candidate_value),
        )
        if strongest_floor is not None
        else None
    )
    vs_target = (
        compute_single_anchor_delta(
            anchor=strongest_target,
            role="target",
            unit=unit or strongest_target.unit,
            direction=direction,
            candidate_value=float(candidate_value),
        )
        if strongest_target is not None
        else None
    )
    ordered_landmarks = sorted(matched, key=orient)
    all_deltas = tuple(
        compute_single_anchor_delta(
            anchor=landmark,
            role=("floor" if landmark.kind in ("oss_floor", "official_reference") else "target"),
            unit=unit or landmark.unit,
            direction=direction,
            candidate_value=float(candidate_value),
        )
        for landmark in ordered_landmarks
    )
    return AnchorGapSummary(
        key=key,
        matched_landmarks=matched,
        strongest_floor=strongest_floor,
        strongest_target=strongest_target,
        vs_floor=vs_floor,
        vs_target=vs_target,
        all_deltas=all_deltas,
    )


def _anchor_rounding_tolerance(value: float) -> float:
    """Return half-ULP decimal rounding tolerance (`0.5 * 10^-d`) when `value` carries fractional digits."""
    if not math.isfinite(value):
        return 1e-12
    abs_val = abs(value)
    base_tol = max(1e-12, abs_val * 1e-9)
    normalized = Decimal(str(abs_val)).normalize()
    exponent = normalized.as_tuple().exponent
    decimals = -exponent if isinstance(exponent, int) and exponent < 0 else 0
    if decimals <= 0:
        return base_tol
    return max(base_tol, 0.5 * (10.0**-decimals) + base_tol)


def compute_single_anchor_delta(
    *,
    anchor: ReferenceLandmark,
    role: Literal["floor", "target"],
    unit: str,
    direction: str,
    candidate_value: float,
) -> AnchorDelta:
    """Compute signed physical difference and `abs(anchor.value)`-normalized percentage gap."""
    signed_delta = candidate_value - anchor.value
    oriented_gain = signed_delta if direction == "higher" else -signed_delta
    denom = abs(anchor.value)
    relative_pct = (oriented_gain / denom * 100.0) if denom > 0.0 else None
    tol = _anchor_rounding_tolerance(anchor.value)
    if abs(oriented_gain) <= tol:
        verdict: AnchorVerdict = "MATCHED"
    elif oriented_gain > 0.0:
        verdict = "BEAT"
    else:
        verdict = "BEHIND" if role == "floor" else "GAP"
    return AnchorDelta(
        anchor=anchor,
        role=role,
        unit=unit,
        candidate_value=candidate_value,
        signed_delta=signed_delta,
        relative_vs_anchor_pct=relative_pct,
        verdict=verdict,
    )


def format_landmark_number(value: float, *, signed: bool = False) -> str:
    """Format physical metric values and deltas without scientific-notation distortion on integers."""
    if not math.isfinite(value):
        return str(value)
    if abs(value) < 1e-15:
        return "+0" if signed else "0"
    abs_val = abs(value)
    if abs_val >= 1.0 and abs_val < 1e12 and abs(value - round(value)) < 1e-6:
        rounded_int = round(value)
        return f"{rounded_int:+d}" if signed else f"{rounded_int:d}"
    if 1e-4 <= abs_val < 1e9:
        decimals = 2 if abs_val >= 1000.0 else 5
        text = f"{value:+.{decimals}f}" if signed else f"{value:.{decimals}f}"
        stripped = text.rstrip("0").rstrip(".")
        return stripped if stripped not in ("", "+", "-") else ("+0" if signed else "0")
    return f"{value:+.3e}" if signed else f"{value:.3e}"


def compute_ancestors_map(items: Sequence[ExplorationItem]) -> dict[str, frozenset[str]]:
    """Return `{exploration_id: transitive_ancestor_ids}` across `items`."""
    parents_by_id = {
        item.exploration_id: tuple(dict.fromkeys(item.parent_exploration_ids))
        for item in items
        if item.exploration_id is not None
    }
    ancestors_by_id: dict[str, frozenset[str]] = {}

    def resolve_ancestors(node_id: str, visiting: frozenset[str] = frozenset()) -> frozenset[str]:
        if node_id in ancestors_by_id:
            return ancestors_by_id[node_id]
        direct = parents_by_id.get(node_id, ())
        found = set(direct)
        next_visiting = visiting | {node_id}
        for parent_id in direct:
            if parent_id not in next_visiting:
                found.update(resolve_ancestors(parent_id, next_visiting))
        resolved = frozenset(found)
        ancestors_by_id[node_id] = resolved
        return resolved

    for node_id in parents_by_id:
        resolve_ancestors(node_id)
    return ancestors_by_id


def group_measurements(
    items: list[ExplorationItem],
    *,
    include_stage_history: bool = False,
    current_elapsed_seconds: float | None = None,
) -> tuple[int | None, dict[ComparisonKey, list[Observation]]]:
    """Partition `items`'s measurements by `(condition, metric, unit, direction)`.

    Returns `(baseline_index, grouped_observations)`, where `baseline_index` is `#0`'s position
    in `items` (or `None` if `#0` is absent).
    """
    baseline_index = None
    ancestors_by_id = compute_ancestors_map(items)

    groups: defaultdict[ComparisonKey, list[Observation]] = defaultdict(list)
    for index, item in enumerate(items):
        exploration_id = item.exploration_id
        assert exploration_id is not None
        if exploration_id == BASELINE_ID:
            baseline_index = index
        ancestors = ancestors_by_id[exploration_id]
        node_duration = item.node_duration_seconds(current_elapsed_seconds)
        unit_scale = max(1, item.required_units)
        if include_stage_history:
            for stage_record in item.prior_stage_evaluations:
                stage_duration = (
                    stage_record.duration_seconds if stage_record.duration_seconds > 0 else None
                )
                raw_stage_units = (
                    stage_record.unit_seconds
                    if stage_record.unit_seconds is not None
                    else stage_record.duration_seconds * unit_scale
                )
                stage_unit_seconds = raw_stage_units if raw_stage_units > 0 else None
                for result in stage_record.measurements:
                    groups[comparison_key(result)].append(
                        Observation(
                            exploration_id,
                            index,
                            result,
                            False,
                            item.parent_exploration_ids,
                            ancestors,
                            item.name,
                            measured_at_seconds=stage_record.measured_at_seconds,
                            evaluation_step=stage_record.evaluation_step,
                            node_duration_seconds=stage_duration,
                            experiment_unit_seconds=stage_unit_seconds,
                            reused_from=item.reused_from,
                            stage=stage_record.stage,
                        )
                    )
            latest_units = (
                item.experiment_unit_seconds
                if item.experiment_unit_seconds is not None
                else (item.experiment_duration_seconds or 0) * unit_scale
            )
            final_unit_seconds = latest_units if latest_units > 0 else None
        else:
            total_units = item.total_experiment_unit_seconds()
            final_unit_seconds = total_units if total_units > 0 else None
        for result in item.measurements:
            groups[comparison_key(result)].append(
                Observation(
                    exploration_id,
                    index,
                    result,
                    result.condition in item.adopted_conditions,
                    item.parent_exploration_ids,
                    ancestors,
                    item.name,
                    measured_at_seconds=item.measured_at_seconds,
                    evaluation_step=item.evaluation_step,
                    node_duration_seconds=node_duration,
                    experiment_unit_seconds=final_unit_seconds,
                    reused_from=item.reused_from,
                    stage=None,
                )
            )
    return baseline_index, dict(groups)


def comparison_baseline(
    observations: list[Observation],
    baseline_index: int | None,
) -> MeasuredBaseline | None:
    """Resolve the `#0` baseline value for one comparable `observations` series.

    Prefers `#0`'s own `"valid"` measurement when present, then the earliest `"valid"` descendant
    that measured `#0` as an explicit control, and finally `#0`'s numeric `"reference"` measurement
    when the unedited starting point partially violated task constraints under load.
    """
    if baseline_index is None:
        return None
    for row in observations:
        if row.index == baseline_index and row.measurement.status == "valid":
            assert row.measurement.value is not None
            return MeasuredBaseline(row.measurement.value, row)
    for row in observations:
        if row.measurement.status == "valid" and BASELINE_ID in row.ancestor_ids:
            for control in row.measurement.parents:
                if control.exploration_id == BASELINE_ID:
                    return MeasuredBaseline(control.value, row)
    for row in observations:
        if (
            row.index == baseline_index
            and row.measurement.status == "reference"
            and row.measurement.value is not None
        ):
            return MeasuredBaseline(row.measurement.value, row)
    for row in observations:
        if row.measurement.status == "reference" and BASELINE_ID in row.ancestor_ids:
            for control in row.measurement.parents:
                if control.exploration_id == BASELINE_ID:
                    return MeasuredBaseline(control.value, row)
    return None


def relative_improvement_percent(
    result: ExperimentMetricResult,
    reference_value: float | None,
    *,
    allow_reference: bool = False,
) -> float | None:
    """Compute signed percentage gain of `result` over `reference_value` (positive = better)."""
    allowed_statuses = ("valid", "reference") if allow_reference else ("valid",)
    if (
        result.status not in allowed_statuses
        or result.value is None
        or reference_value is None
        or reference_value == 0
    ):
        return None
    change = (
        result.value - reference_value
        if result.direction == "higher"
        else reference_value - result.value
    )
    return change / abs(reference_value) * 100


def improvement_percent(
    result: ExperimentMetricResult,
    baseline: MeasuredBaseline | None,
    *,
    allow_reference: bool = False,
) -> float | None:
    """Compute signed percentage gain of `result` over `baseline` (positive = better)."""
    return relative_improvement_percent(
        result,
        baseline.value if baseline is not None else None,
        allow_reference=allow_reference,
    )


def format_improvement_percent(gain: float) -> str:
    """Format a percentage gain cleanly (`+1120%`, `+61.2%`, `0%`) without scientific notation."""
    if abs(gain) < 0.005:
        return "0%"
    if abs(gain) >= 100:
        return f"{gain:+.0f}%"
    return f"{gain:+.3g}%"


def comparable_groups(
    items: list[ExplorationItem],
    groups: dict[ComparisonKey, list[Observation]],
) -> dict[ComparisonKey, list[Observation]]:
    """Filter `groups` to cross-exploration comparison series, excluding exploratory-only metrics."""
    target_keys = {
        target.comparison_key()
        for item in items
        if item.status != "rejected"
        for target in item.target_metrics
    }
    return {
        key: observations
        for key, observations in groups.items()
        if key in target_keys
        or any(
            obs.measurement.status == "valid"
            or obs.exploration_id == BASELINE_ID
            or any(ctrl.exploration_id == BASELINE_ID for ctrl in obs.measurement.parents)
            for obs in observations
        )
        or len(
            {
                obs.exploration_id
                for obs in observations
                if obs.measurement.status == "reference" and obs.measurement.value is not None
            }
        )
        >= 2
    }


def comparison_key(result: ExperimentMetricResult) -> ComparisonKey:
    """Return `(condition, metric, unit, direction)` identifying comparable measurements."""
    return result.condition, result.metric, result.unit, result.direction


def _select_item_key_measurement(
    candidate: ExplorationItem,
    key: ComparisonKey,
    *,
    allow_reference: bool,
) -> tuple[float, Literal["valid", "reference"]] | None:
    """Return `(value, status)` on `candidate` for `key`, preferring `'valid'` over `'reference'`."""
    matches = [
        m for m in candidate.measurements if comparison_key(m) == key and m.value is not None
    ]
    for m in matches:
        if m.status == "valid" and m.value is not None:
            return float(m.value), "valid"
    if allow_reference:
        for m in matches:
            if m.status == "reference" and m.value is not None:
                return float(m.value), "reference"
    return None


def resolve_parent_metric_anchors(
    item: ExplorationItem,
    key: ComparisonKey,
    items_by_id: Mapping[str, ExplorationItem],
    *,
    same_run_controls: Sequence[ParentMetricValue] = (),
    allow_reference: bool = False,
    candidate_is_reference: bool = False,
) -> ParentComparisonSummary:
    """Resolve non-`#0` parent benchmarks (with nearest non-`#0` ancestor fallback) and strongest parent.

    For each non-`#0` ID in `item.parent_exploration_ids`:
      1. Prefer an explicit same-run `ParentControlResult` for that parent ID.
      2. Otherwise check the direct parent's recorded measurements on `key`.
      3. When a direct parent never measured `key` (for instance a fast-screen sub-condition),
         walk BFS level-by-level up `parent_exploration_ids` (stopping before `#0`) to find the
         nearest measured non-`#0` ancestor, picking the strongest value if siblings tie in hop depth.
    """
    if item.exploration_id == BASELINE_ID:
        return ParentComparisonSummary(key=key, by_direct_parent={})

    higher_is_better = key[3] == "higher"
    control_by_id = {c.exploration_id: float(c.value) for c in same_run_controls}
    control_status: Literal["valid", "reference"] = (
        "reference" if (candidate_is_reference and allow_reference) else "valid"
    )

    def rank_pair(val: float, st: Literal["valid", "reference"]) -> tuple[int, float]:
        return (1 if st == "valid" else 0, val if higher_is_better else -val)

    by_direct: dict[str, ParentMetricAnchor] = {}
    for direct_pid in dict.fromkeys(item.parent_exploration_ids):
        if not direct_pid or direct_pid == BASELINE_ID:
            continue
        if direct_pid in control_by_id:
            by_direct[direct_pid] = ParentMetricAnchor(
                direct_parent_id=direct_pid,
                resolved_id=direct_pid,
                value=control_by_id[direct_pid],
                status=control_status,
                is_ancestor_fallback=False,
            )
            continue
        direct_item = items_by_id.get(direct_pid)
        if direct_item is None:
            continue
        direct_hit = _select_item_key_measurement(
            direct_item,
            key,
            allow_reference=allow_reference,
        )
        if direct_hit is not None:
            by_direct[direct_pid] = ParentMetricAnchor(
                direct_parent_id=direct_pid,
                resolved_id=direct_pid,
                value=direct_hit[0],
                status=direct_hit[1],
                is_ancestor_fallback=False,
            )
            continue
        if any(comparison_key(m) == key and m.status == "failed" for m in direct_item.measurements):
            continue

        frontier_ids = [
            pid
            for pid in dict.fromkeys(direct_item.parent_exploration_ids)
            if pid and pid != BASELINE_ID
        ]
        visited: set[str] = {direct_pid}
        best_anc: tuple[str, float, Literal["valid", "reference"]] | None = None
        while frontier_ids and best_anc is None:
            next_frontier: list[str] = []
            hop_hits: list[tuple[str, float, Literal["valid", "reference"]]] = []
            for anc_id in frontier_ids:
                if anc_id in visited or anc_id == BASELINE_ID:
                    continue
                visited.add(anc_id)
                if anc_id in control_by_id:
                    hop_hits.append((anc_id, control_by_id[anc_id], control_status))
                    continue
                anc_item = items_by_id.get(anc_id)
                if anc_item is None:
                    continue
                hit = _select_item_key_measurement(
                    anc_item,
                    key,
                    allow_reference=allow_reference,
                )
                if hit is not None:
                    hop_hits.append((anc_id, hit[0], hit[1]))
                else:
                    next_frontier.extend(
                        p
                        for p in dict.fromkeys(anc_item.parent_exploration_ids)
                        if p and p != BASELINE_ID and p not in visited
                    )
            if hop_hits:
                best_anc = max(hop_hits, key=lambda row: rank_pair(row[1], row[2]))
            else:
                frontier_ids = next_frontier
        if best_anc is not None:
            by_direct[direct_pid] = ParentMetricAnchor(
                direct_parent_id=direct_pid,
                resolved_id=best_anc[0],
                value=best_anc[1],
                status=best_anc[2],
                is_ancestor_fallback=True,
            )

    dedup_by_resolved: dict[str, ParentMetricAnchor] = {}
    for anchor in by_direct.values():
        existing = dedup_by_resolved.get(anchor.resolved_id)
        if existing is None or (existing.is_ancestor_fallback and not anchor.is_ancestor_fallback):
            dedup_by_resolved[anchor.resolved_id] = anchor

    unique_anchors = tuple(dedup_by_resolved.values())
    strongest = (
        max(unique_anchors, key=lambda a: rank_pair(a.value, a.status)) if unique_anchors else None
    )
    return ParentComparisonSummary(
        key=key,
        anchors=unique_anchors,
        by_direct_parent=by_direct,
        strongest_parent=strongest,
    )


def evaluate_expectation_gaps(item: ExplorationItem) -> tuple[ExpectationGap, ...]:
    """Compare each upfront `MetricTarget.expected_value` on `item` against measured values.

    Called by `telemetry_header`, `ExplorerPoolDriver`, and diagnostic probes to surface objective
    shortfalls before reflection or review. Prefers `"valid"` measurements over `"reference"` when
    both exist for the same `(condition, metric, direction)` and orders shortfalls worst-first.
    """
    if not item.target_metrics or not item.measurements:
        return ()

    measured_by_key: dict[tuple[str, str, str], ExperimentMetricResult] = {}
    for measurement in item.measurements:
        if (
            measurement.value is None
            or not math.isfinite(measurement.value)
            or measurement.status not in ("valid", "reference")
        ):
            continue
        key = (
            measurement.condition.strip().lower(),
            measurement.metric.strip().lower(),
            measurement.direction,
        )
        previous = measured_by_key.get(key)
        if previous is None or (previous.status != "valid" and measurement.status == "valid"):
            measured_by_key[key] = measurement

    gaps: list[ExpectationGap] = []
    seen_targets: set[tuple[str, str, str]] = set()
    for target in item.target_metrics:
        if target.expected_value is None or not math.isfinite(target.expected_value):
            continue
        key = (
            target.condition.strip().lower(),
            target.metric.strip().lower(),
            target.direction,
        )
        if key in seen_targets:
            continue
        seen_targets.add(key)
        measurement = measured_by_key.get(key)
        if measurement is None or measurement.value is None:
            continue
        expected = float(target.expected_value)
        actual = float(measurement.value)
        signed_delta = actual - expected
        oriented_delta = signed_delta if target.direction == "higher" else -signed_delta
        denom = abs(expected)
        relative_pct = (oriented_delta / denom * 100.0) if denom > 0.0 else None
        tol = _anchor_rounding_tolerance(expected)
        if abs(oriented_delta) <= tol:
            verdict: ExpectationVerdict = "MET"
        elif oriented_delta > 0.0:
            verdict = "EXCEEDED"
        else:
            verdict = "MISSED"
        gaps.append(
            ExpectationGap(
                condition=target.condition,
                metric=target.metric,
                unit=measurement.unit or target.unit,
                direction=target.direction,
                status=measurement.status,
                expected_value=expected,
                actual_value=actual,
                signed_delta=signed_delta,
                relative_gap_pct=relative_pct,
                verdict=verdict,
            )
        )

    def _sort_key(gap: ExpectationGap) -> tuple[int, float, str, str]:
        tier = 0 if gap.verdict == "MISSED" else (1 if gap.verdict == "EXCEEDED" else 2)
        pct = gap.relative_gap_pct if gap.relative_gap_pct is not None else 0.0
        magnitude = pct if gap.verdict == "MISSED" else -pct
        return (tier, magnitude, gap.condition.lower(), gap.metric.lower())

    gaps.sort(key=_sort_key)
    return tuple(gaps)


def format_expectation_gaps_summary(
    gaps: Sequence[ExpectationGap],
    *,
    max_missed: int = 4,
    max_hits: int = 2,
) -> str:
    """Format an objective expectation-vs-actual summary, surfacing worst shortfalls first."""
    if not gaps:
        return ""
    missed = [gap for gap in gaps if gap.is_missed]
    met_or_exceeded = [gap for gap in gaps if not gap.is_missed]
    total = len(gaps)
    clauses: list[str] = []
    if missed:
        head = f"{len(missed)}/{total} missed expectation ({len(met_or_exceeded)} met/exceeded)"
        shown_missed = [gap.format_clause() for gap in missed[:max_missed]]
        if len(missed) > max_missed:
            shown_missed.append(f"+{len(missed) - max_missed} more missed")
        clauses.append(f"{head}: {'; '.join(shown_missed)}")
        exceeded = [gap for gap in met_or_exceeded if gap.verdict == "EXCEEDED"]
        if exceeded and max_hits > 0:
            clauses.append(
                "exceeded: " + "; ".join(gap.format_clause() for gap in exceeded[:max_hits])
            )
    else:
        head = f"all {total}/{total} met or exceeded expectation"
        highlighted = [gap for gap in met_or_exceeded if gap.verdict == "EXCEEDED"][:max_hits]
        if highlighted:
            clauses.append(f"{head}: {'; '.join(gap.format_clause() for gap in highlighted)}")
        else:
            clauses.append(head)
    return "; ".join(clauses)


def detect_multi_condition_lag(
    items: Sequence[ExplorationItem],
    *,
    min_leader_gain_pct: float = 10.0,
    min_deficit_pp: float = 10.0,
) -> tuple[ConditionLagAlert, ...]:
    """Detect sibling conditions sharing `(metric, unit, direction)` whose frontier gain lags sharply.

    Called by `telemetry_header` and `ExplorerPoolDriver` to expose proxy-screen skew (for example,
    a high-concurrency condition surging `+41.8%` over `#0` while a low-concurrency sibling trails
    at `+14.4%`) without generating false alarms on unrelated gate metrics such as accuracy.
    """
    item_list = list(items)
    if not item_list:
        return ()
    baseline_index, raw_groups = group_measurements(item_list, include_stage_history=False)
    groups = comparable_groups(item_list, raw_groups)

    by_metric: dict[
        tuple[str, str, str],
        list[tuple[str, str, str, str, str, float]],
    ] = defaultdict(list)
    for key, observations in groups.items():
        condition, metric, unit, direction = key
        valid_obs = [
            obs
            for obs in observations
            if obs.measurement.status == "valid"
            and obs.measurement.value is not None
            and math.isfinite(obs.measurement.value)
        ]
        if not valid_obs:
            continue
        baseline = comparison_baseline(observations, baseline_index)
        if baseline is None:
            continue
        sign = 1.0 if direction == "higher" else -1.0
        best_obs = max(valid_obs, key=lambda obs: sign * float(obs.measurement.value or 0.0))
        gain_pct = improvement_percent(best_obs.measurement, baseline)
        if gain_pct is None or not math.isfinite(gain_pct):
            continue
        by_metric[(metric.strip().lower(), unit.strip().lower(), direction)].append(
            (condition, metric, unit, direction, best_obs.exploration_id, float(gain_pct))
        )

    alerts: list[ConditionLagAlert] = []
    for entries in by_metric.values():
        if len(entries) < 2:
            continue
        leader = max(entries, key=lambda entry: entry[5])
        leader_gain = leader[5]
        if leader_gain < min_leader_gain_pct:
            continue
        for entry in entries:
            if entry[0] == leader[0]:
                continue
            deficit_pp = leader_gain - entry[5]
            if deficit_pp >= min_deficit_pp and entry[5] < 0.5 * leader_gain:
                alerts.append(
                    ConditionLagAlert(
                        metric=entry[1],
                        unit=entry[2],
                        direction=entry[3],
                        lagging_condition=entry[0],
                        lagging_gain_pct=entry[5],
                        lagging_best_id=entry[4],
                        leader_condition=leader[0],
                        leader_gain_pct=leader_gain,
                        leader_best_id=leader[4],
                        deficit_pp=deficit_pp,
                    )
                )

    alerts.sort(key=lambda alert: (-alert.deficit_pp, -alert.leader_gain_pct, alert.metric.lower()))
    return tuple(alerts)


def format_condition_lag_summary(
    alerts: Sequence[ConditionLagAlert],
    *,
    max_metrics: int = 3,
    max_per_metric: int = 2,
) -> str:
    """Group `ConditionLagAlert`s by metric into one concise, high-signal multi-condition summary."""
    if not alerts:
        return ""
    grouped: dict[tuple[str, str, str], list[ConditionLagAlert]] = {}
    for alert in alerts:
        grouped.setdefault(
            (alert.metric.strip().lower(), alert.unit.strip().lower(), alert.direction),
            [],
        ).append(alert)
    ranked_metrics = sorted(
        grouped.values(),
        key=lambda metric_alerts: (
            -max(a.deficit_pp for a in metric_alerts),
            metric_alerts[0].metric.lower(),
        ),
    )
    parts: list[str] = []
    for metric_alerts in ranked_metrics[:max_metrics]:
        leader = metric_alerts[0]
        laggers = ", ".join(
            f"`{a.lagging_condition}` ({format_improvement_percent(a.lagging_gain_pct)} on #{a.lagging_best_id})"
            for a in metric_alerts[:max_per_metric]
        )
        extra = (
            f" (+{len(metric_alerts) - max_per_metric} more)"
            if len(metric_alerts) > max_per_metric
            else ""
        )
        parts.append(
            f"`{leader.metric}`: {laggers}{extra} vs leader `{leader.leader_condition}` "
            f"({format_improvement_percent(leader.leader_gain_pct)} on #{leader.leader_best_id})"
        )
    if len(ranked_metrics) > max_metrics:
        parts.append(f"+{len(ranked_metrics) - max_metrics} more metric(s)")
    return "; ".join(parts)
