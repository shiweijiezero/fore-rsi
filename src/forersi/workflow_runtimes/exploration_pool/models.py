# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Typed exploration lineage models and execution-efficiency telemetry.

Owns the `ExplorationSubmission`, `ExplorationItem`, and `SessionProgress` domain contracts,
execution-efficiency and evaluation-turnaround aggregators shared across `ExplorationPool` and
runtime telemetry readers.
"""

from __future__ import annotations

import math
import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from statistics import median
from typing import Annotated, Literal
from urllib.parse import quote

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    FiniteFloat,
    PositiveInt,
    field_validator,
)

from forersi.workflow_runtimes.evaluation.report import (
    ExperimentMetricResult,
    ExperimentResultRecord,
    MetricTarget,
)
from forersi.workflow_runtimes.types import RequiredText, SingleLineText

__all__ = [
    "ACTIVE_EXPLORATION_STATUSES",
    "EXPLORATIONS_DIR_NAME",
    "EXPLORATION_DB_FILENAME",
    "EXPLORATION_NAME_FIELD_DESCRIPTION",
    "EXPLORATION_RECORD_FILENAME",
    "NODE_ALLOWED_TRANSITIONS",
    "SETTLED_EXPLORATION_STATUSES",
    "ExplorationItem",
    "ExplorationItemStatus",
    "ExplorationNameInput",
    "ExplorationSubmission",
    "SessionProgress",
    "StaleNodeStateError",
    "exploration_item_directory",
    "format_minute_duration",
    "format_node_status_badge",
    "format_seconds",
    "normalize_external_ref_entry",
    "normalize_knowledge_ref_entry",
    "resolve_round_experiment_duration_seconds",
    "summarize_evaluation_turnaround_telemetry",
]

EXPLORATIONS_DIR_NAME = "explorations"
EXPLORATION_DB_FILENAME = "lineage.sqlite3"
EXPLORATION_RECORD_FILENAME = "record.md"
_BARE_KNOWLEDGE_REL_RE = re.compile(
    r"^(?:\.\./)?([A-Za-z0-9][A-Za-z0-9_-]*(?:/[A-Za-z0-9][A-Za-z0-9_-]*)+(?:/[A-Za-z0-9][A-Za-z0-9_.-]*|\.[A-Za-z0-9_-]+))$"
)
_NON_KNOWLEDGE_BARE_PREFIXES: frozenset[str] = frozenset(
    {
        "cache",
        "shared",
        "workspaces",
        "workspace",
        "explorations",
        "artifacts",
        "report_assets",
        "subworkflows",
        "src",
        "docs",
        "tests",
        "scripts",
    }
)
_EXPLICIT_DISPROVED_SUFFIX_RE = re.compile(
    r"\s*\((?:disproved|falsified|outdated|narrowed|已证伪|证伪)\)\s*$",
    re.IGNORECASE,
)
EXPLORATION_NAME_FIELD_DESCRIPTION = (
    "Natural concise engineering title in the active task's language: for derived nodes, state "
    "plainly which parent `#ID` (or merged `#ID`s) this node builds on and what concrete change "
    "it makes; on `#0`, name the starting baseline."
)


def normalize_external_ref_entry(raw_entry: str) -> str:
    """Normalize an external reference cleanly, dropping internal session paths and shortening research/cache paths."""
    text = " ".join(str(raw_entry).strip().split()).strip("`'\"")
    if not text:
        return ""
    if "://" in text:
        return text
    normalized = text.replace("\\", "/").strip()
    while normalized.startswith("./"):
        normalized = normalized[2:]
    lower = normalized.lower()
    for internal_prefix in ("workspaces/", "explorations/", "knowledge/"):
        if lower.startswith(internal_prefix) or f"/{internal_prefix}" in lower:
            return ""
    for marker, short_prefix in (
        ("runtime/research/repos/", "research/repos/"),
        ("runtime/research/literature/", "research/literature/"),
        ("research/repos/", "research/repos/"),
        ("research/literature/", "research/literature/"),
        ("cache/repos/", "cache/repos/"),
        ("cache/literature/", "cache/literature/"),
    ):
        if lower.startswith(marker):
            return short_prefix + normalized[len(marker) :]
        nested = f"/{marker}"
        pos = lower.rfind(nested)
        if pos >= 0:
            return short_prefix + normalized[pos + len(nested) :]
    return normalized


type ExplorationItemStatus = Literal[
    "pending_confirmation",
    "approved",
    "rejected",
    "exploring",
    "queued_for_experiment",
    "experimenting",
    "reference",
    "retired",
    "mature",
]

ACTIVE_EXPLORATION_STATUSES: frozenset[ExplorationItemStatus] = frozenset(
    {
        "pending_confirmation",
        "approved",
        "exploring",
        "queued_for_experiment",
        "experimenting",
    }
)

SETTLED_EXPLORATION_STATUSES: frozenset[ExplorationItemStatus] = frozenset(
    {
        "mature",
        "reference",
        "retired",
        "rejected",
    }
)

# Explicit CAS state-machine transition table. Ordinary `SETTLED -> *` transitions are forbidden;
# only Watchdog invalidation (`allow_oversight_override=True`) may demote `mature|reference -> retired`,
# and only `ExplorationPool.restore_node` may restore from `retired`.
NODE_ALLOWED_TRANSITIONS: Mapping[ExplorationItemStatus, frozenset[ExplorationItemStatus]] = {
    "pending_confirmation": frozenset(
        {
            "approved",
            "exploring",
            "queued_for_experiment",
            "mature",
            "reference",
            "retired",
            "rejected",
        }
    ),
    "approved": frozenset({"exploring", "queued_for_experiment", "retired", "rejected"}),
    "exploring": frozenset(
        {
            "exploring",
            "queued_for_experiment",
            "experimenting",
            "pending_confirmation",
            "mature",
            "reference",
            "retired",
            "rejected",
        }
    ),
    "queued_for_experiment": frozenset(
        {
            "experimenting",
            "exploring",
            "pending_confirmation",
            "retired",
            "rejected",
        }
    ),
    "experimenting": frozenset(
        {
            "exploring",
            "queued_for_experiment",
            "pending_confirmation",
            "retired",
            "rejected",
        }
    ),
    "mature": frozenset(),
    "reference": frozenset(),
    "retired": frozenset(),
    "rejected": frozenset(),
}


class StaleNodeStateError(RuntimeError):
    """Raised when an atomic SQLite CAS status transition observes stale status or `row_version`."""

    def __init__(
        self,
        exploration_id: str,
        *,
        expected_status: ExplorationItemStatus | Collection[ExplorationItemStatus],
        expected_row_version: int,
        actual_status: ExplorationItemStatus,
        actual_row_version: int,
        reason: str = "",
    ) -> None:
        self.exploration_id = exploration_id
        self.expected_status = expected_status
        self.expected_row_version = expected_row_version
        self.actual_status = actual_status
        self.actual_row_version = actual_row_version
        detail = f" ({reason})" if reason else ""
        super().__init__(
            f"Stale CAS on exploration #{exploration_id}: expected status={expected_status!r} "
            f"v{expected_row_version}, found status={actual_status!r} v{actual_row_version}{detail}."
        )


def format_node_status_badge(
    status: str,
    branch_stop_reason: str | None = None,
    *,
    is_zh: bool = False,
) -> str:
    """Return the single canonical localized node status badge shared by TUI and reports.

    When `status == 'retired'` and `branch_stop_reason` is non-empty, renders a single
    `被终止` / `Terminated` badge (eliminating duplicate `未采纳 + 已停止` noise).
    """
    clean_status = (status or "").strip().lower()
    has_stop_reason = bool(branch_stop_reason and branch_stop_reason.strip())
    if clean_status == "retired":
        if has_stop_reason:
            return "被终止" if is_zh else "Terminated"
        return "未采纳" if is_zh else "Retired"
    if clean_status == "rejected":
        return "未采纳" if is_zh else "Not adopted"
    if clean_status == "mature":
        return "已采纳" if is_zh else "Mature"
    if clean_status == "reference":
        return "参考节点" if is_zh else "Reference"
    if clean_status == "pending_confirmation":
        return "审查中" if is_zh else "Reviewing"
    if clean_status == "experimenting":
        return "实验中" if is_zh else "Experimenting"
    if clean_status == "queued_for_experiment":
        return "排队中" if is_zh else "Queued"
    if clean_status == "exploring":
        return "探索中" if is_zh else "Exploring"
    if clean_status == "approved":
        return "待探索" if is_zh else "Approved"
    if clean_status == "blocked":
        return "待清理" if is_zh else "Cleanup pending"
    return clean_status or ("未知" if is_zh else "Unknown")


ExplorationNameInput = Annotated[
    SingleLineText,
    Field(max_length=160, description=EXPLORATION_NAME_FIELD_DESCRIPTION),
]


class ExplorationSubmission(BaseModel):
    """Proposed direction, parent references, and experiment specification submitted by an Explorer."""

    model_config = ConfigDict(extra="forbid", strict=True, validate_assignment=True)

    name: SingleLineText = Field(
        max_length=160,
        description=EXPLORATION_NAME_FIELD_DESCRIPTION,
    )
    description: RequiredText = Field(
        description=(
            "Plain-human proposal summary (`方案说明`) displayed at the top of the node card: explain "
            "clearly in natural language what you plan to do and why (never pile up code function "
            "names or identifier jargon), and include 1-2 clear sentences of expectation (which "
            "slice/domain should improve, rough magnitude, and runtime/resource cost)."
        )
    )
    expected_outcome: str = Field(
        default="",
        description=(
            "Optional concise 1-2 sentence plain-human expectation anchored in observed bottleneck "
            "error or cost headroom (which slice/metric should improve, approximate magnitude, "
            "runtime or resource cost, and the primary condition that could make it neutral or "
            "worse), reconciled later by Checker against firsthand measurements."
        ),
    )

    parent_exploration_ids: list[RequiredText] = Field(
        default_factory=list,
        description=(
            "Ordered direct parent IDs where `parent_exploration_ids[0]` is the primary parent "
            "whose checkout initializes the candidate workspace. The initial baseline has no parents."
        ),
    )
    code_workspace_path: SingleLineText | None = Field(
        default=None,
        description="Absolute path of the source checkout, if one has been prepared.",
    )
    experiment_spec: RequiredText | None = Field(
        default=None,
        description=(
            "Question, hypothesis, workload/invariants, and diagnostic criteria you want the "
            "Experimenter to verify in code_workspace_path (any command listed is advisory only; "
            "Experimenter holds full authority to optimize execution, batching, tiering, and warm "
            "reuse); null when no experiment run is needed."
        ),
    )
    expected_duration_seconds: PositiveInt | None = Field(
        default=None,
        description=(
            "Optional pre-run wall-clock benchmark duration prediction in seconds declared by the "
            "Explorer for the requested evaluation round (preserved separately from scheduler "
            "runtime calibration)."
        ),
    )
    target_metrics: list[MetricTarget] = Field(
        default_factory=list,
        description="Canonical (condition, metric, unit, direction) targets declared for comparable runs.",
    )
    external_refs: list[SingleLineText] = Field(
        default_factory=list,
        description=(
            "Optional external paper IDs, URLs, or cached repository/literature paths grounding "
            "this node's mechanism."
        ),
    )
    knowledge_refs: list[SingleLineText] = Field(
        default_factory=list,
        description=(
            "Optional session or mounted `knowledge/<category>/<slug>.md` (or companion "
            "`<category>/<slug>/...`) paths grounded, narrowed, or disproved by this node."
        ),
    )
    probe_command: str = Field(
        default="",
        description=(
            "Optional lightweight local verification command run off shared evaluation leases "
            "(purely optional; never a rigid pre-coding gate)."
        ),
    )
    probe_summary: str = Field(
        default="",
        description=(
            "Optional concise summary of local sanity or diagnostic checks performed during `WORK`."
        ),
    )
    reusable_contributions: list[SingleLineText] = Field(
        default_factory=list,
        description=(
            "Optional concise list of verified reusable assets preserved on `mature` or `reference` "
            "nodes (cleared automatically on `retired` or `rejected` nodes), such as "
            "C/C++/CUDA/Rust rewrites, alternative algorithmic or mathematical formulations, "
            "decoupled modules, data/feature/placement pipelines, reusable probes or evaluation "
            "scripts, or verified sub-stage findings with their paths."
        ),
    )

    @field_validator("probe_command", "probe_summary", "expected_outcome")
    @classmethod
    def strip_probe_fields(cls, value: str) -> str:
        """Strip outer whitespace from optional probe and expectation text fields."""
        return value.strip()

    @field_validator("external_refs")
    @classmethod
    def normalize_external_refs(cls, value: list[str]) -> list[str]:
        """Deduplicate and normalize `external_refs`, collapsing cached paths to relative `cache/...`."""
        return list(
            dict.fromkeys(norm for raw in value if (norm := normalize_external_ref_entry(raw)))
        )

    @field_validator("knowledge_refs")
    @classmethod
    def normalize_knowledge_refs(cls, value: list[str]) -> list[str]:
        """Normalize and deduplicate explicit in-session or mounted `knowledge/` card paths."""
        ordered: list[str] = []
        disproved_by_path: dict[str, bool] = {}
        for raw in value:
            norm, disproved = normalize_knowledge_ref_entry(raw, allow_bare_category=True)
            if not norm:
                continue
            if norm not in disproved_by_path:
                ordered.append(norm)
                disproved_by_path[norm] = disproved
            elif disproved:
                disproved_by_path[norm] = True
        return [f"{path} (disproved)" if disproved_by_path[path] else path for path in ordered]


class ExplorationItem(ExplorationSubmission):
    """Registered exploration graph node enriched with workflow status, measurements, and conclusions."""

    exploration_id: RequiredText | None = Field(
        default=None,
        description="Assigned by the exploration pool on registration, starting at '0'.",
    )
    task_revision_number: int | None = Field(
        default=None, ge=1, description="Task revision current at registration."
    )
    exploration_record_path: Literal["record.md"] = Field(
        default=EXPLORATION_RECORD_FILENAME,
        description="Path within the item's directory to its Markdown plan, design notes, experiments and conclusions.",
    )
    status: ExplorationItemStatus = "pending_confirmation"
    row_version: int = Field(
        default=1,
        ge=1,
        description="Monotonic optimistic-concurrency CAS fence incremented on every SQLite write.",
    )
    submission_token: SingleLineText | None = Field(
        default=None,
        description="Atomic check-submission token stamped on `pending_confirmation` and cleared on settle/revise.",
    )
    branch_stop_reason: RequiredText | None = Field(
        default=None,
        description="Why the workflow stopped this branch early, independent of the item's status.",
    )
    cleanup_pending: bool = False
    reused_from: SingleLineText | None = Field(
        default=None,
        description="Source `<session> #<id>` when adopted from a `--reference` session.",
    )
    provisioned_from_parent_id: SingleLineText | None = Field(
        default=None,
        description="Actual parent or ancestor exploration ID whose checkout materialized this node's starting workspace.",
    )
    study_started_at_seconds: FiniteFloat | None = Field(
        default=None,
        ge=0,
        description="Active session runtime in seconds when pre-node STUDY began for this node.",
    )
    started_at_seconds: FiniteFloat | None = Field(
        default=None,
        ge=0,
        description="Active session runtime in seconds when work on this node began.",
    )
    measured_at_seconds: FiniteFloat | None = Field(
        default=None,
        ge=0,
        description="Active session runtime in seconds when the latest evaluation completed.",
    )
    completed_at_seconds: FiniteFloat | None = Field(
        default=None,
        ge=0,
        description="Active session runtime in seconds when this node settled (`mature`, `reference`, `retired`, `rejected`).",
    )
    active_work_seconds: FiniteFloat | None = Field(
        default=None,
        ge=0,
        description="Accumulated active Explorer turn seconds attributed to this node (including pre-node STUDY).",
    )
    evaluation_step: PositiveInt | None = Field(
        default=None,
        description="1-based completion order of the latest evaluation across the session.",
    )
    experiment_commands: list[RequiredText] = Field(
        default_factory=list,
        description="Concrete shell commands constructed and executed by the Experimenter.",
    )
    estimated_seconds: PositiveInt | None = Field(
        default=None,
        description="Pre-run wall-clock runtime estimate in seconds determined by the Experimenter.",
    )
    experiment_duration_seconds: int | None = Field(
        default=None,
        ge=0,
        description="Measured wall-clock duration in seconds of the latest completed experiment run.",
    )
    experiment_unit_seconds: int | None = Field(
        default=None,
        ge=0,
        description="Measured resource-unit-seconds (`wall_seconds * leased_units`) of the latest completed run.",
    )
    topology_key: SingleLineText = Field(
        default="default",
        description="Service or build topology key ('default' when homogeneous) of the latest evaluation.",
    )
    startup_load_seconds: FiniteFloat | None = Field(
        default=None,
        ge=0,
        description="Wall-clock startup/load seconds before active scoring on the latest evaluation.",
    )
    active_eval_seconds: FiniteFloat | None = Field(
        default=None,
        ge=0,
        description="Wall-clock active benchmark evaluation seconds on the latest evaluation.",
    )
    profile_paths: list[RequiredText] = Field(
        default_factory=list,
        description="On-disk profiling, trace, or diagnostic artifact paths recorded on the latest evaluation.",
    )
    experiment_result: RequiredText | None = Field(
        default=None, description="The Experimenter's report for this evaluation."
    )
    experiment_summary: SingleLineText | None = Field(
        default=None, description="Short outcome label submitted with the experiment report."
    )
    experiment_results: list[ExperimentResultRecord] = Field(
        default_factory=list,
        description=(
            "Append-only objective experiment results recorded across run labels "
            "(such as `'fast'`, `'dev_150'`, `'blind_90'`, or `'ablation_1'`)."
        ),
    )
    measurements: list[ExperimentMetricResult] = Field(default_factory=list)
    analysis_summary: RequiredText | None = Field(
        default=None,
        description="Explorer's concise process summary submitted for review (not the official Checker conclusion).",
    )
    checker_conclusion: RequiredText | None = Field(
        default=None,
        description=(
            "Official node conclusion and expectation reconciliation written strictly by independent "
            "`Checker` (whether expectations matched firsthand outcomes and root cause of any gap)."
        ),
    )
    causal_notes: str = Field(
        default="",
        description=(
            "Explorer's firsthand process observations from raw logs/artifacts (and any disproved "
            "or narrowed `knowledge/` or `target_profile.md` claim with counter-evidence; never "
            "replaces Checker's official `checker_conclusion`)."
        ),
    )
    workgroup_name: SingleLineText | None = None
    explorer_name: SingleLineText | None = None
    explorer_model: SingleLineText | None = None
    checker_name: SingleLineText | None = None
    checker_model: SingleLineText | None = None
    experimenter_name: SingleLineText | None = None
    experimenter_model: SingleLineText | None = None
    experiment_claimed_by: SingleLineText | None = Field(
        default=None,
        description="Logical seat name of the Experimenter currently owning this queued or running evaluation.",
    )
    experiment_requested_label: SingleLineText | None = Field(
        default=None,
        description="Requested evaluation label/mode supplied when enqueuing this candidate.",
    )
    experiment_run_seq: int = Field(
        default=0,
        ge=0,
        description="Monotonic per-node run counter determining `artifacts/run-NN` subdirectories.",
    )
    experiment_started_at_elapsed: FiniteFloat | None = Field(
        default=None,
        ge=0,
        description="Active session elapsed seconds when an Experimenter claimed this evaluation.",
    )
    workflow_source: SingleLineText | None = None
    submitted_workspace_fingerprint: SingleLineText | None = Field(
        default=None,
        description="Deterministic content fingerprint captured when implementation was submitted.",
    )
    eval_start_fingerprint: SingleLineText | None = Field(
        default=None,
        description="Deterministic content fingerprint captured when the active experiment round was enqueued.",
    )
    verified_workspace_fingerprint: SingleLineText | None = Field(
        default=None,
        description="Deterministic content fingerprint captured when the latest measurement settled.",
    )

    @field_validator("status", mode="before")
    @classmethod
    def normalize_legacy_status(cls, value: object) -> object:
        """Map retired `'selecting'` rows from legacy sessions transparently onto `'exploring'`."""
        if value == "selecting":
            return "exploring"
        return value

    @field_validator("causal_notes")
    @classmethod
    def strip_causal_notes(cls, value: str) -> str:
        """Strip outer whitespace from post-run causal reconciliation and counter-evidence notes."""
        return value.strip()

    def has_clean_experiment_result(self) -> bool:
        """Return True when at least one non-drifted canonical result passed all checks."""
        return any(
            rec.kind == "canonical"
            and not rec.workspace_drifted
            and (not rec.checks or all(rec.checks.values()))
            for rec in self.experiment_results
        )

    def latest_attempt_crashed(self) -> bool:
        """Return True when the latest evaluation attempt ended in a host-recorded `kind='crashed'` failure."""
        if not self.experiment_results:
            return False
        max_attempt = max(rec.attempt_seq for rec in self.experiment_results)
        latest = [rec for rec in self.experiment_results if rec.attempt_seq == max_attempt]
        return bool(latest) and latest[-1].kind == "crashed"

    def diagnostic_failed_measurements(self) -> list[ExperimentMetricResult]:
        """Return `status='failed'` measurements carrying finite diagnostic values on non-crashed, non-drifted runs."""
        if self.latest_attempt_crashed() or self.drifted_during_measurement():
            return []
        if self.experiment_results:
            max_attempt = max(rec.attempt_seq for rec in self.experiment_results)
            if any(
                rec.workspace_drifted
                for rec in self.experiment_results
                if rec.attempt_seq == max_attempt
            ):
                return []
        return [
            m
            for m in self.measurements
            if m.status == "failed" and m.value is not None and math.isfinite(m.value)
        ]

    def drifted_during_measurement(self) -> bool:
        """Return True when settled evaluation evidence drifted from the enqueued/submitted checkout."""
        if self.cleanup_pending:
            return False
        expected_fp = self.eval_start_fingerprint or self.submitted_workspace_fingerprint
        current_records: tuple[ExperimentResultRecord, ...] = ()
        non_crashed = [rec for rec in self.experiment_results if rec.kind != "crashed"]
        if non_crashed:
            max_attempt = max(rec.attempt_seq for rec in non_crashed)
            latest_by_key: dict[tuple[str, str], ExperimentResultRecord] = {}
            for rec in non_crashed:
                if rec.attempt_seq == max_attempt:
                    latest_by_key[(rec.label, rec.kind)] = rec
            current_records = tuple(latest_by_key.values())
        if any(rec.workspace_drifted for rec in current_records):
            return True
        if expected_fp is not None:
            if any(
                rec.workspace_fingerprint is not None and rec.workspace_fingerprint != expected_fp
                for rec in current_records
            ):
                return True
            if (
                self.verified_workspace_fingerprint is not None
                and self.verified_workspace_fingerprint != expected_fp
            ):
                return True
        if (
            self.verified_workspace_fingerprint is not None
            and self.submitted_workspace_fingerprint is not None
            and self.verified_workspace_fingerprint != self.submitted_workspace_fingerprint
        ):
            return True
        return (
            self.verified_workspace_fingerprint is None
            and expected_fp is not None
            and any(m.status == "valid" for m in self.measurements)
        )

    def current_experiment_seconds(self) -> int:
        """Return measured wall-clock seconds of the active/latest round (with load+eval fallback)."""
        if (self.experiment_duration_seconds or 0) > 0:
            return int(self.experiment_duration_seconds or 0)
        span = float(self.startup_load_seconds or 0.0) + float(self.active_eval_seconds or 0.0)
        return max(1, round(span)) if span > 0.0 else 0

    def total_experiment_seconds(self) -> int:
        """Return cumulative benchmark wall-clock seconds across sequential evaluation stages."""
        stage_max: dict[tuple[int, str], float] = {}
        for rec in self.experiment_results:
            if rec.elapsed_seconds is None or rec.elapsed_seconds <= 0.0:
                continue
            stage_key = (rec.attempt_seq, "") if rec.attempt_seq > 0 else (0, rec.submitted_at)
            elapsed_val = float(rec.elapsed_seconds)
            if elapsed_val > stage_max.get(stage_key, 0.0):
                stage_max[stage_key] = elapsed_val
        latest_round = self.current_experiment_seconds()
        if stage_max:
            total_span = sum(stage_max.values())
            staged_total = max(1, round(total_span)) if total_span > 0.0 else 0
            return max(latest_round, staged_total)
        return latest_round

    def total_experiment_unit_seconds(self) -> int:
        """Return measured resource-unit-seconds for this node."""
        total_wall = max(0, self.total_experiment_seconds())
        if self.experiment_unit_seconds is not None and self.experiment_unit_seconds > 0:
            return max(int(self.experiment_unit_seconds), total_wall)
        return total_wall

    def node_lifespan_seconds(self, current_elapsed_seconds: float | None = None) -> int | None:
        """Return session-clock lifespan from pre-node study (or node creation) to settlement (or live clock)."""
        if self.study_started_at_seconds is not None and self.started_at_seconds is not None:
            anchor_start = min(self.study_started_at_seconds, self.started_at_seconds)
        elif self.study_started_at_seconds is not None:
            anchor_start = self.study_started_at_seconds
        else:
            anchor_start = self.started_at_seconds
        if anchor_start is None:
            return None
        if self.status in SETTLED_EXPLORATION_STATUSES:
            end_s = (
                self.completed_at_seconds
                if self.completed_at_seconds is not None
                else self.measured_at_seconds
            )
        else:
            end_s = (
                current_elapsed_seconds
                if current_elapsed_seconds is not None
                else self.measured_at_seconds
            )
        if end_s is None:
            return None
        raw_span = max(0.0, end_s - anchor_start)
        return max(1, round(raw_span)) if raw_span > 0.0 else 0

    def node_duration_seconds(self, current_elapsed_seconds: float | None = None) -> int | None:
        """Return node lifespan seconds floored by total experiment time and accumulated active work."""
        experiment_seconds = self.total_experiment_seconds()
        lifespan_secs = self.node_lifespan_seconds(current_elapsed_seconds)
        work_secs: int | None = None
        if self.active_work_seconds is not None:
            total_work = float(self.active_work_seconds)
            work_secs = max(1, round(total_work)) if total_work > 0.0 else 0
        if lifespan_secs is not None:
            return max(experiment_seconds, lifespan_secs, work_secs or 0)
        if work_secs is not None:
            return max(experiment_seconds, work_secs)
        return experiment_seconds if experiment_seconds > 0 else None


def resolve_round_experiment_duration_seconds(
    batch: Sequence[ExperimentResultRecord],
    *,
    fallback_wall_seconds: float | None = None,
) -> int | None:
    """Compute latest-round wall-clock duration in seconds from one submitted batch.

    Takes `max(elapsed_seconds)` across canonical records (then any record) in `batch` so
    concurrent slices in the same round are never double-counted, falling back to
    `fallback_wall_seconds` when no record carries explicit `elapsed_seconds`.
    """
    canonical_elapseds = [
        float(rec.elapsed_seconds)
        for rec in batch
        if rec.elapsed_seconds is not None and rec.kind == "canonical"
    ]
    if canonical_elapseds:
        best = max(canonical_elapseds)
        return max(1, round(best)) if best > 0.0 else 0
    any_elapseds = [float(rec.elapsed_seconds) for rec in batch if rec.elapsed_seconds is not None]
    if any_elapseds:
        best = max(any_elapseds)
        return max(1, round(best)) if best > 0.0 else 0
    if fallback_wall_seconds is not None and fallback_wall_seconds >= 0.0:
        return max(1, round(fallback_wall_seconds))
    return None


def summarize_evaluation_turnaround_telemetry(
    items: Sequence[ExplorationItem],
    *,
    oldest_queued_wait_seconds: int = 0,
) -> str:
    """Summarize domain-neutral `t_screen / t_full` ratio, startup share, and queue wait."""
    screen_durs: list[float] = []
    full_durs: list[float] = []
    timed_n = 0
    load_secs = 0.0
    eval_secs = 0.0

    for item in items:
        if item.reused_from is not None or item.status == "rejected":
            continue
        if item.startup_load_seconds is not None or item.active_eval_seconds is not None:
            timed_n += 1
            if item.startup_load_seconds and item.startup_load_seconds > 0.0:
                load_secs += float(item.startup_load_seconds)
            if item.active_eval_seconds and item.active_eval_seconds > 0.0:
                eval_secs += float(item.active_eval_seconds)
        eff_dur = float(item.total_experiment_seconds())
        if eff_dur <= 0.0:
            continue
        if any(m.status == "valid" and m.value is not None for m in item.measurements):
            full_durs.append(eff_dur)
        elif any(m.status == "reference" and m.value is not None for m in item.measurements):
            screen_durs.append(eff_dur)

    recent_screen, recent_full = screen_durs[-8:], full_durs[-8:]
    t_screen = round(float(median(recent_screen))) if recent_screen else None
    t_full = round(float(median(recent_full))) if recent_full else None
    ratio = (float(t_screen) / float(t_full)) if (t_screen is not None and t_full) else None

    clauses: list[str] = []
    if t_screen is not None and t_full is not None and ratio is not None:
        clauses.append(
            f"recent `screen` median {t_screen}s (n={len(recent_screen)}) vs `full` median {t_full}s "
            f"(n={len(recent_full)}), `t_screen/t_full`={ratio:.2f}"
        )
    elif t_full is not None:
        clauses.append(f"recent `full` median {t_full}s (n={len(recent_full)}, 0 `screen` runs)")
    elif t_screen is not None:
        clauses.append(
            f"recent `screen` median {t_screen}s (n={len(recent_screen)}, 0 `full` runs)"
        )

    span = load_secs + eval_secs
    startup_share = (load_secs / span) if (timed_n > 0 and span > 0.0) else None
    if startup_share is not None:
        clauses.append(
            f"startup/load share {round(startup_share * 100.0)}% ({round(load_secs)}s startup vs "
            f"{round(eval_secs)}s active eval across {timed_n} timed run(s))"
        )
    if oldest_queued_wait_seconds > 0:
        clauses.append(f"oldest queued wait {oldest_queued_wait_seconds}s")
    return "; ".join(clauses)


@dataclass(frozen=True)
class SessionProgress:
    """Session-wide scheduling occupancy and experiment-queue blockers published for live viewers."""

    explorer_slots: tuple[int, int | Literal["unlimited"]] | None = None
    experiment_blocker: str | None = None
    blocked_experiments: frozenset[str] = frozenset()


def exploration_item_directory(
    explorations_directory: Path,
    exploration_id: str,
) -> Path:
    """Return `<explorations_directory>/<encoded-id>` for one exploration item."""
    key = quote(exploration_id, safe="").replace(".", "%2E").replace("-", "%2D")
    return explorations_directory / key


def format_seconds(seconds: int) -> str:
    """Format integer seconds into a concise duration label (`45s`, `3m`, `2m 14s`, `1h 10m`)."""
    total = max(0, int(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, remaining_seconds = divmod(remainder, 60)
    if hours:
        return f"{hours}h {minutes}m" if minutes else f"{hours}h"
    if minutes:
        return f"{minutes}m {remaining_seconds}s" if remaining_seconds else f"{minutes}m"
    return f"{remaining_seconds}s"


def format_minute_duration(seconds: int | float) -> str:
    """Format `seconds` into clean minute/hour units (`<1m`, `1m`, `13m`, `1h 22m`, `2h 4m`)."""
    total = max(0, round(float(seconds)))
    if total < 60:
        return "<1m"
    total_minutes = (total + 30) // 60
    hours, minutes = divmod(total_minutes, 60)
    if hours > 0:
        return f"{hours}h {minutes}m" if minutes > 0 else f"{hours}h"
    return f"{minutes}m"


def normalize_knowledge_ref_entry(
    raw_entry: str,
    *,
    allow_bare_category: bool = False,
) -> tuple[str, bool]:
    """Normalize a cited `knowledge/` card or companion script path and detect explicit disproof tags."""
    text = " ".join(str(raw_entry).strip().split()).strip("`'\"")
    if not text:
        return "", False
    explicit_disproved = bool(_EXPLICIT_DISPROVED_SUFFIX_RE.search(text))
    if explicit_disproved:
        text = _EXPLICIT_DISPROVED_SUFFIX_RE.sub("", text).strip().strip("`'\"")
    normalized = text.replace("\\", "/").strip()
    while normalized.startswith("./"):
        normalized = normalized[2:]
    if "://" in normalized:
        return "", False

    lower = normalized.lower()
    rel_knowledge = ""
    for marker in ("runtime/knowledge/", "local/knowledge/", "knowledge/"):
        if lower.startswith(marker):
            rel_knowledge = normalized
            break
        nested = f"/{marker}"
        pos = lower.rfind(nested)
        if pos >= 0:
            rel_knowledge = normalized[pos + 1 :]
            break
    if not rel_knowledge and allow_bare_category:
        match = _BARE_KNOWLEDGE_REL_RE.match(normalized)
        if match is not None:
            rel_body = match.group(1)
            head = rel_body.split("/", 1)[0].lower()
            if head not in _NON_KNOWLEDGE_BARE_PREFIXES:
                rel_knowledge = f"knowledge/{rel_body}"
    rel_knowledge = rel_knowledge.rstrip(".,;:!?)]}'\"`")
    if not rel_knowledge or rel_knowledge.lower().endswith("/index.md"):
        return "", False
    return rel_knowledge, explicit_disproved
