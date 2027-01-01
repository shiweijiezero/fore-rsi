# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Objective experiment result records, visibility redaction, and structured metric models.

Owns `ExperimentResultRecord`, the universal, verdict-free record an `Experimenter` submits for
a candidate under any free-form `label` (such as `"fast"`, `"dev_150"`, `"blind_90"`, `"cuda_fp8"`,
or `"ablation_1"`), together with role-scoped visibility redaction for `hidden_detail_paths`
(`.private_eval/<session>/`) and structured metric models read by saved sessions and viewers.
"""

from __future__ import annotations

import posixpath
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    FiniteFloat,
    JsonValue,
    PositiveInt,
    ValidationInfo,
    WithJsonSchema,
    field_validator,
    model_validator,
)

from forersi.config import WorkflowConfig
from forersi.workflow_runtimes.types import RequiredText, SingleLineText

__all__ = [
    "PRIVATE_EVAL_CONTAINER_NAME",
    "PRIVILEGED_RESULT_ROLES",
    "ExecutionMode",
    "ExperimentMetricResult",
    "ExperimentResultKind",
    "ExperimentResultRecord",
    "MetricTarget",
    "ParentMetricValue",
    "ResultVisibilityRole",
    "RetryEvaluationRecord",
    "StageEvaluationRecord",
    "format_explorer_result_block",
    "private_eval_directory_for_session",
    "resolve_existing_private_eval_directory",
    "strip_evidence_locator",
]

type ExecutionMode = Literal["hot_reload", "warm_reuse", "cold_start"]
type ExperimentResultKind = Literal["canonical", "diagnostic", "early_stopped"]
type ResultVisibilityRole = Literal["explorer", "experimenter", "checker", "watchdog"]
type NonNegativeSeconds = Annotated[FiniteFloat, Field(ge=0)]

PRIVILEGED_RESULT_ROLES: frozenset[ResultVisibilityRole] = frozenset(
    {"experimenter", "checker", "watchdog"}
)

PRIVATE_EVAL_CONTAINER_NAME = ".private_eval"

_ORDERED_METRICS_JSON_SCHEMA: dict[str, object] = {
    "type": "array",
    "items": {
        "type": "object",
        "properties": {
            "name": {"type": "string", "minLength": 1},
            "value": {"type": "number"},
            "direction": {
                "type": "string",
                "enum": ["higher", "lower"],
                "description": "Whether higher or lower values are better for this metric.",
            },
            "unit": {
                "type": "string",
                "description": "Optional unit label (for example 'tok/s', 'ms', '%', or 'score').",
            },
        },
        "required": ["name", "value", "direction"],
        "additionalProperties": False,
    },
    "default": [],
    "description": (
        "Optional primary named scalar metrics ordered from most important to least important "
        "(for example [{'name': 'overall_score', 'value': 32.78, 'direction': 'higher'}, "
        "{'name': 'fid', 'value': 12.4, 'direction': 'lower', 'unit': 'fid'}]); keep secondary "
        "low-level diagnostics in `artifacts`."
    ),
}


def _trim_result_record_validation_schema(schema: dict[str, JsonValue]) -> None:
    """Keep the MCP tool schema concise: `direction`/`unit` live inside `metrics` entries."""
    props = schema.get("properties")
    if isinstance(props, dict):
        props.pop("metric_directions", None)
        props.pop("metric_units", None)


class ExperimentResultRecord(BaseModel):
    """Universal, verdict-free objective experiment result for one candidate under a run `label`.

    Experimenters submit pure factual observations and never decide promotion (`passed` is
    deliberately absent and rejected by `extra="forbid"`). Multiple records may be appended to the
    same candidate across labels (such as `"fast"`, `"dev_150"`, `"blind_90"`, `"cuda_fp8"`, or
    `"ablation_1"`) or repeated re-runs.

    Visibility invariant:
        `hidden_detail_paths` (for example per-item holdout logs under `.private_eval/<session>/`)
        are visible only to `Experimenter`, `Checker`, and `Watchdog`. Calling
        `for_viewer("explorer")` (the fail-closed default) strips `hidden_detail_paths` to `[]`
        while preserving `metrics`, `checks`, `artifacts`, `summary`, and `elapsed_seconds`.
    """

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        json_schema_extra=_trim_result_record_validation_schema,
    )

    candidate_id: RequiredText = Field(
        description="Target exploration node ID (for example `'0'` or `'12'`)."
    )
    label: SingleLineText = Field(
        description=(
            "Free-form run label identifying the suite, slice, hardware, or ablation "
            "(for example `'fast_path_e2e'`, `'dev_150'`, `'blind_90'`, `'cuda_fp8'`, or `'ablation_1'`)."
        )
    )
    kind: ExperimentResultKind = Field(
        description=(
            "Required explicit result category: `'canonical'` for full protocol runs eligible for "
            "`mature`, `'diagnostic'` for fast screens/probes/smoke/ablation slices (recorded as "
            "`reference`), or `'early_stopped'` for runs stopped early before completion (recorded "
            "as `reference`)."
        ),
    )
    metrics: Annotated[
        dict[SingleLineText, FiniteFloat],
        WithJsonSchema(_ORDERED_METRICS_JSON_SCHEMA, mode="validation"),
    ] = Field(
        default_factory=dict,
        description=(
            "Optional primary named scalar metrics ordered from most important to least important, "
            "each declaring `direction` (`'higher'` or `'lower'`) and optional `unit`; keep "
            "secondary low-level diagnostics in `artifacts`."
        ),
    )
    metric_directions: dict[SingleLineText, Literal["higher", "lower"]] = Field(
        default_factory=dict,
        description="Per-metric optimization directions extracted from structured `metrics` entries.",
    )
    metric_units: dict[SingleLineText, SingleLineText] = Field(
        default_factory=dict,
        description="Optional per-metric unit labels extracted from structured `metrics` entries.",
    )
    checks: dict[SingleLineText, bool] = Field(
        default_factory=dict,
        description="Objective factual pass/fail checks observed during the run.",
    )
    artifacts: list[RequiredText] = Field(
        default_factory=list,
        description="Paths to public raw outputs, logs, screenshots, traces, or proofs.",
    )
    summary: str = Field(
        default="",
        description=(
            "One short factual sentence summarizing this run (put detailed breakdowns in "
            "`artifacts`), including early-stop reason if stopped early."
        ),
    )
    elapsed_seconds: NonNegativeSeconds | None = Field(
        default=None,
        description="Optional measured wall-clock runtime in seconds.",
    )
    early_stopped: bool = Field(
        default=False,
        description=(
            "Synchronized boolean flag (`True` iff `kind == 'early_stopped'`). Prefer passing "
            "`kind='early_stopped'` explicitly."
        ),
    )
    hidden_detail_paths: list[RequiredText] = Field(
        default_factory=list,
        description=(
            "Paths inside `.private_eval/<session>/` (`private_eval_dir`) visible only to "
            "`Experimenter`, `Checker`, and `Watchdog`; never exposed to `Explorer`."
        ),
    )
    submitted_by: str = Field(
        default="",
        description="Seat or role name that submitted this factual result.",
    )
    submitted_at: str = Field(
        default="",
        description="ISO-8601 UTC timestamp recorded when this result was persisted.",
    )

    @model_validator(mode="before")
    @classmethod
    def _normalize_kind_and_metrics(cls, value: object, info: ValidationInfo) -> object:
        if not isinstance(value, Mapping):
            return value
        payload = dict(value)
        from_storage = isinstance(info.context, Mapping) and bool(info.context.get("from_storage"))

        # Reconcile `kind` and `early_stopped` so illegal combinations are unrepresentable.
        has_kind = "kind" in payload and payload["kind"] is not None
        raw_early = payload.get("early_stopped")
        if has_kind:
            kind_val = payload["kind"]
            if kind_val == "early_stopped":
                if raw_early is False and not from_storage:
                    raise ValueError("`kind='early_stopped'` contradicts `early_stopped=False`.")
                payload["early_stopped"] = True
            elif kind_val in ("canonical", "diagnostic"):
                if raw_early is True:
                    if from_storage:
                        payload["kind"] = "early_stopped"
                    else:
                        raise ValueError(
                            "Pass `kind='early_stopped'` for early-stopped runs "
                            f"(cannot combine `kind={kind_val!r}` with `early_stopped=True`)."
                        )
                else:
                    payload.setdefault("early_stopped", False)
        elif raw_early is True:
            payload["kind"] = "early_stopped"
        elif from_storage:
            payload["kind"] = "canonical"
            payload.setdefault("early_stopped", False)

        # Normalize ordered structured `metrics` list into `metrics`, `metric_directions`, and `metric_units`.
        raw_metrics = payload.get("metrics")
        if isinstance(raw_metrics, list):
            ordered, directions, units = _coerce_ordered_metrics(
                raw_metrics,
                require_direction=not from_storage,
            )
            payload["metrics"] = ordered
            if directions:
                existing_dirs = payload.get("metric_directions")
                merged_dirs = dict(existing_dirs) if isinstance(existing_dirs, Mapping) else {}
                merged_dirs.update(directions)
                payload["metric_directions"] = merged_dirs
            if units:
                existing_units = payload.get("metric_units")
                merged_units = dict(existing_units) if isinstance(existing_units, Mapping) else {}
                merged_units.update(units)
                payload["metric_units"] = merged_units
        elif not from_storage and isinstance(raw_metrics, Mapping) and raw_metrics:
            raw_dirs = payload.get("metric_directions")
            missing_dirs = [
                str(k)
                for k in raw_metrics
                if not isinstance(raw_dirs, Mapping)
                or k not in raw_dirs
                or raw_dirs[k] not in ("higher", "lower")
            ]
            if missing_dirs:
                names = ", ".join(repr(n) for n in missing_dirs)
                raise ValueError(
                    f"Metric(s) {names} must declare explicit 'direction' ('higher' or 'lower'). "
                    "Pass `metrics` as [{'name': str, 'value': number, 'direction': 'higher'|'lower'}]."
                )
        return payload

    @field_validator("candidate_id", mode="before")
    @classmethod
    def _normalize_candidate_id(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lstrip("#")
        return value

    @field_validator("summary")
    @classmethod
    def _reject_private_eval_in_summary(cls, value: str, info: ValidationInfo) -> str:
        stripped = value.strip()
        if isinstance(info.context, Mapping) and info.context.get("from_storage"):
            return stripped
        if stripped and (
            PRIVATE_EVAL_CONTAINER_NAME in stripped
            or "runtime/private_eval" in stripped.replace("\\", "/")
        ):
            raise ValueError(
                "Summary must not mention or leak isolated private holdout paths "
                "(`.private_eval/` or `runtime/private_eval/`); keep private paths in "
                "`hidden_detail_paths` only."
            )
        return stripped

    @field_validator("submitted_by", "submitted_at")
    @classmethod
    def _strip_optional_text(cls, value: str) -> str:
        return value.strip()

    @field_validator("artifacts")
    @classmethod
    def _reject_private_eval_in_public_artifacts(
        cls, value: list[str], info: ValidationInfo
    ) -> list[str]:
        if isinstance(info.context, Mapping) and info.context.get("from_storage"):
            return value
        if leaked := [path for path in value if _is_private_eval_path(path)]:
            raise ValueError(
                "Paths under the isolated private holdout directory (`.private_eval/<session>/`) "
                f"must go in `hidden_detail_paths`, not public `artifacts`: {', '.join(leaked)}."
            )
        return value

    def for_viewer(self, viewer: ResultVisibilityRole = "explorer") -> Self:
        """Return a visibility-scoped record stripping `hidden_detail_paths` for `explorer`."""
        if viewer in PRIVILEGED_RESULT_ROLES:
            return self
        filtered_artifacts = [path for path in self.artifacts if not _is_private_eval_path(path)]
        if not self.hidden_detail_paths and len(filtered_artifacts) == len(self.artifacts):
            return self
        return self.model_copy(
            update={
                "artifacts": filtered_artifacts,
                "hidden_detail_paths": [],
            }
        )


class MetricTarget(BaseModel):
    """Canonical `(condition, metric, unit, direction)` key and optional expected target value."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    condition: SingleLineText = Field(
        description="Canonical workload, sample size, and concurrency condition name."
    )
    metric: SingleLineText = Field(
        description="Canonical metric name, including the statistic when relevant."
    )
    unit: SingleLineText
    direction: Literal["higher", "lower"]
    expected_value: FiniteFloat | None = Field(
        default=None,
        description="Optional pre-run predicted metric outcome on the target condition.",
    )
    scope: SingleLineText | None = Field(
        default=None,
        description="Optional applicability scope (`'global'` or a sub-problem slice).",
    )

    def comparison_key(self) -> tuple[str, str, str, str]:
        """Return the 4-tuple comparison key shared with `reporting.comparison_key`."""
        return self.condition, self.metric, self.unit, self.direction


class ParentMetricValue(BaseModel):
    """Measured reference value for an ancestor exploration under the same condition and metric."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    exploration_id: RequiredText
    value: FiniteFloat
    evidence: RequiredText = Field(
        description="Source file or log reference for this parent value."
    )


class ExperimentMetricResult(BaseModel):
    """Single quantitative metric observation (or failed attempt) under one named condition."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    condition: SingleLineText
    metric: SingleLineText
    unit: SingleLineText
    direction: Literal["higher", "lower"]
    status: Literal["valid", "reference", "failed"]
    value: FiniteFloat | None = None
    evidence: RequiredText
    parents: list[ParentMetricValue] = Field(default_factory=list)
    scope: SingleLineText | None = None

    @model_validator(mode="after")
    def _check_value(self) -> Self:
        if self.status == "valid" and self.value is None:
            raise ValueError("A valid measurement requires a value.")
        if self.status == "failed" and self.value is not None:
            raise ValueError("A failed measurement cannot have a value.")
        return self


class StageEvaluationRecord(BaseModel):
    """Archived measurements and timing from an earlier evaluation stage."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    stage: PositiveInt
    duration_seconds: int = Field(default=0, ge=0)
    unit_seconds: int | None = Field(default=None, ge=0)
    expected_duration_seconds: PositiveInt | None = None
    estimated_seconds: PositiveInt | None = None
    measured_at_seconds: FiniteFloat | None = Field(default=None, ge=0)
    evaluation_step: PositiveInt | None = None
    execution_mode: ExecutionMode | None = None
    topology_key: SingleLineText = "default"
    startup_load_seconds: NonNegativeSeconds | None = None
    active_eval_seconds: NonNegativeSeconds | None = None
    profile_paths: list[RequiredText] = Field(default_factory=list)
    measurements: list[ExperimentMetricResult] = Field(default_factory=list)

    def effective_duration_seconds(self) -> int:
        """Return wall-clock seconds, falling back to `startup_load_seconds + active_eval_seconds`."""
        if self.duration_seconds > 0:
            return int(self.duration_seconds)
        span = float(self.startup_load_seconds or 0.0) + float(self.active_eval_seconds or 0.0)
        return max(1, round(span)) if span > 0.0 else 0


class RetryEvaluationRecord(BaseModel):
    """Archived completion timing from an earlier evaluation retry attempt."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    attempt: PositiveInt
    duration_seconds: int = Field(default=0, ge=0)
    unit_seconds: int | None = Field(default=None, ge=0)
    measured_at_seconds: FiniteFloat | None = Field(default=None, ge=0)


# ------------------------------------------------------------------
# Public private-eval path resolution, formatting, and locator helpers
# ------------------------------------------------------------------


def private_eval_directory_for_session(session_directory: Path) -> Path:
    """Return `<session_root.parent>/.private_eval/<session_name>`, physically outside `<session>`."""
    resolved = session_directory.expanduser().resolve()
    return (resolved.parent / PRIVATE_EVAL_CONTAINER_NAME / resolved.name).resolve()


def resolve_existing_private_eval_directory(session_directory: Path) -> Path | None:
    """Return the active isolated `private_eval` directory if present, falling back to legacy `<session>/runtime/private_eval`."""
    isolated = private_eval_directory_for_session(session_directory)
    if isolated.is_dir():
        return isolated
    legacy = (
        session_directory.expanduser().resolve() / WorkflowConfig.RUNTIME_DIR_NAME / "private_eval"
    ).resolve()
    return legacy if legacy.is_dir() else None


def format_explorer_result_block(record: ExperimentResultRecord) -> str:
    """Format one `ExperimentResultRecord` as Explorer-safe prose without exposing `hidden_detail_paths`."""
    safe = record.for_viewer("explorer")
    all_checks_ok = all(safe.checks.values()) if safe.checks else True
    fallback_msg = "Evaluation completed." if all_checks_ok else "Evaluation checks failed."
    tag = f"[{safe.label}]" if safe.kind == "canonical" else f"[{safe.label} | {safe.kind}]"
    lines = [f"{tag} {safe.summary.strip() or fallback_msg}"]
    if safe.metrics:
        lines.append("- Metrics: " + ", ".join(f"{k}={v:g}" for k, v in safe.metrics.items()))
    if safe.checks:
        lines.append(
            "- Checks: "
            + ", ".join(f"{k}={'pass' if ok else 'fail'}" for k, ok in safe.checks.items())
        )
    if safe.elapsed_seconds is not None:
        lines.append(f"- Elapsed: {safe.elapsed_seconds:.1f}s")
    public_artifacts = [p.strip() for p in safe.artifacts if p.strip()]
    if public_artifacts:
        lines.append("- Artifacts: " + ", ".join(f"`{p}`" for p in public_artifacts))
    if record.hidden_detail_paths:
        lines.append(
            "- Hidden holdout logs stored in the restricted private holdout directory (Checker/Watchdog only)."
        )
    if safe.submitted_by:
        lines.append(f"- Submitted by: {safe.submitted_by}")
    return "\n".join(lines)


def strip_evidence_locator(reference: str) -> str:
    """Strip trailing `#fragment` (only after the last path separator) and `:line[:col]` suffixes.

    Directory segments containing `#` (such as `explorations/#0-baseline/artifacts/metrics.json`)
    are preserved intact; `#fragment` is removed only when it follows a non-empty filename segment
    after the final `/` or `\\`.
    """
    last_sep = max(reference.rfind("/"), reference.rfind("\\"))
    hash_index = reference.find("#", last_sep + 2)
    without_fragment = reference[:hash_index] if hash_index != -1 else reference
    return re.sub(r":\d+(?::\d+)?$", "", without_fragment.rstrip()).rstrip(":")


# ------------------------------------------------------------------
# Internal normalization and private-eval path guards
# ------------------------------------------------------------------


def _path_has_private_eval_segment(raw_path: str) -> bool:
    normalized = posixpath.normpath(raw_path.strip().replace("\\", "/"))
    parts = [segment.lower() for segment in normalized.split("/") if segment and segment != "."]
    if parts and len(parts[0]) >= 2 and parts[0][1] == ":" and parts[0][0].isalpha():
        drive_tail = parts[0][2:]
        if drive_tail:
            parts[0] = drive_tail
        else:
            parts.pop(0)
    while parts and parts[0] == "..":
        parts.pop(0)
    if not parts:
        return False
    if PRIVATE_EVAL_CONTAINER_NAME in parts or parts[0] == "private_eval":
        return True
    return any(
        parts[idx] == "runtime" and parts[idx + 1] == "private_eval"
        for idx in range(len(parts) - 1)
    )


def _is_private_eval_path(
    raw_path: str,
    *,
    base_directories: Sequence[Path] = (),
) -> bool:
    """Return True when `raw_path` (or its resolved symlink target) references `.private_eval/` or `runtime/private_eval/`."""
    stripped = strip_evidence_locator(raw_path).strip()
    if not stripped:
        return False
    if _path_has_private_eval_segment(stripped):
        return True
    candidate = Path(stripped).expanduser()
    probes: list[Path] = [candidate]
    if not candidate.is_absolute():
        for base_dir in base_directories:
            probes.append(base_dir / candidate)
    for probe in probes:
        try:
            resolved = str(probe.resolve())
            if _path_has_private_eval_segment(resolved):
                return True
        except (OSError, RuntimeError, ValueError):
            try:
                for parent in probe.parents:
                    if parent.is_symlink() or parent.exists():
                        if _path_has_private_eval_segment(str(parent.resolve())):
                            return True
                        break
            except (OSError, RuntimeError, ValueError):
                continue
    return False


def _coerce_ordered_metrics(
    entries: list[object],
    *,
    require_direction: bool,
) -> tuple[dict[str, object], dict[str, object], dict[str, object]]:
    """Extract ordered `metrics`, `metric_directions`, and optional `metric_units` from a structured list."""
    ordered: dict[str, object] = {}
    directions: dict[str, object] = {}
    units: dict[str, object] = {}
    for index, entry in enumerate(entries):
        if isinstance(entry, Mapping):
            extra_keys = set(entry) - {"name", "value", "direction", "unit"}
            if extra_keys:
                raise ValueError(
                    f"metrics[{index}] has unexpected keys: {', '.join(sorted(map(str, extra_keys)))}"
                )
            if "name" not in entry or "value" not in entry:
                raise ValueError(f"metrics[{index}] must provide 'name', 'value', and 'direction'")
            name, metric_val = entry["name"], entry["value"]
            raw_direction = entry.get("direction")
            raw_unit = entry.get("unit")
        elif isinstance(entry, list | tuple) and len(entry) == 2:
            name, metric_val = entry
            raw_direction = None
            raw_unit = None
        else:
            raise ValueError(
                f"metrics[{index}] must be an object "
                "{'name': str, 'value': number, 'direction': 'higher'|'lower', 'unit'?: str}"
            )
        if not isinstance(name, str):
            raise ValueError(f"metrics[{index}].name must be a string, got {type(name).__name__}")
        clean_name = name.strip()
        if clean_name in ordered:
            raise ValueError(f"Duplicate metric name {clean_name!r} in metrics")
        ordered[clean_name] = metric_val
        if raw_direction is not None:
            directions[clean_name] = raw_direction
        elif require_direction:
            raise ValueError(
                f"metrics[{index}] ({clean_name!r}) must declare explicit 'direction' ('higher' or 'lower')"
            )
        if raw_unit is not None:
            if not isinstance(raw_unit, str):
                raise ValueError(
                    f"metrics[{index}].unit must be a string or null, got {type(raw_unit).__name__}"
                )
            if clean_unit := raw_unit.strip():
                units[clean_name] = clean_unit
    return ordered, directions, units
