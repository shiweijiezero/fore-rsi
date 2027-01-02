# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Objective experiment result records, private holdout path lookup, and structured metric models.

Owns `ExperimentResultRecord`, the universal, verdict-free record an `Experimenter` submits for
a candidate under any free-form `label` (such as `"fast"`, `"dev_150"`, `"blind_90"`, `"cuda_fp8"`,
or `"ablation_1"`), together with privileged per-candidate lookup of `hidden_detail_paths`
(`.private_eval/<session>/results_index.jsonl`) and structured metric models read by saved sessions.
"""

from __future__ import annotations

import json
import os
import posixpath
import re
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    FiniteFloat,
    JsonValue,
    ValidationInfo,
    WithJsonSchema,
    field_validator,
    model_validator,
)

from forersi.config import WorkflowConfig
from forersi.utils.paths import exclusive_file_lock
from forersi.workflow_runtimes.types import RequiredText, SingleLineText

__all__ = [
    "PRIVATE_EVAL_CONTAINER_NAME",
    "PRIVATE_EVAL_RESULTS_INDEX_FILENAME",
    "ExperimentMetricResult",
    "ExperimentResultKind",
    "ExperimentResultRecord",
    "MetricTarget",
    "append_private_eval_result_index",
    "classify_experiment_result_metric_status",
    "contains_private_eval_reference",
    "format_explorer_result_block",
    "private_eval_directory_for_session",
    "read_private_eval_hidden_detail_paths",
    "read_private_eval_result_index",
    "resolve_existing_private_eval_directory",
    "sanitize_private_eval_text",
    "strip_evidence_locator",
]

type ExperimentResultKind = Literal["canonical", "diagnostic", "early_stopped", "crashed"]
type NonNegativeSeconds = Annotated[FiniteFloat, Field(ge=0)]

PRIVATE_EVAL_CONTAINER_NAME = ".private_eval"
PRIVATE_EVAL_RESULTS_INDEX_FILENAME = "results_index.jsonl"
_PRIVATE_EVAL_BOUNDARY_RE = re.compile(
    r"(?:^|[\s`'\"(\[,;:/\\])private_eval/",
    re.IGNORECASE,
)
_PRIVATE_EVAL_TEXT_PATH_RE = re.compile(
    r"(?:(?<![^\s`'\"()\[\],;<>=])(?:[A-Za-z]:)?(?:[\\/]+[^\s`'\"()\[\],;<>\\/]+)*[\\/]+|(?<![A-Za-z0-9_]))"
    r"(?:\.private_eval|runtime[\\/]private_eval|private_eval)"
    r"(?:[\\/][^\s`'\"()\[\],;<>]*|(?![A-Za-z0-9_]))",
    re.IGNORECASE,
)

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


_SUBMITTABLE_KIND_JSON_SCHEMA: dict[str, object] = {
    "type": "string",
    "enum": ["canonical", "diagnostic", "early_stopped"],
    "description": (
        "Required explicit result category: `'canonical'` for full protocol runs eligible for "
        "`mature`, `'diagnostic'` for fast screens/probes/smoke/ablation slices (recorded as "
        "`reference`), or `'early_stopped'` for runs stopped early before completion (recorded "
        "as `reference`)."
    ),
}


def _trim_result_record_validation_schema(schema: dict[str, JsonValue]) -> None:
    """Keep the MCP tool schema concise: derived/host-bound fields and host-only `kind='crashed'` stay out of LLM input schema."""
    props = schema.get("properties")
    if isinstance(props, dict):
        props.pop("metric_directions", None)
        props.pop("metric_units", None)
        props.pop("workspace_fingerprint", None)
        props.pop("workspace_drifted", None)
        props.pop("attempt_seq", None)
        kind_schema = props.get("kind")
        if isinstance(kind_schema, dict) and isinstance(kind_enum := kind_schema.get("enum"), list):
            kind_schema["enum"] = [entry for entry in kind_enum if entry != "crashed"]
    defs = schema.get("$defs")
    if isinstance(defs, dict):
        kind_def = defs.get("ExperimentResultKind")
        if isinstance(kind_def, dict) and isinstance(def_enum := kind_def.get("enum"), list):
            kind_def["enum"] = [entry for entry in def_enum if entry != "crashed"]


class ExperimentResultRecord(BaseModel):
    """Universal, verdict-free objective experiment result for one candidate under a run `label`.

    Explorers submit pure factual observations from self-run evaluations and never decide promotion
    (`passed` is deliberately absent and rejected by `extra="forbid"`). Multiple records may be
    appended to the same candidate across labels (such as `"fast"`, `"dev_150"`, `"blind_90"`,
    `"cuda_fp8"`, or `"ablation_1"`) or repeated re-runs.

    Visibility invariant:
        `lineage.sqlite3` strips `hidden_detail_paths` on write so the pool stays Explorer-safe by
        construction; privileged roles (`ResourceManager`, `Checker`, `Watchdog`, `Coordinator`)
        persist and inspect hidden detail paths under `.private_eval/<session>/results_index.jsonl`,
        joined via `(candidate_id, label, submitted_at)` or
        `read_private_eval_hidden_detail_paths(session_directory, candidate_id)`.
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
    kind: Annotated[
        ExperimentResultKind,
        WithJsonSchema(_SUBMITTABLE_KIND_JSON_SCHEMA, mode="validation"),
    ] = Field(
        description=(
            "Required explicit result category: `'canonical'` for full protocol runs eligible for "
            "`mature`, `'diagnostic'` for fast screens/probes/smoke/ablation slices (recorded as "
            "`reference`), or `'early_stopped'` for runs stopped early before completion (recorded "
            "as `reference`); `'crashed'` is reserved exclusively for host-recorded failures."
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
            "`ResourceManager`, `Checker`, and `Watchdog`; never exposed to `Explorer`."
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
    workspace_fingerprint: SingleLineText | None = Field(
        default=None,
        description="Deterministic content fingerprint observed on the evaluated workspace checkout.",
    )
    workspace_drifted: bool = Field(
        default=False,
        description="True when workspace contents drifted relative to the enqueued snapshot during evaluation.",
    )
    attempt_seq: int = Field(
        default=0,
        ge=0,
        description="Host-assigned monotonic evaluation attempt sequence (`>= 1` on new runs, `0` on legacy rows).",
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
            elif kind_val in ("canonical", "diagnostic", "crashed"):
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
        if stripped and contains_private_eval_reference(stripped):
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


class ExperimentMetricResult(BaseModel):
    """Single quantitative metric observation (or failed attempt) under one named condition."""

    model_config = ConfigDict(extra="ignore", strict=True, frozen=True)

    condition: SingleLineText
    metric: SingleLineText
    unit: SingleLineText
    direction: Literal["higher", "lower"]
    status: Literal["valid", "reference", "failed"]
    value: FiniteFloat | None = None
    evidence: RequiredText
    scope: SingleLineText | None = None

    @model_validator(mode="after")
    def _check_value(self) -> Self:
        if self.status in ("valid", "reference") and self.value is None:
            raise ValueError(f"A {self.status} measurement requires a finite value.")
        return self


# ------------------------------------------------------------------
# Public private-eval path resolution, status classification, and locator helpers
# ------------------------------------------------------------------


def classify_experiment_result_metric_status(
    record: ExperimentResultRecord,
) -> Literal["valid", "reference", "failed"]:
    """Single source of truth classifying one `ExperimentResultRecord` into `valid`, `reference`, or `failed`."""
    if (
        record.kind == "crashed"
        or record.workspace_drifted
        or (record.checks and any(v is False for v in record.checks.values()))
    ):
        return "failed"
    return "valid" if record.kind == "canonical" else "reference"


def contains_private_eval_reference(
    text: str,
    *,
    private_eval_dir: Path | None = None,
) -> bool:
    """Return True when `text` references `.private_eval/`, `runtime/private_eval/`, or `private_eval_dir`."""
    if not text:
        return False
    normalized = text.replace("\\", "/").lower()
    if (
        PRIVATE_EVAL_CONTAINER_NAME in normalized
        or "runtime/private_eval" in normalized
        or _PRIVATE_EVAL_BOUNDARY_RE.search(normalized) is not None
    ):
        return True
    if private_eval_dir is not None:
        priv_str = str(private_eval_dir.expanduser().resolve()).replace("\\", "/").lower()
        if priv_str and priv_str in normalized:
            return True
    return False


def sanitize_private_eval_text(
    text: str,
    *,
    private_eval_dir: Path | None = None,
    placeholder: str = "[private_eval redacted]",
) -> str:
    """Redact any `.private_eval` or `runtime/private_eval` path references from public prose."""
    if not text:
        return text
    sanitized = text
    if private_eval_dir is not None:
        resolved_str = str(private_eval_dir.expanduser().resolve())
        for variant in dict.fromkeys((resolved_str, resolved_str.replace("\\", "/"))):
            if not variant:
                continue
            pattern = re.compile(
                re.escape(variant) + r"(?:[\\/][^\s`'\"()\[\],;<>]*)?",
                re.IGNORECASE,
            )
            sanitized = pattern.sub(placeholder, sanitized)
    return _PRIVATE_EVAL_TEXT_PATH_RE.sub(placeholder, sanitized)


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


def append_private_eval_result_index(
    private_root: Path,
    records: Sequence[ExperimentResultRecord],
) -> None:
    """Atomically append `(candidate_id, label, submitted_at) -> hidden_detail_paths` rows to `results_index.jsonl`."""
    resolved_private = private_root.expanduser().resolve()
    rows: list[str] = []
    for rec in records:
        if not rec.hidden_detail_paths:
            continue
        stored_paths: list[str] = []
        for raw_path in rec.hidden_detail_paths:
            cleaned = raw_path.strip()
            if not cleaned:
                continue
            stored = cleaned
            with suppress(OSError, RuntimeError, ValueError):
                cand = Path(cleaned).expanduser()
                resolved = (
                    cand.resolve() if cand.is_absolute() else (resolved_private / cand).resolve()
                )
                if resolved.is_relative_to(resolved_private):
                    stored = resolved.relative_to(resolved_private).as_posix()
            stored_paths.append(stored)
        if not stored_paths:
            continue
        payload = {
            "candidate_id": rec.candidate_id,
            "label": rec.label,
            "submitted_at": rec.submitted_at,
            "kind": rec.kind,
            "workspace_fingerprint": rec.workspace_fingerprint,
            "submitted_by": rec.submitted_by,
            "hidden_detail_paths": stored_paths,
        }
        rows.append(json.dumps(payload, ensure_ascii=False))
    if not rows:
        return
    private_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    index_path = private_root / PRIVATE_EVAL_RESULTS_INDEX_FILENAME
    encoded = ("\n".join(rows) + "\n").encode("utf-8")
    with exclusive_file_lock(index_path.with_suffix(".jsonl.lock")):
        fd = os.open(index_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "ab") as fh:
            fh.write(encoded)
            fh.flush()


def read_private_eval_result_index(
    session_directory: Path,
    candidate_id: str | None = None,
) -> dict[tuple[str, str, str], tuple[str, ...]]:
    """Read `.private_eval/<session>/results_index.jsonl` keyed by `(candidate_id, label, submitted_at)`."""
    target_cid = candidate_id.strip().lstrip("#") if candidate_id is not None else None
    private_dir = resolve_existing_private_eval_directory(session_directory)
    if private_dir is None:
        return {}
    index_path = private_dir / PRIVATE_EVAL_RESULTS_INDEX_FILENAME
    if not index_path.is_file():
        return {}
    resolved_private = private_dir.resolve()
    try:
        raw_lines = index_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return {}
    grouped: dict[tuple[str, str, str], list[str]] = {}
    for line in raw_lines:
        stripped = line.strip()
        if not stripped:
            continue
        payload: object = None
        with suppress(json.JSONDecodeError):
            payload = json.loads(stripped)
        if not isinstance(payload, Mapping):
            continue
        row_cid = str(payload.get("candidate_id") or "").strip().lstrip("#")
        if not row_cid or (target_cid is not None and row_cid != target_cid):
            continue
        row_label = str(payload.get("label") or "").strip()
        row_submitted_at = str(payload.get("submitted_at") or "").strip()
        raw_paths = payload.get("hidden_detail_paths")
        if not isinstance(raw_paths, list):
            continue
        key = (row_cid, row_label, row_submitted_at)
        bucket = grouped.setdefault(key, [])
        for entry in raw_paths:
            if not isinstance(entry, str) or not (cleaned := entry.strip()):
                continue
            try:
                cand = Path(cleaned).expanduser()
                resolved = (
                    cand.resolve() if cand.is_absolute() else (resolved_private / cand).resolve()
                )
                if not resolved.is_relative_to(resolved_private):
                    continue
            except (OSError, RuntimeError, ValueError):
                continue
            resolved_str = str(resolved)
            if resolved_str not in bucket:
                bucket.append(resolved_str)
    return {key: tuple(paths) for key, paths in grouped.items() if paths}


def read_private_eval_hidden_detail_paths(
    session_directory: Path,
    candidate_id: str,
    *,
    label: str | None = None,
    submitted_at: str | None = None,
) -> tuple[str, ...]:
    """Read `candidate_id`'s `hidden_detail_paths` from `.private_eval/<session>/results_index.jsonl`.

    Privileged helper exclusively for `Experimenter`, `Checker`, and `Watchdog`: `lineage.sqlite3`
    strips `hidden_detail_paths` on write so the exploration pool stays Explorer-safe by
    construction. Optionally filters by `(label, submitted_at)` for exact per-run join.
    """
    target_cid = candidate_id.strip().lstrip("#")
    if not target_cid:
        return ()
    target_label = label.strip() if label is not None else None
    target_submitted_at = submitted_at.strip() if submitted_at is not None else None
    indexed = read_private_eval_result_index(session_directory, candidate_id=target_cid)
    if not indexed:
        return ()
    collected: list[str] = []
    seen: set[str] = set()
    for (row_cid, row_label, row_submitted_at), paths in reversed(list(indexed.items())):
        if row_cid != target_cid:
            continue
        if target_label is not None and row_label != target_label:
            continue
        if target_submitted_at is not None and row_submitted_at != target_submitted_at:
            continue
        for resolved_str in paths:
            if resolved_str not in seen:
                seen.add(resolved_str)
                collected.append(resolved_str)
    return tuple(collected)


def format_explorer_result_block(record: ExperimentResultRecord) -> str:
    """Format one `ExperimentResultRecord` as Explorer-safe prose without exposing `hidden_detail_paths`."""
    all_checks_ok = (
        record.kind != "crashed"
        and not record.workspace_drifted
        and (all(record.checks.values()) if record.checks else True)
    )
    fallback_msg = (
        "Evaluation crashed before producing results."
        if record.kind == "crashed"
        else ("Evaluation completed." if all_checks_ok else "Evaluation checks failed.")
    )
    tag = f"[{record.label}]" if record.kind == "canonical" else f"[{record.label} | {record.kind}]"
    lines = [f"{tag} {record.summary.strip() or fallback_msg}"]
    if record.metrics:
        lines.append("- Metrics: " + ", ".join(f"{k}={v:g}" for k, v in record.metrics.items()))
    if record.checks:
        lines.append(
            "- Checks: "
            + ", ".join(f"{k}={'pass' if ok else 'fail'}" for k, ok in record.checks.items())
        )
    if record.elapsed_seconds is not None:
        lines.append(f"- Elapsed: {record.elapsed_seconds:.1f}s")
    public_artifacts = [
        p.strip() for p in record.artifacts if p.strip() and not _is_private_eval_path(p)
    ]
    if public_artifacts:
        lines.append("- Artifacts: " + ", ".join(f"`{p}`" for p in public_artifacts))
    if record.hidden_detail_paths:
        lines.append(
            "- Hidden holdout logs stored in the restricted private holdout directory (Checker/Watchdog only)."
        )
    if record.submitted_by:
        lines.append(f"- Submitted by: {record.submitted_by}")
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
    return PRIVATE_EVAL_CONTAINER_NAME in parts or "private_eval" in parts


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
