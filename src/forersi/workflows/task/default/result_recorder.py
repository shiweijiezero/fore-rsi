# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single-owner atomic objective result recording shared by `Explorer.submit_result` and `Coordinator.relay_experiment_result`.

Enforces:
  - Strict metric-schema alignment (metric names, condition labels, direction, and display order)
    against `#0` and `target_metrics` so tables and charts remain 100% human-comparable.
  - Public artifact existence, boundary containment, and `.private_eval` non-leakage.
  - Live `git write-tree` (`workspace_fingerprint`) stamping on every recorded result so
    `submit_for_check` detects any unmeasured post-measurement workspace edits immediately.
  - Atomic single-transaction SQLite commit via `ExplorationPool.append_experiment_results`.
"""

from __future__ import annotations

import posixpath
import re
from collections.abc import Sequence
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from forersi.config import WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.workflow_runtimes.evaluation.report import (
    ExperimentMetricResult,
    ExperimentResultRecord,
    _is_private_eval_path,
    append_private_eval_result_index,
    classify_experiment_result_metric_status,
    format_explorer_result_block,
    strip_evidence_locator,
)
from forersi.workflow_runtimes.exploration_pool.models import (
    SETTLED_EXPLORATION_STATUSES,
    ExplorationItem,
    resolve_round_experiment_duration_seconds,
)
from forersi.workflow_runtimes.exploration_pool.task_state import read_reference_landmarks
from forersi.workflow_runtimes.workspaces.provisioning import compute_workspace_fingerprint

if TYPE_CHECKING:
    from .workflow import TaskDefaultWorkflow

__all__ = ["record_experiment_results"]

_NORM_KEY_RE = re.compile(r"[^a-z0-9]+")


def _norm_key(text: str) -> str:
    return _NORM_KEY_RE.sub("", text.strip().lower())


def _canonical_metric_reference(
    item: ExplorationItem,
    pool_items: Sequence[ExplorationItem],
    landmarks: Sequence[Any],
) -> tuple[
    list[tuple[str, str, Literal["higher", "lower"], str]],
    dict[str, str],
    dict[str, tuple[str, Literal["higher", "lower"], str]],
]:
    """Collect ordered canonical `(condition, metric, direction, unit)` anchors from `#0` & `target_metrics`."""
    ordered: list[tuple[str, str, Literal["higher", "lower"], str]] = []
    seen_pairs: set[tuple[str, str]] = set()
    cond_by_norm: dict[str, str] = {}
    metric_by_norm: dict[str, tuple[str, Literal["higher", "lower"], str]] = {}

    baseline = next((p for p in pool_items if p.exploration_id == BASELINE_ID), None)
    sources: list[Sequence[Any]] = []
    if baseline is not None:
        sources.append([m for m in baseline.measurements if m.status != "failed"])
        sources.append(baseline.target_metrics)
    sources.append(item.target_metrics)
    sources.append(landmarks)

    for src in sources:
        for entry in src:
            cond = str(getattr(entry, "condition", "") or "").strip()
            metric = str(getattr(entry, "metric", "") or "").strip()
            direction_raw = getattr(entry, "direction", None)
            direction: Literal["higher", "lower"] = (
                "lower" if direction_raw == "lower" else "higher"
            )
            unit = str(getattr(entry, "unit", "") or "").strip()
            if cond:
                cond_by_norm.setdefault(_norm_key(cond), cond)
            if metric:
                metric_by_norm.setdefault(_norm_key(metric), (metric, direction, unit))
                pair = (cond, metric)
                if pair not in seen_pairs:
                    seen_pairs.add(pair)
                    ordered.append((cond, metric, direction, unit))
    return ordered, cond_by_norm, metric_by_norm


def _align_record_to_canonical_schema(
    record: ExperimentResultRecord,
    *,
    item: ExplorationItem,
    pool_items: Sequence[ExplorationItem],
    landmarks: Sequence[Any],
) -> tuple[ExperimentResultRecord, list[str]]:
    """Enforce exact metric name, condition label, direction, and display order alignment."""
    ordered, cond_by_norm, metric_by_norm = _canonical_metric_reference(item, pool_items, landmarks)
    warnings: list[str] = []
    if not ordered and not metric_by_norm:
        return record, warnings

    # 1. Reject accidental condition-label casing/punctuation drift against canonical anchors.
    label_norm = _norm_key(record.label)
    if label_norm in cond_by_norm and cond_by_norm[label_norm] != record.label:
        canonical_cond = cond_by_norm[label_norm]
        raise ValueError(
            f"Run label `{record.label}` drifts in casing/punctuation from canonical condition "
            f"`{canonical_cond}`. Use exact label `{canonical_cond}` so comparison tables and "
            "charts stay aligned."
        )

    # 2. Reject accidental metric-name spelling drift or reversed optimization direction.
    for metric_name in record.metrics:
        m_norm = _norm_key(metric_name)
        if m_norm in metric_by_norm:
            canon_name, canon_dir, _ = metric_by_norm[m_norm]
            if canon_name != metric_name:
                raise ValueError(
                    f"Metric name `{metric_name}` drifts from canonical metric `{canon_name}` "
                    f"(direction={canon_dir!r}). Use exact metric name `{canon_name}`."
                )
            declared_dir = record.metric_directions.get(metric_name)
            if declared_dir is not None and declared_dir != canon_dir:
                raise ValueError(
                    f"Metric `{metric_name}` declared direction `{declared_dir}` contradicts "
                    f"canonical direction `{canon_dir}`. Align `direction` to `{canon_dir}`."
                )

    # 3. Reorder `record.metrics` to match canonical display order (primary anchors first).
    canon_order = list(dict.fromkeys(m for _, m, _, _ in ordered))
    reordered_metrics: dict[str, float] = {}
    reordered_dirs: dict[str, Literal["higher", "lower"]] = {}
    reordered_units: dict[str, str] = {}
    for m_name in canon_order:
        if m_name in record.metrics:
            reordered_metrics[m_name] = record.metrics[m_name]
            if m_name in record.metric_directions:
                reordered_dirs[m_name] = record.metric_directions[m_name]
            if m_name in record.metric_units:
                reordered_units[m_name] = record.metric_units[m_name]
    for m_name, val in record.metrics.items():
        if m_name not in reordered_metrics:
            reordered_metrics[m_name] = val
            if m_name in record.metric_directions:
                reordered_dirs[m_name] = record.metric_directions[m_name]
            if m_name in record.metric_units:
                reordered_units[m_name] = record.metric_units[m_name]

    # 4. Warn (non-blocking) if a non-#0 canonical run omits a primary #0 metric for the same label.
    if record.kind == "canonical" and item.exploration_id != BASELINE_ID:
        expected_for_cond = [m for c, m, _, _ in ordered if c == record.label]
        missing = [m for m in expected_for_cond if m not in reordered_metrics]
        if missing:
            warnings.append(
                f"Canonical result `{record.label}` omitted primary metric(s) from #0: "
                f"{', '.join(missing)}."
            )

    aligned = record.model_copy(
        update={
            "metrics": reordered_metrics,
            "metric_directions": reordered_dirs,
            "metric_units": reordered_units,
        }
    )
    return aligned, warnings


def _fallback_metric_meta(
    condition: str,
    metric: str,
    target_metrics: Sequence[Any],
    landmarks: Sequence[Any],
    *,
    pool_items: Sequence[ExplorationItem] = (),
) -> tuple[Literal["higher", "lower"], str]:
    """Resolve fallback `(direction, unit)` from `#0` and pool measurements before targets/landmarks."""
    cond_low = condition.strip().lower()
    metric_low = metric.strip().lower()
    direction: Literal["higher", "lower"] | None = None
    unit = ""

    baseline_meas: list[ExperimentMetricResult] = []
    pool_valid_meas: list[ExperimentMetricResult] = []
    pool_ref_meas: list[ExperimentMetricResult] = []
    for pit in pool_items:
        if pit.status == "rejected":
            continue
        if pit.exploration_id == BASELINE_ID:
            baseline_meas.extend(m for m in pit.measurements if m.status != "failed")
        else:
            for m in pit.measurements:
                if m.status == "valid":
                    pool_valid_meas.append(m)
                elif m.status == "reference":
                    pool_ref_meas.append(m)

    for source in (baseline_meas, pool_valid_meas, pool_ref_meas, target_metrics, landmarks):
        for exact_cond in (True, False):
            for entry in source:
                if entry.metric.strip().lower() != metric_low:
                    continue
                if exact_cond and entry.condition.strip().lower() != cond_low:
                    continue
                if direction is None and entry.direction in ("higher", "lower"):
                    direction = entry.direction
                if not unit and entry.unit.strip():
                    unit = entry.unit.strip()
                if direction is not None and unit:
                    return direction, unit
    return (direction or "higher"), (unit or "score")


def _validate_public_artifacts(
    raw_artifacts: Sequence[str],
    *,
    item: ExplorationItem,
    item_dir: Path,
    session_root: Path,
    private_root: Path,
) -> list[str]:
    """Verify public `artifacts` exist on disk, stay inside session/workspace boundaries, and never leak `private_eval`."""
    artifacts_dir = (item_dir / "artifacts").resolve()
    harnesses_root = (
        session_root / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.HARNESSES_DIR_NAME
    ).resolve()
    allowed_roots: list[Path] = [session_root]
    if item.code_workspace_path:
        with suppress(OSError, ValueError):
            ws_root = Path(item.code_workspace_path).expanduser().resolve()
            if ws_root.is_dir():
                allowed_roots.append(ws_root)

    artifact_base_dirs = (artifacts_dir, item_dir, session_root)
    cleaned: list[str] = []
    for raw in raw_artifacts:
        text = raw.strip()
        if not text:
            continue
        if _is_private_eval_path(text, base_directories=artifact_base_dirs):
            raise ValueError(
                "Public `artifacts` must not point to or symlink into the isolated private "
                f"holdout directory: {text}."
            )
        stripped = strip_evidence_locator(text).strip()
        if not stripped:
            raise ValueError(f"Public `artifacts` entry {raw!r} is empty after stripping locator.")
        cand = Path(stripped).expanduser()
        resolved: Path | None = None
        if cand.is_absolute():
            with suppress(OSError, RuntimeError, ValueError):
                r = cand.resolve()
                if r.exists():
                    resolved = r
        else:
            for base_dir in artifact_base_dirs:
                with suppress(OSError, RuntimeError, ValueError):
                    r = (base_dir / cand).resolve()
                    if r.exists():
                        resolved = r
                        break
        if resolved is None:
            raise ValueError(f"Public `artifacts` entry {raw!r} does not exist on disk.")
        if resolved.is_relative_to(private_root) or _is_private_eval_path(str(resolved)):
            raise ValueError(
                "Public `artifacts` must not point to or symlink into the isolated private "
                f"holdout directory: {raw}."
            )
        if resolved.is_relative_to(harnesses_root):
            raise ValueError(
                f"Public `artifacts` entry {raw!r} cannot reference internal harness state."
            )
        if not any(resolved.is_relative_to(root) for root in allowed_roots):
            raise ValueError(
                f"Public `artifacts` entry {raw!r} lies outside the session and candidate workspace boundaries."
            )
        cleaned.append(text)
    return cleaned


def _resolve_private_hidden_paths(
    raw_paths: Sequence[str],
    private_root: Path,
    *,
    require_exists: bool = True,
) -> list[str]:
    cleaned: list[str] = []
    for raw in raw_paths:
        if not (text := raw.strip()):
            continue
        cand = Path(text).expanduser()
        if cand.is_absolute():
            resolved = cand.resolve()
        else:
            parts = [
                part
                for part in posixpath.normpath(text.replace("\\", "/")).split("/")
                if part and part != "."
            ]
            low = [part.lower() for part in parts]
            if len(low) >= 2 and low[0] == "runtime" and low[1] == "private_eval":
                resolved = (
                    private_root / (Path(*parts[2:]) if len(parts) > 2 else Path("."))
                ).resolve()
            elif low and low[0] == "private_eval":
                resolved = (
                    private_root / (Path(*parts[1:]) if len(parts) > 1 else Path("."))
                ).resolve()
            else:
                resolved = (private_root / cand).resolve()
        if not resolved.is_relative_to(private_root) or resolved == private_root:
            raise ValueError(
                f"`hidden_detail_paths` entry {raw!r} must lie inside `{private_root}`."
            )
        if require_exists and not resolved.exists():
            raise ValueError(
                f"`hidden_detail_paths` entry {raw!r} does not exist on disk at `{resolved}`."
            )
        cleaned.append(str(resolved))
    return cleaned


def record_experiment_results(
    workflow: TaskDefaultWorkflow,
    records: Sequence[ExperimentResultRecord],
    *,
    submitter_name: str,
    allow_private_details: bool = False,
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    """Validate, align, stamp `workspace_fingerprint`, and atomically commit result records."""
    if not records:
        return [], []

    pool = workflow.exploration_pool
    session_root = workflow.session_directory.resolve()
    private_root = workflow.private_eval_directory.resolve()
    pool_items_snapshot = pool.list()
    landmarks = ()
    with suppress(OSError, ValueError):
        landmarks = tuple(read_reference_landmarks(workflow.session_directory))

    submitted_at_default = datetime.now(UTC).isoformat(timespec="seconds")
    elapsed_snapshot = round(workflow.task.elapsed_seconds, 3)

    skipped_retired: list[dict[str, object]] = []
    active_records: list[ExperimentResultRecord] = []
    warnings_by_key: dict[tuple[str, str, str], list[list[str]]] = {}
    live_fp_by_cid: dict[str, str | None] = {}
    items_by_cid: dict[str, ExplorationItem] = {}

    for raw_record in records:
        record = ExperimentResultRecord.model_validate(raw_record)
        cid = record.candidate_id.strip().lstrip("#")
        if cid not in items_by_cid:
            items_by_cid[cid] = pool.get(cid)
        item = items_by_cid[cid]
        if item.status in SETTLED_EXPLORATION_STATUSES:
            if item.status in ("retired", "rejected"):
                skipped_retired.append(
                    {
                        "candidate_id": cid,
                        "status": item.status,
                        "skipped": True,
                        "reason": (
                            item.branch_stop_reason or f"Node #{cid} is already {item.status}."
                        ),
                    }
                )
                continue
            raise ValueError(
                f"Candidate `#{cid}` is already settled (`{item.status}`) "
                "and cannot accept new experiment results."
            )
        if item.status == "pending_confirmation":
            raise ValueError(
                f"Candidate `#{cid}` is currently under blind Checker review "
                "(`pending_confirmation`) and cannot accept new experiment results."
            )
        if record.hidden_detail_paths and not allow_private_details:
            raise ValueError(
                "`hidden_detail_paths` is restricted to privileged roles; submit public aggregate "
                "metrics and public artifact paths only."
            )

        record, align_warnings = _align_record_to_canonical_schema(
            record,
            item=item,
            pool_items=pool_items_snapshot,
            landmarks=landmarks,
        )

        item_dir = pool.item_directory(cid).resolve()
        (item_dir / "artifacts").mkdir(parents=True, exist_ok=True)
        submitted_by = record.submitted_by.strip() or submitter_name
        cleaned_hidden = (
            _resolve_private_hidden_paths(
                record.hidden_detail_paths,
                private_root,
                require_exists=True,
            )
            if allow_private_details
            else []
        )
        cleaned_artifacts = _validate_public_artifacts(
            record.artifacts,
            item=item,
            item_dir=item_dir,
            session_root=session_root,
            private_root=private_root,
        )

        if cid not in live_fp_by_cid:
            if item.code_workspace_path:
                ws_path = Path(item.code_workspace_path)
                live_fp_by_cid[cid] = (
                    compute_workspace_fingerprint(ws_path) if ws_path.is_dir() else None
                )
            else:
                live_fp_by_cid[cid] = None
        live_fp = live_fp_by_cid[cid]

        submitted_at = record.submitted_at.strip() or submitted_at_default
        normalized_record = record.model_copy(
            update={
                "candidate_id": cid,
                "artifacts": cleaned_artifacts,
                "hidden_detail_paths": cleaned_hidden,
                "submitted_by": submitted_by,
                "submitted_at": submitted_at,
                "workspace_fingerprint": live_fp,
                "workspace_drifted": False,
                "attempt_seq": max(1, item.experiment_run_seq + 1),
            }
        )
        active_records.append(normalized_record)
        rec_key = (
            normalized_record.candidate_id,
            normalized_record.label,
            normalized_record.submitted_at or "",
        )
        warnings_by_key.setdefault(rec_key, []).append(align_warnings)

    if not active_records:
        return [], skipped_retired

    records_by_cid: dict[str, list[ExperimentResultRecord]] = {}
    for rec in active_records:
        records_by_cid.setdefault(rec.candidate_id, []).append(rec)

    def _merge_batch_in_transaction(
        current_item: ExplorationItem,
        all_records: list[ExperimentResultRecord],
    ) -> dict[str, Any]:
        _ = all_records
        assert current_item.exploration_id is not None
        cid = current_item.exploration_id
        if current_item.status in SETTLED_EXPLORATION_STATUSES:
            raise ValueError(
                f"Candidate `#{cid}` is already settled (`{current_item.status}`) "
                "and cannot accept new experiment results."
            )
        if current_item.status == "pending_confirmation":
            raise ValueError(
                f"Candidate `#{cid}` is currently under blind Checker review "
                "(`pending_confirmation`) and cannot accept new experiment results."
            )
        batch_for_cid = records_by_cid[cid]
        final_all_records = [*current_item.experiment_results, *batch_for_cid]
        merged = {(m.condition, m.metric): m for m in current_item.measurements}
        live_fp = live_fp_by_cid.get(cid)

        verified_fp_update: str | None = current_item.verified_workspace_fingerprint
        any_canonical_failed = False
        any_clean_canonical = False
        last_summary_line = ""

        for rec in batch_for_cid:
            is_canonical = rec.kind == "canonical"
            metric_status = classify_experiment_result_metric_status(rec)
            all_checks_ok = metric_status != "failed"
            public_artifacts = [p.strip() for p in rec.artifacts if p.strip()]
            evidence = public_artifacts[0] if public_artifacts else str(pool.item_directory(cid))
            if not all_checks_ok and is_canonical:
                for m_key, existing_m in list(merged.items()):
                    if m_key[0] == rec.label and existing_m.status in ("valid", "reference"):
                        merged[m_key] = existing_m.model_copy(
                            update={"status": "failed", "value": None, "evidence": evidence}
                        )
            for name, val in rec.metrics.items():
                fb_dir, fb_unit = _fallback_metric_meta(
                    rec.label,
                    name,
                    current_item.target_metrics,
                    landmarks,
                    pool_items=pool_items_snapshot,
                )
                direction = rec.metric_directions.get(name) or fb_dir
                unit = rec.metric_units.get(name) or fb_unit
                existing_m = merged.get((rec.label, name))
                if not is_canonical and existing_m is not None and existing_m.status == "valid":
                    continue
                merged[rec.label, name] = ExperimentMetricResult(
                    condition=rec.label,
                    metric=name,
                    unit=unit,
                    direction=direction,
                    status=metric_status,
                    value=None if rec.kind == "crashed" else val,
                    evidence=evidence,
                )

            rec_summary = " ".join(rec.summary.split()) or (
                f"[{rec.label}] "
                + (
                    ", ".join(f"{k}={v:g}" for k, v in rec.metrics.items())
                    if rec.metrics
                    else ("checks passed" if all_checks_ok else "checks failed")
                )
            )
            last_summary_line = rec_summary
            if is_canonical:
                if all_checks_ok:
                    any_clean_canonical = True
                else:
                    any_canonical_failed = True

        if any_canonical_failed:
            verified_fp_update = None
        elif any_clean_canonical and live_fp is not None:
            verified_fp_update = live_fp

        updates: dict[str, Any] = {
            "experiment_results": final_all_records,
            "experiment_result": "\n\n".join(
                format_explorer_result_block(r) for r in final_all_records
            ),
            "experiment_summary": last_summary_line[:240],
            "measurements": list(merged.values()),
            "measured_at_seconds": elapsed_snapshot,
            "experiment_run_seq": max(1, current_item.experiment_run_seq + 1),
            "submitted_workspace_fingerprint": live_fp,
            "eval_start_fingerprint": None,
            "verified_workspace_fingerprint": verified_fp_update,
        }
        round_dur = resolve_round_experiment_duration_seconds(batch_for_cid)
        if round_dur is not None:
            updates["experiment_duration_seconds"] = round_dur
        return updates

    committed_records = pool.append_experiment_results(
        active_records,
        transition_to_exploring=False,
        extra_updates_fn=_merge_batch_in_transaction,
        skip_retired=True,
        skipped_retired_sink=skipped_retired,
    )

    if allow_private_details:
        append_private_eval_result_index(private_root, committed_records)

    committed_cids = list(dict.fromkeys(rec.candidate_id for rec in committed_records))
    if committed_cids:
        workflow.request_report_refresh()
        if BASELINE_ID in committed_cids:
            workflow.notify_knowledge_curation_progress()

    outcomes: list[dict[str, object]] = []
    for rec in committed_records:
        outcome: dict[str, object] = {
            "candidate_id": rec.candidate_id,
            "label": rec.label,
            "kind": rec.kind,
            "metrics_recorded": len(rec.metrics),
            "checks_recorded": len(rec.checks),
            "workspace_fingerprint": rec.workspace_fingerprint,
        }
        rec_key = (rec.candidate_id, rec.label, rec.submitted_at or "")
        queued_warnings = warnings_by_key.get(rec_key)
        rec_warnings = queued_warnings.pop(0) if queued_warnings else []
        if rec_warnings:
            outcome["alignment_warnings"] = rec_warnings
        outcomes.append(outcome)
    return outcomes, skipped_retired
