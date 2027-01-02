# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Lineage anchor validation, frontier comparison catalog, stagnation metrics, and code footprints.

Provides pure analytical queries over `ExplorationPool` snapshots and candidate checkouts without
coupling graph analysis to SQLite connection management.
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from collections.abc import Collection, Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING

from forersi.workflow_runtimes.evaluation.metrics import (
    BASELINE_ID,
    ComparisonKey,
    Observation,
    comparable_groups,
    comparison_baseline,
    compute_ancestors_map,
    evaluate_landmark_gaps,
    find_unmatched_active_landmarks,
    format_improvement_percent,
    group_measurements,
    improvement_percent,
)
from forersi.workflow_runtimes.exploration_pool.models import (
    ACTIVE_EXPLORATION_STATUSES,
    ExplorationItem,
)

if TYPE_CHECKING:
    from forersi.workflow_runtimes.exploration_pool.pool import ExplorationPool
    from forersi.workflow_runtimes.exploration_pool.task_state import ReferenceLandmark

__all__ = [
    "build_comparison_catalog",
    "collect_workspace_code_footprint",
    "find_affected_descendants",
    "is_multi_parent_synthesis",
    "is_unprobed_draft_retirement",
    "item_settlement_order_key",
    "resolve_top_level_root_map",
    "unique_parent_ids",
    "validate_and_select_parent_anchors",
]


def find_affected_descendants(
    items: Sequence[ExplorationItem],
    invalidated_ids: Collection[str],
    *,
    include_retired: bool = False,
) -> list[ExplorationItem]:
    """Return non-rejected transitive descendants of `invalidated_ids` for recalibration review."""
    targets = {
        cid.strip().lstrip("#") for cid in invalidated_ids if cid and cid.strip().lstrip("#")
    }
    if not targets:
        return []
    ancestors_by_id = compute_ancestors_map(items)
    affected: list[ExplorationItem] = []
    for item in items:
        eid = (item.exploration_id or "").strip()
        if not eid or eid in targets or item.status == "rejected":
            continue
        if not include_retired and item.status == "retired":
            continue
        if ancestors_by_id.get(eid, frozenset()) & targets:
            affected.append(item)
    return affected


def resolve_top_level_root_map(items: Sequence[ExplorationItem]) -> dict[str, str]:
    """Map each rooted non-`#0` node ID to its top-level root ancestor (first non-`#0` ancestor or self)."""
    by_id = {it.exploration_id: it for it in items if it.exploration_id}
    roots: dict[str, str] = {}

    def _primary_non_baseline_parent(node: ExplorationItem) -> str | None:
        raw_parents = [
            p.strip().lstrip("#")
            for p in node.parent_exploration_ids
            if p and p.strip().lstrip("#") != BASELINE_ID
        ]
        if not raw_parents:
            return None
        prov = (node.provisioned_from_parent_id or "").strip().lstrip("#")
        if prov and prov in raw_parents:
            return prov
        return raw_parents[0]

    for eid, item in by_id.items():
        if eid == BASELINE_ID or item.status == "rejected":
            continue
        cur_id = eid
        visited: set[str] = {cur_id}
        while True:
            cur_item = by_id.get(cur_id)
            if cur_item is None:
                break
            parent_id = _primary_non_baseline_parent(cur_item)
            if parent_id is None or parent_id in visited or parent_id not in by_id:
                break
            visited.add(parent_id)
            cur_id = parent_id
        roots[eid] = cur_id
    return roots


FOOTPRINT_SKIP_DIRS = frozenset(
    {
        ".git",
        "__pycache__",
        ".venv",
        "venv",
        "node_modules",
        "target",
        "dist",
        "build",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        "artifacts",
        "data",
        "datasets",
        "checkpoints",
        "outputs",
        "logs",
        "cache",
        "wandb",
        "models",
        "weights",
    }
)

FOOTPRINT_SOURCE_SUFFIXES = frozenset(
    {
        ".py",
        ".c",
        ".cc",
        ".cpp",
        ".cxx",
        ".h",
        ".hh",
        ".hpp",
        ".cu",
        ".cuh",
        ".rs",
        ".go",
        ".ts",
        ".tsx",
        ".js",
        ".jsx",
        ".j2",
        ".sh",
        ".sql",
        ".jl",
        ".toml",
    }
)


def validate_and_select_parent_anchors(
    pool: ExplorationPool,
    raw_parent_ids: Sequence[str],
    *,
    primary_parent_id: str | None = None,
    require_mature_anchor: bool = False,
) -> tuple[list[str], str]:
    """Validate non-baseline `parent_exploration_ids` and choose the physical checkout anchor.

    Allows branching from any settled (`mature` or `retired`) parent node (`#0`, any historical
    node, or multi-parent synthesis) while rejecting nonexistent, `rejected`, unsettled active,
    or `cleanup_pending` nodes. Pass `require_mature_anchor=True` to require a `#0`/`mature`/`reference` anchor.
    to require at least one `'0'` or `mature` parent anchor. When `primary_parent_id` is omitted,
    physical workspace provisioning defaults to the first `mature` parent in `parents` (falling
    back to `parents[0]`).
    """
    parents = list(
        dict.fromkeys(
            cleaned
            for raw in raw_parent_ids
            if isinstance(raw, str) and (cleaned := raw.strip().lstrip("#"))
        )
    )
    if not parents:
        parents = [BASELINE_ID]

    parent_items: dict[str, ExplorationItem] = {}
    for pid in parents:
        try:
            parent_item = pool.get(pid)
        except FileNotFoundError as error:
            raise ValueError(
                f"Parent exploration `#{pid}` does not exist in the exploration pool."
            ) from error
        if parent_item.cleanup_pending or parent_item.status == "rejected":
            raise ValueError(
                f"Parent exploration `#{pid}` has status `{parent_item.status}` "
                f"(cleanup_pending={parent_item.cleanup_pending}) and cannot be inherited."
            )
        if pid != BASELINE_ID and parent_item.status in ACTIVE_EXPLORATION_STATUSES:
            raise ValueError(
                f"Parent exploration `#{pid}` is still unsettled (`status={parent_item.status!r}`); "
                "wait until it settles or branch from a settled parent node (or `'0'`)."
            )
        if pid == BASELINE_ID and parent_item.status == "exploring":
            from forersi.workflow_runtimes.workspaces.provisioning import (
                is_populated_checkout_directory,
            )
            from forersi.workflow_runtimes.workspaces.reclamation import (
                resolve_parent_checkout_source,
            )

            has_populated_baseline = is_populated_checkout_directory(
                parent_item.code_workspace_path
            ) or (resolve_parent_checkout_source(pool, BASELINE_ID) is not None)
            if not has_populated_baseline:
                raise ValueError(
                    "Baseline `#0` is still `exploring` and does not have a populated code "
                    "workspace yet; wait until `#0` has code before branching from `'0'`, "
                    "or open an independent root with `parent_exploration_ids=[]`."
                )
        parent_items[pid] = parent_item

    if require_mature_anchor and not any(
        pid == BASELINE_ID or parent_items[pid].status in ("mature", "reference") for pid in parents
    ):
        raise ValueError(
            "At least one parent in `parent_exploration_ids` must be `'0'` or have status `'mature'` or `'reference'`."
        )

    clean_primary = primary_parent_id.strip().lstrip("#") if primary_parent_id else ""
    if clean_primary:
        if clean_primary not in parents:
            raise ValueError(
                f"`primary_parent_id` {primary_parent_id!r} must be listed in "
                f"`parent_exploration_ids` {parents!r}."
            )
        return parents, clean_primary

    chosen_primary = next(
        (pid for pid in parents if parent_items[pid].status == "mature"),
        next(
            (pid for pid in parents if parent_items[pid].status == "reference"),
            parents[0],
        ),
    )
    return parents, chosen_primary


def build_comparison_catalog(
    items: list[ExplorationItem],
    *,
    landmarks: Sequence[ReferenceLandmark] = (),
) -> tuple[dict[str, object], ...]:
    """Compute canonical `(condition, metric, unit, direction)` comparison rows with `#0`, leaders, and external anchor gaps."""
    if not items:
        return ()
    baseline_index, grouped = group_measurements(items)
    comparable = comparable_groups(items, grouped)
    baseline_settled = any(
        item.exploration_id == BASELINE_ID and item.status in ("mature", "retired")
        for item in items
    )
    ordered_keys: list[ComparisonKey] = []
    seen: set[ComparisonKey] = set()
    for item in items:
        if item.status == "rejected":
            continue
        keep_unmeasured_targets = item.status in ACTIVE_EXPLORATION_STATUSES
        for target in item.target_metrics:
            key = target.comparison_key()
            if (keep_unmeasured_targets or key in comparable) and key not in seen:
                seen.add(key)
                ordered_keys.append(key)
    for key in comparable:
        if key not in seen:
            seen.add(key)
            ordered_keys.append(key)

    settled_session_non_base_indices = [
        idx
        for idx, item in enumerate(items)
        if item.exploration_id != BASELINE_ID
        and item.reused_from is None
        and item.status in ("mature", "reference", "retired")
    ]
    mature_session_non_base_indices = [
        idx for idx in settled_session_non_base_indices if items[idx].status == "mature"
    ]
    status_by_id = {
        item.exploration_id: item.status for item in items if item.exploration_id is not None
    }
    canonical_baseline_signatures = {
        (
            obs.measurement.metric.strip().lower(),
            obs.measurement.unit.strip().lower(),
            f"{float(obs.measurement.value):.6g}",
        )
        for obs_list in grouped.values()
        for obs in obs_list
        if obs.exploration_id == BASELINE_ID
        and obs.measurement.status == "valid"
        and obs.measurement.value is not None
    }

    catalog: list[dict[str, object]] = []
    for key in ordered_keys:
        condition, metric, unit, direction = key
        observations = grouped.get(key, [])
        has_valid_obs = any(
            obs.measurement.status == "valid" and obs.measurement.value is not None
            for obs in observations
        )
        has_non_base_obs = any(obs.exploration_id != BASELINE_ID for obs in observations)
        explicit_scopes = [
            obs.measurement.scope.strip()
            for obs in observations
            if obs.measurement.scope and obs.measurement.scope.strip().lower() != "global"
        ]
        if not explicit_scopes:
            explicit_scopes = [
                tm.scope.strip()
                for it in items
                if it.status != "rejected"
                for tm in it.target_metrics
                if tm.comparison_key() == key and tm.scope and tm.scope.strip().lower() != "global"
            ]
        series_scope = explicit_scopes[0] if explicit_scopes else ""
        if (
            not has_valid_obs
            and not has_non_base_obs
            and not series_scope
            and observations
            and all(
                obs.exploration_id == BASELINE_ID
                and obs.measurement.status == "reference"
                and obs.measurement.value is not None
                and (
                    metric.strip().lower(),
                    unit.strip().lower(),
                    f"{float(obs.measurement.value):.6g}",
                )
                in canonical_baseline_signatures
                for obs in observations
            )
        ):
            continue
        is_canonical_series = has_valid_obs or (not observations and not series_scope)
        resolved = comparison_baseline(observations, baseline_index) if observations else None
        best_obs: Observation | None = None
        best_oriented: float | None = None
        for obs in observations:
            item_status = status_by_id.get(obs.exploration_id)
            is_settled_or_baseline = item_status in ("mature", "reference") or (
                obs.exploration_id == BASELINE_ID and item_status not in ("retired", "rejected")
            )
            if (
                obs.measurement.status != "valid"
                or obs.measurement.value is None
                or not is_settled_or_baseline
            ):
                continue
            val = obs.measurement.value
            oriented = val if direction == "higher" else -val
            if best_obs is None or best_oriented is None or oriented > best_oriented:
                best_obs = obs
                best_oriented = oriented
            elif (
                oriented == best_oriented
                and status_by_id.get(obs.exploration_id) == "mature"
                and status_by_id.get(best_obs.exploration_id) != "mature"
            ):
                best_obs = obs

        # Track any final-stage `status == "reference"` observation that strictly exceeds `#0` and
        # the strongest `valid` node (or leads all `"reference"` observations when no `"valid"`
        # anchor exists yet) so fast-screen winners stay visible and keep their checkouts until a
        # full `valid` evaluation matches or surpasses them.
        best_ref_obs: Observation | None = None
        best_ref_oriented: float | None = None
        valid_floor: float | None = None
        if resolved is not None:
            base_oriented = resolved.value if direction == "higher" else -resolved.value
            valid_floor = (
                max(base_oriented, best_oriented) if best_oriented is not None else base_oriented
            )
        elif best_oriented is not None:
            valid_floor = best_oriented
        for obs in observations:
            if (
                obs.exploration_id == BASELINE_ID
                or obs.measurement.status != "reference"
                or obs.measurement.value is None
                or status_by_id.get(obs.exploration_id) in ("retired", "rejected")
            ):
                continue
            val = obs.measurement.value
            oriented = val if direction == "higher" else -val
            if valid_floor is not None and oriented <= valid_floor:
                continue
            if best_ref_obs is None or best_ref_oriented is None or oriented > best_ref_oriented:
                best_ref_obs = obs
                best_ref_oriented = oriented

        best_value = best_obs.measurement.value if best_obs is not None else None
        best_source = f"#{best_obs.exploration_id}" if best_obs is not None else None
        best_gain = (
            improvement_percent(best_obs.measurement, resolved)
            if best_obs is not None and best_obs.exploration_id != BASELINE_ID
            else None
        )
        best_vs_baseline = format_improvement_percent(best_gain) if best_gain is not None else None
        best_ref_value = best_ref_obs.measurement.value if best_ref_obs is not None else None
        best_ref_source = f"#{best_ref_obs.exploration_id}" if best_ref_obs is not None else None
        best_ref_vs_baseline: str | None = None
        if best_ref_value is not None and resolved is not None and resolved.value != 0:
            ref_change = (
                best_ref_value - resolved.value
                if direction == "higher"
                else resolved.value - best_ref_value
            )
            best_ref_vs_baseline = format_improvement_percent(
                ref_change / abs(resolved.value) * 100.0
            )
        if best_obs is None:
            settled_since_best = 0
            mature_since_best = 0
        elif (
            best_obs.exploration_id == BASELINE_ID or items[best_obs.index].reused_from is not None
        ):
            settled_since_best = len(settled_session_non_base_indices)
            mature_since_best = len(mature_session_non_base_indices)
        else:
            best_key = item_settlement_order_key(best_obs.index, items[best_obs.index])
            settled_since_best = sum(
                1
                for idx in settled_session_non_base_indices
                if idx != best_obs.index and item_settlement_order_key(idx, items[idx]) > best_key
            )
            mature_since_best = sum(
                1
                for idx in mature_session_non_base_indices
                if idx != best_obs.index and item_settlement_order_key(idx, items[idx]) > best_key
            )
        gap_summary = evaluate_landmark_gaps(key, best_value, landmarks)
        catalog.append(
            {
                "condition": condition,
                "metric": metric,
                "unit": unit,
                "direction": direction,
                "baseline_value": resolved.value if resolved is not None else None,
                "baseline_settled": baseline_settled,
                "baseline_source": (
                    f"#{resolved.source.exploration_id}"
                    + (" (reference)" if resolved.source.measurement.status == "reference" else "")
                    if resolved is not None
                    else None
                ),
                "best_value": best_value,
                "best_source": best_source,
                "best_vs_baseline": best_vs_baseline,
                "settled_since_best": settled_since_best,
                "mature_since_best": mature_since_best,
                "best_reference_value": best_ref_value,
                "best_reference_source": best_ref_source,
                "best_reference_vs_baseline": best_ref_vs_baseline,
                "is_canonical_series": is_canonical_series,
                "scope": series_scope,
                "landmarks": [lm.to_dict() for lm in gap_summary.matched_landmarks],
                "strongest_floor": (
                    gap_summary.strongest_floor.to_dict()
                    if gap_summary.strongest_floor is not None
                    else None
                ),
                "strongest_target": (
                    gap_summary.strongest_target.to_dict()
                    if gap_summary.strongest_target is not None
                    else None
                ),
                "best_vs_floor": (
                    gap_summary.vs_floor.to_dict() if gap_summary.vs_floor is not None else None
                ),
                "best_vs_target": (
                    gap_summary.vs_target.to_dict() if gap_summary.vs_target is not None else None
                ),
            }
        )
    if unmatched := find_unmatched_active_landmarks(ordered_keys, landmarks):
        catalog.append(
            {
                "unmatched_external_landmarks": [lm.to_dict() for lm in unmatched],
            }
        )
    return tuple(catalog)


WATCHDOG_RESPAWN_STOP_PREFIX = "Watchdog circuit-breaker respawn:"
SUPERSEDED_STOP_PREFIX = "Superseded by #"
_ADMIN_LOCAL_RETIRE_PREFIXES: tuple[str, ...] = (
    "Retired locally after ",
    "Retired deterministically without cross-family continuation",
)


def _is_zero_hardware_local_retirement(item: ExplorationItem) -> bool:
    """Return `True` when a candidate self-retired or was superseded locally with zero hardware run."""
    if item.exploration_id == BASELINE_ID or item.status != "retired":
        return False
    if item.cleanup_pending:
        return False
    stop_reason = (item.branch_stop_reason or "").strip()
    if stop_reason.startswith(WATCHDOG_RESPAWN_STOP_PREFIX):
        return False
    return (
        item.experiment_result is None
        and not item.measurements
        and not item.experiment_commands
        and item.total_experiment_seconds() == 0
    )


def _has_local_probe_disproof(item: ExplorationItem) -> bool:
    """Return `True` when a zero-hardware retired node recorded real local-probe or artifact evidence."""
    if not _is_zero_hardware_local_retirement(item):
        return False
    if _is_superseded_zero_hw_draft(item):
        return False
    stop_reason = (item.branch_stop_reason or "").strip()
    if stop_reason.startswith(_ADMIN_LOCAL_RETIRE_PREFIXES):
        return False
    return bool(
        item.probe_command.strip()
        or item.probe_summary.strip()
        or item.causal_notes.strip()
        or item.knowledge_refs
        or item.profile_paths
        or any(rec.artifacts for rec in item.experiment_results)
    )


def is_unprobed_draft_retirement(item: ExplorationItem) -> bool:
    """Return `True` strictly for zero-hardware `retired` nodes lacking local-probe or artifact evidence."""
    if item.checker_name is not None:
        return False
    return _is_zero_hardware_local_retirement(item) and not _has_local_probe_disproof(item)


def unique_parent_ids(item: ExplorationItem) -> tuple[str, ...]:
    """Return deduplicated non-empty parent exploration IDs preserving order."""
    return tuple(
        dict.fromkeys(
            cleaned
            for raw in item.parent_exploration_ids
            if isinstance(raw, str) and (cleaned := raw.strip().lstrip("#"))
        )
    )


def _is_settled_synthesis_anchor(
    parent_id: str,
    items_by_id: Mapping[str, ExplorationItem],
) -> bool:
    """Return `True` when `parent_id` is a settled `mature` or `reference` synthesis anchor."""
    if parent_id == BASELINE_ID:
        return False
    parent_item = items_by_id.get(parent_id)
    if parent_item is None or parent_item.cleanup_pending:
        return False
    return parent_item.status in ("mature", "reference")


def _ancestor_set_for_id(
    node_id: str,
    items_by_id: Mapping[str, ExplorationItem],
) -> set[str]:
    """Return all strict ancestor IDs of `node_id` in `items_by_id`."""
    ancestors: set[str] = set()
    stack = list(unique_parent_ids(items_by_id[node_id])) if node_id in items_by_id else []
    while stack:
        cur = stack.pop()
        if cur in ancestors or cur == node_id:
            continue
        ancestors.add(cur)
        if (anc_item := items_by_id.get(cur)) is not None:
            stack.extend(unique_parent_ids(anc_item))
    return ancestors


def is_multi_parent_synthesis(
    raw_parent_ids: Sequence[str],
    items_by_id: Mapping[str, ExplorationItem],
) -> bool:
    """Return `True` when `raw_parent_ids` merges `>= 2` non-redundant settled `mature`/`reference` anchors.

    Ignores universal baseline `#0` whenever any non-`#0` anchor is listed, and reduces redundant
    ancestor/descendant pairs (`[#8, #5]` where `#5` is already an ancestor of `#8`) to their
    minimal antichain before counting.
    """
    unique_parents = list(
        dict.fromkeys(
            cleaned
            for raw in raw_parent_ids
            if isinstance(raw, str) and (cleaned := raw.strip().lstrip("#"))
        )
    )
    anchors = [pid for pid in unique_parents if _is_settled_synthesis_anchor(pid, items_by_id)]
    if len(anchors) < 2:
        return False
    ancestors_by_anchor = {pid: _ancestor_set_for_id(pid, items_by_id) for pid in anchors}
    minimal_antichain = [
        pid
        for pid in anchors
        if not any(pid in ancestors_by_anchor[other] for other in anchors if other != pid)
    ]
    return len(minimal_antichain) >= 2


def _is_superseded_zero_hw_draft(item: ExplorationItem) -> bool:
    """Return `True` when `item` was retired pre-hardware purely via queue supersession."""
    if not _is_zero_hardware_local_retirement(item):
        return False
    reason = (item.branch_stop_reason or "").strip()
    return reason.startswith(SUPERSEDED_STOP_PREFIX) or "superseded" in reason.lower()


_FOOTPRINT_CACHE_MAXSIZE = 512
_FOOTPRINT_CACHE_LOCK = threading.Lock()
_IMMUTABLE_WORKSPACE_FOOTPRINT_CACHE: OrderedDict[
    tuple[str, str],
    tuple[int, int, tuple[tuple[str, int], ...], dict[str, tuple[tuple[str, int], ...]]],
] = OrderedDict()


def collect_workspace_code_footprint(
    workspace_path: Path | None,
    *,
    baseline_total_lines: int | None = None,
    parent_total_lines: int | None = None,
    touched_relative_paths: Sequence[str] = (),
    workspace_fingerprint: str | None = None,
) -> dict[str, object]:
    """Measure source file count, total lines, top largest files, and touched-directory density.

    Pass `workspace_fingerprint` strictly for immutable settled checkouts (`#0` or
    `mature`/`reference`/`retired` nodes with a verified or submitted fingerprint) to reuse cached
    workspace scans in O(1) while scanning mutable checkouts live on disk.
    """

    def scan_tree(
        root: Path,
        *,
        max_files: int = 800,
    ) -> tuple[int, int, tuple[tuple[str, int], ...], dict[str, tuple[tuple[str, int], ...]]]:
        if not root.is_dir():
            return 0, 0, (), {}
        files_n = 0
        total_lines = 0
        ranked: list[tuple[str, int]] = []
        by_dir_mut: dict[str, list[tuple[str, int]]] = {}
        stack = [root]
        while stack and files_n < max_files:
            cur = stack.pop()
            try:
                entries = sorted(cur.iterdir(), key=lambda p: p.name)
            except OSError:
                continue
            for entry in entries:
                if entry.name.startswith(".") and entry.name not in (".", ".."):
                    continue
                if entry.is_symlink():
                    continue
                if entry.is_dir():
                    if entry.name.lower() not in FOOTPRINT_SKIP_DIRS:
                        stack.append(entry)
                elif entry.is_file() and entry.suffix.lower() in FOOTPRINT_SOURCE_SUFFIXES:
                    files_n += 1
                    with suppress(OSError):
                        if entry.stat().st_size <= 2 * 1024 * 1024:
                            line_count = entry.read_bytes().count(b"\n")
                            total_lines += line_count
                            rel = str(entry.relative_to(root)).replace("\\", "/")
                            ranked.append((rel, line_count))
                            parent_rel = str(Path(rel).parent).replace("\\", "/")
                            dir_key = "." if parent_rel in ("", ".") else parent_rel
                            by_dir_mut.setdefault(dir_key, []).append((Path(rel).name, line_count))
        ranked.sort(key=lambda pair: (-pair[1], pair[0]))
        frozen_by_dir = {k: tuple(v) for k, v in by_dir_mut.items()}
        return files_n, total_lines, tuple(ranked[:5]), frozen_by_dir

    ws_files = 0
    ws_lines = 0
    ws_top: tuple[tuple[str, int], ...] = ()
    ws_by_dir: dict[str, tuple[tuple[str, int], ...]] = {}
    if workspace_path is not None:
        resolved_ws = workspace_path.expanduser().resolve()
        clean_fp = (workspace_fingerprint or "").strip()
        cache_key = (str(resolved_ws), clean_fp) if clean_fp else None
        cached_ws = None
        if cache_key is not None and resolved_ws.is_dir():
            with _FOOTPRINT_CACHE_LOCK:
                if (hit := _IMMUTABLE_WORKSPACE_FOOTPRINT_CACHE.get(cache_key)) is not None:
                    _IMMUTABLE_WORKSPACE_FOOTPRINT_CACHE.move_to_end(cache_key)
                    cached_ws = hit
        if cached_ws is not None:
            ws_files, ws_lines, ws_top, ws_by_dir = cached_ws
        else:
            ws_files, ws_lines, ws_top, ws_by_dir = scan_tree(resolved_ws)
            if cache_key is not None and ws_files > 0:
                with _FOOTPRINT_CACHE_LOCK:
                    _IMMUTABLE_WORKSPACE_FOOTPRINT_CACHE[cache_key] = (
                        ws_files,
                        ws_lines,
                        ws_top,
                        ws_by_dir,
                    )
                    _IMMUTABLE_WORKSPACE_FOOTPRINT_CACHE.move_to_end(cache_key)
                    while len(_IMMUTABLE_WORKSPACE_FOOTPRINT_CACHE) > _FOOTPRINT_CACHE_MAXSIZE:
                        _IMMUTABLE_WORKSPACE_FOOTPRINT_CACHE.popitem(last=False)

    delta_vs_baseline = (
        ws_lines - baseline_total_lines
        if (baseline_total_lines is not None and workspace_path is not None and ws_files > 0)
        else None
    )
    delta_vs_parent = (
        ws_lines - parent_total_lines
        if (parent_total_lines is not None and workspace_path is not None and ws_files > 0)
        else None
    )

    touched_dirs_order: list[str] = []
    for raw_rel in touched_relative_paths:
        norm_rel = str(raw_rel).replace("\\", "/").strip("/")
        if not norm_rel:
            continue
        parent_rel = str(Path(norm_rel).parent).replace("\\", "/")
        dir_key = "." if parent_rel in ("", ".") else parent_rel
        if dir_key in ws_by_dir and dir_key not in touched_dirs_order:
            touched_dirs_order.append(dir_key)
    if not touched_dirs_order and "." in ws_by_dir and len(ws_by_dir) == 1:
        touched_dirs_order.append(".")

    touched_directories: list[dict[str, object]] = []
    for dir_key in touched_dirs_order[:6]:
        dir_entries = sorted(ws_by_dir.get(dir_key, ()), key=lambda pair: (-pair[1], pair[0]))
        touched_directories.append(
            {
                "directory": dir_key,
                "sibling_files": len(dir_entries),
                "total_lines": sum(cnt for _, cnt in dir_entries),
                "largest_files": list(dir_entries[:3]),
            }
        )

    return {
        "source_files": ws_files,
        "total_lines": ws_lines,
        "delta_vs_baseline_lines": delta_vs_baseline,
        "delta_vs_parent_lines": delta_vs_parent,
        "top_largest_files": list(ws_top),
        "touched_directories": touched_directories,
    }


def item_settlement_order_key(index: int, item: ExplorationItem) -> tuple[int, float, int]:
    """Return a deterministic `(tier, timestamp_or_step, pool_index)` settlement order key.

    Imported `--reference` nodes (`reused_from`) settled in an earlier session and rank oldest.
    """
    if item.reused_from is not None:
        return (-1, float(index), index)
    if item.completed_at_seconds is not None:
        return (0, float(item.completed_at_seconds), index)
    if item.measured_at_seconds is not None:
        return (0, float(item.measured_at_seconds), index)
    if item.evaluation_step is not None:
        return (1, float(item.evaluation_step), index)
    return (2, float(index), index)
