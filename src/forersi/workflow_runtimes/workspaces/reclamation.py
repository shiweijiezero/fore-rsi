# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single-owner `SessionGitStore` archiving, parent checkout provisioning, and workspace reclamation."""

from __future__ import annotations

import os
import subprocess
import threading
from collections.abc import Callable, Collection, Generator, Mapping, Sequence
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import TYPE_CHECKING

from loguru import logger

from forersi.config import WorkflowConfig
from forersi.utils.paths import exclusive_file_lock, remove_directory_tree
from forersi.workflow_runtimes.exploration_pool import (
    ACTIVE_EXPLORATION_STATUSES,
    SETTLED_EXPLORATION_STATUSES,
    ExplorationItem,
    ExplorationPool,
)
from forersi.workflow_runtimes.types import BASELINE_ID
from forersi.workflow_runtimes.workspaces.git_repo import SessionGitStore
from forersi.workflow_runtimes.workspaces.provisioning import (
    frontier_leader_exploration_ids,
    has_nested_git_marker,
    inside_directory,
    is_populated_checkout_directory,
    preserve_gitignored_symlinks,
    provision_workspace_checkout,
    provision_workspace_checkout_readonly,
    remove_git_worktree,
    resolve_git_common_dir,
    same_directory,
)

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_workflow import SharedCache

__all__ = [
    "acquire_live_clone_source",
    "archive_pool_item_workspace",
    "provision_workspace_from_parent",
    "reclaim_retired_workspaces",
    "resolve_parent_checkout_source",
    "session_store_parent_refs",
]

DEFAULT_RECENT_MATURE_WORKSPACE_RETENTION = 8
_RECLAIM_LOCK_FILENAME = "reclaim.lock"
_RECLAIM_LOCK_TIMEOUT_SECONDS = 120.0

_LIVE_CHECKOUT_GUARD = threading.Lock()
_ACTIVE_CLONE_SOURCE_COUNTS: dict[Path, int] = {}
_RECLAIMING_CHECKOUT_PATHS: set[Path] = set()


# ------------------------------------------------------------------
# Settlement-time archiving and parent checkout provisioning
# ------------------------------------------------------------------


def session_store_parent_refs(store: SessionGitStore, item: ExplorationItem) -> list[str]:
    """Resolve ordered existing `refs/forersi/nodes/<pid>` parent refs in `store` for `item`."""
    if item.exploration_id == BASELINE_ID:
        return [store.START_REF] if store.resolve_ref(store.START_REF) is not None else []
    raw_parents = [
        *([item.provisioned_from_parent_id] if item.provisioned_from_parent_id else []),
        *item.parent_exploration_ids,
    ]
    parent_refs: list[str] = []
    for raw_pid in dict.fromkeys(raw_parents):
        if not raw_pid:
            continue
        with suppress(ValueError):
            ref_name = store.node_ref(raw_pid)
            if store.resolve_ref(ref_name) is not None:
                parent_refs.append(ref_name)
    if not parent_refs and store.resolve_ref(store.START_REF) is not None:
        parent_refs.append(store.START_REF)
    return parent_refs


def archive_pool_item_workspace(pool: ExplorationPool, item: ExplorationItem) -> str | None:
    """Commit `item`'s live workspace into `<session>/runtime/repo.git` at `refs/forersi/nodes/<id>`."""
    if item.exploration_id is None or item.status not in SETTLED_EXPLORATION_STATUSES:
        return None
    if not (item.code_workspace_path and Path(item.code_workspace_path).is_dir()):
        return None
    resolved_ws = Path(item.code_workspace_path).resolve()
    if not is_populated_checkout_directory(resolved_ws):
        return None

    store = SessionGitStore(pool.workspace)
    node_ref = store.node_ref(item.exploration_id)
    if store.resolve_ref(node_ref) is not None:
        with suppress(ValueError, OSError, subprocess.SubprocessError):
            store.delete_ref(store.pending_ref(item.exploration_id))
        return node_ref
    try:
        store.commit_node_ref(
            resolved_ws,
            node_ref,
            parent_refs=session_store_parent_refs(store, item),
            message=f"ForeRSI node #{item.exploration_id}: {item.name or 'snapshot'}",
        )
        with suppress(ValueError, OSError, subprocess.SubprocessError):
            store.delete_ref(store.pending_ref(item.exploration_id))
        return node_ref
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        logger.warning(
            "Could not commit node #{} to SessionGitStore ({}): {}",
            item.exploration_id,
            store.repo_dir,
            error,
        )
        return None


def resolve_parent_checkout_source(
    pool: ExplorationPool,
    parent_id: str,
    *,
    exclude_workspace: Path | None = None,
) -> tuple[Path, Path | None] | None:
    """Return `(source_path, None)` proving `parent_id` is reconstructible via live checkout or `SessionGitStore`."""
    excluded = exclude_workspace.resolve() if exclude_workspace is not None else None
    if live_checkout := _resolve_live_item_checkout(pool, parent_id, exclude_workspace=excluded):
        return live_checkout, None
    store = SessionGitStore(pool.workspace)
    if store.resolve_node_ref(parent_id) is not None:
        return store.repo_dir, None
    return None


def provision_workspace_from_parent(
    pool: ExplorationPool,
    parent_id: str,
    dest_workspace: Path,
    *,
    overwrite_non_empty: bool = False,
    read_only_source: bool = False,
) -> bool:
    """Materialize `dest_workspace` from `parent_id`'s `SessionGitStore` ref or live checkout."""
    if dest_workspace.is_symlink():
        return False
    resolved_dest = dest_workspace.resolve()
    if (
        resolved_dest.exists()
        and not overwrite_non_empty
        and (not resolved_dest.is_dir() or any(resolved_dest.iterdir()))
    ):
        return False

    store = SessionGitStore(pool.workspace)
    if (resolved_ref := store.resolve_node_ref(parent_id)) is not None:
        ref_name, _ = resolved_ref
        if read_only_source:
            return store.materialize_readonly(
                ref_name, resolved_dest, overwrite_non_empty=overwrite_non_empty
            )
        try:
            store.checkout_node_worktree(resolved_dest, [ref_name])
            if (
                live_parent := _resolve_live_item_checkout(
                    pool, parent_id, exclude_workspace=resolved_dest
                )
            ) is not None:
                preserve_gitignored_symlinks(live_parent, resolved_dest)
            return True
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            logger.warning(
                "SessionGitStore checkout failed for #{} -> {}: {}",
                parent_id,
                resolved_dest,
                error,
            )
            return False

    live_checkout = _resolve_live_item_checkout(pool, parent_id, exclude_workspace=resolved_dest)
    if live_checkout is None:
        return False
    clone_fn = (
        provision_workspace_checkout_readonly if read_only_source else provision_workspace_checkout
    )
    with acquire_live_clone_source(live_checkout) as pinned:
        return bool(
            pinned
            and clone_fn(live_checkout, resolved_dest, overwrite_non_empty=overwrite_non_empty)
        )


# ------------------------------------------------------------------
# Settlement-time snapshotting and retired checkout reclamation
# ------------------------------------------------------------------


def reclaim_retired_workspaces(
    pool: ExplorationPool,
    workspaces_directory: Path,
    *,
    protected_parent_ids: Collection[str] = (),
    protected_ids_provider: Callable[[], Collection[str]] | None = None,
    shared_cache: SharedCache | None = None,
    recent_mature_retention: int = DEFAULT_RECENT_MATURE_WORKSPACE_RETENTION,
) -> list[str]:
    """Commit settled nodes into `SessionGitStore` and remove unprotected retired/excess-mature worktrees."""
    if not workspaces_directory.is_dir():
        return []
    workspaces_root = workspaces_directory.resolve()
    session_root = pool.workspace.resolve()
    retention = max(0, int(recent_mature_retention))
    store = SessionGitStore(session_root)
    lock_path = session_root / WorkflowConfig.RUNTIME_DIR_NAME / _RECLAIM_LOCK_FILENAME
    lock_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)

    with exclusive_file_lock(lock_path, timeout_seconds=_RECLAIM_LOCK_TIMEOUT_SECONDS):
        _sweep_orphaned_temp_dirs(workspaces_root)
        items = pool.list()
        if not items:
            if shared_cache is not None:
                shared_cache.prune_worktrees()
            return []

        existing_checkout_by_id: dict[str, Path] = {}
        for item in items:
            if item.exploration_id and item.code_workspace_path:
                raw_path = Path(item.code_workspace_path)
                if not raw_path.is_symlink() and raw_path.is_dir():
                    existing_checkout_by_id[item.exploration_id] = raw_path.resolve()

        committed_refs = store.list_node_refs()
        items_by_id = {it.exploration_id: it for it in items if it.exploration_id is not None}
        for item in _sort_items_topologically(items, items_by_id):
            eid = item.exploration_id
            if (
                eid is None
                or item.cleanup_pending
                or item.status not in SETTLED_EXPLORATION_STATUSES
                or eid in committed_refs
                or eid not in existing_checkout_by_id
            ):
                continue
            ws_dir = existing_checkout_by_id[eid]
            if not is_populated_checkout_directory(ws_dir):
                continue
            with suppress(OSError, ValueError, subprocess.SubprocessError):
                committed_refs[eid] = store.commit_node_ref(
                    ws_dir,
                    store.node_ref(eid),
                    parent_refs=session_store_parent_refs(store, item),
                    message=f"ForeRSI node #{eid}: {item.name or 'snapshot'}",
                )

        protected_live = set(protected_parent_ids)
        if protected_ids_provider is not None:
            protected_live.update(protected_ids_provider())
        leader_ids = frontier_leader_exploration_ids(pool)
        active_referenced: set[str] = set()
        for item in items:
            eid = item.exploration_id
            if item.status in ACTIVE_EXPLORATION_STATUSES or (
                eid is not None and eid in protected_live
            ):
                active_referenced.update(item.parent_exploration_ids)
                if item.provisioned_from_parent_id:
                    active_referenced.add(item.provisioned_from_parent_id)

        non_base_mature = [
            it
            for it in items
            if it.status == "mature"
            and not it.cleanup_pending
            and it.exploration_id not in (None, BASELINE_ID)
            and it.exploration_id in existing_checkout_by_id
            and inside_directory(existing_checkout_by_id[it.exploration_id], workspaces_root)
            and not same_directory(existing_checkout_by_id[it.exploration_id], workspaces_root)
        ]
        recent_mature_ids = {
            it.exploration_id
            for it in (non_base_mature[-retention:] if retention > 0 else ())
            if it.exploration_id is not None
        }
        base_protected = protected_live | {BASELINE_ID} | leader_ids | active_referenced
        reclaim_candidates = _select_reclaim_candidates(
            items,
            existing_checkout_by_id=existing_checkout_by_id,
            workspaces_root=workspaces_root,
            mature_protected=base_protected | recent_mature_ids,
            retired_protected=base_protected,
            committed_ids=set(committed_refs),
        )

        reclaimed: list[str] = []
        for group_items, resolved, is_mature_target in reclaim_candidates:
            group_ids = {m.exploration_id for m in group_items if m.exploration_id is not None}
            primary_id = group_items[0].exploration_id
            assert primary_id is not None
            if is_mature_target and primary_id not in committed_refs:
                continue
            with _claim_checkout_for_reclamation(resolved) as claimed:
                if not claimed:
                    continue
                if not _is_group_reclaimable_live(
                    pool,
                    group_ids,
                    is_mature_target=is_mature_target,
                    protected_parent_ids=protected_parent_ids,
                    protected_ids_provider=protected_ids_provider,
                    workspaces_root=workspaces_root,
                    recent_mature_retention=retention,
                ):
                    continue
                store.remove_worktree(resolved)
                if not resolved.exists():
                    reclaimed.append(primary_id)
        if reclaimed and shared_cache is not None:
            shared_cache.prune_worktrees()
        return reclaimed


# ------------------------------------------------------------------
# Internal protection, cloning-guard, and cleanup helpers
# ------------------------------------------------------------------


def _sort_items_topologically(
    items: Sequence[ExplorationItem],
    items_by_id: Mapping[str, ExplorationItem],
) -> list[ExplorationItem]:
    ordered: list[ExplorationItem] = []
    visited: set[str] = set()
    visiting: set[str] = set()

    def _visit(item: ExplorationItem) -> None:
        eid = item.exploration_id
        if eid is None or eid in visited or eid in visiting:
            return
        visiting.add(eid)
        for pid in (
            *([item.provisioned_from_parent_id] if item.provisioned_from_parent_id else ()),
            *item.parent_exploration_ids,
        ):
            if pid and (parent := items_by_id.get(pid)) is not None:
                _visit(parent)
        visiting.discard(eid)
        visited.add(eid)
        ordered.append(item)

    for item in items:
        _visit(item)
    return ordered


def _resolve_live_item_checkout(
    pool: ExplorationPool,
    item_id: str,
    *,
    exclude_workspace: Path | None = None,
) -> Path | None:
    try:
        item = pool.get(item_id)
    except (FileNotFoundError, KeyError):
        return None
    if not is_populated_checkout_directory(item.code_workspace_path):
        return None
    assert item.code_workspace_path is not None
    with suppress(OSError):
        resolved = Path(item.code_workspace_path).resolve()
        if _is_checkout_reclaiming(resolved):
            return None
        if exclude_workspace is None or not same_directory(resolved, exclude_workspace.resolve()):
            return resolved
    return None


def _select_reclaim_candidates(
    items: Sequence[ExplorationItem],
    *,
    existing_checkout_by_id: Mapping[str, Path],
    workspaces_root: Path,
    mature_protected: set[str],
    retired_protected: set[str],
    committed_ids: Collection[str],
) -> list[tuple[tuple[ExplorationItem, ...], Path, bool]]:
    candidate_ids: set[str] = set()
    for item in items:
        eid = item.exploration_id
        if eid is None or item.cleanup_pending or eid not in existing_checkout_by_id:
            continue
        resolved = existing_checkout_by_id[eid]
        if (
            not inside_directory(resolved, workspaces_root)
            or same_directory(resolved, workspaces_root)
            or has_nested_git_marker(resolved)
        ):
            continue
        if (item.status in ("retired", "rejected") and eid not in retired_protected) or (
            item.status == "mature" and eid not in mature_protected and eid in committed_ids
        ):
            candidate_ids.add(eid)

    live_paths = [
        Path(item.code_workspace_path).resolve()
        for item in items
        if item.code_workspace_path
        and item.exploration_id not in candidate_ids
        and (
            item.exploration_id in retired_protected
            or item.exploration_id in mature_protected
            or item.cleanup_pending
            or item.status not in ("retired", "rejected")
        )
    ]

    grouped: dict[Path, list[ExplorationItem]] = {}
    for item in items:
        eid = item.exploration_id
        if eid is None or eid not in candidate_ids:
            continue
        resolved = existing_checkout_by_id[eid]
        if _overlaps_any(resolved, live_paths):
            continue
        grouped.setdefault(resolved, []).append(item)

    targets: list[tuple[tuple[ExplorationItem, ...], Path, bool]] = []
    for resolved, group in grouped.items():
        has_mature = any(m.status == "mature" for m in group)
        ordered = (
            tuple(m for m in group if m.status == "mature")
            + tuple(m for m in group if m.status != "mature")
            if has_mature
            else tuple(group)
        )
        targets.append((ordered, resolved, has_mature))
    targets.sort(key=lambda entry: 1 if entry[2] else 0)
    return targets


def _is_group_reclaimable_live(
    pool: ExplorationPool,
    group_ids: set[str],
    *,
    is_mature_target: bool,
    protected_parent_ids: Collection[str],
    protected_ids_provider: Callable[[], Collection[str]] | None,
    workspaces_root: Path,
    recent_mature_retention: int,
) -> bool:
    live_items = pool.list()
    live_by_id = {it.exploration_id: it for it in live_items if it.exploration_id is not None}
    live_protected = (
        set(protected_parent_ids) | {BASELINE_ID} | frontier_leader_exploration_ids(pool)
    )
    if protected_ids_provider is not None:
        live_protected.update(protected_ids_provider())
    for it in live_items:
        eid = it.exploration_id
        if it.status in ACTIVE_EXPLORATION_STATUSES or (eid is not None and eid in live_protected):
            if eid is not None:
                live_protected.add(eid)
            live_protected.update(it.parent_exploration_ids)
            if it.provisioned_from_parent_id:
                live_protected.add(it.provisioned_from_parent_id)
    if is_mature_target and recent_mature_retention > 0:
        non_base_mature = [
            it
            for it in live_items
            if it.status == "mature"
            and not it.cleanup_pending
            and it.exploration_id not in (None, BASELINE_ID)
            and it.code_workspace_path
            and Path(it.code_workspace_path).is_dir()
            and inside_directory(Path(it.code_workspace_path).resolve(), workspaces_root)
            and not same_directory(Path(it.code_workspace_path).resolve(), workspaces_root)
        ]
        for it in non_base_mature[-recent_mature_retention:]:
            if it.exploration_id is not None:
                live_protected.add(it.exploration_id)

    for gid in group_ids:
        if gid in live_protected:
            return False
        live_item = live_by_id.get(gid)
        if live_item is None or live_item.cleanup_pending:
            return False
        if live_item.status not in ("retired", "rejected", "mature"):
            return False
        if live_item.status == "mature" and not is_mature_target:
            return False
    return True


def _overlaps_any(target: Path, paths: Collection[Path]) -> bool:
    return any(
        same_directory(target, p) or inside_directory(target, p) or inside_directory(p, target)
        for p in paths
    )


@contextmanager
def acquire_live_clone_source(candidate: Path) -> Generator[bool]:
    """Pin `candidate` against concurrent reclamation while cloning or verifying it."""
    resolved = candidate.resolve()
    acquired = False
    with _LIVE_CHECKOUT_GUARD:
        if not _overlaps_any(
            resolved, _RECLAIMING_CHECKOUT_PATHS
        ) and is_populated_checkout_directory(resolved):
            _ACTIVE_CLONE_SOURCE_COUNTS[resolved] = _ACTIVE_CLONE_SOURCE_COUNTS.get(resolved, 0) + 1
            acquired = True
    try:
        yield acquired
    finally:
        if acquired:
            with _LIVE_CHECKOUT_GUARD:
                remaining = _ACTIVE_CLONE_SOURCE_COUNTS.get(resolved, 0) - 1
                if remaining > 0:
                    _ACTIVE_CLONE_SOURCE_COUNTS[resolved] = remaining
                else:
                    _ACTIVE_CLONE_SOURCE_COUNTS.pop(resolved, None)


def _is_checkout_reclaiming(candidate: Path) -> bool:
    resolved = candidate.resolve()
    with _LIVE_CHECKOUT_GUARD:
        return _overlaps_any(resolved, _RECLAIMING_CHECKOUT_PATHS)


@contextmanager
def _claim_checkout_for_reclamation(target: Path) -> Generator[bool]:
    resolved = target.resolve()
    claimed = False
    with _LIVE_CHECKOUT_GUARD:
        if not _overlaps_any(resolved, _ACTIVE_CLONE_SOURCE_COUNTS):
            _RECLAIMING_CHECKOUT_PATHS.add(resolved)
            claimed = True
    try:
        yield claimed
    finally:
        if claimed:
            with _LIVE_CHECKOUT_GUARD:
                _RECLAIMING_CHECKOUT_PATHS.discard(resolved)


def _sweep_orphaned_temp_dirs(workspaces_root: Path) -> None:
    """Remove crashed `.reclaim-trash-*` or unowned `.select-slot-*` temp dirs."""
    with suppress(OSError), os.scandir(workspaces_root) as entries:
        for entry in entries:
            name = entry.name
            if not name.startswith(".") or (
                ".reclaim-trash-" not in name and not name.startswith(".select-slot-")
            ):
                continue
            candidate = Path(entry.path)
            if candidate.is_symlink() or not candidate.is_dir():
                continue
            resolved = candidate.resolve()
            if (resolved / ".git").is_file() and (
                common_dir := resolve_git_common_dir(resolved)
            ) is not None:
                remove_git_worktree(common_dir, resolved)
                continue
            remove_directory_tree(resolved, ignore_errors=True)
