# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Parent-based workspace provisioning, settlement-time Git ref snapshotting, and checkout reclamation."""

from __future__ import annotations

import os
import subprocess
import threading
from collections.abc import Callable, Collection, Generator, Mapping, Sequence
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

from loguru import logger

from forersi.utils.paths import remove_directory_tree, replace_path
from forersi.workflow_runtimes.exploration_pool import (
    ACTIVE_EXPLORATION_STATUSES,
    SETTLED_EXPLORATION_STATUSES,
    ExplorationItem,
    ExplorationPool,
)
from forersi.workflow_runtimes.exploration_pool.git_lineage import (
    acquire_session_lineage_lock,
    clone_git_workspace_from_bundle,
    collect_existing_checkouts,
    commit_workspace_snapshot_ref,
    ensure_session_snapshot_namespace,
    extract_namespace_from_snapshot_ref,
    fetch_git_snapshot_bundle_refs,
    iter_pool_git_repositories,
    iter_session_lineage_bundles,
    list_git_node_snapshot_refs,
    load_snapshot_cache,
    materialize_snapshot_ref_readonly,
    node_snapshot_ref_name,
    provision_workspace_from_git_ref,
    read_session_snapshot_namespace,
    repair_settled_workspaces_git_metadata,
    resolve_git_ref_commit,
    resolve_node_snapshot_ref,
    resolve_parent_snapshot_for_item,
    save_snapshot_cache,
    snapshot_git_lineage_nodes,
    sort_items_topologically,
    standalone_repo_holds_surviving_refs,
    sync_external_lineage_bundles,
)
from forersi.workflow_runtimes.types import BASELINE_ID
from forersi.workflow_runtimes.workspaces.git_repo import SessionGitStore
from forersi.workflow_runtimes.workspaces.provisioning import (
    ensure_git_repo_initialized,
    ensure_workspace_git_metadata,
    frontier_leader_exploration_ids,
    has_nested_git_marker,
    has_valid_owned_git_metadata,
    inside_directory,
    is_populated_checkout_directory,
    preserve_gitignored_symlinks,
    provision_workspace_checkout,
    provision_workspace_checkout_readonly,
    prune_git_common_dir,
    remove_git_worktree,
    resolve_git_common_dir,
    same_directory,
)

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_workflow import SharedCache

__all__ = [
    "acquire_live_clone_source",
    "archive_pool_item_workspace",
    "ensure_pool_item_workspace_git_metadata",
    "provision_workspace_from_parent",
    "reclaim_retired_workspaces",
    "resolve_parent_checkout_source",
    "session_store_parent_refs",
]

DEFAULT_RECENT_MATURE_WORKSPACE_RETENTION = 8

_LIVE_CHECKOUT_GUARD = threading.Lock()
_ACTIVE_CLONE_SOURCE_COUNTS: dict[Path, int] = {}
_RECLAIMING_CHECKOUT_PATHS: set[Path] = set()


# ------------------------------------------------------------------
# Git metadata repair, settlement-time ref snapshotting, and parent resolution
# ------------------------------------------------------------------


def ensure_pool_item_workspace_git_metadata(pool: ExplorationPool, item: ExplorationItem) -> bool:
    """Repair missing or copied `.git` metadata on `item`'s session-local populated workspace."""
    if not is_populated_checkout_directory(item.code_workspace_path):
        return False
    assert item.code_workspace_path is not None
    resolved_ws = Path(item.code_workspace_path).resolve()
    if has_valid_owned_git_metadata(resolved_ws):
        return True
    if not inside_directory(resolved_ws, pool.workspace.resolve()):
        return False

    candidate_parent_ids = (
        *([item.provisioned_from_parent_id] if item.provisioned_from_parent_id else ()),
        *item.parent_exploration_ids,
    )
    parent_ws: Path | None = None
    for cand_pid in dict.fromkeys(candidate_parent_ids):
        live_cand = _resolve_live_item_checkout(pool, cand_pid, exclude_workspace=resolved_ws)
        if live_cand is not None and (live_cand / ".git").exists():
            parent_ws = live_cand
            break

    repo_checkout: Path | None = None
    baseline_live = _resolve_live_item_checkout(pool, BASELINE_ID, exclude_workspace=resolved_ws)
    if baseline_live is not None and (baseline_live / ".git").exists():
        repo_checkout = baseline_live
    elif parent_ws is None:
        repos = iter_pool_git_repositories(
            pool,
            preferred_item_id=BASELINE_ID,
            exclude_workspace=resolved_ws,
        )
        if repos:
            repo_checkout = repos[0][1]

    return ensure_workspace_git_metadata(
        resolved_ws,
        parent_workspace=parent_ws,
        repo_checkout=repo_checkout,
    )


def session_store_parent_refs(
    store: SessionGitStore,
    item: ExplorationItem,
) -> list[str]:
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
    """Commit `item`'s live workspace into its immutable Git ref (`refs/forersi/nodes/<id>` or legacy session ref).

    Preserves any already-committed immutable ref untouched so a later drifted or partially deleted
    tree can never overwrite an earlier settlement snapshot.
    """
    if item.exploration_id is None:
        return None
    if not (item.code_workspace_path and Path(item.code_workspace_path).is_dir()):
        return None
    resolved_ws = Path(item.code_workspace_path).resolve()
    if not is_populated_checkout_directory(resolved_ws):
        return None
    session_root = pool.workspace.resolve()

    store = SessionGitStore(session_root)
    if store.exists():
        if item.status not in SETTLED_EXPLORATION_STATUSES:
            return None
        node_ref = store.node_ref(item.exploration_id)
        if store.resolve_ref(node_ref) is not None:
            with suppress(ValueError, OSError, subprocess.SubprocessError):
                store.delete_ref(store.pending_ref(item.exploration_id))
            return node_ref
        try:
            parent_refs = session_store_parent_refs(store, item)
            store.commit_node_ref(
                resolved_ws,
                node_ref,
                parent_refs=parent_refs,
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

    if not has_valid_owned_git_metadata(resolved_ws):
        if not inside_directory(resolved_ws, session_root):
            return None
        if not ensure_pool_item_workspace_git_metadata(pool, item):
            ensure_git_repo_initialized(resolved_ws)
    if not has_valid_owned_git_metadata(resolved_ws):
        return None
    common_dir = resolve_git_common_dir(resolved_ws)
    if common_dir is None:
        return None
    with acquire_session_lineage_lock(session_root):
        session_ns = ensure_session_snapshot_namespace(pool)
        node_ref = node_snapshot_ref_name(item.exploration_id, namespace=session_ns)
        if resolve_git_ref_commit(common_dir, node_ref) is not None:
            return node_ref
        refs_map = list_git_node_snapshot_refs(common_dir, namespace=session_ns)
        items_by_id = {
            existing.exploration_id: existing
            for existing in pool.list()
            if existing.exploration_id is not None
        }
        parent_ref, _, parent_sha = resolve_parent_snapshot_for_item(
            item,
            items_by_id=items_by_id,
            refs_map=refs_map,
            session_namespace=session_ns,
        )
        committed_sha = commit_workspace_snapshot_ref(
            resolved_ws,
            ref_name=node_ref,
            parent_ref=parent_ref,
            message=f"ForeRSI node #{item.exploration_id}: {item.name or 'snapshot'}",
        )
        if committed_sha is None:
            return None
        cache = load_snapshot_cache(session_root)
        cache["namespace"] = session_ns
        resolved_common = common_dir.resolve()
        cache.setdefault("nodes", {})[item.exploration_id] = {
            "fingerprint": item.verified_workspace_fingerprint
            or item.submitted_workspace_fingerprint,
            "parent_sha": parent_sha,
            "common_dir": str(resolved_common),
            "ref_name": node_ref,
            "commit_sha": committed_sha,
        }
        cache.setdefault("skipped_nodes", {}).pop(item.exploration_id, None)
        if not inside_directory(resolved_common, session_root):
            external_recorded = set(cache.get("external_common_dirs", ()))
            common_str = str(resolved_common)
            if common_str not in external_recorded:
                external_recorded.add(common_str)
                cache["external_common_dirs"] = sorted(external_recorded)
        save_snapshot_cache(session_root, cache)
        return node_ref


def resolve_parent_checkout_source(
    pool: ExplorationPool,
    parent_id: str,
    *,
    exclude_workspace: Path | None = None,
) -> tuple[Path, Path | None] | None:
    """Resolve real on-disk `(source_path, None)` proving `parent_id` is reconstructible via checkout or Git ref."""
    excluded = exclude_workspace.resolve() if exclude_workspace is not None else None
    if live_checkout := _resolve_live_item_checkout(pool, parent_id, exclude_workspace=excluded):
        return live_checkout, None
    node_snapshot = resolve_node_snapshot_ref(pool, parent_id, exclude_workspace=excluded)
    if node_snapshot is not None:
        real_source = (
            node_snapshot.repo_checkout or node_snapshot.bundle_path or node_snapshot.common_dir
        )
        if real_source is not None and real_source.exists():
            return real_source, None
    return None


def provision_workspace_from_parent(
    pool: ExplorationPool,
    parent_id: str,
    dest_workspace: Path,
    *,
    overwrite_non_empty: bool = False,
    read_only_source: bool = False,
) -> bool:
    """Materialize `dest_workspace` from `parent_id`'s `SessionGitStore` ref, live checkout, or legacy snapshot."""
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
    if store.exists() and not read_only_source:
        with suppress(ValueError):
            parent_ref = store.node_ref(parent_id)
            if store.resolve_ref(parent_ref) is not None:
                try:
                    store.checkout_node_worktree(resolved_dest, [parent_ref])
                    live_parent = _resolve_live_item_checkout(
                        pool, parent_id, exclude_workspace=resolved_dest
                    )
                    if live_parent is not None:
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

    clone_fn = (
        provision_workspace_checkout_readonly if read_only_source else provision_workspace_checkout
    )

    live_checkout = _resolve_live_item_checkout(pool, parent_id, exclude_workspace=resolved_dest)
    if live_checkout is not None:
        with acquire_live_clone_source(live_checkout) as pinned:
            if pinned:
                if clone_fn(
                    live_checkout,
                    resolved_dest,
                    overwrite_non_empty=overwrite_non_empty,
                ):
                    return True
                if live_checkout.is_dir():
                    return False

    node_snapshot = resolve_node_snapshot_ref(pool, parent_id, exclude_workspace=resolved_dest)
    if node_snapshot is None:
        return False
    if read_only_source:
        return materialize_snapshot_ref_readonly(
            node_snapshot,
            resolved_dest,
            overwrite_non_empty=overwrite_non_empty,
        )
    if node_snapshot.bundle_path is not None:
        bundle_ns = extract_namespace_from_snapshot_ref(node_snapshot.ref_name)
        if (
            bundle_ns is not None
            and node_snapshot.common_dir is not None
            and inside_directory(node_snapshot.common_dir, pool.workspace)
            and fetch_git_snapshot_bundle_refs(
                node_snapshot.common_dir,
                node_snapshot.bundle_path,
                namespace=bundle_ns,
            )
            and provision_workspace_from_git_ref(
                node_snapshot.common_dir,
                node_snapshot.commit_sha,
                resolved_dest,
                overwrite_non_empty=overwrite_non_empty,
            )
        ):
            return True
        return clone_git_workspace_from_bundle(
            node_snapshot.bundle_path,
            node_snapshot.commit_sha,
            resolved_dest,
            overwrite_non_empty=overwrite_non_empty,
        )
    if node_snapshot.common_dir is not None:
        return provision_workspace_from_git_ref(
            node_snapshot.common_dir,
            node_snapshot.commit_sha,
            resolved_dest,
            overwrite_non_empty=overwrite_non_empty,
        )
    return False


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
    """Commit immutable Git refs for settled nodes and remove unprotected retired/excess-mature checkouts.

    Serialized across threads and processes via `acquire_session_lineage_lock`. Re-checks live
    SQLite protections under `_claim_checkout_for_reclamation` immediately before removing any
    checkout so concurrent workspace cloning never races with deletion.
    """
    if not workspaces_directory.is_dir():
        return []
    workspaces_root = workspaces_directory.resolve()
    session_root = pool.workspace.resolve()
    retention = max(0, int(recent_mature_retention))

    store = SessionGitStore(session_root)
    if store.exists():
        return _reclaim_session_git_store_workspaces(
            pool,
            store,
            workspaces_root,
            protected_parent_ids=protected_parent_ids,
            protected_ids_provider=protected_ids_provider,
            recent_mature_retention=retention,
        )

    with acquire_session_lineage_lock(session_root):
        pruned_common_dirs = _sweep_orphaned_temp_dirs(workspaces_root)
        items = pool.list()
        if not items:
            _prune_repositories(pruned_common_dirs, shared_cache=shared_cache)
            return []

        existing_checkout_by_id, git_common_by_id = collect_existing_checkouts(items)
        session_ns = read_session_snapshot_namespace(pool)
        existing_refs_by_common: dict[Path, dict[str, str]] = {}
        already_snapshotted_ids: set[str] = set()
        if session_ns is not None:
            for common_dir in dict.fromkeys(git_common_by_id.values()):
                refs = list_git_node_snapshot_refs(common_dir, namespace=session_ns)
                existing_refs_by_common[common_dir] = refs
                already_snapshotted_ids.update(refs)

        if (
            repair_settled_workspaces_git_metadata(
                items,
                skip_ids=already_snapshotted_ids,
                session_root=session_root,
            )
            > 0
        ):
            existing_checkout_by_id, git_common_by_id = collect_existing_checkouts(items)
            if session_ns is not None:
                for common_dir in dict.fromkeys(git_common_by_id.values()):
                    if common_dir not in existing_refs_by_common:
                        refs = list_git_node_snapshot_refs(common_dir, namespace=session_ns)
                        existing_refs_by_common[common_dir] = refs
                        already_snapshotted_ids.update(refs)

        items_by_id = {it.exploration_id: it for it in items if it.exploration_id is not None}
        leader_ids = frontier_leader_exploration_ids(pool)
        bundle_paths = iter_session_lineage_bundles(session_root)
        protected_live = set(protected_parent_ids)
        if protected_ids_provider is not None:
            protected_live.update(protected_ids_provider())

        mature_protected, retired_protected = _compute_protected_ids(
            items,
            items_by_id=items_by_id,
            existing_checkout_by_id=existing_checkout_by_id,
            git_common_by_id=git_common_by_id,
            workspaces_root=workspaces_root,
            protected_ids=protected_live,
            leader_ids=leader_ids,
            recent_mature_retention=retention,
            session_namespace=session_ns,
            bundle_paths=bundle_paths,
        )

        # Stage 1: Commit immutable Git refs for unsnapshotted settled nodes & sync external bundles.
        committed_refs = _collect_verified_existing_refs(
            items,
            git_common_by_id=git_common_by_id,
            existing_refs_by_common=existing_refs_by_common,
            session_namespace=session_ns,
        )
        failed_bundle_commons: set[Path] = set()
        reclaim_candidates = _select_reclaim_candidates(
            items,
            existing_checkout_by_id=existing_checkout_by_id,
            git_common_by_id=git_common_by_id,
            workspaces_root=workspaces_root,
            mature_protected=mature_protected,
            retired_protected=retired_protected,
            already_snapshotted_ids=already_snapshotted_ids,
        )
        reclaim_paths = [resolved for _, resolved, _ in reclaim_candidates]
        durable_git_common = {
            eid: common_dir
            for eid, common_dir in git_common_by_id.items()
            if not any(
                same_directory(common_dir, target) or inside_directory(common_dir, target)
                for target in reclaim_paths
            )
        }
        has_non_baseline_git = any(eid != BASELINE_ID for eid in git_common_by_id)
        if durable_git_common and has_non_baseline_git:
            active_ns = ensure_session_snapshot_namespace(pool)
            cache = load_snapshot_cache(session_root)
            unsnapshotted = [
                it
                for it in items
                if it.exploration_id is not None
                and it.status in SETTLED_EXPLORATION_STATUSES
                and not it.cleanup_pending
                and it.exploration_id not in committed_refs
            ]
            newly_committed, snap_dirty = snapshot_git_lineage_nodes(
                session_root,
                unsnapshotted,
                items_by_id=items_by_id,
                existing_checkout_by_id=existing_checkout_by_id,
                durable_git_common_by_id=durable_git_common,
                existing_refs_by_common=existing_refs_by_common,
                session_namespace=active_ns,
                cache=cache,
            )
            for eid, (common_dir, node_ref, sha, _, _) in newly_committed.items():
                committed_refs[eid] = (common_dir, node_ref, sha)
            external_commons = {
                common_dir
                for common_dir in durable_git_common.values()
                if not inside_directory(common_dir, session_root)
            }
            failed_bundle_commons, bundle_dirty = sync_external_lineage_bundles(
                session_root,
                external_common_dirs=external_commons,
                session_namespace=active_ns,
                cache=cache,
            )
            if snap_dirty or bundle_dirty:
                save_snapshot_cache(session_root, cache)
            session_ns = active_ns

        # Stage 2: Re-check live protections under clone guard and reclaim verified checkouts.
        reclaimed: list[str] = []
        removed_ids: set[str] = set()
        current_bundles = iter_session_lineage_bundles(session_root)
        for group_items, resolved, is_mature_target in reclaim_candidates:
            group_ids = {m.exploration_id for m in group_items if m.exploration_id is not None}
            primary_id = group_items[0].exploration_id
            assert primary_id is not None
            if has_nested_git_marker(resolved):
                continue
            if (resolved / ".git").is_dir() and (
                any(
                    other_id not in group_ids
                    and other_id not in removed_ids
                    and (
                        same_directory(other_common, resolved)
                        or inside_directory(other_common, resolved)
                    )
                    for other_id, other_common in git_common_by_id.items()
                )
                or standalone_repo_holds_surviving_refs(
                    resolved,
                    owner_item_id=primary_id,
                    items_by_id=items_by_id,
                    existing_checkout_by_id=existing_checkout_by_id,
                    session_namespace=session_ns,
                    bundle_paths=current_bundles,
                )
            ):
                continue

            snap = committed_refs.get(primary_id)
            if is_mature_target:
                if snap is None:
                    continue
                common_dir, node_ref, snap_sha = snap
                if (
                    same_directory(common_dir, resolved)
                    or inside_directory(common_dir, resolved)
                    or resolve_git_ref_commit(common_dir, node_ref) != snap_sha
                    or common_dir in failed_bundle_commons
                ):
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
                if snap is not None and not (resolved / ".git").is_dir():
                    pruned_common_dirs.add(snap[0])
                elif (resolved / ".git").is_file() and (
                    target_common := resolve_git_common_dir(resolved)
                ) is not None:
                    pruned_common_dirs.add(target_common)
                if _atomically_remove_directory(resolved):
                    reclaimed.append(primary_id)
                    removed_ids.update(group_ids)
                    for gid in group_ids:
                        existing_checkout_by_id.pop(gid, None)

        _prune_repositories(pruned_common_dirs, shared_cache=shared_cache)
        return reclaimed


def _reclaim_session_git_store_workspaces(
    pool: ExplorationPool,
    store: SessionGitStore,
    workspaces_root: Path,
    *,
    protected_parent_ids: Collection[str],
    protected_ids_provider: Callable[[], Collection[str]] | None,
    recent_mature_retention: int,
) -> list[str]:
    """Commit settled nodes into `SessionGitStore` and remove unprotected worktrees cleanly."""
    with acquire_session_lineage_lock(pool.workspace.resolve()):
        _sweep_orphaned_temp_dirs(workspaces_root)
        items = pool.list()
        if not items:
            return []

        existing_checkout_by_id: dict[str, Path] = {}
        for item in items:
            if item.exploration_id and item.code_workspace_path:
                raw_path = Path(item.code_workspace_path)
                if not raw_path.is_symlink() and raw_path.is_dir():
                    existing_checkout_by_id[item.exploration_id] = raw_path.resolve()

        committed_refs = store.list_node_refs()
        items_by_id = {it.exploration_id: it for it in items if it.exploration_id is not None}
        for item in sort_items_topologically(items, items_by_id):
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
                sha = store.commit_node_ref(
                    ws_dir,
                    store.node_ref(eid),
                    parent_refs=session_store_parent_refs(store, item),
                    message=f"ForeRSI node #{eid}: {item.name or 'snapshot'}",
                )
                committed_refs[eid] = sha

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
            for it in (
                non_base_mature[-recent_mature_retention:] if recent_mature_retention > 0 else ()
            )
            if it.exploration_id is not None
        }
        base_protected = protected_live | {BASELINE_ID} | leader_ids | active_referenced
        mature_protected = base_protected | recent_mature_ids
        retired_protected = set(base_protected)

        reclaim_candidates = _select_reclaim_candidates(
            items,
            existing_checkout_by_id=existing_checkout_by_id,
            git_common_by_id={eid: store.repo_dir for eid in committed_refs},
            workspaces_root=workspaces_root,
            mature_protected=mature_protected,
            retired_protected=retired_protected,
            already_snapshotted_ids=set(committed_refs),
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
                    recent_mature_retention=recent_mature_retention,
                ):
                    continue
                store.remove_worktree(resolved)
                if not resolved.exists():
                    reclaimed.append(primary_id)
        return reclaimed


# ------------------------------------------------------------------
# Internal protection, cloning-guard, and cleanup helpers
# ------------------------------------------------------------------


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


def _compute_protected_ids(
    items: Sequence[ExplorationItem],
    *,
    items_by_id: Mapping[str, ExplorationItem],
    existing_checkout_by_id: Mapping[str, Path],
    git_common_by_id: Mapping[str, Path],
    workspaces_root: Path,
    protected_ids: set[str],
    leader_ids: set[str],
    recent_mature_retention: int,
    session_namespace: str | None,
    bundle_paths: Sequence[Path],
) -> tuple[set[str], set[str]]:
    active_referenced: set[str] = set()
    for item in items:
        eid = item.exploration_id
        if item.status in ACTIVE_EXPLORATION_STATUSES or (eid is not None and eid in protected_ids):
            active_referenced.update(item.parent_exploration_ids)
            if item.provisioned_from_parent_id:
                active_referenced.add(item.provisioned_from_parent_id)

    non_baseline_mature = [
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
        for it in (
            non_baseline_mature[-recent_mature_retention:] if recent_mature_retention > 0 else ()
        )
        if it.exploration_id is not None
    }
    base_protected = protected_ids | {BASELINE_ID} | leader_ids | active_referenced
    mature_protected = base_protected | recent_mature_ids
    retired_protected = set(base_protected)

    for item in items:
        eid = item.exploration_id
        if (
            item.status in ("mature", "reference")
            and eid in existing_checkout_by_id
            and eid not in git_common_by_id
        ):
            retired_protected.update(item.parent_exploration_ids)
            if item.provisioned_from_parent_id:
                retired_protected.add(item.provisioned_from_parent_id)
        if (
            eid is None
            or item.status not in ("retired", "rejected")
            or eid not in existing_checkout_by_id
        ):
            continue
        resolved = existing_checkout_by_id[eid]
        if (item.reused_from and eid not in git_common_by_id) or (
            (resolved / ".git").is_dir()
            and standalone_repo_holds_surviving_refs(
                resolved,
                owner_item_id=eid,
                items_by_id=items_by_id,
                existing_checkout_by_id=existing_checkout_by_id,
                session_namespace=session_namespace,
                bundle_paths=bundle_paths,
            )
        ):
            retired_protected.add(eid)
    return mature_protected, retired_protected


def _collect_verified_existing_refs(
    items: Sequence[ExplorationItem],
    *,
    git_common_by_id: Mapping[str, Path],
    existing_refs_by_common: Mapping[Path, dict[str, str]],
    session_namespace: str | None,
) -> dict[str, tuple[Path, str, str]]:
    if session_namespace is None:
        return {}
    verified: dict[str, tuple[Path, str, str]] = {}
    for item in items:
        eid = item.exploration_id
        if eid is None or item.cleanup_pending or item.status not in SETTLED_EXPLORATION_STATUSES:
            continue
        preferred = git_common_by_id.get(eid)
        commons = (
            [preferred, *(c for c in existing_refs_by_common if c != preferred)]
            if preferred is not None and preferred in existing_refs_by_common
            else list(existing_refs_by_common)
        )
        for common_dir in commons:
            sha = existing_refs_by_common[common_dir].get(eid)
            if sha is None:
                continue
            with suppress(ValueError):
                node_ref = node_snapshot_ref_name(eid, namespace=session_namespace)
                if resolve_git_ref_commit(common_dir, node_ref) == sha:
                    verified[eid] = (common_dir, node_ref, sha)
                    break
    return verified


def _select_reclaim_candidates(
    items: Sequence[ExplorationItem],
    *,
    existing_checkout_by_id: Mapping[str, Path],
    git_common_by_id: Mapping[str, Path],
    workspaces_root: Path,
    mature_protected: set[str],
    retired_protected: set[str],
    already_snapshotted_ids: Collection[str],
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
            item.status == "mature"
            and eid not in mature_protected
            and (eid in git_common_by_id or eid in already_snapshotted_ids)
        ):
            candidate_ids.add(eid)

    live_paths: list[Path] = []
    for item in items:
        if not item.code_workspace_path or item.exploration_id in candidate_ids:
            continue
        eid = item.exploration_id
        if (
            eid in retired_protected
            or eid in mature_protected
            or item.cleanup_pending
            or item.status not in ("retired", "rejected")
        ):
            live_paths.append(Path(item.code_workspace_path).resolve())
            if eid is not None and eid in git_common_by_id:
                live_paths.append(git_common_by_id[eid])

    grouped: dict[Path, list[ExplorationItem]] = {}
    for item in items:
        eid = item.exploration_id
        if eid is None or eid not in candidate_ids:
            continue
        resolved = existing_checkout_by_id[eid]
        if any(
            same_directory(resolved, lp)
            or inside_directory(lp, resolved)
            or inside_directory(resolved, lp)
            for lp in live_paths
        ):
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


def _atomically_remove_directory(resolved: Path) -> bool:
    if not resolved.exists():
        return True
    trash_path = resolved.with_name(f".{resolved.name}.reclaim-trash-{uuid4().hex[:8]}")
    try:
        replace_path(resolved, trash_path)
    except OSError as error:
        logger.debug("Deferring reclamation of {} (atomic move-aside failed: {})", resolved, error)
        return False
    remove_directory_tree(trash_path, ignore_errors=True)
    return not resolved.exists()


def _sweep_orphaned_temp_dirs(workspaces_root: Path) -> set[Path]:
    """Remove crashed `.reclaim-trash-*` or unowned `.select-slot-*` temp dirs."""
    affected_commons: set[Path] = set()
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
                affected_commons.add(common_dir)
                continue
            remove_directory_tree(resolved, ignore_errors=True)
    return affected_commons


def _prune_repositories(
    common_dirs: Collection[Path],
    *,
    shared_cache: SharedCache | None = None,
) -> None:
    if not common_dirs:
        return
    for common_dir in dict.fromkeys(path.resolve() for path in common_dirs):
        prune_git_common_dir(common_dir)
    if shared_cache is not None:
        shared_cache.prune_worktrees()
