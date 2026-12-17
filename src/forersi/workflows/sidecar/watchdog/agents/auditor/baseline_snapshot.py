# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Crash-safe pre-review file and workspace snapshotting and atomic rollback for `AuditorAgent`.

Persists the pre-review baseline under `<sidecar>/runtime/workflow/pending_audit_baseline/` so
direct file modifications across `<target_session>/{knowledge_base,shared,workspaces}` and
`<target_session>/runtime/.workflow-switch` (plus unleased external workspaces) survive transient
retries, model-quota failovers, and session pause/resume without losing change attribution or
rollback fidelity:

    `ensure_pending_watchdog_baseline` (at review `#N` start)
        +-- matching `manifest.json` exists --> reload persisted baseline without overwriting
        +-- fresh review `#N`               --> stream `file_digest` + stage `backups/<sha256>`
                                                + record unleased Git workspace `HEAD` & dirty files
    `advance_baseline_before_settlement` (once on first Step-5 entry when concurrent workers ran)
        --> fold non-`Auditor` teammate writes into baseline & lock `settlement_entered=True`
    `detect_changed_target_mutable_files`
        --> compare `knowledge_base/`, `shared/`, `.workflow-switch`, & unleased `workspaces/`
            (attributing concurrent `shared/`/`knowledge_base/` changes only via write/edit/shell
             tool calls in `Auditor`'s full appended transcript, never read-only citations)
    `Checker` `approved=False` or interrupted turn (`rollback_unapproved_watchdog_edits`)
        --> reset committed Git `HEAD` drift -> restore `backups/<sha256>` / `git show <head>:<rel>`
            or unlink newly created files and directories atomically
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass, field, replace
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING

import psutil

from forersi.config import WorkflowConfig
from forersi.utils.paths import (
    remove_directory_tree,
    replace_path,
    write_private_bytes,
    write_private_text,
)
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS, process_create_time
from forersi.workflow_runtimes.base_agent import AgentState
from forersi.workflow_runtimes.exploration_pool import (
    ACTIVE_EXPLORATION_STATUSES,
    ExplorationPool,
)
from forersi.workflow_runtimes.knowledge_base import (
    IGNORED_KNOWLEDGE_ASSET_NAMES,
    KNOWLEDGE_BASE_DIR_NAME,
)
from forersi.workflow_runtimes.session_monitor import capture_session_snapshot
from forersi.workflow_runtimes.task_pool_workflow import (
    BaseCoordinatorAgent,
    read_operator_intent_revision,
)
from forersi.workflow_runtimes.workspace_provisioning import is_ignored_fingerprint_rel_path

from ...checkpoint import load_watchdog_checkpoint, save_watchdog_checkpoint
from .write_attribution import (
    capture_auditor_transcript_offsets,
    collect_auditor_write_tool_payloads,
    discover_saved_auditor_transcript_files,
    path_referenced_in_write_payloads,
)

if TYPE_CHECKING:
    from ...workflow import SidecarWatchdogWorkflow
    from .agent import AuditorAgent

__all__ = [
    "TargetMutableSnapshot",
    "advance_baseline_before_settlement",
    "clear_pending_watchdog_baseline",
    "clear_watchdog_audit_active_marker",
    "detect_changed_target_mutable_files",
    "ensure_pending_watchdog_baseline",
    "normalize_rollback_path",
    "reconcile_watchdog_audit_marker",
    "rollback_orphaned_watchdog_baseline",
    "rollback_unapproved_watchdog_edits",
    "rollback_uncommitted_watchdog_mutations",
    "write_watchdog_audit_active_marker",
]

PENDING_BASELINE_DIR_NAME = "pending_audit_baseline"
BASELINE_MANIFEST_FILENAME = "manifest.json"
BASELINE_BACKUPS_DIR_NAME = "backups"
SYMLINK_DIGEST_PREFIX = "symlink:"
WATCHDOG_AUDIT_ACTIVE_FILENAME = ".watchdog-audit-active"


@dataclass(frozen=True, slots=True)
class TargetMutableSnapshot:
    """Crash-safe pre-edit baseline across `<target_session>/{knowledge_base,shared,workspaces}` and `.workflow-switch`."""

    target_directory: str = ""
    review_number: int = 0
    backup_directory: str = ""
    digests: dict[str, str] = field(default_factory=dict)
    git_workspaces: dict[str, str] = field(default_factory=dict)
    non_git_workspaces: tuple[str, ...] = ()
    deleted_git_paths: tuple[str, ...] = ()
    has_workflow_context: bool = False
    settlement_entered: bool = False
    parent_steering_revision: int = 0
    workers_active_at_snapshot: bool = False
    pool_signature: tuple[tuple[object, ...], ...] = ()
    auditor_transcript_offsets: dict[str, int] = field(default_factory=dict)


def ensure_pending_watchdog_baseline(
    target_dir: Path,
    *,
    review_number: int,
    workflow: SidecarWatchdogWorkflow,
    auditor: AuditorAgent | None = None,
) -> TargetMutableSnapshot:
    """Load an existing persisted baseline for `(review_number, target_dir)` or capture a fresh one."""
    resolved_target = target_dir.expanduser().resolve()
    baseline_root = pending_baseline_directory(workflow.session_directory)
    existing = load_persisted_baseline(
        baseline_root,
        target_dir=resolved_target,
        sidecar_session_dir=workflow.session_directory,
    )
    if (
        existing is not None
        and existing.review_number == review_number
        and existing.target_directory == str(resolved_target)
    ):
        return existing

    remove_directory_tree(baseline_root, ignore_errors=True)
    backups_dir = baseline_root / BASELINE_BACKUPS_DIR_NAME
    backups_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    captured = snapshot_target_mutable_files(
        resolved_target,
        workflow=workflow,
        auditor=auditor,
        review_number=review_number,
        backup_directory=backups_dir,
    )
    save_persisted_baseline(
        baseline_root,
        captured,
        sidecar_session_dir=workflow.session_directory,
    )
    return captured


def advance_baseline_before_settlement(
    baseline_snapshot: TargetMutableSnapshot,
    target_dir: Path,
    *,
    workflow: SidecarWatchdogWorkflow,
    auditor: AuditorAgent,
) -> TargetMutableSnapshot:
    """Fold concurrent non-`Auditor` teammate writes from Steps 1-4 once, then lock `settlement_entered`.

    Settlement lock flow:
        already `settlement_entered` --> return unchanged
        no concurrent worker activity --> register new transcript paths at offset 0 -> lock & save
        concurrent workers active
            --> fresh snapshot + `collect_auditor_write_tool_payloads`
            --> keep baseline digest for `Auditor`-owned paths (`.workflow-switch`, settled
                workspaces, unchanged-steering `operator_intent.md`, write-tool matches)
            --> fold non-`Auditor` teammate changes into `merged_digests`
            --> register newly created `Auditor` transcripts at offset 0 -> save `manifest.json`
    """
    if baseline_snapshot.settlement_entered:
        return baseline_snapshot

    resolved_target = target_dir.expanduser().resolve()
    baseline_root = pending_baseline_directory(workflow.session_directory)
    updated_offsets = dict(baseline_snapshot.auditor_transcript_offsets)
    for transcript_path in capture_auditor_transcript_offsets(auditor):
        updated_offsets.setdefault(transcript_path, 0)
    current_intent_revision = read_operator_intent_revision(resolved_target)
    concurrent_activity = (
        baseline_snapshot.workers_active_at_snapshot
        or has_running_target_workers(workflow, resolved_target)
        or current_target_pool_signature(workflow, resolved_target)
        != baseline_snapshot.pool_signature
        or current_intent_revision != baseline_snapshot.parent_steering_revision
    )
    if not concurrent_activity:
        locked = replace(
            baseline_snapshot,
            digests=dict(baseline_snapshot.digests),
            git_workspaces=dict(baseline_snapshot.git_workspaces),
            settlement_entered=True,
            auditor_transcript_offsets=updated_offsets,
        )
        save_persisted_baseline(
            baseline_root,
            locked,
            sidecar_session_dir=workflow.session_directory,
        )
        return locked

    backups_dir = (
        Path(baseline_snapshot.backup_directory)
        if baseline_snapshot.backup_directory
        else baseline_root / BASELINE_BACKUPS_DIR_NAME
    )
    fresh = snapshot_target_mutable_files(
        resolved_target,
        workflow=workflow,
        auditor=auditor,
        review_number=baseline_snapshot.review_number,
        backup_directory=backups_dir,
    )
    write_payloads, _ = collect_auditor_write_tool_payloads(
        auditor,
        updated_offsets,
        sidecar_session_dir=workflow.session_directory,
    )
    switch_path = str(
        normalize_rollback_path(
            resolved_target / WorkflowConfig.RUNTIME_DIR_NAME / ".workflow-switch"
        )
    )
    intent_path = str(normalize_rollback_path(resolved_target / "shared" / "operator_intent.md"))
    steering_unchanged = (
        fresh.parent_steering_revision == baseline_snapshot.parent_steering_revision
    )
    reclaimed_non_git_roots = collect_reclaimed_retired_workspace_roots(
        resolved_target,
        workflow=workflow,
        non_git_workspaces=baseline_snapshot.non_git_workspaces,
    )
    _, live_active_item_ids = collect_active_item_ids(resolved_target, workflow=workflow)
    settled_workspace_roots = tuple(
        workspace_root
        for raw_root in (
            *baseline_snapshot.git_workspaces,
            *(
                raw_non_git
                for raw_non_git in baseline_snapshot.non_git_workspaces
                if Path(raw_non_git).resolve() not in reclaimed_non_git_roots
            ),
        )
        if (workspace_root := Path(raw_root).resolve()).is_relative_to(resolved_target)
        and workspace_root.name.split("-", 1)[0] not in live_active_item_ids
    )

    merged_digests = dict(baseline_snapshot.digests)
    for path in sorted(set(baseline_snapshot.digests) | set(fresh.digests)):
        if baseline_snapshot.digests.get(path) == fresh.digests.get(path):
            continue
        in_settled_workspace = any(
            Path(path).is_relative_to(workspace_root) for workspace_root in settled_workspace_roots
        )
        auditor_owned = (
            path == switch_path
            or (path == intent_path and steering_unchanged)
            or in_settled_workspace
            or path_referenced_in_write_payloads(path, resolved_target, write_payloads)
        )
        if auditor_owned:
            continue
        if path in fresh.digests:
            merged_digests[path] = fresh.digests[path]
        else:
            merged_digests.pop(path, None)

    existing_git_roots = tuple(
        Path(raw_root).resolve() for raw_root in baseline_snapshot.git_workspaces
    )
    new_workspace_deleted_git_paths = tuple(
        path
        for path in fresh.deleted_git_paths
        if not any(Path(path).is_relative_to(git_root) for git_root in existing_git_roots)
    )
    surviving_non_git_workspaces = tuple(
        raw_non_git
        for raw_non_git in baseline_snapshot.non_git_workspaces
        if Path(raw_non_git).resolve() not in reclaimed_non_git_roots
    )
    advanced = TargetMutableSnapshot(
        target_directory=str(resolved_target),
        review_number=baseline_snapshot.review_number,
        backup_directory=str(backups_dir),
        digests=merged_digests,
        git_workspaces={**fresh.git_workspaces, **baseline_snapshot.git_workspaces},
        non_git_workspaces=tuple(
            dict.fromkeys((*surviving_non_git_workspaces, *fresh.non_git_workspaces))
        ),
        deleted_git_paths=tuple(
            dict.fromkeys((*baseline_snapshot.deleted_git_paths, *new_workspace_deleted_git_paths))
        ),
        has_workflow_context=True,
        settlement_entered=True,
        parent_steering_revision=fresh.parent_steering_revision,
        workers_active_at_snapshot=True,
        pool_signature=fresh.pool_signature,
        auditor_transcript_offsets=updated_offsets,
    )
    save_persisted_baseline(
        baseline_root,
        advanced,
        sidecar_session_dir=workflow.session_directory,
    )
    return advanced


def detect_changed_target_mutable_files(
    baseline_snapshot: TargetMutableSnapshot | None,
    target_dir: Path,
    *,
    workflow: SidecarWatchdogWorkflow | None = None,
    auditor: AuditorAgent | None = None,
    sidecar_session_dir: Path | None = None,
) -> list[str]:
    """Return sorted `Auditor`-attributable file changes across `<target_dir>` and unleased workspaces.

    Attribution flow:
        diff session digests + Git workspace dirty/HEAD deltas --> `raw_candidates`
            +-- empty --> return `[]`
            +-- no concurrent workers --> attribute every candidate
            +-- concurrent workers active
                --> scan live, offset-recorded, and saved `<sidecar>` `auditors/*` transcripts
                +-- orphan recovery (`auditor=None`) with zero readable transcripts --> fail closed
                +-- readable transcript(s) present
                    --> attribute `.workflow-switch`, settled workspaces, unchanged-steering
                        `operator_intent.md`, and write/edit/mutating-shell payload matches
    """
    if baseline_snapshot is None:
        return []
    resolved_target = target_dir.expanduser().resolve()
    effective_sidecar_dir = (
        sidecar_session_dir.expanduser().resolve()
        if sidecar_session_dir is not None
        else (workflow.session_directory.resolve() if workflow is not None else None)
    )
    if effective_sidecar_dir is None and baseline_snapshot.backup_directory:
        backup_path = Path(baseline_snapshot.backup_directory).expanduser().resolve()
        if (
            backup_path.name == BASELINE_BACKUPS_DIR_NAME
            and backup_path.parent.name == PENDING_BASELINE_DIR_NAME
            and backup_path.parent.parent.name == WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
            and backup_path.parent.parent.parent.name == WorkflowConfig.RUNTIME_DIR_NAME
        ):
            effective_sidecar_dir = backup_path.parent.parent.parent.parent
    reclaimed_non_git_roots = collect_reclaimed_retired_workspace_roots(
        resolved_target,
        workflow=workflow,
        non_git_workspaces=baseline_snapshot.non_git_workspaces,
    )
    current_digests = collect_current_session_digests(
        resolved_target,
        non_git_workspaces=baseline_snapshot.non_git_workspaces,
    )
    excluded_digest_roots = (
        *(Path(git_root).resolve() for git_root in baseline_snapshot.git_workspaces),
        *reclaimed_non_git_roots,
    )
    baseline_session_keys = {
        key
        for key in baseline_snapshot.digests
        if not any(Path(key).is_relative_to(excluded_root) for excluded_root in excluded_digest_roots)
    }
    raw_candidates: set[str] = {
        path
        for path in (baseline_session_keys | set(current_digests))
        if baseline_snapshot.digests.get(path) != current_digests.get(path)
    }
    raw_candidates.update(detect_git_workspace_changes(baseline_snapshot))
    if not raw_candidates:
        return []

    current_offsets = capture_auditor_transcript_offsets(auditor)
    saved_transcripts = (
        discover_saved_auditor_transcript_files(effective_sidecar_dir)
        if effective_sidecar_dir is not None
        else ()
    )
    has_live_transcript = bool(
        current_offsets or baseline_snapshot.auditor_transcript_offsets or saved_transcripts
    )
    current_pool = current_target_pool_signature(workflow, resolved_target)
    pool_advanced = (
        baseline_snapshot.has_workflow_context
        and has_live_transcript
        and current_pool != baseline_snapshot.pool_signature
    )
    concurrent_workers_active = baseline_snapshot.workers_active_at_snapshot or (
        baseline_snapshot.has_workflow_context
        and has_live_transcript
        and (
            has_running_target_workers(workflow, resolved_target, allow_snapshot_probe=True)
            or pool_advanced
        )
    )
    current_intent_revision = read_operator_intent_revision(resolved_target)
    steering_changed = current_intent_revision != baseline_snapshot.parent_steering_revision
    _, live_active_item_ids = collect_active_item_ids(resolved_target, workflow=workflow)
    has_external_workspace_candidates = any(
        not Path(path).is_relative_to(resolved_target) for path in raw_candidates
    )
    write_payloads: tuple[str, ...] = ()
    has_readable_transcript = False
    if concurrent_workers_active or steering_changed or has_external_workspace_candidates:
        write_payloads, has_readable_transcript = collect_auditor_write_tool_payloads(
            auditor,
            baseline_snapshot.auditor_transcript_offsets,
            sidecar_session_dir=effective_sidecar_dir,
        )
    fail_closed_orphan = (
        auditor is None and concurrent_workers_active and not has_readable_transcript
    )
    switch_path = str(
        normalize_rollback_path(
            resolved_target / WorkflowConfig.RUNTIME_DIR_NAME / ".workflow-switch"
        )
    )
    intent_path = str(normalize_rollback_path(resolved_target / "shared" / "operator_intent.md"))
    settled_workspace_roots = tuple(
        workspace_root
        for raw_root in (
            *baseline_snapshot.git_workspaces,
            *baseline_snapshot.non_git_workspaces,
        )
        if (workspace_root := Path(raw_root).resolve()).is_relative_to(resolved_target)
        and workspace_root.name.split("-", 1)[0] not in live_active_item_ids
    )

    attributed: list[str] = []
    for path in sorted(raw_candidates):
        if path == intent_path and steering_changed:
            if path_referenced_in_write_payloads(path, resolved_target, write_payloads):
                attributed.append(path)
            continue
        if (
            not Path(path).is_relative_to(resolved_target)
            and baseline_snapshot.has_workflow_context
            and has_readable_transcript
        ):
            if path_referenced_in_write_payloads(path, resolved_target, write_payloads):
                attributed.append(path)
            continue
        in_settled_workspace = any(
            Path(path).is_relative_to(workspace_root) for workspace_root in settled_workspace_roots
        )
        if (
            path == switch_path
            or (path == intent_path and not steering_changed)
            or in_settled_workspace
            or not concurrent_workers_active
            or fail_closed_orphan
            or path_referenced_in_write_payloads(path, resolved_target, write_payloads)
        ):
            attributed.append(path)
    return attributed


def rollback_unapproved_watchdog_edits(
    baseline_snapshot: TargetMutableSnapshot | None,
    modified_paths: Sequence[str],
    target_dir: Path,
    *,
    allowed_concurrent_paths: Sequence[str] | None = None,
) -> list[str]:
    """Restore unapproved `modified_paths` (files, symlinks, or directories) across allowed Watchdog scopes.

    Rollback flow:
        expand in-scope files/symlinks/directories without dereferencing leaf symlinks
            --> reset Git `HEAD` drift or path-scoped `.git/index` entries
            --> per path:
                +-- inside snapshotted Git workspace --> `rollback_git_workspace_path`
                +-- inside `knowledge_base/`, `shared/`, `.workflow-switch`, or non-Git workspace
                    --> `rollback_session_scope_path` (restore blob/symlink or unlink & prune)
            --> prune genuinely empty non-protected directories deepest-first via `rmdir`
    """
    if baseline_snapshot is None or not modified_paths:
        return []
    resolved_target = target_dir.expanduser().resolve()
    backups_dir = (
        Path(baseline_snapshot.backup_directory).resolve()
        if baseline_snapshot.backup_directory
        else None
    )
    knowledge_base_root = (resolved_target / KNOWLEDGE_BASE_DIR_NAME).resolve()
    shared_root = (resolved_target / "shared").resolve()
    workspaces_root = (resolved_target / WorkflowConfig.WORKSPACES_DIR_NAME).resolve()
    excluded_messages_dir = (shared_root / "messages").resolve()
    excluded_workgroups_dir = (shared_root / "workgroups").resolve()
    switch_file = normalize_rollback_path(
        resolved_target / WorkflowConfig.RUNTIME_DIR_NAME / ".workflow-switch"
    )
    git_roots = {
        Path(raw_root).resolve(): head_commit
        for raw_root, head_commit in baseline_snapshot.git_workspaces.items()
    }
    non_git_roots = tuple(
        Path(raw_root).resolve() for raw_root in baseline_snapshot.non_git_workspaces
    )
    deleted_git_set = set(baseline_snapshot.deleted_git_paths)
    protected_roots = {
        knowledge_base_root,
        (knowledge_base_root / "knowledge").resolve(),
        (knowledge_base_root / "meta-knowledge").resolve(),
        shared_root,
        workspaces_root,
        *git_roots,
        *non_git_roots,
    }

    expanded_paths, empty_directories_to_prune = expand_rollback_targets(
        modified_paths,
        resolved_target=resolved_target,
        baseline_snapshot=baseline_snapshot,
        knowledge_base_root=knowledge_base_root,
        shared_root=shared_root,
        excluded_messages_dir=excluded_messages_dir,
        excluded_workgroups_dir=excluded_workgroups_dir,
        git_roots=git_roots,
        non_git_roots=non_git_roots,
        deleted_git_set=deleted_git_set,
        protected_roots=protected_roots,
        allowed_concurrent_paths=allowed_concurrent_paths,
    )
    reset_git_roots = reset_affected_git_workspaces(expanded_paths, git_roots)

    rolled_back: list[str] = [str(git_root) for git_root in reset_git_roots]
    seen_paths: set[str] = set()
    for resolved in expanded_paths:
        key = str(resolved)
        if key in seen_paths:
            continue
        seen_paths.add(key)

        matching_git_root = next(
            (
                git_root
                for git_root in git_roots
                if resolved != git_root and resolved.is_relative_to(git_root)
            ),
            None,
        )
        if matching_git_root is not None:
            if rollback_git_workspace_path(
                resolved,
                workspace_root=matching_git_root,
                head_commit=git_roots[matching_git_root],
                baseline_snapshot=baseline_snapshot,
                backups_dir=backups_dir,
                was_pre_deleted=key in deleted_git_set,
            ):
                rolled_back.append(key)
            continue

        if rollback_session_scope_path(
            resolved,
            baseline_snapshot=baseline_snapshot,
            backups_dir=backups_dir,
            switch_file=switch_file,
            knowledge_base_root=knowledge_base_root,
            shared_root=shared_root,
            workspaces_root=workspaces_root,
            excluded_messages_dir=excluded_messages_dir,
            excluded_workgroups_dir=excluded_workgroups_dir,
            non_git_roots=non_git_roots,
        ):
            rolled_back.append(key)

    for candidate_dir in sorted(
        empty_directories_to_prune, key=lambda path: len(path.parts), reverse=True
    ):
        if (
            candidate_dir not in protected_roots
            and candidate_dir.is_dir()
            and not candidate_dir.is_symlink()
            and not any(candidate_dir.iterdir())
        ):
            with suppress(OSError):
                candidate_dir.rmdir()
                dir_key = str(candidate_dir)
                if dir_key not in rolled_back:
                    rolled_back.append(dir_key)
    return rolled_back


def rollback_uncommitted_watchdog_mutations(
    workflow: SidecarWatchdogWorkflow,
    target_dir: Path,
    *,
    auditor: AuditorAgent | None = None,
) -> list[str]:
    """Roll back uncommitted `Auditor` edits when a review cycle aborts before settlement."""
    baseline = load_persisted_baseline(
        pending_baseline_directory(workflow.session_directory),
        target_dir=target_dir,
        sidecar_session_dir=workflow.session_directory,
    )
    if baseline is None and auditor is not None:
        baseline = auditor.pre_turn_mutable_snapshot
    if baseline is None:
        return []
    changed_paths = detect_changed_target_mutable_files(
        baseline,
        target_dir,
        workflow=workflow,
        auditor=auditor,
        sidecar_session_dir=workflow.session_directory,
    )
    rolled_back = rollback_unapproved_watchdog_edits(baseline, changed_paths, target_dir)
    clear_pending_watchdog_baseline(workflow.session_directory)
    if auditor is not None:
        auditor.clear_turn_mutable_snapshot()
    return rolled_back


def rollback_orphaned_watchdog_baseline(
    sidecar_session_dir: Path,
    target_dir: Path | None = None,
    *,
    workflow: SidecarWatchdogWorkflow | None = None,
) -> list[str]:
    """Roll back any crash-orphaned `pending_audit_baseline` left on disk by an interrupted Watchdog.

    Crash-recovery flow:
        load `<sidecar>/runtime/workflow/pending_audit_baseline/manifest.json`
            +-- missing or target absent --> clear baseline dir -> return `[]`
            +-- present --> `detect_changed_target_mutable_files(..., sidecar_session_dir=<sidecar>)`
                            --> `rollback_unapproved_watchdog_edits` -> clear baseline dir
                            --> persist `orphan_notice` into `<sidecar>` checkpoint `pending_feedback`
    """
    resolved_sidecar = sidecar_session_dir.expanduser().resolve()
    baseline_root = pending_baseline_directory(resolved_sidecar)
    baseline = load_persisted_baseline(
        baseline_root,
        target_dir=target_dir,
        sidecar_session_dir=resolved_sidecar,
    )
    if baseline is None:
        return []
    effective_target_raw = target_dir if target_dir is not None else Path(baseline.target_directory)
    if not str(effective_target_raw).strip():
        clear_pending_watchdog_baseline(resolved_sidecar)
        return []
    resolved_target = effective_target_raw.expanduser().resolve()
    if not resolved_target.is_dir():
        clear_pending_watchdog_baseline(resolved_sidecar)
        return []
    changed_paths = detect_changed_target_mutable_files(
        baseline,
        resolved_target,
        workflow=workflow,
        sidecar_session_dir=resolved_sidecar,
    )
    rolled_back = rollback_unapproved_watchdog_edits(baseline, changed_paths, resolved_target)
    clear_pending_watchdog_baseline(resolved_sidecar)
    if rolled_back:
        record_orphan_rollback_feedback(resolved_sidecar, rolled_back)
    return rolled_back


def clear_pending_watchdog_baseline(sidecar_session_dir: Path) -> None:
    """Delete `<sidecar_session>/runtime/workflow/pending_audit_baseline/` once an audit settles."""
    remove_directory_tree(pending_baseline_directory(sidecar_session_dir), ignore_errors=True)


def write_watchdog_audit_active_marker(
    target_dir: Path,
    *,
    sidecar_session_dir: Path,
) -> None:
    """Write `<target_dir>/runtime/.watchdog-audit-active` so live `.workflow-switch` awaits blind `Checker`."""
    resolved_target = target_dir.expanduser().resolve()
    runtime_dir = resolved_target / WorkflowConfig.RUNTIME_DIR_NAME
    marker_path = runtime_dir / WATCHDOG_AUDIT_ACTIVE_FILENAME
    current_pid = os.getpid()
    created_at: float | None = None
    with suppress(OSError, psutil.Error):
        created_at = process_create_time(psutil.Process(current_pid))
    payload: dict[str, object] = {
        "pid": current_pid,
        "target_session": str(resolved_target),
        "sidecar_session": str(sidecar_session_dir.expanduser().resolve()),
        "had_workflow_switch": (runtime_dir / ".workflow-switch").is_file(),
    }
    if created_at is not None:
        payload["process_created_at"] = created_at
    with suppress(OSError):
        write_private_text(
            marker_path,
            json.dumps(payload, ensure_ascii=False) + "\n",
        )


def clear_watchdog_audit_active_marker(target_dir: Path) -> None:
    """Remove `<target_dir>/runtime/.watchdog-audit-active` after an audit settles or rolls back."""
    marker_path = (
        target_dir.expanduser().resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WATCHDOG_AUDIT_ACTIVE_FILENAME
    )
    with suppress(OSError):
        marker_path.unlink(missing_ok=True)


def reconcile_watchdog_audit_marker(target_dir: Path) -> tuple[bool, Path | None]:
    """Check `<target_dir>/runtime/.watchdog-audit-active`, cleaning stale markers and unapproved `.workflow-switch`.

    Returns `(is_live, sidecar_session_dir)`. When the owning Watchdog PID has exited or the marker
    was copied from another session directory, removes the stale marker (and unlinks an unapproved
    `.workflow-switch` created during the crashed review).
    """
    resolved_target = target_dir.expanduser().resolve()
    runtime_dir = resolved_target / WorkflowConfig.RUNTIME_DIR_NAME
    marker_path = runtime_dir / WATCHDOG_AUDIT_ACTIVE_FILENAME
    if not marker_path.is_file():
        return False, None
    try:
        payload = json.loads(marker_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        with suppress(OSError):
            marker_path.unlink(missing_ok=True)
        return False, None
    if not isinstance(payload, dict):
        with suppress(OSError):
            marker_path.unlink(missing_ok=True)
        return False, None
    raw_recorded_target = payload.get("target_session")
    copied_from_other_target = False
    if isinstance(raw_recorded_target, str) and raw_recorded_target.strip():
        with suppress(OSError):
            copied_from_other_target = (
                Path(raw_recorded_target).expanduser().resolve() != resolved_target
            )
    raw_sidecar = payload.get("sidecar_session")
    sidecar_dir = (
        Path(raw_sidecar).expanduser().resolve()
        if isinstance(raw_sidecar, str) and raw_sidecar.strip() and not copied_from_other_target
        else None
    )
    if not copied_from_other_target:
        raw_pid = payload.get("pid")
        expected_created = payload.get("process_created_at")
        if isinstance(raw_pid, int) and raw_pid > 0 and psutil.pid_exists(raw_pid):
            try:
                live_process = psutil.Process(raw_pid)
                if live_process.status() != psutil.STATUS_ZOMBIE and (
                    not isinstance(expected_created, (int, float))
                    or abs(process_create_time(live_process) - float(expected_created)) <= 2.0
                ):
                    return True, sidecar_dir
            except psutil.AccessDenied:
                if not isinstance(expected_created, (int, float)):
                    return True, sidecar_dir
            except psutil.Error:
                pass
    if not copied_from_other_target and payload.get("had_workflow_switch") is False:
        with suppress(OSError):
            (runtime_dir / ".workflow-switch").unlink(missing_ok=True)
    with suppress(OSError):
        marker_path.unlink(missing_ok=True)
    return False, sidecar_dir


def normalize_rollback_path(path: Path) -> Path:
    """Resolve ancestor symlinks of `path` while preserving the leaf entry when `path` is a symlink."""
    expanded = path.expanduser()
    if expanded.is_symlink():
        return expanded.parent.resolve() / expanded.name
    return expanded.resolve()


def snapshot_target_mutable_files(
    target_dir: Path,
    *,
    workflow: SidecarWatchdogWorkflow | None = None,
    auditor: AuditorAgent | None = None,
    review_number: int = 0,
    backup_directory: Path | None = None,
) -> TargetMutableSnapshot:
    """Capture digests and full-file disk backups of `<target_dir>` mutable files and unleased workspaces."""
    resolved_target = target_dir.expanduser().resolve()
    effective_backups = backup_directory
    if effective_backups is None:
        base_runtime = (
            workflow.session_directory
            / WorkflowConfig.RUNTIME_DIR_NAME
            / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
            if workflow is not None
            else resolved_target / WorkflowConfig.RUNTIME_DIR_NAME
        )
        effective_backups = base_runtime / PENDING_BASELINE_DIR_NAME / BASELINE_BACKUPS_DIR_NAME
    effective_backups.mkdir(mode=0o700, parents=True, exist_ok=True)

    digests: dict[str, str] = {}
    excluded_messages_dir = (resolved_target / "shared" / "messages").resolve()
    excluded_workgroups_dir = (resolved_target / "shared" / "workgroups").resolve()

    for subtree_name in (KNOWLEDGE_BASE_DIR_NAME, "shared"):
        subtree = (resolved_target / subtree_name).resolve()
        if not subtree.is_dir():
            continue
        for entry in sorted(subtree.rglob("*")):
            if not (entry.is_symlink() or entry.is_file()):
                continue
            resolved_entry = normalize_rollback_path(entry)
            if (
                resolved_entry.is_relative_to(excluded_messages_dir)
                or resolved_entry.is_relative_to(excluded_workgroups_dir)
                or any(part in IGNORED_KNOWLEDGE_ASSET_NAMES for part in resolved_entry.parts)
                or resolved_entry.name.endswith(".pyc")
            ):
                continue
            if resolved_entry.is_symlink():
                digest = compute_entry_digest(resolved_entry)
            else:
                digest = backup_file_blob(resolved_entry, effective_backups)
            if digest is not None:
                digests[str(resolved_entry)] = digest

    switch_file = normalize_rollback_path(
        resolved_target / WorkflowConfig.RUNTIME_DIR_NAME / ".workflow-switch"
    )
    if switch_file.is_symlink():
        digest = compute_entry_digest(switch_file)
        if digest is not None:
            digests[str(switch_file)] = digest
    elif switch_file.is_file():
        digest = backup_file_blob(switch_file, effective_backups)
        if digest is not None:
            digests[str(switch_file)] = digest

    git_workspaces: dict[str, str] = {}
    non_git_workspaces: list[str] = []
    deleted_git_paths: set[str] = set()
    for workspace_dir in collect_unleased_target_workspaces(resolved_target, workflow=workflow):
        if (workspace_dir / ".git").exists():
            head_commit = snapshot_git_workspace_dirty_files(
                workspace_dir,
                backup_directory=effective_backups,
                digests=digests,
                deleted_git_paths=deleted_git_paths,
            )
            if head_commit is not None:
                git_workspaces[str(workspace_dir)] = head_commit
                continue
        non_git_workspaces.append(str(workspace_dir))
        snapshot_non_git_workspace_files(
            workspace_dir,
            backup_directory=effective_backups,
            digests=digests,
        )

    return TargetMutableSnapshot(
        target_directory=str(resolved_target),
        review_number=review_number,
        backup_directory=str(effective_backups.resolve()),
        digests=digests,
        git_workspaces=git_workspaces,
        non_git_workspaces=tuple(non_git_workspaces),
        deleted_git_paths=tuple(sorted(deleted_git_paths)),
        has_workflow_context=workflow is not None,
        settlement_entered=False,
        parent_steering_revision=read_operator_intent_revision(resolved_target),
        workers_active_at_snapshot=has_running_target_workers(workflow, resolved_target),
        pool_signature=current_target_pool_signature(workflow, resolved_target),
        auditor_transcript_offsets=capture_auditor_transcript_offsets(auditor),
    )


def pending_baseline_directory(sidecar_session_dir: Path) -> Path:
    """Return `<sidecar_session>/runtime/workflow/pending_audit_baseline`."""
    return (
        sidecar_session_dir.expanduser().resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / PENDING_BASELINE_DIR_NAME
    )


def load_persisted_baseline(
    baseline_root: Path,
    *,
    target_dir: Path | None = None,
    sidecar_session_dir: Path | None = None,
) -> TargetMutableSnapshot | None:
    """Load `TargetMutableSnapshot` from `<baseline_root>/manifest.json` and expand portable paths."""
    manifest_file = baseline_root / BASELINE_MANIFEST_FILENAME
    if not manifest_file.is_file():
        return None
    try:
        raw = json.loads(manifest_file.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return None
        resolved_sidecar = (
            sidecar_session_dir.expanduser().resolve()
            if sidecar_session_dir is not None
            else baseline_root.expanduser().resolve().parents[2]
        )
        raw_target = str(raw.get("target_directory") or "").strip()
        resolved_target: Path | None = None
        if target_dir is not None:
            resolved_target = target_dir.expanduser().resolve()
        elif resolved_sidecar.parent.name == WorkflowConfig.SUBWORKFLOWS_DIR_NAME:
            resolved_target = resolved_sidecar.parent.parent.resolve()
        elif raw_target:
            resolved_target = Path(raw_target).expanduser().resolve()

        relocated_target = bool(
            raw_target
            and resolved_target is not None
            and Path(raw_target).expanduser().resolve() != resolved_target
        )

        def keep_decoded_path(decoded_path: str) -> bool:
            if not relocated_target or resolved_target is None:
                return True
            try:
                return Path(decoded_path).is_relative_to(resolved_target)
            except OSError:
                return False

        raw_pool = raw.get("pool_signature") or ()
        pool_signature = tuple(tuple(row) for row in raw_pool if isinstance(row, (list, tuple)))
        decoded_digests = {
            decoded_key: str(value)
            for key, value in (raw.get("digests") or {}).items()
            if isinstance(key, str)
            and isinstance(value, str)
            and keep_decoded_path(
                decoded_key := decode_portable_baseline_path(str(key), resolved_target)
            )
        }
        decoded_git_workspaces = {
            decoded_key: str(value)
            for key, value in (raw.get("git_workspaces") or {}).items()
            if isinstance(key, str)
            and isinstance(value, str)
            and keep_decoded_path(
                decoded_key := decode_portable_baseline_path(str(key), resolved_target)
            )
        }
        decoded_non_git_workspaces = tuple(
            decoded_item
            for item in (raw.get("non_git_workspaces") or ())
            if item
            and keep_decoded_path(
                decoded_item := decode_portable_baseline_path(str(item), resolved_target)
            )
        )
        decoded_deleted_git_paths = tuple(
            decoded_item
            for item in (raw.get("deleted_git_paths") or ())
            if item
            and keep_decoded_path(
                decoded_item := decode_portable_baseline_path(str(item), resolved_target)
            )
        )
        return TargetMutableSnapshot(
            target_directory=str(resolved_target) if resolved_target is not None else raw_target,
            review_number=int(raw.get("review_number") or 0),
            backup_directory=str((baseline_root / BASELINE_BACKUPS_DIR_NAME).resolve()),
            digests=decoded_digests,
            git_workspaces=decoded_git_workspaces,
            non_git_workspaces=decoded_non_git_workspaces,
            deleted_git_paths=decoded_deleted_git_paths,
            has_workflow_context=bool(raw.get("has_workflow_context", False)),
            settlement_entered=bool(raw.get("settlement_entered", False)),
            parent_steering_revision=int(raw.get("parent_steering_revision") or 0),
            workers_active_at_snapshot=bool(raw.get("workers_active_at_snapshot", False)),
            pool_signature=pool_signature,
            auditor_transcript_offsets={
                decode_portable_baseline_path(str(key), resolved_sidecar): int(value)
                for key, value in (raw.get("auditor_transcript_offsets") or {}).items()
                if isinstance(key, str) and isinstance(value, int)
            },
        )
    except (OSError, UnicodeError, ValueError, TypeError):
        return None


def save_persisted_baseline(
    baseline_root: Path,
    snapshot: TargetMutableSnapshot,
    *,
    sidecar_session_dir: Path | None = None,
) -> None:
    """Atomically write location-independent `snapshot` metadata to `<baseline_root>/manifest.json`."""
    manifest_file = baseline_root / BASELINE_MANIFEST_FILENAME
    resolved_target = (
        Path(snapshot.target_directory).expanduser().resolve()
        if snapshot.target_directory
        else None
    )
    resolved_sidecar = (
        sidecar_session_dir.expanduser().resolve()
        if sidecar_session_dir is not None
        else baseline_root.expanduser().resolve().parents[2]
    )
    payload = {
        "target_directory": snapshot.target_directory,
        "review_number": snapshot.review_number,
        "digests": {
            encode_portable_baseline_path(key, resolved_target): value
            for key, value in snapshot.digests.items()
        },
        "git_workspaces": {
            encode_portable_baseline_path(key, resolved_target): value
            for key, value in snapshot.git_workspaces.items()
        },
        "non_git_workspaces": [
            encode_portable_baseline_path(item, resolved_target)
            for item in snapshot.non_git_workspaces
        ],
        "deleted_git_paths": [
            encode_portable_baseline_path(item, resolved_target)
            for item in snapshot.deleted_git_paths
        ],
        "has_workflow_context": snapshot.has_workflow_context,
        "settlement_entered": snapshot.settlement_entered,
        "parent_steering_revision": snapshot.parent_steering_revision,
        "workers_active_at_snapshot": snapshot.workers_active_at_snapshot,
        "pool_signature": [list(entry) for entry in snapshot.pool_signature],
        "auditor_transcript_offsets": {
            encode_portable_baseline_path(key, resolved_sidecar): value
            for key, value in snapshot.auditor_transcript_offsets.items()
        },
    }
    with suppress(OSError):
        write_private_text(manifest_file, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")


def record_orphan_rollback_feedback(sidecar_session_dir: Path, rolled_back: Sequence[str]) -> None:
    """Persist an orphan-rollback notice into `<sidecar_session_dir>` checkpoint `pending_feedback`."""
    if not rolled_back:
        return
    orphan_notice = (
        "A prior Watchdog audit crashed before blind Checker settlement and its "
        f"uncommitted disk edits were rolled back on startup ({list(rolled_back)}); "
        "re-apply verified repairs in Step 5 if still needed."
    )
    with suppress(OSError, ValueError):
        checkpoint = load_watchdog_checkpoint(sidecar_session_dir)
        existing_feedback = checkpoint.pending_feedback or ""
        if orphan_notice not in existing_feedback:
            checkpoint.pending_feedback = (
                "\n\n".join(part for part in (orphan_notice, existing_feedback) if part) or None
            )
            save_watchdog_checkpoint(sidecar_session_dir, checkpoint)


def encode_portable_baseline_path(raw_path: str, base_dir: Path | None) -> str:
    """Encode `raw_path` relative to `base_dir` (POSIX) without dereferencing leaf symlinks."""
    if not raw_path or base_dir is None:
        return raw_path
    normalized_base = str(base_dir.expanduser().resolve()).replace("\\", "/").rstrip("/")
    normalized_raw = raw_path.replace("\\", "/")
    if normalized_raw == normalized_base:
        return "."
    prefix = normalized_base + "/"
    if normalized_raw.startswith(prefix):
        return normalized_raw[len(prefix) :]
    if os.name == "nt" and normalized_raw.lower().startswith(prefix.lower()):
        return normalized_raw[len(prefix) :]
    return raw_path


def decode_portable_baseline_path(encoded_path: str, base_dir: Path | None) -> str:
    """Expand a portable relative POSIX path against `base_dir`, preserving leaf symlinks."""
    if not encoded_path or base_dir is None:
        return encoded_path
    candidate = Path(encoded_path)
    if candidate.is_absolute() or (
        len(encoded_path) >= 2 and encoded_path[0].isalpha() and encoded_path[1] == ":"
    ):
        return encoded_path
    resolved_base = base_dir.expanduser().resolve()
    expanded = resolved_base if encoded_path == "." else (resolved_base / encoded_path)
    return str(normalize_rollback_path(expanded))


def compute_entry_digest(entry: Path) -> str | None:
    """Return `"symlink:<target>"` for symlinks or streaming SHA-256 for regular files."""
    if entry.is_symlink():
        with suppress(OSError):
            return f"{SYMLINK_DIGEST_PREFIX}{os.readlink(entry)}"
        return None
    if entry.is_file():
        return stream_file_sha256(entry)
    return None


def restore_symlink_entry(destination: Path, symlink_digest: str) -> bool:
    """Restore a backed-up symlink recorded as `"symlink:<target>"` at `destination`."""
    link_target = symlink_digest.removeprefix(SYMLINK_DIGEST_PREFIX)
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with suppress(OSError):
        if destination.is_symlink() or destination.is_file():
            destination.unlink(missing_ok=True)
        elif destination.is_dir():
            remove_directory_tree(destination, ignore_errors=True)
        os.symlink(link_target, destination)
        return True
    return False


def stream_file_sha256(file_path: Path) -> str | None:
    """Compute SHA-256 of `file_path` in streaming chunks without loading large files into RAM."""
    try:
        with file_path.open("rb") as handle:
            return hashlib.file_digest(handle, "sha256").hexdigest()
    except OSError:
        return None


def backup_file_blob(source_file: Path, backup_directory: Path) -> str | None:
    """Hash `source_file` and persist one deduplicated rollback blob at `<backup_directory>/<sha256>`."""
    digest = stream_file_sha256(source_file)
    if digest is None:
        return None
    blob_path = backup_directory / digest
    if blob_path.is_file():
        return digest
    backup_directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary_path: Path | None = None
    try:
        with NamedTemporaryFile(mode="wb", dir=backup_directory, delete=False) as temporary:
            temporary_path = Path(temporary.name)
        shutil.copy2(source_file, temporary_path)
        replace_path(temporary_path, blob_path)
        return digest
    except OSError:
        return None
    finally:
        if temporary_path is not None:
            with suppress(OSError):
                temporary_path.unlink(missing_ok=True)


def restore_backed_up_blob(blob_path: Path, destination: Path) -> bool:
    """Atomically restore `blob_path` onto `destination` regardless of file size."""
    if not blob_path.is_file():
        return False
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary_path: Path | None = None
    try:
        with NamedTemporaryFile(mode="wb", dir=destination.parent, delete=False) as temporary:
            temporary_path = Path(temporary.name)
        shutil.copy2(blob_path, temporary_path)
        if destination.is_symlink():
            destination.unlink(missing_ok=True)
        elif destination.is_dir():
            remove_directory_tree(destination, ignore_errors=True)
        replace_path(temporary_path, destination)
        return True
    except OSError:
        return False
    finally:
        if temporary_path is not None:
            with suppress(OSError):
                temporary_path.unlink(missing_ok=True)


def collect_active_item_ids(
    target_dir: Path,
    *,
    workflow: SidecarWatchdogWorkflow | None = None,
) -> tuple[ExplorationPool | None, set[str]]:
    """Return `(target_pool, active_or_leased_item_ids)` across companion and standalone modes."""
    active_item_ids: set[str] = set()
    parent = workflow.attached_parent if workflow is not None else None
    pool: ExplorationPool | None = None
    if parent is not None:
        pool = parent.exploration_pool
        experiment_subflow = getattr(parent, "experiments", None)
        if experiment_subflow is not None and hasattr(experiment_subflow, "entries"):
            for item_id, entry in experiment_subflow.entries.items():
                if getattr(entry, "leased_units", ()):
                    active_item_ids.add(str(item_id))
    elif (target_dir / "explorations" / "lineage.sqlite3").is_file():
        with suppress(OSError, ValueError):
            pool = ExplorationPool(target_dir, read_only=True)

    if pool is not None:
        with suppress(OSError, ValueError):
            for item in pool.list():
                if item.status in ACTIVE_EXPLORATION_STATUSES:
                    active_item_ids.add(str(item.exploration_id))
    return pool, active_item_ids


def collect_reclaimed_retired_workspace_roots(
    target_dir: Path,
    *,
    workflow: SidecarWatchdogWorkflow | None = None,
    non_git_workspaces: Sequence[str] = (),
) -> set[Path]:
    """Return missing `non_git_workspaces` whose `ExplorationItem` is `retired` or `rejected` (reclaimed by runtime)."""
    missing_roots = [
        Path(raw_workspace).resolve()
        for raw_workspace in non_git_workspaces
        if not Path(raw_workspace).is_dir()
    ]
    if not missing_roots:
        return set()
    pool, _ = collect_active_item_ids(target_dir, workflow=workflow)
    if pool is None:
        return set()
    retired_ids: set[str] = set()
    retired_paths: set[Path] = set()
    with suppress(OSError, ValueError):
        for item in pool.list():
            if item.status not in ("retired", "rejected"):
                continue
            if item.exploration_id is not None:
                retired_ids.add(str(item.exploration_id))
            if item.code_workspace_path:
                retired_paths.add(Path(item.code_workspace_path).expanduser().resolve())
    reclaimed: set[Path] = set()
    for workspace_root in missing_roots:
        prefix = workspace_root.name.split("-", 1)[0]
        if workspace_root in retired_paths or prefix in retired_ids:
            reclaimed.add(workspace_root)
    return reclaimed


def collect_unleased_target_workspaces(
    target_dir: Path,
    *,
    workflow: SidecarWatchdogWorkflow | None = None,
) -> tuple[Path, ...]:
    """Return settled/unleased `#0` and live candidate workspace directories eligible for Watchdog repair/rollback."""
    pool, active_item_ids = collect_active_item_ids(target_dir, workflow=workflow)
    excluded_item_ids = set(active_item_ids)
    workspaces: list[Path] = []
    if pool is not None:
        with suppress(OSError, ValueError):
            for item in pool.list():
                if item.status in ("retired", "rejected"):
                    if item.exploration_id is not None:
                        excluded_item_ids.add(str(item.exploration_id))
                    continue
                if not item.code_workspace_path or item.exploration_id in excluded_item_ids:
                    continue
                resolved_workspace = Path(item.code_workspace_path).expanduser().resolve()
                if resolved_workspace.is_dir() and resolved_workspace not in workspaces:
                    workspaces.append(resolved_workspace)
    workspaces_root = (target_dir / WorkflowConfig.WORKSPACES_DIR_NAME).resolve()
    if workspaces_root.is_dir():
        with suppress(OSError):
            for child in sorted(workspaces_root.iterdir()):
                if child.is_dir() and not child.is_symlink():
                    resolved_child = child.resolve()
                    prefix = resolved_child.name.split("-", 1)[0]
                    if prefix not in excluded_item_ids and resolved_child not in workspaces:
                        workspaces.append(resolved_child)
    return tuple(workspaces)


def snapshot_git_workspace_dirty_files(
    workspace_dir: Path,
    *,
    backup_directory: Path,
    digests: dict[str, str],
    deleted_git_paths: set[str],
) -> str | None:
    """Record `HEAD` commit and stage rollback blobs for any dirty/untracked files in `workspace_dir`."""
    head_commit = read_git_head_commit(workspace_dir)
    if head_commit is None:
        return None
    try:
        for relative_posix, status_code in list_git_status_entries(workspace_dir):
            full_path = normalize_rollback_path(workspace_dir / relative_posix)
            if not full_path.is_relative_to(workspace_dir):
                continue
            if "D" in status_code and not full_path.exists() and not full_path.is_symlink():
                deleted_git_paths.add(str(full_path))
                continue
            if full_path.is_symlink():
                digest = compute_entry_digest(full_path)
                if digest is not None:
                    digests[str(full_path)] = digest
            elif full_path.is_file():
                digest = backup_file_blob(full_path, backup_directory)
                if digest is not None:
                    digests[str(full_path)] = digest
        return head_commit
    except (OSError, subprocess.SubprocessError):
        return None


def read_git_head_commit(workspace_dir: Path) -> str | None:
    """Return resolved `HEAD` commit SHA for `workspace_dir`, or `None` when unavailable."""
    try:
        head_process = subprocess.run(
            ["git", "-C", str(workspace_dir), "rev-parse", "--verify", "HEAD"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if head_process.returncode != 0 or not head_process.stdout.strip():
        return None
    return head_process.stdout.strip()


def list_git_status_entries(workspace_dir: Path) -> list[tuple[str, str]]:
    """Return `(relative_posix_path, two_char_status)` entries from `git status --porcelain=v1 -z`."""
    status_process = subprocess.run(
        [
            "git",
            "-C",
            str(workspace_dir),
            "status",
            "--porcelain=v1",
            "-z",
            "--untracked-files=all",
        ],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=15,
        check=True,
        creationflags=BACKGROUND_PROCESS_FLAGS,
    )
    entries: list[tuple[str, str]] = []
    tokens = status_process.stdout.split(b"\x00")
    index = 0
    while index < len(tokens):
        token = tokens[index]
        index += 1
        if len(token) < 4:
            continue
        status_code = token[:2].decode("ascii", errors="replace")
        raw_relative = token[3:].decode("utf-8", errors="surrogateescape")
        old_relative: str | None = None
        if status_code[0] in {"R", "C"} and index < len(tokens):
            old_relative = tokens[index].decode("utf-8", errors="surrogateescape")
            index += 1
        relative_posix = Path(raw_relative).as_posix()
        if not is_ignored_fingerprint_rel_path(relative_posix, untracked=(status_code == "??")):
            entries.append((relative_posix, status_code))
        if status_code[0] == "R" and old_relative:
            old_posix = Path(old_relative).as_posix()
            if not is_ignored_fingerprint_rel_path(old_posix, untracked=False):
                entries.append((old_posix, "D "))
    return entries


def snapshot_non_git_workspace_files(
    workspace_dir: Path,
    *,
    backup_directory: Path,
    digests: dict[str, str],
) -> None:
    """Hash and backup files and symlinks inside a non-Git workspace directory."""
    for entry in sorted(workspace_dir.rglob("*")):
        if not (entry.is_symlink() or entry.is_file()):
            continue
        relative_posix = entry.relative_to(workspace_dir).as_posix()
        if is_ignored_fingerprint_rel_path(relative_posix, untracked=True):
            continue
        resolved_entry = normalize_rollback_path(entry)
        if resolved_entry.is_symlink():
            digest = compute_entry_digest(resolved_entry)
        else:
            digest = backup_file_blob(resolved_entry, backup_directory)
        if digest is not None:
            digests[str(resolved_entry)] = digest


def collect_current_session_digests(
    resolved_target: Path,
    *,
    non_git_workspaces: Sequence[str] = (),
) -> dict[str, str]:
    """Compute live digests across `<resolved_target>/{knowledge_base,shared,.workflow-switch}` and snapshotted `non_git_workspaces`."""
    digests: dict[str, str] = {}
    excluded_messages_dir = (resolved_target / "shared" / "messages").resolve()
    excluded_workgroups_dir = (resolved_target / "shared" / "workgroups").resolve()

    for subtree_name in (KNOWLEDGE_BASE_DIR_NAME, "shared"):
        subtree = (resolved_target / subtree_name).resolve()
        if not subtree.is_dir():
            continue
        for entry in sorted(subtree.rglob("*")):
            if not (entry.is_symlink() or entry.is_file()):
                continue
            resolved_entry = normalize_rollback_path(entry)
            if (
                resolved_entry.is_relative_to(excluded_messages_dir)
                or resolved_entry.is_relative_to(excluded_workgroups_dir)
                or any(part in IGNORED_KNOWLEDGE_ASSET_NAMES for part in resolved_entry.parts)
                or resolved_entry.name.endswith(".pyc")
            ):
                continue
            digest = compute_entry_digest(resolved_entry)
            if digest is not None:
                digests[str(resolved_entry)] = digest

    switch_file = normalize_rollback_path(
        resolved_target / WorkflowConfig.RUNTIME_DIR_NAME / ".workflow-switch"
    )
    if switch_file.is_symlink() or switch_file.is_file():
        digest = compute_entry_digest(switch_file)
        if digest is not None:
            digests[str(switch_file)] = digest

    for raw_workspace in non_git_workspaces:
        workspace_dir = Path(raw_workspace).resolve()
        if not workspace_dir.is_dir():
            continue
        for entry in sorted(workspace_dir.rglob("*")):
            if not (entry.is_symlink() or entry.is_file()):
                continue
            relative_posix = entry.relative_to(workspace_dir).as_posix()
            if is_ignored_fingerprint_rel_path(relative_posix, untracked=True):
                continue
            resolved_entry = normalize_rollback_path(entry)
            digest = compute_entry_digest(resolved_entry)
            if digest is not None:
                digests[str(resolved_entry)] = digest
    return digests


def detect_git_workspace_changes(baseline_snapshot: TargetMutableSnapshot) -> set[str]:
    """Return paths inside `baseline_snapshot.git_workspaces` whose working tree or `HEAD` changed."""
    changed: set[str] = set()
    pre_deleted = set(baseline_snapshot.deleted_git_paths)
    for raw_workspace, baseline_head in baseline_snapshot.git_workspaces.items():
        workspace_dir = Path(raw_workspace).resolve()
        if not workspace_dir.is_dir() or not (workspace_dir / ".git").exists():
            continue
        current_head = read_git_head_commit(workspace_dir)
        if current_head is not None and current_head != baseline_head:
            head_diff_added = False
            with suppress(OSError, subprocess.SubprocessError):
                diff_process = subprocess.run(
                    [
                        "git",
                        "-C",
                        str(workspace_dir),
                        "diff",
                        "--name-only",
                        "-z",
                        baseline_head,
                        current_head,
                    ],
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    timeout=15,
                    check=False,
                    creationflags=BACKGROUND_PROCESS_FLAGS,
                )
                if diff_process.returncode == 0:
                    for token in diff_process.stdout.split(b"\x00"):
                        if not token:
                            continue
                        relative_posix = Path(
                            token.decode("utf-8", errors="surrogateescape")
                        ).as_posix()
                        if is_ignored_fingerprint_rel_path(relative_posix, untracked=False):
                            continue
                        changed.add(str(normalize_rollback_path(workspace_dir / relative_posix)))
                        head_diff_added = True
            if not head_diff_added:
                changed.add(str(workspace_dir))
        try:
            current_dirty = list_git_status_entries(workspace_dir)
        except (OSError, subprocess.SubprocessError):
            continue
        seen_dirty_keys: set[str] = set()
        for relative_posix, status_code in current_dirty:
            full_path = normalize_rollback_path(workspace_dir / relative_posix)
            key = str(full_path)
            seen_dirty_keys.add(key)
            if "D" in status_code and not full_path.exists() and not full_path.is_symlink():
                if key not in pre_deleted:
                    changed.add(key)
                continue
            current_digest = compute_entry_digest(full_path)
            if baseline_snapshot.digests.get(key) != current_digest:
                changed.add(key)
        for prior_key in baseline_snapshot.digests:
            if Path(prior_key).is_relative_to(workspace_dir) and prior_key not in seen_dirty_keys:
                current_digest = compute_entry_digest(Path(prior_key))
                if current_digest != baseline_snapshot.digests[prior_key]:
                    changed.add(prior_key)
        for deleted_key in pre_deleted:
            deleted_path = Path(deleted_key)
            if deleted_path.is_relative_to(workspace_dir) and (
                deleted_path.exists() or deleted_path.is_symlink()
            ):
                changed.add(deleted_key)
    return changed


def reset_git_workspace_index(
    workspace_root: Path,
    baseline_head: str,
    relative_paths: Sequence[str],
) -> bool:
    """Reset committed `HEAD` drift or path-scoped `.git/index` mutations back to `baseline_head`.

    Returns `True` when `HEAD` itself was moved back to `baseline_head`.
    """
    current_head = read_git_head_commit(workspace_root)
    if current_head is None:
        return False
    with suppress(OSError, subprocess.SubprocessError):
        if current_head != baseline_head:
            reset_process = subprocess.run(
                ["git", "-C", str(workspace_root), "reset", "--mixed", "-q", baseline_head],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=20,
                check=False,
                creationflags=BACKGROUND_PROCESS_FLAGS,
            )
            return reset_process.returncode == 0
        if relative_paths:
            subprocess.run(
                [
                    "git",
                    "--literal-pathspecs",
                    "-C",
                    str(workspace_root),
                    "reset",
                    "-q",
                    baseline_head,
                    "--",
                    *relative_paths,
                ],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=20,
                check=False,
                creationflags=BACKGROUND_PROCESS_FLAGS,
            )
    return False


def rollback_git_workspace_path(
    resolved_path: Path,
    *,
    workspace_root: Path,
    head_commit: str,
    baseline_snapshot: TargetMutableSnapshot,
    backups_dir: Path | None,
    was_pre_deleted: bool,
) -> bool:
    """Restore one modified, deleted, renamed, symlinked, or newly created entry inside a Git `workspace_root`."""
    key = str(resolved_path)
    if key in baseline_snapshot.digests:
        baseline_digest = baseline_snapshot.digests[key]
        if baseline_digest.startswith(SYMLINK_DIGEST_PREFIX):
            return restore_symlink_entry(resolved_path, baseline_digest)
        return backups_dir is not None and restore_backed_up_blob(
            backups_dir / baseline_digest,
            resolved_path,
        )
    if was_pre_deleted:
        with suppress(OSError):
            if resolved_path.is_dir() and not resolved_path.is_symlink():
                remove_directory_tree(resolved_path, ignore_errors=True)
            else:
                resolved_path.unlink(missing_ok=True)
            return not resolved_path.exists() and not resolved_path.is_symlink()
        return False

    relative_posix = resolved_path.relative_to(workspace_root).as_posix()
    with suppress(OSError, subprocess.SubprocessError):
        cat_check = subprocess.run(
            [
                "git",
                "-C",
                str(workspace_root),
                "cat-file",
                "-e",
                f"{head_commit}:{relative_posix}",
            ],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=10,
            check=False,
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
        if cat_check.returncode == 0:
            if resolved_path.is_symlink():
                resolved_path.unlink(missing_ok=True)
            elif resolved_path.is_dir():
                remove_directory_tree(resolved_path, ignore_errors=True)
            checkout_process = subprocess.run(
                [
                    "git",
                    "--literal-pathspecs",
                    "-C",
                    str(workspace_root),
                    "checkout",
                    head_commit,
                    "--",
                    relative_posix,
                ],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=30,
                check=False,
                creationflags=BACKGROUND_PROCESS_FLAGS,
            )
            if checkout_process.returncode == 0:
                return True
            show_process = subprocess.run(
                ["git", "-C", str(workspace_root), "show", f"{head_commit}:{relative_posix}"],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=30,
                check=True,
                creationflags=BACKGROUND_PROCESS_FLAGS,
            )
            write_private_bytes(resolved_path, show_process.stdout)
            return True
    if resolved_path.is_symlink() or resolved_path.is_file():
        with suppress(OSError):
            resolved_path.unlink(missing_ok=True)
            prune_empty_ancestor_directories(resolved_path.parent, stop_root=workspace_root)
            return True
    return False


def expand_rollback_targets(
    modified_paths: Sequence[str],
    *,
    resolved_target: Path,
    baseline_snapshot: TargetMutableSnapshot,
    knowledge_base_root: Path,
    shared_root: Path,
    excluded_messages_dir: Path,
    excluded_workgroups_dir: Path,
    git_roots: dict[Path, str],
    non_git_roots: tuple[Path, ...],
    deleted_git_set: set[str],
    protected_roots: set[Path],
    allowed_concurrent_paths: Sequence[str] | None = None,
) -> tuple[list[Path], list[Path]]:
    """Expand `modified_paths` into changed leaf rollback targets and candidate empty directories.

    Expansion flow:
        each raw path --> resolve without dereferencing leaf symlink
            +-- existing in-scope directory --> `expand_existing_rollback_directory`
            +-- missing in-scope directory  --> `expand_deleted_rollback_directory`
            +-- explicit file or symlink    --> append directly
    """
    expanded_paths: list[Path] = []
    empty_directories_to_prune: list[Path] = []
    allowed_file_set = (
        {str(normalize_rollback_path(Path(raw))) for raw in allowed_concurrent_paths}
        if allowed_concurrent_paths is not None
        else None
    )
    git_changed_cache: list[set[str] | None] = [None]

    def resolve_git_changed_paths() -> set[str]:
        if git_changed_cache[0] is None:
            git_changed_cache[0] = detect_git_workspace_changes(baseline_snapshot)
        return git_changed_cache[0]

    for raw_path in modified_paths:
        cleaned = raw_path.strip()
        if not cleaned:
            continue
        candidate = Path(cleaned).expanduser()
        if not candidate.is_absolute():
            candidate = resolved_target / candidate
        resolved = normalize_rollback_path(candidate)
        resolved_key = str(resolved)
        is_tracked_leaf = (
            resolved_key in baseline_snapshot.digests or resolved_key in deleted_git_set
        )
        if resolved.is_dir() and not resolved.is_symlink() and not is_tracked_leaf:
            if not is_rollback_directory_in_scope(
                resolved,
                knowledge_base_root=knowledge_base_root,
                shared_root=shared_root,
                excluded_messages_dir=excluded_messages_dir,
                excluded_workgroups_dir=excluded_workgroups_dir,
                git_roots=git_roots,
                non_git_roots=non_git_roots,
            ):
                continue
            expand_existing_rollback_directory(
                resolved,
                baseline_snapshot=baseline_snapshot,
                excluded_messages_dir=excluded_messages_dir,
                excluded_workgroups_dir=excluded_workgroups_dir,
                git_roots=git_roots,
                non_git_roots=non_git_roots,
                protected_roots=protected_roots,
                allowed_file_set=allowed_file_set,
                resolve_git_changed_paths=resolve_git_changed_paths,
                expanded_paths=expanded_paths,
                empty_directories_to_prune=empty_directories_to_prune,
            )
        elif (
            not resolved.exists()
            and not resolved.is_symlink()
            and not is_tracked_leaf
            and is_rollback_directory_in_scope(
                resolved,
                knowledge_base_root=knowledge_base_root,
                shared_root=shared_root,
                excluded_messages_dir=excluded_messages_dir,
                excluded_workgroups_dir=excluded_workgroups_dir,
                git_roots=git_roots,
                non_git_roots=non_git_roots,
            )
        ):
            expand_deleted_rollback_directory(
                resolved,
                baseline_snapshot=baseline_snapshot,
                git_roots=git_roots,
                allowed_file_set=allowed_file_set,
                resolve_git_changed_paths=resolve_git_changed_paths,
                expanded_paths=expanded_paths,
            )
        else:
            expanded_paths.append(resolved)
    return expanded_paths, empty_directories_to_prune


def expand_existing_rollback_directory(
    resolved: Path,
    *,
    baseline_snapshot: TargetMutableSnapshot,
    excluded_messages_dir: Path,
    excluded_workgroups_dir: Path,
    git_roots: dict[Path, str],
    non_git_roots: tuple[Path, ...],
    protected_roots: set[Path],
    allowed_file_set: set[str] | None,
    resolve_git_changed_paths: Callable[[], set[str]],
    expanded_paths: list[Path],
    empty_directories_to_prune: list[Path],
) -> None:
    """Collect changed leaf entries and prunable empty subdirectories inside an existing directory."""
    in_git_workspace = any(
        resolved == git_root or resolved.is_relative_to(git_root) for git_root in git_roots
    )
    if in_git_workspace:
        git_changed_paths = resolve_git_changed_paths()
        for changed_key in sorted(git_changed_paths):
            changed_path = Path(changed_key)
            if changed_path.is_relative_to(resolved) and (
                allowed_file_set is None or changed_key in allowed_file_set
            ):
                expanded_paths.append(changed_path)
    else:
        matching_non_git_root = next(
            (
                workspace_root
                for workspace_root in non_git_roots
                if resolved == workspace_root or resolved.is_relative_to(workspace_root)
            ),
            None,
        )
        for existing_key, baseline_digest in baseline_snapshot.digests.items():
            existing_path = Path(existing_key)
            if (
                existing_path.is_relative_to(resolved)
                and compute_entry_digest(existing_path) != baseline_digest
                and (allowed_file_set is None or existing_key in allowed_file_set)
            ):
                expanded_paths.append(existing_path)
        for child in sorted(resolved.rglob("*")):
            if not (child.is_symlink() or child.is_file()):
                continue
            resolved_child = normalize_rollback_path(child)
            child_key = str(resolved_child)
            if child_key in baseline_snapshot.digests:
                continue
            if (
                resolved_child.is_relative_to(excluded_messages_dir)
                or resolved_child.is_relative_to(excluded_workgroups_dir)
                or (
                    matching_non_git_root is None
                    and (
                        any(
                            part in IGNORED_KNOWLEDGE_ASSET_NAMES
                            for part in resolved_child.parts
                        )
                        or resolved_child.name.endswith(".pyc")
                    )
                )
                or (
                    matching_non_git_root is not None
                    and is_ignored_fingerprint_rel_path(
                        resolved_child.relative_to(matching_non_git_root).as_posix(),
                        untracked=True,
                    )
                )
            ):
                continue
            if allowed_file_set is not None and child_key not in allowed_file_set:
                continue
            expanded_paths.append(resolved_child)
    if resolved not in protected_roots:
        empty_directories_to_prune.append(resolved)
        for nested_entry in sorted(resolved.rglob("*")):
            if (
                nested_entry.is_dir()
                and not nested_entry.is_symlink()
                and nested_entry not in protected_roots
                and nested_entry.name != ".git"
                and ".git" not in nested_entry.parts
            ):
                empty_directories_to_prune.append(nested_entry.resolve())


def expand_deleted_rollback_directory(
    resolved: Path,
    *,
    baseline_snapshot: TargetMutableSnapshot,
    git_roots: dict[Path, str],
    allowed_file_set: set[str] | None,
    resolve_git_changed_paths: Callable[[], set[str]],
    expanded_paths: list[Path],
) -> None:
    """Collect deleted baseline descendants for a missing directory, preserving explicit deleted leaves."""
    in_git_workspace = any(
        resolved == git_root or resolved.is_relative_to(git_root) for git_root in git_roots
    )
    has_any_deleted_descendant = False
    if in_git_workspace:
        git_changed_paths = resolve_git_changed_paths()
        for changed_key in sorted(git_changed_paths):
            changed_path = Path(changed_key)
            if changed_path != resolved and changed_path.is_relative_to(resolved):
                has_any_deleted_descendant = True
                if allowed_file_set is None or changed_key in allowed_file_set:
                    expanded_paths.append(changed_path)
    else:
        for existing_key in baseline_snapshot.digests:
            existing_path = Path(existing_key)
            if existing_path != resolved and existing_path.is_relative_to(resolved):
                has_any_deleted_descendant = True
                if allowed_file_set is None or existing_key in allowed_file_set:
                    expanded_paths.append(existing_path)
    if not has_any_deleted_descendant:
        expanded_paths.append(resolved)


def reset_affected_git_workspaces(
    expanded_paths: Sequence[Path],
    git_roots: dict[Path, str],
) -> list[Path]:
    """Reset committed Git `HEAD` drift or path-scoped `.git/index` entries for affected workspaces."""
    relative_paths_by_git_root: dict[Path, list[str]] = {}
    for resolved in expanded_paths:
        matching_git_root = next(
            (
                git_root
                for git_root in git_roots
                if resolved == git_root or resolved.is_relative_to(git_root)
            ),
            None,
        )
        if matching_git_root is not None:
            entries = relative_paths_by_git_root.setdefault(matching_git_root, [])
            if resolved != matching_git_root:
                relative_posix = resolved.relative_to(matching_git_root).as_posix()
                if relative_posix not in entries:
                    entries.append(relative_posix)
    reset_head_roots: list[Path] = []
    for git_root, relative_paths in relative_paths_by_git_root.items():
        if reset_git_workspace_index(git_root, git_roots[git_root], relative_paths):
            reset_head_roots.append(git_root)
    return reset_head_roots


def rollback_session_scope_path(
    resolved: Path,
    *,
    baseline_snapshot: TargetMutableSnapshot,
    backups_dir: Path | None,
    switch_file: Path,
    knowledge_base_root: Path,
    shared_root: Path,
    workspaces_root: Path,
    excluded_messages_dir: Path,
    excluded_workgroups_dir: Path,
    non_git_roots: tuple[Path, ...],
) -> bool:
    """Restore or unlink one in-scope session or non-Git workspace entry."""
    matching_non_git_root = next(
        (
            workspace_root
            for workspace_root in non_git_roots
            if resolved != workspace_root and resolved.is_relative_to(workspace_root)
        ),
        None,
    )
    in_session_scope = (
        resolved == switch_file
        or (resolved != knowledge_base_root and resolved.is_relative_to(knowledge_base_root))
        or (
            resolved != shared_root
            and resolved.is_relative_to(shared_root)
            and not resolved.is_relative_to(excluded_messages_dir)
            and not resolved.is_relative_to(excluded_workgroups_dir)
        )
        or matching_non_git_root is not None
    )
    if not in_session_scope:
        return False

    key = str(resolved)
    if key in baseline_snapshot.digests:
        baseline_digest = baseline_snapshot.digests[key]
        if baseline_digest.startswith(SYMLINK_DIGEST_PREFIX):
            return restore_symlink_entry(resolved, baseline_digest)
        return backups_dir is not None and restore_backed_up_blob(
            backups_dir / baseline_digest,
            resolved,
        )
    if resolved.is_symlink() or resolved.is_file():
        with suppress(OSError):
            resolved.unlink(missing_ok=True)
            stop_root = matching_non_git_root or (
                knowledge_base_root
                if resolved.is_relative_to(knowledge_base_root)
                else shared_root
                if resolved.is_relative_to(shared_root)
                else workspaces_root
            )
            protected_dirs = (
                (
                    knowledge_base_root / "knowledge",
                    knowledge_base_root / "meta-knowledge",
                )
                if stop_root == knowledge_base_root
                else ()
            )
            prune_empty_ancestor_directories(
                resolved.parent,
                stop_root=stop_root,
                protected_dirs=protected_dirs,
            )
            return True
    return False


def is_rollback_directory_in_scope(
    resolved_dir: Path,
    *,
    knowledge_base_root: Path,
    shared_root: Path,
    excluded_messages_dir: Path,
    excluded_workgroups_dir: Path,
    git_roots: dict[Path, str],
    non_git_roots: tuple[Path, ...],
) -> bool:
    """Return `True` when `resolved_dir` sits inside an eligible snapshotted Watchdog-rollback subtree."""
    return (
        resolved_dir.is_relative_to(knowledge_base_root)
        or (
            resolved_dir.is_relative_to(shared_root)
            and not resolved_dir.is_relative_to(excluded_messages_dir)
            and not resolved_dir.is_relative_to(excluded_workgroups_dir)
        )
        or any(resolved_dir.is_relative_to(git_root) for git_root in git_roots)
        or any(resolved_dir.is_relative_to(workspace_root) for workspace_root in non_git_roots)
    )


def prune_empty_ancestor_directories(
    start_dir: Path,
    *,
    stop_root: Path,
    protected_dirs: Sequence[Path] = (),
) -> None:
    """Remove empty newly created leaf directories upward toward `stop_root` without removing protected roots."""
    protected_set = {directory.resolve() for directory in protected_dirs}
    current = start_dir.resolve()
    resolved_stop = stop_root.resolve()
    while (
        current.is_dir()
        and current != resolved_stop
        and current not in protected_set
        and current.is_relative_to(resolved_stop)
        and not any(current.iterdir())
    ):
        with suppress(OSError):
            current.rmdir()
        current = current.parent


def has_running_target_workers(
    workflow: SidecarWatchdogWorkflow | None,
    target_dir: Path,
    *,
    allow_snapshot_probe: bool = False,
) -> bool:
    """Return `True` when the monitored target session currently has active worker agents or leases."""
    parent = workflow.attached_parent if workflow is not None else None
    if parent is not None:
        if any(
            member.state == AgentState.RUNNING
            for member in tuple(parent.agent_scheduler.active_agents)
            if not isinstance(member, BaseCoordinatorAgent)
        ):
            return True
        experiment_subflow = getattr(parent, "experiments", None)
        return bool(
            experiment_subflow is not None
            and any(entry.leased_units for entry in experiment_subflow.entries.values())
        )
    if workflow is None and not allow_snapshot_probe:
        return False
    snapshot = capture_session_snapshot(target_dir.parent, target_dir.name)
    return bool(
        snapshot.state == "running"
        or snapshot.live_running_agents > 0
        or snapshot.experimenting_items > 0
    )


def current_target_pool_signature(
    workflow: SidecarWatchdogWorkflow | None,
    target_dir: Path,
) -> tuple[tuple[object, ...], ...]:
    """Capture node statuses and measurement counts across companion or standalone target pools."""
    parent = workflow.attached_parent if workflow is not None else None
    if parent is not None:
        pool: ExplorationPool | None = parent.exploration_pool
    elif (target_dir / "explorations" / "lineage.sqlite3").is_file():
        try:
            pool = ExplorationPool(target_dir, read_only=True)
        except (OSError, ValueError):
            pool = None
    else:
        pool = None
    if pool is None:
        return ()
    with suppress(OSError, ValueError):
        return tuple(
            (item.exploration_id, item.status, len(item.measurements)) for item in pool.list()
        )
    return ()
