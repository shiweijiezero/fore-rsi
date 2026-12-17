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
import re
import shlex
import shutil
import subprocess
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING

from forersi.agent_runtimes.saved_transcript import (
    discover_saved_members,
    list_saved_member_transcript_files,
)
from forersi.config import WorkflowConfig
from forersi.utils.paths import (
    remove_directory_tree,
    replace_path,
    write_private_bytes,
    write_private_text,
)
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS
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
from forersi.workflow_runtimes.task_pool_workflow import BaseCoordinatorAgent
from forersi.workflow_runtimes.workspace_provisioning import is_ignored_fingerprint_rel_path

from ...checkpoint import AUDITORS_WORKGROUP_NAME

if TYPE_CHECKING:
    from ...workflow import SidecarWatchdogWorkflow
    from .agent import AuditorAgent

__all__ = [
    "TargetMutableSnapshot",
    "advance_baseline_before_settlement",
    "clear_pending_watchdog_baseline",
    "detect_changed_target_mutable_files",
    "ensure_pending_watchdog_baseline",
    "rollback_orphaned_watchdog_baseline",
    "rollback_unapproved_watchdog_edits",
    "rollback_uncommitted_watchdog_mutations",
    "snapshot_target_mutable_files",
]

PENDING_BASELINE_DIR_NAME = "pending_audit_baseline"
BASELINE_MANIFEST_FILENAME = "manifest.json"
BASELINE_BACKUPS_DIR_NAME = "backups"
SYMLINK_DIGEST_PREFIX = "symlink:"
WRITE_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "write_file",
        "write_to_file",
        "edit_file",
        "replace_file_content",
        "multi_replace_file_content",
        "apply_patch",
        "patch_file",
        "create_file",
        "delete_file",
        "str_replace_editor",
        "str_replace_based_edit_tool",
        "write",
        "edit",
        "multiedit",
        "notebookedit",
        "file_change",
        "filechange",
    }
)
SHELL_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "bash",
        "run_command",
        "shell_command",
        "exec_command",
        "shell",
        "command_execution",
        "commandexecution",
        "local_shell_call",
        "terminal",
    }
)
READ_ONLY_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "read_file",
        "view_file",
        "view_file_outline",
        "view_code_item",
        "read",
        "grep",
        "grep_search",
        "glob",
        "find_by_name",
        "list_dir",
        "ls",
        "read_resource",
        "list_resources",
        "search_web",
        "read_url_content",
    }
)
READ_ONLY_SHELL_PREFIX_RE = re.compile(
    r"^\s*(?:cat|head|tail|less|more|ls|ll|find|rg|grep|egrep|fgrep|stat|wc|file|du|df|pwd|"
    r"git\s+(?:status|diff|log|show|rev-parse|branch|ls-files|cat-file))\b"
)
SHELL_MUTATION_OPERATOR_RE = re.compile(
    r"(?:>>?|\|\s*tee\b|\bsed\s+-i\b|\bperl\s+-i\b|\brm\b|\bmv\b|\bcp\b|\btouch\b|\bmkdir\b|"
    r"\bchmod\b|\bpython3?\b|\bsh\b|\bbash\b|\bgit\s+(?:commit|add|checkout|reset|apply|clean|mv|rm)\b)"
)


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
    existing = load_persisted_baseline(baseline_root)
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
    save_persisted_baseline(baseline_root, captured)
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
    concurrent_activity = (
        baseline_snapshot.workers_active_at_snapshot
        or has_running_target_workers(workflow, resolved_target)
        or current_target_pool_signature(workflow, resolved_target)
        != baseline_snapshot.pool_signature
    )
    if not concurrent_activity:
        locked = TargetMutableSnapshot(
            target_directory=baseline_snapshot.target_directory,
            review_number=baseline_snapshot.review_number,
            backup_directory=baseline_snapshot.backup_directory,
            digests=dict(baseline_snapshot.digests),
            git_workspaces=dict(baseline_snapshot.git_workspaces),
            non_git_workspaces=baseline_snapshot.non_git_workspaces,
            deleted_git_paths=baseline_snapshot.deleted_git_paths,
            has_workflow_context=baseline_snapshot.has_workflow_context,
            settlement_entered=True,
            parent_steering_revision=baseline_snapshot.parent_steering_revision,
            workers_active_at_snapshot=baseline_snapshot.workers_active_at_snapshot,
            pool_signature=baseline_snapshot.pool_signature,
            auditor_transcript_offsets=updated_offsets,
        )
        save_persisted_baseline(baseline_root, locked)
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
    settled_workspace_roots = tuple(
        Path(raw_root).resolve()
        for raw_root in (
            *baseline_snapshot.git_workspaces,
            *baseline_snapshot.non_git_workspaces,
        )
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

    advanced = TargetMutableSnapshot(
        target_directory=str(resolved_target),
        review_number=baseline_snapshot.review_number,
        backup_directory=str(backups_dir),
        digests=merged_digests,
        git_workspaces={**fresh.git_workspaces, **baseline_snapshot.git_workspaces},
        non_git_workspaces=tuple(
            dict.fromkeys((*baseline_snapshot.non_git_workspaces, *fresh.non_git_workspaces))
        ),
        deleted_git_paths=tuple(
            dict.fromkeys((*baseline_snapshot.deleted_git_paths, *fresh.deleted_git_paths))
        ),
        has_workflow_context=True,
        settlement_entered=True,
        parent_steering_revision=fresh.parent_steering_revision,
        workers_active_at_snapshot=True,
        pool_signature=fresh.pool_signature,
        auditor_transcript_offsets=updated_offsets,
    )
    save_persisted_baseline(baseline_root, advanced)
    return advanced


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
        parent_steering_revision=parent_current_steering_revision(workflow),
        workers_active_at_snapshot=has_running_target_workers(workflow, resolved_target),
        pool_signature=current_target_pool_signature(workflow, resolved_target),
        auditor_transcript_offsets=capture_auditor_transcript_offsets(auditor),
    )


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
    current_digests = collect_current_session_digests(
        resolved_target,
        non_git_workspaces=baseline_snapshot.non_git_workspaces,
    )
    baseline_session_keys = {
        key
        for key in baseline_snapshot.digests
        if not any(
            Path(key).is_relative_to(Path(git_root))
            for git_root in baseline_snapshot.git_workspaces
        )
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
        and (has_running_target_workers(workflow, resolved_target) or pool_advanced)
    )
    steering_unchanged = (
        not baseline_snapshot.has_workflow_context
        or parent_current_steering_revision(workflow) == baseline_snapshot.parent_steering_revision
    )
    write_payloads: tuple[str, ...] = ()
    has_readable_transcript = False
    if concurrent_workers_active:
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
        Path(raw_root).resolve()
        for raw_root in (
            *baseline_snapshot.git_workspaces,
            *baseline_snapshot.non_git_workspaces,
        )
    )

    attributed: list[str] = []
    for path in sorted(raw_candidates):
        in_settled_workspace = any(
            Path(path).is_relative_to(workspace_root) for workspace_root in settled_workspace_roots
        )
        if (
            path == switch_path
            or (path == intent_path and steering_unchanged)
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
) -> list[str]:
    """Restore unapproved `modified_paths` (files, symlinks, or directories) across allowed Watchdog scopes.

    Rollback flow:
        normalize paths without dereferencing leaf symlinks --> expand in-scope directories
            --> reset Git `HEAD` drift or path-scoped `.git/index` entries
            --> per path:
                +-- inside snapshotted Git workspace --> restore blob/symlink or `git checkout` / unlink
                +-- inside `knowledge_base/`, `shared/`, `.workflow-switch`, or non-Git workspace
                    +-- in baseline digests --> restore symlink target or atomic `backups/<sha256>`
                    +-- newly created       --> unlink file/symlink itself & prune empty new dirs
            --> remove newly created empty directories deepest-first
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

    expanded_paths: list[Path] = []
    new_directories_to_remove: list[Path] = []
    for raw_path in modified_paths:
        cleaned = raw_path.strip()
        if not cleaned:
            continue
        candidate = Path(cleaned).expanduser()
        if not candidate.is_absolute():
            candidate = resolved_target / candidate
        resolved = normalize_rollback_path(candidate)
        if resolved.is_dir() and not resolved.is_symlink():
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
            had_baseline_entries = False
            for existing_key in baseline_snapshot.digests:
                existing_path = Path(existing_key)
                if existing_path.is_relative_to(resolved):
                    had_baseline_entries = True
                    expanded_paths.append(existing_path)
            for child in sorted(resolved.rglob("*")):
                if child.is_symlink() or child.is_file():
                    expanded_paths.append(normalize_rollback_path(child))
            if not had_baseline_entries and resolved not in {
                knowledge_base_root,
                shared_root,
                workspaces_root,
                *git_roots,
                *non_git_roots,
            }:
                new_directories_to_remove.append(resolved)
        else:
            expanded_paths.append(resolved)

    # Reset committed Git `HEAD` drift or staged `.git/index` mutations before restoring files.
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
    for git_root, relative_paths in relative_paths_by_git_root.items():
        reset_git_workspace_index(git_root, git_roots[git_root], relative_paths)

    rolled_back: list[str] = []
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
            continue

        if key in baseline_snapshot.digests:
            baseline_digest = baseline_snapshot.digests[key]
            if baseline_digest.startswith(SYMLINK_DIGEST_PREFIX):
                if restore_symlink_entry(resolved, baseline_digest):
                    rolled_back.append(key)
            elif backups_dir is not None and restore_backed_up_blob(
                backups_dir / baseline_digest,
                resolved,
            ):
                rolled_back.append(key)
        elif resolved.is_symlink() or resolved.is_file():
            with suppress(OSError):
                resolved.unlink(missing_ok=True)
                rolled_back.append(key)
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

    for created_dir in sorted(
        new_directories_to_remove, key=lambda path: len(path.parts), reverse=True
    ):
        if created_dir.is_dir() and not created_dir.is_symlink():
            remove_directory_tree(created_dir, ignore_errors=True)
            dir_key = str(created_dir)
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
    baseline = load_persisted_baseline(pending_baseline_directory(workflow.session_directory))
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
) -> list[str]:
    """Roll back any crash-orphaned `pending_audit_baseline` left on disk by an interrupted Watchdog.

    Crash-recovery flow:
        load `<sidecar>/runtime/workflow/pending_audit_baseline/manifest.json`
            +-- missing or target absent --> clear baseline dir -> return `[]`
            +-- present --> `detect_changed_target_mutable_files(..., sidecar_session_dir=<sidecar>)`
                            --> `rollback_unapproved_watchdog_edits` -> clear baseline dir
    """
    resolved_sidecar = sidecar_session_dir.expanduser().resolve()
    baseline = load_persisted_baseline(pending_baseline_directory(resolved_sidecar))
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
        sidecar_session_dir=resolved_sidecar,
    )
    rolled_back = rollback_unapproved_watchdog_edits(baseline, changed_paths, resolved_target)
    clear_pending_watchdog_baseline(resolved_sidecar)
    return rolled_back


def clear_pending_watchdog_baseline(sidecar_session_dir: Path) -> None:
    """Delete `<sidecar_session>/runtime/workflow/pending_audit_baseline/` once an audit settles."""
    remove_directory_tree(pending_baseline_directory(sidecar_session_dir), ignore_errors=True)


def pending_baseline_directory(sidecar_session_dir: Path) -> Path:
    """Return `<sidecar_session>/runtime/workflow/pending_audit_baseline`."""
    return (
        sidecar_session_dir.expanduser().resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / PENDING_BASELINE_DIR_NAME
    )


def load_persisted_baseline(baseline_root: Path) -> TargetMutableSnapshot | None:
    """Load `TargetMutableSnapshot` from `<baseline_root>/manifest.json` when valid."""
    manifest_file = baseline_root / BASELINE_MANIFEST_FILENAME
    if not manifest_file.is_file():
        return None
    try:
        raw = json.loads(manifest_file.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return None
        raw_pool = raw.get("pool_signature") or ()
        pool_signature = tuple(tuple(row) for row in raw_pool if isinstance(row, (list, tuple)))
        return TargetMutableSnapshot(
            target_directory=str(raw.get("target_directory") or ""),
            review_number=int(raw.get("review_number") or 0),
            backup_directory=str(
                raw.get("backup_directory") or (baseline_root / BASELINE_BACKUPS_DIR_NAME)
            ),
            digests={
                str(key): str(value)
                for key, value in (raw.get("digests") or {}).items()
                if isinstance(key, str) and isinstance(value, str)
            },
            git_workspaces={
                str(key): str(value)
                for key, value in (raw.get("git_workspaces") or {}).items()
                if isinstance(key, str) and isinstance(value, str)
            },
            non_git_workspaces=tuple(
                str(item) for item in (raw.get("non_git_workspaces") or ()) if item
            ),
            deleted_git_paths=tuple(
                str(item) for item in (raw.get("deleted_git_paths") or ()) if item
            ),
            has_workflow_context=bool(raw.get("has_workflow_context", False)),
            settlement_entered=bool(raw.get("settlement_entered", False)),
            parent_steering_revision=int(raw.get("parent_steering_revision") or 0),
            workers_active_at_snapshot=bool(raw.get("workers_active_at_snapshot", False)),
            pool_signature=pool_signature,
            auditor_transcript_offsets={
                str(key): int(value)
                for key, value in (raw.get("auditor_transcript_offsets") or {}).items()
                if isinstance(key, str) and isinstance(value, int)
            },
        )
    except (OSError, UnicodeError, ValueError, TypeError):
        return None


def save_persisted_baseline(baseline_root: Path, snapshot: TargetMutableSnapshot) -> None:
    """Atomically write `snapshot` metadata to `<baseline_root>/manifest.json`."""
    manifest_file = baseline_root / BASELINE_MANIFEST_FILENAME
    payload = {
        "target_directory": snapshot.target_directory,
        "review_number": snapshot.review_number,
        "backup_directory": snapshot.backup_directory,
        "digests": snapshot.digests,
        "git_workspaces": snapshot.git_workspaces,
        "non_git_workspaces": list(snapshot.non_git_workspaces),
        "deleted_git_paths": list(snapshot.deleted_git_paths),
        "has_workflow_context": snapshot.has_workflow_context,
        "settlement_entered": snapshot.settlement_entered,
        "parent_steering_revision": snapshot.parent_steering_revision,
        "workers_active_at_snapshot": snapshot.workers_active_at_snapshot,
        "pool_signature": [list(entry) for entry in snapshot.pool_signature],
        "auditor_transcript_offsets": snapshot.auditor_transcript_offsets,
    }
    with suppress(OSError):
        write_private_text(manifest_file, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")


def normalize_rollback_path(path: Path) -> Path:
    """Resolve ancestor symlinks of `path` while preserving the leaf entry when `path` is a symlink."""
    expanded = path.expanduser()
    if expanded.is_symlink():
        return expanded.parent.resolve() / expanded.name
    return expanded.resolve()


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


def collect_unleased_target_workspaces(
    target_dir: Path,
    *,
    workflow: SidecarWatchdogWorkflow | None = None,
) -> tuple[Path, ...]:
    """Return settled/unleased `#0` and candidate workspace directories eligible for Watchdog repair/rollback."""
    pool, active_item_ids = collect_active_item_ids(target_dir, workflow=workflow)
    workspaces: list[Path] = []
    if pool is not None:
        with suppress(OSError, ValueError):
            for item in pool.list():
                if not item.code_workspace_path or item.exploration_id in active_item_ids:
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
                    if prefix not in active_item_ids and resolved_child not in workspaces:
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
    return changed


def reset_git_workspace_index(
    workspace_root: Path,
    baseline_head: str,
    relative_paths: Sequence[str],
) -> None:
    """Reset committed `HEAD` drift or path-scoped `.git/index` mutations back to `baseline_head`."""
    current_head = read_git_head_commit(workspace_root)
    if current_head is None:
        return
    with suppress(OSError, subprocess.SubprocessError):
        if current_head != baseline_head:
            subprocess.run(
                ["git", "-C", str(workspace_root), "reset", "--mixed", "-q", baseline_head],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=20,
                check=False,
                creationflags=BACKGROUND_PROCESS_FLAGS,
            )
            return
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
            resolved_path.unlink(missing_ok=True)
            return True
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
    if workflow is None:
        return False
    snapshot = capture_session_snapshot(target_dir.parent, target_dir.name)
    return bool(
        snapshot.state == "running"
        or snapshot.live_running_agents > 0
        or snapshot.experimenting_items > 0
    )


def parent_current_steering_revision(workflow: SidecarWatchdogWorkflow | None) -> int:
    """Return `attached_parent.checkpoint.steering_revision` when attached, else `0`."""
    parent = workflow.attached_parent if workflow is not None else None
    if parent is None:
        return 0
    checkpoint = getattr(parent, "checkpoint", None)
    return int(getattr(checkpoint, "steering_revision", 0) or 0)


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


def capture_auditor_transcript_offsets(auditor: AuditorAgent | None) -> dict[str, int]:
    """Record byte offsets across `auditor`'s native conversation transcript files."""
    if auditor is None:
        return {}
    offsets: dict[str, int] = {}
    with suppress(OSError):
        for transcript_file in auditor.agent_runtime.conversation_files():
            if transcript_file.is_file():
                resolved = transcript_file.resolve()
                offsets[str(resolved)] = resolved.stat().st_size
    return offsets


def discover_saved_auditor_transcript_files(sidecar_session_dir: Path) -> tuple[Path, ...]:
    """Return saved conversation JSONL files owned by `auditors/*` under `sidecar_session_dir`."""
    resolved_sidecar = sidecar_session_dir.expanduser().resolve()
    if not resolved_sidecar.is_dir():
        return ()
    auditor_members: list[tuple[str, str]] = [
        pair
        for pair in sorted(discover_saved_members(resolved_sidecar))
        if pair[0] == AUDITORS_WORKGROUP_NAME
    ]
    if (AUDITORS_WORKGROUP_NAME, "auditor-1") not in auditor_members:
        auditor_members.append((AUDITORS_WORKGROUP_NAME, "auditor-1"))
    discovered: list[Path] = []
    for workgroup_name, agent_name in auditor_members:
        with suppress(OSError, ValueError):
            for transcript_file in list_saved_member_transcript_files(
                resolved_sidecar,
                workgroup_name,
                agent_name,
            ):
                if transcript_file.is_file():
                    resolved_file = transcript_file.resolve()
                    if resolved_file not in discovered:
                        discovered.append(resolved_file)
    return tuple(discovered)


def collect_auditor_write_tool_payloads(
    auditor: AuditorAgent | None,
    baseline_offsets: dict[str, int],
    *,
    sidecar_session_dir: Path | None = None,
) -> tuple[tuple[str, ...], bool]:
    """Stream `auditor`'s appended transcripts to EOF and return `(write_payloads, has_readable_transcript)`."""
    candidate_files: list[Path] = []
    if auditor is not None:
        with suppress(OSError):
            for transcript_file in auditor.agent_runtime.conversation_files():
                if transcript_file.is_file():
                    resolved = transcript_file.resolve()
                    if resolved not in candidate_files:
                        candidate_files.append(resolved)
    for raw_transcript_path in baseline_offsets:
        candidate = Path(raw_transcript_path)
        if candidate.is_file():
            resolved = candidate.resolve()
            if resolved not in candidate_files:
                candidate_files.append(resolved)
    if sidecar_session_dir is not None:
        for saved_file in discover_saved_auditor_transcript_files(sidecar_session_dir):
            if saved_file not in candidate_files:
                candidate_files.append(saved_file)

    payloads: list[str] = []
    readable_count = 0
    for resolved in candidate_files:
        start_offset = baseline_offsets.get(str(resolved), 0)
        try:
            with resolved.open("rb") as handle:
                readable_count += 1
                if start_offset > 0:
                    handle.seek(start_offset)
                for raw_line in handle:
                    decoded_line = raw_line.decode("utf-8", errors="ignore").strip()
                    if not decoded_line:
                        continue
                    try:
                        parsed = json.loads(decoded_line)
                    except ValueError:
                        continue
                    extract_write_payloads_from_json(parsed, payloads)
        except OSError:
            continue
    return tuple(payloads), readable_count > 0


def extract_write_payloads_from_json(node: object, payloads: list[str]) -> None:
    """Recursively collect argument/command strings from mutating tool calls in a JSON transcript record."""
    if isinstance(node, list):
        for item in node:
            extract_write_payloads_from_json(item, payloads)
        return
    if not isinstance(node, dict):
        return

    tool_name = ""
    for name_key in ("name", "tool_name", "toolName", "type"):
        raw_name = node.get(name_key)
        if isinstance(raw_name, str) and raw_name.strip():
            lowered_name = raw_name.strip().lower()
            if (
                lowered_name in WRITE_TOOL_NAMES
                or lowered_name in SHELL_TOOL_NAMES
                or lowered_name in READ_ONLY_TOOL_NAMES
            ):
                tool_name = lowered_name
                break

    if tool_name in READ_ONLY_TOOL_NAMES:
        return
    if tool_name in WRITE_TOOL_NAMES:
        payloads.append(json.dumps(node, ensure_ascii=False))
        return
    if tool_name in SHELL_TOOL_NAMES:
        serialized = json.dumps(node, ensure_ascii=False)
        command_text = extract_shell_command_text(node)
        if not command_text or is_potentially_mutating_shell_command(command_text):
            payloads.append(serialized)
        return

    for child_value in node.values():
        if isinstance(child_value, (dict, list)):
            extract_write_payloads_from_json(child_value, payloads)


def unwrap_json_quoted_command(raw_value: str) -> str:
    """Unwrap Antigravity JSON-encoded string literals such as `\"cat shared/profile.md\"`."""
    current = raw_value.strip()
    for _ in range(2):
        if len(current) >= 2 and current[0] == '"' and current[-1] == '"':
            try:
                decoded = json.loads(current)
            except ValueError:
                break
            if isinstance(decoded, str):
                current = decoded.strip()
                continue
        break
    return current


def normalize_shell_command_value(raw_value: object) -> str:
    """Normalize string or argv-list shell commands (including `bash -lc <cmd>`) into plain command text."""
    if isinstance(raw_value, str):
        return unwrap_json_quoted_command(raw_value)
    if isinstance(raw_value, list):
        tokens = [str(token) for token in raw_value if isinstance(token, str) and token]
        if not tokens:
            return ""
        shell_basename = Path(tokens[0]).name.lower()
        if shell_basename in {"sh", "bash", "zsh", "dash", "fish", "cmd", "cmd.exe"}:
            for index, token in enumerate(tokens[1:], 1):
                if token in {"-c", "-lc", "-cl", "/c", "/C"} and index + 1 < len(tokens):
                    return unwrap_json_quoted_command(tokens[index + 1])
        return shlex.join(tokens)
    return ""


def extract_shell_command_text(node: dict[str, object]) -> str:
    """Extract command text from common shell tool call JSON shapes across all 4 harnesses."""
    for direct_key in ("command", "cmd", "CommandLine", "script"):
        normalized = normalize_shell_command_value(node.get(direct_key))
        if normalized:
            return normalized
    for container_key in ("action", "input", "arguments", "args", "parameters"):
        container = node.get(container_key)
        if isinstance(container, str) and container.strip():
            try:
                decoded = json.loads(container)
            except ValueError:
                return unwrap_json_quoted_command(container)
            if isinstance(decoded, dict):
                nested = extract_shell_command_text(decoded)
                if nested:
                    return nested
            elif isinstance(decoded, (str, list)):
                normalized = normalize_shell_command_value(decoded)
                if normalized:
                    return normalized
        elif isinstance(container, dict):
            nested = extract_shell_command_text(container)
            if nested:
                return nested
    return ""


def is_potentially_mutating_shell_command(command_text: str) -> bool:
    """Return `False` for unambiguous read-only shell commands (`cat`, `rg`, `git status/diff/log`)."""
    stripped = command_text.strip()
    if not stripped:
        return False
    if SHELL_MUTATION_OPERATOR_RE.search(stripped):
        return True
    return not bool(READ_ONLY_SHELL_PREFIX_RE.match(stripped))


def normalize_slashes_for_path_match(text: str) -> str:
    """Collapse escaped or native backslashes to forward slashes for cross-platform JSON path matching."""
    return re.sub(r"\\+", "/", text)


def path_referenced_in_write_payloads(
    path_str: str,
    resolved_target: Path,
    write_payloads: Sequence[str],
) -> bool:
    """Return `True` when `path_str` is targeted by an `Auditor` write/edit/mutating-shell payload."""
    if not write_payloads:
        return False
    resolved_path = Path(path_str)
    normalized_full = normalize_slashes_for_path_match(path_str)
    tokens: list[str] = [normalized_full]
    relative_posix = ""
    with suppress(ValueError):
        relative_posix = resolved_path.relative_to(resolved_target).as_posix()
        if relative_posix and relative_posix not in tokens:
            tokens.append(relative_posix)
    if relative_posix and "/" in relative_posix:
        parent_suffix = f"{resolved_path.parent.name}/{resolved_path.name}"
        if parent_suffix not in tokens:
            tokens.append(parent_suffix)
    elif resolved_path.name and resolved_path.name not in tokens:
        tokens.append(resolved_path.name)

    case_insensitive = os.name == "nt" or (
        len(normalized_full) >= 2 and normalized_full[0].isalpha() and normalized_full[1] == ":"
    )
    match_tokens = [token.lower() for token in tokens] if case_insensitive else tokens
    for payload in write_payloads:
        normalized_payload = normalize_slashes_for_path_match(payload)
        haystack = normalized_payload.lower() if case_insensitive else normalized_payload
        if any(token in haystack for token in match_tokens):
            return True
    return False
