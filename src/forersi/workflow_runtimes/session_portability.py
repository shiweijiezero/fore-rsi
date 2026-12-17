# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Cross-machine session directory relocation and continuously self-contained portable snapshots.

Ensures any `<output_dir>/<session>/` directory remains self-contained and location-independent on
disk at all times without separate export or import subcommands:
- External `--task` Markdown files, external directory-based `--workflow` specs, external `#0`
  baseline checkouts, and external CLI transcripts are snapshotted into `<session>/` automatically
  so copying `<session>/` directly (even mid-run or after an abrupt host crash) never orphans them.
- Opening or referencing `<session>/` across machines, OS users, or filesystems (via `--session` or
  `--reference` with a session name or directory path) automatically strips stale foreign-host locks
  and transient markers, rebases `runtime/workflow.json`, `runtime/active_workflow.json`,
  `runtime/subworkflows.json`, and `explorations/lineage.sqlite3` `code_workspace_path` entries,
  repairs dangling `workspaces/*/.git` worktree links, and reconciles host-local CLI conversations.
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import tempfile
from collections.abc import Mapping, Sequence
from contextlib import closing, suppress
from dataclasses import dataclass
from pathlib import Path

from loguru import logger

from forersi.agent_runtimes import HARNESS_STORAGE_DIRS, get_agent_runtime_class
from forersi.config import WorkflowConfig
from forersi.utils.paths import remove_directory_tree, replace_path, write_private_text
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS
from forersi.workflow_runtimes.run_state import WorkflowState
from forersi.workflow_runtimes.session_git_repair import repair_relocated_git_workspaces
from forersi.workflow_runtimes.session_location import (
    HOST_LOCATION_MARKER_NAME,
    PORTABLE_ACTIVE_WORKFLOW_DIR_NAME,
    PORTABLE_BASELINE_META_NAME,
    PORTABLE_BASELINE_WORKSPACE_NAME,
    PORTABLE_TASK_FILENAME,
    PORTABLE_WORKFLOW_DIR_NAME,
    detect_unmarked_session_relocation,
    is_directory_usable_for_cache,
    is_inside,
    is_valid_terminal_session_name,
    rebase_nested_session_paths,
    rebase_session_internal_path,
    rebase_task_file_path,
    rebase_workflow_spec,
    rebase_workspace_path_string,
    resolve_archived_workflow_source,
    resolve_local_workflow_spec_dir,
)

__all__ = [
    "ResolvedSessionTarget",
    "inspect_cli_session_target",
    "materialize_cli_session_target",
    "rebase_relocated_session_directory",
    "resolve_cli_session_target",
    "snapshot_active_workflow_overlay",
    "snapshot_external_baseline_workspace",
    "snapshot_portable_harness_storage",
    "snapshot_portable_session_assets",
]

PORTABLE_WORKFLOW_IGNORE = (
    ".git",
    ".venv",
    "venv",
    "node_modules",
    "build",
    "dist",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
)
TRANSIENT_RELOCATED_RUNTIME_NAMES = frozenset(
    {
        ".resume-request",
        ".stop-request",
        ".workflow-switch",
        ".watchdog-audit-active",
        ".coordinator-prompts.jsonl",
        ".quota-auto-resume.json",
        ".host-guardian.json",
        ".host-crash-recovery.json",
        ".workflow-boot.log",
    }
)


@dataclass(frozen=True)
class ResolvedSessionTarget:
    """Read-only resolution of a CLI `--session` or `--reference` argument before disk mutation."""

    session_name: str
    output_dir: Path
    session_directory: Path
    saved_record_exists: bool
    bind_storage: bool = True
    explicit_directory: bool = False
    rebase_on_materialize: bool = False
    stale_bound_output: Path | None = None


def inspect_cli_session_target(
    raw_session: str | None,
    output_dir: Path,
    *,
    bindings: Mapping[str, Path] | None = None,
    explicit_output_dir: bool = False,
    allow_new_directory: bool = False,
    bind_storage: bool = True,
) -> ResolvedSessionTarget:
    """Inspect `--session` or `--reference` (`name | dir_path`) without rebasing files or mutating SQLite.

    Pure read-only target resolution flow:
        classify `raw_session`
            +-- `None` (`Config.DEFAULT_SESSION_NAME`) --> check `sessions.sqlite3` binding vs `output_dir`
            +-- explicit directory path (`/`, `\\`, `~`, `.`)
            |       --> verify directory (or `allow_new_directory`), terminal leaf name, & collision rules
            +-- bare session name
                    --> check `<output_dir>/<name>` --> `sessions.sqlite3` binding --> `<cwd>/<name>`
        --> return `ResolvedSessionTarget` (committed later by `materialize_cli_session_target`)
    """
    from forersi.config import Config
    from forersi.sessions.manager import read_session_bindings

    resolved_output = output_dir.expanduser().resolve()
    active_bindings = read_session_bindings() if bindings is None else bindings
    if raw_session is None:
        default_name = Config.DEFAULT_SESSION_NAME
        bound_default = active_bindings.get(default_name)
        if bound_default is not None:
            resolved_bound = bound_default.resolve()
            bound_dir = (resolved_bound / default_name).resolve()
            if (
                bound_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
            ).is_file():
                if not explicit_output_dir or resolved_bound == resolved_output:
                    return ResolvedSessionTarget(
                        session_name=default_name,
                        output_dir=resolved_bound,
                        session_directory=bound_dir,
                        saved_record_exists=True,
                        bind_storage=bind_storage,
                    )
                if bind_storage:
                    raise ValueError(
                        f"Session {default_name!r} is already bound to {bound_dir}; "
                        "omit --output-dir to open that session, choose a new --session name, "
                        "or delete the existing session first."
                    )
        default_dir = (resolved_output / default_name).resolve()
        default_record = (
            default_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        )
        return ResolvedSessionTarget(
            session_name=default_name,
            output_dir=resolved_output,
            session_directory=default_dir,
            saved_record_exists=default_record.is_file(),
            bind_storage=bind_storage,
            rebase_on_materialize=default_record.is_file(),
            stale_bound_output=(
                bound_default
                if bind_storage
                and bound_default is not None
                and not (
                    bound_default.resolve()
                    / default_name
                    / WorkflowConfig.RUNTIME_DIR_NAME
                    / WorkflowConfig.SESSION_RECORD_NAME
                ).is_file()
                else None
            ),
        )

    cleaned = raw_session.strip()
    if not cleaned:
        raise ValueError("--session cannot be empty.")
    expanded = Path(cleaned).expanduser()
    is_explicit_path = (
        "/" in cleaned or "\\" in cleaned or cleaned in {".", ".."} or expanded.is_absolute()
    )
    if is_explicit_path:
        if expanded.is_symlink():
            raise ValueError(f"Session path cannot be a symbolic link: {expanded}")
        if expanded.exists() and not expanded.is_dir():
            raise ValueError(f"Session path is not a directory: {expanded}")
        resolved_directory = expanded.resolve()
        leaf_name = resolved_directory.name
        if not leaf_name or Path(leaf_name).name != leaf_name:
            raise ValueError(f"Invalid session directory path: {raw_session!r}")
        if bind_storage and not is_valid_terminal_session_name(leaf_name):
            raise ValueError(
                f"Directory name {leaf_name!r} is not a valid ForeRSI session name "
                "(use 1-64 ASCII letters, numbers, '.', '_', or '-', excluding 'help'; "
                f"rename {resolved_directory} first)."
            )
        parent_directory = resolved_directory.parent.resolve()
        record_file = (
            resolved_directory
            / WorkflowConfig.RUNTIME_DIR_NAME
            / WorkflowConfig.SESSION_RECORD_NAME
        )
        if (
            not record_file.is_file()
            and resolved_directory.exists()
            and (
                not allow_new_directory
                or cleaned in {".", ".."}
                or any(resolved_directory.iterdir())
            )
        ):
            raise ValueError(
                f"Directory {resolved_directory} is not a ForeRSI session "
                f"(missing runtime/{WorkflowConfig.SESSION_RECORD_NAME})."
            )
        stale_bound: Path | None = None
        if bind_storage:
            bound_output = active_bindings.get(leaf_name)
            if bound_output is not None and bound_output.resolve() != parent_directory:
                bound_record = (
                    bound_output.resolve()
                    / leaf_name
                    / WorkflowConfig.RUNTIME_DIR_NAME
                    / WorkflowConfig.SESSION_RECORD_NAME
                )
                if bound_record.is_file():
                    raise ValueError(
                        f"Session {leaf_name!r} already exists at {bound_output.resolve() / leaf_name}; "
                        f"rename {resolved_directory} or delete the existing session first."
                    )
                stale_bound = bound_output
        return ResolvedSessionTarget(
            session_name=leaf_name,
            output_dir=parent_directory,
            session_directory=resolved_directory,
            saved_record_exists=record_file.is_file(),
            bind_storage=bind_storage,
            explicit_directory=True,
            rebase_on_materialize=record_file.is_file(),
            stale_bound_output=stale_bound,
        )

    if bind_storage and not is_valid_terminal_session_name(cleaned):
        raise ValueError(
            f"Session name {cleaned!r} may only contain ASCII letters, numbers, '.', '_', "
            "and '-' (1-64 characters, excluding 'help')."
        )

    stale_bound_plain: Path | None = None
    bound_output = active_bindings.get(cleaned)
    if bound_output is not None:
        resolved_bound = bound_output.resolve()
        bound_session_dir = (resolved_bound / cleaned).resolve()
        if (
            bound_session_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        ).is_file():
            if not explicit_output_dir or resolved_bound == resolved_output:
                return ResolvedSessionTarget(
                    session_name=cleaned,
                    output_dir=resolved_bound,
                    session_directory=bound_session_dir,
                    saved_record_exists=True,
                    bind_storage=bind_storage,
                )
            if bind_storage:
                raise ValueError(
                    f"Session {cleaned!r} is already bound to {bound_session_dir}; "
                    "omit --output-dir to open that session, choose a new --session name, "
                    "or delete the existing session first."
                )
        elif bind_storage:
            stale_bound_plain = bound_output

    output_candidate = (resolved_output / cleaned).resolve()
    if (
        output_candidate / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
    ).is_file():
        return ResolvedSessionTarget(
            session_name=cleaned,
            output_dir=resolved_output,
            session_directory=output_candidate,
            saved_record_exists=True,
            bind_storage=bind_storage,
            rebase_on_materialize=True,
            stale_bound_output=stale_bound_plain,
        )

    if not explicit_output_dir:
        cwd_candidate = (Path.cwd() / cleaned).resolve()
        if (
            cwd_candidate / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        ).is_file():
            parent_directory = cwd_candidate.parent.resolve()
            return ResolvedSessionTarget(
                session_name=cleaned,
                output_dir=parent_directory,
                session_directory=cwd_candidate,
                saved_record_exists=True,
                bind_storage=bind_storage,
                rebase_on_materialize=True,
                stale_bound_output=stale_bound_plain,
            )

    return ResolvedSessionTarget(
        session_name=cleaned,
        output_dir=resolved_output,
        session_directory=output_candidate,
        saved_record_exists=False,
        bind_storage=bind_storage,
        stale_bound_output=stale_bound_plain,
    )


def materialize_cli_session_target(
    target: ResolvedSessionTarget,
    *,
    cache_dir: Path | None = None,
) -> tuple[str, Path]:
    """Commit relocated-session rebasing and optional `sessions.sqlite3` bindings."""
    from forersi.sessions.manager import bind_session_storage, unbind_session_storage

    if target.bind_storage and target.stale_bound_output is not None:
        unbind_session_storage(target.session_name, target.stale_bound_output)
    if target.saved_record_exists and target.rebase_on_materialize:
        rebase_relocated_session_directory(
            target.session_directory,
            output_dir=target.output_dir,
            cache_dir=cache_dir,
        )
        if target.bind_storage:
            bind_session_storage(target.session_name, target.output_dir)
    return target.session_name, target.output_dir


def resolve_cli_session_target(
    raw_session: str | None,
    output_dir: Path,
    *,
    cache_dir: Path | None = None,
    explicit_output_dir: bool = False,
    allow_new_directory: bool = False,
    bind_storage: bool = True,
) -> tuple[str, Path]:
    """Resolve `--session` or `--reference` (`name | dir_path`) on disk.

    Resolution flow:
        `inspect_cli_session_target` (pure read-only target verification)
            --> `materialize_cli_session_target` (rebase relocated paths + optional SQLite bind)
    """
    inspected = inspect_cli_session_target(
        raw_session,
        output_dir,
        explicit_output_dir=explicit_output_dir,
        allow_new_directory=allow_new_directory,
        bind_storage=bind_storage,
    )
    return materialize_cli_session_target(inspected, cache_dir=cache_dir)


def rebase_relocated_session_directory(
    session_directory: Path,
    *,
    output_dir: Path | None = None,
    cache_dir: Path | None = None,
    force: bool = False,
) -> bool:
    """Rebase persisted paths, SQLite workspaces, worktree `.git` links, and harness IDs if relocated.

    Rebasing flow:
        check `<session>/runtime/.host-location.json` against `(hostname, session_root)`
            +-- matches & `!force` --> return `False` in `<1 ms`
            +-- missing / mismatch / `force`:
                --> rewrite `runtime/workflow.json` (`session_name`, foreign PIDs, `task`, `cache_dir`, `workflow_spec`)
                --> clean foreign-host transient markers/locks (`clean_relocated_transient_markers`)
                --> rebase `active_workflow.json`, `subworkflows.json`, and `lineage.sqlite3` workspace paths
                --> repair `workspaces/*/.git` worktree links (preserving parent-child Git ancestry)
                --> invoke `AgentRuntime.reconcile_relocated_storage` across all installed adapters
                --> stamp `<session>/runtime/.host-location.json`
    """
    if not session_directory.is_dir():
        return False
    session_root = session_directory.resolve()
    runtime_directory = session_root / WorkflowConfig.RUNTIME_DIR_NAME
    record_file = runtime_directory / WorkflowConfig.SESSION_RECORD_NAME
    if not record_file.is_file():
        return False

    marker_file = runtime_directory / HOST_LOCATION_MARKER_NAME
    current_hostname = (
        os.uname().nodename if hasattr(os, "uname") else os.environ.get("COMPUTERNAME", "")
    )
    host_identifier = f"{current_hostname}:{session_root}"
    prior_marker_location: str | None = None
    if marker_file.is_file():
        with suppress(OSError, UnicodeError, json.JSONDecodeError):
            parsed_marker = json.loads(marker_file.read_text(encoding="utf-8"))
            if isinstance(parsed_marker, dict) and isinstance(
                parsed_marker.get("host_location"), str
            ):
                prior_marker_location = parsed_marker["host_location"]
                if not force and prior_marker_location == host_identifier:
                    return False

    output_root = (output_dir or session_root.parent).resolve()
    fallback_cache = (
        cache_dir.resolve() if cache_dir is not None else (output_root.parent / "cache").resolve()
    )

    try:
        original_stat = record_file.stat()
        record = json.loads(record_file.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return False
    if not isinstance(record, dict):
        return False

    # Break import cycle with `workflow_runtimes.workflow_runner`.
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    name_changed = record.get("session_name") != session_root.name
    relocated_copy = (
        force
        or name_changed
        or (
            prior_marker_location != host_identifier
            if prior_marker_location is not None
            else detect_unmarked_session_relocation(session_root, record)
        )
    )

    record_changed = False
    if name_changed:
        record["session_name"] = session_root.name
        record_changed = True

    is_ssh_mirror = bool(
        isinstance(record.get("remote_ssh_target"), str) and record["remote_ssh_target"]
    )
    raw_state = str(record.get("state") or "")
    if is_ssh_mirror:
        for process_key in ("pid", "process_created_at", "standby_pid", "standby_created_at"):
            if process_key in record:
                record.pop(process_key, None)
                record_changed = True
    elif relocated_copy:
        if raw_state == WorkflowState.RUNNING.value:
            record["state"] = WorkflowState.STOPPED.value
            record.setdefault("paused_at", original_stat.st_mtime_ns / 1_000_000_000.0)
            record_changed = True
        for process_key in ("pid", "process_created_at", "standby_pid", "standby_created_at"):
            if process_key in record:
                record.pop(process_key, None)
                record_changed = True
    else:
        # Un-relocated local session: preserve dead-PID `state == "running"` records untouched so
        # `WorkflowRunner.observe_workflow_state` classifies local crashes as `INTERRUPTED`.
        if "standby_pid" in record or "standby_created_at" in record:
            standby_live = WorkflowRunner.has_valid_process_identity(
                record.get("standby_pid"), record.get("standby_created_at")
            ) and (
                WorkflowRunner.matching_workflow_process(
                    int(record["standby_pid"]), float(record["standby_created_at"])
                )
                is not None
            )
            if not standby_live:
                record.pop("standby_pid", None)
                record.pop("standby_created_at", None)
                record_changed = True

    saved_working_dir = record.get("working_directory")
    if (
        isinstance(saved_working_dir, str)
        and saved_working_dir
        and not Path(saved_working_dir).is_dir()
    ):
        record["working_directory"] = str(Path.cwd().resolve())
        record_changed = True

    saved_cache = record.get("cache_dir")
    effective_cache = fallback_cache
    if isinstance(saved_cache, str) and saved_cache:
        if not force and not relocated_copy and is_directory_usable_for_cache(saved_cache):
            effective_cache = Path(saved_cache).expanduser().resolve()
        elif str(fallback_cache) != saved_cache:
            record["cache_dir"] = str(fallback_cache)
            record_changed = True

    saved_task = record.get("task")
    if isinstance(saved_task, str) and saved_task:
        rebased_internal_task = rebase_session_internal_path(saved_task, session_root)
        if rebased_internal_task != saved_task and Path(rebased_internal_task).is_file():
            resolved_internal_task = str(Path(rebased_internal_task).resolve())
            if resolved_internal_task != saved_task:
                record["task"] = resolved_internal_task
                record_changed = True
        else:
            task_candidate = Path(saved_task).expanduser()
            should_rebase_task = not task_candidate.is_file() or (
                relocated_copy and not is_inside(task_candidate, session_root)
            )
            if should_rebase_task:
                rebased_task = rebase_task_file_path(
                    saved_task,
                    session_root=session_root,
                    prefer_portable=relocated_copy,
                )
                if rebased_task is not None and str(rebased_task) != saved_task:
                    record["task"] = str(rebased_task)
                    record_changed = True

    workflow_name = str(record.get("workflow_name") or WorkflowConfig.DEFAULT_WORKFLOW_NAME)
    workflow_source_map: dict[str, str] = {}
    if not is_ssh_mirror:
        saved_spec = str(record.get("workflow_spec") or workflow_name)
        rebased_spec = rebase_workflow_spec(
            saved_spec,
            fallback_workflow_name=workflow_name,
            session_root=session_root,
            output_root=output_root,
            prefer_portable=relocated_copy,
        )
        rebased_spec_dir = resolve_local_workflow_spec_dir(rebased_spec)
        mapped_host_target = str(rebased_spec_dir) if rebased_spec_dir is not None else rebased_spec
        if saved_spec and mapped_host_target and saved_spec != mapped_host_target:
            register_workflow_source_alias(workflow_source_map, saved_spec, mapped_host_target)
        if rebased_spec != saved_spec:
            record["workflow_spec"] = rebased_spec
            record_changed = True

    raw_references = record.get("references")
    if isinstance(raw_references, list):
        rebased_references: list[dict[str, str]] = []
        references_changed = False
        for reference_entry in raw_references:
            if not isinstance(reference_entry, dict):
                continue
            reference_name = str(reference_entry.get("name") or "").strip()
            reference_dir = str(reference_entry.get("directory") or "").strip()
            if not reference_name:
                continue
            sibling_reference_dir = (output_root / reference_name).resolve()
            is_foreign_ref = (
                os.name != "nt"
                and (
                    "\\" in reference_dir
                    or (
                        len(reference_dir) >= 2
                        and reference_dir[0].isalpha()
                        and reference_dir[1] == ":"
                    )
                )
            ) or (
                os.name == "nt"
                and reference_dir.startswith("/")
                and not reference_dir.startswith("//")
            )
            candidate_reference_dir = (
                Path(reference_dir).expanduser() if reference_dir and not is_foreign_ref else Path()
            )
            if (
                relocated_copy
                and sibling_reference_dir.is_dir()
                and sibling_reference_dir != session_root
            ):
                resolved_sibling_str = str(sibling_reference_dir)
                rebased_references.append(
                    {"name": reference_name, "directory": resolved_sibling_str}
                )
                if resolved_sibling_str != reference_dir:
                    references_changed = True
            elif reference_dir and not is_foreign_ref and candidate_reference_dir.is_dir():
                rebased_references.append(
                    {"name": reference_name, "directory": str(candidate_reference_dir.resolve())}
                )
            elif sibling_reference_dir.is_dir() and sibling_reference_dir != session_root:
                rebased_references.append(
                    {
                        "name": reference_name,
                        "directory": str(sibling_reference_dir),
                    }
                )
                references_changed = True
            else:
                from forersi.sessions.manager import resolve_session_storage

                bound_reference_dir: Path | None = None
                with suppress(OSError, sqlite3.Error):
                    bound_root = resolve_session_storage(reference_name, output_root).resolve()
                    candidate_bound = (bound_root / reference_name).resolve()
                    if candidate_bound.is_dir():
                        bound_reference_dir = candidate_bound
                if bound_reference_dir is not None:
                    rebased_references.append(
                        {"name": reference_name, "directory": str(bound_reference_dir)}
                    )
                    references_changed = True
                else:
                    rebased_references.append({"name": reference_name, "directory": reference_dir})
        if references_changed:
            record["references"] = rebased_references
            record_changed = True

    if record_changed:
        with suppress(OSError):
            write_private_text(record_file, json.dumps(record, indent=2, ensure_ascii=False) + "\n")
            os.utime(record_file, ns=(original_stat.st_atime_ns, original_stat.st_mtime_ns))

    if relocated_copy and not is_ssh_mirror:
        clean_relocated_transient_markers(runtime_directory)

    if not is_ssh_mirror:
        rebase_workflow_archive_history(
            session_root,
            workflow_source_map=workflow_source_map,
        )
        rebase_active_workflow_record(
            session_root,
            output_root=output_root,
            fallback_workflow_name=workflow_name,
            prefer_portable_overlay=relocated_copy,
            workflow_source_map=workflow_source_map,
        )
    rebase_workflow_checkpoint_file(
        session_root,
        output_root=output_root,
        relocated_copy=relocated_copy,
        rebased_references=(
            record.get("references") if isinstance(record.get("references"), list) else None
        ),
    )
    rebase_pending_audit_baseline(
        session_root,
        output_root=output_root,
        relocated_copy=relocated_copy,
        rebased_references=(
            record.get("references") if isinstance(record.get("references"), list) else None
        ),
    )
    has_portable_baseline = (
        session_root / WorkflowConfig.WORKSPACES_DIR_NAME / PORTABLE_BASELINE_WORKSPACE_NAME
    ).is_dir()
    rebase_subworkflow_records(
        session_root,
        cache_dir=effective_cache,
        force=force or relocated_copy,
    )
    rebase_lineage_workspaces(
        session_root,
        prefer_portable_baseline=relocated_copy,
        workflow_source_map=workflow_source_map,
        output_root=output_root,
    )
    if not is_ssh_mirror:
        repair_relocated_git_workspaces(
            session_root,
            cache_dir=effective_cache,
            isolate_external_worktrees=(
                force or name_changed or (relocated_copy and has_portable_baseline)
            ),
        )
        reconcile_relocated_harness_storage(session_root)

    with suppress(OSError):
        write_private_text(
            marker_file,
            json.dumps({"host_location": host_identifier}, ensure_ascii=False) + "\n",
        )
    return True


def snapshot_portable_session_assets(
    session_directory: Path,
    *,
    task_path: Path | None = None,
    workflow_spec: str | None = None,
) -> None:
    """Snapshot external `task_path` and directory-based `workflow_spec` inside `<session>/runtime/`."""
    session_root = session_directory.resolve()
    runtime_directory = session_root / WorkflowConfig.RUNTIME_DIR_NAME
    if task_path is not None:
        source_task = task_path.expanduser()
        portable_task = runtime_directory / "task" / PORTABLE_TASK_FILENAME
        if source_task.is_file():
            with suppress(OSError):
                if not portable_task.is_file() or source_task.resolve() != portable_task.resolve():
                    portable_task.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                    write_private_text(portable_task, source_task.read_text(encoding="utf-8"))

    if workflow_spec:
        spec_directory = resolve_local_workflow_spec_dir(workflow_spec)
        if spec_directory is not None and not is_inside(spec_directory, session_root):
            portable_workflow = runtime_directory / PORTABLE_WORKFLOW_DIR_NAME
            copy_portable_directory_atomic(
                spec_directory,
                portable_workflow,
                session_root=session_root,
                replace_existing=True,
                mark_git_pointer=False,
            )

    snapshot_active_workflow_overlay(session_root)
    snapshot_external_baseline_workspace(session_root)
    snapshot_portable_harness_storage(session_root)
    current_hostname = (
        os.uname().nodename if hasattr(os, "uname") else os.environ.get("COMPUTERNAME", "")
    )
    with suppress(OSError):
        runtime_directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        write_private_text(
            runtime_directory / HOST_LOCATION_MARKER_NAME,
            json.dumps(
                {"host_location": f"{current_hostname}:{session_root}"},
                ensure_ascii=False,
            )
            + "\n",
        )


def snapshot_active_workflow_overlay(session_directory: Path) -> Path | None:
    """Snapshot an external `.workflow-switch` `active_workflow.json` directory into `runtime/portable_active_workflow`."""
    session_root = session_directory.resolve()
    runtime_directory = session_root / WorkflowConfig.RUNTIME_DIR_NAME
    active_path = runtime_directory / "active_workflow.json"
    portable_active = runtime_directory / PORTABLE_ACTIVE_WORKFLOW_DIR_NAME
    if not active_path.is_file():
        return None
    try:
        payload = json.loads(active_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    if payload.get("status") != "active":
        if portable_active.exists():
            remove_directory_tree(portable_active, ignore_errors=True)
        return None
    raw_workflow_dir = str(payload.get("workflow_dir") or "").strip()
    spec_directory = resolve_local_workflow_spec_dir(raw_workflow_dir)
    if spec_directory is None or is_inside(spec_directory, session_root):
        return None
    return copy_portable_directory_atomic(
        spec_directory,
        portable_active,
        session_root=session_root,
        replace_existing=True,
        mark_git_pointer=False,
    )


def snapshot_external_baseline_workspace(session_directory: Path) -> Path | None:
    """Stage or refresh an external `#0` `code_workspace_path` into `workspaces/0-portable`.

    Refreshes `0-portable` whenever `#0` is reworked in-node or transitions to `status == 'mature'`,
    then short-circuits in O(1) once `#0` is settled as `'mature'` unless `#0`'s record changes.
    """
    session_root = session_directory.resolve()
    database_path = session_root / "explorations" / "lineage.sqlite3"
    if not database_path.is_file():
        return None
    raw_baseline_path = ""
    baseline_status = ""
    with (
        suppress(sqlite3.Error),
        closing(sqlite3.connect(database_path, timeout=5.0)) as connection,
    ):
        row = connection.execute(
            "SELECT status, code_workspace_path FROM explorations WHERE exploration_id = '0'"
        ).fetchone()
        if row:
            baseline_status = str(row[0] or "").strip()
            if row[1]:
                raw_baseline_path = str(row[1]).strip()
    if not raw_baseline_path:
        return None
    source_directory = Path(raw_baseline_path).expanduser()
    if not source_directory.is_dir() or is_inside(source_directory, session_root):
        return None

    resolved_source = source_directory.resolve()
    portable_target = (
        session_root / WorkflowConfig.WORKSPACES_DIR_NAME / PORTABLE_BASELINE_WORKSPACE_NAME
    )
    meta_path = session_root / WorkflowConfig.RUNTIME_DIR_NAME / PORTABLE_BASELINE_META_NAME
    baseline_record_mtime_ns = baseline_record_mtime(session_root)
    saved_meta: dict[str, object] = {}
    if meta_path.is_file():
        with suppress(OSError, UnicodeError, json.JSONDecodeError):
            parsed_meta = json.loads(meta_path.read_text(encoding="utf-8"))
            if isinstance(parsed_meta, dict):
                saved_meta = parsed_meta

    if (
        portable_target.is_dir()
        and baseline_status == "mature"
        and saved_meta.get("settled_mature") is True
        and saved_meta.get("source") == str(resolved_source)
        and saved_meta.get("record_mtime_ns") == baseline_record_mtime_ns
    ):
        return None

    current_signature = compute_portable_source_signature(
        resolved_source,
        session_root=session_root,
    )
    if (
        portable_target.is_dir()
        and saved_meta.get("source") == str(resolved_source)
        and saved_meta.get("signature") == current_signature
    ):
        if baseline_status == "mature" and saved_meta.get("settled_mature") is not True:
            with suppress(OSError):
                meta_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                write_private_text(
                    meta_path,
                    json.dumps(
                        {
                            "source": str(resolved_source),
                            "settled_mature": True,
                            "record_mtime_ns": baseline_record_mtime_ns,
                            "signature": current_signature,
                        },
                        ensure_ascii=False,
                    )
                    + "\n",
                )
        return None

    copied = copy_portable_directory_atomic(
        resolved_source,
        portable_target,
        session_root=session_root,
        replace_existing=True,
        mark_git_pointer=(resolved_source / ".git").exists(),
    )
    if copied is not None:
        with suppress(OSError):
            meta_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            write_private_text(
                meta_path,
                json.dumps(
                    {
                        "source": str(resolved_source),
                        "settled_mature": baseline_status == "mature",
                        "record_mtime_ns": baseline_record_mtime_ns,
                        "signature": current_signature,
                    },
                    ensure_ascii=False,
                )
                + "\n",
            )
    return copied


def snapshot_portable_harness_storage(session_directory: Path) -> None:
    """Snapshot external native CLI transcripts into `session_directory` and any child `subworkflows/*`."""
    session_root = session_directory.resolve()
    root_runtime = session_root / WorkflowConfig.RUNTIME_DIR_NAME
    root_marker = root_runtime / HOST_LOCATION_MARKER_NAME
    if (root_runtime / WorkflowConfig.SESSION_RECORD_NAME).is_file() and not root_marker.is_file():
        current_hostname = (
            os.uname().nodename if hasattr(os, "uname") else os.environ.get("COMPUTERNAME", "")
        )
        with suppress(OSError):
            write_private_text(
                root_marker,
                json.dumps(
                    {"host_location": f"{current_hostname}:{session_root}"},
                    ensure_ascii=False,
                )
                + "\n",
            )
    workflow_targets = [session_root]
    subworkflows_root = session_root / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
    if subworkflows_root.is_dir():
        with suppress(OSError):
            for child_dir in sorted(subworkflows_root.iterdir()):
                if child_dir.is_dir():
                    workflow_targets.append(child_dir.resolve())

    for target_dir in workflow_targets:
        harnesses_root = (
            target_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.HARNESSES_DIR_NAME
        )
        for harness_key, storage_subdir in HARNESS_STORAGE_DIRS.items():
            if harness_key == "codex" or (harnesses_root / storage_subdir).is_dir():
                with suppress(Exception):
                    get_agent_runtime_class(harness_key).snapshot_portable_storage(target_dir)


def collect_portable_excluded_roots(resolved_source: Path, session_root: Path) -> list[Path]:
    """Return ForeRSI session/output/cache roots that sit strictly inside `resolved_source`."""
    resolved_session = session_root.resolve()
    candidates: list[Path] = [resolved_session]
    output_root = resolved_session.parent.resolve()
    candidates.append(output_root)

    record_file = (
        resolved_session / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
    )
    with suppress(OSError, UnicodeError, json.JSONDecodeError):
        if record_file.is_file():
            raw_record = json.loads(record_file.read_text(encoding="utf-8"))
            if isinstance(raw_record, dict):
                saved_cache = raw_record.get("cache_dir")
                if isinstance(saved_cache, str) and saved_cache.strip():
                    candidates.append(Path(saved_cache).expanduser().resolve())
    sibling_cache = (output_root.parent / "cache").resolve()
    if any((sibling_cache / subdir).exists() for subdir in ("repos", "workflows", "build", "envs")):
        candidates.append(sibling_cache)

    excluded_roots: list[Path] = []
    for candidate_root in candidates:
        if (
            candidate_root != resolved_source
            and is_inside(candidate_root, resolved_source)
            and candidate_root not in excluded_roots
        ):
            excluded_roots.append(candidate_root)
    return excluded_roots


def copy_portable_directory_atomic(
    source_directory: Path,
    target_directory: Path,
    *,
    session_root: Path,
    replace_existing: bool,
    mark_git_pointer: bool,
) -> Path | None:
    """Atomically snapshot `source_directory` into `target_directory`, honoring `.gitignore` and excluding nested ForeRSI `outputs/`/`cache/`."""
    resolved_source = source_directory.expanduser().resolve()
    excluded_roots = collect_portable_excluded_roots(resolved_source, session_root)

    ignored_names = frozenset(PORTABLE_WORKFLOW_IGNORE)
    relative_files = enumerate_portable_relative_files(
        resolved_source,
        excluded_roots=excluded_roots,
        ignored_names=ignored_names,
    )

    staging_parent: Path | None = None
    try:
        target_directory.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        staging_parent = Path(
            tempfile.mkdtemp(
                prefix=f".stage-{target_directory.name}-",
                dir=str(target_directory.parent),
            )
        )
        staged_target = staging_parent / target_directory.name
        staged_target.mkdir(mode=0o700, parents=True, exist_ok=True)
        for relative_posix in relative_files:
            source_file = resolved_source / relative_posix
            if source_file.is_symlink() or not source_file.is_file():
                continue
            with suppress(OSError):
                destination_file = staged_target / relative_posix
                destination_file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                shutil.copy2(source_file, destination_file)
        if mark_git_pointer:
            write_private_text(
                staged_target / ".git",
                "gitdir: ./portable-external-baseline\n",
            )
        if replace_existing and target_directory.exists():
            remove_directory_tree(target_directory, ignore_errors=True)
        if not target_directory.exists():
            replace_path(staged_target, target_directory)
            return target_directory
        return None
    except OSError:
        return None
    finally:
        if staging_parent is not None:
            remove_directory_tree(staging_parent, ignore_errors=True)


def enumerate_portable_relative_files(
    resolved_source: Path,
    *,
    excluded_roots: list[Path],
    ignored_names: frozenset[str],
) -> list[str]:
    """Return sorted relative POSIX file paths under `resolved_source`, honoring `.gitignore` and `excluded_roots`."""
    if (resolved_source / ".git").exists():
        with suppress(OSError, subprocess.SubprocessError):
            listed_process = subprocess.run(
                [
                    "git",
                    "-C",
                    str(resolved_source),
                    "ls-files",
                    "--cached",
                    "--others",
                    "--exclude-standard",
                    "-z",
                ],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=15,
                check=False,
                creationflags=BACKGROUND_PROCESS_FLAGS,
            )
            if listed_process.returncode == 0:
                selected_git_paths: list[str] = []
                seen_paths: set[str] = set()
                for raw_entry in listed_process.stdout.split(b"\x00"):
                    if not raw_entry:
                        continue
                    relative_posix = raw_entry.decode("utf-8", errors="surrogateescape").replace(
                        "\\", "/"
                    )
                    if relative_posix in seen_paths:
                        continue
                    parts = relative_posix.split("/")
                    if any(part in ("", ".", "..") or part in ignored_names for part in parts):
                        continue
                    candidate_file = resolved_source / relative_posix
                    if candidate_file.is_symlink() or not candidate_file.is_file():
                        continue
                    if any(is_inside(candidate_file, excluded) for excluded in excluded_roots):
                        continue
                    seen_paths.add(relative_posix)
                    selected_git_paths.append(relative_posix)
                selected_git_paths.sort()
                return selected_git_paths

    walked_paths: list[str] = []
    with suppress(OSError):
        for walk_root, directory_names, file_names in os.walk(resolved_source, followlinks=False):
            current_root = Path(walk_root)
            if any(is_inside(current_root, excluded) for excluded in excluded_roots):
                directory_names[:] = []
                continue
            directory_names[:] = [
                directory_name
                for directory_name in sorted(directory_names)
                if directory_name not in ignored_names
                and not (current_root / directory_name).is_symlink()
                and not any(
                    is_inside(current_root / directory_name, excluded)
                    for excluded in excluded_roots
                )
            ]
            for file_name in sorted(file_names):
                if file_name in ignored_names:
                    continue
                candidate_file = current_root / file_name
                if candidate_file.is_symlink():
                    continue
                if any(is_inside(candidate_file, excluded) for excluded in excluded_roots):
                    continue
                walked_paths.append(candidate_file.relative_to(resolved_source).as_posix())
    return walked_paths


def clean_relocated_transient_markers(runtime_directory: Path) -> None:
    """Remove foreign-host transient request, guardian, watcher, and lock files from `runtime_directory`."""
    if not runtime_directory.is_dir():
        return
    with suppress(OSError):
        for entry in runtime_directory.iterdir():
            if entry.is_dir():
                continue
            entry_name = entry.name
            if (
                entry_name in TRANSIENT_RELOCATED_RUNTIME_NAMES
                or entry_name.startswith(".stop-")
                or entry_name.endswith(".lock")
            ):
                with suppress(OSError):
                    entry.unlink(missing_ok=True)


def rebase_active_workflow_record(
    session_root: Path,
    *,
    output_root: Path,
    fallback_workflow_name: str,
    prefer_portable_overlay: bool = False,
    workflow_source_map: dict[str, str] | None = None,
) -> None:
    """Rebase or retire broken cross-machine paths in `<session>/runtime/active_workflow.json`."""
    runtime_dir = session_root / WorkflowConfig.RUNTIME_DIR_NAME
    active_path = runtime_dir / "active_workflow.json"
    if not active_path.is_file():
        return
    try:
        payload = json.loads(active_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return
    if not isinstance(payload, dict):
        return
    changed = False
    workflow_dir = str(payload.get("workflow_dir") or "").strip()
    rebased_internal_dir = (
        rebase_session_internal_path(workflow_dir, session_root) if workflow_dir else ""
    )
    portable_active = runtime_dir / PORTABLE_ACTIVE_WORKFLOW_DIR_NAME
    should_rebase_active_dir = bool(
        workflow_dir
        and (
            not Path(workflow_dir).is_dir()
            or (
                rebased_internal_dir != workflow_dir
                and not is_inside(Path(workflow_dir).expanduser(), session_root)
            )
            or (
                prefer_portable_overlay
                and (portable_active / "workflow.py").is_file()
                and not is_inside(Path(workflow_dir), session_root)
            )
        )
    )
    if should_rebase_active_dir:
        internal_dir_resolved = (
            resolve_local_workflow_spec_dir(rebased_internal_dir)
            if rebased_internal_dir != workflow_dir
            else None
        )
        resolved_dir = (
            internal_dir_resolved
            if internal_dir_resolved is not None
            else (
                portable_active.resolve()
                if prefer_portable_overlay and (portable_active / "workflow.py").is_file()
                else resolve_relocated_active_overlay_dir(
                    workflow_dir,
                    session_root=session_root,
                    output_root=output_root,
                    fallback_workflow_name=fallback_workflow_name,
                )
            )
        )
        if resolved_dir is not None:
            if workflow_source_map is not None:
                register_workflow_source_alias(workflow_source_map, workflow_dir, str(resolved_dir))
            if str(resolved_dir) != workflow_dir:
                payload["workflow_dir"] = str(resolved_dir)
                changed = True
        else:
            with suppress(OSError):
                active_path.unlink(missing_ok=True)
            return
    elif (
        workflow_dir
        and workflow_source_map is not None
        and (portable_active / "workflow.py").is_file()
    ):
        register_workflow_source_alias(
            workflow_source_map, workflow_dir, str(portable_active.resolve())
        )
    host_spec = str(payload.get("host_workflow_spec") or "").strip()
    if host_spec:
        rebased_host = rebase_workflow_spec(
            host_spec,
            fallback_workflow_name=fallback_workflow_name,
            session_root=session_root,
            output_root=output_root,
            prefer_portable=prefer_portable_overlay,
        )
        if rebased_host != host_spec:
            payload["host_workflow_spec"] = rebased_host
            changed = True
    if changed:
        with suppress(OSError):
            write_private_text(
                active_path, json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
            )


def register_workflow_source_alias(
    workflow_source_map: dict[str, str],
    raw_source: str,
    target_source: str,
) -> None:
    """Index normalized directory and `workflow.py` forms of `raw_source -> target_source`."""
    cleaned = raw_source.strip()
    if not cleaned or not target_source:
        return
    workflow_source_map[cleaned] = target_source
    stripped = cleaned.replace("\\", "/").rstrip("/")
    workflow_source_map[stripped] = target_source
    if stripped.endswith("/workflow.py"):
        workflow_source_map[stripped[: -len("/workflow.py")]] = target_source
    else:
        workflow_source_map[f"{stripped}/workflow.py"] = target_source


def rebase_workflow_archive_history(
    session_root: Path,
    *,
    workflow_source_map: dict[str, str],
) -> None:
    """Rebase `runtime/workflow_archive/history.jsonl` and index archived workflow directory aliases."""
    history_path = (
        session_root / WorkflowConfig.RUNTIME_DIR_NAME / "workflow_archive" / "history.jsonl"
    )
    if not history_path.is_file():
        return
    try:
        raw_lines = history_path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeError):
        return
    updated_lines: list[str] = []
    changed = False
    for raw_line in raw_lines:
        stripped = raw_line.strip()
        if not stripped:
            continue
        try:
            entry = json.loads(stripped)
        except json.JSONDecodeError:
            updated_lines.append(stripped)
            continue
        if not isinstance(entry, dict):
            updated_lines.append(stripped)
            continue
        archived_raw = str(entry.get("archived_workflow_dir") or "").strip()
        if archived_raw:
            rebased_archived = rebase_session_internal_path(archived_raw, session_root)
            if rebased_archived != archived_raw:
                entry["archived_workflow_dir"] = rebased_archived
                changed = True
            prev_spec = str(entry.get("previous_workflow_spec") or "").strip()
            if prev_spec and Path(rebased_archived).is_dir():
                register_workflow_source_alias(workflow_source_map, prev_spec, rebased_archived)
        next_raw = str(entry.get("next_workflow_dir") or "").strip()
        if next_raw:
            rebased_next = rebase_session_internal_path(next_raw, session_root)
            if rebased_next != next_raw:
                entry["next_workflow_dir"] = rebased_next
                changed = True
        updated_lines.append(json.dumps(entry, ensure_ascii=False))
    if changed:
        with suppress(OSError):
            write_private_text(
                history_path,
                "\n".join(updated_lines) + "\n",
                newline="\n",
            )


def rebase_workflow_checkpoint_file(
    session_root: Path,
    *,
    output_root: Path,
    relocated_copy: bool,
    rebased_references: Sequence[object] | None = None,
) -> None:
    """Rebase session-internal and co-relocated session paths inside `runtime/workflow/checkpoint.json`."""
    checkpoint_path = (
        session_root
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "checkpoint.json"
    )
    if not checkpoint_path.is_file():
        return
    try:
        payload = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return
    if not isinstance(payload, dict):
        return
    changed = False

    def rebase_external_session_ref(raw_ref: str) -> str:
        cleaned = raw_ref.strip()
        if not cleaned:
            return raw_ref
        normalized = cleaned.replace("\\", "/").rstrip("/")
        leaf_name = normalized.rsplit("/", 1)[-1].strip()
        is_foreign_ref = (
            os.name != "nt"
            and (
                "\\" in cleaned
                or (len(cleaned) >= 2 and cleaned[0].isalpha() and cleaned[1] == ":")
            )
        ) or (os.name == "nt" and cleaned.startswith("/") and not cleaned.startswith("//"))
        looks_like_path = is_foreign_ref or "/" in normalized
        if leaf_name and leaf_name not in {".", ".."}:
            should_relocate = (
                relocated_copy or is_foreign_ref or not Path(cleaned).expanduser().is_dir()
            )
            sibling = (output_root / leaf_name).resolve()
            if sibling != session_root and sibling.is_dir() and should_relocate:
                return str(sibling) if looks_like_path else leaf_name
            from forersi.sessions.manager import resolve_session_storage

            with suppress(OSError, sqlite3.Error):
                bound_root = resolve_session_storage(leaf_name, output_root).resolve()
                bound_dir = (bound_root / leaf_name).resolve()
                if bound_dir != session_root and bound_dir.is_dir() and should_relocate:
                    return str(bound_dir)
        return raw_ref

    raw_target_session = payload.get("target_session")
    if isinstance(raw_target_session, str) and raw_target_session.strip():
        rebased_target = rebase_external_session_ref(raw_target_session)
        if (
            rebased_target == raw_target_session
            and rebased_references
            and isinstance(rebased_references[0], dict)
        ):
            first_ref_dir = str(rebased_references[0].get("directory") or "").strip()
            if (
                first_ref_dir
                and Path(first_ref_dir).is_dir()
                and (relocated_copy or not Path(raw_target_session).expanduser().is_dir())
            ):
                rebased_target = str(Path(first_ref_dir).resolve())
        if rebased_target != raw_target_session:
            payload["target_session"] = rebased_target
            changed = True

    raw_active_inner = payload.get("active_inner_session")
    if isinstance(raw_active_inner, str) and raw_active_inner.strip():
        rebased_active_inner = rebase_external_session_ref(raw_active_inner)
        if rebased_active_inner != raw_active_inner:
            payload["active_inner_session"] = rebased_active_inner
            changed = True

    raw_managed_inner = payload.get("managed_inner_sessions")
    if isinstance(raw_managed_inner, list):
        rebased_managed = [
            rebase_external_session_ref(item) if isinstance(item, str) else item
            for item in raw_managed_inner
        ]
        if rebased_managed != raw_managed_inner:
            payload["managed_inner_sessions"] = rebased_managed
            changed = True

    raw_candidate_inner = payload.get("candidate_inner_sessions")
    if isinstance(raw_candidate_inner, dict):
        rebased_candidate_map: dict[str, object] = {}
        for cand_id, raw_list in raw_candidate_inner.items():
            if isinstance(raw_list, list):
                rebased_candidate_map[str(cand_id)] = [
                    rebase_external_session_ref(item) if isinstance(item, str) else item
                    for item in raw_list
                ]
            else:
                rebased_candidate_map[str(cand_id)] = raw_list
        if rebased_candidate_map != raw_candidate_inner:
            payload["candidate_inner_sessions"] = rebased_candidate_map
            changed = True

    raw_retired = payload.get("retired_records")
    if isinstance(raw_retired, dict):
        rebased_retired: dict[str, list[str]] = {}
        retired_changed = False
        for member_name, raw_paths in raw_retired.items():
            if not isinstance(raw_paths, list):
                continue
            member_paths: list[str] = []
            for raw_item in raw_paths:
                if not isinstance(raw_item, str):
                    continue
                rebased_item = rebase_session_internal_path(raw_item, session_root)
                if rebased_item != raw_item:
                    retired_changed = True
                if rebased_item not in member_paths:
                    member_paths.append(rebased_item)
            rebased_retired[str(member_name)] = member_paths
        if retired_changed:
            payload["retired_records"] = rebased_retired
            changed = True

    raw_cycle = payload.get("pending_cycle_state")
    if isinstance(raw_cycle, dict):
        rebased_cycle = rebase_nested_session_paths(raw_cycle, session_root)
        if rebased_cycle != raw_cycle:
            payload["pending_cycle_state"] = rebased_cycle
            changed = True

    if relocated_copy:
        raw_interrupted = payload.get("interrupted_runs")
        if isinstance(raw_interrupted, dict):
            for run_entry in raw_interrupted.values():
                if isinstance(run_entry, dict):
                    if run_entry.get("pid") is not None:
                        run_entry["pid"] = None
                        changed = True
                    if run_entry.get("pid_created_at") is not None:
                        run_entry["pid_created_at"] = None
                        changed = True

    if changed:
        with suppress(OSError):
            write_private_text(
                checkpoint_path,
                json.dumps(payload, indent=2, ensure_ascii=False) + "\n",
            )


def rebase_pending_audit_baseline(
    session_root: Path,
    *,
    output_root: Path,
    relocated_copy: bool,
    rebased_references: Sequence[object] | None = None,
) -> None:
    """Rebase absolute host paths inside `runtime/workflow/pending_audit_baseline/manifest.json` on relocation."""
    baseline_root = (
        session_root
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "pending_audit_baseline"
    )
    manifest_file = baseline_root / "manifest.json"
    if not manifest_file.is_file():
        return
    try:
        payload = json.loads(manifest_file.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return
    if not isinstance(payload, dict):
        return

    raw_target = str(payload.get("target_directory") or "").strip()
    new_target_root: Path | None = None
    if session_root.parent.name == WorkflowConfig.SUBWORKFLOWS_DIR_NAME:
        new_target_root = session_root.parent.parent.resolve()
    elif rebased_references and isinstance(rebased_references[0], dict):
        ref_directory = str(rebased_references[0].get("directory") or "").strip()
        if ref_directory and Path(ref_directory).is_dir():
            new_target_root = Path(ref_directory).resolve()
    if new_target_root is None and raw_target:
        normalized_old = raw_target.replace("\\", "/").rstrip("/")
        leaf_name = normalized_old.rsplit("/", 1)[-1].strip()
        if leaf_name and (relocated_copy or not Path(raw_target).is_dir()):
            sibling_target = (output_root / leaf_name).resolve()
            if sibling_target.is_dir():
                new_target_root = sibling_target
    if new_target_root is None and raw_target and Path(raw_target).is_dir():
        new_target_root = Path(raw_target).resolve()

    normalized_old_prefix = raw_target.replace("\\", "/").rstrip("/")

    def rebase_baseline_path(raw_path: str) -> str:
        if new_target_root is not None:
            normalized_entry = raw_path.replace("\\", "/")
            if normalized_old_prefix and (
                normalized_entry == normalized_old_prefix
                or normalized_entry.startswith(normalized_old_prefix + "/")
            ):
                suffix = normalized_entry[len(normalized_old_prefix) :].lstrip("/")
                return str((new_target_root / suffix).resolve()) if suffix else str(new_target_root)
            rebased_target_internal = rebase_session_internal_path(raw_path, new_target_root)
            if rebased_target_internal != raw_path:
                return rebased_target_internal
        return rebase_session_internal_path(raw_path, session_root)

    changed = False
    expected_backup_dir = str((baseline_root / "backups").resolve())
    if payload.get("backup_directory") != expected_backup_dir:
        payload["backup_directory"] = expected_backup_dir
        changed = True
    if new_target_root is not None and payload.get("target_directory") != str(new_target_root):
        payload["target_directory"] = str(new_target_root)
        changed = True

    for dict_key in ("digests", "git_workspaces"):
        raw_mapping = payload.get(dict_key)
        if isinstance(raw_mapping, dict):
            rebased_mapping = {
                rebase_baseline_path(str(entry_key)): entry_value
                for entry_key, entry_value in raw_mapping.items()
            }
            if rebased_mapping != raw_mapping:
                payload[dict_key] = rebased_mapping
                changed = True

    for list_key in ("non_git_workspaces", "deleted_git_paths"):
        raw_items = payload.get(list_key)
        if isinstance(raw_items, list):
            rebased_items = [rebase_baseline_path(str(item)) for item in raw_items if item]
            if rebased_items != raw_items:
                payload[list_key] = rebased_items
                changed = True

    raw_offsets = payload.get("auditor_transcript_offsets")
    if isinstance(raw_offsets, dict):
        rebased_offsets = {
            rebase_session_internal_path(str(transcript_key), session_root): offset_value
            for transcript_key, offset_value in raw_offsets.items()
        }
        if rebased_offsets != raw_offsets:
            payload["auditor_transcript_offsets"] = rebased_offsets
            changed = True

    if changed:
        with suppress(OSError):
            write_private_text(
                manifest_file,
                json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
            )


def resolve_relocated_active_overlay_dir(
    raw_workflow_dir: str,
    *,
    session_root: Path,
    output_root: Path,
    fallback_workflow_name: str,
) -> Path | None:
    """Resolve a relocated `.workflow-switch` `workflow_dir` via sibling workspaces or `portable_active_workflow`."""
    normalized = raw_workflow_dir.replace("\\", "/")
    parts = [part for part in normalized.split("/") if part]
    if "workspaces" in parts:
        workspaces_index = len(parts) - 1 - parts[::-1].index("workspaces")
        if workspaces_index >= 1 and workspaces_index + 1 < len(parts):
            owner_session = parts[workspaces_index - 1]
            candidate_leaf = parts[workspaces_index + 1]
            trailing_parts = parts[workspaces_index + 2 :]
            sibling_base = output_root / owner_session / "workspaces" / candidate_leaf
            sibling_target = (
                sibling_base.joinpath(*trailing_parts) if trailing_parts else sibling_base
            )
            resolved_sibling = resolve_local_workflow_spec_dir(str(sibling_target))
            if resolved_sibling is not None:
                return resolved_sibling
    portable_active = (
        session_root / WorkflowConfig.RUNTIME_DIR_NAME / PORTABLE_ACTIVE_WORKFLOW_DIR_NAME
    )
    if (portable_active / "workflow.py").is_file():
        return portable_active.resolve()
    rebased = rebase_workflow_spec(
        raw_workflow_dir,
        fallback_workflow_name=fallback_workflow_name,
        session_root=session_root,
        output_root=output_root,
    )
    return resolve_local_workflow_spec_dir(rebased)


def baseline_record_mtime(session_root: Path) -> int:
    """Return `mtime_ns` of `<session>/explorations/0-*/record.md` (or `0` when absent)."""
    explorations_dir = session_root / "explorations"
    if not explorations_dir.is_dir():
        return 0
    with suppress(OSError):
        for entry in explorations_dir.iterdir():
            if entry.is_dir() and (entry.name == "0" or entry.name.startswith("0-")):
                record_md = entry / "record.md"
                if record_md.is_file():
                    return int(record_md.stat().st_mtime_ns)
    return 0


def compute_portable_source_signature(
    resolved_source: Path,
    *,
    session_root: Path,
) -> list[int]:
    """Compute `[file_count, total_bytes, xor_digest]` across portable `#0` files during baseline setup."""
    excluded_roots = collect_portable_excluded_roots(resolved_source, session_root)
    relative_files = enumerate_portable_relative_files(
        resolved_source,
        excluded_roots=excluded_roots,
        ignored_names=frozenset(PORTABLE_WORKFLOW_IGNORE),
    )
    file_count = 0
    total_bytes = 0
    digest = 0
    for relative_posix in relative_files:
        candidate = resolved_source / relative_posix
        with suppress(OSError):
            if candidate.is_symlink() or not candidate.is_file():
                continue
            stat = candidate.stat()
            file_count += 1
            total_bytes += int(stat.st_size)
            path_hash = sum((idx + 1) * ord(ch) for idx, ch in enumerate(relative_posix))
            digest ^= (
                (int(stat.st_mtime_ns) * 1_000_003) ^ (int(stat.st_size) * 97_531) ^ path_hash
            ) & ((1 << 63) - 1)
    return [file_count, total_bytes, digest]


def rebase_subworkflow_records(
    session_root: Path,
    *,
    cache_dir: Path,
    force: bool = False,
) -> None:
    """Rebase `<session>/runtime/subworkflows.json` and nested `<session>/subworkflows/*` directories."""
    subworkflows_root = session_root / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
    subworkflows_record = (
        session_root / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SUBWORKFLOWS_RECORD_NAME
    )
    if subworkflows_record.is_file():
        try:
            payload = json.loads(subworkflows_record.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            payload = None
        if isinstance(payload, dict) and isinstance(payload.get("subworkflows"), list):
            changed = False
            for entry in payload["subworkflows"]:
                if not isinstance(entry, dict):
                    continue
                sub_name = str(entry.get("name") or "").strip()
                raw_directory = str(entry.get("directory") or "").strip()
                if not sub_name:
                    continue
                local_subworkflow = (subworkflows_root / sub_name).resolve()
                normalized_raw = raw_directory.replace("\\", "/").rstrip("/")
                is_relocated_subworkflow_path = normalized_raw.endswith(
                    f"/{WorkflowConfig.SUBWORKFLOWS_DIR_NAME}/{sub_name}"
                )
                should_rebase_entry = (
                    not raw_directory
                    or local_subworkflow.is_dir()
                    or is_relocated_subworkflow_path
                    or not Path(raw_directory).expanduser().is_dir()
                )
                if should_rebase_entry and raw_directory != str(local_subworkflow):
                    entry["directory"] = str(local_subworkflow)
                    changed = True
            if changed:
                with suppress(OSError):
                    write_private_text(
                        subworkflows_record,
                        json.dumps(payload, indent=2, ensure_ascii=False) + "\n",
                    )
    if subworkflows_root.is_dir():
        for child_directory in sorted(subworkflows_root.iterdir()):
            if child_directory.is_dir():
                rebase_relocated_session_directory(
                    child_directory,
                    output_dir=subworkflows_root,
                    cache_dir=cache_dir,
                    force=force,
                )


def rebase_lineage_workspaces(
    session_root: Path,
    *,
    prefer_portable_baseline: bool = False,
    workflow_source_map: Mapping[str, str] | None = None,
    output_root: Path | None = None,
) -> None:
    """Rewrite relocated `code_workspace_path` and `workflow_source` entries inside `lineage.sqlite3`."""
    database_path = session_root / "explorations" / "lineage.sqlite3"
    if not database_path.is_file():
        return
    try:
        with closing(sqlite3.connect(database_path, timeout=5.0)) as connection:
            columns = {
                str(row[1])
                for row in connection.execute("PRAGMA table_info(explorations)").fetchall()
            }
            has_workflow_source = "workflow_source" in columns
            rows = connection.execute(
                "SELECT exploration_id, code_workspace_path"
                + (", workflow_source" if has_workflow_source else ", NULL")
                + " FROM explorations"
            ).fetchall()
            workspace_updates: list[tuple[str, str]] = []
            source_updates: list[tuple[str, str]] = []
            for exploration_id, raw_workspace, raw_source in rows:
                if raw_workspace:
                    rebased = rebase_workspace_path_string(
                        str(raw_workspace),
                        session_root,
                        exploration_id=str(exploration_id),
                        prefer_portable_baseline=prefer_portable_baseline,
                    )
                    if rebased and rebased != raw_workspace:
                        workspace_updates.append((rebased, str(exploration_id)))
                if has_workflow_source and isinstance(raw_source, str) and raw_source.strip():
                    rebased_source = rebase_node_workflow_source(
                        raw_source,
                        session_root=session_root,
                        prefer_portable=prefer_portable_baseline,
                        workflow_source_map=workflow_source_map or {},
                        output_root=output_root or session_root.parent,
                    )
                    if rebased_source != raw_source:
                        source_updates.append((rebased_source, str(exploration_id)))
            if workspace_updates or source_updates:
                with connection:
                    if workspace_updates:
                        connection.executemany(
                            "UPDATE explorations SET code_workspace_path = ? WHERE exploration_id = ?",
                            workspace_updates,
                        )
                    if source_updates:
                        connection.executemany(
                            "UPDATE explorations SET workflow_source = ? WHERE exploration_id = ?",
                            source_updates,
                        )
    except sqlite3.Error as error:
        logger.debug("Skipping SQLite workspace rebase for {}: {}", database_path, error)


def rebase_node_workflow_source(
    raw_source: str,
    *,
    session_root: Path,
    prefer_portable: bool,
    workflow_source_map: Mapping[str, str],
    output_root: Path,
) -> str:
    """Rebase a node's pinned `ExplorationItem.workflow_source` onto portable or archived workflow dirs."""
    cleaned = raw_source.strip()
    if not cleaned:
        return raw_source
    rebased_internal = rebase_session_internal_path(cleaned, session_root)
    if rebased_internal != cleaned:
        return rebased_internal
    looks_like_path = (
        "/" in cleaned
        or "\\" in cleaned
        or cleaned.endswith(".py")
        or (len(cleaned) >= 2 and cleaned[1] == ":")
    )
    if not looks_like_path:
        return raw_source
    local_dir = resolve_local_workflow_spec_dir(cleaned)
    if local_dir is not None and not prefer_portable and is_inside(local_dir, session_root):
        return str(local_dir)
    normalized_key = cleaned.replace("\\", "/").rstrip("/")
    if prefer_portable or local_dir is None:
        mapped = workflow_source_map.get(cleaned) or workflow_source_map.get(normalized_key)
        if mapped:
            return mapped
        archived = resolve_archived_workflow_source(session_root, cleaned)
        if archived is not None:
            return str(archived)
    if local_dir is None:
        parts = [part for part in normalized_key.split("/") if part]
        if "workspaces" in parts:
            workspace_index = len(parts) - 1 - parts[::-1].index("workspaces")
            if workspace_index >= 1 and workspace_index + 1 < len(parts):
                sibling_candidate = (
                    output_root
                    / parts[workspace_index - 1]
                    / "workspaces"
                    / parts[workspace_index + 1]
                )
                if (
                    resolved_sibling := resolve_local_workflow_spec_dir(str(sibling_candidate))
                ) is not None:
                    return str(resolved_sibling)
    return raw_source


def reconcile_relocated_harness_storage(session_root: Path) -> None:
    """Delegate relocated conversation/thread reconciliation to each installed `AgentRuntime`."""
    harnesses_root = (
        session_root / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.HARNESSES_DIR_NAME
    )
    if not harnesses_root.is_dir():
        return
    for harness_key, storage_subdir in HARNESS_STORAGE_DIRS.items():
        if (harnesses_root / storage_subdir).is_dir():
            get_agent_runtime_class(harness_key).reconcile_relocated_storage(session_root)
