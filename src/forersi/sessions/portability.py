# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Cross-machine session directory target resolution and canonical-relative relocation rebasing."""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
from collections.abc import Mapping, Sequence
from contextlib import closing, suppress
from dataclasses import dataclass
from pathlib import Path

from loguru import logger

from forersi.agent_runtimes import HARNESS_STORAGE_DIRS, get_agent_runtime_class
from forersi.config import Config, WorkflowConfig, user_state_dir
from forersi.sessions.git_repair import repair_relocated_git_workspaces
from forersi.sessions.location import (
    HOST_LOCATION_MARKER_NAME,
    PORTABLE_BASELINE_WORKSPACE_NAME,
    SESSION_CWDS_DIR_NAME,
    backup_sqlite_database,
    current_host_name,
    detect_unmarked_session_relocation,
    find_live_foreign_host_heartbeat_in_tree,
    is_directory_usable_for_cache,
    is_foreign_os_path,
    is_inside,
    is_valid_terminal_session_name,
    open_session_sqlite,
    rebase_session_internal_path,
    rebase_task_file_path,
    rebase_workflow_spec,
    rebase_workspace_path_string,
    resolve_session_agent_working_directory,
    resolve_session_path,
    split_workflow_spec_class_suffix,
    to_session_relative_path,
    win_long_path,
)
from forersi.utils.paths import (
    is_link_or_junction,
    read_json_object,
    safe_expanduser,
    write_private_text,
)
from forersi.workflow_runtimes.evaluation.report import (
    PRIVATE_EVAL_RESULTS_INDEX_FILENAME,
    private_eval_directory_for_session,
)
from forersi.workflow_runtimes.exploration_pool import sync_rebased_exploration_files
from forersi.workflow_runtimes.subworkflows import resolve_enclosing_parent_session_dir
from forersi.workflow_runtimes.types import WorkflowState

__all__ = [
    "ResolvedSessionTarget",
    "inspect_cli_session_target",
    "materialize_cli_session_target",
    "rebase_relocated_session_directory",
    "resolve_cli_session_target",
]

_TRANSIENT_RELOCATED_RUNTIME_NAMES = frozenset(
    {
        ".workflow-switch",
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
    allow_bound_fallback: bool = False,
) -> ResolvedSessionTarget:
    """Inspect `--session` or `--reference` (`name | dir_path`) without rebasing or mutating SQLite."""
    from forersi.sessions.manager import read_session_bindings

    resolved_output = safe_expanduser(output_dir).resolve()
    active_bindings = read_session_bindings() if bindings is None else bindings
    if raw_session is None:
        return _inspect_named_session_target(
            Config.DEFAULT_SESSION_NAME,
            resolved_output=resolved_output,
            active_bindings=active_bindings,
            explicit_output_dir=explicit_output_dir,
            bind_storage=bind_storage,
            allow_cwd_lookup=False,
            allow_bound_fallback=allow_bound_fallback,
        )
    cleaned = raw_session.strip()
    if not cleaned:
        raise ValueError("--session cannot be empty.")
    expanded = safe_expanduser(cleaned)
    if "/" in cleaned or "\\" in cleaned or cleaned in {".", ".."} or expanded.is_absolute():
        return _inspect_explicit_session_directory(
            raw_session,
            cleaned=cleaned,
            expanded=expanded,
            active_bindings=active_bindings,
            allow_new_directory=allow_new_directory,
            bind_storage=bind_storage,
        )
    return _inspect_named_session_target(
        cleaned,
        resolved_output=resolved_output,
        active_bindings=active_bindings,
        explicit_output_dir=explicit_output_dir,
        bind_storage=bind_storage,
        allow_cwd_lookup=True,
        allow_bound_fallback=allow_bound_fallback,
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
        _, succeeded = _rebase_relocated_session_directory_status(
            target.session_directory, output_dir=target.output_dir, cache_dir=cache_dir
        )
        if target.bind_storage:
            if not succeeded:
                raise RuntimeError(
                    f"Failed to rebase relocated session directory {target.session_directory}; "
                    "check filesystem permissions and retry."
                )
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
    allow_bound_fallback: bool = False,
) -> tuple[str, Path]:
    """Resolve `--session` or `--reference` (`name | dir_path`) on disk."""
    inspected = inspect_cli_session_target(
        raw_session,
        output_dir,
        explicit_output_dir=explicit_output_dir,
        allow_new_directory=allow_new_directory,
        bind_storage=bind_storage,
        allow_bound_fallback=allow_bound_fallback,
    )
    return materialize_cli_session_target(inspected, cache_dir=cache_dir)


def rebase_relocated_session_directory(
    session_directory: Path,
    *,
    output_dir: Path | None = None,
    cache_dir: Path | None = None,
    force: bool = False,
) -> bool:
    """Rebase persisted paths, SQLite workspaces, worktree `.git` links, and harness IDs if relocated."""
    rebased, succeeded = _rebase_relocated_session_directory_status(
        session_directory, output_dir=output_dir, cache_dir=cache_dir, force=force
    )
    return rebased and succeeded


def _rebase_relocated_session_directory_status(
    session_directory: Path,
    *,
    output_dir: Path | None = None,
    cache_dir: Path | None = None,
    force: bool = False,
) -> tuple[bool, bool]:
    """Return `(rebased, succeeded)` so callers distinguish no-op from write/repair failure."""
    if not session_directory.is_dir():
        return False, True
    session_root = session_directory.resolve()
    runtime_dir = session_root / WorkflowConfig.RUNTIME_DIR_NAME
    record_file = runtime_dir / WorkflowConfig.SESSION_RECORD_NAME
    if not record_file.is_file():
        return False, True

    if (
        not force
        and (foreign := find_live_foreign_host_heartbeat_in_tree(session_root)) is not None
    ):
        live_dir, host, pid = foreign
        if live_dir == session_root:
            raise RuntimeError(
                f"Session {session_root.name!r} is actively running on host {host!r} "
                f"(pid={pid}); stop it there before rebasing or resuming from "
                f"{current_host_name()!r}."
            )
        raise RuntimeError(
            f"Subworkflow {live_dir.name!r} in session {session_root.name!r} is actively running "
            f"on host {host!r} (pid={pid}); stop it there before rebasing or resuming from "
            f"{current_host_name()!r}."
        )

    marker_file = runtime_dir / HOST_LOCATION_MARKER_NAME
    host_id = f"{current_host_name()}:{session_root}"
    prior_marker: str | None = None
    if (parsed_marker := read_json_object(marker_file)) is not None and isinstance(
        parsed_marker.get("host_location"), str
    ):
        prior_marker = parsed_marker["host_location"]
        if not force and prior_marker == host_id:
            return False, True

    enclosing_parent = resolve_enclosing_parent_session_dir(session_root)
    enclosing_copied = False
    all_ok = True
    if enclosing_parent is not None:
        parent_rec = read_json_object(
            enclosing_parent / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        )
        prior_parent = str(parent_rec.get("session_name") or "").strip() if parent_rec else ""
        if prior_parent and prior_parent != enclosing_parent.name:
            all_ok &= _retarget_copied_parent_subworkflow_reference(
                session_root, prior_parent_name=prior_parent, new_parent_root=enclosing_parent
            )
            enclosing_copied = True

    output_root = (
        enclosing_parent.parent.resolve()
        if enclosing_parent is not None
        and (output_dir is None or output_dir.resolve() == session_root.parent)
        else (output_dir or session_root.parent).resolve()
    )
    sibling_cache = (output_root.parent / "cache").resolve()
    fallback_cache = (
        cache_dir.resolve()
        if cache_dir is not None
        else (
            sibling_cache
            if is_directory_usable_for_cache(str(sibling_cache))
            else (Path.cwd() / "cache").resolve()
        )
    )

    try:
        orig_stat = record_file.stat()
        record = json.loads(record_file.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        logger.warning("Failed reading {}: {}", record_file, error)
        return False, False
    if not isinstance(record, dict):
        return False, False

    prior_name = str(record.get("session_name") or "").strip() or None
    name_changed = prior_name != session_root.name
    copied_from_existing = _is_same_machine_copied_session(prior_marker, record, session_root)
    relocated = (
        force
        or name_changed
        or enclosing_copied
        or copied_from_existing
        or (
            prior_marker != host_id
            if prior_marker is not None
            else detect_unmarked_session_relocation(session_root, record)
        )
    )
    rec_changed, eff_cache, wf_name, is_ssh = _rebase_workflow_record_fields(
        record,
        session_root=session_root,
        output_root=output_root,
        fallback_cache=fallback_cache,
        original_mtime_ns=orig_stat.st_mtime_ns,
        force=force,
        name_changed=name_changed,
        relocated_copy=relocated,
        copied_from_existing=copied_from_existing,
        prior_session_name=prior_name,
    )
    if rec_changed and not _write_json_checked(record_file, record):
        all_ok = False

    if relocated and not is_ssh:
        _clean_relocated_transient_markers(runtime_dir)
        all_ok &= _rebase_active_workflow_record(
            session_root,
            output_root=output_root,
            fallback_workflow_name=wf_name,
            prior_session_name=prior_name,
        )
        all_ok &= _rebase_parent_outer_session_pointer(
            session_root,
            output_root=output_root,
            prefer_sibling=True,
        )

    rebased_refs = record.get("references") if isinstance(record.get("references"), list) else None
    all_ok &= _rebase_workflow_checkpoint_file(
        session_root,
        output_root=output_root,
        relocated_copy=relocated,
        rebased_references=rebased_refs,
        enclosing_parent=enclosing_parent,
        is_ssh=is_ssh,
    )
    all_ok &= _rebase_subworkflow_records(
        session_root,
        output_root=output_root,
        cache_dir=eff_cache,
        force=force or relocated,
        prior_parent_name=prior_name if name_changed else None,
    )
    all_ok &= _rebase_lineage_workspaces(
        session_root,
        prefer_portable_baseline=relocated,
    )
    if not is_ssh:
        has_portable_base = (
            session_root / WorkflowConfig.WORKSPACES_DIR_NAME / PORTABLE_BASELINE_WORKSPACE_NAME
        ).is_dir()
        all_ok &= repair_relocated_git_workspaces(
            session_root,
            cache_dir=eff_cache,
            isolate_external_worktrees=(
                force or name_changed or copied_from_existing or (relocated and has_portable_base)
            ),
        )
        all_ok &= _reconcile_relocated_harness_storage(session_root)
        if relocated:
            all_ok &= _migrate_relocated_private_eval_directory(
                prior_marker,
                session_root,
                prior_session_name=prior_name,
                copied_from_existing=copied_from_existing,
            )
        if relocated and not copied_from_existing:
            _migrate_relocated_operator_pause_state(prior_marker, session_root)

    if not all_ok:
        logger.warning(
            "Skipping {} stamp for {} because rebase hit write/repair errors.",
            HOST_LOCATION_MARKER_NAME,
            session_root,
        )
        return False, False
    stamped = _write_json_checked(marker_file, {"host_location": host_id}, compact=True)
    return stamped, stamped


# ------------------------------------------------------------------
# CLI target inspection helpers
# ------------------------------------------------------------------


def _inspect_explicit_session_directory(
    raw_session: str,
    *,
    cleaned: str,
    expanded: Path,
    active_bindings: Mapping[str, Path],
    allow_new_directory: bool,
    bind_storage: bool,
) -> ResolvedSessionTarget:
    if expanded.is_symlink():
        raise ValueError(f"Session path cannot be a symbolic link: {expanded}")
    if expanded.exists() and not expanded.is_dir():
        raise ValueError(f"Session path is not a directory: {expanded}")
    resolved_dir = expanded.resolve()
    leaf = resolved_dir.name
    if not leaf or Path(leaf).name != leaf:
        raise ValueError(f"Invalid session directory path: {raw_session!r}")
    if bind_storage and not is_valid_terminal_session_name(leaf):
        raise ValueError(
            f"Directory name {leaf!r} is not a valid ForeRSI session name "
            "(use 1-64 ASCII letters, numbers, '.', '_', or '-', excluding 'help'; "
            f"rename {resolved_dir} first)."
        )
    parent_dir = resolved_dir.parent.resolve()
    rec_file = resolved_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
    if (
        not rec_file.is_file()
        and resolved_dir.exists()
        and (not allow_new_directory or cleaned in {".", ".."} or any(resolved_dir.iterdir()))
    ):
        raise ValueError(
            f"Directory {resolved_dir} is not a ForeRSI session "
            f"(missing runtime/{WorkflowConfig.SESSION_RECORD_NAME})."
        )
    stale_bound: Path | None = None
    bound_out = active_bindings.get(leaf)
    if bound_out is not None and bound_out.resolve() != parent_dir:
        bound_rec = (
            bound_out.resolve()
            / leaf
            / WorkflowConfig.RUNTIME_DIR_NAME
            / WorkflowConfig.SESSION_RECORD_NAME
        )
        if bound_rec.is_file():
            if bind_storage:
                raise ValueError(
                    f"Session {leaf!r} already exists at {bound_out.resolve() / leaf}; "
                    f"rename {resolved_dir} or delete the existing session first."
                )
        else:
            stale_bound = bound_out
    return ResolvedSessionTarget(
        session_name=leaf,
        output_dir=parent_dir,
        session_directory=resolved_dir,
        saved_record_exists=rec_file.is_file(),
        bind_storage=bind_storage,
        explicit_directory=True,
        rebase_on_materialize=rec_file.is_file(),
        stale_bound_output=stale_bound,
    )


def _inspect_named_session_target(
    session_name: str,
    *,
    resolved_output: Path,
    active_bindings: Mapping[str, Path],
    explicit_output_dir: bool,
    bind_storage: bool,
    allow_cwd_lookup: bool,
    allow_bound_fallback: bool = False,
) -> ResolvedSessionTarget:
    if bind_storage and not is_valid_terminal_session_name(session_name):
        raise ValueError(
            f"Session name {session_name!r} may only contain ASCII letters, numbers, '.', '_', "
            "and '-' (1-64 characters, excluding 'help')."
        )
    stale_bound: Path | None = None
    live_bound: ResolvedSessionTarget | None = None
    if (bound_out := active_bindings.get(session_name)) is not None:
        resolved_bound = bound_out.resolve()
        bound_dir = (resolved_bound / session_name).resolve()
        if (
            bound_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        ).is_file():
            if not explicit_output_dir or resolved_bound == resolved_output:
                return ResolvedSessionTarget(
                    session_name=session_name,
                    output_dir=resolved_bound,
                    session_directory=bound_dir,
                    saved_record_exists=True,
                    bind_storage=bind_storage,
                )
            if bind_storage:
                raise ValueError(
                    f"Session {session_name!r} is already bound to {bound_dir}; "
                    "omit --output-dir to open that session, choose a new --session name, "
                    "or delete the existing session first."
                )
            if allow_bound_fallback:
                live_bound = ResolvedSessionTarget(
                    session_name=session_name,
                    output_dir=resolved_bound,
                    session_directory=bound_dir,
                    saved_record_exists=True,
                    bind_storage=bind_storage,
                )
        else:
            stale_bound = bound_out

    out_cand = (resolved_output / session_name).resolve()
    if (out_cand / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME).is_file():
        return ResolvedSessionTarget(
            session_name=session_name,
            output_dir=resolved_output,
            session_directory=out_cand,
            saved_record_exists=True,
            bind_storage=bind_storage,
            rebase_on_materialize=True,
            stale_bound_output=stale_bound,
        )
    if live_bound is not None:
        return live_bound
    if allow_cwd_lookup and not explicit_output_dir:
        cwd_cand = (Path.cwd() / session_name).resolve()
        if (
            cwd_cand / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        ).is_file():
            return ResolvedSessionTarget(
                session_name=session_name,
                output_dir=cwd_cand.parent.resolve(),
                session_directory=cwd_cand,
                saved_record_exists=True,
                bind_storage=bind_storage,
                rebase_on_materialize=True,
                stale_bound_output=stale_bound,
            )
    return ResolvedSessionTarget(
        session_name=session_name,
        output_dir=resolved_output,
        session_directory=out_cand,
        saved_record_exists=False,
        bind_storage=bind_storage,
        stale_bound_output=stale_bound,
    )


# ------------------------------------------------------------------
# Stage helpers: checked JSON writes and slim artifact rebasers
# ------------------------------------------------------------------


def _write_json_checked(path: Path, payload: object, *, compact: bool = False) -> bool:
    try:
        text = (
            json.dumps(payload, ensure_ascii=False)
            if compact
            else json.dumps(payload, indent=2, ensure_ascii=False)
        )
        write_private_text(path, text + "\n")
        return True
    except OSError as error:
        logger.warning("Failed writing {}: {}", path, error)
        return False


def _migrate_relocated_operator_pause_state(
    prior_marker: str | None,
    session_root: Path,
) -> None:
    """Move `<user_state_dir>/operator_pause/<old_hash>.json` when a session directory moves on this host."""
    if not prior_marker:
        return
    prefix = f"{current_host_name()}:"
    if not prior_marker.startswith(prefix):
        return
    raw_prior = prior_marker.removeprefix(prefix).strip()
    if not raw_prior or is_foreign_os_path(raw_prior):
        return
    with suppress(OSError, ValueError):
        prior_path = safe_expanduser(raw_prior).resolve()
        if prior_path == session_root or prior_path.exists():
            return
        from forersi.workflow_runtimes.monitoring.budget_pacing import operator_pause_state_path

        old_state = operator_pause_state_path(prior_path)
        if not old_state.is_file():
            return
        new_state = operator_pause_state_path(session_root)
        if not new_state.is_file():
            new_state.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            write_private_text(new_state, old_state.read_text(encoding="utf-8"))
        old_state.unlink(missing_ok=True)


_SQLITE_SIDECAR_SUFFIXES = ("-wal", "-shm", "-journal")
_SQLITE_FILE_SUFFIXES = frozenset({".sqlite3", ".sqlite", ".db"})


def _copy_private_eval_tree_safely(source_root: Path, dest_root: Path) -> None:
    """Copy `source_root` into `dest_root` without escaping symlinks, using `sqlite3.backup()` for DBs."""
    boundary = source_root.resolve()
    win_long_path(dest_root).mkdir(mode=0o700, parents=True, exist_ok=True)

    def _copy_dir(current_src: Path, current_dst: Path, ancestors: frozenset[Path]) -> None:
        win_long_path(current_dst).mkdir(mode=0o700, parents=True, exist_ok=True)
        for entry in sorted(current_src.iterdir()):
            if entry.name.endswith(_SQLITE_SIDECAR_SUFFIXES):
                continue
            target = current_dst / entry.name
            if is_link_or_junction(entry):
                try:
                    resolved_link = entry.resolve(strict=True)
                except OSError:
                    continue
                if not resolved_link.is_relative_to(boundary):
                    continue
                if resolved_link.is_dir():
                    if resolved_link in ancestors or current_src.is_relative_to(resolved_link):
                        continue
                    _copy_dir(resolved_link, target, ancestors | {resolved_link})
                elif resolved_link.is_file() and not target.exists():
                    if resolved_link.suffix.lower() in _SQLITE_FILE_SUFFIXES:
                        backup_sqlite_database(resolved_link, target)
                    else:
                        shutil.copy2(win_long_path(resolved_link), win_long_path(target))
            elif entry.is_dir():
                resolved_sub = entry.resolve()
                if resolved_sub in ancestors:
                    continue
                _copy_dir(entry, target, ancestors | {resolved_sub})
            elif entry.is_file() and not target.exists():
                if entry.suffix.lower() in _SQLITE_FILE_SUFFIXES:
                    backup_sqlite_database(entry, target)
                else:
                    shutil.copy2(win_long_path(entry), win_long_path(target))

    _copy_dir(boundary, dest_root, frozenset({boundary}))


def _rebase_private_eval_results_jsonl(old_priv: Path, new_priv: Path) -> bool:
    """Rewrite `hidden_detail_paths` inside `new_priv/results_index.jsonl` from `old_priv` onto `new_priv`."""
    results_path = new_priv / PRIVATE_EVAL_RESULTS_INDEX_FILENAME
    if not results_path.is_file():
        return True
    try:
        raw_lines = win_long_path(results_path).read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeError) as error:
        logger.warning("Failed reading {}: {}", results_path, error)
        return False
    resolved_old = old_priv.resolve()
    resolved_new = new_priv.resolve()
    changed = False
    rebuilt_lines: list[str] = []
    for line in raw_lines:
        stripped = line.strip()
        if not stripped:
            continue
        try:
            payload = json.loads(stripped)
        except json.JSONDecodeError:
            rebuilt_lines.append(line)
            continue
        if isinstance(payload, dict) and isinstance(
            raw_paths := payload.get("hidden_detail_paths"), list
        ):
            next_paths: list[object] = []
            row_changed = False
            for item in raw_paths:
                if not isinstance(item, str) or not (cleaned := item.strip()):
                    next_paths.append(item)
                    continue
                if not is_foreign_os_path(cleaned):
                    with suppress(OSError, ValueError):
                        cand = safe_expanduser(cleaned)
                        if cand.is_absolute():
                            resolved_cand = cand.resolve()
                            if resolved_cand.is_relative_to(resolved_old):
                                rel_posix = resolved_cand.relative_to(resolved_old).as_posix()
                                next_paths.append(rel_posix)
                                row_changed = True
                                continue
                            if resolved_cand.is_relative_to(resolved_new):
                                rel_posix = resolved_cand.relative_to(resolved_new).as_posix()
                                if rel_posix != cleaned:
                                    next_paths.append(rel_posix)
                                    row_changed = True
                                    continue
                next_paths.append(item)
            if row_changed:
                payload["hidden_detail_paths"] = next_paths
                changed = True
                rebuilt_lines.append(json.dumps(payload, ensure_ascii=False))
                continue
        rebuilt_lines.append(line)
    if not changed:
        return True
    try:
        write_private_text(results_path, "\n".join(rebuilt_lines) + "\n")
        return True
    except OSError as error:
        logger.warning("Failed rebasing {}: {}", results_path, error)
        return False


def _migrate_relocated_private_eval_directory(
    prior_marker: str | None,
    session_root: Path,
    *,
    prior_session_name: str | None,
    copied_from_existing: bool,
) -> bool:
    """Relocate or copy sibling `.private_eval/<session>/` when a session directory moves or forks."""
    prior_session_path: Path | None = None
    if prior_marker:
        prefix = f"{current_host_name()}:"
        if prior_marker.startswith(prefix):
            raw_prior = prior_marker.removeprefix(prefix).strip()
            if raw_prior and not is_foreign_os_path(raw_prior):
                with suppress(OSError, ValueError):
                    candidate = safe_expanduser(raw_prior).resolve()
                    if candidate != session_root:
                        prior_session_path = candidate
    if (
        prior_session_path is None
        and prior_session_name
        and prior_session_name != session_root.name
        and "/" not in prior_session_name
        and "\\" not in prior_session_name
    ):
        prior_session_path = (session_root.parent / prior_session_name).resolve()
    if prior_session_path is None or prior_session_path == session_root:
        return True

    old_priv = private_eval_directory_for_session(prior_session_path)
    new_priv = private_eval_directory_for_session(session_root)
    if old_priv == new_priv or not old_priv.is_dir():
        return True

    is_copy = copied_from_existing or prior_session_path.exists()
    try:
        win_long_path(new_priv.parent).mkdir(mode=0o700, parents=True, exist_ok=True)
        if is_copy:
            _copy_private_eval_tree_safely(old_priv, new_priv)
        elif not new_priv.exists():
            same_device = False
            with suppress(OSError):
                same_device = (
                    win_long_path(old_priv).stat().st_dev
                    == win_long_path(new_priv.parent).stat().st_dev
                )
            if same_device:
                try:
                    os.rename(str(win_long_path(old_priv)), str(win_long_path(new_priv)))
                except OSError:
                    _copy_private_eval_tree_safely(old_priv, new_priv)
                    shutil.rmtree(win_long_path(old_priv), ignore_errors=True)
            else:
                _copy_private_eval_tree_safely(old_priv, new_priv)
                shutil.rmtree(win_long_path(old_priv), ignore_errors=True)
            with suppress(OSError):
                if old_priv.parent.is_dir() and not any(old_priv.parent.iterdir()):
                    old_priv.parent.rmdir()
        else:
            _copy_private_eval_tree_safely(old_priv, new_priv)
    except (OSError, sqlite3.Error) as error:
        logger.warning(
            "Failed migrating private eval directory {} -> {}: {}", old_priv, new_priv, error
        )
        return False
    return _rebase_private_eval_results_jsonl(old_priv, new_priv)


def _is_same_machine_copied_session(
    prior_marker: str | None,
    record: Mapping[str, object],
    session_root: Path,
) -> bool:
    """Return True when the original session directory still exists at a different path on this host."""
    if prior_marker:
        prefix = f"{current_host_name()}:"
        if prior_marker.startswith(prefix):
            raw_prior = prior_marker.removeprefix(prefix).strip()
            if raw_prior and not is_foreign_os_path(raw_prior):
                with suppress(OSError):
                    prior_path = safe_expanduser(raw_prior).resolve()
                    if prior_path.is_dir() and prior_path != session_root:
                        return True
    candidate_uuid = str(record.get("session_uuid") or "").strip()
    if candidate_uuid and "/" not in candidate_uuid and "\\" not in candidate_uuid:
        owner_file = (
            user_state_dir() / SESSION_CWDS_DIR_NAME / candidate_uuid / ".owner.json"
        ).resolve()
        owner_payload = read_json_object(owner_file)
        raw_owner = owner_payload.get("session_dir") if isinstance(owner_payload, dict) else None
        if isinstance(raw_owner, str) and raw_owner.strip() and not is_foreign_os_path(raw_owner):
            with suppress(OSError):
                owner_path = safe_expanduser(raw_owner.strip()).resolve()
                if owner_path.is_dir() and owner_path != session_root:
                    return True
    return False


def _rebase_workflow_record_fields(
    record: dict[str, object],
    *,
    session_root: Path,
    output_root: Path,
    fallback_cache: Path,
    original_mtime_ns: int,
    force: bool,
    name_changed: bool,
    relocated_copy: bool,
    copied_from_existing: bool,
    prior_session_name: str | None,
) -> tuple[bool, Path, str, bool]:
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    changed = False
    if name_changed:
        record["session_name"] = session_root.name
        changed = True
    is_ssh = bool(isinstance(record.get("remote_ssh_target"), str) and record["remote_ssh_target"])
    proc_keys = (
        "pid",
        "process_created_at",
        "python_executable",
    )
    if is_ssh or relocated_copy:
        if (
            relocated_copy
            and not is_ssh
            and str(record.get("state") or "") == WorkflowState.RUNNING.value
        ):
            record["state"] = WorkflowState.STOPPED.value
            record.setdefault("paused_at", original_mtime_ns / 1_000_000_000.0)
            raw_seq = record.get("pause_seq")
            prior_seq = (
                int(raw_seq) if isinstance(raw_seq, int) and not isinstance(raw_seq, bool) else 0
            )
            record["pause_seq"] = max(0, prior_seq) + 1
            changed = True
        for k in proc_keys:
            if k in record:
                record.pop(k, None)
                changed = True

    if isinstance(wd := record.get("working_directory"), str) and wd.strip():
        resolved_wd = resolve_session_path(session_root, wd)
        if resolved_wd is None or not resolved_wd.is_dir():
            rebased_wd = rebase_session_internal_path(wd, session_root)
            next_wd_path = (
                Path(rebased_wd).resolve()
                if rebased_wd != wd
                and not is_foreign_os_path(rebased_wd)
                and Path(rebased_wd).is_dir()
                else Path.cwd().resolve()
            )
            next_wd = to_session_relative_path(session_root, next_wd_path) or str(next_wd_path)
            if next_wd != wd:
                record["working_directory"] = next_wd
                changed = True

    eff_wd_raw = record.get("working_directory")
    eff_wd_resolved = (
        resolve_session_path(session_root, eff_wd_raw) if isinstance(eff_wd_raw, str) else None
    )
    eff_wd = (
        eff_wd_resolved
        if eff_wd_resolved is not None and eff_wd_resolved.is_dir()
        else Path.cwd().resolve()
    )

    if not is_ssh and any(
        k in record
        for k in ("agent_working_directory", "session_uuid", "binds_launch_repository_cwd")
    ):
        suuid, acwd, scope = resolve_session_agent_working_directory(
            session_root,
            binds_launch_repository_cwd=bool(record.get("binds_launch_repository_cwd")),
            launch_working_directory=eff_wd,
            record=record,
            allocate_fresh_uuid=(force or name_changed or copied_from_existing),
        )
        for k, v in (
            ("session_uuid", suuid),
            ("agent_working_directory", to_session_relative_path(session_root, acwd) or str(acwd)),
            ("context_scope_root", to_session_relative_path(session_root, scope) or str(scope)),
        ):
            if record.get(k) != v:
                record[k] = v
                changed = True

    eff_cache = fallback_cache
    if isinstance(saved_cache := record.get("cache_dir"), str) and saved_cache:
        if not force and not relocated_copy and is_directory_usable_for_cache(saved_cache):
            eff_cache = safe_expanduser(saved_cache).resolve()
        elif str(fallback_cache) != saved_cache:
            record["cache_dir"] = str(fallback_cache)
            changed = True

    if isinstance(saved_task := record.get("task"), str) and saved_task.strip():
        resolved_task = resolve_session_path(session_root, saved_task)
        if (
            resolved_task is not None
            and resolved_task.is_file()
            and (not relocated_copy or is_inside(resolved_task, session_root))
        ):
            rel_task = to_session_relative_path(session_root, resolved_task)
            if rel_task and rel_task != saved_task:
                record["task"] = rel_task
                changed = True
        elif (
            rtask := rebase_task_file_path(
                saved_task, session_root=session_root, prefer_portable=relocated_copy
            )
        ) is not None:
            stored_task = to_session_relative_path(session_root, rtask) or str(rtask)
            if stored_task != saved_task:
                record["task"] = stored_task
                changed = True

    wf_name = WorkflowRunner.infer_saved_workflow_name(session_root, record)
    if not is_ssh:
        saved_spec = str(record.get("workflow_spec") or wf_name)
        rebased_spec = rebase_workflow_spec(
            saved_spec,
            fallback_workflow_name=wf_name,
            session_root=session_root,
            output_root=output_root,
            prefer_portable=relocated_copy,
            prior_session_name=prior_session_name,
            allow_co_relocated_sibling=not name_changed,
        )
        spec_path, suffix = split_workflow_spec_class_suffix(rebased_spec)
        stored_spec = (
            f"{rel_spec}{suffix}"
            if (rel_spec := to_session_relative_path(session_root, spec_path))
            and rel_spec != spec_path
            else rebased_spec
        )
        if stored_spec != saved_spec:
            record["workflow_spec"] = stored_spec
            changed = True

    if not is_ssh and _rebase_workflow_record_references(
        record, session_root=session_root, output_root=output_root, relocated_copy=relocated_copy
    ):
        changed = True
    return changed, eff_cache, wf_name, is_ssh


def _rebase_workflow_record_references(
    record: dict[str, object], *, session_root: Path, output_root: Path, relocated_copy: bool
) -> bool:
    raw_refs = record.get("references")
    if not isinstance(raw_refs, list):
        return False
    from forersi.sessions.manager import resolve_session_storage

    rebased: list[dict[str, str]] = []
    changed = False
    for entry in raw_refs:
        if not isinstance(entry, dict) or not (ref_name := str(entry.get("name") or "").strip()):
            continue
        ref_dir = str(entry.get("directory") or "").strip()
        sib = (output_root / ref_name).resolve()
        foreign = is_foreign_os_path(ref_dir)
        cand = safe_expanduser(ref_dir) if (ref_dir and not foreign) else None
        if relocated_copy and sib.is_dir() and sib != session_root:
            rebased.append({"name": ref_name, "directory": str(sib)})
            changed |= str(sib) != ref_dir
        elif cand is not None and cand.is_dir() and cand.resolve() != session_root:
            rebased.append({"name": ref_name, "directory": str(cand.resolve())})
        elif sib.is_dir() and sib != session_root:
            rebased.append({"name": ref_name, "directory": str(sib)})
            changed = True
        else:
            bound_dir: Path | None = None
            with suppress(OSError, sqlite3.Error):
                b = (resolve_session_storage(ref_name, output_root).resolve() / ref_name).resolve()
                if b.is_dir() and b != session_root:
                    bound_dir = b
            if bound_dir is not None:
                rebased.append({"name": ref_name, "directory": str(bound_dir)})
                changed = True
            else:
                rebased.append({"name": ref_name, "directory": ref_dir})
    if changed:
        record["references"] = rebased
    return changed


def _clean_relocated_transient_markers(runtime_dir: Path) -> None:
    if not runtime_dir.is_dir():
        return
    with suppress(OSError):
        for entry in runtime_dir.iterdir():
            if not entry.is_dir() and (
                entry.name in _TRANSIENT_RELOCATED_RUNTIME_NAMES or entry.name.endswith(".lock")
            ):
                with suppress(OSError):
                    entry.unlink(missing_ok=True)


def _rebase_active_workflow_record(
    session_root: Path,
    *,
    output_root: Path,
    fallback_workflow_name: str,
    prior_session_name: str | None,
) -> bool:
    active_path = session_root / WorkflowConfig.RUNTIME_DIR_NAME / "active_workflow.json"
    if not active_path.is_file():
        return True
    payload = read_json_object(active_path)
    if payload is None:
        return True
    changed = False
    for key in ("workflow_dir", "fallback_dir", "previous_workflow_dir"):
        raw_val = str(payload.get(key) or "").strip()
        if not raw_val:
            continue
        rebased = rebase_session_internal_path(raw_val, session_root)
        stored = to_session_relative_path(session_root, rebased) or rebased
        if stored != raw_val:
            payload[key] = stored
            changed = True
    if host_spec := str(payload.get("host_workflow_spec") or "").strip():
        rebased_host = rebase_workflow_spec(
            host_spec,
            fallback_workflow_name=fallback_workflow_name,
            session_root=session_root,
            output_root=output_root,
            prior_session_name=prior_session_name,
        )
        if rebased_host != host_spec:
            payload["host_workflow_spec"] = rebased_host
            changed = True
    return _write_json_checked(active_path, payload) if changed else True


def _rebase_parent_outer_session_pointer(
    session_root: Path,
    *,
    output_root: Path,
    prefer_sibling: bool = False,
) -> bool:
    from forersi.workflow_runtimes.monitoring.budget_pacing import (
        parent_outer_session_path,
        read_parent_outer_session_dir,
        write_parent_outer_session_pointer,
    )

    if not parent_outer_session_path(session_root).is_file():
        return True
    resolved_outer = read_parent_outer_session_dir(
        session_root,
        output_dir=output_root,
        prefer_sibling=prefer_sibling,
    )
    if resolved_outer is None:
        return True
    try:
        write_parent_outer_session_pointer(session_root, resolved_outer)
        return True
    except (OSError, ValueError) as error:
        logger.warning(
            "Failed rebasing parent outer session pointer in {}: {}", session_root, error
        )
        return False


def _rebase_workflow_checkpoint_file(
    session_root: Path,
    *,
    output_root: Path,
    relocated_copy: bool,
    rebased_references: Sequence[object] | None,
    enclosing_parent: Path | None,
    is_ssh: bool = False,
) -> bool:
    ckpt_path = (
        session_root
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "checkpoint.json"
    )
    if not ckpt_path.is_file():
        return True
    payload = read_json_object(ckpt_path)
    if payload is None:
        return True
    changed = False

    def _rebase_ext(raw_ref: str) -> str:
        cleaned = raw_ref.strip()
        if not cleaned:
            return raw_ref
        norm = cleaned.replace("\\", "/").rstrip("/")
        leaf = norm.rsplit("/", 1)[-1].strip()
        foreign = is_foreign_os_path(cleaned)
        looks_path = foreign or "/" in norm
        if (
            leaf
            and leaf not in {".", ".."}
            and (relocated_copy or foreign or not safe_expanduser(cleaned).is_dir())
        ):
            sib = (output_root / leaf).resolve()
            if sib != session_root and sib.is_dir():
                return str(sib) if looks_path else leaf
        return raw_ref

    if isinstance(raw_t := payload.get("target_session"), str) and raw_t.strip():
        next_t = (
            str(enclosing_parent.resolve())
            if enclosing_parent is not None and not rebased_references
            else _rebase_ext(raw_t)
        )
        if next_t != raw_t:
            payload["target_session"] = next_t
            changed = True
    for key in ("active_inner_session", "staged_inner_session"):
        if (
            isinstance(val := payload.get(key), str)
            and val.strip()
            and (next_val := _rebase_ext(val)) != val
        ):
            payload[key] = next_val
            changed = True
    if isinstance(raw_mi := payload.get("managed_inner_sessions"), list):
        next_mi = [_rebase_ext(x) if isinstance(x, str) else x for x in raw_mi]
        if next_mi != raw_mi:
            payload["managed_inner_sessions"] = next_mi
            changed = True
    if (
        relocated_copy
        and not is_ssh
        and isinstance(raw_ir := payload.get("interrupted_runs"), dict)
    ):
        for entry in raw_ir.values():
            if isinstance(entry, dict):
                for pk in ("pid", "pid_created_at"):
                    if entry.get(pk) is not None:
                        entry[pk] = None
                        changed = True
    return _write_json_checked(ckpt_path, payload) if changed else True


def _rebase_subworkflow_records(
    session_root: Path,
    *,
    output_root: Path,
    cache_dir: Path,
    force: bool,
    prior_parent_name: str | None,
) -> bool:
    sub_root = session_root / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
    sub_record = (
        session_root / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SUBWORKFLOWS_RECORD_NAME
    )
    ok = True
    if (
        sub_record.is_file()
        and isinstance(payload := read_json_object(sub_record), dict)
        and isinstance(payload.get("subworkflows"), list)
    ):
        changed = False
        for entry in payload["subworkflows"]:
            if not isinstance(entry, dict) or not (
                sub_name := str(entry.get("name") or "").strip()
            ):
                continue
            raw_dir = str(entry.get("directory") or "").strip()
            canonical_rel = f"{WorkflowConfig.SUBWORKFLOWS_DIR_NAME}/{sub_name}"
            local_sub = (sub_root / sub_name).resolve()
            norm_raw = raw_dir.replace("\\", "/").rstrip("/")
            if (
                not raw_dir
                or local_sub.is_dir()
                or norm_raw.endswith(f"/{canonical_rel}")
                or is_foreign_os_path(raw_dir)
                or not safe_expanduser(raw_dir).is_dir()
            ) and raw_dir != canonical_rel:
                entry["directory"] = canonical_rel
                changed = True
        if changed:
            ok &= _write_json_checked(sub_record, payload)
    if sub_root.is_dir():
        for child in sorted(sub_root.iterdir()):
            if child.is_dir():
                if prior_parent_name and prior_parent_name != session_root.name:
                    ok &= _retarget_copied_parent_subworkflow_reference(
                        child, prior_parent_name=prior_parent_name, new_parent_root=session_root
                    )
                _, child_ok = _rebase_relocated_session_directory_status(
                    child, output_dir=output_root, cache_dir=cache_dir, force=force
                )
                ok &= child_ok
    return ok


def _retarget_copied_parent_subworkflow_reference(
    child_directory: Path, *, prior_parent_name: str, new_parent_root: Path
) -> bool:
    ok = True
    rec_file = (
        child_directory / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
    )
    if (rec := read_json_object(rec_file)) is not None and isinstance(
        refs := rec.get("references"), list
    ):
        changed = False
        for entry in refs:
            if not isinstance(entry, dict):
                continue
            ref_name = str(entry.get("name") or "").strip()
            leaf = (
                str(entry.get("directory") or "")
                .strip()
                .replace("\\", "/")
                .rstrip("/")
                .rsplit("/", 1)[-1]
            )
            if ref_name == prior_parent_name or leaf == prior_parent_name:
                entry["name"] = new_parent_root.name
                entry["directory"] = str(new_parent_root.resolve())
                changed = True
        if changed:
            ok &= _write_json_checked(rec_file, rec)
    ckpt_file = (
        child_directory
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "checkpoint.json"
    )
    if (ckpt := read_json_object(ckpt_file)) is not None:
        raw_t = str(ckpt.get("target_session") or "").strip()
        if raw_t.replace("\\", "/").rstrip("/").rsplit("/", 1)[-1] == prior_parent_name:
            ckpt["target_session"] = str(new_parent_root.resolve())
            ok &= _write_json_checked(ckpt_file, ckpt)
    return ok


def _rebase_lineage_workspaces(
    session_root: Path,
    *,
    prefer_portable_baseline: bool,
) -> bool:
    db_path = session_root / "explorations" / "lineage.sqlite3"
    if not db_path.is_file():
        return True
    try:
        with open_session_sqlite(db_path, writable=True) as conn:
            with closing(conn.execute("PRAGMA table_info(explorations)")) as info_cur:
                cols = {str(r[1]) for r in info_cur.fetchall()}
            has_src = "workflow_source" in cols
            with closing(
                conn.execute(
                    "SELECT exploration_id, code_workspace_path"
                    + (", workflow_source" if has_src else ", NULL")
                    + " FROM explorations"
                )
            ) as row_cur:
                rows = row_cur.fetchall()
            ws_updates: list[tuple[str, str]] = []
            src_updates: list[tuple[str, str]] = []
            sync_ids: list[str] = []
            for eid, raw_ws, raw_src in rows:
                eid_str = str(eid)
                if raw_ws:
                    rebased = rebase_workspace_path_string(
                        str(raw_ws),
                        session_root,
                        exploration_id=eid_str,
                        prefer_portable_baseline=prefer_portable_baseline,
                    )
                    stored = to_session_relative_path(session_root, rebased) if rebased else rebased
                    if stored and stored != raw_ws:
                        ws_updates.append((stored, eid_str))
                    sync_ids.append(eid_str)
                if has_src and isinstance(raw_src, str) and raw_src.strip():
                    src_path, suffix = split_workflow_spec_class_suffix(raw_src.strip())
                    rebased_src = rebase_session_internal_path(src_path, session_root)
                    stored_src = to_session_relative_path(session_root, rebased_src) or rebased_src
                    final_src = f"{stored_src}{suffix}"
                    if final_src != raw_src:
                        src_updates.append((final_src, eid_str))
                        sync_ids.append(eid_str)
            if ws_updates:
                conn.executemany(
                    "UPDATE explorations SET code_workspace_path = ? WHERE exploration_id = ?",
                    ws_updates,
                )
            if src_updates:
                conn.executemany(
                    "UPDATE explorations SET workflow_source = ? WHERE exploration_id = ?",
                    src_updates,
                )
            if sync_ids:
                sync_rebased_exploration_files(session_root, conn, sync_ids)
        return True
    except (sqlite3.Error, OSError) as error:
        logger.warning("Failed SQLite workspace rebase for {}: {}", db_path, error)
        return False


def _reconcile_relocated_harness_storage(session_root: Path) -> bool:
    harnesses = session_root / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.HARNESSES_DIR_NAME
    if not harnesses.is_dir():
        return True
    ok = True
    for harness_key, subdir in HARNESS_STORAGE_DIRS.items():
        if (harnesses / subdir).is_dir():
            try:
                get_agent_runtime_class(harness_key).reconcile_relocated_storage(session_root)
            except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
                logger.warning(
                    "Failed reconciling {} storage in {}: {}", harness_key, session_root, error
                )
                ok = False
    return ok
