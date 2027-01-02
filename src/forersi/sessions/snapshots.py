# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Lightweight portable session asset snapshots (task file, Git lineage, and native CLI transcripts)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from loguru import logger

from forersi.agent_runtimes import HARNESS_STORAGE_DIRS, get_agent_runtime_class
from forersi.config import WorkflowConfig
from forersi.sessions.location import (
    HOST_LOCATION_MARKER_NAME,
    PORTABLE_TASK_FILENAME,
    backup_sqlite_database,
    current_host_name,
)
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    safe_expanduser,
    write_private_bytes,
    write_private_text,
)
from forersi.workflow_runtimes.exploration_pool.git_lineage import snapshot_portable_git_lineage
from forersi.workflow_runtimes.exploration_pool.starter_tasks import builtin_task_data_files

__all__ = [
    "snapshot_active_workflow_overlay",
    "snapshot_external_baseline_workspace",
    "snapshot_portable_harness_storage",
    "snapshot_portable_session_assets",
]


def snapshot_portable_session_assets(
    session_directory: Path,
    *,
    task_path: Path | None = None,
    workflow_spec: str | None = None,
) -> None:
    """Snapshot external `--task`, Git lineage, and CLI transcripts, then stamp `.host-location.json`.

    Avoids continuous whole-tree repository and workflow-directory cloning; canonical session-relative
    paths and Git lineage snapshots keep `<output_dir>/<session>/` self-contained without I/O storms.
    """
    _ = workflow_spec
    session_root = session_directory.resolve()
    runtime_dir = session_root / WorkflowConfig.RUNTIME_DIR_NAME
    snapshot_ok = True

    if task_path is not None:
        source_task = safe_expanduser(task_path)
        portable_task = runtime_dir / "task" / PORTABLE_TASK_FILENAME
        if source_task.is_file():
            try:
                if not portable_task.is_file() or source_task.resolve() != portable_task.resolve():
                    portable_task.parent.mkdir(
                        mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True
                    )
                    write_private_text(
                        portable_task,
                        source_task.read_text(encoding="utf-8"),
                        newline="\n",
                        dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
                    )
                _snapshot_builtin_task_data(source_task, portable_task.parent / "data")
            except (OSError, sqlite3.Error) as error:
                logger.warning("Failed to snapshot task file {}: {}", source_task, error)
                snapshot_ok = False

    snapshot_ok &= snapshot_portable_git_lineage(session_root)
    snapshot_ok &= snapshot_portable_harness_storage(session_root)
    if snapshot_ok:
        _stamp_host_location_marker(runtime_dir, session_root)


def snapshot_active_workflow_overlay(session_directory: Path) -> Path | None:
    """Compatibility hook retained for callers after removing whole-tree overlay duplication."""
    _ = session_directory
    return None


def snapshot_external_baseline_workspace(
    session_directory: Path,
    *,
    force: bool = False,
) -> Path | None:
    """Compatibility hook retained for callers after removing whole-tree `#0` repo duplication."""
    _ = (session_directory, force)
    return None


def snapshot_portable_harness_storage(session_directory: Path) -> bool:
    """Snapshot external native CLI transcripts into `session_directory` and child `subworkflows/*`.

    Never stamps `.host-location.json` prematurely (#52); returns `False` if any snapshot fails.
    """
    session_root = session_directory.resolve()
    all_ok = True
    targets = [session_root]
    sub_root = session_root / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
    if sub_root.is_dir():
        try:
            targets.extend(c.resolve() for c in sorted(sub_root.iterdir()) if c.is_dir())
        except OSError as error:
            logger.warning("Failed listing subworkflows under {}: {}", sub_root, error)
            all_ok = False

    for target_dir in targets:
        harnesses_root = (
            target_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.HARNESSES_DIR_NAME
        )
        for harness_key, subdir in HARNESS_STORAGE_DIRS.items():
            if harness_key == "codex" or (harnesses_root / subdir).is_dir():
                try:
                    get_agent_runtime_class(harness_key).snapshot_portable_storage(target_dir)
                except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
                    logger.warning(
                        "Failed to snapshot {} portable storage in {}: {}",
                        harness_key,
                        target_dir,
                        error,
                    )
                    all_ok = False
    return all_ok


def _stamp_host_location_marker(runtime_dir: Path, session_root: Path) -> bool:
    """Write `<session>/runtime/.host-location.json`, returning `False` on `OSError`."""
    try:
        runtime_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        write_private_text(
            runtime_dir / HOST_LOCATION_MARKER_NAME,
            json.dumps(
                {"host_location": f"{current_host_name()}:{session_root}"}, ensure_ascii=False
            )
            + "\n",
        )
        return True
    except OSError as error:
        logger.warning(
            "Failed to stamp {} in {}: {}", HOST_LOCATION_MARKER_NAME, runtime_dir, error
        )
        return False


def _snapshot_builtin_task_data(source_task: Path, target_data_dir: Path) -> None:
    """Copy declared packaged starter-task `data/` files into `<session>/runtime/task/data/`."""
    packaged_files = builtin_task_data_files(source_task)
    if not packaged_files:
        return
    resolved_target = target_data_dir.resolve()
    for child in packaged_files:
        if child.parent.resolve() == resolved_target:
            continue
        destination = target_data_dir / child.name
        if child.suffix.lower() in {".sqlite3", ".sqlite", ".db"}:
            backup_sqlite_database(child, destination)
            continue
        source_bytes = child.read_bytes()
        if (
            destination.is_file()
            and destination.stat().st_size == len(source_bytes)
            and destination.read_bytes() == source_bytes
        ):
            continue
        write_private_bytes(destination, source_bytes)
