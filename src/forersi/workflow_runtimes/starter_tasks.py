# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Discover and resolve built-in starter task Markdown specs and companion data directories.

Provides one single source of truth for starter tasks shipped in both editable checkouts
(`tasks/...`) and installed wheels (`share/forersi/tasks/...`) so wheel users can run
`forersi --session house-prices --task house-prices-cpu` from any clean directory without cloning
the ForeRSI repository.
"""

from __future__ import annotations

import functools
from collections.abc import Mapping
from contextlib import suppress
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path

__all__ = [
    "BUILTIN_STARTER_TASKS",
    "available_builtin_task_names",
    "builtin_task_data_dir",
    "builtin_task_name_for_path",
    "discover_builtin_tasks",
    "resolve_task_path",
]

BUILTIN_STARTER_TASKS: Mapping[str, tuple[str, ...]] = {
    "house-prices-cpu": ("kaggle", "house-prices-cpu.md"),
    "house-prices-cpu_zh": ("kaggle", "house-prices-cpu_zh.md"),
}


@functools.cache
def discover_builtin_tasks() -> Mapping[str, Path]:
    """Return resolved absolute paths for all packaged built-in starter tasks.

    Called by `resolve_task_path`, `builtin_task_name_for_path`, `builtin_task_data_dir`, and
    `session_location.rebase_task_file_path`.

    Resolution flow:
        check live ForeRSI source checkout (`<repo>/tasks/...` with `pyproject.toml`)
            +-- all built-in starters present --> return live checkout paths (editable parity)
            +-- wheel / installed environment --> scan `distribution("forersi").files` for
                                                  trailing `("share", "forersi", "tasks", *parts)`
                                                  and locate installed files across POSIX & Windows
    """
    source_repo_root = Path(__file__).resolve().parents[3]
    source_tasks_root = source_repo_root / "tasks"
    if (source_repo_root / "pyproject.toml").is_file() and source_tasks_root.is_dir():
        source_resolved: dict[str, Path] = {}
        for task_name, relative_parts in BUILTIN_STARTER_TASKS.items():
            candidate = source_tasks_root.joinpath(*relative_parts)
            if candidate.is_file():
                source_resolved[task_name] = candidate.resolve()
        if len(source_resolved) == len(BUILTIN_STARTER_TASKS):
            return source_resolved

    try:
        package = distribution("forersi")
    except PackageNotFoundError:
        return {}

    expected_tails = {
        ("share", "forersi", "tasks", *relative_parts): task_name
        for task_name, relative_parts in BUILTIN_STARTER_TASKS.items()
    }
    installed_resolved: dict[str, Path] = {}
    for record in package.files or ():
        for expected_tail, task_name in expected_tails.items():
            if task_name in installed_resolved:
                continue
            if record.parts[-len(expected_tail) :] == expected_tail:
                located = Path(str(package.locate_file(record)))
                candidate = located.parent.resolve() / located.name
                if candidate.is_file():
                    installed_resolved[task_name] = candidate
                break
        if len(installed_resolved) == len(BUILTIN_STARTER_TASKS):
            break
    return installed_resolved


def available_builtin_task_names() -> tuple[str, ...]:
    """Return sorted names of built-in starter tasks available in this ForeRSI installation."""
    return tuple(sorted(discover_builtin_tasks()))


def resolve_task_path(task: Path | str) -> Path | None:
    """Resolve a `--task` value to an existing local Markdown file or a built-in starter task.

    Called by `cli.validation.validate_config`, `sessions.host`, and
    `WorkflowRunner.conflicting_new_session_options`. Existing local files always take precedence
    over built-in starter task names. Returns `None` when no local file or built-in starter matches.
    """
    raw_text = str(task).strip()
    if not raw_text:
        return None
    expanded = Path(raw_text).expanduser()
    if expanded.is_file():
        return expanded.resolve()
    return discover_builtin_tasks().get(raw_text)


def builtin_task_name_for_path(path_or_raw: Path | str) -> str | None:
    """Return the built-in starter task name matching `path_or_raw`, or `None` for custom tasks.

    Recognizes bare built-in names (`house-prices-cpu`), resolved installed/checkout paths, and
    saved cross-machine paths ending in `tasks/<relative_path>` so reopening or relocating a
    built-in starter session never triggers false `--task` conflicts.
    """
    raw_text = str(path_or_raw).strip()
    if not raw_text:
        return None
    if raw_text in BUILTIN_STARTER_TASKS:
        return raw_text

    builtin_tasks = discover_builtin_tasks()
    with suppress(OSError):
        resolved_candidate = Path(raw_text).expanduser().resolve()
        for task_name, builtin_path in builtin_tasks.items():
            if resolved_candidate == builtin_path:
                return task_name

    normalized = raw_text.replace("\\", "/")
    for task_name, relative_parts in BUILTIN_STARTER_TASKS.items():
        relative_posix = "tasks/" + "/".join(relative_parts)
        if normalized == relative_posix or normalized.endswith(f"/{relative_posix}"):
            return task_name
    return None


def builtin_task_data_dir(task_path: Path) -> Path | None:
    """Return the bundled sibling `data/` directory when `task_path` is a built-in starter task.

    Called by `session_snapshots.snapshot_portable_session_assets` and
    `BaseCoordinatorAgent.receive_task` to stage small bundled starter datasets strictly inside
    `<session>/runtime/task/data/` while never copying arbitrary user `data/` directories.
    """
    task_name = builtin_task_name_for_path(task_path)
    if task_name is None:
        return None
    with suppress(OSError):
        sibling_data = task_path.expanduser().resolve().parent / "data"
        if sibling_data.is_dir():
            return sibling_data.resolve()
    if (builtin_path := discover_builtin_tasks().get(task_name)) is not None:
        packaged_data = builtin_path.parent / "data"
        if packaged_data.is_dir():
            return packaged_data.resolve()
    return None
