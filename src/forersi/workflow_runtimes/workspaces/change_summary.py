# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Minimal native Git zero-diff verification and raw `artifacts/` inventory helpers."""

from __future__ import annotations

import subprocess
from contextlib import suppress
from pathlib import Path

from forersi.workflow_runtimes.workspaces.provisioning import (
    is_git_working_tree_dirty,
    is_ignored_fingerprint_rel_path,
    is_populated_checkout_directory,
    resolve_git_head,
    run_git,
)

_MAX_ARTIFACT_INVENTORY_ENTRIES = 24
_MAX_LINE_COUNT_BYTES = 2 * 1024 * 1024

__all__ = [
    "has_non_ignored_untracked_files",
    "is_git_workspace_zero_diff",
    "resolve_clean_parent_git_commit",
    "summarize_artifacts_inventory",
]


def resolve_clean_parent_git_commit(
    workspace_path: Path,
    *,
    baseline_workspace_path: Path | None,
    baseline_fingerprint: str | None,
) -> str | None:
    """Return an immutable reachable Git commit SHA when the parent baseline has no dirty overlay."""
    if not (workspace_path / ".git").exists():
        return None
    candidate_sha: str | None = None
    if (
        baseline_fingerprint
        and baseline_fingerprint.startswith("git:")
        and "+" not in baseline_fingerprint
    ):
        raw_sha = baseline_fingerprint.removeprefix("git:").strip()
        if raw_sha:
            candidate_sha = raw_sha
    elif (
        baseline_workspace_path is not None
        and baseline_workspace_path.is_dir()
        and baseline_workspace_path.resolve() != workspace_path.resolve()
        and (baseline_workspace_path / ".git").exists()
        and not is_git_working_tree_dirty(baseline_workspace_path)
    ):
        candidate_sha = resolve_git_head(baseline_workspace_path)

    if not candidate_sha:
        return None
    with suppress(OSError, subprocess.SubprocessError):
        verify = run_git(
            workspace_path,
            ["cat-file", "-e", f"{candidate_sha}^{{commit}}"],
            timeout=4.0,
        )
        if verify.returncode == 0:
            return candidate_sha
    return None


def has_non_ignored_untracked_files(workspace_path: Path) -> bool | None:
    """Return `True` if `workspace_path` has any non-ignored untracked file, `None` if Git fails."""
    if not workspace_path.is_dir() or not (workspace_path / ".git").exists():
        return None
    try:
        status_proc = run_git(
            workspace_path,
            ["status", "--porcelain=v1", "-z", "--untracked-files=all"],
            timeout=10.0,
            binary=True,
        )
        if status_proc.returncode != 0:
            return None
    except (OSError, subprocess.SubprocessError):
        return None
    for entry in status_proc.stdout.split(b"\x00"):
        if len(entry) < 4:
            continue
        xy = entry[:2].decode("ascii", errors="replace")
        if xy != "??":
            continue
        rel_posix = Path(entry[3:].decode("utf-8", errors="surrogateescape")).as_posix()
        if not is_ignored_fingerprint_rel_path(rel_posix, untracked=True):
            return True
    return False


def is_git_workspace_zero_diff(
    workspace_path: Path,
    *,
    diff_ref: str = "HEAD",
) -> bool | None:
    """Return `True` when native `git diff --quiet <diff_ref>` and untracked scan confirm zero edits.

    Returns `None` if `workspace_path` is not a valid Git checkout or Git fails.
    """
    if not workspace_path.is_dir() or not (workspace_path / ".git").exists():
        return None
    if not is_populated_checkout_directory(workspace_path):
        return True
    try:
        diff_proc = run_git(
            workspace_path,
            ["diff", "--quiet", "--no-ext-diff", diff_ref],
            timeout=10.0,
        )
        if diff_proc.returncode == 1:
            return False
        if diff_proc.returncode != 0:
            return None
    except (OSError, subprocess.SubprocessError):
        return None
    untracked = has_non_ignored_untracked_files(workspace_path)
    return None if untracked is None else (not untracked)


def _count_text_lines(path: Path) -> tuple[int, bool]:
    """Return `(line_count, is_binary_or_large)` for one regular artifact file."""
    try:
        if path.stat().st_size > _MAX_LINE_COUNT_BYTES:
            return 0, True
        raw = path.read_bytes()
    except OSError:
        return 0, True
    if b"\x00" in raw[:8192]:
        return 0, True
    if not raw:
        return 0, False
    return raw.count(b"\n") + (0 if raw.endswith(b"\n") else 1), False


def summarize_artifacts_inventory(artifacts_dir: Path) -> tuple[str, ...]:
    """List existing files under `artifacts_dir` with physical byte sizes and text line counts."""
    if not artifacts_dir.is_dir():
        return ()
    entries: list[tuple[str, int, int, bool]] = []
    stack = [artifacts_dir]
    while stack:
        current = stack.pop()
        try:
            children = sorted(current.iterdir(), key=lambda p: p.name)
        except OSError:
            continue
        for child in children:
            if child.name.startswith(".") or child.is_symlink():
                continue
            if child.is_dir():
                stack.append(child)
            elif child.is_file():
                try:
                    size_bytes = child.stat().st_size
                except OSError:
                    continue
                line_count, is_binary = _count_text_lines(child)
                entries.append(
                    (child.relative_to(artifacts_dir).as_posix(), size_bytes, line_count, is_binary)
                )
    entries.sort(key=lambda row: (row[0].count("/"), row[0]))
    formatted: list[str] = []
    for rel_posix, size_bytes, line_count, is_binary in entries[:_MAX_ARTIFACT_INVENTORY_ENTRIES]:
        size_txt = (
            f"{size_bytes}B"
            if size_bytes < 1024
            else (
                f"{size_bytes / 1024:.1f}KB"
                if size_bytes < 1024 * 1024
                else f"{size_bytes / (1024 * 1024):.1f}MB"
            )
        )
        detail = f"{size_txt}, binary/large" if is_binary else f"{line_count}L, {size_txt}"
        formatted.append(f"`{(artifacts_dir / rel_posix).resolve()}` ({detail})")
    if len(entries) > _MAX_ARTIFACT_INVENTORY_ENTRIES:
        formatted.append(
            f"... +{len(entries) - _MAX_ARTIFACT_INVENTORY_ENTRIES} more file(s) under `{artifacts_dir.resolve()}`"
        )
    return tuple(formatted)
