# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Host-serialized Git worktree, CoW checkout provisioning, and workspace fingerprinting primitives.

Owns per-repository `git worktree` serialization (`acquire_git_worktree_lock`), binary-stdin Git
subprocess invocation (`run_git`), CoW/worktree/standalone checkout materialization, non-ignored
workspace file enumeration, and deterministic content fingerprinting.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Collection, Generator, Mapping, Sequence
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from loguru import logger

from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    copy_tree_without_escaping_symlinks,
    exclusive_file_lock,
    is_link_or_junction,
    link_directory,
    remove_directory_tree,
    unlink_link_or_junction,
    write_private_text,
)
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS
from forersi.workflow_runtimes.types import BASELINE_ID

if TYPE_CHECKING:
    from forersi.workflow_runtimes.exploration_pool import ExplorationItem, ExplorationPool

__all__ = [
    "ALWAYS_SKIPPED_UNTRACKED_DIRS",
    "AMBIGUOUS_BUILD_DIRS",
    "FINGERPRINT_SKIPPED_DIRS",
    "MAX_SNAPSHOT_UNTRACKED_FILE_BYTES",
    "MAX_SNAPSHOT_UNTRACKED_TOTAL_BYTES",
    "acquire_git_worktree_lock",
    "clean_git_subprocess_env",
    "commit_dirty_git_checkout",
    "compute_workspace_fingerprint",
    "ensure_git_repo_initialized",
    "ensure_workspace_git_metadata",
    "frontier_leader_exploration_ids",
    "has_nested_git_marker",
    "has_valid_owned_git_metadata",
    "init_standalone_git_from_fetch",
    "inside_directory",
    "is_git_commit_ancestor",
    "is_git_working_tree_dirty",
    "is_ignored_fingerprint_rel_path",
    "is_imported_code_snapshot",
    "is_populated_checkout_directory",
    "list_non_ignored_workspace_files",
    "preserve_gitignored_symlinks",
    "provision_workspace_checkout",
    "provision_workspace_checkout_readonly",
    "prune_git_common_dir",
    "prune_git_worktrees",
    "remove_git_worktree",
    "remove_provisioned_workspace",
    "resolve_git_common_dir",
    "resolve_git_head",
    "run_git",
    "safe_checkout_entry",
    "safe_regular_checkout_file",
    "same_directory",
]

FINGERPRINT_IGNORED_SUFFIXES = (
    ".pyc",
    ".pyo",
    ".so",
    ".o",
    ".a",
    ".dll",
    ".pyd",
    ".dylib",
    ".exe",
    ".cubin",
    ".ptx",
)
ALWAYS_SKIPPED_UNTRACKED_DIRS = frozenset(
    {
        ".git",
        "__pycache__",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        ".venv",
        "venv",
        "node_modules",
        ".cache",
        ".torch_inductor",
        ".triton",
        ".tox",
        ".nox",
        ".ccache",
        ".hypothesis",
        "htmlcov",
    }
)
AMBIGUOUS_BUILD_DIRS = frozenset({"build", "dist", "target"})
FINGERPRINT_SKIPPED_DIRS = ALWAYS_SKIPPED_UNTRACKED_DIRS | AMBIGUOUS_BUILD_DIRS

MAX_SNAPSHOT_UNTRACKED_FILE_BYTES = 256 * 1024 * 1024
MAX_SNAPSHOT_UNTRACKED_TOTAL_BYTES = 512 * 1024 * 1024

_DEFAULT_GIT_INFO_EXCLUDES: tuple[str, ...] = (
    "__pycache__/",
    "*.pyc",
    ".pytest_cache/",
    ".triton/",
    ".torch_inductor/",
    ".venv/",
)

_GIT_WORKTREE_LOCK_TIMEOUT_SECONDS = 120.0


# ------------------------------------------------------------------
# Public workspace provisioning, worktree lifecycle, and Git primitives
# ------------------------------------------------------------------


def provision_workspace_checkout(
    source_workspace: Path,
    dest_workspace: Path,
    *,
    overwrite_non_empty: bool = False,
) -> bool:
    """Materialize an isolated checkout at `dest_workspace` from `source_workspace`.

    Called by Explorer/Maintenance workspace allocation and `workspace_patches`.

    Provisioning flow:
        validate `source_workspace` & `dest_workspace` (non-overlapping; empty unless `overwrite_non_empty`)
            +-- `(src / ".git").exists()` --> `clone_git_worktree_with_overlay` (locked per `common_dir`)
            +-- plain directory / fallback --> `shutil.copytree` (excluding `.git`/caches)
                                               + `ensure_git_repo_initialized`
    """
    return materialize_workspace_checkout(
        source_workspace,
        dest_workspace,
        overwrite_non_empty=overwrite_non_empty,
        standalone_git=False,
    )


def provision_workspace_checkout_readonly(
    source_workspace: Path,
    dest_workspace: Path,
    *,
    overwrite_non_empty: bool = False,
    allow_alternates: bool = False,
) -> bool:
    """Materialize a standalone checkout at `dest_workspace` without mutating `source_workspace` or its `.git`.

    Called by `--reference` adoption (self-contained `allow_alternates=False`) and ephemeral
    read-only `sidecar-checker` verification checkouts (`allow_alternates=True`).
    """
    return materialize_workspace_checkout(
        source_workspace,
        dest_workspace,
        overwrite_non_empty=overwrite_non_empty,
        standalone_git=True,
        allow_alternates=allow_alternates,
    )


def remove_provisioned_workspace(
    dest_workspace: Path,
    source_workspace: Path | None = None,
) -> None:
    """Remove `dest_workspace` and run locked `git worktree prune` on its shared repository."""
    common_dir = resolve_git_common_dir(dest_workspace)
    if common_dir is None and source_workspace is not None:
        common_dir = resolve_git_common_dir(source_workspace)
    remove_directory_tree(dest_workspace, ignore_errors=True)
    if common_dir is not None:
        prune_git_common_dir(common_dir)


def prune_git_worktrees(repo_or_worktree: Path) -> None:
    """Prune stale Git worktree entries for `repo_or_worktree` under its `common_dir` lock."""
    common_dir = resolve_git_common_dir(repo_or_worktree)
    if common_dir is not None:
        prune_git_common_dir(common_dir)


def prune_git_common_dir(common_dir: Path) -> None:
    """Execute `git worktree prune` while holding the per-repository lock for `common_dir`."""
    with suppress(OSError, subprocess.SubprocessError), acquire_git_worktree_lock(common_dir):
        run_git(common_dir, ["worktree", "prune"], timeout=15)


def remove_git_worktree(common_dir: Path, backup: Path) -> None:
    """Remove a displaced linked Git worktree (including locked backups) under `common_dir`'s lock."""
    with acquire_git_worktree_lock(common_dir):
        admin_dir = read_git_worktree_admin_dir(backup, common_dir)
        try:
            run_git(
                common_dir,
                ["worktree", "remove", "--force", "--force", str(backup)],
                timeout=30,
                check=True,
            )
        except (OSError, subprocess.SubprocessError) as error:
            logger.warning("Could not remove worktree {} via git, falling back: {}", backup, error)
            remove_directory_tree(backup, ignore_errors=True)
            if admin_dir is not None:
                with suppress(OSError):
                    (admin_dir / "locked").unlink(missing_ok=True)
            with suppress(OSError, subprocess.SubprocessError):
                run_git(common_dir, ["worktree", "prune"], timeout=15)


@contextmanager
def acquire_git_worktree_lock(common_dir: Path) -> Generator[None]:
    """Serialize `git worktree` mutations per `common_dir` across threads and OS processes."""
    resolved = common_dir.resolve()
    if resolved.is_dir():
        with exclusive_file_lock(
            resolved / "forersi-worktree.lock",
            timeout_seconds=_GIT_WORKTREE_LOCK_TIMEOUT_SECONDS,
        ):
            yield
    else:
        yield


def clean_git_subprocess_env() -> dict[str, str]:
    """Return a copy of `os.environ` stripped of ambient `GIT_*` index/dir overrides."""
    return {
        key: value
        for key, value in os.environ.items()
        if key not in {"GIT_INDEX_FILE", "GIT_DIR", "GIT_WORK_TREE"}
    }


def run_git(
    cwd: Path | None,
    args: Sequence[str],
    *,
    git_flags: Sequence[str] = (),
    input_text: str | None = None,
    input_bytes: bytes | None = None,
    env: Mapping[str, str] | None = None,
    timeout: float = 30.0,
    check: bool = False,
    binary: bool = False,
) -> subprocess.CompletedProcess[Any]:
    """Run one non-interactive `git` subprocess without Windows text-mode CRLF `stdin` translation."""
    if input_text is not None and input_bytes is not None:
        raise ValueError("Pass at most one of `input_text` or `input_bytes` to `run_git`.")
    nt_flags: tuple[str, ...] = ("-c", "core.longpaths=true") if os.name == "nt" else ()
    cmd = ["git", *nt_flags, *git_flags, *(["-C", str(cwd)] if cwd is not None else []), *args]
    stdin_bytes = input_text.encode("utf-8") if input_text is not None else input_bytes
    proc = subprocess.run(
        cmd,
        stdin=None if stdin_bytes is not None else subprocess.DEVNULL,
        input=stdin_bytes,
        capture_output=True,
        env=dict(env) if env is not None else None,
        timeout=timeout,
        check=False,
        creationflags=BACKGROUND_PROCESS_FLAGS,
    )
    if binary:
        if check and proc.returncode != 0:
            raise subprocess.CalledProcessError(
                proc.returncode, cmd, output=proc.stdout, stderr=proc.stderr
            )
        return proc
    stdout_text = proc.stdout.decode("utf-8", errors="replace").replace("\r\n", "\n")
    stderr_text = proc.stderr.decode("utf-8", errors="replace").replace("\r\n", "\n")
    if check and proc.returncode != 0:
        raise subprocess.CalledProcessError(
            proc.returncode, cmd, output=stdout_text, stderr=stderr_text
        )
    return subprocess.CompletedProcess(cmd, proc.returncode, stdout_text, stderr_text)


def prepare_clean_destination(dest: Path, *, overwrite_non_empty: bool) -> bool:
    """Validate `dest` for standalone materialization, clearing it first only when `overwrite_non_empty` is set."""
    if not dest.exists():
        return True
    if not dest.is_dir() or (not overwrite_non_empty and any(dest.iterdir())):
        return False
    remove_directory_tree(dest, ignore_errors=True)
    return not dest.exists()


def init_standalone_git_from_fetch(
    dest: Path,
    source: Path,
    refspec: str,
    *,
    target_ref: str = "FETCH_HEAD",
    fallback_fetch_head: bool = False,
    overwrite_non_empty: bool = False,
    shallow: bool = False,
) -> str | None:
    """Initialize a standalone Git repo at `dest`, fetch `refspec` from `source`, and detach onto `target_ref`.

    Cleans `dest` automatically on any fetch, verification, or checkout failure and returns the
    checked-out commit SHA (or `None` when validation or Git commands fail).
    """
    if not prepare_clean_destination(dest, overwrite_non_empty=overwrite_non_empty):
        return None
    try:
        dest.mkdir(parents=True, exist_ok=True)
        run_git(dest, ["init", "--quiet"], timeout=30, check=True)
        run_git(dest, ["config", "core.autocrlf", "false"], timeout=15, check=True)
        if os.name == "nt":
            run_git(dest, ["config", "core.longpaths", "true"], timeout=15, check=True)
        fetched = False
        if shallow:
            shallow_proc = run_git(
                dest,
                ["fetch", "--depth=1", "--no-tags", "--quiet", source.resolve().as_uri(), refspec],
                timeout=60,
            )
            fetched = shallow_proc.returncode == 0
        if not fetched:
            run_git(
                dest,
                ["fetch", "--no-tags", "--quiet", str(source), refspec],
                timeout=60,
                check=True,
            )
        candidate_refs = (
            (target_ref, "FETCH_HEAD")
            if fallback_fetch_head and target_ref != "FETCH_HEAD"
            else (target_ref,)
        )
        resolved_sha: str | None = None
        for ref_candidate in candidate_refs:
            verify_proc = run_git(
                dest,
                ["rev-parse", "--verify", f"{ref_candidate}^{{commit}}"],
                timeout=10,
            )
            if verify_proc.returncode == 0 and (sha := verify_proc.stdout.strip()):
                resolved_sha = sha
                break
        if resolved_sha is None:
            remove_directory_tree(dest, ignore_errors=True)
            return None
        run_git(
            dest,
            ["checkout", "--detach", "--force", "-q", resolved_sha],
            timeout=60,
            check=True,
        )
        return resolved_sha
    except (OSError, subprocess.SubprocessError):
        remove_directory_tree(dest, ignore_errors=True)
        return None


# ------------------------------------------------------------------
# Read-only Git, frontier-lineage, path, and fingerprint queries
# ------------------------------------------------------------------


def resolve_git_common_dir(checkout: Path) -> Path | None:
    """Return the resolved Git `common_dir` for `checkout`, or `None` if not a Git repository."""
    if not checkout.exists():
        return None
    dot_git = checkout / ".git"
    if not dot_git.exists():
        return None
    with suppress(OSError):
        if dot_git.is_dir():
            return dot_git.resolve()
        if dot_git.is_file():
            raw_line = dot_git.read_text(encoding="utf-8", errors="ignore").splitlines()
            first = raw_line[0].strip() if raw_line else ""
            if first.startswith("gitdir:"):
                gitdir_raw = first[len("gitdir:") :].strip()
                if gitdir_raw:
                    gitdir_path = Path(gitdir_raw)
                    if not gitdir_path.is_absolute():
                        gitdir_path = checkout / gitdir_path
                    resolved_gitdir = gitdir_path.resolve()
                    commondir_file = resolved_gitdir / "commondir"
                    if commondir_file.is_file():
                        common_raw = commondir_file.read_text(
                            encoding="utf-8", errors="ignore"
                        ).strip()
                        if common_raw:
                            common_path = Path(common_raw)
                            if not common_path.is_absolute():
                                common_path = resolved_gitdir / common_path
                            resolved_common = common_path.resolve()
                            if resolved_common.is_dir():
                                return resolved_common
                    elif resolved_gitdir.is_dir():
                        return resolved_gitdir
    with suppress(OSError, subprocess.SubprocessError):
        resolved_checkout = checkout.resolve()
        proc = run_git(
            resolved_checkout,
            ["rev-parse", "--git-common-dir"],
            env={
                **clean_git_subprocess_env(),
                "GIT_CEILING_DIRECTORIES": str(resolved_checkout.parent),
            },
            timeout=10,
            check=True,
        )
        if raw := proc.stdout.strip():
            resolved_common = (resolved_checkout / raw).resolve()
            if resolved_common.is_dir():
                return resolved_common
    return None


def resolve_git_head(checkout: Path) -> str | None:
    """Return the resolved `HEAD` commit SHA for `checkout`, or `None` if unavailable."""
    if not (checkout / ".git").exists():
        return None
    with suppress(OSError, subprocess.SubprocessError):
        resolved_checkout = checkout.resolve()
        proc = run_git(
            resolved_checkout,
            ["rev-parse", "HEAD"],
            env={
                **clean_git_subprocess_env(),
                "GIT_CEILING_DIRECTORIES": str(resolved_checkout.parent),
            },
            timeout=10,
            check=True,
        )
        if sha := proc.stdout.strip():
            return sha
    return None


def is_git_working_tree_dirty(checkout: Path) -> bool:
    """Return True if Git `checkout` has tracked modifications or untracked files."""
    try:
        proc = run_git(
            checkout,
            ["status", "--porcelain", "--untracked-files=all"],
            timeout=10,
            check=True,
        )
    except (OSError, subprocess.SubprocessError):
        return True
    return bool(proc.stdout.strip())


def is_git_commit_ancestor(checkout: Path, base_commit: str) -> bool:
    """Return True if `base_commit` is an ancestor of `HEAD` inside Git `checkout`."""
    try:
        proc = run_git(
            checkout,
            ["merge-base", "--is-ancestor", base_commit, "HEAD"],
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return proc.returncode == 0


def commit_dirty_git_checkout(checkout: Path, commit_message: str) -> None:
    """Commit any uncommitted changes on `checkout`'s detached HEAD so a seeded `#0` starts clean."""
    resolved = checkout.resolve()
    if not (resolved / ".git").exists():
        return
    with suppress(OSError, subprocess.SubprocessError):
        status = run_git(resolved, ["status", "--porcelain"], timeout=10)
        if not status.stdout.strip():
            return
        run_git(resolved, ["add", "-A"], timeout=15, check=True)
        run_git(
            resolved,
            ["commit", "-q", "--no-gpg-sign", "--no-verify", "-m", commit_message],
            git_flags=("-c", "user.name=ForeRSI", "-c", "user.email=forersi@local"),
            timeout=15,
            check=True,
        )


def has_valid_owned_git_metadata(workspace: Path) -> bool:
    """Return True only when `workspace / '.git'` is genuinely owned by `workspace`.

    Guards against both copied linked-worktree `.git` files (whose `admin/gitdir` points to a
    sibling checkout) and copied `.git/` directories (whose `worktrees/<name>/gitdir` entries
    point to linked checkouts whose `.git` files point back to another repository).
    """
    if workspace.is_symlink() or not workspace.is_dir():
        return False
    resolved = workspace.resolve()
    dot_git = resolved / ".git"
    if dot_git.is_symlink() or not dot_git.exists():
        return False
    if dot_git.is_file():
        common = resolve_git_common_dir(resolved)
        if common is None:
            return False
        admin = read_git_worktree_admin_dir(resolved, common)
        if admin is None:
            return False
        back_ptr = admin / "gitdir"
        if not back_ptr.is_file() or back_ptr.is_symlink():
            return False
        with suppress(OSError):
            raw_recorded = back_ptr.read_text(encoding="utf-8", errors="replace").strip()
            if raw_recorded:
                recorded = Path(raw_recorded)
                resolved_recorded = (
                    recorded.resolve() if recorded.is_absolute() else (admin / recorded).resolve()
                )
                return same_directory(resolved_recorded, dot_git)
        return False
    if dot_git.is_dir():
        if not (dot_git / "HEAD").is_file() or not (dot_git / "objects").is_dir():
            return False
        worktrees_dir = dot_git / "worktrees"
        if not worktrees_dir.exists():
            return True
        if worktrees_dir.is_symlink() or not worktrees_dir.is_dir():
            return False
        with suppress(OSError):
            for entry in worktrees_dir.iterdir():
                if entry.is_symlink() or not entry.is_dir():
                    continue
                gitdir_file = entry / "gitdir"
                if not gitdir_file.is_file() or gitdir_file.is_symlink():
                    return False
                raw_linked = gitdir_file.read_text(encoding="utf-8", errors="replace").strip()
                if not raw_linked:
                    return False
                linked_git = Path(raw_linked)
                if not linked_git.is_absolute():
                    linked_git = entry / linked_git
                if not linked_git.exists() and not linked_git.is_symlink():
                    # Stale unpruned worktree whose checkout directory was removed earlier;
                    # do not misclassify the valid primary repo as a copied `.git/` directory.
                    continue
                if linked_git.is_symlink() or not linked_git.is_file():
                    return False
                linked_raw = linked_git.read_text(encoding="utf-8", errors="replace").strip()
                if not linked_raw.lower().startswith("gitdir:"):
                    return False
                linked_target_raw = linked_raw.split(":", 1)[1].strip()
                if not linked_target_raw:
                    return False
                linked_target = Path(linked_target_raw)
                if not linked_target.is_absolute():
                    linked_target = linked_git.parent / linked_target
                if not same_directory(linked_target.resolve(), entry.resolve()):
                    return False
            return True
        return False
    return False


def ensure_workspace_git_metadata(
    workspace: Path,
    *,
    parent_workspace: Path | None = None,
    repo_checkout: Path | None = None,
) -> bool:
    """Attach linked `.git` worktree metadata to a populated `workspace` whose `.git` was stripped.

    Called before snapshotting, archiving, or submitting a populated workspace so accidental
    `cp -a` / `rsync --delete` overwrites recover fast Git lineage without touching any working-tree
    files. Leaves plain non-Git sessions untouched when neither `parent_workspace` nor `repo_checkout`
    points to a valid Git checkout.

    Repair flow:
        validate populated non-symlink `workspace` missing valid owned `.git`
            --> resolve durable `(common_dir, head_rev)` from `parent_workspace` or `repo_checkout`
            --> lock `common_dir` --> `git worktree prune`
            --> `git worktree add --no-checkout --detach <tmp_wt> <head_rev>`
            --> bind `workspace/.git` <-> `<admin_dir>/gitdir` --> `git reset --mixed -q HEAD`
        [any error] --> unlink `workspace/.git` if newly created & prune `common_dir` (files untouched)
    """
    if workspace.is_symlink() or not is_populated_checkout_directory(workspace):
        return False
    resolved = workspace.resolve()
    resolved_git = resolved / ".git"
    if resolved_git.exists() or resolved_git.is_symlink():
        if has_valid_owned_git_metadata(resolved):
            return True
        if resolved_git.is_file() or resolved_git.is_symlink():
            # Copied or broken sibling `.git` pointer; unlink & repair cleanly.
            with suppress(OSError):
                resolved_git.unlink(missing_ok=True)
        else:
            return False
    if resolved_git.exists() or resolved_git.is_symlink():
        return False

    anchor_common: Path | None = None
    anchor_head: str | None = None
    for candidate in (parent_workspace, repo_checkout):
        if candidate is None or candidate.is_symlink() or not candidate.is_dir():
            continue
        resolved_anchor = candidate.resolve()
        if (
            same_directory(resolved_anchor, resolved)
            or inside_directory(resolved_anchor, resolved)
            or not (resolved_anchor / ".git").exists()
        ):
            continue
        common_dir = resolve_git_common_dir(resolved_anchor)
        head_rev = resolve_git_head(resolved_anchor)
        if (
            common_dir is not None
            and head_rev is not None
            and not same_directory(common_dir, resolved)
            and not inside_directory(common_dir, resolved)
        ):
            anchor_common = common_dir
            anchor_head = head_rev
            break
    if anchor_common is None or anchor_head is None:
        return False

    created_git_pointer = False
    try:
        with acquire_git_worktree_lock(anchor_common):
            if resolved_git.exists():
                return has_valid_owned_git_metadata(resolved)
            with tempfile.TemporaryDirectory(prefix="forersi-git-repair-") as temp_root:
                temp_wt = Path(temp_root) / (resolved.name or f"wt-{uuid4().hex[:8]}")
                run_git(anchor_common, ["worktree", "prune"], timeout=15)
                run_git(
                    anchor_common,
                    ["worktree", "add", "--no-checkout", "--detach", str(temp_wt), anchor_head],
                    timeout=30,
                    check=True,
                )
                admin_dir = read_git_worktree_admin_dir(temp_wt, anchor_common)
                if admin_dir is None:
                    raise OSError(f"Missing Git worktree admin dir for {temp_wt}")
                resolved_admin = admin_dir.resolve()
                write_private_text(
                    resolved_git,
                    f"gitdir: {resolved_admin.as_posix()}\n",
                    newline="\n",
                    dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
                )
                created_git_pointer = True
                write_private_text(
                    resolved_admin / "gitdir",
                    f"{resolved_git.as_posix()}\n",
                    newline="\n",
                    dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
                )
        # Rebuild the worktree's private index OUTSIDE the shared `common_dir` lock.
        if not resolved_git.is_file():
            raise OSError(f"Missing repaired .git pointer at {resolved_git}")
        run_git(
            resolved,
            ["reset", "--mixed", "-q", "HEAD"],
            env={**clean_git_subprocess_env(), "GIT_CEILING_DIRECTORIES": str(resolved.parent)},
            timeout=30,
            check=True,
        )
        if (
            resolve_git_head(resolved) != anchor_head
            or resolve_git_common_dir(resolved) != anchor_common
        ):
            raise OSError(f"Repaired Git metadata failed verification for {resolved}")
        logger.info(
            "Repaired missing .git worktree metadata for {} from {} (HEAD={}).",
            resolved,
            anchor_common,
            anchor_head[:12],
        )
        return True
    except (OSError, subprocess.SubprocessError) as error:
        if created_git_pointer:
            with suppress(OSError):
                resolved_git.unlink(missing_ok=True)
        with (
            suppress(OSError, subprocess.SubprocessError),
            acquire_git_worktree_lock(anchor_common),
        ):
            run_git(anchor_common, ["worktree", "prune"], timeout=15)
        logger.warning("Could not repair missing .git metadata for {}: {}", resolved, error)
        return False


def frontier_leader_exploration_ids(
    pool: ExplorationPool,
    *,
    include_reference: bool = True,
) -> set[str]:
    """Return non-baseline `exploration_id`s holding unbeaten `best_source` (or `best_reference_source`) records."""
    source_keys = (
        ("best_source", "best_reference_source") if include_reference else ("best_source",)
    )
    leaders: set[str] = set()
    for row in pool.comparison_catalog():
        for key in source_keys:
            source = row.get(key)
            if isinstance(source, str):
                norm = source.strip().lstrip("#")
                if norm and norm != BASELINE_ID:
                    leaders.add(norm)
    return leaders


def ensure_git_repo_initialized(
    workspace: Path,
    *,
    commit_message: str = "Initial ForeRSI #0 baseline",
) -> bool:
    """Initialize a non-Git or empty `#0` workspace into a clean Git repo while preserving external symlinks.

    External symlinks (e.g., large `.gitignore`d datasets or read-only shared dirs) are recorded in
    `.git/info/exclude` so Git never dereferences or commits host-specific symlink paths while child
    worktrees recreate them as lightweight symlinks via `preserve_gitignored_symlinks`.
    """
    if workspace.is_symlink():
        return False
    workspace.mkdir(mode=0o755, parents=True, exist_ok=True)
    resolved = workspace.resolve()
    if (resolved / ".git").exists() and resolve_git_head(resolved) is not None:
        return True

    try:
        if not (resolved / ".git").exists():
            run_git(resolved, ["init", "--quiet"], timeout=30, check=True)
        run_git(resolved, ["config", "core.autocrlf", "false"], timeout=15, check=True)

        external_symlinks = _collect_external_symlink_relpaths(resolved)
        desired_excludes = [*_DEFAULT_GIT_INFO_EXCLUDES, *(f"/{rel}" for rel in external_symlinks)]
        exclude_file = resolved / ".git" / "info" / "exclude"
        exclude_file.parent.mkdir(parents=True, exist_ok=True)
        existing_lines = (
            exclude_file.read_text(encoding="utf-8", errors="replace").splitlines()
            if exclude_file.is_file()
            else []
        )
        existing_set = set(existing_lines)
        additions = [entry for entry in desired_excludes if entry not in existing_set]
        if additions:
            merged = "\n".join([*existing_lines, *additions]).rstrip() + "\n"
            write_private_text(exclude_file, merged, newline="\n")

        run_git(resolved, ["add", "-A"], timeout=30, check=True)
        run_git(
            resolved,
            [
                "commit",
                "--allow-empty",
                "-q",
                "--no-gpg-sign",
                "--no-verify",
                "-m",
                commit_message,
            ],
            git_flags=("-c", "user.name=ForeRSI", "-c", "user.email=forersi@local"),
            timeout=30,
            check=True,
        )
        return resolve_git_head(resolved) is not None
    except (OSError, subprocess.SubprocessError) as error:
        logger.warning("Could not initialize Git repo at {}: {}", resolved, error)
        return False


def _collect_external_symlink_relpaths(root: Path) -> list[str]:
    """Return sorted relative POSIX paths of symlinks under `root` pointing outside `root`."""
    external: list[str] = []
    skip_dirs = FINGERPRINT_SKIPPED_DIRS
    with suppress(OSError):
        for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
            current = Path(dirpath)
            kept_dirs: list[str] = []
            for dname in sorted(dirnames):
                if dname in skip_dirs:
                    continue
                dpath = current / dname
                if dpath.is_symlink():
                    with suppress(OSError, ValueError):
                        target = (dpath.parent / os.readlink(dpath)).resolve(strict=False)
                        if not target.is_relative_to(root):
                            external.append(dpath.relative_to(root).as_posix())
                    continue
                kept_dirs.append(dname)
            dirnames[:] = kept_dirs
            for fname in sorted(filenames):
                fpath = current / fname
                if fpath.is_symlink():
                    with suppress(OSError, ValueError):
                        target = (fpath.parent / os.readlink(fpath)).resolve(strict=False)
                        if not target.is_relative_to(root):
                            external.append(fpath.relative_to(root).as_posix())
    return sorted(dict.fromkeys(external))


def preserve_gitignored_symlinks(src: Path, dest: Path) -> None:
    """Recreate `.gitignore`d / external read-only dataset symlinks from `src` into `dest`."""
    if not src.is_dir() or not dest.is_dir():
        return
    resolved_src = src.resolve()
    resolved_dest = dest.resolve()
    skip_dirs = FINGERPRINT_SKIPPED_DIRS
    with suppress(OSError):
        for dirpath, dirnames, filenames in os.walk(resolved_src, followlinks=False):
            current = Path(dirpath)
            kept_dirs: list[str] = []
            for dname in sorted(dirnames):
                if dname in skip_dirs:
                    continue
                dpath = current / dname
                if dpath.is_symlink():
                    _recreate_ignored_symlink(resolved_src, resolved_dest, dpath)
                    continue
                kept_dirs.append(dname)
            dirnames[:] = kept_dirs
            for fname in sorted(filenames):
                fpath = current / fname
                if fpath.is_symlink():
                    _recreate_ignored_symlink(resolved_src, resolved_dest, fpath)


def _mirror_symlink(src: Path, dest: Path, link_path: Path, dest_entry: Path) -> None:
    """Create `dest_entry` mirroring symlink `link_path`, falling back to a Windows junction for dirs."""
    raw_target = os.readlink(link_path)
    resolved_target = (link_path.parent / raw_target).resolve(strict=False)
    dest_entry.parent.mkdir(parents=True, exist_ok=True)
    if resolved_target.is_relative_to(src):
        rel_target = dest / resolved_target.relative_to(src)
        link_target = str(rel_target) if Path(raw_target).is_absolute() else raw_target
        junction_target = rel_target
    else:
        link_target = str(resolved_target)
        junction_target = resolved_target
    target_is_dir = resolved_target.is_dir()
    try:
        os.symlink(link_target, dest_entry, target_is_directory=target_is_dir)
    except OSError as error:
        if os.name == "nt" and getattr(error, "winerror", None) == 1314 and target_is_dir:
            link_directory(dest_entry, junction_target, replace_stale=True)
            return
        raise


def _recreate_ignored_symlink(src: Path, dest: Path, link_path: Path) -> None:
    """Mirror a single symlink from `src` into `dest` when absent, preserving external targets."""
    with suppress(OSError, ValueError):
        rel = link_path.relative_to(src)
        dest_entry = safe_checkout_entry(dest, rel.as_posix())
        if dest_entry is None or dest_entry.exists() or is_link_or_junction(dest_entry):
            return
        _mirror_symlink(src, dest, link_path, dest_entry)


def is_imported_code_snapshot(pool: ExplorationPool, item: ExplorationItem) -> bool:
    """Return True when `item` is an imported `--reference` code snapshot rather than a code-free audit row."""
    if item.reused_from is None or item.exploration_id is None:
        return False
    if item.code_workspace_path:
        return True
    from forersi.workflow_runtimes.exploration_pool.git_lineage import resolve_node_snapshot_ref

    return resolve_node_snapshot_ref(pool, item.exploration_id) is not None


def is_populated_checkout_directory(raw_path: str | Path | None) -> bool:
    """Return True if `raw_path` is a non-symlink directory containing at least one non-`.git` entry."""
    if not raw_path:
        return False
    candidate = Path(raw_path)
    with suppress(OSError):
        return (
            not candidate.is_symlink()
            and candidate.is_dir()
            and any(entry.name != ".git" for entry in candidate.iterdir())
        )
    return False


def safe_checkout_entry(root: Path, rel_str: str) -> Path | None:
    """Return `root / rel_str` without resolving a leaf symlink when no parent escapes `root`."""
    rel = Path(rel_str)
    if rel.is_absolute() or not rel.parts:
        return None
    current = root
    for part in rel.parts[:-1]:
        if part in ("", ".", ".."):
            return None
        current = current / part
        if current.is_symlink():
            return None
    leaf = rel.parts[-1]
    if leaf in ("", ".", ".."):
        return None
    candidate = current / leaf
    try:
        if not candidate.parent.resolve().is_relative_to(root):
            return None
    except OSError:
        return None
    return candidate


def safe_regular_checkout_file(root: Path, rel_str: str) -> Path | None:
    """Return `root / rel_str` when every hop is symlink-free and ends at a regular file."""
    target = safe_checkout_entry(root, rel_str)
    if target is None or target.is_symlink() or not target.is_file():
        return None
    return target


def inside_directory(path: Path, directory: Path) -> bool:
    """Return True if `directory` is an ancestor of `path` (by string or `samefile` identity)."""
    return any(same_directory(parent, directory) for parent in path.parents)


def same_directory(left: Path, right: Path) -> bool:
    """Return True if `left` and `right` share the same path string or existing filesystem inode."""
    if str(left) == str(right):
        return True
    try:
        return left.samefile(right)
    except OSError:
        return False


def list_non_ignored_workspace_files(
    root: Path,
    *,
    skipped_dirs: Collection[str],
    ignored_suffixes: tuple[str, ...] = (),
    excluded_roots: Sequence[Path] = (),
    max_files: int | None = None,
    use_git_ls_files: bool = True,
    skip_egg_info: bool = False,
) -> list[str]:
    """Return sorted non-symlink relative POSIX file paths under `root`, honoring `.gitignore` and exclusions."""
    resolved_root = root.resolve()
    skipped_set = frozenset(skipped_dirs)
    lower_suffixes = tuple(suffix.lower() for suffix in ignored_suffixes)
    resolved_excluded = tuple(path.resolve() for path in excluded_roots)
    excluded_prefixes: tuple[str, ...] = ()
    if resolved_excluded:
        if any(
            resolved_root == excluded or resolved_root.is_relative_to(excluded)
            for excluded in resolved_excluded
        ):
            return []
        excluded_prefixes = tuple(
            excluded.relative_to(resolved_root).as_posix()
            for excluded in resolved_excluded
            if excluded.is_relative_to(resolved_root)
        )

    def is_excluded_rel_posix(rel_posix: str) -> bool:
        return bool(excluded_prefixes) and any(
            rel_posix == prefix or rel_posix.startswith(f"{prefix}/")
            for prefix in excluded_prefixes
        )

    def is_excluded_path(candidate: Path) -> bool:
        return bool(resolved_excluded) and any(
            candidate == excluded or candidate.is_relative_to(excluded)
            for excluded in resolved_excluded
        )

    def is_skipped_rel_path(rel_posix: str, *, apply_skipped_dirs: bool = True) -> bool:
        if not rel_posix:
            return True
        if lower_suffixes and rel_posix.lower().endswith(lower_suffixes):
            return True
        parts = rel_posix.split("/")
        return any(
            part in ("", ".", "..", ".git")
            or (apply_skipped_dirs and part in skipped_set)
            or (apply_skipped_dirs and skip_egg_info and part.lower().endswith(".egg-info"))
            for part in parts
        )

    if use_git_ls_files and (resolved_root / ".git").exists():
        with suppress(OSError, subprocess.SubprocessError):
            # Split `--cached` vs `--others` so Git-tracked source files inside `build/`, `dist/`,
            # or `target/` are NEVER skipped during snapshots or retired-workspace archival (#35).
            tracked_proc = run_git(
                resolved_root,
                ["ls-files", "--cached", "-z"],
                timeout=15,
                binary=True,
            )
            others_proc = run_git(
                resolved_root,
                ["ls-files", "--others", "--exclude-standard", "-z"],
                timeout=15,
                binary=True,
            )
            if tracked_proc.returncode == 0 and others_proc.returncode == 0:
                git_paths: list[str] = []
                seen_paths: set[str] = set()
                for proc, apply_skipped_dirs in ((tracked_proc, False), (others_proc, True)):
                    for raw_entry in proc.stdout.split(b"\x00"):
                        if not raw_entry:
                            continue
                        rel_posix = raw_entry.decode("utf-8", errors="surrogateescape").replace(
                            "\\", "/"
                        )
                        if (
                            rel_posix in seen_paths
                            or is_excluded_rel_posix(rel_posix)
                            or is_skipped_rel_path(rel_posix, apply_skipped_dirs=apply_skipped_dirs)
                        ):
                            continue
                        candidate = resolved_root / rel_posix
                        if candidate.is_symlink() or not candidate.is_file():
                            continue
                        seen_paths.add(rel_posix)
                        git_paths.append(rel_posix)
                git_paths.sort()
                return git_paths[:max_files] if max_files is not None else git_paths

    rel_paths: list[str] = []
    with suppress(OSError):
        for dirpath, dirnames, filenames in os.walk(resolved_root, followlinks=False):
            current_dir = Path(dirpath)
            if is_excluded_path(current_dir):
                dirnames[:] = []
                continue
            dirnames[:] = [
                name
                for name in sorted(dirnames)
                if name not in skipped_set
                and not (skip_egg_info and name.lower().endswith(".egg-info"))
                and not (current_dir / name).is_symlink()
                and not is_excluded_path(current_dir / name)
            ]
            for filename in sorted(filenames):
                if max_files is not None and len(rel_paths) >= max_files:
                    return rel_paths
                if filename in skipped_set:
                    continue
                candidate = current_dir / filename
                if candidate.is_symlink() or is_excluded_path(candidate):
                    continue
                rel_posix = candidate.relative_to(resolved_root).as_posix()
                if not is_skipped_rel_path(rel_posix):
                    rel_paths.append(rel_posix)
    return rel_paths


def compute_workspace_fingerprint(checkout: Path) -> str | None:
    """Return the native Git tree OID (`git-tree:<oid>`) for `checkout` without mutating it.

    For Git checkouts, copies the live index into a temporary `GIT_INDEX_FILE` with an isolated
    `GIT_OBJECT_DIRECTORY` (and read-only `GIT_ALTERNATE_OBJECT_DIRECTORIES`), stages tracked
    updates (`git add -u`) plus non-ignored untracked files (`git ls-files --others --exclude-standard -z`
    filtered by `is_ignored_fingerprint_rel_path`), and runs `git write-tree` — zero source repo
    mutation, zero dangling objects, and exact parity with `commit_workspace_snapshot_ref`.
    For plain non-Git directories, runs the same native `git write-tree` against a temporary bare
    `GIT_DIR` with `GIT_WORK_TREE=checkout`, never touching the source directory.
    """
    if checkout.is_symlink() or not checkout.is_dir():
        return None
    resolved = checkout.resolve()
    base_env = clean_git_subprocess_env()
    try:
        if (resolved / ".git").exists():
            return _compute_git_tree_oid(resolved, base_env=base_env)
        return _compute_non_git_tree_oid(resolved, base_env=base_env)
    except (OSError, subprocess.SubprocessError):
        return None


def _resolve_git_index_path(resolved: Path) -> Path | None:
    """Resolve the active Git index file for `resolved` in pure Python without spawning `git`."""
    dot_git = resolved / ".git"
    with suppress(OSError):
        if dot_git.is_dir():
            return (dot_git / "index").resolve()
        if dot_git.is_file():
            lines = dot_git.read_text(encoding="utf-8", errors="ignore").splitlines()
            first = lines[0].strip() if lines else ""
            if first.startswith("gitdir:"):
                gitdir_raw = first[len("gitdir:") :].strip()
                if gitdir_raw:
                    gitdir_path = Path(gitdir_raw)
                    if not gitdir_path.is_absolute():
                        gitdir_path = resolved / gitdir_path
                    return (gitdir_path.resolve() / "index").resolve()
    return None


def _scan_porcelain_z_changes(raw_status: bytes) -> tuple[bool, bool]:
    """Return `(has_unstaged_tracked, has_untracked)` from `git status --porcelain=v1 -z` bytes."""
    has_unstaged_tracked = False
    has_untracked = False
    tokens = raw_status.split(b"\x00")
    idx = 0
    total = len(tokens)
    while idx < total:
        entry = tokens[idx]
        idx += 1
        if len(entry) < 3:
            continue
        x_code = entry[0:1]
        y_code = entry[1:2]
        if x_code == b"?" and y_code == b"?":
            has_untracked = True
        else:
            if y_code != b" ":
                has_unstaged_tracked = True
            if x_code in (b"R", b"C"):
                # Rename/copy emits a second NUL-terminated original path token.
                idx += 1
    return has_unstaged_tracked, has_untracked


def _compute_git_tree_oid(resolved: Path, *, base_env: Mapping[str, str]) -> str | None:
    """Compute `git-tree:<oid>` over tracked, staged, and non-ignored untracked files read-only."""
    status_proc = run_git(
        resolved,
        ["status", "--porcelain=v1", "-z", "--untracked-files=normal"],
        env=base_env,
        timeout=30,
        binary=True,
    )
    has_unstaged_tracked = True
    has_untracked = True
    if status_proc.returncode == 0:
        if not status_proc.stdout:
            head_tree = run_git(
                resolved,
                ["rev-parse", "--verify", "HEAD^{tree}"],
                env=base_env,
                timeout=15,
            )
            if head_tree.returncode == 0 and (clean_oid := head_tree.stdout.strip()):
                return f"git-tree:{clean_oid}"
        else:
            has_unstaged_tracked, has_untracked = _scan_porcelain_z_changes(status_proc.stdout)

    common_dir = resolve_git_common_dir(resolved)
    source_index = _resolve_git_index_path(resolved)
    if source_index is None:
        index_proc = run_git(
            resolved, ["rev-parse", "--git-path", "index"], env=base_env, timeout=15
        )
        raw_index = index_proc.stdout.strip() if index_proc.returncode == 0 else ""
        source_index = (
            (Path(raw_index) if Path(raw_index).is_absolute() else (resolved / raw_index)).resolve()
            if raw_index
            else None
        )
    untracked_paths: list[str] = []
    nested_untracked_files: list[tuple[str, Path]] = []
    total_untracked_bytes = 0

    def _within_untracked_budget(candidate: Path) -> bool:
        nonlocal total_untracked_bytes
        if candidate.is_symlink():
            return True
        try:
            file_size = candidate.stat().st_size
        except OSError:
            return False
        if (
            file_size > MAX_SNAPSHOT_UNTRACKED_FILE_BYTES
            or total_untracked_bytes + file_size > MAX_SNAPSHOT_UNTRACKED_TOTAL_BYTES
        ):
            return False
        total_untracked_bytes += file_size
        return True

    if has_untracked:
        untracked_proc = run_git(
            resolved,
            ["ls-files", "--others", "--exclude-standard", "-z"],
            env=base_env,
            timeout=30,
            check=True,
            binary=True,
        )
        for raw_entry in untracked_proc.stdout.split(b"\x00"):
            if not raw_entry:
                continue
            decoded = raw_entry.decode("utf-8", errors="surrogateescape")
            if decoded.endswith("/"):
                dir_rel = Path(decoded.rstrip("/")).as_posix()
                if is_ignored_fingerprint_rel_path(
                    dir_rel, untracked=True, skipped_dirs=ALWAYS_SKIPPED_UNTRACKED_DIRS
                ):
                    continue
                sub_dir = safe_checkout_entry(resolved, dir_rel)
                if sub_dir is None or sub_dir.is_symlink() or not sub_dir.is_dir():
                    continue
                sub_is_git = (sub_dir / ".git").exists()
                sub_files = list_non_ignored_workspace_files(
                    sub_dir,
                    skipped_dirs=(
                        ALWAYS_SKIPPED_UNTRACKED_DIRS if sub_is_git else FINGERPRINT_SKIPPED_DIRS
                    ),
                    ignored_suffixes=FINGERPRINT_IGNORED_SUFFIXES,
                    use_git_ls_files=sub_is_git,
                    skip_egg_info=True,
                )
                for sub_rel in sub_files:
                    full_rel = f"{dir_rel}/{sub_rel}"
                    if is_ignored_fingerprint_rel_path(
                        full_rel, untracked=True, skipped_dirs=ALWAYS_SKIPPED_UNTRACKED_DIRS
                    ):
                        continue
                    sub_file = safe_regular_checkout_file(resolved, full_rel)
                    if sub_file is not None and _within_untracked_budget(sub_file):
                        nested_untracked_files.append((full_rel, sub_file))
                continue
            rel_posix = Path(decoded).as_posix()
            if is_ignored_fingerprint_rel_path(
                rel_posix, untracked=True, skipped_dirs=ALWAYS_SKIPPED_UNTRACKED_DIRS
            ):
                continue
            entry = safe_checkout_entry(resolved, rel_posix)
            if (
                entry is not None
                and (entry.is_file() or entry.is_symlink())
                and _within_untracked_budget(entry)
            ):
                untracked_paths.append(rel_posix)

    with tempfile.TemporaryDirectory(prefix="forersi-git-tree-") as temp_dir:
        temp_root = Path(temp_dir)
        temp_index = temp_root / "index"
        temp_objects = temp_root / "objects"
        temp_objects.mkdir(mode=0o700, exist_ok=True)
        index_env = {
            **base_env,
            "GIT_INDEX_FILE": str(temp_index),
            "GIT_OBJECT_DIRECTORY": str(temp_objects),
        }
        if common_dir is not None:
            index_env["GIT_ALTERNATE_OBJECT_DIRECTORIES"] = str((common_dir / "objects").resolve())
        if source_index is not None and source_index.is_file():
            shutil.copy2(source_index, temp_index)
        else:
            head_rev = resolve_git_head(resolved)
            if head_rev is not None:
                run_git(resolved, ["read-tree", head_rev], env=index_env, timeout=30, check=True)
            else:
                run_git(resolved, ["read-tree", "--empty"], env=index_env, timeout=15, check=True)
        if has_unstaged_tracked:
            run_git(
                resolved,
                ["add", "-u"],
                git_flags=("-c", "core.autocrlf=false"),
                env=index_env,
                timeout=60,
                check=True,
            )
        if untracked_paths:
            encoded_paths = b"\x00".join(
                rel_path.encode("utf-8", errors="surrogateescape") for rel_path in untracked_paths
            )
            run_git(
                resolved,
                ["add", "-f", "--pathspec-from-file=-", "--pathspec-file-nul"],
                git_flags=("-c", "core.autocrlf=false", "--literal-pathspecs"),
                input_bytes=encoded_paths,
                env=index_env,
                timeout=60,
                check=True,
                binary=True,
            )
        if nested_untracked_files:
            index_entries: list[bytes] = []
            chunk_size = 64
            for offset in range(0, len(nested_untracked_files), chunk_size):
                chunk = nested_untracked_files[offset : offset + chunk_size]
                hash_proc = run_git(
                    resolved,
                    ["hash-object", "-w", "--no-filters", "--", *(str(p) for _, p in chunk)],
                    env=index_env,
                    timeout=60,
                    check=True,
                )
                oids = [line.strip() for line in hash_proc.stdout.splitlines() if line.strip()]
                if len(oids) != len(chunk):
                    return None
                for (full_rel, sub_file), blob_oid in zip(chunk, oids, strict=True):
                    mode = (
                        "100755"
                        if (os.name != "nt" and bool(sub_file.stat().st_mode & 0o111))
                        else "100644"
                    )
                    index_entries.append(
                        f"{mode} {blob_oid}\t".encode("ascii")
                        + full_rel.encode("utf-8", errors="surrogateescape")
                    )
            if index_entries:
                run_git(
                    resolved,
                    ["update-index", "-z", "--index-info"],
                    input_bytes=b"\x00".join(index_entries) + b"\x00",
                    env=index_env,
                    timeout=60,
                    check=True,
                    binary=True,
                )
        tree_proc = run_git(resolved, ["write-tree"], env=index_env, timeout=30, check=True)
        tree_oid = tree_proc.stdout.strip()
        return f"git-tree:{tree_oid}" if tree_oid else None


def _compute_non_git_tree_oid(resolved: Path, *, base_env: Mapping[str, str]) -> str | None:
    """Compute `git-tree:<oid>` for a plain non-Git directory using a temporary bare Git repo."""
    rel_paths = list_non_ignored_workspace_files(
        resolved,
        skipped_dirs=FINGERPRINT_SKIPPED_DIRS,
        ignored_suffixes=FINGERPRINT_IGNORED_SUFFIXES,
        use_git_ls_files=False,
        skip_egg_info=True,
    )
    with tempfile.TemporaryDirectory(prefix="forersi-git-tree-") as temp_dir:
        temp_root = Path(temp_dir)
        bare_git_dir = temp_root / "repo.git"
        run_git(
            None,
            ["init", "--bare", "--quiet", str(bare_git_dir)],
            env=base_env,
            timeout=15,
            check=True,
        )
        tree_env = {
            **base_env,
            "GIT_DIR": str(bare_git_dir),
            "GIT_WORK_TREE": str(resolved),
            "GIT_INDEX_FILE": str(temp_root / "index"),
        }
        if rel_paths:
            encoded_paths = b"\x00".join(
                rel_path.encode("utf-8", errors="surrogateescape") for rel_path in rel_paths
            )
            run_git(
                resolved,
                ["add", "-f", "--pathspec-from-file=-", "--pathspec-file-nul"],
                git_flags=("-c", "core.autocrlf=false", "--literal-pathspecs"),
                input_bytes=encoded_paths,
                env=tree_env,
                timeout=60,
                check=True,
                binary=True,
            )
        else:
            run_git(resolved, ["read-tree", "--empty"], env=tree_env, timeout=15, check=True)
        tree_proc = run_git(resolved, ["write-tree"], env=tree_env, timeout=30, check=True)
        tree_oid = tree_proc.stdout.strip()
        return f"git-tree:{tree_oid}" if tree_oid else None


def is_ignored_fingerprint_rel_path(
    rel_str: str,
    *,
    untracked: bool = True,
    skipped_dirs: Collection[str] = FINGERPRINT_SKIPPED_DIRS,
) -> bool:
    """Return True if `rel_str` is unsafe, or (when `untracked`) an ignored build/runtime artifact."""
    if not rel_str:
        return True
    parts = rel_str.split("/")
    if any(part in ("", ".", "..", ".git") for part in parts):
        return True
    if not untracked:
        return False
    if rel_str.lower().endswith(FINGERPRINT_IGNORED_SUFFIXES):
        return True
    return any(part in skipped_dirs or part.lower().endswith(".egg-info") for part in parts)


# ------------------------------------------------------------------
# Stage helpers: checkout materialization, CoW cloning, and digesting
# ------------------------------------------------------------------


def _has_escaping_symlink(root: Path) -> bool:
    """Return True if any non-skipped symlink under `root` is absolute or resolves outside `root`."""
    resolved_root = root.resolve()

    def _is_unsafe_link(link_path: Path) -> bool:
        try:
            raw_target = os.readlink(link_path)
            if Path(raw_target).is_absolute():
                return True
            target = (link_path.parent / raw_target).resolve(strict=False)
            return not target.is_relative_to(resolved_root)
        except (OSError, ValueError):
            return True

    with suppress(OSError):
        for dirpath, dirnames, filenames in os.walk(resolved_root, followlinks=False):
            current = Path(dirpath)
            kept_dirs: list[str] = []
            for dname in dirnames:
                if dname in ALWAYS_SKIPPED_UNTRACKED_DIRS:
                    continue
                dpath = current / dname
                if is_link_or_junction(dpath):
                    if _is_unsafe_link(dpath):
                        return True
                    continue
                kept_dirs.append(dname)
            dirnames[:] = kept_dirs
            for fname in filenames:
                if fname in ALWAYS_SKIPPED_UNTRACKED_DIRS:
                    continue
                fpath = current / fname
                if is_link_or_junction(fpath) and _is_unsafe_link(fpath):
                    return True
    return False


def _try_cow_copy_tree(src: Path, dest: Path) -> bool:
    """Attempt an OS copy-on-write directory clone (`cp -cR` on macOS APFS, `cp -a --reflink=always` on Linux)."""
    if sys.platform == "darwin":
        cmd = ["cp", "-cR", str(src), str(dest)]
    elif sys.platform.startswith("linux"):
        cmd = ["cp", "-a", "--reflink=always", str(src), str(dest)]
    else:
        return False
    if _has_escaping_symlink(src):
        return False
    if dest.exists() or dest.is_symlink():
        remove_directory_tree(dest, ignore_errors=True)
    if dest.exists() or dest.is_symlink():
        return False
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=30,
            check=False,
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
    except (OSError, subprocess.SubprocessError):
        remove_directory_tree(dest, ignore_errors=True)
        return False
    if proc.returncode != 0:
        remove_directory_tree(dest, ignore_errors=True)
        return False
    with suppress(OSError):
        for dirpath, dirnames, filenames in os.walk(dest, followlinks=False):
            current = Path(dirpath)
            kept_dirs: list[str] = []
            for dname in dirnames:
                if dname in ALWAYS_SKIPPED_UNTRACKED_DIRS:
                    target = current / dname
                    if is_link_or_junction(target):
                        unlink_link_or_junction(target)
                    else:
                        remove_directory_tree(target, ignore_errors=True)
                    continue
                kept_dirs.append(dname)
            dirnames[:] = kept_dirs
            for fname in filenames:
                if fname in ALWAYS_SKIPPED_UNTRACKED_DIRS:
                    target = current / fname
                    if is_link_or_junction(target):
                        unlink_link_or_junction(target)
                    else:
                        target.unlink(missing_ok=True)
    return True


def materialize_workspace_checkout(
    source_workspace: Path,
    dest_workspace: Path,
    *,
    overwrite_non_empty: bool,
    standalone_git: bool,
    allow_alternates: bool = False,
) -> bool:
    """Provision a native Git worktree or standalone Git checkout at `dest_workspace`.

    When `source_workspace` is a plain non-Git directory, copies its tree via OS CoW clone when
    supported (falling back to `copy_tree_without_escaping_symlinks`) into `dest_workspace` and
    initializes a clean native Git repository at `dest_workspace` without mutating `source_workspace`.
    """
    if (
        not source_workspace.is_dir()
        or source_workspace.is_symlink()
        or dest_workspace.is_symlink()
    ):
        return False
    src = source_workspace.resolve()
    dest = dest_workspace.resolve()
    if src == dest or dest.is_relative_to(src) or src.is_relative_to(dest):
        return False
    if dest.exists():
        if not dest.is_dir():
            return False
        if not overwrite_non_empty and any(dest.iterdir()):
            return False

    if (src / ".git").exists():
        if standalone_git:
            if clone_standalone_git_with_overlay(src, dest, allow_alternates=allow_alternates):
                return True
        elif clone_git_worktree_with_overlay(src, dest):
            return True

    if dest.exists():
        remove_directory_tree(dest, ignore_errors=True)
    dest.parent.mkdir(parents=True, exist_ok=True)
    if not _try_cow_copy_tree(src, dest):
        copy_tree_without_escaping_symlinks(
            src,
            dest,
            ignore=shutil.ignore_patterns(*ALWAYS_SKIPPED_UNTRACKED_DIRS),
        )
    preserve_gitignored_symlinks(src, dest)
    ensure_git_repo_initialized(dest)
    return True


def read_git_worktree_admin_dir(checkout: Path, common_dir: Path) -> Path | None:
    """Return the `<common_dir>/worktrees/<name>` admin directory linked by `checkout / '.git'`."""
    git_pointer = checkout / ".git"
    if not git_pointer.is_file() or git_pointer.is_symlink():
        return None
    with suppress(OSError):
        raw_line = git_pointer.read_text(encoding="utf-8", errors="replace").strip()
        if not raw_line.lower().startswith("gitdir:"):
            return None
        target_raw = raw_line.split(":", 1)[1].strip()
        if not target_raw:
            return None
        admin_dir = (checkout / target_raw).resolve()
        worktrees_root = (common_dir / "worktrees").resolve()
        if admin_dir.is_dir() and admin_dir.parent == worktrees_root:
            return admin_dir
    return None


def clone_git_worktree_with_overlay(src: Path, dest: Path) -> bool:
    """Create a locked detached `git worktree` at `dest`, replay dirty files, and preserve ignored symlinks."""
    try:
        rev_proc = run_git(
            src,
            ["rev-parse", "HEAD", "--git-common-dir"],
            timeout=15,
            check=True,
        )
        lines = [line.strip() for line in rev_proc.stdout.splitlines() if line.strip()]
        if len(lines) < 2:
            return False
        head_rev = lines[0]
        common_dir = (src / lines[1]).resolve()
    except (OSError, subprocess.SubprocessError):
        return False

    try:
        with acquire_git_worktree_lock(common_dir):
            if dest.exists():
                remove_directory_tree(dest, ignore_errors=True)
            dest.parent.mkdir(parents=True, exist_ok=True)
            run_git(common_dir, ["worktree", "prune"], timeout=15)
            run_git(
                common_dir,
                ["worktree", "add", "--detach", str(dest), head_rev],
                timeout=60,
                check=True,
            )
        copy_git_dirty_overlay(src, dest)
        preserve_gitignored_symlinks(src, dest)
        return True
    except (OSError, subprocess.SubprocessError):
        remove_provisioned_workspace(dest, src)
        return False


def _init_standalone_git_with_alternates(dest: Path, src: Path, head_rev: str) -> bool:
    """Fast-path ephemeral read-only Git checkout sharing `src`'s object store via `alternates`."""
    common_dir = resolve_git_common_dir(src)
    if common_dir is None:
        return False
    objects_dir = (common_dir / "objects").resolve()
    if not objects_dir.is_dir():
        return False
    objects_line = objects_dir.as_posix()
    if "\n" in objects_line or "\r" in objects_line or objects_line.startswith(("#", '"')):
        return False
    if not prepare_clean_destination(dest, overwrite_non_empty=True):
        return False
    try:
        dest.mkdir(parents=True, exist_ok=True)
        run_git(dest, ["init", "--quiet"], timeout=30, check=True)
        run_git(dest, ["config", "core.autocrlf", "false"], timeout=15, check=True)
        alternates = dest / ".git" / "objects" / "info" / "alternates"
        alternates.parent.mkdir(parents=True, exist_ok=True)
        write_private_text(alternates, f"{objects_line}\n", newline="\n")
        run_git(
            dest,
            ["checkout", "--detach", "--force", "-q", head_rev],
            timeout=60,
            check=True,
        )
        return True
    except (OSError, subprocess.SubprocessError):
        remove_directory_tree(dest, ignore_errors=True)
        return False


def clone_standalone_git_with_overlay(
    src: Path,
    dest: Path,
    *,
    allow_alternates: bool = False,
) -> bool:
    """Clone `src` into a standalone Git repo at `dest` via shallow fetch (or alternates when opted in), replaying dirty files."""
    head_rev = resolve_git_head(src)
    if head_rev is None:
        return False
    initialized = (
        _init_standalone_git_with_alternates(dest, src, head_rev) if allow_alternates else False
    )
    if not initialized:
        initialized = (
            init_standalone_git_from_fetch(
                dest,
                src,
                "HEAD",
                overwrite_non_empty=True,
                shallow=True,
            )
            is not None
        )
    if not initialized:
        return False
    try:
        copy_git_dirty_overlay(src, dest)
        preserve_gitignored_symlinks(src, dest)
        return True
    except (OSError, subprocess.SubprocessError):
        remove_directory_tree(dest, ignore_errors=True)
        return False


def copy_git_dirty_overlay(src: Path, dest: Path) -> None:
    """Replay dirty, deleted, and untracked entries from Git checkout `src` onto `dest`."""
    status_proc = run_git(
        src,
        ["status", "--porcelain=v1", "-z", "--untracked-files=all"],
        timeout=30,
        check=True,
        binary=True,
    )
    tokens = status_proc.stdout.split(b"\x00")
    idx = 0
    while idx < len(tokens):
        entry = tokens[idx]
        idx += 1
        if len(entry) < 4:
            continue
        xy = entry[:2].decode("ascii", errors="replace")
        rel_str = entry[3:].decode("utf-8", errors="surrogateescape")
        # In `-z` porcelain v1, renames/copies emit `XY new_path\0orig_path\0`.
        if ("R" in xy or "C" in xy) and idx < len(tokens):
            orig_str = tokens[idx].decode("utf-8", errors="surrogateescape")
            idx += 1
            if "R" in xy:
                src_orig = safe_checkout_entry(src, orig_str)
                orig_target = safe_checkout_entry(dest, orig_str)
                if (
                    (src_orig is None or (not src_orig.exists() and not src_orig.is_symlink()))
                    and orig_target is not None
                    and (orig_target.is_symlink() or orig_target.is_file())
                ):
                    orig_target.unlink(missing_ok=True)
        if any(part in ALWAYS_SKIPPED_UNTRACKED_DIRS for part in Path(rel_str).parts):
            continue
        src_entry = safe_checkout_entry(src, rel_str)
        dest_entry = safe_checkout_entry(dest, rel_str)
        if src_entry is None or dest_entry is None:
            continue
        if src_entry.is_symlink():
            if is_link_or_junction(dest_entry):
                unlink_link_or_junction(dest_entry)
            elif dest_entry.is_file():
                dest_entry.unlink(missing_ok=True)
            with suppress(OSError, ValueError):
                _mirror_symlink(src, dest, src_entry, dest_entry)
        elif src_entry.is_file():
            if dest_entry.is_symlink():
                dest_entry.unlink(missing_ok=True)
            dest_entry.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_entry, dest_entry)
        elif not src_entry.exists() and (dest_entry.is_symlink() or dest_entry.is_file()):
            dest_entry.unlink(missing_ok=True)


def has_nested_git_marker(root: Path) -> bool:
    """Return True if `root` has any `.git` entry below its top-level directory."""
    skip_dirs = FINGERPRINT_SKIPPED_DIRS
    with suppress(OSError):
        for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
            if Path(dirpath) != root and (".git" in dirnames or ".git" in filenames):
                return True
            dirnames[:] = [d for d in dirnames if d not in skip_dirs]
    return False
