# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Host-serialized Git worktree, checkout provisioning, and filtered tree-OID primitives.

Owns per-repository `git worktree` serialization (`acquire_git_worktree_lock`), binary-stdin Git
subprocess invocation (`run_git`), filtered `git write-tree` fingerprinting (`write_filtered_git_tree`
& `compute_workspace_fingerprint`), read-only/standalone checkout helpers, and symlink preservation.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
from collections.abc import Collection, Generator, Mapping, Sequence
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import TYPE_CHECKING, Any

from loguru import logger

from forersi.utils.paths import (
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
    "EMPTY_TREE_OID",
    "FINGERPRINT_IGNORED_SUFFIXES",
    "FINGERPRINT_SKIPPED_DIRS",
    "GIT_WORKTREE_LOCK_FILENAME",
    "MAX_SNAPSHOT_UNTRACKED_FILE_BYTES",
    "MAX_SNAPSHOT_UNTRACKED_TOTAL_BYTES",
    "acquire_git_worktree_lock",
    "clean_git_subprocess_env",
    "compute_workspace_fingerprint",
    "ensure_git_repo_initialized",
    "frontier_leader_exploration_ids",
    "has_nested_git_marker",
    "init_standalone_git_from_fetch",
    "inside_directory",
    "is_git_working_tree_dirty",
    "is_ignored_fingerprint_rel_path",
    "is_imported_code_snapshot",
    "is_populated_checkout_directory",
    "is_safe_relative_symlink",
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
    "same_directory",
    "write_filtered_git_tree",
]

EMPTY_TREE_OID = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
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
        "artifacts",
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
GIT_WORKTREE_LOCK_FILENAME = "forersi-worktree.lock"


# ------------------------------------------------------------------
# Public workspace provisioning, worktree lifecycle, and Git primitives
# ------------------------------------------------------------------


def provision_workspace_checkout(
    source_workspace: Path,
    dest_workspace: Path,
    *,
    overwrite_non_empty: bool = False,
) -> bool:
    """Materialize an isolated checkout at `dest_workspace` from `source_workspace`."""
    return _materialize_workspace_checkout(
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
    """Materialize a standalone checkout at `dest_workspace` without mutating `source_workspace`."""
    return _materialize_workspace_checkout(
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
    """Remove `dest_workspace` via `git worktree remove --force` (when linked) and prune its repo."""
    common_dir = resolve_git_common_dir(dest_workspace)
    if common_dir is None and source_workspace is not None:
        common_dir = resolve_git_common_dir(source_workspace)
    if common_dir is not None and (dest_workspace / ".git").is_file():
        remove_git_worktree(common_dir, dest_workspace)
        return
    remove_directory_tree(dest_workspace, ignore_errors=True)
    if common_dir is not None:
        prune_git_common_dir(common_dir)


def prune_git_worktrees(repo_or_worktree: Path) -> None:
    """Prune stale Git worktree entries for `repo_or_worktree` under its `common_dir` lock."""
    if (common_dir := resolve_git_common_dir(repo_or_worktree)) is not None:
        prune_git_common_dir(common_dir)


def prune_git_common_dir(common_dir: Path) -> None:
    """Execute `git worktree prune` while holding the per-repository lock for `common_dir`."""
    with suppress(OSError, subprocess.SubprocessError), acquire_git_worktree_lock(common_dir):
        run_git(common_dir, ["worktree", "prune"], timeout=15)


def remove_git_worktree(common_dir: Path, backup: Path) -> None:
    """Remove a displaced linked Git worktree (including locked backups) under `common_dir`'s lock."""
    with acquire_git_worktree_lock(common_dir):
        admin_dir = _read_git_worktree_admin_dir(backup, common_dir)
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
            resolved / GIT_WORKTREE_LOCK_FILENAME,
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


def _prepare_clean_destination(dest: Path, *, overwrite_non_empty: bool) -> bool:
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
    """Initialize a standalone Git repo at `dest`, fetch `refspec` from `source`, and detach onto `target_ref`."""
    if not _prepare_clean_destination(dest, overwrite_non_empty=overwrite_non_empty):
        return None
    try:
        dest.mkdir(parents=True, exist_ok=True)
        run_git(dest, ["init", "--quiet"], timeout=30, check=True)
        run_git(dest, ["config", "core.autocrlf", "false"], timeout=15, check=True)
        if os.name == "nt":
            run_git(dest, ["config", "core.longpaths", "true"], timeout=15, check=True)
        fetched = (
            shallow
            and run_git(
                dest,
                ["fetch", "--depth=1", "--no-tags", "--quiet", source.resolve().as_uri(), refspec],
                timeout=60,
            ).returncode
            == 0
        )
        if not fetched:
            run_git(
                dest,
                ["fetch", "--no-tags", "--quiet", str(source), refspec],
                timeout=60,
                check=True,
            )
        candidates = (
            (target_ref, "FETCH_HEAD")
            if fallback_fetch_head and target_ref != "FETCH_HEAD"
            else (target_ref,)
        )
        resolved_sha: str | None = None
        for ref_candidate in candidates:
            verify_proc = run_git(
                dest, ["rev-parse", "--verify", f"{ref_candidate}^{{commit}}"], timeout=10
            )
            if verify_proc.returncode == 0 and (sha := verify_proc.stdout.strip()):
                resolved_sha = sha
                break
        if resolved_sha is None:
            remove_directory_tree(dest, ignore_errors=True)
            return None
        run_git(
            dest, ["checkout", "--detach", "--force", "-q", resolved_sha], timeout=60, check=True
        )
        return resolved_sha
    except (OSError, subprocess.SubprocessError):
        remove_directory_tree(dest, ignore_errors=True)
        return None


# ------------------------------------------------------------------
# Read-only Git, frontier-lineage, path, and symlink queries
# ------------------------------------------------------------------


def resolve_git_common_dir(checkout: Path) -> Path | None:
    """Return the resolved Git `common_dir` for `checkout`, or `None` if not a Git repository."""
    dot_git = checkout / ".git"
    if not dot_git.exists():
        return None
    with suppress(OSError):
        if dot_git.is_dir():
            return dot_git.resolve()
        if dot_git.is_file():
            first = dot_git.read_text(encoding="utf-8", errors="ignore").splitlines()
            line = first[0].strip() if first else ""
            if line.lower().startswith("gitdir:"):
                gitdir_raw = line.split(":", 1)[1].strip()
                if gitdir_raw:
                    gitdir = Path(gitdir_raw)
                    resolved_gitdir = (
                        gitdir if gitdir.is_absolute() else checkout / gitdir
                    ).resolve()
                    commondir_file = resolved_gitdir / "commondir"
                    if commondir_file.is_file():
                        common_raw = commondir_file.read_text(
                            encoding="utf-8", errors="ignore"
                        ).strip()
                        if common_raw:
                            cp = Path(common_raw)
                            resolved_common = (
                                cp if cp.is_absolute() else resolved_gitdir / cp
                            ).resolve()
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
        if (raw := proc.stdout.strip()) and (
            resolved_common := (resolved_checkout / raw).resolve()
        ).is_dir():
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
    """Initialize a non-Git or empty workspace into a clean Git repo while excluding external symlinks."""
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
        additions = [entry for entry in desired_excludes if entry not in set(existing_lines)]
        if additions:
            write_private_text(
                exclude_file, "\n".join([*existing_lines, *additions]).rstrip() + "\n", newline="\n"
            )
        run_git(resolved, ["add", "-A"], timeout=30, check=True)
        run_git(
            resolved,
            ["commit", "--allow-empty", "-q", "--no-gpg-sign", "--no-verify", "-m", commit_message],
            git_flags=("-c", "user.name=ForeRSI", "-c", "user.email=forersi@local"),
            timeout=30,
            check=True,
        )
        return resolve_git_head(resolved) is not None
    except (OSError, subprocess.SubprocessError) as error:
        logger.warning("Could not initialize Git repo at {}: {}", resolved, error)
        return False


def _collect_external_symlink_relpaths(root: Path) -> list[str]:
    external: list[str] = []
    with suppress(OSError):
        for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
            current = Path(dirpath)
            kept_dirs: list[str] = []
            for dname in sorted(dirnames):
                if dname in FINGERPRINT_SKIPPED_DIRS:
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
    with suppress(OSError):
        for dirpath, dirnames, filenames in os.walk(resolved_src, followlinks=False):
            current = Path(dirpath)
            kept_dirs: list[str] = []
            for dname in sorted(dirnames):
                if dname in FINGERPRINT_SKIPPED_DIRS:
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
    from forersi.workflow_runtimes.workspaces.git_repo import SessionGitStore

    return SessionGitStore(pool.workspace).resolve_node_ref(item.exploration_id) is not None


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


def is_safe_relative_symlink(resolved_root: Path, link_path: Path) -> bool:
    """Return True only for relative symlinks whose target resolves inside `resolved_root`."""
    with suppress(OSError, ValueError):
        raw_target = os.readlink(link_path)
        if Path(raw_target).is_absolute():
            return False
        return (link_path.parent / raw_target).resolve(strict=False).is_relative_to(resolved_root)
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
    return None if (target is None or target.is_symlink() or not target.is_file()) else target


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
    if resolved_excluded and any(
        resolved_root == exc or resolved_root.is_relative_to(exc) for exc in resolved_excluded
    ):
        return []
    excluded_prefixes = tuple(
        exc.relative_to(resolved_root).as_posix()
        for exc in resolved_excluded
        if exc.is_relative_to(resolved_root)
    )

    def _is_excluded_rel(rel_posix: str) -> bool:
        return bool(excluded_prefixes) and any(
            rel_posix == p or rel_posix.startswith(f"{p}/") for p in excluded_prefixes
        )

    def _is_excluded_path(candidate: Path) -> bool:
        return bool(resolved_excluded) and any(
            candidate == exc or candidate.is_relative_to(exc) for exc in resolved_excluded
        )

    def _is_skipped(rel_posix: str, *, apply_skipped_dirs: bool = True) -> bool:
        if not rel_posix or (lower_suffixes and rel_posix.lower().endswith(lower_suffixes)):
            return True
        return any(
            part in ("", ".", "..", ".git")
            or (apply_skipped_dirs and part in skipped_set)
            or (apply_skipped_dirs and skip_egg_info and part.lower().endswith(".egg-info"))
            for part in rel_posix.split("/")
        )

    if use_git_ls_files and (resolved_root / ".git").exists():
        with suppress(OSError, subprocess.SubprocessError):
            tracked_proc = run_git(
                resolved_root, ["ls-files", "--cached", "-z"], timeout=15, binary=True
            )
            others_proc = run_git(
                resolved_root,
                ["ls-files", "--others", "--exclude-standard", "-z"],
                timeout=15,
                binary=True,
            )
            if tracked_proc.returncode == 0 and others_proc.returncode == 0:
                git_paths: list[str] = []
                seen: set[str] = set()
                for proc, apply_skip in ((tracked_proc, False), (others_proc, True)):
                    for raw_entry in proc.stdout.split(b"\x00"):
                        if not raw_entry:
                            continue
                        rel_posix = raw_entry.decode("utf-8", errors="surrogateescape").replace(
                            "\\", "/"
                        )
                        if (
                            rel_posix in seen
                            or _is_excluded_rel(rel_posix)
                            or _is_skipped(rel_posix, apply_skipped_dirs=apply_skip)
                        ):
                            continue
                        candidate = resolved_root / rel_posix
                        if candidate.is_symlink() or not candidate.is_file():
                            continue
                        seen.add(rel_posix)
                        git_paths.append(rel_posix)
                git_paths.sort()
                return git_paths[:max_files] if max_files is not None else git_paths

    rel_paths: list[str] = []
    with suppress(OSError):
        for dirpath, dirnames, filenames in os.walk(resolved_root, followlinks=False):
            current_dir = Path(dirpath)
            if _is_excluded_path(current_dir):
                dirnames[:] = []
                continue
            dirnames[:] = [
                name
                for name in sorted(dirnames)
                if name not in skipped_set
                and not (skip_egg_info and name.lower().endswith(".egg-info"))
                and not (current_dir / name).is_symlink()
                and not _is_excluded_path(current_dir / name)
            ]
            for filename in sorted(filenames):
                if max_files is not None and len(rel_paths) >= max_files:
                    return rel_paths
                if filename in skipped_set:
                    continue
                candidate = current_dir / filename
                if candidate.is_symlink() or _is_excluded_path(candidate):
                    continue
                rel_posix = candidate.relative_to(resolved_root).as_posix()
                if not _is_skipped(rel_posix):
                    rel_paths.append(rel_posix)
    return rel_paths


# ------------------------------------------------------------------
# Unified filtered Git tree builder (`compute_workspace_fingerprint` + `SessionGitStore`)
# ------------------------------------------------------------------


def compute_workspace_fingerprint(checkout: Path) -> str | None:
    """Return the native Git tree OID (`git-tree:<oid>`) for `checkout` without mutating it."""
    if checkout.is_symlink() or not checkout.is_dir():
        return None
    try:
        tree_oid = write_filtered_git_tree(checkout.resolve(), target_git_dir=None)
    except (OSError, subprocess.SubprocessError):
        return None
    return f"git-tree:{tree_oid}" if tree_oid else None


def write_filtered_git_tree(
    resolved: Path,
    *,
    target_git_dir: Path | None = None,
    base_env: Mapping[str, str] | None = None,
) -> str | None:
    """Compute (or persist into `target_git_dir`) the filtered Git tree OID for `resolved`.

    When `target_git_dir is None`, runs strictly read-only into a temporary object store so
    fingerprinting never writes dangling objects into any repository. When `target_git_dir` is
    provided (`SessionGitStore.repo_dir`), persists blob and tree objects directly into it.
    """
    env = clean_git_subprocess_env() if base_env is None else dict(base_env)
    if target_git_dir is None:
        if (resolved / ".git").exists():
            return _write_worktree_tree(resolved, base_env=env, read_only=True)
        return _write_non_git_tree(resolved, base_env=env, target_git_dir=None)

    common_dir = resolve_git_common_dir(resolved)
    if common_dir is not None and same_directory(common_dir, target_git_dir):
        return _write_worktree_tree(resolved, base_env=env, read_only=False)
    return _write_non_git_tree(resolved, base_env=env, target_git_dir=target_git_dir)


def _resolve_git_index_path(resolved: Path) -> Path | None:
    dot_git = resolved / ".git"
    with suppress(OSError):
        if dot_git.is_dir():
            return (dot_git / "index").resolve()
        if dot_git.is_file():
            lines = dot_git.read_text(encoding="utf-8", errors="ignore").splitlines()
            first = lines[0].strip() if lines else ""
            if first.lower().startswith("gitdir:"):
                gitdir_raw = first.split(":", 1)[1].strip()
                if gitdir_raw:
                    gp = Path(gitdir_raw)
                    return (
                        (gp if gp.is_absolute() else resolved / gp).resolve() / "index"
                    ).resolve()
    return None


def _scan_porcelain_z_changes(raw_status: bytes) -> tuple[bool, bool]:
    has_unstaged_tracked = False
    has_untracked = False
    tokens = raw_status.split(b"\x00")
    idx = 0
    while idx < len(tokens):
        entry = tokens[idx]
        idx += 1
        if len(entry) < 3:
            continue
        x_code, y_code = entry[0:1], entry[1:2]
        if x_code == b"?" and y_code == b"?":
            has_untracked = True
        else:
            if y_code != b" ":
                has_unstaged_tracked = True
            if x_code in (b"R", b"C"):
                idx += 1
    return has_unstaged_tracked, has_untracked


def _collect_untracked_from_git(
    resolved: Path,
    *,
    base_env: Mapping[str, str],
) -> tuple[list[str], list[tuple[str, Path]]]:
    """Collect filtered untracked files and nested-repo files from a Git checkout."""
    untracked_paths: list[str] = []
    nested_untracked_files: list[tuple[str, Path]] = []
    total_bytes = 0

    def _within_budget(candidate: Path) -> bool:
        nonlocal total_bytes
        if candidate.is_symlink():
            return True
        try:
            file_size = candidate.stat().st_size
        except OSError:
            return False
        if (
            file_size > MAX_SNAPSHOT_UNTRACKED_FILE_BYTES
            or total_bytes + file_size > MAX_SNAPSHOT_UNTRACKED_TOTAL_BYTES
        ):
            return False
        total_bytes += file_size
        return True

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
            for sub_rel in list_non_ignored_workspace_files(
                sub_dir,
                skipped_dirs=(
                    ALWAYS_SKIPPED_UNTRACKED_DIRS if sub_is_git else FINGERPRINT_SKIPPED_DIRS
                ),
                ignored_suffixes=FINGERPRINT_IGNORED_SUFFIXES,
                use_git_ls_files=sub_is_git,
                skip_egg_info=True,
            ):
                full_rel = f"{dir_rel}/{sub_rel}"
                if is_ignored_fingerprint_rel_path(
                    full_rel, untracked=True, skipped_dirs=ALWAYS_SKIPPED_UNTRACKED_DIRS
                ):
                    continue
                sub_file = safe_regular_checkout_file(resolved, full_rel)
                if sub_file is not None and _within_budget(sub_file):
                    nested_untracked_files.append((full_rel, sub_file))
            continue
        rel_posix = Path(decoded).as_posix()
        if is_ignored_fingerprint_rel_path(
            rel_posix, untracked=True, skipped_dirs=ALWAYS_SKIPPED_UNTRACKED_DIRS
        ):
            continue
        entry = safe_checkout_entry(resolved, rel_posix)
        if entry is None:
            continue
        if entry.is_symlink():
            if is_safe_relative_symlink(resolved, entry) and _within_budget(entry):
                untracked_paths.append(rel_posix)
        elif entry.is_file() and _within_budget(entry):
            untracked_paths.append(rel_posix)
    return untracked_paths, nested_untracked_files


def _stage_nested_untracked_files(
    resolved: Path,
    nested_untracked_files: Sequence[tuple[str, Path]],
    *,
    index_env: Mapping[str, str],
) -> bool:
    """Hash and stage nested-repo regular files directly into `index_env`'s Git index."""
    index_entries: list[bytes] = []
    for offset in range(0, len(nested_untracked_files), 64):
        chunk = nested_untracked_files[offset : offset + 64]
        hash_proc = run_git(
            resolved,
            ["hash-object", "-w", "--no-filters", "--", *(str(p) for _, p in chunk)],
            env=index_env,
            timeout=60,
            check=True,
        )
        oids = [line.strip() for line in hash_proc.stdout.splitlines() if line.strip()]
        if len(oids) != len(chunk):
            return False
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
    return True


def _write_worktree_tree(
    resolved: Path,
    *,
    base_env: Mapping[str, str],
    read_only: bool,
) -> str | None:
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
                resolved, ["rev-parse", "--verify", "HEAD^{tree}"], env=base_env, timeout=15
            )
            if head_tree.returncode == 0 and (clean_oid := head_tree.stdout.strip()):
                return clean_oid
        else:
            has_unstaged_tracked, has_untracked = _scan_porcelain_z_changes(status_proc.stdout)

    common_dir = resolve_git_common_dir(resolved) if read_only else None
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

    untracked_paths, nested_untracked_files = (
        _collect_untracked_from_git(resolved, base_env=base_env) if has_untracked else ([], [])
    )

    with tempfile.TemporaryDirectory(prefix="forersi-git-tree-") as temp_dir:
        temp_root = Path(temp_dir)
        temp_index = temp_root / "index"
        index_env = {**base_env, "GIT_INDEX_FILE": str(temp_index)}
        if read_only:
            temp_objects = temp_root / "objects"
            temp_objects.mkdir(mode=0o700, exist_ok=True)
            index_env["GIT_OBJECT_DIRECTORY"] = str(temp_objects)
            if common_dir is not None:
                index_env["GIT_ALTERNATE_OBJECT_DIRECTORIES"] = str(
                    (common_dir / "objects").resolve()
                )
        if source_index is not None and source_index.is_file():
            shutil.copy2(source_index, temp_index)
        elif (head_rev := resolve_git_head(resolved)) is not None:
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
            encoded = b"\x00".join(
                rel.encode("utf-8", errors="surrogateescape") for rel in untracked_paths
            )
            run_git(
                resolved,
                ["add", "-f", "--pathspec-from-file=-", "--pathspec-file-nul"],
                git_flags=("-c", "core.autocrlf=false", "--literal-pathspecs"),
                input_bytes=encoded,
                env=index_env,
                timeout=60,
                check=True,
                binary=True,
            )
        if nested_untracked_files and not _stage_nested_untracked_files(
            resolved, nested_untracked_files, index_env=index_env
        ):
            return None
        tree_proc = run_git(resolved, ["write-tree"], env=index_env, timeout=30, check=True)
        return tree_proc.stdout.strip() or EMPTY_TREE_OID


def _filter_non_git_ignored(
    resolved: Path,
    candidates: Sequence[str],
    *,
    git_dir: Path,
    base_env: Mapping[str, str],
) -> list[str]:
    if not candidates:
        return []
    check_env = {**base_env, "GIT_DIR": str(git_dir), "GIT_WORK_TREE": str(resolved)}
    payload = (
        b"\x00".join(p.encode("utf-8", errors="surrogateescape") for p in candidates) + b"\x00"
    )
    ign_proc = run_git(
        resolved,
        ["check-ignore", "--no-index", "-z", "--stdin"],
        input_bytes=payload,
        env=check_env,
        timeout=15.0,
        binary=True,
    )
    if ign_proc.returncode == 0 and ign_proc.stdout:
        ignored = {
            Path(raw.decode("utf-8", errors="surrogateescape")).as_posix()
            for raw in ign_proc.stdout.split(b"\x00")
            if raw
        }
        return [p for p in candidates if p not in ignored]
    return list(candidates)


def _select_bounded_paths(
    resolved: Path,
    tracked: Sequence[str],
    untracked: Sequence[str],
) -> list[str]:
    selected: list[str] = []
    seen: set[str] = set()
    for rel in tracked:
        entry = safe_checkout_entry(resolved, rel)
        if entry is None or rel in seen:
            continue
        if (entry.is_symlink() and is_safe_relative_symlink(resolved, entry)) or (
            not entry.is_symlink() and entry.is_file()
        ):
            seen.add(rel)
            selected.append(rel)

    total_bytes = 0
    for rel in untracked:
        if rel in seen:
            continue
        entry = safe_checkout_entry(resolved, rel)
        if entry is None:
            continue
        if entry.is_symlink():
            if is_safe_relative_symlink(resolved, entry):
                seen.add(rel)
                selected.append(rel)
            continue
        if not entry.is_file():
            continue
        try:
            file_size = entry.stat().st_size
        except OSError:
            continue
        if (
            file_size > MAX_SNAPSHOT_UNTRACKED_FILE_BYTES
            or total_bytes + file_size > MAX_SNAPSHOT_UNTRACKED_TOTAL_BYTES
        ):
            continue
        total_bytes += file_size
        seen.add(rel)
        selected.append(rel)
    return sorted(selected)


def _write_non_git_tree(
    resolved: Path,
    *,
    base_env: Mapping[str, str],
    target_git_dir: Path | None,
) -> str | None:
    tracked: list[str] = []
    untracked: list[str] = []
    nested_untracked_files: list[tuple[str, Path]] = []
    used_git_listing = False
    if (resolved / ".git").exists():
        t_proc = run_git(
            resolved, ["ls-files", "--cached", "-z"], env=base_env, timeout=30, binary=True
        )
        if t_proc.returncode == 0:
            tracked = [
                rel
                for raw in t_proc.stdout.split(b"\x00")
                if raw
                and not is_ignored_fingerprint_rel_path(
                    (rel := Path(raw.decode("utf-8", errors="surrogateescape")).as_posix()),
                    untracked=False,
                )
            ]
            untracked, nested_untracked_files = _collect_untracked_from_git(
                resolved, base_env=base_env
            )
            used_git_listing = True
    if not used_git_listing:
        untracked = list_non_ignored_workspace_files(
            resolved,
            skipped_dirs=FINGERPRINT_SKIPPED_DIRS,
            ignored_suffixes=FINGERPRINT_IGNORED_SUFFIXES,
            use_git_ls_files=False,
            skip_egg_info=True,
        )
    if not tracked and not untracked and not nested_untracked_files:
        return EMPTY_TREE_OID
    with tempfile.TemporaryDirectory(prefix="forersi-git-tree-") as temp_dir:
        temp_root = Path(temp_dir)
        git_dir = target_git_dir
        if git_dir is None:
            git_dir = temp_root / "repo.git"
            run_git(
                None,
                ["init", "--bare", "--quiet", str(git_dir)],
                env=base_env,
                timeout=15,
                check=True,
            )
        if not used_git_listing and untracked:
            untracked = _filter_non_git_ignored(
                resolved, untracked, git_dir=git_dir, base_env=base_env
            )
        rel_paths = _select_bounded_paths(resolved, tracked, untracked)
        if not rel_paths and not nested_untracked_files:
            return EMPTY_TREE_OID
        tree_env = {
            **base_env,
            "GIT_DIR": str(git_dir),
            "GIT_WORK_TREE": str(resolved),
            "GIT_INDEX_FILE": str(temp_root / "index"),
        }
        run_git(resolved, ["read-tree", "--empty"], env=tree_env, timeout=15, check=True)
        if rel_paths:
            encoded = b"\x00".join(
                rel.encode("utf-8", errors="surrogateescape") for rel in rel_paths
            )
            run_git(
                resolved,
                ["add", "-f", "--pathspec-from-file=-", "--pathspec-file-nul"],
                git_flags=("-c", "core.autocrlf=false", "--literal-pathspecs"),
                input_bytes=encoded,
                env=tree_env,
                timeout=60,
                check=True,
                binary=True,
            )
        if nested_untracked_files and not _stage_nested_untracked_files(
            resolved, nested_untracked_files, index_env=tree_env
        ):
            return None
        tree_proc = run_git(resolved, ["write-tree"], env=tree_env, timeout=30, check=True)
        return tree_proc.stdout.strip() or EMPTY_TREE_OID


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
# Standalone / read-only checkout materialization and dirty overlay replay
# ------------------------------------------------------------------


def _materialize_workspace_checkout(
    source_workspace: Path,
    dest_workspace: Path,
    *,
    overwrite_non_empty: bool,
    standalone_git: bool,
    allow_alternates: bool = False,
) -> bool:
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
    if dest.exists() and (not dest.is_dir() or (not overwrite_non_empty and any(dest.iterdir()))):
        return False

    if (src / ".git").exists():
        if standalone_git:
            if _clone_standalone_git_with_overlay(src, dest, allow_alternates=allow_alternates):
                return True
        elif _clone_git_worktree_with_overlay(src, dest):
            return True

    if dest.exists():
        remove_directory_tree(dest, ignore_errors=True)
    dest.parent.mkdir(parents=True, exist_ok=True)
    copy_tree_without_escaping_symlinks(
        src, dest, ignore=shutil.ignore_patterns(*ALWAYS_SKIPPED_UNTRACKED_DIRS)
    )
    preserve_gitignored_symlinks(src, dest)
    ensure_git_repo_initialized(dest)
    return True


def _read_git_worktree_admin_dir(checkout: Path, common_dir: Path) -> Path | None:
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
        if admin_dir.is_dir() and admin_dir.parent == (common_dir / "worktrees").resolve():
            return admin_dir
    return None


def _clone_git_worktree_with_overlay(src: Path, dest: Path) -> bool:
    try:
        rev_proc = run_git(src, ["rev-parse", "HEAD", "--git-common-dir"], timeout=15, check=True)
        lines = [line.strip() for line in rev_proc.stdout.splitlines() if line.strip()]
        if len(lines) < 2:
            return False
        head_rev, common_dir = lines[0], (src / lines[1]).resolve()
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
        _copy_git_dirty_overlay(src, dest)
        preserve_gitignored_symlinks(src, dest)
        return True
    except (OSError, subprocess.SubprocessError):
        remove_provisioned_workspace(dest, src)
        return False


def _init_standalone_git_with_alternates(dest: Path, src: Path, head_rev: str) -> bool:
    common_dir = resolve_git_common_dir(src)
    if common_dir is None:
        return False
    objects_dir = (common_dir / "objects").resolve()
    objects_line = objects_dir.as_posix()
    if (
        not objects_dir.is_dir()
        or "\n" in objects_line
        or "\r" in objects_line
        or objects_line.startswith(("#", '"'))
        or not _prepare_clean_destination(dest, overwrite_non_empty=True)
    ):
        return False
    try:
        dest.mkdir(parents=True, exist_ok=True)
        run_git(dest, ["init", "--quiet"], timeout=30, check=True)
        run_git(dest, ["config", "core.autocrlf", "false"], timeout=15, check=True)
        alternates = dest / ".git" / "objects" / "info" / "alternates"
        alternates.parent.mkdir(parents=True, exist_ok=True)
        write_private_text(alternates, f"{objects_line}\n", newline="\n")
        run_git(dest, ["checkout", "--detach", "--force", "-q", head_rev], timeout=60, check=True)
        return True
    except (OSError, subprocess.SubprocessError):
        remove_directory_tree(dest, ignore_errors=True)
        return False


def _clone_standalone_git_with_overlay(
    src: Path,
    dest: Path,
    *,
    allow_alternates: bool = False,
) -> bool:
    head_rev = resolve_git_head(src)
    if head_rev is None:
        return False
    initialized = (
        _init_standalone_git_with_alternates(dest, src, head_rev) if allow_alternates else False
    )
    if not initialized:
        initialized = (
            init_standalone_git_from_fetch(
                dest, src, "HEAD", overwrite_non_empty=True, shallow=True
            )
            is not None
        )
    if not initialized:
        return False
    try:
        _copy_git_dirty_overlay(src, dest)
        preserve_gitignored_symlinks(src, dest)
        return True
    except (OSError, subprocess.SubprocessError):
        remove_directory_tree(dest, ignore_errors=True)
        return False


def _copy_git_dirty_overlay(src: Path, dest: Path) -> None:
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
    with suppress(OSError):
        for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
            if Path(dirpath) != root and (".git" in dirnames or ".git" in filenames):
                return True
            dirnames[:] = [d for d in dirnames if d not in FINGERPRINT_SKIPPED_DIRS]
    return False
