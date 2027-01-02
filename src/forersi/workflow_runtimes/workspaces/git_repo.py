# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single-owner local bare Git object store (`<session>/runtime/repo.git`) for ForeRSI lineages.

Provides five atomic primitives backed by one session-local bare repository with zero remotes:
    1. `ensure_start_ref(source_dir)`: snapshot initial task code (or empty tree) into `refs/forersi/start`.
    2. `checkout_node_worktree(target_dir, parent_refs)`: detached `<100ms` worktree plus native
       `git merge --no-commit --no-ff` for multi-parent synthesis.
    3. `commit_node_ref(workspace_dir, ref_name, parent_refs, message)`: filtered `git write-tree`
       and multi-parent `git commit-tree` into `refs/forersi/{nodes,pending}/<id>`.
    4. `open_isolated_review_worktree(ref_name, review_dir)` & `remove_worktree(worktree_dir)`:
       write-isolated `BLIND_CHECK` worktrees and clean `git worktree remove --force` + `prune`.
    5. `is_exact_zero_diff(workspace_dir, parent_ref)`: live filtered tree OID equality against
       `parent_ref^{tree}` without mutating `repo.git`.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import tempfile
from collections.abc import Generator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from loguru import logger

from forersi.config import WorkflowConfig
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    exclusive_file_lock,
    remove_directory_tree,
    write_private_text,
)
from forersi.workflow_runtimes.workspaces.provisioning import (
    ALWAYS_SKIPPED_UNTRACKED_DIRS,
    FINGERPRINT_IGNORED_SUFFIXES,
    FINGERPRINT_SKIPPED_DIRS,
    GIT_WORKTREE_LOCK_FILENAME,
    MAX_SNAPSHOT_UNTRACKED_FILE_BYTES,
    MAX_SNAPSHOT_UNTRACKED_TOTAL_BYTES,
    clean_git_subprocess_env,
    compute_workspace_fingerprint,
    is_ignored_fingerprint_rel_path,
    is_populated_checkout_directory,
    is_safe_relative_symlink,
    list_non_ignored_workspace_files,
    resolve_git_common_dir,
    resolve_git_head,
    run_git,
    safe_checkout_entry,
    same_directory,
)

__all__ = [
    "EMPTY_TREE_OID",
    "NODES_REF_PREFIX",
    "PENDING_REF_PREFIX",
    "REPO_DIR_NAME",
    "START_REF",
    "SessionGitStore",
    "WorktreeCheckoutResult",
]

EMPTY_TREE_OID = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
REPO_DIR_NAME = "repo.git"
REPO_LOCK_FILENAME = GIT_WORKTREE_LOCK_FILENAME
START_REF = "refs/forersi/start"
NODES_REF_PREFIX = "refs/forersi/nodes/"
PENDING_REF_PREFIX = "refs/forersi/pending/"

_LOCK_TIMEOUT_SECONDS = 120.0
_SAFE_REF_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_GIT_VERSION_RE = re.compile(r"(\d+)\.(\d+)")
_REPO_WORKTREE_POINTER_RE = re.compile(r"[/\\]runtime[/\\]repo\.git[/\\]worktrees[/\\]([^/\\]+)$")

_REPO_INFO_EXCLUDES: tuple[str, ...] = (
    "artifacts/",
    "*.pyc",
    "*.pyo",
    "*.egg-info/",
    *(f"{name}/" for name in sorted(ALWAYS_SKIPPED_UNTRACKED_DIRS - {".git"})),
)


@dataclass(frozen=True, slots=True)
class WorktreeCheckoutResult:
    """Structured outcome of `SessionGitStore.checkout_node_worktree`."""

    workspace_dir: Path
    base_ref: str
    base_commit: str
    merged_refs: tuple[str, ...] = ()
    merged_cleanly: bool = True
    conflict_files: tuple[str, ...] = ()


@lru_cache(maxsize=1)
def _git_supports_relative_worktree_paths() -> bool:
    """Return True when the host `git` binary is >= 2.48 (supports `worktree add --relative-paths`)."""
    with suppress(OSError, subprocess.SubprocessError):
        proc = run_git(None, ["--version"], timeout=5.0)
        if proc.returncode == 0 and (match := _GIT_VERSION_RE.search(proc.stdout)):
            return (int(match.group(1)), int(match.group(2))) >= (2, 48)
    return False


def _validate_ref_token(raw_token: str) -> str:
    cleaned = raw_token.strip().lstrip("#").strip()
    if (
        not cleaned
        or not _SAFE_REF_TOKEN_RE.match(cleaned)
        or ".." in cleaned
        or cleaned.endswith((".", ".lock"))
    ):
        raise ValueError(f"Invalid Git ref token: {raw_token!r}")
    return cleaned


def _validate_ref_name(ref_name: str) -> str:
    cleaned = ref_name.strip()
    if (
        not cleaned.startswith("refs/")
        or ".." in cleaned
        or any(ch.isspace() for ch in cleaned)
        or cleaned.endswith(("/", ".", ".lock"))
    ):
        raise ValueError(f"Invalid Git ref name: {ref_name!r}")
    return cleaned


def _can_use_relative_path(repo_dir: Path, target_dir: Path) -> bool:
    if not _git_supports_relative_worktree_paths():
        return False
    try:
        os.path.relpath(target_dir, repo_dir)
    except ValueError:
        return False
    return True


def _resolve_worktree_index_path(workspace_dir: Path) -> Path | None:
    dot_git = workspace_dir / ".git"
    with suppress(OSError):
        if dot_git.is_dir():
            return (dot_git / "index").resolve()
        if dot_git.is_file():
            first = dot_git.read_text(encoding="utf-8", errors="ignore").splitlines()
            line = first[0].strip() if first else ""
            if line.lower().startswith("gitdir:"):
                raw = line.split(":", 1)[1].strip()
                if raw:
                    gitdir = Path(raw)
                    if not gitdir.is_absolute():
                        gitdir = workspace_dir / gitdir
                    return (gitdir.resolve() / "index").resolve()
    return None


class SessionGitStore:
    """Single-owner manager for `<session>/runtime/repo.git` and all session Git worktrees."""

    EMPTY_TREE_OID = EMPTY_TREE_OID
    START_REF = START_REF

    def __init__(self, session_directory: Path) -> None:
        self.session_directory = session_directory.expanduser().resolve()
        runtime_dir = self.session_directory / WorkflowConfig.RUNTIME_DIR_NAME
        self.repo_dir = runtime_dir / REPO_DIR_NAME
        # Unified with `acquire_git_worktree_lock(self.repo_dir)` (`<repo.git>/forersi-worktree.lock`).
        self.lock_path = self.repo_dir / REPO_LOCK_FILENAME

    @staticmethod
    def node_ref(exploration_id: str) -> str:
        """Return `refs/forersi/nodes/<id>` for a settled exploration node."""
        return f"{NODES_REF_PREFIX}{_validate_ref_token(exploration_id)}"

    @staticmethod
    def pending_ref(exploration_id: str) -> str:
        """Return `refs/forersi/pending/<id>` for a candidate frozen at `submit_for_check`."""
        return f"{PENDING_REF_PREFIX}{_validate_ref_token(exploration_id)}"

    def exists(self) -> bool:
        """Return True when `<session>/runtime/repo.git` is an initialized bare Git store."""
        return (self.repo_dir / "HEAD").is_file() and (self.repo_dir / "objects").is_dir()

    @contextmanager
    def _repo_lock(self) -> Generator[None]:
        self.lock_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with exclusive_file_lock(self.lock_path, timeout_seconds=_LOCK_TIMEOUT_SECONDS):
            yield

    def _ensure_initialized_locked(self) -> None:
        self.repo_dir.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not self.exists():
            run_git(None, ["init", "--bare", "--quiet", str(self.repo_dir)], timeout=30, check=True)
            run_git(self.repo_dir, ["config", "core.autocrlf", "false"], timeout=15, check=True)
            run_git(self.repo_dir, ["config", "gc.auto", "0"], timeout=15, check=True)
            if os.name == "nt":
                run_git(self.repo_dir, ["config", "core.longpaths", "true"], timeout=15, check=True)
        exclude_file = self.repo_dir / "info" / "exclude"
        exclude_file.parent.mkdir(parents=True, exist_ok=True)
        existing = (
            exclude_file.read_text(encoding="utf-8", errors="replace").splitlines()
            if exclude_file.is_file()
            else []
        )
        existing_set = set(existing)
        additions = [rule for rule in _REPO_INFO_EXCLUDES if rule not in existing_set]
        if additions:
            merged = "\n".join([*existing, *additions]).rstrip() + "\n"
            write_private_text(exclude_file, merged, newline="\n")

    def resolve_ref(self, ref_name: str) -> str | None:
        """Return the commit SHA for `ref_name` in `repo.git`, or `None` if absent."""
        cleaned = ref_name.strip()
        if not cleaned or not self.exists():
            return None
        with suppress(OSError, subprocess.SubprocessError):
            proc = run_git(
                self.repo_dir,
                ["rev-parse", "--verify", f"{cleaned}^{{commit}}"],
                env=clean_git_subprocess_env(),
                timeout=10.0,
            )
            if proc.returncode == 0 and (sha := proc.stdout.strip()):
                return sha
        return None

    def resolve_tree(self, ref_name: str) -> str | None:
        """Return the root tree OID for `ref_name` in `repo.git`, or `None` if absent."""
        cleaned = ref_name.strip()
        if not cleaned or not self.exists():
            return None
        with suppress(OSError, subprocess.SubprocessError):
            proc = run_git(
                self.repo_dir,
                ["rev-parse", "--verify", f"{cleaned}^{{tree}}"],
                env=clean_git_subprocess_env(),
                timeout=10.0,
            )
            if proc.returncode == 0 and (tree_oid := proc.stdout.strip()):
                return tree_oid
        return None

    def delete_ref(self, ref_name: str) -> bool:
        """Delete `ref_name` from `repo.git` under `repo.git.lock`."""
        cleaned = _validate_ref_name(ref_name)
        if not self.exists():
            return False
        with self._repo_lock():
            proc = run_git(
                self.repo_dir,
                ["update-ref", "-d", cleaned],
                env=clean_git_subprocess_env(),
                timeout=15.0,
            )
            return proc.returncode == 0

    def list_node_refs(self) -> dict[str, str]:
        """Return `{exploration_id: commit_sha}` for all settled `refs/forersi/nodes/*` refs."""
        if not self.exists():
            return {}
        with suppress(OSError, subprocess.SubprocessError):
            proc = run_git(
                self.repo_dir,
                ["for-each-ref", "--format=%(refname) %(objectname)", NODES_REF_PREFIX.rstrip("/")],
                env=clean_git_subprocess_env(),
                timeout=15.0,
            )
            if proc.returncode != 0:
                return {}
            refs: dict[str, str] = {}
            for line in proc.stdout.splitlines():
                parts = line.strip().split(None, 1)
                if len(parts) == 2 and parts[0].startswith(NODES_REF_PREFIX) and parts[1]:
                    node_id = parts[0].removeprefix(NODES_REF_PREFIX)
                    if node_id and "/" not in node_id:
                        refs[node_id] = parts[1]
            return refs
        return {}

    # ------------------------------------------------------------------
    # Primitive 1: Immutable initial start snapshot (`refs/forersi/start`)
    # ------------------------------------------------------------------

    def ensure_start_ref(self, source_dir: Path | None = None) -> str:
        """Snapshot `source_dir` (or empty tree) into immutable `refs/forersi/start` and return its SHA."""
        if self.exists() and (existing := self.resolve_ref(START_REF)) is not None:
            return existing
        with self._repo_lock():
            self._ensure_initialized_locked()
            if (existing := self.resolve_ref(START_REF)) is not None:
                return existing
        if source_dir is not None and is_populated_checkout_directory(source_dir):
            tree_oid = self._write_filtered_tree(source_dir.resolve())
        else:
            tree_oid = EMPTY_TREE_OID
        with self._repo_lock():
            if (existing := self.resolve_ref(START_REF)) is not None:
                return existing
            commit_sha = self._commit_tree_locked(
                tree_oid,
                parent_commits=(),
                message="Initial ForeRSI start snapshot",
            )
            self._update_ref_locked(START_REF, commit_sha)
            return commit_sha

    # ------------------------------------------------------------------
    # Primitive 2: Detached node worktree + native multi-parent merge
    # ------------------------------------------------------------------

    def checkout_node_worktree(
        self,
        target_dir: Path,
        parent_refs: Sequence[str] = (),
    ) -> WorktreeCheckoutResult:
        """Checkout `target_dir` from `parent_refs[0]` (or `START_REF`) and merge additional parents."""
        if target_dir.is_symlink():
            raise ValueError(f"Refusing symlink worktree destination: {target_dir}")
        resolved_target = target_dir.resolve()
        if (
            resolved_target == self.repo_dir
            or resolved_target.is_relative_to(self.repo_dir)
            or self.repo_dir.is_relative_to(resolved_target)
        ):
            raise ValueError(f"Worktree target overlaps bare store: {resolved_target}")

        effective_refs = tuple(parent_refs) if parent_refs else (START_REF,)
        if START_REF in effective_refs or not self.exists():
            self.ensure_start_ref(None)

        resolved_pairs: list[tuple[str, str]] = []
        for ref_name in effective_refs:
            commit_sha = self.resolve_ref(ref_name)
            if commit_sha is None:
                raise ValueError(f"Cannot resolve Git ref {ref_name!r} in {self.repo_dir}")
            resolved_pairs.append((ref_name, commit_sha))

        base_ref, base_commit = resolved_pairs[0]
        self._add_detached_worktree_locked(resolved_target, base_commit)

        merged_refs: list[str] = []
        conflict_files: list[str] = []
        merged_cleanly = True
        base_env = clean_git_subprocess_env()
        commit_env = {
            **base_env,
            "GIT_AUTHOR_NAME": "ForeRSI",
            "GIT_AUTHOR_EMAIL": "forersi@local",
            "GIT_COMMITTER_NAME": "ForeRSI",
            "GIT_COMMITTER_EMAIL": "forersi@local",
        }
        current_head = base_commit
        for extra_ref, extra_commit in resolved_pairs[1:]:
            if extra_commit == current_head or self._is_ancestor(extra_commit, current_head):
                merged_refs.append(extra_ref)
                continue
            merge_proc = run_git(
                resolved_target,
                [
                    "merge",
                    "--no-commit",
                    "--no-ff",
                    "--allow-unrelated-histories",
                    extra_commit,
                ],
                git_flags=("-c", "user.name=ForeRSI", "-c", "user.email=forersi@local"),
                env=commit_env,
                timeout=60.0,
            )
            if merge_proc.returncode != 0:
                merged_cleanly = False
                unmerged_proc = run_git(
                    resolved_target,
                    ["diff", "--name-only", "--diff-filter=U", "-z"],
                    env=base_env,
                    timeout=15.0,
                    binary=True,
                )
                if unmerged_proc.returncode == 0 and unmerged_proc.stdout:
                    for raw_path in unmerged_proc.stdout.split(b"\x00"):
                        if raw_path:
                            conflict_files.append(
                                Path(raw_path.decode("utf-8", errors="surrogateescape")).as_posix()
                            )
                break
            # Commit clean merge onto detached HEAD so 3+ parent merges never hit `MERGE_HEAD exists`;
            # permanent DAG lineage is still recorded via explicit `-p` parents in `commit_node_ref`.
            run_git(
                resolved_target,
                [
                    "commit",
                    "--no-edit",
                    "--no-gpg-sign",
                    "--no-verify",
                    "--allow-empty",
                    "-m",
                    f"Merge {extra_ref}",
                ],
                git_flags=("-c", "user.name=ForeRSI", "-c", "user.email=forersi@local"),
                env=commit_env,
                timeout=30.0,
                check=True,
            )
            merged_refs.append(extra_ref)
            current_head = resolve_git_head(resolved_target) or current_head

        return WorktreeCheckoutResult(
            workspace_dir=resolved_target,
            base_ref=base_ref,
            base_commit=base_commit,
            merged_refs=tuple(merged_refs),
            merged_cleanly=merged_cleanly,
            conflict_files=tuple(dict.fromkeys(conflict_files)),
        )

    # ------------------------------------------------------------------
    # Primitive 3: Immutable multi-parent node/pending ref commit
    # ------------------------------------------------------------------

    def commit_node_ref(
        self,
        workspace_dir: Path,
        ref_name: str,
        parent_refs: Sequence[str] = (),
        message: str = "",
    ) -> str:
        """Write filtered tree of `workspace_dir` and record a multi-parent commit at `ref_name`."""
        cleaned_ref = _validate_ref_name(ref_name)
        if workspace_dir.is_symlink() or not workspace_dir.is_dir():
            raise ValueError(f"Invalid workspace directory for Git commit: {workspace_dir}")
        resolved_ws = workspace_dir.resolve()
        if not self.exists():
            with self._repo_lock():
                self._ensure_initialized_locked()

        tree_oid = self._write_filtered_tree(resolved_ws)
        with self._repo_lock():
            self._ensure_initialized_locked()
            parent_commits: list[str] = []
            for p_ref in parent_refs:
                sha = self.resolve_ref(p_ref)
                if sha is not None and sha not in parent_commits:
                    parent_commits.append(sha)
            if not parent_commits:
                common = resolve_git_common_dir(resolved_ws)
                if (
                    common is not None
                    and same_directory(common, self.repo_dir)
                    and (head_sha := resolve_git_head(resolved_ws)) is not None
                ):
                    parent_commits.append(head_sha)
                elif (
                    cleaned_ref != START_REF
                    and (start_sha := self.resolve_ref(START_REF)) is not None
                ):
                    parent_commits.append(start_sha)

            existing_sha = self.resolve_ref(cleaned_ref)
            if existing_sha is not None and self._commit_matches(
                existing_sha, tree_oid=tree_oid, expected_parents=parent_commits
            ):
                return existing_sha

            commit_sha = self._commit_tree_locked(
                tree_oid,
                parent_commits=parent_commits,
                message=message.strip() or f"ForeRSI snapshot {cleaned_ref}",
            )
            self._update_ref_locked(cleaned_ref, commit_sha)
            return commit_sha

    # ------------------------------------------------------------------
    # Primitive 4: Isolated BLIND_CHECK review worktrees & clean removal
    # ------------------------------------------------------------------

    def open_isolated_review_worktree(self, ref_name: str, review_dir: Path) -> Path:
        """Create a `<100ms` write-isolated detached worktree at `review_dir` from `ref_name`."""
        if review_dir.is_symlink():
            raise ValueError(f"Refusing symlink review worktree path: {review_dir}")
        commit_sha = self.resolve_ref(ref_name)
        if commit_sha is None:
            raise ValueError(f"Cannot resolve review ref {ref_name!r} in {self.repo_dir}")
        resolved_review = review_dir.resolve()
        self._add_detached_worktree_locked(resolved_review, commit_sha)
        return resolved_review

    def remove_worktree(self, worktree_dir: Path) -> None:
        """Remove `worktree_dir` via `git worktree remove --force` + `prune` with clean fallback."""
        if worktree_dir.is_symlink():
            return
        resolved = worktree_dir.resolve()
        if not self.exists():
            remove_directory_tree(resolved, ignore_errors=True)
            return
        with self._repo_lock():
            if resolved.exists():
                proc = run_git(
                    self.repo_dir,
                    ["worktree", "remove", "--force", "--force", str(resolved)],
                    env=clean_git_subprocess_env(),
                    timeout=30.0,
                )
                if proc.returncode != 0 and resolved.exists():
                    remove_directory_tree(resolved, ignore_errors=True)
            with suppress(OSError, subprocess.SubprocessError):
                run_git(
                    self.repo_dir,
                    ["worktree", "prune"],
                    env=clean_git_subprocess_env(),
                    timeout=15.0,
                )

    # ------------------------------------------------------------------
    # Primitive 5: Exact zero-diff tree equality check
    # ------------------------------------------------------------------

    def is_exact_zero_diff(self, workspace_dir: Path, parent_ref: str) -> bool:
        """Return True iff `workspace_dir`'s live filtered `write-tree` equals `parent_ref^{tree}`."""
        if not self.exists() or workspace_dir.is_symlink() or not workspace_dir.is_dir():
            return False
        parent_tree = self.resolve_tree(parent_ref)
        if parent_tree is None:
            return False
        live_fp = compute_workspace_fingerprint(workspace_dir.resolve())
        return live_fp == f"git-tree:{parent_tree}"

    # ------------------------------------------------------------------
    # Portability: `forersi move` / relocated session worktree repair
    # ------------------------------------------------------------------

    def repair_worktrees(self, workspaces_dir: Path | None = None) -> bool:
        """Repair `.git` worktree pointers under `workspaces_dir` after moving or copying a session."""
        if not self.exists():
            return True
        ws_root = (
            workspaces_dir.expanduser().resolve()
            if workspaces_dir is not None
            else (self.session_directory / WorkflowConfig.WORKSPACES_DIR_NAME).resolve()
        )
        if not ws_root.is_dir():
            return True

        repaired_ok = True
        worktree_paths: list[str] = []
        with self._repo_lock():
            worktrees_admin_root = self.repo_dir / "worktrees"
            for candidate in sorted(ws_root.iterdir()):
                if candidate.is_symlink() or not candidate.is_dir():
                    continue
                dot_git = candidate / ".git"
                if not dot_git.is_file() or dot_git.is_symlink():
                    continue
                try:
                    raw = dot_git.read_text(encoding="utf-8", errors="replace").strip()
                except OSError as error:
                    logger.warning("Failed reading worktree pointer {}: {}", dot_git, error)
                    repaired_ok = False
                    continue
                if not raw.lower().startswith("gitdir:"):
                    continue
                target_raw = raw.split(":", 1)[1].strip()
                norm_target = target_raw.replace("\\", "/")
                admin_dir: Path | None = None
                if (match := _REPO_WORKTREE_POINTER_RE.search(norm_target)) is not None:
                    cand_admin = (worktrees_admin_root / match.group(1)).resolve()
                    if cand_admin.is_dir():
                        admin_dir = cand_admin
                elif not Path(target_raw).is_absolute():
                    cand_admin = (candidate / target_raw).resolve()
                    if cand_admin.is_dir() and cand_admin.parent == worktrees_admin_root.resolve():
                        admin_dir = cand_admin
                if admin_dir is None:
                    continue
                try:
                    if _can_use_relative_path(self.repo_dir, candidate):
                        rel_admin = Path(os.path.relpath(admin_dir, candidate)).as_posix()
                        rel_git = Path(os.path.relpath(dot_git, admin_dir)).as_posix()
                        write_private_text(dot_git, f"gitdir: {rel_admin}\n", newline="\n")
                        write_private_text(admin_dir / "gitdir", f"{rel_git}\n", newline="\n")
                    else:
                        write_private_text(
                            dot_git, f"gitdir: {admin_dir.as_posix()}\n", newline="\n"
                        )
                        write_private_text(
                            admin_dir / "gitdir", f"{dot_git.resolve().as_posix()}\n", newline="\n"
                        )
                    worktree_paths.append(str(candidate.resolve()))
                except OSError as error:
                    logger.warning("Failed repairing worktree link for {}: {}", candidate, error)
                    repaired_ok = False

            if worktree_paths:
                repair_args = ["worktree", "repair"]
                if _can_use_relative_path(self.repo_dir, ws_root):
                    repair_args.append("--relative-paths")
                repair_args.extend(worktree_paths)
                repair_proc = run_git(
                    self.repo_dir,
                    repair_args,
                    env=clean_git_subprocess_env(),
                    timeout=30.0,
                )
                if repair_proc.returncode != 0:
                    logger.warning(
                        "git worktree repair returned {}: {}",
                        repair_proc.returncode,
                        repair_proc.stderr.strip(),
                    )
                    repaired_ok = False
            with suppress(OSError, subprocess.SubprocessError):
                run_git(
                    self.repo_dir,
                    ["worktree", "prune"],
                    env=clean_git_subprocess_env(),
                    timeout=15.0,
                )
        return repaired_ok

    # ------------------------------------------------------------------
    # Internal lock-free tree builder and locked Git plumbing helpers
    # ------------------------------------------------------------------

    def _add_detached_worktree_locked(self, target_dir: Path, commit_sha: str) -> None:
        base_env = clean_git_subprocess_env()
        with self._repo_lock():
            self._ensure_initialized_locked()
            if target_dir.exists():
                run_git(
                    self.repo_dir,
                    ["worktree", "remove", "--force", "--force", str(target_dir)],
                    env=base_env,
                    timeout=30.0,
                )
                if target_dir.exists():
                    remove_directory_tree(target_dir, ignore_errors=True)
            target_dir.parent.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
            run_git(self.repo_dir, ["worktree", "prune"], env=base_env, timeout=15.0)
            args = ["worktree", "add"]
            if _can_use_relative_path(self.repo_dir, target_dir):
                args.append("--relative-paths")
            args.extend(["--detach", str(target_dir), commit_sha])
            run_git(self.repo_dir, args, env=base_env, timeout=60.0, check=True)

    def _commit_tree_locked(
        self,
        tree_oid: str,
        *,
        parent_commits: Sequence[str],
        message: str,
    ) -> str:
        commit_env = {
            **clean_git_subprocess_env(),
            "GIT_AUTHOR_NAME": "ForeRSI",
            "GIT_AUTHOR_EMAIL": "forersi@local",
            "GIT_COMMITTER_NAME": "ForeRSI",
            "GIT_COMMITTER_EMAIL": "forersi@local",
        }
        args = ["commit-tree", tree_oid]
        for parent_sha in parent_commits:
            args.extend(["-p", parent_sha])
        proc = run_git(
            self.repo_dir,
            args,
            input_text=f"{message}\n",
            env=commit_env,
            timeout=30.0,
            check=True,
        )
        commit_sha = proc.stdout.strip()
        if not commit_sha:
            raise RuntimeError(f"git commit-tree produced empty SHA for tree {tree_oid}")
        return commit_sha

    def _update_ref_locked(self, ref_name: str, commit_sha: str) -> None:
        run_git(
            self.repo_dir,
            ["update-ref", ref_name, commit_sha],
            env=clean_git_subprocess_env(),
            timeout=15.0,
            check=True,
        )

    def _is_ancestor(self, ancestor_sha: str, descendant_sha: str) -> bool:
        with suppress(OSError, subprocess.SubprocessError):
            proc = run_git(
                self.repo_dir,
                ["merge-base", "--is-ancestor", ancestor_sha, descendant_sha],
                env=clean_git_subprocess_env(),
                timeout=10.0,
            )
            return proc.returncode == 0
        return False

    def _commit_matches(
        self,
        commit_sha: str,
        *,
        tree_oid: str,
        expected_parents: Sequence[str],
    ) -> bool:
        if self.resolve_tree(commit_sha) != tree_oid:
            return False
        proc = run_git(
            self.repo_dir,
            ["rev-list", "--parents", "-n", "1", commit_sha],
            env=clean_git_subprocess_env(),
            timeout=10.0,
        )
        if proc.returncode != 0:
            return False
        tokens = proc.stdout.strip().split()
        return tokens[1:] == list(expected_parents)

    def _write_filtered_tree(self, resolved_ws: Path) -> str:
        """Build a filtered Git tree object in `repo.git` outside `repo.git.lock`."""
        base_env = clean_git_subprocess_env()
        common_dir = resolve_git_common_dir(resolved_ws)
        if common_dir is not None and same_directory(common_dir, self.repo_dir):
            return self._write_worktree_filtered_tree(resolved_ws, base_env=base_env)
        return self._write_external_dir_filtered_tree(resolved_ws, base_env=base_env)

    def _write_worktree_filtered_tree(
        self,
        resolved_ws: Path,
        *,
        base_env: Mapping[str, str],
    ) -> str:
        status_proc = run_git(
            resolved_ws,
            ["status", "--porcelain=v1", "-z", "--untracked-files=normal"],
            env=base_env,
            timeout=30.0,
            binary=True,
        )
        if status_proc.returncode == 0 and not status_proc.stdout:
            head_tree = run_git(
                resolved_ws,
                ["rev-parse", "--verify", "HEAD^{tree}"],
                env=base_env,
                timeout=15.0,
            )
            if head_tree.returncode == 0 and (clean_oid := head_tree.stdout.strip()):
                return clean_oid

        untracked_paths = self._collect_safe_untracked_paths(resolved_ws, base_env=base_env)
        source_index = _resolve_worktree_index_path(resolved_ws)
        with tempfile.TemporaryDirectory(prefix="forersi-repo-idx-") as temp_dir:
            temp_index = Path(temp_dir) / "index"
            index_env = {**base_env, "GIT_INDEX_FILE": str(temp_index)}
            if source_index is not None and source_index.is_file():
                shutil.copy2(source_index, temp_index)
            elif (head_rev := resolve_git_head(resolved_ws)) is not None:
                run_git(resolved_ws, ["read-tree", head_rev], env=index_env, timeout=30, check=True)
            else:
                run_git(
                    resolved_ws, ["read-tree", "--empty"], env=index_env, timeout=15, check=True
                )
            run_git(
                resolved_ws,
                ["add", "-u"],
                git_flags=("-c", "core.autocrlf=false"),
                env=index_env,
                timeout=60.0,
                check=True,
            )
            if untracked_paths:
                encoded = b"\x00".join(
                    rel.encode("utf-8", errors="surrogateescape") for rel in untracked_paths
                )
                run_git(
                    resolved_ws,
                    ["add", "-f", "--pathspec-from-file=-", "--pathspec-file-nul"],
                    git_flags=("-c", "core.autocrlf=false", "--literal-pathspecs"),
                    input_bytes=encoded,
                    env=index_env,
                    timeout=60.0,
                    check=True,
                    binary=True,
                )
            tree_proc = run_git(resolved_ws, ["write-tree"], env=index_env, timeout=30, check=True)
            return tree_proc.stdout.strip() or EMPTY_TREE_OID

    def _write_external_dir_filtered_tree(
        self,
        resolved_ws: Path,
        *,
        base_env: Mapping[str, str],
    ) -> str:
        rel_paths = self._collect_external_source_paths(resolved_ws, base_env=base_env)
        if not rel_paths:
            return EMPTY_TREE_OID
        with tempfile.TemporaryDirectory(prefix="forersi-repo-idx-") as temp_dir:
            tree_env = {
                **base_env,
                "GIT_DIR": str(self.repo_dir),
                "GIT_WORK_TREE": str(resolved_ws),
                "GIT_INDEX_FILE": str(Path(temp_dir) / "index"),
            }
            run_git(resolved_ws, ["read-tree", "--empty"], env=tree_env, timeout=15.0, check=True)
            encoded = b"\x00".join(
                rel.encode("utf-8", errors="surrogateescape") for rel in rel_paths
            )
            run_git(
                resolved_ws,
                ["add", "-f", "--pathspec-from-file=-", "--pathspec-file-nul"],
                git_flags=("-c", "core.autocrlf=false", "--literal-pathspecs"),
                input_bytes=encoded,
                env=tree_env,
                timeout=60.0,
                check=True,
                binary=True,
            )
            tree_proc = run_git(resolved_ws, ["write-tree"], env=tree_env, timeout=30, check=True)
            return tree_proc.stdout.strip() or EMPTY_TREE_OID

    def _filter_untracked_within_budget(
        self,
        resolved_ws: Path,
        rel_paths: Sequence[str],
        *,
        seen: set[str] | None = None,
    ) -> list[str]:
        """Filter untracked paths by symlink safety and 256MB/512MB byte caps."""
        selected: list[str] = []
        seen_set = seen if seen is not None else set()
        total_bytes = 0
        for rel_posix in rel_paths:
            if rel_posix in seen_set:
                continue
            entry = safe_checkout_entry(resolved_ws, rel_posix)
            if entry is None:
                continue
            if entry.is_symlink():
                if is_safe_relative_symlink(resolved_ws, entry):
                    seen_set.add(rel_posix)
                    selected.append(rel_posix)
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
                logger.warning(
                    "Skipping oversized untracked file `{}` ({} bytes) in `{}`.",
                    rel_posix,
                    file_size,
                    resolved_ws,
                )
                continue
            total_bytes += file_size
            seen_set.add(rel_posix)
            selected.append(rel_posix)
        return selected

    def _collect_safe_untracked_paths(
        self,
        resolved_ws: Path,
        *,
        base_env: Mapping[str, str],
    ) -> list[str]:
        proc = run_git(
            resolved_ws,
            ["ls-files", "--others", "--exclude-standard", "-z"],
            env=base_env,
            timeout=30.0,
            binary=True,
        )
        if proc.returncode != 0 or not proc.stdout:
            return []
        candidates = [
            rel
            for raw in proc.stdout.split(b"\x00")
            if raw
            and not (dec := raw.decode("utf-8", errors="surrogateescape")).endswith("/")
            and not is_ignored_fingerprint_rel_path(
                (rel := Path(dec).as_posix()),
                untracked=True,
                skipped_dirs=ALWAYS_SKIPPED_UNTRACKED_DIRS,
            )
        ]
        return sorted(self._filter_untracked_within_budget(resolved_ws, candidates))

    def _collect_external_source_paths(
        self,
        resolved_ws: Path,
        *,
        base_env: Mapping[str, str],
    ) -> list[str]:
        tracked: list[str] = []
        untracked: list[str] = []
        if (resolved_ws / ".git").exists():
            t_proc = run_git(
                resolved_ws, ["ls-files", "--cached", "-z"], env=base_env, timeout=30.0, binary=True
            )
            o_proc = run_git(
                resolved_ws,
                ["ls-files", "--others", "--exclude-standard", "-z"],
                env=base_env,
                timeout=30.0,
                binary=True,
            )
            if t_proc.returncode == 0 and o_proc.returncode == 0:
                tracked = [
                    rel
                    for raw in t_proc.stdout.split(b"\x00")
                    if raw
                    and not is_ignored_fingerprint_rel_path(
                        (rel := Path(raw.decode("utf-8", errors="surrogateescape")).as_posix()),
                        untracked=False,
                    )
                ]
                untracked = [
                    rel
                    for raw in o_proc.stdout.split(b"\x00")
                    if raw
                    and not (dec := raw.decode("utf-8", errors="surrogateescape")).endswith("/")
                    and not is_ignored_fingerprint_rel_path(
                        (rel := Path(dec).as_posix()),
                        untracked=True,
                        skipped_dirs=ALWAYS_SKIPPED_UNTRACKED_DIRS,
                    )
                ]
        if not tracked and not untracked:
            untracked = list_non_ignored_workspace_files(
                resolved_ws,
                skipped_dirs=FINGERPRINT_SKIPPED_DIRS,
                ignored_suffixes=FINGERPRINT_IGNORED_SUFFIXES,
                use_git_ls_files=False,
                skip_egg_info=True,
            )
        if untracked:
            check_env = {
                **base_env,
                "GIT_DIR": str(self.repo_dir),
                "GIT_WORK_TREE": str(resolved_ws),
            }
            payload = (
                b"\x00".join(p.encode("utf-8", errors="surrogateescape") for p in untracked)
                + b"\x00"
            )
            ign_proc = run_git(
                resolved_ws,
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
                untracked = [p for p in untracked if p not in ignored]

        selected: list[str] = []
        seen: set[str] = set()
        for rel in tracked:
            entry = safe_checkout_entry(resolved_ws, rel)
            if entry is None or rel in seen:
                continue
            if (entry.is_symlink() and is_safe_relative_symlink(resolved_ws, entry)) or (
                not entry.is_symlink() and entry.is_file()
            ):
                seen.add(rel)
                selected.append(rel)
        selected.extend(self._filter_untracked_within_budget(resolved_ws, untracked, seen=seen))
        return sorted(selected)
