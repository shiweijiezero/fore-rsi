# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Location-independent session relocation detection and internal path-rebasing helpers."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import sqlite3
import time
from collections.abc import Collection, Generator, Mapping
from contextlib import closing, contextmanager, suppress
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import uuid4

from forersi.config import WorkflowConfig, user_state_dir
from forersi.utils.paths import (
    is_foreign_os_path,
    read_json_object,
    read_jsonl_objects,
    remove_directory_tree,
    replace_path,
    safe_expanduser,
    write_private_text,
)

__all__ = [
    "CONTEXT_SCOPE_ROOT_ENV",
    "HOST_HEARTBEAT_NAME",
    "HOST_HEARTBEAT_TTL_SECONDS",
    "HOST_LOCATION_MARKER_NAME",
    "MCP_ADDRESS_DIR_NAME",
    "PORTABLE_ACTIVE_WORKFLOW_DIR_NAME",
    "PORTABLE_BASELINE_WORKSPACE_NAME",
    "PORTABLE_TASK_FILENAME",
    "PORTABLE_WORKFLOW_DIR_NAME",
    "SESSION_CWDS_DIR_NAME",
    "SESSION_LOCK_TIMEOUT_SECONDS",
    "STARTER_CWD_DIR_NAME",
    "WINDOWS_EXTENDED_PATH_THRESHOLD",
    "backup_sqlite_database",
    "cleanup_session_agent_working_directories",
    "cleanup_session_mcp_address_directories",
    "clear_host_heartbeat",
    "current_host_name",
    "detect_unmarked_session_relocation",
    "discover_managed_inner_session_dirs",
    "ensure_isolated_session_cwd",
    "ensure_saved_session_agent_working_directory",
    "find_live_foreign_host_heartbeat_in_tree",
    "format_windows_extended_path",
    "is_directory_usable_for_cache",
    "is_foreign_os_path",
    "is_inside",
    "is_isolated_session_cwd",
    "is_relocated_session_directory",
    "is_remote_ssh_mirror_directory",
    "is_valid_terminal_session_name",
    "live_foreign_host_heartbeat",
    "looks_like_workflow_path_spec",
    "match_session_workspace_node_id",
    "member_mcp_address_path",
    "open_session_sqlite",
    "owns_native_harness_storage",
    "read_only_sqlite_uri",
    "read_session_workflow_record",
    "rebase_session_internal_path",
    "rebase_task_file_path",
    "rebase_workflow_spec",
    "rebase_workspace_path_string",
    "repair_session_git_worktrees",
    "resolve_archived_workflow_source",
    "resolve_enclosing_git_root",
    "resolve_local_workflow_spec_dir",
    "resolve_remote_ssh_mirror",
    "resolve_session_agent_working_directory",
    "resolve_session_path",
    "resolve_session_workspace_subpath",
    "resolve_sibling_or_subworkflow_session_dir",
    "session_logical_name",
    "session_mcp_address_dir",
    "split_workflow_spec_class_suffix",
    "to_session_relative_path",
    "win_long_path",
    "write_host_heartbeat",
]

CONTEXT_SCOPE_ROOT_ENV = "FORERSI_CONTEXT_SCOPE_ROOT"
HOST_HEARTBEAT_NAME = ".host-heartbeat.json"
HOST_HEARTBEAT_TTL_SECONDS = 35.0
HOST_LOCATION_MARKER_NAME = ".host-location.json"
MCP_ADDRESS_DIR_NAME = "mcp"
_OPERATOR_PAUSE_STATE_DIR_NAME = "operator_pause"
_EVAL_CLEANUP_GRANTS_DIR_NAME = "eval-cleanup-grants"
PORTABLE_TASK_FILENAME = "source_task.md"
PORTABLE_WORKFLOW_DIR_NAME = "portable_workflow"
PORTABLE_ACTIVE_WORKFLOW_DIR_NAME = "portable_active_workflow"
PORTABLE_BASELINE_WORKSPACE_NAME = "0-portable"
SESSION_CWDS_DIR_NAME = "session-cwds"
SESSION_LOCK_TIMEOUT_SECONDS = 30.0
STARTER_CWD_DIR_NAME = "starter_cwd"
WINDOWS_EXTENDED_PATH_THRESHOLD = 248
_SAFE_SESSION_UUID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_WORKSPACES_SEGMENT_RE = re.compile(r"(?:^|[/\\])workspaces[/\\]([^/\\]+)$")


def write_host_heartbeat(
    session_directory: Path,
    *,
    pid: int,
    process_created_at: float | None = None,
    lease_token: str | None = None,
) -> None:
    """Publish a fresh host-liveness heartbeat so sibling NFS hosts distinguish live runs from copies."""
    resolved = safe_expanduser(session_directory).resolve()
    runtime_dir = resolved / WorkflowConfig.RUNTIME_DIR_NAME
    payload: dict[str, object] = {
        "host": current_host_name(),
        "path": str(resolved),
        "pid": int(pid),
        "heartbeat_at": time.time(),
    }
    if process_created_at is not None and math.isfinite(float(process_created_at)):
        payload["process_created_at"] = float(process_created_at)
    if lease_token:
        payload["lease_token"] = lease_token
    with suppress(OSError, ValueError):
        write_private_text(
            runtime_dir / HOST_HEARTBEAT_NAME,
            json.dumps(payload, ensure_ascii=False, allow_nan=False) + "\n",
        )


def clear_host_heartbeat(
    session_directory: Path,
    *,
    pid: int | None = None,
    lease_token: str | None = None,
) -> None:
    """Remove `.host-heartbeat.json` cleanly on host exit when owned by `(pid, lease_token)`."""
    resolved = safe_expanduser(session_directory).resolve()
    hb_path = resolved / WorkflowConfig.RUNTIME_DIR_NAME / HOST_HEARTBEAT_NAME
    if not hb_path.is_file():
        return
    if pid is not None or lease_token is not None:
        parsed = read_json_object(hb_path)
        if parsed is not None:
            if pid is not None and parsed.get("pid") not in (None, pid):
                return
            if (
                lease_token is not None
                and parsed.get("lease_token") is not None
                and parsed.get("lease_token") != lease_token
            ):
                return
    with suppress(OSError):
        hb_path.unlink(missing_ok=True)


def _read_live_foreign_host_heartbeat_at(
    root: Path,
    *,
    local_host: str,
    now: float,
    ttl_seconds: float,
) -> tuple[str, int] | None:
    hb_path = root / WorkflowConfig.RUNTIME_DIR_NAME / HOST_HEARTBEAT_NAME
    parsed = read_json_object(hb_path)
    if parsed is None:
        return None
    remote_host = parsed.get("host")
    remote_path = parsed.get("path")
    remote_pid = parsed.get("pid")
    if (
        not isinstance(remote_host, str)
        or not remote_host
        or remote_host == local_host
        or not isinstance(remote_path, str)
        or remote_path != str(root)
        or not isinstance(remote_pid, int)
        or isinstance(remote_pid, bool)
        or remote_pid <= 0
    ):
        return None
    hb_at = parsed.get("heartbeat_at")
    if (
        isinstance(hb_at, (int, float))
        and not isinstance(hb_at, bool)
        and math.isfinite(float(hb_at))
    ):
        fresh = abs(now - float(hb_at)) <= ttl_seconds
    else:
        fresh = False
        with suppress(OSError):
            fresh = abs(now - hb_path.stat().st_mtime) <= ttl_seconds
    return (remote_host, remote_pid) if fresh else None


def live_foreign_host_heartbeat(
    session_directory: Path,
    *,
    ttl_seconds: float = HOST_HEARTBEAT_TTL_SECONDS,
) -> tuple[str, int] | None:
    """Return `(host, pid)` when a different NFS host holds a fresh heartbeat on this exact path."""
    resolved = safe_expanduser(session_directory).resolve()
    is_sub = resolved.parent.name == WorkflowConfig.SUBWORKFLOWS_DIR_NAME
    roots = (resolved, resolved.parent.parent) if is_sub else (resolved,)
    local_host = current_host_name()
    now = time.time()
    for root in roots:
        if (
            found := _read_live_foreign_host_heartbeat_at(
                root, local_host=local_host, now=now, ttl_seconds=ttl_seconds
            )
        ) is not None:
            return found
    return None


def find_live_foreign_host_heartbeat_in_tree(
    session_directory: Path,
    *,
    ttl_seconds: float = HOST_HEARTBEAT_TTL_SECONDS,
) -> tuple[Path, str, int] | None:
    """Return `(live_dir, host, pid)` if `session_directory` or any nested `subworkflows/*` runs on another host."""
    resolved_root = safe_expanduser(session_directory).resolve()
    if (
        root_foreign := live_foreign_host_heartbeat(resolved_root, ttl_seconds=ttl_seconds)
    ) is not None:
        return (resolved_root, root_foreign[0], root_foreign[1])
    local_host = current_host_name()
    now = time.time()
    for node_dir in _iter_session_and_subworkflow_dirs(resolved_root)[1:]:
        if (
            sub_foreign := _read_live_foreign_host_heartbeat_at(
                node_dir, local_host=local_host, now=now, ttl_seconds=ttl_seconds
            )
        ) is not None:
            return (node_dir, sub_foreign[0], sub_foreign[1])
    return None


def is_relocated_session_directory(
    session_directory: Path,
    record: Mapping[str, object] | None = None,
) -> bool:
    """Return whether `session_directory` is an unrebased copy or relocated folder."""
    resolved = safe_expanduser(session_directory).resolve()
    is_sub = resolved.parent.name == WorkflowConfig.SUBWORKFLOWS_DIR_NAME
    root_session = resolved.parent.parent if is_sub else resolved
    root_record: Mapping[str, object] = (
        record
        if (record is not None and not is_sub)
        else (read_session_workflow_record(root_session, resolve_paths=False) or {})
    )
    eff_record: Mapping[str, object] = (
        record
        if record is not None
        else (read_session_workflow_record(resolved, resolve_paths=False) or {})
    )
    if is_remote_ssh_mirror_directory(resolved, eff_record) or is_remote_ssh_mirror_directory(
        root_session, root_record
    ):
        return False
    if live_foreign_host_heartbeat(resolved) is not None:
        return False

    host = current_host_name()
    has_root_marker = False
    for root in (resolved, root_session) if is_sub else (resolved,):
        parsed = read_json_object(
            root / WorkflowConfig.RUNTIME_DIR_NAME / HOST_LOCATION_MARKER_NAME
        )
        if parsed is not None and isinstance(parsed.get("host_location"), str):
            if root == root_session:
                has_root_marker = True
            if parsed["host_location"] != f"{host}:{root}":
                return True

    saved_name = root_record.get("session_name")
    if isinstance(saved_name, str) and saved_name and saved_name != root_session.name:
        return True
    if has_root_marker:
        return False
    if detect_unmarked_session_relocation(root_session, root_record):
        return True
    return is_sub and detect_unmarked_session_relocation(resolved, eff_record)


def owns_native_harness_storage(session_directory: Path) -> bool:
    """Return whether `session_directory` owns host-local native CLI stores."""
    resolved = safe_expanduser(session_directory).resolve()
    root_session = (
        resolved.parent.parent
        if resolved.parent.name == WorkflowConfig.SUBWORKFLOWS_DIR_NAME
        else resolved
    )
    if is_remote_ssh_mirror_directory(resolved) or is_remote_ssh_mirror_directory(root_session):
        return False
    return not is_relocated_session_directory(resolved)


def is_valid_terminal_session_name(name: str) -> bool:
    """Return whether `name` satisfies `forersi-terminal`'s `1..64` ASCII `[A-Za-z0-9._-]` rule."""
    if not name or len(name.encode("utf-8")) > 64 or name in {".", "..", "help", "-h", "--help"}:
        return False
    return all(ch.isascii() and (ch.isalnum() or ch in "._-") for ch in name)


def current_host_name() -> str:
    """Return the current host's stable machine name across POSIX and Windows."""
    return os.uname().nodename if hasattr(os, "uname") else os.environ.get("COMPUTERNAME", "")


def is_directory_usable_for_cache(candidate: Path | str) -> bool:
    """Return whether `candidate` is a native-OS absolute path under an existing writable directory."""
    raw = str(candidate).strip()
    if not raw or is_foreign_os_path(raw):
        return False
    try:
        expanded = safe_expanduser(raw)
        if not expanded.is_absolute():
            return False
        probe = expanded
        while not probe.exists() and probe != probe.parent:
            probe = probe.parent
        return probe.is_dir() and os.access(probe, os.W_OK)
    except OSError:
        return False


def is_inside(path: Path, root: Path) -> bool:
    """Return whether `path` resolves under `root`."""
    try:
        return path.resolve().is_relative_to(root.resolve())
    except OSError:
        return False


def _is_canonical_relative_path(raw: str) -> bool:
    """Return True when `raw` is a clean session-relative path (no root slash, drive, or tilde)."""
    cleaned = raw.strip()
    if not cleaned or is_foreign_os_path(cleaned):
        return False
    norm = cleaned.replace("\\", "/")
    if norm.startswith(("/", "~")) or (len(norm) >= 2 and norm[0].isalpha() and norm[1] == ":"):
        return False
    parts = [part for part in norm.split("/") if part]
    return bool(parts) and ".." not in parts


def to_session_relative_path(session_root: Path, raw: str | Path | None) -> str | None:
    """Persist paths inside `session_root` as canonical POSIX relative strings; leave external paths intact."""
    if raw is None:
        return None
    cleaned = str(raw).strip()
    if not cleaned:
        return None
    if _is_canonical_relative_path(cleaned):
        return cleaned.replace("\\", "/").lstrip("./") or cleaned
    if is_foreign_os_path(cleaned):
        return cleaned
    try:
        root = safe_expanduser(session_root).resolve()
        candidate = safe_expanduser(cleaned).resolve()
        if candidate.is_relative_to(root):
            rel = candidate.relative_to(root).as_posix()
            return rel if rel else "."
    except OSError:
        pass
    return cleaned


def resolve_session_path(session_root: Path, raw: str | Path | None) -> Path | None:
    """Resolve a canonical session-relative path or legacy absolute path against `session_root`."""
    if raw is None:
        return None
    cleaned = str(raw).strip()
    if not cleaned:
        return None
    root = safe_expanduser(session_root).resolve()
    if _is_canonical_relative_path(cleaned):
        candidate = (root / cleaned.replace("\\", "/")).resolve()
        if candidate.is_relative_to(root):
            return candidate
        return None
    rebased = rebase_session_internal_path(cleaned, root)
    if rebased != cleaned:
        with suppress(OSError):
            return Path(rebased).resolve()
    if is_foreign_os_path(cleaned):
        rebased_ws = rebase_workspace_path_string(cleaned, root)
        if rebased_ws and rebased_ws != cleaned:
            with suppress(OSError):
                return Path(rebased_ws).resolve()
        return None
    with suppress(OSError):
        return safe_expanduser(cleaned).resolve()
    return None


def read_only_sqlite_uri(database_path: Path, *, zero_touch: bool = False) -> str:
    """Build a read-only SQLite file URI, falling back to `immutable=1` on unwriteable WAL dirs.

    Pass `zero_touch=True` for one-shot inspections (such as `forersi check --reference`) that must
    never materialize `-wal`/`-shm` sidecar files in a cleanly checkpointed directory.
    """
    base_uri = database_path.resolve().as_uri()
    shm_path = database_path.with_name(f"{database_path.name}-shm")
    wal_path = database_path.with_name(f"{database_path.name}-wal")
    has_live_wal = False
    with suppress(OSError):
        has_live_wal = wal_path.is_file() and wal_path.stat().st_size > 0
    if zero_touch and not has_live_wal and not shm_path.is_file():
        return f"{base_uri}?mode=ro&immutable=1"
    can_open_wal_shm = os.access(database_path.parent, os.W_OK) or (
        shm_path.is_file() and os.access(shm_path, os.W_OK)
    )
    return (
        f"{base_uri}?mode=ro"
        if (can_open_wal_shm or has_live_wal)
        else f"{base_uri}?mode=ro&immutable=1"
    )


def format_windows_extended_path(
    raw_path: str,
    *,
    threshold: int = WINDOWS_EXTENDED_PATH_THRESHOLD,
) -> str:
    """Convert an absolute Windows path at/above `threshold` chars into `\\\\?\\` extended form."""
    if not raw_path or len(raw_path) < threshold:
        return raw_path
    if raw_path.startswith(("\\\\?\\", "\\\\.\\")):
        return raw_path
    normalized = raw_path.replace("/", "\\")
    if normalized.startswith("\\\\"):
        return "\\\\?\\UNC\\" + normalized[2:]
    if (
        len(normalized) >= 3
        and normalized[0].isalpha()
        and normalized[1] == ":"
        and normalized[2] == "\\"
    ):
        return "\\\\?\\" + normalized
    return raw_path


def win_long_path(path: Path) -> Path:
    """Return a `\\\\?\\`-prefixed `Path` on Windows when exceeding `MAX_PATH` headroom."""
    if os.name != "nt":
        return path
    raw = os.fspath(path)
    if raw.startswith(("\\\\?\\", "\\\\.\\")):
        return path
    abs_raw = os.path.abspath(raw)
    extended = format_windows_extended_path(abs_raw)
    return Path(extended) if extended != abs_raw else path


def backup_sqlite_database(
    source: Path,
    destination: Path,
    *,
    timeout: float = SESSION_LOCK_TIMEOUT_SECONDS,
) -> None:
    """Safely copy a live WAL SQLite database using `sqlite3.backup()` without raw `-wal`/`-shm` copies."""
    busy_ms = max(1000, int(timeout * 1000))
    win_long_path(destination.parent).mkdir(mode=0o700, parents=True, exist_ok=True)
    if destination.is_file():
        with (
            closing(
                sqlite3.connect(read_only_sqlite_uri(source), uri=True, timeout=timeout)
            ) as src,
            closing(sqlite3.connect(destination, timeout=timeout)) as dst,
        ):
            with closing(src.execute(f"PRAGMA busy_timeout = {busy_ms}")):
                pass
            with closing(dst.execute(f"PRAGMA busy_timeout = {busy_ms}")):
                pass
            with closing(dst.execute("PRAGMA journal_mode = WAL")):
                pass
            with closing(dst.execute("PRAGMA synchronous = NORMAL")):
                pass
            with closing(dst.execute("PRAGMA foreign_keys = ON")):
                pass
            src.backup(dst)
        return

    temp_path: Path | None = None
    try:
        with NamedTemporaryFile(
            prefix=".sqlite-backup-",
            suffix=".sqlite3",
            dir=str(win_long_path(destination.parent)),
            delete=False,
        ) as handle:
            temp_path = Path(handle.name)
        with (
            closing(
                sqlite3.connect(read_only_sqlite_uri(source), uri=True, timeout=timeout)
            ) as src,
            closing(sqlite3.connect(temp_path, timeout=timeout)) as dst,
        ):
            with closing(src.execute(f"PRAGMA busy_timeout = {busy_ms}")):
                pass
            with closing(dst.execute(f"PRAGMA busy_timeout = {busy_ms}")):
                pass
            src.backup(dst)
        for sidecar_suffix in ("-wal", "-shm", "-journal"):
            with suppress(OSError):
                win_long_path(destination.with_name(f"{destination.name}{sidecar_suffix}")).unlink(
                    missing_ok=True
                )
        replace_path(temp_path, destination)
        temp_path = None
    finally:
        if temp_path is not None:
            with suppress(OSError):
                temp_path.unlink(missing_ok=True)


@contextmanager
def open_session_sqlite(
    db_path: Path,
    *,
    writable: bool = False,
    timeout: float = SESSION_LOCK_TIMEOUT_SECONDS,
) -> Generator[sqlite3.Connection]:
    """Open `lineage.sqlite3` with WAL, `synchronous=NORMAL`, `busy_timeout`, `foreign_keys`, and `BEGIN IMMEDIATE`."""
    busy_ms = max(1000, int(timeout * 1000))
    if writable:
        connection = sqlite3.connect(db_path, timeout=timeout, isolation_level=None)
    else:
        connection = sqlite3.connect(
            read_only_sqlite_uri(db_path),
            uri=True,
            timeout=timeout,
        )
    try:
        connection.execute(f"PRAGMA busy_timeout = {busy_ms}")
        connection.execute("PRAGMA foreign_keys = ON")
        if writable:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute("PRAGMA synchronous = NORMAL")
            connection.execute("BEGIN IMMEDIATE")
        yield connection
        if writable and connection.in_transaction:
            connection.execute("COMMIT")
    except BaseException:
        if writable and connection.in_transaction:
            with suppress(sqlite3.Error):
                connection.execute("ROLLBACK")
        raise
    finally:
        connection.close()


def repair_session_git_worktrees(session_directory: Path) -> bool:
    """Repair `<session>/runtime/repo.git` worktree links via `git worktree repair` after relocation."""
    from forersi.workflow_runtimes.workspaces.git_repo import SessionGitStore

    store = SessionGitStore(session_directory)
    if not store.exists():
        return True
    return store.repair_worktrees()


def rebase_workspace_path_string(
    raw_path: str | None,
    session_directory: Path,
    *,
    exploration_id: str | None = None,
    prefer_portable_baseline: bool = False,
) -> str | None:
    """Resolve canonical relative or legacy `<prefix>/workspaces/<leaf>` onto `<session>/workspaces/`."""
    if not raw_path:
        return raw_path
    cleaned = raw_path.strip()
    session_root = session_directory.resolve()
    local_ws = session_root / WorkflowConfig.WORKSPACES_DIR_NAME
    if _is_canonical_relative_path(cleaned):
        return str((session_root / cleaned.replace("\\", "/")).resolve())
    foreign = is_foreign_os_path(cleaned)
    candidate = Path(cleaned) if not foreign else None
    if candidate is not None and candidate.is_absolute() and candidate.exists():
        with suppress(OSError):
            resolved = candidate.resolve()
            if resolved.is_relative_to(session_root):
                return str(resolved)
    match = _WORKSPACES_SEGMENT_RE.search(cleaned.rstrip("/\\"))
    portable_base = (local_ws / PORTABLE_BASELINE_WORKSPACE_NAME).resolve()
    exists_local = candidate is not None and candidate.exists()
    if match is None:
        if (
            exploration_id == "0"
            and portable_base.is_dir()
            and (prefer_portable_baseline or not exists_local)
        ):
            return str(portable_base)
        return raw_path
    rebased = (local_ws / match.group(1)).resolve()
    if rebased.exists():
        return str(rebased)
    if not prefer_portable_baseline and exists_local:
        return raw_path
    if exploration_id == "0" and portable_base.is_dir():
        return str(portable_base)
    return str(rebased) if not exists_local else raw_path


def rebase_session_internal_path(
    raw_path: str,
    session_directory: Path,
    *,
    include_watchdog_reports: bool = False,
) -> str:
    """Rebase a canonical relative or legacy absolute session-internal path onto `session_directory`."""
    cleaned = raw_path.strip()
    if not cleaned or "\n" in cleaned or "\r" in cleaned:
        return raw_path
    session_root = session_directory.resolve()
    if _is_canonical_relative_path(cleaned):
        return str((session_root / cleaned.replace("\\", "/")).resolve())
    normalized = cleaned.replace("\\", "/")
    if not (
        normalized.startswith("/")
        or (len(normalized) >= 2 and normalized[0].isalpha() and normalized[1] == ":")
    ):
        return raw_path
    foreign = is_foreign_os_path(cleaned)
    exists_outside = (
        not foreign
        and safe_expanduser(cleaned).exists()
        and not is_inside(safe_expanduser(cleaned), session_root)
    )
    allowed_owners = _allowed_workspace_owner_names(session_root)

    def _prefix_matches_session(prefix: str) -> bool:
        leaf = prefix.rstrip("/").rsplit("/", 1)[-1]
        return bool(leaf) and leaf in allowed_owners

    sub_dir = WorkflowConfig.SUBWORKFLOWS_DIR_NAME
    if (
        session_root.parent.name != sub_dir
        and f"/{sub_dir}/" in normalized
        and (tail := normalized.rsplit(f"/{sub_dir}/", 1)[1])
    ):
        prefix = normalized.rsplit(f"/{sub_dir}/", 1)[0]
        candidate_target = (session_root / sub_dir / tail).resolve()
        if not exists_outside or candidate_target.exists() or _prefix_matches_session(prefix):
            return str(candidate_target)
    rt = WorkflowConfig.RUNTIME_DIR_NAME
    markers: list[tuple[str, Path, bool]] = [
        (
            f"/{rt}/{WorkflowConfig.HARNESSES_DIR_NAME}/",
            Path(rt) / WorkflowConfig.HARNESSES_DIR_NAME,
            True,
        ),
        (f"/{rt}/workflow_archive/", Path(rt) / "workflow_archive", True),
        (f"/{rt}/task/", Path(rt) / "task", True),
        (f"/{rt}/skills/", Path(rt) / "skills", False),
        (f"/{rt}/knowledge/", Path(rt) / "knowledge", False),
    ]
    if include_watchdog_reports:
        markers.append(("/watchdog/", Path("watchdog"), False))
    for marker, rel_prefix, exclusive in markers:
        if marker in normalized and (tail := normalized.rsplit(marker, 1)[1]):
            prefix = normalized.rsplit(marker, 1)[0]
            candidate_target = (session_root / rel_prefix / tail).resolve()
            if (
                exclusive
                or not exists_outside
                or candidate_target.exists()
                or _prefix_matches_session(prefix)
            ):
                return str(candidate_target)
    for portable_dir in (
        PORTABLE_ACTIVE_WORKFLOW_DIR_NAME,
        PORTABLE_WORKFLOW_DIR_NAME,
        STARTER_CWD_DIR_NAME,
        "skills",
        "knowledge",
    ):
        exact = f"/{rt}/{portable_dir}"
        exclusive = portable_dir in (
            PORTABLE_ACTIVE_WORKFLOW_DIR_NAME,
            PORTABLE_WORKFLOW_DIR_NAME,
            STARTER_CWD_DIR_NAME,
        )
        if normalized.endswith(exact):
            prefix = normalized[: -len(exact)]
            candidate_target = (session_root / rt / portable_dir).resolve()
            if (
                exclusive
                or not exists_outside
                or candidate_target.exists()
                or _prefix_matches_session(prefix)
            ):
                return str(candidate_target)
        if f"{exact}/" in normalized:
            prefix, tail = normalized.rsplit(f"{exact}/", 1)
            candidate_target = (session_root / rt / portable_dir / tail).resolve()
            if (
                exclusive
                or not exists_outside
                or candidate_target.exists()
                or _prefix_matches_session(prefix)
            ):
                return str(candidate_target)
    return raw_path


def resolve_local_workflow_spec_dir(workflow_spec: str) -> Path | None:
    """Return the workflow package directory when `workflow_spec` points to a local dir or `workflow.py`."""
    raw = workflow_spec.strip()
    if not raw:
        return None
    path_part, _ = split_workflow_spec_class_suffix(raw)
    cand = safe_expanduser(path_part)
    if cand.is_file() and cand.name == "workflow.py":
        return cand.parent.resolve()
    if cand.is_dir() and (cand / "workflow.py").is_file():
        return cand.resolve()
    return None


def resolve_archived_workflow_source(session_directory: Path, raw_source: str) -> Path | None:
    """Resolve a relocated or archived `ExplorationItem.workflow_source` inside `session_directory`."""
    cleaned = raw_source.strip()
    if not cleaned:
        return None
    cleaned_path, _ = split_workflow_spec_class_suffix(cleaned)
    session_root = session_directory.resolve()
    if (
        resolved_int := resolve_local_workflow_spec_dir(
            rebase_session_internal_path(cleaned_path, session_root)
        )
    ) is not None:
        return resolved_int
    norm_target = cleaned_path.replace("\\", "/").rstrip("/")
    target_leaf = (
        norm_target.rsplit("/", 2)[-2]
        if norm_target.endswith(".py") and "/" in norm_target
        else norm_target.rsplit("/", 1)[-1]
    )
    archive_root = session_root / WorkflowConfig.RUNTIME_DIR_NAME / "workflow_archive"
    for entry in reversed(read_jsonl_objects(archive_root / "history.jsonl")):
        prev_spec = (
            split_workflow_spec_class_suffix(str(entry.get("previous_workflow_spec") or ""))[0]
            .replace("\\", "/")
            .rstrip("/")
        )
        archived_raw = str(entry.get("archived_workflow_dir") or "").strip()
        if not archived_raw:
            continue
        resolved_arch = resolve_local_workflow_spec_dir(
            rebase_session_internal_path(archived_raw, session_root)
        )
        if resolved_arch is not None and (
            prev_spec == norm_target or prev_spec.removesuffix("/workflow.py") == norm_target
        ):
            return resolved_arch
    if target_leaf and archive_root.is_dir():
        with suppress(OSError):
            for cand in sorted(archive_root.iterdir(), reverse=True):
                if (
                    cand.is_dir()
                    and (cand / "workflow.py").is_file()
                    and (cand.name == target_leaf or cand.name.split("-", 1)[-1] == target_leaf)
                ):
                    return cand.resolve()
    return None


def rebase_task_file_path(
    raw_task: str,
    *,
    session_root: Path,
    prefer_portable: bool = False,
) -> Path | None:
    """Resolve a relocated task Markdown file from `<session>/runtime/task/source_task.md` or `./tasks/...`."""
    rebased_int = rebase_session_internal_path(raw_task, session_root)
    if rebased_int != raw_task and Path(rebased_int).is_file():
        return Path(rebased_int).resolve()
    portable = session_root / WorkflowConfig.RUNTIME_DIR_NAME / "task" / PORTABLE_TASK_FILENAME
    if prefer_portable and portable.is_file():
        return portable.resolve()
    norm = raw_task.replace("\\", "/")
    if "/tasks/" in norm:
        cand = (Path.cwd() / "tasks" / norm.split("/tasks/", 1)[1]).resolve()
        if cand.is_file():
            return cand
    from forersi.workflow_runtimes.exploration_pool.starter_tasks import (
        builtin_task_name_for_path,
        discover_builtin_tasks,
    )

    if (bname := builtin_task_name_for_path(raw_task)) is not None and (
        bpath := discover_builtin_tasks().get(bname)
    ) is not None:
        return bpath
    return portable.resolve() if portable.is_file() else None


def match_session_workspace_node_id(
    raw_workflow_path: str | None,
    *,
    session_directory: Path,
    workspaces_directory: Path,
    node_ids: Collection[str],
    workspace_path_to_id: Mapping[Path, str],
    allow_unregistered_numeric_prefix: bool = False,
) -> str | None:
    """Return the exploration `#ID` owned by `session_directory` matching `raw_workflow_path`."""
    if not raw_workflow_path or not raw_workflow_path.strip():
        return None
    spec_path, _ = split_workflow_spec_class_suffix(raw_workflow_path.strip())
    if not spec_path:
        return None
    cand = safe_expanduser(spec_path)
    if cand.name == "workflow.py":
        cand = cand.parent
    with suppress(OSError):
        resolved = cand.resolve()
        if (direct := workspace_path_to_id.get(resolved)) is not None:
            return direct
        if resolved.parent == workspaces_directory.resolve():
            if resolved.name in node_ids or (
                allow_unregistered_numeric_prefix and resolved.name.isdigit()
            ):
                return resolved.name
            prefix, sep, _ = resolved.name.partition("-")
            if sep and (
                prefix in node_ids or (allow_unregistered_numeric_prefix and prefix.isdigit())
            ):
                return prefix

    parts = [
        p
        for p in spec_path.replace("\\", "/").rstrip("/").removesuffix("/workflow.py").split("/")
        if p
    ]
    if WorkflowConfig.WORKSPACES_DIR_NAME not in parts:
        return None
    ws_idx = len(parts) - 1 - parts[::-1].index(WorkflowConfig.WORKSPACES_DIR_NAME)
    if ws_idx + 1 >= len(parts):
        return None
    owner = parts[ws_idx - 1] if ws_idx >= 1 else None
    if owner is not None and owner not in _allowed_workspace_owner_names(session_directory):
        return None
    leaf = parts[ws_idx + 1]
    for ws_path, eid in workspace_path_to_id.items():
        if ws_path.name == leaf:
            return eid
    if leaf in node_ids or (allow_unregistered_numeric_prefix and leaf.isdigit()):
        return leaf
    prefix, sep, _ = leaf.partition("-")
    if sep and (prefix in node_ids or (allow_unregistered_numeric_prefix and prefix.isdigit())):
        return prefix
    return None


def resolve_session_workspace_subpath(
    raw_path_text: str,
    *,
    session_root: Path,
    output_root: Path,
    prior_session_name: str | None = None,
    require_own_session: bool = False,
) -> Path | None:
    """Resolve `<owner>/workspaces/<leaf>[/<tail>]` to `<session_root>/workspaces/...` or sibling."""
    parts = [p for p in raw_path_text.replace("\\", "/").split("/") if p]
    if "workspaces" not in parts:
        return None
    ws_idx = len(parts) - 1 - parts[::-1].index("workspaces")
    if ws_idx < 1 or ws_idx + 1 >= len(parts):
        return None
    owner, leaf, tail = parts[ws_idx - 1], parts[ws_idx + 1], parts[ws_idx + 2 :]
    own_names = {session_root.name, *([prior_session_name] if prior_session_name else ())}
    in_session = session_root.joinpath(WorkflowConfig.WORKSPACES_DIR_NAME, leaf, *tail)
    if owner in own_names and in_session.exists():
        return in_session.resolve()
    if require_own_session:
        return None
    sibling = output_root.joinpath(owner, WorkflowConfig.WORKSPACES_DIR_NAME, leaf, *tail)
    if sibling.exists():
        return sibling.resolve()
    return in_session.resolve() if in_session.exists() else None


def rebase_workflow_spec(
    raw_spec: str,
    *,
    fallback_workflow_name: str,
    session_root: Path,
    output_root: Path,
    prefer_portable: bool = False,
    prior_session_name: str | None = None,
    allow_co_relocated_sibling: bool = False,
) -> str:
    """Rebase a relocated directory/file `workflow_spec` or fall back cleanly to portable/built-in specs."""
    cleaned = raw_spec.strip()
    if not cleaned:
        return fallback_workflow_name
    spec_path, class_suffix = split_workflow_spec_class_suffix(cleaned)
    rebased_int = rebase_session_internal_path(spec_path, session_root)
    if rebased_int != spec_path:
        rebased_path = Path(rebased_int)
        if rebased_int.endswith(".py") and rebased_path.is_file():
            return f"{rebased_path.resolve()}{class_suffix}"
        if (resolved_dir := resolve_local_workflow_spec_dir(rebased_int)) is not None:
            return (
                f"{(resolved_dir / 'workflow.py').resolve()}{class_suffix}"
                if class_suffix
                else str(resolved_dir)
            )
    if not looks_like_workflow_path_spec(spec_path):
        return cleaned

    def _format_target(target: Path) -> str:
        if target.is_dir() and class_suffix and (target / "workflow.py").is_file():
            return f"{(target / 'workflow.py').resolve()}{class_suffix}"
        return f"{target}{class_suffix}"

    portable_dir = session_root / WorkflowConfig.RUNTIME_DIR_NAME / PORTABLE_WORKFLOW_DIR_NAME
    if prefer_portable and not is_inside(safe_expanduser(spec_path), session_root):
        if (
            in_ws := resolve_session_workspace_subpath(
                spec_path,
                session_root=session_root,
                output_root=output_root,
                prior_session_name=prior_session_name,
                require_own_session=not allow_co_relocated_sibling,
            )
        ) is not None:
            return _format_target(in_ws)
        if (portable_dir / "workflow.py").is_file():
            return f"{(portable_dir / 'workflow.py').resolve()}{class_suffix}"

    if resolve_local_workflow_spec_dir(spec_path) is not None or (
        spec_path.endswith(".py") and safe_expanduser(spec_path).is_file()
    ):
        return cleaned
    if (
        ws_target := resolve_session_workspace_subpath(
            spec_path,
            session_root=session_root,
            output_root=output_root,
            prior_session_name=prior_session_name,
        )
    ) is not None:
        return _format_target(ws_target)
    if (portable_dir / "workflow.py").is_file():
        return f"{(portable_dir / 'workflow.py').resolve()}{class_suffix}"
    archive_root = session_root / WorkflowConfig.RUNTIME_DIR_NAME / "workflow_archive"
    if archive_root.is_dir():
        archived = sorted(
            (e for e in archive_root.iterdir() if e.is_dir() and (e / "workflow.py").is_file()),
            reverse=True,
        )
        if archived:
            return f"{(archived[0] / 'workflow.py').resolve()}{class_suffix}"
    return fallback_workflow_name


def detect_unmarked_session_relocation(session_root: Path, record: Mapping[str, object]) -> bool:
    """Infer cross-directory or cross-host relocation causally when `.host-location.json` is absent."""
    rt = session_root / WorkflowConfig.RUNTIME_DIR_NAME
    if (
        _detect_subworkflows_relocation(rt, session_root)
        or _detect_lineage_relocation(session_root)
        or _detect_harness_relocation(rt, session_root)
    ):
        return True

    output_root = session_root.parent.resolve()
    prior_name = str(record.get("session_name") or "").strip() or None
    same_name = prior_name is None or prior_name == session_root.name

    def _foreign_sibling_ws(raw: str) -> bool:
        if not same_name or not raw or _is_canonical_relative_path(raw):
            return False
        if is_foreign_os_path(raw):
            return True
        co = resolve_session_workspace_subpath(
            raw, session_root=session_root, output_root=output_root, prior_session_name=prior_name
        )
        if co is None:
            return False
        with suppress(OSError):
            return safe_expanduser(raw).resolve() != co
        return True

    def _points_outside_internal(raw: str) -> bool:
        if _is_canonical_relative_path(raw):
            return False
        if is_foreign_os_path(raw):
            return True
        return rebase_session_internal_path(raw, session_root) != raw and not is_inside(
            safe_expanduser(raw), session_root
        )

    def _missing_dir(raw: str) -> bool:
        if is_foreign_os_path(raw):
            return True
        resolved = resolve_session_path(session_root, raw)
        return resolved is None or not resolved.is_dir()

    def _missing_file(raw: str) -> bool:
        if is_foreign_os_path(raw):
            return True
        resolved = resolve_session_path(session_root, raw)
        return resolved is None or not resolved.is_file()

    if isinstance(active := read_json_object(rt / "active_workflow.json"), dict):
        eff_key = "workflow_dir" if active.get("status") == "active" else "fallback_dir"
        for k in ("workflow_dir", "fallback_dir", "previous_workflow_dir"):
            v = str(active.get(k) or "").strip()
            if v and (
                (k == eff_key and _missing_dir(v))
                or _points_outside_internal(v)
                or _foreign_sibling_ws(v)
            ):
                return True

    for entry in read_jsonl_objects(rt / "workflow_archive" / "history.jsonl"):
        arch = str(entry.get("archived_workflow_dir") or "").strip()
        if arch and _points_outside_internal(arch):
            return True
        for k in ("previous_workflow_spec", "next_workflow_dir"):
            if _foreign_sibling_ws(split_workflow_spec_class_suffix(str(entry.get(k) or ""))[0]):
                return True

    for key in ("working_directory", "agent_working_directory"):
        val = record.get(key)
        if (
            isinstance(val, str)
            and val.strip()
            and (
                _missing_dir(val) or (key == "working_directory" and _points_outside_internal(val))
            )
        ):
            return True
    if (
        isinstance(cache := record.get("cache_dir"), str)
        and cache.strip()
        and not is_directory_usable_for_cache(cache)
    ):
        return True
    if (
        isinstance(task := record.get("task"), str)
        and task.strip()
        and (_missing_file(task) or _points_outside_internal(task))
    ):
        return True
    saved_spec = str(record.get("workflow_spec") or "").strip()
    spec_path = split_workflow_spec_class_suffix(saved_spec)[0]
    if saved_spec and (_points_outside_internal(spec_path) or _foreign_sibling_ws(spec_path)):
        return True
    if not saved_spec or not looks_like_workflow_path_spec(spec_path):
        return False
    if is_foreign_os_path(spec_path):
        return True
    resolved_spec = resolve_session_path(session_root, spec_path)
    return bool(
        resolve_local_workflow_spec_dir(str(resolved_spec or spec_path)) is None
        and (resolved_spec is None or not resolved_spec.exists())
    )


def looks_like_workflow_path_spec(spec_path_text: str) -> bool:
    """Return True when `spec_path_text` uses path separators, `.py`, `~`/`.`, or a drive letter."""
    return (
        "/" in spec_path_text
        or "\\" in spec_path_text
        or spec_path_text.endswith(".py")
        or spec_path_text.startswith((".", "~"))
        or (len(spec_path_text) >= 2 and spec_path_text[0].isalpha() and spec_path_text[1] == ":")
    )


def split_workflow_spec_class_suffix(workflow_spec: str) -> tuple[str, str]:
    """Split `workflow_spec` into `(path_or_module, ':ClassName')`, preserving Windows drives."""
    cleaned = workflow_spec.strip()
    if not cleaned or ":" not in cleaned:
        return cleaned, ""
    prefix, _, suffix = cleaned.rpartition(":")
    if (
        prefix
        and suffix
        and "/" not in suffix
        and "\\" not in suffix
        and not (
            len(cleaned) >= 2 and cleaned[0].isalpha() and cleaned[1] == ":" and len(prefix) == 1
        )
    ):
        return prefix, f":{suffix}"
    return cleaned, ""


_WORKFLOW_RECORD_PATH_FIELDS = (
    "working_directory",
    "agent_working_directory",
    "context_scope_root",
    "task",
)


def _normalize_workflow_record_paths(
    session_root: Path,
    record: dict[str, object],
) -> dict[str, object]:
    """Resolve canonical session-relative or legacy internal path fields against `session_root`."""
    resolved_root = safe_expanduser(session_root).resolve()
    for field in _WORKFLOW_RECORD_PATH_FIELDS:
        raw_val = record.get(field)
        if isinstance(raw_val, str) and raw_val.strip():
            resolved = resolve_session_path(resolved_root, raw_val)
            if resolved is not None:
                record[field] = str(resolved)
    if isinstance(raw_spec := record.get("workflow_spec"), str) and raw_spec.strip():
        spec_path, spec_suffix = split_workflow_spec_class_suffix(raw_spec)
        if (
            spec_path
            and "/" in spec_path.replace("\\", "/")
            and not spec_path.startswith(("/", "~"))
        ):
            resolved_spec = resolve_session_path(resolved_root, spec_path)
            if resolved_spec is not None:
                record["workflow_spec"] = f"{resolved_spec}{spec_suffix}"
    if isinstance(raw_kb_dirs := record.get("knowledge_dirs"), list):
        normalized_kb: list[object] = []
        for entry in raw_kb_dirs:
            if isinstance(entry, str) and entry.strip():
                resolved_kb = resolve_session_path(resolved_root, entry)
                normalized_kb.append(str(resolved_kb) if resolved_kb is not None else entry)
            else:
                normalized_kb.append(entry)
        record["knowledge_dirs"] = normalized_kb
    return record


def read_session_workflow_record(
    session_root: Path,
    *,
    resolve_paths: bool = True,
) -> dict[str, object] | None:
    """Read `<session_root>/runtime/workflow.json` as a dictionary when present and valid."""
    record = read_json_object(
        session_root / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
    )
    if record is None or not resolve_paths:
        return record
    return _normalize_workflow_record_paths(session_root, record)


def resolve_remote_ssh_mirror(
    session_directory: Path,
    record: Mapping[str, object] | None = None,
) -> tuple[str | None, Path]:
    """Return `(remote_ssh_target, mirror_root)` for a local `--ssh` mirror, else `(None, resolved)`."""
    resolved = safe_expanduser(session_directory).resolve()
    if resolved.parent.name == WorkflowConfig.SUBWORKFLOWS_DIR_NAME:
        parent_root = resolved.parent.parent
        parent_target = (read_session_workflow_record(parent_root, resolve_paths=False) or {}).get(
            "remote_ssh_target"
        )
        if isinstance(parent_target, str) and parent_target.strip():
            return parent_target.strip(), parent_root
    eff = (
        record
        if record is not None
        else (read_session_workflow_record(resolved, resolve_paths=False) or {})
    )
    raw_target = eff.get("remote_ssh_target")
    return (
        (raw_target.strip(), resolved)
        if isinstance(raw_target, str) and raw_target.strip()
        else (None, resolved)
    )


def is_remote_ssh_mirror_directory(
    session_directory: Path,
    record: Mapping[str, object] | None = None,
) -> bool:
    """Return whether `session_directory` is a local `--ssh` mirror record."""
    return resolve_remote_ssh_mirror(session_directory, record)[0] is not None


def resolve_enclosing_git_root(directory: Path) -> Path:
    """Return the innermost ancestor of `directory` containing `.git`, or `directory.resolve()`."""
    resolved = safe_expanduser(directory).resolve()
    return next((c for c in (resolved, *resolved.parents) if (c / ".git").exists()), resolved)


def ensure_isolated_session_cwd(session_uuid: str) -> Path:
    """Idempotently create `<user_state_dir>/session-cwds/<session_uuid>/` with an empty `.git` boundary."""
    clean_uuid = (
        session_uuid.strip()
        if _SAFE_SESSION_UUID_RE.fullmatch(session_uuid.strip())
        else uuid4().hex
    )
    cwd_dir = (user_state_dir() / SESSION_CWDS_DIR_NAME / clean_uuid).resolve()
    cwd_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    git_dir = cwd_dir / ".git"
    if not git_dir.exists():
        (git_dir / "objects").mkdir(mode=0o700, parents=True, exist_ok=True)
        (git_dir / "refs").mkdir(mode=0o700, parents=True, exist_ok=True)
        write_private_text(git_dir / "HEAD", "ref: refs/heads/main\n")
    return cwd_dir


def is_isolated_session_cwd(directory: Path) -> bool:
    """Return whether `directory` is a ForeRSI-managed `<user_state_dir>/session-cwds/<uuid>` folder."""
    try:
        cwds_root = (user_state_dir() / SESSION_CWDS_DIR_NAME).resolve()
        resolved = safe_expanduser(directory).resolve()
        return resolved != cwds_root and resolved.is_relative_to(cwds_root)
    except OSError:
        return False


def _isolated_session_cwd_owner_dir(session_uuid: str) -> Path | None:
    """Return the resolved `session_dir` recorded in `session-cwds/<uuid>/.owner.json`, if any."""
    clean_uuid = session_uuid.strip()
    if not _SAFE_SESSION_UUID_RE.fullmatch(clean_uuid):
        return None
    owner_file = (user_state_dir() / SESSION_CWDS_DIR_NAME / clean_uuid / ".owner.json").resolve()
    payload = read_json_object(owner_file)
    raw_dir = payload.get("session_dir") if isinstance(payload, dict) else None
    if not isinstance(raw_dir, str) or not raw_dir.strip() or is_foreign_os_path(raw_dir):
        return None
    with suppress(OSError):
        return safe_expanduser(raw_dir.strip()).resolve()
    return None


def _write_isolated_session_cwd_owner(cwd_dir: Path, session_directory: Path) -> None:
    """Persist `.owner.json` inside `cwd_dir` pointing at `session_directory`."""
    resolved_session = safe_expanduser(session_directory).resolve()
    with suppress(OSError):
        write_private_text(
            cwd_dir / ".owner.json",
            json.dumps(
                {
                    "session_dir": str(resolved_session),
                    "session_name": resolved_session.name,
                    "pid": os.getpid(),
                    "created_at": time.time(),
                }
            )
            + "\n",
        )


def resolve_session_agent_working_directory(
    session_directory: Path,
    *,
    binds_launch_repository_cwd: bool,
    launch_working_directory: Path,
    record: Mapping[str, object] | None = None,
    allocate_fresh_uuid: bool = False,
) -> tuple[str, Path, Path]:
    """Resolve constant `(session_uuid, agent_working_directory, context_scope_root)`.

    Allocates a fresh `session_uuid` when `allocate_fresh_uuid` is requested or when the recorded
    `session-cwds/<uuid>/.owner.json` belongs to another still-existing session directory; updates
    `.owner.json` on genuine moves so `cleanup_orphaned_session_cwds` never wipes the active cwd.
    """
    resolved_session = safe_expanduser(session_directory).resolve()
    owner_dir: Path | None = None
    if allocate_fresh_uuid:
        session_uuid = uuid4().hex
    else:
        session_uuid = _extract_session_uuid_from_record(record)
        owner_dir = _isolated_session_cwd_owner_dir(session_uuid)
        if owner_dir is not None and owner_dir != resolved_session and owner_dir.exists():
            session_uuid = uuid4().hex
            owner_dir = None
    if not binds_launch_repository_cwd:
        isolated = ensure_isolated_session_cwd(session_uuid)
        if owner_dir != resolved_session:
            _write_isolated_session_cwd_owner(isolated, resolved_session)
        return session_uuid, isolated, isolated
    if (
        record is not None
        and isinstance(raw := record.get("agent_working_directory"), str)
        and raw.strip()
    ):
        cand = resolve_session_path(resolved_session, raw)
        if cand is not None and cand.is_dir():
            resolved = cand.resolve()
            raw_scope = record.get("context_scope_root")
            scope_cand = (
                resolve_session_path(resolved_session, raw_scope)
                if isinstance(raw_scope, str) and raw_scope.strip()
                else None
            )
            scope = (
                scope_cand.resolve() if scope_cand is not None and scope_cand.is_dir() else resolved
            )
            return session_uuid, resolved, scope
    repo_root = resolve_enclosing_git_root(launch_working_directory)
    return session_uuid, repo_root, repo_root


def ensure_saved_session_agent_working_directory(
    session_directory: Path,
    *,
    fallback_working_directory: Path | None = None,
) -> Path | None:
    """Idempotently materialize `agent_working_directory` from `runtime/workflow.json`."""
    resolved_session = safe_expanduser(session_directory).resolve()
    raw_record = read_session_workflow_record(resolved_session, resolve_paths=False)
    if raw_record is None:
        return None
    raw_wd = raw_record.get("working_directory")
    resolved_wd = (
        resolve_session_path(resolved_session, raw_wd)
        if isinstance(raw_wd, str) and raw_wd.strip()
        else None
    )
    launch_wd = (
        resolved_wd
        if resolved_wd is not None and resolved_wd.is_dir()
        else safe_expanduser(fallback_working_directory or Path.cwd()).resolve()
    )
    suuid, agent_cwd, scope_root = resolve_session_agent_working_directory(
        resolved_session,
        binds_launch_repository_cwd=bool(raw_record.get("binds_launch_repository_cwd")),
        launch_working_directory=launch_wd,
        record=raw_record,
    )
    updates: dict[str, object] = {
        "session_uuid": suuid,
        "agent_working_directory": to_session_relative_path(resolved_session, agent_cwd)
        or str(agent_cwd),
        "context_scope_root": to_session_relative_path(resolved_session, scope_root)
        or str(scope_root),
    }
    if any(raw_record.get(k) != v for k, v in updates.items()):
        from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

        WorkflowRunner.update_session_record_fields(resolved_session, updates)
    return agent_cwd


def session_mcp_address_dir(session_directory: Path) -> Path:
    """Return `<user_state_dir>/mcp/<sha256[:16]>` for `session_directory`, outside session files."""
    resolved = safe_expanduser(session_directory).resolve()
    digest = hashlib.sha256(str(resolved).encode()).hexdigest()[:16]
    return user_state_dir() / MCP_ADDRESS_DIR_NAME / digest


def member_mcp_address_path(
    session_directory: Path,
    harness_name: str,
    workgroup_name: str,
    agent_name: str,
) -> Path:
    """Return `<user_state_dir>/mcp/<session_hash>/<member_hash>.mcp-url` for one agent member."""
    member_digest = hashlib.sha256(
        f"{harness_name}\0{workgroup_name}\0{agent_name}".encode()
    ).hexdigest()[:24]
    return session_mcp_address_dir(session_directory) / f"{member_digest}.mcp-url"


def _iter_session_and_subworkflow_dirs(session_directory: Path) -> list[Path]:
    """Return resolved `session_directory` and all nested `subworkflows/*` directories (BFS)."""
    pending = [safe_expanduser(session_directory)]
    seen: set[Path] = set()
    discovered: list[Path] = []
    while pending:
        current = pending.pop(0)
        resolved = current.resolve()
        if resolved in seen:
            continue
        seen.add(resolved)
        discovered.append(resolved)
        sub_root = resolved / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
        if sub_root.is_dir():
            with suppress(OSError):
                pending.extend(
                    entry
                    for entry in sorted(sub_root.iterdir())
                    if entry.is_dir() and not entry.is_symlink()
                )
    return discovered


def _cleanup_session_host_state_files(session_directory: Path) -> None:
    """Unlink host-local `operator_pause/*.json` and `eval-cleanup-grants/*.grant` for a session tree."""
    state_root = user_state_dir()
    op_pause_dir = state_root / _OPERATOR_PAUSE_STATE_DIR_NAME
    eval_grants_dir = state_root / _EVAL_CLEANUP_GRANTS_DIR_NAME
    if not op_pause_dir.is_dir() and not eval_grants_dir.is_dir():
        return
    for resolved in _iter_session_and_subworkflow_dirs(session_directory):
        raw_digest = hashlib.sha256(str(resolved).encode("utf-8")).hexdigest()
        if op_pause_dir.is_dir():
            with suppress(OSError):
                (op_pause_dir / f"{raw_digest[:24]}.json").unlink(missing_ok=True)
        if eval_grants_dir.is_dir():
            with suppress(OSError):
                (eval_grants_dir / f"{raw_digest[:32]}.grant").unlink(missing_ok=True)


def cleanup_session_mcp_address_directories(session_directory: Path) -> None:
    """Remove host-local `<user_state_dir>/mcp/<session_hash>/` dirs for `session_directory` and subworkflows."""
    mcp_root = (user_state_dir() / MCP_ADDRESS_DIR_NAME).resolve()
    if not mcp_root.is_dir():
        return
    for resolved in _iter_session_and_subworkflow_dirs(session_directory):
        target = session_mcp_address_dir(resolved)
        if target.exists():
            remove_directory_tree(target, ignore_errors=True)


def cleanup_session_agent_working_directories(session_directory: Path) -> None:
    """Remove host-local session CWDs, MCP address dirs, pause states, and eval cleanup grants."""
    cleanup_session_mcp_address_directories(session_directory)
    _cleanup_session_host_state_files(session_directory)
    cwds_root = (user_state_dir() / SESSION_CWDS_DIR_NAME).resolve()
    if not cwds_root.is_dir():
        return
    pending = [safe_expanduser(session_directory)]
    seen: set[Path] = set()
    while pending:
        current = pending.pop(0)
        resolved = current.resolve() if current.exists() else current
        if resolved in seen:
            continue
        seen.add(resolved)
        if (record := read_session_workflow_record(current)) is not None:
            candidates: list[Path] = []
            if isinstance(
                raw_uuid := record.get("session_uuid"), str
            ) and _SAFE_SESSION_UUID_RE.fullmatch(raw_uuid.strip()):
                candidates.append((cwds_root / raw_uuid.strip()).resolve())
            if (
                isinstance(raw_cwd := record.get("agent_working_directory"), str)
                and raw_cwd.strip()
                and (resolved_cwd := resolve_session_path(resolved, raw_cwd)) is not None
            ):
                candidates.append(resolved_cwd)
            for target in dict.fromkeys(candidates):
                if is_isolated_session_cwd(target) and target.exists():
                    owner_dir = _isolated_session_cwd_owner_dir(target.name)
                    if owner_dir is not None and owner_dir != resolved and owner_dir.exists():
                        continue
                    remove_directory_tree(target, ignore_errors=True)
        sub_root = current / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
        if sub_root.is_dir():
            with suppress(OSError):
                pending.extend(
                    e for e in sorted(sub_root.iterdir()) if e.is_dir() and not e.is_symlink()
                )


def discover_managed_inner_session_dirs(session_directory: Path) -> list[Path]:
    """Return existing managed inner session directories referenced by `runtime/workflow/checkpoint.json`."""
    ckpt = read_json_object(
        safe_expanduser(session_directory).resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / "workflow"
        / "checkpoint.json"
    )
    if ckpt is None:
        return []
    refs: list[str] = [
        item.strip()
        for item in (ckpt.get("managed_inner_sessions") or ())
        if isinstance(item, str) and item.strip()
    ]
    if (
        isinstance(active := ckpt.get("active_inner_session"), str)
        and active.strip()
        and active.strip() not in refs
    ):
        refs.append(active.strip())
    sub_root = session_directory / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
    found: list[Path] = []
    seen: set[Path] = set()
    for ref in refs:
        resolved = resolve_sibling_or_subworkflow_session_dir(
            ref,
            session_root=session_directory,
            output_root=session_directory.parent,
            sub_root=sub_root,
        )
        if (
            resolved is not None
            and resolved != session_directory
            and resolved not in seen
            and (
                (resolved / WorkflowConfig.RUNTIME_DIR_NAME / "workflow.json").is_file()
                or (resolved / "explorations" / "lineage.sqlite3").is_file()
            )
        ):
            seen.add(resolved)
            found.append(resolved)
    return found


def session_logical_name(session_directory: Path) -> str:
    """Return `remote_session_name` for `--ssh` mirror directories, else `session_directory.name`."""
    record = read_session_workflow_record(session_directory, resolve_paths=False)
    if (
        record is not None
        and record.get("remote_ssh_target")
        and (remote_name := str(record.get("remote_session_name") or "").strip())
    ):
        return remote_name
    return session_directory.name


def resolve_sibling_or_subworkflow_session_dir(
    raw_ref: str | None,
    *,
    session_root: Path,
    output_root: Path | None = None,
    sub_root: Path | None = None,
) -> Path | None:
    """Resolve `raw_ref` across `<session>/subworkflows/`, `<output_root>/`, and `--ssh` mirror siblings."""
    if not raw_ref or not raw_ref.strip():
        return None
    cleaned = raw_ref.strip()
    normalized = cleaned.replace("\\", "/").rstrip("/")
    leaf = normalized.rsplit("/", 1)[-1]
    eff_out = (output_root if output_root is not None else session_root.parent).resolve()

    raw_outer = read_session_workflow_record(session_root, resolve_paths=False) or {}
    ssh_target = str(raw_outer.get("remote_ssh_target") or "").strip()
    remote_name = str(raw_outer.get("remote_session_name") or "").strip()
    has_mirror_prefix = bool(remote_name) and session_root.name.endswith(f"-{remote_name}")
    mirror_prefix = session_root.name[: -len(remote_name)] if has_mirror_prefix else ""

    if ssh_target and leaf:
        if sub_root is not None and (c := (sub_root / leaf).resolve()).is_dir():
            return c
        from forersi.sessions.remote_mirror import local_mirror_identity

        inner_local_name, _ = local_mirror_identity(ssh_target, leaf)
        if (m := (eff_out / inner_local_name).resolve()).is_dir():
            return m
        if (
            has_mirror_prefix
            and (m_legacy := (eff_out / f"{mirror_prefix}{leaf}").resolve()).is_dir()
        ):
            return m_legacy
    if not is_foreign_os_path(cleaned):
        cand = safe_expanduser(cleaned)
        if cand.is_absolute() or len(cand.parts) > 1 or "/" in normalized:
            with suppress(OSError):
                if (rc := cand.resolve()).is_dir():
                    return rc
    if leaf:
        for cand_dir in (
            (sub_root / leaf) if sub_root is not None else None,
            eff_out / leaf,
            (eff_out / f"{mirror_prefix}{leaf}") if has_mirror_prefix else None,
        ):
            if cand_dir is not None and (r := cand_dir.resolve()).is_dir():
                return r
    return None


# ------------------------------------------------------------------
# Internal relocation probe helpers
# ------------------------------------------------------------------


def _allowed_workspace_owner_names(session_directory: Path) -> set[str]:
    root = safe_expanduser(session_directory).resolve()
    allowed = {root.name}
    if isinstance(rec := read_session_workflow_record(root, resolve_paths=False), Mapping):
        for k in ("session_name", "remote_session_name"):
            if isinstance(v := rec.get(k), str) and v.strip():
                allowed.add(v.strip())
    return allowed


def _detect_subworkflows_relocation(runtime_dir: Path, session_root: Path) -> bool:
    payload = read_json_object(runtime_dir / WorkflowConfig.SUBWORKFLOWS_RECORD_NAME)
    if payload is not None and isinstance(subs := payload.get("subworkflows"), list):
        for entry in subs:
            if not isinstance(entry, dict) or not (
                raw := str(entry.get("directory") or "").strip()
            ):
                continue
            if _is_canonical_relative_path(raw):
                continue
            if is_foreign_os_path(raw) or not is_inside(safe_expanduser(raw), session_root):
                return True
    return False


def _detect_lineage_relocation(session_root: Path) -> bool:
    db_path = session_root / "explorations" / "lineage.sqlite3"
    if not db_path.is_file():
        return False
    rows: list[tuple[object, object]] = []
    with (
        suppress(sqlite3.Error, OSError),
        open_session_sqlite(db_path, writable=False) as conn,
        closing(
            conn.execute(
                "SELECT exploration_id, code_workspace_path FROM explorations "
                "WHERE code_workspace_path IS NOT NULL AND code_workspace_path != ''"
            )
        ) as cursor,
    ):
        rows = cursor.fetchall()
    for eid, raw_ws in rows:
        ws_txt = str(raw_ws).strip()
        if not ws_txt or _is_canonical_relative_path(ws_txt):
            continue
        if is_foreign_os_path(ws_txt):
            return True
        if (m := _WORKSPACES_SEGMENT_RE.search(ws_txt.rstrip("/\\"))) is not None:
            if not is_inside(safe_expanduser(ws_txt), session_root) and (
                str(eid) != "0"
                or not safe_expanduser(ws_txt).exists()
                or (session_root / WorkflowConfig.WORKSPACES_DIR_NAME / m.group(1)).exists()
            ):
                return True
        elif str(eid) == "0" and not safe_expanduser(ws_txt).exists():
            return True
    return False


def _detect_harness_relocation(runtime_dir: Path, session_root: Path) -> bool:
    harnesses = runtime_dir / WorkflowConfig.HARNESSES_DIR_NAME
    claude_dir = harnesses / "claude"
    if claude_dir.is_dir():
        marker = f"/{WorkflowConfig.RUNTIME_DIR_NAME}/{WorkflowConfig.HARNESSES_DIR_NAME}/claude/"
        with suppress(OSError):
            for sfile in claude_dir.glob("member-*.session"):
                parsed = read_json_object(sfile)
                if not parsed or not (raw_link := str(parsed.get("transcript_link") or "").strip()):
                    continue
                if is_foreign_os_path(raw_link):
                    return True
                link = safe_expanduser(raw_link)
                if link.is_symlink():
                    rt = link.resolve()
                    if marker in str(rt).replace("\\", "/") and not is_inside(rt, session_root):
                        return True
                elif link.is_file():
                    cid = str(parsed.get("id") or "").strip()
                    stem = sfile.name.split(".scope-", 1)[0].removesuffix(".session")
                    owned = claude_dir / "projects" / "agents" / stem / f"{cid}.jsonl"
                    if (
                        cid
                        and owned.is_file()
                        and link.stat().st_nlink > 1
                        and not os.path.samefile(link, owned)
                    ):
                        return True
    agy_dir = harnesses / "agy"
    if agy_dir.is_dir():
        marker = f"/{WorkflowConfig.RUNTIME_DIR_NAME}/{WorkflowConfig.HARNESSES_DIR_NAME}/agy/"
        expected = str(agy_dir.resolve()).replace("\\", "/")
        with suppress(OSError):
            for sfile in agy_dir.glob("member-*.settings.json"):
                raw = (
                    sfile.read_text(encoding="utf-8", errors="ignore")
                    .replace("\\\\", "/")
                    .replace("\\", "/")
                )
                if marker in raw and expected not in raw:
                    return True
    return False


def _extract_session_uuid_from_record(record: Mapping[str, object] | None) -> str:
    if record is not None:
        if isinstance(raw_u := record.get("session_uuid"), str) and _SAFE_SESSION_UUID_RE.fullmatch(
            raw_u.strip()
        ):
            return raw_u.strip()
        if isinstance(raw_cwd := record.get("agent_working_directory"), str) and raw_cwd.strip():
            norm = raw_cwd.strip().replace("\\", "/").rstrip("/")
            marker = f"/{SESSION_CWDS_DIR_NAME}/"
            if marker in norm and _SAFE_SESSION_UUID_RE.fullmatch(
                tail := norm.rsplit(marker, 1)[-1]
            ):
                return tail
    return uuid4().hex
