# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Git-root path resolution and atomic owner-only (`0700`) UTF-8 file writes."""

import asyncio
import errno
import json
import math
import os
import secrets
import shutil
import stat
import threading
import time
from collections.abc import AsyncGenerator, Callable, Generator, Iterable, Sequence
from contextlib import asynccontextmanager, contextmanager, suppress
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import NamedTemporaryFile, gettempdir
from typing import Any, BinaryIO

__all__ = [
    "AGENT_ACCESSIBLE_DIR_MODE",
    "agent_accessible_temp_dir",
    "append_unique_lines",
    "async_exclusive_file_lock",
    "copy_tree_without_escaping_symlinks",
    "exclusive_file_lock",
    "is_foreign_os_path",
    "is_link_or_junction",
    "link_directory",
    "link_or_copy_shared_file",
    "merge_and_link_shared_subdir",
    "open_lock_file_handle",
    "prune_covered_directories",
    "read_json_object",
    "read_jsonl_objects",
    "read_text_optional",
    "read_unique_lines",
    "remove_directory_tree",
    "replace_path",
    "resolve_project_path",
    "safe_expanduser",
    "stage_runtime_asset",
    "try_lock_file_nonblocking",
    "unlink_link_or_junction",
    "unlock_file",
    "write_private_bytes",
    "write_private_json",
    "write_private_text",
]

WINDOWS_TRANSIENT_REPLACE_WINERRORS = frozenset({5, 32})
WINDOWS_REPLACE_RETRY_DELAYS_SECONDS = (0.01, 0.02, 0.04, 0.08, 0.1, 0.15, 0.2, 0.25, 0.3)
POSIX_NFS_REMOVE_RETRY_DELAYS_SECONDS = (0.05, 0.1, 0.2, 0.3, 0.5)

#: Directory creation mode for agent-accessible session trees (workspaces, explorations, watchdog,
#: knowledge drafts, skills, reports). On Windows Python 3.13+ (CVE-2024-4030 / gh-118486),
#: ``os.mkdir(path, 0o700)`` attaches a protected DACL (``D:P(A;OICI;FA;;;OW)``) that blocks NTFS
#: inheritance and denies restricted sandbox tokens (such as Codex ``unelevated`` workspace-write)
#: even when the enclosing session root grants access. Using ``0o755`` on Windows preserves normal
#: parent ACL inheritance while POSIX keeps owner-only ``0o700`` privacy.
AGENT_ACCESSIBLE_DIR_MODE: int = 0o755 if os.name == "nt" else 0o700


def safe_expanduser(path: Path | str) -> Path:
    """Expand only `~` and `~/...` (plus `~\\...` on Windows) without querying passwd for free text like `~50%` (#68)."""
    raw = os.fspath(path)
    prefixes: tuple[str, ...] = ("~/", "~\\") if os.name == "nt" else ("~/",)
    if raw == "~" or raw.startswith(prefixes):
        try:
            return Path(raw).expanduser()
        except RuntimeError:
            return path if isinstance(path, Path) else Path(raw)
    return path if isinstance(path, Path) else Path(raw)


def resolve_project_path(path: Path) -> Path:
    """Resolve relative `path` against the enclosing `.git` root, or `Path.cwd()` outside Git.

    Called by `forersi.main`, `sessions.host`, and `workflow_runtimes.loader` when normalizing `--cache-dir`
    and local workflow module paths so commands invoked from repository subdirectories address the
    same project root. Absolute paths (after `~` expansion) are returned unchanged.
    """
    path = safe_expanduser(path)
    if path.is_absolute():
        return path
    startup_dir = Path.cwd()
    project_root = next(
        (
            directory
            for directory in (startup_dir, *startup_dir.parents)
            if (directory / ".git").exists()
        ),
        startup_dir,
    )
    return (project_root / path).resolve()


def prune_covered_directories(directories: Sequence[Path]) -> tuple[Path, ...]:
    """Deduplicate resolved directories and drop entries already covered by an ancestor in `directories`."""
    unique: list[Path] = []
    for directory in directories:
        resolved = safe_expanduser(directory).resolve()
        if resolved not in unique:
            unique.append(resolved)
    kept: list[Path] = []
    for candidate in unique:
        if any(other != candidate and candidate.is_relative_to(other) for other in unique):
            continue
        kept.append(candidate)
    return tuple(kept)


def replace_path(source: Path, destination: Path) -> None:
    """Atomically replace `destination` with `source`, retrying transient Windows sharing locks.

    Called by `write_private_text`, `write_private_bytes`, and runtime, reporting, or session
    callers that overwrite files read concurrently by sibling processes (such as `Work progress`
    viewers or Windows file scanners).

    Replacement flow:
        source.replace(destination)
            +-- succeeds                          --> return
            +-- POSIX, type mismatch, or other    --> re-raise immediately
            +-- Windows WinError 5 / WinError 32  --> bounded backoff sleep --> retry
                +-- retries exhausted             --> re-raise last OSError
    """
    for retry_delay in (*WINDOWS_REPLACE_RETRY_DELAYS_SECONDS, None):
        try:
            source.replace(destination)
            return
        except OSError as error:
            if (
                os.name != "nt"
                or getattr(error, "winerror", None) not in WINDOWS_TRANSIENT_REPLACE_WINERRORS
                or retry_delay is None
            ):
                raise
            try:
                is_type_mismatch = stat.S_ISDIR(source.stat().st_mode) != stat.S_ISDIR(
                    destination.stat().st_mode
                )
            except OSError:
                is_type_mismatch = False
            if is_type_mismatch:
                raise
            time.sleep(retry_delay)


def write_private_text(
    path: Path,
    text: str,
    *,
    newline: str | None = "\n",
    dir_mode: int = 0o700,
) -> None:
    """Atomically write UTF-8 `text` with LF (`\\n`) line endings by default inside a `dir_mode` parent directory.

    Used across `agent_runtimes` (`.mcp-url`, `.session`, `.instructions.md`, staged helper assets),
    `workflow_runtimes` (`workflow.json`, `activity.jsonl`, task/pool/Watchdog files), `reporting`
    (`report.md`), and `config` (`ui-language`). Stages a sibling `NamedTemporaryFile` in
    `path.parent` before calling `replace_path` so concurrent readers never observe truncated JSON
    or capability URLs, and writes byte-consistent LF across POSIX and Windows so incremental byte
    mirrors and `stage_runtime_asset` content checks match identically on every platform.
    """
    path.parent.mkdir(mode=dir_mode, parents=True, exist_ok=True)
    temporary_path: Path | None = None
    try:
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", newline=newline, dir=path.parent, delete=False
        ) as temporary:
            temporary_path = Path(temporary.name)
            temporary.write(text)
        replace_path(temporary_path, path)
    finally:
        if temporary_path is not None:
            with suppress(OSError):
                temporary_path.unlink(missing_ok=True)


def _sanitize_json_non_finite(value: object) -> object:
    """Recursively replace non-finite `NaN`/`Inf` floats with `None` for strict RFC 8259 JSON."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {k: _sanitize_json_non_finite(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_sanitize_json_non_finite(v) for v in value]
    if isinstance(value, tuple):
        return [_sanitize_json_non_finite(v) for v in value]
    return value


def write_private_json(
    path: Path,
    payload: object,
    *,
    indent: int | None = 2,
    ensure_ascii: bool = False,
    sanitize_non_finite: bool = True,
    dir_mode: int = 0o700,
) -> None:
    """Atomically write strict RFC 8259 JSON (`allow_nan=False`) to `path`."""
    safe_payload = _sanitize_json_non_finite(payload) if sanitize_non_finite else payload
    text = json.dumps(safe_payload, indent=indent, ensure_ascii=ensure_ascii, allow_nan=False)
    write_private_text(path, f"{text}\n", dir_mode=dir_mode)


def write_private_bytes(
    path: Path,
    data: bytes,
    *,
    mode: int | None = None,
    dir_mode: int = 0o700,
) -> None:
    """Atomically write raw `data` bytes to `path` inside a `dir_mode` parent directory."""
    path.parent.mkdir(mode=dir_mode, parents=True, exist_ok=True)
    temporary_path: Path | None = None
    try:
        with NamedTemporaryFile(mode="wb", dir=path.parent, delete=False) as temporary:
            temporary_path = Path(temporary.name)
            temporary.write(data)
        if os.name != "nt" and mode is not None:
            temporary_path.chmod(mode)
        replace_path(temporary_path, path)
    finally:
        if temporary_path is not None:
            with suppress(OSError):
                temporary_path.unlink(missing_ok=True)


@contextmanager
def agent_accessible_temp_dir(
    prefix: str = "forersi-",
    *,
    dir: Path | None = None,
) -> Generator[Path]:
    """Create a temporary directory with `AGENT_ACCESSIBLE_DIR_MODE` (avoiding Windows Python 3.13 `0o700` DACLs)."""
    base_dir = Path(dir) if dir is not None else Path(gettempdir())
    base_dir.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    created: Path | None = None
    for _ in range(32):
        candidate = base_dir / f"{prefix}{secrets.token_hex(6)}"
        try:
            candidate.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, exist_ok=False)
            created = candidate
            break
        except FileExistsError:
            continue
    if created is None:
        raise FileExistsError(f"Could not create unique staging directory under {base_dir}")
    try:
        yield created
    finally:
        remove_directory_tree(created, ignore_errors=True)


def is_foreign_os_path(raw_path: str) -> bool:
    """Return whether `raw_path` uses another OS family's path syntax (`C:\\...` on POSIX or `/...` on Windows)."""
    if os.name != "nt":
        return "\\" in raw_path or (
            len(raw_path) >= 2 and raw_path[0].isalpha() and raw_path[1] == ":"
        )
    return raw_path.startswith("/") and not raw_path.startswith("//")


def _retry_windows_sharing[T](operation: Callable[[], T]) -> T:
    """Run `operation`, retrying transient Windows sharing/permission locks with bounded backoff."""
    for retry_delay in (*WINDOWS_REPLACE_RETRY_DELAYS_SECONDS, None):
        try:
            return operation()
        except OSError as error:
            is_transient = isinstance(error, PermissionError) or (
                getattr(error, "winerror", None) in WINDOWS_TRANSIENT_REPLACE_WINERRORS
            )
            if os.name != "nt" or not is_transient or retry_delay is None:
                raise
            time.sleep(retry_delay)
    raise AssertionError("unreachable")  # pragma: no cover


def read_text_optional(path: Path) -> str | None:
    """Read UTF-8 text from `path`, returning `None` only when the file does not exist."""
    try:
        return _retry_windows_sharing(lambda: path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None


def read_json_object(path: Path) -> dict[str, Any] | None:
    """Read a top-level JSON dictionary from UTF-8 `path`, returning `None` if absent or malformed."""
    try:
        raw_text = _retry_windows_sharing(lambda: path.read_text(encoding="utf-8"))
    except (FileNotFoundError, IsADirectoryError, UnicodeError):
        return None
    try:
        parsed = json.loads(raw_text)
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def read_jsonl_objects(path: Path) -> list[dict[str, object]]:
    """Read valid JSON dictionary rows from JSONL `path`, skipping blank or truncated lines."""
    try:
        raw_bytes = _retry_windows_sharing(path.read_bytes)
    except (FileNotFoundError, IsADirectoryError):
        return []
    rows: list[dict[str, object]] = []
    for raw_line in raw_bytes.splitlines():
        stripped = raw_line.strip()
        if not stripped or not stripped.startswith(b"{"):
            continue
        with suppress(UnicodeDecodeError, ValueError):
            parsed = json.loads(stripped.decode("utf-8"))
            if isinstance(parsed, dict):
                rows.append(parsed)
    return rows


def read_unique_lines(path: Path) -> list[str]:
    """Return stripped non-empty lines from UTF-8 `path` in first-seen order, or `[]` if absent."""
    try:
        raw_text = _retry_windows_sharing(
            lambda: path.read_text(encoding="utf-8", errors="replace")
        )
    except (FileNotFoundError, IsADirectoryError):
        return []
    seen: list[str] = []
    for raw_line in raw_text.splitlines():
        cleaned = raw_line.strip()
        if cleaned and cleaned not in seen:
            seen.append(cleaned)
    return seen


def append_unique_lines(
    path: Path,
    values: Iterable[str],
    *,
    dir_mode: int = 0o700,
) -> bool:
    """Atomically append any new stripped non-empty `values` into `path`, returning `True` if changed."""
    candidates = [cleaned for raw_value in values if (cleaned := raw_value.strip())]
    if not candidates:
        return False
    lock_path = path.parent / f".{path.name}.lock"
    with exclusive_file_lock(lock_path, dir_mode=dir_mode):
        existing = read_unique_lines(path)
        changed = False
        for cleaned in candidates:
            if cleaned not in existing:
                existing.append(cleaned)
                changed = True
        if changed:
            write_private_text(path, "\n".join(existing) + "\n", dir_mode=dir_mode)
        return changed


def is_link_or_junction(path: Path) -> bool:
    """Return whether `path` is a symbolic link or Windows directory junction."""
    if path.is_symlink():
        return True
    checker = getattr(path, "is_junction", None)
    return bool(callable(checker) and checker())


def unlink_link_or_junction(path: Path) -> None:
    """Remove a directory symlink or Windows junction `path` without descending into its target."""
    try:
        path.unlink(missing_ok=True)
    except OSError:
        with suppress(OSError):
            os.rmdir(path)


def link_directory(
    link_path: Path,
    target_dir: Path,
    *,
    replace_stale: bool = False,
) -> None:
    """Create directory symlink `link_path -> target_dir`, falling back to a Windows junction on `1314`."""
    resolved_target = target_dir.resolve()
    if is_link_or_junction(link_path):
        with suppress(OSError):
            if link_path.resolve() == resolved_target:
                return
        if replace_stale:
            if os.name != "nt" and link_path.is_symlink():
                temp_link: Path | None = None
                try:
                    temp_link = link_path.parent / f".{link_path.name}.{secrets.token_hex(6)}.tmp"
                    temp_link.symlink_to(resolved_target, target_is_directory=True)
                    replace_path(temp_link, link_path)
                    temp_link = None
                    return
                finally:
                    if temp_link is not None:
                        with suppress(OSError):
                            temp_link.unlink(missing_ok=True)
            unlink_link_or_junction(link_path)
    elif replace_stale and link_path.exists():
        return
    try:
        link_path.symlink_to(resolved_target, target_is_directory=True)
    except FileExistsError:
        if not is_link_or_junction(link_path) or link_path.resolve() != resolved_target:
            raise
    except OSError as error:
        if os.name != "nt" or getattr(error, "winerror", None) != 1314:
            raise
        import _winapi

        if not is_link_or_junction(link_path) and not link_path.exists():
            _winapi.CreateJunction(str(resolved_target), str(link_path))


def link_or_copy_shared_file(link_path: Path, source_file: Path) -> None:
    """Atomically symlink `link_path -> source_file`, falling back to byte-checked atomic copy on Windows `1314`."""
    resolved_source = source_file.resolve()
    if link_path.is_symlink():
        with suppress(OSError):
            if link_path.resolve() == resolved_source:
                return
    elif is_link_or_junction(link_path):
        unlink_link_or_junction(link_path)
    elif link_path.is_dir():
        remove_directory_tree(link_path, ignore_errors=True)

    link_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temp_link: Path | None = None
    try:
        temp_link = link_path.parent / f".{link_path.name}.{secrets.token_hex(6)}.tmp"
        temp_link.symlink_to(resolved_source)
        replace_path(temp_link, link_path)
        temp_link = None
        return
    except OSError as error:
        if getattr(error, "winerror", None) != 1314:
            raise
    finally:
        if temp_link is not None:
            with suppress(OSError):
                temp_link.unlink(missing_ok=True)

    source_bytes = resolved_source.read_bytes()
    if link_path.is_file() and not link_path.is_symlink():
        with suppress(OSError):
            if link_path.read_bytes() == source_bytes:
                return
    write_private_bytes(link_path, source_bytes)


def _copy_replace_file(source: Path, destination: Path) -> None:
    """Atomically copy `source` into a sibling temp file of `destination` and replace `destination`."""
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary_path: Path | None = None
    try:
        with (
            source.open("rb") as src_handle,
            NamedTemporaryFile(mode="wb", dir=destination.parent, delete=False) as tmp_handle,
        ):
            temporary_path = Path(tmp_handle.name)
            shutil.copyfileobj(src_handle, tmp_handle, length=65536)
        with suppress(OSError):
            shutil.copystat(source, temporary_path)
        replace_path(temporary_path, destination)
        temporary_path = None
    finally:
        if temporary_path is not None:
            with suppress(OSError):
                temporary_path.unlink(missing_ok=True)


def _merge_directory_contents(source_dir: Path, target_dir: Path) -> None:
    """Non-destructively merge entries from `source_dir` into `target_dir` before linking."""
    target_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    for child in list(source_dir.iterdir()):
        dest = target_dir / child.name
        if is_link_or_junction(child):
            if dest.exists() or is_link_or_junction(dest):
                unlink_link_or_junction(child)
                continue
            if child.is_symlink():
                if child.is_dir():
                    link_directory(dest, child.resolve())
                elif child.is_file():
                    link_or_copy_shared_file(dest, child.resolve())
                else:
                    raw_target = child.readlink()
                    resolved_target = (
                        raw_target
                        if raw_target.is_absolute()
                        else (child.parent / raw_target).resolve(strict=False)
                    )
                    try:
                        dest.symlink_to(resolved_target)
                    except OSError as error:
                        if os.name != "nt" or getattr(error, "winerror", None) != 1314:
                            raise
            else:
                link_directory(dest, child.resolve())
            unlink_link_or_junction(child)
        elif child.is_dir():
            if not dest.exists() and not is_link_or_junction(dest):
                shutil.move(str(child), str(dest))
            elif dest.is_dir():
                _merge_directory_contents(
                    child, dest.resolve() if is_link_or_junction(dest) else dest
                )
                remove_directory_tree(child, ignore_errors=True)
            else:
                raise FileExistsError(
                    f"Cannot merge directory {child} into non-directory destination {dest}"
                )
        else:
            if not dest.exists() and not is_link_or_junction(dest):
                shutil.move(str(child), str(dest))
            else:
                try:
                    replace_dest = dest.is_file() and child.stat().st_size > dest.stat().st_size
                except OSError:
                    replace_dest = False
                if replace_dest:
                    try:
                        replace_path(child, dest)
                    except OSError as error:
                        if error.errno != errno.EXDEV:
                            raise
                        _copy_replace_file(child, dest)
                        child.unlink(missing_ok=True)
                else:
                    with suppress(OSError):
                        child.unlink(missing_ok=True)


def copy_tree_without_escaping_symlinks(
    source_root: Path,
    dest_root: Path,
    *,
    ignore: Callable[[str, list[str]], Iterable[str]] | None = None,
    dir_mode: int = AGENT_ACCESSIBLE_DIR_MODE,
) -> None:
    """Copy `source_root` into `dest_root`, skipping symlinks/junctions that escape or cycle."""
    boundary_root = source_root.resolve()
    dest_root.mkdir(mode=dir_mode, parents=True, exist_ok=True)

    def _copy_subtree(
        current_root: Path,
        target_root: Path,
        active_ancestors: frozenset[Path],
    ) -> None:
        target_root.mkdir(mode=dir_mode, parents=True, exist_ok=True)
        try:
            entries = list(current_root.iterdir())
        except OSError:
            return
        ignored_names = (
            set(ignore(str(current_root), [entry.name for entry in entries]))
            if ignore is not None
            else set()
        )
        for entry in entries:
            if entry.name in ignored_names:
                continue
            dest_entry = target_root / entry.name
            if is_link_or_junction(entry):
                try:
                    resolved_target = entry.resolve(strict=True)
                except OSError:
                    continue
                if not resolved_target.is_relative_to(boundary_root):
                    continue
                if resolved_target.is_dir():
                    if resolved_target in active_ancestors or current_root.is_relative_to(
                        resolved_target
                    ):
                        continue
                    _copy_subtree(
                        resolved_target,
                        dest_entry,
                        active_ancestors | {resolved_target},
                    )
                elif resolved_target.is_file():
                    shutil.copy2(resolved_target, dest_entry)
            elif entry.is_dir():
                resolved_dir = entry.resolve()
                if resolved_dir in active_ancestors:
                    continue
                _copy_subtree(
                    entry,
                    dest_entry,
                    active_ancestors | {resolved_dir},
                )
            elif entry.is_file():
                shutil.copy2(entry, dest_entry)

    _copy_subtree(boundary_root, dest_root, frozenset({boundary_root}))


def merge_and_link_shared_subdir(profile_subdir: Path, canonical_dir: Path) -> None:
    """Rescue any real `profile_subdir` contents into `canonical_dir` and bind a shared directory link."""
    canonical_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    resolved_canonical = canonical_dir.resolve()
    if is_link_or_junction(profile_subdir):
        with suppress(OSError):
            if profile_subdir.resolve() == resolved_canonical:
                return
    elif profile_subdir.is_dir():
        _merge_directory_contents(profile_subdir, resolved_canonical)
        remove_directory_tree(profile_subdir, ignore_errors=True)
    elif profile_subdir.exists():
        profile_subdir.unlink(missing_ok=True)
    link_directory(profile_subdir, resolved_canonical, replace_stale=True)


def _sync_staged_file(source_file: Path, destination_file: Path) -> None:
    """Atomically mirror raw bytes from `source_file` to `destination_file` and sync POSIX `+x`."""
    payload = _retry_windows_sharing(source_file.read_bytes)
    desired_mode: int | None = None
    if os.name != "nt":
        source_executable = bool(stat.S_IMODE(source_file.stat().st_mode) & 0o111)
        desired_mode = 0o700 if source_executable else 0o600
    dest_matches = False
    if destination_file.is_file():
        with suppress(FileNotFoundError):
            dest_matches = _retry_windows_sharing(destination_file.read_bytes) == payload
    if not dest_matches:
        write_private_bytes(destination_file, payload, mode=desired_mode)
    elif desired_mode is not None:
        dest_mode = stat.S_IMODE(destination_file.stat().st_mode)
        target_mode = (dest_mode | stat.S_IXUSR) if (desired_mode & 0o111) else (dest_mode & ~0o111)
        if target_mode != dest_mode:
            destination_file.chmod(target_mode)


def stage_runtime_asset(source: Path, namespace: str) -> Path:
    """Mirror helper script or plugin `source` under `user_state_dir()/runtime-assets/<namespace>/`.

    Called by `agent_runtimes` when building pane/hook commands so detached subprocesses on macOS
    never traverse TCC-protected editable checkouts (`~/Desktop`, `~/Documents`, `~/Downloads`)
    while still picking up live local edits automatically. Falls back to an already-staged copy
    or `source` itself when staging is unavailable.
    """
    target: Path | None = None
    try:
        # Break import cycle with forersi.config.
        from forersi.config import user_state_dir

        target = user_state_dir() / "runtime-assets" / namespace / source.name
        if source.is_dir():
            lock_path = target.parent / f".{target.name}.lock"
            with exclusive_file_lock(lock_path):
                expected_files: set[Path] = set()
                for child in source.rglob("*"):
                    if (
                        "__pycache__" in child.parts
                        or child.name.endswith((".pyc", ".pyo"))
                        or not child.is_file()
                    ):
                        continue
                    dest = target / child.relative_to(source)
                    expected_files.add(dest.resolve())
                    _sync_staged_file(child, dest)
                if target.is_dir():
                    for existing in sorted(target.rglob("*"), reverse=True):
                        if existing.is_file() and existing.resolve() not in expected_files:
                            existing.unlink(missing_ok=True)
                        elif existing.is_dir():
                            with suppress(OSError):
                                existing.rmdir()
            return target.resolve()

        _sync_staged_file(source, target)
        return target.resolve()
    except (ImportError, OSError):
        if target is not None and target.exists():
            return target.resolve()
        return source


def remove_directory_tree(path: Path, *, ignore_errors: bool = False) -> None:
    """Recursively remove `path`, clearing read-only file bits (such as Windows `.git/objects`).

    Called by `WorkflowRunner.delete_workflow_session`, `reclaim_retired_workspaces`, and
    `workspace_provisioning` so read-only Git packfiles on Windows never trigger `PermissionError`
    or survive best-effort `rmtree` passes. Missing `path` is treated as a no-op; top-level
    symlinks or Windows junctions are unlinked cleanly without descending into or chmodding targets.
    """
    if is_link_or_junction(path):

        def _unlink_top_link() -> None:
            if os.name == "nt" and not path.is_symlink():
                os.rmdir(path)
            else:
                try:
                    path.unlink(missing_ok=True)
                except OSError:
                    if os.name != "nt":
                        raise
                    os.rmdir(path)

        try:
            _unlink_top_link()
        except FileNotFoundError:
            return
        except PermissionError:
            with suppress(OSError):
                os.chmod(path.parent, stat.S_IRWXU)
            try:
                _unlink_top_link()
            except FileNotFoundError:
                return
            except OSError:
                if not ignore_errors:
                    raise
        except OSError:
            if not ignore_errors:
                raise
        return

    def _has_nfs_silly_rename(target_path: str) -> bool:
        if os.path.basename(target_path).startswith(".nfs"):
            return True
        if os.path.isdir(target_path):
            with suppress(OSError):
                return any(entry.name.startswith(".nfs") for entry in os.scandir(target_path))
        return False

    def _is_pure_nfs_silly_rename(target_path: str) -> bool:
        if os.path.basename(target_path).startswith(".nfs"):
            return True
        if os.path.isdir(target_path):
            with suppress(OSError):
                entries = os.listdir(target_path)
                return bool(entries) and all(entry.startswith(".nfs") for entry in entries)
        return False

    def handle_remove_error(
        func: Callable[[str], object],
        failed_path: str,
        exc: BaseException,
    ) -> None:
        sharing_delays = iter(WINDOWS_REPLACE_RETRY_DELAYS_SECONDS)
        nfs_delays = iter(POSIX_NFS_REMOVE_RETRY_DELAYS_SECONDS)
        current: BaseException = exc
        cleared_readonly = False
        while True:
            if isinstance(current, FileNotFoundError):
                return
            if (
                os.name != "nt"
                and isinstance(current, OSError)
                and current.errno in (errno.EBUSY, errno.ENOTEMPTY)
                and _has_nfs_silly_rename(failed_path)
            ):
                delay = next(nfs_delays, None)
                if delay is None:
                    if _is_pure_nfs_silly_rename(failed_path):
                        # Transient NFS silly-rename file held open by a peer process; tolerate cleanly.
                        return
                    break
                time.sleep(delay)
                try:
                    func(failed_path)
                    return
                except FileNotFoundError:
                    return
                except OSError as retry_exc:
                    current = retry_exc
                    continue
            if isinstance(current, PermissionError):
                winerror = getattr(current, "winerror", None)
                is_transient_nt_lock = (
                    os.name == "nt"
                    and func in (os.unlink, os.rmdir, os.scandir)
                    and winerror in WINDOWS_TRANSIENT_REPLACE_WINERRORS
                )
                if winerror == 32 and is_transient_nt_lock:
                    delay = next(sharing_delays, None)
                    if delay is None:
                        break
                    time.sleep(delay)
                elif not cleared_readonly:
                    parent = os.path.dirname(failed_path)
                    if parent:
                        with suppress(OSError):
                            os.chmod(parent, stat.S_IRWXU)
                    if not os.path.islink(failed_path) and not is_link_or_junction(
                        Path(failed_path)
                    ):
                        with suppress(OSError):
                            mode = (
                                stat.S_IRWXU
                                if os.path.isdir(failed_path)
                                else stat.S_IWRITE | stat.S_IREAD
                            )
                            os.chmod(failed_path, mode)
                    cleared_readonly = True
                elif is_transient_nt_lock:
                    delay = next(sharing_delays, None)
                    if delay is None:
                        break
                    time.sleep(delay)
                else:
                    break
                try:
                    func(failed_path)
                    return
                except FileNotFoundError:
                    return
                except OSError as retry_exc:
                    current = retry_exc
                    continue
            break
        if ignore_errors:
            return
        raise current

    try:
        shutil.rmtree(path, onexc=handle_remove_error)
    except FileNotFoundError:
        return
    except OSError:
        if not ignore_errors:
            raise


@dataclass(slots=True)
class _ProcessFileLockEntry:
    owner_gate: threading.Semaphore = field(default_factory=lambda: threading.Semaphore(1))
    state_lock: threading.Lock = field(default_factory=threading.Lock)
    sync_owner_thread: int | None = None
    users: int = 0
    depth: int = 0
    handle: BinaryIO | None = None


_PROCESS_LOCKS_GUARD = threading.Lock()
_PROCESS_FILE_LOCKS: dict[Path, _ProcessFileLockEntry] = {}


def open_lock_file_handle(canonical: Path) -> BinaryIO:
    """Open `canonical` read-write without append-mode offset drift on Windows `msvcrt.locking`."""
    flags = os.O_RDWR | os.O_CREAT
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY
    fd = os.open(str(canonical), flags, 0o600)
    try:
        return os.fdopen(fd, "r+b", buffering=0)
    except BaseException:
        with suppress(OSError):
            os.close(fd)
        raise


@contextmanager
def exclusive_file_lock(
    lock_path: Path,
    *,
    timeout_seconds: float = 15.0,
    dir_mode: int = 0o700,
) -> Generator[None]:
    """Acquire a thread-reentrant and cross-process exclusive OS lock on `lock_path`.

    Serializes both multi-threaded callers inside the current Python process (via a per-path
    gate supporting deadlock-free same-thread re-entry, shared with `async_exclusive_file_lock`)
    and separate OS processes (via `try_lock_file_nonblocking` / `unlock_file`) within a bounded
    monotonic `timeout_seconds`.
    """
    lock_path.parent.mkdir(mode=dir_mode, parents=True, exist_ok=True)
    canonical = lock_path.resolve()
    current_thread = threading.get_ident()
    with _PROCESS_LOCKS_GUARD:
        entry = _PROCESS_FILE_LOCKS.get(canonical)
        if entry is None:
            entry = _ProcessFileLockEntry()
            _PROCESS_FILE_LOCKS[canonical] = entry
        entry.users += 1
    acquired_gate = False
    try:
        deadline = time.monotonic() + max(0.05, float(timeout_seconds))
        with entry.state_lock:
            reentrant = entry.sync_owner_thread == current_thread
        if not reentrant:
            remaining = max(0.05, deadline - time.monotonic())
            if not entry.owner_gate.acquire(timeout=remaining):
                raise TimeoutError(f"Timed out waiting for in-process lock on {canonical}")
            acquired_gate = True
            with entry.state_lock:
                entry.sync_owner_thread = current_thread
        if entry.depth == 0:
            handle = open_lock_file_handle(canonical)
            locked = False
            try:
                backoff = 0.02
                while not (locked := try_lock_file_nonblocking(handle)):
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"Timed out waiting for file lock on {canonical}")
                    time.sleep(backoff)
                    backoff = min(0.25, backoff * 1.5)
            except BaseException:
                if locked:
                    unlock_file(handle)
                handle.close()
                raise
            entry.handle = handle
        entry.depth += 1
        try:
            yield
        finally:
            entry.depth -= 1
            if entry.depth == 0:
                active_handle = entry.handle
                entry.handle = None
                if active_handle is not None:
                    try:
                        unlock_file(active_handle)
                    finally:
                        active_handle.close()
    finally:
        if acquired_gate:
            with entry.state_lock:
                entry.sync_owner_thread = None
            entry.owner_gate.release()
        with _PROCESS_LOCKS_GUARD:
            entry.users -= 1
            if entry.users == 0 and _PROCESS_FILE_LOCKS.get(canonical) is entry:
                del _PROCESS_FILE_LOCKS[canonical]


@asynccontextmanager
async def async_exclusive_file_lock(
    lock_path: Path,
    *,
    timeout_seconds: float = 15.0,
    dir_mode: int = 0o700,
    cancel_event: asyncio.Event | None = None,
) -> AsyncGenerator[None]:
    """Acquire an exclusive OS and cross-task lock on `lock_path` off the asyncio event loop.

    Shares the per-path `_PROCESS_FILE_LOCKS` gate with `exclusive_file_lock` so concurrent
    coroutines and worker threads serialize cleanly while offloading blocking gate waits, file
    opens, and OS `flock`/`msvcrt.locking` calls via shielded `asyncio.to_thread` tasks and
    yielding with `await asyncio.sleep(...)` on lock contention.
    """
    deadline = time.monotonic() + max(0.05, float(timeout_seconds))

    def _prepare_lock_path() -> Path:
        lock_path.parent.mkdir(mode=dir_mode, parents=True, exist_ok=True)
        return lock_path.resolve()

    canonical = await asyncio.to_thread(_prepare_lock_path)
    with _PROCESS_LOCKS_GUARD:
        entry = _PROCESS_FILE_LOCKS.get(canonical)
        if entry is None:
            entry = _ProcessFileLockEntry()
            _PROCESS_FILE_LOCKS[canonical] = entry
        entry.users += 1

    acquired_gate = False
    handle: BinaryIO | None = None
    locked = False
    try:
        cancel_flag = threading.Event()

        def _acquire_gate() -> bool:
            while not cancel_flag.is_set() and (cancel_event is None or not cancel_event.is_set()):
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    return False
                if entry.owner_gate.acquire(timeout=min(0.05, remaining)):
                    if cancel_flag.is_set() or (cancel_event is not None and cancel_event.is_set()):
                        entry.owner_gate.release()
                        return False
                    return True
            return False

        gate_task = asyncio.create_task(asyncio.to_thread(_acquire_gate))
        try:
            acquired_gate = await asyncio.shield(gate_task)
        except asyncio.CancelledError:
            cancel_flag.set()
            while not gate_task.done():
                with suppress(asyncio.CancelledError):
                    await asyncio.shield(gate_task)
            if not gate_task.cancelled() and gate_task.exception() is None and gate_task.result():
                entry.owner_gate.release()
            raise
        if not acquired_gate:
            raise TimeoutError(f"Timed out waiting for in-process lock on {canonical}")

        if cancel_event is not None and cancel_event.is_set():
            raise TimeoutError(f"Cancelled waiting for file lock on {canonical}")

        open_task = asyncio.create_task(asyncio.to_thread(open_lock_file_handle, canonical))
        try:
            handle = await asyncio.shield(open_task)
        except asyncio.CancelledError:
            while not open_task.done():
                with suppress(asyncio.CancelledError):
                    await asyncio.shield(open_task)
            if not open_task.cancelled() and open_task.exception() is None:
                handle = open_task.result()
            raise

        backoff = 0.02
        while True:
            if cancel_event is not None and cancel_event.is_set():
                raise TimeoutError(f"Cancelled waiting for file lock on {canonical}")
            lock_task = asyncio.create_task(asyncio.to_thread(try_lock_file_nonblocking, handle))
            try:
                locked = await asyncio.shield(lock_task)
            except asyncio.CancelledError:
                while not lock_task.done():
                    with suppress(asyncio.CancelledError):
                        await asyncio.shield(lock_task)
                if not lock_task.cancelled() and lock_task.exception() is None:
                    locked = lock_task.result()
                raise
            if locked:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                raise TimeoutError(f"Timed out waiting for file lock on {canonical}")
            if cancel_event is not None:
                with suppress(TimeoutError):
                    await asyncio.wait_for(cancel_event.wait(), timeout=min(backoff, remaining))
                if cancel_event.is_set():
                    raise TimeoutError(f"Cancelled waiting for file lock on {canonical}")
            else:
                await asyncio.sleep(min(backoff, remaining))
            backoff = min(0.25, backoff * 1.5)
        yield
    finally:
        try:
            if handle is not None:
                active_handle = handle
                was_locked = locked
                handle = None
                locked = False

                def _release_handle() -> None:
                    try:
                        if was_locked:
                            unlock_file(active_handle)
                    finally:
                        active_handle.close()

                release_task = asyncio.create_task(asyncio.to_thread(_release_handle))
                cancelled = False
                while not release_task.done():
                    try:
                        await asyncio.shield(release_task)
                    except asyncio.CancelledError:
                        cancelled = True
                if cancelled:
                    raise asyncio.CancelledError
        finally:
            if acquired_gate:
                entry.owner_gate.release()
            with _PROCESS_LOCKS_GUARD:
                entry.users -= 1
                if entry.users == 0 and _PROCESS_FILE_LOCKS.get(canonical) is entry:
                    del _PROCESS_FILE_LOCKS[canonical]


def try_lock_file_nonblocking(handle: BinaryIO) -> bool:
    """Attempt a non-blocking exclusive OS lock on `handle`, returning `False` when contended."""
    try:
        fd = handle.fileno()
        if os.name == "nt":
            import msvcrt

            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)  # type: ignore[attr-defined]
        else:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError as error:
        if error.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
            return False
        if os.name == "nt" and getattr(error, "winerror", None) == 33:
            return False
        raise


def unlock_file(handle: BinaryIO) -> None:
    """Release an exclusive OS lock previously acquired by `try_lock_file_nonblocking`."""
    with suppress(OSError):
        fd = handle.fileno()
        if os.name == "nt":
            import msvcrt

            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)  # type: ignore[attr-defined]
        else:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_UN)
