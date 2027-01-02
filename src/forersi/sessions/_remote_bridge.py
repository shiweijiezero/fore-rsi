# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Thin pure-stdlib SSH remote bridge streaming managed session deltas and explicit `req_id` controls."""

from __future__ import annotations

import base64
import binascii
import ctypes
import errno
import hashlib
import importlib.metadata
import json
import math
import os
import queue
import re
import shlex
import shutil
import sqlite3
import stat
import subprocess
import sys
import sysconfig
import tempfile
import threading
import time
import uuid
import zlib
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing, suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from forersi.config import Config, WorkflowConfig, user_state_dir
from forersi.sessions.location import (
    SESSION_LOCK_TIMEOUT_SECONDS,
    discover_managed_inner_session_dirs,
    is_inside,
    is_relocated_session_directory,
    live_foreign_host_heartbeat,
    read_only_sqlite_uri,
    resolve_session_path,
    win_long_path,
)
from forersi.utils.host_resources import sample_host_resources
from forersi.utils.paths import (
    exclusive_file_lock,
    read_json_object,
    safe_expanduser,
    write_private_bytes,
)

__all__ = [
    "HEARTBEAT_INTERVAL_SECONDS",
    "INNER_MIRROR_PREFIX",
    "PROTOCOL_VERSION",
    "REMOTE_CONTROLS_FILENAME",
    "REMOTE_CONTROLS_LOCK_FILENAME",
    "REMOTE_HOST_RESOURCES_RELATIVE_PATH",
    "REMOTE_OPERATOR_PAUSE_RELATIVE_PATH",
    "REMOTE_PROTOCOL_PREFIX",
    "bridge_bundle_filename",
    "bridge_package_version",
    "cli_main",
    "consume_remote_control",
    "enqueue_remote_control",
    "read_remote_controls",
    "resolve_workflow_record_python",
    "run_remote_bridge",
    "sample_host_resources",
]

PROTOCOL_VERSION = 2
REMOTE_PROTOCOL_PREFIX = "FORERSI_SYNC:"
INNER_MIRROR_PREFIX = "@inner/"
REMOTE_CONTROLS_FILENAME = ".remote-controls.jsonl"
REMOTE_CONTROLS_LOCK_FILENAME = ".remote-controls.jsonl.lock"
REMOTE_HOST_RESOURCES_RELATIVE_PATH = "runtime/remote_host_resources.json"
REMOTE_OPERATOR_PAUSE_RELATIVE_PATH = ".operator-pause.json"
HOST_RESOURCES_POLL_INTERVAL_SECONDS = 5.0
ACCOUNT_SNAPSHOT_INTERVAL_SECONDS = 30.0
SQLITE_SYNC_DEBOUNCE_SECONDS = 3.0
SQLITE_SYNC_MAX_INTERVAL_SECONDS = 15.0
WORKFLOW_LOG_TAIL_BYTE_CAP = 131_072
APPEND_STREAM_CHUNK_BYTES = 524_288
MAX_SYNCED_FILE_BYTES = 2_097_152
MAX_DELTA_FRAME_ENCODED_BYTES = 1_048_576
HEARTBEAT_INTERVAL_SECONDS = 15.0
MAIN_LOOP_STALL_THRESHOLD_SECONDS = 30.0
_MAX_ACKED_REQ_IDS = 512

_SUBPROCESS_FLAGS = getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0
_CACHED_FORERSI_PYTHON: str | None = None
_ACCOUNT_SNAPSHOT_LOCK = threading.Lock()
_EMIT_FRAME_LOCK = threading.Lock()

_STATE_CODES: dict[str, int] = {
    "running": 1,
    "stopped": 2,
    "completed": 3,
    "failed": 4,
    "interrupted": 5,
}
_ALLOWED_DOT_DIRS = frozenset({".system_generated"})
_EXCLUDED_DIRS = frozenset(
    {
        "workspaces",
        "artifacts",
        "report_assets",
        ".chart_cache",
        "scratch",
        "browser_sandbox",
        "staging",
        "git_lineage",
        "ephemeral_subagents",
        "tool_outputs",
        "homes",
        "key-slots",
        "__pycache__",
        ".git",
        ".pytest_cache",
        ".ruff_cache",
        ".mypy_cache",
    }
)
_EXCLUDED_RUNTIME_DIRS = frozenset(
    {"cache", "infra", "profiling", "repo.git", "research", "registers", "skills"}
)
_EXCLUDED_WORKFLOW_SUBDIRS = frozenset({"heritage", "briefings"})
_EXCLUDED_FILES = frozenset(
    {
        ".account-control.jsonl",
        ".client-ssh-error",
        ".host-location.json",
        ".operator-pause.json",
        REMOTE_CONTROLS_FILENAME,
        REMOTE_CONTROLS_LOCK_FILENAME,
        ".ssh-acked-cmd-ids.json",
        ".ssh-acked-req-ids.json",
        ".viewer.lock",
        ".workflow-switch",
        "account_profiles.json",
        "api_key",
        "api_keys.json",
        "auth.json",
        "remote_host_resources.json",
        "transcript_full.jsonl",
    }
)
_EXCLUDED_SUFFIXES = (
    ".lock",
    ".mcp-url",
    ".sock",
    ".pid",
    ".pyc",
    ".pyo",
    ".sqlite3-wal",
    ".sqlite3-shm",
    ".sqlite3-journal",
    ".tmp",
)

_WIN_K32: Any = None
if os.name == "nt":
    from ctypes import wintypes

    class _FILETIME(ctypes.Structure):
        _fields_ = [("dwLowDateTime", wintypes.DWORD), ("dwHighDateTime", wintypes.DWORD)]

    _WIN_K32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _WIN_K32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    _WIN_K32.OpenProcess.restype = wintypes.HANDLE
    _WIN_K32.GetExitCodeProcess.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
    _WIN_K32.GetExitCodeProcess.restype = wintypes.BOOL
    _WIN_K32.GetProcessTimes.argtypes = (
        wintypes.HANDLE,
        ctypes.POINTER(_FILETIME),
        ctypes.POINTER(_FILETIME),
        ctypes.POINTER(_FILETIME),
        ctypes.POINTER(_FILETIME),
    )
    _WIN_K32.GetProcessTimes.restype = wintypes.BOOL
    _WIN_K32.CloseHandle.argtypes = (wintypes.HANDLE,)
    _WIN_K32.CloseHandle.restype = wintypes.BOOL


# ------------------------------------------------------------------
# Explicit `.remote-controls.jsonl` structured control queue helpers
# ------------------------------------------------------------------


def _remote_controls_paths(session_directory: Path) -> tuple[Path, Path]:
    runtime_dir = session_directory / WorkflowConfig.RUNTIME_DIR_NAME
    return (
        win_long_path(runtime_dir / REMOTE_CONTROLS_FILENAME),
        win_long_path(runtime_dir / REMOTE_CONTROLS_LOCK_FILENAME),
    )


def enqueue_remote_control(
    session_directory: Path,
    *,
    kind: str,
    payload: Mapping[str, object] | None = None,
    req_id: str | None = None,
) -> str:
    """Append one explicit structured control record to `<session>/runtime/.remote-controls.jsonl`."""
    clean_kind = kind.strip()
    if not clean_kind:
        raise ValueError("Remote control kind must not be empty.")
    resolved_req_id = (req_id or "").strip() or uuid.uuid4().hex
    record = {
        "req_id": resolved_req_id,
        "kind": clean_kind,
        "payload": dict(payload) if payload is not None else {},
    }
    line = json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n"
    outbox, lock_path = _remote_controls_paths(session_directory)
    with exclusive_file_lock(lock_path, timeout_seconds=SESSION_LOCK_TIMEOUT_SECONDS):
        outbox.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with outbox.open("a", encoding="utf-8") as handle:
            handle.write(line)
    return resolved_req_id


def read_remote_controls(session_directory: Path) -> list[dict[str, object]]:
    """Read pending structured control records from `<session>/runtime/.remote-controls.jsonl`."""
    outbox, lock_path = _remote_controls_paths(session_directory)
    if not outbox.is_file():
        return []
    entries: list[dict[str, object]] = []
    with (
        suppress(OSError, TimeoutError),
        exclusive_file_lock(lock_path, timeout_seconds=SESSION_LOCK_TIMEOUT_SECONDS),
    ):
        if not outbox.is_file():
            return []
        for raw_line in outbox.read_text(encoding="utf-8", errors="replace").splitlines():
            cleaned = raw_line.strip()
            if not cleaned:
                continue
            with suppress(json.JSONDecodeError):
                parsed = json.loads(cleaned)
                if (
                    isinstance(parsed, dict)
                    and isinstance(parsed.get("req_id"), str)
                    and parsed["req_id"].strip()
                    and isinstance(parsed.get("kind"), str)
                    and parsed["kind"].strip()
                ):
                    raw_payload = parsed.get("payload")
                    entries.append(
                        {
                            "req_id": parsed["req_id"].strip(),
                            "kind": parsed["kind"].strip(),
                            "payload": dict(raw_payload)
                            if isinstance(raw_payload, Mapping)
                            else {},
                        }
                    )
    return entries


def consume_remote_control(session_directory: Path, req_id: str) -> bool:
    """Remove the acknowledged `req_id` entry from `<session>/runtime/.remote-controls.jsonl`."""
    target_id = req_id.strip()
    if not target_id:
        return False
    outbox, lock_path = _remote_controls_paths(session_directory)
    if not outbox.is_file():
        return False
    removed = False
    with (
        suppress(OSError, TimeoutError),
        exclusive_file_lock(lock_path, timeout_seconds=SESSION_LOCK_TIMEOUT_SECONDS),
    ):
        if not outbox.is_file():
            return False
        remaining: list[str] = []
        for raw_line in outbox.read_text(encoding="utf-8", errors="replace").splitlines():
            cleaned = raw_line.strip()
            if not cleaned:
                continue
            matched = False
            with suppress(json.JSONDecodeError):
                parsed = json.loads(cleaned)
                if (
                    isinstance(parsed, dict)
                    and str(parsed.get("req_id") or "").strip() == target_id
                ):
                    matched = True
            if matched and not removed:
                removed = True
                continue
            remaining.append(cleaned)
        if removed:
            if remaining:
                write_private_bytes(outbox, ("\n".join(remaining) + "\n").encode("utf-8"))
            else:
                outbox.unlink(missing_ok=True)
    return removed


# ------------------------------------------------------------------
# Bridge versioning, CLI entry point, and main streaming loop
# ------------------------------------------------------------------


def bridge_package_version() -> str:
    """Return the active ForeRSI package version across editable installs, wheels, and cached zips."""
    with suppress(ImportError, AttributeError):
        from forersi import _bridge_version  # type: ignore[attr-defined]

        ver = getattr(_bridge_version, "VERSION", "")
        if isinstance(ver, str) and ver.strip():
            return ver.strip()
    with suppress(importlib.metadata.PackageNotFoundError, OSError):
        return importlib.metadata.version("forersi")
    return "0.0.0"


def bridge_bundle_filename(
    *, version: str | None = None, protocol_version: int = PROTOCOL_VERSION
) -> str:
    """Return the human-readable versioned bundle archive name (`forersi-<ver>-p<proto>.zip`)."""
    resolved = version if version is not None else bridge_package_version()
    safe_ver = re.sub(r"[^A-Za-z0-9._-]+", "-", resolved.strip()).strip("-") or "0"
    return f"forersi-{safe_ver}-p{int(protocol_version)}.zip"


def cli_main(argv: Sequence[str] | None = None) -> None:
    """Entry point for `forersi _remote-bridge <config_b64>` and `python -m forersi.sessions._remote_bridge`."""
    args = list(argv) if argv is not None else sys.argv[1:]
    if not args:
        raise SystemExit("Usage: forersi _remote-bridge <base64_json_payload>")
    run_remote_bridge(args[0])


def run_remote_bridge(encoded_argument: str | None = None) -> None:
    """Decode startup payload and serve `list`, one-shot control, or continuous delta streaming."""
    req = json.loads(
        base64.b64decode(encoded_argument if encoded_argument is not None else sys.argv[1]).decode(
            "utf-8"
        )
    )
    mode = str(req["mode"])
    explicit_out = str(req["output_dir"]) if isinstance(req.get("output_dir"), str) else None

    if mode == "list":
        _emit_frame(
            {
                "type": "list",
                "protocol_version": PROTOCOL_VERSION,
                "rows": _list_remote_sessions_table(explicit_out),
            }
        )
        return

    session_name = str(req["session"])
    session_dir = _resolve_remote_session_directory(session_name, explicit_out)

    if mode in ("stop", "resume_detach"):
        subcmd = ("stop",) if mode == "stop" else ("resume", "--detach")
        try:
            done = _run_subprocess(
                _build_cli_cmd(*subcmd, session_name=session_name, session_directory=session_dir),
                timeout=120.0,
            )
            _emit_frame(
                {
                    "type": "control_result",
                    "returncode": done.returncode,
                    "stdout": done.stdout,
                    "stderr": done.stderr,
                }
            )
        except subprocess.TimeoutExpired as error:
            _emit_frame(
                {
                    "type": "control_result",
                    "returncode": 124,
                    "stdout": error.stdout if isinstance(error.stdout, str) else "",
                    "stderr": f"Remote {mode} timed out after 120s.",
                }
            )
        return

    record_file = session_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
    if not record_file.is_file():
        _emit_frame(
            {
                "type": "error",
                "message": f"Session {session_name!r} does not exist on remote host ({session_dir}).",
            }
        )
        return

    if mode == "resume_and_stream":
        _, eff_state = _reconcile_record(
            read_json_object(record_file) or {}, session_directory=session_dir
        )
        if eff_state != "running":
            try:
                done = _run_subprocess(
                    _build_cli_cmd(
                        "resume",
                        "--detach",
                        session_name=session_name,
                        session_directory=session_dir,
                    ),
                    timeout=120.0,
                )
            except subprocess.TimeoutExpired:
                _emit_frame({"type": "error", "message": "Remote resume timed out after 120s."})
                return
            if done.returncode != 0:
                _emit_frame(
                    {
                        "type": "error",
                        "message": (done.stderr or done.stdout or "Remote resume failed.").strip(),
                    }
                )
                return

    stop_event = threading.Event()
    wake_delta = threading.Event()
    cmd_queue: queue.Queue[dict[str, object] | None] = queue.Queue()
    last_main_loop_tick = [time.monotonic()]
    failed_revision_scopes: set[str] = set()

    def _read_stdin() -> None:
        with suppress(OSError, ValueError):
            for raw_line in sys.stdin.buffer:
                decoded = raw_line.decode("utf-8", errors="replace").strip()
                if not decoded:
                    continue
                with suppress(json.JSONDecodeError):
                    msg = json.loads(decoded)
                    if isinstance(msg, dict):
                        kind_str = str(msg.get("kind") or msg.get("cmd") or "")
                        if kind_str == "quit":
                            break
                        cmd_queue.put(msg)
        stop_event.set()
        cmd_queue.put(None)
        wake_delta.set()

    def _control_worker() -> None:
        acked_req_ids_cache: set[str] = set()
        while (msg := cmd_queue.get()) is not None:
            kind = str(msg.get("kind") or msg.get("cmd") or "").strip()
            raw_req_id = msg.get("req_id") or msg.get("cmd_id")
            req_id = (
                raw_req_id.strip() if isinstance(raw_req_id, str) and raw_req_id.strip() else ""
            )
            scope = str(msg.get("subworkflow") or "")
            raw_payload = msg.get("payload")
            payload: Mapping[str, object] = raw_payload if isinstance(raw_payload, Mapping) else msg
            cmd_err: str | None = None
            deduplicated = False
            try:
                if req_id and _is_acked_req_id(session_dir, req_id, acked_req_ids_cache):
                    deduplicated = True
                else:
                    if kind == "resume_request" and scope in failed_revision_scopes:
                        failed_revision_scopes.discard(scope)
                        raise RuntimeError(
                            "Halted resume_request because preceding push_task_revision failed."
                        )
                    _handle_control_command(kind, payload, scope, session_dir, session_name)
                    if kind == "push_task_revision":
                        failed_revision_scopes.discard(scope)
                    if req_id:
                        _record_acked_req_id(session_dir, req_id, acked_req_ids_cache)
            except Exception as error:
                cmd_err = str(error) or f"Remote {kind} failed."
                if kind == "push_task_revision":
                    failed_revision_scopes.add(scope)
            ack: dict[str, object] = {"type": "ack", "kind": kind, "cmd": kind}
            if req_id:
                ack["req_id"] = req_id
                ack["cmd_id"] = req_id
            if deduplicated:
                ack["deduplicated"] = True
            if cmd_err is not None:
                ack["error"] = cmd_err
            _emit_frame(ack)
            wake_delta.set()

    def _keepalive_loop() -> None:
        while not stop_event.wait(HEARTBEAT_INTERVAL_SECONDS):
            if time.monotonic() - last_main_loop_tick[0] < MAIN_LOOP_STALL_THRESHOLD_SECONDS:
                with suppress(OSError, ValueError):
                    _emit_frame({"type": "keepalive"})

    for target in (_read_stdin, _control_worker, _keepalive_loop):
        threading.Thread(target=target, daemon=True).start()

    known_sigs: dict[str, tuple[int, ...]] = {}
    streamed_offsets: dict[str, tuple[int, int, int, int, int]] = {}
    sqlite_state: dict[str, tuple[tuple[int, ...] | None, float, int]] = {}
    sqlite_conns: dict[str, tuple[tuple[int, int], sqlite3.Connection]] = {}
    last_workflow_states: dict[str, str] = {}

    def _touch_heartbeat() -> None:
        last_main_loop_tick[0] = time.monotonic()

    _refresh_account_pools_snapshot(session_dir, background=False)
    last_acct_at = last_host_at = time.monotonic()
    host_res_bytes = _serialize_host_resources(session_dir)

    try:
        _stream_session_delta(
            session_dir,
            known_sigs,
            streamed_offsets,
            host_res_bytes,
            sqlite_state=sqlite_state,
            sqlite_conns=sqlite_conns,
            last_workflow_states=last_workflow_states,
            touch_heartbeat=_touch_heartbeat,
            initial=True,
        )
        _touch_heartbeat()

        while not stop_event.is_set():
            wake_delta.wait(timeout=0.5)
            wake_delta.clear()
            if stop_event.is_set():
                break
            now = time.monotonic()
            _touch_heartbeat()
            if now - last_host_at >= HOST_RESOURCES_POLL_INTERVAL_SECONDS:
                host_res_bytes = _serialize_host_resources(session_dir)
                last_host_at = now
            if now - last_acct_at >= ACCOUNT_SNAPSHOT_INTERVAL_SECONDS:
                _refresh_account_pools_snapshot(session_dir, background=True)
                last_acct_at = now
            _stream_session_delta(
                session_dir,
                known_sigs,
                streamed_offsets,
                host_res_bytes,
                sqlite_state=sqlite_state,
                sqlite_conns=sqlite_conns,
                last_workflow_states=last_workflow_states,
                touch_heartbeat=_touch_heartbeat,
                initial=False,
            )
    finally:
        for _, conn in sqlite_conns.values():
            with suppress(sqlite3.Error, OSError):
                conn.close()
        sqlite_conns.clear()


def resolve_workflow_record_python(record: Mapping[str, object], *, session_directory: Path) -> str:
    """Resolve the remote Python executable owning `record` without dereferencing venv symlinks."""
    if isinstance(raw_py := record.get("python_executable"), str) and raw_py.strip():
        with suppress(OSError):
            if Path(raw_py.strip()).is_file():
                return raw_py.strip()
    pid = record.get("pid")
    if os.name != "nt" and isinstance(pid, int) and not isinstance(pid, bool) and pid > 0:
        with suppress(OSError):
            arg0 = (
                Path(f"/proc/{pid}/cmdline")
                .read_bytes()
                .split(b"\x00", 1)[0]
                .decode("utf-8", errors="ignore")
                .strip()
            )
            if arg0 and Path(arg0).is_file() and "python" in Path(arg0).name.lower():
                return arg0
    bin_sub = Path("Scripts") if os.name == "nt" else Path("bin")
    py_name, cli_name = ("python.exe", "forersi.exe") if os.name == "nt" else ("python", "forersi")
    raw_wd = record.get("working_directory")
    resolved_wd = (
        resolve_session_path(session_directory, raw_wd)
        if isinstance(raw_wd, str) and raw_wd.strip()
        else None
    )
    for root in (
        *([resolved_wd] if resolved_wd is not None else []),
        session_directory.parent.parent,
    ):
        with suppress(OSError):
            vbin = root / ".venv" / bin_sub
            if (vbin / py_name).is_file() and (vbin / cli_name).is_file():
                return str(vbin / py_name)
    return _discover_forersi_python()


# ------------------------------------------------------------------
# Control handlers (serialized in `_control_worker`)
# ------------------------------------------------------------------


def _decode_base64_field(raw: object, *, field_name: str) -> bytes:
    if not isinstance(raw, str):
        raise ValueError(f"Expected base64 string for {field_name}.")
    try:
        return base64.b64decode(raw, validate=True)
    except (binascii.Error, ValueError) as error:
        raise ValueError(f"Invalid base64 payload for {field_name}.") from error


def _run_subprocess(argv: Sequence[str], *, timeout: float) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        list(argv),
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        check=False,
        creationflags=_SUBPROCESS_FLAGS,
    )


def _spawn_checked_background(
    argv: Sequence[str],
    *,
    cmd_name: str,
    start_new_session: bool = False,
    timeout_seconds: float = 120.0,
) -> None:
    proc = subprocess.Popen(
        list(argv),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        start_new_session=(start_new_session and os.name != "nt"),
        creationflags=_SUBPROCESS_FLAGS,
    )

    def _reap_and_report() -> None:
        try:
            stdout, stderr = proc.communicate(timeout=timeout_seconds)
        except subprocess.TimeoutExpired:
            with suppress(OSError):
                proc.kill()
            with suppress(OSError, subprocess.SubprocessError):
                proc.communicate(timeout=5.0)
            with suppress(OSError, ValueError):
                _emit_frame(
                    {
                        "type": "error",
                        "cmd": cmd_name,
                        "message": f"Remote {cmd_name} timed out after {timeout_seconds:.0f}s.",
                    }
                )
            return
        except (OSError, subprocess.SubprocessError) as error:
            with suppress(OSError, ValueError):
                _emit_frame(
                    {
                        "type": "error",
                        "cmd": cmd_name,
                        "message": str(error) or f"Remote {cmd_name} failed.",
                    }
                )
            return
        if proc.returncode != 0:
            detail = (stderr or stdout or "").strip()
            with suppress(OSError, ValueError):
                _emit_frame(
                    {
                        "type": "error",
                        "cmd": cmd_name,
                        "message": detail
                        or f"Remote {cmd_name} failed (exit status {proc.returncode}).",
                    }
                )

    threading.Thread(target=_reap_and_report, daemon=True).start()


def _refresh_account_pools_snapshot(session_directory: Path, *, background: bool) -> None:
    rec = (
        read_json_object(
            session_directory / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        )
        or {}
    )
    argv = [
        resolve_workflow_record_python(rec, session_directory=session_directory),
        "-m",
        "forersi.agent_runtimes.account_profiles.pool_bridge",
        "--snapshot-remote-accounts",
        str(session_directory),
    ]

    def _run_once() -> None:
        try:
            with suppress(OSError, subprocess.SubprocessError):
                _run_subprocess(argv, timeout=15.0 if background else 5.0)
        finally:
            if background:
                _ACCOUNT_SNAPSHOT_LOCK.release()

    if background:
        if not _ACCOUNT_SNAPSHOT_LOCK.acquire(blocking=False):
            return
        threading.Thread(target=_run_once, daemon=True).start()
    else:
        with _ACCOUNT_SNAPSHOT_LOCK:
            _run_once()


_MAX_UNIX_SOCKET_PATH_BYTES = 96
_SHORT_CLIENT_SOCKET_FILENAME_LEN = 28


def _normalize_unix_path_bytes(path: Path) -> bytes:
    """Lexically normalize POSIX path bytes matching `utils/terminal.py` and Rust `session.rs`."""
    raw = os.fsencode(path)
    is_abs = raw.startswith(b"/")
    segments = [segment for segment in raw.split(b"/") if segment and segment != b"."]
    if not segments:
        if is_abs:
            return b"/"
        return b"." if raw else b""
    joined = b"/".join(segments)
    return b"/" + joined if is_abs else joined


def _posix_terminal_socket_path(session_name: str) -> Path:
    """Compute the POSIX `herdr.sock` path using pure stdlib (zero `psutil` / `utils.terminal`)."""
    natural_dir = user_state_dir() / "sessions" / session_name
    tag = hashlib.sha256(_normalize_unix_path_bytes(natural_dir)).hexdigest()[:16]
    filename = f"{tag}.sock"
    euid = os.geteuid() if hasattr(os, "geteuid") else 0
    xdg_runtime = os.environ.get("XDG_RUNTIME_DIR", "").strip()
    root = Path(f"/tmp/frsi-{euid}")
    if xdg_runtime.startswith("/"):
        base = Path(os.fsdecode(_normalize_unix_path_bytes(Path(xdg_runtime))))
        st: os.stat_result | None = None
        with suppress(OSError):
            st = base.stat()
        if st is not None and base.is_dir() and st.st_uid == euid:
            candidate_root = base / "frsi"
            sample_len = max(len(filename), _SHORT_CLIENT_SOCKET_FILENAME_LEN)
            if (
                len(_normalize_unix_path_bytes(candidate_root)) + 1 + sample_len
                <= _MAX_UNIX_SOCKET_PATH_BYTES
            ):
                root = candidate_root
    return root / filename


def _find_terminal_executable() -> Path | None:
    """Locate bundled `forersi-terminal(.exe)` using pure stdlib without `utils.terminal` (`psutil`)."""
    exe_name = Config.TERMINAL_EXECUTABLE_NAME
    with suppress(importlib.metadata.PackageNotFoundError, OSError):
        dist = importlib.metadata.distribution("forersi")
        for record in dist.files or ():
            if record.parts[-3:] == ("libexec", "forersi", exe_name):
                located = Path(str(dist.locate_file(record)))
                installed = located.parent.resolve() / located.name
                if installed.is_file():
                    return installed

    prefixes: list[Path] = [Path(sys.prefix), Path(sys.base_prefix)]
    if data_path := sysconfig.get_path("data"):
        prefixes.append(Path(data_path))
    with suppress(OSError):
        discovered_py = Path(_discover_forersi_python())
        prefixes.append(discovered_py.parent.parent)
        prefixes.append(discovered_py.resolve().parent.parent)
    seen: set[Path] = set()
    for prefix in prefixes:
        with suppress(OSError):
            resolved = prefix.resolve()
            if resolved in seen:
                continue
            seen.add(resolved)
            candidate = resolved / "libexec" / "forersi" / exe_name
            if candidate.is_file():
                return candidate.parent.resolve() / candidate.name
    if found := shutil.which(exe_name):
        return Path(found)
    return None


def _send_remote_forersi_command(
    session_name: str,
    command: str,
    *,
    target: str | None = None,
    session_dir: Path | None = None,
) -> bool:
    """Emit a typed `forersi.command` RPC onto remote `session_name`'s `herdr.sock`."""
    params: dict[str, object] = {"command": command}
    if target:
        params["target"] = target
    if session_dir is not None:
        params["session_dir"] = str(session_dir)
    payload = (
        json.dumps(
            {"id": f"bridge-{uuid.uuid4().hex[:8]}", "method": "forersi.command", "params": params},
            ensure_ascii=False,
            separators=(",", ":"),
        )
        + "\n"
    ).encode("utf-8")
    if os.name != "nt":
        import socket

        sock_path = _posix_terminal_socket_path(session_name)
        if sock_path.exists():
            with (
                suppress(OSError, ValueError),
                socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock,
            ):
                sock.settimeout(5.0)
                sock.connect(str(sock_path))
                sock.sendall(payload)
                chunks: list[bytes] = []
                total_bytes = 0
                while total_bytes < 1_048_576:
                    chunk = sock.recv(65536)
                    if not chunk:
                        break
                    chunks.append(chunk)
                    total_bytes += len(chunk)
                    if b"\n" in chunk:
                        break
                reply = b"".join(chunks)
                if reply:
                    parsed = json.loads(reply.split(b"\n", 1)[0].decode("utf-8", errors="replace"))
                    return isinstance(parsed, dict) and "error" not in parsed
    exe = _find_terminal_executable()
    if exe is not None:
        with suppress(OSError, ValueError, subprocess.SubprocessError):
            proc = subprocess.run(
                [str(exe), "--session", session_name, "api", "call"],
                input=payload.decode("utf-8"),
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=10.0,
                check=False,
                creationflags=_SUBPROCESS_FLAGS,
            )
            if proc.returncode == 0 and proc.stdout:
                parsed = json.loads(proc.stdout.splitlines()[0])
                return isinstance(parsed, dict) and "error" not in parsed
    return False


def _handle_control_command(
    kind: str,
    payload: Mapping[str, object],
    scope: str,
    session_dir: Path,
    session_name: str,
) -> None:
    target_dir = _resolve_target_workflow_dir(session_dir, scope)
    if target_dir is None:
        return
    owner_dir = (
        target_dir.parent.parent
        if target_dir.parent.name == WorkflowConfig.SUBWORKFLOWS_DIR_NAME
        else target_dir
    )
    target_name = session_name if owner_dir == session_dir else owner_dir.name
    rec_file = target_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME

    if kind == "stop_request":
        stop_mode = "finish" if payload.get("mode") == "finish" else "pause"
        raw_rec = read_json_object(rec_file) or {}
        _, eff_state = _reconcile_record(raw_rec, session_directory=target_dir)
        if stop_mode == "finish" and eff_state != "running":
            py = resolve_workflow_record_python(raw_rec, session_directory=target_dir)
            finalized = False
            with suppress(OSError, subprocess.SubprocessError):
                finalized = (
                    _run_subprocess(
                        [
                            py,
                            "-m",
                            "forersi.sessions.controls",
                            "--finalize-paused-stop",
                            str(target_dir),
                        ],
                        timeout=15.0,
                    ).returncode
                    == 0
                )
            if not finalized:
                _spawn_checked_background(
                    _build_cli_cmd(
                        "stop",
                        session_name=target_name,
                        session_directory=owner_dir,
                        record=raw_rec,
                    ),
                    cmd_name="stop_request",
                    start_new_session=True,
                )
        elif not _send_remote_forersi_command(target_name, stop_mode, session_dir=target_dir):
            _spawn_checked_background(
                _build_cli_cmd(
                    "stop",
                    session_name=target_name,
                    session_directory=owner_dir,
                    record=raw_rec,
                ),
                cmd_name="stop_request",
                start_new_session=True,
            )
    elif kind == "resume_request":
        raw_rec = read_json_object(rec_file) or {}
        _, eff_state = _reconcile_record(raw_rec, session_directory=target_dir)
        if eff_state == "running":
            if not _send_remote_forersi_command(target_name, "resume", session_dir=target_dir):
                raise RuntimeError(
                    f"Failed to deliver resume command to running session {target_name!r}."
                )
        else:
            _spawn_checked_background(
                _build_cli_cmd(
                    "resume",
                    "--detach",
                    session_name=target_name,
                    session_directory=owner_dir,
                    record=raw_rec,
                ),
                cmd_name="resume_request",
                start_new_session=True,
            )
    elif kind == "rotate_coordinator":
        raw_agent = payload.get("agent")
        agent = (
            raw_agent.strip() if isinstance(raw_agent, str) and raw_agent.strip() else "coordinator"
        )
        if not _send_remote_forersi_command(
            target_name, "rotate_coordinator", target=agent, session_dir=target_dir
        ):
            _enqueue_mailbox_rotate_coordinator(target_dir, agent)
    elif kind == "push_task_revision":
        fname = str(payload.get("filename") or "")
        stem = fname.removeprefix("revision_").removesuffix(".json")
        if not (
            fname.startswith("revision_")
            and fname.endswith(".json")
            and "/" not in fname
            and "\\" not in fname
            and stem.isdigit()
            and int(stem) >= 1
        ):
            raise ValueError(f"Invalid task revision filename: {fname!r}")
        incoming = _decode_base64_field(payload.get("content_b64"), field_name="content_b64")
        task_dir = target_dir / WorkflowConfig.RUNTIME_DIR_NAME / "task"
        dest = task_dir / fname
        if dest.exists():
            with suppress(OSError):
                if dest.read_bytes() == incoming:
                    return
            raise RuntimeError(
                f"Task revision conflict: {fname} already exists on remote; reload and retry."
            )
        if task_dir.is_dir():
            nums = [
                int(s)
                for p in task_dir.glob("revision_*.json")
                if (s := p.stem.removeprefix("revision_")).isdigit()
            ]
            if nums and max(nums) > int(stem):
                raise RuntimeError(
                    f"Task revision conflict: remote already has revision_{max(nums)}.json "
                    f"(newer than {fname}); reload and retry."
                )
        _write_atomic_bytes_exclusive(dest, incoming)
    elif kind == "clear_task_stop":
        stop_file = target_dir / WorkflowConfig.RUNTIME_DIR_NAME / "task" / "stop.json"
        if stop_file.parent.is_dir():
            exp_cause, exp_rev = payload.get("cause"), payload.get("revision_number")
            has_cause = isinstance(exp_cause, str) and bool(exp_cause)
            has_rev = isinstance(exp_rev, int) and not isinstance(exp_rev, bool)
            with exclusive_file_lock(
                stop_file.with_name(".stop.json.lock"),
                timeout_seconds=SESSION_LOCK_TIMEOUT_SECONDS,
            ):
                should_clear = True
                if (has_cause or has_rev) and stop_file.is_file():
                    cur = read_json_object(stop_file) or {}
                    if (has_cause and cur.get("cause") != exp_cause) or (
                        has_rev and cur.get("revision_number") != exp_rev
                    ):
                        should_clear = False
                if should_clear:
                    with suppress(OSError):
                        stop_file.unlink(missing_ok=True)
    elif kind == "update_workflow_preferences":
        if rec_file.is_file():
            _apply_workflow_preferences(target_dir, rec_file, payload)
    elif kind == "set_operator_pause":
        op_path = _operator_pause_state_path(target_dir)
        if isinstance(raw_b64 := payload.get("content_b64"), str) and raw_b64:
            write_private_bytes(op_path, _decode_base64_field(raw_b64, field_name="content_b64"))
        else:
            with suppress(OSError):
                op_path.unlink(missing_ok=True)
    elif kind == "set_operator_intent":
        source = str(payload.get("source") or "").strip() or "Operator intent update (TUI)"
        summary = str(payload.get("summary") or "").strip()
        raw_content = payload.get("content_b64")
        content_bytes = (
            _decode_base64_field(raw_content, field_name="content_b64")
            if isinstance(raw_content, str) and raw_content
            else None
        )
        if summary or content_bytes is not None:
            _apply_remote_operator_intent(
                target_dir,
                source=source,
                summary=summary,
                content_bytes=content_bytes,
            )
    elif kind == "account_control":
        payload_b64 = str(payload.get("payload_b64") or "").strip()
        if not payload_b64:
            raise ValueError("Missing payload_b64 for account_control.")
        with _ACCOUNT_SNAPSHOT_LOCK:
            py = resolve_workflow_record_python(
                read_json_object(rec_file) or {}, session_directory=target_dir
            )
            res = _run_subprocess(
                [
                    py,
                    "-m",
                    "forersi.agent_runtimes.account_profiles.pool_bridge",
                    "--apply-account-control",
                    str(target_dir),
                    payload_b64,
                ],
                timeout=30.0,
            )
            if res.returncode != 0:
                detail = (res.stderr or res.stdout or "").strip()
                raise RuntimeError(
                    detail or f"Remote account_control failed (exit status {res.returncode})."
                )
    else:
        raise ValueError(f"Unsupported remote control kind: {kind!r}")


def _enqueue_remote_mailbox_command(
    target_dir: Path,
    *,
    channel: str,
    kind: str,
    source: str,
    payload: Mapping[str, object],
    coalesce_key: str | None = None,
) -> None:
    """Pure-stdlib SQLite fallback enqueue into `<session>/runtime/mailbox.sqlite3` (3-table schema)."""
    db_path = win_long_path(target_dir / WorkflowConfig.RUNTIME_DIR_NAME / "mailbox.sqlite3")
    db_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    db_existed = db_path.is_file()
    payload_text = json.dumps(dict(payload), ensure_ascii=False, sort_keys=True)
    now = time.time()
    with closing(sqlite3.connect(db_path, timeout=10.0, isolation_level=None)) as conn:
        conn.execute("PRAGMA busy_timeout = 10000;")
        mode_row = conn.execute("PRAGMA journal_mode;").fetchone()
        if not mode_row or str(mode_row[0]).lower() != "wal":
            conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS mailbox_meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    logical_seat TEXT NOT NULL,
                    scope TEXT NOT NULL DEFAULT 'member',
                    sender TEXT NOT NULL,
                    recipient TEXT NOT NULL DEFAULT '',
                    body TEXT NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 10,
                    delivery TEXT NOT NULL DEFAULT 'next_step',
                    coalesce_key TEXT,
                    status TEXT NOT NULL DEFAULT 'pending',
                    claim_token TEXT,
                    attempt_count INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    acked_at REAL
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_messages_seat_status_prio
                    ON messages(logical_seat, status, priority DESC, id ASC)
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_messages_seat_coalesce_status
                    ON messages(logical_seat, coalesce_key, status)
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_messages_claim_token
                    ON messages(claim_token)
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS control_commands (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    channel TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    source TEXT NOT NULL DEFAULT '',
                    payload_json TEXT NOT NULL DEFAULT '{}',
                    coalesce_key TEXT,
                    status TEXT NOT NULL DEFAULT 'pending',
                    claim_token TEXT,
                    attempt_count INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    acked_at REAL
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_control_channel_status_id
                    ON control_commands(channel, status, id ASC)
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_control_channel_coalesce_status
                    ON control_commands(channel, coalesce_key, status)
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_control_claim_token
                    ON control_commands(claim_token)
                """
            )
            existing = None
            if coalesce_key:
                existing = conn.execute(
                    """
                    SELECT id FROM control_commands
                    WHERE channel = ? AND coalesce_key = ? AND status = 'pending'
                    ORDER BY id DESC LIMIT 1
                    """,
                    (channel, coalesce_key),
                ).fetchone()
            if existing is not None:
                conn.execute(
                    """
                    UPDATE control_commands
                    SET kind = ?, source = ?, payload_json = ?, created_at = ?
                    WHERE id = ?
                    """,
                    (kind, source, payload_text, now, int(existing[0])),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO control_commands (
                        channel, kind, source, payload_json, coalesce_key,
                        status, claim_token, created_at, acked_at
                    )
                    VALUES (?, ?, ?, ?, ?, 'pending', NULL, ?, NULL)
                    """,
                    (channel, kind, source, payload_text, coalesce_key, now),
                )
            conn.execute("COMMIT;")
        except BaseException:
            with suppress(sqlite3.Error):
                conn.execute("ROLLBACK;")
            raise
    if not db_existed and os.name != "nt":
        with suppress(OSError):
            os.chmod(db_path, 0o600)


def _enqueue_mailbox_rotate_coordinator(target_dir: Path, agent_name: str) -> None:
    """Fallback pure-stdlib SQLite enqueue of `coordinator_rotate` into `runtime/mailbox.sqlite3`."""
    _enqueue_remote_mailbox_command(
        target_dir,
        channel="session_control",
        kind="coordinator_rotate",
        source="operator",
        payload={"agent_name": agent_name},
        coalesce_key="coordinator_rotate",
    )


def _apply_workflow_preferences(
    session_dir: Path, rec_file: Path, payload: Mapping[str, object]
) -> None:
    raw_harness = payload.get("harness")
    has_model, raw_model = "entry_model" in payload, payload.get("entry_model")
    has_effort, raw_effort = "entry_effort" in payload, payload.get("entry_effort")
    with exclusive_file_lock(
        rec_file.with_name(".workflow.json.lock"),
        timeout_seconds=SESSION_LOCK_TIMEOUT_SECONDS,
    ):
        prior_stat: os.stat_result | None = None
        with suppress(OSError):
            prior_stat = rec_file.stat()
        parsed = read_json_object(rec_file) or {}
        _, eff_state = _reconcile_record(parsed, session_directory=session_dir)
        changed = False
        if parsed:
            if (
                isinstance(raw_harness, str)
                and raw_harness
                and parsed.get("harness") != raw_harness
            ):
                parsed["harness"] = raw_harness
                changed = True
            if (
                has_model
                and (raw_model is None or isinstance(raw_model, str))
                and parsed.get("entry_model") != raw_model
            ):
                parsed["entry_model"] = raw_model
                changed = True
            if (
                has_effort
                and (raw_effort is None or isinstance(raw_effort, str))
                and parsed.get("entry_effort") != raw_effort
            ):
                parsed["entry_effort"] = raw_effort
                changed = True
            if changed:
                if eff_state != "running":
                    raw_paused_at = parsed.get("paused_at")
                    has_valid_paused_at = (
                        isinstance(raw_paused_at, int | float)
                        and not isinstance(raw_paused_at, bool)
                        and math.isfinite(float(raw_paused_at))
                        and float(raw_paused_at) > 0.0
                    )
                    if not has_valid_paused_at and prior_stat is not None:
                        parsed["paused_at"] = prior_stat.st_mtime_ns / 1_000_000_000.0
                    raw_seq = parsed.get("pause_seq")
                    has_valid_seq = (
                        isinstance(raw_seq, int) and not isinstance(raw_seq, bool) and raw_seq > 0
                    )
                    if not has_valid_seq:
                        parsed["pause_seq"] = 1
                write_private_bytes(
                    rec_file,
                    (json.dumps(parsed, indent=2, ensure_ascii=False) + "\n").encode("utf-8"),
                )


def _acked_req_ids_path(session_dir: Path) -> Path:
    return session_dir / WorkflowConfig.RUNTIME_DIR_NAME / ".ssh-acked-req-ids.json"


def _load_acked_req_ids_unlocked(path: Path) -> list[str]:
    if not path.is_file():
        return []
    raw = read_json_object(path)
    if not isinstance(raw, Mapping):
        return []
    entries = raw.get("req_ids")
    if not isinstance(entries, list):
        return []
    return [item for item in entries if isinstance(item, str) and item]


def _is_acked_req_id(session_dir: Path, req_id: str, cache: set[str]) -> bool:
    if req_id in cache:
        return True
    path = _acked_req_ids_path(session_dir)
    if not path.is_file():
        return False
    with (
        suppress(OSError, TimeoutError),
        exclusive_file_lock(
            path.with_suffix(".lock"), timeout_seconds=SESSION_LOCK_TIMEOUT_SECONDS
        ),
    ):
        ids = _load_acked_req_ids_unlocked(path)
        cache.update(ids)
        return req_id in cache
    return False


def _record_acked_req_id(session_dir: Path, req_id: str, cache: set[str]) -> None:
    cache.add(req_id)
    path = _acked_req_ids_path(session_dir)
    with (
        suppress(OSError, TimeoutError),
        exclusive_file_lock(
            path.with_suffix(".lock"), timeout_seconds=SESSION_LOCK_TIMEOUT_SECONDS
        ),
    ):
        ids = _load_acked_req_ids_unlocked(path)
        if req_id not in ids:
            ids.append(req_id)
        if len(ids) > _MAX_ACKED_REQ_IDS:
            ids = ids[-_MAX_ACKED_REQ_IDS:]
        write_private_bytes(
            path,
            (json.dumps({"req_ids": ids}, separators=(",", ":")) + "\n").encode("utf-8"),
        )


def _apply_remote_operator_intent(
    target_dir: Path,
    *,
    source: str,
    summary: str,
    content_bytes: bytes | None = None,
) -> None:
    """Append an explicit structured operator intent note, bump revision, and enqueue notice."""
    intent_path = target_dir / "operator_intent.md"
    lock_path = target_dir / WorkflowConfig.RUNTIME_DIR_NAME / ".operator-intent.lock"
    with exclusive_file_lock(lock_path, timeout_seconds=SESSION_LOCK_TIMEOUT_SECONDS):
        if summary:
            existing_text = (
                intent_path.read_text(encoding="utf-8", errors="replace").rstrip()
                if intent_path.is_file()
                else ""
            )
            stamp = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%SZ")
            block = f"## [{stamp}] {source}\n\n### User request\n{summary}\n"
            final_text = f"{existing_text}\n\n{block}" if existing_text else block
            write_private_bytes(intent_path, final_text.encode("utf-8"))
        elif content_bytes is not None:
            write_private_bytes(intent_path, content_bytes)

        rev_path = target_dir / WorkflowConfig.RUNTIME_DIR_NAME / ".operator-intent-revision.json"
        raw_rev = (read_json_object(rev_path) or {}).get("revision")
        cur_rev = (
            raw_rev
            if isinstance(raw_rev, int) and not isinstance(raw_rev, bool) and raw_rev >= 0
            else 0
        )
        write_private_bytes(
            rev_path, (json.dumps({"revision": cur_rev + 1}) + "\n").encode("utf-8")
        )

    _enqueue_remote_coordinator_intent_notice(
        target_dir,
        source=source,
        summary=summary or "Operator updated operator_intent.md remotely.",
    )


def _enqueue_remote_coordinator_intent_notice(
    session_dir: Path,
    *,
    source: str,
    summary: str,
) -> None:
    """Write one `intent_notice` command directly to `<session>/runtime/mailbox.sqlite3` (pure stdlib)."""
    cleaned_summary = summary.strip()
    if not cleaned_summary:
        return
    clean_source = source.strip() or "remote"
    payload = {
        "event_id": uuid.uuid4().hex[:12],
        "kind": "intent_notice",
        "source": clean_source,
        "summary": cleaned_summary,
        "candidate_id": None,
        "coalesce_key": "",
        "relay_to_team": True,
        "metadata": {},
        "created_at_utc": datetime.now(UTC).isoformat(),
    }
    _enqueue_remote_mailbox_command(
        session_dir,
        channel="coordinator",
        kind="intent_notice",
        source=clean_source,
        payload=payload,
    )


# ------------------------------------------------------------------
# Managed session delta scanning & SQLite online backup
# ------------------------------------------------------------------


def _sqlite_sync_interval_seconds(db_bytes: int) -> float:
    """Compute adaptive minimum SQLite sync interval scaled by serialized database size."""
    if db_bytes <= 0:
        return SQLITE_SYNC_DEBOUNCE_SECONDS
    scaled = (db_bytes / 1_048_576.0) * SQLITE_SYNC_DEBOUNCE_SECONDS
    return min(SQLITE_SYNC_MAX_INTERVAL_SECONDS, max(SQLITE_SYNC_DEBOUNCE_SECONDS, scaled))


class _DeltaFrameStream:
    """Incrementally emit bounded `<= MAX_DELTA_FRAME_ENCODED_BYTES` delta frames without RAM spikes."""

    def __init__(
        self,
        *,
        initial: bool,
        touch_heartbeat: Callable[[], None],
    ) -> None:
        self._initial = initial
        self._touch_heartbeat = touch_heartbeat
        self._cur_updates: dict[str, str] = {}
        self._cur_appends: list[tuple[str, str]] = []
        self._cur_bytes = 0
        self._emitted_any = False

    def add_update(self, rel_key: str, raw: bytes) -> None:
        blob = _encode_blob(raw)
        sz = len(rel_key) + len(blob) + 16
        if (self._cur_updates or self._cur_appends) and (
            self._cur_bytes + sz > MAX_DELTA_FRAME_ENCODED_BYTES
        ):
            self._flush(batch_complete=False)
        self._cur_updates[rel_key] = blob
        self._cur_bytes += sz
        self._touch_heartbeat()

    def add_append(self, rel_key: str, raw: bytes) -> None:
        blob = _encode_blob(raw)
        sz = len(rel_key) + len(blob) + 16
        if (self._cur_updates or self._cur_appends) and (
            self._cur_bytes + sz > MAX_DELTA_FRAME_ENCODED_BYTES
        ):
            self._flush(batch_complete=False)
        self._cur_appends.append((rel_key, blob))
        self._cur_bytes += sz
        self._touch_heartbeat()

    def finish(self, removed: Sequence[str]) -> None:
        if self._cur_updates or self._cur_appends or removed or self._emitted_any or self._initial:
            self._flush(batch_complete=True, removed=removed)

    def _flush(self, *, batch_complete: bool, removed: Sequence[str] = ()) -> None:
        is_first_initial = self._initial and not self._emitted_any
        frame: dict[str, object] = {
            "type": "delta",
            "initial": is_first_initial,
            "batch_complete": batch_complete,
            "updates": self._cur_updates,
            "appends": self._cur_appends,
            "removed": list(removed),
        }
        if is_first_initial:
            frame["protocol_version"] = PROTOCOL_VERSION
        _emit_frame(frame)
        self._emitted_any = True
        self._cur_updates = {}
        self._cur_appends = []
        self._cur_bytes = 0
        self._touch_heartbeat()


def _stream_session_delta(
    session_dir: Path,
    known_sigs: dict[str, tuple[int, ...]],
    streamed_offsets: dict[str, tuple[int, int, int, int, int]],
    host_resources_bytes: bytes,
    *,
    sqlite_state: dict[str, tuple[tuple[int, ...] | None, float, int]],
    sqlite_conns: dict[str, tuple[tuple[int, int], sqlite3.Connection]],
    last_workflow_states: dict[str, str],
    touch_heartbeat: Callable[[], None],
    initial: bool = False,
) -> None:
    """Stream deltas incrementally from managed files in `session_dir` and `@inner/` sessions."""
    frame_stream = _DeltaFrameStream(initial=initial, touch_heartbeat=touch_heartbeat)
    seen_paths: set[str] = set()
    scan_targets: list[tuple[Path, str]] = [
        (session_dir, ""),
        *(
            (in_dir, f"{INNER_MIRROR_PREFIX}{in_dir.name}/")
            for in_dir in discover_managed_inner_session_dirs(session_dir)
            if (in_dir / "runtime" / "workflow.json").is_file()
        ),
    ]

    state_transitioned: set[str] = set()
    for target_root, prefix in scan_targets:
        rec_path = (
            target_root / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        )
        if rec_path.is_file():
            _, eff_state = _reconcile_record(
                read_json_object(rec_path) or {}, session_directory=target_root
            )
            if (prev := last_workflow_states.get(prefix)) is not None and prev != eff_state:
                state_transitioned.add(prefix)
            last_workflow_states[prefix] = eff_state

    def _sync_file(rel_key: str, full: Path, parts: Sequence[str], *, scope_prefix: str) -> None:
        touch_heartbeat()
        try:
            st = win_long_path(full).stat()
        except OSError:
            return
        if not stat.S_ISREG(st.st_mode):
            return
        seen_paths.add(rel_key)

        if full.suffix.lower() == ".sqlite3":
            db_sig = _sqlite_change_sig(rel_key, full, st, sqlite_conns)
            prev_entry = sqlite_state.get(rel_key)
            if prev_entry is not None and prev_entry[0] == db_sig and rel_key in known_sigs:
                return
            now_mono = time.monotonic()
            if (
                not initial
                and prev_entry is not None
                and scope_prefix not in state_transitioned
                and (now_mono - prev_entry[1]) < _sqlite_sync_interval_seconds(prev_entry[2])
            ):
                return
            raw = _snapshot_sqlite_bytes(full)
            touch_heartbeat()
            if raw is None:
                prev_sig = prev_entry[0] if prev_entry is not None else None
                prev_size = prev_entry[2] if prev_entry is not None else int(st.st_size)
                sqlite_state[rel_key] = (
                    prev_sig,
                    time.monotonic(),
                    max(prev_size, int(st.st_size)),
                )
                return
            frame_stream.add_update(rel_key, raw)
            known_sigs[rel_key] = db_sig
            sqlite_state[rel_key] = (db_sig, time.monotonic(), len(raw))
            return

        if _is_append_stream_path(parts):
            new_state = _stream_append_file(
                full,
                st,
                streamed_offsets.get(rel_key),
                rel_key,
                frame_stream,
            )
            if new_state is not None:
                streamed_offsets[rel_key] = new_state
                known_sigs[rel_key] = new_state
            return

        sig = _file_signature(full, parts, st)
        if known_sigs.get(rel_key) == sig:
            return
        if (raw := _read_syncable_bytes(full, parts, st.st_size)) is None:
            return
        frame_stream.add_update(rel_key, raw)
        known_sigs[rel_key] = sig

    for target_root, prefix in scan_targets:
        if not target_root.is_dir():
            continue
        for walk_root, dir_names, file_names in os.walk(
            win_long_path(target_root), followlinks=False
        ):
            root_path = Path(walk_root)
            rel_root = root_path.relative_to(win_long_path(target_root))
            rel_parts = rel_root.parts
            parent_name = rel_parts[-1] if rel_parts else ""
            if parent_name == "workflow_archive" or rel_parts[-2:] == (".system_generated", "logs"):
                dir_names[:] = []
            elif parent_name == ".system_generated":
                dir_names[:] = (
                    ["logs"]
                    if "logs" in dir_names and not (root_path / "logs").is_symlink()
                    else []
                )
            else:
                dir_names[:] = sorted(
                    d
                    for d in dir_names
                    if _is_syncable_dir(d, parent_name=parent_name)
                    and not (root_path / d).is_symlink()
                )
            for fname in sorted(file_names):
                rel_path = (rel_root / fname) if rel_parts else Path(fname)
                if not _should_sync_path(rel_path.parts):
                    continue
                rel_key = f"{prefix}{rel_path.as_posix()}"
                full = target_root / rel_path
                if not win_long_path(full).is_symlink():
                    _sync_file(rel_key, full, rel_path.parts, scope_prefix=prefix)

    for wf_root, prefix in _iter_workflow_roots(scan_targets):
        op_path = _operator_pause_state_path(wf_root)
        if op_path.is_file():
            rel_key = f"{prefix}{REMOTE_OPERATOR_PAUSE_RELATIVE_PATH}"
            with suppress(OSError):
                st = op_path.stat()
                seen_paths.add(rel_key)
                sig = (st.st_mtime_ns, st.st_size)
                if known_sigs.get(rel_key) != sig:
                    frame_stream.add_update(rel_key, op_path.read_bytes())
                    known_sigs[rel_key] = sig

    if host_resources_bytes:
        hr_sig = (len(host_resources_bytes), zlib.crc32(host_resources_bytes))
        for _, prefix in scan_targets:
            hr_key = f"{prefix}{REMOTE_HOST_RESOURCES_RELATIVE_PATH}"
            seen_paths.add(hr_key)
            if known_sigs.get(hr_key) != hr_sig:
                frame_stream.add_update(hr_key, host_resources_bytes)
                known_sigs[hr_key] = hr_sig

    removed = sorted(k for k in known_sigs if k not in seen_paths)
    for k in removed:
        known_sigs.pop(k, None)
        streamed_offsets.pop(k, None)
        sqlite_state.pop(k, None)
        if (cached_conn := sqlite_conns.pop(k, None)) is not None:
            with suppress(sqlite3.Error, OSError):
                cached_conn[1].close()
    frame_stream.finish(removed)


def _operator_pause_state_path(target_dir: Path) -> Path:
    digest = hashlib.sha256(str(target_dir.resolve()).encode("utf-8")).hexdigest()[:24]
    return user_state_dir() / "operator_pause" / f"{digest}.json"


def _iter_workflow_roots(scan_targets: Sequence[tuple[Path, str]]) -> list[tuple[Path, str]]:
    roots: list[tuple[Path, str]] = []
    for target_root, prefix in scan_targets:
        if not target_root.is_dir():
            continue
        roots.append((target_root, prefix))
        sub_root = target_root / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
        if sub_root.is_dir():
            try:
                children = sorted(sub_root.iterdir())
            except OSError:
                children = []
            for child in children:
                with suppress(OSError):
                    if child.is_dir() and not child.is_symlink():
                        roots.append(
                            (child, f"{prefix}{WorkflowConfig.SUBWORKFLOWS_DIR_NAME}/{child.name}/")
                        )
    return roots


def _serialize_host_resources(session_dir: Path) -> bytes:
    with suppress(OSError, ValueError):
        return (
            json.dumps(sample_host_resources(session_dir), separators=(",", ":")) + "\n"
        ).encode("utf-8")
    return b""


def _encode_blob(raw: bytes) -> str:
    return base64.b64encode(zlib.compress(raw, level=6)).decode("ascii")


def _emit_frame(payload: Mapping[str, object]) -> None:
    encoded = (
        REMOTE_PROTOCOL_PREFIX + json.dumps(dict(payload), separators=(",", ":")) + "\n"
    ).encode("utf-8")
    with _EMIT_FRAME_LOCK:
        sys.stdout.buffer.write(encoded)
        sys.stdout.buffer.flush()


def _is_append_stream_path(parts: Sequence[str]) -> bool:
    if not parts or not parts[-1].endswith(".jsonl"):
        return False
    return (parts[-1] == "activity.jsonl" and len(parts) >= 2 and parts[-2] == "runtime") or (
        len(parts) >= 3 and "harnesses" in parts
    )


def _stream_append_file(
    full: Path,
    st: os.stat_result,
    prior: tuple[int, int, int, int, int] | None,
    rel_key: str,
    frame_stream: _DeltaFrameStream,
) -> tuple[int, int, int, int, int] | None:
    """Stream an append-only `.jsonl` file in `APPEND_STREAM_CHUNK_BYTES` chunks without full-file RAM loads."""
    file_size = int(st.st_size)
    sig_head = (int(st.st_dev), int(st.st_ino))
    if (
        prior is not None
        and prior[:2] == sig_head
        and prior[2] == file_size
        and prior[3] == int(st.st_mtime_ns)
    ):
        return None
    try:
        with win_long_path(full).open("rb") as fh:
            if prior is not None and prior[:2] == sig_head and file_size > prior[2]:
                start_offset = prior[2]
                prefix_len = min(256, start_offset)
                head_crc = zlib.crc32(fh.read(prefix_len)) if prefix_len > 0 else 0
                if head_crc == prior[4]:
                    fh.seek(start_offset)
                    pos = start_offset
                    while chunk := fh.read(APPEND_STREAM_CHUNK_BYTES):
                        frame_stream.add_append(rel_key, chunk)
                        pos += len(chunk)
                    new_head_crc = head_crc
                    if start_offset < 256 and pos > start_offset:
                        fh.seek(0)
                        new_head_crc = zlib.crc32(fh.read(min(256, pos)))
                    post_mtime_ns = int(os.fstat(fh.fileno()).st_mtime_ns)
                    return (*sig_head, pos, post_mtime_ns, new_head_crc)
            fh.seek(0)
            first_chunk = fh.read(APPEND_STREAM_CHUNK_BYTES)
            frame_stream.add_update(rel_key, first_chunk)
            pos = len(first_chunk)
            head_crc = zlib.crc32(first_chunk[:256]) if first_chunk else 0
            while chunk := fh.read(APPEND_STREAM_CHUNK_BYTES):
                frame_stream.add_append(rel_key, chunk)
                pos += len(chunk)
            post_mtime_ns = int(os.fstat(fh.fileno()).st_mtime_ns)
            return (*sig_head, pos, post_mtime_ns, head_crc)
    except OSError:
        return None


def _resolve_target_workflow_dir(session_dir: Path, raw_sub: object) -> Path | None:
    if not isinstance(raw_sub, str) or not raw_sub.strip():
        return session_dir
    scope = raw_sub.strip()
    if scope.startswith(INNER_MIRROR_PREFIX):
        inner_name, sep, sub_tail = scope[len(INNER_MIRROR_PREFIX) :].partition("/")
        inners = {d.name: d for d in discover_managed_inner_session_dirs(session_dir)}
        inner_dir = inners.get(inner_name)
        if inner_dir is None:
            return None
        if not sep:
            return inner_dir
        if sub_tail.startswith(f"{WorkflowConfig.SUBWORKFLOWS_DIR_NAME}/"):
            sub_leaf = sub_tail.split("/", 1)[1]
            if sub_leaf and "/" not in sub_leaf and sub_leaf not in (".", ".."):
                cand = (inner_dir / WorkflowConfig.SUBWORKFLOWS_DIR_NAME / sub_leaf).resolve()
                return cand if is_inside(cand, inner_dir) else None
        return None
    if "/" in scope or "\\" in scope or scope in (".", ".."):
        return None
    cand = (session_dir / WorkflowConfig.SUBWORKFLOWS_DIR_NAME / scope).resolve()
    return cand if is_inside(cand, session_dir) else None


def _is_syncable_dir(name: str, *, parent_name: str = "") -> bool:
    if not name or name in _EXCLUDED_DIRS:
        return False
    if name.startswith(".") and name not in _ALLOWED_DOT_DIRS:
        return False
    if parent_name == "runtime" and name in _EXCLUDED_RUNTIME_DIRS:
        return False
    if parent_name == "workflow" and name in _EXCLUDED_WORKFLOW_SUBDIRS:
        return False
    return not (parent_name == "agy" and name.endswith(".workspace"))


def _should_sync_path(parts: Sequence[str]) -> bool:
    if not parts:
        return False
    fname = parts[-1]
    if fname in _EXCLUDED_FILES or any(fname.endswith(suf) for suf in _EXCLUDED_SUFFIXES):
        return False
    if fname == "workflow.log" and len(parts) >= 2 and parts[-2] == "runtime":
        return True
    return not (fname.startswith(".") and fname not in (".operator-intent-revision.json",))


def _is_workflow_record_parts(parts: Sequence[str]) -> bool:
    return tuple(parts) == ("runtime", "workflow.json") or (
        len(parts) == 4
        and parts[0] == "subworkflows"
        and tuple(parts[2:]) == ("runtime", "workflow.json")
    )


def _sqlite_change_sig(
    rel_key: str,
    db_path: Path,
    st: os.stat_result,
    sqlite_conns: dict[str, tuple[tuple[int, int], sqlite3.Connection]],
) -> tuple[int, ...]:
    wal_mtime = wal_size = shm_size = data_ver = 0
    file_id = (int(st.st_dev), int(st.st_ino))
    cached = sqlite_conns.get(rel_key)
    conn: sqlite3.Connection | None = None
    if cached is not None and cached[0] == file_id:
        conn = cached[1]
    else:
        if cached is not None:
            with suppress(sqlite3.Error, OSError):
                cached[1].close()
            sqlite_conns.pop(rel_key, None)
        with suppress(sqlite3.Error, OSError):
            conn = sqlite3.connect(read_only_sqlite_uri(db_path), uri=True, timeout=2.0)
            sqlite_conns[rel_key] = (file_id, conn)
    if conn is not None:
        try:
            with closing(conn.execute("PRAGMA data_version")) as cur:
                row = cur.fetchone()
                if row and isinstance(row[0], int):
                    data_ver = row[0]
        except (sqlite3.Error, OSError):
            with suppress(sqlite3.Error, OSError):
                conn.close()
            sqlite_conns.pop(rel_key, None)
    wal = db_path.with_name(f"{db_path.name}-wal")
    shm = db_path.with_name(f"{db_path.name}-shm")
    with suppress(OSError):
        if wal.is_file():
            ws = wal.stat()
            wal_mtime, wal_size = int(ws.st_mtime_ns), int(ws.st_size)
    with suppress(OSError):
        if shm.is_file():
            shm_size = int(shm.stat().st_size)
    return (int(st.st_mtime_ns), int(st.st_size), wal_mtime, wal_size, shm_size, data_ver)


def _file_signature(full: Path, parts: Sequence[str], st: os.stat_result) -> tuple[int, ...]:
    if _is_workflow_record_parts(parts):
        _, eff_state = _reconcile_record(
            read_json_object(full) or {}, session_directory=full.parent.parent
        )
        return (
            int(st.st_mtime_ns),
            int(st.st_size),
            _STATE_CODES.get(eff_state, 0),
        )
    return (int(st.st_mtime_ns), int(st.st_size))


def _read_syncable_bytes(full: Path, parts: Sequence[str], size: int) -> bytes | None:
    if _is_workflow_record_parts(parts):
        if (raw_rec := read_json_object(full)) is None:
            return None
        session_dir = full.parent.parent
        reconciled, _ = _reconcile_record(raw_rec, session_directory=session_dir)
        reconciled["remote_session_directory"] = str(session_dir)
        reconciled["remote_python_executable"] = resolve_workflow_record_python(
            reconciled, session_directory=session_dir
        )
        return (json.dumps(reconciled, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
    if parts[-1] == "workflow.log" and size > WORKFLOW_LOG_TAIL_BYTE_CAP:
        with suppress(OSError), win_long_path(full).open("rb") as fh:
            fh.seek(max(0, size - WORKFLOW_LOG_TAIL_BYTE_CAP))
            return fh.read()
        return None
    if size > MAX_SYNCED_FILE_BYTES:
        return None
    with suppress(OSError):
        return win_long_path(full).read_bytes()
    return None


def _reconcile_record(
    raw_record: Mapping[str, object], *, session_directory: Path
) -> tuple[dict[str, object], str]:
    reconciled = dict(raw_record)
    state = str(reconciled.get("state") or "unknown").lower()
    if state == "running":
        if live_foreign_host_heartbeat(session_directory) is not None:
            eff_state = "running"
        elif is_relocated_session_directory(session_directory, reconciled):
            eff_state = "stopped"
        elif _is_process_alive(reconciled.get("pid"), reconciled.get("process_created_at")):
            eff_state = "running"
        else:
            eff_state = "interrupted"
    else:
        eff_state = state
    reconciled["state"] = eff_state
    return reconciled, eff_state


def _is_process_alive(pid: object, created_at: object = None) -> bool:
    if type(pid) is not int or pid <= 0:
        return False
    expected: float | None = (
        float(created_at)
        if isinstance(created_at, int | float)
        and not isinstance(created_at, bool)
        and math.isfinite(float(created_at))
        else None
    )

    if os.name == "nt":
        if _WIN_K32 is None or not (handle := _WIN_K32.OpenProcess(0x1000, False, pid)):
            return False
        try:
            exit_code = ctypes.c_ulong(0)
            if (
                not _WIN_K32.GetExitCodeProcess(handle, ctypes.byref(exit_code))
                or exit_code.value != 259
            ):
                return False
            if expected is not None:
                c_t, e_t, k_t, u_t = _FILETIME(), _FILETIME(), _FILETIME(), _FILETIME()
                if _WIN_K32.GetProcessTimes(
                    handle,
                    ctypes.byref(c_t),
                    ctypes.byref(e_t),
                    ctypes.byref(k_t),
                    ctypes.byref(u_t),
                ):
                    ft = (c_t.dwHighDateTime << 32) | c_t.dwLowDateTime
                    if abs(((ft - 116_444_736_000_000_000) / 10_000_000.0) - expected) > 2.0:
                        return False
            return True
        finally:
            _WIN_K32.CloseHandle(handle)

    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    if sys.platform.startswith("linux"):
        with suppress(OSError, ValueError):
            st_txt = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
            fields = st_txt[st_txt.rfind(")") + 2 :].split()
            if fields and fields[0] in ("Z", "X"):
                return False
            if expected is not None and len(fields) > 19:
                btime = next(
                    (
                        float(ln.split()[1])
                        for ln in Path("/proc/stat")
                        .read_text(encoding="utf-8", errors="replace")
                        .splitlines()
                        if ln.startswith("btime ")
                    ),
                    None,
                )
                ticks = os.sysconf("SC_CLK_TCK")
                if (
                    btime is not None
                    and ticks > 0
                    and abs((btime + int(fields[19]) / float(ticks)) - expected) > 2.5
                ):
                    return False
    return True


def _list_remote_sessions_table(explicit_out: str | None) -> list[list[str]]:
    """List remote sessions under `outputs/` and `sessions.sqlite3`, skipping plain files safely (#32)."""
    bindings = _read_session_bindings()
    out_dir = (
        safe_expanduser(explicit_out).resolve()
        if explicit_out
        else (Path.cwd() / "outputs").resolve()
    )
    sessions: dict[str, tuple[str, str, str]] = {}

    def _add(name: str, sdir: Path) -> None:
        if name in sessions:
            return
        with suppress(OSError):
            if not sdir.is_dir():
                return
            rec = read_json_object(sdir / "runtime" / "workflow.json")
            if rec is None:
                return
            _, state = _reconcile_record(rec, session_directory=sdir)
            sessions[name] = (
                str(rec.get("workflow_name") or "task-default"),
                state,
                "live" if state == "running" else "idle",
            )

    if out_dir.is_dir():
        try:
            entries = sorted(out_dir.iterdir())
        except OSError:
            entries = []
        for entry in entries:
            with suppress(OSError):
                if entry.is_dir():
                    _add(entry.name, entry)
    for name, bdir in bindings.items():
        with suppress(OSError):
            candidate = bdir / name
            if candidate.is_dir():
                _add(name, candidate)
    return [[name, wf, state, status] for name, (wf, state, status) in sorted(sessions.items())]


def _resolve_remote_session_directory(session_name: str, explicit_out: str | None) -> Path:
    if explicit_out:
        return (safe_expanduser(explicit_out) / session_name).resolve()
    if (bound := _read_session_bindings().get(session_name)) is not None:
        cand = (bound / session_name).resolve()
        if (cand / "runtime" / "workflow.json").is_file():
            return cand
    return (Path.cwd() / "outputs" / session_name).resolve()


def _read_session_bindings() -> dict[str, Path]:
    idx = user_state_dir() / "sessions.sqlite3"
    if not idx.is_file():
        return {}
    bindings: dict[str, Path] = {}
    with (
        suppress(sqlite3.Error, OSError),
        closing(sqlite3.connect(read_only_sqlite_uri(idx), uri=True, timeout=3.0)) as conn,
        closing(conn.execute("SELECT session_name, output_dir FROM sessions")) as cur,
    ):
        for name, raw_dir in cur.fetchall():
            if isinstance(name, str) and isinstance(raw_dir, str) and raw_dir:
                bindings[name] = Path(raw_dir)
    return bindings


def _discover_forersi_python() -> str:
    global _CACHED_FORERSI_PYTHON
    if _CACHED_FORERSI_PYTHON:
        return _CACHED_FORERSI_PYTHON
    bin_name = "forersi.exe" if os.name == "nt" else "forersi"
    cli_path: Path | None = (
        Path(found)
        if (found := shutil.which("forersi"))
        else next(
            (
                c
                for c in (
                    Path.home() / ".local" / "bin" / bin_name,
                    Path.home() / ".cargo" / "bin" / bin_name,
                    Path("/opt/homebrew/bin") / bin_name,
                    Path("/usr/local/bin") / bin_name,
                )
                if c.is_file()
            ),
            None,
        )
    )
    if cli_path is not None and os.name != "nt":
        with suppress(OSError):
            first = (
                cli_path.read_bytes()[:256].splitlines()[0].decode("utf-8", errors="ignore").strip()
            )
            if first.startswith("#!"):
                parts = shlex.split(first[2:].strip())
                if parts and Path(parts[0]).name == "env":
                    tok = next((p for p in parts[1:] if not p.startswith("-")), "")
                    cand = shutil.which(tok) or (tok if Path(tok).is_file() else None)
                else:
                    cand = (
                        parts[0]
                        if parts and Path(parts[0]).is_file()
                        else (shutil.which(parts[0]) if parts else None)
                    )
                if cand and Path(cand).is_file():
                    _CACHED_FORERSI_PYTHON = cand
                    return cand
    _CACHED_FORERSI_PYTHON = sys.executable
    return sys.executable


def _build_cli_cmd(
    *subcmd: str,
    session_name: str,
    session_directory: Path,
    record: Mapping[str, object] | None = None,
) -> list[str]:
    eff = (
        record
        if record is not None
        else (read_json_object(session_directory / "runtime" / "workflow.json") or {})
    )
    return [
        resolve_workflow_record_python(eff, session_directory=session_directory),
        "-m",
        "forersi",
        *subcmd,
        "--session",
        session_name,
        "--output-dir",
        str(session_directory.parent),
    ]


def _snapshot_sqlite_bytes(db_path: Path) -> bytes | None:
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            prefix=".forersi-sql-", suffix=".sqlite3", delete=False
        ) as tf:
            tmp_path = Path(tf.name)
        with (
            closing(sqlite3.connect(read_only_sqlite_uri(db_path), uri=True, timeout=5.0)) as src,
            closing(sqlite3.connect(tmp_path, timeout=5.0)) as dst,
        ):
            with closing(src.execute("PRAGMA busy_timeout = 5000")):
                pass
            src.backup(dst)
        return tmp_path.read_bytes()
    except (sqlite3.Error, OSError):
        return None
    finally:
        if tmp_path is not None:
            with suppress(OSError):
                tmp_path.unlink(missing_ok=True)


def _write_atomic_bytes_exclusive(dest: Path, data: bytes) -> None:
    target = win_long_path(dest)
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | int(getattr(os, "O_BINARY", 0))
    try:
        fd = os.open(str(target), flags, 0o600)
    except OSError as error:
        if isinstance(error, FileExistsError) or error.errno == errno.EEXIST:
            raise RuntimeError(f"File already exists: {dest.name}") from error
        raise
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
    except BaseException:
        with suppress(OSError):
            target.unlink(missing_ok=True)
        raise


if __name__ == "__main__":
    cli_main()
