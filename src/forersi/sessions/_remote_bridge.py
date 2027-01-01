# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Thin single-owner SSH remote bridge streaming session deltas and executing acked controls."""

from __future__ import annotations

import base64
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
import tempfile
import threading
import time
import uuid
import zlib
from collections.abc import Iterator, Mapping, Sequence
from contextlib import closing, suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from forersi.config import WorkflowConfig, user_state_dir
from forersi.sessions.location import (
    discover_managed_inner_session_dirs,
    is_inside,
    is_relocated_session_directory,
    live_foreign_host_heartbeat,
    read_only_sqlite_uri,
    resolve_session_path,
)
from forersi.utils.host_resources import sample_host_resources
from forersi.utils.paths import (
    exclusive_file_lock,
    is_foreign_os_path,
    read_json_object,
    safe_expanduser,
    write_private_bytes,
)

__all__ = [
    "HEARTBEAT_INTERVAL_SECONDS",
    "INNER_MIRROR_PREFIX",
    "PROTOCOL_VERSION",
    "REMOTE_HOST_RESOURCES_RELATIVE_PATH",
    "REMOTE_OPERATOR_PAUSE_RELATIVE_PATH",
    "REMOTE_PROTOCOL_PREFIX",
    "bridge_bundle_filename",
    "bridge_package_version",
    "cli_main",
    "extract_operator_intent_appended_bytes",
    "extract_operator_intent_update",
    "merge_operator_intent_bytes",
    "resolve_workflow_record_python",
    "run_remote_bridge",
    "sample_host_resources",
]

PROTOCOL_VERSION = 1
REMOTE_PROTOCOL_PREFIX = "FORERSI_SYNC:"
INNER_MIRROR_PREFIX = "@inner/"
REMOTE_HOST_RESOURCES_RELATIVE_PATH = "runtime/remote_host_resources.json"
REMOTE_OPERATOR_PAUSE_RELATIVE_PATH = ".operator-pause.json"
HOST_RESOURCES_POLL_INTERVAL_SECONDS = 5.0
ACCOUNT_SNAPSHOT_INTERVAL_SECONDS = 30.0
SQLITE_SYNC_DEBOUNCE_SECONDS = 2.0
WORKFLOW_LOG_TAIL_BYTE_CAP = 131_072
APPEND_STREAM_CHUNK_BYTES = 524_288
MAX_SYNCED_FILE_BYTES = 2_097_152
MAX_DELTA_FRAME_ENCODED_BYTES = 1_048_576
HEARTBEAT_INTERVAL_SECONDS = 15.0
MAIN_LOOP_STALL_THRESHOLD_SECONDS = 30.0
CODEX_MISSING_ROLLOUT_RECHECK_SECONDS = 5.0
EXTERNAL_HARNESS_SCAN_INTERVAL_SECONDS = 3.0

_SUBPROCESS_FLAGS = getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0
_CACHED_FORERSI_PYTHON: str | None = None
_ACCOUNT_SNAPSHOT_LOCK = threading.Lock()
_EMIT_FRAME_LOCK = threading.Lock()
_CODEX_INDEX_CACHE: (
    tuple[
        Path,
        tuple[int, ...] | None,
        tuple[
            dict[tuple[str, str], Path],
            dict[str, set[str]],
            dict[tuple[str, str], list[str]],
            dict[tuple[str, str], list[str]],
        ],
    ]
    | None
) = None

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
        "portable_workflow",
        "portable_active_workflow",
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
_EXCLUDED_RUNTIME_DIRS = frozenset({"research", "registers", "skills"})
_EXCLUDED_WORKFLOW_SUBDIRS = frozenset({"heritage", "briefings"})
_EXCLUDED_FILES = frozenset(
    {
        ".account-control.jsonl",
        ".client-ssh-error",
        ".host-location.json",
        ".operator-pause.json",
        ".ssh-acked-cmd-ids.json",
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
_INTENT_BLOCK_RE = re.compile(r"(?m)(?=^## \[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}Z\])")
_INTENT_HEADING_RE = re.compile(r"^## \[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}Z\]\s+(.+?)\s*$")
_INTENT_SUBHEADING_RE = re.compile(r"(?m)^###\s+")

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
                        if str(msg.get("cmd") or "") == "quit":
                            break
                        cmd_queue.put(msg)
        stop_event.set()
        cmd_queue.put(None)
        wake_delta.set()

    def _control_worker() -> None:
        acked_cmd_ids_cache: set[str] = set()
        while (msg := cmd_queue.get()) is not None:
            cmd_name = str(msg.get("cmd") or "")
            raw_cmd_id = msg.get("cmd_id")
            cmd_id = (
                raw_cmd_id.strip() if isinstance(raw_cmd_id, str) and raw_cmd_id.strip() else ""
            )
            scope = str(msg.get("subworkflow") or "")
            cmd_err: str | None = None
            deduplicated = False
            try:
                if cmd_id and _is_acked_cmd_id(session_dir, cmd_id, acked_cmd_ids_cache):
                    deduplicated = True
                else:
                    if cmd_name == "resume_request" and scope in failed_revision_scopes:
                        raise RuntimeError(
                            "Halted resume_request because preceding push_task_revision failed."
                        )
                    _handle_control_command(msg, session_dir, session_name)
                    if cmd_name == "push_task_revision":
                        failed_revision_scopes.discard(scope)
                    if cmd_id:
                        _record_acked_cmd_id(session_dir, cmd_id, acked_cmd_ids_cache)
            except Exception as error:
                cmd_err = str(error) or f"Remote {cmd_name} failed."
                if cmd_name == "push_task_revision":
                    failed_revision_scopes.add(scope)
            ack: dict[str, object] = {"type": "ack", "cmd": cmd_name}
            if cmd_id:
                ack["cmd_id"] = cmd_id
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
    codex_cache: dict[str, tuple[Path | None, float]] = {}
    sqlite_state: dict[str, tuple[tuple[int, ...], float]] = {}
    sqlite_conns: dict[str, tuple[tuple[int, int], sqlite3.Connection]] = {}
    external_scan_cache: dict[str, Any] = {}
    last_workflow_states: dict[str, str] = {}

    _refresh_account_pools_snapshot(session_dir, background=False)
    last_acct_at = last_host_at = time.monotonic()
    host_res_bytes = _serialize_host_resources(session_dir)

    try:
        u0, a0, r0 = _collect_session_delta(
            session_dir,
            known_sigs,
            streamed_offsets,
            codex_cache,
            host_res_bytes,
            sqlite_state=sqlite_state,
            sqlite_conns=sqlite_conns,
            last_workflow_states=last_workflow_states,
            external_scan_cache=external_scan_cache,
            initial=True,
        )
        _emit_delta_frames(u0, a0, r0, initial=True)
        last_main_loop_tick[0] = time.monotonic()

        while not stop_event.is_set():
            wake_delta.wait(timeout=0.5)
            wake_delta.clear()
            if stop_event.is_set():
                break
            now = time.monotonic()
            last_main_loop_tick[0] = now
            if now - last_host_at >= HOST_RESOURCES_POLL_INTERVAL_SECONDS:
                host_res_bytes = _serialize_host_resources(session_dir)
                last_host_at = now
            if now - last_acct_at >= ACCOUNT_SNAPSHOT_INTERVAL_SECONDS:
                _refresh_account_pools_snapshot(session_dir, background=True)
                last_acct_at = now
            updates, appends, removed = _collect_session_delta(
                session_dir,
                known_sigs,
                streamed_offsets,
                codex_cache,
                host_res_bytes,
                sqlite_state=sqlite_state,
                sqlite_conns=sqlite_conns,
                last_workflow_states=last_workflow_states,
                external_scan_cache=external_scan_cache,
                initial=False,
            )
            if updates or appends or removed:
                _emit_delta_frames(updates, appends, removed, initial=False)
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

        from forersi.utils.terminal import terminal_socket_path

        sock_path = terminal_socket_path(session_name)
        if sock_path.exists():
            with suppress(OSError), socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                sock.settimeout(5.0)
                sock.connect(str(sock_path))
                sock.sendall(payload)
                reply = sock.recv(65536)
                if reply:
                    parsed = json.loads(reply.split(b"\n", 1)[0].decode("utf-8", errors="replace"))
                    return isinstance(parsed, dict) and "error" not in parsed
    with suppress(OSError, subprocess.SubprocessError, FileNotFoundError):
        from forersi.utils.terminal import terminal_command

        proc = subprocess.run(
            terminal_command(["api", "call"], session_name),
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
    msg: Mapping[str, object], session_dir: Path, session_name: str
) -> None:
    kind = str(msg.get("cmd") or "")
    target_dir = _resolve_target_workflow_dir(session_dir, msg.get("subworkflow"))
    if target_dir is None:
        return
    target_name = session_name if target_dir == session_dir else target_dir.name
    rec_file = target_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME

    if kind == "stop_request":
        stop_mode = "finish" if msg.get("mode") == "finish" else "pause"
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
                        session_directory=target_dir,
                        record=raw_rec,
                    ),
                    cmd_name="stop_request",
                    start_new_session=True,
                )
        else:
            if not _send_remote_forersi_command(target_name, stop_mode, session_dir=target_dir):
                _spawn_checked_background(
                    _build_cli_cmd(
                        "stop",
                        session_name=target_name,
                        session_directory=target_dir,
                        record=raw_rec,
                    ),
                    cmd_name="stop_request",
                    start_new_session=True,
                )
    elif kind == "resume_request":
        raw_rec = read_json_object(rec_file) or {}
        _, eff_state = _reconcile_record(raw_rec, session_directory=target_dir)
        if eff_state == "running":
            _send_remote_forersi_command(target_name, "resume", session_dir=target_dir)
        else:
            _spawn_checked_background(
                _build_cli_cmd(
                    "resume",
                    "--detach",
                    session_name=target_name,
                    session_directory=target_dir,
                    record=raw_rec,
                ),
                cmd_name="resume_request",
                start_new_session=True,
            )
    elif kind == "rotate_coordinator":
        raw_agent = msg.get("agent")
        agent = (
            raw_agent.strip() if isinstance(raw_agent, str) and raw_agent.strip() else "coordinator"
        )
        _send_remote_forersi_command(
            target_name, "rotate_coordinator", target=agent, session_dir=target_dir
        )
    elif kind == "push_task_revision":
        fname = str(msg.get("filename") or "")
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
        incoming = base64.b64decode(str(msg.get("content_b64") or ""))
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
            exp_cause, exp_rev = msg.get("cause"), msg.get("revision_number")
            has_cause = isinstance(exp_cause, str) and bool(exp_cause)
            has_rev = isinstance(exp_rev, int) and not isinstance(exp_rev, bool)
            with exclusive_file_lock(stop_file.with_name(".stop.json.lock")):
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
    elif kind == "update_workflow_preferences" and rec_file.is_file():
        _apply_workflow_preferences(target_dir, rec_file, msg)
    elif kind == "set_operator_pause":
        op_path = _operator_pause_state_path(target_dir)
        if isinstance(raw_b64 := msg.get("content_b64"), str) and raw_b64:
            write_private_bytes(op_path, base64.b64decode(raw_b64))
        else:
            with suppress(OSError):
                op_path.unlink(missing_ok=True)
    elif kind == "set_operator_intent":
        if isinstance(raw_b64 := msg.get("content_b64"), str) and raw_b64:
            raw_base_sha = msg.get("base_sha256")
            base_sha = raw_base_sha if isinstance(raw_base_sha, str) else None
            raw_appended_b64 = msg.get("appended_b64")
            appended_bytes = (
                base64.b64decode(raw_appended_b64)
                if isinstance(raw_appended_b64, str) and raw_appended_b64
                else None
            )
            _apply_remote_operator_intent(
                target_dir,
                base64.b64decode(raw_b64),
                source=str(msg.get("source") or "").strip(),
                summary=str(msg.get("summary") or "").strip(),
                base_sha256=base_sha,
                appended_bytes=appended_bytes,
            )
    elif kind == "account_control" and (payload_b64 := str(msg.get("payload_b64") or "").strip()):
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


def _apply_workflow_preferences(
    session_dir: Path, rec_file: Path, msg: Mapping[str, object]
) -> None:
    raw_harness, has_model, raw_model = (
        msg.get("harness"),
        "entry_model" in msg,
        msg.get("entry_model"),
    )
    with exclusive_file_lock(rec_file.with_name(".workflow.json.lock")):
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


_MAX_ACKED_CMD_IDS = 512


def _acked_cmd_ids_path(session_dir: Path) -> Path:
    return session_dir / WorkflowConfig.RUNTIME_DIR_NAME / ".ssh-acked-cmd-ids.json"


def _load_acked_cmd_ids_unlocked(path: Path) -> list[str]:
    if not path.is_file():
        return []
    raw = read_json_object(path)
    if not isinstance(raw, Mapping):
        return []
    entries = raw.get("cmd_ids")
    if not isinstance(entries, list):
        return []
    return [item for item in entries if isinstance(item, str) and item]


def _is_acked_cmd_id(session_dir: Path, cmd_id: str, cache: set[str]) -> bool:
    if cmd_id in cache:
        return True
    path = _acked_cmd_ids_path(session_dir)
    if not path.is_file():
        return False
    with suppress(OSError, TimeoutError), exclusive_file_lock(path.with_suffix(".lock")):
        ids = _load_acked_cmd_ids_unlocked(path)
        cache.update(ids)
        return cmd_id in cache
    return False


def _record_acked_cmd_id(session_dir: Path, cmd_id: str, cache: set[str]) -> None:
    cache.add(cmd_id)
    path = _acked_cmd_ids_path(session_dir)
    with suppress(OSError, TimeoutError), exclusive_file_lock(path.with_suffix(".lock")):
        ids = _load_acked_cmd_ids_unlocked(path)
        if cmd_id not in ids:
            ids.append(cmd_id)
        if len(ids) > _MAX_ACKED_CMD_IDS:
            ids = ids[-_MAX_ACKED_CMD_IDS:]
        write_private_bytes(
            path,
            (json.dumps({"cmd_ids": ids}, separators=(",", ":")) + "\n").encode("utf-8"),
        )


# ------------------------------------------------------------------
# Delta scanning, SQLite data_version gating, and external transcripts
# ------------------------------------------------------------------


def _collect_session_delta(
    session_dir: Path,
    known_sigs: dict[str, tuple[int, ...]],
    streamed_offsets: dict[str, tuple[int, int, int, int, int]],
    codex_cache: dict[str, tuple[Path | None, float]],
    host_resources_bytes: bytes,
    *,
    sqlite_state: dict[str, tuple[tuple[int, ...], float]],
    sqlite_conns: dict[str, tuple[tuple[int, int], sqlite3.Connection]],
    last_workflow_states: dict[str, str],
    external_scan_cache: dict[str, Any] | None = None,
    initial: bool = False,
) -> tuple[dict[str, str], list[tuple[str, str]], list[str]]:
    updates: dict[str, str] = {}
    appends: list[tuple[str, str]] = []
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

    now = time.monotonic()

    def _sync_file(rel_key: str, full: Path, parts: Sequence[str], *, scope_prefix: str) -> None:
        try:
            st = full.stat()
        except OSError:
            return
        if not stat.S_ISREG(st.st_mode):
            return
        seen_paths.add(rel_key)

        if full.name == "lineage.sqlite3":
            db_sig = _sqlite_change_sig(rel_key, full, st, sqlite_conns)
            prev_entry = sqlite_state.get(rel_key)
            if prev_entry is not None and prev_entry[0] == db_sig and rel_key in known_sigs:
                return
            if (
                not initial
                and prev_entry is not None
                and scope_prefix not in state_transitioned
                and (now - prev_entry[1]) < SQLITE_SYNC_DEBOUNCE_SECONDS
            ):
                return
            if (raw := _snapshot_sqlite_bytes(full)) is None:
                return
            updates[rel_key] = _encode_blob(raw)
            known_sigs[rel_key] = db_sig
            sqlite_state[rel_key] = (db_sig, now)
            return

        if _is_append_stream_path(parts):
            chunks, full_bytes, new_state = _read_append_chunks(
                full, st, streamed_offsets.get(rel_key)
            )
            if new_state is not None:
                streamed_offsets[rel_key] = new_state
                known_sigs[rel_key] = new_state
                if full_bytes is not None:
                    updates[rel_key] = _encode_blob(full_bytes)
                else:
                    appends.extend((rel_key, _encode_blob(c)) for c in chunks)
            return

        sig = _file_signature(full, parts, st)
        if known_sigs.get(rel_key) == sig:
            return
        if (raw := _read_syncable_bytes(full, parts, st.st_size)) is None:
            return
        updates[rel_key] = _encode_blob(raw)
        known_sigs[rel_key] = sig

    # Resolve virtual external harness entries BEFORE walking disk so any session-local copy
    # shadowed by a fresher external rollout/transcript/history is skipped during `os.walk`
    # instead of alternating signatures on every 0.5s tick.
    target_sig = tuple((str(p), pref) for p, pref in scan_targets)
    if (
        external_scan_cache is not None
        and not initial
        and external_scan_cache.get("targets") == target_sig
        and (now - float(external_scan_cache.get("at", 0.0)))
        < EXTERNAL_HARNESS_SCAN_INTERVAL_SECONDS
    ):
        ext_rollouts = external_scan_cache["rollouts"]
        ext_histories = external_scan_cache["histories"]
        ext_agy_claude = external_scan_cache["agy_claude"]
    else:
        ext_rollouts, ext_histories = _collect_codex_virtual_entries(scan_targets, codex_cache)
        ext_agy_claude = _collect_external_agy_and_claude_entries(scan_targets)
        if external_scan_cache is not None:
            external_scan_cache.update(
                {
                    "at": now,
                    "targets": target_sig,
                    "rollouts": ext_rollouts,
                    "histories": ext_histories,
                    "agy_claude": ext_agy_claude,
                }
            )
    virtual_override_keys = set(ext_histories) | set(ext_rollouts) | set(ext_agy_claude)

    for target_root, prefix in scan_targets:
        if not target_root.is_dir():
            continue
        for walk_root, dir_names, file_names in os.walk(target_root, followlinks=False):
            root_path = Path(walk_root)
            rel_root = root_path.relative_to(target_root)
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
                if rel_key in virtual_override_keys:
                    continue
                full = root_path / fname
                if not full.is_symlink():
                    _sync_file(rel_key, full, rel_path.parts, scope_prefix=prefix)

    for rel_key, hist_bytes in ext_histories.items():
        seen_paths.add(rel_key)
        hsig = (len(hist_bytes), zlib.crc32(hist_bytes))
        if known_sigs.get(rel_key) != hsig:
            updates[rel_key] = _encode_blob(hist_bytes)
            known_sigs[rel_key] = hsig

    for virtual_map in (ext_rollouts, ext_agy_claude):
        for rel_key, ext_path in virtual_map.items():
            local_rel = (
                rel_key[len(INNER_MIRROR_PREFIX) :].split("/", 1)[1]
                if rel_key.startswith(INNER_MIRROR_PREFIX)
                else rel_key
            )
            _sync_file(rel_key, ext_path, Path(local_rel).parts, scope_prefix="")

    for wf_root, prefix in _iter_workflow_roots(scan_targets):
        op_path = _operator_pause_state_path(wf_root)
        if op_path.is_file():
            rel_key = f"{prefix}{REMOTE_OPERATOR_PAUSE_RELATIVE_PATH}"
            with suppress(OSError):
                st = op_path.stat()
                seen_paths.add(rel_key)
                sig = (st.st_mtime_ns, st.st_size)
                if known_sigs.get(rel_key) != sig:
                    updates[rel_key] = _encode_blob(op_path.read_bytes())
                    known_sigs[rel_key] = sig

    if host_resources_bytes:
        hr_sig = (len(host_resources_bytes), zlib.crc32(host_resources_bytes))
        for _, prefix in scan_targets:
            hr_key = f"{prefix}{REMOTE_HOST_RESOURCES_RELATIVE_PATH}"
            seen_paths.add(hr_key)
            if known_sigs.get(hr_key) != hr_sig:
                updates[hr_key] = _encode_blob(host_resources_bytes)
                known_sigs[hr_key] = hr_sig

    removed = sorted(k for k in known_sigs if k not in seen_paths)
    for k in removed:
        known_sigs.pop(k, None)
        streamed_offsets.pop(k, None)
        sqlite_state.pop(k, None)
        if (cached_conn := sqlite_conns.pop(k, None)) is not None:
            with suppress(sqlite3.Error, OSError):
                cached_conn[1].close()
    return updates, appends, removed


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
            with suppress(OSError):
                roots.extend(
                    (c, f"{prefix}{WorkflowConfig.SUBWORKFLOWS_DIR_NAME}/{c.name}/")
                    for c in sorted(sub_root.iterdir())
                    if c.is_dir() and not c.is_symlink()
                )
    return roots


def _read_id_lines(path: Path) -> Iterator[str]:
    with suppress(OSError):
        for ln in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if (s := ln.strip()) and "/" not in s and "\\" not in s:
                yield s


def _collect_codex_virtual_entries(
    scan_targets: Sequence[tuple[Path, str]],
    codex_cache: dict[str, tuple[Path | None, float]],
) -> tuple[dict[str, Path], dict[str, bytes]]:
    owned_homes, owners, idx_members, idx_subs = _read_codex_index()
    default_home = Path(os.environ.get("CODEX_HOME") or (Path.home() / ".codex"))
    now = time.monotonic()
    rollouts: dict[str, Path] = {}
    histories: dict[str, bytes] = {}
    seen_ckeys: set[str] = set()

    for wf_root, prefix in _iter_workflow_roots(scan_targets):
        codex_dir = wf_root / "runtime" / "harnesses" / "codex"
        wf_keys = {str(wf_root), str(wf_root.resolve())}
        owns_native = not is_relocated_session_directory(
            wf_root, read_json_object(wf_root / "runtime" / "workflow.json") or {}
        )
        mem_threads: dict[str, list[str]] = {}
        sub_threads: dict[str, list[str]] = {}
        owned_idx: set[str] = set()
        active_ids: set[str] = set()
        all_ids: list[str] = []

        if codex_dir.is_dir():
            for pat, bucket in (("*.history-ids", mem_threads), ("*.subagent-ids", sub_threads)):
                with suppress(OSError):
                    for fp in sorted(codex_dir.glob(pat)):
                        if (stem := fp.name.split(".", 1)[0]).startswith("member-"):
                            b = bucket.setdefault(stem, [])
                            for tid in _read_id_lines(fp):
                                if tid not in b:
                                    b.append(tid)
                                if tid not in all_ids:
                                    all_ids.append(tid)
            with suppress(OSError):
                for fp in sorted(codex_dir.glob("*.id")):
                    for tid in _read_id_lines(fp):
                        active_ids.add(tid)
                        if tid not in all_ids:
                            all_ids.append(tid)

        for src_map, bucket in ((idx_members, mem_threads), (idx_subs, sub_threads)):
            for (iwf, mname), tids in src_map.items():
                if iwf in wf_keys and mname.startswith("member-"):
                    b = bucket.setdefault(mname.split(".", 1)[0], [])
                    for tid in tids:
                        owned_idx.add(tid)
                        if tid not in b:
                            b.append(tid)

        if not codex_dir.is_dir() and not mem_threads and not sub_threads:
            continue
        rel_codex = f"{prefix}runtime/harnesses/codex"
        for suffix, bucket in ((".history-ids", mem_threads), (".subagent-ids", sub_threads)):
            for stem, tids in sorted(bucket.items()):
                if tids:
                    histories[f"{rel_codex}/{stem}{suffix}"] = ("\n".join(tids) + "\n").encode()
                    for tid in tids:
                        if tid not in all_ids:
                            all_ids.append(tid)

        for tid in all_ids:
            foreign = any(o not in wf_keys for o in owners.get(tid, ()))
            owned_home = next(
                (owned_homes[(wk, tid)] for wk in wf_keys if (wk, tid) in owned_homes), None
            )
            can_native = (
                owns_native
                and not foreign
                and (owned_home is not None or tid in owned_idx or tid in active_ids)
            )
            ckey = f"{rel_codex}:{tid}"
            seen_ckeys.add(ckey)
            rfile: Path | None = None
            if (cached := codex_cache.get(ckey)) is not None:
                cpath, checked_at = cached
                if cpath is not None and cpath.is_file():
                    is_snap = codex_dir.is_dir() and is_inside(cpath, codex_dir)
                    if not (
                        is_snap
                        and can_native
                        and (
                            tid in active_ids
                            or now - checked_at >= CODEX_MISSING_ROLLOUT_RECHECK_SECONDS
                        )
                    ):
                        rfile = cpath
                elif now - checked_at < CODEX_MISSING_ROLLOUT_RECHECK_SECONDS:
                    continue
            if rfile is None:
                homes = [
                    h
                    for h in dict.fromkeys(
                        [
                            *(
                                [owned_home]
                                if owned_home is not None and owns_native and not foreign
                                else []
                            ),
                            *(
                                [default_home]
                                if owns_native
                                and not foreign
                                and (tid in owned_idx or tid in active_ids)
                                else []
                            ),
                            *([codex_dir] if codex_dir.is_dir() else []),
                        ]
                    )
                ]
                rfile = _locate_codex_rollout(tid, homes)
                codex_cache[ckey] = (rfile, now)
            if rfile is not None:
                rollouts[f"{rel_codex}/sessions/{rfile.name}"] = rfile
    for stale_key in [k for k in codex_cache if k not in seen_ckeys]:
        codex_cache.pop(stale_key, None)
    return rollouts, histories


def _collect_external_agy_and_claude_entries(
    scan_targets: Sequence[tuple[Path, str]],
) -> dict[str, Path]:
    state_dir = user_state_dir()
    agy_brains = [
        p
        for p in (
            Path.home() / ".gemini" / "antigravity-cli" / "brain",
            Path.home() / ".gemini" / "antigravity" / "brain",
        )
        if p.is_dir()
    ]
    if (ap := state_dir / "account_profiles" / "antigravity" / "profiles").is_dir():
        with suppress(OSError):
            for pd in sorted(ap.iterdir()):
                for sub in (
                    pd / "brain",
                    pd / ".gemini" / "antigravity-cli" / "brain",
                    pd / ".gemini" / "antigravity" / "brain",
                ):
                    if sub.is_dir() and sub not in agy_brains:
                        agy_brains.append(sub)

    claude_roots: list[Path] = []
    cl_acct = state_dir / "account_profiles" / "claude"
    active_cid = str(
        (read_json_object(cl_acct / "active.json") or {}).get("profile_id") or ""
    ).strip()
    if (
        active_cid
        and active_cid not in ("default", "none")
        and (p := cl_acct / "profiles" / active_cid).is_dir()
    ):
        claude_roots.append(p)
    if (
        (env_cl := os.environ.get("CLAUDE_CONFIG_DIR", "").strip())
        and not is_foreign_os_path(env_cl)
        and (p := safe_expanduser(env_cl)).is_dir()
    ):
        claude_roots.append(p)
    if (def_cl := Path.home() / ".claude").is_dir():
        claude_roots.append(def_cl)
    if (cp := cl_acct / "profiles").is_dir():
        with suppress(OSError):
            claude_roots.extend(d for d in sorted(cp.iterdir()) if d.is_dir())
    claude_roots = list(dict.fromkeys(claude_roots))

    entries: dict[str, Path] = {}
    for wf_root, prefix in _iter_workflow_roots(scan_targets):
        if is_relocated_session_directory(
            wf_root, read_json_object(wf_root / "runtime" / "workflow.json") or {}
        ):
            continue
        agy_dir = wf_root / "runtime" / "harnesses" / "agy"
        if agy_dir.is_dir() and agy_brains:
            seen_pairs: set[tuple[str, str]] = set()
            for pat in ("member-*.history-ids", "member-*.id"):
                with suppress(OSError):
                    for mf in sorted(agy_dir.glob(pat)):
                        if not (stem := mf.name.split(".", 1)[0]).startswith("member-"):
                            continue
                        for cid in _read_id_lines(mf):
                            if (stem, cid) in seen_pairs:
                                continue
                            seen_pairs.add((stem, cid))
                            owned = (
                                agy_dir
                                / "conversations"
                                / stem
                                / cid
                                / ".system_generated"
                                / "logs"
                                / "transcript.jsonl"
                            )
                            best_key = (
                                (owned.stat().st_size, owned.stat().st_mtime_ns)
                                if owned.is_file()
                                else (-1, -1)
                            )
                            best_path: Path | None = None
                            for br in agy_brains:
                                ext = br / cid / ".system_generated" / "logs" / "transcript.jsonl"
                                if not ext.is_file():
                                    continue
                                with suppress(OSError):
                                    if owned.is_file() and os.path.samefile(ext, owned):
                                        continue
                                    st = ext.stat()
                                    if (st.st_size, st.st_mtime_ns) > best_key:
                                        best_key, best_path = (st.st_size, st.st_mtime_ns), ext
                            if best_path is not None:
                                entries[
                                    f"{prefix}runtime/harnesses/agy/conversations/{stem}/{cid}/.system_generated/logs/transcript.jsonl"
                                ] = best_path

        cl_dir = wf_root / "runtime" / "harnesses" / "claude"
        if cl_dir.is_dir():
            bindings: list[tuple[str, dict[str, object]]] = []
            with suppress(OSError):
                for hf in sorted(cl_dir.glob("member-*.history-sessions")):
                    if (stem := hf.name.split(".", 1)[0]).startswith("member-"):
                        for ln in hf.read_text(encoding="utf-8", errors="replace").splitlines():
                            with suppress(ValueError):
                                if isinstance(p := json.loads(ln), dict):
                                    bindings.append((stem, p))
                for sf in sorted(cl_dir.glob("member-*.session")):
                    if (stem := sf.name.split(".", 1)[0]).startswith("member-") and (
                        p := read_json_object(sf)
                    ):
                        bindings.append((stem, p))
            for stem, parsed in bindings:
                cid = str(parsed.get("id") or "").strip()
                if not cid or "/" in cid or "\\" in cid:
                    continue
                raw_prev = parsed.get("previous_transcript_links")
                links = [str(parsed.get("transcript_link") or "").strip()] + [
                    str(x).strip()
                    for x in (raw_prev if isinstance(raw_prev, list) else ())
                    if isinstance(x, str) and x.strip()
                ]
                cands = [
                    safe_expanduser(s)
                    for s in dict.fromkeys(links)
                    if s and not is_foreign_os_path(s)
                ]
                if not (cands and cands[0].is_file()):
                    raw_prof = str(parsed.get("native_profile") or "").strip()
                    profs = (
                        [safe_expanduser(raw_prof)]
                        if raw_prof and not is_foreign_os_path(raw_prof)
                        else []
                    ) + claude_roots
                    for pd in dict.fromkeys(profs):
                        if (pr := pd / "projects").is_dir():
                            with suppress(OSError):
                                cands.extend(sorted(pr.glob(f"*/{cid}.jsonl")))
                owned_cl = cl_dir / "projects" / "agents" / stem / f"{cid}.jsonl"
                best_k = (
                    (owned_cl.stat().st_size, owned_cl.stat().st_mtime_ns)
                    if owned_cl.is_file()
                    else (-1, -1)
                )
                best_cl: Path | None = None
                for c in dict.fromkeys(cands):
                    with suppress(OSError):
                        if c.is_symlink() and not is_inside(c.resolve(), wf_root):
                            continue
                        if not c.is_file() or (
                            owned_cl.is_file() and os.path.samefile(c, owned_cl)
                        ):
                            continue
                        st = c.stat()
                        if (not c.is_symlink() and st.st_nlink > 1) or (
                            st.st_size,
                            st.st_mtime_ns,
                        ) <= best_k:
                            continue
                        best_k, best_cl = (st.st_size, st.st_mtime_ns), c
                if best_cl is not None:
                    entries[
                        f"{prefix}runtime/harnesses/claude/projects/agents/{stem}/{cid}.jsonl"
                    ] = best_cl
    return entries


# ------------------------------------------------------------------
# Framing, SQLite gating/backup, process liveness, and operator intent
# ------------------------------------------------------------------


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


def _emit_delta_frames(
    updates: Mapping[str, str],
    appends: Sequence[tuple[str, str]],
    removed: Sequence[str],
    *,
    initial: bool,
) -> None:
    if not updates and not appends and not removed:
        if initial:
            _emit_frame(
                {
                    "type": "delta",
                    "protocol_version": PROTOCOL_VERSION,
                    "initial": True,
                    "batch_complete": True,
                    "updates": {},
                    "appends": [],
                    "removed": [],
                }
            )
        return
    chunks: list[tuple[dict[str, str], list[tuple[str, str]]]] = []
    cur_u: dict[str, str] = {}
    cur_a: list[tuple[str, str]] = []
    cur_bytes = 0
    for key, blob in updates.items():
        sz = len(key) + len(blob) + 16
        if (cur_u or cur_a) and cur_bytes + sz > MAX_DELTA_FRAME_ENCODED_BYTES:
            chunks.append((cur_u, cur_a))
            cur_u, cur_a, cur_bytes = {}, [], 0
        cur_u[key] = blob
        cur_bytes += sz
    for pair in appends:
        sz = len(pair[0]) + len(pair[1]) + 16
        if (cur_u or cur_a) and cur_bytes + sz > MAX_DELTA_FRAME_ENCODED_BYTES:
            chunks.append((cur_u, cur_a))
            cur_u, cur_a, cur_bytes = {}, [], 0
        cur_a.append(pair)
        cur_bytes += sz
    if cur_u or cur_a or not chunks:
        chunks.append((cur_u, cur_a))
    last_idx = len(chunks) - 1
    for idx, (u_map, a_list) in enumerate(chunks):
        frame: dict[str, object] = {
            "type": "delta",
            "initial": initial and idx == 0,
            "batch_complete": idx == last_idx,
            "updates": u_map,
            "appends": a_list,
            "removed": list(removed) if idx == 0 else [],
        }
        if initial and idx == 0:
            frame["protocol_version"] = PROTOCOL_VERSION
        _emit_frame(frame)


def _is_append_stream_path(parts: Sequence[str]) -> bool:
    if not parts or not parts[-1].endswith(".jsonl"):
        return False
    return (parts[-1] == "activity.jsonl" and len(parts) >= 2 and parts[-2] == "runtime") or (
        len(parts) >= 3 and "harnesses" in parts
    )


def _read_append_chunks(
    full: Path,
    st: os.stat_result,
    prior: tuple[int, int, int, int, int] | None,
) -> tuple[list[bytes], bytes | None, tuple[int, int, int, int, int] | None]:
    file_size = int(st.st_size)
    sig_head = (int(st.st_dev), int(st.st_ino))
    if (
        prior is not None
        and prior[:2] == sig_head
        and prior[2] == file_size
        and prior[3] == int(st.st_mtime_ns)
    ):
        return [], None, None
    try:
        with full.open("rb") as fh:
            if prior is not None and prior[:2] == sig_head and file_size > prior[2]:
                start_offset = prior[2]
                prefix_len = min(256, start_offset)
                head_crc = zlib.crc32(fh.read(prefix_len)) if prefix_len > 0 else 0
                if head_crc == prior[4]:
                    fh.seek(start_offset)
                    delta_chunks: list[bytes] = []
                    pos = start_offset
                    while chunk := fh.read(APPEND_STREAM_CHUNK_BYTES):
                        delta_chunks.append(chunk)
                        pos += len(chunk)
                    return delta_chunks, None, (*sig_head, pos, int(st.st_mtime_ns), head_crc)
            fh.seek(0)
            raw = fh.read()
            return (
                [],
                raw,
                (*sig_head, len(raw), int(st.st_mtime_ns), zlib.crc32(raw[:256]) if raw else 0),
            )
    except OSError:
        return [], None, None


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
        with suppress(OSError), full.open("rb") as fh:
            fh.seek(max(0, size - WORKFLOW_LOG_TAIL_BYTE_CAP))
            return fh.read()
        return None
    if size > MAX_SYNCED_FILE_BYTES:
        return None
    with suppress(OSError):
        return full.read_bytes()
    return None


def _read_codex_index() -> tuple[
    dict[tuple[str, str], Path],
    dict[str, set[str]],
    dict[tuple[str, str], list[str]],
    dict[tuple[str, str], list[str]],
]:
    global _CODEX_INDEX_CACHE
    idx_file = user_state_dir() / "sessions.sqlite3"
    if not idx_file.is_file():
        return {}, {}, {}, {}
    sig: tuple[int, ...] | None = None
    with suppress(OSError):
        st = idx_file.stat()
        wal = idx_file.with_name(f"{idx_file.name}-wal")
        wst = wal.stat() if wal.is_file() else None
        sig = (
            int(st.st_mtime_ns),
            int(st.st_size),
            int(wst.st_mtime_ns) if wst else 0,
            int(wst.st_size) if wst else 0,
        )
    if (
        _CODEX_INDEX_CACHE is not None
        and _CODEX_INDEX_CACHE[0] == idx_file
        and _CODEX_INDEX_CACHE[1] == sig
    ):
        return _CODEX_INDEX_CACHE[2]
    owned_homes: dict[tuple[str, str], Path] = {}
    owners: dict[str, set[str]] = {}
    members: dict[tuple[str, str], list[str]] = {}
    subs: dict[tuple[str, str], list[str]] = {}
    with (
        suppress(sqlite3.Error, OSError),
        closing(sqlite3.connect(read_only_sqlite_uri(idx_file), uri=True, timeout=3.0)) as conn,
    ):
        with closing(conn.execute("SELECT name FROM sqlite_master WHERE type='table'")) as tc:
            tables = {str(r[0]) for r in tc.fetchall()}
        if "codex_threads" in tables:
            with closing(
                conn.execute(
                    "SELECT workflow_dir, member_name, thread_id, codex_home, is_subagent "
                    "FROM codex_threads"
                )
            ) as cur:
                for wf_dir, mname, tid, chome, is_sub in cur.fetchall():
                    wf_s, m_s, t_s = str(wf_dir or ""), str(mname or ""), str(tid or "")
                    if not wf_s or not t_s:
                        continue
                    owners.setdefault(t_s, set()).add(wf_s)
                    if isinstance(chome, str) and chome.strip() and not is_foreign_os_path(chome):
                        owned_homes[(wf_s, t_s)] = safe_expanduser(chome.strip())
                    lst = (subs if is_sub else members).setdefault((wf_s, m_s), [])
                    if t_s not in lst:
                        lst.append(t_s)
    result = (owned_homes, owners, members, subs)
    _CODEX_INDEX_CACHE = (idx_file, sig, result)
    return result


def _locate_codex_rollout(thread_id: str, homes: Sequence[Path]) -> Path | None:
    pattern = f"*{thread_id}.jsonl"
    for home in homes:
        if (sess_root := home / "sessions").is_dir():
            with suppress(OSError):
                for match in sorted(sess_root.rglob(pattern), reverse=True):
                    if match.is_file():
                        return match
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
    try:
        import psutil

        from forersi.utils.process import process_create_time

        proc = psutil.Process(pid)
        if not proc.is_running() or proc.status() in (psutil.STATUS_ZOMBIE, psutil.STATUS_DEAD):
            return False
        return expected is None or abs(process_create_time(proc) - expected) <= 2.0
    except ImportError:
        pass
    except Exception:
        return False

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
    bindings = _read_session_bindings()
    out_dir = (
        safe_expanduser(explicit_out).resolve()
        if explicit_out
        else (Path.cwd() / "outputs").resolve()
    )
    sessions: dict[str, tuple[str, str, str]] = {}

    def _add(name: str, sdir: Path) -> None:
        if (
            name in sessions
            or (rec := read_json_object(sdir / "runtime" / "workflow.json")) is None
        ):
            return
        _, state = _reconcile_record(rec, session_directory=sdir)
        sessions[name] = (
            str(rec.get("workflow_name") or "task-default"),
            state,
            "live" if state == "running" else "idle",
        )

    if out_dir.is_dir():
        with suppress(OSError):
            for entry in sorted(out_dir.iterdir()):
                _add(entry.name, entry)
    for name, bdir in bindings.items():
        _add(name, bdir / name)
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
            src.backup(dst)
        return tmp_path.read_bytes()
    except (sqlite3.Error, OSError):
        return None
    finally:
        if tmp_path is not None:
            with suppress(OSError):
                tmp_path.unlink(missing_ok=True)


def _write_atomic_bytes_exclusive(dest: Path, data: bytes) -> None:
    dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | int(getattr(os, "O_BINARY", 0))
    try:
        fd = os.open(str(dest), flags, 0o600)
    except OSError as error:
        if isinstance(error, FileExistsError) or error.errno == errno.EEXIST:
            raise RuntimeError(f"File already exists: {dest.name}") from error
        raise
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
    except BaseException:
        with suppress(OSError):
            dest.unlink(missing_ok=True)
        raise


def extract_operator_intent_update(
    previous_bytes: bytes | None, current_bytes: bytes
) -> tuple[str, str]:
    """Derive `(source, summary)` for the newly added section in an updated `operator_intent.md`."""
    cur_text = current_bytes.decode("utf-8", errors="replace")
    prev_text = previous_bytes.decode("utf-8", errors="replace") if previous_bytes else ""

    def _split(text: str) -> list[tuple[str, str]]:
        out: list[tuple[str, str]] = []
        for chunk in _INTENT_BLOCK_RE.split(text):
            if stripped := chunk.strip():
                head, _, body = stripped.partition("\n")
                if (m := _INTENT_HEADING_RE.match(head.strip())) is not None:
                    out.append((m.group(1).strip(), body.strip()))
        return out

    prev_bodies = {" ".join(body.split()) for _, body in _split(prev_text)}
    if new_blocks := [
        (s, b) for s, b in _split(cur_text) if " ".join(b.split()) not in prev_bodies
    ]:
        src, body = new_blocks[-1]
        if "### User request" in body:
            after = body.split("### User request", 1)[1]
            sub = _INTENT_SUBHEADING_RE.search(after)
            summary = (after[: sub.start()] if sub is not None else after).strip()
        else:
            summary = body.strip()
        if summary:
            return src or "Operator intent update (TUI)", summary

    prev_lines = {ln.strip() for ln in prev_text.splitlines() if ln.strip()}
    if added := [
        ln.strip() for ln in cur_text.splitlines() if ln.strip() and ln.strip() not in prev_lines
    ]:
        return "Operator intent update (TUI)", "\n".join(added[:8])
    return "Operator intent update (TUI)", ""


def _split_intent_raw_blocks(text: str) -> list[str]:
    return [chunk.strip() for chunk in _INTENT_BLOCK_RE.split(text) if chunk.strip()]


def _intent_block_signature(block: str) -> str:
    return " ".join(block.split())


def extract_operator_intent_appended_bytes(
    previous_bytes: bytes | None, current_bytes: bytes
) -> bytes | None:
    """Return newly appended `operator_intent.md` bytes/sections relative to `previous_bytes`, if any."""
    if not current_bytes or current_bytes == previous_bytes:
        return None
    if not previous_bytes:
        return current_bytes
    if current_bytes.startswith(previous_bytes):
        tail = current_bytes[len(previous_bytes) :]
        return tail if tail.strip() else None
    prev_text = previous_bytes.decode("utf-8", errors="replace")
    cur_text = current_bytes.decode("utf-8", errors="replace")
    prev_sigs = {_intent_block_signature(b) for b in _split_intent_raw_blocks(prev_text)}
    added_blocks = [
        block
        for block in _split_intent_raw_blocks(cur_text)
        if _INTENT_HEADING_RE.match(block.partition("\n")[0].strip()) is not None
        and _intent_block_signature(block) not in prev_sigs
    ]
    if not added_blocks:
        return None
    return ("\n\n".join(added_blocks) + "\n").encode("utf-8")


def _append_missing_intent_blocks(base_bytes: bytes, addition_bytes: bytes) -> bytes:
    """Append `addition_bytes` onto `base_bytes` without duplicating existing blocks."""
    base_text = base_bytes.decode("utf-8", errors="replace")
    add_text = addition_bytes.decode("utf-8", errors="replace").strip()
    if not add_text:
        return base_bytes
    existing_sigs = {_intent_block_signature(b) for b in _split_intent_raw_blocks(base_text)}
    add_blocks = _split_intent_raw_blocks(add_text)
    if add_blocks and all(
        _INTENT_HEADING_RE.match(b.partition("\n")[0].strip()) is not None for b in add_blocks
    ):
        missing = [b for b in add_blocks if _intent_block_signature(b) not in existing_sigs]
        if not missing:
            return base_bytes
        merged_tail = "\n\n".join(missing)
    else:
        if _intent_block_signature(add_text) in _intent_block_signature(base_text):
            return base_bytes
        merged_tail = add_text
    if not base_text.strip():
        return (merged_tail + "\n").encode("utf-8")
    return f"{base_text.rstrip()}\n\n{merged_tail}\n".encode()


def merge_operator_intent_bytes(
    base_bytes: bytes | None, local_bytes: bytes, remote_bytes: bytes
) -> bytes:
    """Merge concurrent `operator_intent.md` edits without blindly overwriting either side."""
    if local_bytes == remote_bytes:
        return remote_bytes
    if base_bytes == remote_bytes:
        return local_bytes
    if base_bytes == local_bytes:
        return remote_bytes
    appended = extract_operator_intent_appended_bytes(base_bytes, local_bytes)
    if appended:
        return _append_missing_intent_blocks(remote_bytes, appended)
    # Non-additive local divergence while remote also changed: preserve remote content and
    # retain any local `## [...]` entries that remote does not yet have.
    remote_sigs = {
        _intent_block_signature(b)
        for b in _split_intent_raw_blocks(remote_bytes.decode("utf-8", errors="replace"))
    }
    extra_local = [
        block
        for block in _split_intent_raw_blocks(local_bytes.decode("utf-8", errors="replace"))
        if _INTENT_HEADING_RE.match(block.partition("\n")[0].strip()) is not None
        and _intent_block_signature(block) not in remote_sigs
    ]
    if extra_local:
        return _append_missing_intent_blocks(
            remote_bytes, ("\n\n".join(extra_local) + "\n").encode("utf-8")
        )
    return remote_bytes


def _apply_remote_operator_intent(
    target_dir: Path,
    incoming: bytes,
    *,
    source: str = "",
    summary: str = "",
    base_sha256: str | None = None,
    appended_bytes: bytes | None = None,
) -> None:
    """Persist `operator_intent.md` safely (CAS + additive merge), bump revision, and enqueue notice."""
    intent_path = target_dir / "operator_intent.md"
    lock_path = target_dir / WorkflowConfig.RUNTIME_DIR_NAME / ".operator-intent.lock"
    with exclusive_file_lock(lock_path):
        prev_bytes = intent_path.read_bytes() if intent_path.is_file() else None
        if prev_bytes == incoming:
            return
        current_sha = hashlib.sha256(prev_bytes).hexdigest() if prev_bytes is not None else ""
        if base_sha256 is not None and base_sha256 != current_sha and prev_bytes is not None:
            # Remote `operator_intent.md` changed concurrently since the client's synced baseline:
            # never blindly overwrite the newer remote file.
            if appended_bytes:
                merged = _append_missing_intent_blocks(prev_bytes, appended_bytes)
            elif summary:
                stamp = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%SZ")
                heading_source = source or "Operator intent update (TUI)"
                block = f"## [{stamp}] {heading_source}\n\n### User request\n{summary}\n".encode()
                merged = _append_missing_intent_blocks(prev_bytes, block)
            else:
                raise RuntimeError(
                    "operator_intent.md changed on remote; refusing blind overwrite of newer version."
                )
            if merged == prev_bytes:
                return
            final_bytes = merged
        else:
            final_bytes = incoming
        write_private_bytes(intent_path, final_bytes)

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

    derived_source, derived_summary = extract_operator_intent_update(prev_bytes, final_bytes)
    queue_path = (
        target_dir / WorkflowConfig.RUNTIME_DIR_NAME / "workflow" / "coordinator_events.jsonl"
    )
    row = {
        "event_id": uuid.uuid4().hex[:12],
        "kind": "intent_notice",
        "source": source or derived_source or "Operator intent update (TUI)",
        "summary": summary or derived_summary or "Operator updated operator_intent.md remotely.",
        "candidate_id": None,
        "coalesce_key": "",
        "relay_to_team": True,
        "metadata": {},
        "created_at_utc": datetime.now(UTC).isoformat(),
    }
    line = json.dumps(row, ensure_ascii=False) + "\n"
    with exclusive_file_lock(queue_path.with_suffix(".lock")):
        prior = queue_path.read_text(encoding="utf-8") if queue_path.is_file() else ""
        write_private_bytes(
            queue_path,
            (f"{prior.rstrip()}\n{line}" if prior.strip() else line).encode("utf-8"),
        )


if __name__ == "__main__":
    cli_main()
