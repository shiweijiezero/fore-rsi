# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Cross-platform background process flags, tree termination, PID timestamps, and line reads."""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import threading
from collections.abc import AsyncIterator
from contextlib import suppress
from typing import Any, Protocol

import psutil

__all__ = [
    "BACKGROUND_PROCESS_FLAGS",
    "CloseableProcessJob",
    "is_pid_alive",
    "iter_stream_lines",
    "process_create_time",
    "read_stream_line",
    "reap_detached_popen_in_background",
    "terminate_local_pid_tree",
    "terminate_process_tree",
]

BACKGROUND_PROCESS_FLAGS = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0


class CloseableProcessJob(Protocol):
    """Protocol for Win32 kill-on-close process job handles (`WindowsProcessJob`)."""

    def close(self) -> None:
        """Close the job handle and terminate all contained processes."""


def is_pid_alive(pid: int | None) -> bool:
    """Return `True` when local `pid` exists and has not exited."""
    if pid is None or isinstance(pid, bool) or pid <= 0:
        return False
    try:
        return psutil.pid_exists(pid)
    except PermissionError:
        return True
    except (OSError, ValueError, OverflowError):
        return False


async def _run_windows_taskkill_tree(pid: int, *, timeout: float = 2.5) -> None:
    with suppress(OSError):
        killer = await asyncio.create_subprocess_exec(
            "taskkill",
            "/T",
            "/F",
            "/PID",
            str(pid),
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
        with suppress(TimeoutError, OSError):
            async with asyncio.timeout(timeout):
                await killer.wait()


def reap_detached_popen_in_background(process: subprocess.Popen[Any]) -> None:
    """Reap a detached `subprocess.Popen` child on a daemon thread so it never lingers as `<defunct>`.

    Called after spawning detached helper subprocesses (host launch, quota watcher, host guardian,
    session resume) from long-lived host processes so exited children are immediately collected
    without waiting for Python's `subprocess._active` cleanup on a future `Popen`.
    """
    if process.poll() is not None:
        return

    def _wait_and_reap() -> None:
        with suppress(OSError):
            process.wait()

    threading.Thread(
        target=_wait_and_reap,
        name=f"forersi-reap-{process.pid}",
        daemon=True,
    ).start()


def _snapshot_descendant_tree(
    pid: int,
    *,
    host_pid: int,
    host_pgid: int,
) -> tuple[dict[int, psutil.Process], set[int]]:
    """Collect recursive `psutil` descendants of `pid` and any separate POSIX process group IDs."""
    seen_children: dict[int, psutil.Process] = {}
    extra_pgids: set[int] = set()
    with suppress(psutil.Error, OSError):
        for child in psutil.Process(pid).children(recursive=True):
            if child.pid == host_pid:
                continue
            seen_children.setdefault(child.pid, child)
            if sys.platform != "win32":
                with suppress(ProcessLookupError, PermissionError, OSError):
                    child_pgid = os.getpgid(child.pid)
                    if child_pgid > 0 and child_pgid != host_pgid and child_pgid != pid:
                        extra_pgids.add(child_pgid)
    return seen_children, extra_pgids


def _close_asyncio_subprocess_transport(process: asyncio.subprocess.Process) -> None:
    """Close `process`'s underlying asyncio transport pipes to unblock `BaseSubprocessTransport._try_finish`."""
    if process.stdin is not None:
        with suppress(OSError):
            if not process.stdin.is_closing():
                process.stdin.close()
    transport = getattr(process, "_transport", None)
    if transport is not None:
        with suppress(OSError, RuntimeError):
            transport.close()


async def _reap_asyncio_process(
    process: asyncio.subprocess.Process,
    *,
    wait_timeout: float = 0.5,
) -> None:
    """Await `process.wait()` with a pipe-closing fallback so orphaned FD holders never hang reaping.

    In Python 3.13 `asyncio.BaseSubprocessTransport`, `_try_finish()` does not resolve `_exit_waiters`
    until every pipe transport (`stdin`/`stdout`/`stderr`) disconnects, even after the leader PID has
    already exited and been reaped. If `process.wait()` does not finish within `wait_timeout` after
    termination, closing the transport disconnects our read ends of the pipes so `_try_finish()`
    completes immediately while the event loop's child watcher still reaps the leader cleanly.
    """
    try:
        async with asyncio.timeout(max(0.05, wait_timeout)):
            await process.wait()
        return
    except TimeoutError:
        pass
    _close_asyncio_subprocess_transport(process)
    with suppress(TimeoutError, OSError, ProcessLookupError):
        async with asyncio.timeout(1.0):
            await process.wait()


async def terminate_local_pid_tree(
    pid: int | None,
    *,
    grace_seconds: float = 1.5,
) -> bool:
    """Terminate a detached local `pid` and its recursive children across macOS, Linux, and Windows."""
    host_pid = os.getpid()
    if pid is None or pid <= 0 or pid == host_pid or not is_pid_alive(pid):
        return True

    host_pgid = -1
    if sys.platform != "win32":
        with suppress(ProcessLookupError, PermissionError, OSError):
            host_pgid = os.getpgid(host_pid)

    seen_children, extra_pgids = await asyncio.to_thread(
        _snapshot_descendant_tree,
        pid,
        host_pid=host_pid,
        host_pgid=host_pgid,
    )
    root_proc: psutil.Process | None = None
    with suppress(psutil.Error, OSError):
        root_proc = psutil.Process(pid)

    is_safe_pgrp_leader = False
    if sys.platform != "win32":
        with suppress(ProcessLookupError, PermissionError, OSError):
            is_safe_pgrp_leader = os.getpgid(pid) == pid and os.getpgid(pid) != host_pgid

    if grace_seconds > 0:
        if sys.platform != "win32":
            with suppress(ProcessLookupError, PermissionError, OSError):
                (os.killpg if is_safe_pgrp_leader else os.kill)(pid, signal.SIGTERM)
            for child_pgid in extra_pgids:
                with suppress(ProcessLookupError, PermissionError, OSError):
                    os.killpg(child_pgid, signal.SIGTERM)
        elif root_proc is not None:
            with suppress(psutil.Error, OSError):
                root_proc.terminate()
        for child in seen_children.values():
            with suppress(psutil.Error, OSError):
                child.terminate()
        if wait_targets := [
            *seen_children.values(),
            *([root_proc] if root_proc is not None else []),
        ]:
            with suppress(psutil.Error, OSError):
                await asyncio.to_thread(psutil.wait_procs, wait_targets, timeout=grace_seconds)

    if is_pid_alive(pid) or any(is_pid_alive(cid) for cid in seen_children):
        extra_children, more_pgids = await asyncio.to_thread(
            _snapshot_descendant_tree,
            pid,
            host_pid=host_pid,
            host_pgid=host_pgid,
        )
        seen_children.update(extra_children)
        extra_pgids.update(more_pgids)
        if sys.platform == "win32":
            await _run_windows_taskkill_tree(pid, timeout=2.5)
        else:
            with suppress(ProcessLookupError, PermissionError, OSError):
                (os.killpg if is_safe_pgrp_leader else os.kill)(pid, signal.SIGKILL)
            for child_pgid in extra_pgids:
                with suppress(ProcessLookupError, PermissionError, OSError):
                    os.killpg(child_pgid, signal.SIGKILL)
        for child in seen_children.values():
            with suppress(psutil.Error, OSError):
                child.kill()
        if wait_targets := [
            *seen_children.values(),
            *([root_proc] if root_proc is not None else []),
        ]:
            with suppress(psutil.Error, OSError):
                await asyncio.to_thread(psutil.wait_procs, wait_targets, timeout=0.5)
    return not is_pid_alive(pid)


async def terminate_process_tree(
    process: asyncio.subprocess.Process,
    *,
    timeout: float = 0.8,
    job: CloseableProcessJob | None = None,
    assume_pgrp_leader: bool = False,
) -> None:
    """Terminate `process` and all descendant tool/subagent processes across macOS, Linux, and Windows.

    Called by `CodexAppServer.close`, `terminate_ephemeral_tree`, and `AgentRuntime` mid-turn
    preemption / kick handlers. Captures recursive descendants and any child-created POSIX process
    groups off the event loop before signalling `process` so `setsid` tool shells and reparented
    children are still reaped, and bounds `process.wait()` with a transport-close fallback so
    leaked pipe FDs never hang teardown.

    Termination flow:
        off-loop snapshot descendants & child PGIDs
            --> `timeout > 0`? graceful `SIGTERM` (leader PGID + child PGIDs + leader)
                --> await `process.wait()` up to `timeout`
            --> `finally`: close Win32 `job` / `taskkill /T /F` on Windows or `SIGKILL` all PGIDs
                --> kill all captured & newly spawned descendants
                --> pipe-safe `_reap_asyncio_process(process)` & brief off-loop `wait_procs`
    """
    if job is not None and timeout <= 0:
        with suppress(OSError):
            job.close()
        if process.returncode is None:
            with suppress(ProcessLookupError, OSError):
                process.kill()
        with suppress(BaseException):
            await _reap_asyncio_process(process)
        return

    pid = process.pid
    host_pid = os.getpid()
    host_pgid = -1
    is_pgrp_leader = False
    if sys.platform != "win32":
        with suppress(ProcessLookupError, PermissionError, OSError):
            host_pgid = os.getpgid(host_pid)
        try:
            is_pgrp_leader = os.getpgid(pid) == pid and pid != host_pgid
        except ProcessLookupError:
            # POSIX retains a process group ID until its last surviving member exits, so a
            # leader launched with `start_new_session=True` can safely reap orphaned descendants
            # via `os.killpg(pid, SIGKILL)` even after the leader itself was already reaped.
            is_pgrp_leader = assume_pgrp_leader and pid > 0 and pid != host_pgid
        except (PermissionError, OSError):
            is_pgrp_leader = False

    seen_children: dict[int, psutil.Process] = {}
    extra_pgids: set[int] = set()
    if process.returncode is None:
        seen_children, extra_pgids = await asyncio.to_thread(
            _snapshot_descendant_tree,
            pid,
            host_pid=host_pid,
            host_pgid=host_pgid,
        )

    waited_grace = False
    try:
        if process.returncode is None and timeout > 0:
            waited_grace = True
            if sys.platform != "win32":
                if is_pgrp_leader:
                    with suppress(ProcessLookupError, PermissionError, OSError):
                        os.killpg(pid, signal.SIGTERM)
                for child_pgid in extra_pgids:
                    with suppress(ProcessLookupError, PermissionError, OSError):
                        os.killpg(child_pgid, signal.SIGTERM)
            with suppress(ProcessLookupError, OSError):
                process.terminate()
            for child in seen_children.values():
                with suppress(psutil.Error, OSError):
                    child.terminate()
            with suppress(TimeoutError, ProcessLookupError, OSError):
                async with asyncio.timeout(timeout):
                    await process.wait()
    finally:
        if process.returncode is None and waited_grace:
            more_children, more_pgids = await asyncio.to_thread(
                _snapshot_descendant_tree,
                pid,
                host_pid=host_pid,
                host_pgid=host_pgid,
            )
            seen_children.update(more_children)
            extra_pgids.update(more_pgids)
        if job is not None:
            with suppress(OSError):
                job.close()
        if sys.platform == "win32":
            if process.returncode is None or seen_children:
                await _run_windows_taskkill_tree(pid, timeout=2.0)
        else:
            if is_pgrp_leader:
                with suppress(ProcessLookupError, PermissionError, OSError):
                    os.killpg(pid, signal.SIGKILL)
            for child_pgid in extra_pgids:
                with suppress(ProcessLookupError, PermissionError, OSError):
                    os.killpg(child_pgid, signal.SIGKILL)

        for child in seen_children.values():
            with suppress(psutil.Error, OSError):
                child.kill()
        if process.returncode is None:
            with suppress(ProcessLookupError, OSError):
                process.kill()
        with suppress(BaseException):
            await _reap_asyncio_process(process)
        if seen_children:
            with suppress(psutil.Error, OSError):
                await asyncio.to_thread(
                    psutil.wait_procs,
                    list(seen_children.values()),
                    timeout=0.3,
                )


def process_create_time(process: psutil.Process) -> float:
    """Return an NTP- and sleep-invariant creation timestamp for `process`.

    On macOS, Darwin's `kinfo_proc` creation timestamp (`p_starttime`) is fixed at fork time,
    whereas `sysctl kern.boottime` shifts across background NTP clock adjustments (`timed`) and
    sleep/wake cycles. `psutil` captures `INIT_BOOT_TIME` once at import time and adds
    `boot_time() - INIT_BOOT_TIME` inside `Process.create_time()` whenever `abs(diff) >= 1`,
    causing long-lived viewers or hosts started before a `kern.boottime` shift to compute an
    offset timestamp that mismatches `runtime/workflow.json`. Reading
    `_proc.create_time(monotonic=True)` on Darwin returns the unadjusted kernel `p_starttime`
    directly.
    """
    if sys.platform == "darwin":
        raw_proc = getattr(process, "_proc", None)
        raw_create_time = getattr(raw_proc, "create_time", None)
        if callable(raw_create_time):
            try:
                return float(raw_create_time(monotonic=True))
            except TypeError:
                pass
    return float(process.create_time())


async def read_stream_line(
    stream: asyncio.StreamReader,
    *,
    max_line_bytes: int | None = None,
) -> bytes:
    """Read one newline-terminated line from `stream` without `StreamReader.readline`'s 64 KiB cap.

    Drains `LimitOverrunError.consumed` prefix slices directly from `stream`'s internal buffer so
    arbitrarily large JSON-RPC / SSH sync lines succeed without discarding pipelined follow-up
    lines already buffered in `stream`.

    Read flow:
        loop `stream.readuntil(b"\\n")`
            +-- delimiter matched    --> enforce optional `max_line_bytes` --> return complete line
            +-- `LimitOverrunError`  --> `stream.read(consumed)` prefix --> accumulate & continue
            +-- `IncompleteReadError`--> return `b""` on clean EOF or final unterminated tail
    """
    chunks: list[bytes] = []
    accumulated_bytes = 0
    while True:
        try:
            tail_chunk = await stream.readuntil(b"\n")
            accumulated_bytes += len(tail_chunk)
            if max_line_bytes is not None and accumulated_bytes > max_line_bytes:
                raise RuntimeError(
                    f"Stream line exceeded {max_line_bytes} bytes without newline terminator."
                )
            if not chunks:
                return tail_chunk
            chunks.append(tail_chunk)
            return b"".join(chunks)
        except asyncio.IncompleteReadError as incomplete_error:
            if not chunks and not incomplete_error.partial:
                return b""
            chunks.append(incomplete_error.partial)
            accumulated_bytes += len(incomplete_error.partial)
            if max_line_bytes is not None and accumulated_bytes > max_line_bytes:
                raise RuntimeError(
                    f"Stream line exceeded {max_line_bytes} bytes before stream EOF."
                ) from None
            return b"".join(chunks)
        except asyncio.LimitOverrunError as overrun_error:
            prefix_chunk = await stream.read(overrun_error.consumed)
            if not prefix_chunk:
                return b"".join(chunks)
            chunks.append(prefix_chunk)
            accumulated_bytes += len(prefix_chunk)
            if max_line_bytes is not None and accumulated_bytes > max_line_bytes:
                raise RuntimeError(
                    f"Stream line exceeded {max_line_bytes} bytes without newline terminator."
                ) from None


async def iter_stream_lines(
    stream: asyncio.StreamReader,
    *,
    read_timeout: float | None = None,
    chunk_size: int = 65_536,
) -> AsyncIterator[bytes]:
    """Yield newline-delimited byte lines from `stream` without buffer caps, enforcing optional idle timeout.

    Called by headless CLI adapters (`claude`, `agy`) to consume arbitrarily large NDJSON stdout
    frames while aborting promptly if a subprocess stalls without emitting output for `read_timeout`
    seconds. Yields any non-empty trailing partial line before EOF.
    """
    buffer = bytearray()
    while True:
        read_coro = stream.read(chunk_size)
        chunk = (
            await asyncio.wait_for(read_coro, timeout=read_timeout)
            if read_timeout is not None
            else await read_coro
        )
        if not chunk:
            break
        buffer.extend(chunk)
        while (newline_index := buffer.find(b"\n")) != -1:
            line = bytes(buffer[:newline_index])
            del buffer[: newline_index + 1]
            yield line
    if buffer:
        yield bytes(buffer)
