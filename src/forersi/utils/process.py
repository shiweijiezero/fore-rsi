# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Cross-platform background process flags, tree termination, PID timestamps, and line reads."""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
from collections.abc import AsyncIterator, Coroutine, Sequence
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
    "shield_async_cleanup",
    "terminate_local_pid_tree_sync",
    "terminate_process_tree",
    "wrap_windows_batch_command",
]

BACKGROUND_PROCESS_FLAGS = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
_CREATE_TIME_TOLERANCE_SECONDS = 1.0


def wrap_windows_batch_command(command: Sequence[str]) -> list[str]:
    """Wrap `.cmd`/`.bat` entrypoints with `cmd.exe /d /c` on Windows for `subprocess.run` safety."""
    argv = [str(part) for part in command]
    if os.name == "nt" and argv and argv[0].lower().endswith((".cmd", ".bat")):
        comspec = os.environ.get("COMSPEC", "cmd.exe")
        return [comspec, "/d", "/c", *argv]
    return argv


class CloseableProcessJob(Protocol):
    """Protocol for Win32 kill-on-close process job handles (`WindowsProcessJob`)."""

    def close(self) -> None:
        """Close the job handle and terminate all contained processes."""


def is_pid_alive(pid: int | None) -> bool:
    """Return `True` when local `pid` exists and has not exited (treats POSIX zombies as dead)."""
    if pid is None or isinstance(pid, bool) or pid <= 0:
        return False
    try:
        proc = psutil.Process(pid)
        return proc.status() != psutil.STATUS_ZOMBIE
    except (psutil.NoSuchProcess, psutil.ZombieProcess):
        return False
    except (psutil.AccessDenied, PermissionError):
        return True
    except (psutil.Error, OSError, ValueError, OverflowError):
        return False


async def _run_windows_taskkill_tree(pid: int, *, timeout: float = 2.5) -> None:
    killer: asyncio.subprocess.Process | None = None
    try:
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
        async with asyncio.timeout(timeout):
            await killer.wait()
    except (TimeoutError, OSError):
        pass
    finally:
        if killer is not None and killer.returncode is None:
            with suppress(ProcessLookupError, OSError):
                killer.kill()
            await _reap_process_shielded(killer, timeout=1.0)


def _reap_direct_posix_child(
    pid: int,
    *,
    proc: psutil.Process | None = None,
) -> None:
    """Non-blockingly reap a direct POSIX child `pid` so zero `<defunct>` zombies linger."""
    if sys.platform == "win32" or pid <= 0:
        return
    host_pid = os.getpid()
    try:
        target = proc if proc is not None else psutil.Process(pid)
        if proc is not None and not target.is_running():
            return
        if target.ppid() != host_pid:
            return
    except (psutil.Error, OSError):
        return
    with suppress(ChildProcessError, OSError):
        os.waitpid(pid, os.WNOHANG)


def _capture_create_time(proc: psutil.Process) -> float | None:
    with suppress(psutil.Error, OSError):
        return process_create_time(proc)
    return None


def _pid_reused_by_other(pid: int, expected_create_time: float | None) -> bool:
    """Return `True` when `pid` is now held by a different process than `expected_create_time`."""
    if expected_create_time is None:
        return False
    try:
        actual = process_create_time(psutil.Process(pid))
    except (psutil.NoSuchProcess, psutil.ZombieProcess):
        return False
    except (psutil.Error, OSError):
        return True
    return abs(actual - expected_create_time) > _CREATE_TIME_TOLERANCE_SECONDS


def _is_same_live_process(pid: int, expected_create_time: float | None) -> bool:
    """Return `True` when `pid` is still alive and matches `expected_create_time` (if given)."""
    if pid <= 0:
        return False
    try:
        proc = psutil.Process(pid)
        if proc.status() == psutil.STATUS_ZOMBIE:
            return False
        if expected_create_time is not None:
            return (
                abs(process_create_time(proc) - expected_create_time)
                <= _CREATE_TIME_TOLERANCE_SECONDS
            )
        return True
    except (psutil.NoSuchProcess, psutil.ZombieProcess):
        return False
    except (psutil.AccessDenied, PermissionError):
        return expected_create_time is None
    except (psutil.Error, OSError, ValueError, OverflowError):
        return False


def _snapshot_descendants_sync(
    root_pid: int,
    root_create_time: float | None,
    host_pid: int,
    existing_children: Sequence[tuple[psutil.Process, float | None]],
    *,
    include_root: bool = True,
) -> dict[int, tuple[psutil.Process, float | None]]:
    """Collect recursive descendants and their creation times off the event loop, skipping reused PIDs."""
    discovered: dict[int, tuple[psutil.Process, float | None]] = {}
    roots: list[psutil.Process] = []
    if include_root and root_pid > 0 and not _pid_reused_by_other(root_pid, root_create_time):
        with suppress(psutil.Error, OSError):
            roots.append(psutil.Process(root_pid))
    for child, child_create_time in existing_children:
        if not _pid_reused_by_other(child.pid, child_create_time):
            roots.append(child)
    for parent in roots:
        with suppress(psutil.Error, OSError):
            for child in parent.children(recursive=True):
                if child.pid != host_pid and child.pid not in discovered:
                    discovered[child.pid] = (child, _capture_create_time(child))
    return discovered


def _signal_posix_groups(
    targets: Sequence[tuple[int, float | None]],
    sig: signal.Signals,
    *,
    host_pgid: int | None,
) -> None:
    """Send `sig` to each safe non-host process group containing `targets`, guarding PID reuse."""
    if sys.platform == "win32":
        return
    signalled_pgids: set[int] = set()
    for target_pid, expected_create_time in targets:
        if target_pid <= 0:
            continue
        if expected_create_time is not None:
            try:
                live_proc = psutil.Process(target_pid)
                actual_create_time = process_create_time(live_proc)
            except (psutil.Error, OSError):
                continue
            if abs(actual_create_time - expected_create_time) > _CREATE_TIME_TOLERANCE_SECONDS:
                continue
        pgid: int | None = None
        with suppress(ProcessLookupError, PermissionError, OSError):
            pgid = os.getpgid(target_pid)
        if pgid is not None and pgid > 0 and pgid != host_pgid and pgid not in signalled_pgids:
            signalled_pgids.add(pgid)
            with suppress(ProcessLookupError, PermissionError, OSError):
                os.killpg(pgid, sig)


def _run_windows_taskkill_tree_sync(pid: int, *, timeout: float = 2.5) -> None:
    with suppress(OSError, subprocess.SubprocessError):
        subprocess.run(
            ["taskkill", "/T", "/F", "/PID", str(pid)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=timeout,
            check=False,
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )


def terminate_local_pid_tree_sync(
    pid: int | None,
    *,
    grace_seconds: float = 1.5,
    expected_create_time: float | None = None,
) -> bool:
    """Synchronously terminate a detached local `pid` and its recursive children with zero zombies."""
    host_pid = os.getpid()
    if pid is None or isinstance(pid, bool) or pid <= 0 or pid == host_pid:
        return True

    root_proc: psutil.Process | None = None
    root_create_time: float | None = expected_create_time
    try:
        candidate = psutil.Process(pid)
        actual_create_time = process_create_time(candidate)
    except (psutil.NoSuchProcess, psutil.ZombieProcess):
        if sys.platform != "win32":
            _reap_direct_posix_child(pid)
        return True
    except (psutil.AccessDenied, PermissionError):
        if expected_create_time is not None:
            return False
    except (psutil.Error, OSError):
        return not is_pid_alive(pid)
    else:
        if (
            expected_create_time is not None
            and abs(actual_create_time - expected_create_time) > _CREATE_TIME_TOLERANCE_SECONDS
        ):
            # Target already exited and its PID was recycled by an unrelated process.
            return True
        root_proc = candidate
        root_create_time = actual_create_time

    host_pgid: int | None = None
    is_safe_pgrp_leader = False
    if sys.platform != "win32":
        with suppress(ProcessLookupError, PermissionError, OSError):
            host_pgid = os.getpgid(host_pid)
        if pid != host_pgid:
            # Never assume `pgid == pid` on `ProcessLookupError`: an already-reaped detached
            # PID could have been recycled by an unrelated process group.
            with suppress(ProcessLookupError, PermissionError, OSError):
                is_safe_pgrp_leader = os.getpgid(pid) == pid

    if not _is_same_live_process(pid, root_create_time):
        if sys.platform != "win32":
            if is_safe_pgrp_leader and not _pid_reused_by_other(pid, root_create_time):
                with suppress(ProcessLookupError, PermissionError, OSError):
                    os.killpg(pid, signal.SIGKILL)
            _reap_direct_posix_child(pid, proc=root_proc)
        return True

    seen_children: dict[int, tuple[psutil.Process, float | None]] = {}
    if root_proc is not None:
        with suppress(psutil.Error, OSError):
            for child in root_proc.children(recursive=True):
                if child.pid != host_pid:
                    seen_children.setdefault(child.pid, (child, _capture_create_time(child)))

    if grace_seconds > 0:
        if not _pid_reused_by_other(pid, root_create_time):
            if sys.platform != "win32":
                with suppress(ProcessLookupError, PermissionError, OSError):
                    (os.killpg if is_safe_pgrp_leader else os.kill)(pid, signal.SIGTERM)
            elif root_proc is not None:
                with suppress(psutil.Error, OSError):
                    root_proc.terminate()
        if sys.platform != "win32":
            _signal_posix_groups(
                [(cid, ct) for cid, (_, ct) in seen_children.items()],
                signal.SIGTERM,
                host_pgid=host_pgid,
            )
        for cid, (child, ct) in seen_children.items():
            if not _pid_reused_by_other(cid, ct):
                with suppress(psutil.Error, OSError):
                    child.terminate()
        if wait_targets := [
            *(child for child, _ in seen_children.values()),
            *([root_proc] if root_proc is not None else []),
        ]:
            with suppress(psutil.Error, OSError):
                psutil.wait_procs(wait_targets, timeout=grace_seconds)

    if _is_same_live_process(pid, root_create_time) or any(
        _is_same_live_process(cid, ct) for cid, (_, ct) in seen_children.items()
    ):
        for _ in range(2):
            if root_proc is not None and not _pid_reused_by_other(pid, root_create_time):
                with suppress(psutil.Error, OSError):
                    for child in root_proc.children(recursive=True):
                        if child.pid != host_pid:
                            seen_children.setdefault(
                                child.pid, (child, _capture_create_time(child))
                            )
            for cid, (existing_child, ct) in list(seen_children.items()):
                if _pid_reused_by_other(cid, ct):
                    continue
                with suppress(psutil.Error, OSError):
                    for grandchild in existing_child.children(recursive=True):
                        if grandchild.pid != host_pid:
                            seen_children.setdefault(
                                grandchild.pid, (grandchild, _capture_create_time(grandchild))
                            )
            if not _pid_reused_by_other(pid, root_create_time):
                if sys.platform == "win32":
                    _run_windows_taskkill_tree_sync(pid, timeout=2.5)
                else:
                    with suppress(ProcessLookupError, PermissionError, OSError):
                        (os.killpg if is_safe_pgrp_leader else os.kill)(pid, signal.SIGKILL)
            if sys.platform != "win32":
                _signal_posix_groups(
                    [(cid, ct) for cid, (_, ct) in seen_children.items()],
                    signal.SIGKILL,
                    host_pgid=host_pgid,
                )
            for cid, (child, ct) in seen_children.items():
                if not _pid_reused_by_other(cid, ct):
                    with suppress(psutil.Error, OSError):
                        child.kill()
            if wait_targets := [
                *(child for child, _ in seen_children.values()),
                *([root_proc] if root_proc is not None else []),
            ]:
                with suppress(psutil.Error, OSError):
                    psutil.wait_procs(wait_targets, timeout=1.0)
            if not _is_same_live_process(pid, root_create_time) and not any(
                _is_same_live_process(cid, ct) for cid, (_, ct) in seen_children.items()
            ):
                break
    elif (
        sys.platform != "win32"
        and is_safe_pgrp_leader
        and not _pid_reused_by_other(pid, root_create_time)
    ):
        # Leader and tracked children exited during `SIGTERM`; still `SIGKILL` `pgid == pid`
        # so reparented grandchildren spawned before exit cannot survive.
        with suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(pid, signal.SIGKILL)

    _reap_direct_posix_child(pid, proc=root_proc)
    for cid, (child_proc, _) in seen_children.items():
        _reap_direct_posix_child(cid, proc=child_proc)
    return not _is_same_live_process(pid, root_create_time)


async def shield_async_cleanup[T](coro: Coroutine[Any, Any, T]) -> T:
    """Await `coro` to completion under native `asyncio.Task.cancel()`, re-raising once finished.

    Unlike `anyio.CancelScope(shield=True)` (which is a no-op against native Python 3.13
    `asyncio.Task.cancel()`), this wraps `coro` in an inner task and loops on `asyncio.shield`
    until the cleanup task finishes, then re-raises `asyncio.CancelledError` if the caller was
    cancelled while waiting.
    """
    cleanup_task: asyncio.Task[T] = asyncio.create_task(coro)
    cancelled = False
    while not cleanup_task.done():
        try:
            await asyncio.shield(cleanup_task)
        except asyncio.CancelledError:
            cancelled = True
    try:
        return cleanup_task.result()
    finally:
        if cancelled:
            raise asyncio.CancelledError


async def _reap_process_shielded(
    process: asyncio.subprocess.Process,
    *,
    timeout: float = 5.0,
) -> None:
    """Reap `process` with a bounded shielded wait while preserving external `CancelledError`."""
    if process.returncode is not None:
        return
    wait_task = asyncio.create_task(process.wait())
    cancelled = False
    try:
        async with asyncio.timeout(timeout):
            await asyncio.shield(wait_task)
    except asyncio.CancelledError:
        cancelled = True
        with suppress(TimeoutError, OSError, asyncio.CancelledError):
            async with asyncio.timeout(min(timeout, 2.0)):
                await asyncio.shield(wait_task)
    except (TimeoutError, OSError):
        pass
    finally:
        if not wait_task.done():
            wait_task.cancel()
        with suppress(asyncio.CancelledError, OSError):
            await wait_task
    if cancelled:
        raise asyncio.CancelledError


async def terminate_process_tree(
    process: asyncio.subprocess.Process,
    *,
    timeout: float = 0.8,
    job: CloseableProcessJob | None = None,
) -> None:
    """Terminate `process` and all descendant tool/subagent processes with zero `<defunct>` zombies.

    Called by `CodexAppServer.close`, `terminate_ephemeral_tree`, and `AgentRuntime` mid-turn
    preemption / kick handlers. Captures recursive descendants (including children that started
    their own session/process group) before signalling `process`, kills every group and leaf, and
    always reaps the leader via a shielded bounded `process.wait()`.

    Termination flow:
        snapshot `psutil` descendants --> `timeout > 0`? graceful `SIGTERM` (pgrp + sub-pgrps)
            --> await `process.wait()` up to `timeout`
            --> `finally`: close Win32 `job` / `taskkill /T /F` on Windows or `SIGKILL` pgrps on POSIX
            --> kill all captured & newly spawned descendants --> shielded bounded `process.wait()`
    """
    if process.returncode is not None:
        if job is not None:
            with suppress(OSError):
                job.close()
        return

    pid = process.pid
    host_pid = os.getpid()
    if pid <= 0 or pid == host_pid:
        if job is not None:
            with suppress(OSError):
                job.close()
        return

    host_pgid: int | None = None
    if sys.platform != "win32":
        with suppress(ProcessLookupError, PermissionError, OSError):
            host_pgid = os.getpgid(host_pid)

    seen_children: dict[int, tuple[psutil.Process, float | None]] = {}
    root_create_time: float | None = None
    with suppress(psutil.Error, OSError):
        root_create_time = _capture_create_time(psutil.Process(pid))

    async def snapshot_descendants(*, include_root: bool) -> None:
        discovered = await asyncio.to_thread(
            _snapshot_descendants_sync,
            pid,
            root_create_time,
            host_pid,
            tuple(seen_children.values()),
            include_root=include_root,
        )
        for cid, entry in discovered.items():
            seen_children.setdefault(cid, entry)

    is_pgrp_leader = False
    if sys.platform != "win32" and pid != host_pgid:
        try:
            leader_pgid = os.getpgid(pid)
            is_pgrp_leader = leader_pgid == pid
        except ProcessLookupError:
            # Direct child `process` has not been reaped yet by this host, so `pgid == pid`
            # still belongs to its session if it was started with `start_new_session=True`.
            is_pgrp_leader = process.returncode is None
        except (PermissionError, OSError):
            is_pgrp_leader = False

    try:
        await snapshot_descendants(include_root=True)
        if process.returncode is None and timeout > 0:
            if sys.platform != "win32":
                if is_pgrp_leader and not _pid_reused_by_other(pid, root_create_time):
                    with suppress(ProcessLookupError, PermissionError, OSError):
                        os.killpg(pid, signal.SIGTERM)
                _signal_posix_groups(
                    [(cid, ct) for cid, (_, ct) in seen_children.items()],
                    signal.SIGTERM,
                    host_pgid=host_pgid,
                )
            with suppress(ProcessLookupError, OSError):
                process.terminate()
            with suppress(TimeoutError, ProcessLookupError, OSError):
                async with asyncio.timeout(timeout):
                    await process.wait()
    finally:

        async def _finish_kill_and_reap() -> None:
            await snapshot_descendants(include_root=process.returncode is None)
            if job is not None:
                with suppress(OSError):
                    job.close()
            root_reused = _pid_reused_by_other(pid, root_create_time)
            if sys.platform == "win32":
                if process.returncode is None and not root_reused:
                    with suppress(OSError, TimeoutError):
                        await _run_windows_taskkill_tree(pid, timeout=2.0)
            else:
                if (
                    is_pgrp_leader
                    and not root_reused
                    and (process.returncode is None or root_create_time is not None)
                ):
                    with suppress(ProcessLookupError, PermissionError, OSError):
                        os.killpg(pid, signal.SIGKILL)
                posix_targets: list[tuple[int, float | None]] = [
                    (cid, ct) for cid, (_, ct) in seen_children.items()
                ]
                if process.returncode is None or root_create_time is not None:
                    posix_targets.insert(0, (pid, root_create_time))
                _signal_posix_groups(
                    posix_targets,
                    signal.SIGKILL,
                    host_pgid=host_pgid,
                )

            for cid, (child, ct) in seen_children.items():
                if not _pid_reused_by_other(cid, ct):
                    with suppress(psutil.Error, OSError):
                        child.kill()
            if process.returncode is None:
                with suppress(ProcessLookupError, OSError):
                    process.kill()
            with suppress(OSError, TimeoutError):
                await _reap_process_shielded(process, timeout=5.0)
            if seen_children:
                live_children = [
                    child
                    for cid, (child, ct) in seen_children.items()
                    if not _pid_reused_by_other(cid, ct)
                ]
                if live_children:
                    with suppress(psutil.Error, OSError):
                        await asyncio.to_thread(
                            psutil.wait_procs,
                            live_children,
                            timeout=1.0,
                        )
                for cid, (child_proc, ct) in seen_children.items():
                    if not _pid_reused_by_other(cid, ct):
                        _reap_direct_posix_child(cid, proc=child_proc)

        await shield_async_cleanup(_finish_kill_and_reap())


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
    max_line_bytes: int | None = 64 * 1024 * 1024,
) -> AsyncIterator[bytes]:
    """Yield newline-delimited byte lines from `stream`, enforcing optional idle timeout and max line cap.

    Called by headless CLI adapters (`claude`, `agy`) to consume large NDJSON stdout frames while
    aborting promptly if a subprocess stalls without emitting output for `read_timeout` seconds or
    emits a runaway newline-free burst past `max_line_bytes`. Yields any non-empty trailing partial
    line before EOF.
    """
    buffer = bytearray()
    search_offset = 0
    while True:
        read_coro = stream.read(chunk_size)
        try:
            chunk = (
                await asyncio.wait_for(read_coro, timeout=read_timeout)
                if read_timeout is not None
                else await read_coro
            )
        except TimeoutError as error:
            if buffer:
                tail = bytes(buffer)
                buffer.clear()
                search_offset = 0
                yield tail
            raise error
        if not chunk:
            break
        buffer.extend(chunk)
<<<<<<< HEAD
        while (newline_index := buffer.find(b"\n")) != -1:
            if max_line_bytes is not None and newline_index > max_line_bytes:
                raise RuntimeError(
                    f"Stream line exceeded {max_line_bytes} bytes before newline terminator."
=======
        while (newline_index := buffer.find(b"\n", search_offset)) != -1:
            if max_line_bytes is not None and newline_index > max_line_bytes:
                raise RuntimeError(
                    f"Stream line exceeded {max_line_bytes} bytes without newline terminator."
>>>>>>> 8f0e23202 ([Fix, Perf, Refactor] [Utils] Harden process/paths/math/host_resources and cache prompt environments)
                )
            line = bytes(buffer[:newline_index])
            del buffer[: newline_index + 1]
            search_offset = 0
            yield line
        search_offset = len(buffer)
        if max_line_bytes is not None and len(buffer) > max_line_bytes:
            raise RuntimeError(
                f"Stream line exceeded {max_line_bytes} bytes without newline terminator."
            )
    if buffer:
        if max_line_bytes is not None and len(buffer) > max_line_bytes:
            raise RuntimeError(f"Stream line exceeded {max_line_bytes} bytes before stream EOF.")
        yield bytes(buffer)
