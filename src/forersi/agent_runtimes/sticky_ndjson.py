# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Shared sticky warm NDJSON subprocess driver with bounded 8 KiB stderr ring buffer."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING

from forersi.agent_runtimes.ephemeral import (
    spawn_headless_tree,
    terminate_ephemeral_tree,
    wait_for_leader_exit,
)
from forersi.utils.process import shield_async_cleanup

if TYPE_CHECKING:
    from forersi.agent_runtimes.lifecycle.windows_job import WindowsProcessJob

__all__ = ["STDERR_RING_BUFFER_BYTES", "StickyNdjsonProcess"]

STDERR_RING_BUFFER_BYTES = 8192
_STDERR_READ_CHUNK_BYTES = 4096
_STDOUT_READ_CHUNK_BYTES = 16384


class StickyNdjsonProcess:
    """Own one persistent NDJSON stdin/stdout subprocess with O(1) bounded stderr memory."""

    def __init__(
        self,
        process: asyncio.subprocess.Process,
        job: WindowsProcessJob | None,
        *,
        stderr_max_bytes: int = STDERR_RING_BUFFER_BYTES,
    ) -> None:
        self.process = process
        self.job = job
        self.stdin_lock = asyncio.Lock()
        self._stderr_max_bytes = max(256, int(stderr_max_bytes))
        self._stderr_ring = bytearray()
        self._stderr_task: asyncio.Task[None] | None = (
            asyncio.create_task(self._drain_stderr()) if process.stderr is not None else None
        )

    @classmethod
    async def spawn(
        cls,
        command: Sequence[str],
        *,
        cwd: Path,
        env: Mapping[str, str],
        stderr_max_bytes: int = STDERR_RING_BUFFER_BYTES,
    ) -> StickyNdjsonProcess:
        process, job = await spawn_headless_tree(
            command,
            cwd=cwd,
            env=env,
            stdin_mode=asyncio.subprocess.PIPE,
            stdout_mode=asyncio.subprocess.PIPE,
            stderr_mode=asyncio.subprocess.PIPE,
        )
        return cls(process, job, stderr_max_bytes=stderr_max_bytes)

    @property
    def returncode(self) -> int | None:
        return self.process.returncode

    def is_alive(self) -> bool:
        return self.process.returncode is None

    def stdin_open(self) -> bool:
        stdin = self.process.stdin
        return stdin is not None and not stdin.is_closing() and self.process.returncode is None

    def close_stdin(self) -> None:
        stdin = self.process.stdin
        if stdin is not None:
            with suppress(OSError):
                if not stdin.is_closing():
                    stdin.close()

    async def write_line(self, payload: str, *, timeout: float = 15.0) -> None:
        async with self.stdin_lock:
            stdin = self.process.stdin
            if stdin is None or stdin.is_closing() or self.process.returncode is not None:
                raise BrokenPipeError("Headless NDJSON stdin pipe is closed.")
            stdin.write((payload.rstrip("\r\n") + "\n").encode("utf-8"))
            await asyncio.wait_for(stdin.drain(), timeout=timeout)

    async def iter_lines(
        self,
        *,
        poll_timeout_fn: Callable[[], float],
        on_poll_timeout: Callable[[], Awaitable[bool]],
    ) -> AsyncIterator[str]:
        stdout = self.process.stdout
        assert stdout is not None
        buffer = bytearray()
        while True:
            try:
                chunk = await asyncio.wait_for(
                    stdout.read(_STDOUT_READ_CHUNK_BYTES), timeout=poll_timeout_fn()
                )
            except TimeoutError:
                if self.process.returncode is not None or not await on_poll_timeout():
                    return
                continue
            if not chunk:
                if buffer:
                    yield buffer.decode("utf-8", errors="replace")
                return
            buffer.extend(chunk)
            while (nl := buffer.find(b"\n")) != -1:
                yield bytes(buffer[:nl]).decode("utf-8", errors="replace")
                del buffer[: nl + 1]

    async def park_until_change(
        self, condition: asyncio.Condition, should_wake: Callable[[], bool]
    ) -> None:
        async def _wait_change() -> None:
            async with condition:
                if not should_wake():
                    await condition.wait()

        change_task = asyncio.create_task(_wait_change())
        exit_task = asyncio.create_task(self.process.wait())
        try:
            await asyncio.wait((change_task, exit_task), return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (change_task, exit_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(change_task, exit_task, return_exceptions=True)

    def stderr_bytes(self) -> bytes:
        return bytes(self._stderr_ring)

    def stderr_tail(self, *, max_chars: int = 800) -> str:
        return (
            self._stderr_ring.decode("utf-8", errors="replace").strip()[-max_chars:]
            if self._stderr_ring
            else ""
        )

    async def shutdown(
        self,
        *,
        body_aborted: bool = False,
        leader_exit_timeout: float = 3.0,
        stderr_drain_timeout: float = 2.0,
        wait_timeout: float = 2.0,
    ) -> None:
        """Close stdin, reap the process tree with bounded timeouts, and stop stderr capture."""
        cancelled = False
        self.close_stdin()
        if not body_aborted:
            try:
                await asyncio.wait_for(
                    wait_for_leader_exit(self.process), timeout=leader_exit_timeout
                )
            except TimeoutError:
                pass
            except asyncio.CancelledError:
                cancelled = True
        try:
            await shield_async_cleanup(terminate_ephemeral_tree(self.process, self.job))
        except asyncio.CancelledError:
            cancelled = True
        if (stderr_task := self._stderr_task) is not None:
            if not body_aborted and not cancelled and not stderr_task.done():
                try:
                    await asyncio.wait_for(stderr_task, timeout=stderr_drain_timeout)
                except asyncio.CancelledError:
                    cancelled = True
                except (TimeoutError, OSError, RuntimeError):
                    pass
            if not stderr_task.done():
                stderr_task.cancel()
            with suppress(asyncio.CancelledError, OSError, RuntimeError):
                await stderr_task
        if self.process.returncode is None and not cancelled:
            try:
                await asyncio.wait_for(self.process.wait(), timeout=wait_timeout)
            except asyncio.CancelledError:
                cancelled = True
            except (TimeoutError, OSError, RuntimeError):
                pass
        if cancelled:
            raise asyncio.CancelledError

    async def _drain_stderr(self) -> None:
        stderr = self.process.stderr
        if stderr is None:
            return
        max_bytes = self._stderr_max_bytes
        with suppress(OSError, asyncio.CancelledError):
            while chunk := await stderr.read(_STDERR_READ_CHUNK_BYTES):
                if len(chunk) >= max_bytes:
                    self._stderr_ring[:] = chunk[-max_bytes:]
                else:
                    if (overflow := len(self._stderr_ring) + len(chunk) - max_bytes) > 0:
                        del self._stderr_ring[:overflow]
                    self._stderr_ring.extend(chunk)
