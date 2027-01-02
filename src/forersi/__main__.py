# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Process entry point installing signal handlers around the async application loop."""

import asyncio
import signal
import sys
from collections.abc import Awaitable, Callable
from contextlib import suppress
from subprocess import CalledProcessError
from types import FrameType
from typing import cast

__all__ = ["cli", "configure_utf8_stdio", "run_with_shutdown_signals"]


def cli() -> int:
    """Console script entry point (`forersi`) returning a POSIX-compatible exit code.

    Execution flow:
        cli() --> asyncio.run(run_with_shutdown_signals(main))
              +-- normal return          --> exit status (0 or 128 + signum)
              +-- CalledProcessError     --> forward subprocess output to stderr, preserve code
              +-- KeyboardInterrupt      --> exit status 130
    """
    configure_utf8_stdio()
    from forersi.main import main

    exit_code: int | None = None
    try:
        return asyncio.run(run_with_shutdown_signals(main))
    except* CalledProcessError as errors:
        exit_code = _command_exit_status(errors)
    except* KeyboardInterrupt:
        if exit_code is None:
            exit_code = 130
    assert exit_code is not None
    return exit_code


async def run_with_shutdown_signals(application: Callable[[], Awaitable[None]]) -> int:
    """Run `application()` and convert termination signals into cooperative task cancellation.

    Called by both the foreground `cli()` launcher and the detached `forersi.sessions.host`
    supervisor. Only the first termination signal cancels the root task so asynchronous
    `finally` cleanup blocks can run to completion even if repeated window-close signals arrive.
    """
    configure_utf8_stdio()
    loop = asyncio.get_running_loop()
    task = cast(asyncio.Task[int], asyncio.current_task())
    shutdown_signal: int | None = None
    cancelled_by_signal = False

    def cancel_application(signum: int) -> None:
        nonlocal shutdown_signal, cancelled_by_signal
        if shutdown_signal is None:
            shutdown_signal = signum
            if not task.cancelling():
                cancelled_by_signal = True
                task.cancel()

    def request_shutdown(signum: int, _frame: FrameType | None) -> None:
        with suppress(RuntimeError):
            loop.call_soon_threadsafe(cancel_application, signum)

    termination_signals = [signal.SIGINT, signal.SIGTERM]
    if hasattr(signal, "SIGHUP"):
        termination_signals.append(signal.SIGHUP)
    if hasattr(signal, "SIGBREAK"):
        termination_signals.append(signal.SIGBREAK)

    previous_handlers = {}
    try:
        for signum in termination_signals:
            previous_handlers[signum] = signal.signal(signum, request_shutdown)
        try:
            await application()
        except asyncio.CancelledError:
            if not cancelled_by_signal:
                raise
    finally:
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)

    if cancelled_by_signal and task.cancelling() > 0:
        task.uncancel()
    if shutdown_signal is not None:
        return 128 + shutdown_signal
    return 0


def _decode_subprocess_stream(stream: str | bytes | None) -> str:
    """Decode subprocess `stdout`/`stderr` payloads without emitting `b'...'` repr strings."""
    if isinstance(stream, bytes):
        return stream.decode("utf-8", errors="replace")
    return stream or ""


def _command_exit_status(
    error: CalledProcessError | BaseExceptionGroup[CalledProcessError],
) -> int:
    """Forward captured subprocess diagnostics to stderr and compute the process exit code."""
    if isinstance(error, BaseExceptionGroup):
        statuses = [_command_exit_status(child) for child in error.exceptions]
        return statuses[0] if len(statuses) == 1 else 1

    if stderr_text := _decode_subprocess_stream(error.stderr):
        print(stderr_text, end="", file=sys.stderr)
    elif stdout_text := _decode_subprocess_stream(error.stdout):
        print(stdout_text, end="", file=sys.stderr)
    return error.returncode if error.returncode >= 0 else 128 - error.returncode


def configure_utf8_stdio() -> None:
    """Reconfigure standard text streams to UTF-8 so piped Windows CLI I/O avoids legacy codepages."""
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            with suppress(OSError, ValueError):
                reconfigure(encoding="utf-8", errors="replace")


if __name__ == "__main__":
    raise SystemExit(cli())
