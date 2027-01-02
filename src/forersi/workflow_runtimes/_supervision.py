# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Erlang OTP-style `one_for_one` structured async supervision tree.

Replaces implicit `one_for_all` `asyncio.TaskGroup` suicide pacts across workflow services,
worker pools, and Checker batches while preserving structured shutdown (`drain_tasks_uncancelled`).

Supervision lifecycle:
    async with OneForOneSupervisor(name=..., stop_event=...) as sup:
        sup.spawn(child_name, factory, policy=PERMANENT | TRANSIENT | TEMPORARY)
            +-- returns normally              --> mark completed (exit child cleanly)
            +-- raises FatalSessionError      --> propagate to supervisor (tear down all)
            +-- raises CancelledError/BaseExc --> NEVER swallowed; propagate immediately
            +-- raises Exception:
                +-- TEMPORARY  --> log ERROR traceback, isolate without restart
                +-- PERMANENT  --> log ERROR traceback, exponential backoff (1/2/5/15/30s),
                |                  circuit-breaker cooldown (>5 crashes in 60s)
                +-- TRANSIENT  --> run `on_crash_cleanup(exc)`, backoff, trip `degraded`
                                   after 3 crashes in 10m; escalate `FatalSessionError` if
                                   an `escalate_when_group_empty` group drops to 0 alive
    __aexit__ --> cancel & drain every child via `drain_tasks_uncancelled` before returning
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from loguru import logger

from forersi.workflow_runtimes._run_settlement import drain_tasks_uncancelled

__all__ = [
    "FatalSessionError",
    "OneForOneSupervisor",
    "RestartPolicy",
    "SupervisedChildHealth",
]

_PERMANENT_BACKOFF_SECONDS: tuple[float, ...] = (1.0, 2.0, 5.0, 15.0, 30.0)
_PERMANENT_HEALTHY_RESET_SECONDS = 60.0
_PERMANENT_CRASH_WINDOW_SECONDS = 60.0
_PERMANENT_CRASH_LIMIT = 5
_PERMANENT_COOLDOWN_SECONDS = 120.0

_TRANSIENT_BACKOFF_SECONDS: tuple[float, ...] = (1.0, 3.0, 10.0)
_TRANSIENT_CRASH_WINDOW_SECONDS = 600.0
_TRANSIENT_CRASH_LIMIT = 3


class RestartPolicy(StrEnum):
    """OTP restart policy for one supervised child coroutine."""

    PERMANENT = "permanent"
    TRANSIENT = "transient"
    TEMPORARY = "temporary"


class FatalSessionError(RuntimeError):
    """Unrecoverable session-level failure that escalates out of `OneForOneSupervisor`."""


@dataclass(frozen=True, slots=True)
class SupervisedChildHealth:
    """Read-only health counters exposed to Watchdog, Coordinator, and TUI diagnostics."""

    name: str
    policy: RestartPolicy
    group: str | None = None
    restarts: int = 0
    recent_crashes: int = 0
    degraded: bool = False
    alive: bool = False
    last_error: str | None = None
    last_crash_at: float | None = None


@dataclass(slots=True)
class _ChildState:
    name: str
    policy: RestartPolicy
    group: str | None
    escalate_when_group_empty: bool
    restarts: int = 0
    crash_timestamps: deque[float] = field(default_factory=deque)
    degraded: bool = False
    alive: bool = True
    last_error: str | None = None
    last_crash_at: float | None = None
    task: asyncio.Task[None] | None = None

    def snapshot(self) -> SupervisedChildHealth:
        return SupervisedChildHealth(
            name=self.name,
            policy=self.policy,
            group=self.group,
            restarts=self.restarts,
            recent_crashes=len(self.crash_timestamps),
            degraded=self.degraded,
            alive=self.alive,
            last_error=self.last_error,
            last_crash_at=self.last_crash_at,
        )


class OneForOneSupervisor:
    """Structured `one_for_one` async supervisor guaranteeing single-child fault isolation."""

    def __init__(
        self,
        *,
        name: str = "supervisor",
        stop_event: asyncio.Event | None = None,
        on_health_change: Callable[[SupervisedChildHealth], None] | None = None,
        cancel_on_exit: bool = False,
        fatal_exceptions: tuple[type[BaseException], ...] = (FatalSessionError,),
    ) -> None:
        self.name = name
        self._stop_event = stop_event or asyncio.Event()
        self._on_health_change = on_health_change
        self._cancel_on_exit = bool(cancel_on_exit)
        self._fatal_exceptions: tuple[type[BaseException], ...] = (
            tuple(dict.fromkeys((FatalSessionError, *fatal_exceptions)))
            if fatal_exceptions
            else (FatalSessionError,)
        )
        self._children: dict[str, _ChildState] = {}
        self._anonymous_seq = 0
        self._restarts_enabled = True
        self._fatal_error: BaseException | None = None
        self._fatal_event = asyncio.Event()
        self._entered = False
        self._closing = False

    async def __aenter__(self) -> OneForOneSupervisor:
        self._entered = True
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: object,
    ) -> None:
        _ = (exc_type, tb)
        self._closing = True
        self._restarts_enabled = False
        self._stop_event.set()
        tasks = [state.task for state in self._children.values() if state.task is not None]
        # Preserve structured concurrency: drain active children cleanly; cancel on exit/error.
        should_cancel = self._cancel_on_exit or exc is not None or self._fatal_error is not None
        if should_cancel:
            await drain_tasks_uncancelled(tasks, cancel=True)
        else:
            # Wait for all spawned children to finish naturally; if cancelled, drain with cancel.
            try:
                await self._wait_until_drained()
            except BaseException:
                await drain_tasks_uncancelled(tasks, cancel=True)
                raise
            finally:
                remaining = [
                    state.task
                    for state in self._children.values()
                    if state.task is not None and not state.task.done()
                ]
                if remaining:
                    await drain_tasks_uncancelled(remaining, cancel=True)
        if exc is None and self._fatal_error is not None:
            raise self._fatal_error

    def disable_restarts(self) -> None:
        """Stop restarting crashing children (used for `--drain-on-budget` graceful draining)."""
        self._restarts_enabled = False

    def create_task(
        self,
        coro: Awaitable[Any],
        *,
        name: str | None = None,
    ) -> asyncio.Task[None]:
        """Drop-in `TaskGroup.create_task` adapter running a `TEMPORARY` isolated child."""
        self._anonymous_seq += 1
        child_name = name or f"{self.name}-task-{self._anonymous_seq}"
        called = False

        async def _once() -> None:
            nonlocal called
            if called:
                return
            called = True
            await coro

        return self.spawn(child_name, _once, policy=RestartPolicy.TEMPORARY)

    def spawn(
        self,
        child_name: str,
        factory: Callable[[], Awaitable[Any]],
        *,
        policy: RestartPolicy = RestartPolicy.PERMANENT,
        on_crash_cleanup: Callable[[Exception], Awaitable[Any]] | None = None,
        group: str | None = None,
        escalate_when_group_empty: bool = False,
    ) -> asyncio.Task[None]:
        """Spawn a supervised child coroutine under `policy` and return its wrapper task."""
        key = child_name
        existing = self._children.get(key)
        if existing is not None and existing.task is not None and not existing.task.done():
            self._anonymous_seq += 1
            key = f"{child_name}#{self._anonymous_seq}"
        state = _ChildState(
            name=key,
            policy=policy,
            group=group,
            escalate_when_group_empty=escalate_when_group_empty,
        )
        task = asyncio.create_task(
            self._supervise_child(state, factory, on_crash_cleanup=on_crash_cleanup),
            name=f"{self.name}:{key}",
        )
        state.task = task
        self._children[key] = state
        return task

    def health_summary(self) -> dict[str, SupervisedChildHealth]:
        """Return a snapshot of every supervised child's health counters."""
        return {name: state.snapshot() for name, state in self._children.items()}

    def degraded_children(self) -> tuple[SupervisedChildHealth, ...]:
        """Return currently degraded supervised children for Watchdog/Coordinator/TUI alerts."""
        return tuple(state.snapshot() for state in self._children.values() if state.degraded)

    async def wait_fatal(self) -> None:
        """Await until a `FatalSessionError` escalates (for `asyncio.wait` racing)."""
        await self._fatal_event.wait()

    @property
    def fatal_error(self) -> BaseException | None:
        return self._fatal_error

    async def _wait_until_drained(self) -> None:
        while True:
            pending = [
                state.task
                for state in self._children.values()
                if state.task is not None and not state.task.done()
            ]
            if not pending:
                return
            if self._fatal_error is not None:
                await drain_tasks_uncancelled(pending, cancel=True)
                return
            fatal_waiter = asyncio.create_task(self._fatal_event.wait())
            try:
                done, _ = await asyncio.wait(
                    [*pending, fatal_waiter],
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                if not fatal_waiter.done():
                    fatal_waiter.cancel()
                    with suppress(asyncio.CancelledError):
                        await fatal_waiter
            if self._fatal_error is not None or fatal_waiter in done:
                await drain_tasks_uncancelled(pending, cancel=True)
                return

    async def _sleep_until_retry_or_stop(self, seconds: float) -> bool:
        """Sleep `seconds`, returning `False` immediately when `stop_event` or closing fires."""
        if seconds <= 0.0:
            return not self._closing and not self._stop_event.is_set()
        if self._closing or self._stop_event.is_set():
            return False
        with suppress(TimeoutError):
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
        return not self._closing and not self._stop_event.is_set()

    def _emit_health(self, state: _ChildState) -> None:
        if self._on_health_change is not None:
            with suppress(Exception):
                self._on_health_change(state.snapshot())

    def _escalate_fatal(self, error: BaseException) -> None:
        if self._fatal_error is None:
            self._fatal_error = error
            self._restarts_enabled = False
            self._fatal_event.set()
            self._stop_event.set()
            for child in self._children.values():
                if child.task is not None and not child.task.done():
                    child.task.cancel()

    def _check_group_depletion(self, state: _ChildState) -> None:
        if not state.escalate_when_group_empty or not state.group:
            return
        group_members = [child for child in self._children.values() if child.group == state.group]
        if group_members and all(child.degraded or not child.alive for child in group_members):
            error = FatalSessionError(
                f"All {len(group_members)} supervised worker(s) in group {state.group!r} "
                f"have degraded (last error on {state.name}: {state.last_error or 'unknown'})."
            )
            logger.error("{}", error)
            self._escalate_fatal(error)

    async def _supervise_child(
        self,
        state: _ChildState,
        factory: Callable[[], Awaitable[Any]],
        *,
        on_crash_cleanup: Callable[[Exception], Awaitable[Any]] | None,
    ) -> None:
        consecutive_crashes = 0
        try:
            while True:
                started = time.monotonic()
                try:
                    await factory()
                    return
                except self._fatal_exceptions as fatal:
                    state.last_error = str(fatal)
                    state.last_crash_at = time.time()
                    state.degraded = True
                    self._emit_health(state)
                    self._escalate_fatal(fatal)
                    return
                except Exception as exc:
                    now_mono = time.monotonic()
                    run_duration = now_mono - started
                    state.last_error = f"{type(exc).__name__}: {exc}"
                    state.last_crash_at = time.time()
                    logger.opt(exception=exc).error(
                        "Supervised {} child {!r} ({}) crashed after {:.1f}s: {}",
                        self.name,
                        state.name,
                        state.policy.value,
                        run_duration,
                        exc,
                    )

                    if on_crash_cleanup is not None:
                        try:
                            await on_crash_cleanup(exc)
                        except Exception as cleanup_exc:
                            logger.opt(exception=cleanup_exc).error(
                                "Crash cleanup for supervised child {!r} failed: {}",
                                state.name,
                                cleanup_exc,
                            )

                    if state.policy == RestartPolicy.TEMPORARY:
                        self._emit_health(state)
                        return

                    if not self._restarts_enabled or self._closing or self._stop_event.is_set():
                        self._emit_health(state)
                        return

                    if state.policy == RestartPolicy.PERMANENT:
                        if run_duration >= _PERMANENT_HEALTHY_RESET_SECONDS:
                            consecutive_crashes = 0
                            state.degraded = False
                        consecutive_crashes += 1
                        state.restarts += 1
                        state.crash_timestamps.append(now_mono)
                        cutoff = now_mono - _PERMANENT_CRASH_WINDOW_SECONDS
                        while state.crash_timestamps and state.crash_timestamps[0] < cutoff:
                            state.crash_timestamps.popleft()
                        if len(state.crash_timestamps) > _PERMANENT_CRASH_LIMIT:
                            state.degraded = True
                            delay = _PERMANENT_COOLDOWN_SECONDS
                            logger.error(
                                "Supervised PERMANENT service {!r} hit crash-loop circuit breaker "
                                "({} crashes in {:.0f}s); cooling down {:.0f}s.",
                                state.name,
                                len(state.crash_timestamps),
                                _PERMANENT_CRASH_WINDOW_SECONDS,
                                delay,
                            )
                        else:
                            idx = min(consecutive_crashes - 1, len(_PERMANENT_BACKOFF_SECONDS) - 1)
                            delay = _PERMANENT_BACKOFF_SECONDS[idx]
                        self._emit_health(state)
                        if not await self._sleep_until_retry_or_stop(delay):
                            return
                        continue

                    # RestartPolicy.TRANSIENT
                    state.crash_timestamps.append(now_mono)
                    cutoff = now_mono - _TRANSIENT_CRASH_WINDOW_SECONDS
                    while state.crash_timestamps and state.crash_timestamps[0] < cutoff:
                        state.crash_timestamps.popleft()
                    if len(state.crash_timestamps) >= _TRANSIENT_CRASH_LIMIT:
                        state.degraded = True
                        state.alive = False
                        logger.error(
                            "Supervised TRANSIENT worker {!r} tripped circuit breaker "
                            "({} crashes in {:.0f}s); marking slot degraded.",
                            state.name,
                            len(state.crash_timestamps),
                            _TRANSIENT_CRASH_WINDOW_SECONDS,
                        )
                        self._emit_health(state)
                        self._check_group_depletion(state)
                        return
                    state.restarts += 1
                    idx = min(len(state.crash_timestamps) - 1, len(_TRANSIENT_BACKOFF_SECONDS) - 1)
                    delay = _TRANSIENT_BACKOFF_SECONDS[idx]
                    self._emit_health(state)
                    if not await self._sleep_until_retry_or_stop(delay):
                        return
        finally:
            state.alive = False
            self._emit_health(state)
