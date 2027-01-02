# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Unified session-scoped `TerminalFocusHub` with structured `asyncio.TaskGroup` lifecycle."""

from __future__ import annotations

import asyncio
import subprocess
from collections import deque
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Literal, cast
from weakref import WeakKeyDictionary

from loguru import logger

from forersi.utils.terminal import (
    PANE_FOCUS_EVENTS,
    PANE_FOCUS_SUBSCRIPTIONS,
    can_subscribe_terminal_events,
    query_outer_pane_views,
    subscribe_terminal_events,
)

__all__ = [
    "TerminalFocusEvent",
    "TerminalFocusHub",
    "TerminalFocusSubscription",
    "get_terminal_focus_hub",
]

type FocusEventKind = Literal[
    "initial",
    "pane_focused",
    "tab_focused",
    "workspace_focused",
    "pane_closed",
    "poll_changed",
    "poll_tick",
]
type FocusCallback = Callable[[TerminalFocusEvent], Awaitable[None] | None]

_TRANSIENT_ERRORS = (OSError, subprocess.SubprocessError, ValueError, RuntimeError)
_RECONNECT_DELAY_SECONDS = 1.0
_POLL_INTERVAL_SECONDS = 0.6
_MAX_QUEUED_EVENTS = 32


@dataclass(frozen=True, slots=True)
class TerminalFocusEvent:
    """Single terminal focus or visibility transition emitted by `TerminalFocusHub`."""

    event_type: FocusEventKind
    pane_id: str = ""
    viewed_pane_ids: frozenset[str] = frozenset()


@dataclass(slots=True, eq=False)
class _SubscriberRecord:
    callback: FocusCallback
    coalesce: bool
    poll_on_unchanged: bool
    queue: deque[TerminalFocusEvent] = field(default_factory=deque)
    wakeup: asyncio.Event = field(default_factory=asyncio.Event)
    closed: bool = False
    task: asyncio.Task[None] | None = None

    def enqueue(self, event: TerminalFocusEvent) -> None:
        if self.closed:
            return
        if self.coalesce:
            self.queue.clear()
        elif len(self.queue) >= _MAX_QUEUED_EVENTS:
            self.queue.popleft()
        self.queue.append(event)
        self.wakeup.set()


class TerminalFocusSubscription:
    """Active subscriber handle returned by `TerminalFocusHub.subscribe`."""

    def __init__(self, hub: TerminalFocusHub, record: _SubscriberRecord) -> None:
        self._hub = hub
        self._record = record

    @property
    def closed(self) -> bool:
        return self._record.closed

    def close(self) -> None:
        """Synchronously detach this subscriber and trigger hub teardown when empty."""
        self._hub._unsubscribe(self._record)

    async def aclose(self) -> None:
        """Detach this subscriber and await cancellation-safe cleanup of its task and hub."""
        supervisor = self._hub._unsubscribe(self._record)
        task = self._record.task
        if task is not None and not task.done():
            task.cancel()
        if task is not None:
            with suppress(asyncio.CancelledError, *_TRANSIENT_ERRORS):
                await task
        if supervisor is not None:
            with suppress(asyncio.CancelledError, *_TRANSIENT_ERRORS):
                await supervisor


class TerminalFocusHub:
    """Single-connection per-session terminal focus broadcaster managed by `asyncio.TaskGroup`.

    Replaces ad-hoc per-subsystem focus listener loops across `PaneActivationManager`,
    `RemoteSessionMirror`, `InnerSessionPaneRegistry`, and `saved_transcript` hydration.

    Lifecycle:
        first `subscribe()` --> start `_run_supervisor()` owning `asyncio.TaskGroup`
            +-- `_pump_events()`     : POSIX `herdr.sock` `events.subscribe` or snapshot poll
            +-- `_dispatch_loop(sub)`: isolated per-subscriber delivery (optional coalescing)
        last `close()`/`aclose()` --> signal stop + cancel producer --> `TaskGroup` drains cleanly
    """

    def __init__(self, terminal_session: str) -> None:
        self.terminal_session = terminal_session
        self._subscribers: set[_SubscriberRecord] = set()
        self._supervisor_task: asyncio.Task[None] | None = None
        self._producer_task: asyncio.Task[None] | None = None
        self._task_group: asyncio.TaskGroup | None = None
        self._draining = False
        self._stop_event = asyncio.Event()

    @property
    def subscriber_count(self) -> int:
        return len(self._subscribers)

    def subscribe(
        self,
        callback: FocusCallback,
        *,
        coalesce: bool = True,
        emit_initial: bool = False,
        poll_on_unchanged: bool = False,
    ) -> TerminalFocusSubscription:
        """Register `callback` for focus updates on `self.terminal_session` and ensure pumping."""
        record = _SubscriberRecord(
            callback=callback,
            coalesce=coalesce,
            poll_on_unchanged=poll_on_unchanged,
        )
        if emit_initial:
            record.enqueue(TerminalFocusEvent(event_type="initial"))
        self._subscribers.add(record)
        self._stop_event.clear()
        if (
            not self._draining
            and self._task_group is not None
            and self._producer_task is not None
            and not self._producer_task.done()
            and not self._producer_task.cancelling()
        ):
            record.task = self._task_group.create_task(self._dispatch_loop(record))
        elif self._supervisor_task is None or self._supervisor_task.done():
            self._draining = False
            self._supervisor_task = asyncio.create_task(self._run_supervisor())
        return TerminalFocusSubscription(self, record)

    async def aclose(self) -> None:
        """Unsubscribe all listeners and await full `TaskGroup` shutdown."""
        for record in tuple(self._subscribers):
            record.closed = True
            record.queue.clear()
            record.wakeup.set()
            if record.task is not None and not record.task.done():
                record.task.cancel()
        self._subscribers.clear()
        self._stop_event.set()
        self._draining = True
        if self._producer_task is not None and not self._producer_task.done():
            self._producer_task.cancel()
        supervisor = self._supervisor_task
        if supervisor is not None:
            with suppress(asyncio.CancelledError, *_TRANSIENT_ERRORS):
                await supervisor
        _evict_hub_if_idle(self)

    def _unsubscribe(self, record: _SubscriberRecord) -> asyncio.Task[None] | None:
        record.closed = True
        record.queue.clear()
        record.wakeup.set()
        if record.task is not None and not record.task.done():
            record.task.cancel()
        self._subscribers.discard(record)
        if not self._subscribers:
            self._stop_event.set()
            self._draining = True
            if self._producer_task is not None and not self._producer_task.done():
                self._producer_task.cancel()
            return self._supervisor_task
        return None

    def _broadcast(self, event: TerminalFocusEvent, *, only_poll_always: bool = False) -> None:
        for record in tuple(self._subscribers):
            if record.closed:
                continue
            if only_poll_always and not record.poll_on_unchanged:
                continue
            record.enqueue(event)

    async def _run_supervisor(self) -> None:
        current = asyncio.current_task()
        try:
            if not self._subscribers or self._stop_event.is_set():
                return
            self._draining = False
            async with asyncio.TaskGroup() as tg:
                self._task_group = tg
                self._producer_task = tg.create_task(self._pump_events())
                for record in tuple(self._subscribers):
                    if not record.closed and record.task is None:
                        record.task = tg.create_task(self._dispatch_loop(record))
        except asyncio.CancelledError:
            raise
        except ExceptionGroup as eg:
            logger.debug(
                "TerminalFocusHub({}) supervisor exited with errors: {}",
                self.terminal_session,
                eg.exceptions,
            )
        finally:
            self._task_group = None
            self._producer_task = None
            self._draining = False
            if self._subscribers and not self._stop_event.is_set():
                # Restart cleanly if subscribers joined while the prior TaskGroup was draining.
                self._supervisor_task = asyncio.create_task(self._run_supervisor())
            elif self._supervisor_task is current:
                self._supervisor_task = None
                _evict_hub_if_idle(self)

    async def _dispatch_loop(self, record: _SubscriberRecord) -> None:
        while not record.closed:
            if not record.queue:
                record.wakeup.clear()
                if record.closed:
                    break
                try:
                    await record.wakeup.wait()
                except asyncio.CancelledError:
                    break
                continue
            event = record.queue.popleft()
            if record.closed:
                break
            try:
                result = record.callback(event)
                if result is not None:
                    await result
            except asyncio.CancelledError:
                if record.closed or self._stop_event.is_set():
                    break
                raise
            except Exception as err:
                logger.debug(
                    "TerminalFocusHub({}) subscriber callback skipped: {}",
                    self.terminal_session,
                    err,
                )

    async def _pump_events(self) -> None:
        prior_viewed: frozenset[str] | None = None
        while not self._stop_event.is_set() and self._subscribers:
            try:
                if can_subscribe_terminal_events(self.terminal_session):
                    async for envelope in subscribe_terminal_events(
                        self.terminal_session, PANE_FOCUS_SUBSCRIPTIONS
                    ):
                        if self._stop_event.is_set() or not self._subscribers:
                            return
                        raw_event = envelope.get("event")
                        if not isinstance(raw_event, str) or raw_event not in PANE_FOCUS_EVENTS:
                            continue
                        data = envelope.get("data")
                        pane_id = str(data.get("pane_id") or "") if isinstance(data, dict) else ""
                        self._broadcast(
                            TerminalFocusEvent(
                                event_type=cast(FocusEventKind, raw_event),
                                pane_id=pane_id,
                            )
                        )
                else:
                    await asyncio.sleep(_POLL_INTERVAL_SECONDS)
                    if self._stop_event.is_set() or not self._subscribers:
                        return
                    viewed_now, _ = await query_outer_pane_views(self.terminal_session)
                    if viewed_now != prior_viewed:
                        prior_viewed = viewed_now
                        self._broadcast(
                            TerminalFocusEvent(
                                event_type="poll_changed",
                                viewed_pane_ids=viewed_now,
                            )
                        )
                    else:
                        self._broadcast(
                            TerminalFocusEvent(
                                event_type="poll_tick",
                                viewed_pane_ids=viewed_now,
                            ),
                            only_poll_always=True,
                        )
                    continue
            except asyncio.CancelledError:
                return
            except _TRANSIENT_ERRORS as err:
                logger.debug(
                    "TerminalFocusHub({}) stream disconnected: {}",
                    self.terminal_session,
                    err,
                )
            if not self._stop_event.is_set() and self._subscribers:
                with suppress(TimeoutError):
                    await asyncio.wait_for(
                        self._stop_event.wait(), timeout=_RECONNECT_DELAY_SECONDS
                    )


_HUBS: WeakKeyDictionary[asyncio.AbstractEventLoop, dict[str, TerminalFocusHub]] = (
    WeakKeyDictionary()
)


def _evict_hub_if_idle(hub: TerminalFocusHub) -> None:
    """Remove `hub` from the current event loop's registry once it has no active subscribers or supervisor."""
    if hub._subscribers or hub._supervisor_task is not None:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    loop_hubs = _HUBS.get(loop)
    if loop_hubs is not None and loop_hubs.get(hub.terminal_session) is hub:
        del loop_hubs[hub.terminal_session]


def get_terminal_focus_hub(terminal_session: str) -> TerminalFocusHub:
    """Return the event-loop-scoped `TerminalFocusHub` for `terminal_session`."""
    loop = asyncio.get_running_loop()
    loop_hubs = _HUBS.setdefault(loop, {})
    hub = loop_hubs.get(terminal_session)
    if hub is None:
        hub = loop_hubs[terminal_session] = TerminalFocusHub(terminal_session)
    return hub
