# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Unified SQLite WAL mailbox, control-command queue, and seat wakeup bus.

Replaces the legacy fragmented channels (per-agent in-memory inboxes, `Workgroup.saved_inboxes`,
`checkpoint.pending_feedback` string queues, in-memory `_pending_watchdog_notes`, zombie
`SharedDocs` message-board writes, lockless `watchdog_inbox.jsonl`, `coordinator_events.jsonl`,
`knowledge_curation_requests.json`, and scattered `.request` files) with one single-owner
transactional store at `<session>/runtime/mailbox.sqlite3`.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Generator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import IntEnum, StrEnum
from pathlib import Path
from typing import Any

from loguru import logger

from forersi.agent_runtimes.usage.transcript_heritage import resolve_logical_seat_identity
from forersi.config import WorkflowConfig
from forersi.utils.paths import AGENT_ACCESSIBLE_DIR_MODE

__all__ = [
    "CONTROL_CHANNEL_COORDINATOR",
    "CONTROL_CHANNEL_KNOWLEDGE",
    "CONTROL_CHANNEL_SESSION",
    "CONTROL_CHANNEL_WATCHDOG",
    "CONTROL_CHANNEL_WATCHDOG_INNER",
    "MAILBOX_DB_FILENAME",
    "ControlCommand",
    "ControlCommandStatus",
    "CrossProcessMailboxWatcher",
    "MailboxChannelSummary",
    "MailboxMessage",
    "MessageDelivery",
    "MessagePriority",
    "MessageStatus",
    "SeatWakeBus",
    "SessionMailbox",
    "canonicalize_logical_seat",
    "classify_message_priority",
    "get_seat_wake_bus",
    "mailbox_db_path",
    "open_readonly_mailbox",
]

MAILBOX_DB_FILENAME = "mailbox.sqlite3"

CONTROL_CHANNEL_COORDINATOR = "coordinator"
CONTROL_CHANNEL_WATCHDOG = "watchdog"
CONTROL_CHANNEL_WATCHDOG_INNER = "watchdog_inner"
CONTROL_CHANNEL_KNOWLEDGE = "knowledge"
CONTROL_CHANNEL_SESSION = "session_control"

_SQLITE_BUSY_TIMEOUT_MS = 5000
_DEFAULT_MAX_CLAIM = 16
_DEFAULT_MAX_DELIVERY_ATTEMPTS = 5
_CROSS_PROCESS_POLL_SECONDS = 0.5


class MessagePriority(IntEnum):
    """Explicit message priority tiers (`PEER < OVERSIGHT < WATCHDOG < OPERATOR`)."""

    PEER = 10
    OVERSIGHT = 20
    WATCHDOG = 30
    OPERATOR = 40


class MessageDelivery(StrEnum):
    """Explicit delivery contract: queued for next turn boundary or active-turn preemption."""

    NEXT_STEP = "next_step"
    PREEMPT_STEER = "preempt_steer"


class MessageStatus(StrEnum):
    """Two-phase transactional delivery status (`PENDING -> IN_FLIGHT -> ACKED`, `NACK -> PENDING/DEAD_LETTER`)."""

    PENDING = "pending"
    IN_FLIGHT = "in_flight"
    ACKED = "acked"
    DEAD_LETTER = "dead_letter"


class ControlCommandStatus(StrEnum):
    """Transactional control-command lifecycle."""

    PENDING = "pending"
    CLAIMED = "claimed"
    ACKED = "acked"
    DEAD_LETTER = "dead_letter"


@dataclass(frozen=True, slots=True)
class MailboxMessage:
    """One durable row in `mailbox.sqlite3` `messages`."""

    message_id: int
    logical_seat: str
    scope: str
    sender: str
    recipient: str
    body: str
    priority: MessagePriority
    delivery: MessageDelivery
    coalesce_key: str | None
    status: MessageStatus
    claim_token: str | None
    created_at: float
    updated_at: float
    acked_at: float | None
    attempt_count: int = 0

    def to_inbox_entry(self) -> dict[str, Any]:
        """Convert into the structured dict shape consumed by prompt builders and agents."""
        return {
            "message_id": self.message_id,
            "sender": self.sender,
            "message": self.body,
            "recipient": self.recipient or self.logical_seat,
            "priority": int(self.priority),
            "delivery": self.delivery.value,
            "claim_token": self.claim_token,
            "coalesce_key": self.coalesce_key,
        }


@dataclass(frozen=True, slots=True)
class ControlCommand:
    """One durable row in `mailbox.sqlite3` `control_commands`."""

    command_id: int
    channel: str
    kind: str
    source: str
    payload: dict[str, Any]
    coalesce_key: str | None
    status: ControlCommandStatus
    claim_token: str | None
    created_at: float
    acked_at: float | None
    attempt_count: int = 0


@dataclass(frozen=True, slots=True)
class MailboxChannelSummary:
    """Read-only summary of one logical message channel for TUI presentation."""

    channel_key: str
    logical_seat: str
    scope: str
    audience: str
    group: str
    message_count: int
    latest_timestamp: str
    latest_summary: str
    latest_updated_at: float


def mailbox_db_path(session_directory: Path) -> Path:
    """Return `<session>/runtime/mailbox.sqlite3`."""
    return (
        session_directory.expanduser().resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / MAILBOX_DB_FILENAME
    )


def canonicalize_logical_seat(raw_target: str, *, default_workgroup: str = "") -> str:
    """Canonicalize any seat/channel reference into its generation-invariant `logical_seat`.

    Examples:
    - `"explorers/explorer-1-2"` -> `"explorers/explorer-1"`
    - `"global/coordinator-3"` -> `"global/coordinator"`
    - `"explorer-2-2"` with `default_workgroup="explorers"` -> `"explorers/explorer-2"`
    - `"global"` -> `"global"`
    - `"workgroup:explorers"` -> `"workgroup:explorers"`
    """
    cleaned = raw_target.strip().strip("\"'`").strip().strip("/")
    if not cleaned:
        return ""
    if cleaned == "global" or cleaned.startswith("workgroup:"):
        return cleaned
    cleaned = cleaned.removeprefix("member:").strip().strip("/")
    if "/" in cleaned:
        wg, short = cleaned.split("/", 1)
        _, qualified, _ = resolve_logical_seat_identity(wg.strip(), short.strip())
        return qualified
    if default_workgroup.strip():
        _, qualified, _ = resolve_logical_seat_identity(default_workgroup.strip(), cleaned)
        return qualified
    seat_base, _, _ = resolve_logical_seat_identity("", cleaned)
    return seat_base


def classify_message_priority(
    sender: str,
    *,
    coalesce_key: str | None = None,
) -> MessagePriority:
    """Classify explicit `MessagePriority` from sender identity and optional `coalesce_key`."""
    raw = (sender or "").strip().lower()
    short = raw.rsplit("/", 1)[-1].strip()
    key = (coalesce_key or "").strip().lower()
    if (
        short in ("operator", "user", "human")
        or raw.startswith(("operator", "user note"))
        or "operator intent" in raw
        or "operator_intent" in key
        or "operator_steering" in key
    ):
        return MessagePriority.OPERATOR
    if (
        short.startswith(("watchdog", "auditor", "sidecar-watchdog"))
        or raw.startswith(("watchdogs/", "auditors/"))
        or short in ("", "system", "runtime", "workflow", "host")
        or "watchdog" in key
    ):
        return MessagePriority.WATCHDOG
    if short.startswith(
        ("coordinator", "supervisor", "checker", "maintainer", "sidecar-checker", "blind-checker")
    ) or raw.startswith(("global/coordinator", "supervisors/", "checkers/", "maintainers/")):
        return MessagePriority.OVERSIGHT
    return MessagePriority.PEER


def _format_utc_clock(ts: float) -> str:
    try:
        return datetime.fromtimestamp(ts, tz=UTC).strftime("%H:%M:%S UTC")
    except (OSError, OverflowError, ValueError):
        return ""


def _summarize_preview(text: str, limit: int = 120) -> str:
    flat = " ".join((text or "").split())
    if len(flat) <= limit:
        return flat
    return flat[: max(1, limit - 1)].rstrip() + "…"


def _channel_metadata_for_seat(logical_seat: str, scope: str) -> tuple[str, str, str]:
    """Return `(channel_key, group, audience)` matching TUI `Message space` grouping."""
    if scope == "global" or logical_seat == "global":
        return ("mailbox:global", "messages (global)", "global")
    if scope == "workgroup" or logical_seat.startswith("workgroup:"):
        wg = logical_seat.removeprefix("workgroup:").strip() or "team"
        return (f"mailbox:workgroup:{wg}", f"workgroup:{wg}", f"workgroup:{wg}")
    return (f"mailbox:seat:{logical_seat}", "messages (direct)", logical_seat)


class SeatWakeBus:
    """Thread-safe, per-session asyncio wakeup bus for logical seats and control channels."""

    def __init__(self, session_directory: Path) -> None:
        self.session_directory = session_directory.expanduser().resolve()
        self._lock = threading.Lock()
        self._seat_events: dict[str, tuple[asyncio.AbstractEventLoop, asyncio.Event]] = {}
        self._channel_events: dict[str, tuple[asyncio.AbstractEventLoop, asyncio.Event]] = {}

    def seat_event(self, logical_seat: str) -> asyncio.Event:
        """Return (or bind on the current running loop) the `asyncio.Event` for `logical_seat`."""
        seat = canonicalize_logical_seat(logical_seat)
        loop = asyncio.get_running_loop()
        with self._lock:
            existing = self._seat_events.get(seat)
            if existing is not None and existing[0] is loop and not existing[0].is_closed():
                return existing[1]
            ev = asyncio.Event()
            self._seat_events[seat] = (loop, ev)
            return ev

    def channel_event(self, channel: str) -> asyncio.Event:
        """Return (or bind on the current running loop) the `asyncio.Event` for `channel`."""
        clean = channel.strip()
        loop = asyncio.get_running_loop()
        with self._lock:
            existing = self._channel_events.get(clean)
            if existing is not None and existing[0] is loop and not existing[0].is_closed():
                return existing[1]
            ev = asyncio.Event()
            self._channel_events[clean] = (loop, ev)
            return ev

    def _signal_entry(self, entry: tuple[asyncio.AbstractEventLoop, asyncio.Event] | None) -> None:
        if entry is None:
            return
        loop, ev = entry
        if loop.is_closed():
            return
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            ev.set()
        else:
            with suppress(RuntimeError):
                loop.call_soon_threadsafe(ev.set)

    def notify_seat(self, logical_seat: str) -> None:
        """Wake waiters for `logical_seat` safely from any thread or event loop."""
        seat = canonicalize_logical_seat(logical_seat)
        with self._lock:
            entry = self._seat_events.get(seat)
        self._signal_entry(entry)

    def notify_channel(self, channel: str) -> None:
        """Wake waiters for control `channel` safely from any thread or event loop."""
        clean = channel.strip()
        with self._lock:
            entry = self._channel_events.get(clean)
        self._signal_entry(entry)

    def notify_all(self) -> None:
        """Wake every registered seat and channel waiter on cross-process `PRAGMA data_version` change."""
        with self._lock:
            seat_entries = tuple(self._seat_events.values())
            channel_entries = tuple(self._channel_events.values())
        for entry in seat_entries:
            self._signal_entry(entry)
        for entry in channel_entries:
            self._signal_entry(entry)


_WAKE_BUS_LOCK = threading.Lock()
_WAKE_BUSES: dict[Path, SeatWakeBus] = {}


def get_seat_wake_bus(session_directory: Path) -> SeatWakeBus:
    """Return the process-wide `SeatWakeBus` singleton for `session_directory`."""
    resolved = session_directory.expanduser().resolve()
    with _WAKE_BUS_LOCK:
        bus = _WAKE_BUSES.get(resolved)
        if bus is None:
            bus = SeatWakeBus(resolved)
            _WAKE_BUSES[resolved] = bus
        return bus


_SCHEMA_SQL = """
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
);

CREATE INDEX IF NOT EXISTS idx_messages_seat_status_prio
    ON messages(logical_seat, status, priority DESC, id ASC);

CREATE INDEX IF NOT EXISTS idx_messages_seat_coalesce_status
    ON messages(logical_seat, coalesce_key, status);

CREATE INDEX IF NOT EXISTS idx_messages_claim_token
    ON messages(claim_token);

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
);

CREATE INDEX IF NOT EXISTS idx_control_channel_status_id
    ON control_commands(channel, status, id ASC);

CREATE INDEX IF NOT EXISTS idx_control_channel_coalesce_status
    ON control_commands(channel, coalesce_key, status);

CREATE INDEX IF NOT EXISTS idx_control_claim_token
    ON control_commands(claim_token);
"""


def _row_to_message(row: sqlite3.Row) -> MailboxMessage:
    raw_prio = int(row["priority"])
    try:
        prio = MessagePriority(raw_prio)
    except ValueError:
        prio = MessagePriority.PEER
    raw_delivery = str(row["delivery"] or MessageDelivery.NEXT_STEP.value)
    try:
        delivery = MessageDelivery(raw_delivery)
    except ValueError:
        delivery = MessageDelivery.NEXT_STEP
    raw_status = str(row["status"] or MessageStatus.PENDING.value)
    try:
        status = MessageStatus(raw_status)
    except ValueError:
        status = MessageStatus.PENDING
    raw_attempts = row["attempt_count"] if "attempt_count" in row.keys() else 0  # noqa: SIM118
    return MailboxMessage(
        message_id=int(row["id"]),
        logical_seat=str(row["logical_seat"]),
        scope=str(row["scope"] or "member"),
        sender=str(row["sender"] or ""),
        recipient=str(row["recipient"] or row["logical_seat"]),
        body=str(row["body"] or ""),
        priority=prio,
        delivery=delivery,
        coalesce_key=str(row["coalesce_key"]) if row["coalesce_key"] is not None else None,
        status=status,
        claim_token=str(row["claim_token"]) if row["claim_token"] is not None else None,
        created_at=float(row["created_at"]),
        updated_at=float(row["updated_at"]),
        acked_at=float(row["acked_at"]) if row["acked_at"] is not None else None,
        attempt_count=max(0, int(raw_attempts or 0)),
    )


def _row_to_command(row: sqlite3.Row) -> ControlCommand:
    raw_status = str(row["status"] or ControlCommandStatus.PENDING.value)
    try:
        status = ControlCommandStatus(raw_status)
    except ValueError:
        status = ControlCommandStatus.PENDING
    payload: dict[str, Any] = {}
    raw_payload = row["payload_json"]
    if isinstance(raw_payload, str) and raw_payload.strip():
        with suppress(json.JSONDecodeError, TypeError):
            parsed = json.loads(raw_payload)
            if isinstance(parsed, dict):
                payload = parsed
    raw_attempts = row["attempt_count"] if "attempt_count" in row.keys() else 0  # noqa: SIM118
    return ControlCommand(
        command_id=int(row["id"]),
        channel=str(row["channel"]),
        kind=str(row["kind"]),
        source=str(row["source"] or ""),
        payload=payload,
        coalesce_key=str(row["coalesce_key"]) if row["coalesce_key"] is not None else None,
        status=status,
        claim_token=str(row["claim_token"]) if row["claim_token"] is not None else None,
        created_at=float(row["created_at"]),
        acked_at=float(row["acked_at"]) if row["acked_at"] is not None else None,
        attempt_count=max(0, int(raw_attempts or 0)),
    )


def _connect_readonly_sqlite(db_path: Path, *, timeout_seconds: float) -> sqlite3.Connection:
    """Open `db_path` read-only via percent-encoded URI, falling back to `immutable=1` on RO dirs."""
    base_uri = db_path.resolve().as_uri()
    ro_uri = f"{base_uri}?mode=ro"
    conn = sqlite3.connect(
        ro_uri,
        uri=True,
        timeout=timeout_seconds,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    try:
        conn.execute(f"PRAGMA busy_timeout = {int(timeout_seconds * 1000)};")
        # Probe schema read immediately so WAL `-shm` failure on read-only directories falls back cleanly.
        conn.execute("SELECT 1 FROM sqlite_master LIMIT 1;").fetchone()
        return conn
    except sqlite3.OperationalError:
        with suppress(sqlite3.Error):
            conn.close()
        imm_uri = f"{base_uri}?mode=ro&immutable=1"
        imm_conn = sqlite3.connect(
            imm_uri,
            uri=True,
            timeout=timeout_seconds,
            isolation_level=None,
            check_same_thread=False,
        )
        imm_conn.row_factory = sqlite3.Row
        return imm_conn


class SessionMailbox:
    """Single-owner SQLite WAL mailbox and control-command queue for one ForeRSI session."""

    def __init__(
        self,
        session_directory: Path,
        *,
        read_only: bool = False,
    ) -> None:
        self.session_directory = session_directory.expanduser().resolve()
        self.db_path = mailbox_db_path(self.session_directory)
        self.read_only = read_only
        self.wake_bus = get_seat_wake_bus(self.session_directory)
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None
        self._schema_initialized: bool = False

    @property
    def exists(self) -> bool:
        """Return whether `<session>/runtime/mailbox.sqlite3` exists on disk."""
        return self.db_path.is_file()

    def close(self) -> None:
        """Close the underlying SQLite connection cleanly."""
        with self._lock:
            if self._conn is not None:
                with suppress(sqlite3.Error):
                    self._conn.close()
                self._conn = None

    def _open_connection_locked(self, *, create: bool = True) -> sqlite3.Connection | None:
        if self.read_only:
            if not self.db_path.is_file():
                return None
            return _connect_readonly_sqlite(
                self.db_path,
                timeout_seconds=_SQLITE_BUSY_TIMEOUT_MS / 1000.0,
            )
        db_existed = self.db_path.is_file()
        if not create and not db_existed:
            return None
        self.db_path.parent.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
        conn = sqlite3.connect(
            self.db_path,
            timeout=_SQLITE_BUSY_TIMEOUT_MS / 1000.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        try:
            conn.execute(f"PRAGMA busy_timeout = {_SQLITE_BUSY_TIMEOUT_MS};")
            if not self._schema_initialized or not db_existed:
                mode_row = conn.execute("PRAGMA journal_mode;").fetchone()
                if not mode_row or str(mode_row[0]).lower() != "wal":
                    conn.execute("PRAGMA journal_mode = WAL;")
            conn.execute("PRAGMA synchronous = NORMAL;")
            conn.execute("PRAGMA temp_store = MEMORY;")
            if not self._schema_initialized or not db_existed:
                conn.executescript(_SCHEMA_SQL)
                for table in ("messages", "control_commands"):
                    cols = {
                        str(r["name"])
                        for r in conn.execute(f"PRAGMA table_info({table});").fetchall()
                    }
                    if "attempt_count" not in cols:
                        conn.execute(
                            f"ALTER TABLE {table} ADD COLUMN attempt_count INTEGER NOT NULL DEFAULT 0;"
                        )
                with suppress(OSError):
                    os.chmod(self.db_path, 0o600)
                self._schema_initialized = True
        except BaseException:
            with suppress(sqlite3.Error):
                conn.close()
            raise
        return conn

    def _connect_locked(self, *, create: bool = True) -> sqlite3.Connection | None:
        if self._conn is not None:
            return self._conn
        conn = self._open_connection_locked(create=create)
        if conn is not None:
            self._conn = conn
        return conn

    @contextmanager
    def _use_conn(self, *, create: bool = True) -> Generator[sqlite3.Connection | None]:
        """Acquire `self._lock` and yield a connection, closing immediately on Windows (`WinError 32`)."""
        with self._lock:
            if os.name == "nt":
                conn = self._open_connection_locked(create=create)
                try:
                    yield conn
                finally:
                    if conn is not None:
                        with suppress(sqlite3.Error):
                            conn.close()
                return
            yield self._connect_locked(create=create)

    def ensure_initialized(self) -> bool:
        """Create `<session>/runtime/mailbox.sqlite3` and schema if writable."""
        if self.read_only:
            return self.exists
        with self._use_conn(create=True) as conn:
            return conn is not None

    def read_data_version(self) -> int | None:
        """Return `PRAGMA data_version` on this connection (changes ONLY on external commits)."""
        with self._use_conn(create=False) as conn:
            if conn is None:
                return None
            row = conn.execute("PRAGMA data_version;").fetchone()
            return int(row[0]) if row is not None else None

    # ------------------------------------------------------------------
    # Data plane: `messages` table (two-phase PENDING -> IN_FLIGHT -> ACKED / NACK)
    # ------------------------------------------------------------------

    def enqueue_message(
        self,
        logical_seat: str,
        *,
        sender: str,
        body: str,
        recipient: str | None = None,
        scope: str = "member",
        priority: MessagePriority | None = None,
        delivery: MessageDelivery = MessageDelivery.NEXT_STEP,
        coalesce_key: str | None = None,
        audit_only: bool = False,
        notify: bool = True,
    ) -> MailboxMessage | None:
        """Durably enqueue (or coalesce) one message for `logical_seat` and wake its bus."""
        if self.read_only:
            raise RuntimeError("Cannot enqueue messages on a read-only SessionMailbox.")
        clean_seat = canonicalize_logical_seat(logical_seat)
        clean_body = (body or "").strip()
        clean_sender = (sender or "system").strip()
        clean_recipient = (recipient or clean_seat).strip() or clean_seat
        clean_key = (coalesce_key or "").strip() or None
        if not clean_seat or not clean_body:
            return None
        eff_priority = (
            priority
            if priority is not None
            else classify_message_priority(clean_sender, coalesce_key=clean_key)
        )
        now = time.time()
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                if audit_only:
                    cur = conn.execute(
                        """
                        INSERT INTO messages (
                            logical_seat, scope, sender, recipient, body,
                            priority, delivery, coalesce_key, status,
                            claim_token, created_at, updated_at, acked_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?)
                        """,
                        (
                            clean_seat,
                            scope,
                            clean_sender,
                            clean_recipient,
                            clean_body,
                            int(eff_priority),
                            delivery.value,
                            clean_key,
                            MessageStatus.ACKED.value,
                            now,
                            now,
                            now,
                        ),
                    )
                    row_id = int(cur.lastrowid or 0)
                else:
                    existing: sqlite3.Row | None = None
                    if clean_key is not None:
                        existing = conn.execute(
                            """
                            SELECT * FROM messages
                            WHERE logical_seat = ? AND coalesce_key = ? AND status = 'pending'
                            ORDER BY id DESC LIMIT 1
                            """,
                            (clean_seat, clean_key),
                        ).fetchone()
                    if existing is None:
                        existing = conn.execute(
                            """
                            SELECT * FROM messages
                            WHERE logical_seat = ? AND sender = ? AND body = ? AND status = 'pending'
                            ORDER BY id DESC LIMIT 1
                            """,
                            (clean_seat, clean_sender, clean_body),
                        ).fetchone()
                    if existing is not None:
                        merged_prio = max(int(existing["priority"]), int(eff_priority))
                        merged_delivery = (
                            MessageDelivery.PREEMPT_STEER.value
                            if (
                                delivery == MessageDelivery.PREEMPT_STEER
                                or str(existing["delivery"]) == MessageDelivery.PREEMPT_STEER.value
                            )
                            else MessageDelivery.NEXT_STEP.value
                        )
                        row_id = int(existing["id"])
                        conn.execute(
                            """
                            UPDATE messages
                            SET sender = ?, recipient = ?, body = ?, priority = ?,
                                delivery = ?, updated_at = ?
                            WHERE id = ?
                            """,
                            (
                                clean_sender,
                                clean_recipient,
                                clean_body,
                                merged_prio,
                                merged_delivery,
                                now,
                                row_id,
                            ),
                        )
                    else:
                        cur = conn.execute(
                            """
                            INSERT INTO messages (
                                logical_seat, scope, sender, recipient, body,
                                priority, delivery, coalesce_key, status,
                                claim_token, created_at, updated_at, acked_at
                            )
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', NULL, ?, ?, NULL)
                            """,
                            (
                                clean_seat,
                                scope,
                                clean_sender,
                                clean_recipient,
                                clean_body,
                                int(eff_priority),
                                delivery.value,
                                clean_key,
                                now,
                                now,
                            ),
                        )
                        row_id = int(cur.lastrowid or 0)
                row = conn.execute("SELECT * FROM messages WHERE id = ?", (row_id,)).fetchone()
                conn.execute("COMMIT;")
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise
        msg = _row_to_message(row) if row is not None else None
        if notify and not audit_only and msg is not None:
            self.wake_bus.notify_seat(clean_seat)
        return msg

    def peek_pending(
        self,
        logical_seat: str,
        *,
        min_priority: MessagePriority | None = None,
        limit: int | None = None,
    ) -> list[MailboxMessage]:
        """Return currently `PENDING` messages for `logical_seat` ordered by `priority DESC, id ASC`."""
        clean_seat = canonicalize_logical_seat(logical_seat)
        if not clean_seat:
            return []
        with self._use_conn(create=False) as conn:
            if conn is None:
                return []
            clauses = ["logical_seat = ?", "status = 'pending'"]
            params: list[object] = [clean_seat]
            if min_priority is not None:
                clauses.append("priority >= ?")
                params.append(int(min_priority))
            sql = f"SELECT * FROM messages WHERE {' AND '.join(clauses)} ORDER BY priority DESC, id ASC"
            if limit is not None and limit > 0:
                sql += " LIMIT ?"
                params.append(int(limit))
            rows = conn.execute(sql, params).fetchall()
        return [_row_to_message(r) for r in rows]

    def has_pending(
        self,
        logical_seat: str,
        *,
        min_priority: MessagePriority | None = None,
    ) -> bool:
        """Return `True` when `logical_seat` has at least one `PENDING` message."""
        clean_seat = canonicalize_logical_seat(logical_seat)
        if not clean_seat:
            return False
        with self._use_conn(create=False) as conn:
            if conn is None:
                return False
            if min_priority is not None:
                row = conn.execute(
                    """
                    SELECT 1 FROM messages
                    WHERE logical_seat = ? AND status = 'pending' AND priority >= ?
                    LIMIT 1
                    """,
                    (clean_seat, int(min_priority)),
                ).fetchone()
            else:
                row = conn.execute(
                    """
                    SELECT 1 FROM messages
                    WHERE logical_seat = ? AND status = 'pending'
                    LIMIT 1
                    """,
                    (clean_seat,),
                ).fetchone()
        return row is not None

    def claim_pending(
        self,
        logical_seat: str,
        *,
        max_messages: int = _DEFAULT_MAX_CLAIM,
        min_priority: MessagePriority | None = None,
        max_bytes: int | None = None,
        claim_token: str | None = None,
    ) -> tuple[str, list[MailboxMessage]]:
        """Atomically transition up to `max_messages` `PENDING` rows for `logical_seat` to `IN_FLIGHT`.

        When `max_bytes` is set, ALWAYS claims at least the 1st complete message regardless of size
        (preventing >`max_bytes` head-of-line deadlock) and leaves overflow messages `#2..#N`
        untouched in `PENDING` for the next turn (zero mid-body slicing, zero swallowed messages).
        """
        if self.read_only:
            raise RuntimeError("Cannot claim messages on a read-only SessionMailbox.")
        clean_seat = canonicalize_logical_seat(logical_seat)
        token = claim_token or uuid.uuid4().hex
        if not clean_seat or max_messages <= 0:
            return (token, [])
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                clauses = ["logical_seat = ?", "status = 'pending'"]
                params: list[object] = [clean_seat]
                if min_priority is not None:
                    clauses.append("priority >= ?")
                    params.append(int(min_priority))
                params.append(int(max_messages))
                rows = conn.execute(
                    f"""
                    SELECT * FROM messages
                    WHERE {" AND ".join(clauses)}
                    ORDER BY priority DESC, id ASC
                    LIMIT ?
                    """,
                    params,
                ).fetchall()
                if not rows:
                    conn.execute("COMMIT;")
                    return (token, [])
                selected_rows: list[sqlite3.Row] = []
                if max_bytes is not None and max_bytes > 0:
                    used_bytes = 0
                    for idx, row in enumerate(rows):
                        sender_s = str(row["sender"] or "")
                        body_s = str(row["body"] or "")
                        entry_bytes = len(f"{sender_s}: {body_s}\n\n".encode())
                        if idx == 0 or used_bytes + entry_bytes <= max_bytes:
                            selected_rows.append(row)
                            used_bytes += entry_bytes
                        else:
                            break
                else:
                    selected_rows = list(rows)
                ids = [int(r["id"]) for r in selected_rows]
                placeholders = ",".join("?" for _ in ids)
                conn.execute(
                    f"""
                    UPDATE messages
                    SET status = 'in_flight', claim_token = ?
                    WHERE id IN ({placeholders})
                    """,
                    [token, *ids],
                )
                claimed_rows = conn.execute(
                    f"""
                    SELECT * FROM messages
                    WHERE id IN ({placeholders})
                    ORDER BY priority DESC, id ASC
                    """,
                    ids,
                ).fetchall()
                conn.execute("COMMIT;")
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise
        return (token, [_row_to_message(r) for r in claimed_rows])

    @contextmanager
    def lease_messages(
        self,
        logical_seat: str,
        *,
        max_messages: int = _DEFAULT_MAX_CLAIM,
        min_priority: MessagePriority | None = None,
        max_bytes: int | None = None,
        max_attempts: int = _DEFAULT_MAX_DELIVERY_ATTEMPTS,
    ) -> Generator[list[MailboxMessage]]:
        """Two-short-transaction message lease (`<1ms` CLAIM -> yield with ZERO DB lock -> ACK/NACK).

        On normal exit: ACKs the leased batch.
        On `asyncio.CancelledError`: NACKs back to `PENDING` without incrementing `attempt_count`.
        On `Exception`: NACKs and increments `attempt_count`, quarantining poison messages into
        `dead_letter` once `attempt_count >= max_attempts`.
        """
        token, claimed = self.claim_pending(
            logical_seat,
            max_messages=max_messages,
            min_priority=min_priority,
            max_bytes=max_bytes,
        )
        if not claimed:
            yield []
            return
        try:
            yield claimed
        except asyncio.CancelledError:
            self.nack_messages(claim_token=token, notify=False, record_failure=False)
            raise
        except Exception:
            self.nack_messages(
                claim_token=token,
                notify=False,
                record_failure=True,
                max_attempts=max_attempts,
            )
            raise
        except BaseException:
            self.nack_messages(claim_token=token, notify=False, record_failure=False)
            raise
        else:
            self.ack_messages(claim_token=token)

    def ack_messages(
        self,
        *,
        claim_token: str | None = None,
        message_ids: Sequence[int] | None = None,
    ) -> int:
        """Mark claimed `IN_FLIGHT` (or explicit `message_ids`) messages as `ACKED`."""
        if self.read_only:
            return 0
        ids = [int(mid) for mid in (message_ids or ()) if int(mid) > 0]
        if not claim_token and not ids:
            return 0
        now = time.time()
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                if claim_token and ids:
                    ph = ",".join("?" for _ in ids)
                    cur = conn.execute(
                        f"""
                        UPDATE messages
                        SET status = 'acked', acked_at = ?, updated_at = ?
                        WHERE status != 'acked' AND (claim_token = ? OR id IN ({ph}))
                        """,
                        [now, now, claim_token, *ids],
                    )
                elif claim_token:
                    cur = conn.execute(
                        """
                        UPDATE messages
                        SET status = 'acked', acked_at = ?, updated_at = ?
                        WHERE status = 'in_flight' AND claim_token = ?
                        """,
                        (now, now, claim_token),
                    )
                else:
                    ph = ",".join("?" for _ in ids)
                    cur = conn.execute(
                        f"""
                        UPDATE messages
                        SET status = 'acked', acked_at = ?, updated_at = ?
                        WHERE status != 'acked' AND id IN ({ph})
                        """,
                        [now, now, *ids],
                    )
                count = int(cur.rowcount or 0)
                conn.execute("COMMIT;")
                return count
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise

    def nack_messages(
        self,
        *,
        claim_token: str | None = None,
        message_ids: Sequence[int] | None = None,
        notify: bool = True,
        record_failure: bool = False,
        max_attempts: int = _DEFAULT_MAX_DELIVERY_ATTEMPTS,
    ) -> int:
        """Return `IN_FLIGHT` messages back to `PENDING` (or `DEAD_LETTER` after `max_attempts` crashes).

        If a newer `PENDING` row already exists for the same `(logical_seat, coalesce_key)`,
        marks the superseded `IN_FLIGHT` row `ACKED` instead of resurrecting stale content.
        """
        if self.read_only:
            return 0
        ids = [int(mid) for mid in (message_ids or ()) if int(mid) > 0]
        if not claim_token and not ids:
            return 0
        now = time.time()
        requeue_seats: list[str] = []
        dead_lettered: list[tuple[int, str, int]] = []
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                if claim_token and ids:
                    ph = ",".join("?" for _ in ids)
                    target_rows = conn.execute(
                        f"""
                        SELECT id, logical_seat, coalesce_key, updated_at, attempt_count FROM messages
                        WHERE status = 'in_flight' AND (claim_token = ? OR id IN ({ph}))
                        ORDER BY id ASC
                        """,
                        [claim_token, *ids],
                    ).fetchall()
                elif claim_token:
                    target_rows = conn.execute(
                        """
                        SELECT id, logical_seat, coalesce_key, updated_at, attempt_count FROM messages
                        WHERE status = 'in_flight' AND claim_token = ?
                        ORDER BY id ASC
                        """,
                        (claim_token,),
                    ).fetchall()
                else:
                    ph = ",".join("?" for _ in ids)
                    target_rows = conn.execute(
                        f"""
                        SELECT id, logical_seat, coalesce_key, updated_at, attempt_count FROM messages
                        WHERE status = 'in_flight' AND id IN ({ph})
                        ORDER BY id ASC
                        """,
                        ids,
                    ).fetchall()

                latest_in_batch: dict[tuple[str, str], tuple[float, int]] = {}
                for r in target_rows:
                    ckey = str(r["coalesce_key"] or "").strip()
                    if ckey:
                        key = (str(r["logical_seat"]), ckey)
                        cand = (float(r["updated_at"]), int(r["id"]))
                        prev = latest_in_batch.get(key)
                        if prev is None or cand > prev:
                            latest_in_batch[key] = cand

                ack_ids: list[int] = []
                dead_ids: list[int] = []
                requeue_ids: list[int] = []
                requeue_keyed: list[tuple[int, str, str, float]] = []
                seen_seats: set[str] = set()
                for r in target_rows:
                    row_id = int(r["id"])
                    seat = str(r["logical_seat"])
                    ckey = str(r["coalesce_key"] or "").strip()
                    row_updated = float(r["updated_at"])
                    next_attempts = int(r["attempt_count"] or 0) + (1 if record_failure else 0)
                    superseded = False
                    if ckey:
                        if latest_in_batch[(seat, ckey)] > (row_updated, row_id):
                            superseded = True
                        else:
                            newer = conn.execute(
                                """
                                SELECT 1 FROM messages
                                WHERE logical_seat = ? AND coalesce_key = ?
                                  AND status = 'pending' AND (id > ? OR updated_at > ?)
                                LIMIT 1
                                """,
                                (seat, ckey, row_id, row_updated),
                            ).fetchone()
                            superseded = newer is not None
                    if superseded:
                        ack_ids.append(row_id)
                    elif record_failure and next_attempts >= max_attempts:
                        dead_ids.append(row_id)
                        dead_lettered.append((row_id, seat, next_attempts))
                    else:
                        requeue_ids.append(row_id)
                        if ckey:
                            requeue_keyed.append((row_id, seat, ckey, row_updated))
                        if seat not in seen_seats:
                            seen_seats.add(seat)
                            requeue_seats.append(seat)

                if ack_ids:
                    ph = ",".join("?" for _ in ack_ids)
                    conn.execute(
                        f"""
                        UPDATE messages
                        SET status = 'acked', acked_at = ?
                        WHERE id IN ({ph})
                        """,
                        [now, *ack_ids],
                    )
                if dead_ids:
                    ph = ",".join("?" for _ in dead_ids)
                    conn.execute(
                        f"""
                        UPDATE messages
                        SET status = 'dead_letter', claim_token = NULL,
                            attempt_count = attempt_count + 1, updated_at = ?
                        WHERE id IN ({ph})
                        """,
                        [now, *dead_ids],
                    )
                for row_id, seat, ckey, row_updated in requeue_keyed:
                    conn.execute(
                        """
                        UPDATE messages
                        SET status = 'acked', acked_at = ?
                        WHERE logical_seat = ? AND coalesce_key = ?
                          AND status = 'pending'
                          AND id < ? AND updated_at <= ?
                        """,
                        (now, seat, ckey, row_id, row_updated),
                    )
                if requeue_ids:
                    ph = ",".join("?" for _ in requeue_ids)
                    attempt_clause = ", attempt_count = attempt_count + 1" if record_failure else ""
                    conn.execute(
                        f"""
                        UPDATE messages
                        SET status = 'pending', claim_token = NULL{attempt_clause}
                        WHERE id IN ({ph})
                        """,
                        requeue_ids,
                    )
                count = len(requeue_ids)
                conn.execute("COMMIT;")
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise
        for row_id, seat, attempts in dead_lettered:
            logger.error(
                "Quarantined poison mailbox message id={} for {!r} into dead_letter after {} crashes.",
                row_id,
                seat,
                attempts,
            )
        if notify and count > 0:
            for seat in requeue_seats:
                self.wake_bus.notify_seat(seat)
        return count

    def ack_pending_by_coalesce_key(
        self,
        logical_seat: str,
        coalesce_key: str,
    ) -> int:
        """Mark `PENDING` messages matching `(logical_seat, coalesce_key)` as `ACKED`."""
        if self.read_only:
            return 0
        clean_seat = canonicalize_logical_seat(logical_seat)
        clean_key = (coalesce_key or "").strip()
        if not clean_seat or not clean_key:
            return 0
        now = time.time()
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = conn.execute(
                    """
                    UPDATE messages
                    SET status = 'acked', acked_at = ?, updated_at = ?
                    WHERE logical_seat = ? AND coalesce_key = ? AND status = 'pending'
                    """,
                    (now, now, clean_seat, clean_key),
                )
                count = int(cur.rowcount or 0)
                conn.execute("COMMIT;")
                return count
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise

    def delete_claimed_messages(self, claim_token: str) -> int:
        """Remove tentative `IN_FLIGHT` rows for `claim_token` when caller handles fallback elsewhere."""
        if self.read_only or not claim_token:
            return 0
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = conn.execute(
                    "DELETE FROM messages WHERE status = 'in_flight' AND claim_token = ?",
                    (claim_token,),
                )
                count = int(cur.rowcount or 0)
                conn.execute("COMMIT;")
                return count
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise

    def claim_message_immediately(
        self,
        logical_seat: str,
        *,
        sender: str,
        body: str,
        recipient: str | None = None,
        scope: str = "member",
        priority: MessagePriority | None = None,
        delivery: MessageDelivery = MessageDelivery.PREEMPT_STEER,
        coalesce_key: str | None = None,
    ) -> tuple[str, MailboxMessage | None]:
        """Atomically insert one message directly in `IN_FLIGHT` state for immediate preempt/steer."""
        if self.read_only:
            raise RuntimeError("Cannot enqueue messages on a read-only SessionMailbox.")
        clean_seat = canonicalize_logical_seat(logical_seat)
        clean_body = (body or "").strip()
        clean_sender = (sender or "system").strip()
        clean_recipient = (recipient or clean_seat).strip() or clean_seat
        clean_key = (coalesce_key or "").strip() or None
        token = uuid.uuid4().hex
        if not clean_seat or not clean_body:
            return (token, None)
        eff_priority = (
            priority
            if priority is not None
            else classify_message_priority(clean_sender, coalesce_key=clean_key)
        )
        now = time.time()
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                if clean_key is not None:
                    # Supersede any older `PENDING` row sharing the same `(logical_seat, coalesce_key)`.
                    conn.execute(
                        """
                        UPDATE messages
                        SET status = 'acked', acked_at = ?, updated_at = ?
                        WHERE logical_seat = ? AND coalesce_key = ? AND status = 'pending'
                        """,
                        (now, now, clean_seat, clean_key),
                    )
                cur = conn.execute(
                    """
                    INSERT INTO messages (
                        logical_seat, scope, sender, recipient, body,
                        priority, delivery, coalesce_key, status,
                        claim_token, created_at, updated_at, acked_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'in_flight', ?, ?, ?, NULL)
                    """,
                    (
                        clean_seat,
                        scope,
                        clean_sender,
                        clean_recipient,
                        clean_body,
                        int(eff_priority),
                        delivery.value,
                        clean_key,
                        token,
                        now,
                        now,
                    ),
                )
                row_id = int(cur.lastrowid or 0)
                row = conn.execute("SELECT * FROM messages WHERE id = ?", (row_id,)).fetchone()
                conn.execute("COMMIT;")
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise
        return (token, _row_to_message(row) if row is not None else None)

    def recover_inflight(self, logical_seat: str | None = None) -> int:
        """Reset orphaned `IN_FLIGHT` messages back to `PENDING` on startup/resume/close."""
        if self.read_only:
            return 0
        now = time.time()
        clean_seat = canonicalize_logical_seat(logical_seat) if logical_seat else ""
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                if clean_seat:
                    cur = conn.execute(
                        """
                        UPDATE messages
                        SET status = 'pending', claim_token = NULL, updated_at = ?
                        WHERE logical_seat = ? AND status = 'in_flight'
                        """,
                        (now, clean_seat),
                    )
                else:
                    cur = conn.execute(
                        """
                        UPDATE messages
                        SET status = 'pending', claim_token = NULL, updated_at = ?
                        WHERE status = 'in_flight'
                        """,
                        (now,),
                    )
                count = int(cur.rowcount or 0)
                conn.execute("COMMIT;")
                return count
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise

    def clear_pending(
        self,
        logical_seat: str | None = None,
        *,
        max_priority: MessagePriority | None = None,
    ) -> int:
        """Mark `PENDING` messages (optionally bounded by `max_priority`) as `ACKED`.

        Passing `max_priority=MessagePriority.PEER` clears stale routine peer chatter while
        preserving `OVERSIGHT`, `WATCHDOG`, and `OPERATOR` directives intact.
        """
        if self.read_only:
            return 0
        now = time.time()
        clean_seat = canonicalize_logical_seat(logical_seat) if logical_seat else ""
        clauses = ["status = 'pending'"]
        params: list[object] = [now, now]
        if clean_seat:
            clauses.append("logical_seat = ?")
            params.append(clean_seat)
        if max_priority is not None:
            clauses.append("priority <= ?")
            params.append(int(max_priority))
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = conn.execute(
                    f"""
                    UPDATE messages
                    SET status = 'acked', acked_at = ?, updated_at = ?
                    WHERE {" AND ".join(clauses)}
                    """,
                    params,
                )
                count = int(cur.rowcount or 0)
                conn.execute("COMMIT;")
                return count
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise

    # ------------------------------------------------------------------
    # Control plane: `control_commands` table
    # ------------------------------------------------------------------

    def enqueue_command(
        self,
        channel: str,
        kind: str,
        *,
        source: str = "",
        payload: Mapping[str, Any] | None = None,
        coalesce_key: str | None = None,
        notify: bool = True,
    ) -> ControlCommand:
        """Atomically append or coalesce one durable control command on `channel`."""
        if self.read_only:
            raise RuntimeError("Cannot enqueue control commands on a read-only SessionMailbox.")
        clean_ch = channel.strip()
        clean_kind = kind.strip()
        clean_src = (source or "").strip()
        clean_key = (coalesce_key or "").strip() or None
        payload_text = json.dumps(dict(payload or {}), ensure_ascii=False, sort_keys=True)
        now = time.time()
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                existing: sqlite3.Row | None = None
                if clean_key is not None:
                    existing = conn.execute(
                        """
                        SELECT * FROM control_commands
                        WHERE channel = ? AND coalesce_key = ? AND status = 'pending'
                        ORDER BY id DESC LIMIT 1
                        """,
                        (clean_ch, clean_key),
                    ).fetchone()
                if existing is not None:
                    row_id = int(existing["id"])
                    conn.execute(
                        """
                        UPDATE control_commands
                        SET kind = ?, source = ?, payload_json = ?, created_at = ?
                        WHERE id = ?
                        """,
                        (clean_kind, clean_src, payload_text, now, row_id),
                    )
                else:
                    cur = conn.execute(
                        """
                        INSERT INTO control_commands (
                            channel, kind, source, payload_json, coalesce_key,
                            status, claim_token, created_at, acked_at
                        )
                        VALUES (?, ?, ?, ?, ?, 'pending', NULL, ?, NULL)
                        """,
                        (clean_ch, clean_kind, clean_src, payload_text, clean_key, now),
                    )
                    row_id = int(cur.lastrowid or 0)
                row = conn.execute(
                    "SELECT * FROM control_commands WHERE id = ?",
                    (row_id,),
                ).fetchone()
                conn.execute("COMMIT;")
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise
        cmd = _row_to_command(row)
        if notify:
            self.wake_bus.notify_channel(clean_ch)
        return cmd

    def peek_commands(
        self,
        channel: str,
        *,
        kinds: Sequence[str] | None = None,
    ) -> list[ControlCommand]:
        """Return `PENDING` control commands for `channel` in FIFO order."""
        clean_ch = channel.strip()
        if not clean_ch:
            return []
        with self._use_conn(create=False) as conn:
            if conn is None:
                return []
            clauses = ["channel = ?", "status = 'pending'"]
            params: list[object] = [clean_ch]
            if kinds:
                ph = ",".join("?" for _ in kinds)
                clauses.append(f"kind IN ({ph})")
                params.extend(k.strip() for k in kinds)
            rows = conn.execute(
                f"SELECT * FROM control_commands WHERE {' AND '.join(clauses)} ORDER BY id ASC",
                params,
            ).fetchall()
        return [_row_to_command(r) for r in rows]

    def claim_commands(
        self,
        channel: str,
        *,
        kinds: Sequence[str] | None = None,
        limit: int = 64,
        claim_token: str | None = None,
    ) -> tuple[str, list[ControlCommand]]:
        """Atomically claim up to `limit` `PENDING` control commands on `channel`."""
        if self.read_only:
            raise RuntimeError("Cannot claim control commands on a read-only SessionMailbox.")
        clean_ch = channel.strip()
        token = claim_token or uuid.uuid4().hex
        if not clean_ch or limit <= 0:
            return (token, [])
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                clauses = ["channel = ?", "status = 'pending'"]
                params: list[object] = [clean_ch]
                if kinds:
                    ph = ",".join("?" for _ in kinds)
                    clauses.append(f"kind IN ({ph})")
                    params.extend(k.strip() for k in kinds)
                params.append(int(limit))
                rows = conn.execute(
                    f"""
                    SELECT * FROM control_commands
                    WHERE {" AND ".join(clauses)}
                    ORDER BY id ASC LIMIT ?
                    """,
                    params,
                ).fetchall()
                if not rows:
                    conn.execute("COMMIT;")
                    return (token, [])
                ids = [int(r["id"]) for r in rows]
                ph = ",".join("?" for _ in ids)
                conn.execute(
                    f"""
                    UPDATE control_commands
                    SET status = 'claimed', claim_token = ?
                    WHERE id IN ({ph})
                    """,
                    [token, *ids],
                )
                claimed = conn.execute(
                    f"SELECT * FROM control_commands WHERE id IN ({ph}) ORDER BY id ASC",
                    ids,
                ).fetchall()
                conn.execute("COMMIT;")
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise
        return (token, [_row_to_command(r) for r in claimed])

    @contextmanager
    def lease_control_commands(
        self,
        channel: str,
        *,
        kinds: Sequence[str] | None = None,
        limit: int = 64,
        max_attempts: int = _DEFAULT_MAX_DELIVERY_ATTEMPTS,
    ) -> Generator[list[ControlCommand]]:
        """Two-short-transaction control-command lease (`<1ms` CLAIM -> yield with ZERO DB lock -> ACK/NACK).

        On normal exit: ACKs the leased batch.
        On `asyncio.CancelledError`: NACKs back to `PENDING` without incrementing `attempt_count`.
        On `Exception`: NACKs and increments `attempt_count`, quarantining poison commands into
        `dead_letter` once `attempt_count >= max_attempts`.
        """
        token, claimed = self.claim_commands(channel, kinds=kinds, limit=limit)
        if not claimed:
            yield []
            return
        try:
            yield claimed
        except asyncio.CancelledError:
            self.nack_commands(claim_token=token, notify=False, record_failure=False)
            raise
        except Exception:
            self.nack_commands(
                claim_token=token,
                notify=False,
                record_failure=True,
                max_attempts=max_attempts,
            )
            raise
        except BaseException:
            self.nack_commands(claim_token=token, notify=False, record_failure=False)
            raise
        else:
            self.ack_commands(claim_token=token)

    def ack_commands(
        self,
        *,
        claim_token: str | None = None,
        command_ids: Sequence[int] | None = None,
    ) -> int:
        """Mark claimed or explicit `control_commands` rows as `ACKED`."""
        if self.read_only:
            return 0
        ids = [int(cid) for cid in (command_ids or ()) if int(cid) > 0]
        if not claim_token and not ids:
            return 0
        now = time.time()
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                if claim_token and ids:
                    ph = ",".join("?" for _ in ids)
                    cur = conn.execute(
                        f"""
                        UPDATE control_commands
                        SET status = 'acked', acked_at = ?
                        WHERE status != 'acked' AND (claim_token = ? OR id IN ({ph}))
                        """,
                        [now, claim_token, *ids],
                    )
                elif claim_token:
                    cur = conn.execute(
                        """
                        UPDATE control_commands
                        SET status = 'acked', acked_at = ?
                        WHERE status = 'claimed' AND claim_token = ?
                        """,
                        (now, claim_token),
                    )
                else:
                    ph = ",".join("?" for _ in ids)
                    cur = conn.execute(
                        f"""
                        UPDATE control_commands
                        SET status = 'acked', acked_at = ?
                        WHERE status != 'acked' AND id IN ({ph})
                        """,
                        [now, *ids],
                    )
                count = int(cur.rowcount or 0)
                conn.execute("COMMIT;")
                return count
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise

    def nack_commands(
        self,
        *,
        claim_token: str | None = None,
        command_ids: Sequence[int] | None = None,
        notify: bool = True,
        record_failure: bool = False,
        max_attempts: int = _DEFAULT_MAX_DELIVERY_ATTEMPTS,
    ) -> int:
        """Return `CLAIMED` commands back to `PENDING` (or `DEAD_LETTER` after `max_attempts` crashes)."""
        if self.read_only:
            return 0
        ids = [int(cid) for cid in (command_ids or ()) if int(cid) > 0]
        if not claim_token and not ids:
            return 0
        channels: list[str] = []
        dead_lettered: list[tuple[int, str, str, int]] = []
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                if claim_token and ids:
                    ph = ",".join("?" for _ in ids)
                    target_rows = conn.execute(
                        f"""
                        SELECT id, channel, kind, attempt_count FROM control_commands
                        WHERE status = 'claimed' AND (claim_token = ? OR id IN ({ph}))
                        """,
                        [claim_token, *ids],
                    ).fetchall()
                elif claim_token:
                    target_rows = conn.execute(
                        """
                        SELECT id, channel, kind, attempt_count FROM control_commands
                        WHERE status = 'claimed' AND claim_token = ?
                        """,
                        (claim_token,),
                    ).fetchall()
                else:
                    ph = ",".join("?" for _ in ids)
                    target_rows = conn.execute(
                        f"""
                        SELECT id, channel, kind, attempt_count FROM control_commands
                        WHERE status = 'claimed' AND id IN ({ph})
                        """,
                        ids,
                    ).fetchall()
                requeue_ids: list[int] = []
                dead_ids: list[int] = []
                seen_channels: set[str] = set()
                for r in target_rows:
                    cid = int(r["id"])
                    ch = str(r["channel"])
                    kind = str(r["kind"])
                    next_attempts = int(r["attempt_count"] or 0) + (1 if record_failure else 0)
                    if record_failure and next_attempts >= max_attempts:
                        dead_ids.append(cid)
                        dead_lettered.append((cid, ch, kind, next_attempts))
                    else:
                        requeue_ids.append(cid)
                        if ch not in seen_channels:
                            seen_channels.add(ch)
                            channels.append(ch)
                if dead_ids:
                    ph = ",".join("?" for _ in dead_ids)
                    conn.execute(
                        f"""
                        UPDATE control_commands
                        SET status = 'dead_letter', claim_token = NULL,
                            attempt_count = attempt_count + 1
                        WHERE id IN ({ph})
                        """,
                        dead_ids,
                    )
                if requeue_ids:
                    ph = ",".join("?" for _ in requeue_ids)
                    attempt_clause = ", attempt_count = attempt_count + 1" if record_failure else ""
                    conn.execute(
                        f"""
                        UPDATE control_commands
                        SET status = 'pending', claim_token = NULL{attempt_clause}
                        WHERE id IN ({ph})
                        """,
                        requeue_ids,
                    )
                count = len(requeue_ids)
                conn.execute("COMMIT;")
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise
        for cid, ch, kind, attempts in dead_lettered:
            logger.error(
                "Quarantined poison control command id={} ({}/{}) into dead_letter after {} crashes.",
                cid,
                ch,
                kind,
                attempts,
            )
        if notify and count > 0:
            for ch in channels:
                self.wake_bus.notify_channel(ch)
        return count

    def recover_claimed_commands(self, channel: str | None = None) -> int:
        """Reset orphaned `CLAIMED` control commands back to `PENDING` on startup/resume."""
        if self.read_only:
            return 0
        clean_ch = (channel or "").strip()
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                if clean_ch:
                    cur = conn.execute(
                        """
                        UPDATE control_commands
                        SET status = 'pending', claim_token = NULL
                        WHERE channel = ? AND status = 'claimed'
                        """,
                        (clean_ch,),
                    )
                else:
                    cur = conn.execute(
                        """
                        UPDATE control_commands
                        SET status = 'pending', claim_token = NULL
                        WHERE status = 'claimed'
                        """
                    )
                count = int(cur.rowcount or 0)
                conn.execute("COMMIT;")
                return count
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise

    def clear_commands(
        self,
        channel: str,
        *,
        kinds: Sequence[str] | None = None,
    ) -> int:
        """Ack/clear pending control commands on `channel`."""
        if self.read_only:
            return 0
        clean_ch = channel.strip()
        if not clean_ch:
            return 0
        now = time.time()
        clauses = ["channel = ?", "status != 'acked'"]
        params: list[object] = [now, clean_ch]
        if kinds:
            ph = ",".join("?" for _ in kinds)
            clauses.append(f"kind IN ({ph})")
            params.extend(k.strip() for k in kinds)
        with self._use_conn(create=True) as conn:
            assert conn is not None
            conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = conn.execute(
                    f"""
                    UPDATE control_commands
                    SET status = 'acked', acked_at = ?
                    WHERE {" AND ".join(clauses)}
                    """,
                    params,
                )
                count = int(cur.rowcount or 0)
                conn.execute("COMMIT;")
                return count
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK;")
                raise

    # ------------------------------------------------------------------
    # TUI Read-Only Queries
    # ------------------------------------------------------------------

    def list_channels(self) -> list[MailboxChannelSummary]:
        """Return all non-empty message channels ordered for TUI `Message space` display."""
        with self._use_conn(create=False) as conn:
            if conn is None:
                return []
            rows = conn.execute(
                """
                SELECT
                    m.logical_seat,
                    m.scope,
                    COUNT(*) AS msg_count,
                    MAX(m.id) AS latest_id,
                    MAX(m.updated_at) AS latest_updated_at
                FROM messages m
                GROUP BY m.logical_seat, m.scope
                ORDER BY
                    CASE m.scope
                        WHEN 'global' THEN 0
                        WHEN 'workgroup' THEN 1
                        ELSE 2
                    END,
                    m.logical_seat ASC
                """
            ).fetchall()
            if not rows:
                return []
            latest_ids = [int(r["latest_id"]) for r in rows]
            ph = ",".join("?" for _ in latest_ids)
            latest_rows = conn.execute(
                f"SELECT id, sender, body, updated_at FROM messages WHERE id IN ({ph})",
                latest_ids,
            ).fetchall()
            latest_by_id = {int(r["id"]): r for r in latest_rows}
        summaries: list[MailboxChannelSummary] = []
        for r in rows:
            seat = str(r["logical_seat"])
            scope = str(r["scope"] or "member")
            ch_key, group, audience = _channel_metadata_for_seat(seat, scope)
            latest = latest_by_id.get(int(r["latest_id"]))
            latest_ts = _format_utc_clock(float(latest["updated_at"])) if latest else ""
            latest_sum = (
                _summarize_preview(f"{latest['sender']}: {latest['body']}")
                if latest is not None
                else ""
            )
            summaries.append(
                MailboxChannelSummary(
                    channel_key=ch_key,
                    logical_seat=seat,
                    scope=scope,
                    audience=audience,
                    group=group,
                    message_count=int(r["msg_count"]),
                    latest_timestamp=latest_ts,
                    latest_summary=latest_sum,
                    latest_updated_at=float(r["latest_updated_at"] or 0.0),
                )
            )
        return summaries

    def read_channel_messages(
        self,
        logical_seat: str,
        *,
        scope: str | None = None,
        limit: int = 200,
    ) -> list[MailboxMessage]:
        """Return newest-first messages for one TUI `Message space` channel."""
        clean_seat = canonicalize_logical_seat(logical_seat)
        if not clean_seat:
            return []
        with self._use_conn(create=False) as conn:
            if conn is None:
                return []
            clauses = ["logical_seat = ?"]
            params: list[object] = [clean_seat]
            if scope:
                clauses.append("scope = ?")
                params.append(scope)
            params.append(max(1, int(limit)))
            rows = conn.execute(
                f"""
                SELECT * FROM messages
                WHERE {" AND ".join(clauses)}
                ORDER BY id DESC LIMIT ?
                """,
                params,
            ).fetchall()
        return [_row_to_message(r) for r in rows]


def open_readonly_mailbox(session_directory: Path) -> SessionMailbox | None:
    """Open a read-only `SessionMailbox` when `<session>/runtime/mailbox.sqlite3` exists."""
    mb = SessionMailbox(session_directory, read_only=True)
    if not mb.exists:
        return None
    return mb


def _mailbox_stat_token(db_path: Path) -> tuple[int, int, int, int] | None:
    """Return a zero-handle `(db_mtime_ns, db_size, wal_mtime_ns, wal_size)` token for Windows."""
    try:
        db_st = db_path.stat()
    except OSError:
        return None
    wal_mtime = 0
    wal_size = 0
    with suppress(OSError):
        wal_st = db_path.with_name(f"{db_path.name}-wal").stat()
        wal_mtime = wal_st.st_mtime_ns
        wal_size = wal_st.st_size
    return (db_st.st_mtime_ns, db_st.st_size, wal_mtime, wal_size)


class CrossProcessMailboxWatcher:
    """Zero-scan external-commit detector using SQLite `PRAGMA data_version` (or stat tokens on Windows).

    On POSIX, when bound to the process's `SessionMailbox`, queries `PRAGMA data_version` on that
    same connection so local writes never trigger spurious self-wakeups while commits from any
    other process (or separate connection) bump `data_version` immediately. On Windows, tracks
    zero-handle `os.stat()` tokens on `mailbox.sqlite3` and its `-wal` sibling so no idle SQLite
    file handle blocks external `shutil.rmtree()` / `forersi delete` with `WinError 32`.
    """

    def __init__(
        self,
        session_directory: Path,
        *,
        mailbox: SessionMailbox | None = None,
    ) -> None:
        self.session_directory = session_directory.expanduser().resolve()
        self.db_path = mailbox_db_path(self.session_directory)
        self._mailbox = mailbox
        self.wake_bus = get_seat_wake_bus(self.session_directory)
        self._lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None
        self._last_data_version: int | None = None
        self._last_stat_token: tuple[int, int, int, int] | None = None

    def close(self) -> None:
        """Close any standalone read-only sentinel SQLite connection."""
        with self._lock:
            if self._conn is not None:
                with suppress(sqlite3.Error):
                    self._conn.close()
                self._conn = None
            self._last_data_version = None
            self._last_stat_token = None

    def check_changed_sync(self) -> bool:
        """Return `True` iff an external connection/process committed since the last check."""
        if os.name == "nt":
            token = _mailbox_stat_token(self.db_path)
            if token is None:
                return False
            with self._lock:
                if self._last_stat_token is None:
                    self._last_stat_token = token
                    return True
                if token != self._last_stat_token:
                    self._last_stat_token = token
                    return True
                return False
        if not self.db_path.is_file():
            return False
        with self._lock:
            try:
                if self._mailbox is not None:
                    version = self._mailbox.read_data_version()
                    if version is None:
                        return False
                else:
                    if self._conn is None:
                        self._conn = _connect_readonly_sqlite(self.db_path, timeout_seconds=1.0)
                    row = self._conn.execute("PRAGMA data_version;").fetchone()
                    version = int(row[0]) if row is not None else 0
            except sqlite3.Error:
                if self._conn is not None:
                    with suppress(sqlite3.Error):
                        self._conn.close()
                    self._conn = None
                return False
            if self._last_data_version is None:
                self._last_data_version = version
                return True
            if version != self._last_data_version:
                self._last_data_version = version
                return True
            return False

    async def poll_and_notify(self) -> bool:
        """Check `PRAGMA data_version` off-loop and wake `SeatWakeBus` if changed."""
        changed = await asyncio.to_thread(self.check_changed_sync)
        if changed:
            self.wake_bus.notify_all()
        return changed

    async def run_forever(
        self,
        stop_event: asyncio.Event,
        *,
        poll_interval_seconds: float = _CROSS_PROCESS_POLL_SECONDS,
    ) -> None:
        """Watch `PRAGMA data_version` until `stop_event` is set, waking `SeatWakeBus` on external writes."""
        try:
            # Prime baseline data_version cleanly.
            await asyncio.to_thread(self.check_changed_sync)
            while not stop_event.is_set():
                with suppress(TimeoutError):
                    await asyncio.wait_for(
                        stop_event.wait(),
                        timeout=max(0.1, poll_interval_seconds),
                    )
                if stop_event.is_set():
                    break
                await self.poll_and_notify()
        finally:
            self.close()
