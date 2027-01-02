# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single SQLite WAL state store (`account_state.db`) for multi-account pools, leases, and quotas."""

from __future__ import annotations

import json
import os
import random
import socket
import sqlite3
import threading
import time
from collections.abc import Callable, Collection, Generator, Mapping, Sequence
from contextlib import closing, contextmanager, suppress
from pathlib import Path

from forersi.config import user_state_dir
from forersi.utils.process import is_pid_alive

__all__ = [
    "OCCUPANCY_TTL_SECONDS",
    "account_state_db_path",
    "account_state_version",
    "clear_pid_occupancy",
    "clear_session_occupancy",
    "delete_named_pool",
    "fetch_all",
    "fetch_one",
    "get_active_profile",
    "get_live_occupancy_loads",
    "get_live_occupancy_loads_in_tx",
    "get_named_pools",
    "get_quota_snapshot",
    "get_session_pool_rows",
    "get_session_seat_leases",
    "has_explicit_session_oauth_policy",
    "immediate_account_tx",
    "load_burst_cooldown_rows",
    "load_exhaustion_rows",
    "load_model_incompatibility_rows",
    "open_account_state",
    "prune_dead_occupancy_in_tx",
    "read_session_seat_leases_in_tx",
    "refresh_pid_heartbeats",
    "set_active_profile",
    "upsert_named_pool",
    "upsert_quota_snapshot",
    "upsert_seat_lease_in_tx",
    "upsert_session_pool_row_in_tx",
]

OCCUPANCY_TTL_SECONDS = 1800.0
_DB_FILENAME = "account_state.db"
_BUSY_TIMEOUT_MS = 30_000
_INIT_LOCK = threading.Lock()
_INITIALIZED_DB_KEYS: set[tuple[Path, int, int]] = set()

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS state_meta (key TEXT PRIMARY KEY, version INTEGER NOT NULL DEFAULT 0);
INSERT OR IGNORE INTO state_meta (key, version) VALUES ('version', 0);
CREATE TABLE IF NOT EXISTS active_profiles (
    harness TEXT PRIMARY KEY, profile_id TEXT NOT NULL,
    generation INTEGER NOT NULL DEFAULT 1, updated_at REAL NOT NULL DEFAULT 0.0
);
CREATE TABLE IF NOT EXISTS named_pools (
    harness TEXT NOT NULL, pool_name TEXT NOT NULL, profile_ids_json TEXT NOT NULL,
    is_default INTEGER NOT NULL DEFAULT 0, updated_at REAL NOT NULL DEFAULT 0.0,
    PRIMARY KEY (harness, pool_name)
);
CREATE TABLE IF NOT EXISTS quota_exhaustions (
    harness TEXT NOT NULL, profile_id TEXT NOT NULL, model_key TEXT NOT NULL,
    exhausted_at REAL NOT NULL, resets_at REAL, reason TEXT NOT NULL DEFAULT '',
    auth_expired INTEGER NOT NULL DEFAULT 0, account_forbidden INTEGER NOT NULL DEFAULT 0,
    cred_mtime_ns INTEGER NOT NULL DEFAULT 0,
    identity TEXT NOT NULL DEFAULT '', PRIMARY KEY (harness, profile_id, model_key)
);
CREATE TABLE IF NOT EXISTS burst_cooldowns (
    harness TEXT NOT NULL, profile_id TEXT NOT NULL, model_key TEXT NOT NULL,
    recorded_at REAL NOT NULL, cooldown_until REAL NOT NULL, reason TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (harness, profile_id, model_key)
);
CREATE TABLE IF NOT EXISTS model_incompatibilities (
    harness TEXT NOT NULL, profile_id TEXT NOT NULL, model_key TEXT NOT NULL,
    recorded_at REAL NOT NULL, expires_at REAL NOT NULL, reason TEXT NOT NULL DEFAULT '',
    cred_mtime_ns INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (harness, profile_id, model_key)
);
CREATE TABLE IF NOT EXISTS quota_snapshots (
    harness TEXT NOT NULL, profile_id TEXT NOT NULL, account_key TEXT NOT NULL,
    checked_at REAL NOT NULL, next_probe_after REAL NOT NULL, readings_json TEXT NOT NULL,
    PRIMARY KEY (harness, profile_id)
);
CREATE TABLE IF NOT EXISTS session_pools (
    harness TEXT NOT NULL, session_dir TEXT NOT NULL, explicit_all INTEGER NOT NULL DEFAULT 0,
    pool_order_json TEXT, enabled_profiles_json TEXT, assignments_json TEXT NOT NULL DEFAULT '{}',
    updated_at REAL NOT NULL DEFAULT 0.0, pool_configured_at REAL NOT NULL DEFAULT 0.0,
    PRIMARY KEY (harness, session_dir)
);
CREATE TABLE IF NOT EXISTS seat_leases (
    harness TEXT NOT NULL, session_dir TEXT NOT NULL, seat TEXT NOT NULL,
    profile_id TEXT NOT NULL, model_key TEXT NOT NULL DEFAULT '*',
    weight REAL NOT NULL DEFAULT 1.0, pinned_at REAL NOT NULL DEFAULT 0.0,
    fingerprint TEXT NOT NULL DEFAULT '', organization_id TEXT NOT NULL DEFAULT '',
    lease_state TEXT NOT NULL DEFAULT 'active', anchor_long_reset_at INTEGER,
    last_turn_at REAL, host TEXT NOT NULL DEFAULT '', pid INTEGER NOT NULL DEFAULT 0,
    heartbeat_at REAL NOT NULL DEFAULT 0.0, PRIMARY KEY (harness, session_dir, seat)
);
CREATE INDEX IF NOT EXISTS idx_seat_leases_harness_live
    ON seat_leases (harness, lease_state, pid, heartbeat_at);
CREATE INDEX IF NOT EXISTS idx_seat_leases_pid ON seat_leases (host, pid);
"""


def account_state_db_path(home: Path | None = None) -> Path:
    if home is None:
        return user_state_dir() / "account_profiles" / _DB_FILENAME
    resolved = home.expanduser().resolve()
    host_homes = {Path.home().expanduser().resolve()}
    if host_env := os.environ.get("FORERSI_HOST_HOME", "").strip():
        with suppress(OSError):
            host_homes.add(Path(host_env).expanduser().resolve())
    root = (
        user_state_dir()
        if resolved in host_homes
        else resolved / ("AppData/Local/forersi" if os.name == "nt" else ".local/state/forersi")
    )
    return root / "account_profiles" / _DB_FILENAME


def _retry_on_busy(action: Callable[[], object], *, attempts: int, base_delay: float) -> None:
    for attempt in range(attempts):
        try:
            action()
            return
        except sqlite3.OperationalError as exc:
            msg = str(exc).lower()
            if ("locked" not in msg and "busy" not in msg) or attempt == attempts - 1:
                raise
            time.sleep(base_delay * (attempt + 1) + random.uniform(0.0, 0.02))


def _ensure_initialized(db_path: Path, conn: sqlite3.Connection) -> None:
    try:
        st = db_path.stat()
        cache_key = (db_path, st.st_dev, st.st_ino)
    except OSError:
        cache_key = (db_path, 0, 0)
    with _INIT_LOCK:
        if cache_key[2] != 0 and cache_key in _INITIALIZED_DB_KEYS:
            return

    def _init() -> None:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.executescript(_SCHEMA_SQL)
        cols = {str(row[1]) for row in fetch_all(conn, "PRAGMA table_info(quota_exhaustions)")}
        if "account_forbidden" not in cols:
            conn.execute(
                "ALTER TABLE quota_exhaustions ADD COLUMN account_forbidden INTEGER NOT NULL DEFAULT 0"
            )

    _retry_on_busy(_init, attempts=8, base_delay=0.02)
    if os.name != "nt":
        with suppress(OSError):
            os.chmod(db_path, 0o600)
    with suppress(OSError):
        st = db_path.stat()
        with _INIT_LOCK:
            _INITIALIZED_DB_KEYS.add((db_path, st.st_dev, st.st_ino))


@contextmanager
def open_account_state(
    *, home: Path | None = None, create: bool = True
) -> Generator[sqlite3.Connection | None]:
    """Open a short-lived WAL-mode SQLite connection to `account_state.db`."""
    db_path = account_state_db_path(home)
    if not create and not db_path.is_file():
        yield None
        return
    db_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=_BUSY_TIMEOUT_MS / 1000.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA synchronous = NORMAL")
        conn.execute(f"PRAGMA busy_timeout = {_BUSY_TIMEOUT_MS}")
        conn.execute("PRAGMA foreign_keys = ON")
        _ensure_initialized(db_path, conn)
        yield conn
    finally:
        conn.close()


@contextmanager
def immediate_account_tx(*, home: Path | None = None) -> Generator[sqlite3.Connection]:
    """Execute one atomic `BEGIN IMMEDIATE` write transaction, bumping `state_meta.version`."""
    with open_account_state(home=home, create=True) as conn:
        assert conn is not None
        _retry_on_busy(lambda: conn.execute("BEGIN IMMEDIATE"), attempts=10, base_delay=0.015)
        try:
            yield conn
            conn.execute("UPDATE state_meta SET version = version + 1 WHERE key = 'version'")
            conn.execute("COMMIT")
        except BaseException:
            with suppress(sqlite3.Error):
                conn.execute("ROLLBACK")
            raise


def fetch_one(
    conn: sqlite3.Connection, sql: str, params: Sequence[object] = ()
) -> sqlite3.Row | None:
    with closing(conn.execute(sql, params)) as cur:
        return cur.fetchone()


def fetch_all(
    conn: sqlite3.Connection, sql: str, params: Sequence[object] = ()
) -> list[sqlite3.Row]:
    with closing(conn.execute(sql, params)) as cur:
        return cur.fetchall()


def _query_rows(
    sql: str, params: Sequence[object] = (), *, home: Path | None = None
) -> list[sqlite3.Row]:
    with open_account_state(home=home, create=False) as conn:
        return fetch_all(conn, sql, params) if conn is not None else []


def account_state_version(*, home: Path | None = None) -> int:
    rows = _query_rows("SELECT version FROM state_meta WHERE key = 'version'", home=home)
    return int(rows[0][0]) if rows else 0


# -------------------------------------------------------------------------
# Active profile & named pools
# -------------------------------------------------------------------------


def get_active_profile(harness: str, *, home: Path | None = None) -> tuple[str, int, float] | None:
    rows = _query_rows(
        "SELECT profile_id, generation, updated_at FROM active_profiles WHERE harness = ?",
        (harness,),
        home=home,
    )
    return (
        (str(rows[0]["profile_id"]), int(rows[0]["generation"]), float(rows[0]["updated_at"]))
        if rows
        else None
    )


def set_active_profile(
    harness: str, profile_id: str, *, now: float | None = None, home: Path | None = None
) -> tuple[str, int, float]:
    ts = time.time() if now is None else now
    with immediate_account_tx(home=home) as conn:
        row = fetch_one(
            conn, "SELECT generation FROM active_profiles WHERE harness = ?", (harness,)
        )
        generation = int(row[0]) + 1 if row is not None else 1
        conn.execute(
            "INSERT INTO active_profiles (harness, profile_id, generation, updated_at) "
            "VALUES (?, ?, ?, ?) ON CONFLICT(harness) DO UPDATE SET "
            "profile_id = excluded.profile_id, generation = excluded.generation, updated_at = excluded.updated_at",
            (harness, profile_id, generation, ts),
        )
    return (profile_id, generation, ts)


def get_named_pools(
    harness: str, *, home: Path | None = None
) -> tuple[dict[str, tuple[str, ...]], str | None, float]:
    rows = _query_rows(
        "SELECT pool_name, profile_ids_json, is_default, updated_at "
        "FROM named_pools WHERE harness = ? ORDER BY pool_name",
        (harness,),
        home=home,
    )
    pools: dict[str, tuple[str, ...]] = {}
    default_pool: str | None = None
    max_updated = 0.0
    for row in rows:
        if not (name := str(row["pool_name"]).strip()):
            continue
        with suppress(json.JSONDecodeError, TypeError):
            raw_members = json.loads(str(row["profile_ids_json"]))
            if isinstance(raw_members, list):
                members = tuple(
                    dict.fromkeys(c for x in raw_members if isinstance(x, str) and (c := x.strip()))
                )
                if members:
                    pools[name] = members
                    if row["is_default"]:
                        default_pool = name
                    max_updated = max(max_updated, float(row["updated_at"]))
    return (pools, default_pool if default_pool in pools else None, max_updated)


def upsert_named_pool(
    harness: str,
    pool_name: str,
    profile_ids: Sequence[str],
    *,
    set_default: bool = False,
    now: float | None = None,
    home: Path | None = None,
) -> None:
    ts, flag = time.time() if now is None else now, 1 if set_default else 0
    with immediate_account_tx(home=home) as conn:
        if set_default:
            conn.execute("UPDATE named_pools SET is_default = 0 WHERE harness = ?", (harness,))
        conn.execute(
            "INSERT INTO named_pools (harness, pool_name, profile_ids_json, is_default, updated_at) "
            "VALUES (?, ?, ?, ?, ?) ON CONFLICT(harness, pool_name) DO UPDATE SET "
            "profile_ids_json = excluded.profile_ids_json, "
            "is_default = CASE WHEN ? THEN 1 ELSE named_pools.is_default END, updated_at = excluded.updated_at",
            (harness, pool_name, json.dumps(list(profile_ids), ensure_ascii=False), flag, ts, flag),
        )


def delete_named_pool(harness: str, pool_name: str, *, home: Path | None = None) -> None:
    if account_state_db_path(home).is_file():
        with immediate_account_tx(home=home) as conn:
            conn.execute(
                "DELETE FROM named_pools WHERE harness = ? AND pool_name = ?", (harness, pool_name)
            )


# -------------------------------------------------------------------------
# Quotas & snapshots
# -------------------------------------------------------------------------


def load_exhaustion_rows(
    harness: str, *, profile_id: str | None = None, home: Path | None = None
) -> list[dict[str, object]]:
    sql = (
        "SELECT profile_id, model_key, exhausted_at, resets_at, reason, "
        "auth_expired, account_forbidden, cred_mtime_ns, identity "
        "FROM quota_exhaustions WHERE harness = ?"
    )
    params: list[object] = [harness]
    if profile_id is not None:
        sql += " AND profile_id = ?"
        params.append(profile_id)
    return [dict(row) for row in _query_rows(sql, params, home=home)]


def load_burst_cooldown_rows(
    harness: str, *, profile_id: str | None = None, after: float = 0.0, home: Path | None = None
) -> list[dict[str, object]]:
    sql = "SELECT profile_id, model_key, recorded_at, cooldown_until, reason FROM burst_cooldowns WHERE harness = ? AND cooldown_until > ?"
    params: list[object] = [harness, after]
    if profile_id is not None:
        sql += " AND profile_id = ?"
        params.append(profile_id)
    return [dict(row) for row in _query_rows(sql, params, home=home)]


def load_model_incompatibility_rows(
    harness: str, *, profile_id: str | None = None, after: float = 0.0, home: Path | None = None
) -> list[dict[str, object]]:
    sql = (
        "SELECT profile_id, model_key, recorded_at, expires_at, reason, cred_mtime_ns "
        "FROM model_incompatibilities WHERE harness = ? AND expires_at > ?"
    )
    params: list[object] = [harness, after]
    if profile_id is not None:
        sql += " AND profile_id = ?"
        params.append(profile_id)
    return [dict(row) for row in _query_rows(sql, params, home=home)]


def get_quota_snapshot(
    harness: str, profile_id: str, *, home: Path | None = None
) -> dict[str, object] | None:
    rows = _query_rows(
        "SELECT account_key, checked_at, next_probe_after, readings_json FROM quota_snapshots WHERE harness = ? AND profile_id = ?",
        (harness, profile_id),
        home=home,
    )
    return dict(rows[0]) if rows else None


def upsert_quota_snapshot(
    harness: str,
    profile_id: str,
    *,
    account_key: str,
    checked_at: float,
    next_probe_after: float,
    readings_json: str,
    home: Path | None = None,
) -> None:
    with immediate_account_tx(home=home) as conn:
        conn.execute(
            "INSERT INTO quota_snapshots (harness, profile_id, account_key, checked_at, next_probe_after, readings_json) "
            "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(harness, profile_id) DO UPDATE SET "
            "account_key = excluded.account_key, checked_at = excluded.checked_at, "
            "next_probe_after = excluded.next_probe_after, readings_json = excluded.readings_json",
            (harness, profile_id, account_key, checked_at, next_probe_after, readings_json),
        )


# -------------------------------------------------------------------------
# Session pools & seat leases / occupancy
# -------------------------------------------------------------------------


def get_session_pool_rows(
    harness: str, session_dirs: Sequence[Path], *, home: Path | None = None
) -> dict[str, dict[str, object]]:
    keys = [str(d.expanduser().resolve()) for d in session_dirs]
    if not keys:
        return {}
    placeholders = ", ".join("?" for _ in keys)
    rows = _query_rows(
        f"SELECT * FROM session_pools WHERE harness = ? AND session_dir IN ({placeholders})",
        (harness, *keys),
        home=home,
    )
    return {str(row["session_dir"]): dict(row) for row in rows}


def has_explicit_session_oauth_policy(
    harness: str, session_dirs: Sequence[Path], *, home: Path | None = None
) -> bool:
    return any(
        row.get("explicit_all")
        or row.get("pool_order_json") not in (None, "", "[]")
        or row.get("enabled_profiles_json") is not None
        or row.get("assignments_json") not in (None, "", "{}")
        for row in get_session_pool_rows(harness, session_dirs, home=home).values()
    )


def _json_opt(values: Sequence[str] | None, *, none_if_empty: bool = False) -> str | None:
    if values is None or (none_if_empty and not values):
        return None
    return json.dumps(list(values), ensure_ascii=False)


def upsert_session_pool_row_in_tx(
    conn: sqlite3.Connection,
    harness: str,
    session_dir: Path,
    *,
    explicit_all: bool,
    pool_order: Sequence[str] | None,
    enabled_profiles: Sequence[str] | None,
    assignments: Mapping[str, str],
    updated_at: float,
    pool_configured_at: float,
) -> None:
    conn.execute(
        "INSERT INTO session_pools (harness, session_dir, explicit_all, pool_order_json, "
        "enabled_profiles_json, assignments_json, updated_at, pool_configured_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(harness, session_dir) DO UPDATE SET "
        "explicit_all = excluded.explicit_all, pool_order_json = excluded.pool_order_json, "
        "enabled_profiles_json = excluded.enabled_profiles_json, assignments_json = excluded.assignments_json, "
        "updated_at = excluded.updated_at, pool_configured_at = excluded.pool_configured_at",
        (
            harness,
            str(session_dir.expanduser().resolve()),
            1 if explicit_all else 0,
            _json_opt(pool_order, none_if_empty=True),
            _json_opt(enabled_profiles),
            json.dumps(dict(assignments), ensure_ascii=False),
            updated_at,
            pool_configured_at,
        ),
    )


def read_session_seat_leases_in_tx(
    conn: sqlite3.Connection, harness: str, session_dir_str: str
) -> list[dict[str, object]]:
    return [
        dict(row)
        for row in fetch_all(
            conn,
            "SELECT * FROM seat_leases WHERE harness = ? AND session_dir = ? ORDER BY seat",
            (harness, session_dir_str),
        )
    ]


def get_session_seat_leases(
    harness: str, session_dir: Path, *, home: Path | None = None
) -> list[dict[str, object]]:
    with open_account_state(home=home, create=False) as conn:
        if conn is None:
            return []
        return read_session_seat_leases_in_tx(
            conn, harness, str(session_dir.expanduser().resolve())
        )


def _is_same_host_pid_alive(
    entry_host: str, pid: int, current_host: str, alive_cache: dict[int, bool]
) -> bool:
    if entry_host and entry_host != current_host:
        return True
    if (alive := alive_cache.get(pid)) is None:
        alive = alive_cache[pid] = is_pid_alive(pid)
    return alive


def prune_dead_occupancy_in_tx(
    conn: sqlite3.Connection,
    harness: str,
    *,
    now: float,
    ttl_seconds: float = OCCUPANCY_TTL_SECONDS,
) -> int:
    current_host = socket.gethostname()
    alive_cache: dict[int, bool] = {}
    dead_pids = [
        int(row["pid"])
        for row in fetch_all(
            conn,
            "SELECT DISTINCT host, pid FROM seat_leases WHERE harness = ? AND pid > 0",
            (harness,),
        )
        if not _is_same_host_pid_alive(
            str(row["host"] or ""), int(row["pid"]), current_host, alive_cache
        )
    ]
    cleared = conn.execute(
        "UPDATE seat_leases SET pid = 0, heartbeat_at = 0.0 WHERE harness = ? AND pid > 0 AND heartbeat_at <= ?",
        (harness, now - ttl_seconds),
    ).rowcount
    if dead_pids:
        ph = ", ".join("?" for _ in dead_pids)
        cleared += conn.execute(
            f"UPDATE seat_leases SET pid = 0, heartbeat_at = 0.0 WHERE harness = ? AND (host = '' OR host = ?) AND pid IN ({ph})",
            (harness, current_host, *dead_pids),
        ).rowcount
    return cleared


def get_live_occupancy_loads_in_tx(
    conn: sqlite3.Connection,
    harness: str,
    *,
    now: float,
    exclude_session_dir: str = "",
    exclude_seat: str = "",
    ttl_seconds: float = OCCUPANCY_TTL_SECONDS,
) -> dict[str, float]:
    sql = (
        "SELECT profile_id, SUM(weight) AS total_weight FROM seat_leases "
        "WHERE harness = ? AND lease_state = 'active' AND pid > 0 AND heartbeat_at > ?"
    )
    params: list[object] = [harness, now - ttl_seconds]
    if exclude_session_dir and exclude_seat:
        sql += " AND NOT (session_dir = ? AND seat = ?)"
        params.extend((exclude_session_dir, exclude_seat))
    return {
        str(row["profile_id"]): float(row["total_weight"] or 0.0)
        for row in fetch_all(conn, sql + " GROUP BY profile_id", params)
        if row["profile_id"]
    }


def get_live_occupancy_loads(
    harness: str, *, exclude_key: str = "", home: Path | None = None, now: float | None = None
) -> dict[str, float]:
    base_now, current_host = time.time() if now is None else now, socket.gethostname()
    rows = _query_rows(
        "SELECT session_dir, seat, profile_id, weight, host, pid FROM seat_leases "
        "WHERE harness = ? AND lease_state = 'active' AND pid > 0 AND heartbeat_at > ?",
        (harness, base_now - OCCUPANCY_TTL_SECONDS),
        home=home,
    )
    alive_cache: dict[int, bool] = {}
    loads: dict[str, float] = {}
    for row in rows:
        if not _is_same_host_pid_alive(
            str(row["host"] or ""), int(row["pid"]), current_host, alive_cache
        ):
            continue
        if exclude_key and f"{row['session_dir']}::{row['seat']}" == exclude_key:
            continue
        if pid := str(row["profile_id"] or "").strip():
            raw_w = row["weight"]
            weight = float(raw_w) if isinstance(raw_w, int | float) and float(raw_w) > 0.0 else 1.0
            loads[pid] = loads.get(pid, 0.0) + weight
    return loads


def upsert_seat_lease_in_tx(conn: sqlite3.Connection, row: Mapping[str, object]) -> None:
    """Atomically upsert one seat lease & live occupancy row using named SQLite parameters."""
    conn.execute(
        "INSERT INTO seat_leases ("
        "harness, session_dir, seat, profile_id, model_key, weight, pinned_at, "
        "fingerprint, organization_id, lease_state, anchor_long_reset_at, "
        "last_turn_at, host, pid, heartbeat_at"
        ") VALUES ("
        ":harness, :session_dir, :seat, :profile_id, :model_key, :weight, :pinned_at, "
        ":fingerprint, :organization_id, :lease_state, :anchor_long_reset_at, "
        ":last_turn_at, :host, :pid, :heartbeat_at"
        ") ON CONFLICT(harness, session_dir, seat) DO UPDATE SET "
        "profile_id = excluded.profile_id, model_key = excluded.model_key, "
        "weight = excluded.weight, pinned_at = excluded.pinned_at, "
        "fingerprint = excluded.fingerprint, organization_id = excluded.organization_id, "
        "lease_state = excluded.lease_state, anchor_long_reset_at = excluded.anchor_long_reset_at, "
        "last_turn_at = excluded.last_turn_at, host = excluded.host, "
        "pid = excluded.pid, heartbeat_at = excluded.heartbeat_at",
        row,
    )


def _session_scope_clause(session_root: Path) -> tuple[str, tuple[str, str, str]]:
    resolved = str(session_root.expanduser().resolve())
    prefix = resolved.rstrip(os.sep) + os.sep + "subworkflows" + os.sep
    return (
        "(session_dir = ? OR substr(session_dir, 1, length(?)) = ?)",
        (resolved, prefix, prefix),
    )


def _update_pid_occupancy(
    set_sql: str,
    set_params: Sequence[object],
    *,
    pid: int | None,
    session_root: Path | None,
    home: Path | None,
) -> int:
    if not account_state_db_path(home).is_file():
        return 0
    where = "host = ? AND pid = ?"
    params: list[object] = [*set_params, socket.gethostname(), os.getpid() if pid is None else pid]
    if session_root is not None:
        scope_sql, scope_params = _session_scope_clause(session_root)
        where += f" AND {scope_sql}"
        params.extend(scope_params)
    with immediate_account_tx(home=home) as conn:
        return conn.execute(f"UPDATE seat_leases SET {set_sql} WHERE {where}", params).rowcount


def refresh_pid_heartbeats(
    *,
    pid: int | None = None,
    session_root: Path | None = None,
    now: float | None = None,
    home: Path | None = None,
) -> int:
    return _update_pid_occupancy(
        "heartbeat_at = ?",
        (time.time() if now is None else now,),
        pid=pid,
        session_root=session_root,
        home=home,
    )


def clear_pid_occupancy(
    *, pid: int | None = None, session_root: Path | None = None, home: Path | None = None
) -> int:
    return _update_pid_occupancy(
        "pid = 0, heartbeat_at = 0.0", (), pid=pid, session_root=session_root, home=home
    )


def clear_session_occupancy(
    session_root: Path, *, pids: Collection[int] = (), home: Path | None = None
) -> int:
    if not account_state_db_path(home).is_file():
        return 0
    scope_sql, scope_params = _session_scope_clause(session_root)
    target_pids = [int(p) for p in pids if isinstance(p, int) and p > 0]
    if target_pids:
        ph = ", ".join("?" for _ in target_pids)
        where, params = f"pid IN ({ph}) AND {scope_sql}", (*target_pids, *scope_params)
    else:
        where, params = f"pid > 0 AND {scope_sql}", scope_params
    with immediate_account_tx(home=home) as conn:
        return conn.execute(
            f"UPDATE seat_leases SET pid = 0, heartbeat_at = 0.0 WHERE {where}", params
        ).rowcount
