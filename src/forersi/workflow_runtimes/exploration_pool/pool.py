# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Transactional SQLite and Markdown exploration lineage store (`ExplorationPool`).

`ExplorationPool` owns `<session>/explorations/lineage.sqlite3` and each item's `<id>/`
directory (`record.md`). Active workflows open the pool in read-write mode to register items,
record reviews and measurements, and publish team slot occupancy; viewers such as `WorkProgressApp`
and `write_task_report` read consistent snapshots without mutating saved sessions.
"""

from __future__ import annotations

import builtins
import json
import re
import sqlite3
import threading
import uuid
from collections.abc import Callable, Collection, Generator, Mapping, Sequence
from contextlib import ExitStack, closing, contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from urllib.parse import quote

from loguru import logger

from forersi.config import WorkflowConfig
from forersi.sessions.location import rebase_workspace_path_string
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    read_json_object,
    remove_directory_tree,
    write_private_text,
)
from forersi.workflow_runtimes.evaluation.report import (
    ExperimentResultRecord,
    classify_experiment_result_metric_status,
    format_explorer_result_block,
)
from forersi.workflow_runtimes.exploration_pool.lineage_queries import build_comparison_catalog
from forersi.workflow_runtimes.exploration_pool.models import (
    ACTIVE_EXPLORATION_STATUSES,
    EXPLORATION_DB_FILENAME,
    EXPLORATION_RECORD_FILENAME,
    EXPLORATIONS_DIR_NAME,
    NODE_ALLOWED_TRANSITIONS,
    SETTLED_EXPLORATION_STATUSES,
    ExplorationItem,
    ExplorationItemStatus,
    SessionProgress,
    StaleNodeStateError,
    exploration_item_directory,
    resolve_round_experiment_duration_seconds,
)
from forersi.workflow_runtimes.exploration_pool.record_markdown import (
    record_markdown,
)
from forersi.workflow_runtimes.exploration_pool.sqlite_store import (
    ADDITIVE_EXPLORATION_COLUMNS,
    CREATE_EXPLORATIONS_TABLE_SQL,
    CREATE_INVALIDATED_NODE_BACKUPS_TABLE_SQL,
    INSERT_EXPLORATION_SQL,
    SQLITE_BUSY_TIMEOUT_SECONDS,
    UPDATE_EXPLORATION_CAS_SQL,
    UPDATE_EXPLORATION_SQL,
    DatabaseCommitToken,
    allocate_item_workspace,
    ancestor_ids_for_parents,
    database_commit_token,
    downgrade_measurements_to_failed,
    item_from_row,
    next_evaluation_step,
    read_items,
    read_only_sqlite_uri,
    row_values,
    sync_record_file,
    validate_exploration_schema,
    validate_parent_links,
)
from forersi.workflow_runtimes.exploration_pool.task_state import (
    ReferenceLandmark,
    read_reference_landmarks,
)
from forersi.workflow_runtimes.monitoring.activity_log import (
    read_activity_records,
    summarize_node_active_work_seconds,
)
from forersi.workflow_runtimes.types import BASELINE_ID

__all__ = [
    "ExplorationPool",
    "PoolChangeMonitor",
]

_WAL_CHECKPOINT_INTERVAL = 16
_WAL_TRUNCATE_THRESHOLD_BYTES = 512 * 1024
_WAL_CHECKPOINT_BUSY_TIMEOUT_MS = 50
_EVAL_MUTATION_FIELDS: frozenset[str] = frozenset(
    {
        "experiment_results",
        "experiment_result",
        "experiment_summary",
        "measurements",
        "experiment_duration_seconds",
        "experiment_unit_seconds",
        "startup_load_seconds",
        "active_eval_seconds",
        "measured_at_seconds",
        "evaluation_step",
        "experiment_claimed_by",
        "experiment_requested_label",
        "experiment_run_seq",
        "experiment_started_at_elapsed",
        "estimated_seconds",
        "verified_workspace_fingerprint",
        "eval_start_fingerprint",
    }
)

type _DatabaseFileIdentity = tuple[
    tuple[int, int] | None,
    tuple[int, int] | None,
    tuple[int, int] | None,
]


class PoolChangeMonitor:
    """Self-healing read-only SQLite change monitor combining commit tokens with `PRAGMA data_version`.

    Owned by `SessionPollCache` (one instance per viewed session). Unlike a Python generator that
    terminates permanently into `StopIteration` on the first unexpected SQLite or filesystem error,
    every transient fault closes the stale connection, latches `_dirty_retry = True`, and reconnects
    cleanly on the next `poll()` call.

    Polling & self-healing flow:
        poll() --> lock `_lock` --> read stateless `database_commit_token(db + -wal + -shm)`
            +-- DB missing                       --> close connection, return True once on disappearance
            +-- DB / -wal / -shm inode changed   --> close stale FD/mmap & reopen read-only connection
            +-- query `PRAGMA data_version`
                +-- token or data_version changed, or `_dirty_retry` latched --> return True
                +-- unchanged                                                --> return False
            [any sqlite3.Error / OSError] --> close connection, latch `_dirty_retry`, return False
    """

    def __init__(self, pool: ExplorationPool) -> None:
        """Bind a self-healing read-only change monitor to `pool.database_path`."""
        self._pool = pool
        self._lock = threading.Lock()
        self._closed = False
        self._connection: sqlite3.Connection | None = None
        self._db_identity: _DatabaseFileIdentity | None = None
        self._last_data_version: int | None = None
        self._last_commit_token: DatabaseCommitToken | None = None
        self._had_database = False
        self._dirty_retry = True

    @property
    def closed(self) -> bool:
        """Return `True` after `close()` has released this monitor's SQLite handle."""
        return self._closed

    def mark_dirty(self) -> None:
        """Force the next `poll()` to report `True` when a downstream snapshot read failed transiently."""
        with self._lock:
            if not self._closed:
                self._dirty_retry = True

    def close(self) -> None:
        """Close any open read-only SQLite handle thread-safely after in-flight `poll()` completes."""
        with self._lock:
            self._closed = True
            self._close_connection_locked()

    def poll(self) -> bool:
        """Return `True` when `lineage.sqlite3` committed new changes or awaits retry after a fault."""
        with self._lock:
            if self._closed:
                return False
            try:
                db_path = self._pool.database_path
                token = database_commit_token(db_path)
                if token is None:
                    self._close_connection_locked()
                    changed = self._had_database or self._dirty_retry
                    if changed:
                        self._pool._invalidate_snapshot_cache()
                    self._had_database = False
                    self._last_commit_token = None
                    self._dirty_retry = False
                    return changed

                identity = _database_file_identity(db_path)
                if identity[0] is None:
                    self._close_connection_locked()
                    self._dirty_retry = True
                    return False
                reopened = self._connection is None or self._db_identity != identity
                if reopened:
                    self._close_connection_locked()
                    uri = read_only_sqlite_uri(db_path)
                    self._connection = sqlite3.connect(
                        uri,
                        uri=True,
                        timeout=SQLITE_BUSY_TIMEOUT_SECONDS,
                        check_same_thread=False,
                    )
                    self._db_identity = identity
                    self._last_data_version = None

                assert self._connection is not None
                cursor = self._connection.execute("PRAGMA data_version")
                try:
                    row = cursor.fetchone()
                finally:
                    cursor.close()
                if row is None:
                    raise sqlite3.DatabaseError("PRAGMA data_version returned no row")
                if reopened and (identity[1] is None or identity[2] is None):
                    # Opening a WAL-mode DB when `-wal`/`-shm` were absent materializes them on first
                    # query; record the materialized inodes so the next idle poll skips reconnecting.
                    post_identity = _database_file_identity(db_path)
                    if post_identity[0] == identity[0]:
                        self._db_identity = post_identity
                data_version = int(row[0])
                data_version_changed = data_version != self._last_data_version
                token_changed = token != self._last_commit_token
                changed = (
                    not self._had_database
                    or self._dirty_retry
                    or data_version_changed
                    or token_changed
                )
                if changed:
                    # Clear snapshot caches whenever `PRAGMA data_version` or the stat token
                    # advances (or on retry): even when `token_changed` is True relative to
                    # `_last_commit_token`, an interleaved `read_progress()` may have already
                    # cached `token` before a second same-tick in-place WAL commit bumped
                    # `data_version`.
                    self._pool._invalidate_snapshot_cache()
                self._had_database = True
                self._last_data_version = data_version
                self._last_commit_token = token
                self._dirty_retry = False
                return changed
            except (OSError, sqlite3.Error, TypeError, ValueError):
                self._close_connection_locked()
                self._dirty_retry = True
                return False

    def _close_connection_locked(self) -> None:
        conn = self._connection
        self._connection = None
        self._db_identity = None
        self._last_data_version = None
        if conn is not None:
            with suppress(sqlite3.Error, OSError):
                conn.close()


class ExplorationPool:
    """Own durable exploration lineage in SQLite and synchronized per-item Markdown records.

    Item lifecycle in the pool:
        add() [pending_confirmation | mature]
            --> update(status="approved" | "rejected")
            --> update(status="exploring")
            --> update(status="queued_for_experiment") --> update(status="experimenting")
            --> update(status="mature" | "reference" | "retired")

    Every graph write executes inside `BEGIN IMMEDIATE` and pairs filesystem mutations
    (`record.md`, directory renames) with an `ExitStack` rollback log so SQLite
    rows and item files stay consistent on failure.
    """

    next_evaluation_step = staticmethod(next_evaluation_step)
    read_items = staticmethod(read_items)

    def __init__(
        self,
        workspace: Path,
        *,
        read_only: bool = False,
        elapsed_clock: Callable[[], float] | None = None,
    ) -> None:
        """Bind `<workspace>/explorations`, initializing SQLite tables unless `read_only` is True.

        Called in read-write mode by `TaskPoolWorkflow` / `LeadCheckerPoolWorkflow` and in
        read-only mode by `WorkProgressApp` so inspecting a session never mutates disk.
        """
        self.workspace = workspace.resolve()
        self.directory = self.workspace / EXPLORATIONS_DIR_NAME
        self.database_path = self.directory / EXPLORATION_DB_FILENAME
        self.read_only = read_only
        self.elapsed_clock = elapsed_clock
        self.on_update: Callable[[], None] | None = None
        self.on_settled: Callable[[], None] | None = None
        self.cache_lock = threading.RLock()
        self.cached_token: DatabaseCommitToken | None = None
        self.cached_all_items: tuple[ExplorationItem, ...] = ()
        self.cached_items_by_id: dict[str, ExplorationItem] = {}
        self.cached_catalog: tuple[dict[str, object], ...] | None = None
        self.cached_catalog_landmarks: tuple[ReferenceLandmark, ...] | None = None
        self.progress_field_cache: dict[str, tuple[object, DatabaseCommitToken | None]] = {}
        self._cached_progress_token: DatabaseCommitToken | None = None
        self._cached_session_progress: SessionProgress = SessionProgress()
        self._record_locks_guard = threading.Lock()
        self._record_locks: dict[str, threading.Lock] = {}
        self._writes_since_checkpoint = 0
        if not read_only:
            self.directory.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
            self.initialize_schema()

    # ------------------------------------------------------------------
    # Read-only queries, snapshot views, and path resolvers
    # ------------------------------------------------------------------

    def get(
        self,
        exploration_id: str,
    ) -> ExplorationItem:
        """Fetch one registered `ExplorationItem`, raising `FileNotFoundError` if absent."""
        with self.cache_lock:
            self.refresh_snapshot_cache(require_db=True)
            cached = self.cached_items_by_id.get(exploration_id)
            if cached is None:
                raise FileNotFoundError(
                    f"Exploration {exploration_id!r} not found in {self.directory}"
                )
            return cached.model_copy(deep=True)

    def snapshot_items(self) -> tuple[ExplorationItem, ...]:
        """Return a zero-copy tuple snapshot of cached items (read-only callers must not mutate)."""
        with self.cache_lock:
            try:
                return self.refresh_snapshot_cache(require_db=False)
            except FileNotFoundError:
                return ()

    def list(
        self,
        task_revision_number: int | None = None,
        *,
        statuses: Collection[ExplorationItemStatus] | None = None,
    ) -> builtins.list[ExplorationItem]:
        """Return matching exploration items in ID order, or `[]` if no DB exists."""
        with self.cache_lock:
            try:
                items = self.refresh_snapshot_cache(require_db=False)
            except FileNotFoundError:
                return []
            return [
                item.model_copy(deep=True)
                for item in items
                if (
                    task_revision_number is None
                    or item.task_revision_number == task_revision_number
                )
                and (statuses is None or item.status in statuses)
            ]

    def list_experiment_queue(
        self,
        *,
        include_in_progress: bool = True,
    ) -> builtins.list[ExplorationItem]:
        """Return all queued (and optionally in-progress) candidates across the pool, `#0` first."""
        target_statuses: frozenset[ExplorationItemStatus] = (
            frozenset({"queued_for_experiment", "experimenting"})
            if include_in_progress
            else frozenset({"queued_for_experiment"})
        )
        queued = self.list(statuses=target_statuses)
        queued.sort(key=lambda item: 0 if item.exploration_id == BASELINE_ID else 1)
        return queued

    def is_empty(self) -> bool:
        """Return True when no exploration items (including baseline `#0`) have been registered yet."""
        with self.cache_lock:
            return len(self.refresh_snapshot_cache(require_db=False)) == 0

    def ancestor_ids(self, exploration_id: str) -> set[str]:
        """Return all direct and transitive ancestor IDs of `exploration_id` in this pool."""
        with self.cache_lock:
            self.refresh_snapshot_cache(require_db=True)
            item = self.cached_items_by_id.get(exploration_id)
            if item is None:
                raise FileNotFoundError(
                    f"Exploration {exploration_id!r} not found in {self.directory}"
                )
            ancestors: set[str] = set()
            frontier = list(item.parent_exploration_ids)
            while frontier:
                current = frontier.pop()
                if current in ancestors:
                    continue
                ancestors.add(current)
                parent_item = self.cached_items_by_id.get(current)
                if parent_item is not None:
                    frontier.extend(parent_item.parent_exploration_ids)
            return ancestors

    def comparison_catalog(
        self,
        landmarks: Sequence[ReferenceLandmark] | None = None,
    ) -> builtins.list[dict[str, object]]:
        """Return canonical comparison keys with `#0` baseline, strongest node, and external landmark gaps."""
        resolved_landmarks = (
            tuple(landmarks) if landmarks is not None else read_reference_landmarks(self.workspace)
        )
        with self.cache_lock:
            try:
                items = list(self.refresh_snapshot_cache(require_db=False))
            except FileNotFoundError:
                return []
            if not items:
                return []
            if self.cached_catalog is None or self.cached_catalog_landmarks != resolved_landmarks:
                self.cached_catalog = build_comparison_catalog(
                    items,
                    landmarks=resolved_landmarks,
                )
                self.cached_catalog_landmarks = resolved_landmarks
            return [dict(row) for row in self.cached_catalog]

    def read_progress(self) -> tuple[builtins.list[ExplorationItem], SessionProgress]:
        """Read a single transactional snapshot of all items (deep-copied) and progress."""
        with self.cache_lock:
            token = database_commit_token(self.database_path)
            if token is None and not self.database_path.exists():
                self._invalidate_snapshot_cache()
                self.cached_all_items = ()
                self.cached_items_by_id = {}
                self._cached_session_progress = SessionProgress()
                return [], SessionProgress()
            if self.read_only and token is not None and token.db_size == 0 and token.wal_size == 0:
                self._invalidate_snapshot_cache()
                self.cached_all_items = ()
                self.cached_items_by_id = {}
                self._cached_session_progress = SessionProgress()
                return [], SessionProgress()
            if (
                token is not None
                and token == self.cached_token
                and token == self._cached_progress_token
            ):
                return (
                    [item.model_copy(deep=True) for item in self.cached_all_items],
                    self._cached_session_progress,
                )
            try:
                with self.connection() as database:
                    database.execute("BEGIN")
                    try:
                        validate_exploration_schema(database)
                        items_tuple = tuple(
                            read_items(database, session_directory=self.directory.parent)
                        )
                        row = database.execute("SELECT * FROM session_progress").fetchone()
                        if row is None:
                            progress = SessionProgress()
                        else:
                            slots = (
                                None
                                if row["explorer_quota"] is None
                                else (row["active_explorers"], row["explorer_quota"])
                            )
                            progress = SessionProgress(
                                slots,
                                row["experiment_blocker"],
                                frozenset(json.loads(row["blocked_experiments"])),
                            )
                        post_token = database_commit_token(self.database_path)
                    finally:
                        if database.in_transaction:
                            with suppress(sqlite3.Error):
                                database.execute("ROLLBACK")
            except FileNotFoundError:
                self._invalidate_snapshot_cache()
                self.cached_all_items = ()
                self.cached_items_by_id = {}
                self._cached_session_progress = SessionProgress()
                return [], SessionProgress()
            self.cached_all_items = items_tuple
            self.cached_items_by_id = {
                item.exploration_id: item for item in items_tuple if item.exploration_id is not None
            }
            self.cached_catalog = None
            self.cached_catalog_landmarks = None
            valid_token = post_token if post_token == token else None
            self.cached_token = valid_token
            self._cached_progress_token = valid_token
            self._cached_session_progress = progress
            return (
                [item.model_copy(deep=True) for item in items_tuple],
                progress,
            )

    def open_change_monitor(self) -> PoolChangeMonitor:
        """Create a self-healing read-only `PoolChangeMonitor` tracking commits to `self.database_path`."""
        return PoolChangeMonitor(self)

    def sample_elapsed_seconds(self) -> float | None:
        """Return current active session runtime in seconds when a task clock or `elapsed.json` exists."""
        if self.elapsed_clock is not None:
            return max(0.0, float(self.elapsed_clock()))
        elapsed_file = self.workspace / "runtime" / "task" / "elapsed.json"
        try:
            data = json.loads(elapsed_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        raw = data.get("elapsed_seconds")
        if isinstance(raw, (int, float)) and not isinstance(raw, bool) and raw >= 0:
            return float(raw)
        return None

    def item_directory(self, exploration_id: str) -> Path:
        """Return `<pool>/<encoded-id>` for an exploration item's working files."""
        return exploration_item_directory(self.directory, exploration_id)

    def item_file(self, exploration_id: str, filename: str) -> Path:
        """Return the absolute path of `filename` inside `exploration_id`'s directory without following symlinks."""
        return (self.item_directory(exploration_id) / filename).absolute()

    def exploration_record_path(self, exploration_id: str) -> Path:
        """Return the absolute path to `exploration_id`'s `record.md` file."""
        return self.item_file(exploration_id, EXPLORATION_RECORD_FILENAME)

    # ------------------------------------------------------------------
    # Transactional graph & record mutations
    # ------------------------------------------------------------------

    def add(
        self,
        exploration: ExplorationItem,
        *,
        task_revision_number: int,
        record_entry: str = "",
        workspace_root: Path | None = None,
    ) -> str:
        """Register a new exploration node, write its Markdown files, and return its assigned ID.

        Called by `open_node` when registering baseline `#0` or a candidate proposal.
        When `exploration.code_workspace_path` is `None` and `workspace_root` is supplied, allocates
        a matching `<workspace_root>/<id>/` directory atomically inside the same transaction.

        Write flow (atomic across SQLite and item files):
            BEGIN IMMEDIATE --> allocate next numeric ID (or check explicit ID uniqueness)
                --> validate acyclic parent links --> [optional] allocate `<workspace_root>/<id>`
                --> stamp active-runtime timing & evaluation step --> INSERT row into `explorations`
                --> create `<id>/` with `record.md`
                --> COMMIT (or unwind created files via `ExitStack`) --> fire `on_update`
        """
        now = self.sample_elapsed_seconds()
        needs_workspace_alloc = (
            exploration.code_workspace_path is None and workspace_root is not None
        )
        with self.write_transaction(notify=not needs_workspace_alloc) as (database, _undo):
            exploration_id = exploration.exploration_id
            if exploration_id is None:
                last = database.execute(
                    """SELECT exploration_id FROM explorations
                    WHERE exploration_id NOT GLOB '*[^0-9]*'
                    ORDER BY length(ltrim(exploration_id, '0')) DESC, ltrim(exploration_id, '0') DESC
                    LIMIT 1"""
                ).fetchone()
                exploration_id = str(int(last[0]) + 1) if last else "0"
            elif database.execute(
                "SELECT 1 FROM explorations WHERE exploration_id = ?",
                (exploration_id,),
            ).fetchone():
                raise FileExistsError(f"Exploration {exploration_id!r} already exists.")

            validate_parent_links(database, exploration_id, exploration.parent_exploration_ids)
            updates: dict[str, object] = {"exploration_id": exploration_id}
            is_prior_settled_reuse = (
                bool(exploration.reused_from) and exploration.status in SETTLED_EXPLORATION_STATUSES
            )
            if (
                exploration.started_at_seconds is None
                and not is_prior_settled_reuse
                and now is not None
            ):
                updates["started_at_seconds"] = round(now, 3)
            if exploration.study_started_at_seconds is not None:
                study_start = round(max(0.0, float(exploration.study_started_at_seconds)), 3)
                raw_start = updates.get("started_at_seconds", exploration.started_at_seconds)
                if isinstance(raw_start, int | float):
                    study_start = min(study_start, float(raw_start))
                updates["study_started_at_seconds"] = study_start
            if (
                exploration.measurements or exploration.experiment_result is not None
            ) and not is_prior_settled_reuse:
                raw_start = updates.get("started_at_seconds", exploration.started_at_seconds)
                start_ref = float(raw_start) if isinstance(raw_start, int | float) else 0.0
                if exploration.measured_at_seconds is None and now is not None:
                    updates["measured_at_seconds"] = round(max(now, start_ref), 3)
                if (
                    exploration.evaluation_step is None
                    and exploration.measurements
                    and exploration_id != BASELINE_ID
                ):
                    updates["evaluation_step"] = next_evaluation_step(database)
            if (
                exploration.status in SETTLED_EXPLORATION_STATUSES
                and exploration.completed_at_seconds is None
                and not is_prior_settled_reuse
                and now is not None
            ):
                raw_start = updates.get("started_at_seconds", exploration.started_at_seconds)
                raw_meas = updates.get("measured_at_seconds", exploration.measured_at_seconds)
                start_ref = float(raw_start) if isinstance(raw_start, int | float) else 0.0
                meas_ref = float(raw_meas) if isinstance(raw_meas, int | float) else 0.0
                updates["completed_at_seconds"] = round(max(now, meas_ref, start_ref), 3)

            item = exploration.model_copy(update=updates)
            item.task_revision_number = task_revision_number
            database.execute(
                INSERT_EXPLORATION_SQL,
                row_values(item, session_directory=self.workspace),
            )

        directory = self.item_directory(exploration_id)
        if needs_workspace_alloc:
            assert workspace_root is not None
            with ExitStack() as ws_undo:
                try:
                    allocated_ws = allocate_item_workspace(workspace_root, directory.name, ws_undo)
                    from forersi.sessions.location import to_session_relative_path

                    stored_ws = to_session_relative_path(self.workspace, allocated_ws) or str(
                        allocated_ws
                    )
                    with self.write_transaction(notify=True) as (database, _undo):
                        database.execute(
                            "UPDATE explorations SET code_workspace_path = ? WHERE exploration_id = ?",
                            (stored_ws, exploration_id),
                        )
                    item = item.model_copy(update={"code_workspace_path": str(allocated_ws)})
                    ws_undo.pop_all()
                except BaseException:
                    with (
                        suppress(sqlite3.Error, OSError),
                        self.write_transaction(notify=False) as (database, _undo),
                    ):
                        database.execute(
                            "DELETE FROM explorations WHERE exploration_id = ?",
                            (exploration_id,),
                        )
                    raise

        self._sync_node_record_file(
            exploration_id,
            fallback_before=item,
            extra_entry=record_entry or None,
            create_dir=True,
        )

        exploration.exploration_id = exploration_id
        exploration.task_revision_number = task_revision_number
        if item.code_workspace_path is not None:
            exploration.code_workspace_path = item.code_workspace_path
        exploration.study_started_at_seconds = item.study_started_at_seconds
        exploration.started_at_seconds = item.started_at_seconds
        exploration.measured_at_seconds = item.measured_at_seconds
        exploration.completed_at_seconds = item.completed_at_seconds
        exploration.active_work_seconds = item.active_work_seconds
        exploration.evaluation_step = item.evaluation_step
        is_settled_insert = item.status in SETTLED_EXPLORATION_STATUSES and not item.cleanup_pending
        if is_settled_insert and self.on_settled is not None:
            with logger.catch(message="Exploration settled but settlement notification failed"):
                self.on_settled()
        return exploration_id

    def _read_prenode_watermarks(self) -> dict[str, float]:
        """Read `prenode_settled_by_seat` watermarks from `<session>/runtime/workflow/checkpoint.json`."""
        ckpt_path = (
            self.workspace
            / WorkflowConfig.RUNTIME_DIR_NAME
            / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
            / "checkpoint.json"
        )
        raw = read_json_object(ckpt_path) if ckpt_path.is_file() else None
        if not isinstance(raw, Mapping):
            return {}
        raw_map = raw.get("prenode_settled_by_seat")
        if not isinstance(raw_map, Mapping):
            return {}
        out: dict[str, float] = {}
        for seat, val in raw_map.items():
            if (
                isinstance(seat, str)
                and seat.strip()
                and isinstance(val, int | float)
                and not isinstance(val, bool)
                and float(val) > 0.0
            ):
                out[seat.strip()] = float(val)
        return out

    def _resolve_persisted_active_work_seconds(
        self,
        exploration_id: str,
        *,
        existing: float | None,
    ) -> float | None:
        """Compute total active work seconds (`prenode + bound`) for `exploration_id` from `activity.jsonl`."""
        activity_totals = summarize_node_active_work_seconds(
            read_activity_records(self.workspace),
            prenode_watermarks=self._read_prenode_watermarks(),
        )
        from_log = activity_totals.get(exploration_id)
        if from_log is None and existing is None:
            return None
        return round(max(float(existing or 0.0), float(from_log or 0.0)), 3)

    def flush_active_work_seconds(
        self,
        exploration_ids: Collection[str] | None = None,
    ) -> int:
        """Persist final `activity.jsonl` active-work totals into `lineage.sqlite3` in one short tx.

        Called on workflow pause/stop so in-progress active nodes carry honest `active_work_seconds`
        without per-turn SQLite writes during normal execution.
        """
        if self.read_only or not self.database_path.is_file():
            return 0
        activity_totals = summarize_node_active_work_seconds(
            read_activity_records(self.workspace),
            prenode_watermarks=self._read_prenode_watermarks(),
        )
        if not activity_totals:
            return 0
        filter_ids = (
            {eid.strip().lstrip("#") for eid in exploration_ids if eid and eid.strip()}
            if exploration_ids is not None
            else None
        )
        updated_count = 0
        with self.write_transaction(notify=False) as (database, _undo):
            rows = database.execute(
                "SELECT exploration_id, active_work_seconds FROM explorations"
            ).fetchall()
            for row in rows:
                eid = str(row["exploration_id"])
                if filter_ids is not None and eid not in filter_ids:
                    continue
                logged = activity_totals.get(eid)
                if logged is None:
                    continue
                existing = float(row["active_work_seconds"] or 0.0)
                final_val = round(max(existing, logged), 3)
                if final_val > existing + 1e-3:
                    database.execute(
                        "UPDATE explorations SET active_work_seconds = ? WHERE exploration_id = ?",
                        (final_val, eid),
                    )
                    updated_count += 1
        return updated_count

    def transition_status(
        self,
        exploration_id: str,
        *,
        expected_status: ExplorationItemStatus | Collection[ExplorationItemStatus],
        expected_row_version: int,
        next_status: ExplorationItemStatus,
        updates: Mapping[str, object] | None = None,
        allow_oversight_override: bool = False,
        record_entry: str | None = None,
        parent_entries: Mapping[str, str] | None = None,
    ) -> ExplorationItem:
        """Atomically transition `exploration_id` with optimistic CAS on `(status, row_version)`.

        Enforces `NODE_ALLOWED_TRANSITIONS`, rejects ordinary `SETTLED -> *` resurrections,
        stamps/clears `submission_token` atomically on `pending_confirmation`, persists final
        `active_work_seconds` from `activity.jsonl` on submission/settlement, and bumps
        `row_version = row_version + 1` inside `BEGIN IMMEDIATE`.
        """
        eid = exploration_id.strip().lstrip("#")
        expected_set: frozenset[str] = (
            frozenset({expected_status})
            if isinstance(expected_status, str)
            else frozenset(expected_status)
        )
        now = self.sample_elapsed_seconds()
        persisted_active_work = (
            self._resolve_persisted_active_work_seconds(eid, existing=None)
            if (
                next_status == "pending_confirmation" or next_status in SETTLED_EXPLORATION_STATUSES
            )
            else None
        )
        with self.write_transaction() as (database, undo):
            item = self.fetch_item(database, eid)
            if item.status not in expected_set or item.row_version != expected_row_version:
                raise StaleNodeStateError(
                    eid,
                    expected_status=expected_status,
                    expected_row_version=expected_row_version,
                    actual_status=item.status,
                    actual_row_version=item.row_version,
                )
            allowed_targets = NODE_ALLOWED_TRANSITIONS.get(item.status, frozenset())
            oversight_demote = (
                allow_oversight_override
                and item.status in ("mature", "reference")
                and next_status == "retired"
            )
            if next_status not in allowed_targets and not oversight_demote:
                raise StaleNodeStateError(
                    eid,
                    expected_status=expected_status,
                    expected_row_version=expected_row_version,
                    actual_status=item.status,
                    actual_row_version=item.row_version,
                    reason=f"transition {item.status!r} -> {next_status!r} is forbidden",
                )

            merged_changes: dict[str, object] = dict(updates or {})
            merged_changes["status"] = next_status
            merged_changes["row_version"] = item.row_version + 1
            if next_status == "pending_confirmation":
                raw_tok = merged_changes.get("submission_token")
                if not isinstance(raw_tok, str) or not raw_tok.strip():
                    merged_changes["submission_token"] = uuid.uuid4().hex
            elif "submission_token" not in merged_changes:
                merged_changes["submission_token"] = None

            if persisted_active_work is not None and "active_work_seconds" not in merged_changes:
                merged_changes["active_work_seconds"] = round(
                    max(float(item.active_work_seconds or 0.0), persisted_active_work), 3
                )
            if (
                item.started_at_seconds is None
                and "started_at_seconds" not in merged_changes
                and now is not None
            ):
                merged_changes["started_at_seconds"] = round(now, 3)

            candidate = ExplorationItem.model_validate(
                {
                    **item.model_dump(),
                    **merged_changes,
                    "exploration_id": eid,
                },
                context={"from_storage": True},
            )
            if candidate.status in ("retired", "rejected") and candidate.reusable_contributions:
                candidate = candidate.model_copy(update={"reusable_contributions": []})

            is_prior_settled_reuse = (
                bool(merged_changes.get("reused_from", item.reused_from))
                and item.status in SETTLED_EXPLORATION_STATUSES
            )
            timing_patches = self._settle_candidate_timing_and_spans(
                eid,
                item=item,
                candidate=candidate,
                merged_changes=merged_changes,
                now=now,
                is_prior_settled_reuse=is_prior_settled_reuse,
                measured_at_override=None,
                undo=undo,
            )
            updated = candidate.model_copy(update=timing_patches) if timing_patches else candidate
            if updated.status not in ("queued_for_experiment", "experimenting") and (
                updated.experiment_claimed_by is not None
                or updated.experiment_requested_label is not None
                or updated.experiment_started_at_elapsed is not None
            ):
                updated = updated.model_copy(
                    update={
                        "experiment_claimed_by": None,
                        "experiment_requested_label": None,
                        "experiment_started_at_elapsed": None,
                    }
                )
            parents = self.resolve_validated_parent_entries(
                database,
                exploration_id=eid,
                previous_parents=item.parent_exploration_ids,
                updated_parents=updated.parent_exploration_ids,
                parent_entries=parent_entries,
            )
            params = row_values(updated, session_directory=self.workspace)
            params["expected_status"] = item.status
            params["expected_row_version"] = item.row_version
            cursor = database.execute(UPDATE_EXPLORATION_CAS_SQL, params)
            if cursor.rowcount != 1:
                live = self.fetch_item(database, eid)
                raise StaleNodeStateError(
                    eid,
                    expected_status=expected_status,
                    expected_row_version=expected_row_version,
                    actual_status=live.status,
                    actual_row_version=live.row_version,
                    reason="concurrent write during CAS",
                )

        directory = self.item_directory(eid)
        self._sync_node_record_file(eid, fallback_before=item, extra_entry=record_entry)
        self.append_parent_followups(eid, directory, parents)
        became_reclaimable = (
            updated.status in SETTLED_EXPLORATION_STATUSES
            and not updated.cleanup_pending
            and (item.status not in SETTLED_EXPLORATION_STATUSES or item.cleanup_pending)
        )
        if became_reclaimable and self.on_settled is not None:
            with logger.catch(message="Exploration settled but settlement notification failed"):
                self.on_settled()
        return updated

    def update(
        self,
        exploration_id: str,
        changes: Mapping[str, object] | None = None,
        *,
        reset_experiment: Literal["retry", "advance"] | None = None,
        record_entry: str | None = None,
        parent_entries: Mapping[str, str] | None = None,
        _enqueue: tuple[str | None, int] | None = None,
        **fields: object,
    ) -> ExplorationItem:
        """Update an exploration node, refresh `record.md`, and append follow-ups.

        Pass `reset_experiment="advance"` to keep prior measurements while starting an additional
        evaluation round on the same workspace, or `reset_experiment="retry"` to archive superseded
        results into `experiment_results.attempt-<n>.json` while resetting current-round evaluation fields.

        Write flow (atomic across SQLite and item files):
            BEGIN IMMEDIATE --> merge & validate `ExplorationItem` --> recheck parent DAG & ancestors
                --> stamp evaluation completion / node settlement timing --> UPDATE `explorations` row
                --> sync `record.md`
                --> append optional `record_entry` and attributed follow-ups on ancestor items
                --> COMMIT (or restore files via `ExitStack`) --> fire `on_update`
        """
        if not (
            changes or fields or record_entry or parent_entries or reset_experiment or _enqueue
        ):
            return self.get(exploration_id)
        now = self.sample_elapsed_seconds()
        requested_status = (changes or {}).get("status", fields.get("status"))
        persisted_active_work = (
            self._resolve_persisted_active_work_seconds(exploration_id, existing=None)
            if (
                requested_status == "pending_confirmation"
                or requested_status in SETTLED_EXPLORATION_STATUSES
            )
            else None
        )
        pending_retry_archive: tuple[int, builtins.list[dict[str, object]]] | None = None
        with self.write_transaction() as (database, undo):
            item = self.fetch_item(database, exploration_id)
            incoming_changes: dict[str, object] = {**(changes or {}), **fields}
            if item.status in SETTLED_EXPLORATION_STATUSES:
                if _enqueue is not None:
                    raise ValueError(
                        f"Exploration #{exploration_id} is already settled ({item.status!r}) "
                        "and cannot be enqueued for evaluation."
                    )
                target_status = incoming_changes.get("status")
                if target_status in ACTIVE_EXPLORATION_STATUSES:
                    raise ValueError(
                        f"Exploration #{exploration_id} is already settled ({item.status!r}) "
                        f"and cannot transition back to active status {target_status!r}."
                    )
                if target_status in SETTLED_EXPLORATION_STATUSES and target_status != item.status:
                    raise StaleNodeStateError(
                        exploration_id,
                        expected_status=item.status,
                        expected_row_version=item.row_version,
                        actual_status=item.status,
                        actual_row_version=item.row_version,
                        reason=f"ordinary settled transition {item.status!r} -> {target_status!r} is forbidden",
                    )
                mutated_eval = [
                    key
                    for key in _EVAL_MUTATION_FIELDS
                    if key in incoming_changes and incoming_changes[key] != getattr(item, key)
                ]
                if mutated_eval:
                    raise ValueError(
                        f"Exploration #{exploration_id} is already settled ({item.status!r}) "
                        f"and cannot mutate evaluation field(s): {', '.join(sorted(mutated_eval))}."
                    )
            merged_changes: dict[str, object] = {}
            if _enqueue is not None:
                req_label, min_seq = _enqueue
                if item.status == "experimenting" and item.experiment_claimed_by:
                    raise ValueError(
                        f"Exploration #{exploration_id} is already claimed by "
                        f"`{item.experiment_claimed_by}`."
                    )
                if (
                    not changes
                    and not fields
                    and reset_experiment is None
                    and record_entry is None
                    and parent_entries is None
                    and item.status == "queued_for_experiment"
                    and item.experiment_claimed_by is None
                    and item.experiment_requested_label == req_label
                    and item.experiment_run_seq > 0
                    and item.experiment_run_seq >= min_seq
                ):
                    return item
            if reset_experiment is not None:
                reset_changes, pending_retry_archive = self._reset_experiment_round(
                    item, reset_experiment
                )
                merged_changes.update(reset_changes)
            merged_changes.update({**(changes or {}), **fields})
            if _enqueue is not None:
                req_label, min_seq = _enqueue
                next_seq = max(item.experiment_run_seq, max(0, int(min_seq))) + 1
                merged_changes.update(
                    {
                        "status": "queued_for_experiment",
                        "estimated_seconds": None,
                        "experiment_claimed_by": None,
                        "experiment_requested_label": req_label,
                        "experiment_run_seq": next_seq,
                        "experiment_started_at_elapsed": None,
                    }
                )
            is_prior_settled_reuse = (
                bool(merged_changes.get("reused_from", item.reused_from))
                and item.status in SETTLED_EXPLORATION_STATUSES
            )
            if (
                item.started_at_seconds is None
                and "started_at_seconds" not in merged_changes
                and not is_prior_settled_reuse
                and now is not None
            ):
                merged_changes["started_at_seconds"] = round(now, 3)

            merged_changes["row_version"] = item.row_version + 1
            eff_next_status = merged_changes.get("status", item.status)
            if eff_next_status == "pending_confirmation":
                if "submission_token" not in merged_changes and not item.submission_token:
                    merged_changes["submission_token"] = uuid.uuid4().hex
            elif (
                eff_next_status != item.status
                and "submission_token" not in merged_changes
                and item.submission_token is not None
            ):
                merged_changes["submission_token"] = None
            if persisted_active_work is not None and "active_work_seconds" not in merged_changes:
                merged_changes["active_work_seconds"] = round(
                    max(float(item.active_work_seconds or 0.0), persisted_active_work), 3
                )
            candidate = ExplorationItem.model_validate(
                {
                    **item.model_dump(),
                    **merged_changes,
                    "exploration_id": exploration_id,
                },
                context={"from_storage": True},
            )
            if candidate.status in ("retired", "rejected") and candidate.reusable_contributions:
                candidate = candidate.model_copy(update={"reusable_contributions": []})
            recording_eval = (
                ("measurements" in merged_changes or "experiment_result" in merged_changes)
                and bool(candidate.measurements or candidate.experiment_result)
                and (
                    candidate.measurements != item.measurements
                    or candidate.experiment_result != item.experiment_result
                )
            )
            timing_patches: dict[str, object] = {}
            if recording_eval and not is_prior_settled_reuse:
                if "measured_at_seconds" not in merged_changes and now is not None:
                    timing_patches["measured_at_seconds"] = round(
                        max(now, candidate.started_at_seconds or 0.0), 3
                    )
                if (
                    "evaluation_step" not in merged_changes
                    and candidate.evaluation_step is None
                    and candidate.measurements
                    and exploration_id != BASELINE_ID
                ):
                    timing_patches["evaluation_step"] = next_evaluation_step(database)
            timing_patches.update(
                self._settle_candidate_timing_and_spans(
                    exploration_id,
                    item=item,
                    candidate=candidate,
                    merged_changes=merged_changes,
                    now=now,
                    is_prior_settled_reuse=is_prior_settled_reuse,
                    measured_at_override=timing_patches.get("measured_at_seconds"),
                    undo=undo,
                )
            )

            updated = candidate.model_copy(update=timing_patches) if timing_patches else candidate
            if updated.status not in ("queued_for_experiment", "experimenting") and (
                updated.experiment_claimed_by is not None
                or updated.experiment_requested_label is not None
                or updated.experiment_started_at_elapsed is not None
            ):
                updated = updated.model_copy(
                    update={
                        "experiment_claimed_by": None,
                        "experiment_requested_label": None,
                        "experiment_started_at_elapsed": None,
                    }
                )
            parents = self.resolve_validated_parent_entries(
                database,
                exploration_id=exploration_id,
                previous_parents=item.parent_exploration_ids,
                updated_parents=updated.parent_exploration_ids,
                parent_entries=parent_entries,
            )
            database.execute(
                UPDATE_EXPLORATION_SQL,
                row_values(updated, session_directory=self.workspace),
            )

        directory = self.item_directory(exploration_id)
        if pending_retry_archive is not None:
            attempt_num, safe_payload = pending_retry_archive
            with self._record_lock_for(exploration_id), suppress(OSError):
                if directory.is_dir():
                    while (directory / f"experiment_results.attempt-{attempt_num}.json").exists():
                        attempt_num += 1
                    results_archive = directory / f"experiment_results.attempt-{attempt_num}.json"
                    write_private_text(
                        results_archive,
                        json.dumps(safe_payload, indent=2, ensure_ascii=False) + "\n",
                    )
        self._sync_node_record_file(
            exploration_id,
            fallback_before=item,
            extra_entry=record_entry,
        )
        self.append_parent_followups(exploration_id, directory, parents)
        became_reclaimable = (
            updated.status in SETTLED_EXPLORATION_STATUSES
            and not updated.cleanup_pending
            and (item.status not in SETTLED_EXPLORATION_STATUSES or item.cleanup_pending)
        )
        if became_reclaimable and self.on_settled is not None:
            with logger.catch(message="Exploration settled but settlement notification failed"):
                self.on_settled()
        return updated

    def _reset_experiment_round(
        self,
        item: ExplorationItem,
        mode: Literal["retry", "advance"],
    ) -> tuple[dict[str, object], tuple[int, builtins.list[dict[str, object]]] | None]:
        """Reset current-round evaluation fields and prepare retry result archiving (pure SQLite, zero NFS I/O)."""
        if item.cleanup_pending:
            raise ValueError(
                "Confirm experiment resource cleanup before starting another evaluation round."
            )
        if item.status != "exploring":
            raise ValueError(
                f"Can only {mode} an 'exploring' node (got status={item.status!r} on #{item.exploration_id})."
            )

        assert item.exploration_id is not None
        changes: dict[str, object] = {
            "status": item.status,
            "experiment_result": None,
            "experiment_summary": None,
            "measured_at_seconds": None,
            "evaluation_step": None,
            "experiment_duration_seconds": None,
            "experiment_unit_seconds": None,
            "topology_key": "default",
            "startup_load_seconds": None,
            "active_eval_seconds": None,
            "profile_paths": [],
            "experiment_commands": [],
            "estimated_seconds": None,
            "verified_workspace_fingerprint": None,
            "analysis_summary": None,
        }
        pending_retry_archive: tuple[int, builtins.list[dict[str, object]]] | None = None
        if mode == "advance":
            changes["expected_duration_seconds"] = None
        elif mode == "retry":
            # Only wipe measurements when retrying changed code; preserve `causal_notes` across
            # retries so failure observations and disproved card citations are never erased.
            changes["measurements"] = []
            changes["experiment_results"] = []
            changes["eval_start_fingerprint"] = None
            changes["checker_conclusion"] = None
            changes["checker_name"] = None
            changes["checker_model"] = None
            if item.experiment_results:
                fallback_fp = (
                    item.verified_workspace_fingerprint
                    or item.eval_start_fingerprint
                    or item.submitted_workspace_fingerprint
                )
                safe_payload: builtins.list[dict[str, object]] = []
                for rec in item.experiment_results:
                    dumped = rec.model_dump(mode="json", exclude={"hidden_detail_paths"})
                    if not dumped.get("workspace_fingerprint") and fallback_fp is not None:
                        dumped["workspace_fingerprint"] = fallback_fp
                    safe_payload.append(dumped)
                pending_retry_archive = (1, safe_payload)

        return changes, pending_retry_archive

    def append_experiment_results(
        self,
        results: ExperimentResultRecord | Sequence[ExperimentResultRecord],
        *,
        transition_to_exploring: bool = True,
        extra_updates: Mapping[str, Mapping[str, object]] | None = None,
        extra_updates_fn: (
            Callable[[ExplorationItem, builtins.list[ExperimentResultRecord]], Mapping[str, object]]
            | None
        ) = None,
        skip_retired: bool = False,
        skipped_retired_sink: builtins.list[dict[str, object]] | None = None,
    ) -> builtins.list[ExperimentResultRecord]:
        """Atomically append one or more verdict-free `ExperimentResultRecord`s into SQLite.

        Called by `Experimenter`'s `submit_result(...)` tool for single or batch submissions.
        Multiple records with the same or distinct `label`s append chronologically onto each target
        candidate without overwriting earlier runs. Optional `extra_updates` (keyed by
        `candidate_id`) merge atomically inside the same `BEGIN IMMEDIATE` transaction.

        Write flow (atomic across all candidates in the batch):
            validate records & stamp UTC `submitted_at` --> BEGIN IMMEDIATE
                --> fetch each `candidate_id` --> append records & merge optional `extra_updates`
                --> transition `queued_for_experiment`/`experimenting` -> `exploring` (optional)
                --> UPDATE `explorations` & sync `record.md`
                --> COMMIT (or rollback all rows & files) --> fire `on_update`
        """
        raw_batch = [results] if isinstance(results, ExperimentResultRecord) else list(results)
        if not raw_batch:
            return []

        submitted_at_default = datetime.now(UTC).isoformat(timespec="seconds")
        stamped_records: builtins.list[ExperimentResultRecord] = []
        grouped: dict[str, builtins.list[ExperimentResultRecord]] = {}
        for raw_record in raw_batch:
            validated = ExperimentResultRecord.model_validate(raw_record)
            record = (
                validated
                if validated.submitted_at
                else validated.model_copy(update={"submitted_at": submitted_at_default})
            )
            stamped_records.append(record)
            grouped.setdefault(record.candidate_id, []).append(record)

        now = self.sample_elapsed_seconds()
        committed_records: builtins.list[ExperimentResultRecord] = []
        pending_record_syncs: builtins.list[tuple[str, ExplorationItem]] = []
        with self.write_transaction() as (database, _undo):
            for candidate_id, candidate_records in grouped.items():
                item = self.fetch_item(database, candidate_id)
                if item.status in SETTLED_EXPLORATION_STATUSES:
                    if skip_retired and item.status in ("retired", "rejected"):
                        if skipped_retired_sink is not None:
                            skipped_retired_sink.append(
                                {
                                    "candidate_id": candidate_id,
                                    "status": item.status,
                                    "skipped": True,
                                    "reason": (
                                        item.branch_stop_reason
                                        or f"Node #{candidate_id} was already {item.status} while evaluation was in flight."
                                    ),
                                }
                            )
                        continue
                    raise ValueError(
                        f"Exploration #{candidate_id} is already settled ({item.status!r}) "
                        "and cannot accept new experiment results."
                    )
                updates: dict[str, object] = {
                    "experiment_results": [*item.experiment_results, *candidate_records],
                }
                if now is not None:
                    updates["measured_at_seconds"] = round(
                        max(now, item.started_at_seconds or 0.0), 3
                    )
                if (
                    transition_to_exploring
                    and item.evaluation_step is None
                    and candidate_id != BASELINE_ID
                    and any(rec.kind != "crashed" for rec in candidate_records)
                ):
                    updates["evaluation_step"] = next_evaluation_step(database)
                if transition_to_exploring and item.status in (
                    "queued_for_experiment",
                    "experimenting",
                ):
                    updates["status"] = "exploring"

                last_summary = next(
                    (
                        clean
                        for rec in reversed(candidate_records)
                        if (clean := _clean_single_line_text(rec.summary))
                    ),
                    None,
                )
                if last_summary is not None:
                    updates["experiment_summary"] = last_summary
                if item.experimenter_name is None:
                    last_submitter = next(
                        (
                            clean
                            for rec in reversed(candidate_records)
                            if (clean := _clean_single_line_text(rec.submitted_by))
                        ),
                        None,
                    )
                    if last_submitter is not None:
                        updates["experimenter_name"] = last_submitter
                if extra_updates_fn is None and (
                    candidate_id != BASELINE_ID
                    or item.experiment_duration_seconds is None
                    or any(
                        rec.kind == "canonical" and rec.elapsed_seconds is not None
                        for rec in candidate_records
                    )
                ):
                    round_dur = resolve_round_experiment_duration_seconds(candidate_records)
                    if round_dur is not None:
                        updates["experiment_duration_seconds"] = round_dur
                all_candidate_results = [*item.experiment_results, *candidate_records]
                if extra_updates and (per_item_extra := extra_updates.get(candidate_id)):
                    updates.update(per_item_extra)
                if extra_updates_fn is not None:
                    updates.update(extra_updates_fn(item, all_candidate_results))
                updates.setdefault("experiment_results", all_candidate_results)

                updates["row_version"] = item.row_version + 1
                updated = ExplorationItem.model_validate(
                    {
                        **item.model_dump(),
                        **updates,
                        "exploration_id": candidate_id,
                    },
                    context={"from_storage": True},
                )
                if updated.status not in ("queued_for_experiment", "experimenting") and (
                    updated.experiment_claimed_by is not None
                    or updated.experiment_requested_label is not None
                    or updated.experiment_started_at_elapsed is not None
                ):
                    updated = updated.model_copy(
                        update={
                            "experiment_claimed_by": None,
                            "experiment_requested_label": None,
                            "experiment_started_at_elapsed": None,
                        }
                    )
                database.execute(
                    UPDATE_EXPLORATION_SQL,
                    row_values(updated, session_directory=self.workspace),
                )
                committed_records.extend(
                    updated.experiment_results[-len(candidate_records) :]
                    if len(updated.experiment_results) >= len(candidate_records)
                    else candidate_records
                )
                pending_record_syncs.append((candidate_id, item))

        for candidate_id, prev_item in pending_record_syncs:
            self._sync_node_record_file(
                candidate_id,
                fallback_before=prev_item,
                only_if_exists=True,
            )

        return committed_records

    def enqueue_experiment_item(
        self,
        exploration_id: str,
        *,
        requested_label: str = "",
        min_run_seq: int = 0,
        updates: Mapping[str, object] | None = None,
        reset_experiment: Literal["retry", "advance"] | None = None,
    ) -> ExplorationItem:
        """Atomically enqueue `exploration_id` in one `BEGIN IMMEDIATE` transaction.

        Combines optional metadata `updates`, prior-round archiving (`reset_experiment`),
        `status="queued_for_experiment"`, cleared claim fields, `experiment_requested_label`,
        and strictly monotonic `experiment_run_seq` in a single SQLite write so no concurrent
        `Experimenter` claim can race between status transition and queue metadata stamping.
        """
        eid = exploration_id.strip().lstrip("#")
        label = (requested_label or "").strip() or None
        return self.update(
            eid,
            updates,
            reset_experiment=reset_experiment,
            _enqueue=(label, max(0, int(min_run_seq))),
        )

    def claim_experiments(
        self,
        seat_name: str,
        candidate_ids: Sequence[str],
        *,
        started_at_elapsed: float | None = None,
    ) -> tuple[builtins.list[ExplorationItem], dict[str, str], builtins.list[str]]:
        """Atomically claim queued candidates for `seat_name` in one `BEGIN IMMEDIATE` transaction.

        Returns `(claimed_items, already_claimed_by, not_queued)`.
        """
        owner = seat_name.strip()
        if not owner:
            raise ValueError("`seat_name` must be non-empty.")
        ordered_ids = list(
            dict.fromkeys(clean for raw in candidate_ids if (clean := str(raw).strip().lstrip("#")))
        )
        if not ordered_ids:
            return [], {}, []
        now_elapsed = (
            round(max(0.0, float(started_at_elapsed)), 3)
            if started_at_elapsed is not None
            else (
                round(sampled, 3)
                if (sampled := self.sample_elapsed_seconds()) is not None
                else None
            )
        )
        claimed: builtins.list[ExplorationItem] = []
        already_claimed_by: dict[str, str] = {}
        not_queued: builtins.list[str] = []
        with self.write_transaction() as (database, _undo):
            for cid in ordered_ids:
                cursor = database.execute(
                    """UPDATE explorations
                       SET status = 'experimenting',
                           row_version = row_version + 1,
                           experiment_claimed_by = ?,
                           experimenter_name = ?,
                           experiment_run_seq = CASE
                               WHEN experiment_run_seq > 0 THEN experiment_run_seq
                               ELSE 1
                           END,
                           experiment_started_at_elapsed = COALESCE(
                               experiment_started_at_elapsed, ?
                           )
                       WHERE exploration_id = ?
                         AND status IN ('queued_for_experiment', 'experimenting')
                         AND (experiment_claimed_by IS NULL OR experiment_claimed_by = ?)""",
                    (owner, owner, now_elapsed, cid, owner),
                )
                if cursor.rowcount == 1:
                    claimed.append(self.fetch_item(database, cid))
                    continue
                row = database.execute(
                    "SELECT status, experiment_claimed_by FROM explorations WHERE exploration_id = ?",
                    (cid,),
                ).fetchone()
                if row is None or row["status"] not in ("queued_for_experiment", "experimenting"):
                    not_queued.append(cid)
                else:
                    existing_owner = str(row["experiment_claimed_by"] or "").strip()
                    if existing_owner:
                        already_claimed_by[cid] = existing_owner
                    else:
                        not_queued.append(cid)
        for claimed_item in claimed:
            if claimed_item.exploration_id:
                self._sync_node_record_file(
                    claimed_item.exploration_id,
                    fallback_before=claimed_item,
                    only_if_exists=True,
                )
        return claimed, already_claimed_by, not_queued

    def release_experiment_claims(
        self,
        *,
        seat_name: str | None = None,
        candidate_ids: Sequence[str] | None = None,
    ) -> builtins.list[str]:
        """Atomically release SQLite experiment claims for `seat_name` and/or `candidate_ids`."""
        clean_seat = seat_name.strip() if seat_name else None
        clean_ids = (
            list(
                dict.fromkeys(
                    clean for raw in candidate_ids if (clean := str(raw).strip().lstrip("#"))
                )
            )
            if candidate_ids is not None
            else None
        )
        if clean_seat is None and not clean_ids:
            return []
        if clean_ids is not None and not clean_ids:
            return []
        released: builtins.list[str] = []
        with self.write_transaction() as (database, _undo):
            conditions: builtins.list[str] = []
            params: builtins.list[object] = []
            if clean_seat is not None:
                conditions.append("experiment_claimed_by = ?")
                params.append(clean_seat)
            if clean_ids is not None:
                placeholders = ", ".join("?" for _ in clean_ids)
                conditions.append(f"exploration_id IN ({placeholders})")
                params.extend(clean_ids)
            where_sql = " AND ".join(conditions)
            rows = database.execute(
                f"SELECT exploration_id, status, experiment_claimed_by FROM explorations WHERE {where_sql}",
                params,
            ).fetchall()
            for row in rows:
                eid = str(row["exploration_id"])
                status = str(row["status"])
                had_claim = row["experiment_claimed_by"] is not None or status == "experimenting"
                if not had_claim:
                    continue
                if status in ("queued_for_experiment", "experimenting"):
                    database.execute(
                        """UPDATE explorations
                           SET status = 'queued_for_experiment',
                               row_version = row_version + 1,
                               experiment_claimed_by = NULL,
                               experiment_started_at_elapsed = NULL
                           WHERE exploration_id = ?""",
                        (eid,),
                    )
                else:
                    database.execute(
                        """UPDATE explorations
                           SET row_version = row_version + 1,
                               experiment_claimed_by = NULL,
                               experiment_requested_label = NULL,
                               experiment_started_at_elapsed = NULL
                           WHERE exploration_id = ?""",
                        (eid,),
                    )
                released.append(eid)
        for eid in released:
            self._sync_node_record_file(eid, only_if_exists=True)
        return released

    def delete_orphan_item(self, exploration_id: str) -> bool:
        """Atomically delete a newly created orphan row with no children (e.g. failed `open_node` enqueue)."""
        if self.read_only or not self.database_path.is_file():
            return False
        eid = exploration_id.strip().lstrip("#")
        if not eid:
            return False
        removed_dir: Path | None = None
        with self.write_transaction() as (database, _undo):
            row = database.execute(
                "SELECT exploration_id FROM explorations WHERE exploration_id = ?",
                (eid,),
            ).fetchone()
            if row is None:
                return False
            has_child = (
                database.execute(
                    """SELECT 1 FROM explorations
                       WHERE exploration_id != ?
                         AND (
                             provisioned_from_parent_id = ?
                             OR EXISTS (
                                 SELECT 1 FROM json_each(parent_exploration_ids) AS p
                                 WHERE p.value = ?
                             )
                         )
                       LIMIT 1""",
                    (eid, eid, eid),
                ).fetchone()
                is not None
            )
            if has_child:
                return False
            database.execute(
                "DELETE FROM explorations WHERE exploration_id = ?",
                (eid,),
            )
            with suppress(sqlite3.OperationalError):
                database.execute(
                    "DELETE FROM invalidated_node_backups WHERE exploration_id = ?",
                    (eid,),
                )
            removed_dir = self.item_directory(eid)
        if removed_dir is not None:
            with self._record_lock_for(eid):
                still_exists = False
                with suppress(FileNotFoundError):
                    self.get(eid)
                    still_exists = True
                if not still_exists and removed_dir.is_dir():
                    remove_directory_tree(removed_dir, ignore_errors=True)
        return True

    def remove_unsettled_baseline(self, *, allow_settled_bootstrap: bool = False) -> bool:
        """Delete an isolated `#0` row when zero derived nodes exist so bootstrap or a new team can recreate `#0`."""
        if self.read_only or not self.database_path.is_file():
            return False
        removed_dir: Path | None = None
        with self.write_transaction() as (database, _undo):
            try:
                baseline = self.fetch_item(database, BASELINE_ID)
            except FileNotFoundError:
                return False
            if not allow_settled_bootstrap and baseline.status in SETTLED_EXPLORATION_STATUSES:
                return False
            has_other = (
                database.execute(
                    "SELECT 1 FROM explorations WHERE exploration_id != ? LIMIT 1",
                    (BASELINE_ID,),
                ).fetchone()
                is not None
            )
            if has_other:
                return False
            database.execute(
                "DELETE FROM explorations WHERE exploration_id = ?",
                (BASELINE_ID,),
            )
            with suppress(sqlite3.OperationalError):
                database.execute(
                    "DELETE FROM invalidated_node_backups WHERE exploration_id = ?",
                    (BASELINE_ID,),
                )
            removed_dir = self.item_directory(BASELINE_ID)
        if removed_dir is not None:
            with self._record_lock_for(BASELINE_ID):
                still_exists = False
                with suppress(FileNotFoundError):
                    self.get(BASELINE_ID)
                    still_exists = True
                if not still_exists and removed_dir.is_dir():
                    remove_directory_tree(removed_dir, ignore_errors=True)
        return True

    def invalidate_measurements(
        self,
        exploration_id: str,
        reason: str,
        *,
        conditions: Collection[str] | None = None,
        retire: bool = False,
        pending_analysis_summary: str | None = None,
        pending_reusable_contributions: Sequence[str] | None = None,
        checker_name: str | None = None,
        checker_model: str | None = None,
        checker_conclusion: str | None = None,
        save_backup: bool = True,
        invalidated_by: str = "",
    ) -> builtins.list[str]:
        """Mark distorted `"valid"` or `"reference"` measurements on `exploration_id` as `"failed"`.

        Persists the pre-invalidation node snapshot into `invalidated_node_backups` inside the same
        SQLite transaction so Watchdog, Checker spot-checks, and human undo share one crash-safe
        reversible source of truth.
        """
        clean_reason = " ".join(reason.split()).strip()
        if not clean_reason:
            raise ValueError("Measurement invalidation requires a non-empty reason.")
        target_conds = (
            {c.strip() for c in conditions if c and c.strip()} if conditions is not None else None
        )

        now = self.sample_elapsed_seconds()
        with self.write_transaction() as (database, undo):
            item = self.fetch_item(database, exploration_id)
            new_measurements, affected_conditions, active_changed = (
                downgrade_measurements_to_failed(
                    item.measurements,
                    tag_prefix="invalidated",
                    reason=clean_reason,
                    target_conditions=target_conds,
                )
            )
            scrubbed_failed_values = False
            cleaned_measurements = []
            for row in new_measurements:
                if (
                    row.status == "failed"
                    and row.value is not None
                    and (target_conds is None or row.condition in target_conds)
                ):
                    scrubbed_failed_values = True
                    if row.condition not in affected_conditions:
                        affected_conditions.append(row.condition)
                    prior_val = f"{row.value} {row.unit}".strip()
                    tag = f"[invalidated failed ({prior_val}): {clean_reason}]"
                    evidence = row.evidence or ""
                    updated_evidence = evidence if tag in evidence else f"{evidence} {tag}".strip()
                    cleaned_measurements.append(
                        row.model_copy(update={"value": None, "evidence": updated_evidence})
                    )
                else:
                    cleaned_measurements.append(row)
            new_measurements = cleaned_measurements
            active_changed = active_changed or scrubbed_failed_values
            removed_results = [
                rec
                for rec in item.experiment_results
                if target_conds is None or rec.label in target_conds
            ]
            remaining_results = [
                rec
                for rec in item.experiment_results
                if target_conds is not None and rec.label not in target_conds
            ]
            results_changed = bool(removed_results)
            for rec in removed_results:
                if rec.label not in affected_conditions:
                    affected_conditions.append(rec.label)

            has_remaining_active_valid = any(m.status == "valid" for m in new_measurements) or (
                not new_measurements
                and any(
                    classify_experiment_result_metric_status(r) == "valid"
                    for r in remaining_results
                )
            )
            has_remaining_active_usable = any(
                m.status in ("valid", "reference") for m in new_measurements
            ) or any(
                classify_experiment_result_metric_status(r) in ("valid", "reference")
                for r in remaining_results
            )
            all_usable_gone = not has_remaining_active_usable

            orig_analysis = (
                pending_analysis_summary
                if pending_analysis_summary is not None
                else (item.analysis_summary or "")
            ).strip()
            orig_causal = item.causal_notes.strip()
            orig_exp_summary = (item.experiment_summary or "").strip()
            orig_stop_reason = (item.branch_stop_reason or "").strip()
            orig_checker_conclusion = (item.checker_conclusion or "").strip()
            raw_contributions = (
                pending_reusable_contributions
                if pending_reusable_contributions is not None
                else item.reusable_contributions
            )
            orig_contributions = [
                " ".join(entry.split()) for entry in raw_contributions if str(entry).strip()
            ]
            needs_claim_scrub = all_usable_gone and bool(
                orig_analysis
                or orig_causal
                or orig_exp_summary
                or orig_contributions
                or orig_checker_conclusion
            )
            needs_status_or_checker = (
                (retire and exploration_id != BASELINE_ID)
                or checker_name is not None
                or checker_model is not None
                or checker_conclusion is not None
            )
            if (
                not active_changed
                and not results_changed
                and not needs_claim_scrub
                and not needs_status_or_checker
            ):
                return []

            if save_backup:
                backup_payload = item.model_dump(mode="json")
                if isinstance(backup_payload.get("experiment_results"), list):
                    backup_payload["experiment_results"] = [
                        {k: v for k, v in rec.items() if k != "hidden_detail_paths"}
                        if isinstance(rec, dict)
                        else rec
                        for rec in backup_payload["experiment_results"]
                    ]
                snapshot_json = json.dumps(backup_payload, ensure_ascii=False)
                now_utc = datetime.now(UTC).isoformat(timespec="seconds")
                database.execute(
                    """INSERT INTO invalidated_node_backups
                       (exploration_id, snapshot_json, reason, invalidated_by, invalidated_at_utc, restored)
                       VALUES (?, ?, ?, ?, ?, 0)
                       ON CONFLICT(exploration_id) DO UPDATE SET
                           snapshot_json = excluded.snapshot_json,
                           reason = excluded.reason,
                           invalidated_by = excluded.invalidated_by,
                           invalidated_at_utc = excluded.invalidated_at_utc,
                           restored = 0
                       WHERE invalidated_node_backups.restored = 1""",
                    (
                        exploration_id,
                        snapshot_json,
                        clean_reason,
                        invalidated_by.strip(),
                        now_utc,
                    ),
                )

            remaining_verified_fp = (
                item.verified_workspace_fingerprint if has_remaining_active_usable else None
            )
            new_status = item.status
            new_stop_reason = item.branch_stop_reason
            if exploration_id != BASELINE_ID:
                if retire:
                    new_status = "retired"
                    new_stop_reason = clean_reason
                elif item.status == "mature" and not has_remaining_active_valid:
                    new_status = "retired"
                    new_stop_reason = (
                        f"Demoted after all valid measurements were invalidated: {clean_reason}"
                    )
                elif all_usable_gone and new_status in SETTLED_EXPLORATION_STATUSES:
                    new_stop_reason = clean_reason

            new_analysis_summary = (
                orig_analysis or None
                if pending_analysis_summary is not None
                else item.analysis_summary
            )
            new_causal_notes = item.causal_notes
            new_experiment_summary = item.experiment_summary
            new_reusable_contributions = (
                orig_contributions
                if pending_reusable_contributions is not None
                else list(item.reusable_contributions)
            )
            if all_usable_gone:
                new_analysis_summary = None
                new_causal_notes = ""
                new_experiment_summary = None
                new_reusable_contributions = []
            elif new_status == "retired":
                new_reusable_contributions = []

            cleaned_checker_conclusion = (
                checker_conclusion.strip() if checker_conclusion is not None else ""
            )
            should_clear_checker_conclusion = (
                (all_usable_gone or new_status == "retired")
                and not cleaned_checker_conclusion
                and bool(orig_checker_conclusion)
            )
            if cleaned_checker_conclusion:
                new_checker_conclusion: str | None = cleaned_checker_conclusion
            elif all_usable_gone or new_status == "retired":
                new_checker_conclusion = None
            else:
                new_checker_conclusion = item.checker_conclusion

            if all_usable_gone or (not has_remaining_active_usable and not remaining_results):
                new_experiment_result: str | None = None
            elif results_changed:
                new_experiment_result = (
                    "\n\n".join(format_explorer_result_block(r) for r in remaining_results)
                    if remaining_results
                    else None
                )
            else:
                new_experiment_result = item.experiment_result

            candidate = ExplorationItem.model_validate(
                {
                    **item.model_dump(),
                    "exploration_id": exploration_id,
                    "status": new_status,
                    "row_version": item.row_version + 1,
                    "submission_token": (
                        None if new_status != "pending_confirmation" else item.submission_token
                    ),
                    "branch_stop_reason": new_stop_reason,
                    "measurements": new_measurements,
                    "experiment_results": remaining_results,
                    "experiment_result": new_experiment_result,
                    "verified_workspace_fingerprint": remaining_verified_fp,
                    "analysis_summary": new_analysis_summary,
                    "causal_notes": new_causal_notes,
                    "experiment_summary": new_experiment_summary,
                    "reusable_contributions": new_reusable_contributions,
                    "checker_name": (
                        checker_name if checker_name is not None else item.checker_name
                    ),
                    "checker_model": (
                        checker_model if checker_model is not None else item.checker_model
                    ),
                    "checker_conclusion": new_checker_conclusion,
                },
                context={"from_storage": True},
            )
            is_prior_settled_reuse = (
                bool(item.reused_from) and item.status in SETTLED_EXPLORATION_STATUSES
            )
            timing_patches = self._settle_candidate_timing_and_spans(
                exploration_id,
                item=item,
                candidate=candidate,
                merged_changes={},
                now=now,
                is_prior_settled_reuse=is_prior_settled_reuse,
                measured_at_override=None,
                undo=undo,
            )
            updated = candidate.model_copy(update=timing_patches) if timing_patches else candidate
            if updated.status not in ("queued_for_experiment", "experimenting") and (
                updated.experiment_claimed_by is not None
                or updated.experiment_requested_label is not None
                or updated.experiment_started_at_elapsed is not None
            ):
                updated = updated.model_copy(
                    update={
                        "experiment_claimed_by": None,
                        "experiment_requested_label": None,
                        "experiment_started_at_elapsed": None,
                    }
                )
            database.execute(
                UPDATE_EXPLORATION_SQL,
                row_values(updated, session_directory=self.workspace),
            )

            cond_clause = (
                f" ({', '.join(f'`{c}`' for c in affected_conditions)})"
                if affected_conditions
                else ""
            )
            note_sections = [
                f"Measurements invalidated to `failed`{cond_clause}: {clean_reason}",
            ]
            if removed_results:
                archived_blocks = [
                    f"- `[{rec.label}]`: "
                    + (
                        rec.summary
                        or ", ".join(f"{k}={v:g}" for k, v in rec.metrics.items())
                        or "recorded"
                    )
                    for rec in removed_results
                ]
                note_sections.append(
                    "Invalidated experiment results:\n" + "\n".join(archived_blocks)
                )
            if all_usable_gone:
                if orig_analysis:
                    note_sections.append(f"Original analysis: {orig_analysis}")
                if orig_causal and orig_causal != orig_analysis:
                    note_sections.append(f"Original causal notes: {orig_causal}")
                if orig_exp_summary and orig_exp_summary != orig_analysis:
                    note_sections.append(f"Original experiment summary: {orig_exp_summary}")
                if orig_stop_reason and orig_stop_reason not in (
                    orig_analysis,
                    orig_exp_summary,
                    clean_reason,
                    new_stop_reason or "",
                ):
                    note_sections.append(f"Original stop note: {orig_stop_reason}")
            if (all_usable_gone or new_status == "retired") and orig_contributions:
                note_sections.append(
                    "Unverified contributions:\n" + "\n".join(f"- {c}" for c in orig_contributions)
                )
            if should_clear_checker_conclusion:
                note_sections.append(f"Original checker conclusion: {orig_checker_conclusion}")
        self._sync_node_record_file(
            exploration_id,
            fallback_before=item,
            extra_entry="\n\n".join(note_sections),
        )
        became_reclaimable = (
            updated.status in SETTLED_EXPLORATION_STATUSES
            and not updated.cleanup_pending
            and (item.status not in SETTLED_EXPLORATION_STATUSES or item.cleanup_pending)
        )
        if became_reclaimable and self.on_settled is not None:
            with logger.catch(message="Exploration settled but settlement notification failed"):
                self.on_settled()
        return affected_conditions

    def restore_node(
        self,
        exploration_id: str,
        *,
        reason: str = "Restored prior node state after invalidation reversal.",
    ) -> bool:
        """Atomically restore `exploration_id` from its active SQLite `invalidated_node_backups` row."""
        clean_reason = " ".join(reason.split()).strip() or "Restored prior node state."
        session_root = self.directory.parent
        with self.write_transaction() as (database, _undo):
            row = database.execute(
                "SELECT snapshot_json FROM invalidated_node_backups "
                "WHERE exploration_id = ? AND restored = 0",
                (exploration_id,),
            ).fetchone()
            if row is None:
                return False
            current_item = self.fetch_item(database, exploration_id)
            raw_payload = json.loads(row["snapshot_json"])
            if not isinstance(raw_payload, dict):
                return False
            allowed_fields = set(ExplorationItem.model_fields)
            snapshot_payload = {k: v for k, v in raw_payload.items() if k in allowed_fields}
            snapshot_payload["exploration_id"] = exploration_id

            raw_ws = snapshot_payload.get("code_workspace_path")
            if isinstance(raw_ws, str) and raw_ws.strip():
                rebased_ws = rebase_workspace_path_string(
                    raw_ws,
                    session_root,
                    exploration_id=exploration_id,
                )
                if (
                    current_item.code_workspace_path
                    and (not rebased_ws or not Path(rebased_ws).is_dir())
                    and Path(current_item.code_workspace_path).is_dir()
                ):
                    snapshot_payload["code_workspace_path"] = current_item.code_workspace_path
                elif rebased_ws:
                    snapshot_payload["code_workspace_path"] = rebased_ws
            elif current_item.code_workspace_path:
                snapshot_payload["code_workspace_path"] = current_item.code_workspace_path

            raw_restored_work = snapshot_payload.get("active_work_seconds")
            restored_work_val = (
                float(raw_restored_work)
                if isinstance(raw_restored_work, int | float)
                and not isinstance(raw_restored_work, bool)
                else None
            )
            if current_item.active_work_seconds is not None or restored_work_val is not None:
                snapshot_payload["active_work_seconds"] = round(
                    max(
                        float(current_item.active_work_seconds or 0.0),
                        float(restored_work_val or 0.0),
                    ),
                    3,
                )

            snapshot_payload["row_version"] = current_item.row_version + 1
            restored = ExplorationItem.model_validate(
                snapshot_payload,
                context={"from_storage": True},
            )
            if restored.parent_exploration_ids != current_item.parent_exploration_ids:
                validate_parent_links(database, exploration_id, restored.parent_exploration_ids)
            database.execute(
                UPDATE_EXPLORATION_SQL,
                row_values(restored, session_directory=self.workspace),
            )
            database.execute(
                "UPDATE invalidated_node_backups SET restored = 1 WHERE exploration_id = ?",
                (exploration_id,),
            )
        self._sync_node_record_file(
            exploration_id,
            fallback_before=current_item,
            extra_entry=clean_reason,
        )
        self._maybe_restore_reclaimed_workspace(restored)
        return True

    def list_active_invalidation_backups(self) -> builtins.list[dict[str, object]]:
        """Return active (unrestored) invalidation backup metadata from `lineage.sqlite3`."""
        if not self.database_path.is_file():
            return []
        with suppress(sqlite3.OperationalError), self.connection() as database:
            rows = database.execute(
                "SELECT exploration_id, snapshot_json, reason, invalidated_by, invalidated_at_utc "
                "FROM invalidated_node_backups WHERE restored = 0 ORDER BY invalidated_at_utc ASC"
            ).fetchall()
            out: builtins.list[dict[str, object]] = []
            for row in rows:
                prior_status = ""
                with suppress(ValueError, TypeError):
                    snap = json.loads(row["snapshot_json"])
                    if isinstance(snap, dict):
                        prior_status = str(snap.get("status") or "")
                out.append(
                    {
                        "exploration_id": str(row["exploration_id"]),
                        "prior_status": prior_status,
                        "reason": str(row["reason"] or ""),
                        "invalidated_by": str(row["invalidated_by"] or ""),
                        "invalidated_at_utc": str(row["invalidated_at_utc"] or ""),
                    }
                )
            return out
        return []

    def _maybe_restore_reclaimed_workspace(self, restored: ExplorationItem) -> None:
        """Rematerialize `restored`'s archived Git snapshot if its non-retired checkout was reclaimed."""
        restored_ws_raw = restored.code_workspace_path
        if (
            restored.exploration_id
            and restored_ws_raw
            and restored.status != "retired"
            and not Path(restored_ws_raw).is_dir()
        ):
            from forersi.workflow_runtimes.exploration_pool.git_lineage import (
                resolve_node_snapshot_ref,
            )
            from forersi.workflow_runtimes.workspaces.reclamation import (
                provision_workspace_from_parent,
            )

            if resolve_node_snapshot_ref(self, restored.exploration_id) is not None:
                with suppress(OSError, ValueError, RuntimeError):
                    provision_workspace_from_parent(
                        self,
                        restored.exploration_id,
                        Path(restored_ws_raw),
                        overwrite_non_empty=False,
                    )

    def _settle_candidate_timing_and_spans(
        self,
        exploration_id: str,
        *,
        item: ExplorationItem,
        candidate: ExplorationItem,
        merged_changes: Mapping[str, object],
        now: float | None,
        is_prior_settled_reuse: bool,
        measured_at_override: object,
        undo: ExitStack,
    ) -> dict[str, object]:
        """Stamp `completed_at_seconds` when `candidate` transitions into a settled status."""
        _ = exploration_id, undo
        if candidate.status not in SETTLED_EXPLORATION_STATUSES:
            return {}
        timing_patches: dict[str, object] = {}
        if (
            item.status not in SETTLED_EXPLORATION_STATUSES
            and "completed_at_seconds" not in merged_changes
            and not is_prior_settled_reuse
            and now is not None
        ):
            raw_meas = (
                measured_at_override
                if measured_at_override is not None
                else candidate.measured_at_seconds
            )
            meas_ref = float(raw_meas) if isinstance(raw_meas, int | float) else 0.0
            timing_patches["completed_at_seconds"] = round(
                max(now, meas_ref, candidate.started_at_seconds or 0.0), 3
            )
        return timing_patches

    # ------------------------------------------------------------------
    # Session progress mutations
    # ------------------------------------------------------------------

    def set_experiment_blocker(
        self,
        reason: str | None,
        blocked_items: Collection[str] = (),
    ) -> None:
        """Publish or clear a team-wide exploration/experiment blocker in `session_progress`."""
        if self.read_only:
            return
        normalized_reason = reason.strip() if reason and reason.strip() else None
        if normalized_reason is None and not self.database_path.is_file():
            return
        if not self.database_path.exists():
            self.directory.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
            self.initialize_schema()
        normalized_blocked = (
            tuple(sorted({eid.strip() for eid in blocked_items if eid and eid.strip()}))
            if normalized_reason is not None
            else ()
        )
        expected = (normalized_reason, normalized_blocked)
        if self.progress_field_unchanged("experiment_blocker", expected):
            return
        with self.write_transaction(
            notify=False,
            progress_field="experiment_blocker",
            progress_value=expected,
        ) as (database, _undo):
            database.execute(
                "UPDATE session_progress SET experiment_blocker = ?, blocked_experiments = ? WHERE id = 1",
                (normalized_reason, json.dumps(list(normalized_blocked))),
            )

    def progress_field_unchanged(self, field_name: str, expected_value: object) -> bool:
        """Return True when `session_progress` already holds `expected_value` at the current commit token."""
        with self.cache_lock:
            cached = self.progress_field_cache.get(field_name)
            return (
                cached is not None
                and cached[0] == expected_value
                and cached[1] is not None
                and database_commit_token(self.database_path) == cached[1]
            )

    # ------------------------------------------------------------------
    # SQLite connections, write transactions, caching, and schema setup
    # ------------------------------------------------------------------

    @contextmanager
    def connection(self, *, check_same_thread: bool = True) -> Generator[sqlite3.Connection]:
        """Open a SQLite connection (`ro` for viewers, `rwc` for workflow writers) and close on exit."""
        uri = (
            read_only_sqlite_uri(self.database_path)
            if self.read_only
            else f"{self.database_path.resolve().as_uri()}?mode=rwc"
        )
        try:
            connection = sqlite3.connect(
                uri,
                uri=True,
                timeout=SQLITE_BUSY_TIMEOUT_SECONDS,
                isolation_level=None,
                check_same_thread=check_same_thread,
            )
        except sqlite3.OperationalError as error:
            if self.read_only and not self.database_path.exists():
                raise FileNotFoundError(self.database_path) from error
            raise
        with closing(connection) as database:
            database.row_factory = sqlite3.Row
            busy_timeout_ms = int(SQLITE_BUSY_TIMEOUT_SECONDS * 1000)
            database.execute(f"PRAGMA busy_timeout = {busy_timeout_ms}")
            if not self.read_only:
                with suppress(sqlite3.OperationalError):
                    database.execute("PRAGMA synchronous = NORMAL")
                database.execute("PRAGMA foreign_keys = ON")
            yield database

    @contextmanager
    def write_transaction(
        self,
        *,
        notify: bool = True,
        progress_field: Literal["experiment_blocker"] | None = None,
        progress_value: object = None,
    ) -> Generator[tuple[sqlite3.Connection, ExitStack]]:
        """Run a `BEGIN IMMEDIATE` transaction paired with an `ExitStack` that rolls back file edits on error."""
        if self.read_only:
            raise PermissionError("Cannot modify a read-only exploration pool.")
        post_token: DatabaseCommitToken | None = None
        external_write_seen = False
        with self.connection() as database, ExitStack() as undo:
            database.execute("BEGIN IMMEDIATE")
            pre_data_version: int | None = None
            if progress_field is not None:
                pre_data_version = int(database.execute("PRAGMA data_version").fetchone()[0])
            try:
                yield database, undo
                database.execute("COMMIT")
            except BaseException:
                if database.in_transaction:
                    with suppress(sqlite3.Error):
                        database.execute("ROLLBACK")
                raise
            undo.pop_all()
            if progress_field is not None:
                self._checkpoint_wal(database, prefer_truncate=True)
                post_token = database_commit_token(self.database_path)
                post_data_version = int(database.execute("PRAGMA data_version").fetchone()[0])
                external_write_seen = (
                    pre_data_version is None or post_data_version != pre_data_version
                )
            else:
                should_checkpoint = False
                prefer_truncate = False
                with self.cache_lock:
                    self._writes_since_checkpoint += 1
                    if self._writes_since_checkpoint >= _WAL_CHECKPOINT_INTERVAL:
                        self._writes_since_checkpoint = 0
                        should_checkpoint = True
                wal_path = self.database_path.with_name(f"{self.database_path.name}-wal")
                wal_bytes = 0
                with suppress(OSError):
                    wal_bytes = wal_path.stat().st_size
                if wal_bytes >= _WAL_TRUNCATE_THRESHOLD_BYTES:
                    should_checkpoint = True
                    prefer_truncate = notify
                    with self.cache_lock:
                        self._writes_since_checkpoint = 0
                if should_checkpoint:
                    self._checkpoint_wal(database, prefer_truncate=prefer_truncate)
        with self.cache_lock:
            # Always drop cached item snapshots on commit: a fresh SQLite connection's
            # `PRAGMA data_version` starts at 1 and cannot rule out an earlier external in-place
            # WAL write inside the same coarse `mtime_ns` tick as `cached_token`.
            self.cached_token = None
            self._cached_progress_token = None
            self.cached_catalog = None
            self.cached_catalog_landmarks = None
            if progress_field is not None and not external_write_seen and post_token is not None:
                self.progress_field_cache[progress_field] = (progress_value, post_token)
            else:
                self.progress_field_cache.clear()
        if notify and self.on_update is not None:
            # Error Kernel: a report hook runs after COMMIT and must never trigger caller rollback.
            with logger.catch(message="Exploration committed but update notification failed"):
                self.on_update()

    def _invalidate_snapshot_cache(self) -> None:
        """Drop in-memory snapshot caches so the next read queries SQLite directly."""
        with self.cache_lock:
            self.cached_token = None
            self._cached_progress_token = None
            self.cached_catalog = None
            self.cached_catalog_landmarks = None
            self.progress_field_cache.clear()

    def refresh_snapshot_cache(self, *, require_db: bool) -> tuple[ExplorationItem, ...]:
        """Refresh `cached_all_items` and `cached_items_by_id` when the SQLite/WAL commit token changes."""
        token = database_commit_token(self.database_path)
        if token is None and not self.database_path.exists():
            self._invalidate_snapshot_cache()
            self.cached_all_items = ()
            self.cached_items_by_id = {}
            self._cached_session_progress = SessionProgress()
            if require_db and self.read_only:
                raise FileNotFoundError(self.database_path)
            if not self.read_only:
                with self.connection() as database:
                    items = tuple(read_items(database, session_directory=self.directory.parent))
                self.cached_all_items = items
                self.cached_items_by_id = {
                    item.exploration_id: item for item in items if item.exploration_id is not None
                }
                self.cached_catalog = None
                self.cached_catalog_landmarks = None
                self.cached_token = database_commit_token(self.database_path)
                return self.cached_all_items
            return ()
        if (
            self.read_only
            and not require_db
            and token is not None
            and token.db_size == 0
            and token.wal_size == 0
        ):
            # Concurrent writer created a 0-byte `lineage.sqlite3` before committing `initialize_schema`.
            self._invalidate_snapshot_cache()
            self.cached_all_items = ()
            self.cached_items_by_id = {}
            self._cached_session_progress = SessionProgress()
            return ()
        if token is not None and token == self.cached_token:
            return self.cached_all_items
        with self.connection() as database:
            items = tuple(read_items(database, session_directory=self.directory.parent))
            post_token = database_commit_token(self.database_path)
        self.cached_all_items = items
        self.cached_items_by_id = {
            item.exploration_id: item for item in items if item.exploration_id is not None
        }
        self.cached_catalog = None
        self.cached_catalog_landmarks = None
        self.cached_token = post_token if post_token == token else None
        return self.cached_all_items

    def fetch_item(self, database: sqlite3.Connection, exploration_id: str) -> ExplorationItem:
        """Decode one `ExplorationItem` inside `database`'s active transaction."""
        row = database.execute(
            "SELECT * FROM explorations WHERE exploration_id = ?",
            (exploration_id,),
        ).fetchone()
        if row is None:
            raise FileNotFoundError(f"Exploration {exploration_id!r} not found in {self.directory}")
        return item_from_row(row, session_directory=self.directory.parent)

    def resolve_validated_parent_entries(
        self,
        database: sqlite3.Connection,
        *,
        exploration_id: str,
        previous_parents: builtins.list[str],
        updated_parents: builtins.list[str],
        parent_entries: Mapping[str, str] | None,
    ) -> dict[str, tuple[ExplorationItem, str]]:
        """Validate changed `parent_exploration_ids` and resolve ancestor rows for `parent_entries`."""
        if updated_parents != previous_parents:
            validate_parent_links(database, exploration_id, updated_parents)
        resolved: dict[str, tuple[ExplorationItem, str]] = {}
        if parent_entries:
            ancestors = ancestor_ids_for_parents(database, updated_parents)
            for parent_id, entry in parent_entries.items():
                if parent_id not in ancestors:
                    raise ValueError(
                        f"Exploration {parent_id!r} is not an ancestor of {exploration_id!r}."
                    )
                resolved[parent_id] = (self.fetch_item(database, parent_id), entry)
        return resolved

    def _checkpoint_wal(
        self,
        database: sqlite3.Connection,
        *,
        prefer_truncate: bool,
    ) -> None:
        """Bound `-wal` growth via non-blocking `PASSIVE` or brief-timeout `TRUNCATE` checkpoints."""
        if not prefer_truncate:
            with suppress(sqlite3.OperationalError):
                database.execute("PRAGMA wal_checkpoint(PASSIVE)")
            return
        try:
            database.execute(f"PRAGMA busy_timeout = {_WAL_CHECKPOINT_BUSY_TIMEOUT_MS}")
            row = database.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            if row is not None and int(row[0]) != 0:
                database.execute("PRAGMA wal_checkpoint(PASSIVE)")
        except sqlite3.OperationalError:
            with suppress(sqlite3.OperationalError):
                database.execute("PRAGMA wal_checkpoint(PASSIVE)")
        finally:
            with suppress(sqlite3.OperationalError):
                database.execute(f"PRAGMA busy_timeout = {int(SQLITE_BUSY_TIMEOUT_SECONDS * 1000)}")

    def _record_lock_for(self, exploration_id: str) -> threading.Lock:
        """Return the per-node in-process lock serializing `record.md` writes outside SQLite."""
        with self._record_locks_guard:
            lock = self._record_locks.get(exploration_id)
            if lock is None:
                lock = threading.Lock()
                self._record_locks[exploration_id] = lock
            return lock

    def _sync_node_record_file(
        self,
        exploration_id: str,
        *,
        fallback_before: ExplorationItem | None = None,
        extra_entry: str | None = None,
        only_if_exists: bool = False,
        create_dir: bool = False,
    ) -> None:
        """Serialize `<id>/record.md` updates per node, re-reading the latest committed SQLite row."""
        directory = self.item_directory(exploration_id)
        with self._record_lock_for(exploration_id), suppress(OSError, FileNotFoundError):
            latest_item = self.get(exploration_id)
            if create_dir:
                directory.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, exist_ok=True)
            if not directory.is_dir():
                return
            with ExitStack() as fs_undo:
                sync_record_file(
                    directory,
                    fallback_before or latest_item,
                    latest_item,
                    fs_undo,
                    extra_entry=extra_entry,
                    only_if_exists=only_if_exists,
                )
                fs_undo.pop_all()

    def append_parent_followups(
        self,
        exploration_id: str,
        child_directory: Path,
        parents: Mapping[str, tuple[ExplorationItem, str]],
        undo: ExitStack | None = None,
    ) -> None:
        """Append attributed follow-up comparison notes onto ancestor `record.md` files under per-node locks."""
        _ = undo
        link = f"../{quote(child_directory.name)}/{EXPLORATION_RECORD_FILENAME}"
        for parent_id, (parent, entry) in parents.items():
            self._sync_node_record_file(
                parent_id,
                fallback_before=parent,
                extra_entry=f"### Follow-up from [exploration #{exploration_id}]({link})\n\n{entry}",
            )

    def initialize_schema(self) -> None:
        """Create SQLite tables, indexes, and missing `record.md` summaries on writable startup."""
        items_to_sync: builtins.list[tuple[str, ExplorationItem, Path]] = []
        with self.connection() as database:
            with suppress(sqlite3.OperationalError):
                database.execute("PRAGMA journal_mode=WAL")
            database.execute("BEGIN IMMEDIATE")
            try:
                database.execute(CREATE_EXPLORATIONS_TABLE_SQL)
                existing_cols = {
                    row["name"]
                    for row in database.execute("PRAGMA table_info(explorations)").fetchall()
                }
                for col_name, col_def in ADDITIVE_EXPLORATION_COLUMNS.items():
                    if col_name not in existing_cols:
                        database.execute(
                            f"ALTER TABLE explorations ADD COLUMN {col_name} {col_def}"
                        )
                validate_exploration_schema(database)
                database.execute(
                    """CREATE TABLE IF NOT EXISTS session_progress (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        active_explorers INTEGER,
                        explorer_quota NUMERIC,
                        experiment_blocker TEXT,
                        blocked_experiments TEXT NOT NULL DEFAULT '[]'
                    )"""
                )
                database.execute("INSERT OR IGNORE INTO session_progress (id) VALUES (1)")
                database.execute(CREATE_INVALIDATED_NODE_BACKUPS_TABLE_SQL)
                database.execute(
                    """CREATE INDEX IF NOT EXISTS numeric_exploration_ids ON explorations
                    (length(ltrim(exploration_id, '0')), ltrim(exploration_id, '0'))
                    WHERE exploration_id NOT GLOB '*[^0-9]*'"""
                )
                for row in database.execute("SELECT * FROM explorations"):
                    decoded_item = item_from_row(row, session_directory=self.directory.parent)
                    eid = str(row["exploration_id"])
                    item_dir = self.item_directory(eid)
                    items_to_sync.append((eid, decoded_item, item_dir))
                database.execute("COMMIT")
            except BaseException:
                if database.in_transaction:
                    with suppress(sqlite3.Error):
                        database.execute("ROLLBACK")
                raise

        # Sync record.md files strictly outside the SQLite write lock so disk I/O never stalls writers.
        for eid, decoded_item, item_dir in items_to_sync:
            rec_path = item_dir / EXPLORATION_RECORD_FILENAME
            if not rec_path.exists() or rec_path.stat().st_size == 0:
                with self._record_lock_for(eid), suppress(OSError):
                    item_dir.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, exist_ok=True)
                    write_private_text(rec_path, record_markdown(decoded_item))
            elif item_dir.is_dir():
                self._sync_node_record_file(
                    eid,
                    fallback_before=decoded_item,
                    only_if_exists=True,
                )


def _clean_single_line_text(raw: str) -> str:
    """Normalize optional free-form text into a single printable line safe for `SingleLineText`."""
    return re.sub(r"[\x00-\x1f\x7f-\x9f\u2028\u2029]+", " ", " ".join(raw.split())).strip()


def _stat_file_inode(path: Path) -> tuple[int, int] | None:
    """Return `(st_dev, st_ino)` for `path`, or `None` when absent."""
    try:
        stat_result = path.stat()
    except OSError:
        return None
    return (stat_result.st_dev, stat_result.st_ino)


def _database_file_identity(database_path: Path) -> _DatabaseFileIdentity:
    """Return `(db, -wal, -shm)` `(st_dev, st_ino)` identities without `mtime` or `size`."""
    return (
        _stat_file_inode(database_path),
        _stat_file_inode(database_path.with_name(f"{database_path.name}-wal")),
        _stat_file_inode(database_path.with_name(f"{database_path.name}-shm")),
    )
