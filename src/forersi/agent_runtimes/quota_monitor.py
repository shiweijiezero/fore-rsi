# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Live CLI quota probing with per-account sharded locks and `#47` active-burn jitter refresh.

Delegates all window math, caching, exhaustion overlays, and waterfall deadline ranking to public
APIs in `account_profiles.quota_ledger`; owns strictly the async CLI subprocess queries and
single-flight background probe scheduling.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import random
import re
import threading
from collections import OrderedDict
from collections.abc import Callable, Iterator, Sequence
from contextlib import suppress
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from time import monotonic, time
from typing import Any, BinaryIO
from weakref import WeakKeyDictionary

from loguru import logger

from forersi.agent_runtimes.account_profiles.profile_store import (
    SavedAccountProfile,
    account_key,
    account_profile_lock_path,
    active_account_profile_id,
    apply_harness_profile_environment,
    default_agy_installed_path,
    find_claude_cli,
    find_pi_cli,
    provision_profile_directory,
)
from forersi.agent_runtimes.account_profiles.quota_ledger import (
    CACHE_SECONDS,
    CODEX_SPARK_TIER_TOKENS,
    HEAVY_ACTIVE_BURN_REFRESH_SECONDS,
    HEAVY_ACTIVE_BURN_SEAT_THRESHOLD,
    AccountQuota,
    ProfileRunwayAssessment,
    QuotaReading,
    active_profile_weighted_loads,
    currency_pool_matches_model,
    depleted_quota_reset_timestamp,
    evaluate_profile_runway_slack,
    harness_model_matches_quota_key,
    has_depleted_model_bucket,
    is_profile_quota_healthy,
    peek_cached_account_quota,
    persist_quota_snapshot,
    quota_pool_matches_model,
    read_fresh_quota_snapshot,
    reconcile_profile_supported_models,
    should_probe_profile_quota,
)
from forersi.agent_runtimes.account_profiles.session_keys import is_offline_verification_sandbox
from forersi.agent_runtimes.ephemeral import run_headless_cli
from forersi.agent_runtimes.installation import find_installed_cli
from forersi.agent_runtimes.isolation import isolated_harness_cli_flags
from forersi.agent_runtimes.pi.quota import pi_balance_keys, query_pi_balances
from forersi.config import WorkflowConfig, user_state_dir
from forersi.sessions.location import owns_native_harness_storage
from forersi.utils.paths import (
    open_lock_file_handle,
    read_json_object,
    try_lock_file_nonblocking,
    unlock_file,
)
from forersi.workflow_runtimes.exploration_pool.task_state import normalize_budget_harness_key
from forersi.workflow_runtimes.subworkflows import resolve_root_owning_session_dir

__all__ = [
    "AccountQuota",
    "ProfileRunwayAssessment",
    "QuotaReading",
    "currency_pool_matches_model",
    "ensure_session_pool_quotas_fresh",
    "evaluate_profile_runway_slack",
    "has_depleted_model_bucket",
    "is_profile_quota_healthy",
    "peek_cached_account_quota",
    "query_depleted_profile_reset_at",
    "quota_pool_matches_model",
    "refresh_account",
    "schedule_session_pool_quota_probe",
]

QUERY_TIMEOUT = 25
DEPLETED_REUSE_SECONDS = 15.0
DEPLETED_REUSE_JITTER_RANGE: tuple[float, float] = (0.80, 1.30)
_FAILED_PROBE_BACKOFF_SECONDS = 30.0
_MAX_PROFILE_LOCK_ENTRIES = 256
_POOL_PROBE_CONCURRENCY = 2

_PROBE_COOLDOWN_LOCK = threading.Lock()
# Maps (harness, profile_id) -> (monotonic_deadline, is_failure_backoff)
_ON_DEMAND_PROBE_COOLDOWNS: OrderedDict[tuple[str, str], tuple[float, bool]] = OrderedDict()
# Caches `(resolved_path, mtime_ns) -> supports_usage_probe` for `claude --version`.
_CLAUDE_VERSION_CACHE: OrderedDict[tuple[str, int], bool] = OrderedDict()
_ON_DEMAND_PROFILE_LOCKS: WeakKeyDictionary[
    asyncio.AbstractEventLoop, OrderedDict[tuple[str, str], asyncio.Lock]
] = WeakKeyDictionary()
_POOL_PROBE_SEMAPHORES: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = (
    WeakKeyDictionary()
)
_BACKGROUND_PROBE_TASKS: WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[tuple[str, str, tuple[str, ...]], asyncio.Task[None]]
] = WeakKeyDictionary()
_BACKGROUND_PROBE_PENDING_MIN: WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[tuple[str, str, tuple[str, ...]], float]
] = WeakKeyDictionary()
_RUNNING_PROBE_TASKS: set[asyncio.Task[None]] = set()


def _get_pool_probe_semaphore() -> asyncio.Semaphore:
    loop = asyncio.get_running_loop()
    with _PROBE_COOLDOWN_LOCK:
        sem = _POOL_PROBE_SEMAPHORES.get(loop)
        if sem is None:
            sem = asyncio.Semaphore(_POOL_PROBE_CONCURRENCY)
            _POOL_PROBE_SEMAPHORES[loop] = sem
        return sem


def _discard_running_probe_task(task: asyncio.Task[None]) -> None:
    with _PROBE_COOLDOWN_LOCK:
        _RUNNING_PROBE_TASKS.discard(task)


def _record_probe_cooldown(
    lock_key: tuple[str, str],
    next_allowed_mono: float,
    *,
    is_failure: bool = False,
) -> None:
    with _PROBE_COOLDOWN_LOCK:
        _ON_DEMAND_PROBE_COOLDOWNS[lock_key] = (next_allowed_mono, is_failure)
        _ON_DEMAND_PROBE_COOLDOWNS.move_to_end(lock_key)
        while len(_ON_DEMAND_PROBE_COOLDOWNS) > _MAX_PROFILE_LOCK_ENTRIES:
            _ON_DEMAND_PROBE_COOLDOWNS.popitem(last=False)


def _probe_cooldown_active(lock_key: tuple[str, str], *, explicit_refresh: bool) -> bool:
    now_mono = monotonic()
    with _PROBE_COOLDOWN_LOCK:
        entry = _ON_DEMAND_PROBE_COOLDOWNS.get(lock_key)
    if entry is None:
        return False
    deadline_mono, is_failure = entry
    if now_mono >= deadline_mono:
        return False
    return is_failure or not explicit_refresh


def _get_on_demand_profile_lock(lock_key: tuple[str, str]) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    with _PROBE_COOLDOWN_LOCK:
        loop_locks = _ON_DEMAND_PROFILE_LOCKS.get(loop)
        if loop_locks is None:
            loop_locks = OrderedDict()
            _ON_DEMAND_PROFILE_LOCKS[loop] = loop_locks
    lock = loop_locks.get(lock_key)
    if lock is None:
        lock = asyncio.Lock()
        loop_locks[lock_key] = lock
    else:
        loop_locks.move_to_end(lock_key)
    if len(loop_locks) > _MAX_PROFILE_LOCK_ENTRIES:
        for candidate_key in list(loop_locks):
            if len(loop_locks) <= _MAX_PROFILE_LOCK_ENTRIES:
                break
            if candidate_key != lock_key and not loop_locks[candidate_key].locked():
                loop_locks.pop(candidate_key, None)
    return lock


async def refresh_account(
    directory: Path,
    harness: str,
    *,
    profile_id: str | None = None,
    root_session_directory: Path | None = None,
    requested: float = 0,
    target_model: str | None = None,
    on_checking: Callable[[], None] | None = None,
) -> AccountQuota | None:
    """Check one signed-in account on demand under a per-account sharded lock."""
    normalized = normalize_budget_harness_key(harness)
    effective_profile_id = (
        (profile_id.strip() or "default")
        if profile_id is not None
        else await asyncio.to_thread(active_account_profile_id, normalized)
    )
    if is_offline_verification_sandbox():
        return await asyncio.to_thread(
            peek_cached_account_quota,
            normalized,
            profile_id=effective_profile_id,
        )
    if not await asyncio.to_thread(_local_session, directory, root_session_directory):
        return None
    login_key, credentials = await asyncio.to_thread(_quota_login, normalized, effective_profile_id)
    if not login_key:
        return None
    if cached := await asyncio.to_thread(
        read_fresh_quota_snapshot,
        normalized,
        profile_id=effective_profile_id,
        expected_key=login_key,
        requested_at=requested,
    ):
        return cached
    lock_key = (normalized, effective_profile_id)
    if _probe_cooldown_active(lock_key, explicit_refresh=(requested > 0.0)):
        return await asyncio.to_thread(
            peek_cached_account_quota,
            normalized,
            profile_id=effective_profile_id,
        )
    if on_checking:
        on_checking()

    pre_wait_snapshot = await asyncio.to_thread(
        peek_cached_account_quota,
        normalized,
        profile_id=effective_profile_id,
    )
    pre_wait_checked = pre_wait_snapshot.checked if pre_wait_snapshot is not None else 0.0

    def _open_quota_lock() -> BinaryIO:
        lock_path = account_profile_lock_path(normalized, effective_profile_id, scope="quota_probe")
        lock_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        return open_lock_file_handle(lock_path)

    handle = await asyncio.to_thread(_open_quota_lock)
    locked = False
    try:
        waited = False
        async with asyncio.timeout(QUERY_TIMEOUT + 10):
            while not (locked := await asyncio.to_thread(try_lock_file_nonblocking, handle)):
                waited = True
                await asyncio.sleep(random.uniform(0.08, 0.18))
        if (
            waited
            and login_key
            != (await asyncio.to_thread(_quota_login, normalized, effective_profile_id))[0]
        ):
            return None
        if cached := await asyncio.to_thread(
            read_fresh_quota_snapshot,
            normalized,
            profile_id=effective_profile_id,
            expected_key=login_key,
            requested_at=requested,
        ):
            return cached
        # Coalesce cross-process waiters when the previous lock holder just completed a fresh
        # probe whose `checked_at=probe_started_at` slightly predates this waiter's `requested`.
        if waited:
            post_wait = await asyncio.to_thread(
                read_fresh_quota_snapshot,
                normalized,
                profile_id=effective_profile_id,
                expected_key=login_key,
                requested_at=0.0,
            )
            if (
                post_wait is not None
                and post_wait.checked > pre_wait_checked
                and post_wait.checked >= max(0.0, requested - QUERY_TIMEOUT)
            ):
                return post_wait
        query_failed = False
        probe_started_at = time()
        supported_models: list[str] = []
        try:
            if normalized == "pi":
                readings = [
                    QuotaReading(pool=label, remaining=amount, unit=unit)
                    for label, amount, unit in await query_pi_balances(credentials)
                ]
            else:
                readings, supported_models = await _query_account_windows_with_models(
                    normalized, profile_id=effective_profile_id
                )
        except Exception as error:
            logger.debug(
                "Quota query for {} failed ({}: {})",
                normalized,
                type(error).__name__,
                error,
            )
            query_failed = True
            readings = []
            supported_models = []
        if (
            login_key
            != (await asyncio.to_thread(_quota_login, normalized, effective_profile_id))[0]
        ):
            return None
        if not query_failed and supported_models:
            await asyncio.to_thread(
                reconcile_profile_supported_models,
                normalized,
                effective_profile_id,
                supported_models,
                target_models=(target_model,) if target_model else (),
                now=probe_started_at,
            )
        has_valid_readings = any(
            row.resets_at is None or row.resets_at > probe_started_at for row in readings
        )
        if query_failed or not has_valid_readings:
            existing_cached = await asyncio.to_thread(
                peek_cached_account_quota,
                normalized,
                profile_id=effective_profile_id,
            )
            if query_failed or (existing_cached is not None and existing_cached.readings):
                # Never overwrite a valid cached 5h/weekly snapshot with a failed or empty probe.
                _record_probe_cooldown(
                    lock_key,
                    monotonic() + _FAILED_PROBE_BACKOFF_SECONDS,
                    is_failure=True,
                )
                return existing_cached
        return await asyncio.to_thread(
            persist_quota_snapshot,
            normalized,
            profile_id=effective_profile_id,
            account_id_key=login_key,
            readings=readings,
            checked_at=probe_started_at,
        )
    finally:
        await asyncio.shield(asyncio.to_thread(_close_lock, handle, locked))


async def ensure_session_pool_quotas_fresh(
    session_directory: Path | None,
    harness_key: str,
    profiles: Sequence[SavedAccountProfile],
    *,
    model: str | None = None,
    only_profile_ids: Sequence[str] | None = None,
    min_checked_at: float = 0.0,
) -> None:
    """Refresh missing, newly-reset, or actively-burning quota snapshots with bounded concurrency (#47)."""
    normalized = normalize_budget_harness_key(harness_key)
    if (
        session_directory is None
        or normalized not in ("antigravity", "codex", "claude")
        or is_offline_verification_sandbox()
        or not profiles
    ):
        return
    target_filter = set(only_profile_ids) if only_profile_ids is not None else None
    active_profile_loads = await asyncio.to_thread(active_profile_weighted_loads, normalized)
    active_profile_ids = frozenset(active_profile_loads)
    probe_semaphore = _get_pool_probe_semaphore()

    async def _probe_single(profile: SavedAccountProfile, delay_index: int) -> None:
        if target_filter is not None and profile.profile_id not in target_filter:
            return
        now_initial = time()
        matching_exhausted = [
            reset_at
            for exhausted_key, reset_at in profile.exhausted_models
            if harness_model_matches_quota_key(
                normalized,
                model,
                exhausted_key,
                profile_id=profile.profile_id,
                profile_dir=profile.config_directory,
                is_default_profile=(profile.profile_id == "default"),
            )
        ]
        # Skip routine background probes only while every matching exhaustion has a known future
        # reset deadline; always probe on manual/explicit refreshes or once a reset has elapsed.
        if (
            min_checked_at <= 0.0
            and matching_exhausted
            and all(
                reset_at is not None and reset_at > now_initial for reset_at in matching_exhausted
            )
        ):
            return
        elapsed_resets = [
            reset_at
            for reset_at in matching_exhausted
            if reset_at is not None and reset_at <= now_initial
        ]
        effective_min_checked_at = max(min_checked_at, max(elapsed_resets, default=0.0))
        lock_key = (normalized, profile.profile_id)
        profile_lock = _get_on_demand_profile_lock(lock_key)
        async with profile_lock:
            now = time()
            needs_probe = await asyncio.to_thread(
                should_probe_profile_quota,
                normalized,
                profile,
                active_profile_ids=active_profile_ids,
                active_profile_loads=active_profile_loads,
                now=now,
                min_checked_at=effective_min_checked_at,
            )
            if not needs_probe:
                return
            if _probe_cooldown_active(lock_key, explicit_refresh=(effective_min_checked_at > 0.0)):
                return
            if delay_index > 0:
                await asyncio.sleep(min(6.0, delay_index * random.uniform(0.35, 0.75)))
            weighted_load = active_profile_loads.get(profile.profile_id, 0.0)
            cooldown_seconds = (
                HEAVY_ACTIVE_BURN_REFRESH_SECONDS * random.uniform(0.86, 1.14)
                if weighted_load >= HEAVY_ACTIVE_BURN_SEAT_THRESHOLD
                else CACHE_SECONDS * random.uniform(0.85, 1.25)
            )
            if effective_min_checked_at > 0.0:
                requested_at = effective_min_checked_at
            elif weighted_load >= HEAVY_ACTIVE_BURN_SEAT_THRESHOLD:
                requested_at = max(0.0, now - HEAVY_ACTIVE_BURN_REFRESH_SECONDS * 0.5)
            else:
                requested_at = 0.0
            async with probe_semaphore:
                result = await refresh_account(
                    session_directory,
                    normalized,
                    profile_id=profile.profile_id,
                    requested=requested_at,
                    target_model=model,
                )
            if result is not None and not _probe_cooldown_active(lock_key, explicit_refresh=True):
                _record_probe_cooldown(lock_key, monotonic() + cooldown_seconds, is_failure=False)

    results = await asyncio.gather(
        *(_probe_single(profile, index) for index, profile in enumerate(profiles)),
        return_exceptions=True,
    )
    for profile, outcome in zip(profiles, results, strict=True):
        if isinstance(outcome, asyncio.CancelledError):
            raise outcome
        if isinstance(outcome, Exception):
            logger.debug(
                "Session pool quota probe failed for {}:{} ({}); keeping sibling probes.",
                normalized,
                profile.profile_id,
                outcome,
            )


def schedule_session_pool_quota_probe(
    session_directory: Path | None,
    harness_key: str,
    profiles: Sequence[SavedAccountProfile],
    *,
    model: str | None = None,
    only_profile_ids: Sequence[str] | None = None,
    min_checked_at: float = 0.0,
) -> asyncio.Task[None] | None:
    """Schedule a non-blocking single-flight background quota refresh off the turn critical path."""
    normalized = normalize_budget_harness_key(harness_key)
    if (
        session_directory is None
        or normalized not in ("antigravity", "codex", "claude")
        or is_offline_verification_sandbox()
        or not profiles
    ):
        return None
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return None
    filter_tuple = tuple(sorted(set(only_profile_ids))) if only_profile_ids is not None else ()
    task_key = (normalized, str(session_directory), filter_tuple)
    with _PROBE_COOLDOWN_LOCK:
        loop_tasks = _BACKGROUND_PROBE_TASKS.get(loop)
        if loop_tasks is None:
            loop_tasks = {}
            _BACKGROUND_PROBE_TASKS[loop] = loop_tasks
        pending_mins = _BACKGROUND_PROBE_PENDING_MIN.get(loop)
        if pending_mins is None:
            pending_mins = {}
            _BACKGROUND_PROBE_PENDING_MIN[loop] = pending_mins
    if (existing := loop_tasks.get(task_key)) is not None and not existing.done():
        if min_checked_at > 0.0:
            pending_mins[task_key] = max(pending_mins.get(task_key, 0.0), min_checked_at)
        return existing
    profile_snapshot = tuple(profiles)

    async def _runner() -> None:
        current_min = min_checked_at
        try:
            while True:
                await ensure_session_pool_quotas_fresh(
                    session_directory,
                    normalized,
                    profile_snapshot,
                    model=model,
                    only_profile_ids=filter_tuple if only_profile_ids is not None else None,
                    min_checked_at=current_min,
                )
                follow_up = pending_mins.pop(task_key, 0.0)
                if follow_up <= current_min or follow_up <= 0.0:
                    break
                current_min = follow_up
        except Exception as error:
            logger.debug(
                "Background quota probe for {} skipped ({}: {})",
                normalized,
                type(error).__name__,
                error,
            )

    task = loop.create_task(_runner())

    def _on_probe_done(done_task: asyncio.Task[None]) -> None:
        _discard_running_probe_task(done_task)
        with _PROBE_COOLDOWN_LOCK:
            pending_mins.pop(task_key, None)
            if loop_tasks.get(task_key) is done_task:
                loop_tasks.pop(task_key, None)

    with _PROBE_COOLDOWN_LOCK:
        _RUNNING_PROBE_TASKS.add(task)
        loop_tasks[task_key] = task
    task.add_done_callback(_on_probe_done)
    return task


async def query_depleted_profile_reset_at(
    directory: Path, harness: str, profile_id: str, *, model: str | None = None
) -> float | None:
    """Query `quota_monitor` live for `(harness, profile_id)` at most once, avoiding 50s double-taps."""
    normalized = normalize_budget_harness_key(harness)
    now = time()
    pre_cached = await asyncio.to_thread(
        peek_cached_account_quota, normalized, profile_id=profile_id, now=now
    )
    pre_checked = pre_cached.checked if pre_cached is not None else 0.0
    reuse = DEPLETED_REUSE_SECONDS * random.uniform(*DEPLETED_REUSE_JITTER_RANGE)
    quota = await refresh_account(
        directory, normalized, profile_id=profile_id, requested=max(0.0, now - reuse)
    )
    reset_at = depleted_quota_reset_timestamp(quota, model=model, now=now, harness=normalized)
    # Only retry once when the first call returned a pre-existing stale cache hit (never after a
    # live probe just completed or failed into backoff).
    lock_key = (normalized, profile_id or "default")
    served_from_preexisting_cache = (
        quota is not None
        and pre_checked > 0.0
        and quota.checked == pre_checked
        and quota.checked < now
    )
    if (
        reset_at is None
        and served_from_preexisting_cache
        and not _probe_cooldown_active(lock_key, explicit_refresh=True)
    ):
        quota = await refresh_account(directory, normalized, profile_id=profile_id, requested=now)
        reset_at = depleted_quota_reset_timestamp(quota, model=model, now=now, harness=normalized)
    return reset_at


def parse_account_windows(harness: str, payload: dict[str, Any]) -> list[QuotaReading]:
    """Normalize native CLI quota JSON into `QuotaReading` rows without guessing missing windows."""
    windows: list[QuotaReading] = []

    def rows(value: object) -> Iterator[dict[str, Any]]:
        if isinstance(value, list):
            yield from (row for row in value if isinstance(row, dict))

    def record(pool: object, minutes: object, value: object, reset: object) -> None:
        is_fraction = harness == "antigravity"
        if (
            not isinstance(pool, str)
            or type(minutes) is not int
            or minutes <= 0
            or isinstance(value, bool)
            or not isinstance(value, float | int)
            or not math.isfinite(value)
            or value < 0
            or (is_fraction and value > 1)
        ):
            return
        with suppress(ValueError):
            windows.append(
                QuotaReading(
                    pool=pool,
                    minutes=minutes,
                    remaining=value * 100 if is_fraction else max(0, 100 - value),
                    resets_at=_reset_timestamp(reset),
                )
            )

    if harness == "codex":
        pools = payload.get("rateLimitsByLimitId")
        pools = pools if isinstance(pools, dict) and pools else {"codex": payload.get("rateLimits")}
        for limit_key, pool in pools.items():
            if isinstance(pool, dict):
                raw_id = str(pool.get("limitId") or limit_key or "codex").strip()
                raw_name = str(pool.get("limitName") or "").strip()
                is_spark = bool(
                    set(re.findall(r"[a-z0-9]+", f"{raw_id} {raw_name}".lower()))
                    & CODEX_SPARK_TIER_TOKENS
                )
                pool_id = "codex-spark" if is_spark else raw_id
                for window_name in ("primary", "secondary"):
                    if isinstance(window := pool.get(window_name), dict):
                        record(
                            pool_id,
                            window.get("windowDurationMins"),
                            window.get("usedPercent"),
                            window.get("resetsAt"),
                        )
    elif harness == "antigravity" and payload.get("status") == "SUCCESS":
        command = payload.get("command")
        data = command.get("data") if isinstance(command, dict) else None
        for group in rows(data.get("groups") if isinstance(data, dict) else None):
            for bucket in rows(group.get("buckets")):
                record(
                    bucket.get("id"),
                    {"weekly": 10080, "5h": 300, "daily": 1440}.get(str(bucket.get("window"))),
                    bucket.get("remaining_fraction"),
                    bucket.get("reset_time"),
                )
    elif harness == "claude":
        report = payload.get("usage_report")
        rates = report.get("rate_limits") if isinstance(report, dict) else None
        for row in rows(rates.get("limits") if isinstance(rates, dict) else None):
            kind = str(row.get("kind"))
            minutes = {"session": 300, "weekly_all": 10080, "weekly_scoped": 10080}.get(kind)
            pool_id = "claude"
            if kind == "weekly_scoped":
                if not isinstance(scope := row.get("scope"), dict):
                    continue
                labels = [
                    str(part["display_name"])
                    for part in (scope.get("model"), scope.get("surface"))
                    if isinstance(part, dict) and part.get("display_name")
                ]
                pool_id = re.sub(r"[^A-Za-z0-9_.-]+", "-", "-".join(labels)).strip("-")
            record(pool_id, minutes, row.get("percent"), row.get("resets_at"))
    return windows


# -------------------------------------------------------------------------
# Internal CLI subprocess execution & locking helpers
# -------------------------------------------------------------------------


def _close_lock(handle: BinaryIO, locked: bool) -> None:
    try:
        if locked:
            unlock_file(handle)
    finally:
        handle.close()


def _quota_login(harness: str, profile_id: str | None = None) -> tuple[str, dict[str, str]]:
    if harness != "pi":
        return account_key(harness, profile_id=profile_id), {}
    if find_pi_cli() is None:
        return "", {}
    keys = pi_balance_keys(profile_id=profile_id)
    return (sha256(json.dumps(keys, sort_keys=True).encode()).hexdigest() if keys else ""), keys


def _local_session(directory: Path, root_session_directory: Path | None = None) -> bool:
    directory = directory.resolve()
    root = resolve_root_owning_session_dir(root_session_directory or directory)
    record = (
        read_json_object(
            root / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
        )
        or {}
    )
    if record.get("state") not in ("running", "stopped", "completed", "failed", "interrupted"):
        return False
    mirrors = (user_state_dir() / "remote_sessions").resolve()
    return all(
        not candidate.is_relative_to(mirrors) and owns_native_harness_storage(candidate)
        for candidate in {root, directory}
    )


def _extract_supported_models_from_payload(harness: str, payload: dict[str, Any]) -> list[str]:
    """Extract non-empty explicit model slugs from a successful (`rc == 0`) CLI quota payload."""
    found: list[str] = []
    seen: set[str] = set()

    def _add(candidate: object) -> None:
        if not isinstance(candidate, str):
            return
        cleaned = candidate.strip()
        if not cleaned or cleaned in seen:
            return
        # Require at least one dash/dot or known model prefix so generic window labels like "5h"
        # or "weekly" are never mistaken for model slugs.
        low = cleaned.lower()
        if any(
            low.startswith(prefix)
            for prefix in (
                "gemini",
                "claude",
                "gpt",
                "o1",
                "o3",
                "o4",
                "codex",
                "deepseek",
                "kimi",
                "qwen",
            )
        ):
            seen.add(cleaned)
            found.append(cleaned)

    if harness == "antigravity" and payload.get("status") == "SUCCESS":
        command = payload.get("command")
        data = command.get("data") if isinstance(command, dict) else None
        if isinstance(data, dict):
            raw_models = data.get("models")
            if isinstance(raw_models, list):
                for item in raw_models:
                    if isinstance(item, str):
                        _add(item)
                    elif isinstance(item, dict):
                        _add(item.get("id") or item.get("model") or item.get("slug"))
            raw_groups = data.get("groups")
            if isinstance(raw_groups, list):
                for group in raw_groups:
                    if not isinstance(group, dict):
                        continue
                    group_models = group.get("models")
                    if isinstance(group_models, list):
                        for item in group_models:
                            if isinstance(item, str):
                                _add(item)
                            elif isinstance(item, dict):
                                _add(item.get("id") or item.get("model") or item.get("slug"))
    elif harness == "codex":
        raw_models = payload.get("models") or payload.get("supportedModels")
        if isinstance(raw_models, list):
            for item in raw_models:
                if isinstance(item, str):
                    _add(item)
                elif isinstance(item, dict):
                    _add(item.get("id") or item.get("slug") or item.get("model"))
    elif harness == "claude":
        report = payload.get("usage_report")
        if isinstance(report, dict):
            raw_models = report.get("models") or report.get("supported_models")
            if isinstance(raw_models, list):
                for item in raw_models:
                    if isinstance(item, str):
                        _add(item)
                    elif isinstance(item, dict):
                        _add(item.get("id") or item.get("slug") or item.get("model"))
    return found


async def _query_account_windows(
    harness: str, *, profile_id: str | None = None
) -> list[QuotaReading]:
    windows, _ = await _query_account_windows_with_models(harness, profile_id=profile_id)
    return windows


async def _query_account_windows_with_models(
    harness: str, *, profile_id: str | None = None
) -> tuple[list[QuotaReading], list[str]]:
    if harness == "codex":
        from forersi.agent_runtimes.codex.app_server import CodexAppServer
        from forersi.agent_runtimes.codex.runtime import CodexAgentRuntime

        if (executable := await asyncio.to_thread(CodexAgentRuntime.find_executable)) is None:
            raise RuntimeError("Codex CLI executable not found for quota probe.")
        codex_home = await asyncio.to_thread(provision_profile_directory, "codex", profile_id)
        server = CodexAppServer()
        try:
            async with asyncio.timeout(QUERY_TIMEOUT):
                await server.start(
                    executable,
                    [],
                    codex_home=str(codex_home),
                    isolation_mode="quota_probe",
                )
                payload = await server.request("account/rateLimits/read", {})
                if not isinstance(payload, dict):
                    raise RuntimeError("Codex quota query returned invalid payload.")
                windows = parse_account_windows(harness, payload)
                if not windows:
                    raise RuntimeError("Codex quota query returned empty rate-limit payload.")
                return windows, _extract_supported_models_from_payload(harness, payload)
        finally:
            await server.close()
    if harness == "antigravity":
        executable = await asyncio.to_thread(
            find_installed_cli, "agy", default_agy_installed_path()
        )
        args: tuple[str, ...] = ("usage", "--json")
    elif harness == "claude":
        if not await asyncio.to_thread(account_key, "claude", profile_id=profile_id):
            return [], []
        executable = await asyncio.to_thread(find_claude_cli)
        args = (
            "-p",
            "/usage",
            "--output-format",
            "stream-json",
            "--verbose",
            "--no-session-persistence",
            "--tools",
            "",
            *isolated_harness_cli_flags("claude"),
        )
    else:
        return [], []
    if executable is None:
        raise RuntimeError(f"{harness} CLI executable not found for quota probe.")
    env = await asyncio.to_thread(
        apply_harness_profile_environment,
        harness,
        os.environ,
        profile_id=profile_id,
        isolation_mode="quota_probe",
    )
    home = Path.home()
    if harness == "claude" and not await _claude_cli_supports_usage_probe(
        executable, cwd=home, env=env
    ):
        return [], []
    stdout, _, exit_code, timed_out = await run_headless_cli(
        [str(executable), *args],
        cwd=home,
        stdin_text=None,
        env=env,
        timeout_seconds=QUERY_TIMEOUT,
    )
    if timed_out:
        raise TimeoutError(f"Timed out querying {harness} quota windows.")
    if exit_code:
        raise RuntimeError(f"{harness} quota query exited with code {exit_code}.")
    saw_valid_envelope = False
    supported_models: list[str] = []
    for line in stdout.splitlines() if harness == "claude" else [stdout]:
        with suppress(ValueError, RecursionError):
            if isinstance(payload := json.loads(line), dict):
                if (harness == "antigravity" and payload.get("status") == "SUCCESS") or (
                    harness == "claude" and isinstance(payload.get("usage_report"), dict)
                ):
                    saw_valid_envelope = True
                    extracted = _extract_supported_models_from_payload(harness, payload)
                    if extracted:
                        supported_models = extracted
                if windows := parse_account_windows(harness, payload):
                    return windows, supported_models
    if not saw_valid_envelope:
        raise RuntimeError(f"{harness} quota query returned unparseable or unsuccessful output.")
    return [], supported_models


def _reset_timestamp(value: object) -> int | None:
    with suppress(ValueError, OSError, OverflowError):
        if type(value) is int and value > 0:
            datetime.fromtimestamp(value)
            return value
        if isinstance(value, str) and (stamp := datetime.fromisoformat(value)).tzinfo is not None:
            return int(stamp.timestamp())
    return None


async def _claude_cli_supports_usage_probe(
    executable: Path,
    *,
    cwd: Path,
    env: dict[str, str],
) -> bool:
    """Cache `claude --version >= 2.1.273` by `(resolved_path, mtime_ns)` across probes."""
    cache_key: tuple[str, int] | None = None
    with suppress(OSError):
        resolved = executable.resolve()
        cache_key = (str(resolved), resolved.stat().st_mtime_ns)
    if cache_key is not None:
        with _PROBE_COOLDOWN_LOCK:
            if (cached := _CLAUDE_VERSION_CACHE.get(cache_key)) is not None:
                _CLAUDE_VERSION_CACHE.move_to_end(cache_key)
                return cached
    version_text, _, exit_code, timed_out = await run_headless_cli(
        [str(executable), "--version"],
        cwd=cwd,
        stdin_text=None,
        env=env,
        timeout_seconds=10,
    )
    if timed_out:
        raise TimeoutError("Timed out checking Claude CLI version for quota probe.")
    if exit_code:
        raise RuntimeError(f"Claude CLI --version exited with code {exit_code}.")
    version_match = re.match(r"v?(\d+)\.(\d+)\.(\d+)\b", version_text.strip())
    supported = bool(version_match and tuple(map(int, version_match.groups())) >= (2, 1, 273))
    if cache_key is not None:
        with _PROBE_COOLDOWN_LOCK:
            _CLAUDE_VERSION_CACHE[cache_key] = supported
            _CLAUDE_VERSION_CACHE.move_to_end(cache_key)
            while len(_CLAUDE_VERSION_CACHE) > 32:
                _CLAUDE_VERSION_CACHE.popitem(last=False)
    return supported
