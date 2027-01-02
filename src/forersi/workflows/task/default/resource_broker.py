# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Zero-LLM-wait host `ResourceBroker`, hardware catalog schemas, and Cookie+UID cleanup.

Pure data-plane owner for `<session>/runtime/resources/`:
  - Validates and persists `catalog.json` and `leases.json`.
  - Runs `ResourceManager`'s `<1s` live hardware probe script at `$0` LLM cost before every grant
    (physical hardware reality ALWAYS overrides the internal lease table, respecting external
    labmates; broken/invalid probe output fails safe rather than silently granting unprobed units).
  - Grants free units immediately with an OS-inherited `FORERSI_RESOURCE_LEASE` cookie and optional
    Linux `oom_score_adj=+500` prefix hint; blocks contended `wait=True` requests at `$0` LLM cost
    until granted, freed, catalog-updated, or timed out.
  - Reaps ONLY verified self-owned UID + cookie processes (`FORERSI_RESOURCE_LEASE` on lease
    release/reclaim; `FORERSI_SEAT_COOKIE` strictly after an agent runtime is closed/retired or on
    explicit session stop/delete), never touching shared warm daemons or external labmate processes.
"""

from __future__ import annotations

import asyncio
import getpass
import hashlib
import json
import os
import shlex
import shutil
import sys
import threading
import time
from collections.abc import Callable, Coroutine, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

import psutil
from loguru import logger
from pydantic import BaseModel, ConfigDict, Field

from forersi.config import WorkflowConfig, user_state_dir
from forersi.utils.paths import exclusive_file_lock, write_private_text
from forersi.utils.process import (
    BACKGROUND_PROCESS_FLAGS,
    process_create_time,
    terminate_process_tree,
)

__all__ = [
    "CATALOG_FILENAME",
    "LEASES_FILENAME",
    "RESOURCES_DIR_NAME",
    "ResourceBroker",
    "ResourceCatalog",
    "ResourceLease",
    "ResourceUnitSpec",
    "cleanup_resource_managers_on_stop",
    "clear_resource_cleanup_marker",
    "grant_resource_cleanup_trust",
    "has_resource_cleanup_trust",
    "reap_cookie_processes",
    "reap_session_seat_cookies",
    "revoke_resource_cleanup_trust",
]

RESOURCES_DIR_NAME = "resources"
CATALOG_FILENAME = "catalog.json"
LEASES_FILENAME = "leases.json"
_CLEANUP_DONE_MARKER_NAME = ".cleanup_done"
_CLEANUP_GRANTS_DIR_NAME = "resource-cleanup-grants"
_CLEANUP_TIMEOUT_SECONDS = 30.0
_DEFAULT_PROBE_TIMEOUT_SECONDS = 5.0
_REPROBE_INTERVAL_SECONDS = 5.0


class ResourceUnitSpec(BaseModel):
    """One allocatable compute unit or shared service endpoint published by `ResourceManager`."""

    model_config = ConfigDict(extra="ignore")

    unit_id: str = Field(
        min_length=1, description="Stable unique unit identifier (e.g. `gpu-0`, `vllm-shared`)."
    )
    kind: str = Field(
        default="compute", description="Unit category (e.g. `gpu`, `cpu`, `daemon`, `cluster`)."
    )
    description: str = Field(default="", description="Short hardware/service topology summary.")
    endpoint: str = Field(default="", description="Optional URL, socket, or SSH host endpoint.")
    env: dict[str, str] = Field(
        default_factory=dict,
        description="Environment variables bound when leasing this unit (e.g. `CUDA_VISIBLE_DEVICES`).",
    )
    recommended_commands: list[str] = Field(
        default_factory=list,
        description="Recommended invocation or smoke-check commands for Explorers.",
    )
    caveats: list[str] = Field(
        default_factory=list,
        description="Important hardware, driver, memory, or concurrency caveats.",
    )
    shareable: bool = Field(
        default=False,
        description="Whether multiple concurrent leases may share this unit up to `max_concurrent`.",
    )
    max_concurrent: int = Field(
        default=1,
        ge=1,
        description="Maximum simultaneous active leases on this unit.",
    )


class ResourceCatalog(BaseModel):
    """Persisted `<session>/runtime/resources/catalog.json` owned by `ResourceManager`."""

    model_config = ConfigDict(extra="ignore")

    units: list[ResourceUnitSpec] = Field(default_factory=list)
    probe_script: str = Field(
        default="",
        description="Path inside `<session>` to a `<1s` executable live hardware probe returning JSON.",
    )
    probe_timeout_seconds: float = Field(default=_DEFAULT_PROBE_TIMEOUT_SECONDS, ge=0.5, le=15.0)
    cleanup_script: str = Field(
        default="",
        description="Optional path inside `<session>` to a stop-only cleanup script for RM warm daemons.",
    )
    warm_daemons: list[str] = Field(
        default_factory=list,
        description="Descriptions/endpoints of persistent shared warm daemons managed by ResourceManager.",
    )
    recommended_commands: list[str] = Field(default_factory=list)
    caveats: list[str] = Field(default_factory=list)
    updated_at: str = ""
    published_by: str = ""


class ResourceLease(BaseModel):
    """One active or completed resource lease issued by `ResourceBroker`."""

    model_config = ConfigDict(extra="ignore")

    lease_id: str
    unit_id: str
    holder_seat: str
    exploration_id: str | None = None
    cookie: str
    granted_at: float
    granted_at_iso: str
    expires_at: float | None = None
    purpose: str = ""
    status: Literal["active", "released", "reclaimed"] = "active"


@dataclass(slots=True)
class _PendingRequest:
    request_id: str
    requester_seat: str
    exploration_id: str | None
    need: str
    purpose: str
    requested_at_iso: str
    event: asyncio.Event = field(default_factory=asyncio.Event)
    resolution: dict[str, object] | None = None
    note: str = ""


class ResourceBroker:
    """Zero-LLM-wait host resource broker backed by live `<1s` probes and Cookie+UID cleanup."""

    def __init__(
        self,
        session_directory: Path,
        *,
        on_event_wake: Callable[[str], None] | None = None,
    ) -> None:
        self.session_directory = session_directory.resolve()
        self.resources_dir = (
            self.session_directory / WorkflowConfig.RUNTIME_DIR_NAME / RESOURCES_DIR_NAME
        ).resolve()
        self.catalog_path = self.resources_dir / CATALOG_FILENAME
        self.leases_path = self.resources_dir / LEASES_FILENAME
        self._on_event_wake = on_event_wake
        self._lock = threading.RLock()
        self._async_lock: asyncio.Lock | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._catalog: ResourceCatalog = self._load_catalog_from_disk()
        self._leases: dict[str, ResourceLease] = self._load_leases_from_disk()
        self._pending: dict[str, _PendingRequest] = {}
        self._last_probe_snapshot: dict[str, dict[str, object]] = {}
        self._last_probe_at: str = ""
        self._last_probe_error: str = ""

    def _capture_loop(self) -> None:
        with suppress(RuntimeError):
            self._loop = asyncio.get_running_loop()

    def _get_async_lock(self) -> asyncio.Lock:
        self._capture_loop()
        if self._async_lock is None:
            self._async_lock = asyncio.Lock()
        return self._async_lock

    def _wake_pending_events(self, events: Sequence[asyncio.Event]) -> None:
        if not events:
            return
        loop = self._loop
        if loop is not None and loop.is_running():
            running_here = False
            with suppress(RuntimeError):
                running_here = asyncio.get_running_loop() is loop
            if running_here:
                for ev in events:
                    ev.set()
            else:
                for ev in events:
                    loop.call_soon_threadsafe(ev.set)
            return
        for ev in events:
            ev.set()

    def _load_catalog_from_disk(self) -> ResourceCatalog:
        if not self.catalog_path.is_file():
            return ResourceCatalog()
        with suppress(OSError, ValueError):
            return ResourceCatalog.model_validate_json(
                self.catalog_path.read_text(encoding="utf-8")
            )
        return ResourceCatalog()

    def _load_leases_from_disk(self) -> dict[str, ResourceLease]:
        if not self.leases_path.is_file():
            return {}
        with suppress(OSError, ValueError):
            raw = json.loads(self.leases_path.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                out: dict[str, ResourceLease] = {}
                for row in raw:
                    lease = ResourceLease.model_validate(row)
                    if lease.status == "active":
                        out[lease.lease_id] = lease
                return out
        return {}

    def _persist_leases_locked(self) -> None:
        self.resources_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
        payload = [
            lease.model_dump(mode="json")
            for lease in self._leases.values()
            if lease.status == "active"
        ]
        with exclusive_file_lock(self.leases_path.with_suffix(".lock")):
            write_private_text(
                self.leases_path,
                json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
            )

    def _validate_session_script_path(self, raw_path: str, *, field_name: str) -> str:
        cleaned = raw_path.strip()
        if not cleaned:
            return ""
        cand = Path(cleaned).expanduser()
        resolved = (
            cand.resolve() if cand.is_absolute() else (self.session_directory / cand).resolve()
        )
        if not resolved.is_relative_to(self.session_directory):
            raise ValueError(
                f"`{field_name}` ({raw_path!r}) must stay inside session directory `{self.session_directory}`."
            )
        if not resolved.is_file():
            raise ValueError(f"`{field_name}` does not exist on disk at `{resolved}`.")
        return str(resolved)

    def publish_catalog(
        self,
        *,
        units: Sequence[ResourceUnitSpec | Mapping[str, object]],
        probe_script: str = "",
        probe_timeout_seconds: float = _DEFAULT_PROBE_TIMEOUT_SECONDS,
        cleanup_script: str = "",
        warm_daemons: Sequence[str] = (),
        recommended_commands: Sequence[str] = (),
        caveats: Sequence[str] = (),
        published_by: str = "",
    ) -> ResourceCatalog:
        """Validate, atomically persist `catalog.json`, and immediately wake waiting requesters."""
        validated_units = [
            u if isinstance(u, ResourceUnitSpec) else ResourceUnitSpec.model_validate(u)
            for u in units
        ]
        seen_ids: set[str] = set()
        for unit in validated_units:
            if unit.unit_id in seen_ids:
                raise ValueError(f"Duplicate `unit_id` in resource catalog: `{unit.unit_id}`.")
            seen_ids.add(unit.unit_id)
        resolved_probe = self._validate_session_script_path(probe_script, field_name="probe_script")
        resolved_cleanup = self._validate_session_script_path(
            cleanup_script, field_name="cleanup_script"
        )
        catalog = ResourceCatalog(
            units=validated_units,
            probe_script=resolved_probe,
            probe_timeout_seconds=max(0.5, min(15.0, float(probe_timeout_seconds))),
            cleanup_script=resolved_cleanup,
            warm_daemons=[str(w).strip() for w in warm_daemons if str(w).strip()],
            recommended_commands=[str(c).strip() for c in recommended_commands if str(c).strip()],
            caveats=[str(c).strip() for c in caveats if str(c).strip()],
            updated_at=datetime.now(UTC).isoformat(timespec="seconds"),
            published_by=published_by.strip(),
        )
        self.resources_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
        with self._lock:
            self._catalog = catalog
            self._last_probe_error = ""
            with exclusive_file_lock(self.catalog_path.with_suffix(".lock")):
                write_private_text(
                    self.catalog_path,
                    catalog.model_dump_json(indent=2) + "\n",
                )
            pending_events = [req.event for req in self._pending.values()]
        self._wake_pending_events(pending_events)
        return catalog

    @property
    def catalog(self) -> ResourceCatalog:
        with self._lock:
            return self._catalog

    def active_leases(self) -> list[ResourceLease]:
        now = time.time()
        with self._lock:
            active: list[ResourceLease] = []
            expired_ids: list[str] = []
            for lid, lease in self._leases.items():
                if lease.status != "active":
                    continue
                if lease.expires_at is not None and now >= lease.expires_at:
                    expired_ids.append(lid)
                else:
                    active.append(lease)
            for lid in expired_ids:
                self._leases.pop(lid, None)
            if expired_ids:
                with suppress(OSError):
                    self._persist_leases_locked()
            return active

    def active_lease_count(self) -> int:
        return len(self.active_leases())

    def pending_requests_snapshot(self) -> list[dict[str, object]]:
        with self._lock:
            return [
                {
                    "request_id": req.request_id,
                    "requester_seat": req.requester_seat,
                    "exploration_id": req.exploration_id,
                    "need": req.need,
                    "purpose": req.purpose,
                    "requested_at": req.requested_at_iso,
                    "note": req.note,
                }
                for req in self._pending.values()
            ]

    async def run_live_probe(self) -> tuple[dict[str, dict[str, object]], str]:
        """Execute `ResourceManager`'s `<1s` probe script at `$0` and return `(snapshot, error)`."""
        with self._lock:
            script_str = self._catalog.probe_script
            timeout_s = self._catalog.probe_timeout_seconds
        if not script_str:
            with self._lock:
                self._last_probe_error = ""
            return {}, ""
        script_path = Path(script_str)
        if not script_path.is_file():
            err = f"probe script missing: {script_path}"
            with self._lock:
                self._last_probe_error = err
            return {}, err

        argv = _resolve_script_argv(script_path)
        if argv is None:
            err = f"no executable interpreter for probe script: {script_path}"
            with self._lock:
                self._last_probe_error = err
            return {}, err

        env = {
            **os.environ,
            "PYTHONUTF8": "1",
            "SESSION_DIR": str(self.session_directory),
        }
        try:
            proc = await asyncio.create_subprocess_exec(
                *argv,
                cwd=str(
                    self.resources_dir if self.resources_dir.is_dir() else self.session_directory
                ),
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
                start_new_session=(sys.platform != "win32"),
                creationflags=BACKGROUND_PROCESS_FLAGS,
            )
            try:
                async with asyncio.timeout(timeout_s):
                    raw_out, raw_err = await proc.communicate()
            except TimeoutError:
                await terminate_process_tree(proc, timeout=1.0)
                err = f"probe timed out after {timeout_s:.1f}s"
                with self._lock:
                    self._last_probe_error = err
                return {}, err
            finally:
                if proc.returncode is None:
                    await terminate_process_tree(proc, timeout=1.0)
        except OSError as exc:
            err = f"probe launch error: {exc}"
            with self._lock:
                self._last_probe_error = err
            return {}, err

        stdout_text = raw_out.decode("utf-8", errors="replace").strip()
        stderr_text = raw_err.decode("utf-8", errors="replace").strip()
        if proc.returncode != 0:
            err = f"probe exited {proc.returncode}: {(stderr_text or stdout_text)[:200]}"
            with self._lock:
                self._last_probe_error = err
            return {}, err

        parsed, parse_err = _parse_probe_json_output(stdout_text)
        if parse_err:
            with self._lock:
                self._last_probe_error = parse_err
            return {}, parse_err

        with self._lock:
            self._last_probe_snapshot = parsed
            self._last_probe_at = datetime.now(UTC).isoformat(timespec="seconds")
            self._last_probe_error = ""
        return parsed, ""

    def _active_counts_by_unit_locked(self) -> dict[str, int]:
        now = time.time()
        counts: dict[str, int] = {}
        for lease in self._leases.values():
            if lease.status != "active":
                continue
            if lease.expires_at is not None and now >= lease.expires_at:
                continue
            counts[lease.unit_id] = counts.get(lease.unit_id, 0) + 1
        return counts

    def _unit_matches_need(self, unit: ResourceUnitSpec, need: str) -> bool:
        cleaned = need.strip().lower()
        if not cleaned or cleaned in ("any", "default", "*"):
            return True
        if unit.unit_id.lower() == cleaned or unit.kind.lower() == cleaned:
            return True
        return cleaned in unit.unit_id.lower() or cleaned in unit.description.lower()

    def _unit_has_capacity_locked(self, unit: ResourceUnitSpec) -> bool:
        held = self._active_counts_by_unit_locked().get(unit.unit_id, 0)
        limit = unit.max_concurrent if unit.shareable else 1
        return held < limit

    def _find_free_unit_locked(
        self,
        need: str,
        probe_snapshot: Mapping[str, Mapping[str, object]],
        *,
        probe_error: str = "",
    ) -> ResourceUnitSpec | None:
        # Fail safe: if a probe script is configured and errored, do not blindly grant unprobed units.
        if self._catalog.probe_script and probe_error:
            return None
        active_by_unit = self._active_counts_by_unit_locked()
        for unit in self._catalog.units:
            if not self._unit_matches_need(unit, need):
                continue
            # Physical hardware reality ALWAYS overrides internal lease table.
            if unit.unit_id in probe_snapshot:
                unit_probe = probe_snapshot[unit.unit_id]
                if unit_probe.get("free") is False:
                    continue
            held = active_by_unit.get(unit.unit_id, 0)
            limit = unit.max_concurrent if unit.shareable else 1
            if held < limit:
                return unit
        return None

    def _issue_lease_locked(
        self,
        *,
        unit: ResourceUnitSpec,
        holder_seat: str,
        exploration_id: str | None,
        purpose: str,
        probe_snapshot: Mapping[str, Mapping[str, object]],
    ) -> dict[str, object]:
        lease_id = f"lease-{uuid4().hex[:8]}"
        cookie = f"{self.session_directory.name}:{unit.unit_id}:{uuid4().hex[:12]}"
        now = time.time()
        now_iso = datetime.now(UTC).isoformat(timespec="seconds")
        lease = ResourceLease(
            lease_id=lease_id,
            unit_id=unit.unit_id,
            holder_seat=holder_seat,
            exploration_id=exploration_id,
            cookie=cookie,
            granted_at=now,
            granted_at_iso=now_iso,
            purpose=purpose.strip(),
            status="active",
        )
        self._leases[lease_id] = lease
        with suppress(OSError):
            self._persist_leases_locked()
        return _format_grant_payload(
            lease,
            unit=unit,
            catalog=self._catalog,
            probe_snapshot=probe_snapshot.get(unit.unit_id),
        )

    async def request_resource(
        self,
        *,
        seat_name: str,
        exploration_id: str | None,
        need: str = "any",
        purpose: str = "",
        wait: bool = True,
        timeout_seconds: float = 300.0,
        stop_waiter: Callable[[], Coroutine[Any, Any, object]] | None = None,
    ) -> dict[str, object]:
        """Fast-path `<1s / $0` grant when physically free, or `$0` wait + RM wakeup when contended."""
        effective_timeout = max(1.0, min(3600.0, float(timeout_seconds)))
        async with self._get_async_lock():
            probe, probe_err = await self.run_live_probe()
            with self._lock:
                free_unit = self._find_free_unit_locked(need, probe, probe_error=probe_err)
                if free_unit is not None:
                    return self._issue_lease_locked(
                        unit=free_unit,
                        holder_seat=seat_name,
                        exploration_id=exploration_id,
                        purpose=purpose,
                        probe_snapshot=probe,
                    )

            req_id = f"req-{uuid4().hex[:8]}"
            req = _PendingRequest(
                request_id=req_id,
                requester_seat=seat_name,
                exploration_id=exploration_id,
                need=need.strip() or "any",
                purpose=purpose.strip(),
                requested_at_iso=datetime.now(UTC).isoformat(timespec="seconds"),
            )
            if not wait:
                wake_msg = (
                    f"{seat_name} hit a probe error while requesting '{req.need}': {probe_err}"
                    if probe_err
                    else f"{seat_name} requested unit '{req.need}' while busy"
                )
                if self._on_event_wake is not None:
                    self._on_event_wake(wake_msg)
                out: dict[str, object] = {
                    "granted": False,
                    "status": "probe_error" if probe_err else "busy",
                    "need": req.need,
                    "woke_resource_manager": True,
                    "active_leases": [
                        lease.model_dump(mode="json") for lease in self.active_leases()
                    ],
                    "probe_snapshot": probe,
                }
                if probe_err:
                    out["probe_error"] = probe_err
                return out
            with self._lock:
                self._pending[req_id] = req

        if self._on_event_wake is not None:
            wake_msg = (
                f"{seat_name} is waiting on '{req.need}' (live probe error: {probe_err})"
                if probe_err
                else f"{seat_name} is waiting for a unit matching '{req.need}'"
            )
            self._on_event_wake(wake_msg)

        deadline = time.monotonic() + effective_timeout
        try:
            while True:
                if req.resolution is not None:
                    return req.resolution
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return {
                        "granted": False,
                        "status": "timeout",
                        "request_id": req_id,
                        "need": req.need,
                        "active_leases": [
                            lease.model_dump(mode="json") for lease in self.active_leases()
                        ],
                    }
                req.event.clear()
                wait_tasks: list[asyncio.Task[Any]] = [
                    asyncio.create_task(req.event.wait()),
                    asyncio.create_task(asyncio.sleep(min(_REPROBE_INTERVAL_SECONDS, remaining))),
                ]
                if stop_waiter is not None:
                    wait_tasks.append(asyncio.create_task(stop_waiter()))
                try:
                    done, _pending_tasks = await asyncio.wait(
                        wait_tasks, return_when=asyncio.FIRST_COMPLETED
                    )
                finally:
                    for t in wait_tasks:
                        if not t.done():
                            t.cancel()
                    await asyncio.gather(*wait_tasks, return_exceptions=True)

                if req.resolution is not None:
                    return req.resolution
                if len(wait_tasks) == 3 and wait_tasks[2] in done:
                    return {
                        "granted": False,
                        "status": "cancelled",
                        "request_id": req_id,
                        "need": req.need,
                    }

                # Opportunistic `$0` re-probe: if a peer or external labmate freed a matching unit, grant immediately.
                async with self._get_async_lock():
                    if req.resolution is not None:
                        return req.resolution
                    probe, probe_err = await self.run_live_probe()
                    with self._lock:
                        if req.resolution is not None:
                            return req.resolution
                        free_unit = self._find_free_unit_locked(
                            req.need, probe, probe_error=probe_err
                        )
                        if free_unit is not None:
                            payload = self._issue_lease_locked(
                                unit=free_unit,
                                holder_seat=seat_name,
                                exploration_id=exploration_id,
                                purpose=purpose,
                                probe_snapshot=probe,
                            )
                            req.resolution = payload
                            self._pending.pop(req_id, None)
                            return payload
        finally:
            with self._lock:
                self._pending.pop(req_id, None)

    async def release_resource(
        self,
        lease_id: str,
        *,
        seat_name: str | None = None,
        reason: str = "",
    ) -> dict[str, object]:
        """Release `lease_id`, reap ONLY verified UID + lease-cookie processes, and wake waiters."""
        clean_id = lease_id.strip()
        with self._lock:
            lease = self._leases.get(clean_id)
            if lease is None:
                return {"released": False, "lease_id": clean_id, "reason": "lease not active"}
            if seat_name and lease.holder_seat != seat_name:
                raise ValueError(
                    f"Lease `{clean_id}` is held by `{lease.holder_seat}`, not `{seat_name}`."
                )
            self._leases.pop(clean_id, None)
            self._persist_leases_locked()
            pending_events = [r.event for r in self._pending.values()]

        reaped = await asyncio.to_thread(
            reap_cookie_processes,
            "FORERSI_RESOURCE_LEASE",
            lease.cookie,
            min_create_time=lease.granted_at,
        )
        self._wake_pending_events(pending_events)
        return {
            "released": True,
            "lease_id": clean_id,
            "unit_id": lease.unit_id,
            "reaped_pids": reaped,
            "reason": reason.strip(),
        }

    async def release_leases_for_seat(
        self,
        seat_name: str,
        *,
        cleanup_seat_cookie: bool = False,
        reason: str = "",
    ) -> list[str]:
        """Release active leases held by `seat_name`.

        Pass `cleanup_seat_cookie=True` ONLY AFTER `seat_name`'s live agent runtime has been
        closed/retired/discarded; otherwise reaping `FORERSI_SEAT_COOKIE` would terminate the
        live Explorer CLI daemon itself.
        """
        with self._lock:
            matching = [lease for lease in self._leases.values() if lease.holder_seat == seat_name]
        released_ids: list[str] = []
        for lease in matching:
            await self.release_resource(lease.lease_id, seat_name=seat_name, reason=reason)
            released_ids.append(lease.lease_id)
        if cleanup_seat_cookie and seat_name:
            seat_cookie = f"{self.session_directory.name}:{seat_name}"
            await asyncio.to_thread(reap_cookie_processes, "FORERSI_SEAT_COOKIE", seat_cookie)
        return released_ids

    async def list_leases_and_probe(self) -> dict[str, object]:
        """Return live probe snapshot, active leases, pending requests, and published catalog."""
        probe, probe_err = await self.run_live_probe()
        with self._lock:
            return {
                "catalog_path": str(self.catalog_path),
                "units": [u.model_dump(mode="json") for u in self._catalog.units],
                "active_leases": [lease.model_dump(mode="json") for lease in self.active_leases()],
                "pending_requests": self.pending_requests_snapshot(),
                "probe_snapshot": probe,
                "probe_at": self._last_probe_at,
                "probe_error": probe_err or self._last_probe_error,
            }

    async def manage_lease(
        self,
        *,
        action: Literal["grant", "deny", "requeue", "reclaim"],
        request_id: str | None = None,
        lease_id: str | None = None,
        unit_id: str | None = None,
        reason: str = "",
    ) -> dict[str, object]:
        """Resolve contended requests (`grant`/`deny`/`requeue`) or `reclaim` leaked/stalled leases."""
        if action == "reclaim":
            if not lease_id:
                raise ValueError("`action='reclaim'` requires `lease_id`.")
            clean_lid = lease_id.strip()
            with self._lock:
                lease = self._leases.pop(clean_lid, None)
                if lease is None:
                    raise ValueError(f"Active lease `{clean_lid}` not found.")
                self._persist_leases_locked()
                pending_events = [r.event for r in self._pending.values()]
            reaped = await asyncio.to_thread(
                reap_cookie_processes,
                "FORERSI_RESOURCE_LEASE",
                lease.cookie,
                min_create_time=lease.granted_at,
            )
            self._wake_pending_events(pending_events)
            return {
                "action": "reclaim",
                "lease_id": clean_lid,
                "unit_id": lease.unit_id,
                "holder_seat": lease.holder_seat,
                "reaped_pids": reaped,
                "reason": reason.strip(),
            }

        if not request_id:
            raise ValueError(f"`action={action!r}` requires `request_id`.")
        clean_rid = request_id.strip()

        if action in ("requeue", "deny"):
            with self._lock:
                req = self._pending.get(clean_rid)
                if req is None or req.resolution is not None:
                    raise ValueError(
                        f"Pending request `{clean_rid}` not found or already resolved."
                    )
                if action == "requeue":
                    req.note = reason.strip() or "Requeued by ResourceManager"
                    return {
                        "action": "requeue",
                        "request_id": clean_rid,
                        "note": req.note,
                    }
                req.resolution = {
                    "granted": False,
                    "status": "denied",
                    "request_id": clean_rid,
                    "reason": reason.strip() or "Denied by ResourceManager",
                }
                self._pending.pop(clean_rid, None)
                deny_event = req.event
                deny_reason = req.resolution["reason"]
            self._wake_pending_events((deny_event,))
            return {
                "action": "deny",
                "request_id": clean_rid,
                "reason": deny_reason,
            }

        # action == "grant": serialized under `_async_lock` with `request_resource` re-probes.
        async with self._get_async_lock():
            with self._lock:
                req = self._pending.get(clean_rid)
                if req is None or req.resolution is not None:
                    raise ValueError(
                        f"Pending request `{clean_rid}` is no longer waiting (already resolved or timed out)."
                    )
            probe, probe_err = await self.run_live_probe()
            with self._lock:
                req = self._pending.get(clean_rid)
                if req is None or req.resolution is not None:
                    raise ValueError(
                        f"Pending request `{clean_rid}` resolved while probing hardware."
                    )
                if self._catalog.probe_script and probe_err:
                    raise ValueError(
                        f"Cannot grant request `{clean_rid}` while live hardware probe is failing: "
                        f"{probe_err}. Fix `probe_script` and republish the catalog first."
                    )
                target_unit: ResourceUnitSpec | None = None
                if unit_id:
                    target_unit = next(
                        (u for u in self._catalog.units if u.unit_id == unit_id.strip()),
                        None,
                    )
                    if target_unit is None:
                        raise ValueError(
                            f"Unit `{unit_id}` is not in the published resource catalog."
                        )
                    if not self._unit_has_capacity_locked(target_unit):
                        raise ValueError(
                            f"Unit `{target_unit.unit_id}` is already at capacity "
                            f"(`max_concurrent={target_unit.max_concurrent if target_unit.shareable else 1}`); "
                            "reclaim or wait for an existing lease to release first."
                        )
                else:
                    target_unit = self._find_free_unit_locked(
                        req.need, probe, probe_error=probe_err
                    )
                    if target_unit is None:
                        raise ValueError(
                            f"No free matching unit for request `{clean_rid}` (`need={req.need!r}`); "
                            "pass an explicit free `unit_id` or reclaim a stalled lease first."
                        )
                if target_unit.unit_id in probe and probe[target_unit.unit_id].get("free") is False:
                    raise ValueError(
                        f"Refusing to grant unit `{target_unit.unit_id}` because live hardware probe "
                        f"reports it is busy: {probe[target_unit.unit_id]}."
                    )
                payload = self._issue_lease_locked(
                    unit=target_unit,
                    holder_seat=req.requester_seat,
                    exploration_id=req.exploration_id,
                    purpose=req.purpose,
                    probe_snapshot=probe,
                )
                req.resolution = payload
                self._pending.pop(clean_rid, None)
                grant_event = req.event
            self._wake_pending_events((grant_event,))
            return {
                "action": "grant",
                "request_id": clean_rid,
                "lease_id": payload["lease_id"],
                "unit_id": target_unit.unit_id,
                "holder_seat": req.requester_seat,
            }


def _ancestor_pids(pid: int) -> set[int]:
    protected = {pid}
    with suppress(psutil.Error, OSError):
        proc = psutil.Process(pid)
        while (parent := proc.parent()) is not None and parent.pid not in protected:
            protected.add(parent.pid)
            proc = parent
    return protected


def _is_self_owned_process(proc: psutil.Process) -> bool:
    """Return `True` only when `proc` is owned by the current OS user."""
    if sys.platform != "win32":
        with suppress(psutil.Error, OSError):
            return proc.uids().real == os.getuid()
        return False
    with suppress(psutil.Error, OSError):
        cur_user = getpass.getuser().lower()
        proc_user = (proc.username() or "").rsplit("\\", 1)[-1].lower()
        return bool(proc_user and proc_user == cur_user)
    return False


def reap_cookie_processes(
    env_var: str,
    expected_cookie: str,
    *,
    prefix_match: bool = False,
    min_create_time: float | None = None,
) -> list[int]:
    """Terminate ONLY verified self-owned processes matching `env_var` cookie (exact or prefix).

    Never uses CWD matching or broad `killpg`, so shared warm daemons and external labmate
    processes stay strictly untouched.
    """
    cookie = expected_cookie.strip()
    if not cookie:
        return []
    protected_pids = _ancestor_pids(os.getpid())
    matched: dict[int, psutil.Process] = {}
    for proc in psutil.process_iter(["pid"]):
        pid = proc.pid
        if pid <= 1 or pid in protected_pids:
            continue
        if not _is_self_owned_process(proc):
            continue
        if min_create_time is not None:
            with suppress(psutil.Error):
                if process_create_time(proc) < min_create_time - 2.0:
                    continue
        with suppress(psutil.Error, OSError):
            actual = proc.environ().get(env_var)
            if actual is None:
                continue
            if actual.startswith(cookie) if prefix_match else actual == cookie:
                matched[pid] = proc
    if not matched:
        return []

    to_terminate: dict[int, psutil.Process] = {}
    for pid, proc in matched.items():
        with suppress(psutil.Error):
            for child in proc.children(recursive=True):
                if child.pid not in protected_pids and _is_self_owned_process(child):
                    to_terminate[child.pid] = child
        to_terminate[pid] = proc

    reaped_pids = sorted(to_terminate)
    for proc in to_terminate.values():
        with suppress(psutil.Error):
            proc.terminate()
    _, alive = psutil.wait_procs(list(to_terminate.values()), timeout=2.0)
    if alive:
        for proc in alive:
            with suppress(psutil.Error):
                proc.kill()
        psutil.wait_procs(alive, timeout=1.0)
    return reaped_pids


def _oom_score_adj_supported() -> bool:
    if sys.platform != "linux":
        return False
    return os.access("/proc/self/oom_score_adj", os.W_OK)


def _format_grant_payload(
    lease: ResourceLease,
    *,
    unit: ResourceUnitSpec,
    catalog: ResourceCatalog,
    probe_snapshot: Mapping[str, object] | None,
) -> dict[str, object]:
    env_vars = {
        **unit.env,
        "FORERSI_RESOURCE_LEASE": lease.cookie,
    }
    env_tokens = " ".join(f"{k}={shlex.quote(v)}" for k, v in env_vars.items())
    if _oom_score_adj_supported():
        env_prefix = (
            f"sh -c 'echo 500 > /proc/self/oom_score_adj 2>/dev/null || true; exec \"$@\"' _ "
            f"env {env_tokens}"
        )
    else:
        env_prefix = f"env {env_tokens}"
    payload: dict[str, object] = {
        "granted": True,
        "lease_id": lease.lease_id,
        "unit_id": unit.unit_id,
        "kind": unit.kind,
        "description": unit.description,
        "endpoint": unit.endpoint,
        "env": env_vars,
        "env_prefix": env_prefix,
        "recommended_commands": list(unit.recommended_commands or catalog.recommended_commands),
        "caveats": list(dict.fromkeys([*unit.caveats, *catalog.caveats])),
    }
    if catalog.warm_daemons:
        payload["warm_daemons"] = list(catalog.warm_daemons)
    if probe_snapshot is not None:
        payload["probe_snapshot"] = dict(probe_snapshot)
    return payload


def _parse_probe_json_output(raw_text: str) -> tuple[dict[str, dict[str, object]], str]:
    if not raw_text:
        return (
            {},
            "probe script produced empty stdout (expected JSON object mapping unit_id -> status)",
        )
    try:
        parsed = json.loads(raw_text)
    except (ValueError, json.JSONDecodeError) as exc:
        return {}, f"probe script emitted invalid JSON: {exc} (stdout={raw_text[:120]!r})"
    if not isinstance(parsed, Mapping):
        return (
            {},
            f"probe script returned JSON {type(parsed).__name__} instead of an object mapping unit_id -> status",
        )
    source = parsed.get("units") if isinstance(parsed.get("units"), Mapping) else parsed
    out: dict[str, dict[str, object]] = {}
    for raw_uid, raw_val in source.items():
        uid = str(raw_uid).strip()
        if not uid:
            continue
        if isinstance(raw_val, bool):
            out[uid] = {"free": raw_val}
        elif isinstance(raw_val, Mapping):
            entry = dict(raw_val)
            if "free" not in entry:
                if "busy" in entry:
                    entry["free"] = not bool(entry["busy"])
                elif "available" in entry:
                    entry["free"] = bool(entry["available"])
            out[uid] = entry
    return out, ""


def _resolve_script_argv(script_path: Path) -> list[str] | None:
    suffix = script_path.suffix.lower()
    if suffix == ".py":
        return [sys.executable, str(script_path)]
    if suffix in (".sh", ".bash"):
        bash_bin = _resolve_bash_executable()
        return [bash_bin, str(script_path)] if bash_bin else None
    if os.access(script_path, os.X_OK):
        return [str(script_path)]
    return None


def _resolve_bash_executable() -> str | None:
    if sys.platform != "win32":
        return shutil.which("bash") or "/bin/bash"

    def _is_wsl_stub(candidate: str) -> bool:
        norm = candidate.replace("/", "\\").lower()
        return "\\system32\\bash.exe" in norm or "\\sysnative\\bash.exe" in norm

    if (found := shutil.which("bash")) and not _is_wsl_stub(found):
        return found
    candidates: list[Path] = []
    if git_exe := shutil.which("git"):
        git_root = Path(git_exe).resolve().parent.parent
        candidates.extend((git_root / "bin" / "bash.exe", git_root / "usr" / "bin" / "bash.exe"))
    for env_key in ("PROGRAMFILES", "ProgramFiles", "PROGRAMW6432", "PROGRAMFILES(X86)"):
        if root := os.environ.get(env_key, "").strip():
            base = Path(root) / "Git"
            candidates.extend((base / "bin" / "bash.exe", base / "usr" / "bin" / "bash.exe"))
    for path in candidates:
        if path.is_file():
            return str(path)
    return None


def _cleanup_done_marker_path(session_directory: Path) -> Path:
    return (
        session_directory.resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / RESOURCES_DIR_NAME
        / _CLEANUP_DONE_MARKER_NAME
    )


def _cleanup_grant_path(session_directory: Path) -> Path:
    resolved = str(session_directory.expanduser().resolve())
    digest = hashlib.sha256(resolved.encode("utf-8")).hexdigest()[:32]
    return user_state_dir() / _CLEANUP_GRANTS_DIR_NAME / f"{digest}.grant"


def grant_resource_cleanup_trust(session_directory: Path) -> Path:
    """Record a host-side grant authorizing `ResourceManager` stop-only `cleanup_script`."""
    resolved = session_directory.expanduser().resolve()
    grant_path = _cleanup_grant_path(resolved)
    grant_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    write_private_text(
        grant_path,
        f"session_directory: {resolved}\n"
        f"granted_at_utc: {datetime.now(UTC).isoformat(timespec='seconds')}\n",
    )
    return grant_path


def has_resource_cleanup_trust(session_directory: Path) -> bool:
    grant_path = _cleanup_grant_path(session_directory)
    return grant_path.is_file() and not grant_path.is_symlink()


def revoke_resource_cleanup_trust(session_directory: Path) -> None:
    with suppress(OSError):
        _cleanup_grant_path(session_directory).unlink(missing_ok=True)


def clear_resource_cleanup_marker(session_directory: Path) -> None:
    with suppress(OSError):
        _cleanup_done_marker_path(session_directory).unlink(missing_ok=True)


def reap_session_seat_cookies(session_directory: Path) -> list[int]:
    """Reap straggler self-owned subprocesses carrying `<session>:` `FORERSI_SEAT_COOKIE`."""
    prefix = f"{session_directory.resolve().name}:"
    return reap_cookie_processes("FORERSI_SEAT_COOKIE", prefix, prefix_match=True)


async def cleanup_resource_managers_on_stop(
    session_directory: Path,
    *,
    reason: str,
    timeout_seconds: float = _CLEANUP_TIMEOUT_SECONDS,
    reap_seat_cookies: bool = True,
) -> list[tuple[str, bool, str]]:
    """Run stop-only `cleanup_script` and reap session lease (+ optional seat) cookies on stop/delete."""
    resolved_session = session_directory.resolve()
    marker_path = _cleanup_done_marker_path(resolved_session)
    if marker_path.is_file():
        revoke_resource_cleanup_trust(resolved_session)
        return []

    outcomes: list[tuple[str, bool, str]] = []
    session_cookie_prefix = f"{resolved_session.name}:"

    # 1. Reap all active session `FORERSI_RESOURCE_LEASE` processes (from leases.json and prefix sweep).
    leases_path = (
        resolved_session / WorkflowConfig.RUNTIME_DIR_NAME / RESOURCES_DIR_NAME / LEASES_FILENAME
    )
    reaped_leases: set[int] = set()
    if leases_path.is_file():
        with suppress(OSError, ValueError):
            rows = json.loads(leases_path.read_text(encoding="utf-8"))
            if isinstance(rows, list):
                for row in rows:
                    if isinstance(row, Mapping) and (
                        cookie := str(row.get("cookie") or "").strip()
                    ):
                        reaped_leases.update(
                            await asyncio.to_thread(
                                reap_cookie_processes,
                                "FORERSI_RESOURCE_LEASE",
                                cookie,
                            )
                        )
        with suppress(OSError):
            leases_path.unlink(missing_ok=True)
    reaped_leases.update(
        await asyncio.to_thread(
            reap_cookie_processes,
            "FORERSI_RESOURCE_LEASE",
            session_cookie_prefix,
            prefix_match=True,
        )
    )
    if reaped_leases:
        outcomes.append(("lease_cookie_reap", True, f"reaped_{len(reaped_leases)}"))

    # 2. Run RM's published `cleanup_script` gracefully BEFORE any seat-cookie sweep (when trusted).
    catalog_path = (
        resolved_session / WorkflowConfig.RUNTIME_DIR_NAME / RESOURCES_DIR_NAME / CATALOG_FILENAME
    )
    cleanup_script: Path | None = None
    if catalog_path.is_file():
        with suppress(OSError, ValueError):
            cat = ResourceCatalog.model_validate_json(catalog_path.read_text(encoding="utf-8"))
            if cat.cleanup_script:
                cand = Path(cat.cleanup_script).resolve()
                if (
                    cand.is_file()
                    and not cand.is_symlink()
                    and cand.is_relative_to(resolved_session)
                ):
                    cleanup_script = cand

    if cleanup_script is not None and has_resource_cleanup_trust(resolved_session):
        with suppress(OSError):
            marker_path.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
            write_private_text(
                marker_path,
                f"reason: {reason}\ncompleted_at_utc: {datetime.now(UTC).isoformat(timespec='seconds')}\n",
            )
        argv = _resolve_script_argv(cleanup_script)
        if argv is not None:
            env = {**os.environ, "PYTHONUTF8": "1", "SESSION_DIR": str(resolved_session)}
            timed_out, exit_code = False, None
            try:
                proc = await asyncio.create_subprocess_exec(
                    *argv,
                    cwd=str(cleanup_script.parent),
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.STDOUT,
                    env=env,
                    start_new_session=(sys.platform != "win32"),
                    creationflags=BACKGROUND_PROCESS_FLAGS,
                )
                try:
                    async with asyncio.timeout(timeout_seconds):
                        await proc.communicate()
                    exit_code = proc.returncode
                except TimeoutError:
                    timed_out = True
                    await terminate_process_tree(proc, timeout=1.0)
                finally:
                    if proc.returncode is None:
                        await terminate_process_tree(proc, timeout=1.0)
            except OSError as exc:
                outcomes.append(("cleanup_script", False, f"launch_error: {exc}"))
            else:
                if timed_out:
                    outcomes.append(("cleanup_script", False, f"timed_out_{timeout_seconds:.0f}s"))
                else:
                    outcomes.append(("cleanup_script", exit_code == 0, f"exit_{exit_code}"))
    elif cleanup_script is not None:
        logger.info(
            "Skipping untrusted resource cleanup_script for {} (no host-side execution grant).",
            resolved_session,
        )

    # 3. Sweep straggler self-run subprocesses carrying `<session>:` `FORERSI_SEAT_COOKIE` last.
    if reap_seat_cookies:
        reaped_seats = await asyncio.to_thread(reap_session_seat_cookies, resolved_session)
        if reaped_seats:
            outcomes.append(("seat_cookie_reap", True, f"reaped_{len(set(reaped_seats))}"))

    revoke_resource_cleanup_trust(resolved_session)
    return outcomes
