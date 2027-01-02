# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Zero-matplotlib chart freshness checker and off-process `_chart_worker` dispatcher (#59/#69).

Never imports `matplotlib` or `numpy` in the main host/TUI process, holds zero in-memory chart
bundle caches, and never falls back to in-process rendering if the worker subprocess times out.
"""

from __future__ import annotations

import atexit
import hashlib
import json
import os
import queue
import subprocess
import sys
import threading
import time
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import asdict
from pathlib import Path
from typing import Literal

from loguru import logger

from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    write_private_bytes,
    write_private_text,
)
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS

from . import BASELINE_ID, MeasuredBaseline, Observation
from .chart_layout import (
    CONTINUOUS_X_AXES,
    ChartScale,
    ChartSessionMeta,
    ChartXAxis,
    ChartYMode,
    ResolvedXAxis,
    build_chart_scale,
    compute_search_frontier,
    has_meaningful_time_axis,
    infer_fallback_meta,
    resolve_effective_y_mode,
    resolve_milestone_coordinates,
    resolve_search_coordinates,
    select_milestone_chain,
)

__all__ = [
    "CHART_MANIFEST_FILENAME",
    "CHART_WORKER_IDLE_TIMEOUT_SECONDS",
    "CHART_WORKER_MAX_JOBS",
    "CHART_WORKER_TIMEOUT_SECONDS",
    "are_cached_progress_charts_fresh",
    "render_chart_jobs_in_subprocess",
    "render_progress_charts",
]

CHART_MANIFEST_FILENAME = ".chart-manifest.json"
CHART_WORKER_TIMEOUT_SECONDS = 30.0
CHART_WORKER_IDLE_TIMEOUT_SECONDS = 150.0
CHART_WORKER_MAX_JOBS = 200


def render_progress_charts(
    directory: Path,
    stem: str,
    title: str,
    direction: str,
    observations: list[Observation],
    baseline_index: int | None,
    baseline: MeasuredBaseline | None,
    *,
    meta: ChartSessionMeta | None = None,
    x_axis: ChartXAxis = "auto",
    y_mode: ChartYMode = "raw",
    only_kind: Literal["milestones", "search"] | None = None,
    write_svg: bool = True,
    dpi: int = 240,
    wide_layout: bool = False,
    viewport_aspect: float | None = None,
    cache_directory: Path | None = None,
) -> tuple[str, str]:
    """Render `<stem>-milestones.{png,svg}` and `<stem>-search.{png,svg}` via off-process worker."""
    eff_meta = meta or infer_fallback_meta(title, observations)
    has_time = has_meaningful_time_axis(observations, baseline, eff_meta)
    m_axis: ResolvedXAxis = "step" if x_axis == "auto" else x_axis
    s_axis: ResolvedXAxis = ("time" if has_time else "step") if x_axis == "auto" else x_axis
    return _render_pair_via_worker(
        directory,
        milestones_name=f"{stem}-milestones.png",
        search_name=f"{stem}-search.png",
        milestones_axis=m_axis,
        search_axis=s_axis,
        y_mode=y_mode,
        only_kind=only_kind,
        title=title,
        direction=direction,
        observations=observations,
        baseline_index=baseline_index,
        baseline=baseline,
        meta=eff_meta,
        write_svg=write_svg,
        dpi=dpi,
        wide_layout=wide_layout,
        viewport_aspect=viewport_aspect,
        cache_directory=cache_directory,
    )


def are_cached_progress_charts_fresh(
    cache_directory: Path,
    stem: str,
    title: str,
    direction: str,
    observations: Sequence[Observation],
    baseline_index: int | None,
    baseline: MeasuredBaseline | None,
    *,
    meta: ChartSessionMeta | None = None,
    x_axis: ResolvedXAxis,
    y_mode: ChartYMode = "raw",
    only_kind: Literal["milestones", "search"] | None = None,
    dpi: int,
    wide_layout: bool = True,
    viewport_aspect: float | None = None,
) -> tuple[Path | None, Path | None, bool]:
    """Check whether cached PNGs in `cache_directory` match `.chart-manifest.json` on disk."""
    m_name, s_name = f"{stem}-milestones.png", f"{stem}-search.png"
    m_path, s_path = cache_directory / m_name, cache_directory / s_name
    has_m = m_path.is_file() and m_path.stat().st_size > 0
    has_s = s_path.is_file() and s_path.stat().st_size > 0

    eff_meta = meta or infer_fallback_meta(title, observations)
    eff_y = resolve_effective_y_mode(y_mode, direction, baseline, observations)
    m_dig, s_dig = _pair_digests(
        milestones_axis=x_axis,
        search_axis=x_axis,
        y_mode=eff_y,
        title=title,
        direction=direction,
        observations=observations,
        baseline_index=baseline_index,
        baseline=baseline,
        meta=eff_meta,
        write_svg=False,
        dpi=dpi,
        wide_layout=wide_layout,
        viewport_aspect=viewport_aspect,
    )
    manifest = _read_disk_manifest(cache_directory)
    m_fresh = has_m and manifest.get(m_name) == m_dig
    s_fresh = has_s and manifest.get(s_name) == s_dig
    fresh = (
        m_fresh
        if only_kind == "milestones"
        else (s_fresh if only_kind == "search" else (m_fresh and s_fresh))
    )
    return (m_path if has_m else None, s_path if has_s else None, not fresh)


def prepare_chart_pair_jobs(
    directory: Path,
    *,
    milestones_name: str,
    search_name: str,
    milestones_axis: ResolvedXAxis,
    search_axis: ResolvedXAxis,
    y_mode: ChartYMode,
    only_kind: Literal["milestones", "search"] | None,
    title: str,
    direction: str,
    observations: Sequence[Observation],
    baseline_index: int | None,
    baseline: MeasuredBaseline | None,
    meta: ChartSessionMeta,
    write_svg: bool,
    dpi: int,
    wide_layout: bool,
    viewport_aspect: float | None,
    cache_directory: Path | None,
) -> tuple[list[dict[str, object]], dict[str, str]]:
    """Build worker payloads for stale charts and copy fresh charts directly from `cache_directory`."""
    eff_y = resolve_effective_y_mode(y_mode, direction, baseline, observations)
    m_dig, s_dig = _pair_digests(
        milestones_axis=milestones_axis,
        search_axis=search_axis,
        y_mode=eff_y,
        title=title,
        direction=direction,
        observations=observations,
        baseline_index=baseline_index,
        baseline=baseline,
        meta=meta,
        write_svg=write_svg,
        dpi=dpi,
        wide_layout=wide_layout,
        viewport_aspect=viewport_aspect,
    )
    disk_dir = cache_directory if cache_directory is not None else directory
    manifest = _read_disk_manifest(disk_dir)
    jobs: list[dict[str, object]] = []
    digests: dict[str, str] = {}
    scale = build_chart_scale(direction, baseline, meta, y_mode=eff_y, observations=observations)

    for kind, png_name, axis, dig in (
        ("milestones", milestones_name, milestones_axis, m_dig),
        ("search", search_name, search_axis, s_dig),
    ):
        if only_kind is not None and only_kind != kind:
            continue
        digests[png_name] = dig
        target_png = directory / png_name
        src_png = disk_dir / png_name
        src_svg = src_png.with_suffix(".svg")
        if (
            manifest.get(png_name) == dig
            and src_png.is_file()
            and src_png.stat().st_size > 0
            and (not write_svg or (src_svg.is_file() and src_svg.stat().st_size > 0))
        ):
            if disk_dir != directory:
                with suppress(OSError):
                    write_private_bytes(target_png, src_png.read_bytes())
                    if write_svg:
                        write_private_bytes(target_png.with_suffix(".svg"), src_svg.read_bytes())
            continue
        jobs.append(
            _build_worker_job(
                kind=kind,
                output_png=target_png,
                write_svg=write_svg,
                title=title,
                direction=direction,
                observations=observations,
                baseline_index=baseline_index,
                baseline=baseline,
                scale=scale,
                meta=meta,
                x_axis=axis,
                dpi=dpi,
                wide_layout=wide_layout,
                viewport_aspect=viewport_aspect,
            )
        )
    return jobs, digests


class _PersistentChartWorker:
    """Reusable off-process `_chart_worker --serve` daemon with idle auto-exit and job recycling."""

    def __init__(
        self,
        *,
        idle_timeout_seconds: float = CHART_WORKER_IDLE_TIMEOUT_SECONDS,
        max_jobs: int = CHART_WORKER_MAX_JOBS,
    ) -> None:
        self._lock = threading.Lock()
        self._idle_timeout_seconds = idle_timeout_seconds
        self._max_jobs = max_jobs
        self._proc: subprocess.Popen[bytes] | None = None
        self._responses: queue.Queue[bytes | None] | None = None
        self._stderr_tail = bytearray()
        self._cold_start = False
        self._jobs_completed = 0
        self._last_activity_at = 0.0

    def close(self) -> None:
        with self._lock:
            self._terminate_locked()

    def _terminate_locked(self) -> None:
        proc, self._proc, self._responses = self._proc, None, None
        self._jobs_completed = 0
        self._last_activity_at = 0.0
        self._cold_start = False
        if proc is None:
            return
        with suppress(OSError):
            if proc.stdin is not None:
                proc.stdin.close()
        if proc.poll() is None:
            with suppress(OSError):
                proc.terminate()
            try:
                proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                with suppress(OSError):
                    proc.kill()
                with suppress(OSError, subprocess.TimeoutExpired):
                    proc.wait(timeout=1.0)

    def _reap_clean_exit_locked(self, proc: subprocess.Popen[bytes]) -> bool:
        """Wait briefly for an EOF/broken-pipe child and report whether it exited cleanly with code 0."""
        with suppress(OSError):
            if proc.stdin is not None:
                proc.stdin.close()
        exit_code = proc.poll()
        if exit_code is None:
            with suppress(OSError, subprocess.TimeoutExpired):
                exit_code = proc.wait(timeout=1.0)
        self._terminate_locked()
        return exit_code == 0

    def _ensure_started_locked(
        self,
    ) -> tuple[subprocess.Popen[bytes], queue.Queue[bytes | None], bool]:
        if self._proc is not None and self._proc.poll() is None and self._responses is not None:
            exceeded_jobs = self._max_jobs > 0 and self._jobs_completed >= self._max_jobs
            near_idle_exit = (
                self._idle_timeout_seconds > 2.0
                and self._last_activity_at > 0.0
                and (time.monotonic() - self._last_activity_at)
                >= (self._idle_timeout_seconds - 1.0)
            )
            if not exceeded_jobs and not near_idle_exit:
                return self._proc, self._responses, self._cold_start
        self._terminate_locked()
        env = dict(os.environ)
        env["MPLBACKEND"] = "Agg"
        src_root = str(Path(__file__).resolve().parents[2])
        existing_pp = env.get("PYTHONPATH", "")
        if src_root not in existing_pp.split(os.pathsep):
            env["PYTHONPATH"] = f"{src_root}{os.pathsep}{existing_pp}" if existing_pp else src_root
        proc = subprocess.Popen(
            [
                sys.executable,
                "-P",
                "-m",
                "forersi.reporting._chart_worker",
                "--serve",
                "--idle-timeout",
                f"{self._idle_timeout_seconds:g}",
                "--max-jobs",
                str(self._max_jobs),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            start_new_session=(os.name != "nt"),
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
        resp_queue: queue.Queue[bytes | None] = queue.Queue()
        stderr_tail = bytearray()
        self._stderr_tail = stderr_tail

        def _pump_stdout() -> None:
            assert proc.stdout is not None
            try:
                for line in proc.stdout:
                    resp_queue.put(line)
            except (OSError, ValueError):
                pass
            finally:
                with suppress(OSError):
                    proc.stdout.close()
                resp_queue.put(None)
                # Reap idle-exited or recycled workers immediately so zero zombie PIDs linger.
                with suppress(OSError, subprocess.TimeoutExpired):
                    proc.wait(timeout=2.0)

        def _pump_stderr() -> None:
            assert proc.stderr is not None
            try:
                while chunk := proc.stderr.read(4096):
                    if len(chunk) >= 8192:
                        stderr_tail[:] = chunk[-8192:]
                    else:
                        stderr_tail.extend(chunk)
                        if len(stderr_tail) > 8192:
                            del stderr_tail[: len(stderr_tail) - 8192]
            except (OSError, ValueError):
                pass
            finally:
                with suppress(OSError):
                    proc.stderr.close()

        threading.Thread(
            target=_pump_stdout,
            name="forersi-chart-worker-reader",
            daemon=True,
        ).start()
        threading.Thread(
            target=_pump_stderr,
            name="forersi-chart-worker-stderr",
            daemon=True,
        ).start()
        self._proc = proc
        self._responses = resp_queue
        self._cold_start = True
        self._jobs_completed = 0
        self._last_activity_at = time.monotonic()
        return proc, resp_queue, True

    def render_batch(
        self,
        jobs: Sequence[Mapping[str, object]],
        *,
        timeout_seconds: float,
    ) -> tuple[bool, set[str]]:
        """Dispatch all `jobs` in a single `{"jobs": [...]}` JSONL IPC round-trip."""
        if not jobs:
            return True, set()
        batch_list = list(jobs)
        line = (json.dumps({"jobs": batch_list}, separators=(",", ":")) + "\n").encode("utf-8")
        per_job_extra = min(timeout_seconds, 8.0)
        batch_extra = max(0, len(batch_list) - 1) * per_job_extra
        with self._lock:
            for attempt in range(2):
                proc, resp_queue, was_cold = self._ensure_started_locked()
                base_timeout = max(timeout_seconds, 60.0) if was_cold else timeout_seconds
                if len(batch_list) > 1:
                    max_batch_timeout = max(base_timeout + 120.0, timeout_seconds * 6.0)
                    effective_timeout = min(base_timeout + batch_extra, max_batch_timeout)
                else:
                    effective_timeout = base_timeout
                try:
                    assert proc.stdin is not None
                    proc.stdin.write(line)
                    proc.stdin.flush()
                except OSError as error:
                    if attempt == 0 and not was_cold and self._reap_clean_exit_locked(proc):
                        continue
                    logger.warning("Failed writing batch to persistent chart worker: {}", error)
                    self._terminate_locked()
                    return False, set()
                try:
                    reply = resp_queue.get(timeout=effective_timeout)
                except queue.Empty:
                    stderr_hint = bytes(self._stderr_tail).decode("utf-8", errors="replace").strip()
                    logger.warning(
                        "Off-process chart worker timed out after {:.0f}s on batch of {} job(s){}; restarting worker.",
                        effective_timeout,
                        len(batch_list),
                        f" ({stderr_hint[-400:]})" if stderr_hint else "",
                    )
                    self._terminate_locked()
                    return False, set()
                self._cold_start = False
                if reply is None:
                    if attempt == 0 and not was_cold and self._reap_clean_exit_locked(proc):
                        continue
                    stderr_hint = bytes(self._stderr_tail).decode("utf-8", errors="replace").strip()
                    logger.warning(
                        "Persistent chart worker exited unexpectedly{}; restarting on next batch.",
                        f": {stderr_hint[-400:]}" if stderr_hint else "",
                    )
                    self._terminate_locked()
                    return False, set()
                try:
                    parsed = json.loads(reply.decode("utf-8", errors="replace"))
                except ValueError:
                    self._terminate_locked()
                    return False, set()
                self._jobs_completed += len(batch_list)
                self._last_activity_at = time.monotonic()
                recycled = (isinstance(parsed, dict) and bool(parsed.get("recycled"))) or (
                    self._max_jobs > 0 and self._jobs_completed >= self._max_jobs
                )
                if recycled:
                    self._reap_clean_exit_locked(proc)
                if not isinstance(parsed, dict):
                    logger.warning(
                        "Off-process chart worker returned invalid payload: {}", reply[:200]
                    )
                    self._terminate_locked()
                    return False, set()
                raw_succeeded = parsed.get("succeeded")
                if isinstance(raw_succeeded, list):
                    succeeded = {str(p) for p in raw_succeeded if p}
                elif parsed.get("ok"):
                    succeeded = {
                        str(out_png) for j in batch_list if (out_png := j.get("output_png"))
                    }
                else:
                    succeeded = set()
                if not parsed.get("ok"):
                    logger.warning(
                        "Off-process chart worker reported batch errors ({}/{} ok): {}",
                        len(succeeded),
                        len(batch_list),
                        parsed.get("errors") or parsed.get("error") or reply[:200],
                    )
                    return False, succeeded
                return True, succeeded
            return False, set()


_PERSISTENT_CHART_WORKER = _PersistentChartWorker()
atexit.register(_PERSISTENT_CHART_WORKER.close)

_DISK_MANIFEST_LOCK = threading.Lock()


def _render_chart_jobs_with_results(
    jobs: Sequence[Mapping[str, object]],
    *,
    timeout_seconds: float = CHART_WORKER_TIMEOUT_SECONDS,
) -> tuple[bool, set[str]]:
    """Run all `jobs` in one batched IPC dispatch on the persistent worker."""
    return _PERSISTENT_CHART_WORKER.render_batch(jobs, timeout_seconds=timeout_seconds)


def render_chart_jobs_in_subprocess(
    jobs: Sequence[Mapping[str, object]],
    *,
    timeout_seconds: float = CHART_WORKER_TIMEOUT_SECONDS,
) -> bool:
    """Execute chart jobs in a single batched IPC call on the persistent `_chart_worker --serve` daemon.

    Timeout or worker crash terminates/reaps the child and returns `False` cleanly without ever
    importing `matplotlib` into the main host/TUI process (#59/#69).
    """
    all_ok, _ = _render_chart_jobs_with_results(jobs, timeout_seconds=timeout_seconds)
    return all_ok


def record_disk_chart_digests(
    directory: Path,
    fallback_dir: Path,
    updates: Mapping[str, str],
    *,
    preserve_fallback: bool = False,
) -> None:
    """Persist `{png_filename: digest}` into `<directory>/.chart-manifest.json`."""
    manifest_path = directory / CHART_MANIFEST_FILENAME
    with _DISK_MANIFEST_LOCK:
        source_dir = fallback_dir if directory != fallback_dir else directory
        existing = _read_disk_manifest(source_dir)
        if directory != fallback_dir:
            existing.update(_read_disk_manifest(directory))
        merged = {**existing, **updates}
        live = {
            name: dig
            for name, dig in merged.items()
            if (directory / name).is_file()
            or (preserve_fallback and (fallback_dir / name).is_file())
        }
        with suppress(OSError):
            write_private_text(manifest_path, json.dumps(live, sort_keys=True) + "\n")


# ------------------------------------------------------------------
# Internal serialization & disk-digest helpers (zero matplotlib)
# ------------------------------------------------------------------


def _render_pair_via_worker(
    directory: Path,
    *,
    milestones_name: str,
    search_name: str,
    milestones_axis: ResolvedXAxis,
    search_axis: ResolvedXAxis,
    y_mode: ChartYMode,
    only_kind: Literal["milestones", "search"] | None,
    title: str,
    direction: str,
    observations: Sequence[Observation],
    baseline_index: int | None,
    baseline: MeasuredBaseline | None,
    meta: ChartSessionMeta,
    write_svg: bool,
    dpi: int,
    wide_layout: bool,
    viewport_aspect: float | None,
    cache_directory: Path | None,
) -> tuple[str, str]:
    directory.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    jobs, digests = prepare_chart_pair_jobs(
        directory,
        milestones_name=milestones_name,
        search_name=search_name,
        milestones_axis=milestones_axis,
        search_axis=search_axis,
        y_mode=y_mode,
        only_kind=only_kind,
        title=title,
        direction=direction,
        observations=observations,
        baseline_index=baseline_index,
        baseline=baseline,
        meta=meta,
        write_svg=write_svg,
        dpi=dpi,
        wide_layout=wide_layout,
        viewport_aspect=viewport_aspect,
        cache_directory=cache_directory,
    )
    pending_names = {Path(str(job["output_png"])).name for job in jobs}
    if jobs:
        _, succeeded_paths = _render_chart_jobs_with_results(jobs)
        succeeded_names = {Path(path).name for path in succeeded_paths}
    else:
        succeeded_names = set()
    ready_digests = {
        name: dig
        for name, dig in digests.items()
        if (name not in pending_names or name in succeeded_names) and (directory / name).is_file()
    }
    if ready_digests:
        record_disk_chart_digests(directory, cache_directory or directory, ready_digests)
    return milestones_name, search_name


def _read_disk_manifest(directory: Path) -> dict[str, str]:
    path = directory / CHART_MANIFEST_FILENAME
    with suppress(OSError, UnicodeError, json.JSONDecodeError):
        if path.is_file() and isinstance(
            parsed := json.loads(path.read_text(encoding="utf-8")), dict
        ):
            return {
                str(k): str(v)
                for k, v in parsed.items()
                if isinstance(k, str) and isinstance(v, str)
            }
    return {}


def _axis_resource_signature(axis: ResolvedXAxis, meta: ChartSessionMeta) -> object:
    """Return axis-specific spend, call, token, compute, or activity signature for cache keys."""
    if axis == "time":
        return meta.activity_timeline.cache_digest if meta.activity_timeline else ""
    if axis == "cost":
        return (
            round(meta.total_cost_usd, 4),
            tuple(
                (e.exploration_id, e.stage, e.placed, round(e.cost_usd, 4))
                for e in meta.resource_ledger
            ),
        )
    if axis == "calls":
        return (
            meta.total_turns,
            tuple((e.exploration_id, e.stage, e.placed, e.turns) for e in meta.resource_ledger),
        )
    if axis == "tokens":
        return (
            meta.total_tokens,
            tuple((e.exploration_id, e.stage, e.placed, e.tokens) for e in meta.resource_ledger),
        )
    if axis == "compute":
        return (
            meta.experiment_unit_seconds,
            tuple(
                (e.exploration_id, e.stage, e.placed, e.compute_unit_seconds)
                for e in meta.resource_ledger
            ),
        )
    return ""


def _pair_digests(
    *,
    milestones_axis: ResolvedXAxis,
    search_axis: ResolvedXAxis,
    y_mode: ChartYMode,
    title: str,
    direction: str,
    observations: Sequence[Observation],
    baseline_index: int | None,
    baseline: MeasuredBaseline | None,
    meta: ChartSessionMeta,
    write_svg: bool,
    dpi: int,
    wide_layout: bool,
    viewport_aspect: float | None,
) -> tuple[str, str]:
    obs_ids = {o.exploration_id for o in observations}
    series_disqualified_ids = tuple(
        sorted(
            e.exploration_id
            for e in meta.resource_ledger
            if e.is_disqualified and e.exploration_id in obs_ids
        )
    )
    series_eligible_ids = tuple(
        sorted(
            e.exploration_id
            for e in meta.resource_ledger
            if e.frontier_eligible and e.exploration_id in obs_ids
        )
    )
    obs_sig = tuple(
        (
            o.exploration_id,
            o.index,
            tuple(o.parent_ids),
            o.measurement.value,
            o.measurement.status,
            o.adopted,
            round(o.measured_at_seconds, 2) if o.measured_at_seconds is not None else None,
            o.evaluation_step,
            o.stage,
        )
        for o in observations
    )
    base_sig = (
        "v36",
        title,
        direction,
        y_mode,
        baseline_index,
        baseline.value if baseline else None,
        meta.condition,
        meta.metric,
        meta.unit,
        meta.is_zh,
        meta.dark_theme,
        meta.baseline_name,
        meta.reference_lines,
        series_disqualified_ids,
        series_eligible_ids,
        write_svg,
        dpi,
        wide_layout,
        round(viewport_aspect, 2) if viewport_aspect else None,
        obs_sig,
    )
    exact_active_sec = round(meta.active_seconds, 1) if meta.active_seconds is not None else None
    m_axis_sig = _axis_resource_signature(milestones_axis, meta)
    s_axis_sig = _axis_resource_signature(search_axis, meta)
    m_active_sec = None if milestones_axis == "step" else exact_active_sec
    s_active_sec = None if search_axis == "step" else exact_active_sec
    m_dig = hashlib.blake2b(
        repr(("m", milestones_axis, m_active_sec, m_axis_sig, base_sig)).encode("utf-8"),
        digest_size=16,
    ).hexdigest()
    s_dig = hashlib.blake2b(
        repr(("s", search_axis, s_active_sec, s_axis_sig, base_sig)).encode("utf-8"),
        digest_size=16,
    ).hexdigest()
    return m_dig, s_dig


def _build_worker_job(
    *,
    kind: str,
    output_png: Path,
    write_svg: bool,
    title: str,
    direction: str,
    observations: Sequence[Observation],
    baseline_index: int | None,
    baseline: MeasuredBaseline | None,
    scale: ChartScale,
    meta: ChartSessionMeta,
    x_axis: ResolvedXAxis,
    dpi: int,
    wide_layout: bool,
    viewport_aspect: float | None,
) -> dict[str, object]:
    tl_dict = (
        asdict(meta.activity_timeline)
        if (
            x_axis == "time"
            and meta.activity_timeline is not None
            and meta.activity_timeline.has_lanes
        )
        else None
    )
    common: dict[str, object] = {
        "kind": kind,
        "output_png": str(output_png),
        "output_svg": str(output_png.with_suffix(".svg")) if write_svg else None,
        "title": title,
        "condition": meta.condition,
        "metric": meta.metric,
        "unit": meta.unit,
        "is_zh": meta.is_zh,
        "dark_theme": meta.dark_theme,
        "dpi": dpi,
        "wide_layout": wide_layout,
        "viewport_aspect": viewport_aspect,
        "x_axis": x_axis,
        "is_continuous": x_axis in CONTINUOUS_X_AXES,
        "direction": scale.direction,
        "plot_direction": scale.plot_direction,
        "y_mode": scale.y_mode,
        "y_label": scale.y_label,
        "baseline_raw": scale.baseline_raw,
        "baseline_y": scale.baseline_y,
        "reference_lines": [
            [lbl, val, scale.transform(val), scale.badge_text(val, mathtext=False)]
            for lbl, val in meta.reference_lines
        ],
        "activity_timeline": tl_dict,
    }
    if kind == "milestones":
        stops = select_milestone_chain(observations, baseline, baseline_index, scale, meta)
        xs, end_x, x_label, unit_suffix = resolve_milestone_coordinates(
            stops, observations, baseline, meta, x_axis=x_axis
        )
        common.update(
            {
                "x_label": x_label,
                "unit_suffix": unit_suffix,
                "end_x": end_x,
                "stops": [
                    {
                        "x": x,
                        "y": s.y,
                        "raw": s.raw_value,
                        "badge": scale.badge_text(s.raw_value, mathtext=False),
                        "label": "" if s.is_baseline else s.label,
                        "is_baseline": s.is_baseline,
                    }
                    for x, s in zip(xs, stops, strict=True)
                ],
            }
        )
    else:
        valid_rows = [
            r
            for r in observations
            if r.measurement.status == "valid"
            and r.measurement.value is not None
            and scale.transform(r.measurement.value) is not None
        ]
        ref_rows = [
            r
            for r in observations
            if r.measurement.status == "reference"
            and r.measurement.value is not None
            and scale.transform(r.measurement.value) is not None
        ]
        x_by_row, base_x, end_x, x_label, unit_suffix = resolve_search_coordinates(
            observations, baseline, meta, x_axis=x_axis
        )
        disqualified_ids = frozenset(
            e.exploration_id for e in meta.resource_ledger if e.is_disqualified
        )
        eligible_ids = (
            frozenset(e.exploration_id for e in meta.resource_ledger if e.frontier_eligible)
            if meta.resource_ledger
            else None
        )
        jumps, step_xs, step_ys = compute_search_frontier(
            valid_rows,
            baseline,
            scale,
            direction,
            x_by_row=x_by_row,
            baseline_x=base_x,
            end_x=end_x,
            disqualified_ids=disqualified_ids,
            eligible_ids=eligible_ids,
            is_zh=meta.is_zh,
        )
        jump_ids = {j.exploration_id for j in jumps if not j.is_baseline}
        trials = [
            [
                x_by_row[id(r)],
                ty,
                r.exploration_id in disqualified_ids,
                r.measurement.status == "reference",
            ]
            for r in (*valid_rows, *ref_rows)
            if (
                (r.exploration_id != BASELINE_ID and r.exploration_id not in jump_ids)
                or r.measurement.status == "reference"
            )
            and (ty := scale.transform(r.measurement.value)) is not None
        ]
        common.update(
            {
                "x_label": x_label,
                "unit_suffix": unit_suffix,
                "baseline_x": base_x,
                "end_x": end_x,
                "step_xs": step_xs,
                "step_ys": step_ys,
                "trials": trials,
                "jumps": [
                    {
                        "x": j.x,
                        "y": j.y,
                        "raw": j.raw_value,
                        "badge": scale.badge_text(j.raw_value, mathtext=False),
                        "label": j.label,
                        "is_baseline": j.is_baseline,
                    }
                    for j in jumps
                ],
            }
        )
    return common
