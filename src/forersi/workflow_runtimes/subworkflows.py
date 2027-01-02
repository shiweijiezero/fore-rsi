# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Subworkflow binding persistence, discovery, staging, and result assembly across ForeRSI sessions.

Every workflow can invoke subordinate workflows (`BaseWorkflow.run_subworkflow`) or register
node-scoped child sessions under `<session>/subworkflows/<name>/` and
`<session>/runtime/subworkflows.json`. Both `collect_session_usage` (cost/budget attribution) and
`Work progress` (node-page `Subworkflows` cards and 1-click breadcrumb drill-down) read this
single store without workflow-specific special cases.
"""

from __future__ import annotations

import asyncio
import json
import math
import re
import sqlite3
from collections.abc import Callable, Coroutine, Mapping
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import count
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING, Any, Literal, Protocol

from loguru import logger

from forersi.agent_runtimes import canonical_harness_name, get_agent_runtime_class
from forersi.agent_runtimes.account_profiles import classify_profile_quota_or_auth_fault
from forersi.agent_runtimes.ephemeral import (
    DEFAULT_EPHEMERAL_TIMEOUT_SECONDS,
    EphemeralSubagentError,
    EphemeralSubagentResult,
)
from forersi.agent_runtimes.usage.pricing import (
    estimate_call_cost,
    load_pricing_overrides,
    resolve_model_pricing,
)
from forersi.agent_runtimes.usage.summary import TokenUsage
from forersi.config import ReasoningEffort, WorkflowConfig
from forersi.utils.paths import (
    exclusive_file_lock,
    read_json_object,
    remove_directory_tree,
    write_private_text,
)
from forersi.workflow_runtimes.types import RequiredText, WorkflowState

if TYPE_CHECKING:
    from forersi.agent_runtimes.usage.summary import SessionUsageSummary
    from forersi.workflow_runtimes.base_agent import BaseAgent
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow
    from forersi.workflow_runtimes.exploration_pool import ExplorationItem
    from forersi.workflow_runtimes.exploration_pool.task import TaskConstraints

__all__ = [
    "EphemeralSubagentResult",
    "SubworkflowBinding",
    "SubworkflowResult",
    "await_attached_subworkflow_startup",
    "build_subworkflow_result",
    "clear_local_budget_constraints",
    "delegate_subagent",
    "discover_session_subworkflows",
    "is_attached_parent_stopping",
    "materialize_subworkflow_task",
    "publish_attached_sidecar_submission",
    "read_persisted_session_references",
    "reclaim_disabled_subworkflow_if_empty",
    "remove_subworkflow_binding",
    "resolve_enclosing_parent_session_dir",
    "resolve_resumable_subworkflow_name",
    "resolve_root_owning_session_dir",
    "resolve_session_sibling_root",
    "resolve_sidecar_target_session_dir",
    "resolve_subworkflow_target",
    "resolve_target_session_prompts_dirs",
    "stop_and_reclaim_attached_sidecar",
    "stop_attached_subworkflow_task",
    "subworkflow_has_recorded_history",
    "subworkflows_directory",
    "subworkflows_record_path",
    "summarize_subworkflow_outcome",
    "upsert_subworkflow_binding",
]

SUBWORKFLOW_SLUG_RE = re.compile(r"[^a-z0-9]+")
NODE_PREFIX_RE = re.compile(r"^(?:node-)?(\d+)-")
_ATTACHED_SUBWORKFLOW_STARTUP_TIMEOUT_SECONDS = 120.0
_ATTACHED_SUBWORKFLOW_STOP_TIMEOUT_SECONDS = 10.0
_ATTACHED_SUBWORKFLOW_CANCEL_DRAIN_TIMEOUT_SECONDS = 5.0


class _AttachedSubworkflowTaskStore(Protocol):
    """Minimal parent `Task` stop-signal contract observed by attached companion sidecars."""

    @property
    def should_stop(self) -> bool:
        """Return `True` once a terminal or budget `TaskStop` has latched."""
        ...

    @property
    def recorded_stop(self) -> Any:
        """Return the persisted `TaskStop` record on the parent session, if any."""
        ...

    def wait_for_stop(self) -> Coroutine[Any, Any, Any]:
        """Suspend until a `TaskStop` is recorded or task intake closes."""
        ...


class _AttachedSubworkflowParent(Protocol):
    """Structural parent-workflow lifecycle contract for resident attached subworkflows."""

    shutting_down: bool
    stop_requested: asyncio.Event

    @property
    def task(self) -> _AttachedSubworkflowTaskStore:
        """Return the parent session's `Task` store."""
        ...

    def is_operator_host_stopping(self) -> bool:
        """Return `True` when this host or its root parent is tearing down on explicit operator stop."""
        ...

    def is_concluding_as_completed(self) -> bool:
        """Return `True` when the parent session is concluding naturally as `COMPLETED`."""
        ...


class _AttachedResidentSubworkflow(Protocol):
    """Structural lifecycle contract implemented by resident attached sidecar workflows."""

    shutting_down: bool
    stop_requested: asyncio.Event
    attached_close_event: asyncio.Event

    def is_operator_host_stopping(self) -> bool:
        """Return `True` when this subworkflow or its enclosing host is tearing down on operator stop."""
        ...

    def notify_operator_interrupt(self) -> None:
        """Wake the resident loop into natural completion when the parent concludes."""
        ...

    def request_operator_stop(self, reason: str, *, finish_task: bool = False) -> Any:
        """Request a controlled pause/stop when the parent session stops or disables the role."""
        ...


@dataclass(frozen=True, slots=True)
class SubworkflowBinding:
    """Persisted metadata linking one child workflow run to an optional parent exploration `#ID`."""

    name: str
    workflow_name: str
    directory: Path
    node_id: str | None = None
    state: str = WorkflowState.UNKNOWN.value
    summary: str = ""


@dataclass(frozen=True, slots=True)
class SubworkflowResult:
    """Completed or stopped outcome returned to Python callers of `BaseWorkflow.run_subworkflow`."""

    name: str
    workflow_name: str
    state: WorkflowState
    session_directory: Path
    node_id: str | None
    summary: str
    report_path: Path | None
    knowledge_dir: Path | None
    mature_items: tuple[ExplorationItem, ...]
    usage: SessionUsageSummary


def _read_live_child_state_and_summary(child_dir: Path) -> tuple[str, str]:
    """Read live `(state, summary)` directly from `<child_dir>/runtime/workflow.json`."""
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    wf_json = child_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
    if not wf_json.is_file():
        return WorkflowState.UNKNOWN.value, ""
    raw_record: dict[str, Any] = {}
    with suppress(OSError, UnicodeError, json.JSONDecodeError):
        parsed = json.loads(wf_json.read_text(encoding="utf-8"))
        if isinstance(parsed, dict):
            raw_record = parsed
    observed_info: dict[str, object] | None = None
    with suppress(OSError, sqlite3.Error, ValueError, KeyError, TypeError):
        observed_info = WorkflowRunner.read_workflow_session(child_dir)
    live_state = (
        str(
            (observed_info or {}).get("state")
            or raw_record.get("state")
            or WorkflowState.UNKNOWN.value
        )
        .strip()
        .lower()
    )
    summary = str(raw_record.get("report_outcome") or raw_record.get("stop_reason") or "").strip()
    return live_state, summary


def discover_session_subworkflows(session_directory: Path) -> tuple[SubworkflowBinding, ...]:
    """Discover all subworkflows bound via `runtime/subworkflows.json` or `<session>/subworkflows/*`."""
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    session_root = session_directory.resolve()
    by_name: dict[str, SubworkflowBinding] = {
        item.name: item for item in read_subworkflow_bindings(session_root)
    }
    sub_root = subworkflows_directory(session_root)
    if sub_root.is_dir():
        children: list[Path] = []
        with suppress(OSError):
            children = sorted(sub_root.iterdir())
        for child in children:
            if not child.is_dir():
                continue
            wf_json = child / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
            if not wf_json.is_file():
                continue
            raw_record: dict[str, Any] = {}
            with suppress(OSError, UnicodeError, json.JSONDecodeError):
                parsed = json.loads(wf_json.read_text(encoding="utf-8"))
                if isinstance(parsed, dict):
                    raw_record = parsed
            live_state, live_summary = _read_live_child_state_and_summary(child)
            wf_name = str(raw_record.get("workflow_name") or "").strip()
            raw_parent_nid = raw_record.get("parent_node_id")
            inferred_nid = (
                str(raw_parent_nid).strip()
                if raw_parent_nid is not None and str(raw_parent_nid).strip()
                else None
            )
            if inferred_nid is None and (match := NODE_PREFIX_RE.match(child.name)):
                inferred_nid = match.group(1)

            prior = by_name.get(child.name)
            summary = live_summary or (prior.summary if prior and prior.summary else "")
            by_name[child.name] = SubworkflowBinding(
                name=child.name,
                workflow_name=wf_name
                or (
                    prior.workflow_name
                    if prior and prior.workflow_name
                    else WorkflowRunner.infer_saved_workflow_name(child, raw_record)
                ),
                directory=child.resolve(),
                node_id=prior.node_id if (prior and prior.node_id is not None) else inferred_nid,
                state=live_state,
                summary=summary,
            )
    return tuple(item for item in by_name.values() if item.directory.is_dir())


def read_subworkflow_bindings(session_directory: Path) -> tuple[SubworkflowBinding, ...]:
    """Read static bindings from `runtime/subworkflows.json`, hydrating live state from child `workflow.json`."""
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    record_file = subworkflows_record_path(session_directory)
    if not record_file.is_file():
        return ()
    try:
        payload = json.loads(record_file.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return ()
    raw_items = payload.get("subworkflows") if isinstance(payload, dict) else None
    if not isinstance(raw_items, list):
        return ()

    from forersi.sessions.location import resolve_session_path

    session_root = session_directory.resolve()
    sub_root = subworkflows_directory(session_root)
    bindings: list[SubworkflowBinding] = []
    seen: set[str] = set()
    for entry in raw_items:
        if not isinstance(entry, dict):
            continue
        name = str(entry.get("name") or "").strip()
        if not name or name in seen:
            continue
        raw_dir = str(entry.get("directory") or "").strip()
        local_fallback = (sub_root / name).resolve()
        normalized_raw = raw_dir.replace("\\", "/").rstrip("/")
        if (
            not raw_dir
            or local_fallback.is_dir()
            or normalized_raw.endswith(f"/{WorkflowConfig.SUBWORKFLOWS_DIR_NAME}/{name}")
            or normalized_raw == f"{WorkflowConfig.SUBWORKFLOWS_DIR_NAME}/{name}"
        ):
            resolved_dir = local_fallback
        else:
            resolved_dir = resolve_session_path(session_root, raw_dir) or local_fallback
        if resolved_dir == session_root:
            continue
        wf_name = str(
            entry.get("workflow_name") or ""
        ).strip() or WorkflowRunner.infer_saved_workflow_name(resolved_dir, entry)
        raw_nid = entry.get("node_id")
        node_id = str(raw_nid).strip() if raw_nid is not None and str(raw_nid).strip() else None
        live_state, live_summary = _read_live_child_state_and_summary(resolved_dir)
        state = (
            live_state
            if live_state != WorkflowState.UNKNOWN.value
            else str(entry.get("state") or WorkflowState.UNKNOWN.value).strip().lower()
        )
        summary = live_summary or str(entry.get("summary") or "").strip()
        seen.add(name)
        bindings.append(
            SubworkflowBinding(
                name=name,
                workflow_name=wf_name,
                directory=resolved_dir,
                node_id=node_id,
                state=state,
                summary=summary,
            )
        )
    return tuple(bindings)


def _subworkflows_lock_path(session_directory: Path) -> Path:
    """Return `<session_directory>/runtime/.subworkflows.lock` serializing bindings and name allocation."""
    return session_directory.resolve() / WorkflowConfig.RUNTIME_DIR_NAME / ".subworkflows.lock"


def upsert_subworkflow_binding(
    session_directory: Path,
    binding: SubworkflowBinding,
) -> None:
    """Insert or update `binding` by `name` inside `<session>/runtime/subworkflows.json`."""
    record_file = subworkflows_record_path(session_directory)
    record_file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with exclusive_file_lock(_subworkflows_lock_path(session_directory), timeout_seconds=10.0):
        existing = list(read_subworkflow_bindings(session_directory))
        replaced = False
        for idx, item in enumerate(existing):
            if item.name == binding.name:
                existing[idx] = binding
                replaced = True
                break
        if not replaced:
            existing.append(binding)
        from forersi.sessions.location import to_session_relative_path

        serialized = {
            "subworkflows": [
                {
                    "name": item.name,
                    "workflow_name": item.workflow_name,
                    "directory": to_session_relative_path(session_directory, item.directory)
                    or str(item.directory),
                    "node_id": item.node_id,
                }
                for item in existing
            ]
        }
        record_file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        write_private_text(
            record_file,
            json.dumps(serialized, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
        )


def remove_subworkflow_binding(session_directory: Path, name: str) -> None:
    """Remove `name` from `<session>/runtime/subworkflows.json`, unlinking the file if empty."""
    clean_name = name.strip()
    if not clean_name:
        return
    record_file = subworkflows_record_path(session_directory)
    if not record_file.parent.is_dir():
        return
    with exclusive_file_lock(_subworkflows_lock_path(session_directory), timeout_seconds=10.0):
        if not record_file.is_file():
            return
        remaining = [
            item for item in read_subworkflow_bindings(session_directory) if item.name != clean_name
        ]
        if not remaining:
            with suppress(OSError):
                record_file.unlink(missing_ok=True)
            return
        from forersi.sessions.location import to_session_relative_path

        serialized = {
            "subworkflows": [
                {
                    "name": item.name,
                    "workflow_name": item.workflow_name,
                    "directory": to_session_relative_path(session_directory, item.directory)
                    or str(item.directory),
                    "node_id": item.node_id,
                }
                for item in remaining
            ]
        }
        write_private_text(
            record_file,
            json.dumps(serialized, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
        )


def subworkflow_has_recorded_history(subworkflow_directory: Path) -> bool:
    """Return `True` when `subworkflow_directory` owns saved transcripts, spend, or published outputs."""
    from forersi.agent_runtimes.usage.saved_transcript import discover_saved_members
    from forersi.agent_runtimes.usage.summary import read_saved_session_usage
    from forersi.workflow_runtimes.exploration_pool import ExplorationPool
    from forersi.workflow_runtimes.knowledge.store import KnowledgeStore
    from forersi.workflow_runtimes.monitoring.watchdog_reports import WatchdogReports

    resolved = subworkflow_directory.resolve()
    if not resolved.is_dir():
        return False
    if discover_saved_members(resolved):
        return True
    saved_usage = read_saved_session_usage(resolved)
    if saved_usage is not None and (
        saved_usage.total.total_tokens > 0
        or saved_usage.total.turns > 0
        or saved_usage.total.cost_usd > 0.0
        or bool(saved_usage.members)
        or saved_usage.experiment_seconds > 0
    ):
        return True
    with suppress(OSError, ValueError):
        if WatchdogReports(resolved).list():
            return True
    activity_file = resolved / WorkflowConfig.RUNTIME_DIR_NAME / "activity.jsonl"
    with suppress(OSError):
        if activity_file.is_file() and activity_file.stat().st_size > 0:
            return True
    ckpt_file = (
        resolved
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "checkpoint.json"
    )
    if ckpt_file.is_file():
        with suppress(OSError, UnicodeError, json.JSONDecodeError):
            ckpt = json.loads(ckpt_file.read_text(encoding="utf-8"))
            if isinstance(ckpt, Mapping):
                for counter_key in (
                    "review_number",
                    "verification_number",
                    "curation_turn_number",
                    "last_seen_settled_count",
                ):
                    val = ckpt.get(counter_key)
                    if isinstance(val, int) and not isinstance(val, bool) and val > 0:
                        return True
                if ckpt.get("opening_pioneer_done") is True:
                    return True
                for list_key in ("seen_settled_node_ids", "processed_node_ids", "retired_records"):
                    raw_col = ckpt.get(list_key)
                    if raw_col:
                        return True
    kb_root = resolved / "knowledge"
    if kb_root.is_dir():
        with suppress(OSError, UnicodeError, ValueError):
            if KnowledgeStore(resolved, package_roots=()).list_session(include_companions=False):
                return True
    db_file = resolved / "explorations" / "lineage.sqlite3"
    if db_file.is_file():
        with suppress(OSError, sqlite3.Error, ValueError):
            if not ExplorationPool(resolved, read_only=True).is_empty():
                return True
    return False


async def reclaim_disabled_subworkflow_if_empty(
    parent_session_directory: Path,
    subworkflow_name: str,
    *,
    terminal_session_name: str | None = None,
    isolated_agent_working_directory: Path | None = None,
) -> bool:
    """Reclaim an unstarted zero-history sidecar directory, binding, and placeholder panes on disable.

    Preserves `subworkflows/<subworkflow_name>/` as a stopped historical subworkflow whenever any
    conversation transcript, token usage, Watchdog/Checker report, or knowledge batch exists.
    """
    from forersi.sessions.location import (
        cleanup_session_agent_working_directories,
        is_isolated_session_cwd,
    )
    from forersi.workflow_runtimes.monitoring.sidebar_panes import evict_inner_subworkflow_panes

    clean_name = subworkflow_name.strip()
    if not clean_name:
        return False
    sub_root = subworkflows_directory(parent_session_directory)
    sub_dir = (sub_root / clean_name).resolve()
    has_history = await asyncio.to_thread(subworkflow_has_recorded_history, sub_dir)
    if has_history:
        return False
    if terminal_session_name:
        await evict_inner_subworkflow_panes(terminal_session_name, clean_name)

    def _purge_on_disk() -> None:
        if sub_dir.is_dir():
            cleanup_session_agent_working_directories(sub_dir)
            remove_directory_tree(sub_dir, ignore_errors=True)
        if (
            isolated_agent_working_directory is not None
            and is_isolated_session_cwd(isolated_agent_working_directory)
            and isolated_agent_working_directory.exists()
        ):
            remove_directory_tree(isolated_agent_working_directory, ignore_errors=True)
        remove_subworkflow_binding(parent_session_directory, clean_name)
        with suppress(OSError):
            if sub_root.is_dir() and not any(sub_root.iterdir()):
                sub_root.rmdir()

    await asyncio.to_thread(_purge_on_disk)
    return True


def is_attached_parent_stopping(
    parent: _AttachedSubworkflowParent,
    *,
    allow_natural_completion: bool = False,
) -> bool:
    """Return `True` when `parent` is shutting down, host-stopping, or stopping on `Task` / UI signal."""
    if parent.shutting_down or parent.is_operator_host_stopping() or parent.stop_requested.is_set():
        return True
    if not parent.task.should_stop:
        return False
    if allow_natural_completion:
        recorded = parent.task.recorded_stop
        if recorded is not None and getattr(recorded, "cause", None) == "condition":
            return False
    return True


def _is_host_aborting(subworkflow: _AttachedResidentSubworkflow | None) -> bool:
    """Return `True` when `subworkflow` or its enclosing host is aborting on external host stop."""
    if subworkflow is None:
        return False
    if subworkflow.is_operator_host_stopping() or bool(
        getattr(subworkflow, "storage_abandoned", False)
    ):
        return True
    for parent_attr in ("enclosing_parent_workflow", "attached_parent"):
        parent = getattr(subworkflow, parent_attr, None)
        if parent is None:
            continue
        if bool(getattr(parent, "storage_abandoned", False)):
            return True
        is_stopping = getattr(parent, "is_operator_host_stopping", None)
        if callable(is_stopping) and bool(is_stopping()):
            return True
    return False


async def stop_attached_subworkflow_task(
    subworkflow: _AttachedResidentSubworkflow | None,
    runner_task: asyncio.Task[SubworkflowResult] | None,
    *,
    reason: str,
    completed: bool = False,
    timeout_seconds: float = _ATTACHED_SUBWORKFLOW_STOP_TIMEOUT_SECONDS,
) -> None:
    """Signal and drain an attached resident subworkflow task without leaking background coroutines.

    Called by `AttachedCheckerSidecar`, `AttachedKnowledgeLiveSidecar`, and
    `run_attached_watchdog_sidecar` during normal `close()`, role-disable reclamation, and aborted
    startups. Separates external host termination (`_is_host_aborting(subworkflow)`) from internal
    parent wrapper-task teardown cancellation (`current.cancelling() > 0`) so companion sidecars
    settle gracefully as `COMPLETED` / `retired` (or controlled `STOPPED`) when their parent
    concludes, while cancelling immediately on external `SIGTERM` / `host_stop` or
    `timeout_seconds <= 0` and preserving Python 3.13 cancellation propagation on return.
    """
    if subworkflow is not None:
        if completed:
            subworkflow.attached_close_event.set()
            subworkflow.notify_operator_interrupt()
        else:
            subworkflow.request_operator_stop(reason)
            subworkflow.attached_close_event.set()

    def _log_task_exception(task: asyncio.Task[SubworkflowResult]) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.warning(
                "Attached subworkflow task exited with error during stop (reason={}): {}: {}",
                reason,
                type(exc).__name__,
                exc,
            )

    if runner_task is None:
        return
    if runner_task.done():
        _log_task_exception(runner_task)
        return
    current = asyncio.current_task()
    initial_cancelling = current.cancelling() if current is not None else 0
    caller_cancelled_during_stop = False
    if subworkflow is not None and not _is_host_aborting(subworkflow) and timeout_seconds > 0.0:
        deadline = monotonic() + timeout_seconds
        while not runner_task.done() and not _is_host_aborting(subworkflow):
            remaining = deadline - monotonic()
            if remaining <= 0.0:
                break
            try:
                await asyncio.wait((runner_task,), timeout=remaining)
            except asyncio.CancelledError:
                if current is not None and current.cancelling() > initial_cancelling:
                    caller_cancelled_during_stop = True
    if not runner_task.done():
        runner_task.cancel()
        cancel_drain_budget = (
            min(timeout_seconds, _ATTACHED_SUBWORKFLOW_CANCEL_DRAIN_TIMEOUT_SECONDS)
            if timeout_seconds > 0.0
            else _ATTACHED_SUBWORKFLOW_CANCEL_DRAIN_TIMEOUT_SECONDS
        )
        cancel_deadline = monotonic() + max(0.05, cancel_drain_budget)
        while not runner_task.done():
            remaining = cancel_deadline - monotonic()
            if remaining <= 0.0:
                logger.warning(
                    "Attached subworkflow task did not exit within {:.2f}s after cancel "
                    "(reason={}); detaching to avoid blocking shutdown.",
                    cancel_drain_budget,
                    reason,
                )
                runner_task.add_done_callback(_log_task_exception)
                break
            try:
                await asyncio.wait((runner_task,), timeout=remaining)
            except asyncio.CancelledError:
                if current is not None and current.cancelling() > initial_cancelling:
                    caller_cancelled_during_stop = True
                if _is_host_aborting(subworkflow):
                    cancel_deadline = min(cancel_deadline, monotonic() + 0.5)
    if runner_task.done():
        _log_task_exception(runner_task)
    if caller_cancelled_during_stop or (
        current is not None and current.cancelling() > initial_cancelling
    ):
        raise asyncio.CancelledError()


async def stop_and_reclaim_attached_sidecar(
    *,
    parent: Any,
    subworkflow: _AttachedResidentSubworkflow | None,
    runner_task: asyncio.Task[SubworkflowResult] | None,
    subworkflow_name: str,
    reason: str,
) -> None:
    """Stop an attached sidecar subworkflow cleanly and reclaim its directory if zero history exists."""
    await stop_attached_subworkflow_task(
        subworkflow,
        runner_task,
        reason=reason,
    )
    await reclaim_disabled_subworkflow_if_empty(
        parent.session_directory,
        subworkflow_name,
        terminal_session_name=(
            parent.terminal_session_name if parent.active_workspace_id else None
        ),
    )


async def await_attached_subworkflow_startup[SubworkflowT: _AttachedResidentSubworkflow](
    *,
    sidecar_name: str,
    parent: _AttachedSubworkflowParent,
    runner_task: asyncio.Task[SubworkflowResult],
    ready_event: asyncio.Event,
    closing_event: asyncio.Event,
    subworkflow_getter: Callable[[], SubworkflowT | None],
    timeout_seconds: float = _ATTACHED_SUBWORKFLOW_STARTUP_TIMEOUT_SECONDS,
    allow_natural_completion: bool = False,
) -> SubworkflowT:
    """Await `ready_event` event-driven against parent/sidecar stop signals with lexical cleanup.

    Startup handshake:
        race `{ready_event, runner_task, closing_event, parent.stop_requested, parent.task.stop}`
            +-- `ready_event` & parent active --> return configured `SubworkflowT` (0 ms polling)
            +-- parent/sidecar stopping or caller cancelled
                --> cancel & drain unready `runner_task` --> raise `asyncio.CancelledError`
            +-- `runner_task` failed early while parent active
                --> propagate real startup exception (or `RuntimeError` on premature clean exit)
            +-- `timeout_seconds` elapsed while parent active
                --> cancel & drain hung `runner_task` --> raise `TimeoutError`
    """

    def _controller_or_parent_stopping() -> bool:
        if closing_event.is_set() or is_attached_parent_stopping(
            parent,
            allow_natural_completion=allow_natural_completion,
        ):
            return True
        sub_wf = subworkflow_getter()
        return bool(sub_wf is not None and sub_wf.attached_close_event.is_set())

    deadline = monotonic() + max(0.0, float(timeout_seconds))
    recorded = parent.task.recorded_stop
    watch_task_stop = not (
        allow_natural_completion
        and recorded is not None
        and getattr(recorded, "cause", None) == "condition"
    )

    while True:
        if (
            not _controller_or_parent_stopping()
            and ready_event.is_set()
            and not runner_task.done()
            and (ready_subworkflow := subworkflow_getter()) is not None
        ):
            return ready_subworkflow

        if _controller_or_parent_stopping():
            parent_completed = (
                parent.is_concluding_as_completed() and not parent.is_operator_host_stopping()
            )
            await stop_attached_subworkflow_task(
                subworkflow_getter(),
                runner_task,
                reason="Parent session stopping",
                completed=parent_completed,
                timeout_seconds=(
                    _ATTACHED_SUBWORKFLOW_STOP_TIMEOUT_SECONDS if parent_completed else 0.0
                ),
            )
            raise asyncio.CancelledError(
                f"Aborted `{sidecar_name}` startup because parent session is stopping."
            )

        if runner_task.done():
            if runner_task.cancelled():
                raise asyncio.CancelledError(f"`{sidecar_name}` startup task was cancelled.")
            runner_task.result()
            raise RuntimeError(f"`{sidecar_name}` exited before becoming ready.")

        remaining = deadline - monotonic()
        if remaining <= 0.0:
            break

        ready_wait = asyncio.create_task(ready_event.wait())
        close_wait = asyncio.create_task(closing_event.wait())
        parent_stop_wait = asyncio.create_task(parent.stop_requested.wait())
        signal_waiters: list[asyncio.Task[Any]] = [ready_wait, close_wait, parent_stop_wait]
        task_stop_wait: asyncio.Task[Any] | None = None
        if watch_task_stop:
            task_stop_wait = asyncio.create_task(parent.task.wait_for_stop())
            signal_waiters.append(task_stop_wait)
        try:
            done, _ = await asyncio.wait(
                {runner_task, *signal_waiters},
                timeout=remaining,
                return_when=asyncio.FIRST_COMPLETED,
            )
        except asyncio.CancelledError:
            parent_completed = (
                parent.is_concluding_as_completed() and not parent.is_operator_host_stopping()
            )
            await stop_attached_subworkflow_task(
                subworkflow_getter(),
                runner_task,
                reason="Parent session stopping",
                completed=parent_completed,
                timeout_seconds=(
                    _ATTACHED_SUBWORKFLOW_STOP_TIMEOUT_SECONDS if parent_completed else 0.0
                ),
            )
            raise
        finally:
            for waiter in signal_waiters:
                if not waiter.done():
                    waiter.cancel()
            await asyncio.gather(*signal_waiters, return_exceptions=True)

        if task_stop_wait is not None and task_stop_wait in done:
            # Stop re-subscribing once `wait_for_stop()` resolves (for example, a benign
            # natural-completion `"condition"` stop under `allow_natural_completion=True`
            # or closed task intake) so subsequent iterations wait cleanly until `deadline`.
            watch_task_stop = False
        if ready_wait in done and subworkflow_getter() is None and not runner_task.done():
            await asyncio.sleep(0.01)
        if not done:
            break

    await stop_attached_subworkflow_task(
        subworkflow_getter(),
        runner_task,
        reason=f"`{sidecar_name}` startup timed out",
        timeout_seconds=0.0,
    )
    raise TimeoutError(f"Timed out waiting for `{sidecar_name}` startup.")


# ----------------------------------------------------------------------
# Subworkflow launch staging, naming, and result assembly helpers
# ----------------------------------------------------------------------


def resolve_subworkflow_target(
    workflow: str | Path | type[BaseWorkflow],
) -> tuple[type[BaseWorkflow], str]:
    """Resolve `workflow` (built-in name, directory/file path, or class) to `(cls, spec)`."""
    from forersi.workflow_runtimes.base_workflow import (
        BaseWorkflow as RuntimeBaseWorkflow,
    )
    from forersi.workflow_runtimes.loader import (
        BUILTIN_WORKFLOWS_ROOT,
        canonicalize_workflow_spec,
        discover_builtin_workflows,
        load_workflow_class,
    )

    if isinstance(workflow, type) and issubclass(workflow, RuntimeBaseWorkflow):
        target_qual = f"{workflow.__module__}:{workflow.__qualname__}"
        builtins = discover_builtin_workflows()
        builtin_match = next(
            (key for key, decl in builtins.items() if decl.target == target_qual),
            None,
        )
        if builtin_match is not None:
            return workflow, builtin_match
        if workflow.workflow_package_dir is not None:
            pkg_dir = workflow.workflow_package_dir.expanduser().resolve()
            if not pkg_dir.is_relative_to(BUILTIN_WORKFLOWS_ROOT):
                return workflow, str(pkg_dir)
        if workflow.workflow_name in builtins:
            return workflow, workflow.workflow_name
        workflow_spec = (
            str(workflow.workflow_package_dir)
            if workflow.workflow_package_dir is not None
            else target_qual
        )
        return workflow, workflow_spec
    workflow_spec = canonicalize_workflow_spec(str(workflow))
    return load_workflow_class(workflow_spec), workflow_spec


def materialize_subworkflow_task(task: str | Path, *, subworkflow_directory: Path) -> Path:
    """Resolve `task` as an existing Markdown path or materialize inline Markdown into `runtime/`."""
    if isinstance(task, Path):
        task_path = task.expanduser().resolve()
        if not task_path.is_file():
            raise FileNotFoundError(f"Subworkflow task file does not exist: {task_path}")
        return task_path
    maybe_path = Path(task).expanduser()
    is_existing_file = False
    if "\n" not in task and len(task) <= 1024:
        with suppress(OSError):
            is_existing_file = maybe_path.is_file()
    if is_existing_file:
        return maybe_path.resolve()
    task_text = task.strip()
    if not task_text:
        raise ValueError("Subworkflow `task` must be a non-empty task string or file path.")
    task_path = subworkflow_directory / WorkflowConfig.RUNTIME_DIR_NAME / "subworkflow_task.md"
    task_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    write_private_text(task_path, task_text + "\n")
    return task_path


def derive_subworkflow_base_slug(
    workflow_name: str,
    *,
    requested_name: str | None = None,
    node_id: str | None = None,
) -> str:
    """Derive the canonical single-segment slug for a named, `node_id`-scoped, or default subworkflow."""
    raw_base = (
        requested_name.strip()
        if requested_name and requested_name.strip()
        else (f"node-{node_id}-{workflow_name}" if node_id else workflow_name)
    )
    return SUBWORKFLOW_SLUG_RE.sub("-", raw_base.lower()).strip("-") or "subworkflow"


def _allocate_subworkflow_name_locked(
    session_directory: Path,
    slug: str,
) -> str:
    """Reserve a collision-free directory under `<session>/subworkflows/` (caller holds lock)."""
    root = subworkflows_directory(session_directory)
    existing_names = {entry.name for entry in read_subworkflow_bindings(session_directory)}
    if root.is_dir():
        with suppress(OSError):
            existing_names.update(child.name for child in root.iterdir())
    candidate = slug
    seq = 2
    while True:
        if candidate not in existing_names:
            root.mkdir(mode=0o700, parents=True, exist_ok=True)
            try:
                (root / candidate).mkdir(mode=0o700, exist_ok=False)
                return candidate
            except FileExistsError:
                existing_names.add(candidate)
        candidate = f"{slug}-{seq}"
        seq += 1


def resolve_resumable_subworkflow_name(
    session_directory: Path,
    *,
    workflow_name: str,
    requested_name: str | None = None,
    node_id: str | None = None,
    resume: bool | None = None,
) -> tuple[str, bool]:
    """Resolve `(subworkflow_name, should_resume)` atomically under `_subworkflows_lock_path`."""
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    has_requested_name = bool(requested_name and requested_name.strip())
    slug = derive_subworkflow_base_slug(
        workflow_name,
        requested_name=requested_name,
        node_id=node_id,
    )
    with exclusive_file_lock(_subworkflows_lock_path(session_directory)):
        if (has_requested_name and resume is not False) or resume is True:
            candidate_dir = (subworkflows_directory(session_directory) / slug).resolve()
            wf_json = (
                candidate_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
            )
            if wf_json.is_file():
                observed: dict[str, object] | None = None
                with suppress(OSError, sqlite3.Error, ValueError, KeyError, TypeError):
                    observed = WorkflowRunner.read_workflow_session(candidate_dir)
                saved_state = str((observed or {}).get("state") or "").strip().lower()
                if resume is True or saved_state != WorkflowState.COMPLETED.value:
                    return slug, True
        if resume is True:
            raise ValueError(
                f"Cannot resume subworkflow {slug!r}: no saved runtime/workflow.json found."
            )
        return _allocate_subworkflow_name_locked(session_directory, slug), False


def allocate_subworkflow_name(
    session_directory: Path,
    *,
    workflow_name: str,
    requested_name: str | None = None,
    node_id: str | None = None,
) -> str:
    """Atomically reserve a collision-free single-segment directory under `<session>/subworkflows/`."""
    slug = derive_subworkflow_base_slug(
        workflow_name,
        requested_name=requested_name,
        node_id=node_id,
    )
    with exclusive_file_lock(_subworkflows_lock_path(session_directory)):
        return _allocate_subworkflow_name_locked(session_directory, slug)


def build_subworkflow_result(
    *,
    name: str,
    workflow_name: str,
    state: WorkflowState,
    subworkflow_directory: Path,
    node_id: str | None,
    summary: str,
    usage: SessionUsageSummary,
) -> SubworkflowResult:
    """Assemble `SubworkflowResult` with settled `mature_items` and output artifact paths."""
    from forersi.workflow_runtimes.exploration_pool import ExplorationPool

    mature_items: tuple[ExplorationItem, ...] = ()
    if (subworkflow_directory / "explorations" / "lineage.sqlite3").is_file():
        with suppress(OSError, sqlite3.Error, ValueError):
            mature_items = tuple(
                it
                for it in ExplorationPool(subworkflow_directory, read_only=True).list()
                if it.status == "mature"
            )
    report_file = subworkflow_directory / "report.md"
    kb_dir = subworkflow_directory / "knowledge"
    return SubworkflowResult(
        name=name,
        workflow_name=workflow_name,
        state=state,
        session_directory=subworkflow_directory,
        node_id=node_id,
        summary=summary,
        report_path=report_file if report_file.is_file() else None,
        knowledge_dir=kb_dir if kb_dir.is_dir() else None,
        mature_items=mature_items,
        usage=usage,
    )


def summarize_subworkflow_outcome(session_directory: Path, fallback_reason: str = "") -> str:
    """Extract a concise 1-line outcome summary from a subworkflow's pool and knowledge directory."""
    from forersi.workflow_runtimes.exploration_pool import ExplorationPool
    from forersi.workflow_runtimes.knowledge.store import KnowledgeStore

    latest_mature_summary = ""
    mature_count = 0
    db_file = session_directory / "explorations" / "lineage.sqlite3"
    if db_file.is_file():
        with suppress(OSError, sqlite3.Error, ValueError):
            items = ExplorationPool(session_directory, read_only=True).list()
            mature_items = [it for it in items if it.status == "mature"]
            mature_count = len(mature_items)
            if mature_items:
                chosen = mature_items[-1]
                raw_text = (chosen.analysis_summary or chosen.description or chosen.name).strip()
                first_line = next((ln.strip() for ln in raw_text.splitlines() if ln.strip()), "")
                latest_mature_summary = first_line[:160]

    kb_total = 0
    kb_root = session_directory / "knowledge"
    if kb_root.is_dir():
        with suppress(OSError, UnicodeError, ValueError):
            kb_total = len(
                KnowledgeStore(session_directory, package_roots=()).list_session(
                    include_companions=False
                )
            )

    if latest_mature_summary:
        return latest_mature_summary
    bits: list[str] = []
    if mature_count > 0:
        bits.append(f"{mature_count} mature")
    if kb_total > 0:
        bits.append(f"{kb_total} knowledge entries")
    if bits:
        return ", ".join(bits)
    return fallback_reason.strip()[:160]


def resolve_enclosing_parent_session_dir(session_directory: Path) -> Path | None:
    """Return `<parent_session>` when `session_directory` lives under `<parent_session>/subworkflows/<name>`."""
    resolved = session_directory.expanduser().resolve()
    parent_dir = resolved.parent
    if parent_dir.name != WorkflowConfig.SUBWORKFLOWS_DIR_NAME:
        return None
    enclosing = parent_dir.parent
    if any(
        (enclosing / marker).is_dir()
        for marker in (
            WorkflowConfig.RUNTIME_DIR_NAME,
            "explorations",
            "workspaces",
            "knowledge",
        )
    ):
        return enclosing
    return None


def resolve_root_owning_session_dir(session_directory: Path) -> Path:
    """Walk enclosing `<parent>/subworkflows/<name>` ancestors to return the root owning session."""
    resolved = session_directory.expanduser().resolve()
    candidate = resolved
    root = resolved
    while candidate.parent.name == WorkflowConfig.SUBWORKFLOWS_DIR_NAME:
        enclosing = candidate.parent.parent
        candidate = enclosing
        if any(
            (enclosing / marker).is_dir()
            for marker in (
                WorkflowConfig.RUNTIME_DIR_NAME,
                "explorations",
                "workspaces",
                "knowledge",
            )
        ):
            root = enclosing
    return root


def resolve_session_sibling_root(session_directory: Path) -> Path:
    """Return `<outputs>` sibling root by peeling arbitrary nested subworkflows to the root owning session."""
    return resolve_root_owning_session_dir(session_directory).parent


def read_persisted_session_references(session_directory: Path) -> tuple[str, ...]:
    """Return persisted `references[*].directory` (or `name`) values from `runtime/workflow.json`."""
    record_file = (
        session_directory.expanduser().resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.SESSION_RECORD_NAME
    )
    if not record_file.is_file():
        return ()
    try:
        payload = json.loads(record_file.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return ()
    raw_refs = payload.get("references") if isinstance(payload, dict) else None
    if not isinstance(raw_refs, list):
        return ()
    persisted: list[str] = []
    for entry in raw_refs:
        if not isinstance(entry, dict):
            continue
        target = str(entry.get("directory") or entry.get("name") or "").strip()
        if target:
            persisted.append(target)
    return tuple(persisted)


def clear_local_budget_constraints(constraints: TaskConstraints) -> TaskConstraints:
    """Return a budget-neutral copy of `constraints` so attached sidecars defer caps to their parent."""
    return constraints.model_copy(
        update={
            "time_budget": None,
            "token_budget": None,
            "cost_budget": None,
            "harness_budgets": {},
        }
    )


async def publish_attached_sidecar_submission(
    parent: Any,
    sub_wf: Any,
    *,
    new_submission: Any,
    constraints: Any,
) -> None:
    """Apply `new_submission` role quotas onto an attached sidecar (`role_quota_update` preserves explicit `0`)."""
    _ = constraints
    effective = sub_wf.effective_team_roles(new_submission.agent_team.roles)
    async with sub_wf.agent_scheduler.role_quota_update(
        effective,
        auto_compact_tokens=new_submission.agent_team.effective_auto_compact_tokens,
        elastic_slots=parent.config.elastic_slots,
    ):
        sub_wf.task.publish_task(new_submission)


def resolve_sidecar_target_session_dir(
    workflow: Any,
    *,
    persist_checkpoint: bool = True,
    fallback_own_session: bool = True,
) -> Path | None:
    """Resolve attached parent, `--reference`, enclosing parent, or checkpoint `target_session`."""
    from forersi.workflow_runtimes.monitoring.session_snapshot import (
        resolve_monitored_session_target,
    )

    if workflow.attached_parent is not None:
        return workflow.attached_parent.session_directory.resolve()
    own_dir = workflow.session_directory
    enclosing = resolve_enclosing_parent_session_dir(own_dir)
    sibling_root = resolve_session_sibling_root(own_dir)
    persisted_refs = read_persisted_session_references(own_dir) or tuple(
        r.strip() for r in workflow.config.references if r and r.strip()
    )
    ckpt = getattr(workflow, "checkpoint", None)
    resolved: Path | None = None
    if workflow.reference_sessions:
        _, _, resolved = resolve_monitored_session_target(
            sibling_root,
            str(workflow.reference_sessions[0].directory),
        )
    elif enclosing is not None and not persisted_refs:
        resolved = enclosing
    else:
        raw_target = (
            (getattr(ckpt, "target_session", None) or "").strip() if ckpt is not None else ""
        )
        if raw_target:
            _, _, cand = resolve_monitored_session_target(sibling_root, raw_target)
            if cand.is_dir() or not persisted_refs:
                resolved = cand
        if resolved is None and persisted_refs:
            _, _, resolved = resolve_monitored_session_target(sibling_root, persisted_refs[0])
    if resolved is not None:
        if persist_checkpoint and ckpt is not None and hasattr(ckpt, "target_session"):
            ckpt.target_session = str(resolved)
        return resolved
    return own_dir.resolve() if fallback_own_session else None


def resolve_target_session_prompts_dirs(
    target_dir: Path | None,
    *,
    exclude_workflow_name: str = "",
) -> tuple[Path, ...]:
    """Resolve a trusted built-in target session workflow's `prompts_dirs` from `workflow.json`."""
    if target_dir is None or not target_dir.is_dir():
        return ()
    wf_record = read_json_object(target_dir / WorkflowConfig.RUNTIME_DIR_NAME / "workflow.json")
    if not isinstance(wf_record, Mapping):
        return ()
    import pkgutil

    from forersi.workflow_runtimes.loader import discover_builtin_workflows

    builtins = discover_builtin_workflows()
    for key in ("workflow_spec", "workflow_name"):
        raw_spec = str(wf_record.get(key) or "").strip()
        if not raw_spec or (exclude_workflow_name and raw_spec == exclude_workflow_name):
            continue
        decl = builtins.get(raw_spec)
        if decl is None:
            continue
        try:
            wf_cls = pkgutil.resolve_name(decl.target)
        except Exception:
            continue
        if exclude_workflow_name and getattr(wf_cls, "workflow_name", "") == exclude_workflow_name:
            continue
        raw_dirs = getattr(wf_cls, "prompts_dirs", ()) or ()
        resolved = tuple(
            dict.fromkeys(Path(path).resolve() for path in raw_dirs if Path(path).is_dir())
        )
        if resolved:
            return resolved
    return ()


def subworkflows_directory(session_directory: Path) -> Path:
    """Return `<session_directory>/subworkflows` holding nested subworkflow session directories."""
    return session_directory.resolve() / WorkflowConfig.SUBWORKFLOWS_DIR_NAME


def subworkflows_record_path(session_directory: Path) -> Path:
    """Return `<session_directory>/runtime/subworkflows.json` storing explicit subworkflow bindings."""
    return (
        session_directory.resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.SUBWORKFLOWS_RECORD_NAME
    )


EPHEMERAL_DIR_NAME = "ephemeral_subagents"
SUBAGENT_SEQ = count(1)


async def delegate_subagent(
    prompt: RequiredText,
    harness: Literal["agy", "codex", "claude", "pi"] | None = None,
    model: str | None = None,
    effort: ReasoningEffort | None = None,
    working_directory: str | None = None,
    read_only: bool = True,
    timeout_seconds: int = DEFAULT_EPHEMERAL_TIMEOUT_SECONDS,
    max_cost_usd: float | None = None,
    *,
    caller: BaseAgent,
) -> dict[str, object]:
    """Run an isolated one-shot ephemeral subagent on `agy`, `codex`, `claude`, or `pi`.

    Defaults `harness` (and omitted `model`/`effort` on the same backend) to the calling agent's
    configured runtime and defaults `read_only=True` (enforced unconditionally for read-only roles
    such as `Checker` and `Watchdog`). Prefer your CLI's native subagent tool for same-family
    work; use `delegate_subagent` when invoking another model family or overriding backend/model.
    Counts toward `max_subagents`, enforces accessible directory boundaries and session stop/quota
    gates, cancels cleanly if the parent turn is preempted/reset/closed, and attributes token/cost
    usage to the entry-snapshotted exploration nodes.
    """
    from mcp.server.mcpserver.exceptions import ToolError

    from forersi.utils.process import shield_async_cleanup

    if timeout_seconds < 1:
        raise ToolError("timeout_seconds must be at least 1 second.")
    if max_cost_usd is not None and (
        isinstance(max_cost_usd, bool) or not math.isfinite(max_cost_usd) or max_cost_usd <= 0.0
    ):
        raise ToolError("max_cost_usd must be a positive finite USD amount.")
    workflow = caller.base_workflow
    budget_workflow = workflow.team_root_workflow()
    if (
        workflow.shutting_down
        or budget_workflow.shutting_down
        or caller.agent_runtime.closed
        or bool(getattr(workflow, "_silent_operator_pause", False))
        or bool(getattr(budget_workflow, "_silent_operator_pause", False))
    ):
        raise ToolError(
            f"Cannot invoke delegate_subagent for {caller.get_full_name()}: "
            "session or agent runtime is stopping or pausing."
        )
    local_task = workflow._task_store()
    budget_task = budget_workflow._task_store()
    attached_parent = workflow._attached_parent()
    parent_task = attached_parent._task_store() if attached_parent is not None else None
    if (
        (local_task is not None and local_task.should_stop)
        or (budget_task is not None and budget_task.should_stop)
        or (parent_task is not None and parent_task.should_stop)
    ):
        raise ToolError(
            "Session budget or stop condition reached; cannot launch `delegate_subagent`."
        )

    caller_cfg = caller.agent_runtime.agent_config
    requested_harness = harness if harness is not None else caller_cfg.harness
    try:
        canonical = canonical_harness_name(requested_harness)
    except ValueError as error:
        raise ToolError(str(error)) from error
    runtime_class = get_agent_runtime_class(canonical)
    if not runtime_class.supports_ephemeral_subagent:
        raise ToolError(
            f"Harness {requested_harness!r} does not expose a headless ephemeral subagent mode; "
            "pass `harness='agy'`, `'codex'`, `'claude'`, or `'pi'`."
        )
    if max_cost_usd is not None and not runtime_class.supports_ephemeral_budget:
        raise ToolError(
            f"Harness {canonical!r} does not support mid-run `max_cost_usd` enforcement."
        )

    clean_model = model.strip() if model and model.strip() else None
    effective_effort = effort
    if harness is None:
        if clean_model is None and caller_cfg.model and caller_cfg.model.strip():
            clean_model = caller_cfg.model.strip()
        if effective_effort is None:
            effective_effort = caller_cfg.effort

    for sched in (caller.agent_scheduler, budget_workflow.agent_scheduler):
        if canonical in sched.exhausted_harnesses:
            reason = sched.exhausted_harnesses[canonical]
            raise ToolError(
                f"Target subagent harness {canonical!r} is currently quota-exhausted: {reason}"
            )
        if sched.is_pair_exhausted(canonical, clean_model):
            reason = sched.exhaustion_ledger.reason_for(canonical, clean_model) or "quota exhausted"
            raise ToolError(
                f"Target subagent ({canonical}, {clean_model or 'default'}) is currently quota-exhausted: {reason}"
            )

    allowed_roots = tuple(
        dict.fromkeys(
            (
                *caller.agent_runtime.accessible_directories(),
                caller.agent_runtime.agent_working_directory.resolve(),
                caller.base_workflow.agent_working_directory.resolve(),
            )
        )
    )
    cwd = (
        Path(working_directory).expanduser().resolve()
        if working_directory
        else caller.base_workflow.agent_working_directory.resolve()
    )
    if not cwd.is_dir():
        raise ToolError(f"working_directory does not exist or is not a directory: {cwd}")
    if not any(cwd.is_relative_to(root) for root in allowed_roots):
        raise ToolError(f"working_directory {cwd} is outside this agent's accessible directories.")

    effective_read_only = True if caller.enforces_read_only_subagents() else bool(read_only)
    session_root = caller.base_workflow.session_directory.resolve()
    from forersi.workflow_runtimes.evaluation.report import (
        _is_private_eval_path,
        private_eval_directory_for_session,
    )

    private_eval_roots = (
        private_eval_directory_for_session(session_root).resolve(),
        (session_root / WorkflowConfig.RUNTIME_DIR_NAME / "private_eval").resolve(),
    )
    caller_role = str(getattr(caller, "role_name", "") or "").strip().lower()
    if caller_role not in {"resourcemanager", "experimenter", "checker", "watchdog"} and (
        any(cwd.is_relative_to(priv_root) for priv_root in private_eval_roots)
        or _is_private_eval_path(str(cwd))
    ):
        raise ToolError(f"working_directory {cwd} targets a restricted private evaluation path.")
    scope_root = (
        cwd
        if (working_directory and cwd.is_relative_to(session_root))
        else caller.base_workflow.context_scope_root
    )
    # Snapshot node attribution at entry so parent transitions never misattribute child spend.
    bound_node_ids = tuple(caller.active_usage_node_ids() or caller.temporary_bound_node_ids)

    short_harness = runtime_class.harness_name

    # Enforce session, coupled outer+inner, and per-harness budgets anchored on the root workflow
    # (so attached sidecars never bypass parent budgets or silent pause gates).
    # Strictly keep `--pause-after-cost` invisible: never surface operator pause USD thresholds.
    from forersi.workflow_runtimes.monitoring.budget_pacing import (
        compute_exhausted_harness_budgets,
        read_operator_pause_state,
        resolve_effective_session_budget_and_usage,
    )

    budget_session_root = budget_workflow.session_directory.resolve()
    active_secs = (
        float(budget_task.elapsed_seconds)
        if budget_task is not None
        else (float(local_task.elapsed_seconds) if local_task is not None else None)
    )

    def _read_effective_budget_and_pause() -> tuple[Any, Any]:
        from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

        eff_snap = resolve_effective_session_budget_and_usage(
            budget_session_root,
            own_usage=budget_workflow.usage_ledger.cached_summary,
            active_seconds=active_secs,
        )
        pause_dirs: list[Path] = [budget_session_root]
        if eff_snap.is_coupled:
            for extra_dir in (
                eff_snap.authoritative_session_directory,
                eff_snap.outer_session_directory,
            ):
                if extra_dir is None:
                    continue
                resolved_extra = extra_dir.resolve()
                if resolved_extra in pause_dirs:
                    continue
                outer_rec = WorkflowRunner.read_workflow_session(resolved_extra)
                if (
                    outer_rec is not None
                    and str(outer_rec.get("state") or "").strip().lower()
                    == WorkflowState.RUNNING.value
                ):
                    pause_dirs.append(resolved_extra)
        matched_pause = None
        for pause_dir in pause_dirs:
            cand = read_operator_pause_state(pause_dir)
            if cand is not None:
                matched_pause = cand
                if cand.triggered or eff_snap.combined_usage.total.cost_usd >= cand.target_cost_usd:
                    break
        return eff_snap, matched_pause

    eff, pause_state = await asyncio.to_thread(_read_effective_budget_and_pause)
    budgets = eff.budgets
    combined = eff.combined_usage
    if pause_state is not None and (
        pause_state.triggered or combined.total.cost_usd >= pause_state.target_cost_usd
    ):
        budget_workflow.notify_usage_listeners(eff.own_usage)
        raise ToolError("Session is stopping or pausing; cannot launch `delegate_subagent`.")
    if budgets.cost_budget is not None and combined.total.cost_usd >= budgets.cost_budget:
        budget_workflow.notify_usage_listeners(eff.own_usage)
        raise ToolError("Session cost budget reached; cannot launch `delegate_subagent`.")
    if budgets.token_budget is not None and combined.total.total_tokens >= budgets.token_budget:
        budget_workflow.notify_usage_listeners(eff.own_usage)
        raise ToolError("Session token budget reached; cannot launch `delegate_subagent`.")
    if budgets.time_budget is not None and eff.effective_elapsed_seconds >= budgets.time_budget:
        budget_workflow.notify_usage_listeners(eff.own_usage)
        raise ToolError("Session time budget reached; cannot launch `delegate_subagent`.")
    exhausted_caps = compute_exhausted_harness_budgets(
        budgets,
        combined,
        combined=eff.is_coupled,
    )
    if canonical in exhausted_caps:
        handle_exhausted = getattr(budget_workflow, "handle_harness_budget_exhausted", None)
        if callable(handle_exhausted):
            budget_workflow.notify_usage_listeners(eff.own_usage)
        raise ToolError(
            f"Per-harness budget reached on {canonical!r}; cannot launch `delegate_subagent`."
        )

    remaining_cost_caps: list[float] = []
    if budgets.cost_budget is not None:
        remaining_cost_caps.append(max(0.0, budgets.cost_budget - combined.total.cost_usd))
    if (harness_cap := budgets.harness_budgets.get(canonical)) is not None and (
        harness_cap.cost_budget is not None
    ):
        from forersi.agent_runtimes.usage.store import normalize_harness_usage_map

        h_usage = normalize_harness_usage_map(combined.by_harness).get(canonical)
        h_spent = h_usage.cost_usd if h_usage is not None else 0.0
        remaining_cost_caps.append(max(0.0, harness_cap.cost_budget - h_spent))
    remaining_budget_usd = min(remaining_cost_caps) if remaining_cost_caps else None
    ephemeral_max_cost_usd = (
        remaining_budget_usd
        if (
            remaining_budget_usd is not None
            and runtime_class.supports_ephemeral_budget
            and (clean_model is None or resolve_model_pricing(clean_model) is not None)
        )
        else None
    )

    if not await runtime_class.ensure_ephemeral_standby(
        model=clean_model,
        session_dir=session_root,
    ):
        if any(
            member.agent_runtime.harness_name == short_harness
            for workgroup in caller.base_workflow.workgroups.values()
            for member in workgroup.agents.values()
        ):
            caller.base_workflow.set_harness_auth_required(short_harness, True)
        raise ToolError(
            f"Target subagent harness {canonical!r} is not installed or signed in on this host"
            + (f" for model {clean_model!r}." if clean_model else ".")
        )
    executable = await runtime_class.ensure_installed()

    effective_max_cost_usd = (
        min(max_cost_usd, ephemeral_max_cost_usd)
        if (max_cost_usd is not None and ephemeral_max_cost_usd is not None)
        else (max_cost_usd if max_cost_usd is not None else ephemeral_max_cost_usd)
    )
    started_at = monotonic()
    cancelled_partial: list[EphemeralSubagentResult] = []

    async def _run_tracked() -> EphemeralSubagentResult:
        async with caller.acquire_subagent_slot(wait_timeout=float(timeout_seconds)):
            remaining_timeout = float(timeout_seconds) - (monotonic() - started_at)
            if remaining_timeout <= 0.0:
                raise ToolError(
                    f"Ephemeral `{short_harness}` subagent timed out after {timeout_seconds}s "
                    "while waiting for a subagent slot."
                )
            return await runtime_class.run_ephemeral_subagent_with_failover(
                executable,
                prompt=prompt,
                cwd=cwd,
                model=clean_model,
                effort=effective_effort,
                timeout_seconds=remaining_timeout,
                extra_directories=caller.agent_runtime.accessible_directories(),
                skill_directories=caller.mounted_skill_directories(),
                read_only=effective_read_only,
                max_cost_usd=effective_max_cost_usd,
                auto_compact_tokens=caller.agent_runtime.agent_config.auto_compact_tokens,
                context_scope_root=scope_root,
                session_dir=session_root,
                on_partial_usage=cancelled_partial.append,
            )

    subagent_task: asyncio.Task[EphemeralSubagentResult] = asyncio.create_task(_run_tracked())
    caller.active_ephemeral_tasks.add(subagent_task)
    subagent_task.add_done_callback(caller.active_ephemeral_tasks.discard)
    try:
        result = await subagent_task
    except asyncio.CancelledError:
        current = asyncio.current_task()
        outer_cancelled = current is not None and current.cancelling() > 0
        if not subagent_task.done():
            subagent_task.cancel()
        await asyncio.gather(subagent_task, return_exceptions=True)
        if cancelled_partial:
            await shield_async_cleanup(
                asyncio.to_thread(
                    record_ephemeral_subagent_usage,
                    caller,
                    cancelled_partial[-1],
                    node_ids=bound_node_ids,
                )
            )
        if outer_cancelled:
            raise
        raise ToolError(
            "Subagent was cancelled because the parent turn was preempted, reset, or closed."
        ) from None
    except ToolError as error:
        if isinstance(error, EphemeralSubagentError) and error.partial_result is not None:
            await asyncio.to_thread(
                record_ephemeral_subagent_usage,
                caller,
                error.partial_result,
                node_ids=bound_node_ids,
            )
        _, is_auth_fault = classify_profile_quota_or_auth_fault(str(error))
        if is_auth_fault:
            caller.base_workflow.set_harness_auth_required(short_harness, True)
        raise

    if not result.timed_out:
        caller.base_workflow.set_harness_auth_required(short_harness, False)

    transcript_path = await asyncio.to_thread(
        write_ephemeral_audit_log,
        caller,
        prompt=prompt,
        cwd=cwd,
        result=result,
        timeout_seconds=timeout_seconds if result.timed_out else None,
    )
    call_usage = await asyncio.to_thread(
        record_ephemeral_subagent_usage,
        caller,
        result,
        node_ids=bound_node_ids,
    )
    if result.budget_exceeded and max_cost_usd is None:
        raise ToolError(
            f"Ephemeral `{result.harness}` subagent stopped because the session cost budget was "
            f"reached; partial transcript saved to {transcript_path}."
        )
    if result.timed_out:
        raise ToolError(
            f"Ephemeral `{result.harness}` subagent timed out after {timeout_seconds}s; "
            f"partial transcript saved to {transcript_path}."
        )
    # Single-owner MCP output folding happens in `BaseAgent.observe_tool_submission`;
    # do not pre-fold here so oversized text is never spilled twice into `tool_outputs/`.
    payload: dict[str, object] = {
        "harness": result.harness,
        "model": result.model,
        "read_only": effective_read_only,
        "output": result.output,
        "total_tokens": call_usage.total_tokens,
        "transcript_path": str(transcript_path),
    }
    if result.budget_exceeded:
        payload["budget_exceeded"] = True
    return payload


def record_ephemeral_subagent_usage(
    caller: BaseAgent,
    result: EphemeralSubagentResult,
    *,
    node_ids: tuple[str, ...] | None = None,
) -> TokenUsage:
    """Fold `result` into `<session>/runtime/usage.json` and `caller`'s snapshotted `usage_ledger` nodes."""
    input_tokens = max(0, result.input_tokens)
    cache_read_tokens = max(0, result.cache_read_tokens)
    cache_write_tokens = max(0, result.cache_write_tokens)
    output_tokens = max(0, result.output_tokens)
    total_tokens = input_tokens + cache_read_tokens + cache_write_tokens + output_tokens
    has_provider_cost = result.provider_cost_usd is not None and result.provider_cost_usd > 0.0
    has_accumulated_cost = (
        result.accumulated_cost_usd is not None and result.accumulated_cost_usd > 0.0
    )
    if total_tokens == 0 and not has_provider_cost and not has_accumulated_cost:
        return TokenUsage()

    clean_model = result.model.strip() if result.model and result.model.strip() else None
    model_label = clean_model or f"{result.harness}:default"
    if has_provider_cost:
        assert result.provider_cost_usd is not None
        cost_usd, is_priced = float(result.provider_cost_usd), True
    elif result.accumulated_cost_usd is not None:
        cost_usd, is_priced = float(result.accumulated_cost_usd), bool(result.is_priced)
    else:
        overrides = load_pricing_overrides()
        cost_usd, is_priced = estimate_call_cost(
            clean_model,
            input_tokens=input_tokens,
            cache_read_tokens=cache_read_tokens,
            cache_write_tokens=cache_write_tokens,
            cache_write_1h_tokens=result.cache_write_1h_tokens,
            output_tokens=output_tokens,
            peak_input_tokens=result.peak_input_tokens,
            provider_cost_usd=result.provider_cost_usd,
            custom_pricing=overrides,
        )
    call_usage = TokenUsage(
        turns=1,
        input_tokens=input_tokens,
        cache_read_tokens=cache_read_tokens,
        cache_write_tokens=cache_write_tokens,
        output_tokens=output_tokens,
        cost_usd=cost_usd,
        priced_tokens=total_tokens if is_priced else 0,
        unpriced_tokens=0 if is_priced else total_tokens,
    )
    effective_node_ids = node_ids if node_ids is not None else tuple(caller.active_usage_node_ids())
    caller.base_workflow.record_ephemeral_member_usage(
        caller,
        harness=result.harness,
        model_label=model_label,
        call_usage=call_usage,
        node_ids=effective_node_ids,
    )
    return call_usage


def write_ephemeral_audit_log(
    caller: BaseAgent,
    *,
    prompt: str,
    cwd: Path,
    result: EphemeralSubagentResult,
    timeout_seconds: int | None = None,
) -> Path:
    """Persist a readable Markdown audit record for an ephemeral subagent invocation."""
    seq = next(SUBAGENT_SEQ)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    log_dir = caller.base_workflow.runtime_directory / EPHEMERAL_DIR_NAME
    log_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = log_dir / f"{stamp}-{seq:04d}-{caller.agent_name}-{result.harness}.md"
    if timeout_seconds is not None:
        status_line = f"- Status: `[TIMED OUT after {timeout_seconds}s]`\n"
    elif result.budget_exceeded:
        status_line = "- Status: `[BUDGET EXCEEDED]`\n"
    else:
        status_line = "- Status: `completed`\n"
    body = (
        f"# Ephemeral Subagent ({result.harness})\n\n"
        f"- Caller: `{caller.get_full_name()}` ({caller.role_name})\n"
        f"- Model: `{result.model or 'default'}`\n"
        f"{status_line}"
        f"- Working directory: `{cwd}`\n\n"
        f"## Prompt\n\n{prompt.strip()}\n\n"
        f"## Output\n\n{result.output.strip()}\n"
    )
    write_private_text(path, body)
    return path
