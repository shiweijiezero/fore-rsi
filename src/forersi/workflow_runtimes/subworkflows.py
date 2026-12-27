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
import re
import sqlite3
from collections.abc import Callable, Coroutine, Mapping
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING, Any, Protocol

from forersi.config import WorkflowConfig
from forersi.utils.paths import remove_directory_tree, write_private_text
from forersi.workflow_runtimes.run_state import WorkflowState

if TYPE_CHECKING:
    from forersi.agent_runtimes.usage import SessionUsageSummary
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow
    from forersi.workflow_runtimes.exploration_pool import ExplorationItem

__all__ = [
    "SubworkflowBinding",
    "SubworkflowResult",
    "await_attached_subworkflow_startup",
    "build_subworkflow_result",
    "discover_session_subworkflows",
    "is_attached_parent_stopping",
    "materialize_subworkflow_task",
    "read_persisted_session_references",
    "reclaim_disabled_subworkflow_if_empty",
    "remove_subworkflow_binding",
    "resolve_enclosing_parent_session_dir",
    "resolve_resumable_subworkflow_name",
    "resolve_root_owning_session_dir",
    "resolve_session_sibling_root",
    "resolve_subworkflow_target",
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
            observed_info: dict[str, object] | None = None
            with suppress(OSError, sqlite3.Error, ValueError, KeyError, TypeError):
                observed_info = WorkflowRunner.read_workflow_session(child)
            live_state = (
                str(
                    (observed_info or {}).get("state")
                    or raw_record.get("state")
                    or WorkflowState.UNKNOWN.value
                )
                .strip()
                .lower()
            )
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
            summary = (prior.summary if prior and prior.summary else "") or str(
                raw_record.get("stop_reason") or ""
            ).strip()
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
    """Read persisted `SubworkflowBinding` entries from `<session>/runtime/subworkflows.json`."""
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
        ):
            resolved_dir = local_fallback
        else:
            resolved_dir = Path(raw_dir).expanduser().resolve()
        if resolved_dir == session_root:
            continue
        wf_name = str(
            entry.get("workflow_name") or ""
        ).strip() or WorkflowRunner.infer_saved_workflow_name(resolved_dir, entry)
        raw_nid = entry.get("node_id")
        node_id = str(raw_nid).strip() if raw_nid is not None and str(raw_nid).strip() else None
        state = str(entry.get("state") or WorkflowState.UNKNOWN.value).strip().lower()
        summary = str(entry.get("summary") or "").strip()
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


def upsert_subworkflow_binding(
    session_directory: Path,
    binding: SubworkflowBinding,
) -> None:
    """Insert or update `binding` by `name` inside `<session>/runtime/subworkflows.json`."""
    record_file = subworkflows_record_path(session_directory)
    existing = list(read_subworkflow_bindings(session_directory))
    replaced = False
    for idx, item in enumerate(existing):
        if item.name == binding.name:
            existing[idx] = binding
            replaced = True
            break
    if not replaced:
        existing.append(binding)
    serialized = {
        "subworkflows": [
            {
                "name": item.name,
                "workflow_name": item.workflow_name,
                "directory": str(item.directory),
                "node_id": item.node_id,
                "state": item.state,
                "summary": item.summary,
            }
            for item in existing
        ]
    }
    record_file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    write_private_text(record_file, json.dumps(serialized, ensure_ascii=False, indent=2) + "\n")


def remove_subworkflow_binding(session_directory: Path, name: str) -> None:
    """Remove `name` from `<session>/runtime/subworkflows.json`, unlinking the file if empty."""
    clean_name = name.strip()
    if not clean_name:
        return
    record_file = subworkflows_record_path(session_directory)
    if not record_file.is_file():
        return
    remaining = [
        item for item in read_subworkflow_bindings(session_directory) if item.name != clean_name
    ]
    if not remaining:
        with suppress(OSError):
            record_file.unlink(missing_ok=True)
        return
    serialized = {
        "subworkflows": [
            {
                "name": item.name,
                "workflow_name": item.workflow_name,
                "directory": str(item.directory),
                "node_id": item.node_id,
                "state": item.state,
                "summary": item.summary,
            }
            for item in remaining
        ]
    }
    write_private_text(record_file, json.dumps(serialized, ensure_ascii=False, indent=2) + "\n")


def subworkflow_has_recorded_history(subworkflow_directory: Path) -> bool:
    """Return `True` when `subworkflow_directory` owns saved transcripts, spend, or published outputs."""
    from forersi.agent_runtimes.saved_transcript import discover_saved_members
    from forersi.agent_runtimes.usage import read_saved_session_usage
    from forersi.workflow_runtimes.exploration_pool import ExplorationPool
    from forersi.workflow_runtimes.knowledge_store import KnowledgeStore
    from forersi.workflow_runtimes.watchdog_reports import WatchdogReports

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
    durations_file = (
        resolved
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "review_durations.jsonl"
    )
    with suppress(OSError):
        if durations_file.is_file() and durations_file.stat().st_size > 0:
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
                for counter_key in ("review_number", "verification_number", "curation_turn_number"):
                    val = ckpt.get(counter_key)
                    if isinstance(val, int) and not isinstance(val, bool) and val > 0:
                        return True
                for list_key in ("processed_node_ids", "retired_records"):
                    raw_col = ckpt.get(list_key)
                    if raw_col:
                        return True
    kb_root = resolved / "knowledge"
    if kb_root.is_dir():
        with suppress(OSError, UnicodeError, ValueError):
            if KnowledgeStore(resolved, package_roots=()).list_session():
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
    from forersi.workflow_runtimes.session_location import (
        cleanup_session_agent_working_directories,
        is_isolated_session_cwd,
    )
    from forersi.workflow_runtimes.sidebar_panes import evict_inner_subworkflow_panes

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
    concludes, while cancelling immediately on external `SIGTERM` / `.stop-<pid>` or
    `timeout_seconds <= 0` and preserving Python 3.13 cancellation propagation on return.
    """
    if subworkflow is not None:
        if completed:
            subworkflow.attached_close_event.set()
            subworkflow.notify_operator_interrupt()
        else:
            subworkflow.request_operator_stop(reason)
            subworkflow.attached_close_event.set()
    if runner_task is None:
        return
    if runner_task.done():
        if not runner_task.cancelled():
            _ = runner_task.exception()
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
        while not runner_task.done():
            try:
                await asyncio.wait((runner_task,))
            except asyncio.CancelledError:
                if current is not None and current.cancelling() > initial_cancelling:
                    caller_cancelled_during_stop = True
    if runner_task.done() and not runner_task.cancelled():
        _ = runner_task.exception()
    if caller_cancelled_during_stop or (
        current is not None and current.cancelling() > initial_cancelling
    ):
        raise asyncio.CancelledError()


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

    if (
        not _controller_or_parent_stopping()
        and ready_event.is_set()
        and not runner_task.done()
        and (ready_subworkflow := subworkflow_getter()) is not None
    ):
        return ready_subworkflow

    ready_wait = asyncio.create_task(ready_event.wait())
    close_wait = asyncio.create_task(closing_event.wait())
    parent_stop_wait = asyncio.create_task(parent.stop_requested.wait())
    signal_waiters: list[asyncio.Task[Any]] = [ready_wait, close_wait, parent_stop_wait]
    recorded = parent.task.recorded_stop
    if not (
        allow_natural_completion
        and recorded is not None
        and getattr(recorded, "cause", None) == "condition"
    ):
        signal_waiters.append(asyncio.create_task(parent.task.wait_for_stop()))
    try:
        await asyncio.wait(
            {runner_task, *signal_waiters},
            timeout=timeout_seconds,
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
        if builtin_match is None and workflow.workflow_name in builtins:
            builtin_match = workflow.workflow_name
        workflow_spec = builtin_match or (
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


def resolve_resumable_subworkflow_name(
    session_directory: Path,
    *,
    workflow_name: str,
    requested_name: str | None = None,
    node_id: str | None = None,
    resume: bool | None = None,
) -> tuple[str, bool]:
    """Resolve `(subworkflow_name, should_resume)` so named, `node_id`-scoped, or `resume=True` runs resume in place."""
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    has_requested_name = bool(requested_name and requested_name.strip())
    slug = derive_subworkflow_base_slug(
        workflow_name,
        requested_name=requested_name,
        node_id=node_id,
    )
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
    return (
        allocate_subworkflow_name(
            session_directory,
            workflow_name=workflow_name,
            requested_name=requested_name,
            node_id=node_id,
        ),
        False,
    )


def allocate_subworkflow_name(
    session_directory: Path,
    *,
    workflow_name: str,
    requested_name: str | None = None,
    node_id: str | None = None,
) -> str:
    """Choose a collision-free single-segment directory name under `<session>/subworkflows/`."""
    slug = derive_subworkflow_base_slug(
        workflow_name,
        requested_name=requested_name,
        node_id=node_id,
    )
    root = subworkflows_directory(session_directory)
    existing_names = {entry.name for entry in read_subworkflow_bindings(session_directory)}
    if root.is_dir():
        with suppress(OSError):
            existing_names.update(child.name for child in root.iterdir())
    if slug not in existing_names:
        return slug
    seq = 2
    while f"{slug}-{seq}" in existing_names:
        seq += 1
    return f"{slug}-{seq}"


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
    from forersi.workflow_runtimes.knowledge_store import KnowledgeStore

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
            kb_total = len(KnowledgeStore(session_directory, package_roots=()).list_session())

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
    """Return `<outputs>` sibling root (`<enclosing_parent>.parent` for subworkflows, else `session_directory.parent`)."""
    enclosing = resolve_enclosing_parent_session_dir(session_directory)
    return (
        enclosing.parent
        if enclosing is not None
        else session_directory.expanduser().resolve().parent
    )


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
