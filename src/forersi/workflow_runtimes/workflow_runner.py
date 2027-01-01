# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Supervise one workflow session's host process, MCP server, and `runtime/workflow.json` state."""

import asyncio
import json
import math
import os
import sqlite3
import sys
import time
from collections.abc import Callable, Collection, Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING, cast
from uuid import uuid4

import psutil
from loguru import logger

from forersi.config import (
    AgentConfig,
    Config,
    ReasoningEffort,
    WorkflowConfig,
)
from forersi.sessions.location import (
    cleanup_session_agent_working_directories,
    clear_host_heartbeat,
    find_live_foreign_host_heartbeat_in_tree,
    is_directory_usable_for_cache,
    is_foreign_os_path,
    is_inside,
    is_relocated_session_directory,
    live_foreign_host_heartbeat,
    read_session_workflow_record,
    rebase_task_file_path,
    rebase_workflow_spec,
    resolve_session_path,
    split_workflow_spec_class_suffix,
    to_session_relative_path,
    write_host_heartbeat,
)
from forersi.sessions.portability import (
    inspect_cli_session_target,
    rebase_relocated_session_directory,
)
from forersi.sessions.snapshots import (
    snapshot_portable_session_assets,
)
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    exclusive_file_lock,
    read_json_object,
    remove_directory_tree,
    resolve_project_path,
    write_private_text,
)
from forersi.utils.process import process_create_time, terminate_local_pid_tree_sync
from forersi.utils.terminal import terminal_socket_path
from forersi.workflow_runtimes.base_workflow import ReferenceSession
from forersi.workflow_runtimes.loader import (
    archive_prior_session_workflow,
    canonicalize_workflow_spec,
)
from forersi.workflow_runtimes.subworkflows import (
    resolve_enclosing_parent_session_dir,
    resolve_session_sibling_root,
)
from forersi.workflow_runtimes.types import TurnErrorCategory, WorkflowState

if TYPE_CHECKING:
    from forersi.agent_runtimes.tools.tool_mcp import ToolMcpHost
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow

__all__ = [
    "WorkflowRunner",
]


class WorkflowRunner:
    """Supervise startup, execution, cooperative stop, and state persistence for one workflow.

    Owned by the detached host (`forersi.sessions.host`); static inspection and stop/delete
    methods are called by `forersi.sessions.manager` and `WorkProgressApp`.
    """

    def __init__(
        self,
        workflow_class: type["BaseWorkflow"],
        workflow_config: WorkflowConfig,
        session_name: str | None,
        output_dir: Path,
        *,
        cache_dir: Path | None = None,
        resume: bool = False,
        standby: bool = False,
        workflow_spec: str | None = None,
        shared_tool_mcp_host: "ToolMcpHost | None" = None,
        parent_node_id: str | None = None,
        override_references: bool = False,
        elastic_slots_configured: bool = False,
        drain_on_budget_configured: bool = False,
        cli_cost_budget: float | None = None,
        cli_time_budget: float | None = None,
    ) -> None:
        """Bind `<output_dir>/<session_name>/runtime/workflow.json` and instantiate `workflow_class`."""
        self.session_name = (
            session_name if session_name is not None else Config.DEFAULT_SESSION_NAME
        )
        self.session_dir = self.session_directory(output_dir, self.session_name).resolve()
        self.record_path = self.session_record_path(output_dir, self.session_name).resolve()
        self.resume = resume
        self.prior_state: WorkflowState | None = None
        self.workflow_spec = workflow_spec or workflow_config.workflow_name
        self.initial_record_written = False
        self._startup_snapshot_task: asyncio.Task[None] | None = None
        self.owns_mcp_host = shared_tool_mcp_host is None
        self.parent_node_id = (
            parent_node_id.strip() if parent_node_id and parent_node_id.strip() else None
        )
        self.working_directory = Path.cwd().resolve()
        resolved_cache = (
            cache_dir.resolve() if cache_dir is not None else resolve_project_path(Path("./cache"))
        )
        saved_reason: object = None
        saved_error_category: object = None
        if not resume:
            if self.record_path.exists():
                raise ValueError(
                    f"Session {self.session_name!r} already exists; use 'forersi resume' or choose a new session name."
                )
            self.reference_sessions = self.resolve_reference_sessions(
                workflow_config.references,
                output_dir,
                cache_dir=resolved_cache,
            )
        else:
            if not self.record_path.is_file():
                raise FileNotFoundError(f"Session {self.session_name!r} does not exist.")
            enclosing_parent = resolve_enclosing_parent_session_dir(self.session_dir)
            sibling_output_dir = (
                enclosing_parent.parent.resolve()
                if enclosing_parent is not None
                else output_dir.resolve()
            )
            rebase_relocated_session_directory(
                self.session_dir,
                output_dir=sibling_output_dir,
                cache_dir=cache_dir,
            )
            record = json.loads(self.record_path.read_text(encoding="utf-8"))
            if not elastic_slots_configured and isinstance(record.get("elastic_slots"), bool):
                workflow_config.elastic_slots = bool(record["elastic_slots"])
            if not drain_on_budget_configured and isinstance(record.get("drain_on_budget"), bool):
                workflow_config.drain_on_budget = bool(record["drain_on_budget"])
            if override_references and workflow_config.references:
                self.reference_sessions = self.resolve_reference_sessions(
                    workflow_config.references,
                    output_dir,
                    cache_dir=resolved_cache,
                )
            else:
                self.reference_sessions = parse_saved_reference_sessions(
                    record.get("references"),
                    output_dir=sibling_output_dir,
                    session_root=self.session_dir.resolve(),
                )
            if (
                isinstance(saved_working_dir := record.get("working_directory"), str)
                and saved_working_dir
            ):
                candidate_working_dir = resolve_session_path(self.session_dir, saved_working_dir)
                if candidate_working_dir is not None and candidate_working_dir.is_dir():
                    self.working_directory = candidate_working_dir.resolve()
            if (
                cache_dir is None
                and isinstance(saved_cache := record.get("cache_dir"), str)
                and saved_cache
            ):
                resolved_cache = Path(saved_cache).expanduser().resolve()
            observed = self.observe_workflow_state(
                WorkflowState(record.get("state", WorkflowState.UNKNOWN)),
                record.get("pid"),
                record.get("process_created_at"),
            )
            if observed == WorkflowState.RUNNING:
                raise ValueError(f"Session {self.session_name!r} is already running.")
            if observed == WorkflowState.UNKNOWN:
                raise ValueError(f"Session {self.session_name!r} has no known execution state.")
            self.prior_state = observed
            saved_reason = record.get("stop_reason")
            saved_error_category = record.get("stop_error_category")
            saved_spec = str(
                record.get("workflow_spec") or record.get("workflow_name") or ""
            ).strip()
            if not standby and saved_spec:
                with suppress(OSError, ValueError):
                    if canonicalize_workflow_spec(self.workflow_spec) != canonicalize_workflow_spec(
                        saved_spec
                    ):
                        archive_prior_session_workflow(
                            self.session_dir,
                            self.workflow_spec,
                            action="resume_reload",
                        )

        self.workflow = workflow_class(
            workflow_config,
            session_directory=self.session_dir,
            cache_directory=resolved_cache,
        )
        # Preserve `self.workflow.session_uuid` without regenerating a second UUID or touching disk in `__init__`.
        self.workflow.working_directory = self.working_directory
        (
            self.workflow.session_uuid,
            self.workflow.agent_working_directory,
            self.workflow.context_scope_root,
        ) = self.workflow._compute_session_agent_working_directory(
            binds_launch_repository_cwd=self.workflow.binds_launch_repository_cwd,
            launch_working_directory=self.working_directory,
            record=read_session_workflow_record(self.session_dir) if resume else None,
            existing_uuid=self.workflow.session_uuid,
            session_directory=self.session_dir,
        )
        if shared_tool_mcp_host is not None:
            self.workflow.tool_mcp_host = shared_tool_mcp_host
        self.workflow.bind_reference_sessions(self.reference_sessions)
        self.workflow.resume = resume
        self.workflow.standby = standby
        self.workflow.cli_cost_budget = cli_cost_budget
        self.workflow.cli_time_budget = cli_time_budget
        self.workflow.prior_state = self.prior_state
        if standby and isinstance(saved_reason, str) and saved_reason:
            self.workflow.stop_reason = saved_reason
        if standby and isinstance(saved_error_category, str) and saved_error_category.strip():
            with suppress(ValueError):
                self.workflow.stop_error_category = TurnErrorCategory(saved_error_category.strip())
        self.workflow.on_resumed = self.activate_running_state
        self.host_process: psutil.Process | None = None

    def activate_running_state(self) -> None:
        """Transition a standby host to active `RUNNING` in `runtime/workflow.json` once resumed."""
        self.workflow.standby = False
        self.workflow.stop_reason = None
        self.workflow.stop_error_category = None
        try:
            self.workflow.cache_directory.mkdir(parents=True, exist_ok=True)
        except OSError as error:
            logger.warning(
                "Could not ensure shared cache directory {}: {}",
                self.workflow.cache_directory,
                error,
            )
        if self.host_process is not None and self.initial_record_written:
            self.write_session_record(
                WorkflowState.RUNNING,
                self.host_process,
                defer_portable_snapshot=True,
            )
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                with suppress(OSError, ValueError):
                    snapshot_portable_session_assets(
                        self.session_dir,
                        task_path=self.workflow.config.task,
                        workflow_spec=self.workflow_spec,
                    )
            else:

                async def _snapshot_portable_off_loop() -> None:
                    with suppress(OSError, ValueError):
                        await asyncio.to_thread(
                            snapshot_portable_session_assets,
                            self.session_dir,
                            task_path=self.workflow.config.task,
                            workflow_spec=self.workflow_spec,
                        )

                task = loop.create_task(_snapshot_portable_off_loop())
                self._startup_snapshot_task = task

                def _clear_startup_snapshot(_done: asyncio.Task[None]) -> None:
                    if self._startup_snapshot_task is _done:
                        self._startup_snapshot_task = None

                task.add_done_callback(_clear_startup_snapshot)

    async def run(
        self,
        workspace_id: str,
        *,
        on_started: Callable[[], None] | None = None,
    ) -> WorkflowState:
        """Serve MCP endpoints, run the workflow, and persist the terminal `WorkflowState`.

        Runner lifecycle:
            clear stale .resume-request --> snapshot portable assets
                --> start tool_mcp_host loopback server
                --> start workflow.run(workspace_id) and wait for startup readiness
                --> write runtime/workflow.json (RUNNING or standby prior_state)
                --> supervise workflow until exit:
                    +-- returns outcome    --> write COMPLETED or STOPPED
                    +-- still standby      --> restore prior_state on any exit (return, cancel, or error)
                    +-- CancelledError     --> write STOPPED
                    +-- unhandled error    --> write FAILED (never pre-writing RUNNING) --> re-raise
        """
        process = psutil.Process()
        self.host_process = process
        if (foreign := live_foreign_host_heartbeat(self.session_dir)) is not None:
            raise RuntimeError(
                f"Session {self.session_name!r} is already running on host {foreign[0]!r} "
                f"(pid={foreign[1]}); stop it there before starting another host."
            )
        process_created_at: float | None = None
        with suppress(OSError, psutil.Error):
            process_created_at = process_create_time(process)
        lease_token = uuid4().hex
        write_host_heartbeat(
            self.session_dir,
            pid=process.pid,
            process_created_at=process_created_at,
            lease_token=lease_token,
        )
        stop_request = self.record_path.with_name(f".stop-{process.pid}")
        with suppress(OSError):
            stop_request.unlink(missing_ok=True)

        orphan_cleanup_task: asyncio.Task[int] | None = None

        def _publish_started_record() -> None:
            if self.workflow.standby and self.prior_state is not None:
                self.write_session_record(
                    self.prior_state,
                    process,
                    standby=True,
                    defer_portable_snapshot=True,
                )
            else:
                self.write_session_record(
                    WorkflowState.RUNNING,
                    process,
                    defer_portable_snapshot=True,
                )
            if on_started is not None:
                on_started()

        try:
            # Stage: materialize isolated `session-cwds/<uuid>` only on actual launch (never in `__init__`)
            # and drop stale resume/stop requests before starting MCP and workflow readiness.
            await asyncio.to_thread(self.workflow.ensure_agent_working_directory)
            if not self.workflow.standby:
                orphan_cleanup_task = asyncio.create_task(
                    asyncio.to_thread(
                        self.workflow.cleanup_orphaned_session_cwds,
                        self.workflow.session_uuid,
                    )
                )
            self.resume_request_path(self.session_dir).unlink(missing_ok=True)
            self.stop_request_path(self.session_dir).unlink(missing_ok=True)
            self.workflow.coordinator_rotate_request_path(self.session_dir).unlink(missing_ok=True)
            await asyncio.to_thread(
                snapshot_portable_session_assets,
                self.session_dir,
                task_path=self.workflow.config.task,
                workflow_spec=self.workflow_spec,
            )
            try:
                if self.owns_mcp_host:
                    async with self.workflow.tool_mcp_host.serve():
                        outcome = await self.run_supervised_workflow(
                            workspace_id,
                            process,
                            stop_request,
                            lease_token=lease_token,
                            process_created_at=process_created_at,
                            on_ready=_publish_started_record,
                        )
                else:
                    outcome = await self.run_supervised_workflow(
                        workspace_id,
                        process,
                        stop_request,
                        lease_token=lease_token,
                        process_created_at=process_created_at,
                        on_ready=_publish_started_record,
                    )
            except BaseException as error:
                final_state, swallow = self.workflow._run_settlement.resolve_exception_state(
                    self.workflow,
                    error,
                    stop_marker_exists=stop_request.is_file(),
                )
                # Invariant: flush final usage before writing terminal `workflow.json` so external
                # watchers/mirrors see consistent totals once the terminal state is published,
                # never recreate `runtime/workflow.json` if storage was deleted or superseded, and
                # never publish a brand-new record for a fresh session that crashed before readiness.
                if not self.workflow.storage_abandoned and self.record_path.is_file():
                    if not self.workflow.standby:
                        with suppress(OSError, ValueError):
                            await asyncio.to_thread(self.workflow.flush_usage, force=True)
                    record_proc = None if self.workflow.standby else process
                    self.write_session_record(
                        final_state,
                        record_proc,
                        defer_portable_snapshot=True,
                    )
                    with suppress(OSError, ValueError):
                        await asyncio.to_thread(
                            snapshot_portable_session_assets,
                            self.session_dir,
                            task_path=self.workflow.config.task,
                            workflow_spec=self.workflow_spec,
                        )
                if not swallow:
                    raise
                return final_state
            else:
                final_state = self.workflow._run_settlement.apply_before_persistence(
                    self.workflow,
                    fallback_outcome=outcome,
                    stop_marker_exists=stop_request.is_file(),
                )
                if not self.workflow.storage_abandoned and (
                    self.record_path.is_file() or not self.initial_record_written
                ):
                    if not self.workflow.standby:
                        with suppress(OSError, ValueError):
                            await asyncio.to_thread(self.workflow.flush_usage, force=True)
                    record_proc = None if self.workflow.standby else process
                    self.write_session_record(
                        final_state,
                        record_proc,
                        defer_portable_snapshot=True,
                    )
                    with suppress(OSError, ValueError):
                        await asyncio.to_thread(
                            snapshot_portable_session_assets,
                            self.session_dir,
                            task_path=self.workflow.config.task,
                            workflow_spec=self.workflow_spec,
                        )
                return final_state
        finally:
            clear_host_heartbeat(
                self.session_dir,
                pid=process.pid,
                lease_token=lease_token,
            )
            if orphan_cleanup_task is not None and not orphan_cleanup_task.done():
                orphan_cleanup_task.cancel()
            if orphan_cleanup_task is not None:
                with suppress(BaseException):
                    await orphan_cleanup_task
            self.host_process = None
            with suppress(OSError):
                stop_request.unlink(missing_ok=True)

    # ------------------------------------------------------------------
    # Canonical session directory, process identity, and read-only queries
    # ------------------------------------------------------------------

    @staticmethod
    def session_directory(output_dir: Path, session_name: str) -> Path:
        """Validate `session_name` as a single path component and return `<output_dir>/<session_name>`."""
        if session_name in {"", ".", ".."} or Path(session_name).name != session_name:
            raise ValueError("Workflow session name must be a single directory name.")
        return output_dir / session_name

    @staticmethod
    def runtime_directory(session_directory: Path) -> Path:
        """Return `<session_directory>/runtime` holding host, harness, task, and workflow internals."""
        return session_directory / WorkflowConfig.RUNTIME_DIR_NAME

    @staticmethod
    def harnesses_directory(session_directory: Path) -> Path:
        """Return `<session_directory>/runtime/harnesses` holding per-CLI adapter bindings."""
        return (
            WorkflowRunner.runtime_directory(session_directory) / WorkflowConfig.HARNESSES_DIR_NAME
        )

    @staticmethod
    def session_record_path(output_dir: Path, session_name: str) -> Path:
        """Validate `session_name` and return `<output_dir>/<session_name>/runtime/workflow.json`."""
        return (
            WorkflowRunner.runtime_directory(
                WorkflowRunner.session_directory(output_dir, session_name)
            )
            / WorkflowConfig.SESSION_RECORD_NAME
        )

    @staticmethod
    def host_log_path(session_directory: Path) -> Path:
        """Return `<session_directory>/runtime/workflow.log` for detached host diagnostics."""
        return WorkflowRunner.runtime_directory(session_directory) / WorkflowConfig.HOST_LOG_NAME

    @staticmethod
    def resume_request_path(session_directory: Path) -> Path:
        """Return `<session_directory>/runtime/.resume-request` for standby wakeups."""
        return (
            WorkflowRunner.runtime_directory(session_directory) / WorkflowConfig.RESUME_REQUEST_NAME
        )

    @staticmethod
    def stop_request_path(session_directory: Path) -> Path:
        """Return `<session_directory>/runtime/.stop-request` for UI pause/terminate requests."""
        return (
            WorkflowRunner.runtime_directory(session_directory) / WorkflowConfig.STOP_REQUEST_NAME
        )

    @staticmethod
    def has_valid_process_identity(pid: object, process_created_at: object) -> bool:
        """Return whether `(pid, process_created_at)` holds a positive integer PID and finite timestamp."""
        if type(pid) is not int or pid <= 0 or type(process_created_at) not in (int, float):
            return False
        assert isinstance(process_created_at, int | float)
        return math.isfinite(process_created_at)

    @staticmethod
    def observe_workflow_state(
        state: WorkflowState,
        pid: object,
        process_created_at: object,
    ) -> WorkflowState:
        """Resolve a recorded `RUNNING` state to `RUNNING`, `INTERRUPTED`, or `UNKNOWN` via PID check."""
        if state != WorkflowState.RUNNING:
            return state
        if not WorkflowRunner.has_valid_process_identity(pid, process_created_at):
            return WorkflowState.UNKNOWN
        try:
            process = WorkflowRunner.matching_workflow_process(
                cast(int, pid), cast(float, process_created_at)
            )
        except psutil.AccessDenied:
            return WorkflowState.UNKNOWN
        return WorkflowState.RUNNING if process is not None else WorkflowState.INTERRUPTED

    @staticmethod
    def matching_workflow_process(pid: int, process_created_at: float) -> psutil.Process | None:
        """Return the live non-zombie `psutil.Process` matching `(pid, process_created_at)`, or `None`."""
        try:
            process = psutil.Process(pid)
            if (
                process_create_time(process) == process_created_at
                and process.is_running()
                and process.status() not in (psutil.STATUS_ZOMBIE, psutil.STATUS_DEAD)
            ):
                return process
        except psutil.NoSuchProcess:
            pass
        return None

    @staticmethod
    def list_workflow_sessions(output_dir: Path) -> list[dict[str, object]]:
        """Return readable session summaries under `output_dir` and warn about skipped records."""
        try:
            session_directories = sorted(output_dir.iterdir())
        except FileNotFoundError:
            return []

        sessions = []
        for session_directory in session_directories:
            if not session_directory.is_dir():
                continue
            record_path = WorkflowRunner.session_record_path(output_dir, session_directory.name)
            try:
                session = WorkflowRunner.read_workflow_session(session_directory)
            except (OSError, ValueError, TypeError, KeyError) as error:
                raw = read_json_object(record_path)
                if (
                    raw is not None
                    and isinstance(raw.get("session_name"), str)
                    and isinstance(raw.get("workflow_name"), str)
                ):
                    sessions.append(
                        {
                            "session_name": session_directory.name,
                            "workflow_name": raw["workflow_name"],
                            "state": "incompatible",
                        }
                    )
                    continue
                logger.warning("Skipping unreadable workflow record {}: {}", record_path, error)
                continue
            if session is not None:
                if session.get(
                    "state"
                ) != WorkflowState.RUNNING.value and not WorkflowRunner.is_saved_session_compatible(
                    session_directory
                ):
                    session["state"] = "incompatible"
                sessions.append(session)
        return sessions

    @staticmethod
    def is_saved_session_compatible(session_directory: Path) -> bool:
        """Return whether `session_directory`'s persisted record, harness, and stores match current schemas."""
        try:
            WorkflowRunner.validate_saved_session_directory(session_directory)
        except (OSError, sqlite3.Error, ValueError, KeyError, TypeError, IndexError) as error:
            logger.debug(
                "Saved session {} failed compatibility validation: {}",
                session_directory,
                error,
            )
            return False
        return True

    @staticmethod
    def validate_reference_session_directory(session_directory: Path) -> dict[str, object]:
        """Validate `runtime/workflow.json`, harness name, and cross-workflow stores in `session_directory`.

        Called by `resolve_reference_sessions` (`--reference`, which reads session stores,
        `workspaces/`, and `knowledge/` read-only without loading `checkpoint.json`)
        and by `validate_saved_session_directory` ahead of workflow-specific checkpoint validation.
        """
        # Break import cycle with agent_runtimes and workflow_runtimes.base_workflow.
        from forersi.agent_runtimes import canonical_harness_name
        from forersi.workflow_runtimes.base_workflow import BaseWorkflow

        record_file = (
            WorkflowRunner.runtime_directory(session_directory) / WorkflowConfig.SESSION_RECORD_NAME
        )
        record = json.loads(record_file.read_text(encoding="utf-8"))
        if not isinstance(record, dict):
            raise TypeError("Workflow record must contain a JSON object.")
        canonical_harness_name(str(record.get("harness") or AgentConfig.harness))
        BaseWorkflow.validate_saved_session(session_directory)
        return record

    @classmethod
    def infer_saved_workflow_name(
        cls,
        session_directory: Path | None,
        record: Mapping[str, object] | None = None,
    ) -> str:
        """Infer saved `workflow_name` from `record` or legacy `checkpoint.json` keys.

        Preserves 100% compatibility across existing sessions and minimal fixtures created before
        `WorkflowConfig.DEFAULT_WORKFLOW_NAME` switched to `'rsi-default'`.
        """
        effective_record = record
        if effective_record is None and session_directory is not None:
            record_file = (
                cls.runtime_directory(session_directory) / WorkflowConfig.SESSION_RECORD_NAME
            )
            effective_record = read_json_object(record_file)
        if isinstance(effective_record, Mapping):
            saved_name = effective_record.get("workflow_name")
            if isinstance(saved_name, str) and saved_name.strip():
                return saved_name.strip()
        if session_directory is not None:
            checkpoint_file = (
                cls.runtime_directory(session_directory)
                / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
                / "checkpoint.json"
            )
            checkpoint = read_json_object(checkpoint_file)
            if checkpoint is not None:
                if "active_inner_session" in checkpoint or "managed_inner_sessions" in checkpoint:
                    return "rsi-default"
                if (
                    "opening_pioneer_done" in checkpoint
                    or "last_seen_settled_count" in checkpoint
                    or "processed_node_ids" in checkpoint
                ) and "knowledge_name" in checkpoint:
                    return "sidecar-knowledge-live"
                if (
                    "screening_completed" in checkpoint
                    or "survey_screening_completed" in checkpoint
                ):
                    return "sidecar-knowledge-survey"
                if (
                    "distilled_session_dirs" in checkpoint
                    or "output_target_dir" in checkpoint
                    or "target_knowledge_dir" in checkpoint
                ) and "knowledge_name" in checkpoint:
                    return "sidecar-knowledge-distill"
                if "verification_number" in checkpoint:
                    return "sidecar-checker"
                if "target_session" in checkpoint:
                    return "sidecar-watchdog"
        return WorkflowConfig.LEGACY_SAVED_WORKFLOW_FALLBACK

    @classmethod
    def resolve_saved_workflow_class(
        cls,
        session_directory: Path,
        record: Mapping[str, object] | None = None,
        *,
        allow_untrusted_code: bool = False,
    ) -> type["BaseWorkflow"]:
        """Resolve the concrete `BaseWorkflow` subclass recorded for `session_directory`.

        When `allow_untrusted_code=False` (default for stop, delete, and read-only inspection),
        resolves built-in or installed entry-point workflows first (falling back to built-in
        family bases like `task-default` / `rsi-default` for evolved names) and never executes
        untrusted `.py` files from inside `<session>`.
        """
        from importlib.metadata import entry_points

        from forersi.workflow_runtimes.base_workflow import BaseWorkflow
        from forersi.workflow_runtimes.loader import (
            WORKFLOW_ENTRY_POINT_GROUP,
            discover_builtin_workflows,
            load_workflow_class,
        )

        effective_record = record
        if effective_record is None:
            with suppress(OSError, UnicodeError, json.JSONDecodeError, TypeError, ValueError):
                effective_record = cls.read_workflow_session(session_directory)
        workflow_name = cls.infer_saved_workflow_name(session_directory, effective_record)
        builtins = discover_builtin_workflows()
        plugin_names = {item.name for item in entry_points(group=WORKFLOW_ENTRY_POINT_GROUP)}
        trusted_names = set(builtins) | plugin_names

        if not allow_untrusted_code:
            safe_candidates: list[str] = []
            if workflow_name in trusted_names:
                safe_candidates.append(workflow_name)
            else:
                norm_name = workflow_name.strip().lower()
                for prefix, fallback_builtin in (
                    ("task-", "task-default"),
                    ("rsi-", "rsi-default"),
                    ("forersi-maintain", "forersi-maintain"),
                    ("sidecar-checker", "sidecar-checker"),
                    ("sidecar-watchdog", "sidecar-watchdog"),
                    ("sidecar-knowledge-live", "sidecar-knowledge-live"),
                    ("sidecar-knowledge-distill", "sidecar-knowledge-distill"),
                    ("sidecar-knowledge-survey", "sidecar-knowledge-survey"),
                ):
                    if norm_name.startswith(prefix) and fallback_builtin in trusted_names:
                        safe_candidates.append(fallback_builtin)
                        break
            for candidate_name in dict.fromkeys(safe_candidates):
                with suppress(
                    ImportError,
                    AttributeError,
                    OSError,
                    ValueError,
                    TypeError,
                    RuntimeError,
                    SyntaxError,
                ):
                    return load_workflow_class(candidate_name)
            return BaseWorkflow

        raw_spec = str(
            (effective_record.get("workflow_spec") if isinstance(effective_record, Mapping) else "")
            or workflow_name
        ).strip()
        session_root = (
            session_directory.resolve() if session_directory.exists() else session_directory
        )
        spec = rebase_workflow_spec(
            raw_spec,
            fallback_workflow_name=workflow_name,
            session_root=session_root,
            output_root=resolve_session_sibling_root(session_root),
        )
        for candidate_spec in dict.fromkeys((spec, workflow_name)):
            if not candidate_spec:
                continue
            with suppress(
                ImportError,
                AttributeError,
                OSError,
                ValueError,
                TypeError,
                RuntimeError,
                SyntaxError,
            ):
                return load_workflow_class(candidate_spec)
        return BaseWorkflow

    @staticmethod
    def validate_saved_session_directory(session_directory: Path) -> None:
        """Validate `runtime/workflow.json`, harness name, stores, and resumable workflow checkpoint."""
        # Break import cycle with workflow_runtimes.loader.
        from forersi.workflow_runtimes.loader import validate_saved_workflow_session

        record = WorkflowRunner.validate_reference_session_directory(session_directory)
        workflow_name = WorkflowRunner.infer_saved_workflow_name(session_directory, record)
        raw_spec = str(record.get("workflow_spec") or workflow_name).strip()
        session_root = session_directory.resolve()
        spec = rebase_workflow_spec(
            raw_spec,
            fallback_workflow_name=workflow_name,
            session_root=session_root,
            output_root=resolve_session_sibling_root(session_root),
        )
        if spec:
            with suppress(ImportError, AttributeError):
                validate_saved_workflow_session(spec, session_directory)

    @staticmethod
    def display_session_name(session_directory: Path) -> str:
        """Return user-facing session name (`remote_session_name` on `--ssh` mirrors, else directory name)."""
        record_file = (
            WorkflowRunner.runtime_directory(session_directory) / WorkflowConfig.SESSION_RECORD_NAME
        )
        record = read_json_object(record_file)
        if record is not None:
            remote_name = record.get("remote_session_name")
            if isinstance(remote_name, str) and remote_name.strip():
                return remote_name.strip()
        return session_directory.name

    @staticmethod
    def read_workflow_session(session_directory: Path) -> dict[str, object] | None:
        """Read `runtime/workflow.json` in `session_directory` and reconcile `running` against the host PID."""
        record_file = (
            WorkflowRunner.runtime_directory(session_directory) / WorkflowConfig.SESSION_RECORD_NAME
        )
        try:
            content = record_file.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None
        record = json.loads(content)
        if not isinstance(record, dict):
            raise TypeError("Workflow record must contain a JSON object.")
        is_ssh_mirror = bool(
            isinstance(record.get("remote_ssh_target"), str) and record["remote_ssh_target"]
        )
        relocated = is_relocated_session_directory(session_directory, record)
        effective_session_name = (
            session_directory.name
            if relocated and not is_ssh_mirror and session_directory.name
            else record["session_name"]
        )
        session: dict[str, object] = {
            "session_name": effective_session_name,
            "workflow_name": WorkflowRunner.infer_saved_workflow_name(session_directory, record),
        }
        if isinstance(workflow_spec := record.get("workflow_spec"), str) and workflow_spec:
            spec_path, spec_suffix = split_workflow_spec_class_suffix(workflow_spec)
            if (
                spec_path
                and "/" in spec_path.replace("\\", "/")
                and not spec_path.startswith(("/", "~"))
            ):
                resolved_spec = resolve_session_path(session_directory, spec_path)
                session["workflow_spec"] = (
                    f"{resolved_spec}{spec_suffix}" if resolved_spec is not None else workflow_spec
                )
            else:
                session["workflow_spec"] = workflow_spec
        if isinstance(saved_harness := record.get("harness"), str) and saved_harness.strip():
            session["harness"] = saved_harness.strip()
        if "state" in record:
            recorded_state = WorkflowState(record["state"])
            if is_ssh_mirror:
                session["state"] = recorded_state.value
            elif (
                recorded_state == WorkflowState.RUNNING
                and live_foreign_host_heartbeat(session_directory) is not None
            ):
                session["state"] = WorkflowState.RUNNING.value
            elif relocated:
                session["state"] = (
                    WorkflowState.STOPPED.value
                    if recorded_state == WorkflowState.RUNNING
                    else recorded_state.value
                )
            else:
                session["state"] = WorkflowRunner.observe_workflow_state(
                    recorded_state,
                    record.get("pid"),
                    record.get("process_created_at"),
                ).value
        if isinstance(stop_reason := record.get("stop_reason"), str) and stop_reason:
            session["stop_reason"] = stop_reason
        if (
            isinstance(stop_error_category := record.get("stop_error_category"), str)
            and stop_error_category
        ):
            session["stop_error_category"] = stop_error_category
        if isinstance(working_dir := record.get("working_directory"), str) and working_dir:
            resolved_wd = resolve_session_path(session_directory, working_dir)
            session["working_directory"] = (
                str(resolved_wd) if resolved_wd is not None else working_dir
            )
        if isinstance(session_uuid := record.get("session_uuid"), str) and session_uuid:
            session["session_uuid"] = session_uuid
        if isinstance(agent_cwd := record.get("agent_working_directory"), str) and agent_cwd:
            resolved_acwd = resolve_session_path(session_directory, agent_cwd)
            session["agent_working_directory"] = (
                str(resolved_acwd) if resolved_acwd is not None else agent_cwd
            )
        if isinstance(scope_root := record.get("context_scope_root"), str) and scope_root:
            resolved_scope = resolve_session_path(session_directory, scope_root)
            session["context_scope_root"] = (
                str(resolved_scope) if resolved_scope is not None else scope_root
            )
        if isinstance(binds_repo := record.get("binds_launch_repository_cwd"), bool):
            session["binds_launch_repository_cwd"] = binds_repo
        if isinstance(supports_charts := record.get("supports_progress_charts"), bool):
            session["supports_progress_charts"] = supports_charts
        if isinstance(stopping_mode := record.get("stopping_mode"), str) and stopping_mode:
            session["stopping_mode"] = stopping_mode
        if isinstance(saved_cache := record.get("cache_dir"), str) and saved_cache:
            session["cache_dir"] = saved_cache
        if is_ssh_mirror:
            session["remote_ssh_target"] = record["remote_ssh_target"]
            if (
                isinstance(remote_session_name := record.get("remote_session_name"), str)
                and remote_session_name
            ):
                session["remote_session_name"] = remote_session_name
            session["standby_live"] = bool(record.get("standby_live"))
            return session
        if relocated:
            session["standby_live"] = False
            return session
        if WorkflowRunner.has_valid_process_identity(
            record.get("pid"), record.get("process_created_at")
        ):
            session["pid"] = record["pid"]
            session["process_created_at"] = record["process_created_at"]
        standby_pid = record.get("standby_pid")
        standby_created_at = record.get("standby_created_at")
        standby_live = False
        if WorkflowRunner.has_valid_process_identity(standby_pid, standby_created_at):
            try:
                standby_live = (
                    WorkflowRunner.matching_workflow_process(
                        cast(int, standby_pid), cast(float, standby_created_at)
                    )
                    is not None
                )
            except psutil.AccessDenied:
                standby_live = False
        session["standby_live"] = standby_live
        return session

    @staticmethod
    def conflicting_new_session_options(
        record_path: Path,
        requested: WorkflowConfig,
        supplied_options: Collection[str],
        *,
        reference_output_dir: Path | None = None,
        explicit_output_dir: bool = False,
    ) -> list[str]:
        """Return sorted creation-only flags (`--harness`, `--task`, `--workflow`, `--reference`) that conflict with `record_path`."""
        # Break import cycle with agent_runtimes and session_portability.
        from forersi.agent_runtimes import canonical_harness_name
        from forersi.sessions.portability import inspect_cli_session_target

        record = json.loads(record_path.read_text(encoding="utf-8"))
        session_root = record_path.parent.parent.resolve()
        output_root = resolve_session_sibling_root(session_root)
        relocated_copy = is_relocated_session_directory(session_root, record)
        prior_session_name = str(record.get("session_name") or "").strip() or None
        conflicts: list[str] = []
        if "--workflow" in supplied_options:
            workflow_name = WorkflowRunner.infer_saved_workflow_name(session_root, record)
            raw_saved_spec = str(record.get("workflow_spec") or workflow_name)
            saved_specs = {raw_saved_spec, workflow_name}
            if raw_saved_spec:
                saved_specs.add(
                    rebase_workflow_spec(
                        raw_saved_spec,
                        fallback_workflow_name=workflow_name,
                        session_root=session_root,
                        output_root=output_root,
                        prefer_portable=relocated_copy,
                        prior_session_name=prior_session_name,
                    )
                )
            if requested.workflow_name not in saved_specs:
                conflicts.append("--workflow")
        if "--harness" in supplied_options:
            saved_harness = canonical_harness_name(
                str(record.get("harness") or AgentConfig.harness)
            )
            if canonical_harness_name(requested.harness_or_default) != saved_harness:
                conflicts.append("--harness")
        if "--task" in supplied_options:
            from forersi.sessions.location import PORTABLE_TASK_FILENAME
            from forersi.workflow_runtimes.exploration_pool.starter_tasks import (
                builtin_task_name_for_path,
                resolve_task_path,
            )

            saved_task = record.get("task")
            saved_resolved: Path | None = None
            saved_builtin: str | None = None
            if isinstance(saved_task, str) and saved_task:
                candidate_task = resolve_session_path(session_root, saved_task)
                if (
                    candidate_task is not None
                    and candidate_task.is_file()
                    and (not relocated_copy or is_inside(candidate_task, session_root))
                ):
                    saved_resolved = candidate_task.resolve()
                else:
                    saved_resolved = rebase_task_file_path(
                        saved_task,
                        session_root=session_root,
                        prefer_portable=relocated_copy,
                    )
                saved_builtin = builtin_task_name_for_path(
                    saved_resolved if saved_resolved is not None else saved_task
                )
            requested_resolved = (
                resolve_task_path(requested.task) or requested.task.expanduser().resolve()
                if requested.task is not None
                else None
            )
            requested_builtin = (
                builtin_task_name_for_path(requested_resolved)
                if requested_resolved is not None
                else None
            )
            same_builtin = saved_builtin is not None and saved_builtin == requested_builtin
            portable_task = (
                session_root / WorkflowConfig.RUNTIME_DIR_NAME / "task" / PORTABLE_TASK_FILENAME
            ).resolve()
            same_portable_content = False
            if (
                saved_resolved is not None
                and requested_resolved is not None
                and saved_resolved == portable_task
                and saved_resolved.is_file()
                and requested_resolved.is_file()
            ):
                with suppress(OSError, UnicodeError):
                    saved_text = (
                        saved_resolved.read_text(encoding="utf-8")
                        .replace("\r\n", "\n")
                        .replace("\r", "\n")
                    )
                    requested_text = (
                        requested_resolved.read_text(encoding="utf-8")
                        .replace("\r\n", "\n")
                        .replace("\r", "\n")
                    )
                    same_portable_content = saved_text == requested_text
            if (
                requested_resolved != saved_resolved
                and not same_builtin
                and not same_portable_content
            ):
                conflicts.append("--task")
        if "--reference" in supplied_options:
            effective_reference_output = (
                reference_output_dir.resolve()
                if reference_output_dir is not None
                else output_root.resolve()
            )
            saved_references = tuple(
                reference.directory.resolve()
                for reference in parse_saved_reference_sessions(
                    record.get("references"),
                    output_dir=output_root,
                    prefer_sibling=relocated_copy,
                    session_root=session_root,
                )
            )
            requested_dirs: list[Path] = []
            seen_requested: set[Path] = set()
            reference_failed = False
            for reference_name in requested.references:
                try:
                    inspected_reference = inspect_cli_session_target(
                        reference_name,
                        effective_reference_output,
                        explicit_output_dir=explicit_output_dir,
                        allow_new_directory=False,
                        bind_storage=False,
                        allow_bound_fallback=True,
                    )
                    if (
                        not inspected_reference.saved_record_exists
                        and not explicit_output_dir
                        and output_root.resolve() != effective_reference_output
                    ):
                        inspected_reference = inspect_cli_session_target(
                            reference_name,
                            output_root.resolve(),
                            explicit_output_dir=False,
                            allow_new_directory=False,
                            bind_storage=False,
                            allow_bound_fallback=True,
                        )
                except (OSError, ValueError):
                    reference_failed = True
                    break
                if not inspected_reference.saved_record_exists:
                    reference_failed = True
                    break
                resolved_reference_dir = inspected_reference.session_directory.resolve()
                if resolved_reference_dir not in seen_requested:
                    seen_requested.add(resolved_reference_dir)
                    requested_dirs.append(resolved_reference_dir)
            if reference_failed or tuple(requested_dirs) != saved_references:
                conflicts.append("--reference")
        if "--attach-inner" in supplied_options:
            from forersi.workflow_runtimes.monitoring.budget_pacing import (
                find_managed_inner_directories,
            )

            attach_conflict = True
            if requested.attach_inner:
                effective_attach_output = (
                    reference_output_dir.resolve()
                    if reference_output_dir is not None
                    else output_root.resolve()
                )
                with suppress(OSError, ValueError):
                    inspected_attach = inspect_cli_session_target(
                        requested.attach_inner,
                        effective_attach_output,
                        explicit_output_dir=explicit_output_dir,
                        allow_new_directory=False,
                        bind_storage=False,
                        allow_bound_fallback=True,
                    )
                    if inspected_attach.saved_record_exists:
                        attached_dir = inspected_attach.session_directory.resolve()
                        if attached_dir in find_managed_inner_directories(session_root):
                            attach_conflict = False
            if attach_conflict:
                conflicts.append("--attach-inner")
        if "--skill" in supplied_options:
            from forersi.workflow_runtimes.knowledge.skills import (
                load_snapshotted_session_skills,
                resolve_skill_specs,
            )

            saved_skill_slugs = tuple(
                skill.slug for skill in load_snapshotted_session_skills(session_root)
            )
            if not saved_skill_slugs and isinstance(record.get("skills"), list):
                saved_skill_slugs = tuple(
                    str(entry).strip() for entry in record["skills"] if str(entry).strip()
                )
            try:
                requested_skill_slugs = tuple(
                    skill.slug
                    for skill in resolve_skill_specs(
                        requested.skills,
                        working_directory=Path.cwd(),
                    )
                )
            except (OSError, ValueError):
                conflicts.append("--skill")
            else:
                if requested_skill_slugs != saved_skill_slugs:
                    conflicts.append("--skill")
        if "--knowledge" in supplied_options:
            from forersi.workflow_runtimes.knowledge.resolver import (
                load_snapshotted_session_knowledge,
                resolve_knowledge_specs,
            )

            saved_kb_slugs = tuple(
                kb.slug for kb in load_snapshotted_session_knowledge(session_root)
            )
            if not saved_kb_slugs and isinstance(record.get("knowledge"), list):
                saved_kb_slugs = tuple(
                    str(entry).strip() for entry in record["knowledge"] if str(entry).strip()
                )
            try:
                requested_kb_slugs = tuple(
                    kb.slug
                    for kb in resolve_knowledge_specs(
                        requested.knowledge,
                        working_directory=Path.cwd(),
                    )
                )
            except (OSError, ValueError):
                conflicts.append("--knowledge")
            else:
                if not set(requested_kb_slugs).issubset(set(saved_kb_slugs)):
                    conflicts.append("--knowledge")
        if "--account-pool" in supplied_options:
            from forersi.agent_runtimes.account_profiles import (
                describe_session_oauth_pool,
                validate_cli_account_pool_specs,
            )

            effective_default_harness = requested.harness or str(
                record.get("harness") or requested.harness_or_default
            )
            try:
                requested_named_pools = validate_cli_account_pool_specs(
                    requested.account_pools,
                    default_harness=effective_default_harness,
                )
            except ValueError:
                conflicts.append("--account-pool")
            else:
                for harness_name, (req_pool_order, req_ids) in requested_named_pools.items():
                    saved_pool = describe_session_oauth_pool(harness_name, session_root)
                    if req_pool_order == ("all",):
                        if not saved_pool.explicit_all:
                            conflicts.append("--account-pool")
                            break
                    else:
                        saved_ids = tuple(p.profile_id for p in saved_pool.enabled_profiles)
                        if saved_pool.pool_order != req_pool_order or saved_ids != req_ids:
                            conflicts.append("--account-pool")
                            break
        if "--account-concurrency-cap" in supplied_options:
            saved_cap = int(
                record.get(
                    "account_concurrency_cap",
                    WorkflowConfig.DEFAULT_ACCOUNT_CONCURRENCY_CAP,
                )
            )
            if requested.account_concurrency_cap != saved_cap:
                conflicts.append("--account-concurrency-cap")
        if "--account-profile" in supplied_options:
            from forersi.agent_runtimes.account_profiles import (
                describe_session_oauth_pool,
                validate_cli_account_profile_specs,
            )

            effective_default_harness = requested.harness or str(
                record.get("harness") or requested.harness_or_default
            )
            try:
                requested_pools = validate_cli_account_profile_specs(
                    requested.account_profiles,
                    default_harness=effective_default_harness,
                )
            except ValueError:
                conflicts.append("--account-profile")
            else:
                for harness_name, (req_ids, req_assign) in requested_pools.items():
                    saved_pool = describe_session_oauth_pool(harness_name, session_root)
                    saved_ids = [p.profile_id for p in saved_pool.enabled_profiles]
                    ids_conflict = bool(req_ids) and (
                        (req_ids == ["all"] and not saved_pool.explicit_all)
                        or (
                            req_ids != ["all"]
                            and (not saved_pool.restrict_profiles or req_ids != saved_ids)
                        )
                    )
                    assign_conflict = any(
                        (k in saved_pool.assignments)
                        if not v
                        else (saved_pool.assignments.get(k) != v)
                        for k, v in req_assign.items()
                    )
                    if ids_conflict or assign_conflict:
                        conflicts.append("--account-profile")
                        break
        return conflicts

    @staticmethod
    def resolve_reference_sessions(
        names: Sequence[str],
        output_dir: Path,
        *,
        cache_dir: Path | None = None,
        explicit_output_dir: bool = False,
    ) -> tuple[ReferenceSession, ...]:
        """Resolve `--reference` session names or directories read-only to verified `ReferenceSession`s."""
        _ = cache_dir
        if not names:
            return ()

        # Break import cycle with sessions.manager -> workflow_runner.
        from forersi.sessions.manager import read_session_bindings

        resolved: list[ReferenceSession] = []
        seen_directories: set[Path] = set()
        seen_names: set[str] = set()
        resolved_output = output_dir.resolve()
        parent_output = (
            resolved_output.parent.parent
            if resolved_output.name == WorkflowConfig.SUBWORKFLOWS_DIR_NAME
            else None
        )
        bindings = read_session_bindings()
        for name in names:
            try:
                inspected = inspect_cli_session_target(
                    name,
                    resolved_output,
                    bindings=bindings,
                    explicit_output_dir=explicit_output_dir,
                    allow_new_directory=False,
                    bind_storage=False,
                    allow_bound_fallback=True,
                )
            except (OSError, ValueError, RuntimeError) as error:
                raise ValueError(
                    f"Referenced session {name!r} does not exist ({error})."
                ) from error
            if not inspected.saved_record_exists and parent_output is not None:
                with suppress(OSError, ValueError, RuntimeError):
                    fallback = inspect_cli_session_target(
                        name,
                        parent_output,
                        bindings=bindings,
                        allow_new_directory=False,
                        bind_storage=False,
                        allow_bound_fallback=True,
                    )
                    if fallback.saved_record_exists:
                        inspected = fallback
            if not inspected.saved_record_exists:
                raise ValueError(f"Referenced session {name!r} does not exist.")
            reference_label = inspected.session_name
            reference_dir = inspected.session_directory.resolve()
            if reference_dir in seen_directories:
                continue
            seen_directories.add(reference_dir)
            unique_label = reference_label
            if unique_label in seen_names:
                parent_stem = reference_dir.parent.name.strip("._-")
                if parent_stem and f"{parent_stem}-{reference_label}" not in seen_names:
                    unique_label = f"{parent_stem}-{reference_label}"
                else:
                    suffix_index = 2
                    while f"{reference_label}-{suffix_index}" in seen_names:
                        suffix_index += 1
                    unique_label = f"{reference_label}-{suffix_index}"
            seen_names.add(unique_label)
            try:
                WorkflowRunner.validate_reference_session_directory(reference_dir)
            except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
                raise ValueError(
                    f"Referenced session {name!r} uses an incompatible or corrupted format ({error}); "
                    f"delete it with 'forersi delete --session {reference_label}' or omit '--reference {name}'."
                ) from error
            resolved.append(ReferenceSession(name=unique_label, directory=reference_dir))
        return tuple(resolved)

    @staticmethod
    def resolve_saved_config(
        record_path: Path,
        overrides: WorkflowConfig,
        supplied_options: Collection[str] = (),
        *,
        default_cache_dir: Path | None = None,
    ) -> tuple[WorkflowState, str, WorkflowConfig, Path]:
        """Merge persisted `runtime/workflow.json` settings with explicit CLI `overrides`.

        Returns `(observed_state, workflow_spec, merged_workflow_config, resolved_cache_dir)`.
        """
        session_root = record_path.parent.parent.resolve()
        rebase_relocated_session_directory(
            record_path.parent.parent,
            cache_dir=default_cache_dir,
        )
        record = json.loads(record_path.read_text(encoding="utf-8"))
        state = WorkflowRunner.observe_workflow_state(
            WorkflowState(record.get("state", WorkflowState.UNKNOWN)),
            record.get("pid"),
            record.get("process_created_at"),
        )
        sibling_output_dir = resolve_session_sibling_root(session_root)
        workflow_name = WorkflowRunner.infer_saved_workflow_name(session_root, record)
        raw_saved_spec = str(record.get("workflow_spec") or workflow_name)
        workflow_spec = (
            overrides.workflow_name
            if "--workflow" in supplied_options
            else rebase_workflow_spec(
                raw_saved_spec,
                fallback_workflow_name=workflow_name,
                session_root=session_root,
                output_root=sibling_output_dir,
            )
        )
        saved_task = record.get("task")
        resolved_task: Path | None = None
        if isinstance(saved_task, str) and saved_task:
            candidate_task = resolve_session_path(session_root, saved_task)
            resolved_task = (
                candidate_task.resolve()
                if candidate_task is not None and candidate_task.is_file()
                else rebase_task_file_path(saved_task, session_root=session_root)
            )
        sibling_cache = (sibling_output_dir.parent / "cache").resolve()
        fallback_cache = (
            default_cache_dir.resolve()
            if default_cache_dir is not None
            else (
                sibling_cache
                if is_directory_usable_for_cache(str(sibling_cache))
                else resolve_project_path(Path("./cache"))
            )
        )
        saved_cache = record.get("cache_dir")
        resolved_cache = fallback_cache
        if (
            "--cache-dir" not in supplied_options
            and isinstance(saved_cache, str)
            and saved_cache
            and is_directory_usable_for_cache(saved_cache)
        ):
            resolved_cache = Path(saved_cache).expanduser().resolve()
        saved_refs = tuple(
            ref.name
            if ref.directory.parent == sibling_output_dir and ref.directory.name == ref.name
            else str(ref.directory)
            for ref in parse_saved_reference_sessions(
                record.get("references"),
                output_dir=sibling_output_dir,
                session_root=session_root,
            )
        )
        merged = WorkflowConfig(
            workflow_name=workflow_spec,
            task=resolved_task,
            references=saved_refs,
            skills=overrides.skills if "--skill" in supplied_options else (),
            knowledge=(overrides.knowledge if "--knowledge" in supplied_options else ()),
            account_profiles=(
                overrides.account_profiles if "--account-profile" in supplied_options else ()
            ),
            account_pools=(overrides.account_pools if "--account-pool" in supplied_options else ()),
            account_concurrency_cap=(
                overrides.account_concurrency_cap
                if "--account-concurrency-cap" in supplied_options
                else int(
                    record.get(
                        "account_concurrency_cap",
                        overrides.account_concurrency_cap,
                    )
                )
            ),
            harness=str(record.get("harness") or AgentConfig.harness),
            entry_model=(
                overrides.entry_model
                if "--model" in supplied_options
                else cast(str | None, record.get("entry_model"))
            ),
            entry_effort=(
                overrides.entry_effort
                if "--effort" in supplied_options
                else cast(ReasoningEffort | None, record.get("entry_effort"))
            ),
            max_attempts=(
                overrides.max_attempts
                if "--max-attempts" in supplied_options
                else int(record.get("max_attempts", overrides.max_attempts))
            ),
            elastic_slots=(
                overrides.elastic_slots
                if (
                    "--elastic-slots" in supplied_options
                    or "--no-elastic-slots" in supplied_options
                )
                else bool(
                    record.get(
                        "elastic_slots",
                        overrides.elastic_slots,
                    )
                )
            ),
            drain_on_budget=(
                overrides.drain_on_budget
                if (
                    "--drain-on-budget" in supplied_options
                    or "--no-drain-on-budget" in supplied_options
                )
                else bool(
                    record.get(
                        "drain_on_budget",
                        overrides.drain_on_budget,
                    )
                )
            ),
        )
        return state, workflow_spec, merged, resolved_cache

    @staticmethod
    async def stop_workflow_session(
        session_name: str,
        output_dir: Path,
        *,
        best_effort: bool = False,
        allow_relocated_record: bool = False,
        teardown_leases: bool = True,
    ) -> WorkflowState | None:
        """Signal a running or standby workflow host to stop and wait until its cleanup finishes.

        Called by `sessions.manager` (`stop` / `delete`).

        Stop flow:
            read runtime/workflow.json (missing -> return None)
                --> already terminal & no standby_pid --> return recorded state
                --> match live host process by (pid, created_at)
                    +-- live process found --> terminate (or write `.stop-<pid>` on Windows)
                                           --> poll until process exits
                                           +-- STOP_TIMEOUT elapsed --> kill descendants, then the host
                --> re-read runtime/workflow.json --> verify clean terminal state --> return final_state
        """
        session_dir = WorkflowRunner.session_directory(output_dir, session_name)
        if (foreign := live_foreign_host_heartbeat(session_dir)) is not None:
            raise RuntimeError(
                f"Session {session_name!r} is actively running on host {foreign[0]!r} "
                f"(pid={foreign[1]}); stop it on {foreign[0]!r} or via "
                f"`forersi stop --ssh {foreign[0]} --session {session_name}`."
            )
        record_path = WorkflowRunner.session_record_path(output_dir, session_name)
        try:
            record = json.loads(record_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        except (OSError, UnicodeError, json.JSONDecodeError):
            if best_effort:
                return None
            raise
        if not isinstance(record, dict):
            if best_effort:
                return None
            raise ValueError(f"Workflow record for session {session_name!r} is malformed.")
        relocated = is_relocated_session_directory(session_dir, record)
        if (
            not allow_relocated_record
            and not relocated
            and record.get("session_name") != session_name
        ):
            if not best_effort:
                raise ValueError(f"Workflow record does not belong to session {session_name!r}.")
            return None

        try:
            state = WorkflowState(record.get("state", WorkflowState.UNKNOWN))
        except ValueError:
            if not best_effort:
                raise
            state = WorkflowState.UNKNOWN
        if state == WorkflowState.UNKNOWN and not best_effort:
            raise ValueError(f"Workflow session {session_name!r} has no known execution state.")

        record_lock_path = session_dir / WorkflowConfig.RUNTIME_DIR_NAME / ".workflow.json.lock"

        if relocated:
            if best_effort:
                return WorkflowState.STOPPED
            settled_state = WorkflowState.STOPPED if state == WorkflowState.RUNNING else state

            def _settle_relocated_record() -> None:
                with exclusive_file_lock(record_lock_path):
                    locked_record = read_json_object(record_path)
                    if locked_record is None:
                        return
                    record_mutated = False
                    if locked_record.get("session_name") != session_name:
                        locked_record["session_name"] = session_name
                        record_mutated = True
                    if state == WorkflowState.RUNNING or (
                        locked_record.get("state") == WorkflowState.RUNNING.value
                    ):
                        locked_record["state"] = WorkflowState.STOPPED.value
                        record_mutated = True
                    for field_name in (
                        "pid",
                        "process_created_at",
                        "standby_pid",
                        "standby_created_at",
                    ):
                        if field_name in locked_record:
                            locked_record.pop(field_name, None)
                            record_mutated = True
                    if record_mutated:
                        write_private_text(
                            record_path,
                            json.dumps(locked_record, indent=2, allow_nan=False) + "\n",
                        )

            await asyncio.to_thread(_settle_relocated_record)
            return settled_state

        standby_pid = record.get("standby_pid")
        standby_created_at = record.get("standby_created_at")
        has_standby = WorkflowRunner.has_valid_process_identity(standby_pid, standby_created_at)
        if state not in (WorkflowState.RUNNING, WorkflowState.UNKNOWN) and not has_standby:
            if not best_effort and teardown_leases:
                workflow_cls = WorkflowRunner.resolve_saved_workflow_class(session_dir, record)
                await workflow_cls.cleanup_stopped_session_resources(
                    session_dir,
                    reason=f"Explicit stop on paused session {session_name!r}",
                )
            return state

        targets: list[tuple[int, float]] = []
        for raw_pid, raw_created_at in (
            (record.get("pid"), record.get("process_created_at")),
            (standby_pid, standby_created_at),
        ):
            if WorkflowRunner.has_valid_process_identity(raw_pid, raw_created_at):
                pair = (cast(int, raw_pid), cast(float, raw_created_at))
                if pair not in targets:
                    targets.append(pair)
        if not targets:
            if state == WorkflowState.RUNNING and not best_effort:
                raise ValueError(f"Workflow session {session_name!r} has no valid host identity.")
            return None if state == WorkflowState.UNKNOWN else state

        if any(pid == os.getpid() for pid, _ in targets):
            raise RuntimeError("Cancel the local runner task instead of stopping its own host.")

        stop_markers: list[Path] = []
        try:
            for pid, _ in targets:
                stop_marker = record_path.with_name(f".stop-{pid}")
                try:
                    write_private_text(stop_marker, "stop\n")
                    stop_markers.append(stop_marker)
                except OSError as error:
                    if not best_effort:
                        raise
                    logger.warning("Failed to write stop marker {}: {}", stop_marker, error)

            for pid, created_at in targets:
                try:
                    process = WorkflowRunner.matching_workflow_process(pid, created_at)
                except psutil.AccessDenied as error:
                    raise RuntimeError(
                        f"Cannot inspect workflow host process {pid} for session {session_name!r}."
                    ) from error
                if process is None:
                    continue
                if os.name != "nt":
                    try:
                        process.terminate()
                    except psutil.NoSuchProcess:
                        pass
                    except psutil.AccessDenied as error:
                        raise RuntimeError(
                            f"Cannot stop workflow host process {pid} for session {session_name!r}."
                        ) from error
                deadline = monotonic() + WorkflowConfig.STOP_TIMEOUT_SECONDS
                killed = False
                poll_interval = 0.015
                while True:
                    try:
                        current = WorkflowRunner.matching_workflow_process(pid, created_at)
                    except psutil.AccessDenied:
                        current = None
                    if current is None:
                        break
                    if not killed and monotonic() >= deadline:
                        logger.warning(
                            "Workflow host {} for session {!r} did not exit within {:.0f}s; killing its process tree.",
                            pid,
                            session_name,
                            WorkflowConfig.STOP_TIMEOUT_SECONDS,
                        )
                        await asyncio.to_thread(
                            terminate_local_pid_tree_sync,
                            pid,
                            grace_seconds=0.0,
                        )
                        killed = True
                        deadline = monotonic() + 5.0
                    elif killed and monotonic() >= deadline:
                        break
                    await asyncio.sleep(poll_interval)
                    poll_interval = min(
                        WorkflowConfig.STOP_POLL_INTERVAL_SECONDS, poll_interval * 1.8
                    )

            if best_effort:

                def _settle_best_effort_record() -> None:
                    with exclusive_file_lock(record_lock_path):
                        settled_record = read_json_object(record_path)
                        if settled_record is not None and (
                            settled_record.get("state") == WorkflowState.RUNNING.value
                            or "pid" in settled_record
                            or "standby_pid" in settled_record
                        ):
                            if settled_record.get("state") == WorkflowState.RUNNING.value:
                                settled_record["state"] = WorkflowState.STOPPED.value
                                settled_record.setdefault("paused_at", time.time())
                            for field_name in (
                                "pid",
                                "process_created_at",
                                "standby_pid",
                                "standby_created_at",
                            ):
                                settled_record.pop(field_name, None)
                            write_private_text(
                                record_path,
                                json.dumps(settled_record, indent=2, allow_nan=False) + "\n",
                            )

                try:
                    await asyncio.to_thread(_settle_best_effort_record)
                except OSError as error:
                    logger.warning("Failed to persist stopped state to {}: {}", record_path, error)
                return WorkflowState.STOPPED

            def _finalize_stopped_record() -> tuple[WorkflowState, dict[str, object]]:
                with exclusive_file_lock(record_lock_path):
                    final_record = json.loads(record_path.read_text(encoding="utf-8"))
                    if not allow_relocated_record and final_record["session_name"] != session_name:
                        raise RuntimeError(
                            f"Workflow session {session_name!r} changed while stopping."
                        )
                    final_state = WorkflowRunner.observe_workflow_state(
                        WorkflowState(final_record["state"]),
                        final_record.get("pid"),
                        final_record.get("process_created_at"),
                    )
                    stale_standby = (
                        "standby_pid" in final_record or "standby_created_at" in final_record
                    )
                    if final_state == WorkflowState.INTERRUPTED or stale_standby:
                        if final_state == WorkflowState.INTERRUPTED:
                            final_record["state"] = WorkflowState.STOPPED
                            final_record["paused_at"] = time.time()
                            final_state = WorkflowState.STOPPED
                            for field_name in ("pid", "process_created_at"):
                                final_record.pop(field_name, None)
                        for field_name in ("standby_pid", "standby_created_at"):
                            final_record.pop(field_name, None)
                        write_private_text(
                            record_path,
                            json.dumps(final_record, indent=2, allow_nan=False) + "\n",
                        )
                    return final_state, final_record

            final_state, final_record = await asyncio.to_thread(_finalize_stopped_record)
        finally:
            for stop_marker in stop_markers:
                with suppress(OSError):
                    stop_marker.unlink(missing_ok=True)
        if not best_effort and teardown_leases:
            workflow_cls = WorkflowRunner.resolve_saved_workflow_class(session_dir, final_record)
            await workflow_cls.cleanup_stopped_session_resources(
                session_dir,
                reason=f"Session {session_name!r} stopped via CLI",
            )
        return final_state

    @staticmethod
    async def delete_workflow_session(session_name: str, output_dir: Path) -> None:
        """Stop `session_name`, release external harness threads, and remove `<output_dir>/<session_name>`.

        Deletion flow:
            stop_workflow_session(best_effort=True)
                --> remove_workflow_storage() on recorded and discovered harness adapters
                --> shutil.rmtree(<output_dir>/<session_name>)
                --> prune stale git worktree entries in `<cache_dir>/repos/` (preserving shared caches)
        """
        session_dir = WorkflowRunner.session_directory(output_dir, session_name)
        if (foreign := find_live_foreign_host_heartbeat_in_tree(session_dir)) is not None:
            live_dir, host, pid = foreign
            if live_dir == session_dir.resolve():
                raise RuntimeError(
                    f"Session {session_name!r} is actively running on host {host!r} "
                    f"(pid={pid}); stop it on {host!r} or via "
                    f"`forersi stop --ssh {host} --session {session_name}` before deleting."
                )
            raise RuntimeError(
                f"Subworkflow {live_dir.name!r} in session {session_name!r} is "
                f"actively running on host {host!r} (pid={pid}); "
                f"stop it on {host!r} or via "
                f"`forersi stop --ssh {host} --session {session_name}` before deleting."
            )
        await WorkflowRunner.stop_workflow_session(session_name, output_dir, best_effort=True)
        record_path = WorkflowRunner.session_record_path(output_dir, session_name)
        # Break import cycle with agent_runtimes, exploration_pool, and workspaces.
        from forersi.agent_runtimes import (
            HARNESS_STORAGE_DIRS,
            AgentRuntime,
            get_agent_runtime_class,
        )
        from forersi.sessions.location import owns_native_harness_storage
        from forersi.workflow_runtimes.base_workflow import SharedCache
        from forersi.workflow_runtimes.evaluation.report import (
            private_eval_directory_for_session,
        )
        from forersi.workflow_runtimes.exploration_pool import (
            EXPLORATION_DB_FILENAME,
            EXPLORATIONS_DIR_NAME,
            ExplorationPool,
        )
        from forersi.workflow_runtimes.exploration_pool.git_lineage import (
            cleanup_deleted_session_git_refs,
        )
        from forersi.workflow_runtimes.workspaces.provisioning import (
            prune_git_common_dir,
            resolve_git_common_dir,
        )

        def _prepare_deletion_targets() -> tuple[
            list[Path],
            list[Path],
            set[type[AgentRuntime]],
            set[Path],
            Path,
        ]:
            recorded_harness: object = None
            saved_cache_dir: object = None
            if record_path.is_file():
                with suppress(OSError, UnicodeError, json.JSONDecodeError):
                    record = json.loads(record_path.read_text(encoding="utf-8"))
                    if isinstance(record, dict):
                        recorded_harness = record.get("harness", AgentConfig.harness)
                        saved_cache_dir = record.get("cache_dir")

            found_runtime_classes: set[type[AgentRuntime]] = {get_agent_runtime_class("codex")}
            if isinstance(recorded_harness, str) and recorded_harness:
                with suppress(ValueError):
                    found_runtime_classes.add(get_agent_runtime_class(recorded_harness))

            targets: list[Path] = []
            pending_dirs = [session_dir]
            seen_dirs: set[Path] = set()
            while pending_dirs:
                current_dir = pending_dirs.pop(0)
                resolved_current_dir = (
                    current_dir.resolve() if current_dir.exists() else current_dir
                )
                if resolved_current_dir in seen_dirs:
                    continue
                seen_dirs.add(resolved_current_dir)
                targets.append(current_dir)
                sub_root = current_dir / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
                if sub_root.is_dir():
                    with suppress(OSError):
                        pending_dirs.extend(
                            p
                            for p in sorted(sub_root.iterdir())
                            if p.is_dir() and not p.is_symlink()
                        )

            owned_targets: list[Path] = []
            ext_common_dirs: set[Path] = set()
            resolved_session_dir = session_dir.resolve()
            for target_dir in targets:
                harnesses_root = WorkflowRunner.harnesses_directory(target_dir)
                if harnesses_root.is_dir():
                    for harness_key, storage_dir in HARNESS_STORAGE_DIRS.items():
                        if (harnesses_root / storage_dir).is_dir():
                            found_runtime_classes.add(get_agent_runtime_class(harness_key))
                if not owns_native_harness_storage(target_dir):
                    continue
                owned_targets.append(target_dir)
                if (target_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME).is_file():
                    with suppress(OSError, sqlite3.Error, ValueError):
                        for item in ExplorationPool(target_dir, read_only=True).list():
                            if item.code_workspace_path:
                                common = resolve_git_common_dir(Path(item.code_workspace_path))
                                if common is not None and not common.is_relative_to(
                                    resolved_session_dir
                                ):
                                    ext_common_dirs.add(common)

            resolved_cache_root = (
                Path(saved_cache_dir).expanduser().resolve()
                if isinstance(saved_cache_dir, str)
                and saved_cache_dir
                and is_directory_usable_for_cache(saved_cache_dir)
                else resolve_project_path(Path("./cache"))
            )
            if owned_targets:
                cleanup_deleted_session_git_refs(
                    owned_targets,
                    external_common_dirs=ext_common_dirs,
                    cache_root=resolved_cache_root,
                )
            return (
                targets,
                owned_targets,
                found_runtime_classes,
                ext_common_dirs,
                resolved_cache_root,
            )

        (
            cleanup_targets,
            owned_cleanup_targets,
            runtime_classes,
            external_git_common_dirs,
            cache_root,
        ) = await asyncio.to_thread(_prepare_deletion_targets)

        for target_dir in cleanup_targets:
            target_cls = await asyncio.to_thread(
                WorkflowRunner.resolve_saved_workflow_class, target_dir
            )
            await target_cls.cleanup_stopped_session_resources(
                target_dir,
                reason=f"Session {session_name!r} deleted",
                retire=True,
            )
            for runtime_class in runtime_classes:
                await runtime_class.remove_workflow_storage(target_dir)

        def _finalize_disk_and_git_cleanup() -> None:
            cleanup_session_agent_working_directories(session_dir)
            remove_directory_tree(session_dir)
            priv_dir = private_eval_directory_for_session(session_dir)
            if priv_dir.exists():
                remove_directory_tree(priv_dir, ignore_errors=True)
            for common_dir in external_git_common_dirs:
                prune_git_common_dir(common_dir)
            if owned_cleanup_targets:
                SharedCache(cache_root).prune_worktrees()

        await asyncio.to_thread(_finalize_disk_and_git_cleanup)

    # ------------------------------------------------------------------
    # Session record mutations and host lifecycle supervision
    # ------------------------------------------------------------------

    @staticmethod
    def update_session_record_fields(
        session_directory: Path,
        updates: Mapping[str, object],
        *,
        output_dir: Path | None = None,
        preserve_mtime_when_not_running: bool = True,
        require_state: WorkflowState | str | None = None,
    ) -> None:
        """Atomically update fields in `runtime/workflow.json` while preserving paused countdown `mtime`."""
        if not updates:
            return
        required_state_val = (
            require_state.value
            if isinstance(require_state, WorkflowState)
            else (str(require_state) if require_state is not None else None)
        )
        candidates = [
            WorkflowRunner.runtime_directory(session_directory) / WorkflowConfig.SESSION_RECORD_NAME
        ]
        if output_dir is not None:
            with suppress(ValueError):
                candidates.append(
                    WorkflowRunner.session_record_path(output_dir, session_directory.name)
                )
        seen_paths: set[Path] = set()
        for candidate in candidates:
            if not candidate.is_file():
                continue
            resolved_path = candidate.resolve()
            if resolved_path in seen_paths:
                continue
            seen_paths.add(resolved_path)
            try:
                with exclusive_file_lock(resolved_path.with_name(".workflow.json.lock")):
                    if not resolved_path.is_file():
                        continue
                    original_stat = resolved_path.stat()
                    payload = json.loads(resolved_path.read_text(encoding="utf-8"))
                    if not isinstance(payload, dict):
                        continue
                    if (
                        required_state_val is not None
                        and str(payload.get("state") or "") != required_state_val
                    ):
                        continue
                    if (
                        updates.get("stopping_mode") == "pause"
                        and payload.get("stopping_mode") == "finish"
                    ):
                        continue
                    if all(payload.get(key) == value for key, value in updates.items()):
                        continue
                    preserve_mtime = preserve_mtime_when_not_running and (
                        str(payload.get("state") or "") != WorkflowState.RUNNING.value
                    )
                    payload.update(updates)
                    write_private_text(
                        resolved_path,
                        json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
                    )
                    if preserve_mtime:
                        os.utime(
                            resolved_path,
                            ns=(original_stat.st_atime_ns, original_stat.st_mtime_ns),
                        )
            except (OSError, ValueError):
                continue

    async def run_supervised_workflow(
        self,
        workspace_id: str,
        process: psutil.Process,
        stop_request: Path,
        *,
        lease_token: str | None = None,
        process_created_at: float | None = None,
        on_ready: Callable[[], None] | None = None,
    ) -> WorkflowState:
        """Run `self.workflow.run` while monitoring cooperative stops, record ownership, and terminal liveness."""
        terminal_socket = terminal_socket_path(self.workflow.terminal_session_name)
        had_terminal_socket = bool(workspace_id) and terminal_socket.exists()
        self.workflow._expected_terminal_socket = terminal_socket if had_terminal_socket else None
        host_pid = process.pid
        session_directory = self.workflow.session_directory
        if (foreign := live_foreign_host_heartbeat(session_directory)) is not None:
            raise RuntimeError(
                f"Session {self.session_name!r} is already running on host {foreign[0]!r} "
                f"(pid={foreign[1]}); stop it there before starting another host."
            )
        if process_created_at is None:
            with suppress(OSError, psutil.Error):
                process_created_at = process_create_time(process)
        write_host_heartbeat(
            session_directory,
            pid=host_pid,
            process_created_at=process_created_at,
            lease_token=lease_token,
        )
        self.workflow._startup_ready_fired = False
        workflow_cancel_sent = False
        watcher: asyncio.Task[None] | None = None
        workflow: asyncio.Task[WorkflowState] | None = None

        def cancel_workflow_once() -> None:
            nonlocal workflow_cancel_sent
            if not workflow_cancel_sent:
                workflow_cancel_sent = True
                if workflow is not None and not workflow.done():
                    workflow.cancel()

        async def watch_host_lifecycle() -> None:
            ownership_deadline = monotonic() + 2.0
            heartbeat_deadline = monotonic() + 10.0
            while True:
                await asyncio.sleep(WorkflowConfig.STOP_POLL_INTERVAL_SECONDS)
                if stop_request.is_file() or self.workflow.is_operator_host_stopping():
                    self.workflow.mark_host_cancelled()
                    cancel_workflow_once()
                    return
                if had_terminal_socket and not terminal_socket.exists():
                    logger.warning(
                        "Terminal socket {} disappeared; stopping workflow host {} for session {!r}.",
                        terminal_socket,
                        host_pid,
                        self.session_name,
                    )
                    self.workflow.mark_host_cancelled()
                    cancel_workflow_once()
                    return
                now = monotonic()
                if now >= heartbeat_deadline:
                    heartbeat_deadline = now + 10.0
                    write_host_heartbeat(
                        session_directory,
                        pid=host_pid,
                        process_created_at=process_created_at,
                        lease_token=lease_token,
                    )
                if now < ownership_deadline:
                    continue
                ownership_deadline = now + 2.0
                if not self.owns_session_record(host_pid):
                    logger.warning(
                        "Session record {} disappeared or was superseded; stopping orphaned host {}.",
                        self.record_path,
                        host_pid,
                    )
                    self.workflow.storage_abandoned = True
                    self.workflow.shutting_down = True
                    cancel_workflow_once()
                    return
                with suppress(OSError, sqlite3.Error, ValueError, RuntimeError):
                    await self.workflow.poll_operator_chat_lifecycle()

        def _handle_workflow_ready() -> None:
            nonlocal watcher
            if self.workflow._run_settlement.is_latched or self.workflow.shutting_down:
                return
            if on_ready is not None:
                on_ready()
            if watcher is None:
                watcher = asyncio.create_task(watch_host_lifecycle())

        self.workflow._on_startup_ready = _handle_workflow_ready
        workflow = asyncio.create_task(self.workflow.run(workspace_id))
        outer_cancelled = False
        try:
            await asyncio.wait((workflow,))
        except asyncio.CancelledError:
            outer_cancelled = True
            workflow_failed_on_its_own = (
                workflow.done() and not workflow.cancelled() and workflow.exception() is not None
            )
            current_task = asyncio.current_task()
            if (
                self.workflow.is_operator_host_stopping()
                or stop_request.is_file()
                or (
                    not workflow_failed_on_its_own
                    and current_task is not None
                    and current_task.cancelling() > 0
                )
            ):
                self.workflow.mark_host_cancelled()
            cancel_workflow_once()
        finally:
            self.workflow._on_startup_ready = None
            if watcher is not None and not watcher.done():
                watcher.cancel()
            # Invariant: drain `workflow` and `watcher` via `asyncio.wait` without re-cancelling
            # `workflow`, so `BaseWorkflow.run()`'s `finally:` (`close_members` and
            # `after_run_teardown` `report.md` publication) always completes even when `SIGTERM`
            # or parent task cancellation arrives milliseconds after `.stop-<pid>`.
            tracked: tuple[asyncio.Task[object], ...] = (
                (workflow, watcher) if watcher is not None else (workflow,)
            )
            while any(not task.done() for task in tracked):
                pending = tuple(task for task in tracked if not task.done())
                if not pending:
                    break
                try:
                    await asyncio.wait(pending)
                except asyncio.CancelledError:
                    outer_cancelled = True
                    if self.workflow.is_operator_host_stopping() or stop_request.is_file():
                        self.workflow.mark_host_cancelled()
                    cancel_workflow_once()
            self.workflow._expected_terminal_socket = None
            clear_host_heartbeat(session_directory, pid=host_pid, lease_token=lease_token)

        workflow_error = None if workflow.cancelled() else workflow.exception()
        if workflow_error is not None:
            if (
                not self.workflow._run_settlement.is_latched
                and not outer_cancelled
                and (self.workflow.is_operator_host_stopping() or stop_request.is_file())
            ):
                self.workflow.mark_host_cancelled()
                return WorkflowState.STOPPED
            raise workflow_error
        if outer_cancelled:
            raise asyncio.CancelledError()
        if workflow.cancelled():
            if not self.workflow.storage_abandoned:
                self.workflow.mark_host_cancelled()
            return WorkflowState.STOPPED
        return self.workflow._run_settlement.apply_before_persistence(
            self.workflow,
            fallback_outcome=workflow.result(),
            stop_marker_exists=stop_request.is_file(),
        )

    def owns_session_record(self, host_pid: int) -> bool:
        """Return False if `self.record_path` was deleted or replaced by a different host PID."""
        if not self.record_path.is_file():
            return False
        try:
            data = json.loads(self.record_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return False
        except (OSError, UnicodeError, json.JSONDecodeError):
            return True
        if not isinstance(data, dict):
            return False
        return data.get("pid") == host_pid or data.get("standby_pid") == host_pid

    def write_session_record(
        self,
        state: WorkflowState,
        process: psutil.Process | None,
        *,
        standby: bool = False,
        defer_portable_snapshot: bool = False,
    ) -> None:
        """Atomically write `runtime/workflow.json` with session identity, paths, config, and host PID."""
        workflow_config = self.workflow.config

        record_lock_path = (
            self.session_dir / WorkflowConfig.RUNTIME_DIR_NAME / ".workflow.json.lock"
        )
        record_lock_path.parent.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
        with exclusive_file_lock(record_lock_path):
            prior_paused_at: float | None = None
            if self.record_path.is_file():
                with suppress(OSError, UnicodeError, json.JSONDecodeError):
                    prior_stat = self.record_path.stat()
                    prior_raw = json.loads(self.record_path.read_text(encoding="utf-8"))
                    if isinstance(prior_raw, dict):
                        if (
                            self.initial_record_written
                            or standby
                            or process is None
                            or self.workflow.standby
                        ):
                            saved_cap = prior_raw.get("account_concurrency_cap")
                            if (
                                isinstance(saved_cap, int)
                                and not isinstance(saved_cap, bool)
                                and saved_cap >= 1
                            ):
                                workflow_config.account_concurrency_cap = saved_cap
                        if (
                            state != WorkflowState.RUNNING
                            and str(prior_raw.get("state") or "") != WorkflowState.RUNNING.value
                        ):
                            saved_paused_at = prior_raw.get("paused_at")
                            if (
                                isinstance(saved_paused_at, int | float)
                                and not isinstance(saved_paused_at, bool)
                                and math.isfinite(float(saved_paused_at))
                                and float(saved_paused_at) > 0.0
                            ):
                                prior_paused_at = float(saved_paused_at)
                            else:
                                prior_paused_at = prior_stat.st_mtime_ns / 1_000_000_000.0

            elif (
                not self.initial_record_written
                and workflow_config.account_concurrency_cap
                == WorkflowConfig.DEFAULT_ACCOUNT_CONCURRENCY_CAP
            ):
                from forersi.agent_runtimes.account_profiles import (
                    effective_account_concurrency_cap,
                )

                inherited_cap = effective_account_concurrency_cap(self.session_dir)
                if inherited_cap >= 1:
                    workflow_config.account_concurrency_cap = inherited_cap

            spec_path, spec_suffix = split_workflow_spec_class_suffix(self.workflow_spec)
            stored_spec_path = to_session_relative_path(self.session_dir, spec_path)
            stored_workflow_spec = (
                f"{stored_spec_path}{spec_suffix}"
                if stored_spec_path and stored_spec_path != spec_path
                else self.workflow_spec
            )
            record: dict[str, object] = {
                "session_name": self.session_name,
                "workflow_name": self.workflow.workflow_name,
                "workflow_spec": stored_workflow_spec,
                "harness": self.workflow.default_agent_config.harness,
                "entry_model": workflow_config.entry_model,
                "entry_effort": workflow_config.entry_effort,
                "max_attempts": workflow_config.max_attempts,
                "account_concurrency_cap": workflow_config.account_concurrency_cap,
                "elastic_slots": workflow_config.elastic_slots,
                "drain_on_budget": workflow_config.drain_on_budget,
                "supports_progress_charts": self.workflow.has_progress_charts(),
                "task": (
                    to_session_relative_path(self.session_dir, workflow_config.task)
                    if workflow_config.task is not None
                    else None
                ),
                "session_uuid": self.workflow.session_uuid,
                "cache_dir": str(self.workflow.cache_directory),
                "working_directory": to_session_relative_path(
                    self.session_dir, self.working_directory
                )
                or str(self.working_directory),
                "agent_working_directory": to_session_relative_path(
                    self.session_dir, self.workflow.agent_working_directory
                )
                or str(self.workflow.agent_working_directory),
                "context_scope_root": to_session_relative_path(
                    self.session_dir, self.workflow.context_scope_root
                )
                or str(self.workflow.context_scope_root),
                "binds_launch_repository_cwd": self.workflow.binds_launch_repository_cwd,
                "python_executable": sys.executable,
                "state": state,
            }
            if self.parent_node_id is not None:
                record["parent_node_id"] = self.parent_node_id
            if self.reference_sessions:
                record["references"] = [
                    {"name": reference.name, "directory": str(reference.directory)}
                    for reference in self.reference_sessions
                ]
            if self.workflow.session_skills:
                record["skills"] = [skill.slug for skill in self.workflow.session_skills]
            if self.workflow.session_knowledge:
                record["knowledge"] = [kb.slug for kb in self.workflow.session_knowledge]
            custom_kb_dirs = [
                to_session_relative_path(self.session_dir, Path(p).resolve())
                or str(Path(p).resolve())
                for p in getattr(self.workflow, "custom_knowledge_dirs", ())
            ]
            if custom_kb_dirs:
                record["knowledge_dirs"] = custom_kb_dirs
            if state != WorkflowState.RUNNING:
                if self.workflow.stop_reason:
                    record["stop_reason"] = self.workflow.stop_reason
                if self.workflow.stop_error_category:
                    record["stop_error_category"] = str(self.workflow.stop_error_category)
                record["paused_at"] = (
                    prior_paused_at
                    if (
                        prior_paused_at is not None
                        and (standby or process is None or self.workflow.standby)
                    )
                    else time.time()
                )
            if standby and process is not None:
                record["standby_pid"] = process.pid
                record["standby_created_at"] = process_create_time(process)
            elif process is not None:
                record["pid"] = process.pid
                record["process_created_at"] = process_create_time(process)
            write_private_text(self.record_path, json.dumps(record, indent=2) + "\n")
            self.initial_record_written = True
        if not defer_portable_snapshot:
            snapshot_portable_session_assets(
                self.session_dir,
                task_path=workflow_config.task,
                workflow_spec=self.workflow_spec,
            )


def parse_saved_reference_sessions(
    raw: object,
    *,
    output_dir: Path | None = None,
    prefer_sibling: bool = False,
    session_root: Path | None = None,
) -> tuple[ReferenceSession, ...]:
    """Parse persisted `references` entries from `runtime/workflow.json` into live `ReferenceSession`s."""
    if not isinstance(raw, list):
        return ()
    resolved_session_root = session_root.resolve() if session_root is not None else None
    parsed: list[ReferenceSession] = []
    for entry in raw:
        if not isinstance(entry, dict):
            continue
        name = entry.get("name")
        directory = entry.get("directory")
        if isinstance(name, str) and name and isinstance(directory, str) and directory:
            sibling_dir = (output_dir / name).resolve() if output_dir is not None else None
            resolved_dir = (
                None if is_foreign_os_path(directory) else Path(directory).expanduser().resolve()
            )
            if (
                prefer_sibling
                and sibling_dir is not None
                and sibling_dir.is_dir()
                and sibling_dir != resolved_session_root
            ):
                parsed.append(ReferenceSession(name=name, directory=sibling_dir))
            elif (
                resolved_dir is not None
                and resolved_dir.is_dir()
                and resolved_dir != resolved_session_root
            ):
                parsed.append(ReferenceSession(name=name, directory=resolved_dir))
            elif (
                sibling_dir is not None
                and sibling_dir.is_dir()
                and sibling_dir != resolved_session_root
            ):
                parsed.append(ReferenceSession(name=name, directory=sibling_dir))
            else:
                # Break import cycle with sessions.manager -> workflow_runner.
                from forersi.sessions.manager import resolve_session_storage

                fallback_root = (
                    output_dir
                    if output_dir is not None
                    else (resolved_dir.parent if resolved_dir is not None else Path.cwd())
                )
                with suppress(OSError, sqlite3.Error):
                    bound_root = resolve_session_storage(name, fallback_root).resolve()
                    bound_dir = (bound_root / name).resolve()
                    if bound_dir.is_dir() and bound_dir != resolved_session_root:
                        parsed.append(ReferenceSession(name=name, directory=bound_dir))
    return tuple(parsed)
