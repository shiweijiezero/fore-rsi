# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Shared `BaseCoordinatorAgent` entry agent, task-intake validation, and `operator_intent.md` persistence.

Owns the user-facing `Coordinator` agent class, `--task` startup intake, `TaskSubmission`
normalization/validation/commit, `operator_intent.md` single-truth charter maintenance, and
Coordinator-driven pool resume/stop/rotation helpers for `TaskPoolWorkflow` subclasses.
"""

from __future__ import annotations

import asyncio
import os
import re
import sqlite3
import sys
import time
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, ClassVar

from loguru import logger
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import Field, ValidationError

from forersi.agent_runtimes import canonical_harness_name
from forersi.agent_runtimes.authentication import (
    default_harness_allocation_model,
    normalize_and_validate_harness_model_effort,
)
from forersi.agent_runtimes.tools.tool_mcp import register_agent_tool
from forersi.agent_runtimes.usage.summary import format_usd
from forersi.config import (
    AgentConfig,
    CanonicalHarness,
    ReasoningEffort,
    WorkflowConfig,
    user_pricing_path,
)
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    exclusive_file_lock,
    safe_expanduser,
    write_private_text,
)
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes.agent_scheduler import AgentAllocation, infer_model_family
from forersi.workflow_runtimes.base_agent import AgentState, BaseAgent
from forersi.workflow_runtimes.coordinator_loop import (
    CoordinatorStep,
    clear_coordinator_events,
    drain_coordinator_notices,
    write_coordinator_register,
)
from forersi.workflow_runtimes.exploration_pool.task import (
    TaskRevision,
    TaskSubmission,
    check_team_backends_ready,
    find_unpriced_budget_models,
    read_task_budgets,
    write_discovered_landmarks,
)
from forersi.workflow_runtimes.exploration_pool.task_state import (
    CADENCE_CONSTRAINT_FIELDS,
    CADENCE_DEFAULT_VALUES,
    read_latest_task_revision_with_number,
    resolve_exploration_cadence_policy,
)
from forersi.workflow_runtimes.handoffs.briefing import write_pending_turn1_briefing
from forersi.workflow_runtimes.handoffs.turn_errors import (
    AgentStepSubmissionError,
    extract_quota_errors,
    first_recoverable_fault,
)
from forersi.workflow_runtimes.knowledge.shared_docs import (
    OPERATOR_INTENT_FILENAME,
    OPERATOR_INTENT_STATE_FILENAME,
    bump_operator_intent_revision,
    read_operator_intent_revision,
    resolve_session_brief_path,
    split_operator_intent_document,
)
from forersi.workflow_runtimes.monitoring.budget_pacing import (
    read_parent_outer_session_dir,
    resolve_effective_session_budget_and_usage,
)
from forersi.workflow_runtimes.state_graph import ExpectedToolCalls
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner
from forersi.workflow_runtimes.workgroup import Workgroup

if TYPE_CHECKING:
    from forersi.workflow_runtimes.task_pool_workflow import TaskPoolWorkflow

OPERATOR_INTENT_STATE_FILENAME = ".operator-intent-revision.json"
_MAX_COORDINATOR_DECISION_LOG_ENTRIES = 64
_MAX_ROTATION_HANDOFF_ATTEMPTS = 3

__all__ = [
    "OPERATOR_INTENT_STATE_FILENAME",
    "BaseCoordinatorAgent",
    "SubmissionFileInput",
    "TaskSubmissionInput",
    "build_default_healthy_role_skeleton",
    "bump_operator_intent_revision",
    "commit_coordinator_task_submission",
    "coordinator_transcript_paths",
    "default_role_skeleton_quotas",
    "format_operator_steering_directive",
    "format_task_comments",
    "is_task_charter_intent_source",
    "normalize_and_validate_team_allocations",
    "operator_intent_file_path",
    "read_operator_intent_revision",
    "record_operator_intent",
    "record_task_submission_intent",
    "resolve_coordinator_task_submission",
    "resume_pool_workflow",
    "rotate_coordinator_session",
    "stop_pool_workflow",
    "sync_live_session_record_flags",
]

TaskSubmissionInput = Annotated[
    TaskSubmission | None,
    Field(
        description=(
            "Inline `TaskSubmission` payload (omit or leave null when passing `submission_file`)."
        )
    ),
]
SubmissionFileInput = Annotated[
    str | None,
    Field(
        description=(
            "Path (relative to the session directory or absolute) to a UTF-8 JSON file containing "
            "the `TaskSubmission` object. Recommended for detailed, CJK, or shell-quoted task specs "
            "(especially on `agy`) so large nested payloads are never dropped in transit."
        )
    ),
]


class BaseCoordinatorAgent(BaseAgent):
    """Shared user-facing `Coordinator` entry agent for `TaskPoolWorkflow` subclasses."""

    role_name = "Coordinator"
    activity_kind = "coordinating"
    operator_chat_owned = True
    parse_task_tools = ExpectedToolCalls(step="parse_task", tools=frozenset({"submit_task"}))
    ROTATION_QUIET_SETTLE_SECONDS: ClassVar[float] = 1.2

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: TaskPoolWorkflow,
        coordinator_tools: Sequence[Callable[..., Awaitable[Any]]],
    ) -> None:
        """Bind `coordinator_tools` + `rotate_coordinator_session` and render Coordinator prompts."""
        self.workflow: Any = workflow
        self.task = workflow.task
        self.operator_rotation_requested = False
        self.operator_rotation_requested_at = 0.0
        self.operator_rotation_in_flight = False
        self._rotation_backoff_until = 0.0
        self._rotation_failure_count = 0
        self.active_coordinator_event_ids: tuple[str, ...] = ()
        self.active_closeout_candidate_id: str | None = None
        self.active_closeout_intent_revision: int | None = None
        self.verify_closeout_in_flight = False
        tools = [register_agent_tool(tool, workflow=workflow) for tool in coordinator_tools]
        for builtin_tool in (
            self.get_session_overview,
            self.resume_workflow,
            self.stop_workflow,
        ):
            if not any(existing.__name__ == builtin_tool.__name__ for existing in tools):
                tools.append(register_agent_tool(builtin_tool, workflow=workflow))
        if not any(tool.__name__ == rotate_coordinator_session.__name__ for tool in tools):
            tools.append(register_agent_tool(rotate_coordinator_session, coordinator=self))
        if workflow.is_resident_coordinator_enabled():
            tools.extend(
                [
                    register_agent_tool(self.complete_escalation_arbitration),
                    register_agent_tool(self.complete_closeout_verification),
                ]
            )
        super().__init__(agent_name, workgroup, agent_config, workflow=workflow, tools=tools)
        startup_env_snapshot = (
            _build_startup_environment_snapshot(workflow)
            if workflow.config.task is None
            and workflow.task.current_task is None
            and not workflow.resume
            and not workflow.standby
            else ""
        )
        self.update_system_prompt(
            merge_prompts(
                [
                    workflow.render_role_prompt("common/system.j2", {"role_name": self.role_name}),
                    workflow.render_role_prompt(
                        "coordinator/system.j2",
                        {
                            "role_name": self.role_name,
                            "startup_environment_snapshot": startup_env_snapshot,
                        },
                    ),
                ]
            )
        )

    async def get_session_overview(self, *, workflow: TaskPoolWorkflow) -> dict[str, object]:
        """Return a read-only zero-side-effect snapshot of session progress, spend, team state, and defaults."""
        overview, env_snapshot = await asyncio.to_thread(
            lambda: (
                workflow.global_situation_snapshot(),
                _build_startup_environment_snapshot(workflow),
            )
        )
        return {
            "overview": overview,
            "environment": env_snapshot,
        }

    def deliver_inbox_message(
        self,
        message: str,
        *,
        sender: BaseAgent | str | None = "workflow",
        coalesce_key: str | None = None,
    ) -> None:
        """Record a non-blocking workflow or outer-layer notice in `Coordinator`'s inbox."""
        cleaned = message.strip()
        if not cleaned:
            return
        self.add_to_inbox(cleaned, sender=sender, coalesce_key=coalesce_key)

    async def resume_workflow(self, *, workflow: TaskPoolWorkflow) -> dict[str, object]:
        """Resume execution of a paused, stopped, or standby workflow session."""
        rev = await resume_pool_workflow(workflow)
        await workflow.activate_from_coordinator()
        workflow.on_coordinator_resumed()
        return {
            "resumed": True,
            "revision_number": rev.revision_number,
            "resumed_revision_number": rev.revision_number,
        }

    async def stop_workflow(
        self,
        reason: str,
        *,
        finish_task: bool = False,
        workflow: TaskPoolWorkflow,
    ) -> dict[str, object]:
        """Pause resumably (`finish_task=False`) or conclude (`finish_task=True`) the active session."""
        cleaned = reason.strip()
        if not cleaned:
            raise ToolError("`reason` must be non-empty.")
        return stop_pool_workflow(workflow, cleaned, finish_task=finish_task)

    def _prepare_coordinator_settlement(
        self,
        tool_name: str,
        summary: str,
        followup_directions: Sequence[str] | None,
    ) -> tuple[str, list[str]]:
        self.require_tool_submission(tool_name)
        cleaned_summary = summary.strip()
        if not cleaned_summary:
            raise ToolError("`summary` must be non-empty.")
        cleaned_dirs = [
            item.strip() for item in (followup_directions or ()) if item and item.strip()
        ]
        return cleaned_summary, cleaned_dirs

    def _append_coordinator_decision_log(self, entry: str) -> None:
        log = self.workflow.coordinator_decision_log
        log.append(entry)
        if len(log) > _MAX_COORDINATOR_DECISION_LOG_ENTRIES:
            del log[:-_MAX_COORDINATOR_DECISION_LOG_ENTRIES]

    async def _finalize_coordinator_settlement(
        self,
        step: CoordinatorStep,
        log_label: str,
        cleaned_summary: str,
    ) -> None:
        stamp = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%SZ")
        self._append_coordinator_decision_log(f"[{stamp}] {log_label}: {cleaned_summary}")
        if self.active_coordinator_event_ids:
            self.workflow.record_settled_coordinator_events(self.active_coordinator_event_ids)
        await asyncio.to_thread(
            write_coordinator_register,
            self.workflow,
            active_state=step,
        )
        self.workflow.save_checkpoint()

    async def complete_escalation_arbitration(
        self,
        summary: str,
        *,
        clarified_intent_update: str | None = None,
        followup_directions: list[str] | None = None,
    ) -> dict[str, object]:
        """Settle `ARBITRATE_ESCALATION` with a primary-evidence decision and optional team follow-up."""
        cleaned_summary, cleaned_directions = self._prepare_coordinator_settlement(
            "complete_escalation_arbitration", summary, followup_directions
        )
        if clarified_intent_update and clarified_intent_update.strip():
            clarified = clarified_intent_update.strip()
            await asyncio.to_thread(
                record_operator_intent,
                self.workflow.session_directory,
                source="Task requirement clarification",
                note=clarified,
            )
            await self.workflow.relay_operator_intent_update(
                clarified,
                sender=self.get_full_name(),
            )
        if cleaned_directions:
            self.workflow.enqueue_coordinator_followup_directions(
                cleaned_directions,
                source_summary=cleaned_summary,
            )
        await self._finalize_coordinator_settlement(
            CoordinatorStep.ARBITRATE_ESCALATION, "ARBITRATE_ESCALATION", cleaned_summary
        )
        return {"arbitrated": True, "summary": cleaned_summary}

    async def complete_closeout_verification(
        self,
        approved: bool,
        summary: str,
        *,
        inspected_primary_paths: list[str] | None = None,
        followup_directions: list[str] | None = None,
    ) -> dict[str, object]:
        """Settle `VERIFY_CLOSEOUT` by approving final closeout hooks + `TaskStop` or returning gaps to workers."""
        cleaned_summary, cleaned_directions = self._prepare_coordinator_settlement(
            "complete_closeout_verification", summary, followup_directions
        )
        if not self.workflow.has_pending_closeout_request():
            if not approved:
                effective_dirs = cleaned_directions or [cleaned_summary]
                self.workflow.enqueue_coordinator_followup_directions(
                    effective_dirs,
                    source_summary=cleaned_summary,
                )
                await asyncio.to_thread(
                    record_operator_intent,
                    self.workflow.session_directory,
                    source="Coordinator closeout follow-up",
                    note=(
                        f"Hold off on closing out: items still open:\n{cleaned_summary}\n"
                        + "\n".join(f"- {d}" for d in effective_dirs)
                    ),
                )
                await self.workflow.relay_operator_intent_update(
                    f"Hold off on closing out: items still open:\n{cleaned_summary}",
                    sender=self.get_full_name(),
                )
                await self._finalize_coordinator_settlement(
                    CoordinatorStep.VERIFY_CLOSEOUT,
                    "VERIFY_CLOSEOUT (rejected_for_followup)",
                    cleaned_summary,
                )
                return {
                    "approved": False,
                    "stale": True,
                    "summary": cleaned_summary,
                    "followup_directions": effective_dirs,
                }
            if self.active_coordinator_event_ids:
                self.workflow.record_settled_coordinator_events(self.active_coordinator_event_ids)
                self.workflow.save_checkpoint()
            return {
                "approved": False,
                "stale": True,
                "summary": cleaned_summary,
                "reason": "No pending closeout request remains active (already settled or cleared).",
            }
        if approved:
            pending_intents = await drain_coordinator_notices(self.workflow, self)
            current_intent_rev = await asyncio.to_thread(
                read_operator_intent_revision,
                self.workflow.session_directory,
            )
            intent_rev_advanced = (
                self.active_closeout_intent_revision is not None
                and current_intent_rev > self.active_closeout_intent_revision
            )
            if pending_intents or intent_rev_advanced:
                self.active_closeout_intent_revision = current_intent_rev
                intent_path = operator_intent_file_path(self.workflow.session_directory)
                notice_clause = (
                    f" New notice(s): {'; '.join(ev.summary for ev in pending_intents)}."
                    if pending_intents
                    else ""
                )
                raise ToolError(
                    "New operator steering arrived while auditing closeout."
                    f"{notice_clause} Read `{intent_path}` first before approving closeout, "
                    "and call `complete_closeout_verification(approved=False, ...)` with follow-up "
                    "directions if the new requirement is not yet satisfied."
                )
        cleaned_paths = [p.strip() for p in (inspected_primary_paths or ()) if p and p.strip()]
        if approved and not cleaned_paths:
            raise ToolError(
                "`complete_closeout_verification(approved=True)` requires at least one non-empty "
                "`inspected_primary_paths` entry naming the primary deliverables or artifacts "
                "verified on disk."
            )

        def _missing_inspected_path() -> str | None:
            for raw_path in cleaned_paths:
                resolved = safe_expanduser(raw_path)
                if not resolved.is_absolute():
                    resolved = (self.workflow.session_directory / resolved).resolve()
                if not resolved.exists():
                    return raw_path
            return None

        if cleaned_paths and (missing_path := await asyncio.to_thread(_missing_inspected_path)):
            raise ToolError(
                f"`inspected_primary_paths` entry `{missing_path}` does not exist on disk."
            )
        if not approved and not cleaned_directions:
            cleaned_directions = [cleaned_summary]
        verified_cid = self.active_closeout_candidate_id
        current_pending_cid = self.workflow.pending_closeout_candidate_id()
        concurrent_newer_closeout = (
            not approved
            and verified_cid is not None
            and current_pending_cid is not None
            and current_pending_cid != verified_cid
        )
        saved_pending_fields: dict[str, object] = {}
        ckpt = getattr(self.workflow, "checkpoint", None)
        if concurrent_newer_closeout and ckpt is not None:
            for field_name in (
                "pending_closeout_due",
                "pending_closeout_candidate_id",
                "pending_closeout_stop_condition",
                "pending_closeout_evidence",
                "pending_stop_condition",
                "pending_stop_evidence",
            ):
                if hasattr(ckpt, field_name):
                    saved_pending_fields[field_name] = getattr(ckpt, field_name)
        result = await self.workflow.apply_coordinator_closeout_verdict(
            approved=bool(approved),
            summary=cleaned_summary,
            followup_directions=cleaned_directions,
        )
        restored_pending = False
        if saved_pending_fields and ckpt is not None:
            for field_name, field_value in saved_pending_fields.items():
                if getattr(ckpt, field_name, None) != field_value:
                    setattr(ckpt, field_name, field_value)
                    restored_pending = True
        recorded_missing = bool(
            self.active_coordinator_event_ids
            and not self.workflow.settled_coordinator_event_ids().issuperset(
                self.active_coordinator_event_ids
            )
        )
        if recorded_missing:
            self.workflow.record_settled_coordinator_events(self.active_coordinator_event_ids)
        if verified_cid and isinstance(result, dict):
            result = {**result, "candidate_id": verified_cid}
        await asyncio.to_thread(
            write_coordinator_register,
            self.workflow,
            active_state=CoordinatorStep.VERIFY_CLOSEOUT,
        )
        if restored_pending or recorded_missing:
            self.workflow.save_checkpoint()
        return result

    async def close(self, *, retire: bool = True) -> None:
        """Cancel any pending operator rotation task before closing the Coordinator runtime."""
        task = self._operator_rotation_task
        self._operator_rotation_task = None
        if task is not None and not task.done() and task is not asyncio.current_task():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        await super().close(retire=retire)

    def coordinator_rotation_notice(self) -> str | None:
        """Return a natural rotation heads-up when Coordinator reaches its compaction watermark."""
        if self.operator_rotation_requested or self.operator_rotation_in_flight:
            return None
        rotation_reason = self.evaluate_window_lifecycle_decision().reason
        if rotation_reason is None:
            return None
        threshold_phrase = (
            "passed the 5-compaction ceiling"
            if rotation_reason.startswith("post_compaction_ceiling_exceeded")
            else "reached the post-4-compaction 55% context watermark"
        )
        return (
            f"Heads-up: your Coordinator conversation has {threshold_phrase}. "
            "After finishing your current turn, ask naturally in one plain sentence whether the "
            "user would like to refresh the Coordinator conversation now (preserving all verbatim "
            "user prompts, recent visible dialogue, and live ledgers), and call "
            "`rotate_coordinator_session` once they agree."
        )
    def request_operator_confirmed_rotation(self, *, from_ui: bool = False) -> dict[str, object]:
        """Arm an operator-confirmed lossless Coordinator refresh for execution on turn settle."""
        _ = from_ui
        self.operator_rotation_requested = True
        self.operator_rotation_requested_at = time.monotonic()
        self._rotation_backoff_until = 0.0
        return {
            "scheduled": True,
            "instruction": (
                "Reply in one short plain sentence confirming that the Coordinator conversation is "
                "refreshing now with full verbatim user history and live ledgers, and make no "
                "further tool calls."
            ),
        }

    def is_operator_rotation_busy(self, *, check_transcript_mtime: bool = True) -> bool:
        """Return whether an active turn or recent transcript write is still settling on Coordinator."""
        if (
            self.operator_rotation_in_flight
            or self.foreground_turn_lock.locked()
            or self.agent_runtime.is_operator_turn_busy()
        ):
            return True
        now = time.monotonic()
        if (now - self.operator_rotation_requested_at) < self.ROTATION_QUIET_SETTLE_SECONDS:
            return True
        if (
            self.agent_runtime.last_stream_activity_at > 0.0
            and (now - self.agent_runtime.last_stream_activity_at)
            < self.ROTATION_QUIET_SETTLE_SECONDS
        ):
            return True
        if check_transcript_mtime:
            return self._has_recent_transcript_write()
        return False

    def _has_recent_transcript_write(self) -> bool:
        wall_now = time.time()
        for path in self.agent_runtime.conversation_files():
            with suppress(OSError):
                age = wall_now - path.stat().st_mtime
                if 0.0 <= age < self.ROTATION_QUIET_SETTLE_SECONDS:
                    return True
        return False

    async def poll_operator_confirmed_rotation(self) -> bool:
        """Execute a pending operator-confirmed Coordinator refresh once the active turn is idle."""
        if (
            not self.operator_rotation_requested
            or self.workflow.shutting_down
            or time.monotonic() < self._rotation_backoff_until
            or self.is_operator_rotation_busy(check_transcript_mtime=False)
        ):
            return False
        if await asyncio.to_thread(self._has_recent_transcript_write):
            return False
        return await self.execute_operator_confirmed_rotation()

    def build_coordinator_handoff_note(self) -> str:
        """Refresh `coordinator_register.md` and return a concise Coordinator rotation note."""
        write_coordinator_register(
            self.workflow,
            active_state=CoordinatorStep.RESIDENT_WATCH,
        )
        return (
            "Operator-confirmed Coordinator refresh: preserve exact user preferences without "
            "repeating already-answered setup questions, decode true user value into "
            "`operator_intent.md`, answer status questions directly from live session state "
            "without interrupting healthy workers, and greet the user in one concise natural "
            "sentence confirming the refreshed window is ready."
        )

    def build_store_recovery_handoff_note(self) -> str:
        """Refresh `coordinator_register.md` and return the Coordinator store-recovery note."""
        return self.build_coordinator_handoff_note()

    async def execute_operator_confirmed_rotation(self) -> bool:
        """Archive the degraded Coordinator transcript, persist Class-1 heritage, rebind, and greet.

        Rotation flow (all under `foreground_turn_lock`):
            re-verify `is_operator_turn_busy()` --> flush turn usage & build handoff note
                --> `reset_conversation(allow_operator_chat_reset=True, rebind_entry_pane=False)`
                --> `write_pending_turn1_briefing` BEFORE `rebind_live_entry_pane(focus=False)`
                --> `execute_locked_submission("coordinator_handoff")` with quota recovery & backoff
        """
        if (
            self.operator_rotation_in_flight
            or self.workflow.shutting_down
            or time.monotonic() < self._rotation_backoff_until
        ):
            return False
        was_explicit_request = self.operator_rotation_requested
        self.operator_rotation_in_flight = True
        self.operator_rotation_requested = False
        try:
            async with self.foreground_turn_lock:
                if self.workflow.shutting_down or self.agent_runtime.closed:
                    return False
                if self.agent_runtime.is_operator_turn_busy():
                    if was_explicit_request:
                        self.operator_rotation_requested = True
                    return False
                was_live_entry = (
                    bool(self.agent_runtime.workspace_id)
                    and self.agent_runtime.is_entry_pane
                    and self.agent_runtime.has_live_pane_process()
                    and not self.agent_runtime.closed
                )
                with suppress(OSError, ValueError, sqlite3.Error):
                    await asyncio.to_thread(self.workflow.record_member_turn_usage, self)
                handoff_note = await asyncio.to_thread(self.build_coordinator_handoff_note)
                reset_ok = await self.reset_conversation(
                    allow_operator_chat_reset=True,
                    rebind_entry_pane=False,
                )
                if not reset_ok:
                    return False
                await asyncio.to_thread(
                    write_pending_turn1_briefing,
                    self.workflow.workflow_runtime_directory,
                    self.get_full_name(),
                    kind="boundary",
                    reason="operator_confirmed_coordinator_rotation",
                    note=handoff_note,
                    role=self.role_name,
                    planned=True,
                )
                if was_live_entry:
                    await self.agent_runtime.rebind_live_entry_pane(focus=False)

                handoff_prompt = (
                    "Your Coordinator conversation was refreshed. Follow your Turn-1 handoff "
                    "briefing above and post one short natural sentence letting the user know "
                    "the refreshed window is ready."
                )
                for attempt in range(_MAX_ROTATION_HANDOFF_ATTEMPTS):
                    try:
                        await self.execute_locked_submission(
                            handoff_prompt,
                            expected=None,
                            step="coordinator_handoff",
                        )
                        self._rotation_failure_count = 0
                        self._rotation_backoff_until = 0.0
                        self.workflow.publish_agent_states()
                        return True
                    except TURN_RUNTIME_EXCEPTIONS as error:
                        if attempt + 1 < _MAX_ROTATION_HANDOFF_ATTEMPTS and (
                            await self.try_recover_coordinator_quota(error)
                        ):
                            continue
                        self._rotation_failure_count += 1
                        backoff = min(300.0, 15.0 * (2 ** (self._rotation_failure_count - 1)))
                        self._rotation_backoff_until = time.monotonic() + backoff
                        logger.warning(
                            "Coordinator handoff turn failed for {} (backoff {:.0f}s): {}",
                            self.get_full_name(),
                            backoff,
                            error,
                        )
                        return False
                return False
        except TURN_RUNTIME_EXCEPTIONS as error:
            self._rotation_failure_count += 1
            backoff = min(300.0, 15.0 * (2 ** (self._rotation_failure_count - 1)))
            self._rotation_backoff_until = time.monotonic() + backoff
            logger.warning(
                "Coordinator rotation failed for {} (backoff {:.0f}s): {}",
                self.get_full_name(),
                backoff,
                error,
            )
            return False
        finally:
            self.operator_rotation_in_flight = False

    async def receive_task(self) -> None:
        """Parse `--task` once when configured; subsequent Coordinator turns are operator-driven."""
        task_file = self.workflow_config.task
        reparse = bool(getattr(self.workflow, "subworkflow_reparse_task", False))
        if task_file is None or (self.task.current_task is not None and not reparse):
            return
        if self.workflow.shutting_down or (self.task.current_task is not None and not reparse):
            return
        from forersi.sessions.location import PORTABLE_TASK_FILENAME
        from forersi.workflow_runtimes.exploration_pool.starter_tasks import builtin_task_data_dir

        startup_task_file = task_file
        if builtin_task_data_dir(task_file) is not None:
            portable_task = (
                self.workflow.session_directory
                / WorkflowConfig.RUNTIME_DIR_NAME
                / "task"
                / PORTABLE_TASK_FILENAME
            )
            if portable_task.is_file() and (portable_task.parent / "data").is_dir():
                startup_task_file = portable_task.resolve()
        submission_path = (
            self.workflow.session_directory
            / WorkflowConfig.RUNTIME_DIR_NAME
            / "task"
            / "submission.json"
        ).resolve()
        effective_entry_model = (
            self.workflow.config.entry_model or self.workflow.default_agent_config.model
        )
        effective_entry_effort = (
            self.workflow.config.entry_effort
            if self.workflow.config.entry_effort is not None
            else (
                self.workflow.default_agent_config.effort
                if self.workflow.config.entry_model is None
                else None
            )
        )
        default_role_skeleton_summary = _format_default_role_skeleton_summary(self.workflow)
        startup_intake_block = await asyncio.to_thread(
            _build_startup_intake_context,
            startup_task_file,
            session_directory=self.workflow.session_directory,
            working_directory=self.workflow.working_directory,
            default_harness=canonical_harness_name(self.workflow.default_agent_config.harness),
            default_model=effective_entry_model,
            default_effort=effective_entry_effort,
            entry_model=self.workflow.config.entry_model,
            cli_cost_budget=self.workflow.cli_cost_budget,
            cli_time_budget=self.workflow.cli_time_budget,
            default_role_skeleton_summary=default_role_skeleton_summary,
        )
        submission_file_hint = (
            "For detailed, CJK, or shell-quoted task specs (especially on `agy`), write the "
            f"`TaskSubmission` JSON object directly to `{submission_path}` via `write_file` "
            "and call `submit_task(submission_file=...)` instead of nesting the entire payload inline."
        )
        prompt = merge_prompts(
            [
                self.workflow.render_role_prompt(
                    "common/user.j2",
                    {
                        "viewer_workgroup": self.workgroup.workgroup_name,
                        "viewer_member": self.get_full_name(),
                    },
                ),
                self.workflow.render_role_prompt(
                    "coordinator/parse_task.j2",
                    {
                        "startup_task_file": str(startup_task_file),
                        "attached_inner_session": self.workflow.config.attach_inner,
                    },
                ),
                startup_intake_block,
                submission_file_hint,
            ]
        )
        submitted = False
        while not self.workflow.shutting_down:
            try:
                submitted = await self.request_submission(
                    prompt,
                    self.parse_task_tools,
                    max_attempts=2,
                    retry_prompt=(
                        f"Your task analysis for `{startup_task_file}` is already in context: "
                        f"write the `TaskSubmission` JSON to `{submission_path}` if not yet "
                        "written and call `submit_task(submission_file=...)` directly now without "
                        "repeating prior reads or prose."
                    ),
                )
                break
            except BaseException as error:
                if await self.try_recover_coordinator_quota(error):
                    continue
                if first_recoverable_fault(error) is not None:
                    if not await asyncio.to_thread(self.has_substantive_work_history):
                        await self.discard_unsettled_conversation(rebind_entry_pane=False)
                    self.workflow.shutting_down = True
                raise
        if not submitted:
            if self.workflow.shutting_down:
                return
            attempts = min(self.workflow_config.max_attempts, 2)
            raise AgentStepSubmissionError(
                f"{self.agent_name} did not submit {startup_task_file} after {attempts} attempts.",
                agent=self,
                step=self.parse_task_tools.step,
            )
        self.workflow.subworkflow_reparse_task = False

    async def try_recover_coordinator_quota(self, error: BaseException) -> bool:
        """Report Coordinator quota exhaustion and reconnect onto a rotated backup account when available."""
        quota_errors = extract_quota_errors(error)
        if not quota_errors or self.workflow.shutting_down:
            return False
        scheduler = self.workflow.agent_scheduler
        agent_config = self.agent_runtime.agent_config
        harness = canonical_harness_name(agent_config.harness)
        if not quota_errors[0].quota_reported:
            await scheduler.report_quota_exhausted(self, reason=str(quota_errors[0]))
            quota_errors[0].quota_reported = True
        if scheduler.is_pair_exhausted(harness, agent_config.model):
            return False
        if self.state in (
            AgentState.FAILED,
            AgentState.PAUSED,
            AgentState.QUOTA_EXHAUSTED,
        ):
            await self.set_state(self.idle_state)
        reconnected = await self.refresh_tools_if_needed()
        if (
            not self.agent_runtime.dormant
            and not self.agent_runtime.closed
            and not self.agent_runtime.headless_active
        ):
            return reconnected and not self.agent_runtime.profile_reload_pending
        return not self.agent_runtime.profile_reload_pending


_MAX_INLINE_STARTUP_TASK_BYTES = 24_576


def build_default_healthy_role_skeleton(
    workflow: TaskPoolWorkflow,
    *,
    role_quotas: Sequence[tuple[str, int]],
    cross_family_roles: Collection[str] = ("Checker", "Watchdog"),
) -> dict[str, list[AgentAllocation]]:
    """Build a 0-token healthy, cross-family-when-available role allocation skeleton."""
    from forersi.agent_runtimes.account_profiles import (
        healthy_family_canonical_slugs,
        summarize_session_model_family_readiness,
    )

    default_harness = canonical_harness_name(
        workflow.config.harness or workflow.default_agent_config.harness
    )
    entry_model = (workflow.config.entry_model or "").strip() or None
    entry_effort = workflow.config.entry_effort

    rows = summarize_session_model_family_readiness(
        workflow.session_directory,
        default_harness=default_harness,
        entry_model=entry_model,
    )
    healthy_candidates: list[tuple[CanonicalHarness, str]] = []
    for short_harness, family, healthy_n, _, _, _ in rows:
        if healthy_n <= 0:
            continue
        cand_harness = canonical_harness_name(short_harness)
        for slug in healthy_family_canonical_slugs(
            short_harness,
            family,
            default_harness=default_harness,
            entry_model=entry_model,
        ):
            pair = (cand_harness, slug)
            if pair not in healthy_candidates:
                healthy_candidates.append(pair)

    if entry_model is not None:
        primary_harness: CanonicalHarness = default_harness
        primary_model: str | None = entry_model
    elif (
        same_harness_match := next((p for p in healthy_candidates if p[0] == default_harness), None)
    ) is not None:
        primary_harness, primary_model = same_harness_match
    elif healthy_candidates:
        primary_harness, primary_model = healthy_candidates[0]
    else:
        primary_harness = default_harness
        primary_model = default_harness_allocation_model(
            default_harness,
            session_directory=workflow.session_directory,
        )

    primary_family = infer_model_family(primary_harness, primary_model)
    cross_harness, cross_model = next(
        (
            p
            for p in healthy_candidates
            if p[0] == primary_harness and infer_model_family(*p) != primary_family
        ),
        None,
    ) or next(
        (p for p in healthy_candidates if infer_model_family(*p) != primary_family),
        (primary_harness, primary_model),
    )
    cross_role_set = set(cross_family_roles)
    high_reasoning_roles = frozenset(
        str(role) for role in getattr(type(workflow), "default_high_reasoning_roles", ())
    )
    allowed_entry_models = (entry_model,) if entry_model else ()

    def _resolve_skeleton_effort(
        role_name: str,
        target_harness: CanonicalHarness,
        target_model: str | None,
    ) -> ReasoningEffort | None:
        if (
            entry_effort is not None
            and target_harness == default_harness
            and target_model == entry_model
        ):
            return entry_effort
        if role_name not in high_reasoning_roles:
            return None
        try:
            _, resolved_effort = normalize_and_validate_harness_model_effort(
                target_harness,
                target_model,
                None,
                default_effort="high",
                allowed_models=allowed_entry_models,
                session_directory=workflow.session_directory,
            )
        except ValueError:
            return None
        return resolved_effort

    return {
        role_name: [
            AgentAllocation(
                harness=(th := cross_harness if role_name in cross_role_set else primary_harness),
                model=(tm := cross_model if role_name in cross_role_set else primary_model),
                effort=_resolve_skeleton_effort(role_name, th, tm),
                quota=quota,
            )
        ]
        for role_name, quota in role_quotas
        if quota > 0
    }


def default_role_skeleton_quotas(workflow: TaskPoolWorkflow) -> tuple[tuple[str, int], ...]:
    """Return the single-source default `(role, quota)` skeleton shared by intake previews and `submit_task`."""
    available_roles = {*workflow.agent_roles, *workflow.companion_role_names}
    if workflow.workflow_name == "rsi-default":
        quotas: list[tuple[str, int]] = [("Supervisor", 1), ("Checker", 1)]
        if "Watchdog" in available_roles:
            quotas.append(("Watchdog", 1))
        return tuple(quotas)
    if "Explorer" in available_roles and "Checker" in available_roles:
        quotas = [("Explorer", 1)]
        if "Experimenter" in available_roles:
            quotas.append(("Experimenter", 1))
        quotas.append(("Checker", 1))
        if "Watchdog" in available_roles:
            quotas.append(("Watchdog", 1))
        return tuple(quotas)
    return ()


def _format_default_role_skeleton_summary(workflow: TaskPoolWorkflow) -> str | None:
    """Format a compact 1-line summary of the 0-token default role skeleton for Coordinator intake."""
    role_quotas = default_role_skeleton_quotas(workflow)
    if not role_quotas:
        return None
    skeleton = build_default_healthy_role_skeleton(workflow, role_quotas=role_quotas)
    if not skeleton:
        return None
    parts = [
        f"{role}=`{allocs[0].harness}:{allocs[0].model or 'native-default'}"
        f"{f'@{allocs[0].effort}' if allocs[0].effort else ''}` (q={allocs[0].quota})"
        for role, allocs in skeleton.items()
        if allocs
    ]
    return ", ".join(parts)


def _build_startup_environment_lines(
    *,
    session_directory: Path | None,
    working_directory: Path,
    default_harness: str,
    default_model: str | None,
    default_effort: str | None,
    entry_model: str | None = None,
    cli_cost_budget: float | None = None,
    cli_time_budget: float | None = None,
    default_role_skeleton_summary: str | None = None,
) -> list[str]:
    """Build lightweight host, backend, default-skeleton, and account-pool health lines."""
    from forersi.agent_runtimes.account_profiles import (
        format_session_model_family_readiness_line,
    )

    model_desc = (
        f"`{default_model}`"
        if default_model
        else "harness native default (auto-resolved onto a healthy slug when `agent_team.roles` is omitted)"
    )
    effort_desc = (
        f"`{default_effort}` (omit `effort` in `submit_task` to inherit)"
        if default_effort
        else "default (omit `effort` to inherit)"
    )
    lines: list[str] = [
        "Pre-verified startup environment snapshot (no exploratory shell sweep needed):",
        f"- Host CPUs: `{os.cpu_count() or 1}` logical core(s); Python: `{sys.executable}`; "
        f"working directory: `{working_directory.resolve()}`",
        f"- Active default backend: harness=`{default_harness}`, model={model_desc}, "
        f"effort={effort_desc}",
    ]
    cli_parts: list[str] = []
    if cli_cost_budget is not None:
        cli_parts.append(f"cost_budget={format_usd(cli_cost_budget)}")
    if cli_time_budget is not None:
        cli_parts.append(f"time_budget={cli_time_budget:g}s")
    if cli_parts:
        lines.append(
            "- Pre-filled CLI budgets (backfilled when omitted or null; explicit user overrides take precedence): "
            + ", ".join(cli_parts)
        )
    if default_role_skeleton_summary:
        lines.append(
            "- Pre-filled healthy role skeleton (pass `agent_team.roles={}` to inherit unless custom "
            f"models or slot counts are needed): {default_role_skeleton_summary}"
        )
    if pool_health_line := format_session_model_family_readiness_line(
        session_directory,
        default_harness=default_harness,
        entry_model=entry_model if entry_model is not None else default_model,
    ):
        lines.append(pool_health_line)
    return lines


def _build_startup_environment_snapshot(workflow: TaskPoolWorkflow) -> str:
    """Build the lightweight environment, default-skeleton, and pool-health snapshot for `workflow`."""
    effective_entry_model = workflow.config.entry_model or workflow.default_agent_config.model
    effective_entry_effort = (
        workflow.config.entry_effort
        if workflow.config.entry_effort is not None
        else (workflow.default_agent_config.effort if workflow.config.entry_model is None else None)
    )
    return "\n".join(
        _build_startup_environment_lines(
            session_directory=workflow.session_directory,
            working_directory=workflow.working_directory,
            default_harness=canonical_harness_name(workflow.default_agent_config.harness),
            default_model=effective_entry_model,
            default_effort=effective_entry_effort,
            entry_model=workflow.config.entry_model,
            cli_cost_budget=workflow.cli_cost_budget,
            cli_time_budget=workflow.cli_time_budget,
            default_role_skeleton_summary=_format_default_role_skeleton_summary(workflow),
        )
    )


def _build_startup_intake_context(
    startup_task_file: Path,
    *,
    session_directory: Path | None = None,
    working_directory: Path,
    default_harness: str,
    default_model: str | None,
    default_effort: str | None,
    entry_model: str | None = None,
    cli_cost_budget: float | None = None,
    cli_time_budget: float | None = None,
    default_role_skeleton_summary: str | None = None,
) -> str:
    """Build a zero-LLM startup intake block with host facts, pool health, sibling `data/`, and inline task text.

    Called by `BaseCoordinatorAgent.receive_task` so self-contained `--task` intake settles in
    1-2 tool calls without exploratory `read_file` / `ls` / `nproc` shell probes or guessing
    signed-in OAuth model-family health when `--model` is omitted.
    """
    resolved_task = startup_task_file.expanduser().resolve()
    lines = _build_startup_environment_lines(
        session_directory=session_directory,
        working_directory=working_directory,
        default_harness=default_harness,
        default_model=default_model,
        default_effort=default_effort,
        entry_model=entry_model,
        cli_cost_budget=cli_cost_budget,
        cli_time_budget=cli_time_budget,
        default_role_skeleton_summary=default_role_skeleton_summary,
    )
    sibling_data = resolved_task.parent / "data"
    if sibling_data.is_dir():
        data_entries: list[str] = []
        with suppress(OSError):
            data_entries = sorted(
                entry.name for entry in sibling_data.iterdir() if not entry.name.startswith(".")
            )
        shown = ", ".join(f"`{name}`" for name in data_entries[:16]) or "empty"
        more = f" (+{len(data_entries) - 16} more)" if len(data_entries) > 16 else ""
        lines.append(
            f"- Bundled sibling `data/` directory: `{sibling_data.resolve()}` ({shown}{more})"
        )
    if resolved_task.is_file():
        with suppress(OSError, UnicodeError):
            raw_bytes = resolved_task.read_bytes()
            if len(raw_bytes) <= _MAX_INLINE_STARTUP_TASK_BYTES:
                task_text = raw_bytes.decode("utf-8", errors="replace").strip()
                if task_text:
                    max_ticks = max(
                        (len(m.group(0)) for m in re.finditer(r"`+", task_text)),
                        default=2,
                    )
                    fence = "`" * max(3, max_ticks + 1)
                    lines.extend(
                        [
                            "",
                            f"Verbatim contents of `{resolved_task}`:",
                            f"{fence}markdown",
                            task_text,
                            fence,
                        ]
                    )
            else:
                lines.append(
                    f"- Task file `{resolved_task}` is {len(raw_bytes):,} bytes (above the "
                    f"{_MAX_INLINE_STARTUP_TASK_BYTES:,}-byte inline limit); read it directly "
                    "with `read_file`."
                )
    return "\n".join(lines)


def resolve_coordinator_task_submission(
    task_submission: TaskSubmission | None,
    submission_file: str | None,
    *,
    session_directory: Path,
) -> TaskSubmission:
    """Resolve `TaskSubmission` from inline MCP args or a UTF-8 JSON file on disk."""
    clean_file = submission_file.strip() if submission_file else ""
    if task_submission is not None and clean_file:
        raise ToolError("Pass either `task_submission` or `submission_file`, not both.")
    if task_submission is not None:
        return task_submission
    if not clean_file:
        suggested_path = (
            session_directory / WorkflowConfig.RUNTIME_DIR_NAME / "task" / "submission.json"
        ).resolve()
        raise ToolError(
            "Provide either `task_submission` or `submission_file`. If an inline "
            "`task_submission` arrived as `null`, the harness dropped a large or deeply "
            "quoted payload during tool-call serialization: write the JSON object via "
            f"`write_file` to `{suggested_path}` and call `submit_task(submission_file=...)`."
        )
    candidate = Path(clean_file).expanduser()
    resolved = (
        candidate.resolve()
        if candidate.is_absolute()
        else (session_directory / candidate).resolve()
    )
    if not resolved.is_file():
        raise ToolError(f"`submission_file` does not exist or is not a file: {resolved}")
    try:
        raw_text = resolved.read_text(encoding="utf-8")
        return TaskSubmission.model_validate_json(raw_text)
    except (OSError, UnicodeDecodeError, ValidationError) as error:
        raise ToolError(f"Invalid task submission in `{resolved}`: {error}") from error


def normalize_and_validate_team_allocations(
    workflow: TaskPoolWorkflow,
    roles: Mapping[str, Sequence[AgentAllocation]],
    *,
    error_prefix: str = "Task declaration was not accepted",
) -> dict[str, list[AgentAllocation]]:
    """Canonicalize and validate every `(harness, model, effort)` tuple in `roles` before admission.

    Called by `commit_coordinator_task_submission` and Layer-2 inner submission validation so
    display names normalize into executable canonical slugs, standalone models never inherit
    unsupported `--effort`, and unrecognized models or invalid effort tiers fail cleanly in-turn
    with `ToolError` regardless of whether `cost_budget` is set.
    """
    allowed_entry_models = (workflow.config.entry_model,) if workflow.config.entry_model else ()
    normalized_roles: dict[str, list[AgentAllocation]] = {}
    for role_name, allocations in roles.items():
        cleaned_allocs: list[AgentAllocation] = []
        for alloc in allocations:
            norm_h = canonical_harness_name(alloc.harness or workflow.config.harness_or_default)
            try:
                norm_model, norm_effort = normalize_and_validate_harness_model_effort(
                    norm_h,
                    alloc.model,
                    alloc.effort,
                    default_effort=workflow.config.entry_effort,
                    allowed_models=allowed_entry_models,
                    session_directory=workflow.session_directory,
                )
            except ValueError as error:
                raise ToolError(f"{error_prefix}: role {role_name!r}: {error}") from error
            if norm_model != alloc.model or norm_effort != alloc.effort:
                cleaned_allocs.append(
                    alloc.model_copy(update={"model": norm_model, "effort": norm_effort})
                )
            else:
                cleaned_allocs.append(alloc)
        normalized_roles[role_name] = cleaned_allocs
    return normalized_roles


async def _resolve_and_normalize_role_skills(
    workflow: TaskPoolWorkflow,
    effective_roles: Mapping[str, list[AgentAllocation]],
    declared_roles: Mapping[str, list[AgentAllocation]],
) -> tuple[dict[str, list[AgentAllocation]], dict[str, list[AgentAllocation]]]:
    """Resolve, snapshot off-loop, and rewrite `AgentAllocation.skills` into canonical snapshotted leaf slugs."""
    from forersi.workflow_runtimes.knowledge.skills import (
        ResolvedSkill,
        SnapshottedSkill,
        resolve_skill_specs,
    )

    requested_skill_specs = list(
        dict.fromkeys(
            cleaned
            for role_map in (effective_roles, declared_roles)
            for allocs in role_map.values()
            for alloc in allocs
            for raw_skill in alloc.skills
            if raw_skill and (cleaned := raw_skill.strip())
        )
    )
    if not requested_skill_specs:
        return (
            {role: list(allocs) for role, allocs in effective_roles.items()},
            {role: list(allocs) for role, allocs in declared_roles.items()},
        )

    def _index_session_skills(
        snapshots: Sequence[SnapshottedSkill],
    ) -> tuple[
        dict[str, str],
        dict[str, list[str]],
        dict[str, str],
        dict[str, str],
    ]:
        by_slug_low: dict[str, str] = {}
        by_name_low: dict[str, list[str]] = {}
        by_source: dict[str, str] = {}
        source_by_slug: dict[str, str] = {}
        for snap in snapshots:
            by_slug_low[snap.slug.lower()] = snap.slug
            by_name_low.setdefault(snap.name.lower(), []).append(snap.slug)
            source_by_slug[snap.slug] = snap.source_directory
            if snap.source_directory:
                by_source[str(Path(snap.source_directory).expanduser().resolve())] = snap.slug
            by_source[str(snap.directory.expanduser().resolve())] = snap.slug
        return by_slug_low, by_name_low, by_source, source_by_slug

    working_dir = workflow.working_directory
    initial_snapshots = tuple(workflow.session_skills)

    def _plan_skill_resolution() -> tuple[
        dict[str, tuple[str, ...]],
        dict[str, tuple[ResolvedSkill, ...]],
        list[str],
    ]:
        by_slug_low, by_name_low, by_source, source_by_slug = _index_session_skills(
            initial_snapshots
        )
        planned_slugs: dict[str, tuple[str, ...]] = {}
        planned_pending: dict[str, tuple[ResolvedSkill, ...]] = {}
        to_snapshot: list[str] = []

        for spec in requested_skill_specs:
            spec_low = spec.lower()
            if spec_low in by_slug_low:
                planned_slugs[spec] = (by_slug_low[spec_low],)
                continue
            if "/" not in spec and "\\" not in spec and not spec.startswith((".", "~")):
                name_hits = by_name_low.get(spec_low, [])
                if len(name_hits) == 1:
                    planned_slugs[spec] = (name_hits[0],)
                    continue
                if len(name_hits) > 1:
                    raise ValueError(
                        f"Skill name {spec!r} is ambiguous across snapshotted skills: "
                        f"{', '.join(name_hits)}. Specify an exact leaf slug."
                    )
            resolved_leaves = resolve_skill_specs(
                (spec,),
                working_directory=working_dir,
            )
            planned_pending[spec] = resolved_leaves
            needs_snapshot = False
            for leaf in resolved_leaves:
                leaf_src = str(leaf.source_directory.resolve())
                if leaf_src in by_source:
                    continue
                existing_slug = by_slug_low.get(leaf.slug.lower())
                if existing_slug is not None:
                    existing_src = source_by_slug.get(existing_slug, "")
                    if existing_src and not Path(existing_src).exists():
                        continue
                needs_snapshot = True
                break
            if needs_snapshot:
                to_snapshot.append(spec)
        return planned_slugs, planned_pending, to_snapshot

    spec_to_slugs, pending_resolved, specs_to_snapshot = await asyncio.to_thread(
        _plan_skill_resolution
    )

    if specs_to_snapshot:
        await workflow.refresh_session_skills_async(
            specs_to_snapshot,
            working_directory=working_dir,
        )

    by_slug_low, by_name_low, by_source, _ = _index_session_skills(workflow.session_skills)
    for spec, resolved_leaves in pending_resolved.items():
        mapped: list[str] = []
        for leaf in resolved_leaves:
            leaf_src = str(leaf.source_directory.resolve())
            slug = by_source.get(leaf_src) or by_slug_low.get(leaf.slug.lower())
            if slug is None:
                name_hits = by_name_low.get(leaf.name.lower(), [])
                if len(name_hits) == 1:
                    slug = name_hits[0]
            if slug is None:
                raise ValueError(
                    f"Resolved skill {spec!r} ({leaf.slug}) is missing from snapshotted session skills."
                )
            if slug not in mapped:
                mapped.append(slug)
        spec_to_slugs[spec] = tuple(mapped)

    def _rewrite_roles(
        roles_map: Mapping[str, list[AgentAllocation]],
    ) -> dict[str, list[AgentAllocation]]:
        rewritten: dict[str, list[AgentAllocation]] = {}
        for role_name, allocs in roles_map.items():
            updated_allocs: list[AgentAllocation] = []
            for alloc in allocs:
                if not alloc.skills:
                    updated_allocs.append(alloc)
                    continue
                normalized_slugs: list[str] = []
                for raw_skill in alloc.skills:
                    cleaned = raw_skill.strip() if raw_skill else ""
                    if not cleaned:
                        continue
                    for leaf_slug in spec_to_slugs[cleaned]:
                        if leaf_slug not in normalized_slugs:
                            normalized_slugs.append(leaf_slug)
                slug_tuple = tuple(normalized_slugs)
                if slug_tuple != alloc.skills:
                    updated_allocs.append(alloc.model_copy(update={"skills": slug_tuple}))
                else:
                    updated_allocs.append(alloc)
            rewritten[role_name] = updated_allocs
        return rewritten

    return _rewrite_roles(effective_roles), _rewrite_roles(declared_roles)


async def commit_coordinator_task_submission(
    workflow: TaskPoolWorkflow,
    task_submission: TaskSubmission,
    effective_roles: Mapping[str, list[AgentAllocation]],
    *,
    before_backend_check: Callable[[], None] | None = None,
) -> tuple[TaskRevision | None, TaskRevision]:
    """Validate model/effort pairs, pricing, custom pre-checks, and backend auth, then commit quotas."""
    explicit_cadence_fields = set(
        task_submission.constraints.model_fields_set & set(CADENCE_CONSTRAINT_FIELDS)
    )
    if (prior_task := workflow.task.current_task) is not None:
        # Carry forward cadence fields omitted from revision >= 2 edits instead of reverting to defaults.
        carried_cadence = {
            field_name: getattr(prior_task.task_submission.constraints, field_name)
            for field_name in CADENCE_CONSTRAINT_FIELDS
            if field_name not in explicit_cadence_fields
        }
        if carried_cadence:
            task_submission = task_submission.model_copy(
                update={
                    "constraints": task_submission.constraints.model_copy(update=carried_cadence)
                }
            )
        # Preserve already-configured sidecar roles omitted from revision >= 2 edits
        # (explicit `quota=0` or `[]` entries remain authoritative and disable the sidecar).
        preserved_sidecars = {
            role_name: [alloc.model_copy() for alloc in prior_allocs]
            for role_name, prior_allocs in prior_task.task_submission.agent_team.roles.items()
            if role_name in workflow.companion_role_names
            and role_name not in task_submission.agent_team.roles
            and prior_allocs
        }
        if preserved_sidecars:
            task_submission = task_submission.model_copy(
                update={
                    "agent_team": task_submission.agent_team.model_copy(
                        update={
                            "roles": {
                                **task_submission.agent_team.roles,
                                **preserved_sidecars,
                            }
                        }
                    )
                }
            )
            effective_roles = {**effective_roles, **preserved_sidecars}

    declared_roles_in = task_submission.agent_team.roles
    normalized_declared_roles = await asyncio.to_thread(
        normalize_and_validate_team_allocations,
        workflow,
        declared_roles_in,
    )
    if effective_roles == declared_roles_in:
        effective_roles = {k: list(v) for k, v in normalized_declared_roles.items()}
    else:
        unnormalized_extra = {
            role_name: allocs
            for role_name, allocs in effective_roles.items()
            if declared_roles_in.get(role_name) != allocs
        }
        normalized_extra = (
            await asyncio.to_thread(
                normalize_and_validate_team_allocations,
                workflow,
                unnormalized_extra,
            )
            if unnormalized_extra
            else {}
        )
        effective_roles = {
            role_name: list(
                normalized_extra[role_name]
                if role_name in normalized_extra
                else normalized_declared_roles[role_name]
            )
            for role_name in effective_roles
        }
    task_submission = task_submission.model_copy(
        update={
            "agent_team": task_submission.agent_team.model_copy(
                update={"roles": normalized_declared_roles}
            )
        }
    )

    was_reparse = bool(getattr(workflow, "subworkflow_reparse_task", False))
    usage_summary = await asyncio.to_thread(workflow.collect_usage)
    effective_budget = await asyncio.to_thread(
        resolve_effective_session_budget_and_usage,
        workflow.session_directory,
        own_usage=usage_summary,
        active_seconds=workflow.task.elapsed_seconds,
    )
    synced_usage = (
        effective_budget.combined_usage
        if effective_budget.is_coupled and effective_budget.is_outer_session
        else usage_summary
    )
    workflow.task.sync_usage(
        total_tokens=synced_usage.total.total_tokens,
        cost_usd=synced_usage.total.cost_usd,
        by_harness=synced_usage.by_harness,
        priced_tokens=synced_usage.total.priced_tokens,
        unpriced_tokens=synced_usage.total.unpriced_tokens,
    )
    parent_outer_dir = await asyncio.to_thread(
        read_parent_outer_session_dir, workflow.session_directory
    )
    clear_cli_budgets_after_publish = False
    if parent_outer_dir is None and (workflow.task.current_task is None or was_reparse):
        clear_cli_budgets_after_publish = True
        cli_constraint_updates = {
            **(
                {"cost_budget": workflow.cli_cost_budget}
                if workflow.cli_cost_budget is not None
                and task_submission.constraints.cost_budget is None
                else {}
            ),
            **(
                {"time_budget": workflow.cli_time_budget}
                if workflow.cli_time_budget is not None
                and task_submission.constraints.time_budget is None
                else {}
            ),
        }
        if cli_constraint_updates:
            task_submission = task_submission.model_copy(
                update={
                    "constraints": task_submission.constraints.model_copy(
                        update=cli_constraint_updates
                    )
                }
            )
    parent_cost_budget = (
        (await asyncio.to_thread(read_task_budgets, parent_outer_dir)).cost_budget
        if parent_outer_dir is not None
        else None
    )
    requires_priced_models = (
        task_submission.constraints.cost_budget is not None or parent_cost_budget is not None
    )
    if requires_priced_models and (
        unpriced := find_unpriced_budget_models(workflow, effective_roles, synced_usage)
    ):
        models_text = ", ".join(repr(name) for name in unpriced)
        raise ToolError(
            "Task declaration was not accepted: constraints.cost_budget requires USD pricing "
            f"for every active model, but no rate was found for {models_text}. Configure "
            f"per-1M-token USD rates in {user_pricing_path()} or use constraints.token_budget instead."
        )
    if parent_outer_dir is not None:
        inherited_cadence: dict[str, object] = {}
        outer_rev_num, outer_rev_payload = await asyncio.to_thread(
            read_latest_task_revision_with_number, parent_outer_dir
        )
        if outer_rev_num > 0:
            outer_cadence = await asyncio.to_thread(
                resolve_exploration_cadence_policy,
                parent_outer_dir,
                revision_payload=outer_rev_payload,
                revision_number=outer_rev_num,
            )
            for field_name in CADENCE_CONSTRAINT_FIELDS:
                outer_val = getattr(outer_cadence, field_name)
                if (
                    outer_val != CADENCE_DEFAULT_VALUES[field_name]
                    or outer_rev_num > 1
                    or outer_cadence.has_overrides
                ):
                    inherited_cadence[field_name] = outer_val
        task_submission = task_submission.model_copy(
            update={
                "constraints": task_submission.constraints.model_copy(
                    update={
                        **inherited_cadence,
                        "cost_budget": None,
                        "token_budget": None,
                        "time_budget": None,
                        "harness_budgets": {},
                    }
                )
            }
        )

    if before_backend_check is not None:
        before_backend_check()

    if problem := await check_team_backends_ready(workflow, effective_roles):
        raise ToolError(f"Task declaration was not accepted: {problem}")

    try:
        effective_roles, normalized_declared_skills = await _resolve_and_normalize_role_skills(
            workflow,
            effective_roles,
            task_submission.agent_team.roles,
        )
    except ValueError as error:
        raise ToolError(f"Task declaration was not accepted: {error}") from error
    if normalized_declared_skills != task_submission.agent_team.roles:
        task_submission = task_submission.model_copy(
            update={
                "agent_team": task_submission.agent_team.model_copy(
                    update={"roles": normalized_declared_skills}
                )
            }
        )

    from forersi.workflow_runtimes.knowledge.resolver import (
        parse_knowledge_slice_spec,
        resolve_knowledge_specs,
    )
    from forersi.workflow_runtimes.knowledge.skills import resolve_skill_specs

    explicit_extra_kbs = [
        cleaned
        for raw_kb in task_submission.extra_knowledge
        if raw_kb and (cleaned := raw_kb.strip())
    ]
    alloc_kb_specs = [
        cleaned
        for allocs in effective_roles.values()
        for alloc in allocs
        for raw_kb in alloc.knowledge
        if raw_kb and (cleaned := raw_kb.strip())
    ]
    available_kbs_lower = {
        item.lower() for item in workflow.agent_scheduler.available_session_knowledge_names
    }
    missing_alloc_kbs: list[str] = []
    for spec in alloc_kb_specs:
        parsed_pkg: str | None = None
        try:
            parsed_pkg, _ = parse_knowledge_slice_spec(spec)
        except ValueError:
            parsed_pkg = None
        if parsed_pkg is None or (
            parsed_pkg not in workflow.agent_scheduler.available_session_knowledge_names
            and parsed_pkg.lower() not in available_kbs_lower
        ):
            missing_alloc_kbs.append(spec)
    kbs_to_snapshot = list(dict.fromkeys([*explicit_extra_kbs, *missing_alloc_kbs]))
    if kbs_to_snapshot:
        try:
            await asyncio.to_thread(
                workflow.refresh_session_knowledge,
                kbs_to_snapshot,
                working_directory=workflow.working_directory,
            )
        except ValueError as error:
            raise ToolError(f"Task declaration was not accepted: {error}") from error

    def _normalize_roles_mount_specs(
        roles_map: Mapping[str, Sequence[AgentAllocation]],
    ) -> dict[str, list[AgentAllocation]]:
        skill_by_slug: dict[str, str] = {}
        skill_slugs_by_name: dict[str, list[str]] = {}
        skill_by_source: dict[Path, str] = {}
        for snap_skill in workflow.session_skills:
            skill_by_slug[snap_skill.slug] = snap_skill.slug
            if snap_skill.name:
                skill_slugs_by_name.setdefault(snap_skill.name, []).append(snap_skill.slug)
            if snap_skill.source_directory:
                skill_by_source[Path(snap_skill.source_directory).expanduser().resolve()] = (
                    snap_skill.slug
                )
        skill_by_unique_name = {
            name: slugs[0] for name, slugs in skill_slugs_by_name.items() if len(slugs) == 1
        }
        kb_by_lower: dict[str, str] = {}
        kb_by_source: dict[Path, str] = {}
        for snap_kb in workflow.session_knowledge:
            kb_by_lower[snap_kb.slug.lower()] = snap_kb.slug
            kb_by_lower.setdefault(snap_kb.name.lower(), snap_kb.slug)
            if snap_kb.source_directory:
                kb_by_source[Path(snap_kb.source_directory).expanduser().resolve()] = snap_kb.slug

        normalized_roles: dict[str, list[AgentAllocation]] = {}
        for role_name, allocs in roles_map.items():
            updated_allocs: list[AgentAllocation] = []
            for alloc in allocs:
                norm_skills: list[str] = []
                for raw_skill in alloc.skills:
                    cleaned = raw_skill.strip()
                    if not cleaned:
                        continue
                    if cleaned in skill_by_slug:
                        norm_skills.append(skill_by_slug[cleaned])
                        continue
                    if cleaned in skill_by_unique_name:
                        norm_skills.append(skill_by_unique_name[cleaned])
                        continue
                    resolved_skills = resolve_skill_specs(
                        (cleaned,),
                        working_directory=workflow.working_directory,
                    )
                    for resolved in resolved_skills:
                        slug = skill_by_source.get(
                            resolved.source_directory.resolve(),
                            resolved.slug,
                        )
                        norm_skills.append(slug)

                norm_kbs: list[str] = []
                for raw_kb in alloc.knowledge:
                    cleaned = raw_kb.strip()
                    if not cleaned:
                        continue
                    parsed_pkg_sub: tuple[str, str | None] | None = None
                    try:
                        parsed_pkg_sub = parse_knowledge_slice_spec(cleaned)
                    except ValueError:
                        parsed_pkg_sub = None
                    if parsed_pkg_sub is not None and parsed_pkg_sub[0].lower() in kb_by_lower:
                        canon_pkg = kb_by_lower[parsed_pkg_sub[0].lower()]
                        sub_tok = parsed_pkg_sub[1]
                        norm_kbs.append(f"{canon_pkg}/{sub_tok}" if sub_tok else canon_pkg)
                        continue
                    resolved_kbs = resolve_knowledge_specs(
                        (cleaned,),
                        working_directory=workflow.working_directory,
                    )
                    for resolved in resolved_kbs:
                        canon_pkg = kb_by_source.get(
                            resolved.source_directory.resolve(),
                            kb_by_lower.get(resolved.slug.lower(), resolved.slug),
                        )
                        norm_kbs.append(
                            f"{canon_pkg}/{resolved.subtopic}" if resolved.subtopic else canon_pkg
                        )

                dedup_skills = list(dict.fromkeys(norm_skills))
                dedup_kbs = list(dict.fromkeys(norm_kbs))
                if dedup_skills != list(alloc.skills) or dedup_kbs != list(alloc.knowledge):
                    updated_allocs.append(
                        alloc.model_copy(update={"skills": dedup_skills, "knowledge": dedup_kbs})
                    )
                else:
                    updated_allocs.append(alloc)
            normalized_roles[role_name] = updated_allocs
        return normalized_roles

    try:
        effective_roles = await asyncio.to_thread(_normalize_roles_mount_specs, effective_roles)
        normalized_team_roles = await asyncio.to_thread(
            _normalize_roles_mount_specs,
            task_submission.agent_team.roles,
        )
        if normalized_team_roles != task_submission.agent_team.roles:
            task_submission = task_submission.model_copy(
                update={
                    "agent_team": task_submission.agent_team.model_copy(
                        update={"roles": normalized_team_roles}
                    )
                }
            )
    except ValueError as error:
        raise ToolError(f"Task declaration was not accepted: {error}") from error

    try:
        team = task_submission.agent_team
        scheduler_roles = workflow.apply_surviving_watchdog_quota_overrides(
            effective_roles,
            declared_roles=team.roles,
        )
        async with workflow.agent_scheduler.role_quota_update(
            scheduler_roles,
            auto_compact_tokens=team.effective_auto_compact_tokens,
            elastic_slots=workflow.config.elastic_slots,
        ):
            previous = workflow.task.current_task
            ckpt = getattr(workflow, "checkpoint", None)
            fields_to_clear_override = [
                field_name
                for field_name in explicit_cadence_fields
                if ckpt is not None
                and hasattr(ckpt, f"{field_name}_override")
                and getattr(ckpt, f"{field_name}_override", None) is not None
            ]
            # `Task.publish_task` calls `notify_observers()` which mutates `asyncio.Event` `self.changed`
            # and therefore must execute on the event-loop thread.
            revision = workflow.task.publish_task(
                task_submission,
                allow_clear_stop=workflow.can_clear_task_stop,
                force_new_revision=bool(fields_to_clear_override),
            )
            if fields_to_clear_override and ckpt is not None:
                for field_name in fields_to_clear_override:
                    setattr(ckpt, f"{field_name}_override", None)
                workflow.save_checkpoint()
                if callable(
                    notify_dir := getattr(
                        getattr(workflow, "explorers", None),
                        "notify_direction_selection_limit_changed",
                        None,
                    )
                ):
                    notify_dir()
                if "knowledge_curation_interval" in fields_to_clear_override:
                    workflow.notify_knowledge_curation_progress()
            workflow.reconcile_watchdog_quota_overrides(revision)
            if clear_cli_budgets_after_publish:
                workflow.cli_cost_budget = None
                workflow.cli_time_budget = None
            workflow.subworkflow_reparse_task = False
            workflow.can_clear_task_stop = False
    except ValueError as error:
        raise ToolError(f"Task declaration was not accepted: {error}") from error
    task_scope_changed = previous is not None and (
        revision.task_submission.goal.strip() != previous.task_submission.goal.strip()
        or list(revision.task_submission.constraints.stop_conditions)
        != list(previous.task_submission.constraints.stop_conditions)
        or _raw_comment_items(revision.task_submission.task_comments)
        != _raw_comment_items(previous.task_submission.task_comments)
        or dict(revision.task_submission.constraints.common_constraints)
        != dict(previous.task_submission.constraints.common_constraints)
    )
    if task_scope_changed or was_reparse:
        await asyncio.to_thread(
            clear_coordinator_events,
            workflow.session_directory,
            kind="closeout_request",
        )
        workflow.clear_pending_closeout_request()
    await asyncio.to_thread(
        record_task_submission_intent,
        workflow.session_directory,
        previous,
        revision,
        task_file=workflow.config.task,
    )
    if previous is None:
        added_or_changed_benchmarks = list(task_submission.reference_benchmarks)
        removed_benchmark_labels: list[str] = []
    else:
        prior_by_key = {
            (b.condition, b.metric, b.label): b
            for b in previous.task_submission.reference_benchmarks
        }
        current_by_key = {
            (b.condition, b.metric, b.label): b for b in task_submission.reference_benchmarks
        }
        added_or_changed_benchmarks = [
            b for key, b in current_by_key.items() if prior_by_key.get(key) != b
        ]
        surviving_cond_labels = {(b.condition, b.label) for b in current_by_key.values()}
        removed_benchmark_labels = list(
            dict.fromkeys(
                f"{b.condition}/{b.label}" if b.condition else b.label
                for key, b in prior_by_key.items()
                if key not in current_by_key and (b.condition, b.label) not in surviving_cond_labels
            )
        )
    if added_or_changed_benchmarks or removed_benchmark_labels:
        try:
            await asyncio.to_thread(
                write_discovered_landmarks,
                workflow.session_directory,
                added_or_changed_benchmarks,
                removed_benchmark_labels,
            )
        except OSError as error:
            logger.warning(
                "Could not persist discovered reference landmarks for {}: {}",
                workflow.session_directory,
                error,
            )
    try:
        await asyncio.to_thread(
            write_coordinator_register,
            workflow,
            active_state=CoordinatorStep.RESIDENT_WATCH,
        )
    except (OSError, sqlite3.Error, ValueError) as error:
        logger.warning(
            "Could not refresh coordinator register for {}: {}",
            workflow.session_directory,
            error,
        )
    return previous, revision


def operator_intent_file_path(session_directory: Path) -> Path:
    """Return `<session>/operator_intent.md`."""
    return resolve_session_brief_path(session_directory, OPERATOR_INTENT_FILENAME)


def coordinator_transcript_paths(session_directory: Path) -> list[str]:
    """Return saved `global/coordinator*` transcript paths on disk for verbatim operator context."""
    from forersi.agent_runtimes.usage.saved_transcript import (
        discover_saved_members,
        list_saved_member_transcript_files,
    )

    paths: list[str] = []
    with suppress(OSError, ValueError):
        for workgroup_name, agent_name in sorted(discover_saved_members(session_directory)):
            if workgroup_name == WorkflowConfig.GLOBAL_WORKGROUP_NAME and agent_name.startswith(
                "coordinator"
            ):
                paths.extend(
                    str(path_entry.resolve())
                    for path_entry in list_saved_member_transcript_files(
                        session_directory, workgroup_name, agent_name
                    )
                )
    return paths


def bump_operator_intent_revision(session_directory: Path) -> int:
    """Increment and persist `<session>/runtime/.operator-intent-revision.json` under a cross-process lock."""
    from forersi.utils.paths import exclusive_file_lock

    state_path = (
        WorkflowRunner.runtime_directory(session_directory) / OPERATOR_INTENT_STATE_FILENAME
    )
    state_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock_path = state_path.with_name(f".{OPERATOR_INTENT_STATE_FILENAME}.lock")
    with exclusive_file_lock(lock_path, timeout_seconds=10.0):
        next_revision = read_operator_intent_revision(session_directory) + 1
        write_private_text(
            state_path,
            json.dumps({"revision": next_revision}, allow_nan=False) + "\n",
        )
    return next_revision
_TASK_CHARTER_INTENT_SOURCE_PREFIXES: tuple[str, ...] = (
    "Task requirements (revision #",
    "Active task requirements (revision #",
    "Consolidated active task requirements (revisions #",
    "Coordinator expanded task charter (revision #",
    "Task revision #",
)
_SINGLE_SLOT_INTENT_SOURCES: frozenset[str] = frozenset(
    {
        "Coordinator closeout follow-up",
    }
)


def is_task_charter_intent_source(source_title: str) -> bool:
    """Return whether `source_title` denotes a synthesized task-charter or revision-update block."""
    return source_title.strip().startswith(_TASK_CHARTER_INTENT_SOURCE_PREFIXES)


def _extract_block_user_request_text(body_text: str) -> str:
    """Extract normalized `### User request` body text from a persisted `operator_intent.md` block."""
    marker = "### User request"
    if marker not in body_text:
        return " ".join(body_text.split())
    after = body_text.split(marker, 1)[1]
    next_heading = re.search(r"(?m)^###\s+", after)
    core = after[: next_heading.start()] if next_heading is not None else after
    return " ".join(core.split())


def record_operator_intent(
    session_directory: Path,
    *,
    source: str,
    note: str,
    interpreted_intent: str | None = None,
    expanded_checks: Sequence[str] | None = None,
) -> Path | None:
    """Write or update `<session>/operator_intent.md` atomically under a cross-process file lock."""
    cleaned = note.strip()
    if not cleaned:
        return None
    existing_path = operator_intent_file_path(session_directory)
    target = resolve_session_brief_path(session_directory, OPERATOR_INTENT_FILENAME)
    target.parent.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    lock_path = WorkflowRunner.runtime_directory(session_directory) / ".operator-intent.lock"
    lock_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with exclusive_file_lock(lock_path):
        stamp = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%SZ")
        header = (
            "# Task Requirements & Verification Notes\n\n"
            "Single-truth active task charter and durable user directives across sibling surfaces "
            "(historical `submit_task` revisions are archived under `runtime/task/revision_*.json`). "
            "`Coordinator`, `Supervisor`, `Watchdog`, and blind `Checker` keep every requirement "
            "verified against primary on-disk evidence."
        )
        existing = ""
        if existing_path.is_file():
            with suppress(OSError):
                existing = existing_path.read_text(encoding="utf-8")
        preamble, existing_blocks = split_operator_intent_document(existing)
        if not preamble:
            preamble = header

        clean_source = source.strip()
        clean_intent = (interpreted_intent or "").strip()
        clean_checks = [
            item.strip()
            for item in (expanded_checks or ())
            if isinstance(item, str) and item.strip()
        ]
        sections: list[str] = [f"### User request\n\n{cleaned}"]
        if clean_intent:
            sections.append(f"### Underlying goal & context\n\n{clean_intent}")
        if clean_checks:
            bullets = "\n".join(f"- {chk}" for chk in clean_checks)
            sections.append(f"### Expanded checks\n\n{bullets}")

        joined_sections = "\n\n".join(sections).strip()
        normalized_body = " ".join(joined_sections.split())
        new_block = f"## [{stamp}] {clean_source}\n\n{joined_sections}"

        is_charter_revision = is_task_charter_intent_source(clean_source)
        is_single_slot = clean_source in _SINGLE_SLOT_INTENT_SOURCES
        if not is_charter_revision and any(
            " ".join(prev_body.split()) == normalized_body for _, _, prev_body in existing_blocks
        ):
            return target

        kept_blocks: list[str] = []
        replaced = False
        for full_block, prev_source, prev_body in existing_blocks:
            if is_charter_revision and is_task_charter_intent_source(prev_source):
                if not replaced:
                    kept_blocks.append(new_block)
                    replaced = True
                continue
            if is_charter_revision and prev_source in (
                "User direction request (`Coordinator`)",
                "Task requirement clarification",
            ):
                prior_req = _extract_block_user_request_text(prev_body)
                if prior_req and prior_req in normalized_body:
                    continue
            if is_single_slot and prev_source == clean_source:
                if not replaced:
                    kept_blocks.append(new_block)
                    replaced = True
                continue
            kept_blocks.append(full_block)
        if not replaced:
            kept_blocks.append(new_block)

        if len(kept_blocks) == len(existing_blocks) and all(
            " ".join(new_blk.split("\n", 1)[-1].split()) == " ".join(old_body.split())
            and new_blk.split("\n", 1)[0].partition("] ")[2].strip() == old_source
            for new_blk, (_, old_source, old_body) in zip(
                kept_blocks, existing_blocks, strict=False
            )
        ):
            return target

        rendered = "\n\n".join([preamble, *kept_blocks]).rstrip() + "\n"
        write_private_text(target, rendered)
        bump_operator_intent_revision(session_directory)
        return target


async def resume_pool_workflow(workflow: TaskPoolWorkflow) -> TaskRevision:
    """Validate and clear an operator stop on `workflow` before resuming team execution."""
    revision = workflow.task.current_task
    if revision is None:
        raise ToolError("No accepted task exists yet; call submit_task to start the session.")
    if workflow.task.submissions_closed:
        raise ToolError("This workflow is shutting down and cannot be resumed.")
    if problem := await check_team_backends_ready(workflow):
        raise ToolError(f"Cannot resume workflow: {problem}")
    recorded_stop = workflow.task.recorded_stop
    if recorded_stop is not None:
        if recorded_stop.cause == "operator":
            workflow.task.clear_stop()
        else:
            raise ToolError(
                f"{recorded_stop.reason} Update constraints.time_budget, constraints.token_budget, "
                "constraints.cost_budget, or constraints.stop_conditions with submit_task to continue."
            )
    return revision


def stop_pool_workflow(
    workflow: TaskPoolWorkflow,
    reason: str,
    *,
    finish_task: bool = False,
) -> dict[str, object]:
    """Pause (`finish_task=False`) or conclude (`finish_task=True`) `workflow` from Coordinator."""
    if workflow.shutting_down:
        return {"stopping": True, "mode": "finished" if finish_task else "paused"}
    mode = workflow.request_operator_stop(reason, finish_task=finish_task)
    return {"stopping": True, "mode": mode, "reason": reason}


def sync_live_session_record_flags(workflow: TaskPoolWorkflow) -> None:
    """Persist `elastic_slots` into `runtime/workflow.json`."""
    WorkflowRunner.update_session_record_fields(
        workflow.session_directory,
        {"elastic_slots": workflow.config.elastic_slots},
    )


def format_task_comments(raw_comments: Sequence[str] | str | None) -> str:
    """Normalize `TaskSubmission.task_comments` (`list[str]`) into clean Markdown bullet lines."""
    if isinstance(raw_comments, str):
        return raw_comments.strip()
    if not raw_comments:
        return ""
    lines = [
        comment.strip() for comment in raw_comments if isinstance(comment, str) and comment.strip()
    ]
    return "\n".join(f"- {line}" for line in lines)


def _raw_comment_items(raw_comments: Sequence[str] | str | None) -> list[str]:
    """Return non-empty stripped comment items preserving exact verbatim user wording."""
    if isinstance(raw_comments, str):
        cleaned = raw_comments.strip()
        return [cleaned] if cleaned else []
    if not raw_comments:
        return []
    return [
        comment.strip() for comment in raw_comments if isinstance(comment, str) and comment.strip()
    ]


def record_task_submission_intent(
    session_directory: Path,
    previous: TaskRevision | None,
    current: TaskRevision,
    *,
    task_file: Path | None = None,
) -> None:
    """Synthesize one active single-truth task charter in `operator_intent.md`.

    Replaces prior `Task requirements (revision #...)` / `Task revision #...` blocks in place so
    multi-wave revisions (`revision_1..N`, archived in `runtime/task/revision_*.json`) never stack
    duplicate multi-version essays or resurrect removed `--task` clauses on rev >= 2. On rev 1,
    includes only a lightweight pointer to `runtime/task/source_task.md` (when present) rather
    than pasting the full source file a second time.
    """
    submission = current.task_submission
    current_comment_items = list(dict.fromkeys(_raw_comment_items(submission.task_comments)))
    if previous is not None:
        prev_sub = previous.task_submission
        prev_comment_items = list(dict.fromkeys(_raw_comment_items(prev_sub.task_comments)))
        if (
            submission.goal.strip() == prev_sub.goal.strip()
            and current_comment_items == prev_comment_items
            and list(submission.constraints.stop_conditions)
            == list(prev_sub.constraints.stop_conditions)
            and dict(submission.constraints.common_constraints)
            == dict(prev_sub.constraints.common_constraints)
        ):
            return

    goal_text = submission.goal.strip()
    normalized_goal = " ".join(goal_text.split())
    deduped_comments = [
        item for item in current_comment_items if " ".join(item.split()) not in normalized_goal
    ]
    comments_markdown = format_task_comments(deduped_comments)

    raw_parts: list[str] = []
    if goal_text:
        raw_parts.append(f"Goal:\n{goal_text}")

    # On rev 1 only, attach a lightweight pointer to the original `--task` brief on disk without
    # re-pasting raw paragraphs. On rev >= 2, the revised submission is the sole truth so deleted
    # or modified clauses from the initial `--task` file are never resurrected.
    if previous is None and current.revision_number == 1:
        portable_source = (
            WorkflowRunner.runtime_directory(session_directory) / "task" / "source_task.md"
        )
        source_pointer: str | None = None
        if portable_source.is_file():
            source_pointer = "runtime/task/source_task.md"
        elif task_file is not None and task_file.expanduser().is_file():
            source_pointer = str(task_file.expanduser().resolve())
        if source_pointer is not None:
            raw_parts.append(f"Original task brief on disk: `{source_pointer}`")

    interpreted_parts: list[str] = []
    if comments_markdown:
        interpreted_parts.append(comments_markdown)
    if submission.constraints.stop_conditions:
        joined_stops = "; ".join(
            str(s).strip() for s in submission.constraints.stop_conditions if str(s).strip()
        )
        if joined_stops:
            interpreted_parts.append(f"Stop conditions: {joined_stops}")
    if submission.constraints.common_constraints:
        joined_common = "; ".join(
            f"{k}={v}"
            for k, v in submission.constraints.common_constraints.items()
            if str(k).strip()
        )
        if joined_common:
            interpreted_parts.append(f"Common invariants: {joined_common}")
    if raw_parts or interpreted_parts:
        record_operator_intent(
            session_directory,
            source=f"Task requirements (revision #{current.revision_number})",
            note="\n\n".join(raw_parts) if raw_parts else (goal_text or comments_markdown),
            interpreted_intent="\n".join(interpreted_parts) if interpreted_parts else None,
        )


def format_operator_steering_directive(
    note: str,
    *,
    interpreted_intent: str | None = None,
    expanded_checks: Sequence[str] | None = None,
) -> str:
    """Combine a verbatim user note with optional interpreted intent and concrete checks."""
    parts = [note.strip()]
    if interpreted_intent and interpreted_intent.strip():
        parts.append(interpreted_intent.strip())
    if expanded_checks:
        checks = [c.strip() for c in expanded_checks if c and c.strip()]
        if checks:
            parts.append("Make sure we cover: " + "; ".join(checks))
    return "\n".join(part for part in parts if part).strip()


async def rotate_coordinator_session(*, coordinator: BaseCoordinatorAgent) -> dict[str, object]:
    """Refresh this Coordinator conversation losslessly after explicit user confirmation."""
    return coordinator.request_operator_confirmed_rotation()
