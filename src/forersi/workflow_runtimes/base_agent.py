# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Base agent role class managing step-scoped MCP submissions, turn lifecycles, and peer mail."""

import asyncio
import inspect
import math
import random
import sqlite3
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager, suppress
from dataclasses import dataclass, field
from enum import StrEnum
from functools import wraps
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Literal,
    cast,
    overload,
)

from loguru import logger
from pydantic import BaseModel

from forersi.agent_runtimes import AgentTool, canonical_harness_name, create_agent_runtime
from forersi.agent_runtimes.account_profiles import (
    ISOLATED_PROFILE_HARNESSES,
    SIGNED_OUT_PROFILE_ID,
    all_profiles_model_incompatible,
    bind_member_session_oauth_lease,
    classify_profile_quota_or_auth_fault,
    clear_profile_quota_exhaustion,
    failover_member_oauth_profile,
    has_pending_seat_assignment_switch,
    is_account_forbidden_fault,
    is_burst_rate_limit_fault,
    is_model_incompatible_fault,
    is_non_oauth_auth_mode,
    list_session_enabled_profiles,
    parse_burst_retry_delay_seconds,
    record_profile_burst_cooldown,
    record_profile_model_incompatible,
    record_profile_quota_exhausted,
)
from forersi.agent_runtimes.base_runtime import (
    DEFAULT_TURN_SAFETY_TIMEOUT_SECONDS,
    PRESERVED_PAUSE_MEMBER_STATES,
    MessageDeliveryMode,
    PromptStartTimeout,
)
from forersi.agent_runtimes.lifecycle.cache_lifecycle import (
    WindowLifecycleDecision,
    evaluate_explorer_reflect_lifecycle,
    evaluate_window_lifecycle,
)
from forersi.agent_runtimes.tools.tool_mcp import register_agent_tool
from forersi.agent_runtimes.tools.tool_output_folding import (
    fold_oversized_mcp_result,
    fold_oversized_text,
)
from forersi.agent_runtimes.usage.saved_transcript import (
    count_member_tool_breakdown,
    count_member_tool_calls,
    has_substantive_saved_member_work,
    is_non_mcp_inspection_tool,
    list_saved_member_transcript_files,
)
from forersi.agent_runtimes.usage.store import MemberUsage, role_seat_prefix, role_snake_name
from forersi.agent_runtimes.usage.transcript_heritage import resolve_logical_seat_identity
from forersi.agent_runtimes.usage.turn_attribution import (
    init_turn_senders_ledger,
    record_dispatched_turn_sender,
)
from forersi.config import AgentConfig, WorkflowConfig
from forersi.workflow_runtimes.exploration_pool.task_state import normalize_budget_harness_key
from forersi.workflow_runtimes.handoffs.briefing import (
    build_agent_compaction_note,
    clear_pending_turn1_briefing,
    consume_pending_turn1_briefing,
    has_pending_turn1_briefing,
    observe_agent_prompt_tokens,
    write_pending_turn1_briefing,
)
from forersi.workflow_runtimes.handoffs.history import lineage_heritage_path
from forersi.workflow_runtimes.handoffs.register import (
    format_operator_intent_pointer,
    read_operator_intent_revision_snapshot,
)
from forersi.workflow_runtimes.handoffs.turn_errors import (
    API_KEY_FORBIDDEN_RE,
    INVALID_API_KEY_RE,
    SESSION_AUTH_EXPIRED_RE,
    TRANSIENT_CONTINUATION_PROMPT,
    TURN_RUNTIME_EXCEPTIONS,
    AgentContextOverflowError,
    AgentNonRetryableTurnError,
    AgentQuotaExhaustedError,
    AgentStepSubmissionError,
    TurnErrorCategory,
    classify_turn_error,
    is_closed_runtime_turn_race,
    is_conversation_local_turn_fault,
    is_missing_native_session_error,
    is_preempt_interruption_error,
)
from forersi.workflow_runtimes.knowledge.shared_docs import (
    OPERATOR_INTENT_FILENAME,
    resolve_session_brief_path,
)
from forersi.workflow_runtimes.mailbox import (
    MessageDelivery,
    MessagePriority,
    SessionMailbox,
)
from forersi.workflow_runtimes.monitoring.active_work import TurnActiveWorkTracker
from forersi.workflow_runtimes.state_graph import (
    ExpectedToolCalls,
    InboxMessage,
    StepModelT,
    StepModelValidator,
    StepToolCalls,
    ToolSubmissionStatus,
    build_step_retry_prompt,
    build_step_submission_tool,
    coalesce_inbox_messages,
    format_bounded_inbox_notes,
    format_direct_speaker_note,
    send_direct_team_message,
    send_team_message,
    step_model_tool_name,
)
from forersi.workflow_runtimes.subworkflows import delegate_subagent
from forersi.workflow_runtimes.types import RoleActivityKind

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow
    from forersi.workflow_runtimes.knowledge.resolver import SnapshottedKnowledge
    from forersi.workflow_runtimes.knowledge.skills import SnapshottedSkill
    from forersi.workflow_runtimes.knowledge.store import KnowledgeStore
    from forersi.workflow_runtimes.workgroup import Workgroup

__all__ = [
    "AgentState",
    "BaseAgent",
    "ExpectedToolCalls",
]


class AgentState(StrEnum):
    """Execution states published by workflow agents to `AgentScheduler` and terminal panes."""

    READY = "ready"
    QUEUED = "queued"
    RUNNING = "running"
    WAITING = "waiting"
    SLEEPING = "sleeping"
    PAUSING = "pausing"
    PAUSED = "paused"
    QUOTA_EXHAUSTED = "quota_exhausted"
    RETIRED = "retired"
    FAILED = "failed"

    @property
    def is_terminal(self) -> bool:
        """Return whether this member is closed (`RETIRED`) or permanently faulted (`FAILED`)."""
        return self in (AgentState.RETIRED, AgentState.FAILED)

    @property
    def is_paused_like(self) -> bool:
        """Return whether this member is suspended in place (`PAUSED` or `QUOTA_EXHAUSTED`)."""
        return self in (AgentState.PAUSED, AgentState.QUOTA_EXHAUSTED)

    @property
    def is_dispatchable_idle(self) -> bool:
        """Return whether this member is resting idle and ready to lease (`READY`/`WAITING`/`SLEEPING`)."""
        return self in (AgentState.READY, AgentState.WAITING, AgentState.SLEEPING)

    @property
    def can_start_queued_turn(self) -> bool:
        """Return whether a queued workflow dispatch transitions this member into `RUNNING`."""
        return self in (
            AgentState.READY,
            AgentState.QUEUED,
            AgentState.WAITING,
            AgentState.SLEEPING,
            AgentState.PAUSED,
            AgentState.QUOTA_EXHAUSTED,
        )


class _TurnWallClockTimeoutError(TimeoutError):
    """Internal marker raised when a turn attempt exceeds its wall-clock `turn_timeout_seconds`."""


_STATUS_POLL_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "manage_task",
        "command_status",
        "taskoutput",
        "task_output",
        "bashoutput",
        "bash_output",
        "check_command_status",
        "get_task_status",
    }
)


@dataclass(slots=True)
class _SubmissionLoopState:
    """Mutable per-step submission and recovery state threaded across `execute_locked_submission`."""

    initial_prompt: str
    active_prompt: str
    settled_prompt_after_turn: str
    step_label: str
    effective_limit: int
    active_generation: int
    expected: ExpectedToolCalls | None = None
    is_step_complete: Callable[[], bool] | None = None
    post_turn_check: Callable[[], Awaitable[None]] | None = None
    prompt_accepted: bool = False
    sent_this_attempt: bool = False
    transient_failures: int = 0
    credential_failovers: int = 0
    overflow_recoveries: int = 0
    missing_session_recoveries: int = 0
    local_self_heals: int = 0
    loop_iterations: int = 0
    status: ToolSubmissionStatus = "not_submitted"
    turn_started_epoch: float = field(default_factory=time.time)
    turn_profile: str | None = None
    dispatched_inbox_for_overflow: list[InboxMessage] = field(default_factory=list)


class BaseAgent:
    """Base class for workflow agent roles backed by a native CLI runtime (`AgentRuntime`).

    Subclasses set `role_name`, declare typed step schemas in `step_models` (consumed via `ask()`)
    or bind multi-call MCP tools with `register_agent_tool`, assign `self.system_prompt` in
    `__init__`, and drive turns natively through `AgentRuntime`.
    """

    role_name: ClassVar[str]
    activity_kind: ClassVar[RoleActivityKind] = "working"
    writable: ClassVar[bool] = True
    operator_chat_owned: ClassVar[bool] = False
    mounts_session_skills: ClassVar[bool] = True
    mounts_session_knowledge: ClassVar[bool] = True
    mounts_playwright_mcp: ClassVar[bool] = False
    allows_team_messaging: ClassVar[bool] = True
    read_only_subagents: ClassVar[bool] = False
    turn_timeout_seconds: ClassVar[float | None] = DEFAULT_TURN_SAFETY_TIMEOUT_SECONDS
    turn_timeout_retry_limit: ClassVar[int] = 1
    turn_soft_wrapup_ratio: ClassVar[float | None] = None
    step_models: ClassVar[tuple[type[BaseModel], ...]] = ()
    TURN_WAIT_LOG_INTERVAL_SECONDS: ClassVar[float] = 300.0
    HEADLESS_STALL_POLL_INTERVAL_SECONDS: ClassVar[float] = 30.0
    HEADLESS_IDLE_STALL_TIMEOUT_SECONDS: ClassVar[float] = 900.0
    HEADLESS_TOOL_STALL_TIMEOUT_SECONDS: ClassVar[float] = 1_800.0
    HEADLESS_BACKGROUND_STALL_TIMEOUT_SECONDS: ClassVar[float] = 3_600.0
    CONSECUTIVE_STATUS_POLL_STEER_THRESHOLD: ClassVar[int] = 10
    POST_EXIT_SETTLE_GRACE_SECONDS: ClassVar[float] = 90.0
    POST_EXIT_INTERRUPT_SETTLE_SECONDS: ClassVar[float] = 10.0
    TRANSIENT_TURN_RETRY_LIMIT: ClassVar[int] = 4
    CONTEXT_OVERFLOW_RECOVERY_LIMIT: ClassVar[int] = 2
    MIN_TRANSIENT_BACKOFF_SECONDS: ClassVar[float] = 1.0
    MAX_TRANSIENT_BACKOFF_SECONDS: ClassVar[float] = 45.0
    MAX_CREDENTIAL_FAILOVER_RETRIES: ClassVar[int] = 6
    MAX_SUBMISSION_LOOP_ITERATIONS: ClassVar[int] = 32
    MAX_TOTAL_SUBMISSION_ATTEMPTS: ClassVar[int] = 12
    MAX_INBOX_MESSAGES: ClassVar[int] = 16
    MAX_DRAINED_INBOX_BYTES: ClassVar[int] = 8192
    PREEMPT_SUBAGENT_CANCEL_TIMEOUT_SECONDS: ClassVar[float] = 5.0
    PREEMPT_RUNTIME_TIMEOUT_SECONDS: ClassVar[float] = 15.0

    def __init__(
        self,
        agent_name: str,
        workgroup: "Workgroup",
        agent_config: AgentConfig,
        *,
        workflow: "BaseWorkflow",
        tools: Sequence[AgentTool] = (),
        step_models: Sequence[type[BaseModel]] = (),
    ) -> None:
        """Construct the agent and register its observed role MCP tools."""
        self.agent_name = agent_name
        self.workgroup = workgroup
        self.base_workflow = workflow
        self.agent_scheduler = workflow.agent_scheduler
        self.workflow_config = workflow.config
        self.specialty: str = agent_config.specialty.strip()
        self._allocated_skill_names: tuple[str, ...] = agent_config.skills
        self._allocated_knowledge_names: tuple[str, ...] = agent_config.knowledge
        self.system_prompt: str | None = None
        self.model_verified = False
        self.state = AgentState.READY
        self.active_step_name: str | None = None
        self.last_observed_prompt_tokens: int = 0
        self.peak_prompt_tokens: int = 0
        self.observed_compaction_events: int = 0
        self.last_reanchored_compaction_events: int = 0
        self._turn_compaction_baseline: int = 0
        self._stream_compactions_in_turn: int = 0
        self._in_workflow_turn_wait: bool = False
        self.consecutive_status_poll_calls: int = 0
        self._status_poll_soft_steer_sent: bool = False
        self._status_poll_alert_event: asyncio.Event = asyncio.Event()
        self.observed_call_count: int = 0
        self.observed_conversation_key: str = ""
        self._turns_settled_in_window: int = 0
        self.compaction_detected_since_last_step: bool = False
        self.last_dispatched_compaction_reanchor: bool = False
        self.last_dispatched_handoff: bool = False
        self.delivered_operator_intent_rev: int = -1
        self.last_dispatched_operator_intent_rev: int = -1
        self.last_unexpected_tool_error: str | None = None
        # Migrate any legacy in-memory workgroup inbox buffer into `mailbox.sqlite3`.
        workgroup.pop_saved_inbox(
            agent_name,
            role_prefix=role_seat_prefix(self.role_name),
            extra_reserved_names=workflow.saved_workgroup_member_names(workgroup.workgroup_name),
        )
        self._active_mailbox_claim_tokens: list[str] = []
        self.last_dispatched_inbox: list[InboxMessage] = []
        self.step_tool_calls: StepToolCalls | None = None
        self.foreground_turn_lock = asyncio.Lock()
        self.preempt_lock = asyncio.Lock()
        self.turn_attempt_generation: int = 0
        self._pending_preempt_steers: list[tuple[int, str, str, str | None]] = []
        self._active_subagent_tasks: set[asyncio.Task[Any]] = set()
        self._last_attempt_dispatched: bool = False
        self.post_submission_quota_error: AgentQuotaExhaustedError | None = None
        self.registered_step_models: dict[type[BaseModel], str] = {}
        self.active_step_validators: dict[type[BaseModel], StepModelValidator[Any]] = {}
        self.active_step_result: BaseModel | None = None
        self.active_turn_work: TurnActiveWorkTracker | None = None
        self.turn_recorded_intervention: bool = False
        self._turn_live_tool_calls: int = 0
        self._turn_live_non_mcp_tool_calls: int = 0
        self._turn_transcript_baseline: tuple[int, int] = (0, 0)
        self.temporary_bound_node_ids: tuple[str, ...] = ()
        self.accumulated_turn_seconds: float = 0.0
        self.subagent_condition = asyncio.Condition()
        self.active_ephemeral_subagents = 0
        self.active_ephemeral_tasks: set[asyncio.Task[Any]] = set()
        bound_tools = list(tools)
        for model_cls in dict.fromkeys((*self.step_models, *step_models)):
            t_name = step_model_tool_name(model_cls)
            self.registered_step_models[model_cls] = t_name
            if not any(existing.__name__ == t_name for existing in bound_tools):
                bound_tools.append(build_step_submission_tool(self, model_cls))
        if self.allows_team_messaging and not any(
            tool.__name__ == send_team_message.__name__ for tool in bound_tools
        ):
            is_oversight_sender = (
                self.operator_chat_owned
                or self.role_name == "Coordinator"
                or self.activity_kind in ("coordinating", "supervising", "oversight")
            )
            if is_oversight_sender:
                bound_tools.append(register_agent_tool(send_team_message, caller=self))
            else:
                direct_tool = register_agent_tool(send_direct_team_message, caller=self)
                direct_tool.__name__ = send_team_message.__name__
                bound_tools.append(direct_tool)
        self.core_tools: tuple[AgentTool, ...] = tuple(bound_tools)
        self.core_observed_tools: tuple[AgentTool, ...] = tuple(
            self.observe_tool_submission(tool) for tool in self.core_tools
        )
        self._delegate_subagent_observed: AgentTool | None = None
        self._extra_observed_tools: tuple[AgentTool, ...] = ()
        self.extra_tool_names: frozenset[str] = frozenset()
        self.extra_tool_fingerprints: tuple[tuple[str, str, str], ...] = ()
        self.pending_tool_refresh = False
        self.agent_runtime = create_agent_runtime(
            agent_config,
            workflow_directory=workflow.session_directory,
            workgroup_name=workgroup.workgroup_name,
            agent_name=agent_name,
            tool_mcp_host=workflow.tool_mcp_host,
            tools=self.core_observed_tools,
            extra_directories=self.extra_accessible_directories(),
            agent_working_directory=workflow.agent_working_directory,
            context_scope_root=workflow.context_scope_root,
        )
        self.agent_runtime.subagent_read_only = self.enforces_read_only_subagents()
        self.agent_runtime.operator_chat_owned = self.operator_chat_owned
        self.agent_runtime.allow_playwright_mcp = self.mounts_playwright_mcp
        self.agent_runtime.desired_pane_tool_calls = max(
            0,
            workflow.member_tool_call_counts.get(self.get_full_name(), 0),
        )
        self.agent_runtime.skill_directories = self.mounted_skill_directories()
        self.agent_runtime.warm_playwright_mcp_if_allowed()
        self.agent_runtime.bind_terminal_scope(
            terminal_session_name=workflow.terminal_session_name,
            inner_session_name=workflow.subworkflow_pane_prefix,
        )
        self.sync_delegate_subagent_tool(initial=True)
        self.sync_extra_role_tools(workflow.extra_role_tools(self), initial=True)
        self.agent_runtime.on_model_selection_changed = getattr(
            workflow, "on_member_model_selection_changed", workflow.publish_agent_states
        )
        self.agent_runtime.on_auth_required_changed = lambda required: (
            workflow.set_harness_auth_required(self.agent_runtime.harness_name, required)
        )
        self.on_entry_activated: Callable[[], None] | None = None
        self._entry_handoff_in_flight = False
        self.agent_runtime.on_entry_pane_activated = self.promote_paused_entry_state
        self.agent_runtime.on_compaction_completed = self._on_runtime_compaction_completed
        self.agent_runtime.on_prompt_usage_observed = self._on_runtime_prompt_usage_observed
        self.agent_runtime.on_tool_call_observed = self._on_runtime_tool_call_observed
        self.agent_runtime.on_seal_discarded_usage = self._seal_discarded_usage_snapshot
        self.agent_runtime.on_steer_accepted = self._on_runtime_steer_accepted
        self.agent_runtime.ephemeral_subagent_count = lambda: self.active_ephemeral_subagents
        if not workflow.storage_abandoned:
            init_turn_senders_ledger(
                workflow.session_directory,
                entry_member=(
                    (workgroup.workgroup_name, self.agent_name)
                    if self.agent_runtime.operator_chat_owned
                    else None
                ),
            )

    # ------------------------------------------------------------------
    # Read-only role queries, state properties, and inbox snapshots
    # ------------------------------------------------------------------

    @property
    def is_starting(self) -> bool:
        """Return whether this member is still completing Stage-2 `agent_runtime.start(...)`."""
        return self.agent_scheduler.is_agent_starting(self)

    def has_inflight_external_wait(self) -> bool:
        """Return whether this member is waiting at zero tokens on live external or downstream work."""
        return False

    @property
    def idle_state(self) -> AgentState:
        """Return post-turn resting state (`READY` for Coordinator/entry, `WAITING` on in-flight wait, else `SLEEPING`)."""
        if self.role_name == "Coordinator" or self.agent_runtime.is_entry_pane:
            return AgentState.READY
        if self.has_inflight_external_wait():
            return AgentState.WAITING
        return AgentState.SLEEPING

    @property
    def active_step_calls(self) -> StepToolCalls | None:
        """Return the unsettled `StepToolCalls` tracker for the current turn, or `None`."""
        calls = self.step_tool_calls
        return calls if calls is not None and calls.outcome is None else None

    def get_full_name(self) -> str:
        """Return the agent's workgroup-qualified address (`workgroup_name/agent_name`)."""
        return f"{self.workgroup.workgroup_name}/{self.agent_name}"

    @property
    def logical_seat_name(self) -> str:
        """Return the generation-invariant logical seat name (e.g. `explorer-1`, `resource-manager-1`)."""
        return resolve_logical_seat_identity(self.workgroup.workgroup_name, self.agent_name)[0]

    @property
    def logical_seat_full_name(self) -> str:
        """Return the generation-invariant qualified seat address (e.g. `explorers/explorer-1`)."""
        return resolve_logical_seat_identity(self.workgroup.workgroup_name, self.agent_name)[1]

    def seat_resources_directory(self) -> Path:
        """Return `<session>/runtime/resources/` owned by `ResourceManager`."""
        return (
            self.base_workflow.session_directory.expanduser().resolve()
            / WorkflowConfig.RUNTIME_DIR_NAME
            / "resources"
        )

    @staticmethod
    def sender_label(sender: "BaseAgent | str | None") -> str:
        """Use the same address for immediately queued and deferred notices."""
        if isinstance(sender, BaseAgent):
            return sender.get_full_name()
        return sender if sender is not None else "workflow"

    def extra_accessible_directories(self) -> tuple[Path, ...]:
        """Return additional host directories this role may read/write outside `session_directory`."""
        return self.base_workflow.workflow_accessible_directories()

    def mounted_skills(self) -> tuple["SnapshottedSkill", ...]:
        """Return session skills mounted onto this member (empty when `mounts_session_skills` is `False`)."""
        from forersi.workflow_runtimes.knowledge.skills import match_snapshotted_skills

        if not self.mounts_session_skills:
            return ()
        all_skills = self.base_workflow.session_skills
        if not all_skills:
            return ()
        requested = (
            self.agent_runtime.agent_config.skills
            if hasattr(self, "agent_runtime")
            else self._allocated_skill_names
        )
        return match_snapshotted_skills(all_skills, requested)

    def mounted_skill_directories(self) -> tuple[Path, ...]:
        """Return physical `<session>/runtime/skills/skills/<slug>` directories mounted onto this member."""
        return tuple(skill.directory for skill in self.mounted_skills())

    def mounted_knowledge_slices(
        self,
    ) -> tuple[tuple["SnapshottedKnowledge", str | None, Path], ...]:
        """Return `(snapshotted_pkg, subtopic, focus_directory)` slices mounted onto this member."""
        from forersi.workflow_runtimes.knowledge.resolver import parse_knowledge_slice_spec

        if not self.mounts_session_knowledge:
            return ()
        all_kbs = self.base_workflow.session_knowledge
        if not all_kbs:
            return ()
        requested = (
            self.agent_runtime.agent_config.knowledge
            if hasattr(self, "agent_runtime")
            else self._allocated_knowledge_names
        )
        if not requested:
            default_slices: list[tuple[SnapshottedKnowledge, str | None, Path]] = []
            for kb in all_kbs:
                if kb.subtopics:
                    for sub in kb.subtopics:
                        with suppress(ValueError):
                            default_slices.append((kb, sub, kb.resolve_focus_directory(sub)))
                else:
                    default_slices.append((kb, None, kb.directory))
            return tuple(default_slices)

        slices: list[tuple[SnapshottedKnowledge, str | None, Path]] = []
        seen: set[tuple[str, str | None]] = set()
        for raw_spec in requested:
            pkg_tok, subtopic = parse_knowledge_slice_spec(raw_spec)
            pkg_low = pkg_tok.lower()
            matched = next(
                (
                    kb
                    for kb in all_kbs
                    if kb.slug == pkg_tok
                    or kb.name == pkg_tok
                    or kb.slug.lower() == pkg_low
                    or kb.name.lower() == pkg_low
                ),
                None,
            )
            if matched is None:
                continue
            if subtopic is None and matched.subtopics:
                for sub in matched.subtopics:
                    key = (matched.slug, sub)
                    if key in seen:
                        continue
                    seen.add(key)
                    with suppress(ValueError):
                        slices.append((matched, sub, matched.resolve_focus_directory(sub)))
                continue
            key = (matched.slug, subtopic)
            if key in seen:
                continue
            seen.add(key)
            focus_dir = matched.resolve_focus_directory(subtopic) if subtopic else matched.directory
            slices.append((matched, subtopic, focus_dir))
        return tuple(slices)

    def mounted_knowledge(self) -> tuple["SnapshottedKnowledge", ...]:
        """Return unique session knowledge packages mounted onto this member."""
        ordered: list[SnapshottedKnowledge] = []
        seen_slugs: set[str] = set()
        for kb, _, _ in self.mounted_knowledge_slices():
            if kb.slug not in seen_slugs:
                seen_slugs.add(kb.slug)
                ordered.append(kb)
        return tuple(ordered)

    def mounted_knowledge_specs(self) -> tuple[str, ...]:
        """Return `<slug>` or `<slug>/<subtopic>` labels mounted onto this member."""
        return tuple(
            f"{kb.slug}/{sub}" if sub else kb.slug for kb, sub, _ in self.mounted_knowledge_slices()
        )

    def mounted_knowledge_directories(self) -> tuple[Path, ...]:
        """Return physical `<session>/runtime/knowledge/<slug>` directories mounted onto this member."""
        return tuple(kb.directory for kb in self.mounted_knowledge())

    def seat_knowledge_store(self, base_store: "KnowledgeStore") -> "KnowledgeStore":
        """Return a `KnowledgeStore` view scoped to this member's allocated `knowledge` plus `<session>/knowledge/`."""
        from forersi.workflow_runtimes.knowledge.store import KnowledgeStore

        if not self.mounts_session_knowledge:
            return KnowledgeStore(base_store.session_directory, package_roots=())
        requested = (
            self.agent_runtime.agent_config.knowledge
            if hasattr(self, "agent_runtime")
            else self._allocated_knowledge_names
        )
        if not requested:
            return base_store
        snap_root = self.base_workflow.session_knowledge_root.resolve()
        overlay_roots = tuple(
            root for root in base_store.package_roots if root.resolve().parent != snap_root
        )
        return KnowledgeStore(
            base_store.session_directory,
            package_roots=(*overlay_roots, *self.mounted_knowledge_directories()),
        )

    def seat_prompt_knowledge_context(self, base_store: "KnowledgeStore") -> dict[str, Any]:
        """Build per-seat `knowledge_store`, `mounted_knowledge`, and `mounted_knowledge_slices` variables."""
        slices = self.mounted_knowledge_slices()
        mounted_kbs = self.mounted_knowledge()
        scoped_store = self.seat_knowledge_store(base_store)
        slice_entries = tuple(
            {
                "slug": kb.slug,
                "name": kb.name,
                "subtopic": sub,
                "spec": f"{kb.slug}/{sub}" if sub else kb.slug,
                "directory": kb.directory,
                "focus_directory": focus_dir,
                "index_path": kb.index_path,
            }
            for kb, sub, focus_dir in slices
        )
        return {
            "knowledge_store": scoped_store,
            "mounted_knowledge": mounted_kbs,
            "mounted_knowledge_slices": slice_entries,
        }

    def active_subagent_count(self) -> int:
        """Return total live ephemeral + native CLI subagents running under this member."""
        return self.active_ephemeral_subagents + self.agent_runtime.native_active_subagents()

    def effective_max_subagents(self) -> int:
        """Return this member's configured `max_subagents` ceiling (default `DEFAULT_MAX_SUBAGENTS`)."""
        limit = self.agent_runtime.agent_config.max_subagents
        return limit if limit is not None else AgentConfig.DEFAULT_MAX_SUBAGENTS

    def enforces_read_only_subagents(self) -> bool:
        """Return `True` for read-only roles (`not self.writable` or explicit `read_only_subagents`)."""
        return bool((not self.writable) or self.read_only_subagents)

    def should_mount_delegate_subagent(self) -> bool:
        """Mount `delegate_subagent` only when subagents are enabled and 2+ model families exist."""
        return (
            self.effective_max_subagents() > 0
            and self.base_workflow.supports_cross_family_subagents()
        )

    async def cancel_active_ephemeral_subagents(self) -> int:
        """Cancel and await all in-flight `delegate_subagent` tasks owned by this agent."""
        current_task = asyncio.current_task()
        tasks = tuple(
            task
            for task in tuple(self.active_ephemeral_tasks)
            if not task.done() and task is not current_task
        )
        if not tasks:
            return 0
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        return len(tasks)

    def participates_in_node_active_work(self) -> bool:
        """Return whether turns on this role may bind or block exploration-node active work."""
        return True

    def active_usage_node_ids(self) -> tuple[str, ...]:
        """Return exploration ID(s) owning tokens consumed in the current turn, or `()` for session overhead."""
        return ()

    def active_work_node_ids(self) -> tuple[str, ...]:
        """Return exploration ID(s) actively worked on at this instant of the turn."""
        return self.active_usage_node_ids()

    def resolved_active_work_node_ids(self) -> Sequence[str]:
        """Return active work node IDs including any temporary companion-challenge binding."""
        return self.active_work_node_ids() or self.temporary_bound_node_ids

    @property
    def compaction_reanchor_due(self) -> bool:
        """Return `True` strictly after a real context compaction event on the active conversation."""
        if self.role_name == "Checker":
            return False
        return (
            self.observed_compaction_events > self.last_reanchored_compaction_events
            or self.compaction_detected_since_last_step
        )

    @property
    def reanchor_due(self) -> bool:
        """Return `True` when a compaction re-anchor or pending handoff is due."""
        if self.role_name == "Checker":
            return False
        return self.compaction_reanchor_due or has_pending_turn1_briefing(self)

    def persistent_register_path(self) -> Path | None:
        """Return `coordinator_register.md` strictly for `Coordinator` (`None` for all other roles)."""
        if self.role_name == "Coordinator" or self.agent_runtime.operator_chat_owned:
            coord_reg = self.base_workflow.workflow_runtime_directory / "coordinator_register.md"
            return coord_reg.resolve()
        return None

    def live_heritage_file_path(self) -> Path | None:
        """Return `<session>/runtime/workflow/heritage/<workgroup>--<seat_base>_index.md` for non-blind roles."""
        if self.role_name == "Checker":
            return None
        return lineage_heritage_path(
            self.base_workflow.session_directory,
            self.workgroup.workgroup_name,
            self.agent_name,
        ).resolve()

    def compaction_reanchor_paths(self) -> tuple[Path, ...]:
        """Return workflow reference files this role may re-read after compaction or rotation."""
        if self.role_name == "Checker":
            return ()
        intent_already_pointed = bool(
            self.delivered_operator_intent_rev >= 0
            or self.last_dispatched_operator_intent_rev >= 0
            or self.compaction_reanchor_due
            or has_pending_turn1_briefing(self)
        )
        inlined_intent = (
            resolve_session_brief_path(
                self.resolve_operator_intent_session_dir(), OPERATOR_INTENT_FILENAME
            )
            if intent_already_pointed
            else None
        )
        ordered: list[Path] = []
        heritage_file = self.live_heritage_file_path()
        if heritage_file is not None and heritage_file.is_file():
            ordered.append(heritage_file)
        reg_path = self.persistent_register_path()
        if reg_path is not None and reg_path.is_file() and reg_path.resolve() not in ordered:
            ordered.append(reg_path.resolve())
        for path in self.base_workflow.compaction_reanchor_paths(self):
            if path.is_file():
                resolved = path.resolve()
                if resolved != inlined_intent and resolved not in ordered:
                    ordered.append(resolved)
        return tuple(ordered)

    def handoff_state_lines(self) -> tuple[str, ...]:
        """Return optional live role state bullets included in this agent's rotation handoff card."""
        return ()

    @property
    def mailbox(self) -> SessionMailbox:
        """Return the owning team `SessionMailbox` (`<root>/runtime/mailbox.sqlite3`)."""
        return self.base_workflow.mailbox

    @property
    def inbox(self) -> list[InboxMessage]:
        """Return live `PENDING` messages for this agent's generation-invariant `logical_seat`."""
        return [
            cast("InboxMessage", msg.to_inbox_entry())
            for msg in self.mailbox.peek_pending(self.logical_seat_full_name)
        ]

    def has_pending_inbox(self, *, min_priority: MessagePriority | None = None) -> bool:
        """Return `True` when this seat has pending durable messages in `mailbox.sqlite3`."""
        return self.mailbox.has_pending(self.logical_seat_full_name, min_priority=min_priority)

    def register_subagent_task(self, task: asyncio.Task[Any]) -> None:
        """Track an active `delegate_subagent` task so hard preemption/timeout cancels it cleanly."""
        self._active_subagent_tasks.add(task)
        task.add_done_callback(self._active_subagent_tasks.discard)

    def cancel_active_subagent_tasks(self, *, reason: str = "") -> int:
        """Cancel all in-flight `delegate_subagent` child tasks owned by this agent."""
        cancelled = 0
        for task in tuple(self._active_subagent_tasks):
            if not task.done():
                task.cancel()
                cancelled += 1
        if cancelled > 0 and reason:
            logger.info(
                "Cancelled {} in-flight delegate_subagent task(s) for {} ({})",
                cancelled,
                self.get_full_name(),
                reason,
            )
        return cancelled

    def resolve_operator_intent_session_dir(self) -> Path:
        """Resolve the authoritative session directory owning `operator_intent.md` for this role."""
        own_dir = self.base_workflow.session_directory.expanduser().resolve()
        if self.base_workflow._attached_parent() is None:
            from forersi.workflow_runtimes.knowledge.shared_docs import (
                OPERATOR_INTENT_FILENAME,
                resolve_session_brief_path,
            )

            own_intent = resolve_session_brief_path(own_dir, OPERATOR_INTENT_FILENAME)
            if own_intent.is_file():
                return own_dir
            target_fn = getattr(self.base_workflow, "resolve_target_session_dir", None)
            if callable(target_fn):
                with suppress(OSError, ValueError, RuntimeError):
                    candidate = target_fn()
                    if isinstance(candidate, Path) and candidate.is_dir():
                        cand_intent = resolve_session_brief_path(
                            candidate.resolve(), OPERATOR_INTENT_FILENAME
                        )
                        if cand_intent.is_file():
                            return candidate.resolve()
            return own_dir
        target_fn = getattr(self.base_workflow, "resolve_target_session_dir", None)
        if callable(target_fn):
            with suppress(OSError, ValueError, RuntimeError):
                candidate = target_fn()
                if isinstance(candidate, Path) and candidate.is_dir():
                    return candidate.resolve()
        return own_dir

    def compose_operator_intent_and_reanchor(
        self,
        message: str,
        *,
        pending_handoff: str | None,
        reanchor_triggered: bool,
        intent_context_block: str,
        is_fresh_turn1: bool = False,
        omit_compaction_note: bool = False,
    ) -> str:
        """Assemble `message` with ONE deduplicated handoff or compaction re-anchor block."""
        composed = message
        if intent_context_block and intent_context_block not in composed:
            composed = f"{intent_context_block}\n\n{composed}"
        if pending_handoff:
            composed = f"{pending_handoff}\n\n{composed}"

        if not pending_handoff and reanchor_triggered and not omit_compaction_note:
            intent_path = resolve_session_brief_path(
                self.resolve_operator_intent_session_dir(), OPERATOR_INTENT_FILENAME
            )
            reanchor_note = build_agent_compaction_note(
                self,
                omit_inlined_intent=bool(intent_context_block) or str(intent_path) in composed,
            ).strip()
            if reanchor_note and reanchor_note not in composed:
                composed = f"{composed.rstrip()}\n\n{reanchor_note}"

        is_anchor_turn = bool(is_fresh_turn1 or pending_handoff is not None or reanchor_triggered)
        if is_anchor_turn and (
            self.agent_runtime.operator_chat_owned or self.role_name == "Coordinator"
        ):
            coord_reg = self.persistent_register_path()
            if coord_reg is not None and coord_reg.is_file() and str(coord_reg) not in composed:
                composed = (
                    f"{composed.rstrip()}\n\nYour Coordinator register is at `{coord_reg}`; "
                    "read it directly with `read_file` whenever you need to check open threads."
                )
        return composed

    def pending_inbox(self) -> list[InboxMessage]:
        """Snapshot unread messages without taking ownership from an active dispatch."""
        pending = [] if self.agent_runtime.last_prompt_accepted else self.last_dispatched_inbox
        steers: list[InboxMessage] = [
            {"sender": str(entry["sender"]), "message": str(entry["message"])}
            for entry in self.agent_runtime.steers
        ]
        queued = [
            cast("InboxMessage", msg.to_inbox_entry())
            for msg in self.mailbox.peek_pending(self.logical_seat_full_name)
        ]
        return coalesce_inbox_messages(
            [*pending, *steers, *queued],
            max_messages=self.MAX_INBOX_MESSAGES,
        )

    def require_tool_submission(
        self,
        tool_name: str,
        *,
        allow_multiple: bool | None = None,
    ) -> None:
        """Guard a role MCP tool so it succeeds only during the step that requested it."""
        from mcp.server.mcpserver.exceptions import ToolError

        calls = self.active_step_calls
        if calls is None:
            step_label = self.active_step_name or "idle"
            raise ToolError(
                f"The current step ({step_label}) is not requesting `{tool_name}` "
                "(no step submission tool is expected right now)."
            )
        if tool_name not in calls.expected.tools:
            expected_tools = ", ".join(f"`{name}`" for name in calls.expected.tools) or "none"
            raise ToolError(
                f"The current step `{calls.expected.step}` is not requesting `{tool_name}`. "
                f"Expected tool(s): {expected_tools}."
            )
        effective_allow_multiple = (
            calls.expected.allow_multiple if allow_multiple is None else allow_multiple
        )
        if not effective_allow_multiple and (
            tool_name in calls.successful_tools
            or calls.is_step_complete()
            or tool_name in calls.in_flight_exit_tools
            or (not calls.expected.require_all and bool(calls.in_flight_exit_tools))
        ):
            raise ToolError(
                f"The submission for step `{calls.expected.step}` has already been accepted."
            )

    # ------------------------------------------------------------------
    # Core workflow turn execution and step-tool submission loop
    # ------------------------------------------------------------------

    @overload
    async def ask(
        self,
        prompt: str,
        response_model: type[StepModelT],
        *,
        step: str | None = None,
        validate: StepModelValidator[StepModelT] | None = None,
        max_attempts: int | None = None,
        retry_prompt: str | None = None,
        turn_timeout_seconds: float | None = None,
        allow_incomplete: Literal[False] = False,
    ) -> StepModelT:
        """Overload returning a non-optional `StepModelT` when `allow_incomplete` is `False`."""

    @overload
    async def ask(
        self,
        prompt: str,
        response_model: type[StepModelT],
        *,
        step: str | None = None,
        validate: StepModelValidator[StepModelT] | None = None,
        max_attempts: int | None = None,
        retry_prompt: str | None = None,
        turn_timeout_seconds: float | None = None,
        allow_incomplete: Literal[True],
    ) -> StepModelT | None:
        """Overload returning `StepModelT | None` when `allow_incomplete` is `True`."""

    async def ask(
        self,
        prompt: str,
        response_model: type[StepModelT],
        *,
        step: str | None = None,
        validate: StepModelValidator[StepModelT] | None = None,
        max_attempts: int | None = None,
        retry_prompt: str | None = None,
        turn_timeout_seconds: float | None = None,
        allow_incomplete: bool = False,
    ) -> StepModelT | None:
        """Request and return a validated `response_model` instance submitted through its MCP tool."""
        tool_name = self.registered_step_models.get(response_model)
        if tool_name is None:
            raise ValueError(
                f"Declare `{response_model.__name__}` in `{type(self).__name__}.step_models` before calling `ask()`."
            )
        expected = ExpectedToolCalls(
            step=step or tool_name,
            tools=frozenset({tool_name}),
        )
        limit = self.workflow_config.max_attempts
        if max_attempts is not None:
            limit = min(limit, max_attempts)
        async with self.foreground_turn_lock:
            self.active_step_result = None
            if validate is not None:
                self.active_step_validators[response_model] = validate
            try:
                submitted = (
                    await self.execute_locked_submission(
                        prompt,
                        expected,
                        limit=limit,
                        retry_prompt=retry_prompt,
                        turn_timeout_seconds=turn_timeout_seconds,
                    )
                    if limit > 0
                    else False
                )
                result = self.active_step_result
                if submitted and isinstance(result, response_model):
                    return result
                if allow_incomplete:
                    return None
                raise AgentStepSubmissionError(
                    f"{self.get_full_name()} failed to complete `{tool_name}`.",
                    agent=self,
                    step=expected.step,
                    expected_tools=(tool_name,),
                )
            finally:
                self.active_step_validators.pop(response_model, None)
                self.active_step_result = None

    async def request_submission(
        self,
        prompt: str,
        expected: ExpectedToolCalls,
        *,
        max_attempts: int | None = None,
        retry_prompt: str | Callable[[], str | None] | None = None,
        is_step_complete: Callable[[], bool] | None = None,
        should_abort: Callable[[], bool] | None = None,
        post_turn_check: Callable[[], Awaitable[None]] | None = None,
        turn_timeout_seconds: float | None = None,
    ) -> bool:
        """Dispatch `prompt` and wait until `expected` MCP tool calls succeed or attempts run out.

        Called by role methods (`propose_direction`, `explore_item`, `run_experiments`, etc.).
        Pass `retry_prompt` when a missing report must be collected without repeating side effects.

        Step submission & fault-recovery loop:
            attempt = 1 .. min(workflow.max_attempts, max_attempts)
                --> send_message(prompt, expected_tool_calls=expected) --> wait_for_settle()
                    +-- quota / auth exhausted     --> mark `PAUSED`, raise `AgentQuotaExhaustedError`
                    +-- transient network / stream --> if tool already submitted, accept immediately;
                    |                                  else mark step `interrupted` (preserving `attempt_number`),
                    |                                  backoff + `reconnect()` up to `TRANSIENT_TURN_RETRY_LIMIT`
                    +-- settled normally           --> check `tool_submission_status()`
                        +-- "submitted"            --> return True
                        +-- "not_submitted"        --> switch to `retry_prompt` (if given) --> next attempt
                        +-- "exceed_limit_try"     --> return False
        """
        limit = self.workflow_config.max_attempts
        if max_attempts is not None:
            limit = min(limit, max_attempts)
        if limit <= 0:
            return False

        async with self.foreground_turn_lock:
            return await self.execute_locked_submission(
                prompt,
                expected,
                limit=limit,
                retry_prompt=retry_prompt,
                is_step_complete=is_step_complete,
                should_abort=should_abort,
                post_turn_check=post_turn_check,
                turn_timeout_seconds=turn_timeout_seconds,
            )

    async def execute_locked_submission(
        self,
        prompt: str,
        expected: ExpectedToolCalls | None = None,
        *,
        step: str | None = None,
        limit: int = 1,
        retry_prompt: str | Callable[[], str | None] | None = None,
        is_step_complete: Callable[[], bool] | None = None,
        should_abort: Callable[[], bool] | None = None,
        post_turn_check: Callable[[], Awaitable[None]] | None = None,
        turn_timeout_seconds: float | None = None,
    ) -> bool:
        """Run one serialized foreground turn loop (`expected` tool submission or unstructured turn)."""
        if (
            expected is not None
            and self.step_tool_calls is not None
            and self.step_tool_calls.outcome is not None
        ):
            self.step_tool_calls = None

        step_label = expected.step if expected is not None else (step or "explore")
        started = time.monotonic()
        self.active_step_name = step_label
        self.turn_attempt_generation += 1
        self.last_unexpected_tool_error = None
        self._turn_live_tool_calls = 0
        self._turn_live_non_mcp_tool_calls = 0
        self._turn_transcript_baseline = (
            await asyncio.to_thread(
                count_member_tool_breakdown,
                self.base_workflow.session_directory,
                self.workgroup.workgroup_name,
                self.agent_name,
                active_files=self.agent_runtime.conversation_files(),
                mcp_tool_names=self._registered_forersi_mcp_tool_names(),
            )
            if expected is not None and not self.base_workflow.storage_abandoned
            else (0, 0)
        )
        loop_state = _SubmissionLoopState(
            initial_prompt=prompt,
            active_prompt=prompt,
            settled_prompt_after_turn=prompt,
            step_label=step_label,
            effective_limit=limit,
            active_generation=self.turn_attempt_generation,
            expected=expected,
            is_step_complete=is_step_complete,
            post_turn_check=post_turn_check,
        )
        self.base_workflow.publish_agent_states()
        try:
            with self.track_step_active_work():
                while loop_state.status == "not_submitted":
                    if should_abort is not None and should_abort():
                        return False
                    loop_state.loop_iterations += 1
                    if loop_state.loop_iterations > self.MAX_SUBMISSION_LOOP_ITERATIONS:
                        raise AgentNonRetryableTurnError(
                            f"{self.get_full_name()} exceeded maximum submission loop iterations "
                            f"({self.MAX_SUBMISSION_LOOP_ITERATIONS}) during `{step_label}`."
                        )
                    attempt_started = time.monotonic()
                    had_saved_conversation = self.agent_runtime.has_saved_conversation()
                    pre_tool_calls = (
                        await asyncio.to_thread(
                            count_member_tool_calls,
                            self.base_workflow.session_directory,
                            self.workgroup.workgroup_name,
                            self.agent_name,
                            active_files=self.agent_runtime.conversation_files(),
                        )
                        if expected is not None and not self.base_workflow.storage_abandoned
                        else 0
                    )
                    try:
                        await self.run_single_turn_attempt(
                            loop_state,
                            turn_timeout_seconds=turn_timeout_seconds,
                        )
                        loop_state.prompt_accepted = True
                        if expected is None:
                            return True
                    except TURN_RUNTIME_EXCEPTIONS as error:
                        loop_state.sent_this_attempt = (
                            loop_state.sent_this_attempt or self._last_attempt_dispatched
                        )
                        if should_abort is not None and should_abort():
                            with suppress(OSError, ValueError, sqlite3.Error):
                                await self.base_workflow.record_member_turn_usage_async(
                                    self,
                                    node_ids=self.active_usage_node_ids()
                                    or self.temporary_bound_node_ids,
                                )
                            return False
                        already_completed = await self.handle_submission_turn_error(
                            error,
                            loop_state,
                            had_saved_conversation=had_saved_conversation,
                        )
                        if already_completed:
                            return True
                        continue

                    loop_state.transient_failures = 0
                    loop_state.sent_this_attempt = False
                    with suppress(OSError, ValueError, sqlite3.Error):
                        await self.base_workflow.record_member_turn_usage_async(
                            self,
                            node_ids=self.active_usage_node_ids() or self.temporary_bound_node_ids,
                        )
                    if (calls := self.step_tool_calls) is not None and calls.outcome is None:
                        post_tool_calls = (
                            await asyncio.to_thread(
                                count_member_tool_calls,
                                self.base_workflow.session_directory,
                                self.workgroup.workgroup_name,
                                self.agent_name,
                                active_files=self.agent_runtime.conversation_files(),
                            )
                            if not self.base_workflow.storage_abandoned
                            else pre_tool_calls
                        )
                        observed_new_calls = max(0, post_tool_calls - pre_tool_calls)
                        calls.made_tool_progress = calls.unrecovered_tool_error is None and (
                            calls.successful_mcp_calls_in_attempt > 0
                            or observed_new_calls > calls.failed_mcp_calls_in_attempt
                        )
                    if post_turn_check is not None:
                        await post_turn_check()
                    loop_state.status = self.tool_submission_status(
                        max_attempts=loop_state.effective_limit,
                    )
                    self.log_step_attempt(
                        expected,
                        status=loop_state.status,
                        limit=loop_state.effective_limit,
                        attempt_elapsed=time.monotonic() - attempt_started,
                        total_elapsed=time.monotonic() - started,
                    )
                    if (
                        loop_state.status != "submitted"
                        and should_abort is not None
                        and should_abort()
                    ):
                        return False
                    if loop_state.status == "not_submitted":
                        if retry_prompt is None:
                            resolved_retry: str | None = None
                        elif isinstance(retry_prompt, str):
                            resolved_retry = retry_prompt
                        else:
                            resolved_retry = retry_prompt()
                        if resolved_retry:
                            unrecovered = (
                                self.step_tool_calls.unrecovered_tool_error
                                if self.step_tool_calls is not None
                                else None
                            )
                            if unrecovered is not None:
                                last_tool, last_error = unrecovered
                                next_prompt = (
                                    f"Your previous `{last_tool}` call returned an error "
                                    f"({last_error}). {resolved_retry}"
                                    if last_error not in resolved_retry
                                    else resolved_retry
                                )
                            else:
                                next_prompt = resolved_retry
                        else:
                            next_prompt = build_step_retry_prompt(expected, self.step_tool_calls)
                        loop_state.settled_prompt_after_turn = next_prompt
                        loop_state.prompt_accepted = False
                        loop_state.active_prompt = next_prompt
                    elif (
                        loop_state.status == "exceed_limit_try"
                        and await self._try_self_heal_local_submission_fault(
                            reason=f"missing_step_submission:{expected.step}",
                            recoveries=loop_state.local_self_heals,
                            step=expected.step,
                        )
                    ):
                        loop_state.local_self_heals += 1
                        loop_state.effective_limit = limit
                        self.step_tool_calls = None
                        loop_state.status = "not_submitted"
                        loop_state.prompt_accepted = False
                        loop_state.active_prompt = prompt
                        loop_state.settled_prompt_after_turn = prompt
                return loop_state.status == "submitted"
        finally:
            self.finalize_foreground_turn(
                step_label, loop_state.active_generation, expected=expected
            )

    async def handle_submission_turn_error(
        self,
        error: BaseException,
        state: _SubmissionLoopState,
        *,
        had_saved_conversation: bool,
    ) -> bool:
        """Recover from a runtime error during `execute_locked_submission`, updating `state` in place.

        Returns `True` when the expected step submission already completed before the error.
        """
        # Flush partial-turn token/cost accounting before recovery or purge so tail-turn 429s never leak billing.
        with suppress(OSError, ValueError, sqlite3.Error):
            await self.base_workflow.record_member_turn_usage_async(
                self,
                node_ids=self.active_usage_node_ids() or self.temporary_bound_node_ids,
            )
        expected = state.expected
        eff_step = expected.step if expected is not None else (state.step_label or "explore")
        calls = self.step_tool_calls if expected is not None else None
        if (
            expected is not None
            and state.sent_this_attempt
            and calls is not None
            and calls.outcome is None
            and calls.expected is expected
            and state.post_turn_check is not None
        ):
            await state.post_turn_check()
        if (
            expected is not None
            and state.sent_this_attempt
            and calls is not None
            and calls.outcome is None
            and calls.expected is expected
            and (
                (not calls.expected.allow_multiple and calls.is_step_complete())
                or (state.is_step_complete is not None and state.is_step_complete())
            )
        ):
            calls.outcome = "submitted"
            self.model_verified = True
            self._turns_settled_in_window += 1
            self._commit_delivered_operator_intent()
            if self.last_dispatched_handoff:
                clear_pending_turn1_briefing(
                    self.base_workflow.workflow_runtime_directory,
                    self.get_full_name(),
                )
            self.last_dispatched_handoff = False
            detail = str(error).strip() or type(error).__name__
            label = (
                f"{self.get_full_name()} ({self.agent_runtime.agent_config.model})"
                if self.agent_runtime.agent_config.model
                else self.get_full_name()
            )
            rotated_expired_auth = False
            is_auth_fault = bool(
                SESSION_AUTH_EXPIRED_RE.search(detail)
                or INVALID_API_KEY_RE.search(detail)
                or (
                    self.agent_runtime.session_auth_mode() == "api_key"
                    and API_KEY_FORBIDDEN_RE.search(detail)
                )
            )
            if is_auth_fault:
                rotated_expired_auth = await self.try_rotate_expired_auth_profile(detail)
                if not rotated_expired_auth:
                    self.base_workflow.set_harness_auth_required(
                        self.agent_runtime.harness_name, True
                    )
            post_submit_quota_error: AgentQuotaExhaustedError | None = None
            if not rotated_expired_auth:
                typed_error, _ = classify_turn_error(
                    label,
                    error,
                    model_verified=self.ensure_model_verified_from_history(),
                    configured_model=self.agent_runtime.agent_config.model,
                    harness=self.agent_runtime.harness_name,
                )
                if isinstance(typed_error, AgentQuotaExhaustedError):
                    if await self.agent_runtime.try_reload_mid_turn_credentials() or (
                        await self.try_switch_quota_exhausted_account_in_place(str(typed_error))
                    ):
                        self.post_submission_quota_error = None
                        self.base_workflow.set_harness_auth_required(
                            self.agent_runtime.harness_name, False
                        )
                    else:
                        typed_error.agent = self
                        post_submit_quota_error = typed_error
                        self.post_submission_quota_error = typed_error
                        await self.agent_scheduler.report_quota_exhausted(
                            self, reason=str(typed_error)
                        )
                        typed_error.quota_reported = True
            target_idle = self.idle_state
            if (
                post_submit_quota_error is None
                and not self.base_workflow.shutting_down
                and (
                    self.agent_runtime.has_pending_prompt
                    or not await self.agent_runtime.is_healthy()
                )
            ):
                with suppress(*TURN_RUNTIME_EXCEPTIONS):
                    if await self.agent_runtime.reconnect(initial_state=target_idle.value):
                        self.state = target_idle
            self.collect_undelivered_messages(turn_settled=True)
            if self.state == AgentState.RUNNING:
                await self.set_state(target_idle)
            state.sent_this_attempt = False
            return True
        async with self.preempt_lock:
            matching_preempts = [
                entry
                for entry in self._pending_preempt_steers
                if entry[0] == state.active_generation
            ]
            if matching_preempts:
                self._pending_preempt_steers = [
                    entry
                    for entry in self._pending_preempt_steers
                    if entry[0] != state.active_generation
                ]
        if matching_preempts:
            typed_preempt, _ = classify_turn_error(
                self.get_full_name(),
                error,
                model_verified=self.ensure_model_verified_from_history(),
                configured_model=self.agent_runtime.agent_config.model,
                harness=self.agent_runtime.harness_name,
            )
            can_continue_preempt = (
                is_preempt_interruption_error(typed_preempt)
                and not self.agent_runtime.closed
                and not is_closed_runtime_turn_race(
                    error,
                    self,
                    workflow_stopping=self.base_workflow.shutting_down,
                )
                and not isinstance(error, _TurnWallClockTimeoutError)
                and not is_missing_native_session_error(error)
                and not SESSION_AUTH_EXPIRED_RE.search(str(error))
                and not self.base_workflow.shutting_down
            )
            if can_continue_preempt:
                if (
                    state.sent_this_attempt
                    and calls is not None
                    and calls.expected is expected
                    and calls.outcome is None
                ):
                    calls.outcome = "interrupted"
                if not await self.agent_runtime.is_healthy():
                    with suppress(*TURN_RUNTIME_EXCEPTIONS):
                        await self.agent_runtime.reconnect(initial_state=self.idle_state.value)
                if self.state in (AgentState.RUNNING, AgentState.FAILED):
                    await self.set_state(self.idle_state)
                steer_parts = [
                    format_direct_speaker_note(steer_sender, steer_text)
                    for _, steer_sender, steer_text, _ in matching_preempts
                ]
                steer_continuation = "\n\n".join(part for part in steer_parts if part)
                has_saved_after = self.agent_runtime.has_saved_conversation()
                accepted_before_preempt = has_saved_after and (
                    state.prompt_accepted
                    or (state.sent_this_attempt and self.agent_runtime.last_prompt_accepted)
                )
                if accepted_before_preempt:
                    # Keep preempt claim tokens IN_FLIGHT until the continuation turn settles cleanly.
                    for _, _, _, preempt_token in matching_preempts:
                        if preempt_token and preempt_token not in self._active_mailbox_claim_tokens:
                            self._active_mailbox_claim_tokens.append(preempt_token)
                    state.dispatched_inbox_for_overflow.clear()
                    next_prompt = steer_continuation
                    next_prompt_accepted = True
                else:
                    # Return BOTH original inbox claims and preempt tokens to PENDING; the retry
                    # `send_message(..., mode="queue")` will claim them once in priority order with
                    # zero duplication (do not also splice `steer_continuation` into `next_prompt`).
                    self.restore_overflow_inbox(state.dispatched_inbox_for_overflow)
                    state.dispatched_inbox_for_overflow.clear()
                    for _, _, _, preempt_token in matching_preempts:
                        if preempt_token:
                            self.mailbox.nack_messages(claim_token=preempt_token, notify=False)
                    next_prompt = state.active_prompt if has_saved_after else state.initial_prompt
                    next_prompt_accepted = False
                logger.info(
                    "{agent} turn interrupted during active preempt_and_steer ({step}); "
                    "continuing on existing conversation without reset: {error}",
                    agent=self.get_full_name(),
                    step=eff_step,
                    error=error,
                )
                state.sent_this_attempt = False
                state.prompt_accepted = next_prompt_accepted
                state.active_prompt = next_prompt
                return False
            # Non-preempt fault (502/quota/timeout/auth/shutdown): return IN_FLIGHT preempt tokens
            # to PENDING immediately so they are never stranded IN_FLIGHT.
            for _, _, _, preempt_token in matching_preempts:
                if preempt_token:
                    self.mailbox.nack_messages(claim_token=preempt_token, notify=False)
        if await self.try_recover_missing_native_session(
            error,
            recoveries=state.missing_session_recoveries,
            had_saved_conversation=(
                had_saved_conversation or self.agent_runtime.has_saved_conversation()
            ),
            step=eff_step,
        ):
            if (
                state.sent_this_attempt
                and calls is not None
                and calls.expected is expected
                and calls.outcome is None
            ):
                calls.outcome = "interrupted"
            self.restore_overflow_inbox(state.dispatched_inbox_for_overflow)
            state.dispatched_inbox_for_overflow.clear()
            state.transient_failures = 0
            state.missing_session_recoveries += 1
            state.sent_this_attempt = False
            state.prompt_accepted = False
            state.active_prompt = state.initial_prompt
            state.settled_prompt_after_turn = state.initial_prompt
            return False
        is_wall_clock_timeout = isinstance(error, _TurnWallClockTimeoutError)
        if is_wall_clock_timeout:
            self.restore_overflow_inbox(state.dispatched_inbox_for_overflow)
        retry_limit = (
            self.turn_timeout_retry_limit
            if is_wall_clock_timeout
            else self.TRANSIENT_TURN_RETRY_LIMIT
        )
        try:
            (
                state.transient_failures,
                resume,
                state.credential_failovers,
            ) = await self.recover_after_turn_error(
                error,
                attempt=state.transient_failures + 1,
                limit=retry_limit,
                step=eff_step,
                credential_failovers=state.credential_failovers,
            )
        except AgentContextOverflowError as overflow_error:
            if (
                state.sent_this_attempt
                and calls is not None
                and calls.expected is expected
                and calls.outcome is None
            ):
                calls.outcome = "interrupted"
            self.restore_overflow_inbox(state.dispatched_inbox_for_overflow)
            if await self.try_recover_context_overflow(
                overflow_error,
                recoveries=state.overflow_recoveries,
                step=eff_step,
            ):
                state.transient_failures = 0
                state.overflow_recoveries += 1
                state.sent_this_attempt = False
                state.prompt_accepted = False
                state.active_prompt = state.initial_prompt
                state.settled_prompt_after_turn = state.initial_prompt
                return False
            raise
        except AgentNonRetryableTurnError as non_retryable_err:
            if is_conversation_local_turn_fault(
                non_retryable_err,
                model_verified=self.ensure_model_verified_from_history(),
            ):
                self.restore_overflow_inbox(state.dispatched_inbox_for_overflow)
                state.dispatched_inbox_for_overflow.clear()
                if await self._try_self_heal_local_submission_fault(
                    reason=f"local_turn_abort:{eff_step}",
                    recoveries=state.local_self_heals,
                    step=eff_step,
                    error=non_retryable_err,
                ):
                    if expected is not None:
                        self.step_tool_calls = None
                    state.transient_failures = 0
                    state.local_self_heals += 1
                    state.sent_this_attempt = False
                    state.prompt_accepted = False
                    state.active_prompt = state.initial_prompt
                    state.settled_prompt_after_turn = state.initial_prompt
                    return False
            raise
        if state.sent_this_attempt and resume:
            return False
        if (
            state.sent_this_attempt
            and calls is not None
            and calls.expected is expected
            and calls.outcome is None
        ):
            calls.outcome = "interrupted"
        if state.sent_this_attempt and self.agent_runtime.last_prompt_accepted:
            state.prompt_accepted = True
        has_saved_after = self.agent_runtime.has_saved_conversation()
        if not state.prompt_accepted or not has_saved_after:
            self.restore_overflow_inbox(state.dispatched_inbox_for_overflow)
        state.dispatched_inbox_for_overflow.clear()
        if not has_saved_after:
            state.prompt_accepted = False
            state.active_prompt = state.initial_prompt
            state.settled_prompt_after_turn = state.initial_prompt
        elif state.prompt_accepted and state.active_prompt == state.settled_prompt_after_turn:
            state.active_prompt = TRANSIENT_CONTINUATION_PROMPT
        state.sent_this_attempt = False
        return False

    async def run_unstructured_turn(
        self,
        prompt: str,
        *,
        step: str = "explore",
        turn_timeout_seconds: float | None = None,
    ) -> None:
        """Execute an unstructured turn without required tool submissions."""
        async with self.foreground_turn_lock:
            await self.execute_locked_submission(
                prompt,
                expected=None,
                step=step,
                turn_timeout_seconds=turn_timeout_seconds,
            )

    async def run_single_turn_attempt(
        self,
        state: _SubmissionLoopState,
        *,
        turn_timeout_seconds: float | None = None,
    ) -> None:
        """Dispatch `state.active_prompt` (unless resuming a late start), await settle, and mark quota healthy."""
        self._last_attempt_dispatched = state.sent_this_attempt
        with self.track_turn_active_work():
            try:
                if not state.sent_this_attempt:
                    self.last_unexpected_tool_error = None
                    state.turn_started_epoch = time.time()
                    prior_stamp = self.agent_runtime.launched_profile_stamp
                    await self.send_message(
                        state.active_prompt,
                        expected_tool_calls=state.expected,
                        completion_check=state.is_step_complete,
                    )
                    state.dispatched_inbox_for_overflow[:] = self.last_dispatched_inbox
                    state.sent_this_attempt = True
                    self._last_attempt_dispatched = True
                    stamp = self.agent_runtime.launched_profile_stamp
                    state.turn_profile = stamp[0] if stamp is not None else None
                    if stamp != prior_stamp:
                        state.turn_started_epoch = time.time()
                await self.wait_for_settle(timeout_seconds=turn_timeout_seconds)
            except asyncio.CancelledError:
                self._nack_pending_preempt_steers(generation=state.active_generation)
                raise
        settled_preempt_tokens: list[str] = []
        async with self.preempt_lock:
            if self._pending_preempt_steers:
                remaining_preempts: list[tuple[int, str, str, str | None]] = []
                for gen, p_sender, p_text, p_token in self._pending_preempt_steers:
                    if gen == state.active_generation:
                        if p_token:
                            settled_preempt_tokens.append(p_token)
                    else:
                        remaining_preempts.append((gen, p_sender, p_text, p_token))
                self._pending_preempt_steers = remaining_preempts
        for token in settled_preempt_tokens:
            self.mailbox.ack_messages(claim_token=token)
        self._ack_active_mailbox_claims()
        state.dispatched_inbox_for_overflow.clear()
        self.model_verified = True
        self.post_submission_quota_error = None
        self.last_unexpected_tool_error = None
        self._turns_settled_in_window += 1
        await self.agent_scheduler.record_turn_quota_healthy(
            self,
            turn_started_at=state.turn_started_epoch,
            profile_id=state.turn_profile,
        )
        self.base_workflow.set_harness_auth_required(self.agent_runtime.harness_name, False)

    def _release_aborted_turn_permit(self) -> None:
        """Clear `turn_in_progress` and release any held `PaneActivationManager` turn permit on failed dispatch."""
        if not self.agent_runtime.has_pending_prompt:
            self.agent_runtime.turn_in_progress = False
        from forersi.agent_runtimes.lifecycle.pane_activation import (
            get_pane_activation_manager,
        )

        get_pane_activation_manager(self.agent_runtime.terminal_session_name).release_turn_permit(
            self.agent_runtime
        )

    async def send_message(
        self,
        message: str,
        mode: MessageDeliveryMode = "queue",
        *,
        sender: "BaseAgent | str | None" = None,
        expected_tool_calls: ExpectedToolCalls | None = None,
        completion_check: Callable[[], bool] | None = None,
        claim_token: str | None = None,
    ) -> bool:
        """Prepend unread inbox messages, arm `expected_tool_calls`, and dispatch `message`.

        Delivery flow:
            steer --> completed step? return False so the caller can queue the original notice
            queue --> wait_for_operator_turn() --> arm StepToolCalls tracker --> drain inbox
                                     --> agent_runtime.send_message(mode="queue" | "steer")
                                         +-- send error --> restore drained inbox messages --> raise
                                         +-- queued     --> set_state(RUNNING)
        """
        if self.state.is_terminal:
            raise RuntimeError(
                f"{self.agent_name} is {self.state.value} and cannot receive workflow prompts."
            )
        turn_permit_acquired = False
        if mode == "queue":
            self.last_unexpected_tool_error = None
            if self.post_submission_quota_error is not None:
                pending_quota_error = self.post_submission_quota_error
                self.post_submission_quota_error = None
                harness_key = canonical_harness_name(self.agent_runtime.harness_name)
                model_slug = self.agent_runtime.agent_config.model
                if self.agent_scheduler.is_pair_exhausted(harness_key, model_slug):
                    await self.agent_scheduler.reconcile_quota_recovery()
                pair_still_exhausted = self.agent_scheduler.is_pair_exhausted(
                    harness_key,
                    model_slug,
                )
                if not await self.agent_runtime.try_reload_mid_turn_credentials() and (
                    pair_still_exhausted
                    and not await self.try_switch_quota_exhausted_account_in_place(
                        str(pending_quota_error)
                    )
                ):
                    await self.set_state(AgentState.QUOTA_EXHAUSTED)
                    raise pending_quota_error
                self.base_workflow.set_harness_auth_required(self.agent_runtime.harness_name, False)
            self.sync_accessible_directories()
            await self.refresh_tools_if_needed()
            await self.agent_runtime.wait_for_operator_turn()
            turn_permit_acquired = True

        previous_step_tool_calls = self.step_tool_calls
        previous_prompt_accepted = self.agent_runtime.last_prompt_accepted
        previous_dispatched_handoff = self.last_dispatched_handoff
        previous_dispatched_intent_rev = self.last_dispatched_operator_intent_rev
        previous_reanchored_events = self.last_reanchored_compaction_events
        pending: list[InboxMessage] = []
        reanchor_triggered = False
        is_fresh_turn1 = False
        pending_handoff: str | None = None
        intent_context_block = ""
        mutated_queue_state = False

        try:
            if mode == "queue" and self.agent_runtime.has_pending_prompt:
                await self.agent_runtime.wait_for_settle()
            if self.state.is_terminal:
                raise RuntimeError(
                    f"{self.agent_name} is {self.state.value} and cannot receive workflow prompts."
                )
            if mode == "steer" and self.agent_runtime.step_completed:
                return False
            if mode == "steer" and self.state != AgentState.RUNNING:
                raise RuntimeError(
                    f"{self.agent_name} is not running a workflow turn (`{self.state.value}`)."
                )

            if mode == "queue":
                self.collect_undelivered_messages()
                self.agent_runtime.reset_step_completion()
            if expected_tool_calls is not None:
                attempt_number = 1
                empty_attempts = 0
                preserved_tools: set[str] = set()
                if (
                    previous_step_tool_calls is not None
                    and previous_step_tool_calls.expected == expected_tool_calls
                ):
                    if previous_step_tool_calls.outcome == "not_submitted":
                        attempt_number = previous_step_tool_calls.attempt_number + 1
                        empty_attempts = previous_step_tool_calls.empty_attempts
                        preserved_tools = set(previous_step_tool_calls.successful_tools)
                    elif previous_step_tool_calls.outcome == "interrupted":
                        attempt_number = previous_step_tool_calls.attempt_number
                        empty_attempts = previous_step_tool_calls.empty_attempts
                        preserved_tools = set(previous_step_tool_calls.successful_tools)
                self.step_tool_calls = StepToolCalls(
                    expected_tool_calls,
                    attempt_number,
                    completion_check=completion_check,
                    successful_tools=preserved_tools,
                    empty_attempts=empty_attempts,
                )
            elif (
                mode == "queue"
                and previous_step_tool_calls is not None
                and previous_step_tool_calls.outcome is not None
            ):
                self.step_tool_calls = None

            if mode == "queue":
                pending = self.take_inbox()
                mutated_queue_state = True
                if (
                    proactive_rotation_reason
                    := self.agent_runtime.consume_missing_session_briefing_reason()
                ) is not None:
                    self.clear_prompt_observation_state()
                    if self.role_name != "Checker":
                        await asyncio.to_thread(
                            write_pending_turn1_briefing,
                            self.base_workflow.workflow_runtime_directory,
                            self.get_full_name(),
                            kind="boundary",
                            reason=proactive_rotation_reason,
                            role=self.role_name,
                            planned=False,
                        )
                self.last_dispatched_inbox = pending
                self.agent_runtime.last_prompt_accepted = False
                has_saved_conversation = self.agent_runtime.has_saved_conversation()
                if (
                    has_saved_conversation
                    and not has_pending_turn1_briefing(self)
                    and not self.model_verified
                    and self.last_observed_prompt_tokens == 0
                    and self.observed_compaction_events == 0
                    and self.observed_call_count == 0
                ):
                    await asyncio.to_thread(self.base_workflow.hydrate_member_prompt_trace, self)
                handoff_already_in_transcript = (
                    previous_prompt_accepted
                    and previous_dispatched_handoff
                    and has_saved_conversation
                )
                if not handoff_already_in_transcript:
                    pending_handoff = await asyncio.to_thread(
                        consume_pending_turn1_briefing,
                        self,
                    )
                reanchor_triggered = (
                    self.consume_compaction_notice()
                    or self.observed_compaction_events > self.last_reanchored_compaction_events
                )
                self.last_reanchored_compaction_events = self.observed_compaction_events
                intent_session_dir = self.resolve_operator_intent_session_dir()
                intent_path, current_rev, _ = await asyncio.to_thread(
                    read_operator_intent_revision_snapshot,
                    intent_session_dir,
                )
                is_fresh_turn1 = (
                    self._turns_settled_in_window == 0
                    and self.delivered_operator_intent_rev < 0
                    and self.last_observed_prompt_tokens == 0
                    and self.observed_call_count == 0
                    and not has_saved_conversation
                )
                revision_changed = current_rev >= 0 and (
                    current_rev != self.delivered_operator_intent_rev
                )
                intent_already_in_transcript = (
                    previous_prompt_accepted
                    and current_rev >= 0
                    and previous_dispatched_intent_rev == current_rev
                    and has_saved_conversation
                )
                payload_carries_intent_path = current_rev >= 0 and (
                    str(intent_path) in message
                    or (pending_handoff is not None and str(intent_path) in pending_handoff)
                )
                needs_full_intent = (
                    is_fresh_turn1 or pending_handoff is not None or reanchor_triggered
                )
                mid_session_update = revision_changed and self.delivered_operator_intent_rev >= 0
                if (
                    current_rev >= 0
                    and not intent_already_in_transcript
                    and (
                        mid_session_update
                        or (
                            (revision_changed or needs_full_intent)
                            and not payload_carries_intent_path
                        )
                    )
                ):
                    intent_context_block, _ = await asyncio.to_thread(
                        format_operator_intent_pointer,
                        intent_session_dir,
                        updated=(mid_session_update and not needs_full_intent),
                    )
                    self.last_dispatched_operator_intent_rev = current_rev
                elif current_rev >= 0 and (
                    intent_already_in_transcript or payload_carries_intent_path
                ):
                    self.last_dispatched_operator_intent_rev = current_rev
                else:
                    self.last_dispatched_operator_intent_rev = -1
                self.last_dispatched_compaction_reanchor = (
                    reanchor_triggered and pending_handoff is None
                )
                self.last_dispatched_handoff = (
                    handoff_already_in_transcript or pending_handoff is not None
                )

            composed = await asyncio.to_thread(
                self.compose_operator_intent_and_reanchor,
                message,
                pending_handoff=pending_handoff,
                reanchor_triggered=reanchor_triggered,
                intent_context_block=intent_context_block,
                is_fresh_turn1=(is_fresh_turn1 and self.role_name != "Checker"),
            )
            resolved_sender = self.sender_label(sender)
            attribution_sender = resolved_sender
            attribution_step_text = message
            if pending:
                inbox_notes = format_bounded_inbox_notes(
                    pending,
                    max_bytes=self.MAX_DRAINED_INBOX_BYTES,
                )
                if inbox_notes:
                    composed = f"{inbox_notes}\n\n{composed}"
                    first_inbox_sender = str(pending[0].get("sender") or "").strip()
                    if first_inbox_sender and attribution_sender == "workflow":
                        attribution_sender = first_inbox_sender
                        attribution_step_text = inbox_notes
            if not self.base_workflow.storage_abandoned:
                await asyncio.to_thread(
                    record_dispatched_turn_sender,
                    self.base_workflow.session_directory,
                    self.workgroup.workgroup_name,
                    self.agent_name,
                    composed,
                    attribution_sender,
                    step_text=attribution_step_text,
                )
            await self.agent_runtime.send_message(
                composed,
                mode=mode,
                sender=resolved_sender,
                preempt_background_wait=False,
                claim_token=claim_token if mode == "steer" else None,
            )
            if mode == "steer" and claim_token:
                buffered_tokens = {
                    tok
                    for entry in self.agent_runtime.steers
                    for tok in (entry.get("claim_token"), *(entry.get("claim_tokens") or ()))
                    if tok
                }
                if claim_token not in buffered_tokens:
                    if self.state == AgentState.RUNNING or self.agent_runtime.turn_active:
                        if claim_token not in self._active_mailbox_claim_tokens:
                            self._active_mailbox_claim_tokens.append(claim_token)
                    else:
                        self.mailbox.ack_messages(claim_token=claim_token)
        except BaseException:
            # Restore step tracking, compaction re-anchor flag, prompt delta, unsent inbox, and held turn permit.
            self.step_tool_calls = previous_step_tool_calls
            if mode == "queue":
                if mutated_queue_state:
                    self.last_dispatched_inbox = []
                    self.agent_runtime.last_prompt_accepted = previous_prompt_accepted
                    self.last_reanchored_compaction_events = previous_reanchored_events
                    self.last_dispatched_compaction_reanchor = False
                    self.last_dispatched_handoff = previous_dispatched_handoff
                    self.last_dispatched_operator_intent_rev = previous_dispatched_intent_rev
                    if reanchor_triggered and pending_handoff is None:
                        self.compaction_detected_since_last_step = True
                if turn_permit_acquired:
                    self._release_aborted_turn_permit()
            if pending:
                self._nack_active_mailbox_claims()
            raise

        if mode == "queue" and self.state.can_start_queued_turn:
            await self.set_state(AgentState.RUNNING)
        return True

    def soft_timeout_wrapup_ratio(self, *, step: str) -> float | None:
        """Return the fraction of `turn_timeout_seconds` at which to send a non-preemptive wrap-up steer."""
        _ = step
        return self.turn_soft_wrapup_ratio

    def build_soft_timeout_wrapup_message(
        self,
        *,
        step: str,
        elapsed_seconds: float,
        timeout_seconds: float,
    ) -> str | None:
        """Return an optional non-destructive wrap-up steer sent before wall-clock turn timeout."""
        _ = step, elapsed_seconds, timeout_seconds
        return None

    def _registered_forersi_mcp_tool_names(self) -> frozenset[str]:
        """Return lowercase names of ForeRSI MCP tools mounted on this seat (excluding `delegate_subagent`)."""
        runtime = getattr(self, "agent_runtime", None)
        tool_seq = runtime.tools if runtime is not None else self.core_tools
        return frozenset(
            name
            for tool in tool_seq
            if (name := getattr(tool, "__name__", "").strip().lower())
            and name != "delegate_subagent"
        )

    def _on_runtime_tool_call_observed(self, tool_name: str | None) -> None:
        """Track per-turn live tool counts and consecutive status-polling calls."""
        if not self._in_workflow_turn_wait or not tool_name:
            return
        normalized = tool_name.strip().lower()
        if not normalized:
            return
        self._turn_live_tool_calls += 1
        if is_non_mcp_inspection_tool(
            tool_name,
            mcp_tool_names=self._registered_forersi_mcp_tool_names(),
        ):
            self._turn_live_non_mcp_tool_calls += 1
        if normalized in _STATUS_POLL_TOOL_NAMES:
            self.consecutive_status_poll_calls += 1
            if (
                not self._status_poll_soft_steer_sent
                and self.consecutive_status_poll_calls
                >= self.CONSECUTIVE_STATUS_POLL_STEER_THRESHOLD
            ):
                self._status_poll_alert_event.set()
        else:
            self.consecutive_status_poll_calls = 0

    def observe_turn_tool_calls_sync(self) -> tuple[int, int]:
        """Return `(total_calls, non_mcp_calls)` observed during the active submission turn."""
        base_total, base_non_mcp = self._turn_transcript_baseline
        delta_total = 0
        delta_non_mcp = 0
        if not self.base_workflow.storage_abandoned:
            cur_total, cur_non_mcp = count_member_tool_breakdown(
                self.base_workflow.session_directory,
                self.workgroup.workgroup_name,
                self.agent_name,
                active_files=self.agent_runtime.conversation_files(),
                mcp_tool_names=self._registered_forersi_mcp_tool_names(),
            )
            delta_total = max(0, cur_total - base_total)
            delta_non_mcp = max(0, cur_non_mcp - base_non_mcp)
        return (
            max(delta_total, self._turn_live_tool_calls),
            max(delta_non_mcp, self._turn_live_non_mcp_tool_calls),
        )

    async def observe_turn_tool_calls(self) -> tuple[int, int]:
        """Return `(total_calls, non_mcp_calls)` observed during the active submission turn."""
        return await asyncio.to_thread(self.observe_turn_tool_calls_sync)

    async def _record_turn_timeout_diagnostic_safe(
        self,
        *,
        step: str,
        elapsed_seconds: float,
        timeout_seconds: float,
        soft_wrapup_sent: bool,
    ) -> None:
        """Persist and notify turn-timeout diagnostics without masking timeout propagation."""
        try:
            diagnostic_path = await asyncio.to_thread(
                self.record_turn_timeout_diagnostic,
                step=step,
                elapsed_seconds=elapsed_seconds,
                timeout_seconds=timeout_seconds,
                soft_wrapup_sent=soft_wrapup_sent,
            )
        except Exception as diag_error:
            logger.warning(
                "Failed to persist timeout diagnostic for {} during `{}`: {}",
                self.get_full_name(),
                step,
                diag_error,
            )
            return
        try:
            self.on_turn_timeout_diagnostic_recorded(
                step=step,
                elapsed_seconds=elapsed_seconds,
                timeout_seconds=timeout_seconds,
                diagnostic_path=diagnostic_path,
            )
        except Exception as notify_error:
            logger.warning(
                "Failed to notify timeout diagnostic for {} during `{}`: {}",
                self.get_full_name(),
                step,
                notify_error,
            )

    def record_turn_timeout_diagnostic(
        self,
        *,
        step: str,
        elapsed_seconds: float,
        timeout_seconds: float,
        soft_wrapup_sent: bool,
    ) -> Path | None:
        """Persist optional diagnostic context in a worker thread when a turn hits wall-clock timeout.

        Must remain thread-safe and avoid touching event-loop primitives directly; return the
        persisted diagnostic path (if any) so `on_turn_timeout_diagnostic_recorded` can run
        event-loop notifications safely back on the main loop thread.
        """
        _ = step, elapsed_seconds, timeout_seconds, soft_wrapup_sent
        return None

    def on_turn_timeout_diagnostic_recorded(
        self,
        *,
        step: str,
        elapsed_seconds: float,
        timeout_seconds: float,
        diagnostic_path: Path | None,
    ) -> None:
        """Event-loop callback invoked immediately after `record_turn_timeout_diagnostic` succeeds."""
        _ = step, elapsed_seconds, timeout_seconds, diagnostic_path

    async def wait_for_settle(self, *, timeout_seconds: float | None = None) -> None:
        """Wait for the active native turn to complete, enforcing the unified safety-net timeout."""
        started = time.monotonic()
        effective_timeout = (
            timeout_seconds
            if timeout_seconds is not None
            else getattr(self.workflow_config, "turn_timeout_seconds", None)
        )
        if effective_timeout is None:
            effective_timeout = self.turn_timeout_seconds
        soft_wrapup_sent = False
        ephemeral_workflow_steers: set[str] = set()
        self._turn_compaction_baseline = self.observed_compaction_events
        self._stream_compactions_in_turn = 0
        self.consecutive_status_poll_calls = 0
        self._status_poll_soft_steer_sent = False
        self._status_poll_alert_event.clear()
        self._in_workflow_turn_wait = True

        async def log_pending_turn() -> None:
            while True:
                await asyncio.sleep(self.TURN_WAIT_LOG_INTERVAL_SECONDS)
                calls = self.active_step_calls
                submitted = (
                    ", ".join(sorted(calls.successful_tools))
                    if calls and calls.successful_tools
                    else "none"
                )
                logger.warning(
                    "{agent} turn still pending (step={step}, attempt={attempt}, elapsed={elapsed:.1f}s, "
                    "submitted_tools={submitted})",
                    agent=self.get_full_name(),
                    step=calls.expected.step if calls else (self.active_step_name or "unscoped"),
                    attempt=calls.attempt_number if calls else "-",
                    elapsed=time.monotonic() - started,
                    submitted=submitted,
                )

        async def send_soft_timeout_wrapup(delay_seconds: float, limit_seconds: float) -> None:
            nonlocal soft_wrapup_sent
            await asyncio.sleep(delay_seconds)
            if (
                self.base_workflow.shutting_down
                or self.agent_runtime.closed
                or self.agent_runtime.step_completed
                or self.state != AgentState.RUNNING
            ):
                return
            calls = self.active_step_calls
            step_label = (
                calls.expected.step if calls is not None else (self.active_step_name or "unscoped")
            )
            wrapup_msg = self.build_soft_timeout_wrapup_message(
                step=step_label,
                elapsed_seconds=time.monotonic() - started,
                timeout_seconds=limit_seconds,
            )
            cleaned_wrapup = wrapup_msg.strip() if wrapup_msg else ""
            if not cleaned_wrapup:
                return
            ephemeral_workflow_steers.add(cleaned_wrapup)
            try:
                if not self.base_workflow.storage_abandoned:
                    await asyncio.to_thread(
                        record_dispatched_turn_sender,
                        self.base_workflow.session_directory,
                        self.workgroup.workgroup_name,
                        self.agent_name,
                        cleaned_wrapup,
                        "workflow",
                    )
                await self.agent_runtime.send_message(
                    cleaned_wrapup,
                    mode="steer",
                    sender="workflow",
                    preempt_background_wait=False,
                )
            except TURN_RUNTIME_EXCEPTIONS as error:
                logger.warning(
                    "Could not deliver soft timeout wrap-up steer to {} during `{}`: {}",
                    self.get_full_name(),
                    step_label,
                    error,
                )
                return
            soft_wrapup_sent = True
            logger.info(
                "Delivered soft timeout wrap-up nudge to {} at {:.0f}s/{:.0f}s during `{}`",
                self.get_full_name(),
                time.monotonic() - started,
                limit_seconds,
                step_label,
            )

        async def watch_consecutive_status_polling() -> None:
            await self._status_poll_alert_event.wait()
            if (
                self._status_poll_soft_steer_sent
                or self.base_workflow.shutting_down
                or self.agent_runtime.closed
                or self.agent_runtime.step_completed
                or self.state != AgentState.RUNNING
            ):
                return
            self._status_poll_soft_steer_sent = True
            poll_count = self.consecutive_status_poll_calls
            nudge = (
                f"Advisory note: You have issued {poll_count} consecutive status-polling "
                "tool calls without intervening reads, edits, or commands. Stop polling in a "
                "tight loop: wait reactively for completion notifications or move on to "
                "productive work (or submit your step if ready)."
            )
            ephemeral_workflow_steers.add(nudge)
            try:
                if not self.base_workflow.storage_abandoned:
                    await asyncio.to_thread(
                        record_dispatched_turn_sender,
                        self.base_workflow.session_directory,
                        self.workgroup.workgroup_name,
                        self.agent_name,
                        nudge,
                        "workflow",
                    )
                await self.agent_runtime.send_message(
                    nudge,
                    mode="steer",
                    sender="workflow",
                    preempt_background_wait=False,
                )
                logger.info(
                    "Delivered consecutive status-polling advisory steer to {} after {} consecutive polls",
                    self.get_full_name(),
                    poll_count,
                )
            except TURN_RUNTIME_EXCEPTIONS as error:
                logger.debug(
                    "Could not deliver status-polling advisory steer to {}: {}",
                    self.get_full_name(),
                    error,
                )

        async def monitor_headless_stall() -> tuple[str, float, float]:
            while True:
                await asyncio.sleep(self.HEADLESS_STALL_POLL_INTERVAL_SECONDS)
                rt = self.agent_runtime
                if (
                    not rt.headless_active
                    or rt.closed
                    or rt.step_completed
                    or getattr(rt, "abort_in_progress", False)
                ):
                    continue
                category = rt.stall_timeout_category()
                if category == "background":
                    stall_limit = self.HEADLESS_BACKGROUND_STALL_TIMEOUT_SECONDS
                elif category == "tool" or self.active_subagent_count() > 0:
                    stall_limit = self.HEADLESS_TOOL_STALL_TIMEOUT_SECONDS
                    if category == "idle":
                        category = "tool"
                else:
                    stall_limit = self.HEADLESS_IDLE_STALL_TIMEOUT_SECONDS
                latest_activity = max(started, rt.last_stream_activity_at or 0.0)
                silent_seconds = time.monotonic() - latest_activity
                if silent_seconds >= stall_limit:
                    return category, silent_seconds, stall_limit

        watcher = asyncio.create_task(log_pending_turn())
        stray_tool_watcher = asyncio.create_task(
            self.agent_runtime.watch_post_completion_tool_calls()
        )
        status_poll_watcher = asyncio.create_task(watch_consecutive_status_polling())
        settled_cleanly = False
        timed_out = False
        timeout_reason: str | None = None
        timeout_limit_seconds = effective_timeout or 0.0
        timeout_step_label = (
            self.active_step_calls.expected.step
            if self.active_step_calls is not None
            else (self.active_step_name or "unscoped")
        )
        soft_wrapup_task: asyncio.Task[None] | None = None
        wrapup_ratio = self.soft_timeout_wrapup_ratio(step=timeout_step_label)
        if (
            effective_timeout is not None
            and effective_timeout > 0
            and wrapup_ratio is not None
            and 0.0 < wrapup_ratio < 1.0
        ):
            soft_wrapup_task = asyncio.create_task(
                send_soft_timeout_wrapup(
                    effective_timeout * wrapup_ratio,
                    effective_timeout,
                )
            )

        async def _await_runtime_settle_or_stall() -> None:
            nonlocal timed_out, timeout_step_label, timeout_reason, timeout_limit_seconds
            settle_task = asyncio.create_task(self.agent_runtime.wait_for_settle())
            stall_task = asyncio.create_task(monitor_headless_stall())
            try:
                done, _ = await asyncio.wait(
                    (settle_task, stall_task),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if settle_task in done:
                    stall_task.cancel()
                    with suppress(asyncio.CancelledError):
                        await stall_task
                    await settle_task
                    return
                category, silent_seconds, stall_limit = await stall_task
                if self.agent_runtime.step_completed:
                    await settle_task
                    return
                settle_task.cancel()
                with suppress(asyncio.CancelledError):
                    await settle_task
                timed_out = True
                timeout_reason = f"headless_{category}_stall"
                timeout_limit_seconds = stall_limit
                calls = self.active_step_calls
                step_label = (
                    calls.expected.step
                    if calls is not None
                    else (self.active_step_name or "unscoped")
                )
                timeout_step_label = step_label
                elapsed_on_timeout = time.monotonic() - started
                await self._record_turn_timeout_diagnostic_safe(
                    step=step_label,
                    elapsed_seconds=elapsed_on_timeout,
                    timeout_seconds=stall_limit,
                    soft_wrapup_sent=soft_wrapup_sent,
                )
                raise _TurnWallClockTimeoutError(
                    f"{self.get_full_name()} ({self.agent_runtime.harness_name}) headless turn "
                    f"stalled in `{category}` state with no stream activity for "
                    f"{silent_seconds:.0f}s (limit={stall_limit:.0f}s) during `{step_label}`; "
                    "terminated wedged runtime process tree."
                )
            finally:
                pending = [t for t in (settle_task, stall_task) if not t.done()]
                for task in pending:
                    task.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)

        try:
            if effective_timeout is not None and effective_timeout > 0:
                try:
                    async with asyncio.timeout(effective_timeout) as turn_deadline:

                        async def _bound_timeout_on_step_complete() -> None:
                            await self.agent_runtime.step_completed_event.wait()
                            post_exit_deadline = (
                                asyncio.get_running_loop().time()
                                + self.POST_EXIT_SETTLE_GRACE_SECONDS
                            )
                            turn_deadline.reschedule(post_exit_deadline)

                        disarm_task = asyncio.create_task(_bound_timeout_on_step_complete())
                        try:
                            await _await_runtime_settle_or_stall()
                        finally:
                            disarm_task.cancel()
                            with suppress(asyncio.CancelledError):
                                await disarm_task
                except TimeoutError as exc:
                    if isinstance(exc, _TurnWallClockTimeoutError):
                        raise
                    if turn_deadline.expired():
                        if self.agent_runtime.step_completed:
                            logger.warning(
                                "{} CLI process did not settle within {:.0f}s post-exit grace "
                                "after step submission; issuing one non-destructive turn interrupt.",
                                self.get_full_name(),
                                self.POST_EXIT_SETTLE_GRACE_SECONDS,
                            )
                            with suppress(*TURN_RUNTIME_EXCEPTIONS):
                                await self.agent_runtime.interrupt_completed_turn(force=True)
                            try:
                                async with asyncio.timeout(self.POST_EXIT_INTERRUPT_SETTLE_SECONDS):
                                    await self.agent_runtime.wait_for_settle()
                            except TimeoutError:
                                logger.warning(
                                    "{} CLI process remained hung {:.0f}s after non-destructive "
                                    "post-exit interrupt on an already-submitted step; gently "
                                    "suspending process without archiving hot conversation.",
                                    self.get_full_name(),
                                    self.POST_EXIT_INTERRUPT_SETTLE_SECONDS,
                                )
                                await self._suspend_lingering_completed_turn()
                        else:
                            timed_out = True
                            timeout_limit_seconds = effective_timeout
                            calls = self.active_step_calls
                            step_label = (
                                calls.expected.step
                                if calls is not None
                                else (self.active_step_name or "unscoped")
                            )
                            timeout_step_label = step_label
                            elapsed_on_timeout = time.monotonic() - started
                            await self._record_turn_timeout_diagnostic_safe(
                                step=step_label,
                                elapsed_seconds=elapsed_on_timeout,
                                timeout_seconds=effective_timeout,
                                soft_wrapup_sent=soft_wrapup_sent,
                            )
                            raise _TurnWallClockTimeoutError(
                                f"{self.get_full_name()} exceeded unattended turn wall-clock timeout "
                                f"({effective_timeout:.0f}s) during `{step_label}`; terminated hung "
                                "runtime process tree."
                            ) from exc
                    else:
                        raise
            else:
                await _await_runtime_settle_or_stall()
            settled_cleanly = not timed_out
        finally:
            self._in_workflow_turn_wait = False
            helpers: list[asyncio.Task[Any]] = [watcher, stray_tool_watcher, status_poll_watcher]
            if soft_wrapup_task is not None:
                helpers.append(soft_wrapup_task)
            for helper in helpers:
                helper.cancel()
            try:
                for helper in helpers:
                    try:
                        await helper
                    except asyncio.CancelledError:
                        pass
                    except Exception as helper_error:
                        logger.debug(
                            "Background turn helper failed during {} settle cleanup: {}",
                            self.get_full_name(),
                            helper_error,
                        )
            finally:
                if ephemeral_workflow_steers and self.agent_runtime.steers:
                    self.agent_runtime.remove_steers_matching(
                        lambda entry: (
                            str(entry.get("sender") or "") == "workflow"
                            and str(entry.get("message") or "") in ephemeral_workflow_steers
                        )
                    )
                if timed_out and self.agent_runtime.steers:
                    rescued_steers = list(self.agent_runtime.steers)
                    self.agent_runtime.clear_steers()
                    self._rescue_unconsumed_steers(rescued_steers)
                try:
                    if timed_out:
                        await self._abort_timed_out_turn(
                            timeout_seconds=timeout_limit_seconds,
                            step_label=timeout_step_label,
                            reason=timeout_reason,
                        )
                finally:
                    self.collect_undelivered_messages(turn_settled=settled_cleanly)
        if self.state == AgentState.RUNNING:
            await self.set_state(self.idle_state)

    async def _suspend_lingering_completed_turn(self) -> None:
        """Gently suspend a process lingering after a committed exit tool without archiving its session."""
        self.cancel_active_subagent_tasks(reason="post-exit linger suspension")
        await self.cancel_active_ephemeral_subagents()
        rt = self.agent_runtime
        if not rt.closed:
            async with self.preempt_lock:
                async with rt.lifecycle, rt.preempt_lock, rt.message_lock:
                    if not rt.closed:
                        try:
                            with suppress(*TURN_RUNTIME_EXCEPTIONS):
                                await rt.suspend_to_dormant_pane()
                        finally:
                            rt.queue.clear()
                            rt.pending_delivery = None
                            rt.turn_in_progress = False
                            rt.failure = None
                            self._release_aborted_turn_permit()
                with suppress(OSError, ValueError, sqlite3.Error):
                    await self.base_workflow.record_member_turn_usage_async(
                        self,
                        node_ids=self.active_usage_node_ids() or self.temporary_bound_node_ids,
                    )
        if self.state == AgentState.RUNNING:
            with suppress(*TURN_RUNTIME_EXCEPTIONS):
                await self.set_state(self.idle_state)

    async def _abort_timed_out_turn(
        self,
        *,
        timeout_seconds: float,
        step_label: str = "unscoped",
        reason: str | None = None,
    ) -> None:
        """Terminate a hung runtime process tree out-of-band, preserve heritage, and rebind entry pane."""
        clean_reason = reason.strip() if isinstance(reason, str) and reason.strip() else ""
        self.cancel_active_subagent_tasks(reason=clean_reason or "turn wall-clock timeout")
        if clean_reason:
            logger.warning(
                "{} hit headless stall guard ({}, limit={:.0f}s); killing runtime process tree and archiving transcript",
                self.get_full_name(),
                clean_reason,
                timeout_seconds,
            )
        else:
            logger.warning(
                "{} exceeded unattended turn timeout ({:.0f}s); killing runtime process tree and archiving transcript",
                self.get_full_name(),
                timeout_seconds,
            )
        await self.cancel_active_ephemeral_subagents()
        rt = self.agent_runtime
        if not rt.closed:
            was_live_entry = bool(
                (rt.is_entry_pane or rt.operator_chat_owned) and rt.workspace_id and not rt.closed
            )
            pre_abort_files = rt.conversation_files()
            archived = False
            async with self.preempt_lock:
                try:
                    with suppress(*TURN_RUNTIME_EXCEPTIONS):
                        archived = await rt.abort_and_archive_turn(reason=clean_reason or None)
                finally:
                    with suppress(OSError, ValueError, sqlite3.Error):
                        await self.base_workflow.record_member_turn_usage_async(
                            self,
                            node_ids=self.active_usage_node_ids() or self.temporary_bound_node_ids,
                        )
                if (
                    (archived or pre_abort_files)
                    and self.role_name != "Checker"
                    and not self.base_workflow.storage_abandoned
                ):
                    from forersi.workflow_runtimes.handoffs.history import (
                        persist_rotation_seat_heritage,
                    )

                    with suppress(OSError, sqlite3.Error, ValueError):
                        await asyncio.to_thread(
                            persist_rotation_seat_heritage,
                            self,
                            extra_transcript_files=pre_abort_files,
                        )
                    briefing_reason = (
                        f"{clean_reason}:{step_label}"
                        if clean_reason
                        else f"turn_timeout_abort:{step_label}"
                    )
                    with suppress(OSError, sqlite3.Error, ValueError):
                        await asyncio.to_thread(
                            write_pending_turn1_briefing,
                            self.base_workflow.workflow_runtime_directory,
                            self.get_full_name(),
                            kind="boundary",
                            reason=briefing_reason,
                            role=self.role_name,
                            planned=False,
                        )
                rt.failure = None
                self.clear_prompt_observation_state()
            if was_live_entry and rt.is_entry_pane and rt.workspace_id and not rt.closed:
                with suppress(*TURN_RUNTIME_EXCEPTIONS):
                    async with rt.lifecycle:
                        await rt.rebind_live_entry_pane(focus=False)
        if self.state == AgentState.RUNNING:
            with suppress(*TURN_RUNTIME_EXCEPTIONS):
                await self.set_state(self.idle_state)

    async def abort_cancelled_turn(self, *, reason: str | None = None) -> None:
        """Idempotently abort and archive an active CLI turn on cancellation, releasing permits and resetting state."""
        effective_reason = (
            reason.strip() if isinstance(reason, str) and reason.strip() else "turn_cancelled"
        )
        self.cancel_active_subagent_tasks(reason=effective_reason)
        with suppress(TimeoutError):
            async with asyncio.timeout(self.PREEMPT_SUBAGENT_CANCEL_TIMEOUT_SECONDS):
                await self.cancel_active_ephemeral_subagents()
        rt = self.agent_runtime
        did_abort = False
        if not rt.closed:
            was_live_entry = bool(
                (rt.is_entry_pane or rt.operator_chat_owned) and rt.workspace_id and not rt.closed
            )
            async with self.preempt_lock:
                if not rt.closed and (
                    rt.turn_active or rt.has_pending_prompt or self.state == AgentState.RUNNING
                ):
                    self.release_inflight_mailbox_claims()
                    try:
                        with suppress(*TURN_RUNTIME_EXCEPTIONS):
                            await rt.abort_and_archive_turn(reason=effective_reason)
                        did_abort = True
                    finally:
                        with suppress(OSError, ValueError, sqlite3.Error):
                            await self.base_workflow.record_member_turn_usage_async(
                                self,
                                node_ids=self.active_usage_node_ids()
                                or self.temporary_bound_node_ids,
                            )
                        rt.failure = None
                        self._release_aborted_turn_permit()
                        self.clear_prompt_observation_state()
                else:
                    self._release_aborted_turn_permit()
            if (
                did_abort
                and was_live_entry
                and rt.is_entry_pane
                and rt.workspace_id
                and not rt.closed
            ):
                with suppress(*TURN_RUNTIME_EXCEPTIONS):
                    async with rt.lifecycle:
                        await rt.rebind_live_entry_pane(focus=False)
        else:
            self._release_aborted_turn_permit()
        if (
            not self.state.is_terminal
            and not self.state.is_paused_like
            and self.state != self.idle_state
        ):
            with suppress(*TURN_RUNTIME_EXCEPTIONS):
                await self.set_state(self.idle_state)

    # ------------------------------------------------------------------
    # Out-of-band preemption and error recovery
    # ------------------------------------------------------------------

    async def preempt_and_steer(
        self,
        message: str,
        *,
        sender: "BaseAgent | str | None" = None,
        queue_if_idle: bool = True,
        preempt_background_wait: bool = True,
        coalesce_key: str | None = None,
        recipient: str | None = None,
    ) -> bool:
        """Interrupt an active healthy turn out-of-band to inject an urgent factual update.

        Never acquires `self.foreground_turn_lock`. Preserves the active session/thread ID so the
        suspended `wait_for_settle()` continues seamlessly until the steered turn completes. Uses
        two-phase `mailbox.sqlite3` claims (`IN_FLIGHT -> ACKED` on settle, `NACK -> PENDING` on
        fallback/error) so zero urgent steers are ever lost or duplicated.
        """
        cleaned = message.strip()
        if not cleaned:
            raise ValueError("preempt_and_steer requires a non-empty factual message.")
        async with self.preempt_lock:
            if (
                self.base_workflow.shutting_down
                or self.agent_runtime.closed
                or self.state in (AgentState.FAILED, AgentState.RETIRED)
            ):
                return False
            sender_label = self.sender_label(sender)
            if (
                self.state != AgentState.RUNNING
                or self.agent_runtime.step_completed
                or not self.agent_runtime.turn_active
            ):
                if queue_if_idle:
                    self.add_to_inbox(
                        cleaned,
                        sender=sender_label,
                        coalesce_key=coalesce_key,
                        recipient=recipient,
                        delivery=MessageDelivery.PREEMPT_STEER,
                    )
                return False
            if preempt_background_wait:
                self.cancel_active_subagent_tasks(reason="hard preempt_and_steer")
            notice = format_direct_speaker_note(sender_label, cleaned, multi_speaker=False)
            if not self.base_workflow.storage_abandoned:
                await asyncio.to_thread(
                    record_dispatched_turn_sender,
                    self.base_workflow.session_directory,
                    self.workgroup.workgroup_name,
                    self.agent_name,
                    notice,
                    sender_label,
                    step_text=cleaned,
                )
            captured_generation = self.turn_attempt_generation
            claim_token, _ = self.mailbox.claim_message_immediately(
                self.logical_seat_full_name,
                sender=sender_label,
                body=cleaned,
                recipient=recipient or self.get_full_name(),
                delivery=MessageDelivery.PREEMPT_STEER,
                coalesce_key=coalesce_key,
            )
            steered = False
            steer_error: BaseException | None = None
            try:
                if preempt_background_wait:
                    async with asyncio.timeout(self.PREEMPT_SUBAGENT_CANCEL_TIMEOUT_SECONDS):
                        await self.cancel_active_ephemeral_subagents()
                async with asyncio.timeout(self.PREEMPT_RUNTIME_TIMEOUT_SECONDS):
                    steered = await self.agent_runtime.preempt_and_steer(
                        notice,
                        sender=sender_label,
                        preempt_background_wait=preempt_background_wait,
                    )
            except asyncio.CancelledError:
                self.mailbox.nack_messages(claim_token=claim_token, notify=False)
                raise
            except (TimeoutError, *TURN_RUNTIME_EXCEPTIONS) as error:
                steer_error = error
            if steered:
                if self.turn_attempt_generation == captured_generation and (
                    self.state == AgentState.RUNNING or self.agent_runtime.turn_active
                ):
                    self._pending_preempt_steers.append(
                        (captured_generation, sender_label, cleaned, claim_token)
                    )
                    with suppress(OSError, ValueError, sqlite3.Error):
                        await self.base_workflow.record_member_turn_usage_async(
                            self,
                            node_ids=self.active_usage_node_ids() or self.temporary_bound_node_ids,
                        )
                    return True
                can_queue = (
                    not self.base_workflow.shutting_down
                    and self.state not in (AgentState.FAILED, AgentState.RETIRED)
                    and not self.agent_runtime.closed
                )
                if can_queue and queue_if_idle:
                    self.mailbox.nack_messages(claim_token=claim_token)
                    self.on_inbox_message(sender=sender if isinstance(sender, BaseAgent) else None)
                else:
                    self.mailbox.delete_claimed_messages(claim_token)
                with suppress(OSError, ValueError, sqlite3.Error):
                    await self.base_workflow.record_member_turn_usage_async(
                        self,
                        node_ids=self.active_usage_node_ids() or self.temporary_bound_node_ids,
                    )
                return False
            with suppress(OSError, ValueError, sqlite3.Error):
                await self.base_workflow.record_member_turn_usage_async(
                    self,
                    node_ids=self.active_usage_node_ids() or self.temporary_bound_node_ids,
                )
            if steer_error is not None:
                logger.warning(
                    "Could not preempt and steer {} immediately; queued notice for next turn: {}",
                    self.get_full_name(),
                    steer_error,
                )
            else:
                logger.warning(
                    "Could not preempt and steer {} immediately; queued notice for next turn.",
                    self.get_full_name(),
                )
            can_queue = (
                not self.base_workflow.shutting_down
                and self.state not in (AgentState.FAILED, AgentState.RETIRED)
                and not self.agent_runtime.closed
            )
            if can_queue and queue_if_idle:
                self.mailbox.nack_messages(claim_token=claim_token)
                self.on_inbox_message(sender=sender if isinstance(sender, BaseAgent) else None)
            else:
                self.mailbox.delete_claimed_messages(claim_token)
            return False

    async def recover_after_turn_error(
        self,
        error: BaseException,
        *,
        attempt: int,
        limit: int,
        step: str,
        credential_failovers: int = 0,
    ) -> tuple[int, bool, int]:
        """Return `(retry_count, resume_original_dispatch, credential_failovers)`.

        Called by `request_submission` and `run_unstructured_turn` using `TRANSIENT_TURN_RETRY_LIMIT`
        so network recovery stays independent of `--max-attempts`. Enforces minimum backoff floors
        and bounded credential failover caps so pathological errors never spin at zero delay.
        """
        label = (
            f"{self.get_full_name()} ({self.agent_runtime.agent_config.model})"
            if self.agent_runtime.agent_config.model
            else self.get_full_name()
        )
        while True:
            if self.base_workflow.shutting_down or self.state in (
                AgentState.RETIRED,
                AgentState.FAILED,
            ):
                raise error
            detail = str(error).strip() or type(error).__name__
            api_key_mode = self.agent_runtime.session_auth_mode() == "api_key"
            if not api_key_mode and is_model_incompatible_fault(detail):
                (
                    reloaded_compat,
                    all_incompat_msg,
                    quota_blocked_msg,
                ) = await self._try_failover_model_incompatible_profile(
                    detail,
                    allow_failover=credential_failovers < self.MAX_CREDENTIAL_FAILOVER_RETRIES,
                )
                if reloaded_compat:
                    credential_failovers += 1
                    if credential_failovers > 1:
                        await asyncio.sleep(min(5.0, 0.5 * credential_failovers))
                    return max(0, attempt - 1), False, credential_failovers
                if all_incompat_msg:
                    await self.set_state(AgentState.FAILED)
                    raise AgentNonRetryableTurnError(
                        all_incompat_msg,
                        category=TurnErrorCategory.NON_RETRYABLE,
                    ) from error
                if quota_blocked_msg:
                    quota_err = AgentQuotaExhaustedError(
                        quota_blocked_msg,
                        agent=self,
                        category=TurnErrorCategory.QUOTA_EXHAUSTED,
                    )
                    await self.set_state(AgentState.QUOTA_EXHAUSTED)
                    raise quota_err from error
            if not api_key_mode and is_account_forbidden_fault(detail):
                if (
                    credential_failovers < self.MAX_CREDENTIAL_FAILOVER_RETRIES
                    and await self.try_rotate_expired_auth_profile(detail, account_forbidden=True)
                ):
                    credential_failovers += 1
                    if credential_failovers > 1:
                        await asyncio.sleep(min(5.0, 0.5 * credential_failovers))
                    return max(0, attempt - 1), False, credential_failovers
                await self.set_state(AgentState.FAILED)
                raise AgentNonRetryableTurnError(
                    f"Account forbidden/suspended (403) on {label}: {detail}",
                    category=TurnErrorCategory.NON_RETRYABLE,
                ) from error
            is_auth_fault = bool(
                classify_profile_quota_or_auth_fault(detail)[1]
                or (api_key_mode and API_KEY_FORBIDDEN_RE.search(detail))
            )
            if is_auth_fault:
                if (
                    credential_failovers < self.MAX_CREDENTIAL_FAILOVER_RETRIES
                    and await self.try_rotate_expired_auth_profile(detail)
                ):
                    credential_failovers += 1
                    if credential_failovers > 1:
                        await asyncio.sleep(min(5.0, 0.5 * credential_failovers))
                    return max(0, attempt - 1), False, credential_failovers
                self.base_workflow.set_harness_auth_required(self.agent_runtime.harness_name, True)
                if api_key_mode and API_KEY_FORBIDDEN_RE.search(detail):
                    forbidden_err = AgentQuotaExhaustedError(
                        f"API key rejected (403) on {label}: {detail}",
                        agent=self,
                    )
                    await self.set_state(AgentState.QUOTA_EXHAUSTED)
                    raise forbidden_err from error
            typed_error, base_delay = classify_turn_error(
                label,
                error,
                model_verified=self.ensure_model_verified_from_history(),
                configured_model=self.agent_runtime.agent_config.model,
                harness=self.agent_runtime.harness_name,
            )
            if isinstance(typed_error, AgentContextOverflowError):
                raise typed_error from error
            if isinstance(typed_error, AgentQuotaExhaustedError):
                typed_error.agent = self
                can_failover = credential_failovers < self.MAX_CREDENTIAL_FAILOVER_RETRIES
                reloaded_ext = (
                    await self.agent_runtime.try_reload_mid_turn_credentials()
                    if can_failover
                    else False
                )
                if reloaded_ext and not await asyncio.to_thread(self.has_substantive_work_history):
                    try:
                        await self.discard_unsettled_conversation(rebind_entry_pane=True)
                    except TURN_RUNTIME_EXCEPTIONS as exc:
                        logger.debug(
                            "Failed to discard unsettled Turn-1 conversation after mid-turn credential reload for {}: {}",
                            self.get_full_name(),
                            exc,
                        )
                if can_failover and (
                    reloaded_ext
                    or await self.try_switch_quota_exhausted_account_in_place(str(typed_error))
                ):
                    credential_failovers += 1
                    self.post_submission_quota_error = None
                    self.base_workflow.set_harness_auth_required(
                        self.agent_runtime.harness_name, False
                    )
                    if not self.agent_runtime.has_saved_conversation():
                        self.clear_prompt_observation_state()
                    if self.state != AgentState.RUNNING:
                        self.state = self.idle_state
                    logger.info(
                        "Switched credentials in place on {}; continuing {} on the same conversation without retiring.",
                        self.agent_runtime.harness_name,
                        self.get_full_name(),
                    )
                    if credential_failovers > 1:
                        await asyncio.sleep(min(5.0, 0.5 * credential_failovers))
                    return max(0, attempt - 1), False, credential_failovers
                await self.set_state(AgentState.QUOTA_EXHAUSTED)
                raise typed_error from error
            if isinstance(typed_error, AgentNonRetryableTurnError):
                await self.set_state(AgentState.FAILED)
                raise typed_error from error
            if attempt > limit:
                if self.state not in (AgentState.RETIRED, AgentState.FAILED):
                    await self.set_state(self.idle_state)
                self._release_aborted_turn_permit()
                raise typed_error from error

            # Main turn loop burst-429 handling: cool the rate-limited OAuth profile and fail over
            # immediately onto a healthy sibling account (strictly guarding `api_key` & ambient env keys).
            if is_burst_rate_limit_fault(detail):
                burst_harness = normalize_budget_harness_key(self.agent_runtime.harness_name)
                auth_mode = self.agent_runtime.session_auth_mode()
                if burst_harness in ISOLATED_PROFILE_HARNESSES and not is_non_oauth_auth_mode(
                    auth_mode, burst_harness
                ):
                    launched = self.agent_runtime.launched_profile_stamp
                    burst_profile = (
                        launched[0]
                        if (
                            launched is not None
                            and launched[0]
                            and launched[0] != SIGNED_OUT_PROFILE_ID
                        )
                        else self.agent_runtime.resolve_member_oauth_profile_id()
                    )
                    if burst_profile != SIGNED_OUT_PROFILE_ID:
                        burst_model = (
                            self.agent_runtime.model_selection()[0]
                            or self.agent_runtime.agent_config.model
                        )
                        await asyncio.to_thread(
                            record_profile_burst_cooldown,
                            burst_harness,
                            burst_profile,
                            model=burst_model,
                            reason=detail,
                            retry_after_seconds=parse_burst_retry_delay_seconds(detail),
                        )
                        if credential_failovers < self.MAX_CREDENTIAL_FAILOVER_RETRIES:
                            session_dir = (
                                self.agent_scheduler.session_directory
                                or self.agent_runtime.workflow_directory
                            )
                            backup = await asyncio.to_thread(
                                failover_member_oauth_profile,
                                burst_harness,
                                session_dir,
                                self.workgroup.workgroup_name,
                                self.agent_name,
                                exhausted_profile_id=burst_profile,
                                model=burst_model,
                            )
                            if backup is not None:
                                had_work = await asyncio.to_thread(
                                    self.has_substantive_work_history
                                )
                                rt = self.agent_runtime
                                reloaded_burst = False
                                if not had_work:
                                    with suppress(*TURN_RUNTIME_EXCEPTIONS):
                                        await self.discard_unsettled_conversation(
                                            rebind_entry_pane=True,
                                            suppress_errors=False,
                                        )
                                        rt.profile_reload_pending = True
                                        reloaded_burst = await rt.try_reload_mid_turn_credentials()
                                else:
                                    rt.profile_reload_pending = True
                                    with suppress(*TURN_RUNTIME_EXCEPTIONS):
                                        reloaded_burst = await rt.try_reload_mid_turn_credentials()
                                if reloaded_burst:
                                    credential_failovers += 1
                                    if self.state != AgentState.RUNNING:
                                        self.state = self.idle_state
                                    self.base_workflow.publish_agent_states()
                                    logger.info(
                                        "Burst 429 on {} profile {}; switched {} in place to {}.",
                                        burst_harness,
                                        burst_profile,
                                        self.get_full_name(),
                                        backup.profile_id,
                                    )
                                    return max(0, attempt - 1), False, credential_failovers

            effective_base = max(self.MIN_TRANSIENT_BACKOFF_SECONDS, base_delay)
            raw_delay = max(
                effective_base,
                min(self.MAX_TRANSIENT_BACKOFF_SECONDS, effective_base * (2 ** (attempt - 1))),
            )
            delay = max(
                self.MIN_TRANSIENT_BACKOFF_SECONDS,
                raw_delay * random.uniform(0.80, 1.25),
            )
            logger.warning(
                "{agent} transient error during {step} (retry {attempt}/{limit}), retrying in {delay:.1f}s: {error}",
                agent=self.get_full_name(),
                step=step,
                attempt=attempt,
                limit=limit,
                delay=delay,
                error=error,
            )
            await asyncio.sleep(delay)
            if self.base_workflow.shutting_down:
                raise typed_error from error
            is_healthy = await self.agent_runtime.is_healthy()
            if (
                isinstance(error, PromptStartTimeout)
                and is_healthy
                and (
                    self.agent_runtime.last_prompt_accepted
                    or self.agent_runtime.failure is not None
                )
            ):
                # A late start may have already accepted or settled during backoff; read its result once without purging.
                return attempt, True, credential_failovers
            if (
                self.agent_runtime.has_saved_conversation()
                or bool(self.agent_runtime.conversation_files())
            ) and not await asyncio.to_thread(self.has_substantive_work_history):
                await self.discard_unsettled_conversation(rebind_entry_pane=True)
                is_healthy = await self.agent_runtime.is_healthy()
            if is_healthy:
                return attempt, False, credential_failovers
            logger.info(
                "{} control channel disconnected; restarting member runtime",
                self.get_full_name(),
            )
            try:
                reconnected = await self.agent_runtime.reconnect(
                    initial_state=self.idle_state.value
                )
            except TURN_RUNTIME_EXCEPTIONS as reconnect_error:
                if (
                    self.base_workflow.shutting_down
                    or self.state in (AgentState.RETIRED, AgentState.FAILED)
                    or self.agent_runtime.closed
                ):
                    raise reconnect_error from error
                logger.warning(
                    "{} reconnect attempt failed: {}", self.get_full_name(), reconnect_error
                )
                error = reconnect_error
                attempt += 1
                continue
            if not reconnected:
                await self.set_state(AgentState.FAILED)
                raise typed_error from error
            if not self.agent_runtime.has_saved_conversation():
                self.clear_prompt_observation_state()
            self.state = self.idle_state
            return attempt, False, credential_failovers

    def has_substantive_work_history(self) -> bool:
        """Return `True` when this member has executed tools, settled turns, or produced replies."""
        if self._turns_settled_in_window > 0 or self.observed_call_count > 0:
            return True
        if self.step_tool_calls is not None and (
            bool(self.step_tool_calls.successful_tools)
            or self.step_tool_calls.successful_mcp_calls_in_attempt > 0
        ):
            return True
        if self.base_workflow.member_tool_call_counts.get(self.get_full_name(), 0) > 0:
            return True
        return has_substantive_saved_member_work(
            self.base_workflow.session_directory,
            self.workgroup.workgroup_name,
            self.agent_name,
            extra_files=self.agent_runtime.conversation_files(),
        )

    async def try_switch_quota_exhausted_account_in_place(self, reason: str) -> bool:
        """Cool the exhausted account bucket and switch `self` in place onto another healthy pool account.

        Preserves `self.agent_name` across all four CLI backends. Multi-turn conversations keep
        their native `conversation_id` / `session_id` / `thread_id` intact across shared storage,
        while zero-progress Turn-1 shells are purged cleanly so synthetic `429` error stubs never
        pollute the newly bound account's opening turn.
        """
        if (
            self.base_workflow.shutting_down
            or self.agent_runtime.closed
            or self.state in (AgentState.RETIRED, AgentState.FAILED)
        ):
            return False
        target_profile_id = await self.agent_scheduler.try_failover_member_account_in_place(
            self,
            reason=reason,
        )
        attached_parent = getattr(self.base_workflow, "attached_parent", None)
        if attached_parent is not None:
            await attached_parent.agent_scheduler.sync_exhaustion_from(self.agent_scheduler)
        if target_profile_id is None:
            return False
        had_substantive_work = await asyncio.to_thread(self.has_substantive_work_history)
        rt = self.agent_runtime
        if not had_substantive_work:
            try:
                await self.discard_unsettled_conversation(
                    rebind_entry_pane=True,
                    suppress_errors=False,
                )
            except TURN_RUNTIME_EXCEPTIONS:
                return False
            if rt.dormant or rt.has_pending_credential_reload():
                rt.profile_reload_pending = True
                try:
                    reloaded = await rt.try_reload_mid_turn_credentials()
                except TURN_RUNTIME_EXCEPTIONS:
                    return False
                if not reloaded:
                    return False
        else:
            rt.profile_reload_pending = True
            try:
                reloaded = await rt.try_reload_mid_turn_credentials()
            except TURN_RUNTIME_EXCEPTIONS:
                return False
            if not reloaded:
                return False
        self.post_submission_quota_error = None
        self.base_workflow.set_harness_auth_required(rt.harness_name, False)
        self.base_workflow.publish_agent_states()
        return True

    async def _try_failover_model_incompatible_profile(
        self,
        detail: str,
        *,
        allow_failover: bool,
    ) -> tuple[bool, str | None, str | None]:
        """Record per-(profile, model) incompatibility and fail over immediately onto a compatible account.

        Returns `(reloaded_compat, all_incompatible_error, quota_blocked_error)`.
        """
        normalized = normalize_budget_harness_key(self.agent_runtime.harness_name)
        if normalized not in ISOLATED_PROFILE_HARNESSES or is_non_oauth_auth_mode(
            self.agent_runtime.session_auth_mode(), normalized
        ):
            return False, None, None
        launched = self.agent_runtime.launched_profile_stamp
        current_id = (
            launched[0]
            if launched is not None and launched[0] and launched[0] != SIGNED_OUT_PROFILE_ID
            else self.agent_runtime.resolve_member_oauth_profile_id()
        )
        if current_id == SIGNED_OUT_PROFILE_ID:
            return False, None, None
        target_model = (
            self.agent_runtime.model_selection()[0] or self.agent_runtime.agent_config.model
        )
        if not target_model:
            return False, None, None
        session_dir = (
            self.agent_scheduler.session_directory or self.agent_runtime.workflow_directory
        )
        now = time.time()
        await asyncio.to_thread(
            record_profile_model_incompatible,
            normalized,
            current_id,
            target_model,
            reason=detail,
            now=now,
        )
        if allow_failover:
            backup = await asyncio.to_thread(
                failover_member_oauth_profile,
                normalized,
                session_dir,
                self.workgroup.workgroup_name,
                self.agent_name,
                exhausted_profile_id=current_id,
                model=target_model,
                now=now,
            )
            if backup is not None:
                had_work = await asyncio.to_thread(self.has_substantive_work_history)
                rt = self.agent_runtime
                reloaded = False
                if not had_work:
                    with suppress(*TURN_RUNTIME_EXCEPTIONS):
                        await self.discard_unsettled_conversation(
                            rebind_entry_pane=True,
                            suppress_errors=False,
                        )
                        rt.profile_reload_pending = True
                        reloaded = await rt.try_reload_mid_turn_credentials()
                else:
                    rt.profile_reload_pending = True
                    with suppress(*TURN_RUNTIME_EXCEPTIONS):
                        reloaded = await rt.try_reload_mid_turn_credentials()
                if reloaded:
                    if self.state != AgentState.RUNNING:
                        self.state = self.idle_state
                    self.base_workflow.publish_agent_states()
                    logger.info(
                        "Failed over {} from model-incompatible profile '{}' to '{}' for model '{}'.",
                        self.get_full_name(),
                        current_id,
                        backup.profile_id,
                        target_model,
                    )
                    return True, None, None
        enabled = await asyncio.to_thread(
            list_session_enabled_profiles, normalized, session_dir, now=now
        )
        all_incompat, bad_ids = await asyncio.to_thread(
            all_profiles_model_incompatible,
            normalized,
            enabled,
            model=target_model,
            now=now,
        )
        if all_incompat:
            profiles_list = ", ".join(bad_ids)
            return (
                False,
                f"All enabled {normalized} accounts cannot access model '{target_model}' "
                f"(model_incompatible on: {profiles_list}). Switch to a supported model or add "
                f"an account entitled to '{target_model}'.",
                None,
            )
        if enabled:
            return (
                False,
                None,
                f"Profile '{current_id}' cannot access model '{target_model}' and all remaining "
                f"compatible {normalized} accounts are currently quota-exhausted or cooling.",
            )
        return False, None, None

    async def try_rotate_expired_auth_profile(
        self,
        detail: str,
        *,
        account_forbidden: bool = False,
    ) -> bool:
        """Fail over onto a healthy saved account profile when an isolated profile's login expires.

        Handles 7-day OAuth grant expirations (such as Pi `google-ai-ultra` reporting
        `Your Google AI Ultra plan sign-in is no longer valid. Run /login to sign in again.`)
        without wasting 75 seconds retrying the expired directory when healthy backup profiles
        exist in the pool. Records whole-account `"*"` expiration in `account_state.db` (migrating
        all sibling seats sharing that account across every model family) strictly when a healthy
        backup profile takes over; re-authenticating the expired profile clears that marker
        automatically.
        """
        if (
            self.base_workflow.shutting_down
            or self.agent_runtime.closed
            or self.state in (AgentState.RETIRED, AgentState.FAILED)
        ):
            return False
        if self.agent_runtime.session_auth_mode() == "api_key":
            rt = self.agent_runtime
            try:
                reloaded = await rt.try_reload_mid_turn_credentials()
            except TURN_RUNTIME_EXCEPTIONS:
                return False
            if not reloaded:
                return False
            if not await asyncio.to_thread(self.has_substantive_work_history):
                with suppress(*TURN_RUNTIME_EXCEPTIONS):
                    await rt.discard_unsettled_conversation(rebind_entry_pane=True)
                self.clear_prompt_observation_state()
            self.post_submission_quota_error = None
            self.base_workflow.set_harness_auth_required(rt.harness_name, False)
            self.base_workflow.publish_agent_states()
            return True
        normalized = normalize_budget_harness_key(self.agent_runtime.harness_name)
        if normalized not in ISOLATED_PROFILE_HARNESSES or is_non_oauth_auth_mode(
            self.agent_runtime.session_auth_mode(), normalized
        ):
            return False
        launched = self.agent_runtime.launched_profile_stamp
        current_id = (
            launched[0]
            if launched is not None and launched[0] and launched[0] != SIGNED_OUT_PROFILE_ID
            else self.agent_runtime.resolve_member_oauth_profile_id()
        )
        if current_id == SIGNED_OUT_PROFILE_ID:
            return False
        runtime_model = self.agent_runtime.model_selection()[0]
        target_model = runtime_model or self.agent_runtime.agent_config.model
        session_dir = (
            self.agent_scheduler.session_directory or self.agent_runtime.workflow_directory
        )
        now = time.time()
        await asyncio.to_thread(
            record_profile_quota_exhausted,
            normalized,
            current_id,
            model=None,
            runtime_model=None,
            reason=detail,
            resets_at=None,
            auth_expired=not account_forbidden,
            account_forbidden=account_forbidden,
            now=now,
        )
        backup = await asyncio.to_thread(
            failover_member_oauth_profile,
            normalized,
            session_dir,
            self.workgroup.workgroup_name,
            self.agent_name,
            exhausted_profile_id=current_id,
            model=target_model,
            now=now,
        )
        if backup is None:
            await asyncio.to_thread(
                clear_profile_quota_exhaustion,
                normalized,
                current_id,
                exact_key="*",
                max_exhausted_at=now,
                now=now,
            )
            return False
        target_profile_id = backup.profile_id

        for member in tuple(self.agent_scheduler.active_agents):
            if canonical_harness_name(member.agent_runtime.harness_name) == normalized:
                member.agent_runtime.sync_profile_reload_if_needed()
        had_substantive_work = await asyncio.to_thread(self.has_substantive_work_history)
        rt = self.agent_runtime
        if not had_substantive_work:
            try:
                await self.discard_unsettled_conversation(
                    rebind_entry_pane=True,
                    suppress_errors=False,
                )
            except TURN_RUNTIME_EXCEPTIONS:
                return False
            if rt.dormant or rt.has_pending_credential_reload():
                rt.profile_reload_pending = True
                try:
                    reloaded = await rt.try_reload_mid_turn_credentials()
                except TURN_RUNTIME_EXCEPTIONS:
                    return False
                if not reloaded:
                    return False
        else:
            rt.profile_reload_pending = True
            try:
                reloaded = await rt.try_reload_mid_turn_credentials()
            except TURN_RUNTIME_EXCEPTIONS:
                return False
            if not reloaded:
                return False
        self.post_submission_quota_error = None
        self.base_workflow.set_harness_auth_required(rt.harness_name, False)
        if not rt.has_saved_conversation() or not had_substantive_work:
            self.clear_prompt_observation_state()
        if self.state != AgentState.RUNNING:
            self.state = self.idle_state
        self.base_workflow.publish_agent_states()
        logger.info(
            "Rotated {} account from {} to {} after session sign-in expired on {}",
            normalized,
            current_id,
            target_profile_id,
            self.get_full_name(),
        )
        return True

    async def _try_self_heal_local_submission_fault(
        self,
        *,
        reason: str,
        recoveries: int,
        step: str,
        error: BaseException | None = None,
    ) -> bool:
        """Archive or purge a degraded conversation once in place and retry `step` on a fresh Turn 1."""
        if (
            recoveries >= 1
            or self.role_name == "Checker"
            or self.base_workflow.shutting_down
            or self.agent_runtime.closed
            or self.state == AgentState.RETIRED
        ):
            return False
        had_substantive_work = await asyncio.to_thread(self.has_substantive_work_history)
        if self.agent_runtime.operator_chat_owned and (
            had_substantive_work or self.active_step_name is None
        ):
            return False
        if self.state == AgentState.FAILED:
            await self.set_state(AgentState.READY)
        bound_nodes = self.active_usage_node_ids() or self.temporary_bound_node_ids
        if had_substantive_work:
            try:
                self.base_workflow.record_member_turn_usage(self, node_ids=bound_nodes)
            except (OSError, ValueError, sqlite3.Error) as exc:
                logger.debug(
                    "Failed to record member turn usage before local submission self-heal for {}: {}",
                    self.get_full_name(),
                    exc,
                )
        reset_ok = False
        try:
            if had_substantive_work:
                reset_ok = await self.reset_conversation()
            else:
                reset_ok = await self.discard_unsettled_conversation(
                    rebind_entry_pane=True,
                    suppress_errors=False,
                )
        except TURN_RUNTIME_EXCEPTIONS as exc:
            logger.debug(
                "Failed to reset or discard conversation during local submission self-heal for {}: {}",
                self.get_full_name(),
                exc,
            )
        if had_substantive_work:
            try:
                self.base_workflow.record_member_turn_usage(self, node_ids=bound_nodes)
            except (OSError, ValueError, sqlite3.Error) as exc:
                logger.debug(
                    "Failed to record member turn usage after local submission self-heal for {}: {}",
                    self.get_full_name(),
                    exc,
                )
        if not reset_ok and self.agent_runtime.has_saved_conversation() and had_substantive_work:
            await self.set_state(AgentState.FAILED)
            return False
        self.clear_prompt_observation_state()
        if had_substantive_work:
            write_pending_turn1_briefing(
                self.base_workflow.workflow_runtime_directory,
                self.get_full_name(),
                kind="boundary",
                reason=reason,
                role=self.role_name,
                planned=False,
            )
        if self.state == AgentState.RUNNING:
            await self.set_state(AgentState.READY)
        logger.warning(
            "{agent} hit conversation-local step fault during {step} ({reason}); "
            "retrying once in a fresh Turn-1 conversation{detail}.",
            agent=self.get_full_name(),
            step=step,
            reason=reason,
            detail=f": {error}" if error is not None else "",
        )
        return True

    async def try_recover_missing_native_session(
        self,
        error: BaseException,
        *,
        recoveries: int,
        had_saved_conversation: bool,
        step: str,
    ) -> bool:
        """Archive or purge a missing/cross-profile native session once and continue."""
        if (
            recoveries >= 1
            or not had_saved_conversation
            or not is_missing_native_session_error(error)
            or self.base_workflow.shutting_down
            or self.state in (AgentState.RETIRED, AgentState.FAILED)
        ):
            return False
        had_substantive_work = await asyncio.to_thread(self.has_substantive_work_history)
        bound_nodes = self.active_usage_node_ids() or self.temporary_bound_node_ids
        if had_substantive_work:
            try:
                self.base_workflow.record_member_turn_usage(self, node_ids=bound_nodes)
            except (OSError, ValueError, sqlite3.Error) as exc:
                logger.debug(
                    "Failed to record member turn usage before missing-session self-heal for {}: {}",
                    self.get_full_name(),
                    exc,
                )
        reset_ok = False
        try:
            if had_substantive_work:
                reset_ok = await self.reset_conversation(allow_operator_chat_reset=True)
            else:
                reset_ok = await self.discard_unsettled_conversation(
                    rebind_entry_pane=True,
                    suppress_errors=False,
                )
        except TURN_RUNTIME_EXCEPTIONS as exc:
            logger.debug(
                "Failed to reset or discard conversation during missing-session self-heal for {}: {}",
                self.get_full_name(),
                exc,
            )
        if had_substantive_work:
            try:
                self.base_workflow.record_member_turn_usage(self, node_ids=bound_nodes)
            except (OSError, ValueError, sqlite3.Error) as exc:
                logger.debug(
                    "Failed to record member turn usage after missing-session self-heal for {}: {}",
                    self.get_full_name(),
                    exc,
                )
        if not reset_ok and self.agent_runtime.has_saved_conversation() and had_substantive_work:
            return False
        self.clear_prompt_observation_state()
        if had_substantive_work and self.role_name != "Checker":
            write_pending_turn1_briefing(
                self.base_workflow.workflow_runtime_directory,
                self.get_full_name(),
                kind="boundary",
                reason="missing_native_conversation_recovery",
                role=self.role_name,
                planned=False,
            )
        if self.state == AgentState.RUNNING:
            await self.set_state(AgentState.READY)
        logger.warning(
            "{agent} saved conversation is unavailable under the active profile during {step}; "
            "continuing on a fresh conversation: {error}",
            agent=self.get_full_name(),
            step=step,
            error=error,
        )
        return True

    async def try_recover_context_overflow(
        self,
        overflow_error: AgentContextOverflowError,
        *,
        recoveries: int,
        step: str,
    ) -> bool:
        """Rotate to a fresh conversation on context overflow up to `CONTEXT_OVERFLOW_RECOVERY_LIMIT`."""
        can_rotate = (
            recoveries < self.CONTEXT_OVERFLOW_RECOVERY_LIMIT
            and not self.base_workflow.shutting_down
            and (not self.agent_runtime.operator_chat_owned or self.active_step_name is not None)
            and self.state not in (AgentState.RETIRED, AgentState.FAILED)
        )
        if can_rotate:
            reset_ok = False
            with suppress(*TURN_RUNTIME_EXCEPTIONS):
                reset_ok = await self.reset_conversation(allow_operator_chat_reset=True)
            if reset_ok:
                write_pending_turn1_briefing(
                    self.base_workflow.workflow_runtime_directory,
                    self.get_full_name(),
                    kind="overflow",
                    reason="context_overflow",
                    role=self.role_name,
                    planned=False,
                )
                if self.state == AgentState.RUNNING:
                    await self.set_state(AgentState.READY)
                logger.warning(
                    "{agent} hit context window overflow during {step} (rotation {attempt}/{limit}); "
                    "reset conversation and retrying with on-disk handoff: {error}",
                    agent=self.get_full_name(),
                    step=step,
                    attempt=recoveries + 1,
                    limit=self.CONTEXT_OVERFLOW_RECOVERY_LIMIT,
                    error=overflow_error,
                )
                return True
        await self.set_state(AgentState.FAILED)
        return False

    def restore_overflow_inbox(self, dispatched_inbox_for_overflow: list[InboxMessage]) -> None:
        """Return `IN_FLIGHT` mailbox notices consumed by an overflowed/failed turn back to `PENDING`."""
        self._nack_active_mailbox_claims()
        if dispatched_inbox_for_overflow:
            for entry in dispatched_inbox_for_overflow:
                if not entry.get("claim_token"):
                    self.mailbox.enqueue_message(
                        self.logical_seat_full_name,
                        sender=str(entry.get("sender") or "workflow"),
                        body=str(entry.get("message") or ""),
                        recipient=str(entry.get("recipient") or self.get_full_name()),
                        coalesce_key=(
                            str(entry["coalesce_key"]).strip()
                            if isinstance(entry.get("coalesce_key"), str)
                            and str(entry["coalesce_key"]).strip()
                            else None
                        ),
                        notify=False,
                    )
            dispatched_inbox_for_overflow.clear()
        self.last_dispatched_inbox.clear()
        self.last_dispatched_compaction_reanchor = False

    def finalize_foreground_turn(
        self,
        step: str,
        active_generation: int,
        *,
        expected: ExpectedToolCalls | None = None,
    ) -> None:
        """Disarm active step tools, NACK any unconsumed claims, flush usage, and clear step."""
        self._nack_pending_preempt_steers(generation=active_generation)
        self._nack_active_mailbox_claims()
        if (
            expected is not None
            and (calls := self.active_step_calls) is not None
            and calls.expected is expected
        ):
            calls.outcome = "interrupted"
            self.step_tool_calls = None
        self.base_workflow.record_member_turn_usage(
            self, node_ids=self.active_usage_node_ids() or self.temporary_bound_node_ids
        )
        if self.active_step_name == step:
            self.active_step_name = None
            self.base_workflow.publish_agent_states()

    # ------------------------------------------------------------------
    # Active-work spans, subagent slots, runtime tool sync, and lifecycle
    # ------------------------------------------------------------------

    def _refresh_runtime_tool_tuple(self) -> None:
        """Recompute `self.agent_runtime.tools` from core, optional `delegate_subagent`, and extra tools."""
        delegate_tuple = (
            (self._delegate_subagent_observed,)
            if self._delegate_subagent_observed is not None
            else ()
        )
        self.agent_runtime.tools = (
            *self.core_observed_tools,
            *delegate_tuple,
            *self._extra_observed_tools,
        )

    def sync_delegate_subagent_tool(self, *, initial: bool = False) -> bool:
        """Mount `delegate_subagent` once at seat initialization and keep toolset frozen mid-session."""
        if not initial:
            return False
        core_names = {tool.__name__ for tool in self.core_tools}
        if delegate_subagent.__name__ in core_names:
            return False
        if (
            not self.should_mount_delegate_subagent()
            or self._delegate_subagent_observed is not None
        ):
            return False
        observed = self.observe_tool_submission(register_agent_tool(delegate_subagent, caller=self))
        self.agent_runtime.tool_mcp.add_tool(observed, structured_output=True)
        self._delegate_subagent_observed = observed
        self._refresh_runtime_tool_tuple()
        return False

    def sync_extra_role_tools(
        self,
        extra_tools: Sequence[AgentTool],
        *,
        initial: bool = False,
    ) -> bool:
        """Install or hot-replace workflow `extra_role_tools` on this member's `MCPServer`."""
        core_names = {tool.__name__ for tool in self.core_tools} | {delegate_subagent.__name__}
        selected: dict[str, AgentTool] = {}
        for tool in extra_tools:
            if not callable(tool):
                continue
            name = getattr(tool, "__name__", "")
            if not name or name in core_names:
                logger.warning(
                    "Skipping extra role tool {!r} on {} (empty or shadows core role tool).",
                    name,
                    self.get_full_name(),
                )
                continue
            selected[name] = tool

        fingerprints = tuple(
            (
                name,
                str(inspect.signature(tool)),
                inspect.getdoc(tool) or "",
            )
            for name, tool in selected.items()
        )
        from mcp.server.mcpserver.exceptions import ToolError

        server = self.agent_runtime.tool_mcp
        for prior_name in self.extra_tool_names:
            with suppress(ToolError, KeyError, ValueError):
                server.remove_tool(prior_name)
        extra_observed: list[AgentTool] = []
        for tool in selected.values():
            observed = self.observe_tool_submission(tool)
            server.add_tool(observed, structured_output=True)
            extra_observed.append(observed)

        self.extra_tool_names = frozenset(selected)
        self._extra_observed_tools = tuple(extra_observed)
        self._refresh_runtime_tool_tuple()
        changed = fingerprints != self.extra_tool_fingerprints
        self.extra_tool_fingerprints = fingerprints
        if not initial and changed:
            if not self.agent_runtime.dormant and not self.agent_runtime.is_entry_pane:
                self.pending_tool_refresh = True
            self.agent_runtime.refresh_agent_config()
            return True
        return False

    def sync_accessible_directories(self) -> None:
        """Refresh `self.agent_runtime` accessible directory roots when target workspaces change."""
        self.agent_runtime.set_extra_directories(self.extra_accessible_directories())

    def sync_mounted_skills(self) -> bool:
        """Refresh `self.agent_runtime.skill_directories` and notify `refresh_agent_config()` on drift."""
        new_dirs = self.mounted_skill_directories()
        if self.agent_runtime.skill_directories == new_dirs:
            return False
        self.agent_runtime.skill_directories = new_dirs
        self.agent_runtime.refresh_agent_config()
        return True

    def update_system_prompt(self, system_prompt: str) -> None:
        """Freeze `system_prompt` permanently at conversation birth without diff-patching resumed runs.

        On a brand-new conversation (`not has_saved_conversation()`), sets `self.system_prompt` and
        `self.agent_runtime.system_prompt_text`. Once a conversation is saved on disk (including
        across `forersi resume`), preserves the persisted prefix byte-for-byte without mutating it
        or injecting line-set diff fragments into user prompts.
        """
        if self.agent_runtime.has_saved_conversation():
            if self.system_prompt is None or self.agent_runtime.system_prompt_text is None:
                disk_prefix = self.agent_runtime.read_persisted_system_prompt_prefix()
                frozen_prefix = disk_prefix if disk_prefix is not None else system_prompt
                if self.system_prompt is None:
                    self.system_prompt = frozen_prefix
                if self.agent_runtime.system_prompt_text is None:
                    self.agent_runtime.system_prompt_text = frozen_prefix
            return
        if (
            self.system_prompt == system_prompt
            and self.agent_runtime.system_prompt_text == system_prompt
        ):
            return
        self.system_prompt = system_prompt
        self.agent_runtime.system_prompt_text = system_prompt
        self.agent_runtime.refresh_agent_config()

    system_template_dir: ClassVar[str | None] = None

    def extra_system_prompt_context(self) -> dict[str, Any]:
        """Return role-specific template variables merged into `<role>/system.j2`."""
        return {}

    def refresh_system_prompt(self, *, exploration_id: str | None = None) -> None:
        """Render `common/system.j2` + `<role>/system.j2` across active workflow/overlay prompt roots."""
        from forersi.utils.prompt_renderer import merge_prompts

        workflow = self.base_workflow
        template_dir = self.system_template_dir or role_snake_name(self.role_name)
        base_ctx: dict[str, Any] = {"role_name": self.role_name}
        role_ctx: dict[str, Any] = {
            **base_ctx,
            "mounted_skills": (),
            "mounted_knowledge": (),
            "mounted_knowledge_slices": (),
        }
        desired_skill_dirs = self.mounted_skill_directories()
        if self.agent_runtime.skill_directories != desired_skill_dirs:
            self.agent_runtime.skill_directories = desired_skill_dirs
            self.agent_runtime.refresh_agent_config()
        if self.role_name != "Checker":
            role_ctx["member_specialty"] = self.specialty
            if self.mounts_session_skills:
                role_ctx["mounted_skills"] = self.mounted_skills()
            if self.mounts_session_knowledge:
                kb_fn = getattr(workflow, "target_knowledge_store", None)
                kb_store = (
                    kb_fn() if callable(kb_fn) else getattr(workflow, "knowledge_store", None)
                )
                if kb_store is not None:
                    role_ctx.update(self.seat_prompt_knowledge_context(kb_store))
                else:
                    role_ctx["mounted_knowledge"] = self.mounted_knowledge()
        role_ctx.update(self.extra_system_prompt_context())
        self.update_system_prompt(
            merge_prompts(
                [
                    workflow.render_role_prompt(
                        "common/system.j2",
                        base_ctx,
                        exploration_id=exploration_id,
                    ),
                    workflow.render_role_prompt(
                        f"{template_dir}/system.j2",
                        role_ctx,
                        exploration_id=exploration_id,
                    ),
                ]
            )
        )

    @asynccontextmanager
    async def acquire_subagent_slot(
        self,
        *,
        wait_timeout: float | None = None,
    ) -> AsyncGenerator[None]:
        """Enforce `max_subagents` dynamically across concurrent `delegate_subagent` calls."""
        from mcp.server.mcpserver.exceptions import ToolError

        from forersi.utils.process import shield_async_cleanup

        deadline = (time.monotonic() + float(wait_timeout)) if wait_timeout is not None else None
        async with self.subagent_condition:
            while True:
                if self.base_workflow.shutting_down or self.agent_runtime.closed:
                    raise ToolError(
                        f"Cannot acquire subagent slot for {self.get_full_name()}: "
                        "workflow or agent runtime is shutting down."
                    )
                limit = self.agent_runtime.agent_config.max_subagents
                if limit is not None and limit <= 0:
                    raise ToolError(
                        f"Subagents are disabled for {self.get_full_name()} (max_subagents=0)."
                    )
                effective_limit = self.effective_max_subagents()
                if (
                    self.active_ephemeral_subagents + self.agent_runtime.native_active_subagents()
                ) < effective_limit:
                    self.active_ephemeral_subagents += 1
                    break
                step_wait = 0.5
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0.0:
                        raise ToolError(
                            f"Timed out waiting for a free subagent slot on {self.get_full_name()} "
                            f"after {wait_timeout:.1f}s."
                        )
                    step_wait = min(step_wait, remaining)
                with suppress(TimeoutError):
                    await asyncio.wait_for(self.subagent_condition.wait(), timeout=step_wait)
        self.base_workflow.publish_agent_states()
        try:
            yield
        finally:

            async def _release_slot() -> None:
                async with self.subagent_condition:
                    self.active_ephemeral_subagents = max(0, self.active_ephemeral_subagents - 1)
                    self.subagent_condition.notify_all()
                self.base_workflow.publish_agent_states()

            await shield_async_cleanup(_release_slot())

    @contextmanager
    def track_step_active_work(self) -> Generator[None]:
        """Open or reuse the in-memory activity-slice tracker across validation retries."""
        owns_scope = self.active_turn_work is None
        if owns_scope:
            self.active_turn_work = TurnActiveWorkTracker()
        try:
            yield
        finally:
            if owns_scope:
                self.active_turn_work = None

    @contextmanager
    def track_turn_active_work(self) -> Generator[None]:
        """Bracket one active native turn attempt for live status and `activity.jsonl`."""
        created_local = self.active_turn_work is None
        if created_local:
            self.active_turn_work = TurnActiveWorkTracker()
        self.begin_turn_active_work_attempt()
        try:
            yield
        finally:
            try:
                self.end_turn_active_work_attempt()
            finally:
                if created_local:
                    self.active_turn_work = None

    def begin_turn_active_work_attempt(self) -> None:
        """Open lightweight in-memory activity tracking at the start of an LLM turn attempt."""
        tracker = self.active_turn_work
        if tracker is None:
            return
        self.turn_recorded_intervention = False
        tracker.begin_attempt(
            self.base_workflow,
            self.resolved_active_work_node_ids(),
        )
        self.base_workflow.publish_agent_states()

    def sync_turn_active_work_bindings(self) -> None:
        """Update in-memory activity slices whenever a tool changes node bindings mid-turn."""
        if self.active_turn_work is not None:
            self.active_turn_work.sync_bindings(
                self.base_workflow,
                self.resolved_active_work_node_ids(),
            )
            self.base_workflow.publish_agent_states()

    def end_turn_active_work_attempt(self) -> None:
        """Close the active turn attempt and append slices to `runtime/activity.jsonl`."""
        tracker = self.active_turn_work
        if tracker is None or not tracker.attempt_active:
            return
        started_clock, ended_clock = tracker.end_attempt(
            self.base_workflow,
            self.resolved_active_work_node_ids(),
        )
        slices = tracker.drain_activity_slices()
        pre_clock_total = sum(slice_pre_clock for _, _, _, slice_pre_clock in slices)
        self.accumulated_turn_seconds += (
            max(0.0, float(ended_clock) - float(started_clock)) + pre_clock_total
        )
        step_name = self.active_step_name or ""
        was_intervention = self.turn_recorded_intervention
        for slice_node_ids, slice_start, slice_end, slice_pre_clock in slices:
            self.base_workflow.record_member_activity_span(
                self,
                step=step_name,
                node_ids=slice_node_ids,
                started_clock=slice_start,
                ended_clock=slice_end,
                pre_clock_seconds=slice_pre_clock,
                is_intervention=was_intervention,
            )
            clean_pre_clock = (
                max(0.0, float(slice_pre_clock)) if math.isfinite(float(slice_pre_clock)) else 0.0
            )
            emitted_duration = max(0.0, float(slice_end) - float(slice_start)) + clean_pre_clock
            if emitted_duration > 0.0:
                emitted_node_ids = tuple(dict.fromkeys(nid for nid in slice_node_ids if nid))
                self.base_workflow.on_turn_active_work_committed(
                    self,
                    node_ids=emitted_node_ids,
                    duration_seconds=emitted_duration,
                    step=step_name,
                )

    def observe_turn_prompt_tokens(
        self,
        current_prompt_tokens: int,
        *,
        compaction_events: int | None = None,
        call_count: int | None = None,
        conversation_key: str | None = None,
    ) -> bool:
        """Detect harness-agnostic context compaction across single calls and multi-tool steps."""
        detected = observe_agent_prompt_tokens(
            self,
            current_prompt_tokens,
            compaction_events=compaction_events,
            call_count=call_count,
            conversation_key=conversation_key,
        )
        if compaction_events is not None and not self._in_workflow_turn_wait:
            self._turn_compaction_baseline = self.observed_compaction_events
            self._stream_compactions_in_turn = 0
        return detected

    def _on_runtime_compaction_completed(self) -> None:
        """Record an event-driven native compaction during active workflow turns without double-counting."""
        if not self._in_workflow_turn_wait:
            return
        self._stream_compactions_in_turn += 1
        self.compaction_detected_since_last_step = True
        target_events = self._turn_compaction_baseline + self._stream_compactions_in_turn
        if target_events > self.observed_compaction_events:
            self.observed_compaction_events = target_events
            self.last_observed_prompt_tokens = 0
            self.peak_prompt_tokens = 0

    def _on_runtime_prompt_usage_observed(self, prompt_tokens: int) -> None:
        """Record an event-driven prompt-token watermark directly from a native stream frame."""
        if prompt_tokens > 0:
            self.observe_turn_prompt_tokens(
                prompt_tokens,
                conversation_key=self.observed_conversation_key or None,
            )

    def ensure_model_verified_from_history(self) -> bool:
        """Return `self.model_verified`, hydrating from saved on-disk member usage across resumes first."""
        if self.model_verified:
            return True
        if self.agent_runtime.has_saved_member(
            self.base_workflow.session_directory,
            self.workgroup.workgroup_name,
            self.agent_name,
        ):
            self.base_workflow.hydrate_member_prompt_trace(self)
        return self.model_verified

    def seed_active_prompt_trace(
        self,
        *,
        latest_prompt_tokens: int,
        peak_prompt_tokens: int,
        compaction_events: int,
        call_count: int = 0,
        conversation_key: str,
    ) -> None:
        """Hydrate active-conversation prompt metrics from disk after `forersi resume`."""
        if (
            self.last_observed_prompt_tokens > 0
            or self.observed_compaction_events > 0
            or self.observed_call_count > 0
        ):
            return
        self.observed_conversation_key = conversation_key
        self.last_observed_prompt_tokens = max(0, latest_prompt_tokens)
        self.peak_prompt_tokens = max(self.last_observed_prompt_tokens, peak_prompt_tokens)
        self.observed_compaction_events = max(0, compaction_events)
        self.last_reanchored_compaction_events = 0
        self._turn_compaction_baseline = self.observed_compaction_events
        self._stream_compactions_in_turn = 0
        if self.observed_compaction_events > 0:
            self.compaction_detected_since_last_step = True
        self.observed_call_count = max(0, call_count)
        if call_count > 0 or latest_prompt_tokens > 0 or compaction_events > 0:
            self._turns_settled_in_window = max(self._turns_settled_in_window, max(1, call_count))

    def consume_compaction_notice(self) -> bool:
        """Return whether context compaction occurred since the previous step and clear the flag."""
        was_compacted = self.compaction_detected_since_last_step
        self.compaction_detected_since_last_step = False
        return was_compacted

    def _hydrate_prompt_trace_if_unobserved(self) -> None:
        """Hydrate persisted prompt-token and compaction counts from disk once on resumed seats."""
        if (
            self.last_observed_prompt_tokens == 0
            and self.observed_compaction_events == 0
            and self.observed_call_count == 0
            and self.agent_runtime.has_saved_conversation()
        ):
            self.base_workflow.hydrate_member_prompt_trace(self)

    def evaluate_window_lifecycle_decision(self) -> WindowLifecycleDecision:
        """Evaluate the 4-compaction 55% (force 5) rotation rule for stateful non-Explorer roles."""
        self._hydrate_prompt_trace_if_unobserved()
        return evaluate_window_lifecycle(
            latest_prompt_tokens=self.last_observed_prompt_tokens,
            compaction_events=self.observed_compaction_events,
            auto_compact_tokens=self.agent_runtime.effective_auto_compact_tokens(),
        )

    def evaluate_explorer_reflect_rotation_decision(self) -> WindowLifecycleDecision:
        """Evaluate Explorer's `REFLECT`-entry fresh-brain rule (`compaction_events >= 3`)."""
        self._hydrate_prompt_trace_if_unobserved()
        return evaluate_explorer_reflect_lifecycle(
            compaction_events=self.observed_compaction_events,
        )

    def can_retire_if_over_quota(self) -> bool:
        """Return whether this agent is idle, non-entry, and over its current scheduler quota."""
        if (
            self.base_workflow.shutting_down
            or self.is_starting
            or self.agent_runtime.operator_chat_owned
            or self.agent_runtime.is_entry_pane
            or self.foreground_turn_lock.locked()
            or self.agent_runtime.turn_active
            or self.state == AgentState.RUNNING
            or self.state.is_paused_like
            or self.state.is_terminal
        ):
            return False
        return self.agent_scheduler.is_agent_over_quota(self)

    async def retire_if_over_quota(self) -> bool:
        """Retire and discard this agent at an idle turn boundary when its scheduler slot is over quota.

        Never interrupts an active foreground turn (`foreground_turn_lock` or `turn_active`) and
        never retires the user-facing entry `Coordinator`. Returns `True` when this member was
        retired and removed from its `Workgroup` so the caller can spawn a replacement on the
        updated backend or model.
        """
        if not self.can_retire_if_over_quota():
            return False
        logger.info(
            "Retiring idle over-quota agent {} ({}/{}) after live role allocation update.",
            self.get_full_name(),
            self.agent_runtime.harness_name,
            self.agent_runtime.agent_config.model or "default",
        )
        await self.workgroup.discard_member(self, forget_saved_name=True)
        return True

    async def set_state(self, state: AgentState) -> None:
        """Transition `self.state` and update the agent's status and step badges in the terminal sidebar."""
        if self.state != state:
            self.state = state
            if not self.base_workflow.storage_abandoned and not self.agent_runtime.closed:
                from forersi.agent_runtimes.usage.saved_transcript import (
                    count_member_tool_calls,
                )

                with suppress(OSError, ValueError):
                    steps = await asyncio.to_thread(
                        count_member_tool_calls,
                        self.base_workflow.session_directory,
                        self.workgroup.workgroup_name,
                        self.agent_name,
                        active_files=self.agent_runtime.conversation_files(),
                    )
                    self.agent_runtime.desired_pane_tool_calls = steps
                    self.base_workflow.member_tool_call_counts[self.get_full_name()] = steps
            self.base_workflow.publish_agent_states()
            eff_state = self.base_workflow.effective_sidebar_state(self)
            await self.agent_runtime.publish_agent_state_to_pane(
                eff_state,
                wait_target=self.base_workflow.effective_sidebar_wait_target(self, eff_state),
            )

    def promote_paused_entry_state(self) -> None:
        """Promote a dormant standby entry agent (`PAUSED`/`QUOTA_EXHAUSTED`/`FAILED`/`RETIRED`/`auth_required`) to `READY` when woken."""
        state_changed = self.state in (
            AgentState.PAUSED,
            AgentState.QUOTA_EXHAUSTED,
            AgentState.FAILED,
            AgentState.RETIRED,
        )
        prior_auth = set(self.base_workflow.auth_required_harnesses)
        if state_changed:
            self.state = AgentState.READY
            self.post_submission_quota_error = None
        self.base_workflow.set_harness_auth_required(
            self.agent_runtime.harness_name,
            False,
        )
        auth_changed = self.base_workflow.auth_required_harnesses != prior_auth
        if state_changed and not auth_changed:
            self.base_workflow.publish_agent_states()
        if (state_changed or auth_changed) and self.on_entry_activated is not None:
            self.on_entry_activated()

    async def reset_conversation(
        self,
        *,
        allow_operator_chat_reset: bool = False,
        preserve_heritage: bool = True,
        clear_pending_briefing: bool | None = None,
        rebind_entry_pane: bool = True,
        before_rebind: Callable[[], Awaitable[None]] | None = None,
    ) -> bool:
        """Archive and reset this member's native conversation."""
        self.pending_tool_refresh = False
        if (
            self.state in (AgentState.RETIRED, AgentState.FAILED)
            or (self.agent_runtime.operator_chat_owned and not allow_operator_chat_reset)
            or self.agent_runtime.closed
        ):
            return False
        await self.cancel_active_ephemeral_subagents()
        pre_reset_files = self.agent_runtime.conversation_files()
        heritage_persisted = False

        async def _persist_heritage_once() -> None:
            nonlocal heritage_persisted
            if (
                heritage_persisted
                or not preserve_heritage
                or self.role_name == "Checker"
                or self.base_workflow.storage_abandoned
            ):
                return
            heritage_persisted = True
            from forersi.workflow_runtimes.handoffs.history import persist_rotation_seat_heritage

            try:
                await asyncio.to_thread(
                    persist_rotation_seat_heritage,
                    self,
                    extra_transcript_files=pre_reset_files,
                )
            except (OSError, sqlite3.Error, ValueError) as exc:
                logger.debug(
                    "Failed to persist pre-reset seat heritage for {}: {}",
                    self.get_full_name(),
                    exc,
                )

        async def _atomic_before_rebind() -> None:
            await _persist_heritage_once()
            if before_rebind is not None:
                await before_rebind()

        reset = await self.agent_runtime.reset_conversation(
            rebind_entry_pane=rebind_entry_pane,
            before_rebind=(
                _atomic_before_rebind if (before_rebind is not None or preserve_heritage) else None
            ),
        )
        if reset or pre_reset_files:
            await _persist_heritage_once()
        self.collect_undelivered_messages()
        should_clear_briefing = (
            (not preserve_heritage) if clear_pending_briefing is None else clear_pending_briefing
        )
        if reset:
            if should_clear_briefing:
                clear_pending_turn1_briefing(
                    self.base_workflow.workflow_runtime_directory,
                    self.get_full_name(),
                )
            self.clear_prompt_observation_state()
            self.agent_runtime.live_model_selection = None
        if reset or not self.agent_runtime.has_saved_conversation():
            switched = await self.apply_pending_seat_account_switch()
            if reset and not switched:
                self.base_workflow.publish_agent_states()
        return reset

    def _seal_discarded_usage_snapshot(self, live_member: MemberUsage | None) -> None:
        """Seal quiescent Turn-1 spend into `UsageLedger` strictly after unsettled files are purged."""
        bound_nodes = self.active_usage_node_ids() or self.temporary_bound_node_ids
        self.base_workflow.seal_discarded_member_usage(
            self,
            live_member=live_member,
            node_ids=bound_nodes,
        )

    async def discard_unsettled_conversation(
        self,
        *,
        rebind_entry_pane: bool = True,
        suppress_errors: bool = True,
    ) -> bool:
        """Stop CLI, read quiescent Turn-1 usage, purge unsettled files, and seal iff purged."""
        discarded = False
        try:
            discarded = await self.agent_runtime.discard_unsettled_conversation(
                rebind_entry_pane=rebind_entry_pane
            )
        except TURN_RUNTIME_EXCEPTIONS as exc:
            if not suppress_errors:
                raise
            logger.debug(
                "Failed to discard unsettled conversation for {}: {}",
                self.get_full_name(),
                exc,
            )
        finally:
            self.clear_prompt_observation_state()
            self.agent_runtime.live_model_selection = None
        return discarded

    def _commit_delivered_operator_intent(self) -> None:
        """Latch the accepted integer `operator_intent.md` revision in memory."""
        if self.last_dispatched_operator_intent_rev >= 0:
            self.delivered_operator_intent_rev = self.last_dispatched_operator_intent_rev
            self.last_dispatched_operator_intent_rev = -1

    def clear_prompt_observation_state(self) -> None:
        """Reset per-conversation prompt token, compaction, intent-revision, and handoff watermarks."""
        self.last_observed_prompt_tokens = 0
        self.peak_prompt_tokens = 0
        self.observed_compaction_events = 0
        self.last_reanchored_compaction_events = 0
        self._turn_compaction_baseline = 0
        self._stream_compactions_in_turn = 0
        self.observed_call_count = 0
        self.observed_conversation_key = ""
        self._turns_settled_in_window = 0
        self.compaction_detected_since_last_step = False
        self.last_dispatched_compaction_reanchor = False
        self.last_dispatched_handoff = False
        self.delivered_operator_intent_rev = -1
        self.last_dispatched_operator_intent_rev = -1

    async def refresh_tools_if_needed(self) -> bool:
        """Reconnect the live CLI in place when MCP tools, runtime config, or account profile changed."""
        self.agent_runtime.sync_profile_reload_if_needed()
        profile_reload_pending = self.agent_runtime.profile_reload_pending
        config_restart_pending = self.agent_runtime.config_restart_pending
        if (
            not self.pending_tool_refresh
            and not config_restart_pending
            and not profile_reload_pending
        ):
            return False
        if (
            self.state in (AgentState.RETIRED, AgentState.FAILED)
            or self.agent_runtime.closed
            or self.agent_runtime.dormant
        ):
            self.pending_tool_refresh = False
            if self.agent_runtime.dormant or self.agent_runtime.closed:
                self.agent_runtime.acknowledge_profile_reload()
            return False
        if self.agent_runtime.is_entry_pane:
            if not profile_reload_pending:
                self.pending_tool_refresh = False
                self.agent_runtime.config_restart_pending = False
                return False
            if self.agent_runtime.turn_active:
                return False
        if (
            config_restart_pending
            and not self.pending_tool_refresh
            and await self.agent_runtime.is_healthy()
        ):
            # Respect each runtime's own idle-boundary guard (`is_healthy()` checks no in-flight turn).
            return False
        self.pending_tool_refresh = False
        allow_fresh_idle = profile_reload_pending and not self.agent_runtime.turn_active
        if (
            not allow_fresh_idle
            and not self.agent_runtime.has_saved_conversation()
            and self.agent_runtime.last_prompt_accepted
        ):
            if profile_reload_pending:
                self.agent_runtime.acknowledge_profile_reload()
            return False
        with suppress(*TURN_RUNTIME_EXCEPTIONS):
            reconnected = await self.agent_runtime.reconnect(initial_state=self.state.value)
            if reconnected:
                self.agent_runtime.acknowledge_profile_reload()
                logger.info(
                    "{} reconnected in place to apply updated tools or runtime config while preserving conversation",
                    self.get_full_name(),
                )
            return reconnected
        return False

    def needs_boundary_seat_account_switch(self) -> bool:
        """Return `True` when a deferred explicit UI/CLI seat assignment awaits a clean boundary."""
        runtime = self.agent_runtime
        if (
            runtime.closed
            or self.base_workflow.shutting_down
            or self.state in (AgentState.RETIRED, AgentState.FAILED)
        ):
            return False
        normalized = normalize_budget_harness_key(runtime.harness_name)
        if normalized not in ISOLATED_PROFILE_HARNESSES or is_non_oauth_auth_mode(
            runtime.session_auth_mode(), normalized
        ):
            return False
        model = runtime.model_selection()[0] or runtime.agent_config.model
        return has_pending_seat_assignment_switch(
            normalized,
            runtime.workflow_directory,
            self.workgroup.workgroup_name,
            self.agent_name,
            default_model=model,
        )

    async def apply_pending_seat_account_switch(self) -> bool:
        """Apply any deferred seat-account assignment in place while preserving conversation ID."""
        runtime = self.agent_runtime
        if (
            runtime.closed
            or self.base_workflow.shutting_down
            or self.state in (AgentState.RETIRED, AgentState.FAILED)
        ):
            return False
        model = runtime.model_selection()[0] or runtime.agent_config.model
        non_oauth = is_non_oauth_auth_mode(runtime.session_auth_mode(), runtime.harness_name)
        pending_pin = (
            False
            if non_oauth
            else has_pending_seat_assignment_switch(
                runtime.harness_name,
                runtime.workflow_directory,
                self.workgroup.workgroup_name,
                self.agent_name,
                default_model=model,
            )
        )
        if not pending_pin and not runtime.has_pending_credential_reload():
            return False
        if not non_oauth:
            await asyncio.to_thread(
                bind_member_session_oauth_lease,
                runtime.harness_name,
                runtime.workflow_directory,
                self.workgroup.workgroup_name,
                self.agent_name,
                default_model=model,
            )
        had_substantive_work = await asyncio.to_thread(self.has_substantive_work_history)
        purged_stub = False
        if not had_substantive_work:
            runtime.consume_missing_session_briefing_reason()
            if runtime.has_saved_conversation() or bool(runtime.conversation_files()):
                await self.discard_unsettled_conversation(
                    rebind_entry_pane=True,
                    suppress_errors=False,
                )
                purged_stub = True
            else:
                self.clear_prompt_observation_state()
        changed = runtime.sync_profile_reload_if_needed() or pending_pin or purged_stub
        if runtime.profile_reload_pending:
            await self.refresh_tools_if_needed()
        if changed:
            self.post_submission_quota_error = None
            self.base_workflow.publish_agent_states()
        return changed

    def build_store_recovery_handoff_note(self) -> str:
        """Build a plain handoff note when a relocated store lacks its native `.db`."""
        return (
            "Coordinator continuation after missing local store recovery: preserve exact user "
            "preferences and active conversation continuity without repeating already-answered "
            "setup questions, then post one short natural sentence confirming the window is ready."
        )

    async def dispatch_pending_entry_handoff_if_needed(self) -> bool:
        """Anchor a freshly rebound live entry pane with its armed pending handoff."""
        runtime = self.agent_runtime
        if (
            self._entry_handoff_in_flight
            or runtime.closed
            or self.base_workflow.shutting_down
            or self.state.is_terminal
            or self.state.is_paused_like
        ):
            return False
        if (
            missing_reason := runtime.consume_missing_session_briefing_reason()
        ) is not None and await asyncio.to_thread(self.has_substantive_work_history):
            self.clear_prompt_observation_state()
            write_pending_turn1_briefing(
                self.base_workflow.workflow_runtime_directory,
                self.get_full_name(),
                kind="boundary",
                reason=missing_reason,
                note=self.build_store_recovery_handoff_note(),
                role=self.role_name,
                planned=True,
            )
        if not has_pending_turn1_briefing(self):
            return False
        self._entry_handoff_in_flight = True
        try:
            await self.run_unstructured_turn(
                "Your Coordinator seat opened a fresh conversation window after local session "
                "store recovery. Read the latest raw shift transcript slices from beginning to "
                "end (do not skim only the tail) and check the shift directory index listed in "
                "the handoff block above via `read_file`, verify `operator_intent.md`, "
                "`explorations/exploration_map.md` (when present), and any Coordinator register "
                "on disk, then post one short natural sentence letting the user know the window "
                "is ready.",
                step="coordinator_handoff",
            )
            self.base_workflow.publish_agent_states()
            return True
        finally:
            self._entry_handoff_in_flight = False

    async def close(self, *, retire: bool = True) -> None:
        """Retire, yield, or pause the agent, close its native runtime, and release its scheduler slot."""
        fast = self.base_workflow.shutting_down
        pausing = fast and (
            self.base_workflow.pausing_on_shutdown or bool(self.base_workflow.stop_reason)
        )
        preserve_retired_pane = False

        async def _close_runtime() -> None:
            await self.agent_runtime.close(
                fast=fast,
                preserve_retired_pane=preserve_retired_pane,
            )

        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(self.agent_scheduler.release, self)
            cleanup.callback(self.release_inflight_mailbox_claims)
            cleanup.push_async_callback(_close_runtime)
            self.cancel_active_subagent_tasks(reason="agent close")
            with suppress(TimeoutError):
                async with asyncio.timeout(5.0):
                    await self.cancel_active_ephemeral_subagents()
            if self.step_tool_calls is not None and self.step_tool_calls.outcome is None:
                self.step_tool_calls.outcome = "interrupted"
            self.step_tool_calls = None
            can_preserve_pane = (
                retire
                and not fast
                and not pausing
                and not self.agent_runtime.is_entry_pane
                and bool(self.agent_runtime.workspace_id)
            )
            preserve_retired_pane = can_preserve_pane and (
                bool(self.agent_runtime.conversation_files())
                or self.agent_runtime.has_saved_conversation()
                or bool(
                    await asyncio.to_thread(
                        list_saved_member_transcript_files,
                        self.base_workflow.session_directory,
                        self.workgroup.workgroup_name,
                        self.agent_name,
                    )
                )
            )
            if pausing:
                if self.state.value not in PRESERVED_PAUSE_MEMBER_STATES:
                    await self.set_state(AgentState.PAUSED)
            elif retire:
                self.state = AgentState.RETIRED
                self.base_workflow.publish_agent_states()
            else:
                self.state = self.idle_state

    # ------------------------------------------------------------------
    # Inbox mutations and step tool-call observation
    # ------------------------------------------------------------------

    def _ack_active_mailbox_claims(self) -> None:
        if not self._active_mailbox_claim_tokens:
            return
        tokens = list(self._active_mailbox_claim_tokens)
        self._active_mailbox_claim_tokens.clear()
        for token in tokens:
            self.mailbox.ack_messages(claim_token=token)

    def _nack_active_mailbox_claims(self) -> None:
        if not self._active_mailbox_claim_tokens:
            return
        tokens = list(self._active_mailbox_claim_tokens)
        self._active_mailbox_claim_tokens.clear()
        for token in tokens:
            self.mailbox.nack_messages(claim_token=token)

    def _nack_pending_preempt_steers(self, *, generation: int | None = None) -> None:
        """Return `IN_FLIGHT` preempt steer claims back to `PENDING` (all or matching `generation`)."""
        if not self._pending_preempt_steers:
            return
        tokens: list[str] = []
        remaining: list[tuple[int, str, str, str | None]] = []
        for gen, p_sender, p_text, p_token in self._pending_preempt_steers:
            if generation is None or gen == generation:
                if p_token:
                    tokens.append(p_token)
            else:
                remaining.append((gen, p_sender, p_text, p_token))
        self._pending_preempt_steers = remaining
        for token in tokens:
            self.mailbox.nack_messages(claim_token=token, notify=False)

    def _on_runtime_steer_accepted(self, claim_tokens: Sequence[str]) -> None:
        """Promote delivered buffered steer tokens into active turn claims for ACK on clean settle."""
        for token in claim_tokens:
            if token and token not in self._active_mailbox_claim_tokens:
                self._active_mailbox_claim_tokens.append(token)

    def _rescue_unconsumed_steers(self, rescued: Sequence[Any]) -> None:
        """Return unconsumed buffered steers to `mailbox.sqlite3` via NACK (or enqueue if untracked)."""
        for entry in rescued:
            tokens: list[str] = []
            single_token = entry.get("claim_token") if isinstance(entry, dict) else None
            if isinstance(single_token, str) and single_token:
                tokens.append(single_token)
            extra_tokens = entry.get("claim_tokens") if isinstance(entry, dict) else None
            if isinstance(extra_tokens, (list, tuple)):
                for tok in extra_tokens:
                    if isinstance(tok, str) and tok and tok not in tokens:
                        tokens.append(tok)
            if tokens:
                for tok in tokens:
                    self.mailbox.nack_messages(claim_token=tok, notify=False)
                continue
            body = str(entry.get("message") or "").strip() if isinstance(entry, dict) else ""
            if body:
                self.mailbox.enqueue_message(
                    self.logical_seat_full_name,
                    sender=str(entry.get("sender") or "workflow"),
                    body=body,
                    recipient=self.get_full_name(),
                    notify=False,
                )

    def release_inflight_mailbox_claims(self) -> None:
        """NACK all `IN_FLIGHT` inbox, buffered steer, and preempt claims owned by this agent."""
        self._nack_active_mailbox_claims()
        self._nack_pending_preempt_steers()
        if self.agent_runtime.steers:
            rescued = list(self.agent_runtime.steers)
            self.agent_runtime.clear_steers()
            self._rescue_unconsumed_steers(rescued)

    def add_to_inbox(
        self,
        message: str,
        *,
        sender: "BaseAgent | str | None" = None,
        coalesce_key: str | None = None,
        recipient: str | None = None,
        delivery: MessageDelivery = MessageDelivery.NEXT_STEP,
        priority: MessagePriority | None = None,
    ) -> None:
        """Durably enqueue or coalesce a notice in `mailbox.sqlite3` for this agent's logical seat."""
        sender_label = self.sender_label(sender)
        clean_key = (
            coalesce_key.strip() if isinstance(coalesce_key, str) and coalesce_key.strip() else None
        )
        clean_recipient = (
            recipient.strip()
            if isinstance(recipient, str) and recipient.strip()
            else self.get_full_name()
        )
        self.mailbox.enqueue_message(
            self.logical_seat_full_name,
            sender=sender_label,
            body=message,
            recipient=clean_recipient,
            priority=priority,
            delivery=delivery,
            coalesce_key=clean_key,
        )
        self.on_inbox_message(sender=sender if isinstance(sender, BaseAgent) else None)

    def on_inbox_message(self, *, sender: "BaseAgent | None") -> None:
        """Hook invoked whenever a workflow or escalation notice is queued in `mailbox.sqlite3`."""

    def clear_pending_inbox(self, *, preserve_oversight: bool = False) -> None:
        """Discard unread notices (optionally preserving `WATCHDOG`/`OPERATOR` directives)."""
        self.last_dispatched_inbox.clear()
        if self.agent_runtime.steers:
            rescued = list(self.agent_runtime.steers)
            self.agent_runtime.clear_steers()
            if preserve_oversight:
                self._rescue_unconsumed_steers(rescued)
            else:
                for entry in rescued:
                    for tok in (
                        entry.get("claim_token"),
                        *(entry.get("claim_tokens") or ()),
                    ):
                        if isinstance(tok, str) and tok:
                            self.mailbox.ack_messages(claim_token=tok)
        self._ack_active_mailbox_claims()
        if preserve_oversight:
            self.mailbox.clear_pending(
                self.logical_seat_full_name,
                max_priority=MessagePriority.PEER,
            )
        else:
            self.mailbox.clear_pending(self.logical_seat_full_name)

    def collect_undelivered_messages(self, *, turn_settled: bool = False) -> None:
        """Commit `ACK` on accepted turns or `NACK` unaccepted `IN_FLIGHT` rows back to `PENDING`."""
        if self.agent_runtime.has_pending_prompt:
            return
        accepted = self.agent_runtime.last_prompt_accepted
        if not accepted and self.last_dispatched_compaction_reanchor:
            self.compaction_detected_since_last_step = True
        if turn_settled:
            if accepted:
                self._commit_delivered_operator_intent()
                self._ack_active_mailbox_claims()
            else:
                self._nack_active_mailbox_claims()
            self.last_dispatched_operator_intent_rev = -1
            if accepted and self.last_dispatched_handoff:
                clear_pending_turn1_briefing(
                    self.base_workflow.workflow_runtime_directory,
                    self.get_full_name(),
                )
            self.last_dispatched_handoff = False
        elif not accepted:
            self._nack_active_mailbox_claims()
            self.last_dispatched_operator_intent_rev = -1
        self.last_dispatched_compaction_reanchor = False
        if self.agent_runtime.steers:
            rescued = list(self.agent_runtime.steers)
            self.agent_runtime.clear_steers()
            self._rescue_unconsumed_steers(rescued)
        self.last_dispatched_inbox.clear()

    def take_inbox(self) -> list[InboxMessage]:
        """Atomically claim `PENDING -> IN_FLIGHT` notices from `mailbox.sqlite3` within byte budget.

        Always claims at least the 1st complete message regardless of size; overflow messages
        remain `PENDING` in SQLite for the next turn without mid-body slicing or message loss.
        """
        claim_token, claimed = self.mailbox.claim_pending(
            self.logical_seat_full_name,
            max_messages=self.MAX_INBOX_MESSAGES,
            max_bytes=self.MAX_DRAINED_INBOX_BYTES,
        )
        if claimed:
            self._active_mailbox_claim_tokens.append(claim_token)
        return [cast("InboxMessage", msg.to_inbox_entry()) for msg in claimed]

    def tool_submission_status(
        self,
        *,
        max_attempts: int,
    ) -> ToolSubmissionStatus:
        """Evaluate and latch the tool-submission outcome after a native turn settles."""
        calls = self.step_tool_calls
        if calls is None:
            raise RuntimeError("The settled step did not declare its expected tool calls.")
        if calls.outcome is None or calls.outcome == "interrupted":
            if calls.is_step_complete():
                calls.outcome = "submitted"
            else:
                if not calls.made_tool_progress:
                    calls.empty_attempts += 1
                total_attempt_limit = max(
                    max_attempts,
                    min(self.MAX_TOTAL_SUBMISSION_ATTEMPTS, max_attempts * 3),
                )
                if (
                    calls.empty_attempts >= max_attempts
                    or calls.attempt_number >= total_attempt_limit
                ):
                    calls.outcome = "exceed_limit_try"
                else:
                    calls.outcome = "not_submitted"
        return calls.outcome

    def _build_interactive_compaction_reanchor_payload(self) -> str:
        """Assemble ONE concise natural-language disk re-anchor note for interactive `Coordinator`."""
        intent_session_dir = self.resolve_operator_intent_session_dir()
        _, current_rev, _ = read_operator_intent_revision_snapshot(intent_session_dir)
        intent_pointer = ""
        if current_rev >= 0:
            intent_pointer, _ = format_operator_intent_pointer(intent_session_dir)
            self.last_dispatched_operator_intent_rev = current_rev
            self._commit_delivered_operator_intent()
        compaction_note = build_agent_compaction_note(
            self,
            omit_inlined_intent=bool(intent_pointer),
        ).strip()
        return "\n\n".join(part for part in (intent_pointer, compaction_note) if part)

    def observe_tool_submission(self, tool: AgentTool) -> AgentTool:
        """Wrap `tool` to record step submissions and errors, returning pure schema-faithful outputs."""
        from mcp.server.mcpserver.exceptions import ToolError

        @wraps(tool)
        async def observed(*args: object, **kwargs: object) -> Any:
            # Bind to the step active when the call began so late completions never leak across steps.
            step_tool_calls = self.active_step_calls
            is_exit_tool = (
                step_tool_calls is not None and tool.__name__ in step_tool_calls.expected.tools
            )
            self._on_runtime_tool_call_observed(tool.__name__)
            self.base_workflow.set_harness_auth_required(self.agent_runtime.harness_name, False)

            async def _invoke_and_record() -> Any:
                if (
                    is_exit_tool
                    and step_tool_calls is not None
                    and (
                        step_tool_calls is not self.active_step_calls
                        or step_tool_calls.outcome is not None
                    )
                ):
                    raise ToolError(
                        f"The current step `{step_tool_calls.expected.step}` is no longer active "
                        f"for `{tool.__name__}`."
                    )
                try:
                    result = await tool(*args, **kwargs)
                except ToolError as error:
                    logger.warning(
                        "{agent} tool {tool} rejected (step={step}, attempt={attempt}): {error}",
                        agent=self.get_full_name(),
                        tool=tool.__name__,
                        step=step_tool_calls.expected.step if step_tool_calls else "unscoped",
                        attempt=step_tool_calls.attempt_number if step_tool_calls else "-",
                        error=error,
                    )
                    if (
                        step_tool_calls is not None
                        and step_tool_calls is self.active_step_calls
                        and step_tool_calls.outcome is None
                    ):
                        err_pair = (tool.__name__, str(error))
                        step_tool_calls.failed_mcp_calls_in_attempt += 1
                        step_tool_calls.tool_errors.append(err_pair)
                        step_tool_calls.unrecovered_tool_error = err_pair
                    raise
                except Exception as error:
                    detail = f"{tool.__name__}: {type(error).__name__}: {error}"
                    self.last_unexpected_tool_error = detail
                    if (
                        step_tool_calls is not None
                        and step_tool_calls is self.active_step_calls
                        and step_tool_calls.outcome is None
                    ):
                        err_pair = (tool.__name__, detail)
                        step_tool_calls.failed_mcp_calls_in_attempt += 1
                        step_tool_calls.tool_errors.append(err_pair)
                        step_tool_calls.unrecovered_tool_error = err_pair
                    raise
                finally:
                    self.sync_turn_active_work_bindings()
                if (
                    step_tool_calls is not None
                    and step_tool_calls is self.active_step_calls
                    and step_tool_calls.outcome is None
                ):
                    step_tool_calls.successful_mcp_calls_in_attempt += 1
                    step_tool_calls.unrecovered_tool_error = None
                if (
                    is_exit_tool
                    and step_tool_calls is not None
                    and step_tool_calls is self.active_step_calls
                    and step_tool_calls.outcome is None
                ):
                    step_tool_calls.successful_tools.add(tool.__name__)
                    if (
                        step_tool_calls.is_step_complete()
                        and not step_tool_calls.expected.allow_multiple
                    ):
                        self.agent_runtime.notify_step_completed(exit_tool_name=tool.__name__)
                    logger.info(
                        "{agent} submitted tool {tool} (step={step}, attempt={attempt})",
                        agent=self.get_full_name(),
                        tool=tool.__name__,
                        step=step_tool_calls.expected.step,
                        attempt=step_tool_calls.attempt_number,
                    )
                return result

            if is_exit_tool and step_tool_calls is not None:
                async with step_tool_calls.exit_tool_lock:
                    result = await _invoke_and_record()
            else:
                result = await _invoke_and_record()
            return await asyncio.to_thread(
                _fold_mcp_result_recursive,
                result,
                log_directory=self.agent_runtime.tool_output_spill_directory(),
                tool_name=tool.__name__,
            )

        return observed

    def log_step_attempt(
        self,
        expected: ExpectedToolCalls,
        *,
        status: ToolSubmissionStatus,
        limit: int,
        attempt_elapsed: float,
        total_elapsed: float,
    ) -> None:
        """Emit structured completion or retry diagnostics after a step turn settles."""
        calls = self.step_tool_calls
        assert calls is not None
        if status == "submitted":
            logger.info(
                "{agent} completed step {step} in {attempts}/{limit} attempt(s) ({elapsed:.1f}s)",
                agent=self.get_full_name(),
                step=expected.step,
                attempts=calls.attempt_number,
                limit=limit,
                elapsed=total_elapsed,
            )
            return
        submitted = ", ".join(sorted(calls.successful_tools)) or "none"
        errors = "; ".join(f"{name}: {msg}" for name, msg in calls.tool_errors) or "none"
        logger.warning(
            "{agent} step {step} {status} (attempt {attempt}/{limit}, expected={expected}, "
            "submitted={submitted}, attempt_elapsed={attempt_elapsed:.1f}s, total_elapsed={total_elapsed:.1f}s, "
            "tool_errors={errors})",
            agent=self.get_full_name(),
            step=expected.step,
            status=status,
            attempt=calls.attempt_number,
            limit=limit,
            expected=", ".join(sorted(expected.tools)),
            submitted=submitted,
            attempt_elapsed=attempt_elapsed,
            total_elapsed=total_elapsed,
            errors=errors,
        )


def _fold_mcp_result_recursive(
    result: Any,
    *,
    log_directory: Path | None,
    tool_name: str,
    nested_max_inline_bytes: int = 8_192,
) -> Any:
    """Fold top-level and nested oversized strings in MCP payloads off the event loop."""
    top_folded = fold_oversized_mcp_result(
        result,
        log_directory=log_directory,
        tool_name=tool_name,
    )

    def _walk(value: Any, path_token: str, depth: int) -> Any:
        if depth > 6:
            return value
        if isinstance(value, str):
            if len(value.encode("utf-8", errors="replace")) > nested_max_inline_bytes // 2:
                return fold_oversized_text(
                    value,
                    log_directory=log_directory,
                    tool_name=path_token,
                    max_inline_bytes=nested_max_inline_bytes,
                )[0]
            return value
        if isinstance(value, dict):
            changed = False
            out: dict[Any, Any] = {}
            for k, v in value.items():
                nv = _walk(v, f"{path_token}-{k}", depth + 1)
                if nv is not v:
                    changed = True
                out[k] = nv
            return out if changed else value
        if isinstance(value, list):
            changed = False
            out_list: list[Any] = []
            for idx, item in enumerate(value):
                ni = _walk(item, f"{path_token}-{idx}", depth + 1)
                if ni is not item:
                    changed = True
                out_list.append(ni)
            return out_list if changed else value
        return value

    if isinstance(top_folded, dict):
        changed = False
        nested_out: dict[Any, Any] = {}
        for k, v in top_folded.items():
            if isinstance(v, (dict, list)):
                nv = _walk(v, f"{tool_name}-{k}", 1)
                if nv is not v:
                    changed = True
                nested_out[k] = nv
            else:
                nested_out[k] = v
        return nested_out if changed else top_folded
    if isinstance(top_folded, list):
        return _walk(top_folded, tool_name, 1)
    return top_folded
