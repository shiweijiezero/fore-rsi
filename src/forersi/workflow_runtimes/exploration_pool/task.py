# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Versioned task declarations, monotonic time/token/cost budgets, and latched stop decisions.

`Task` is the single runtime owner of `<session>/runtime/task/revision_<N>.json`,
`<session>/runtime/task/elapsed.json`, and `<session>/runtime/task/stop.json`. The
Coordinator publishes revisions via `publish_task()`, subflows subscribe to updates via
`wait_for_revision()`, and workflow supervision awaits the terminal deadline, token/cost
budget cap, or Checker-confirmed stop condition via `wait_for_stop()`.
"""

import asyncio
import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from subprocess import CalledProcessError
from time import monotonic, time
from typing import TYPE_CHECKING, Annotated, Any, Literal

from loguru import logger
from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, PositiveInt, model_validator

from forersi.agent_runtimes import canonical_harness_name, get_agent_runtime_class
from forersi.agent_runtimes.usage.pricing import (
    pricing_slug_candidates,
    resolve_model_pricing,
)
from forersi.agent_runtimes.usage.summary import (
    SessionUsageSummary,
    TokenUsage,
    format_token_count,
    format_usd,
    normalize_harness_usage_map,
    read_saved_session_usage,
)
from forersi.config import AgentConfig, WorkflowConfig
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    exclusive_file_lock,
    write_private_text,
)
from forersi.workflow_runtimes.agent_scheduler import AgentAllocation
from forersi.workflow_runtimes.exploration_pool.task_state import (
    CADENCE_CONSTRAINT_FIELDS,
    DEFAULT_KNOWLEDGE_CURATION_INTERVAL,
    DEFAULT_MAX_INFLIGHT_SYNTHESES,
    DEFAULT_MIN_NON_MERGE_NODES_BETWEEN_SYNTHESES,
    REFERENCE_LANDMARKS_FILENAME,
    TASK_DIR_NAME,
    TASK_ELAPSED_FILENAME,
    TASK_STOP_FILENAME,
    ExplorationCadencePolicy,
    HarnessBudgetSpec,
    MetricDirection,
    ReferenceLandmark,
    ReferenceLandmarkKind,
    TaskBudgets,
    TaskStop,
    clear_task_stop,
    compute_cost_budget_remaining,
    merge_harness_budget_spec,
    normalize_budget_harness_key,
    parse_task_budgets,
    read_reference_landmarks,
    read_task_budgets,
    read_task_stop,
    resolve_exploration_cadence_policy,
    write_discovered_landmarks,
    write_task_stop,
)
from forersi.workflow_runtimes.types import RequiredText

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow

DEFAULT_WATCHDOG_INTERVAL_SECONDS = 1800
DEFAULT_CHECKER_SPOT_CHECK_INTERVAL_SECONDS = 1800
MAX_ACTIVE_CLOCK_WINDOWS = 512
_ACTIVE_CLOCK_COALESCE_TOLERANCE_SECONDS = 1.0

__all__ = [
    "DEFAULT_KNOWLEDGE_CURATION_INTERVAL",
    "DEFAULT_MAX_INFLIGHT_SYNTHESES",
    "DEFAULT_MIN_NON_MERGE_NODES_BETWEEN_SYNTHESES",
    "REFERENCE_LANDMARKS_FILENAME",
    "TASK_DIR_NAME",
    "TASK_ELAPSED_FILENAME",
    "TASK_STOP_FILENAME",
    "ActiveClockWindow",
    "AgentTeam",
    "ExperimentResources",
    "ExplorationCadencePolicy",
    "HarnessBudget",
    "HarnessBudgetSpec",
    "MetricDirection",
    "ReferenceBenchmark",
    "ReferenceLandmark",
    "ReferenceLandmarkKind",
    "Resource",
    "Task",
    "TaskBudgets",
    "TaskConstraints",
    "TaskRevision",
    "TaskStop",
    "TaskSubmission",
    "check_team_backends_ready",
    "find_unpriced_budget_models",
    "parse_task_budgets",
    "project_wall_epoch_to_active_clock",
    "read_reference_landmarks",
    "read_task_active_windows",
    "read_task_budgets",
    "read_task_stop",
    "resolve_exploration_cadence_policy",
    "write_discovered_landmarks",
]


@dataclass(frozen=True, slots=True)
class ActiveClockWindow:
    """One contiguous active-clock interval `[start_elapsed, end_elapsed]` paired with wall epochs."""

    start_elapsed: float
    end_elapsed: float
    wall_start: float
    wall_end: float


_LOW_LEVEL_CONSTRAINT_SCHEMA_KEYS: tuple[str, ...] = (
    "max_concurrent_direction_selections",
    "watchdog_reflection_interval",
    "work_checkin_interval_seconds",
)


def _prune_low_level_constraint_schema(schema: dict[str, Any]) -> None:
    """Keep internal cadence knobs out of LLM MCP schemas while preserving disk/TUI validation."""
    properties = schema.get("properties")
    if isinstance(properties, dict):
        for key in _LOW_LEVEL_CONSTRAINT_SCHEMA_KEYS:
            properties.pop(key, None)


class ExperimentResources(BaseModel):
    """Total measurement budget and independently assignable resource units managed by `ResourceManager`."""

    model_config = ConfigDict(extra="allow", strict=True)
    units: dict[RequiredText, RequiredText] = Field(
        default_factory=dict,
        description="Stable unit ID -> hardware/concurrency topology (omit transient scores or node IDs).",
    )


class Resource(BaseModel):
    """Declared resource budgets for deployment and experiments."""

    deployment_resources: dict[str, object] = Field(default_factory=dict)
    experiment_resources: ExperimentResources = Field(default_factory=ExperimentResources)


class HarnessBudget(BaseModel):
    """Optional per-harness LLM token and USD caps."""

    model_config = ConfigDict(extra="forbid", strict=True)

    token_budget: PositiveInt | None = Field(
        default=None,
        description="Cumulative token cap for this harness.",
    )
    cost_budget: Annotated[FiniteFloat, Field(strict=True, gt=0)] | None = Field(
        default=None,
        description="Cumulative USD cap for this harness.",
    )


class TaskConstraints(BaseModel):
    """Task constraints, resource budgets, whole-task stop conditions, and time/token/cost budgets."""

    model_config = ConfigDict(json_schema_extra=_prune_low_level_constraint_schema)
    common_constraints: dict[str, object] = Field(default_factory=dict)
    resources: Resource = Field(default_factory=Resource)
    stop_conditions: list[RequiredText] = Field(
        default_factory=list,
        description="Whole-task stop conditions (exclude branch-local goals or time/token/cost caps).",
    )
    time_budget: Annotated[FiniteFloat, Field(strict=True, gt=0)] | None = Field(
        default=None,
        description="Total active runtime limit in seconds (null for none).",
    )
    token_budget: PositiveInt | None = Field(
        default=None,
        description="Cumulative session token cap across all roles (null for none).",
    )
    cost_budget: Annotated[FiniteFloat, Field(strict=True, gt=0)] | None = Field(
        default=None,
        description=(
            "Maximum cumulative estimated LLM cost in USD across all roles for the entire session "
            "(defaults to null for no hard USD cap; set a positive figure only when the user "
            "explicitly specified a USD budget or passed `--budget`). Revisions do not reset prior spend."
        ),
    )
    harness_budgets: dict[RequiredText, HarnessBudget] = Field(
        default_factory=dict,
        description="Per-harness token/cost caps keyed by 'agy', 'codex', 'claude', or 'pi'.",
    )
    max_inflight_syntheses: Annotated[int, Field(strict=True, ge=0)] = Field(
        default=DEFAULT_MAX_INFLIGHT_SYNTHESES,
    )
    min_non_merge_nodes_between_syntheses: Annotated[int, Field(strict=True, ge=0)] = Field(
        default=DEFAULT_MIN_NON_MERGE_NODES_BETWEEN_SYNTHESES,
    )
    knowledge_curation_interval: Annotated[int, Field(strict=True, ge=0)] | None = Field(
        default=None,
        description=(
            "Controls routine `sidecar-knowledge-live` curation cadence: any positive value enables "
            "the 30-minute auto-reset routine cadence (batching new settlements and research entries "
            "into one pass once 30m have elapsed since the previous curation pass, while `#0` opening "
            "scouting, direct 1-to-1 messages, and explicit flushes wake immediately and reset the "
            "30m timer). Set to `0` to disable routine wakes and respond only to messages/flushes."
        ),
    )
    checker_spot_check_interval_seconds: Annotated[int, Field(strict=True, ge=0)] = Field(
        default=DEFAULT_CHECKER_SPOT_CHECK_INTERVAL_SECONDS,
    )

    @model_validator(mode="before")
    @classmethod
    def _migrate_legacy_spot_check_alias(cls, data: object) -> object:
        """Fold retired `work_checkin_interval_seconds` into `checker_spot_check_interval_seconds` once."""
        if not isinstance(data, Mapping) or "work_checkin_interval_seconds" not in data:
            return data
        updated = dict(data)
        legacy_val = updated.pop("work_checkin_interval_seconds")
        if "checker_spot_check_interval_seconds" not in updated and legacy_val is not None:
            updated["checker_spot_check_interval_seconds"] = legacy_val
        return updated

    def normalized_harness_budgets(self) -> dict[str, HarnessBudgetSpec]:
        """Return `{canonical_harness: HarnessBudgetSpec}`, conservatively merging colliding aliases."""
        merged: dict[str, HarnessBudgetSpec] = {}
        for raw_harness, spec in self.harness_budgets.items():
            if spec.token_budget is None and spec.cost_budget is None:
                continue
            harness_key = normalize_budget_harness_key(raw_harness)
            merged[harness_key] = merge_harness_budget_spec(
                merged.get(harness_key),
                HarnessBudgetSpec(
                    token_budget=spec.token_budget,
                    cost_budget=float(spec.cost_budget) if spec.cost_budget is not None else None,
                ),
            )
        return merged


class AgentTeam(BaseModel):
    """Role model/quota allocations and team guidance."""

    roles: dict[RequiredText, list[AgentAllocation]] = Field(default_factory=dict)
    auto_compact_tokens: Annotated[int, Field(strict=True, ge=100_000)] | None = Field(
        default=None,
        description="Context-usage compaction threshold in tokens (default 512000).",
    )
    watchdog_interval_seconds: PositiveInt | None = Field(
        default=DEFAULT_WATCHDOG_INTERVAL_SECONDS,
        description="Baseline Watchdog check-in interval in seconds (omit for default pacing).",
    )

    @property
    def effective_auto_compact_tokens(self) -> int:
        """Return `auto_compact_tokens` or `AgentConfig.AUTO_COMPACT_TOKENS` (`512_000`)."""
        return (
            self.auto_compact_tokens
            if self.auto_compact_tokens is not None
            else AgentConfig.AUTO_COMPACT_TOKENS
        )


class ReferenceBenchmark(BaseModel):
    """External reference baseline, leaderboard target, or theoretical bound."""

    model_config = ConfigDict(extra="forbid", strict=True)

    condition: RequiredText = Field(
        default="default", description="Evaluation condition matching `#0`."
    )
    metric: RequiredText = Field(description="Metric name matching `#0`.")
    label: RequiredText = Field(description="Short system or landmark label.")
    value: FiniteFloat = Field(description="External value in `#0`'s unit (never a stop cap).")
    unit: str = Field(default="", description="Optional measurement unit.")
    direction: MetricDirection | None = Field(default=None, description="'higher' or 'lower'.")
    kind: ReferenceLandmarkKind = Field(
        default="leaderboard_target",
        description="'oss_floor', 'official_reference', 'leaderboard_target', or 'theoretical_bound'.",
    )
    source_ref: str = Field(default="", description="Primary source URL, repo path, or citation.")
    reproducible_in_env: bool | None = Field(
        default=None,
        description="Whether directly reproducible in this environment.",
    )


class TaskSubmission(BaseModel):
    """Complete structured task declaration submitted by the Coordinator via `submit_task`."""

    # Pydantic validation policy; this is not part of the submitted task payload.
    model_config = ConfigDict(extra="forbid", strict=True)

    goal: RequiredText = Field(description="What the task should achieve.")
    constraints: TaskConstraints = Field(default_factory=TaskConstraints)
    agent_team: AgentTeam = Field(default_factory=AgentTeam)
    environment_variables: dict[RequiredText, str] = Field(
        default_factory=dict,
        description="Required environment variable names and values.",
    )
    reference_benchmarks: list[ReferenceBenchmark] = Field(
        default_factory=list,
        description="External reference systems or landmarks for chart context (never a stop cap).",
    )
    extra_knowledge: list[str] = Field(
        default_factory=list,
        description="Additional knowledge packages, `<pkg>/<category>` slices, or paths to mount.",
    )
    task_comments: list[str] = Field(default_factory=list)


@dataclass(frozen=True)
class TaskRevision:
    """Immutable snapshot of one accepted task submission and its persisted JSON file path.

    `revision_kind="charter"` marks full Coordinator task revisions; `revision_kind="quota_only"`
    marks Watchdog quota-only revisions committed under the same `.task-revision.lock` without
    rewriting `operator_intent.md`, triggering task reparse, or busting worker KV-Cache.
    """

    revision_number: int
    revision_file_path: Path
    task_submission: TaskSubmission
    revision_kind: Literal["charter", "quota_only"] = "charter"


class Task:
    """Own task revision history, monotonic time/token/cost budgets, and stop latching for one session.

    Task lifecycle:
        publish_task() [revision 1 starts monotonic clock]
            --> wait_for_revision() wakes workflow & revision-relay listeners
            --> publish_task() [revision N updates goal/quotas/budgets without resetting usage or clock]
            --> operator/closeout stop OR deadline/token_budget/cost_budget reached
                --> record_stop() (`runtime/task/stop.json`)
            --> close_submissions() --> all `wait_for_revision()` / `wait_for_stop()` callers settle
    """

    def __init__(self, session_directory: Path, *, auto_start_clock: bool = True) -> None:
        """Load any saved task revisions, stop latch, cumulative usage, and elapsed runtime."""
        self.session_directory = session_directory
        self.directory = session_directory / WorkflowConfig.RUNTIME_DIR_NAME / TASK_DIR_NAME
        self.task_revisions: list[TaskRevision] = []
        self.changed = asyncio.Event()
        self.submissions_closed = False
        self.base_elapsed_seconds = 0.0
        self.used_tokens = 0
        self.used_priced_tokens = 0
        self.used_unpriced_tokens = 0
        self.used_cost_usd = 0.0
        self.by_harness_usage: dict[str, TokenUsage] = {}
        self.active_windows: list[ActiveClockWindow] = []
        self.active_window_start_elapsed: float | None = None
        self.active_window_wall_start: float | None = None
        self.active_since: float | None = None
        self.auto_start_clock = auto_start_clock
        self.recorded_stop: TaskStop | None = None
        self._explicit_cadence_fields_by_revision: dict[int, frozenset[str]] = {}
        self.load_persisted_state()

    def explicit_cadence_fields_for_revision(self, revision_number: int) -> frozenset[str]:
        """Return cadence fields explicitly updated in `revision_number` via `update_runtime_preferences`."""
        return self._explicit_cadence_fields_by_revision.get(revision_number, frozenset())

    # ------------------------------------------------------------------
    # Core lifecycle operations: publication, observation, and stop latch
    # ------------------------------------------------------------------

    def publish_task(
        self,
        task_submission: TaskSubmission,
        *,
        allow_clear_stop: bool = False,
        force_new_revision: bool = False,
        revision_kind: Literal["charter", "quota_only"] = "charter",
    ) -> TaskRevision:
        """Validate intake state, persist a new revision if changed, and wake revision observers.

        Called by the Coordinator's `submit_task` MCP tool inside `role_quota_update`.

        Publication flow:
            [intake closed]                              --> raise ValueError
            [time/token/cost budget already exhausted]   --> raise ValueError with accumulated usage
            [task stopped & !allow_clear]                --> raise ValueError
            [identical to current & live]                --> return `current_task` (idempotent replay)
            [first, modified, or unstopped]              --> clear `runtime/task/stop.json` if needed
                                                         --> write `runtime/task/revision_<N>.json`
                                                         --> start active clock (when `auto_start_clock`)
                                                         --> append revision & wake observers
        """
        if self.submissions_closed:
            raise ValueError("This workflow is no longer accepting task submissions.")
        had_stop = self.recorded_stop is not None
        if not allow_clear_stop and (reason := self.stop_reason) is not None:
            raise ValueError(reason)
        budget = task_submission.constraints.time_budget
        elapsed = self.elapsed_seconds
        if budget is not None and elapsed >= budget:
            raise ValueError(
                f"Active runtime has already reached {elapsed:.1f}s; increase "
                f"constraints.time_budget above {elapsed:.1f} or set it to null to continue."
            )
        token_budget = task_submission.constraints.token_budget
        if token_budget is not None and self.used_tokens >= token_budget:
            raise ValueError(
                f"Session token usage has already reached {self.used_tokens:,} tokens; increase "
                f"constraints.token_budget above {self.used_tokens} or set it to null to continue."
            )
        cost_budget = task_submission.constraints.cost_budget
        if cost_budget is not None and self.used_cost_usd >= cost_budget:
            bound = format_usd_bound(self.used_cost_usd)
            raise ValueError(
                f"Session estimated cost has already reached ${bound}; increase "
                f"constraints.cost_budget above {bound} or set it to null to continue."
            )
        self.directory.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
        with exclusive_file_lock(self.directory / ".task-revision.lock"):
            self.reload_external_revisions()
            current = self.current_task
            if (
                current is not None
                and not had_stop
                and not force_new_revision
                and current.task_submission == task_submission
            ):
                return current
            if had_stop:
                self.clear_stop()
            revision = self.write_task_revision(
                len(self.task_revisions) + 1,
                task_submission,
                revision_kind=revision_kind,
            )
            self.task_revisions.append(revision)
        if self.auto_start_clock:
            self.start_clock()
        self.flush_elapsed()
        self.notify_observers()
        return revision

    def update_runtime_preferences(
        self,
        *,
        max_inflight_syntheses: int | None = None,
        min_non_merge_nodes_between_syntheses: int | None = None,
        knowledge_curation_interval: int | None = None,
        clear_knowledge_curation_interval: bool = False,
        team_roles: Mapping[str, Sequence[AgentAllocation]] | None = None,
        time_budget: float | None = None,
        cost_budget: float | None = None,
        token_budget: int | None = None,
        add_time_budget_seconds: float | None = None,
        add_cost_budget_usd: float | None = None,
        clear_stop_if_extended: bool = True,
    ) -> TaskRevision | None:
        """Persist updated cadence policy, hot budget/timeout extensions, or team role quotas."""
        self.directory.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
        with exclusive_file_lock(self.directory / ".task-revision.lock"):
            self.reload_external_revisions()
            current = self.current_task
            if current is None or self.submissions_closed:
                return current
            constraint_updates: dict[str, object] = {}
            current_constraints = current.task_submission.constraints
            active_policy = resolve_exploration_cadence_policy(self.session_directory)
            if add_time_budget_seconds is not None:
                delta_t = float(add_time_budget_seconds)
                if delta_t <= 0.0:
                    raise ValueError("`add_time_budget_seconds` must be > 0.")
                base_t = max(
                    float(current_constraints.time_budget or 0.0),
                    float(self.elapsed_seconds),
                )
                time_budget = base_t + delta_t
            if time_budget is not None:
                clean_tb = float(time_budget)
                if clean_tb <= 0.0:
                    raise ValueError("`time_budget` must be > 0.")
                if current_constraints.time_budget != clean_tb:
                    constraint_updates["time_budget"] = clean_tb
            if add_cost_budget_usd is not None:
                delta_c = float(add_cost_budget_usd)
                if delta_c <= 0.0:
                    raise ValueError("`add_cost_budget_usd` must be > 0.")
                base_c = max(
                    float(current_constraints.cost_budget or 0.0),
                    float(self.used_cost_usd),
                )
                cost_budget = round(base_c + delta_c, 6)
            if cost_budget is not None:
                clean_cb = float(cost_budget)
                if clean_cb <= 0.0:
                    raise ValueError("`cost_budget` must be > 0.")
                if current_constraints.cost_budget != clean_cb:
                    constraint_updates["cost_budget"] = clean_cb
            if token_budget is not None:
                clean_tok = int(token_budget)
                if clean_tok <= 0:
                    raise ValueError("`token_budget` must be > 0.")
                if current_constraints.token_budget != clean_tok:
                    constraint_updates["token_budget"] = clean_tok
            if max_inflight_syntheses is not None:
                clean_max = int(max_inflight_syntheses)
                if clean_max < 0:
                    raise ValueError("`max_inflight_syntheses` must be >= 0.")
                if (
                    current_constraints.max_inflight_syntheses != clean_max
                    or active_policy.max_inflight_syntheses != clean_max
                ):
                    constraint_updates["max_inflight_syntheses"] = clean_max
            if min_non_merge_nodes_between_syntheses is not None:
                clean_gap = int(min_non_merge_nodes_between_syntheses)
                if clean_gap < 0:
                    raise ValueError("`min_non_merge_nodes_between_syntheses` must be >= 0.")
                if (
                    current_constraints.min_non_merge_nodes_between_syntheses != clean_gap
                    or active_policy.min_non_merge_nodes_between_syntheses != clean_gap
                ):
                    constraint_updates["min_non_merge_nodes_between_syntheses"] = clean_gap
            if clear_knowledge_curation_interval and knowledge_curation_interval is not None:
                raise ValueError(
                    "Cannot pass both `knowledge_curation_interval` and `clear_knowledge_curation_interval=True`."
                )
            if clear_knowledge_curation_interval:
                if (
                    current_constraints.knowledge_curation_interval is not None
                    or active_policy.has_overrides
                ):
                    constraint_updates["knowledge_curation_interval"] = None
            elif knowledge_curation_interval is not None:
                clean_kb_interval = int(knowledge_curation_interval)
                if clean_kb_interval < 0:
                    raise ValueError("`knowledge_curation_interval` must be >= 0.")
                if (
                    current_constraints.knowledge_curation_interval != clean_kb_interval
                    or active_policy.knowledge_curation_interval != clean_kb_interval
                ):
                    constraint_updates["knowledge_curation_interval"] = clean_kb_interval

            updates: dict[str, object] = {}
            if constraint_updates:
                updates["constraints"] = current_constraints.model_copy(update=constraint_updates)
            team_updates: dict[str, object] = {}
            if team_roles:
                merged_roles = {
                    rname: list(rallocs)
                    for rname, rallocs in current.task_submission.agent_team.roles.items()
                }
                for role_name, allocs in team_roles.items():
                    clean_role = str(role_name).strip()
                    if clean_role:
                        merged_roles[clean_role] = list(allocs)
                if merged_roles != current.task_submission.agent_team.roles:
                    team_updates["roles"] = merged_roles
            if team_updates:
                updates["agent_team"] = current.task_submission.agent_team.model_copy(
                    update=team_updates
                )
            if not updates:
                return current
            budget_extended = bool(
                {"time_budget", "cost_budget", "token_budget"} & set(constraint_updates)
            )
            revision = self.write_task_revision(
                len(self.task_revisions) + 1,
                current.task_submission.model_copy(update=updates),
                revision_kind=(
                    "quota_only" if (team_updates and not constraint_updates) else "charter"
                ),
            )
            self.task_revisions.append(revision)
            cadence_updated = tuple(
                field_name
                for field_name in CADENCE_CONSTRAINT_FIELDS
                if field_name in constraint_updates
            )
            if cadence_updated:
                self._explicit_cadence_fields_by_revision[revision.revision_number] = frozenset(
                    cadence_updated
                )
            if (
                clear_stop_if_extended
                and budget_extended
                and self.recorded_stop is not None
                and self.recorded_stop.is_budget_limit
            ):
                c = revision.task_submission.constraints
                time_ok = c.time_budget is None or self.elapsed_seconds < c.time_budget
                tok_ok = c.token_budget is None or self.used_tokens < c.token_budget
                cost_ok = c.cost_budget is None or self.used_cost_usd < c.cost_budget
                if time_ok and tok_ok and cost_ok:
                    self.clear_stop()
                    if self.auto_start_clock and self.recorded_stop is None:
                        self.start_clock()
        self.notify_observers()
        return revision

    async def wait_for_revision(self, after: TaskRevision | None = None) -> TaskRevision | None:
        """Wait for a revision newer than `after`, returning `None` once intake closes or stop latches.

        Called by `TaskDefaultWorkflow.run_workflow` for initial task acceptance and by
        `TaskDefaultWorkflow.relay_task_revisions` for subsequent live edits.
        """
        while not self.submissions_closed and not self.should_stop:
            revision = self.current_task
            if revision is not None and revision is not after:
                return revision
            await self.changed.wait()
        return None

    async def wait_for_stop(self) -> TaskStop | None:
        """Block until a stop condition is confirmed, `time_budget` elapses, or intake closes.

        Supervised by `TaskDefaultWorkflow.run_workflow` alongside exploration execution:
            [loop while intake is open and `stop_decision` is None]
                +-- `time_budget` set  --> wait on `self.changed` up to remaining deadline
                +-- `time_budget` null --> wait indefinitely on `self.changed`
                +-- woken by revision  --> recompute deadline from updated `time_budget`
                +-- woken by stop / timeout --> `stop_decision` latches `TaskStop` --> return
                +-- `close_submissions()`   --> return `self.stop_decision` (`None` if completed)
        """
        while not self.submissions_closed and (stop := self.stop_decision) is None:
            changed = self.changed
            deadline = self.deadline
            try:
                async with asyncio.timeout(
                    None if deadline is None else max(0, deadline - monotonic())
                ):
                    await changed.wait()
            except TimeoutError:
                pass  # Re-evaluate `stop_decision` against the latest revision's deadline.
        return stop if not self.submissions_closed else self.stop_decision

    def record_operator_stop(self, reason: str) -> TaskStop:
        """Latch an explicit user-requested whole-task stop routed via the Coordinator or UI `Terminate`."""
        cleaned = reason.strip()
        if not cleaned:
            raise ValueError("A non-empty stop reason is required.")
        if self.recorded_stop is not None and not self.recorded_stop.is_budget_limit:
            return self.recorded_stop
        revision_number = self.current_task.revision_number if self.current_task is not None else 0
        stop = TaskStop("operator", f"Stopped by user request: {cleaned}", revision_number)
        self.record_stop(stop)
        return stop

    def sync_usage(
        self,
        *,
        total_tokens: int,
        cost_usd: float,
        by_harness: Mapping[str, TokenUsage] | None = None,
        priced_tokens: int = 0,
        unpriced_tokens: int = 0,
    ) -> None:
        """Sync cumulative session token count, USD spend, and per-harness usage without latching stop."""
        self.used_tokens = max(self.used_tokens, int(total_tokens))
        self.used_cost_usd = max(self.used_cost_usd, float(cost_usd))
        if by_harness is not None:
            merged: dict[str, TokenUsage] = dict(self.by_harness_usage)
            for harness_key, harness_usage in normalize_harness_usage_map(by_harness).items():
                prior = merged.get(harness_key)
                merged[harness_key] = (
                    harness_usage if prior is None else prior.merge_max(harness_usage)
                )
            self.by_harness_usage = merged
        harness_priced = sum(
            harness_usage.priced_tokens for harness_usage in self.by_harness_usage.values()
        )
        harness_unpriced = sum(
            harness_usage.unpriced_tokens for harness_usage in self.by_harness_usage.values()
        )
        self.used_priced_tokens = min(
            self.used_tokens,
            max(self.used_priced_tokens, int(priced_tokens), harness_priced),
        )
        self.used_unpriced_tokens = min(
            max(self.used_unpriced_tokens, int(unpriced_tokens), harness_unpriced),
            max(0, self.used_tokens - self.used_priced_tokens),
        )

    def record_usage(
        self,
        *,
        total_tokens: int,
        cost_usd: float,
        by_harness: Mapping[str, TokenUsage] | None = None,
        priced_tokens: int = 0,
        unpriced_tokens: int = 0,
    ) -> TaskStop | None:
        """Update cumulative session token/USD usage and latch a `budget` stop if exceeded.

        Called on the event loop thread by `TaskDefaultWorkflow.on_usage_updated` after each settled
        turn or live report refresh so `wait_for_stop()` wakes immediately when a cap is reached.
        """
        self.sync_usage(
            total_tokens=total_tokens,
            cost_usd=cost_usd,
            by_harness=by_harness,
            priced_tokens=priced_tokens,
            unpriced_tokens=unpriced_tokens,
        )
        return self.stop_decision

    def exhausted_harness_budgets(self) -> dict[str, str]:
        """Return `{canonical_harness: reason}` for harnesses exceeding their per-harness cap."""
        revision = self.current_task
        if revision is None or not revision.task_submission.constraints.harness_budgets:
            return {}
        out: dict[str, str] = {}
        for (
            harness_key,
            spec,
        ) in revision.task_submission.constraints.normalized_harness_budgets().items():
            usage = self.by_harness_usage.get(harness_key)
            if usage is None:
                continue
            if spec.cost_budget is not None and usage.cost_usd >= spec.cost_budget:
                out[harness_key] = (
                    f"{harness_key} cost budget reached "
                    f"({format_usd(usage.cost_usd)} / {format_usd(spec.cost_budget)})"
                )
            elif spec.token_budget is not None and usage.total_tokens >= spec.token_budget:
                out[harness_key] = (
                    f"{harness_key} token budget reached "
                    f"({format_token_count(usage.total_tokens)} / {format_token_count(spec.token_budget)} tokens)"
                )
        return out

    def reload_external_revisions(self) -> TaskRevision | None:
        """Sync externally written `revision_<N>.json` files and `stop.json` removals from disk.

        Called by `TaskPoolWorkflow` revision polling/activation, `WorkflowRunner.write_session_record`,
        and `update_runtime_preferences` to reconcile external TUI or `--ssh` mirror edits.
        Returns the newest newly loaded `TaskRevision`, or `None` when no new `revision_<N>.json`
        exists. Even when returning `None`, an external `stop.json` deletion clears `recorded_stop`,
        resumes the active clock (when `auto_start_clock` is enabled), and wakes `changed` observers;
        when a new revision arrives while a budget/deadline `stop.json` remains on disk, `clear_stop()`
        unlinks it once global time, token, and cost caps all have headroom.
        """
        next_num = len(self.task_revisions) + 1
        loaded: TaskRevision | None = None
        while (path := self.directory / f"revision_{next_num}.json").is_file():
            try:
                submission, rev_kind = _load_persisted_task_revision(path)
            except (OSError, ValueError):
                break
            loaded = TaskRevision(next_num, path, submission, revision_kind=rev_kind)
            self.task_revisions.append(loaded)
            next_num += 1
        disk_stop = read_task_stop(self.session_directory)
        stop_cleared = self.recorded_stop is not None and disk_stop is None
        if stop_cleared:
            self.recorded_stop = None
        if loaded is None:
            if stop_cleared:
                if self.auto_start_clock:
                    self.start_clock()
                self.notify_observers()
            return None
        if self.recorded_stop is not None and self.recorded_stop.is_budget_limit:
            c = loaded.task_submission.constraints
            time_ok = c.time_budget is None or self.elapsed_seconds < c.time_budget
            tok_ok = c.token_budget is None or self.used_tokens < c.token_budget
            cost_ok = c.cost_budget is None or self.used_cost_usd < c.cost_budget
            if time_ok and tok_ok and cost_ok:
                self.clear_stop()
        if self.auto_start_clock and self.recorded_stop is None:
            self.start_clock()
        self.notify_observers()
        return loaded

    def close_submissions(self) -> None:
        """Pause the active clock, close task intake, and wake pending `wait_for_revision` callers."""
        self.pause_clock()
        if not self.submissions_closed:
            self.submissions_closed = True
            self.notify_observers()

    def open_clock_window(self) -> None:
        """Begin a new live monotonic active-clock window anchored to current wall time."""
        if self.active_since is None:
            self.active_since = monotonic()
            self.active_window_start_elapsed = self.base_elapsed_seconds
            self.active_window_wall_start = time()

    def start_clock(self) -> None:
        """Start or resume accumulating active runtime seconds once a task revision is active."""
        self.auto_start_clock = True
        if (
            self.current_task is not None
            and self.recorded_stop is None
            and self.active_since is None
        ):
            self.open_clock_window()
            self.flush_elapsed()

    def pause_clock(self) -> None:
        """Freeze `base_elapsed_seconds`, close the active clock window, and persist `elapsed.json`."""
        if self.active_since is not None:
            now_elapsed = self.elapsed_seconds
            now_wall = time()
            win_start = (
                self.active_window_start_elapsed
                if self.active_window_start_elapsed is not None
                else self.base_elapsed_seconds
            )
            wall_start = (
                self.active_window_wall_start
                if self.active_window_wall_start is not None
                else max(0.0, now_wall - max(0.0, now_elapsed - win_start))
            )
            if now_elapsed > win_start:
                self.active_windows = _append_active_clock_window(
                    self.active_windows,
                    ActiveClockWindow(
                        start_elapsed=round(win_start, 3),
                        end_elapsed=round(now_elapsed, 3),
                        wall_start=round(wall_start, 3),
                        wall_end=round(max(wall_start, now_wall), 3),
                    ),
                )
            self.base_elapsed_seconds = now_elapsed
            self.active_since = None
            self.active_window_start_elapsed = None
            self.active_window_wall_start = None
        self.flush_elapsed()

    def flush_elapsed(self) -> None:
        """Persist total accumulated active seconds and `active_windows` to `elapsed.json`."""
        if not self.task_revisions or not self.directory.is_dir():
            return
        now_elapsed = round(self.elapsed_seconds, 3)
        windows_out = list(self.active_windows)
        if (
            self.active_since is not None
            and self.active_window_start_elapsed is not None
            and self.active_window_wall_start is not None
        ):
            now_wall = round(max(self.active_window_wall_start, time()), 3)
            windows_out = _append_active_clock_window(
                windows_out,
                ActiveClockWindow(
                    start_elapsed=round(self.active_window_start_elapsed, 3),
                    end_elapsed=max(round(self.active_window_start_elapsed, 3), now_elapsed),
                    wall_start=round(self.active_window_wall_start, 3),
                    wall_end=now_wall,
                ),
            )
        payload: dict[str, object] = {"elapsed_seconds": now_elapsed}
        if windows_out:
            payload["active_windows"] = [asdict(w) for w in windows_out]
        write_private_text(
            self.directory / TASK_ELAPSED_FILENAME,
            json.dumps(payload, indent=2) + "\n",
        )

    def clear_stop(self) -> None:
        """Clear a latched `TaskStop` and remove `runtime/task/stop.json` when resuming with an updated task."""
        self.recorded_stop = None
        clear_task_stop(self.session_directory)

    # ------------------------------------------------------------------
    # Current revision and deadline/stop inspection properties
    # ------------------------------------------------------------------

    @property
    def elapsed_seconds(self) -> float:
        """Return total active runtime seconds accumulated across runs for this session."""
        if self.active_since is None:
            return self.base_elapsed_seconds
        return self.base_elapsed_seconds + max(0.0, monotonic() - self.active_since)

    @property
    def current_task(self) -> TaskRevision | None:
        """Return the latest accepted `TaskRevision`, or `None` before the first submission."""
        return self.task_revisions[-1] if self.task_revisions else None

    @property
    def deadline(self) -> float | None:
        """Return the monotonic deadline for the active revision's remaining `time_budget`, or `None`."""
        revision = self.current_task
        if (
            revision is None
            or self.active_since is None
            or (budget := revision.task_submission.constraints.time_budget) is None
        ):
            return None
        return monotonic() + (budget - self.elapsed_seconds)

    def effective_usage_snapshot(
        self,
        summary: SessionUsageSummary | None = None,
    ) -> tuple[TokenUsage, dict[str, TokenUsage], bool]:
        """Return `(effective_total, effective_by_harness, partial_cost)` merged monotonically with `summary`."""
        effective_by_harness: dict[str, TokenUsage] = dict(self.by_harness_usage)
        if summary is not None:
            for harness_key, harness_usage in normalize_harness_usage_map(
                summary.by_harness
            ).items():
                prior = effective_by_harness.get(harness_key)
                effective_by_harness[harness_key] = (
                    harness_usage if prior is None else prior.merge_max(harness_usage)
                )
        summary_total = summary.total if summary is not None else None
        used_tokens = max(
            summary_total.total_tokens if summary_total is not None else 0,
            self.used_tokens,
        )
        harness_priced = sum(
            harness_usage.priced_tokens for harness_usage in effective_by_harness.values()
        )
        harness_unpriced = sum(
            harness_usage.unpriced_tokens for harness_usage in effective_by_harness.values()
        )
        used_priced = min(
            used_tokens,
            max(
                summary_total.priced_tokens if summary_total is not None else 0,
                self.used_priced_tokens,
                harness_priced,
            ),
        )
        used_unpriced = min(
            max(
                summary_total.unpriced_tokens if summary_total is not None else 0,
                self.used_unpriced_tokens,
                harness_unpriced,
            ),
            max(0, used_tokens - used_priced),
        )
        used_cost_usd = max(
            summary_total.cost_usd if summary_total is not None and summary_total.has_cost else 0.0,
            self.used_cost_usd,
        )
        effective_total = TokenUsage(
            turns=summary_total.turns if summary_total is not None else 0,
            input_tokens=used_tokens,
            cost_usd=used_cost_usd,
            priced_tokens=used_priced,
            unpriced_tokens=used_unpriced,
        )
        partial_cost = (
            bool(summary and summary.unpriced_models)
            or used_unpriced > 0
            or any(
                harness_usage.unpriced_tokens > 0 for harness_usage in effective_by_harness.values()
            )
        )
        return effective_total, effective_by_harness, partial_cost

    def budget_status(self) -> dict[str, object] | None:
        """Return live elapsed and remaining time, token, and USD budget telemetry when configured.

        Consumed by strategic oversight roles (`sidecar-watchdog` `WatchdogAgent`) using raw numeric
        seconds/tokens/USD fields; returns `None` before revision 1 is published or without budget caps.
        """
        revision = self.current_task
        if revision is None:
            return None
        constraints = revision.task_submission.constraints
        effective_total, effective_by_harness, partial_cost = self.effective_usage_snapshot()
        has_cost = effective_total.has_cost or any(
            harness_usage.has_cost for harness_usage in effective_by_harness.values()
        )
        status: dict[str, object] = {}
        if (time_budget := constraints.time_budget) is not None:
            elapsed = self.elapsed_seconds
            status["elapsed_seconds"] = round(elapsed)
            status["time_budget_seconds"] = round(time_budget)
            status["remaining_seconds"] = round(max(0.0, time_budget - elapsed))
        if constraints.token_budget is not None:
            status["used_tokens"] = effective_total.total_tokens
            status["token_budget"] = constraints.token_budget
            status["remaining_tokens"] = max(
                0, constraints.token_budget - effective_total.total_tokens
            )
        if constraints.cost_budget is not None:
            cost_remaining = compute_cost_budget_remaining(
                float(constraints.cost_budget),
                used_tokens=effective_total.total_tokens,
                used_cost_usd=effective_total.cost_usd,
                has_cost=has_cost,
                partial_cost=partial_cost,
            )
            status["cost_budget_usd"] = round(cost_remaining.budget_usd, 2)
            if cost_remaining.used_usd is not None and cost_remaining.remaining_usd is not None:
                status["used_cost_usd"] = round(cost_remaining.used_usd, 2)
                status["remaining_cost_usd"] = round(cost_remaining.remaining_usd, 2)
                if cost_remaining.partial:
                    status["partial_cost"] = True
        normalized_harnesses = constraints.normalized_harness_budgets()
        if normalized_harnesses:
            harness_status: dict[str, dict[str, object]] = {}
            for harness_key, spec in normalized_harnesses.items():
                harness_usage = effective_by_harness.get(harness_key)
                harness_entry: dict[str, object] = {}
                if spec.token_budget is not None:
                    harness_used_tokens = (
                        harness_usage.total_tokens if harness_usage is not None else 0
                    )
                    harness_entry["used_tokens"] = harness_used_tokens
                    harness_entry["token_budget"] = spec.token_budget
                    harness_entry["remaining_tokens"] = max(
                        0, spec.token_budget - harness_used_tokens
                    )
                if spec.cost_budget is not None:
                    harness_cost = compute_cost_budget_remaining(
                        spec.cost_budget,
                        used_tokens=harness_usage.total_tokens if harness_usage is not None else 0,
                        used_cost_usd=harness_usage.cost_usd if harness_usage is not None else 0.0,
                        has_cost=harness_usage is not None and harness_usage.has_cost,
                        partial_cost=harness_usage is not None
                        and harness_usage.unpriced_tokens > 0,
                    )
                    harness_entry["cost_budget_usd"] = round(harness_cost.budget_usd, 2)
                    if harness_cost.used_usd is not None and harness_cost.remaining_usd is not None:
                        harness_entry["used_cost_usd"] = round(harness_cost.used_usd, 2)
                        harness_entry["remaining_cost_usd"] = round(harness_cost.remaining_usd, 2)
                        if harness_cost.partial:
                            harness_entry["partial_cost"] = True
                if harness_entry:
                    harness_status[harness_key] = harness_entry
            if harness_status:
                status["harness_budgets"] = harness_status
        return status or None

    @property
    def stop_decision(self) -> TaskStop | None:
        """Return the latched `TaskStop`, recording a `deadline` or `budget` stop first if reached."""
        if (
            self.recorded_stop is None
            and self.active_since is not None
            and (revision := self.current_task) is not None
        ):
            constraints = revision.task_submission.constraints
            if (deadline := self.deadline) is not None and monotonic() >= deadline:
                budget = constraints.time_budget
                assert budget is not None
                self.record_stop(
                    TaskStop(
                        "deadline",
                        f"Task time budget exhausted ({budget:g} seconds).",
                        revision.revision_number,
                    )
                )
            elif (
                constraints.cost_budget is not None
                and self.used_cost_usd >= constraints.cost_budget
            ):
                self.record_stop(
                    TaskStop(
                        "budget",
                        (
                            "Task cost budget exhausted "
                            f"({format_usd(self.used_cost_usd)} / {format_usd(constraints.cost_budget)})."
                        ),
                        revision.revision_number,
                    )
                )
            elif (
                constraints.token_budget is not None
                and self.used_tokens >= constraints.token_budget
            ):
                self.record_stop(
                    TaskStop(
                        "budget",
                        (
                            "Task token budget exhausted "
                            f"({format_token_count(self.used_tokens)} / {format_token_count(constraints.token_budget)} tokens)."
                        ),
                        revision.revision_number,
                    )
                )
        return self.recorded_stop

    @property
    def should_stop(self) -> bool:
        """Return True once a deadline or confirmed stop condition prohibits admitting new work."""
        return self.stop_decision is not None

    @property
    def stop_reason(self) -> str | None:
        """Return the human-readable stop reason if the task has stopped, or `None` otherwise."""
        stop = self.stop_decision
        return stop.reason if stop is not None else None

    # ------------------------------------------------------------------
    # State notification and file persistence helpers
    # ------------------------------------------------------------------

    def load_persisted_state(self) -> None:
        """Populate revisions, `recorded_stop`, cumulative usage, and `base_elapsed_seconds` from disk."""
        revision_number = 1
        while (path := self.directory / f"revision_{revision_number}.json").is_file():
            submission, rev_kind = _load_persisted_task_revision(path)
            self.task_revisions.append(
                TaskRevision(revision_number, path, submission, revision_kind=rev_kind)
            )
            revision_number += 1
        self.recorded_stop = read_task_stop(self.session_directory)
        saved_usage = read_saved_session_usage(self.session_directory)
        if saved_usage is not None:
            self.sync_usage(
                total_tokens=saved_usage.total.total_tokens,
                cost_usd=saved_usage.total.cost_usd,
                by_harness=saved_usage.by_harness,
                priced_tokens=saved_usage.total.priced_tokens,
                unpriced_tokens=saved_usage.total.unpriced_tokens,
            )
        elapsed_path = self.directory / TASK_ELAPSED_FILENAME
        if elapsed_path.is_file():
            try:
                data = json.loads(elapsed_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeError, json.JSONDecodeError, ValueError) as error:
                logger.warning(
                    "Ignoring unreadable or corrupt elapsed clock file {}: {}",
                    elapsed_path,
                    error,
                )
            else:
                if isinstance(data, Mapping):
                    elapsed = data.get("elapsed_seconds", 0.0)
                    if (
                        isinstance(elapsed, (int, float))
                        and not isinstance(elapsed, bool)
                        and math.isfinite(float(elapsed))
                        and float(elapsed) > 0
                    ):
                        self.base_elapsed_seconds = float(elapsed)
                    self.active_windows = parse_active_clock_windows(data.get("active_windows"))
        if self.auto_start_clock and self.task_revisions and self.recorded_stop is None:
            self.open_clock_window()

    def record_stop(self, stop: TaskStop) -> None:
        """Latch `stop`, pause the active clock, wake observers, and persist `runtime/task/stop.json`."""
        self.recorded_stop = stop
        self.pause_clock()
        self.notify_observers()
        if not self.session_directory.is_dir():
            return
        write_task_stop(self.session_directory, stop)

    def notify_observers(self) -> None:
        """Signal all coroutines awaiting `self.changed` and replace the event for future transitions."""
        self.changed.set()
        self.changed = asyncio.Event()

    def write_task_revision(
        self,
        revision_number: int,
        task_submission: TaskSubmission,
        *,
        revision_kind: Literal["charter", "quota_only"] = "charter",
    ) -> TaskRevision:
        """Write `<session>/runtime/task/revision_<revision_number>.json` and return its descriptor."""
        destination = self.directory / f"revision_{revision_number}.json"
        if revision_kind == "quota_only":
            payload = task_submission.model_dump(mode="json")
            payload["revision_kind"] = "quota_only"
            write_private_text(destination, json.dumps(payload, indent=2) + "\n")
        else:
            write_private_text(destination, task_submission.model_dump_json(indent=2) + "\n")
        return TaskRevision(
            revision_number=revision_number,
            revision_file_path=destination,
            task_submission=task_submission,
            revision_kind=revision_kind,
        )


async def check_team_backends_ready(
    workflow: "BaseWorkflow",
    roles: Mapping[str, Sequence[AgentAllocation]] | None = None,
) -> str | None:
    """Install any missing team CLIs and verify non-interactive credentials, returning a blocker or `None`."""
    if roles is None:
        task_store = getattr(workflow, "task", None)
        revision = task_store.current_task if isinstance(task_store, Task) else None
        if revision is None:
            return None
        raw_roles = revision.task_submission.agent_team.roles
        effective_fn = getattr(workflow, "effective_team_roles", None)
        roles = effective_fn(raw_roles) if callable(effective_fn) else raw_roles
    default_harness = canonical_harness_name(workflow.default_agent_config.harness)
    distinct_targets = list(
        dict.fromkeys(
            (
                canonical_harness_name(allocation.harness)
                if allocation.harness is not None
                else default_harness,
                allocation.model,
            )
            for role_name, allocations in roles.items()
            if role_name != "Coordinator" and any(item.quota != 0 for item in allocations)
            for allocation in allocations
        )
    )
    active_targets = {
        (
            canonical_harness_name(allocation.harness)
            if allocation.harness is not None
            else default_harness,
            allocation.model,
        )
        for role_name, allocations in roles.items()
        if role_name != "Coordinator"
        for allocation in allocations
        if allocation.quota != 0
    }

    is_top_level_workflow = getattr(workflow, "attached_parent", None) is None
    entry_harness = canonical_harness_name(
        workflow.config.harness or workflow.default_agent_config.harness
    )
    entry_model = workflow.config.entry_model

    distinct_harnesses = list(dict.fromkeys(h for h, _ in distinct_targets))

    async def _install_harness(target_harness: str) -> str | None:
        runtime_class = get_agent_runtime_class(target_harness)
        try:
            await runtime_class.ensure_installed()
        except (OSError, CalledProcessError, RuntimeError) as error:
            return f"could not install or locate {target_harness!r} CLI: {error}"
        return None

    if distinct_harnesses:
        install_results = await asyncio.gather(
            *(_install_harness(h) for h in distinct_harnesses),
            return_exceptions=True,
        )
        for harness_name, install_res in zip(distinct_harnesses, install_results, strict=True):
            if isinstance(install_res, BaseException):
                if isinstance(install_res, asyncio.CancelledError):
                    raise install_res
                return f"could not install or locate {harness_name!r} CLI: {install_res}"
            if install_res is not None:
                return install_res

    async def _probe_target(target_harness: str, model: str | None) -> tuple[str, bool, str | None]:
        runtime_class = get_agent_runtime_class(target_harness)
        if not await runtime_class.can_open_standby(
            model=model,
            session_dir=workflow.session_directory,
        ):
            return (
                runtime_class.harness_name,
                True,
                (
                    f"{target_harness!r} credentials (or workspace trust) are missing for model {model!r}. "
                    f"Authenticate {target_harness!r} in a shell or select an authenticated backend/model."
                ),
            )
        if not is_top_level_workflow or (target_harness, model) not in active_targets:
            return (runtime_class.harness_name, False, None)

        from forersi.agent_runtimes.account_profiles import (
            ISOLATED_PROFILE_HARNESSES,
            classify_harness_model_quota_family,
            describe_session_auth,
            is_non_oauth_session_auth,
            summarize_session_oauth_pool_health,
        )

        def _check_auth_and_pool() -> str | None:
            target_family = classify_harness_model_quota_family(target_harness, model)
            auth_snap = describe_session_auth(
                target_harness,
                workflow.session_directory,
                default_model=model,
            )
            if (
                target_harness == "antigravity"
                and auth_snap.mode == "api_key"
                and target_family == "Claude"
            ):
                return (
                    f"Antigravity is running in GEMINI_API_KEY mode, which does not serve third-party "
                    f"Claude model {model!r}. Assign a healthy Gemini model instead."
                )
            if target_harness in ISOLATED_PROFILE_HARNESSES and not is_non_oauth_session_auth(
                target_harness, workflow.session_directory, default_model=model
            ):
                entry_family = classify_harness_model_quota_family(entry_harness, entry_model)
                if target_harness != entry_harness or target_family != entry_family:
                    pool_health = summarize_session_oauth_pool_health(
                        target_harness,
                        workflow.session_directory,
                        model=model,
                    )
                    if pool_health.enabled_count > 0 and pool_health.healthy_count == 0:
                        eta_clause = (
                            f", resets in {pool_health.earliest_reset_eta}"
                            if pool_health.earliest_reset_eta
                            else ""
                        )
                        return (
                            f"{target_harness!r} {target_family} quota family is exhausted across all "
                            f"{pool_health.enabled_count} enabled account(s){eta_clause}, so {model!r} "
                            f"cannot be assigned to active roles. Stay on a healthy model family "
                            f"(such as {entry_harness!r} {entry_family}) or another healthy signed-in harness."
                        )
            return None

        return (runtime_class.harness_name, False, await asyncio.to_thread(_check_auth_and_pool))

    if distinct_targets:
        probe_results = await asyncio.gather(
            *(_probe_target(h, m) for h, m in distinct_targets),
            return_exceptions=True,
        )
        auth_required_by_harness: dict[str, bool] = {}
        first_blocker: str | None = None
        for (target_harness, target_model), result in zip(
            distinct_targets, probe_results, strict=True
        ):
            if isinstance(result, BaseException):
                if isinstance(result, asyncio.CancelledError):
                    raise result
                logger.warning(
                    "Backend readiness probe failed for ({!r}, {!r}): {}",
                    target_harness,
                    target_model,
                    result,
                )
                if first_blocker is None:
                    first_blocker = (
                        f"backend probe failed for {target_harness!r} ({target_model!r}): {result}"
                    )
                continue
            harness_name, needs_auth, blocker = result
            auth_required_by_harness[harness_name] = (
                auth_required_by_harness.get(harness_name, False) or needs_auth
            )
            if first_blocker is None and blocker is not None:
                first_blocker = blocker
        for harness_name, needs_auth in auth_required_by_harness.items():
            workflow.set_harness_auth_required(harness_name, needs_auth)
        if first_blocker is not None:
            return first_blocker
    return None


def find_unpriced_budget_models(
    workflow: "BaseWorkflow",
    roles: Mapping[str, Sequence[AgentAllocation]],
    usage_summary: SessionUsageSummary,
) -> tuple[str, ...]:
    """Return distinct active or standby-fallback models lacking USD pricing rules for `cost_budget`."""
    priced_slugs = {
        slug
        for model_name, usage in usage_summary.by_model.items()
        if usage.unpriced_tokens == 0 and usage.has_cost
        for slug in pricing_slug_candidates(model_name)
    }
    unpriced: list[str] = list(usage_summary.unpriced_models)
    seen_slugs = {slug for name in unpriced for slug in pricing_slug_candidates(name)}
    candidates: list[str] = []
    if workflow.config.entry_model:
        candidates.append(workflow.config.entry_model)
    for role_name, allocations in roles.items():
        if role_name != "Coordinator" and any(item.quota != 0 for item in allocations):
            for allocation in allocations:
                if allocation.model:
                    candidates.append(allocation.model)
    for model_name in candidates:
        slugs = pricing_slug_candidates(model_name)
        if (
            model_name not in unpriced
            and not (slugs and any(slug in priced_slugs or slug in seen_slugs for slug in slugs))
            and resolve_model_pricing(model_name) is None
        ):
            unpriced.append(model_name)
            seen_slugs.update(slugs)
    return tuple(unpriced)


def _load_persisted_task_revision(
    path: Path,
) -> tuple[TaskSubmission, Literal["charter", "quota_only"]]:
    """Load `revision_<N>.json` from disk, returning `(TaskSubmission, revision_kind)`."""
    raw_text = path.read_text(encoding="utf-8")
    raw = json.loads(raw_text)
    revision_kind: Literal["charter", "quota_only"] = "charter"
    if isinstance(raw, dict):
        mutated = False
        updated_raw = dict(raw)
        raw_kind = updated_raw.pop("revision_kind", None)
        if raw_kind is not None:
            mutated = True
            if raw_kind == "quota_only":
                revision_kind = "quota_only"
        if isinstance(team := updated_raw.get("agent_team"), dict) and any(
            k in team
            for k in (
                "context_window_tokens",
                "auto_compact_percent",
                "elastic_slots",
                "team_comments",
            )
        ):
            updated_team = dict(team)
            legacy_window = updated_team.pop("context_window_tokens", None)
            legacy_pct = updated_team.pop("auto_compact_percent", None)
            updated_team.pop("elastic_slots", None)
            updated_team.pop("team_comments", None)
            if "auto_compact_tokens" not in updated_team and (
                isinstance(legacy_window, int) and not isinstance(legacy_window, bool)
            ):
                pct = (
                    legacy_pct
                    if isinstance(legacy_pct, int)
                    and not isinstance(legacy_pct, bool)
                    and 10 <= legacy_pct <= 100
                    else 100
                )
                updated_team["auto_compact_tokens"] = max(100_000, legacy_window * pct // 100)
            updated_raw["agent_team"] = updated_team
            mutated = True
        if isinstance(constraints := updated_raw.get("constraints"), dict) and any(
            k in constraints for k in ("impasse_restudy_streak", "auto_resume_on_quota_reset")
        ):
            updated_constraints = dict(constraints)
            updated_constraints.pop("impasse_restudy_streak", None)
            updated_constraints.pop("auto_resume_on_quota_reset", None)
            updated_raw["constraints"] = updated_constraints
            mutated = True
        if mutated:
            raw_text = json.dumps(updated_raw)
    return TaskSubmission.model_validate_json(raw_text), revision_kind


def load_persisted_task_submission(path: Path) -> TaskSubmission:
    """Load `revision_<N>.json` from disk, migrating retired team and constraint fields."""
    return _load_persisted_task_revision(path)[0]


def _merge_adjacent_clock_windows(
    left: ActiveClockWindow,
    right: ActiveClockWindow,
) -> ActiveClockWindow:
    """Merge two consecutive `ActiveClockWindow` entries preserving outer elapsed and wall bounds."""
    return ActiveClockWindow(
        start_elapsed=min(left.start_elapsed, right.start_elapsed),
        end_elapsed=max(left.end_elapsed, right.end_elapsed),
        wall_start=min(left.wall_start, right.wall_start),
        wall_end=max(left.wall_end, right.wall_end),
    )


def _window_wall_active_drift(window: ActiveClockWindow) -> float:
    """Return total accumulated wall-vs-active pause gap inside `window`."""
    return abs((window.wall_end - window.wall_start) - (window.end_elapsed - window.start_elapsed))


def _compact_active_clock_windows(
    windows: Sequence[ActiveClockWindow],
    *,
    max_windows: int = MAX_ACTIVE_CLOCK_WINDOWS,
) -> list[ActiveClockWindow]:
    """Coalesce contiguous zero/sub-second-gap windows and bound length while preserving major pause gaps."""
    compacted: list[ActiveClockWindow] = []
    for win in windows:
        if compacted:
            prev = compacted[-1]
            if win.start_elapsed >= prev.end_elapsed - 0.002:
                candidate = _merge_adjacent_clock_windows(prev, win)
                if _window_wall_active_drift(candidate) <= _ACTIVE_CLOCK_COALESCE_TOLERANCE_SECONDS:
                    compacted[-1] = candidate
                    continue
        compacted.append(win)
    while len(compacted) > max_windows:
        best_idx = 0
        best_drift = float("inf")
        for idx in range(len(compacted) - 1):
            merged = _merge_adjacent_clock_windows(compacted[idx], compacted[idx + 1])
            drift = _window_wall_active_drift(merged)
            if drift < best_drift:
                best_drift = drift
                best_idx = idx
                if drift <= 0.001:
                    break
        compacted[best_idx : best_idx + 2] = [
            _merge_adjacent_clock_windows(compacted[best_idx], compacted[best_idx + 1])
        ]
    return compacted


def _append_active_clock_window(
    windows: Sequence[ActiveClockWindow],
    new_window: ActiveClockWindow,
) -> list[ActiveClockWindow]:
    """Append `new_window`, coalescing contiguous sub-second spans and enforcing `MAX_ACTIVE_CLOCK_WINDOWS`."""
    return _compact_active_clock_windows([*windows, new_window])


def parse_active_clock_windows(raw: object) -> list[ActiveClockWindow]:
    """Parse persisted `active_windows` from `elapsed.json`, coalescing contiguous runs and ignoring malformed rows."""
    if not isinstance(raw, list):
        return []
    windows: list[ActiveClockWindow] = []
    for entry in raw:
        if not isinstance(entry, Mapping):
            continue
        se = entry.get("start_elapsed")
        ee = entry.get("end_elapsed")
        ws = entry.get("wall_start")
        we = entry.get("wall_end")
        if (
            isinstance(se, int | float)
            and isinstance(ee, int | float)
            and isinstance(ws, int | float)
            and isinstance(we, int | float)
            and float(ee) >= float(se) >= 0.0
            and float(we) >= float(ws)
        ):
            windows.append(
                ActiveClockWindow(
                    start_elapsed=float(se),
                    end_elapsed=float(ee),
                    wall_start=float(ws),
                    wall_end=float(we),
                )
            )
    return _compact_active_clock_windows(windows)


def read_task_active_windows(
    session_directory: Path,
) -> tuple[float | None, tuple[ActiveClockWindow, ...]]:
    """Read `(elapsed_seconds, active_windows)` read-only from `<session>/runtime/task/elapsed.json`."""
    elapsed_path = (
        session_directory / WorkflowConfig.RUNTIME_DIR_NAME / TASK_DIR_NAME / TASK_ELAPSED_FILENAME
    )
    if not elapsed_path.is_file():
        return (None, ())
    try:
        data = json.loads(elapsed_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return (None, ())
    if not isinstance(data, Mapping):
        return (None, ())
    raw_elapsed = data.get("elapsed_seconds")
    elapsed = (
        float(raw_elapsed)
        if isinstance(raw_elapsed, int | float) and not isinstance(raw_elapsed, bool)
        else None
    )
    return (elapsed, tuple(parse_active_clock_windows(data.get("active_windows"))))


def project_wall_epoch_to_active_clock(
    wall_epoch: float,
    active_windows: Sequence[ActiveClockWindow],
    *,
    current_elapsed: float | None = None,
    clock_running: bool = False,
    now_epoch: float | None = None,
) -> float | None:
    """Map a wall-clock `wall_epoch` onto the pause-excluded active session clock.

    Any offline pause gap between two `ActiveClockWindow` entries collapses to `0.0` elapsed
    seconds so multi-hour pauses never inflate measured or displayed node phase durations.
    """
    if wall_epoch <= 0.0:
        return None
    if not active_windows:
        if clock_running and current_elapsed is not None and now_epoch is not None:
            return max(0.0, current_elapsed - max(0.0, now_epoch - wall_epoch))
        return current_elapsed

    first = active_windows[0]
    if wall_epoch <= first.wall_start:
        return first.start_elapsed

    for idx, win in enumerate(active_windows):
        if wall_epoch <= win.wall_end:
            span_wall = max(0.0, wall_epoch - win.wall_start)
            max_active = max(0.0, win.end_elapsed - win.start_elapsed)
            return win.start_elapsed + min(max_active, span_wall)
        if idx + 1 < len(active_windows) and wall_epoch < active_windows[idx + 1].wall_start:
            return win.end_elapsed

    last = active_windows[-1]
    if clock_running:
        projected = last.end_elapsed + max(0.0, wall_epoch - last.wall_end)
        if current_elapsed is not None:
            return min(current_elapsed, projected)
        return projected
    return last.end_elapsed


def format_usd_bound(amount: float) -> str:
    """Format `amount` without rounding down so values strictly above the text exceed `amount`."""
    for decimals in (2, 4, 6):
        rounded = round(amount, decimals)
        if rounded >= amount:
            return f"{rounded:.{decimals}f}"
    return f"{amount:.6g}"
