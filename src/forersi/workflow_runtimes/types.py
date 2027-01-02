# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Shared typed workflow contracts, validation aliases, and single-owner state models.

Consumed by `TaskSubmission`, `ExplorationPool`, `ExperimentReport`, `AgentScheduler`,
`Watchdog`, `WorkflowRunner`, and role MCP tool handlers so cross-module boundaries use
explicit frozen dataclasses and Pydantic models instead of untyped dictionaries.
"""

from __future__ import annotations

import re
import weakref
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, StringConstraints

from forersi.config import CanonicalHarness

if TYPE_CHECKING:
    from forersi.workflow_runtimes.agent_scheduler import AgentScheduler

type RoleActivityKind = Literal[
    "coordinating",
    "supervising",
    "working",
    "measuring",
    "reviewing",
    "oversight",
]

type ModelPair = tuple[CanonicalHarness, str | None]

VALID_ROLE_ACTIVITY_KINDS: frozenset[str] = frozenset(
    {
        "coordinating",
        "supervising",
        "working",
        "measuring",
        "reviewing",
        "oversight",
    }
)

__all__ = [
    "BASELINE_ID",
    "OS_IO_ERROR_TEXT_RE",
    "VALID_ROLE_ACTIVITY_KINDS",
    "AgentStateRecord",
    "ExhaustionLedger",
    "ModelExhaustionEntry",
    "ModelPair",
    "RequiredText",
    "RoleActivityKind",
    "SingleLineText",
    "TurnErrorCategory",
    "WatchdogControlAction",
    "WatchdogPoolRepairResult",
    "WorkflowSessionRecord",
    "WorkflowState",
    "is_os_io_error_text",
]

# Built-in and custom workflows register the initial unedited configuration as exploration `#0`.
BASELINE_ID = "0"
_LOCAL_OWNER_ID = 0

OS_IO_ERROR_TEXT_RE = re.compile(
    r"\bdis[ck]\s+quota\s+exceeded\b"
    r"|\bno\s+space\s+left\s+on\s+device\b"
    r"|\b(?:edquot|enospc|erofs|emfile|enfile)\b"
    r"|\[errno\s+(?:5|12|24|28|30|69|122)\]"
    r"|\bread-only\s+file\s*system\b"
    r"|\btoo\s+many\s+open\s+files\b"
    r"|\binput/output\s+error\b"
    r"|\bdisk\s+full\b"
    r"|\b(?:storage|filesystem|inode)\s+quota\s+(?:exceeded|reached|exhausted)\b",
    re.IGNORECASE,
)


def is_os_io_error_text(detail: str | None) -> bool:
    """Return `True` when `detail` describes a host OS disk, quota (`EDQUOT`), or I/O failure."""
    return bool(detail and OS_IO_ERROR_TEXT_RE.search(detail))


_ANSI_ESCAPE_RE = re.compile(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\))")
_LINE_BREAK_WHITESPACE_RE = re.compile(r"\s*[\r\n\t\x0b\x0c\x85\u2028\u2029]+\s*")


def _normalize_single_line_text(value: object) -> object:
    """Strip ANSI escapes and collapse embedded line breaks, tabs, and control whitespace into single spaces."""
    if isinstance(value, str):
        cleaned = _ANSI_ESCAPE_RE.sub("", value)
        return _LINE_BREAK_WHITESPACE_RE.sub(" ", cleaned).strip()
    return value


# Non-empty string stripped of leading and trailing whitespace.
RequiredText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]

# Single-line `RequiredText` normalizing line breaks/tabs/ANSI and rejecting remaining control bytes.
SingleLineText = Annotated[
    RequiredText,
    BeforeValidator(_normalize_single_line_text),
    StringConstraints(pattern=r"^[^\x00-\x1f\x7f-\x9f" "\u2028\u2029" r"]+$"),
]


class WorkflowState(StrEnum):
    """Persisted outcomes and observed liveness states for a workflow session.

    Lifecycle transitions:
        RUNNING --> COMPLETED    (all workflow branches settled normally)
                +-> STOPPED      (stopped via `forersi stop`, Ctrl+C, deadline, or stop condition)
                +-> FAILED       (unhandled workflow exception)
                +-> INTERRUPTED  (observed when saved state is RUNNING but host process exited)
        UNKNOWN                  (host PID/timestamp missing or OS denied process inspection)
    """

    RUNNING = "running"
    COMPLETED = "completed"
    STOPPED = "stopped"
    FAILED = "failed"
    INTERRUPTED = "interrupted"
    UNKNOWN = "unknown"


class TurnErrorCategory(StrEnum):
    """Explicit upstream fault category replacing downstream prose string guessing."""

    QUOTA_EXHAUSTED = "quota_exhausted"
    AUTH_REQUIRED = "auth_required"
    UPSTREAM_API = "upstream_api"
    TERMINAL_DISCONNECT = "terminal_disconnect"
    OS_IO = "os_io"
    CONTEXT_OVERFLOW = "context_overflow"
    NON_RETRYABLE = "non_retryable"
    STEP_SUBMISSION = "step_submission"
    LOCK_CONTENTION = "lock_contention"
    HOST_RUNTIME = "host_runtime"


@dataclass(frozen=True, slots=True)
class WatchdogPoolRepairResult:
    """Typed cross-workflow result returned by `execute_watchdog_pool_repair(...)`."""

    invalidated_node_ids: tuple[str, ...] = ()
    demoted_mature_node_ids: tuple[str, ...] = ()
    partially_invalidated_node_labels: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    affected_descendants: tuple[str, ...] = ()
    updated_role_quotas: Mapping[str, int | Literal["unlimited"]] = field(default_factory=dict)
    rollback_notes: tuple[str, ...] = ()

    @property
    def has_changes(self) -> bool:
        """Return `True` when any node, label, or role quota was mutated."""
        return bool(
            self.invalidated_node_ids
            or self.demoted_mature_node_ids
            or self.partially_invalidated_node_labels
            or self.updated_role_quotas
        )


@dataclass(frozen=True, slots=True)
class WatchdogControlAction:
    """Typed Watchdog intervention command dispatched across `mailbox.sqlite3`."""

    action: str
    target: str = ""
    reason: str = ""
    sender: str = "watchdogs/watchdog"
    payload: Mapping[str, Any] = field(default_factory=dict)


class WorkflowSessionRecord(BaseModel):
    """Typed persistence boundary for `<session>/runtime/workflow.json`."""

    model_config = ConfigDict(extra="allow")

    workflow: str = ""
    workflow_source: str = ""
    state: str = WorkflowState.UNKNOWN.value
    pid: int | None = None
    process_created_at: float | None = None
    updated_at: float | None = None
    session_uuid: str | None = None
    working_directory: str | None = None
    agent_working_directory: str | None = None
    context_scope_root: str | None = None
    stop_reason: str | None = None
    stop_error_category: str | None = None
    report_outcome: str | None = None
    stopping_mode: str | None = None
    skills: list[str] = Field(default_factory=list)


class AgentStateRecord(BaseModel):
    """Typed persistence boundary for one member entry inside `runtime/agent_states.json`."""

    model_config = ConfigDict(extra="allow")

    workgroup: str
    agent: str
    role: str
    activity_kind: str = "working"
    harness: str = ""
    state: str = "ready"
    step: str | None = None
    turn_started_at_seconds: float | None = None
    item_ids: list[str] = Field(default_factory=list)
    model: str | None = None
    effort: str | None = None
    specialty: str | None = None
    skills: list[str] = Field(default_factory=list)
    knowledge: list[str] = Field(default_factory=list)
    active_subagents: int = 0
    max_subagents: int = 0
    native_session_id: str | None = None
    transcript_path: str | None = None
    tool_calls: int = 0
    account_profile: str | None = None
    account_label: str | None = None
    compaction_events: int = 0
    rotation_recommended: bool = False


@dataclass(frozen=True, slots=True)
class ModelExhaustionEntry:
    """Single-source exhaustion record for one `(harness, model)` pair."""

    reason: str = ""
    quota_tracked: bool = False


class ExhaustionLedger:
    """Single-owner in-memory exhaustion ledger shared across a parent workflow and attached sidecars."""

    def __init__(self) -> None:
        self._models_by_owner: dict[int, dict[ModelPair, ModelExhaustionEntry]] = {}
        self._harnesses_by_owner: dict[int, dict[CanonicalHarness, str]] = {}
        self._schedulers: weakref.WeakSet[AgentScheduler] = weakref.WeakSet()
        self._mark_seq: int = 0
        self._pair_mark_seq: dict[ModelPair, int] = {}
        self.version: int = 0

    def bind_scheduler(self, scheduler: AgentScheduler) -> None:
        self._schedulers.add(scheduler)

    def unbind_scheduler(self, scheduler: AgentScheduler) -> None:
        self._schedulers.discard(scheduler)

    def bound_schedulers(self) -> tuple[AgentScheduler, ...]:
        return tuple(self._schedulers)

    def all_configured_targets(self) -> tuple[set[ModelPair], set[CanonicalHarness]]:
        models: set[ModelPair] = set()
        harnesses: set[CanonicalHarness] = set()
        for sched in tuple(self._schedulers):
            m_set, h_set = sched.configured_targets()
            models.update(m_set)
            harnesses.update(h_set)
        return models, harnesses

    def is_harness_exhausted(self, harness: CanonicalHarness) -> bool:
        return any(harness in bucket for bucket in tuple(self._harnesses_by_owner.values()))

    def is_pair_exhausted(self, harness: CanonicalHarness, model: str | None) -> bool:
        return self.is_harness_exhausted(harness) or any(
            (harness, model) in bucket for bucket in tuple(self._models_by_owner.values())
        )

    def has_any_models(self) -> bool:
        return any(bool(b) for b in tuple(self._models_by_owner.values()))

    def has_any(self) -> bool:
        return self.has_any_models() or any(
            bool(b) for b in tuple(self._harnesses_by_owner.values())
        )

    def _merged_models(self) -> dict[ModelPair, ModelExhaustionEntry]:
        merged: dict[ModelPair, ModelExhaustionEntry] = {}
        for owner_id in sorted(
            self._models_by_owner, key=lambda oid: (oid == _LOCAL_OWNER_ID, oid)
        ):
            for pair, entry in tuple(self._models_by_owner.get(owner_id, {}).items()):
                prev = merged.get(pair)
                if prev is None:
                    merged[pair] = entry
                else:
                    reason = (
                        (entry.reason or prev.reason)
                        if owner_id == _LOCAL_OWNER_ID
                        else (prev.reason or entry.reason)
                    )
                    merged[pair] = ModelExhaustionEntry(
                        reason=reason,
                        quota_tracked=prev.quota_tracked or entry.quota_tracked,
                    )
        return merged

    def exhausted_models_snapshot(self) -> frozenset[ModelPair]:
        return frozenset(self._merged_models())

    def exhausted_harnesses_snapshot(self) -> dict[CanonicalHarness, str]:
        merged: dict[CanonicalHarness, str] = {}
        for oid, bucket in tuple(self._harnesses_by_owner.items()):
            if oid != _LOCAL_OWNER_ID:
                merged.update(bucket)
        if local := self._harnesses_by_owner.get(_LOCAL_OWNER_ID):
            merged.update(local)
        return merged

    def exhausted_reasons_snapshot(self) -> dict[ModelPair, str]:
        return {p: e.reason for p, e in self._merged_models().items() if e.reason}

    def quota_tracked_pairs_snapshot(self) -> tuple[ModelPair, ...]:
        return tuple(p for p, e in self._merged_models().items() if e.quota_tracked)

    def quota_tracked_pairs_with_seq(self) -> dict[ModelPair, int]:
        """Return `{pair: mark_seq}` snapshot for TOCTOU-safe off-loop recovery reconciliation."""
        return {
            pair: self._pair_mark_seq.get(pair, 0) for pair in self.quota_tracked_pairs_snapshot()
        }

    def reason_for(self, harness: CanonicalHarness, model: str | None) -> str:
        if (entry := self._merged_models().get((harness, model))) is not None and entry.reason:
            return entry.reason
        return self.exhausted_harnesses_snapshot().get(harness, "")

    def snapshot_for_sync(
        self,
    ) -> tuple[dict[ModelPair, ModelExhaustionEntry], dict[CanonicalHarness, str]]:
        return self._merged_models(), self.exhausted_harnesses_snapshot()

    def mark_model(
        self,
        pair: ModelPair,
        *,
        reason: str = "",
        quota_tracked: bool = False,
        overwrite_reason: bool = True,
    ) -> bool:
        self._mark_seq += 1
        self._pair_mark_seq[pair] = self._mark_seq
        local = self._models_by_owner.setdefault(_LOCAL_OWNER_ID, {})
        prior = local.get(pair)
        cleaned = reason.strip()
        prior_reason = prior.reason if prior is not None else ""
        next_entry = ModelExhaustionEntry(
            reason=(cleaned or prior_reason) if overwrite_reason else (prior_reason or cleaned),
            quota_tracked=(prior.quota_tracked if prior is not None else False) or quota_tracked,
        )
        if prior == next_entry:
            return False
        local[pair] = next_entry
        self.version += 1
        return True

    def clear_model(self, pair: ModelPair, *, expected_seq: int | None = None) -> bool:
        if expected_seq is not None and self._pair_mark_seq.get(pair, 0) != expected_seq:
            return False
        removed = False
        for owner_id in tuple(self._models_by_owner):
            bucket = self._models_by_owner[owner_id]
            if bucket.pop(pair, None) is not None:
                removed = True
                if not bucket:
                    self._models_by_owner.pop(owner_id, None)
        if removed:
            self._pair_mark_seq.pop(pair, None)
            self.version += 1
        return removed

    def mark_harness(self, harness: CanonicalHarness, reason: str) -> bool:
        local = self._harnesses_by_owner.setdefault(_LOCAL_OWNER_ID, {})
        if local.get(harness) == reason:
            return False
        local[harness] = reason
        self.version += 1
        return True

    def reconcile_harnesses(
        self,
        still_exhausted: Mapping[CanonicalHarness, str],
    ) -> list[CanonicalHarness]:
        mutated = False
        cleared: set[CanonicalHarness] = set()
        for owner_id in tuple(self._harnesses_by_owner):
            bucket = self._harnesses_by_owner[owner_id]
            for hk in tuple(bucket):
                if hk in still_exhausted:
                    if bucket[hk] != still_exhausted[hk]:
                        bucket[hk] = still_exhausted[hk]
                        mutated = True
                else:
                    bucket.pop(hk, None)
                    cleared.add(hk)
                    mutated = True
            if not bucket:
                self._harnesses_by_owner.pop(owner_id, None)
        if mutated:
            self.version += 1
        return sorted(cleared)

    def prune_unconfigured(
        self,
        configured_models: Collection[ModelPair],
        configured_harnesses: Collection[CanonicalHarness],
    ) -> bool:
        m_set, h_set = set(configured_models), set(configured_harnesses)
        mutated = False
        for owner_id in tuple(self._models_by_owner):
            bucket = self._models_by_owner[owner_id]
            for pair in tuple(bucket):
                if pair not in m_set:
                    bucket.pop(pair, None)
                    mutated = True
            if not bucket:
                self._models_by_owner.pop(owner_id, None)
        for owner_id in tuple(self._harnesses_by_owner):
            bucket_h = self._harnesses_by_owner[owner_id]
            for hk in tuple(bucket_h):
                if hk not in h_set:
                    bucket_h.pop(hk, None)
                    mutated = True
            if not bucket_h:
                self._harnesses_by_owner.pop(owner_id, None)
        if mutated:
            live_models = set(self._merged_models())
            for stale_pair in tuple(self._pair_mark_seq):
                if stale_pair not in live_models:
                    self._pair_mark_seq.pop(stale_pair, None)
            self.version += 1
        return mutated

    def apply_external_sync(
        self,
        source_id: int,
        snapshot: tuple[dict[ModelPair, ModelExhaustionEntry], dict[CanonicalHarness, str]],
    ) -> bool:
        src_models, src_harnesses = snapshot
        if src_models == self._models_by_owner.get(
            source_id, {}
        ) and src_harnesses == self._harnesses_by_owner.get(source_id, {}):
            return False
        if src_models:
            self._models_by_owner[source_id] = dict(src_models)
            for pair in src_models:
                self._mark_seq += 1
                self._pair_mark_seq[pair] = self._mark_seq
        else:
            self._models_by_owner.pop(source_id, None)
        if src_harnesses:
            self._harnesses_by_owner[source_id] = dict(src_harnesses)
        else:
            self._harnesses_by_owner.pop(source_id, None)
        self.version += 1
        return True

    def merge_from_ledger(self, other: ExhaustionLedger) -> bool:
        if other is self:
            return False
        mutated = False
        for pair, entry in tuple(other._merged_models().items()):
            mutated |= self.mark_model(
                pair,
                reason=entry.reason,
                quota_tracked=entry.quota_tracked,
                overwrite_reason=False,
            )
        local_h = self._harnesses_by_owner.get(_LOCAL_OWNER_ID, {})
        for hk, reason in tuple(other.exhausted_harnesses_snapshot().items()):
            if hk not in local_h:
                mutated |= self.mark_harness(hk, reason)
        return mutated
