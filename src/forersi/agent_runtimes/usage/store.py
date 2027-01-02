# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Shared token-usage value models, incremental JSONL ledgers, and append-only transcript mirroring.

Provides harness-neutral building blocks (`TokenUsage`, `PromptTokenTrace`, `MemberUsage`,
`MemberAccumulator`, `IncrementalFileLedger`, `IncrementalTranscriptTail`,
`update_incremental_jsonl_ledger`, `mirror_transcript_file`, and stat-keyed `MEMBER_USAGE_CACHE`)
consumed by per-adapter usage/runtime modules and aggregated by `forersi.agent_runtimes.usage.summary`.
"""

from __future__ import annotations

import copy
import json
import os
import re
import secrets
import shutil
import threading
from collections import OrderedDict, defaultdict
from collections.abc import Callable, Collection, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import BinaryIO

from forersi.agent_runtimes.account_profiles.session_keys import (
    parse_member_seat_and_generation,
    split_member_reference,
)
from forersi.agent_runtimes.usage.pricing import (
    ModelPricing,
    estimate_call_cost,
    float_field,
    int_field,
)
from forersi.config import WorkflowConfig
from forersi.sessions.location import owns_native_harness_storage
from forersi.utils.paths import replace_path
from forersi.workflow_runtimes.exploration_pool.task_state import normalize_budget_harness_key

type LedgerRecordApplier = Callable[["IncrementalFileLedger", dict[str, object]], None]

__all__ = [
    "AGENT_NUMBER_SUFFIX_RE",
    "JSONL_CACHE_LOCK",
    "MEMBER_USAGE_CACHE",
    "ROLE_LABELS_ZH",
    "ROLE_NOUNS_ZH",
    "FileUsageSnapshot",
    "IncrementalFileLedger",
    "IncrementalTranscriptTail",
    "MemberAccumulator",
    "MemberUsage",
    "PromptTokenTrace",
    "TailReadChunk",
    "TokenUsage",
    "can_use_claude_transcript_link",
    "decode_member_entry",
    "encode_member_stem",
    "infer_role_name",
    "localize_role_noun",
    "lookup_cached_member",
    "merge_codex_rollout_files",
    "mirror_transcript_file",
    "next_seat_member_name",
    "normalize_harness_usage_map",
    "parse_member_seat_and_generation",
    "parse_usage_map",
    "parse_usage_timestamp_seconds",
    "read_binding_text_strict",
    "read_checkpoint_retired_records",
    "resolve_canonical_member_target",
    "role_seat_prefix",
    "role_snake_name",
    "sort_usage_map",
    "split_member_reference",
    "stat_sig",
    "store_cached_member",
    "update_incremental_jsonl_ledger",
    "workgroup_rank",
]

MEMBER_ENTRY_RE = re.compile(r"^member-([0-9a-f]+)-([0-9a-f]+)(?:\.(.+))?$")
AGENT_NUMBER_SUFFIX_RE = re.compile(r"-(\d+)(?:-(\d+))?$")
_CAMEL_BOUNDARY_RE = re.compile(r"(?<!^)(?=[A-Z])")
MIRROR_PREFIX_CHECK_BYTES = 4096
MIRROR_CHUNK_BYTES = 262_144

BUILTIN_ROLE_NAMES: dict[str, str] = {
    "coordinator": "Coordinator",
    "supervisor": "Supervisor",
    "auditor": "Auditor",
    "verifier": "Verifier",
    "designer": "Designer",
    "explorer": "Explorer",
    "checker": "Checker",
    "experimenter": "Experimenter",
    "resource-manager": "ResourceManager",
    "resource_manager": "ResourceManager",
    "resourcemanager": "ResourceManager",
    "resource-managers": "ResourceManager",
    "resource_managers": "ResourceManager",
    "watchdog": "Watchdog",
    "knowledge": "Knowledge",
}
ROLE_LABELS_ZH: dict[str, str] = {
    "Coordinator": "协调",
    "Explorer": "探索",
    "Experimenter": "实验",
    "ResourceManager": "资源",
    "Checker": "审查",
    "Watchdog": "巡检",
    "Auditor": "稽核",
    "Verifier": "核验",
    "Supervisor": "监督",
    "Designer": "设计",
    "Knowledge": "知识",
}
ROLE_NOUNS_ZH: dict[str, str] = {
    "Coordinator": "协调者",
    "Explorer": "探索者",
    "Experimenter": "实验者",
    "ResourceManager": "资源管理者",
    "Checker": "审查者",
    "Watchdog": "巡检者",
    "Auditor": "稽核者",
    "Verifier": "核验者",
    "Supervisor": "监督者",
    "Designer": "设计者",
    "Knowledge": "知识",
}

MAX_CACHED_TRANSCRIPTS = 1_024
MAX_CACHED_MEMBERS = 2_048
MAX_CACHED_CHECKPOINTS = 256
JSONL_CACHE_LOCK = threading.RLock()
MIRROR_TARGET_LOCKS: tuple[threading.Lock, ...] = tuple(threading.Lock() for _ in range(64))
INCREMENTAL_FILE_STATE_CACHE: OrderedDict[
    tuple[Path, tuple[object, ...]],
    tuple[int, int, int, IncrementalFileLedger, FileUsageSnapshot],
] = OrderedDict()
MEMBER_USAGE_CACHE: OrderedDict[tuple[object, ...], MemberUsage | None] = OrderedDict()
_CHECKPOINT_RETIRED_LOCK = threading.RLock()
_CHECKPOINT_RETIRED_CACHE: OrderedDict[Path, tuple[tuple[int, int], dict[str, tuple[str, ...]]]] = (
    OrderedDict()
)


def _lru_put[K, V](cache: OrderedDict[K, V], key: K, value: V, max_size: int) -> list[K]:
    cache[key] = value
    cache.move_to_end(key)
    evicted: list[K] = []
    while len(cache) > max_size:
        evicted_key, _ = cache.popitem(last=False)
        evicted.append(evicted_key)
    return evicted


def role_seat_prefix(role_name: str) -> str:
    """Convert a role title (`ResourceManager`) to its kebab-case seat prefix (`resource-manager`)."""
    cleaned = role_name.strip()
    return (
        _CAMEL_BOUNDARY_RE.sub("-", cleaned).lower().replace("_", "-").strip("-") if cleaned else ""
    )


def role_snake_name(role_name: str) -> str:
    """Convert a role title (`ResourceManager`) to its snake_case identifier (`resource_manager`)."""
    return role_seat_prefix(role_name).replace("-", "_")


def parse_usage_timestamp_seconds(raw: object) -> float | None:
    """Parse an ISO-8601 string or epoch-s/ms numeric JSONL timestamp into Unix epoch seconds."""
    if isinstance(raw, int | float) and not isinstance(raw, bool):
        val = float(raw)
        return None if val <= 0.0 else (val / 1000.0 if val > 1e11 else val)
    if isinstance(raw, str) and (cleaned := raw.strip()):
        with suppress(ValueError):
            norm = f"{cleaned[:-1]}+00:00" if cleaned.endswith(("Z", "z")) else cleaned
            return datetime.fromisoformat(norm).timestamp()
    return None


@dataclass(frozen=True, slots=True)
class PromptTokenTrace:
    """Single-call prompt-token progression and explicit native compaction count."""

    call_count: int = 0
    latest_prompt_tokens: int = 0
    peak_prompt_tokens: int = 0
    compaction_events: int = 0
    conversation_key: str = ""
    root_model: str | None = None
    latest_call_timestamp: float | None = None
    latest_cache_read_ratio: float | None = None


@dataclass(frozen=True, slots=True)
class FileUsageSnapshot:
    """Immutable per-file incremental usage, prompt trace, and descendant-subagent summary."""

    by_model: dict[str, TokenUsage] = field(default_factory=dict)
    model_order: tuple[str, ...] = ()
    prompt_trace: PromptTokenTrace = field(default_factory=PromptTokenTrace)
    subagent_ids: tuple[str, ...] = ()
    current_model: str | None = None
    seen_events: frozenset[tuple[str, int]] = frozenset()


@dataclass(frozen=True, slots=True)
class TokenUsage:
    """Accumulated LLM call counts, normalized token categories, and USD cost estimate."""

    turns: int = 0
    input_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    output_tokens: int = 0
    cost_usd: float = 0.0
    priced_tokens: int = 0
    unpriced_tokens: int = 0

    @property
    def total_input_tokens(self) -> int:
        """Return total prompt tokens (`input_tokens + cache_read_tokens + cache_write_tokens`)."""
        return self.input_tokens + self.cache_read_tokens + self.cache_write_tokens

    @property
    def total_tokens(self) -> int:
        """Return total prompt and completion tokens across all calls."""
        return self.total_input_tokens + self.output_tokens

    @property
    def is_nonzero(self) -> bool:
        """Return whether any tokens or USD spend have been recorded."""
        return self.total_tokens > 0 or self.cost_usd > 0.0

    @property
    def rank(self) -> tuple[int, int, float, int]:
        """Monotonic ordering key favoring higher tokens, richer pricing, USD cost, and turn count."""
        return (self.total_tokens, self.priced_tokens, self.cost_usd, self.turns)

    @property
    def cache_hit_rate(self) -> float | None:
        """Return `cache_read_tokens / total_input_tokens` in `[0.0, 1.0]`, or `None` when zero input."""
        total_in = self.total_input_tokens
        return (self.cache_read_tokens / total_in) if total_in > 0 else None

    @property
    def has_cost(self) -> bool:
        """Return whether at least one token call matched a USD pricing rule or provider cost."""
        return self.priced_tokens > 0 or self.cost_usd > 0.0

    @property
    def fully_priced(self) -> bool:
        """Return whether every recorded token belonged to a priced model."""
        return self.total_tokens > 0 and self.unpriced_tokens == 0

    def add(self, other: TokenUsage) -> TokenUsage:
        """Return the component-wise sum of `self` and `other`."""
        return TokenUsage(
            turns=self.turns + other.turns,
            input_tokens=self.input_tokens + other.input_tokens,
            cache_read_tokens=self.cache_read_tokens + other.cache_read_tokens,
            cache_write_tokens=self.cache_write_tokens + other.cache_write_tokens,
            output_tokens=self.output_tokens + other.output_tokens,
            cost_usd=self.cost_usd + other.cost_usd,
            priced_tokens=self.priced_tokens + other.priced_tokens,
            unpriced_tokens=self.unpriced_tokens + other.unpriced_tokens,
        )

    def subtract_clamped(self, other: TokenUsage) -> TokenUsage:
        """Return non-negative `self - other` preserving `priced_tokens + unpriced_tokens == total_tokens`."""
        rem_in = max(0, self.input_tokens - other.input_tokens)
        rem_cr = max(0, self.cache_read_tokens - other.cache_read_tokens)
        rem_cw = max(0, self.cache_write_tokens - other.cache_write_tokens)
        rem_out = max(0, self.output_tokens - other.output_tokens)
        rem_total = rem_in + rem_cr + rem_cw + rem_out
        rem_unpriced = min(rem_total, max(0, self.unpriced_tokens - other.unpriced_tokens))
        return TokenUsage(
            turns=max(0, self.turns - other.turns),
            input_tokens=rem_in,
            cache_read_tokens=rem_cr,
            cache_write_tokens=rem_cw,
            output_tokens=rem_out,
            cost_usd=max(0.0, self.cost_usd - other.cost_usd),
            priced_tokens=max(0, rem_total - rem_unpriced),
            unpriced_tokens=rem_unpriced,
        )

    def merge_max(self, other: TokenUsage) -> TokenUsage:
        """Return the monotonic maximum of `self` and `other`, allowing unpriced->priced reclassification."""
        primary = other if other.rank > self.rank else self
        merged_total = primary.total_tokens
        merged_priced = min(merged_total, max(self.priced_tokens, other.priced_tokens))
        merged_unpriced = min(
            max(self.unpriced_tokens, other.unpriced_tokens), max(0, merged_total - merged_priced)
        )
        return TokenUsage(
            turns=max(self.turns, other.turns),
            input_tokens=primary.input_tokens,
            cache_read_tokens=primary.cache_read_tokens,
            cache_write_tokens=primary.cache_write_tokens,
            output_tokens=primary.output_tokens,
            cost_usd=max(self.cost_usd, other.cost_usd),
            priced_tokens=merged_priced,
            unpriced_tokens=merged_unpriced,
        )

    def split(self, parts: int) -> list[TokenUsage]:
        """Partition `self` into `parts` shares whose component-wise sum equals `self`."""
        if parts <= 1:
            return [self]

        def _share(total: int, idx: int) -> int:
            q, r = divmod(total, parts)
            return q + (1 if idx < r else 0)

        cost_share = self.cost_usd / parts
        return [
            TokenUsage(
                turns=_share(self.turns, idx),
                input_tokens=_share(self.input_tokens, idx),
                cache_read_tokens=_share(self.cache_read_tokens, idx),
                cache_write_tokens=_share(self.cache_write_tokens, idx),
                output_tokens=_share(self.output_tokens, idx),
                cost_usd=cost_share,
                priced_tokens=_share(self.priced_tokens, idx),
                unpriced_tokens=_share(self.unpriced_tokens, idx),
            )
            for idx in range(parts)
        ]

    def to_dict(self) -> dict[str, object]:
        """Serialize token counts and USD cost for `runtime/usage.json`."""
        return {
            "turns": self.turns,
            "input_tokens": self.input_tokens,
            "cache_read_tokens": self.cache_read_tokens,
            "cache_write_tokens": self.cache_write_tokens,
            "output_tokens": self.output_tokens,
            "total_tokens": self.total_tokens,
            "cost_usd": round(self.cost_usd, 6),
            "priced_tokens": self.priced_tokens,
            "unpriced_tokens": self.unpriced_tokens,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, object]) -> TokenUsage:
        """Deserialize a `TokenUsage` dictionary saved in `runtime/usage.json`."""
        return cls(
            turns=max(0, int_field(raw, "turns")),
            input_tokens=max(0, int_field(raw, "input_tokens")),
            cache_read_tokens=max(0, int_field(raw, "cache_read_tokens")),
            cache_write_tokens=max(0, int_field(raw, "cache_write_tokens")),
            output_tokens=max(0, int_field(raw, "output_tokens")),
            cost_usd=max(0.0, float_field(raw, "cost_usd")),
            priced_tokens=max(0, int_field(raw, "priced_tokens")),
            unpriced_tokens=max(0, int_field(raw, "unpriced_tokens")),
        )


@dataclass(frozen=True, slots=True)
class MemberUsage:
    """Aggregated token usage and USD cost for one `(workgroup, agent, harness)` runtime record."""

    workgroup: str
    agent: str
    role: str
    harness: str
    models: tuple[str, ...]
    usage: TokenUsage
    by_model: dict[str, TokenUsage] = field(default_factory=dict)
    active_prompt_trace: PromptTokenTrace | None = field(default=None, compare=False, repr=False)
    root_prompt_traces: tuple[PromptTokenTrace, ...] = field(default=(), compare=False, repr=False)

    def to_dict(self) -> dict[str, object]:
        """Serialize member usage for `runtime/usage.json`."""
        return {
            "workgroup": self.workgroup,
            "agent": self.agent,
            "role": self.role,
            "harness": self.harness,
            "models": list(self.models),
            "usage": self.usage.to_dict(),
            "by_model": {model: usage.to_dict() for model, usage in self.by_model.items()},
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, object]) -> MemberUsage:
        """Deserialize a `MemberUsage` entry from `runtime/usage.json`."""
        raw_models = raw.get("models")
        models = (
            tuple(str(item) for item in raw_models if isinstance(item, str) and item)
            if isinstance(raw_models, list)
            else ()
        )
        raw_usage = raw.get("usage")
        raw_harness = str(raw.get("harness") or "").strip()
        return cls(
            workgroup=str(raw.get("workgroup") or ""),
            agent=str(raw.get("agent") or ""),
            role=str(raw.get("role") or ""),
            harness="agy" if raw_harness == "antigravity" else raw_harness,
            models=models,
            usage=TokenUsage.from_dict(raw_usage)
            if isinstance(raw_usage, Mapping)
            else TokenUsage(),
            by_model=parse_usage_map(raw.get("by_model")),
        )


class MemberAccumulator:
    """Accumulate normalized model calls into an immutable `MemberUsage` snapshot."""

    __slots__ = (
        "agent",
        "by_model",
        "harness",
        "model_order",
        "role",
        "root_prompt_traces",
        "workgroup",
    )

    def __init__(self, workgroup: str, agent: str, role: str, harness: str) -> None:
        self.workgroup = workgroup
        self.agent = agent
        self.role = role
        self.harness = harness
        self.by_model: dict[str, TokenUsage] = defaultdict(TokenUsage)
        self.model_order: list[str] = []
        self.root_prompt_traces: list[PromptTokenTrace] = []

    def record_root_prompt_trace(self, trace: PromptTokenTrace) -> None:
        """Record a root/parent conversation's `PromptTokenTrace`."""
        if trace.call_count > 0 or trace.compaction_events > 0:
            self.root_prompt_traces.append(trace)

    def merge_model_usage(
        self,
        by_model: Mapping[str, TokenUsage],
        model_order: Sequence[str] = (),
    ) -> None:
        """Merge pre-aggregated per-model `TokenUsage` maps in O(models)."""
        for label in dict.fromkeys((*model_order, *by_model.keys())):
            usage = by_model.get(label)
            if usage is None or not usage.is_nonzero:
                continue
            if label not in self.by_model:
                self.model_order.append(label)
            self.by_model[label] = self.by_model[label].add(usage)

    def build(self, *, active_prompt_trace: PromptTokenTrace | None = None) -> MemberUsage:
        """Finalize accumulated calls into a `MemberUsage`."""
        total = TokenUsage()
        for usage in self.by_model.values():
            total = total.add(usage)
        return MemberUsage(
            workgroup=self.workgroup,
            agent=self.agent,
            role=self.role,
            harness=self.harness,
            models=tuple(self.model_order),
            usage=total,
            by_model=dict(self.by_model),
            active_prompt_trace=active_prompt_trace,
            root_prompt_traces=tuple(self.root_prompt_traces),
        )


class IncrementalFileLedger:
    """Per-transcript replace-by-key incremental state updated strictly on newly appended JSONL lines."""

    __slots__ = (
        "appended_by_model",
        "by_model",
        "calls_by_key",
        "conversation_key",
        "current_model",
        "frozen_seen_events",
        "frozen_seen_events_len",
        "harness",
        "line_index",
        "model_order",
        "prev_counts",
        "pricing_overrides",
        "prompt_tracker",
        "seen_events",
        "subagent_id_set",
        "subagent_ids",
        "upserted_by_model",
        "upserted_dirty",
    )

    def __init__(
        self,
        harness: str,
        pricing_overrides: Mapping[str, ModelPricing],
        *,
        initial_model: str | None = None,
        conversation_key: str = "",
    ) -> None:
        self.harness = harness
        self.pricing_overrides = pricing_overrides
        self.conversation_key = conversation_key
        self.by_model: dict[str, TokenUsage] = {}
        self.model_order: list[str] = []
        self.calls_by_key: dict[object, tuple[str, TokenUsage]] = {}
        self.upserted_by_model: dict[str, TokenUsage] = {}
        self.appended_by_model: dict[str, TokenUsage] = {}
        self.upserted_dirty: bool = False
        self.prompt_tracker = PromptTracker()
        self.subagent_ids: list[str] = []
        self.subagent_id_set: set[str] = set()
        self.current_model: str | None = initial_model
        self.prev_counts: tuple[int, int, int, int, int] = (0, 0, 0, 0, 0)
        self.seen_events: set[tuple[str, int]] = set()
        self.frozen_seen_events: frozenset[tuple[str, int]] = frozenset()
        self.frozen_seen_events_len: int = 0
        self.line_index: int = 0

    def _prepare_call(
        self,
        call_key: object,
        model: str | None,
        *,
        input_tokens: int,
        cache_read_tokens: int,
        cache_write_tokens: int,
        cache_write_1h_tokens: int,
        output_tokens: int,
        provider_cost_usd: float | None,
        prompt_tokens: int,
        tier_input_tokens: int | None,
        track_root_model: bool,
        timestamp_seconds: float | None,
    ) -> tuple[str, TokenUsage] | None:
        if prompt_tokens > 0:
            self.prompt_tracker.record_call(
                call_key,
                prompt_tokens,
                cache_read_tokens=max(0, cache_read_tokens),
                total_input_tokens=max(0, input_tokens + cache_read_tokens + cache_write_tokens),
                timestamp_seconds=timestamp_seconds,
            )
        built = build_normalized_call_usage(
            self.harness,
            model,
            input_tokens=input_tokens,
            cache_read_tokens=cache_read_tokens,
            cache_write_tokens=cache_write_tokens,
            cache_write_1h_tokens=cache_write_1h_tokens,
            output_tokens=output_tokens,
            peak_input_tokens=tier_input_tokens,
            provider_cost_usd=provider_cost_usd,
            pricing_overrides=self.pricing_overrides,
        )
        if built is None:
            return None
        if (
            track_root_model
            and (clean_model := (model.strip() if model and model.strip() else None))
            and not (clean_model.startswith("<") and clean_model.endswith(">"))
        ):
            self.current_model = clean_model
        return built

    def upsert_call(
        self,
        call_key: object,
        model: str | None,
        *,
        input_tokens: int,
        cache_read_tokens: int = 0,
        cache_write_tokens: int = 0,
        cache_write_1h_tokens: int = 0,
        output_tokens: int,
        provider_cost_usd: float | None = None,
        prompt_tokens: int = 0,
        tier_input_tokens: int | None = None,
        track_root_model: bool = True,
        timestamp_seconds: float | None = None,
    ) -> None:
        """Insert or replace one streaming API call by key in O(1) without delta subtraction."""
        built = self._prepare_call(
            call_key,
            model,
            input_tokens=input_tokens,
            cache_read_tokens=cache_read_tokens,
            cache_write_tokens=cache_write_tokens,
            cache_write_1h_tokens=cache_write_1h_tokens,
            output_tokens=output_tokens,
            provider_cost_usd=provider_cost_usd,
            prompt_tokens=prompt_tokens,
            tier_input_tokens=tier_input_tokens,
            track_root_model=track_root_model,
            timestamp_seconds=timestamp_seconds,
        )
        prior = self.calls_by_key.get(call_key)
        if built is None or prior == built:
            return
        label, call_usage = built
        self.calls_by_key[call_key] = built
        if label not in self.model_order:
            self.model_order.append(label)
        if prior is None and not self.upserted_dirty:
            prev = self.upserted_by_model.get(label)
            self.upserted_by_model[label] = call_usage if prev is None else prev.add(call_usage)
        else:
            self.upserted_dirty = True

    def append_call(
        self,
        model: str | None,
        *,
        input_tokens: int,
        cache_read_tokens: int = 0,
        cache_write_tokens: int = 0,
        cache_write_1h_tokens: int = 0,
        output_tokens: int,
        provider_cost_usd: float | None = None,
        prompt_tokens: int = 0,
        tier_input_tokens: int | None = None,
        call_id: object | None = None,
        timestamp_seconds: float | None = None,
    ) -> None:
        """Append one unique sequential API call (Codex cumulative deltas) in O(1)."""
        built = self._prepare_call(
            self.line_index if call_id is None else call_id,
            model,
            input_tokens=input_tokens,
            cache_read_tokens=cache_read_tokens,
            cache_write_tokens=cache_write_tokens,
            cache_write_1h_tokens=cache_write_1h_tokens,
            output_tokens=output_tokens,
            provider_cost_usd=provider_cost_usd,
            prompt_tokens=prompt_tokens,
            tier_input_tokens=tier_input_tokens,
            track_root_model=True,
            timestamp_seconds=timestamp_seconds,
        )
        if built is None:
            return
        label, call_usage = built
        if label not in self.model_order:
            self.model_order.append(label)
        prev = self.appended_by_model.get(label)
        self.appended_by_model[label] = call_usage if prev is None else prev.add(call_usage)

    def _flush_totals(self) -> None:
        if self.upserted_dirty:
            rebuilt: dict[str, TokenUsage] = {}
            for label, call_usage in self.calls_by_key.values():
                rebuilt[label] = rebuilt.get(label, TokenUsage()).add(call_usage)
            self.upserted_by_model = rebuilt
            self.upserted_dirty = False
        self.by_model = {}
        active_order: list[str] = []
        for label in self.model_order:
            up, ap = self.upserted_by_model.get(label), self.appended_by_model.get(label)
            if up is not None and ap is not None:
                self.by_model[label] = up.add(ap)
                active_order.append(label)
            elif (single := up if up is not None else ap) is not None:
                self.by_model[label] = single
                active_order.append(label)
        self.model_order = active_order

    def add_subagent_ids(self, raw_ids: Sequence[str]) -> None:
        """Record unique lowercase descendant subagent conversation IDs discovered in this file."""
        for raw_id in raw_ids:
            if (norm := raw_id.strip().lower()) and norm not in self.subagent_id_set:
                self.subagent_id_set.add(norm)
                self.subagent_ids.append(norm)

    def snapshot(self) -> FileUsageSnapshot:
        """Return an immutable `FileUsageSnapshot` of all committed records in this ledger."""
        self._flush_totals()
        if len(self.seen_events) != self.frozen_seen_events_len:
            self.frozen_seen_events = frozenset(self.seen_events)
            self.frozen_seen_events_len = len(self.seen_events)
        return FileUsageSnapshot(
            by_model=dict(self.by_model),
            model_order=tuple(self.model_order),
            prompt_trace=self.prompt_tracker.snapshot(
                conversation_key=self.conversation_key, root_model=self.current_model
            ),
            subagent_ids=tuple(self.subagent_ids),
            current_model=self.current_model,
            seen_events=self.frozen_seen_events,
        )

    def clone_for_transient_tail(self) -> IncrementalFileLedger:
        """Clone ledger state when folding a non-newline-terminated EOF line without mutating cache."""
        self._flush_totals()
        copied = copy.copy(self)
        copied.by_model = dict(self.by_model)
        copied.model_order = list(self.model_order)
        copied.calls_by_key = dict(self.calls_by_key)
        copied.upserted_by_model = dict(self.upserted_by_model)
        copied.appended_by_model = dict(self.appended_by_model)
        copied.prompt_tracker = self.prompt_tracker.clone()
        copied.subagent_ids = list(self.subagent_ids)
        copied.subagent_id_set = set(self.subagent_id_set)
        copied.seen_events = set(self.seen_events)
        return copied


class PromptTracker:
    """Track single-call prompt-token watermarks and explicit native compaction counts."""

    __slots__ = (
        "active_cache_read_tokens",
        "active_call_id",
        "active_prompt_tokens",
        "active_timestamp_seconds",
        "active_total_input_tokens",
        "call_count",
        "committed_compactions",
        "committed_peak",
        "explicit_compaction_pending",
        "last_committed_cache_read_ratio",
        "last_committed_timestamp_seconds",
        "last_committed_total_input_tokens",
        "seen_call_ids",
    )

    def __init__(self) -> None:
        self.call_count: int = 0
        self.committed_peak: int = 0
        self.committed_compactions: int = 0
        self.active_call_id: object | None = None
        self.active_prompt_tokens: int = 0
        self.active_cache_read_tokens: int = 0
        self.active_total_input_tokens: int = 0
        self.active_timestamp_seconds: float | None = None
        self.last_committed_timestamp_seconds: float | None = None
        self.last_committed_total_input_tokens: int = 0
        self.last_committed_cache_read_ratio: float | None = None
        self.seen_call_ids: set[object] = set()
        self.explicit_compaction_pending: bool = False

    def _active_cache_ratio(self) -> float | None:
        if self.active_total_input_tokens <= 0:
            return None
        prev_in = self.last_committed_total_input_tokens
        denom = (
            min(prev_in, self.active_total_input_tokens)
            if (prev_in >= 2048 and not self.explicit_compaction_pending)
            else self.active_total_input_tokens
        )
        return round(min(1.0, max(0.0, self.active_cache_read_tokens / denom)), 4)

    def record_call(
        self,
        call_id: object,
        prompt_tokens: int,
        *,
        cache_read_tokens: int = 0,
        total_input_tokens: int = 0,
        timestamp_seconds: float | None = None,
    ) -> None:
        """Record one API call's prompt size and cache stats; streaming chunks update in place."""
        if prompt_tokens <= 0:
            return
        resolved_total_in = max(prompt_tokens, total_input_tokens)
        if self.active_call_id is not None and call_id == self.active_call_id:
            self.active_prompt_tokens = prompt_tokens
            self.active_cache_read_tokens = max(0, cache_read_tokens)
            self.active_total_input_tokens = resolved_total_in
            if timestamp_seconds is not None:
                self.active_timestamp_seconds = timestamp_seconds
            self.explicit_compaction_pending = False
            return
        if call_id in self.seen_call_ids:
            return
        self.explicit_compaction_pending = False
        if self.active_call_id is not None:
            self.commit_active()
        self.active_call_id = call_id
        self.active_prompt_tokens = prompt_tokens
        self.active_cache_read_tokens = max(0, cache_read_tokens)
        self.active_total_input_tokens = resolved_total_in
        self.active_timestamp_seconds = timestamp_seconds
        self.seen_call_ids.add(call_id)
        self.call_count += 1

    def record_compaction(self, event_id: object | None = None) -> None:
        """Record an explicit transcript compaction marker and clear pre-compaction watermarks."""
        if event_id is not None:
            if event_id in self.seen_call_ids:
                return
            self.seen_call_ids.add(event_id)
        if self.explicit_compaction_pending:
            return
        self.commit_active()
        self.committed_compactions += 1
        self.committed_peak = 0
        self.last_committed_total_input_tokens = 0
        self.active_call_id = None
        self.active_prompt_tokens = 0
        self.active_cache_read_tokens = 0
        self.active_total_input_tokens = 0
        self.active_timestamp_seconds = None
        self.explicit_compaction_pending = True

    def commit_active(self) -> None:
        """Fold `active_prompt_tokens` and timestamp into committed peak and latest cache ratio."""
        if self.active_prompt_tokens <= 0:
            return
        if (ratio := self._active_cache_ratio()) is not None:
            self.last_committed_cache_read_ratio = ratio
        if self.active_timestamp_seconds is not None:
            self.last_committed_timestamp_seconds = (
                max(self.last_committed_timestamp_seconds, self.active_timestamp_seconds)
                if self.last_committed_timestamp_seconds is not None
                else self.active_timestamp_seconds
            )
        if self.active_total_input_tokens > 0:
            self.last_committed_total_input_tokens = self.active_total_input_tokens
        self.committed_peak = max(self.committed_peak, self.active_prompt_tokens)

    def snapshot(
        self, *, conversation_key: str = "", root_model: str | None = None
    ) -> PromptTokenTrace:
        """Return an immutable `PromptTokenTrace` reflecting all recorded calls including active."""
        peak = max(self.committed_peak, self.active_prompt_tokens)
        latest_ts = self.last_committed_timestamp_seconds
        latest_ratio = self.last_committed_cache_read_ratio
        if self.active_prompt_tokens > 0:
            if self.active_timestamp_seconds is not None:
                latest_ts = (
                    max(latest_ts, self.active_timestamp_seconds)
                    if latest_ts is not None
                    else self.active_timestamp_seconds
                )
            if (active_ratio := self._active_cache_ratio()) is not None:
                latest_ratio = active_ratio
        return PromptTokenTrace(
            call_count=self.call_count,
            latest_prompt_tokens=max(0, self.active_prompt_tokens),
            peak_prompt_tokens=max(0, peak),
            compaction_events=self.committed_compactions,
            conversation_key=conversation_key,
            root_model=root_model,
            latest_call_timestamp=latest_ts,
            latest_cache_read_ratio=latest_ratio,
        )

    def clone(self) -> PromptTracker:
        """Return a shallow copy used when folding an incomplete non-newline-terminated EOF line."""
        copied = copy.copy(self)
        copied.seen_call_ids = set(self.seen_call_ids)
        return copied


@dataclass(frozen=True, slots=True)
class TailReadChunk:
    """Immutable `O(delta_bytes)` read result from `IncrementalTranscriptTail`."""

    ino: int = 0
    mtime_ns: int = 0
    size: int = 0
    start_offset: int = 0
    committed_offset: int = 0
    complete_bytes: bytes = b""
    trailing_bytes: bytes = b""
    reset: bool = False
    unchanged: bool = True


@dataclass(frozen=True, slots=True)
class _TailCursor:
    ino: int
    mtime_ns: int
    size: int
    committed_offset: int


class IncrementalTranscriptTail:
    """Thread-safe `O(delta_bytes)` incremental tail reader with `RLock` and bounded LRU eviction."""

    def __init__(self, *, max_entries: int = MAX_CACHED_TRANSCRIPTS) -> None:
        self._max_entries = max(1, int(max_entries))
        self._lock = threading.RLock()
        self._stripe_locks: tuple[threading.RLock, ...] = tuple(
            threading.RLock() for _ in range(64)
        )
        self._cursors: OrderedDict[tuple[Path, object], _TailCursor] = OrderedDict()

    @property
    def lock(self) -> threading.RLock:
        """Expose the internal `RLock` for callers pairing derived per-file state atomically."""
        return self._lock

    def stripe_lock_for(self, cache_key: tuple[Path, object]) -> threading.RLock:
        """Return the striped per-key `RLock` serializing concurrent reads of the same file."""
        return self._stripe_locks[hash(cache_key) % len(self._stripe_locks)]

    def _unchanged_if_matches(
        self, cache_key: tuple[Path, object], st: os.stat_result
    ) -> tuple[_TailCursor | None, TailReadChunk | None]:
        with self._lock:
            cursor = self._cursors.get(cache_key)
            if (
                cursor is not None
                and cursor.ino == st.st_ino
                and cursor.mtime_ns == st.st_mtime_ns
                and cursor.size == st.st_size
                and cursor.committed_offset == st.st_size
            ):
                self._cursors.move_to_end(cache_key)
                return cursor, TailReadChunk(
                    ino=cursor.ino,
                    mtime_ns=cursor.mtime_ns,
                    size=cursor.size,
                    start_offset=cursor.committed_offset,
                    committed_offset=cursor.committed_offset,
                    unchanged=True,
                )
            return cursor, None

    def read_delta(
        self,
        path: Path,
        *,
        key: object = None,
        strict_io: bool = False,
    ) -> TailReadChunk:
        """Read strictly newly appended bytes since the last committed newline offset."""
        try:
            resolved = path.resolve()
            file_stat = resolved.stat()
        except OSError:
            if strict_io:
                raise
            return TailReadChunk()

        cache_key = (resolved, key)
        _, fast_hit = self._unchanged_if_matches(cache_key, file_stat)
        if fast_hit is not None:
            return fast_hit

        with self.stripe_lock_for(cache_key):
            try:
                with resolved.open("rb") as stream:
                    open_stat = os.fstat(stream.fileno())
                    cursor, locked_hit = self._unchanged_if_matches(cache_key, open_stat)
                    if locked_hit is not None:
                        return locked_hit

                    if (
                        cursor is not None
                        and open_stat.st_ino != 0
                        and cursor.ino == open_stat.st_ino
                        and open_stat.st_size >= cursor.committed_offset
                    ):
                        start_offset, reset = cursor.committed_offset, False
                    else:
                        start_offset, reset = 0, True

                    if start_offset > 0:
                        stream.seek(start_offset)
                    chunk = stream.read()
                    end_stat = os.fstat(stream.fileno())
                    if end_stat.st_size < start_offset:
                        start_offset, reset = 0, True
                        stream.seek(0)
                        chunk = stream.read()
                        end_stat = os.fstat(stream.fileno())
            except OSError:
                if strict_io:
                    raise
                return TailReadChunk()

            # Report `read_end_offset` when concurrent appends occurred between `read()` and `fstat()`.
            read_end_offset = start_offset + len(chunk)
            if end_stat.st_size == read_end_offset:
                reported_size, reported_mtime_ns = end_stat.st_size, end_stat.st_mtime_ns
            else:
                reported_size, reported_mtime_ns = read_end_offset, open_stat.st_mtime_ns

            last_nl = chunk.rfind(b"\n")
            if last_nl >= 0:
                complete_bytes, trailing_bytes = chunk[: last_nl + 1], chunk[last_nl + 1 :]
                committed_offset = start_offset + len(complete_bytes)
            else:
                complete_bytes, trailing_bytes, committed_offset = b"", chunk, start_offset

            new_cursor = _TailCursor(
                ino=end_stat.st_ino,
                mtime_ns=reported_mtime_ns,
                size=reported_size,
                committed_offset=committed_offset,
            )
            with self._lock:
                _lru_put(self._cursors, cache_key, new_cursor, self._max_entries)

            return TailReadChunk(
                ino=end_stat.st_ino,
                mtime_ns=reported_mtime_ns,
                size=reported_size,
                start_offset=start_offset,
                committed_offset=committed_offset,
                complete_bytes=complete_bytes,
                trailing_bytes=trailing_bytes,
                reset=reset,
                unchanged=False,
            )

    def forget(self, path: Path, *, key: object = None) -> None:
        """Remove a tracked `(path, key)` cursor from the bounded LRU."""
        with suppress(OSError):
            resolved = path.resolve()
            with self._lock:
                self._cursors.pop((resolved, key), None)

    def clear(self) -> None:
        """Clear all cached cursors."""
        with self._lock:
            self._cursors.clear()


_JSONL_LEDGER_TAIL = IncrementalTranscriptTail(max_entries=MAX_CACHED_TRANSCRIPTS)


def update_incremental_jsonl_ledger(
    path: Path,
    *,
    state_key: tuple[object, ...],
    harness: str,
    pricing_overrides: Mapping[str, ModelPricing],
    apply_record: LedgerRecordApplier,
    initial_model: str | None = None,
    conversation_key: str = "",
    strict_io: bool = False,
) -> FileUsageSnapshot:
    """Incrementally fold only newly appended bytes of `path` into a cached `FileUsageSnapshot`."""
    try:
        resolved = path.resolve()
        file_stat = resolved.stat()
    except OSError:
        if strict_io:
            raise
        return FileUsageSnapshot()

    cache_key = (resolved, state_key)
    sig = (file_stat.st_ino, file_stat.st_mtime_ns, file_stat.st_size)
    with JSONL_CACHE_LOCK:
        cached = INCREMENTAL_FILE_STATE_CACHE.get(cache_key)
        if cached is not None and cached[:3] == sig:
            INCREMENTAL_FILE_STATE_CACHE.move_to_end(cache_key)
            return cached[4]

    with _JSONL_LEDGER_TAIL.stripe_lock_for(cache_key):
        with JSONL_CACHE_LOCK:
            prior_cached = INCREMENTAL_FILE_STATE_CACHE.get(cache_key)
            if prior_cached is not None and prior_cached[:3] == sig:
                INCREMENTAL_FILE_STATE_CACHE.move_to_end(cache_key)
                return prior_cached[4]

        # Pin `prior_cached` locally across `read_delta`; if absent, force a full replay.
        if prior_cached is None:
            _JSONL_LEDGER_TAIL.forget(resolved, key=state_key)

        delta = _JSONL_LEDGER_TAIL.read_delta(resolved, key=state_key, strict_io=strict_io)
        if delta.ino == 0 and delta.size == 0 and delta.unchanged:
            return FileUsageSnapshot()

        ledger = (
            prior_cached[3]
            if prior_cached is not None and not delta.reset
            else IncrementalFileLedger(
                harness,
                pricing_overrides,
                initial_model=initial_model,
                conversation_key=conversation_key or f"{harness}:{delta.ino}",
            )
        )

        if delta.complete_bytes:
            for raw_line in delta.complete_bytes.decode("utf-8", errors="replace").splitlines():
                if not (stripped := raw_line.strip()):
                    continue
                with suppress(ValueError):
                    if isinstance(parsed := json.loads(stripped), dict):
                        ledger.line_index += 1
                        apply_record(ledger, parsed)

        returned_snapshot = ledger.snapshot()
        if tail := delta.trailing_bytes.strip():
            with suppress(ValueError):
                if isinstance(
                    tail_parsed := json.loads(tail.decode("utf-8", errors="replace")), dict
                ):
                    transient = ledger.clone_for_transient_tail()
                    transient.line_index += 1
                    apply_record(transient, tail_parsed)
                    returned_snapshot = transient.snapshot()

        with JSONL_CACHE_LOCK:
            evicted = _lru_put(
                INCREMENTAL_FILE_STATE_CACHE,
                cache_key,
                (delta.ino, delta.mtime_ns, delta.size, ledger, returned_snapshot),
                MAX_CACHED_TRANSCRIPTS,
            )
            for evicted_key in evicted:
                _JSONL_LEDGER_TAIL.forget(evicted_key[0], key=evicted_key[1])
        return returned_snapshot


def mirror_transcript_file(source: Path, target: Path) -> bool:
    """Mirror append-only transcript `source` into `target`, serialized per target with atomic fallback."""
    try:
        resolved_target = target.resolve(strict=False)
    except OSError:
        resolved_target = target.absolute()
    with MIRROR_TARGET_LOCKS[hash(resolved_target) % len(MIRROR_TARGET_LOCKS)]:
        try:
            src_stat = source.stat()
        except OSError:
            return False
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            tgt_stat = target.stat()
        except OSError:
            tgt_stat = None

        if tgt_stat is not None:
            if os.path.samestat(src_stat, tgt_stat) or (
                tgt_stat.st_size == src_stat.st_size
                and tgt_stat.st_mtime_ns == src_stat.st_mtime_ns
            ):
                return False
            if 0 < tgt_stat.st_size < src_stat.st_size:
                with suppress(OSError):
                    written = 0
                    did_append = False
                    appended_utime: tuple[int, int] | None = None
                    with source.open("rb") as src_fh, target.open("r+b") as tgt_fh:
                        open_src, open_tgt = (
                            os.fstat(src_fh.fileno()),
                            os.fstat(tgt_fh.fileno()),
                        )
                        if (
                            open_src.st_ino == src_stat.st_ino
                            and 0 < open_tgt.st_size < open_src.st_size
                            and handles_match_strict_prefix(src_fh, tgt_fh, open_tgt.st_size)
                        ):
                            src_fh.seek(open_tgt.st_size)
                            tgt_fh.seek(open_tgt.st_size)
                            tgt_fh.truncate(open_tgt.st_size)
                            while buf := src_fh.read(MIRROR_CHUNK_BYTES):
                                tgt_fh.write(buf)
                                written += len(buf)
                            tgt_fh.flush()
                            end_stat = os.fstat(src_fh.fileno())
                            if open_tgt.st_size + written == end_stat.st_size:
                                appended_utime = (end_stat.st_atime_ns, end_stat.st_mtime_ns)
                            did_append = True
                    if did_append:
                        if appended_utime is not None:
                            with suppress(OSError):
                                os.utime(target, ns=appended_utime)
                        return written > 0
            if (
                tgt_stat.st_size == src_stat.st_size
                and 0 < tgt_stat.st_size <= MIRROR_PREFIX_CHECK_BYTES * 2
                and target_is_strict_prefix(source, target, tgt_stat.st_size)
            ):
                with suppress(OSError):
                    os.utime(target, ns=(src_stat.st_atime_ns, src_stat.st_mtime_ns))
                return False

        temp_target = target.with_name(
            f".{target.name}.mirror-{os.getpid()}-{threading.get_ident()}-{secrets.token_hex(4)}.tmp"
        )
        try:
            shutil.copy2(source, temp_target)
            replace_path(temp_target, target)
            return True
        except OSError:
            with suppress(OSError):
                temp_target.unlink(missing_ok=True)
            return False


def stat_sig(path: Path) -> tuple[int, int] | None:
    """Return `(st_mtime_ns, st_size)` for `path`, or `None` when absent."""
    try:
        st = path.stat()
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def read_binding_text_strict(path: Path) -> tuple[str | None, tuple[int, int] | None]:
    """Read optional UTF-8 binding `path` without masking locks or mid-replace races."""
    try:
        with path.open("rb") as handle:
            file_stat = os.fstat(handle.fileno())
            raw = handle.read()
        return raw.decode("utf-8", errors="replace"), (file_stat.st_mtime_ns, file_stat.st_size)
    except FileNotFoundError:
        if stat_sig(path) is not None:
            raise
        return None, None


def lookup_cached_member(key: tuple[object, ...]) -> tuple[bool, MemberUsage | None]:
    """Look up a previously computed `MemberUsage` snapshot by file-stat signature."""
    with JSONL_CACHE_LOCK:
        if key in MEMBER_USAGE_CACHE:
            MEMBER_USAGE_CACHE.move_to_end(key)
            return True, MEMBER_USAGE_CACHE[key]
    return False, None


def store_cached_member(key: tuple[object, ...], member: MemberUsage | None) -> None:
    """Store a computed `MemberUsage` snapshot in the bounded LRU cache."""
    with JSONL_CACHE_LOCK:
        _lru_put(MEMBER_USAGE_CACHE, key, member, MAX_CACHED_MEMBERS)


def encode_member_stem(workgroup: str, agent: str) -> str:
    """Encode `(workgroup, agent)` into `member-<workgroup_hex>-<agent_hex>`."""
    return f"member-{workgroup.encode('utf-8').hex()}-{agent.encode('utf-8').hex()}"


def decode_member_entry(filename: str) -> tuple[str, str, str | None] | None:
    """Decode `member-<workgroup_hex>-<agent_hex>[.<ext>]` into `(workgroup, agent, ext)`."""
    if (match := MEMBER_ENTRY_RE.match(filename)) is None:
        return None
    try:
        return (
            bytes.fromhex(match[1]).decode("utf-8"),
            bytes.fromhex(match[2]).decode("utf-8"),
            match[3],
        )
    except ValueError:
        return None


def _parse_seat_with_explicit_generation(agent_name: str) -> tuple[str, int, int, bool]:
    _, bare_agent = split_member_reference(agent_name)
    cleaned = bare_agent or agent_name.strip()
    parts = cleaned.split("-")
    if (
        len(parts) >= 3
        and parts[-2].isdecimal()
        and parts[-1].isdecimal()
        and (p := "-".join(parts[:-2]))
    ):
        return (p, int(parts[-2]), int(parts[-1]), True)
    if len(parts) >= 2 and parts[-1].isdecimal() and (p := "-".join(parts[:-1])):
        return (p, int(parts[-1]), 1, False)
    return (cleaned, 0, 1, False)


def resolve_canonical_member_target(
    raw_target: str | None,
    canonical_members: Sequence[str],
) -> str | None:
    """Resolve `raw_target` onto a live `<workgroup>/<member>` across seat rotations and `_`/`-` variants."""
    cleaned = (raw_target or "").strip()
    while len(cleaned) >= 2 and cleaned[0] in "'\"`" and cleaned[-1] == cleaned[0]:
        cleaned = cleaned[1:-1].strip()
    cleaned = cleaned.lstrip("@").strip("'\"` \t\r\n")
    if not cleaned or not canonical_members:
        return None
    wg_raw, short_raw = split_member_reference(cleaned)
    if not short_raw:
        return None
    wg_norm, short_norm = wg_raw.lower().replace("_", "-"), short_raw.lower().replace("_", "-")

    parsed = []
    for full_name in canonical_members:
        c_wg, c_short = split_member_reference(full_name)
        if c_short:
            c_wg_n, c_short_n = c_wg.lower().replace("_", "-"), c_short.lower().replace("_", "-")
            parsed.append(
                (full_name, c_wg_n, c_short_n, *parse_member_seat_and_generation(c_short_n))
            )

    def _wg_ok(c_wg_n: str) -> bool:
        return (
            not wg_norm
            or c_wg_n == wg_norm
            or bool(c_wg_n and c_wg_n.rstrip("s") == wg_norm.rstrip("s"))
        )

    exact = [f for f, cw, cs, *_ in parsed if cs == short_norm and _wg_ok(cw)]
    if len(exact) == 1:
        return exact[0]
    if len(exact) > 1:
        strict = (
            [f for f, cw, cs, *_ in parsed if cs == short_norm and cw == wg_norm] if wg_norm else []
        )
        return strict[0] if len(strict) == 1 else None

    req_prefix, req_seat, req_gen, req_has_gen = _parse_seat_with_explicit_generation(short_norm)
    if req_seat >= 1:
        matches = [
            f
            for f, cw, _, cp, cs_num, cg in parsed
            if _wg_ok(cw)
            and cp == req_prefix
            and cs_num == req_seat
            and (not req_has_gen or req_gen <= cg)
        ]
        return matches[0] if len(matches) == 1 else None
    if not req_has_gen and req_prefix:
        matches = [f for f, cw, _, cp, _, _ in parsed if _wg_ok(cw) and cp == req_prefix]
        return matches[0] if len(matches) == 1 else None
    return None


def next_seat_member_name(prior_name: str, occupied_names: Collection[str] = ()) -> str:
    """Allocate the next generation name inheriting `prior_name`'s seat (`explorer-9` -> `explorer-9-2`)."""
    prefix, seat, gen = parse_member_seat_and_generation(prior_name)
    occupied = {split_member_reference(n)[1] or n.strip() for n in occupied_names if n.strip()}
    occupied.add(split_member_reference(prior_name)[1] or prior_name.strip())
    next_gen = max(2, gen + 1)
    fmt = (lambda g: f"{prefix}-{seat}-{g}") if seat > 0 else (lambda g: f"{prefix}-{g}")
    while (candidate := fmt(next_gen)) in occupied:
        next_gen += 1
    return candidate


def infer_role_name(agent_name: str, role_lookup: Mapping[str, str]) -> str:
    """Resolve `agent_name` (`explorer-1`, `checkers/checker-1-2`) to its canonical role title."""
    wg_hint, bare_agent = split_member_reference(agent_name)
    target = bare_agent or agent_name.strip()
    stem = AGENT_NUMBER_SUFFIX_RE.sub("", target)
    for hint in (
        stem.lower(),
        *(AGENT_NUMBER_SUFFIX_RE.sub("", wg_hint).lower() for _ in (1,) if wg_hint),
    ):
        for cand in (hint, hint.removesuffix("s")):
            if cand in role_lookup:
                return role_lookup[cand]
            if cand in BUILTIN_ROLE_NAMES:
                return BUILTIN_ROLE_NAMES[cand]
    return stem.replace("_", " ").replace("-", " ").title() or target or agent_name


def localize_role_noun(role: str, language: str) -> str:
    """Return natural role noun (`探索者`, `实验者`, `审查者` in Chinese; canonical role title in English)."""
    if not (raw := (role or "").strip()):
        return ""
    canonical = raw if raw in ROLE_NOUNS_ZH else infer_role_name(raw, {})
    if language != "zh":
        return canonical if canonical in ROLE_NOUNS_ZH or "/" in raw else raw
    if noun := ROLE_NOUNS_ZH.get(canonical):
        return noun
    if short_zh := ROLE_LABELS_ZH.get(canonical):
        return short_zh if short_zh.endswith("者") else f"{short_zh}者"
    return raw


def workgroup_rank(workgroup_name: str) -> int:
    """Order `global` (`0`), oversight (`1`), lead/author (`2`), review (`3`), and evaluation (`4`)."""
    if workgroup_name == WorkflowConfig.GLOBAL_WORKGROUP_NAME:
        return 0
    if workgroup_name in ("supervisors", "watchdogs", "auditors"):
        return 1
    if workgroup_name in ("explorers", "verifiers", "designers", "knowledge", "knowledges"):
        return 2
    if workgroup_name == "checkers":
        return 3
    if workgroup_name in ("resource_managers", "experimenters"):
        return 4
    return 999_999


def parse_usage_map(raw: object) -> dict[str, TokenUsage]:
    """Parse a JSON mapping of `{label: TokenUsage}` entries."""
    if not isinstance(raw, Mapping):
        return {}
    return {
        key: TokenUsage.from_dict(val)
        for key, val in raw.items()
        if isinstance(key, str) and isinstance(val, Mapping)
    }


def sort_usage_map(mapping: Mapping[str, TokenUsage]) -> dict[str, TokenUsage]:
    """Return `mapping` ordered by descending total tokens, then key."""
    return dict(sorted(mapping.items(), key=lambda pair: (-pair[1].total_tokens, pair[0])))


def normalize_harness_usage_map(by_harness: Mapping[str, TokenUsage]) -> dict[str, TokenUsage]:
    """Sum `by_harness` entries under canonical keys (`agy` -> `antigravity`, `claude_code` -> `claude`)."""
    aggregated: dict[str, TokenUsage] = defaultdict(TokenUsage)
    for raw_key, usage in by_harness.items():
        canonical = normalize_budget_harness_key(raw_key.removeprefix("ephemeral:"))
        aggregated[canonical] = aggregated[canonical].add(usage)
    return sort_usage_map(aggregated)


def can_use_claude_transcript_link(link_path: Path, *, claude_dir: Path) -> bool:
    """Return whether `link_path` belongs to `claude_dir` rather than a foreign copied session."""
    resolved_claude_dir = claude_dir.resolve()
    if not owns_native_harness_storage(resolved_claude_dir.parent.parent.parent):
        return False
    try:
        if link_path.is_symlink() or link_path.exists():
            resolved_link = link_path.resolve()
            marker = (
                f"/{WorkflowConfig.RUNTIME_DIR_NAME}/{WorkflowConfig.HARNESSES_DIR_NAME}/claude/"
            )
            if marker in str(resolved_link).replace("\\", "/") and not resolved_link.is_relative_to(
                resolved_claude_dir
            ):
                return False
    except OSError:
        return False
    return True


def merge_codex_rollout_files(
    native_files: Sequence[Path],
    mirrored_files: Sequence[Path],
) -> list[Path]:
    """Deduplicate native `$CODEX_HOME` and mirrored `runtime/harnesses/codex/sessions/` rollouts."""
    by_name: OrderedDict[str, Path] = OrderedDict()
    for candidate in (*native_files, *mirrored_files):
        if not candidate.is_file():
            continue
        logical = candidate.name.removesuffix(".zst")
        existing = by_name.get(logical)
        if existing is None or (candidate.suffix != ".zst" and existing.suffix == ".zst"):
            by_name[logical] = candidate
        elif existing.suffix != ".zst" and candidate.suffix == ".zst":
            continue
        else:
            with suppress(OSError):
                if candidate.stat().st_size > existing.stat().st_size:
                    by_name[logical] = candidate

    def _mtime(path: Path) -> float:
        with suppress(OSError):
            return path.stat().st_mtime
        return 0.0

    return sorted(by_name.values(), key=lambda p: (_mtime(p), p.name))


def read_checkpoint_retired_records(session_directory: Path) -> dict[str, tuple[str, ...]]:
    """Read `retired_records` from `checkpoint.json` with fstat-before-cache `(mtime_ns, size)` safety."""
    checkpoint_path = (
        session_directory
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "checkpoint.json"
    )
    try:
        resolved = checkpoint_path.resolve()
    except OSError:
        resolved = checkpoint_path
    sig = stat_sig(resolved)
    if sig is None:
        with _CHECKPOINT_RETIRED_LOCK:
            _CHECKPOINT_RETIRED_CACHE.pop(resolved, None)
        return {}
    with _CHECKPOINT_RETIRED_LOCK:
        cached = _CHECKPOINT_RETIRED_CACHE.get(resolved)
        if cached is not None and cached[0] == sig:
            _CHECKPOINT_RETIRED_CACHE.move_to_end(resolved)
            return dict(cached[1])
    try:
        with resolved.open("rb") as handle:
            file_stat = os.fstat(handle.fileno())
            raw_bytes = handle.read()
        raw_checkpoint = json.loads(raw_bytes.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return {}
    read_sig = (file_stat.st_mtime_ns, file_stat.st_size)
    retired = raw_checkpoint.get("retired_records") if isinstance(raw_checkpoint, dict) else None
    parsed = (
        {
            str(mk): tuple(str(p) for p in paths if isinstance(p, str) and p)
            for mk, paths in retired.items()
            if isinstance(mk, str) and isinstance(paths, list)
        }
        if isinstance(retired, dict)
        else {}
    )
    with _CHECKPOINT_RETIRED_LOCK:
        _lru_put(_CHECKPOINT_RETIRED_CACHE, resolved, (read_sig, parsed), MAX_CACHED_CHECKPOINTS)
    return dict(parsed)


def build_normalized_call_usage(
    harness: str,
    model: str | None,
    *,
    input_tokens: int,
    cache_read_tokens: int = 0,
    cache_write_tokens: int = 0,
    cache_write_1h_tokens: int = 0,
    output_tokens: int,
    peak_input_tokens: int | None = None,
    provider_cost_usd: float | None = None,
    pricing_overrides: Mapping[str, ModelPricing],
) -> tuple[str, TokenUsage] | None:
    """Normalize and price one unique LLM API call, returning `(model_label, TokenUsage)` or `None`."""
    c_in, c_cr, c_cw, c_out = (
        max(0, input_tokens),
        max(0, cache_read_tokens),
        max(0, cache_write_tokens),
        max(0, output_tokens),
    )
    c_cw1h = min(max(0, cache_write_1h_tokens), c_cw)
    total_tokens = c_in + c_cr + c_cw + c_out
    if total_tokens == 0 and not (provider_cost_usd and provider_cost_usd > 0.0):
        return None
    raw_model = model.strip() if model and model.strip() else None
    clean_model = (
        None if raw_model and raw_model.startswith("<") and raw_model.endswith(">") else raw_model
    )
    label = clean_model or f"{harness}:default"
    cost, is_priced = estimate_call_cost(
        clean_model,
        input_tokens=c_in,
        cache_read_tokens=c_cr,
        cache_write_tokens=c_cw,
        cache_write_1h_tokens=c_cw1h,
        output_tokens=c_out,
        peak_input_tokens=peak_input_tokens,
        provider_cost_usd=provider_cost_usd,
        custom_pricing=pricing_overrides,
    )
    return (
        label,
        TokenUsage(
            turns=1,
            input_tokens=c_in,
            cache_read_tokens=c_cr,
            cache_write_tokens=c_cw,
            output_tokens=c_out,
            cost_usd=cost,
            priced_tokens=total_tokens if is_priced else 0,
            unpriced_tokens=0 if is_priced else total_tokens,
        ),
    )


def handles_match_strict_prefix(src_fh: BinaryIO, tgt_fh: BinaryIO, target_size: int) -> bool:
    """Verify the head and tail windows (`<= 4 KB` each) match byte-for-byte on already-open FDs."""
    if target_size <= 0:
        return False
    check_len = min(target_size, MIRROR_PREFIX_CHECK_BYTES)
    try:
        src_fh.seek(0)
        tgt_fh.seek(0)
        if src_fh.read(check_len) != tgt_fh.read(check_len):
            return False
        if target_size > check_len:
            tail_offset = target_size - check_len
            src_fh.seek(tail_offset)
            tgt_fh.seek(tail_offset)
            if src_fh.read(check_len) != tgt_fh.read(check_len):
                return False
    except OSError:
        return False
    return True


def target_is_strict_prefix(source: Path, target: Path, target_size: int) -> bool:
    """Verify the head and tail windows (`<= 4 KB` each) of `target` match `source` byte-for-byte."""
    if target_size <= 0:
        return False
    try:
        with source.open("rb") as src_fh, target.open("rb") as tgt_fh:
            return handles_match_strict_prefix(src_fh, tgt_fh, target_size)
    except OSError:
        return False
