# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single-source exhaustion ledger, model-family inference, and off-loop OAuth failover helpers."""

from __future__ import annotations

import asyncio
import time
import weakref
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from loguru import logger

from forersi.agent_runtimes import canonical_harness_name
from forersi.agent_runtimes.account_profiles import (
    ISOLATED_PROFILE_HARNESSES,
    SIGNED_OUT_PROFILE_ID,
    clear_profile_burst_cooldown,
    clear_profile_quota_exhaustion,
    extract_quota_reset_timestamp,
    failover_member_oauth_profile,
    harness_model_matches_quota_key,
    has_healthy_session_oauth_profile,
    inspect_local_harness_account,
    is_non_oauth_auth_mode,
    is_non_oauth_session_auth,
    is_profile_model_exhausted,
    profile_exhausted_models,
    reconcile_seat_oauth_lease_after_turn,
    record_profile_quota_exhausted,
    resolve_effective_harness_model,
    resolve_quota_exhaustion_key,
)
from forersi.agent_runtimes.quota_monitor import query_depleted_profile_reset_at
from forersi.config import CanonicalHarness

if TYPE_CHECKING:
    from forersi.workflow_runtimes.agent_scheduler import AgentScheduler
    from forersi.workflow_runtimes.base_agent import BaseAgent

__all__ = [
    "ExhaustionLedger",
    "ModelExhaustionEntry",
    "ModelPair",
    "infer_model_family",
    "probe_depleted_sibling_pairs",
    "probe_recovered_pairs",
    "record_member_turn_quota_healthy",
    "resolve_agent_exhaustion_target",
    "resolve_agent_profile_id",
    "run_member_account_failover_io",
]

type ModelPair = tuple[CanonicalHarness, str | None]

_LOCAL_OWNER_ID = 0
_MODEL_PREFIX_FAMILIES: tuple[tuple[tuple[str, ...], str], ...] = (
    (("gpt-", "gpt4", "gpt5", "o1", "o3", "o4", "codex", "chatgpt"), "openai"),
    (("claude", "sonnet", "opus", "haiku"), "anthropic"),
    (("gemini", "gemma"), "google"),
    (("mistral", "mixtral", "codestral", "devstral", "ministral", "pixtral"), "mistral"),
    (("grok",), "xai"),
    (("minimax", "abab"), "minimax"),
    (("qwen", "qwq"), "qwen"),
    (("deepseek",), "deepseek"),
    (("kimi", "moonshot"), "moonshot"),
    (("glm", "chatglm"), "zhipu"),
    (("llama",), "meta"),
)
_PROVIDER_FAMILIES: dict[str, str] = {
    "openai": "openai",
    "anthropic": "anthropic",
    "google": "google",
    "google-gemini-cli": "google",
    "google-antigravity": "google",
    "mistral": "mistral",
    "mistralai": "mistral",
    "xai": "xai",
    "x-ai": "xai",
    "minimax": "minimax",
    "qwen": "qwen",
    "alibaba": "qwen",
    "deepseek": "deepseek",
    "moonshot": "moonshot",
    "moonshotai": "moonshot",
    "zhipu": "zhipu",
    "zhipuai": "zhipu",
    "meta": "meta",
    "meta-llama": "meta",
}
_HARNESS_DEFAULT_FAMILIES: dict[str, str] = {
    "codex": "openai",
    "claude": "anthropic",
    "antigravity": "google",
}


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


def resolve_agent_profile_id(
    agent: BaseAgent,
    harness: CanonicalHarness,
    *,
    profile_id: str | None = None,
) -> str:
    """Return the active OAuth profile ID bound to `agent` (or `'default'` for non-isolated harnesses)."""
    if is_non_oauth_auth_mode(agent.agent_runtime.session_auth_mode(), harness):
        return SIGNED_OUT_PROFILE_ID
    if harness not in ISOLATED_PROFILE_HARNESSES:
        return "default"
    if profile_id:
        return profile_id
    stamp = agent.agent_runtime.launched_profile_stamp
    if stamp is not None and stamp[0] and stamp[0] != SIGNED_OUT_PROFILE_ID:
        return stamp[0]
    return agent.agent_runtime.resolve_member_oauth_profile_id()


def resolve_agent_exhaustion_target(
    agent: BaseAgent,
    *,
    active_slot_harness_model: ModelPair | None,
    raw_reason: str,
) -> tuple[CanonicalHarness, str | None, str | None, str, str]:
    """Resolve `(harness, model, runtime_model, quota_key, profile_id)` for `agent`."""
    if active_slot_harness_model is not None:
        harness, model = active_slot_harness_model
    else:
        cfg = agent.agent_runtime.agent_config
        harness, model = canonical_harness_name(cfg.harness), cfg.model
    runtime_model = agent.agent_runtime.model_selection()[0]
    profile_id = resolve_agent_profile_id(agent, harness)
    quota_key = resolve_quota_exhaustion_key(
        harness,
        model,
        runtime_model=runtime_model,
        reason=raw_reason,
        profile_id=profile_id if profile_id != SIGNED_OUT_PROFILE_ID else None,
    )
    return harness, model, runtime_model, quota_key, profile_id


def probe_recovered_pairs(
    tracked_pairs: tuple[ModelPair, ...],
    session_directory: Path | None,
) -> list[ModelPair]:
    """Inspect on-disk OAuth/account state off-loop and return tracked pairs that have recovered."""
    recovered: list[ModelPair] = []
    for harness, model in tracked_pairs:
        # Strict non-OAuth isolation: never clear an exhausted explicit or ambient API-key pair because host OAuth is healthy.
        if is_non_oauth_session_auth(harness, session_directory, default_model=model):
            continue
        is_healthy = (
            has_healthy_session_oauth_profile(harness, session_directory, model=model)
            if harness in ISOLATED_PROFILE_HARNESSES
            else (
                not is_profile_model_exhausted(harness, "default", model)
                and inspect_local_harness_account(harness, profile_id="default").signed_in
            )
        )
        if is_healthy:
            recovered.append((harness, model))
    return recovered


def probe_depleted_sibling_pairs(
    harness: CanonicalHarness,
    profile_id: str,
    candidate_siblings: tuple[ModelPair, ...],
    session_directory: Path | None,
    *,
    now: float,
) -> list[ModelPair]:
    """Return sibling `(harness, model)` pairs also depleted on `profile_id` with no healthy pool backup."""
    return [
        pair
        for pair in candidate_siblings
        if is_profile_model_exhausted(harness, profile_id, pair[1], now=now)
        and not has_healthy_session_oauth_profile(
            harness, session_directory, model=pair[1], now=now
        )
    ]


async def record_member_turn_quota_healthy(
    agent: BaseAgent,
    *,
    turn_started_at: float | None = None,
    profile_id: str | None = None,
) -> None:
    """Clear pre-turn exhaustion/burst cooldowns off-loop and reconcile OAuth seat lease state."""
    rt = agent.agent_runtime
    harness = canonical_harness_name(rt.agent_config.harness)
    # Strict non-OAuth isolation: never write OAuth occupancy or clear host OAuth ledger for `api_key` or ambient env keys.
    if is_non_oauth_auth_mode(rt.session_auth_mode(), harness):
        return
    resolved_profile = resolve_agent_profile_id(agent, harness, profile_id=profile_id)
    if resolved_profile == SIGNED_OUT_PROFILE_ID:
        return
    healthy_model = rt.model_selection()[0] or rt.agent_config.model
    clear_model = resolve_effective_harness_model(
        harness, healthy_model, profile_id=resolved_profile
    )
    await asyncio.to_thread(
        clear_profile_quota_exhaustion,
        harness,
        resolved_profile,
        model=clear_model,
        max_exhausted_at=turn_started_at,
    )
    await asyncio.to_thread(
        clear_profile_burst_cooldown,
        harness,
        resolved_profile,
        model=clear_model,
        max_recorded_at=turn_started_at,
    )
    if harness not in ISOLATED_PROFILE_HARNESSES:
        return
    completed_at = time.time()
    allow_switch = not rt.has_saved_conversation()
    yielded_to = await asyncio.to_thread(
        reconcile_seat_oauth_lease_after_turn,
        harness,
        rt.workflow_directory,
        agent.workgroup.workgroup_name,
        agent.agent_name,
        profile_id=resolved_profile,
        model=healthy_model,
        turn_completed_at=completed_at,
        allow_conversation_switch=allow_switch,
    )
    if yielded_to is not None and yielded_to != resolved_profile:
        rt.sync_profile_reload_if_needed()
        boundary = "fresh-conversation" if allow_switch else "concurrency-cap"
        logger.info(
            "Yielded {} seat {} from {} to {} at {} boundary",
            harness,
            agent.get_full_name(),
            resolved_profile,
            yielded_to,
            boundary,
        )


async def run_member_account_failover_io(
    agent: BaseAgent,
    *,
    session_directory: Path | None,
    active_slot_harness_model: ModelPair | None,
    raw_reason: str,
) -> tuple[ModelPair, str, str | None, str | None]:
    """Record exhaustion on disk and attempt in-place OAuth profile failover off-loop."""
    harness, model, runtime_model, quota_key, current_profile_id = resolve_agent_exhaustion_target(
        agent,
        active_slot_harness_model=active_slot_harness_model,
        raw_reason=raw_reason,
    )
    pair: ModelPair = (harness, model)
    target_model = runtime_model or model or (quota_key if quota_key != "*" else None)
    # Strict non-OAuth isolation: check BEFORE probing OAuth CLI or writing host `quota_state.json`.
    if is_non_oauth_auth_mode(agent.agent_runtime.session_auth_mode(), harness):
        return pair, SIGNED_OUT_PROFILE_ID, target_model, None
    now = time.time()
    reset_at = extract_quota_reset_timestamp(raw_reason, now=now)
    if reset_at is None and current_profile_id != SIGNED_OUT_PROFILE_ID:
        recorded = await asyncio.to_thread(
            profile_exhausted_models, harness, current_profile_id, now=now
        )
        reset_at = next(
            (
                rec_reset
                for rec_key, rec_reset in recorded
                if rec_reset is not None
                and harness_model_matches_quota_key(
                    harness, quota_key, rec_key, profile_id=current_profile_id
                )
            ),
            None,
        )
    if reset_at is None and current_profile_id != SIGNED_OUT_PROFILE_ID:
        reset_at = await query_depleted_profile_reset_at(
            agent.agent_runtime.workflow_directory,
            harness,
            current_profile_id,
            model=target_model,
        )
    session_dir = session_directory or agent.agent_runtime.workflow_directory
    now = time.time()
    if current_profile_id != SIGNED_OUT_PROFILE_ID:
        await asyncio.to_thread(
            record_profile_quota_exhausted,
            harness,
            current_profile_id,
            model=model,
            runtime_model=runtime_model,
            reason=raw_reason,
            resets_at=reset_at,
            now=now,
        )
    if harness not in ISOLATED_PROFILE_HARNESSES or current_profile_id == SIGNED_OUT_PROFILE_ID:
        return pair, current_profile_id, target_model, None
    backup = await asyncio.to_thread(
        failover_member_oauth_profile,
        harness,
        session_dir,
        agent.workgroup.workgroup_name,
        agent.agent_name,
        exhausted_profile_id=current_profile_id,
        model=target_model,
        now=now,
    )
    return pair, current_profile_id, target_model, backup.profile_id if backup is not None else None


def infer_model_family(harness: str, model: str | None) -> str:
    """Classify `(harness, model)` into a coarse provider/architecture family for cross-model review."""
    raw = (model or "").strip().lower()
    provider_prefix, _, slug = raw.rpartition("/")
    for prefixes, family in _MODEL_PREFIX_FAMILIES:
        if slug.startswith(prefixes):
            return family
    if provider_prefix and (family := _PROVIDER_FAMILIES.get(provider_prefix.rpartition("/")[2])):
        return family
    norm = "antigravity" if harness == "agy" else harness.strip().lower()
    return _HARNESS_DEFAULT_FAMILIES.get(norm, norm or "unknown")
