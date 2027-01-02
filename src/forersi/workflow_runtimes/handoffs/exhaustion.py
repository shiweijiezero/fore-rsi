# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single-source exhaustion ledger, model-family inference, and off-loop OAuth failover helpers."""

from __future__ import annotations

import asyncio
import time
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
from forersi.workflow_runtimes.types import ExhaustionLedger, ModelExhaustionEntry, ModelPair

if TYPE_CHECKING:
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
