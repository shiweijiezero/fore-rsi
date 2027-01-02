# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Ephemeral subagent failover executor with salted sharding, dynamic caps, and key rotation."""

from __future__ import annotations

import asyncio
import random
import secrets
import time
from collections.abc import Callable, Sequence
from contextvars import ContextVar
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING

from loguru import logger
from mcp.server.mcpserver.exceptions import ToolError

from forersi.agent_runtimes.account_profiles import (
    API_KEY_FORBIDDEN_RE,
    ISOLATED_PROFILE_HARNESSES,
    SIGNED_OUT_PROFILE_ID,
    CredentialMode,
    SessionApiKeyEntry,
    classify_profile_quota_or_auth_fault,
    clear_profile_burst_cooldown,
    clear_profile_quota_exhaustion,
    describe_session_auth,
    extract_quota_reset_timestamp,
    infer_enclosing_session_dir,
    is_account_forbidden_fault,
    is_burst_rate_limit_fault,
    is_model_incompatible_fault,
    is_non_oauth_auth_mode,
    is_non_oauth_session_auth,
    list_session_enabled_profiles,
    parse_burst_retry_delay_seconds,
    probe_session_api_key_pool,
    record_profile_burst_cooldown,
    record_profile_model_incompatible,
    record_profile_quota_exhausted,
    resolve_quota_exhaustion_key,
    select_ephemeral_session_api_key,
    select_ephemeral_session_oauth_profile,
    session_key_launch_overrides,
)
from forersi.agent_runtimes.ephemeral import (
    DEFAULT_EPHEMERAL_TIMEOUT_SECONDS,
    EphemeralSubagentError,
    EphemeralSubagentResult,
    merge_ephemeral_results,
    resolve_ephemeral_attempt_cost,
    unpriced_budget_model_error,
)
from forersi.agent_runtimes.quota_monitor import schedule_session_pool_quota_probe
from forersi.agent_runtimes.usage.pricing import resolve_model_pricing
from forersi.config import AgentConfig, ReasoningEffort
from forersi.workflow_runtimes.exploration_pool.task_state import normalize_budget_harness_key

if TYPE_CHECKING:
    from forersi.agent_runtimes.base_runtime import AgentRuntime

__all__ = [
    "resolve_ephemeral_subagent_auth",
    "run_ephemeral_subagent_with_failover",
]

_MIN_EPHEMERAL_FAILOVER_ATTEMPTS = 12
_MIN_EPHEMERAL_BURST_BACKOFF_SECONDS = 1.0

_EPHEMERAL_ATTEMPT_NONCE: ContextVar[str] = ContextVar(
    "forersi_ephemeral_attempt_nonce", default=""
)
_EPHEMERAL_EXCLUDED_KEYS: ContextVar[frozenset[str]] = ContextVar(
    "forersi_ephemeral_excluded_keys", default=frozenset()
)
_EPHEMERAL_LAST_KEY_FP: ContextVar[list[str] | None] = ContextVar(
    "forersi_ephemeral_last_key_fp", default=None
)


def _has_usage(result: EphemeralSubagentResult | None) -> bool:
    return result is not None and (
        (
            max(0, result.input_tokens)
            + max(0, result.cache_read_tokens)
            + max(0, result.cache_write_tokens)
            + max(0, result.output_tokens)
        )
        > 0
        or (result.provider_cost_usd is not None and result.provider_cost_usd > 0.0)
        or (result.accumulated_cost_usd is not None and result.accumulated_cost_usd > 0.0)
    )


def resolve_ephemeral_subagent_auth(
    harness_key: str,
    *,
    cwd: Path,
    context_scope_root: Path | None,
    extra_directories: Sequence[Path],
    prompt: str,
    model: str | None,
    profile_id: str | None,
    session_dir: Path | None = None,
    slot_root: Path | None = None,
) -> tuple[SessionApiKeyEntry | None, Path | None, str | None, dict[str, str | None]]:
    """Resolve `(key_entry, session_dir, effective_profile_id, key_overrides)` with salted sharding."""
    _ = extra_directories
    nonce = _EPHEMERAL_ATTEMPT_NONCE.get() or secrets.token_hex(4)
    shard_seed = f"{cwd}:{prompt[:256]}:{nonce}"
    scope_paths: tuple[Path | None, ...] = (
        (session_dir,) if session_dir is not None else (context_scope_root, cwd)
    )
    auth_mode, key_entry, resolved_session = select_ephemeral_session_api_key(
        harness_key,
        scope_paths,
        shard_seed=shard_seed,
        default_model=model,
        session_dir=session_dir,
        exclude_fingerprints=_EPHEMERAL_EXCLUDED_KEYS.get(),
    )
    if auth_mode == "api_key" and key_entry is None:
        raise ToolError(
            f"Session API key pool for {harness_key!r} has no healthy API keys remaining; "
            "refusing to fall back to host OAuth credentials."
        )
    if key_entry is not None and (last_fp := _EPHEMERAL_LAST_KEY_FP.get()) is not None:
        last_fp[:] = [key_entry.fingerprint]
    effective_profile = (
        SIGNED_OUT_PROFILE_ID
        if (auth_mode == CredentialMode.API_KEY or key_entry is not None)
        else "default"
        if is_non_oauth_auth_mode(auth_mode, harness_key)
        else profile_id
        if profile_id is not None
        else select_ephemeral_session_oauth_profile(
            harness_key,
            scope_paths,
            shard_seed=shard_seed,
            default_model=model,
            session_dir=resolved_session,
        )[0]
    )
    key_overrides = session_key_launch_overrides(
        harness_key, resolved_session, entry=key_entry, auth_mode=auth_mode, slot_root=slot_root
    )
    return key_entry, resolved_session, effective_profile, key_overrides


async def run_ephemeral_subagent_with_failover(
    runtime_cls: type[AgentRuntime],
    executable: Path,
    *,
    prompt: str,
    cwd: Path,
    model: str | None = None,
    effort: ReasoningEffort | None = None,
    timeout_seconds: float | None = DEFAULT_EPHEMERAL_TIMEOUT_SECONDS,
    extra_directories: Sequence[Path] = (),
    skill_directories: Sequence[Path] = (),
    read_only: bool = False,
    max_cost_usd: float | None = None,
    auto_compact_tokens: int = AgentConfig.AUTO_COMPACT_TOKENS,
    context_scope_root: Path | None = None,
    session_dir: Path | None = None,
    on_partial_usage: Callable[[EphemeralSubagentResult], None] | None = None,
) -> EphemeralSubagentResult:
    """Execute `run_ephemeral_subagent`, preserving time/USD budget across dynamic account & key failover."""
    effective_skills = tuple(skill_directories)
    harness_name = runtime_cls.harness_name
    if max_cost_usd is not None and not runtime_cls.supports_ephemeral_budget:
        raise RuntimeError(
            f"Harness {harness_name!r} does not report token usage mid-run and cannot enforce a USD budget cap."
        )
    started_at = time.monotonic()
    harness_key = normalize_budget_harness_key(harness_name)
    supports_profiles = harness_key in ISOLATED_PROFILE_HARNESSES
    scope_paths: tuple[Path | None, ...] = (
        (session_dir,) if session_dir is not None else (context_scope_root, cwd)
    )
    inferred_session = (
        session_dir.expanduser().resolve()
        if session_dir is not None
        else infer_enclosing_session_dir(scope_paths)
    )
    shard_nonce = secrets.token_hex(4)
    shard_seed = f"{cwd}:{prompt[:256]}:{shard_nonce}"

    if supports_profiles and not is_non_oauth_session_auth(
        harness_key, inferred_session, default_model=model
    ):
        enabled = await asyncio.to_thread(
            list_session_enabled_profiles, harness_key, inferred_session
        )
        pool_size = len(enabled)
        if pool_size >= 2:
            schedule_session_pool_quota_probe(inferred_session, harness_key, enabled, model=model)
    else:
        pool_size = len(
            describe_session_auth(harness_key, inferred_session, default_model=model).all_keys
        )
    max_attempts = max(pool_size * 2, _MIN_EPHEMERAL_FAILOVER_ATTEMPTS)

    tried_profiles: set[str] = set()
    tried_key_fps: set[str] = set()
    auth_expired_records: list[tuple[str, float]] = []
    burst_cooled: set[str] = set()
    prior_usage: EphemeralSubagentResult | None = None
    pending_next_profile: str | None = None
    burst_retries = key_failover_retries = total_attempts = 0

    def _remaining_timeout() -> float | None:
        return (
            None if timeout_seconds is None else (timeout_seconds - (time.monotonic() - started_at))
        )

    def _timed_out(resolved: str | None = None) -> EphemeralSubagentResult:
        return merge_ephemeral_results(
            prior_usage,
            EphemeralSubagentResult(
                harness=harness_name, model=resolved or model, output="", timed_out=True
            ),
        )

    async def _pick_oauth(
        target_model: str | None,
        *,
        allow_unassessed: bool = True,
        exclude_burst: bool = False,
        now: float | None = None,
    ) -> str:
        return (
            await asyncio.to_thread(
                select_ephemeral_session_oauth_profile,
                harness_key,
                scope_paths,
                shard_seed=shard_seed,
                default_model=target_model,
                exclude_profile_ids=tried_profiles,
                allow_unassessed_fallback=allow_unassessed,
                exclude_burst_cooling=exclude_burst,
                now=now,
            )
        )[0]

    try:
        while True:
            total_attempts += 1
            if total_attempts > max_attempts:
                raise EphemeralSubagentError(
                    f"Ephemeral {harness_name} subagent exceeded maximum failover attempts ({max_attempts}).",
                    partial_result=prior_usage if _has_usage(prior_usage) else None,
                )
            auth_mode = describe_session_auth(
                harness_key, inferred_session, default_model=model
            ).mode
            if auth_mode == CredentialMode.API_KEY:
                pending_next_profile, current_profile = None, SIGNED_OUT_PROFILE_ID
            elif not supports_profiles or is_non_oauth_auth_mode(auth_mode, harness_key):
                pending_next_profile, current_profile = None, "default"
            else:
                if (
                    pending_next_profile
                    and pending_next_profile != SIGNED_OUT_PROFILE_ID
                    and pending_next_profile not in tried_profiles
                ):
                    current_profile = pending_next_profile
                else:
                    current_profile = await _pick_oauth(model)
                pending_next_profile = None
            tried_profiles.add(current_profile)

            if (remaining := _remaining_timeout()) is not None and remaining <= 0.0:
                return _timed_out()

            resolved_model: str | None = None
            remaining_budget: float | None = None
            if max_cost_usd is not None:
                try:
                    resolved_model = await runtime_cls.resolve_ephemeral_model(
                        executable,
                        model=model,
                        timeout_seconds=remaining,
                        context_scope_root=inferred_session or context_scope_root or cwd,
                        session_dir=inferred_session,
                    )
                except TimeoutError as exc:
                    if (
                        timeout_seconds is not None
                        and (time.monotonic() - started_at) >= timeout_seconds
                    ):
                        return _timed_out()
                    raise RuntimeError(
                        f"Timed out resolving effective {harness_name} model before USD budget check."
                    ) from exc
                if resolved_model is None or resolve_model_pricing(resolved_model) is None:
                    clean_req = model.strip() if model and model.strip() else None
                    label = (
                        repr(resolved_model)
                        if resolved_model
                        else (repr(clean_req) if clean_req else f"default {harness_name} model")
                    )
                    raise unpriced_budget_model_error(label)
                spent = (
                    resolve_ephemeral_attempt_cost(prior_usage)[0]
                    if prior_usage is not None
                    else 0.0
                )
                if (remaining_budget := max_cost_usd - spent) <= 0.0:
                    return (
                        replace(prior_usage, output="", budget_exceeded=True)
                        if prior_usage is not None
                        else EphemeralSubagentResult(
                            harness=harness_name,
                            model=resolved_model or model,
                            output="",
                            budget_exceeded=True,
                        )
                    )
                if (remaining := _remaining_timeout()) is not None and remaining <= 0.0:
                    return _timed_out(resolved_model)

            fp_holder: list[str] = []
            tok_n = _EPHEMERAL_ATTEMPT_NONCE.set(f"{shard_nonce}-{total_attempts}")
            tok_x = _EPHEMERAL_EXCLUDED_KEYS.set(frozenset(tried_key_fps))
            tok_f = _EPHEMERAL_LAST_KEY_FP.set(fp_holder)
            try:
                attempt_result = await runtime_cls.run_ephemeral_subagent(
                    executable,
                    prompt=prompt,
                    cwd=cwd,
                    model=model,
                    effort=effort,
                    timeout_seconds=remaining,
                    extra_directories=extra_directories,
                    skill_directories=effective_skills,
                    read_only=read_only,
                    max_cost_usd=remaining_budget,
                    auto_compact_tokens=auto_compact_tokens,
                    context_scope_root=context_scope_root,
                    profile_id=current_profile if supports_profiles else None,
                    session_dir=inferred_session,
                )
                if current_profile in burst_cooled:
                    await asyncio.to_thread(
                        clear_profile_burst_cooldown,
                        harness_key,
                        current_profile,
                        model=resolved_model or model,
                    )
                return merge_ephemeral_results(prior_usage, attempt_result)
            except ToolError as error:
                if fp_holder:
                    tried_key_fps.add(fp_holder[0])
                if isinstance(error, EphemeralSubagentError) and error.partial_result is not None:
                    prior_usage = merge_ephemeral_results(prior_usage, error.partial_result)
                if (
                    max_cost_usd is not None
                    and prior_usage is not None
                    and resolve_ephemeral_attempt_cost(prior_usage)[0] > max_cost_usd
                ):
                    return replace(prior_usage, output="", budget_exceeded=True)
                if (
                    timeout_seconds is not None
                    and (time.monotonic() - started_at) >= timeout_seconds
                ):
                    return _timed_out()

                detail = str(error)
                session_snap = describe_session_auth(
                    harness_key, inferred_session, default_model=model
                )
                is_oauth = (
                    supports_profiles
                    and not is_non_oauth_auth_mode(session_snap.mode, harness_key)
                    and current_profile != SIGNED_OUT_PROFILE_ID
                )

                if is_burst_rate_limit_fault(detail) and burst_retries < 4:
                    burst_retries += 1
                    if (
                        session_snap.mode == CredentialMode.API_KEY
                        and len(session_snap.healthy_keys) > 1
                        and any(
                            k.fingerprint not in tried_key_fps for k in session_snap.healthy_keys
                        )
                    ):
                        tried_profiles.discard(current_profile)
                        continue
                    if is_oauth:
                        burst_now = time.time()
                        await asyncio.to_thread(
                            record_profile_burst_cooldown,
                            harness_key,
                            current_profile,
                            model=resolved_model or model,
                            reason=detail,
                            retry_after_seconds=parse_burst_retry_delay_seconds(detail),
                            now=burst_now,
                        )
                        burst_cooled.add(current_profile)
                        nxt = await _pick_oauth(
                            resolved_model or model,
                            allow_unassessed=False,
                            exclude_burst=True,
                            now=burst_now,
                        )
                        if nxt and nxt != SIGNED_OUT_PROFILE_ID and nxt not in tried_profiles:
                            pending_next_profile = nxt
                            continue
                    base_delay = max(
                        _MIN_EPHEMERAL_BURST_BACKOFF_SECONDS,
                        parse_burst_retry_delay_seconds(detail)
                        or min(45.0, 10.0 * (2 ** (burst_retries - 1))),
                    )
                    retry_delay = max(
                        _MIN_EPHEMERAL_BURST_BACKOFF_SECONDS,
                        base_delay * random.uniform(0.85, 1.30),
                    )
                    if (
                        timeout_seconds is None
                        or (time.monotonic() - started_at) + retry_delay < timeout_seconds
                    ):
                        logger.warning(
                            "Ephemeral {} subagent hit per-minute burst rate limit on profile '{}' (retry {}/4 in {:.1f}s): {}",
                            harness_name,
                            current_profile,
                            burst_retries,
                            retry_delay,
                            detail[:240],
                        )
                        await asyncio.sleep(retry_delay)
                        tried_profiles.discard(current_profile)
                        pending_next_profile = current_profile
                        continue

                is_model_incompat = is_model_incompatible_fault(detail)
                is_account_forbidden = is_account_forbidden_fault(detail)
                is_quota, is_auth = classify_profile_quota_or_auth_fault(detail)
                is_key_forbidden = session_snap.mode == CredentialMode.API_KEY and bool(
                    API_KEY_FORBIDDEN_RE.search(detail)
                )
                if (
                    is_quota
                    or is_auth
                    or is_key_forbidden
                    or is_model_incompat
                    or is_account_forbidden
                ):
                    if (
                        session_snap.mode == CredentialMode.API_KEY
                        and (
                            (session_snap.source == "file" and inferred_session is not None)
                            or session_snap.source == "env"
                        )
                        and len(session_snap.all_keys) > 1
                        and key_failover_retries < len(session_snap.all_keys) - 1
                    ):
                        report = await probe_session_api_key_pool(
                            harness_key,
                            inferred_session,
                            default_model=model,
                            use_cache=False,
                            persist_quarantine=True,
                        )
                        if {e.fingerprint for e in report.healthy_entries} - tried_key_fps:
                            key_failover_retries += 1
                            tried_profiles.discard(current_profile)
                            if key_failover_retries > 1:
                                await asyncio.sleep(0.5)
                            continue
                    if is_oauth:
                        now = time.time()
                        live_model = (
                            (prior_usage.model if prior_usage and prior_usage.model else None)
                            or resolved_model
                            or model
                        )
                        if is_model_incompat:
                            await asyncio.to_thread(
                                record_profile_model_incompatible,
                                harness_key,
                                current_profile,
                                live_model or model,
                                reason=detail,
                                now=now,
                            )
                            target_model = live_model or model
                        else:
                            await asyncio.to_thread(
                                record_profile_quota_exhausted,
                                harness_key,
                                current_profile,
                                model=None if (is_auth or is_account_forbidden) else model,
                                runtime_model=None
                                if (is_auth or is_account_forbidden)
                                else live_model,
                                reason=detail,
                                resets_at=None
                                if (is_auth or is_account_forbidden)
                                else extract_quota_reset_timestamp(detail, now=now),
                                auth_expired=is_auth,
                                account_forbidden=is_account_forbidden,
                                now=now,
                            )
                            if is_auth or is_account_forbidden:
                                if is_auth:
                                    auth_expired_records.append((current_profile, now))
                                target_model = live_model or model
                            else:
                                ex_key = resolve_quota_exhaustion_key(
                                    harness_key,
                                    model,
                                    runtime_model=live_model,
                                    reason=detail,
                                    profile_id=current_profile,
                                )
                                target_model = (
                                    live_model or model or (ex_key if ex_key != "*" else None)
                                )
                        nxt = await _pick_oauth(target_model, allow_unassessed=False, now=now)
                        if nxt and nxt != SIGNED_OUT_PROFILE_ID and nxt not in tried_profiles:
                            pending_next_profile = nxt
                            if len(tried_profiles) > 1:
                                await asyncio.sleep(0.5)
                            continue
                        for exp_pid, rec_now in auth_expired_records:
                            await asyncio.to_thread(
                                clear_profile_quota_exhaustion,
                                harness_key,
                                exp_pid,
                                exact_key="*",
                                max_exhausted_at=rec_now,
                                now=rec_now,
                            )
                if _has_usage(prior_usage):
                    raise EphemeralSubagentError(str(error), partial_result=prior_usage) from error
                raise
            finally:
                _EPHEMERAL_ATTEMPT_NONCE.reset(tok_n)
                _EPHEMERAL_EXCLUDED_KEYS.reset(tok_x)
                _EPHEMERAL_LAST_KEY_FP.reset(tok_f)
    except asyncio.CancelledError:
        if on_partial_usage is not None and prior_usage is not None and _has_usage(prior_usage):
            on_partial_usage(prior_usage)
        raise
