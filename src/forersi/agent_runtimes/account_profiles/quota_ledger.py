# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Quota ledger, waterfall deadline drain, control weights, and fault classification.

Single state owner for:
  - Deterministic `quota_state.json` exhaustion & burst-429 ledger, single declarative model-family spec,
    and 4-harness quota-family matching;
  - Strict separation of local lock timeouts vs genuine `401` / expired OAuth (`#86`);
  - Per-process exclusive `leases/<host>--<pid>--<session_hash>.json` load scanning with
    `forersi.utils.process.is_pid_alive` liveness pruning (zero global lock, zero reverse reads);
  - High-level cached snapshot read/persist/reconcile API for `quota_monitor.py` (zero cross-package
    private imports) plus `#47` active-burn jittered refresh policy;
  - Pure user-ordered pool and within-pool waterfall drain by `min(weekly_reset_at, membership_expires_at)`
    down to natural exhaustion (`<= 0.5%`) or live `429` with lightweight control-seat weights (`0.25`).
"""

from __future__ import annotations

import json
import math
import os
import re
import socket
import time
from collections.abc import Collection, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from hashlib import sha256
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, Field

from forersi.agent_runtimes.model_catalog import (
    GOOGLE_AI_ULTRA_MODELS as _GOOGLE_AI_ULTRA_MODELS,
)
from forersi.agent_runtimes.model_catalog import QUOTA_FAMILY_MODEL_SLUGS, normalize_model_slug
from forersi.utils.paths import exclusive_file_lock, read_json_object, write_private_text
from forersi.utils.process import is_pid_alive
from forersi.workflow_runtimes.exploration_pool.task_state import normalize_budget_harness_key
from forersi.workflow_runtimes.types import is_os_io_error_text

from .adapters import (
    CODEX_SPARK_TIER_TOKENS,
    GEMINI_FLASH_TIER_TOKENS,
    adapter_for_harness,
    canonical_harness_or_none,
    is_agy_third_party,
    is_codex_spark,
    normalize_model_token,
    word_tokens,
)
from .profile_store import (
    ISOLATED_PROFILE_HARNESSES,
    SIGNED_OUT_PROFILE_ID,
    SavedAccountProfile,
    _load_pruned_quota_ledger,
    account_key,
    account_profile_lock_path,
    active_account_profile_id,
    adapt_pi_google_model_provider,
    configured_pi_providers,
    current_default_profile_identity,
    default_harness_config_dir,
    harness_profiles_root,
    inspect_profile_directory,
    invalidate_stat_cached_json,
    is_promoted_profile_dir,
    isolated_profiles_directory,
    list_account_profiles,
    pi_profile_model_tier,
    profile_credential_mtime_ns,
    quota_state_path,
    read_profile_exhausted_tuples,
    read_stat_cached_json,
    resolve_effective_profile_id,
    resolve_profile_config_dir,
    state_root_for_home,
    write_quota_state_payload,
)

__all__ = [
    "API_KEY_FORBIDDEN_RE",
    "BURST_RATE_LIMIT_RE",
    "CACHE_SECONDS",
    "CODEX_SPARK_TIER_TOKENS",
    "GEMINI_FLASH_TIER_TOKENS",
    "GENERIC_QUOTA_EXCEEDED_RE",
    "HARNESS_QUOTA_FAMILY_SLUGS",
    "HEAVY_ACTIVE_BURN_REFRESH_SECONDS",
    "HEAVY_ACTIVE_BURN_SEAT_THRESHOLD",
    "INVALID_API_KEY_RE",
    "MODEL_INCOMPATIBLE_RE",
    "MODEL_INCOMPATIBLE_TTL_SECONDS",
    "QUOTA_EXHAUSTED_RE",
    "QUOTA_RESET_ETA_RE",
    "SESSION_AUTH_EXPIRED_RE",
    "AccountLockTimeoutError",
    "AccountQuota",
    "ProfileFaultKind",
    "ProfileRunwayAssessment",
    "QuotaReading",
    "active_profile_weighted_loads",
    "all_profiles_model_incompatible",
    "classify_harness_model_quota_family",
    "classify_profile_fault_kind",
    "classify_profile_quota_or_auth_fault",
    "clear_profile_burst_cooldown",
    "clear_profile_model_incompatible",
    "clear_profile_quota_exhaustion",
    "compact_reset_eta",
    "currency_pool_matches_model",
    "depleted_quota_reset_timestamp",
    "earliest_profile_quota_reset",
    "evaluate_profile_runway_slack",
    "extract_quota_reset_hint",
    "extract_quota_reset_timestamp",
    "format_compact_eta_seconds",
    "harness_model_matches_quota_key",
    "has_depleted_model_bucket",
    "is_account_forbidden_fault",
    "is_burst_rate_limit_fault",
    "is_hard_quota_fault",
    "is_lock_timeout_detail",
    "is_model_incompatible_fault",
    "is_profile_model_exhausted",
    "is_profile_model_incompatible",
    "is_profile_quota_healthy",
    "models_match_quota_key",
    "parse_burst_retry_delay_seconds",
    "peek_cached_account_quota",
    "persist_quota_snapshot",
    "profile_burst_cooldown_until",
    "profile_exhausted_models",
    "profile_incompatible_models",
    "quota_pool_matches_model",
    "read_fresh_quota_snapshot",
    "reconcile_profile_supported_models",
    "record_profile_burst_cooldown",
    "record_profile_model_incompatible",
    "record_profile_quota_exhausted",
    "resolve_effective_harness_model",
    "resolve_quota_exhaustion_key",
    "seat_load_weight",
    "should_probe_profile_quota",
    "should_refresh_active_burn_snapshot",
]

_WILD_MODEL_KEY = "*"
_AGY_GEMINI_POOL_KEY = "antigravity-gemini/*"
_AGY_3P_POOL_KEY = "antigravity-3p/*"
_CODEX_STANDARD_POOL_KEY = "codex-standard/*"
_CODEX_SPARK_POOL_KEY = "codex-spark/*"
_CLAUDE_DEFAULT_POOL_KEY = "claude-default/*"
_PI_DEFAULT_POOL_KEY = "pi-default/*"
_GOOGLE_AI_ULTRA_POOL_KEY = "google-ai-ultra/*"
_BURST_COOLDOWN_MIN_SECONDS = 15.0
_BURST_COOLDOWN_MAX_SECONDS = 90.0
MODEL_INCOMPATIBLE_TTL_SECONDS = 2700.0

type ProfileFaultKind = Literal[
    "none",
    "quota_exhausted",
    "auth_expired",
    "account_forbidden",
    "model_incompatible",
    "burst_rate_limit",
]

CACHE_SECONDS = 300.0
_CACHE_JITTER_RANGE: tuple[float, float] = (0.85, 1.20)
_ACTIVE_BURN_REFRESH_SECONDS = 480.0
_ACTIVE_BURN_REFRESH_JITTER_RANGE: tuple[float, float] = (0.80, 1.25)
HEAVY_ACTIVE_BURN_SEAT_THRESHOLD = 10.0
HEAVY_ACTIVE_BURN_REFRESH_SECONDS = 210.0
_HEAVY_ACTIVE_BURN_JITTER_RANGE: tuple[float, float] = (0.86, 1.14)
_DEPLETED_PCT = 0.5
_LIVE_429_RECONCILE_COOLDOWN_SECONDS = 120.0
_LEASES_DIR_NAME = "leases"
_OCCUPANCY_TTL_SECONDS = 1800.0

_CONTROL_SEAT_LOAD_WEIGHT = 0.25
_WORKER_SEAT_LOAD_WEIGHT = 1.0
_CONTROL_ROLES = frozenset(
    {"coordinator", "lead", "watchdog", "auditor", "supervisor", "knowledge", "checker"}
)
_CONTROL_GROUPS = frozenset(
    {"global", "watchdogs", "auditors", "supervisors", "knowledge", "checkers"}
)

_URL_STRIP_RE = re.compile(r"https?://\S+", re.IGNORECASE)
_THINKING_SUFFIX_RE = re.compile(r":(?:minimal|low|medium|high|xhigh|max|off)$")
_ETA_NUM = r"\d+(?:\.\d+)?"
_ETA_UNIT = (
    r"(?:milliseconds?|millisecs?|ms|seconds?|secs?|minutes?|mins?|"
    r"hours?|hrs?|days?|weeks?|wks?|months?|mo|[dhmsw])\b"
)
QUOTA_RESET_ETA_RE = re.compile(
    rf"(?:(?:resets?\s+in|try\s+again\s+in|retry\s+(?:after|in)|available(?:\s+again)?\s+in)\s+"
    rf"({_ETA_NUM}\s*{_ETA_UNIT}(?:(?:[\s,]+\band\b[\s,]+|[\s,]*){_ETA_NUM}\s*{_ETA_UNIT})*)"
    rf"|\bretry[\s-]after\s*[:=]\s*({_ETA_NUM}\s*{_ETA_UNIT}(?:(?:[\s,]+\band\b[\s,]+|[\s,]*){_ETA_NUM}\s*{_ETA_UNIT})*)"
    rf"|\bretry[\s-]after\s*[:=]?\s*({_ETA_NUM})(?!\s*[A-Za-z])"
    rf"|\"retryDelay\"\s*:\s*\"({_ETA_NUM}\s*(?:ms|s))\")",
    re.IGNORECASE,
)
_ETA_CHUNK_RE = re.compile(rf"({_ETA_NUM})\s*({_ETA_UNIT})", re.IGNORECASE)
_ISO_RESET_RE = re.compile(
    r"(?:resets?\s+(?:(?:at|on)\s+)?|resets?_at[\"']?\s*[:=]\s*[\"']?)"
    r"(\d{4}-\d{2}-\d{2}[T\s]\d{2}:\d{2}(?::\d{2})?(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)",
    re.IGNORECASE,
)
_CLOCK_RESET_RE = re.compile(
    r"resets?\s+(?:at\s+)?(\d{1,2})(?::(\d{2}))?(?:\s*(am|pm)\b)?"
    r"(?:\s*\(?([A-Za-z_]+/[A-Za-z0-9_+-]+(?:/[A-Za-z0-9_+-]+)?|(?:UTC|GMT)[+-]\d{1,2}(?::?\d{2})?|[A-Za-z]{2,5})\)?)?",
    re.IGNORECASE,
)
_UTC_OFFSET_RE = re.compile(r"^(?:UTC|GMT)([+-])(\d{1,2})(?::?(\d{2}))?$", re.IGNORECASE)
_CLOCK_TZ_OFFSETS: dict[str, int] = {
    "utc": 0,
    "gmt": 0,
    "pst": -8 * 60,
    "pdt": -7 * 60,
    "mst": -7 * 60,
    "mdt": -6 * 60,
    "cst": -6 * 60,
    "cdt": -5 * 60,
    "est": -5 * 60,
    "edt": -4 * 60,
    "cet": 1 * 60,
    "cest": 2 * 60,
    "bst": 1 * 60,
    "ist": 5 * 60 + 30,
    "jst": 9 * 60,
    "kst": 9 * 60,
    "sgt": 8 * 60,
    "hkt": 8 * 60,
    "aest": 10 * 60,
    "aedt": 11 * 60,
    "nzst": 12 * 60,
    "nzdt": 13 * 60,
}
_CLOCK_TZ_IANA_ALIASES: dict[str, str] = {
    "pt": "America/Los_Angeles",
    "mt": "America/Denver",
    "ct": "America/Chicago",
    "et": "America/New_York",
}
_ISO_CLOCK_SKEW_SECONDS = 300.0
_ISO_CLOCK_SKEW_COOLDOWN_SECONDS = 60.0
_ETA_UNIT_SECONDS: dict[str, float] = {
    "ms": 0.001,
    "millisec": 0.001,
    "millisecs": 0.001,
    "millisecond": 0.001,
    "milliseconds": 0.001,
    "s": 1.0,
    "sec": 1.0,
    "secs": 1.0,
    "second": 1.0,
    "seconds": 1.0,
    "m": 60.0,
    "min": 60.0,
    "mins": 60.0,
    "minute": 60.0,
    "minutes": 60.0,
    "h": 3600.0,
    "hr": 3600.0,
    "hrs": 3600.0,
    "hour": 3600.0,
    "hours": 3600.0,
    "d": 86400.0,
    "day": 86400.0,
    "days": 86400.0,
    "w": 604800.0,
    "wk": 604800.0,
    "wks": 604800.0,
    "week": 604800.0,
    "weeks": 604800.0,
    "mo": 2592000.0,
    "month": 2592000.0,
    "months": 2592000.0,
}

# Strict separation: local lock timeouts NEVER classify as 401 (#86).
_LOCK_TIMEOUT_RE = re.compile(
    r"(?:singleflight|account|file|writer)\s+lock\s+timeout"
    r"|timed\s+out\s+(?:waiting\s+for|acquiring)\s+(?:[^\n]{0,60}\b)?lock\b"
    r"|timed\s+out\s+waiting\s+for\s+singleflight\s+sign-in\s+check",
    re.IGNORECASE,
)
QUOTA_EXHAUSTED_RE = re.compile(
    r"insufficient_quota|exceeded your current quota|billing_hard_limit|credit balance is too low"
    r"|insufficient credits|out of credits|out of extra usage|usage[_ ]limit[_ ]reached"
    r"|(?:individual|team|account|plan|subscription|billing) quota(?:[_ ]limit)?[_ ](?:reached|exhausted|exceeded)"
    r"|upgrade your (?:subscription|plan)|does not have an eligible [^\n]{1,60} plan\b"
    r"|(?:you(?:'ve|\u2019ve| have) )?hit your (?:usage )?limit"
    r"|(?:you(?:'ve|\u2019ve| have) )?reached "
    r"(?:(?:your |today(?:'s|\u2019s) )"
    r"(?:(?:daily|weekly|monthly|hourly|5[\s-]?h(?:our)?|session|usage|quota|plan|subscription|"
    r"account|billing|spend(?:ing)?|credit|message|prompt|request|model|claude|codex|gemini|"
    r"opus|sonnet|haiku|pro|max|plus|ultra|team|enterprise)\s+){0,3}(?:allowance|limit)"
    r"|(?:the\s+)?(?:(?:daily|weekly|monthly|hourly|5[\s-]?h(?:our)?|usage|quota|plan|subscription|"
    r"billing|spend(?:ing)?|credit)\s+){1,3}(?:allowance|limit)"
    r"|(?:your |today(?:'s|\u2019s) )?(?:daily |weekly |monthly )?allowance)\b"
    r"|\ballowance[_ ](?:reached|exhausted|exceeded)\b"
    r"|\b(?:tokens|requests|usage|allowance) per (?:month|week|day)\b|exhausted your capacity"
    r"|(?:daily|weekly|monthly|project)\s+(?:spend(?:ing)?\s+|usage\s+)?(?:cap|limit|quota)\b"
    r"|\bspend(?:ing)?\s+cap\b|payment required|\b(?:http|status)[_ =:]*402\b",
    re.IGNORECASE,
)
GENERIC_QUOTA_EXCEEDED_RE = re.compile(
    r"(?<!rate )(?<!concurrency )(?<!capacity )(?<!connection )(?<!context )"
    r"(?<!disk )(?<!disc )(?<!filesystem )(?<!file system )(?<!storage )(?<!inode )"
    r"\bquota(?:[_ ]limit)?[_ ](?:exceeded|reached|exhausted)\b"
    r"|resource[_ ]exhausted[^\n]{0,120}\b(?:quota|spend(?:ing)?\s+cap)\b",
    re.IGNORECASE,
)
BURST_RATE_LIMIT_RE = re.compile(
    r"per[\s_-]*(?:min(?:ute)?|sec(?:ond)?)\b|(?:permodel|tokens|requests)per(?:model)?per(?:minute|second)\b"
    r"|(?:requests?|reqs?|tokens?)\s*(?:per|/)\s*(?:min(?:ute)?|sec(?:ond)?|m|s)\b"
    r"|\bspend(?:ing)?[- ]based\s+rate\s+limit\b|\bspending\s+rate\s+has\s+exceeded\b"
    r"|(?<![.\w/-])(?:rpm|tpm|rps|tps)\b",
    re.IGNORECASE,
)
_HARD_QUOTA_RE = re.compile(
    r"(?<![/\w#?=&-])per[\s_-]*(?:day|week|month)\b"
    r"|(?:requests?|tokens?|queries|calls|permodel)per(?:model)?per(?:day|week|month)\b"
    r"|(?:daily|weekly|monthly|project)\s+(?:spend(?:ing)?\s+|usage\s+)?(?:cap|quota|limit|allowance)\b"
    r"|\bspend(?:ing)?\s+cap\b|billing_hard_limit|credit balance is too low"
    r"|insufficient credits|out of credits|out of extra usage|payment required|\b(?:http|status)[_ =:]*402\b",
    re.IGNORECASE,
)
INVALID_API_KEY_RE = re.compile(
    r"invalid[_ -]?(?:x-)?api[_ -]?key|incorrect\s+api\s+key"
    r"|api[_ ]key[_ ](?:not[_ ]valid|invalid|expired)|no\s+api\s+key\s+found\s+for\b",
    re.IGNORECASE,
)
API_KEY_FORBIDDEN_RE = re.compile(
    r"\b(?:http|status)[_ =:]*403\b|\b403\s+forbidden\b"
    r"|\bpermission[_ ]?(?:denied|error)\b"
    r"|(?:api[_ ]?key|account|organization)\s+(?:is\s+|has\s+been\s+)?(?:disabled|suspended|revoked|deactivated)",
    re.IGNORECASE,
)
MODEL_INCOMPATIBLE_RE = re.compile(
    r"(?:your\s+(?:account|plan|subscription|tier|organization)\s+(?:does\s+not\s+(?:have\s+access\s+to|include|support)|cannot\s+access)\s+[^\n]{0,80}\b(?:model|claude|opus|sonnet|gpt|codex|gemini|spark)\b)"
    r"|(?:model\s+[`'\"]?[A-Za-z0-9._:/-]{2,80}[`'\"]?\s+(?:is\s+)?(?:not\s+(?:available|supported|enabled|allowed|accessible)|unavailable)\s+(?:for|on|under|with)\s+(?:your|this)\s+(?:account|plan|subscription|tier|organization|free\s+tier|pro\s+plan|plus\s+plan))"
    r"|(?:(?:requires?|available\s+only\s+(?:on|for|with)|restricted\s+to)\s+(?:an?\s+)?(?:ultra|max|pro|plus|team|enterprise|paid)\s+(?:plan|tier|subscription))"
    r"|(?:you\s+do\s+not\s+have\s+access\s+to\s+(?:the\s+)?model\b)"
    r"|(?:model[_ ]not[_ ](?:allowed|enabled|permitted|entitled|accessible)\b)"
    r"|(?:downgraded\s+to\s+[^\n]{0,60}\btier\b)",
    re.IGNORECASE,
)
SESSION_AUTH_EXPIRED_RE = re.compile(
    r"authentication[_ ](?:error|failed(?!\s+or\s+timed\s+out\b)|required|unavailable)"
    r"|token[_ ]expired|not logged in(?:to)?"
    r"|\b(?:unauthorized|unauthenticated)\b|\b(?:http|status)[_ =:]*401\b"
    r"|re-authenticate|please sign in|sign in again",
    re.IGNORECASE,
)
# Re-export declarative model-family & canonical slug registry from `model_catalog`.
HARNESS_QUOTA_FAMILY_SLUGS: dict[tuple[str, str], tuple[str, ...]] = QUOTA_FAMILY_MODEL_SLUGS
_SHARED_FAMILIES = {
    "antigravity": frozenset({"Gemini", "Claude"}),
    "codex": frozenset({"Codex", "Codex Spark"}),
    "claude": frozenset({"Claude Sonnet", "Claude Opus", "Claude Haiku"}),
    "pi": frozenset(
        {
            "Google Ultra",
            "Google Pro",
            "Google Flash",
            "Gemini CLI Pro",
            "Gemini CLI Flash",
            "Google Antigravity Pro",
            "Google Antigravity Flash",
            "Codex",
            "Codex Spark",
            "DeepSeek",
            "Moonshot",
        }
    ),
}
_GENERIC_POOL_TOKENS = frozenset(
    {"weekly", "5h", "daily", "session", "all", "claude", "code", "codex", "3p", "gemini"}
)
_BUCKET_PROBES = {
    "antigravity": ("gemini-pro", "claude-opus-4-6", "gpt-oss-120b"),
    "codex": ("gpt-5.4", "gpt-5.3-codex-spark"),
    "claude": ("claude-sonnet-4-6", "claude-opus-4-6", "claude-haiku-4-5"),
}


class AccountLockTimeoutError(TimeoutError):
    """Raised on local account/singleflight lock contention — strictly distinct from genuine 401."""


class QuotaReading(BaseModel, frozen=True, allow_inf_nan=False):
    pool: str = Field(pattern=r"^[A-Za-z0-9_./-]+$")
    remaining: float
    unit: Literal["%", "USD", "CNY"] = "%"
    minutes: int | None = Field(default=None, gt=0)
    resets_at: int | None = None


class AccountQuota(BaseModel, frozen=True, allow_inf_nan=False):
    account: str
    checked: float
    readings: list[QuotaReading]
    next_probe_after: float = 0.0


@dataclass(frozen=True, slots=True)
class ProfileRunwayAssessment:
    """Healthy account evaluation carrying waterfall deadline (`min(weekly_reset, membership_expires_at)`)."""

    profile: SavedAccountProfile
    pi_tier: int
    long_resets_at: int | None
    active_seat_count: float
    effective_deadline_at: float | None = None


def seat_load_weight(workgroup_name: str, agent_name: str) -> float:
    """Return quota load weight (`0.25` for lightweight control seats, `1.0` for worker seats)."""
    group = workgroup_name.strip().lower()
    role = agent_name.strip().lower().rsplit("/", 1)[-1].split("-", 1)[0]
    return (
        _CONTROL_SEAT_LOAD_WEIGHT
        if (group in _CONTROL_GROUPS or role in _CONTROL_ROLES)
        else _WORKER_SEAT_LOAD_WEIGHT
    )


# -------------------------------------------------------------------------
# Fault classification & reset ETA parsing
# -------------------------------------------------------------------------


def is_lock_timeout_detail(detail: str) -> bool:
    return bool(detail and _LOCK_TIMEOUT_RE.search(detail))


def is_hard_quota_fault(detail: str) -> bool:
    """Return whether `detail` names a hard daily/weekly/monthly/billing cap (ignoring doc URLs)."""
    if not detail:
        return False
    scrubbed = _URL_STRIP_RE.sub(" ", detail)
    return bool(_HARD_QUOTA_RE.search(scrubbed))


def is_burst_rate_limit_fault(detail: str) -> bool:
    if not detail:
        return False
    scrubbed = _URL_STRIP_RE.sub(" ", detail)
    return bool(BURST_RATE_LIMIT_RE.search(scrubbed)) and not bool(_HARD_QUOTA_RE.search(scrubbed))


def _match_eta_seconds(match: re.Match[str]) -> float | None:
    unit_text = match.group(1) or match.group(2) or match.group(4)
    if unit_text:
        return _parse_reset_eta_seconds(unit_text)
    if bare_secs := match.group(3):
        with suppress(ValueError):
            val = float(bare_secs)
            if math.isfinite(val) and val >= 0.0:
                return max(1.0, float(math.ceil(val)))
    return None


def parse_burst_retry_delay_seconds(detail: str) -> float | None:
    if (
        detail
        and (match := QUOTA_RESET_ETA_RE.search(detail))
        and (delay := _match_eta_seconds(match)) is not None
    ):
        return min(90.0, max(1.0, delay + 1.0))
    return None


def is_account_forbidden_fault(detail: str) -> bool:
    """Return whether `detail` signals a 403 suspended/revoked/forbidden account (distinct from 401)."""
    if not detail or is_lock_timeout_detail(detail) or is_os_io_error_text(detail):
        return False
    if is_model_incompatible_fault(detail):
        return False
    return bool(API_KEY_FORBIDDEN_RE.search(detail))


def is_model_incompatible_fault(detail: str) -> bool:
    """Return whether `detail` explicitly indicates account/tier incompatibility with the requested model."""
    if not detail or is_lock_timeout_detail(detail) or is_os_io_error_text(detail):
        return False
    return bool(MODEL_INCOMPATIBLE_RE.search(detail))


def classify_profile_fault_kind(detail: str) -> ProfileFaultKind:
    """Classify one turn/probe error into a mutually exclusive profile fault category."""
    if not detail or is_lock_timeout_detail(detail) or is_os_io_error_text(detail):
        return "none"
    if is_model_incompatible_fault(detail):
        return "model_incompatible"
    if SESSION_AUTH_EXPIRED_RE.search(detail) or INVALID_API_KEY_RE.search(detail):
        return "auth_expired"
    if API_KEY_FORBIDDEN_RE.search(detail):
        return "account_forbidden"
    if is_burst_rate_limit_fault(detail):
        return "burst_rate_limit"
    if QUOTA_EXHAUSTED_RE.search(detail) or GENERIC_QUOTA_EXCEEDED_RE.search(detail):
        return "quota_exhausted"
    return "none"


def classify_profile_quota_or_auth_fault(detail: str) -> tuple[bool, bool]:
    """Return `(is_quota_fault, is_auth_fault)`, excluding lock timeouts (#86), OS IO, and model incompatibility."""
    if is_lock_timeout_detail(detail) or is_os_io_error_text(detail):
        return False, False
    if is_model_incompatible_fault(detail):
        return False, False
    is_auth = bool(SESSION_AUTH_EXPIRED_RE.search(detail) or INVALID_API_KEY_RE.search(detail))
    is_quota = not is_burst_rate_limit_fault(detail) and bool(
        QUOTA_EXHAUSTED_RE.search(detail) or GENERIC_QUOTA_EXCEEDED_RE.search(detail)
    )
    return is_quota, is_auth


def _parse_reset_eta_seconds(raw_eta: str) -> float | None:
    matches = _ETA_CHUNK_RE.findall(raw_eta.lower())
    if not matches:
        return None
    total = 0.0
    for amount, unit in matches:
        factor = _ETA_UNIT_SECONDS.get(unit.strip().lower())
        if factor is None:
            return None
        total += float(amount) * factor
    if not math.isfinite(total) or total < 0.0:
        return None
    return max(1.0, float(math.ceil(total)))


def _resolve_clock_timezone(raw_tz: str | None) -> tzinfo | None:
    """Resolve an IANA zone, common abbreviation, or `UTC±HH[:MM]` offset; `None` if unrecognized."""
    token = (raw_tz or "").strip()
    if not token:
        return datetime.now().astimezone().tzinfo
    low = token.lower()
    if (offset_mins := _CLOCK_TZ_OFFSETS.get(low)) is not None:
        return UTC if offset_mins == 0 else timezone(timedelta(minutes=offset_mins))
    if iana_alias := _CLOCK_TZ_IANA_ALIASES.get(low):
        with suppress(ZoneInfoNotFoundError):
            return ZoneInfo(iana_alias)
    if offset_match := _UTC_OFFSET_RE.match(token):
        sign = 1 if offset_match.group(1) == "+" else -1
        hours = int(offset_match.group(2))
        mins = int(offset_match.group(3) or "0")
        if 0 <= hours <= 14 and 0 <= mins < 60:
            return timezone(timedelta(minutes=sign * (hours * 60 + mins)))
        return None
    if "/" in token:
        with suppress(ZoneInfoNotFoundError):
            return ZoneInfo(token)
    return None


def compact_reset_eta(raw_eta: str) -> str:
    seconds = _parse_reset_eta_seconds(raw_eta)
    return format_compact_eta_seconds(seconds) if seconds is not None else "".join(raw_eta.split())


def format_compact_eta_seconds(seconds: float) -> str:
    total = max(1, round(seconds))
    if total >= 86400:
        days, rem = divmod(total, 86400)
        return f"{days}d{rem // 3600}h" if rem >= 3600 else f"{days}d"
    if total >= 3600:
        hours, rem = divmod(total, 3600)
        return f"{hours}h{rem // 60}m" if rem >= 60 else f"{hours}h"
    return f"{total // 60}m" if total >= 60 else f"{total}s"


def extract_quota_reset_timestamp(reason: str, *, now: float | None = None) -> float | None:
    if not reason:
        return None
    base_now = time.time() if now is None else now
    if (match := QUOTA_RESET_ETA_RE.search(reason)) and (
        delay := _match_eta_seconds(match)
    ) is not None:
        return base_now + delay
    if iso_match := _ISO_RESET_RE.search(reason):
        raw = iso_match.group(1).strip()
        raw = f"{raw[:-1]}+00:00" if raw.endswith(("Z", "z")) else raw
        with suppress(ValueError, OSError, OverflowError):
            parsed_dt = datetime.fromisoformat(raw)
            epoch = (parsed_dt if parsed_dt.tzinfo else parsed_dt.replace(tzinfo=UTC)).timestamp()
            if epoch > base_now:
                return epoch
            if base_now - epoch <= _ISO_CLOCK_SKEW_SECONDS:
                return base_now + _ISO_CLOCK_SKEW_COOLDOWN_SECONDS
    if clock_match := _CLOCK_RESET_RE.search(reason):
        hour_str, minute_str, meridiem_str, tz_str = clock_match.groups()
        if minute_str is not None or meridiem_str is not None:
            hour, minute, meridiem = (
                int(hour_str),
                int(minute_str or "0"),
                (meridiem_str or "").lower(),
            )
            if meridiem in ("am", "pm"):
                if not (1 <= hour <= 12 and 0 <= minute < 60):
                    return None
                hour = (0 if hour == 12 else hour) + (12 if meridiem == "pm" else 0)
            elif not (0 <= hour < 24 and 0 <= minute < 60):
                return None
            tz = (
                _resolve_clock_timezone(tz_str) or datetime.now().astimezone().tzinfo
                if tz_str
                else datetime.now().astimezone().tzinfo
            )
            scheduled = datetime.fromtimestamp(base_now, tz=tz).replace(
                hour=hour, minute=minute, second=0, microsecond=0
            )
            return (
                scheduled + timedelta(days=1) if scheduled.timestamp() <= base_now else scheduled
            ).timestamp()
    return None


def extract_quota_reset_hint(reason: str, *, now: float | None = None) -> str | None:
    base_now = time.time() if now is None else now
    epoch = extract_quota_reset_timestamp(reason, now=base_now)
    return format_compact_eta_seconds(epoch - base_now) if epoch and epoch > base_now else None


# -------------------------------------------------------------------------
# 4-harness model-family classification & bucket matching
# -------------------------------------------------------------------------


def normalize_quota_model_key(model: str | None) -> str:
    return normalize_model_token(model)


def _word_tokens(text: str) -> set[str]:
    return word_tokens(text)


def _is_agy_third_party(key: str) -> bool:
    return is_agy_third_party(key)


def _is_codex_spark(key: str) -> bool:
    return is_codex_spark(key)


def _readonly_profile_dir(
    normalized: str,
    *,
    profile_id: str | None = None,
    profile_dir: Path | None = None,
    is_default_profile: bool | None = None,
    home: Path | None = None,
) -> tuple[Path | None, bool]:
    default_dir = default_harness_config_dir(normalized, home=home)
    if profile_dir is not None:
        expanded = profile_dir.expanduser()
        if is_default_profile is not None:
            return expanded, is_default_profile
        is_def = expanded == default_dir
        if not is_def:
            with suppress(OSError):
                is_def = expanded.resolve() == default_dir.resolve()
        return expanded, is_def
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return None, bool(is_default_profile)
    effective = resolve_effective_profile_id(normalized, profile_id, home)
    if effective == SIGNED_OUT_PROFILE_ID:
        return None, False
    iso_dir = isolated_profiles_directory(normalized, home=home) / effective
    if effective != "default" and is_promoted_profile_dir(iso_dir):
        return iso_dir, (False if is_default_profile is None else is_default_profile)
    return default_dir, (
        effective == "default" if is_default_profile is None else is_default_profile
    )


def resolve_effective_harness_model(
    harness_key: str,
    model: str | None,
    *,
    profile_id: str | None = None,
    profile_dir: Path | None = None,
    is_default_profile: bool | None = None,
    home: Path | None = None,
) -> str:
    normalized = normalize_budget_harness_key(harness_key)
    cleaned = normalize_quota_model_key(model)
    config_dir, is_default = _readonly_profile_dir(
        normalized,
        profile_id=profile_id,
        profile_dir=profile_dir,
        is_default_profile=is_default_profile,
        home=home,
    )
    if cleaned != _WILD_MODEL_KEY:
        if (
            normalized == "pi"
            and config_dir is not None
            and (
                adapted := adapt_pi_google_model_provider(cleaned, config_dir=config_dir, home=home)
            )
        ):
            return normalize_quota_model_key(adapted)
        return cleaned
    if canonical_harness_or_none(normalized) is None:
        return normalized
    adapter = adapter_for_harness(normalized)
    if config_dir is None:
        return adapter.default_model(
            None,
            default_dir=default_harness_config_dir(normalized, home=home),
            is_default=is_default,
        )
    default_dir = default_harness_config_dir(normalized, home=home)
    if normalized == "codex":
        return adapter.default_model(config_dir, default_dir=default_dir, is_default=is_default)
    settings_path = (
        config_dir / "settings.json"
        if ((config_dir / "settings.json").is_file() or is_default)
        else default_dir / "settings.json"
    )
    raw_settings = read_stat_cached_json(settings_path)
    settings: Mapping[str, object] = raw_settings if isinstance(raw_settings, Mapping) else {}
    if normalized == "pi":
        providers = configured_pi_providers(config_dir, include_ambient=is_default)
        raw_default = adapter.default_model(
            config_dir,
            default_dir=default_dir,
            is_default=is_default,
            configured_providers=providers,
            settings=settings,
        )
        if "/" in raw_default and not raw_default.endswith("/*"):
            return normalize_quota_model_key(
                adapt_pi_google_model_provider(raw_default, config_dir=config_dir, home=home)
                or raw_default
            )
        if raw_default in ("google-ai-ultra/*", "google/*"):
            def_prov = raw_default[:-2]
            if def_prov not in providers:
                alternate = "google" if def_prov == "google-ai-ultra" else "google-ai-ultra"
                if alternate in providers:
                    return f"{alternate}/*"
        return raw_default
    return adapter.default_model(
        config_dir,
        default_dir=default_dir,
        is_default=is_default,
        settings=settings,
    )


def resolve_quota_exhaustion_key(
    harness_key: str,
    model: str | None,
    *,
    runtime_model: str | None = None,
    reason: str = "",
    auth_expired: bool = False,
    profile_id: str | None = None,
    profile_dir: Path | None = None,
    is_default_profile: bool | None = None,
    home: Path | None = None,
) -> str:
    if auth_expired or (bool(reason.strip()) and classify_profile_quota_or_auth_fault(reason)[1]):
        return _WILD_MODEL_KEY
    normalized = normalize_budget_harness_key(harness_key)
    configured = normalize_quota_model_key(model)
    live = normalize_quota_model_key(runtime_model) if runtime_model else ""
    if (
        configured == _WILD_MODEL_KEY
        and not reason.strip()
        and not live
        and normalized not in ISOLATED_PROFILE_HARNESSES
    ):
        return _WILD_MODEL_KEY
    effective = (
        live if (configured == _WILD_MODEL_KEY and live and live != _WILD_MODEL_KEY) else configured
    )
    reason_lower, reason_tokens = reason.lower(), _word_tokens(reason)
    if normalized == "antigravity":
        if effective == _WILD_MODEL_KEY:
            if any(w in reason_lower for w in ("claude", "anthropic", "openai")) or bool(
                reason_tokens & {"3p", "gpt", "o3", "o4"}
            ):
                return _AGY_3P_POOL_KEY
            return _AGY_GEMINI_POOL_KEY
        if _is_agy_third_party(effective):
            return _AGY_3P_POOL_KEY
        if "gemini" in effective or "gemma" in effective:
            return _AGY_GEMINI_POOL_KEY
        return effective
    if normalized == "pi":
        if live.startswith(("google/", "google-antigravity/", "google-gemini-cli/")):
            return live
        if (
            configured == _GOOGLE_AI_ULTRA_POOL_KEY
            or configured.startswith("google-ai-ultra/")
            or live.startswith("google-ai-ultra/")
            or "google ai ultra" in reason_lower
            or "google-ai-ultra" in reason_lower
        ):
            return _GOOGLE_AI_ULTRA_POOL_KEY
        if configured == _WILD_MODEL_KEY:
            resolved = (
                live
                if (live and live != _WILD_MODEL_KEY)
                else resolve_effective_harness_model(
                    normalized,
                    None,
                    profile_id=profile_id,
                    profile_dir=profile_dir,
                    is_default_profile=is_default_profile,
                    home=home,
                )
            )
            return (
                _GOOGLE_AI_ULTRA_POOL_KEY if resolved.startswith("google-ai-ultra/") else resolved
            )
        return configured
    if configured == _WILD_MODEL_KEY:
        return (
            live
            if (live and live != _WILD_MODEL_KEY)
            else resolve_effective_harness_model(
                normalized,
                None,
                profile_id=profile_id,
                profile_dir=profile_dir,
                is_default_profile=is_default_profile,
                home=home,
            )
        )
    return configured


def classify_harness_model_quota_family(
    harness_key: str,
    model: str | None,
    *,
    profile_id: str | None = None,
    profile_dir: Path | None = None,
    is_default_profile: bool | None = None,
    home: Path | None = None,
) -> str:
    normalized = normalize_budget_harness_key(harness_key)
    effective = resolve_effective_harness_model(
        normalized,
        model,
        profile_id=profile_id,
        profile_dir=profile_dir,
        is_default_profile=is_default_profile,
        home=home,
    )
    if canonical_harness_or_none(normalized) is not None:
        return adapter_for_harness(normalized).classify_family(effective)
    tokens = _word_tokens(effective)
    if "gemini" in tokens or "gemma" in tokens:
        return "Gemini"
    if "claude" in tokens:
        return "Claude"
    if "gpt" in tokens or any(tok.startswith(("o1", "o3", "o4")) for tok in tokens):
        return "GPT"
    return (
        (effective.split("-", 1)[0].split("/", 1)[-1].capitalize() or "Default")
        if (effective and effective != _WILD_MODEL_KEY)
        else "Default"
    )


def _google_provider_and_slug(key: str) -> tuple[str, str] | None:
    for prefix in ("google-ai-ultra/", "google-antigravity/", "google-gemini-cli/", "google/"):
        if key.startswith(prefix) and (slug := key[len(prefix) :].strip()) and slug != "*":
            return prefix[:-1], slug
    return None


def _pool_key_matches(pool_key: str, model_key: str) -> bool:
    if not pool_key.endswith("/*"):
        return False
    is_gemini = (
        "gemini" in model_key
        or "gemma" in model_key
        or model_key.startswith(("google/", "google-ai-ultra/"))
    )
    if pool_key == _AGY_GEMINI_POOL_KEY:
        return is_gemini and not _is_agy_third_party(model_key)
    if pool_key == _AGY_3P_POOL_KEY:
        return _is_agy_third_party(model_key)
    if pool_key == _CODEX_SPARK_POOL_KEY:
        return _is_codex_spark(model_key)
    if pool_key == _CODEX_STANDARD_POOL_KEY:
        return not _is_codex_spark(model_key)
    if pool_key == _CLAUDE_DEFAULT_POOL_KEY:
        return "claude" in model_key or bool(_word_tokens(model_key) & {"opus", "sonnet", "haiku"})
    if pool_key in ("claude-opus/*", "claude-sonnet/*", "claude-haiku/*"):
        return pool_key.removeprefix("claude-").removesuffix("/*") in _word_tokens(model_key)
    if pool_key == _PI_DEFAULT_POOL_KEY:
        return model_key == _WILD_MODEL_KEY
    return model_key.startswith(pool_key[:-1]) or (
        pool_key == _GOOGLE_AI_ULTRA_POOL_KEY
        and "/" not in model_key
        and model_key in _GOOGLE_AI_ULTRA_MODELS
    )


def models_match_quota_key(configured_model: str | None, recorded_key: str) -> bool:
    recorded, configured = (
        normalize_quota_model_key(recorded_key),
        normalize_quota_model_key(configured_model),
    )
    if recorded == _WILD_MODEL_KEY or configured == recorded:
        return True
    if configured == _WILD_MODEL_KEY:
        return not (
            recorded in (_AGY_3P_POOL_KEY, _CODEX_SPARK_POOL_KEY)
            or _is_codex_spark(recorded)
            or (
                recorded.startswith("claude-")
                and recorded != _CLAUDE_DEFAULT_POOL_KEY
                and recorded.endswith("/*")
            )
        )
    if _pool_key_matches(recorded, configured) or _pool_key_matches(configured, recorded):
        return True
    if (
        (cfg_pair := _google_provider_and_slug(configured))
        and (rec_pair := _google_provider_and_slug(recorded))
        and cfg_pair == rec_pair
    ):
        return True
    return configured.endswith(f"/{recorded}") or recorded.endswith(f"/{configured}")


def harness_model_matches_quota_key(
    harness_key: str,
    configured_model: str | None,
    recorded_key: str,
    *,
    profile_id: str | None = None,
    profile_dir: Path | None = None,
    is_default_profile: bool | None = None,
    home: Path | None = None,
) -> bool:
    normalized, recorded = (
        normalize_budget_harness_key(harness_key),
        normalize_quota_model_key(recorded_key),
    )
    if recorded == _WILD_MODEL_KEY:
        return True
    effective = resolve_effective_harness_model(
        normalized,
        configured_model,
        profile_id=profile_id,
        profile_dir=profile_dir,
        is_default_profile=is_default_profile,
        home=home,
    )
    if (
        normalized == "pi"
        and (cfg_pair := _google_provider_and_slug(effective))
        and (rec_pair := _google_provider_and_slug(recorded))
        and cfg_pair == rec_pair
    ):
        return True
    if shared := _SHARED_FAMILIES.get(normalized):
        cfg_fam = classify_harness_model_quota_family(
            normalized,
            effective,
            profile_id=profile_id,
            profile_dir=profile_dir,
            is_default_profile=is_default_profile,
            home=home,
        )
        rec_fam = classify_harness_model_quota_family(
            normalized,
            recorded,
            profile_id=profile_id,
            profile_dir=profile_dir,
            is_default_profile=is_default_profile,
            home=home,
        )
        if cfg_fam in shared or rec_fam in shared:
            return cfg_fam == rec_fam
    return models_match_quota_key(effective, recorded)


def quota_pool_matches_model(pool: str, model: str | None, *, harness: str | None = None) -> bool:
    pool_lower = pool.lower().strip()
    norm_harness = normalize_budget_harness_key(harness) if harness else ""
    model_clean = (
        (
            (model or "").strip()
            or (resolve_effective_harness_model(norm_harness, None) if norm_harness else "")
        )
        .lower()
        .removesuffix("[1m]")
        .strip()
    )
    model_tokens, pool_tokens = _word_tokens(model_clean), _word_tokens(pool_lower)
    if "bengalfox" in model_tokens:
        model_tokens = (model_tokens - {"bengalfox"}) | {"spark"}
    if "bengalfox" in pool_tokens:
        pool_tokens = (pool_tokens - {"bengalfox"}) | {"spark"}
    if "spark" in pool_tokens:
        return "spark" in model_tokens
    if pool_lower == "codex":
        return "spark" not in model_tokens and (
            not model_tokens
            or not norm_harness
            or norm_harness == "codex"
            or bool(model_tokens & {"openai", "codex", "gpt", "o1", "o3", "o4"})
        )
    if pool_lower == "claude":
        return (
            not model_tokens
            or not norm_harness
            or norm_harness == "claude"
            or "claude" in model_tokens
            or (norm_harness == "antigravity" and is_agy_third_party(model_clean))
            or model_clean == _AGY_3P_POOL_KEY
        )
    if not model_tokens:
        if (
            pool_lower == "3p"
            or pool_lower.startswith(("3p-", "3p_", "claude-", "claude_"))
            or bool(pool_tokens & {"opus", "haiku"})
        ):
            return False
        extra = pool_tokens - _GENERIC_POOL_TOKENS
        return (
            (norm_harness == "antigravity" or not extra or "pro" in extra)
            if (pool_lower == "gemini" or pool_lower.startswith(("gemini-", "gemini_")))
            else not extra
        )
    if claude_tiers := (pool_tokens & {"opus", "sonnet", "haiku"}):
        return (
            False
            if (model_tokens & {"gemini", "gemma"})
            else (model_clean == _AGY_3P_POOL_KEY or bool(claude_tiers & model_tokens))
        )
    if pool_lower == "gemini" or pool_lower.startswith(("gemini-", "gemini_")):
        if not (model_tokens & {"gemini", "gemma"}):
            return False
        if norm_harness == "antigravity":
            return True
        extra = pool_tokens - _GENERIC_POOL_TOKENS
        if not extra:
            return True
        return (
            bool(model_tokens & GEMINI_FLASH_TIER_TOKENS)
            if "flash" in extra
            else (
                not bool(model_tokens & GEMINI_FLASH_TIER_TOKENS)
                if "pro" in extra
                else bool(extra & model_tokens)
            )
        )
    if pool_lower == "3p" or pool_lower.startswith(("3p-", "3p_", "claude-", "claude_")):
        if model_tokens & {"gemini", "gemma"}:
            return False
        extra = pool_tokens - {"3p", "claude", "code", "weekly", "5h", "daily", "session", "all"}
        return model_clean == _AGY_3P_POOL_KEY or not extra or bool(extra & model_tokens)
    if extra := (pool_tokens - _GENERIC_POOL_TOKENS):
        return bool(extra & model_tokens)
    pool_compact, model_compact = (
        "".join(re.findall(r"[a-z0-9]+", pool_lower)),
        "".join(re.findall(r"[a-z0-9]+", model_clean)),
    )
    return bool(pool_compact and (pool_compact in model_compact or model_compact in pool_compact))


def currency_pool_matches_model(
    pool: str, model: str | None, *, profile_dir: Path | None = None
) -> bool:
    effective = (model or "").strip()
    if (
        not effective
        and profile_dir is not None
        and isinstance(settings := read_stat_cached_json(profile_dir / "settings.json"), Mapping)
    ):
        effective = str(settings.get("defaultProvider") or "").strip()
    provider, key_lower = pool.split("/", 1)[0].strip().lower(), effective.lower()
    if not provider or not key_lower:
        return False
    if provider in ("moonshotai", "moonshotai-cn"):
        return key_lower in ("moonshot", "moonshotai", "moonshotai-cn") or key_lower.startswith(
            ("moonshot/", "moonshotai/", "moonshotai-cn/")
        )
    return key_lower == provider or key_lower.startswith(f"{provider}/")


# -------------------------------------------------------------------------
# Exhaustion ledger (`quota_state.json`)
# -------------------------------------------------------------------------


def _valid_epoch(value: object, *, after: float = 0.0) -> float | None:
    if (
        isinstance(value, int | float)
        and not isinstance(value, bool)
        and math.isfinite(float(value))
        and float(value) > after
    ):
        return float(value)
    return None


def _canonical_incompatible_model_slug(harness_key: str, model: str | None) -> str:
    """Canonicalize `model` into a stable per-profile incompatibility slug via `model_catalog`."""
    if not model or not model.strip():
        return ""
    cleaned = model.strip()
    if cleaned == _WILD_MODEL_KEY:
        return ""
    slug = normalize_model_slug(cleaned)
    if slug:
        return slug
    token = normalize_quota_model_key(cleaned)
    return "" if token == _WILD_MODEL_KEY else token


def _load_locked_quota_ledger(
    normalized: str, *, now: float, grace_seconds: float = 0.0, home: Path | None = None
) -> tuple[
    dict[str, dict[str, dict[str, object]]],
    dict[str, dict[str, dict[str, object]]],
    dict[str, dict[str, dict[str, object]]],
    bool,
]:
    """Read and prune `profiles`, `burst_cooldowns`, and `model_incompatible` in `quota_state.json` under lock."""
    raw = read_json_object(quota_state_path(normalized, home=home))
    if not isinstance(raw, Mapping):
        return {}, {}, {}, False
    profiles_map = raw.get("profiles")
    burst_raw = raw.get("burst_cooldowns")
    incompat_raw = raw.get("model_incompatible")
    cleaned: dict[str, dict[str, dict[str, object]]] = {}
    cleaned_bursts: dict[str, dict[str, dict[str, object]]] = {}
    cleaned_incompat: dict[str, dict[str, dict[str, object]]] = {}
    mutated = False
    live_default: str | None = None
    if isinstance(profiles_map, Mapping):
        for profile_id, bucket in profiles_map.items():
            if not isinstance(profile_id, str) or not isinstance(bucket, Mapping):
                mutated = True
                continue
            kept: dict[str, dict[str, object]] = {}
            for model_key, entry in bucket.items():
                if not isinstance(model_key, str) or not isinstance(entry, Mapping):
                    mutated = True
                    continue
                reset_at = _valid_epoch(entry.get("resets_at"))
                if reset_at is not None:
                    if reset_at + grace_seconds <= now:
                        mutated = True
                        continue
                else:
                    exhausted_at = _valid_epoch(entry.get("exhausted_at"))
                    if exhausted_at is None or exhausted_at + 86400.0 <= now:
                        mutated = True
                        continue
                rec_mtime = entry.get("cred_mtime_ns")
                if (
                    (entry.get("auth_expired") is True or entry.get("account_forbidden") is True)
                    and isinstance(rec_mtime, int)
                    and not isinstance(rec_mtime, bool)
                    and profile_credential_mtime_ns(normalized, profile_id, home=home) > rec_mtime
                ):
                    mutated = True
                    continue
                if profile_id == "default" and (
                    recorded_id := str(entry.get("identity") or "").strip().lower()
                ):
                    if live_default is None:
                        live_default = current_default_profile_identity(normalized, home=home)
                    if live_default and live_default != recorded_id:
                        mutated = True
                        continue
                kept[model_key] = dict(entry)
            if kept:
                cleaned[profile_id] = kept
    elif profiles_map is not None:
        mutated = True

    if isinstance(burst_raw, Mapping):
        for profile_id, bucket in burst_raw.items():
            if not isinstance(profile_id, str) or not isinstance(bucket, Mapping):
                mutated = True
                continue
            kept_burst: dict[str, dict[str, object]] = {}
            for model_key, entry in bucket.items():
                if not isinstance(model_key, str) or not isinstance(entry, Mapping):
                    mutated = True
                    continue
                cooldown_until = _valid_epoch(entry.get("cooldown_until"))
                if cooldown_until is None or cooldown_until <= now:
                    mutated = True
                    continue
                kept_burst[model_key] = dict(entry)
            if kept_burst:
                cleaned_bursts[profile_id] = kept_burst
    elif burst_raw is not None:
        mutated = True

    if isinstance(incompat_raw, Mapping):
        for profile_id, bucket in incompat_raw.items():
            if not isinstance(profile_id, str) or not isinstance(bucket, Mapping):
                mutated = True
                continue
            kept_incompat: dict[str, dict[str, object]] = {}
            for slug, entry in bucket.items():
                if not isinstance(slug, str) or not isinstance(entry, Mapping):
                    mutated = True
                    continue
                expires_at = _valid_epoch(entry.get("expires_at"))
                if expires_at is None or expires_at <= now:
                    mutated = True
                    continue
                rec_mtime = entry.get("cred_mtime_ns")
                if (
                    isinstance(rec_mtime, int)
                    and not isinstance(rec_mtime, bool)
                    and profile_credential_mtime_ns(normalized, profile_id, home=home) > rec_mtime
                ):
                    mutated = True
                    continue
                kept_incompat[slug] = dict(entry)
            if kept_incompat:
                cleaned_incompat[profile_id] = kept_incompat
    elif incompat_raw is not None:
        mutated = True

    return cleaned, cleaned_bursts, cleaned_incompat, mutated


def _persist_quota_state(
    normalized: str,
    profiles_map: Mapping[str, Mapping[str, Mapping[str, object]]],
    burst_cooldowns: Mapping[str, Mapping[str, Mapping[str, object]]] = {},
    model_incompatible: Mapping[str, Mapping[str, Mapping[str, object]]] | None = None,
    *,
    home: Path | None = None,
) -> None:
    write_quota_state_payload(
        normalized,
        profiles_map=profiles_map,
        burst_cooldowns=burst_cooldowns,
        model_incompatible=model_incompatible,
        home=home,
    )


def record_profile_burst_cooldown(
    harness_key: str,
    profile_id: str,
    *,
    model: str | None = None,
    reason: str = "",
    retry_after_seconds: float | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> float:
    """Record a short burst-429 cooldown in `quota_state.json` without marking hard exhaustion."""
    normalized = normalize_budget_harness_key(harness_key)
    clean_id = profile_id.strip() or "default"
    base_now = time.time() if now is None else now
    default_cd = (
        adapter_for_harness(normalized).quota_characteristics.burst_cooldown_default_seconds
        if canonical_harness_or_none(normalized) is not None
        else 60.0
    )
    raw_duration = (
        retry_after_seconds
        if (retry_after_seconds is not None and retry_after_seconds > 0.0)
        else (parse_burst_retry_delay_seconds(reason) or default_cd)
    )
    duration = min(_BURST_COOLDOWN_MAX_SECONDS, max(_BURST_COOLDOWN_MIN_SECONDS, raw_duration))
    cooldown_until = base_now + duration
    model_key = resolve_quota_exhaustion_key(
        normalized,
        model,
        reason=reason,
        profile_id=clean_id,
        home=home,
    )
    with exclusive_file_lock(
        account_profile_lock_path(normalized, "quota_state", scope="ledger", home=home)
    ):
        profiles_map, burst_map, incompat_map, _ = _load_locked_quota_ledger(
            normalized, now=base_now, grace_seconds=86400.0, home=home
        )
        bucket = burst_map.setdefault(clean_id, {})
        prev_until = _valid_epoch((bucket.get(model_key) or {}).get("cooldown_until"))
        effective_until = max(cooldown_until, prev_until or 0.0)
        bucket[model_key] = {
            "recorded_at": base_now,
            "cooldown_until": effective_until,
            "reason": reason.strip()[:300],
        }
        _persist_quota_state(normalized, profiles_map, burst_map, incompat_map, home=home)
    return effective_until


def clear_profile_burst_cooldown(
    harness_key: str,
    profile_id: str,
    *,
    model: str | None = None,
    max_recorded_at: float | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> None:
    """Clear active burst-429 cooldowns for `(harness_key, profile_id)` after a healthy turn."""
    normalized = normalize_budget_harness_key(harness_key)
    clean_id = profile_id.strip() or "default"
    base_now = time.time() if now is None else now
    if not quota_state_path(normalized, home=home).is_file():
        return
    with exclusive_file_lock(
        account_profile_lock_path(normalized, "quota_state", scope="ledger", home=home)
    ):
        profiles_map, burst_map, incompat_map, mutated = _load_locked_quota_ledger(
            normalized, now=base_now, grace_seconds=86400.0, home=home
        )
        if bucket := burst_map.get(clean_id):
            for key in list(bucket):
                entry = bucket[key]
                recorded_at = _valid_epoch(entry.get("recorded_at"))
                if (
                    max_recorded_at is not None
                    and recorded_at is not None
                    and recorded_at > max_recorded_at
                ):
                    continue
                if model is not None and not harness_model_matches_quota_key(
                    normalized, model, key, profile_id=clean_id, home=home
                ):
                    continue
                bucket.pop(key, None)
                mutated = True
            if not bucket:
                burst_map.pop(clean_id, None)
                mutated = True
        if mutated:
            _persist_quota_state(normalized, profiles_map, burst_map, incompat_map, home=home)


def record_profile_model_incompatible(
    harness_key: str,
    profile_id: str,
    model: str | None,
    *,
    reason: str = "",
    ttl_seconds: float = MODEL_INCOMPATIBLE_TTL_SECONDS,
    home: Path | None = None,
    now: float | None = None,
) -> float | None:
    """Mark `(profile_id, canonical_model_slug)` incompatible for `ttl_seconds` (default 45m).

    Scoped strictly to the specific model slug so the profile remains eligible for other models it
    supports, and auto-clears on re-login or fresh probe listing the model.
    """
    normalized = normalize_budget_harness_key(harness_key)
    clean_id = profile_id.strip() or "default"
    slug = _canonical_incompatible_model_slug(normalized, model)
    if not slug:
        return None
    base_now = time.time() if now is None else now
    expires_at = base_now + max(60.0, float(ttl_seconds))
    with exclusive_file_lock(
        account_profile_lock_path(normalized, "quota_state", scope="ledger", home=home)
    ):
        profiles_map, burst_map, incompat_map, _ = _load_locked_quota_ledger(
            normalized, now=base_now, grace_seconds=86400.0, home=home
        )
        bucket = incompat_map.setdefault(clean_id, {})
        bucket[slug] = {
            "recorded_at": base_now,
            "expires_at": expires_at,
            "reason": reason.strip()[:400],
            "cred_mtime_ns": profile_credential_mtime_ns(normalized, clean_id, home=home),
        }
        _persist_quota_state(normalized, profiles_map, burst_map, incompat_map, home=home)
    return expires_at


def clear_profile_model_incompatible(
    harness_key: str,
    profile_id: str,
    *,
    model: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> None:
    """Clear `model_incompatible` marker(s) for `(profile_id, model)` or all models if `model=None`."""
    normalized = normalize_budget_harness_key(harness_key)
    clean_id = profile_id.strip() or "default"
    base_now = time.time() if now is None else now
    if not quota_state_path(normalized, home=home).is_file():
        return
    target_slug = (
        _canonical_incompatible_model_slug(normalized, model) if model is not None else None
    )
    with exclusive_file_lock(
        account_profile_lock_path(normalized, "quota_state", scope="ledger", home=home)
    ):
        profiles_map, burst_map, incompat_map, mutated = _load_locked_quota_ledger(
            normalized, now=base_now, grace_seconds=86400.0, home=home
        )
        if bucket := incompat_map.get(clean_id):
            if target_slug is None:
                incompat_map.pop(clean_id, None)
                mutated = True
            elif target_slug in bucket:
                bucket.pop(target_slug, None)
                if not bucket:
                    incompat_map.pop(clean_id, None)
                mutated = True
        if mutated:
            _persist_quota_state(normalized, profiles_map, burst_map, incompat_map, home=home)


def profile_incompatible_models(
    harness_key: str,
    profile_id: str,
    *,
    home: Path | None = None,
    now: float | None = None,
) -> tuple[tuple[str, float], ...]:
    """Return active `(canonical_slug, expires_at)` incompatibility pairs for `(harness, profile_id)`."""
    normalized = normalize_budget_harness_key(harness_key)
    clean_id = profile_id.strip() or "default"
    base_now = time.time() if now is None else now
    raw = read_stat_cached_json(quota_state_path(normalized, home=home))
    incompat_raw = raw.get("model_incompatible") if isinstance(raw, Mapping) else None
    bucket = incompat_raw.get(clean_id) if isinstance(incompat_raw, Mapping) else None
    if not isinstance(bucket, Mapping):
        return ()
    live_mtime: int | None = None
    active: list[tuple[str, float]] = []
    for slug, entry in sorted(bucket.items()):
        if not isinstance(slug, str) or not isinstance(entry, Mapping):
            continue
        expires_at = _valid_epoch(entry.get("expires_at"), after=base_now)
        if expires_at is None:
            continue
        rec_mtime = entry.get("cred_mtime_ns")
        if isinstance(rec_mtime, int) and not isinstance(rec_mtime, bool):
            if live_mtime is None:
                live_mtime = profile_credential_mtime_ns(normalized, clean_id, home=home)
            if live_mtime > rec_mtime:
                continue
        active.append((slug, expires_at))
    return tuple(active)


def is_profile_model_incompatible(
    harness_key: str,
    profile_id: str,
    model: str | None,
    *,
    home: Path | None = None,
    now: float | None = None,
) -> bool:
    """Return `True` when `(profile_id, model)` has an active `model_incompatible` entry."""
    normalized = normalize_budget_harness_key(harness_key)
    target_slug = _canonical_incompatible_model_slug(normalized, model)
    if not target_slug:
        return False
    return any(
        slug == target_slug
        for slug, _ in profile_incompatible_models(normalized, profile_id, home=home, now=now)
    )


def reconcile_profile_supported_models(
    harness_key: str,
    profile_id: str,
    supported_models: Sequence[str],
    *,
    target_models: Sequence[str | None] = (),
    home: Path | None = None,
    now: float | None = None,
) -> None:
    """Reconcile per-model incompatibility against a fresh non-empty probe model list (`rc == 0` only).

    NEVER marks anything incompatible when `supported_models` is empty. Clears incompatible entries
    for any model present in `supported_models`, and marks any `target_models` absent from the
    non-empty supported list with `MODEL_INCOMPATIBLE_TTL_SECONDS`.
    """
    normalized = normalize_budget_harness_key(harness_key)
    clean_id = profile_id.strip() or "default"
    supported_slugs = {
        slug
        for raw_model in supported_models
        if (slug := _canonical_incompatible_model_slug(normalized, raw_model))
    }
    if not supported_slugs:
        return
    base_now = time.time() if now is None else now
    target_slugs = [
        slug
        for raw_target in target_models
        if (slug := _canonical_incompatible_model_slug(normalized, raw_target))
    ]
    with exclusive_file_lock(
        account_profile_lock_path(normalized, "quota_state", scope="ledger", home=home)
    ):
        profiles_map, burst_map, incompat_map, mutated = _load_locked_quota_ledger(
            normalized, now=base_now, grace_seconds=86400.0, home=home
        )
        bucket = incompat_map.get(clean_id)
        if bucket:
            for slug in list(bucket):
                if slug in supported_slugs:
                    bucket.pop(slug, None)
                    mutated = True
            if not bucket:
                incompat_map.pop(clean_id, None)
        missing_targets = [slug for slug in target_slugs if slug not in supported_slugs]
        if missing_targets:
            dest = incompat_map.setdefault(clean_id, {})
            cred_mtime = profile_credential_mtime_ns(normalized, clean_id, home=home)
            expires_at = base_now + MODEL_INCOMPATIBLE_TTL_SECONDS
            for slug in missing_targets:
                dest[slug] = {
                    "recorded_at": base_now,
                    "expires_at": expires_at,
                    "reason": f"Model '{slug}' absent from fresh {normalized} probe catalog.",
                    "cred_mtime_ns": cred_mtime,
                }
                mutated = True
        if mutated:
            _persist_quota_state(normalized, profiles_map, burst_map, incompat_map, home=home)


def all_profiles_model_incompatible(
    harness_key: str,
    profiles: Sequence[SavedAccountProfile],
    *,
    model: str | None,
    home: Path | None = None,
    now: float | None = None,
) -> tuple[bool, tuple[str, ...]]:
    """Return `(True, incompatible_profile_ids)` when every enabled profile is incompatible with `model`."""
    normalized = normalize_budget_harness_key(harness_key)
    if not profiles or not _canonical_incompatible_model_slug(normalized, model):
        return False, ()
    base_now = time.time() if now is None else now
    incompatible: list[str] = []
    for profile in profiles:
        if is_profile_model_incompatible(
            normalized, profile.profile_id, model, home=home, now=base_now
        ):
            incompatible.append(profile.profile_id)
        else:
            return False, ()
    return bool(incompatible), tuple(incompatible)


def profile_burst_cooldown_until(
    harness_key: str,
    profile_id: str,
    *,
    model: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> float | None:
    """Return the latest active burst-429 cooldown expiry epoch for `(profile_id, model)`."""
    normalized = normalize_budget_harness_key(harness_key)
    clean_id = profile_id.strip() or "default"
    base_now = time.time() if now is None else now
    raw = read_stat_cached_json(quota_state_path(normalized, home=home))
    burst_raw = raw.get("burst_cooldowns") if isinstance(raw, Mapping) else None
    bucket = burst_raw.get(clean_id) if isinstance(burst_raw, Mapping) else None
    if not isinstance(bucket, Mapping):
        return None
    latest: float | None = None
    for key, entry in bucket.items():
        if not isinstance(key, str) or not isinstance(entry, Mapping):
            continue
        cooldown_until = _valid_epoch(entry.get("cooldown_until"), after=base_now)
        if cooldown_until is None:
            continue
        if model is None or harness_model_matches_quota_key(
            normalized, model, key, profile_id=clean_id, home=home
        ):
            latest = cooldown_until if latest is None else max(latest, cooldown_until)
    return latest


def record_profile_quota_exhausted(
    harness_key: str,
    profile_id: str,
    *,
    model: str | None,
    reason: str,
    resets_at: float | None,
    runtime_model: str | None = None,
    auth_expired: bool = False,
    account_forbidden: bool = False,
    identity: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> float | None:
    if is_lock_timeout_detail(reason) and not auth_expired and not account_forbidden:
        return None
    normalized, clean_id, base_now = (
        normalize_budget_harness_key(harness_key),
        profile_id.strip() or "default",
        time.time() if now is None else now,
    )
    with exclusive_file_lock(
        account_profile_lock_path(normalized, "quota_state", scope="ledger", home=home)
    ):
        state, burst_map, incompat_map, _ = _load_locked_quota_ledger(
            normalized, now=base_now, grace_seconds=86400.0, home=home
        )
        bucket = state.setdefault(clean_id, {})
        recorded_id = (
            identity.strip().lower()
            if identity is not None
            else (
                current_default_profile_identity(normalized, home=home)
                if clean_id == "default"
                else ""
            )
        )
        if clean_id == "default" and recorded_id:
            for key in [
                k
                for k, v in bucket.items()
                if (prev_id := str(v.get("identity") or "").strip().lower())
                and prev_id != recorded_id
            ]:
                bucket.pop(key, None)
        whole_account_block = auth_expired or account_forbidden
        model_key = (
            _WILD_MODEL_KEY
            if account_forbidden
            else resolve_quota_exhaustion_key(
                normalized,
                model,
                runtime_model=runtime_model,
                reason=reason,
                auth_expired=auth_expired,
                profile_id=clean_id,
                home=home,
            )
        )
        valid_reset = (
            None
            if whole_account_block
            else (
                _valid_epoch(resets_at, after=base_now)
                or _valid_epoch((bucket.get(model_key) or {}).get("resets_at"), after=base_now)
            )
        )
        entry: dict[str, object] = {
            "exhausted_at": base_now,
            "resets_at": valid_reset,
            "reason": reason.strip()[:500],
        }
        if auth_expired:
            entry["auth_expired"] = True
            entry["cred_mtime_ns"] = profile_credential_mtime_ns(normalized, clean_id, home=home)
        if account_forbidden:
            entry["account_forbidden"] = True
            entry["cred_mtime_ns"] = profile_credential_mtime_ns(normalized, clean_id, home=home)
        if recorded_id:
            entry["identity"] = recorded_id
        bucket[model_key] = entry
        if (
            not whole_account_block
            and model is not None
            and not harness_model_matches_quota_key(
                normalized, model, model_key, profile_id=clean_id, home=home
            )
        ):
            bucket[normalize_quota_model_key(model)] = dict(entry)
        _persist_quota_state(normalized, state, burst_map, incompat_map, home=home)
    return valid_reset


def clear_profile_quota_exhaustion(
    harness_key: str,
    profile_id: str,
    *,
    model: str | None = None,
    exact_key: str | None = None,
    only_unknown_reset: bool = False,
    only_expired_reset: bool = False,
    preserve_auth_expired: bool = False,
    max_exhausted_at: float | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> None:
    normalized, clean_id, base_now = (
        normalize_budget_harness_key(harness_key),
        profile_id.strip() or "default",
        time.time() if now is None else now,
    )
    with exclusive_file_lock(
        account_profile_lock_path(normalized, "quota_state", scope="ledger", home=home)
    ):
        state, burst_map, incompat_map, mutated = _load_locked_quota_ledger(
            normalized, now=base_now, grace_seconds=86400.0, home=home
        )
        target_ids = [clean_id]
        if normalized in ISOLATED_PROFILE_HARNESSES:
            fingerprint = inspect_profile_directory(
                normalized,
                resolve_profile_config_dir(normalized, clean_id, home=home),
                is_default=(clean_id == "default"),
                home=home,
            ).fingerprint
            if fingerprint:
                for other_id in list(state):
                    if other_id in target_ids:
                        continue
                    other_dir = (
                        default_harness_config_dir(normalized, home=home)
                        if other_id == "default"
                        else isolated_profiles_directory(normalized, home=home) / other_id
                    )
                    if other_id != "default" and not is_promoted_profile_dir(other_dir):
                        continue
                    other_fp = inspect_profile_directory(
                        normalized,
                        other_dir,
                        is_default=(other_id == "default"),
                        home=home,
                    ).fingerprint
                    if other_fp == fingerprint:
                        target_ids.append(other_id)
        for target_id in target_ids:
            if bucket := state.get(target_id):
                for key in list(bucket):
                    row = bucket[key]
                    raw_reset, exhausted_at = (
                        row.get("resets_at"),
                        _valid_epoch(row.get("exhausted_at")),
                    )
                    if preserve_auth_expired and (
                        row.get("auth_expired") is True or row.get("account_forbidden") is True
                    ):
                        continue
                    if exact_key is not None and key != exact_key:
                        continue
                    if model is not None and not harness_model_matches_quota_key(
                        normalized, model, key, profile_id=target_id, home=home
                    ):
                        continue
                    if only_unknown_reset and raw_reset is not None:
                        continue
                    if only_expired_reset and (
                        raw_reset is None or _valid_epoch(raw_reset, after=base_now) is not None
                    ):
                        continue
                    if (
                        max_exhausted_at is not None
                        and exhausted_at is not None
                        and exhausted_at > max_exhausted_at
                    ):
                        continue
                    bucket.pop(key, None)
                    mutated = True
                if not bucket:
                    state.pop(target_id, None)
                    mutated = True
        if mutated:
            _persist_quota_state(normalized, state, burst_map, incompat_map, home=home)


def profile_exhausted_models(
    harness_key: str,
    profile_id: str,
    *,
    include_auth_expired: bool = True,
    now: float | None = None,
    home: Path | None = None,
) -> tuple[tuple[str, float | None], ...]:
    return read_profile_exhausted_tuples(
        harness_key, profile_id, include_auth_expired=include_auth_expired, now=now, home=home
    )


def is_profile_model_exhausted(
    harness_key: str,
    profile_id: str,
    model: str | None,
    *,
    now: float | None = None,
    home: Path | None = None,
) -> bool:
    clean_id = profile_id.strip() or "default"
    return any(
        harness_model_matches_quota_key(harness_key, model, key, profile_id=clean_id, home=home)
        for key, _ in profile_exhausted_models(harness_key, clean_id, now=now, home=home)
    )


def earliest_profile_quota_reset(
    harness_key: str,
    *,
    model: str | None = None,
    candidate_models: Sequence[str | None] | None = None,
    max_exhausted_at: float | None = None,
    profile_ids: Collection[str] | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> tuple[str, float] | None:
    """Return earliest `(profile_id, unlock_epoch)` across `quota_state.json`, burst cooldowns, and `subscription_quota/*.json`."""
    normalized = normalize_budget_harness_key(harness_key)
    base_now = time.time() if now is None else now
    cutoff = max_exhausted_at if max_exhausted_at is not None else base_now
    allowed = (
        {pid.strip() for pid in profile_ids if pid and pid.strip()}
        if profile_ids is not None
        else None
    )
    profiles = [
        prof
        for prof in list_account_profiles(normalized, home=home, now=base_now)
        if (allowed is None or prof.profile_id in allowed)
        and (prof.membership_expires_at is None or prof.membership_expires_at > base_now)
    ]
    # When querying for a paused session (`max_exhausted_at` = `paused_at`), keep recently-expired
    # resets (`paused_at >= resets_at`) from the ledger so due resets are reported instead of `None`.
    raw_ledger, _ = _load_pruned_quota_ledger(
        normalized,
        now=cutoff,
        grace_seconds=86400.0 if max_exhausted_at is not None else 0.0,
        home=home,
    )
    target_models = tuple(candidate_models) if candidate_models else (model,)
    best: tuple[str, float] | None = None
    for prof in profiles:
        profile_id = prof.profile_id
        ledger_bucket = raw_ledger.get(profile_id, {})
        if any(
            bool(row.get("auth_expired")) or bool(row.get("account_forbidden"))
            for row in ledger_bucket.values()
        ):
            continue
        ledger_entries: list[tuple[str, float | None]] = []
        seen_keys: set[str] = set()
        for recorded_key, row in ledger_bucket.items():
            seen_keys.add(recorded_key)
            exhausted_at = _valid_epoch(row.get("exhausted_at"))
            reset_at = _valid_epoch(row.get("resets_at"))
            if max_exhausted_at is not None:
                if exhausted_at is not None and exhausted_at > max_exhausted_at + 5.0:
                    continue
                if reset_at is not None and reset_at < max_exhausted_at - 3600.0:
                    continue
            ledger_entries.append((recorded_key, reset_at))
        for k, r in prof.exhausted_models:
            if k not in seen_keys:
                if max_exhausted_at is not None and r is not None and r < max_exhausted_at - 3600.0:
                    continue
                ledger_entries.append((k, r))

        raw_snap = _read_raw_cached_account_quota(
            normalized,
            profile_id=profile_id,
            expected_key=prof.quota_account_key or None,
            home=home,
        )
        for target_model in target_models:
            effective_model = resolve_effective_harness_model(
                normalized,
                target_model,
                profile_id=profile_id,
                profile_dir=prof.config_directory,
                is_default_profile=(profile_id == "default"),
                home=home,
            )
            if is_profile_model_incompatible(
                normalized, profile_id, effective_model, home=home, now=base_now
            ):
                continue
            ledger_hits = [
                reset_at
                for key, reset_at in ledger_entries
                if harness_model_matches_quota_key(
                    normalized,
                    effective_model,
                    key,
                    profile_id=profile_id,
                    profile_dir=prof.config_directory,
                    is_default_profile=(profile_id == "default"),
                    home=home,
                )
            ]
            snap_hits: list[float] = []
            if raw_snap is not None:
                for row in raw_snap.readings:
                    if (
                        row.unit == "%"
                        and row.remaining <= _DEPLETED_PCT
                        and row.resets_at is not None
                        and quota_pool_matches_model(row.pool, effective_model, harness=normalized)
                    ):
                        if max_exhausted_at is not None:
                            if row.resets_at >= max_exhausted_at - 3600.0:
                                snap_hits.append(float(row.resets_at))
                        elif row.resets_at > cutoff:
                            snap_hits.append(float(row.resets_at))
            burst_until = profile_burst_cooldown_until(
                normalized, profile_id, model=target_model, home=home, now=cutoff
            )
            known_resets = [r for r in ledger_hits if r is not None] + snap_hits
            if burst_until is not None and burst_until > cutoff:
                known_resets.append(burst_until)
            has_unknown_only = bool(ledger_hits) and not known_resets
            if known_resets and not has_unknown_only:
                unlock_at = max(known_resets)
                if best is None or unlock_at < best[1]:
                    best = (profile_id, unlock_at)
    return best


# -------------------------------------------------------------------------
# High-level snapshot API for `quota_monitor` & waterfall
# -------------------------------------------------------------------------


def _quota_snapshot_path(
    normalized: str, profile_id: str | None = None, *, home: Path | None = None
) -> Path:
    effective_id = (
        (profile_id.strip() or "default")
        if profile_id is not None
        else active_account_profile_id(normalized, home=home)
    )
    stem = (
        normalized
        if effective_id in ("default", SIGNED_OUT_PROFILE_ID)
        else f"{normalized}--{effective_id}"
    )
    return state_root_for_home(home) / "subscription_quota" / f"{stem}.json"


def _compute_jittered_ttl_seconds(
    account: str,
    checked: float,
    *,
    base_seconds: float = CACHE_SECONDS,
    jitter_range: tuple[float, float] = _CACHE_JITTER_RANGE,
) -> float:
    unit = (
        int.from_bytes(sha256(f"{account}:{checked:.3f}".encode()).digest()[:4], "big") / 0xFFFFFFFF
    )
    return base_seconds * (jitter_range[0] + (jitter_range[1] - jitter_range[0]) * unit)


def _effective_next_probe_after(snapshot: AccountQuota) -> float:
    return (
        snapshot.next_probe_after
        if snapshot.next_probe_after > snapshot.checked
        else snapshot.checked + _compute_jittered_ttl_seconds(snapshot.account, snapshot.checked)
    )


def should_refresh_active_burn_snapshot(
    snapshot: AccountQuota | None,
    *,
    is_actively_occupied: bool,
    now: float,
    min_checked_at: float = 0.0,
    active_weighted_load: float = 0.0,
) -> bool:
    """Decide whether a quota snapshot needs a jittered refresh (#47 active-burn guard)."""
    if snapshot is None:
        return True
    if min_checked_at > 0.0:
        return snapshot.checked < min_checked_at
    if any(
        r.resets_at is not None and snapshot.checked < r.resets_at <= now for r in snapshot.readings
    ):
        return True
    if active_weighted_load >= HEAVY_ACTIVE_BURN_SEAT_THRESHOLD:
        heavy_ttl = _compute_jittered_ttl_seconds(
            snapshot.account,
            snapshot.checked,
            base_seconds=HEAVY_ACTIVE_BURN_REFRESH_SECONDS,
            jitter_range=_HEAVY_ACTIVE_BURN_JITTER_RANGE,
        )
        return (now - snapshot.checked) >= heavy_ttl
    if now < _effective_next_probe_after(snapshot):
        return False
    if is_actively_occupied or active_weighted_load > 0.0:
        ttl = _compute_jittered_ttl_seconds(
            snapshot.account,
            snapshot.checked,
            base_seconds=_ACTIVE_BURN_REFRESH_SECONDS,
            jitter_range=_ACTIVE_BURN_REFRESH_JITTER_RANGE,
        )
        return (now - snapshot.checked) >= ttl
    return False


def should_probe_profile_quota(
    harness_key: str,
    profile: SavedAccountProfile,
    *,
    active_profile_ids: Collection[str],
    now: float,
    min_checked_at: float = 0.0,
    active_profile_loads: Mapping[str, float] | None = None,
    home: Path | None = None,
) -> bool:
    """Public high-level helper for `quota_monitor.py`: decide whether `profile` needs a live probe."""
    normalized = normalize_budget_harness_key(harness_key)
    raw_snap = _read_raw_cached_account_quota(
        normalized,
        profile_id=profile.profile_id,
        expected_key=profile.quota_account_key or None,
        home=home,
    )
    weighted_load = (
        float(active_profile_loads.get(profile.profile_id, 0.0))
        if active_profile_loads is not None
        else 0.0
    )
    return should_refresh_active_burn_snapshot(
        raw_snap,
        is_actively_occupied=(profile.profile_id in active_profile_ids or weighted_load > 0.0),
        now=now,
        min_checked_at=min_checked_at,
        active_weighted_load=weighted_load,
    )


def read_fresh_quota_snapshot(
    harness_key: str,
    *,
    profile_id: str | None = None,
    expected_key: str,
    requested_at: float = 0.0,
    home: Path | None = None,
) -> AccountQuota | None:
    """Public high-level helper for `quota_monitor.py`: return fresh reconciled & overlaid snapshot."""
    normalized = normalize_budget_harness_key(harness_key)
    snap = _read_raw_cached_account_quota(
        normalized, profile_id=profile_id, expected_key=expected_key, home=home
    )
    now = time.time()
    if (
        snap is None
        or not (requested_at <= snap.checked <= now)
        or now >= _effective_next_probe_after(snap)
        or any(r.resets_at is not None and r.resets_at <= now for r in snap.readings)
    ):
        return None
    _reconcile_quota_state_from_readings(normalized, profile_id, snap, home=home)
    return _overlay_recorded_exhaustion(normalized, profile_id, snap, home=home, now=now)


def persist_quota_snapshot(
    harness_key: str,
    *,
    profile_id: str | None = None,
    account_id_key: str,
    readings: Sequence[QuotaReading],
    checked_at: float | None = None,
    home: Path | None = None,
) -> AccountQuota:
    """Public high-level helper for `quota_monitor.py`: write, reconcile, and overlay one snapshot."""
    normalized = normalize_budget_harness_key(harness_key)
    now = time.time() if checked_at is None else checked_at
    valid = [row for row in readings if row.resets_at is None or row.resets_at > now]
    result = AccountQuota(
        account=account_id_key,
        checked=now,
        readings=valid,
        next_probe_after=now + _compute_jittered_ttl_seconds(account_id_key, now),
    )
    path = _quota_snapshot_path(normalized, profile_id, home=home)
    write_private_text(path, result.model_dump_json())
    invalidate_stat_cached_json(path)
    _reconcile_quota_state_from_readings(normalized, profile_id, result, home=home)
    return _overlay_recorded_exhaustion(normalized, profile_id, result, home=home, now=now)


def depleted_quota_reset_timestamp(
    quota: AccountQuota | None, *, model: str | None, now: float, harness: str | None = None
) -> float | None:
    """Public high-level helper for `quota_monitor.py`: latest reset epoch among depleted matching buckets."""
    if quota is None:
        return None
    matched = [
        r.resets_at
        for r in quota.readings
        if r.unit == "%"
        and r.remaining <= _DEPLETED_PCT
        and r.resets_at is not None
        and r.resets_at > now
        and quota_pool_matches_model(r.pool, model, harness=harness)
    ]
    return float(max(matched)) if matched else None


def _read_raw_cached_account_quota(
    normalized: str,
    *,
    profile_id: str | None = None,
    expected_key: str | None = None,
    home: Path | None = None,
) -> AccountQuota | None:
    key = (
        expected_key
        if expected_key is not None
        else _quota_login_key(normalized, profile_id, home=home)
    )
    if not key or not isinstance(
        raw := read_stat_cached_json(_quota_snapshot_path(normalized, profile_id, home=home)),
        Mapping,
    ):
        return None
    with suppress(ValueError):
        snap = AccountQuota.model_validate(raw)
        return snap if snap.account == key else None
    return None


def _overlay_recorded_exhaustion(
    normalized: str,
    profile_id: str | None,
    snapshot: AccountQuota,
    *,
    home: Path | None = None,
    now: float,
) -> AccountQuota:
    effective_id = resolve_effective_profile_id(normalized, profile_id, home)
    if not snapshot.readings or effective_id == SIGNED_OUT_PROFILE_ID:
        return snapshot
    exhausted = profile_exhausted_models(normalized, effective_id, now=now, home=home)
    if not exhausted:
        return snapshot
    wildcard_resets = [r for k, r in exhausted if k == "*"]
    probes = _BUCKET_PROBES.get(normalized, ())

    def _is_active_depleted(row: QuotaReading) -> bool:
        return row.remaining <= _DEPLETED_PCT and (row.resets_at is None or row.resets_at > now)

    def _is_long_bucket(row: QuotaReading) -> bool:
        if row.minutes is not None:
            return row.minutes >= 1440 or (
                row.resets_at is not None and (row.resets_at - now) > 86400.0
            )
        return row.resets_at is None or (row.resets_at - now) > 86400.0

    # First pass: classify each reading's match against ledger exhaustions and its model-scope key.
    evaluations: list[tuple[QuotaReading, bool, list[int], frozenset[str]]] = []
    for row in snapshot.readings:
        resets: list[int] = []
        matched = False
        scope_keys: frozenset[str] = frozenset()
        if row.unit == "%":
            governed = [
                rep for rep in probes if quota_pool_matches_model(row.pool, rep, harness=normalized)
            ]
            if governed:
                scope_keys = frozenset(governed)
            else:
                non_generic = _word_tokens(row.pool) - _GENERIC_POOL_TOKENS
                scope_keys = frozenset(non_generic) or frozenset({row.pool.lower()})
        else:
            governed = []

        if wildcard_resets:
            matched, resets = True, [int(t) for t in wildcard_resets if t is not None and t > now]
        elif row.unit != "%":
            if hits := [r for k, r in exhausted if currency_pool_matches_model(row.pool, k)]:
                matched, resets = True, [int(t) for t in hits if t is not None and t > now]
        elif governed:
            per_probe = [
                [
                    r
                    for k, r in exhausted
                    if harness_model_matches_quota_key(
                        normalized, rep, k, profile_id=effective_id, home=home
                    )
                ]
                for rep in governed
            ]
            if all(per_probe):
                matched = True
                unlocks = [
                    max(int(t) for t in matches if t is not None and t > now)
                    for matches in per_probe
                    if any(t is not None and t > now for t in matches)
                ]
                resets = [min(unlocks)] if unlocks else []
        elif _word_tokens(row.pool) - _GENERIC_POOL_TOKENS and (
            hits := [
                r for k, r in exhausted if quota_pool_matches_model(row.pool, k, harness=normalized)
            ]
        ):
            matched, resets = True, [int(t) for t in hits if t is not None and t > now]
        evaluations.append((row, matched, resets, scope_keys))

    updated: list[QuotaReading] = []
    changed = False
    for row, matched, resets, scope_keys in evaluations:
        if not matched:
            updated.append(row)
            continue
        if row.unit != "%":
            override_reset = max(
                [*([row.resets_at] if row.resets_at and row.resets_at > now else []), *resets],
                default=row.resets_at,
            )
            if row.remaining > 0.0 or override_reset != row.resets_at:
                updated.append(
                    row.model_copy(update={"remaining": 0.0, "resets_at": override_reset})
                )
                changed = True
            else:
                updated.append(row)
            continue

        if _is_active_depleted(row):
            override_reset = max(
                [*([row.resets_at] if row.resets_at and row.resets_at > now else []), *resets],
                default=row.resets_at,
            )
        else:
            overlapping = [
                other_row
                for other_row, other_matched, _, other_scope in evaluations
                if other_matched and other_row.unit == "%" and bool(scope_keys & other_scope)
            ]
            # Never zero out a healthy bucket when an overlapping bucket is already depleted.
            if any(_is_active_depleted(other) for other in overlapping):
                updated.append(row)
                continue
            if _is_long_bucket(row):
                # Prefer overlaying an overlapping short bucket; never fabricate a multi-day reset
                # from a healthy weekly bucket.
                if any(not _is_long_bucket(other) for other in overlapping):
                    updated.append(row)
                    continue
                override_reset = max(resets) if resets else None
            else:
                override_reset = max(
                    [*([row.resets_at] if row.resets_at and row.resets_at > now else []), *resets],
                    default=row.resets_at,
                )

        if row.remaining > 0.0 or override_reset != row.resets_at:
            updated.append(row.model_copy(update={"remaining": 0.0, "resets_at": override_reset}))
            changed = True
        else:
            updated.append(row)
    return snapshot.model_copy(update={"readings": updated}) if changed else snapshot


def peek_cached_account_quota(
    harness: str,
    *,
    profile_id: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> AccountQuota | None:
    normalized, base_now = (
        normalize_budget_harness_key(harness),
        time.time() if now is None else now,
    )
    snap = _read_raw_cached_account_quota(normalized, profile_id=profile_id, home=home)
    if snap is None or not (0.0 < snap.checked <= base_now + 5.0):
        return None
    overlaid = _overlay_recorded_exhaustion(normalized, profile_id, snap, home=home, now=base_now)
    valid = [r for r in overlaid.readings if r.resets_at is None or r.resets_at > base_now]
    if valid:
        return (
            overlaid
            if len(valid) == len(overlaid.readings)
            else overlaid.model_copy(update={"readings": valid})
        )
    return (
        overlaid
        if (not overlaid.readings and base_now < _effective_next_probe_after(overlaid))
        else None
    )


def has_depleted_model_bucket(
    harness_key: str,
    profile: SavedAccountProfile | None,
    *,
    target_models: Sequence[str | None] = (None,),
    quota_override: AccountQuota | None = None,
    home: Path | None = None,
    now: float | None = None,
    future_resets_out: list[float] | None = None,
) -> bool:
    normalized, base_now = (
        normalize_budget_harness_key(harness_key),
        time.time() if now is None else now,
    )
    profile_id = profile.profile_id if profile else None
    profile_dir = profile.config_directory if profile else None
    is_default = (profile.profile_id == "default") if profile else None
    effective_models = tuple(
        resolve_effective_harness_model(
            normalized,
            m,
            profile_id=profile_id,
            profile_dir=profile_dir,
            is_default_profile=is_default,
            home=home,
        )
        for m in target_models
    )
    depleted = False
    if profile is not None:
        combined = dict(profile.exhausted_models)
        for key, reset_at in profile_exhausted_models(
            normalized, profile.profile_id, now=base_now, home=home
        ):
            prev = combined.get(key)
            if key not in combined or (reset_at is not None and (prev is None or reset_at > prev)):
                combined[key] = reset_at
        for key, reset_at in combined.items():
            if (reset_at is None or reset_at > base_now) and any(
                harness_model_matches_quota_key(
                    normalized,
                    em,
                    key,
                    profile_id=profile.profile_id,
                    profile_dir=profile_dir,
                    is_default_profile=is_default,
                    home=home,
                )
                for em in effective_models
            ):
                depleted = True
                if future_resets_out is not None and reset_at is not None and reset_at > base_now:
                    future_resets_out.append(reset_at)
    cached = (
        quota_override
        if quota_override is not None
        else (
            peek_cached_account_quota(
                normalized, profile_id=profile.profile_id, home=home, now=base_now
            )
            if profile
            else None
        )
    )
    if cached is not None:
        for row in cached.readings:
            if row.resets_at is not None and row.resets_at <= base_now:
                continue
            matched = (
                any(
                    quota_pool_matches_model(row.pool, m, harness=normalized)
                    for m in effective_models
                )
                if row.unit == "%"
                else any(
                    currency_pool_matches_model(row.pool, m, profile_dir=profile_dir)
                    for m in effective_models
                )
            )
            if matched and (
                (row.unit == "%" and row.remaining <= _DEPLETED_PCT)
                or (row.unit != "%" and row.remaining <= 0.0)
            ):
                depleted = True
                if (
                    future_resets_out is not None
                    and row.resets_at is not None
                    and row.resets_at > base_now
                ):
                    future_resets_out.append(float(row.resets_at))
    return depleted


def is_profile_quota_healthy(
    harness_key: str,
    profile: SavedAccountProfile,
    *,
    model: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> bool:
    return (
        evaluate_profile_runway_slack(
            harness_key,
            profile,
            model=model,
            home=home,
            now=now,
        )
        is not None
    )


def evaluate_profile_runway_slack(
    harness_key: str,
    profile: SavedAccountProfile,
    *,
    model: str | None = None,
    active_seat_count: float = 0.0,
    home: Path | None = None,
    now: float | None = None,
) -> ProfileRunwayAssessment | None:
    """Evaluate health and waterfall deadline `min(weekly_reset, membership_expires_at)` for `profile`."""
    normalized, base_now, is_default = (
        normalize_budget_harness_key(harness_key),
        time.time() if now is None else now,
        profile.profile_id == "default",
    )
    effective_model = resolve_effective_harness_model(
        normalized,
        model,
        profile_id=profile.profile_id,
        profile_dir=profile.config_directory,
        is_default_profile=is_default,
        home=home,
    )
    if is_profile_model_incompatible(
        normalized, profile.profile_id, effective_model, home=home, now=base_now
    ):
        return None
    if profile.membership_expires_at is not None and profile.membership_expires_at <= base_now:
        return None
    if any(
        (reset_at is None or reset_at > base_now)
        and harness_model_matches_quota_key(
            normalized,
            effective_model,
            k,
            profile_id=profile.profile_id,
            profile_dir=profile.config_directory,
            is_default_profile=is_default,
            home=home,
        )
        for k, reset_at in profile.exhausted_models
    ) or is_profile_model_exhausted(
        normalized, profile.profile_id, effective_model, now=base_now, home=home
    ):
        return None
    if (
        profile_burst_cooldown_until(
            normalized,
            profile.profile_id,
            model=effective_model,
            home=home,
            now=base_now,
        )
        is not None
    ):
        return None
    if (pi_tier := pi_profile_model_tier(profile, model) if normalized == "pi" else 0) is None:
        return None

    raw_snap = _read_raw_cached_account_quota(
        normalized,
        profile_id=profile.profile_id,
        expected_key=profile.quota_account_key or None,
        home=home,
    )
    checked_at = (
        raw_snap.checked
        if (raw_snap is not None and 0.0 < raw_snap.checked <= base_now + 5.0)
        else None
    )
    overlaid = (
        _overlay_recorded_exhaustion(
            normalized, profile.profile_id, raw_snap, home=home, now=base_now
        )
        if (raw_snap and checked_at)
        else None
    )

    active_pct: list[QuotaReading] = []
    if overlaid is not None:
        for row in overlaid.readings:
            if row.unit != "%":
                if row.remaining <= 0.0 and currency_pool_matches_model(
                    row.pool, effective_model, profile_dir=profile.config_directory
                ):
                    return None
                continue
            if not quota_pool_matches_model(row.pool, effective_model, harness=normalized):
                continue
            if row.resets_at is None or row.resets_at > base_now:
                active_pct.append(row)

    for window in active_pct:
        if window.remaining <= _DEPLETED_PCT:
            return None

    long_min = (
        adapter_for_harness(normalized).quota_characteristics.long_window_min_minutes
        if canonical_harness_or_none(normalized) is not None
        else 1440
    )
    long_windows = [w for w in active_pct if w.minutes is None or w.minutes >= long_min]
    long_reset = min(
        (w.resets_at for w in long_windows if w.resets_at and w.resets_at > base_now),
        default=None,
    )
    effective_deadline = _min_deadline(long_reset, profile.membership_expires_at)
    return ProfileRunwayAssessment(
        profile=profile,
        pi_tier=pi_tier,
        long_resets_at=long_reset,
        active_seat_count=active_seat_count,
        effective_deadline_at=effective_deadline,
    )


def _reconcile_quota_state_from_readings(
    normalized: str, profile_id: str | None, quota: AccountQuota, *, home: Path | None = None
) -> None:
    effective_id = resolve_effective_profile_id(normalized, profile_id, home)
    if not quota.readings or effective_id == SIGNED_OUT_PROFILE_ID:
        return
    target_ids = [effective_id]
    fingerprint = inspect_profile_directory(
        normalized,
        resolve_profile_config_dir(normalized, effective_id, home=home),
        is_default=(effective_id == "default"),
        home=home,
    ).fingerprint
    if fingerprint:
        target_ids.extend(
            p.profile_id
            for p in list_account_profiles(normalized, home=home)
            if p.profile_id not in target_ids and p.fingerprint == fingerprint
        )
    # Guard against eventually-consistent delayed usage probes prematurely clearing a fresh live 429.
    clear_cutoff = max(0.0, quota.checked - _LIVE_429_RECONCILE_COOLDOWN_SECONDS)
    for pid in target_ids:
        for recorded_key, _ in profile_exhausted_models(
            normalized, pid, include_auth_expired=False, now=quota.checked, home=home
        ):
            pct_rows = [
                r
                for r in quota.readings
                if r.unit == "%"
                and (
                    recorded_key == "*"
                    or quota_pool_matches_model(r.pool, recorded_key, harness=normalized)
                )
            ]
            bal_rows = [
                r
                for r in quota.readings
                if r.unit != "%"
                and recorded_key != "*"
                and currency_pool_matches_model(r.pool, recorded_key)
            ]
            if (pct_rows and all(r.remaining > _DEPLETED_PCT for r in pct_rows)) or (
                not pct_rows and bal_rows and all(r.remaining > 0.0 for r in bal_rows)
            ):
                clear_profile_quota_exhaustion(
                    normalized,
                    pid,
                    exact_key=recorded_key,
                    preserve_auth_expired=True,
                    max_exhausted_at=clear_cutoff,
                    now=quota.checked,
                    home=home,
                )


def _leases_directory(harness_key: str, *, home: Path | None = None) -> Path:
    return harness_profiles_root(harness_key, home=home) / _LEASES_DIR_NAME


def read_live_occupancy_entries(
    harness_key: str, *, home: Path | None = None, now: float | None = None
) -> dict[str, Mapping[str, object]]:
    """Scan per-process `leases/<host>--<pid>--<session_hash>.json`, unlinking dead PIDs / expired heartbeats."""
    normalized = normalize_budget_harness_key(harness_key)
    base_now = time.time() if now is None else now
    leases_dir = _leases_directory(normalized, home=home)
    if not leases_dir.is_dir():
        return {}
    current_host = socket.gethostname()
    live_entries: dict[str, Mapping[str, object]] = {}
    with suppress(OSError), os.scandir(leases_dir) as entries:
        for entry in entries:
            if not entry.name.endswith(".json") or not entry.is_file():
                continue
            lease_path = Path(entry.path)
            doc = read_stat_cached_json(lease_path)
            if doc is None:
                try:
                    raw_text = lease_path.read_text(encoding="utf-8")
                except OSError:
                    continue
                except UnicodeError:
                    raw_text = None
                if raw_text is not None:
                    with suppress(json.JSONDecodeError):
                        loaded = json.loads(raw_text)
                        if isinstance(loaded, Mapping):
                            doc = loaded
            if not isinstance(doc, Mapping):
                with suppress(OSError):
                    lease_path.unlink(missing_ok=True)
                invalidate_stat_cached_json(lease_path)
                continue
            heartbeat_at = _valid_epoch(
                doc.get("heartbeat_at") if "heartbeat_at" in doc else doc.get("updated_at"),
                after=-1.0,
            )
            raw_pid = doc.get("pid")
            entry_host = str(doc.get("host") or "").strip()
            stale = heartbeat_at is None or (base_now - heartbeat_at) > _OCCUPANCY_TTL_SECONDS
            dead_same_host = (
                isinstance(raw_pid, int)
                and not isinstance(raw_pid, bool)
                and (not entry_host or entry_host == current_host)
                and not is_pid_alive(raw_pid)
            )
            if stale or dead_same_host:
                with suppress(OSError):
                    lease_path.unlink(missing_ok=True)
                invalidate_stat_cached_json(lease_path)
                continue
            session_dir_str = str(doc.get("session_dir") or "").strip()
            seats = doc.get("seats")
            if not isinstance(seats, Mapping) or not seats:
                continue
            for seat_name, seat_data in seats.items():
                if not isinstance(seat_name, str) or not isinstance(seat_data, Mapping):
                    continue
                profile_id = str(seat_data.get("profile_id") or "").strip()
                if not profile_id:
                    continue
                raw_weight = seat_data.get("weight")
                weight = (
                    float(raw_weight)
                    if isinstance(raw_weight, int | float)
                    and not isinstance(raw_weight, bool)
                    and float(raw_weight) > 0.0
                    else 1.0
                )
                occupancy_key = f"{session_dir_str}::{seat_name}"
                live_entries[occupancy_key] = {
                    "session_dir": session_dir_str,
                    "seat": seat_name,
                    "profile_id": profile_id,
                    "weight": weight,
                    "pid": raw_pid if isinstance(raw_pid, int) else 0,
                    "heartbeat_at": heartbeat_at,
                }
    return live_entries


def active_profile_weighted_loads(
    harness_key: str, *, home: Path | None = None
) -> dict[str, float]:
    """Return `{profile_id: weighted_seat_load}` from live per-process `leases/*.json` files."""
    loads: dict[str, float] = {}
    for entry in read_live_occupancy_entries(harness_key, home=home).values():
        if not (profile_id := str(entry.get("profile_id") or "").strip()):
            continue
        raw_weight = entry.get("weight")
        weight = (
            float(raw_weight)
            if isinstance(raw_weight, int | float)
            and not isinstance(raw_weight, bool)
            and float(raw_weight) > 0.0
            else 1.0
        )
        loads[profile_id] = loads.get(profile_id, 0.0) + weight
    return loads


def _min_deadline(first: int | float | None, second: float | None) -> float | None:
    candidates = [float(val) for val in (first, second) if val is not None and val > 0]
    return min(candidates) if candidates else None


def _quota_login_key(normalized: str, profile_id: str | None, *, home: Path | None) -> str:
    if normalized != "pi":
        return account_key(normalized, profile_id=profile_id, home=home)
    from forersi.agent_runtimes.pi.quota import pi_balance_keys

    keys = pi_balance_keys(profile_id=profile_id, home=home)
    return sha256(json.dumps(keys, sort_keys=True).encode()).hexdigest() if keys else ""
