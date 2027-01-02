# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Quota ledger, waterfall deadline drain, control weights, and fault classification."""

from __future__ import annotations

import json
import math
import re
import time
from collections.abc import Collection, Iterable, Mapping, Sequence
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
    account_key,
    adapt_pi_google_model_provider,
    configured_pi_providers,
    current_default_profile_identity,
    default_harness_config_dir,
    inspect_profile_directory,
    is_promoted_profile_dir,
    isolated_profiles_directory,
    list_account_profiles,
    load_active_exhaustion_rows,
    pi_profile_model_tier,
    profile_credential_mtime_ns,
    read_profile_exhausted_tuples,
    read_stat_cached_json,
    resolve_effective_profile_id,
    resolve_profile_config_dir,
)
from .state_store import (
    account_state_db_path,
    fetch_all,
    fetch_one,
    get_live_occupancy_loads,
    get_quota_snapshot,
    immediate_account_tx,
    load_burst_cooldown_rows,
    load_model_incompatibility_rows,
    upsert_quota_snapshot,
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

normalize_quota_model_key = normalize_model_token
profile_exhausted_models = read_profile_exhausted_tuples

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

_CONTROL_SEAT_LOAD_WEIGHT = 0.25
_WORKER_SEAT_LOAD_WEIGHT = 1.0
_CONTROL_ROLES = frozenset(
    {"coordinator", "lead", "watchdog", "auditor", "supervisor", "knowledge", "checker"}
)
_CONTROL_GROUPS = frozenset(
    {"global", "watchdogs", "auditors", "supervisors", "knowledge", "checkers"}
)

_URL_STRIP_RE = re.compile(r"https?://\S+", re.IGNORECASE)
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
    "pst": -480,
    "pdt": -420,
    "mst": -420,
    "mdt": -360,
    "cst": -360,
    "cdt": -300,
    "est": -300,
    "edt": -240,
    "cet": 60,
    "cest": 120,
    "bst": 60,
    "ist": 330,
    "jst": 540,
    "kst": 540,
    "sgt": 480,
    "hkt": 480,
    "aest": 600,
    "aedt": 660,
    "nzst": 720,
    "nzdt": 780,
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
    unit: seconds
    for seconds, units in (
        (0.001, ("ms", "millisec", "millisecs", "millisecond", "milliseconds")),
        (1.0, ("s", "sec", "secs", "second", "seconds")),
        (60.0, ("m", "min", "mins", "minute", "minutes")),
        (3600.0, ("h", "hr", "hrs", "hour", "hours")),
        (86400.0, ("d", "day", "days")),
        (604800.0, ("w", "wk", "wks", "week", "weeks")),
        (2592000.0, ("mo", "month", "months")),
    )
    for unit in units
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
    profile: SavedAccountProfile
    pi_tier: int
    long_resets_at: int | None
    active_seat_count: float
    effective_deadline_at: float | None = None
    burst_cooldown_until: float | None = None


def seat_load_weight(workgroup_name: str, agent_name: str) -> float:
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
    return bool(detail and _HARD_QUOTA_RE.search(_URL_STRIP_RE.sub(" ", detail)))


def is_burst_rate_limit_fault(detail: str) -> bool:
    if not detail:
        return False
    scrubbed = _URL_STRIP_RE.sub(" ", detail)
    return bool(BURST_RATE_LIMIT_RE.search(scrubbed)) and not bool(_HARD_QUOTA_RE.search(scrubbed))


def _match_eta_seconds(match: re.Match[str]) -> float | None:
    if unit_text := (match.group(1) or match.group(2) or match.group(4)):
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
        if (factor := _ETA_UNIT_SECONDS.get(unit.strip().lower())) is None:
            return None
        total += float(amount) * factor
    return max(1.0, float(math.ceil(total))) if (math.isfinite(total) and total >= 0.0) else None


def _resolve_clock_timezone(raw_tz: str | None) -> tzinfo | None:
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
        hours, mins = int(offset_match.group(2)), int(offset_match.group(3) or "0")
        return (
            timezone(timedelta(minutes=sign * (hours * 60 + mins)))
            if (0 <= hours <= 14 and 0 <= mins < 60)
            else None
        )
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
                _resolve_clock_timezone(tz_str) if tz_str else None
            ) or datetime.now().astimezone().tzinfo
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
    cleaned = normalize_model_token(model)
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
            return normalize_model_token(adapted)
        return cleaned
    if canonical_harness_or_none(normalized) is None:
        return normalized
    adapter = adapter_for_harness(normalized)
    default_dir = default_harness_config_dir(normalized, home=home)
    if config_dir is None or normalized == "codex":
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
            return normalize_model_token(
                adapt_pi_google_model_provider(raw_default, config_dir=config_dir, home=home)
                or raw_default
            )
        if raw_default in ("google-ai-ultra/*", "google/*"):
            def_prov = raw_default[:-2]
            alternate = "google" if def_prov == "google-ai-ultra" else "google-ai-ultra"
            if def_prov not in providers and alternate in providers:
                return f"{alternate}/*"
        return raw_default
    return adapter.default_model(
        config_dir, default_dir=default_dir, is_default=is_default, settings=settings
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
    configured = normalize_model_token(model)
    live = normalize_model_token(runtime_model) if runtime_model else ""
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
    reason_lower = reason.lower()
    if normalized == "antigravity":
        if effective == _WILD_MODEL_KEY:
            if any(w in reason_lower for w in ("claude", "anthropic", "openai")) or (
                word_tokens(reason) & {"3p", "gpt", "o3", "o4"}
            ):
                return _AGY_3P_POOL_KEY
            return _AGY_GEMINI_POOL_KEY
        if is_agy_third_party(effective):
            return _AGY_3P_POOL_KEY
        return (
            _AGY_GEMINI_POOL_KEY if ("gemini" in effective or "gemma" in effective) else effective
        )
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
        if normalized == "pi" and resolved.startswith("google-ai-ultra/"):
            return _GOOGLE_AI_ULTRA_POOL_KEY
        return resolved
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
    tokens = word_tokens(effective)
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
        return is_gemini and not is_agy_third_party(model_key)
    if pool_key == _AGY_3P_POOL_KEY:
        return is_agy_third_party(model_key)
    if pool_key == _CODEX_SPARK_POOL_KEY:
        return is_codex_spark(model_key)
    if pool_key == _CODEX_STANDARD_POOL_KEY:
        return not is_codex_spark(model_key)
    if pool_key == _CLAUDE_DEFAULT_POOL_KEY:
        return "claude" in model_key or bool(word_tokens(model_key) & {"opus", "sonnet", "haiku"})
    if pool_key in ("claude-opus/*", "claude-sonnet/*", "claude-haiku/*"):
        return pool_key.removeprefix("claude-").removesuffix("/*") in word_tokens(model_key)
    if pool_key == _PI_DEFAULT_POOL_KEY:
        return model_key == _WILD_MODEL_KEY
    return model_key.startswith(pool_key[:-1]) or (
        pool_key == _GOOGLE_AI_ULTRA_POOL_KEY
        and "/" not in model_key
        and model_key in _GOOGLE_AI_ULTRA_MODELS
    )


def models_match_quota_key(configured_model: str | None, recorded_key: str) -> bool:
    recorded, configured = (
        normalize_model_token(recorded_key),
        normalize_model_token(configured_model),
    )
    if recorded == _WILD_MODEL_KEY or configured == recorded:
        return True
    if configured == _WILD_MODEL_KEY:
        return not (
            recorded in (_AGY_3P_POOL_KEY, _CODEX_SPARK_POOL_KEY)
            or is_codex_spark(recorded)
            or (
                recorded.startswith("claude-")
                and recorded != _CLAUDE_DEFAULT_POOL_KEY
                and recorded.endswith("/*")
            )
        )
    if _pool_key_matches(recorded, configured) or _pool_key_matches(configured, recorded):
        return True
    if (
        cfg_pair := _google_provider_and_slug(configured)
    ) and cfg_pair == _google_provider_and_slug(recorded):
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
        normalize_model_token(recorded_key),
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
        and cfg_pair == _google_provider_and_slug(recorded)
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
    model_tokens, pool_tokens = word_tokens(model_clean), word_tokens(pool_lower)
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
        if norm_harness == "antigravity" or not (extra := pool_tokens - _GENERIC_POOL_TOKENS):
            return True
        if "flash" in extra:
            return bool(model_tokens & GEMINI_FLASH_TIER_TOKENS)
        if "pro" in extra:
            return not bool(model_tokens & GEMINI_FLASH_TIER_TOKENS)
        return bool(extra & model_tokens)
    if pool_lower == "3p" or pool_lower.startswith(("3p-", "3p_", "claude-", "claude_")):
        if model_tokens & {"gemini", "gemma"}:
            return False
        extra = pool_tokens - {"3p", "claude", "code", "weekly", "5h", "daily", "session", "all"}
        return model_clean == _AGY_3P_POOL_KEY or not extra or bool(extra & model_tokens)
    if extra := (pool_tokens - _GENERIC_POOL_TOKENS):
        return bool(extra & model_tokens)
    pool_compact = "".join(re.findall(r"[a-z0-9]+", pool_lower))
    model_compact = "".join(re.findall(r"[a-z0-9]+", model_clean))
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
# Exhaustion & burst-cooldown ledgers (`account_state.db`)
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
    _ = harness_key
    if not model or not model.strip():
        return ""
    cleaned = model.strip()
    if cleaned == _WILD_MODEL_KEY:
        return ""
    slug = normalize_model_slug(cleaned)
    if slug:
        return slug
    token = normalize_model_token(cleaned)
    return "" if token == _WILD_MODEL_KEY else token


def _same_fingerprint_profile_ids(
    normalized: str,
    profile_id: str,
    *,
    home: Path | None,
    candidate_ids: Iterable[str] | None = None,
) -> list[str]:
    """Return `[profile_id, ...]` including any promoted sibling sharing the same credential fingerprint."""
    targets = [profile_id]
    if normalized not in ISOLATED_PROFILE_HARNESSES:
        return targets
    fingerprint = inspect_profile_directory(
        normalized,
        resolve_profile_config_dir(normalized, profile_id, home=home),
        is_default=(profile_id == "default"),
        home=home,
    ).fingerprint
    if not fingerprint:
        return targets
    if candidate_ids is None:
        targets.extend(
            p.profile_id
            for p in list_account_profiles(normalized, home=home)
            if p.profile_id not in targets and p.fingerprint == fingerprint
        )
        return targets
    for other_id in candidate_ids:
        if other_id in targets:
            continue
        other_dir = (
            default_harness_config_dir(normalized, home=home)
            if other_id == "default"
            else isolated_profiles_directory(normalized, home=home) / other_id
        )
        if other_id != "default" and not is_promoted_profile_dir(other_dir):
            continue
        if (
            inspect_profile_directory(
                normalized, other_dir, is_default=(other_id == "default"), home=home
            ).fingerprint
            == fingerprint
        ):
            targets.append(other_id)
    return targets


def _resolve_for_profile(
    normalized: str, model: str | None, profile: SavedAccountProfile | None, home: Path | None
) -> str:
    return resolve_effective_harness_model(
        normalized,
        model,
        profile_id=profile.profile_id if profile else None,
        profile_dir=profile.config_directory if profile else None,
        is_default_profile=(profile.profile_id == "default") if profile else None,
        home=home,
    )


def _matches_for_profile(
    normalized: str,
    model: str | None,
    key: str,
    profile: SavedAccountProfile | None,
    home: Path | None,
) -> bool:
    return harness_model_matches_quota_key(
        normalized,
        model,
        key,
        profile_id=profile.profile_id if profile else None,
        profile_dir=profile.config_directory if profile else None,
        is_default_profile=(profile.profile_id == "default") if profile else None,
        home=home,
    )


def _iter_matching_readings(
    quota: AccountQuota | None,
    normalized: str,
    effective_models: Sequence[str],
    *,
    profile_dir: Path | None,
    now: float,
) -> list[QuotaReading]:
    if quota is None:
        return []
    matched: list[QuotaReading] = []
    for row in quota.readings:
        if row.resets_at is not None and row.resets_at <= now:
            continue
        if (
            any(quota_pool_matches_model(row.pool, m, harness=normalized) for m in effective_models)
            if row.unit == "%"
            else any(
                currency_pool_matches_model(row.pool, m, profile_dir=profile_dir)
                for m in effective_models
            )
        ):
            matched.append(row)
    return matched


def _is_reading_depleted(row: QuotaReading) -> bool:
    return row.remaining <= (_DEPLETED_PCT if row.unit == "%" else 0.0)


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
    """Record a short burst-429 cooldown in `account_state.db` without marking hard exhaustion."""
    normalized, clean_id = (
        normalize_budget_harness_key(harness_key),
        profile_id.strip() or "default",
    )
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
    cooldown_until = base_now + min(
        _BURST_COOLDOWN_MAX_SECONDS, max(_BURST_COOLDOWN_MIN_SECONDS, raw_duration)
    )
    model_key = resolve_quota_exhaustion_key(
        normalized, model, reason=reason, profile_id=clean_id, home=home
    )
    with immediate_account_tx(home=home) as conn:
        conn.execute(
            "DELETE FROM burst_cooldowns WHERE harness = ? AND cooldown_until <= ?",
            (normalized, base_now),
        )
        row = fetch_one(
            conn,
            "SELECT cooldown_until FROM burst_cooldowns WHERE harness = ? AND profile_id = ? AND model_key = ?",
            (normalized, clean_id, model_key),
        )
        effective_until = max(
            cooldown_until, (_valid_epoch(row["cooldown_until"]) if row else None) or 0.0
        )
        conn.execute(
            "INSERT INTO burst_cooldowns (harness, profile_id, model_key, recorded_at, cooldown_until, reason) "
            "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(harness, profile_id, model_key) DO UPDATE SET "
            "recorded_at = excluded.recorded_at, cooldown_until = excluded.cooldown_until, reason = excluded.reason",
            (normalized, clean_id, model_key, base_now, effective_until, reason.strip()[:300]),
        )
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
    normalized, clean_id = (
        normalize_budget_harness_key(harness_key),
        profile_id.strip() or "default",
    )
    base_now = time.time() if now is None else now
    if not account_state_db_path(home).is_file():
        return
    with immediate_account_tx(home=home) as conn:
        conn.execute(
            "DELETE FROM burst_cooldowns WHERE harness = ? AND cooldown_until <= ?",
            (normalized, base_now),
        )
        for row in fetch_all(
            conn,
            "SELECT model_key, recorded_at FROM burst_cooldowns WHERE harness = ? AND profile_id = ?",
            (normalized, clean_id),
        ):
            key, rec_at = str(row["model_key"]), _valid_epoch(row["recorded_at"])
            if max_recorded_at is not None and rec_at is not None and rec_at > max_recorded_at:
                continue
            if model is not None and not harness_model_matches_quota_key(
                normalized, model, key, profile_id=clean_id, home=home
            ):
                continue
            conn.execute(
                "DELETE FROM burst_cooldowns WHERE harness = ? AND profile_id = ? AND model_key = ?",
                (normalized, clean_id, key),
            )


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
    """Mark `(profile_id, canonical_model_slug)` incompatible in `account_state.db` for `ttl_seconds`."""
    normalized = normalize_budget_harness_key(harness_key)
    clean_id = profile_id.strip() or "default"
    slug = _canonical_incompatible_model_slug(normalized, model)
    if not slug:
        return None
    base_now = time.time() if now is None else now
    expires_at = base_now + max(60.0, float(ttl_seconds))
    cred_mtime = profile_credential_mtime_ns(normalized, clean_id, home=home)
    with immediate_account_tx(home=home) as conn:
        conn.execute(
            "DELETE FROM model_incompatibilities WHERE harness = ? AND expires_at <= ?",
            (normalized, base_now),
        )
        conn.execute(
            "INSERT INTO model_incompatibilities "
            "(harness, profile_id, model_key, recorded_at, expires_at, reason, cred_mtime_ns) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(harness, profile_id, model_key) DO UPDATE SET "
            "recorded_at = excluded.recorded_at, expires_at = excluded.expires_at, "
            "reason = excluded.reason, cred_mtime_ns = excluded.cred_mtime_ns",
            (normalized, clean_id, slug, base_now, expires_at, reason.strip()[:400], cred_mtime),
        )
    return expires_at


def clear_profile_model_incompatible(
    harness_key: str,
    profile_id: str,
    *,
    model: str | None = None,
    home: Path | None = None,
    now: float | None = None,
) -> None:
    """Clear `model_incompatibilities` row(s) for `(profile_id, model)` or all models if `model=None`."""
    normalized = normalize_budget_harness_key(harness_key)
    clean_id = profile_id.strip() or "default"
    base_now = time.time() if now is None else now
    if not account_state_db_path(home).is_file():
        return
    target_slug = (
        _canonical_incompatible_model_slug(normalized, model) if model is not None else None
    )
    with immediate_account_tx(home=home) as conn:
        conn.execute(
            "DELETE FROM model_incompatibilities WHERE harness = ? AND expires_at <= ?",
            (normalized, base_now),
        )
        if target_slug is None:
            conn.execute(
                "DELETE FROM model_incompatibilities WHERE harness = ? AND profile_id = ?",
                (normalized, clean_id),
            )
        else:
            conn.execute(
                "DELETE FROM model_incompatibilities WHERE harness = ? AND profile_id = ? AND model_key = ?",
                (normalized, clean_id, target_slug),
            )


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
    rows = load_model_incompatibility_rows(
        normalized, profile_id=clean_id, after=base_now, home=home
    )
    if not rows:
        return ()
    live_mtime: int | None = None
    active: list[tuple[str, float]] = []
    for row in sorted(rows, key=lambda r: str(r.get("model_key") or "")):
        slug = str(row.get("model_key") or "")
        expires_at = _valid_epoch(row.get("expires_at"), after=base_now)
        if not slug or expires_at is None:
            continue
        rec_mtime = row.get("cred_mtime_ns")
        if isinstance(rec_mtime, int) and not isinstance(rec_mtime, bool) and rec_mtime > 0:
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
    """Reconcile per-model incompatibility against a fresh non-empty probe model list (`rc == 0` only)."""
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
    missing_targets = [slug for slug in target_slugs if slug not in supported_slugs]
    with immediate_account_tx(home=home) as conn:
        conn.execute(
            "DELETE FROM model_incompatibilities WHERE harness = ? AND expires_at <= ?",
            (normalized, base_now),
        )
        for row in fetch_all(
            conn,
            "SELECT model_key FROM model_incompatibilities WHERE harness = ? AND profile_id = ?",
            (normalized, clean_id),
        ):
            slug = str(row["model_key"])
            if slug in supported_slugs:
                conn.execute(
                    "DELETE FROM model_incompatibilities WHERE harness = ? AND profile_id = ? AND model_key = ?",
                    (normalized, clean_id, slug),
                )
        if missing_targets:
            cred_mtime = profile_credential_mtime_ns(normalized, clean_id, home=home)
            expires_at = base_now + MODEL_INCOMPATIBLE_TTL_SECONDS
            for slug in missing_targets:
                conn.execute(
                    "INSERT INTO model_incompatibilities "
                    "(harness, profile_id, model_key, recorded_at, expires_at, reason, cred_mtime_ns) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(harness, profile_id, model_key) DO UPDATE SET "
                    "recorded_at = excluded.recorded_at, expires_at = excluded.expires_at, "
                    "reason = excluded.reason, cred_mtime_ns = excluded.cred_mtime_ns",
                    (
                        normalized,
                        clean_id,
                        slug,
                        base_now,
                        expires_at,
                        f"Model '{slug}' absent from fresh {normalized} probe catalog.",
                        cred_mtime,
                    ),
                )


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
    normalized, clean_id = (
        normalize_budget_harness_key(harness_key),
        profile_id.strip() or "default",
    )
    base_now = time.time() if now is None else now
    latest: float | None = None
    for row in load_burst_cooldown_rows(normalized, profile_id=clean_id, after=base_now, home=home):
        key, until = (
            str(row.get("model_key") or ""),
            _valid_epoch(row.get("cooldown_until"), after=base_now),
        )
        if (
            key
            and until is not None
            and (
                model is None
                or harness_model_matches_quota_key(
                    normalized, model, key, profile_id=clean_id, home=home
                )
            )
        ):
            latest = until if latest is None else max(latest, until)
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
    normalized, clean_id = (
        normalize_budget_harness_key(harness_key),
        profile_id.strip() or "default",
    )
    base_now = time.time() if now is None else now
    recorded_id = (
        identity.strip().lower()
        if identity is not None
        else (
            current_default_profile_identity(normalized, home=home) if clean_id == "default" else ""
        )
    )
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
    cred_mtime = (
        profile_credential_mtime_ns(normalized, clean_id, home=home) if whole_account_block else 0
    )
    extra_key = (
        normalize_model_token(model)
        if (
            not whole_account_block
            and model is not None
            and not harness_model_matches_quota_key(
                normalized, model, model_key, profile_id=clean_id, home=home
            )
        )
        else None
    )
    with immediate_account_tx(home=home) as conn:
        if clean_id == "default" and recorded_id:
            conn.execute(
                "DELETE FROM quota_exhaustions WHERE harness = ? AND profile_id = 'default' AND identity != '' AND identity != ?",
                (normalized, recorded_id),
            )
        existing = fetch_one(
            conn,
            "SELECT resets_at FROM quota_exhaustions WHERE harness = ? AND profile_id = ? AND model_key = ?",
            (normalized, clean_id, model_key),
        )
        valid_reset = (
            None
            if whole_account_block
            else (
                _valid_epoch(resets_at, after=base_now)
                or (
                    _valid_epoch(existing["resets_at"], after=base_now)
                    if existing is not None
                    else None
                )
            )
        )
        for target_key in [model_key] + (
            [extra_key] if extra_key and extra_key != model_key else []
        ):
            conn.execute(
                "INSERT INTO quota_exhaustions "
                "(harness, profile_id, model_key, exhausted_at, resets_at, reason, auth_expired, account_forbidden, cred_mtime_ns, identity) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(harness, profile_id, model_key) DO UPDATE SET "
                "exhausted_at = excluded.exhausted_at, resets_at = excluded.resets_at, reason = excluded.reason, "
                "auth_expired = excluded.auth_expired, account_forbidden = excluded.account_forbidden, "
                "cred_mtime_ns = excluded.cred_mtime_ns, identity = excluded.identity",
                (
                    normalized,
                    clean_id,
                    target_key,
                    base_now,
                    valid_reset,
                    reason.strip()[:500],
                    1 if auth_expired else 0,
                    1 if account_forbidden else 0,
                    cred_mtime,
                    recorded_id,
                ),
            )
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
    normalized = normalize_budget_harness_key(harness_key)
    clean_id = profile_id.strip() or "default"
    base_now = time.time() if now is None else now
    if not account_state_db_path(home).is_file():
        return
    existing_rows = load_active_exhaustion_rows(
        normalized, now=base_now, grace_seconds=86400.0, home=home
    )
    target_ids = _same_fingerprint_profile_ids(
        normalized, clean_id, home=home, candidate_ids={str(r["profile_id"]) for r in existing_rows}
    )
    with immediate_account_tx(home=home) as conn:
        for target_id in target_ids:
            for row in fetch_all(
                conn,
                "SELECT model_key, exhausted_at, resets_at, auth_expired, account_forbidden FROM quota_exhaustions WHERE harness = ? AND profile_id = ?",
                (normalized, target_id),
            ):
                key, raw_reset, ex_at = (
                    str(row["model_key"]),
                    row["resets_at"],
                    _valid_epoch(row["exhausted_at"]),
                )
                if preserve_auth_expired and (
                    bool(row["auth_expired"]) or bool(row["account_forbidden"])
                ):
                    continue
                if exact_key is not None and key != exact_key:
                    continue
                if only_unknown_reset and raw_reset is not None:
                    continue
                if only_expired_reset and (
                    raw_reset is None or _valid_epoch(raw_reset, after=base_now) is not None
                ):
                    continue
                if max_exhausted_at is not None and ex_at is not None and ex_at > max_exhausted_at:
                    continue
                if model is not None and not harness_model_matches_quota_key(
                    normalized, model, key, profile_id=target_id, home=home
                ):
                    continue
                conn.execute(
                    "DELETE FROM quota_exhaustions WHERE harness = ? AND profile_id = ? AND model_key = ?",
                    (normalized, target_id, key),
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
        for key, _ in read_profile_exhausted_tuples(harness_key, clean_id, now=now, home=home)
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
    """Return earliest hard-quota `(profile_id, unlock_epoch)` across `quota_exhaustions` and depleted `quota_snapshots`."""
    normalized = normalize_budget_harness_key(harness_key)
    base_now = time.time() if now is None else now
    cutoff = max_exhausted_at if max_exhausted_at is not None else base_now
    allowed = (
        {pid.strip() for pid in profile_ids if pid and pid.strip()}
        if profile_ids is not None
        else None
    )
    profiles = [
        p
        for p in list_account_profiles(normalized, home=home, now=base_now)
        if (allowed is None or p.profile_id in allowed)
        and (p.membership_expires_at is None or p.membership_expires_at > base_now)
    ]
    raw_ledger: dict[str, dict[str, dict[str, object]]] = {}
    for row in load_active_exhaustion_rows(
        normalized,
        now=cutoff,
        grace_seconds=86400.0 if max_exhausted_at is not None else 0.0,
        home=home,
    ):
        raw_ledger.setdefault(str(row["profile_id"]), {})[str(row["model_key"])] = row
    target_models = tuple(candidate_models) if candidate_models else (model,)
    snap_now = (max_exhausted_at - 3600.001) if max_exhausted_at is not None else cutoff
    best: tuple[str, float] | None = None
    for prof in profiles:
        pid = prof.profile_id
        ledger_bucket = raw_ledger.get(pid, {})
        if any(
            bool(row.get("auth_expired")) or bool(row.get("account_forbidden"))
            for row in ledger_bucket.values()
        ):
            continue
        ledger_entries: list[tuple[str, float | None]] = []
        for recorded_key, row in ledger_bucket.items():
            ex_at, reset_at = (
                _valid_epoch(row.get("exhausted_at")),
                _valid_epoch(row.get("resets_at")),
            )
            if max_exhausted_at is not None and (
                (ex_at is not None and ex_at > max_exhausted_at + 5.0)
                or (reset_at is not None and reset_at < max_exhausted_at - 3600.0)
            ):
                continue
            ledger_entries.append((recorded_key, reset_at))
        ledger_entries.extend(
            (k, r)
            for k, r in prof.exhausted_models
            if k not in ledger_bucket
            and not (
                max_exhausted_at is not None and r is not None and r < max_exhausted_at - 3600.0
            )
        )
        raw_snap = _read_raw_cached_account_quota(
            normalized, profile_id=pid, expected_key=prof.quota_account_key or None, home=home
        )
        for target_model in target_models:
            eff_model = _resolve_for_profile(normalized, target_model, prof, home)
            if is_profile_model_incompatible(normalized, pid, eff_model, home=home, now=base_now):
                continue
            ledger_hits = [
                r
                for key, r in ledger_entries
                if r is not None and _matches_for_profile(normalized, eff_model, key, prof, home)
            ]
            snap_hits = [
                float(r.resets_at)
                for r in _iter_matching_readings(
                    raw_snap,
                    normalized,
                    (eff_model,),
                    profile_dir=prof.config_directory,
                    now=snap_now,
                )
                if r.unit == "%" and r.remaining <= _DEPLETED_PCT and r.resets_at is not None
            ]
            if known_resets := ledger_hits + snap_hits:
                unlock_at = max(known_resets)
                if best is None or unlock_at < best[1]:
                    best = (pid, unlock_at)
    return best


# -------------------------------------------------------------------------
# High-level snapshot API for `quota_monitor` & waterfall
# -------------------------------------------------------------------------


def _effective_snapshot_profile_id(
    normalized: str, profile_id: str | None = None, *, home: Path | None = None
) -> str:
    effective_id = resolve_effective_profile_id(normalized, profile_id, home)
    return "default" if effective_id in ("default", SIGNED_OUT_PROFILE_ID) else effective_id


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
    if snapshot is None:
        return True
    if min_checked_at > 0.0:
        return snapshot.checked < min_checked_at
    if any(
        r.resets_at is not None and snapshot.checked < r.resets_at <= now for r in snapshot.readings
    ):
        return True
    if active_weighted_load >= HEAVY_ACTIVE_BURN_SEAT_THRESHOLD:
        ttl = _compute_jittered_ttl_seconds(
            snapshot.account,
            snapshot.checked,
            base_seconds=HEAVY_ACTIVE_BURN_REFRESH_SECONDS,
            jitter_range=_HEAVY_ACTIVE_BURN_JITTER_RANGE,
        )
        return (now - snapshot.checked) >= ttl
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
    normalized = normalize_budget_harness_key(harness_key)
    raw_snap = _read_raw_cached_account_quota(
        normalized,
        profile_id=profile.profile_id,
        expected_key=profile.quota_account_key or None,
        home=home,
    )
    weighted_load = (
        float(active_profile_loads.get(profile.profile_id, 0.0)) if active_profile_loads else 0.0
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
    normalized = normalize_budget_harness_key(harness_key)
    now = time.time() if checked_at is None else checked_at
    valid = [row for row in readings if row.resets_at is None or row.resets_at > now]
    next_probe = now + _compute_jittered_ttl_seconds(account_id_key, now)
    result = AccountQuota(
        account=account_id_key, checked=now, readings=valid, next_probe_after=next_probe
    )
    upsert_quota_snapshot(
        normalized,
        _effective_snapshot_profile_id(normalized, profile_id, home=home),
        account_key=account_id_key,
        checked_at=now,
        next_probe_after=next_probe,
        readings_json=json.dumps([row.model_dump(mode="json") for row in valid]),
        home=home,
    )
    _reconcile_quota_state_from_readings(normalized, profile_id, result, home=home)
    return _overlay_recorded_exhaustion(normalized, profile_id, result, home=home, now=now)


def depleted_quota_reset_timestamp(
    quota: AccountQuota | None, *, model: str | None, now: float, harness: str | None = None
) -> float | None:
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
    if not key:
        return None
    row = get_quota_snapshot(
        normalized, _effective_snapshot_profile_id(normalized, profile_id, home=home), home=home
    )
    if row is None or str(row.get("account_key") or "") != key:
        return None
    with suppress(ValueError, TypeError, json.JSONDecodeError):
        return AccountQuota.model_validate(
            {
                "account": key,
                "checked": row["checked_at"],
                "next_probe_after": row["next_probe_after"],
                "readings": json.loads(str(row.get("readings_json") or "[]")),
            }
        )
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
    exhausted = read_profile_exhausted_tuples(normalized, effective_id, now=now, home=home)
    if not exhausted:
        return snapshot
    wildcard_resets = [int(t) for k, t in exhausted if k == "*" and t is not None and t > now]
    has_wildcard = any(k == "*" for k, _ in exhausted)
    probes = _BUCKET_PROBES.get(normalized, ())

    def _is_depleted(row: QuotaReading) -> bool:
        return row.remaining <= _DEPLETED_PCT and (row.resets_at is None or row.resets_at > now)

    def _is_long(row: QuotaReading) -> bool:
        return (row.minutes is not None and row.minutes >= 1440) or (
            row.resets_at is None or (row.resets_at - now) > 86400.0
        )

    def _merged_reset(row: QuotaReading, resets: list[int]) -> int | None:
        return max(
            [*([row.resets_at] if row.resets_at and row.resets_at > now else []), *resets],
            default=row.resets_at,
        )

    evaluations: list[tuple[QuotaReading, bool, list[int], frozenset[str]]] = []
    for row in snapshot.readings:
        resets: list[int] = []
        matched = False
        governed = (
            [rep for rep in probes if quota_pool_matches_model(row.pool, rep, harness=normalized)]
            if row.unit == "%"
            else []
        )
        scope_keys: frozenset[str] = frozenset()
        if row.unit == "%":
            scope_keys = (
                frozenset(governed)
                if governed
                else (
                    frozenset(word_tokens(row.pool) - _GENERIC_POOL_TOKENS)
                    or frozenset({row.pool.lower()})
                )
            )
        if has_wildcard:
            matched, resets = True, wildcard_resets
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
                    max(int(t) for t in hits if t is not None and t > now)
                    for hits in per_probe
                    if any(t is not None and t > now for t in hits)
                ]
                resets = [min(unlocks)] if unlocks else []
        elif (word_tokens(row.pool) - _GENERIC_POOL_TOKENS) and (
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
        if row.unit != "%" or _is_depleted(row):
            override_reset = _merged_reset(row, resets)
        else:
            overlapping = [
                other
                for other, other_m, _, other_scope in evaluations
                if other_m and other.unit == "%" and bool(scope_keys & other_scope)
            ]
            if any(_is_depleted(other) for other in overlapping) or (
                _is_long(row) and any(not _is_long(other) for other in overlapping)
            ):
                updated.append(row)
                continue
            override_reset = (
                (max(resets) if resets else None) if _is_long(row) else _merged_reset(row, resets)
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
    effective_models = tuple(
        _resolve_for_profile(normalized, m, profile, home) for m in target_models
    )
    depleted = False
    if profile is not None:
        combined = dict(profile.exhausted_models)
        for key, reset_at in read_profile_exhausted_tuples(
            normalized, profile.profile_id, now=base_now, home=home
        ):
            prev = combined.get(key)
            if key not in combined or (reset_at is not None and (prev is None or reset_at > prev)):
                combined[key] = reset_at
        for key, reset_at in combined.items():
            if (reset_at is None or reset_at > base_now) and any(
                _matches_for_profile(normalized, em, key, profile, home) for em in effective_models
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
    for row in _iter_matching_readings(
        cached,
        normalized,
        effective_models,
        profile_dir=profile.config_directory if profile else None,
        now=base_now,
    ):
        if _is_reading_depleted(row):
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
        evaluate_profile_runway_slack(harness_key, profile, model=model, home=home, now=now)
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
    normalized, base_now = (
        normalize_budget_harness_key(harness_key),
        time.time() if now is None else now,
    )
    if profile.membership_expires_at is not None and profile.membership_expires_at <= base_now:
        return None
    effective_model = _resolve_for_profile(normalized, model, profile, home)
    if is_profile_model_incompatible(
        normalized, profile.profile_id, effective_model, home=home, now=base_now
    ):
        return None
    if any(
        (reset_at is None or reset_at > base_now)
        and _matches_for_profile(normalized, effective_model, k, profile, home)
        for k, reset_at in profile.exhausted_models
    ) or is_profile_model_exhausted(
        normalized, profile.profile_id, effective_model, now=base_now, home=home
    ):
        return None
    burst_cooldown_until = profile_burst_cooldown_until(
        normalized, profile.profile_id, model=effective_model, home=home, now=base_now
    )
    if (pi_tier := pi_profile_model_tier(profile, model) if normalized == "pi" else 0) is None:
        return None

    raw_snap = _read_raw_cached_account_quota(
        normalized,
        profile_id=profile.profile_id,
        expected_key=profile.quota_account_key or None,
        home=home,
    )
    overlaid = (
        _overlay_recorded_exhaustion(
            normalized, profile.profile_id, raw_snap, home=home, now=base_now
        )
        if (raw_snap is not None and 0.0 < raw_snap.checked <= base_now + 5.0)
        else None
    )
    active_pct: list[QuotaReading] = []
    for row in _iter_matching_readings(
        overlaid, normalized, (effective_model,), profile_dir=profile.config_directory, now=base_now
    ):
        if _is_reading_depleted(row):
            return None
        if row.unit == "%":
            active_pct.append(row)

    long_min = (
        adapter_for_harness(normalized).quota_characteristics.long_window_min_minutes
        if canonical_harness_or_none(normalized) is not None
        else 1440
    )
    long_reset = min(
        (
            w.resets_at
            for w in active_pct
            if (w.minutes is None or w.minutes >= long_min)
            and w.resets_at
            and w.resets_at > base_now
        ),
        default=None,
    )
    deadlines = [
        float(v) for v in (long_reset, profile.membership_expires_at) if v is not None and v > 0
    ]
    return ProfileRunwayAssessment(
        profile=profile,
        pi_tier=pi_tier,
        long_resets_at=long_reset,
        active_seat_count=active_seat_count,
        effective_deadline_at=min(deadlines) if deadlines else None,
        burst_cooldown_until=burst_cooldown_until,
    )


def _reconcile_quota_state_from_readings(
    normalized: str, profile_id: str | None, quota: AccountQuota, *, home: Path | None = None
) -> None:
    effective_id = resolve_effective_profile_id(normalized, profile_id, home)
    if not quota.readings or effective_id == SIGNED_OUT_PROFILE_ID:
        return
    clear_cutoff = max(0.0, quota.checked - _LIVE_429_RECONCILE_COOLDOWN_SECONDS)
    for pid in _same_fingerprint_profile_ids(normalized, effective_id, home=home):
        for recorded_key, _ in read_profile_exhausted_tuples(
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


def active_profile_weighted_loads(
    harness_key: str,
    *,
    exclude_key: str = "",
    home: Path | None = None,
    now: float | None = None,
) -> dict[str, float]:
    """Return `{profile_id: weighted_seat_load}` from live `seat_leases` rows in `account_state.db`."""
    return get_live_occupancy_loads(
        normalize_budget_harness_key(harness_key), exclude_key=exclude_key, home=home, now=now
    )


def _quota_login_key(normalized: str, profile_id: str | None, *, home: Path | None) -> str:
    if normalized != "pi":
        return account_key(normalized, profile_id=profile_id, home=home)
    from forersi.agent_runtimes.pi.quota import pi_balance_keys

    keys = pi_balance_keys(profile_id=profile_id, home=home)
    return sha256(json.dumps(keys, sort_keys=True).encode()).hexdigest() if keys else ""
