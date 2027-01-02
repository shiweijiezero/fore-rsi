# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Agent turn fault taxonomy and error classification."""

from __future__ import annotations

import asyncio
import errno
import re
import sqlite3
from dataclasses import dataclass
from subprocess import CalledProcessError
from typing import TYPE_CHECKING, ClassVar

import httpx2
from loguru import logger
from websockets.exceptions import WebSocketException

from forersi.agent_runtimes.account_profiles import (
    API_KEY_FORBIDDEN_RE,
    BURST_RATE_LIMIT_RE,
    GENERIC_QUOTA_EXCEEDED_RE,
    INVALID_API_KEY_RE,
    QUOTA_EXHAUSTED_RE,
    SESSION_AUTH_EXPIRED_RE,
    AccountLockTimeoutError,
    classify_profile_quota_or_auth_fault,
    is_burst_rate_limit_fault,
    is_lock_timeout_detail,
    parse_burst_retry_delay_seconds,
)
from forersi.agent_runtimes.antigravity.customizations import is_known_agy_model
from forersi.workflow_runtimes.types import TurnErrorCategory, is_os_io_error_text

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_agent import BaseAgent

__all__ = [
    "API_KEY_FORBIDDEN_RE",
    "BURST_RATE_LIMIT_RE",
    "CONTEXT_OVERFLOW_RE",
    "DETERMINISTIC_MODEL_ARG_RE",
    "GENERIC_QUOTA_EXCEEDED_RE",
    "INVALID_API_KEY_RE",
    "INVALID_MODEL_RE",
    "MISSING_NATIVE_SESSION_RE",
    "NON_RETRYABLE_TURN_RE",
    "QUOTA_EXHAUSTED_RE",
    "SESSION_AUTH_EXPIRED_RE",
    "TERMINAL_DISCONNECT_RE",
    "TRANSIENT_CONTINUATION_PROMPT",
    "TURN_RUNTIME_EXCEPTIONS",
    "UPSTREAM_TRANSIENT_RE",
    "AgentContextOverflowError",
    "AgentNonRetryableTurnError",
    "AgentQuotaExhaustedError",
    "AgentStepSubmissionError",
    "AgentTransientTurnError",
    "AgentTurnError",
    "MemberTurnFaultGuard",
    "TurnErrorCategory",
    "classify_exception_category",
    "classify_turn_error",
    "extract_quota_errors",
    "extract_turn_faults",
    "first_recoverable_fault",
    "is_closed_runtime_turn_race",
    "is_conversation_local_turn_fault",
    "is_missing_native_session_error",
    "is_os_io_fault",
    "is_preempt_interruption_error",
    "is_terminal_disconnect_fault",
    "isolate_local_worker_fault",
]

TURN_RUNTIME_EXCEPTIONS = (
    RuntimeError,
    OSError,
    CalledProcessError,
    TimeoutError,
    httpx2.HTTPError,
    WebSocketException,
)

UPSTREAM_TRANSIENT_RE = re.compile(
    r"(?<![.\w/:-])(?:408|429|500|502|503|504|529)(?![.\w/-])"
    r"|rate[_ ]limit"
    r"|too many requests"
    r"|\b(?:overloaded|resource[_ ]exhausted|service unavailable|bad gateway|gateway timeout|deadline[_ ]exceeded)\b"
    r"|requested entity was not found"
    r"|\bnot_found\s*\(code\s*404\)",
    re.IGNORECASE,
)

INVALID_MODEL_RE = re.compile(
    r"\bmodel[_ ]not[_ ]found\b"
    r"|not_found_error:\s*model:"
    r"|\bmodels/[^\s'\"]+ is not found\b"
    r"|\bmodel\s+['\"]?[^\s'\"]+['\"]?\s+(?:does not exist|is not found|not found)\b"
    r"|\b(?:unknown|unrecognized)\s+model\b"
    r"|not recognized as a known model"
    r"|\bno model found matching\b"
    r"|\bprovider\s+['\"]?[^\s'\"]+['\"]?\s+not found\b"
    r"|\binvalid model selection\b"
    r"|do not have access to (?:the )?model\b"
    r"|\bis not available on the [^\n]{1,60} plan\b",
    re.IGNORECASE,
)

DETERMINISTIC_MODEL_ARG_RE = re.compile(
    r"--effort is not supported for model\b"
    r"|\bconflicts with --effort\b"
    r"|\bhas no [\"']?[a-z0-9_-]+[\"']? effort\b"
    r"|\b(?:invalid|unsupported)\s+(?:reasoning[\s_]+)?effort\b"
    r"|\b(?:invalid|unsupported)\s+thinking\s+level\b"
    r"|\binvalid value\b[^\n]{0,60}\bfor '--(?:effort|thinking)'",
    re.IGNORECASE,
)

CONTEXT_OVERFLOW_RE = re.compile(
    r"context[_ ]length[_ ]exceeded"
    r"|maximum context length"
    r"|prompt is too long"
    r"|request too large"
    r"|input(?: is)? too long"
    r"|context window[^\n]{0,60}(?:exceeded|full|limit)"
    r"|\bcontext[_ ]limit\b"
    r"|turn ended: (?:MAX_TOKENS|MAX_TOKEN_BUDGET_EXCEEDED)\b",
    re.IGNORECASE,
)

MISSING_NATIVE_SESSION_RE = re.compile(
    r"\b(?:thread|conversation|trajectory|session)\s+(?:id\s+)?['\"]?[0-9a-f-]{8,}['\"]?\s+not found\b"
    r"|no conversation found with session id",
    re.IGNORECASE,
)

NON_RETRYABLE_TURN_RE = re.compile(
    r"turn ended: USER_CANCELED"
    r"|paused on an interactive tool confirmation"
    r"|\binput_required\b"
    r"|turn ended: (?:SAFETY|RECITATION|TERMINAL_CUSTOM_HOOK)\b"
    r"|not available in your current location"
    r"|user location is not supported"
    r"|country, region, or territory not supported"
    r"|\bunsupported_country_region_territory\b"
    r"|\b(?:thread|conversation|trajectory|session)\s+(?:id\s+)?['\"]?[0-9a-f-]{8,}['\"]?\s+not found\b"
    r"|no conversation found with session id",
    re.IGNORECASE,
)

_MODEL_ACCESS_DENIED_RE = re.compile(
    r"do not have access to (?:the )?model\b"
    r"|\bis not available on the [^\n]{1,60} plan\b",
    re.IGNORECASE,
)
_GLOBAL_LOCATION_OR_ACCESS_ABORT_RE = re.compile(
    r"not available in your current location"
    r"|user location is not supported"
    r"|country, region, or territory not supported"
    r"|\bunsupported_country_region_territory\b"
    r"|do not have access to (?:the )?model\b"
    r"|\bis not available on the [^\n]{1,60} plan\b",
    re.IGNORECASE,
)
_OPERATOR_INTERACTIVE_ABORT_RE = re.compile(
    r"turn ended: USER_CANCELED"
    r"|paused on an interactive tool confirmation"
    r"|\binput_required\b",
    re.IGNORECASE,
)
_PREEMPT_CANCEL_TURN_RE = re.compile(
    r"turn ended:\s*(?:USER_CANCELED|TERMINAL_CUSTOM_HOOK)\b",
    re.IGNORECASE,
)
_UNRECOGNIZED_MODEL_TOKEN_RE = re.compile(
    r"--model\s+['\"]([^'\"]+)['\"]"
    r"|--model\s+([^\s)]+)"
    r"|\bmodel\s+['\"]?([^'\"\s:]+)['\"]?\s+is not recognized as a known model\b",
    re.IGNORECASE,
)
_AGENT_LABEL_MODEL_RE = re.compile(r"\(([^()\s]+)\)\s*$")
TERMINAL_DISCONNECT_RE = re.compile(
    r"\bserver_not_running\b"
    r"|terminal\s+control\s+socket\s+closed"
    r"|herdr\.sock"
    r"|terminal\s+server[^\n]{0,60}not\s+running"
    r"|terminal\s+connection\s+lost"
    r"|terminal\s+rpc\s+[^\n]{0,40}timed\s+out"
    r"|(?:pane|workspace)\s+[^\n]{0,40}(?:closed|disconnected)",
    re.IGNORECASE,
)
_UPSTREAM_TIMEOUT_OR_STREAM_RE = re.compile(
    r"\b(?:timed?\s*out|timeout|deadline[_ ]exceeded|upstream\s+(?:error|timeout|connect)|"
    r"etimedout|econnreset|stream\s+(?:closed|terminated|ended)|http\s*5\d\d)\b",
    re.IGNORECASE,
)
_OS_IO_ERRNOS: frozenset[int] = frozenset(
    code
    for name in (
        "ENOSPC",
        "EDQUOT",
        "EIO",
        "EROFS",
        "EMFILE",
        "ENFILE",
        "EACCES",
        "EPERM",
        "ENOMEM",
    )
    if (code := getattr(errno, name, None)) is not None
)
_OS_IO_WINERRORS: frozenset[int] = frozenset({5, 39, 112, 1295})
_CATEGORY_PRIORITY: tuple[TurnErrorCategory, ...] = (
    TurnErrorCategory.OS_IO,
    TurnErrorCategory.QUOTA_EXHAUSTED,
    TurnErrorCategory.AUTH_REQUIRED,
    TurnErrorCategory.TERMINAL_DISCONNECT,
    TurnErrorCategory.UPSTREAM_API,
    TurnErrorCategory.CONTEXT_OVERFLOW,
    TurnErrorCategory.NON_RETRYABLE,
    TurnErrorCategory.STEP_SUBMISSION,
    TurnErrorCategory.LOCK_CONTENTION,
    TurnErrorCategory.HOST_RUNTIME,
)
TRANSIENT_CONTINUATION_PROMPT = (
    "Your previous turn was interrupted mid-flight by a transient API fault or seamless account "
    "failover. Inspect any processes, files, or tool state already created in this turn so "
    "nothing is duplicated, then complete the required tool submission for the instructions above."
)


class AgentTurnError(RuntimeError):
    """Base exception raised when an agent turn fails due to runtime, network, or quota errors."""

    default_category: ClassVar[TurnErrorCategory] = TurnErrorCategory.HOST_RUNTIME

    def __init__(
        self,
        message: str,
        *,
        category: TurnErrorCategory | None = None,
    ) -> None:
        """Record `message` and explicit upstream `category`."""
        super().__init__(message)
        self.category: TurnErrorCategory = (
            category if category is not None else self.default_category
        )


class AgentTransientTurnError(AgentTurnError):
    """Raised when transient network, stream, or rate-limit errors exhaust turn recovery attempts."""

    default_category: ClassVar[TurnErrorCategory] = TurnErrorCategory.UPSTREAM_API


class AgentContextOverflowError(AgentTurnError):
    """Raised when a native turn overflows its context window and requires conversation rotation."""

    default_category: ClassVar[TurnErrorCategory] = TurnErrorCategory.CONTEXT_OVERFLOW


class AgentNonRetryableTurnError(AgentTurnError):
    """Raised immediately when a turn aborts due to operator cancellation, confirmation, OS I/O, or invalid IDs."""

    default_category: ClassVar[TurnErrorCategory] = TurnErrorCategory.NON_RETRYABLE


class AgentStepSubmissionError(AgentTurnError):
    """Raised when an agent settles all step attempts without completing `ExpectedToolCalls`."""

    default_category: ClassVar[TurnErrorCategory] = TurnErrorCategory.STEP_SUBMISSION

    def __init__(
        self,
        message: str,
        *,
        agent: BaseAgent | None = None,
        step: str = "",
        expected_tools: tuple[str, ...] = (),
        category: TurnErrorCategory | None = None,
    ) -> None:
        """Record `message`, offending `agent`, `step`, and missing `expected_tools`."""
        super().__init__(message, category=category)
        self.agent = agent
        self.step = step
        self.expected_tools = tuple(expected_tools)


class AgentQuotaExhaustedError(AgentTurnError):
    """Raised immediately (without blind retries) when model quota, credits, or auth are exhausted."""

    default_category: ClassVar[TurnErrorCategory] = TurnErrorCategory.QUOTA_EXHAUSTED

    def __init__(
        self,
        message: str,
        *,
        agent: BaseAgent | None = None,
        quota_reported: bool = False,
        category: TurnErrorCategory | None = None,
    ) -> None:
        """Record `message`, the exhausted `agent` instance, and whether quota state was recorded."""
        super().__init__(message, category=category)
        self.agent = agent
        self.quota_reported = quota_reported


def is_os_io_fault(error: BaseException | None, detail: str = "") -> bool:
    """Return `True` when `error` or `detail` represents an OS disk/quota/filesystem/I/O failure."""
    if isinstance(error, OSError) and not isinstance(error, (ConnectionError, TimeoutError)):
        if error.errno in _OS_IO_ERRNOS:
            return True
        if getattr(error, "winerror", None) in _OS_IO_WINERRORS:
            return True
    effective_detail = detail or (str(error).strip() if error is not None else "")
    return is_os_io_error_text(effective_detail)


def is_terminal_disconnect_fault(error: BaseException | None, detail: str = "") -> bool:
    """Return `True` when `error` or `detail` represents a local terminal/workspace control disconnect."""
    effective_detail = detail or (str(error).strip() if error is not None else "")
    if TERMINAL_DISCONNECT_RE.search(effective_detail):
        return True
    return bool(
        isinstance(
            error,
            (ConnectionResetError, BrokenPipeError, ConnectionRefusedError, ConnectionAbortedError),
        )
        and not isinstance(error, httpx2.HTTPError)
        and not UPSTREAM_TRANSIENT_RE.search(effective_detail)
    )


def classify_exception_category(error: BaseException) -> TurnErrorCategory:
    """Derive a single explicit `TurnErrorCategory` from `error` or `BaseExceptionGroup`."""
    if isinstance(error, AgentTurnError):
        return error.category
    if isinstance(error, BaseExceptionGroup) and error.exceptions:
        cats: list[TurnErrorCategory] = []
        for child in error.exceptions:
            if isinstance(child, asyncio.CancelledError):
                continue
            cats.append(classify_exception_category(child))
        if not cats:
            return TurnErrorCategory.HOST_RUNTIME
        unique = set(cats)
        if len(unique) == 1:
            return cats[0]
        for preferred in _CATEGORY_PRIORITY:
            if preferred in unique:
                return preferred
        return cats[0]
    detail = str(error).strip() or type(error).__name__
    if is_os_io_fault(error, detail):
        return TurnErrorCategory.OS_IO
    if isinstance(error, AccountLockTimeoutError) or is_lock_timeout_detail(detail):
        return TurnErrorCategory.LOCK_CONTENTION
    if CONTEXT_OVERFLOW_RE.search(detail):
        return TurnErrorCategory.CONTEXT_OVERFLOW
    if is_terminal_disconnect_fault(error, detail):
        return TurnErrorCategory.TERMINAL_DISCONNECT
    if isinstance(error, (TimeoutError, httpx2.HTTPError)) or UPSTREAM_TRANSIENT_RE.search(detail):
        return TurnErrorCategory.UPSTREAM_API
    return TurnErrorCategory.HOST_RUNTIME


# ------------------------------------------------------------------
# Read-only fault classification and exception-group extraction
# ------------------------------------------------------------------


def classify_turn_error(
    agent_label: str,
    error: BaseException,
    *,
    model_verified: bool = False,
    configured_model: str | None = None,
    harness: str | None = None,
) -> tuple[AgentTurnError, float]:
    """Classify a native runtime failure into `(typed_error, base_backoff_seconds)`.

    Every returned `AgentTurnError` carries an explicit upstream `TurnErrorCategory` so downstream
    TUI and reporting layers never guess error causes from generic `"turn interrupted"` prose:
      1. `AgentNonRetryableTurnError` (`OS_IO`, `0.0s`): host OS disk/quota (`ENOSPC`/`EDQUOT`),
         filesystem, or I/O failures (checked BEFORE quota regexes so `Disk quota exceeded` never
         masquerades as model quota).
      2. `AgentQuotaExhaustedError` (`QUOTA_EXHAUSTED` / `AUTH_REQUIRED`, `0.0s`): billing/credits/
         plan capacity (`402`) or static invalid API key, excluding per-minute/per-second bursts.
      3. `AgentContextOverflowError` (`CONTEXT_OVERFLOW`, `0.0s`): true prompt/context window
         overflow eligible for bounded automatic conversation rotation.
      4. `AgentNonRetryableTurnError` (`NON_RETRYABLE`, `0.0s`): operator cancellation, interactive
         prompt block, safety/recitation stop, unsupported region/location `400` blocks, missing
         conversation/thread ID, or explicit invalid/unknown model before `model_verified`.
      5. `AgentTransientTurnError` (`AUTH_REQUIRED` / `UPSTREAM_API` / `TERMINAL_DISCONNECT` /
         `LOCK_CONTENTION` / `HOST_RUNTIME`): recoverable CLI session login expiry, upstream HTTP
         5xx/429/timeout/overload, local terminal control disconnect, or transient runtime faults.
    """
    if isinstance(error, AgentQuotaExhaustedError):
        return error, 0.0
    if isinstance(error, AgentContextOverflowError):
        return error, 0.0
    if isinstance(error, AgentNonRetryableTurnError):
        return error, 0.0
    if isinstance(error, AgentTransientTurnError):
        return error, 2.0
    detail = str(error).strip() or type(error).__name__
    if is_os_io_fault(error, detail):
        return (
            AgentNonRetryableTurnError(
                f"{agent_label} OS/IO fault: {detail}",
                category=TurnErrorCategory.OS_IO,
            ),
            0.0,
        )
    if isinstance(error, AccountLockTimeoutError) or is_lock_timeout_detail(detail):
        return (
            AgentTransientTurnError(
                f"{agent_label} lock contention: {detail}",
                category=TurnErrorCategory.LOCK_CONTENTION,
            ),
            2.0,
        )
    if CONTEXT_OVERFLOW_RE.search(detail):
        return (
            AgentContextOverflowError(
                f"{agent_label} context window exceeded: {detail}",
                category=TurnErrorCategory.CONTEXT_OVERFLOW,
            ),
            0.0,
        )
    is_quota_phrase, _ = classify_profile_quota_or_auth_fault(detail)
    if is_quota_phrase:
        return (
            AgentQuotaExhaustedError(
                f"Model quota or billing limit reached on {agent_label}: {detail}",
                category=TurnErrorCategory.QUOTA_EXHAUSTED,
            ),
            0.0,
        )
    if INVALID_API_KEY_RE.search(detail):
        return (
            AgentQuotaExhaustedError(
                f"Authentication key rejected on {agent_label}: {detail}",
                category=TurnErrorCategory.AUTH_REQUIRED,
            ),
            0.0,
        )
    if NON_RETRYABLE_TURN_RE.search(detail) or DETERMINISTIC_MODEL_ARG_RE.search(detail):
        return (
            AgentNonRetryableTurnError(
                f"{agent_label} turn aborted: {detail}",
                category=TurnErrorCategory.NON_RETRYABLE,
            ),
            0.0,
        )
    invalid_model_hit = bool(INVALID_MODEL_RE.search(detail))
    if (
        invalid_model_hit
        and not model_verified
        and not _is_transient_builtin_model_catalog_miss(
            agent_label=agent_label,
            detail=detail,
            configured_model=configured_model,
            harness=harness,
        )
    ):
        return (
            AgentNonRetryableTurnError(
                f"{agent_label} turn aborted: {detail}",
                category=TurnErrorCategory.NON_RETRYABLE,
            ),
            0.0,
        )
    if SESSION_AUTH_EXPIRED_RE.search(detail):
        return (
            AgentTransientTurnError(
                f"{agent_label} session auth expired: {detail}",
                category=TurnErrorCategory.AUTH_REQUIRED,
            ),
            5.0,
        )
    if is_terminal_disconnect_fault(error, detail):
        return (
            AgentTransientTurnError(
                f"{agent_label} terminal connection lost: {detail}",
                category=TurnErrorCategory.TERMINAL_DISCONNECT,
            ),
            2.0,
        )
    burst_delay = (
        parse_burst_retry_delay_seconds(detail) if is_burst_rate_limit_fault(detail) else None
    )
    is_upstream = bool(
        burst_delay is not None
        or invalid_model_hit
        or isinstance(error, (TimeoutError, httpx2.HTTPError))
        or UPSTREAM_TRANSIENT_RE.search(detail)
        or _UPSTREAM_TIMEOUT_OR_STREAM_RE.search(detail)
    )
    if is_upstream:
        base_delay = burst_delay if burst_delay is not None else 5.0
        return (
            AgentTransientTurnError(
                f"{agent_label} upstream API/timeout fault: {detail}",
                category=TurnErrorCategory.UPSTREAM_API,
            ),
            base_delay,
        )
    return (
        AgentTransientTurnError(
            f"{agent_label} transient runtime fault: {detail}",
            category=TurnErrorCategory.HOST_RUNTIME,
        ),
        2.0,
    )


def _is_transient_builtin_model_catalog_miss(
    *,
    agent_label: str,
    detail: str,
    configured_model: str | None,
    harness: str | None,
) -> bool:
    """Return whether `detail` is a transient startup model-catalog fetch failure on a valid built-in model."""
    if _MODEL_ACCESS_DENIED_RE.search(detail):
        return False
    clean_harness = (harness or "").strip().lower()
    if clean_harness and clean_harness not in ("agy", "antigravity"):
        return False
    candidate = (configured_model or "").strip()
    if not candidate:
        if token_match := _UNRECOGNIZED_MODEL_TOKEN_RE.search(detail):
            candidate = (
                token_match.group(1) or token_match.group(2) or token_match.group(3) or ""
            ).strip()
        elif label_match := _AGENT_LABEL_MODEL_RE.search(agent_label):
            candidate = label_match.group(1).strip()
    return is_known_agy_model(candidate)


def first_recoverable_fault(error: BaseException) -> AgentTurnError | None:
    """Return the first `AgentTurnError` leaf inside `error` or `BaseExceptionGroup`."""
    if isinstance(error, AgentTurnError):
        return error
    if isinstance(error, BaseExceptionGroup):
        for child in error.exceptions:
            if (found := first_recoverable_fault(child)) is not None:
                return found
    return None


def is_closed_runtime_turn_race(
    error: BaseException,
    agent: BaseAgent | None = None,
    *,
    workflow_stopping: bool = False,
) -> bool:
    """Return `True` when `error` reflects an agent runtime closed or retired concurrently across an `await` yield."""
    if (
        workflow_stopping
        or not isinstance(error, RuntimeError)
        or isinstance(error, AgentTurnError)
    ):
        return False
    detail = str(error)
    if "This runtime was closed" in detail:
        return True
    if "cannot receive workflow prompts" in detail:
        return agent is None or agent.agent_runtime.closed or agent.state.is_terminal
    return False


def is_missing_native_session_error(error: BaseException) -> bool:
    """Return `True` when `error` indicates a saved native conversation/thread/session ID is absent."""
    detail = str(error).strip()
    return bool(detail and MISSING_NATIVE_SESSION_RE.search(detail))


def is_preempt_interruption_error(typed_error: AgentTurnError) -> bool:
    """Return `True` only when `typed_error` matches a cancellation or transport abort from `preempt_and_steer`."""
    if isinstance(typed_error, (AgentQuotaExhaustedError, AgentContextOverflowError)):
        return False
    if typed_error.category in (
        TurnErrorCategory.OS_IO,
        TurnErrorCategory.QUOTA_EXHAUSTED,
        TurnErrorCategory.AUTH_REQUIRED,
    ):
        return False
    if isinstance(typed_error, AgentNonRetryableTurnError):
        return bool(_PREEMPT_CANCEL_TURN_RE.search(str(typed_error)))
    if isinstance(typed_error, AgentTransientTurnError):
        detail = str(typed_error)
        return not (
            INVALID_API_KEY_RE.search(detail)
            or SESSION_AUTH_EXPIRED_RE.search(detail)
            or _GLOBAL_LOCATION_OR_ACCESS_ABORT_RE.search(detail)
        )
    return False


def is_conversation_local_turn_fault(
    error: BaseException,
    *,
    model_verified: bool = False,
    include_exhausted_transient: bool = False,
) -> bool:
    """Return `True` when `error` is scoped to one poisoned conversation rather than global auth, quota, OS I/O, or model configuration."""
    if isinstance(error, AgentQuotaExhaustedError):
        return False
    if isinstance(error, AgentTurnError) and error.category in (
        TurnErrorCategory.OS_IO,
        TurnErrorCategory.QUOTA_EXHAUSTED,
        TurnErrorCategory.AUTH_REQUIRED,
    ):
        return False
    if isinstance(error, (AgentStepSubmissionError, AgentContextOverflowError)):
        return True
    detail = str(error).strip()
    if is_os_io_fault(error, detail):
        return False
    if isinstance(error, AgentNonRetryableTurnError):
        if (
            _GLOBAL_LOCATION_OR_ACCESS_ABORT_RE.search(detail)
            or _OPERATOR_INTERACTIVE_ABORT_RE.search(detail)
            or DETERMINISTIC_MODEL_ARG_RE.search(detail)
        ):
            return False
        return bool(model_verified or not INVALID_MODEL_RE.search(detail))
    if include_exhausted_transient and isinstance(error, AgentTransientTurnError):
        if (
            INVALID_API_KEY_RE.search(detail)
            or SESSION_AUTH_EXPIRED_RE.search(detail)
            or DETERMINISTIC_MODEL_ARG_RE.search(detail)
        ):
            return False
        if _GLOBAL_LOCATION_OR_ACCESS_ABORT_RE.search(detail):
            return False
        return bool(model_verified or not INVALID_MODEL_RE.search(detail))
    return False


@dataclass(slots=True)
class MemberTurnFaultGuard:
    """Bounded per-slot/worker tracker separating transient backoff from local circuit breaking."""

    transient_streak: int = 0
    local_key: str | None = None
    local_streak: int = 0

    def reset(self) -> None:
        """Clear both transient and local fault streaks after a clean step settlement or kick."""
        self.transient_streak = 0
        self.local_key = None
        self.local_streak = 0

    def should_backoff_transient(self, *, max_attempts: int) -> bool:
        """Increment `transient_streak` and return `True` while below `max(2, max_attempts)`."""
        self.transient_streak += 1
        if self.transient_streak < max(2, max_attempts):
            return True
        self.transient_streak = 0
        return False

    def record_local_fault(self, key: str) -> int:
        """Record one conversation-local turn fault on `key` and return its consecutive streak."""
        self.transient_streak = 0
        if self.local_key == key:
            self.local_streak += 1
        else:
            self.local_key = key
            self.local_streak = 1
        return self.local_streak


async def isolate_local_worker_fault(
    agent: BaseAgent,
    *,
    reason: str,
    arm_turn1_briefing: bool = True,
) -> bool:
    """Archive or purge `agent`'s conversation in place without renaming its seat or killing live leases."""
    from forersi.workflow_runtimes.base_agent import AgentState
    from forersi.workflow_runtimes.handoffs.briefing import write_pending_turn1_briefing

    had_substantive_work = await asyncio.to_thread(agent.has_substantive_work_history)
    bound_nodes = agent.active_usage_node_ids() or agent.temporary_bound_node_ids
    if had_substantive_work:
        try:
            agent.base_workflow.record_member_turn_usage(agent, node_ids=bound_nodes)
        except (OSError, ValueError, sqlite3.Error) as exc:
            logger.debug(
                "Failed to record member turn usage before local worker fault isolation for {}: {}",
                agent.get_full_name(),
                exc,
            )
    if agent.state == AgentState.FAILED and not agent.agent_runtime.closed:
        await agent.set_state(AgentState.READY)
    reset_ok = False
    try:
        if had_substantive_work:
            reset_ok = await agent.reset_conversation()
        else:
            reset_ok = await agent.discard_unsettled_conversation(
                rebind_entry_pane=True,
                suppress_errors=False,
            )
    except TURN_RUNTIME_EXCEPTIONS as exc:
        logger.debug(
            "Failed to reset or discard conversation during local worker fault isolation for {}: {}",
            agent.get_full_name(),
            exc,
        )
    if had_substantive_work:
        try:
            agent.base_workflow.record_member_turn_usage(agent, node_ids=bound_nodes)
        except (OSError, ValueError, sqlite3.Error) as exc:
            logger.debug(
                "Failed to record member turn usage after local worker fault isolation for {}: {}",
                agent.get_full_name(),
                exc,
            )
    agent.clear_prompt_observation_state()
    if (
        had_substantive_work
        and arm_turn1_briefing
        and agent.role_name != "Checker"
        and not agent.agent_runtime.closed
    ):
        write_pending_turn1_briefing(
            agent.base_workflow.workflow_runtime_directory,
            agent.get_full_name(),
            kind="boundary",
            reason=reason.strip(),
            role=agent.role_name,
            planned=False,
        )
    if agent.state in (AgentState.RUNNING, AgentState.FAILED) and not agent.agent_runtime.closed:
        await agent.set_state(agent.idle_state)
    agent.base_workflow.publish_agent_states()
    return reset_ok


def extract_quota_errors(error: BaseException) -> list[AgentQuotaExhaustedError]:
    """Return leaf `AgentQuotaExhaustedError`s when `error` consists solely of quota faults."""
    if isinstance(error, AgentQuotaExhaustedError):
        return [error]
    if isinstance(error, BaseExceptionGroup):
        collected: list[AgentQuotaExhaustedError] = []
        for child in error.exceptions:
            nested = extract_quota_errors(child)
            if not nested:
                return []
            collected.extend(nested)
        return collected
    return []


def extract_turn_faults(error: BaseException) -> list[AgentTurnError]:
    """Return non-cancelled `AgentTurnError` leaves when `error` holds no other unhandled bugs."""
    if isinstance(error, AgentTurnError):
        return [error]
    if isinstance(error, BaseExceptionGroup):
        collected: list[AgentTurnError] = []
        for child in error.exceptions:
            if isinstance(child, asyncio.CancelledError):
                continue
            nested = extract_turn_faults(child)
            if not nested:
                return []
            collected.extend(nested)
        return collected
    return []
