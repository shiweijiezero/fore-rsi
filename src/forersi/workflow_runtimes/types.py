# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Shared Pydantic string validation aliases used across workflow stores and MCP tool schemas.

Consumed by `TaskSubmission`, `ExplorationPool`, `ExperimentReport`, `AgentScheduler`,
and role MCP tool handlers so empty strings, whitespace-only values, and non-whitespace
control bytes are rejected uniformly while embedded line breaks normalize to single spaces.
"""

import re
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import BeforeValidator, StringConstraints

type RoleActivityKind = Literal[
    "coordinating",
    "supervising",
    "working",
    "measuring",
    "reviewing",
    "oversight",
]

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
    "RequiredText",
    "RoleActivityKind",
    "SingleLineText",
    "TurnErrorCategory",
    "WorkflowState",
    "is_os_io_error_text",
]

# Built-in and custom workflows register the initial unedited configuration as exploration `#0`.
BASELINE_ID = "0"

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
