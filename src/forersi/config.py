# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Application settings and command-line configuration for ForeRSI."""

from __future__ import annotations

import os
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import ClassVar, Literal

__all__ = [
    "AgentConfig",
    "AgentHarness",
    "CanonicalHarness",
    "Config",
    "LoggingConfig",
    "ReasoningEffort",
    "SessionAction",
    "UiLanguage",
    "WorkflowConfig",
    "read_ui_language",
    "session_index_path",
    "ui_language_path",
    "user_config_dir",
    "user_pricing_path",
    "user_state_dir",
]

type AgentHarness = Literal["pi", "codex", "claude", "agy", "antigravity"]
type CanonicalHarness = Literal["pi", "codex", "claude", "antigravity"]
type ReasoningEffort = Literal["off", "minimal", "low", "medium", "high", "xhigh", "max"]
type SessionAction = Literal["run", "resume", "check", "list", "stop", "delete"]
type UiLanguage = Literal["en", "zh"]


def _normalize_unique_entries(entries: Sequence[str]) -> tuple[str, ...]:
    """Strip whitespace and deduplicate string entries while preserving order."""
    normalized: list[str] = []
    for entry in entries:
        cleaned = entry.strip()
        if cleaned and cleaned not in normalized:
            normalized.append(cleaned)
    return tuple(normalized)


@dataclass
class AgentConfig:
    """Launch settings supplied when constructing a native agent runtime."""

    AUTO_COMPACT_TOKENS: ClassVar[int] = 512_000
    DEFAULT_MAX_SUBAGENTS: ClassVar[int] = 10

    harness: str = "pi"
    model: str | None = None
    effort: ReasoningEffort | None = None
    max_subagents: int | None = DEFAULT_MAX_SUBAGENTS
    auto_compact_tokens: int = AUTO_COMPACT_TOKENS
    specialty: str = ""
    skills: tuple[str, ...] = ()
    knowledge: tuple[str, ...] = ()


@dataclass
class WorkflowConfig:
    """Workflow and agent execution options."""

    DEFAULT_WORKFLOW_NAME: ClassVar[str] = "rsi-default"
    LEGACY_SAVED_WORKFLOW_FALLBACK: ClassVar[str] = "task-default"
    DEFAULT_ACCOUNT_CONCURRENCY_CAP: ClassVar[int] = 25
    GLOBAL_WORKGROUP_NAME: ClassVar[str] = "global"
    WORKSPACES_DIR_NAME: ClassVar[str] = "workspaces"
    SUBWORKFLOWS_DIR_NAME: ClassVar[str] = "subworkflows"
    RUNTIME_DIR_NAME: ClassVar[str] = "runtime"
    HARNESSES_DIR_NAME: ClassVar[str] = "harnesses"
    WORKFLOW_RUNTIME_DIR_NAME: ClassVar[str] = "workflow"
    SESSION_RECORD_NAME: ClassVar[str] = "workflow.json"
    SUBWORKFLOWS_RECORD_NAME: ClassVar[str] = "subworkflows.json"
    USAGE_RECORD_NAME: ClassVar[str] = "usage.json"
    HOST_LOG_NAME: ClassVar[str] = "workflow.log"
    WORKING_REGISTER_HEADING: ClassVar[str] = "# Live Working Register"
    OPERATOR_INTENT_CONTEXT_HEADING: ClassVar[str] = "## Task Requirements (`operator_intent.md`)"
    STOP_POLL_INTERVAL_SECONDS: ClassVar[float] = 0.1
    STOP_TIMEOUT_SECONDS: ClassVar[float] = 30.0

    workflow_name: str = DEFAULT_WORKFLOW_NAME
    task: Path | None = None
    references: tuple[str, ...] = ()
    attach_inner: str | None = None
    skills: tuple[str, ...] = ()
    knowledge: tuple[str, ...] = ()
    account_profiles: tuple[str, ...] = ()
    account_pools: tuple[str, ...] = ()
    account_concurrency_cap: int = DEFAULT_ACCOUNT_CONCURRENCY_CAP
    harness: str | None = None
    entry_model: str | None = None
    entry_effort: ReasoningEffort | None = None
    max_attempts: int = 3
    elastic_slots: bool = False
    drain_on_budget: bool = False

    def __post_init__(self) -> None:
        """Validate positive retry/concurrency bounds and normalize string tuple fields."""
        if type(self.max_attempts) is not int or self.max_attempts < 1:
            raise ValueError("--max-attempts must be at least 1.")
        if type(self.account_concurrency_cap) is not int or self.account_concurrency_cap < 1:
            raise ValueError("--account-concurrency-cap must be at least 1.")
        if self.attach_inner is not None:
            self.attach_inner = self.attach_inner.strip()
        self.references = _normalize_unique_entries(self.references)
        self.skills = _normalize_unique_entries(self.skills)
        self.knowledge = _normalize_unique_entries(self.knowledge)
        self.account_profiles = _normalize_unique_entries(self.account_profiles)
        self.account_pools = _normalize_unique_entries(self.account_pools)

    @property
    def harness_or_default(self) -> str:
        """Return the selected harness name, defaulting to `AgentConfig.harness`."""
        return AgentConfig.harness if self.harness is None else self.harness


@dataclass
class LoggingConfig:
    """Python diagnostic logging options."""

    level: Literal["TRACE", "DEBUG", "INFO", "SUCCESS", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    file: Path | None = None
    format: Literal["text", "json"] = "text"


@dataclass
class Config:
    """Top-level command-line configuration for ForeRSI."""

    TERMINAL_EXECUTABLE_NAME: ClassVar[str] = (
        "forersi-terminal.exe" if os.name == "nt" else "forersi-terminal"
    )
    DEFAULT_SESSION_NAME: ClassVar[str] = "default"
    WORK_PROGRESS_PANE_KEY: ClassVar[str] = "forersi.work-progress"
    WORK_PROGRESS_LABEL: ClassVar[str] = "Work progress"

    session_action: SessionAction | None = None
    session: str | None = None
    ssh: str | None = None
    output_dir: Path = Path("./outputs")
    cache_dir: Path = Path("./cache")
    detach: bool = False
    static_only: bool = False
    allow_risk: bool = False
    timeout: float | None = None
    budget: float | None = None
    pause_after_cost: float | None = None

    workflow: WorkflowConfig = field(default_factory=WorkflowConfig)
    logging: LoggingConfig = field(default_factory=LoggingConfig)
    explicit_fields: frozenset[str] = field(default_factory=frozenset)


# ------------------------------------------------------------------
# Shared user-level state and UI language preference helpers
# ------------------------------------------------------------------


def _normalize_comma_list(entries: Sequence[str]) -> tuple[str, ...]:
    """Split comma-separated CLI list values while preserving existing paths containing commas."""
    from forersi.utils.paths import safe_expanduser

    normalized: list[str] = []
    for entry in entries:
        parts = (
            (entry,) if "," not in entry or safe_expanduser(entry).exists() else entry.split(",")
        )
        for part in parts:
            cleaned = part.strip()
            if cleaned and cleaned not in normalized:
                normalized.append(cleaned)
    return tuple(normalized)


def user_config_dir() -> Path:
    """Return the user-level configuration directory shared with `forersi-terminal`."""
    # Match terminal/src/config/io.rs::config_dir().
    if xdg := os.environ.get("XDG_CONFIG_HOME"):
        return Path(xdg) / "forersi"
    if os.name == "nt":
        if appdata := os.environ.get("APPDATA"):
            return Path(appdata) / "forersi"
        if profile := os.environ.get("USERPROFILE"):
            return Path(profile) / "AppData" / "Roaming" / "forersi"
    if home := os.environ.get("HOME"):
        return Path(home) / ".config" / "forersi"
    return Path(tempfile.gettempdir()) / "forersi"


def user_state_dir() -> Path:
    """Return the user-level runtime state directory shared with `forersi-terminal`."""
    # Match terminal/src/config/io.rs::state_dir() so Python session bindings/locks and
    # native terminal sessions/sockets/logs live under one unified state directory.
    if xdg := os.environ.get("XDG_STATE_HOME"):
        return Path(xdg) / "forersi"
    if os.name == "nt":
        if local_appdata := os.environ.get("LOCALAPPDATA"):
            return Path(local_appdata) / "forersi"
        if profile := os.environ.get("USERPROFILE"):
            return Path(profile) / "AppData" / "Local" / "forersi"
    if home := os.environ.get("HOME"):
        return Path(home) / ".local" / "state" / "forersi"
    return Path(tempfile.gettempdir()) / "forersi-state"


def session_index_path() -> Path:
    """Return the user-level SQLite session binding and Codex thread ownership database path."""
    return user_state_dir() / "sessions.sqlite3"


def ui_language_path() -> Path:
    """Return the user-level UI language preference file shared with the terminal sidebar."""
    return user_config_dir() / "ui-language"


def user_pricing_path() -> Path:
    """Return the optional user-level model pricing override file (`pricing.toml`)."""
    return user_config_dir() / "pricing.toml"


def read_ui_language(path: Path) -> UiLanguage:
    """Read the saved UI language preference, defaulting to English."""
    try:
        return "zh" if path.read_bytes().strip() == b"zh" else "en"
    except OSError:
        return "en"
