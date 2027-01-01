# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single-owner per-harness account adapters, bucket predicates, and quota characteristics.

Owns the canonical 4-harness metadata (`antigravity`, `codex`, `claude`, `pi`), shared model-bucket
predicates (`is_agy_third_party`, `is_codex_spark`), Pi provider family separation (`google` vs
`google-gemini-cli` vs `google-antigravity` vs `google-ai-ultra`), and declarative per-harness
quota window characteristics.
"""

from __future__ import annotations

import os
import re
import tomllib
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from forersi.config import CanonicalHarness
from forersi.workflow_runtimes.exploration_pool.task_state import normalize_budget_harness_key

__all__ = [
    "CODEX_SPARK_TIER_TOKENS",
    "GEMINI_FLASH_TIER_TOKENS",
    "HARNESS_ORDER",
    "PI_FAMILY_LABELS",
    "HarnessAccountAdapter",
    "QuotaCharacteristics",
    "SharedDirectoryLayout",
    "adapter_for_harness",
    "canonical_harness_or_none",
    "is_agy_third_party",
    "is_codex_spark",
    "normalize_model_token",
    "short_harness_name",
    "word_tokens",
]

HARNESS_ORDER: tuple[CanonicalHarness, ...] = ("antigravity", "codex", "claude", "pi")

_SHORT_NAMES: dict[CanonicalHarness, str] = {
    "antigravity": "agy",
    "codex": "codex",
    "claude": "claude",
    "pi": "pi",
}
_WORD_RE = re.compile(r"[a-z0-9]+")
_THINKING_SUFFIX_RE = re.compile(r":(?:minimal|low|medium|high|xhigh|max|off)$")

CODEX_SPARK_TIER_TOKENS: frozenset[str] = frozenset({"spark", "bengalfox"})
GEMINI_FLASH_TIER_TOKENS: frozenset[str] = frozenset({"flash", "lite", "helium", "hydrogen"})
_AGY_3P_EXACT_TOKENS: frozenset[str] = frozenset(
    {"claude", "anthropic", "gpt", "openai", "opus", "sonnet", "haiku", "3p"}
)

PI_FAMILY_LABELS: dict[str, str] = {
    "deepseek": "DeepSeek",
    "openrouter": "OpenRouter",
    "moonshot": "Moonshot",
    "moonshotai": "Moonshot",
    "moonshotai-cn": "Moonshot",
    "openai": "OpenAI",
    "openai-codex": "Codex",
    "anthropic": "Anthropic",
    "xai": "xAI",
    "groq": "Groq",
    "mistral": "Mistral",
    "kimi-coding": "Kimi",
    "github-copilot": "Copilot",
}


@dataclass(frozen=True, slots=True)
class SharedDirectoryLayout:
    """Subdirectories and files linked or created inside an isolated profile home."""

    local_dirs: tuple[str, ...]
    shared_dirs: tuple[str, ...]
    shared_files: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class QuotaCharacteristics:
    """Declarative per-harness quota window characteristics consumed by `quota_ledger`."""

    long_window_min_minutes: int = 1440
    burst_cooldown_default_seconds: float = 60.0


class HarnessAccountAdapter(Protocol):
    """Symmetric per-harness contract shared by `profile_store`, `quota_ledger`, and `account_pool`."""

    @property
    def harness(self) -> CanonicalHarness: ...

    @property
    def short_name(self) -> str: ...

    @property
    def default_subpath(self) -> tuple[str, ...]: ...

    @property
    def config_env_var(self) -> str | None: ...

    @property
    def shared_layout(self) -> SharedDirectoryLayout: ...

    @property
    def quota_characteristics(self) -> QuotaCharacteristics: ...

    def default_model(
        self,
        config_dir: Path | None,
        *,
        default_dir: Path,
        is_default: bool,
        configured_providers: frozenset[str] = frozenset(),
        settings: Mapping[str, object] | None = None,
    ) -> str: ...

    def classify_family(self, effective_model: str) -> str: ...


def word_tokens(text: str) -> set[str]:
    """Return lowercase alphanumeric word tokens extracted from `text`."""
    return set(_WORD_RE.findall(text.lower()))


def normalize_model_token(model: str | None) -> str:
    """Normalize a raw model identifier by stripping thinking suffixes and `[1m]` tags."""
    cleaned = (model or "").strip().lower().removesuffix("[1m]").strip()
    return _THINKING_SUFFIX_RE.sub("", cleaned).strip() or "*"


def is_agy_third_party(model_key: str) -> bool:
    """Single-owner predicate for Antigravity third-party (Claude / OpenAI / `3p`) quota buckets."""
    low = model_key.strip().lower()
    if not low:
        return False
    if low == "antigravity-3p/*" or low.startswith(("3p/", "3p-", "3p_", "anthropic/", "openai/")):
        return True
    tokens = word_tokens(low)
    return bool(
        (tokens & _AGY_3P_EXACT_TOKENS) or any(tok.startswith(("o1", "o3", "o4")) for tok in tokens)
    )


def is_codex_spark(model_key: str) -> bool:
    """Single-owner predicate for Codex Spark (`spark` / `bengalfox`) quota buckets."""
    low = model_key.strip().lower()
    return low != "codex-standard/*" and (
        low == "codex-spark/*" or bool(word_tokens(low) & CODEX_SPARK_TIER_TOKENS)
    )


@dataclass(frozen=True, slots=True)
class AntigravityAccountAdapter:
    """Adapter for Antigravity (`agy`) OAuth/API-key accounts."""

    harness: CanonicalHarness = "antigravity"
    short_name: str = "agy"
    default_subpath: tuple[str, ...] = (".gemini", "antigravity-cli")
    config_env_var: str | None = None
    shared_layout: SharedDirectoryLayout = SharedDirectoryLayout(
        local_dirs=("conversations", "brain"),
        shared_dirs=("builtin", "plugin_bin", "plugin_cli_shims", "plugin_data"),
        shared_files=(),
    )
    quota_characteristics: QuotaCharacteristics = QuotaCharacteristics(
        long_window_min_minutes=1440,
        burst_cooldown_default_seconds=60.0,
    )

    def default_model(
        self,
        config_dir: Path | None,
        *,
        default_dir: Path,
        is_default: bool,
        configured_providers: frozenset[str] = frozenset(),
        settings: Mapping[str, object] | None = None,
    ) -> str:
        _ = (config_dir, default_dir, is_default, configured_providers, settings)
        return "gemini-pro"

    def classify_family(self, effective_model: str) -> str:
        key = normalize_model_token(effective_model)
        if is_agy_third_party(key):
            return "Claude"
        tokens = word_tokens(key)
        if key == "antigravity-gemini/*" or "gemini" in tokens or "gemma" in tokens or not tokens:
            return "Gemini"
        return key.split("-", 1)[0].split("/", 1)[-1].capitalize() or "Gemini"


@dataclass(frozen=True, slots=True)
class CodexAccountAdapter:
    """Adapter for OpenAI Codex (`codex`) OAuth/API-key accounts."""

    harness: CanonicalHarness = "codex"
    short_name: str = "codex"
    default_subpath: tuple[str, ...] = (".codex",)
    config_env_var: str | None = "CODEX_HOME"
    shared_layout: SharedDirectoryLayout = SharedDirectoryLayout(
        local_dirs=("sessions", "archived_sessions"),
        shared_dirs=("skills", "rules", "memories", "memories_v2", "plugins", "packages"),
        shared_files=("AGENTS.md", "hooks.json", "herdr-agent-state.sh"),
    )
    quota_characteristics: QuotaCharacteristics = QuotaCharacteristics(
        long_window_min_minutes=1440,
        burst_cooldown_default_seconds=60.0,
    )

    def default_model(
        self,
        config_dir: Path | None,
        *,
        default_dir: Path,
        is_default: bool,
        configured_providers: frozenset[str] = frozenset(),
        settings: Mapping[str, object] | None = None,
    ) -> str:
        _ = (configured_providers, settings)
        if config_dir is not None:
            cfg_file = (
                config_dir / "config.toml"
                if ((config_dir / "config.toml").is_file() or is_default)
                else default_dir / "config.toml"
            )
            if cfg_file.is_file():
                with suppress(OSError, UnicodeError, tomllib.TOMLDecodeError):
                    raw_model = tomllib.loads(cfg_file.read_text(encoding="utf-8")).get("model")
                    if isinstance(raw_model, str) and raw_model.strip():
                        normalized = normalize_model_token(raw_model)
                        if normalized != "*":
                            return normalized
        return "codex-main"

    def classify_family(self, effective_model: str) -> str:
        return "Codex Spark" if is_codex_spark(normalize_model_token(effective_model)) else "Codex"


@dataclass(frozen=True, slots=True)
class ClaudeAccountAdapter:
    """Adapter for Anthropic Claude Code (`claude`) OAuth/API-key accounts."""

    harness: CanonicalHarness = "claude"
    short_name: str = "claude"
    default_subpath: tuple[str, ...] = (".claude",)
    config_env_var: str | None = "CLAUDE_CONFIG_DIR"
    shared_layout: SharedDirectoryLayout = SharedDirectoryLayout(
        local_dirs=(),
        shared_dirs=("skills", "hooks", "plugins", "agents", "commands"),
        shared_files=("CLAUDE.md",),
    )
    quota_characteristics: QuotaCharacteristics = QuotaCharacteristics(
        long_window_min_minutes=1440,
        burst_cooldown_default_seconds=60.0,
    )

    def default_model(
        self,
        config_dir: Path | None,
        *,
        default_dir: Path,
        is_default: bool,
        configured_providers: frozenset[str] = frozenset(),
        settings: Mapping[str, object] | None = None,
    ) -> str:
        _ = (config_dir, default_dir, configured_providers)
        raw_settings = settings if isinstance(settings, Mapping) else {}
        raw_env = raw_settings.get("env")
        cfg_env: Mapping[str, object] = raw_env if isinstance(raw_env, Mapping) else {}
        candidates = (
            cfg_env.get("ANTHROPIC_MODEL"),
            os.environ.get("ANTHROPIC_MODEL") if is_default else None,
            raw_settings.get("model"),
            cfg_env.get("ANTHROPIC_DEFAULT_MODEL"),
            os.environ.get("ANTHROPIC_DEFAULT_MODEL") if is_default else None,
        )
        for candidate in candidates:
            if isinstance(candidate, str) and candidate.strip():
                normalized = normalize_model_token(candidate)
                if normalized != "*":
                    return normalized
        return "claude-sonnet"

    def classify_family(self, effective_model: str) -> str:
        key = normalize_model_token(effective_model)
        tokens = word_tokens(key)
        if key == "claude-opus/*" or ("opus" in tokens and key != "opusplan"):
            return "Claude Opus"
        if key == "claude-haiku/*" or "haiku" in tokens:
            return "Claude Haiku"
        return "Claude Sonnet"


@dataclass(frozen=True, slots=True)
class PiAccountAdapter:
    """Adapter for Pi (`pi`) multi-provider OAuth/API-key accounts."""

    harness: CanonicalHarness = "pi"
    short_name: str = "pi"
    default_subpath: tuple[str, ...] = (".pi", "agent")
    config_env_var: str | None = "PI_CODING_AGENT_DIR"
    shared_layout: SharedDirectoryLayout = SharedDirectoryLayout(
        local_dirs=(),
        shared_dirs=("bin", "skills", "extensions", "prompts"),
        shared_files=("settings.json", "models.json", "models-store.json", "trust.json"),
    )
    quota_characteristics: QuotaCharacteristics = QuotaCharacteristics(
        long_window_min_minutes=1440,
        burst_cooldown_default_seconds=60.0,
    )

    def default_model(
        self,
        config_dir: Path | None,
        *,
        default_dir: Path,
        is_default: bool,
        configured_providers: frozenset[str] = frozenset(),
        settings: Mapping[str, object] | None = None,
    ) -> str:
        _ = (config_dir, default_dir, is_default)
        raw_settings = settings if isinstance(settings, Mapping) else {}
        def_prov = str(raw_settings.get("defaultProvider") or "").strip().lower()
        def_model = str(raw_settings.get("defaultModel") or "").strip()
        if def_prov and def_model:
            return normalize_model_token(f"{def_prov}/{def_model}")
        if def_prov:
            return f"{def_prov}/*"
        if "google-ai-ultra" in configured_providers or len(configured_providers) != 1:
            return "google-ai-ultra/*"
        return f"{next(iter(configured_providers))}/*"

    def classify_family(self, effective_model: str) -> str:
        key = normalize_model_token(effective_model)
        tokens = word_tokens(key)
        if key in ("google-ai-ultra/*", "pi-default/*") or key.startswith("google-ai-ultra/"):
            return "Google Ultra"
        if key.startswith("google-antigravity/"):
            return (
                "Google Antigravity Flash"
                if (tokens & GEMINI_FLASH_TIER_TOKENS)
                else "Google Antigravity Pro"
            )
        if key.startswith("google-gemini-cli/"):
            return "Gemini CLI Flash" if (tokens & GEMINI_FLASH_TIER_TOKENS) else "Gemini CLI Pro"
        if key.startswith("google/"):
            return "Google Flash" if (tokens & GEMINI_FLASH_TIER_TOKENS) else "Google Pro"
        if key.startswith("openai-codex/"):
            return "Codex Spark" if (tokens & CODEX_SPARK_TIER_TOKENS) else "Codex"
        if "/" in key:
            prefix = key.split("/", 1)[0].strip().lower()
            return PI_FAMILY_LABELS.get(prefix) or (prefix.capitalize() if prefix else "Default")
        if mapped := PI_FAMILY_LABELS.get(key):
            return mapped
        if "gemini" in tokens or "gemma" in tokens:
            return "Google Ultra"
        if "claude" in tokens:
            return "Claude"
        if "gpt" in tokens or any(tok.startswith(("o1", "o3", "o4")) for tok in tokens):
            return "GPT"
        return key.split("-", 1)[0].capitalize() if (key and key != "*") else "Default"


_ADAPTERS: dict[CanonicalHarness, HarnessAccountAdapter] = {
    "antigravity": AntigravityAccountAdapter(),
    "codex": CodexAccountAdapter(),
    "claude": ClaudeAccountAdapter(),
    "pi": PiAccountAdapter(),
}


def canonical_harness_or_none(harness_key: str) -> CanonicalHarness | None:
    """Normalize a harness name or alias (`agy`, `claude_code`, etc.) to a canonical key."""
    normalized = normalize_budget_harness_key(harness_key)
    if normalized in _ADAPTERS:
        return normalized  # type: ignore[return-value]
    return None


def adapter_for_harness(harness_key: str) -> HarnessAccountAdapter:
    """Return the symmetric `HarnessAccountAdapter` for `harness_key`, raising `KeyError` if unknown."""
    canonical = canonical_harness_or_none(harness_key)
    if canonical is None:
        raise KeyError(f"Unsupported account profile harness: {harness_key!r}")
    return _ADAPTERS[canonical]


def short_harness_name(harness_key: str) -> str:
    """Return the concise CLI/display harness prefix (`agy`, `codex`, `claude`, `pi`)."""
    canonical = canonical_harness_or_none(harness_key)
    return _SHORT_NAMES[canonical] if canonical is not None else harness_key.strip().lower()
