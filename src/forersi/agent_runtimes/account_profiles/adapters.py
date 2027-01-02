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
from collections.abc import Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path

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
    local_dirs: tuple[str, ...]
    shared_dirs: tuple[str, ...]
    shared_files: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class QuotaCharacteristics:
    long_window_min_minutes: int = 1440
    burst_cooldown_default_seconds: float = 60.0


type _DefaultModelFn = Callable[
    [Path | None, Path, bool, frozenset[str], Mapping[str, object] | None], str
]


@dataclass(frozen=True, slots=True)
class HarnessAccountAdapter:
    """Symmetric per-harness contract shared by `profile_store`, `quota_ledger`, and `account_pool`."""

    harness: CanonicalHarness
    short_name: str
    default_subpath: tuple[str, ...]
    config_env_var: str | None
    shared_layout: SharedDirectoryLayout
    _default_model_fn: _DefaultModelFn
    _classify_family_fn: Callable[[str], str]
    quota_characteristics: QuotaCharacteristics = QuotaCharacteristics()

    def default_model(
        self,
        config_dir: Path | None,
        *,
        default_dir: Path,
        is_default: bool,
        configured_providers: frozenset[str] = frozenset(),
        settings: Mapping[str, object] | None = None,
    ) -> str:
        return self._default_model_fn(
            config_dir, default_dir, is_default, configured_providers, settings
        )

    def classify_family(self, effective_model: str) -> str:
        return self._classify_family_fn(effective_model)


def word_tokens(text: str) -> set[str]:
    return set(_WORD_RE.findall(text.lower()))


def normalize_model_token(model: str | None) -> str:
    cleaned = (model or "").strip().lower().removesuffix("[1m]").strip()
    return _THINKING_SUFFIX_RE.sub("", cleaned).strip() or "*"


def is_agy_third_party(model_key: str) -> bool:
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
    low = model_key.strip().lower()
    return low != "codex-standard/*" and (
        low == "codex-spark/*" or bool(word_tokens(low) & CODEX_SPARK_TIER_TOKENS)
    )


def _agy_classify_family(effective_model: str) -> str:
    key = normalize_model_token(effective_model)
    if is_agy_third_party(key):
        return "Claude"
    tokens = word_tokens(key)
    if key == "antigravity-gemini/*" or "gemini" in tokens or "gemma" in tokens or not tokens:
        return "Gemini"
    return key.split("-", 1)[0].split("/", 1)[-1].capitalize() or "Gemini"


def _codex_default_model(
    config_dir: Path | None,
    default_dir: Path,
    is_default: bool,
    _providers: frozenset[str],
    _settings: Mapping[str, object] | None,
) -> str:
    if config_dir is not None:
        cfg = (
            config_dir / "config.toml"
            if ((config_dir / "config.toml").is_file() or is_default)
            else default_dir / "config.toml"
        )
        if cfg.is_file():
            with suppress(OSError, UnicodeError, tomllib.TOMLDecodeError):
                raw_model = tomllib.loads(cfg.read_text(encoding="utf-8")).get("model")
                if (
                    isinstance(raw_model, str)
                    and raw_model.strip()
                    and (norm := normalize_model_token(raw_model)) != "*"
                ):
                    return norm
    return "codex-main"


def _claude_default_model(
    _config_dir: Path | None,
    _default_dir: Path,
    is_default: bool,
    _providers: frozenset[str],
    settings: Mapping[str, object] | None,
) -> str:
    raw_settings = settings if isinstance(settings, Mapping) else {}
    cfg_env: Mapping[str, object] = (
        raw_env if isinstance(raw_env := raw_settings.get("env"), Mapping) else {}
    )
    for candidate in (
        cfg_env.get("ANTHROPIC_MODEL"),
        os.environ.get("ANTHROPIC_MODEL") if is_default else None,
        raw_settings.get("model"),
        cfg_env.get("ANTHROPIC_DEFAULT_MODEL"),
        os.environ.get("ANTHROPIC_DEFAULT_MODEL") if is_default else None,
    ):
        if (
            isinstance(candidate, str)
            and candidate.strip()
            and (norm := normalize_model_token(candidate)) != "*"
        ):
            return norm
    return "claude-sonnet"


def _claude_classify_family(effective_model: str) -> str:
    key = normalize_model_token(effective_model)
    tokens = word_tokens(key)
    if key == "claude-opus/*" or ("opus" in tokens and key != "opusplan"):
        return "Claude Opus"
    if key == "claude-haiku/*" or "haiku" in tokens:
        return "Claude Haiku"
    return "Claude Sonnet"


def _pi_default_model(
    _config_dir: Path | None,
    _default_dir: Path,
    _is_default: bool,
    configured_providers: frozenset[str],
    settings: Mapping[str, object] | None,
) -> str:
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


def _pi_classify_family(effective_model: str) -> str:
    key = normalize_model_token(effective_model)
    tokens = word_tokens(key)
    if key in ("google-ai-ultra/*", "pi-default/*") or key.startswith("google-ai-ultra/"):
        return "Google Ultra"
    for prefix, base in (
        ("google-antigravity/", "Google Antigravity"),
        ("google-gemini-cli/", "Gemini CLI"),
        ("google/", "Google"),
    ):
        if key.startswith(prefix):
            return f"{base} Flash" if (tokens & GEMINI_FLASH_TIER_TOKENS) else f"{base} Pro"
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
    "antigravity": HarnessAccountAdapter(
        "antigravity",
        "agy",
        (".gemini", "antigravity-cli"),
        None,
        SharedDirectoryLayout(
            ("conversations", "brain"),
            ("builtin", "plugin_bin", "plugin_cli_shims", "plugin_data"),
            (),
        ),
        lambda *_args: "gemini-pro",
        _agy_classify_family,
    ),
    "codex": HarnessAccountAdapter(
        "codex",
        "codex",
        (".codex",),
        "CODEX_HOME",
        SharedDirectoryLayout(
            ("sessions", "archived_sessions"),
            ("skills", "rules", "memories", "memories_v2", "plugins", "packages"),
            ("AGENTS.md", "hooks.json", "herdr-agent-state.sh"),
        ),
        _codex_default_model,
        lambda m: "Codex Spark" if is_codex_spark(normalize_model_token(m)) else "Codex",
    ),
    "claude": HarnessAccountAdapter(
        "claude",
        "claude",
        (".claude",),
        "CLAUDE_CONFIG_DIR",
        SharedDirectoryLayout(
            (), ("skills", "hooks", "plugins", "agents", "commands"), ("CLAUDE.md",)
        ),
        _claude_default_model,
        _claude_classify_family,
    ),
    "pi": HarnessAccountAdapter(
        "pi",
        "pi",
        (".pi", "agent"),
        "PI_CODING_AGENT_DIR",
        SharedDirectoryLayout(
            (),
            ("bin", "skills", "extensions", "prompts"),
            ("settings.json", "models.json", "models-store.json", "trust.json"),
        ),
        _pi_default_model,
        _pi_classify_family,
    ),
}


def canonical_harness_or_none(harness_key: str) -> CanonicalHarness | None:
    normalized = normalize_budget_harness_key(harness_key)
    for harness in HARNESS_ORDER:
        if normalized == harness:
            return harness
    return None


def adapter_for_harness(harness_key: str) -> HarnessAccountAdapter:
    if (canonical := canonical_harness_or_none(harness_key)) is None:
        raise KeyError(f"Unsupported account profile harness: {harness_key!r}")
    return _ADAPTERS[canonical]


def short_harness_name(harness_key: str) -> str:
    canonical = canonical_harness_or_none(harness_key)
    return _SHORT_NAMES[canonical] if canonical is not None else harness_key.strip().lower()
