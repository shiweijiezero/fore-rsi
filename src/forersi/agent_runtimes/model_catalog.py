# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Declarative single-source-of-truth catalog of known models, pricing, context windows, and metadata.

Unifies all built-in model tables previously duplicated across pricing, context-window sizing,
Antigravity effort families, Claude `[1m]` opt-in slugs, account quota families, and TUI badges.
Pricing lookup uses strict exact matching followed by safe release-tag boundary matching only
(never matching across `.` version separators, minor-version digits, or distinct tier suffixes),
keeping built-in entries from mispricing unknown siblings or hijacking local `~/.pi/agent/models.json`.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal

__all__ = [
    "AGY_DISPLAY_NAME_ALIASES",
    "AGY_STANDALONE_BUILTIN_MODELS",
    "AGY_SUFFIXED_EFFORT_FAMILIES",
    "CLAUDE_EXTRA_USAGE_1M_OPT_IN_SLUGS",
    "CLAUDE_SUBSCRIPTION_1M_OPT_IN_SLUGS",
    "GOOGLE_AI_ULTRA_MODELS",
    "MODEL_BADGE_ALIASES",
    "MODEL_CATALOG",
    "MODEL_PRICING",
    "QUOTA_FAMILY_MODEL_SLUGS",
    "SHORTHAND_MODEL_ALIASES",
    "UNPRICED_MODEL_PREFIXES",
    "ModelPricing",
    "ModelSpec",
    "PricingTier",
    "infer_model_context_capacity",
    "is_safe_release_suffix",
    "lookup_boundary_model_spec",
    "lookup_exact_model_spec",
    "normalize_model_slug",
]

BEDROCK_REGION_PREFIX_RE = re.compile(r"^(?:global|us-gov|us|eu|apac|ap|au|ca|in|jp|sa)\.")
CLAUDE_DOT_VERSION_RE = re.compile(r"^(claude-(?:opus|sonnet|haiku|fable|mythos)-\d+)\.(\d+)")
DATE_OR_BEDROCK_SUFFIX_RE = re.compile(r"(?:@|-)\d{8}(?:-v\d+)?$")
CLAUDE_BEDROCK_REV_RE = re.compile(r"^(claude-.+)-v\d+$")

# Only pure release-channel, preview, or dated-snapshot tags may inherit a base model's USD price.
# Dot extensions (e.g. `gpt-5.7`), single-digit minor versions (e.g. `claude-opus-4-9`), and
# distinct pricing tiers (e.g. `-mini`, `-nano`, `-pro`, `-spark`, `-fast`) are strictly rejected.
_SAFE_RELEASE_SEGMENT = (
    r"(?:preview|latest|exp|experimental|beta|alpha|stable|rc\d*|v\d+"
    r"|\d{4}-\d{2}-\d{2}|\d{8}|(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01]))"
)
_SAFE_RELEASE_SUFFIX_RE = re.compile(rf"^{_SAFE_RELEASE_SEGMENT}(?:-{_SAFE_RELEASE_SEGMENT})*$")

_AGY_FOUR_EFFORTS: frozenset[str] = frozenset({"low", "medium", "high", "xhigh"})
_AGY_THREE_EFFORTS: frozenset[str] = frozenset({"low", "medium", "high"})

_VENDOR_PREFIXES: tuple[str, ...] = (
    "anthropic.",
    "openai.",
    "google.",
    "meta.",
    "deepseek.",
    "qwen.",
    "moonshotai.",
    "moonshot.",
    "amazon.",
    "minimax.",
    "mistral.",
    "nvidia.",
    "xai.",
    "zai.",
)


@dataclass(frozen=True, slots=True)
class PricingTier:
    """Long-context per-1M-token USD rate tier activated when prompt size exceeds `input_tokens_above`."""

    input_tokens_above: int
    input: float
    output: float
    cache_read: float | None = None
    cache_write: float = 0.0
    cache_write_1h: float = 0.0


@dataclass(frozen=True, slots=True)
class ModelPricing:
    """Per-1M-token USD rates (`input` is uncached non-write input) with optional long-context `tiers`."""

    input: float
    output: float
    cache_read: float | None = None
    cache_write: float = 0.0
    tiers: tuple[PricingTier, ...] = ()
    cache_write_1h: float = 0.0

    def _select_tier(self, prompt_tokens: int) -> ModelPricing | PricingTier:
        selected: ModelPricing | PricingTier = self
        highest_threshold = -1
        for tier in self.tiers:
            if (
                prompt_tokens > tier.input_tokens_above
                and tier.input_tokens_above > highest_threshold
            ):
                selected = tier
                highest_threshold = tier.input_tokens_above
        return selected

    def rate_for_input(self, total_input_tokens: int) -> tuple[float, float, float | None, float]:
        """Return `(input, output, cache_read, cache_write)` per-1M USD rates for `total_input_tokens`."""
        selected = self._select_tier(total_input_tokens)
        return (selected.input, selected.output, selected.cache_read, selected.cache_write)

    def rates_with_cache_ttl(
        self,
        prompt_tokens: int,
    ) -> tuple[float, float, float | None, float, float]:
        """Return `(input, output, cache_read, cache_write_5m, cache_write_1h)` per-1M USD rates."""
        selected = self._select_tier(prompt_tokens)
        return (
            selected.input,
            selected.output,
            selected.cache_read,
            selected.cache_write,
            selected.cache_write_1h,
        )


@dataclass(frozen=True, slots=True)
class ModelSpec:
    """Declarative specification for one canonical model slug."""

    slug: str
    vendor: str
    context_window: int | None = None
    pricing: ModelPricing | None = None
    unpriced: bool = False
    shorthand_aliases: tuple[str, ...] = ()
    display_aliases: tuple[str, ...] = ()
    badge: str | None = None
    badge_aliases: tuple[tuple[str, str], ...] = ()
    agy_efforts: frozenset[str] = frozenset()
    agy_standalone: bool = False
    claude_1m_opt_in: Literal["subscription", "extra_usage"] | None = None
    quota_families: tuple[tuple[str, str, str | None], ...] = ()
    google_ai_ultra: bool = False


def _claude_pricing(
    input_rate: float,
    output_rate: float,
    cache_read: float,
    *,
    tiers: tuple[PricingTier, ...] = (),
) -> ModelPricing:
    """Build Anthropic `ModelPricing` with 5m (1.25x) and 1h (2.0x) prompt-cache write rates."""
    return ModelPricing(
        input=input_rate,
        output=output_rate,
        cache_read=cache_read,
        cache_write=round(input_rate * 1.25, 6),
        cache_write_1h=round(input_rate * 2.0, 6),
        tiers=tiers,
    )


# ------------------------------------------------------------------
# Declarative model catalog (single source of truth)
# ------------------------------------------------------------------

MODEL_CATALOG: tuple[ModelSpec, ...] = (
    # ---------------- OpenAI ----------------
    ModelSpec(
        "gpt-6.3-astra",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(8.0, 40.0, 0.4, 10.0, (PricingTier(272_000, 16.0, 60.0, 0.8, 20.0),)),
    ),
    ModelSpec(
        "gpt-6.2-astra",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(8.0, 40.0, 0.4, 10.0, (PricingTier(272_000, 16.0, 60.0, 0.8, 20.0),)),
    ),
    ModelSpec(
        "gpt-6.2-sol",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(2.0, 10.0, 0.1, 2.5, (PricingTier(272_000, 4.0, 15.0, 0.2, 5.0),)),
    ),
    ModelSpec(
        "gpt-6.1-sol",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(2.0, 10.0, 0.1, 2.5, (PricingTier(272_000, 4.0, 15.0, 0.2, 5.0),)),
    ),
    ModelSpec(
        "gpt-6.1-terra",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(1.0, 5.0, 0.05, 1.25, (PricingTier(272_000, 2.0, 7.5, 0.1, 2.5),)),
    ),
    ModelSpec(
        "gpt-6-astra",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(10.0, 50.0, 1.0, 12.5, (PricingTier(272_000, 20.0, 75.0, 2.0, 25.0),)),
    ),
    ModelSpec(
        "gpt-6-cyber",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(20.0, 100.0, 2.0, 25.0),
    ),
    ModelSpec(
        "gpt-6-luna",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(0.1, 0.5, 0.01, 0.125, (PricingTier(272_000, 0.2, 0.75, 0.02, 0.25),)),
    ),
    ModelSpec(
        "gpt-6-sol",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(2.0, 10.0, 0.2, 2.5, (PricingTier(272_000, 4.0, 15.0, 0.4, 5.0),)),
    ),
    ModelSpec(
        "gpt-5.6-cyber",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(12.5, 75.0, 1.25, 15.625),
    ),
    ModelSpec(
        "gpt-5.6-luna",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(0.2, 1.2, 0.02, 0.25, (PricingTier(272_000, 0.4, 1.8, 0.04, 0.5),)),
    ),
    ModelSpec(
        "gpt-5.6-sol",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(4.0, 20.0, 0.4, 5.0, (PricingTier(272_000, 8.0, 30.0, 0.8, 10.0),)),
    ),
    ModelSpec(
        "gpt-5.6-terra",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(2.0, 12.0, 0.2, 2.5, (PricingTier(272_000, 4.0, 18.0, 0.4, 5.0),)),
    ),
    ModelSpec(
        "gpt-5.5-pro",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(30.0, 180.0, tiers=(PricingTier(272_000, 60.0, 270.0),)),
    ),
    ModelSpec(
        "gpt-5.5",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(5.0, 30.0, 0.5, tiers=(PricingTier(272_000, 10.0, 45.0, 1.0),)),
    ),
    ModelSpec(
        "gpt-5.4-pro",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(30.0, 180.0, tiers=(PricingTier(272_000, 60.0, 270.0),)),
    ),
    ModelSpec(
        "gpt-5.4-mini",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(0.75, 4.5, 0.075),
    ),
    ModelSpec(
        "gpt-5.4-nano",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(0.2, 1.25, 0.02),
    ),
    ModelSpec(
        "gpt-5.4-codex",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(2.5, 15.0, 0.25, tiers=(PricingTier(272_000, 5.0, 22.5, 0.5),)),
    ),
    ModelSpec(
        "gpt-5.4",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(2.5, 15.0, 0.25, tiers=(PricingTier(272_000, 5.0, 22.5, 0.5),)),
        quota_families=(
            ("codex", "Codex", "gpt-5.4"),
            ("pi", "Codex", "openai-codex/gpt-5.4"),
        ),
    ),
    ModelSpec(
        "gpt-5.3-codex-spark",
        "openai",
        context_window=128_000,
        pricing=None,
        unpriced=True,
        quota_families=(
            ("codex", "Codex Spark", "gpt-5.3-codex-spark"),
            ("pi", "Codex Spark", "openai-codex/gpt-5.3-codex-spark"),
        ),
    ),
    ModelSpec(
        "gpt-5.3-codex",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(1.75, 14.0, 0.175),
    ),
    ModelSpec(
        "gpt-5.2-pro",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(21.0, 168.0),
    ),
    ModelSpec(
        "gpt-5.2-codex",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(1.75, 14.0, 0.175),
    ),
    ModelSpec(
        "gpt-5.2",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(1.75, 14.0, 0.175),
    ),
    ModelSpec(
        "gpt-5.1-codex-max",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(1.25, 10.0, 0.125),
    ),
    ModelSpec(
        "gpt-5.1-codex-mini",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(0.25, 2.0, 0.025),
    ),
    ModelSpec(
        "gpt-5.1-codex",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(1.25, 10.0, 0.125),
    ),
    ModelSpec(
        "gpt-5.1",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(1.25, 10.0, 0.125),
    ),
    ModelSpec(
        "gpt-5-pro",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(15.0, 120.0),
    ),
    ModelSpec(
        "gpt-5-mini",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(0.25, 2.0, 0.025),
    ),
    ModelSpec(
        "gpt-5-nano",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(0.05, 0.4, 0.005),
    ),
    ModelSpec(
        "gpt-5-codex",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(1.25, 10.0, 0.125),
    ),
    ModelSpec(
        "gpt-5-chat",
        "openai",
        context_window=128_000,
        pricing=ModelPricing(1.25, 10.0, 0.125),
    ),
    ModelSpec(
        "gpt-5",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(1.25, 10.0, 0.125),
    ),
    ModelSpec(
        "gpt-daybreak-blue",
        "openai",
        context_window=1_050_000,
        pricing=ModelPricing(4.0, 20.0, 0.4, 5.0, (PricingTier(272_000, 8.0, 30.0, 0.8, 10.0),)),
    ),
    ModelSpec(
        "gpt-daybreak-red",
        "openai",
        context_window=372_000,
        pricing=ModelPricing(12.5, 75.0, 1.25, 15.625),
    ),
    ModelSpec(
        "chat-latest",
        "openai",
        context_window=400_000,
        pricing=ModelPricing(5.0, 30.0, 0.5),
    ),
    ModelSpec(
        "gpt-4.1-mini",
        "openai",
        context_window=1_047_576,
        pricing=ModelPricing(0.4, 1.6, 0.1),
    ),
    ModelSpec(
        "gpt-4.1-nano",
        "openai",
        context_window=1_047_576,
        pricing=ModelPricing(0.1, 0.4, 0.025),
    ),
    ModelSpec(
        "gpt-4.1",
        "openai",
        context_window=1_047_576,
        pricing=ModelPricing(2.0, 8.0, 0.5),
    ),
    ModelSpec(
        "gpt-4o-mini",
        "openai",
        context_window=128_000,
        pricing=ModelPricing(0.15, 0.6, 0.075),
    ),
    ModelSpec(
        "gpt-4o",
        "openai",
        context_window=128_000,
        pricing=ModelPricing(2.5, 10.0, 1.25),
    ),
    ModelSpec(
        "gpt-4-turbo",
        "openai",
        context_window=128_000,
        pricing=ModelPricing(10.0, 30.0),
    ),
    ModelSpec(
        "gpt-4-32k",
        "openai",
        context_window=32_768,
        pricing=ModelPricing(60.0, 120.0),
    ),
    ModelSpec(
        "gpt-4",
        "openai",
        context_window=8_192,
        pricing=ModelPricing(30.0, 60.0),
    ),
    ModelSpec(
        "o3-pro",
        "openai",
        context_window=200_000,
        pricing=ModelPricing(20.0, 80.0),
    ),
    ModelSpec(
        "o3-mini",
        "openai",
        context_window=200_000,
        pricing=ModelPricing(1.1, 4.4, 0.55),
    ),
    ModelSpec(
        "o3",
        "openai",
        context_window=200_000,
        pricing=ModelPricing(2.0, 8.0, 0.5),
    ),
    ModelSpec(
        "o4-mini",
        "openai",
        context_window=200_000,
        pricing=ModelPricing(1.1, 4.4, 0.275),
    ),
    ModelSpec(
        "o1-pro",
        "openai",
        context_window=200_000,
        pricing=ModelPricing(150.0, 600.0),
    ),
    ModelSpec(
        "o1-mini",
        "openai",
        context_window=200_000,
        pricing=ModelPricing(1.1, 4.4, 0.55),
    ),
    ModelSpec(
        "o1",
        "openai",
        context_window=200_000,
        pricing=ModelPricing(15.0, 60.0, 7.5),
    ),
    ModelSpec(
        "codex-mini",
        "openai",
        context_window=200_000,
        pricing=ModelPricing(1.5, 6.0, 0.375),
    ),
    ModelSpec(
        "gpt-oss-120b",
        "openai",
        context_window=131_072,
        pricing=ModelPricing(0.25, 0.69),
    ),
    ModelSpec(
        "gpt-oss-20b",
        "openai",
        context_window=131_072,
        pricing=ModelPricing(0.1, 0.5),
    ),
    # ---------------- Anthropic Claude ----------------
    ModelSpec(
        "claude-fable-5-2",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(8.0, 40.0, 0.2),
    ),
    ModelSpec(
        "claude-fable-5-1",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(10.0, 50.0, 0.25),
    ),
    ModelSpec(
        "claude-fable-5",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(10.0, 50.0, 1.0),
    ),
    ModelSpec(
        "fable-5-2",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(8.0, 40.0, 0.2),
    ),
    ModelSpec(
        "fable-5-1",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(10.0, 50.0, 0.25),
    ),
    ModelSpec(
        "fable-5",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(10.0, 50.0, 1.0),
    ),
    ModelSpec(
        "claude-opus-5-5",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(4.0, 20.0, 0.2),
        display_aliases=("claude opus 5.5", "claude opus 5-5", "claude-opus-5.5"),
        agy_efforts=_AGY_THREE_EFFORTS,
        quota_families=(("agy", "Claude", "claude-opus-5-5"),),
    ),
    ModelSpec(
        "claude-opus-5",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(5.0, 25.0, 0.5),
    ),
    ModelSpec(
        "claude-opus-4-8",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(5.0, 25.0, 0.5),
    ),
    ModelSpec(
        "claude-opus-4-7",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(5.0, 25.0, 0.5),
    ),
    ModelSpec(
        "claude-opus-4-6",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(5.0, 25.0, 0.5),
        shorthand_aliases=("opus", "opusplan"),
        badge="opus-4.6",
        badge_aliases=(("claude-4.6-opus", "opus-4.6"),),
        claude_1m_opt_in="subscription",
        quota_families=(("claude", "Claude Opus", "claude-opus-4-6"),),
    ),
    ModelSpec(
        "claude-opus-4-5",
        "anthropic",
        context_window=200_000,
        pricing=_claude_pricing(5.0, 25.0, 0.5),
    ),
    ModelSpec(
        "claude-opus-4-1",
        "anthropic",
        context_window=200_000,
        pricing=_claude_pricing(15.0, 75.0, 1.5),
    ),
    ModelSpec(
        "claude-opus-4",
        "anthropic",
        context_window=200_000,
        pricing=_claude_pricing(15.0, 75.0, 1.5),
    ),
    ModelSpec(
        "claude-sonnet-5-5",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(2.0, 10.0, 0.1),
        display_aliases=("claude sonnet 5.5", "claude sonnet 5-5", "claude-sonnet-5.5"),
        agy_efforts=_AGY_THREE_EFFORTS,
        quota_families=(("agy", "Claude", "claude-sonnet-5-5"),),
    ),
    ModelSpec(
        "claude-sonnet-5",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(2.0, 10.0, 0.2),
    ),
    ModelSpec(
        "claude-sonnet-4-6",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(3.0, 15.0, 0.3),
        badge="sonnet-4.6",
        badge_aliases=(("claude-4.6-sonnet", "sonnet-4.6"),),
        claude_1m_opt_in="extra_usage",
        quota_families=(("claude", "Claude Sonnet", "claude-sonnet-4-6"),),
    ),
    ModelSpec(
        "claude-sonnet-4-5",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(3.0, 15.0, 0.3),
        claude_1m_opt_in="extra_usage",
    ),
    ModelSpec(
        "claude-sonnet-4",
        "anthropic",
        context_window=200_000,
        pricing=_claude_pricing(3.0, 15.0, 0.3),
        shorthand_aliases=("sonnet",),
    ),
    ModelSpec(
        "claude-haiku-5-5",
        "anthropic",
        context_window=1_000_000,
        pricing=_claude_pricing(
            0.1,
            0.5,
            0.01,
            tiers=(PricingTier(100_000, 0.5, 2.5, 0.05, 0.625, 1.0),),
        ),
    ),
    ModelSpec(
        "claude-haiku-4-5",
        "anthropic",
        context_window=200_000,
        pricing=_claude_pricing(1.0, 5.0, 0.1),
        shorthand_aliases=("haiku",),
        badge="haiku-4.5",
        quota_families=(("claude", "Claude Haiku", "claude-haiku-4-5"),),
    ),
    ModelSpec(
        "claude-haiku-3-5",
        "anthropic",
        context_window=200_000,
        pricing=_claude_pricing(0.8, 4.0, 0.08),
    ),
    ModelSpec(
        "claude-3-7-sonnet",
        "anthropic",
        context_window=200_000,
        pricing=_claude_pricing(3.0, 15.0, 0.3),
    ),
    ModelSpec(
        "claude-3-5-sonnet",
        "anthropic",
        context_window=200_000,
        pricing=_claude_pricing(3.0, 15.0, 0.3),
    ),
    ModelSpec(
        "claude-3-5-haiku",
        "anthropic",
        context_window=200_000,
        pricing=_claude_pricing(0.8, 4.0, 0.08),
    ),
    # ---------------- Google Gemini & Gemma ----------------
    ModelSpec(
        "gemini-pro-orchestrator-neon",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(3.0, 15.0, 0.15),
        display_aliases=(
            "orchestrator neon",
            "orchestrator (neon)",
            "gemini pro orchestrator neon",
        ),
        agy_standalone=True,
    ),
    ModelSpec(
        "gemini-pro-orchestrator",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(4.0, 20.0, 0.2),
        display_aliases=(
            "orchestrator carbon",
            "orchestrator (carbon)",
            "orchestrator",
            "gemini pro orchestrator",
        ),
        agy_standalone=True,
    ),
    ModelSpec(
        "gemini-4-neon",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(3.0, 15.0, 0.15),
        display_aliases=("gemini neon", "gemini 4 neon"),
        badge="neon",
        agy_efforts=_AGY_FOUR_EFFORTS,
        quota_families=(
            ("agy", "Gemini", "gemini-4-neon"),
            ("pi", "Google Ultra", "google-ai-ultra/gemini-4-neon"),
        ),
        google_ai_ultra=True,
    ),
    ModelSpec(
        "gemini-4-carbon",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(4.0, 20.0, 0.2),
        display_aliases=("gemini carbon", "gemini 4 carbon"),
        badge="carbon",
        agy_efforts=_AGY_THREE_EFFORTS,
        quota_families=(
            ("agy", "Gemini", "gemini-4-carbon"),
            ("pi", "Google Ultra", "google-ai-ultra/gemini-4-carbon"),
        ),
        google_ai_ultra=True,
    ),
    ModelSpec(
        "gemini-4-hydrogen",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(1.5, 7.5, 0.075),
        display_aliases=("gemini hydrogen", "gemini 4 hydrogen"),
        badge="hydrogen",
        agy_efforts=_AGY_FOUR_EFFORTS,
        quota_families=(("agy", "Gemini", "gemini-4-hydrogen"),),
        google_ai_ultra=True,
    ),
    ModelSpec(
        "gemini-4-argon",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(4.0, 20.0, 0.2),
    ),
    ModelSpec(
        "gemini-helium",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(1.5, 7.5, 0.075),
        display_aliases=("gemini helium", "gemini 4 helium"),
        agy_efforts=_AGY_FOUR_EFFORTS,
        quota_families=(("agy", "Gemini", "gemini-helium"),),
    ),
    ModelSpec(
        "gemini-3.8-flash",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(0.75, 3.75, 0.075),
    ),
    ModelSpec(
        "gemini-3.7-flash",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(0.75, 3.75, 0.075),
    ),
    ModelSpec(
        "gemini-3.6-flash",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(0.75, 3.75, 0.075),
    ),
    ModelSpec(
        "gemini-3.5-flash-lite",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(0.3, 2.5, 0.03),
        agy_standalone=True,
        google_ai_ultra=True,
    ),
    ModelSpec(
        "gemini-3.5-flash",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(1.5, 9.0, 0.15),
        agy_standalone=True,
    ),
    ModelSpec(
        "gemini-3.1-flash-lite",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(0.25, 1.5, 0.025),
        agy_standalone=True,
    ),
    ModelSpec(
        "gemini-3.1-pro",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(2.0, 12.0, 0.2, tiers=(PricingTier(200_000, 4.0, 18.0, 0.4),)),
        badge_aliases=(("gemini-3.1-pro-preview", "gemini-3.1-pro"),),
        agy_standalone=True,
        quota_families=(
            ("agy", "Gemini", "gemini-3.1-pro"),
            ("pi", "Google Pro", "google/gemini-3.1-pro-preview"),
        ),
    ),
    ModelSpec(
        "gemini-3-pro-image",
        "google",
        context_window=65_536,
    ),
    ModelSpec(
        "gemini-3-flash",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(0.5, 3.0, 0.05),
        badge_aliases=(("gemini-3-flash-preview", "gemini-3-flash"),),
        agy_standalone=True,
        quota_families=(("pi", "Google Flash", "google/gemini-3-flash-preview"),),
    ),
    ModelSpec(
        "gemini-3-pro",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(2.0, 12.0, 0.2, tiers=(PricingTier(200_000, 4.0, 18.0, 0.4),)),
        agy_standalone=True,
    ),
    ModelSpec(
        "gemini-2.5-computer-use",
        "google",
        context_window=128_000,
    ),
    ModelSpec(
        "gemini-2.5-flash-lite",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(0.1, 0.4, 0.01),
        agy_standalone=True,
    ),
    ModelSpec(
        "gemini-2.5-flash",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(0.3, 2.5, 0.03),
        agy_standalone=True,
        quota_families=(
            ("pi", "Gemini CLI Flash", "google-gemini-cli/gemini-2.5-flash"),
            ("pi", "Google Antigravity Flash", "google-antigravity/gemini-2.5-flash"),
        ),
    ),
    ModelSpec(
        "gemini-2.5-pro",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(1.25, 10.0, 0.125, tiers=(PricingTier(200_000, 2.5, 15.0, 0.25),)),
        agy_standalone=True,
        quota_families=(
            ("pi", "Gemini CLI Pro", "google-gemini-cli/gemini-2.5-pro"),
            ("pi", "Google Antigravity Pro", "google-antigravity/gemini-2.5-pro"),
        ),
    ),
    ModelSpec(
        "gemini-flash-lite",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(0.25, 1.5, 0.025),
    ),
    ModelSpec(
        "gemini-flash",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(1.5, 9.0, 0.15),
    ),
    ModelSpec(
        "gemini-pro",
        "google",
        context_window=1_048_576,
        pricing=ModelPricing(2.0, 12.0, 0.2, tiers=(PricingTier(200_000, 4.0, 18.0, 0.4),)),
    ),
    ModelSpec("gemma-4-31b", "google", context_window=262_144, pricing=ModelPricing(0.14, 0.4)),
    ModelSpec("gemma-4-26b", "google", context_window=262_144, pricing=ModelPricing(0.13, 0.4)),
    ModelSpec("gemma-3-27b", "google", context_window=131_072, pricing=ModelPricing(0.08, 0.16)),
    ModelSpec("gemma-3-12b", "google", context_window=131_072, pricing=ModelPricing(0.05, 0.15)),
    ModelSpec("gemma-3-4b", "google", context_window=131_072, pricing=ModelPricing(0.05, 0.1)),
    # ---------------- xAI Grok ----------------
    ModelSpec(
        "grok-4.7",
        "xai",
        context_window=500_000,
        pricing=ModelPricing(2.0, 6.0, 0.5, tiers=(PricingTier(200_000, 4.0, 12.0, 1.0),)),
    ),
    ModelSpec(
        "grok-4.6",
        "xai",
        context_window=500_000,
        pricing=ModelPricing(2.0, 6.0, 0.5, tiers=(PricingTier(200_000, 4.0, 12.0, 1.0),)),
    ),
    ModelSpec(
        "grok-4.5",
        "xai",
        context_window=500_000,
        pricing=ModelPricing(2.0, 6.0, 0.3, tiers=(PricingTier(200_000, 4.0, 12.0, 0.6),)),
    ),
    ModelSpec(
        "grok-4.3",
        "xai",
        context_window=1_000_000,
        pricing=ModelPricing(1.25, 2.5, 0.2, tiers=(PricingTier(200_000, 2.5, 5.0, 0.4),)),
    ),
    ModelSpec("grok-4.20", "xai", context_window=2_000_000),
    ModelSpec("grok-4", "xai", context_window=256_000, pricing=ModelPricing(3.0, 15.0, 0.75)),
    ModelSpec("grok-3", "xai", context_window=256_000, pricing=ModelPricing(3.0, 15.0, 0.75)),
    # ---------------- DeepSeek ----------------
    ModelSpec(
        "deepseek-v4.1-flash",
        "deepseek",
        context_window=1_000_000,
        pricing=ModelPricing(0.3, 1.2, 0.03),
    ),
    ModelSpec(
        "deepseek-v4-flash",
        "deepseek",
        context_window=1_000_000,
        pricing=ModelPricing(0.14, 0.28, 0.014),
    ),
    ModelSpec(
        "deepseek-v4-pro-0813",
        "deepseek",
        context_window=1_000_000,
        pricing=ModelPricing(1.32, 3.96, 0.132),
    ),
    ModelSpec(
        "deepseek-v4-pro",
        "deepseek",
        context_window=1_000_000,
        pricing=ModelPricing(0.435, 0.87, 0.003625),
    ),
    ModelSpec(
        "deepseek-v3.2",
        "deepseek",
        context_window=163_840,
        pricing=ModelPricing(0.28, 0.4, 0.028),
    ),
    ModelSpec(
        "deepseek-v3.1",
        "deepseek",
        context_window=131_072,
        pricing=ModelPricing(0.27, 1.0, 0.07),
    ),
    ModelSpec(
        "deepseek-v3-0324",
        "deepseek",
        context_window=163_840,
        pricing=ModelPricing(0.27, 1.1, 0.07),
    ),
    ModelSpec(
        "deepseek-v3",
        "deepseek",
        context_window=64_000,
        pricing=ModelPricing(0.27, 1.1, 0.07),
    ),
    ModelSpec(
        "deepseek-r1-0528",
        "deepseek",
        context_window=163_840,
        pricing=ModelPricing(3.0, 5.0, 0.75),
    ),
    ModelSpec(
        "deepseek-r1",
        "deepseek",
        context_window=64_000,
        pricing=ModelPricing(0.55, 2.19, 0.14),
    ),
    ModelSpec(
        "deepseek-chat",
        "deepseek",
        context_window=128_000,
        pricing=ModelPricing(0.27, 1.1, 0.07),
    ),
    ModelSpec(
        "deepseek-reasoner",
        "deepseek",
        context_window=128_000,
        pricing=ModelPricing(0.55, 2.19, 0.14),
    ),
    # ---------------- Alibaba Qwen ----------------
    ModelSpec(
        "qwen3.8-2.4t",
        "qwen",
        context_window=1_000_000,
        pricing=ModelPricing(2.5, 6.25, 0.25),
    ),
    ModelSpec(
        "qwen3.8-27b",
        "qwen",
        context_window=1_000_000,
        pricing=ModelPricing(0.4, 3.0, 0.04),
    ),
    ModelSpec(
        "qwen3.8",
        "qwen",
        context_window=1_000_000,
        pricing=ModelPricing(2.5, 6.25, 0.25),
    ),
    ModelSpec(
        "qwen3.6-35b",
        "qwen",
        context_window=1_000_000,
        pricing=ModelPricing(0.15, 0.95, 0.015),
    ),
    ModelSpec(
        "qwen3.6-27b",
        "qwen",
        context_window=1_000_000,
        pricing=ModelPricing(0.47, 3.19, 0.047),
    ),
    ModelSpec(
        "qwen3.6",
        "qwen",
        context_window=1_000_000,
        pricing=ModelPricing(0.47, 3.19, 0.047),
    ),
    ModelSpec(
        "qwen3.5-397b",
        "qwen",
        context_window=262_144,
        pricing=ModelPricing(0.6, 3.6, 0.06),
    ),
    ModelSpec(
        "qwen3.5-122b",
        "qwen",
        context_window=262_144,
        pricing=ModelPricing(0.4, 3.2, 0.04),
    ),
    ModelSpec(
        "qwen3.5-35b",
        "qwen",
        context_window=262_144,
        pricing=ModelPricing(0.25, 2.0, 0.025),
    ),
    ModelSpec(
        "qwen3.5-27b",
        "qwen",
        context_window=262_144,
        pricing=ModelPricing(0.3, 2.4, 0.03),
    ),
    ModelSpec(
        "qwen3.5-9b",
        "qwen",
        context_window=262_144,
        pricing=ModelPricing(0.17, 0.25, 0.017),
    ),
    ModelSpec(
        "qwen3-coder-480b",
        "qwen",
        context_window=262_144,
        pricing=ModelPricing(2.0, 2.0, 0.2),
    ),
    ModelSpec(
        "qwen3-coder-next",
        "qwen",
        context_window=262_144,
        pricing=ModelPricing(0.2, 1.5, 0.02),
    ),
    ModelSpec(
        "qwen3-coder-30b",
        "qwen",
        context_window=262_144,
        pricing=ModelPricing(0.07, 0.26, 0.007),
    ),
    ModelSpec(
        "qwen3-coder",
        "qwen",
        context_window=262_144,
        pricing=ModelPricing(0.2, 1.5, 0.02),
    ),
    ModelSpec(
        "qwen3-next",
        "qwen",
        context_window=262_144,
        pricing=ModelPricing(0.25, 1.0, 0.025),
    ),
    ModelSpec(
        "qwen3-vl-235b-a22b-thinking",
        "qwen",
        context_window=40_960,
        pricing=ModelPricing(0.98, 3.95, 0.098),
    ),
    ModelSpec(
        "qwen3-vl-235b",
        "qwen",
        context_window=40_960,
        pricing=ModelPricing(0.3, 1.5, 0.03),
    ),
    ModelSpec(
        "qwen3-vl-30b",
        "qwen",
        context_window=40_960,
        pricing=ModelPricing(0.2, 0.7, 0.02),
    ),
    ModelSpec(
        "qwen3-235b-a22b-instruct-2507",
        "qwen",
        context_window=262_144,
        pricing=ModelPricing(0.855, 2.565, 0.0855),
    ),
    ModelSpec(
        "qwen3-235b-a22b-thinking-2507",
        "qwen",
        context_window=262_144,
        pricing=ModelPricing(0.3, 3.0, 0.03),
    ),
    ModelSpec(
        "qwen3-235b-a22b-instruct",
        "qwen",
        context_window=40_960,
        pricing=ModelPricing(0.855, 2.565, 0.0855),
    ),
    ModelSpec(
        "qwen3-235b-a22b-thinking",
        "qwen",
        context_window=40_960,
        pricing=ModelPricing(0.3, 3.0, 0.03),
    ),
    ModelSpec(
        "qwen3-235b",
        "qwen",
        context_window=40_960,
        pricing=ModelPricing(0.2, 0.8, 0.02),
    ),
    ModelSpec(
        "qwen3-32b",
        "qwen",
        context_window=131_072,
        pricing=ModelPricing(0.29, 0.59, 0.029),
    ),
    ModelSpec(
        "qwen3-30b-a3b-instruct-2507",
        "qwen",
        context_window=262_144,
        pricing=ModelPricing(0.09, 0.3, 0.009),
    ),
    ModelSpec(
        "qwen3-30b-a3b-instruct",
        "qwen",
        context_window=40_960,
        pricing=ModelPricing(0.09, 0.3, 0.009),
    ),
    ModelSpec(
        "qwen3-30b",
        "qwen",
        context_window=40_960,
        pricing=ModelPricing(0.12, 0.5, 0.012),
    ),
    ModelSpec(
        "qwen3-8b",
        "qwen",
        context_window=40_960,
        pricing=ModelPricing(0.07, 0.18, 0.007),
    ),
    ModelSpec(
        "qwen2.5-coder-32b",
        "qwen",
        context_window=131_072,
        pricing=ModelPricing(0.06, 0.2, 0.006),
    ),
    # ---------------- Moonshot Kimi ----------------
    ModelSpec(
        "kimi-k3.1-pro-highspeed",
        "moonshot",
        context_window=1_048_576,
        pricing=ModelPricing(4.0, 20.0, 0.2),
    ),
    ModelSpec(
        "kimi-k3.1-pro",
        "moonshot",
        context_window=1_048_576,
        pricing=ModelPricing(2.0, 10.0, 0.2),
    ),
    ModelSpec(
        "k3.1-pro-highspeed",
        "moonshot",
        context_window=1_048_576,
        pricing=ModelPricing(4.0, 20.0, 0.2),
    ),
    ModelSpec(
        "k3.1-pro",
        "moonshot",
        context_window=1_048_576,
        pricing=ModelPricing(2.0, 10.0, 0.2),
    ),
    ModelSpec(
        "kimi-k3-256k",
        "moonshot",
        context_window=262_144,
        pricing=ModelPricing(3.0, 15.0, 0.3),
    ),
    ModelSpec(
        "k3-256k",
        "moonshot",
        context_window=262_144,
        pricing=ModelPricing(3.0, 15.0, 0.3),
    ),
    ModelSpec(
        "kimi-k3",
        "moonshot",
        context_window=1_048_576,
        pricing=ModelPricing(3.0, 15.0, 0.3),
    ),
    ModelSpec(
        "k3",
        "moonshot",
        context_window=1_048_576,
        pricing=ModelPricing(3.0, 15.0, 0.3),
    ),
    ModelSpec(
        "kimi-for-coding-highspeed",
        "moonshot",
        context_window=262_144,
        pricing=ModelPricing(1.9, 8.0, 0.38),
    ),
    ModelSpec(
        "kimi-for-coding",
        "moonshot",
        context_window=1_048_576,
        pricing=ModelPricing(0.95, 4.0, 0.19),
    ),
    ModelSpec(
        "kimi-k2.7",
        "moonshot",
        context_window=262_144,
        pricing=ModelPricing(0.95, 4.0, 0.19),
    ),
    ModelSpec(
        "kimi-k2.6",
        "moonshot",
        context_window=262_144,
        pricing=ModelPricing(0.95, 4.0, 0.16),
    ),
    ModelSpec(
        "kimi-k2.5",
        "moonshot",
        context_window=262_144,
        pricing=ModelPricing(0.6, 3.0, 0.1),
    ),
    ModelSpec(
        "kimi-k2-thinking",
        "moonshot",
        context_window=262_144,
        pricing=ModelPricing(0.6, 2.5, 0.15),
    ),
    ModelSpec(
        "kimi-k2-instruct-0905",
        "moonshot",
        context_window=262_144,
        pricing=ModelPricing(1.0, 3.0, 0.15),
    ),
    ModelSpec(
        "kimi-k2-instruct",
        "moonshot",
        context_window=131_072,
        pricing=ModelPricing(1.0, 3.0, 0.15),
    ),
    ModelSpec(
        "kimi-k2",
        "moonshot",
        context_window=131_072,
        pricing=ModelPricing(0.6, 2.5, 0.15),
    ),
    # ---------------- Z.ai GLM ----------------
    ModelSpec(
        "glm-5.3-flash",
        "zai",
        context_window=1_000_000,
        pricing=ModelPricing(0.15, 0.5, 0.03),
    ),
    ModelSpec(
        "glm-5.3",
        "zai",
        context_window=1_000_000,
        pricing=ModelPricing(1.4, 4.4, 0.26),
    ),
    ModelSpec(
        "glm-5.2",
        "zai",
        context_window=1_000_000,
        pricing=ModelPricing(1.4, 4.4, 0.26),
    ),
    ModelSpec(
        "glm-5.1",
        "zai",
        context_window=200_000,
        pricing=ModelPricing(1.0, 3.2, 0.2),
    ),
    ModelSpec(
        "glm-5-turbo",
        "zai",
        context_window=200_000,
        pricing=ModelPricing(1.2, 4.0, 0.24),
    ),
    ModelSpec(
        "glm-5",
        "zai",
        context_window=200_000,
        pricing=ModelPricing(1.0, 3.2, 0.2),
    ),
    ModelSpec(
        "glm-4.7",
        "zai",
        context_window=204_800,
        pricing=ModelPricing(0.6, 2.2, 0.11),
    ),
    ModelSpec(
        "glm-4.6v",
        "zai",
        context_window=200_000,
        pricing=ModelPricing(0.3, 0.9, 0.06),
    ),
    ModelSpec(
        "glm-4.6",
        "zai",
        context_window=200_000,
        pricing=ModelPricing(0.55, 2.2, 0.11),
    ),
    ModelSpec(
        "glm-4.5-air",
        "zai",
        context_window=131_072,
        pricing=ModelPricing(0.13, 0.85, 0.026),
    ),
    ModelSpec(
        "glm-4.5v",
        "zai",
        context_window=131_072,
        pricing=ModelPricing(0.6, 1.8, 0.11),
    ),
    ModelSpec(
        "glm-4.5",
        "zai",
        context_window=131_072,
        pricing=ModelPricing(0.6, 2.2, 0.11),
    ),
    # ---------------- MiniMax ----------------
    ModelSpec(
        "minimax-m3.1-flash",
        "minimax",
        context_window=1_000_000,
        pricing=ModelPricing(0.15, 0.6, 0.015),
    ),
    ModelSpec(
        "minimax-m3",
        "minimax",
        context_window=1_000_000,
        pricing=ModelPricing(0.3, 1.2, 0.06, tiers=(PricingTier(512_000, 0.6, 2.4, 0.12),)),
    ),
    ModelSpec(
        "minimax-m2.7-highspeed",
        "minimax",
        context_window=204_800,
        pricing=ModelPricing(0.6, 2.4, 0.06, 0.375),
    ),
    ModelSpec(
        "minimax-m2.7",
        "minimax",
        context_window=204_800,
        pricing=ModelPricing(0.3, 1.2, 0.06, 0.375),
    ),
    ModelSpec(
        "minimax-m2.5",
        "minimax",
        context_window=196_608,
        pricing=ModelPricing(0.3, 1.2, 0.03),
    ),
    ModelSpec(
        "minimax-m2",
        "minimax",
        context_window=204_800,
        pricing=ModelPricing(0.3, 1.2, 0.03),
    ),
    ModelSpec(
        "minimax-m1",
        "minimax",
        context_window=1_000_000,
        pricing=ModelPricing(0.55, 2.2, 0.055),
    ),
    # ---------------- Meta Llama ----------------
    ModelSpec(
        "llama-3.3-70b",
        "meta",
        context_window=131_072,
        pricing=ModelPricing(0.59, 0.79),
    ),
    ModelSpec(
        "llama-3.2-3b",
        "meta",
        context_window=131_072,
        pricing=ModelPricing(0.0509, 0.335),
    ),
    ModelSpec(
        "llama-3.2-1b",
        "meta",
        context_window=131_072,
        pricing=ModelPricing(0.027, 0.201),
    ),
    ModelSpec(
        "llama-3.1-70b",
        "meta",
        context_window=131_072,
        pricing=ModelPricing(0.72, 0.72),
    ),
    ModelSpec(
        "llama-3.1-8b",
        "meta",
        context_window=131_072,
        pricing=ModelPricing(0.06, 0.06),
    ),
)

# Family-level context-window fallbacks for unrecognized variants when choosing auto-compaction
# ceilings. Strictly NEVER used for USD pricing resolution.
_CONTEXT_FAMILY_FALLBACKS: tuple[tuple[str, int], ...] = (
    ("gpt-4.1", 1_047_576),
    ("gpt-5.4", 1_050_000),
    ("gpt-5.5", 1_050_000),
    ("gpt-5.6", 1_050_000),
    ("gpt-6", 1_050_000),
    ("gpt-5", 400_000),
    ("o1", 200_000),
    ("o3", 200_000),
    ("o4", 200_000),
    ("gpt-oss", 131_072),
    ("gpt-4o", 128_000),
    ("gpt-4-turbo", 128_000),
    ("gpt-4", 8_192),
    ("claude-fable", 1_000_000),
    ("fable", 1_000_000),
    ("claude-mythos", 1_000_000),
    ("claude-opus-5", 1_000_000),
    ("claude-sonnet-5", 1_000_000),
    ("claude-haiku-5", 1_000_000),
    ("claude-opus-4", 200_000),
    ("claude-sonnet-4", 200_000),
    ("claude-haiku-4", 200_000),
    ("claude-3", 200_000),
    ("gemini-robotics", 131_072),
    ("gemini-2.5", 1_048_576),
    ("gemini-3", 1_048_576),
    ("gemini-4", 1_048_576),
    ("gemini-helium", 1_048_576),
    ("gemini-pro", 1_048_576),
    ("gemini-flash", 1_048_576),
    ("gemma-4", 262_144),
    ("gemma-3", 131_072),
    ("grok-4", 256_000),
    ("grok-3", 256_000),
    ("grok-code", 256_000),
    ("grok-build", 256_000),
    ("deepseek-v4", 1_000_000),
    ("deepseek-flash", 1_000_000),
    ("deepseek-v3", 64_000),
    ("deepseek-r1", 64_000),
    ("qwen4", 1_000_000),
    ("qwen3.6", 1_000_000),
    ("qwen3.7", 1_000_000),
    ("qwen3.8", 1_000_000),
    ("qwen-max-latest", 1_000_000),
    ("qwen-plus-latest", 1_000_000),
    ("qwen3-coder", 262_144),
    ("qwen3-next", 262_144),
    ("qwen3.5", 262_144),
    ("qwen2.5", 131_072),
    ("qwen3", 40_960),
    ("kimi-k3", 1_048_576),
    ("k3", 1_048_576),
    ("kimi-k2", 131_072),
    ("moonshot-v1-128k", 131_072),
    ("glm-5.2", 1_000_000),
    ("glm-5.3", 1_000_000),
    ("glm-5.4", 1_000_000),
    ("glm-5", 200_000),
    ("glm-4.6", 200_000),
    ("glm-4.5", 131_072),
    ("minimax-m4", 1_000_000),
    ("minimax-m3", 1_000_000),
    ("minimax-m2", 204_800),
    ("muse-ember", 1_048_576),
    ("muse-spark", 1_048_576),
    ("muse-wonder", 1_048_576),
    ("llama-4-maverick", 1_000_000),
    ("llama-4-scout", 1_048_576),
    ("llama-4", 131_072),
    ("llama-3.3", 131_072),
    ("llama-3.1", 131_072),
    ("mistral-large-4", 1_048_576),
    ("mimo-v2.6", 1_048_576),
    ("step-5", 1_000_000),
)


# ------------------------------------------------------------------
# Derived indexes and public views (computed once from `MODEL_CATALOG`)
# ------------------------------------------------------------------

_SPEC_BY_SLUG: dict[str, ModelSpec] = {spec.slug: spec for spec in MODEL_CATALOG}
_SPECS_BY_SLUG_LENGTH_DESC: tuple[ModelSpec, ...] = tuple(
    sorted(MODEL_CATALOG, key=lambda spec: len(spec.slug), reverse=True)
)
_CONTEXT_SPECS_BY_LENGTH_DESC: tuple[tuple[str, int], ...] = tuple(
    sorted(
        (
            (spec.slug, spec.context_window)
            for spec in MODEL_CATALOG
            if spec.context_window is not None
        ),
        key=lambda item: len(item[0]),
        reverse=True,
    )
)
_CONTEXT_FALLBACKS_BY_LENGTH_DESC: tuple[tuple[str, int], ...] = tuple(
    sorted(_CONTEXT_FAMILY_FALLBACKS, key=lambda item: len(item[0]), reverse=True)
)

MODEL_PRICING: tuple[tuple[str, ModelPricing], ...] = tuple(
    (spec.slug, spec.pricing) for spec in MODEL_CATALOG if spec.pricing is not None
)
UNPRICED_MODEL_PREFIXES: tuple[str, ...] = tuple(
    spec.slug for spec in MODEL_CATALOG if spec.unpriced
)
SHORTHAND_MODEL_ALIASES: dict[str, str] = {
    alias: spec.slug for spec in MODEL_CATALOG for alias in spec.shorthand_aliases
}
AGY_SUFFIXED_EFFORT_FAMILIES: dict[str, frozenset[str]] = {
    spec.slug: spec.agy_efforts for spec in MODEL_CATALOG if spec.agy_efforts
}
AGY_STANDALONE_BUILTIN_MODELS: frozenset[str] = frozenset(
    spec.slug for spec in MODEL_CATALOG if spec.agy_standalone
)
AGY_DISPLAY_NAME_ALIASES: dict[str, str] = {
    alias: spec.slug for spec in MODEL_CATALOG for alias in spec.display_aliases
}
CLAUDE_SUBSCRIPTION_1M_OPT_IN_SLUGS: frozenset[str] = frozenset(
    spec.slug for spec in MODEL_CATALOG if spec.claude_1m_opt_in == "subscription"
)
CLAUDE_EXTRA_USAGE_1M_OPT_IN_SLUGS: frozenset[str] = frozenset(
    spec.slug for spec in MODEL_CATALOG if spec.claude_1m_opt_in == "extra_usage"
)
GOOGLE_AI_ULTRA_MODELS: frozenset[str] = frozenset(
    spec.slug for spec in MODEL_CATALOG if spec.google_ai_ultra
)


def _build_quota_family_slugs() -> dict[tuple[str, str], tuple[str, ...]]:
    grouped: dict[tuple[str, str], list[str]] = {}
    for spec in MODEL_CATALOG:
        for harness, family, explicit_slug in spec.quota_families:
            target = explicit_slug or spec.slug
            bucket = grouped.setdefault((harness, family), [])
            if target not in bucket:
                bucket.append(target)
    return {key: tuple(values) for key, values in grouped.items()}


def _build_model_badge_aliases() -> dict[str, str]:
    aliases: dict[str, str] = {}
    for spec in MODEL_CATALOG:
        if spec.badge:
            aliases[spec.slug] = spec.badge
        for alias_key, badge_label in spec.badge_aliases:
            aliases[alias_key] = badge_label
    return aliases


QUOTA_FAMILY_MODEL_SLUGS: dict[tuple[str, str], tuple[str, ...]] = _build_quota_family_slugs()
MODEL_BADGE_ALIASES: dict[str, str] = _build_model_badge_aliases()


# ------------------------------------------------------------------
# Pure slug normalization and lookup helpers
# ------------------------------------------------------------------


def normalize_model_slug(model: str | None) -> str:
    """Strip provider/region prefixes, `[1m]`, `:variant`, and date suffixes from `model`."""
    if not model:
        return ""
    slug = model.strip().lower()
    if slug.endswith("[1m]"):
        slug = slug[:-4].strip()
    if "/" in slug:
        slug = slug.rsplit("/", 1)[-1]
    slug = BEDROCK_REGION_PREFIX_RE.sub("", slug)
    for vendor in _VENDOR_PREFIXES:
        if slug.startswith(vendor):
            slug = slug[len(vendor) :]
            break
    if ":" in slug:
        slug = slug.split(":", 1)[0]
    slug = DATE_OR_BEDROCK_SUFFIX_RE.sub("", slug)
    slug = CLAUDE_BEDROCK_REV_RE.sub(r"\1", slug)
    return CLAUDE_DOT_VERSION_RE.sub(r"\1-\2", slug)


def is_safe_release_suffix(suffix: str) -> bool:
    """Return whether `suffix` after `<slug>-` is strictly a release/preview/date tag."""
    return bool(suffix and _SAFE_RELEASE_SUFFIX_RE.fullmatch(suffix))


def lookup_exact_model_spec(slug: str) -> ModelSpec | None:
    """Return the `ModelSpec` matching normalized `slug` exactly, or `None`."""
    return _SPEC_BY_SLUG.get(slug)


def lookup_boundary_model_spec(slug: str) -> ModelSpec | None:
    """Return the longest-slug `ModelSpec` matching `<spec.slug>-<release_tag>`, or `None`."""
    for spec in _SPECS_BY_SLUG_LENGTH_DESC:
        prefix = f"{spec.slug}-"
        if slug.startswith(prefix) and is_safe_release_suffix(slug[len(prefix) :]):
            return spec
    return None


def infer_model_context_capacity(model: str | None) -> int | None:
    """Return the physical maximum context window in tokens for `model`, or `None` if unrecognized."""
    slug = normalize_model_slug(model)
    if not slug:
        return None
    if (exact := _SPEC_BY_SLUG.get(slug)) is not None and exact.context_window is not None:
        return exact.context_window
    for prefix, capacity in _CONTEXT_SPECS_BY_LENGTH_DESC:
        if slug.startswith((f"{prefix}-", f"{prefix}.")):
            return capacity
    for prefix, capacity in _CONTEXT_FALLBACKS_BY_LENGTH_DESC:
        if slug == prefix or slug.startswith((f"{prefix}-", f"{prefix}.")):
            return capacity
    return None
