# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Per-1M-token USD model pricing, long-context tiers, and local override catalogs.

Resolves API-equivalent USD rates across strict priority tiers:
1. Provider-reported USD cost recorded directly in native harness transcripts.
2. User overrides in `~/.config/forersi/pricing.toml`.
3. Exact match in the declarative built-in `MODEL_CATALOG` (`model_catalog.py`).
4. Exact match in local Pi agent catalog files (`~/.pi/agent/models.json` and `models-store.json`),
   evaluated before any built-in boundary fallback so prefixes never hijack local exact rates.
5. Longest safe release-tag boundary match in `MODEL_CATALOG` or local Pi catalog.
"""

from __future__ import annotations

import json
import math
import os
import re
import threading
import tomllib
from collections.abc import Mapping
from pathlib import Path

from forersi.agent_runtimes.account_profiles import (
    default_harness_config_dir,
    resolve_profile_config_dir,
)
from forersi.agent_runtimes.model_catalog import (
    MODEL_PRICING,
    SHORTHAND_MODEL_ALIASES,
    UNPRICED_MODEL_PREFIXES,
    ModelPricing,
    PricingTier,
    is_safe_release_suffix,
    lookup_boundary_model_spec,
    lookup_exact_model_spec,
    normalize_model_slug,
)
from forersi.config import user_pricing_path

__all__ = [
    "MODEL_PRICING",
    "SHORTHAND_MODEL_ALIASES",
    "UNPRICED_MODEL_PREFIXES",
    "ModelPricing",
    "PricingTier",
    "estimate_call_cost",
    "float_field",
    "format_model_rate",
    "int_field",
    "load_pi_catalog_pricing",
    "load_pricing_overrides",
    "pricing_slug_candidates",
    "resolve_model_pricing",
]

EFFORT_SUFFIX_RE = re.compile(r"-(?:xhigh|high|medium|low|minimal|max)$")
AT_EFFORT_SUFFIX_RE = re.compile(r"@(?:xhigh|high|medium|low|minimal|max)$")
ISO_DATE_SUFFIX_RE = re.compile(r"-\d{4}-\d{2}-\d{2}$")
CLAUDE_LEGACY_DOT_VERSION_RE = re.compile(r"^(claude-\d+)\.(\d+)-")
JSON_COMMENT_OR_STRING_RE = re.compile(r'"(?:\\.|[^"\\])*"|//[^\r\n]*|/\*[\s\S]*?\*/')

PRICING_CACHE_LOCK = threading.Lock()
PRICING_FILE_CACHE: dict[Path, tuple[int, dict[str, ModelPricing]]] = {}
PI_CATALOG_CACHE: dict[Path, tuple[int, dict[str, ModelPricing]]] = {}


# ------------------------------------------------------------------
# Core pricing resolution and cost estimation API
# ------------------------------------------------------------------


def estimate_call_cost(
    model: str | None,
    *,
    input_tokens: int,
    cache_read_tokens: int = 0,
    cache_write_tokens: int = 0,
    cache_write_1h_tokens: int = 0,
    output_tokens: int,
    peak_input_tokens: int | None = None,
    provider_cost_usd: float | None = None,
    custom_pricing: Mapping[str, ModelPricing] | None = None,
) -> tuple[float, bool]:
    """Return `(cost_usd, is_priced)` for one normalized LLM call or aggregated batch.

    Uses positive `provider_cost_usd` directly when reported by the harness; otherwise resolves
    per-1M-token USD rates for `model`. Long-context tier selection uses `peak_input_tokens`
    when supplied (preventing multi-call aggregates from falsely tripping 200K/272K surcharges),
    defaulting to this call's total prompt size `input + cache_read + cache_write`.
    """
    if (
        provider_cost_usd is not None
        and not isinstance(provider_cost_usd, bool)
        and math.isfinite(provider_cost_usd)
        and provider_cost_usd > 0.0
    ):
        return (float(provider_cost_usd), True)
    clamped_input = max(0, input_tokens)
    clamped_cr = max(0, cache_read_tokens)
    clamped_cw = max(0, cache_write_tokens)
    clamped_cw_1h = min(max(0, cache_write_1h_tokens), clamped_cw)
    clamped_cw_5m = clamped_cw - clamped_cw_1h
    clamped_out = max(0, output_tokens)
    total_input = clamped_input + clamped_cr + clamped_cw
    if total_input + clamped_out <= 0:
        return (0.0, True)
    pricing = resolve_model_pricing(model, custom_pricing=custom_pricing)
    if pricing is None:
        return (0.0, False)
    tier_basis = max(0, peak_input_tokens) if peak_input_tokens is not None else total_input
    in_rate, out_rate, cr_rate, cw_rate, cw_1h_rate = pricing.rates_with_cache_ttl(tier_basis)
    effective_cr = cr_rate if cr_rate is not None else in_rate
    effective_cw_5m = cw_rate if cw_rate > 0.0 else in_rate
    if cw_1h_rate > 0.0:
        effective_cw_1h = cw_1h_rate
    elif cw_rate > in_rate:
        effective_cw_1h = round(in_rate * 2.0, 6)
    else:
        effective_cw_1h = effective_cw_5m
    cost = (
        clamped_input * in_rate
        + clamped_cr * effective_cr
        + clamped_cw_5m * effective_cw_5m
        + clamped_cw_1h * effective_cw_1h
        + clamped_out * out_rate
    ) / 1_000_000.0
    return (cost, True)


def _longest_boundary_match(
    candidates: tuple[str, ...],
    table: Mapping[str, ModelPricing],
    *,
    require_safe_release_suffix: bool,
) -> ModelPricing | None:
    """Return the longest-key boundary match from `table` across `candidates`, or `None`."""
    if not table:
        return None
    ordered_entries = sorted(table.items(), key=lambda item: len(item[0]), reverse=True)
    for candidate in candidates:
        for prefix, pricing in ordered_entries:
            dash_prefix = f"{prefix}-"
            if candidate.startswith(dash_prefix):
                suffix = candidate[len(dash_prefix) :]
                if not require_safe_release_suffix or is_safe_release_suffix(suffix):
                    return pricing
            elif not require_safe_release_suffix and candidate.startswith(f"{prefix}."):
                return pricing
    return None


def resolve_model_pricing(
    model: str | None,
    *,
    custom_pricing: Mapping[str, ModelPricing] | None = None,
) -> ModelPricing | None:
    """Resolve `ModelPricing` from `pricing.toml`, exact built-in/Pi catalogs, or safe release boundaries."""
    if not model:
        return None
    overrides = load_pricing_overrides() if custom_pricing is None else custom_pricing
    candidates = pricing_slug_candidates(model)
    if not candidates:
        return None

    # 1. User overrides (`~/.config/forersi/pricing.toml`): exact first, then longest boundary.
    for candidate in candidates:
        if candidate in overrides:
            return overrides[candidate]
    if (
        override_match := _longest_boundary_match(
            candidates,
            overrides,
            require_safe_release_suffix=False,
        )
    ) is not None:
        return override_match

    # 2. Exact match in declarative `MODEL_CATALOG` (honoring explicit `unpriced=True` entries).
    for candidate in candidates:
        spec = lookup_exact_model_spec(candidate)
        if spec is None:
            continue
        if spec.unpriced:
            return None
        if spec.pricing is not None:
            return spec.pricing

    # 3. Exact match in local Pi catalog (`models.json` / `models-store.json`) BEFORE any
    #    built-in prefix fallback so broad prefixes never hijack exact local rates.
    pi_catalog = load_pi_catalog_pricing()
    for candidate in candidates:
        if candidate in pi_catalog:
            return pi_catalog[candidate]

    # 4. Longest safe release-tag boundary match in `MODEL_CATALOG` (never matching across `.`
    #    version separators, minor-version digits, or distinct pricing tiers).
    for candidate in candidates:
        spec = lookup_boundary_model_spec(candidate)
        if spec is None:
            continue
        if spec.unpriced:
            return None
        if spec.pricing is not None:
            return spec.pricing

    # 5. Longest safe release-tag boundary match in local Pi catalog.
    return _longest_boundary_match(
        candidates,
        pi_catalog,
        require_safe_release_suffix=True,
    )


def format_model_rate(pricing: ModelPricing) -> str:
    """Format per-1M-token USD rates compactly (`$3/$0.15/$15`, appending `↑` when tiered)."""
    cache_str = (
        f"${pricing.cache_read:g}"
        if pricing.cache_read is not None and pricing.cache_read > 0
        else "—"
    )
    tier_mark = "↑" if pricing.tiers else ""
    return f"${pricing.input:g}/{cache_str}/${pricing.output:g}{tier_mark}"


# ------------------------------------------------------------------
# User `pricing.toml` and local Pi catalog loaders
# ------------------------------------------------------------------


def load_pricing_overrides() -> dict[str, ModelPricing]:
    """Load optional per-1M-token USD overrides from `~/.config/forersi/pricing.toml` (mtime-cached)."""
    path = user_pricing_path()
    try:
        mtime_ns = path.stat().st_mtime_ns
    except OSError:
        with PRICING_CACHE_LOCK:
            PRICING_FILE_CACHE.pop(path, None)
        return {}
    with PRICING_CACHE_LOCK:
        cached = PRICING_FILE_CACHE.get(path)
        if cached is not None and cached[0] == mtime_ns:
            return cached[1]
    try:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError):
        return {}
    table = raw.get("models") if isinstance(raw.get("models"), Mapping) else raw
    parsed: dict[str, ModelPricing] = {}
    if isinstance(table, Mapping):
        for key, entry in table.items():
            if not isinstance(key, str) or not isinstance(entry, Mapping):
                continue
            pricing = parse_pricing_entry(entry)
            if pricing is not None:
                candidates = pricing_slug_candidates(key)
                if candidates:
                    parsed[candidates[0]] = pricing
                    for slug in candidates[1:]:
                        parsed.setdefault(slug, pricing)
    with PRICING_CACHE_LOCK:
        PRICING_FILE_CACHE[path] = (mtime_ns, parsed)
    return parsed


def load_pi_catalog_pricing() -> dict[str, ModelPricing]:
    """Read model pricing from local Pi `models.json` and `models-store.json` if present (mtime-cached)."""
    candidate_dirs: list[Path] = [
        default_harness_config_dir("pi"),
        resolve_profile_config_dir("pi"),
    ]
    if env_pi_dir := os.environ.get("PI_CODING_AGENT_DIR", "").strip():
        candidate_dirs.append(Path(env_pi_dir).expanduser())
    merged: dict[str, ModelPricing] = {}
    # Load `models-store.json` first so explicit user overrides in `models.json` take precedence.
    for pi_dir in dict.fromkeys(candidate_dirs):
        for filename in ("models-store.json", "models.json"):
            path = pi_dir / filename
            try:
                mtime_ns = path.stat().st_mtime_ns
            except OSError:
                with PRICING_CACHE_LOCK:
                    PI_CATALOG_CACHE.pop(path, None)
                continue
            with PRICING_CACHE_LOCK:
                cached = PI_CATALOG_CACHE.get(path)
                if cached is not None and cached[0] == mtime_ns:
                    merged.update(cached[1])
                    continue
            parsed_file: dict[str, ModelPricing] = {}
            try:
                text = path.read_text(encoding="utf-8", errors="replace").lstrip("\ufeff")
                if filename == "models.json":
                    text = JSON_COMMENT_OR_STRING_RE.sub(
                        lambda match: " " if match.group(0).startswith("/") else match.group(0),
                        text,
                    )
                data = json.loads(text)
            except (OSError, ValueError):
                continue
            providers = (
                data.get("providers") if isinstance(data, Mapping) and "providers" in data else data
            )
            if isinstance(providers, Mapping):
                for prov_entry in providers.values():
                    models = prov_entry.get("models") if isinstance(prov_entry, Mapping) else None
                    if not isinstance(models, list):
                        continue
                    for model_obj in models:
                        if not isinstance(model_obj, Mapping):
                            continue
                        model_id = model_obj.get("id")
                        cost_obj = model_obj.get("cost")
                        if not isinstance(model_id, str) or not isinstance(cost_obj, Mapping):
                            continue
                        pricing = parse_pricing_entry(cost_obj)
                        if (
                            pricing is not None
                            and (pricing.input > 0 or pricing.output > 0)
                            and (slug := normalize_model_slug(model_id))
                        ):
                            parsed_file[slug] = pricing
            with PRICING_CACHE_LOCK:
                PI_CATALOG_CACHE[path] = (mtime_ns, parsed_file)
            merged.update(parsed_file)
    return merged


def pricing_slug_candidates(model: str) -> tuple[str, ...]:
    """Return normalized slug candidates for `model`, including effort-stripped, date-stripped, display-name, and CLI aliases."""
    from forersi.agent_runtimes.antigravity.customizations import canonicalize_agy_model_slug

    raw_no_at_effort = AT_EFFORT_SUFFIX_RE.sub("", model.strip())
    base = normalize_model_slug(raw_no_at_effort)
    if not base:
        return ()
    ordered: list[str] = [base]
    if (legacy_hyphen := CLAUDE_LEGACY_DOT_VERSION_RE.sub(r"\1-\2-", base)) != base:
        ordered.append(legacy_hyphen)
    canonical_agy, _ = canonicalize_agy_model_slug(raw_no_at_effort, include_cached=False)
    if canonical_agy and canonical_agy not in ordered:
        ordered.append(canonical_agy)
    for slug in list(ordered):
        stripped = EFFORT_SUFFIX_RE.sub("", slug)
        if stripped and stripped not in ordered:
            ordered.append(stripped)
        date_stripped = ISO_DATE_SUFFIX_RE.sub("", stripped or slug)
        if date_stripped and date_stripped not in ordered:
            ordered.append(date_stripped)
        effort_after_date = EFFORT_SUFFIX_RE.sub("", date_stripped)
        if effort_after_date and effort_after_date not in ordered:
            ordered.append(effort_after_date)
    for slug in list(ordered):
        if (alias := SHORTHAND_MODEL_ALIASES.get(slug)) and alias not in ordered:
            ordered.append(alias)
    return tuple(dict.fromkeys(ordered))


def int_field(mapping: Mapping[str, object], key: str, default: int = 0) -> int:
    """Read an integer value from `mapping[key]`, returning `default` on missing, boolean, or non-finite values."""
    val = mapping.get(key)
    if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
        return default
    return int(val)


def float_field(mapping: Mapping[str, object], key: str, default: float = 0.0) -> float:
    """Read a finite float value from `mapping[key]`, returning `default` on missing, boolean, or non-finite values."""
    val = mapping.get(key)
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return default
    parsed = float(val)
    return parsed if math.isfinite(parsed) else default


def _non_negative_finite_float(value: object) -> float | None:
    """Return `float(value)` when non-bool, finite, and `>= 0.0`, else `None`."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    parsed = float(value)
    if not math.isfinite(parsed) or parsed < 0.0:
        return None
    return parsed


def _optional_non_negative_float(
    mapping: Mapping[str, object],
    primary_key: str,
    fallback_key: str,
    *,
    default: float | None = 0.0,
) -> tuple[float | None, bool]:
    """Read an optional non-negative finite float from `mapping`, returning `(value, is_valid)`."""
    if primary_key in mapping:
        raw = mapping[primary_key]
    elif fallback_key in mapping:
        raw = mapping[fallback_key]
    else:
        return (default, True)
    if raw is None:
        return (default, True)
    parsed = _non_negative_finite_float(raw)
    return (parsed, True) if parsed is not None else (default, False)


def parse_pricing_entry(entry: Mapping[str, object]) -> ModelPricing | None:
    """Parse a TOML or Pi JSON pricing mapping into `ModelPricing`, rejecting bools, negatives, and non-finite values."""
    inp_val = _non_negative_finite_float(entry.get("input"))
    out_val = _non_negative_finite_float(entry.get("output"))
    if inp_val is None or out_val is None:
        return None
    cache_read, cr_ok = _optional_non_negative_float(entry, "cache_read", "cacheRead", default=None)
    cache_write_opt, cw_ok = _optional_non_negative_float(
        entry, "cache_write", "cacheWrite", default=0.0
    )
    cache_write_1h_opt, cw_1h_ok = _optional_non_negative_float(
        entry, "cache_write_1h", "cacheWrite1h", default=0.0
    )
    if not cr_ok or not cw_ok or not cw_1h_ok:
        return None
    cache_write = cache_write_opt if cache_write_opt is not None else 0.0
    cache_write_1h = cache_write_1h_opt if cache_write_1h_opt is not None else 0.0
    tiers: list[PricingTier] = []
    if isinstance(raw_tiers := entry.get("tiers"), list):
        for item in raw_tiers:
            if not isinstance(item, Mapping):
                continue
            above = int_field(item, "input_tokens_above", int_field(item, "inputTokensAbove", -1))
            tier_in = _non_negative_finite_float(item.get("input"))
            tier_out = _non_negative_finite_float(item.get("output"))
            tier_cr, tier_cr_ok = _optional_non_negative_float(
                item, "cache_read", "cacheRead", default=None
            )
            tier_cw_opt, tier_cw_ok = _optional_non_negative_float(
                item, "cache_write", "cacheWrite", default=0.0
            )
            tier_cw_1h_opt, tier_cw_1h_ok = _optional_non_negative_float(
                item, "cache_write_1h", "cacheWrite1h", default=0.0
            )
            if (
                above >= 0
                and tier_in is not None
                and tier_out is not None
                and tier_cr_ok
                and tier_cw_ok
                and tier_cw_1h_ok
            ):
                tiers.append(
                    PricingTier(
                        input_tokens_above=above,
                        input=tier_in,
                        output=tier_out,
                        cache_read=tier_cr,
                        cache_write=tier_cw_opt if tier_cw_opt is not None else 0.0,
                        cache_write_1h=tier_cw_1h_opt if tier_cw_1h_opt is not None else 0.0,
                    )
                )
    return ModelPricing(
        input=inp_val,
        output=out_val,
        cache_read=cache_read,
        cache_write=cache_write,
        cache_write_1h=cache_write_1h,
        tiers=tuple(tiers),
    )
