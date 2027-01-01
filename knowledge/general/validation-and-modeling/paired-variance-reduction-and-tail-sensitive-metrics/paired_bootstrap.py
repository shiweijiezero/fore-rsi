# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Reusable paired bootstrap CI, CUPED control variates, and tail-latency utilities."""

from __future__ import annotations

import math
import random
from collections.abc import Sequence
from dataclasses import dataclass

__all__ = [
    "BootstrapInterval",
    "TailSummary",
    "cuped_adjust",
    "geometric_mean_ratios",
    "paired_bootstrap_ci",
    "tail_quantiles",
]


@dataclass(frozen=True, slots=True)
class BootstrapInterval:
    """Paired candidate-minus-baseline mean difference and percentile confidence interval."""

    mean_delta: float
    std_error: float
    ci_low: float
    ci_high: float
    correlation: float
    sample_size: int


@dataclass(frozen=True, slots=True)
class TailSummary:
    """Mean and tail percentile summary for latency or skewed runtime distributions."""

    mean: float
    p50: float
    p95: float
    p99: float
    sample_size: int


def _percentile_sorted(sorted_values: Sequence[float], quantile: float) -> float:
    n = len(sorted_values)
    if n == 0:
        raise ValueError("Cannot compute percentile of an empty sequence.")
    if n == 1:
        return float(sorted_values[0])
    pos = quantile * (n - 1)
    lo = math.floor(pos)
    hi = min(n - 1, lo + 1)
    frac = pos - lo
    return float(sorted_values[lo] * (1.0 - frac) + sorted_values[hi] * frac)


def _pearson_correlation(xs: Sequence[float], ys: Sequence[float]) -> float:
    n = len(xs)
    if n < 2:
        return 0.0
    mx = sum(xs) / n
    my = sum(ys) / n
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True))
    dx = math.sqrt(sum((x - mx) ** 2 for x in xs))
    dy = math.sqrt(sum((y - my) ** 2 for y in ys))
    if dx == 0.0 or dy == 0.0:
        return 0.0
    return num / (dx * dy)


def paired_bootstrap_ci(
    baseline: Sequence[float],
    candidate: Sequence[float],
    *,
    confidence: float = 0.95,
    num_resamples: int = 10_000,
    seed: int = 0,
) -> BootstrapInterval:
    """Compute a deterministic paired percentile bootstrap CI for `candidate - baseline`."""
    if len(baseline) != len(candidate) or len(baseline) == 0:
        raise ValueError("`baseline` and `candidate` must be non-empty sequences of equal length.")
    if not (0.0 < confidence < 1.0):
        raise ValueError("`confidence` must lie strictly between 0 and 1.")
    if num_resamples < 100:
        raise ValueError("`num_resamples` must be at least 100.")

    diffs = [float(c) - float(b) for b, c in zip(baseline, candidate, strict=True)]
    n = len(diffs)
    mean_delta = sum(diffs) / n
    corr = _pearson_correlation(baseline, candidate)

    rng = random.Random(seed)
    boot_means: list[float] = []
    for _ in range(num_resamples):
        total = 0.0
        for _ in range(n):
            total += diffs[rng.randrange(n)]
        boot_means.append(total / n)

    boot_means.sort()
    alpha = 1.0 - confidence
    ci_low = _percentile_sorted(boot_means, alpha / 2.0)
    ci_high = _percentile_sorted(boot_means, 1.0 - alpha / 2.0)
    boot_center = sum(boot_means) / num_resamples
    std_error = math.sqrt(
        sum((m - boot_center) ** 2 for m in boot_means) / max(1, num_resamples - 1)
    )
    return BootstrapInterval(
        mean_delta=mean_delta,
        std_error=std_error,
        ci_low=ci_low,
        ci_high=ci_high,
        correlation=corr,
        sample_size=n,
    )


def cuped_adjust(
    metric: Sequence[float],
    covariate: Sequence[float],
) -> tuple[list[float], float]:
    """Apply linear CUPED variance reduction `y - theta * (z - mean(z))` using pooled theta."""
    if len(metric) != len(covariate) or len(metric) < 2:
        raise ValueError("`metric` and `covariate` must share equal length >= 2.")
    n = len(metric)
    mean_y = sum(metric) / n
    mean_z = sum(covariate) / n
    var_z = sum((z - mean_z) ** 2 for z in covariate)
    if var_z == 0.0:
        return [float(y) for y in metric], 0.0
    cov_yz = sum((y - mean_y) * (z - mean_z) for y, z in zip(metric, covariate, strict=True))
    theta = cov_yz / var_z
    adjusted = [
        float(y) - theta * (float(z) - mean_z) for y, z in zip(metric, covariate, strict=True)
    ]
    return adjusted, theta


def geometric_mean_ratios(ratios: Sequence[float]) -> float:
    """Compute baseline-invariant geometric mean of strictly positive speedup ratios."""
    if not ratios:
        raise ValueError("`ratios` must be non-empty.")
    log_sum = 0.0
    for r in ratios:
        if r <= 0.0 or not math.isfinite(r):
            raise ValueError(f"All ratios must be finite and strictly positive, got {r!r}.")
        log_sum += math.log(r)
    return math.exp(log_sum / len(ratios))


def tail_quantiles(values: Sequence[float]) -> TailSummary:
    """Compute mean, P50, P95, and P99 latencies from raw per-request measurements."""
    if not values:
        raise ValueError("`values` must be non-empty.")
    ordered = sorted(float(v) for v in values)
    return TailSummary(
        mean=sum(ordered) / len(ordered),
        p50=_percentile_sorted(ordered, 0.50),
        p95=_percentile_sorted(ordered, 0.95),
        p99=_percentile_sorted(ordered, 0.99),
        sample_size=len(ordered),
    )
