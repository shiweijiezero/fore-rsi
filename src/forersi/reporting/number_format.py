# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single-owner metric and axis number formatting shared across reports, catalogs, and charts.

Zero runtime or Matplotlib dependencies so off-process `_chart_worker` imports stay lightweight.
"""

from __future__ import annotations

import math
from typing import Literal

type NumberFormatStyle = Literal["report", "compact", "axis"]

__all__ = [
    "NumberFormatStyle",
    "format_catalog_metric_value",
    "format_compact_number",
    "format_mathtext_scientific",
    "format_metric_number",
    "format_plain_axis_number",
    "format_report_metric_value",
]


def format_mathtext_scientific(value: float, *, max_decimals: int = 2) -> str:
    """Format a finite scalar as Matplotlib mathtext scientific notation (`$1.25\\times 10^{6}$`)."""
    if not math.isfinite(value):
        return ""
    if value == 0.0:
        return "0"
    exp = math.floor(math.log10(abs(value)))
    scale = 10.0**exp
    if scale == 0.0 or not math.isfinite(scale):
        return f"{value:.{max_decimals}e}"
    mant = value / scale
    if round(abs(mant), max_decimals) >= 10.0:
        mant, exp = mant / 10.0, exp + 1
    mant_str = f"{mant:.{max_decimals}f}".rstrip("0").rstrip(".")
    return f"${mant_str}\\times 10^{{{exp}}}$"


def format_metric_number(
    value: object,
    *,
    style: NumberFormatStyle = "report",
    none_text: str = "—",
) -> str:
    """Format a metric scalar or axis tick using one consistent rounding and grouping rule set."""
    if value is None:
        return "" if style == "axis" else none_text
    if isinstance(value, bool):
        return "" if style == "axis" else str(value)
    if isinstance(value, int):
        if style == "report" and abs(value) < 1_000_000_000:
            return f"{value:,}"
        try:
            num = float(value)
        except OverflowError:
            return "" if style == "axis" else str(value)
    elif isinstance(value, float):
        num = value
    else:
        return "" if style == "axis" else str(value)

    if not math.isfinite(num):
        return "" if style == "axis" else str(num)

    if num == 0.0:
        return "0"

    abs_val = abs(num)

    if style == "axis":
        if abs_val >= 1_000_000 or abs_val < 1e-3:
            return format_mathtext_scientific(num, max_decimals=2)
        if abs(num - round(num)) < 1e-5:
            return f"{round(num):,}"
        decimals = 4 if abs_val < 10.0 else 2
        return f"{num:.{decimals}f}".rstrip("0").rstrip(".")

    if style == "compact":
        if abs_val >= 1_000_000:
            return f"{num:.3g}"
        if abs_val >= 1000.0:
            return f"{num:,.0f}"
        if abs_val >= 100.0:
            return f"{num:.1f}".rstrip("0").rstrip(".")
        if abs_val >= 10.0:
            return f"{num:.2f}".rstrip("0").rstrip(".")
        return f"{num:.4g}"

    # style == "report" (shared by `report.md` tables and catalog summaries)
    if abs_val >= 1e9:
        return f"{num:.4g}"
    if abs_val >= 1000.0:
        return f"{num:,.2f}".rstrip("0").rstrip(".")
    if abs_val >= 1.0:
        return f"{num:.4f}".rstrip("0").rstrip(".")
    return f"{num:.4g}"


def format_report_metric_value(value: object) -> str:
    """Format numeric metric values cleanly for human-facing `report.md` tables."""
    return format_metric_number(value, style="report", none_text="—")


def format_catalog_metric_value(value: object) -> str:
    """Format a catalog metric scalar cleanly for `report.md` and `exploration_map.md`."""
    return format_metric_number(value, style="report", none_text="—")


def format_compact_number(value: float) -> str:
    """Format a compact scalar badge for chart point annotations."""
    return format_metric_number(value, style="compact")


def format_plain_axis_number(val: float) -> str:
    """Format a plain numeric chart axis tick with mathtext scientific fallback."""
    return format_metric_number(val, style="axis")
