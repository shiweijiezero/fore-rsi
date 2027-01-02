# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Standalone off-process Matplotlib chart renderer (`python -P -m forersi.reporting._chart_worker`).

Isolates Matplotlib and NumPy completely out of the main ForeRSI host/TUI process (#59/#69),
registers verified OS CJK fonts to guarantee zero tofu glyphs (#78), and staggers/deduplicates
pause-seam pills on activity lanes to prevent text overlap (#94).
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import math
import os
import queue
import subprocess
import sys
import threading
import warnings
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")

from matplotlib import colors as mcolors
from matplotlib import font_manager, rc_context
from matplotlib import patheffects as pe
from matplotlib.axes import Axes
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.collections import PolyCollection
from matplotlib.figure import Figure
from matplotlib.lines import Line2D
from matplotlib.patches import FancyBboxPatch, Patch
from matplotlib.ticker import FuncFormatter, MaxNLocator

from forersi.reporting.chart_layout import (
    FONT_SEMIBOLD,
    ChartPalette,
    chart_palette,
    clip_by_visual_units,
    format_plain_axis_number,
    format_scale_tick,
    humanize_identifier,
    localize_metric_identifier,
    visual_text_units,
)
from forersi.utils.paths import AGENT_ACCESSIBLE_DIR_MODE, write_private_bytes

__all__ = [
    "CHART_WORKER_IDLE_TIMEOUT_SECONDS",
    "CHART_WORKER_MAX_JOBS",
    "main",
    "render_worker_job",
]

CHART_WORKER_IDLE_TIMEOUT_SECONDS = 150.0
CHART_WORKER_MAX_JOBS = 200

_BASELINE_CORAL = "#e05263"
_PEAK_RING_CYAN = "#0ea5e9"
_MAX_PLOTTABLE_Y = 1e100
_MAX_DISQUALIFIED_MARKERS = 8


def _clamp_plottable(val: float) -> float:
    return max(-_MAX_PLOTTABLE_Y, min(_MAX_PLOTTABLE_Y, val))


_COLOR_WORKING_MATURE = "#2563eb"
_COLOR_WORKING_ACTIVE = "#0ea5e9"
_COLOR_MEASURING_BG = "#14b8a6"
_COLOR_MEASURING_FG = "#0d9488"
_COLOR_REVIEWING = "#16a34a"
_COLOR_OVERSIGHT = "#8b5cf6"
_COLOR_INTERVENTION = "#ea580c"
_COLOR_SUPERVISING = "#6366f1"

_CJK_ONLY_FAMILIES: tuple[str, ...] = (
    "Noto Sans CJK SC",
    "PingFang SC",
    "Hiragino Sans GB",
    "Source Han Sans SC",
    "Microsoft YaHei",
    "WenQuanYi Micro Hei",
    "WenQuanYi Zen Hei",
    "SimHei",
    "Noto Sans CJK JP",
    "Heiti SC",
    "STHeiti",
    "Droid Sans Fallback",
    "Arial Unicode MS",
)
_PREFERRED_CJK_FAMILIES: tuple[str, ...] = (
    *_CJK_ONLY_FAMILIES,
    "Helvetica Neue",
    "DejaVu Sans",
)
_WARNED_MISSING_CJK_FONT = False

_CJK_FONT_GLOBS: tuple[str, ...] = (
    "*NotoSansCJK*",
    "*SourceHanSans*",
    "*PingFang*",
    "*Hiragino*Sans*GB*",
    "*wqy*",
    "*DroidSansFallback*",
    "*msyh*",
    "*simhei*",
)


_VERIFIED_CJK_FONTS_CACHE: tuple[list[str], bool] | None = None


def _resolve_verified_cjk_fonts() -> tuple[list[str], bool]:
    """Discover and register real OS CJK font files with Matplotlib for zero tofu glyphs (#78)."""
    global _VERIFIED_CJK_FONTS_CACHE
    if _VERIFIED_CJK_FONTS_CACHE is not None:
        return list(_VERIFIED_CJK_FONTS_CACHE[0]), _VERIFIED_CJK_FONTS_CACHE[1]

    available = {f.name for f in font_manager.fontManager.ttflist}
    if not any(fam in available for fam in _CJK_ONLY_FAMILIES):
        search_roots = (
            Path.home() / ".cache" / "fonts",
            Path.home() / ".local" / "share" / "fonts",
            Path.home() / ".fonts",
            Path("/usr/share/fonts"),
            Path("/usr/local/share/fonts"),
            Path("/System/Library/Fonts"),
            Path("/Library/Fonts"),
            Path("C:/Windows/Fonts"),
        )
        registered_paths = {
            Path(f.fname).resolve() for f in font_manager.fontManager.ttflist if f.fname
        }
        lower_globs = tuple(pat.lower() for pat in _CJK_FONT_GLOBS)
        for root in search_roots:
            if not root.is_dir():
                continue
            with suppress(OSError):
                for dirpath, _dirnames, filenames in os.walk(root):
                    for fname in filenames:
                        fl = fname.lower()
                        if not fl.endswith((".otf", ".ttf", ".ttc")):
                            continue
                        if not any(fnmatch.fnmatchcase(fl, pat) for pat in lower_globs):
                            continue
                        resolved = (Path(dirpath) / fname).resolve()
                        if resolved not in registered_paths:
                            with suppress(Exception):
                                font_manager.fontManager.addfont(str(resolved))
                                registered_paths.add(resolved)
        available = {f.name for f in font_manager.fontManager.ttflist}

    extra_cjk_families: list[str] = []
    if not any(fam in available for fam in _CJK_ONLY_FAMILIES):
        # Fallback to fontconfig query on minimal Linux containers with custom font directories.
        with suppress(OSError, subprocess.SubprocessError):
            fc = subprocess.run(
                ["fc-list", ":lang=zh", "-f", "%{file}\n"],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=3.0,
                check=False,
            )
            if fc.returncode == 0:
                for line in fc.stdout.splitlines()[:8]:
                    fp = Path(line.strip())
                    if fp.is_file() and fp.suffix.lower() in (".otf", ".ttf", ".ttc"):
                        with suppress(Exception):
                            font_manager.fontManager.addfont(str(fp))
                            fam_name = font_manager.FontProperties(fname=str(fp)).get_name()
                            if fam_name and fam_name not in extra_cjk_families:
                                extra_cjk_families.append(fam_name)
                available = {f.name for f in font_manager.fontManager.ttflist}

    has_cjk_font = bool(extra_cjk_families) or any(fam in available for fam in _CJK_ONLY_FAMILIES)
    resolved = [
        *extra_cjk_families,
        *(
            name
            for name in _PREFERRED_CJK_FAMILIES
            if name in available and name not in extra_cjk_families
        ),
    ]
    families = resolved if "DejaVu Sans" in resolved else [*resolved, "DejaVu Sans"]
    _VERIFIED_CJK_FONTS_CACHE = (families, has_cjk_font)
    return list(families), has_cjk_font


def render_worker_job(job: Mapping[str, Any], *, has_cjk_font: bool = True) -> None:
    """Render one milestone or search chart job to PNG (+ optional SVG) atomically."""
    global _WARNED_MISSING_CJK_FONT
    requested_zh = bool(job.get("is_zh", False))
    if requested_zh and not has_cjk_font:
        if not _WARNED_MISSING_CJK_FONT:
            _WARNED_MISSING_CJK_FONT = True
            print(
                "forersi: No CJK font found on this host; falling back to English chart labels "
                "(install `fonts-noto-cjk` or `fonts-wqy-zenhei` to enable Chinese charts).",
                file=sys.stderr,
                flush=True,
            )
        is_zh = False
    else:
        is_zh = requested_zh
    dark = bool(job.get("dark_theme", False))
    pal = chart_palette(dark)
    dpi = int(job.get("dpi", 240))
    wide = bool(job.get("wide_layout", False))
    aspect = job.get("viewport_aspect")
    timeline = job.get("activity_timeline")
    has_lanes = (
        isinstance(timeline, Mapping)
        and bool(timeline.get("lanes"))
        and float(timeline.get("end_seconds") or 0.0) > 0.0
    )

    fig, canvas, axis, lanes_axis = _create_figure(
        job,
        pal,
        dpi=dpi,
        wide=wide,
        aspect=aspect,
        timeline=timeline if has_lanes else None,
        is_zh=is_zh,
    )
    try:
        if job.get("kind") == "milestones":
            _draw_milestones(axis, lanes_axis, job, pal, is_zh=is_zh)
        else:
            _draw_search(axis, lanes_axis, job, pal, is_zh=is_zh)

        canvas.draw()
        png_path = Path(str(job["output_png"]))
        png_path.parent.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
        import io

        png_buf = io.BytesIO()
        canvas.print_png(png_buf)
        write_private_bytes(png_path, png_buf.getvalue(), dir_mode=AGENT_ACCESSIBLE_DIR_MODE)
        if output_svg := job.get("output_svg"):
            svg_buf = io.StringIO()
            fig.savefig(svg_buf, format="svg")
            write_private_bytes(
                Path(str(output_svg)),
                svg_buf.getvalue().encode("utf-8"),
                dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
            )
    finally:
        fig.clear()


def _create_figure(
    job: Mapping[str, Any],
    pal: ChartPalette,
    *,
    dpi: int,
    wide: bool,
    aspect: float | None,
    timeline: Mapping[str, Any] | None,
    is_zh: bool | None = None,
) -> tuple[Figure, FigureCanvasAgg, Axes, Axes | None]:
    is_zh = bool(job.get("is_zh", False)) if is_zh is None else is_zh
    metric = str(job.get("metric") or "")
    cond = str(job.get("condition") or "")
    if metric:
        m_txt = localize_metric_identifier(metric, is_zh=is_zh)
        c_txt = humanize_identifier(cond) if (cond and cond.lower() != "default") else ""
        title_txt = (
            f"{m_txt}（{c_txt}）"
            if (c_txt and is_zh)
            else (f"{m_txt} ({c_txt})" if c_txt else m_txt)
        )
    else:
        title_txt = str(job.get("title") or "")
    max_units = 46.0 if wide else 28.0
    if visual_text_units(title_txt) > max_units:
        title_txt = clip_by_visual_units(title_txt, max_units)

    if timeline is None:
        h = 4.2 if wide else 4.9
        w = (
            round(min(18.5, max(10.5, h * aspect)), 2)
            if (wide and aspect and aspect > 0)
            else (12.8 if wide else 8.8)
        )
        fig = Figure(figsize=(w, h), dpi=dpi, facecolor=pal.canvas_bg)
        canvas = FigureCanvasAgg(fig)
        fig.subplots_adjust(
            left=0.08 if wide else 0.115,
            right=0.975 if wide else 0.96,
            bottom=0.14,
            top=0.84,
        )
        ax = fig.add_subplot(1, 1, 1)
        ax.set_facecolor(pal.canvas_bg)
        ax.set_title(
            title_txt,
            loc="left",
            pad=16.0 if wide else 21.0,
            fontsize=12.0,
            fontweight=FONT_SEMIBOLD,
            color=pal.ink_dark,
        )
        return fig, canvas, ax, None

    raw_lanes = timeline.get("lanes") or ()
    lanes_count = max(1, len(raw_lanes))
    score_h = 2.45 if wide else 3.2
    extra_rows = (
        2.2 if timeline.get("pause_seams") else (1.1 if timeline.get("is_two_layer") else 0.85)
    )
    lanes_h = max(1.0, (0.24 if wide else 0.28) * (lanes_count + extra_rows))
    fig_h = 0.62 + score_h + 0.44 + lanes_h + 0.56
    fig_w = (
        round(min(20.5, max(11.6, fig_h * aspect)), 2)
        if (wide and aspect and aspect > 0)
        else (14.5 if wide else 9.8)
    )
    max_left_units = max(
        (visual_text_units(str(ln.get("label") or "")) for ln in raw_lanes),
        default=8.0,
    )
    max_right_units = max(
        (visual_text_units(_format_lane_summary(ln, is_zh=is_zh)) for ln in raw_lanes),
        default=8.0,
    )
    left_margin = min(0.26, max(0.115 if wide else 0.135, (max_left_units * 0.118 + 0.34) / fig_w))
    right_pad = min(0.27, max(0.12 if wide else 0.145, (max_right_units * 0.114 + 0.32) / fig_w))
    fig = Figure(figsize=(fig_w, fig_h), dpi=dpi, facecolor=pal.canvas_bg)
    canvas = FigureCanvasAgg(fig)
    gs = fig.add_gridspec(2, 1, height_ratios=[score_h, lanes_h], hspace=0.28)
    fig.subplots_adjust(
        left=left_margin,
        right=1.0 - right_pad,
        bottom=0.54 / fig_h,
        top=1.0 - (0.62 / fig_h),
    )
    ax = fig.add_subplot(gs[0])
    lanes_ax = fig.add_subplot(gs[1], sharex=ax)
    ax.set_facecolor(pal.canvas_bg)
    lanes_ax.set_facecolor(pal.canvas_bg)
    ax.set_title(
        title_txt,
        loc="left",
        pad=16.0 if wide else 21.0,
        fontsize=12.0,
        fontweight=FONT_SEMIBOLD,
        color=pal.ink_dark,
    )
    return fig, canvas, ax, lanes_ax


def _style_axes(
    ax: Axes,
    pal: ChartPalette,
    *,
    y_label: str,
    x_label: str | None,
    y_mode: str,
    is_continuous: bool,
    x_axis: str,
) -> None:
    ax.grid(which="major", axis="y", color=pal.grid, lw=0.85, zorder=0.5)
    ax.set_ylabel(y_label, fontsize=9.8, fontweight=FONT_SEMIBOLD, color=pal.ink_slate, labelpad=8)
    if x_label is not None:
        ax.set_xlabel(
            x_label, fontsize=9.8, fontweight=FONT_SEMIBOLD, color=pal.ink_slate, labelpad=7
        )
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(pal.spine)
    ax.spines["bottom"].set_linewidth(1.0)
    ax.tick_params(axis="y", length=0, labelsize=9.0, labelcolor=pal.ink_secondary, pad=6)
    ax.tick_params(
        axis="x",
        direction="out",
        length=3.0,
        color=pal.spine,
        labelsize=9.0,
        labelcolor=pal.ink_body,
        pad=4,
    )
    ax.yaxis.set_major_locator(MaxNLocator(nbins=5, steps=[1, 2, 2.5, 5, 10]))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: format_scale_tick(y_mode, v)))
    if is_continuous:
        steps = [1, 2, 3, 5, 10] if x_axis in ("time", "compute") else [1, 2, 2.5, 5, 10]
        ax.xaxis.set_major_locator(MaxNLocator(nbins=6, steps=steps, integer=(x_axis == "calls")))
        ax.xaxis.set_major_formatter(
            FuncFormatter(
                lambda v, _: (
                    "" if (not math.isfinite(v) or v < -1e-9) else format_plain_axis_number(v)
                )
            )
        )


def _draw_references_and_ylim(
    ax: Axes,
    pal: ChartPalette,
    job: Mapping[str, Any],
    ys: Sequence[float],
    x_left: float,
    x_right: float,
) -> list[tuple[float, float, float, float]]:
    base_y_raw = job.get("baseline_y")
    base_y = (
        _clamp_plottable(float(base_y_raw))
        if (base_y_raw is not None and math.isfinite(float(base_y_raw)))
        else None
    )
    finite_ys = [_clamp_plottable(float(y)) for y in ys if math.isfinite(float(y))]
    all_y = [*finite_ys, *([base_y] if base_y is not None else [])]
    if not all_y:
        return []
    y_min, y_max = min(all_y), max(all_y)
    raw_diff = y_max - y_min
    if not math.isfinite(raw_diff):
        raw_diff = max(abs(y_min), abs(y_max))
    span = max(raw_diff, abs(y_max) * 0.14, abs(y_min) * 0.14, 1e-12)
    if not math.isfinite(span) or span <= 0.0:
        span = 1.0
    visible_refs: list[tuple[str, float, str]] = []
    for ref in job.get("reference_lines") or ():
        if len(ref) == 4 and ref[2] is not None and math.isfinite(float(ref[2])):
            ry = _clamp_plottable(float(ref[2]))
            lo_bound = y_min - span * 0.8
            hi_bound = y_max + span * 1.4
            if (not math.isfinite(lo_bound) or lo_bound <= ry) and (
                not math.isfinite(hi_bound) or ry <= hi_bound
            ):
                visible_refs.append((str(ref[0]), ry, str(ref[3])))
    if visible_refs:
        y_min = min(y_min, *(r[1] for r in visible_refs))
        y_max = max(y_max, *(r[1] for r in visible_refs))
        new_diff = y_max - y_min
        if math.isfinite(new_diff):
            span = max(new_diff, span)
    low = y_min - span * 0.14
    if not math.isfinite(low):
        low = y_min
    high = y_max + span * 0.34
    if not math.isfinite(high):
        high = y_max
    if job.get("y_mode") in ("raw", "multiple") and y_min >= 0.0 and low < 0.0:
        low = 0.0
    if low == high:
        pad = max(abs(low) * 0.1, 1e-12)
        if math.isfinite(low - pad):
            low = low - pad
        if math.isfinite(high + pad):
            high = high + pad
    if math.isfinite(low) and math.isfinite(high) and math.isfinite(high - low) and low < high:
        ax.set_ylim(low, high)

    if base_y is not None:
        ax.axhline(
            base_y,
            color=_BASELINE_CORAL,
            lw=1.15,
            linestyle=(0, (5, 3)),
            alpha=0.75,
            zorder=1.8,
        )
    halo = [pe.withStroke(linewidth=2.6, foreground=pal.canvas_bg, alpha=0.94)]
    placed_ys: list[float] = []
    ref_boxes: list[tuple[float, float, float, float]] = []
    y_lo, y_hi = ax.get_ylim()
    y_span = max(1e-9, y_hi - y_lo)
    for lbl, ry, badge in visible_refs[:3]:
        if any(abs(ry - py) < span * 0.11 for py in placed_ys):
            continue
        placed_ys.append(ry)
        ax.axhline(
            ry, color=pal.ref_indigo, lw=1.0, linestyle=(0, (4, 2.5)), alpha=0.70, zorder=1.9
        )
        short_lbl = clip_by_visual_units(lbl, 26.0) if visual_text_units(lbl) > 26.0 else lbl
        full_txt = f"{short_lbl}  {badge}"
        ax.annotate(
            full_txt,
            xy=(x_right - (x_right - x_left) * 0.012, ry),
            xytext=(0, 3.0),
            textcoords="offset points",
            ha="right",
            va="bottom",
            fontsize=7.9,
            color=pal.ref_text,
            path_effects=halo,
            zorder=5.5,
        )
        ry_frac = (ry - y_lo) / y_span
        rw = min(0.46, max(0.12, visual_text_units(full_txt) * 0.0155))
        ref_boxes.append((max(0.0, 0.99 - rw), ry_frac - 0.02, 1.0, ry_frac + 0.11))
    return ref_boxes


def _boxes_overlap(
    a: tuple[float, float, float, float],
    b: tuple[float, float, float, float],
    *,
    pad_x: float = 0.022,
    pad_y: float = 0.028,
) -> bool:
    return not (
        a[2] + pad_x <= b[0] or b[2] + pad_x <= a[0] or a[3] + pad_y <= b[1] or b[3] + pad_y <= a[1]
    )


def _place_clean_callouts(
    ax: Axes,
    pal: ChartPalette,
    points: Sequence[tuple[float, float, str, str, bool]],
    *,
    x_left: float,
    x_right: float,
    reserved_boxes: Sequence[tuple[float, float, float, float]] = (),
) -> None:
    """Attach sparse, 2D collision-free score + node badges with a crisp peak highlight."""
    if not points:
        return
    halo = [pe.withStroke(linewidth=2.8, foreground=pal.canvas_bg, alpha=0.94)]
    x_span = max(1e-9, x_right - x_left)
    selected_idx = {0, len(points) - 1}
    if len(points) > 2:
        step = max(1, len(points) // 4)
        for i in range(step, len(points) - 1, step):
            selected_idx.add(i)
    # Prioritize the peak first (most important headline number), then baseline, then intermediates.
    priority_order: list[int] = []
    if len(points) > 1:
        priority_order.append(len(points) - 1)
    priority_order.append(0)
    priority_order.extend(idx for idx in sorted(selected_idx) if idx not in (0, len(points) - 1))

    y_lo, y_hi = ax.get_ylim()
    y_span = max(1e-9, y_hi - y_lo)
    placed_boxes: list[tuple[float, float, float, float]] = list(reserved_boxes)

    for idx in priority_order:
        px, py, badge, label, is_base = points[idx]
        is_peak = idx == len(points) - 1 and len(points) > 1
        x_frac = (px - x_left) / x_span
        y_frac = (py - y_lo) / y_span
        text = f"{badge}\n{label}" if (label and not is_base) else badge
        lines = text.splitlines()
        max_line_u = max((visual_text_units(ln) for ln in lines), default=4.0)
        bw = min(0.32, max(0.065, max_line_u * (0.016 if is_peak else 0.0145) + 0.02))
        bh = (0.145 if len(lines) >= 2 else 0.085) + (0.02 if is_peak else 0.0)

        default_ha = "right" if x_frac > 0.78 else ("left" if x_frac < 0.16 else "center")
        candidates: list[tuple[float, float, str, str]] = [
            (0.0, 11.0, default_ha, "bottom"),
            (-10.0, 9.0, "right", "bottom"),
            (-10.0, -14.0, "right", "top"),
            (0.0, -14.0, default_ha, "top"),
            (10.0, 9.0, "left", "bottom"),
            (10.0, -14.0, "left", "top"),
        ]
        chosen: tuple[float, float, str, str, tuple[float, float, float, float]] | None = None
        for dx, dy, ha, va in candidates:
            cx = x_frac + (dx * 0.0022)
            x0 = cx - bw if ha == "right" else (cx if ha == "left" else cx - bw / 2.0)
            x1 = x0 + bw
            y0 = y_frac + (0.032 if dy > 0 else -(bh + 0.032))
            y1 = y0 + bh
            if x0 < -0.01 or x1 > 1.01 or y0 < 0.01 or y1 > 0.99:
                continue
            box = (x0, y0, x1, y1)
            if not any(_boxes_overlap(box, prev) for prev in placed_boxes):
                chosen = (dx, dy, ha, va, box)
                break
        if chosen is None:
            if not is_peak and idx != 0:
                continue
            dy = -14.0 if y_frac > 0.80 else 11.0
            va = "bottom" if dy > 0 else "top"
            cx = x_frac
            x0 = (
                cx - bw
                if default_ha == "right"
                else (cx if default_ha == "left" else cx - bw / 2.0)
            )
            y0 = y_frac + (0.032 if dy > 0 else -(bh + 0.032))
            chosen = (0.0, dy, default_ha, va, (x0, y0, x0 + bw, y0 + bh))

        dx, dy, ha, va, box = chosen
        placed_boxes.append(box)
        annotate_kwargs: dict[str, Any] = {
            "xy": (px, py),
            "xytext": (dx, dy),
            "textcoords": "offset points",
            "ha": ha,
            "va": va,
            "fontsize": 9.0 if is_peak else 8.2,
            "fontweight": FONT_SEMIBOLD if is_peak else 500,
            "color": pal.ink_muted if is_base else (pal.curve_blue if is_peak else pal.ink_dark),
            "zorder": 6.2 if is_peak else 6.0,
        }
        if is_peak:
            annotate_kwargs["bbox"] = {
                "boxstyle": "round,pad=0.22",
                "facecolor": pal.peak_badge_bg,
                "edgecolor": pal.curve_blue,
                "linewidth": 0.85,
                "alpha": 0.95,
            }
        else:
            annotate_kwargs["path_effects"] = halo
        ax.annotate(text, **annotate_kwargs)


def _draw_milestones(
    ax: Axes, lanes_ax: Axes | None, job: Mapping[str, Any], pal: ChartPalette, *, is_zh: bool
) -> None:
    stops = [
        s
        for s in (job.get("stops") or ())
        if math.isfinite(float(s["x"])) and math.isfinite(float(s["y"]))
    ]
    if not stops:
        if lanes_ax is not None:
            lanes_ax.set_visible(False)
        ax.set_xticks([])
        ax.set_yticks([])
        ax.text(
            0.5,
            0.5,
            "暂无有效测量" if is_zh else "No validated measurements yet",
            transform=ax.transAxes,
            ha="center",
            va="center",
            color=pal.ink_muted,
        )
        return
    xs = [float(s["x"]) for s in stops]
    ys = [_clamp_plottable(float(s["y"])) for s in stops]
    is_cont = bool(job.get("is_continuous"))
    end_x = float(job.get("end_x") or (xs[-1] if xs else 1.0))
    if is_cont:
        span_x = max(end_x - min(0.0, xs[0]), 0.4)
        x_left, x_right = min(0.0, xs[0]) - span_x * 0.035, max(xs[-1], end_x) + span_x * 0.055
    else:
        x_left, x_right = -0.42, max(0.6, (len(stops) - 1) + 0.48)
    ax.set_xlim(x_left, x_right)
    ref_boxes = _draw_references_and_ylim(ax, pal, job, ys, x_left, x_right)
    _style_axes(
        ax,
        pal,
        y_label=str(job["y_label"]),
        x_label=None if lanes_ax else str(job["x_label"]),
        y_mode=str(job["y_mode"]),
        is_continuous=is_cont,
        x_axis=str(job["x_axis"]),
    )
    if not is_cont:
        ax.set_xticks(xs, [str(i) for i in range(len(xs))])

    if len(xs) >= 2:
        floor_y = (
            _clamp_plottable(float(job["baseline_y"]))
            if (job.get("baseline_y") is not None and math.isfinite(float(job["baseline_y"])))
            else ys[0]
        )
        ax.fill_between(xs, floor_y, ys, color=pal.curve_glow, alpha=0.14, zorder=1.6)
    ax.plot(xs, ys, color=pal.curve_glow, lw=5.5, alpha=0.20, zorder=3.6)
    ax.plot(xs, ys, color=pal.curve_blue, lw=2.3, zorder=3.9)
    ax.scatter(
        xs[:-1],
        ys[:-1],
        s=42,
        facecolor=pal.curve_blue,
        edgecolor=pal.canvas_bg,
        linewidth=1.3,
        zorder=5.0,
    )
    ax.scatter(
        [xs[-1]],
        [ys[-1]],
        s=150,
        facecolor=(56 / 255, 189 / 255, 248 / 255, 0.22),
        edgecolor=_PEAK_RING_CYAN,
        linewidth=1.1,
        zorder=5.2,
    )
    ax.scatter(
        [xs[-1]],
        [ys[-1]],
        s=60,
        facecolor=pal.curve_blue,
        edgecolor=pal.canvas_bg,
        linewidth=1.7,
        zorder=5.3,
    )
    _place_clean_callouts(
        ax,
        pal,
        [
            (
                float(s["x"]),
                _clamp_plottable(float(s["y"])),
                str(s["badge"]),
                str(s["label"]),
                bool(s["is_baseline"]),
            )
            for s in stops
        ],
        x_left=x_left,
        x_right=x_right,
        reserved_boxes=ref_boxes,
    )
    _attach_legend(ax, pal, has_baseline=job.get("baseline_y") is not None, is_zh=is_zh)
    if lanes_ax is not None and isinstance(tl := job.get("activity_timeline"), Mapping):
        _draw_activity_lanes(
            lanes_ax,
            ax,
            tl,
            pal,
            divisor={"h": 3600.0, "m": 60.0}.get(str(job.get("unit_suffix") or ""), 1.0),
            x_left=x_left,
            x_right=x_right,
            x_label=str(job["x_label"]),
            is_zh=is_zh,
        )


def _draw_search(
    ax: Axes, lanes_ax: Axes | None, job: Mapping[str, Any], pal: ChartPalette, *, is_zh: bool
) -> None:
    jumps = [
        j
        for j in (job.get("jumps") or ())
        if math.isfinite(float(j["x"])) and math.isfinite(float(j["y"]))
    ]
    raw_step_xs = [float(x) for x in (job.get("step_xs") or ())]
    raw_step_ys = [float(y) for y in (job.get("step_ys") or ())]
    step_pairs = [
        (x, _clamp_plottable(y))
        for x, y in zip(raw_step_xs, raw_step_ys, strict=False)
        if math.isfinite(x) and math.isfinite(y)
    ]
    step_xs = [x for x, _ in step_pairs]
    step_ys = [y for _, y in step_pairs]
    trial_pts: list[tuple[float, float, bool, bool]] = []
    for t in job.get("trials") or ():
        if len(t) >= 2:
            tx, ty = float(t[0]), float(t[1])
            is_disq = bool(t[2]) if len(t) >= 3 else False
            is_ref = bool(t[3]) if len(t) >= 4 else False
            if math.isfinite(tx) and math.isfinite(ty):
                trial_pts.append((tx, _clamp_plottable(ty), is_disq, is_ref))
    valid_pts = [(tx, ty) for tx, ty, is_disq, is_ref in trial_pts if not is_disq and not is_ref]
    ref_pts = [(tx, ty) for tx, ty, is_disq, is_ref in trial_pts if not is_disq and is_ref]
    disq_pts = [(tx, ty) for tx, ty, is_disq, _ in trial_pts if is_disq]

    scale_ys = [*step_ys, *(ty for _, ty in valid_pts), *(ty for _, ty in ref_pts)]
    all_ys = scale_ys or [ty for _, ty in disq_pts]
    if not all_ys:
        if lanes_ax is not None:
            lanes_ax.set_visible(False)
        ax.set_xticks([])
        ax.set_yticks([])
        ax.text(
            0.5,
            0.5,
            "暂无测量数据" if is_zh else "No numeric measurements yet",
            transform=ax.transAxes,
            ha="center",
            va="center",
            color=pal.ink_muted,
        )
        return
    is_cont = bool(job.get("is_continuous"))
    end_x_raw = float(job.get("end_x") or 1.0)
    all_xs = [
        *step_xs,
        *(tx for tx, _ in valid_pts),
        *(tx for tx, _ in ref_pts),
        *(tx for tx, _ in disq_pts),
        *([end_x_raw] if math.isfinite(end_x_raw) else []),
    ]
    min_x, max_x = min(0.0, min(all_xs)), max(all_xs)
    x_span = max(max_x - min_x, 0.25 if is_cont else 1.0)
    x_left, x_right = min_x - x_span * 0.035, max_x + x_span * 0.05
    ax.set_xlim(x_left, x_right)
    ref_boxes = _draw_references_and_ylim(ax, pal, job, all_ys, x_left, x_right)
    _style_axes(
        ax,
        pal,
        y_label=str(job["y_label"]),
        x_label=None if lanes_ax else str(job["x_label"]),
        y_mode=str(job["y_mode"]),
        is_continuous=is_cont,
        x_axis=str(job["x_axis"]),
    )
    if not is_cont:
        ax.xaxis.set_major_locator(MaxNLocator(nbins=8, integer=True))

    if len(step_xs) >= 2:
        if job.get("baseline_y") is not None and math.isfinite(float(job["baseline_y"])):
            ax.fill_between(
                step_xs,
                _clamp_plottable(float(job["baseline_y"])),
                step_ys,
                step="post",
                color=pal.curve_glow,
                alpha=0.12,
                zorder=1.6,
            )
        ax.step(
            step_xs, step_ys, where="post", color=pal.curve_glow, lw=5.5, alpha=0.18, zorder=3.8
        )
        ax.step(step_xs, step_ys, where="post", color=pal.curve_blue, lw=2.3, zorder=4.1)

    # Never plot disqualified/invalidated scores as valid dots; show only in-bounds muted `×`
    # markers when below the clutter threshold so invalidated cheating spikes never mislead readers.
    y_lo, y_hi = ax.get_ylim()
    visible_disq = [(tx, ty) for tx, ty in disq_pts if y_lo <= ty <= y_hi]
    plot_disq = visible_disq if len(visible_disq) <= _MAX_DISQUALIFIED_MARKERS else []
    if plot_disq:
        ax.scatter(
            [tx for tx, _ in plot_disq],
            [ty for _, ty in plot_disq],
            s=26,
            marker="x",
            color=pal.disq_cross,
            linewidths=1.25,
            alpha=0.60,
            zorder=2.5,
        )
    if ref_pts:
        ax.scatter(
            [tx for tx, _ in ref_pts],
            [ty for _, ty in ref_pts],
            s=30,
            facecolor=pal.canvas_bg,
            edgecolor=pal.ref_dot,
            linewidths=1.35,
            alpha=0.85,
            zorder=3.0,
        )
    if valid_pts:
        ax.scatter(
            [tx for tx, _ in valid_pts],
            [ty for _, ty in valid_pts],
            s=30,
            facecolor=pal.valid_dot,
            edgecolor=pal.canvas_bg,
            linewidths=0.6,
            alpha=0.78,
            zorder=4.3,
        )
    if jumps:
        jxs = [float(j["x"]) for j in jumps]
        jys = [_clamp_plottable(float(j["y"])) for j in jumps]
        ax.scatter(
            jxs[:-1],
            jys[:-1],
            s=42,
            facecolor=pal.curve_blue,
            edgecolor=pal.canvas_bg,
            linewidth=1.3,
            zorder=5.1,
        )
        ax.scatter(
            [jxs[-1]],
            [jys[-1]],
            s=150,
            facecolor=(56 / 255, 189 / 255, 248 / 255, 0.22),
            edgecolor=_PEAK_RING_CYAN,
            linewidth=1.1,
            zorder=5.2,
        )
        ax.scatter(
            [jxs[-1]],
            [jys[-1]],
            s=60,
            facecolor=pal.curve_blue,
            edgecolor=pal.canvas_bg,
            linewidth=1.7,
            zorder=5.3,
        )
        _place_clean_callouts(
            ax,
            pal,
            [
                (
                    float(j["x"]),
                    _clamp_plottable(float(j["y"])),
                    str(j["badge"]),
                    str(j["label"]),
                    bool(j["is_baseline"]),
                )
                for j in jumps
            ],
            x_left=x_left,
            x_right=x_right,
            reserved_boxes=ref_boxes,
        )
    _attach_legend(
        ax,
        pal,
        has_baseline=job.get("baseline_y") is not None and math.isfinite(float(job["baseline_y"])),
        has_best=bool(step_xs),
        has_valid_trials=bool(valid_pts),
        has_ref_trials=bool(ref_pts),
        has_disq_trials=bool(plot_disq),
        is_zh=is_zh,
    )
    if lanes_ax is not None and isinstance(tl := job.get("activity_timeline"), Mapping):
        _draw_activity_lanes(
            lanes_ax,
            ax,
            tl,
            pal,
            divisor={"h": 3600.0, "m": 60.0}.get(str(job.get("unit_suffix") or ""), 1.0),
            x_left=x_left,
            x_right=x_right,
            x_label=str(job["x_label"]),
            is_zh=is_zh,
        )


def _attach_legend(
    ax: Axes,
    pal: ChartPalette,
    *,
    has_baseline: bool,
    is_zh: bool,
    has_best: bool = True,
    has_valid_trials: bool = False,
    has_ref_trials: bool = False,
    has_disq_trials: bool = False,
) -> None:
    handles: list[Any] = []
    labels: list[str] = []
    if has_baseline:
        handles.append(Line2D([0], [0], color=_BASELINE_CORAL, lw=1.25, linestyle=(0, (5, 3))))
        labels.append("基线" if is_zh else "Baseline")
    if has_best:
        handles.append(Line2D([0], [0], color=pal.curve_blue, lw=2.2))
        labels.append("当前最优" if is_zh else "Best")
    if has_valid_trials:
        handles.append(
            Line2D(
                [0],
                [0],
                linestyle="none",
                marker="o",
                markersize=4.8,
                markerfacecolor=pal.valid_dot,
                markeredgecolor="none",
                alpha=0.72,
            )
        )
        labels.append("正式评测" if is_zh else "Valid")
    if has_ref_trials:
        handles.append(
            Line2D(
                [0],
                [0],
                linestyle="none",
                marker="o",
                markersize=4.8,
                markerfacecolor=pal.canvas_bg,
                markeredgecolor=pal.ref_dot,
                markeredgewidth=1.35,
                alpha=0.9,
            )
        )
        labels.append("快筛参考" if is_zh else "Fast-screen")
    if has_disq_trials:
        handles.append(
            Line2D(
                [0],
                [0],
                linestyle="none",
                marker="x",
                markersize=4.8,
                markeredgecolor=pal.disq_cross,
                markeredgewidth=1.25,
                alpha=0.75,
            )
        )
        labels.append("无效/退役" if is_zh else "Invalidated")
    if not handles:
        return
    ax.legend(
        handles,
        labels,
        loc="lower right",
        bbox_to_anchor=(1.0, 1.02),
        ncol=len(labels),
        frameon=False,
        fontsize=8.2,
        labelcolor=pal.ink_secondary,
        handlelength=1.3,
        columnspacing=1.0,
        handletextpad=0.4,
        borderaxespad=0.0,
    )


def _format_lane_summary(lane: Mapping[str, Any], *, is_zh: bool) -> str:
    """Format the right-hand lane duration + cost text, distinguishing folded seat-time honestly."""
    spans = lane.get("spans") or ()
    work_s = float(lane.get("active_work_seconds") or 0.0)
    if work_s <= 0.0 and spans and not lane.get("is_configured_idle"):
        work_s = sum(
            max(0.0, float(sp["end_seconds"]) - float(sp["start_seconds"])) for sp in spans
        )
    folded_seats = int(lane.get("folded_seat_count") or 1)
    if work_s <= 0.0:
        dur_lbl = "未运行" if is_zh else "Idle"
    elif folded_seats > 1:
        dur_txt = _fmt_dur(work_s, is_zh=is_zh)
        dur_lbl = f"{dur_txt}席位时" if is_zh else f"{dur_txt} seat-time"
    else:
        dur_lbl = _fmt_dur(work_s, is_zh=is_zh)
    cost = float(lane.get("cost_usd") or 0.0)
    if lane.get("has_cost") and cost > 0:
        return f"{dur_lbl}  ${cost:.2f}" if cost < 10 else f"{dur_lbl}  ${cost:.1f}"
    return dur_lbl


def _draw_activity_lanes(
    lanes_ax: Axes,
    score_ax: Axes,
    timeline: Mapping[str, Any],
    pal: ChartPalette,
    *,
    divisor: float,
    x_left: float,
    x_right: float,
    x_label: str,
    is_zh: bool,
) -> None:
    """Render activity lanes and non-overlapping pause-seam pills (#94)."""
    lanes = timeline.get("lanes") or ()
    seams = timeline.get("pause_seams") or ()
    is_two_layer = bool(timeline.get("is_two_layer"))
    y_top = (
        -1.95
        if (is_two_layer and seams)
        else (-1.75 if seams else (-1.05 if is_two_layer else -0.55))
    )
    y_bot = max(1.0, len(lanes) - 0.35)

    lanes_ax.set_xlim(x_left, x_right)
    lanes_ax.set_ylim(y_bot, y_top)
    score_ax.tick_params(axis="x", labelbottom=False, length=0)
    score_ax.grid(which="major", axis="x", color=pal.grid, lw=0.75, zorder=0.4)
    lanes_ax.grid(which="major", axis="x", color=pal.grid, lw=0.75, zorder=0.4)
    for side in ("top", "right", "left"):
        lanes_ax.spines[side].set_visible(False)
    lanes_ax.spines["bottom"].set_color(pal.spine)
    lanes_ax.set_yticks([])
    lanes_ax.set_xlabel(
        x_label, fontsize=9.6, fontweight=FONT_SEMIBOLD, color=pal.ink_slate, labelpad=6
    )
    lanes_ax.xaxis.set_major_formatter(
        FuncFormatter(lambda v, _: "" if v < -1e-9 else format_plain_axis_number(v))
    )

    x_span = max(1e-6, x_right - x_left)
    rail_x0, rail_x1 = (
        max(0.0, x_left),
        min(x_right, float(timeline.get("end_seconds") or 0.0) / max(1e-9, divisor)),
    )
    fg_polys: list[list[tuple[float, float]]] = []
    fg_colors: list[tuple[float, float, float, float]] = []
    bg_polys: list[list[tuple[float, float]]] = []
    bg_colors: list[tuple[float, float, float, float]] = []
    min_w = x_span * 0.004

    for idx, lane in enumerate(lanes):
        ry = float(idx)
        lanes_ax.add_patch(
            FancyBboxPatch(
                (rail_x0, ry - 0.27),
                max(1e-6, rail_x1 - rail_x0),
                0.54,
                boxstyle="round,pad=0",
                facecolor=pal.rail_bg if idx % 2 == 0 else pal.rail_alt_bg,
                edgecolor="none",
                zorder=0.9,
            )
        )
        lanes_ax.text(
            -0.015,
            ry,
            str(lane.get("label") or ""),
            transform=lanes_ax.get_yaxis_transform(),
            ha="right",
            va="center",
            fontsize=8.3,
            color=pal.ink_slate,
            clip_on=False,
        )
        r_lbl = _format_lane_summary(lane, is_zh=is_zh)
        lanes_ax.text(
            1.012,
            ry,
            r_lbl,
            transform=lanes_ax.get_yaxis_transform(),
            ha="left",
            va="center",
            fontsize=7.8,
            color=pal.ink_secondary,
            clip_on=False,
        )

        for sp in lane.get("spans") or ():
            x0, x1 = float(sp["start_seconds"]) / divisor, float(sp["end_seconds"]) / divisor
            if x1 - x0 < min_w:
                x1 = min(x_right, x0 + min_w)
            poly = [(x0, ry - 0.26), (x1, ry - 0.26), (x1, ry + 0.26), (x0, ry + 0.26)]
            if sp.get("is_background_compute"):
                bg_polys.append(poly)
                bg_colors.append(mcolors.to_rgba(_COLOR_MEASURING_BG, 0.24))
            else:
                fg_polys.append(poly)
                fg_colors.append(mcolors.to_rgba(_span_hex(sp, pal), 0.90))

    if bg_polys:
        lanes_ax.add_collection(
            PolyCollection(
                bg_polys,
                facecolors=bg_colors,
                edgecolors=mcolors.to_rgba(_COLOR_MEASURING_FG, 0.5),
                linewidths=0.6,
                zorder=2.0,
            )
        )
    if fg_polys:
        lanes_ax.add_collection(
            PolyCollection(fg_polys, facecolors=fg_colors, edgecolors="none", zorder=3.0)
        )

    # Render two-layer group header & divider between outer and inner lanes when present.
    if is_two_layer:
        outer_lbl = str(timeline.get("outer_label") or ("外层 RSI" if is_zh else "Outer RSI"))
        inner_lbl = str(timeline.get("inner_label") or ("内层任务" if is_zh else "Inner Task"))
        lanes_ax.text(
            x_left + x_span * 0.01,
            y_top + 0.06,
            f"{outer_lbl} / {inner_lbl}",
            ha="left",
            va="top",
            fontsize=7.3,
            fontweight=FONT_SEMIBOLD,
            color=pal.ink_secondary,
            zorder=4.7,
        )
        prev_group = str(lanes[0].get("group_label") or "") if lanes else ""
        for idx, lane in enumerate(lanes[1:], start=1):
            cur_group = str(lane.get("group_label") or "")
            if cur_group != prev_group:
                lanes_ax.axhline(
                    idx - 0.5,
                    color=pal.divider_spine,
                    lw=0.85,
                    linestyle=(0, (4, 3)),
                    alpha=0.8,
                    zorder=1.6,
                )
                prev_group = cur_group

    # Fix #94: collision-free pause-seam pill placement (staggered lanes & minimum horizontal clearance).
    placed_pill_boxes: list[tuple[float, float, int]] = []
    # Reserve left band if two-layer header is present so pause pills never overlap headers.
    if is_two_layer:
        placed_pill_boxes.append((x_left, x_left + x_span * 0.24, 0))
    for seam in seams:
        sx = float(seam["active_seconds"]) / max(1e-9, divisor)
        if not (x_left + x_span * 0.02 <= sx <= x_right - x_span * 0.02):
            continue
        score_ax.axvline(
            sx, color=pal.ink_faint, lw=0.85, linestyle=(0, (3, 3)), alpha=0.45, zorder=1.4
        )
        lanes_ax.axvline(
            sx, color=pal.spine, lw=0.95, linestyle=(0, (3, 3)), alpha=0.65, zorder=2.3
        )
        dur_txt = _fmt_dur(float(seam["wall_pause_seconds"]), is_zh=is_zh)
        lbl = f"暂停 {dur_txt}" if is_zh else f"Paused {dur_txt}"
        half_w = max(x_span * 0.065, x_span * (0.011 * visual_text_units(lbl) + 0.018))
        px = max(x_left + half_w, min(x_right - half_w, sx))
        chosen_row: int | None = None
        for row_idx in (0, 1):
            if not any(
                r == row_idx and not (px + half_w <= pl or px - half_w >= pr)
                for pl, pr, r in placed_pill_boxes
            ):
                chosen_row = row_idx
                break
        if chosen_row is None:
            continue
        placed_pill_boxes.append((px - half_w, px + half_w, chosen_row))
        pill_y = y_top + 0.06 + (0.72 * chosen_row)
        lanes_ax.text(
            px,
            pill_y,
            lbl,
            ha="center",
            va="top",
            fontsize=7.1,
            fontweight=500,
            color=pal.ink_muted,
            bbox={
                "boxstyle": "round,pad=0.14",
                "facecolor": pal.pause_pill_bg,
                "edgecolor": pal.divider_spine,
                "linewidth": 0.6,
            },
            zorder=4.8,
        )

    handles = [
        Patch(facecolor=_COLOR_WORKING_MATURE, label="已采纳" if is_zh else "Adopted"),
        Patch(facecolor=_COLOR_MEASURING_FG, label="实验执行" if is_zh else "Eval"),
        Patch(facecolor=_COLOR_REVIEWING, label="独立审查" if is_zh else "Review"),
        Patch(facecolor=_COLOR_OVERSIGHT, label="巡检" if is_zh else "Watchdog"),
    ]
    lanes_ax.legend(
        handles=handles,
        loc="lower right",
        bbox_to_anchor=(1.0, 1.02),
        ncol=4,
        frameon=False,
        fontsize=7.6,
        labelcolor=pal.ink_secondary,
        handlelength=1.0,
    )


def _span_hex(sp: Mapping[str, Any], pal: ChartPalette) -> str:
    if sp.get("is_intervention"):
        return _COLOR_INTERVENTION
    kind = str(sp.get("kind") or "working")
    fixed = {
        "oversight": _COLOR_OVERSIGHT,
        "reviewing": _COLOR_REVIEWING,
        "measuring": _COLOR_MEASURING_FG,
        "supervising": _COLOR_SUPERVISING,
        "coordinating": pal.coordinating,
    }
    if kind in fixed:
        return fixed[kind]
    out = sp.get("node_outcome")
    return (
        _COLOR_WORKING_MATURE
        if out == "mature"
        else (
            _COLOR_REVIEWING
            if out == "reference"
            else (pal.ink_muted if out in ("retired", "rejected") else _COLOR_WORKING_ACTIVE)
        )
    )


def _fmt_dur(seconds: float, *, is_zh: bool) -> str:
    s = max(0.0, float(seconds))
    if s < 60.0:
        return f"{max(1, round(s))} 秒" if is_zh else f"{max(1, round(s))}s"
    if s < 3600.0:
        return f"{max(1, round(s / 60.0))} 分钟" if is_zh else f"{max(1, round(s / 60.0))}m"
    h = s / 3600.0
    fmt = f"{h:.0f}" if h >= 10.0 else f"{h:.1f}"
    return f"{fmt} 小时" if is_zh else f"{fmt}h"


def _run_serve_loop(
    *,
    has_cjk_font: bool,
    idle_timeout_seconds: float = CHART_WORKER_IDLE_TIMEOUT_SECONDS,
    max_jobs: int = CHART_WORKER_MAX_JOBS,
) -> int:
    """Serve sequential JSONL `{jobs: [...]}` batches with idle auto-exit and job-count recycling."""
    lines: queue.Queue[str | None] = queue.Queue()

    def _read_stdin() -> None:
        try:
            for raw_line in sys.stdin:
                lines.put(raw_line)
        except OSError:
            pass
        finally:
            lines.put(None)

    threading.Thread(
        target=_read_stdin,
        name="forersi-chart-worker-stdin",
        daemon=True,
    ).start()

    timeout = idle_timeout_seconds if idle_timeout_seconds > 0.0 else None
    jobs_rendered = 0
    while True:
        try:
            raw_line = lines.get(timeout=timeout)
        except queue.Empty:
            return 0
        if raw_line is None:
            return 0
        stripped = raw_line.strip()
        if not stripped:
            continue
        batch_count = 0
        succeeded: list[str] = []
        errors: list[dict[str, str]] = []
        try:
            payload = json.loads(stripped)
            jobs = payload.get("jobs") if isinstance(payload, dict) else []
            if isinstance(jobs, list):
                for job in jobs:
                    if not isinstance(job, Mapping):
                        continue
                    batch_count += 1
                    try:
                        render_worker_job(job, has_cjk_font=has_cjk_font)
                        if out_png := job.get("output_png"):
                            succeeded.append(str(out_png))
                    except Exception as job_error:
                        errors.append(
                            {
                                "output_png": str(job.get("output_png") or ""),
                                "error": f"{type(job_error).__name__}: {job_error}",
                            }
                        )
            jobs_rendered += max(1, batch_count)
            recycled = max_jobs > 0 and jobs_rendered >= max_jobs
            reply_payload: dict[str, Any] = {
                "ok": not errors,
                "succeeded": succeeded,
                "recycled": recycled,
            }
            if errors:
                reply_payload["errors"] = errors
                reply_payload["error"] = errors[0]["error"]
            sys.stdout.write(json.dumps(reply_payload, separators=(",", ":")) + "\n")
            sys.stdout.flush()
            if recycled:
                return 0
        except Exception as error:
            jobs_rendered += max(1, batch_count)
            recycled = max_jobs > 0 and jobs_rendered >= max_jobs
            sys.stdout.write(
                json.dumps(
                    {
                        "ok": False,
                        "succeeded": succeeded,
                        "error": f"{type(error).__name__}: {error}",
                        "recycled": recycled,
                    },
                    separators=(",", ":"),
                )
                + "\n"
            )
            sys.stdout.flush()
            if recycled:
                return 0


def main() -> int:
    """Render `{jobs: [...]}` from stdin once, or serve persistent JSONL batches with `--serve`."""
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--serve", action="store_true")
    parser.add_argument(
        "--idle-timeout",
        type=float,
        default=CHART_WORKER_IDLE_TIMEOUT_SECONDS,
    )
    parser.add_argument(
        "--max-jobs",
        type=int,
        default=CHART_WORKER_MAX_JOBS,
    )
    args, _ = parser.parse_known_args(sys.argv[1:])
    serve_mode = bool(args.serve)
    jobs: list[Any] = []
    if not serve_mode:
        raw = sys.stdin.buffer.read()
        if not raw.strip():
            return 0
        payload = json.loads(raw.decode("utf-8"))
        raw_jobs = payload.get("jobs") if isinstance(payload, dict) else []
        if not isinstance(raw_jobs, list) or not raw_jobs:
            return 0
        jobs = raw_jobs
    families, has_cjk_font = _resolve_verified_cjk_fonts()
    with (
        rc_context(
            {
                "font.family": "sans-serif",
                "font.sans-serif": families,
                "axes.unicode_minus": False,
                "mathtext.fontset": "dejavusans",
                "mathtext.default": "regular",
                "svg.fonttype": "none",
            }
        ),
        warnings.catch_warnings(),
    ):
        warnings.filterwarnings(
            "ignore", message=r"Glyph .* missing from font", category=UserWarning
        )
        if serve_mode:
            return _run_serve_loop(
                has_cjk_font=has_cjk_font,
                idle_timeout_seconds=float(args.idle_timeout),
                max_jobs=int(args.max_jobs),
            )
        for job in jobs:
            if isinstance(job, Mapping):
                render_worker_job(job, has_cjk_font=has_cjk_font)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
