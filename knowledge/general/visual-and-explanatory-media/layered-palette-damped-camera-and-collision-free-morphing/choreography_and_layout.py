# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Palette hierarchy, spring-damping kinematics, perceptual camera zoom, and AABB morph layout verifier.

Verification flow:
    PaletteHierarchySpec --> audit_palette_hierarchy (WCAG contrast + tonal fill vs wireframe/neon)
    SpringSpec           --> damping_ratio & peak_overshoot + exponential_decay_step + perceptual_camera_zoom
    MorphTermTrack[]     --> compute_track_arc_lift_px + staggered_arc_morph_state + audit_stage_layout
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass

__all__ = [
    "BoundingBox2D",
    "LayoutAuditReport",
    "MorphTermTrack",
    "PaletteAuditReport",
    "PaletteHierarchySpec",
    "SpringSpec",
    "audit_palette_hierarchy",
    "audit_stage_layout",
    "compute_min_arc_lift_px",
    "compute_track_arc_lift_px",
    "exponential_decay_step",
    "perceptual_camera_zoom",
    "staggered_arc_morph_state",
    "wcag_contrast_ratio",
]

_REMOVED_EXIT_END_P = 0.35
_CONSERVED_MOVE_START_P = 0.20
_CONSERVED_MOVE_END_P = 0.80
_ADDED_ENTRY_START_P = 0.75
_BOX_EMIT_OPACITY = 0.15


@dataclass(frozen=True, slots=True)
class PaletteHierarchySpec:
    """Color and volumetric layer specification for one programmatic animation scene."""

    background_hex: str
    primary_text_hex: str
    active_accent_hexes: tuple[str, ...]
    volumetric_fill_alphas: tuple[float, ...]
    hero_height_ratio: float
    inactive_context_opacity: float = 0.24


@dataclass(frozen=True, slots=True)
class PaletteAuditReport:
    """Audit result separating rich layered palettes from bare wireframes and neon clutter."""

    is_balanced_rich_palette: bool
    text_contrast_ratio: float
    min_accent_contrast_ratio: float
    violations: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class SpringSpec:
    """Second-order harmonic oscillator parameters `m * x'' + c * x' + k * (x - x*) = 0`."""

    mass: float
    stiffness: float
    damping: float

    def __post_init__(self) -> None:
        if self.mass <= 0.0 or not math.isfinite(self.mass):
            raise ValueError(f"mass must be finite and > 0, got {self.mass}")
        if self.stiffness <= 0.0 or not math.isfinite(self.stiffness):
            raise ValueError(f"stiffness must be finite and > 0, got {self.stiffness}")
        if self.damping < 0.0 or not math.isfinite(self.damping):
            raise ValueError(f"damping must be finite and >= 0, got {self.damping}")

    @property
    def natural_frequency(self) -> float:
        """Return undamped angular natural frequency `omega_n = sqrt(k / m)`."""
        return math.sqrt(self.stiffness / self.mass)

    @property
    def damping_ratio(self) -> float:
        """Return dimensionless damping ratio `zeta = c / (2 * sqrt(m * k))`."""
        return self.damping / (2.0 * math.sqrt(self.mass * self.stiffness))

    @property
    def peak_overshoot(self) -> float:
        """Return analytical step-response fractional peak overshoot `M_p`."""
        zeta = self.damping_ratio
        if zeta >= 1.0:
            return 0.0
        if zeta <= 0.0:
            return 1.0
        return math.exp((-math.pi * zeta) / math.sqrt(1.0 - zeta * zeta))


@dataclass(frozen=True, slots=True)
class BoundingBox2D:
    """Axis-aligned 2D stage bounding box `(left, top, right, bottom)` in stage coordinates."""

    label: str
    left: float
    top: float
    right: float
    bottom: float
    opacity: float = 1.0

    def __post_init__(self) -> None:
        if self.right < self.left or self.bottom < self.top:
            raise ValueError(f"Invalid BoundingBox2D bounds for {self.label!r}")

    @property
    def width(self) -> float:
        return self.right - self.left

    @property
    def height(self) -> float:
        return self.bottom - self.top


@dataclass(frozen=True, slots=True)
class MorphTermTrack:
    """One equation sub-expression classified as `'removed'`, `'conserved'`, or `'added'`.

    `arc_lift_px` is signed in stage coordinates (`+x` right, `+y` down): positive values lift
    upward (`-y`) and negative values arc downward (`+y`).
    """

    key: str
    role: str
    start_center: tuple[float, float]
    end_center: tuple[float, float]
    size: tuple[float, float]
    arc_lift_px: float = 0.0


@dataclass(frozen=True, slots=True)
class LayoutAuditReport:
    """Spatial collision and safe-margin verification report for one rendered frame."""

    is_collision_free: bool
    out_of_margin_labels: tuple[str, ...]
    overlapping_pairs: tuple[tuple[str, str], ...]


def wcag_contrast_ratio(hex_a: str, hex_b: str) -> float:
    """Return WCAG 2.1 contrast ratio `(L_bright + 0.05) / (L_dark + 0.05)` in `[1, 21]`."""
    lum_a = _relative_luminance(_parse_hex_rgb(hex_a))
    lum_b = _relative_luminance(_parse_hex_rgb(hex_b))
    bright, dark = (lum_a, lum_b) if lum_a >= lum_b else (lum_b, lum_a)
    return (bright + 0.05) / (dark + 0.05)


def audit_palette_hierarchy(spec: PaletteHierarchySpec) -> PaletteAuditReport:
    """Verify five-layer tonal richness, WCAG contrast, and semantic hue restraint.

    Rejects both bare monochrome wireframes (volumetric fills `< 0.08`, undersized hero `< 0.38`,
    or `< 2` semantic accent hues) and garish neon overload (`> 3` competing accent hues, opaque
    fills `> 0.65`, pure `#FFFFFF` / `#000000` unshaded ground, `>= 2` full-saturation RGB neon
    primaries, or inactive context opacity outside `[0.15, 0.35]`).
    """
    violations: list[str] = []
    bg_rgb = _parse_hex_rgb(spec.background_hex)
    text_contrast = wcag_contrast_ratio(spec.background_hex, spec.primary_text_hex)
    if text_contrast < 4.5:
        violations.append("low_primary_text_contrast")

    if bg_rgb in ((255, 255, 255), (0, 0, 0)) and not spec.volumetric_fill_alphas:
        violations.append("stark_unshaded_ground")

    if not spec.volumetric_fill_alphas or max(spec.volumetric_fill_alphas) < 0.08:
        violations.append("bare_wireframe_missing_volumetric_fill")
    if any(alpha > 0.65 for alpha in spec.volumetric_fill_alphas):
        violations.append("opaque_fill_blocks_grid_and_vectors")

    if len(spec.active_accent_hexes) < 2:
        violations.append("monochrome_lack_of_semantic_hue_separation")
    elif len(spec.active_accent_hexes) > 3:
        violations.append("multi_hue_neon_overload")

    accent_contrasts = [
        wcag_contrast_ratio(spec.background_hex, hue) for hue in spec.active_accent_hexes
    ]
    min_accent_contrast = min(accent_contrasts) if accent_contrasts else 1.0
    if min_accent_contrast < 3.0:
        violations.append("low_graphical_accent_contrast")

    neon_count = sum(
        1 for hue in spec.active_accent_hexes if _hsv_saturation(_parse_hex_rgb(hue)) > 0.94
    )
    if neon_count >= 2:
        violations.append("harsh_full_saturation_neon_primaries")

    if spec.hero_height_ratio < 0.38:
        violations.append("undersized_hero_empty_stage")
    if not (0.15 <= spec.inactive_context_opacity <= 0.35):
        violations.append("missing_focus_staging_opacity_retreat")

    return PaletteAuditReport(
        is_balanced_rich_palette=not violations,
        text_contrast_ratio=text_contrast,
        min_accent_contrast_ratio=min_accent_contrast,
        violations=tuple(violations),
    )


def exponential_decay_step(
    current: float,
    target: float,
    *,
    decay_rate: float,
    dt_seconds: float,
) -> float:
    """Advance `current` toward `target` using frame-rate-independent exponential decay."""
    if decay_rate < 0.0 or dt_seconds < 0.0:
        raise ValueError("decay_rate and dt_seconds must be >= 0.")
    return target + (current - target) * math.exp(-decay_rate * dt_seconds)


def perceptual_camera_zoom(z_start: float, z_end: float, eased_progress: float) -> float:
    """Interpolate camera zoom logarithmically `z_0 * (z_1 / z_0)^u` for uniform visual expansion."""
    if z_start <= 0.0 or z_end <= 0.0:
        raise ValueError("Camera zoom bounds must be strictly positive.")
    u = min(1.0, max(0.0, eased_progress))
    return z_start * math.pow(z_end / z_start, u)


def compute_min_arc_lift_px(
    moving_height: float,
    obstacle_height: float,
    *,
    gutter_px: float = 4.0,
    shoulder_u: float = 0.15,
    safety_pad_px: float = 1.0,
) -> float:
    """Compute minimum sinusoidal arc amplitude `h_arc` clearing an inline obstacle across `[shoulder_u, 1 - shoulder_u]`."""
    if moving_height <= 0.0 or obstacle_height <= 0.0:
        raise ValueError("Term heights must be strictly positive.")
    if not (0.005 <= shoulder_u <= 0.5):
        raise ValueError(f"shoulder_u must lie in [0.005, 0.5], got {shoulder_u}")
    vertical_clearance = (
        0.5 * (moving_height + obstacle_height) + max(0.0, gutter_px) + max(0.0, safety_pad_px)
    )
    return vertical_clearance / math.sin(math.pi * shoulder_u)


def compute_track_arc_lift_px(
    moving_key: str,
    tracks: Sequence[MorphTermTrack],
    *,
    gutter_px: float = 4.0,
    visible_opacity_threshold: float = 0.18,
    safety_pad_px: float = 1.0,
) -> float:
    """Derive signed oriented-normal arc lift `h_arc` for `moving_key` from 2D AABB overlap intervals.

    Returns `0.0` for stationary anchors or tracks that already maintain vertical clearance across
    every horizontal-overlap interval (such as fraction numerator/denominator rows or multi-line
    derivations). When a 2D baseline collision occurs on `[u_0, u_1]`, routes rightward motion
    (`dx > 0`) along an upward arc (`h_arc > 0`, `-y`) and leftward motion (`dx < 0`) along a
    downward arc (`h_arc < 0`, `+y`) so counter-moving swaps separate cleanly without mid-air clash.
    """
    moving = next((t for t in tracks if t.key == moving_key), None)
    if moving is None or moving.role != "conserved":
        raise ValueError(f"Track {moving_key!r} must exist with role='conserved'.")

    x_a0, y_a0 = moving.start_center
    x_a1, y_a1 = moving.end_center
    dx_a = x_a1 - x_a0
    dy_a = y_a1 - y_a0
    if math.hypot(dx_a, dy_a) <= 1e-9:
        return 0.0

    w_a, h_a = moving.size
    pad_g = max(0.0, gutter_px)
    pad_s = max(0.0, safety_pad_px)
    vis_alpha = max(_BOX_EMIT_OPACITY, visible_opacity_threshold)
    default_sigma = 1.0 if dx_a >= 0.0 else -1.0
    required_amp = 0.0
    chosen_sigma = default_sigma

    for obs in tracks:
        if obs.key == moving.key:
            continue
        w_b, h_b = obs.size
        if obs.role == "conserved":
            u_vis_0, u_vis_1 = 0.0, 1.0
            dx0, dx1 = x_a0 - obs.start_center[0], x_a1 - obs.end_center[0]
            dy0, dy1 = y_a0 - obs.start_center[1], y_a1 - obs.end_center[1]
            obs_lift = obs.arc_lift_px
        elif obs.role == "removed":
            p_vis_end = _REMOVED_EXIT_END_P * (1.0 - vis_alpha)
            u_vis_0, u_vis_1 = 0.0, _eased_conserved_u(p_vis_end)
            dx0, dx1 = x_a0 - obs.start_center[0], x_a1 - obs.start_center[0]
            dy0, dy1 = y_a0 - obs.start_center[1], y_a1 - obs.start_center[1]
            obs_lift = 0.0
        elif obs.role == "added":
            p_vis_start = _ADDED_ENTRY_START_P + vis_alpha * (1.0 - _ADDED_ENTRY_START_P)
            u_vis_0, u_vis_1 = _eased_conserved_u(p_vis_start), 1.0
            dx0, dx1 = x_a0 - obs.end_center[0], x_a1 - obs.end_center[0]
            dy0, dy1 = y_a0 - obs.end_center[1], y_a1 - obs.end_center[1]
            obs_lift = 0.0
        else:
            raise ValueError(f"Unknown MorphTermTrack role {obs.role!r}")

        w_clear = 0.5 * (w_a + w_b) + pad_g
        x_overlap = _linear_abs_lt_interval(dx0, dx1, w_clear)
        if x_overlap is None:
            continue
        u_x0 = max(x_overlap[0], u_vis_0)
        u_x1 = min(x_overlap[1], u_vis_1)
        if u_x0 >= u_x1:
            continue

        h_clear = 0.5 * (h_a + h_b) + pad_g
        # Check exact 2D vertical overlap along the un-lifted baseline (including any existing `obs_lift`).
        if abs(obs_lift) <= 1e-12:
            y_overlap = _linear_abs_lt_interval(dy0, dy1, h_clear)
            if y_overlap is None:
                continue
            u_0 = max(u_x0, y_overlap[0])
            u_1 = min(u_x1, y_overlap[1])
            if u_0 >= u_1:
                continue
        else:
            sin_min = math.sin(math.pi * min(u_x0, 1.0 - u_x1))
            sin_max = (
                1.0
                if (u_x0 <= 0.5 <= u_x1)
                else max(math.sin(math.pi * u_x0), math.sin(math.pi * u_x1))
            )
            dy_at_0 = dy0 + (dy1 - dy0) * u_x0
            dy_at_1 = dy0 + (dy1 - dy0) * u_x1
            obs_term_min = min(obs_lift * sin_min, obs_lift * sin_max)
            obs_term_max = max(obs_lift * sin_min, obs_lift * sin_max)
            if min(dy_at_0, dy_at_1) + obs_term_min >= h_clear:
                continue
            if max(dy_at_0, dy_at_1) + obs_term_max <= -h_clear:
                continue
            u_0, u_1 = u_x0, u_x1

        if u_0 <= 1e-6 or u_1 >= 1.0 - 1e-6:
            raise ValueError(
                f"Track {moving_key!r} overlaps {obs.key!r} in 2D at morph endpoint u in {{0, 1}}."
            )

        dy_u0 = dy0 + (dy1 - dy0) * u_0
        dy_u1 = dy0 + (dy1 - dy0) * u_1
        if abs(dx_a) <= 1e-9:
            chosen_sigma = 1.0 if (0.5 * (dy_u0 + dy_u1)) <= 0.0 else -1.0
        u_shoulder = min(u_0, 1.0 - u_1)
        proj_dy_max = max(chosen_sigma * dy_u0, chosen_sigma * dy_u1)
        pair_amp = chosen_sigma * obs_lift + (h_clear + pad_s + proj_dy_max) / math.sin(
            math.pi * u_shoulder
        )
        required_amp = max(required_amp, pair_amp)

    return chosen_sigma * required_amp if required_amp > 0.0 else 0.0


def staggered_arc_morph_state(
    tracks: Sequence[MorphTermTrack],
    progress: float,
    *,
    staggered: bool = True,
) -> tuple[BoundingBox2D, ...]:
    """Evaluate active term bounding boxes at normalized morph progress `progress in [0, 1]`.

    When `staggered=True`, runs 3-phase windows (`0..0.35` exit, `0.20..0.80` arc migration,
    `0.75..1.00` entry). When `staggered=False`, simulates naive linear `[0..1]` cross-sliding.
    """
    p = min(1.0, max(0.0, progress))
    boxes: list[BoundingBox2D] = []
    for item in tracks:
        w, h = item.size
        if item.role == "removed":
            alpha = max(0.0, 1.0 - (p / _REMOVED_EXIT_END_P if staggered else p))
            cx, cy = item.start_center
        elif item.role == "added":
            alpha = (
                min(1.0, max(0.0, (p - _ADDED_ENTRY_START_P) / (1.0 - _ADDED_ENTRY_START_P)))
                if staggered
                else p
            )
            cx, cy = item.end_center
        elif item.role == "conserved":
            u = _eased_conserved_u(p) if staggered else p
            lift = item.arc_lift_px * math.sin(math.pi * u) if staggered else 0.0
            cx = item.start_center[0] + (item.end_center[0] - item.start_center[0]) * u
            cy = item.start_center[1] + (item.end_center[1] - item.start_center[1]) * u - lift
            alpha = 1.0
        else:
            raise ValueError(f"Unknown MorphTermTrack role {item.role!r}")

        if alpha >= _BOX_EMIT_OPACITY:
            boxes.append(
                BoundingBox2D(
                    label=item.key,
                    left=cx - 0.5 * w,
                    top=cy - 0.5 * h,
                    right=cx + 0.5 * w,
                    bottom=cy + 0.5 * h,
                    opacity=alpha,
                )
            )
    return tuple(boxes)


def audit_stage_layout(
    boxes: Sequence[BoundingBox2D],
    *,
    stage_width: float = 800.0,
    stage_height: float = 450.0,
    safe_margin_x: float = 40.0,
    safe_margin_y: float = 36.0,
    min_gutter_px: float = 4.0,
    visible_opacity_threshold: float = 0.18,
) -> LayoutAuditReport:
    """Verify safe viewport margins and pairwise AABB non-overlap for visible elements."""
    visible = [b for b in boxes if b.opacity >= visible_opacity_threshold]
    out_of_margin: list[str] = []
    for box in visible:
        if (
            box.left < safe_margin_x
            or box.right > stage_width - safe_margin_x
            or box.top < safe_margin_y
            or box.bottom > stage_height - safe_margin_y
        ):
            out_of_margin.append(box.label)

    overlaps: list[tuple[str, str]] = []
    half_g = 0.5 * max(0.0, min_gutter_px)
    for i in range(len(visible)):
        a = visible[i]
        for j in range(i + 1, len(visible)):
            b = visible[j]
            ix = min(a.right + half_g, b.right + half_g) - max(a.left - half_g, b.left - half_g)
            iy = min(a.bottom + half_g, b.bottom + half_g) - max(a.top - half_g, b.top - half_g)
            if ix > 0.0 and iy > 0.0:
                overlaps.append((a.label, b.label))

    return LayoutAuditReport(
        is_collision_free=(not out_of_margin and not overlaps),
        out_of_margin_labels=tuple(out_of_margin),
        overlapping_pairs=tuple(overlaps),
    )


def _parse_hex_rgb(raw_hex: str) -> tuple[int, int, int]:
    clean = raw_hex.strip().lstrip("#")
    if len(clean) == 3:
        clean = "".join(ch * 2 for ch in clean)
    if len(clean) != 6:
        raise ValueError(f"Expected 6-digit hex color, got {raw_hex!r}")
    return int(clean[0:2], 16), int(clean[2:4], 16), int(clean[4:6], 16)


def _relative_luminance(rgb: tuple[int, int, int]) -> float:
    lin: list[float] = []
    for channel in rgb:
        s = channel / 255.0
        lin.append(s / 12.92 if s <= 0.04045 else math.pow((s + 0.055) / 1.055, 2.4))
    return 0.2126 * lin[0] + 0.7152 * lin[1] + 0.0722 * lin[2]


def _hsv_saturation(rgb: tuple[int, int, int]) -> float:
    hi = max(rgb)
    if hi == 0:
        return 0.0
    return (hi - min(rgb)) / float(hi)


def _eased_conserved_u(progress: float) -> float:
    span = _CONSERVED_MOVE_END_P - _CONSERVED_MOVE_START_P
    raw_u = min(1.0, max(0.0, (progress - _CONSERVED_MOVE_START_P) / span))
    return raw_u * raw_u * (3.0 - 2.0 * raw_u)


def _linear_abs_lt_interval(d0: float, d1: float, bound: float) -> tuple[float, float] | None:
    if bound <= 0.0:
        return None
    delta = d1 - d0
    if abs(delta) <= 1e-12:
        return (0.0, 1.0) if abs(d0) < bound else None
    u_low = (-bound - d0) / delta
    u_high = (bound - d0) / delta
    lo = max(0.0, min(u_low, u_high))
    hi = min(1.0, max(u_low, u_high))
    return (lo, hi) if lo < hi else None
