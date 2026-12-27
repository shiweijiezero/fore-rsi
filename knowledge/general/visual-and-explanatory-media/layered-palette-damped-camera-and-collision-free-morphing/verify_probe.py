# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Sub-second falsification probe for palette hierarchy, damped camera zoom, and staggered arc morphing."""

from __future__ import annotations

import math
import time

from choreography_and_layout import (
    BoundingBox2D,
    MorphTermTrack,
    PaletteHierarchySpec,
    SpringSpec,
    audit_palette_hierarchy,
    audit_stage_layout,
    compute_min_arc_lift_px,
    exponential_decay_step,
    perceptual_camera_zoom,
    staggered_arc_morph_state,
)


def run_probe() -> None:
    """Verify forward choreography invariants and reject wireframe, neon, bounce, and morph-collision mutants."""
    started = time.perf_counter()

    # 1. Five-layer warm-paper mineral palette passes; bare wireframe and 6-hue neon overload fail.
    mineral_paper = PaletteHierarchySpec(
        background_hex="#FAF8F4",
        primary_text_hex="#1C1917",
        active_accent_hexes=("#0F766E", "#C2410C", "#B45309"),
        volumetric_fill_alphas=(0.18, 0.24),
        hero_height_ratio=0.44,
        inactive_context_opacity=0.22,
    )
    good_palette = audit_palette_hierarchy(mineral_paper)
    assert good_palette.is_balanced_rich_palette, good_palette.violations
    assert good_palette.text_contrast_ratio > 14.0
    assert good_palette.min_accent_contrast_ratio >= 3.0

    bare_wireframe = PaletteHierarchySpec(
        background_hex="#FFFFFF",
        primary_text_hex="#9CA3AF",
        active_accent_hexes=("#111111",),
        volumetric_fill_alphas=(),
        hero_height_ratio=0.20,
        inactive_context_opacity=1.0,
    )
    bad_wireframe = audit_palette_hierarchy(bare_wireframe)
    assert not bad_wireframe.is_balanced_rich_palette
    assert "bare_wireframe_missing_volumetric_fill" in bad_wireframe.violations
    assert "low_primary_text_contrast" in bad_wireframe.violations
    assert "undersized_hero_empty_stage" in bad_wireframe.violations

    plastic_neon = PaletteHierarchySpec(
        background_hex="#000000",
        primary_text_hex="#FFFFFF",
        active_accent_hexes=("#FF00FF", "#00FFFF", "#39FF14", "#FFFF00", "#FF0000"),
        volumetric_fill_alphas=(0.85,),
        hero_height_ratio=0.45,
        inactive_context_opacity=0.95,
    )
    bad_neon = audit_palette_hierarchy(plastic_neon)
    assert not bad_neon.is_balanced_rich_palette
    assert "multi_hue_neon_overload" in bad_neon.violations
    assert "harsh_full_saturation_neon_primaries" in bad_neon.violations

    # 2. Damping ratio stratification, frame-rate-independent exponential decay, and log perceptual zoom.
    critically_damped_camera = SpringSpec(mass=1.0, stiffness=144.0, damping=24.0)
    assert math.isclose(critically_damped_camera.damping_ratio, 1.0, rel_tol=1e-9)
    assert critically_damped_camera.peak_overshoot == 0.0

    callout_spring = SpringSpec(mass=1.0, stiffness=185.0, damping=19.0)
    assert 0.68 <= callout_spring.damping_ratio <= 0.80
    assert 0.01 <= callout_spring.peak_overshoot <= 0.06

    bouncy_camera_mutant = SpringSpec(mass=1.0, stiffness=300.0, damping=10.0)
    assert bouncy_camera_mutant.damping_ratio < 0.35
    assert bouncy_camera_mutant.peak_overshoot > 0.35

    # Exponential decay across 60 steps of 1/60s matches 30 steps of 1/30s identically.
    x_60fps = 0.0
    for _ in range(60):
        x_60fps = exponential_decay_step(x_60fps, 100.0, decay_rate=6.0, dt_seconds=1.0 / 60.0)
    x_30fps = 0.0
    for _ in range(30):
        x_30fps = exponential_decay_step(x_30fps, 100.0, decay_rate=6.0, dt_seconds=1.0 / 30.0)
    assert math.isclose(x_60fps, x_30fps, rel_tol=1e-12)

    # Logarithmic zoom from 1x to 4x hits geometric midpoint 2.0x at u=0.5 (not linear 2.5x).
    assert math.isclose(perceptual_camera_zoom(1.0, 4.0, 0.5), 2.0, rel_tol=1e-12)

    # 3. Three-phase staggered arc morph with analytical shoulder-clearance lift eliminates collision across '='.
    # Rearranging `a + b = c` -> `a = c - b`: `+b` crosses over stationary `=` from left (342) to right (508).
    safe_arc_lift = compute_min_arc_lift_px(32.0, 28.0, gutter_px=4.0, shoulder_u=0.14)
    equation_tracks = (
        MorphTermTrack(
            "a", "conserved", (260.0, 225.0), (310.0, 225.0), (34.0, 32.0), arc_lift_px=0.0
        ),
        MorphTermTrack("plus_old", "removed", (302.0, 225.0), (302.0, 225.0), (24.0, 28.0)),
        MorphTermTrack(
            "b_term",
            "conserved",
            (342.0, 225.0),
            (508.0, 225.0),
            (34.0, 32.0),
            arc_lift_px=safe_arc_lift,
        ),
        MorphTermTrack(
            "equals", "conserved", (405.0, 225.0), (370.0, 225.0), (28.0, 28.0), arc_lift_px=0.0
        ),
        MorphTermTrack(
            "c", "conserved", (462.0, 225.0), (428.0, 225.0), (34.0, 32.0), arc_lift_px=0.0
        ),
        MorphTermTrack("minus_new", "added", (468.0, 225.0), (468.0, 225.0), (24.0, 28.0)),
    )

    naive_mid_boxes = staggered_arc_morph_state(equation_tracks, 0.50, staggered=False)
    naive_audit = audit_stage_layout(naive_mid_boxes)
    assert not naive_audit.is_collision_free, "Naive linear morph must collide over '=' at p=0.50"

    for step in range(21):
        p = step / 20.0
        staggered_boxes = staggered_arc_morph_state(equation_tracks, p, staggered=True)
        audit = audit_stage_layout(staggered_boxes)
        assert audit.is_collision_free, f"Staggered arc morph collided at p={p:.2f}: {audit}"

    clipped_box = BoundingBox2D("clipped_caption", left=12.0, top=200.0, right=140.0, bottom=230.0)
    margin_audit = audit_stage_layout((clipped_box,))
    assert not margin_audit.is_collision_free
    assert margin_audit.out_of_margin_labels == ("clipped_caption",)

    elapsed_ms = (time.perf_counter() - started) * 1000.0
    assert elapsed_ms < 1000.0
    print(
        f"Choreography, palette & staggered-morph probe passed in {elapsed_ms:.2f} ms "
        f"(mineral text contrast={good_palette.text_contrast_ratio:.1f}:1, "
        f"caught naive morph overlaps={naive_audit.overlapping_pairs})"
    )


if __name__ == "__main__":
    run_probe()
