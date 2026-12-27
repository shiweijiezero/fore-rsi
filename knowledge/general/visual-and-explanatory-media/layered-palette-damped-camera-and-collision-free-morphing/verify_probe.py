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
    compute_track_arc_lift_px,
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

    # 3. Three-phase staggered arc morph with analytical horizontal-overlap shoulder lift eliminates collision.
    # Rearranging `a + b = c` -> `a = c - b`: `+b` crosses over `=` (405 -> 370) and `c` (462 -> 428) from 342 to 508.
    unpadded_tracks = (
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
            arc_lift_px=0.0,
        ),
        MorphTermTrack(
            "equals", "conserved", (405.0, 225.0), (370.0, 225.0), (28.0, 28.0), arc_lift_px=0.0
        ),
        MorphTermTrack(
            "c", "conserved", (462.0, 225.0), (428.0, 225.0), (34.0, 32.0), arc_lift_px=0.0
        ),
        MorphTermTrack("minus_new", "added", (468.0, 225.0), (468.0, 225.0), (24.0, 28.0)),
    )
    safe_arc_lift = compute_track_arc_lift_px("b_term", unpadded_tracks, gutter_px=4.0)
    # Dominant shoulder is `b_term` crossing `equals`: |(-63) + 201*u| < 35 => u_enter = 28/201 (~0.1393).
    expected_eq_lift = compute_min_arc_lift_px(32.0, 28.0, gutter_px=4.0, shoulder_u=28.0 / 201.0)
    assert math.isclose(safe_arc_lift, expected_eq_lift, rel_tol=1e-9)

    equation_tracks = tuple(
        MorphTermTrack(
            t.key,
            t.role,
            t.start_center,
            t.end_center,
            t.size,
            arc_lift_px=(safe_arc_lift if t.key == "b_term" else t.arc_lift_px),
        )
        for t in unpadded_tracks
    )

    # Naive linear [0..1] slide collides `b_term` directly over `equals` near p = 63/201 (~0.313)
    # and piles three pairs together at p = 0.50.
    naive_eq_audit = audit_stage_layout(
        staggered_arc_morph_state(equation_tracks, 0.315, staggered=False)
    )
    assert not naive_eq_audit.is_collision_free
    assert ("b_term", "equals") in naive_eq_audit.overlapping_pairs

    naive_mid_audit = audit_stage_layout(
        staggered_arc_morph_state(equation_tracks, 0.50, staggered=False)
    )
    assert not naive_mid_audit.is_collision_free
    assert naive_mid_audit.overlapping_pairs == (
        ("a", "plus_old"),
        ("b_term", "c"),
        ("c", "minus_new"),
    )

    # Dense 201-step grid (step = 0.005, explicitly covering p in [0.714, 0.725]) verifies 0 px AABB overlap.
    for step in range(201):
        p = step / 200.0
        staggered_boxes = staggered_arc_morph_state(equation_tracks, p, staggered=True)
        audit = audit_stage_layout(staggered_boxes)
        assert audit.is_collision_free, f"Staggered arc morph collided at p={p:.3f}: {audit}"

    for critical_p in (0.714, 0.720, 0.725):
        crit_audit = audit_stage_layout(
            staggered_arc_morph_state(equation_tracks, critical_p, staggered=True)
        )
        assert crit_audit.is_collision_free, f"Collision at p={critical_p}: {crit_audit}"

    # 4. 2D multi-row / fraction non-overlap: vertically separated denominator and lower-row tracks
    # require `0.0 px` arc lift (neither raising false endpoint errors nor launching over top margins).
    fraction_tracks = (
        MorphTermTrack("num", "conserved", (400.0, 180.0), (400.0, 180.0), (40.0, 30.0)),
        MorphTermTrack("den", "conserved", (380.0, 260.0), (420.0, 260.0), (40.0, 30.0)),
    )
    assert compute_track_arc_lift_px("den", fraction_tracks, gutter_px=4.0) == 0.0
    assert compute_track_arc_lift_px("num", fraction_tracks, gutter_px=4.0) == 0.0

    two_row_tracks = (
        MorphTermTrack("top_eq", "conserved", (400.0, 120.0), (400.0, 120.0), (40.0, 30.0)),
        MorphTermTrack("bot_term", "conserved", (300.0, 260.0), (500.0, 260.0), (40.0, 30.0)),
    )
    assert compute_track_arc_lift_px("bot_term", two_row_tracks, gutter_px=4.0) == 0.0
    for step in range(201):
        p = step / 200.0
        assert audit_stage_layout(
            staggered_arc_morph_state(fraction_tracks, p, staggered=True)
        ).is_collision_free
        assert audit_stage_layout(
            staggered_arc_morph_state(two_row_tracks, p, staggered=True)
        ).is_collision_free

    # 5. Counter-moving commutative swap (`a + b -> b + a`): oriented normals assign `+lift` (upward)
    # to rightward `a` and `-lift` (downward) to leftward `b` while stationary `plus` stays at `0.0`.
    raw_swap_tracks = (
        MorphTermTrack("a", "conserved", (340.0, 225.0), (460.0, 225.0), (34.0, 32.0)),
        MorphTermTrack("plus", "conserved", (400.0, 225.0), (400.0, 225.0), (24.0, 28.0)),
        MorphTermTrack("b", "conserved", (460.0, 225.0), (340.0, 225.0), (34.0, 32.0)),
    )
    swap_tracks = tuple(
        MorphTermTrack(
            t.key,
            t.role,
            t.start_center,
            t.end_center,
            t.size,
            arc_lift_px=compute_track_arc_lift_px(t.key, raw_swap_tracks, gutter_px=4.0),
        )
        for t in raw_swap_tracks
    )
    assert swap_tracks[0].arc_lift_px > 50.0
    assert swap_tracks[1].arc_lift_px == 0.0
    assert swap_tracks[2].arc_lift_px < -50.0
    assert not audit_stage_layout(
        staggered_arc_morph_state(swap_tracks, 0.50, staggered=False)
    ).is_collision_free
    for step in range(201):
        p = step / 200.0
        swap_audit = audit_stage_layout(staggered_arc_morph_state(swap_tracks, p, staggered=True))
        assert swap_audit.is_collision_free, (
            f"Counter-moving swap collided at p={p:.3f}: {swap_audit}"
        )

    clipped_box = BoundingBox2D("clipped_caption", left=12.0, top=200.0, right=140.0, bottom=230.0)
    margin_audit = audit_stage_layout((clipped_box,))
    assert not margin_audit.is_collision_free
    assert margin_audit.out_of_margin_labels == ("clipped_caption",)

    elapsed_ms = (time.perf_counter() - started) * 1000.0
    assert elapsed_ms < 1000.0
    print(
        f"Choreography, palette & staggered-morph probe passed in {elapsed_ms:.2f} ms "
        f"(mineral text contrast={good_palette.text_contrast_ratio:.1f}:1, "
        f"safe_arc_lift={safe_arc_lift:.1f}px, "
        f"caught naive overlaps={naive_mid_audit.overlapping_pairs})"
    )


if __name__ == "__main__":
    run_probe()
