# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Sub-second falsification probe for `[cue]` visual lead, cognitive breathing windows, and static-frame detection."""

from __future__ import annotations

import time

from visual_lead_and_frame_audit import (
    BeatPacingSpec,
    WordAlignment,
    audit_beat_cognitive_pacing,
    audit_multi_frame_motion,
    extract_cues_and_clean_text,
    resolve_beat_cues_and_lead_frames,
    tri_phase_beat_frames,
)


def _render_synthetic_ray_raster(
    progress: float, width: int = 64, height: int = 36
) -> tuple[int, ...]:
    """Generate a deterministic 8-bit grayscale raster with a moving refracted ray locus."""
    pixels = [248] * (width * height)
    tip_x = int(12 + 44 * min(1.0, max(0.0, progress)))
    for x in range(10, tip_x + 1):
        y = min(height - 2, max(1, int(8 + 0.45 * (x - 10))))
        pixels[y * width + x] = 32
        pixels[(y + 1) * width + x] = 64
    return tuple(pixels)


def run_probe() -> None:
    """Verify `[cue]` visual-lead alignment, provider fallback, pacing bounds, and frozen-video detection."""
    started = time.perf_counter()

    # 1. Inline [cue] stripping prevents TTS from speaking bracket tags aloud and maps 150ms visual lead.
    raw_script = "观察水面交点，[refract]折射光线向远离法线方向偏折。"
    clean_text, offsets = extract_cues_and_clean_text(raw_script)
    assert "[" not in clean_text and "refract" not in clean_text
    assert clean_text.startswith("观察水面交点，折射光线")
    assert clean_text[offsets["refract"] : offsets["refract"] + 4] == "折射光线"

    word_alignments = (
        WordAlignment("观察", 40, 420),
        WordAlignment("水面", 420, 820),
        WordAlignment("交点", 820, 1280),
        WordAlignment("折射", 1450, 1880),
        WordAlignment("光线", 1880, 2320),
        WordAlignment("向远离法线方向偏折", 2320, 4100),
    )
    resolved = resolve_beat_cues_and_lead_frames(
        raw_script,
        beat_start_ms=3000,
        beat_duration_ms=4500,
        fps=30,
        visual_lead_ms=150,
        alignments=word_alignments,
    )
    assert not resolved.used_fallback_interpolation
    cue_ms = dict(resolved.cue_audio_ms)["refract"]
    lead_frame = dict(resolved.cue_visual_lead_frames)["refract"]
    assert cue_ms == 3000 + 1450
    # Audio keyword starts at 4450ms (~frame 134); 150ms visual lead triggers at 4300ms (frame 129, 5 frames ahead).
    assert lead_frame == round((4300 / 1000.0) * 30)
    assert lead_frame < round((cue_ms / 1000.0) * 30)

    # Unpunctuated adjacent CJK tokens across a 500ms prosodic pause plus first-word leading silence (120ms):
    # `[obs]` (offset 0) must map to first word's `start_ms=120` (not `0`), and `[refract]` (offset 4)
    # must map to `"折射"`'s onset `1320ms` after the pause (not `"水面"`'s end `820ms`).
    pause_script = "  [obs]观察水面[refract]折射光线[tail_cue]偏折  "
    pause_alignments = (
        WordAlignment("观察", 120, 420),
        WordAlignment("水面", 420, 820),
        WordAlignment("折射", 1320, 1750),
        WordAlignment("光线", 1750, 2250),
        WordAlignment("偏折", 2780, 2960),
    )
    pause_resolved = resolve_beat_cues_and_lead_frames(
        pause_script,
        beat_start_ms=1000,
        beat_duration_ms=3000,
        fps=30,
        visual_lead_ms=150,
        alignments=pause_alignments,
    )
    pause_audio = dict(pause_resolved.cue_audio_ms)
    pause_frames = dict(pause_resolved.cue_visual_lead_frames)
    assert pause_audio["obs"] == 1000 + 120
    assert pause_frames["obs"] == pause_resolved.start_frame  # 1120 - 150 clamps cleanly to 1000ms
    assert pause_audio["refract"] == 1000 + 1320
    assert pause_frames["refract"] == round(((2320 - 150) / 1000.0) * 30)
    # Late-beat word cue (`2780ms` into a `3000ms` beat) preserves exact `t_word - lead` without silent tail clamping.
    assert pause_audio["tail_cue"] == 1000 + 2780
    assert pause_frames["tail_cue"] == round(((3780 - 150) / 1000.0) * 30)

    # Graceful fallback when backup TTS provider omits WordBoundary items.
    fallback_resolved = resolve_beat_cues_and_lead_frames(
        raw_script,
        beat_start_ms=3000,
        beat_duration_ms=4500,
        fps=30,
        visual_lead_ms=150,
        alignments=(),
    )
    assert fallback_resolved.used_fallback_interpolation
    fb_frame = dict(fallback_resolved.cue_visual_lead_frames)["refract"]
    assert resolved.start_frame < fb_frame < resolved.end_frame - 10

    # 2. Cognitive breathing window & dual-channel modality overload checks.
    healthy_beat = BeatPacingSpec(
        spoken_text=raw_script,
        on_stage_visible_text="θ₁  θ₂",
        beat_duration_ms=4500,
        last_motion_settle_ms=3950,
        concurrent_visual_transients=2,
    )
    healthy_report = audit_beat_cognitive_pacing(healthy_beat)
    assert healthy_report.is_well_paced, healthy_report.violations
    assert healthy_report.breathing_hold_ms == 550

    overloaded_zero_hold_mutant = BeatPacingSpec(
        spoken_text="观察水面交点折射光线向远离法线方向偏折而且入射角继续增大时会发生全反射现象全部能量反射回水中",
        on_stage_visible_text="观察水面交点折射光线向远离法线方向偏折而且入射角继续增大时发生全反射",
        beat_duration_ms=3200,
        last_motion_settle_ms=3150,
        concurrent_visual_transients=4,
    )
    bad_pacing = audit_beat_cognitive_pacing(overloaded_zero_hold_mutant)
    assert not bad_pacing.is_well_paced
    assert "missing_post_climax_breathing_window" in bad_pacing.violations
    assert "excessive_spoken_syllable_density" in bad_pacing.violations
    assert "redundant_on_stage_transcript_wall" in bad_pacing.violations
    assert "split_attention_concurrent_transients" in bad_pacing.violations

    # 3. Tri-phase (15%, 70%, 92%) frame sampling & static "fake video PPT" interception.
    beats = ((0, 120), (120, 120))
    assert tri_phase_beat_frames(0, 120) == (18, 84, 110)
    assert tri_phase_beat_frames(120, 120) == (138, 204, 230)

    frozen_raster = _render_synthetic_ray_raster(0.5)
    frozen_map = {f: frozen_raster for b in beats for f in tri_phase_beat_frames(*b)}
    frozen_audit = audit_multi_frame_motion(beats, frozen_map, fps=30)
    assert not frozen_audit.is_genuine_motion
    assert frozen_audit.max_diff == 0.0

    evolving_map = {
        18: _render_synthetic_ray_raster(0.18),
        84: _render_synthetic_ray_raster(0.62),
        110: _render_synthetic_ray_raster(
            0.62
        ),  # Healthy end-of-beat breathing hold (70% -> 92% steady)!
        138: _render_synthetic_ray_raster(0.74),
        204: _render_synthetic_ray_raster(1.00),
        230: _render_synthetic_ray_raster(1.00),
    }
    evolving_audit = audit_multi_frame_motion(beats, evolving_map, fps=30)
    assert evolving_audit.is_genuine_motion
    assert evolving_audit.active_beat_transitions_moving == 2
    assert evolving_audit.max_freeze_duration_s < 1.0

    # Partial-clip freeze mutant: Beat 1 animates (`0..4 s`), then Beat 2 sits 100% frozen across `4..9 s`
    # (`5.8 s` continuous freeze from frame 84 to frame 258). Must be rejected even though half of beats moved!
    partial_freeze_beats = ((0, 120), (120, 150))
    partial_freeze_map = {
        18: _render_synthetic_ray_raster(0.18),
        84: _render_synthetic_ray_raster(0.62),
        110: _render_synthetic_ray_raster(0.62),
        142: _render_synthetic_ray_raster(0.62),
        225: _render_synthetic_ray_raster(0.62),
        258: _render_synthetic_ray_raster(0.62),
    }
    partial_freeze_audit = audit_multi_frame_motion(
        partial_freeze_beats, partial_freeze_map, fps=30
    )
    assert not partial_freeze_audit.is_genuine_motion
    assert partial_freeze_audit.max_freeze_duration_s > 5.0

    # Jump-cut PPT slide mutant: hard cut between two completely motionless 3.5-second slides must also fail.
    jump_cut_beats = ((0, 105), (105, 105))
    slide_a = _render_synthetic_ray_raster(0.25)
    slide_b = _render_synthetic_ray_raster(0.85)
    jump_cut_map = {
        **{f: slide_a for f in tri_phase_beat_frames(0, 105)},
        **{f: slide_b for f in tri_phase_beat_frames(105, 105)},
    }
    jump_cut_audit = audit_multi_frame_motion(jump_cut_beats, jump_cut_map, fps=30)
    assert not jump_cut_audit.is_genuine_motion

    elapsed_ms = (time.perf_counter() - started) * 1000.0
    assert elapsed_ms < 1000.0
    print(
        f"Visual-lead, cognitive-pacing & static-frame probe passed in {elapsed_ms:.2f} ms "
        f"(lead_frame={lead_frame} vs audio_frame={round(cue_ms * 30 / 1000.0)}, "
        f"evolving_max_diff={evolving_audit.max_diff:.4f})"
    )


if __name__ == "__main__":
    run_probe()
