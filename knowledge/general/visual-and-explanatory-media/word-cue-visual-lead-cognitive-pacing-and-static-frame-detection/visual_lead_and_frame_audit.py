# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Word-boundary `[cue]` visual-lead scheduler, cognitive pacing auditor, and static-frame detector.

Scheduling & verification flow:
    marked_text + WordAlignment[] --> extract_cues_and_clean_text
                                  --> resolve_beat_cues_and_lead_frames (120-200 ms visual lead + fallback)
                                  --> audit_beat_cognitive_pacing (breathing hold + modality density bounds)
                                  --> tri_phase_beat_frames (15%, 70%, 92%) + audit_multi_frame_motion
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass

__all__ = [
    "BeatPacingReport",
    "BeatPacingSpec",
    "MotionAuditReport",
    "ResolvedBeatCues",
    "WordAlignment",
    "audit_beat_cognitive_pacing",
    "audit_multi_frame_motion",
    "extract_cues_and_clean_text",
    "mean_normalized_frame_diff",
    "resolve_beat_cues_and_lead_frames",
    "tri_phase_beat_frames",
]

_CUE_TAG_RE = re.compile(r"\[([a-zA-Z][a-zA-Z0-9_-]{0,31})\]")
_SPOKEN_TOKEN_RE = re.compile(r"[\w\u4e00-\u9fff]", re.UNICODE)
_CJK_CHAR_RE = re.compile(r"[\u4e00-\u9fff]")


@dataclass(frozen=True, slots=True)
class WordAlignment:
    """One spoken word/token alignment interval in milliseconds relative to beat start (`0..beat_ms`)."""

    text: str
    start_ms: int
    end_ms: int

    def __post_init__(self) -> None:
        if self.start_ms < 0 or self.end_ms < self.start_ms:
            raise ValueError(
                f"Invalid WordAlignment interval [{self.start_ms}, {self.end_ms}] for {self.text!r}"
            )


@dataclass(frozen=True, slots=True)
class ResolvedBeatCues:
    """Clean spoken text, global cue audio timestamps, and visual-lead trigger frames for one beat."""

    clean_text: str
    start_frame: int
    end_frame: int
    duration_in_frames: int
    cue_audio_ms: tuple[tuple[str, int], ...]
    cue_visual_lead_frames: tuple[tuple[str, int], ...]
    used_fallback_interpolation: bool


@dataclass(frozen=True, slots=True)
class BeatPacingSpec:
    """Temporal and dual-channel cognitive density measurements for one narrated animation beat."""

    spoken_text: str
    on_stage_visible_text: str
    beat_duration_ms: int
    last_motion_settle_ms: int
    concurrent_visual_transients: int = 1


@dataclass(frozen=True, slots=True)
class BeatPacingReport:
    """Audit report for post-climax breathing hold and dual-channel cognitive load."""

    is_well_paced: bool
    breathing_hold_ms: int
    units_per_second: float
    stage_text_ratio: float
    violations: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class MotionAuditReport:
    """Tri-phase frame difference audit catching frozen 'fake video PPT' clips."""

    is_genuine_motion: bool
    sampled_frames: tuple[int, ...]
    inter_frame_diffs: tuple[float, ...]
    max_diff: float
    active_beat_transitions_moving: int


def extract_cues_and_clean_text(marked_text: str) -> tuple[str, dict[str, int]]:
    """Strip inline `[cue_name]` tags before TTS synthesis and map each cue to clean char offset."""
    cues: dict[str, int] = {}
    clean_parts: list[str] = []
    clean_len = 0
    cursor = 0
    for match in _CUE_TAG_RE.finditer(marked_text):
        prefix = marked_text[cursor : match.start()]
        clean_parts.append(prefix)
        clean_len += len(prefix)
        cues.setdefault(match.group(1), clean_len)
        cursor = match.end()
    clean_parts.append(marked_text[cursor:])
    raw_clean = "".join(clean_parts)
    leading_ws = len(raw_clean) - len(raw_clean.lstrip())
    shifted = {name: max(0, pos - leading_ws) for name, pos in cues.items()}
    return raw_clean.strip(), shifted


def resolve_beat_cues_and_lead_frames(
    marked_text: str,
    *,
    beat_start_ms: int,
    beat_duration_ms: int,
    fps: int = 30,
    visual_lead_ms: int = 150,
    min_breathing_hold_ms: int = 380,
    alignments: Sequence[WordAlignment] = (),
) -> ResolvedBeatCues:
    """Map `[cue]` anchors to global audio ms and ocular-saccade-compensated visual trigger frames.

    Uses piecewise character-offset matching against `WordAlignment` items when available, and
    gracefully falls back to punctuation-weighted character interpolation when a TTS provider
    returns empty word alignments.
    """
    if beat_start_ms < 0 or beat_duration_ms <= 0 or fps <= 0:
        raise ValueError("Require beat_start_ms >= 0, beat_duration_ms > 0, and fps > 0.")
    if not (0 <= visual_lead_ms <= 500):
        raise ValueError(f"visual_lead_ms must lie in [0, 500], got {visual_lead_ms}")

    clean_text, cue_char_offsets = extract_cues_and_clean_text(marked_text)
    start_frame = round((beat_start_ms / 1000.0) * fps)
    end_frame = max(start_frame + 1, round(((beat_start_ms + beat_duration_ms) / 1000.0) * fps))
    duration_frames = end_frame - start_frame
    hold_frames = round((min_breathing_hold_ms / 1000.0) * fps)
    max_trigger_frame = max(start_frame, end_frame - hold_frames - 4)

    anchors, used_fallback = _build_char_time_anchors(clean_text, beat_duration_ms, alignments)
    cue_ms_items: list[tuple[str, int]] = []
    cue_frame_items: list[tuple[str, int]] = []

    for cue_name, char_offset in cue_char_offsets.items():
        rel_ms = _interpolate_char_offset_ms(char_offset, anchors, beat_duration_ms)
        global_audio_ms = beat_start_ms + rel_ms
        vis_ms = max(beat_start_ms, global_audio_ms - visual_lead_ms)
        raw_vis_frame = round((vis_ms / 1000.0) * fps)
        clamped_frame = min(max_trigger_frame, max(start_frame, raw_vis_frame))
        cue_ms_items.append((cue_name, global_audio_ms))
        cue_frame_items.append((cue_name, clamped_frame))

    return ResolvedBeatCues(
        clean_text=clean_text,
        start_frame=start_frame,
        end_frame=end_frame,
        duration_in_frames=duration_frames,
        cue_audio_ms=tuple(cue_ms_items),
        cue_visual_lead_frames=tuple(cue_frame_items),
        used_fallback_interpolation=used_fallback,
    )


def audit_beat_cognitive_pacing(
    spec: BeatPacingSpec,
    *,
    min_breathing_hold_ms: int = 350,
    max_concurrent_transients: int = 2,
    max_stage_text_ratio: float = 0.28,
) -> BeatPacingReport:
    """Audit one beat against Mayer modality/redundancy bounds and post-climax breathing window."""
    if spec.beat_duration_ms <= 0:
        raise ValueError("beat_duration_ms must be > 0.")

    violations: list[str] = []
    hold_ms = spec.beat_duration_ms - spec.last_motion_settle_ms
    if hold_ms < min_breathing_hold_ms:
        violations.append("missing_post_climax_breathing_window")

    clean_spoken, _ = extract_cues_and_clean_text(spec.spoken_text)
    cjk_count = len(_CJK_CHAR_RE.findall(clean_spoken))
    duration_s = spec.beat_duration_ms / 1000.0
    if cjk_count >= 4:
        units = float(len(_SPOKEN_TOKEN_RE.findall(clean_spoken)))
        units_per_s = units / duration_s
        if units_per_s > 5.6:
            violations.append("excessive_spoken_syllable_density")
    else:
        words = [w for w in re.split(r"\s+", clean_spoken.strip()) if w]
        units = float(len(words))
        units_per_s = units / duration_s
        if units_per_s > 4.0:
            violations.append("excessive_spoken_word_density")

    spoken_chars = max(1, len(_SPOKEN_TOKEN_RE.findall(clean_spoken)))
    stage_chars = len(_SPOKEN_TOKEN_RE.findall(spec.on_stage_visible_text))
    stage_ratio = stage_chars / float(spoken_chars)
    if stage_chars > 18 and stage_ratio > max_stage_text_ratio:
        violations.append("redundant_on_stage_transcript_wall")

    if spec.concurrent_visual_transients > max_concurrent_transients:
        violations.append("split_attention_concurrent_transients")

    return BeatPacingReport(
        is_well_paced=not violations,
        breathing_hold_ms=hold_ms,
        units_per_second=units_per_s,
        stage_text_ratio=stage_ratio,
        violations=tuple(violations),
    )


def tri_phase_beat_frames(start_frame: int, duration_in_frames: int) -> tuple[int, int, int]:
    """Return `(enter_15pct, climax_70pct, hold_92pct)` canonical inspection frames for one beat."""
    if start_frame < 0 or duration_in_frames <= 0:
        raise ValueError("Require start_frame >= 0 and duration_in_frames > 0.")
    last = start_frame + duration_in_frames - 1
    return (
        min(last, start_frame + int(duration_in_frames * 0.15)),
        min(last, start_frame + int(duration_in_frames * 0.70)),
        min(last, start_frame + int(duration_in_frames * 0.92)),
    )


def mean_normalized_frame_diff(frame_a: Sequence[int], frame_b: Sequence[int]) -> float:
    """Compute normalized L1 pixel difference in `[0, 1]` between equal-length 8-bit stage rasters."""
    if not frame_a or len(frame_a) != len(frame_b):
        raise ValueError("Stage rasters must be non-empty and identical in length.")
    diff_sum = sum(abs(int(a) - int(b)) for a, b in zip(frame_a, frame_b, strict=True))
    return diff_sum / (255.0 * len(frame_a))


def audit_multi_frame_motion(
    beat_intervals: Sequence[tuple[int, int]],
    stage_rasters_by_frame: dict[int, Sequence[int]],
    *,
    fps: int = 30,
    static_diff_threshold: float = 0.0015,
) -> MotionAuditReport:
    """Sample `(15%, 70%, 92%)` per beat and flag frozen 'fake video PPT' clips.

    A clip longer than 3.0 seconds is flagged as frozen if its intra-beat `15% -> 70%` active
    evolution windows and inter-beat transitions never exceed `static_diff_threshold`.
    """
    if not beat_intervals:
        raise ValueError("Provide at least one beat `(start_frame, duration_in_frames)` interval.")
    sampled: list[int] = []
    active_moving = 0
    total_frames = 0
    for start_f, dur_f in beat_intervals:
        total_frames = max(total_frames, start_f + dur_f)
        f15, f70, f92 = tri_phase_beat_frames(start_f, dur_f)
        sampled.extend((f15, f70, f92))
        if (
            f15 in stage_rasters_by_frame
            and f70 in stage_rasters_by_frame
            and mean_normalized_frame_diff(stage_rasters_by_frame[f15], stage_rasters_by_frame[f70])
            >= static_diff_threshold
        ):
            active_moving += 1

    dedup_frames = tuple(dict.fromkeys(sampled))
    diffs: list[float] = []
    for idx in range(len(dedup_frames) - 1):
        fa, fb = dedup_frames[idx], dedup_frames[idx + 1]
        diffs.append(
            mean_normalized_frame_diff(stage_rasters_by_frame[fa], stage_rasters_by_frame[fb])
        )
    max_diff = max(diffs) if diffs else 0.0
    clip_seconds = total_frames / float(max(1, fps))

    is_genuine = True
    if clip_seconds >= 3.0:
        min_active_beats = max(1, (len(beat_intervals) + 1) // 2)
        if max_diff < static_diff_threshold or active_moving < min_active_beats:
            is_genuine = False

    return MotionAuditReport(
        is_genuine_motion=is_genuine,
        sampled_frames=dedup_frames,
        inter_frame_diffs=tuple(diffs),
        max_diff=max_diff,
        active_beat_transitions_moving=active_moving,
    )


def _build_char_time_anchors(
    clean_text: str,
    beat_duration_ms: int,
    alignments: Sequence[WordAlignment],
) -> tuple[list[tuple[int, int]], bool]:
    if alignments:
        anchors: list[tuple[int, int]] = [(0, 0)]
        cursor = 0
        lower_clean = clean_text.lower()
        for item in alignments:
            token = item.text.strip().lower()
            if not token:
                continue
            pos = lower_clean.find(token, cursor)
            if pos >= 0:
                anchors.append((pos, min(beat_duration_ms, item.start_ms)))
                cursor = pos + len(token)
                anchors.append((cursor, min(beat_duration_ms, item.end_ms)))
        if len(anchors) >= 3:
            anchors.append((len(clean_text), beat_duration_ms))
            return anchors, False

    # Fallback: punctuation-weighted cumulative character timeline.
    weights: list[float] = []
    for ch in clean_text:
        if ch in "。！？；!?;":
            weights.append(3.2)
        elif ch in "，、,":
            weights.append(2.0)
        elif ch.isspace():
            weights.append(0.35)
        else:
            weights.append(1.0)
    total_w = sum(weights) or 1.0
    fallback_anchors: list[tuple[int, int]] = [(0, 0)]
    running = 0.0
    for idx, w in enumerate(weights, start=1):
        running += w
        fallback_anchors.append((idx, round(beat_duration_ms * (running / total_w))))
    return fallback_anchors, True


def _interpolate_char_offset_ms(
    char_offset: int,
    anchors: Sequence[tuple[int, int]],
    beat_duration_ms: int,
) -> int:
    if char_offset <= 0:
        return 0
    for idx in range(len(anchors) - 1):
        c0, t0 = anchors[idx]
        c1, t1 = anchors[idx + 1]
        if c0 <= char_offset <= c1:
            if c1 == c0:
                return t0
            ratio = (char_offset - c0) / float(c1 - c0)
            return min(beat_duration_ms, max(0, round(t0 + ratio * (t1 - t0))))
    return beat_duration_ms
