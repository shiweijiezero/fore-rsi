# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Word-boundary `[cue]` visual-lead scheduler, cognitive pacing auditor, and static-frame detector.

Scheduling & verification flow:
    marked_text + WordAlignment[] --> extract_cues_and_clean_text
                                  --> resolve_beat_cues_and_lead_frames (120-200 ms visual lead + fallback)
                                  --> audit_beat_cognitive_pacing (breathing hold + multilingual modality bounds)
                                  --> plan_motion_sample_frames + audit_multi_frame_motion
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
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
    "plan_motion_sample_frames",
    "resolve_beat_cues_and_lead_frames",
    "tri_phase_beat_frames",
]

_CUE_TAG_RE = re.compile(r"\[([a-zA-Z][a-zA-Z0-9_-]{0,31})\]")
_CJK_CHAR_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff]")
_NON_CJK_WORD_RE = re.compile(
    r"[^\W\u3400-\u4dbf\u4e00-\u9fff]+(?:['’_-][^\W\u3400-\u4dbf\u4e00-\u9fff]+)*",
    re.UNICODE,
)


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
    max_freeze_duration_s: float = 0.0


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
    stripped_clean = raw_clean.strip()
    shifted = {
        name: min(len(stripped_clean), max(0, pos - leading_ws)) for name, pos in cues.items()
    }
    return stripped_clean, shifted


def resolve_beat_cues_and_lead_frames(
    marked_text: str,
    *,
    beat_start_ms: int,
    beat_duration_ms: int,
    fps: int = 30,
    visual_lead_ms: int = 150,
    alignments: Sequence[WordAlignment] = (),
) -> ResolvedBeatCues:
    """Map `[cue]` anchors to global audio ms and ocular-saccade-compensated visual trigger frames.

    Resolves bookmarks at token boundaries, leading beat silence, or inter-word prosodic pauses
    directly to the target word's `start_ms` (interpolating linearly inside compound multi-character
    tokens), and falls back to punctuation-weighted character interpolation when a TTS provider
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

    token_spans = _match_word_alignment_spans(clean_text, beat_duration_ms, alignments)
    used_fallback = not token_spans
    fallback_anchors = (
        _build_fallback_char_anchors(clean_text, beat_duration_ms) if used_fallback else ()
    )
    cue_ms_items: list[tuple[str, int]] = []
    cue_frame_items: list[tuple[str, int]] = []

    for cue_name, char_offset in cue_char_offsets.items():
        if not used_fallback:
            rel_ms = _resolve_aligned_cue_offset_ms(
                char_offset, token_spans, len(clean_text), beat_duration_ms
            )
        else:
            rel_ms = _interpolate_fallback_offset_ms(
                char_offset, fallback_anchors, beat_duration_ms
            )
        global_audio_ms = beat_start_ms + rel_ms
        vis_ms = max(beat_start_ms, global_audio_ms - visual_lead_ms)
        raw_vis_frame = round((vis_ms / 1000.0) * fps)
        vis_frame = min(end_frame - 1, max(start_frame, raw_vis_frame))
        cue_ms_items.append((cue_name, global_audio_ms))
        cue_frame_items.append((cue_name, vis_frame))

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
    max_stage_text_ratio: float = 0.22,
    max_words_per_second: float = 4.2,
    max_cjk_chars_per_second: float = 5.8,
) -> BeatPacingReport:
    """Audit one beat against Mayer modality/redundancy bounds and post-climax breathing window.

    Segments mixed CJK-English technical narration into individual CJK morphosyllabic characters
    (`max_cjk_chars_per_second = 5.8`) plus non-CJK word tokens (`max_words_per_second = 4.2`),
    evaluating additive normalized speaking load `(cjk / s) / 5.8 + (words / s) / 4.2 <= 1.0` and
    bounding on-stage semantic token ratio at `max_stage_text_ratio = 0.22` (`22%`).
    """
    if spec.beat_duration_ms <= 0:
        raise ValueError("beat_duration_ms must be > 0.")
    if max_words_per_second <= 0.0 or max_cjk_chars_per_second <= 0.0:
        raise ValueError("Speech density ceilings must be > 0.")

    violations: list[str] = []
    hold_ms = spec.beat_duration_ms - spec.last_motion_settle_ms
    if hold_ms < min_breathing_hold_ms:
        violations.append("missing_post_climax_breathing_window")

    clean_spoken, _ = extract_cues_and_clean_text(spec.spoken_text)
    cjk_chars, non_cjk_words = _count_semantic_units(clean_spoken)
    duration_s = spec.beat_duration_ms / 1000.0
    cjk_rate = cjk_chars / duration_s
    word_rate = non_cjk_words / duration_s
    units_per_s = (cjk_chars + non_cjk_words) / duration_s
    pace_load_ratio = (cjk_rate / max_cjk_chars_per_second) + (word_rate / max_words_per_second)
    if pace_load_ratio > 1.0:
        violations.append(
            "excessive_spoken_syllable_density"
            if cjk_chars >= non_cjk_words
            else "excessive_spoken_word_density"
        )

    spoken_units = max(1, cjk_chars + non_cjk_words)
    stage_cjk, stage_words = _count_semantic_units(spec.on_stage_visible_text)
    stage_units = stage_cjk + stage_words
    stage_ratio = stage_units / float(spoken_units)
    if stage_units > 4 and stage_ratio > max_stage_text_ratio:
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


def plan_motion_sample_frames(
    beat_intervals: Sequence[tuple[int, int]],
    *,
    fps: int = 30,
    max_freeze_seconds: float = 3.0,
) -> tuple[int, ...]:
    """Build a strictly ascending frame schedule subdividing long gaps to `<= max_freeze_seconds / 3`.

    Anchors every beat's `(15%, 70%, 92%)` checkpoints (plus clip start/end when leading or trailing
    margins exceed `max_gap_frames`) and subdivides any wider interval evenly so multi-second
    `enter-and-freeze` plateaus cannot hide inside long `15% -> 70%` or cross-beat windows.
    """
    if not beat_intervals:
        raise ValueError("Provide at least one beat `(start_frame, duration_in_frames)` interval.")
    if fps <= 0 or max_freeze_seconds <= 0.0:
        raise ValueError("Require fps > 0 and max_freeze_seconds > 0.")

    max_gap_frames = max(1, int((max_freeze_seconds * fps) / 3.0))
    raw_anchors: set[int] = set()
    min_start = beat_intervals[0][0]
    max_end = 0
    for start_f, dur_f in beat_intervals:
        f15, f70, f92 = tri_phase_beat_frames(start_f, dur_f)
        raw_anchors.update((f15, f70, f92))
        min_start = min(min_start, start_f)
        max_end = max(max_end, start_f + dur_f)

    sorted_anchors = sorted(raw_anchors)
    if sorted_anchors[0] - min_start > max_gap_frames:
        sorted_anchors.insert(0, min_start)
    if (max_end - 1) - sorted_anchors[-1] > max_gap_frames:
        sorted_anchors.append(max_end - 1)

    densified: set[int] = set(sorted_anchors)
    for idx in range(len(sorted_anchors) - 1):
        fa, fb = sorted_anchors[idx], sorted_anchors[idx + 1]
        gap = fb - fa
        if gap > max_gap_frames:
            steps = math.ceil(gap / float(max_gap_frames))
            for step in range(1, steps):
                densified.add(fa + round((gap * step) / float(steps)))
    return tuple(sorted(densified))


def mean_normalized_frame_diff(frame_a: Sequence[int], frame_b: Sequence[int]) -> float:
    """Compute normalized L1 pixel difference in `[0, 1]` between equal-length 8-bit stage rasters."""
    if not frame_a or len(frame_a) != len(frame_b):
        raise ValueError("Stage rasters must be non-empty and identical in length.")
    diff_sum = sum(abs(int(a) - int(b)) for a, b in zip(frame_a, frame_b, strict=True))
    return diff_sum / (255.0 * len(frame_a))


def audit_multi_frame_motion(
    beat_intervals: Sequence[tuple[int, int]],
    stage_rasters_by_frame: Mapping[int, Sequence[int]],
    *,
    fps: int = 30,
    static_diff_threshold: float = 0.0015,
    max_freeze_seconds: float = 3.0,
    min_active_beat_seconds: float = 2.0,
) -> MotionAuditReport:
    """Audit strictly sorted, gap-bounded beat frames and flag frozen 'fake video PPT' clips.

    For clips reaching `max_freeze_seconds`, rejects any continuous static sampled stretch exceeding
    `max_freeze_seconds` (over the densified schedule from `plan_motion_sample_frames`) as well as
    any multi-second beat (`>= min_active_beat_seconds`) whose `15% -> 70%` active window lacks
    stage evolution (`< static_diff_threshold`), while permitting `70% -> 92%` breathing holds.
    """
    if not beat_intervals:
        raise ValueError("Provide at least one beat `(start_frame, duration_in_frames)` interval.")
    if fps <= 0 or static_diff_threshold <= 0.0 or max_freeze_seconds <= 0.0:
        raise ValueError("Require fps > 0, static_diff_threshold > 0, and max_freeze_seconds > 0.")

    dedup_frames = plan_motion_sample_frames(
        beat_intervals, fps=fps, max_freeze_seconds=max_freeze_seconds
    )
    missing_frames = [f for f in dedup_frames if f not in stage_rasters_by_frame]
    if missing_frames:
        raise ValueError(f"Missing stage rasters for sampled frames: {missing_frames}")

    min_start_frame = min(start_f for start_f, _dur_f in beat_intervals)
    max_end_frame = max(start_f + dur_f for start_f, dur_f in beat_intervals)

    active_moving = 0
    stalled_multi_second_beats = 0
    for start_f, dur_f in beat_intervals:
        f15, f70, _f92 = tri_phase_beat_frames(start_f, dur_f)
        active_diff = mean_normalized_frame_diff(
            stage_rasters_by_frame[f15], stage_rasters_by_frame[f70]
        )
        if active_diff >= static_diff_threshold:
            active_moving += 1
        elif (dur_f / float(fps)) >= min_active_beat_seconds:
            stalled_multi_second_beats += 1

    diffs: list[float] = []
    max_freeze_frames = 0
    freeze_anchor_frame = dedup_frames[0]
    for idx in range(len(dedup_frames) - 1):
        fa, fb = dedup_frames[idx], dedup_frames[idx + 1]
        step_diff = mean_normalized_frame_diff(
            stage_rasters_by_frame[fa], stage_rasters_by_frame[fb]
        )
        diffs.append(step_diff)
        if step_diff < static_diff_threshold:
            max_freeze_frames = max(max_freeze_frames, fb - freeze_anchor_frame)
        else:
            freeze_anchor_frame = fb

    max_diff = max(diffs) if diffs else 0.0
    max_freeze_duration_s = max_freeze_frames / float(fps)
    clip_seconds = (max_end_frame - min_start_frame) / float(fps)

    is_genuine = True
    if clip_seconds >= max_freeze_seconds and (
        max_diff < static_diff_threshold
        or max_freeze_duration_s > max_freeze_seconds
        or stalled_multi_second_beats > 0
    ):
        is_genuine = False

    return MotionAuditReport(
        is_genuine_motion=is_genuine,
        sampled_frames=dedup_frames,
        inter_frame_diffs=tuple(diffs),
        max_diff=max_diff,
        active_beat_transitions_moving=active_moving,
        max_freeze_duration_s=max_freeze_duration_s,
    )


def _count_semantic_units(text: str) -> tuple[int, int]:
    cjk_count = len(_CJK_CHAR_RE.findall(text))
    non_cjk_words = len(_NON_CJK_WORD_RE.findall(text))
    return cjk_count, non_cjk_words


def _match_word_alignment_spans(
    clean_text: str,
    beat_duration_ms: int,
    alignments: Sequence[WordAlignment],
) -> tuple[tuple[int, int, int, int], ...]:
    if not alignments:
        return ()
    spans: list[tuple[int, int, int, int]] = []
    cursor = 0
    lower_clean = clean_text.lower()
    for item in alignments:
        token = item.text.strip().lower()
        if not token:
            continue
        pos = lower_clean.find(token, cursor)
        if pos >= 0:
            end_pos = pos + len(token)
            start_ms = min(beat_duration_ms, item.start_ms)
            end_ms = min(beat_duration_ms, max(start_ms, item.end_ms))
            spans.append((pos, end_pos, start_ms, end_ms))
            cursor = end_pos
    return tuple(spans)


def _resolve_aligned_cue_offset_ms(
    char_offset: int,
    token_spans: Sequence[tuple[int, int, int, int]],
    clean_len: int,
    beat_duration_ms: int,
) -> int:
    for start_char, end_char, start_ms, end_ms in token_spans:
        if char_offset < end_char:
            if char_offset <= start_char:
                return start_ms
            ratio = (char_offset - start_char) / float(end_char - start_char)
            return min(beat_duration_ms, max(0, round(start_ms + ratio * (end_ms - start_ms))))

    last_end_char, last_end_ms = token_spans[-1][1], token_spans[-1][3]
    if char_offset <= last_end_char or clean_len <= last_end_char:
        return last_end_ms
    tail_ratio = min(1.0, (char_offset - last_end_char) / float(clean_len - last_end_char))
    return min(
        beat_duration_ms,
        max(0, round(last_end_ms + tail_ratio * (beat_duration_ms - last_end_ms))),
    )


def _build_fallback_char_anchors(
    clean_text: str,
    beat_duration_ms: int,
) -> tuple[tuple[int, int], ...]:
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
    return tuple(fallback_anchors)


def _interpolate_fallback_offset_ms(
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
