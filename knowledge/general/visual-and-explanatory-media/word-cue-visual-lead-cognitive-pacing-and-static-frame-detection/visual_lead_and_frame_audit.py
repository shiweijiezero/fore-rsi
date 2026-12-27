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

import bisect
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
# Separate unspaced Chinese/Kanji Han ideographs (including `々` U+3005, `〇` U+3007, `〻` U+303B,
# CJK Unified, Compatibility, and Extensions A..I) from Japanese Hiragana/Katakana mora characters
# (including prolonged sound mark `ー` and halfwidth Katakana, excluding middle dot `・`).
_HAN_CHAR_RE = re.compile(
    r"[\u3005\u3007\u303b\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff\U00020000-\U000323af]"
)
_KANA_MORA_RE = re.compile(
    r"[\u3041-\u3096\u309d-\u309f\u30a1-\u30fa\u30fc-\u30ff\u31f0-\u31ff\uff66-\uff9f]"
)
_WORD_TOKEN_RE = re.compile(r"\d+(?:[.,:/]\d+)+|[^\W_]+(?:['’_-][^\W_]+)*", re.UNICODE)
_MAX_TEXT_FALLBACK_SKIP_UNITS = 2


@dataclass(frozen=True, slots=True)
class WordAlignment:
    """One spoken word/token alignment interval in milliseconds relative to beat start (`0..beat_ms`).

    Optional `char_start` and `char_end` carry explicit clean-text character offsets (such as Edge TTS
    `WordBoundary` `text_offset`); when omitted, tokens match sequentially with Latin word-boundary guards.
    """

    text: str
    start_ms: int
    end_ms: int
    char_start: int | None = None
    char_end: int | None = None

    def __post_init__(self) -> None:
        if self.start_ms < 0 or self.end_ms < self.start_ms:
            raise ValueError(
                f"Invalid WordAlignment interval [{self.start_ms}, {self.end_ms}] for {self.text!r}"
            )
        if self.char_start is not None and self.char_start < 0:
            raise ValueError(f"char_start must be >= 0, got {self.char_start}")
        if (
            self.char_end is not None
            and self.char_start is not None
            and self.char_end < self.char_start
        ):
            raise ValueError(
                f"Invalid WordAlignment char span [{self.char_start}, {self.char_end}]"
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
    """Strip inline `[cue_name]` tags before TTS synthesis and map each unique cue to clean char offset.

    Collapses horizontal spaces (`' '` / `'\\t'`) after any preceding whitespace (including newlines)
    at tag splice boundaries and raises `ValueError` on duplicate `[cue_name]` tags within the same beat.
    """
    cues: dict[str, int] = {}
    clean_parts: list[str] = []
    clean_len = 0
    cursor = 0
    after_tag = False
    for match in _CUE_TAG_RE.finditer(marked_text):
        cue_name = match.group(1)
        if cue_name in cues:
            raise ValueError(f"Duplicate [cue] tag {cue_name!r} in marked_text.")
        segment = marked_text[cursor : match.start()]
        if after_tag and clean_parts and clean_parts[-1][-1].isspace():
            segment = segment.lstrip(" \t")
        if segment:
            clean_parts.append(segment)
            clean_len += len(segment)
        cues[cue_name] = clean_len
        cursor = match.end()
        after_tag = True

    tail = marked_text[cursor:]
    if after_tag and clean_parts and clean_parts[-1][-1].isspace():
        tail = tail.lstrip(" \t")
    if tail:
        clean_parts.append(tail)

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
    max_kana_moras_per_second: float = 8.0,
) -> BeatPacingReport:
    """Audit one beat against Mayer modality/redundancy bounds and post-climax breathing window.

    Segments multilingual narration into unspaced Chinese/Kanji Han ideographs (`max_cjk_chars_per_second
    = 5.8`), Japanese Hiragana/Katakana moras (`max_kana_moras_per_second = 8.0`), and space-delimited
    word tokens such as English and Korean Hangul `eojeol` (`max_words_per_second = 4.2`), evaluating
    additive speaking load `(han / s) / 5.8 + (kana / s) / 8.0 + (words / s) / 4.2 <= 1.0` and bounding
    on-stage semantic token ratio at `max_stage_text_ratio = 0.22` (`22%`).
    """
    if spec.beat_duration_ms <= 0:
        raise ValueError("beat_duration_ms must be > 0.")
    if (
        max_words_per_second <= 0.0
        or max_cjk_chars_per_second <= 0.0
        or max_kana_moras_per_second <= 0.0
    ):
        raise ValueError("Speech density ceilings must be > 0.")

    violations: list[str] = []
    hold_ms = spec.beat_duration_ms - spec.last_motion_settle_ms
    if hold_ms < min_breathing_hold_ms:
        violations.append("missing_post_climax_breathing_window")

    clean_spoken, _ = extract_cues_and_clean_text(spec.spoken_text)
    han_chars, kana_moras, non_cjk_words = _count_semantic_units(clean_spoken)
    duration_s = spec.beat_duration_ms / 1000.0
    han_rate = han_chars / duration_s
    kana_rate = kana_moras / duration_s
    word_rate = non_cjk_words / duration_s
    total_spoken_units = han_chars + kana_moras + non_cjk_words
    units_per_s = total_spoken_units / duration_s
    pace_load_ratio = (
        (han_rate / max_cjk_chars_per_second)
        + (kana_rate / max_kana_moras_per_second)
        + (word_rate / max_words_per_second)
    )
    if pace_load_ratio > 1.0:
        violations.append(
            "excessive_spoken_syllable_density"
            if (han_chars + kana_moras) >= non_cjk_words
            else "excessive_spoken_word_density"
        )

    spoken_units = max(1, total_spoken_units)
    stage_han, stage_kana, stage_words = _count_semantic_units(spec.on_stage_visible_text)
    stage_units = stage_han + stage_kana + stage_words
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
        min(last, start_frame + (duration_in_frames * 15) // 100),
        min(last, start_frame + (duration_in_frames * 70) // 100),
        min(last, start_frame + (duration_in_frames * 92) // 100),
    )


def plan_motion_sample_frames(
    beat_intervals: Sequence[tuple[int, int]],
    *,
    fps: int = 30,
    max_freeze_seconds: float = 3.0,
) -> tuple[int, ...]:
    """Build a strictly ascending frame schedule subdividing gaps to `<= max_freeze_seconds / 10`.

    Unconditionally anchors clip start `min_start`, clip end `max_end - 1`, and every beat's
    `(15%, 70%, 92%)` checkpoints, then subdivides any wider interval evenly (`<= 9` frames or
    `0.30 s` at `30 fps` for a `3.0 s` cap) so multi-second `enter-and-freeze` plateaus cannot
    hide inside leading/trailing margins or `15% -> 70%` windows.
    """
    if not beat_intervals:
        raise ValueError("Provide at least one beat `(start_frame, duration_in_frames)` interval.")
    if fps <= 0 or max_freeze_seconds <= 0.0:
        raise ValueError("Require fps > 0 and max_freeze_seconds > 0.")

    max_gap_frames = max(1, int((max_freeze_seconds * fps) / 10.0))
    raw_anchors: set[int] = set()
    min_start = beat_intervals[0][0]
    max_end = 0
    for start_f, dur_f in beat_intervals:
        f15, f70, f92 = tri_phase_beat_frames(start_f, dur_f)
        raw_anchors.update((f15, f70, f92))
        min_start = min(min_start, start_f)
        max_end = max(max_end, start_f + dur_f)

    raw_anchors.add(min_start)
    raw_anchors.add(max_end - 1)
    sorted_anchors = sorted(raw_anchors)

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
    diff_sum = _raw_l1_diff_sum(frame_a, frame_b)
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
    """Audit strictly sorted, boundary-anchored beat frames and flag frozen 'fake video PPT' clips.

    For clips reaching `max_freeze_seconds`, rejects any scale-invariant static window (where both
    adjacent steps and cumulative drift from the window anchor stay `< static_diff_threshold`)
    whose discrete upper-bound span exceeds `max_freeze_seconds`, any multi-second beat (`>=
    min_active_beat_seconds`) lacking `15% -> 70%` evolution, or clips with `< ceil(B / 2)` moving
    beats (catching short-beat jump-cut static PPT decks), while passing every pedagogical hold
    `<= 2.4 s` (covering the `0.4 to 1.5 s` target window) in `O(R)` linear raster comparisons.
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

    sampled_rasters = [stage_rasters_by_frame[f] for f in dedup_frames]
    raster_len = len(sampled_rasters[0])
    if raster_len == 0:
        raise ValueError("Stage rasters must be non-empty and identical in length.")

    n_samples = len(dedup_frames)
    denom = 255.0 * raster_len
    step_sums = [
        _raw_l1_diff_sum(sampled_rasters[idx], sampled_rasters[idx + 1])
        for idx in range(n_samples - 1)
    ]
    diffs = [step_val / denom for step_val in step_sums]
    threshold_sum = _exact_threshold_l1_sum(raster_len, static_diff_threshold)

    path_prefix = [0] * n_samples
    for idx, step_val in enumerate(step_sums):
        path_prefix[idx + 1] = path_prefix[idx] + step_val

    frame_to_sample_idx = {frame: idx for idx, frame in enumerate(dedup_frames)}
    min_start_frame = min(start_f for start_f, _dur_f in beat_intervals)
    max_end_frame = max(start_f + dur_f for start_f, dur_f in beat_intervals)

    active_moving = 0
    stalled_multi_second_beats = 0
    for start_f, dur_f in beat_intervals:
        f15, f70, _f92 = tri_phase_beat_frames(start_f, dur_f)
        idx_15 = frame_to_sample_idx[f15]
        idx_70 = frame_to_sample_idx[f70]
        if path_prefix[idx_70] - path_prefix[idx_15] < threshold_sum:
            is_beat_moving = False
        elif idx_70 == idx_15 + 1:
            is_beat_moving = step_sums[idx_15] >= threshold_sum
        else:
            is_beat_moving = (
                _raw_l1_diff_sum(sampled_rasters[idx_15], sampled_rasters[idx_70]) >= threshold_sum
            )
        if is_beat_moving:
            active_moving += 1
        elif (dur_f / float(fps)) >= min_active_beat_seconds:
            stalled_multi_second_beats += 1

    max_freeze_frames, max_upper_freeze_frames = _max_static_window_spans(
        dedup_frames,
        sampled_rasters,
        step_sums,
        path_prefix,
        threshold_sum,
    )

    max_diff = max(diffs) if diffs else 0.0
    max_freeze_duration_s = max_freeze_frames / float(fps)
    max_upper_freeze_s = max_upper_freeze_frames / float(fps)
    clip_seconds = (max_end_frame - min_start_frame) / float(fps)
    min_active_beats = max(1, (len(beat_intervals) + 1) // 2)

    is_genuine = True
    if clip_seconds >= max_freeze_seconds and (
        max_diff < static_diff_threshold
        or max_upper_freeze_s > max_freeze_seconds
        or stalled_multi_second_beats > 0
        or active_moving < min_active_beats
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


def _raw_l1_diff_sum(frame_a: Sequence[int], frame_b: Sequence[int]) -> int:
    if not frame_a or len(frame_a) != len(frame_b):
        raise ValueError("Stage rasters must be non-empty and identical in length.")
    return sum(abs(int(a) - int(b)) for a, b in zip(frame_a, frame_b, strict=True))


def _exact_threshold_l1_sum(raster_len: int, static_diff_threshold: float) -> int:
    denom = 255.0 * raster_len
    if static_diff_threshold > 1.0:
        return 255 * raster_len + 1
    threshold_sum = max(1, math.ceil(static_diff_threshold * denom))
    while threshold_sum > 1 and ((threshold_sum - 1) / denom) >= static_diff_threshold:
        threshold_sum -= 1
    while (threshold_sum / denom) < static_diff_threshold:
        threshold_sum += 1
    return threshold_sum


def _max_static_window_spans(
    dedup_frames: tuple[int, ...],
    rasters: Sequence[Sequence[int]],
    step_sums: Sequence[int],
    path_prefix: Sequence[int],
    threshold_sum: int,
) -> tuple[int, int]:
    """Compute exact `(max_freeze_frames, max_upper_freeze_frames)` in `O(R)` metric comparisons.

    Combines monotone right-endpoint dominance (`frontier_end` and segment-end span ceilings) with
    exact integer L1 forward path-sum jumps, reverse triangle-inequality witness skips, and lazy
    16-sample reference-pivot block maxima so plateaus followed by multi-step smoothstep ramps (with
    or without sub-threshold micro-noise) never trigger `O(R^2)` re-scans.
    """
    n_samples = len(dedup_frames)
    if n_samples < 2:
        return 0, 0

    def _f_prev(idx: int) -> int:
        return dedup_frames[idx - 1] + 1 if idx > 0 else dedup_frames[0]

    def _f_next(idx: int) -> int:
        return dedup_frames[idx + 1] - 1 if (idx + 1) < n_samples else dedup_frames[-1]

    max_freeze_frames = 0
    max_upper_freeze_frames = 0
    block_size = 16

    def _get_ref_dist(idx: int, pivot: int, cache: dict[int, int]) -> int:
        val = cache.get(idx)
        if val is None:
            val = 0 if idx == pivot else _raw_l1_diff_sum(rasters[pivot], rasters[idx])
            cache[idx] = val
        return val

    def _get_ref_block_max(
        blk: int,
        pivot: int,
        lo_bound: int,
        hi_bound: int,
        dist_cache: dict[int, int],
        blk_cache: dict[int, int],
    ) -> int:
        val = blk_cache.get(blk)
        if val is None:
            lo = max(lo_bound, blk * block_size)
            hi = min(hi_bound, lo + block_size - 1)
            val = max(_get_ref_dist(r, pivot, dist_cache) for r in range(lo, hi + 1))
            blk_cache[blk] = val
        return val

    seg_start = 0
    while seg_start < n_samples - 1:
        if step_sums[seg_start] >= threshold_sum:
            seg_start += 1
            continue
        seg_end = seg_start + 1
        while seg_end < n_samples - 1 and step_sums[seg_end] < threshold_sum:
            seg_end += 1

        seg_f_end = dedup_frames[seg_end]
        seg_f_next = _f_next(seg_end)
        if path_prefix[seg_end] - path_prefix[seg_start] < threshold_sum:
            max_freeze_frames = max(max_freeze_frames, seg_f_end - dedup_frames[seg_start])
            max_upper_freeze_frames = max(max_upper_freeze_frames, seg_f_next - _f_prev(seg_start))
            seg_start = seg_end + 1
            continue

        frontier_end = seg_start
        witness_anchor = -1
        witness_dist = 0
        ref_idx = -1
        ref_dist: dict[int, int] = {}
        ref_block_max: dict[int, int] = {}

        a = seg_start
        while a < seg_end:
            if (
                seg_f_end - dedup_frames[a] <= max_freeze_frames
                and seg_f_next - _f_prev(a) <= max_upper_freeze_frames
            ):
                break

            cand_dists: dict[int, int] | None = None
            if a < frontier_end:
                w = frontier_end + 1
                path_a_w = path_prefix[w] - path_prefix[a]
                if path_a_w < threshold_sum:
                    u = w
                    d_a_u = path_a_w
                    cand_dists = {a: 0}
                else:
                    if (
                        witness_anchor >= seg_start
                        and path_prefix[a] - path_prefix[witness_anchor]
                        <= witness_dist - threshold_sum
                    ):
                        a = bisect.bisect_right(
                            path_prefix,
                            path_prefix[witness_anchor] + (witness_dist - threshold_sum),
                            lo=a + 1,
                            hi=frontier_end + 1,
                        )
                        continue

                    if (
                        ref_idx >= seg_start
                        and a in ref_dist
                        and _get_ref_dist(w, ref_idx, ref_dist) - ref_dist[a] >= threshold_sum
                    ):
                        a += 1
                        continue

                    d_a_w = _raw_l1_diff_sum(rasters[a], rasters[w])
                    if ref_idx == a:
                        ref_dist[w] = d_a_w
                    if d_a_w >= threshold_sum:
                        witness_anchor = a
                        witness_dist = d_a_w
                        a = bisect.bisect_right(
                            path_prefix,
                            path_prefix[a] + (d_a_w - threshold_sum),
                            lo=a + 1,
                            hi=frontier_end + 1,
                        )
                        continue

                    if path_prefix[frontier_end] - path_prefix[a] >= threshold_sum:
                        if (
                            ref_idx < seg_start
                            or _get_ref_dist(a, ref_idx, ref_dist) >= threshold_sum // 3
                        ):
                            new_ref_dist: dict[int, int] = {a: 0, w: d_a_w}
                            u = a
                            d_a_u = 0
                            failed_mid = False
                            while True:
                                next_r = bisect.bisect_left(
                                    path_prefix,
                                    path_prefix[u] + (threshold_sum - d_a_u),
                                    lo=u + 1,
                                    hi=frontier_end + 1,
                                )
                                if next_r > frontier_end:
                                    break
                                d_mid = (
                                    d_a_w
                                    if next_r == w
                                    else _raw_l1_diff_sum(rasters[a], rasters[next_r])
                                )
                                new_ref_dist[next_r] = d_mid
                                if d_mid >= threshold_sum:
                                    failed_mid = True
                                    break
                                u = next_r
                                d_a_u = d_mid
                            if failed_mid:
                                a += 1
                                continue
                            ref_idx = a
                            ref_dist = new_ref_dist
                            ref_block_max = {}
                        else:
                            d_ref_a = _get_ref_dist(a, ref_idx, ref_dist)
                            u = a
                            d_a_u = 0
                            failed_mid = False
                            while True:
                                r = bisect.bisect_left(
                                    path_prefix,
                                    path_prefix[u] + (threshold_sum - d_a_u),
                                    lo=u + 1,
                                    hi=frontier_end + 1,
                                )
                                if r > frontier_end:
                                    break
                                blk = r // block_size
                                blk_end = min(frontier_end, (blk + 1) * block_size - 1)
                                blk_max = (
                                    _get_ref_block_max(
                                        blk,
                                        ref_idx,
                                        seg_start,
                                        seg_end,
                                        ref_dist,
                                        ref_block_max,
                                    )
                                    if r == max(a + 1, blk * block_size)
                                    else threshold_sum
                                )
                                if d_ref_a + blk_max < threshold_sum:
                                    if blk_end >= frontier_end:
                                        break
                                    u = blk_end
                                    d_a_u = d_ref_a + _get_ref_dist(blk_end, ref_idx, ref_dist)
                                    continue
                                d_ref_r = _get_ref_dist(r, ref_idx, ref_dist)
                                if d_ref_a + d_ref_r < threshold_sum:
                                    u = r
                                    d_a_u = d_ref_a + d_ref_r
                                    continue
                                if d_ref_r - d_ref_a >= threshold_sum:
                                    failed_mid = True
                                    break
                                d_mid = _raw_l1_diff_sum(rasters[a], rasters[r])
                                if d_mid >= threshold_sum:
                                    failed_mid = True
                                    break
                                u = r
                                d_a_u = d_mid
                            if failed_mid:
                                a += 1
                                continue
                    else:
                        cand_dists = {a: 0, w: d_a_w}

                    u = w
                    d_a_u = d_a_w
            else:
                u = a + 1
                d_a_u = step_sums[a]
                ref_idx = a
                ref_dist = {a: 0, u: d_a_u}
                ref_block_max = {}

            prev_frontier = frontier_end
            ext_dists: dict[int, int] = {} if cand_dists is None else cand_dists
            while u < seg_end:
                next_r = bisect.bisect_left(
                    path_prefix,
                    path_prefix[u] + (threshold_sum - d_a_u),
                    lo=u + 1,
                    hi=seg_end + 1,
                )
                if next_r > seg_end:
                    u = seg_end
                    break
                d_next = _raw_l1_diff_sum(rasters[a], rasters[next_r])
                if ref_idx == a:
                    ref_dist[next_r] = d_next
                elif cand_dists is not None:
                    ext_dists[next_r] = d_next
                if d_next >= threshold_sum:
                    u = next_r - 1
                    witness_anchor = a
                    witness_dist = d_next
                    break
                u = next_r
                d_a_u = d_next

            end_idx = u
            if cand_dists is not None and (end_idx - prev_frontier) > block_size:
                ref_idx = a
                ref_dist = ext_dists
                ref_block_max = {}

            max_freeze_frames = max(max_freeze_frames, dedup_frames[end_idx] - dedup_frames[a])
            max_upper_freeze_frames = max(max_upper_freeze_frames, _f_next(end_idx) - _f_prev(a))
            frontier_end = end_idx
            if frontier_end == seg_end:
                break
            a += 1

        seg_start = seg_end + 1

    return max_freeze_frames, max_upper_freeze_frames


def _count_semantic_units(text: str) -> tuple[int, int, int]:
    han_count = len(_HAN_CHAR_RE.findall(text))
    kana_count = len(_KANA_MORA_RE.findall(text))
    without_unspaced = _KANA_MORA_RE.sub(" ", _HAN_CHAR_RE.sub(" ", text))
    non_cjk_words = len(_WORD_TOKEN_RE.findall(without_unspaced))
    return han_count, kana_count, non_cjk_words


def _count_unmatched_units(gap_text: str) -> int:
    han_n, kana_n, word_n = _count_semantic_units(gap_text)
    return han_n + kana_n + word_n


def _is_ascii_alnum(ch: str) -> bool:
    return ch.isascii() and ch.isalnum()


def _find_token_with_word_boundary(lower_clean: str, token: str, start_cursor: int) -> int:
    """Locate `token` from `start_cursor`, enforcing Latin word boundaries against interior substrings."""
    need_left_boundary = _is_ascii_alnum(token[0])
    need_right_boundary = _is_ascii_alnum(token[-1])
    search_from = start_cursor
    n_clean = len(lower_clean)
    while search_from <= n_clean - len(token):
        pos = lower_clean.find(token, search_from)
        if pos < 0:
            return -1
        end_pos = pos + len(token)
        left_ok = (
            (not need_left_boundary) or pos == 0 or (not _is_ascii_alnum(lower_clean[pos - 1]))
        )
        right_ok = (
            (not need_right_boundary)
            or end_pos == n_clean
            or (not _is_ascii_alnum(lower_clean[end_pos]))
        )
        if left_ok and right_ok:
            return pos
        search_from = pos + 1
    return -1


def _match_word_alignment_spans(
    clean_text: str,
    beat_duration_ms: int,
    alignments: Sequence[WordAlignment],
) -> tuple[tuple[int, int, int, int], ...]:
    if not alignments:
        return ()
    spans: list[tuple[int, int, int, int]] = []
    cursor = 0
    unmatched_tokens = 0
    n_clean = len(clean_text)
    lower_clean = clean_text.lower()
    for idx, item in enumerate(alignments):
        start_ms = min(beat_duration_ms, item.start_ms)
        end_ms = min(beat_duration_ms, max(start_ms, item.end_ms))
        if item.char_start is not None:
            c_start = min(n_clean, max(cursor, item.char_start))
            raw_end = (
                item.char_end
                if item.char_end is not None
                else (item.char_start + len(item.text.strip()))
            )
            c_end = min(n_clean, max(c_start, raw_end))
            if c_end > c_start:
                spans.append((c_start, c_end, start_ms, end_ms))
                cursor = c_end
                unmatched_tokens = 0
            continue

        token = item.text.strip().lower()
        if not token:
            continue
        pos = _find_token_with_word_boundary(lower_clean, token, cursor)
        if pos < 0:
            unmatched_tokens += 1
            continue

        skipped_units = _count_unmatched_units(clean_text[cursor:pos])
        allowed_skip = min(_MAX_TEXT_FALLBACK_SKIP_UNITS, unmatched_tokens)
        if skipped_units > allowed_skip:
            unmatched_tokens += 1
            continue

        if skipped_units > 0:
            next_claims_same_pos = False
            for future in alignments[idx + 1 : idx + 3]:
                if future.char_start is not None:
                    if future.char_start == pos:
                        next_claims_same_pos = True
                    break
                future_tok = future.text.strip().lower()
                if not future_tok:
                    continue
                future_pos = _find_token_with_word_boundary(lower_clean, future_tok, cursor)
                if future_pos == pos:
                    next_claims_same_pos = True
                break
            if next_claims_same_pos:
                unmatched_tokens += 1
                continue

        end_pos = pos + len(token)
        spans.append((pos, end_pos, start_ms, end_ms))
        cursor = end_pos
        unmatched_tokens = 0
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
