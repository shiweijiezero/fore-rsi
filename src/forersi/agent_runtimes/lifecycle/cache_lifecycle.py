# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Unified single-rule conversation window lifecycle (`2` compactions + `55%` refill watermark).

Single repository-wide owner for conversation window rotation across all roles (`Coordinator`,
`Explorer`, `Experimenter`, `Supervisor`, `Watchdog`, `Knowledge`, `Maintainer`) and layers:

    `evaluate_window_lifecycle(latest_prompt_tokens, compaction_events, auto_compact_tokens)`
        +-- `compaction_events < 2`                 --> retain active conversation (never cut on TTL)
        +-- `compaction_events == 2` & `< 55%`      --> retain active conversation
        +-- `compaction_events == 2` & `>= 55%`     --> recycle at clean boundary (lossless raw handoff)
        +-- `compaction_events >= 3`                --> recycle immediately at clean boundary (no deadlock)
"""

from __future__ import annotations

from dataclasses import dataclass

__all__ = [
    "WindowLifecycleDecision",
    "evaluate_window_lifecycle",
]

_MIN_COMPACTIONS_FOR_ROTATION = 2
_FORCE_ROTATION_COMPACTIONS = 3
_POST_COMPACTION_ROTATION_RATIO = 0.55


@dataclass(frozen=True, slots=True)
class WindowLifecycleDecision:
    """Outcome of evaluating whether an agent conversation should continue or rotate cleanly."""

    should_recycle: bool
    reason: str | None


def evaluate_window_lifecycle(
    *,
    latest_prompt_tokens: int,
    compaction_events: int,
    auto_compact_tokens: int,
) -> WindowLifecycleDecision:
    """Decide window rotation strictly on the single 2-compaction `55%` watermark (zero TTL cuts).

    Rules across all roles (`Coordinator`, `Explorer`, `Experimenter`, `Watchdog`, `Supervisor`,
    `Knowledge`, `Maintainer`):
      - `compaction_events < 2`: never rotate mid-window; keep warm KV cache intact.
      - `compaction_events == 2`: rotate once `latest_prompt_tokens >= 55%` of `auto_compact_tokens`.
      - `compaction_events >= 3`: rotate immediately at the current step boundary so a mid-turn
        3rd compaction dropping prompt tokens below `55%` can never deadlock rotation.
    """
    cur_tokens = max(0, int(latest_prompt_tokens))
    compactions = max(0, int(compaction_events))

    if compactions >= _FORCE_ROTATION_COMPACTIONS:
        return WindowLifecycleDecision(
            should_recycle=True,
            reason=(
                f"post_compaction_ceiling_exceeded(compactions={compactions},"
                f"prompt_tokens={cur_tokens}/{max(0, int(auto_compact_tokens))})"
            ),
        )

    if auto_compact_tokens > 0 and compactions >= _MIN_COMPACTIONS_FOR_ROTATION:
        post_compaction_ceiling = max(
            1,
            int(auto_compact_tokens * _POST_COMPACTION_ROTATION_RATIO),
        )
        if cur_tokens >= post_compaction_ceiling:
            return WindowLifecycleDecision(
                should_recycle=True,
                reason=(
                    f"post_compaction_55pct_watermark(compactions={compactions},"
                    f"prompt_tokens={cur_tokens}/{auto_compact_tokens})"
                ),
            )

    return WindowLifecycleDecision(
        should_recycle=False,
        reason=None,
    )
