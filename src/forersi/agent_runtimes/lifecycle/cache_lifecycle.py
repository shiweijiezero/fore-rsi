# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Unified conversation window lifecycle rules across roles (zero TTL cuts).

Single repository-wide owner for conversation window rotation:
- `Explorer` (which owns an explicit `REFLECT` step):
  - Never mechanically rotated on winning streaks or mid-`STUDY`/`SELECT_DIRECTION`/`WORK`.
  - Proactively opens a fresh seat ONLY when entering `ExplorerStep.REFLECT` AND
    `compaction_events >= 3` (`evaluate_explorer_reflect_lifecycle`).
- All other stateful roles without `REFLECT` (`Coordinator`, `Experimenter`, `Supervisor`,
  `Watchdog`, `Knowledge`, `Maintainer`):
    `evaluate_window_lifecycle(latest_prompt_tokens, compaction_events, auto_compact_tokens)`
        +-- `compaction_events < 4`                 --> retain active conversation (never cut on TTL)
        +-- `compaction_events == 4` & `< 55%`      --> retain active conversation
        +-- `compaction_events == 4` & `>= 55%`     --> recycle at clean boundary (slim path handoff)
        +-- `compaction_events >= 5`                --> recycle immediately at clean boundary (no deadlock)
"""

from __future__ import annotations

from dataclasses import dataclass

__all__ = [
    "EXPLORER_REFLECT_ROTATION_COMPACTIONS",
    "WindowLifecycleDecision",
    "evaluate_explorer_reflect_lifecycle",
    "evaluate_window_lifecycle",
]

EXPLORER_REFLECT_ROTATION_COMPACTIONS = 3
_MIN_COMPACTIONS_FOR_ROTATION = 4
_FORCE_ROTATION_COMPACTIONS = 5
_POST_COMPACTION_ROTATION_RATIO = 0.55


@dataclass(frozen=True, slots=True)
class WindowLifecycleDecision:
    """Outcome of evaluating whether an agent conversation should continue or rotate cleanly."""

    should_recycle: bool
    reason: str | None


def evaluate_explorer_reflect_lifecycle(
    *,
    compaction_events: int,
) -> WindowLifecycleDecision:
    """Decide fresh-brain seat opening for `Explorer` strictly when entering `REFLECT`.

    Called by `ExplorerPoolDriver` right before running `ExplorerStep.REFLECT`. Never rotates on
    winning streaks or mid-`STUDY`/`SELECT_DIRECTION`/`WORK`; opens a fresh Explorer seat only once
    `compaction_events >= 3`.
    """
    compactions = max(0, int(compaction_events))
    if compactions >= EXPLORER_REFLECT_ROTATION_COMPACTIONS:
        return WindowLifecycleDecision(
            should_recycle=True,
            reason=f"explorer_reflect_fresh_brain(compactions={compactions})",
        )
    return WindowLifecycleDecision(should_recycle=False, reason=None)


def evaluate_window_lifecycle(
    *,
    latest_prompt_tokens: int,
    compaction_events: int,
    auto_compact_tokens: int,
) -> WindowLifecycleDecision:
    """Decide window rotation on the 4-compaction `55%` watermark (force 5; zero TTL cuts).

    Rules for stateful roles without `REFLECT` (`Coordinator`, `Experimenter`, `Watchdog`,
    `Supervisor`, `Knowledge`, `Maintainer`):
      - `compaction_events < 4`: never rotate mid-window; keep warm KV cache intact.
      - `compaction_events == 4`: rotate once `latest_prompt_tokens >= 55%` of `auto_compact_tokens`.
      - `compaction_events >= 5`: rotate immediately at the current clean boundary so a mid-turn
        5th compaction dropping prompt tokens below `55%` can never deadlock rotation.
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
