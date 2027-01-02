# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Minimal `SidecarWatchdogCheckpoint`, overdue-node watermarks, and self-telemetry."""

from __future__ import annotations

import time
from collections.abc import Sequence
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from forersi.agent_runtimes.usage.summary import TokenUsage, format_token_count, format_usd
from forersi.workflow_runtimes.lead_checker_workflow import (
    CHECKPOINT_FILENAME,
    LeadCheckerCheckpoint,
)
from forersi.workflow_runtimes.monitoring.budget_pacing import (
    collect_richer_session_usage,
    compute_oversight_spend_breakdown,
)

WATCHDOGS_WORKGROUP_NAME = "watchdogs"
DEFAULT_PATROL_INTERVAL_SECONDS = 1800
MIN_PATROL_INTERVAL_SECONDS = 60
MAX_PATROL_INTERVAL_SECONDS = 3600
OVERDUE_EXPLORING_NODE_STEP_SECONDS = 1800
_MAX_CHECKIN_HISTORY_SAMPLES = 24

type WatchdogActionKind = Literal[
    "observe",
    "message",
    "urgent_message",
    "retire_node",
    "repair_pool",
    "pause_session",
    "policy_update",
]

__all__ = [
    "CHECKPOINT_FILENAME",
    "DEFAULT_PATROL_INTERVAL_SECONDS",
    "MAX_PATROL_INTERVAL_SECONDS",
    "MIN_PATROL_INTERVAL_SECONDS",
    "OVERDUE_EXPLORING_NODE_STEP_SECONDS",
    "WATCHDOGS_WORKGROUP_NAME",
    "SidecarWatchdogCheckpoint",
    "WatchdogActionKind",
    "format_watchdog_self_telemetry",
    "normalize_watchdog_member_key",
]


def normalize_watchdog_member_key(raw_key: str) -> str:
    """Strip outer whitespace, quotes, and backticks from a target member identifier."""
    cleaned = raw_key.strip()
    while len(cleaned) >= 2 and cleaned[0] in "'\"`" and cleaned[-1] == cleaned[0]:
        cleaned = cleaned[1:-1].strip()
    return cleaned.strip("'\"` \t\r\n")


class WatchdogCheckinSample(BaseModel):
    """Compact telemetry sample for one completed Watchdog check-in."""

    model_config = ConfigDict(extra="ignore")

    review_number: int
    wall_epoch: float
    had_intervention: bool = False
    action_kind: WatchdogActionKind = "observe"
    report_published: bool = False
    report_name: str = ""
    next_check_seconds: int = DEFAULT_PATROL_INTERVAL_SECONDS
    wake_reasons: list[str] = Field(default_factory=list)
    target_nodes: list[str] = Field(default_factory=list)
    target_seats: list[str] = Field(default_factory=list)


class SidecarWatchdogCheckpoint(LeadCheckerCheckpoint):
    """Compact checkpoint persisted at `<sidecar>/runtime/workflow/checkpoint.json`."""

    model_config = ConfigDict(extra="ignore")

    watchdog_name: str | None = None
    target_session: str | None = None
    review_number: int = 0
    opening_reality_check_done: bool = False
    next_check_after_seconds: int | None = None
    next_check_at_epoch: float | None = None
    fault_backoff_until_epoch: float | None = None
    last_summary: str = ""
    last_action_kind: WatchdogActionKind = "observe"
    overdue_node_milestones: dict[str, int] = Field(default_factory=dict)
    checkin_history: list[WatchdogCheckinSample] = Field(default_factory=list)

    def record_checkin(
        self,
        *,
        review_number: int,
        wall_epoch: float,
        had_intervention: bool,
        report_published: bool,
        next_check_seconds: int,
        wake_reasons: Sequence[str],
        action_kind: WatchdogActionKind = "observe",
        report_name: str = "",
        target_nodes: Sequence[str] = (),
        target_seats: Sequence[str] = (),
    ) -> None:
        """Append one bounded check-in sample and update latest action kind."""
        self.last_action_kind = action_kind
        self.checkin_history.append(
            WatchdogCheckinSample(
                review_number=review_number,
                wall_epoch=wall_epoch,
                had_intervention=had_intervention,
                action_kind=action_kind,
                report_published=report_published,
                report_name=report_name,
                next_check_seconds=next_check_seconds,
                wake_reasons=list(wake_reasons)[:4],
                target_nodes=list(target_nodes)[:3],
                target_seats=list(target_seats)[:2],
            )
        )
        if len(self.checkin_history) > _MAX_CHECKIN_HISTORY_SAMPLES:
            self.checkin_history = self.checkin_history[-_MAX_CHECKIN_HISTORY_SAMPLES:]


def format_watchdog_self_telemetry(
    checkpoint: SidecarWatchdogCheckpoint,
    *,
    target_dir: Path,
    sidecar_dir: Path,
    inner_dir: Path | None = None,
    review_number: int,
    window_size: int = 5,
    now_epoch: float | None = None,
) -> str:
    """Render concise 1-line Watchdog spend share and patrol hit-rate for self-audit."""
    now_ts = now_epoch if now_epoch is not None else time.time()
    target_usage = collect_richer_session_usage(target_dir)
    breakdown = compute_oversight_spend_breakdown(
        target_dir,
        target_usage,
        companion_session_directory=inner_dir,
    )
    watchdog_usage = TokenUsage()
    for role_label, role_usage in breakdown.oversight_by_role:
        if "watchdog" in role_label.lower() or "auditor" in role_label.lower():
            watchdog_usage = watchdog_usage.add(role_usage)
    resolved_sidecar = sidecar_dir.resolve()
    resolved_target = target_dir.resolve()
    if (
        watchdog_usage.total_tokens == 0
        and resolved_sidecar != resolved_target
        and not resolved_sidecar.is_relative_to(resolved_target)
    ):
        watchdog_usage = collect_richer_session_usage(resolved_sidecar).total

    total_usage = breakdown.total_usage
    if total_usage.cost_usd > 0.0:
        wd_share = round(watchdog_usage.cost_usd / total_usage.cost_usd * 100.0, 1)
    elif total_usage.total_tokens > 0:
        wd_share = round(watchdog_usage.total_tokens / total_usage.total_tokens * 100.0, 1)
    else:
        wd_share = 0.0

    window = checkpoint.checkin_history[-max(1, window_size) :]
    interventions = sum(1 for s in window if s.had_intervention)
    reports = sum(1 for s in window if s.report_published)
    gaps = [
        window[i].wall_epoch - window[i - 1].wall_epoch
        for i in range(1, len(window))
        if window[i].wall_epoch >= window[i - 1].wall_epoch
    ]
    if window and now_ts > window[-1].wall_epoch:
        gaps.append(now_ts - window[-1].wall_epoch)
    avg_gap = f"{round(sum(gaps) / len(gaps))}s" if gaps else "first check-in"

    return (
        f"Watchdog self-telemetry (check-in #{review_number}): spend {format_usd(watchdog_usage.cost_usd)} "
        f"({format_token_count(watchdog_usage.total_tokens)} tokens, {wd_share}% of session "
        f"{format_usd(total_usage.cost_usd)}); recent {len(window)} check-in(s): avg gap {avg_gap}, "
        f"{interventions} intervention(s), {reports} published report(s)."
    )
