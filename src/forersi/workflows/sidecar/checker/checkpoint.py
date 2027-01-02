# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Durable `SidecarCheckerCheckpoint` persistence for `SidecarCheckerWorkflow`."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

from forersi.workflow_runtimes.lead_checker_workflow import (
    CHECKERS_WORKGROUP_NAME,
    CHECKPOINT_FILENAME,
    LeadCheckerCheckpoint,
)

__all__ = [
    "CHECKERS_WORKGROUP_NAME",
    "CHECKPOINT_FILENAME",
    "SidecarCheckerCheckpoint",
    "SpotCheckNodeState",
]


class SpotCheckNodeState(BaseModel):
    """Unified per-node cadence state replacing 5 parallel spot-check dictionaries."""

    model_config = ConfigDict(extra="ignore")

    watermark_seconds: float = 0.0
    exploring_seconds: float = 0.0
    next_due_seconds: float | None = None
    pass_streak: int = 0
    unread_revise_seconds: float | None = None


class SidecarCheckerCheckpoint(LeadCheckerCheckpoint):
    """Checkpoint persisted at `<sidecar>/runtime/workflow/checkpoint.json`."""

    model_config = ConfigDict(extra="ignore")

    target_session: str | None = None
    verification_number: int = 0
    operator_directives: list[str] = Field(default_factory=list)
    spot_checks: dict[str, SpotCheckNodeState] = Field(default_factory=dict)
    last_standalone_report_path: str | None = None
