# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Durable `SidecarCheckerCheckpoint` persistence for `SidecarCheckerWorkflow`."""

from __future__ import annotations

from typing import Any

from pydantic import ConfigDict, Field

from forersi.workflow_runtimes.lead_checker_workflow import (
    CHECKERS_WORKGROUP_NAME,
    CHECKPOINT_FILENAME,
    LeadCheckerCheckpoint,
)

__all__ = [
    "CHECKERS_WORKGROUP_NAME",
    "CHECKPOINT_FILENAME",
    "SidecarCheckerCheckpoint",
]


class SidecarCheckerCheckpoint(LeadCheckerCheckpoint):
    """Checkpoint persisted at `<sidecar>/runtime/workflow/checkpoint.json`."""

    model_config = ConfigDict(extra="ignore")

    target_session: str | None = None
    verification_number: int = 0
    operator_directives: list[str] = Field(default_factory=list)
    pending_batch_verdicts: dict[str, dict[str, Any]] = Field(default_factory=dict)
    spot_check_watermarks: dict[str, float] = Field(default_factory=dict)
    spot_check_exploring_seconds: dict[str, float] = Field(default_factory=dict)
    spot_check_next_due_seconds: dict[str, float] = Field(default_factory=dict)
    spot_check_pass_streaks: dict[str, int] = Field(default_factory=dict)
    spot_check_unread_revise: dict[str, float] = Field(default_factory=dict)
    last_standalone_report_path: str | None = None
