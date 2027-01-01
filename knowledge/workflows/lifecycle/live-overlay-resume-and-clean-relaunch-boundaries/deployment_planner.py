# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Select inner workflow deployment mode from SQLite node 0 integrity and candidate validity.

Decision flow:
    plan_workflow_deployment --> _check_baseline_zero_integrity(lineage.sqlite3)
                             --> check candidate_valid & active_workflow.json rollback history
                             --> emit step_boundary_switch | reject_candidate | clean_relaunch
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from typing import Literal

__all__ = [
    "ACTIVE_WORKFLOW_FILENAME",
    "DeploymentDecision",
    "DeploymentMode",
    "plan_workflow_deployment",
]

DeploymentMode = Literal["step_boundary_switch", "reject_candidate", "clean_relaunch"]
ACTIVE_WORKFLOW_FILENAME = "active_workflow.json"


@dataclass(frozen=True, slots=True)
class DeploymentDecision:
    """Selected inner-session deployment action and causal rationale."""

    mode: DeploymentMode
    baseline_clean: bool
    candidate_valid: bool
    rationale: str


def plan_workflow_deployment(
    connection: sqlite3.Connection,
    *,
    expected_requests: int,
    candidate_valid: bool,
    in_flight_remaining_seconds: float = 0.0,
    in_flight_rerun_seconds: float = 0.0,
) -> DeploymentDecision:
    """Select the lightest sound deployment mode for an immutable candidate workflow directory.

    Flow:
        _check_baseline_zero_integrity --> if invalid: return clean_relaunch
                                       --> check candidate_valid
                                             +-- False --> return reject_candidate
                                             +-> True ---> return step_boundary_switch (+ drain hint)

    Called by an outer `rsi-default` seat before invoking `switch_inner_workflow` (which updates
    `runtime/active_workflow.json`) or stopping an inner session. Read-only on `connection`.
    """
    baseline_ok, baseline_note = _check_baseline_zero_integrity(connection, expected_requests)

    if not baseline_ok:
        return DeploymentDecision(
            mode="clean_relaunch",
            baseline_clean=False,
            candidate_valid=candidate_valid,
            rationale=f"Corrupted node 0 requires clean relaunch: {baseline_note}",
        )
    if not candidate_valid:
        return DeploymentDecision(
            mode="reject_candidate",
            baseline_clean=True,
            candidate_valid=False,
            rationale="Candidate workflow failed pre-switch syntax, import, or template validation.",
        )
    should_drain = 0.0 < in_flight_remaining_seconds < 0.25 * in_flight_rerun_seconds
    drain_note = (
        "Drain active run before switching."
        if should_drain
        else "Eligible for immediate switch_inner_workflow."
    )
    return DeploymentDecision(
        mode="step_boundary_switch",
        baseline_clean=True,
        candidate_valid=True,
        rationale=f"Verified node 0 and validated immutable workflow directory. {drain_note}",
    )


def _check_baseline_zero_integrity(
    connection: sqlite3.Connection,
    expected_requests: int,
) -> tuple[bool, str]:
    """Verify that node 0 settled maturely with 100% request coverage and verified artifacts."""
    row = connection.execute(
        "SELECT status, completed_requests, timed_out, artifact_verified "
        "FROM nodes WHERE node_id = 0"
    ).fetchone()
    if row is None:
        return (False, "Node 0 missing from lineage table.")
    status, completed_requests, timed_out, artifact_verified = row
    if status != "mature":
        return (False, f"Node 0 status is {status!r}, expected 'mature'.")
    if bool(timed_out) or int(completed_requests) < expected_requests:
        return (
            False,
            f"Node 0 truncated ({completed_requests}/{expected_requests} requests).",
        )
    if not bool(artifact_verified):
        return (False, "Node 0 raw artifacts failed verification.")
    return (True, "Node 0 verified complete.")
