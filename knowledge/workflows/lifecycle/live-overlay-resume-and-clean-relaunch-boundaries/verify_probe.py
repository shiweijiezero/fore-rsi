# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Sub-second SQLite falsification probe for `deployment_planner.py`."""

from __future__ import annotations

import json
import sqlite3
import time

from deployment_planner import plan_workflow_deployment


def run_falsification_probe() -> None:
    """Verify clean relaunch on truncated node 0, candidate rejection, and step-boundary switch."""
    started = time.perf_counter()
    db = sqlite3.connect(":memory:")
    db.execute(
        """
        CREATE TABLE nodes (
            node_id INTEGER PRIMARY KEY,
            status TEXT NOT NULL,
            completed_requests INTEGER NOT NULL,
            timed_out INTEGER NOT NULL,
            artifact_verified INTEGER NOT NULL
        )
        """
    )

    # Case 1: Falsify switch when node 0 timed out at 410/500 requests (survivorship bias).
    db.execute("INSERT INTO nodes VALUES (0, 'mature', 410, 1, 1)")
    corrupted = plan_workflow_deployment(
        db,
        expected_requests=500,
        candidate_valid=True,
    )
    assert corrupted.mode == "clean_relaunch"
    assert not corrupted.baseline_clean

    # Case 2: Clean node 0 + invalid candidate -> reject_candidate before touching inner session.
    db.execute("UPDATE nodes SET completed_requests = 500, timed_out = 0 WHERE node_id = 0")
    rejected = plan_workflow_deployment(
        db,
        expected_requests=500,
        candidate_valid=False,
    )
    assert rejected.mode == "reject_candidate"
    assert rejected.baseline_clean
    assert not rejected.candidate_valid

    # Case 3: Clean node 0 + validated immutable candidate -> step_boundary_switch with drain check.
    switched = plan_workflow_deployment(
        db,
        expected_requests=500,
        candidate_valid=True,
        in_flight_remaining_seconds=40.0,
        in_flight_rerun_seconds=600.0,
    )
    assert switched.mode == "step_boundary_switch"
    assert "Drain active run" in switched.rationale

    elapsed_ms = (time.perf_counter() - started) * 1000.0
    print(json.dumps({"ok": True, "elapsed_ms": round(elapsed_ms, 3)}))


if __name__ == "__main__":
    run_falsification_probe()
