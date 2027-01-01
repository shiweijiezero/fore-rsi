# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Sub-second falsification probe for `overlay_auditor.py`."""

from __future__ import annotations

import time

from overlay_auditor import WorkflowSwitchSimulator, audit_workflow_package


def run_falsification_probe() -> None:
    """Verify relative-import isolation, prefixed template checks, and automatic rollback."""
    started = time.perf_counter()

    # Case 1: Clean immutable candidate using third-party + relative `.helpers` and prefixed extends.
    clean_candidate = """
    import loguru
    from .helpers import score_threshold

    class KernelCandidateWorkflow:
        workflow_name = "task-kernel"
        skills = ("hot-reload-live-server",)
        knowledge = ("inference",)
        explorer_quota_cap = 4

        def extra_prompt_context(self) -> dict[str, float]:
            return {"threshold": score_threshold()}
    """
    report_clean = audit_workflow_package(
        clean_candidate,
        package_local_modules={"helpers"},
        prompt_templates={
            "explorer/study.j2": '{% extends "task-default/explorer/study.j2" %}\n',
        },
    )
    assert report_clean.is_switch_ready

    # Case 2: Flag bare local `import helpers`, parent escape `..outside`, and unprefixed extends.
    leaky_candidate = """
    import helpers
    from ..outside import leak

    class LeakyWorkflow:
        workflow_name = "task-leaky"
    """
    report_bad = audit_workflow_package(
        leaky_candidate,
        package_local_modules={"helpers"},
        prompt_templates={
            "explorer/study.j2": '{% extends "explorer/study.j2" %}\n',
        },
    )
    assert not report_bad.is_switch_ready
    assert set(report_bad.unportable_imports) == {"..outside", "helpers"}
    assert report_bad.unprefixed_extends == ("explorer/study.j2 -> explorer/study.j2",)

    # Case 3: Successful step-boundary switch updates active_workflow.json; boot error rolls back.
    sim = WorkflowSwitchSimulator("/abs/v0")
    rec_ok = sim.switch_to("/abs/v1", lambda _path: None)
    assert rec_ok.status == "active"
    assert rec_ok.workflow_dir == "/abs/v1"
    assert rec_ok.previous_workflow_dir == "/abs/v0"
    assert sim.active_dir == "/abs/v1"

    def broken_boot(_path: str) -> None:
        raise RuntimeError("StrictUndefined variable in v2 template")

    rec_rb = sim.switch_to("/abs/v2", broken_boot)
    assert rec_rb.status == "rolled_back"
    assert rec_rb.fallback_dir == "/abs/v1"
    assert sim.active_dir == "/abs/v1"
    assert rec_rb.error is not None and "StrictUndefined" in rec_rb.error

    elapsed_ms = (time.perf_counter() - started) * 1000.0
    print(f"Workflow package probe passed in {elapsed_ms:.2f} ms")


if __name__ == "__main__":
    run_falsification_probe()
