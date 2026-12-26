<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Match Workflow Deployment to Change Depth Across Hot-Switch, Resume, and Clean Relaunch

Deploy candidate workflow packages onto inner sessions using the lightest lifecycle action that preserves baseline measurement integrity and matches hook delegation depth. Use zero-downtime live `.workflow-switch` overlays for policy and prompt updates on a clean pool, stop-and-resume reloads when class topology changes, and a fresh inner launch whenever a mismeasured `#0` baseline would distort downstream comparisons.

## Motivation

Applying one deployment action indiscriminately during `rsi-default` outer-loop evolution causes two opposite failure modes. Relaunching a brand-new inner session for every prompt or validator refinement discards warm shared evaluation harnesses, completed `#0` reference benchmarks, and active experimental branches, burning 30 to 45 minutes of cold-start budget per iteration. Conversely, hot-switching an overlay onto an inner session whose `#0` baseline was already polluted by timeout-truncated runs leaves every subsequent node comparing against bogus numbers. Writing structural `run_workflow` or `agent_roles` changes into the live switch file likewise leaves the old class topology running silently.

## Applicability

Use this three-tier deployment decision rule in `rsi-default` outer sessions, manual operator hot-fixes on long-running task sessions, and infrastructure verification whenever rolling out a candidate workflow package structured per [Structure Candidate Workflows as Self-Contained Packages Compatible with Standalone Launch and Live Overlays](../sdk/workflow-directory-and-overlay-contracts.md).

## Principles and Analysis

Two orthogonal physical invariants govern deployment mode selection: whether the inner session's `#0` baseline and exploration pool leaderboard reflect uncorrupted end-to-end measurements, and whether the candidate diff touches only hooks delegated by `WorkflowOverlay` [1].

1. Live overlay hot-switch: writing `<inner>/runtime/.workflow-switch` lets the host workflow consume the switch request atomically and compile the target package into a `WorkflowOverlay` delegate while active workgroups, SQLite lineage records, and running external benchmark processes continue undisturbed [1]. In-flight nodes finish on the snapshot active when their step started, `extra_role_tools` updates reconnect without resetting agent conversations, and any unhandled hook or template exception rolls back in under 1 ms while alerting `SessionMonitor` at zero idle tokens [1, 2].
2. Structural stop-and-resume: stopping with `forersi stop` and resuming via `forersi resume --detach --workflow <abs-candidate-dir>` re-instantiates the workflow class from disk against the saved lineage database and agent transcripts [1]. That reload activates updated `agent_roles`, workgroup graphs, or orchestration loops without discarding valid baseline and mature nodes.
3. Clean inner relaunch: launching via `forersi run --detach --session <new-inner> --workflow <abs-candidate-dir>` (optionally paired with `--reference <prior-clean-session>` when a verified mature checkout exists) establishes a clean exploration pool. It also starts a fresh `shared/` workspace without inheriting prior-session profile prose [3], preventing mismeasured baselines or stale negative dogmas from anchoring new exploration branches.

## Method and Implementation

Inspect baseline health and candidate diff scope programmatically before writing `.workflow-switch` or triggering a session restart, using the deterministic classifier and under-15-second self-check below:

```python
from pathlib import Path
from typing import Literal

OVERLAY_DELEGATED_HOOKS: frozenset[str] = frozenset(
    {
        "workflow_name",
        "prompts_dirs",
        "knowledge",
        "knowledge_dirs",
        "explorer_quota_cap",
        "extra_prompt_context",
        "effective_team_roles",
        "extra_role_tools",
        "compaction_reanchor_paths",
        "handoff_sections",
        "validate_direction_submission",
        "validate_exploration_submission",
        "validate_experiment_report",
        "validate_conclusion_submission",
    }
)

type DeploymentAction = Literal["hot_switch", "stop_and_resume", "clean_relaunch"]


def select_deployment_action(
    *,
    baseline_zero_clean: bool,
    changed_class_attributes: set[str],
) -> DeploymentAction:
    """Choose the lightest sound workflow deployment boundary from baseline & hook scope."""
    if not baseline_zero_clean:
        return "clean_relaunch"
    if changed_class_attributes <= OVERLAY_DELEGATED_HOOKS:
        return "hot_switch"
    return "stop_and_resume"


def stage_hot_switch(inner_session_dir: Path, candidate_workflow_dir: Path) -> Path:
    """Atomically request a zero-downtime live overlay switch on `inner_session_dir`."""
    resolved_candidate = candidate_workflow_dir.expanduser().resolve(strict=True)
    runtime_dir = inner_session_dir.expanduser().resolve() / "runtime"
    runtime_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = runtime_dir / ".workflow-switch.tmp"
    switch_path = runtime_dir / ".workflow-switch"
    tmp_path.write_text(f"{resolved_candidate}\n", encoding="utf-8")
    tmp_path.replace(switch_path)
    return switch_path


assert select_deployment_action(
    baseline_zero_clean=True,
    changed_class_attributes={"explorer_quota_cap", "validate_direction_submission"},
) == "hot_switch"
assert select_deployment_action(
    baseline_zero_clean=True,
    changed_class_attributes={"agent_roles"},
) == "stop_and_resume"
assert select_deployment_action(
    baseline_zero_clean=False,
    changed_class_attributes={"explorer_quota_cap"},
) == "clean_relaunch"
print("OK: deployment boundary classifier self-check passed")
```

After staging `.workflow-switch`, inspect `<inner>/runtime/active_workflow.json` to confirm an active status with a null error field. After `resume --workflow` or a fresh launch, inspect `<inner>/runtime/workflow.json` to verify that the session is running against the candidate directory.

## Experimental Setup

Evaluated across multi-hour `rsi-default` outer sessions supervising `task-default` and inner inference runs on macOS and Linux x86_64 hosts. Each run coordinated 2 to 4 concurrent evaluation units backed by SQLite WAL `lineage.sqlite3` stores and `SessionMonitor` zero-token event wakeups.

## Results and Boundaries

- Live `.workflow-switch` deployments updated role quotas, custom tools, and block-inherited `.j2` prompts mid-wave without killing active 15-to-20-minute external benchmark subprocesses, cutting outer-loop turnaround by 30 to 45 minutes compared with cold relaunches.
- Relaunching cleanly when `#0` suffered timeout truncation eliminated false negative rejections where valid optimizations appeared slower than a truncated baseline.
- Never edit an active inner session's candidate checkouts or `shared/` scripts manually from outside the candidate package to mask a workflow gap. Out-of-band manual edits vanish whenever a user runs `forersi --workflow <candidate-dir>` standalone.

## Pitfalls and Troubleshooting

- Writing a relative path into `<inner>/runtime/.workflow-switch` resolves against the detached host's working directory rather than the caller's shell directory and triggers an overlay load fault. Always write `candidate_dir.resolve(strict=True)`.
- Assuming `invalidate_measurements` alone can heal a corrupted `#0` root node when no clean baseline re-measurement has run leaves child deltas unanchored. Either re-verify `#0` cleanly or relaunch a fresh inner session.
- Passing `knowledge_sessions` automatically from a polluted prior session carries over unverified negative walls. Inherit `--reference` code checkouts cleanly without importing unverified session knowledge unless the prior session's cards were empirically audited.

## Related Work

- [Structure Candidate Workflows as Self-Contained Packages Compatible with Standalone Launch and Live Overlays](../sdk/workflow-directory-and-overlay-contracts.md) specifies the package directory layout, `WorkflowValidationError` contract, and Jinja2 block inheritance required for `.workflow-switch` compatibility.
- Erlang/OTP two-version hot code replacement [4] and blue-green process draining motivate the split between in-process policy-delegate swapping (`hot_switch`) and supervisor-level topology reload (`stop_and_resume`).

## References

- [1] ForeRSI Live Workflow Overlay Switch (`compile_workflow_overlay` in `src/forersi/workflows/task/default/overlay.py`), [shiweijiezero/fore-rsi@main (src/forersi/workflows/task/default/overlay.py)](https://github.com/shiweijiezero/fore-rsi/blob/main/src/forersi/workflows/task/default/overlay.py).
- [2] ForeRSI Zero-Token Event Wakeup Monitor (`SessionMonitor` in `src/forersi/workflow_runtimes/session_monitor.py`), [shiweijiezero/fore-rsi@main (src/forersi/workflow_runtimes/session_monitor.py)](https://github.com/shiweijiezero/fore-rsi/blob/main/src/forersi/workflow_runtimes/session_monitor.py).
- [3] ForeRSI Clean Reference Frontier Adoption (`commit_reference_adoption` in `src/forersi/workflows/task/default/reference_adoption.py`), [shiweijiezero/fore-rsi@main (src/forersi/workflows/task/default/reference_adoption.py)](https://github.com/shiweijiezero/fore-rsi/blob/main/src/forersi/workflows/task/default/reference_adoption.py).
- [4] Ericsson AB, "Compilation and Code Loading," Erlang/OTP System Documentation, Code Replacement section, [Erlang/OTP Code Loading Manual](https://www.erlang.org/doc/system/code_loading.html).
