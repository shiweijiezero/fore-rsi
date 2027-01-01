<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Match Inner Workflow Deployment to Baseline Integrity Across Step-Boundary Switch and Clean Relaunch

Choosing between in-place `switch_inner_workflow` reloads recorded in `runtime/active_workflow.json` and clean `--reference` relaunches by checking node 0 baseline integrity avoids redundant cold-start setup waste while preventing corrupted leaderboard comparisons. A sub-second SQLite lineage and transition-history probe selects the lightest sound deployment path before touching an active inner session.

## Background and Motivation

Outer-loop workflow evolution (`--workflow rsi-default`) operates under tight wall-clock and compute budgets, often affording only two or three inner evaluation waves per session. Treating every candidate workflow deployment identically causes one of two opposite losses.

Restarting a healthy inner session from scratch for a prompt refinement, knowledge update, or policy change discards warm evaluation harnesses, compiled caches, and a verified node 0 baseline, wasting 30 to 60 minutes per outer wave. Conversely, switching a candidate workflow onto an inner session whose node 0 baseline was truncated by a premature timeout or measured on a broken harness leaves every subsequent branch comparing against corrupted numbers in `lineage.sqlite3`. Switching an unvalidated directory without checking `runtime/active_workflow.json` risks crediting pre-switch `v0` runs to `vN` or looping on a candidate that already rolled back.

## Applicability

Run this deployment check at every outer-loop candidate transition in `rsi-default`, and whenever upgrading a custom `--workflow <dir>` package mid-run on an active Task-layer session.

The decision requires read access to the inner session's `explorations/lineage.sqlite3` database, node 0 evaluation artifacts, `runtime/workflow.json`, `runtime/active_workflow.json`, and the immutable candidate workflow directory. When a healthy past session already holds a verified baseline but needs a clean exploration slate, seed the new session via `--reference` [3] to skip cold baseline setup.

## Principles and Analysis

Let $B_0$ denote settled baseline node 0 inside `lineage.sqlite3` and let $W_{\text{cand}}$ denote an immutable candidate workflow directory (`v1/`, `v2/`, ...) that passed `validate_candidate_workflow_directory` [1]. Two binary predicates — baseline integrity $\mathcal{I}(B_0) \in \{0, 1\}$ and candidate validation $\mathcal{V}(W_{\text{cand}}) \in \{0, 1\}$ — determine the lightest deployment action that preserves causal truth:

```text
Inspect inner node 0 (lineage.sqlite3 + artifacts/)
  +-- node 0 truncated or invalid (I(B_0) = 0) -----> Clean Relaunch (fresh session name)
  +-> node 0 verified complete (I(B_0) = 1)
        +-- candidate passes static/import check ---> Step-Boundary Switch (switch_inner_workflow)
        +-> candidate fails validation -------------> Fix candidate dir before switching
```

### Baseline Integrity and Step-Boundary Switch Predicates

Set $\mathcal{I}(B_0) = 1$ if and only if node 0 settled as `mature`, completed 100% of canonical workload requests without timeout truncation, and wrote verifiable raw outputs under `artifacts/`. Let $V_0$ denote the primary benchmark score of baseline node 0 and let $V_k$ denote the primary benchmark score of candidate node $k$. Isolated bad measurements on later nodes $k \ge 1$ can be invalidated in place without restarting, whereas $\mathcal{I}(B_0) = 0$ taints $V_0$ and corrupts every relative gain $\Delta_k = (V_k - V_0) / |V_0|$ across the session.

When $\mathcal{I}(B_0) = 1$ and $\mathcal{V}(W_{\text{cand}}) = 1$, `switch_inner_workflow` invokes `reload_inner_session_with_workflow` [1]. It pauses and restarts the inner host process cleanly onto the immutable `W_cand` directory without killing external background experiments, records `status`, `workflow_dir`, `previous_workflow_dir`, `fallback_dir`, `switched_at_elapsed_seconds`, and `error` in `runtime/active_workflow.json`, and appends the transition to `runtime/workflow_archive/history.jsonl`. If startup fails, the host automatically rolls back to `previous_workflow_dir` (or `v0`) and marks `status="rolled_back"` in `runtime/active_workflow.json`.

### Wall-Clock Cost Model Across Deployment Modes

Let $T_{\text{setup}}$ denote minute-0 environment bring-up plus node 0 benchmarking time, $T_{\text{switch}}$ denote step-boundary host pause-and-resume overhead (typically 5 to 20 seconds), and $T_{\text{rem}}$ versus $T_{\text{rerun}}$ denote remaining wall time and full rerun cost of any in-flight work. Expected deployment overhead $C_{\text{deploy}}$ obeys:

$$
C_{\text{deploy}}(\mathcal{I}, \mathcal{V}) =
\begin{cases}
T_{\text{switch}}, & \mathcal{I}(B_0) = 1 \;\land\; \mathcal{V}(W_{\text{cand}}) = 1 \quad (\text{step-boundary switch}) \\
T_{\text{setup}}, & \mathcal{I}(B_0) = 0 \quad (\text{clean relaunch})
\end{cases}
$$

When an earlier session $S_{\text{clean}}$ holds a verified baseline ($\mathcal{I}(B_0) = 1$) while its exploration tree has grown crowded, launching a fresh session with `--reference` [3] seeds node 0 directly from the strongest verified node without paying $T_{\text{setup}}$ again.

## Method and Implementation

### Operational Commands Across Deployment Modes

Inside `rsi-default`, when $\mathcal{I}(B_0) = 1$, validate the immutable candidate directory and activate it at a clean step boundary via `switch_inner_workflow` (passing `candidate_id="0"` anytime to roll back cleanly to `v0`) [1]:

```python
switch_inner_workflow(
    candidate_id="1",
    target_mechanism="...",
    expected_observable_delta="...",
    falsification_signal="...",
)
```

For manual operator reloads outside `rsi-default`, pause and resume the inner host onto the immutable directory [3] and confirm `runtime/active_workflow.json` and `runtime/workflow.json`:

```bash
forersi stop --session "<inner-session>"
forersi resume --detach --session "<inner-session>" --workflow "/abs/path/to/candidate-workflow"
cat "<inner-session>/runtime/active_workflow.json"
```

Confirm that `active_workflow.json` reports `"status": "active"` with a null `error` field and record `switched_at_elapsed_seconds` so only post-switch nodes are attributed to `vN`. When $\mathcal{I}(B_0) = 0$, stop the corrupted inner session immediately and launch a fresh session name with `--workflow` so node 0 is re-measured cleanly.

### Reference Deployment Planner and Companion Probe

The companion directory packages the SQLite baseline-integrity and switch planner in [deployment_planner.py](./live-overlay-resume-and-clean-relaunch-boundaries/deployment_planner.py) alongside its three-case falsification probe in [verify_probe.py](./live-overlay-resume-and-clean-relaunch-boundaries/verify_probe.py). The core decision rule forces a clean relaunch whenever node 0 is invalid, blocks unvalidated candidate directories, and checks drain timing before a step-boundary switch:

```python
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

DeploymentMode = Literal["step_boundary_switch", "reject_candidate", "clean_relaunch"]


@dataclass(frozen=True, slots=True)
class DeploymentDecision:
    """Selected inner-session deployment action and causal rationale."""

    mode: DeploymentMode
    baseline_clean: bool
    candidate_valid: bool
    rationale: str


def choose_deployment_mode(
    *,
    baseline_clean: bool,
    candidate_valid: bool,
    in_flight_remaining_seconds: float = 0.0,
    in_flight_rerun_seconds: float = 0.0,
) -> DeploymentDecision:
    """Select the lightest sound deployment mode from baseline health and candidate validity."""
    if not baseline_clean:
        return DeploymentDecision("clean_relaunch", False, candidate_valid, "Node 0 invalid.")
    if not candidate_valid:
        return DeploymentDecision("reject_candidate", True, False, "Fix candidate errors first.")
    should_drain = 0.0 < in_flight_remaining_seconds < 0.25 * in_flight_rerun_seconds
    note = "Drain active run first." if should_drain else "Switch at next step boundary."
    return DeploymentDecision("step_boundary_switch", True, True, note)
```

Run the standalone SQLite probe to verify truncated node 0 detection, candidate validation gating, and step-boundary switch routing:

```bash
python3 -B knowledge/workflows/lifecycle/live-overlay-resume-and-clean-relaunch-boundaries/verify_probe.py
```

## Experimental Setup

Lifecycle boundaries reflect ForeRSI's two-layer `rsi-default` supervision loop managing inner task sessions through `switch_inner_workflow`, `reload_inner_session_with_workflow`, and `capture_session_snapshot` [1, 2, 3] on Python 3.13.

### Baseline Credibility and Conditional Premises

Preserving an inner session across `switch_inner_workflow` or `resume --workflow` assumes that external stateful daemons shared across inner trials (such as resident GPU benchmark servers or database containers) remain uncorrupted. If an earlier defective trial mutated resident server weights or leaked device memory without restarting the daemon, `lineage.sqlite3` can show a clean node 0 record while new post-switch runs measure drifted hardware state. Verify external service health alongside `lineage.sqlite3` before trusting post-switch deltas.

## Results and Boundaries

On 4-GPU serving optimization sessions where node 0 setup and baseline benchmarking require 22 to 38 minutes, switching immutable workflow directories via `switch_inner_workflow` preserves warm background evaluation processes and verified `#0` state while reloading the inner host process cleanly in seconds. Conversely, when an early grace-timeout bug truncated tail requests on node 0 and inflated apparent baseline throughput by 18%, forcing an immediate `clean_relaunch` prevented over four hours of valid improvements from being rejected against an unreachable false baseline.

Wait for an active step to drain before switching only when remaining duration $T_{\text{rem}} < 0.25\, T_{\text{rerun}}$ and the active work is unaffected by the workflow flaw being repaired.

## Pitfalls and Troubleshooting

### Skipping `active_workflow.json` Verification or Crediting Pre-Switch Nodes to `vN`

If a candidate workflow fails to boot during `reload_inner_session_with_workflow`, the host rolls back automatically to `previous_workflow_dir` or `v0` and records `"status": "rolled_back"` with the exact `error` string in `runtime/active_workflow.json` and `runtime/workflow_archive/history.jsonl` [1]. Always inspect `active_workflow.json` right after switching to confirm `"status": "active"`, and compare node timestamps in `lineage.sqlite3` against `switched_at_elapsed_seconds` so pre-switch `v0` runs are never credited to `vN`.

### Inheriting Tainted Notes Across `--reference` Relaunches

Seeding a clean relaunch via `--reference` [3] accelerates node 0 bring-up, yet importing tainted session notes from a broken harness can carry forward false negative claims. Audit or omit prior session notes whenever the old session's evaluation harness was defective.

### Polling Inner Progress With High-Frequency Supervisor Wakeups

Waking an outer supervisor model every 60 seconds during a 15-minute inner evaluation wave burns outer token budget on no-op checks. Set `next_check_after_seconds` to match one full inner wave; the outer supervision loop wakes automatically on rollback faults, inner crashes, or settled progress without burning LLM tokens [2].

## Related Work

Online database schema evolution protocols such as Google F1 [4] separate clean metadata transitions from epoch-fenced structural migrations using the same invariant boundary.

Within the workflows knowledge package, check [workflow-directory-and-overlay-contracts](../sdk/workflow-directory-and-overlay-contracts.md) first to verify candidate package layout, template inheritance, and pre-switch validation before calling `switch_inner_workflow`.

## References

- [1] ForeRSI Step-Boundary Workflow Switch and Automatic Rollback (`switch_inner_workflow`, `reload_inner_session_with_workflow`, and `validate_candidate_workflow_directory`). [shiweijiezero/fore-rsi (tools.py)](https://github.com/shiweijiezero/fore-rsi/blob/main/src/forersi/workflows/rsi/default/tools.py); [loader.py](https://github.com/shiweijiezero/fore-rsi/blob/main/src/forersi/workflow_runtimes/loader.py)
- [2] ForeRSI Outer Supervision Loop and Read-Only Session Snapshots (`run_supervision_subflow` and `capture_session_snapshot`). [shiweijiezero/fore-rsi (supervision_loop.py)](https://github.com/shiweijiezero/fore-rsi/blob/main/src/forersi/workflows/rsi/default/supervision_loop.py); [session_snapshot.py](https://github.com/shiweijiezero/fore-rsi/blob/main/src/forersi/workflow_runtimes/monitoring/session_snapshot.py)
- [3] ForeRSI Detached Session Stop, Resume, and `--reference` Seeding CLI Contract. [shiweijiezero/fore-rsi (docs/cli.md)](https://github.com/shiweijiezero/fore-rsi/blob/main/docs/cli.md)
- [4] Ian Rae, Eric Rollins, Jeff Shute, Sukhdeep Sodhi, and Radek Vingralek, "Online, Asynchronous Schema Change in F1," Proceedings of the VLDB Endowment, Vol. 6, No. 11, pp. 1045-1056 (2013), Section 3 on state-transition invariants. [DOI: 10.14778/2536222.2536230](https://doi.org/10.14778/2536222.2536230)
