<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Exploration Lineage, Blind Verification, and Watchdog Governance

TL;DR: Separating candidate exploration (`Explorer` running a 3-step `EXPLORE <-> REFLECT + BLIND_CHECK` loop), shared hardware/infra stewardship (`ResourceManager` over `runtime/resources/`, versioned `runtime/infra/`, and `runtime/profiling/`), zero-history cross-family verification (`Checker`), and Level-0 circuit-breaking (`Watchdog`) around one SQLite lineage store and isolated Git worktrees prevents self-grading drift, preserves reusable stepping stones, and stops runaway waste without micromanaging code.

## Background and Motivation

When the same agent that implements an optimization also runs benchmarks, interprets logs, and declares victory, three failure modes appear quickly: weak-baseline inflation, silent overfitting to visible validation data, and discarded stepping-stone commits that actually won on an orthogonal sub-module before a parallel trunk advanced. Conversely, inserting heavy approval committees ahead of every edit slows iteration to a crawl.

ForeRSI enforces strict separation of powers on top of one structured lineage store (`explorations/lineage.sqlite3`) and immutable per-node Git worktrees (`workspaces/<id>/`), keeping fast exploration decoupled from independent settlement and oversight.

## Principles and Analysis

Four architectural contracts hold the exploration and governance loop truthful.

1. Immutable lineage with nonlinear parent tracking: Baseline `#0` and every settled candidate workspace stay read-only [1]. Each active `Explorer` cycles through a clean 3-step `EXPLORE <-> REFLECT + BLIND_CHECK` loop inside its own isolated checkout under `workspaces/<id>/`, can pull or merge code from any settled parent, and updates parent metadata before settlement via `set_parents`. `ExplorationPool` records node state, metrics, and lineage atomically in SQLite WAL (`explorations/lineage.sqlite3`) while rendering `explorations/exploration_map.md` and per-node `record.md` summaries [1].
2. Shared resource stewardship and versioned runtime tooling without promotion authority: `Explorer` seats execute their own fast probes and evaluations directly using shared versioned harnesses and notes under `runtime/infra/`, shared profiling outputs under `runtime/profiling/`, and shared hardware/cluster leases coordinated by `ResourceManager` under `runtime/resources/`. `ResourceManager` keeps shared GPUs, benchmarks, and versioned `runtime/infra/` tooling healthy and contention-free without holding promotion or retirement authority, and any new evaluation metric requires a matched `#0` baseline run under the same label.
3. Zero-history cross-family blind verification: `sidecar-checker` reviews every promotion, retirement, and stop-condition claim in a fresh conversation with no mounted knowledge bias, preferring a different model family when multiple families are configured [2]. `Checker` states healthy expectations first, inspects complete modified modules, diffs against `#0` and parent commits, raw `artifacts/`, evaluation scripts, and isolated holdout data under `<output-dir>/.private_eval/<session>/` before reading author summaries. Prior rounds in `review_history/node-<id>.jsonl` load only after primary inspection finishes [2].
4. Level-0 Watchdog oversight without code ghostwriting: `sidecar-watchdog` sleeps at zero tokens between patrols, runs an opening audit right after `#0` completes to verify baseline authenticity and `.private_eval/<session>/` isolation, and wakes on self-scheduled intervals with gentle backoff on clean patrols [3]. Watchdog never edits `.py`/`.j2` source or writes `knowledge/` cards; it communicates goals, causal principles, and firsthand defects while leaving concrete implementation design to the owning role.

## Method and Implementation

Every candidate settlement resolves to one of four explicit `PublicationVerdict.outcome` tiers:

| Outcome | Workspace Fate | When to Assign |
| --- | --- | --- |
| `mature` | Preserved read-only | Verified trunk improvement, `#0` baseline, parity-checked trunk cleanup, or trunk-ready speedup |
| `reference` | Preserved read-only | Reusable kernel/verifier/profiler, verified `fix bug` repair (triggering ancestor recalibration), clean orthogonal sub-module win, or runnable Gen-1 paradigm foundation |
| `retire` | Reclaimed | Confirmed failure, broken code, cosmetic churn, or pure negative-result disproof with no reusable asset |
| `revise` | Kept writable for author | Fixable defects, messy wins needing cleanup, or branches worth pushing further |

For long-running branches, `sidecar-checker` also supports non-blocking mid-flight spot-checks (`SpotCheckVerdict` with actions `pass`, `revise` (with an `urgent` flag), or `retire`, persisted to `spot_checks/node-<id>.jsonl`) so runaway or fatally broken work is caught early without blocking healthy exploration.

`Watchdog` exercises reversible, auditable interventions through `submit_watchdog_audit`:

- `messages`: Direct human notes to any seat (`urgent=False` queues at the next step boundary; `urgent=True` interrupts mid-turn only for active waste, runaway loops, or cheating).
- `invalidate_nodes` and `restore_node_ids`: Reversible invalidation of cheating, fake-artifact, or bug-inflated nodes backed by firsthand file paths, plus restoration if a false positive is proved.
- `role_quotas`: Dynamic concurrency scaling for any role, including `quota=0` to halt a low-ROI sidecar.
- `upstream_graduation_note` and `pause_session_reason`: Escalating verified platform bugs to root `upstream_issues.md`, or pausing LLM seats cleanly without killing running background evaluations.

## Applicability and Boundaries

Apply this separation across all Task-layer runs (`task-default`, `task-inference`, and custom `TaskDefaultWorkflow` subclasses) and two-layer `rsi-default` runs (where one unified `Watchdog` supervises both inner and outer layers using `inner:` / `outer:` prefixes).

Observe two hard boundaries:

- Holdout isolation: Raw `.private_eval/<session>/` items, answers, per-item failure logs, and private paths must never enter `Checker` `feedback`, `reason`, `spot_checks/`, or `Watchdog` messages readable by `Explorer` seats.
- Pure negative disproofs: Record the verified falsification and boundary conditions in `reason`, then settle the node as `retire` rather than `reference` whenever no reusable code or tooling exists to preserve.

## Pitfalls and Troubleshooting

### Letting Author Summaries Anchor Blind Review

Reading an author's `record.md` claim before opening raw source files and `artifacts/` induces confirmation bias and masks silent harness bugs. `Checker` prompts enforce reading full modified modules, parent diffs, evaluation scripts, and raw logs first, consulting author claims and prior `review_history/` entries only afterward.

### Writing Peace-Day Watchdog Reports

Emitting routine "everything looks fine" reports on every healthy patrol pollutes session logs and burns tokens. Leave `WatchdogDecision.summary` empty on clean routine patrols so files under `watchdog/` exist only for interventions, anomalies, milestones, or standalone `--reference` audits.

### Failing to Recalibrate Ancestors After a Harness Bug Fix

When a `fix bug` candidate repairs an evaluation or metric defect, earlier settled nodes may carry bug-inflated scores that distort parent selection. Populate `PublicationVerdict.recalibration_targets` so `Watchdog` wakes immediately to inspect and invalidate affected ancestors.

## Related Work

- Pair lineage and blind oversight with immutable workflow packaging and safe live switching in [workflow-directory-contracts-and-safe-inner-switching](../sdk-and-evolution/workflow-directory-contracts-and-safe-inner-switching/workflow-directory-contracts-and-safe-inner-switching.md).
- Pair role boundaries with disk-first coordination, knowledge curation, and context rotation in [stigmergy-coordination-knowledge-curation-and-context-rotation](../collaboration-and-hygiene/stigmergy-coordination-knowledge-curation-and-context-rotation.md).

## References

- [1] ForeRSI Exploration Pool and SQLite Lineage Store (`src/forersi/workflow_runtimes/exploration_pool/pool.py`, `src/forersi/workflow_runtimes/exploration_pool/sqlite_store.py`: `ExplorationPool`, `allocate_item_workspace`, `ancestor_ids_for_parents`).
- [2] ForeRSI Blind Checker Sidecar (`src/forersi/workflows/sidecar/checker/checker.py`: `CheckerAgent`, `PublicationVerdict`, `PublicationCheck`, `SpotCheckVerdict`).
- [3] ForeRSI Watchdog Oversight Sidecar (`src/forersi/workflows/sidecar/watchdog/tools.py`, `src/forersi/workflows/sidecar/watchdog/watchdog_loop.py`: `WatchdogDecision`, `WatchdogMessage`, `NodeInvalidation`, `WatchdogRoleQuota`).
