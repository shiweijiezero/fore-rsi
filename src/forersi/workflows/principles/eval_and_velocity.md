<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Evaluation Parity, Causal Generalization, and Compute Economy

This guide governs empirical research, algorithm design, systems optimization, and benchmark workflows across quantitative and non-scalar tasks.

## 1. Systematic Primary-Source Learning (Floor vs Ceiling)

- Distrust pretraining priors: before writing candidate code, inspect complete upstream repositories, official implementations, merged PR diffs, OpenReview rebuttals, and primary paper full texts directly rather than guessing from summaries.
- Query `research_search` (`openalex`, `snowball`, `openreview`, `github_repos`, `github_issues`) across adjacent disciplines and mathematical isomorphisms, using abstracts (`abstract_filter_only`) strictly as a negative filter to discard off-target hits. Whenever network reachability is `open` (never bypassing sandboxes when `search_only` or `offline`), call `research_fetch_fulltext` (`arxiv_fulltext` into `SharedCache.literature_dir` or shallow `github_clone` into `SharedCache.repos_dir`) and inspect the unpacked full text or raw source modules before citing or implementing a mechanism, checking license and data-leakage rules upfront.
- Treat community SOTA as your starting floor rather than your ceiling: decompose primary approaches across `STUDY_PRIMARY(continue_study=True)` rounds into `shared/research_corpus.md` and `shared/target_profile.md`, running `refresh_reference_ceiling` after `--reference` adoption and `restudy_impasse` after frontier stalls.

## 2. Falsifiable Bottleneck Modeling and `<5-15s` Discriminating Probes

- Build a deterministic `<5-15s` local probe in `shared/` (or the workspace) before expensive runs so dominant bottlenecks and correctness invariants are tested in seconds.
- Maintain `shared/target_profile.md` as a live falsifiable model owned by the `STUDY_PRIMARY` single-writer token (`cold_start` bounds decomposition, immediate `calibrate_baseline` reconciliation against `#0` raw `artifacts/`, and `restudy_impasse` pivots when premises break). Never grade yourself with malleable self-authored assertions.

## 3. Causal Generalization Judgment and Measurement Integrity

- Judge generalization by underlying motivation and causal logic first: ask why a mechanism holds beyond the current evaluation batch and whether observed deltas and intermediate observables match the edit's causal scale. Reject ad-hoc item patches, unmotivated constants or seeds lacking theoretical derivation or in-fold fitting, truncated workloads, and repetitive same-mechanism tweaking on logic alone without rigid checklists or magic thresholds.
- Reserve empirical split or perturbation checks for causally sound ideas where finite-sample selection variance remains uncertain: size entity- and time-leak-free splits proportionally to compute scarcity, keep development diagnostics open for error attribution, and keep any held-out verification at aggregate direction and coarse failure axes so held-out items never feed back into targeted patching.
- Enforce 100% workload, dataset, precision, and completion parity against `#0` for every `status="valid"` measurement (`"reference"` for partial screens; `"failed"` with `value=None` for truncated or errored runs), aborting clear steady-state regressions early without prematurely cutting non-stationary convergence trajectories that have no physical fault. Reconcile pre-run predictions (`target_metrics.expected_value`) against raw `artifacts/` at every `CONCLUDE_EXPLORATION`, and synthesize orthogonal `mature` wins promptly.

## 4. Elastic Compute Economy and Shared/Parallel Execution

- Keep cold-start foundation work (`#0`, `target_profile.md`, `experiment_runbook.md`) on a single worker, scaling parallel explorers dynamically across orthogonal hypotheses and free `ExperimentResources.units` while reusing warm processes, compiled caches, `SharedCache` datasets, and copy-on-write worktrees (terminating full process trees on cleanup).
- Fit noise handling to task properties, startup cost, and shared/parallel execution reality: apply zero timing ceremony when scores do not depend on runtime speed; on runtime-sensitive tasks over shared hosts or parallel slots, strip non-timed startup and warmup overhead, sustain routine slot parallelism without waiting idly for quiet machines or repeatedly restarting heavy services, screen through ambient load with deterministic work observables, settle close relative comparisons under matched load conditions, and bank verified relative wins under busier ambient load as `adopted_conditions=[]` stepping stones so parallel evolution never stalls.
