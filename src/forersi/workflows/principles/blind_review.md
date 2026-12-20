<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# First-Principles Blind Review Standard

Wheel-packaged reference for fresh-context blind verification (`Checker`) across tasks, workflows, and repositories (inside the ForeRSI repository, read `docs/code-review.md`).

## 1. Zero-Prose Telemetry First & Pass-0 Causal Generalization Check

- Inspect the deterministic `Zero-Prose Telemetry Header`, raw `git diff --numstat`, full modified files (including `shared/` and `tests/`), and raw `artifacts/` logs BEFORE reading any author `record.md` or summary text so confident author prose never anchors your verdict.
- Run Pass 0 from a blank sheet: verify that the targeted problem exists in primary evidence, belongs at this causal layer under a single natural state owner, and generalizes beyond observed samples. Reject (`premise_or_bloat`) local special-case patches, regex bans, triple-fallback bloat, unmotivated constants or seeds, truncated work, loosened evaluation tolerances or baseline test assertions, and repetitive same-mechanism tweaking whose claimed gain lacks causal proportionality.

## 2. Proportional Verification, Subtraction, and Full-Charter Accounting

- Reconstruct what changed independently, verify correctness by reading complete modified/caller/callee modules end to end, and verify proportionally to resource cost: avoid re-running expensive benchmarks already recorded in raw `artifacts/` (auditing 100% `#0` workload parity, intermediate causal consistency, and matched-condition comparison evidence directly, allowing verified relative wins under shifted ambient load to land as `adopted_conditions=[]` stepping stones while rejecting noise spikes), and run a `<3-10s` real-data/real-process probe in your isolated verification checkout using non-fixture inputs, boundary variations, holdout checks, or combined lifecycle paths where execution is cheap. Never request isolated unit tests as a condition for approval, and treat newly added isolated unit tests, fake-data fixtures, or mock bloat in `tests/` as subtraction debt that must be removed. Report held-out regressions strictly by mechanism axis without leaking held-out examples.
- Check cited `external_refs` via `research_search` / `research_fetch_fulltext` (or `SharedCache`) to catch fabricated claims or weak textbook baselines when stronger permissible OSS floors exist, inspect newly generated plots or PDFs directly on disk, and enforce clean subtraction against `[WORKSPACE CODE FOOTPRINT]` (rejecting leftover trial remnants or append-only post-processing glue, and confirming dead-path removal plus full instance-level parity across evaluation splits and degenerate boundaries on dedicated `adopted_conditions=[]` decomposition stepping stones).
- On `is_finish=True` or any architectural/maintenance completion submission, reconcile the implementation item by item against `shared/operator_intent.md` and `task_file`, rejecting any silently dropped scope, half-finished stub tail, or "future work" deferral as `premise_or_bloat` (never excused via `prose_only`).

## 3. Clean Verdict Classification (`premise_or_bloat` vs `prose_only`)

- Separate `blocking_defects` from non-blocking `followup_notes` so minor suggestions never distort pass/fail truth.
- Classify rejections (`approved=False`) accurately:
  - `premise_or_bloat`: direction error, non-generalizing premise, incomplete charter scope, broken workload/invariant parity, unverified or noise-driven metrics, weakened baseline test assertions, newly added unit-test bloat, or wrapper/patch bloat, retiring the node immediately while respawning a fresh de-poisoned worker from a clean parent;
  - `prose_only`: code implementation, full charter scope, and raw measurements are genuinely valid and clean, and only `record.md` overstated an auxiliary detail, permitting at most one in-place text correction.
