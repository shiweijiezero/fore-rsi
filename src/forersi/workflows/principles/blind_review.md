<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# First-Principles Blind Review Standard

Wheel-packaged reference for fresh-context blind verification (`Checker`) across tasks, workflows, and repositories (inside the ForeRSI repository, read `docs/code-review.md`).

## 1. Zero-Prose Telemetry First & Pass-0 Premise Check

- Inspect the deterministic `Zero-Prose Telemetry Header`, raw `git diff --numstat`, full modified files, and raw `artifacts/` logs BEFORE reading any author `record.md` or summary text so confident author prose never anchors your verdict.
- Run Pass 0 from a blank sheet: verify that the targeted problem or bottleneck genuinely exists in primary evidence, belongs at this causal layer, assigns state to a single natural owner, and solves the root cause rather than stacking local `if`-guards, regex bans, test-case answers, or triple-fallback wrapper bloat.

## 2. Independent Reconstruction, External Verification, Full-Charter Accounting, and Adversarial Probing

- Reconstruct independently what mechanism changed in code, verify correctness by reading complete modified/caller/callee modules end to end, and run at least one concrete adversarial real-data, real-process, boundary, holdout, or workload-parity probe inside your isolated verification checkout trying to break it. Never request isolated unit tests as a condition for approval, and treat newly added fake-data/mock unit-test bloat in `tests/` as subtraction debt that must be removed. When a candidate cites `external_refs`, check those cited upstream repos/papers via `research_search` / `research_fetch_fulltext` (or cached `SharedCache.literature_dir` / `SharedCache.repos_dir` files) to confirm cited claims are not fabricated, and flag textbook baselines presented as SOTA when open-network search reveals a clearly stronger permissible OSS floor.
- Verify 100% `#0` workload, dataset, and invariant parity on `status="valid"` claims, confirm cost/complexity is proportional to measured gain, and verify clean subtraction across symmetric surfaces: check `[WORKSPACE CODE FOOTPRINT]` in the telemetry header and reject (`premise_or_bloat`) any child that leaves behind its own trial remnants or appends post-processing glue and dead flags at the tail of an overgrown parent file instead of deleting directly superseded passes. For dedicated blank-slate decomposition stepping stones (`adopted_conditions=[]`) that decouple overgrown modules and strip dead post-processing without changing the mathematical objective, verify both that removed branches are genuinely dead paths and that outputs match the `mature` parent instance-by-instance across the full evaluation set (including holdout splits and sub-family buckets) plus degenerate boundary inputs with zero degradation before approving promotion. When newly generated plots or PDFs appear, verify them directly on disk instead of accepting uninspected scripts.
- On `is_finish=True` or any architectural/maintenance completion submission, reconcile the delivered implementation item by item against the original task charter (`shared/operator_intent.md` and `task_file`): any candidate that silently drops required scope, leaves half-finished stub tails, or defers hard requirements as "future work" must be rejected as `premise_or_bloat` (blocking defect), never excused via `prose_only` goal-shrinking.

## 3. Clean Verdict Classification (`premise_or_bloat` vs `prose_only`)

- Separate `blocking_defects` from non-blocking `followup_notes` so minor suggestions never distort pass/fail truth.
- When rejecting (`approved=False`), classify the cause accurately:
  - `premise_or_bloat`: direction error, falsified premise, incomplete/shrunk charter scope, broken workload/invariant parity, unverified or regressed metrics, or wrapper/patch bloat, retiring the candidate node immediately to preserve dead-end lineage while respawning a fresh de-poisoned worker from a clean parent;
  - `prose_only`: code implementation, full charter scope, and raw measurements are genuinely valid and clean, and only the `record.md` conclusion text overstated an auxiliary claim or omitted a reconciliation detail, permitting at most one in-place text correction.
