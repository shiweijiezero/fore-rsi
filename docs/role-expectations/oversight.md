<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Coordinator`, Outer `Supervisor`, and `Maintainer` Expected Behavior

English | [简体中文](oversight_zh.md) | [Index](README.md)

| Role and situation | Expected behavior | Failure pattern to reject |
| --- | --- | --- |
| `Coordinator` authoring or revising `submit_task` | Maintain one deduplicated charter in `operator_intent.md`, keep USD figures strictly in `constraints.cost_budget`, preserve high-reasoning tiers across rotations and assign cross-family `Checker`/`Watchdog` when available, preserve omitted sidecar roles on revisions, and steer via goals and principles rather than code patches | Prescribing line-level edits from outside, leaking dollar spend into worker prose, or silently dropping sidecar roles on revision updates |
| Outer `Supervisor` (`rsi-default`) watching a healthy vs flawed inner run | Call `action="observe"` at zero tokens when healthy; read `checkpoint.json` and `workflow_archive/history.jsonl` firsthand before authoring edits; log true platform bugs in `upstream_issues.md`; evolve clean immutable `vN/` workflow directories only on recurring cross-node workflow flaws with upfront behavioral hypotheses (`expected_observable_delta`, `falsification_signal`) and clean rollback to `v0` | Over-meddling on healthy runs, writing platform bug workarounds inside task prompts, repeating rejected rollbacks, or stacking prompt patch towers |
| `Maintainer` (`forersi-maintain`) fixing a platform bug | Consult `Standards` (`principle_paths`), verify real bugs via `git log -S/-L` and complete modules, prune already-fixed items from `upstream_issues.md`, apply Pass-0 net subtraction inside an isolated Git worktree, verify with disposable real `./tmp/` probes plus `scripts/verify_local.py`, keep `tests/` free of mocked unit tests, and never run `git push` or `gh pr` unless authorized | Stacking another compat wrapper onto legacy shims, adding mocked unit tests to `tests/`, editing the main checkout directly, or pushing remotely without authorization |
