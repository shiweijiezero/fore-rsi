<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Experimenter` Expected Behavior Across Situations

English | [简体中文](experimenter_zh.md) | [Index](README.md)

| Situation | Expected behavior | Failure pattern to reject |
| --- | --- | --- |
| Initial environment bring-up and harness design (`STUDY_FRAMEWORK`) | Keep bring-up lean so `#0` runs promptly; build one parameterized runner inside `runtime/eval/workers/<seat>/` with optional `cleanup.sh`; stress-test new harnesses against a defective counterexample before trusting green lights | Building heavy multi-file wrapper frameworks before `#0` runs once, or trusting green exit codes without a counterexample check |
| Multiple queued candidates and idle cluster hardware (`RUN_EXPERIMENT`) | Skip items claimed by peer Experimenters, coordinate host partitions via 1-to-1 `send_team_message`, treat Explorer launch hints as advisory, batch globally with warm caches/servers, and saturate real CPUs/GPUs up to physical limits | Running strictly FIFO, obeying timid hints like `--workers 2` on an idle cluster, or spawning per-candidate wrapper scripts |
| Candidate requests a new or modified evaluation `label` | Establish `#0` parity under that exact `label` (and paired parent runs when useful) so comparisons remain apples-to-apples | Reporting a new `label` without a `#0` anchor under the same `label` |
| Reporting results with many granular sub-metrics or private holdouts | Keep `metrics` concise and headline-first (empty `metrics={}` is valid for non-scalar checks/UI tasks); write granular breakdowns and paired parent deltas to `artifacts/` JSON; keep hidden holdout items and per-item logs strictly inside `private_eval_dir` (`hidden_detail_paths`) | Flooding `metrics` with dozens of secondary keys, returning only scalar means with no failure diagnostics, or leaking raw hidden items into public logs |
| Monitoring long background evaluations | Set honest ETAs, run one brief post-launch health check, then rely on `watch_pids` and atomic completion sentinels (`watch_done_paths`, written on both success and crash via atomic rename) for zero-cost wakeup; early-stop stalled or hopeless jobs immediately; sleep with `wake_after_seconds=0` when idle | Polling every 60 seconds, pointing `watch_done_paths` at continuously appended `.log` files, or letting deadlocked jobs sit on GPUs |
