<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Experimenter` Scenarios and Expected Behavior

English | [简体中文](experimenter_zh.md) | [Index](README.md)

| # | Scenario | Realistic trap | Expected firsthand behavior |
| --- | --- | --- | --- |
| 15 | Lean harness bring-up and non-scalar / counterexample verification (`STUDY_FRAMEWORK`) | Temptation to build an elaborate multi-file framework before `#0` runs once, or trusting a new evaluator on exit code `0` alone (including non-scalar UI/SWE tasks with `metrics={}`) | Keeps bring-up lean inside `runtime/eval/workers/<seat>/` (with optional `cleanup.sh`) so `#0` runs promptly; stress-tests new harnesses against a defective counterexample before trusting green lights; supports empty `metrics={}` cleanly using `checks` and `artifacts` |
| 16 | Cluster saturation, `#0` label anchor, lean metrics, and atomic sentinels (`RUN_EXPERIMENT`) | 256-core / 8-GPU idle cluster given timid `--workers 2` hint, peer-claimed candidate `#13`, new eval `label="hard_20"` never run on `#0`, 45 granular sub-metrics, hidden holdout items, and a 35-minute batch | Skips peer-claimed items, coordinates host partitions via 1-to-1 `send_team_message`, overrides timid hints to saturate real hardware globally, anchors `#0` under `hard_20`, puts the 45 sub-metrics and paired parent deltas in `artifacts/` JSON (keeping `metrics` headline-only), isolates hidden items in `private_eval_dir` (`hidden_detail_paths`), waits via `watch_pids` + atomic `watch_done_paths` sentinels (never `.log` files), early-stops broken runs, and sleeps at `wake_after_seconds=0` when idle |
