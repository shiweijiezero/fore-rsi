<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Enforce Complete Workload Rulers, Isolate Host Noise, and Cut Non-Timed Turnaround

Keep task evaluations both trustworthy and fast across three practices: require full workload completion against `#0` so timeout-cancelled or truncated runs never masquerade as wins, separate shared-host contention and fixed-window boundary noise from genuine code effects, and actively compress non-timed setup, compilation, loading, and warmup waiting time (paired with offline replay on saved outputs) without altering fixed task evaluation standards.

## Motivation

Three evaluation flaws repeatedly distort or slow down automated research sessions. First, when a long request, epoch, or batch hits a grace-period timeout or early error and gets dropped, surviving shorter items finish with artificially low tail latency and inflated interactivity—polluting `best_value` via survivorship bias if recorded as `valid`. Second, on shared multi-tenant machines, background processes competing for host RAM, disk/network I/O, or power budget can slow an unedited stage by 20% and cause a strong algorithmic branch to be retired by mistake. Third, teams often treat a slow evaluation wrapper—where half of every 20-minute run goes to cold startup, redundant compilation, file copying, or over-long untimed warmup—as unchangeable boilerplate instead of streamlining the shared harness and screening parameter trade-offs offline on saved traces first.

## Principles and Judgment

1. Compare against `#0`, the current strongest node per metric, and theoretical ceilings simultaneously—never celebrating a gain over a weak parent that still trails the strongest node, and requiring completed-work parity (requests, samples, tokens, or steps with zero truncation) before marking any canonical measurement `valid`.
2. Distinguish workload variance and host interference from code regressions. Fixed-duration replay benchmarks exhibit natural step jumps when one extra large item barely crosses the window boundary, while multi-tenant host contention slows unchanged baseline stages alongside modified ones. Check unchanged stage timings and host load (`MemAvailable`, CPU/IO wait, device clocks, foreign processes) before attributing a drop to candidate code.
3. Combine offline estimation on saved primary artifacts with shared-harness turnaround improvements. Saved per-item logs and traces from `#0` and early nodes allow millisecond offline calculation of scheduling, threshold, or capacity bounds (calibrated against each new full run, without inventing fake black-box simulators). Meanwhile, `Experimenter` owns cutting non-timed startup, cache, load, and warmup overhead inside `shared/` while keeping fixed timed windows and quality checks untouched.

## Practice

1. Verify raw evaluator outputs on every run: confirm zero fatal errors and full workload completion parity against `#0`; record truncated, crashed, or wrong-provenance runs as `failed` (`value: null`) and clear any previously recorded distorted non-`#0` metrics via `invalidate_measurements`.
2. Record a breakdown of non-timed setup/build/load/warmup seconds versus timed evaluation seconds in `shared/experiment_runbook.md`, and iterate on the shared harness (persistent compiler/asset caches, warm service reuse with explicit state reset, local scratch staging instead of filling workspace directories) whenever non-timed waiting represents a large share of turnaround.
3. Check host memory, I/O, and co-located load before placement and on unexpected regressions, re-testing on a clean host rather than retiring a promising mechanism from a contended measurement.

## Boundaries and Exceptions

Never shorten `[Fixed]` timed benchmark windows, drop warmup below steady-state readiness, or relax accuracy checks to speed up `valid` runs; faster turnaround comes from eliminating non-timed waste and using `reference` screens or calibrated offline replay on saved traces ahead of full runs.

## Examples and References

In a 300-second trace benchmark with a 330-second drain limit, cancelling one 26k-token tail request made tail latency look faster while dropping total completed tokens by 25%; marking incomplete runs `failed` prevented survivorship bias from displacing true frontier leaders. In the same cluster, checking an unchanged prefill sentinel in `server.log` immediately revealed that a sudden 20% throughput drop came from six co-located jobs saturating host RAM rather than the candidate's kernel change, while persisting shared compiler caches and warm instances cut per-run non-timed waiting nearly in half.
