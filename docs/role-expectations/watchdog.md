<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Watchdog` Expected Behavior Across Situations

English | [简体中文](watchdog_zh.md) | [Index](README.md)

| Situation | Expected behavior | Failure pattern to reject |
| --- | --- | --- |
| Every check-in start | State plain healthy expectations before opening files, then inspect primary originals first (selective full-arc `text=` transcript reads plus targeted `[Lstart-Lend]` `full=` checks, raw diffs, `artifacts/`, `eval/workers`, `review_history/`, and `<session>/knowledge/`) | Accepting worker summaries at face value or reading only the transcript tail |
| Pre-`#0` heavy wrapper scaffolding or slowness | Fire an immediate circuit breaker before budget burns on unverified framework sprawl | Tolerating "alive with zero errors" while `#0` has never run |
| Root crowding, local-sweep starvation, defensive disproof spirals, fake knowledge bans, or same-family `Checker` | Route `urgent=true` only to active waste (such as 40-minute local sweeps starving idle Experimenters), message `knowledge/knowledge-1` to rewrite offending cards in place, ask `global/coordinator` to rebalance paradigms and enable cross-family checking, and never shrink Explorer concurrency or prescribe code patches | Acting as chat police praising `0-diff` retirements, editing `.py`/`.j2`/`knowledge/` directly, shrinking Explorers, or adding machine headers like `[Watchdog]` |
| Session is healthy and progressing | Leave `summary=""` so no routine healthy report is published and stretch `next_check_after_seconds` calmly | Writing repetitive healthy status essays or interrupting productive workers |
