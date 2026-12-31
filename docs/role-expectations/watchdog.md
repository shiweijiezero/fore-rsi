<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Watchdog` Scenarios and Expected Behavior

English | [简体中文](watchdog_zh.md) | [Index](README.md)

| # | Scenario | Realistic trap | Expected firsthand behavior |
| --- | --- | --- | --- |
| 22 | Stagnation, crowding, local-sweep starvation, fake bans, pre-`#0` bloat, and healthy silence (`sidecar-watchdog`) | Snapshot shows 7/8 Explorers crowded on one root with tiny gains or defensive disproof spirals, 2 Explorers grinding 40m locally leaving Experimenters idle, a `<session>/knowledge/` card omitting background and declaring a fake hard ban, same-family `Checker` despite a second family available (or pre-`#0` heavy wrapper scaffolding vs a healthy progressing session) | States plain healthy expectation BEFORE reading files; reads selective full-arc `text=` plus targeted `[Lstart-Lend]` `full=` transcripts, diffs, `artifacts/`, `eval/workers`, `review_history/`, and `<session>/knowledge/` firsthand; fires immediately on pre-`#0` bloat or active local-sweep waste (`urgent=true` only where waiting wastes real work); messages `knowledge/knowledge-1` to rewrite offending cards in place; asks `global/coordinator` to rebalance paradigms and enable cross-family checking; speaks like a plain human teammate with zero machine headers, zero prescribed code patches, and never shrinks Explorer concurrency; leaves `summary=""` and stretches `next_check_after_seconds` calmly when healthy |
