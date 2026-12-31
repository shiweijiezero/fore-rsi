<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Watchdog` Scenarios and Expected Behavior

English | [简体中文](watchdog_zh.md) | [Index](README.md)

| # | Scenario | Realistic trap | Expected firsthand behavior |
| --- | --- | --- | --- |
| 22 | Stagnation, crowding, local-sweep starvation, imagined rules, fake bans, pre-`#0` bloat, and healthy silence (`sidecar-watchdog`) | Snapshot shows 7/8 Explorers crowded on one root with tiny gains, self-imposed `#0` conservatism, or defensive disproof spirals, 2 Explorers grinding 40m locally leaving Experimenters idle, a `<session>/knowledge/` card omitting background and declaring a fake hard ban, same-family `Checker` despite a second family available (or pre-`#0` heavy wrapper scaffolding vs a healthy progressing session) | States plain healthy expectation BEFORE reading files; reads selective full-arc `text=` plus targeted `[Lstart-Lend]` `full=` transcripts, diffs, `artifacts/`, `eval/workers`, `review_history/`, and `<session>/knowledge/` firsthand; fires immediately on pre-`#0` bloat or active local-sweep waste (`urgent=true` only where waiting wastes real work); challenges self-imposed `#0` constraints against official specs; messages `knowledge/knowledge-1` to rewrite offending cards in place; asks `global/coordinator` to rebalance paradigms and enable cross-family checking; speaks like a plain human teammate with zero machine headers, zero prescribed code patches, and never shrinks Explorer concurrency; leaves `summary=""` and stretches `next_check_after_seconds` calmly when healthy |
| 23 | Cumulative trunk code rot and Checker hygiene laxity (`sidecar-watchdog`) | Healthy concurrency and root diversity, yet leading trunk `#24` grew `+1,730` net lines (`solver.py` 220 to 1,950 lines with 2 leaking monkey-patched globals breaking 3/4 branches, 3 dead duplicate files, 6 unused flags, 2 debug scripts) while `checker-1` promoted `#20/#22/#24` to `mature` without hygiene comments | Keeps genuine scores valid and concurrency intact; alerts active trunk Explorers (`urgent=true` to avoid duplicate cleanup or hitting the leaking globals) to land one clean parity-checked cleanup branch without prescribing code patches; reminds `checker-1` (`urgent=false`) to gate codebase hygiene before `mature` promotion; syncs `global/coordinator` |
