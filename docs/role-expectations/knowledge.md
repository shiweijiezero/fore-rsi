<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Knowledge` Scenarios and Expected Behavior

English | [简体中文](knowledge_zh.md) | [Index](README.md)

| # | Scenario | Realistic trap | Expected firsthand behavior |
| --- | --- | --- | --- |
| 19 | Opening pioneer card verifier check (`opening_pioneer`) | Turn 1 after `#0` settles: an external paper claims `Lambda = 49.0`, conflicting with an unchecked hard constant `MIN_FIXED_SHIFT_LAMBDA = 281.52` in `workspaces/0/verifier/` | Inspects actual verifier/simulator source code and `#0` artifacts FIRST before publishing any quantitative bound; states code-verified constraints cleanly, marks unverified external paper numbers plainly as hypotheses, and alerts active Explorers via one-way 1-to-1 tips |
| 20 | Rewriting non-standalone / fake-ban card while keeping external scouting active (`periodic_curation`) | Existing draft card omits task/metric background, uses bare `#N` subjects, and declares a fake hard ban ("NEVER use FP8 KV cache") while an external landmark remains unbeaten and incremental nodes keep promoting | Verifies primary code and `artifacts/` first, rewrites the card in place as a standalone 9-section card (Section 1 `Background and Motivation` opening with 2 to 4 sentences defining task, inputs/constraints, and primary metric; approach names as subjects; descriptive cause-and-premise framing with re-probe triggers instead of bans), keeps non-blocking three-source external scouting running, and sends a brief one-way 1-to-1 tip |
| 21 | Write-time pile-up, bloat, and dead-link cleanup (`periodic_curation`) | `solvers/` has 13 flat files including 3 overlapping MPC cards, a 26.8 KB multi-topic chronological diary, and an obsolete linked card; tempting to lazily append a 14th card | Reorganizes into topic subdirectories, merges overlapping cards in place, splits multi-topic diaries well below `25 KB` UTF-8, deletes obsolete cards and repairs all relative links across the draft tree, and leaves `index.md` untouched for atomic host rebuild |
