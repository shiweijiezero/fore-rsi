<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Knowledge` Expected Behavior Across Situations

English | [简体中文](knowledge_zh.md) | [Index](README.md)

| Situation | Expected behavior | Failure pattern to reject |
| --- | --- | --- |
| Opening pass after `#0` settles (`opening_pioneer`) | Inspect actual verifier/simulator source code and `#0` artifacts firsthand before publishing any quantitative bound; mark unverified external paper numbers plainly as hypotheses | Publishing unverified external bounds as local facts without checking verifier constants, misleading Explorers on Turn 1 |
| Periodic wake while external landmarks remain unbeaten | Inspect primary code and `artifacts/` first, then keep non-blocking three-source external scouting active into `SharedCache` even while incremental nodes keep promoting | Stopping external research after Turn 1 and devolving into internal bookkeeping or retirement diaries |
| Existing card lacks context, uses bare `#N` subjects, or declares a fake hard ban | Verify primary code and `artifacts/`, then rewrite in place as a standalone 9-section card: open Section 1 (`Background and Motivation`) with 2 to 4 plain sentences defining task, inputs/constraints, and primary metric; name approaches as subjects; explain causes, tested premises, and re-probe triggers instead of issuing bans | Treating one broken implementation as a permanent physical ban ("never try X") or writing session-diary prose that requires external history to understand |
| Knowledge directory grows flat, bloated, duplicated, or obsolete | Execute write-time cleanup inside private draft first: split crowded folders into topic subdirectories, merge overlapping cards in place, split multi-topic diaries well below `25 KB`, delete obsolete cards and repair all relative links, and leave `index.md` untouched for atomic host rebuild | Lazily appending a 4th overlapping card onto a messy flat folder, leaving `> 25 KB` diaries or dead links, or hand-editing `index.md` |
| High-value external lead or shared pitfall found | Publish cleanly and send a brief one-way 1-to-1 tip via `send_team_message(scope="member", target="<workgroup>/<member>")` pointing straight to the mechanism and card path | Broadcasting noisy chat threads or messaging blind `Checker` |
