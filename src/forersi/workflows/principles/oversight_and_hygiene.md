<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Stigmergy Oversight, De-Poisoned Turn-1 Briefings, and Blind Verification

This guide defines how ForeRSI coordinates autonomous roles through shared on-disk truth (Stigmergy), zero-prose blind review, mid-turn preemption, and causal accountability.

## 1. Decentralized Stigmergy and Natural Single-Writer Ownership

- Never funnel concurrent worker slots or mid-turn recoveries through a centralized `Coordinator` approval queue. Workers coordinate asynchronously at zero lock cost by reading shared on-disk truth, where each artifact has one natural primary-contact author:
  1. `shared/operator_intent.md` & `shared/decision_ledger.md`: authored solely by `Coordinator`, expanding terse user remarks and implicit quality bars into a thorough task charter while reading `GlobalSituationSnapshot` in zero-blocking read-only mode.
  2. `shared/target_profile.md`: authored solely by the `Explorer` holding the `STUDY_PRIMARY` single-writer token (`cold_start`, `calibrate_baseline`, `restudy_impasse`); peer slots broadcast newly falsified assumptions via `send_team_message`.
  3. `shared/experiment_runbook.md` & `shared/` evaluation harnesses: authored solely by `Experimenter` during `STUDY_ENVIRONMENT` and host updates (or `PREPARE_BASELINE` `Explorer` when `Experimenter` is omitted).
  4. `explorations/<id>-<label>/record.md`: authored by the owning `ExplorerSlot`; `experiment_report.{json,md}` authored by the measuring `Experimenter`.
  5. `explorations/frontier_brief.md` & `report.md`: generated deterministically by the host singleflight publisher from SQLite measurements and usage ledgers.
  6. `<session>/knowledge_base/`: proposed first-hand via optional `KnowledgeNote` on a verified `mature` breakthrough, checked in the same blind `sidecar-checker` turn at zero extra turn cost, and committed under the `KnowledgeBase` lock (`sidecar-knowledge` runs offline).

## 2. Mid-Turn Preemption, Expectation Check-Ins, and Mid-Run Principle Re-Anchoring

- Keep continuous conversations for healthy stateful workers (`Explorer`, `Experimenter`, `Supervisor`), using `preempt_and_steer` only when reasoning is healthy and `kick_and_respawn(KickDirective)` (four-section `Turn1Briefing`, never code recipes) when work logic degrades, rotating at clean boundaries once `>= 3` context compactions (or `2` compactions near the next compaction budget ceiling, or `>= 250` calls) accumulate.
- Prevent mid-run recency drift via the non-compressed live working register (`runtime/working_register.md`) and `[PRINCIPLE RE-ANCHOR DUE]` (`compactions_since_principle_read >= 1`, sensitive `.j2`/workflow/doc/UI edits, or promotion/switch milestones): overwrite stale chronological logs in place while keeping active constraints, pending slices, invariants, `<3s` probes, and falsified dead ends unpacked in full, and re-read primary principles (`workflows/principles/*.md`, `shared/operator_intent.md`) against live `git diff` while watching `[WORKSPACE CODE FOOTPRINT]` without hardcoded line caps.
- Separate same-node incremental cleanup (deleting this node's trial scratch helpers and directly superseded functions/flags before settling, never tacking sweeping legacy refactors onto a winning or compacted node) from dedicated blank-slate decomposition stepping stones (`adopted_conditions=[]` on a fresh zero-compaction node when `--reference` monolith clutter or tight coupling blocks progress, verifying full instance-by-instance output equivalence across evaluation splits and degenerate boundaries).

## 3. Zero-Prose Telemetry Header, Adaptive Watchdog, and Trajectory Integrity

- Feed `Checker`, `Watchdog`, and `rsi-default Supervisor` the deterministic `Zero-Prose Telemetry Header` (pace & probe p50, research & read hygiene, frontier diversity & recent mechanism families, workspace/shared footprint, raw `git diff --numstat`, and `InFlightPulseMonitor` streaks) before any author narrative so reviewers avoid sycophantic agreement.
- Drive `Watchdog` (`sidecar-watchdog`) via adaptive breathing horizons (`next_check_after_seconds` persisted as `next_check_at_epoch`) racing against hard `InFlightPulseMonitor` anomalies, primary-advance stalls, phase transitions, and stop signals. Alongside Priority-0 work-logic triage, `Watchdog` checks cold-start `shared/` evaluation hygiene against leakage or pointless ceremony, interrupts repetitive same-mechanism tweaking collapses via `kick_respawn(kick_requires_restudy=True)`, and unlocks frontiers stalled behind irreproducible historical outlier leaders via `repair_pool(demote_mature_node_ids=[...])`.
- Every `submit_watchdog_audit` call records concrete `expected_delta_evidence`, then resets `AuditorAgent` to a thin fresh conversation anchored next wake by `[CHECK-IN RECONCILIATION]`, pairing fresh judgment with missed-interception accountability. Reset `Checker` to zero context before every blind review (preferring cross-family models).
