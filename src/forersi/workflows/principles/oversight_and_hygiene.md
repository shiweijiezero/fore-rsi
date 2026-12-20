<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Stigmergy Oversight, De-Poisoned Turn-1 Briefings, and Blind Verification

This guide defines how ForeRSI coordinates autonomous roles through shared on-disk truth (Stigmergy), zero-prose blind review, mid-turn preemption, and causal accountability.

## 1. Decentralized Stigmergy and Natural Single-Writer Ownership

- Never funnel concurrent worker slots or mid-turn recoveries through a centralized `Coordinator` approval queue. Workers coordinate asynchronously at zero lock cost by reading shared on-disk truth, where each artifact has one natural primary-contact author:
  1. `shared/operator_intent.md` & `shared/decision_ledger.md`: authored solely by `Coordinator`, expanding terse user remarks and implicit quality bars into a thorough, unambiguous task charter while reading `GlobalSituationSnapshot` in zero-blocking read-only mode.
  2. `shared/target_profile.md`: authored solely by the `Explorer` holding the `STUDY_PRIMARY` single-writer token (`cold_start`, `calibrate_baseline`, `restudy_impasse`); peer slots broadcast newly falsified assumptions via `send_team_message`.
  3. `shared/experiment_runbook.md` & `shared/` evaluation harnesses: authored solely by `Experimenter` during `STUDY_ENVIRONMENT` and host updates (or `PREPARE_BASELINE` `Explorer` when `Experimenter` is omitted).
  4. `explorations/<id>-<label>/record.md`: authored by the owning `ExplorerSlot`; `experiment_report.{json,md}` authored by the measuring `Experimenter`.
  5. `explorations/frontier_brief.md` & `report.md`: generated 100% deterministically by the host singleflight publisher from SQLite measurements and usage ledgers.
  6. `<session>/knowledge_base/`: proposed first-hand via optional `KnowledgeNote` when an `Explorer` concludes a verified `mature` breakthrough, checked in the same blind `sidecar-checker` turn at zero extra turn cost, and committed under the single `KnowledgeBase` lock. Heavy multi-session deduplication and external literature surveys run offline via `sidecar-knowledge`.

## 2. Mid-Turn Preemption, Expectation Check-Ins, and Mid-Run Principle Re-Anchoring

- Keep continuous conversations for healthy stateful workers (`Explorer`, `Experimenter`, `Supervisor`), using `preempt_and_steer` only when reasoning is healthy and `kick_and_respawn(KickDirective)` (four-section `Turn1Briefing`, never code recipes) when work logic degrades, rotating at clean boundaries once `>= 2` context compactions accumulate.
- Prevent mid-run recency drift before multi-compaction rotation via the non-compressed live working register (`runtime/working_register.md`) and `[PRINCIPLE RE-ANCHOR DUE]` (`compactions_since_principle_read >= 1`, sensitive `.j2`/workflow/doc/UI edits, or promotion/switch milestones): overwrite stale chronological logs in place while keeping every active operator constraint, pending slice, invariant, `<3s` probe, and falsified dead end thoroughly unpacked (never compressing active state into fixed line-count slogans), and re-read full primary principles (`workflows/principles/*.md`, `shared/operator_intent.md`) end-to-end against live `git diff` while watching `[WORKSPACE CODE FOOTPRINT]` (`total_lines`, Top-3 largest files, `shared/` lines) without hardcoded line-count bans.
- Separate same-node incremental cleanup from dedicated blank-slate structural decomposition:
  1. Same-node incremental cleanup: before settling any node or slice (`CONCLUDE_EXPLORATION` / `SETTLE_TURN`), delete trial scratch helpers and superseded functions or flags directly replaced by this node's own change and re-verify with the fast probe; never tack a sweeping multi-thousand-line legacy refactor onto the tail of a node that already achieved a metric breakthrough or experienced context compaction.
  2. Dedicated blank-slate stepping-stone decomposition (`adopted_conditions=[]`): when `--reference` inherits heavy multi-generation monolith clutter (while archiving raw prior `<ref>/shared/` read-only under `runtime/reference_shared_archive/<ref_name>/` and keeping active `shared/` clean) or tight coupling blocks the next algorithmic advance, open a fresh zero-compaction node dedicated solely to deep-module decomposition and dead post-processing removal, verifying instance-by-instance output equivalence across the full evaluation suite (including holdout buckets and degenerate boundary inputs) before blind `Checker` promotion.

## 3. Zero-Prose Telemetry Header, Expectation-Driven Adaptive Watchdog, and Thin Resets

- Feed `Checker`, `Watchdog`, and `rsi-default Supervisor` the deterministic `Zero-Prose Telemetry Header` (real wall-clock pace & probe p50, research & read hygiene metrics including `external_research_calls`, `micro_slice_ratio`, and `visual_asset_reads`, frontier diversity & `settled_since_primary_advance`, raw `git diff --numstat`, and `InFlightPulseMonitor` streaks) before any author narrative so reviewers never fall into sycophantic agreement.
- Drive `Watchdog` (`sidecar-watchdog`) via adaptive breathing horizons (`next_check_after_seconds` persisted as `next_check_at_epoch`) racing against hard `InFlightPulseMonitor` anomalies, primary-advance stalls, phase transitions, and stop signals. Trigger an initial cold-start check-in once initial grounding settles (or `360s` elapses), tighten toward `180-360s` after interventions, high compaction, or idle/hollow research when `network=open`, and relax toward `1800-3600s` when the frontier advances smoothly under slow full evaluations.
- Every `submit_watchdog_audit` call records concrete `expected_delta_evidence`, then resets `AuditorAgent` to a thin fresh conversation anchored next wake by the top-of-screen side-by-side `[CHECK-IN RECONCILIATION]` ledger, eliminating continuous observation numbness alongside causal missed-interception accountability. Reset `Checker` to zero context before every blind review (preferring cross-family models).
