<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Oversight, Blind Verification, and Knowledge Hygiene

This reference defines how ForeRSI separates working memory, blind verification, Watchdog oversight, and cross-layer workflow ownership.

## Working Continuity vs Fresh Blind Verification

- Keep continuous auto-compacted conversations for stateful working roles (`Explorer`, `Experimenter`, `Watchdog`, `Supervisor`, `Maintainer`) so deep debugging context survives transient errors and multi-hour work; after context compaction or resume, re-read the compact state card before acting.
- Reset conversations strictly for blind `Checker` verification and Socratic challenges, preferring a distinct flagship model family from the author whenever diverse quotas are configured.
- Enforce real information asymmetry on every final blind review: omit author persuasion summaries, `record.md` claims, and upstream praise summaries so `Checker` reconstructs the change independently from raw task rules, diffs, workspaces, and primary logs.
- Separate `blocking_defects` (any item blocks approval) from `followup_notes` (non-blocking improvements permitted alongside approval) so reviewers never suppress minor observations out of fear of triggering a full rework loop.

## Watchdog 5-Plane Full Coverage and Knowledge Ownership

- Cover all five operational planes without blind spots:
  1. Entry framing, cross-family model diversity, Wave-0 runbook and lock readiness, and hardware contention.
  2. Every active role's health and drift: `Explorer` long-step stalls, compaction amnesia, and costly zero-measurement self-retirements; `Experimenter` estimate inflation, zero-retirement queues, and unfixed `shared/` faults; `Checker` fast rubber-stamp approval drift.
  3. True ceiling vs external SOTA, `--reference` heritage adoption, unmerged winning branches, and fast-screen speedups.
  4. Dollar and token spend versus concrete progress, zombie processes, disk headroom, and single-writer cleanup of `<session>/knowledge_base/` contradictions.
  5. Direct repairs in `shared/`, `operator_intent.md`, `knowledge_base/`, or unleased workspaces, plus fast incident stabilization before lengthy surveys when hardware is stalled or crashing.
- Keep `<session>/knowledge_base/` single-writer during live runs: workers record facts in their own node records while Watchdog curates shared session knowledge; cross-session graduation into repository defaults runs through `sidecar-knowledge`.
- Keep `.workflow-switch` single-owner: when Layer-2 `rsi-default` is attached, `Supervisor` exclusively owns `.workflow-switch`; when Layer 1 runs standalone, Watchdog retains `.workflow-switch` authority.
