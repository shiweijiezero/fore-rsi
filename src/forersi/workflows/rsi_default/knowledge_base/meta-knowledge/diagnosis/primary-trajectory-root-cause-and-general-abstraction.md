<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Trace Inner Root Causes in Primary Transcripts and Abstract General Workflow Mechanisms

Full Layer-1 task sessions are expensive and scarce, often allowing only one to three live inner runs per workflow-evolution session. Diagnose inner bottlenecks directly from raw conversation transcripts, complete source checkouts, and raw evaluation outputs, then resolve upstream causes through general owning-module mechanisms and concise working principles rather than static workspace linters or single-incident constants.

## Motivation

When an outer-loop supervisor reads only high-level `report.md` tables or waits passively for ten inner nodes to finish, the real reasons behind slow or stalled progress stay hidden. Summary tables cannot reveal whether `Explorer` agents skipped external literature search and spun on narrow parameter tweaks, whether new fast paths ran at a `0%` hit rate because untouched callers were never inspected, whether `Experimenter` burned half of wall-clock time on cold startup overhead, or whether timeout-truncated runs polluted `best_value`. Worse, reacting to a single inner bug by adding a workspace AST/regex linter, a hardcoded timeout threshold, or a long `DO NOT` wall bloats prompt tokens, constrains model judgment on different tasks, and leaves the underlying workflow design gap intact.

Observable warning signs indicate immediately that upstream diagnosis or abstraction is off track:
- Three or more inner nodes settle—or `30%` of the inner budget elapses—with zero verified `mature` breakthroughs while outer supervision merely logs "continuing to observe."
- Candidate workflow diffs consist of custom regex/AST source scanners, hardcoded model/engine flags, or multi-paragraph cautionary checklists appended to old prompts.
- Hardware utilization (`experiment_unit_seconds / (elapsed_seconds * total_units)`) sits low while `Explorer`s pile up unscreened or duplicate queue items—or conversely, GPUs sit idle waiting on under-provisioned `Explorer`/`Experimenter` quotas.

## Principles and Judgment

1. Primary-evidence root-cause tracing: raw `runtime/harnesses/` conversation transcripts, `lineage.sqlite3`, candidate `workspaces/`, `shared/` runner scripts, and raw `artifacts/` expose *why* intelligent models made suboptimal choices (missing context, mismatched role quotas, distorted rulers, or long-horizon local tunnel vision).
2. Upward abstraction over incident patching: when an inner branch hits a specific failure `X`, ask what general workflow property `X` exemplifies. Express deterministic state invariants or team-sizing logic concisely in `DefaultWorkflow` hooks (`effective_team_roles`, `explorer_quota_cap`, `validate_*`, `extra_role_tools`), and express open-ended research and engineering habits as brief, plain-language rethink cues in `<step>.j2` prompts and curated `knowledge_base/` entries.
3. Judgment boundary between healthy exploration and workflow failure: isolated negative experiments (`retired` nodes that cleanly falsify a bold hypothesis in minutes) are healthy research; repeated un-ablated multi-change failures, `0` external searches across hundreds of turns, unbanked partial wins, or `>40%` non-timed harness waiting are systemic workflow defects requiring immediate upstream intervention.

## Practice

1. Audit `#0` and first-wave inner turns directly on disk:
   - Query `lineage.sqlite3` and raw `artifacts/` to confirm `#0` completed the full workload without truncation or artificial numeric target caps.
   - Read Turn-1+ transcripts across `Explorer`, `Experimenter`, `Checker`, and `Watchdog` alongside wall-clock, token/USD, and hardware-occupancy breakdowns.
2. Design the smallest general upstream fix from a blank slate:
   - Check `git log` and parent `record.md` rationale, then walk end-to-end through `Coordinator -> Explorer -> Experimenter -> Checker -> Watchdog` to confirm how each role behaves under the proposed change.
   - For example, if inner `Explorer`s repeatedly queue 20-minute full benchmarks without checking callers while 2 `Experimenter`s bottleneck a 4-GPU pool, scale `Experimenter` quota to `4` in `effective_team_roles` and add a two-line live-turn cue in `exploration.j2` to verify real-caller hit counts before full runs—rather than writing a 300-line Python AST scanner.
3. Verify locally in Bash before deploying: import the candidate directory via `load_workflow_class_from_directory`, render changed templates, run `ruff` and `ty`, and deploy via `.workflow-switch` or `resume --workflow`.

## Boundaries and Exceptions

Domain-specific workflows (such as `inference`) legitimately encode domain physics and invariants (such as Roofline bounds, warm-service cache resets, and output-token parity) in their overlay templates and `knowledge_base/`. Keep those domain rules architectural and model-agnostic rather than hard-coding one checkpoint's layer count, one benchmark's timeout constant, or one cluster's hostnames.

## Examples and References

In a five-hour serving optimization run, primary transcript inspection revealed only `1` external web search across `4,164` agent turns and `485s` of untimed startup/warmup overhead on every `1,100s` evaluation; adding concise per-stage rethink cues for external literature/design-motivation study and `Experimenter`-owned non-timed harness compression resolved both blind spots generally without constraining kernel or scheduling creativity. Conversely, an earlier outer-loop candidate (`rsi-inference-r2`) that stacked workspace `ImportFrom` AST scanners and rigid token-reset thresholds added brittle maintenance overhead without improving frontier breakthrough depth and was superseded.
