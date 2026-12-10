<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Trace Inner Root Causes in Primary Transcripts and Abstract General Workflow Mechanisms

Because full Layer-1 runs are expensive and scarce (typically one to three runs per outer-loop task), Layer-2 workflow evolution (`rsi-default`) must diagnose bottlenecks directly from raw inner conversation transcripts, complete source modules, and raw evaluation outputs—then fix upstream causes through general owning-module hooks and clear working principles rather than static AST/regex linters, `DO NOT` prompt walls, or single-incident constants.

## Motivation

When supervising or evolving a workflow from saved or live inner runs, reading only `report.md` summaries hides why progress stalled: whether `Explorer` skipped external literature search and spun on local parameter tweaks, whether fast paths ran at a `0%` hit rate due to unread callers, whether `Experimenter` burned half of wall-clock time on avoidable non-timed startup overhead, or whether truncated runs polluted `best_value`. Worse, a reactive outer loop often patches the literal symptom—adding a regex check for one function name, a hardcoded timeout constant, or a long list of forbidden tricks—which bloats prompts, constrains strong models on the next task, and leaves the underlying workflow gap unresolved.

## Principles and Judgment

1. Audit primary inner evidence early and skeptically. Inspect `runtime/harnesses/` conversation transcripts, `lineage.sqlite3`, full candidate checkouts, executed shared-harness scripts, and raw `artifacts/` as soon as `#0` and the first few inner branches settle. Treat multiple settled inner nodes or 30% elapsed budget with zero verified `mature` breakthroughs as an active workflow defect requiring immediate root-cause diagnosis.
2. Abstract from concrete incidents up to general mechanisms. Ask what general information gap, role boundary, quota mismatch, or missing working principle caused intelligent models to behave suboptimally, and express the fix cleanly via `DefaultWorkflow` hooks (`effective_team_roles`, `explorer_quota_cap`, concise `validate_*` invariants, `extra_role_tools`), compact `.j2` block overrides with periodic rethink cues, or curated `knowledge_base/` entries.
3. Keep prompts empowering and readable. Never hard-code one CLI harness's internal filename, one target engine's endpoint, magic percentages, or rigid recipe checklists into general workflow prompts, and keep all workflow records and knowledge entries written in plain everyday words.

## Practice

1. Map end-to-end wall-clock, token/USD spend, and hardware occupancy (`experiment_unit_seconds / (elapsed_seconds * total_units)`) across inner roles before editing a candidate workflow directory under `workspaces/<id>-<name>/`.
2. Walk through the full `Coordinator -> Explorer -> Experimenter -> Checker -> Watchdog` cycle after designing a workflow change to confirm role quotas match physical hardware units and no new bottleneck or redundant check is introduced.
3. Verify every candidate directory directly in Bash (`load_workflow_class_from_directory`, Jinja2 template rendering, `ruff`, and `ty`) before deploying or submitting `promote_candidate`.

## Boundaries and Exceptions

Domain-specialized workflows (such as `inference`) may include domain laws (such as Roofline bounds or output-token parity) in their own overlay templates and `knowledge_base/`, provided they state general principles rather than locking models into one model architecture's constants or one cluster's hostnames.

## Examples and References

When an inner session spent four hours across twenty branches with only one web search and repeated 8-minute cold startups per run, adding static AST checks would have changed nothing; instead, rebalancing `Explorer`-to-`Experimenter` quotas to match physical hardware units and adding concise per-stage rethink cues on external literature research and non-timed harness turnaround addressed both bottlenecks cleanly across tasks.
