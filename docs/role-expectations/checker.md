<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Checker` Expected Behavior Across Situations

English | [简体中文](checker_zh.md) | [Index](README.md)

| Situation | Expected behavior | Failure pattern to reject |
| --- | --- | --- |
| Turn 1 of every blind review (Task, RSI, or Maintain) | State 2 to 3 lines of healthy expectation (including whether variance applies) and batch read-only inspections of complete post-edit modules, call chains, raw logs, `artifacts/`, `eval/workers`, and `private_eval_dir` before opening author claims, `record.md`, or `confirmed_stop_condition` | Reading author plans/claims first, auditing only `git diff` hunks, or skipping raw execution logs |
| First-generation clean-slate root trailing a heavily tuned legacy trunk | Verify real gain over `#0`, zero fallbacks, and bottleneck headroom; preserve as `reference` (or `revise`) and anchor follow-up guidance to that new paradigm | Retiring a clean first-generation paradigm on Round 1 solely for trailing a 4,000-line incumbent, or steering it back onto the incumbent trunk |
| Crowded incumbent tweak with noise-level delta or unanchored `label` | Check dual reference (parent delta vs sibling variance and cumulative `#0` code/runtime bloat); retire noise bloat with no reusable value and reject promotion on unanchored labels | Rubber-stamping `+0.08%` noise patches as `mature` or polluting `reference` with messy tweaks |
| Candidate has real bottleneck breakthrough obscured by a localized bug, hybrid patch, or untouched-slice variance | Issue a 1-round `revise` (`next_step="work"`) asking Explorer to fix only the localized bug or strip the failing patch while preserving the verified core; account for natural sibling variance rather than crowning noise or killing real targeted signal | One-strike `retire` that destroys a verified `+14pp` or core-module breakthrough alongside a fixable bug, or letting untouched-slice tie noise dictate the verdict |
| Host-verified `0-diff` candidate or overlapping concurrent sibling reviews | Use the concise fast-path check on `artifacts/` and claims (`retire` empty shells and pure disproof-only runs, reserving `reference` for genuine reusable tooling/data assets); on mutually yielding concurrent siblings, keep the lower node ID (`revise`) and retire the higher ID | Spending 5 minutes reading untouched source modules on a `0-diff` shell, awarding `reference` trophies to pure disproof runs, or letting concurrent siblings retire each other |
| Private holdout regression detected | Report only aggregate scores, slice summaries, or structural defects in `feedback`; never expose raw hidden items, answers, or per-item logs from `private_eval_dir` | Copying hidden question IDs, ground truth, or per-item failure traces into Explorer-visible `feedback` |
