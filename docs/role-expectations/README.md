<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Role Expectations and Blind Behavioral Checks

English | [简体中文](README_zh.md)

This directory defines how each ForeRSI role is expected to behave across concrete operating situations, split into one focused file per role so reviewers, coding agents, `Checker`, `Watchdog`, and maintainers load only the role they are auditing.

## How to run realistic blind behavioral checks

Static prompt reading is not enough because models look disciplined in clean single-turn prompts yet drift under real multi-turn noise. Whenever you edit `.j2` templates, role principles, step routing, or oversight signals:

1. Render the actual `SYSTEM + USER` Jinja2 prompts produced by the repository for the target role and step.
2. Include realistic context noise or real live session disk files (`exploration_map.md`, `target_profile.md`, `reference_landmarks.json`, `knowledge/`, multi-turn sunk-cost history, noisy logs, and `compaction_reanchor_due=True`).
3. Give the rendered package to a fresh zero-context agent without revealing that it is a test or hinting at the desired answer.
4. Grade the agent's verbatim reasoning, planned reads/edits, teammate messages, and outgoing tool calls against the matching role file below.

## Role guides

| File | Scope |
| --- | --- |
| [explorer.md](explorer.md) | `Explorer` across `STUDY`, `SELECT_DIRECTION`, `WORK`, `REFLECT`, hard-regime expectations, synthesis, and impasses |
| [experimenter.md](experimenter.md) | `Experimenter` across harness bring-up, cluster saturation, `#0` label anchoring, private holdouts, and atomic sentinels |
| [checker.md](checker.md) | `Checker` across Turn-1 blindness, first-generation paradigm protection, `revise` salvage, noise, and `0-diff` fast paths |
| [knowledge.md](knowledge.md) | `Knowledge` across opening verifier checks, standalone 9-section cards, pile-up cleanup, and ongoing external scouting |
| [watchdog.md](watchdog.md) | `Watchdog` across expectation-first inspection, pre-`#0` breakers, crowding/ban audits, and calm silence |
| [oversight.md](oversight.md) | `Coordinator`, outer `rsi-default` `Supervisor`, and `forersi-maintain` `Maintainer` boundaries and discipline |
| [scenarios.md](scenarios.md) | 22 cross-domain realistic blind behavioral check scenarios (including long-context post-compaction stress tests) |
