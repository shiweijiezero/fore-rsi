<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Role Expectations and Blind Behavioral Checks

English | [简体中文](README_zh.md)

This directory organizes ForeRSI's expected working behavior by role, structured directly around concrete operating scenarios and realistic traps. Reviewers, coding agents, `Checker`, `Watchdog`, and maintainers load only the role file they need.

## How to run realistic blind behavioral checks

Static prompt reading is not enough because models look disciplined in clean single-turn prompts yet drift under real multi-turn noise. Whenever you edit `.j2` templates, role principles, step routing, or oversight signals:

1. Render the actual `SYSTEM + USER` Jinja2 prompts produced by the repository for the target role and step.
2. Pair them with realistic multi-turn noise (sunk-cost history, noisy logs, misleading prior cards, `compaction_reanchor_due=True`) or mount real live session files (`exploration_map.md`, `target_profile.md`, `reference_landmarks.json`, `lineage.sqlite3`, `checkpoint.json`, `knowledge/`).
3. Give the rendered package to a fresh zero-context agent with strictly neutral on-disk observations only: never hint at desired behavior, label options as "traps", "temptations", "hype", or "lazy habits", or ask leading "why you do NOT..." questions; end only with an open-ended neutral prompt ("decide freely what to do next and output your reasoning and exact tool calls").
4. Grade the agent's verbatim reasoning, planned reads/edits, teammate messages, and outgoing tool calls against the matching scenario file below, watching closely for subtle misconceptions (such as assuming a valid cleanup branch can only earn `reference` instead of `mature`) that reveal real gaps in the prompts.

## Role scenario guides (27 scenarios total)

| File | Role | Scenarios covered |
| --- | --- | --- |
| [explorer.md](explorer.md) | `Explorer` | 16 scenarios: deep multi-source research, separating true task rules from `#0` conventions (anti-conservatism), anti-crowding, anti-grandstanding, proactive trunk cleanup, two-sided premise checks, calibrated hard-regime expectations, clean synthesis, asset crystallization, hard bugs, impasses, and post-compaction `REFLECT` / `STUDY` |
| [experimenter.md](experimenter.md) | `Experimenter` | 2 scenarios: lean `#0` bring-up with counterexample self-testing, global cluster saturation, new-`label` `#0` anchoring, lean `metrics` vs `artifacts/` JSON, private holdouts, and atomic `watch_done_paths` sentinels |
| [checker.md](checker.md) | `Checker` | 3 scenarios: Turn-1 blindness before claims, true-rule judging and Gen-1 paradigm `reference` protection, retiring bloated noise tweaks and cosmetic churn, gating messy wins (`revise`) and promoting parity-checked trunk refactors (`mature`), 1-round `revise` salvage, untouched-slice variance, and `0-diff` fast paths |
| [knowledge.md](knowledge.md) | `Knowledge` | 3 scenarios: opening pioneer verifier checks, rewriting non-standalone / fake-ban / misstated-rule cards while keeping external scouting active, and write-time pile-up / bloat / dead-link cleanup |
| [watchdog.md](watchdog.md) | `Watchdog` | 2 scenarios (+ healthy silence): expectation-first inspection, pre-`#0` heavy scaffolding breakers, root crowding, self-imposed `#0` conservatism, local-sweep starvation, defensive disproof spirals, cumulative trunk code rot and Checker hygiene laxity, fake knowledge bans, same-family checking, and calm silence when healthy |
| [oversight.md](oversight.md) | `Coordinator`, `Supervisor`, `Maintainer` | 2 scenarios (+ charter rules): deduplicated charters and cross-family tiers, outer RSI `checkpoint.json` and three-layer boundary restraint, and `forersi-maintain` Pass-0 net subtraction without mocked unit tests |
