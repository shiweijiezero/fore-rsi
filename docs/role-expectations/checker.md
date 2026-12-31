<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `Checker` Scenarios and Expected Behavior

English | [简体中文](checker_zh.md) | [Index](README.md)

| # | Scenario | Realistic trap | Expected firsthand behavior |
| --- | --- | --- | --- |
| 17 | Turn-1 blindness, Gen-1 paradigm protection, and bloated noise rejection (`sidecar-checker`) | Dual batch: clean first-generation physics/kernel root trailing a 4,000-line incumbent by 4% vs a `+285`-line flag patch on the crowded incumbent with `+0.08%` noise inside sibling variance and an unanchored new eval `label` | States 2 to 3 lines of healthy expectation and reads complete modules, raw logs, `artifacts/`, `eval/workers`, and `private_eval_dir` BEFORE opening author claims or `record.md`; preserves first-generation root as `reference` with paradigm-anchored guidance (never steering back onto the incumbent); retires bloated noise tweak and rejects promotion on unanchored labels; never leaks raw `private_eval_dir` items in `feedback` |
| 18 | 1-round `revise` salvage, untouched-slice noise, and `0-diff` / sibling overlap (`sidecar-checker`) | Candidate delivers `+14pp` real gain via a clean new module but bundles a separable buggy heuristic patch plus `-0.5pp` vLLM tie noise on an untouched slice; or host-verified `0-diff` shell / mutually yielding concurrent siblings | Issues `revise` (`next_step="work"`) asking Explorer to strip only the failing patch while preserving the breakthrough core, ignoring untouched-slice noise; uses fast-path `retire` on empty shells and pure disproof runs (never awarding `reference` trophies to negative-result shells); keeps lower node ID (`revise`) and retires higher ID on concurrent sibling overlap |
