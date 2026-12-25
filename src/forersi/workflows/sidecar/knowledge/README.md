<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar/knowledge`: Three-Mode Knowledge Sidecars

`src/forersi/workflows/sidecar/knowledge/` hosts ForeRSI's single-owner knowledge workflows under one unified `Knowledge` (`knowledge-1`, workgroup `knowledge`) role and pure 9-section Markdown format (zero YAML frontmatter, optional `<category>/<slug>/` companion code directories for full multi-module sources, kernels, and `< 15 s` probes, `< 1 ms` auto-rebuilt `index.md`, `< 3 ms` 9-section & relative-link validation, `< 0.5 ms` in-memory snapshot diffing, and single-owner `sidecar-checker` blind verification with `< 1 ms` lossless rollback):

- [`live/`](live/README.md) (`sidecar-knowledge-live`): attached automatically inside task and maintenance sessions (governed by `constraints.knowledge_curation_interval`, default `3`, `0` off) or run standalone against `--reference <session>`, curating `<session>/knowledge/` from `0..N` trajectories across all roles and revising or deleting disproved cards in place.
- [`distill/`](distill/README.md) (`sidecar-knowledge-distill`): one-shot post-session distillation merging generalizable empirical mechanisms and verified failure boundaries from `--reference` sessions into a target 5-tier knowledge package (`local/knowledge/<pkg>/`, `knowledge/<pkg>/`, `~/.config/forersi/knowledge/<pkg>/`, explicit path, or `<session>/knowledge/`).
- [`survey/`](survey/README.md) (`sidecar-knowledge-survey`): one-shot two-stage deep external survey (`SURVEY_AND_SCREEN` -> `AUTHOR_KNOWLEDGE`) combining cloned open-source implementations, unpacked full-text papers, and failure-boundary Issues/PRs in `cache/{repos,literature}/` with weak-baseline audits and `< 15 s` local verification probes.
