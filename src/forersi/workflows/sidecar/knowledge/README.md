<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar/knowledge`: Three-Mode Knowledge Sidecars

`src/forersi/workflows/sidecar/knowledge/` implements ForeRSI's three knowledge workflows around a single `Knowledge` (`knowledge-1`) role and flat nine-section Markdown packages. Across standalone and attached runs, `knowledge-1` mounts built-in `general/research-and-learning` meta-knowledge by default alongside any domain packages snapshotted on the host or `--reference` session, keeping reference inputs isolated from the writable target tree. Before authoring or revising domain cards, `knowledge-1` studies complete owning codebase modules, official framework tutorials, and primary literature or cloned repositories in `SharedCache`, separates bounded Section-5 measurement provenance from host-parameterized invariants and three-tier cross-platform applicability bounds in Sections 2 and 6, executes sub-15-second verification probes, rebuilds `index.md` and `explorations/frontier_brief.md` automatically, and passes every turn diff through `sidecar-checker` with sub-millisecond memory-snapshot rollback:

| Workflow | Guide | Mode and target output |
| --- | --- | --- |
| `sidecar-knowledge-live` | [live/README.md](live/README.md) | Non-blocking background sidecar attached across `task-*`, `rsi-default`, and `forersi-maintain` (or standalone with `--reference`) combining empirical batch curation and write-time belief revision with bounded proactive blind-spot scouting into `<session>/knowledge/` |
| `sidecar-knowledge-distill` | [distill/README.md](distill/README.md) | One-shot post-session distillation merging transferable primary mechanisms and failure boundaries from `--reference` sessions into an explicit `output_dir` package |
| `sidecar-knowledge-survey` | [survey/README.md](survey/README.md) | One-shot two-stage survey (`SURVEY_AND_SCREEN` then `AUTHOR_KNOWLEDGE`) synthesizing official specs, cloned repos, unpacked full-text papers, and 15-second verification probes into a target package |
