<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar/knowledge`: Three-Mode Knowledge Sidecars

ForeRSI's three knowledge workflows share one `Knowledge` (`knowledge-1`) role and flat nine-section Markdown packages without YAML frontmatter or OS symlinks. Each card keeps `<category>/<slug>.md` purely cognitive while placing `code_refs.md` coordinates and optional 15-second probes or kernels in its companion folder, with zero-fork private companion overlays supported under `local/knowledge/`. Every turn rebuilds `index.md`, checks links and public path hygiene in under 3 ms, and passes the combined diff through `sidecar-checker` with sub-millisecond memory rollback:

| Workflow | Guide | Mode and target output |
| --- | --- | --- |
| `sidecar-knowledge-live` | [live/README.md](live/README.md) | Attached across `task-*`, `rsi-default`, and `forersi-maintain` (default batch interval 3 settled nodes; 0 disables automatic wakes) to curate `<session>/knowledge/`, or run standalone against a read-only `--reference` session |
| `sidecar-knowledge-distill` | [distill/README.md](distill/README.md) | One-shot post-session distillation merging transferable mechanisms and failure boundaries from `--reference` sessions into an explicit `output_dir` package |
| `sidecar-knowledge-survey` | [survey/README.md](survey/README.md) | One-shot two-stage survey (`SURVEY_AND_SCREEN` then `AUTHOR_KNOWLEDGE`) synthesizing cloned repos, unpacked full-text papers, and 15-second verification probes into a target package |
