<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-knowledge-survey`

`sidecar-knowledge-survey` runs a one-shot two-stage deep survey to synthesize multi-source external research into a verified 9-section knowledge package and exit `COMPLETED`.

## Launch

```bash
forersi run --workflow sidecar-knowledge-survey \
  --task "Survey speculative decoding and paged KV-cache kernels into local/knowledge/inference"
```

In structured YAML or JSON task files, set explicit `output_dir: local/knowledge/inference` so target package resolution stays deterministic without free-text path parsing.

## Two-stage pipeline

1. `SURVEY_AND_SCREEN` pulls shallow-cloned open-source repositories under `cache/repos/`, full-text papers or manuals under `cache/literature/`, and failure-boundary Issues or PRs, screening weak-baseline inflation and planning local verification probes under 15 seconds.
2. `AUTHOR_KNOWLEDGE` runs local verification probes when executable, writes or revises pure-cognitive 9-section `<category>/<slug>.md` cards plus `<category>/<slug>/code_refs.md` coordinates and on-demand probes in place inside the target 5-tier knowledge directory (revising or removing disproved cards and enforcing public vs private path hygiene), validates sections and relative links, and passes the turn diff through `sidecar-checker`.
