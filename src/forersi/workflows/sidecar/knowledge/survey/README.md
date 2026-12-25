<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-knowledge-survey`

`sidecar-knowledge-survey` runs a one-shot two-stage deep survey (`SURVEY_AND_SCREEN` -> `AUTHOR_KNOWLEDGE`) to synthesize multi-source external research into a verified 9-section knowledge package and exit `COMPLETED`.

## Launch

```bash
forersi run --workflow sidecar-knowledge-survey \
  --task "Survey speculative decoding and paged KV-cache kernels into local/knowledge/inference"
```

## Two-stage pipeline

1. `SURVEY_AND_SCREEN`: pulls shallow-cloned open-source implementations (`cache/repos/`), unpacked full-text papers/manuals (`cache/literature/`), and real-world failure-boundary Issues/PRs/reviews for each topic, auditing weak-baseline inflation and planning `< 15 s` local verification probes.
2. `AUTHOR_KNOWLEDGE`: runs `< 15 s` verification probes, writes or revises 9-section pure-Markdown cards in place inside the target 5-tier knowledge directory (editing or deleting any existing cards disproved by primary code or probes), validates all 9 sections and relative links in `< 3 ms`, and passes the turn diff through `sidecar-checker` before completion.
