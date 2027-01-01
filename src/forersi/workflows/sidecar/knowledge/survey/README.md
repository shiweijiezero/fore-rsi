<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-knowledge-survey`

`sidecar-knowledge-survey` synthesizes external specifications, cloned repositories, and full-text papers into clean, self-contained Markdown cards in a target knowledge package, verifies the whole batch through an independent zero-context `Checker`, and exits `COMPLETED`.

## Quick start

Survey external sources into a local knowledge package:

```bash
forersi run --workflow sidecar-knowledge-survey \
  --task path/to/survey-task.md
```

Omit `--task` to give the survey scope in Coordinator chat. In structured YAML or JSON task files, set `output_dir: local/knowledge/inference` so target package resolution stays deterministic.

## Batch research and blind review

`knowledge-1` mounts `general/research-and-learning` by default and operates in one natural research-and-authoring loop paired with whole-batch independent blind review:

1. Research and batch authoring: `knowledge-1` pulls official tutorials, full-text papers into `runtime/research/literature/`, and cloned repositories plus failure-boundary issues into `runtime/research/repos/` (tracking fetches in `runtime/research/manifest.jsonl`), audits weak-baseline inflation in source code, and authors, merges, splits, or retires self-contained Markdown cards (single-file `<topic>/<slug>.md` or folder-bundle `<topic>/<slug>/<slug>.md`) directly inside the target `knowledge/` directory.
2. Independent batch blind review: A fresh zero-context `Checker` audits the entire batch in one pass for primary-source fidelity, math/code accuracy, and standalone single-topic quality. At most one revision pass is allowed; any card still failing final review is rolled back cleanly and `index.md` is rebuilt atomically (with any drop summary recorded solely in this session's `report.md`).
