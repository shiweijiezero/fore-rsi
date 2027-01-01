<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-knowledge-distill`

`sidecar-knowledge-distill` refines findings from one or more `--reference` sessions into clean, self-contained cards in a target knowledge package, verifies the whole batch through an independent zero-context `Checker`, and exits `COMPLETED`.

## Quick start

Distill findings from a completed session into a local package:

```bash
forersi run --workflow sidecar-knowledge-distill \
  --reference my-inference-session \
  --task path/to/distill-task.md
```

Omit `--task` to specify the target package and distillation scope in Coordinator chat.

## How it works

- Primary evidence first: Mounts `general/research-and-learning` plus domain packages snapshotted on the reference sessions while keeping your current session's charter primary. `knowledge-1` inspects workspace modules, patches, raw `artifacts/`, transcripts, and `runtime/research/` before reading prior cards or `record.md`.
- Batch authoring and independent blind review: `knowledge-1` authors, merges, splits, or retires cards directly inside the target `knowledge/` directory, then a fresh zero-context `Checker` audits the entire batch in one pass for primary-source fidelity, math/code correctness, and standalone single-topic quality. At most one revision pass is allowed; any card still rejected on final review is rolled back cleanly with `index.md` rebuilt (and summarized only in this session's `report.md`).
- Scoped atomic publishing: Targets the package declared via `submit_task(output_dir=...)`, blocks machine-local path leaks in public packages while supporting `local/knowledge/` companion overlays, rebuilds recursive `index.md` files atomically, and verifies path and relative-link safety.
