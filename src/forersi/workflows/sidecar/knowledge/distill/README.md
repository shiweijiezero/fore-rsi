<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-knowledge-distill`

`sidecar-knowledge-distill` runs a one-shot distillation pass over one or more `--reference` sessions, merging generalizable mechanisms and verified failure boundaries into a target 5-tier knowledge package and exiting `COMPLETED`.

## Launch

```bash
forersi run --workflow sidecar-knowledge-distill \
  --reference my-inference-session \
  --task "Distill reusable KV-cache and kernel mechanisms into local/knowledge/inference"
```

## Responsibilities

- Primary trajectory synthesis: Inspects full-lifecycle trajectories across `Explorer`, `Experimenter`, `Checker`, and `Watchdog` alongside candidate workspace diffs and raw `artifacts/`, stripping single-session hyperparameter constants and chronological node diaries.
- In-place verified package updates: Edits the target knowledge directory specified via `submit_task(output_dir=...)` (`local/knowledge/<pkg>/`, `knowledge/<pkg>/`, user config packages, or `<session>/knowledge/`), keeps `<category>/<slug>.md` purely cognitive with `<category>/<slug>/code_refs.md` coordinates and optional probes (enforcing zero `/Users/...` leaks on public packages and supporting split `local/knowledge/<pkg>/<cat>/<slug>/` private companion overlays), revises or deletes cards disproved by empirical data, validates nine-section structure and relative links in under 3 ms, and passes the diff through `sidecar-checker`.
