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
- In-place verified package updates: Edits the target knowledge package declared via `submit_task(output_dir=...)` across private, public, user-level, or session directories. It keeps `<category>/<slug>.md` purely cognitive while placing `code_refs.md` coordinates and optional 15-second `verify_probe.py` probes in companion folders, blocks machine-local path leaks on public packages, and supports split `local/knowledge/<pkg>/<cat>/<slug>/` private companion overlays. Cards disproved by empirical data are revised or deleted in place, checked in-turn for nine-section structure, relative links, citation-range bounds, zero bytecode residue, and `< 15 s` `verify_probe.py` execution, and verified atomically with any paired local overlay through `sidecar-checker` with sub-millisecond memory rollback on rejection.
