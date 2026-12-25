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

- Inspects `0..N` full-lifecycle trajectories across `Explorer`, `Experimenter`, `Checker`, and `Watchdog` alongside candidate workspace diffs and raw `artifacts/`, stripping single-session hyperparameter magic numbers and node timeline logs.
- Edits the target knowledge directory (`local/knowledge/<pkg>/`, `knowledge/<pkg>/`, `~/.config/forersi/knowledge/<pkg>/`, explicit path, or `<session>/knowledge/`) directly in place, revising or deleting outdated cards disproved by empirical data, validating 9-section structure and intra-tree relative links in `< 3 ms`, and passing the diff through `sidecar-checker` before completion.
