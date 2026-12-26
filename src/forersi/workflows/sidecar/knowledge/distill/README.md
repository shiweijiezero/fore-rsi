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

- Deep primary-source synthesis: Mounts `general/research-and-learning` meta-knowledge plus any domain packages snapshotted on `--reference` sessions, inspecting full-lifecycle trajectories across `Explorer`, `Experimenter`, `Checker`, and `Watchdog` alongside complete owning workspace modules, official specifications, cached papers or repositories, and raw `artifacts/` rather than summarizing `record.md` prose.
- Write-time belief revision and package updates: Edits the target knowledge directory specified via `submit_task(output_dir=...)` (including evolving meta-knowledge packages when targeted), factors findings by invariant coupling, narrows or deletes cards disproved by empirical data while updating dependent links, runs local verification probes under 15 seconds, and passes the diff through `sidecar-checker`.
