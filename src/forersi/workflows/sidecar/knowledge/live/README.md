<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-knowledge-live`

`sidecar-knowledge-live` curates `<session>/knowledge/` incrementally during an active task or maintenance session (and can also watch a `--reference` session standalone).

## How it runs

When `constraints.knowledge_curation_interval` is positive (default `3` settled empirical nodes; `0` disables automatic wakes), a single background coroutine compares settled `ExplorationPool` empirical node IDs against `processed_node_ids` in `checkpoint.json` (plus explicit flushes from `Coordinator` or `Watchdog` and an automatic tail flush before session closeout).

On each batch, `knowledge-1` inspects `0..N` trajectories across `Explorer`, `Experimenter`, `Checker`, and `Watchdog` alongside workspace diffs and raw `artifacts/`, edits 9-section pure-Markdown cards directly in place inside `<session>/knowledge/` (including revising or removing existing cards disproved by new empirical data), rebuilds `index.md` and validates all 9 sections and relative links in `< 3 ms`, and passes the turn diff through the parent session's single `sidecar-checker` (with `< 1 ms` in-memory snapshot rollback if rework fails).

## Standalone launch

```bash
forersi run --workflow sidecar-knowledge-live \
  --reference my-task-run \
  --task "Curate verified empirical breakthroughs and failure boundaries from my-task-run"
```
