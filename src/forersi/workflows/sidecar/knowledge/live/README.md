<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-knowledge-live`

`sidecar-knowledge-live` curates `<session>/knowledge/` incrementally during an active task, workflow-evolution, or infrastructure-maintenance session, and can also watch a read-only `--reference` session standalone.

## How it runs

When `constraints.knowledge_curation_interval` is positive (default 3 settled empirical nodes) and `Knowledge` or donor quota is active, the host workflow initializes `subworkflows/sidecar-knowledge-live/` at zero tokens as soon as the task is published. `knowledge-1` appears as sleeping in the left sidebar without starting any LLM CLI process until a batch is due. Setting `knowledge_curation_interval` to 0 stops automatic batch curation and reclaims any unused subworkflow directory while keeping manual flushes available as long as `Knowledge` or donor quota remains active; explicitly setting `Knowledge` role quota to 0 disables both automatic curation and manual flushes and reclaims any unused subworkflow directory. A single background coroutine compares newly settled non-imported `ExplorationPool` empirical node IDs against `processed_node_ids` in `checkpoint.json`. Explicit flushes from `Coordinator` or `Watchdog` wake curation immediately, and healthy session completions run a bounded tail flush while skipping immediately if the parent exits on budget, quota, or operator stop.

On each batch, `knowledge-1` inspects trajectories across all roles alongside workspace diffs and raw `artifacts/`. It edits pure-cognitive nine-section `<category>/<slug>.md` cards in place inside the target directory, storing source coordinates in `code_refs.md` and optional probes under 15 seconds in the sibling companion folder without OS symlinks. Attached runs write to the host `<parent_session>/knowledge/` directory, whereas standalone runs write to their own session knowledge folder or an explicit `output_dir` package so `--reference` directories stay read-only. Every turn rebuilds `index.md`, validates sections and relative links in under 3 ms, and passes the diff through `sidecar-checker` with sub-millisecond memory rollback on rejection.

## Standalone launch

```bash
forersi run --workflow sidecar-knowledge-live \
  --reference my-task-run \
  --task "Curate verified empirical breakthroughs and failure boundaries from my-task-run"
```
