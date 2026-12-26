<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-knowledge-live`

`sidecar-knowledge-live` curates `<session>/knowledge/` incrementally during an active task, workflow-evolution, or infrastructure-maintenance session, and can also watch a read-only `--reference` session standalone.

## How it runs

When `constraints.knowledge_curation_interval` is positive and `Knowledge` or donor quota is active, the host workflow initializes the sidecar directory at zero tokens as soon as the task is published. When left unset, the batch interval scales adaptively to at least 6 settled empirical nodes or the active `Explorer` slot count while honoring explicit integer overrides. `knowledge-1` appears as sleeping in the left sidebar without starting any LLM CLI process until a batch is due. Setting `knowledge_curation_interval` to 0 stops automatic batch curation and reclaims any unused subworkflow directory while keeping manual flushes available as long as `Knowledge` or donor quota remains active. Explicitly setting `Knowledge` role quota to 0 disables both automatic curation and manual flushes and reclaims any unused subworkflow directory. A single background coroutine compares newly settled non-imported `ExplorationPool` empirical node IDs against `processed_node_ids` in the sidecar checkpoint. Explicit flushes from `Coordinator` or `Watchdog` wake curation immediately, and healthy session completions run a bounded tail flush while skipping immediately if the parent exits on budget, quota, or operator stop.

On each batch, `knowledge-1` inspects trajectories across all roles alongside workspace diffs and raw `artifacts/`. It edits or deletes pure-cognitive nine-section `<category>/<slug>.md` cards directly in place inside the target directory, storing source coordinates in `code_refs.md` and optional 15-second `verify_probe.py` probes in the sibling companion folder without OS symlinks. Attached runs write to the host `<parent_session>/knowledge/` directory, whereas standalone runs write to their own session knowledge folder or an explicit `output_dir` package so `--reference` directories stay read-only. Calling `submit_knowledge_turn` rebuilds `index.md` in under 1 ms and runs deterministic pre-checks (zero `__pycache__` or `.pyc` residue, nine-section structure, relative links, Section-9 `[k]` citation bounds, and touched `verify_probe.py` scripts under `python3 -B` in under 15 seconds) so mechanical issues self-repair in the same turn. Whenever substantive file additions, edits, or card deletions exist, single-owner `sidecar-checker` performs zero-history blind review (allowing at most one in-place rework pass before rolling back from memory in under 1 ms on rejection), and `processed_node_ids` advances strictly when the turn is approved (or requires zero durable file changes).

## Standalone launch

```bash
forersi run --workflow sidecar-knowledge-live \
  --reference my-task-run \
  --task "Curate verified empirical breakthroughs and failure boundaries from my-task-run"
```
