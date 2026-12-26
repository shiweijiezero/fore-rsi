<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `task-default`

`TaskDefaultWorkflow` (`--workflow task-default`) is ForeRSI's general-purpose Task-layer workflow for software engineering, tabular modeling, algorithm competitions, systems optimization, and open-ended research. It coordinates parallel `Explorer` branches in isolated Git checkouts, schedules shared evaluation units (`experiment_resources.units` covering GPUs/NPUs, CPU clusters, benchmark servers, simulators, or hardware rigs) through `Experimenter`, verifies promotions blindly in fresh `Checker` contexts, and breaks drifted turns early with an anomaly-driven `Watchdog`.

Choose `--workflow task-default` when you want a direct single-layer task run without an outer `rsi-default` supervisor, or omit `--workflow` to let `rsi-default` manage `task-default` automatically as its inner workflow.

## Launch and customization

Launch a direct single-layer task run:

```bash
forersi --session house-prices \
  --workflow task-default \
  --task house-prices-cpu
```

Verify contracts and rendered prompts before running:

```bash
forersi check --workflow task-default --task house-prices-cpu
```

To adapt the exploration loop for a specific domain without rebuilding worker pools from scratch, subclass `TaskDefaultWorkflow` in your own Python package to layer `prompts_dirs` (`{% extends "task-default/..." %}`), `knowledge` (or package-local `knowledge_dirs`), `extra_prompt_context()`, `extra_role_tools()`, or submission validation hooks. You can also mount extra packages from `local/knowledge/` or `knowledge/` via `--knowledge` or `Coordinator` `submit_task`, and shard `<pkg>` or `<pkg>/<category>` slices per `Explorer` seat via `AgentAllocation.knowledge`. See [Custom Workflows](../../../../../docs/workflows.md) for the complete SDK tutorial.

## Inputs and outputs

- Inputs: A `--task` file or Coordinator chat goal defining evaluation commands, fixed constraints, stop conditions, budgets, and team role counts, plus optional read-only `--reference` sessions for adopting a verified frontier node as `#0`, branching child explorations from prior snapshots, or importing reusable `shared/` probes and 9-section `knowledge/` cards.
- Workspaces and exploration store: Isolated candidate Git checkouts under `workspaces/<id>-<slug>/`, per-node records and `artifacts/` under `explorations/<id>-<slug>/`, `explorations/lineage.sqlite3`, and `explorations/frontier_brief.md`.
- Shared team artifacts: `shared/operator_intent.md`, `shared/target_profile.md`, `shared/reference_landmarks.json`, `shared/experiment_runbook.md`, optional `shared/on_mature_promoted.py` post-promotion deliverable hook, and reusable `shared/` capability probes parameterized by workspace.
- Deliverables and reports: Mounted `knowledge/general/` snapshots under `runtime/knowledge/` paired with session-curated 9-section `knowledge/` articles authored in place by `sidecar-knowledge-live` (`knowledge-1`) and blind-verified by `sidecar-checker`, post-check global deliverables published by `on_mature_promoted`, `report.md`, and SVG/PNG progress charts in `report_assets/`.

## Operating boundaries

- Cold-start overlap, 0-token affinity waves, and fast-screen pass-through: On multi-slot cold starts without `--reference`, `Explorer` overlaps primary literature and repository study with unmodified `#0` checkout bring-up while `Experimenter` prepares `shared/experiment_runbook.md` and measures `#0`. Once `Experimenter` registers a `DeterministicEvalContract`, ForeRSI seals `shared/` scripts and reference truth files with OS read-only bits and SHA-256 digests. The runtime pre-checks queued candidate batches off-lease in under a tenth of a second and bounces broken syntax or builds immediately. Co-leased waves reorder automatically so resident `hot_reload` and `warm_reuse` candidates run ahead of topology-clustered `cold_start` launches, advancing hardware zero-gap while settling each finished node's `experiment_report.json` asynchronously. `Experimenter` rests at zero idle tokens until an infrastructure fault, teammate request, or frontier funnel shift arises. On tasks without an exclusive resident service where fast screens run in 60 seconds or less and free units are available, `Explorer` executes `evaluation_mode="screen"` in-process and receives `ExperimentReport` deltas in the same call. Winning candidates still complete full evaluation and cross-family `Checker` blind review before reaching `mature`.
- Read-only immutability: Baseline `#0`, published `mature` checkouts, imported `--reference` sessions, and `shared_cache` assets stay unmodified in place; follow-up edits branch a new child node via `parent_exploration_ids`.
- Stepping stones, diverse anchors, and pause-safe leases: Pre-run Explorer duration predictions remain separate from live lease estimates calibrated per `(evaluation_mode, execution_mode)` from historical `startup_load_seconds` and `active_eval_seconds` medians. Candidate `expected_value` and duration predictions reconcile against measured outcomes in `CONCLUDE_EXPLORATION`, `Checker` blind review, and `Watchdog` longitudinal seat trajectories without adding per-node workflow steps. Orthogonal sub-module wins on older parents, verified `fix bug` repairs, reusable evaluation tooling, behavior-preserving subtractive decoupling, and clean higher-ceiling solver foundations promote to `mature` with empty `adopted_conditions`, remaining visible alongside reconstructible retired nodes in `starting_anchors` and `explorations/frontier_brief.md` until absorbed into the leading trunk. Context-watermark rotations preserve shift dialogue, cross-generation lineage decisions, and seat registers under `runtime/`, while pauses keep healthy background benchmark PIDs intact until explicit termination or invalidation.
- Live hot-switch support: When managed by `rsi-default` or updated via `<session>/runtime/.workflow-switch`, `TaskDefaultWorkflow` swaps delegated hooks, `prompts/`, `knowledge/`, and quotas live with under-1 ms fault rollback while pinning in-flight nodes to their starting workflow.
