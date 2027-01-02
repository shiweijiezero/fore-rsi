<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `task-default`

`TaskDefaultWorkflow` (`--workflow task-default`) is ForeRSI's general-purpose Task-layer workflow for software engineering, tabular modeling, algorithm design, and open-ended research. Use it directly for a single-layer run, or omit `--workflow` so `rsi-default` manages it automatically as an inner workflow.

## Quick start

Launch a direct single-layer task run:

```bash
forersi --session house-prices \
  --workflow task-default \
  --task house-prices-cpu
```

Verify workflow contracts and rendered prompts before running:

```bash
forersi check --workflow task-default --task house-prices-cpu
```

## How the team works

| Role | Responsibility |
| --- | --- |
| `Coordinator` | Entry role that parses goals and constraints into `operator_intent.md`, adjusts team size and budgets live, and relays user directions |
| `Explorer` | Develops candidates in isolated Git checkouts and moves freely across study, reflection, `open_node` branching, coding, and waiting for results |
| `Experimenter` | Owns `runtime/eval/workers/<seat>/`, runs evaluations and ablations with plain scripts, coordinates shared hardware with peers, and reports objective facts |
| `Checker` | Reviews every promotion and retirement request blindly from raw code, logs, and artifacts before writing the official conclusion |
| `Watchdog` | Monitors all seats for stalled, drifted, or invalid work and intervenes early when real defects appear |
| `Knowledge` | Runs asynchronously as `sidecar-knowledge-live` (`knowledge-1`) after `#0` finishes to curate session articles under `knowledge/` |

## Session layout

| Area | Paths and contents |
| --- | --- |
| Task inputs | `--task` file or Coordinator chat goal, plus optional read-only `--reference` sessions |
| Session briefs | `operator_intent.md`, `target_profile.md`, `reference_landmarks.json`, `report.md`, and `report_assets/` at the session root |
| Exploration store | Isolated checkouts in `workspaces/<id>/` (legacy `<id>-<slug>/` compatible), summaries and `artifacts/` in `explorations/<id>/`, `explorations/exploration_map.md`, and `explorations/lineage.sqlite3` |
| Evaluation and holdouts | Per-seat scripts and optional `cleanup.sh` in `runtime/eval/workers/<seat>/`; hidden holdout data stays isolated outside the session under `<output-dir>/.private_eval/<session>/` |
| Knowledge | Mounted package snapshots in `runtime/knowledge/` and session-curated structured Markdown cards (`TL;DR` + sections as needed, text-only or folder bundles) with recursive `index.md` files under `knowledge/` |

## Operating rules

- Baseline bootstrap: When code already exists, `Experimenter` evaluates `#0` while explorers profile bottlenecks in parallel. When the repository starts empty, `Explorer-1` builds a minimal runnable `#0` first before sibling seats fan out.
- Objective evaluation facts: `Experimenter` batches runs, tiers fast screens ahead of full sweeps, and submits `ExperimentResultRecord` facts via `submit_result(...)` without deciding promotion. New evaluation criteria add a fresh label paired with a `#0` baseline run.
- Idle sleep and pause safety: `Experimenter` sleeps at zero token cost when idle and wakes on its own timers during long jobs to catch hangs early. Pausing pauses LLM seats without killing running experiments; only explicit `stop` runs `cleanup.sh` and reaps local process groups.
- Immutability and nonlinear branching: Baseline `#0`, published checkouts, `--reference` sessions, and `SharedCache` stay read-only. Each eligible Explorer opens its `#N` and writable `workspaces/<N>/` directly via `open_node` from `STUDY` or `REFLECT` into `WORK`, pulls or merges code from any settled parent checkout, and updates parent metadata anytime before settlement with `set_parents`.
- Blind settlement and direct feedback: Explorers message `knowledge/knowledge-1` directly when primary evidence disproves a card. Both promotions and retirements pass through blind `Checker` review, which routes the explorer to `STUDY`, `REFLECT`, or `WORK`.
- Context rotation and live hot-switch: `Explorer` rotates cleanly onto a successor seat on `REFLECT` after 3 compactions, while other stateful roles rotate at 4 compactions rebounding to 55% context usage (forced at 5 compactions). Under `rsi-default`, updated prompts, hooks, and quotas swap live while in-flight nodes finish on their starting workflow.

## Customization

Subclass `TaskDefaultWorkflow` in your own Python package to layer domain prompts, knowledge packages, tools, or submission checks without rebuilding worker orchestration:

```python
class DomainTaskWorkflow(TaskDefaultWorkflow):
    workflow_name = "task-domain"
    knowledge = ("general", "domain-kb")
    prompts_dirs = (PACKAGE_DIR / "prompts", *TaskDefaultWorkflow.prompts_dirs)
    knowledge_dirs = (
        PACKAGE_DIR / "knowledge",
        *TaskDefaultWorkflow.knowledge_dirs,
    )
```

Mount extra packages from `knowledge/` or `local/knowledge/` with `--knowledge`, or narrow each explorer to specific topic slices via `AgentAllocation.knowledge`. See [Custom Workflows](../../../../../docs/workflows.md) for the full SDK guide.
