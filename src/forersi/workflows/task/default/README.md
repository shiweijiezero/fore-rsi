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
| `Explorer` | Launches at full `t = 0` concurrency across a 3-step loop (`explore` <-> `reflect` + `blind_check`), opening nodes in-turn (`open_node`), implementing cleanly, leasing shared compute when needed, self-running evaluations, and recording objective facts via `submit_result` |
| `ResourceManager` | Optional event-driven single-step role (`manage_resources` <-> `await_event`, omitted on pure local SWE/UI/research tasks) owning `<1s` hardware probes (`runtime/resources/catalog.json`), shared warm daemons, versioned `runtime/infra/`, `.private_eval/` aggregate wrappers, and contended lease arbitration |
| `Checker` | Reviews every promotion and retirement request blindly from raw `artifacts/` and complete owning modules before writing the official conclusion (`next_step`: `explore` or `reflect`) |
| `Watchdog` | Monitors all seats for stalled, drifted, or invalid work and intervenes early when real defects appear |
| `Knowledge` | Runs asynchronously as `sidecar-knowledge-live` (`knowledge-1`) after `#0` finishes to curate session articles under `knowledge/` |

## Session layout

| Area | Paths and contents |
| --- | --- |
| Task inputs | `--task` file or Coordinator chat goal, plus optional read-only `--reference` sessions |
| Session briefs | `operator_intent.md`, `target_profile.md`, `reference_landmarks.json`, `report.md`, and `report_assets/` at the session root |
| Exploration store | Isolated checkouts in `workspaces/<id>/`, summaries and `artifacts/` in `explorations/<id>/`, `explorations/exploration_map.md`, and `explorations/lineage.sqlite3` |
| Shared resources & infra | Hardware catalog/leases in `runtime/resources/`, versioned shared tools in `runtime/infra/<name>_vN/`, profiling outputs in `runtime/profiling/`; raw private holdouts stay outside `<session>` under `<output-dir>/.private_eval/<session>/` |
| Knowledge | Mounted package snapshots in `runtime/knowledge/` and session-curated structured Markdown cards (`TL;DR` + sections as needed, text-only or folder bundles) with recursive `index.md` files under `knowledge/` |

## Operating rules

- `t = 0` full concurrency & virtual `start`: All authorized Explorer slots launch immediately in parallel alongside `ResourceManager` (when enabled). Slot 0 establishes `#0` while Slots `1..N` launch independent roots off virtual `start` (`parent_exploration_ids=[]`) without duplicating `#0`.
- Zero-LLM-wait resource leases: When `ResourceManager` is active, Explorers acquire shared compute via `request_resource`/`release_resource`. The host `ResourceBroker` runs the `<1s` live probe script at `$0` LLM tokens (physical occupancy overrides internal leases, respecting external labmates), grants free units immediately with a `FORERSI_RESOURCE_LEASE` cookie, blocks contended `wait=True` requests at `$0` while waking `ResourceManager`, and reaps ONLY verified self-owned UID + cookie processes on release/exit.
- Self-run objective reporting: Explorers call `submit_result` in-turn (`diagnostic` and `canonical`), strictly aligned to `#0` / `target_metrics` names, conditions, directions, and order. The host stamps `git write-tree` on every `submit_result` and checks exact fingerprint parity at `submit_for_check`.
- Blind settlement and direct feedback: Explorers message `knowledge/knowledge-1` directly when primary evidence disproves a card. Promotions and retirements settle through blind `Checker` review, which routes the explorer to `explore` or `reflect`.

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
