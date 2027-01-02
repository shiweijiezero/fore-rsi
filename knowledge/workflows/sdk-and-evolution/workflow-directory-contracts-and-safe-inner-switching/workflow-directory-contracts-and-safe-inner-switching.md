<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Workflow Directory Contracts and Safe Inner Workflow Switching

TL;DR: Packaging every custom or evolved workflow as a self-contained immutable directory (`workflow.py`, `prompts/`, optional `knowledge/`, and `README.md`) lets `RsiDefaultWorkflow` validate syntax and Jinja2 templates upfront, switch an inner Task-layer session cleanly at step boundaries without killing background experiments, and roll back automatically to the previous working version on fault.

## Background and Motivation

Mutating workflow Python code or prompt templates in place inside a running session creates torn execution state: active agents read half-edited Jinja2 templates, crashes leave no clean recovery target, and post-hoc audits cannot attribute performance deltas to a specific workflow revision. Conversely, restarting an inner session from scratch throws away running background experiments and forces teams to redo exploration from the baseline.

ForeRSI resolves this tension by treating every workflow version as an immutable directory. Built-in workflows declare their identity in `workflow.py`, custom packages subclass `TaskDefaultWorkflow` or `BaseWorkflow`, and Layer-2 `RsiDefaultWorkflow` evolves derived directories under `workspaces/<id>/` while managing transitions through explicit atomic records.

## Principles and Analysis

Four invariants govern workflow discovery, loading, and safe live evolution.

1. Zero-import static manifest discovery: `discover_builtin_workflows()` resolves built-in `workflow_name`, target class, package directory, and checkpoint loaders from the static `_BUILTIN_WORKFLOW_SPECS` table (verified against `src/forersi/workflows/**/workflow.py` by `verify_all_builtin_workflows()`) without importing heavy runtime dependencies [1].
2. Self-contained immutable versions: Each candidate workflow directory holds its own `workflow.py`, local `prompts/` override chain, optional `knowledge/` slices, and `README.md` [1]. Inheriting from `TaskDefaultWorkflow` prepends `WORKFLOW_DIR / "prompts"` ahead of parent prompt directories so small edits override only the changed templates while preserving parent templates untouched.
3. Cooperative step-boundary switching: `switch_inner_workflow` never mutates a live directory or kills active evaluation subprocesses [2]. It pauses the inner session cleanly at a step boundary, writes `<inner>/runtime/active_workflow.json` with `previous_workflow_dir` and `switched_at_elapsed_seconds`, appends an audit entry to `<inner>/runtime/workflow_archive/history.jsonl`, and resumes the inner host under the new immutable directory [1, 2].
4. Single-owner outer adoption and automatic rollback: `<inner>/runtime/parent_outer_session.json` is the single source of truth for outer session ownership, preventing a live outer session from being hijacked while letting a fresh supervisor adopt a stopped inner session [2]. If a newly switched workflow fails startup or hits a template fault, the host restores `previous_workflow_dir` (or clean baseline `v0`) automatically.

## Method and Implementation

A minimal custom or evolved workflow package subclasses `TaskDefaultWorkflow` and layers its own prompts and knowledge directories ahead of the built-in defaults:

```python
from pathlib import Path
from typing import ClassVar

from forersi.workflows.task.default.workflow import TaskDefaultWorkflow

WORKFLOW_DIR = Path(__file__).resolve().parent


class DomainTaskWorkflow(TaskDefaultWorkflow):
    workflow_name = "task-domain"
    knowledge: ClassVar[tuple[str | Path, ...]] = ("general", "domain-kb")
    prompts_dirs: ClassVar[tuple[Path, ...]] = (
        WORKFLOW_DIR / "prompts",
        *TaskDefaultWorkflow.prompts_dirs,
    )
    knowledge_dirs: ClassVar[tuple[Path, ...]] = (
        WORKFLOW_DIR / "knowledge",
        *TaskDefaultWorkflow.knowledge_dirs,
    )
```

Before activating any candidate directory, `validate_candidate_workflow_directory()` checks Python syntax, imports the workflow subclass via an isolated dynamic module prefix (`forersi_workflow_pkg_*`), verifies that the class is a legal Task-layer workflow rather than `rsi-default` or a sidecar, and runs `verify_workflow_templates()` plus `check_workflow_hygiene()` [1, 2, 3].

During Layer-2 supervision, `allocate_workflow_candidate()` snapshots baseline `v0` (or copies an existing settled parent workflow directory) into an isolated `workspaces/<id>/` directory [2]. Before calling `switch_inner_workflow`, the supervisor records the target mechanism, expected observable delta, and falsification signal. Post-switch attribution compares node start timestamps in `lineage.sqlite3` against `switched_at_elapsed_seconds` in `active_workflow.json` so work launched under `v0` is never credited to `vN`.

A minimal runnable-contract custom workflow directory scaffold is bundled in [examples/minimal_workflow/workflow.py](./examples/minimal_workflow/workflow.py) paired with its Jinja2 prompt override [examples/minimal_workflow/prompts/explorer/system.j2](./examples/minimal_workflow/prompts/explorer/system.j2).

## Applicability and Boundaries

Apply immutable directory switching when evolving Task-layer prompts, role quotas, validation hooks, or domain knowledge defaults during an active `rsi-default` run.

Keep three operational boundaries in mind:

- Non-recursive inner targets: `rsi-default` accepts only Layer-1 Task workflows as inner targets; passing `rsi-default` or any `sidecar-*` workflow is rejected at submission and load time.
- Clean relaunch vs live switch: When a candidate changes checkpoint schemas, SQLite table layouts, or core runtime modules outside the workflow directory, live switching is insufficient; log platform defects in `upstream_issues.md` and apply infrastructure changes cleanly in a separate Git worktree.
- Archive retention: `loader.py` retains the most recent five archived workflow transitions under `<inner>/runtime/workflow_archive/` while preserving the full transition log in `history.jsonl`.

## Pitfalls and Troubleshooting

### Crediting Pre-Switch Baseline Work to a New Workflow Version

Nodes that were already executing when `switch_inner_workflow` fired may finish and settle after the switch timestamp. Always compare each node's creation and start timestamps in `explorations/lineage.sqlite3` against `switched_at_elapsed_seconds` in `<inner>/runtime/active_workflow.json` before evaluating whether `vN` changed team behavior.

### Repeating a Previously Rolled-Back Pattern

When an automatic rollback occurs, the host records the failure reason in `<inner>/runtime/active_workflow.json` and `<inner>/runtime/workflow_archive/history.jsonl`. Inspect both files before allocating a new candidate so subsequent revisions fix the underlying import or template error instead of looping on the same fault.

### Combining `inner_roles` With `inner_task_file`

Passing both `inner_roles` and `inner_task_file` to `RsiDefaultWorkflow`'s `submit_task` fails validation because `inner_roles` synthesizes `<inner>/runtime/task/revision_1.json` directly while `inner_task_file` delegates task creation to the inner file. Supply one or the other.

## Related Work

- Pair safe workflow switching with exploration lineage, blind verification, and Watchdog circuit breakers in [exploration-lineage-blind-verification-and-watchdog-governance](../../lineage-and-oversight/exploration-lineage-blind-verification-and-watchdog-governance.md).
- Pair workflow packaging with disk-first coordination, knowledge mounting, and long-run context rotation in [stigmergy-coordination-knowledge-curation-and-context-rotation](../../collaboration-and-hygiene/stigmergy-coordination-knowledge-curation-and-context-rotation.md).

## References

- [1] ForeRSI Workflow Loader and Dynamic Package Isolation (`src/forersi/workflow_runtimes/loader.py`: `discover_builtin_workflows`, `load_workflow_class_from_directory`, `read_active_workflow_state`, `append_workflow_transition_history`).
- [2] ForeRSI Layer-2 RSI Workflow and Inner Switching Tools (`src/forersi/workflows/rsi/default/workflow.py`, `src/forersi/workflows/rsi/default/tools.py`: `RsiDefaultWorkflow`, `allocate_workflow_candidate`, `switch_inner_workflow`, `validate_candidate_workflow_directory`).
- [3] ForeRSI Static Workflow Contract Verification (`src/forersi/workflow_runtimes/workflow_check/static_contracts.py`: `verify_workflow_contracts`, `verify_workflow_templates`, `extract_and_lint_mcp_schemas`).
