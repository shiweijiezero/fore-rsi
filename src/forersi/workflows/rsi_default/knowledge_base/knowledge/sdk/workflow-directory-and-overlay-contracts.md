<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# ForeRSI Self-Contained Workflow Directory and Live Overlay Contracts

Every candidate workflow produced under `<session>/workspaces/<id>-<name>/` is a standard self-contained ForeRSI workflow directory runnable directly via `forersi --workflow <dir>` and loadable in an isolated synthetic Python package namespace via `load_workflow_class_from_directory`.

## Motivation

When authoring or evolving a domain workflow directory, breaking `BaseWorkflow` / `DefaultWorkflow` extension contracts or Jinja2 `{% extends %}` / `knowledge_base/` layouts breaks standalone `--workflow <dir>` loading, disables zero-downtime `.workflow-switch` live overlays, or causes runtime `StrictUndefined` template errors mid-session.

## Principles and Analysis

`load_workflow_class_from_directory(<dir>)` imports `<dir>/workflow.py` inside a synthetic package (loading `<dir>/__init__.py` first so relative imports work cleanly) and prepends `<dir>/prompts` to `prompts_dirs` and `<dir>/knowledge_base` to `knowledge_base_dirs`.

Prompts render with Jinja2 `StrictUndefined` and a `PrefixLoader` exposing built-in prefixes `default/...`, `inference/...`, and `rsi-default/...`. Overriding single Jinja2 blocks via `{% extends "default/explorer/system.j2" %}` specializes behavior without duplicating base prompt text.

For zero-downtime `hot_switch` (`.workflow-switch` -> `DefaultWorkflow.mount_workflow_overlay`), the candidate class must subclass `DefaultWorkflow` (or `InferenceWorkflow`), keep `agent_roles` unchanged, and delegate hooks supported by `WorkflowOverlay` (`workflow_name`, `prompts_dirs`, `knowledge_base_dirs`, `explorer_quota_cap`, `extra_prompt_context`, `effective_team_roles`, `effective_watchdog_interval_seconds`, `extra_role_tools`, `validate_direction_submission`, `validate_exploration_submission`, `validate_experiment_report`, `validate_conclusion_submission`). Structural changes outside `DefaultWorkflow` hooks (such as custom `agent_roles` or custom `run_workflow`) take effect cleanly via `forersi stop` + `forersi resume --detach --workflow <dir>` or a new `forersi run --detach --workflow <dir>` session.

## Method

1. Keep `<dir>/workflow.py` cohesive and place reusable helpers in sibling `.py` modules imported via relative imports.
2. Override only needed Jinja2 blocks under `<dir>/prompts/<role>/<step>.j2` via `{% extends ... %}` and organize domain entries under `<dir>/knowledge_base/` with valid `index.md` links.
3. Verify edits directly in Bash by importing the directory (`load_workflow_class_from_directory`), rendering prompts, or running `ruff` / `ty` / targeted reproduction tests before deploying to the inner session.

## Results and Boundaries

Candidates within `DefaultWorkflow` overlay hooks hot-switch in place without interrupting in-flight experiments and roll back automatically on unhandled hook or template faults; candidates altering `run_workflow` or `agent_roles` deploy cleanly via `resume --workflow` or a fresh session.

## References

- `forersi.load_workflow_class_from_directory` (`src/forersi/workflow_runtimes/loader.py`)
- `forersi.workflows.default.workflow.DefaultWorkflow` (`src/forersi/workflows/default/workflow.py`)
