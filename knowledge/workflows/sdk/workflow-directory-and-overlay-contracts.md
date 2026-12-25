<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Structure Candidate Workflows as Self-Contained Packages Compatible with Standalone Launch and Live Overlays

Every candidate workflow directory packages `workflow.py`, optional sibling Python modules, prompt templates, and local knowledge cards so the same directory runs standalone via `forersi --workflow <dir>` and hot-mounts live onto an active inner session via `runtime/.workflow-switch`. Keeping policy overrides inside delegated `TaskDefaultWorkflow` hooks and inheriting prompt templates with minimal `{% block %}` overrides prevents mid-run Jinja2 `StrictUndefined` faults while preserving sub-millisecond automatic fault rollback.

## Motivation

Evolving a workflow package at the Workflow layer (`rsi-default`) fails in two recurring ways when package boundaries blur. Copying entire built-in `.j2` prompt files into a candidate directory causes variable drift against runtime prompt contexts, triggering `StrictUndefined` rendering exceptions mid-session or breaking standalone `forersi --workflow <dir>` launches when ad-hoc helper scripts sit outside the package directory. Conversely, mutating `BaseWorkflow` private attributes or rewriting `agent_roles` inside a candidate intended for live `.workflow-switch` deployment causes hot-mounting to reject the overlay or ignore un-delegated methods, wasting scarce inner-session evaluation windows.

## Applicability

Apply this package contract whenever authoring, evolving, or reviewing a custom workflow directory (`--workflow <dir>`), an `rsi-default` outer-loop candidate under `<outer-session>/workspaces/<id>-<name>/`, or a domain overlay extending `TaskDefaultWorkflow` or `TaskInferenceWorkflow`. If a structural change must alter `agent_roles` topology, add a brand-new `Workgroup`, or replace `run_workflow` control flow, pair this package layout with a clean `stop` + `resume --workflow <dir>` or fresh inner launch as detailed in [Match Workflow Deployment to Change Depth Across Hot-Switch, Resume, and Clean Relaunch](../lifecycle/live-overlay-resume-and-clean-relaunch-boundaries.md).

## Principles and Analysis

`load_workflow_class_from_directory(<dir>)` imports `<dir>/workflow.py` inside an isolated synthetic package namespace (`forersi_workflow_pkg_<slug>_<seq>`, executing `<dir>/__init__.py` first so intra-package relative imports resolve deterministically). During initialization, the loader prepends `<dir>/prompts` to `prompts_dirs` and `<dir>/knowledge` to `knowledge_dirs`, giving package-local templates and 9-section knowledge cards priority ahead of snapshotted `BaseWorkflow.knowledge` domain packages.

Prompt rendering runs under Jinja2 `StrictUndefined` backed by a `PrefixLoader` that exposes built-in template namespaces for every task, workflow, maintenance, and sidecar package (`task-default/...`, `rsi-default/...`, `sidecar-checker/...`, and peers). Inheriting via `{% extends "task-default/explorer/select_direction.j2" %}` and overriding only targeted `{% block ... %}` hooks preserves prompt-cache prefix stability and keeps non-overridden runtime variables synchronized.

When `runtime/.workflow-switch` triggers `TaskDefaultWorkflow.activate_workflow_directory`, `compile_workflow_overlay` validates the candidate directory and swaps a `WorkflowOverlay` delegate onto the live host workflow without interrupting active workgroups, SQLite stores, or in-flight node snapshots. The host delegates policy, sizing, tool, knowledge, handoff, and boundary-validation hooks (`explorer_quota_cap`, `effective_team_roles`, `extra_role_tools`, and the `validate_*_submission` family). Raising `WorkflowValidationError` signals intentional submission feedback to an agent, whereas unhandled exceptions such as `ValueError` or `UndefinedError` trigger automatic rollback to the prior healthy workflow snapshot in under `1ms` and record the fault in `runtime/active_workflow.json`.

## Method and Implementation

Organize `<candidate-dir>/` around explicit module boundaries (`workflow.py`, optional sibling helpers, block-inherited `.j2` templates under `prompts/`, and optional 9-section articles under `knowledge/`), then run a sub-second loader and overlay compilation self-check before deploying:

```python
from pathlib import Path
import tempfile

from forersi.errors import WorkflowValidationError
from forersi.workflow_runtimes.knowledge_store import (
    initialize_empty_knowledge_tree,
    validate_knowledge_tree,
)
from forersi.workflow_runtimes.loader import load_workflow_class_from_directory
from forersi.workflows.task.default.overlay import compile_workflow_overlay

with tempfile.TemporaryDirectory() as tmp:
    pkg = Path(tmp) / "candidate_workflow"
    (pkg / "prompts" / "explorer").mkdir(parents=True)
    (pkg / "__init__.py").write_text("", encoding="utf-8")
    (pkg / "workflow.py").write_text(
        "from forersi.errors import WorkflowValidationError\n"
        "from forersi.workflows.task.default.workflow import TaskDefaultWorkflow\n\n"
        "class CandidateWorkflow(TaskDefaultWorkflow):\n"
        "    workflow_name = 'candidate-task-overlay'\n"
        "    knowledge = ('general',)\n\n"
        "    def explorer_quota_cap(self) -> int:\n"
        "        return 3\n\n"
        "    def validate_direction_submission(self, payload: dict[str, object]) -> None:\n"
        "        super().validate_direction_submission(payload)\n"
        "        if not str(payload.get('description', '')).strip():\n"
        "            raise WorkflowValidationError('Provide a concrete mechanism description.')\n",
        encoding="utf-8",
    )
    (pkg / "prompts" / "explorer" / "select_direction.j2").write_text(
        '{% extends "task-default/explorer/select_direction.j2" %}\n'
        "{% block domain_direction_guidance %}\n"
        "{{ super() }}\n"
        "State falsifiable premises and expected net gain over the strongest parent.\n"
        "{% endblock %}\n",
        encoding="utf-8",
    )
    initialize_empty_knowledge_tree(pkg / "knowledge")

    cls = load_workflow_class_from_directory(pkg)
    overlay = compile_workflow_overlay(pkg, session_directory=Path(tmp) / "session")
    assert cls.workflow_name == "candidate-task-overlay"
    assert overlay.delegate.explorer_quota_cap() == 3
    assert validate_knowledge_tree(pkg / "knowledge", source="builtin") == []
    print("OK: standalone loader + live WorkflowOverlay self-check passed")
```

Run `forersi check --workflow <candidate-dir> --static-only` alongside the Python snippet above to verify static contracts, companion sidecar mounts, and Jinja2 block rendering across every role step in under 3 seconds.

## Experimental Setup

Verified against ForeRSI's Python 3.13 workflow loader, template renderer, and `WorkflowOverlay` runtime across standalone CLI launches (`forersi run --workflow <dir>`), deterministic contract checks (`forersi check`), and live multi-hour outer-to-inner `.workflow-switch` deployments with concurrent execution and oversight workgroups.

## Results and Boundaries

- Self-contained candidate directories adhering to delegated `TaskDefaultWorkflow` hooks load identically in standalone CLI runs and hot-mount onto active inner sessions in `<50ms` without interrupting running external benchmark processes, reconnecting updated `extra_role_tools` while preserving agent conversations.
- Injected template `StrictUndefined` errors or unhandled hook exceptions roll back to the previous active overlay in `<1ms` and populate `runtime/active_workflow.json` with diagnostic tracebacks.
- `WorkflowOverlay` intentionally scopes hot-swapping to policy, prompt, tool, knowledge, and validator hooks; altering `agent_roles` class tables or `run_workflow` orchestration loops requires stopping and resuming the session with `--workflow <dir>`.

## Pitfalls and Troubleshooting

- Raising plain `ValueError` inside `validate_*_submission` hooks for expected agent input mistakes triggers emergency overlay rollback instead of returning actionable tool feedback; raise `WorkflowValidationError` for agent-facing validation rejections.
- Copying an entire built-in `.j2` prompt file instead of extending its prefix (`{% extends "task-default/..." %}`) breaks whenever upstream adds or renames a `StrictUndefined` template variable; override only the narrowest `{% block %}` needed.
- Importing helper modules via bare top-level `import helpers` fails when two candidate workspaces load in the same process; always use explicit intra-package relative imports (`from .helpers import ...`) paired with `__init__.py`.

## Related Work

- [Match Workflow Deployment to Change Depth Across Hot-Switch, Resume, and Clean Relaunch](../lifecycle/live-overlay-resume-and-clean-relaunch-boundaries.md) defines when to deploy a validated workflow package via `.workflow-switch` versus `stop` + `resume --workflow` or a fresh `--reference` launch.
- Python's `importlib.util.spec_from_file_location` synthetic package loading and Jinja2's `PrefixLoader` template inheritance provide the underlying isolation primitives without monkey-patching `sys.path`.

## References

- `load_workflow_class_from_directory` in `src/forersi/workflow_runtimes/loader.py`
- `TaskDefaultWorkflow.activate_workflow_directory` and `WorkflowOverlay` / `compile_workflow_overlay` in `src/forersi/workflows/task/default/workflow.py` and `src/forersi/workflows/task/default/overlay.py`
- `PromptRenderer` (`StrictUndefined` + `PrefixLoader`) in `src/forersi/utils/prompt_renderer.py`
