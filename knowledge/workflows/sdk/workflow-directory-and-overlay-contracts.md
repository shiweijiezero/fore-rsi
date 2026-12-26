<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Structure Candidate Workflows as Self-Contained Packages Compatible with Standalone Launch and Live Overlays

Every candidate workflow directory packages `workflow.py`, optional sibling Python modules, prompt templates, and local knowledge cards so the same directory runs standalone from the CLI and hot-mounts live onto an active inner session via `runtime/.workflow-switch`. Keeping policy overrides inside delegated `TaskDefaultWorkflow` hooks and inheriting prompt templates with minimal block overrides prevents mid-run Jinja2 rendering faults while preserving sub-millisecond automatic fault rollback.

## Motivation

Evolving a workflow package at the Workflow layer (`rsi-default`) fails in two recurring ways when package boundaries blur. Copying entire built-in `.j2` prompt files into a candidate directory causes variable drift against runtime prompt contexts, triggering rendering exceptions mid-session or breaking standalone `forersi --workflow <dir>` launches when ad-hoc helper scripts sit outside the package directory. Conversely, mutating `BaseWorkflow` private attributes or rewriting role tables inside a candidate intended for live `.workflow-switch` deployment causes hot-mounting to reject the overlay or ignore un-delegated methods, wasting scarce inner-session evaluation windows.

## Applicability

Apply this package contract whenever authoring, evolving, or reviewing a custom workflow directory (`--workflow <dir>`) or a domain overlay extending `TaskDefaultWorkflow`, including outer-loop candidates inside session workspaces. When a structural change alters `agent_roles` topology or replaces the main orchestration loop, pair this package layout with a clean stop and `resume --workflow <dir>` reload or a fresh inner launch as detailed in [Match Workflow Deployment to Change Depth Across Hot-Switch, Resume, and Clean Relaunch](../lifecycle/live-overlay-resume-and-clean-relaunch-boundaries.md).

## Principles and Analysis

`load_workflow_class_from_directory` imports `<dir>/workflow.py` inside an isolated synthetic package namespace, executing any package initializer first so intra-package relative imports resolve deterministically [1, 4]. During initialization, the loader prepends package-local `prompts/` and `knowledge/` directories ahead of snapshotted domain packages so local templates and 9-section knowledge cards take priority [1].

Prompt rendering runs under Jinja2 `StrictUndefined` backed by a `PrefixLoader` that exposes built-in template namespaces for every task, workflow, maintenance, and sidecar package [3, 5]. Inheriting via `{% extends "task-default/explorer/select_direction.j2" %}` and overriding only targeted `{% block ... %}` hooks preserves prompt-cache prefix stability and keeps non-overridden runtime variables synchronized.

When `runtime/.workflow-switch` triggers an overlay update, `compile_workflow_overlay` validates the candidate directory and swaps a delegate onto the live host workflow without interrupting active workgroups, SQLite stores, or in-flight node snapshots [2]. The host delegates policy, sizing, tool, knowledge, handoff, and boundary-validation hooks such as `explorer_quota_cap` and `effective_team_roles`. Raising `WorkflowValidationError` signals intentional submission feedback to an agent, whereas unhandled exceptions trigger automatic rollback to the prior healthy workflow snapshot in under 1 ms and record the fault in `runtime/active_workflow.json` [2].

## Method and Implementation

Organize each candidate directory around `workflow.py`, optional sibling Python helpers, block-inherited templates under `prompts/`, and optional 9-section local knowledge articles. Run the sub-second loader and overlay compilation self-check below before deploying:

```python
from pathlib import Path
import tempfile

from forersi import TaskDefaultWorkflow, WorkflowConfig, WorkflowValidationError
from forersi.workflow_runtimes.exploration_pool import ExplorationSubmission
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
        "from forersi import TaskDefaultWorkflow, WorkflowValidationError\n\n"
        "class CandidateWorkflow(TaskDefaultWorkflow):\n"
        "    workflow_name = 'task-default'\n"
        "    knowledge = ('general',)\n"
        "    explorer_quota_cap = 3\n\n"
        "    def validate_direction_submission(self, submission, record_markdown: str) -> None:\n"
        "        super().validate_direction_submission(submission, record_markdown)\n"
        "        if len(record_markdown.strip()) < 16:\n"
        "            raise WorkflowValidationError('Provide a concise causal hypothesis in record.md.')\n",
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
    host = TaskDefaultWorkflow(
        WorkflowConfig(workflow_name="task-default"),
        Path(tmp) / "session",
        cache_directory=Path(tmp) / "cache",
    )
    overlay = compile_workflow_overlay(host, pkg)
    assert cls.__name__ == "CandidateWorkflow"
    assert overlay.workflow_cls.explorer_quota_cap == 3
    sample_sub = ExplorationSubmission(
        name="Overlay Contract Probe",
        description="Verify WorkflowValidationError boundary without rolling back the overlay.",
        parent_exploration_ids=["0"],
    )
    try:
        overlay.delegate.validate_direction_submission(sample_sub, "too short")
    except WorkflowValidationError:
        pass
    else:
        raise AssertionError("Expected WorkflowValidationError on short record.md")
    assert validate_knowledge_tree(pkg / "knowledge", source="builtin") == []
    print("OK: standalone loader + live WorkflowOverlay self-check passed")
```

Run `forersi check --workflow <candidate-dir> --static-only` alongside the Python snippet above to verify static contracts, companion sidecar mounts, and Jinja2 block rendering across every role step in under 3 seconds.

## Experimental Setup

Verified against ForeRSI's Python 3.13 workflow loader, template renderer, and `WorkflowOverlay` runtime across standalone CLI launches (`forersi run --workflow <dir>`). Contract parity was further checked via deterministic `forersi check` runs and multi-hour outer-to-inner `.workflow-switch` deployments with concurrent execution and oversight workgroups.

## Results and Boundaries

- Self-contained candidate directories adhering to delegated `TaskDefaultWorkflow` hooks load identically in standalone CLI runs and hot-mount onto active inner sessions in under 50 ms without interrupting running external benchmark processes, reconnecting updated `extra_role_tools` while preserving agent conversations.
- Injected template `StrictUndefined` errors or unhandled hook exceptions roll back to the previous active overlay in under 1 ms and populate `runtime/active_workflow.json` with diagnostic tracebacks.
- `WorkflowOverlay` intentionally scopes hot-swapping to policy, prompt, tool, knowledge, and validator hooks. Altering role tables or orchestration loops requires stopping and resuming the session with `--workflow <dir>`.

## Pitfalls and Troubleshooting

- Raising plain `ValueError` inside submission validation hooks for expected agent input mistakes triggers emergency overlay rollback instead of returning actionable tool feedback. Raise `WorkflowValidationError` for agent-facing validation rejections.
- Copying an entire built-in `.j2` prompt file instead of extending its template prefix breaks whenever upstream adds or renames a `StrictUndefined` template variable. Override only the narrowest block needed.
- Importing helper modules via bare top-level `import helpers` fails when two candidate workspaces load in the same process. Always use explicit intra-package relative imports paired with `__init__.py`.

## Related Work

- [Match Workflow Deployment to Change Depth Across Hot-Switch, Resume, and Clean Relaunch](../lifecycle/live-overlay-resume-and-clean-relaunch-boundaries.md) defines when to deploy a validated workflow package via `.workflow-switch` versus `resume --workflow` or a clean inner relaunch.
- Python's `importlib` synthetic package loading [4] and Jinja2's `PrefixLoader` template inheritance [5] provide the underlying isolation primitives without monkey-patching global module paths.

## References

- [1] ForeRSI Synthetic Package Workflow Loader (`load_workflow_class_from_directory` in `src/forersi/workflow_runtimes/loader.py`), [shiweijiezero/fore-rsi@main (src/forersi/workflow_runtimes/loader.py)](https://github.com/shiweijiezero/fore-rsi/blob/main/src/forersi/workflow_runtimes/loader.py).
- [2] ForeRSI Live Overlay Compiler and Fault Rollback (`compile_workflow_overlay` in `src/forersi/workflows/task/default/overlay.py`), [shiweijiezero/fore-rsi@main (src/forersi/workflows/task/default/overlay.py)](https://github.com/shiweijiezero/fore-rsi/blob/main/src/forersi/workflows/task/default/overlay.py).
- [3] ForeRSI Prompt Environment Builder (`build_prompt_environment` in `src/forersi/utils/prompt_renderer.py`), [shiweijiezero/fore-rsi@main (src/forersi/utils/prompt_renderer.py)](https://github.com/shiweijiezero/fore-rsi/blob/main/src/forersi/utils/prompt_renderer.py).
- [4] Python Software Foundation, "Importing a source file directly," Python 3.13 `importlib` Documentation, [docs.python.org/3/library/importlib.html](https://docs.python.org/3/library/importlib.html#importing-a-source-file-directly).
- [5] Pallets Projects, "`jinja2.PrefixLoader` API Reference," Jinja2 Documentation, [jinja.palletsprojects.com/en/stable/api](https://jinja.palletsprojects.com/en/stable/api/#jinja2.PrefixLoader).
