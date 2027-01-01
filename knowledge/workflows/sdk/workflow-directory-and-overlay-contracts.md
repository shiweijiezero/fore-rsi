<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Package Immutable Workflow Directories for Standalone Launch and Clean Step-Boundary Switches

Structuring every candidate workflow directory as a self-contained immutable Python package with prefix-inherited Jinja2 templates guarantees identical behavior across standalone CLI launches (`forersi --workflow <dir>`) and `rsi-default` step-boundary switches (`switch_inner_workflow` + `runtime/active_workflow.json`). Pre-switch static validation plus automatic rollback to `previous_workflow_dir` or `v0` protects active inner sessions from defective candidate edits without mutating prior versions in place.

## Background and Motivation

At the Workflow layer (`--workflow rsi-default`), an outer optimization loop evolves immutable candidate workflow directories (`v0/`, `v1/`, ...) under isolated workspaces while an inner Task-layer session runs multi-minute experiments. Two packaging mistakes routinely break outer-loop evolution.

First, authors copy entire base prompt files into the candidate folder or import helper scripts via bare top-level imports (`import helpers`) or paths outside the candidate directory. When the runtime updates non-overridden prompt context fields, copied templates fail mid-session under Jinja2 `StrictUndefined`, bare imports collide in `sys.modules` across candidate versions, and standalone launches via `forersi --workflow <dir>` fail on hosts lacking external paths.

Second, authors edit an active workflow directory in place or skip pre-switch syntax and template verification before calling `switch_inner_workflow`. Mutating a live directory makes rollback ambiguous, while broken Python syntax or unprefixed Jinja2 `extends` loops force a failed reload and rollback recorded in `runtime/active_workflow.json`.

## Applicability

Follow this packaging contract whenever creating or evolving a custom workflow directory (`--workflow <dir>`) or a Workflow-layer candidate (`create_workflow_candidate` in `rsi-default`) subclassing `TaskDefaultWorkflow`.

Use `switch_inner_workflow` to activate any validated immutable candidate directory at a clean step boundary on a healthy inner session. Escalate to a fresh session relaunch only when inner baseline node 0 itself is invalid or truncated, as detailed in [live-overlay-resume-and-clean-relaunch-boundaries](../lifecycle/live-overlay-resume-and-clean-relaunch-boundaries.md).

## Principles and Analysis

ForeRSI's workflow loader and step-boundary switch pipeline isolate candidate code across three boundaries:

```text
<candidate-dir>/workflow.py --> validate_candidate_workflow_directory (syntax, imports, Jinja2)
                            --> load_workflow_class_from_directory (fresh synthetic namespace)
                            --> reload_inner_session_with_workflow --> runtime/active_workflow.json
                                  +-- boot ok  --> status="active" + switched_at_elapsed_seconds
                                  +-> boot err --> automatic rollback to previous/v0
```

### Synthetic Namespace Isolation and Prefix Template Resolution

Calling `load_workflow_class_from_directory` [1] imports the candidate workflow module inside a fresh synthetic package namespace. It executes `__init__.py` first so intra-package relative imports (`from .helpers import ...`) resolve cleanly without colliding in `sys.modules` across immutable candidate versions. Let $P_{\text{cand}}$ denote the candidate's `prompts` folder and $P_{\text{base}}$ denote the parent workflow's `prompts_dirs` tuple. Template lookup resolves left-to-right across $(P_{\text{cand}}, *P_{\text{base}})$, while Jinja2's `PrefixLoader` [3] exposes explicit built-in workflow prefixes for non-recursive block inheritance:

```jinja2
{% extends "task-default/explorer/study.j2" %}
{% block study_steps %}
{{ super() }}
Verify dominant bottleneck share before opening a new branch.
{% endblock %}
```

Under `StrictUndefined` [3], `verify_workflow_templates` inside `validate_candidate_workflow_directory` [2] compiles every template in $P_{\text{cand}}$ before `switch_inner_workflow` ever touches the inner session.

### Immutable Versioning and `active_workflow.json` Rollback Invariant

Because each candidate lives in its own immutable directory (`v0/`, `v1/`, `v2/`, ...), `reload_inner_session_with_workflow` [2] reloads the entire inner `BaseWorkflow` subclass cleanly at a step boundary — meaning every subclass attribute (`prompts_dirs`, `skills`, `knowledge`, `effective_team_roles`, `extra_prompt_context`, `extra_role_tools`, and custom validators) takes effect identically to a standalone `forersi --workflow <dir>` launch. Before switching, the host records `previous_workflow_dir` and archives transition metadata into `runtime/workflow_archive/history.jsonl`. If the new directory fails during startup, the host restores `previous_workflow_dir` (or `v0`) automatically and writes `"status": "rolled_back"` with the exact failure reason into `runtime/active_workflow.json` [2].

## Method and Implementation

### Canonical Package Layout and Pre-Switch Contract

Keep every candidate workflow directory self-contained and immutable once switched so moving it to another host or rolling back requires zero external files:

```text
<candidate-workflow-dir>/
├── __init__.py
├── workflow.py
├── helpers.py
├── README.md
├── knowledge/
│   ├── index.md
│   └── <category>/<slug>.md
└── prompts/
    └── explorer/study.j2
```

Check every candidate workflow directory against the production pre-switch contract [1, 2, 4]:

| Contract Layer | Production Requirement | Enforced By |
| --- | --- | --- |
| Package Isolation | Use relative imports (`from .helpers import ...`), never bare local imports or parent `..` escapes | `load_workflow_class_from_directory` + AST audit |
| Prompt Inheritance | Extend built-ins via explicit prefix (`task-default/...`, `task-inference/...`) under `StrictUndefined` | `verify_workflow_templates` |
| Static & Import Hygiene | Zero syntax errors, valid `BaseWorkflow` subclass, clean `prompts_dirs` tuple | `validate_candidate_workflow_directory` |
| Step-Boundary Switch | Immutable `vN/` directory activated via `switch_inner_workflow`; rollback recorded on boot error | `reload_inner_session_with_workflow` + `runtime/active_workflow.json` |

### Reference Package Auditor and Companion Probe

The companion directory packages the AST portability checker and `active_workflow.json` switch-rollback simulator in [overlay_auditor.py](./workflow-directory-and-overlay-contracts/overlay_auditor.py) alongside its three-scenario falsification probe in [verify_probe.py](./workflow-directory-and-overlay-contracts/verify_probe.py). The core state machine preserves `previous_workflow_dir` and restores `v0`/previous automatically whenever a candidate fails startup:

```python
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ActiveWorkflowRecord:
    """Minimal `runtime/active_workflow.json` transition state."""

    status: str
    workflow_dir: str
    previous_workflow_dir: str | None
    fallback_dir: str | None
    error: str | None = None


class WorkflowSwitchSimulator:
    """Simulates step-boundary `switch_inner_workflow` activation and automatic rollback."""

    __slots__ = ("active_dir", "record")

    def __init__(self, initial_dir: str) -> None:
        self.active_dir = initial_dir
        self.record = ActiveWorkflowRecord("active", initial_dir, None, None)

    def switch_to(self, candidate_dir: str, boot_fn: Callable[[str], None]) -> ActiveWorkflowRecord:
        """Activate `candidate_dir` or roll back automatically to `previous_workflow_dir`."""
        previous = self.active_dir
        try:
            boot_fn(candidate_dir)
        except Exception as exc:
            self.active_dir = previous
            self.record = ActiveWorkflowRecord(
                "rolled_back", candidate_dir, previous, previous, f"{type(exc).__name__}: {exc}"
            )
            return self.record
        self.active_dir = candidate_dir
        self.record = ActiveWorkflowRecord("active", candidate_dir, previous, None)
        return self.record
```

Run the standalone probe to verify clean relative-import candidates, leaky bare-import and unprefixed-`extends` rejection, and automatic rollback to `previous_workflow_dir`:

```bash
python3 -B knowledge/workflows/sdk/workflow-directory-and-overlay-contracts/verify_probe.py
```

## Experimental Setup

This contract reflects the production loader, static template verifier, and `switch_inner_workflow` implementation in ForeRSI [1, 2, 3] verified across Python 3.13 on macOS, Linux, and Windows.

### Baseline Credibility and Conditional Premises

Automatic rollback restores the prior workflow directory pointer in `runtime/active_workflow.json` and relaunches the previous immutable version cleanly, yet it cannot undo external filesystem mutations if custom candidate code wrote directly into session-root briefs, `workspaces/`, `artifacts/`, or mutated `lineage.sqlite3` before failing. Keep workflow hooks side-effect-free outside their declared outputs and never mutate prior `v0/` directories in place.

## Results and Boundaries

Switching immutable candidate directories via `switch_inner_workflow` gives 100% behavioral parity with standalone `forersi --workflow <dir>` launches because the reloaded host executes the real `BaseWorkflow` subclass rather than a partial hook proxy. Inheriting built-in templates via `{% extends "task-default/..." %}` and overriding only leaf blocks keeps system prompt prefixes stable, preserving high provider prompt-cache hit rates across outer-loop iterations.

Relative imports (`from .helpers import ...`) inside the candidate package bind cleanly to each newly generated synthetic module namespace [1]; bare top-level imports (`import helpers`) resolve against stale entries cached in `sys.modules` from earlier generations.

## Pitfalls and Troubleshooting

### Unprefixed Jinja2 `extends` Loops

Writing `{% extends "explorer/study.j2" %}` inside a candidate prompt directory matches the candidate's own template first and triggers template recursion during `verify_workflow_templates` [2, 3]. Always include the built-in workflow prefix such as `task-default/` or `task-inference/`.

### Mutating an Active Candidate Directory In Place

Editing files inside an already-switched `v1/` folder instead of branching a new immutable `v2/` via `create_workflow_candidate` corrupts rollback provenance and blurs `v1` vs `v2` evidence in `runtime/workflow_archive/history.jsonl` [2]. Always author each revision in a fresh immutable directory.

### Ghost-Editing Inner Session Files Outside the Candidate Package

Manually patching session-root briefs, `runtime/messages/`, or files inside `workspaces/` and `artifacts/` from an outer optimization seat makes a candidate appear effective during one run while failing to reproduce when launched standalone via `forersi --workflow <dir>` [4]. Package every reusable workflow change inside the candidate directory itself.

## Related Work

Microkernel plugin architectures in live GPU serving systems, such as RSInfer's stateless policy reloaders [5], enforce the same separation between versioned immutable policy packages and persistent worker state.

Within the workflows knowledge package, pair this packaging contract with [live-overlay-resume-and-clean-relaunch-boundaries](../lifecycle/live-overlay-resume-and-clean-relaunch-boundaries.md) to decide between step-boundary `switch_inner_workflow` reloads and clean `--reference` relaunches.

## References

- [1] ForeRSI Synthetic Package Workflow Loader (`load_workflow_class_from_directory`). [shiweijiezero/fore-rsi (loader.py)](https://github.com/shiweijiezero/fore-rsi/blob/main/src/forersi/workflow_runtimes/loader.py)
- [2] ForeRSI Pre-Switch Candidate Validator and Step-Boundary Reloader (`validate_candidate_workflow_directory`, `switch_inner_workflow`, and `reload_inner_session_with_workflow`). [shiweijiezero/fore-rsi (tools.py)](https://github.com/shiweijiezero/fore-rsi/blob/main/src/forersi/workflows/rsi/default/tools.py)
- [3] ForeRSI Prefix-Isolated Jinja2 Template Renderer (`PrefixLoader` and `StrictUndefined`) and Official Jinja2 Template Inheritance Specification. [shiweijiezero/fore-rsi (prompt_renderer.py)](https://github.com/shiweijiezero/fore-rsi/blob/main/src/forersi/utils/prompt_renderer.py); [Jinja2 Template Designer Documentation](https://jinja.palletsprojects.com/en/stable/templates/#template-inheritance)
- [4] ForeRSI Custom Workflow Authoring and SDK Reference. [shiweijiezero/fore-rsi (docs/workflows.md)](https://github.com/shiweijiezero/fore-rsi/blob/main/docs/workflows.md)
- [5] RSInfer: Rethinking Inference Infrastructure When AI Agents Become the Systems Engineers (2026), Section 4 versioned policy boundaries. [arXiv:2612.05815](https://arxiv.org/abs/2612.05815)
