# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Sandbox workflow instantiation, companion sidecar mounting, and Layer-1 check orchestration."""

from __future__ import annotations

import inspect
import json
import re
import sys
import tempfile
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import Any, cast

from forersi.config import AgentConfig, WorkflowConfig
from forersi.workflow_runtimes import loader
from forersi.workflow_runtimes.agent_scheduler import infer_model_family
from forersi.workflow_runtimes.base_agent import BaseAgent
from forersi.workflow_runtimes.base_workflow import BaseWorkflow, ReferenceSession
from forersi.workflow_runtimes.hygiene import check_workflow_hygiene
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

from .cross_sections import (
    CompanionSidecarSpec,
    collect_check_context_documents,
    render_neutral_cross_sections,
)
from .graph_contracts import (
    discover_workflow_state_graphs,
    match_role_for_graph,
    summarize_companion_turn_gates,
    summarize_state_graph,
    verify_state_graph,
)
from .models import StateGraphSummary, WorkflowCheckBundle
from .schema_and_ast import (
    audit_rendered_prompt_tool_drift,
    extract_and_lint_mcp_schemas,
    verify_workflow_templates_ast,
)

__all__ = [
    "verify_all_builtin_workflows",
    "verify_workflow_contracts",
]

COMPANION_SIDECAR_MAP: Mapping[str, str] = {
    "Checker": "sidecar-checker",
    "Watchdog": "sidecar-watchdog",
}
MODEL_TOKEN_RE = re.compile(
    r"\b(gemini-[a-z0-9.-]+|claude-[a-z0-9.-]+|gpt-[a-z0-9.-]+|o[134]-[a-z0-9.-]+)\b",
    re.IGNORECASE,
)


def verify_workflow_contracts(
    workflow_spec: str | Path,
    *,
    task_file: Path | None = None,
    reference_directories: Sequence[Path] = (),
) -> WorkflowCheckBundle:
    """Verify any ForeRSI workflow package inside an isolated temporary sandbox (0 LLM tokens).

    Called by `forersi check`, `WorkflowCheckApp`, and `scripts/verify_local.py`.

    Verification flow:
        canonicalize spec & load workflow class --> resolve actual `package_dir`
          --> instantiate primary workflow + declared companion sidecars in temp sandbox
          --> extract & lint live FastMCP schemas --> verify `StateGraph` reachability & liveness
          --> parse all `.j2` AST chains --> probe multi-branch cross-sections (`M0..M3`)
          --> audit tool/parameter drift & load read-only `--task` / `--reference/shared/` docs
    """
    canonical_spec = loader.canonicalize_workflow_spec(str(workflow_spec).strip())
    prior_no_bytecode = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        workflow_cls = loader.load_workflow_class(canonical_spec)
        with tempfile.TemporaryDirectory(prefix="frsi-wf-check-") as sandbox:
            return verify_loaded_workflow(
                workflow_cls,
                canonical_spec,
                workflow_cls.workflow_name,
                Path(sandbox).resolve(),
                task_file,
                reference_directories,
            )
    finally:
        sys.dont_write_bytecode = prior_no_bytecode


def verify_all_builtin_workflows() -> dict[str, WorkflowCheckBundle]:
    """Verify every built-in workflow discovered by `discover_builtin_workflows()`."""
    results: dict[str, WorkflowCheckBundle] = {}
    with tempfile.TemporaryDirectory(prefix="frsi-builtin-check-") as sandbox:
        sandbox_root = Path(sandbox).resolve()
        for workflow_name in sorted(loader.discover_builtin_workflows()):
            workflow_sandbox = sandbox_root / workflow_name
            workflow_sandbox.mkdir(parents=True, exist_ok=True)
            workflow_cls = loader.load_workflow_class(workflow_name)
            results[workflow_name] = verify_loaded_workflow(
                workflow_cls,
                workflow_name,
                workflow_name,
                workflow_sandbox,
            )
    return results


def verify_loaded_workflow(
    workflow_cls: type[BaseWorkflow],
    workflow_spec: str,
    workflow_name: str,
    sandbox_root: Path,
    task_file: Path | None = None,
    reference_directories: Sequence[Path] = (),
) -> WorkflowCheckBundle:
    """Run workflow-neutral Layer-1 hygiene, schema lint, AST audit, `StateGraph`, and trial renders."""
    outputs_dir = sandbox_root / "outputs"
    cache_dir = sandbox_root / "cache"
    outputs_dir.mkdir(parents=True, exist_ok=True)
    cache_dir.mkdir(parents=True, exist_ok=True)

    # Stage: synthesize sandbox-local stub reference sessions so `WorkflowRunner` never opens or
    # mutates SQLite / `.host-location.json` files inside the caller's real `--reference` folders.
    reference_names: list[str] = []
    resolved_reference_sessions: list[ReferenceSession] = []
    for idx, ref_dir in enumerate(reference_directories, start=1):
        resolved_ref = ref_dir.expanduser().resolve()
        if not resolved_ref.is_dir():
            continue
        stub_name = f"ref-{idx}"
        stub_dir = (outputs_dir / stub_name).resolve()
        stub_runtime = stub_dir / "runtime"
        stub_runtime.mkdir(parents=True, exist_ok=True)
        (stub_runtime / "workflow.json").write_text(
            json.dumps({"session_name": stub_name, "workflow_name": "generic", "state": "stopped"})
            + "\n",
            encoding="utf-8",
        )
        reference_names.append(stub_name)
        resolved_reference_sessions.append(
            ReferenceSession(name=resolved_ref.name, directory=stub_dir)
        )

    if task_file is not None:
        task_path = task_file.expanduser().resolve()
    else:
        task_path = sandbox_root / "task.md"
        task_path.write_text("# Check Task\n\nVerify workflow contracts.\n", encoding="utf-8")

    violations: list[str] = []
    advisories: list[str] = []
    package_dir = resolve_workflow_package_dir(workflow_cls, workflow_spec)

    if package_dir is not None and package_dir.is_dir():
        hygiene_report = check_workflow_hygiene(package_dir, knowledge_source="builtin")
        for item in hygiene_report.violations:
            violations.append(f"[{workflow_name}::hygiene] {item}")

    workflow_obj = instantiate_sandbox_workflow(
        workflow_cls=workflow_cls,
        workflow_name=workflow_name,
        task_path=task_path,
        reference_names=tuple(reference_names),
        outputs_dir=outputs_dir,
        cache_dir=cache_dir,
    )
    if resolved_reference_sessions:
        workflow_obj.bind_reference_sessions(tuple(resolved_reference_sessions))

    probe_agent_config = AgentConfig(harness="pi", model="gpt-5.4")
    role_schemas: dict[str, dict[str, dict[str, Any]]] = {}
    role_instances: dict[str, BaseAgent] = {}
    mcp_tool_count = 0

    for role_name, role_cls in workflow_obj.agent_roles.items():
        if role_name == "Coordinator":
            workgroup = workflow_obj.workgroups.global_workgroup
        else:
            workgroup = workflow_obj.workgroups.ensure(f"{role_name.lower()}s")
        instance = role_cls(
            f"{role_name.lower()}-1",
            workgroup,
            probe_agent_config,
            workflow=workflow_obj,
        )
        role_instances[role_name] = instance
        schemas, schema_issues = extract_and_lint_mcp_schemas(workflow_name, role_name, instance)
        mcp_tool_count += len(schemas)
        violations.extend(schema_issues)
        role_schemas[role_name] = schemas

    active_prompts_fn = getattr(workflow_obj, "active_prompts_dirs", None)
    raw_prompt_dirs = (
        active_prompts_fn() if callable(active_prompts_fn) else workflow_obj.prompts_dirs
    )
    prompts_dirs = tuple(Path(p).resolve() for p in raw_prompt_dirs)

    state_graphs = discover_workflow_state_graphs(workflow_cls, package_dir)
    graph_summaries: list[StateGraphSummary] = []
    for graph in state_graphs:
        matched_role, matched_tools = match_role_for_graph(graph, role_schemas)
        if matched_tools is not None:
            violations.extend(verify_state_graph(graph, matched_tools))
        graph_summaries.append(summarize_state_graph(graph, matched_role, workflow_name))

    lower_role_schemas = {role.lower(): schemas for role, schemas in role_schemas.items()}
    templates_checked, branches_checked, ast_violations, ast_advisories = (
        verify_workflow_templates_ast(workflow_name, prompts_dirs, lower_role_schemas)
    )
    violations.extend(ast_violations)
    advisories.extend(ast_advisories)

    # Stage: mount declared companion sidecars (`Checker`, `Watchdog`) so closed-loop oversight
    # schemas, turn gates, and prompt cross-sections are verified alongside worker roles.
    companion_specs, sidecar_v, sidecar_a = mount_companion_sidecars(
        workflow_obj=workflow_obj,
        workflow_name=workflow_name,
        task_path=task_path,
        prompts_dirs=prompts_dirs,
        sandbox_root=sandbox_root,
        cache_dir=cache_dir,
        probe_agent_config=probe_agent_config,
        role_schemas=role_schemas,
    )
    violations.extend(sidecar_v)
    advisories.extend(sidecar_a)

    companion_workflows: list[str] = []
    for spec in companion_specs:
        companion_workflows.append(spec.sidecar_name)
        mcp_tool_count += len(role_schemas.get(spec.role_name, {}))
        templates_checked += spec.templates_checked
        branches_checked += spec.branches_checked
        if spec.graph_summary is not None:
            graph_summaries.append(spec.graph_summary)

    cross_sections, render_v, render_a = render_neutral_cross_sections(
        workflow_obj=workflow_obj,
        workflow_name=workflow_name,
        task_path=task_path,
        prompts_dirs=prompts_dirs,
        state_graphs=state_graphs,
        role_instances=role_instances,
        role_schemas=role_schemas,
        companion_specs=companion_specs,
        has_explicit_references=bool(reference_names),
        drift_auditor=audit_rendered_prompt_tool_drift,
    )
    violations.extend(render_v)
    advisories.extend(render_a)

    if task_file is not None and task_file.is_file():
        task_text = task_file.read_text(encoding="utf-8", errors="replace")
        families = {
            infer_model_family("", token) for token in MODEL_TOKEN_RE.findall(task_text)
        } - {"unknown"}
        if len(families) == 1 and re.search(r"\bchecker\b|盲审", task_text, re.IGNORECASE):
            only_family = next(iter(families))
            advisories.append(
                f"[{task_file.name}] Blind Checker requested while models share `{only_family}`."
            )

    active_task = task_file if (task_file is not None and task_file.is_file()) else None
    context_documents = collect_check_context_documents(active_task, reference_directories)

    return WorkflowCheckBundle(
        workflow_name=workflow_name,
        workflow_spec=workflow_spec,
        templates_checked=templates_checked,
        branches_checked=branches_checked,
        mcp_tools_checked=mcp_tool_count,
        violations=tuple(dict.fromkeys(violations)),
        advisories=tuple(dict.fromkeys(advisories)),
        mcp_schemas=role_schemas,
        cross_sections=cross_sections,
        package_dir=package_dir,
        companion_workflows=tuple(companion_workflows),
        state_graphs=tuple(graph_summaries),
        context_documents=context_documents,
    )


def resolve_workflow_package_dir(
    workflow_cls: type[BaseWorkflow],
    workflow_spec: str,
) -> Path | None:
    """Resolve the filesystem package directory owning `workflow_cls`, independent of `cwd`."""
    builtin_decl = loader.discover_builtin_workflows().get(workflow_spec)
    if builtin_decl is not None:
        return builtin_decl.package_dir.resolve()

    local_dir = loader.resolve_local_workflow_directory(workflow_spec)
    if local_dir is not None:
        return local_dir.resolve()

    declared_pkg = getattr(workflow_cls, "workflow_package_dir", None)
    if isinstance(declared_pkg, Path) and declared_pkg.is_dir():
        return declared_pkg.resolve()

    with suppress(OSError, TypeError):
        source_file = inspect.getsourcefile(workflow_cls)
        if source_file:
            return Path(source_file).resolve().parent
    return None


def instantiate_sandbox_workflow(
    *,
    workflow_cls: type[BaseWorkflow],
    workflow_name: str,
    task_path: Path,
    reference_names: tuple[str, ...],
    outputs_dir: Path,
    cache_dir: Path,
) -> BaseWorkflow:
    """Instantiate `workflow_cls` inside `outputs_dir`, synthesizing a stub ref when required."""
    try:
        return WorkflowRunner(
            workflow_cls,
            WorkflowConfig(
                workflow_name=workflow_name,
                task=task_path,
                references=reference_names,
            ),
            f"check-{workflow_name}",
            outputs_dir,
            cache_dir=cache_dir,
        ).workflow
    except (ValueError, FileNotFoundError) as err:
        if reference_names or "reference" not in str(err).lower():
            raise
        synthetic_runtime = outputs_dir / "synthetic-ref" / "runtime"
        synthetic_runtime.mkdir(parents=True, exist_ok=True)
        (synthetic_runtime / "workflow.json").write_text(
            '{"session_name": "synthetic-ref", "workflow_name": "generic", "state": "stopped"}\n',
            encoding="utf-8",
        )
        return WorkflowRunner(
            workflow_cls,
            WorkflowConfig(
                workflow_name=workflow_name,
                task=task_path,
                references=("synthetic-ref",),
            ),
            f"check-{workflow_name}",
            outputs_dir,
            cache_dir=cache_dir,
        ).workflow


def mount_companion_sidecars(
    *,
    workflow_obj: BaseWorkflow,
    workflow_name: str,
    task_path: Path,
    prompts_dirs: tuple[Path, ...],
    sandbox_root: Path,
    cache_dir: Path,
    probe_agent_config: AgentConfig,
    role_schemas: dict[str, dict[str, dict[str, Any]]],
) -> tuple[tuple[CompanionSidecarSpec, ...], list[str], list[str]]:
    """Instantiate companion supervisory sidecars declared in `workflow_obj.companion_role_names`."""
    declared_roles = getattr(workflow_obj, "companion_role_names", frozenset())
    if not declared_roles:
        return (), [], []

    mounted: list[CompanionSidecarSpec] = []
    violations: list[str] = []
    advisories: list[str] = []

    for role_name in ("Checker", "Watchdog", *sorted(str(r) for r in declared_roles)):
        if role_name not in declared_roles or role_name in role_schemas:
            continue
        sidecar_name = COMPANION_SIDECAR_MAP.get(role_name)
        if sidecar_name is None:
            continue
        with suppress(Exception):
            sidecar_cls = loader.load_workflow_class(sidecar_name)
            sidecar_dir = (sandbox_root / "subworkflows" / sidecar_name).resolve()
            sidecar_dir.mkdir(parents=True, exist_ok=True)
            sidecar_obj = sidecar_cls(
                WorkflowConfig(workflow_name=sidecar_name, task=task_path),
                sidecar_dir,
                cache_directory=cache_dir,
            )
            dynamic_sidecar = cast(Any, sidecar_obj)
            if hasattr(sidecar_obj, "attached_parent"):
                dynamic_sidecar.attached_parent = workflow_obj
            if hasattr(sidecar_obj, "parent_prompts_dirs"):
                dynamic_sidecar.parent_prompts_dirs = prompts_dirs

            lead_cls = getattr(sidecar_obj, "lead_role_cls", None)
            if lead_cls is None:
                lead_cls = next(
                    (
                        cls
                        for name, cls in sidecar_obj.agent_roles.items()
                        if name == role_name or name != "Coordinator"
                    ),
                    None,
                )
            if lead_cls is None:
                continue

            workgroup_name = getattr(sidecar_obj, "lead_workgroup_name", f"{role_name.lower()}s")
            workgroup = sidecar_obj.workgroups.ensure(str(workgroup_name))
            instance = lead_cls(
                f"{role_name.lower()}-1",
                workgroup,
                probe_agent_config,
                workflow=sidecar_obj,
            )
            refresh_fn = getattr(instance, "refresh_system_prompt", None)
            if callable(refresh_fn):
                refresh_fn()

            schemas, schema_issues = extract_and_lint_mcp_schemas(
                f"{workflow_name}[{sidecar_name}]",
                role_name,
                instance,
            )
            violations.extend(schema_issues)
            role_schemas[role_name] = schemas

            class_prefix = lead_cls.__name__.removesuffix("Agent").lower()
            prefixes = tuple(dict.fromkeys((role_name.lower(), class_prefix)))
            sidecar_prompts_dirs = tuple(
                dict.fromkeys(
                    (
                        *prompts_dirs,
                        *(Path(p).resolve() for p in sidecar_obj.prompts_dirs),
                    )
                )
            )
            only_sidecar_dirs = tuple(Path(p).resolve() for p in sidecar_obj.prompts_dirs)
            prefix_tool_map = {prefix: schemas for prefix in prefixes}
            tpl_count, br_count, ast_v, ast_a = verify_workflow_templates_ast(
                sidecar_name,
                only_sidecar_dirs,
                prefix_tool_map,
                include_prefixes=frozenset(prefixes),
                extra_search_dirs=prompts_dirs,
            )
            violations.extend(ast_v)
            advisories.extend(ast_a)

            graph_summary = summarize_companion_turn_gates(
                lead_cls=lead_cls,
                role_name=role_name,
                sidecar_name=sidecar_name,
                only_sidecar_dirs=only_sidecar_dirs,
                prefixes=prefixes,
            )
            mounted.append(
                CompanionSidecarSpec(
                    role_name=role_name,
                    sidecar_name=sidecar_name,
                    sidecar_obj=sidecar_obj,
                    agent_instance=instance,
                    prompts_dirs=sidecar_prompts_dirs,
                    prompt_prefixes=prefixes,
                    templates_checked=tpl_count,
                    branches_checked=br_count,
                    graph_summary=graph_summary,
                )
            )
    return tuple(mounted), violations, advisories
