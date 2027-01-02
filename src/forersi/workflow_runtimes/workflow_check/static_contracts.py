# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Layer-1 zero-token physical static checks (`StateGraph`, `.j2` templates, FastMCP schemas)."""

from __future__ import annotations

import asyncio
import concurrent.futures
import importlib
import inspect
import json
import sys
import tempfile
import threading
import types
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from importlib.machinery import ModuleSpec
from pathlib import Path
from typing import Any

from jinja2 import Environment, TemplateError
from jinja2 import nodes as jnodes

from forersi.agent_runtimes.tools.tool_mcp import create_tool_mcp
from forersi.agent_runtimes.usage.store import role_seat_prefix, role_snake_name
from forersi.config import AgentConfig, WorkflowConfig
from forersi.utils.paths import prune_covered_directories
from forersi.utils.prompt_renderer import build_prompt_environment
from forersi.workflow_runtimes import loader
from forersi.workflow_runtimes.base_agent import BaseAgent
from forersi.workflow_runtimes.base_workflow import BaseWorkflow
from forersi.workflow_runtimes.state_graph import StateGraph, discover_workflow_state_graphs
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

from .hygiene import check_workflow_hygiene
from .models import StateGraphSummary, WorkflowCheckBundle

__all__ = [
    "extract_and_lint_mcp_schemas",
    "verify_all_builtin_workflows",
    "verify_state_graph",
    "verify_workflow_contracts",
    "verify_workflow_templates",
]

_TEMPLATE_LINK_NODES = (jnodes.Extends, jnodes.Include, jnodes.Import, jnodes.FromImport)


def verify_workflow_contracts(
    workflow_spec: str | Path,
    *,
    task_file: Path | None = None,
    skills: Sequence[str] = (),
    knowledge: Sequence[str] = (),
    reference_workflow_specs: Sequence[str] = (),
) -> WorkflowCheckBundle:
    """Verify `StateGraph` topology, `.j2` templates, and FastMCP schemas at 0 LLM tokens."""
    canonical_spec = loader.canonicalize_workflow_spec(str(workflow_spec).strip())
    prior_no_bytecode = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    workflow_cls: type[BaseWorkflow] | None = None
    try:
        workflow_cls = loader.load_workflow_class(canonical_spec)
        with tempfile.TemporaryDirectory(prefix="frsi-wf-check-") as temp_root:
            return _verify_loaded_workflow(
                workflow_cls,
                canonical_spec,
                Path(temp_root).resolve(),
                task_file=task_file,
                skills=skills,
                knowledge=knowledge,
                reference_workflow_specs=reference_workflow_specs,
            )
    finally:
        if workflow_cls is not None and workflow_cls.__module__.startswith(
            loader.DYNAMIC_WORKFLOW_PACKAGE_PREFIX
        ):
            loader._remove_package_from_sys_modules(workflow_cls.__module__.split(".", 1)[0])
        sys.dont_write_bytecode = prior_no_bytecode


def _mount_external_workflows_root(workflows_root: Path) -> str:
    """Mount `workflows_root` as an isolated synthetic package so relative `from ..` imports resolve."""
    synthetic_root = f"_forersi_ext_workflows_{next(loader.DYNAMIC_MODULE_SEQ)}"
    root_spec = ModuleSpec(synthetic_root, None, is_package=True)
    root_spec.submodule_search_locations = [str(workflows_root)]
    root_module = types.ModuleType(synthetic_root)
    root_module.__path__ = [str(workflows_root)]
    root_module.__package__ = synthetic_root
    root_module.__spec__ = root_spec
    sys.modules[synthetic_root] = root_module
    return synthetic_root


def _load_external_builtin_workflow_class(
    workflows_root: Path,
    decl: loader.BuiltinWorkflowDeclaration,
    synthetic_root: str,
) -> type[BaseWorkflow]:
    """Import `decl`'s workflow class under `synthetic_root` preserving multi-level package hierarchy."""
    rel_parts = decl.package_dir.resolve().relative_to(workflows_root).parts
    module_name = ".".join((synthetic_root, *rel_parts, "workflow"))
    module = importlib.import_module(module_name)
    workflow_cls = getattr(module, decl.class_name, None)
    if (
        not isinstance(workflow_cls, type)
        or not issubclass(workflow_cls, BaseWorkflow)
        or inspect.isabstract(workflow_cls)
    ):
        raise ValueError(
            f"External built-in workflow `{decl.workflow_name}` in `{decl.package_dir}` "
            f"did not export concrete BaseWorkflow subclass `{decl.class_name}`."
        )
    return workflow_cls


def verify_all_builtin_workflows(
    *,
    workflows_root: Path | None = None,
    include_hygiene: bool = True,
) -> dict[str, WorkflowCheckBundle]:
    """Verify every built-in workflow discovered under `workflows_root` (defaulting to package root)."""
    resolved_workflows_root = (
        workflows_root.expanduser().resolve() if workflows_root is not None else None
    )
    use_external_root = (
        resolved_workflows_root is not None
        and resolved_workflows_root != loader.BUILTIN_WORKFLOWS_ROOT
    )
    discovered = loader.discover_builtin_workflows(resolved_workflows_root)
    prior_no_bytecode = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    synthetic_root: str | None = None
    try:
        if use_external_root:
            assert resolved_workflows_root is not None
            synthetic_root = _mount_external_workflows_root(resolved_workflows_root)
        with tempfile.TemporaryDirectory(prefix="frsi-builtin-check-") as temp_root:
            root = Path(temp_root).resolve()
            bundles: dict[str, WorkflowCheckBundle] = {}
            for workflow_name in sorted(discovered):
                decl = discovered[workflow_name]
                if use_external_root:
                    assert resolved_workflows_root is not None and synthetic_root is not None
                    workflow_cls = _load_external_builtin_workflow_class(
                        resolved_workflows_root,
                        decl,
                        synthetic_root,
                    )
                else:
                    workflow_cls = loader.load_workflow_class(workflow_name)
                bundles[workflow_name] = _verify_loaded_workflow(
                    workflow_cls,
                    workflow_name,
                    root / workflow_name,
                    package_dir_override=decl.package_dir if use_external_root else None,
                    include_hygiene=include_hygiene,
                )
            return bundles
    finally:
        if synthetic_root is not None:
            for key in [
                name
                for name in list(sys.modules)
                if name == synthetic_root or name.startswith(f"{synthetic_root}.")
            ]:
                sys.modules.pop(key, None)
        sys.dont_write_bytecode = prior_no_bytecode


def verify_state_graph(
    graph: StateGraph[Any],
    registered_tools: set[str],
    *,
    prompt_env: Environment | None = None,
) -> list[str]:
    """Verify `StateGraph` reachability, reset-origin liveness, template existence, and exit tools."""
    tag = f"[{graph.name}]"
    issues: list[str] = []
    states = set(graph.specs)
    origins = set(graph.reset_origins)
    reverse_edges: dict[Any, set[Any]] = {state: set() for state in states}

    for state, spec in graph.specs.items():
        if spec.template and prompt_env is not None and prompt_env.loader is not None:
            try:
                prompt_env.loader.get_source(prompt_env, spec.template)
            except TemplateError as error:
                issues.append(
                    f"[{graph.name}::{state}] Missing template `{spec.template}`: {error}"
                )
        if not spec.allowed_next:
            issues.append(f"{tag} Dead-end state `{state}` has empty `allowed_next`.")
        for next_state in spec.allowed_next:
            reverse_edges[next_state].add(state)

    def _walk(seeds: set[Any], neighbors: Callable[[Any], Any]) -> set[Any]:
        visited: set[Any] = set()
        queue: deque[Any] = deque(seeds)
        while queue:
            current = queue.popleft()
            if current not in visited:
                visited.add(current)
                queue.extend(nxt for nxt in neighbors(current) if nxt not in visited)
        return visited

    entry_seeds = {next(iter(graph.specs))}
    reached = _walk(entry_seeds, lambda state: graph.specs[state].allowed_next)
    if unreachable := states - reached:
        issues.append(f"{tag} Unreachable state(s): {sorted(map(str, unreachable))}")
    if trapped := reached - _walk(origins, lambda state: reverse_edges[state]):
        issues.append(
            f"{tag} Livelock trap: {sorted(map(str, trapped))} cannot reach {sorted(map(str, origins))}."
        )

    for state, spec in graph.specs.items():
        if missing_tools := set(spec.exit_tools) - registered_tools:
            issues.append(
                f"{tag} State `{state}` has unregistered exit_tools {sorted(missing_tools)}."
            )
    return issues


def _list_fastmcp_tools(mcp_server: Any) -> list[Any]:
    """Invoke public `mcp_server.list_tools()` cleanly whether or not an asyncio loop is active."""

    def _run_list() -> list[Any]:
        return list(asyncio.run(mcp_server.list_tools()))

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return _run_list()
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(_run_list).result()


def extract_and_lint_mcp_schemas(
    workflow_name: str,
    role_name: str,
    agent: BaseAgent,
) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """Compile live FastMCP tools for `agent` and validate JSON schema invariants via public `list_tools()`."""
    tag = f"[{workflow_name}::{role_name}]"
    runtime_tools = list(agent.agent_runtime.tools)
    issues: list[str] = []
    seen_names: set[str] = set()
    for raw_tool in runtime_tools:
        tool_name = getattr(raw_tool, "__name__", "").strip()
        if not tool_name or tool_name in seen_names:
            issues.append(f"{tag} Invalid or duplicate MCP tool `{tool_name}`.")
        seen_names.add(tool_name)
    if not runtime_tools:
        return {}, issues
    try:
        mcp_server = create_tool_mcp(runtime_tools)
        listed_tools = _list_fastmcp_tools(mcp_server)
    except Exception as error:
        return {}, [*issues, f"{tag} FastMCP compile failed: {error}"]

    schemas: dict[str, dict[str, Any]] = {}
    for tool in listed_tools:
        if not (tool.description or "").strip():
            issues.append(f"{tag} Tool `{tool.name}` lacks description.")
        input_schema = tool.input_schema
        try:
            json.dumps(input_schema)
        except TypeError as error:
            issues.append(f"{tag} Tool `{tool.name}` non-JSON schema: {error}")
            continue
        properties = input_schema.get("properties")
        if not isinstance(properties, Mapping):
            issues.append(f"{tag} Tool `{tool.name}` lacks `properties`.")
            properties = {}
        required_keys = tuple(input_schema.get("required", ()))
        if missing_required := set(required_keys) - set(properties):
            issues.append(f"{tag} Tool `{tool.name}` missing required {sorted(missing_required)}.")
        schemas[tool.name] = {"required": required_keys, "properties": dict(properties)}
    return schemas, issues


def verify_workflow_templates(
    workflow_name: str,
    prompts_dirs: Sequence[Path],
) -> tuple[int, list[str]]:
    """Verify `.j2` syntax, registered filters/tests, recursive links, and top-level `{% block %}` overrides."""
    resolved_dirs = tuple(
        dict.fromkeys(Path(path).resolve() for path in prompts_dirs if Path(path).is_dir())
    )
    if not resolved_dirs:
        return 0, []
    prompt_env = build_prompt_environment(resolved_dirs)
    seen_templates: set[str] = set()
    pending: deque[tuple[str, Path | None]] = deque()
    issues: list[str] = []

    for root in resolved_dirs:
        for template_path in sorted(root.rglob("*.j2")):
            relative_name = template_path.relative_to(root).as_posix()
            if relative_name not in seen_templates:
                seen_templates.add(relative_name)
                pending.append((relative_name, template_path))

    while pending:
        relative_name, template_path = pending.popleft()
        tag = f"[{workflow_name}::{relative_name}]"
        try:
            if template_path is not None:
                source_text = template_path.read_text(encoding="utf-8")
                filename = str(template_path)
            else:
                if prompt_env.loader is None:
                    continue
                source_text, raw_filename, _ = prompt_env.loader.get_source(
                    prompt_env, relative_name
                )
                filename = raw_filename or relative_name
            tree = prompt_env.parse(source_text, name=relative_name, filename=filename)
        except (OSError, TemplateError) as error:
            issues.append(f"{tag} Jinja2 AST syntax error: {error}")
            continue
        issues.extend(
            f"{tag} Unregistered filter `| {filter_node.name}`."
            for filter_node in tree.find_all(jnodes.Filter)
            if filter_node.name not in prompt_env.filters
        )
        issues.extend(
            f"{tag} Unregistered test `is {test_node.name}`."
            for test_node in tree.find_all(jnodes.Test)
            if test_node.name not in prompt_env.tests
        )
        if prompt_env.loader is None:
            continue
        for link in tree.find_all(_TEMPLATE_LINK_NODES):
            target = getattr(link, "template", None)
            if not (isinstance(target, jnodes.Const) and isinstance(target.value, str)) or getattr(
                link, "ignore_missing", False
            ):
                continue
            target_name = target.value
            try:
                prompt_env.loader.get_source(prompt_env, target_name)
            except TemplateError as error:
                issues.append(f"{tag} Broken template ref `{target_name}`: {error}")
                continue
            if target_name not in seen_templates:
                seen_templates.add(target_name)
                pending.append((target_name, None))
            if isinstance(link, jnodes.Extends):
                parent_blocks, cycle_path, chain_errors = _inspect_extends_chain(
                    prompt_env,
                    relative_name,
                    target_name,
                )
                if chain_errors:
                    issues.extend(f"{tag} {err}" for err in chain_errors)
                if cycle_path is not None:
                    issues.append(
                        f"{tag} Cyclic template inheritance detected: {' -> '.join(cycle_path)}."
                    )
                elif not chain_errors:
                    top_level_blocks = {
                        node.name for node in tree.body if isinstance(node, jnodes.Block)
                    }
                    if dead_blocks := (top_level_blocks - parent_blocks):
                        issues.append(
                            f"{tag} Dead block override(s) {sorted(dead_blocks)} in `{target_name}`."
                        )
    return len(seen_templates), list(dict.fromkeys(issues))


def _inspect_extends_chain(
    prompt_env: Environment,
    root_template: str,
    first_parent: str,
) -> tuple[set[str], list[str] | None, list[str]]:
    """Collect inherited block names from `first_parent`, surfacing cyclic or broken ancestors loudly."""
    loader_obj = prompt_env.loader
    if loader_obj is None:
        return set(), None, []
    blocks: set[str] = set()
    visited: set[str] = set()
    cycle: list[str] | None = None
    errors: list[str] = []

    def _walk(current: str, stack: list[str]) -> None:
        nonlocal cycle
        if current in stack:
            if cycle is None:
                cycle = [*stack[stack.index(current) :], current]
            return
        if current in visited:
            return
        visited.add(current)
        next_stack = [*stack, current]
        try:
            source_text = loader_obj.get_source(prompt_env, current)[0]
            parsed = prompt_env.parse(source_text, name=current)
        except TemplateError as error:
            errors.append(f"Broken ancestor template `{current}` in extends chain: {error}")
            return
        blocks.update(block.name for block in parsed.find_all(jnodes.Block))
        for extends_node in parsed.find_all(jnodes.Extends):
            if isinstance(extends_node.template, jnodes.Const) and isinstance(
                extends_node.template.value, str
            ):
                _walk(extends_node.template.value, next_stack)

    _walk(first_parent, [root_template])
    return blocks, cycle, errors


def _resolve_coupled_inner_workflow_spec(
    workflow_cls: type[BaseWorkflow],
    *,
    task_text: str,
    reference_workflow_specs: Sequence[str] = (),
) -> str | None:
    hook = getattr(workflow_cls.resolve_coupled_inner_workflow_spec, "__func__", None)
    base_hook = getattr(BaseWorkflow.resolve_coupled_inner_workflow_spec, "__func__", None)
    if hook is None or hook is base_hook:
        return None
    inner_spec = workflow_cls.resolve_coupled_inner_workflow_spec(
        task_text=task_text,
        reference_workflow_specs=reference_workflow_specs,
    )
    return inner_spec or None


def _collect_recursive_workflow_source_dirs(
    workflow_cls: type[BaseWorkflow],
    *,
    builtins: Mapping[str, Any],
    task_text: str,
    reference_workflow_specs: Sequence[str] = (),
    extra_companion_roles: Sequence[str] = (),
    visited_classes: set[type[BaseWorkflow]] | None = None,
) -> list[Path]:
    """Recursively collect source directories across MRO bases, companion sidecars, and coupled inners."""
    seen = visited_classes if visited_classes is not None else set()
    if workflow_cls in seen:
        return []
    seen.add(workflow_cls)
    collected: list[Path] = []

    for base_cls in inspect.getmro(workflow_cls):
        if base_cls not in (object, BaseWorkflow) and getattr(
            base_cls, "__module__", ""
        ).startswith("forersi.workflows."):
            with suppress(OSError, TypeError):
                if (source_file := inspect.getsourcefile(base_cls)) and Path(
                    source_file
                ).resolve().parent.is_dir():
                    collected.append(Path(source_file).resolve().parent)

    companion_roles = sorted(
        {
            *map(str, getattr(workflow_cls, "companion_role_names", ())),
            *map(str, extra_companion_roles),
        }
    )
    for companion_role in companion_roles:
        sidecar_name = loader.companion_sidecar_workflow_name(companion_role)
        if not sidecar_name or sidecar_name not in builtins:
            continue
        collected.append(builtins[sidecar_name].package_dir.resolve())
        with suppress(Exception):
            sidecar_cls = loader.load_workflow_class(sidecar_name)
            collected.extend(
                _collect_recursive_workflow_source_dirs(
                    sidecar_cls,
                    builtins=builtins,
                    task_text=task_text,
                    reference_workflow_specs=reference_workflow_specs,
                    visited_classes=seen,
                )
            )

    if inner_spec := _resolve_coupled_inner_workflow_spec(
        workflow_cls,
        task_text=task_text,
        reference_workflow_specs=reference_workflow_specs,
    ):
        if inner_spec in builtins:
            collected.append(builtins[inner_spec].package_dir.resolve())
        elif local_dir := loader.resolve_local_workflow_directory(inner_spec):
            collected.append(local_dir.resolve())
        loaded_inner_cls: type[BaseWorkflow] | None = None
        try:
            loaded_inner_cls = loader.load_workflow_class(inner_spec)
            collected.extend(
                _collect_recursive_workflow_source_dirs(
                    loaded_inner_cls,
                    builtins=builtins,
                    task_text=task_text,
                    reference_workflow_specs=reference_workflow_specs,
                    visited_classes=seen,
                )
            )
        except Exception:
            pass
        finally:
            if loaded_inner_cls is not None and loaded_inner_cls.__module__.startswith(
                loader.DYNAMIC_WORKFLOW_PACKAGE_PREFIX
            ):
                loader._remove_package_from_sys_modules(
                    loaded_inner_cls.__module__.split(".", 1)[0]
                )
    return collected


def _close_workflow_sync(workflow_obj: BaseWorkflow) -> None:
    """Synchronously close a static-check `BaseWorkflow` before tearing down its temp directory."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        with suppress(Exception):
            asyncio.run(workflow_obj.close_workflow())
        return

    def _run_close() -> None:
        with suppress(Exception):
            asyncio.run(workflow_obj.close_workflow())

    thread = threading.Thread(target=_run_close, daemon=True)
    thread.start()
    thread.join(timeout=5.0)


def _verify_loaded_workflow(
    workflow_cls: type[BaseWorkflow],
    workflow_spec: str,
    sandbox_root: Path,
    *,
    task_file: Path | None = None,
    skills: Sequence[str] = (),
    knowledge: Sequence[str] = (),
    reference_workflow_specs: Sequence[str] = (),
    package_dir_override: Path | None = None,
    include_hygiene: bool = True,
) -> WorkflowCheckBundle:
    workflow_name = workflow_cls.workflow_name
    outputs_dir = sandbox_root / "outputs"
    cache_dir = sandbox_root / "cache"
    outputs_dir.mkdir(parents=True, exist_ok=True)
    cache_dir.mkdir(parents=True, exist_ok=True)

    user_task_path = (
        task_file.expanduser().resolve()
        if (task_file is not None and task_file.expanduser().is_file())
        else None
    )
    task_text = (
        user_task_path.read_text(encoding="utf-8", errors="replace")
        if user_task_path is not None
        else ""
    )
    effective_task = user_task_path or (sandbox_root / "task.md")
    if not effective_task.exists():
        effective_task.write_text("# Check Task\n", encoding="utf-8")

    builtins = loader.discover_builtin_workflows()
    local_package_dir = (
        package_dir_override.resolve()
        if package_dir_override is not None
        else (
            builtins[workflow_spec].package_dir.resolve()
            if workflow_spec in builtins
            else loader.resolve_local_workflow_directory(workflow_spec)
        )
    )
    package_dir = local_package_dir.resolve() if local_package_dir is not None else None
    single_source_file: Path | None = None
    if package_dir is None:
        with suppress(OSError, TypeError):
            if raw_source_file := inspect.getsourcefile(workflow_cls):
                candidate_file = Path(raw_source_file).resolve()
                if candidate_file.is_file():
                    single_source_file = candidate_file

    violations: list[str] = []

    workflow_obj: BaseWorkflow | None = None
    for reference_names in ((), ("synthetic-ref",)):
        if reference_names:
            synthetic_runtime = outputs_dir / "synthetic-ref" / "runtime"
            synthetic_runtime.mkdir(parents=True, exist_ok=True)
            (synthetic_runtime / "workflow.json").write_text(
                '{"session_name":"synthetic-ref","workflow_name":"task-default","state":"stopped"}\n',
                encoding="utf-8",
            )
        try:
            workflow_config = WorkflowConfig(
                workflow_name=workflow_name,
                task=effective_task,
                references=reference_names,
                skills=tuple(skills),
                knowledge=tuple(knowledge),
            )
            workflow_obj = WorkflowRunner(
                workflow_cls,
                workflow_config,
                f"check-{workflow_name}",
                outputs_dir,
                cache_dir=cache_dir,
            ).workflow
            break
        except ValueError as error:
            if reference_names or "--reference" not in str(error):
                raise
    assert workflow_obj is not None
    try:
        role_schemas: dict[str, dict[str, dict[str, Any]]] = {}
        probe_agent_config = AgentConfig()
        for role_name, role_cls in workflow_obj.agent_roles.items():
            lead_workgroup = (
                getattr(workflow_obj, "lead_workgroup_name", None)
                if getattr(workflow_obj, "lead_role_cls", None) is role_cls
                else None
            )
            if role_name == "Coordinator":
                workgroup = workflow_obj.workgroups.global_workgroup
            elif lead_workgroup:
                workgroup = workflow_obj.workgroups.ensure(str(lead_workgroup))
            else:
                workgroup_name = (
                    "knowledge" if role_name == "Knowledge" else f"{role_snake_name(role_name)}s"
                )
                workgroup = workflow_obj.workgroups.ensure(workgroup_name)
            try:
                agent_instance = role_cls(
                    f"{role_seat_prefix(role_name)}-1",
                    workgroup,
                    probe_agent_config,
                    workflow=workflow_obj,
                )
            except Exception as error:
                violations.append(
                    f"[{workflow_name}::{role_name}] Failed to instantiate `{role_cls.__name__}`: {error}"
                )
                continue
            schemas, issues = extract_and_lint_mcp_schemas(workflow_name, role_name, agent_instance)
            violations.extend(issues)
            role_schemas[role_name] = schemas

        active_prompts_fn = getattr(workflow_obj, "active_prompts_dirs", None)
        raw_prompt_dirs = (
            active_prompts_fn() if callable(active_prompts_fn) else workflow_obj.prompts_dirs
        )
        prompts_dirs = tuple(
            dict.fromkeys(Path(path).resolve() for path in raw_prompt_dirs if Path(path).is_dir())
        )
        if include_hygiene and package_dir is not None and package_dir.is_dir():
            hygiene = check_workflow_hygiene(
                package_dir,
                knowledge_source="builtin",
                skip_template_dirs=prompts_dirs,
            )
            violations.extend(f"[{workflow_name}::hygiene] {item}" for item in hygiene.violations)
        elif include_hygiene and single_source_file is not None:
            hygiene = check_workflow_hygiene(
                single_source_file.parent,
                target_paths=(single_source_file,),
                knowledge_source="builtin",
                skip_template_dirs=prompts_dirs,
            )
            violations.extend(f"[{workflow_name}::hygiene] {item}" for item in hygiene.violations)

        prompt_env = build_prompt_environment(prompts_dirs) if prompts_dirs else None
        if not prompts_dirs and workflow_obj.agent_roles:
            violations.append(
                f"[{workflow_name}] No existing prompt directories configured in `prompts_dirs`."
            )
        elif prompt_env is not None and prompt_env.loader is not None:
            for role_name, role_cls in workflow_obj.agent_roles.items():
                template_dir = getattr(role_cls, "system_template_dir", None) or role_snake_name(
                    role_name
                )
                system_template = f"{template_dir}/system.j2"
                try:
                    prompt_env.loader.get_source(prompt_env, system_template)
                except TemplateError as error:
                    violations.append(
                        f"[{workflow_name}::{role_name}] Missing role system template "
                        f"`{system_template}`: {error}"
                    )
        uses_resident_coordinator = bool(
            getattr(workflow_cls, "uses_resident_coordinator", False)
            and getattr(workflow_obj, "attached_parent", None) is None
        )

        state_graphs: list[StateGraphSummary] = []
        discovery_errors: list[str] = []
        for graph in discover_workflow_state_graphs(
            workflow_cls,
            package_dir,
            workflow_obj=workflow_obj,
            import_errors=discovery_errors,
        ):
            role_candidates = tuple(
                dict.fromkeys(
                    seg.strip().lower()
                    for seg in (graph.name.rpartition("/")[2], graph.name.partition("/")[0])
                    if seg.strip()
                )
            )
            graph_exits = {tool for spec in graph.specs.values() for tool in spec.exit_tools}
            matched_role, matched_tools = next(
                (
                    (name, set(tools))
                    for candidate in role_candidates
                    for name, tools in role_schemas.items()
                    if name.lower() == candidate.replace("-", "").replace("_", "")
                ),
                ("Team", None),
            )
            if matched_tools is None:
                matched_role, matched_tools = next(
                    (
                        (name, set(tools))
                        for name, tools in role_schemas.items()
                        if name != "Coordinator" and graph_exits and graph_exits.issubset(tools)
                    ),
                    ("Team", None),
                )
            if (
                matched_role == "Coordinator" or graph.name.lower().startswith("coordinator/")
            ) and not uses_resident_coordinator:
                continue
            if matched_tools is not None:
                violations.extend(verify_state_graph(graph, matched_tools, prompt_env=prompt_env))
            else:
                non_coord_tools = {
                    tool
                    for role_name, tools in role_schemas.items()
                    if role_name != "Coordinator"
                    for tool in tools
                }
                graph_issues = verify_state_graph(
                    graph,
                    non_coord_tools,
                    prompt_env=prompt_env,
                )
                violations.extend(graph_issues)
                if graph_exits and not any(
                    "unregistered exit_tools" in msg for msg in graph_issues
                ):
                    violations.append(
                        f"[{graph.name}] StateGraph could not be matched to any single non-Coordinator role "
                        f"(exit_tools={sorted(graph_exits)})."
                    )
            steps = tuple(
                (
                    str(state),
                    spec.template or "",
                    tuple(sorted(spec.exit_tools)),
                    tuple(map(str, spec.allowed_next)),
                )
                for state, spec in graph.specs.items()
            )
            state_graphs.append(
                StateGraphSummary(
                    graph_name=graph.name,
                    role_name=matched_role,
                    reset_origins=tuple(map(str, graph.reset_origins)),
                    steps=steps,
                )
            )
        violations.extend(f"[{workflow_name}::state_graph] {err}" for err in discovery_errors)

        templates_checked, template_violations = verify_workflow_templates(
            workflow_name, prompts_dirs
        )
        violations.extend(template_violations)

        source_dirs: list[Path] = (
            [package_dir.resolve()] if (package_dir and package_dir.is_dir()) else []
        )
        source_dirs.extend(
            _collect_recursive_workflow_source_dirs(
                type(workflow_obj),
                builtins=builtins,
                task_text=task_text,
                reference_workflow_specs=reference_workflow_specs,
                extra_companion_roles=tuple(
                    map(str, getattr(workflow_obj, "companion_role_names", ()))
                ),
            )
        )
        source_dirs.extend(prompts_dirs)
        source_dirs.append(Path(__file__).resolve().parents[1] / "standards")

        return WorkflowCheckBundle(
            workflow_spec=workflow_spec,
            workflow_name=workflow_name,
            package_dir=package_dir,
            source_dirs=prune_covered_directories([d for d in source_dirs if d.is_dir()]),
            source_files=(single_source_file,) if single_source_file is not None else (),
            templates_checked=templates_checked,
            mcp_schemas=role_schemas,
            state_graphs=tuple(state_graphs),
            violations=tuple(dict.fromkeys(violations)),
            task_path=user_task_path,
            skills=tuple(skills),
            knowledge=tuple(knowledge),
        )
    finally:
        _close_workflow_sync(workflow_obj)
