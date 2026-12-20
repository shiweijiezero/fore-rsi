# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Workflow-neutral zero-execution contract verification and cognitive check engine."""

from __future__ import annotations

import importlib
import inspect
import json
import re
import sys
import tempfile
from collections import defaultdict, deque
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from jinja2 import TemplateError, meta
from jinja2 import nodes as jnodes

from forersi.agent_runtimes import canonical_harness_name, get_agent_runtime_class
from forersi.agent_runtimes.tool_mcp import create_tool_mcp
from forersi.config import AgentConfig, CanonicalHarness, Config, WorkflowConfig
from forersi.utils.prompt_renderer import build_prompt_environment
from forersi.workflow_runtimes import loader, turn1_briefing
from forersi.workflow_runtimes.agent_scheduler import infer_model_family
from forersi.workflow_runtimes.base_agent import BaseAgent
from forersi.workflow_runtimes.base_workflow import BaseWorkflow
from forersi.workflow_runtimes.hygiene import check_workflow_hygiene
from forersi.workflow_runtimes.state_graph import StateGraph
from forersi.workflow_runtimes.telemetry_header import build_zero_prose_telemetry_header
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

__all__ = [
    "WorkflowCheckBundle",
    "WorkflowCognitiveCheckResult",
    "audit_rendered_prompt_tool_drift",
    "collect_schema_vocabulary",
    "extract_and_lint_mcp_schemas",
    "run_workflow_cognitive_check",
    "verify_all_builtin_workflows",
    "verify_state_graph",
    "verify_workflow_contracts",
    "verify_workflow_templates_ast",
]

TOOL_VERB_PATTERN = (
    r"(?:submit|complete|request|announce|switch|claim|set_experiment|"
    r"track_experiment|return_queued|list_experiments|list_team|send_team|"
    r"create_|promote_|retire_|replace_|steer_|authorize_|resume_workflow|"
    r"stop_workflow|relay_|confirm_|report_no_viable)[a-z0-9_]*"
)
BARE_TOOL_TOKEN_RE = re.compile(rf"`({TOOL_VERB_PATTERN})`")
TOOL_PREFIX_RE = re.compile(rf"^{TOOL_VERB_PATTERN}$")
CALL_TOKEN_RE = re.compile(r"`([a-z][a-z0-9_]{2,})\s*\(([^`]*)\)`")
KWARG_NAME_RE = re.compile(r"\b([a-z][a-z0-9_]*)\s*=")
NESTED_MUSTACHE_RE = re.compile(r"\{\{[^}]*\{\{|\{%[^%]*\{\{")
HTML_COMMENT_JINJA_RE = re.compile(r"<!--[\s\S]*?(?:\{\{|\{%)[\s\S]*?-->")
MODEL_TOKEN_RE = re.compile(
    r"\b(gemini-[a-z0-9.-]+|claude-[a-z0-9.-]+|gpt-[a-z0-9.-]+|o[134]-[a-z0-9.-]+)\b",
    re.IGNORECASE,
)
HARNESS_ORDER: tuple[CanonicalHarness, ...] = ("codex", "claude", "antigravity", "pi")
NATIVE_CLI_TOOLS: frozenset[str] = frozenset({"request_user_input"})


@dataclass(frozen=True, slots=True)
class WorkflowCheckBundle:
    """Layer-1 zero-token contract verification summary and rendered cross-sections."""

    workflow_name: str
    workflow_spec: str
    templates_checked: int
    branches_checked: int
    mcp_tools_checked: int
    violations: tuple[str, ...]
    advisories: tuple[str, ...]
    mcp_schemas: Mapping[str, Mapping[str, Mapping[str, Any]]]
    cross_sections: Mapping[str, str]

    def format_static_report(self) -> str:
        """Render a clear plain-text report of Layer-1 static contract verification."""
        status_word = "FAILED" if self.violations else "PASSED"
        lines = [
            f"Workflow static contract check {status_word}: {self.workflow_name} ({self.workflow_spec})",
            (
                f"Templates verified: {self.templates_checked} "
                f"({self.branches_checked} conditional branches) | "
                f"MCP tools verified: {self.mcp_tools_checked} | "
                f"Cross-sections rendered: {len(self.cross_sections)}"
            ),
        ]
        for heading, entries in (
            ("Violations", self.violations),
            ("Advisories", self.advisories),
        ):
            if not entries:
                continue
            lines.append(f"{heading} ({len(entries)}):")
            for index, entry in enumerate(entries, start=1):
                lines.append(f"  {index}. {entry}")
        return "\n".join(lines)


@dataclass(frozen=True, slots=True)
class WorkflowCognitiveCheckResult:
    """Single-turn heterogeneous cognitive walkthrough, STPA, and pre-mortem output."""

    harness: str
    model: str | None
    output: str
    input_tokens: int
    output_tokens: int


def verify_workflow_contracts(
    workflow_spec: str | Path,
    *,
    task_file: Path | None = None,
    reference_directories: Sequence[Path] = (),
) -> WorkflowCheckBundle:
    """Verify any ForeRSI workflow package inside an isolated read-only sandbox (0 LLM tokens)."""
    canonical_spec = loader.canonicalize_workflow_spec(str(workflow_spec).strip())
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

    reference_names: list[str] = []
    for ref_dir in reference_directories:
        resolved_ref = ref_dir.expanduser().resolve()
        if not resolved_ref.is_dir():
            continue
        symlink_target = outputs_dir / resolved_ref.name
        if not symlink_target.exists():
            symlink_target.symlink_to(resolved_ref)
        reference_names.append(resolved_ref.name)

    if task_file is not None:
        task_path = task_file.expanduser().resolve()
    else:
        task_path = sandbox_root / "task.md"
        task_path.write_text("# Check Task\n\nVerify workflow contracts.\n", encoding="utf-8")

    violations: list[str] = []
    advisories: list[str] = []

    builtin_decl = loader.discover_builtin_workflows().get(workflow_spec)
    if builtin_decl is not None:
        package_dir: Path | None = builtin_decl.package_dir
    else:
        package_dir = loader.resolve_local_workflow_directory(workflow_spec)

    if package_dir is None:
        declared_pkg = getattr(workflow_cls, "workflow_package_dir", None)
        if isinstance(declared_pkg, Path) and declared_pkg.is_dir():
            package_dir = declared_pkg

    if package_dir is None:
        with suppress(OSError, TypeError):
            source_file = inspect.getsourcefile(workflow_cls)
            if source_file:
                package_dir = Path(source_file).resolve().parent

    if package_dir is not None and package_dir.is_dir():
        hygiene_report = check_workflow_hygiene(package_dir, knowledge_source="builtin")
        for item in hygiene_report.violations:
            violations.append(f"[{workflow_name}::hygiene] {item}")

    try:
        workflow_obj = WorkflowRunner(
            workflow_cls,
            WorkflowConfig(
                workflow_name=workflow_name,
                task=task_path,
                references=tuple(reference_names),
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
        workflow_obj = WorkflowRunner(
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
    for graph in state_graphs:
        _, matched_tools = match_role_for_graph(graph, role_schemas)
        if matched_tools is not None:
            violations.extend(verify_state_graph(graph, matched_tools))

    lower_role_schemas = {role.lower(): schemas for role, schemas in role_schemas.items()}
    templates_checked, branches_checked, ast_violations, ast_advisories = (
        verify_workflow_templates_ast(workflow_name, prompts_dirs, lower_role_schemas)
    )
    violations.extend(ast_violations)
    advisories.extend(ast_advisories)

    cross_sections = render_neutral_cross_sections(
        workflow_obj,
        workflow_name,
        task_path,
        prompts_dirs,
        state_graphs,
        role_instances,
        role_schemas,
        violations,
        advisories,
    )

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
    )


def discover_workflow_state_graphs(
    workflow_cls: type[BaseWorkflow],
    package_dir: Path | None,
) -> tuple[StateGraph[Any], ...]:
    """Discover all `StateGraph` instances across `workflow_cls` and base workflow packages."""
    modules = []
    for base_cls in inspect.getmro(workflow_cls):
        if base_cls is object:
            continue
        module = inspect.getmodule(base_cls)
        if module is not None:
            modules.append(module)

    packages = [
        pkg
        for mod in modules
        if (pkg := getattr(mod, "__package__", None) or getattr(mod, "__name__", None))
    ]
    if package_dir is not None and packages and "." in packages[0]:
        for py_file in sorted(package_dir.glob("*.py")):
            if py_file.stem != "__init__":
                with suppress(Exception):
                    importlib.import_module(f"{packages[0]}.{py_file.stem}")

    found_by_id: dict[int, StateGraph[Any]] = {}
    prefixes = tuple(f"{pkg}." for pkg in packages)
    for mod_name, module in list(sys.modules.items()):
        if module is None:
            continue
        in_scope = (
            module in modules
            or mod_name in packages
            or (bool(prefixes) and mod_name.startswith(prefixes))
        )
        if not in_scope:
            continue
        for _, member_val in inspect.getmembers(module):
            if isinstance(member_val, StateGraph):
                found_by_id[id(member_val)] = member_val
    return tuple(found_by_id.values())


def verify_state_graph(
    graph: StateGraph[Any],
    registered_tools: set[str],
    *,
    allow_helper_submit_tools: set[str] | None = None,
) -> list[str]:
    """Check WF-net reachability, Microsoft P hot-to-cold liveness, and MCP exit-tool parity."""
    findings: list[str] = []
    states = set(graph.specs)
    origins = set(graph.reset_origins)
    in_degree = dict.fromkeys(states, 0)
    reverse_edges: dict[Any, set[Any]] = {state: set() for state in states}

    for state, spec in graph.specs.items():
        if not spec.allowed_next:
            findings.append(f"[{graph.name}] Dead-end state `{state}` has empty `allowed_next`.")
        for next_state in spec.allowed_next:
            reverse_edges[next_state].add(state)
            if next_state != state:
                in_degree[next_state] += 1

    def walk_reachable(seeds: set[Any], neighbors_fn: Callable[[Any], Any]) -> set[Any]:
        visited: set[Any] = set()
        queue: deque[Any] = deque(seeds)
        while queue:
            current = queue.popleft()
            if current in visited:
                continue
            visited.add(current)
            for neighbor in neighbors_fn(current):
                if neighbor not in visited:
                    queue.append(neighbor)
        return visited

    entry_seeds = (
        origins
        | {next(iter(graph.specs))}
        | {state for state, deg in in_degree.items() if deg == 0}
    )
    reached = walk_reachable(entry_seeds, lambda state: graph.specs[state].allowed_next)
    dead_states = states - reached
    if dead_states:
        findings.append(
            f"[{graph.name}] Dead or unreachable state(s): {sorted(str(s) for s in dead_states)}"
        )

    can_reach_origin = walk_reachable(origins, lambda state: reverse_edges[state])
    trapped_states = reached - can_reach_origin
    if trapped_states:
        findings.append(
            f"[{graph.name}] Livelock trap: hot state(s) "
            f"{sorted(str(s) for s in trapped_states)} cannot reach reset_origins "
            f"{sorted(str(o) for o in origins)}."
        )

    all_exit_tools = {tool for spec in graph.specs.values() for tool in spec.exit_tools}
    for state, spec in graph.specs.items():
        missing_tools = set(spec.exit_tools) - registered_tools
        if missing_tools:
            findings.append(
                f"[{graph.name}] State `{state}` has unregistered exit_tools {sorted(missing_tools)}."
            )

    allowed_helpers = allow_helper_submit_tools or set()
    orphan_submit_tools = {
        tool
        for tool in registered_tools
        if tool.startswith(("submit_", "complete_"))
        and tool not in all_exit_tools
        and tool not in allowed_helpers
    }
    if orphan_submit_tools:
        findings.append(
            f"[{graph.name}] Orphan submit MCP tool(s) unbound in StateGraph: {sorted(orphan_submit_tools)}"
        )
    return findings


def match_role_for_graph(
    graph: StateGraph[Any],
    role_schemas: Mapping[str, Mapping[str, Any]],
) -> tuple[str, set[str] | None]:
    """Match a `StateGraph` by `<wf>/<role>` name or exit tools to its owning role."""
    role_suffix = graph.name.rpartition("/")[2].strip().lower()
    for role_name, tools in role_schemas.items():
        if role_name.lower() == role_suffix:
            return role_name, set(tools)

    exit_tools = {tool for spec in graph.specs.values() for tool in spec.exit_tools}
    for role_name, tools in role_schemas.items():
        if role_name != "Coordinator" and exit_tools and exit_tools.issubset(tools):
            return role_name, set(tools)
    return "Team", None


def extract_and_lint_mcp_schemas(
    workflow_name: str,
    role_name: str,
    agent_instance: BaseAgent,
) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """Extract live FastMCP JSON schemas and verify descriptions, required keys, and JSON safety."""
    mcp_server = create_tool_mcp(agent_instance.agent_runtime.tools)
    schemas: dict[str, dict[str, Any]] = {}
    issues: list[str] = []
    tool_manager = getattr(mcp_server, "_tool_manager", None)
    registered_tools = tool_manager.list_tools() if tool_manager is not None else ()

    for tool in registered_tools:
        description = (tool.description or "").strip()
        if not description:
            issues.append(
                f"[{workflow_name}::{role_name}] MCP tool `{tool.name}` has empty description."
            )
        try:
            json.dumps(tool.parameters)
        except TypeError as err:
            issues.append(
                f"[{workflow_name}::{role_name}] Tool `{tool.name}` schema non-JSON: {err}"
            )

        raw_props = tool.parameters.get("properties")
        if isinstance(raw_props, Mapping):
            properties = raw_props
        else:
            properties = {}
            issues.append(f"[{workflow_name}::{role_name}] Tool `{tool.name}` lacks `properties`.")

        required_keys = tool.parameters.get("required", [])
        for param_name, param_schema in properties.items():
            if not isinstance(param_schema, Mapping):
                issues.append(
                    f"[{workflow_name}::{role_name}] Tool `{tool.name}` param `{param_name}` empty schema."
                )
                continue
            has_text = bool(
                str(param_schema.get("description") or param_schema.get("title") or "").strip()
            )
            has_shape = bool(
                param_schema.get("type") or param_schema.get("anyOf") or param_schema.get("$ref")
            )
            if not (has_text or has_shape):
                issues.append(
                    f"[{workflow_name}::{role_name}] Tool `{tool.name}` param `{param_name}` empty schema."
                )

        missing_required = set(required_keys) - set(properties)
        if missing_required:
            issues.append(
                f"[{workflow_name}::{role_name}] Tool `{tool.name}` required {sorted(missing_required)} missing."
            )

        schemas[tool.name] = {
            "description": description.splitlines()[0] if description else "",
            "parameters": tool.parameters,
            "required": list(required_keys),
            "properties": sorted(properties.keys()),
        }
    return schemas, issues


def collect_schema_vocabulary(
    role_schemas: Mapping[str, Mapping[str, Any]],
    all_role_schemas: Mapping[str, Mapping[str, Mapping[str, Any]]] | None = None,
) -> tuple[set[str], set[str]]:
    """Collect parameter names and JSON Schema `enum`/`const` strings across MCP tool schemas."""
    param_names: set[str] = set()
    enum_values: set[str] = set()

    def walk_schema(node: Any) -> None:
        if not isinstance(node, Mapping):
            return
        for enum_item in node.get("enum", ()):
            if isinstance(enum_item, str):
                enum_values.add(enum_item)
        const_val = node.get("const")
        if isinstance(const_val, str):
            enum_values.add(const_val)

        raw_props = node.get("properties")
        if isinstance(raw_props, Mapping):
            for prop_key, sub_node in raw_props.items():
                param_names.add(str(prop_key))
                walk_schema(sub_node)

        for container_key in ("items", "additionalProperties", "$defs"):
            container = node.get(container_key)
            if isinstance(container, Mapping):
                sub_nodes = container.values() if container_key == "$defs" else (container,)
                for sub_node in sub_nodes:
                    walk_schema(sub_node)

        for union_key in ("anyOf", "oneOf", "allOf"):
            variants = node.get(union_key)
            if isinstance(variants, Sequence) and not isinstance(variants, (str, bytes)):
                for sub_node in variants:
                    walk_schema(sub_node)

    peer_schema_maps = (role_schemas, *(all_role_schemas or {}).values())
    for schema_map in peer_schema_maps:
        for tool_meta in schema_map.values():
            if schema_map is role_schemas:
                param_names.update(tool_meta.get("properties", ()))
            walk_schema(tool_meta.get("parameters"))
    return param_names, enum_values


def collect_template_chain_asts(
    env: Any,
    template_name: str,
    visited: set[str] | None = None,
) -> list[jnodes.Template]:
    """Parse `template_name` plus transitive `{% extends %}` and `{% include %}` ASTs."""
    seen = set() if visited is None else visited
    if template_name in seen or env.loader is None:
        return []
    seen.add(template_name)
    source_text = env.loader.get_source(env, template_name)[0]
    tree = env.parse(source_text, name=template_name)
    asts = [tree]
    for node in tree.find_all((jnodes.Extends, jnodes.Include)):
        if isinstance(node.template, jnodes.Const) and isinstance(node.template.value, str):
            with suppress(TemplateError):
                asts.extend(collect_template_chain_asts(env, node.template.value, seen))
    return asts


def verify_workflow_templates_ast(
    workflow_name: str,
    prompts_dirs: Sequence[Path],
    role_tool_map: Mapping[str, Mapping[str, Mapping[str, Any]]],
) -> tuple[int, int, list[str], list[str]]:
    """Parse all `.j2` templates across every branch and check inheritance blocks and tool drift."""
    violations: list[str] = []
    advisories: list[str] = []
    seen_templates: set[str] = set()
    branch_count = 0

    resolved_dirs = tuple(Path(p).resolve() for p in prompts_dirs if Path(p).is_dir())
    if not resolved_dirs:
        return 0, 0, violations, advisories

    env = build_prompt_environment(resolved_dirs)
    for root in resolved_dirs:
        for j2_path in sorted(root.rglob("*.j2")):
            rel_name = j2_path.relative_to(root).as_posix()
            if rel_name in seen_templates:
                continue
            seen_templates.add(rel_name)
            raw_text = j2_path.read_text(encoding="utf-8")

            if NESTED_MUSTACHE_RE.search(raw_text):
                violations.append(
                    f"[{workflow_name}::{rel_name}] Nested Jinja delimiter inside directive."
                )
            if HTML_COMMENT_JINJA_RE.search(raw_text):
                violations.append(
                    f"[{workflow_name}::{rel_name}] HTML comment wraps active Jinja directive."
                )
            try:
                tree = env.parse(raw_text, name=rel_name, filename=str(j2_path))
            except TemplateError as err:
                violations.append(f"[{workflow_name}::{rel_name}] Jinja2 AST syntax error: {err}")
                continue

            for if_node in tree.find_all(jnodes.If):
                branch_count += 1 + len(if_node.elif_) + int(bool(if_node.else_))
            for filter_node in tree.find_all(jnodes.Filter):
                if filter_node.name not in env.filters:
                    violations.append(
                        f"[{workflow_name}::{rel_name}] Unregistered filter `| {filter_node.name}`."
                    )
            for test_node in tree.find_all(jnodes.Test):
                if test_node.name not in env.tests:
                    violations.append(
                        f"[{workflow_name}::{rel_name}] Unregistered test `is {test_node.name}`."
                    )

            if env.loader is not None:
                for ext_node in tree.find_all(jnodes.Extends):
                    if not (
                        isinstance(ext_node.template, jnodes.Const)
                        and isinstance(ext_node.template.value, str)
                    ):
                        continue
                    parent_tpl = ext_node.template.value
                    try:
                        parent_asts = collect_template_chain_asts(env, parent_tpl)
                        parent_blocks = {
                            blk.name
                            for parent_ast in parent_asts
                            for blk in parent_ast.find_all(jnodes.Block)
                        }
                        child_blocks = {blk.name for blk in tree.find_all(jnodes.Block)}
                        dead_blocks = child_blocks - parent_blocks
                        if dead_blocks:
                            violations.append(
                                f"[{workflow_name}::{rel_name}] Dead block override(s) "
                                f"{sorted(dead_blocks)} missing in `{parent_tpl}`."
                            )
                    except TemplateError as err:
                        violations.append(
                            f"[{workflow_name}::{rel_name}] Broken `extends '{parent_tpl}'`: {err}"
                        )

                for inc_node in tree.find_all(jnodes.Include):
                    if not (
                        isinstance(inc_node.template, jnodes.Const)
                        and isinstance(inc_node.template.value, str)
                        and not inc_node.ignore_missing
                    ):
                        continue
                    inc_target = inc_node.template.value
                    with suppress(TemplateError):
                        env.loader.get_source(env, inc_target)
                        continue
                    violations.append(
                        f"[{workflow_name}::{rel_name}] Broken `include '{inc_target}'`."
                    )

            role_prefix = rel_name.split("/", 1)[0] if "/" in rel_name else ""
            role_schemas = role_tool_map.get(role_prefix)
            if role_schemas is not None:
                static_literal_text = "\n".join(
                    data_node.data for data_node in tree.find_all(jnodes.TemplateData)
                )
                drift_violations, drift_advisories = audit_rendered_prompt_tool_drift(
                    f"{workflow_name}::AST({rel_name})",
                    static_literal_text,
                    role_schemas,
                    workflow_all_role_schemas=role_tool_map,
                )
                violations.extend(drift_violations)
                advisories.extend(drift_advisories)

    return (
        len(seen_templates),
        branch_count,
        list(dict.fromkeys(violations)),
        list(dict.fromkeys(advisories)),
    )


def audit_rendered_prompt_tool_drift(
    label: str,
    rendered_text: str,
    role_schemas: Mapping[str, Mapping[str, Any]],
    *,
    workflow_all_role_schemas: Mapping[str, Mapping[str, Mapping[str, Any]]] | None = None,
) -> tuple[list[str], list[str]]:
    """Cross-check MCP tool names and keyword arguments in `rendered_text` against `role_schemas`."""
    violations: list[str] = []
    advisories: list[str] = []
    known_tools = set(role_schemas)
    params, enums = collect_schema_vocabulary(role_schemas, workflow_all_role_schemas)
    known_tokens = known_tools | params | enums | NATIVE_CLI_TOOLS

    for match in BARE_TOOL_TOKEN_RE.finditer(rendered_text):
        token = match.group(1)
        if token not in known_tokens:
            violations.append(
                f"[{label}] Instructs calling `{token}`, absent from {sorted(known_tools)}."
            )

    for match in CALL_TOKEN_RE.finditer(rendered_text):
        tool_name = match.group(1)
        arg_text = match.group(2)
        if tool_name not in known_tools:
            if TOOL_PREFIX_RE.match(tool_name) and tool_name not in known_tokens:
                violations.append(
                    f"[{label}] Call `{tool_name}(...)` references unregistered tool ({sorted(known_tools)})."
                )
            continue

        allowed_kwargs = set(role_schemas[tool_name].get("properties", ()))
        used_kwargs = set(KWARG_NAME_RE.findall(arg_text))
        unknown_kwargs = used_kwargs - allowed_kwargs
        if unknown_kwargs:
            violations.append(
                f"[{label}] Call `{tool_name}(...)` passes undeclared param(s) {sorted(unknown_kwargs)}."
            )
        if "..." not in arg_text and arg_text.count("=") >= 5:
            omitted_kwargs = allowed_kwargs - used_kwargs
            if omitted_kwargs:
                advisories.append(
                    f"[{label}] Signature `{tool_name}(...)` omits optional param(s) {sorted(omitted_kwargs)}."
                )

    return list(dict.fromkeys(violations)), list(dict.fromkeys(advisories))


def render_neutral_cross_sections(
    workflow_obj: BaseWorkflow,
    workflow_name: str,
    task_path: Path,
    prompts_dirs: Sequence[Path],
    state_graphs: Sequence[StateGraph[Any]],
    role_instances: Mapping[str, BaseAgent],
    role_schemas: Mapping[str, Mapping[str, Mapping[str, Any]]],
    violations: list[str],
    advisories: list[str],
) -> dict[str, str]:
    """Render `M0..M3` cross-sections purely via workflow defaults and AST variable probing."""
    sections: dict[str, str] = {}
    all_workflow_tools = {
        tool_name: schema
        for tools_map in role_schemas.values()
        for tool_name, schema in tools_map.items()
    }

    def record_section(
        role: str,
        title: str,
        text: str,
        *,
        audit_text: str | None = None,
        shared: bool = False,
    ) -> None:
        sections[title] = text
        schemas = all_workflow_tools if shared else role_schemas.get(role)
        target_text = text if audit_text is None else audit_text
        if schemas is not None and target_text.strip():
            drift_v, drift_a = audit_rendered_prompt_tool_drift(
                f"{workflow_name}::{title}",
                target_text,
                schemas,
                workflow_all_role_schemas=role_schemas,
            )
            violations.extend(drift_v)
            advisories.extend(drift_a)

    env = build_prompt_environment(prompts_dirs) if prompts_dirs else None
    render_role_fn = getattr(workflow_obj, "render_role_prompt", None)
    common_system_text = ""

    if env is not None and env.loader is not None:
        with suppress(TemplateError):
            if callable(render_role_fn):
                rendered_common = render_role_fn("common/system.j2")
            else:
                rendered_common = env.get_template("common/system.j2").render(
                    workflow_name=workflow_name
                )
            common_system_text = str(rendered_common).strip()
            record_section("common", "Team :: COMMON_SYSTEM (M0)", common_system_text, shared=True)

    for role_name, agent in role_instances.items():
        if not (agent.system_prompt and agent.system_prompt.strip()):
            continue
        role_only_prompt = (
            agent.system_prompt.replace(common_system_text, "").strip()
            if common_system_text
            else agent.system_prompt
        )
        record_section(
            role_name,
            f"{role_name} :: SYSTEM (M0)",
            agent.system_prompt,
            audit_text=role_only_prompt,
        )

    if env is not None:
        rendered_templates: set[str] = set()
        extended_parents: set[str] = set()
        role_by_prefix = {role.lower(): role for role in role_schemas}

        for root in prompts_dirs:
            for j2_path in root.rglob("*.j2"):
                with suppress(TemplateError):
                    rel_name = j2_path.relative_to(root).as_posix()
                    parsed_tree = env.parse(j2_path.read_text(encoding="utf-8"), name=rel_name)
                    for ext_node in parsed_tree.find_all(jnodes.Extends):
                        if isinstance(ext_node.template, jnodes.Const) and isinstance(
                            ext_node.template.value, str
                        ):
                            extended_parents.add(ext_node.template.value)

        for graph in state_graphs:
            owning_role = match_role_for_graph(graph, role_schemas)[0]
            total_specs = len(graph.specs)
            for idx, step_spec in enumerate(graph.specs.values()):
                if not step_spec.template:
                    continue
                milestone = "M0" if idx == 0 else ("M2" if idx >= total_specs - 2 else "M1")
                title = f"{owning_role} :: {step_spec.state} ({milestone})"
                try:
                    rendered_step = render_ast_probed(
                        env,
                        step_spec.template,
                        workflow_obj,
                        task_path,
                        role_schemas.get(owning_role, {}),
                        tuple(sorted(step_spec.exit_tools)),
                    )
                    record_section(owning_role, title, rendered_step)
                    rendered_templates.add(step_spec.template)
                except (TemplateError, TypeError, AttributeError, ValueError) as err:
                    violations.append(f"[{workflow_name}::{title}] {err}")

        for root in prompts_dirs:
            for j2_path in sorted(root.rglob("*.j2")):
                rel_name = j2_path.relative_to(root).as_posix()
                if rel_name in (rendered_templates | extended_parents):
                    continue
                if rel_name.startswith(("common/", "principles/")) or rel_name.endswith(
                    "/system.j2"
                ):
                    continue
                owning_role = role_by_prefix.get(rel_name.split("/", 1)[0])
                if owning_role is None:
                    continue
                milestone = "M0" if "parse_task" in rel_name else "M1"
                title = f"{owning_role} :: {Path(rel_name).stem.upper()} ({milestone})"
                try:
                    rendered_extra = render_ast_probed(
                        env,
                        rel_name,
                        workflow_obj,
                        task_path,
                        role_schemas.get(owning_role, {}),
                    )
                    record_section(owning_role, title, rendered_extra)
                    rendered_templates.add(rel_name)
                except (TemplateError, TypeError, AttributeError, ValueError) as err:
                    advisories.append(
                        f"[{workflow_name}::{rel_name}] AST-probed render skipped: {err}"
                    )

    lead_agent = next(
        (agent for name, agent in role_instances.items() if name != "Coordinator"),
        next(iter(role_instances.values()), None),
    )
    sample_briefing = turn1_briefing.Turn1Briefing(
        kind="kick",
        attribution_categories=("workflow_contract_defect",),
        clarified_stage_goal="Verify Turn1Briefing rendering.",
        applicable_principles=("Read primary evidence directly on disk.",),
        invariants_and_acceptance=("Preserve invariants.",),
        verified_code_and_env_facts=(
            turn1_briefing.VerifiedFact(
                source=str(workflow_obj.session_directory),
                fact="Sandbox verified.",
            ),
        ),
        falsified_dead_ends=(
            turn1_briefing.DeadEndAutopsy(
                attempted_route="Unverified shortcut",
                physical_falsification="Blocked.",
            ),
        ),
    )
    role_tag = lead_agent.role_name if lead_agent is not None else "Team"
    record_section(
        role_tag,
        "Oversight :: Zero-Prose Telemetry Header (M3)",
        build_zero_prose_telemetry_header(workflow_obj.session_directory),
        shared=True,
    )
    handoff_sections = workflow_obj.handoff_sections(lead_agent) if lead_agent else ()
    reanchor_paths = workflow_obj.compaction_reanchor_paths(lead_agent) if lead_agent else ()
    record_section(
        role_tag,
        "Oversight :: Turn1Briefing (M3)",
        turn1_briefing.render_turn1_briefing_markdown(
            "[De-poisoned Turn-1 respawn]",
            handoff_sections,
            reanchor_paths,
            briefing=sample_briefing,
        ),
        shared=True,
    )
    return sections


def render_ast_probed(
    env: Any,
    template_rel: str,
    workflow_obj: BaseWorkflow,
    task_path: Path,
    role_schemas: Mapping[str, Any],
    preferred_tools: tuple[str, ...] = (),
) -> str:
    """Synthesize neutral JSON/callable context from Jinja2 AST chains and render `template_rel`."""
    chain = collect_template_chain_asts(env, template_rel)
    undeclared: set[str] = set().union(*(meta.find_undeclared_variables(tree) for tree in chain))

    loop_attrs: dict[str, set[str]] = {}
    loop_tuples: dict[str, int] = {}
    numeric_vars: set[str] = set()
    string_vars: set[str] = set()
    filter_defaults: dict[str, Any] = {}
    method_calls: set[tuple[str, str, bool]] = set()
    attr_map: dict[str, dict[str, Any]] = defaultdict(lambda: defaultdict(lambda: "sample"))

    for tree in chain:
        for call_node in tree.find_all(jnodes.Call):
            if isinstance(call_node.node, jnodes.Getattr) and isinstance(
                call_node.node.node, jnodes.Name
            ):
                is_iterated = any(
                    isinstance(for_node.iter, jnodes.Call) and for_node.iter is call_node
                    for for_node in tree.find_all(jnodes.For)
                )
                method_calls.add((call_node.node.node.name, call_node.node.attr, is_iterated))

        for for_node in tree.find_all(jnodes.For):
            if isinstance(for_node.iter, jnodes.Getattr) and isinstance(
                for_node.iter.node, jnodes.Name
            ):
                target_name = (
                    for_node.target.name if isinstance(for_node.target, jnodes.Name) else None
                )
                sub_attrs = {
                    sub.attr
                    for sub in tree.find_all(jnodes.Getattr)
                    if target_name
                    and isinstance(sub.node, jnodes.Name)
                    and sub.node.name == target_name
                }
                if sub_attrs:
                    row_sample: dict[str, Any] = {}
                    for attr in sub_attrs:
                        if attr == "metric":
                            row_sample[attr] = "score"
                        elif attr == "direction":
                            row_sample[attr] = "higher"
                        elif attr in {"value", "expected_value"}:
                            row_sample[attr] = 1
                        else:
                            row_sample[attr] = "sample"
                    attr_map[for_node.iter.node.name][for_node.iter.attr] = [row_sample]
                else:
                    attr_map[for_node.iter.node.name][for_node.iter.attr] = ["sample"]
            elif isinstance(for_node.iter, jnodes.Name):
                if isinstance(for_node.target, jnodes.Tuple):
                    loop_tuples[for_node.iter.name] = len(for_node.target.items)
                elif isinstance(for_node.target, jnodes.Name):
                    target_name = for_node.target.name
                    direct_attrs = {
                        sub.attr
                        for sub in tree.find_all(jnodes.Getattr)
                        if isinstance(sub.node, jnodes.Name) and sub.node.name == target_name
                    }
                    nested_attrs = {
                        f"{sub.node.attr}.{sub.attr}"
                        for sub in tree.find_all(jnodes.Getattr)
                        if isinstance(sub.node, jnodes.Getattr)
                        and isinstance(sub.node.node, jnodes.Name)
                        and sub.node.node.name == target_name
                    }
                    loop_attrs[for_node.iter.name] = direct_attrs | nested_attrs

        for node in tree.find_all((jnodes.Getattr, jnodes.Filter, jnodes.Mod, jnodes.Compare)):
            if isinstance(node, jnodes.Getattr):
                parts: list[str] = []
                cursor_node: Any = node
                while isinstance(cursor_node, jnodes.Getattr):
                    parts.append(cursor_node.attr)
                    cursor_node = cursor_node.node
                if isinstance(cursor_node, jnodes.Name):
                    full_chain = [cursor_node.name, *reversed(parts)]
                    cursor_map: dict[str, Any] = attr_map[cursor_node.name]
                    for part in full_chain[1:-1]:
                        if not isinstance(cursor_map.get(part), dict):
                            cursor_map[part] = defaultdict(lambda: "sample")
                        cursor_map = cursor_map[part]
                    leaf = full_chain[-1]
                    if leaf in {"cost", "budget", "line", "revision", "number"}:
                        leaf_default: Any = 1
                    elif leaf.endswith(("_ids", "_files", "_paths")):
                        leaf_default = ["0"]
                    else:
                        leaf_default = "sample"
                    cursor_map.setdefault(leaf, leaf_default)
            elif isinstance(node, jnodes.Filter) and isinstance(node.node, jnodes.Name):
                var_name = node.node.name
                if node.name == "default" and node.args and isinstance(node.args[0], jnodes.Const):
                    filter_defaults.setdefault(var_name, node.args[0].value)
                    if isinstance(node.args[0].value, (int, float)):
                        numeric_vars.add(var_name)
                elif node.name in {"round", "int", "float", "abs"}:
                    numeric_vars.add(var_name)
                elif node.name == "join":
                    loop_attrs.setdefault(var_name, set())
            elif (
                isinstance(node, jnodes.Compare)
                and isinstance(node.expr, jnodes.Name)
                and any(
                    isinstance(op.expr, jnodes.Const) and isinstance(op.expr.value, (int, float))
                    for op in node.ops
                )
            ):
                numeric_vars.add(node.expr.name)
            elif isinstance(node, jnodes.Mod) and isinstance(node.right, jnodes.Name):
                string_vars.add(node.right.name)

    def make_sample_method(is_iterable: bool, owner_dict: Mapping[str, Any]) -> Callable[..., Any]:
        def sample_method(*_args: Any, **_kwargs: Any) -> Any:
            if is_iterable:
                return ["sample"]
            snapshot = {key: val for key, val in owner_dict.items() if not callable(val)}
            return defaultdict(lambda: ["score"], snapshot)

        return sample_method

    for owner, method_name, is_iterable in method_calls:
        owner_dict = attr_map[owner]
        owner_dict[method_name] = make_sample_method(is_iterable, owner_dict)

    sorted_tools = sorted(role_schemas)
    primary_preferred = next(
        (
            tool
            for tool in preferred_tools
            if tool.startswith(("complete_", "adopt_", "prepare_", "submit_"))
        ),
        None,
    )
    fallback_submit = next(
        (tool for tool in sorted_tools if tool.startswith("submit_")),
        "submit_action",
    )
    submission_tool = primary_preferred or (
        preferred_tools[0] if preferred_tools else fallback_submit
    )

    defaults: dict[str, Any] = {
        "task_file": task_path,
        "startup_task_file": task_path,
        "revision": 1,
        "repository_root": str(workflow_obj.session_directory),
        "session_directory": workflow_obj.session_directory,
        "shared_directory": workflow_obj.shared_directory,
        "workspaces_directory": getattr(
            workflow_obj,
            "workspaces_directory",
            workflow_obj.session_directory / "workspaces",
        ),
        "output_directory": workflow_obj.session_directory.parent,
        "allow_remote_pr_actions": False,
        "tool": submission_tool,
        "step_tool": submission_tool,
        "exploration_id": "0",
    }

    context: dict[str, Any] = {}
    for var_name in undeclared:
        if var_name in defaults:
            context[var_name] = defaults[var_name]
        elif var_name in {"knowledge_base", "shared_cache"} and hasattr(workflow_obj, var_name):
            context[var_name] = getattr(workflow_obj, var_name)
        elif var_name in filter_defaults and isinstance(
            filter_defaults[var_name], (str, int, float, bool)
        ):
            context[var_name] = filter_defaults[var_name]
        elif var_name.endswith("_tool"):
            prefix = var_name.removesuffix("_tool")
            matched_tool = next(
                (tool for tool in sorted_tools if tool.startswith(f"{prefix}_")),
                next((tool for tool in sorted_tools if prefix in tool), submission_tool),
            )
            context[var_name] = matched_tool
        elif var_name in loop_tuples:
            tuple_width = loop_tuples[var_name]
            context[var_name] = [tuple("sample" for _ in range(tuple_width))]
        elif var_name in loop_attrs:
            entry_obj: dict[str, Any] = {}
            ordered_paths = sorted(loop_attrs[var_name], key=lambda item: ("." not in item, item))
            for attr_path in ordered_paths:
                if "." in attr_path:
                    top_key, sub_key = attr_path.split(".", 1)
                    if not isinstance(entry_obj.get(top_key), dict):
                        entry_obj[top_key] = defaultdict(lambda: "sample")
                    entry_obj[top_key][sub_key] = "item"
                else:
                    sample_val: Any = ["module.py"] if attr_path == "target_modules" else "item"
                    entry_obj.setdefault(attr_path, sample_val)
            context[var_name] = [entry_obj] if entry_obj else ["sample"]
        elif var_name in attr_map:
            context[var_name] = attr_map[var_name]
        elif var_name in numeric_vars:
            context[var_name] = 1
        elif var_name in string_vars or var_name.endswith(
            ("_path", "_headline", "_id", "mode", "scope")
        ):
            context[var_name] = "sample"
        else:
            context[var_name] = []

    render_fn = getattr(workflow_obj, "render_role_prompt", None)
    if callable(render_fn):
        return str(render_fn(template_rel, context))
    return str(env.get_template(template_rel).render(context))


async def run_workflow_cognitive_check(
    bundle: WorkflowCheckBundle,
    *,
    config: Config,
    reference_directories: Sequence[Path] = (),
    timeout_seconds: float = 300.0,
) -> WorkflowCognitiveCheckResult:
    """Run Layer-2 heterogeneous cognitive walkthrough, STPA, and pre-mortem check."""
    task_file = config.workflow.task
    primary_family: str | None = None
    if task_file is not None and task_file.is_file():
        task_text = task_file.read_text(encoding="utf-8", errors="replace")
        for match in MODEL_TOKEN_RE.finditer(task_text):
            family = infer_model_family("", match.group(1))
            if family != "unknown":
                primary_family = family
                break
    elif config.workflow.entry_model or config.workflow.harness:
        inferred = infer_model_family(
            config.workflow.harness_or_default,
            config.workflow.entry_model,
        )
        primary_family = None if inferred == "unknown" else inferred

    raw_model = config.workflow.entry_model
    clean_model = raw_model.strip() if raw_model and raw_model.strip() else None

    if config.workflow.harness is not None:
        harness = canonical_harness_name(config.workflow.harness)
        if not await get_agent_runtime_class(harness).can_open_standby(model=clean_model):
            raise RuntimeError(f"Harness {harness!r} is not installed or signed in on this host.")
    else:
        available_harnesses: list[tuple[int, CanonicalHarness]] = []
        for candidate in HARNESS_ORDER:
            runtime_cls = get_agent_runtime_class(candidate)
            if not runtime_cls.supports_ephemeral_subagent:
                continue
            if not await runtime_cls.can_open_standby(model=clean_model):
                continue
            same_family_penalty = (
                1
                if (primary_family and infer_model_family(candidate, clean_model) == primary_family)
                else 0
            )
            available_harnesses.append((same_family_penalty, candidate))
        if not available_harnesses:
            raise RuntimeError(
                "No signed-in ForeRSI CLI harness available; pass `--static-only` for 0-token checks."
            )
        available_harnesses.sort(key=lambda item: item[0])
        harness = available_harnesses[0][1]

    def format_numbered_excerpt(path: Path, line_limit: int) -> str:
        raw_lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        numbered = [f"{idx:4d}: {line}" for idx, line in enumerate(raw_lines[:line_limit], start=1)]
        if len(raw_lines) > line_limit:
            numbered.append(f"... ({len(raw_lines) - line_limit} more lines)")
        return "\n".join(numbered)

    signature_lines = ["## Live Role MCP Tool Signatures"]
    for role_name, tools_map in bundle.mcp_schemas.items():
        signature_lines.append(f"### Role `{role_name}`")
        for tool_name, tool_meta in sorted(tools_map.items()):
            required_set = set(tool_meta.get("required", ()))
            formatted_params = ", ".join(
                f"{param}*" if param in required_set else param
                for param in tool_meta.get("properties", ())
            )
            signature_lines.append(
                f"- `{tool_name}({formatted_params})`: {tool_meta.get('description', '')}"
            )

    referenced_script_blocks: list[str] = []
    for ref_dir in reference_directories:
        shared_dir = ref_dir.expanduser().resolve() / "shared"
        if not shared_dir.is_dir():
            continue
        shared_files = sorted(
            file_path
            for file_path in shared_dir.rglob("*")
            if file_path.is_file() and file_path.suffix in {".py", ".sh", ".md"}
        )
        for script_path in shared_files[:6]:
            referenced_script_blocks.append(
                f"### Referenced script `{script_path}`\n"
                f"```text\n{format_numbered_excerpt(script_path, 140)}\n```"
            )

    rendered_cross_section_blocks: list[str] = []
    for section_title, section_body in bundle.cross_sections.items():
        clipped_body = (
            section_body[:4500] + "\n... [truncated]" if len(section_body) > 4500 else section_body
        )
        rendered_cross_section_blocks.append(f"### [{section_title}]\n```text\n{clipped_body}\n```")

    prompt_blocks = [
        f"# ForeRSI Pre-Run Cognitive Walkthrough, STPA & Pre-Mortem Check (`{bundle.workflow_name}`)",
        (
            "Layer 1 verified syntax & schemas. Audit ONLY behavioral incentives, STPA control gaps, "
            "cross-role drift, and eval leakage. Output a 10s P0/P1/P2 report citing exact sections/tools/lines."
        ),
    ]
    if bundle.advisories:
        advisory_list = "\n".join(f"- {adv}" for adv in bundle.advisories)
        prompt_blocks.append(f"## Layer-1 Advisories\n{advisory_list}")
    prompt_blocks.append("\n".join(signature_lines))
    if task_file is not None and task_file.is_file():
        prompt_blocks.append(
            f"## Task (`{task_file}`)\n```text\n{format_numbered_excerpt(task_file, 220)}\n```"
        )
    prompt_blocks.extend(referenced_script_blocks)
    prompt_blocks.append(
        "## Rendered Cross-Sections (`M0..M3`)\n\n" + "\n\n".join(rendered_cross_section_blocks)
    )

    extra_dirs: list[Path] = []
    if task_file is not None and task_file.is_file():
        extra_dirs.append(task_file.expanduser().resolve().parent)
    for ref_dir in reference_directories:
        if ref_dir.is_dir():
            extra_dirs.append(ref_dir.expanduser().resolve())

    runtime_cls = get_agent_runtime_class(harness)
    binary = await runtime_cls.ensure_installed()
    result = await runtime_cls.run_ephemeral_subagent(
        binary,
        prompt="\n\n".join(prompt_blocks),
        cwd=Path.cwd().resolve(),
        model=clean_model,
        effort=config.workflow.entry_effort,
        timeout_seconds=timeout_seconds,
        extra_directories=extra_dirs,
    )
    if result.timed_out:
        raise RuntimeError(
            f"Workflow cognitive check timed out after {timeout_seconds:.0f}s on `{result.harness}`."
        )
    total_input = result.input_tokens + result.cache_read_tokens + result.cache_write_tokens
    return WorkflowCognitiveCheckResult(
        harness=result.harness,
        model=result.model,
        output=result.output.strip(),
        input_tokens=total_input,
        output_tokens=result.output_tokens,
    )
