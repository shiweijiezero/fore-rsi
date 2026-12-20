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
from collections.abc import Mapping, Sequence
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
    "WorkflowCheckBundle", "WorkflowCognitiveCheckResult", "audit_rendered_prompt_tool_drift",
    "collect_schema_vocabulary", "extract_and_lint_mcp_schemas", "run_workflow_cognitive_check",
    "verify_all_builtin_workflows", "verify_state_graph", "verify_workflow_contracts",
    "verify_workflow_templates_ast",
]

TOOL_VERB_RE = r"(?:submit|complete|request|announce|switch|claim|set_experiment|track_experiment|return_queued|list_experiments|list_team|send_team|create_|promote_|retire_|replace_|steer_|authorize_|resume_workflow|stop_workflow|relay_|confirm_|report_no_viable)[a-z0-9_]*"
BARE_TOOL_TOKEN_RE, TOOL_PREFIX_RE = re.compile(rf"`({TOOL_VERB_RE})`"), re.compile(rf"^{TOOL_VERB_RE}$")
CALL_TOKEN_RE, KWARG_NAME_RE = re.compile(r"`([a-z][a-z0-9_]{2,})\s*\(([^`]*)\)`"), re.compile(r"\b([a-z][a-z0-9_]*)\s*=")
NESTED_MUSTACHE_RE, HTML_COMMENT_JINJA_RE = re.compile(r"\{\{[^}]*\{\{|\{%[^%]*\{\{"), re.compile(r"<!--[\s\S]*?(?:\{\{|\{%)[\s\S]*?-->")
MODEL_TOKEN_RE = re.compile(r"\b(gemini-[a-z0-9.-]+|claude-[a-z0-9.-]+|gpt-[a-z0-9.-]+|o[134]-[a-z0-9.-]+)\b", re.I)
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
        """Render a concise plain-text report of Layer-1 verification."""
        return "\n".join([
            f"Workflow static contract check {'FAILED' if self.violations else 'PASSED'}: {self.workflow_name} ({self.workflow_spec})",
            f"Templates verified: {self.templates_checked} ({self.branches_checked} conditional branches) | MCP tools verified: {self.mcp_tools_checked} | Cross-sections rendered: {len(self.cross_sections)}",
            *[line for h, items in (("Violations", self.violations), ("Advisories", self.advisories)) if items for line in (f"{h} ({len(items)}):", *(f"  {i}. {it}" for i, it in enumerate(items, 1)))],
        ])


@dataclass(frozen=True, slots=True)
class WorkflowCognitiveCheckResult:
    """Single-turn heterogeneous cognitive walkthrough, STPA, and pre-mortem output."""

    harness: str
    model: str | None
    output: str
    input_tokens: int
    output_tokens: int


def verify_workflow_contracts(workflow_spec: str | Path, *, task_file: Path | None = None, reference_directories: Sequence[Path] = ()) -> WorkflowCheckBundle:
    """Verify any ForeRSI workflow package inside an isolated read-only sandbox (0 LLM tokens)."""
    cls = loader.load_workflow_class(spec := loader.canonicalize_workflow_spec(str(workflow_spec).strip()))
    with tempfile.TemporaryDirectory(prefix="frsi-wf-check-") as sandbox:
        return verify_loaded_workflow(cls, spec, cls.workflow_name, Path(sandbox).resolve(), task_file, reference_directories)


def verify_all_builtin_workflows() -> dict[str, WorkflowCheckBundle]:
    """Verify every built-in workflow discovered by `discover_builtin_workflows()`."""
    with tempfile.TemporaryDirectory(prefix="frsi-builtin-check-") as sandbox:
        return {wf: verify_loaded_workflow(loader.load_workflow_class(wf), wf, wf, d) for wf in sorted(loader.discover_builtin_workflows()) if (d := Path(sandbox).resolve() / wf).mkdir(parents=True, exist_ok=True) or True}


def verify_loaded_workflow(wf_cls: type[BaseWorkflow], wf_spec: str, wf_name: str, sandbox_root: Path, task_file: Path | None = None, reference_directories: Sequence[Path] = ()) -> WorkflowCheckBundle:
    """Run workflow-neutral Layer-1 hygiene, schema lint, AST audit, `StateGraph`, and trial renders."""
    (out := sandbox_root / "outputs").mkdir(parents=True, exist_ok=True)
    (cache := sandbox_root / "cache").mkdir(parents=True, exist_ok=True)
    refs = []
    for r in reference_directories:
        if (res := r.expanduser().resolve()).is_dir():
            if not (link := out / res.name).exists():
                link.symlink_to(res)
            refs.append(res.name)
    task_path = task_file.expanduser().resolve() if task_file else sandbox_root / "task.md"
    if task_file is None:
        task_path.write_text("# Check Task\n\nVerify workflow contracts.\n", encoding="utf-8")
    violations, advisories = [], []
    pkg_dir = decl.package_dir if (decl := loader.discover_builtin_workflows().get(wf_spec)) is not None else loader.resolve_local_workflow_directory(wf_spec)
    if pkg_dir is None and isinstance(wpkg := getattr(wf_cls, "workflow_package_dir", None), Path) and wpkg.is_dir():
        pkg_dir = wpkg
    if pkg_dir is None:
        with suppress(OSError, TypeError):
            pkg_dir = Path(src).resolve().parent if (src := inspect.getsourcefile(wf_cls)) else None
    if pkg_dir is not None and pkg_dir.is_dir():
        violations.extend(f"[{wf_name}::hygiene] {v}" for v in check_workflow_hygiene(pkg_dir, knowledge_source="builtin").violations)

    try:
        wf_obj = WorkflowRunner(wf_cls, WorkflowConfig(workflow_name=wf_name, task=task_path, references=tuple(refs)), f"check-{wf_name}", out, cache_dir=cache).workflow
    except (ValueError, FileNotFoundError) as err:
        if refs or "reference" not in str(err).lower():
            raise
        (synth := out / "synthetic-ref" / "runtime").mkdir(parents=True, exist_ok=True)
        (synth / "workflow.json").write_text('{"session_name": "synthetic-ref", "workflow_name": "generic", "state": "stopped"}\n', encoding="utf-8")
        wf_obj = WorkflowRunner(wf_cls, WorkflowConfig(workflow_name=wf_name, task=task_path, references=("synthetic-ref",)), f"check-{wf_name}", out, cache_dir=cache).workflow

    cfg, role_schemas, role_instances, mcp_cnt = AgentConfig(harness="pi", model="gpt-5.4"), {}, {}, 0
    for rname, rcls in wf_obj.agent_roles.items():
        grp = wf_obj.workgroups.global_workgroup if rname == "Coordinator" else wf_obj.workgroups.ensure(f"{rname.lower()}s")
        inst = role_instances[rname] = rcls(f"{rname.lower()}-1", grp, cfg, workflow=wf_obj)
        schemas, issues = extract_and_lint_mcp_schemas(wf_name, rname, inst)
        mcp_cnt += len(schemas)
        violations.extend(issues)
        role_schemas[rname] = schemas

    active_fn = getattr(wf_obj, "active_prompts_dirs", None)
    pdirs = tuple(Path(p).resolve() for p in (active_fn() if callable(active_fn) else wf_obj.prompts_dirs))
    graphs = discover_workflow_state_graphs(wf_cls, pkg_dir)
    for g in graphs:
        if (m := match_role_for_graph(g, role_schemas)[1]) is not None:
            violations.extend(verify_state_graph(g, m))
    tpl_cnt, br_cnt, ast_v, ast_a = verify_workflow_templates_ast(wf_name, pdirs, {r.lower(): s for r, s in role_schemas.items()})
    violations.extend(ast_v)
    advisories.extend(ast_a)
    sections = render_neutral_cross_sections(wf_obj, wf_name, task_path, pdirs, graphs, role_instances, role_schemas, violations, advisories)
    if task_file is not None and task_file.is_file():
        ttext = task_file.read_text(encoding="utf-8", errors="replace")
        fams = {infer_model_family("", t) for t in MODEL_TOKEN_RE.findall(ttext)} - {"unknown"}
        if len(fams) == 1 and re.search(r"\bchecker\b|盲审", ttext, re.I):
            advisories.append(f"[{task_file.name}] Blind Checker requested while models share `{next(iter(fams))}`.")
    return WorkflowCheckBundle(wf_name, wf_spec, tpl_cnt, br_cnt, mcp_cnt, tuple(dict.fromkeys(violations)), tuple(dict.fromkeys(advisories)), role_schemas, sections)


def discover_workflow_state_graphs(wf_cls: type[BaseWorkflow], pkg_dir: Path | None) -> tuple[StateGraph[Any], ...]:
    """Discover all `StateGraph` instances across `wf_cls` and base workflow packages."""
    mods = [m for c in inspect.getmro(wf_cls) if c is not object and (m := inspect.getmodule(c)) is not None]
    pkgs = [p for m in mods if (p := getattr(m, "__package__", None) or getattr(m, "__name__", None))]
    if pkg_dir is not None and pkgs and "." in pkgs[0]:
        for py in sorted(pkg_dir.glob("*.py")):
            if py.stem != "__init__":
                with suppress(Exception):
                    importlib.import_module(f"{pkgs[0]}.{py.stem}")
    found: dict[int, StateGraph[Any]] = {}
    prefixes = tuple(f"{p}." for p in pkgs)
    for mname, mod in list(sys.modules.items()):
        if mod is not None and (mod in mods or mname in pkgs or (prefixes and mname.startswith(prefixes))):
            found.update({id(val): val for _, val in inspect.getmembers(mod) if isinstance(val, StateGraph)})
    return tuple(found.values())


def verify_state_graph(graph: StateGraph[Any], registered_tools: set[str], *, allow_helper_submit_tools: set[str] | None = None) -> list[str]:
    """Check WF-net reachability, Microsoft P hot-to-cold liveness, and MCP exit-tool parity."""
    findings, states, origins = [], set(graph.specs), set(graph.reset_origins)
    in_deg, rev = dict.fromkeys(states, 0), {s: set() for s in states}
    for state, spec in graph.specs.items():
        if not spec.allowed_next:
            findings.append(f"[{graph.name}] Dead-end state `{state}` has empty `allowed_next`.")
        for nxt in spec.allowed_next:
            rev[nxt].add(state)
            in_deg[nxt] += int(nxt != state)

    def bfs(seeds: set[Any], adj: Any) -> set[Any]:
        seen, q = set(), deque(seeds)
        while q:
            if (cur := q.popleft()) not in seen:
                seen.add(cur)
                q.extend(n for n in adj(cur) if n not in seen)
        return seen

    reached = bfs(origins | {next(iter(graph.specs))} | {s for s, d in in_deg.items() if d == 0}, lambda s: graph.specs[s].allowed_next)
    if dead := states - reached:
        findings.append(f"[{graph.name}] Dead or unreachable state(s): {sorted(str(s) for s in dead)}")
    if trapped := reached - bfs(origins, lambda s: rev[s]):
        findings.append(f"[{graph.name}] Livelock trap: hot state(s) {sorted(str(s) for s in trapped)} cannot reach reset_origins {sorted(str(o) for o in origins)}.")
    all_exits = {t for spec in graph.specs.values() for t in spec.exit_tools}
    findings.extend(f"[{graph.name}] State `{state}` has unregistered exit_tools {sorted(missing)}." for state, spec in graph.specs.items() if (missing := set(spec.exit_tools) - registered_tools))
    if orphans := {t for t in registered_tools if t.startswith(("submit_", "complete_")) and t not in all_exits and t not in (allow_helper_submit_tools or set())}:
        findings.append(f"[{graph.name}] Orphan submit MCP tool(s) unbound in StateGraph: {sorted(orphans)}")
    return findings


def match_role_for_graph(graph: StateGraph[Any], role_schemas: Mapping[str, Mapping[str, Any]]) -> tuple[str, set[str] | None]:
    """Match a `StateGraph` by `<wf>/<role>` name or exit tools to its owning role."""
    lower = graph.name.rpartition("/")[2].strip().lower()
    if matched := next(((r, set(t)) for r, t in role_schemas.items() if r.lower() == lower), None):
        return matched
    exits = {t for spec in graph.specs.values() for t in spec.exit_tools}
    return next(((r, set(t)) for r, t in role_schemas.items() if r != "Coordinator" and exits and exits.issubset(t)), ("Team", None))


def extract_and_lint_mcp_schemas(wf_name: str, role_name: str, agent_instance: BaseAgent) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """Extract live FastMCP JSON schemas and verify descriptions, required keys, and JSON safety."""
    mcp = create_tool_mcp(agent_instance.agent_runtime.tools)
    schemas, issues, mgr = {}, [], getattr(mcp, "_tool_manager", None)
    for tool in mgr.list_tools() if mgr is not None else ():
        desc = (tool.description or "").strip()
        if not desc:
            issues.append(f"[{wf_name}::{role_name}] MCP tool `{tool.name}` has empty description.")
        try:
            json.dumps(tool.parameters)
        except TypeError as err:
            issues.append(f"[{wf_name}::{role_name}] Tool `{tool.name}` schema non-JSON: {err}")
        props = tool.parameters.get("properties", {}) if isinstance(tool.parameters.get("properties"), Mapping) else {}
        if not isinstance(tool.parameters.get("properties"), Mapping):
            issues.append(f"[{wf_name}::{role_name}] Tool `{tool.name}` lacks `properties`.")
        req = tool.parameters.get("required", [])
        for pname, ps in props.items():
            if not isinstance(ps, Mapping) or not (str(ps.get("description") or ps.get("title") or "").strip() or ps.get("type") or ps.get("anyOf") or ps.get("$ref")):
                issues.append(f"[{wf_name}::{role_name}] Tool `{tool.name}` param `{pname}` empty schema.")
        if missing := set(req) - set(props):
            issues.append(f"[{wf_name}::{role_name}] Tool `{tool.name}` required {sorted(missing)} missing.")
        schemas[tool.name] = {"description": desc.splitlines()[0] if desc else "", "parameters": tool.parameters, "required": list(req), "properties": sorted(props.keys())}
    return schemas, issues


def collect_schema_vocabulary(
    role_schemas: Mapping[str, Mapping[str, Any]], all_role_schemas: Mapping[str, Mapping[str, Mapping[str, Any]]] | None = None
) -> tuple[set[str], set[str]]:
    """Collect parameter names and JSON Schema `enum`/`const` strings across MCP tool schemas."""
    params, enums = set(), set()

    def walk(node: Any) -> None:
        if isinstance(node, Mapping):
            enums.update(v for v in node.get("enum", ()) if isinstance(v, str))
            if isinstance(node.get("const"), str):
                enums.add(node["const"])
            for k, sub in (node.get("properties") or {}).items() if isinstance(node.get("properties"), Mapping) else ():
                params.add(str(k))
                walk(sub)
            for k in ("items", "additionalProperties", "$defs"):
                if isinstance(val := node.get(k), Mapping):
                    for sub in val.values() if k == "$defs" else (val,):
                        walk(sub)
            for k in ("anyOf", "oneOf", "allOf"):
                if isinstance(subs := node.get(k), Sequence) and not isinstance(subs, (str, bytes)):
                    for sub in subs:
                        walk(sub)

    for peer in (role_schemas, *(all_role_schemas or {}).values()):
        for m in peer.values():
            if peer is role_schemas:
                params.update(m.get("properties", ()))
            walk(m.get("parameters"))
    return params, enums


def collect_template_chain_asts(env: Any, tpl_name: str, visited: set[str] | None = None) -> list[jnodes.Template]:
    """Parse `tpl_name` plus transitive `{% extends %}` and `{% include %}` ASTs."""
    seen = set() if visited is None else visited
    if tpl_name in seen or env.loader is None:
        return []
    seen.add(tpl_name)
    tree = env.parse(env.loader.get_source(env, tpl_name)[0], name=tpl_name)
    asts = [tree]
    for node in tree.find_all((jnodes.Extends, jnodes.Include)):
        if isinstance(node.template, jnodes.Const) and isinstance(node.template.value, str):
            with suppress(TemplateError):
                asts.extend(collect_template_chain_asts(env, node.template.value, seen))
    return asts


def verify_workflow_templates_ast(wf_name: str, prompts_dirs: Sequence[Path], role_tool_map: Mapping[str, Mapping[str, Mapping[str, Any]]]) -> tuple[int, int, list[str], list[str]]:
    """Parse all `.j2` templates across every branch and check inheritance blocks and tool drift."""
    violations, advisories, seen, branches = [], [], set(), 0
    resolved = tuple(Path(p).resolve() for p in prompts_dirs if Path(p).is_dir())
    if not resolved:
        return 0, 0, violations, advisories
    env = build_prompt_environment(resolved)
    for root in resolved:
        for j2 in sorted(root.rglob("*.j2")):
            if (rel := j2.relative_to(root).as_posix()) in seen:
                continue
            seen.add(rel)
            raw = j2.read_text(encoding="utf-8")
            if NESTED_MUSTACHE_RE.search(raw):
                violations.append(f"[{wf_name}::{rel}] Nested Jinja delimiter inside directive.")
            if HTML_COMMENT_JINJA_RE.search(raw):
                violations.append(f"[{wf_name}::{rel}] HTML comment wraps active Jinja directive.")
            try:
                tree = env.parse(raw, name=rel, filename=str(j2))
            except TemplateError as err:
                violations.append(f"[{wf_name}::{rel}] Jinja2 AST syntax error: {err}")
                continue
            branches += sum(1 + len(n.elif_) + int(bool(n.else_)) for n in tree.find_all(jnodes.If))
            violations.extend(f"[{wf_name}::{rel}] Unregistered filter `| {f.name}`." for f in tree.find_all(jnodes.Filter) if f.name not in env.filters)
            violations.extend(f"[{wf_name}::{rel}] Unregistered test `is {t.name}`." for t in tree.find_all(jnodes.Test) if t.name not in env.tests)
            if env.loader is not None:
                for ext in tree.find_all(jnodes.Extends):
                    if isinstance(ext.template, jnodes.Const) and isinstance(ext.template.value, str):
                        try:
                            pblocks = {b.name for past in collect_template_chain_asts(env, ext.template.value) for b in past.find_all(jnodes.Block)}
                            if dead := {b.name for b in tree.find_all(jnodes.Block)} - pblocks:
                                violations.append(f"[{wf_name}::{rel}] Dead block override(s) {sorted(dead)} missing in `{ext.template.value}`.")
                        except TemplateError as err:
                            violations.append(f"[{wf_name}::{rel}] Broken `extends '{ext.template.value}'`: {err}")
                for inc in tree.find_all(jnodes.Include):
                    if isinstance(inc.template, jnodes.Const) and isinstance(inc.template.value, str) and not inc.ignore_missing:
                        with suppress(TemplateError):
                            env.loader.get_source(env, inc.template.value)
                            continue
                        violations.append(f"[{wf_name}::{rel}] Broken `include '{inc.template.value}'`.")
            if (schemas := role_tool_map.get(rel.split("/", 1)[0] if "/" in rel else "")) is not None:
                dv, da = audit_rendered_prompt_tool_drift(f"{wf_name}::AST({rel})", "\n".join(n.data for n in tree.find_all(jnodes.TemplateData)), schemas, workflow_all_role_schemas=role_tool_map)
                violations.extend(dv)
                advisories.extend(da)
    return len(seen), branches, list(dict.fromkeys(violations)), list(dict.fromkeys(advisories))


def audit_rendered_prompt_tool_drift(
    label: str, rendered_text: str, role_schemas: Mapping[str, Mapping[str, Any]],
    *, workflow_all_role_schemas: Mapping[str, Mapping[str, Mapping[str, Any]]] | None = None,
) -> tuple[list[str], list[str]]:
    """Cross-check MCP tool names and keyword arguments in `rendered_text` against `role_schemas`."""
    violations, advisories, known_tools = [], [], set(role_schemas)
    params, enums = collect_schema_vocabulary(role_schemas, workflow_all_role_schemas)
    known = known_tools | params | enums | NATIVE_CLI_TOOLS
    violations.extend(f"[{label}] Instructs calling `{m.group(1)}`, absent from {sorted(known_tools)}." for m in BARE_TOOL_TOKEN_RE.finditer(rendered_text) if m.group(1) not in known)
    for m in CALL_TOKEN_RE.finditer(rendered_text):
        tname, arg_str = m.group(1), m.group(2)
        if tname not in known_tools:
            if TOOL_PREFIX_RE.match(tname) and tname not in known:
                violations.append(f"[{label}] Call `{tname}(...)` references unregistered tool ({sorted(known_tools)}).")
            continue
        allowed, kwargs = set(role_schemas[tname].get("properties", ())), set(KWARG_NAME_RE.findall(arg_str))
        if unknown := kwargs - allowed:
            violations.append(f"[{label}] Call `{tname}(...)` passes undeclared param(s) {sorted(unknown)}.")
        if "..." not in arg_str and arg_str.count("=") >= 5 and (omitted := allowed - kwargs):
            advisories.append(f"[{label}] Signature `{tname}(...)` omits optional param(s) {sorted(omitted)}.")
    return list(dict.fromkeys(violations)), list(dict.fromkeys(advisories))


def render_neutral_cross_sections(
    wf_obj: BaseWorkflow, wf_name: str, task_path: Path, prompts_dirs: Sequence[Path],
    state_graphs: Sequence[StateGraph[Any]], role_instances: Mapping[str, BaseAgent],
    role_schemas: Mapping[str, Mapping[str, Mapping[str, Any]]], violations: list[str], advisories: list[str],
) -> dict[str, str]:
    """Render `M0..M3` cross-sections purely via workflow defaults and AST variable probing."""
    sections, all_tools = {}, {t: s for tools in role_schemas.values() for t, s in tools.items()}

    def record(role: str, title: str, text: str, *, audit: str | None = None, shared: bool = False) -> None:
        sections[title] = text
        schemas = all_tools if shared else role_schemas.get(role)
        if schemas is not None and (target := text if audit is None else audit).strip():
            dv, da = audit_rendered_prompt_tool_drift(f"{wf_name}::{title}", target, schemas, workflow_all_role_schemas=role_schemas)
            violations.extend(dv)
            advisories.extend(da)

    env, render_role, common_sys = build_prompt_environment(prompts_dirs) if prompts_dirs else None, getattr(wf_obj, "render_role_prompt", None), ""
    if env is not None and env.loader is not None:
        with suppress(TemplateError):
            common_sys = str(render_role("common/system.j2") if callable(render_role) else env.get_template("common/system.j2").render(workflow_name=wf_name)).strip()
            record("common", "Team :: COMMON_SYSTEM (M0)", common_sys, shared=True)
    for rname, agent in role_instances.items():
        if agent.system_prompt and agent.system_prompt.strip():
            record(rname, f"{rname} :: SYSTEM (M0)", agent.system_prompt, audit=agent.system_prompt.replace(common_sys, "").strip() if common_sys else agent.system_prompt)
    if env is not None:
        rendered, ext_parents, by_pref = set(), set(), {r.lower(): r for r in role_schemas}
        for root in prompts_dirs:
            for j2 in root.rglob("*.j2"):
                with suppress(TemplateError):
                    ext_parents.update(n.template.value for n in env.parse(j2.read_text(encoding="utf-8"), name=j2.relative_to(root).as_posix()).find_all(jnodes.Extends) if isinstance(n.template, jnodes.Const) and isinstance(n.template.value, str))
        for g in state_graphs:
            rn = match_role_for_graph(g, role_schemas)[0]
            for idx, sp in enumerate(g.specs.values()):
                if sp.template:
                    title = f"{rn} :: {sp.state} ({'M0' if idx == 0 else ('M2' if idx >= len(g.specs) - 2 else 'M1')})"
                    try:
                        record(rn, title, render_ast_probed(env, sp.template, wf_obj, task_path, role_schemas.get(rn, {}), tuple(sorted(sp.exit_tools))))
                        rendered.add(sp.template)
                    except (TemplateError, TypeError, AttributeError, ValueError) as err:
                        violations.append(f"[{wf_name}::{title}] {err}")
        for root in prompts_dirs:
            for j2 in sorted(root.rglob("*.j2")):
                if (rel := j2.relative_to(root).as_posix()) not in rendered | ext_parents and not rel.startswith(("common/", "principles/")) and not rel.endswith("/system.j2") and (rn := by_pref.get(rel.split("/", 1)[0])):
                    try:
                        record(rn, f"{rn} :: {Path(rel).stem.upper()} ({'M0' if 'parse_task' in rel else 'M1'})", render_ast_probed(env, rel, wf_obj, task_path, role_schemas.get(rn, {})))
                        rendered.add(rel)
                    except (TemplateError, TypeError, AttributeError, ValueError) as err:
                        advisories.append(f"[{wf_name}::{rel}] AST-probed render skipped: {err}")

    lead = next((a for n, a in role_instances.items() if n != "Coordinator"), next(iter(role_instances.values()), None))
    briefing = turn1_briefing.Turn1Briefing(
        kind="kick", attribution_categories=("workflow_contract_defect",), clarified_stage_goal="Verify Turn1Briefing rendering.",
        applicable_principles=("Read primary evidence directly on disk.",), invariants_and_acceptance=("Preserve invariants.",),
        verified_code_and_env_facts=(turn1_briefing.VerifiedFact(source=str(wf_obj.session_directory), fact="Sandbox verified."),),
        falsified_dead_ends=(turn1_briefing.DeadEndAutopsy(attempted_route="Unverified shortcut", physical_falsification="Blocked."),),
    )
    rtag = lead.role_name if lead else "Team"
    record(rtag, "Oversight :: Zero-Prose Telemetry Header (M3)", build_zero_prose_telemetry_header(wf_obj.session_directory), shared=True)
    record(rtag, "Oversight :: Turn1Briefing (M3)", turn1_briefing.render_turn1_briefing_markdown("[De-poisoned Turn-1 respawn]", wf_obj.handoff_sections(lead) if lead else (), wf_obj.compaction_reanchor_paths(lead) if lead else (), briefing=briefing), shared=True)
    return sections


def render_ast_probed(env: Any, template_rel: str, wf_obj: BaseWorkflow, task_path: Path, role_schemas: Mapping[str, Any], preferred_tools: tuple[str, ...] = ()) -> str:
    """Synthesize neutral JSON/callable context from Jinja2 AST chains and render `template_rel`."""
    chain = collect_template_chain_asts(env, template_rel)
    undeclared: set[str] = set().union(*(meta.find_undeclared_variables(t) for t in chain))
    loop_attrs, loop_tuples, num_vars, str_vars, fdefaults, calls = {}, {}, set(), set(), {}, set()
    amap: dict[str, dict[str, Any]] = defaultdict(lambda: defaultdict(lambda: "sample"))

    for tree in chain:
        for call in tree.find_all(jnodes.Call):
            if isinstance(call.node, jnodes.Getattr) and isinstance(call.node.node, jnodes.Name):
                calls.add((call.node.node.name, call.node.attr, any(isinstance(f.iter, jnodes.Call) and f.iter is call for f in tree.find_all(jnodes.For))))
        for fn in tree.find_all(jnodes.For):
            if isinstance(fn.iter, jnodes.Getattr) and isinstance(fn.iter.node, jnodes.Name):
                tn = fn.target.name if isinstance(fn.target, jnodes.Name) else None
                subs = {s.attr for s in tree.find_all(jnodes.Getattr) if tn and isinstance(s.node, jnodes.Name) and s.node.name == tn}
                amap[fn.iter.node.name][fn.iter.attr] = [{a: ("score" if a == "metric" else ("higher" if a == "direction" else 1 if a in {"value", "expected_value"} else "sample")) for a in subs}] if subs else ["sample"]
            elif isinstance(fn.iter, jnodes.Name):
                if isinstance(fn.target, jnodes.Tuple):
                    loop_tuples[fn.iter.name] = len(fn.target.items)
                elif isinstance(fn.target, jnodes.Name):
                    tn = fn.target.name
                    loop_attrs[fn.iter.name] = {s.attr for s in tree.find_all(jnodes.Getattr) if isinstance(s.node, jnodes.Name) and s.node.name == tn} | {
                        f"{s.node.attr}.{s.attr}" for s in tree.find_all(jnodes.Getattr) if isinstance(s.node, jnodes.Getattr) and isinstance(s.node.node, jnodes.Name) and s.node.node.name == tn
                    }
        for node in tree.find_all((jnodes.Getattr, jnodes.Filter, jnodes.Mod, jnodes.Compare)):
            if isinstance(node, jnodes.Getattr):
                parts, cur = [], node
                while isinstance(cur, jnodes.Getattr):
                    parts, cur = [*parts, cur.attr], cur.node
                if isinstance(cur, jnodes.Name):
                    parts, c = [cur.name, *reversed(parts)], amap[cur.name]
                    for p in parts[1:-1]:
                        if not isinstance(c.get(p), dict):
                            c[p] = defaultdict(lambda: "sample")
                        c = c[p]
                    c.setdefault(parts[-1], 1 if parts[-1] in {"cost", "budget", "line", "revision", "number"} else (["0"] if parts[-1].endswith(("_ids", "_files", "_paths")) else "sample"))
            elif isinstance(node, jnodes.Filter) and isinstance(node.node, jnodes.Name):
                if node.name == "default" and node.args and isinstance(node.args[0], jnodes.Const):
                    fdefaults.setdefault(node.node.name, node.args[0].value)
                    if isinstance(node.args[0].value, (int, float)):
                        num_vars.add(node.node.name)
                elif node.name in {"round", "int", "float", "abs"}:
                    num_vars.add(node.node.name)
                elif node.name == "join":
                    loop_attrs.setdefault(node.node.name, set())
            elif isinstance(node, jnodes.Compare) and any(isinstance(o.expr, jnodes.Const) and isinstance(o.expr.value, (int, float)) for o in node.ops) and isinstance(node.expr, jnodes.Name):
                num_vars.add(node.expr.name)
            elif isinstance(node, jnodes.Mod) and isinstance(node.right, jnodes.Name):
                str_vars.add(node.right.name)

    for owner, meth, is_it in calls:
        obj = amap[owner]
        obj[meth] = (lambda *_a, _it=is_it, _o=obj, **_k: ["sample"] if _it else defaultdict(lambda: ["score"], {k: v for k, v in _o.items() if not callable(v)}))

    sorted_tools = sorted(role_schemas)
    sub_tool = next((t for t in preferred_tools if t.startswith(("complete_", "adopt_", "prepare_", "submit_"))), next((t for t in preferred_tools), next((t for t in sorted_tools if t.startswith("submit_")), "submit_action")))
    defaults: dict[str, Any] = {
        "task_file": task_path, "startup_task_file": task_path, "revision": 1, "repository_root": str(wf_obj.session_directory),
        "session_directory": wf_obj.session_directory, "shared_directory": wf_obj.shared_directory,
        "workspaces_directory": getattr(wf_obj, "workspaces_directory", wf_obj.session_directory / "workspaces"),
        "output_directory": wf_obj.session_directory.parent, "allow_remote_pr_actions": False, "tool": sub_tool, "step_tool": sub_tool, "exploration_id": "0",
    }
    ctx: dict[str, Any] = {}
    for var in undeclared:
        if var in defaults:
            ctx[var] = defaults[var]
        elif var in {"knowledge_base", "shared_cache"} and hasattr(wf_obj, var):
            ctx[var] = getattr(wf_obj, var)
        elif var in fdefaults and isinstance(fdefaults[var], (str, int, float, bool)):
            ctx[var] = fdefaults[var]
        elif var.endswith("_tool"):
            ctx[var] = next((t for t in sorted_tools if t.startswith(f"{var.removesuffix('_tool')}_")), next((t for t in sorted_tools if var.removesuffix("_tool") in t), sub_tool))
        elif var in loop_tuples:
            ctx[var] = [tuple("sample" for _ in range(loop_tuples[var]))]
        elif var in loop_attrs:
            eobj: dict[str, Any] = {}
            for sp in sorted(loop_attrs[var], key=lambda s: ("." not in s, s)):
                if "." in sp:
                    top, sub = sp.split(".", 1)
                    if not isinstance(eobj.get(top), dict):
                        eobj[top] = defaultdict(lambda: "sample")
                    eobj[top][sub] = "item"
                else:
                    eobj.setdefault(sp, ["module.py"] if sp == "target_modules" else "item")
            ctx[var] = [eobj] if eobj else ["sample"]
        elif var in amap:
            ctx[var] = amap[var]
        else:
            ctx[var] = 1 if var in num_vars else ("sample" if (var in str_vars or var.endswith(("_path", "_headline", "_id", "mode", "scope"))) else [])
    render_fn = getattr(wf_obj, "render_role_prompt", None)
    return str(render_fn(template_rel, ctx)) if callable(render_fn) else env.get_template(template_rel).render(ctx)


async def run_workflow_cognitive_check(bundle: WorkflowCheckBundle, *, config: Config, reference_directories: Sequence[Path] = (), timeout_seconds: float = 300.0) -> WorkflowCognitiveCheckResult:
    """Run Layer-2 heterogeneous cognitive walkthrough, STPA, and pre-mortem check."""
    tfile, primary = config.workflow.task, None
    if tfile is not None and tfile.is_file():
        primary = next((f for m in MODEL_TOKEN_RE.finditer(tfile.read_text(encoding="utf-8", errors="replace")) if (f := infer_model_family("", m.group(1))) != "unknown"), None)
    elif config.workflow.entry_model or config.workflow.harness:
        primary = None if (fam := infer_model_family(config.workflow.harness_or_default, config.workflow.entry_model)) == "unknown" else fam
    clean = config.workflow.entry_model.strip() if config.workflow.entry_model and config.workflow.entry_model.strip() else None
    if config.workflow.harness is not None:
        harness = canonical_harness_name(config.workflow.harness)
        if not await get_agent_runtime_class(harness).can_open_standby(model=clean):
            raise RuntimeError(f"Harness {harness!r} is not installed or signed in on this host.")
    else:
        avail = [(1 if (primary and infer_model_family(c, clean) == primary) else 0, c) for c in HARNESS_ORDER if (cls := get_agent_runtime_class(c)).supports_ephemeral_subagent and await cls.can_open_standby(model=clean)]
        if not avail:
            raise RuntimeError("No signed-in ForeRSI CLI harness available; pass `--static-only` for 0-token checks.")
        avail.sort(key=lambda item: item[0])
        harness = avail[0][1]
    def excerpt(p: Path, limit: int) -> str:
        raw = p.read_text(encoding="utf-8", errors="replace").splitlines()
        return "\n".join([*(f"{i:4d}: {ln}" for i, ln in enumerate(raw[:limit], 1)), *([f"... ({len(raw) - limit} more lines)"] if len(raw) > limit else ())])
    blocks = [
        f"# ForeRSI Pre-Run Cognitive Walkthrough, STPA & Pre-Mortem Check (`{bundle.workflow_name}`)",
        "Layer 1 verified syntax & schemas. Audit ONLY behavioral incentives, STPA control gaps, cross-role drift, and eval leakage. Output a 10s P0/P1/P2 report citing exact sections/tools/lines.",
        *(["## Layer-1 Advisories\n" + "\n".join(f"- {a}" for a in bundle.advisories)] if bundle.advisories else ()),
        "## Live Role MCP Tool Signatures\n" + "\n".join(line for r, ts in bundle.mcp_schemas.items() for line in (f"### Role `{r}`", *(f"- `{tn}({', '.join(f'{p}*' if p in m.get('required', ()) else p for p in m.get('properties', ()))})`: {m.get('description', '')}" for tn, m in sorted(ts.items())))),
        *([f"## Task (`{tfile}`)\n```text\n{excerpt(tfile, 220)}\n```"] if tfile is not None and tfile.is_file() else ()),
        *(f"### Referenced script `{p}`\n```text\n{excerpt(p, 140)}\n```" for ref in reference_directories if (sh := ref.expanduser().resolve() / "shared").is_dir() for p in sorted(f for f in sh.rglob("*") if f.is_file() and f.suffix in {".py", ".sh", ".md"})[:6]),
        "## Rendered Cross-Sections (`M0..M3`)\n\n" + "\n\n".join(f"### [{t}]\n```text\n{b[:4500] + ('\n... [truncated]' if len(b) > 4500 else '')}\n```" for t, b in bundle.cross_sections.items()),
    ]
    rt = get_agent_runtime_class(harness)
    res = await rt.run_ephemeral_subagent(await rt.ensure_installed(), prompt="\n\n".join(blocks), cwd=Path.cwd().resolve(), model=clean, effort=config.workflow.entry_effort, timeout_seconds=timeout_seconds, extra_directories=[*([tfile.expanduser().resolve().parent] if tfile and tfile.is_file() else []), *(r.expanduser().resolve() for r in reference_directories if r.is_dir())])
    if res.timed_out:
        raise RuntimeError(f"Workflow cognitive check timed out after {timeout_seconds:.0f}s on `{res.harness}`.")
    return WorkflowCognitiveCheckResult(res.harness, res.model, res.output.strip(), res.input_tokens + res.cache_read_tokens + res.cache_write_tokens, res.output_tokens)
