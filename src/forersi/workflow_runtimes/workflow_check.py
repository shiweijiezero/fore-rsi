# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Workflow-neutral zero-execution contract verification and single-turn cognitive check engine."""

from __future__ import annotations

import importlib
import inspect
import json
import re
import sys
import tempfile
import time
from collections import defaultdict, deque
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from jinja2 import TemplateError, meta
from jinja2 import nodes as jnodes

from forersi.agent_runtimes import canonical_harness_name, get_agent_runtime_class
from forersi.agent_runtimes.pricing import estimate_call_cost
from forersi.agent_runtimes.tool_mcp import create_tool_mcp
from forersi.agent_runtimes.usage import format_token_count, format_usd
from forersi.config import AgentConfig, CanonicalHarness, Config, WorkflowConfig
from forersi.utils.prompt_renderer import build_prompt_environment
from forersi.workflow_runtimes import loader, turn1_briefing
from forersi.workflow_runtimes.agent_scheduler import infer_model_family
from forersi.workflow_runtimes.base_agent import BaseAgent, ExpectedToolCalls
from forersi.workflow_runtimes.base_workflow import BaseWorkflow, ReferenceSession
from forersi.workflow_runtimes.hygiene import check_workflow_hygiene
from forersi.workflow_runtimes.state_graph import StateGraph
from forersi.workflow_runtimes.telemetry_header import build_zero_prose_telemetry_header
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

__all__ = [
    "ContextDocument",
    "StateGraphSummary",
    "StateStepSummary",
    "WorkflowCheckBundle",
    "WorkflowCognitiveCheckResult",
    "audit_rendered_prompt_tool_drift",
    "collect_check_context_documents",
    "collect_schema_vocabulary",
    "extract_and_lint_mcp_schemas",
    "resolve_check_harness",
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
KWARG_NAME_RE = re.compile(r"\b([a-z][a-z0-9_]*)\s*=(?!=)")
NESTED_MUSTACHE_RE = re.compile(r"\{\{[^}]*\{\{|\{%[^%]*\{\{")
HTML_COMMENT_JINJA_RE = re.compile(r"<!--[\s\S]*?(?:\{\{|\{%)[\s\S]*?-->")
MODEL_TOKEN_RE = re.compile(
    r"\b(gemini-[a-z0-9.-]+|claude-[a-z0-9.-]+|gpt-[a-z0-9.-]+|o[134]-[a-z0-9.-]+)\b",
    re.IGNORECASE,
)
TASK_HARNESS_RE = re.compile(
    r"(?:--harness\s+|harness\s*[:=]\s*`?|`)(pi|codex|claude|agy|antigravity)\b"
    r"|\b(agy|antigravity)\b",
    re.IGNORECASE,
)

DEFAULT_CHECK_HARNESS_ORDER: tuple[CanonicalHarness, ...] = (
    "pi",
    "antigravity",
    "codex",
    "claude",
)
COMPANION_SIDECAR_MAP: Mapping[str, str] = {
    "Checker": "sidecar-checker",
    "Watchdog": "sidecar-watchdog",
}
NATIVE_CLI_TOOLS: frozenset[str] = frozenset({"request_user_input"})
NON_TOOL_PYTHON_CALLS: frozenset[str] = frozenset(
    {
        "dict",
        "enumerate",
        "field",
        "filter",
        "format",
        "getattr",
        "int",
        "list",
        "max",
        "min",
        "model_copy",
        "model_dump",
        "model_validate",
        "open",
        "print",
        "range",
        "read_text",
        "replace",
        "round",
        "run_subworkflow",
        "set",
        "setattr",
        "sorted",
        "str",
        "sum",
        "tuple",
        "write_text",
    }
)
SHARED_INSPECTABLE_SUFFIXES: frozenset[str] = frozenset(
    {
        ".c",
        ".cc",
        ".cpp",
        ".cu",
        ".h",
        ".hpp",
        ".j2",
        ".json",
        ".md",
        ".py",
        ".rs",
        ".sh",
        ".sql",
        ".toml",
        ".txt",
        ".yaml",
        ".yml",
    }
)
SKIPPED_SHARED_DIRS: frozenset[str] = frozenset(
    {
        "__pycache__",
        ".git",
        ".pytest_cache",
        ".ruff_cache",
        ".venv",
        "messages",
        "node_modules",
        "state",
    }
)
MAX_SINGLE_DOCUMENT_BYTES = 160_000
MAX_COGNITIVE_SINGLE_SHARED_BYTES = 48_000
MAX_COGNITIVE_SHARED_BUDGET_BYTES = 96_000


# ------------------------------------------------------------------
# Core verification and walkthrough result types
# ------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class StateStepSummary:
    """Read-only summary of one declarative `StateGraph` state or companion turn gate."""

    state: str
    purpose: str
    template: str
    exit_tools: tuple[str, ...]
    allowed_next: tuple[str, ...]
    require_all_exit_tools: bool = False
    is_reset_origin: bool = False


@dataclass(frozen=True, slots=True)
class StateGraphSummary:
    """Read-only topology summary for one workflow `StateGraph` or companion sidecar gate."""

    graph_name: str
    role_name: str
    source_workflow: str
    reset_origins: tuple[str, ...]
    steps: tuple[StateStepSummary, ...]
    is_companion: bool = False


@dataclass(frozen=True, slots=True)
class ContextDocument:
    """Task specification or `--reference` shared file loaded for TUI and cognitive inspection."""

    category: str
    title: str
    path: Path
    content: str
    byte_size: int
    line_count: int
    clipped: bool = False
    priority_rank: int = 50


@dataclass(frozen=True, slots=True)
class WorkflowCheckBundle:
    """Layer-1 zero-token contract verification summary, topology, and rendered cross-sections."""

    workflow_name: str
    workflow_spec: str
    templates_checked: int
    branches_checked: int
    mcp_tools_checked: int
    violations: tuple[str, ...]
    advisories: tuple[str, ...]
    mcp_schemas: Mapping[str, Mapping[str, Mapping[str, Any]]]
    cross_sections: Mapping[str, str]
    package_dir: Path | None = None
    companion_workflows: tuple[str, ...] = ()
    state_graphs: tuple[StateGraphSummary, ...] = ()
    context_documents: tuple[ContextDocument, ...] = ()

    def format_static_report(self) -> str:
        """Render a clear plain-text report of Layer-1 static contract verification."""
        status_word = "FAILED" if self.violations else "PASSED"
        header = (
            f"Workflow static contract check {status_word}: "
            f"{self.workflow_name} ({self.workflow_spec})"
        )
        lines = [header]
        if self.package_dir is not None:
            companion_note = (
                f" | Companion sidecars: {', '.join(self.companion_workflows)}"
                if self.companion_workflows
                else ""
            )
            lines.append(f"Package: {self.package_dir}{companion_note}")
        lines.append(
            f"Templates verified: {self.templates_checked} "
            f"({self.branches_checked} conditional branches) | "
            f"MCP tools verified: {self.mcp_tools_checked} | "
            f"Cross-sections rendered: {len(self.cross_sections)}"
        )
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
    """Single-turn read-only cognitive walkthrough, STPA, and pre-mortem output with cost metrics."""

    harness: str
    model: str | None
    output: str
    input_tokens: int
    output_tokens: int
    uncached_input_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    cost_usd: float = 0.0
    is_priced: bool = True
    elapsed_seconds: float = 0.0

    def format_usage_summary(self) -> str:
        """Format model, harness, input/output tokens, elapsed wall time, and estimated USD cost."""
        model_label = self.model or "default"
        cost_label = format_usd(self.cost_usd, partial=not self.is_priced)
        cache_suffix = (
            f" ({format_token_count(self.cache_read_tokens)} cached)"
            if self.cache_read_tokens > 0
            else ""
        )
        time_suffix = f" | {self.elapsed_seconds:.1f}s" if self.elapsed_seconds > 0 else ""
        return (
            f"{self.harness} ({model_label}) | "
            f"{format_token_count(self.input_tokens)} in{cache_suffix}, "
            f"{format_token_count(self.output_tokens)} out | "
            f"est. {cost_label}{time_suffix}"
        )


# ------------------------------------------------------------------
# Public entry points: Layer-1 static contracts & Layer-2 walkthrough
# ------------------------------------------------------------------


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


async def run_workflow_cognitive_check(
    bundle: WorkflowCheckBundle,
    *,
    config: Config,
    reference_directories: Sequence[Path] = (),
    timeout_seconds: float = 300.0,
) -> WorkflowCognitiveCheckResult:
    """Run a single-turn physically read-only cognitive walkthrough, STPA, and pre-mortem check.

    Called by `forersi check` (headless `--detach` mode and `WorkflowCheckApp` background worker).

    Execution flow:
        resolve safe CLI harness --> assemble 100% untruncated cross-sections + `StateGraph`
                                     + MCP signatures + `--task` & `--reference/shared/` scripts
                                 --> allocate empty read-only temp `cwd` (`extra_directories=()`)
                                 --> invoke `run_ephemeral_subagent(..., read_only=True)` in 1 turn
                                 --> estimate USD cost via `pricing.py` & clean temp sandbox
    """
    task_file = config.workflow.task
    task_text = (
        task_file.read_text(encoding="utf-8", errors="replace")
        if task_file is not None and task_file.is_file()
        else ""
    )
    raw_model = config.workflow.entry_model
    clean_model = raw_model.strip() if raw_model and raw_model.strip() else None
    harness = await resolve_check_harness(config, task_text=task_text)

    context_docs = (
        bundle.context_documents
        if bundle.context_documents
        else collect_check_context_documents(task_file, reference_directories)
    )
    prompt_text = build_cognitive_check_prompt(bundle, context_docs)

    runtime_cls = get_agent_runtime_class(harness)
    binary = await runtime_cls.ensure_installed()
    started_at = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="frsi-check-ro-") as isolated_cwd:
        isolated_path = Path(isolated_cwd).resolve()
        isolated_path.chmod(0o500)
        try:
            result = await runtime_cls.run_ephemeral_subagent(
                binary,
                prompt=prompt_text,
                cwd=isolated_path,
                model=clean_model,
                effort=config.workflow.entry_effort,
                timeout_seconds=timeout_seconds,
                extra_directories=(),
                read_only=True,
            )
        finally:
            with suppress(OSError):
                isolated_path.chmod(0o700)

    elapsed_seconds = max(0.0, time.monotonic() - started_at)
    if result.timed_out:
        raise RuntimeError(
            f"Workflow cognitive check timed out after {timeout_seconds:.0f}s on `{result.harness}`."
        )

    effective_model = result.model or clean_model
    total_input = result.input_tokens + result.cache_read_tokens + result.cache_write_tokens
    cost_usd, is_priced = estimate_call_cost(
        effective_model,
        input_tokens=result.input_tokens,
        cache_read_tokens=result.cache_read_tokens,
        cache_write_tokens=result.cache_write_tokens,
        output_tokens=result.output_tokens,
    )
    return WorkflowCognitiveCheckResult(
        harness=result.harness,
        model=effective_model,
        output=result.output.strip(),
        input_tokens=total_input,
        output_tokens=result.output_tokens,
        uncached_input_tokens=result.input_tokens,
        cache_read_tokens=result.cache_read_tokens,
        cache_write_tokens=result.cache_write_tokens,
        cost_usd=cost_usd,
        is_priced=is_priced,
        elapsed_seconds=elapsed_seconds,
    )


async def resolve_check_harness(
    config: Config,
    *,
    task_text: str = "",
) -> CanonicalHarness:
    """Resolve the CLI harness for Layer-2 cognitive walkthrough without silent quota traps.

    Honors explicit `--harness` first; when omitted, prioritizes harnesses explicitly named in
    `--task`, then the native harness of `--model`, then safe defaults (`pi`, `antigravity`)
    ahead of `codex` and `claude`.
    """
    raw_model = config.workflow.entry_model
    clean_model = raw_model.strip() if raw_model and raw_model.strip() else None

    if config.workflow.harness is not None:
        harness = canonical_harness_name(config.workflow.harness)
        if not await get_agent_runtime_class(harness).can_open_standby(model=clean_model):
            raise RuntimeError(f"Harness {harness!r} is not installed or signed in on this host.")
        return harness

    ordered_candidates: list[CanonicalHarness] = []

    def append_candidate(raw_name: str) -> None:
        canonical = canonical_harness_name(raw_name)
        if canonical not in ordered_candidates:
            ordered_candidates.append(canonical)

    if task_text:
        for match in TASK_HARNESS_RE.finditer(task_text):
            token = match.group(1) or match.group(2)
            if token:
                append_candidate(token.lower())

    if clean_model:
        family = infer_model_family("", clean_model)
        if family == "google":
            append_candidate("antigravity")
        elif family == "anthropic":
            append_candidate("claude")
        elif family == "openai":
            append_candidate("pi")
            append_candidate("codex")

    append_candidate(AgentConfig.harness)
    for fallback in DEFAULT_CHECK_HARNESS_ORDER:
        append_candidate(fallback)

    for candidate in ordered_candidates:
        runtime_cls = get_agent_runtime_class(candidate)
        if not runtime_cls.supports_ephemeral_subagent:
            continue
        if await runtime_cls.can_open_standby(model=clean_model):
            return candidate

    raise RuntimeError(
        "No signed-in ForeRSI CLI harness available; pass `--static-only` for 0-token checks."
    )


# ------------------------------------------------------------------
# Layer-1 sandbox instantiation, companion sidecars, and graph checks
# ------------------------------------------------------------------


def resolve_workflow_package_dir(
    workflow_cls: type[BaseWorkflow],
    workflow_spec: str,
) -> Path | None:
    """Resolve the actual filesystem package directory owning `workflow_cls`, independent of `cwd`."""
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

    try:
        runner = WorkflowRunner(
            workflow_cls,
            WorkflowConfig(
                workflow_name=workflow_name,
                task=task_path,
                references=tuple(reference_names),
            ),
            f"check-{workflow_name}",
            outputs_dir,
            cache_dir=cache_dir,
        )
        workflow_obj = runner.workflow
    except (ValueError, FileNotFoundError) as err:
        if reference_names or "reference" not in str(err).lower():
            raise
        synthetic_runtime = outputs_dir / "synthetic-ref" / "runtime"
        synthetic_runtime.mkdir(parents=True, exist_ok=True)
        (synthetic_runtime / "workflow.json").write_text(
            '{"session_name": "synthetic-ref", "workflow_name": "generic", "state": "stopped"}\n',
            encoding="utf-8",
        )
        runner = WorkflowRunner(
            workflow_cls,
            WorkflowConfig(
                workflow_name=workflow_name,
                task=task_path,
                references=("synthetic-ref",),
            ),
            f"check-{workflow_name}",
            outputs_dir,
            cache_dir=cache_dir,
        )
        workflow_obj = runner.workflow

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
    # contracts, schemas, turn gates, and prompt cross-sections are verified alongside workers.
    companion_specs = mount_companion_sidecars(
        workflow_obj=workflow_obj,
        workflow_name=workflow_name,
        task_path=task_path,
        prompts_dirs=prompts_dirs,
        sandbox_root=sandbox_root,
        cache_dir=cache_dir,
        probe_agent_config=probe_agent_config,
        role_schemas=role_schemas,
        violations=violations,
        advisories=advisories,
    )
    companion_workflows: list[str] = []
    for spec in companion_specs:
        companion_workflows.append(spec.sidecar_name)
        mcp_tool_count += len(role_schemas.get(spec.role_name, {}))
        templates_checked += spec.templates_checked
        branches_checked += spec.branches_checked
        if spec.graph_summary is not None:
            graph_summaries.append(spec.graph_summary)

    cross_sections = render_neutral_cross_sections(
        workflow_obj=workflow_obj,
        workflow_name=workflow_name,
        task_path=task_path,
        prompts_dirs=prompts_dirs,
        state_graphs=state_graphs,
        role_instances=role_instances,
        role_schemas=role_schemas,
        companion_specs=companion_specs,
        has_explicit_references=bool(reference_names),
        violations=violations,
        advisories=advisories,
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

    context_documents = collect_check_context_documents(
        task_file if task_file is not None and task_file.is_file() else None,
        reference_directories,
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
        package_dir=package_dir,
        companion_workflows=tuple(companion_workflows),
        state_graphs=tuple(graph_summaries),
        context_documents=context_documents,
    )


@dataclass(frozen=True, slots=True)
class CompanionSidecarSpec:
    """Mounted read-only companion sidecar metadata for cross-section rendering and AST checks."""

    role_name: str
    sidecar_name: str
    sidecar_obj: BaseWorkflow
    agent_instance: BaseAgent
    prompts_dirs: tuple[Path, ...]
    prompt_prefixes: tuple[str, ...]
    templates_checked: int
    branches_checked: int
    graph_summary: StateGraphSummary | None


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
    violations: list[str],
    advisories: list[str],
) -> tuple[CompanionSidecarSpec, ...]:
    """Instantiate companion supervisory sidecars declared in `workflow_obj.companion_role_names`."""
    declared_roles = getattr(workflow_obj, "companion_role_names", frozenset())
    if not declared_roles:
        return ()

    mounted: list[CompanionSidecarSpec] = []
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

            lead_cls = getattr(sidecar_obj, "lead_role_cls", None) or next(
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
    return tuple(mounted)


def summarize_state_graph(
    graph: StateGraph[Any],
    role_name: str,
    source_workflow: str,
    *,
    is_companion: bool = False,
) -> StateGraphSummary:
    """Convert a runtime `StateGraph` into an immutable `StateGraphSummary` for TUI & STPA views."""
    origins = {str(item) for item in graph.reset_origins}
    step_summaries = tuple(
        StateStepSummary(
            state=str(state),
            purpose=spec.purpose,
            template=spec.template or "",
            exit_tools=tuple(sorted(spec.exit_tools)),
            allowed_next=tuple(str(nxt) for nxt in spec.allowed_next),
            require_all_exit_tools=spec.require_all_exit_tools,
            is_reset_origin=(str(state) in origins),
        )
        for state, spec in graph.specs.items()
    )
    return StateGraphSummary(
        graph_name=graph.name,
        role_name=role_name,
        source_workflow=source_workflow,
        reset_origins=tuple(str(item) for item in graph.reset_origins),
        steps=step_summaries,
        is_companion=is_companion,
    )


def summarize_companion_turn_gates(
    *,
    lead_cls: type[BaseAgent],
    role_name: str,
    sidecar_name: str,
    only_sidecar_dirs: Sequence[Path],
    prefixes: Sequence[str],
) -> StateGraphSummary | None:
    """Build a `StateGraphSummary` from `ExpectedToolCalls` gates declared on a companion role."""
    gates: list[ExpectedToolCalls] = []
    for _, member_val in inspect.getmembers(lead_cls):
        if isinstance(member_val, ExpectedToolCalls):
            gates.append(member_val)
    if not gates:
        return None
    gates.sort(key=lambda item: item.step)

    step_templates: list[str] = []
    for root in only_sidecar_dirs:
        for prefix in prefixes:
            role_dir = root / prefix
            if not role_dir.is_dir():
                continue
            for j2_path in sorted(role_dir.glob("*.j2")):
                if j2_path.name != "system.j2":
                    step_templates.append(j2_path.relative_to(root).as_posix())

    default_tpl = step_templates[0] if len(step_templates) == 1 else ""
    steps = tuple(
        StateStepSummary(
            state=gate.step,
            purpose=f"Fresh-context {role_name} supervision turn requiring `{', '.join(sorted(gate.tools))}`.",
            template=default_tpl or f"{prefixes[0]}/system.j2",
            exit_tools=tuple(sorted(gate.tools)),
            allowed_next=(gate.step,),
            require_all_exit_tools=gate.require_all,
            is_reset_origin=True,
        )
        for gate in gates
    )
    return StateGraphSummary(
        graph_name=f"{sidecar_name}/{role_name.lower()}",
        role_name=role_name,
        source_workflow=sidecar_name,
        reset_origins=tuple(step.state for step in steps),
        steps=steps,
        is_companion=True,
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


# ------------------------------------------------------------------
# FastMCP schema extraction, AST checks, and tool-drift auditing
# ------------------------------------------------------------------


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
    *,
    include_prefixes: frozenset[str] | None = None,
    extra_search_dirs: Sequence[Path] = (),
) -> tuple[int, int, list[str], list[str]]:
    """Parse `.j2` templates across every branch and check inheritance blocks and tool drift."""
    violations: list[str] = []
    advisories: list[str] = []
    seen_templates: set[str] = set()
    branch_count = 0

    resolved_dirs = tuple(Path(p).resolve() for p in prompts_dirs if Path(p).is_dir())
    if not resolved_dirs:
        return 0, 0, violations, advisories

    search_dirs = tuple(
        dict.fromkeys(
            (
                *(Path(p).resolve() for p in extra_search_dirs if Path(p).is_dir()),
                *resolved_dirs,
            )
        )
    )
    env = build_prompt_environment(search_dirs)
    for root in resolved_dirs:
        for j2_path in sorted(root.rglob("*.j2")):
            rel_name = j2_path.relative_to(root).as_posix()
            role_prefix = rel_name.split("/", 1)[0] if "/" in rel_name else ""
            if include_prefixes is not None and role_prefix not in include_prefixes:
                continue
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
    peer_tools = {
        peer_tool
        for peer_map in (workflow_all_role_schemas or {}).values()
        for peer_tool in peer_map
    }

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
            has_kwargs = bool(KWARG_NAME_RE.search(arg_text))
            looks_like_tool_call = TOOL_PREFIX_RE.match(tool_name) is not None or (
                has_kwargs
                and tool_name not in NON_TOOL_PYTHON_CALLS
                and tool_name not in peer_tools
            )
            if looks_like_tool_call and tool_name not in known_tokens:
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


# ------------------------------------------------------------------
# Multi-branch `M0..M3` cross-section rendering & context documents
# ------------------------------------------------------------------


def render_neutral_cross_sections(
    workflow_obj: BaseWorkflow,
    workflow_name: str,
    task_path: Path,
    prompts_dirs: Sequence[Path],
    state_graphs: Sequence[StateGraph[Any]],
    role_instances: Mapping[str, BaseAgent],
    role_schemas: Mapping[str, Mapping[str, Mapping[str, Any]]],
    *,
    companion_specs: Sequence[CompanionSidecarSpec] = (),
    has_explicit_references: bool = False,
    violations: list[str],
    advisories: list[str],
) -> dict[str, str]:
    """Render 100% untruncated `M0..M3` cross-sections across states, mode branches, and sidecars."""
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
        cleaned_text = text.strip("\n")
        sections[title] = cleaned_text
        schemas = all_workflow_tools if shared else role_schemas.get(role)
        target_text = cleaned_text if audit_text is None else audit_text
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
        raw_system = (agent.system_prompt or "").strip()
        if not raw_system:
            continue
        role_only_prompt = (
            raw_system.replace(common_system_text, "").strip()
            if common_system_text and common_system_text in raw_system
            else raw_system
        )
        display_prompt = (
            f"[Inherits Team :: COMMON_SYSTEM (M0)]\n\n{role_only_prompt}"
            if role_only_prompt != raw_system
            else raw_system
        )
        record_section(
            role_name,
            f"{role_name} :: SYSTEM (M0)",
            display_prompt,
            audit_text=role_only_prompt,
        )

    if env is not None:
        rendered_templates: set[str] = set()
        rendered_bodies_by_template: dict[str, list[str]] = defaultdict(list)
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
            pending_branch_probes: list[tuple[str, str, str, tuple[str, ...]]] = []

            for idx, step_spec in enumerate(graph.specs.values()):
                if not step_spec.template:
                    continue
                milestone = "M0" if idx == 0 else ("M2" if idx >= total_specs - 2 else "M1")
                title = f"{owning_role} :: {step_spec.state} ({milestone})"
                step_overrides = infer_state_context_overrides(
                    state_name=str(step_spec.state),
                    exit_tools=tuple(sorted(step_spec.exit_tools)),
                    workflow_obj=workflow_obj,
                    has_explicit_references=has_explicit_references,
                )
                try:
                    rendered_step = render_ast_probed(
                        env,
                        step_spec.template,
                        workflow_obj,
                        task_path,
                        role_schemas.get(owning_role, {}),
                        tuple(sorted(step_spec.exit_tools)),
                        context_overrides=step_overrides,
                    )
                    record_section(owning_role, title, rendered_step)
                    rendered_templates.add(step_spec.template)
                    rendered_bodies_by_template[step_spec.template].append(rendered_step)
                    pending_branch_probes.append(
                        (
                            str(step_spec.state),
                            milestone,
                            step_spec.template,
                            tuple(sorted(step_spec.exit_tools)),
                        )
                    )
                except (TemplateError, TypeError, AttributeError, ValueError) as err:
                    violations.append(f"[{workflow_name}::{title}] {err}")

            # Probe uncovered boolean mode flags (such as `menu_mode=true`) on graph templates.
            for state_label, milestone, template_rel, exit_tools in pending_branch_probes:
                for flag_name, default_bool in discover_boolean_mode_flags(env, template_rel):
                    flipped_val = not default_bool
                    with suppress(TemplateError, TypeError, AttributeError, ValueError):
                        variant_body = render_ast_probed(
                            env,
                            template_rel,
                            workflow_obj,
                            task_path,
                            role_schemas.get(owning_role, {}),
                            exit_tools,
                            context_overrides={flag_name: flipped_val},
                        )
                        if is_distinct_branch_variant(
                            variant_body,
                            rendered_bodies_by_template[template_rel],
                        ):
                            flag_tag = f"{flag_name}={'true' if flipped_val else 'false'}"
                            variant_title = (
                                f"{owning_role} :: {state_label} [{flag_tag}] ({milestone})"
                            )
                            record_section(owning_role, variant_title, variant_body)
                            rendered_bodies_by_template[template_rel].append(variant_body)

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

    # Render companion supervisory sidecar system & review cross-sections (`Checker`, `Watchdog`).
    for spec in companion_specs:
        milestone = "M2" if spec.role_name == "Checker" else "M3"
        raw_companion_sys = (spec.agent_instance.system_prompt or "").strip()
        if raw_companion_sys:
            sidecar_common = ""
            sidecar_render_fn = getattr(spec.sidecar_obj, "render_role_prompt", None)
            if callable(sidecar_render_fn):
                with suppress(Exception):
                    sidecar_common = str(sidecar_render_fn("common/system.j2")).strip()
            stripped_sys = raw_companion_sys
            inherits_common = False
            if common_system_text and common_system_text in stripped_sys:
                stripped_sys = stripped_sys.replace(common_system_text, "").strip()
                inherits_common = True
            elif sidecar_common and sidecar_common == common_system_text:
                stripped_sys = stripped_sys.replace(sidecar_common, "").strip()
                inherits_common = True
            companion_display = (
                f"[Inherits Team :: COMMON_SYSTEM (M0)]\n\n{stripped_sys}"
                if inherits_common and stripped_sys != raw_companion_sys
                else raw_companion_sys
            )
            audit_body = (
                raw_companion_sys.replace(sidecar_common, "").strip()
                if sidecar_common and sidecar_common in raw_companion_sys
                else stripped_sys
            )
            record_section(
                spec.role_name,
                f"{spec.role_name} :: SYSTEM ({milestone})",
                companion_display,
                audit_text=audit_body,
            )

        sidecar_env = build_prompt_environment(spec.prompts_dirs)
        seen_companion_tpls: set[str] = set()
        for root in spec.sidecar_obj.prompts_dirs:
            resolved_root = Path(root).resolve()
            for prefix in spec.prompt_prefixes:
                prefix_dir = resolved_root / prefix
                if not prefix_dir.is_dir():
                    continue
                for j2_path in sorted(prefix_dir.rglob("*.j2")):
                    rel_name = j2_path.relative_to(resolved_root).as_posix()
                    if rel_name in seen_companion_tpls or rel_name.endswith("/system.j2"):
                        continue
                    seen_companion_tpls.add(rel_name)
                    step_title = f"{spec.role_name} :: {j2_path.stem.upper()} ({milestone})"
                    try:
                        rendered_companion_step = render_ast_probed(
                            sidecar_env,
                            rel_name,
                            spec.sidecar_obj,
                            task_path,
                            role_schemas.get(spec.role_name, {}),
                        )
                        record_section(spec.role_name, step_title, rendered_companion_step)
                    except (TemplateError, TypeError, AttributeError, ValueError) as err:
                        advisories.append(
                            f"[{spec.sidecar_name}::{rel_name}] AST-probed render skipped: {err}"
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


def infer_state_context_overrides(
    *,
    state_name: str,
    exit_tools: tuple[str, ...],
    workflow_obj: BaseWorkflow,
    has_explicit_references: bool,
) -> dict[str, Any]:
    """Infer causal template context overrides implied by a `StateGraph` state and its exit tools."""
    overrides: dict[str, Any] = {}
    lowered_state = state_name.lower()
    targets_reference_adoption = "adopt_reference" in lowered_state or any(
        "reference_adoption" in tool or "no_viable_reference" in tool for tool in exit_tools
    )
    if targets_reference_adoption:
        overrides["can_adopt_references"] = True
        if workflow_obj.reference_sessions:
            overrides["reference_sessions"] = workflow_obj.reference_sessions
        elif not has_explicit_references:
            overrides["reference_sessions"] = [
                ReferenceSession(
                    name="<reference_session>",
                    directory=workflow_obj.session_directory.parent / "<reference_session>",
                )
            ]
    return overrides


def discover_boolean_mode_flags(
    env: Any,
    template_rel: str,
) -> list[tuple[str, bool]]:
    """Return `(var_name, default_bool)` mode flags declared via `| default(true/false)` in ASTs."""
    flags: dict[str, bool] = {}
    for tree in collect_template_chain_asts(env, template_rel):
        for node in tree.find_all(jnodes.Filter):
            if (
                node.name == "default"
                and isinstance(node.node, jnodes.Name)
                and node.args
                and isinstance(node.args[0], jnodes.Const)
                and isinstance(node.args[0].value, bool)
            ):
                var_name = node.node.name
                if var_name != "allow_remote_pr_actions":
                    flags.setdefault(var_name, node.args[0].value)
    return sorted(flags.items())


def is_distinct_branch_variant(
    candidate_body: str,
    existing_bodies: Sequence[str],
) -> bool:
    """Return `True` when flipping a boolean mode flag exposes new tool tokens or `>= 4` new lines."""
    normalized_candidate = candidate_body.strip()
    if not normalized_candidate:
        return False
    candidate_lines = {line.strip() for line in normalized_candidate.splitlines() if line.strip()}
    candidate_tools = set(BARE_TOOL_TOKEN_RE.findall(normalized_candidate)) | {
        m.group(1) for m in CALL_TOKEN_RE.finditer(normalized_candidate)
    }
    covered_lines: set[str] = set()
    covered_tools: set[str] = set()
    for body in existing_bodies:
        if body.strip() == normalized_candidate:
            return False
        covered_lines.update(line.strip() for line in body.splitlines() if line.strip())
        covered_tools.update(BARE_TOOL_TOKEN_RE.findall(body))
        covered_tools.update(m.group(1) for m in CALL_TOKEN_RE.finditer(body))
    if candidate_tools - covered_tools:
        return True
    return len(candidate_lines - covered_lines) >= 4


class ProbedAttrDict(dict[str, Any]):
    """Self-describing mapping for Jinja2 AST trial renders (`<owner.attr>` on unseen keys)."""

    def __init__(self, owner: str, initial: Mapping[str, Any] | None = None) -> None:
        super().__init__(initial or {})
        self.owner = owner

    def __missing__(self, key: str) -> str:
        placeholder = f"<{self.owner}.{key}>"
        self[key] = placeholder
        return placeholder

    def model_dump(self, **_kwargs: Any) -> ProbedAttrDict:
        """Support Pydantic `.model_dump(mode='json')` calls inside Jinja2 templates."""
        return ProbedAttrDict(self.owner, self)


def render_ast_probed(
    env: Any,
    template_rel: str,
    workflow_obj: BaseWorkflow,
    task_path: Path,
    role_schemas: Mapping[str, Any],
    preferred_tools: tuple[str, ...] = (),
    *,
    context_overrides: Mapping[str, Any] | None = None,
) -> str:
    """Synthesize self-describing `<var_name>` context from Jinja2 AST chains and render `template_rel`."""
    chain = collect_template_chain_asts(env, template_rel)
    undeclared: set[str] = set().union(*(meta.find_undeclared_variables(tree) for tree in chain))

    loop_attrs: dict[str, set[str]] = {}
    loop_tuples: dict[str, int] = {}
    numeric_vars: set[str] = set()
    string_vars: set[str] = set()
    printed_vars: set[str] = set()
    filter_defaults: dict[str, Any] = {}
    method_calls: set[tuple[str, str, bool]] = set()
    attr_map: dict[str, ProbedAttrDict] = {}

    def ensure_attr_owner(owner: str) -> ProbedAttrDict:
        existing = attr_map.get(owner)
        if existing is None:
            existing = ProbedAttrDict(owner)
            attr_map[owner] = existing
        return existing

    for tree in chain:
        for out_node in tree.find_all(jnodes.Output):
            for child in out_node.nodes:
                if isinstance(child, jnodes.Name):
                    printed_vars.add(child.name)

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
                owner_name = for_node.iter.node.name
                iter_attr = for_node.iter.attr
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
                            row_sample[attr] = f"<{attr}>"
                    ensure_attr_owner(owner_name)[iter_attr] = [row_sample]
                else:
                    ensure_attr_owner(owner_name)[iter_attr] = [f"<{owner_name}.{iter_attr}>"]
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
                    cursor_map: dict[str, Any] = ensure_attr_owner(cursor_node.name)
                    for depth, part in enumerate(full_chain[1:-1], start=1):
                        nested_owner = ".".join(full_chain[: depth + 1])
                        if not isinstance(cursor_map.get(part), dict):
                            cursor_map[part] = ProbedAttrDict(nested_owner)
                        cursor_map = cursor_map[part]
                    leaf = full_chain[-1]
                    if leaf in {"cost", "budget", "line", "revision", "number"}:
                        leaf_default: Any = 1
                    elif leaf.endswith(("_ids", "_files", "_paths")):
                        leaf_default = ["0"]
                    else:
                        leaf_default = f"<{'_'.join(full_chain)}>"
                    cursor_map.setdefault(leaf, leaf_default)
            elif isinstance(node, jnodes.Filter) and isinstance(node.node, jnodes.Name):
                var_name = node.node.name
                if node.name == "default" and node.args and isinstance(node.args[0], jnodes.Const):
                    filter_defaults.setdefault(var_name, node.args[0].value)
                    if isinstance(node.args[0].value, (int, float)) and not isinstance(
                        node.args[0].value, bool
                    ):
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

    def make_probed_method(
        owner_label: str,
        method_label: str,
        is_iterable: bool,
        owner_dict: Mapping[str, Any],
    ) -> Callable[..., Any]:
        def probed_method(*_args: Any, **_kwargs: Any) -> Any:
            if is_iterable:
                return [f"<{owner_label}.{method_label}>"]
            snapshot = {key: val for key, val in owner_dict.items() if not callable(val)}
            return defaultdict(lambda: ["score"], snapshot)

        return probed_method

    for owner, method_name, is_iterable in method_calls:
        owner_dict = ensure_attr_owner(owner)
        owner_dict[method_name] = make_probed_method(owner, method_name, is_iterable, owner_dict)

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
        "review_number": 1,
        "repository_root": str(workflow_obj.session_directory),
        "session_directory": workflow_obj.session_directory,
        "target_session_directory": workflow_obj.session_directory,
        "shared_directory": workflow_obj.shared_directory,
        "workspaces_directory": getattr(
            workflow_obj,
            "workspaces_directory",
            workflow_obj.session_directory / "workspaces",
        ),
        "output_directory": workflow_obj.session_directory.parent,
        "operator_intent_path": workflow_obj.shared_directory / "operator_intent.md",
        "allow_remote_pr_actions": False,
        "tool": submission_tool,
        "step_tool": submission_tool,
        "exploration_id": "0",
    }

    context: dict[str, Any] = {}
    for var_name in undeclared:
        if var_name in defaults:
            context[var_name] = defaults[var_name]
        elif var_name in {"knowledge_base", "shared_cache", "reference_sessions"} and hasattr(
            workflow_obj, var_name
        ):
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
            context[var_name] = [tuple(f"<{var_name}_{idx}>" for idx in range(1, tuple_width + 1))]
        elif var_name in loop_attrs:
            entry_obj: dict[str, Any] = ProbedAttrDict(f"{var_name}_item")
            ordered_paths = sorted(loop_attrs[var_name], key=lambda item: ("." not in item, item))
            for attr_path in ordered_paths:
                if "." in attr_path:
                    top_key, sub_key = attr_path.split(".", 1)
                    if not isinstance(entry_obj.get(top_key), dict):
                        entry_obj[top_key] = ProbedAttrDict(top_key)
                    entry_obj[top_key][sub_key] = f"<{top_key}.{sub_key}>"
                else:
                    entry_val: Any = (
                        ["module.py"] if attr_path == "target_modules" else f"<{attr_path}>"
                    )
                    entry_obj.setdefault(attr_path, entry_val)
            context[var_name] = [entry_obj] if entry_obj else [f"<{var_name}_item>"]
        elif var_name in attr_map:
            context[var_name] = attr_map[var_name]
        elif var_name in numeric_vars or var_name.endswith(("_number", "_count", "_index")):
            context[var_name] = 1
        elif (
            var_name in string_vars
            or var_name in printed_vars
            or var_name.endswith(
                (
                    "_path",
                    "_paths",
                    "_headline",
                    "_id",
                    "_name",
                    "_header",
                    "_reasons",
                    "mode",
                    "scope",
                )
            )
        ):
            context[var_name] = f"<{var_name}>"
        else:
            context[var_name] = []

    if context_overrides:
        context.update(context_overrides)

    render_fn = getattr(workflow_obj, "render_role_prompt", None)
    if callable(render_fn):
        return str(render_fn(template_rel, context))
    return str(env.get_template(template_rel).render(context))


def collect_check_context_documents(
    task_file: Path | None,
    reference_directories: Sequence[Path],
) -> tuple[ContextDocument, ...]:
    """Load `--task` and `--reference/shared/` text/script files without artificial 140-line limits."""
    documents: list[ContextDocument] = []

    if task_file is not None and task_file.expanduser().is_file():
        resolved_task = task_file.expanduser().resolve()
        content, byte_size, line_count, clipped = read_bounded_utf8_document(
            resolved_task,
            max_bytes=MAX_SINGLE_DOCUMENT_BYTES,
        )
        documents.append(
            ContextDocument(
                category="task",
                title=f"Task :: {resolved_task.name}",
                path=resolved_task,
                content=content,
                byte_size=byte_size,
                line_count=line_count,
                clipped=clipped,
                priority_rank=0,
            )
        )

    for ref_dir in reference_directories:
        resolved_ref = ref_dir.expanduser().resolve()
        shared_dir = resolved_ref / "shared"
        if not shared_dir.is_dir():
            continue
        candidate_files: list[tuple[int, str, Path]] = []
        for file_path in shared_dir.rglob("*"):
            if not file_path.is_file():
                continue
            rel_parts = file_path.relative_to(shared_dir).parts
            if any(part in SKIPPED_SHARED_DIRS or part.startswith(".") for part in rel_parts[:-1]):
                continue
            if (
                file_path.name.startswith(".")
                or file_path.suffix.lower() not in SHARED_INSPECTABLE_SUFFIXES
            ):
                continue
            rel_posix = file_path.relative_to(shared_dir).as_posix()
            rank = classify_shared_file_priority(rel_posix)
            candidate_files.append((rank, rel_posix, file_path))

        candidate_files.sort(key=lambda item: (item[0], item[1]))
        for rank, rel_posix, file_path in candidate_files:
            content, byte_size, line_count, clipped = read_bounded_utf8_document(
                file_path,
                max_bytes=MAX_SINGLE_DOCUMENT_BYTES,
            )
            documents.append(
                ContextDocument(
                    category="reference",
                    title=f"Ref ({resolved_ref.name}) :: shared/{rel_posix}",
                    path=file_path,
                    content=content,
                    byte_size=byte_size,
                    line_count=line_count,
                    clipped=clipped,
                    priority_rank=rank,
                )
            )
    return tuple(documents)


def classify_shared_file_priority(rel_posix: str) -> int:
    """Rank `--reference/shared/` files so charters, evaluators, locks, and daemons come first."""
    lowered = rel_posix.lower()
    base_name = Path(lowered).name
    is_top_level = "/" not in rel_posix
    if base_name in {
        "operator_intent.md",
        "decision_ledger.md",
        "experiment_runbook.md",
        "target_profile.md",
    }:
        return 1
    if any(
        token in base_name
        for token in ("eval", "verify", "judge", "score", "bench", "lock", "daemon", "runner")
    ):
        return 2 if is_top_level else 4
    if is_top_level and base_name.endswith((".md", ".sh", ".toml", ".json", ".yaml", ".yml")):
        return 3
    if is_top_level and "probe" not in base_name:
        return 4
    return 6 if is_top_level else 8


def read_bounded_utf8_document(
    path: Path,
    *,
    max_bytes: int,
) -> tuple[str, int, int, bool]:
    """Read UTF-8 text in full up to `max_bytes`, preserving head+tail only on oversized blobs."""
    raw_bytes = path.read_bytes()
    byte_size = len(raw_bytes)
    full_text = raw_bytes.decode("utf-8", errors="replace")
    line_count = len(full_text.splitlines())
    if byte_size <= max_bytes:
        return full_text, byte_size, line_count, False

    half = max_bytes // 2
    head_text = raw_bytes[:half].decode("utf-8", errors="replace")
    tail_text = raw_bytes[-half:].decode("utf-8", errors="replace")
    omitted_bytes = byte_size - (2 * half)
    bounded = (
        f"{head_text}\n\n"
        f"... [oversized file guard: omitted {omitted_bytes:,} middle bytes of {byte_size:,} B total] ...\n\n"
        f"{tail_text}"
    )
    return bounded, byte_size, line_count, True


def build_cognitive_check_prompt(
    bundle: WorkflowCheckBundle,
    context_documents: Sequence[ContextDocument],
) -> str:
    """Assemble the self-contained single-turn cognitive walkthrough, STPA, and pre-mortem prompt."""
    prompt_blocks = [
        f"# ForeRSI Single-Turn Read-Only Cognitive Walkthrough, STPA & Pre-Mortem (`{bundle.workflow_name}`)",
        (
            "All workflow state graphs, live MCP tool schemas, full untruncated rendered prompt "
            "cross-sections (`M0..M3`), task charter, and `--reference/shared/` evaluation/protocol "
            "files are provided inline below. You are running in a physically isolated single-turn "
            "read-only sandbox with NO external tools or shell access: do NOT attempt any tool "
            "calls. Layer 1 already verified template syntax, schema types, and graph reachability. "
            "Focus strictly on causal behavioral incentives, STPA control-loop gaps across worker "
            "and oversight roles (`Explorer`, `Experimenter`, `Checker`, `Watchdog`), cross-role "
            "contract mismatches, `--reference/shared/` evaluation or salt/cache/slot-lock pitfalls, "
            "and silent metric corruption. Keep the report crisp and scannable (under 900 words, "
            "top 6-8 highest-impact `P0 / P1 / P2` findings citing exact section titles, MCP tool "
            "names, and file/function identifiers, followed by 3-4 short pre-launch fixes)."
        ),
    ]

    if bundle.package_dir is not None:
        companion_line = (
            f" (companion sidecars: {', '.join(bundle.companion_workflows)})"
            if bundle.companion_workflows
            else ""
        )
        prompt_blocks.append(
            f"## Loaded Workflow Package\n- Workflow: `{bundle.workflow_name}` (`{bundle.workflow_spec}`){companion_line}\n- Package directory: `{bundle.package_dir}`"
        )

    if bundle.advisories:
        advisory_list = "\n".join(f"- {adv}" for adv in bundle.advisories)
        prompt_blocks.append(f"## Layer-1 Static Advisories\n{advisory_list}")

    if bundle.state_graphs:
        graph_lines = ["## StateGraph & Turn-Gate Topology"]
        for graph in bundle.state_graphs:
            origin_tag = ", ".join(graph.reset_origins) if graph.reset_origins else "entry"
            kind_tag = "companion sidecar" if graph.is_companion else "primary graph"
            graph_lines.append(
                f"### `{graph.graph_name}` (role `{graph.role_name}`, {kind_tag}, reset_origins: `{origin_tag}`)"
            )
            for step in graph.steps:
                exits = ", ".join(f"`{t}`" for t in step.exit_tools) or "none"
                nexts = ", ".join(f"`{n}`" for n in step.allowed_next) or "terminal"
                graph_lines.append(
                    f"- `{step.state}` (template `{step.template}`): exit via {exits} -> allowed_next {nexts}"
                )
        prompt_blocks.append("\n".join(graph_lines))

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
    prompt_blocks.append("\n".join(signature_lines))

    task_docs = [doc for doc in context_documents if doc.category == "task"]
    for doc in task_docs:
        prompt_blocks.append(
            f"## Task Specification (`{doc.path}`)\n```markdown\n{doc.content}\n```"
        )

    rendered_blocks = [
        f"### [{section_title}]\n```markdown\n{section_body}\n```"
        for section_title, section_body in bundle.cross_sections.items()
    ]
    prompt_blocks.append(
        "## Full Untruncated Rendered Cross-Sections (`M0..M3`)\n\n" + "\n\n".join(rendered_blocks)
    )

    ref_docs = [doc for doc in context_documents if doc.category == "reference"]
    if ref_docs:
        inlined_blocks: list[str] = ["## Referenced Session `shared/` Files"]
        omitted_manifest: list[str] = []
        used_bytes = 0
        for doc in ref_docs:
            inline_text = compact_shared_for_single_turn(
                doc.content,
                max_bytes=MAX_COGNITIVE_SINGLE_SHARED_BYTES,
            )
            doc_bytes = len(inline_text.encode("utf-8", errors="replace"))
            if used_bytes + doc_bytes <= MAX_COGNITIVE_SHARED_BUDGET_BYTES or not used_bytes:
                lang = doc.path.suffix.lstrip(".") or "text"
                inlined_blocks.append(
                    f"### `{doc.title}` (`{doc.path}`, {doc.line_count} lines)\n"
                    f"```{lang}\n{inline_text}\n```"
                )
                used_bytes += doc_bytes
            else:
                omitted_manifest.append(
                    f"- `{doc.title}` (`{doc.byte_size:,} B`, {doc.line_count} lines)"
                )
        if omitted_manifest:
            inlined_blocks.append(
                "### Additional Domain Probe/Helper Files Present in `shared/`\n"
                + "\n".join(omitted_manifest)
            )
        prompt_blocks.append("\n\n".join(inlined_blocks))

    return "\n\n".join(prompt_blocks)


def compact_shared_for_single_turn(content: str, *, max_bytes: int) -> str:
    """Keep `shared/` files under `max_bytes` intact; preserve head+tail on large single scripts."""
    encoded = content.encode("utf-8", errors="replace")
    if len(encoded) <= max_bytes:
        return content
    half = max_bytes // 2
    head = encoded[:half].decode("utf-8", errors="replace")
    tail = encoded[-half:].decode("utf-8", errors="replace")
    omitted = len(encoded) - (2 * half)
    return (
        f"{head}\n\n"
        f"# ... [large shared script condensed by {omitted:,} middle bytes to fit single-turn prompt budget] ...\n\n"
        f"{tail}"
    )
