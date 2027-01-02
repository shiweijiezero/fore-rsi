# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Layer-2 zero-history read-only LLM logic walkthrough directly over real workflow sources."""

from __future__ import annotations

import asyncio
import dataclasses
import shutil
import time
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path

from mcp.server.mcpserver.exceptions import ToolError

from forersi.agent_runtimes import canonical_harness_name, get_agent_runtime_class
from forersi.agent_runtimes.authentication import (
    DEFAULT_HARNESS_DETECTION_ORDER,
    HARNESS_SUPPORTED_EFFORTS,
    default_effort_for_harness_model,
    default_harness_model,
    detect_default_harness,
)
from forersi.agent_runtimes.usage.pricing import estimate_call_cost
from forersi.config import CanonicalHarness, Config
from forersi.utils.paths import agent_accessible_temp_dir, prune_covered_directories
from forersi.utils.prompt_renderer import render_prompt_from_dirs
from forersi.workflow_runtimes.agent_scheduler import infer_model_family
from forersi.workflow_runtimes.evaluation.report import resolve_existing_private_eval_directory

from .hygiene import has_excluded_directory
from .models import (
    WorkflowCheckBundle,
    WorkflowCognitiveCheckResult,
    parse_pillar_verdicts,
    persist_workflow_check_report,
)

__all__ = [
    "DEFAULT_COGNITIVE_CHECK_TIMEOUT_SECONDS",
    "build_source_walkthrough_prompt",
    "resolve_check_harness",
    "run_workflow_cognitive_check",
]

DEFAULT_COGNITIVE_CHECK_TIMEOUT_SECONDS = 900.0
_PROMPTS_DIR = Path(__file__).resolve().parents[1] / "prompts"
_REFERENCE_ARTIFACT_CANDIDATES: tuple[str, ...] = (
    "explorations/exploration_map.md",
    "explorations/lineage.sqlite3",
    "report.md",
    "knowledge/index.md",
    "watchdog",
    "subworkflows/sidecar-watchdog/watchdog",
    "subworkflows/sidecar-checker/runtime/workflow/review_history",
    "runtime/harnesses",
    "runtime/workflow/heritage",
)


async def run_workflow_cognitive_check(
    bundle: WorkflowCheckBundle,
    *,
    config: Config | None = None,
    reference_directories: Sequence[Path] = (),
) -> WorkflowCognitiveCheckResult:
    """Run a zero-history read-only LLM walkthrough over real workflow `.py` and `.j2` files."""
    effective_config = config or Config()
    task_file = (
        effective_config.workflow.task
        if (effective_config.workflow.task and effective_config.workflow.task.is_file())
        else bundle.task_path
    )
    timeout_seconds = (
        effective_config.timeout
        if (effective_config.timeout and effective_config.timeout > 0)
        else DEFAULT_COGNITIVE_CHECK_TIMEOUT_SECONDS
    )
    harness = await resolve_check_harness(effective_config)
    if effective_config.workflow.entry_effort is not None:
        supported_efforts = HARNESS_SUPPORTED_EFFORTS[harness]
        if effective_config.workflow.entry_effort not in supported_efforts:
            supported_list = ", ".join(sorted(supported_efforts))
            raise ValueError(
                f"Harness {harness!r} does not support --effort "
                f"{effective_config.workflow.entry_effort!r} (supported: {supported_list})."
            )
    model = (effective_config.workflow.entry_model or "").strip() or default_harness_model(harness)

    runtime_cls = get_agent_runtime_class(harness)
    binary = await runtime_cls.ensure_installed()
    resolved_references = tuple(
        dict.fromkeys(
            path.expanduser().resolve() for path in reference_directories if path.is_dir()
        )
    )
    source_roots = prune_covered_directories(
        [d for d in (*bundle.source_dirs, Path(__file__).resolve().parents[1]) if d.is_dir()]
    )
    private_eval_dirs = tuple(
        private_eval
        for ref in resolved_references
        if (private_eval := resolve_existing_private_eval_directory(ref)) is not None
        and not private_eval.is_relative_to(ref)
    )
    task_dirs = (task_file.resolve().parent,) if (task_file and task_file.is_file()) else ()
    extra_directories = tuple(
        dict.fromkeys((*source_roots, *resolved_references, *private_eval_dirs, *task_dirs))
    )
    started_at = time.monotonic()

    with agent_accessible_temp_dir(prefix="frsi-check-") as workdir:
        workdir_path = workdir.resolve()
        staged_source_files: dict[Path, Path] = {}
        staged_readonly_paths: list[Path] = []
        try:
            if bundle.source_files:
                staged_dir = workdir_path / "workflow_sources"
                used_names: set[str] = set()
                for idx, raw_file in enumerate(bundle.source_files, start=1):
                    resolved_file = raw_file.expanduser().resolve()
                    if not resolved_file.is_file() or any(
                        resolved_file.is_relative_to(root) for root in extra_directories
                    ):
                        continue
                    staged_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
                    staged_name = resolved_file.name
                    if staged_name in used_names:
                        staged_name = f"{idx:02d}_{staged_name}"
                    used_names.add(staged_name)
                    staged_path = (staged_dir / staged_name).resolve()
                    shutil.copy2(resolved_file, staged_path)
                    with suppress(OSError):
                        staged_path.chmod(0o444)
                        staged_readonly_paths.append(staged_path)
                    staged_source_files[resolved_file] = staged_path
            prompt = build_source_walkthrough_prompt(
                bundle,
                task_file=task_file,
                reference_directories=resolved_references,
                staged_source_files=staged_source_files,
                skills=effective_config.workflow.skills or bundle.skills,
                knowledge=effective_config.workflow.knowledge or bundle.knowledge,
            )
            try:
                ephemeral_result = await runtime_cls.run_ephemeral_subagent_with_failover(
                    binary,
                    prompt=prompt,
                    cwd=workdir_path,
                    model=model,
                    effort=(
                        effective_config.workflow.entry_effort
                        or default_effort_for_harness_model(harness, model)
                    ),
                    timeout_seconds=timeout_seconds,
                    extra_directories=extra_directories,
                    read_only=True,
                    max_cost_usd=effective_config.budget,
                )
            except ToolError as error:
                raise RuntimeError(str(error)) from error
        finally:
            for staged_path in staged_readonly_paths:
                with suppress(OSError):
                    staged_path.chmod(0o600)

    resolved_harness = ephemeral_result.harness or harness
    resolved_model = ephemeral_result.model or model
    has_provider_cost = (
        ephemeral_result.provider_cost_usd is not None and ephemeral_result.provider_cost_usd > 0.0
    )
    if has_provider_cost:
        assert ephemeral_result.provider_cost_usd is not None
        cost_usd, is_priced = float(ephemeral_result.provider_cost_usd), True
    elif ephemeral_result.accumulated_cost_usd is not None and ephemeral_result.is_priced:
        cost_usd, is_priced = float(ephemeral_result.accumulated_cost_usd), True
    else:
        cost_usd, is_priced = estimate_call_cost(
            resolved_model,
            input_tokens=ephemeral_result.input_tokens,
            cache_read_tokens=ephemeral_result.cache_read_tokens,
            cache_write_tokens=ephemeral_result.cache_write_tokens,
            cache_write_1h_tokens=ephemeral_result.cache_write_1h_tokens,
            output_tokens=ephemeral_result.output_tokens,
            peak_input_tokens=ephemeral_result.peak_input_tokens,
            provider_cost_usd=ephemeral_result.provider_cost_usd,
        )
    budget_stopped = ephemeral_result.budget_exceeded or (
        effective_config.budget is not None and cost_usd > effective_config.budget
    )
    if not budget_stopped and ephemeral_result.timed_out:
        raise RuntimeError(
            f"Workflow check timed out after {timeout_seconds:g}s on `{resolved_harness}`."
        )

    raw_output = (ephemeral_result.output or "").strip()
    if budget_stopped:
        budget_banner = (
            f"> Budget cap reached (${cost_usd:.4f}); partial audit output preserved below."
        )
        output_text = f"{budget_banner}\n\n{raw_output}" if raw_output else budget_banner
    else:
        output_text = raw_output
    total_input_tokens = (
        ephemeral_result.input_tokens
        + ephemeral_result.cache_read_tokens
        + ephemeral_result.cache_write_tokens
    )
    verdicts = () if budget_stopped else parse_pillar_verdicts(output_text)
    result = WorkflowCognitiveCheckResult(
        harness=resolved_harness,
        model=resolved_model,
        output=output_text,
        input_tokens=total_input_tokens,
        output_tokens=ephemeral_result.output_tokens,
        cost_usd=cost_usd,
        is_priced=is_priced,
        elapsed_seconds=max(0.0, time.monotonic() - started_at),
        pillar_verdicts=verdicts,
        budget_stopped=budget_stopped,
    )
    return dataclasses.replace(
        result,
        report_path=persist_workflow_check_report(bundle=bundle, result=result),
    )


async def resolve_check_harness(config: Config) -> CanonicalHarness:
    """Resolve an installed, signed-in CLI harness for Layer-2 pre-flight walkthrough."""
    model = (config.workflow.entry_model or "").strip() or None
    require_budget = config.budget is not None
    required_effort = config.workflow.entry_effort
    if config.workflow.harness is not None:
        harness = canonical_harness_name(config.workflow.harness)
        if not await get_agent_runtime_class(harness).ensure_ephemeral_standby(model=model):
            raise RuntimeError(f"Harness {harness!r} is not installed or signed in.")
        return harness

    family_harnesses = {
        "google": ("antigravity", "pi"),
        "anthropic": ("claude",),
        "openai": ("pi", "codex"),
    }
    detected = await asyncio.to_thread(detect_default_harness)
    raw_order = (
        *(("pi",) if model and "/" in model else ()),
        *(family_harnesses.get(infer_model_family("", model), ()) if model else ()),
        *((detected,) if detected is not None else ()),
        *DEFAULT_HARNESS_DETECTION_ORDER,
    )
    for candidate in dict.fromkeys(
        canonical_harness_name(raw_name.lower()) for raw_name in raw_order if raw_name
    ):
        runtime_cls = get_agent_runtime_class(candidate)
        if not runtime_cls.supports_ephemeral_subagent:
            continue
        if require_budget and not runtime_cls.supports_ephemeral_budget:
            continue
        if (
            required_effort is not None
            and required_effort not in HARNESS_SUPPORTED_EFFORTS[candidate]
        ):
            continue
        if await runtime_cls.ensure_ephemeral_standby(model=model):
            return candidate
    if require_budget or required_effort is not None:
        constraints: list[str] = []
        if require_budget:
            constraints.append("--budget")
        if required_effort is not None:
            constraints.append(f"--effort {required_effort!r}")
        raise RuntimeError(
            f"No signed-in ForeRSI CLI harness supports {' and '.join(constraints)}; "
            "pass `--harness` explicitly or `--static-only`."
        )
    raise RuntimeError("No signed-in ForeRSI CLI harness available; pass `--static-only`.")


def _discover_reference_session(ref_dir: Path) -> dict[str, object]:
    """Collect existing primary session evidence paths under a read-only `--reference` directory."""
    resolved = ref_dir.resolve()
    artifacts = [
        str(candidate)
        for rel_path in _REFERENCE_ARTIFACT_CANDIDATES
        if (candidate := resolved / rel_path).exists()
    ]
    if (private_eval := resolve_existing_private_eval_directory(resolved)) is not None:
        artifacts.append(str(private_eval))
    return {"root": str(resolved), "artifacts": artifacts}


def build_source_walkthrough_prompt(
    bundle: WorkflowCheckBundle,
    *,
    task_file: Path | None = None,
    reference_directories: Sequence[Path] = (),
    staged_source_files: Mapping[Path, Path] | None = None,
    skills: Sequence[str] = (),
    knowledge: Sequence[str] = (),
) -> str:
    """Build a read-only walkthrough prompt pointing directly to real `.py` and `.j2` files."""
    runtime_root = Path(__file__).resolve().parents[1]
    staged_map = {
        orig.expanduser().resolve(): staged.expanduser().resolve()
        for orig, staged in (staged_source_files or {}).items()
    }
    staged_python_files: list[dict[str, str]] = []
    direct_source_files: list[Path] = []
    for file_path in bundle.source_files:
        resolved_file = file_path.expanduser().resolve()
        if not resolved_file.is_file():
            continue
        if (staged_copy := staged_map.get(resolved_file)) is not None:
            staged_python_files.append({"path": str(staged_copy), "original": str(resolved_file)})
        else:
            direct_source_files.append(resolved_file)
    python_files = list(
        dict.fromkeys(
            (
                *direct_source_files,
                *(
                    file_path.resolve()
                    for source_dir in bundle.source_dirs
                    if source_dir.name not in ("prompts", "standards")
                    for file_path in sorted(source_dir.rglob("*.py"))
                    if not has_excluded_directory(file_path, relative_to=source_dir)
                ),
            )
        )
    )
    template_files = list(
        dict.fromkeys(
            file_path.resolve()
            for source_dir in bundle.source_dirs
            for file_path in sorted(source_dir.rglob("*.j2"))
            if not has_excluded_directory(file_path, relative_to=source_dir)
        )
    )
    graph_lines = [
        f"- `{graph.graph_name}` ({graph.role_name}): "
        + "; ".join(
            f"{state}->[{','.join(next_states)}]" for state, _, _, next_states in graph.steps
        )
        for graph in bundle.state_graphs
    ]
    tool_lines = [
        f"- `{role_name}`: "
        + ", ".join(
            f"`{tool_name}({','.join(f'{param}*' if param in set(meta.get('required', ())) else param for param in meta.get('properties', ()))})`"
            for tool_name, meta in sorted(role_tools.items())
        )
        for role_name, role_tools in bundle.mcp_schemas.items()
    ]
    resolved_task = (
        str(task_file.resolve()) if (task_file is not None and task_file.is_file()) else None
    )
    reference_sessions = [_discover_reference_session(ref_dir) for ref_dir in reference_directories]
    effective_skills = tuple(
        dict.fromkeys(str(item).strip() for item in (skills or bundle.skills) if str(item).strip())
    )
    effective_knowledge = tuple(
        dict.fromkeys(
            str(item).strip() for item in (knowledge or bundle.knowledge) if str(item).strip()
        )
    )
    return render_prompt_from_dirs(
        "workflow_check/walkthrough.j2",
        (_PROMPTS_DIR,),
        {
            "workflow_name": bundle.workflow_name,
            "workflow_spec": bundle.workflow_spec,
            "source_dirs": [str(directory) for directory in bundle.source_dirs],
            "runtime_root": str(runtime_root),
            "staged_python_files": staged_python_files,
            "python_files": [str(file_path) for file_path in python_files],
            "template_files": [str(file_path) for file_path in template_files],
            "task_file": resolved_task,
            "reference_sessions": reference_sessions,
            "graph_lines": graph_lines,
            "tool_lines": tool_lines,
            "skills": list(effective_skills),
            "knowledge": list(effective_knowledge),
        },
    ).strip()
