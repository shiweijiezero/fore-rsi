# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Multi-branch `M0..M3` cross-section rendering and read-only `--task`/`--reference` loading."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from jinja2 import TemplateError
from jinja2 import nodes as jnodes

from forersi.utils.prompt_renderer import build_prompt_environment
from forersi.workflow_runtimes import turn1_briefing
from forersi.workflow_runtimes.base_agent import BaseAgent
from forersi.workflow_runtimes.base_workflow import BaseWorkflow, ReferenceSession
from forersi.workflow_runtimes.state_graph import StateGraph
from forersi.workflow_runtimes.telemetry_header import build_zero_prose_telemetry_header

from .ast_probe import (
    discover_boolean_mode_flags,
    is_distinct_branch_variant,
    render_ast_probed,
)
from .graph_contracts import match_role_for_graph
from .models import ContextDocument, StateGraphSummary

__all__ = [
    "CompanionSidecarSpec",
    "collect_check_context_documents",
    "render_neutral_cross_sections",
]

type DriftAuditor = Callable[..., tuple[list[str], list[str]]]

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


# ------------------------------------------------------------------
# Multi-branch `M0..M3` cross-section rendering
# ------------------------------------------------------------------


def render_neutral_cross_sections(
    *,
    workflow_obj: BaseWorkflow,
    workflow_name: str,
    task_path: Path,
    prompts_dirs: Sequence[Path],
    state_graphs: Sequence[StateGraph[Any]],
    role_instances: Mapping[str, BaseAgent],
    role_schemas: Mapping[str, Mapping[str, Mapping[str, Any]]],
    companion_specs: Sequence[CompanionSidecarSpec] = (),
    has_explicit_references: bool = False,
    drift_auditor: DriftAuditor,
) -> tuple[dict[str, str], list[str], list[str]]:
    """Render 100% untruncated `M0..M3` cross-sections across states, mode branches, and sidecars."""
    sections: dict[str, str] = {}
    violations: list[str] = []
    advisories: list[str] = []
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
            drift_v, drift_a = drift_auditor(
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
        if common_system_text and common_system_text in raw_system:
            role_only_prompt = raw_system.replace(common_system_text, "").strip()
            display_prompt = f"[Inherits Team :: COMMON_SYSTEM (M0)]\n\n{role_only_prompt}"
        else:
            role_only_prompt = raw_system
            display_prompt = raw_system
        record_section(
            role_name,
            f"{role_name} :: SYSTEM (M0)",
            display_prompt,
            audit_text=role_only_prompt,
        )

    if env is not None:
        render_graph_and_extra_templates(
            env=env,
            workflow_obj=workflow_obj,
            workflow_name=workflow_name,
            task_path=task_path,
            prompts_dirs=prompts_dirs,
            state_graphs=state_graphs,
            role_schemas=role_schemas,
            has_explicit_references=has_explicit_references,
            record_section=record_section,
            violations=violations,
            advisories=advisories,
        )

    for spec in companion_specs:
        render_companion_sidecar_sections(
            spec=spec,
            parent_workflow_obj=workflow_obj,
            common_system_text=common_system_text,
            task_path=task_path,
            role_schemas=role_schemas,
            record_section=record_section,
            advisories=advisories,
        )

    render_oversight_sections(
        workflow_obj=workflow_obj,
        role_instances=role_instances,
        record_section=record_section,
    )
    return sections, violations, advisories


def render_graph_and_extra_templates(
    *,
    env: Any,
    workflow_obj: BaseWorkflow,
    workflow_name: str,
    task_path: Path,
    prompts_dirs: Sequence[Path],
    state_graphs: Sequence[StateGraph[Any]],
    role_schemas: Mapping[str, Mapping[str, Mapping[str, Any]]],
    has_explicit_references: bool,
    record_section: Callable[..., None],
    violations: list[str],
    advisories: list[str],
) -> None:
    """Render all `StateGraph` step templates, boolean mode variants, and standalone `.j2` files."""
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
        owning_role, _ = match_role_for_graph(graph, role_schemas)
        total_specs = len(graph.specs)
        pending_branch_probes: list[tuple[str, str, str, tuple[str, ...]]] = []

        for idx, step_spec in enumerate(graph.specs.values()):
            if not step_spec.template:
                continue
            milestone = step_milestone_tag(idx, total_specs)
            title = f"{owning_role} :: {step_spec.state} ({milestone})"
            exit_tools = tuple(sorted(step_spec.exit_tools))
            step_overrides = infer_state_context_overrides(
                state_name=str(step_spec.state),
                exit_tools=exit_tools,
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
                    exit_tools,
                    context_overrides=step_overrides,
                )
                record_section(owning_role, title, rendered_step)
                rendered_templates.add(step_spec.template)
                rendered_bodies_by_template[step_spec.template].append(rendered_step)
                pending_branch_probes.append(
                    (str(step_spec.state), milestone, step_spec.template, exit_tools)
                )
            except (TemplateError, TypeError, AttributeError, ValueError) as err:
                violations.append(f"[{workflow_name}::{title}] {err}")

        # Stage: probe uncovered boolean mode flags (such as `menu_mode=true`) on graph templates.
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
                        flag_literal = "true" if flipped_val else "false"
                        variant_title = (
                            f"{owning_role} :: {state_label} "
                            f"[{flag_name}={flag_literal}] ({milestone})"
                        )
                        record_section(owning_role, variant_title, variant_body)
                        rendered_bodies_by_template[template_rel].append(variant_body)

    for root in prompts_dirs:
        for j2_path in sorted(root.rglob("*.j2")):
            rel_name = j2_path.relative_to(root).as_posix()
            if rel_name in (rendered_templates | extended_parents):
                continue
            if rel_name.startswith(("common/", "principles/")) or rel_name.endswith("/system.j2"):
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
                advisories.append(f"[{workflow_name}::{rel_name}] AST-probed render skipped: {err}")


def render_companion_sidecar_sections(
    *,
    spec: CompanionSidecarSpec,
    parent_workflow_obj: BaseWorkflow,
    common_system_text: str,
    task_path: Path,
    role_schemas: Mapping[str, Mapping[str, Mapping[str, Any]]],
    record_section: Callable[..., None],
    advisories: list[str],
) -> None:
    """Render system and turn-review prompt cross-sections for one companion sidecar role."""
    milestone = "M2" if spec.role_name == "Checker" else "M3"
    resolve_target_fn = getattr(spec.sidecar_obj, "resolve_target_session_dir", None)
    resolved_target_dir = (
        resolve_target_fn()
        if callable(resolve_target_fn)
        else parent_workflow_obj.session_directory
    ) or parent_workflow_obj.session_directory
    sidecar_overrides = {
        "target_session_directory": resolved_target_dir,
        "operator_intent_path": resolved_target_dir / "shared" / "operator_intent.md",
    }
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
        if inherits_common and stripped_sys != raw_companion_sys:
            companion_display = f"[Inherits Team :: COMMON_SYSTEM (M0)]\n\n{stripped_sys}"
        else:
            companion_display = raw_companion_sys
        if sidecar_common and sidecar_common in raw_companion_sys:
            audit_body = raw_companion_sys.replace(sidecar_common, "").strip()
        else:
            audit_body = stripped_sys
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
                        context_overrides=sidecar_overrides,
                    )
                    record_section(spec.role_name, step_title, rendered_companion_step)
                except (TemplateError, TypeError, AttributeError, ValueError) as err:
                    advisories.append(
                        f"[{spec.sidecar_name}::{rel_name}] AST-probed render skipped: {err}"
                    )


def render_oversight_sections(
    *,
    workflow_obj: BaseWorkflow,
    role_instances: Mapping[str, BaseAgent],
    record_section: Callable[..., None],
) -> None:
    """Render `Zero-Prose Telemetry Header` and `Turn1Briefing` oversight cross-sections."""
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


def step_milestone_tag(index: int, total_specs: int) -> str:
    """Assign `M0` (entry), `M1` (active loop), or `M2` (settlement) milestone tags."""
    if index == 0:
        return "M0"
    if index >= total_specs - 2:
        return "M2"
    return "M1"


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
    if "study_primary" in lowered_state and has_explicit_references:
        overrides["study_mode"] = "refresh_reference_ceiling"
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


# ------------------------------------------------------------------
# Read-only `--task` and `--reference/shared/` context document loader
# ------------------------------------------------------------------


def collect_check_context_documents(
    task_file: Path | None,
    reference_directories: Sequence[Path],
) -> tuple[ContextDocument, ...]:
    """Load `--task` and `--reference/shared/` text/script files without 140-line limits."""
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
