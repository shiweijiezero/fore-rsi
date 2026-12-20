# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Thin Layer-2 read-only subprocess shell, harness resolution, and single-turn prompt builder."""

from __future__ import annotations

import re
import tempfile
import time
from collections.abc import Sequence
from contextlib import suppress
from pathlib import Path

from forersi.agent_runtimes import canonical_harness_name, get_agent_runtime_class
from forersi.agent_runtimes.pricing import estimate_call_cost
from forersi.config import AgentConfig, CanonicalHarness, Config
from forersi.workflow_runtimes.agent_scheduler import infer_model_family

from .cross_sections import collect_check_context_documents
from .models import ContextDocument, WorkflowCheckBundle, WorkflowCognitiveCheckResult

__all__ = [
    "build_cognitive_check_prompt",
    "resolve_check_harness",
    "run_workflow_cognitive_check",
]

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
MAX_COGNITIVE_SINGLE_SHARED_BYTES = 48_000
MAX_COGNITIVE_SHARED_BUDGET_BYTES = 96_000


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
                                 --> allocate `0o500` empty temp `cwd` (`extra_directories=()`)
                                 --> invoke `run_ephemeral_subagent(..., read_only=True)` in 1 turn
                                 --> estimate USD cost via `pricing.py` & clean temp sandbox
    """
    task_file = config.workflow.task
    if task_file is not None and task_file.is_file():
        task_text = task_file.read_text(encoding="utf-8", errors="replace")
    else:
        task_text = ""

    raw_model = config.workflow.entry_model
    clean_model = raw_model.strip() if (raw_model and raw_model.strip()) else None
    harness = await resolve_check_harness(config, task_text=task_text)

    if bundle.context_documents:
        context_docs = bundle.context_documents
    else:
        context_docs = collect_check_context_documents(task_file, reference_directories)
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
    clean_model = raw_model.strip() if (raw_model and raw_model.strip()) else None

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
            "Walk role-by-role and state-by-state across rendered prompts, tool permissions, "
            "`StateGraph` exit gates, and existing reference assets to audit two causal axes: "
            "(1) expected high-ceiling behavior vs. an opportunistic agent's least-resistance "
            "valid shortcut across the full lifecycle — primary multi-source study & full-source "
            "decomposition (vs. skimming summaries or rubber-stamping inherited artifacts in one "
            "turn), high-discrimination fast falsification probes (vs. skipping probes or writing "
            "lenient self-confirming checks), root-cause representation breakthroughs & "
            "architectural subtraction (vs. peripheral parameter busywork, stacked fallback shims, "
            "or partial delivery with deferred tails), full-workload anti-overfitting "
            "generalization & multi-branch synthesis, and whether oversight/blind-review "
            "first-screen telemetry detects and blocks those shortcuts on Lap 1 instead of "
            "rubber-stamping; and (2) STPA control-loop gaps, cross-role authority or timing "
            "contradictions, evaluation/cache/lock/isolation hazards in shared harnesses, and "
            "silent metric or attribution corruption. Keep the report crisp and scannable (under "
            "900 words, top 6-8 highest-impact `P0 / P1 / P2` findings citing exact section "
            "titles, MCP tool names, and file/function identifiers, followed by 3-4 short "
            "pre-launch fixes)."
        ),
    ]

    if bundle.package_dir is not None:
        companion_line = ""
        if bundle.companion_workflows:
            companion_line = f" (companion sidecars: {', '.join(bundle.companion_workflows)})"
        prompt_blocks.append(
            f"## Loaded Workflow Package\n"
            f"- Workflow: `{bundle.workflow_name}` (`{bundle.workflow_spec}`){companion_line}\n"
            f"- Package directory: `{bundle.package_dir}`"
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
                f"### `{graph.graph_name}` (role `{graph.role_name}`, {kind_tag}, "
                f"reset_origins: `{origin_tag}`)"
            )
            for step in graph.steps:
                exits = ", ".join(f"`{t}`" for t in step.exit_tools) or "none"
                nexts = ", ".join(f"`{n}`" for n in step.allowed_next) or "terminal"
                graph_lines.append(
                    f"- `{step.state}` (template `{step.template}`): "
                    f"exit via {exits} -> allowed_next {nexts}"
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
        f"# ... [large shared script condensed by {omitted:,} middle bytes "
        f"to fit single-turn prompt budget] ...\n\n"
        f"{tail}"
    )
