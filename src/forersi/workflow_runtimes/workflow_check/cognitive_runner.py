# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Thin Layer-2 read-only subprocess shell, harness resolution, and four-trajectory prompt builder."""

from __future__ import annotations

import re
import tempfile
import time
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path

from forersi.agent_runtimes import canonical_harness_name, get_agent_runtime_class
from forersi.agent_runtimes.pricing import estimate_call_cost
from forersi.config import AgentConfig, CanonicalHarness, Config
from forersi.workflow_runtimes.agent_scheduler import infer_model_family

from .cross_sections import (
    collect_check_context_documents,
    deduplicate_shared_principle_blocks,
    render_core_principles_text,
)
from .models import (
    ContextDocument,
    StateGraphSummary,
    WorkflowCheckBundle,
    WorkflowCognitiveCheckResult,
)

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
    """Run a single-turn physically read-only four-trajectory equilibrium & STPA check.

    Called by `forersi check` (headless `--detach` mode and `WorkflowCheckApp` background worker).

    Execution flow:
        resolve safe CLI harness --> assemble untruncated outer + coupled inner cross-sections
                                      + Python control-loop IR + Def-Use table + S1/S2 telemetry
                                      + `StateGraph` + MCP signatures + `--task` & `shared/` files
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
    """Assemble the self-contained single-turn four-trajectory adversarial equilibrium & STPA prompt."""
    inner = bundle.coupled_inner_bundle
    prompt_blocks = [
        f"# ForeRSI Single-Turn Read-Only Adversarial Equilibrium & STPA Pre-Mortem (`{bundle.workflow_name}`)",
        (
            "All workflow state graphs, Python orchestration control-loop IR tables, cross-state "
            "Def-Use dataflow edges, live FastMCP tool schemas, full untruncated rendered prompt "
            "cross-sections (`M0..M3`), non-empty synthetic telemetry projections (`S1` and `S2`), "
            "task charter, and `--reference/shared/` evaluation files are provided inline below.\n\n"
            "You are running in a physically isolated single-turn read-only sandbox with NO external "
            "tools or shell access: do NOT attempt any tool calls. Layer 1 already verified template "
            "syntax, JSON schemas, and graph reachability. Do NOT compress your reasoning into brief "
            "bullet slogans: trace full multi-step behavioral equilibria and control loops across "
            "every role, prompt, Python lifecycle rule, and MCP exit gate along four mandatory "
            "closed-loop trajectories:\n"
            "1. Trajectory 1 (Primary Study to Implementation, Capability Probes, True Training "
            "Convergence to Target, Output Behavioral Anatomy & Blind Promotion Equilibrium): "
            "Trace an opportunistic agent maximizing approval probability per unit of effort from "
            "`STUDY_PRIMARY` through `SELECT_DIRECTION`, `IMPLEMENT_AND_PROBE`, evaluation, "
            "`CONCLUDE_EXPLORATION`, and `BLIND_CHECK`. Test whether it can study external high-floor "
            "open-source code in `STUDY_PRIMARY` yet discard it to hand-roll low-grade logic around a "
            "weak `#0`; pass `IMPLEMENT_AND_PROBE` via no-op validation hooks or crash-only syntax "
            "scripts without discriminating capability probes, without verifying whether training "
            "actually converged to expected target regimes (versus under-trained runs or unconverged "
            "curves), and without dissecting raw output behavior and failure distributions; and still "
            "earn high `mature` promotion rates from a fresh blind `Checker` whose first-screen ledger "
            "or envelope only compares against `#0` or omits `shared/target_profile.md` and "
            "`shared/research_corpus.md`.\n"
            "2. Trajectory 2 (Supervisory Wakeup Frequency Times Cold-Start Re-Read Cost & "
            "Cross-Layer Controller Resonance): Using the Python `RoleLifecycleSummary` and "
            "`WakeupSubscriptionFact` / `wakeup_overlaps` tables, evaluate `wakeup_frequency * "
            "context_rebuild_cost` for every supervisory controller. Check whether any periodic or "
            "pulse-driven observer calls `reset_conversation()` unconditionally after routine "
            "`action='observe'` check-ins (destroying prompt KV cache and forcing multi-turn cold "
            "disk re-reads on every wake), whether outer and inner controllers subscribe to identical "
            "`InFlightPulseMonitor` thresholds without cascade bandwidth separation, whether inner "
            "controller interventions cascade into immediate second outer wakeups or clamp slow-loop "
            "event step sizes to `1` across fast screening stages, and whether first-screen telemetry "
            "hides supervisory versus worker token/USD share.\n"
            "3. Trajectory 3 (Process-Compliant Oversight Blindness, Second-Hand Counter Reliance & "
            "Sub-Floor Multi-Node Stagnation): Inspect the rendered `S1` (incremental micro-gains "
            "over weak `#0` far below known external floors) and `S2` (10-node process-compliant "
            "plateau without target convergence) telemetry projections alongside `Watchdog` and outer "
            "`Supervisor` prompts. Trace whether `#0`-anchored stall detectors stay at `0` during "
            "sub-floor micro-gains, whether clean surface hygiene counters induce `Watchdog` to emit "
            "endless `observe` verdicts while trusting second-hand counters over primary source diffs, "
            "training trajectories, and raw output artifacts, and whether outer supervision gets "
            "pulled into minor plumbing/lease repairs instead of evolving core workflow probe and "
            "promotion contracts.\n"
            "4. Trajectory 4 (StateGraph Transition Boundaries, `.workflow-switch` Pinning Isolation "
            "& Shared Evaluation/Lock Integrity): Audit state transition gates, in-flight node "
            "workflow pinning versus `<1ms` fault rollback during `.workflow-switch`, hardware unit "
            "lease release on kicks/failovers, and `--reference/shared/` evaluation harness lock, "
            "cache, and leakage safety.\n\n"
            "Structure your output clearly with: (A) a 4-row Trajectory Verdict Matrix (`Trajectory "
            "1..4`, verdict `PASS | AT-RISK | BROKEN`, dominant equilibrium failure mode), (B) full "
            "`P0 / P1 / P2` causal failure chains citing exact `[Section Title]`, Python `file:line` "
            "locations from the IR tables, and MCP tool parameter names, and (C) root-cause structural "
            "remedies in upstream state ownership, first-screen telemetry representation, conversation "
            "continuity, or cascade frequency separation (never local regex bans or single-case if-patches)."
        ),
    ]

    pkg_lines = ["## Loaded Workflow Topology"]
    companion_note = (
        f" (companion sidecars: {', '.join(bundle.companion_workflows)})"
        if bundle.companion_workflows
        else ""
    )
    pkg_lines.append(
        f"- Primary workflow: `{bundle.workflow_name}` (`{bundle.workflow_spec}`){companion_note}"
    )
    if bundle.package_dir is not None:
        pkg_lines.append(f"- Primary package directory: `{bundle.package_dir}`")
    if inner is not None:
        inner_comp = (
            f" (inner companion sidecars: {', '.join(inner.companion_workflows)})"
            if inner.companion_workflows
            else ""
        )
        pkg_lines.append(
            f"- Coupled inner workflow (mounted in same sandbox): "
            f"`{inner.workflow_name}` (`{inner.workflow_spec}`){inner_comp}"
        )
        if inner.package_dir is not None:
            pkg_lines.append(f"- Coupled inner package directory: `{inner.package_dir}`")
    prompt_blocks.append("\n".join(pkg_lines))

    merged_advisories = list(
        dict.fromkeys(
            (
                *bundle.advisories,
                *(inner.advisories if inner is not None else ()),
            )
        )
    )
    if merged_advisories:
        advisory_list = "\n".join(f"- {adv}" for adv in merged_advisories)
        prompt_blocks.append(f"## Layer-1 Zero-Magic Static Advisories\n{advisory_list}")

    if bundle.role_lifecycles or bundle.wakeup_subscriptions or bundle.artifact_dataflows:
        prompt_blocks.append(format_orchestration_ir_markdown(bundle))

    all_graphs: list[tuple[str, StateGraphSummary]] = [
        (bundle.workflow_name, g) for g in bundle.state_graphs
    ]
    if inner is not None:
        all_graphs.extend((f"inner:{inner.workflow_name}", g) for g in inner.state_graphs)
    if all_graphs:
        graph_lines = ["## StateGraph & Turn-Gate Topology"]
        for owner_tag, graph in all_graphs:
            origin_tag = ", ".join(graph.reset_origins) if graph.reset_origins else "entry"
            kind_tag = "companion sidecar" if graph.is_companion else "primary graph"
            graph_lines.append(
                f"### `[{owner_tag}] {graph.graph_name}` (role `{graph.role_name}`, {kind_tag}, "
                f"reset_origins: `{origin_tag}`)"
            )
            for step in graph.steps:
                exits = ", ".join(f"`{t}`" for t in step.exit_tools) or "none"
                nexts = ", ".join(f"`{n}`" for n in step.allowed_next) or "terminal"
                graph_lines.append(
                    f"- `{step.state}` (template `{step.template}`): "
                    f"exit via {exits} -> allowed_next {nexts} | {step.purpose}"
                )
        prompt_blocks.append("\n".join(graph_lines))

    signature_lines = ["## Live Role MCP Tool Signatures"]
    append_mcp_signatures(signature_lines, bundle.workflow_name, bundle.mcp_schemas)
    if inner is not None:
        append_mcp_signatures(
            signature_lines,
            f"coupled-inner:{inner.workflow_name}",
            inner.mcp_schemas,
        )
    prompt_blocks.append("\n".join(signature_lines))

    task_docs = [doc for doc in context_documents if doc.category == "task"]
    for doc in task_docs:
        prompt_blocks.append(
            f"## Task Specification (`{doc.path}`)\n```markdown\n{doc.content}\n```"
        )

    combined_sections: dict[str, str] = dict(bundle.cross_sections)
    if inner is not None:
        for inner_title, inner_body in inner.cross_sections.items():
            combined_sections[f"[Inner {inner.workflow_name}] {inner_title}"] = inner_body

    core_principles_text = render_core_principles_text()
    deduped_combined, _ = deduplicate_shared_principle_blocks(
        combined_sections, core_principles_text
    )
    rendered_blocks = [
        f"### [{section_title}]\n```markdown\n{section_body}\n```"
        for section_title, section_body in deduped_combined.items()
    ]
    prompt_blocks.append(
        "## Full Untruncated Rendered Cross-Sections & Non-Empty S1/S2 Telemetry (`M0..M3`)\n\n"
        + "\n\n".join(rendered_blocks)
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


def format_orchestration_ir_markdown(bundle: WorkflowCheckBundle) -> str:
    """Format Python control-loop lifecycles, wakeup matrices, and Def-Use IR for Layer-2 prompt."""
    blocks: list[str] = ["## Extracted Python Orchestration Control-Loop & Def-Use IR"]

    if bundle.role_lifecycles:
        lc_lines = ["### Role Conversation Continuity & Cadence Parameters"]
        for lc in bundle.role_lifecycles:
            resets = ", ".join(f"`{s}`" for s in lc.reset_call_sites) or "none"
            rotations = ", ".join(f"`{s}`" for s in lc.rotation_call_sites) or "none"
            preempts = ", ".join(f"`{p}`" for p in lc.preemption_primitives) or "none"
            lc_lines.append(
                f"- `[{lc.layer_label}] {lc.workflow_name}::{lc.role_name}`: "
                f"continuity=`{lc.continuity_kind}`, driver=`{lc.concurrency_driver}`, "
                f"reset_sites=[{resets}], rotation_sites=[{rotations}], preemption=[{preempts}]"
            )
            for cad in lc.cadence_parameters:
                bounds = f" ({cad.constraints_repr})" if cad.constraints_repr else ""
                lc_lines.append(
                    f"  - cadence `{cad.owner_model}.{cad.field_name}` = `{cad.default_repr}`"
                    f"{bounds} @ `{cad.source_location}`"
                )
        blocks.append("\n".join(lc_lines))

    if bundle.wakeup_subscriptions:
        wk_lines = ["### Multi-Controller Wakeup Subscription Matrix"]
        for sub in bundle.wakeup_subscriptions:
            wk_lines.append(
                f"- `{sub.controller_id}` [{sub.signal_family}]: `{sub.signal_detail}` "
                f"| gate `{sub.effective_gate_expr}` @ `{sub.source_location}`"
            )
        if bundle.wakeup_overlaps:
            wk_lines.append("#### Cross-Controller Wakeup Overlaps & Cascades")
            for ov in bundle.wakeup_overlaps:
                wk_lines.append(f"- {ov}")
        blocks.append("\n".join(wk_lines))

    if bundle.artifact_dataflows:
        df_lines = ["### Cross-State Shared Artifact, Validation Hook & Telemetry Def-Use Table"]
        for edge in bundle.artifact_dataflows:
            producers = ", ".join(f"`{p}`" for p in edge.producer_states) or "none"
            consumers = ", ".join(f"`{c}`" for c in edge.consumer_states) or "none"
            omitted = ", ".join(f"`{g}`" for g in edge.omitted_gatekeepers) or "none"
            locs = ", ".join(f"`{loc}`" for loc in edge.evidence_locations) or "n/a"
            df_lines.append(
                f"- `{edge.channel_name}` (`{edge.channel_kind}`): "
                f"DEF=[{producers}] | validation=`{edge.validation_strength}` | "
                f"USE=[{consumers}] | omitted_gatekeepers=[{omitted}] | evidence=[{locs}]"
            )
        blocks.append("\n".join(df_lines))

    return "\n\n".join(blocks)


def append_mcp_signatures(
    lines: list[str],
    scope_label: str,
    mcp_schemas: Mapping[str, Mapping[str, Mapping[str, object]]],
) -> None:
    """Append concise per-role FastMCP tool parameter signatures for `scope_label`."""
    for role_name, tools_map in mcp_schemas.items():
        lines.append(f"### Role `{scope_label}::{role_name}`")
        for tool_name, tool_meta in sorted(tools_map.items()):
            raw_req = tool_meta.get("required")
            required_set = (
                {str(item) for item in raw_req}
                if isinstance(raw_req, Sequence) and not isinstance(raw_req, (str, bytes))
                else set()
            )
            raw_props = tool_meta.get("properties")
            prop_list = (
                [str(item) for item in raw_props]
                if isinstance(raw_props, Sequence) and not isinstance(raw_props, (str, bytes))
                else []
            )
            formatted_params = ", ".join(
                f"{param}*" if param in required_set else param for param in prop_list
            )
            lines.append(f"- `{tool_name}({formatted_params})`: {tool_meta.get('description', '')}")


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
