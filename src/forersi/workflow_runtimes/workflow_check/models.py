# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Immutable data models and terminal report formatters for `forersi check`."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from forersi.agent_runtimes.usage import format_token_count, format_usd

__all__ = [
    "ContextDocument",
    "StateGraphSummary",
    "StateStepSummary",
    "WorkflowCheckBundle",
    "WorkflowCognitiveCheckResult",
    "format_static_check_report",
    "format_walkthrough_terminal_report",
]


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
        """Render a plain-text report of Layer-1 static contract verification."""
        return format_static_check_report(self)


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
        model_label = self.model if self.model else "default"
        cost_label = format_usd(self.cost_usd, partial=not self.is_priced)
        cache_suffix = ""
        if self.cache_read_tokens > 0:
            cache_suffix = f" ({format_token_count(self.cache_read_tokens)} cached)"
        time_suffix = ""
        if self.elapsed_seconds > 0:
            time_suffix = f" | {self.elapsed_seconds:.1f}s"
        return (
            f"{self.harness} ({model_label}) | "
            f"{format_token_count(self.input_tokens)} in{cache_suffix}, "
            f"{format_token_count(self.output_tokens)} out | "
            f"est. {cost_label}{time_suffix}"
        )


def format_static_check_report(bundle: WorkflowCheckBundle) -> str:
    """Format a plain-text Layer-1 contract verification summary for terminal stdout/stderr."""
    status_word = "FAILED" if bundle.violations else "PASSED"
    lines = [
        f"Workflow static contract check {status_word}: "
        f"{bundle.workflow_name} ({bundle.workflow_spec})"
    ]
    if bundle.package_dir is not None:
        companion_note = ""
        if bundle.companion_workflows:
            companion_note = f" | Companion sidecars: {', '.join(bundle.companion_workflows)}"
        lines.append(f"Package: {bundle.package_dir}{companion_note}")
    lines.append(
        f"Templates verified: {bundle.templates_checked} "
        f"({bundle.branches_checked} conditional branches) | "
        f"MCP tools verified: {bundle.mcp_tools_checked} | "
        f"Cross-sections rendered: {len(bundle.cross_sections)}"
    )
    for heading, entries in (
        ("Violations", bundle.violations),
        ("Advisories", bundle.advisories),
    ):
        if not entries:
            continue
        lines.append(f"{heading} ({len(entries)}):")
        for index, entry in enumerate(entries, start=1):
            lines.append(f"  {index}. {entry}")
    return "\n".join(lines)


def format_walkthrough_terminal_report(result: WorkflowCognitiveCheckResult) -> str:
    """Format the Layer-2 cognitive walkthrough heading, usage summary, and Markdown body."""
    return (
        f"\nCognitive walkthrough, STPA & pre-mortem ({result.format_usage_summary()}):\n"
        f"{result.output}"
    )
