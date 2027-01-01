# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Shared initialization, prompt-dir, tool-registration, and driver skeleton for `sidecar-knowledge-{live,distill,survey}`."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

from forersi.agent_runtimes.tools.tool_mcp import register_agent_tool

if TYPE_CHECKING:
    from .agents import KnowledgeAgent, KnowledgeCheckpointBase, KnowledgeWorkflowBase

__all__ = [
    "build_knowledge_agent_tools",
    "collect_reference_evidence_lines",
    "ensure_rotated_knowledge_lead",
    "knowledge_sidecar_prompts_dirs",
    "update_knowledge_checkpoint",
]


def knowledge_sidecar_prompts_dirs(package_file: str | Path) -> tuple[Path, Path]:
    """Return `(PROMPTS_DIR, COMMON_PROMPTS_DIR)` for a `sidecar/knowledge/<variant>` subpackage."""
    package_dir = Path(package_file).resolve().parent
    return package_dir / "prompts", package_dir.parent / "common_prompts"


def build_knowledge_agent_tools(
    agent: KnowledgeAgent,
    *,
    extra_tools: Sequence[Any] = (),
) -> list[Any]:
    """Register canonical `submit_knowledge_turn` plus variant-specific tools onto `agent`."""
    return [register_agent_tool(agent.submit_knowledge_turn), *extra_tools]


async def ensure_rotated_knowledge_lead[LeadT: KnowledgeAgent](
    workflow: KnowledgeWorkflowBase[Any, LeadT],
    workspace_id: str,
    *,
    allow_active_worktree_relay: bool = False,
) -> LeadT:
    """Ensure the `Knowledge` lead seat exists and rotate proactively if context watermark is due."""
    agent = await workflow.ensure_lead_member(workspace_id)
    if await workflow.rotate_lead_if_needed(
        agent,
        allow_active_worktree_relay=allow_active_worktree_relay,
    ):
        agent = await workflow.ensure_lead_member(workspace_id)
    return agent


async def update_knowledge_checkpoint[CheckpointT: KnowledgeCheckpointBase](
    workflow: KnowledgeWorkflowBase[CheckpointT, Any],
    updater: Callable[[CheckpointT], None],
) -> None:
    """Mutate and persist `workflow.checkpoint` atomically under `workflow._steering_lock`."""
    async with workflow._steering_lock:
        updater(workflow.checkpoint)
        workflow.save_checkpoint()


async def collect_reference_evidence_lines(
    reference_dirs: Sequence[Path],
    *,
    max_recent_per_session: int = 20,
) -> tuple[list[str], list[str], list[Path]]:
    """Collect `(primary_lines, record_lines, existing_kb_dirs)` across one or more `--reference` sessions."""
    from .agents import collect_primary_node_coordinates

    ref_kb_dirs = [
        (rdir / "knowledge").resolve() for rdir in reference_dirs if (rdir / "knowledge").is_dir()
    ]
    primary_lines: list[str] = []
    record_lines: list[str] = []
    for rdir in reference_dirs:
        p_lines, r_lines = await asyncio.to_thread(
            collect_primary_node_coordinates,
            rdir,
            max_recent=max_recent_per_session,
        )
        if p_lines:
            primary_lines.append(f"Session `{rdir.name}` (`{rdir}`):")
            primary_lines.extend(p_lines)
        if r_lines:
            record_lines.append(f"Session `{rdir.name}`:")
            record_lines.extend(r_lines)
    return primary_lines, record_lines, ref_kb_dirs
