# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Shared checkpoint and reference-evidence helpers for `sidecar-knowledge-{live,distill,survey}`."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .agents import KnowledgeCheckpointBase, KnowledgeWorkflowBase

__all__ = [
    "collect_reference_evidence_lines",
    "update_knowledge_checkpoint",
]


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
