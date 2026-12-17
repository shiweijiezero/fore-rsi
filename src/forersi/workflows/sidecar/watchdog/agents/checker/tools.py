# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Structured submission schema and deterministic check for `SidecarWatchdogWorkflow`'s `CheckerAgent`."""

from __future__ import annotations

from pathlib import Path
from typing import ClassVar

from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, Field

from forersi.workflow_runtimes.knowledge_base import validate_knowledge_tree
from forersi.workflow_runtimes.session_monitor import filter_non_report_primary_paths
from forersi.workflow_runtimes.types import RequiredText
from forersi.workflows.maintain.craft_audit import BANNED_DOC_BUZZWORD_RE, INLINE_CODE_SPAN_RE

__all__ = [
    "InterventionCheckDecision",
    "validate_intervention_check",
]


class InterventionCheckDecision(BaseModel):
    """Submit the blind verification verdict for a high-impact `Auditor` intervention."""

    model_config = ConfigDict(extra="forbid")
    tool_name: ClassVar[str] = "submit_intervention_check"

    approved: bool = Field(
        description=(
            "True only when every proposed knowledge-base edit, measurement invalidation, tainted "
            "mature-node demotion, queued experiment cancellation, quota/resource rebalance, and "
            "direction request is backed by primary transcripts, raw artifacts, checkouts, and "
            "execution/queue telemetry without overstated impossibility walls or premature pruning."
        )
    )
    inspected_primary_paths: list[str] = Field(
        default_factory=list,
        description=(
            "Primary target transcripts, `lineage.sqlite3`, raw `artifacts/`, `shared/` harnesses, "
            "candidate checkouts, or staged `knowledge_base/` files inspected firsthand."
        ),
    )
    summary: RequiredText = Field(
        description=(
            "Primary evidence verified, false-positive check, and concrete fixes required when "
            "`approved=False`."
        )
    )


def validate_intervention_check(
    *,
    staged_kb_dir: Path | None,
    decision: InterventionCheckDecision,
    target_dir: Path | None = None,
    require_primary_inspection: bool = False,
) -> InterventionCheckDecision:
    """Enforce primary-file inspection and buzzword/bold-free valid `knowledge_base/` staging."""
    verified_paths: list[str] = []
    for raw_path in decision.inspected_primary_paths:
        cleaned = raw_path.strip()
        if not cleaned:
            continue
        candidate_path = Path(cleaned).expanduser()
        if not candidate_path.is_absolute():
            if staged_kb_dir is not None and (staged_kb_dir / candidate_path).exists():
                candidate_path = staged_kb_dir / candidate_path
            elif target_dir is not None and (target_dir / candidate_path).exists():
                candidate_path = target_dir / candidate_path
        if candidate_path.exists():
            verified_paths.append(str(candidate_path.resolve()))

    if require_primary_inspection:
        if not verified_paths:
            raise ToolError(
                "Blind intervention verification requires reading actual primary target or staged "
                "files on disk; list existing paths in `inspected_primary_paths`."
            )
        if not filter_non_report_primary_paths(verified_paths):
            raise ToolError(
                "`inspected_primary_paths` lists only derived summary reports (`report.md`, "
                "`frontier_brief.md`, `record.md`, `experiment_report.md`, or `watchdog/` drafts). "
                "Inspect underlying `runtime/harnesses/` transcripts, `lineage.sqlite3`, raw "
                "`artifacts/`, candidate workspaces, or staged `knowledge_base/` files directly."
            )

    if decision.approved and staged_kb_dir is not None:
        if not staged_kb_dir.is_dir():
            raise ToolError(f"Staged `knowledge_base/` directory is missing: {staged_kb_dir}")
        try:
            validate_knowledge_tree(staged_kb_dir, source="session")
        except ValueError as error:
            raise ToolError(
                f"Cannot approve invalid staged `knowledge_base/` at {staged_kb_dir}: {error}"
            ) from error
        for md_file in sorted(staged_kb_dir.rglob("*.md")):
            if not md_file.is_file():
                continue
            rel_kb_path = md_file.relative_to(staged_kb_dir).as_posix()
            in_fence = False
            for lineno, raw_line in enumerate(
                md_file.read_text(encoding="utf-8", errors="replace").splitlines(),
                1,
            ):
                if raw_line.lstrip().startswith("```"):
                    in_fence = not in_fence
                    continue
                if in_fence:
                    continue
                stripped_spans = INLINE_CODE_SPAN_RE.sub("", raw_line)
                if "**" in stripped_spans:
                    raise ToolError(
                        f"Staged knowledge article `{rel_kb_path}:{lineno}` uses `**` bold emphasis; "
                        "keep `knowledge_base/` entries clean and bold-free (`approved=False`)."
                    )
                if matched := BANNED_DOC_BUZZWORD_RE.search(stripped_spans):
                    raise ToolError(
                        f"Staged knowledge article `{rel_kb_path}:{lineno}` uses banned buzzword "
                        f"`{matched.group(0)}`; require plain everyday prose (`实验` instead of `实测`)."
                    )

    return decision.model_copy(
        update={
            "inspected_primary_paths": verified_paths
            or [path.strip() for path in decision.inspected_primary_paths if path and path.strip()],
        }
    )
