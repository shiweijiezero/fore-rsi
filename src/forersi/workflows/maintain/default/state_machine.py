# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Declarative `MAINTAIN_STATE_GRAPH`, blind telemetry header, orphan scan, and slice-relay briefing."""

from __future__ import annotations

import ast
from collections.abc import Sequence
from contextlib import suppress
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING

from forersi.workflow_runtimes.exploration_pool import ExplorationItem
from forersi.workflow_runtimes.hygiene import EXCLUDED_WALK_DIRECTORIES
from forersi.workflow_runtimes.state_graph import StateGraph, StepSpec
from forersi.workflow_runtimes.telemetry_header import build_zero_prose_telemetry_header
from forersi.workflow_runtimes.turn1_briefing import Turn1Briefing, VerifiedFact
from forersi.workflows.rsi.change_ledger import run_git_query

from .tools import PlannedMaintenanceSlice

if TYPE_CHECKING:
    from .workflow import ForersiMaintainWorkflow

__all__ = [
    "MAINTAIN_STATE_GRAPH",
    "MaintainStep",
    "build_maintain_blind_check_header",
    "build_slice_relay_turn1_briefing",
    "load_planned_slices",
    "scan_orphan_new_files",
]


class MaintainStep(StrEnum):
    """Explicit small-step cognitive states for Infrastructure-layer `ForersiMaintainWorkflow`."""

    SCOPE_AND_DESIGN = "scope_and_design"
    IMPLEMENT_SLICE_AND_VERIFY = "implement_slice_and_verify"
    SETTLE_TURN = "settle_turn"
    BLIND_CHECK = "blind_check"


MAINTAIN_STATE_GRAPH: StateGraph[MaintainStep] = StateGraph(
    "forersi-maintain/maintainer",
    (
        StepSpec(
            state=MaintainStep.SCOPE_AND_DESIGN,
            purpose=(
                "Audit real causality & maintenance liability, study external primary sources, "
                "hedge routes bidirectionally, and freeze PlannedMaintenanceSlice items."
            ),
            template="maintainer/scope_and_design.j2",
            exit_tools=frozenset({"submit_scope_and_design_plan"}),
            allowed_next=frozenset({MaintainStep.IMPLEMENT_SLICE_AND_VERIFY, MaintainStep.SETTLE_TURN}),
        ),
        StepSpec(
            state=MaintainStep.IMPLEMENT_SLICE_AND_VERIFY,
            purpose=(
                "Implement frozen slices in isolated Git worktree with <=800-line full reads and "
                "<3s probes, or submit checkpoint_slice_and_relay for clean fresh-session handoff."
            ),
            template="maintainer/implement_slice.j2",
            exit_tools=frozenset({"submit_slice_execution"}),
            allowed_next=frozenset({MaintainStep.IMPLEMENT_SLICE_AND_VERIFY, MaintainStep.SETTLE_TURN}),
        ),
        StepSpec(
            state=MaintainStep.SETTLE_TURN,
            purpose="Settle cycle via promote_candidate, continue_iteration, retire_candidate, or finish.",
            template="maintainer/decide_turn.j2",
            exit_tools=frozenset({"submit_maintenance_turn"}),
            allowed_next=frozenset({MaintainStep.SCOPE_AND_DESIGN, MaintainStep.BLIND_CHECK}),
        ),
        StepSpec(
            state=MaintainStep.BLIND_CHECK,
            purpose="2-pass fresh cross-family blind Checker audit with Zero-Prose Telemetry Header.",
            template=None,
            exit_tools=frozenset(),
            allowed_next=frozenset({MaintainStep.SCOPE_AND_DESIGN}),
        ),
    ),
    reset_origins=frozenset({MaintainStep.SCOPE_AND_DESIGN}),
)


def load_planned_slices(workflow: ForersiMaintainWorkflow) -> list[PlannedMaintenanceSlice]:
    """Parse frozen `PlannedMaintenanceSlice` records stored in `workflow.checkpoint.planned_slices`."""
    slices: list[PlannedMaintenanceSlice] = []
    for raw in workflow.checkpoint.planned_slices:
        if isinstance(raw, dict):
            with suppress(Exception):
                slices.append(PlannedMaintenanceSlice.model_validate(raw))
    return slices


def scan_orphan_new_files(worktree_base: Path, *, git_base: str | None = None) -> list[str]:
    """Return newly added Python modules under `worktree_base` with zero external callers or imports."""
    resolved = worktree_base.expanduser().resolve()
    if not resolved.is_dir() or not (resolved / ".git").exists():
        return []
    revision = (git_base or "HEAD").strip() or "HEAD"
    added = run_git_query(resolved, ["diff", "--name-only", "--diff-filter=A", revision]).splitlines()
    untracked = run_git_query(resolved, ["ls-files", "--others", "--exclude-standard"]).splitlines()
    candidate_rels = sorted({
        rel.strip().replace("\\", "/")
        for rel in (*added, *untracked)
        if rel.strip().endswith(".py") and not rel.strip().startswith("tests/") and Path(rel.strip()).name != "__init__.py"
    })
    if not candidate_rels:
        return []

    corpus: list[tuple[str, str]] = []
    for root in (resolved / "src", resolved / "scripts", resolved / "tests"):
        if not root.is_dir():
            continue
        for py in root.rglob("*.py"):
            if not any(part in EXCLUDED_WALK_DIRECTORIES for part in py.relative_to(resolved).parts):
                with suppress(OSError, UnicodeDecodeError):
                    corpus.append((py.relative_to(resolved).as_posix(), py.read_text(encoding="utf-8")))

    orphans: list[str] = []
    for rel_path in candidate_rels:
        stem = Path(rel_path).stem
        if len(stem) >= 3 and not any(peer != rel_path and stem in text and is_symbol_imported_or_referenced(text, stem) for peer, text in corpus):
            orphans.append(rel_path)
    return orphans


def is_symbol_imported_or_referenced(source_text: str, module_stem: str) -> bool:
    """Confirm `module_stem` is referenced by AST import/attribute/name in `source_text`."""
    with suppress(SyntaxError):
        tree = ast.parse(source_text)
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and ((node.module and module_stem in node.module.split(".")) or any(a.name == module_stem for a in node.names)):
                return True
            if isinstance(node, ast.Import) and any(module_stem in a.name.split(".") for a in node.names):
                return True
            if isinstance(node, ast.Name) and node.id == module_stem:
                return True
        return False
    return module_stem in source_text


def build_maintain_blind_check_header(
    workflow: ForersiMaintainWorkflow, *, change_ledger_headline: str, candidate: ExplorationItem | None, orphan_new_files: Sequence[str],
) -> str:
    """Build Pass-1 first-screen `Zero-Prose Telemetry Header` plus slice and orphan-file ledgers."""
    cid = [candidate.exploration_id] if candidate is not None and candidate.exploration_id else ()
    base_header = build_zero_prose_telemetry_header(workflow.session_directory, candidate_ids=cid)
    planned = load_planned_slices(workflow)
    completed = set(workflow.checkpoint.completed_slice_ids)
    remaining = [s.slice_id for s in planned if s.slice_id not in completed]
    ext_refs = workflow.checkpoint.external_primary_references
    return "\n".join([
        base_header, "", "### Maintain Diff, Slice Reconciliation & Orphan Scan",
        f"- {change_ledger_headline}",
        f"- Frozen slices: completed={len(completed)}/{len(planned)} (completed={sorted(completed)}, remaining={remaining})",
        f"- External primary references: {len(ext_refs)}" + (f" ({', '.join(ext_refs[:4])})" if ext_refs else ""),
        f"- Read-only prototype path: `{workflow.checkpoint.readonly_prototype_path or 'none'}`",
        f"- Zero-caller orphan new Python modules: {list(orphan_new_files) if orphan_new_files else 'none'}",
    ])


def build_slice_relay_turn1_briefing(
    workflow: ForersiMaintainWorkflow, *, candidate_id: str, worktree_path: Path, summary_of_evidence: str,
) -> Turn1Briefing:
    """Build a 4-section clean-boundary `Turn1Briefing` (zero code recipes) for same-worktree relay."""
    planned = load_planned_slices(workflow)
    completed_set = set(workflow.checkpoint.completed_slice_ids)
    facts: list[VerifiedFact] = [
        VerifiedFact(source=str(worktree_path), fact=f"Preserved active candidate `#{candidate_id}` Git worktree with completed slice edits intact."),
    ]
    plan_file = workflow.workflow_runtime_directory / f"plan_cycle_{workflow.checkpoint.review_number}.json"
    if plan_file.is_file():
        facts.append(VerifiedFact(source=str(plan_file), fact="Frozen Stage-1 ScopeAndDesignPlan and slice checklist on disk."))
    for item in (s for s in planned if s.slice_id in completed_set):
        facts.append(VerifiedFact(source=", ".join(item.target_modules[:4]), fact=f"Slice `{item.slice_id}` passed `<3s` probe `{item.fast_probe_command}`."))
    if workflow.checkpoint.readonly_prototype_path:
        facts.append(VerifiedFact(source=workflow.checkpoint.readonly_prototype_path, fact="Verified read-only prototype script."))
    facts.extend(VerifiedFact(source=r, fact="External primary reference.") for r in workflow.checkpoint.external_primary_references[:4])

    invariants = [
        f"Remaining slice `{item.slice_id}` ({item.expected_net_direction}): modules={item.target_modules} | probe=`{item.fast_probe_command}`"
        for item in planned if item.slice_id not in completed_set
    ]
    invariants.append(
        "Complete all remaining frozen slices, subtract dead code and tests cleanly, and pass "
        "`uv run --no-sync python scripts/verify_local.py` once before `action='ready_to_settle'`."
    )
    return Turn1Briefing(
        kind="boundary",
        clarified_stage_goal=(
            f"Continue candidate `#{candidate_id}` from clean slice boundary (`{summary_of_evidence.strip()[:220]}`) "
            "and finish remaining frozen slices without re-doing completed work."
        ),
        applicable_principles=(
            "Read complete modified and caller modules (`<=800` lines in one parallel batch) before editing.",
            "Run `<3s` targeted probes per slice; run `scripts/verify_local.py` once at final settlement.",
            "Apply equal test subtraction: zero `read_text()` source-regex tests and zero fake-stream puppets.",
        ),
        verified_code_and_env_facts=tuple(facts),
        invariants_and_acceptance=tuple(invariants),
    )
