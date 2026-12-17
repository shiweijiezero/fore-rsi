# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Turn submission schemas and deterministic validators for `SidecarWatchdogWorkflow`'s `AuditorAgent`."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, Literal

from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, Field

from forersi.agent_runtimes.saved_transcript import discover_saved_members
from forersi.config import WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.utils.paths import write_private_bytes, write_private_text
from forersi.workflow_runtimes.agent_scheduler import AgentAllocation
from forersi.workflow_runtimes.base_agent import AgentState
from forersi.workflow_runtimes.exploration_pool import ExplorationPool
from forersi.workflow_runtimes.knowledge_base import (
    IGNORED_KNOWLEDGE_ASSET_NAMES,
    KNOWLEDGE_BASE_DIR_NAME,
    validate_knowledge_tree,
)
from forersi.workflow_runtimes.session_monitor import filter_non_report_primary_paths
from forersi.workflow_runtimes.task_pool_workflow import BaseCoordinatorAgent
from forersi.workflow_runtimes.types import RequiredText
from forersi.workflows.maintain.craft_audit import BANNED_DOC_BUZZWORD_RE, INLINE_CODE_SPAN_RE

if TYPE_CHECKING:
    from ...workflow import SidecarWatchdogWorkflow
    from .agent import AuditorAgent

__all__ = [
    "MatureNodeDemotionSpec",
    "MeasurementInvalidationSpec",
    "QueuedExperimentCancellationSpec",
    "TargetMutableSnapshot",
    "WatchdogAction",
    "WatchdogAuditDecision",
    "WatchdogCeilingAndExternalBenchmark",
    "WatchdogDeepIssueExcavation",
    "WatchdogDynamicsDiagnosis",
    "WatchdogEvidenceAudit",
    "commit_watchdog_audit",
    "current_target_pool_signature",
    "has_running_target_workers",
    "rollback_unapproved_watchdog_edits",
    "snapshot_target_mutable_files",
    "target_knowledge_was_modified",
    "validate_clean_session_knowledge_tree",
    "validate_watchdog_ceiling_benchmark",
    "validate_watchdog_deep_issue_excavation",
    "validate_watchdog_dynamics_diagnosis",
    "validate_watchdog_evidence_audit",
]

FORBIDDEN_NUDGE_PREFIXES = ("coordinator", "global/coordinator", "checkers/", "watchdogs/")
MAX_ROLLBACK_SNAPSHOT_BYTES = 4 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class TargetMutableSnapshot:
    """Pre-edit digest and byte snapshot of `<target_session>/{knowledge_base,shared}` and `.workflow-switch`."""

    digests: dict[str, str] = field(default_factory=dict)
    contents: dict[str, bytes] = field(default_factory=dict)
    has_workflow_context: bool = False
    parent_steering_revision: int = 0
    workers_active_at_snapshot: bool = False
    pool_signature: tuple[tuple[object, ...], ...] = ()
    auditor_transcript_offsets: dict[str, int] = field(default_factory=dict)

type WatchdogAction = Literal["observe", "intervene"]


class MeasurementInvalidationSpec(BaseModel):
    """Identify distorted measurements on an exploration node to downgrade to `status='failed'`."""

    model_config = ConfigDict(extra="forbid")

    exploration_item_id: RequiredText = Field(
        description="Target exploration `#ID` whose recorded measurements violated parity or truncated."
    )
    conditions: list[str] | None = Field(
        default=None,
        description="Optional subset of condition names to invalidate (omit to invalidate all conditions on the item).",
    )
    reason: RequiredText = Field(
        description="Primary artifact/log evidence proving truncation, wrong binary, or broken parity."
    )


class MatureNodeDemotionSpec(BaseModel):
    """Identify a tainted non-`#0` `'mature'` node to demote to `'retired'`."""

    model_config = ConfigDict(extra="forbid")

    exploration_item_id: RequiredText = Field(
        description=(
            "Non-`#0` `'mature'` `#ID` (including `adopted_conditions=[]` foundations or qualitative "
            "`design` milestones) that violated task/`operator_intent.md` rules, copied precompiled "
            "artifacts instead of editable source, leaked evaluation splits, or failed deliverable craft."
        )
    )
    reason: RequiredText = Field(
        description="Primary file/artifact/transcript evidence justifying demotion from `'mature'` to `'retired'`."
    )


class QueuedExperimentCancellationSpec(BaseModel):
    """Identify an unstarted `queued_for_experiment` item to retire from the pending queue."""

    model_config = ConfigDict(extra="forbid")

    exploration_item_id: RequiredText = Field(
        description="Unstarted `queued_for_experiment` `#ID` (never `#0` or an active running job)."
    )
    reason: RequiredText = Field(
        description="Concrete reason for retiring the queued item (duplicate collision, broken spec, or falsified premise)."
    )


class WatchdogEvidenceAudit(BaseModel):
    """Step-1 hard contract, `operator_intent.md`, measurement parity, and `mature`-gatekeeping audit."""

    model_config = ConfigDict(extra="forbid")
    tool_name: ClassVar[str] = "submit_watchdog_evidence_audit"

    inspected_paths: list[str] = Field(
        default_factory=list,
        description="Primary transcripts, `artifacts/`, `shared/` harnesses, `operator_intent.md`, checkouts, or `lineage.sqlite3` paths inspected.",
    )
    contract_and_intent_audit: str = Field(
        default="",
        description=(
            "Explicit audit of every hard rule in `task_file` and `shared/operator_intent.md` "
            "(pure editable source vs precompiled artifacts, holdout/split leak-freedom, baseline "
            "fairness, workspace cleanliness, and whether `Checker` let any substandard `mature` node slip through)."
        ),
    )
    evaluation_complete_and_accurate: bool = Field(
        description="True when `#0` and candidate evaluations satisfy 100% workload or deliverable completion parity without truncation or leakage."
    )
    inaccurate_node_ids: list[str] = Field(
        default_factory=list,
        description=(
            "Exploration `#ID`s whose recorded `valid`/`reference` measurements or deliverable claims "
            "violated completion parity, truncated early, or leaked target data."
        ),
    )
    tainted_mature_node_ids: list[str] = Field(
        default_factory=list,
        description=(
            "Non-`#0` `'mature'` `#ID`s (including `adopted_conditions=[]` foundations or qualitative "
            "`design` milestones) that violated task/`operator_intent.md` contracts, used prohibited "
            "precompiled shortcuts, or failed deliverable quality standards."
        ),
    )
    abandoned_fixable_failure_ids: list[str] = Field(
        default_factory=list,
        description="Exploration `#ID`s where fixable startup/script/environment failures were abandoned without repair and re-run.",
    )
    discovered_issues: list[str] = Field(
        default_factory=list,
        description="Every concrete contract, evaluation, `Checker`-gatekeeping, failure-handling, or operator-intent issue spotted in Step 1 (any entry triggers Step 4 deep excavation).",
    )
    evidence_summary: RequiredText = Field(
        description="Factual summary of primary transcript, artifact, contract-compliance, and evaluation-parity findings."
    )


class WatchdogCeilingAndExternalBenchmark(BaseModel):
    """Step-2 external SOTA/literature survey and true physical/mathematical/design ceiling gap analysis."""

    model_config = ConfigDict(extra="forbid")
    tool_name: ClassVar[str] = "submit_watchdog_ceiling_benchmark"

    external_references_or_bounds_checked: list[str] = Field(
        default_factory=list,
        description=(
            "Concrete external papers, open-source repositories, upstream PRs, web/code searches, "
            "community references, or analytical physical/mathematical lower-bound calculations checked "
            "so the team never stagnates in an internal echo chamber."
        ),
    )
    ceiling_gap_diagnosis: RequiredText = Field(
        description=(
            "Quantitative or structural gap between the session's current strongest node and both "
            "strongest permissible community SOTA and the task's irreducible physical/mathematical/design ceiling."
        )
    )
    high_ceiling_paradigms_to_inject: list[str] = Field(
        default_factory=list,
        description=(
            "High-ceiling algorithms, representations, execution architectures, or evaluation tools "
            "from external SOTA or first-principles analysis not yet explored by active branches."
        ),
    )
    discovered_issues: list[str] = Field(
        default_factory=list,
        description="Any blind spot where the team ignored permissible open-source SOTA, misstated impossibility walls, or settled far below the true ceiling.",
    )


class WatchdogDynamicsDiagnosis(BaseModel):
    """Step-3 portfolio coverage, deep-work protection, multi-parent synthesis, screening velocity, and resource/craft diagnosis."""

    model_config = ConfigDict(extra="forbid")
    tool_name: ClassVar[str] = "submit_watchdog_dynamics_diagnosis"

    frontier_depth_and_plateau_diagnosis: RequiredText = Field(
        description=(
            "Whether branches pursue high-ceiling breakthroughs (protecting channels doing genuine deep "
            "algorithmic/mathematical construction without vanity slot-utilization rushing) or spin in "
            "shallow local/cosmetic micro-tweaks."
        )
    )
    unmerged_component_synthesis_diagnosis: RequiredText = Field(
        description="Whether distinct `mature` (metric or `adopted_conditions=[]` foundation) or `reference` leaders hold complementary wins needing immediate multi-parent synthesis."
    )
    screening_speed_and_relay_diagnosis: RequiredText = Field(
        description="Whether `shared/` fast pre-screens, probes, and warm harnesses are evolving mid-run with deeper frontier bottlenecks and two-step `adopted_conditions=[]` foundation relays."
    )
    resource_quota_and_craft_diagnosis: RequiredText = Field(
        description="Execution-resource health (orphaned processes, warm daemons, SSD headroom), role quotas, duplicate queue items, `knowledge_base/` accuracy, and workspace/report code craft."
    )
    unstaffed_or_neglected_objectives: list[str] = Field(
        default_factory=list,
        description="High-sensitivity sub-objectives, conditions, or bottleneck components currently left with 0 active Explorers.",
    )
    unmerged_leader_ids: list[str] = Field(
        default_factory=list,
        description="Distinct `mature` or `reference`-leading `#ID`s holding orthogonal unmerged wins.",
    )
    stagnating_in_shallow_tweaks: bool = Field(
        default=False,
        description="True when 3+ settled nodes cluster around minor variations without substantive frontier progress.",
    )
    discovered_issues: list[str] = Field(
        default_factory=list,
        description="Every concrete portfolio-coverage, synthesis, mid-run `shared/` harness, resource, or code/report craft issue spotted in Step 3 (any entry triggers Step 4 deep excavation).",
    )


class WatchdogDeepIssueExcavation(BaseModel):
    """Step-4 deep excavation across untouched roles, earlier nodes, and `knowledge_base/` triggered whenever ANY issue is spotted."""

    model_config = ConfigDict(extra="forbid")
    tool_name: ClassVar[str] = "submit_watchdog_deep_issue_excavation"

    additional_inspected_paths: list[str] = Field(
        default_factory=list,
        description="Additional untouched role transcripts (`Explorer`, `Experimenter`, `Verifier`/`Checker`), earlier node records, `shared/` scripts, or `knowledge_base/` files inspected.",
    )
    earlier_missed_issues: list[str] = Field(
        default_factory=list,
        description="Sibling or earlier-node defects uncovered by treating the initial finding as a canary.",
    )
    deeper_root_cause: RequiredText = Field(
        description="Underlying root cause explaining why the quality lapse, `Checker` miss, plateau, or unmerged gap occurred."
    )
    planned_actions: list[str] = Field(
        default_factory=list,
        description="Concrete `operator_intent.md` invariant updates, peer `nudges`, `requested_directions`, `invalidate_measurements`, `demote_mature_nodes`, queue cancellations, quota updates, or `knowledge_base/` repairs to execute in Step 5.",
    )


class WatchdogAuditDecision(BaseModel):
    """Step-5 final watchdog oversight report, wakeup schedule, and concrete action/intervention submission."""

    model_config = ConfigDict(extra="forbid")
    tool_name: ClassVar[str] = "submit_watchdog_audit"

    action: WatchdogAction = Field(
        description=(
            "`'observe'` to publish the review directly without waking `Checker` (including peer `nudges`, "
            "`shared/operator_intent.md` invariant notes, and companion `requested_directions`); "
            "`'intervene'` whenever directly modifying target files (`modified_paths`: `shared/` harnesses/"
            "profiles/runbooks, `knowledge_base/` entries & `index.md`, `workspaces/`, or `.workflow-switch`), "
            "invalidating measurements, demoting tainted `mature` nodes, cancelling queued experiments, "
            "or rebalancing quotas/resources so blind `Checker` verifies them."
        )
    )
    summary: RequiredText = Field(
        description="Concise 1–3 sentence factual summary of quality standards, ceiling gap, progress rate, and actions taken."
    )
    nudges: dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Optional direct peer guidance keyed by plain `<workgroup>/<agent>` (e.g. "
            "`explorers/explorer-2`, `experimenters/experimenter-1`; never Coordinator or Checker)."
        ),
    )
    modified_paths: list[str] = Field(
        default_factory=list,
        description=(
            "Files or directories under `<target_session>/` or target workspaces directly created, "
            "edited, or deleted on disk during this review (such as `shared/` scripts/profiles/"
            "runbooks, `knowledge_base/` articles and `index.md`, `workspaces/` fixes, or "
            "`runtime/.workflow-switch`)."
        ),
    )
    invalidate_measurements: list[MeasurementInvalidationSpec] = Field(
        default_factory=list,
        description="Distorted measurements to downgrade via `ExplorationPool.invalidate_measurements`.",
    )
    demote_mature_nodes: list[MatureNodeDemotionSpec] = Field(
        default_factory=list,
        description="Tainted non-`#0` `'mature'` nodes (metric, `adopted_conditions=[]` foundation, or qualitative `design` milestones) to demote to `'retired'`.",
    )
    cancel_queued_experiments: list[QueuedExperimentCancellationSpec] = Field(
        default_factory=list,
        description="Unstarted `queued_for_experiment` items to retire from the pending queue.",
    )
    role_quotas: dict[str, int | Literal["unlimited"]] | None = Field(
        default=None,
        description="Optional live quota scaling across `Explorer`, `Checker`, or `Experimenter`.",
    )
    role_allocations: dict[str, list[AgentAllocation]] | None = Field(
        default=None,
        description="Optional full model allocation rebalance across `Explorer`, `Checker`, or `Experimenter`.",
    )
    experiment_resource_units: dict[str, str] | None = Field(
        default=None,
        description="Optional live `experiment_resources.units` map matching verified execution resources.",
    )
    requested_directions: list[str] = Field(
        default_factory=list,
        description="High-leverage orthogonal or multi-parent synthesis directions to enqueue on stagnation.",
    )
    next_review_after_seconds: int | None = Field(
        default=None,
        ge=300,
        description=(
            "Optional fallback timer ceiling in seconds (>= 300); omit (`None`) to inherit the "
            "session's `watchdog_interval_seconds` (default 1800s). Event-driven milestone and "
            "anomaly wakeups fire automatically."
        ),
    )
    wake_after_settled_nodes: int | None = Field(
        default=4,
        ge=1,
        description="Optional number of newly settled candidate nodes (>= 1) triggering an earlier wakeup.",
    )


def validate_watchdog_evidence_audit(
    auditor: AuditorAgent,
    evidence: WatchdogEvidenceAudit,
    *,
    target_dir: Path,
    has_target_records: bool,
) -> WatchdogEvidenceAudit:
    """Require Step 1 to inspect real target-session files and ensure parity flags match `inaccurate_node_ids`."""
    _ = auditor
    verified_paths = resolve_existing_watchdog_paths(
        evidence.inspected_paths,
        target_dir=target_dir,
    )
    if has_target_records and not verified_paths:
        raise ToolError(
            "Target session records exist on disk, but `inspected_paths` contains no existing files; "
            "read primary transcripts, `artifacts/`, `shared/` harnesses, or `lineage.sqlite3` directly."
        )
    if verified_paths and not filter_non_report_primary_paths(verified_paths):
        raise ToolError(
            "`inspected_paths` lists only derived summary reports (`report.md`, `frontier_brief.md`, "
            "`record.md`, `experiment_report.md`, or `watchdog/` digests). Inspect underlying "
            "`runtime/harnesses/` transcripts, `lineage.sqlite3`, raw `artifacts/`, `shared/` "
            "harnesses, or candidate workspaces directly."
        )
    inaccurate_ids = normalize_watchdog_node_ids(evidence.inaccurate_node_ids)
    if inaccurate_ids and evidence.evaluation_complete_and_accurate:
        raise ToolError(
            "Set `evaluation_complete_and_accurate=False` whenever `inaccurate_node_ids` is non-empty."
        )
    tainted_mature_ids = [
        node_id
        for node_id in normalize_watchdog_node_ids(evidence.tainted_mature_node_ids)
        if node_id != BASELINE_ID
    ]
    abandoned_ids = normalize_watchdog_node_ids(evidence.abandoned_fixable_failure_ids)
    cleaned_issues = [
        issue.strip() for issue in evidence.discovered_issues if issue and issue.strip()
    ]
    return evidence.model_copy(
        update={
            "inspected_paths": verified_paths
            or [path.strip() for path in evidence.inspected_paths if path and path.strip()],
            "inaccurate_node_ids": inaccurate_ids,
            "tainted_mature_node_ids": tainted_mature_ids,
            "abandoned_fixable_failure_ids": abandoned_ids,
            "discovered_issues": cleaned_issues,
        }
    )


def validate_watchdog_ceiling_benchmark(
    auditor: AuditorAgent,
    ceiling: WatchdogCeilingAndExternalBenchmark,
) -> WatchdogCeilingAndExternalBenchmark:
    """Require Step 2 to record concrete external SOTA/literature checks or analytical ceiling bounds."""
    _ = auditor
    cleaned_refs = [
        entry.strip()
        for entry in ceiling.external_references_or_bounds_checked
        if entry and entry.strip()
    ]
    if not cleaned_refs:
        raise ToolError(
            "`external_references_or_bounds_checked` is empty: run external literature/open-source SOTA "
            "searches (when permitted) or compute concrete physical/mathematical/design ceiling bounds "
            "so Watchdog anchors the team against the true ceiling rather than internal deltas alone."
        )
    return ceiling.model_copy(
        update={
            "external_references_or_bounds_checked": cleaned_refs,
            "high_ceiling_paradigms_to_inject": [
                item.strip()
                for item in ceiling.high_ceiling_paradigms_to_inject
                if item and item.strip()
            ],
            "discovered_issues": [
                issue.strip() for issue in ceiling.discovered_issues if issue and issue.strip()
            ],
        }
    )


def validate_watchdog_dynamics_diagnosis(
    auditor: AuditorAgent,
    diagnosis: WatchdogDynamicsDiagnosis,
) -> WatchdogDynamicsDiagnosis:
    """Normalize Step-3 `unmerged_leader_ids`, `unstaffed_or_neglected_objectives`, and `discovered_issues`."""
    _ = auditor
    return diagnosis.model_copy(
        update={
            "unstaffed_or_neglected_objectives": [
                obj.strip()
                for obj in diagnosis.unstaffed_or_neglected_objectives
                if obj and obj.strip()
            ],
            "unmerged_leader_ids": normalize_watchdog_node_ids(diagnosis.unmerged_leader_ids),
            "discovered_issues": [
                issue.strip() for issue in diagnosis.discovered_issues if issue and issue.strip()
            ],
        }
    )


def validate_watchdog_deep_issue_excavation(
    auditor: AuditorAgent,
    excavation: WatchdogDeepIssueExcavation,
    *,
    target_dir: Path,
    has_target_records: bool,
) -> WatchdogDeepIssueExcavation:
    """Require Step 4 to inspect untouched sibling records on disk and specify concrete Step-5 actions."""
    _ = auditor
    verified_paths = resolve_existing_watchdog_paths(
        excavation.additional_inspected_paths,
        target_dir=target_dir,
    )
    if has_target_records and not verified_paths:
        raise ToolError(
            "Step 4 deep excavation requires inspecting untouched role transcripts, earlier node records, "
            "`shared/` scripts, or `knowledge_base/` files on disk; list existing paths in `additional_inspected_paths`."
        )
    if verified_paths and not filter_non_report_primary_paths(verified_paths):
        raise ToolError(
            "`additional_inspected_paths` lists only derived summary reports; inspect untouched "
            "`runtime/harnesses/` transcripts, `shared/` scripts, raw `artifacts/`, candidate checkouts, "
            "or `knowledge_base/` entries directly."
        )
    cleaned_actions = [
        action.strip() for action in excavation.planned_actions if action and action.strip()
    ]
    if not cleaned_actions:
        raise ToolError(
            "List concrete `nudges`, `requested_directions`, or `intervene` repairs in `planned_actions`."
        )
    return excavation.model_copy(
        update={
            "additional_inspected_paths": verified_paths
            or [
                path.strip()
                for path in excavation.additional_inspected_paths
                if path and path.strip()
            ],
            "earlier_missed_issues": [
                issue.strip()
                for issue in excavation.earlier_missed_issues
                if issue and issue.strip()
            ],
            "planned_actions": cleaned_actions,
        }
    )


def commit_watchdog_audit(
    auditor: AuditorAgent,
    decision: WatchdogAuditDecision,
) -> WatchdogAuditDecision:
    """Deterministically validate `decision` against `action`, nudges, tainted nodes, direct file edits, and target stores."""
    workflow = auditor.workflow
    target_dir = workflow.resolve_target_session_dir()
    if target_dir is None:
        raise ToolError("Target session directory could not be resolved.")

    valid_workgroups = allowed_nudge_workgroups(auditor, target_dir)
    clean_nudges: dict[str, str] = {}
    for raw_target, raw_msg in decision.nudges.items():
        target = raw_target.strip().strip("'\"`").strip()
        msg = raw_msg.strip()
        if not target or not msg:
            continue
        lowered = target.lower()
        if (
            lowered.startswith(FORBIDDEN_NUDGE_PREFIXES)
            or "/checker-" in lowered
            or lowered.startswith(("checker-", "auditor-"))
        ):
            raise ToolError(
                f"Watchdog nudges cannot target Coordinator, Checker, or Watchdog (`{target}`); "
                "address working teammates such as `explorers/explorer-1` or `experimenters/experimenter-1`."
            )
        if "/" in target:
            workgroup_prefix, member_name = target.split("/", 1)
            if (
                not workgroup_prefix.strip()
                or not member_name.strip()
                or workgroup_prefix.strip() not in valid_workgroups
            ):
                raise ToolError(
                    f"Unknown Watchdog nudge workgroup in `{target}`; use plain `<workgroup>/<agent>` "
                    f"under {sorted(valid_workgroups)} (for example `explorers/explorer-1`)."
                )
        clean_nudges[target] = msg

    clean_directions = [
        direction.strip()
        for direction in decision.requested_directions
        if direction and direction.strip()
    ]
    cleaned_modified_paths = normalize_watchdog_modified_paths(
        decision.modified_paths,
        target_dir=target_dir,
        detected_paths=detect_changed_target_mutable_files(
            auditor.pre_turn_mutable_snapshot,
            target_dir,
            workflow=workflow,
            auditor=auditor,
        ),
        excluded_draft_path=auditor.current_draft_report_path,
    )
    has_rebalance = bool(
        decision.role_quotas
        or decision.role_allocations
        or decision.experiment_resource_units is not None
    )
    has_destructive_mutation = bool(
        cleaned_modified_paths
        or decision.invalidate_measurements
        or decision.demote_mature_nodes
        or decision.cancel_queued_experiments
        or has_rebalance
    )
    has_any_intervention = bool(has_destructive_mutation or clean_directions)

    if decision.action == "observe" and has_destructive_mutation:
        raise ToolError(
            "Direct file modifications (`modified_paths`: `shared/`, `knowledge_base/`, `workspaces/`, "
            "or `.workflow-switch`) and state-mutating interventions (`invalidate_measurements`, "
            "`demote_mature_nodes`, `cancel_queued_experiments`, or quota/resource rebalancing) "
            "require `action='intervene'` so independent blind `Checker` verifies them before commit. "
            "(`nudges` and `requested_directions` may be submitted directly on `action='observe'`.)"
        )
    if decision.action == "intervene" and not has_any_intervention:
        raise ToolError(
            "`action='intervene'` requires at least one concrete intervention (`modified_paths`, "
            "`invalidate_measurements`, `demote_mature_nodes`, `cancel_queued_experiments`, "
            "quota/resource rebalancing, or `requested_directions`); use `action='observe'` for "
            "observational reviews and peer `nudges`."
        )

    target_kb = (target_dir / KNOWLEDGE_BASE_DIR_NAME).resolve()
    if (
        target_knowledge_was_modified(cleaned_modified_paths, target_kb)
        and target_kb.is_dir()
        and any(target_kb.iterdir())
    ):
        validate_clean_session_knowledge_tree(target_kb)

    parent = workflow.attached_parent
    target_pool = (
        parent.exploration_pool
        if parent is not None
        else (
            ExplorationPool(target_dir, read_only=True)
            if (target_dir / "explorations" / "lineage.sqlite3").is_file()
            else None
        )
    )

    normalized_invalidations: list[MeasurementInvalidationSpec] = []
    for invalidation in decision.invalidate_measurements:
        item_id = invalidation.exploration_item_id.strip().lstrip("#").strip()
        if not item_id:
            raise ToolError("`invalidate_measurements.exploration_item_id` must not be empty.")
        if target_pool is not None:
            try:
                target_pool.get(item_id)
            except FileNotFoundError as error:
                raise ToolError(
                    f"Exploration #{item_id} does not exist in target ExplorationPool."
                ) from error
        normalized_invalidations.append(
            invalidation.model_copy(update={"exploration_item_id": item_id})
        )

    normalized_demotions: list[MatureNodeDemotionSpec] = []
    for demotion in decision.demote_mature_nodes:
        item_id = demotion.exploration_item_id.strip().lstrip("#").strip()
        if not item_id or item_id == BASELINE_ID:
            raise ToolError(
                "Cannot demote baseline `#0` via `demote_mature_nodes`; re-seed or repair `#0` directly."
            )
        if target_pool is not None:
            try:
                demote_target = target_pool.get(item_id)
            except FileNotFoundError as error:
                raise ToolError(
                    f"Exploration #{item_id} does not exist in target ExplorationPool."
                ) from error
            if demote_target.status != "mature":
                raise ToolError(
                    f"Exploration #{item_id} has status {demote_target.status!r}; `demote_mature_nodes` applies only to `'mature'` items."
                )
        normalized_demotions.append(demotion.model_copy(update={"exploration_item_id": item_id}))

    demoted_ids = {demotion.exploration_item_id for demotion in normalized_demotions}
    invalidated_ids = {
        invalidation.exploration_item_id for invalidation in normalized_invalidations
    } | demoted_ids

    if auditor.current_evidence is not None and auditor.current_evidence.inaccurate_node_ids:
        required_invalidation_ids: list[str] = []
        for node_id in normalize_watchdog_node_ids(auditor.current_evidence.inaccurate_node_ids):
            if target_pool is None:
                required_invalidation_ids.append(node_id)
                continue
            try:
                target_item = target_pool.get(node_id)
            except FileNotFoundError:
                continue
            if any(
                measurement.status in ("valid", "reference")
                for measurement in target_item.measurements
            ):
                required_invalidation_ids.append(node_id)
        missing_invalidations = [
            node_id for node_id in required_invalidation_ids if node_id not in invalidated_ids
        ]
        if required_invalidation_ids and (decision.action != "intervene" or missing_invalidations):
            targets = missing_invalidations or required_invalidation_ids
            raise ToolError(
                "Step-1 `inaccurate_node_ids` identified distorted active measurements on "
                f"{targets!r}; submit `action='intervene'` with "
                f"`invalidate_measurements` (or `demote_mature_nodes`) covering {targets!r}."
            )

    if auditor.current_evidence is not None and auditor.current_evidence.tainted_mature_node_ids:
        required_demotion_ids: list[str] = []
        for node_id in normalize_watchdog_node_ids(
            auditor.current_evidence.tainted_mature_node_ids
        ):
            if node_id == BASELINE_ID:
                continue
            if target_pool is None:
                required_demotion_ids.append(node_id)
                continue
            try:
                target_item = target_pool.get(node_id)
            except FileNotFoundError:
                continue
            if target_item.status == "mature":
                required_demotion_ids.append(node_id)
        missing_demotions = [
            node_id for node_id in required_demotion_ids if node_id not in demoted_ids
        ]
        if required_demotion_ids and (decision.action != "intervene" or missing_demotions):
            targets = missing_demotions or required_demotion_ids
            raise ToolError(
                "Step-1 `tainted_mature_node_ids` identified tainted `'mature'` promotions on "
                f"{targets!r}; submit `action='intervene'` with `demote_mature_nodes` covering {targets!r}."
            )

    if (
        parent is not None
        and decision.action == "observe"
        and not clean_nudges
        and not clean_directions
    ):
        has_actionable_findings = bool(
            (
                auditor.current_evidence is not None
                and (
                    auditor.current_evidence.inaccurate_node_ids
                    or auditor.current_evidence.tainted_mature_node_ids
                    or auditor.current_evidence.abandoned_fixable_failure_ids
                    or auditor.current_evidence.discovered_issues
                )
            )
            or (auditor.current_ceiling is not None and auditor.current_ceiling.discovered_issues)
            or (
                auditor.current_diagnosis is not None
                and (
                    auditor.current_diagnosis.unstaffed_or_neglected_objectives
                    or auditor.current_diagnosis.unmerged_leader_ids
                    or auditor.current_diagnosis.stagnating_in_shallow_tweaks
                    or auditor.current_diagnosis.discovered_issues
                )
            )
        )
        if has_actionable_findings:
            raise ToolError(
                "Steps 1–4 diagnosed concrete quality issues, ceiling gaps, unstaffed objectives, "
                "unmerged leaders, or shallow-tweak stagnation, so an empty `action='observe'` "
                "(zero `nudges` and zero `requested_directions`) is rejected; supply targeted "
                "`nudges` / `requested_directions` or submit `action='intervene'`."
            )

    if parent is None and (decision.cancel_queued_experiments or has_rebalance or clean_directions):
        raise ToolError(
            "Standalone `sidecar-watchdog` operates over saved/external session files and supports "
            "direct file repairs (`modified_paths`), `invalidate_measurements`, `demote_mature_nodes`, "
            "and `nudges`; live queue cancellation, quota rebalancing, and `requested_directions` "
            "require companion mode."
        )

    normalized_cancels: list[QueuedExperimentCancellationSpec] = []
    for cancel in decision.cancel_queued_experiments:
        item_id = cancel.exploration_item_id.strip().lstrip("#").strip()
        if not item_id or item_id == BASELINE_ID:
            raise ToolError("Cannot cancel baseline `#0` from the experiment queue.")
        if target_pool is not None:
            try:
                item = target_pool.get(item_id)
            except FileNotFoundError as error:
                raise ToolError(
                    f"Exploration #{item_id} does not exist in ExplorationPool."
                ) from error
            if item.status != "queued_for_experiment":
                raise ToolError(
                    f"Exploration #{item_id} has status {item.status!r}; only unstarted `'queued_for_experiment'` items can be cancelled."
                )
        normalized_cancels.append(cancel.model_copy(update={"exploration_item_id": item_id}))

    if parent is not None and has_rebalance:
        validator = getattr(parent, "validate_watchdog_rebalance_inputs", None)
        if callable(validator):
            try:
                validator(
                    role_quotas=decision.role_quotas,
                    role_allocations=decision.role_allocations,
                    experiment_resource_units=decision.experiment_resource_units,
                )
            except ValueError as error:
                raise ToolError(str(error)) from error

    draft_path = auditor.current_draft_report_path
    if draft_path is not None and (not draft_path.is_file() or draft_path.stat().st_size == 0):
        draft_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        write_private_text(
            draft_path,
            f"# Watchdog Review #{auditor.review_number}\n\n{decision.summary}\n",
        )

    return decision.model_copy(
        update={
            "nudges": clean_nudges,
            "modified_paths": cleaned_modified_paths,
            "invalidate_measurements": normalized_invalidations,
            "demote_mature_nodes": normalized_demotions,
            "cancel_queued_experiments": normalized_cancels,
            "requested_directions": clean_directions,
        }
    )


def rollback_unapproved_watchdog_edits(
    baseline_snapshot: TargetMutableSnapshot | None,
    modified_paths: Sequence[str],
    target_dir: Path,
) -> list[str]:
    """Restore unapproved `modified_paths` under `<target_dir>/{knowledge_base,shared}` and `.workflow-switch`."""
    if baseline_snapshot is None or not modified_paths:
        return []
    resolved_target = target_dir.resolve()
    kb_root = (resolved_target / KNOWLEDGE_BASE_DIR_NAME).resolve()
    shared_root = (resolved_target / "shared").resolve()
    excluded_messages_dir = (shared_root / "messages").resolve()
    excluded_workgroups_dir = (shared_root / "workgroups").resolve()
    switch_file = (resolved_target / WorkflowConfig.RUNTIME_DIR_NAME / ".workflow-switch").resolve()

    rolled_back: list[str] = []
    for raw_path in modified_paths:
        cleaned = raw_path.strip()
        if not cleaned:
            continue
        candidate = Path(cleaned).expanduser()
        if not candidate.is_absolute():
            candidate = resolved_target / candidate
        resolved = candidate.resolve()
        in_scope = (
            resolved == switch_file
            or (resolved != kb_root and resolved.is_relative_to(kb_root))
            or (
                resolved != shared_root
                and resolved.is_relative_to(shared_root)
                and not resolved.is_relative_to(excluded_messages_dir)
                and not resolved.is_relative_to(excluded_workgroups_dir)
            )
        )
        if not in_scope:
            continue
        key = str(resolved)
        with suppress(OSError):
            if key in baseline_snapshot.contents:
                write_private_bytes(resolved, baseline_snapshot.contents[key])
                rolled_back.append(key)
            elif key not in baseline_snapshot.digests and resolved.is_file():
                resolved.unlink(missing_ok=True)
                rolled_back.append(key)
                parent_dir = resolved.parent
                while (
                    parent_dir.is_dir()
                    and parent_dir != kb_root
                    and parent_dir.parent != kb_root
                    and parent_dir.is_relative_to(kb_root)
                    and not any(parent_dir.iterdir())
                ):
                    parent_dir.rmdir()
                    parent_dir = parent_dir.parent
    return rolled_back


def normalize_watchdog_modified_paths(
    raw_paths: list[str],
    *,
    target_dir: Path,
    detected_paths: list[str],
    excluded_draft_path: Path | None = None,
) -> list[str]:
    """Resolve `raw_paths` (including deleted file paths whose parent exists) and merge `detected_paths`."""
    resolved_draft = excluded_draft_path.resolve() if excluded_draft_path is not None else None
    normalized: list[str] = []
    for raw_path in (*raw_paths, *detected_paths):
        cleaned = raw_path.strip()
        if not cleaned:
            continue
        candidate = Path(cleaned).expanduser()
        if not candidate.is_absolute():
            candidate = target_dir / candidate
        resolved = candidate.resolve()
        if resolved_draft is not None and resolved == resolved_draft:
            continue
        if not resolved.exists() and not resolved.parent.exists():
            raise ToolError(
                f"Modified path `{cleaned}` (and its parent directory) does not exist on disk."
            )
        resolved_str = str(resolved)
        if resolved_str not in normalized:
            normalized.append(resolved_str)
    return normalized


def detect_changed_target_mutable_files(
    baseline_snapshot: TargetMutableSnapshot | None,
    target_dir: Path,
    *,
    workflow: SidecarWatchdogWorkflow | None = None,
    auditor: AuditorAgent | None = None,
) -> list[str]:
    """Return sorted `Auditor`-attributable file changes relative to `baseline_snapshot`.

    `<target>/runtime/.workflow-switch` and (when operator steering did not advance) `<target>/shared/operator_intent.md`
    are never written by `Explorer` or `Experimenter` workers and are always auto-detected. General
    `<target>/{knowledge_base,shared}` changes are auto-detected whenever no concurrent target workers
    ran across the snapshot window or when `Auditor`'s own live transcript referenced the changed file,
    preventing false-positive attribution of concurrent teammate writes.
    """
    if baseline_snapshot is None:
        return []
    current_snapshot = snapshot_target_mutable_files(
        target_dir,
        workflow=workflow,
        auditor=auditor,
    )
    has_live_transcript = bool(current_snapshot.auditor_transcript_offsets)
    pool_advanced = (
        baseline_snapshot.has_workflow_context
        and has_live_transcript
        and current_snapshot.pool_signature != baseline_snapshot.pool_signature
    )
    concurrent_workers_active = baseline_snapshot.workers_active_at_snapshot or (
        baseline_snapshot.has_workflow_context
        and has_live_transcript
        and (current_snapshot.workers_active_at_snapshot or pool_advanced)
    )
    steering_unchanged = (
        not baseline_snapshot.has_workflow_context
        or current_snapshot.parent_steering_revision == baseline_snapshot.parent_steering_revision
    )
    appended_transcript = (
        read_appended_auditor_transcript(auditor, baseline_snapshot.auditor_transcript_offsets)
        if concurrent_workers_active
        else ""
    )
    resolved_target = target_dir.resolve()
    switch_path = str(
        (resolved_target / WorkflowConfig.RUNTIME_DIR_NAME / ".workflow-switch").resolve()
    )
    intent_path = str((resolved_target / "shared" / "operator_intent.md").resolve())

    changed: list[str] = []
    for path in sorted(set(baseline_snapshot.digests) | set(current_snapshot.digests)):
        if baseline_snapshot.digests.get(path) == current_snapshot.digests.get(path):
            continue
        filename = Path(path).name
        if (
            path == switch_path
            or (path == intent_path and steering_unchanged)
            or not concurrent_workers_active
            or (bool(filename) and filename in appended_transcript)
        ):
            changed.append(path)
    return changed


def snapshot_target_mutable_files(
    target_dir: Path,
    *,
    workflow: SidecarWatchdogWorkflow | None = None,
    auditor: AuditorAgent | None = None,
) -> TargetMutableSnapshot:
    """Capture SHA-256 digests and rollback bytes of `<target_dir>/{knowledge_base,shared}` and `.workflow-switch`."""
    resolved_target = target_dir.resolve()
    digests: dict[str, str] = {}
    contents: dict[str, bytes] = {}
    excluded_messages_dir = (resolved_target / "shared" / "messages").resolve()
    excluded_workgroups_dir = (resolved_target / "shared" / "workgroups").resolve()

    for subtree_name in (KNOWLEDGE_BASE_DIR_NAME, "shared"):
        subtree = (resolved_target / subtree_name).resolve()
        if not subtree.is_dir():
            continue
        for entry in sorted(subtree.rglob("*")):
            if not entry.is_file():
                continue
            resolved_entry = entry.resolve()
            if (
                resolved_entry.is_relative_to(excluded_messages_dir)
                or resolved_entry.is_relative_to(excluded_workgroups_dir)
                or any(part in IGNORED_KNOWLEDGE_ASSET_NAMES for part in resolved_entry.parts)
                or resolved_entry.name.endswith(".pyc")
            ):
                continue
            with suppress(OSError):
                raw_bytes = resolved_entry.read_bytes()
                key = str(resolved_entry)
                digests[key] = hashlib.sha256(raw_bytes).hexdigest()
                if len(raw_bytes) <= MAX_ROLLBACK_SNAPSHOT_BYTES:
                    contents[key] = raw_bytes

    switch_file = (resolved_target / WorkflowConfig.RUNTIME_DIR_NAME / ".workflow-switch").resolve()
    if switch_file.is_file():
        with suppress(OSError):
            raw_bytes = switch_file.read_bytes()
            key = str(switch_file)
            digests[key] = hashlib.sha256(raw_bytes).hexdigest()
            if len(raw_bytes) <= MAX_ROLLBACK_SNAPSHOT_BYTES:
                contents[key] = raw_bytes

    return TargetMutableSnapshot(
        digests=digests,
        contents=contents,
        has_workflow_context=workflow is not None,
        parent_steering_revision=parent_current_steering_revision(workflow),
        workers_active_at_snapshot=has_running_target_workers(workflow),
        pool_signature=current_target_pool_signature(workflow),
        auditor_transcript_offsets=capture_auditor_transcript_offsets(auditor),
    )


def capture_auditor_transcript_offsets(auditor: AuditorAgent | None) -> dict[str, int]:
    """Record byte offsets across `auditor`'s native conversation transcript files."""
    if auditor is None:
        return {}
    offsets: dict[str, int] = {}
    with suppress(OSError):
        for transcript_file in auditor.agent_runtime.conversation_files():
            if transcript_file.is_file():
                resolved = transcript_file.resolve()
                offsets[str(resolved)] = resolved.stat().st_size
    return offsets


def read_appended_auditor_transcript(
    auditor: AuditorAgent | None,
    baseline_offsets: dict[str, int],
) -> str:
    """Read UTF-8 bytes appended to `auditor`'s conversation transcript files since `baseline_offsets`."""
    if auditor is None:
        return ""
    chunks: list[str] = []
    with suppress(OSError):
        for transcript_file in auditor.agent_runtime.conversation_files():
            if not transcript_file.is_file():
                continue
            resolved = transcript_file.resolve()
            start_offset = baseline_offsets.get(str(resolved), 0)
            with resolved.open("rb") as handle:
                if start_offset > 0:
                    handle.seek(start_offset)
                raw = handle.read(MAX_ROLLBACK_SNAPSHOT_BYTES)
            if raw:
                chunks.append(raw.decode("utf-8", errors="ignore"))
    return "\n".join(chunks)


def has_running_target_workers(workflow: SidecarWatchdogWorkflow | None) -> bool:
    """Return `True` when an attached parent session currently has running worker agents or leased units."""
    parent = workflow.attached_parent if workflow is not None else None
    if parent is None:
        return False
    if any(
        member.state == AgentState.RUNNING
        for member in tuple(parent.agent_scheduler.active_agents)
        if not isinstance(member, BaseCoordinatorAgent)
    ):
        return True
    experiment_subflow = getattr(parent, "experiments", None)
    return bool(
        experiment_subflow is not None
        and any(entry.leased_units for entry in experiment_subflow.entries.values())
    )


def parent_current_steering_revision(workflow: SidecarWatchdogWorkflow | None) -> int:
    """Return `attached_parent.checkpoint.steering_revision` when attached, else `0`."""
    parent = workflow.attached_parent if workflow is not None else None
    if parent is None:
        return 0
    checkpoint = getattr(parent, "checkpoint", None)
    return int(getattr(checkpoint, "steering_revision", 0) or 0)


def current_target_pool_signature(
    workflow: SidecarWatchdogWorkflow | None,
) -> tuple[tuple[object, ...], ...]:
    """Capture node statuses and measurement counts on `attached_parent` to detect concurrent settlements."""
    parent = workflow.attached_parent if workflow is not None else None
    if parent is None:
        return ()
    return tuple(
        (item.exploration_id, item.status, len(item.measurements))
        for item in parent.exploration_pool.list()
    )


def target_knowledge_was_modified(modified_paths: list[str], target_kb: Path) -> bool:
    """Return `True` when any entry in `modified_paths` touches `target_kb`."""
    resolved_kb = target_kb.resolve()
    for raw_path in modified_paths:
        candidate = Path(raw_path).expanduser().resolve()
        if candidate == resolved_kb or candidate.is_relative_to(resolved_kb):
            return True
    return False


def validate_clean_session_knowledge_tree(kb_dir: Path) -> None:
    """Validate `kb_dir` schema (`validate_knowledge_tree`) and reject `**` bold or banned buzzwords."""
    resolved_kb = kb_dir.expanduser().resolve()
    if not resolved_kb.is_dir():
        raise ToolError(f"`knowledge_base/` directory does not exist: {resolved_kb}")
    try:
        validate_knowledge_tree(resolved_kb, source="session")
    except ValueError as error:
        raise ToolError(
            f"`knowledge_base/` validation failed at `{resolved_kb}`: {error}"
        ) from error
    for md_file in sorted(resolved_kb.rglob("*.md")):
        if not md_file.is_file():
            continue
        rel_kb_path = md_file.relative_to(resolved_kb).as_posix()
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
                    f"Knowledge article `{rel_kb_path}:{lineno}` uses `**` bold emphasis; "
                    "keep `knowledge_base/` entries clean and bold-free."
                )
            if matched := BANNED_DOC_BUZZWORD_RE.search(stripped_spans):
                raise ToolError(
                    f"Knowledge article `{rel_kb_path}:{lineno}` uses banned buzzword "
                    f"`{matched.group(0)}`; write plain everyday prose (`实验` instead of `实测`)."
                )


def resolve_existing_watchdog_paths(
    raw_paths: list[str],
    *,
    target_dir: Path | None = None,
) -> list[str]:
    """Return existing resolved disk paths from `raw_paths`."""
    verified_paths: list[str] = []
    for raw_path in raw_paths:
        cleaned = raw_path.strip()
        if not cleaned:
            continue
        candidate_path = Path(cleaned).expanduser()
        if not candidate_path.is_absolute() and target_dir is not None:
            candidate_path = target_dir / candidate_path
        if candidate_path.exists():
            verified_paths.append(str(candidate_path.resolve()))
    return verified_paths


def normalize_watchdog_node_ids(raw_ids: list[str]) -> list[str]:
    """Normalize exploration `#ID` strings into deduplicated bare IDs."""
    normalized: list[str] = []
    for raw_id in raw_ids:
        cleaned = raw_id.strip().lstrip("#").strip()
        if cleaned and cleaned not in normalized:
            normalized.append(cleaned)
    return normalized


def allowed_nudge_workgroups(auditor: AuditorAgent, target_dir: Path) -> set[str]:
    """Return valid working-teammate `<workgroup>` names for `nudges` on `target_dir`."""
    forbidden = {"global", "checkers", "watchdogs", "auditors", "workgroups", "direct"}
    allowed: set[str] = {"explorers", "experimenters"}
    parent = auditor.workflow.attached_parent
    if parent is not None:
        forbidden.add(parent.config.GLOBAL_WORKGROUP_NAME)
        for workgroup_name in parent.workgroups.workgroups_by_name:
            if workgroup_name not in forbidden:
                allowed.add(workgroup_name)

    with suppress(OSError):
        for workgroup_name, _ in discover_saved_members(target_dir):
            if workgroup_name and workgroup_name not in forbidden:
                allowed.add(workgroup_name)

    states_path = target_dir / WorkflowConfig.RUNTIME_DIR_NAME / "agent_states.json"
    if states_path.is_file():
        with suppress(OSError, UnicodeError, json.JSONDecodeError):
            raw_states = json.loads(states_path.read_text(encoding="utf-8"))
            if isinstance(raw_states, dict):
                for member_entry in raw_states.get("members", ()) or ():
                    if isinstance(member_entry, dict):
                        workgroup_name = str(member_entry.get("workgroup") or "").strip()
                        if workgroup_name and workgroup_name not in forbidden:
                            allowed.add(workgroup_name)

    shared_workgroups_dir = target_dir / "shared" / "workgroups"
    if shared_workgroups_dir.is_dir():
        with suppress(OSError):
            for child in shared_workgroups_dir.iterdir():
                if child.is_dir() and child.name not in forbidden:
                    allowed.add(child.name)

    workgroup_messages_dir = target_dir / "shared" / "messages" / "workgroups"
    if workgroup_messages_dir.is_dir():
        with suppress(OSError):
            for child in workgroup_messages_dir.iterdir():
                if child.is_file() and child.suffix == ".md" and child.stem not in forbidden:
                    allowed.add(child.stem)

    direct_messages_dir = target_dir / "shared" / "messages" / "direct"
    if direct_messages_dir.is_dir():
        with suppress(OSError):
            for child in direct_messages_dir.iterdir():
                if child.is_file() and child.suffix == ".md" and "--" in child.stem:
                    workgroup_prefix = child.stem.split("--", 1)[0].strip()
                    if workgroup_prefix and workgroup_prefix not in forbidden:
                        allowed.add(workgroup_prefix)
    return allowed
