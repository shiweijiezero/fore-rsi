# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Role agents, minimal `WatchdogDecision` action contract, and universal seat resolution."""

from __future__ import annotations

from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Literal, Self

from mcp.server.mcpserver.exceptions import ToolError
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    NonNegativeInt,
    ValidationError,
    field_validator,
    model_validator,
)

from forersi.agent_runtimes.tools.tool_mcp import register_agent_tool
from forersi.agent_runtimes.usage.store import resolve_canonical_member_target
from forersi.config import AgentConfig, WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.utils.paths import safe_expanduser
from forersi.workflow_runtimes.base_agent import AgentState, BaseAgent
from forersi.workflow_runtimes.coordinator_agent import (
    BaseCoordinatorAgent,
    SubmissionFileInput,
    TaskSubmissionInput,
)
from forersi.workflow_runtimes.evaluation.report import (
    contains_private_eval_reference,
    private_eval_directory_for_session,
    resolve_existing_private_eval_directory,
)
from forersi.workflow_runtimes.exploration_pool import (
    SETTLED_EXPLORATION_STATUSES,
    ExplorationPool,
    find_affected_descendants,
    task_state,
)
from forersi.workflow_runtimes.lead_checker_workflow import (
    LeadCheckerPoolWorkflow,
    steer_lead_member_tool,
    submit_lead_checker_task,
)
from forersi.workflow_runtimes.monitoring.session_snapshot import (
    filter_non_report_primary_paths,
    read_agent_state_rows,
    read_pool_items_safe,
)
from forersi.workflow_runtimes.state_graph import ExpectedToolCalls
from forersi.workflow_runtimes.types import RequiredText, SingleLineText
from forersi.workflow_runtimes.workgroup import Workgroup

from .checkpoint import (
    MAX_PATROL_INTERVAL_SECONDS,
    MIN_PATROL_INTERVAL_SECONDS,
    normalize_watchdog_member_key,
)

if TYPE_CHECKING:
    from .workflow import SidecarWatchdogWorkflow

type _WatchdogTargetLayer = Literal["inner", "outer"]

__all__ = [
    "CoordinatorAgent",
    "NodeInvalidation",
    "WatchdogAgent",
    "WatchdogDecision",
    "WatchdogMessage",
    "WatchdogRoleQuota",
    "resolve_target_task_declaration_path",
]


def _parse_layered_ref(
    raw_value: str,
    explicit_layer: _WatchdogTargetLayer | None = None,
    *,
    strip_hash: bool = False,
) -> tuple[_WatchdogTargetLayer | None, str]:
    """Parse optional `inner:` / `outer:` prefix alongside an explicit `layer` field."""
    cleaned = normalize_watchdog_member_key(raw_value)
    prefix_layer: _WatchdogTargetLayer | None = None
    low = cleaned.lower()
    if low.startswith("inner:"):
        prefix_layer = "inner"
        cleaned = cleaned[6:].strip()
    elif low.startswith("outer:"):
        prefix_layer = "outer"
        cleaned = cleaned[6:].strip()
    if strip_hash:
        cleaned = cleaned.lstrip("#").strip()
    if prefix_layer is not None and explicit_layer is not None and prefix_layer != explicit_layer:
        raise ValueError(
            f"Conflicting layer prefix `{prefix_layer}:` and explicit `layer={explicit_layer!r}`."
        )
    return (explicit_layer or prefix_layer), cleaned


class WatchdogMessage(BaseModel):
    """Direct human message to any seat (queued at step boundary unless `urgent=True`)."""

    model_config = ConfigDict(extra="forbid")

    target: SingleLineText = Field(
        description="Target seat (`<workgroup>/<member>` or short name; optional `inner:`/`outer:` prefix).",
    )
    message: RequiredText = Field(
        description="Plain human guidance stating goals, principles, and firsthand facts.",
    )
    urgent: bool = Field(
        default=False,
        description="False queues cleanly; True preempts active turn strictly for emergencies.",
    )
    layer: _WatchdogTargetLayer | None = Field(
        default=None,
        description="Optional `'inner'` or `'outer'` layer on two-layer `rsi-default` runs.",
    )

    @field_validator("target", mode="before")
    @classmethod
    def _normalize_target(cls, raw_target: object) -> object:
        if not isinstance(raw_target, str):
            return raw_target
        cleaned = normalize_watchdog_member_key(raw_target)
        if not cleaned:
            raise ValueError("`target` cannot be empty.")
        return cleaned

    @model_validator(mode="after")
    def _extract_layer_prefix(self) -> Self:
        layer, target = _parse_layered_ref(self.target, self.layer)
        if not target:
            raise ValueError("`target` cannot be empty.")
        self.layer = layer
        self.target = target
        return self


class NodeInvalidation(BaseModel):
    """Reversible whole-node or label-scoped invalidation of a cheating, fake-artifact, or bug-inflated node."""

    model_config = ConfigDict(extra="forbid")

    node_id: SingleLineText = Field(
        description=(
            "Target node ID (optional `inner:`/`outer:` prefix; `#0` is allowed only when "
            "`labels` / `label` specifies the obsolete bug-inflated label(s) to invalidate "
            "without retiring `#0`)."
        )
    )
    evidence: RequiredText = Field(
        description="Firsthand on-disk evidence proving why this node or label is invalid."
    )
    label: SingleLineText | None = Field(
        default=None,
        description="Optional single measurement/result label to invalidate partially on this node.",
    )
    labels: list[SingleLineText] = Field(
        default_factory=list,
        description=(
            "Optional measurement/result label(s) to invalidate partially on this node without "
            "retiring the node (required when `node_id='0'`; omit or pass `[]` for whole-node invalidation)."
        ),
    )
    layer: _WatchdogTargetLayer | None = Field(
        default=None,
        description="Optional `'inner'` or `'outer'` layer on two-layer `rsi-default` runs.",
    )

    @field_validator("node_id", mode="before")
    @classmethod
    def _normalize_node_id(cls, raw_id: object) -> object:
        if not isinstance(raw_id, str):
            return raw_id
        cleaned = raw_id.strip().lstrip("#").strip()
        if not cleaned:
            raise ValueError("`node_id` cannot be empty.")
        return cleaned

    @model_validator(mode="after")
    def _extract_layer_prefix(self) -> Self:
        layer, nid = _parse_layered_ref(self.node_id, self.layer, strip_hash=True)
        if not nid:
            raise ValueError("`node_id` cannot be empty.")
        merged_labels: list[str] = []
        if self.label and self.label.strip():
            merged_labels.append(self.label.strip())
        for raw_label in self.labels:
            clean_label = raw_label.strip()
            if clean_label and clean_label not in merged_labels:
                merged_labels.append(clean_label)
        self.layer = layer
        self.node_id = nid
        self.label = None
        self.labels = merged_labels
        return self


class WatchdogRoleQuota(BaseModel):
    """Scale any role concurrency up or down (`0` halts a role/sidecar)."""

    model_config = ConfigDict(extra="forbid")

    role: SingleLineText = Field(
        description="Role name (`Explorer`, `ResourceManager`, `Checker`, `Knowledge`, etc.)."
    )
    quota: NonNegativeInt | Literal["unlimited"] = Field(
        description="Seat count (`0` stops) or `'unlimited'`."
    )
    layer: _WatchdogTargetLayer | None = Field(
        default=None,
        description="Optional `'inner'` or `'outer'` layer (required for `Checker` on two-layer runs).",
    )


class WatchdogDecision(BaseModel):
    """Minimal, composable oversight action set submitted via `submit_watchdog_audit`."""

    model_config = ConfigDict(extra="forbid")

    inspected_paths: list[RequiredText] = Field(
        min_length=1,
        description="Firsthand primary files inspected on disk (source, raw `artifacts/`, transcripts, or eval scripts).",
    )
    summary: str = Field(
        default="",
        description="Leave empty (`''`) when healthy; populate on interventions, anomalies, milestones, or standalone audits.",
    )
    messages: list[WatchdogMessage] = Field(
        default_factory=list,
        description="Direct human messages to any seat.",
    )
    invalidate_nodes: list[NodeInvalidation] = Field(
        default_factory=list,
        description=(
            "Nodes or specific labels to invalidate reversibly with firsthand evidence "
            "(`#0` requires explicit `label`/`labels` so `#0` is never retired)."
        ),
    )
    restore_node_ids: list[SingleLineText] = Field(
        default_factory=list,
        description="Previously invalidated node IDs to restore.",
    )
    role_quotas: list[WatchdogRoleQuota] = Field(
        default_factory=list,
        description="Scale any role concurrency up/down (`0` halts a sidecar).",
    )
    upstream_graduation_note: str | None = Field(
        default=None,
        description="Verified ForeRSI platform/runtime bug to log in `upstream_issues.md`.",
    )
    pause_session_reason: str | None = Field(
        default=None,
        description="Severe anomaly requiring human review; pauses the session cleanly.",
    )
    next_check_after_seconds: int | None = Field(
        default=None,
        ge=MIN_PATROL_INTERVAL_SECONDS,
        le=MAX_PATROL_INTERVAL_SECONDS,
        description="Gentle patrol interval in seconds until the next scheduled check-in (60-3600s).",
    )

    @property
    def has_intervention(self) -> bool:
        """Return `True` when this decision mutates state, messages a seat, logs a bug, or pauses."""
        return bool(
            self.messages
            or self.invalidate_nodes
            or self.restore_node_ids
            or self.role_quotas
            or (self.upstream_graduation_note or "").strip()
            or (self.pause_session_reason or "").strip()
        )


class CoordinatorAgent(BaseCoordinatorAgent):
    """Entry `Coordinator` for standalone `sidecar-watchdog` sessions."""

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: SidecarWatchdogWorkflow,
    ) -> None:
        super().__init__(
            agent_name,
            workgroup,
            agent_config,
            workflow=workflow,
            coordinator_tools=(self.submit_task, self.steer_watchdog),
        )

    async def submit_task(
        self,
        task_submission: TaskSubmissionInput = None,
        submission_file: SubmissionFileInput = None,
        *,
        workflow: SidecarWatchdogWorkflow,
    ) -> dict[str, int]:
        """Submit or update the standalone Watchdog oversight task."""
        return await submit_lead_checker_task(
            task_submission,
            submission_file,
            workflow=workflow,
            role_guidance="Allocate `Watchdog` quota >= 1.",
        )

    async def steer_watchdog(
        self,
        note: RequiredText,
        interpreted_intent: str | None = None,
        expanded_checks: list[str] | None = None,
        *,
        workflow: SidecarWatchdogWorkflow,
    ) -> dict[str, str]:
        """Deliver an operator oversight focus note to `Watchdog`."""
        return await steer_lead_member_tool(
            note,
            interpreted_intent=interpreted_intent,
            expanded_checks=expanded_checks,
            workflow=workflow,
        )


class WatchdogAgent(BaseAgent):
    """Continuous full-team and self-auditing resident `Watchdog`."""

    role_name = "Watchdog"
    activity_kind = "oversight"
    writable = False
    allows_team_messaging = False
    enables_knowledge_search = True
    system_template_dir = "watchdog"
    audit_tools = ExpectedToolCalls(
        step="watchdog_review",
        tools=frozenset({"submit_watchdog_audit"}),
    )

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: SidecarWatchdogWorkflow,
    ) -> None:
        self.workflow = workflow
        self.pending_decision: WatchdogDecision | None = None
        tools = [register_agent_tool(self.submit_watchdog_audit)]
        super().__init__(agent_name, workgroup, agent_config, workflow=workflow, tools=tools)
        self.refresh_system_prompt()

    def extra_system_prompt_context(self) -> dict[str, object]:
        return {"standalone_readonly_mode": self.workflow.attached_parent is None}

    def knowledge_search_specs(self) -> tuple[tuple[Path, str, str], ...]:
        """Return `(root, scope, package_label)` tuples for target session and inherited knowledge."""
        from forersi.workflow_runtimes.knowledge.store import (
            KNOWLEDGE_DIR_NAME,
            discover_effective_session_knowledge_roots,
        )

        specs: list[tuple[Path, str, str]] = []
        seen: set[Path] = set()
        target_session = self.workflow.resolve_target_session_dir()
        if target_session is not None:
            resolved_target = target_session.expanduser().resolve()
            session_kb = (resolved_target / KNOWLEDGE_DIR_NAME).resolve()
            if session_kb.is_dir() and not session_kb.is_symlink():
                seen.add(session_kb)
                specs.append((session_kb, "session", "session"))
            snap_root = (
                resolved_target / WorkflowConfig.RUNTIME_DIR_NAME / KNOWLEDGE_DIR_NAME
            ).resolve()
            for cand in discover_effective_session_knowledge_roots(resolved_target):
                resolved = cand.expanduser().resolve()
                if not resolved.is_dir() or resolved.is_symlink() or resolved in seen:
                    continue
                seen.add(resolved)
                if resolved == session_kb:
                    specs.append((resolved, "session", "session"))
                elif resolved.is_relative_to(snap_root) and resolved != snap_root:
                    specs.append((resolved, "mounted", resolved.relative_to(snap_root).as_posix()))
                else:
                    specs.append((resolved, "mounted", resolved.name))
        for root, scope, pkg in super().knowledge_search_specs():
            resolved = root.expanduser().resolve()
            if resolved.is_dir() and not resolved.is_symlink() and resolved not in seen:
                seen.add(resolved)
                specs.append((resolved, scope, pkg))
        return tuple(specs)

    def knowledge_search_roots(self) -> tuple[Path, ...]:
        """Search target session `<session>/knowledge/` plus mounted/inherited knowledge packages."""
        return tuple(root for root, _, _ in self.knowledge_search_specs())

    async def submit_watchdog_audit(
        self,
        inspected_paths: Annotated[
            list[str],
            Field(
                min_length=1,
                description=(
                    "Firsthand primary files inspected on disk during this check-in (source files, "
                    "raw `artifacts/`, `transcript.jsonl`, `runtime/infra/`, `runtime/profiling/`, "
                    "`runtime/resources/`, or the isolated holdout directory), never summary reports alone."
                ),
            ),
        ],
        summary: str = "",
        *,
        messages: list[WatchdogMessage] | None = None,
        invalidate_nodes: list[NodeInvalidation] | None = None,
        restore_node_ids: list[str] | None = None,
        role_quotas: list[WatchdogRoleQuota] | None = None,
        upstream_graduation_note: str | None = None,
        pause_session_reason: str | None = None,
        next_check_after_seconds: int | None = None,
    ) -> dict[str, object]:
        """Validate and record the single-step Watchdog decision."""
        self.require_tool_submission("submit_watchdog_audit")
        try:
            decision = WatchdogDecision(
                inspected_paths=inspected_paths,
                summary=summary,
                messages=messages or [],
                invalidate_nodes=invalidate_nodes or [],
                restore_node_ids=restore_node_ids or [],
                role_quotas=role_quotas or [],
                upstream_graduation_note=upstream_graduation_note,
                pause_session_reason=pause_session_reason,
                next_check_after_seconds=(
                    int(next_check_after_seconds) if next_check_after_seconds is not None else None
                ),
            )
        except ValidationError as error:
            raise ToolError(str(error)) from error

        target_dir = self.workflow.resolve_target_session_dir()
        inner_dir = self.workflow.resolve_managed_inner_session_dir(target_dir)
        session_dirs = tuple(
            d.expanduser().resolve()
            for d in (target_dir, inner_dir)
            if d is not None and d.is_dir()
        )
        private_eval_dirs = tuple(
            dict.fromkeys(
                p
                for sdir in session_dirs
                for p in (
                    private_eval_directory_for_session(sdir),
                    resolve_existing_private_eval_directory(sdir),
                )
                if p is not None
            )
        )

        for raw_path in decision.inspected_paths:
            if not safe_expanduser(raw_path).exists() and not _is_reclaimed_retired_workspace_path(
                raw_path, session_dirs
            ):
                raise ToolError(f"`inspected_paths` entry `{raw_path}` does not exist on disk.")
        if not filter_non_report_primary_paths(decision.inspected_paths):
            raise ToolError(
                "`inspected_paths` must include at least one firsthand primary file (source code, "
                "raw `artifacts/`, `transcript.jsonl`, or eval script), never summary reports alone."
            )

        if decision.summary and _text_leaks_private_eval(decision.summary, private_eval_dirs):
            raise ToolError(
                "`summary` is published to Explorer-visible Watchdog reports and must not mention "
                "or leak `.private_eval` or `runtime/private_eval` paths."
            )
        if decision.upstream_graduation_note and _text_leaks_private_eval(
            decision.upstream_graduation_note, private_eval_dirs
        ):
            raise ToolError(
                "`upstream_graduation_note` is written to Explorer-visible `upstream_issues.md` "
                "and must not mention or leak `.private_eval` or `runtime/private_eval` paths."
            )

        if self.workflow.attached_parent is None:
            if decision.has_intervention:
                raise ToolError(
                    "Standalone `--reference` Watchdog runs in read-only forensic mode and cannot "
                    "mutate or message live seats; omit action fields and provide a forensic `summary`."
                )
            if not decision.summary.strip():
                raise ToolError(
                    "Standalone `--reference` mode requires a non-empty `summary` to publish findings."
                )

        if decision.messages:
            targets = _resolve_steerable_target_members(self.workflow)
            has_inner = inner_dir is not None and inner_dir.is_dir()

            def _format_layer_seats(layer_name: _WatchdogTargetLayer) -> str:
                seats = targets.inner_seats if layer_name == "inner" else targets.outer_seats
                return ", ".join(f"`{name}`" for name in seats) or "(none active)"

            def _resolve_layered_target(
                label: str,
                raw: str,
                explicit_layer: _WatchdogTargetLayer | None,
            ) -> tuple[_WatchdogTargetLayer, str]:
                if explicit_layer is not None:
                    if explicit_layer == "inner" and not has_inner:
                        raise ToolError(
                            f"`{label}` specified `layer='inner'`, but this session has no managed inner session."
                        )
                    aliases = (
                        targets.inner_aliases
                        if explicit_layer == "inner"
                        else targets.outer_aliases
                    )
                    seats = (
                        targets.inner_seats if explicit_layer == "inner" else targets.outer_seats
                    )
                    resolved = aliases.get(raw) or resolve_canonical_member_target(raw, seats)
                    if resolved is None:
                        raise ToolError(
                            f"`{label}` target `{raw}` does not belong to the `{explicit_layer}` layer. "
                            f"Valid `{explicit_layer}` seats: {_format_layer_seats(explicit_layer)}."
                        )
                    return explicit_layer, resolved

                outer_match = targets.outer_aliases.get(raw) or resolve_canonical_member_target(
                    raw, targets.outer_seats
                )
                inner_match = (
                    targets.inner_aliases.get(raw)
                    or resolve_canonical_member_target(raw, targets.inner_seats)
                    if has_inner
                    else None
                )
                if outer_match is not None and inner_match is not None:
                    raise ToolError(
                        f"`{label}` target `{raw}` exists in both outer (`{outer_match}`) and inner "
                        f"(`{inner_match}`) layers; specify `inner:{raw}` or `outer:{raw}` "
                        f"(or `layer='inner'` / `layer='outer'`)."
                    )
                if outer_match is not None:
                    return "outer", outer_match
                if inner_match is not None:
                    return "inner", inner_match
                if has_inner:
                    raise ToolError(
                        f"`{label}` target `{raw}` is not an active seat. "
                        f"Outer seats: {_format_layer_seats('outer')}; "
                        f"inner seats: {_format_layer_seats('inner')}."
                    )
                raise ToolError(
                    f"`{label}` target `{raw}` is not an active seat. "
                    f"Valid seats: {_format_layer_seats('outer')}."
                )

            resolved_messages: list[WatchdogMessage] = []
            for entry in decision.messages:
                resolved_layer, resolved_seat = _resolve_layered_target(
                    "messages", entry.target, entry.layer
                )
                role_map = targets.inner_roles if resolved_layer == "inner" else targets.outer_roles
                target_role = role_map.get(resolved_seat, _infer_role_from_seat(resolved_seat))
                if target_role not in {
                    "ResourceManager",
                    "Experimenter",
                    "Checker",
                    "Watchdog",
                } and (_text_leaks_private_eval(entry.message, private_eval_dirs)):
                    raise ToolError(
                        f"Message to {target_role or 'seat'} `{resolved_seat}` must not mention "
                        "or leak `.private_eval` or `runtime/private_eval` paths; summarize only "
                        "public aggregate findings."
                    )
                resolved_messages.append(
                    WatchdogMessage(
                        target=resolved_seat,
                        message=entry.message,
                        urgent=entry.urgent,
                        layer=resolved_layer,
                    )
                )

            decision = decision.model_copy(
                update={
                    "messages": resolved_messages,
                }
            )

        affected_descendants: list[str] = []
        if decision.invalidate_nodes:
            outer_items = read_pool_items_safe(target_dir) if target_dir is not None else []
            inner_items = read_pool_items_safe(inner_dir) if inner_dir is not None else []
            outer_by_id = {it.exploration_id: it for it in outer_items if it.exploration_id}
            inner_by_id = {it.exploration_id: it for it in inner_items if it.exploration_id}
            resolved_invalidations: list[NodeInvalidation] = []
            outer_inv_ids: list[str] = []
            inner_inv_ids: list[str] = []
            for entry in decision.invalidate_nodes:
                if _text_leaks_private_eval(entry.evidence, private_eval_dirs):
                    raise ToolError(
                        f"`invalidate_nodes` evidence for `#{entry.node_id}` is persisted to "
                        "Explorer-visible `record.md` and Watchdog reports and must not mention "
                        "or leak `.private_eval` or `runtime/private_eval` paths."
                    )
                if entry.node_id == BASELINE_ID and not entry.labels:
                    raise ToolError(
                        f"Cannot retire baseline node `#{BASELINE_ID}` wholesale via "
                        "`invalidate_nodes`; pass `labels=['<label>']` (or `label='<label>'`) "
                        "to invalidate specific bug-inflated labels on `#0` without retiring `#0`."
                    )
                if entry.layer == "inner" and inner_dir is None:
                    raise ToolError(
                        f"`invalidate_nodes` entry `#{entry.node_id}` specified `layer='inner'`, "
                        "but this session has no managed inner session."
                    )
                layer: _WatchdogTargetLayer = entry.layer or "outer"
                if inner_dir is not None and entry.layer is None:
                    in_outer, in_inner = entry.node_id in outer_by_id, entry.node_id in inner_by_id
                    if in_inner and not in_outer:
                        layer = "inner"
                    elif in_outer and not in_inner:
                        layer = "outer"
                    elif in_inner and in_outer:
                        raise ToolError(
                            f"Node `#{entry.node_id}` exists in both outer and inner pools; "
                            f"specify `layer='inner'` (task node) or `layer='outer'` (workflow candidate)."
                        )
                    else:
                        raise ToolError(
                            f"Node `#{entry.node_id}` was not found in either outer or inner exploration pools."
                        )
                target_map = inner_by_id if layer == "inner" else outer_by_id
                target_item = target_map.get(entry.node_id)
                if target_item is None:
                    raise ToolError(
                        f"Node `#{entry.node_id}` was not found in the `{layer}` exploration pool."
                    )
                if entry.labels:
                    available_labels = {
                        m.condition.strip()
                        for m in target_item.measurements
                        if m.condition and m.condition.strip()
                    } | {
                        rec.label.strip()
                        for rec in target_item.experiment_results
                        if rec.label and rec.label.strip()
                    }
                    missing_labels = [lbl for lbl in entry.labels if lbl not in available_labels]
                    if missing_labels:
                        raise ToolError(
                            f"`invalidate_nodes` label(s) {missing_labels!r} do not match any "
                            f"recorded measurement/result on `#{entry.node_id}` "
                            f"(available: {sorted(available_labels)!r})."
                        )
                resolved_invalidations.append(entry.model_copy(update={"layer": layer}))
                if layer == "inner":
                    inner_inv_ids.append(entry.node_id)
                else:
                    outer_inv_ids.append(entry.node_id)
            decision = decision.model_copy(update={"invalidate_nodes": resolved_invalidations})
            if outer_inv_ids and outer_items:
                for desc in find_affected_descendants(outer_items, outer_inv_ids):
                    if desc.exploration_id:
                        prefix = "outer:" if inner_dir is not None else ""
                        affected_descendants.append(
                            f"{prefix}#{desc.exploration_id} ({desc.status})"
                        )
            if inner_inv_ids and inner_items:
                for desc in find_affected_descendants(inner_items, inner_inv_ids):
                    if desc.exploration_id:
                        affected_descendants.append(f"inner:#{desc.exploration_id} ({desc.status})")

        if decision.role_quotas:
            parent = self.workflow.attached_parent
            allowed_outer_roles: set[str] | None = None
            if parent is not None:
                allowed_outer_roles = (
                    set(parent.agent_roles) | set(parent.companion_role_names)
                ) - {"Coordinator"}
            allowed_inner_roles: set[str] | None = None
            if inner_dir is not None and inner_dir.is_dir():
                from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

                with suppress(OSError, ValueError, KeyError, TypeError):
                    inner_cls = WorkflowRunner.resolve_saved_workflow_class(inner_dir)
                    allowed_inner_roles = (
                        set(inner_cls.agent_roles) | set(inner_cls.companion_role_names)
                    ) - {"Coordinator"}
            resolved_quotas: list[WatchdogRoleQuota] = []
            for entry in decision.role_quotas:
                if entry.layer == "inner" and inner_dir is None:
                    raise ToolError(
                        f"`role_quotas` entry for `{entry.role}` specified `layer='inner'`, "
                        "but this session has no managed inner session."
                    )
                q_layer: _WatchdogTargetLayer = entry.layer or "outer"
                if inner_dir is not None and entry.layer is None:
                    if entry.role in ("Explorer", "ResourceManager", "Experimenter", "Knowledge"):
                        q_layer = "inner"
                    elif entry.role in ("Supervisor", "Watchdog"):
                        q_layer = "outer"
                    elif entry.role == "Checker":
                        raise ToolError(
                            "Both outer and inner sessions run a `Checker`; specify "
                            "`layer='inner'` or `layer='outer'` on `WatchdogRoleQuota`."
                        )
                allowed_for_layer = (
                    allowed_inner_roles if q_layer == "inner" else allowed_outer_roles
                )
                if allowed_for_layer is not None and entry.role not in allowed_for_layer:
                    raise ToolError(
                        f"`role_quotas` role `{entry.role}` is not a valid adjustable role on "
                        f"the `{q_layer}` layer (allowed: {sorted(allowed_for_layer)!r})."
                    )
                resolved_quotas.append(entry.model_copy(update={"layer": q_layer}))
            decision = decision.model_copy(update={"role_quotas": resolved_quotas})

        if decision.restore_node_ids:
            active_by_layer: dict[str, set[str]] = {"outer": set(), "inner": set()}
            parent = self.workflow.attached_parent
            outer_pool = getattr(parent, "exploration_pool", None) if parent is not None else None
            if outer_pool is not None:
                active_by_layer["outer"] = {
                    str(b["exploration_id"]) for b in outer_pool.list_active_invalidation_backups()
                }
            if inner_dir is not None and inner_dir.is_dir():
                active_by_layer["inner"] = {
                    str(b["exploration_id"])
                    for b in ExplorationPool(
                        inner_dir, read_only=True
                    ).list_active_invalidation_backups()
                }

            cleaned_restore: list[str] = []
            for raw_id in decision.restore_node_ids:
                try:
                    req_layer, nid = _parse_layered_ref(raw_id, strip_hash=True)
                except ValueError as err:
                    raise ToolError(str(err)) from err
                active_matches: list[str] = []
                if req_layer is not None:
                    if nid in active_by_layer[req_layer]:
                        active_matches.append(
                            f"{req_layer}:{nid}" if inner_dir is not None else nid
                        )
                else:
                    for layer_name in ("outer", "inner"):
                        if nid in active_by_layer[layer_name]:
                            active_matches.append(
                                f"{layer_name}:{nid}" if inner_dir is not None else nid
                            )
                if not active_matches:
                    raise ToolError(
                        f"`restore_node_ids` entry `{raw_id}` has no active reversible Watchdog "
                        "invalidation backup."
                    )
                if len(active_matches) > 1:
                    raise ToolError(
                        f"`restore_node_ids` entry `#{nid}` matches multiple layers "
                        f"({active_matches}); specify `'inner:#{nid}'` or `'outer:#{nid}'`."
                    )
                cleaned_restore.append(active_matches[0])
            decision = decision.model_copy(update={"restore_node_ids": cleaned_restore})

        self.pending_decision = decision
        self.turn_recorded_intervention = decision.has_intervention
        result: dict[str, object] = {
            "recorded": True,
            "has_intervention": decision.has_intervention,
        }
        if affected_descendants:
            result["affected_descendants"] = affected_descendants
        return result


def _text_leaks_private_eval(text: str, private_eval_dirs: tuple[Path, ...]) -> bool:
    """Return True when `text` leaks `.private_eval`, `runtime/private_eval`, or a session private dir."""
    if contains_private_eval_reference(text):
        return True
    return any(
        contains_private_eval_reference(text, private_eval_dir=pdir) for pdir in private_eval_dirs
    )


def _is_reclaimed_retired_workspace_path(raw_path: str, session_dirs: tuple[Path, ...]) -> bool:
    """Tolerate `inspected_paths` pointing inside a retired/reclaimed node workspace just reaped mid-turn."""
    if not session_dirs:
        return False
    try:
        candidate = safe_expanduser(raw_path).resolve(strict=False)
    except (OSError, RuntimeError, ValueError):
        return False
    for session_dir in session_dirs:
        ws_root = (session_dir / WorkflowConfig.WORKSPACES_DIR_NAME).resolve(strict=False)
        if not candidate.is_relative_to(ws_root) or candidate == ws_root:
            continue
        rel_parts = candidate.relative_to(ws_root).parts
        if not rel_parts:
            continue
        node_dir_name = rel_parts[0]
        node_ws_dir = ws_root / node_dir_name
        if node_ws_dir.exists():
            continue
        items = read_pool_items_safe(session_dir)
        for item in items:
            if not item.exploration_id:
                continue
            item_ws_matches = item.exploration_id == node_dir_name or (
                bool(item.code_workspace_path)
                and Path(item.code_workspace_path).name == node_dir_name
            )
            if item_ws_matches and item.status in SETTLED_EXPLORATION_STATUSES:
                return True
    return False


_WORKGROUP_TO_ROLE: dict[str, str] = {
    "explorers": "Explorer",
    "resource_managers": "ResourceManager",
    "experimenters": "Experimenter",
    "supervisors": "Supervisor",
    "maintainers": "Maintainer",
    "checkers": "Checker",
    "knowledge": "Knowledge",
    "watchdogs": "Watchdog",
}


@dataclass(frozen=True, slots=True)
class _SteerableTargetMembers:
    """Layer-aware index of steerable seats across outer and optional managed inner sessions."""

    outer_aliases: dict[str, str]
    outer_seats: tuple[str, ...]
    outer_roles: dict[str, str]
    inner_aliases: dict[str, str] = field(default_factory=dict)
    inner_seats: tuple[str, ...] = ()
    inner_roles: dict[str, str] = field(default_factory=dict)

    @property
    def all_seats(self) -> tuple[str, ...]:
        return tuple(sorted(set(self.outer_seats) | set(self.inner_seats)))


def _infer_role_from_seat(canonical_seat: str, explicit_role: str = "") -> str:
    if cleaned := explicit_role.strip():
        return cleaned
    wg, _, short = canonical_seat.lower().partition("/")
    if canonical_seat.lower() == "global/coordinator" or short == "coordinator":
        return "Coordinator"
    return _WORKGROUP_TO_ROLE.get(wg, "")


def _resolve_steerable_target_members(
    workflow: SidecarWatchdogWorkflow,
) -> _SteerableTargetMembers:
    """Return layer-aware steerable seats covering EVERY seat across outer and managed inner sessions."""
    outer_aliases: dict[str, str] = {}
    outer_seats: list[str] = []
    outer_roles: dict[str, str] = {}
    inner_aliases: dict[str, str] = {}
    inner_seats: list[str] = []
    inner_roles: dict[str, str] = {}
    parent = workflow.attached_parent
    target_dir = workflow.resolve_target_session_dir()

    def register(
        layer: _WatchdogTargetLayer,
        full_name: str,
        short_name: str,
        *,
        role: str = "",
    ) -> None:
        if not full_name:
            return
        aliases = inner_aliases if layer == "inner" else outer_aliases
        seats = inner_seats if layer == "inner" else outer_seats
        roles = inner_roles if layer == "inner" else outer_roles
        if full_name not in seats:
            seats.append(full_name)
        aliases[full_name] = full_name
        if short_name:
            aliases.setdefault(short_name, full_name)
        resolved_role = _infer_role_from_seat(full_name, role)
        if resolved_role and full_name not in roles:
            roles[full_name] = resolved_role

    if parent is not None:
        # Coordinator + all parent workgroups + attached sidecar workgroups (Checker, Knowledge).
        if parent.coordinator is not None and not parent.coordinator.agent_runtime.closed:
            register(
                "outer",
                parent.coordinator.get_full_name(),
                parent.coordinator.agent_name,
                role=parent.coordinator.role_name,
            )
        for wg in tuple(parent.workgroups.values()):
            for member in tuple(wg.agents.values()):
                if not member.agent_runtime.closed and member.state not in (
                    AgentState.RETIRED,
                    AgentState.FAILED,
                ):
                    register(
                        "outer",
                        member.get_full_name(),
                        member.agent_name,
                        role=member.role_name,
                    )
        for sub_attr in ("checker_sidecar", "knowledge_live_sidecar"):
            sidecar = getattr(parent, sub_attr, None)
            sub_wf = getattr(sidecar, "subworkflow", None) if sidecar is not None else None
            default_sub_role = "Checker" if sub_attr == "checker_sidecar" else "Knowledge"
            if sub_wf is not None:
                for wg in tuple(sub_wf.workgroups.values()):
                    for member in tuple(wg.agents.values()):
                        if not member.agent_runtime.closed and member.state not in (
                            AgentState.RETIRED,
                            AgentState.FAILED,
                        ):
                            register(
                                "outer",
                                member.get_full_name(),
                                member.agent_name,
                                role=member.role_name,
                            )
                    for saved_name in wg.saved_member_names:
                        if saved_name and not wg.is_member_retired(saved_name):
                            register(
                                "outer",
                                f"{wg.workgroup_name}/{saved_name}",
                                saved_name,
                                role=default_sub_role,
                            )
            elif sidecar is not None:
                # Only advertise an unstarted sidecar seat when that role is actually enabled on
                # the parent revision (avoiding phantom delivery to disabled sidecars while still
                # allowing default-omitted `Knowledge` roles that fall back to a donor quota).
                if sub_attr == "knowledge_live_sidecar":
                    is_enabled_fn = getattr(sidecar, "is_enabled", None)
                    role_enabled = bool(is_enabled_fn()) if callable(is_enabled_fn) else False
                else:
                    parent_rev = parent.task.current_task
                    role_allocs = (
                        parent_rev.task_submission.agent_team.roles.get(default_sub_role, ())
                        if parent_rev is not None
                        else ()
                    )
                    role_enabled = bool(role_allocs) and any(
                        getattr(alloc, "quota", None) != 0 for alloc in role_allocs
                    )
                if role_enabled:
                    if sub_attr == "checker_sidecar":
                        register("outer", "checkers/checker-1", "checker-1", role="Checker")
                    elif sub_attr == "knowledge_live_sidecar":
                        register("outer", "knowledge/knowledge-1", "knowledge-1", role="Knowledge")
        for driver_attr, wg_name, role_label in (
            ("explorers", "explorers", "Explorer"),
            ("resources", "resource_managers", "ResourceManager"),
            ("experiments", "experimenters", "Experimenter"),
        ):
            driver = getattr(parent, driver_attr, None)
            fn = getattr(driver, "active_slot_agent_names", None)
            if callable(fn):
                for short in fn():
                    clean = str(short or "").strip()
                    if clean:
                        register("outer", f"{wg_name}/{clean}", clean, role=role_label)
        if isinstance(parent, LeadCheckerPoolWorkflow):
            lead_wg = getattr(parent, "lead_workgroup_name", "")
            lead_role = getattr(getattr(parent, "lead_role_cls", None), "role_name", "")
            if isinstance(lead_wg, str) and lead_wg:
                for saved_lead in parent.saved_workgroup_member_names(lead_wg):
                    register("outer", f"{lead_wg}/{saved_lead}", saved_lead, role=lead_role)

    def _scan_dir(layer: _WatchdogTargetLayer, scan_dir: Path) -> None:
        for row in read_agent_state_rows(scan_dir, include_subworkflows=True):
            state = str(row.get("state") or "").strip().lower()
            wg = str(row.get("workgroup") or "").strip()
            ag = str(row.get("agent") or "").strip()
            role = str(row.get("role") or "").strip()
            full = str(row.get("member") or (f"{wg}/{ag}" if wg and ag else ag)).strip()
            if full and state not in ("retired", "failed") and not full.startswith("watchdogs/"):
                register(layer, full, full.rsplit("/", 1)[-1], role=role)

    if target_dir is not None and target_dir.is_dir():
        _scan_dir("outer", target_dir)
        inner_dir = workflow.resolve_managed_inner_session_dir(target_dir)
        if inner_dir is not None and inner_dir.is_dir():
            _scan_dir("inner", inner_dir)
            from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

            with suppress(OSError, ValueError, KeyError, TypeError):
                inner_cls = WorkflowRunner.resolve_saved_workflow_class(inner_dir)
                if getattr(inner_cls, "uses_resident_coordinator", False):
                    register("inner", "global/coordinator", "coordinator", role="Coordinator")
                if "Checker" in getattr(inner_cls, "required_team_role_names", ()) and not any(
                    s.startswith("checkers/") for s in inner_seats
                ):
                    register("inner", "checkers/checker-1", "checker-1", role="Checker")
                if "Knowledge" in getattr(inner_cls, "companion_role_names", ()) and not any(
                    s.startswith("knowledge/") for s in inner_seats
                ):
                    from forersi.workflow_runtimes.exploration_pool.task_state import (
                        read_latest_task_revision,
                    )

                    inner_rev = read_latest_task_revision(inner_dir)
                    inner_sub = (
                        inner_rev.get("task_submission", inner_rev)
                        if isinstance(inner_rev, dict)
                        else {}
                    )
                    inner_team = (
                        inner_sub.get("agent_team", {}) if isinstance(inner_sub, dict) else {}
                    )
                    inner_roles_map = (
                        inner_team.get("roles", {}) if isinstance(inner_team, dict) else {}
                    )
                    raw_kb_allocs = (
                        inner_roles_map.get("Knowledge")
                        if isinstance(inner_roles_map, dict)
                        else None
                    )
                    kb_explicitly_disabled = (
                        isinstance(raw_kb_allocs, list)
                        and bool(raw_kb_allocs)
                        and all(isinstance(a, dict) and a.get("quota") == 0 for a in raw_kb_allocs)
                    )
                    if not kb_explicitly_disabled:
                        register("inner", "knowledge/knowledge-1", "knowledge-1", role="Knowledge")

    outer_seats.sort()
    inner_seats.sort()
    return _SteerableTargetMembers(
        outer_aliases=outer_aliases,
        outer_seats=tuple(outer_seats),
        outer_roles=outer_roles,
        inner_aliases=inner_aliases,
        inner_seats=tuple(inner_seats),
        inner_roles=inner_roles,
    )


def resolve_target_task_declaration_path(target_dir: Path | None) -> Path | None:
    """Resolve the latest persisted task declaration file inside `target_dir`, if present."""
    if target_dir is None or not target_dir.is_dir():
        return None
    resolved_root = target_dir.resolve()
    rev_num, _ = task_state.read_latest_task_revision_with_number(resolved_root)
    if rev_num > 0:
        cand = resolved_root / WorkflowConfig.RUNTIME_DIR_NAME / "task" / f"revision_{rev_num}.json"
        if cand.is_file():
            return cand.resolve()
    for fallback in (
        resolved_root / WorkflowConfig.RUNTIME_DIR_NAME / "task" / "source_task.md",
        resolved_root / "task.json",
    ):
        if fallback.is_file():
            return fallback.resolve()
    return None
