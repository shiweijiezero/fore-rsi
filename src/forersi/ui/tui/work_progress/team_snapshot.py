# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Pure read-only Agent Team snapshot, pool column partitioning, and wire-bus routing model."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from forersi.agent_runtimes.base_runtime import (
    PAUSED_PANE_STATES,
    TERMINAL_PANE_STATES,
    resolve_inactive_member_state,
)
from forersi.agent_runtimes.usage_store import (
    infer_role_name,
    parse_member_seat_and_generation,
    split_member_reference,
)
from forersi.config import UiLanguage
from forersi.reporting import ComparisonKey, MeasuredBaseline
from forersi.workflow_runtimes.exploration_pool import ExplorationItem, SessionProgress

from .canvas_view import LINE_DOWN, LINE_LEFT, LINE_RIGHT, LINE_UP
from .dag_layout import STATUS_GLYPHS, ProvisionalNode
from .i18n import (
    ACTIVE_STATUSES,
    COLOR_AMBER,
    COLOR_BLUE,
    COLOR_SKY,
    COLOR_SLATE,
    STATUS_STYLES,
    DisplayStatus,
    LiveItemSubphase,
    provisional_step_label,
    resolve_node_display_color,
    translate,
)
from .node_timing import (
    SessionPhaseTimingContext,
    is_co_lease_standby_node,
    minute_display_bucket,
    provisional_timing_signature,
    resolve_node_phase_timings,
    resolve_provisional_elapsed_seconds,
)

if TYPE_CHECKING:
    pass

__all__ = [
    "PAUSED_PANE_STATES",
    "TERMINAL_PANE_STATES",
    "AgentMemberSnapshot",
    "AgentTeamSnapshot",
    "NodeStatusProjection",
    "NodeVisualState",
    "ProvisionalVisualState",
    "QuotaNoticeSnapshot",
    "build_active_nodes_timing_signature",
    "build_agent_team_snapshot",
    "build_node_status_projection",
    "count_working_members",
    "effective_member_state",
    "has_current_round_evaluation",
    "humanize_custom_step",
    "infer_order_workgroup",
    "item_matches_provisional_seat",
    "layout_pool_columns",
    "member_number_key",
    "partition_team_workgroups",
    "project_provisional_nodes",
    "resolve_item_visual_state",
    "resolve_provisional_visual",
    "route_bus_wire",
]

REPORT_STEM_RE = re.compile(r"^(.+)-review-\d+\.md$")
_SETTLED_ITEM_STATUSES: frozenset[str] = frozenset({"mature", "retired", "rejected"})
_PASSIVE_MEMBER_STEPS: frozenset[str] = frozenset(
    {"await_experiment", "blind_check", "sleep_monitor_inner", "await_queue"}
)
_POST_NODE_STEPS: frozenset[str] = _PASSIVE_MEMBER_STEPS | frozenset(
    {
        "settle_turn",
        "conclude_exploration",
        "implement_and_probe",
        "exploration",
        "run_experiment",
        "check_experiments",
        "check_publication",
        "check_workflow",
        "rsi_checker_pass1",
        "rsi_checker_pass2",
        "pass1_blind_technical_review",
        "pass2_craft_and_verdict",
    }
)
_SUBPHASE_LABEL_KEYS: dict[LiveItemSubphase, str] = {
    "reviewing": "Reviewing",
    "queued_for_review": "Queued for review",
    "awaiting_conclusion": "Awaiting conclusion",
    "awaiting_quota": "Awaiting quota",
    "awaiting_auth": "Sign in required",
    "awaiting_slot": "Awaiting slot",
}


@dataclass(frozen=True, slots=True)
class AgentMemberSnapshot:
    """Immutable view of one live or checkpointed workflow agent for `AgentTeamGraph`."""

    workgroup: str
    agent: str
    role: str
    state: str
    step: str | None = None
    turn_started_at_seconds: float | None = None
    model: str | None = None
    effort: str | None = None
    specialty: str | None = None
    item_ids: tuple[str, ...] = ()
    slot_stage: str | None = None
    leased_units: tuple[str, ...] = ()
    monitoring_gpu: bool = False
    active_subagents: int = 0
    max_subagents: int | None = None
    compaction_events: int = 0
    rotation_recommended: bool = False

    @property
    def item_id(self) -> str | None:
        """Return the primary active `#ID` node for single-item callers, or `None`."""
        return self.item_ids[0] if self.item_ids else None


@dataclass(frozen=True, slots=True)
class QuotaNoticeSnapshot:
    """Live partial or full harness/model quota depletion and active failover target summary."""

    harness: str
    whole_harness: bool = False
    models: tuple[str, ...] = ()
    reset_hint: str | None = None
    active_fallbacks: tuple[str, ...] = ()
    reason: str = ""


@dataclass(frozen=True, slots=True)
class AgentTeamSnapshot:
    """Workflow-neutral team topology snapshot combining `agent_states.json`, checkpoint, and pool."""

    members: tuple[AgentMemberSnapshot, ...] = ()
    pending_explorer_slots: int = 0
    explorer_slots: tuple[int, int | str] | None = None
    queued_experiment_ids: tuple[str, ...] = ()
    pending_conclusion_ids: tuple[str, ...] = ()
    experiment_authors: tuple[tuple[str, str], ...] = ()
    authored_workgroups: tuple[str, ...] = ()
    watchdog_review_count: int = 0
    reports_by_agent: tuple[tuple[str, int], ...] = ()
    control_pools: tuple[str, ...] = ()
    pool_queues: tuple[tuple[str, tuple[str, ...]], ...] = ()
    active_links: tuple[tuple[str, str], ...] = ()
    auth_required_harnesses: tuple[str, ...] = ()
    quota_notices: tuple[QuotaNoticeSnapshot, ...] = ()


def build_agent_team_snapshot(
    raw_states: Mapping[str, Any] | None,
    raw_checkpoint: Mapping[str, Any] | None,
    *,
    items: Sequence[ExplorationItem] = (),
    explorer_slots: tuple[int, int | str] | None = None,
    watchdog_review_count: int = 0,
    report_names: Sequence[str] = (),
    phase_timing_context: SessionPhaseTimingContext | None = None,
    extra_state_maps: Sequence[Mapping[str, Any]] = (),
) -> AgentTeamSnapshot:
    """Merge live `agent_states.json`, `checkpoint.json`, reports, and pool items generically."""
    standby_ids = (
        {
            it.exploration_id
            for it in items
            if it.exploration_id and is_co_lease_standby_node(it, phase_timing_context)
        }
        if phase_timing_context is not None
        else set()
    )
    slot_meta: dict[str, tuple[str | None, str | None]] = {}
    experimenter_items: dict[str, list[str]] = {}
    experimenter_units: dict[str, list[str]] = {}
    pending_conclusion_ids: list[str] = []
    pending_slots = 0
    saved_members: dict[tuple[str, str], tuple[str, str]] = {}
    checkpoint_agent_items: dict[str, str] = {}
    pool_queues: dict[str, list[str]] = {}
    active_links: list[tuple[str, str]] = []
    control_pools: list[str] = []
    authored_workgroups: list[str] = []

    raw_queued_ids: list[str] = []
    if isinstance(raw_states, Mapping):
        if isinstance(raw_qe := raw_states.get("queued_experiment_ids"), list):
            for raw_qid in raw_qe:
                qid_str = str(raw_qid).strip().lstrip("#")
                if qid_str and qid_str not in raw_queued_ids:
                    raw_queued_ids.append(qid_str)
        if isinstance(raw_authored := raw_states.get("authored_workgroups"), list):
            for wg_item in raw_authored:
                if (
                    isinstance(wg_item, str)
                    and wg_item.strip()
                    and wg_item.strip() not in authored_workgroups
                ):
                    authored_workgroups.append(wg_item.strip())
        if isinstance(raw_ctrl := raw_states.get("control_pools"), list):
            for wg_item in raw_ctrl:
                if (
                    isinstance(wg_item, str)
                    and wg_item.strip()
                    and wg_item.strip() not in control_pools
                ):
                    control_pools.append(wg_item.strip())
        if isinstance(raw_pq := raw_states.get("pool_queues"), Mapping):
            for wg_key, q_list in raw_pq.items():
                if isinstance(wg_key, str) and isinstance(q_list, list):
                    tokens = [str(x).strip() for x in q_list if str(x).strip()]
                    if tokens:
                        pool_queues[wg_key] = tokens
        if isinstance(raw_pc := raw_states.get("pending_conclusion_ids"), list):
            for raw_cid in raw_pc:
                cid_str = str(raw_cid).strip().lstrip("#")
                if cid_str and cid_str not in pending_conclusion_ids:
                    pending_conclusion_ids.append(cid_str)
        if isinstance(raw_links := raw_states.get("active_links"), list):
            for link in raw_links:
                if isinstance(link, Mapping):
                    src = str(link.get("from_workgroup") or "").strip()
                    dst = str(link.get("to_workgroup") or "").strip()
                    if src and dst and (src, dst) not in active_links:
                        active_links.append((src, dst))

    observing_cid: str | None = None
    active_maint_cid: str | None = None
    settled_item_ids: set[str] = {
        item.exploration_id
        for item in items
        if item.exploration_id is not None
        and (item.status in _SETTLED_ITEM_STATUSES or bool(item.branch_stop_reason))
    }
    raw_member_states: dict[str, str] = {}
    if isinstance(raw_states, Mapping) and isinstance(raw_states.get("members"), list):
        for raw_m in raw_states["members"]:
            if isinstance(raw_m, Mapping) and raw_m.get("agent") and raw_m.get("state"):
                raw_member_states[str(raw_m["agent"])] = str(raw_m["state"])
    if isinstance(raw_checkpoint, Mapping):
        if (obs_raw := raw_checkpoint.get("observing_candidate_id")) and (
            str(obs_raw) not in settled_item_ids
        ):
            observing_cid = str(obs_raw)
        if (maint_cid_raw := raw_checkpoint.get("active_candidate_id")) and (
            str(maint_cid_raw) not in settled_item_ids
        ):
            active_maint_cid = str(maint_cid_raw)
        for ck_key, ck_val in raw_checkpoint.items():
            if ck_key.endswith("_name") and isinstance(ck_val, str) and ck_val.strip():
                role_stem = ck_key.removesuffix("_name")
                wg_hint, bare_ag = split_member_reference(ck_val)
                ag_name = bare_ag or ck_val.strip()
                wg_name = wg_hint or (
                    "global"
                    if role_stem == "coordinator"
                    else ("knowledge" if role_stem == "knowledge" else f"{role_stem}s")
                )
                role_title = infer_role_name(role_stem, {})
                saved_members[wg_name, ag_name] = (role_title, "paused")
                if role_stem == "supervisor":
                    if observing_cid:
                        checkpoint_agent_items.setdefault(ag_name, observing_cid)
                    elif (
                        isinstance(raw_cycle := raw_checkpoint.get("pending_cycle_state"), Mapping)
                        and raw_cycle
                    ):
                        sup_stage = (
                            "evolve_or_observe" if raw_cycle.get("diagnosis") else "diagnose_inner"
                        )
                        slot_meta.setdefault(ag_name, (sup_stage, None))
                    elif raw_member_states.get(ag_name) in ("quota_exhausted", "auth_required"):
                        sup_stage = "bootstrap_baseline" if not items else "diagnose_inner"
                        slot_meta.setdefault(ag_name, (sup_stage, None))
                elif role_stem == "maintainer":
                    if active_maint_cid:
                        checkpoint_agent_items.setdefault(ag_name, active_maint_cid)
                    elif (
                        isinstance(raw_cycle := raw_checkpoint.get("pending_cycle_state"), Mapping)
                        and raw_cycle
                        and isinstance(raw_stage := raw_checkpoint.get("current_stage"), str)
                        and raw_stage.strip()
                        and raw_stage.strip().lower() not in ("settle_turn", "blind_check")
                    ):
                        slot_meta.setdefault(ag_name, (raw_stage.strip(), None))
                    elif raw_member_states.get(ag_name) in ("quota_exhausted", "auth_required"):
                        raw_stage = str(raw_checkpoint.get("current_stage") or "").strip()
                        maint_stage = (
                            raw_stage
                            if raw_stage and raw_stage.lower() not in ("settle_turn", "blind_check")
                            else "scope_and_design"
                        )
                        slot_meta.setdefault(ag_name, (maint_stage, None))
            elif ck_key.endswith("_pool_agents"):
                role_stem = ck_key.removesuffix("_pool_agents")
                wg_name = "knowledge" if role_stem == "knowledge" else f"{role_stem}s"
                role_title = infer_role_name(role_stem, {})
                names = (
                    list(ck_val.keys())
                    if isinstance(ck_val, Mapping)
                    else (ck_val if isinstance(ck_val, list) else [])
                )
                for raw_ag in names:
                    if raw_ag and str(raw_ag).strip():
                        saved_members[wg_name, str(raw_ag).strip()] = (role_title, "paused")
            elif ck_key.endswith("_orders") and isinstance(ck_val, list):
                for order in ck_val:
                    if not isinstance(order, Mapping):
                        continue
                    oid = str(order.get("order_id") or "").strip()
                    ostatus = str(order.get("status") or "")
                    target_wg = infer_order_workgroup(order, saved_members)
                    if ostatus in ("pending", "rework_requested") and oid and target_wg:
                        bucket = pool_queues.setdefault(target_wg, [])
                        if oid not in bucket:
                            bucket.append(oid)
                    elif ostatus == "in_progress":
                        ocid = str(order.get("candidate_id") or "").strip()
                        for field_k, field_v in order.items():
                            if (
                                field_k.startswith("assigned_")
                                and isinstance(field_v, str)
                                and field_v.strip()
                                and ocid
                            ):
                                _, bare_assigned = split_member_reference(field_v)
                                checkpoint_agent_items[bare_assigned or field_v.strip()] = ocid

        if isinstance(expl_slots := raw_checkpoint.get("explorer_pool_slots"), list):
            for entry in expl_slots:
                if not isinstance(entry, Mapping):
                    continue
                ex = str(entry.get("explorer_name") or "")
                if not ex:
                    continue
                is_dormant_entry = entry.get("dormant") is True
                is_parked_entry = entry.get("no_viable_direction_parked") is True
                awaiting_id = (
                    str(entry["awaiting_experiment_id"])
                    if entry.get("awaiting_experiment_id") is not None
                    else None
                )
                raw_stage = str(entry.get("step_state") or entry.get("stage") or "") or None
                stage = "await_experiment" if awaiting_id is not None else raw_stage
                item_id = (
                    awaiting_id
                    if awaiting_id is not None
                    else (str(entry["item_id"]) if entry.get("item_id") is not None else None)
                )
                if is_dormant_entry and item_id is None:
                    continue
                slot_meta[ex] = (None if (is_parked_entry and item_id is None) else stage, item_id)
                if not is_dormant_entry or item_id is not None:
                    saved_members["explorers", ex] = ("Explorer", "paused")
        if isinstance(ready_list := raw_checkpoint.get("pending_conclusion_items"), list):
            for raw_id in ready_list:
                if raw_id is not None and str(raw_id) and str(raw_id) not in pending_conclusion_ids:
                    pending_conclusion_ids.append(str(raw_id))
        if isinstance(deferred_pubs := raw_checkpoint.get("pending_baseline_publications"), list):
            for raw_pub in deferred_pubs:
                if isinstance(raw_pub, Mapping):
                    pub_id = raw_pub.get("item_id")
                    if (
                        pub_id is not None
                        and str(pub_id)
                        and str(pub_id) not in pending_conclusion_ids
                    ):
                        pending_conclusion_ids.append(str(pub_id))
        if isinstance(runs := raw_checkpoint.get("interrupted_runs"), Mapping):
            for item_id_key, run_val in runs.items():
                if not isinstance(run_val, Mapping):
                    continue
                owner = str(run_val.get("owner") or "")
                agent_name = owner.rpartition("/")[2] or owner
                if not agent_name:
                    continue
                eid_str = str(item_id_key)
                if eid_str not in standby_ids:
                    id_bucket = experimenter_items.setdefault(agent_name, [])
                    if eid_str not in id_bucket:
                        id_bucket.append(eid_str)
                raw_units = run_val.get("units")
                if isinstance(raw_units, list):
                    unit_bucket = experimenter_units.setdefault(agent_name, [])
                    for u in raw_units:
                        if u and str(u) not in unit_bucket:
                            unit_bucket.append(str(u))

    queued_ids: list[str] = []
    actively_running_exp_ids: set[str] = set()
    exploring_without_eval_ids: set[str] = set()
    experiment_authors: dict[str, str] = {}
    checker_active_items: dict[str, tuple[int, str]] = {}
    for item in items:
        eid = item.exploration_id
        if eid is None:
            continue
        if item.workgroup_name and item.workgroup_name not in authored_workgroups:
            authored_workgroups.append(item.workgroup_name)
        _, bare_explorer = split_member_reference(item.explorer_name)
        _, bare_experimenter = split_member_reference(item.experimenter_name)
        _, bare_checker = split_member_reference(item.checker_name)
        if bare_explorer:
            experiment_authors[eid] = bare_explorer
        if item.status == "pending_confirmation" and not item.branch_stop_reason:
            chk_token = f"#{eid}"
            chk_bucket = pool_queues.setdefault("checkers", [])
            if chk_token not in chk_bucket:
                chk_bucket.append(chk_token)
        if item.status == "queued_for_experiment" or eid in standby_ids:
            if eid not in queued_ids:
                queued_ids.append(eid)
            if (
                eid == "0"
                and bare_explorer
                and slot_meta.get(bare_explorer, (None, None))[1] is None
            ):
                slot_meta[bare_explorer] = ("await_experiment", eid)
        elif item.status == "experimenting":
            actively_running_exp_ids.add(eid)
            if bare_experimenter:
                id_bucket = experimenter_items.setdefault(bare_experimenter, [])
                if eid not in id_bucket:
                    id_bucket.append(eid)
            if (
                eid == "0"
                and bare_explorer
                and slot_meta.get(bare_explorer, (None, None))[1] is None
            ):
                slot_meta[bare_explorer] = ("await_experiment", eid)
        elif (
            item.status == "exploring"
            and not item.branch_stop_reason
            and not item.experiment_result
            and not item.measurements
            and item.measured_at_seconds is None
        ):
            exploring_without_eval_ids.add(eid)
        if bare_checker and item.status in ("exploring", "mature"):
            cand = (int(eid) if eid.isdecimal() else -1, eid)
            prior = checker_active_items.get(bare_checker)
            if prior is None or cand > prior:
                checker_active_items[bare_checker] = cand
    for qid in raw_queued_ids:
        if qid not in actively_running_exp_ids and qid not in queued_ids:
            queued_ids.append(qid)

    reports_by_agent: dict[str, int] = {}
    for fname in report_names:
        if match := REPORT_STEM_RE.match(fname):
            ag_stem = match.group(1)
            reports_by_agent[ag_stem] = reports_by_agent.get(ag_stem, 0) + 1

    def resolve_exp_leases(agent_name: str) -> tuple[tuple[str, ...], tuple[str, ...], bool]:
        ids = tuple(
            sorted(
                experimenter_items.get(agent_name, ()),
                key=lambda k: (0, int(k)) if k.isdecimal() else (1, k),
            )
        )
        units = tuple(experimenter_units.get(agent_name, ()))
        return (ids, units, bool(ids))

    members: list[AgentMemberSnapshot] = []
    seen: set[tuple[str, str]] = set()
    auth_harnesses: set[str] = set()
    quota_notices: list[QuotaNoticeSnapshot] = []
    if isinstance(raw_states, Mapping):
        if isinstance(raw_states.get("auth_required_harnesses"), list):
            for raw_h in raw_states["auth_required_harnesses"]:
                if isinstance(raw_h, str) and raw_h.strip():
                    auth_harnesses.add(raw_h.strip())
        if isinstance(raw_states.get("quota_notices"), list):
            for raw_qn in raw_states["quota_notices"]:
                if isinstance(raw_qn, Mapping) and raw_qn.get("harness"):
                    raw_models = raw_qn.get("models")
                    raw_fb = raw_qn.get("active_fallbacks")
                    quota_notices.append(
                        QuotaNoticeSnapshot(
                            harness=str(raw_qn["harness"]).strip(),
                            whole_harness=bool(raw_qn.get("whole_harness")),
                            models=(
                                tuple(str(m) for m in raw_models if m)
                                if isinstance(raw_models, list)
                                else ()
                            ),
                            reset_hint=(
                                str(raw_qn["reset_hint"]).strip()
                                if raw_qn.get("reset_hint")
                                else None
                            ),
                            active_fallbacks=(
                                tuple(str(f) for f in raw_fb if f)
                                if isinstance(raw_fb, list)
                                else ()
                            ),
                            reason=str(raw_qn.get("reason") or ""),
                        )
                    )
    raw_list: list[tuple[Any, bool]] = []
    if isinstance(raw_states, Mapping) and isinstance(raw_states.get("members"), list):
        raw_list.extend((entry, False) for entry in raw_states["members"])
    for extra_map in extra_state_maps:
        if isinstance(extra_map, Mapping):
            if isinstance(extra_map.get("auth_required_harnesses"), list):
                for raw_h in extra_map["auth_required_harnesses"]:
                    if isinstance(raw_h, str) and raw_h.strip():
                        auth_harnesses.add(raw_h.strip())
            if isinstance(extra_map.get("members"), list):
                raw_list.extend((entry, True) for entry in extra_map["members"])
    for raw, from_sidecar in raw_list:
        if not isinstance(raw, Mapping):
            continue
        wg = str(raw.get("workgroup") or "")
        ag = str(raw.get("agent") or "")
        role = str(raw.get("role") or "")
        if from_sidecar and (wg == "global" or role == "Coordinator" or (wg, ag) in seen):
            continue
        state = str(raw.get("state") or "ready")
        if (
            state == "auth_required"
            and isinstance(raw.get("harness"), str)
            and raw["harness"].strip()
        ):
            auth_harnesses.add(raw["harness"].strip())
        if not wg or not ag or not role:
            continue
        seen.add((wg, ag))
        stage, slot_item_id = slot_meta.get(ag, (None, None))
        exp_item_ids, units, monitoring_gpu = resolve_exp_leases(ag)
        step_name = str(raw["step"]) if raw.get("step") else None
        raw_ids = raw.get("item_ids")
        live_item_ids = (
            tuple(str(nid) for nid in raw_ids if nid is not None and str(nid))
            if isinstance(raw_ids, list)
            else ()
        )
        if wg == "experimenters" or units:
            member_item_ids = exp_item_ids or live_item_ids
        elif wg == "checkers":
            if state not in ("running", "queued") or step_name == "check_reference_adoption":
                member_item_ids = ()
            elif live_item_ids:
                member_item_ids = live_item_ids
            else:
                ck_match = checker_active_items.get(ag)
                member_item_ids = (ck_match[1],) if ck_match is not None else ()
        else:
            step_low = (step_name or stage or "").strip().lower()
            is_prenode_author_step = bool(step_low and step_low not in _POST_NODE_STEPS)
            filtered_live_ids = (
                tuple(
                    nid
                    for nid in live_item_ids
                    if nid not in settled_item_ids or nid == observing_cid
                )
                if is_prenode_author_step
                else live_item_ids
            )
            raw_fallback_cid = slot_item_id or checkpoint_agent_items.get(ag)
            fallback_cid = (
                None
                if (
                    is_prenode_author_step
                    and raw_fallback_cid in settled_item_ids
                    and raw_fallback_cid != observing_cid
                )
                else raw_fallback_cid
            )
            member_item_ids = (
                filtered_live_ids
                or exp_item_ids
                or ((fallback_cid,) if fallback_cid is not None else ())
            )
        is_resource_pool = wg == "experimenters" or bool(units)
        if state == "ready" and wg != "global" and role != "Coordinator" and step_name:
            state = "running"
        raw_turn_start = raw.get("turn_started_at_seconds")
        turn_started = (
            float(raw_turn_start)
            if (
                isinstance(raw_turn_start, int | float)
                and not isinstance(raw_turn_start, bool)
                and float(raw_turn_start) >= 0.0
            )
            else None
        )
        raw_specialty = raw.get("specialty")
        specialty = raw_specialty.strip() or None if isinstance(raw_specialty, str) else None
        members.append(
            AgentMemberSnapshot(
                workgroup=wg,
                agent=ag,
                role=role,
                state=state,
                step=step_name,
                turn_started_at_seconds=turn_started,
                model=str(raw["model"]) if raw.get("model") else None,
                effort=str(raw["effort"]) if raw.get("effort") else None,
                specialty=specialty,
                item_ids=member_item_ids,
                slot_stage=stage,
                leased_units=units if is_resource_pool else (),
                monitoring_gpu=monitoring_gpu if is_resource_pool else False,
                active_subagents=(
                    max(0, int(raw["active_subagents"]))
                    if isinstance(raw.get("active_subagents"), int)
                    else 0
                ),
                max_subagents=(
                    int(raw["max_subagents"]) if isinstance(raw.get("max_subagents"), int) else None
                ),
                compaction_events=(
                    max(0, int(raw["compaction_events"]))
                    if isinstance(raw.get("compaction_events"), int)
                    else 0
                ),
                rotation_recommended=bool(raw.get("rotation_recommended")),
            )
        )

    if saved_members:
        live_default = "sleeping" if members else None
        wg_uniform_models: dict[str, tuple[str | None, str | None]] = {}
        by_wg_models: dict[str, set[tuple[str | None, str | None]]] = {}
        for existing in members:
            if existing.model:
                by_wg_models.setdefault(existing.workgroup, set()).add(
                    (existing.model, existing.effort)
                )
        for wg_key, pairs in by_wg_models.items():
            if len(pairs) == 1:
                wg_uniform_models[wg_key] = next(iter(pairs))
        for (wg, ag), (role, fallback_state) in saved_members.items():
            if (wg, ag) in seen:
                continue
            stage, slot_item_id = slot_meta.get(ag, (None, None))
            exp_item_ids, units, monitoring_gpu = resolve_exp_leases(ag)
            fallback_cid = slot_item_id or checkpoint_agent_items.get(ag)
            saved_item_ids = exp_item_ids or ((fallback_cid,) if fallback_cid is not None else ())
            is_resource_pool = wg == "experimenters" or bool(units)
            inherited_model, inherited_effort = wg_uniform_models.get(wg, (None, None))
            live_member_state = (
                (
                    "waiting"
                    if (
                        bool(exp_item_ids)
                        or (
                            slot_item_id is not None
                            and stage in ("await_experiment", "blind_check")
                        )
                    )
                    else "sleeping"
                )
                if live_default is not None
                else fallback_state
            )
            members.append(
                AgentMemberSnapshot(
                    workgroup=wg,
                    agent=ag,
                    role=role,
                    state=live_member_state,
                    model=inherited_model,
                    effort=inherited_effort,
                    item_ids=saved_item_ids,
                    slot_stage=stage,
                    leased_units=units if is_resource_pool else (),
                    monitoring_gpu=monitoring_gpu if is_resource_pool else False,
                )
            )

    if not authored_workgroups:
        if isinstance(raw_checkpoint, Mapping):
            if "explorer_pool_slots" in raw_checkpoint:
                authored_workgroups.append("explorers")
            if raw_checkpoint.get("supervisor_name"):
                authored_workgroups.append("supervisors")
            if raw_checkpoint.get("maintainer_name"):
                authored_workgroups.append("maintainers")
        if not authored_workgroups:
            ctrl_set = set(control_pools)
            for candidate_wg in ("explorers", "supervisors", "maintainers"):
                if candidate_wg not in ctrl_set and any(
                    m.workgroup == candidate_wg for m in members
                ):
                    authored_workgroups.append(candidate_wg)

    for m in members:
        if (
            m.state not in ("running", "queued")
            and (m.slot_stage == "await_experiment" or m.step == "await_experiment")
            and (
                for_await_ids := [
                    cid
                    for cid in m.item_ids
                    if cid in exploring_without_eval_ids and cid not in queued_ids
                ]
            )
        ):
            queued_ids.extend(for_await_ids)

    if "checkers" in pool_queues:
        active_checker_tokens = {
            f"#{cid.lstrip('#')}"
            for m in members
            if (m.workgroup == "checkers" or m.role == "Checker") and m.state == "running"
            for cid in m.item_ids
            if cid
        }
        if active_checker_tokens:
            remaining_chk = [t for t in pool_queues["checkers"] if t not in active_checker_tokens]
            if remaining_chk:
                pool_queues["checkers"] = remaining_chk
            else:
                pool_queues.pop("checkers", None)

    if explorer_slots is not None and isinstance(explorer_slots[1], int):
        active_explorers = {
            m.agent for m in members if m.workgroup == "explorers" and m.state != "retired"
        }
        pending_slots = max(0, explorer_slots[1] - len(active_explorers))

    return AgentTeamSnapshot(
        members=tuple(members),
        pending_explorer_slots=pending_slots,
        explorer_slots=explorer_slots,
        queued_experiment_ids=tuple(queued_ids),
        pending_conclusion_ids=tuple(pending_conclusion_ids),
        experiment_authors=tuple(experiment_authors.items()),
        authored_workgroups=tuple(authored_workgroups),
        watchdog_review_count=watchdog_review_count,
        reports_by_agent=tuple(reports_by_agent.items()),
        control_pools=tuple(control_pools),
        pool_queues=tuple((wg, tuple(qs)) for wg, qs in pool_queues.items() if qs),
        active_links=tuple(active_links),
        auth_required_harnesses=tuple(sorted(auth_harnesses)),
        quota_notices=tuple(quota_notices),
    )


def partition_team_workgroups(
    members: Sequence[AgentMemberSnapshot],
    *,
    include_pending_explorers: bool,
) -> tuple[list[AgentMemberSnapshot], list[tuple[str, list[AgentMemberSnapshot]]]]:
    """Group `members` into `global` entry members and ordered non-global workgroup pools."""
    global_members = sorted(
        (m for m in members if m.workgroup == "global"),
        key=lambda m: member_number_key(m.agent),
    )
    grouped: dict[str, list[AgentMemberSnapshot]] = {}
    for member in members:
        if member.workgroup == "global":
            continue
        grouped.setdefault(member.workgroup, []).append(member)

    if not grouped and not include_pending_explorers and len({m.role for m in global_members}) > 1:
        entry_role = global_members[0].role
        kept_global = [m for m in global_members if m.role == entry_role]
        for member in global_members:
            if member.role != entry_role:
                role_low = member.role.lower()
                wg_key = "knowledge" if role_low == "knowledge" else f"{role_low}s"
                grouped.setdefault(wg_key, []).append(member)
        global_members = kept_global

    if include_pending_explorers and "explorers" not in grouped:
        grouped["explorers"] = []

    non_global_groups = [
        (wg, sorted(wg_members, key=lambda m: member_number_key(m.agent)))
        for wg, wg_members in grouped.items()
    ]
    return global_members, non_global_groups


def layout_pool_columns(
    non_global_groups: Sequence[tuple[str, list[AgentMemberSnapshot]]],
    *,
    control_pools: frozenset[str],
    active_links: Sequence[tuple[str, str]],
) -> tuple[
    list[tuple[str, list[AgentMemberSnapshot]]],
    list[tuple[str, list[AgentMemberSnapshot]]],
]:
    """Partition workgroups into Column 0 control sub-pools and `1..M` horizontal stage columns."""
    if not non_global_groups:
        return [], []

    default_ctrl = control_pools | (
        {"watchdogs", "checkers", "knowledge"} if len(non_global_groups) >= 3 else set()
    )
    aux_groups = [(wg, ms) for wg, ms in non_global_groups if wg in default_ctrl]
    stage_raw = [(wg, ms) for wg, ms in non_global_groups if wg not in default_ctrl]
    if not stage_raw:
        return [], list(non_global_groups)

    by_name = dict(stage_raw)
    ordered_names: list[str] = []
    if "explorers" in by_name:
        ordered_names.append("explorers")
    for src, dst in active_links:
        if src in by_name and src not in ordered_names:
            ordered_names.append(src)
        if dst in by_name and dst not in ordered_names:
            ordered_names.append(dst)
    for wg, _ in stage_raw:
        if wg != "experimenters" and wg not in ordered_names:
            ordered_names.append(wg)
    if "experimenters" in by_name and "experimenters" not in ordered_names:
        ordered_names.append("experimenters")

    return aux_groups, [(wg, by_name[wg]) for wg in ordered_names]


def count_working_members(
    members: Sequence[AgentMemberSnapshot],
    *,
    live: bool,
    completed: bool,
) -> int:
    """Count actively running or queued members in `members`."""
    if not live:
        return 0
    return sum(
        1
        for m in members
        if effective_member_state(m.state, live=live, completed=completed) in ("running", "queued")
        or (m.monitoring_gpu and bool(m.item_ids))
    )


def effective_member_state(raw_state: str, *, live: bool, completed: bool) -> str:
    """Resolve member state across live, paused (preserving quota/auth & retired slots), and completed runs."""
    return raw_state if live else resolve_inactive_member_state(raw_state, completed=completed)


def humanize_custom_step(step: str, item_tag: str) -> str:
    """Format an arbitrary custom workflow step identifier (`synthesize_code` -> `Synthesize code…`)."""
    words = step.strip().replace("-", "_").split("_")
    cleaned = " ".join(w for w in words if w).capitalize() or "Running"
    return f"{cleaned} {item_tag}…" if item_tag else f"{cleaned}…"


def infer_order_workgroup(
    order: Mapping[str, Any],
    saved_members: Mapping[tuple[str, str], tuple[str, str]],
) -> str | None:
    """Infer which workgroup owns a checkpointed `*_orders` entry without hardcoded role names."""
    for field_key in order:
        if field_key.startswith("assigned_"):
            role_stem = field_key.removeprefix("assigned_")
            if role_stem:
                return "knowledge" if role_stem == "knowledge" else f"{role_stem}s"
    non_global = [wg for wg, _ in saved_members if wg not in ("global", "supervisors", "watchdogs")]
    return non_global[0] if non_global else None


def member_number_key(name: str) -> tuple[int, int, str]:
    """Sort `explorer-9`, `explorer-9-2`, `explorer-10` by `(seat, generation, prefix)`."""
    prefix, seat, generation = parse_member_seat_and_generation(name)
    return (seat, generation, prefix)


def route_bus_wire(
    h_cells: dict[tuple[int, int], int],
    v_cells: dict[tuple[int, int], int],
    start: tuple[int, int],
    end: tuple[int, int],
    pivot_x: int,
) -> None:
    """Route a crossing-aware orthogonal connector across the Column 1 -> Column 2 bus."""
    x0, y0 = start
    x1, y1 = end
    if x1 < x0:
        return
    if y0 == y1:
        for x in range(x0, x1 + 1):
            h_cells[x, y0] = h_cells.get((x, y0), 0) | LINE_LEFT | LINE_RIGHT
        return
    px = max(x0, min(x1, pivot_x))
    h_cells[x0, y0] = h_cells.get((x0, y0), 0) | LINE_LEFT
    for x in range(x0, px):
        h_cells[x, y0] = h_cells.get((x, y0), 0) | LINE_RIGHT
        h_cells[x + 1, y0] = h_cells.get((x + 1, y0), 0) | LINE_LEFT
    step = 1 if y1 > y0 else -1
    out_bit = LINE_DOWN if step > 0 else LINE_UP
    in_bit = LINE_UP if step > 0 else LINE_DOWN
    for y in range(y0, y1, step):
        v_cells[px, y] = v_cells.get((px, y), 0) | out_bit
        v_cells[px, y + step] = v_cells.get((px, y + step), 0) | in_bit
    for x in range(px, x1):
        h_cells[x, y1] = h_cells.get((x, y1), 0) | LINE_RIGHT
        h_cells[x + 1, y1] = h_cells.get((x + 1, y1), 0) | LINE_LEFT
    h_cells[x1, y1] = h_cells.get((x1, y1), 0) | LINE_RIGHT


# -------------------------------------------------------------------------
# Single-owner node status, waiting-subphase, and provisional card projection
# -------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class NodeVisualState:
    """Single-owner visual projection for one `ExplorationItem` across DAG, tabs, and Overview."""

    status: DisplayStatus
    subphase: LiveItemSubphase | None
    glyph: str
    color: str
    label: str
    phase_label: str
    inactive_label: str | None
    blocker: str | None
    working: bool


@dataclass(frozen=True, slots=True)
class ProvisionalVisualState:
    """Single-owner visual projection for one pre-node `ProvisionalNode` across DAG and Proposal."""

    eff_state: str
    glyph: str
    color: str
    card_label: str
    detail_label: str
    working: bool


@dataclass(frozen=True, slots=True)
class NodeStatusProjection:
    """Immutable per-snapshot cache of `provisional_nodes` and per-`#ID` `NodeVisualState`s."""

    provisional_nodes: tuple[ProvisionalNode, ...] = ()
    by_id: tuple[tuple[str, NodeVisualState], ...] = ()
    live: bool = False
    completed: bool = False
    terminal_stopped: bool = False
    language: UiLanguage = "en"

    def status_map(self) -> dict[str, NodeVisualState]:
        """Return a `{exploration_id: NodeVisualState}` lookup map for batch callers."""
        return dict(self.by_id)

    def status_label_for_key(self, status: DisplayStatus) -> str:
        """Return localized phase text for a summary bucket (`Overview` status counts)."""
        phase = translate(STATUS_STYLES[status][0], self.language)
        if status in ACTIVE_STATUSES or status == "queued_for_experiment":
            if self.completed or self.terminal_stopped:
                return translate("{phase} ({state})", self.language).format(
                    phase=phase,
                    state=translate("Stopped", self.language),
                )
            if not self.live:
                return translate("{phase} ({state})", self.language).format(
                    phase=phase,
                    state=translate("Paused", self.language),
                )
        return phase

    def visual_for(
        self,
        item: ExplorationItem,
        *,
        team_snapshot: AgentTeamSnapshot | None = None,
        phase_timing_context: SessionPhaseTimingContext | None = None,
        session_progress: SessionProgress | None = None,
        baselines: Mapping[ComparisonKey, MeasuredBaseline] | None = None,
        items_by_id: Mapping[str, ExplorationItem] | None = None,
    ) -> NodeVisualState:
        """Return cached `NodeVisualState` for `item` in O(1), computing on the fly only if unindexed."""
        if item.exploration_id is not None:
            for eid, vis in self.by_id:
                if eid == item.exploration_id:
                    return vis
        return resolve_item_visual_state(
            item,
            team_snapshot=team_snapshot or AgentTeamSnapshot(),
            phase_timing_context=phase_timing_context or SessionPhaseTimingContext(),
            session_progress=session_progress or SessionProgress(),
            baselines=baselines or {},
            items_by_id=items_by_id or {},
            live=self.live,
            completed=self.completed,
            terminal_stopped=self.terminal_stopped,
            language=self.language,
        )


def has_current_round_evaluation(item: ExplorationItem) -> bool:
    """Return `True` when `item` holds settled current-round evaluation outputs awaiting conclusion."""
    return bool(item.experiment_result or item.measurements or item.measured_at_seconds is not None)


def item_matches_provisional_seat(
    item: ExplorationItem,
    *,
    workgroup: str,
    agent: str,
    prefix: str,
    seat: int,
) -> bool:
    """Return `True` when `item` was authored by `(workgroup, agent)` or its rotated seat number."""
    wg_hint, bare_author = split_member_reference(item.explorer_name)
    if not bare_author:
        return False
    item_wg = item.workgroup_name or wg_hint or ""
    if item_wg and workgroup and item_wg != workgroup:
        return False
    if bare_author == agent:
        return True
    if seat > 0:
        cand_prefix, cand_seat, _ = parse_member_seat_and_generation(bare_author)
        return cand_prefix.lower() == prefix and cand_seat == seat
    return False


def _resolve_item_blocker(
    item: ExplorationItem,
    *,
    session_progress: SessionProgress,
    live: bool,
    language: UiLanguage,
) -> str | None:
    """Return a localized explanation when `item` has unconfirmed cleanup or failed allocation."""
    if item.cleanup_pending:
        next_step = (
            "Verify cleanup and notify the Coordinator."
            if live and not item.branch_stop_reason
            else "Check that jobs stopped and resources were released."
        )
        return (
            f"{translate('Experiment cleanup is unconfirmed.', language)} "
            f"{translate(next_step, language)}"
        )
    if (
        item.status == "queued_for_experiment"
        and live
        and item.exploration_id in session_progress.blocked_experiments
    ):
        return translate(
            "Resource allocation failed. Ask the Coordinator to resubmit the task to retry.",
            language,
        )
    return None


def _resolve_display_status(
    item: ExplorationItem,
    *,
    blocker: str | None,
    team_snapshot: AgentTeamSnapshot,
    phase_timing_context: SessionPhaseTimingContext,
    live: bool,
    completed: bool,
) -> DisplayStatus:
    """Resolve `DisplayStatus` accounting for blockers, co-lease standby, and experiment queues."""
    if blocker:
        return "blocked"
    if (
        item.status == "experimenting"
        and (live or bool(phase_timing_context.active_leases_by_node))
        and is_co_lease_standby_node(item, phase_timing_context)
    ):
        return "queued_for_experiment"
    if (
        item.status == "exploring"
        and not completed
        and item.exploration_id
        and not item.branch_stop_reason
        and item.exploration_id in team_snapshot.queued_experiment_ids
    ):
        return "queued_for_experiment"
    return item.status


def _resolve_live_item_subphase(
    item: ExplorationItem,
    status: DisplayStatus,
    *,
    team_snapshot: AgentTeamSnapshot,
    phase_timing_context: SessionPhaseTimingContext,
    live: bool,
    completed: bool,
    terminal_stopped: bool,
) -> LiveItemSubphase | None:
    """Resolve explicit waiting/review/credential sub-phases across live and paused sessions."""
    if not item.exploration_id or item.branch_stop_reason or completed or terminal_stopped:
        return None
    eid = item.exploration_id

    if status == "pending_confirmation":
        checker_members = [
            m for m in team_snapshot.members if m.workgroup == "checkers" or m.role == "Checker"
        ]
        if live:
            has_live_review_turn = any(
                ph == "reviewing"
                for ph, _ in phase_timing_context.live_turn_starts_by_node.get(eid, ())
            )
            if has_live_review_turn or any(
                m.state == "running" and eid in m.item_ids for m in checker_members
            ):
                return "reviewing"
        if checker_members and not any(m.state == "running" for m in checker_members):
            bound_chk = [m for m in checker_members if eid in m.item_ids]
            alert_pool = (
                bound_chk
                if bound_chk
                else (
                    checker_members
                    if not any(
                        m.item_ids
                        for m in checker_members
                        if m.state in ("quota_exhausted", "auth_required")
                    )
                    else []
                )
            )
            if any(m.state == "quota_exhausted" for m in alert_pool):
                return "awaiting_quota"
            if any(m.state == "auth_required" for m in alert_pool):
                return "awaiting_auth"
        return "queued_for_review" if live else None

    bound_members = [m for m in team_snapshot.members if eid in m.item_ids]
    if status == "experimenting":
        lease = phase_timing_context.active_leases_by_node.get(eid)
        if lease is not None and lease.pid_running:
            return None
        exp_members = [
            m for m in bound_members if m.workgroup == "experimenters" or m.role == "Experimenter"
        ]
        if exp_members and not any(m.state == "running" for m in exp_members):
            if any(m.state == "quota_exhausted" for m in exp_members):
                return "awaiting_quota"
            if any(m.state == "auth_required" for m in exp_members):
                return "awaiting_auth"
        return None

    if status not in ("exploring", "approved"):
        return None

    if live:
        if any(
            (m.workgroup == "checkers" or m.role == "Checker") and m.state == "running"
            for m in bound_members
        ):
            return "reviewing"
        if any(m.slot_stage == "blind_check" or m.step == "blind_check" for m in bound_members):
            return "queued_for_review"
    authoring_members = [
        m
        for m in bound_members
        if m.workgroup not in ("experimenters", "checkers")
        and m.role not in ("Experimenter", "Checker")
    ]
    if not authoring_members and not item.reused_from and item.explorer_name:
        wg_hint, bare_author = split_member_reference(item.explorer_name)
        expected_wg = item.workgroup_name or wg_hint or ""
        authoring_members = [
            m
            for m in team_snapshot.members
            if m.agent == bare_author
            and (not expected_wg or m.workgroup == expected_wg)
            and not m.item_ids
            and m.state not in TERMINAL_PANE_STATES
        ]
    if live and any(
        m.state == "running" and (m.step or "") not in _PASSIVE_MEMBER_STEPS
        for m in authoring_members
    ):
        return None
    if any(m.state == "quota_exhausted" for m in authoring_members):
        return "awaiting_quota"
    if any(m.state == "auth_required" for m in authoring_members):
        return "awaiting_auth"
    if has_current_round_evaluation(item) or eid in team_snapshot.pending_conclusion_ids:
        return "awaiting_conclusion"
    if not live:
        return None
    if any(m.state in ("waiting", "sleeping", "queued") for m in authoring_members):
        return "awaiting_slot"
    return None


def resolve_item_visual_state(
    item: ExplorationItem,
    *,
    team_snapshot: AgentTeamSnapshot,
    phase_timing_context: SessionPhaseTimingContext,
    session_progress: SessionProgress,
    baselines: Mapping[ComparisonKey, MeasuredBaseline],
    items_by_id: Mapping[str, ExplorationItem],
    live: bool,
    completed: bool,
    terminal_stopped: bool,
    language: UiLanguage,
) -> NodeVisualState:
    """Resolve `(status, subphase, glyph, color, label, phase_label, working)` for `item`."""
    blocker = _resolve_item_blocker(
        item,
        session_progress=session_progress,
        live=live,
        language=language,
    )
    status = _resolve_display_status(
        item,
        blocker=blocker,
        team_snapshot=team_snapshot,
        phase_timing_context=phase_timing_context,
        live=live,
        completed=completed,
    )
    subphase = _resolve_live_item_subphase(
        item,
        status,
        team_snapshot=team_snapshot,
        phase_timing_context=phase_timing_context,
        live=live,
        completed=completed,
        terminal_stopped=terminal_stopped,
    )
    inactive_label: str | None = None
    if status in ACTIVE_STATUSES or status == "queued_for_experiment":
        if item.branch_stop_reason or completed or terminal_stopped:
            inactive_label = translate("Stopped", language)
        elif not live:
            inactive_label = translate("Paused", language)

    if subphase == "reviewing":
        color = COLOR_SKY
        glyph = STATUS_GLYPHS.get("experimenting", "●")
    elif subphase in ("queued_for_review", "awaiting_conclusion"):
        color = COLOR_SKY
        glyph = "◌"
    elif subphase in ("awaiting_quota", "awaiting_auth"):
        color = COLOR_AMBER
        glyph = "!"
    elif subphase == "awaiting_slot":
        color = COLOR_AMBER
        glyph = STATUS_GLYPHS.get("queued_for_experiment", "◷")
    else:
        color = resolve_node_display_color(
            item,
            status,
            baselines=baselines,
            items_by_id=items_by_id,
        )
        glyph = STATUS_GLYPHS.get(status, "◦")

    phase_label = (
        translate(_SUBPHASE_LABEL_KEYS[subphase], language)
        if subphase is not None
        else translate(STATUS_STYLES[status][0], language)
    )
    if inactive_label and subphase not in ("awaiting_quota", "awaiting_auth"):
        label = translate("{phase} ({state})", language).format(
            phase=phase_label,
            state=inactive_label,
        )
    else:
        label = phase_label

    working = (
        live
        and not item.branch_stop_reason
        and (
            subphase == "reviewing"
            or (status in ("exploring", "approved", "experimenting") and subphase is None)
        )
    )
    return NodeVisualState(
        status=status,
        subphase=subphase,
        glyph=glyph,
        color=color,
        label=label,
        phase_label=phase_label,
        inactive_label=inactive_label,
        blocker=blocker,
        working=working,
    )


def resolve_provisional_visual(
    node: ProvisionalNode,
    *,
    live: bool,
    completed: bool,
    language: UiLanguage,
    mini: bool = False,
    compact_card: bool = False,
) -> ProvisionalVisualState:
    """Resolve `(eff_state, glyph, color, card_label, detail_label, working)` for `node`."""
    eff_state = effective_member_state(node.state, live=live, completed=completed)
    working = live and eff_state == "running"
    card_phase = provisional_step_label(
        node.step,
        language,
        mini=mini or compact_card,
    )
    full_phase = provisional_step_label(node.step, language, mini=False)
    if working:
        return ProvisionalVisualState(
            eff_state=eff_state,
            glyph="∷",
            color=COLOR_BLUE,
            card_label=card_phase,
            detail_label=full_phase,
            working=True,
        )
    if live and eff_state == "queued":
        wait_lbl = translate("Awaiting slot", language)
        return ProvisionalVisualState(
            eff_state=eff_state,
            glyph="◷",
            color=COLOR_AMBER,
            card_label=wait_lbl,
            detail_label=f"{full_phase}  {wait_lbl}",
            working=False,
        )
    if eff_state == "quota_exhausted":
        wait_lbl = translate("Awaiting quota", language)
        return ProvisionalVisualState(
            eff_state=eff_state,
            glyph="!",
            color=COLOR_AMBER,
            card_label=wait_lbl,
            detail_label=f"{full_phase}  {wait_lbl}",
            working=False,
        )
    if eff_state == "auth_required":
        wait_lbl = translate("Sign in required", language)
        return ProvisionalVisualState(
            eff_state=eff_state,
            glyph="!",
            color=COLOR_AMBER,
            card_label=wait_lbl,
            detail_label=f"{full_phase}  {wait_lbl}",
            working=False,
        )
    paused_lbl = translate("Paused", language)
    return ProvisionalVisualState(
        eff_state=eff_state,
        glyph="‖",
        color=COLOR_SLATE,
        card_label=translate("{phase} ({state})", language).format(
            phase=card_phase,
            state=paused_lbl,
        ),
        detail_label=translate("{phase} ({state})", language).format(
            phase=full_phase,
            state=paused_lbl,
        ),
        working=False,
    )


def _default_prenode_step(workgroup: str, *, has_items: bool) -> str:
    """Return the workflow-appropriate fallback pre-node step name for `workgroup`."""
    if workgroup == "supervisors":
        return "bootstrap_baseline" if not has_items else "diagnose_inner"
    if workgroup == "maintainers":
        return "scope_and_design"
    return "prepare_baseline" if not has_items else "select_direction"


def project_provisional_nodes(
    team_snapshot: AgentTeamSnapshot,
    items: Sequence[ExplorationItem],
    *,
    phase_timing_context: SessionPhaseTimingContext | None = None,
    live: bool,
    completed: bool,
) -> tuple[ProvisionalNode, ...]:
    """Project in-flight pre-node authoring seats from `team_snapshot` without touching SQLite."""
    if completed:
        return ()
    authored_order = {wg: idx for idx, wg in enumerate(team_snapshot.authored_workgroups)}
    if not authored_order:
        return ()

    settled_ids: set[str] = set()
    unsettled_agents: set[tuple[str, str]] = set()
    unsettled_seats: set[tuple[str, str, int]] = set()
    for item in items:
        eid = item.exploration_id
        if eid is None:
            continue
        if item.branch_stop_reason or item.status in _SETTLED_ITEM_STATUSES:
            settled_ids.add(eid)
            continue
        if item.reused_from:
            continue
        wg_hint, bare_author = split_member_reference(item.explorer_name)
        item_wg = item.workgroup_name or wg_hint or ""
        if bare_author:
            unsettled_agents.add((item_wg, bare_author))
            unsettled_agents.add(("", bare_author))
            prefix, seat_num, _ = parse_member_seat_and_generation(bare_author)
            if seat_num > 0:
                unsettled_seats.add((item_wg, prefix.lower(), seat_num))
                unsettled_seats.add(("", prefix.lower(), seat_num))

    has_items = bool(items)
    candidates: list[tuple[tuple[int, tuple[int, int, str]], ProvisionalNode]] = []
    for member in team_snapshot.members:
        wg_rank = authored_order.get(member.workgroup)
        if wg_rank is None:
            continue
        if any(cid not in settled_ids for cid in member.item_ids):
            continue
        if (member.workgroup, member.agent) in unsettled_agents or (
            "",
            member.agent,
        ) in unsettled_agents:
            continue
        m_prefix, m_seat, _ = parse_member_seat_and_generation(member.agent)
        if m_seat > 0 and (
            (member.workgroup, m_prefix.lower(), m_seat) in unsettled_seats
            or ("", m_prefix.lower(), m_seat) in unsettled_seats
        ):
            continue

        raw_step = (member.step or member.slot_stage or "").strip()
        step_low = raw_step.lower()
        if step_low in _POST_NODE_STEPS:
            continue

        if live:
            eff_state = effective_member_state(member.state, live=True, completed=False)
            if eff_state in ("running", "queued", "auth_required", "quota_exhausted"):
                resolved_step = raw_step or _default_prenode_step(
                    member.workgroup, has_items=has_items
                )
            else:
                continue
        else:
            if (
                member.state in ("sleeping", "waiting", "ready")
                or member.state in TERMINAL_PANE_STATES
            ):
                continue
            if member.state in ("auth_required", "quota_exhausted", "running", "queued"):
                resolved_step = raw_step or _default_prenode_step(
                    member.workgroup, has_items=has_items
                )
            elif member.state == "paused" and raw_step:
                has_inflight_cycle = (
                    member.turn_started_at_seconds is not None
                    or member.workgroup in ("supervisors", "maintainers")
                    or (
                        phase_timing_context is not None
                        and resolve_provisional_elapsed_seconds(
                            member.turn_started_at_seconds,
                            workgroup=member.workgroup,
                            agent=member.agent,
                            step=raw_step,
                            show_live_progress=False,
                            live_active_seconds=phase_timing_context.saved_elapsed,
                            context=phase_timing_context,
                        )[1]
                    )
                )
                if not has_inflight_cycle:
                    continue
                resolved_step = raw_step
            else:
                continue

        candidates.append(
            (
                (wg_rank, member_number_key(member.agent)),
                ProvisionalNode(
                    workgroup=member.workgroup,
                    agent=member.agent,
                    role=member.role,
                    step=resolved_step,
                    state=member.state,
                    turn_started_at_seconds=member.turn_started_at_seconds,
                    model=member.model,
                    effort=member.effort,
                    specialty=member.specialty,
                    active_subagents=member.active_subagents,
                    max_subagents=member.max_subagents,
                ),
            )
        )
    candidates.sort(key=lambda pair: pair[0])
    return tuple(node for _, node in candidates)


def build_node_status_projection(
    items: Sequence[ExplorationItem],
    *,
    team_snapshot: AgentTeamSnapshot,
    phase_timing_context: SessionPhaseTimingContext,
    session_progress: SessionProgress,
    baselines: Mapping[ComparisonKey, MeasuredBaseline],
    live: bool,
    completed: bool,
    terminal_stopped: bool,
    language: UiLanguage,
) -> NodeStatusProjection:
    """Compute immutable `NodeStatusProjection` (`provisional_nodes` + per-`#ID` visuals) once per snapshot."""
    items_by_id = {it.exploration_id: it for it in items if it.exploration_id is not None}
    provisional = project_provisional_nodes(
        team_snapshot,
        items,
        phase_timing_context=phase_timing_context,
        live=live,
        completed=completed,
    )
    visuals: list[tuple[str, NodeVisualState]] = []
    for item in items:
        if item.exploration_id is None:
            continue
        vis = resolve_item_visual_state(
            item,
            team_snapshot=team_snapshot,
            phase_timing_context=phase_timing_context,
            session_progress=session_progress,
            baselines=baselines,
            items_by_id=items_by_id,
            live=live,
            completed=completed,
            terminal_stopped=terminal_stopped,
            language=language,
        )
        visuals.append((item.exploration_id, vis))
    return NodeStatusProjection(
        provisional_nodes=provisional,
        by_id=tuple(visuals),
        live=live,
        completed=completed,
        terminal_stopped=terminal_stopped,
        language=language,
    )


def build_active_nodes_timing_signature(
    items: Sequence[ExplorationItem],
    node_projection: NodeStatusProjection,
    *,
    phase_timing_context: SessionPhaseTimingContext,
    show_live_progress: bool,
    live_active_seconds: float | None,
    now_epoch: float,
    include_minutes: bool,
) -> tuple[tuple[object, ...], ...]:
    """Build deduplicated UI render signatures across unsettled `ExplorationItem`s and `provisional_nodes`."""
    vis_map = node_projection.status_map()
    entries: list[tuple[object, ...]] = []
    for item in items:
        eid = item.exploration_id
        if eid is None or item.status in _SETTLED_ITEM_STATUSES:
            continue
        vis = vis_map.get(eid) or node_projection.visual_for(
            item,
            phase_timing_context=phase_timing_context,
        )
        timings = resolve_node_phase_timings(
            item,
            status=vis.status,
            subphase=vis.subphase,
            inactive=bool(vis.inactive_label),
            show_live_progress=show_live_progress,
            live_active_seconds=live_active_seconds,
            now_epoch=now_epoch,
            context=phase_timing_context,
        )
        if include_minutes:
            entries.append((eid, vis.status, vis.subphase, timings.display_signature()))
        else:
            entries.append(
                (
                    eid,
                    vis.status,
                    vis.subphase,
                    timings.active_phase,
                    timings.co_lease_standby,
                    (
                        minute_display_bucket(timings.estimated_experiment_seconds)
                        if timings.estimated_experiment_seconds is not None
                        else None
                    ),
                )
            )
    for pnode in node_projection.provisional_nodes:
        if include_minutes:
            el_s, has_el = resolve_provisional_elapsed_seconds(
                pnode.turn_started_at_seconds,
                workgroup=pnode.workgroup,
                agent=pnode.agent,
                step=pnode.step,
                show_live_progress=show_live_progress,
                live_active_seconds=live_active_seconds,
                context=phase_timing_context,
            )
            entries.append(
                (
                    "provisional",
                    pnode.workgroup,
                    pnode.agent,
                    pnode.step,
                    pnode.state,
                    provisional_timing_signature(el_s, has_elapsed=has_el),
                )
            )
        else:
            entries.append(
                (
                    "provisional",
                    pnode.workgroup,
                    pnode.agent,
                    pnode.role,
                    pnode.step,
                    pnode.state,
                    pnode.model,
                    pnode.effort,
                    pnode.active_subagents,
                    pnode.max_subagents,
                    pnode.turn_started_at_seconds is not None,
                )
            )
    return tuple(entries)
