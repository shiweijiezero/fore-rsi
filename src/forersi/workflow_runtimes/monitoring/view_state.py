# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single-writer `runtime/view_state.json` snapshot and canonical EN/ZH display projection.

Owns the single canonical mapping from workflow/member states, wait targets, workgroups, inner
sidecars, and incremental `抽检中` (`spot_checking`) overlays into immutable view snapshots shared
by the runtime writer, Textual TUI, and Python-to-Rust `ForeRsiSidebarModel` publisher.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from loguru import logger

from forersi.agent_runtimes.usage.saved_transcript import workgroup_order
from forersi.agent_runtimes.usage.store import parse_member_seat_and_generation
from forersi.config import WorkflowConfig
from forersi.utils.paths import read_json_object, write_private_text
from forersi.workflow_runtimes.monitoring.budget_pacing import is_owned_by_outer_session

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow

__all__ = [
    "VIEW_STATE_FILENAME",
    "VIEW_STATE_SCHEMA_VERSION",
    "SidebarTone",
    "ViewGroupSnapshot",
    "ViewInnerSessionSnapshot",
    "ViewMemberSnapshot",
    "ViewNodeOverlay",
    "ViewStateSnapshot",
    "build_view_state_from_disk",
    "canonical_member_display",
    "canonical_wait_target_tiers",
    "canonical_workflow_status_display",
    "canonical_workgroup_label",
    "consolidate_member_entries",
    "is_spot_check_member_entry",
    "member_sort_key",
    "publish_workflow_view_state",
    "read_view_state_snapshot",
    "reconcile_member_display_state",
]

VIEW_STATE_FILENAME = "view_state.json"
VIEW_STATE_SCHEMA_VERSION = 1

type SidebarTone = Literal[
    "green",
    "blue",
    "teal",
    "mauve",
    "yellow",
    "peach",
    "red",
    "paused",
    "retired",
    "alert",
    "ready",
    "subtext",
]

_SIDEBAR_TONE_MAP: dict[str, SidebarTone] = {
    "green": "green",
    "blue": "blue",
    "teal": "teal",
    "mauve": "mauve",
    "yellow": "yellow",
    "peach": "peach",
    "red": "red",
    "paused": "paused",
    "retired": "retired",
    "alert": "alert",
    "ready": "ready",
    "subtext": "subtext",
}
_ACTIVE_MEMBER_STATES = frozenset(
    {"queued", "running", "waiting", "sleeping", "pausing", "spot_checking"}
)
_COMPLETED_WORKFLOW_STATES = frozenset({"completed", "stopped_condition"})
_PAUSED_WORKFLOW_STATES = frozenset(
    {
        "paused",
        "paused_quota",
        "paused_quota_ready",
        "paused_auth",
        "paused_fault",
        "paused_spend",
        "stopped",
        "stopped_budget",
        "stopped_deadline",
        "interrupted",
        "failed",
    }
)

_WORKGROUP_ZH: dict[str, str] = {
    "global": "全局",
    "watchdogs": "巡检池",
    "auditors": "稽核池",
    "supervisors": "监督池",
    "maintainers": "维护池",
    "explorers": "探索池",
    "knowledge": "知识池",
    "knowledges": "知识池",
    "verifiers": "核验池",
    "designers": "设计池",
    "checkers": "审查池",
    "experimenters": "实验池",
}

_ROLE_SORT_RANK: dict[str, int] = {
    "coordinator": 0,
    "supervisor": 1,
    "maintainer": 1,
    "watchdog": 1,
    "auditor": 1,
    "explorer": 2,
    "knowledge": 2,
    "verifier": 2,
    "designer": 2,
    "checker": 3,
    "experimenter": 4,
}

# (en_full, en_compact, zh_uniform_3char, icon, tone, muted_name)
_MEMBER_STATE_SPECS: dict[str, tuple[str, str, str, str, SidebarTone, bool]] = {
    "ready": ("ready", "ready", "已就绪", "○", "blue", False),
    "queued": ("queued", "queued", "排队中", "○", "yellow", False),
    "running": ("running", "running", "运行中", "●", "green", False),
    "spot_checking": ("spot-check", "spot", "抽检中", "●", "teal", False),
    "auth_required": ("sign in required", "sign in", "需登录", "!", "yellow", False),
    "quota_exhausted": ("quota exhausted", "quota out", "待配额", "!", "peach", False),
    "waiting": ("waiting", "waiting", "等待中", "○", "teal", False),
    "sleeping": ("sleeping", "sleeping", "休眠中", "○", "mauve", False),
    "pausing": ("pausing", "pausing", "暂停中", "○", "yellow", False),
    "paused": ("paused", "paused", "已暂停", "‖", "paused", True),
    "retired": ("retired", "retired", "已退役", "○", "retired", False),
    "completed": ("completed", "completed", "已完成", "✓", "green", False),
    "failed": ("failed", "failed", "已失败", "!", "red", False),
}

# (glyph, en_label, zh_label, tone, tinted)
_WORKFLOW_STATUS_SPECS: dict[str, tuple[str, str, str, SidebarTone, bool]] = {
    "running": ("•", "Running", "运行中", "green", False),
    "pausing": ("‖", "Pausing…", "暂停中…", "yellow", False),
    "stopping": ("■", "Stopping…", "终止中…", "red", False),
    "paused": ("‖", "Paused", "已暂停", "yellow", False),
    "paused_quota": ("!", "Quota out", "额度用尽", "alert", True),
    "paused_quota_ready": ("•", "Quota ready", "额度已恢复", "ready", True),
    "paused_auth": ("!", "Sign in", "需要登录", "alert", True),
    "paused_fault": ("!", "Fault pause", "异常暂停", "red", True),
    "paused_spend": ("‖", "Spend pause", "暂停点已到", "blue", False),
    "stopped_deadline": ("■", "Time up", "时限已到", "alert", True),
    "stopped_budget": ("■", "Budget up", "预算用尽", "alert", True),
    "stopped_condition": ("■", "Goal met", "达标停止", "green", False),
    "stopped": ("■", "Stopped", "已停止", "red", False),
    "completed": ("✓", "Completed", "已完成", "green", False),
    "failed": ("✕", "Failed", "运行失败", "red", False),
    "interrupted": ("!", "Interrupted", "已中断", "yellow", False),
}


@dataclass(frozen=True, slots=True)
class ViewMemberSnapshot:
    """One consolidated logical seat row in `runtime/view_state.json`."""

    workgroup: str
    seat_name: str
    agent: str
    role: str
    state: str
    icon: str
    tone: SidebarTone
    muted_name: bool
    status_en: str
    status_compact_en: str
    status_zh: str
    wait_target: str = ""
    prior_agents: tuple[str, ...] = ()
    item_ids: tuple[str, ...] = ()
    spot_checking_node_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ViewGroupSnapshot:
    """One ordered workgroup section with consolidated member rows."""

    key: str
    order: int
    label_en: str
    label_zh: str
    members: tuple[ViewMemberSnapshot, ...] = ()


@dataclass(frozen=True, slots=True)
class ViewInnerSessionSnapshot:
    """One attached sidecar or nested inner-session subtree."""

    name: str
    node_badge: str
    live: bool
    completed: bool
    default_open: bool
    workflow_state: str
    groups: tuple[ViewGroupSnapshot, ...] = ()


@dataclass(frozen=True, slots=True)
class ViewNodeOverlay:
    """Non-destructive incremental per-node overlay (never mutates SQLite primary status)."""

    node_id: str
    spot_checking: bool = False
    checker_agent: str = ""
    badge_en: str = ""
    badge_zh: str = ""


@dataclass(frozen=True, slots=True)
class ViewStateSnapshot:
    """Single-writer read-only presentation snapshot persisted to `runtime/view_state.json`."""

    schema_version: int
    session_dir: str
    workflow_state: str
    status_glyph: str
    status_label_en: str
    status_label_zh: str
    status_tone: SidebarTone
    status_tinted: bool
    has_active_agents: bool
    has_agent_panes: bool
    groups: tuple[ViewGroupSnapshot, ...] = ()
    inner_sessions: tuple[ViewInnerSessionSnapshot, ...] = ()
    node_overlays: tuple[ViewNodeOverlay, ...] = ()

    def spot_checking_nodes(self) -> dict[str, ViewNodeOverlay]:
        """Return `{node_id: ViewNodeOverlay}` for nodes currently being spot-checked."""
        return {ov.node_id: ov for ov in self.node_overlays if ov.spot_checking and ov.node_id}

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def canonical_workgroup_label(workgroup: str) -> tuple[str, str]:
    """Return `(en, zh)` canonical sidebar heading for `workgroup`."""
    key = workgroup.strip()
    return (key, _WORKGROUP_ZH.get(key, key))


def canonical_workflow_status_display(
    workflow_status: str,
) -> tuple[str, str, str, SidebarTone, bool]:
    """Return `(glyph, en_label, zh_label, tone, tinted)` for a workflow lifecycle token."""
    clean = workflow_status.strip()
    if clean in _WORKFLOW_STATUS_SPECS:
        return _WORKFLOW_STATUS_SPECS[clean]
    return ("·", clean, clean, "subtext", False)


def canonical_member_display(
    state: str,
) -> tuple[str, str, str, str, SidebarTone, bool]:
    """Return `(en_full, en_compact, zh_3char, icon, tone, muted_name)` for `state`."""
    clean = state.strip()
    if clean in _MEMBER_STATE_SPECS:
        return _MEMBER_STATE_SPECS[clean]
    return (clean, clean, clean, "○", "subtext", False)


def canonical_wait_target_tiers(wait_target: str) -> tuple[list[str], list[str]] | None:
    """Return `(en_tiers, zh_tiers)` widest-to-tightest for explicit wait targets, or `None`."""
    target = wait_target.strip()
    if not target:
        return None
    for prefix, en_fmt, zh_fmt in (
        (
            "eval:",
            ("await {i} eval", "{i} eval", "{i}ev"),
            ("等 {i} 评测", "等{i}评测", "等{i}测"),
        ),
        (
            "review:",
            ("await {i} review", "{i} rev", "{i}rv"),
            ("等 {i} 审查", "等{i}审查", "等{i}审"),
        ),
        (
            "closeout:",
            ("await {i} close", "{i} close", "{i}cl"),
            ("等 {i} 结项", "等{i}结项", "等{i}结"),
        ),
        (
            "spot_check:",
            ("spot {i}", "spot{i}"),
            ("抽检 {i}", "抽检{i}"),
        ),
    ):
        if target.startswith(prefix):
            item = target.removeprefix(prefix).strip()
            if item:
                return ([f.format(i=item) for f in en_fmt], [f.format(i=item) for f in zh_fmt])
    static_map: dict[str, tuple[list[str], list[str]]] = {
        "eval": (["await eval", "eval"], ["等评测"]),
        "review": (["await review", "review"], ["等审查"]),
        "closeout": (["await closeout", "closeout"], ["等结项"]),
        "inner": (["watch inner", "inner"], ["盯内层"]),
        "curation": (["await curation", "curate"], ["等知识整理", "等整理"]),
        "slot": (["await slot", "slot"], ["等槽位"]),
        "spot_check": (["spot-check", "spot"], ["抽检中"]),
    }
    return static_map.get(target)


def member_sort_key(member_name: str) -> tuple[int, int, int, str]:
    """Return canonical deterministic sort key matching ForeRSI sidebar ordering."""
    prefix, seat, generation = parse_member_seat_and_generation(member_name)
    rank = _ROLE_SORT_RANK.get(prefix.lower(), 5)
    return (rank, seat, generation, member_name)


def is_spot_check_member_entry(entry: Mapping[str, Any]) -> bool:
    """Return `True` when a member entry represents a live non-blocking Checker spot-check."""
    role = str(entry.get("role") or "").strip()
    wg = str(entry.get("workgroup") or "").strip()
    if role != "Checker" and wg != "checkers":
        return False
    if str(entry.get("state") or "").strip() != "running":
        return False
    step = str(entry.get("step") or "").strip().lower()
    return "spot_check" in step or "spot-check" in step


def reconcile_member_display_state(
    raw_state: str,
    *,
    workgroup: str,
    workflow_state: str,
    has_live_pane: bool = False,
    spot_checking: bool = False,
) -> str:
    """Reconcile a member's published state against its owning session lifecycle state."""
    state = raw_state.strip() or "ready"
    is_global = workgroup == "global"
    is_completed = workflow_state in _COMPLETED_WORKFLOW_STATES
    is_paused = workflow_state in _PAUSED_WORKFLOW_STATES
    if not is_global and is_completed and state not in ("failed", "completed"):
        return "retired"
    if not is_global and is_paused and state in (_ACTIVE_MEMBER_STATES | {"ready"}):
        return "paused"
    if is_global and (is_paused or is_completed):
        if has_live_pane:
            return "ready"
        if state == "failed":
            return "failed"
        if is_completed or state == "retired":
            return "retired"
        if state in ("quota_exhausted", "auth_required"):
            return state
        return "paused"
    if spot_checking and state == "running":
        return "spot_checking"
    return state


def _seat_priority(state: str, generation: int, *, has_live_pane: bool) -> tuple[int, int, int]:
    if state in ("running", "queued", "spot_checking"):
        rank = 5
    elif state in ("waiting", "sleeping", "ready"):
        rank = 4
    elif state in ("quota_exhausted", "auth_required", "failed"):
        rank = 3
    elif state in ("paused", "pausing"):
        rank = 2
    elif state == "retired":
        rank = 1
    else:
        rank = 0
    return (rank, generation, int(has_live_pane))


def consolidate_member_entries(
    raw_members: Sequence[Mapping[str, Any]],
    *,
    workflow_state: str,
    wait_targets_by_member: Mapping[tuple[str, str], str] | None = None,
    live_pane_members: set[tuple[str, str]] | None = None,
) -> tuple[ViewGroupSnapshot, ...]:
    """Fold multi-generation shift members into canonical logical seats grouped and ordered."""
    waits = wait_targets_by_member or {}
    live_set = live_pane_members or set()
    by_group: dict[str, list[Mapping[str, Any]]] = {}
    for entry in raw_members:
        wg = str(entry.get("workgroup") or "").strip()
        ag = str(entry.get("agent") or "").strip()
        if wg and ag:
            by_group.setdefault(wg, []).append(entry)

    groups_out: list[ViewGroupSnapshot] = []
    ordered_wgs = sorted(by_group.keys(), key=lambda w: (int(workgroup_order(w)), w))
    for wg in ordered_wgs:
        entries = by_group[wg]
        buckets: dict[tuple[str, int] | str, list[tuple[Mapping[str, Any], str, int]]] = {}
        for entry in entries:
            ag = str(entry.get("agent") or "").strip()
            prefix, seat_num, gen = parse_member_seat_and_generation(ag)
            if seat_num > 0 and prefix:
                seat_label = f"{prefix}-{seat_num}"
                key: tuple[str, int] | str = (prefix.lower(), seat_num)
            else:
                seat_label = ag
                key = ag.lower()
            buckets.setdefault(key, []).append((entry, seat_label, gen))

        consolidated: list[ViewMemberSnapshot] = []
        for candidates in buckets.values():
            best_entry: Mapping[str, Any] | None = None
            best_seat = ""
            best_prio = (-1, -1, -1)
            best_state = "ready"
            all_agents: list[str] = []
            for entry, seat_label, gen in candidates:
                ag = str(entry.get("agent") or "").strip()
                if ag and ag not in all_agents:
                    all_agents.append(ag)
                spot = is_spot_check_member_entry(entry)
                has_live = (wg, ag) in live_set
                eff_state = reconcile_member_display_state(
                    str(entry.get("state") or "ready"),
                    workgroup=wg,
                    workflow_state=workflow_state,
                    has_live_pane=has_live,
                    spot_checking=spot,
                )
                prio = _seat_priority(eff_state, gen, has_live_pane=has_live)
                if prio > best_prio:
                    best_prio = prio
                    best_entry = entry
                    best_seat = seat_label
                    best_state = eff_state
            if best_entry is None:
                continue
            incumbent = str(best_entry.get("agent") or "").strip()
            priors = tuple(a for a in all_agents if a != incumbent)
            raw_ids = best_entry.get("item_ids")
            item_ids = (
                tuple(str(x).strip().lstrip("#") for x in raw_ids if str(x or "").strip())
                if isinstance(raw_ids, list)
                else ()
            )
            spot_ids = item_ids if best_state == "spot_checking" else ()
            wt = waits.get((wg, incumbent)) or waits.get((wg, best_seat)) or ""
            if best_state == "spot_checking" and not wt and spot_ids:
                wt = f"spot_check:#{spot_ids[0]}"
            en_full, en_compact, zh_3, icon, tone, muted_name = canonical_member_display(best_state)
            consolidated.append(
                ViewMemberSnapshot(
                    workgroup=wg,
                    seat_name=best_seat,
                    agent=incumbent,
                    role=str(best_entry.get("role") or "").strip(),
                    state=best_state,
                    icon=icon,
                    tone=tone,
                    muted_name=muted_name,
                    status_en=en_full,
                    status_compact_en=en_compact,
                    status_zh=zh_3,
                    wait_target=wt,
                    prior_agents=priors,
                    item_ids=item_ids,
                    spot_checking_node_ids=spot_ids,
                )
            )
        consolidated.sort(key=lambda m: member_sort_key(m.seat_name))
        label_en, label_zh = canonical_workgroup_label(wg)
        groups_out.append(
            ViewGroupSnapshot(
                key=wg,
                order=int(workgroup_order(wg)),
                label_en=label_en,
                label_zh=label_zh,
                members=tuple(consolidated),
            )
        )
    return tuple(groups_out)


def _extract_spot_check_overlays(
    groups: Sequence[ViewGroupSnapshot],
    inner_sessions: Sequence[ViewInnerSessionSnapshot],
) -> tuple[ViewNodeOverlay, ...]:
    overlays: dict[str, ViewNodeOverlay] = {}
    all_groups = list(groups)
    for inner in inner_sessions:
        all_groups.extend(inner.groups)
    for group in all_groups:
        for member in group.members:
            for nid in member.spot_checking_node_ids:
                if nid and nid not in overlays:
                    overlays[nid] = ViewNodeOverlay(
                        node_id=nid,
                        spot_checking=True,
                        checker_agent=member.seat_name,
                        badge_en="Spot-checking",
                        badge_zh="抽检中",
                    )
    return tuple(overlays.values())


def _compute_has_active_agents(
    workflow_state: str,
    groups: Sequence[ViewGroupSnapshot],
) -> bool:
    if workflow_state in ("running", "pausing", "stopping"):
        return True
    if workflow_state in _PAUSED_WORKFLOW_STATES or workflow_state in _COMPLETED_WORKFLOW_STATES:
        return False
    return any(
        m.state in (_ACTIVE_MEMBER_STATES | {"spot_checking"}) for g in groups for m in g.members
    )


def _resolve_managed_inner_dir(
    raw_ref: str,
    *,
    parent_dir: Path,
) -> Path | None:
    """Resolve one `active_inner_session` or `managed_inner_sessions` ref under `parent_dir`."""
    cleaned = raw_ref.strip()
    if not cleaned:
        return None
    raw_path = Path(cleaned).expanduser()
    candidates: list[Path] = []
    if raw_path.is_absolute():
        candidates.append(raw_path)
    else:
        sub_root = parent_dir / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
        candidates.append(sub_root / cleaned)
        candidates.append(parent_dir.parent / cleaned)
        leaf = cleaned.replace("\\", "/").rstrip("/").rsplit("/", 1)[-1]
        if leaf and leaf != cleaned:
            candidates.append(parent_dir.parent / leaf)
    for cand in candidates:
        with suppress(OSError):
            if cand.is_dir() and not cand.is_symlink():
                resolved = cand.resolve()
                if resolved != parent_dir:
                    return resolved
    return None


def _collect_nested_inner_sessions(
    session_dir: Path,
    *,
    fallback_workflow_state: str,
    max_depth: int = 2,
) -> tuple[tuple[ViewInnerSessionSnapshot, ...], tuple[ViewInnerSessionSnapshot, ...]]:
    """Collect up to `max_depth` levels of subworkflows & managed inner sessions.

    Returns `(all_inners, direct_subworkflow_inners)` so the sidebar sees 2-layer RSI nested
    sidecars (e.g. `rsi-default` -> `outputs/<inner>` -> `subworkflows/sidecar-checker`) while
    `node_overlays` on `session_dir` only includes direct subworkflows sharing `session_dir`'s pool.
    """
    all_inners: list[ViewInnerSessionSnapshot] = []
    direct_sub_inners: list[ViewInnerSessionSnapshot] = []
    visited: set[Path] = {session_dir.resolve()}
    seen_names: set[str] = set()

    def _build_child_snapshot(
        child_name: str,
        child_dir: Path,
        *,
        inherited_wf_state: str,
    ) -> tuple[ViewInnerSessionSnapshot | None, str]:
        crt = child_dir / WorkflowConfig.RUNTIME_DIR_NAME
        cwf = read_json_object(crt / WorkflowConfig.SESSION_RECORD_NAME) or {}
        cstate = str(cwf.get("state") or "").strip()
        c_doc = read_json_object(crt / "agent_states.json") or {}
        c_raw = c_doc.get("members")
        c_members = [e for e in c_raw if isinstance(e, Mapping)] if isinstance(c_raw, list) else []
        if not cstate and not c_members:
            return None, inherited_wf_state
        effective_state = cstate or inherited_wf_state
        c_live = effective_state == "running"
        c_completed = effective_state in _COMPLETED_WORKFLOW_STATES
        c_groups = consolidate_member_entries(c_members, workflow_state=effective_state)
        return (
            ViewInnerSessionSnapshot(
                name=child_name,
                node_badge="",
                live=c_live,
                completed=c_completed,
                default_open=c_live,
                workflow_state=cstate or "unknown",
                groups=c_groups,
            ),
            effective_state,
        )

    def _walk(owner_dir: Path, *, depth: int, inherited_wf_state: str) -> None:
        if depth >= max_depth:
            return
        sub_root = owner_dir / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
        if sub_root.is_dir():
            for child in sorted(sub_root.iterdir()):
                if not child.is_dir() or child.is_symlink():
                    continue
                resolved_child = child.resolve()
                if resolved_child in visited or child.name in seen_names:
                    continue
                visited.add(resolved_child)
                snap, eff_state = _build_child_snapshot(
                    child.name,
                    resolved_child,
                    inherited_wf_state=inherited_wf_state,
                )
                if snap is not None:
                    seen_names.add(snap.name)
                    all_inners.append(snap)
                    if depth == 0:
                        direct_sub_inners.append(snap)
                _walk(resolved_child, depth=depth + 1, inherited_wf_state=eff_state)

        # Managed inner sessions referenced by outer checkpoint (e.g. `rsi-default` -> `outputs/<inner>`).
        ckpt = (
            read_json_object(
                owner_dir / WorkflowConfig.RUNTIME_DIR_NAME / "workflow" / "checkpoint.json"
            )
            or {}
        )
        ordered_refs: list[str] = []
        active_ref = ckpt.get("active_inner_session")
        if isinstance(active_ref, str) and active_ref.strip():
            ordered_refs.append(active_ref.strip())
        managed_raw = ckpt.get("managed_inner_sessions")
        if isinstance(managed_raw, list):
            for item in managed_raw:
                if isinstance(item, str) and item.strip() and item.strip() not in ordered_refs:
                    ordered_refs.append(item.strip())

        for raw_ref in ordered_refs:
            managed_dir = _resolve_managed_inner_dir(raw_ref, parent_dir=owner_dir)
            if managed_dir is None or managed_dir in visited:
                continue
            if managed_dir.parent != sub_root and not is_owned_by_outer_session(
                managed_dir, owner_dir
            ):
                continue
            visited.add(managed_dir)
            snap, eff_state = _build_child_snapshot(
                managed_dir.name,
                managed_dir,
                inherited_wf_state=inherited_wf_state,
            )
            if snap is not None and snap.name not in seen_names:
                seen_names.add(snap.name)
                all_inners.append(snap)
            _walk(managed_dir, depth=depth + 1, inherited_wf_state=eff_state)

    _walk(session_dir, depth=0, inherited_wf_state=fallback_workflow_state)
    return tuple(all_inners), tuple(direct_sub_inners)


def build_view_state_from_disk(
    session_directory: Path,
    *,
    workflow_state: str | None = None,
    raw_members: Sequence[Mapping[str, Any]] | None = None,
    wait_targets_by_member: Mapping[tuple[str, str], str] | None = None,
) -> ViewStateSnapshot:
    """Build a canonical read-only `ViewStateSnapshot` from disk state and nested inner sessions."""
    resolved = session_directory.resolve()
    rt = resolved / WorkflowConfig.RUNTIME_DIR_NAME
    wf_state = workflow_state
    if not wf_state:
        wf_rec = read_json_object(rt / WorkflowConfig.SESSION_RECORD_NAME) or {}
        wf_state = str(wf_rec.get("state") or "unknown").strip()

    members_list: list[Mapping[str, Any]]
    if raw_members is not None:
        members_list = list(raw_members)
    else:
        states_doc = read_json_object(rt / "agent_states.json") or {}
        raw_m = states_doc.get("members")
        members_list = (
            [e for e in raw_m if isinstance(e, Mapping)] if isinstance(raw_m, list) else []
        )

    groups = consolidate_member_entries(
        members_list,
        workflow_state=wf_state,
        wait_targets_by_member=wait_targets_by_member,
    )

    inner_tuple, direct_sub_tuple = _collect_nested_inner_sessions(
        resolved,
        fallback_workflow_state=wf_state,
        max_depth=2,
    )
    overlays = _extract_spot_check_overlays(groups, direct_sub_tuple)
    glyph, lbl_en, lbl_zh, tone, tinted = canonical_workflow_status_display(wf_state)
    has_panes = any(g.members for g in groups) or any(
        g.members for inner in inner_tuple for g in inner.groups
    )
    return ViewStateSnapshot(
        schema_version=VIEW_STATE_SCHEMA_VERSION,
        session_dir=str(resolved),
        workflow_state=wf_state,
        status_glyph=glyph,
        status_label_en=lbl_en,
        status_label_zh=lbl_zh,
        status_tone=tone,
        status_tinted=tinted,
        has_active_agents=_compute_has_active_agents(wf_state, groups),
        has_agent_panes=has_panes,
        groups=groups,
        inner_sessions=inner_tuple,
        node_overlays=overlays,
    )


def _resolve_published_workflow_state(
    workflow: BaseWorkflow,
    *,
    paused_all: bool,
    completed_all: bool,
) -> str:
    """Preserve real `runtime/workflow.json` state token when consistent with runtime lifecycle."""
    wf_rec = read_json_object(workflow.runtime_directory / WorkflowConfig.SESSION_RECORD_NAME) or {}
    disk_state = str(wf_rec.get("state") or "").strip()
    if completed_all:
        return disk_state if disk_state in _COMPLETED_WORKFLOW_STATES else "completed"
    if paused_all or workflow.workers_paused_awaiting_resume:
        return disk_state if disk_state in _PAUSED_WORKFLOW_STATES else "paused"
    if disk_state in ("running", "pausing", "stopping"):
        return disk_state
    return "running"


def publish_workflow_view_state(
    workflow: BaseWorkflow,
    *,
    members: Sequence[Mapping[str, Any]],
    paused_all: bool = False,
    completed_all: bool = False,
) -> ViewStateSnapshot | None:
    """Atomically write `<session>/runtime/view_state.json` from the single runtime owner."""
    if workflow.storage_abandoned:
        return None
    wf_state = _resolve_published_workflow_state(
        workflow,
        paused_all=paused_all,
        completed_all=completed_all,
    )

    wait_targets: dict[tuple[str, str], str] = {}
    for group in tuple(workflow.workgroups.values()):
        for agent in tuple(group.agents.values()):
            eff_state = agent.state.value
            wt = workflow.effective_sidebar_wait_target(agent, eff_state)
            if wt:
                wait_targets[(group.workgroup_name, agent.agent_name)] = wt

    snapshot = build_view_state_from_disk(
        workflow.session_directory,
        workflow_state=wf_state,
        raw_members=members,
        wait_targets_by_member=wait_targets,
    )
    view_file = workflow.runtime_directory / VIEW_STATE_FILENAME
    payload = json.dumps(snapshot.to_dict(), ensure_ascii=False, separators=(",", ":")) + "\n"
    if workflow.last_published_view_state_payload == payload and view_file.is_file():
        return snapshot
    try:
        write_private_text(view_file, payload)
        workflow.last_published_view_state_payload = payload
    except OSError as error:
        logger.debug("Skipping view_state.json write {}: {}", view_file, error)
    return snapshot


def read_view_state_snapshot(session_directory: Path) -> ViewStateSnapshot | None:
    """Load `<session>/runtime/view_state.json` if present and matching `VIEW_STATE_SCHEMA_VERSION`."""
    view_file = session_directory / WorkflowConfig.RUNTIME_DIR_NAME / VIEW_STATE_FILENAME
    raw = read_json_object(view_file)
    if not isinstance(raw, dict) or raw.get("schema_version") != VIEW_STATE_SCHEMA_VERSION:
        return None
    with suppress(KeyError, TypeError, ValueError):
        groups = tuple(_parse_group(g) for g in raw.get("groups") or () if isinstance(g, Mapping))
        inners = tuple(
            ViewInnerSessionSnapshot(
                name=str(e.get("name") or ""),
                node_badge=str(e.get("node_badge") or ""),
                live=bool(e.get("live")),
                completed=bool(e.get("completed")),
                default_open=bool(e.get("default_open")),
                workflow_state=str(e.get("workflow_state") or "unknown"),
                groups=tuple(
                    _parse_group(g) for g in e.get("groups") or () if isinstance(g, Mapping)
                ),
            )
            for e in raw.get("inner_sessions") or ()
            if isinstance(e, Mapping) and str(e.get("name") or "")
        )
        overlays = tuple(
            ViewNodeOverlay(
                node_id=str(o.get("node_id") or ""),
                spot_checking=bool(o.get("spot_checking")),
                checker_agent=str(o.get("checker_agent") or ""),
                badge_en=str(o.get("badge_en") or ""),
                badge_zh=str(o.get("badge_zh") or ""),
            )
            for o in raw.get("node_overlays") or ()
            if isinstance(o, Mapping) and str(o.get("node_id") or "")
        )
        tone = _SIDEBAR_TONE_MAP.get(str(raw.get("status_tone") or "subtext"), "subtext")
        return ViewStateSnapshot(
            schema_version=VIEW_STATE_SCHEMA_VERSION,
            session_dir=str(raw.get("session_dir") or session_directory),
            workflow_state=str(raw.get("workflow_state") or "unknown"),
            status_glyph=str(raw.get("status_glyph") or "·"),
            status_label_en=str(raw.get("status_label_en") or ""),
            status_label_zh=str(raw.get("status_label_zh") or ""),
            status_tone=tone,
            status_tinted=bool(raw.get("status_tinted")),
            has_active_agents=bool(raw.get("has_active_agents")),
            has_agent_panes=bool(raw.get("has_agent_panes")),
            groups=groups,
            inner_sessions=inners,
            node_overlays=overlays,
        )
    return None


def _parse_group(raw: Mapping[str, Any]) -> ViewGroupSnapshot:
    members = []
    for m in raw.get("members") or ():
        if not isinstance(m, Mapping):
            continue
        state = str(m.get("state") or "ready")
        en_f, en_c, zh_3, icon, tone, muted = canonical_member_display(state)
        members.append(
            ViewMemberSnapshot(
                workgroup=str(m.get("workgroup") or raw.get("key") or ""),
                seat_name=str(m.get("seat_name") or m.get("agent") or ""),
                agent=str(m.get("agent") or ""),
                role=str(m.get("role") or ""),
                state=state,
                icon=str(m.get("icon") or icon),
                tone=tone,
                muted_name=bool(m.get("muted_name", muted)),
                status_en=str(m.get("status_en") or en_f),
                status_compact_en=str(m.get("status_compact_en") or en_c),
                status_zh=str(m.get("status_zh") or zh_3),
                wait_target=str(m.get("wait_target") or ""),
                prior_agents=tuple(str(x) for x in m.get("prior_agents") or () if x),
                item_ids=tuple(str(x) for x in m.get("item_ids") or () if x),
                spot_checking_node_ids=tuple(
                    str(x) for x in m.get("spot_checking_node_ids") or () if x
                ),
            )
        )
    key = str(raw.get("key") or "")
    en_l, zh_l = canonical_workgroup_label(key)
    return ViewGroupSnapshot(
        key=key,
        order=int(raw.get("order") or workgroup_order(key)),
        label_en=str(raw.get("label_en") or en_l),
        label_zh=str(raw.get("label_zh") or zh_l),
        members=tuple(members),
    )
