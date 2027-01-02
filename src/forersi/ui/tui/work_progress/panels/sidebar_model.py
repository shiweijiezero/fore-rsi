# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Python-owned ForeRSI sidebar domain view model builder and `herdr.sock` publisher.

Generates the exact deterministic `ForeRsiSidebarModel` structure consumed by Rust's thin
`sidebar_fore_rsi` renderer over the native `sidebar.model.set` JSON-RPC channel (zero dotfile
mailboxes, zero duplicated grouping/sorting/state/Chinese logic on the Rust side).
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from forersi.agent_runtimes.base_runtime import (
    AGENT_STATE_METADATA_KEY,
    AGENT_WAIT_TARGET_METADATA_KEY,
)
from forersi.agent_runtimes.usage.store import parse_member_seat_and_generation
from forersi.ui.tui.work_progress.session.pause_recovery import (
    PauseAlertTarget,
    format_global_alert_bilingual,
)
from forersi.ui.tui.work_progress.session.subworkflows import InnerSessionSummary
from forersi.utils.terminal import set_terminal_sidebar_model
from forersi.workflow_runtimes.monitoring.view_state import (
    ViewGroupSnapshot,
    ViewMemberSnapshot,
    ViewStateSnapshot,
    canonical_member_display,
    canonical_wait_target_tiers,
    canonical_workflow_status_display,
    consolidate_member_entries,
)

__all__ = [
    "SIDEBAR_MODEL_VERSION",
    "build_sidebar_view_model",
    "publish_sidebar_view_model",
]

SIDEBAR_MODEL_VERSION = 1

_ALERT_FALLBACK_HEADLINES: dict[str, tuple[str, str]] = {
    "quota_ready": ("Quota reset ready", "额度预计已重置"),
    "quota": ("Model quota reached", "当前模型额度已用尽"),
    "auth": ("Sign-in required", "需要完成账号登录"),
    "budget": ("Budget limit reached", "已达到预算上限"),
    "deadline": ("Time limit reached", "已达到运行时间上限"),
    "fault": ("Paused on runtime error", "运行异常暂停"),
}

_WORKFLOW_STATUS_TO_ALERT_KIND: dict[str, str] = {
    "paused_quota_ready": "quota_ready",
    "paused_quota": "quota",
    "paused_auth": "auth",
    "stopped_budget": "budget",
    "stopped_deadline": "deadline",
    "paused_fault": "fault",
    "failed": "fault",
    "interrupted": "fault",
}


def _loc(en: str, zh: str) -> dict[str, str]:
    return {"en": en, "zh": zh}


def _tiers(en: Sequence[str], zh: Sequence[str]) -> dict[str, list[str]]:
    return {"en": list(en), "zh": list(zh)}


def _extract_pane_tokens(raw_pane: Mapping[str, Any]) -> dict[str, str]:
    raw_tokens = raw_pane.get("tokens")
    if isinstance(raw_tokens, Mapping):
        return {str(k): str(v) for k, v in raw_tokens.items() if k is not None and v is not None}
    if isinstance(raw_tokens, list):
        out: dict[str, str] = {}
        for pair in raw_tokens:
            if isinstance(pair, (list, tuple)) and len(pair) == 2:
                out[str(pair[0])] = str(pair[1])
        return out
    return {}


def _index_terminal_panes(
    raw_panes: Sequence[Mapping[str, Any]],
) -> tuple[
    dict[tuple[str, str, str], tuple[str, bool, str, str]],
    dict[str, list[dict[str, Any]]],
]:
    """Index live terminal panes by `(inner_session, workgroup, member)` and collect raw entries."""
    by_identity: dict[tuple[str, str, str], tuple[str, bool, str, str]] = {}
    entries_by_scope: dict[str, list[dict[str, Any]]] = {}
    for pane in raw_panes:
        pane_id = str(pane.get("pane_id") or "").strip()
        if not pane_id:
            continue
        toks = _extract_pane_tokens(pane)
        if toks.get("forersi_view") == "progress":
            continue
        wg = toks.get("forersi_group", "").strip()
        ag = toks.get("forersi_member", "").strip()
        if not wg or not ag:
            continue
        inner = toks.get("forersi_inner_session", "").strip()
        state = toks.get(AGENT_STATE_METADATA_KEY, "ready").strip() or "ready"
        wait_target = toks.get(AGENT_WAIT_TARGET_METADATA_KEY, "").strip()
        is_live = not bool(pane.get("dormant")) and bool(str(pane.get("terminal_id") or "").strip())
        by_identity[(inner, wg, ag)] = (pane_id, is_live, state, wait_target)
        entries_by_scope.setdefault(inner, []).append(
            {
                "workgroup": wg,
                "agent": ag,
                "role": "",
                "state": state,
                "wait_target": wait_target,
                "pane_id": pane_id,
                "has_live_pane": is_live,
            }
        )
    return by_identity, entries_by_scope


def _project_group(
    group: ViewGroupSnapshot,
    *,
    inner_name: str,
    pane_index: Mapping[tuple[str, str, str], tuple[str, bool, str, str]],
) -> dict[str, Any] | None:
    members_out: list[dict[str, Any]] = []
    for member in group.members:
        pane_id, match_ids, wait_target = _resolve_member_panes(
            member,
            inner_name=inner_name,
            pane_index=pane_index,
        )
        if not pane_id:
            continue
        members_out.append(_serialize_member(member, pane_id, match_ids, wait_target))
    if not members_out:
        return None
    return {
        "key": group.key,
        "label": _loc(group.label_en, group.label_zh),
        "members": members_out,
    }


def _resolve_member_panes(
    member: ViewMemberSnapshot,
    *,
    inner_name: str,
    pane_index: Mapping[tuple[str, str, str], tuple[str, bool, str, str]],
) -> tuple[str, list[str], str]:
    candidates = [member.agent, member.seat_name, *member.prior_agents]
    primary_pane = ""
    match_ids: list[str] = []
    wait_target = member.wait_target
    for cand in dict.fromkeys(c for c in candidates if c):
        hit = pane_index.get((inner_name, member.workgroup, cand))
        if hit is None:
            continue
        pid, _, _, pane_wt = hit
        if not primary_pane:
            primary_pane = pid
        elif pid != primary_pane and pid not in match_ids:
            match_ids.append(pid)
        if not wait_target and pane_wt:
            wait_target = pane_wt
    if not primary_pane:
        # Match any generation pane sharing the same `(inner_name, workgroup, canonical_seat)`.
        target_prefix, target_seat, _ = parse_member_seat_and_generation(member.seat_name)
        for (sc, wg, ag), (pid, _, _, pane_wt) in pane_index.items():
            if sc != inner_name or wg != member.workgroup:
                continue
            pf, sn, _ = parse_member_seat_and_generation(ag)
            if target_seat > 0 and pf.lower() == target_prefix.lower() and sn == target_seat:
                if not primary_pane:
                    primary_pane = pid
                elif pid != primary_pane and pid not in match_ids:
                    match_ids.append(pid)
                if not wait_target and pane_wt:
                    wait_target = pane_wt
    return primary_pane, match_ids, wait_target


def _serialize_member(
    member: ViewMemberSnapshot,
    pane_id: str,
    match_pane_ids: Sequence[str],
    wait_target: str,
) -> dict[str, Any]:
    en_full, en_compact, zh_3, icon, tone, muted_name = canonical_member_display(member.state)
    en_tiers: list[str] = [member.status_en or en_full]
    zh_tiers: list[str] = [member.status_zh or zh_3]
    allow_slack_expand = False
    if (
        member.state in ("waiting", "queued", "sleeping", "spot_checking")
        and wait_target
        and (wt_tiers := canonical_wait_target_tiers(wait_target))
    ):
        en_tiers, zh_tiers = wt_tiers
        allow_slack_expand = True
    return {
        "pane_id": pane_id,
        "match_pane_ids": list(match_pane_ids),
        "display_name": member.seat_name or member.agent,
        "icon": member.icon or icon,
        "tone": member.tone or tone,
        "muted_name": member.muted_name if member.state == "paused" else muted_name,
        "state_labels": _tiers(en_tiers, zh_tiers),
        "column_full": _loc(member.status_en or en_full, member.status_zh or zh_3),
        "column_compact": _loc(member.status_compact_en or en_compact, member.status_zh or zh_3),
        "allow_slack_expand": allow_slack_expand,
    }


def _build_budget_spec(
    *,
    workflow_status: str,
    budget_attention: str,
    any_auth_required: bool,
) -> dict[str, Any]:
    auth_needed = (
        workflow_status == "paused_auth" or budget_attention == "auth" or any_auth_required
    )
    quota_ready = workflow_status == "paused_quota_ready" or budget_attention == "ready"
    action_needed = (
        not auth_needed
        and not quota_ready
        and (
            budget_attention == "action"
            or workflow_status in ("paused_quota", "stopped_budget", "stopped_deadline")
        )
    )
    if auth_needed:
        return {
            "labels": _tiers(
                ["! Accounts & Budgets (sign in)", "! Accounts (sign in)", "! Sign in"],
                ["! 账号与预算 (需登录)", "! 账号 (需登录)"],
            ),
            "tone": "alert",
            "alert_pill": True,
        }
    if quota_ready:
        return {
            "labels": _tiers(
                ["! Accounts & Budgets (ready)", "! Accounts (ready)", "! Quota ready"],
                ["! 账号与预算 (可恢复)", "! 账号 (可恢复)"],
            ),
            "tone": "ready",
            "alert_pill": True,
        }
    if action_needed:
        return {
            "labels": _tiers(
                ["! Accounts & Budgets (action)", "! Accounts (action)", "! Budgets"],
                ["! 账号与预算 (需处理)", "! 账号 (需处理)"],
            ),
            "tone": "alert",
            "alert_pill": True,
        }
    return {
        "labels": _tiers(
            ["⚙ Accounts & Budgets", "⚙ Quota & Auth"],
            ["⚙ 账号与预算"],
        ),
        "tone": "subtext",
        "alert_pill": False,
    }


def _build_global_alert_spec(
    *,
    alert_target: PauseAlertTarget | None,
    workflow_status: str,
    bilingual_alert: tuple[str, str, str] | None = None,
) -> dict[str, Any] | None:
    if bilingual_alert is not None:
        explicit_kind, at_en, at_zh = bilingual_alert
    else:
        explicit_kind, at_en, at_zh = format_global_alert_bilingual(alert_target)
    if explicit_kind:
        kind = explicit_kind
        uses_view_request = True
    else:
        kind = _WORKFLOW_STATUS_TO_ALERT_KIND.get(workflow_status, "")
        uses_view_request = False
    if not kind:
        return None
    fb_en, fb_zh = _ALERT_FALLBACK_HEADLINES.get(kind, ("Session alert", "会话提醒"))
    hl_en = " ".join(at_en.split()) if at_en.strip() else fb_en
    hl_zh = " ".join(at_zh.split()) if at_zh.strip() else fb_zh
    if kind == "quota_ready":
        glyph, tone = "●", "ready"
    elif kind == "fault":
        glyph, tone = "!", "red"
    elif kind in ("budget", "deadline"):
        glyph, tone = "■", "alert"
    else:
        glyph, tone = "!", "alert"

    if kind == "deadline":
        p_full, p_compact = _loc("[+2h & Resume]", "[+2h 并恢复]"), _loc("[+2h]", "[+2h]")
    elif kind == "budget":
        p_full = _loc("[+Budget & Resume]", "[+预算并恢复]")
        p_compact = _loc("[+Budget]", "[+预算]")
    else:
        p_full = _loc("[▶ Resume]", "[▶ 恢复运行]")
        p_compact = _loc("[▶ Run]", "[▶ 恢复]")

    is_auth = kind == "auth"
    if is_auth:
        s_full, s_compact = _loc("[Sign in]", "[去登录]"), _loc("[Sign in]", "[去登录]")
    else:
        s_full, s_compact = _loc("[Accounts]", "[账号与预算]"), _loc("[Acct]", "[账号]")

    return {
        "kind": kind,
        "glyph": glyph,
        "headline": _loc(hl_en, hl_zh),
        "tone": tone,
        "uses_view_request": uses_view_request,
        "can_resume": not is_auth,
        "primary_full": p_full,
        "primary_compact": p_compact,
        "secondary_full": s_full,
        "secondary_compact": s_compact,
        "secondary_primary_style": is_auth,
    }


def _scope_groups_from_panes(
    scope_name: str,
    entries_by_scope: Mapping[str, list[dict[str, Any]]],
    *,
    workflow_state: str,
    pane_index: Mapping[tuple[str, str, str], tuple[str, bool, str, str]],
) -> list[dict[str, Any]]:
    raw_entries = entries_by_scope.get(scope_name, ())
    if not raw_entries:
        return []
    waits = {
        (str(e["workgroup"]), str(e["agent"])): str(e.get("wait_target") or "")
        for e in raw_entries
        if e.get("wait_target")
    }
    live_set = {
        (str(e["workgroup"]), str(e["agent"])) for e in raw_entries if bool(e.get("has_live_pane"))
    }
    consolidated = consolidate_member_entries(
        raw_entries,
        workflow_state=workflow_state,
        wait_targets_by_member=waits,
        live_pane_members=live_set,
    )
    out: list[dict[str, Any]] = []
    for grp in consolidated:
        if projected := _project_group(grp, inner_name=scope_name, pane_index=pane_index):
            out.append(projected)
    return out


def _overlay_view_state_entries(
    entries_by_scope: dict[str, list[dict[str, Any]]],
    view_state: ViewStateSnapshot | None,
) -> None:
    """Overlay canonical `runtime/view_state.json` states (e.g. `spot_checking`) onto pane rows."""
    if view_state is None:
        return
    lookup: dict[tuple[str, str, str], ViewMemberSnapshot] = {}
    for grp in view_state.groups:
        for member in grp.members:
            for name in (member.agent, member.seat_name, *member.prior_agents):
                if name:
                    lookup[("", grp.key, name)] = member
    for inner in view_state.inner_sessions:
        for grp in inner.groups:
            for member in grp.members:
                for name in (member.agent, member.seat_name, *member.prior_agents):
                    if name:
                        lookup[(inner.name, grp.key, name)] = member
    for scope, rows in entries_by_scope.items():
        for row in rows:
            wg = str(row.get("workgroup") or "")
            ag = str(row.get("agent") or "")
            hit = lookup.get((scope, wg, ag))
            if hit is None:
                continue
            if hit.role and not row.get("role"):
                row["role"] = hit.role
            if hit.state == "spot_checking" and str(row.get("state") or "") == "running":
                row["step"] = "spot_check"
            if hit.spot_checking_node_ids:
                row["item_ids"] = list(hit.spot_checking_node_ids)
            if hit.wait_target and not row.get("wait_target"):
                row["wait_target"] = hit.wait_target


def build_sidebar_view_model(
    *,
    root_session_directory: Path,
    progress_pane_id: str,
    raw_terminal_panes: Sequence[Mapping[str, Any]],
    workflow_status: str,
    budget_attention: str,
    can_resume: bool,
    can_pause: bool,
    can_finish: bool,
    alert_target: PauseAlertTarget | None = None,
    bilingual_alert: tuple[str, str, str] | None = None,
    viewed_inner: str = "",
    inner_sessions: Sequence[InnerSessionSummary] = (),
    view_state: ViewStateSnapshot | None = None,
) -> dict[str, Any]:
    """Assemble the complete deterministic `ForeRsiSidebarModel` dict for Rust's dumb renderer."""
    root_str = str(root_session_directory)
    pane_index, entries_by_scope = _index_terminal_panes(raw_terminal_panes)
    _overlay_view_state_entries(entries_by_scope, view_state)

    # Top-level root groups from live terminal panes reconciled against canonical `workflow_status`.
    root_groups = _scope_groups_from_panes(
        "",
        entries_by_scope,
        workflow_state=workflow_status,
        pane_index=pane_index,
    )

    # Inner sessions & attached sidecars (auto-expanding live runs & currently viewed inner view).
    inner_models: list[dict[str, Any]] = []
    seen_inner: set[str] = set()
    for summary in inner_sessions:
        seen_inner.add(summary.name)
        inner_wf_state = (
            "running" if summary.live else ("completed" if summary.completed else "paused")
        )
        inner_groups = _scope_groups_from_panes(
            summary.name,
            entries_by_scope,
            workflow_state=inner_wf_state,
            pane_index=pane_index,
        )
        inner_models.append(
            {
                "name": summary.name,
                "node_badge": (
                    f"#{summary.primary_node_id}" if summary.primary_node_id is not None else ""
                ),
                "live": summary.live,
                "default_open": summary.live or (viewed_inner == summary.name),
                "groups": inner_groups,
            }
        )
    vs_inners_by_name = (
        {inner.name: inner for inner in view_state.inner_sessions if inner.name}
        if view_state is not None
        else {}
    )
    root_is_running = workflow_status in ("running", "pausing", "stopping")
    for extra_name in sorted(k for k in entries_by_scope if k and k not in seen_inner):
        vs_inner = vs_inners_by_name.get(extra_name)
        if vs_inner is not None:
            extra_live = vs_inner.live
            extra_state = (
                "running"
                if vs_inner.live
                else (
                    "completed"
                    if vs_inner.completed
                    else (
                        vs_inner.workflow_state
                        if vs_inner.workflow_state and vs_inner.workflow_state != "unknown"
                        else ("running" if root_is_running else "paused")
                    )
                )
            )
            extra_badge = vs_inner.node_badge
            extra_default_open = (
                vs_inner.default_open or vs_inner.live or (viewed_inner == extra_name)
            )
        elif workflow_status in ("completed", "stopped_condition"):
            extra_live = False
            extra_state = "completed"
            extra_badge = ""
            extra_default_open = viewed_inner == extra_name
        elif root_is_running:
            extra_live = True
            extra_state = "running"
            extra_badge = ""
            extra_default_open = True
        else:
            extra_live = False
            extra_state = "paused"
            extra_badge = ""
            extra_default_open = viewed_inner == extra_name
        inner_models.append(
            {
                "name": extra_name,
                "node_badge": extra_badge,
                "live": extra_live,
                "default_open": extra_default_open,
                "groups": _scope_groups_from_panes(
                    extra_name,
                    entries_by_scope,
                    workflow_state=extra_state,
                    pane_index=pane_index,
                ),
            }
        )

    any_auth_required = any(state == "auth_required" for (_, _, state, _) in pane_index.values())
    status_spec: dict[str, Any] | None = None
    if workflow_status:
        glyph, lbl_en, lbl_zh, tone, tinted = canonical_workflow_status_display(workflow_status)
        status_spec = {
            "glyph": glyph,
            "prefix": _loc("Status", "当前状态"),
            "label": _loc(lbl_en, lbl_zh),
            "tone": tone,
            "tinted": tinted,
        }

    stopping_is_finish: bool | None = (
        True if workflow_status == "stopping" else (False if workflow_status == "pausing" else None)
    )
    controls_spec: dict[str, Any] | None = (
        {
            "can_resume": can_resume,
            "can_pause": can_pause,
            "can_finish": can_finish,
            "stopping_is_finish": stopping_is_finish,
        }
        if (can_resume or can_pause or can_finish or stopping_is_finish is not None)
        else None
    )

    has_active = workflow_status in ("running", "pausing", "stopping") or (
        workflow_status
        not in (
            "paused",
            "paused_quota",
            "paused_quota_ready",
            "paused_auth",
            "paused_fault",
            "paused_spend",
            "stopped",
            "stopped_budget",
            "stopped_deadline",
            "stopped_condition",
            "completed",
            "failed",
            "interrupted",
        )
        and any(
            inner == "" and state in ("queued", "running", "waiting", "sleeping", "pausing")
            for (inner, _, _), (_, _, state, _) in pane_index.items()
        )
    )
    has_panes = bool(pane_index)

    return {
        "version": SIDEBAR_MODEL_VERSION,
        "root_session_dir": root_str,
        "session_dir": root_str,
        "progress_pane_id": progress_pane_id,
        "progress_label": _loc("Work progress", "工作进展"),
        "viewed_inner_session": viewed_inner,
        "inner_sessions_label": _loc("Inner sessions", "子会话"),
        "has_active_agents": has_active,
        "has_agent_panes": has_panes,
        "groups": root_groups,
        "inner_sessions": inner_models,
        "status": status_spec,
        "budget": _build_budget_spec(
            workflow_status=workflow_status,
            budget_attention=budget_attention,
            any_auth_required=any_auth_required,
        ),
        "controls": controls_spec,
        "global_alert": _build_global_alert_spec(
            alert_target=alert_target,
            workflow_status=workflow_status,
            bilingual_alert=bilingual_alert,
        ),
    }


async def publish_sidebar_view_model(
    terminal_session: str,
    model: Mapping[str, Any],
    *,
    prior_digest: str | None = None,
) -> str | None:
    """Push `model` over `herdr.sock` (`sidebar.model.set`) when changed; return new digest."""
    digest = json.dumps(model, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    if digest == prior_digest:
        return prior_digest
    await set_terminal_sidebar_model(terminal_session, model)
    return digest
