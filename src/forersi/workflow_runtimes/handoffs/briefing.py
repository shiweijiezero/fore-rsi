# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Flat pending seat handoffs, lossless raw-archive rotation, and compaction watermark tracking.

Persists a flat pending-handoff record (`PendingHandoff`) and renders ONE deduplicated on-disk
anchor block per rotation or compaction.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from loguru import logger

from forersi.utils.paths import (
    exclusive_file_lock,
    read_json_object,
    write_private_text,
)

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_agent import BaseAgent
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow
    from forersi.workflow_runtimes.workgroup import Workgroup

BRIEFINGS_DIR_NAME = "briefings"
MAX_TURN1_BRIEFING_BYTES = 12_288
SAFE_BRIEFING_TOKEN_RE = re.compile(r"[^A-Za-z0-9._-]+")

type HandoffSection = tuple[str, tuple[str, ...]]
type BriefingKind = Literal["boundary", "overflow"]

__all__ = [
    "BRIEFINGS_DIR_NAME",
    "MAX_TURN1_BRIEFING_BYTES",
    "BriefingKind",
    "HandoffSection",
    "PendingHandoff",
    "archive_unspawned_member_retirement",
    "build_agent_compaction_note",
    "check_boundary_rotation_due",
    "clear_pending_turn1_briefing",
    "consume_pending_turn1_briefing",
    "finalize_quota_failover_handoff",
    "has_pending_turn1_briefing",
    "observe_agent_prompt_tokens",
    "prepare_quota_failover_successor",
    "retire_agent_onto_successor_seat",
    "utf8_clip",
    "write_pending_turn1_briefing",
]


@dataclass(frozen=True, slots=True)
class PendingHandoff:
    """Flat pending-handoff payload persisted at `<runtime>/briefings/<stem>.pending.json`."""

    reason: str = ""
    note: str = ""
    predecessor_member: str = ""
    active_node_ids: tuple[str, ...] = ()
    active_workspaces: tuple[str, ...] = ()
    worker_dir: str = ""


def _humanize_rotation_reason(raw_reason: str) -> str:
    """Translate internal rotation or reset tokens into plain English without raw snake_case."""
    cleaned = raw_reason.strip()
    if not cleaned:
        return "scheduled context refresh"
    if cleaned.startswith("explorer_reflect_fresh_brain"):
        return "fresh reflection shift after repeated compactions"
    if cleaned.startswith("post_compaction_ceiling_exceeded"):
        return "context compaction ceiling reached"
    if cleaned.startswith("post_compaction_55pct_watermark"):
        return "post-4-compaction 55% context watermark reached"
    if cleaned == "directional_reset":
        return "directional reset"
    if cleaned == "operator_confirmed_coordinator_rotation":
        return "operator-confirmed conversation refresh"
    return cleaned.replace("_", " ")


def utf8_clip(text: str, budget: int) -> str:
    """Clamp `text` to `budget` UTF-8 bytes at a clean line or whitespace boundary."""
    raw = text.encode("utf-8")
    if len(raw) <= budget:
        return text
    if budget < 4:
        return raw[: max(0, budget)].decode("utf-8", "ignore")
    prefix = raw[: budget - 3].decode("utf-8", "ignore")
    nl_pos = prefix.rfind("\n")
    if nl_pos >= max(16, int(len(prefix) * 0.55)):
        return prefix[:nl_pos].rstrip() + "\n..."
    ws_pos = max(prefix.rfind(" "), prefix.rfind("\t"))
    if ws_pos >= max(8, int(len(prefix) * 0.5)):
        return prefix[:ws_pos].rstrip() + "..."
    return prefix.rstrip() + "..."


def build_agent_compaction_note(
    agent: BaseAgent,
    *,
    max_bytes: int | None = None,
    omit_inlined_intent: bool = False,
) -> str:
    """Build ONE concise tail reminder to selectively re-ground via filtered text + raw transcript."""
    if agent.role_name == "Checker":
        return ""
    from forersi.workflow_runtimes.handoffs.history import build_compaction_heritage_lines

    compact_tokens: int | None = None
    rt = getattr(agent, "agent_runtime", None)
    eff_fn = getattr(rt, "effective_auto_compact_tokens", None)
    if callable(eff_fn):
        with suppress(Exception):
            raw_tokens = eff_fn()
            if isinstance(raw_tokens, int) and not isinstance(raw_tokens, bool) and raw_tokens > 0:
                compact_tokens = raw_tokens
    if compact_tokens is None:
        cfg = getattr(rt, "agent_config", None) or getattr(agent, "agent_config", None)
        raw_cfg_tokens = getattr(cfg, "auto_compact_tokens", None)
        if (
            isinstance(raw_cfg_tokens, int)
            and not isinstance(raw_cfg_tokens, bool)
            and raw_cfg_tokens > 0
        ):
            compact_tokens = raw_cfg_tokens
    limit_label = (
        f"the {compact_tokens // 1000}K limit"
        if compact_tokens is not None and compact_tokens >= 1000
        else "the auto-compact limit"
    )
    msg = (
        f"Your conversation just compacted at {limit_label}, so earlier messages were condensed "
        "into a lossy summary. Anchor first on the live on-disk files below, then use `read_file` "
        "selectively across the full arc of the filtered text transcript in as many passes as "
        "needed (never read only the tail), and open specific `[Lstart-Lend]` ranges in the "
        "complete raw transcript only for tool calls, outputs, or state you care about:"
    )
    rows = build_compaction_heritage_lines(
        agent,
        omit_inlined_intent=omit_inlined_intent,
    )
    blocks = [_format_focus_headline(agent, msg)]
    if rows:
        blocks.append("\n".join(rows))
    combined = "\n\n".join(blocks)
    return utf8_clip(combined, max_bytes) if (max_bytes and max_bytes > 0) else combined


def observe_agent_prompt_tokens(
    agent: BaseAgent,
    current_prompt_tokens: int,
    *,
    compaction_events: int | None = None,
    call_count: int | None = None,
    conversation_key: str | None = None,
) -> bool:
    """Update prompt-token watermarks strictly from real native compaction events."""
    if (
        current_prompt_tokens <= 0
        and not (compaction_events and compaction_events > 0)
        and not (call_count and call_count > 0)
    ):
        return False
    clamped_tokens = max(0, current_prompt_tokens)
    name = agent.get_full_name()
    if conversation_key and conversation_key != agent.observed_conversation_key:
        was_uninitialized = not agent.observed_conversation_key and (
            agent.observed_compaction_events > 0
            or agent.last_observed_prompt_tokens > 0
            or agent.observed_call_count > 0
        )
        agent.observed_conversation_key = conversation_key
        if not was_uninitialized:
            if clamped_tokens > 0:
                agent.last_observed_prompt_tokens = agent.peak_prompt_tokens = clamped_tokens
            else:
                agent.last_observed_prompt_tokens = agent.peak_prompt_tokens = 0
            agent.observed_compaction_events = new_events = max(0, compaction_events or 0)
            agent.last_reanchored_compaction_events = 0
            agent.observed_call_count = max(0, call_count or 0)
            if new_events > 0:
                agent.compaction_detected_since_last_step = True
                logger.info("Detected compaction on {} (events={}).", name, new_events)
                return True
            return False

    if call_count is not None:
        agent.observed_call_count = max(agent.observed_call_count, max(0, call_count))
    prior = max(agent.peak_prompt_tokens, agent.last_observed_prompt_tokens)
    by_event = (
        compaction_events is not None and compaction_events > agent.observed_compaction_events
    )
    if compaction_events is not None:
        agent.observed_compaction_events = max(agent.observed_compaction_events, compaction_events)
    if by_event:
        agent.compaction_detected_since_last_step = True
        if clamped_tokens > 0:
            agent.last_observed_prompt_tokens = clamped_tokens
            agent.peak_prompt_tokens = clamped_tokens
            logger.info(
                "Detected compaction on {} (events={}, {} -> {} tokens).",
                name,
                agent.observed_compaction_events,
                prior,
                clamped_tokens,
            )
        else:
            agent.last_observed_prompt_tokens = 0
            agent.peak_prompt_tokens = 0
            logger.info(
                "Detected compaction on {} (events={}, awaiting post-compaction prompt size).",
                name,
                agent.observed_compaction_events,
            )
        return True
    if clamped_tokens > 0:
        agent.last_observed_prompt_tokens = clamped_tokens
        agent.peak_prompt_tokens = max(prior, clamped_tokens)
    elif (
        compaction_events is not None
        and compaction_events == agent.observed_compaction_events
        and agent.observed_compaction_events > 0
    ):
        agent.last_observed_prompt_tokens = 0
        agent.peak_prompt_tokens = 0
    return False


def check_boundary_rotation_due(agent: BaseAgent) -> str | None:
    """Return the trigger reason when a non-Explorer stateful role reaches the 4-compaction 55% watermark (force 5)."""
    rt = agent.agent_runtime
    if (
        agent.role_name in ("Checker", "Explorer")
        or rt.operator_chat_owned
        or rt.is_entry_pane
        or rt.closed
        or agent.base_workflow.shutting_down
        or agent.state.value in ("retired", "failed")
    ):
        return None
    decision = agent.evaluate_window_lifecycle_decision()
    return decision.reason if decision.should_recycle else None


async def retire_agent_onto_successor_seat(
    agent: BaseAgent,
    *,
    reason: str,
    note: str = "",
    planned: bool = True,
) -> str:
    """Archive `agent` as `RETIRED` and arm a flat pending handoff onto its monotone successor seat.

    Logical-seat ownership invariant: retiring a generation (`explorer-1 -> explorer-1-2`,
    `experimenter-1 -> experimenter-1-2`) archives only the predecessor's conversation process.
    Active nodes, uncommitted Git worktrees, logical-seat worker directories
    (`runtime/eval/workers/<logical_seat>/`), and in-flight background experiments stay bound to
    the logical seat and are never reset, killed, or orphaned during shift rotation.
    """
    from forersi.agent_runtimes.account_profiles import (
        bind_member_session_oauth_lease,
        release_member_session_oauth_lease,
    )
    from forersi.agent_runtimes.usage.saved_transcript import discover_saved_members
    from forersi.workflow_runtimes.handoffs.history import collect_agent_active_workspace_paths

    wg = agent.workgroup
    workflow = agent.base_workflow
    prior_short = agent.agent_name
    prior_full = agent.get_full_name()
    pending_acct_switch = agent.needs_boundary_seat_account_switch()
    agent_cfg = agent.agent_runtime.agent_config
    active_node_ids = tuple(nid for nid in agent.resolved_active_work_node_ids() if nid)
    active_workspaces = tuple(str(p) for p in collect_agent_active_workspace_paths(agent))
    worker_dir = (
        str(agent.seat_eval_worker_directory()) if agent.role_name == "Experimenter" else ""
    )
    role_name = agent.role_name
    is_non_blind = role_name != "Checker"
    runtime_dir = workflow.workflow_runtime_directory

    discovered = await asyncio.to_thread(discover_saved_members, workflow.session_directory)
    historical_wg_names = tuple(
        ag_name for wg_name, ag_name in discovered if wg_name == wg.workgroup_name
    )
    successor_name = wg.allocate_successor_member_name(
        prior_short,
        historical_names=historical_wg_names,
    )
    successor_full = f"{wg.workgroup_name}/{successor_name}"
    await wg.discard_member(agent, forget_saved_name=True)
    await asyncio.to_thread(
        release_member_session_oauth_lease,
        agent.agent_runtime.harness_name,
        workflow.session_directory,
        wg.workgroup_name,
        prior_short,
    )
    if pending_acct_switch:
        resolved_model = agent.agent_runtime.model_selection()[0] or agent_cfg.model
        await asyncio.to_thread(
            bind_member_session_oauth_lease,
            agent_cfg.harness,
            workflow.session_directory,
            wg.workgroup_name,
            successor_name,
            default_model=resolved_model,
        )
    if (
        not workflow.owns_workgroup_member_names_externally(wg.workgroup_name)
        and successor_name not in wg.saved_member_names
    ):
        wg.saved_member_names.append(successor_name)

    if is_non_blind:
        from forersi.workflow_runtimes.handoffs.history import persist_rotation_seat_heritage

        await asyncio.to_thread(
            persist_rotation_seat_heritage,
            agent,
            predecessor_member=prior_full,
            target_agent_name=successor_name,
        )
        write_pending_turn1_briefing(
            runtime_dir,
            successor_full,
            kind="boundary",
            reason=reason,
            note=note,
            role=role_name,
            planned=planned,
            predecessor_member=prior_full,
            ledger_member=prior_full,
            active_node_ids=active_node_ids,
            active_workspaces=active_workspaces,
            worker_dir=worker_dir,
        )
    else:
        append_rotation_record(
            runtime_dir,
            prior_full,
            kind="boundary",
            reason=reason,
            planned=planned,
            target_member=successor_full,
        )
    logger.info("Retired {} ({}) onto successor seat {}.", prior_full, reason, successor_full)
    return successor_name


def archive_unspawned_member_retirement(
    workflow: BaseWorkflow,
    workgroup_or_name: Workgroup | str,
    agent_name: str,
    *,
    explicit_files: Sequence[Path] | None = None,
) -> bool:
    """Move an unspawned member's saved transcript files into `retired_records`."""
    from forersi.agent_runtimes import find_saved_member_harnesses
    from forersi.agent_runtimes.usage.saved_transcript import list_saved_member_transcript_files

    wg_name = (
        workgroup_or_name.workgroup_name
        if not isinstance(workgroup_or_name, str)
        else workgroup_or_name.strip()
    )
    clean_agent = agent_name.strip()
    if not wg_name or not clean_agent:
        return False
    session_dir = workflow.session_directory
    files = (
        tuple(explicit_files)
        if explicit_files
        else tuple(list_saved_member_transcript_files(session_dir, wg_name, clean_agent))
    )
    has_history = bool(files) or bool(
        find_saved_member_harnesses(session_dir, wg_name, clean_agent)
    )
    group = (
        workgroup_or_name
        if not isinstance(workgroup_or_name, str)
        else workflow.workgroups.workgroups_by_name.get(wg_name)
    )
    if has_history:
        target_group = group or workflow.workgroups.ensure(wg_name)
        target_group.consume_saved_member_name(clean_agent)
        full_key = f"{wg_name}/{clean_agent}"
        merged_files = tuple(
            dict.fromkeys((*target_group.retired_records.get(full_key, ()), *files))
        )
        target_group.retired_records[full_key] = merged_files
        retired_map = getattr(getattr(workflow, "checkpoint", None), "retired_records", None)
        if isinstance(retired_map, dict):
            retired_map[full_key] = [str(p) for p in merged_files]
        return True
    if group is not None:
        group.consume_saved_member_name(clean_agent)
    return False


async def prepare_quota_failover_successor(
    workflow: BaseWorkflow,
    agent: BaseAgent,
    *,
    force_history: bool = False,
) -> tuple[bool, str]:
    """Purge zero-progress Turn-1 shells, or archive real work onto a monotone successor seat."""
    from forersi.agent_runtimes.usage.saved_transcript import (
        discover_saved_members,
        list_saved_member_transcript_files,
    )

    workgroup = agent.workgroup
    prior_short = agent.agent_name
    had_history = force_history or await asyncio.to_thread(agent.has_substantive_work_history)
    if not had_history:
        if prior_short not in workgroup.agents:
            await agent.discard_unsettled_conversation(rebind_entry_pane=False)
        return (False, prior_short)
    prior_files = agent.agent_runtime.conversation_files() or tuple(
        await asyncio.to_thread(
            list_saved_member_transcript_files,
            workflow.session_directory,
            workgroup.workgroup_name,
            prior_short,
        )
    )
    workgroup.consume_saved_member_name(prior_short)
    if prior_short not in workgroup.agents and prior_files:
        prior_full = agent.get_full_name()
        workgroup.retired_records[prior_full] = tuple(
            dict.fromkeys((*workgroup.retired_records.get(prior_full, ()), *prior_files))
        )
    discovered = await asyncio.to_thread(discover_saved_members, workflow.session_directory)
    historical_wg_names = tuple(
        ag_name for wg_name, ag_name in discovered if wg_name == workgroup.workgroup_name
    )
    return (
        True,
        workgroup.allocate_successor_member_name(
            prior_short,
            historical_names=historical_wg_names,
        ),
    )


async def finalize_quota_failover_handoff(
    workflow: BaseWorkflow,
    agent: BaseAgent,
    *,
    prior_short: str,
    prior_full: str,
    successor_short: str,
    error: BaseException,
    note: str = "",
) -> None:
    """Transfer inbox and arm flat Turn-1 handoff preserving `predecessor_member`."""
    from forersi.workflow_runtimes.handoffs.history import collect_agent_active_workspace_paths

    if not (prior_short and successor_short and successor_short != prior_short):
        return
    workgroup = agent.workgroup
    from forersi.workflow_runtimes.handoffs.history import persist_rotation_seat_heritage

    await asyncio.to_thread(
        persist_rotation_seat_heritage,
        agent,
        predecessor_member=prior_full,
        target_agent_name=successor_short,
    )
    active_node_ids = tuple(nid for nid in agent.resolved_active_work_node_ids() if nid)
    active_workspaces = tuple(str(p) for p in collect_agent_active_workspace_paths(agent))
    worker_dir = (
        str(agent.seat_eval_worker_directory()) if agent.role_name == "Experimenter" else ""
    )
    write_pending_turn1_briefing(
        workflow.workflow_runtime_directory,
        f"{workgroup.workgroup_name}/{successor_short}",
        kind="boundary",
        reason=f"Quota failover from {prior_full}: {error}",
        note=note,
        role=agent.role_name,
        predecessor_member=prior_full,
        ledger_member=prior_full,
        active_node_ids=active_node_ids,
        active_workspaces=active_workspaces,
        worker_dir=worker_dir,
    )
    workflow.save_checkpoint()


def append_rotation_record(
    runtime_dir: Path,
    member: str,
    *,
    kind: BriefingKind = "boundary",
    reason: str = "",
    planned: bool = False,
    target_member: str | None = None,
) -> None:
    """Append one rotation event to `<runtime>/briefings/rotations.jsonl`."""
    briefings_dir = runtime_dir / BRIEFINGS_DIR_NAME
    briefings_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    ledger = briefings_dir / "rotations.jsonl"
    lock_path = briefings_dir / ".rotations.jsonl.lock"
    recorded_member = member.strip().strip("/")
    clean_target = (target_member or "").strip().strip("/")
    row: dict[str, object] = {
        "member": recorded_member,
        "kind": kind,
        "planned": bool(planned),
        "reason": reason,
    }
    if clean_target and clean_target != recorded_member:
        row["target_member"] = clean_target
    with exclusive_file_lock(lock_path, timeout_seconds=10.0):
        prior = ledger.read_text(encoding="utf-8") if ledger.is_file() else ""
        write_private_text(
            ledger, f"{prior}{json.dumps(row, ensure_ascii=False, allow_nan=False)}\n"
        )


def write_pending_turn1_briefing(
    runtime_dir: Path,
    member: str,
    *,
    kind: BriefingKind = "boundary",
    reason: str = "",
    note: str = "",
    role: str = "",
    planned: bool = False,
    predecessor_member: str | None = None,
    ledger_member: str | None = None,
    active_node_ids: Sequence[str] = (),
    active_workspaces: Sequence[str] = (),
    worker_dir: str = "",
) -> Path:
    """Persist a crash-safe flat pending Turn-1 handoff marker for `member`."""
    clean_member = member.strip().strip("/")
    recorded_member = (ledger_member or clean_member).strip().strip("/")
    stem = SAFE_BRIEFING_TOKEN_RE.sub("--", clean_member) or "member"
    briefings_dir = runtime_dir / BRIEFINGS_DIR_NAME
    briefings_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    marker = briefings_dir / f"{stem}.pending.json"

    already_logged = False
    inherited_predecessor = ""
    inherited_nodes: list[str] = []
    inherited_workspaces: list[str] = []
    inherited_worker_dir = ""
    if isinstance(existing := read_json_object(marker), dict):
        inherited_predecessor = str(existing.get("predecessor_member") or "").strip().strip("/")
        if isinstance(raw_nodes := existing.get("active_node_ids"), list):
            inherited_nodes = [str(n).strip() for n in raw_nodes if str(n).strip()]
        if isinstance(
            raw_ws := existing.get("active_workspaces") or existing.get("active_workspace_paths"),
            list,
        ):
            inherited_workspaces = [str(p).strip() for p in raw_ws if str(p).strip()]
        inherited_worker_dir = str(
            existing.get("worker_dir") or existing.get("worker_directory") or ""
        ).strip()
        prev_ledger = str(existing.get("predecessor_member") or existing.get("member") or "").strip(
            "/"
        )
        already_logged = (
            existing.get("kind") == kind
            and str(existing.get("member") or "").strip("/") == clean_member
            and prev_ledger == recorded_member
        )

    effective_predecessor = (predecessor_member or "").strip().strip("/") or inherited_predecessor
    effective_nodes = [str(n).strip() for n in active_node_ids if str(n).strip()] or inherited_nodes
    effective_workspaces = [
        str(p).strip() for p in active_workspaces if str(p).strip()
    ] or inherited_workspaces
    effective_worker_dir = worker_dir.strip() or inherited_worker_dir
    clean_note = note.strip()

    payload: dict[str, object] = {
        "kind": kind,
        "reason": reason,
        "note": clean_note,
        "member": clean_member,
        "role": role,
        "planned": bool(planned),
        "predecessor_member": (
            effective_predecessor if effective_predecessor != clean_member else ""
        ),
        "active_node_ids": effective_nodes,
        "active_workspaces": effective_workspaces,
        "worker_dir": effective_worker_dir,
    }
    write_private_text(marker, json.dumps(payload, ensure_ascii=False) + "\n")
    if not already_logged:
        append_rotation_record(
            runtime_dir,
            recorded_member,
            kind=kind,
            reason=reason,
            planned=planned,
            target_member=clean_member,
        )
    return marker


def has_pending_turn1_briefing(agent: BaseAgent) -> bool:
    """Return `True` when a `.pending.json` Turn-1 handoff marker is armed for `agent`."""
    if agent.role_name == "Checker":
        return False
    briefings_dir = agent.base_workflow.workflow_runtime_directory / BRIEFINGS_DIR_NAME
    if not briefings_dir.is_dir():
        return False
    stem = SAFE_BRIEFING_TOKEN_RE.sub("--", agent.get_full_name().strip().strip("/")) or "member"
    return (briefings_dir / f"{stem}.pending.json").is_file()


def consume_pending_turn1_briefing(agent: BaseAgent) -> str | None:
    """Render ONE concise deduplicated Turn-1 handoff block pointing to live disk anchors and transcripts."""
    if agent.role_name == "Checker":
        return None
    runtime_dir = agent.base_workflow.workflow_runtime_directory
    briefings_dir = runtime_dir / BRIEFINGS_DIR_NAME
    clean_self = agent.get_full_name().strip().strip("/")
    stem = SAFE_BRIEFING_TOKEN_RE.sub("--", clean_self) or "member"
    marker = briefings_dir / f"{stem}.pending.json"
    if not marker.is_file():
        return None

    kind: BriefingKind = "boundary"
    pending = PendingHandoff()
    if isinstance(payload := read_json_object(marker), dict):
        raw_kind = str(payload.get("kind") or "boundary")
        if raw_kind in ("boundary", "overflow"):
            kind = raw_kind
        raw_nodes = payload.get("active_node_ids")
        raw_ws = payload.get("active_workspaces") or payload.get("active_workspace_paths")
        pending = PendingHandoff(
            reason=str(payload.get("reason") or ""),
            note=str(payload.get("note") or "").strip(),
            predecessor_member=str(payload.get("predecessor_member") or "").strip().strip("/"),
            active_node_ids=(
                tuple(str(n).strip() for n in raw_nodes if str(n).strip())
                if isinstance(raw_nodes, list)
                else ()
            ),
            active_workspaces=(
                tuple(str(p).strip() for p in raw_ws if str(p).strip())
                if isinstance(raw_ws, list)
                else ()
            ),
            worker_dir=str(
                payload.get("worker_dir") or payload.get("worker_directory") or ""
            ).strip(),
        )

    human_reason = _humanize_rotation_reason(pending.reason)
    if kind == "overflow":
        headline = (
            "Your conversation restarted after a context overflow. Read the live on-disk files "
            "below first, then scan across the full arc of the filtered transcript view with "
            "`read_file` and open specific `[Lstart-Lend]` ranges in the full transcript only "
            "where you need exact tool calls or outputs."
        )
    else:
        headline = (
            f"You are continuing this seat in a fresh conversation ({human_reason}). "
            "Anchor first on the live on-disk files below, then scan across the full arc of the "
            "filtered transcript view(s) with `read_file` (not just the tail) and check specific "
            "`[Lstart-Lend]` ranges in the full transcripts when you need exact details."
        )

    from forersi.workflow_runtimes.handoffs.history import (
        build_seat_heritage_handoff_lines,
        persist_rotation_seat_heritage,
    )

    bundle = persist_rotation_seat_heritage(
        agent,
        predecessor_member=pending.predecessor_member or None,
    )
    anchor_lines, seen_paths = build_seat_heritage_handoff_lines(
        bundle,
        agent=agent,
        carried_workspaces=pending.active_workspaces,
        worker_dir=pending.worker_dir,
    )
    from forersi.workflow_runtimes.knowledge.shared_docs import (
        OPERATOR_INTENT_FILENAME,
        resolve_session_brief_path,
    )

    intent_path = resolve_session_brief_path(
        agent.resolve_operator_intent_session_dir(), OPERATOR_INTENT_FILENAME
    ).resolve()
    intent_already_anchored = intent_path in seen_paths
    intent_path_str = str(intent_path)

    rows: list[str] = list(anchor_lines)
    if pending.active_node_ids:
        rows.append(
            f"- Carried active node(s) (logical seat `{agent.logical_seat_full_name}`): "
            + ", ".join(f"`#{nid}`" for nid in pending.active_node_ids)
        )
    for _, section_lines in agent.base_workflow.handoff_sections(agent):
        for raw_line in section_lines:
            cleaned = raw_line.rstrip()
            if not cleaned.strip():
                continue
            if (
                intent_already_anchored
                and cleaned.startswith("- Task requirements are in ")
                and intent_path_str in cleaned
            ):
                continue
            if cleaned not in rows:
                rows.append(cleaned)
    for raw_line in agent.handoff_state_lines():
        cleaned = raw_line.rstrip()
        if not cleaned.strip():
            continue
        if cleaned not in rows:
            rows.append(cleaned)

    blocks: list[str] = [_format_focus_headline(agent, headline)]
    if pending.note:
        blocks.append(pending.note)
    if rows:
        blocks.append("\n".join(rows))

    rendered = "\n\n".join(b for b in blocks if b).strip()
    if len(rendered.encode("utf-8")) > MAX_TURN1_BRIEFING_BYTES:
        rendered = utf8_clip(rendered, MAX_TURN1_BRIEFING_BYTES)
    with suppress(OSError):
        write_private_text(briefings_dir / f"{stem}.md", rendered.rstrip() + "\n")
    return rendered


def clear_pending_turn1_briefing(runtime_dir: Path, member: str) -> None:
    """Delete `<stem>.pending.json` after Turn 1 of the successor conversation settles cleanly."""
    stem = SAFE_BRIEFING_TOKEN_RE.sub("--", member.strip().strip("/")) or "member"
    with suppress(OSError):
        (runtime_dir / BRIEFINGS_DIR_NAME / f"{stem}.pending.json").unlink(missing_ok=True)


def _format_focus_headline(agent: BaseAgent, headline: str) -> str:
    bits: list[str] = []
    task_store = getattr(agent.base_workflow, "task", None)
    rev = getattr(getattr(task_store, "current_task", None), "revision_number", None)
    if rev is not None:
        bits.append(f"task revision r{rev}")
    if agent.active_step_name:
        bits.append(f"step `{agent.active_step_name}`")
    if nodes := tuple(nid for nid in agent.active_usage_node_ids() if nid):
        bits.append("active node(s) " + ", ".join(f"#{nid}" for nid in nodes[:4]))
    return f"{headline.strip()}\nCurrent focus: {'; '.join(bits)}." if bits else headline.strip()
