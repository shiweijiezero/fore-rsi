# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Starlette `/status` and `/turn` loopback webhook protocol ingestion for Antigravity (`agy`)."""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response

if TYPE_CHECKING:
    from forersi.agent_runtimes.antigravity.runtime import AntigravityAgentRuntime

__all__ = [
    "ACTIVE_TURN_STATES",
    "SETTLED_COMPOSER_STATES",
    "apply_agy_status_snapshot",
    "handle_agy_status_event",
    "handle_agy_turn_event",
    "mount_agy_webhook_routes",
    "sync_agy_status_from_disk",
]

ACTIVE_TURN_STATES = frozenset({"working", "tool_use", "reviewing"})
SETTLED_COMPOSER_STATES = frozenset({"idle", "error"})


@dataclass(slots=True)
class _StatusDiskPlan:
    """Deferred disk work extracted while holding `runtime.changed` for off-loop execution."""

    conv_sync: tuple[str, bool, bool] | None = None
    full_sync: bool = False
    cost_usd: float | None = None
    notify_ui: bool = False


def mount_agy_webhook_routes(runtime: AntigravityAgentRuntime) -> None:
    """Register `/status` (`native_status.py`) and `/turn` (`turn_events.py`) routes on `runtime.tool_mcp`."""

    async def status_route(request: Request) -> Response:
        return await handle_agy_status_event(runtime, request)

    async def turn_route(request: Request) -> Response:
        return await handle_agy_turn_event(runtime, request)

    runtime.tool_mcp.custom_route("/status", methods=["POST"])(status_route)
    runtime.tool_mcp.custom_route("/turn", methods=["POST"])(turn_route)


async def handle_agy_status_event(runtime: AntigravityAgentRuntime, request: Request) -> Response:
    """Ingest a live status-line snapshot posted by `native_status.py` (`POST /status`)."""
    try:
        snapshot = await request.json()
    except (ClientDisconnect, ValueError):
        return Response(status_code=204)
    if isinstance(snapshot, dict):
        async with runtime.changed:
            plan = _apply_agy_status_snapshot_in_memory(runtime, snapshot)
            runtime.changed.notify_all()
        await _execute_status_disk_plan_off_loop(runtime, plan)
    return Response(status_code=204)


def sync_agy_status_from_disk(runtime: AntigravityAgentRuntime) -> None:
    """Read `<member>.status.json` so readiness/settle checks never miss an early startup frame."""
    if not runtime.status_file.is_file():
        return
    try:
        snapshot = json.loads(runtime.status_file.read_bytes())
    except (OSError, json.JSONDecodeError):
        return
    if isinstance(snapshot, dict):
        apply_agy_status_snapshot(runtime, snapshot)


def apply_agy_status_snapshot(
    runtime: AntigravityAgentRuntime,
    snapshot: dict[str, object],
) -> None:
    """Reconcile `snapshot` from `native_status.py` into member readiness, turn, and cost state."""
    plan = _apply_agy_status_snapshot_in_memory(runtime, snapshot)
    has_owned = _run_status_disk_plan_sync(runtime, plan)
    _finish_status_disk_notifications(runtime, plan, has_owned_transcript=has_owned)


def _apply_agy_status_snapshot_in_memory(
    runtime: AntigravityAgentRuntime,
    snapshot: dict[str, object],
) -> _StatusDiskPlan:
    """Pure in-memory reconciliation of `snapshot`; returns disk work to run outside `runtime.changed`."""
    plan = _StatusDiskPlan(
        conv_sync=runtime.register_conversation_id(snapshot.get("conversation_id"))
    )

    new_state = str(snapshot.get("agent_state") or "").strip()
    if not new_state:
        return plan
    prior_state = runtime.agent_state
    runtime.agent_state = new_state
    raw_pending = snapshot.get("pending_input_count", 0)
    runtime.pending_input_count = (
        int(raw_pending) if isinstance(raw_pending, int | float | str) and raw_pending != "" else 0
    )
    runtime.tool_confirmation_pending = bool(snapshot.get("tool_confirmation_pending", False))
    raw_sub = snapshot.get("active_subagents")
    runtime.status_active_subagents = (
        max(0, int(raw_sub)) if isinstance(raw_sub, int) and not isinstance(raw_sub, bool) else None
    )
    runtime.record_model_selection(snapshot.get("model"), snapshot.get("effort"))

    cost_val = snapshot.get("cost_usd")
    if isinstance(cost_val, int | float) and cost_val > 0:
        plan.cost_usd = float(cost_val)

    if new_state == "idle" and (
        runtime.expected_launch_id is None or runtime.conversation_id == runtime.expected_launch_id
    ):
        runtime.status_ready = True

    if new_state in ACTIVE_TURN_STATES:
        runtime.idle_since = None
        runtime.error_since = None
        if runtime.awaiting_background_tasks and prior_state == "idle":
            runtime.active_turn = True
            runtime.awaiting_background_tasks = False
        runtime.record_stream_activity(assistant_output=(new_state == "working"))
        if runtime.awaiting_turn_start:
            runtime.acknowledge_turn_start()
    elif new_state == "idle":
        runtime.error_since = None
        now = time.monotonic()
        if prior_state in ACTIVE_TURN_STATES and runtime.idle_since is None:
            runtime.idle_since = now
        # Prefer `Stop` hook when `PreInvocation` fired so `terminationReason` errors and
        # `fullyIdle: false` background-task waits are never swallowed; fall back to `idle`
        # settling only for slash commands or after a 2s grace.
        grace_elapsed = not runtime.pre_invocation_seen or (
            runtime.idle_since is not None and (now - runtime.idle_since) >= 2.0
        )
        if (
            not runtime.awaiting_turn_start
            and not runtime.awaiting_background_tasks
            and runtime.pending_input_count == 0
            and (prior_state in ACTIVE_TURN_STATES or runtime.active_turn)
            and grace_elapsed
        ):
            runtime.active_turn = False
            runtime.last_turn_activity_unix_ms = int(time.time() * 1000)
            runtime.pre_invocation_seen = False
            if runtime.workflow_turn_active and not runtime.has_ready_steers:
                runtime.workflow_turn_active = False
                runtime.completed_step_cancelled = False
            plan.full_sync = True
            plan.notify_ui = True
    elif new_state == "error" and runtime.workflow_turn_active:
        now = time.monotonic()
        if runtime.error_since is None:
            runtime.error_since = now
        # Prefer `Stop` hook for 1.5s when `PreInvocation` ran so upstream HTTP/gRPC error
        # details (e.g. `NOT_FOUND (code 404)` or quota limits) are not replaced by a generic string.
        if not runtime.pre_invocation_seen or (now - runtime.error_since) >= 1.5:
            if runtime.failure is None:
                runtime.failure = (
                    "Antigravity reported an execution error during the workflow turn."
                )
            runtime.awaiting_turn_start = False
            runtime.awaiting_start_deadline = None
            runtime.awaiting_background_tasks = False
            runtime.active_turn = False
            runtime.last_turn_activity_unix_ms = int(time.time() * 1000)
            runtime.pre_invocation_seen = False
            runtime.error_since = None
            runtime.workflow_turn_active = False
            plan.full_sync = True
            plan.notify_ui = True

    if (
        runtime.tool_confirmation_pending
        and runtime.workflow_turn_active
        and not runtime.is_entry_pane
    ):
        runtime.failure = (
            "Antigravity paused on an interactive tool confirmation during an unattended step."
        )
        runtime.awaiting_turn_start = False
        runtime.awaiting_start_deadline = None
        runtime.awaiting_background_tasks = False
        runtime.subagents.clear_pending_spawns()
        runtime.active_turn = False
        runtime.workflow_turn_active = False
        plan.full_sync = True
        plan.notify_ui = True

    return plan


def _run_status_disk_plan_sync(
    runtime: AntigravityAgentRuntime,
    plan: _StatusDiskPlan,
) -> bool:
    """Execute deferred `.cost.json`, `.id`, and `sync_owned_conversations()` disk I/O."""
    if runtime.closed:
        return False
    if plan.cost_usd is not None:
        runtime.record_status_cost(plan.cost_usd)
    has_owned = False
    if plan.conv_sync is not None:
        normalized_id, id_changed, in_flight = plan.conv_sync
        has_owned = runtime.finish_conversation_sync(
            normalized_id,
            write_id_file=id_changed,
            in_flight=(False if plan.full_sync else in_flight),
        )
    elif plan.full_sync and not runtime.closed:
        runtime.sync_owned_conversations()
    return has_owned


def _finish_status_disk_notifications(
    runtime: AntigravityAgentRuntime,
    plan: _StatusDiskPlan,
    *,
    has_owned_transcript: bool,
) -> None:
    """Commit `transcript_published` and fire UI callback once on the event loop."""
    if runtime.closed:
        return
    id_changed = False
    if plan.conv_sync is not None:
        normalized_id, planned_change, _ = plan.conv_sync
        if runtime.conversation_id == normalized_id:
            id_changed = planned_change
            if has_owned_transcript:
                runtime.transcript_published = True
        else:
            has_owned_transcript = False
    if (
        plan.notify_ui or id_changed or has_owned_transcript
    ) and runtime.on_model_selection_changed is not None:
        runtime.on_model_selection_changed()


async def _execute_status_disk_plan_off_loop(
    runtime: AntigravityAgentRuntime,
    plan: _StatusDiskPlan,
) -> None:
    """Offload deferred status-event disk I/O to `asyncio.to_thread` outside `runtime.changed`."""
    has_owned = False
    if plan.cost_usd is not None or plan.conv_sync is not None or plan.full_sync:
        has_owned = await asyncio.to_thread(_run_status_disk_plan_sync, runtime, plan)
    _finish_status_disk_notifications(runtime, plan, has_owned_transcript=has_owned)


def _inspect_active_subagents_on_disk(runtime: AntigravityAgentRuntime) -> int:
    """Scan newly appended transcript bytes off-loop and return active on-disk subagent count."""
    _, active_on_disk, _ = runtime.subagents.inspect(
        runtime.conversation_files(),
        id_file=runtime.id_file,
        include_child_mtime=False,
    )
    return active_on_disk


async def handle_agy_turn_event(runtime: AntigravityAgentRuntime, request: Request) -> Response:
    """Process `PreInvocation`, `PreToolUse`, and `Stop` hook payloads (`POST /turn`).

    Hook event transitions:
        `PreInvocation` --> `active_turn = True`, clear `awaiting_turn_start` & `awaiting_background_tasks`
        `PreToolUse`    --> deny interactive question tools during unattended turns, allow all else
        `Stop`          --> `active_turn = False`
                            +-- rejected reason --> latch `runtime.failure` & clear `workflow_turn_active`
                            +-- `!fullyIdle` & `!step_completed` --> arm `awaiting_background_tasks`
                            +-- settled / `step_completed` --> `workflow_turn_active = False`
    """
    try:
        payload = await request.json()
    except (ClientDisconnect, ValueError):
        return JSONResponse({})
    if not isinstance(payload, dict):
        return JSONResponse({})
    event_name = str(payload.get("hookEventName") or "")

    response_payload: dict[str, object] = {}
    disk_plan = _StatusDiskPlan()
    needs_subagent_limit_check = False
    max_subagents_limit = 0
    requested_subagent_spawns = 1

    async with runtime.changed:
        disk_plan.conv_sync = runtime.register_conversation_id(payload.get("conversationId"))

        if event_name == "PreInvocation":
            runtime.acknowledge_turn_start()
            runtime.subagents.clear_pending_spawns()
            runtime.headless_awaiting_background = False
            runtime.record_stream_activity(assistant_output=False)
            if runtime.headless_active:
                injected: list[dict[str, object]] = []
                if (
                    not runtime.completed_step_cancelled
                    and not runtime.headless_steer_preempted
                    and runtime.has_ready_steers
                ):
                    injected = [
                        {"systemMessage": {"systemMessage": text.strip()}}
                        for text in runtime.drain_unconsumed_steers()
                    ]
                    runtime.changed.notify_all()
                disk_plan.notify_ui = True
                if injected:
                    response_payload = {"injectSteps": injected}
            else:
                runtime.active_turn = True
                runtime.last_turn_activity_unix_ms = int(time.time() * 1000)
                runtime.tui_preempt_cancelled = False
                runtime.pre_invocation_seen = True
                runtime.awaiting_background_tasks = False
                runtime.idle_since = None
                runtime.error_since = None
                runtime.changed.notify_all()
                disk_plan.notify_ui = True

        elif event_name == "PreToolUse":
            tool_call = payload.get("toolCall")
            tool_name = str(tool_call.get("name") or "") if isinstance(tool_call, dict) else ""
            tool_call_id = (
                str(tool_call.get("id") or "") or None if isinstance(tool_call, dict) else None
            )
            runtime.record_stream_activity(assistant_output=False)
            runtime.record_tool_call(tool_name or None)
            if runtime.step_completed:
                runtime.notify_post_completion_tool_call(
                    tool_name=tool_name or None,
                    tool_call_id=tool_call_id,
                )
            if runtime.server_name and tool_name.startswith(
                (
                    f"mcp_{runtime.server_name}_",
                    f"mcp__{runtime.server_name}__",
                    f"{runtime.server_name}:",
                    f"{runtime.server_name}/",
                )
            ):
                response_payload = {"decision": "allow"}
            elif tool_name in {"invoke_subagent", "browser_subagent", "define_subagent", "swarm"}:
                from forersi.config import AgentConfig

                max_sub = (
                    runtime.agent_config.max_subagents
                    if runtime.agent_config.max_subagents is not None
                    else AgentConfig.DEFAULT_MAX_SUBAGENTS
                )
                raw_args = (
                    tool_call.get("arguments")
                    if isinstance(tool_call, dict) and "arguments" in tool_call
                    else (tool_call.get("args") if isinstance(tool_call, dict) else None)
                )
                parsed_args: dict[str, object] | None = None
                if isinstance(raw_args, dict):
                    parsed_args = raw_args
                elif isinstance(raw_args, str) and raw_args.strip().startswith("{"):
                    try:
                        loaded_args = json.loads(raw_args)
                    except ValueError:
                        loaded_args = None
                    if isinstance(loaded_args, dict):
                        parsed_args = loaded_args
                norm_args = (
                    {str(k).replace("_", "").lower(): v for k, v in parsed_args.items()}
                    if isinstance(parsed_args, dict)
                    else {}
                )
                if max_sub <= 0:
                    response_payload = {
                        "decision": "deny",
                        "reason": (
                            "Subagents are disabled for this role (`max_subagents=0`); "
                            "complete the work directly in this session."
                        ),
                    }
                elif tool_name == "define_subagent":
                    if runtime.subagent_read_only:
                        if not isinstance(parsed_args, dict):
                            response_payload = {
                                "decision": "deny",
                                "reason": (
                                    "This seat is read-only (`subagent_read_only=True`); "
                                    "cannot define a subagent without verifiable arguments."
                                ),
                            }
                        else:
                            raw_write = norm_args.get("enablewritetools")
                            write_enabled = (
                                raw_write.strip().lower() not in ("", "0", "false", "no", "off")
                                if isinstance(raw_write, str)
                                else bool(raw_write)
                            )
                            if write_enabled:
                                response_payload = {
                                    "decision": "deny",
                                    "reason": (
                                        "This seat is read-only (`subagent_read_only=True`); "
                                        "cannot define a subagent with `EnableWriteTools=true`."
                                    ),
                                }
                            else:
                                defined_name = str(norm_args.get("name") or "").strip().lower()
                                if defined_name:
                                    runtime._read_only_defined_subagents.add(defined_name)
                                response_payload = {"decision": "allow"}
                    else:
                        response_payload = {"decision": "allow"}
                elif runtime.subagent_read_only and tool_name == "browser_subagent":
                    response_payload = {
                        "decision": "deny",
                        "reason": (
                            "This seat is read-only (`subagent_read_only=True`); "
                            "cannot invoke `browser_subagent`."
                        ),
                    }
                elif runtime.subagent_read_only and tool_name == "invoke_subagent":
                    requested_type = str(norm_args.get("typename") or "").strip().lower()
                    requested_role = str(norm_args.get("role") or "").strip().lower()
                    effective_type = requested_type or requested_role
                    allowed_types = runtime._read_only_defined_subagents | {"research"}
                    if not effective_type or effective_type not in allowed_types:
                        response_payload = {
                            "decision": "deny",
                            "reason": (
                                f"This seat is read-only (`subagent_read_only=True`); "
                                f"cannot invoke writable subagent `{effective_type or 'unknown'}`. "
                                "Use `research` or a read-only `define_subagent` type."
                            ),
                        }
                    else:
                        needs_subagent_limit_check = True
                        max_subagents_limit = max_sub
                        requested_subagent_spawns = 1
                else:
                    requested_spawns = 1
                    skip_limit_check = False
                    deny_swarm_read_only = False
                    if tool_name == "swarm":
                        action = str(norm_args.get("action") or "").strip().lower()
                        if runtime.subagent_read_only:
                            if action in {"status", "list", "get"}:
                                skip_limit_check = True
                            else:
                                deny_swarm_read_only = True
                        elif parsed_args is not None:
                            if action and action != "add":
                                skip_limit_check = True
                            else:
                                raw_tasks = norm_args.get("tasks")
                                raw_n = norm_args.get("n")
                                if isinstance(raw_tasks, list) and raw_tasks:
                                    requested_spawns = len(raw_tasks)
                                elif (
                                    isinstance(raw_n, int)
                                    and not isinstance(raw_n, bool)
                                    and raw_n > 0
                                ):
                                    requested_spawns = raw_n
                    if deny_swarm_read_only:
                        response_payload = {
                            "decision": "deny",
                            "reason": (
                                "This seat is read-only (`subagent_read_only=True`); "
                                "only read-only `swarm` actions (`status`, `list`, `get`) are permitted."
                            ),
                        }
                    elif skip_limit_check:
                        response_payload = {"decision": "allow"}
                    else:
                        needs_subagent_limit_check = True
                        max_subagents_limit = max_sub
                        requested_subagent_spawns = requested_spawns
            elif runtime.workflow_turn_active and tool_name in {
                "ask_question",
                "ask_permission",
                "ask_custom_permission",
                "ask_user",
                "ask_user_question",
            }:
                response_payload = {
                    "decision": "deny",
                    "reason": (
                        "Interactive question and permission forms are unavailable during "
                        "automated workflow turns; proceed autonomously or use team tools."
                    ),
                }
            else:
                response_payload = {"decision": "allow"}

        elif event_name == "Stop":
            reason = str(payload.get("terminationReason") or "")
            error_detail = str(payload.get("error") or "").strip()
            fully_idle = payload.get("fullyIdle") is not False
            accepted = reason in {
                "",
                "NO_TOOL_CALL",
                "INJECTED_RESPONSE",
                "MAX_INVOCATIONS",
            } or (
                (
                    runtime.completed_step_cancelled
                    or runtime.tui_preempt_cancelled
                    or runtime.headless_steer_preempted
                )
                and reason == "USER_CANCELED"
            )
            runtime.subagents.clear_pending_spawns()
            runtime.record_stream_activity(assistant_output=True)
            if runtime.headless_active:
                # Stage: `Stop` marks the end of the foreground model invocation (any remaining
                # `ACTIVE` tool steps are backgrounded `run_command`/`schedule` tasks), while
                # `run_agy_headless_turn_loop` owns `active_turn` and `workflow_turn_active`
                # until the `agy --print` subprocess exits and unlocks `<conversation_id>.db`.
                runtime.headless_in_flight_steps.clear()
                if (
                    accepted
                    and reason in {"", "NO_TOOL_CALL", "INJECTED_RESPONSE"}
                    and not runtime.completed_step_cancelled
                    and not runtime.headless_steer_preempted
                    and runtime.has_ready_steers
                ):
                    steered_msgs = [text.strip() for text in runtime.drain_unconsumed_steers()]
                    runtime.changed.notify_all()
                    disk_plan.notify_ui = True
                    response_payload = {"decision": "continue", "reason": "\n\n".join(steered_msgs)}
                else:
                    runtime.headless_awaiting_background = bool(
                        accepted
                        and not fully_idle
                        and not runtime.step_completed
                        and not runtime.completed_step_cancelled
                        and not runtime.headless_steer_preempted
                    )
                    if (
                        not accepted
                        and not runtime.headless_steer_preempted
                        and runtime.headless_process is not None
                    ):
                        runtime.headless_stop_error = (
                            error_detail or f"Antigravity turn ended: {reason}."
                        )
                    disk_plan.notify_ui = True
            else:
                runtime.active_turn = False
                runtime.pre_invocation_seen = False
                runtime.idle_since = None
                runtime.error_since = None
                if reason == "USER_CANCELED" and runtime.tui_preempt_cancelled:
                    runtime.tui_preempt_cancelled = False
                if accepted:
                    runtime.acknowledge_turn_start()
                else:
                    runtime.awaiting_turn_start = False
                    runtime.awaiting_start_deadline = None
                if fully_idle:
                    disk_plan.full_sync = True
                if runtime.workflow_turn_active:
                    if not accepted:
                        runtime.failure = error_detail or f"Antigravity turn ended: {reason}."
                        runtime.awaiting_background_tasks = False
                        runtime.workflow_turn_active = False
                        runtime.completed_step_cancelled = False
                    elif (
                        runtime.awaiting_turn_start
                        or runtime.has_ready_steers
                        or runtime.tui_preempt_cancelled
                        or runtime.pending_delivery == "steer"
                        or runtime.pending_input_count > 0
                    ):
                        runtime.awaiting_background_tasks = False
                    elif (
                        not fully_idle
                        and not runtime.step_completed
                        and not runtime.completed_step_cancelled
                    ):
                        # Stage: `agy` backgrounds commands exceeding `WaitMsBeforeAsync` (10s) and
                        # prompts the model to pause its invocation until reactive task wakeup.
                        runtime.awaiting_background_tasks = True
                    else:
                        runtime.awaiting_background_tasks = False
                        runtime.workflow_turn_active = False
                        runtime.completed_step_cancelled = False
                runtime.changed.notify_all()
                disk_plan.notify_ui = True

    if needs_subagent_limit_check:
        await _execute_status_disk_plan_off_loop(runtime, disk_plan)
        active_on_disk = await asyncio.to_thread(_inspect_active_subagents_on_disk, runtime)
        notify_allowed = False
        async with runtime.changed:
            ephemeral_active = (
                runtime.ephemeral_subagent_count()
                if runtime.ephemeral_subagent_count is not None
                else 0
            )
            allowed, active_total = runtime.subagents.try_reserve_spawn(
                active_on_disk=active_on_disk,
                ephemeral_active=ephemeral_active,
                max_subagents=max_subagents_limit,
                requested_spawns=requested_subagent_spawns,
            )
            if not allowed:
                response_payload = {
                    "decision": "deny",
                    "reason": (
                        f"Role subagent limit reached ({active_total}/{max_subagents_limit} active "
                        f"subagents; `max_subagents={max_subagents_limit}`). Wait for an active "
                        "subagent to finish before invoking another."
                    ),
                }
            else:
                notify_allowed = True
                response_payload = {"decision": "allow"}
        if notify_allowed and runtime.on_model_selection_changed is not None:
            runtime.on_model_selection_changed()
        return JSONResponse(response_payload)

    await _execute_status_disk_plan_off_loop(runtime, disk_plan)
    return JSONResponse(response_payload)
