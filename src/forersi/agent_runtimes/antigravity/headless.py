# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Sticky warm 0-PTY `agy --no-server --input-format stream-json --output-format stream-json` runner."""

from __future__ import annotations

import asyncio
import json
import os
import time
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from forersi.agent_runtimes.ephemeral import stop_headless_runner
from forersi.agent_runtimes.isolation import apply_loopback_no_proxy
from forersi.agent_runtimes.sticky_ndjson import StickyNdjsonProcess
from forersi.utils.paths import write_private_text

from .auth_gate import invalidate_agy_headless_auth, is_agy_session_auth_error
from .customizations import resolve_agy_model_args, sanitize_composer_prompt
from .ephemeral import format_agy_stream_user_input
from .native_status import RUNNER_DIR_ENV

if TYPE_CHECKING:
    from forersi.agent_runtimes.base_runtime import MessageDeliveryMode

    from .runtime import AntigravityAgentRuntime

__all__ = [
    "build_agy_headless_command",
    "run_agy_headless_turn_loop",
    "stop_agy_headless_turn",
]

HEADLESS_STDIN_WRITE_TIMEOUT_SECONDS = 15.0
HEADLESS_STREAM_POLL_INTERVAL_SECONDS = 30.0
HEADLESS_POST_EXIT_LINGER_SECONDS = 20.0
HEADLESS_LEADER_EXIT_TIMEOUT_SECONDS = 3.0
HEADLESS_STDERR_DRAIN_TIMEOUT_SECONDS = 2.0
HEADLESS_PROCESS_WAIT_TIMEOUT_SECONDS = 2.0


@dataclass(slots=True)
class _ParkWakeResult:
    continued: bool
    exited_from_park: bool
    dispatched_prompt: str | None = None
    dispatched_mode: MessageDeliveryMode | None = None


@dataclass(slots=True)
class _HeadlessStreamOutcome:
    result_error: str | None
    exited_from_park: bool
    active_prompt: str
    active_mode: MessageDeliveryMode | None


async def run_agy_headless_turn_loop(runtime: AntigravityAgentRuntime) -> None:
    """Drain queued and steered workflow turns via a sticky warm `StickyNdjsonProcess` (`agy --no-server`).

    Headless turn loop:
        select `queue` or `steers` --> `build_agy_headless_command` (`--conversation=<id>` if bound)
            --> `StickyNdjsonProcess.spawn` (0 PTYs, bounded 8 KiB stderr ring buffer)
            --> stream NDJSON (`init`, `step_update`, `result`) & park at 0 CPU on warm `stdin`
            --> `StickyNdjsonProcess.shutdown` when respawn/shutdown needed
            --> settle `workflow_turn_active` once queues drain (or latch `runtime.failure`)
    """
    current_task = asyncio.current_task()
    cancelled = False
    try:
        while not runtime.closed:
            async with runtime.changed:
                if runtime.failure is not None or (
                    not runtime.has_ready_steers and not runtime.queue
                ):
                    runtime.pending_delivery = None
                    runtime.awaiting_turn_start = False
                    runtime.awaiting_start_deadline = None
                    runtime.active_turn = False
                    runtime.workflow_turn_active = False
                    runtime.completed_step_cancelled = False
                    runtime.headless_steer_preempted = False
                    runtime.headless_awaiting_background = False
                    if runtime.headless_runner_task is current_task:
                        runtime.headless_runner_task = None
                    runtime.changed.notify_all()
                    return
                dispatched_mode: MessageDeliveryMode = "queue" if runtime.queue else "steer"
                prompt = runtime.begin_prompt(dispatched_mode)
                _begin_agy_turn_state_locked(runtime)

            executable = runtime.headless_executable or await runtime.ensure_installed()
            runtime.headless_executable = executable
            command, env, stdin_payload = await asyncio.to_thread(
                build_agy_headless_command,
                runtime,
                executable,
                prompt,
            )
            runtime.active_process_started_wall = time.time()
            daemon = await StickyNdjsonProcess.spawn(
                command,
                cwd=runtime.effective_working_directory(),
                env=env,
            )
            outcome = _HeadlessStreamOutcome(
                result_error=None,
                exited_from_park=False,
                active_prompt=prompt,
                active_mode=dispatched_mode,
            )
            body_aborted = False
            try:
                merged_steer_ids: set[int] = set()
                async with runtime.changed:
                    runtime.headless_process = daemon.process
                    runtime.headless_job = daemon.job
                    if runtime.headless_steer_preempted:
                        runtime.headless_steer_preempted = False
                        if runtime.steers:
                            if dispatched_mode == "queue":
                                merged_steer_ids = {id(entry) for entry in runtime.steers}
                                steered_notes = "\n\n".join(
                                    entry["message"]
                                    for entry in runtime.steers
                                    if entry.get("message")
                                )
                                if steered_notes:
                                    prompt = f"{prompt}\n\n{steered_notes}"
                                    stdin_payload = format_agy_stream_user_input(
                                        sanitize_composer_prompt(prompt)
                                    )
                            else:
                                runtime.coalesce_steers_for_preempt()
                                if runtime.steers:
                                    prompt = str(runtime.steers[0].get("message") or prompt)
                                    stdin_payload = format_agy_stream_user_input(
                                        sanitize_composer_prompt(prompt)
                                    )
                    runtime.changed.notify_all()
                outcome = _HeadlessStreamOutcome(
                    result_error=None,
                    exited_from_park=False,
                    active_prompt=prompt,
                    active_mode=dispatched_mode,
                )
                try:
                    await daemon.write_line(
                        stdin_payload, timeout=HEADLESS_STDIN_WRITE_TIMEOUT_SECONDS
                    )
                    if merged_steer_ids:
                        async with runtime.changed:
                            accepted_entries = [
                                entry for entry in runtime.steers if id(entry) in merged_steer_ids
                            ]
                            remaining_steers = [
                                entry
                                for entry in runtime.steers
                                if id(entry) not in merged_steer_ids
                            ]
                            runtime.steers.clear()
                            runtime.steers.extend(remaining_steers)
                            runtime._emit_steer_accepted(accepted_entries)
                except (BrokenPipeError, ConnectionResetError, OSError, TimeoutError):
                    daemon.close_stdin()
                outcome = await _consume_agy_stdout(
                    runtime,
                    daemon,
                    initial_prompt=prompt,
                    initial_mode=dispatched_mode,
                )
            except BaseException:
                body_aborted = True
                raise
            finally:
                cleanup_cancelled = False
                try:
                    await daemon.shutdown(
                        body_aborted=body_aborted,
                        leader_exit_timeout=HEADLESS_LEADER_EXIT_TIMEOUT_SECONDS,
                        stderr_drain_timeout=HEADLESS_STDERR_DRAIN_TIMEOUT_SECONDS,
                        wait_timeout=HEADLESS_PROCESS_WAIT_TIMEOUT_SECONDS,
                    )
                except asyncio.CancelledError:
                    cleanup_cancelled = True
                runtime.headless_process = None
                runtime.headless_job = None
                runtime.headless_in_flight_steps.clear()
                runtime.headless_awaiting_background = False
                runtime.subagents.clear_pending_spawns()
                if not cleanup_cancelled:
                    try:
                        await asyncio.to_thread(runtime.sync_owned_conversations)
                    except asyncio.CancelledError:
                        cleanup_cancelled = True
                if cleanup_cancelled:
                    raise asyncio.CancelledError

            rc = daemon.returncode if daemon.returncode is not None else -1
            invalidate_auth = False
            async with runtime.changed:
                runtime.active_turn = False
                was_cancelled = runtime.completed_step_cancelled or runtime.headless_steer_preempted
                was_steer_preempted = runtime.headless_steer_preempted
                stop_error = runtime.pop_headless_stop_error()
                runtime.completed_step_cancelled = False
                runtime.headless_steer_preempted = False
                runtime.headless_awaiting_background = False
                if (
                    not outcome.exited_from_park
                    and was_steer_preempted
                    and runtime.pending_delivery is not None
                ):
                    if outcome.active_mode == "queue":
                        merged_entries = list(runtime.steers)
                        steered_notes = "\n\n".join(
                            entry["message"] for entry in merged_entries if entry.get("message")
                        )
                        runtime.clear_steers()
                        runtime._emit_steer_accepted(merged_entries)
                        runtime.pending_delivery = None
                        runtime.queue.appendleft(
                            f"{outcome.active_prompt}\n\n{steered_notes}"
                            if steered_notes
                            else outcome.active_prompt
                        )
                    else:
                        runtime.pending_delivery = None
                if not outcome.exited_from_park and not was_cancelled and not runtime.closed:
                    if outcome.result_error:
                        runtime.failure = outcome.result_error
                    elif stop_error:
                        runtime.failure = stop_error
                    elif rc != 0:
                        err_tail = daemon.stderr_tail(max_chars=800)
                        runtime.failure = (
                            f"Antigravity headless turn failed: {err_tail}"
                            if err_tail
                            else f"Antigravity headless turn exited with status {rc}"
                        )
                    elif runtime.pending_delivery is not None:
                        runtime.failure = "Antigravity exited before starting the turn."
                    if is_agy_session_auth_error(runtime.failure):
                        invalidate_auth = True
                if runtime.failure is not None or (
                    not runtime.has_ready_steers and not runtime.queue
                ):
                    runtime.workflow_turn_active = False
                runtime.changed.notify_all()
            if invalidate_auth:
                await asyncio.to_thread(
                    invalidate_agy_headless_auth,
                    executable,
                    environment=env,
                )
                runtime.notify_auth_required(True)
            if runtime.on_model_selection_changed is not None:
                runtime.on_model_selection_changed()
    except asyncio.CancelledError:
        cancelled = True
        async with runtime.changed:
            runtime.pending_delivery = None
            runtime.awaiting_turn_start = False
            runtime.awaiting_start_deadline = None
            runtime.active_turn = False
            runtime.workflow_turn_active = False
            runtime.completed_step_cancelled = False
            runtime.headless_steer_preempted = False
            runtime.headless_awaiting_background = False
            runtime.headless_stop_error = None
            runtime.headless_in_flight_steps.clear()
            runtime.subagents.clear_pending_spawns()
            runtime.changed.notify_all()
        raise
    except Exception as error:
        await asyncio.to_thread(runtime.sync_owned_conversations)
        async with runtime.changed:
            if not runtime.closed and runtime.failure is None:
                runtime.failure = str(error) or type(error).__name__
            runtime.awaiting_turn_start = False
            runtime.awaiting_start_deadline = None
            runtime.active_turn = False
            runtime.workflow_turn_active = False
            runtime.completed_step_cancelled = False
            runtime.headless_steer_preempted = False
            runtime.headless_awaiting_background = False
            runtime.headless_stop_error = None
            runtime.changed.notify_all()
        if runtime.on_model_selection_changed is not None:
            runtime.on_model_selection_changed()
    finally:
        async with runtime.changed:
            if runtime.headless_runner_task is current_task:
                runtime.headless_runner_task = None
                runtime.pending_delivery = None
                if (
                    not cancelled
                    and not runtime.closed
                    and runtime.headless_active
                    and runtime.failure is None
                    and (runtime.queue or runtime.has_ready_steers)
                ):
                    runtime.awaiting_turn_start = True
                    runtime.awaiting_start_deadline = (
                        time.monotonic() + runtime.START_ACK_TIMEOUT_SECONDS
                    )
                    runtime.headless_runner_task = asyncio.create_task(
                        run_agy_headless_turn_loop(runtime)
                    )
            runtime.changed.notify_all()


async def stop_agy_headless_turn(runtime: AntigravityAgentRuntime) -> None:
    """Cancel any active headless `agy` turn runner and reap its subprocess tree."""
    task, runtime.headless_runner_task = runtime.headless_runner_task, None
    process, runtime.headless_process = runtime.headless_process, None
    job, runtime.headless_job = runtime.headless_job, None
    await stop_headless_runner(task, process, job)
    await asyncio.to_thread(runtime.sync_owned_conversations)
    async with runtime.changed:
        runtime.headless_in_flight_steps.clear()
        runtime.headless_steer_preempted = False
        runtime.headless_awaiting_background = False
        runtime.headless_stop_error = None
        runtime.subagents.clear_pending_spawns()
        if runtime.headless_active:
            runtime.queue.clear()
            runtime.awaiting_turn_start = False
            runtime.awaiting_start_deadline = None
            runtime.active_turn = False
            runtime.workflow_turn_active = False
            runtime.completed_step_cancelled = False
            runtime.changed.notify_all()


def build_agy_headless_command(
    runtime: AntigravityAgentRuntime,
    executable: Path,
    prompt: str,
) -> tuple[list[str], dict[str, str], str]:
    """Build `agy --input-format stream-json --output-format stream-json`, env, and `stdin` payload."""
    conv_id = runtime.native_session_id()
    agents_root = runtime.member_workspace / ".agents"
    role_rule_path = agents_root / "rules" / "forersi-role.md"
    frozen_rule_bytes: bytes | None = None
    if conv_id and role_rule_path.is_file():
        with suppress(OSError):
            frozen_rule_bytes = role_rule_path.read_bytes()

    workspace_materialized = (
        bool(conv_id)
        and agents_root.is_dir()
        and (agents_root / "hooks.json").is_file()
        and runtime.settings_file.is_file()
        and runtime.skill_directories == runtime.launched_skill_directories
        and not runtime.profile_reload_pending
        and not runtime.config_restart_pending
    )
    if workspace_materialized:
        has_mounted_skills = (
            bool(runtime.skill_directories) and (agents_root / "skills.json").is_file()
        )
    else:
        has_mounted_skills = runtime.prepare_member_customizations(
            system_prompt=runtime.effective_system_prompt()
        )
        if frozen_rule_bytes is not None:
            current_bytes: bytes | None = None
            with suppress(OSError):
                if role_rule_path.is_file():
                    current_bytes = role_rule_path.read_bytes()
            if current_bytes != frozen_rule_bytes:
                with suppress(OSError):
                    write_private_text(
                        role_rule_path,
                        frozen_rule_bytes.decode("utf-8", errors="replace"),
                    )
    runtime.sync_member_mcp_config()
    runtime.launched_directories = runtime.accessible_directories()
    runtime.launched_skill_directories = runtime.skill_directories
    runtime.launched_auto_compact_tokens = runtime.agent_config.auto_compact_tokens
    runtime.acknowledge_profile_reload()
    safe_prompt = sanitize_composer_prompt(prompt)
    add_dir_args: list[str] = []
    for directory in dict.fromkeys(
        (
            *runtime.accessible_directories(),
            runtime.agent_working_directory,
            runtime.member_workspace.resolve(),
        )
    ):
        add_dir_args.extend(["--add-dir", str(directory)])
    command = [
        str(executable),
        "--no-server",
        *([f"--conversation={conv_id}"] if conv_id else []),
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--dangerously-skip-permissions",
        *([] if has_mounted_skills else ["--disable-slash-commands"]),
        *add_dir_args,
        "--settings",
        str(runtime.settings_file.resolve()),
        *resolve_agy_model_args(runtime.agent_config.model, runtime.agent_config.effort),
    ]
    env = runtime.agy_environment(
        model=runtime.agent_config.model,
        auto_compact_tokens=runtime.agent_config.auto_compact_tokens,
    )
    for env_key, env_value in runtime.launch_environment().items():
        if env_value is None:
            env.pop(env_key, None)
        else:
            env[env_key] = env_value
    apply_loopback_no_proxy(env)
    if os.name == "nt" and (runner_dir := env.get(RUNNER_DIR_ENV, "").strip()):
        current_path = env.get("PATH", "")
        existing = {os.path.normcase(entry) for entry in current_path.split(os.pathsep) if entry}
        if os.path.normcase(runner_dir) not in existing:
            env["PATH"] = f"{runner_dir}{os.pathsep}{current_path}" if current_path else runner_dir
    return command, env, format_agy_stream_user_input(safe_prompt)


def _begin_agy_turn_state_locked(runtime: AntigravityAgentRuntime) -> None:
    runtime.active_turn = True
    runtime.workflow_turn_active = True
    runtime.awaiting_turn_start = True
    runtime.awaiting_start_deadline = time.monotonic() + runtime.START_ACK_TIMEOUT_SECONDS
    runtime.completed_step_cancelled = False
    runtime.headless_steer_preempted = False
    runtime.headless_awaiting_background = False
    runtime.headless_stop_error = None
    runtime.headless_in_flight_steps.clear()
    runtime._observed_headless_tool_keys.clear()
    runtime.changed.notify_all()


async def _handle_headless_turn_result_stdin(
    runtime: AntigravityAgentRuntime,
    daemon: StickyNdjsonProcess,
    *,
    result_error: str | None,
) -> _ParkWakeResult:
    if (
        result_error
        or runtime.headless_stop_error
        or runtime.closed
        or not runtime.headless_active
        or runtime.completed_step_cancelled
        or runtime.headless_steer_preempted
        or not daemon.stdin_open()
    ):
        daemon.close_stdin()
        return _ParkWakeResult(continued=False, exited_from_park=False)

    merged_steer = ""
    async with runtime.changed:
        if runtime.has_ready_steers:
            if runtime.coalesce_steers_for_preempt() or runtime.steers:
                merged_steer = str(runtime.steers[0].get("message") or "").strip()
            if merged_steer:
                runtime.begin_prompt("steer")
                runtime.awaiting_turn_start = True
                runtime.awaiting_start_deadline = (
                    time.monotonic() + runtime.START_ACK_TIMEOUT_SECONDS
                )
                runtime.headless_stop_error = None
                runtime.headless_awaiting_background = False
                runtime.headless_in_flight_steps.clear()
                runtime._observed_headless_tool_keys.clear()
                runtime.changed.notify_all()
            else:
                runtime.clear_steers()
                runtime.changed.notify_all()
    if merged_steer:
        steer_payload = format_agy_stream_user_input(sanitize_composer_prompt(merged_steer))
        try:
            await daemon.write_line(steer_payload, timeout=HEADLESS_STDIN_WRITE_TIMEOUT_SECONDS)
            return _ParkWakeResult(
                continued=True,
                exited_from_park=False,
                dispatched_prompt=merged_steer,
                dispatched_mode="steer",
            )
        except (BrokenPipeError, ConnectionResetError, OSError, TimeoutError):
            await asyncio.to_thread(runtime.sync_owned_conversations)
            async with runtime.changed:
                runtime.pending_delivery = None
                runtime.awaiting_turn_start = False
                runtime.awaiting_start_deadline = None
                runtime.active_turn = False
                runtime.changed.notify_all()
            daemon.close_stdin()
            return _ParkWakeResult(continued=False, exited_from_park=True)

    await asyncio.to_thread(runtime.sync_owned_conversations)
    async with runtime.changed:
        runtime.active_turn = False
        runtime.pending_delivery = None
        runtime.awaiting_turn_start = False
        runtime.awaiting_start_deadline = None
        runtime.headless_awaiting_background = False
        runtime.headless_in_flight_steps.clear()
        runtime.subagents.clear_pending_spawns()
        if not runtime.queue and not runtime.has_ready_steers:
            runtime.workflow_turn_active = False
        runtime.changed.notify_all()
    if runtime.on_model_selection_changed is not None:
        runtime.on_model_selection_changed()

    while True:
        runtime.sync_profile_reload_if_needed()
        next_prompt: str | None = None
        next_mode: MessageDeliveryMode | None = None
        wait_needed = False
        async with runtime.changed:
            if (
                runtime.closed
                or not runtime.headless_active
                or runtime.failure is not None
                or runtime.config_restart_pending
                or runtime.profile_reload_pending
                or runtime.completed_step_cancelled
                or runtime.headless_steer_preempted
                or not daemon.stdin_open()
            ):
                daemon.close_stdin()
                return _ParkWakeResult(continued=False, exited_from_park=True)
            if runtime.queue or runtime.has_ready_steers:
                next_mode = "queue" if runtime.queue else "steer"
                if next_mode == "steer":
                    runtime.coalesce_steers_for_preempt()
                next_prompt = runtime.begin_prompt(next_mode)
                _begin_agy_turn_state_locked(runtime)
                runtime.active_process_started_wall = time.time()
            else:
                wait_needed = True

        if wait_needed:
            await daemon.park_until_change(
                runtime.changed,
                lambda: (
                    runtime.closed
                    or not runtime.headless_active
                    or runtime.failure is not None
                    or runtime.config_restart_pending
                    or runtime.profile_reload_pending
                    or runtime.completed_step_cancelled
                    or runtime.headless_steer_preempted
                    or bool(runtime.queue)
                    or runtime.has_ready_steers
                ),
            )
            continue
        if next_prompt is not None:
            payload = format_agy_stream_user_input(sanitize_composer_prompt(next_prompt))
            try:
                await daemon.write_line(payload, timeout=HEADLESS_STDIN_WRITE_TIMEOUT_SECONDS)
                return _ParkWakeResult(
                    continued=True,
                    exited_from_park=False,
                    dispatched_prompt=next_prompt,
                    dispatched_mode=next_mode,
                )
            except (BrokenPipeError, ConnectionResetError, OSError, TimeoutError):
                async with runtime.changed:
                    if next_mode == "queue":
                        runtime.queue.appendleft(next_prompt)
                    runtime.pending_delivery = None
                    runtime.active_turn = False
                    runtime.changed.notify_all()
                daemon.close_stdin()
                return _ParkWakeResult(continued=False, exited_from_park=True)


def _is_result_stream_line(raw_line: str) -> bool:
    stripped = raw_line.strip()
    if not stripped.startswith("{") or '"result"' not in stripped:
        return False
    try:
        event = json.loads(stripped)
    except ValueError:
        return False
    return isinstance(event, dict) and event.get("event") == "result"


async def _consume_agy_stdout(
    runtime: AntigravityAgentRuntime,
    daemon: StickyNdjsonProcess,
    *,
    initial_prompt: str,
    initial_mode: MessageDeliveryMode | None,
) -> _HeadlessStreamOutcome:
    result_error: str | None = None
    active_prompt = initial_prompt
    active_mode = initial_mode
    last_stdout_mono = time.monotonic()
    post_exit_seen_mono: float | None = None

    def _poll_timeout() -> float:
        return (
            min(HEADLESS_STREAM_POLL_INTERVAL_SECONDS, 5.0)
            if runtime.step_completed
            else HEADLESS_STREAM_POLL_INTERVAL_SECONDS
        )

    async def _on_timeout() -> bool:
        nonlocal post_exit_seen_mono
        now = time.monotonic()
        latest_activity = max(last_stdout_mono, runtime.last_stream_activity_at or 0.0)
        if runtime.step_completed:
            if post_exit_seen_mono is None:
                post_exit_seen_mono = now
            if (now - max(post_exit_seen_mono, latest_activity)) >= (
                HEADLESS_POST_EXIT_LINGER_SECONDS
            ):
                async with runtime.changed:
                    runtime.completed_step_cancelled = True
                    runtime.changed.notify_all()
                daemon.close_stdin()
                return False
            return True
        post_exit_seen_mono = None
        return True

    async for raw_line in daemon.iter_lines(
        poll_timeout_fn=_poll_timeout,
        on_poll_timeout=_on_timeout,
    ):
        last_stdout_mono = time.monotonic()
        err = await apply_agy_headless_stream_line(runtime, raw_line)
        if err:
            result_error = err
        if _is_result_stream_line(raw_line):
            wake = await _handle_headless_turn_result_stdin(
                runtime,
                daemon,
                result_error=result_error,
            )
            if wake.continued:
                last_stdout_mono = time.monotonic()
                post_exit_seen_mono = None
                runtime.record_stream_activity(assistant_output=False)
                if wake.dispatched_prompt is not None:
                    active_prompt = wake.dispatched_prompt
                    active_mode = wake.dispatched_mode
                result_error = None
                continue
            return _HeadlessStreamOutcome(
                result_error=result_error,
                exited_from_park=wake.exited_from_park,
                active_prompt=active_prompt,
                active_mode=active_mode,
            )
    return _HeadlessStreamOutcome(
        result_error=result_error,
        exited_from_park=False,
        active_prompt=active_prompt,
        active_mode=active_mode,
    )


async def apply_agy_headless_stream_line(
    runtime: AntigravityAgentRuntime,
    raw_line: str,
) -> str | None:
    """Update conversation binding, model selection, stream activity, and tool state from one event."""
    stripped = raw_line.strip()
    if not stripped.startswith("{"):
        return None
    try:
        event = json.loads(stripped)
    except ValueError:
        return None
    if not isinstance(event, dict):
        return None

    await bind_stream_conversation_id(runtime, event.get("conversation_id"))
    kind = event.get("event")
    if kind == "init":
        async with runtime.changed:
            runtime.headless_stop_error = None
            runtime.headless_awaiting_background = False
            runtime.acknowledge_turn_start()
            runtime.changed.notify_all()
        init_obj = event.get("init")
        if isinstance(init_obj, dict) and isinstance(model := init_obj.get("model"), str) and model:
            runtime.record_model_selection(model, runtime.agent_config.effort)
        runtime.record_stream_activity(assistant_output=False)
        return None

    if kind == "step_update":
        step = event.get("step_update")
        if not isinstance(step, dict):
            return None
        if runtime.pending_delivery is not None or runtime.awaiting_turn_start:
            async with runtime.changed:
                if runtime.pending_delivery is not None or runtime.awaiting_turn_start:
                    runtime.acknowledge_turn_start()
                    runtime.changed.notify_all()
        step_conv_id = step.get("conversation_id")
        if step_conv_id and step_conv_id != event.get("conversation_id"):
            await bind_stream_conversation_id(runtime, step_conv_id)
        step_type = str(step.get("step_type") or "")
        state = str(step.get("state") or "").upper()
        if step_type in {"tool", "subagent"} or "subagent_info" in step:
            step_key = str(
                step["step_index"]
                if "step_index" in step
                else (step.get("tool_name") or step_type or "tool")
            )
            if step_key not in runtime._observed_headless_tool_keys:
                runtime._observed_headless_tool_keys.add(step_key)
                raw_tool_name = str(step.get("tool_name") or "").strip()
                fallback_name = (
                    step_type or ("subagent" if "subagent_info" in step else "")
                ).strip()
                runtime.record_tool_call(raw_tool_name or fallback_name or None)
            if state == "ACTIVE":
                runtime.headless_in_flight_steps.add(step_key)
            else:
                runtime.headless_in_flight_steps.discard(step_key)
            runtime.record_stream_activity(assistant_output=False)
        else:
            if step_type.lower() == "checkpoint" and state in {"DONE", "COMPLETED", "SUCCESS"}:
                checkpoint_key = str(
                    step["step_index"]
                    if "step_index" in step
                    else (step.get("id") or step.get("created_at") or "checkpoint")
                )
                if checkpoint_key not in runtime._seen_headless_checkpoint_keys:
                    runtime._seen_headless_checkpoint_keys.add(checkpoint_key)
                    runtime.notify_compaction_completed()
            runtime.record_stream_activity(assistant_output=(step_type == "agent_response"))
        return None

    if kind == "result":
        res = event.get("result")
        if not isinstance(res, dict):
            return None
        await bind_stream_conversation_id(runtime, res.get("conversation_id"))
        if runtime.pending_delivery is not None or runtime.awaiting_turn_start:
            async with runtime.changed:
                if runtime.pending_delivery is not None or runtime.awaiting_turn_start:
                    runtime.acknowledge_turn_start()
                    runtime.changed.notify_all()
        runtime.headless_in_flight_steps.clear()
        runtime.headless_awaiting_background = False
        runtime.record_stream_activity(assistant_output=True)
        status = str(res.get("status") or "").strip().upper()
        if res.get("is_error") is True or (status and status != "SUCCESS") or res.get("error"):
            return str(
                res.get("error")
                or res.get("response")
                or f"Antigravity headless turn ended: {status or 'ERROR'}"
            ).strip()
    return None


async def bind_stream_conversation_id(runtime: AntigravityAgentRuntime, raw_id: object) -> None:
    """Persist and own a newly reported `conversation_id` UUID from `stream-json` off-loop."""
    sync_plan = runtime.register_conversation_id(raw_id)
    if sync_plan is None:
        return
    normalized_id, id_changed, in_flight = sync_plan
    has_owned = await asyncio.to_thread(
        runtime.finish_conversation_sync,
        normalized_id,
        write_id_file=id_changed,
        in_flight=in_flight,
    )
    runtime.apply_conversation_sync_result(
        normalized_id,
        id_changed=id_changed,
        has_owned_transcript=has_owned,
    )
