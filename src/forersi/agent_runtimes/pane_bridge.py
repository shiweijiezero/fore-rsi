# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Orthogonal terminal-pane bridge for mounting, launching, and tracking native CLI panes."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import time
from collections.abc import Sequence
from contextlib import suppress
from typing import TYPE_CHECKING, TypeIs
from urllib.parse import quote, unquote

from loguru import logger

from forersi.agent_runtimes.isolation import loopback_no_proxy_overrides
from forersi.agent_runtimes.lifecycle.pane_activation import get_pane_activation_manager
from forersi.sessions.location import CONTEXT_SCOPE_ROOT_ENV
from forersi.utils.terminal import (
    DEFAULT_TERMINAL_RPC_TIMEOUT_SECONDS,
    PaneLocation,
    call_terminal_rpc,
    ensure_terminal_pane,
    remove_terminal_pane,
    report_terminal_metadata,
    run_terminal,
)

if TYPE_CHECKING:
    from forersi.agent_runtimes.base_runtime import AgentRuntime

__all__ = [
    "AGENT_STATE_METADATA_KEY",
    "AGENT_WAIT_TARGET_METADATA_KEY",
    "PaneBridge",
    "member_pane_key",
    "parse_member_pane_key",
]

AGENT_STATE_METADATA_KEY = "forersi_state"
AGENT_WAIT_TARGET_METADATA_KEY = "forersi_wait_target"


def member_pane_key(workgroup_name: str, agent_name: str) -> str:
    return f"forersi.agent/{quote(workgroup_name, safe='')}/{quote(agent_name, safe='')}"


def parse_member_pane_key(pane_key: str) -> tuple[str, str] | None:
    if not pane_key.startswith("forersi.agent/"):
        return None
    raw_group, sep, raw_agent = pane_key.removeprefix("forersi.agent/").partition("/")
    if not sep or not raw_group or not raw_agent or "/" in raw_agent:
        return None
    return (unquote(raw_group), unquote(raw_agent))


class PaneBridge:
    """Coordinate terminal pane creation, dormant transcript sync, and sidebar metadata."""

    def __init__(self, runtime: AgentRuntime) -> None:
        self._runtime = runtime

    def _pane_metadata(self, state: str) -> dict[str, str]:
        from forersi.agent_runtimes.usage.saved_transcript import workgroup_order

        rt = self._runtime
        wait = rt.current_pane_wait_target if state in ("waiting", "queued", "sleeping") else ""
        meta: dict[str, str] = {
            "forersi_group": rt.workgroup_name,
            "forersi_group_order": workgroup_order(rt.workgroup_name),
            "forersi_member": rt.agent_name,
            AGENT_STATE_METADATA_KEY: state,
            AGENT_WAIT_TARGET_METADATA_KEY: wait,
        }
        if rt.inner_session_name:
            meta["forersi_inner_session"] = rt.inner_session_name
        return meta

    def _matches_owned_agent(self, agent: object, target: str) -> TypeIs[dict[str, object]]:
        return (
            isinstance(agent, dict)
            and agent.get("terminal_id") == target == agent.get("name")
            and agent.get("agent") == self._runtime.harness_name
        )

    async def _rpc_or_cli(
        self,
        method: str,
        params: dict[str, object],
        cli_args: Sequence[str],
        *,
        timeout: float | None = None,
    ) -> dict[str, object]:
        rt = self._runtime
        rpc_res = await call_terminal_rpc(rt.terminal_session_name, method, params, timeout=timeout)
        if rpc_res is not None:
            return rpc_res
        res = await run_terminal(
            list(cli_args), rt.terminal_session_name, capture_output=True, timeout=timeout
        )
        if not res.stdout.strip():
            return {}
        loaded = json.loads(res.stdout)
        return loaded.get("result", {}) if isinstance(loaded, dict) else {}

    async def focus_pane(self, target: str) -> None:
        await self._rpc_or_cli("agent.focus", {"target": target}, ["agent", "focus", target])

    async def publish_agent_state_to_pane(
        self,
        state: str,
        *,
        tool_calls: int | None = None,
        wait_target: str | None = None,
        quiescent_states: frozenset[str],
    ) -> None:
        rt = self._runtime
        async with rt.pane_state_lock:
            rt.current_pane_state = state
            if tool_calls is not None:
                rt.desired_pane_tool_calls = max(0, int(tool_calls))
            resolved_wait = (
                (wait_target or "").strip() if state in ("waiting", "queued", "sleeping") else ""
            )
            rt.current_pane_wait_target = resolved_wait
            if state in quiescent_states:
                rt.turn_in_progress = False
            if rt.pane_id is None:
                return
            try:
                await report_terminal_metadata(
                    rt.terminal_session_name,
                    "pane",
                    rt.pane_id,
                    {
                        AGENT_STATE_METADATA_KEY: state,
                        AGENT_WAIT_TARGET_METADATA_KEY: resolved_wait,
                    },
                )
            except (OSError, subprocess.CalledProcessError) as error:
                logger.warning(
                    "Could not publish {} state {} to pane {}: {}",
                    rt.agent_name,
                    state,
                    rt.pane_id,
                    error,
                )
        if state in quiescent_states:
            manager = get_pane_activation_manager(rt.terminal_session_name)
            if rt.is_entry_pane:
                manager.release_turn_permit(rt)
            elif state != "ready":
                manager.notify_member_idle(rt)

    async def latest_operator_input_unix_ms(self) -> int | None:
        rt = self._runtime
        if rt.closed or rt.dormant or rt.headless_active or rt.pane_id is None:
            return None
        with suppress(OSError, RuntimeError, ValueError):
            payload = await call_terminal_rpc(
                rt.terminal_session_name, "pane.get", {"pane_id": rt.pane_id}
            )
            pane = payload.get("pane") if isinstance(payload, dict) else None
            raw_ms = pane.get("last_input_unix_ms") if isinstance(pane, dict) else None
            if isinstance(raw_ms, int) and not isinstance(raw_ms, bool) and raw_ms > 0:
                return raw_ms
        return None

    async def refresh_viewed_headless_pane(self) -> None:
        rt = self._runtime
        while rt.headless_preview_dirty and not rt.closed:
            if (elapsed := time.monotonic() - rt.last_headless_preview_at) < 0.4:
                await asyncio.sleep(0.4 - elapsed)
            if (
                rt.closed
                or not rt.headless_active
                or not rt.turn_in_progress
                or rt.workspace_id is None
                or not get_pane_activation_manager(rt.terminal_session_name).is_pane_viewed(
                    rt.pane_id
                )
            ):
                rt.headless_preview_dirty = False
                return
            rt.headless_preview_dirty = False
            rt.last_headless_preview_at = time.monotonic()
            with suppress(OSError, subprocess.CalledProcessError, RuntimeError, ValueError):
                pane = await self.mount_dormant_pane(
                    rt.workspace_id, initial_state=rt.current_pane_state
                )
                rt.pane_id, rt.terminal_id = pane["pane_id"], pane["terminal_id"]

    async def mount_dormant_pane(
        self, workspace_id: str, *, initial_state: str, force_full_text: bool = False
    ) -> PaneLocation:
        from forersi.agent_runtimes.usage.saved_transcript import (
            member_transcript_signature,
            normalize_transcript_model_label,
            sync_dormant_member_pane,
        )

        rt = self._runtime
        target_steps = max(0, int(rt.desired_pane_tool_calls))
        model_label = normalize_transcript_model_label(*rt.model_selection())
        live_headless = rt.headless_active and rt.turn_in_progress and initial_state == "running"
        manager = get_pane_activation_manager(rt.terminal_session_name)
        full_loaded = manager.is_dormant_text_loaded(rt.pane_id)
        if not full_loaded:
            rt._pushed_dormant_signature = None
        is_viewed = force_full_text or manager.is_pane_viewed(rt.pane_id)
        existing_dormant = (
            rt.pane_id is not None
            and rt.terminal_id is not None
            and (rt.dormant or rt.headless_active)
        )
        desired_sig: tuple[object, ...] | None = None
        if is_viewed:
            tx_sig = await asyncio.to_thread(
                member_transcript_signature, rt.workflow_directory, rt.workgroup_name, rt.agent_name
            )
            desired_sig = (tx_sig, model_label, live_headless, target_steps)
            if existing_dormant and full_loaded and rt._pushed_dormant_signature == desired_sig:
                is_viewed = False

        keep_existing = rt.pane_id is not None and rt._pushed_dormant_signature is not None
        skip_ensure = (
            existing_dormant
            and manager.has_dormant_buffer(rt.pane_id)
            and (keep_existing or rt._pushed_placeholder_live == live_headless)
        )
        pane = await sync_dormant_member_pane(
            rt.terminal_session_name,
            pane_key=rt.pane_key,
            working_directory=rt.effective_working_directory(),
            workspace_id=workspace_id,
            label=rt.pane_label,
            tokens=self._pane_metadata(initial_state),
            session_directory=rt.workflow_directory,
            workgroup_name=rt.workgroup_name,
            agent_name=rt.agent_name,
            model_label=model_label,
            live_headless=live_headless,
            hydrate_full=is_viewed,
            tool_calls=target_steps,
            existing_pane_id=rt.pane_id,
            existing_terminal_id=rt.terminal_id,
            existing_dormant_ready=skip_ensure,
            keep_existing_text=keep_existing,
        )
        if desired_sig is not None:
            rt._pushed_dormant_signature, rt._pushed_placeholder_live = desired_sig, False
        elif not keep_existing:
            rt._pushed_dormant_signature, rt._pushed_placeholder_live = None, live_headless
        buf_state = pane.get("dormant_buffer_state")
        if buf_state in ("stub", "full"):
            manager.mark_dormant_buffer_state(pane["pane_id"], buf_state)
        elif desired_sig is not None:
            manager.mark_dormant_buffer_state(pane["pane_id"], "full")
        elif not keep_existing and not skip_ensure:
            manager.mark_dormant_buffer_state(pane["pane_id"], "stub")
        elif pane.get("created"):
            manager.mark_dormant_buffer_state(pane["pane_id"], None)
        if pane.get("created"):
            rt.failed_pane_id = pane["terminal_id"]
            if desired_sig is None:
                rt._pushed_dormant_signature, rt._pushed_placeholder_live = None, live_headless
        return pane

    async def launch_agent_pane(
        self, workspace_id: str, command: Sequence[str], *, initial_state: str, is_entry: bool
    ) -> PaneLocation:
        from forersi.agent_runtimes.installation import prepend_executable_to_path

        rt = self._runtime
        pane_env: dict[str, str | None] = {
            CONTEXT_SCOPE_ROOT_ENV: str(rt.context_scope_root),
            **rt.launch_environment(),
        }
        if command:
            existing = pane_env.get("PATH")
            augmented = prepend_executable_to_path(
                command[0], existing if isinstance(existing, str) else None
            )
            if augmented and augmented != os.environ.get("PATH", ""):
                pane_env["PATH"] = augmented
        eff_env = dict(os.environ)
        for k, v in pane_env.items():
            if v is None:
                eff_env.pop(k, None)
            else:
                eff_env[k] = v
        pane_env.update(loopback_no_proxy_overrides(eff_env))
        pane = await ensure_terminal_pane(
            rt.terminal_session_name,
            key=rt.pane_key,
            working_directory=rt.effective_working_directory(),
            workspace_id=workspace_id,
            command=command,
            label=rt.pane_label,
            tokens=self._pane_metadata(initial_state),
            environment=pane_env,
        )
        if pane.get("created"):
            rt.failed_pane_id = pane["terminal_id"]

        target = pane["terminal_id"]
        await self._rpc_or_cli(
            "agent.start",
            {
                "name": target,
                "kind": rt.harness_name,
                "pane_id": pane["pane_id"],
                "managed_executable": command[0],
                "args": list(command[1:]),
            },
            [
                "agent",
                "start",
                target,
                "--kind",
                rt.harness_name,
                "--pane",
                pane["pane_id"],
                "--managed-executable",
                command[0],
                "--no-wait",
                "--",
                *command[1:],
            ],
        )
        rt.pane_id, rt.terminal_id = pane["pane_id"], target
        rt.dormant = rt.headless_active = False
        rt._pushed_dormant_signature, rt._pushed_placeholder_live = None, False
        if is_entry and rt.inner_session_name is None:
            await report_terminal_metadata(
                rt.terminal_session_name,
                "workspace",
                pane["workspace_id"],
                {"forersi_entry": target},
            )
        return pane

    async def wait_for_terminal_ready(
        self, pane: PaneLocation, *, is_entry: bool
    ) -> dict[str, object]:
        rt = self._runtime
        target = pane["terminal_id"]
        is_root_entry = is_entry and rt.inner_session_name is None
        wait_params: dict[str, object] = {"target": target, "until_ready": True}
        timeout_args: list[str] = []
        if not is_root_entry:
            wait_params["timeout_ms"] = rt.TERMINAL_READY_TIMEOUT_MS
            timeout_args = ["--timeout", str(rt.TERMINAL_READY_TIMEOUT_MS)]
        rpc_timeout = (
            None
            if is_root_entry
            else max(
                DEFAULT_TERMINAL_RPC_TIMEOUT_SECONDS, (rt.TERMINAL_READY_TIMEOUT_MS / 1000.0) + 5.0
            )
        )
        res = await self._rpc_or_cli(
            "agent.wait",
            wait_params,
            ["agent", "wait", target, "--until-ready", *timeout_args],
            timeout=rpc_timeout,
        )
        raw_agent = res.get("agent")
        if not self._matches_owned_agent(raw_agent, target):
            raise RuntimeError(f"{rt.harness_name} no longer owns pane {pane['pane_id']}.")
        assert isinstance(raw_agent, dict)
        return raw_agent

    async def get_agent(self) -> dict[str, object] | None:
        rt = self._runtime
        if rt.terminal_id is None or rt.dormant or rt.headless_active:
            return None
        try:
            res = await self._rpc_or_cli(
                "agent.get", {"target": rt.terminal_id}, ["agent", "get", rt.terminal_id]
            )
        except subprocess.CalledProcessError:
            return None
        agent = res.get("agent")
        return agent if self._matches_owned_agent(agent, rt.terminal_id) else None

    async def remove_failed_pane(self) -> None:
        rt = self._runtime
        if rt.failed_pane_id is not None:
            await remove_terminal_pane(
                rt.terminal_session_name, key=rt.pane_key, terminal_id=rt.failed_pane_id
            )
            rt.failed_pane_id = None
