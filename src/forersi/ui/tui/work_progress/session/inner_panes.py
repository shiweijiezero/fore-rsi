# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Async terminal multiplexer pane sync for subordinate subworkflows and inner sessions.

All disk I/O runs in `asyncio.to_thread`. Sidebar tokens omit `tool_calls` to keep the sidebar
minimalist and skip empty step-count RPCs for unviewed members.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
from collections.abc import Callable, Coroutine, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from loguru import logger

from forersi.agent_runtimes import base_runtime as _br
from forersi.agent_runtimes.usage import saved_transcript as _st
from forersi.config import UiLanguage, WorkflowConfig
from forersi.sessions.location import read_session_workflow_record
from forersi.ui.tui import coordinator_attach as _ca
from forersi.ui.tui.tui_runner import active_terminal_session_name, inside_forersi_pane
from forersi.ui.tui.work_progress.session.subworkflows import (
    InnerSessionSummary,
    file_stat_signature,
)
from forersi.utils import terminal as _term
from forersi.utils.terminal_focus import (
    TerminalFocusEvent,
    TerminalFocusSubscription,
    get_terminal_focus_hub,
)
from forersi.workflow_runtimes.handoffs import roster as _roster

__all__ = ["InnerSessionPaneRegistry"]

_PANE_ERRS = (OSError, subprocess.CalledProcessError)
_UNSET = object()


def _outer_pane_views_from_snapshot(
    snapshot: Mapping[str, object],
) -> tuple[frozenset[str], dict[str, _ca.OuterPaneView]] | None:
    """Parse `(viewed_pane_ids, panes_by_key)` from a shared `session.snapshot` payload."""
    raw_panes = snapshot.get("panes")
    if not isinstance(raw_panes, list):
        return None
    viewed_ids: set[str] = set()
    rc = snapshot.get("attached_clients")
    clients = (
        int(rc)
        if (isinstance(rc, (int, float, str)) and not isinstance(rc, bool) and rc != "")
        else 0
    )
    rv = snapshot.get("viewed_pane_ids")
    if clients > 0 and isinstance(rv, list):
        viewed_ids = {str(x) for x in rv if x}
    panes_by_key: dict[str, _ca.OuterPaneView] = {}
    for entry in raw_panes:
        if not isinstance(entry, Mapping):
            continue
        mk = str(entry.get("managed_key") or entry.get("key") or "").strip()
        tid = str(entry.get("terminal_id") or "").strip()
        if mk and tid:
            raw_state = entry.get("dormant_buffer_state")
            buf_state: Literal["stub", "full"] | None = (
                raw_state if raw_state in ("stub", "full") else None
            )
            loaded = (
                buf_state == "full"
                if buf_state is not None
                else bool(entry.get("dormant_text_loaded"))
            )
            panes_by_key[mk] = _ca.OuterPaneView(
                pane_id=str(entry.get("pane_id") or "").strip(),
                terminal_id=tid,
                dormant=bool(entry.get("dormant")),
                dormant_text_loaded=loaded,
                dormant_buffer_state=buf_state,
            )
    return frozenset(viewed_ids), panes_by_key


@dataclass(slots=True)
class MountedInnerSessionPanes:
    session_signature: object = None
    pane_terminals: dict[str, str] = field(default_factory=dict)
    member_signatures: dict[tuple[str, str], object] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class _InnerProbe:
    exists: bool
    is_ssh: bool = False
    host_pid: int = 0
    states_sig: tuple[int, int] | None = None
    ckpt_sig: tuple[int, int] | None = None
    caps_sig: tuple[tuple[str, int], ...] = ()
    harnesses_sig: tuple[object, ...] | None = None
    viewed_sigs: Mapping[tuple[str, str], tuple[object, ...]] = field(default_factory=dict)
    inactive_sigs: tuple[tuple[tuple[str, str], tuple[object, ...]], ...] | None = None


class InnerSessionPaneRegistry:
    """Synchronize zero-PTY dormant member panes and on-focus Coordinator attach panes."""

    def __init__(self) -> None:
        self.sessions: dict[str, MountedInnerSessionPanes] = {}
        self.reconciled_server_panes = False
        self._focus_subscription: TerminalFocusSubscription | None = None
        self.sync_lock = asyncio.Lock()
        self.closed = False

    @property
    def has_mounted_panes(self) -> bool:
        return bool(self.sessions)

    async def close(self) -> None:
        self.closed = True
        sub, self._focus_subscription = self._focus_subscription, None
        if sub is not None:
            await sub.aclose()

    def ensure_focus_listener(
        self,
        terminal_session: str,
        on_focus_change: Callable[[], Coroutine[Any, Any, None]],
    ) -> None:
        if self.closed or not callable(on_focus_change):
            return
        if self._focus_subscription is not None and not self._focus_subscription.closed:
            return

        async def _handle_focus(_event: TerminalFocusEvent) -> None:
            if not self.closed:
                await on_focus_change()

        self._focus_subscription = get_terminal_focus_hub(terminal_session).subscribe(
            _handle_focus,
            coalesce=True,
        )

    async def sync(
        self,
        *,
        root_session_directory: Path,
        inner_sessions: Sequence[InnerSessionSummary],
        language: UiLanguage,
        entry_archive_path: Path | None,
        terminal_snapshot: Mapping[str, object] | object | None = _UNSET,
    ) -> None:
        async with self.sync_lock:
            ws_id = os.environ.get("HERDR_WORKSPACE_ID")
            if not inside_forersi_pane() or not ws_id:
                self.reconciled_server_panes = True
                return
            if terminal_snapshot is None:
                # Explicit `None` from a failed `session.snapshot` RPC: skip sync cleanly
                # rather than treating the terminal server as having zero panes.
                return
            sess = active_terminal_session_name(root_session_directory.name)
            cwd = root_session_directory.resolve()
            root_pid, active = await asyncio.to_thread(
                _probe_root_dirs, root_session_directory, inner_sessions
            )
            snap_map = terminal_snapshot if isinstance(terminal_snapshot, Mapping) else None
            if not self.reconciled_server_panes:
                self.reconciled_server_panes = await self._evict_orphans(
                    sess, active, terminal_snapshot=snap_map
                )
            for stale in tuple(self.sessions):
                if stale not in active:
                    for key, tid in self.sessions.pop(stale).pane_terminals.items():
                        with suppress(*_PANE_ERRS):
                            await _term.remove_terminal_pane(sess, key=key, terminal_id=tid)

            parsed_views = (
                _outer_pane_views_from_snapshot(snap_map) if snap_map is not None else None
            )
            if parsed_views is not None:
                viewed_ids, panes = parsed_views
            else:
                viewed_ids, panes = await _ca.query_outer_pane_views(sess)
            env = {"PYTHONPATH": str(entry_archive_path)} if entry_archive_path else None
            is_zh = language == "zh"

            for inner in inner_sessions:
                if inner.name not in active:
                    continue
                pfx = f"forersi.inner.{inner.name}."
                v_keys = tuple(
                    sorted(
                        k for k, p in panes.items() if k.startswith(pfx) and p.pane_id in viewed_ids
                    )
                )
                c_pane = panes.get(f"{pfx}{_br.member_pane_key('global', 'coordinator')}")
                c_live = bool(inner.live and c_pane and c_pane.pane_id in viewed_ids)
                v_mems = [
                    pair
                    for vk in v_keys
                    if (pair := _br.parse_member_pane_key(vk.removeprefix(pfx))) is not None
                    and not (c_live and pair == ("global", "coordinator"))
                ]
                probe = await asyncio.to_thread(
                    _probe_inner, inner.directory, inner.live, v_mems, is_zh
                )
                if not probe.exists:
                    continue
                mounted = self.sessions.setdefault(inner.name, MountedInnerSessionPanes())
                if inner.live and not probe.is_ssh and root_pid > 0 and probe.host_pid == root_pid:
                    for k, pv in panes.items():
                        tid = pv.terminal_id
                        if k.startswith(pfx):
                            mounted.pane_terminals[k] = tid
                    mounted.member_signatures.clear()
                    mounted.session_signature = ("in_process_live", probe.host_pid)
                    continue

                tx_p = (
                    tuple(sorted(probe.viewed_sigs.items())) if inner.live else probe.inactive_sigs
                )
                sig = (
                    str(inner.directory),
                    inner.live,
                    inner.state,
                    c_live,
                    v_keys,
                    probe.states_sig,
                    probe.ckpt_sig,
                    probe.caps_sig,
                    probe.harnesses_sig,
                    language,
                    tx_p,
                )
                c_key = f"{pfx}{_br.member_pane_key('global', 'coordinator')}"
                viewed_dormant_loaded = all(
                    panes[k].dormant_text_loaded
                    for k in v_keys
                    if not (c_live and k == c_key) and panes[k].dormant
                )
                intact = (
                    all(
                        (pv := panes.get(k)) is not None and pv.terminal_id == t
                        for k, t in mounted.pane_terminals.items()
                    )
                    and viewed_dormant_loaded
                )
                if (
                    intact
                    and (c_pane is None or c_pane.dormant == (not c_live))
                    and mounted.session_signature == sig
                ):
                    continue

                saved, roster, existing = await asyncio.to_thread(
                    _load_roster, inner.directory, inner.state, inner.live, probe.is_ssh
                )
                inact = dict(probe.inactive_sigs) if probe.inactive_sigs is not None else {}
                all_ok, active_keys = True, set()

                for wg, ag, state, badge, t_path, tool_calls in roster:
                    is_c = inner.live and wg == "global" and ag == "coordinator"
                    has_tx = (wg, ag) in saved or (bool(t_path) and t_path in existing)
                    if not has_tx and not is_c and state == "retired":
                        continue
                    pkey = f"{pfx}{_br.member_pane_key(wg, ag)}"
                    active_keys.add(pkey)
                    pane = panes.get(pkey)
                    pid = pane.pane_id if pane else ""
                    viewed = bool(pid and pid in viewed_ids)
                    attach, hydrate = bool(is_c and viewed), viewed
                    tx_sig: object = None
                    if hydrate and not attach:
                        pair = (wg, ag)
                        if (vs := probe.viewed_sigs.get(pair)) is not None:
                            tx_sig = vs
                        elif (ins := inact.get(pair)) is not None:
                            tx_sig = ins
                        else:
                            tx_sig = await asyncio.to_thread(
                                _st.member_transcript_signature,
                                inner.directory,
                                wg,
                                ag,
                                is_zh=is_zh,
                            )
                    m_sig = (
                        str(inner.directory),
                        inner.live,
                        is_c,
                        attach,
                        hydrate,
                        state,
                        badge,
                        tool_calls if hydrate else None,
                        language,
                        tx_sig,
                    )
                    dormant_ready = (not viewed) or (pane.dormant_text_loaded if pane else False)
                    mode_ok = (
                        pane is not None
                        and pane.dormant == (not attach)
                        and (attach or dormant_ready)
                    )
                    if mode_ok and mounted.member_signatures.get((wg, ag)) == m_sig:
                        continue
                    toks = {
                        "forersi_inner_session": inner.name,
                        "forersi_group": wg,
                        "forersi_group_order": _st.workgroup_order(wg),
                        "forersi_member": ag,
                        _br.AGENT_STATE_METADATA_KEY: state,
                    }
                    lbl = f"{inner.name}:{wg}/{ag}"
                    try:
                        if attach:
                            cmd = await asyncio.to_thread(
                                _ca.build_coordinator_attach_command,
                                inner.directory,
                                fallback_session_name=inner.name,
                            )
                            loc = await _term.ensure_terminal_pane(
                                sess,
                                key=pkey,
                                working_directory=cwd,
                                workspace_id=ws_id,
                                label=lbl,
                                command=cmd,
                                environment=env,
                                tokens=toks,
                                dormant=False,
                            )
                        else:
                            loc = await _st.sync_dormant_member_pane(
                                sess,
                                pane_key=pkey,
                                working_directory=cwd,
                                workspace_id=ws_id,
                                label=lbl,
                                tokens=toks,
                                session_directory=inner.directory,
                                workgroup_name=wg,
                                agent_name=ag,
                                model_label=badge,
                                live_headless=inner.live and (state == "running" or is_c),
                                hydrate_full=hydrate,
                                tool_calls=tool_calls,
                                existing_pane_id=pid,
                                existing_terminal_id=pane.terminal_id if pane else None,
                                existing_dormant_ready=mode_ok,
                            )
                        mounted.pane_terminals[pkey] = str(loc["terminal_id"])
                        mounted.member_signatures[wg, ag] = m_sig
                    except _PANE_ERRS as err:
                        all_ok = False
                        logger.debug("Skipping inner pane {}/{}/{}: {}", inner.name, wg, ag, err)

                for sk in set(mounted.pane_terminals) - active_keys:
                    if stid := mounted.pane_terminals.pop(sk, ""):
                        with suppress(*_PANE_ERRS):
                            await _term.remove_terminal_pane(sess, key=sk, terminal_id=stid)
                if all_ok:
                    mounted.session_signature = sig

    async def _evict_orphans(
        self,
        sess: str,
        active: set[str],
        *,
        terminal_snapshot: Mapping[str, object] | None = None,
    ) -> bool:
        raw_panes: Sequence[Mapping[str, object]] | None = None
        if terminal_snapshot is not None and isinstance(
            snap_panes := terminal_snapshot.get("panes"), list
        ):
            raw_panes = [p for p in snap_panes if isinstance(p, Mapping)]
        if raw_panes is None:
            raw_panes = await _term.list_terminal_panes(sess)
        if raw_panes is None:
            return False
        for e in raw_panes:
            mk, tid = (
                str(e.get("managed_key") or e.get("key") or ""),
                str(e.get("terminal_id") or ""),
            )
            if not mk.startswith("forersi.inner.") or not tid:
                continue
            toks = e.get("tokens")
            nm = (
                str(toks.get("forersi_inner_session") or "").strip()
                if isinstance(toks, Mapping)
                else ""
            )
            nm = nm or mk.removeprefix("forersi.inner.").split(".forersi.agent/", 1)[0].strip()
            if nm and nm not in active:
                with suppress(*_PANE_ERRS):
                    await _term.remove_terminal_pane(sess, key=mk, terminal_id=tid)
        return True


def _strict_pid(rec: Mapping[str, Any] | None) -> int:
    raw = (rec or {}).get("pid")
    return raw if isinstance(raw, int) and not isinstance(raw, bool) else 0


def _probe_root_dirs(
    root: Path, inner_sessions: Sequence[InnerSessionSummary]
) -> tuple[int, set[str]]:
    return _strict_pid(read_session_workflow_record(root)), {
        s.name for s in inner_sessions if s.directory.is_dir()
    }


def _probe_inner(
    sdir: Path, live: bool, viewed: Sequence[tuple[str, str]], is_zh: bool
) -> _InnerProbe:
    if not sdir.is_dir():
        return _InnerProbe(exists=False)
    rt = sdir / WorkflowConfig.RUNTIME_DIR_NAME
    rec = read_session_workflow_record(sdir) or {}
    caps = tuple(
        sorted(
            (r, -1 if c is None else int(c))
            for r, c in _roster.read_saved_role_quota_caps(sdir).items()
        )
    )
    vs = {
        p: _st.member_transcript_signature(sdir, p[0], p[1], is_zh=is_zh)
        for p in dict.fromkeys(viewed)
    }
    inact = (
        tuple(
            (p, _st.member_transcript_signature(sdir, p[0], p[1], is_zh=is_zh))
            for p in sorted(_st.discover_saved_members(sdir))
        )
        if not live
        else None
    )
    hdir = rt / WorkflowConfig.HARNESSES_DIR_NAME
    hsigs: list[tuple[str, int, int]] | None = None
    if hdir.is_dir():
        hsigs = []
        with suppress(OSError):
            for sub in sorted(hdir.iterdir()):
                if not sub.is_dir():
                    continue
                for p in (sub, sub / "conversations", sub / "projects" / "agents"):
                    with suppress(OSError):
                        st = p.stat()
                        hsigs.append((str(p.relative_to(hdir)), st.st_mtime_ns, st.st_size))
    return _InnerProbe(
        True,
        bool(str(rec.get("remote_ssh_target") or "").strip()),
        _strict_pid(rec),
        file_stat_signature(rt / "agent_states.json"),
        file_stat_signature(rt / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME / "checkpoint.json"),
        caps,
        tuple(hsigs) if hsigs is not None else None,
        vs,
        inact,
    )


def _load_roster(
    sdir: Path, state: str, live: bool, is_ssh: bool
) -> tuple[set[tuple[str, str]], list[tuple[str, str, str, str, str, int]], set[str]]:
    pairs = _st.discover_saved_members(sdir)
    roster = _roster.resolve_external_session_member_roster(
        sdir, workflow_state=state, session_live=live, saved_pairs=pairs
    )
    return pairs, roster, {r[4] for r in roster if r[4] and not is_ssh and Path(r[4]).is_file()}
