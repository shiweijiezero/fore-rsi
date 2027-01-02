# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""End-to-end contract tests for `sessions/`, CLI lifecycle commands, relocation, and `--ssh` sync."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import shutil
import subprocess
import sys
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Literal

import pytest

from forersi import BaseWorkflow, WorkflowConfig, WorkflowState
from forersi.config import user_state_dir
from forersi.reporting.activity_lanes import extract_session_activity_timeline
from forersi.sessions._remote_bridge import (
    REMOTE_HOST_RESOURCES_RELATIVE_PATH,
    enqueue_remote_control,
)
from forersi.sessions.location import (
    HOST_LOCATION_MARKER_NAME,
    current_host_name,
    is_relocated_session_directory,
)
from forersi.sessions.manager import (
    bind_session_storage,
    read_session_bindings,
)
from forersi.sessions.portability import rebase_relocated_session_directory
from forersi.sessions.remote_mirror import (
    RemoteSessionMirror,
    local_mirror_identity,
    read_next_protocol_frame,
)
from forersi.ui.tui.work_progress.session.resource_status import read_resource_telemetry
from forersi.utils.paths import write_private_text
from forersi.utils.terminal import run_terminal, terminal_attached_clients, terminal_socket_path
from forersi.workflow_runtimes import WorkflowRunner
from forersi.workflow_runtimes.exploration_pool import ExplorationItem, ExplorationPool
from forersi.workflow_runtimes.exploration_pool.task import Task

from .conftest import SANDBOX_ID_ENV, ForersiSandbox, scoped_environment, wait_until_async
from .test_stores_and_git_lineage import build_sample_submission, init_git_repo

__all__ = [
    "test_cli_list_stop_dead_pid_and_delete_prunes_worktrees",
    "test_host_location_marker_o1_relocation_and_rebase",
    "test_orphaned_workflow_runner_exits_without_resurrecting_storage",
    "test_remote_session_mirror_batch_atomic_deltas_and_control_forwarding",
    "test_unlinked_terminal_server_socket_exits_cleanly",
]


def test_cli_list_stop_dead_pid_and_delete_prunes_worktrees(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Reconcile dead host PIDs on `forersi stop` and prune cached worktrees + read-only files on `delete`."""
    session_name = "lifecycle-cli"
    output_dir = isolated_forersi_sandbox.output_dir
    cache_dir = isolated_forersi_sandbox.cache_dir
    session_dir = WorkflowRunner.session_directory(output_dir, session_name)
    runtime_dir = session_dir / "runtime"
    runtime_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    bind_session_storage(session_name, output_dir)

    cached_repo = cache_dir / "repos" / "demo-repo"
    init_git_repo(cached_repo)
    linked_wt = session_dir / "workspaces" / "0-baseline"
    linked_wt.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["git", "-C", str(cached_repo), "worktree", "add", "-q", "--detach", str(linked_wt)],
        check=True,
    )

    readonly_pack = linked_wt / ".git-pack-sim" / "pack.idx"
    write_private_text(readonly_pack, "idx\n")
    readonly_pack.chmod(0o444)
    readonly_pack.parent.chmod(0o555)

    record_file = WorkflowRunner.session_record_path(output_dir, session_name)
    write_private_text(
        record_file,
        json.dumps(
            {
                "session_name": session_name,
                "workflow_name": "task-default",
                "workflow_spec": "task-default",
                "state": "running",
                "pid": 99_999_999,
                "process_created_at": 1.0,
                "cache_dir": str(cache_dir),
            }
        )
        + "\n",
    )

    list_res = isolated_forersi_sandbox.run_cli(["list", "--output-dir", str(output_dir)])
    assert list_res.returncode == 0
    assert session_name in list_res.stdout

    stop_res = isolated_forersi_sandbox.run_cli(
        ["stop", "--session", session_name, "--output-dir", str(output_dir)]
    )
    assert stop_res.returncode == 0
    reconciled = json.loads(record_file.read_text(encoding="utf-8"))
    assert reconciled["state"] == WorkflowState.STOPPED

    del_res = isolated_forersi_sandbox.run_cli(
        ["delete", "--session", session_name, "--output-dir", str(output_dir)]
    )
    assert del_res.returncode == 0
    assert not session_dir.exists()
    assert session_name not in read_session_bindings()
    assert cached_repo.is_dir()

    wt_list = subprocess.run(
        ["git", "-C", str(cached_repo), "worktree", "list", "--porcelain"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert str(session_dir) not in wt_list


@pytest.mark.asyncio
async def test_orphaned_workflow_runner_exits_without_resurrecting_storage(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Self-stop an active `WorkflowRunner` cleanly when its session directory is removed externally."""
    entered = asyncio.Event()

    class AbandonProbeWorkflow(BaseWorkflow):
        workflow_name = "abandon-probe"

        def __init__(
            self,
            config: WorkflowConfig,
            session_directory: Path,
            *,
            cache_directory: Path | None = None,
        ) -> None:
            super().__init__(config, session_directory, cache_directory=cache_directory)
            self.task = Task(self.session_directory)

        async def run_workflow(self, workspace_id: str) -> Literal[WorkflowState.STOPPED] | None:
            _ = workspace_id
            self.task.publish_task(build_sample_submission("Verify orphan self-stop."))
            entered.set()
            await asyncio.sleep(30.0)
            return None

        async def close_workflow(self) -> None:
            self.task.close_submissions()

    session_name = "orphan-session"
    output_dir = isolated_forersi_sandbox.output_dir
    session_dir = WorkflowRunner.session_directory(output_dir, session_name)
    runner = WorkflowRunner(
        AbandonProbeWorkflow,
        WorkflowConfig(workflow_name="abandon-probe"),
        session_name,
        output_dir,
        cache_dir=isolated_forersi_sandbox.cache_dir,
    )
    run_task = asyncio.create_task(runner.run(""))
    await asyncio.wait_for(entered.wait(), timeout=5.0)
    shutil.rmtree(session_dir)
    await asyncio.wait_for(run_task, timeout=5.0)
    assert not session_dir.exists()
    assert runner.workflow.storage_abandoned is True
    assert WorkflowRunner.read_workflow_session(session_dir) is None
    assert not session_dir.exists()


def test_host_location_marker_o1_relocation_and_rebase(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Detect `.host-location.json` moves in O(1) and rebase internal paths onto the new directory."""
    src_dir = isolated_forersi_sandbox.output_dir / "orig-session"
    pool = ExplorationPool(src_dir)
    ws0 = src_dir / "workspaces" / "0-baseline"
    ws0.mkdir(parents=True)
    write_private_text(ws0 / "main.py", "X = 1\n")
    pool.add(
        ExplorationItem(
            name="Baseline",
            description="Initial workspace",
            code_workspace_path=str(ws0),
            status="mature",
        ),
        task_revision_number=1,
    )
    runtime_dir = src_dir / "runtime"
    runtime_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    write_private_text(
        runtime_dir / "workflow.json",
        json.dumps(
            {"session_name": "orig-session", "workflow_name": "task-default", "state": "stopped"}
        )
        + "\n",
    )
    write_private_text(
        runtime_dir / HOST_LOCATION_MARKER_NAME,
        json.dumps({"host_location": f"{current_host_name()}:{src_dir.resolve()}"}) + "\n",
    )
    assert is_relocated_session_directory(src_dir) is False

    moved_dir = isolated_forersi_sandbox.output_dir / "moved-session"
    shutil.move(str(src_dir), str(moved_dir))
    assert is_relocated_session_directory(moved_dir) is True

    rebase_relocated_session_directory(
        moved_dir,
        output_dir=isolated_forersi_sandbox.output_dir,
        cache_dir=isolated_forersi_sandbox.cache_dir,
    )
    assert is_relocated_session_directory(moved_dir) is False
    rebased_item = ExplorationPool(moved_dir).get("0")
    assert rebased_item.code_workspace_path == str(
        (moved_dir / "workspaces" / "0-baseline").resolve()
    )


@pytest.mark.asyncio
async def test_remote_session_mirror_batch_atomic_deltas_and_control_forwarding(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Sync live `_remote_bridge.py` snapshots/deltas over stdio and forward controls end-to-end."""
    remote_outputs = isolated_forersi_sandbox.root / "remote_outputs"
    remote_session = remote_outputs / "remote-exp"
    remote_runtime = remote_session / "runtime"
    remote_runtime.mkdir(mode=0o700, parents=True, exist_ok=True)
    ExplorationPool(remote_session).add(
        ExplorationItem(name="Remote Baseline", description="SQLite online backup check"),
        task_revision_number=1,
    )
    write_private_text(remote_session / "report.md", "# Mirrored Report\n")
    write_private_text(
        remote_runtime / "workflow.json",
        json.dumps(
            {
                "session_name": "remote-exp",
                "workflow_name": "rsi-default",
                "state": "running",
                "pid": os.getpid(),
            }
        )
        + "\n",
    )
    write_private_text(
        remote_runtime / "task" / "elapsed.json",
        '{"elapsed_seconds": 300.0}\n',
    )
    write_private_text(
        remote_runtime / "task" / "stop.json",
        '{"cause":"budget","reason":"Budget exhausted","revision_number":0,"evidence":null}\n',
    )
    write_private_text(
        remote_runtime / "activity.jsonl",
        '{"workgroup":"supervisor","agent":"supervisor","role":"Supervisor","kind":"supervising","step":"diagnose","node_ids":["1"],"start_seconds":10.0,"end_seconds":90.0}\n',
    )
    write_private_text(
        remote_runtime / "workflow" / "checkpoint.json",
        json.dumps(
            {
                "managed_inner_sessions": ["remote-exp-inner-r1"],
                "active_inner_session": "remote-exp-inner-r1",
            }
        )
        + "\n",
    )
    inner_remote = remote_outputs / "remote-exp-inner-r1"
    inner_runtime = inner_remote / "runtime"
    inner_runtime.mkdir(mode=0o700, parents=True, exist_ok=True)
    write_private_text(
        inner_runtime / "workflow.json",
        json.dumps(
            {
                "session_name": "remote-exp-inner-r1",
                "workflow_name": "task-default",
                "state": "running",
                "pid": os.getpid(),
            }
        )
        + "\n",
    )
    write_private_text(
        inner_runtime / "harnesses" / "pi" / "member-explorers__explorer-1.jsonl",
        '{"type":"message","role":"assistant","text":"inner transcript synced"}\n',
    )
    write_private_text(
        inner_runtime / "task" / "elapsed.json",
        '{"elapsed_seconds": 280.0}\n',
    )
    write_private_text(
        inner_runtime / "task" / "stop.json",
        '{"cause":"budget","reason":"Inner budget exhausted","revision_number":1,"evidence":null}\n',
    )
    large_activity_line = (
        '{"workgroup":"explorer","agent":"explorer-1","role":"Explorer","kind":"working",'
        '"step":"implement","node_ids":["1"],"start_seconds":20.0,"end_seconds":260.0}\n'
    )
    initial_inner_activity = large_activity_line * 15000
    assert len(initial_inner_activity.encode("utf-8")) > 2_200_000
    write_private_text(inner_runtime / "activity.jsonl", initial_inner_activity)

    ssh_shim = isolated_forersi_sandbox.root / "local_ssh_transport.py"
    write_private_text(
        ssh_shim,
        "import subprocess, sys\nraise SystemExit(subprocess.run(sys.argv[2], shell=True).returncode)\n",
    )

    mirror = RemoteSessionMirror(
        "gpu-host",
        "remote-exp",
        remote_output_dir=str(remote_outputs),
    )
    mirror.mirror_directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    write_private_text(mirror.mirror_directory / "runtime" / ".viewer.lock", "lock\n")
    write_private_text(mirror.mirror_directory / "stale.txt", "remove-on-initial\n")
    inner_local_pre, inner_output_pre = local_mirror_identity("gpu-host", "remote-exp-inner-r1")
    inner_pre_dir = inner_output_pre / inner_local_pre
    inner_pre_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    write_private_text(inner_pre_dir / "runtime" / ".viewer.lock", "lock\n")
    write_private_text(inner_pre_dir / "stale_inner.txt", "remove-inner-on-initial\n")

    recorded_root_commands: list[dict[str, Any]] = []
    recorded_inner_commands: list[dict[str, Any]] = []
    mock_servers: list[tuple[asyncio.AbstractServer, Path]] = []
    if os.name != "nt":
        for target_sess, bucket in (
            ("remote-exp", recorded_root_commands),
            ("remote-exp-inner-r1", recorded_inner_commands),
        ):
            sock_path = terminal_socket_path(target_sess)
            sock_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            sock_path.unlink(missing_ok=True)

            async def _handle_rpc(
                reader: asyncio.StreamReader,
                writer: asyncio.StreamWriter,
                out_bucket: list[dict[str, Any]] = bucket,
            ) -> None:
                try:
                    raw_line = await reader.readline()
                    if raw_line:
                        parsed = json.loads(raw_line.decode("utf-8", errors="replace"))
                        out_bucket.append(parsed)
                        reply = (
                            json.dumps(
                                {"id": parsed.get("id"), "result": {"type": "ok"}},
                                separators=(",", ":"),
                            )
                            + "\n"
                        )
                        writer.write(reply.encode("utf-8"))
                        await writer.drain()
                finally:
                    writer.close()
                    await writer.wait_closed()

            server = await asyncio.start_unix_server(_handle_rpc, path=str(sock_path))
            mock_servers.append((server, sock_path))

    with scoped_ssh_transport(ssh_shim):
        is_live = await asyncio.wait_for(mirror.start(resume_remote=False), timeout=15.0)
        try:
            assert is_live is True
            assert not (mirror.mirror_directory / "stale.txt").exists()
            assert (mirror.mirror_directory / "runtime" / ".viewer.lock").is_file()
            assert (mirror.mirror_directory / "report.md").read_text(
                encoding="utf-8"
            ) == "# Mirrored Report\n"
            assert ExplorationPool(mirror.mirror_directory, read_only=True).get("0").name == (
                "Remote Baseline"
            )
            mirrored_rec = WorkflowRunner.read_workflow_session(mirror.mirror_directory)
            assert mirrored_rec is not None and mirrored_rec.get("remote_ssh_target") == "gpu-host"
            remote_host_file = mirror.mirror_directory / REMOTE_HOST_RESOURCES_RELATIVE_PATH
            assert remote_host_file.is_file()
            initial_telemetry = read_resource_telemetry(mirror.mirror_directory)
            assert initial_telemetry.host.remote_ssh_target == "gpu-host"
            assert initial_telemetry.host.has_telemetry
            assert initial_telemetry.host.cpu_cores >= 1
            assert initial_telemetry.host.disk_total_gib > 0.0

            # Verify missing remote host telemetry never falls back to local machine hardware specs.
            remote_host_file.unlink()
            missing_telemetry = read_resource_telemetry(mirror.mirror_directory)
            assert missing_telemetry.host.remote_ssh_target == "gpu-host"
            assert not missing_telemetry.host.has_telemetry
            assert missing_telemetry.host.cpu_cores == 0
            assert missing_telemetry.host.disk_total_gib == 0.0

            # Verify control forwarding pauses while an incremental multi-chunk batch is open.
            mirror.batch_in_progress = True
            if os.name != "nt":
                mirror._enqueue_herdr_command(
                    {"command": "finish", "session_dir": str(mirror.mirror_directory)}
                )
            await mirror.forward_local_controls()
            if os.name != "nt":
                assert len(mirror._pending_herdr_commands) == 1
                assert not recorded_root_commands

            # Unlocking the batch forwards queued `.remote-controls.jsonl` mutations (`push_task_revision`
            # and `clear_task_stop`) BEFORE `herdr.sock` lifecycle signals over live stdio to `_remote_bridge.py`.
            mirror.batch_in_progress = False
            mirrored_root_stop = mirror.mirror_directory / "runtime" / "task" / "stop.json"
            assert mirrored_root_stop.is_file()
            mirrored_root_stop.unlink()
            rev1_bytes = b'{"revision_number": 1}\n'
            write_private_text(
                mirror.mirror_directory / "runtime" / "task" / "revision_1.json",
                rev1_bytes.decode("utf-8"),
            )
            enqueue_remote_control(
                mirror.mirror_directory,
                kind="push_task_revision",
                payload={
                    "filename": "revision_1.json",
                    "content_b64": base64.b64encode(rev1_bytes).decode("ascii"),
                },
            )
            enqueue_remote_control(
                mirror.mirror_directory,
                kind="clear_task_stop",
                payload={"cause": "budget", "revision_number": 0},
            )
            if os.name != "nt":
                mirror._enqueue_herdr_command(
                    {"command": "resume", "session_dir": str(mirror.mirror_directory)}
                )
            await mirror.forward_local_controls()

            assert mirror.process is not None
            expected_root_acks = (
                ["push_task_revision", "clear_task_stop", "stop_request", "resume_request"]
                if os.name != "nt"
                else ["push_task_revision", "clear_task_stop"]
            )
            acked_cmds: list[str] = []
            try:
                async with asyncio.timeout(10.0):
                    while len(acked_cmds) < len(expected_root_acks):
                        frame = await read_next_protocol_frame(
                            mirror.process,
                            ssh_target="gpu-host",
                            timeout_seconds=10.0,
                        )
                        if frame.get("type") == "ack":
                            assert frame.get("error") is None
                            mirror.handle_remote_ack_frame(frame)
                            acked_cmds.append(str(frame.get("cmd")))
                        elif frame.get("type") == "delta":
                            mirror.apply_delta_frame(frame, initial=False)
            except TimeoutError as error:
                raise AssertionError(
                    f"Timed out waiting for root control acks {expected_root_acks!r}; got {acked_cmds!r}"
                ) from error

            assert acked_cmds == expected_root_acks
            assert not (remote_runtime / "task" / "stop.json").exists()
            assert (remote_runtime / "task" / "revision_1.json").read_text(
                encoding="utf-8"
            ) == '{"revision_number": 1}\n'
            assert not (remote_runtime / ".stop-request").exists()
            assert not (remote_runtime / ".resume-request").exists()
            if os.name != "nt":
                assert [
                    (cmd.get("method"), (cmd.get("params") or {}).get("command"))
                    for cmd in recorded_root_commands
                ] == [("forersi.command", "finish"), ("forersi.command", "resume")]

            # Verify live incremental delta streaming from `_remote_bridge.py` to `mirror_directory`.
            write_private_text(remote_session / "exploration_map.md", "# Live Exploration Map\n")
            try:
                async with asyncio.timeout(10.0):
                    while not (mirror.mirror_directory / "exploration_map.md").is_file():
                        frame = await read_next_protocol_frame(
                            mirror.process,
                            ssh_target="gpu-host",
                            timeout_seconds=10.0,
                        )
                        if frame.get("type") == "delta":
                            mirror.apply_delta_frame(frame, initial=False)
            except TimeoutError as error:
                raise AssertionError(
                    "Timed out waiting for incremental exploration_map.md delta frame"
                ) from error
            assert (mirror.mirror_directory / "exploration_map.md").read_text(
                encoding="utf-8"
            ) == "# Live Exploration Map\n"

            # Verify `@inner/` sibling mirror, `harnesses/` sync, stale purge, controls, and `> 2 MB` append streaming.
            inner_local, inner_output_dir = local_mirror_identity("gpu-host", "remote-exp-inner-r1")
            inner_mirror_dir = inner_output_dir / inner_local
            assert not (inner_mirror_dir / "stale_inner.txt").exists()
            assert (inner_mirror_dir / "runtime" / ".viewer.lock").is_file()
            inner_remote_host_file = inner_mirror_dir / REMOTE_HOST_RESOURCES_RELATIVE_PATH
            assert inner_remote_host_file.is_file()
            inner_telemetry = read_resource_telemetry(inner_mirror_dir)
            assert inner_telemetry.host.remote_ssh_target == "gpu-host"
            assert inner_telemetry.host.has_telemetry
            assert inner_telemetry.host.cpu_cores >= 1
            assert inner_telemetry.host.disk_total_gib > 0.0
            inner_remote_host_file.unlink()
            missing_inner_telemetry = read_resource_telemetry(inner_mirror_dir)
            assert missing_inner_telemetry.host.remote_ssh_target == "gpu-host"
            assert not missing_inner_telemetry.host.has_telemetry
            assert missing_inner_telemetry.host.cpu_cores == 0
            assert missing_inner_telemetry.host.disk_total_gib == 0.0
            assert (
                inner_mirror_dir
                / "runtime"
                / "harnesses"
                / "pi"
                / "member-explorers__explorer-1.jsonl"
            ).is_file()
            mirrored_inner_activity = inner_mirror_dir / "runtime" / "activity.jsonl"
            assert mirrored_inner_activity.is_file()
            assert mirrored_inner_activity.stat().st_size == len(
                initial_inner_activity.encode("utf-8")
            )
            # Verify standalone `clear_task_stop` on `@inner/` preserves a newer remote stop on
            # summary mismatch, resyncs that newer stop locally, and clears it once matched.
            mirrored_inner_stop = inner_mirror_dir / "runtime" / "task" / "stop.json"
            assert mirrored_inner_stop.is_file()
            mirrored_inner_stop.unlink()
            newer_inner_stop = '{"cause":"condition","reason":"Inner goal met","revision_number":2,"evidence":"ok"}\n'
            write_private_text(inner_runtime / "task" / "stop.json", newer_inner_stop)
            enqueue_remote_control(
                inner_mirror_dir,
                kind="clear_task_stop",
                payload={"cause": "budget", "revision_number": 1},
            )
            await mirror.forward_local_controls()
            stale_clear_acks: list[str] = []
            try:
                async with asyncio.timeout(10.0):
                    while len(stale_clear_acks) < 1 or not mirrored_inner_stop.is_file():
                        frame = await read_next_protocol_frame(
                            mirror.process,
                            ssh_target="gpu-host",
                            timeout_seconds=10.0,
                        )
                        if frame.get("type") == "ack":
                            assert frame.get("error") is None
                            mirror.handle_remote_ack_frame(frame)
                            stale_clear_acks.append(str(frame.get("cmd")))
                        elif frame.get("type") == "delta":
                            mirror.apply_delta_frame(frame, initial=False)
            except TimeoutError as error:
                raise AssertionError(
                    f"Timed out waiting for stale inner clear_task_stop ack/resync; got {stale_clear_acks!r}"
                ) from error
            assert stale_clear_acks == ["clear_task_stop"]
            assert (inner_runtime / "task" / "stop.json").read_text(
                encoding="utf-8"
            ) == newer_inner_stop
            assert mirrored_inner_stop.read_text(encoding="utf-8") == newer_inner_stop

            mirrored_inner_stop.unlink()
            enqueue_remote_control(
                inner_mirror_dir,
                kind="clear_task_stop",
                payload={"cause": "condition", "revision_number": 2},
            )
            await mirror.forward_local_controls()
            standalone_inner_acks: list[str] = []
            try:
                async with asyncio.timeout(10.0):
                    while len(standalone_inner_acks) < 1:
                        frame = await read_next_protocol_frame(
                            mirror.process,
                            ssh_target="gpu-host",
                            timeout_seconds=10.0,
                        )
                        if frame.get("type") == "ack":
                            assert frame.get("error") is None
                            mirror.handle_remote_ack_frame(frame)
                            standalone_inner_acks.append(str(frame.get("cmd")))
                        elif frame.get("type") == "delta":
                            mirror.apply_delta_frame(frame, initial=False)
            except TimeoutError as error:
                raise AssertionError(
                    f"Timed out waiting for standalone inner clear_task_stop ack; got {standalone_inner_acks!r}"
                ) from error
            assert standalone_inner_acks == ["clear_task_stop"]
            assert not (inner_runtime / "task" / "stop.json").exists()

            rev2_bytes = b'{"revision_number": 2}\n'
            write_private_text(
                inner_mirror_dir / "runtime" / "task" / "revision_2.json",
                rev2_bytes.decode("utf-8"),
            )
            enqueue_remote_control(
                inner_mirror_dir,
                kind="push_task_revision",
                payload={
                    "filename": "revision_2.json",
                    "content_b64": base64.b64encode(rev2_bytes).decode("ascii"),
                },
            )
            if os.name != "nt":
                mirror._enqueue_herdr_command(
                    {"command": "pause", "session_dir": str(inner_mirror_dir)}
                )
            await mirror.forward_local_controls()
            expected_inner_acks = (
                ["push_task_revision", "stop_request"]
                if os.name != "nt"
                else ["push_task_revision"]
            )
            inner_acks: list[str] = []
            try:
                async with asyncio.timeout(10.0):
                    while len(inner_acks) < len(expected_inner_acks):
                        frame = await read_next_protocol_frame(
                            mirror.process,
                            ssh_target="gpu-host",
                            timeout_seconds=10.0,
                        )
                        if frame.get("type") == "ack":
                            assert frame.get("error") is None
                            mirror.handle_remote_ack_frame(frame)
                            inner_acks.append(str(frame.get("cmd")))
                        elif frame.get("type") == "delta":
                            mirror.apply_delta_frame(frame, initial=False)
            except TimeoutError as error:
                raise AssertionError(
                    f"Timed out waiting for inner control acks {expected_inner_acks!r}; got {inner_acks!r}"
                ) from error
            assert inner_acks == expected_inner_acks
            assert (inner_runtime / "task" / "revision_2.json").read_text(
                encoding="utf-8"
            ) == '{"revision_number": 2}\n'
            assert not (inner_runtime / ".stop-request").exists()
            if os.name != "nt":
                assert [
                    (cmd.get("method"), (cmd.get("params") or {}).get("command"))
                    for cmd in recorded_inner_commands
                ] == [("forersi.command", "pause")]
            tail_record = (
                '{"workgroup":"checker","agent":"checker","role":"Checker","kind":"reviewing",'
                '"step":"verify","node_ids":["1"],"start_seconds":260.0,"end_seconds":280.0}\n'
            )
            with (inner_runtime / "activity.jsonl").open("a", encoding="utf-8") as stream:
                stream.write(tail_record)
            try:
                async with asyncio.timeout(10.0):
                    while (
                        tail_record
                        not in mirrored_inner_activity.read_text(encoding="utf-8")[-512:]
                    ):
                        frame = await read_next_protocol_frame(
                            mirror.process,
                            ssh_target="gpu-host",
                            timeout_seconds=10.0,
                        )
                        if frame.get("type") == "delta":
                            mirror.apply_delta_frame(frame, initial=False)
            except TimeoutError as error:
                raise AssertionError(
                    "Timed out waiting for incremental inner activity.jsonl append delta"
                ) from error
            mirrored_tl = extract_session_activity_timeline(mirror.mirror_directory, is_zh=False)
            assert mirrored_tl.is_two_layer is True
            assert {ln.kind for ln in mirrored_tl.lanes} >= {"supervising", "working", "reviewing"}
        finally:
            await mirror.close()
            for server, sock_path in mock_servers:
                server.close()
                await server.wait_closed()
                sock_path.unlink(missing_ok=True)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_unlinked_terminal_server_socket_exits_cleanly(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Self-exit detached `forersi-terminal` without recreating `session.json` when its socket is unlinked."""
    _ = isolated_forersi_sandbox
    sandbox_id = os.environ.get(SANDBOX_ID_ENV, "")
    assert sandbox_id
    orphan_name = "orphan-sock-e2e"
    await run_terminal(["server", "start"], orphan_name, capture_output=True)
    state_dir = user_state_dir() / "sessions" / orphan_name
    sock_path = terminal_socket_path(orphan_name)
    assert sock_path.exists()
    if os.name != "nt":
        assert sock_path.parent != state_dir

    sock_path.unlink()
    if os.name != "nt":
        shutil.rmtree(state_dir, ignore_errors=True)

    await wait_until_async(
        lambda: is_terminal_stopped(orphan_name),
        timeout=8.0,
        interval=0.1,
        description="orphaned terminal self-exit",
    )
    assert not (state_dir / "session.json").exists()
    shutil.rmtree(state_dir, ignore_errors=True)


async def is_terminal_stopped(session_name: str) -> bool:
    """Return `True` once `forersi-terminal` reports no live server socket for `session_name`."""
    return await terminal_attached_clients(session_name) is None


@contextmanager
def scoped_ssh_transport(ssh_shim: Path) -> Generator[None]:
    """Point `RemoteSessionMirror` at a local Python stdio transport executing `_remote_bridge.py`."""
    with scoped_environment(
        FORERSI_SSH_COMMAND=f'"{sys.executable}" "{ssh_shim}"',
        FORERSI_SSH_PYTHON=sys.executable,
    ):
        yield
