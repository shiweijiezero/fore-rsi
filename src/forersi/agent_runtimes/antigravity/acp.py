# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Antigravity authentication probe and transcript label formatting helpers."""

import asyncio
import json
import re
from collections.abc import Mapping
from contextlib import suppress
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

from forersi.agent_runtimes.ephemeral import spawn_headless_tree
from forersi.utils.process import read_stream_line, terminate_process_tree

__all__ = [
    "check_auth_method",
    "decode_transcript_arg",
    "extract_user_request",
    "format_tool_label",
]

USER_REQUEST_OPEN = "<USER_REQUEST>"
USER_REQUEST_CLOSE = "</USER_REQUEST>"
MCP_TOOL_PREFIX_PATTERN = re.compile(r"^(?:mcp__.+?__|mcp_(?:frsi_[0-9a-f]+|[^_]+)_)")


_ACP_PROTOCOL_VERSION = 1


async def _acp_stdio_rpc(
    process: asyncio.subprocess.Process,
    request_id: int,
    method: str,
    params: Mapping[str, object],
) -> bool:
    """Send one newline-delimited JSON-RPC 2.0 request to `agy acp --stdio` and check for a non-error reply."""
    assert process.stdin is not None and process.stdout is not None
    payload = json.dumps(
        {"jsonrpc": "2.0", "id": request_id, "method": method, "params": dict(params)},
        separators=(",", ":"),
    )
    process.stdin.write((payload + "\n").encode("utf-8"))
    await process.stdin.drain()
    while raw := await read_stream_line(process.stdout):
        stripped = raw.decode("utf-8", errors="replace").strip()
        if not stripped.startswith("{"):
            continue
        try:
            frame = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if not isinstance(frame, dict) or frame.get("id") != request_id:
            continue
        return "error" not in frame and "result" in frame
    return False


async def check_auth_method(
    executable: Path,
    environment: Mapping[str, str],
    *,
    method_id: str,
) -> bool:
    """Probe whether `agy acp` accepts `authenticate(methodId=...)` over raw JSON-RPC stdio within 20s.

    Called by `AntigravityAgentRuntime.ensure_authenticated()` and `can_open_standby()` for
    `AGY_ADC_AUTH=true` (`agent-platform`) mode with zero third-party ACP SDK dependency.
    """
    clean_env = {
        key: value for key, value in environment.items() if not key.startswith("ANTIGRAVITY_")
    }
    try:
        process, job = await spawn_headless_tree(
            [str(executable), "acp", "--stdio", "--process-per-session"],
            cwd=Path.cwd(),
            env=clean_env,
            stdin_mode=asyncio.subprocess.PIPE,
            stdout_mode=asyncio.subprocess.PIPE,
            stderr_mode=asyncio.subprocess.DEVNULL,
        )
    except OSError:
        return False

    if process.stdin is None or process.stdout is None:
        await terminate_process_tree(process, timeout=0.0, job=job)
        return False

    try:
        client_version = version("forersi")
    except PackageNotFoundError:
        client_version = "0.0.0+unknown"
    try:
        async with asyncio.timeout(20):
            if not await _acp_stdio_rpc(
                process,
                1,
                "initialize",
                {
                    "protocolVersion": _ACP_PROTOCOL_VERSION,
                    "clientInfo": {"name": "forersi", "version": client_version},
                },
            ):
                return False
            return await _acp_stdio_rpc(process, 2, "authenticate", {"methodId": method_id})
    except (OSError, EOFError, TimeoutError, RuntimeError):
        return False
    finally:
        from forersi.utils.process import shield_async_cleanup

        async def _cleanup_acp_probe() -> None:
            try:
                with suppress(OSError, TimeoutError, RuntimeError):
                    if (stdin := process.stdin) is not None:
                        stdin.close()
                        await asyncio.wait_for(stdin.wait_closed(), timeout=2.0)
            finally:
                if process.returncode is None:
                    await terminate_process_tree(process, timeout=2.0, job=job)
                elif job is not None:
                    with suppress(OSError):
                        job.close()

        await shield_async_cleanup(_cleanup_acp_probe())


def extract_user_request(content: str) -> str:
    """Extract the inner prompt from `<USER_REQUEST>...</USER_REQUEST>`, or strip `content`."""
    start = content.find(USER_REQUEST_OPEN)
    if start != -1:
        inner_start = start + len(USER_REQUEST_OPEN)
        end = content.find(USER_REQUEST_CLOSE, inner_start)
        if end != -1:
            return content[inner_start:end].strip()
    return content.strip()


def format_tool_label(raw_name: str, *, mcp_server_name: str | None = None) -> str:
    """Strip MCP server namespace prefixes (`mcp_<server>_`, `<server>:`) from `raw_name`."""
    cleaned = raw_name.strip()
    if mcp_server_name:
        for prefix in (
            f"mcp_{mcp_server_name}_",
            f"mcp__{mcp_server_name}__",
            f"{mcp_server_name}:",
            f"{mcp_server_name}/",
        ):
            if cleaned.startswith(prefix):
                return cleaned.removeprefix(prefix)
    return MCP_TOOL_PREFIX_PATTERN.sub("", cleaned)


def decode_transcript_arg(value: str) -> str:
    """Unwrap a JSON-encoded (or truncated JSON-quoted) string argument from `tool_calls[].args`."""
    stripped = value.strip()
    closed = stripped.startswith('"') and has_unescaped_closing_quote(stripped)
    if closed:
        try:
            decoded = json.loads(stripped)
            if isinstance(decoded, str):
                return decoded.strip()
        except json.JSONDecodeError:
            pass
    if stripped.startswith('"'):
        inner = stripped[1:-1] if closed else stripped[1:]
        inner = (
            inner.replace("\\r\\n", "\n")
            .replace("\\n", "\n")
            .replace("\\t", " ")
            .replace('\\"', '"')
            .replace("\\\\", "\\")
        )
        return inner.strip()
    return stripped


def has_unescaped_closing_quote(text: str) -> bool:
    """Return True when `text` has length `>= 2` and ends with an unescaped `"`."""
    if len(text) < 2 or text[-1] != '"':
        return False
    backslashes = 0
    idx = len(text) - 2
    while idx >= 1 and text[idx] == "\\":
        backslashes += 1
        idx -= 1
    return backslashes % 2 == 0
