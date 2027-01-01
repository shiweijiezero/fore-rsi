# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Stdlib-only MCP stdio-to-HTTP relay bridging native CLI subprocesses to `ToolMcpHost`."""

import json
import socket
import sys
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from http.client import BadStatusLine, HTTPConnection, HTTPException
from pathlib import Path
from time import monotonic, sleep
from urllib.parse import urlsplit

__all__ = ["LOOPBACK_MCP_TIMEOUT_SECONDS", "LoopbackHttpKeepAlive", "relay_mcp_messages"]

# Match `forersi.agent_runtimes.base_runtime.LOOPBACK_MCP_TIMEOUT_SECONDS` (stdlib-only script).
LOOPBACK_MCP_TIMEOUT_SECONDS = 86_400.0
_INITIALIZE_RETRY_SECONDS = 8.0
_ROTATION_RETRY_SECONDS = 3.0
_MAX_RELAY_WORKERS = 32
_RETRYABLE_HTTP_STATUSES = frozenset({404, 502, 503, 504})
_IDEMPOTENT_RPC_METHODS = frozenset(
    {
        "initialize",
        "ping",
        "tools/list",
        "prompts/list",
        "resources/list",
        "resources/templates/list",
    }
)


class _AddressReadError(OSError):
    """Transient failure reading or parsing `.mcp-url` before sending any HTTP bytes."""


class _PreSendConnectError(OSError):
    """TCP connect failure before any request bytes were written to the loopback server."""


class _PostSendTransportError(HTTPException):
    """Socket/HTTP failure after request bytes were sent on the wire (unsafe to retry on mutations)."""


class _HttpStatusError(HTTPException):
    """Non-2xx HTTP response from `ToolMcpHost`, preserving status code and truncated body."""

    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        detail = body.decode("utf-8", errors="replace").strip()
        if len(detail) > 300:
            detail = f"{detail[:300]}..."
        message = (
            f"Workflow tools returned HTTP {status}: {detail}"
            if detail
            else f"Workflow tools returned HTTP {status}."
        )
        super().__init__(message)


class LoopbackHttpKeepAlive:
    """Reusable HTTP/1.1 keep-alive connection to the active loopback `ToolMcpHost` port."""

    def __init__(self, *, timeout: float = LOOPBACK_MCP_TIMEOUT_SECONDS) -> None:
        """Initialize an unbound loopback HTTP keep-alive connection slot."""
        self.port: int | None = None
        self.connection: HTTPConnection | None = None
        self.timeout = timeout
        self._lock = threading.Lock()
        self._aborted = False

    def post(
        self,
        address_file: Path,
        message: bytes,
        version: str | None,
        *,
        idempotent: bool = True,
    ) -> bytes:
        """POST `message` over a pooled keep-alive socket, never retrying non-idempotent post-send errors."""
        try:
            raw_address = address_file.read_text(encoding="utf-8").strip()
        except (FileNotFoundError, PermissionError) as error:
            raise _AddressReadError(str(error)) from error
        address = urlsplit(raw_address)
        if address.scheme != "http" or address.hostname != "127.0.0.1" or address.port is None:
            raise _AddressReadError("ForeRSI tools require a local workflow address.")
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Connection": "keep-alive",
        }
        if version:
            headers["MCP-Protocol-Version"] = version

        if not idempotent:
            # Never send a non-idempotent mutation (`tools/call`) on a pooled socket that may have
            # been half-closed by Uvicorn's 5s idle keep-alive timeout; opening a fresh loopback
            # socket keeps pre-send connect failures retryable (`_PreSendConnectError`) while
            # post-send mutation errors remain strictly non-retryable (`_PostSendTransportError`).
            self.close()
        max_attempts = 2 if idempotent else 1
        for attempt in range(max_attempts):
            conn, reused = self.ensure_connection(address.port)
            if not reused and conn.sock is None:
                try:
                    conn.connect()
                except OSError as error:
                    self.close()
                    raise _PreSendConnectError(str(error)) from error
            try:
                conn.request("POST", address.path, message, headers)
                response = conn.getresponse()
                body = response.read()
            except (OSError, HTTPException) as error:
                self.close()
                if reused and idempotent and attempt + 1 < max_attempts:
                    continue
                if not idempotent:
                    raise _PostSendTransportError(str(error)) from error
                raise
            if response.will_close:
                self.close()
            if response.status not in (200, 202, 204):
                self.close()
                raise _HttpStatusError(response.status, body)
            return body
        raise HTTPException("Workflow tools connection failed.")

    def ensure_connection(self, port: int) -> tuple[HTTPConnection, bool]:
        """Return `(connection, reused)` targeting `127.0.0.1:port`."""
        with self._lock:
            if self._aborted:
                raise _PreSendConnectError("MCP relay transport aborted.")
            if self.connection is not None and self.port != port:
                old = self.connection
                self.connection = None
                self.port = None
                with suppress(OSError):
                    old.close()
            if self.connection is not None:
                return self.connection, True
            conn = HTTPConnection("127.0.0.1", port, timeout=self.timeout)
            self.connection = conn
            self.port = port
            return conn, False

    def close(self) -> None:
        """Close the active socket if open."""
        with self._lock:
            conn = self.connection
            self.connection = None
            self.port = None
        if conn is not None:
            with suppress(OSError):
                conn.close()

    def abort(self) -> None:
        """Interrupt any blocking socket `recv()`/`send()` immediately and close the connection."""
        with self._lock:
            self._aborted = True
            conn = self.connection
            self.connection = None
            self.port = None
        if conn is not None:
            sock = conn.sock
            if sock is not None:
                with suppress(OSError):
                    sock.shutdown(socket.SHUT_RDWR)
            with suppress(OSError):
                conn.close()


def _write_json_line(
    payload: dict[str, object],
    *,
    stdout_lock: threading.Lock | None = None,
) -> bool:
    """Write a single-line JSON-RPC reply to `stdout`, returning `False` on closed pipe."""
    encoded = json.dumps(payload).encode("utf-8") + b"\n"
    try:
        if stdout_lock is not None:
            with stdout_lock:
                sys.stdout.buffer.write(encoded)
                sys.stdout.buffer.flush()
        else:
            sys.stdout.buffer.write(encoded)
            sys.stdout.buffer.flush()
    except BrokenPipeError:
        return False
    return True


def _is_idempotent_rpc_message(message: dict[str, object]) -> bool:
    """Return `True` for notifications or read-only/handshake RPC methods safe to retry post-send."""
    if "id" not in message:
        return True
    method = message.get("method")
    return isinstance(method, str) and (
        method in _IDEMPOTENT_RPC_METHODS or method.startswith("notifications/")
    )


def _is_retryable_relay_error(error: Exception, *, idempotent: bool) -> bool:
    """Return whether `error` is safe to retry (always blocking post-send retries on mutations)."""
    if isinstance(error, (_AddressReadError, _PreSendConnectError)):
        return True
    if isinstance(error, _PostSendTransportError):
        return False
    if isinstance(error, _HttpStatusError):
        return error.status in _RETRYABLE_HTTP_STATUSES and (
            idempotent or error.status in {404, 502, 503}
        )
    if not idempotent:
        return False
    return isinstance(error, (FileNotFoundError, ConnectionError, BadStatusLine))


def _dispatch_rpc_request(
    address_file: Path,
    line: bytes,
    message: dict[str, object],
    *,
    protocol_version: str | None,
    transport_factory: Callable[[], LoopbackHttpKeepAlive],
    stdout_lock: threading.Lock,
    broken_pipe: threading.Event,
    on_broken_pipe: Callable[[], None] | None = None,
) -> str | None:
    """Relay one JSON-RPC request over a thread-local transport, returning any latched `protocolVersion`."""
    transport = transport_factory()
    is_initialize = message.get("method") == "initialize"
    is_idempotent = _is_idempotent_rpc_message(message)
    retry_deadline = monotonic() + (
        _INITIALIZE_RETRY_SECONDS if is_initialize else _ROTATION_RETRY_SECONDS
    )
    reply: dict[str, object] | None = None
    last_error: Exception | None = None
    latched_version: str | None = None
    while not broken_pipe.is_set():
        try:
            raw = transport.post(
                address_file,
                line,
                protocol_version,
                idempotent=is_idempotent,
            )
            if raw:
                decoded = json.loads(raw)
                if not isinstance(decoded, dict):
                    raise ValueError("Workflow tools returned a non-object JSON-RPC response.")
                reply = decoded
            else:
                reply = None
            if is_initialize and isinstance(reply, dict):
                result_obj = reply.get("result")
                if isinstance(result_obj, dict):
                    raw_version = result_obj.get("protocolVersion")
                    if isinstance(raw_version, str) and raw_version:
                        latched_version = raw_version
            last_error = None
            break
        except (OSError, HTTPException, ValueError) as error:
            last_error = error
            if (
                not broken_pipe.is_set()
                and _is_retryable_relay_error(error, idempotent=is_idempotent)
                and monotonic() < retry_deadline
            ):
                sleep(0.1)
                continue
            break
    if reply is None and ("id" in message or last_error is not None):
        detail = str(last_error).strip() if last_error is not None else ""
        err_msg = (
            f"The ForeRSI workflow tool service is unavailable ({detail})."
            if detail
            else "The ForeRSI workflow tool service is unavailable."
        )
        reply = {
            "jsonrpc": "2.0",
            "id": message.get("id"),
            "error": {
                "code": -32603,
                "message": err_msg,
            },
        }
    if (
        "id" in message
        and reply is not None
        and not broken_pipe.is_set()
        and not _write_json_line(reply, stdout_lock=stdout_lock)
    ):
        broken_pipe.set()
        if on_broken_pipe is not None:
            on_broken_pipe()
    return latched_version


def relay_mcp_messages(address_file: Path) -> None:
    """Read newline-delimited JSON-RPC requests from `stdin` and relay replies concurrently to `stdout`.

    Executed via `python -I -S tool_stdio.py <member.mcp-url>` by native agent CLIs (Codex,
    Claude Code, Antigravity) configured through `AgentRuntime.tool_stdio_server()`. Re-reads
    `address_file` on every message so resumed panes pick up rotated loopback ports. Runs
    `initialize` synchronously to latch `protocolVersion`, then dispatches subsequent requests
    concurrently on a bounded thread pool with per-thread keep-alive transports and lock-guarded
    `stdout` replies so parallel `tools/call` invocations never head-of-line block one another.
    """
    protocol_version: str | None = None
    stdout_lock = threading.Lock()
    broken_pipe = threading.Event()
    transports_lock = threading.Lock()
    all_transports: list[LoopbackHttpKeepAlive] = []
    thread_local = threading.local()

    def _thread_transport() -> LoopbackHttpKeepAlive:
        existing = getattr(thread_local, "transport", None)
        if isinstance(existing, LoopbackHttpKeepAlive):
            return existing
        created = LoopbackHttpKeepAlive()
        thread_local.transport = created
        with transports_lock:
            all_transports.append(created)
        return created

    def _abort_all_transports() -> None:
        with transports_lock:
            snapshot = list(all_transports)
        for conn in snapshot:
            conn.abort()

    executor = ThreadPoolExecutor(max_workers=_MAX_RELAY_WORKERS, thread_name_prefix="frsi-mcp")
    try:
        for line in sys.stdin.buffer:
            if broken_pipe.is_set():
                break
            if not line.strip():
                continue
            try:
                parsed = json.loads(line)
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                if not _write_json_line(
                    {
                        "jsonrpc": "2.0",
                        "id": None,
                        "error": {
                            "code": -32700,
                            "message": f"Invalid JSON-RPC request: {error}",
                        },
                    },
                    stdout_lock=stdout_lock,
                ):
                    broken_pipe.set()
                    break
                continue
            if not isinstance(parsed, dict):
                if not _write_json_line(
                    {
                        "jsonrpc": "2.0",
                        "id": None,
                        "error": {
                            "code": -32600,
                            "message": "Invalid JSON-RPC request: expected a JSON object.",
                        },
                    },
                    stdout_lock=stdout_lock,
                ):
                    broken_pipe.set()
                    break
                continue
            message = parsed
            if message.get("method") == "initialize":
                latched = _dispatch_rpc_request(
                    address_file,
                    line,
                    message,
                    protocol_version=protocol_version,
                    transport_factory=_thread_transport,
                    stdout_lock=stdout_lock,
                    broken_pipe=broken_pipe,
                    on_broken_pipe=_abort_all_transports,
                )
                if latched is not None:
                    protocol_version = latched
                if broken_pipe.is_set():
                    break
                continue

            current_version = protocol_version
            executor.submit(
                _dispatch_rpc_request,
                address_file,
                line,
                message,
                protocol_version=current_version,
                transport_factory=_thread_transport,
                stdout_lock=stdout_lock,
                broken_pipe=broken_pipe,
                on_broken_pipe=_abort_all_transports,
            )
    finally:
        if broken_pipe.is_set():
            _abort_all_transports()
            executor.shutdown(wait=False, cancel_futures=True)
        else:
            executor.shutdown(wait=True)
        with transports_lock:
            transports_snapshot = list(all_transports)
        for conn in transports_snapshot:
            conn.close()


if __name__ == "__main__":
    relay_mcp_messages(Path(sys.argv[1]))
