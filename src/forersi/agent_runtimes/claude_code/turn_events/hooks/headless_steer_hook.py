# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Stdlib Claude Code `PostToolUse` hook fetching buffered headless advisory steers over loopback."""

import json
import os
import sys
from contextlib import suppress
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, Request, build_opener

_SUBAGENT_KEYS = (
    "agent_id",
    "agentId",
    "is_subagent",
    "isSubagent",
    "subagent_type",
    "agent_type",
)


def main() -> None:
    """Fetch any pending advisory steer for root headless turns and emit hook JSON on stdout."""
    with suppress(Exception):
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.lstrip().startswith("{") else {}
        if isinstance(payload, dict) and any(payload.get(key) for key in _SUBAGENT_KEYS):
            return
        address_path = os.environ.get("FORERSI_MCP_ADDRESS_FILE", "").strip()
        if not address_path or not os.path.isfile(address_path):
            return
        with open(address_path, encoding="utf-8") as handle:
            parsed_url = urlsplit(handle.read().strip())
        if (
            parsed_url.scheme != "http"
            or parsed_url.hostname != "127.0.0.1"
            or parsed_url.port is None
        ):
            return
        capability_root = parsed_url.path.rsplit("/", 1)[0]
        url = f"http://127.0.0.1:{parsed_url.port}{capability_root}/headless-steer"
        request = Request(
            url,
            data=b"{}",
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with build_opener(ProxyHandler({})).open(request, timeout=2.0) as response:
            body = response.read().decode("utf-8", "replace").strip()
        if body.startswith("{"):
            sys.stdout.write(body + "\n")


if __name__ == "__main__":
    main()
