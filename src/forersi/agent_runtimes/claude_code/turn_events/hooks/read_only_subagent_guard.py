# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Stdlib Claude Code `PreToolUse` hook denying mutating tools for subagents on read-only seats."""

import json
import sys

_SUBAGENT_KEYS = (
    "agent_id",
    "agentId",
    "is_subagent",
    "isSubagent",
    "subagent_type",
    "agent_type",
)


def main() -> None:
    """Deny mutating tool calls emitted by nested subagents on read-only seats."""
    raw = sys.stdin.read()
    try:
        payload = json.loads(raw) if raw.lstrip().startswith("{") else {}
    except ValueError:
        payload = {}
    if isinstance(payload, dict) and any(payload.get(key) for key in _SUBAGENT_KEYS):
        tool_name = str(payload.get("tool_name") or payload.get("toolName") or "mutating tool")
        sys.stdout.write(
            json.dumps(
                {
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "permissionDecision": "deny",
                        "permissionDecisionReason": (
                            f"Read-only seat subagents cannot execute mutating tool {tool_name!r}."
                        ),
                    }
                }
            )
            + "\n"
        )


if __name__ == "__main__":
    main()
