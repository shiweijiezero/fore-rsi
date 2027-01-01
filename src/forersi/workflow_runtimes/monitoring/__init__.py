# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Read-only SQLite session snapshot, activity ledger, member snapshots, and Watchdog report store."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .session_snapshot import (
        MemberSnapshot,
        NodeSnapshot,
        SessionSnapshot,
        capture_session_snapshot,
        format_session_snapshot,
    )
    from .view_state import (
        ViewStateSnapshot,
        publish_workflow_view_state,
        read_view_state_snapshot,
    )

_SESSION_SNAPSHOT_EXPORTS = frozenset(
    {
        "MemberSnapshot",
        "NodeSnapshot",
        "SessionSnapshot",
        "capture_session_snapshot",
        "format_session_snapshot",
    }
)
_VIEW_STATE_EXPORTS = frozenset(
    {
        "ViewStateSnapshot",
        "publish_workflow_view_state",
        "read_view_state_snapshot",
    }
)

__all__ = [
    "MemberSnapshot",
    "NodeSnapshot",
    "SessionSnapshot",
    "ViewStateSnapshot",
    "capture_session_snapshot",
    "format_session_snapshot",
    "publish_workflow_view_state",
    "read_view_state_snapshot",
]


def __getattr__(name: str) -> object:
    """Lazily resolve monitoring snapshot symbols to avoid circular imports during package init."""
    if name in _SESSION_SNAPSHOT_EXPORTS:
        from . import session_snapshot

        return getattr(session_snapshot, name)
    if name in _VIEW_STATE_EXPORTS:
        from . import view_state

        return getattr(view_state, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
