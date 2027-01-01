# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Lightweight integer-revision `operator_intent.md` disk pointer helpers."""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import suppress
from pathlib import Path

from forersi.config import WorkflowConfig
from forersi.utils.paths import read_json_object
from forersi.workflow_runtimes.knowledge.shared_docs import (
    OPERATOR_INTENT_FILENAME,
    extract_operator_intent_headings,
    resolve_session_brief_path,
)

__all__ = [
    "build_operator_intent_pointer_lines",
    "format_operator_intent_pointer",
    "read_operator_intent_revision_snapshot",
]


def read_operator_intent_revision_snapshot(session_dir: Path) -> tuple[Path, int, str]:
    """Return `(resolved_path, revision, full_text)` for `operator_intent.md` (`revision == -1` when absent)."""
    resolved = session_dir.expanduser().resolve()
    intent_path = resolve_session_brief_path(resolved, OPERATOR_INTENT_FILENAME)
    if not intent_path.is_file():
        return intent_path, -1, ""
    raw_text = ""
    with suppress(OSError, UnicodeDecodeError):
        raw_text = intent_path.read_text(encoding="utf-8", errors="replace").strip()
    if not raw_text:
        return intent_path, -1, ""
    revision = 0
    rev_file = resolved / WorkflowConfig.RUNTIME_DIR_NAME / ".operator-intent-revision.json"
    if isinstance(parsed := read_json_object(rev_file), Mapping) and isinstance(
        parsed.get("revision"), int
    ):
        revision = max(0, int(parsed["revision"]))
    return intent_path, revision, raw_text


def format_operator_intent_pointer(
    session_dir: Path,
    *,
    updated: bool = False,
) -> tuple[str, int]:
    """Return a concise natural-language disk pointer to `operator_intent.md` and its integer revision."""
    intent_path, revision, full_text = read_operator_intent_revision_snapshot(session_dir)
    if revision < 0 or not full_text:
        return "", -1
    headings = extract_operator_intent_headings(full_text)
    rev_note = f" (revision {revision})" if revision > 0 else ""
    latest_note = f" (latest section: `{headings[-1]}`)" if headings else ""
    if updated:
        text = (
            f"Task requirements were updated in `{intent_path}`{rev_note}{latest_note}. "
            "Read the latest entries directly with `read_file` before continuing."
        )
    else:
        text = (
            f"Read the current task requirements in `{intent_path}`{rev_note}{latest_note} "
            "directly with `read_file` before acting."
        )
    return text, revision


def build_operator_intent_pointer_lines(session_dir: Path) -> list[str]:
    """Build a natural single-line `operator_intent.md` disk pointer without machine hashes."""
    intent_path, revision, raw_text = read_operator_intent_revision_snapshot(session_dir)
    if revision < 0 or not raw_text:
        return []
    headings = extract_operator_intent_headings(raw_text)
    details: list[str] = []
    if revision > 0:
        details.append(f"revision {revision}")
    if headings:
        details.append(f"latest `{headings[-1]}`")
    suffix = f" ({', '.join(details)})" if details else ""
    return [f"- Task requirements are in `{intent_path}`{suffix}; read directly via `read_file`."]
