# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Session-root living brief filenames (`operator_intent.md`, `target_profile.md`, etc.) and parsers."""

from __future__ import annotations

import json
import re
from contextlib import suppress
from pathlib import Path

from forersi.config import WorkflowConfig
from forersi.utils.paths import exclusive_file_lock, write_private_text

__all__ = [
    "OPERATOR_INTENT_FILENAME",
    "OPERATOR_INTENT_STATE_FILENAME",
    "REFERENCE_LANDMARKS_FILENAME",
    "TARGET_PROFILE_FILENAME",
    "UPSTREAM_ISSUES_FILENAME",
    "bump_operator_intent_revision",
    "extract_operator_intent_headings",
    "read_operator_intent_revision",
    "resolve_session_brief_path",
    "split_operator_intent_document",
]

OPERATOR_INTENT_FILENAME = "operator_intent.md"
OPERATOR_INTENT_STATE_FILENAME = ".operator-intent-revision.json"
TARGET_PROFILE_FILENAME = "target_profile.md"
REFERENCE_LANDMARKS_FILENAME = "reference_landmarks.json"
UPSTREAM_ISSUES_FILENAME = "upstream_issues.md"

_OPERATOR_INTENT_HEADING_RE = re.compile(r"^## \[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}Z\] \S.*$")
_OPERATOR_INTENT_ENTRY_SPLIT_RE = re.compile(
    r"(?m)(?=^## \[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}Z\] \S)"
)


def resolve_session_brief_path(
    session_directory: Path,
    filename: str,
) -> Path:
    """Resolve a session-root living brief (`operator_intent.md`, `target_profile.md`, etc.)."""
    return session_directory.expanduser().resolve() / filename


def extract_operator_intent_headings(raw_text: str) -> list[str]:
    """Return stripped `[YYYY-MM-DD HH:MM:SSZ] <source>` headings from `operator_intent.md`."""
    return [
        " ".join(line.strip()[3:].split())
        for line in raw_text.splitlines()
        if _is_operator_intent_entry_heading(line)
    ]


def split_operator_intent_document(raw_text: str) -> tuple[str, list[tuple[str, str, str]]]:
    """Split `operator_intent.md` on UTC-timestamped headings into `(preamble, [(full_block, source_title, body_text), ...])`."""
    parts = _OPERATOR_INTENT_ENTRY_SPLIT_RE.split(raw_text)
    preamble = ""
    blocks: list[tuple[str, str, str]] = []
    for part in parts:
        cleaned = part.strip()
        if not cleaned:
            continue
        first_line, _, body = cleaned.partition("\n")
        if _is_operator_intent_entry_heading(first_line):
            _, _, raw_source = first_line.partition("] ")
            blocks.append((cleaned, raw_source.strip(), body.strip()))
        elif not preamble:
            preamble = cleaned
        elif blocks:
            prev_full, prev_source, prev_body = blocks[-1]
            merged_full = f"{prev_full}\n\n{cleaned}"
            merged_body = f"{prev_body}\n\n{cleaned}".strip() if prev_body else cleaned
            blocks[-1] = (merged_full, prev_source, merged_body)
    return preamble, blocks


def _is_operator_intent_entry_heading(line: str) -> bool:
    return bool(_OPERATOR_INTENT_HEADING_RE.match(line.strip()))


def read_operator_intent_revision(session_directory: Path) -> int:
    """Return the persisted monotonic write counter for runtime `record_operator_intent` updates."""
    state_path = (
        session_directory.expanduser().resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / OPERATOR_INTENT_STATE_FILENAME
    )
    if not state_path.is_file():
        return 0
    with suppress(OSError, UnicodeError, json.JSONDecodeError, ValueError, TypeError):
        payload = json.loads(state_path.read_text(encoding="utf-8"))
        if isinstance(payload, dict):
            raw_revision = payload.get("revision")
            if isinstance(raw_revision, int) and not isinstance(raw_revision, bool):
                return max(0, raw_revision)
    return 0


def bump_operator_intent_revision(session_directory: Path) -> int:
    """Increment and persist `<session>/runtime/.operator-intent-revision.json` under a cross-process lock."""
    state_path = (
        session_directory.expanduser().resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / OPERATOR_INTENT_STATE_FILENAME
    )
    state_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock_path = state_path.with_name(f".{OPERATOR_INTENT_STATE_FILENAME}.lock")
    with exclusive_file_lock(lock_path, timeout_seconds=10.0):
        next_revision = read_operator_intent_revision(session_directory) + 1
        write_private_text(
            state_path,
            json.dumps({"revision": next_revision}, allow_nan=False) + "\n",
        )
    return next_revision
