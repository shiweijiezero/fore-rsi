# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Session-root living brief filenames (`operator_intent.md`, `target_profile.md`, etc.) and parsers."""

from __future__ import annotations

import re
from pathlib import Path

__all__ = [
    "OPERATOR_INTENT_FILENAME",
    "REFERENCE_LANDMARKS_FILENAME",
    "TARGET_PROFILE_FILENAME",
    "UPSTREAM_ISSUES_FILENAME",
    "extract_operator_intent_headings",
    "resolve_session_brief_path",
    "split_operator_intent_document",
]

OPERATOR_INTENT_FILENAME = "operator_intent.md"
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
