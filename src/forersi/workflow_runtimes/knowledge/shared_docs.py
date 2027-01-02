# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Scoped session message space (`global`, `workgroup`, `member`) under `<session>/runtime/messages/`."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from forersi.utils.paths import exclusive_file_lock, write_private_text
from forersi.workflow_runtimes.knowledge.research_corpus import (
    NATIVE_SEARCH_HARNESSES,
    NETWORK_REACHABILITY_ENV_VAR,
    RESEARCH_MANIFEST_FILENAME,
    NetworkReachability,
    append_research_manifest_entry,
    count_cached_corpus_entries,
    list_cached_corpus_entries,
    probe_network_reachability,
    research_manifest_path,
)
from forersi.workflow_runtimes.knowledge.session_briefs import (
    OPERATOR_INTENT_FILENAME,
    OPERATOR_INTENT_STATE_FILENAME,
    REFERENCE_LANDMARKS_FILENAME,
    TARGET_PROFILE_FILENAME,
    UPSTREAM_ISSUES_FILENAME,
    bump_operator_intent_revision,
    extract_operator_intent_headings,
    read_operator_intent_revision,
    resolve_session_brief_path,
    split_operator_intent_document,
)

__all__ = [
    "MESSAGES_DIR_NAME",
    "MESSAGE_HEADER_RE",
    "NATIVE_SEARCH_HARNESSES",
    "NETWORK_REACHABILITY_ENV_VAR",
    "OPERATOR_INTENT_FILENAME",
    "OPERATOR_INTENT_STATE_FILENAME",
    "REFERENCE_LANDMARKS_FILENAME",
    "RESEARCH_MANIFEST_FILENAME",
    "TARGET_PROFILE_FILENAME",
    "UPSTREAM_ISSUES_FILENAME",
    "WORKGROUPS_SHARED_DIR_NAME",
    "NetworkReachability",
    "SharedDocEntry",
    "SharedDocs",
    "SharedVisibilityScope",
    "append_research_manifest_entry",
    "bump_operator_intent_revision",
    "count_cached_corpus_entries",
    "extract_operator_intent_headings",
    "list_cached_corpus_entries",
    "normalize_team_message_newlines",
    "probe_network_reachability",
    "read_operator_intent_revision",
    "research_manifest_path",
    "resolve_session_brief_path",
    "split_operator_intent_document",
]

type SharedVisibilityScope = Literal["global", "workgroup", "member"]

MESSAGES_DIR_NAME = "messages"
WORKGROUPS_SHARED_DIR_NAME = "workgroups"
MAX_SHARED_PREVIEW_BYTES = 512 * 1024

_SAFE_TOKEN_RE = re.compile(r"[^A-Za-z0-9._-]+")
MESSAGE_HEADER_RE = re.compile(
    r"^###\s+\[([0-9]{4}-([0-9]{2}-[0-9]{2}\s+[0-9]{2}:[0-9]{2})(?::[0-9]{2})?)\]\s+`?([^`\n]+?)`?\s*->\s*`?([^`\n]+?)`?\s*$",
    flags=re.MULTILINE,
)
_INLINE_MARKDOWN_LINK_RE = re.compile(r"\[([^\[\]\n]+)\]\([^()\n]+\)")
_INLINE_MARKDOWN_EMPH_RE = re.compile(r"(\*\*|__)(.+?)\1")


@dataclass(frozen=True, slots=True)
class SharedDocEntry:
    """Metadata, visibility scope, and disk location for one readable channel in `<session>/runtime/messages/`."""

    key: str
    title: str
    summary: str
    group: str
    badge: str
    path: Path
    root: Path
    is_markdown: bool
    scope: SharedVisibilityScope = "global"
    audience: str = "global"
    is_message_channel: bool = False
    message_count: int = 0
    latest_timestamp: str = ""

    @property
    def scope_label(self) -> str:
        """Return a concise audience tag (`global`, `workgroup:<wg>`, or `member:<target>`)."""
        if self.scope == "global":
            return "global"
        return f"{self.scope}:{self.audience}"


class SharedDocs:
    """Manage scoped team message boards (`global`, `workgroup`, `member`) under `<session>/runtime/messages/`.

    Directory visibility layout under `<session>/runtime/messages/`:
        - `runtime/messages/global.md`                     --> `scope="global"`, `audience="global"`
        - `runtime/messages/workgroups/<wg>.md`            --> `scope="workgroup"`, `audience="<wg>"`
        - `runtime/messages/direct/<wg>--<agent>.md`       --> `scope="member"`, `audience="<wg>/<agent>"`
    """

    def __init__(self, session_directory: Path) -> None:
        """Bind `<session>/runtime/messages/` for `session_directory`."""
        self.session_directory = session_directory.resolve()
        self.messages_directory = self.session_directory / "runtime" / MESSAGES_DIR_NAME
        self._entry_cache: dict[tuple[Path, int, int, str, str], SharedDocEntry] = {}

    def append_message(
        self,
        *,
        sender: str,
        scope: SharedVisibilityScope,
        audience: str,
        message: str,
    ) -> Path:
        """Append a timestamped Markdown message under `<session>/runtime/messages/` matching `(scope, audience)`."""
        stamp = datetime.now(UTC).astimezone().strftime("%Y-%m-%d %H:%M:%S")
        messages_root = self.messages_directory
        if scope == "global":
            channel_path = messages_root / "global.md"
            heading = "# Global Team Messages\n"
            target_label = "global"
        elif scope == "workgroup":
            wg_token = _sanitize_scope_token(audience)
            channel_path = messages_root / WORKGROUPS_SHARED_DIR_NAME / f"{wg_token}.md"
            heading = f"# Workgroup Messages ({audience})\n"
            target_label = f"workgroup:{audience}"
        else:
            if "/" in audience:
                wg_part, agent_part = audience.split("/", 1)
                file_stem = f"{_sanitize_scope_token(wg_part)}--{_sanitize_scope_token(agent_part)}"
            else:
                file_stem = _sanitize_scope_token(audience)
            channel_path = messages_root / "direct" / f"{file_stem}.md"
            heading = f"# Direct Messages ({audience})\n"
            target_label = f"member:{audience}"

        channel_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        lock_path = channel_path.parent / f".{channel_path.name}.lock"
        with exclusive_file_lock(lock_path, timeout_seconds=10.0):
            existing = (
                channel_path.read_text(encoding="utf-8", errors="replace").rstrip()
                if channel_path.is_file()
                else heading.rstrip()
            )
            block = f"\n\n### [{stamp}] `{sender}` -> `{target_label}`\n\n{message.strip()}\n"
            write_private_text(channel_path, existing + block)
        return channel_path.resolve()

    def list_entries(
        self,
        *,
        viewer_workgroup: str | None = None,
        viewer_member: str | None = None,
        include_messages: bool = True,
    ) -> list[SharedDocEntry]:
        """List readable message channels under `<session>/runtime/messages/` filtered by scope."""
        if not include_messages or not self.messages_directory.is_dir():
            return []
        if len(self._entry_cache) > 2048:
            self._entry_cache.clear()

        oversight_view = viewer_workgroup is None and viewer_member is None
        entries: list[SharedDocEntry] = []
        seen_rel_keys: set[str] = set()
        walk_root = self.messages_directory.resolve()
        rel_base = (self.session_directory / "runtime").resolve()
        for root_str, dirnames, filenames in os.walk(walk_root):
            dirnames[:] = sorted(
                d for d in dirnames if not d.startswith(".") and d != "__pycache__"
            )
            root_path = Path(root_str)
            for fname in sorted(filenames):
                if fname.startswith("."):
                    continue
                path = root_path / fname
                if path.suffix.lower() not in (".md", ".markdown"):
                    continue
                try:
                    resolved = path.resolve()
                    if not resolved.is_relative_to(walk_root):
                        continue
                    st = resolved.stat()
                except OSError:
                    continue
                if st.st_size == 0:
                    continue
                rel = resolved.relative_to(rel_base)
                rel_posix = rel.as_posix()
                if rel_posix in seen_rel_keys:
                    continue
                scope, audience, is_msg, group = _classify_shared_path(rel)
                if not oversight_view and (
                    (scope == "workgroup" and audience != viewer_workgroup)
                    or (scope == "member" and audience != viewer_member)
                ):
                    continue
                seen_rel_keys.add(rel_posix)
                scope_tag = "global" if scope == "global" else f"{scope}:{audience}"
                cache_key = (resolved, st.st_mtime_ns, st.st_size, scope_tag, group)
                cached_entry = self._entry_cache.get(cache_key)
                if cached_entry is None:
                    cached_entry = _build_shared_entry(
                        key=f"runtime/{rel_posix}",
                        group=group,
                        badge=f"{scope_tag}  runtime/{rel_posix}  {_format_byte_size(st.st_size)}",
                        path=resolved,
                        root=rel_base,
                        scope=scope,
                        audience=audience,
                        is_message_channel=is_msg,
                    )
                    self._entry_cache[cache_key] = cached_entry
                entries.append(cached_entry)

        entries.sort(
            key=lambda e: (
                0
                if e.group == ""
                else (1 if e.is_message_channel else (2 if e.scope == "workgroup" else 3)),
                e.group,
                e.key,
            )
        )
        return entries


def normalize_team_message_newlines(text: str) -> str:
    """Restore literal `\\n` line breaks only when a single-line tool payload double-escaped them."""
    if "\n" in text or "\r" in text or "\\n" not in text:
        return text
    return re.sub(
        r"`[^`]*`|\\r\\n|\\n",
        lambda match: match.group(0) if match.group(0).startswith("`") else "\n",
        text,
    )


# ------------------------------------------------------------------
# Internal message channel classification and Markdown preview helpers
# ------------------------------------------------------------------


def _classify_shared_path(rel: Path) -> tuple[SharedVisibilityScope, str, bool, str]:
    parts = rel.parts
    if len(parts) >= 2 and parts[0] == WORKGROUPS_SHARED_DIR_NAME:
        wg = parts[1]
        return ("workgroup", wg, False, f"workgroup:{wg}")
    if len(parts) >= 2 and parts[0] == MESSAGES_DIR_NAME:
        if len(parts) == 2 and parts[1] == "global.md":
            return ("global", "global", True, "messages (global)")
        if len(parts) >= 3 and parts[1] == WORKGROUPS_SHARED_DIR_NAME:
            wg = Path(parts[2]).stem
            return ("workgroup", wg, True, f"workgroup:{wg}")
        if len(parts) >= 3 and parts[1] == "direct":
            stem = Path(parts[2]).stem
            audience = stem.replace("--", "/", 1) if "--" in stem else stem
            return ("member", audience, True, "messages (direct)")
        return ("global", "global", True, "messages (global)")
    group = parts[0] if len(parts) > 1 else ""
    return ("global", "global", False, group)


def _sanitize_scope_token(raw: str) -> str:
    cleaned = _SAFE_TOKEN_RE.sub("-", raw.strip()).strip("._-")
    if not cleaned:
        raise ValueError(f"Scope identifier must contain alphanumeric characters: {raw!r}")
    return cleaned


def _build_shared_entry(
    *,
    key: str,
    group: str,
    badge: str,
    path: Path,
    root: Path,
    scope: SharedVisibilityScope = "global",
    audience: str = "global",
    is_message_channel: bool = False,
) -> SharedDocEntry:
    title = path.name
    summary = ""
    head = ""
    tail = ""
    raw_text = ""
    try:
        file_size = path.stat().st_size
        if file_size <= MAX_SHARED_PREVIEW_BYTES:
            raw_text = path.read_text(encoding="utf-8", errors="replace")
            head = raw_text[:4096]
            tail = raw_text[-16384:] if len(raw_text) > 16384 else raw_text
        else:
            with path.open("rb") as handle:
                head = handle.read(4096).decode("utf-8", errors="replace")
                if is_message_channel:
                    handle.seek(max(0, file_size - 32768))
                    tail = handle.read(32768).decode("utf-8", errors="replace")
    except OSError:
        head = tail = raw_text = ""

    message_count = 0
    latest_timestamp = ""
    if head:
        lines = [line.strip() for line in head.splitlines()]
        for line in lines:
            if line.startswith("#") and (heading := re.sub(r"^#+\s*", "", line).strip()):
                title = heading
                break
        if is_message_channel and (raw_text or tail):
            scan_text = raw_text or tail
            header_matches = list(MESSAGE_HEADER_RE.finditer(scan_text))
            message_count = len(header_matches)
            latest_sender = ""
            if header_matches:
                latest_timestamp = header_matches[-1].group(2)
                latest_sender = header_matches[-1].group(3).strip().rsplit("/", 1)[-1]
                last_body = scan_text[header_matches[-1].end() :].strip()
            else:
                last_body = scan_text[-4096:]
            body_candidates = [
                cleaned
                for ln in last_body.splitlines()
                if ln.strip()
                and not ln.lstrip().startswith(("#", "---", "<!--", "```"))
                and (cleaned := _clean_shared_preview_line(ln))
            ]
            if body_candidates:
                lead = " ".join(body_candidates[:2])
                summary = (f"{latest_sender}: {lead}" if latest_sender else lead)[:180]
        else:
            body_lines: list[str] = []
            for line in lines:
                if not line or line.startswith(("#", "|", "```", "---", "<!--")):
                    if body_lines:
                        break
                    continue
                if cleaned := _clean_shared_preview_line(line):
                    body_lines.append(cleaned)
                    if sum(len(part) for part in body_lines) >= 160:
                        break
            summary = " ".join(body_lines)

    return SharedDocEntry(
        key=key,
        title=title,
        summary=summary,
        group=group,
        badge=badge,
        path=path,
        root=root,
        is_markdown=True,
        scope=scope,
        audience=audience,
        is_message_channel=is_message_channel,
        message_count=message_count,
        latest_timestamp=latest_timestamp,
    )


def _clean_shared_preview_line(line: str) -> str:
    cleaned = re.sub(r"^\s*(?:>+|\#{1,6}|[-*+•]|\d+\.)\s+", "", line.strip())
    cleaned = _INLINE_MARKDOWN_LINK_RE.sub(r"\1", cleaned)
    cleaned = _INLINE_MARKDOWN_EMPH_RE.sub(r"\2", cleaned)
    return " ".join(cleaned.replace("`", "").split())


def _format_byte_size(num_bytes: int) -> str:
    if num_bytes < 1024:
        return f"{num_bytes} B"
    return f"{num_bytes / 1024:.1f} KB"
