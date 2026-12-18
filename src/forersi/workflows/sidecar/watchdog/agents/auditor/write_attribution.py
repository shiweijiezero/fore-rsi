# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Four-harness `AuditorAgent` transcript write-tool attribution for concurrent Watchdog rollbacks.

Streams appended `Auditor` conversation transcripts (`pi`, `codex`, `claude`, `agy`) from recorded
pre-review byte offsets and matches only genuine write/edit/mutating-shell tool payloads against
changed disk paths so concurrent teammates' `shared/` and `knowledge_base/` writes are preserved.
"""

from __future__ import annotations

import json
import os
import re
import shlex
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING

from forersi.agent_runtimes.saved_transcript import (
    discover_saved_members,
    list_saved_member_transcript_files,
)

from ...checkpoint import AUDITORS_WORKGROUP_NAME

if TYPE_CHECKING:
    from .agent import AuditorAgent

__all__ = [
    "capture_auditor_transcript_offsets",
    "collect_auditor_write_tool_payloads",
    "discover_saved_auditor_transcript_files",
    "path_referenced_in_write_payloads",
]

WRITE_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "write_file",
        "write_to_file",
        "edit_file",
        "replace_file_content",
        "multi_replace_file_content",
        "apply_patch",
        "patch_file",
        "create_file",
        "delete_file",
        "str_replace_editor",
        "str_replace_based_edit_tool",
        "write",
        "edit",
        "multiedit",
        "notebookedit",
        "file_change",
        "filechange",
    }
)
SHELL_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "bash",
        "run_command",
        "shell_command",
        "exec_command",
        "shell",
        "command_execution",
        "commandexecution",
        "local_shell_call",
        "terminal",
    }
)
READ_ONLY_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "read_file",
        "view_file",
        "view_file_outline",
        "view_code_item",
        "read",
        "grep",
        "grep_search",
        "glob",
        "find_by_name",
        "list_dir",
        "ls",
        "read_resource",
        "list_resources",
        "search_web",
        "read_url_content",
    }
)
READ_ONLY_SHELL_PREFIX_RE = re.compile(
    r"^\s*(?:cat|head|tail|less|more|ls|ll|find|rg|grep|egrep|fgrep|stat|wc|file|du|df|pwd|"
    r"git\s+(?:status|diff|log|show|rev-parse|branch|ls-files|cat-file))\b"
)
SHELL_CONTROL_OR_REDIRECT_RE = re.compile(r"(?:&&|\|\||[;|><`\r\n]|\$\()")
FIND_MUTATION_FLAG_RE = re.compile(
    r"(?:^|\s)-(?:delete|exec|execdir|ok|okdir|fprint0?|fprintf|fls)\b"
)
GIT_OUTPUT_FLAG_RE = re.compile(r"(?:^|\s)(?:-o|--output)(?:=|\s|$)")
TOP_LEVEL_MUTABLE_BUCKETS: frozenset[str] = frozenset(
    {
        "shared",
        "knowledge_base",
        "knowledge_base/knowledge",
        "knowledge_base/meta-knowledge",
        "workspaces",
    }
)


def capture_auditor_transcript_offsets(auditor: AuditorAgent | None) -> dict[str, int]:
    """Record byte offsets across `auditor`'s native conversation transcript files."""
    if auditor is None:
        return {}
    offsets: dict[str, int] = {}
    with suppress(OSError):
        for transcript_file in auditor.agent_runtime.conversation_files():
            if transcript_file.is_file():
                resolved = transcript_file.resolve()
                offsets[str(resolved)] = resolved.stat().st_size
    return offsets


def discover_saved_auditor_transcript_files(sidecar_session_dir: Path) -> tuple[Path, ...]:
    """Return saved conversation JSONL files owned by `auditors/*` under `sidecar_session_dir`."""
    resolved_sidecar = sidecar_session_dir.expanduser().resolve()
    if not resolved_sidecar.is_dir():
        return ()
    auditor_members: list[tuple[str, str]] = [
        pair
        for pair in sorted(discover_saved_members(resolved_sidecar))
        if pair[0] == AUDITORS_WORKGROUP_NAME
    ]
    if (AUDITORS_WORKGROUP_NAME, "auditor-1") not in auditor_members:
        auditor_members.append((AUDITORS_WORKGROUP_NAME, "auditor-1"))
    discovered: list[Path] = []
    for workgroup_name, agent_name in auditor_members:
        with suppress(OSError, ValueError):
            for transcript_file in list_saved_member_transcript_files(
                resolved_sidecar,
                workgroup_name,
                agent_name,
            ):
                if transcript_file.is_file():
                    resolved_file = transcript_file.resolve()
                    if resolved_file not in discovered:
                        discovered.append(resolved_file)
    return tuple(discovered)


def collect_auditor_write_tool_payloads(
    auditor: AuditorAgent | None,
    baseline_offsets: dict[str, int],
    *,
    sidecar_session_dir: Path | None = None,
) -> tuple[tuple[str, ...], bool]:
    """Stream `auditor`'s appended transcripts to EOF and return `(write_payloads, has_readable_transcript)`."""
    candidate_files: list[Path] = []
    if auditor is not None:
        with suppress(OSError):
            for transcript_file in auditor.agent_runtime.conversation_files():
                if transcript_file.is_file():
                    resolved = transcript_file.resolve()
                    if resolved not in candidate_files:
                        candidate_files.append(resolved)
    for raw_transcript_path in baseline_offsets:
        candidate = Path(raw_transcript_path)
        if candidate.is_file():
            resolved = candidate.resolve()
            if resolved not in candidate_files:
                candidate_files.append(resolved)
    if sidecar_session_dir is not None:
        for saved_file in discover_saved_auditor_transcript_files(sidecar_session_dir):
            if saved_file not in candidate_files:
                candidate_files.append(saved_file)

    payloads: list[str] = []
    readable_count = 0
    for resolved in candidate_files:
        start_offset = resolve_transcript_baseline_offset(resolved, baseline_offsets)
        try:
            file_size = resolved.stat().st_size
            with resolved.open("rb") as handle:
                readable_count += 1
                if 0 < start_offset <= file_size:
                    handle.seek(start_offset)
                for raw_line in handle:
                    decoded_line = raw_line.decode("utf-8", errors="ignore").strip()
                    if not decoded_line:
                        continue
                    try:
                        parsed = json.loads(decoded_line)
                    except ValueError:
                        continue
                    extract_write_payloads_from_json(parsed, payloads)
        except OSError:
            continue
    return tuple(payloads), readable_count > 0


def path_referenced_in_write_payloads(
    path_text: str,
    resolved_target: Path,
    write_payloads: Sequence[str],
) -> bool:
    """Return `True` when `path_text` or a non-bucket ancestor dir is targeted by an `Auditor` write payload."""
    if not write_payloads:
        return False
    normalized_full = path_text.replace("\\", "/")
    normalized_target = str(resolved_target).replace("\\", "/").rstrip("/")
    case_insensitive = os.name == "nt" or (
        len(normalized_full) >= 2 and normalized_full[0].isalpha() and normalized_full[1] == ":"
    )
    tokens: list[str] = [normalized_full]
    relative_posix = ""
    with suppress(ValueError):
        relative_posix = Path(path_text).relative_to(resolved_target).as_posix()
    if not relative_posix and normalized_target:
        target_prefix = f"{normalized_target}/"
        if case_insensitive:
            if normalized_full.lower().startswith(target_prefix.lower()):
                relative_posix = normalized_full[len(target_prefix) :]
        elif normalized_full.startswith(target_prefix):
            relative_posix = normalized_full[len(target_prefix) :]
    if relative_posix and relative_posix not in tokens:
        tokens.append(relative_posix)

    ancestor_tokens = collect_boundary_ancestor_tokens(
        relative_posix,
        resolved_target=resolved_target,
    )

    token_patterns = tuple(
        re.compile(
            rf"(?:^|(?<=[\s\"'`,;(=>]))(?:\./)?{re.escape(token.lower() if case_insensitive else token)}"
            rf"(?=$|[\s\"'`,;)|&>\]}}])"
        )
        for token in tokens
    )
    ancestor_patterns = tuple(
        re.compile(
            rf"(?:^|(?<=[\s\"'`,;(=>]))(?:\./)?{re.escape(ancestor.lower() if case_insensitive else ancestor)}"
            rf"/*(?=$|[\s\"'`,;)|&>\]}}])"
        )
        for ancestor in ancestor_tokens
    )
    for payload in write_payloads:
        for decoded_text in extract_decoded_payload_strings(payload):
            haystack = decoded_text.lower() if case_insensitive else decoded_text
            if any(pattern.search(haystack) for pattern in token_patterns):
                return True
            if any(pattern.search(haystack) for pattern in ancestor_patterns):
                return True
    return False


def resolve_transcript_baseline_offset(
    resolved_transcript: Path,
    baseline_offsets: Mapping[str, int],
) -> int:
    """Resolve the pre-review byte offset for `resolved_transcript`, falling back by conversation filename/UUID on relocation."""
    exact = baseline_offsets.get(str(resolved_transcript))
    if exact is not None:
        return exact
    transcript_name = resolved_transcript.name
    if transcript_name == "transcript.jsonl":
        parts = resolved_transcript.parts
        if len(parts) >= 4 and parts[-3] == ".system_generated":
            conversation_uuid = parts[-4]
            for saved_key, offset in baseline_offsets.items():
                saved_parts = tuple(
                    segment for segment in saved_key.replace("\\", "/").split("/") if segment
                )
                if (
                    len(saved_parts) >= 4
                    and saved_parts[-1] == "transcript.jsonl"
                    and saved_parts[-3] == ".system_generated"
                    and saved_parts[-4] == conversation_uuid
                ):
                    return offset
        return 0
    for saved_key, offset in baseline_offsets.items():
        saved_name = saved_key.replace("\\", "/").rsplit("/", 1)[-1]
        if saved_name == transcript_name:
            return offset
    return 0


def collect_boundary_ancestor_tokens(
    relative_posix: str,
    *,
    resolved_target: Path,
) -> tuple[str, ...]:
    """Return non-bucket ancestor directory tokens for recursive shell ops like `rm -rf shared/sub`."""
    if not relative_posix or "/" not in relative_posix:
        return ()
    parts = [part for part in relative_posix.split("/") if part]
    if len(parts) < 3:
        return ()
    normalized_target = str(resolved_target).replace("\\", "/").rstrip("/")
    ancestors: list[str] = []
    for depth in range(2, len(parts)):
        rel_ancestor = "/".join(parts[:depth])
        if rel_ancestor in TOP_LEVEL_MUTABLE_BUCKETS:
            continue
        # Skip exact `workspaces/<workspace_name>` roots so `cd workspaces/<id> && ...`
        # does not attribute concurrent sibling edits inside that workspace.
        if parts[0] == "workspaces" and depth == 2:
            continue
        if rel_ancestor not in ancestors:
            ancestors.append(rel_ancestor)
        full_ancestor = f"{normalized_target}/{rel_ancestor}"
        if full_ancestor not in ancestors:
            ancestors.append(full_ancestor)
    return tuple(ancestors)


def extract_write_payloads_from_json(node: object, payloads: list[str]) -> None:
    """Recursively collect argument/command strings from mutating tool calls in a JSON transcript record."""
    if isinstance(node, list):
        for item in node:
            extract_write_payloads_from_json(item, payloads)
        return
    if not isinstance(node, dict):
        return

    raw_role = str(node.get("role") or "").strip().lower()
    raw_type = str(node.get("type") or "").strip().lower()
    if raw_role in {"toolresult", "tool", "tool_result"} or raw_type in {
        "tool_result",
        "toolresult",
        "function_call_output",
        "custom_tool_call_output",
        "local_shell_call_output",
        "tool_response",
        "function_response",
        "generic",
    }:
        return

    tool_name = ""
    for name_key in ("name", "tool_name", "toolName", "type"):
        raw_name = node.get(name_key)
        if isinstance(raw_name, str) and raw_name.strip():
            lowered_name = raw_name.strip().lower()
            if (
                lowered_name in WRITE_TOOL_NAMES
                or lowered_name in SHELL_TOOL_NAMES
                or lowered_name in READ_ONLY_TOOL_NAMES
            ):
                tool_name = lowered_name
                break

    if tool_name in READ_ONLY_TOOL_NAMES:
        return
    if tool_name in WRITE_TOOL_NAMES:
        payloads.append(json.dumps(node, ensure_ascii=False))
        return
    if tool_name in SHELL_TOOL_NAMES:
        serialized = json.dumps(node, ensure_ascii=False)
        command_text = extract_shell_command_text(node)
        if not command_text or is_potentially_mutating_shell_command(command_text):
            payloads.append(serialized)
        return

    for child_value in node.values():
        if isinstance(child_value, (dict, list)):
            extract_write_payloads_from_json(child_value, payloads)


def unwrap_json_quoted_command(raw_value: str) -> str:
    """Unwrap Antigravity JSON-encoded string literals such as `\"cat shared/profile.md\"`."""
    current = raw_value.strip()
    for _ in range(2):
        if len(current) >= 2 and current[0] == '"' and current[-1] == '"':
            try:
                decoded = json.loads(current)
            except ValueError:
                break
            if isinstance(decoded, str):
                current = decoded.strip()
                continue
        break
    return current


def normalize_shell_command_value(raw_value: object) -> str:
    """Normalize string or argv-list shell commands (including `bash -lc <cmd>`) into plain command text."""
    if isinstance(raw_value, str):
        return unwrap_json_quoted_command(raw_value)
    if isinstance(raw_value, list):
        tokens = [str(token) for token in raw_value if isinstance(token, str) and token]
        if not tokens:
            return ""
        shell_basename = Path(tokens[0]).name.lower()
        if shell_basename in {"sh", "bash", "zsh", "dash", "fish", "cmd", "cmd.exe"}:
            for index, token in enumerate(tokens[1:], 1):
                if token in {"-c", "-lc", "-cl", "/c", "/C"} and index + 1 < len(tokens):
                    return unwrap_json_quoted_command(tokens[index + 1])
        return shlex.join(tokens)
    return ""


def extract_shell_command_text(node: dict[str, object]) -> str:
    """Extract command text from common shell tool call JSON shapes across all 4 harnesses."""
    for direct_key in ("command", "cmd", "CommandLine", "script"):
        normalized = normalize_shell_command_value(node.get(direct_key))
        if normalized:
            return normalized
    for container_key in ("action", "input", "arguments", "args", "parameters"):
        container = node.get(container_key)
        if isinstance(container, str) and container.strip():
            try:
                decoded = json.loads(container)
            except ValueError:
                return unwrap_json_quoted_command(container)
            if isinstance(decoded, dict):
                nested = extract_shell_command_text(decoded)
                if nested:
                    return nested
            elif isinstance(decoded, (str, list)):
                normalized = normalize_shell_command_value(decoded)
                if normalized:
                    return normalized
        elif isinstance(container, dict):
            nested = extract_shell_command_text(container)
            if nested:
                return nested
    return ""


def is_potentially_mutating_shell_command(command_text: str) -> bool:
    """Return `False` only for single unchained read-only commands without mutating flags or redirections."""
    stripped = command_text.strip()
    if not stripped:
        return False
    if SHELL_CONTROL_OR_REDIRECT_RE.search(stripped):
        return True
    if not READ_ONLY_SHELL_PREFIX_RE.match(stripped):
        return True
    first_token = stripped.split(None, 1)[0]
    if first_token == "find" and FIND_MUTATION_FLAG_RE.search(stripped):
        return True
    return bool(first_token == "git" and GIT_OUTPUT_FLAG_RE.search(stripped))


def extract_decoded_payload_strings(payload: str) -> list[str]:
    """Decode JSON-serialized tool-call payloads into plain normalized strings without escape artifacts."""
    strings: list[str] = []

    def collect(node: object, depth: int) -> None:
        if isinstance(node, str):
            stripped = node.strip()
            if depth < 3 and stripped and stripped[0] in {'"', "{", "["}:
                try:
                    decoded = json.loads(stripped)
                except ValueError:
                    decoded = None
                if isinstance(decoded, (str, dict, list)):
                    collect(decoded, depth + 1)
                    return
            strings.append(node.replace("\\", "/"))
            return
        if isinstance(node, list):
            for item in node:
                collect(item, depth)
            return
        if isinstance(node, dict):
            for child in node.values():
                if isinstance(child, (str, dict, list)):
                    collect(child, depth)

    collect(payload, 0)
    return strings
