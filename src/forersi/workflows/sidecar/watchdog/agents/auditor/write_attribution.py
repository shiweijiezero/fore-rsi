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
    "git_head_mutated_in_write_payloads",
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
GIT_HEAD_MUTATION_RE = re.compile(
    r"\bgit\b.*\b(?:commit|reset|checkout|switch|merge|rebase|cherry-pick|revert|pull|am|update-ref|branch\s+-[fM])\b",
    re.IGNORECASE,
)
SHELL_CD_TARGET_RE = re.compile(r"(?:^|[;&|(\s])(?:cd|pushd)\s+(?:--?\s+)?([^\s;&|)]+)")
SHELL_BARE_CD_RE = re.compile(r"(?:^|[;&|(])\s*cd\s*(?:$|[;&|)])")
GIT_DASH_C_TARGET_RE = re.compile(r"\bgit\s+-C\s+([^\s;&|)]+)", re.IGNORECASE)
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
    *,
    source_target_directory: str = "",
    external_workspace_roots: Sequence[Path] = (),
) -> bool:
    """Return `True` when `path_text` or a non-bucket ancestor dir is targeted by an `Auditor` write payload."""
    if not write_payloads:
        return False
    normalized_full = path_text.replace("\\", "/")
    normalized_target = str(resolved_target).replace("\\", "/").rstrip("/")
    normalized_source = source_target_directory.replace("\\", "/").rstrip("/")
    case_insensitive = (
        os.name == "nt"
        or (len(normalized_full) >= 2 and normalized_full[0].isalpha() and normalized_full[1] == ":")
        or (
            len(normalized_source) >= 2
            and normalized_source[0].isalpha()
            and normalized_source[1] == ":"
        )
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
    if relative_posix and normalized_source:
        source_full = f"{normalized_source}/{relative_posix}"
        if source_full not in tokens:
            tokens.append(source_full)

    resolved_cwd: Path | None = None
    with suppress(OSError):
        resolved_cwd = Path.cwd().resolve()
    cwd_relative_posix = ""
    if resolved_cwd is not None:
        with suppress(ValueError):
            cwd_relative_posix = Path(path_text).relative_to(resolved_cwd).as_posix()
        if cwd_relative_posix and "/" in cwd_relative_posix and cwd_relative_posix not in tokens:
            tokens.append(cwd_relative_posix)

    ancestor_tokens = collect_boundary_ancestor_tokens(
        relative_posix,
        resolved_target=resolved_target,
        source_target_directory=normalized_source,
        resolved_cwd=resolved_cwd,
        path_text=path_text,
        external_workspace_roots=external_workspace_roots,
    )

    token_patterns = tuple(
        compile_boundary_path_pattern(token, case_insensitive=case_insensitive) for token in tokens
    )
    ancestor_patterns = tuple(
        compile_boundary_path_pattern(
            ancestor, case_insensitive=case_insensitive, allow_trailing_slash=True
        )
        for ancestor in ancestor_tokens
    )
    cwd_direct_patterns = collect_cwd_external_direct_patterns(
        path_text,
        external_workspace_roots=external_workspace_roots,
        resolved_cwd=resolved_cwd,
        case_insensitive=case_insensitive,
    )
    paired_root_patterns = collect_paired_root_match_patterns(
        path_text,
        relative_posix=relative_posix,
        resolved_target=resolved_target,
        source_target_directory=normalized_source,
        external_workspace_roots=external_workspace_roots,
        resolved_cwd=resolved_cwd,
        case_insensitive=case_insensitive,
    )
    for payload in write_payloads:
        decoded_strings = extract_decoded_payload_strings(payload)
        haystacks = [
            decoded.lower() if case_insensitive else decoded for decoded in decoded_strings
        ]
        for haystack in haystacks:
            if any(pattern.search(haystack) for pattern in token_patterns):
                return True
            if any(pattern.search(haystack) for pattern in ancestor_patterns):
                return True
        if (paired_root_patterns or cwd_direct_patterns) and haystacks:
            combined_haystack = "\n".join(haystacks)
            if (
                cwd_direct_patterns
                and resolved_cwd is not None
                and not payload_targets_directory_away_from_cwd(
                    payload,
                    combined_haystack,
                    resolved_cwd,
                    case_insensitive=case_insensitive,
                )
                and any(pattern.search(combined_haystack) for pattern in cwd_direct_patterns)
            ):
                return True
            for root_patterns, member_patterns in paired_root_patterns:
                if any(pattern.search(combined_haystack) for pattern in root_patterns) and any(
                    pattern.search(combined_haystack) for pattern in member_patterns
                ):
                    return True
    return False


def git_head_mutated_in_write_payloads(
    workspace_root: Path,
    write_payloads: Sequence[str],
) -> bool:
    """Return `True` when `Auditor` ran a `HEAD`-mutating Git command targeting `workspace_root`."""
    if not write_payloads:
        return False
    resolved_root = workspace_root.expanduser().resolve()
    normalized_root = str(resolved_root).replace("\\", "/").rstrip("/")
    case_insensitive = os.name == "nt" or (
        len(normalized_root) >= 2 and normalized_root[0].isalpha() and normalized_root[1] == ":"
    )
    root_tokens = [normalized_root]
    resolved_cwd: Path | None = None
    with suppress(OSError):
        resolved_cwd = Path.cwd().resolve()
    cwd_is_root = resolved_cwd == resolved_root
    if resolved_cwd is not None and not cwd_is_root:
        with suppress(ValueError):
            cwd_root = resolved_root.relative_to(resolved_cwd).as_posix()
            if cwd_root and cwd_root != "." and cwd_root not in root_tokens:
                root_tokens.append(cwd_root)
    root_patterns = tuple(
        compile_boundary_path_pattern(
            token, case_insensitive=case_insensitive, allow_trailing_slash=True
        )
        for token in root_tokens
    )
    for payload in write_payloads:
        decoded_strings = extract_decoded_payload_strings(payload)
        if not decoded_strings:
            continue
        combined = "\n".join(decoded_strings)
        if not GIT_HEAD_MUTATION_RE.search(combined):
            continue
        haystack = combined.lower() if case_insensitive else combined
        if (
            cwd_is_root
            and resolved_cwd is not None
            and not payload_targets_directory_away_from_cwd(
                payload,
                haystack,
                resolved_cwd,
                case_insensitive=case_insensitive,
                check_git_dash_c=True,
            )
        ) or any(pattern.search(haystack) for pattern in root_patterns):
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
    source_target_directory: str = "",
    resolved_cwd: Path | None = None,
    path_text: str = "",
    external_workspace_roots: Sequence[Path] = (),
) -> tuple[str, ...]:
    """Return non-bucket ancestor directory tokens for recursive shell ops like `rm -rf shared/sub`."""
    ancestors: list[str] = []

    def add_token(token: str) -> None:
        if token and token not in ancestors:
            ancestors.append(token)

    if relative_posix and "/" in relative_posix:
        parts = [part for part in relative_posix.split("/") if part]
        if len(parts) >= 3:
            normalized_target = str(resolved_target).replace("\\", "/").rstrip("/")
            normalized_source = source_target_directory.replace("\\", "/").rstrip("/")
            cwd_target_prefix = ""
            if resolved_cwd is not None:
                with suppress(ValueError):
                    cwd_target_prefix = resolved_target.relative_to(resolved_cwd).as_posix()
                    if cwd_target_prefix == ".":
                        cwd_target_prefix = ""
            for depth in range(2, len(parts)):
                rel_ancestor = "/".join(parts[:depth])
                if rel_ancestor in TOP_LEVEL_MUTABLE_BUCKETS:
                    continue
                # Skip exact `workspaces/<workspace_name>` roots so `cd workspaces/<id> && ...`
                # does not attribute concurrent sibling edits inside that workspace.
                if parts[0] == "workspaces" and depth == 2:
                    continue
                add_token(rel_ancestor)
                add_token(f"{normalized_target}/{rel_ancestor}")
                if normalized_source:
                    add_token(f"{normalized_source}/{rel_ancestor}")
                if cwd_target_prefix:
                    add_token(f"{cwd_target_prefix}/{rel_ancestor}")
    elif path_text and external_workspace_roots:
        candidate = Path(path_text)
        for raw_root in external_workspace_roots:
            resolved_root = raw_root.expanduser().resolve()
            with suppress(ValueError):
                ext_rel = candidate.relative_to(resolved_root).as_posix()
                ext_parts = [part for part in ext_rel.split("/") if part]
                if len(ext_parts) < 2:
                    continue
                normalized_root = str(resolved_root).replace("\\", "/").rstrip("/")
                cwd_root_prefix = ""
                if resolved_cwd is not None:
                    with suppress(ValueError):
                        cwd_root_prefix = resolved_root.relative_to(resolved_cwd).as_posix()
                        if cwd_root_prefix == ".":
                            cwd_root_prefix = ""
                for depth in range(1, len(ext_parts)):
                    sub_ancestor = "/".join(ext_parts[:depth])
                    add_token(f"{normalized_root}/{sub_ancestor}")
                    if cwd_root_prefix:
                        add_token(f"{cwd_root_prefix}/{sub_ancestor}")
    return tuple(ancestors)


def compile_boundary_path_pattern(
    token: str,
    *,
    case_insensitive: bool,
    allow_trailing_slash: bool = False,
) -> re.Pattern[str]:
    """Compile a strict boundary-delimited path regex supporting `./`, `a/`, and `b/` prefixes."""
    normalized = token.lower() if case_insensitive else token
    trailing = "/*" if allow_trailing_slash else ""
    return re.compile(
        rf"(?:^|(?<=[\s\"'`,;(=>]))(?:\./|(?:[ab]/))?{re.escape(normalized)}"
        rf"{trailing}(?=$|[\s\"'`,;)|&>\]}}])"
    )


def collect_paired_root_match_patterns(
    path_text: str,
    *,
    relative_posix: str,
    resolved_target: Path,
    source_target_directory: str,
    external_workspace_roots: Sequence[Path],
    resolved_cwd: Path | None,
    case_insensitive: bool,
) -> tuple[tuple[tuple[re.Pattern[str], ...], tuple[re.Pattern[str], ...]], ...]:
    """Build `(root_patterns, member_patterns)` pairs for `cd <bucket_or_repo> && ... <rel>` commands."""
    pairs: list[tuple[tuple[re.Pattern[str], ...], tuple[re.Pattern[str], ...]]] = []

    def append_pair(root_tokens: Sequence[str], member_rel: str) -> None:
        if not root_tokens or not member_rel:
            return
        member_patterns: list[re.Pattern[str]] = [
            compile_boundary_path_pattern(member_rel, case_insensitive=case_insensitive)
        ]
        member_parts = [part for part in member_rel.split("/") if part]
        for depth in range(1, len(member_parts)):
            member_patterns.append(
                compile_boundary_path_pattern(
                    "/".join(member_parts[:depth]),
                    case_insensitive=case_insensitive,
                    allow_trailing_slash=True,
                )
            )
        root_patterns = tuple(
            compile_boundary_path_pattern(
                root_token, case_insensitive=case_insensitive, allow_trailing_slash=True
            )
            for root_token in dict.fromkeys(root_tokens)
        )
        pairs.append((root_patterns, tuple(member_patterns)))

    if relative_posix and "/" in relative_posix:
        parts = [part for part in relative_posix.split("/") if part]
        normalized_target = str(resolved_target).replace("\\", "/").rstrip("/")
        normalized_source = source_target_directory.replace("\\", "/").rstrip("/")
        cwd_target_prefix = ""
        if resolved_cwd is not None:
            with suppress(ValueError):
                cwd_target_prefix = resolved_target.relative_to(resolved_cwd).as_posix()
                if cwd_target_prefix == ".":
                    cwd_target_prefix = ""
        in_session_buckets: list[str] = []
        if parts[0] in {"shared", "knowledge_base"}:
            in_session_buckets.append(parts[0])
            if (
                parts[0] == "knowledge_base"
                and len(parts) >= 3
                and parts[1] in {"knowledge", "meta-knowledge"}
            ):
                in_session_buckets.append(f"knowledge_base/{parts[1]}")
        elif parts[0] == "workspaces" and len(parts) >= 3:
            in_session_buckets.append(f"workspaces/{parts[1]}")
        for bucket in in_session_buckets:
            bucket_prefix = f"{bucket}/"
            if not relative_posix.startswith(bucket_prefix):
                continue
            member_rel = relative_posix[len(bucket_prefix) :]
            bucket_roots = [bucket, f"{normalized_target}/{bucket}"]
            if normalized_source:
                bucket_roots.append(f"{normalized_source}/{bucket}")
            if cwd_target_prefix:
                bucket_roots.append(f"{cwd_target_prefix}/{bucket}")
            append_pair(bucket_roots, member_rel)

    if external_workspace_roots:
        candidate = Path(path_text)
        for raw_root in external_workspace_roots:
            resolved_root = raw_root.expanduser().resolve()
            try:
                ext_rel = candidate.relative_to(resolved_root).as_posix()
            except ValueError:
                continue
            if not ext_rel:
                continue
            root_tokens = [str(resolved_root).replace("\\", "/").rstrip("/")]
            if resolved_cwd is not None:
                with suppress(ValueError):
                    cwd_root = resolved_root.relative_to(resolved_cwd).as_posix()
                    if cwd_root and cwd_root != "." and cwd_root not in root_tokens:
                        root_tokens.append(cwd_root)
            append_pair(root_tokens, ext_rel)
    return tuple(pairs)


def collect_cwd_external_direct_patterns(
    path_text: str,
    *,
    external_workspace_roots: Sequence[Path],
    resolved_cwd: Path | None,
    case_insensitive: bool,
) -> tuple[re.Pattern[str], ...]:
    """Return relative file/ancestor patterns when `resolved_cwd` itself is an external `#0` workspace root."""
    if resolved_cwd is None or not external_workspace_roots:
        return ()
    candidate = Path(path_text)
    patterns: list[re.Pattern[str]] = []
    seen_tokens: set[str] = set()
    for raw_root in external_workspace_roots:
        resolved_root = raw_root.expanduser().resolve()
        if resolved_root != resolved_cwd:
            continue
        try:
            ext_rel = candidate.relative_to(resolved_root).as_posix()
        except ValueError:
            continue
        if not ext_rel or ext_rel == ".":
            continue
        if ext_rel not in seen_tokens:
            seen_tokens.add(ext_rel)
            patterns.append(
                compile_boundary_path_pattern(ext_rel, case_insensitive=case_insensitive)
            )
        ext_parts = [part for part in ext_rel.split("/") if part]
        for depth in range(1, len(ext_parts)):
            sub_ancestor = "/".join(ext_parts[:depth])
            if sub_ancestor not in seen_tokens:
                seen_tokens.add(sub_ancestor)
                patterns.append(
                    compile_boundary_path_pattern(
                        sub_ancestor,
                        case_insensitive=case_insensitive,
                        allow_trailing_slash=True,
                    )
                )
    return tuple(patterns)


def payload_targets_directory_away_from_cwd(
    payload: str,
    combined_haystack: str,
    resolved_cwd: Path,
    *,
    case_insensitive: bool,
    check_git_dash_c: bool = False,
) -> bool:
    """Return `True` when a shell payload redirects working directory (`cd`/`pushd`/`git -C`) away from `resolved_cwd`."""
    normalized_cwd = str(resolved_cwd).replace("\\", "/").rstrip("/")
    if case_insensitive:
        normalized_cwd = normalized_cwd.lower()

    shell_text = combined_haystack
    try:
        parsed_payload = json.loads(payload)
    except ValueError:
        parsed_payload = None
    if isinstance(parsed_payload, dict):
        extracted = extract_shell_command_text(parsed_payload)
        if not extracted:
            # Non-shell structured write tool call (e.g. `edit_file` prose mentioning `cd docs`).
            return False
        shell_text = extracted.lower() if case_insensitive else extracted

    if SHELL_BARE_CD_RE.search(shell_text):
        return True
    patterns: tuple[re.Pattern[str], ...] = (
        (SHELL_CD_TARGET_RE, GIT_DASH_C_TARGET_RE) if check_git_dash_c else (SHELL_CD_TARGET_RE,)
    )
    for pattern in patterns:
        for match in pattern.finditer(shell_text):
            raw_destination = match.group(1).strip("\"'").replace("\\", "/").rstrip("/")
            if case_insensitive:
                raw_destination = raw_destination.lower()
            if not raw_destination or raw_destination in {".", "./"}:
                continue
            if raw_destination == normalized_cwd:
                continue
            return True
    return False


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
