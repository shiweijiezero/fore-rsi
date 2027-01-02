# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Cross-organization thinking-signature scrubbing on real Pi and Claude Code JSONL transcripts."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path

from forersi.utils.paths import exclusive_file_lock, read_json_object, write_private_text
from forersi.workflow_runtimes.exploration_pool.task_state import normalize_budget_harness_key

from .profile_store import SavedAccountProfile
from .session_keys import normalize_member_base_seat, session_harness_dir

__all__ = [
    "sanitize_cross_org_thinking_signatures",
    "strip_codex_encrypted_content_fields",
]


def strip_codex_encrypted_content_fields(payload: object) -> bool:
    """Recursively drop OpenAI Workspace-bound `encrypted_content` keys while preserving `summary`."""
    mutated = False
    if isinstance(payload, dict):
        if "encrypted_content" in payload:
            payload.pop("encrypted_content", None)
            if payload.get("type") == "reasoning" and not isinstance(payload.get("summary"), list):
                payload["summary"] = []
            mutated = True
        for value in payload.values():
            if strip_codex_encrypted_content_fields(value):
                mutated = True
    elif isinstance(payload, list):
        for entry in payload:
            if strip_codex_encrypted_content_fields(entry):
                mutated = True
    return mutated


_THINKING_SIGNATURE_FIELDS = frozenset(
    {
        "signature",
        "thinkingSignature",
        "thoughtSignature",
        "thought_signature",
        "encrypted_content",
    }
)
# Metadata keys that may sit directly on non-thinking assistant blocks (e.g. Gemini `thoughtSignature`
# on a `toolCall` block) — strictly excludes generic `"signature"` and never descends into tool payloads.
_BLOCK_METADATA_SIGNATURE_FIELDS = frozenset(
    {
        "thinkingSignature",
        "thoughtSignature",
        "thought_signature",
        "encrypted_content",
    }
)
_SCRUBBED_THINKING_PLACEHOLDER = "[thinking omitted across account switch]"


def sanitize_cross_org_thinking_signatures(
    harness_key: str,
    workflow_directory: Path | None,
    workgroup_name: str,
    agent_name: str,
    *,
    old_profile: SavedAccountProfile | None = None,
    new_profile: SavedAccountProfile | None = None,
    force: bool = False,
    raise_on_error: bool = False,
) -> int:
    """Scrub incompatible cross-org thinking blocks/signatures from Pi and Claude JSONL (#20/#27)."""
    normalized = normalize_budget_harness_key(harness_key)
    if (
        workflow_directory is None
        or normalized not in ("claude", "pi")
        or (not force and not _is_cross_organization_switch(old_profile, new_profile))
        or not (stems := _member_hex_stems(workgroup_name, agent_name))
    ):
        return 0
    harness_dir = session_harness_dir(normalized, workflow_directory.expanduser().resolve())
    targets = (
        [c for stem in stems if (c := harness_dir / stem / "session.jsonl").is_file()]
        if normalized == "pi"
        else _collect_claude_scrub_targets(
            harness_dir, stems, old_profile=old_profile, raise_on_error=raise_on_error
        )
    )
    total_removed = 0
    first_error: Exception | None = None
    seen_paths: set[Path] = set()
    for path in targets:
        try:
            resolved = path.resolve()
        except OSError as error:
            first_error = first_error or error
            continue
        if resolved in seen_paths or not resolved.is_file():
            continue
        seen_paths.add(resolved)
        try:
            total_removed += _scrub_single_jsonl_locked(
                resolved,
                drop_all_thinking=(normalized == "claude"),
                sync_claude_native=(normalized == "claude"),
            )
        except (OSError, TimeoutError, UnicodeError) as error:
            first_error = first_error or error
    if raise_on_error and first_error is not None:
        raise first_error
    return total_removed


def _scrub_single_jsonl_locked(
    resolved: Path,
    *,
    drop_all_thinking: bool,
    sync_claude_native: bool,
) -> int:
    lock_file = resolved.parent / f".{resolved.name}.scrub.lock"
    with exclusive_file_lock(lock_file):
        if not resolved.is_file():
            return 0
        lines = resolved.read_text(encoding="utf-8").splitlines()
        rewritten: list[str] = []
        file_removed = 0
        for line in lines:
            if not line.strip():
                rewritten.append(line)
                continue
            try:
                parsed = json.loads(line)
            except json.JSONDecodeError:
                rewritten.append(line)
                continue
            cleaned, count = _scrub_jsonl_record(parsed, drop_all_thinking_blocks=drop_all_thinking)
            file_removed += count
            rewritten.append(
                json.dumps(cleaned, ensure_ascii=False, separators=(",", ":")) if count else line
            )
        if not file_removed:
            return 0
        rewritten_text = "\n".join(rewritten) + "\n"
        _write_preserving_hardlink(resolved, rewritten_text)
        if sync_claude_native:
            _sync_unlinked_claude_native_copy(resolved, rewritten_text)
        return file_removed


def _write_preserving_hardlink(path: Path, text: str) -> None:
    """Write `text` in place when `st_nlink > 1` (preserving Windows hardlinks), else atomically."""
    prior_nlink = 1
    with suppress(OSError):
        prior_nlink = path.stat().st_nlink
    if prior_nlink > 1:
        encoded = text.encode("utf-8")
        with path.open("r+b") as handle:
            handle.seek(0)
            handle.write(encoded)
            handle.truncate()
            handle.flush()
        return
    write_private_text(path, text)


def _sync_unlinked_claude_native_copy(owned_transcript: Path, rewritten_text: str) -> None:
    """Sync cross-drive copy-synced Claude native transcript if bound via `.session` without hardlink."""
    with suppress(OSError, IndexError):
        if (
            len(owned_transcript.parents) >= 4
            and owned_transcript.parents[1].name == "agents"
            and owned_transcript.parents[2].name == "projects"
        ):
            anchor = owned_transcript.parents[3] / f"{owned_transcript.parent.name}.session"
            binding = read_json_object(anchor)
            raw_link = (
                str(binding.get("transcript_link") or "").strip()
                if isinstance(binding, Mapping)
                and str(binding.get("id") or "").strip() == owned_transcript.stem
                else ""
            )
            if raw_link:
                native_path = Path(raw_link)
                if (
                    native_path.is_file()
                    and not native_path.is_symlink()
                    and not os.path.samefile(native_path, owned_transcript)
                ):
                    write_private_text(native_path, rewritten_text)


def _is_cross_organization_switch(
    old_profile: SavedAccountProfile | None, new_profile: SavedAccountProfile | None
) -> bool:
    if (
        old_profile is None
        or new_profile is None
        or old_profile.profile_id == new_profile.profile_id
    ):
        return False
    if (
        old_profile.fingerprint
        and new_profile.fingerprint
        and old_profile.fingerprint == new_profile.fingerprint
    ):
        return False
    if old_profile.organization_id and new_profile.organization_id:
        return old_profile.organization_id != new_profile.organization_id
    return True


def _has_nonempty_content_block(blocks: Sequence[object]) -> bool:
    """Return whether `blocks` contains at least one valid non-empty content block for Anthropic/Pi."""
    for block in blocks:
        if isinstance(block, str):
            if block.strip():
                return True
            continue
        if not isinstance(block, Mapping):
            continue
        btype = str(block.get("type") or "").strip().lower()
        if btype == "text":
            if str(block.get("text") or "").strip():
                return True
        elif btype:
            return True
    return False


def _scrub_assistant_content_blocks(
    content: list[object], *, drop_all_thinking_blocks: bool
) -> tuple[list[object], int]:
    """Scrub thinking blocks & top-level thinking metadata within assistant `content` (never tool payloads)."""
    cleaned_list: list[object] = []
    removed = 0
    dropped_any_block = False
    for item in content:
        if not isinstance(item, Mapping):
            cleaned_list.append(item)
            continue
        block_type = str(item.get("type") or "").strip().lower()
        if block_type == "redacted_thinking" or (
            block_type == "thinking"
            and (drop_all_thinking_blocks or any(sig in item for sig in _THINKING_SIGNATURE_FIELDS))
        ):
            removed += 1
            dropped_any_block = True
            continue
        if block_type == "thinking":
            cleaned_list.append(dict(item))
            continue
        if block_type in ("tool_result", "mcp_tool_result", "toolresult"):
            cleaned_list.append(item)
            continue
        if block_removed := sum(1 for key in item if key in _BLOCK_METADATA_SIGNATURE_FIELDS):
            removed += block_removed
            cleaned_list.append(
                {k: v for k, v in item.items() if k not in _BLOCK_METADATA_SIGNATURE_FIELDS}
            )
        else:
            cleaned_list.append(item)
    if dropped_any_block and not _has_nonempty_content_block(cleaned_list):
        cleaned_list = [
            block
            for block in cleaned_list
            if not (
                isinstance(block, Mapping)
                and str(block.get("type") or "").strip().lower() == "text"
                and not str(block.get("text") or "").strip()
            )
        ]
        cleaned_list.append({"type": "text", "text": _SCRUBBED_THINKING_PLACEHOLDER})
    return cleaned_list, removed


def _scrub_jsonl_record(record: object, *, drop_all_thinking_blocks: bool) -> tuple[object, int]:
    """Scrub incompatible cross-org thinking blocks strictly inside assistant `message.content`."""
    if not isinstance(record, Mapping):
        return record, 0
    record_type = str(record.get("type") or "").strip().lower()
    if isinstance(raw_msg := record.get("message"), Mapping):
        role = str(raw_msg.get("role") or "").strip().lower()
        is_asst = role in ("assistant", "agent") or (
            not role and record_type in ("assistant", "agent")
        )
        if is_asst and isinstance(raw_content := raw_msg.get("content"), list):
            cleaned, removed = _scrub_assistant_content_blocks(
                raw_content, drop_all_thinking_blocks=drop_all_thinking_blocks
            )
            if removed:
                return {**record, "message": {**raw_msg, "content": cleaned}}, removed
        return record, 0
    role = str(record.get("role") or "").strip().lower()
    if (role in ("assistant", "agent") or record_type in ("assistant", "agent")) and isinstance(
        raw_content := record.get("content"), list
    ):
        cleaned, removed = _scrub_assistant_content_blocks(
            raw_content, drop_all_thinking_blocks=drop_all_thinking_blocks
        )
        if removed:
            return {**record, "content": cleaned}, removed
    return record, 0


def _member_hex_stems(workgroup_name: str, agent_name: str) -> tuple[str, ...]:
    clean_group, clean_agent, base_agent, _ = normalize_member_base_seat(workgroup_name, agent_name)
    return tuple(
        dict.fromkeys(
            f"member-{g.encode().hex()}-{m.encode().hex()}"
            for g, m in (
                (workgroup_name.strip(), agent_name.strip()),
                (clean_group, clean_agent),
                (clean_group, base_agent),
            )
            if g and m
        )
    )


def _glob_sorted(directory: Path, pattern: str, *, raise_on_error: bool) -> list[Path]:
    if not directory.is_dir():
        return []
    if raise_on_error:
        return sorted(directory.glob(pattern))
    with suppress(OSError):
        return sorted(directory.glob(pattern))
    return []


def _collect_claude_scrub_targets(
    harness_dir: Path,
    stems: Sequence[str],
    *,
    old_profile: SavedAccountProfile | None,
    raise_on_error: bool = False,
) -> list[Path]:
    targets: list[Path] = []
    for stem in stems:
        record_files = [
            harness_dir / f"{stem}.session",
            *sorted(harness_dir.glob(f"{stem}.scope-*.session")),
        ]
        project_dir = harness_dir / "projects" / "agents" / stem
        matched_for_stem = False
        for record_file in record_files:
            if not isinstance(binding := read_json_object(record_file), Mapping):
                continue
            if not (conversation_id := str(binding.get("id") or "").strip()):
                continue
            if (owned_jsonl := project_dir / f"{conversation_id}.jsonl").is_file():
                targets.append(owned_jsonl)
                matched_for_stem = True
            targets.extend(
                _glob_sorted(
                    project_dir / conversation_id / "subagents",
                    "*.jsonl",
                    raise_on_error=raise_on_error,
                )
            )
            native_roots = [
                Path(r).expanduser()
                for r in (str(binding.get("native_profile") or "").strip(),)
                if r
            ]
            if old_profile is not None and old_profile.config_directory is not None:
                native_roots.append(old_profile.config_directory.expanduser())
            for native_root in native_roots:
                for native_jsonl in _glob_sorted(
                    native_root / "projects", f"*/{conversation_id}.jsonl", raise_on_error=False
                ):
                    if native_jsonl.is_file():
                        targets.append(native_jsonl)
                        matched_for_stem = True
                    targets.extend(
                        _glob_sorted(
                            native_jsonl.parent / conversation_id / "subagents",
                            "*.jsonl",
                            raise_on_error=False,
                        )
                    )
        if not matched_for_stem:
            targets.extend(_glob_sorted(project_dir, "*.jsonl", raise_on_error=raise_on_error))
            targets.extend(
                _glob_sorted(project_dir, "*/subagents/*.jsonl", raise_on_error=raise_on_error)
            )
    return targets
