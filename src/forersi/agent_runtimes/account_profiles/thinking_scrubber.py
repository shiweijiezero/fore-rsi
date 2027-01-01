# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Cross-organization thinking-signature scrubbing on real Pi and Claude Code JSONL transcripts.

Single owner for sanitizing org-bound `thinking` / `redacted_thinking` blocks and cryptographic
thinking signature fields when a seat switches between distinct account organizations or API keys
mid-conversation (`#20/#27`). Runs strictly after the old harness process stops and before
reconnecting/resuming, under per-file exclusive locking while preserving same-inode hardlinks.
"""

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
]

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
    """Scrub incompatible cross-org thinking blocks and signatures from Pi and Claude JSONL (#20/#27).

    Called by `account_pool._commit_seat_profile_lease` whenever a seat switches OAuth profiles,
    and by `AgentRuntime` under `self.lifecycle` before resuming on changed credentials.
    Returns the total number of stripped thinking blocks and signature fields across rewritten files.
    When `raise_on_error=True`, re-raises the first `(OSError, UnicodeError)` after attempting all
    targets so callers can defer advancing their credential-identity marker until scrubbing completes.
    """
    normalized = normalize_budget_harness_key(harness_key)
    if workflow_directory is None or (
        not force and not _is_cross_organization_switch(old_profile, new_profile)
    ):
        return 0
    if normalized not in ("claude", "pi"):
        return 0
    stems = _member_hex_stems(workgroup_name, agent_name)
    if not stems:
        return 0

    harness_dir = session_harness_dir(normalized, workflow_directory.expanduser().resolve())
    if normalized == "pi":
        targets = [
            candidate
            for stem in stems
            if (candidate := harness_dir / stem / "session.jsonl").is_file()
        ]
    else:
        targets = _collect_claude_scrub_targets(
            harness_dir, stems, old_profile=old_profile, raise_on_error=raise_on_error
        )

    drop_all_thinking = normalized == "claude"
    total_removed = 0
    first_error: Exception | None = None
    seen_paths: set[Path] = set()
    for path in targets:
        try:
            resolved = path.resolve()
        except OSError as error:
            if first_error is None:
                first_error = error
            continue
        if resolved in seen_paths or not resolved.is_file():
            continue
        seen_paths.add(resolved)
        try:
            total_removed += _scrub_single_jsonl_locked(
                resolved,
                drop_all_thinking=drop_all_thinking,
                sync_claude_native=(normalized == "claude"),
            )
        except (OSError, UnicodeError) as error:
            if first_error is None:
                first_error = error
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
    with suppress(OSError, TimeoutError, UnicodeError), exclusive_file_lock(lock_file):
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
    return 0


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
    """Scrub thinking blocks & top-level thinking metadata strictly within an assistant `content` list.

    NEVER descends into `tool_use.input`, `toolCall.arguments`, or `tool_result` payloads so
    business keys named `"signature"` are 100% preserved. Guarantees Anthropic never receives an
    empty content list or whitespace-only text block after thinking removal (HTTP 400 prevention).
    """
    cleaned_list: list[object] = []
    removed = 0
    dropped_any_block = False

    for item in content:
        if not isinstance(item, Mapping):
            cleaned_list.append(item)
            continue
        block_type = str(item.get("type") or "").strip().lower()
        if block_type == "redacted_thinking":
            removed += 1
            dropped_any_block = True
            continue
        if block_type == "thinking":
            if drop_all_thinking_blocks or any(sig in item for sig in _THINKING_SIGNATURE_FIELDS):
                removed += 1
                dropped_any_block = True
                continue
            cleaned_list.append(dict(item))
            continue
        if block_type in ("tool_result", "mcp_tool_result", "toolresult"):
            cleaned_list.append(item)
            continue
        # Preserve `tool_use.input` / `toolCall.arguments` / text payloads intact; strip only
        # explicit thinking-signature metadata fields on the block wrapper itself.
        block_removed = sum(1 for key in item if key in _BLOCK_METADATA_SIGNATURE_FIELDS)
        if block_removed:
            removed += block_removed
            cleaned_list.append(
                {k: v for k, v in item.items() if k not in _BLOCK_METADATA_SIGNATURE_FIELDS}
            )
        else:
            cleaned_list.append(item)

    # Remove empty/whitespace-only text blocks when dropping thinking blocks left nothing substantive,
    # substituting a valid placeholder so Anthropic never rejects with HTTP 400.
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
    raw_message = record.get("message")
    if isinstance(raw_message, Mapping):
        msg_role = str(raw_message.get("role") or "").strip().lower()
        is_assistant = msg_role in ("assistant", "agent") or (
            not msg_role and record_type in ("assistant", "agent")
        )
        raw_content = raw_message.get("content")
        if is_assistant and isinstance(raw_content, list):
            cleaned_content, removed = _scrub_assistant_content_blocks(
                raw_content, drop_all_thinking_blocks=drop_all_thinking_blocks
            )
            if removed:
                updated_msg = dict(raw_message)
                updated_msg["content"] = cleaned_content
                updated_record = dict(record)
                updated_record["message"] = updated_msg
                return updated_record, removed
        return record, 0

    # Top-level assistant message format (`{"role": "assistant", "content": [...]}`).
    top_role = str(record.get("role") or "").strip().lower()
    raw_top_content = record.get("content")
    if (top_role in ("assistant", "agent") or record_type in ("assistant", "agent")) and isinstance(
        raw_top_content, list
    ):
        cleaned_content, removed = _scrub_assistant_content_blocks(
            raw_top_content, drop_all_thinking_blocks=drop_all_thinking_blocks
        )
        if removed:
            updated_record = dict(record)
            updated_record["content"] = cleaned_content
            return updated_record, removed
    return record, 0


def _member_hex_stems(workgroup_name: str, agent_name: str) -> tuple[str, ...]:
    """Build exact hex-encoded `AgentRuntime.member_file_path` stems for `(workgroup, agent)`."""
    clean_group, clean_agent, base_agent, _ = normalize_member_base_seat(workgroup_name, agent_name)
    pairs = (
        (workgroup_name.strip(), agent_name.strip()),
        (clean_group, clean_agent),
        (clean_group, base_agent),
    )
    stems: list[str] = []
    for group_name, member_name in pairs:
        if group_name and member_name:
            stem = f"member-{group_name.encode().hex()}-{member_name.encode().hex()}"
            if stem not in stems:
                stems.append(stem)
    return tuple(stems)


def _collect_claude_scrub_targets(
    harness_dir: Path,
    stems: Sequence[str],
    *,
    old_profile: SavedAccountProfile | None,
    raise_on_error: bool = False,
) -> list[Path]:
    """Collect workflow-owned, unbound Turn-1 native profile, and subagent Claude JSONL files."""
    targets: list[Path] = []
    for stem in stems:
        record_files = [
            harness_dir / f"{stem}.session",
            *sorted(harness_dir.glob(f"{stem}.scope-*.session")),
        ]
        project_dir = harness_dir / "projects" / "agents" / stem
        matched_for_stem = False
        for record_file in record_files:
            binding = read_json_object(record_file)
            if not isinstance(binding, Mapping):
                continue
            conversation_id = str(binding.get("id") or "").strip()
            if not conversation_id:
                continue
            owned_jsonl = project_dir / f"{conversation_id}.jsonl"
            if owned_jsonl.is_file():
                targets.append(owned_jsonl)
                matched_for_stem = True
            owned_subagents = project_dir / conversation_id / "subagents"
            if owned_subagents.is_dir():
                if raise_on_error:
                    targets.extend(sorted(owned_subagents.glob("*.jsonl")))
                else:
                    with suppress(OSError):
                        targets.extend(sorted(owned_subagents.glob("*.jsonl")))
            native_roots: list[Path] = []
            raw_native_profile = str(binding.get("native_profile") or "").strip()
            if raw_native_profile:
                native_roots.append(Path(raw_native_profile).expanduser())
            if old_profile is not None and old_profile.config_directory is not None:
                native_roots.append(old_profile.config_directory.expanduser())
            for native_root in native_roots:
                native_projects = native_root / "projects"
                if not native_projects.is_dir():
                    continue
                with suppress(OSError):
                    for native_jsonl in sorted(native_projects.glob(f"*/{conversation_id}.jsonl")):
                        if native_jsonl.is_file():
                            targets.append(native_jsonl)
                            matched_for_stem = True
                        native_subagents = native_jsonl.parent / conversation_id / "subagents"
                        if native_subagents.is_dir():
                            targets.extend(sorted(native_subagents.glob("*.jsonl")))
        if not matched_for_stem and project_dir.is_dir():
            if raise_on_error:
                targets.extend(sorted(project_dir.glob("*.jsonl")))
                targets.extend(sorted(project_dir.glob("*/subagents/*.jsonl")))
            else:
                with suppress(OSError):
                    targets.extend(sorted(project_dir.glob("*.jsonl")))
                    targets.extend(sorted(project_dir.glob("*/subagents/*.jsonl")))
    return targets
