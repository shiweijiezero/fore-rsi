# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Deterministic, zero-truncation `record.md` rendering, knowledge-ref extraction, and header parsing.

Owns structured Markdown serialization and parsing for `ExplorationItem` records so `ExplorationPool`
and read-only TUI node tabs share one canonical layout independent of Pydantic domain model
definitions in `models.py`.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass

from forersi.workflow_runtimes.exploration_pool.models import (
    ExplorationItem,
    format_seconds,
    normalize_knowledge_ref_entry,
)
from forersi.workflow_runtimes.types import BASELINE_ID

__all__ = [
    "ParsedExplorationRecord",
    "format_knowledge_ref_label",
    "parse_exploration_record",
    "record_markdown",
    "resolve_item_knowledge_refs",
]

_RECORD_SUPPLEMENT_SEPARATOR = "\n\n---\n\n"
_WORKSPACE_META_LINE_RE = re.compile(
    r"^([ \t]*- Workspace:[ \t]+)`[^\n`]+`[ \t]*$",
    flags=re.MULTILINE,
)
_KNOWLEDGE_REFS_META_LINE_RE = re.compile(
    r"^[ \t]*- Knowledge references:[ \t]+[^\n]*(?:\n|$)",
    flags=re.MULTILINE,
)
_EXPECTATION_RECONCILIATION_LINE_RE = re.compile(
    r"\n{1,2}Expectation vs actual: [^\n]*",
)
_PROSE_KNOWLEDGE_PATH_RE = re.compile(
    r"(?<![A-Za-z0-9_./:-])/?(?:[A-Za-z0-9_.:-]++/)*?(?:(?:runtime|local)/)?knowledge/"
    r"[A-Za-z0-9_-]++(?:/[A-Za-z0-9_-]++(?:\.[A-Za-z0-9_-]++)*+)++"
)
_BACKTICK_RUN_RE = re.compile(r"`+")
_FENCE_MARKER_RE = re.compile(r"^[ \t]{0,3}(`{3,}|~{3,})(.*)$")
_STRUCTURED_STATUS_LINE_RE = re.compile(
    r"^- Status: `(?:selecting|pending_confirmation|approved|rejected|exploring|"
    r"queued_for_experiment|experimenting|reference|retired|mature|blocked)`"
)


@dataclass(frozen=True, slots=True)
class ParsedExplorationRecord:
    """Authoritative classification and `---` supplement split of an on-disk `record.md` file."""

    is_structured: bool
    supplement: str = ""


def resolve_item_knowledge_refs(item: ExplorationItem) -> tuple[tuple[str, bool], ...]:
    """Collect deduplicated `(knowledge_path, is_disproved)` pairs across `knowledge_refs` and node notes."""
    ordered: list[str] = []
    disproved_by_path: dict[str, bool] = {}

    def record_ref(path: str, is_disproved: bool) -> None:
        if not path:
            return
        if path not in disproved_by_path:
            ordered.append(path)
            disproved_by_path[path] = is_disproved
        elif is_disproved:
            disproved_by_path[path] = True

    for raw_ref in item.knowledge_refs:
        norm_path, explicit_disproved = normalize_knowledge_ref_entry(
            raw_ref,
            allow_bare_category=True,
        )
        record_ref(norm_path, explicit_disproved)

    for text_block in (
        item.checker_conclusion or "",
        item.causal_notes,
        item.branch_stop_reason or "",
        item.analysis_summary or "",
        item.probe_summary,
        item.description,
    ):
        if not text_block or "knowledge/" not in text_block.replace("\\", "/").lower():
            continue
        norm_block = text_block.replace("\\", "/")
        for match in _PROSE_KNOWLEDGE_PATH_RE.finditer(norm_block):
            norm_path, explicit_disproved = normalize_knowledge_ref_entry(
                match.group(0),
                allow_bare_category=False,
            )
            record_ref(norm_path, explicit_disproved)

    return tuple((path, disproved_by_path[path]) for path in ordered)


def format_knowledge_ref_label(
    path: str,
    is_disproved: bool,
    *,
    code: bool = True,
) -> str:
    """Format one normalized `knowledge/` card reference with an optional `(disproved)` tag."""
    base = f"`{path}`" if code else path
    return f"{base} (disproved)" if is_disproved else base


def _format_unit_suffix(unit: str) -> str:
    """Format `unit` without inserting a space before `%`."""
    clean = unit.strip()
    if not clean:
        return ""
    return clean if clean == "%" else f" {clean}"


def _format_item_expectation_reconciliation_line(item: ExplorationItem) -> str:
    """Format a factual side-by-side expected-vs-actual line for `record.md` when both exist."""
    if item.exploration_id == BASELINE_ID:
        return ""
    bits: list[str] = []
    if item.target_metrics and item.measurements:
        meas_by_key = {
            (m.condition.strip().lower(), m.metric.strip().lower()): m
            for m in item.measurements
            if m.value is not None and m.status != "failed"
        }
        for target in item.target_metrics:
            if target.expected_value is None:
                continue
            matched = meas_by_key.get(
                (target.condition.strip().lower(), target.metric.strip().lower())
            )
            if matched is None or matched.value is None:
                continue
            expected_v = float(target.expected_value)
            actual_v = float(matched.value)
            unit_txt = _format_unit_suffix(matched.unit or target.unit or "")
            raw_diff = actual_v - expected_v
            if abs(raw_diff) <= 1e-12:
                delta_tag = " (matched expected)"
            else:
                is_better = (raw_diff > 0.0) if target.direction == "higher" else (raw_diff < 0.0)
                verdict_word = "better" if is_better else "worse"
                if abs(expected_v) > 1e-12:
                    mag_pct = abs(raw_diff) / abs(expected_v) * 100.0
                    delta_tag = f" ({mag_pct:.1f}% {verdict_word} than expected)"
                else:
                    delta_tag = f" ({abs(raw_diff):g}{unit_txt} {verdict_word} than expected)"
            bits.append(
                f"`{target.condition}/{target.metric}` expected {expected_v:g}{unit_txt} -> "
                f"actual {actual_v:g}{unit_txt}{delta_tag}"
            )
    act_d = item.total_experiment_seconds()
    if item.expected_duration_seconds and (
        act_d > 0 or item.experiment_duration_seconds is not None
    ):
        exp_d = int(item.expected_duration_seconds)
        if exp_d > 0:
            if act_d == exp_d:
                dur_tag = "on target"
            else:
                dur_pct = abs(act_d - exp_d) / exp_d * 100.0
                dur_word = "slower" if act_d > exp_d else "faster"
                dur_tag = f"{dur_pct:.0f}% {dur_word} than expected"
            bits.append(
                f"duration expected {format_seconds(exp_d)} -> actual {format_seconds(act_d)} "
                f"({dur_tag})"
            )
    if not bits:
        return ""
    return f"Expectation vs actual: {'; '.join(bits)}."


def _format_inline_code(text: str) -> str:
    """Wrap `text` in a CommonMark inline code span safely escaping any embedded backticks."""
    max_run = max((len(match.group(0)) for match in _BACKTICK_RUN_RE.finditer(text)), default=0)
    delim = "`" * (max_run + 1)
    if text and (
        text.startswith("`")
        or text.endswith("`")
        or (text.startswith(" ") and text.endswith(" ") and text.strip())
    ):
        return f"{delim} {text} {delim}"
    return f"{delim}{text}{delim}"


def _format_fenced_code(text: str, lang: str = "sh") -> str:
    """Wrap `text` in a backtick code fence longer than any backtick run inside `text`."""
    max_run = max((len(match.group(0)) for match in _BACKTICK_RUN_RE.finditer(text)), default=0)
    fence = "`" * max(3, max_run + 1)
    return f"{fence}{lang}\n{text}\n{fence}"


def _advance_fence_state(
    line: str,
    open_fence: tuple[str, int] | None,
) -> tuple[str, int] | None:
    """Update CommonMark fenced-code-block state `(fence_char, fence_len)` across one line."""
    match = _FENCE_MARKER_RE.match(line)
    if match is None:
        return open_fence
    marker = match.group(1)
    trailing = match.group(2)
    fence_char = marker[0]
    fence_len = len(marker)
    if open_fence is None:
        if fence_char == "`" and "`" in trailing:
            return None
        return (fence_char, fence_len)
    if fence_char == open_fence[0] and fence_len >= open_fence[1] and not trailing.strip():
        return None
    return open_fence


def _clean_prose(text: str) -> str:
    """Strip bold markers and outer whitespace without truncating content."""
    return text.replace("**", "").strip()


def record_markdown(item: ExplorationItem) -> str:
    """Deterministically render `item`'s complete, untruncated structured `record.md`."""
    eid_label = f"#{item.exploration_id}" if item.exploration_id is not None else "Draft"
    clean_title = _clean_prose(item.name)
    lead_desc = _clean_prose(item.description)

    status = "blocked" if item.cleanup_pending else item.status
    if status == "mature" and item.exploration_id == BASELINE_ID:
        status_clause = "`mature` (baseline anchor)"
    elif status == "reference":
        status_clause = "`reference` (preserved reference anchor)"
    else:
        status_clause = f"`{status}`"

    parents_txt = (
        ", ".join(f"`#{pid}`" for pid in item.parent_exploration_ids)
        if item.parent_exploration_ids
        else ("none (root baseline)" if item.exploration_id == BASELINE_ID else "start (root)")
    )
    primary_parent = item.parent_exploration_ids[0] if item.parent_exploration_ids else None
    parent_notes: list[str] = []
    if item.provisioned_from_parent_id and (
        len(item.parent_exploration_ids) > 1 or item.provisioned_from_parent_id != primary_parent
    ):
        parent_notes.append(f"provisioned from `#{item.provisioned_from_parent_id}`")
    if item.reused_from:
        parent_notes.append(f"reused from `{item.reused_from}`")
    parent_suffix = f" ({'; '.join(parent_notes)})" if parent_notes else ""

    meta_lines = [
        f"- Status: {status_clause}",
        f"- Parents: {parents_txt}{parent_suffix}",
    ]
    if item.code_workspace_path:
        meta_lines.append(f"- Workspace: `{item.code_workspace_path}`")
    if item.external_refs:
        refs_txt = ", ".join(f"`{ref}`" for ref in item.external_refs)
        meta_lines.append(f"- External references: {refs_txt}")
    resolved_kb_refs = resolve_item_knowledge_refs(item)
    if resolved_kb_refs:
        kb_txt = ", ".join(
            format_knowledge_ref_label(path, is_disproved)
            for path, is_disproved in resolved_kb_refs
        )
        meta_lines.append(f"- Knowledge references: {kb_txt}")
    norm_analysis = " ".join((item.analysis_summary or "").split())
    norm_stop = " ".join((item.branch_stop_reason or "").split())
    if norm_stop and norm_stop != norm_analysis:
        meta_lines.append(f"- Stop reason: {_clean_prose(norm_stop)}")

    blocks: list[str] = [
        f"# {eid_label}: {clean_title}",
        "\n".join(meta_lines),
    ]

    plan_parts = ["## Plan & Expectations", lead_desc]
    if item.expected_outcome:
        plan_parts.append(f"Expected outcome: {_clean_prose(item.expected_outcome)}")
    if item.target_metrics:
        t_lines: list[str] = []
        for target in item.target_metrics:
            exp_txt = (
                f"expected {target.expected_value:g}"
                if target.expected_value is not None
                else "baseline anchor"
            )
            unit_txt = f" {target.unit}" if target.unit else ""
            t_lines.append(
                f"- Target {_format_inline_code(f'{target.condition} / {target.metric}')}: "
                f"{exp_txt}{unit_txt} (`{target.direction}` is better)"
            )
        plan_parts.append("\n".join(t_lines))
    if item.expected_duration_seconds:
        plan_parts.append(f"Expected runtime: {format_seconds(item.expected_duration_seconds)}")
    blocks.append("\n\n".join(plan_parts))

    explorer_results = item.experiment_results
    has_progress = bool(
        item.probe_command
        or item.probe_summary
        or item.experiment_spec
        or item.experiment_commands
        or explorer_results
        or item.measurements
        or item.experiment_summary
        or item.analysis_summary
        or item.causal_notes
    )
    if has_progress:
        prog_parts = ["## Progress & Experiment Log"]
        if item.probe_command:
            cmd_txt = item.probe_command.strip()
            prog_parts.append(
                _format_fenced_code(cmd_txt, "sh")
                if "\n" in cmd_txt
                else f"Local check: {_format_inline_code(cmd_txt)}"
            )
        if item.probe_summary:
            prog_parts.append(_clean_prose(item.probe_summary))
        if item.experiment_spec:
            prog_parts.append(f"Verification question: {_clean_prose(item.experiment_spec)}")
        if item.experiment_commands:
            prog_parts.append(_format_fenced_code("\n".join(item.experiment_commands), "sh"))
        if explorer_results:
            r_lines: list[str] = []
            for rec in explorer_results:
                bits: list[str] = []
                if rec.metrics:
                    metric_str = ", ".join(f"{k}={v:g}" for k, v in rec.metrics.items())
                    bits.append("metrics: " + metric_str)
                if rec.checks:
                    check_str = ", ".join(
                        f"{k}={'pass' if ok else 'fail'}" for k, ok in rec.checks.items()
                    )
                    bits.append("checks: " + check_str)
                if rec.elapsed_seconds is not None:
                    bits.append(f"elapsed: {rec.elapsed_seconds:.1f}s")
                if rec.summary:
                    bits.append(_clean_prose(rec.summary))
                if rec.artifacts:
                    art_txt = ", ".join(_format_inline_code(p) for p in rec.artifacts)
                    bits.append(f"artifacts: {art_txt}")
                label_tag = rec.label if rec.kind == "canonical" else f"{rec.label} | {rec.kind}"
                r_lines.append(
                    f"- Result {_format_inline_code(f'[{label_tag}]')}: {'; '.join(bits) or 'recorded'}"
                )
            prog_parts.append("\n".join(r_lines))
        if item.measurements:
            m_lines: list[str] = []
            for m in item.measurements:
                val_txt = (
                    "no value"
                    if m.value is None
                    else f"{m.value:g}{f' {m.unit}' if m.unit else ''}"
                )
                ev_clause = f", evidence: {_format_inline_code(m.evidence)}" if m.evidence else ""
                m_lines.append(
                    f"- Measured {_format_inline_code(f'{m.condition} / {m.metric}')}: "
                    f"{val_txt} (`{m.status}`{ev_clause})"
                )
            prog_parts.append("\n".join(m_lines))
        if item.experiment_summary:
            prog_parts.append(f"Experiment summary: {_clean_prose(item.experiment_summary)}")
        if item.analysis_summary:
            prog_parts.append(f"Explorer process note: {_clean_prose(item.analysis_summary)}")
        norm_causal = " ".join(item.causal_notes.split())
        if norm_causal and norm_causal not in (norm_analysis, norm_stop):
            prog_parts.append(_clean_prose(item.causal_notes))
        blocks.append("\n\n".join(prog_parts))

    verified_reusable = (
        item.reusable_contributions if item.status in ("mature", "reference") else ()
    )
    has_checker_section = bool(item.checker_conclusion or item.checker_name or verified_reusable)
    if has_checker_section:
        chk_parts = ["## Checker Official Conclusion & Expectation Reconciliation"]
        if recon_line := _format_item_expectation_reconciliation_line(item):
            chk_parts.append(recon_line)
        official_verdict = _clean_prose(item.checker_conclusion or "")
        if official_verdict:
            chk_parts.append(official_verdict)
        elif item.checker_name:
            chk_parts.append(
                _clean_prose(item.branch_stop_reason or f"Reviewed by {item.checker_name}.")
            )
        if verified_reusable:
            chk_parts.append(
                f"- Reusable contributions: {_clean_prose('; '.join(verified_reusable))}"
            )
        blocks.append("\n\n".join(chk_parts))

    return "\n\n".join(blocks).rstrip() + "\n"


def _canonicalize_structured_record_head(text: str) -> str:
    """Normalize line endings, volatile `- Workspace:` paths, `- Knowledge references:`, and reconciliation lines."""
    normalized = text.lstrip("\ufeff").replace("\r\n", "\n")
    normalized = _KNOWLEDGE_REFS_META_LINE_RE.sub("", normalized)
    normalized = _EXPECTATION_RECONCILIATION_LINE_RE.sub("", normalized).rstrip("\n")
    return _WORKSPACE_META_LINE_RE.sub(r"\1`<workspace>`", normalized)


def _is_structured_record_head(
    head_text: str,
    canonical_bases: Sequence[str],
) -> bool:
    """Return True when `head_text` matches the rendered `record_markdown` (or a legacy `...` clip)."""
    cleaned = _canonicalize_structured_record_head(head_text)
    for base in canonical_bases:
        if cleaned == base:
            return True
    if cleaned.endswith("..."):
        body = cleaned[:-4] if cleaned.endswith("\n...") else cleaned[:-3]
        fence_tail_match = re.search(r"\n(`{3,}|~{3,})$", body)
        unclosed_prefix = body[: fence_tail_match.start()] if fence_tail_match else None
        for base in canonical_bases:
            if len(body) >= 32 and base.startswith(body):
                return True
            if (
                unclosed_prefix is not None
                and len(unclosed_prefix) >= 32
                and base.startswith(unclosed_prefix)
            ):
                return True
    return False


def _looks_like_structured_record_head(
    head_text: str,
    item: ExplorationItem,
) -> bool:
    """Recognize ForeRSI's deterministic `record.md` header layout even from a prior revision."""
    cleaned = head_text.lstrip("\ufeff").replace("\r\n", "\n").strip()
    if not cleaned:
        return False
    lines = cleaned.splitlines()
    eid_prefix = f"# #{item.exploration_id}: " if item.exploration_id is not None else "# Draft: "
    if not lines[0].startswith(eid_prefix):
        return False
    if len(lines) < 4 or lines[1].strip():
        return False
    if not _STRUCTURED_STATUS_LINE_RE.match(lines[2]):
        return False
    if not lines[3].startswith("- Parents: "):
        return False
    open_fence: tuple[str, int] | None = None
    has_plan_section = False
    for line in lines[4:]:
        prev_fence = open_fence
        open_fence = _advance_fence_state(line, open_fence)
        if prev_fence is None and open_fence is None and line == "## Plan & Expectations":
            has_plan_section = True
    if open_fence is not None:
        return False
    return has_plan_section or cleaned.endswith("...")


def _iter_top_level_supplement_splits(text: str) -> list[int]:
    """Return left-to-right indices of `\\n\\n---\\n\\n` separators outside fenced code blocks."""
    splits: list[int] = []
    open_fence: tuple[str, int] | None = None
    offset = 0
    lines = text.splitlines(keepends=True)
    for idx, raw_line in enumerate(lines):
        line = raw_line.rstrip("\n")
        prev_fence = open_fence
        open_fence = _advance_fence_state(line, open_fence)
        if (
            prev_fence is None
            and open_fence is None
            and line == "---"
            and idx >= 2
            and idx + 2 < len(lines)
            and lines[idx - 1] == "\n"
            and lines[idx + 1] == "\n"
        ):
            sep_start = offset - 2
            if (
                text[sep_start : sep_start + len(_RECORD_SUPPLEMENT_SEPARATOR)]
                == _RECORD_SUPPLEMENT_SEPARATOR
            ):
                splits.append(sep_start)
        offset += len(raw_line)
    return splits


def parse_exploration_record(
    raw_text: str,
    item: ExplorationItem,
) -> ParsedExplorationRecord:
    """Classify `raw_text` as `ExplorationPool`-managed or legacy prose and split any `---` supplement."""
    normalized = raw_text.lstrip("\ufeff").replace("\r\n", "\n")
    if not normalized.strip():
        return ParsedExplorationRecord(is_structured=True, supplement="")

    canonical_bases = (_canonicalize_structured_record_head(record_markdown(item)),)
    if _is_structured_record_head(normalized, canonical_bases):
        return ParsedExplorationRecord(is_structured=True, supplement="")

    sep_len = len(_RECORD_SUPPLEMENT_SEPARATOR)
    search_end = len(normalized)
    while True:
        split_at = normalized.rfind(_RECORD_SUPPLEMENT_SEPARATOR, 0, search_end)
        if split_at < 0:
            break
        head_part = normalized[:split_at]
        if _is_structured_record_head(head_part, canonical_bases):
            supplement = normalized[split_at + sep_len :].strip()
            if supplement.endswith("\n..."):
                supplement = supplement[:-4].rstrip()
            return ParsedExplorationRecord(is_structured=True, supplement=supplement)
        search_end = split_at

    for split_at in _iter_top_level_supplement_splits(normalized):
        head_part = normalized[:split_at]
        tail_part = normalized[split_at + sep_len :]
        if any(
            heading in tail_part
            for heading in (
                "\n## Progress & Experiment Log\n",
                "\n## Checker Official Conclusion & Expectation Reconciliation\n",
            )
        ):
            continue
        if _looks_like_structured_record_head(head_part, item):
            supplement = tail_part.strip()
            if supplement.endswith("\n..."):
                supplement = supplement[:-4].rstrip()
            return ParsedExplorationRecord(is_structured=True, supplement=supplement)

    if _looks_like_structured_record_head(normalized, item):
        return ParsedExplorationRecord(is_structured=True, supplement="")

    return ParsedExplorationRecord(is_structured=False, supplement="")
