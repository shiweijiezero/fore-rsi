# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Data models, verdict parsing, and report formatting for `forersi check`."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from forersi.config import user_state_dir
from forersi.utils.paths import write_private_text

__all__ = [
    "PillarGateStatus",
    "PillarVerdict",
    "StateGraphSummary",
    "WorkflowCheckBundle",
    "WorkflowCognitiveCheckResult",
    "format_walkthrough_terminal_report",
    "parse_pillar_verdicts",
    "persist_workflow_check_report",
]

PillarGateStatus = Literal["READY", "RISK", "BLOCKED"]

_JSON_FENCE_RE = re.compile(r"```(?:json)?\s*\n(.*?)\n```", re.DOTALL | re.IGNORECASE)
_GATE_STATUS_TOKEN_RE = re.compile(r"\b(READY|RISK|BLOCKED)\b", re.IGNORECASE)
_FALLBACK_TABLE_ROW_RE = re.compile(
    r"^\|\s*(?:\*\*|`)?(?:Pillar|支柱)\s*([123])(?:\s*[(\（]([^)\）]{1,80})[)\）])?(?:\*\*|`)?\s*\|\s*([^|]+?)\s*\|\s*(.*?)\s*\|?$",
    re.IGNORECASE,
)
_FALLBACK_BULLET_RE = re.compile(
    r"^\s*(?:[-*•]|\d+[.)、])\s*(?:\*\*|`)?(?:Pillar|支柱)\s*([123])(?:\s*[(\（]([^)\）]{1,80})[)\）])?(?:\*\*|`)?\s*[:：\-—–]\s*(.+)$",
    re.IGNORECASE,
)
_REPORT_SLUG_RE = re.compile(r"[^A-Za-z0-9_.-]+")


@dataclass(frozen=True, slots=True)
class StateGraphSummary:
    """Static summary of a `StateGraph` (`steps`: state, template, exit_tools, allowed_next)."""

    graph_name: str
    role_name: str
    reset_origins: tuple[str, ...]
    steps: tuple[tuple[str, str, tuple[str, ...], tuple[str, ...]], ...]


@dataclass(frozen=True, slots=True)
class PillarVerdict:
    """Structured `READY / RISK / BLOCKED` outcome for one walkthrough pillar."""

    number: int
    label: str
    status: PillarGateStatus
    summary: str


@dataclass(frozen=True, slots=True)
class WorkflowCheckBundle:
    """Layer-1 zero-token static verification result and real on-disk source paths."""

    workflow_spec: str
    workflow_name: str
    package_dir: Path | None
    source_dirs: tuple[Path, ...] = ()
    source_files: tuple[Path, ...] = ()
    templates_checked: int = 0
    mcp_schemas: Mapping[str, Mapping[str, Mapping[str, Any]]] = field(default_factory=dict)
    state_graphs: tuple[StateGraphSummary, ...] = ()
    violations: tuple[str, ...] = ()
    task_path: Path | None = None
    skills: tuple[str, ...] = ()
    knowledge: tuple[str, ...] = ()

    @property
    def mcp_tools_checked(self) -> int:
        return sum(len(tools) for tools in self.mcp_schemas.values())

    def format_static_report(self) -> str:
        """Format the Layer-1 zero-token static check summary for CLI output."""
        status = "FAILED" if self.violations else "PASSED"
        location = (
            str(self.package_dir)
            if self.package_dir is not None
            else (str(self.source_files[0]) if len(self.source_files) == 1 else "(dynamic)")
        )
        lines = [
            f"Workflow static check {status}: {self.workflow_name} ({self.workflow_spec})",
            f"Package: {location} | Templates: {self.templates_checked}"
            f" | Graphs: {len(self.state_graphs)} | MCP tools: {self.mcp_tools_checked}",
        ]
        lines.extend(f"  {index}. {item}" for index, item in enumerate(self.violations, start=1))
        return "\n".join(lines)


@dataclass(frozen=True, slots=True)
class WorkflowCognitiveCheckResult:
    """Result of the Layer-2 zero-history read-only source walkthrough."""

    harness: str
    model: str | None
    output: str
    input_tokens: int = 0
    output_tokens: int = 0
    cost_usd: float = 0.0
    is_priced: bool = True
    elapsed_seconds: float = 0.0
    pillar_verdicts: tuple[PillarVerdict, ...] = ()
    budget_stopped: bool = False
    report_path: Path | None = None

    @property
    def overall_status(self) -> PillarGateStatus:
        """Compute aggregate `READY / RISK / BLOCKED` gate status."""
        pillar_numbers = {verdict.number for verdict in self.pillar_verdicts}
        if (
            self.budget_stopped
            or pillar_numbers != {1, 2, 3}
            or any(verdict.status == "BLOCKED" for verdict in self.pillar_verdicts)
        ):
            return "BLOCKED"
        if any(verdict.status == "RISK" for verdict in self.pillar_verdicts):
            return "RISK"
        return "READY"

    def exit_code(self, *, allow_risk: bool = False) -> int:
        """Map `READY -> 0`, `RISK -> 3` (`0` with `--allow-risk`), `BLOCKED -> 1`."""
        status = self.overall_status
        if status == "READY":
            return 0
        if status == "RISK":
            return 0 if allow_risk else 3
        return 1


def _extract_gate_status(raw_status: str) -> PillarGateStatus | None:
    """Extract canonical `READY`/`RISK`/`BLOCKED` from decorated cells like `✅ READY` or `RISK (low)`."""
    match = _GATE_STATUS_TOKEN_RE.search(raw_status)
    if match is None:
        return None
    upper = match.group(1).upper()
    if upper == "READY":
        return "READY"
    if upper == "RISK":
        return "RISK"
    return "BLOCKED"


def parse_pillar_verdicts(markdown_text: str) -> tuple[PillarVerdict, ...]:
    """Parse structured `Pillar 1..3` verdicts from JSON, the first valid gate table, or EN/ZH bullets."""
    if not markdown_text:
        return ()

    for match in reversed(list(_JSON_FENCE_RE.finditer(markdown_text))):
        with suppress(json.JSONDecodeError, TypeError, ValueError):
            payload = json.loads(match.group(1))
            raw_pillars = payload.get("pillars") if isinstance(payload, Mapping) else None
            if not isinstance(raw_pillars, list):
                continue
            by_number: dict[int, PillarVerdict] = {}
            for entry in raw_pillars:
                if not isinstance(entry, Mapping):
                    continue
                raw_num = entry.get("number")
                status = _extract_gate_status(str(entry.get("status") or ""))
                if (
                    isinstance(raw_num, int)
                    and not isinstance(raw_num, bool)
                    and raw_num in (1, 2, 3)
                    and status is not None
                ):
                    by_number[raw_num] = PillarVerdict(
                        number=raw_num,
                        label=str(entry.get("label") or "").strip() or f"Pillar {raw_num}",
                        status=status,
                        summary=str(entry.get("summary") or "").strip(),
                    )
            if by_number:
                return tuple(by_number[number] for number in sorted(by_number))

    # First valid Markdown gate table wins (later example tables never overwrite).
    table_verdicts: dict[int, PillarVerdict] = {}
    in_gate_table = False
    for raw_line in markdown_text.splitlines():
        stripped = raw_line.strip()
        if row_match := _FALLBACK_TABLE_ROW_RE.match(stripped):
            status = _extract_gate_status(row_match.group(3))
            if status is not None:
                num = int(row_match.group(1))
                in_gate_table = True
                if num not in table_verdicts:
                    table_verdicts[num] = PillarVerdict(
                        number=num,
                        label=(row_match.group(2) or "").strip() or f"Pillar {num}",
                        status=status,
                        summary=(row_match.group(4) or "").strip(),
                    )
                continue
        if in_gate_table and not stripped.startswith("|"):
            break
    if table_verdicts:
        return tuple(table_verdicts[number] for number in sorted(table_verdicts))

    # EN / ZH bullet fallback (first occurrence per pillar wins).
    bullet_verdicts: dict[int, PillarVerdict] = {}
    for raw_line in markdown_text.splitlines():
        if bullet_match := _FALLBACK_BULLET_RE.match(raw_line):
            num = int(bullet_match.group(1))
            if num in bullet_verdicts:
                continue
            rest = bullet_match.group(3).strip()
            status_match = _GATE_STATUS_TOKEN_RE.search(rest)
            if status_match is None:
                continue
            status = _extract_gate_status(status_match.group(1))
            if status is None:
                continue
            after_status = rest[status_match.end() :].lstrip(" *`)-—–:：，,")
            bullet_verdicts[num] = PillarVerdict(
                number=num,
                label=(bullet_match.group(2) or "").strip() or f"Pillar {num}",
                status=status,
                summary=after_status.strip(),
            )
    return tuple(bullet_verdicts[number] for number in sorted(bullet_verdicts))


def format_walkthrough_terminal_report(result: WorkflowCognitiveCheckResult) -> str:
    """Format the Layer-2 walkthrough report with top-and-bottom verdict lines."""
    verdict_line = f"Workflow check {result.overall_status}"
    if result.budget_stopped:
        verdict_line += " (budget cap)"
    cost_prefix = "$" if result.is_priced else "~$"
    cost_suffix = (
        f" {cost_prefix}{result.cost_usd:.4f}".rstrip("0").rstrip(".")
        if result.cost_usd > 0
        else ""
    )
    usage = (
        f"{result.harness} ({result.model or 'default'}) {result.elapsed_seconds:.1f}s "
        f"in={result.input_tokens:,} out={result.output_tokens:,}{cost_suffix}"
    )
    report_note = f"\nFull report: {result.report_path}" if result.report_path else ""
    return f"\n{verdict_line} [{usage}]{report_note}\n\n{result.output}\n\nforersi check: {verdict_line}"


def persist_workflow_check_report(
    *,
    bundle: WorkflowCheckBundle,
    result: WorkflowCognitiveCheckResult,
    report_dir: Path | None = None,
) -> Path | None:
    """Persist the check report under `user_state_dir() / 'check-reports'`."""
    target_dir = report_dir or (user_state_dir() / "check-reports")
    slug = _REPORT_SLUG_RE.sub("-", bundle.workflow_name).strip("-") or "workflow"
    now = datetime.now(UTC)
    timestamp = now.strftime("%Y%m%d-%H%M%S")
    report_path = target_dir / f"{timestamp}-{slug}.md"
    if report_path.exists():
        report_path = target_dir / f"{timestamp}-{slug}-{now.microsecond:06d}.md"
    body = (
        f"# ForeRSI Check: {bundle.workflow_name}\n\n"
        f"```text\n{bundle.format_static_report()}\n```\n"
        f"{format_walkthrough_terminal_report(result)}\n"
    )
    with suppress(OSError):
        write_private_text(report_path, body)
        return report_path
    return None
