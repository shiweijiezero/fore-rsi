# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Zero-LLM modal dialog for editing whole-task budgets, per-harness caps, and role models/quotas."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any, ClassVar, cast

from rich.text import Text
from textual import on
from textual.app import ComposeResult
from textual.binding import Binding, BindingType
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.screen import ModalScreen
from textual.widgets import Button, Checkbox, Input, Label, Static

from forersi.agent_runtimes import canonical_harness_name
from forersi.agent_runtimes.usage import (
    SessionUsageSummary,
    TokenUsage,
    format_token_count,
    format_usd,
)
from forersi.config import AgentHarness, ReasoningEffort, UiLanguage, WorkflowConfig
from forersi.utils.paths import write_private_text
from forersi.workflow_runtimes.agent_scheduler import AgentAllocation
from forersi.workflow_runtimes.exploration_pool import format_seconds
from forersi.workflow_runtimes.run_state import WorkflowState
from forersi.workflow_runtimes.task import HarnessBudget, Task
from forersi.workflow_runtimes.task_state import normalize_budget_harness_key
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

from .agent_team_graph import QuotaNoticeSnapshot
from .i18n import (
    COLOR_AMBER,
    COLOR_ROSE,
    PauseDiagnostic,
    display_harness_badge,
    localize_role_noun,
)

__all__ = [
    "BudgetHarnessModal",
    "BudgetModalOutcome",
    "format_allocation_spec",
    "parse_duration_input",
    "parse_role_allocations_spec",
    "parse_token_input",
    "parse_usd_input",
]

ALL_HARNESS_KEYS: tuple[str, ...] = ("antigravity", "codex", "claude", "pi")
DEFAULT_HARNESS_MODELS: dict[str, str] = {
    "antigravity": "gemini-4-neon",
    "codex": "gpt-5.4",
    "claude": "claude-sonnet-4-6",
    "pi": "gpt-5.4",
}
VALID_EFFORTS: frozenset[str] = frozenset(
    {"off", "minimal", "low", "medium", "high", "xhigh", "max"}
)
UNLIMITED_TOKENS: frozenset[str] = frozenset(
    {"", "none", "null", "unlimited", "inf", "∞", "不限", "无", "无限"}
)
DURATION_PART_RE = re.compile(r"(\d+(?:\.\d+)?)\s*([dhms]?)", flags=re.IGNORECASE)
ALLOC_TOKEN_RE = re.compile(
    r"^\s*(?:([a-zA-Z0-9_-]+)\s*[/:\s]\s*)?([^\s@x×*]+)"
    r"(?:\s*@\s*([a-zA-Z0-9_-]+))?"
    r"(?:\s*(?:[x×*]\s*)?(unlimited|∞|\d+))?\s*$",
    flags=re.IGNORECASE,
)


class BudgetModalOutcome:
    """Result returned to `WorkProgressApp` when `BudgetHarnessModal` closes."""

    def __init__(self, *, saved: bool, resume_requested: bool, message: str = "") -> None:
        self.saved = saved
        self.resume_requested = resume_requested
        self.message = message


def parse_duration_input(raw: str) -> float | None:
    """Parse human duration text (`6h`, `90m`, `1h30m`, `21600`, or blank/`不限`) into seconds."""
    cleaned = raw.strip().lower()
    if cleaned in UNLIMITED_TOKENS:
        return None
    if re.fullmatch(r"\d+(?:\.\d+)?", cleaned):
        val = float(cleaned)
        if val <= 0:
            raise ValueError("Time budget must be positive or blank.")
        return val
    total = 0.0
    pos = 0
    for match in DURATION_PART_RE.finditer(cleaned):
        if cleaned[pos : match.start()].strip():
            raise ValueError(f"Invalid duration format: {raw!r} (examples: 6h, 90m, 1h30m)")
        pos = match.end()
        amount = float(match.group(1))
        unit = (match.group(2) or "s").lower()
        mult = {"d": 86400.0, "h": 3600.0, "m": 60.0, "s": 1.0}[unit]
        total += amount * mult
    if cleaned[pos:].strip() or total <= 0:
        raise ValueError(f"Invalid duration format: {raw!r} (examples: 6h, 90m, 1h30m)")
    return round(total, 1)


def parse_usd_input(raw: str) -> float | None:
    """Parse USD amount (`800`, `$800`, `1250.5`, or blank/`不限`) into a positive float."""
    cleaned = raw.strip().lower().lstrip("$").replace(",", "").strip()
    if cleaned in UNLIMITED_TOKENS:
        return None
    try:
        val = float(cleaned)
    except ValueError as exc:
        raise ValueError(f"Invalid USD budget: {raw!r}") from exc
    if val <= 0:
        raise ValueError("USD budget must be greater than 0 or blank.")
    return round(val, 4)


def parse_token_input(raw: str) -> int | None:
    """Parse token cap (`500M`, `2B`, `800K`, `500000000`, or blank/`不限`) into an integer."""
    cleaned = raw.strip().lower().replace(",", "").strip()
    if cleaned in UNLIMITED_TOKENS:
        return None
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([kmb]?)", cleaned)
    if m is None:
        raise ValueError(f"Invalid token budget: {raw!r} (examples: 500M, 2B)")
    amount = float(m.group(1))
    suffix = m.group(2)
    mult = {"": 1, "k": 1_000, "m": 1_000_000, "b": 1_000_000_000}[suffix]
    total = round(amount * mult)
    if total <= 0:
        raise ValueError("Token budget must be greater than 0 or blank.")
    return total


def format_duration_input(seconds: float | None) -> str:
    """Format seconds into compact editable text (`6h`, `1h30m`, or empty string when unlimited)."""
    if seconds is None or seconds <= 0:
        return ""
    secs = round(seconds)
    if secs % 3600 == 0:
        return f"{secs // 3600}h"
    if secs % 60 == 0:
        hours, rem_m = divmod(secs // 60, 60)
        return f"{hours}h{rem_m}m" if hours > 0 else f"{rem_m}m"
    return format_seconds(secs)


def format_token_input(tokens: int | None) -> str:
    """Format token budget into compact editable text (`500M`, `2B`, or empty string)."""
    if tokens is None or tokens <= 0:
        return ""
    if tokens % 1_000_000_000 == 0:
        return f"{tokens // 1_000_000_000}B"
    if tokens % 1_000_000 == 0:
        return f"{tokens // 1_000_000}M"
    if tokens % 1_000 == 0:
        return f"{tokens // 1_000}K"
    return str(tokens)


def format_allocation_spec(
    allocations: list[AgentAllocation],
    *,
    default_harness: str,
) -> str:
    """Format role `AgentAllocation` list into concise human syntax (`agy/model@high x 3`)."""
    parts: list[str] = []
    for alloc in allocations:
        h_disp = display_harness_badge(alloc.harness or default_harness)
        q_disp = "∞" if alloc.quota == "unlimited" else str(alloc.quota)
        parts.append(f"{h_disp}/{alloc.model}@{alloc.effort} x {q_disp}")
    return ", ".join(parts)


def parse_role_allocations_spec(
    raw: str,
    *,
    default_harness: str,
    prior_allocations: list[AgentAllocation],
) -> list[AgentAllocation]:
    """Parse `harness/model@effort x quota, ...` back into validated `AgentAllocation` entries."""
    chunks = [chunk.strip() for chunk in re.split(r"[,;]+", raw) if chunk.strip()]
    if not chunks:
        raise ValueError("Each role requires at least one model allocation.")
    default_effort: ReasoningEffort = prior_allocations[0].effort if prior_allocations else "high"
    default_subagents = prior_allocations[0].max_subagents if prior_allocations else None
    parsed: list[AgentAllocation] = []
    for chunk in chunks:
        m = ALLOC_TOKEN_RE.match(chunk)
        if m is None:
            raise ValueError(
                f"Cannot parse allocation {chunk!r} (expected e.g. agy/gemini-4-neon@high x 3)"
            )
        raw_h, raw_model, raw_effort, raw_quota = m.groups()
        h_name = display_harness_badge(raw_h or default_harness)
        canon_h = canonical_harness_name("agy" if h_name == "agy" else h_name)
        harness_val: AgentHarness = "agy" if canon_h == "antigravity" else canon_h
        effort_str = (raw_effort or default_effort).strip().lower()
        if effort_str not in VALID_EFFORTS:
            raise ValueError(
                f"Unknown effort {effort_str!r} in {chunk!r} (valid: {', '.join(sorted(VALID_EFFORTS))})"
            )
        quota_val: int | str
        if raw_quota is None:
            quota_val = 1
        elif raw_quota.lower() in ("unlimited", "∞"):
            quota_val = "unlimited"
        else:
            quota_val = int(raw_quota)
        sub_cap = next(
            (p.max_subagents for p in prior_allocations if p.model == raw_model),
            default_subagents,
        )
        parsed.append(
            AgentAllocation(
                harness=harness_val,
                model=raw_model.strip(),
                effort=cast("ReasoningEffort", effort_str),
                quota=cast("Any", quota_val),
                max_subagents=sub_cap,
            )
        )
    return parsed


class BudgetHarnessModal(ModalScreen[BudgetModalOutcome | None]):
    """Zero-LLM modal for editing whole-task budgets, per-harness caps, and role harness/models."""

    BINDINGS: ClassVar[list[BindingType]] = [
        Binding("escape", "cancel", "Cancel", show=False),
    ]

    DEFAULT_CSS = """
    BudgetHarnessModal {
        align: center middle;
        background: rgba(0, 0, 0, 0.45);
    }
    #budget-dialog {
        width: 96;
        max-width: 96%;
        height: auto;
        max-height: 90%;
        background: $background;
        border: tall $surface-lighten-1;
        padding: 1 2;
    }
    #budget-title {
        text-style: bold;
        margin-bottom: 1;
    }
    #budget-scroll {
        height: auto;
        max-height: 34;
    }
    .section-title {
        text-style: bold;
        margin-top: 1;
    }
    .section-hint {
        color: $text-muted;
        margin-bottom: 1;
    }
    .field-row {
        height: 3;
        align-vertical: middle;
    }
    .field-label {
        width: 22;
        color: $text-muted;
        content-align: left middle;
        height: 3;
    }
    .compact-input {
        width: 22;
    }
    .harness-input {
        width: 16;
        margin-right: 1;
    }
    .role-input {
        width: 1fr;
    }
    .quick-btn {
        min-width: 7;
        height: 3;
        margin-left: 1;
        background: $surface;
        border: none;
    }
    .quick-btn:hover {
        color: #2f6fed;
    }
    #harness-header {
        height: 1;
        color: $text-muted;
    }
    .harness-name {
        width: 24;
        height: 3;
        content-align: left middle;
    }
    #budget-error {
        color: #e11d48;
        height: auto;
        margin-top: 1;
    }
    #budget-footer {
        height: 3;
        margin-top: 1;
        align-horizontal: right;
    }
    #budget-footer > Button {
        margin-left: 1;
        height: 3;
        border: none;
    }
    #btn-save-resume {
        background: #2f6fed;
        color: #ffffff;
        text-style: bold;
    }
    #btn-save-only {
        background: $surface;
    }
    #btn-cancel {
        background: transparent;
        color: $text-muted;
    }
    """

    def __init__(
        self,
        *,
        session_directory: Path,
        output_dir: Path,
        language: UiLanguage,
        usage_summary: SessionUsageSummary,
        workflow_state: WorkflowState | None,
        pause_diag: PauseDiagnostic | None,
        quota_notices: tuple[QuotaNoticeSnapshot, ...] = (),
    ) -> None:
        super().__init__()
        self.session_directory = session_directory
        self.output_dir = output_dir
        self.language = language
        self.usage_summary = usage_summary
        self.workflow_state = workflow_state
        self.pause_diag = pause_diag
        self.quota_notices = quota_notices
        self.task_store = Task(session_directory, auto_start_clock=False)
        self.latest_revision = self.task_store.current_task
        self.default_harness = self.read_default_harness()
        self.role_keys: list[str] = (
            list(self.latest_revision.task_submission.agent_team.roles.keys())
            if self.latest_revision is not None
            else []
        )

    @property
    def is_zh(self) -> bool:
        return self.language == "zh"

    def read_default_harness(self) -> str:
        wf = WorkflowRunner.read_workflow_session(self.session_directory) or {}
        return str(wf.get("harness") or "agy")

    def compose(self) -> ComposeResult:
        is_zh = self.is_zh
        title = (
            f"模型、多 Harness 与预算设置  ·  {self.session_directory.name}"
            if is_zh
            else f"Models, Harnesses & Budgets  ·  {self.session_directory.name}"
        )
        with Vertical(id="budget-dialog"):
            yield Static(title, id="budget-title")
            if self.pause_diag is not None and self.pause_diag.kind in (
                "quota",
                "auth",
                "budget",
                "deadline",
                "fault",
            ):
                banner = Text()
                col = COLOR_ROSE if self.pause_diag.kind == "fault" else COLOR_AMBER
                banner.append(f"! {self.pause_diag.title}：", style=f"bold {col}")
                banner.append(self.pause_diag.detail)
                yield Static(banner, id="budget-banner")

            if self.latest_revision is None:
                msg = (
                    "当前会话尚未生成初始任务修订（revision_1.json），请先启动或等待协调者完成立项。"
                    if is_zh
                    else "No accepted task revision exists yet for this session."
                )
                yield Static(msg, classes="section-hint")
                with Horizontal(id="budget-footer"):
                    yield Button("关闭" if is_zh else "Close", id="btn-cancel")
                return

            sub = self.latest_revision.task_submission
            c = sub.constraints
            tot = self.usage_summary.total
            elapsed_str = format_seconds(round(self.task_store.elapsed_seconds))
            spent_str = format_usd(tot.cost_usd)
            tok_str = format_token_count(tot.total_tokens)

            with VerticalScroll(id="budget-scroll"):
                yield Static(
                    (
                        f"全局预算（已运行 {elapsed_str} · 已消耗 {spent_str} · {tok_str} Token）"
                        if is_zh
                        else f"Session budgets (elapsed {elapsed_str} · spent {spent_str} · {tok_str} tokens)"
                    ),
                    classes="section-title",
                )
                with Horizontal(classes="field-row"):
                    yield Label("运行时间上限" if is_zh else "Time limit", classes="field-label")
                    yield Input(
                        value=format_duration_input(c.time_budget),
                        placeholder="不限 (如 6h / 90m)" if is_zh else "Unlimited (e.g. 6h)",
                        id="in-time-budget",
                        classes="compact-input",
                    )
                    yield Button("+2h", id="bump-time-2h", classes="quick-btn")
                    yield Button("+6h", id="bump-time-6h", classes="quick-btn")
                    yield Button("不限" if is_zh else "None", id="clear-time", classes="quick-btn")

                with Horizontal(classes="field-row"):
                    yield Label(
                        "总费用上限 (USD)" if is_zh else "Total USD cap", classes="field-label"
                    )
                    yield Input(
                        value=f"{c.cost_budget:g}" if c.cost_budget is not None else "",
                        placeholder="不限 (如 800)" if is_zh else "Unlimited (e.g. 800)",
                        id="in-cost-budget",
                        classes="compact-input",
                    )
                    yield Button("+$200", id="bump-cost-200", classes="quick-btn")
                    yield Button("+$500", id="bump-cost-500", classes="quick-btn")
                    yield Button("不限" if is_zh else "None", id="clear-cost", classes="quick-btn")

                with Horizontal(classes="field-row"):
                    yield Label(
                        "总 Token 上限" if is_zh else "Total token cap", classes="field-label"
                    )
                    yield Input(
                        value=format_token_input(c.token_budget),
                        placeholder="不限 (如 2B / 500M)" if is_zh else "Unlimited (e.g. 2B)",
                        id="in-token-budget",
                        classes="compact-input",
                    )
                    yield Button("不限" if is_zh else "None", id="clear-token", classes="quick-btn")

                yield Static(
                    "多 Harness 独立预算与订阅豁免"
                    if is_zh
                    else "Per-harness caps & subscription exemption",
                    classes="section-title",
                )
                yield Static(
                    (
                        "单个 Harness 达上限时会自动切换到其余可用 Harness；取消勾选「计入总费用」可豁免包月订阅虚拟金额。"
                        if is_zh
                        else "Reaching a per-harness cap automatically fails over to healthy harnesses; uncheck 'Count in total' for flat-rate subscriptions."
                    ),
                    classes="section-hint",
                )
                norm_h_budgets: dict[str, HarnessBudget] = {
                    normalize_budget_harness_key(k): v for k, v in c.harness_budgets.items()
                }
                for hk in ALL_HARNESS_KEYS:
                    badge = display_harness_badge(hk)
                    hu = self.usage_summary.by_harness.get(hk, TokenUsage())
                    hb = norm_h_budgets.get(hk)
                    qn = next((q for q in self.quota_notices if q.harness == hk), None)
                    status_tag = ""
                    if qn is not None:
                        status_tag = (
                            " [部分限流]"
                            if (is_zh and not qn.whole_harness)
                            else (" [额度已满]" if is_zh else " [quota]")
                        )
                    h_label = f"{badge}{status_tag}  ({format_usd(hu.cost_usd)} · {format_token_count(hu.total_tokens)})"
                    with Horizontal(classes="field-row"):
                        yield Label(h_label, classes="harness-name")
                        yield Input(
                            value=f"{hb.cost_budget:g}"
                            if (hb and hb.cost_budget is not None)
                            else "",
                            placeholder="USD 不限" if is_zh else "USD none",
                            id=f"in-hcost-{hk}",
                            classes="harness-input",
                        )
                        yield Input(
                            value=format_token_input(hb.token_budget if hb else None),
                            placeholder="Token 不限" if is_zh else "Tokens none",
                            id=f"in-htok-{hk}",
                            classes="harness-input",
                        )
                        yield Checkbox(
                            "计入总费用" if is_zh else "Count in total",
                            value=(hb.count_toward_total_cost if hb is not None else True),
                            id=f"chk-hcount-{hk}",
                        )

                yield Static(
                    "角色模型与跨 Harness 备用自动切换"
                    if is_zh
                    else "Role models & cross-harness failover",
                    classes="section-title",
                )
                yield Static(
                    (
                        "格式：harness/model@effort x 并发数（追加 `, codex/gpt-5.4@high x 0` 可作为额度用尽时的自动备用槽位）。"
                        if is_zh
                        else "Format: harness/model@effort x quota (append `, codex/gpt-5.4@high x 0` for automatic standby failover)."
                    ),
                    classes="section-hint",
                )
                with Horizontal(classes="field-row"):
                    yield Label("快捷操作" if is_zh else "Quick switch", classes="field-label")
                    yield Button(
                        "+codex 备用" if is_zh else "+codex standby",
                        id="quick-standby-codex",
                        classes="quick-btn",
                    )
                    yield Button(
                        "+claude 备用" if is_zh else "+claude standby",
                        id="quick-standby-claude",
                        classes="quick-btn",
                    )
                    yield Button(
                        "全切 codex" if is_zh else "All codex",
                        id="quick-switch-codex",
                        classes="quick-btn",
                    )
                    yield Button(
                        "全切 claude" if is_zh else "All claude",
                        id="quick-switch-claude",
                        classes="quick-btn",
                    )
                    yield Button(
                        "全切 agy" if is_zh else "All agy",
                        id="quick-switch-agy",
                        classes="quick-btn",
                    )

                for idx, role_name in enumerate(self.role_keys):
                    allocs = sub.agent_team.roles[role_name]
                    disp_role = (
                        f"{localize_role_noun(role_name, 'zh')} ({role_name})"
                        if is_zh
                        else role_name
                    )
                    with Horizontal(classes="field-row"):
                        yield Label(disp_role, classes="field-label")
                        yield Input(
                            value=format_allocation_spec(
                                allocs, default_harness=self.default_harness
                            ),
                            id=f"in-role-{idx}",
                            classes="role-input",
                        )

            yield Static("", id="budget-error")
            with Horizontal(id="budget-footer"):
                yield Button("取消 (Esc)" if is_zh else "Cancel (Esc)", id="btn-cancel")
                if self.workflow_state == WorkflowState.RUNNING:
                    yield Button(
                        "保存并热生效" if is_zh else "Save & Apply Live",
                        id="btn-save-only",
                    )
                else:
                    yield Button("仅保存" if is_zh else "Save Only", id="btn-save-only")
                    yield Button(
                        "▶ 保存并恢复运行" if is_zh else "▶ Save & Resume",
                        id="btn-save-resume",
                    )

    def action_cancel(self) -> None:
        self.dismiss(None)

    @on(Button.Pressed)
    def handle_button(self, event: Button.Pressed) -> None:
        bid = event.button.id or ""
        if bid == "btn-cancel":
            self.dismiss(None)
            return
        if bid == "bump-time-2h":
            self.bump_time_hours(2.0)
            return
        if bid == "bump-time-6h":
            self.bump_time_hours(6.0)
            return
        if bid == "clear-time":
            self.query_one("#in-time-budget", Input).value = ""
            return
        if bid == "bump-cost-200":
            self.bump_cost_usd(200.0)
            return
        if bid == "bump-cost-500":
            self.bump_cost_usd(500.0)
            return
        if bid == "clear-cost":
            self.query_one("#in-cost-budget", Input).value = ""
            return
        if bid == "clear-token":
            self.query_one("#in-token-budget", Input).value = ""
            return
        if bid.startswith("quick-standby-"):
            target_h = bid.removeprefix("quick-standby-")
            self.append_standby_harness(target_h)
            return
        if bid.startswith("quick-switch-"):
            target_h = bid.removeprefix("quick-switch-")
            self.switch_all_roles_harness(target_h)
            return
        if bid == "btn-save-only":
            self.commit_changes(resume_after=False)
            return
        if bid == "btn-save-resume":
            self.commit_changes(resume_after=True)

    def bump_time_hours(self, delta_hours: float) -> None:
        inp = self.query_one("#in-time-budget", Input)
        try:
            cur = parse_duration_input(inp.value)
        except ValueError:
            cur = None
        base = max(cur or 0.0, self.task_store.elapsed_seconds)
        inp.value = format_duration_input(base + delta_hours * 3600.0)

    def bump_cost_usd(self, delta_usd: float) -> None:
        inp = self.query_one("#in-cost-budget", Input)
        try:
            cur = parse_usd_input(inp.value)
        except ValueError:
            cur = None
        base = max(cur or 0.0, self.usage_summary.total.cost_usd)
        inp.value = f"{round(base + delta_usd, 2):g}"

    def append_standby_harness(self, short_h: str) -> None:
        canon_h = normalize_budget_harness_key(short_h)
        model = DEFAULT_HARNESS_MODELS.get(canon_h, "gpt-5.4")
        badge = display_harness_badge(canon_h)
        suffix = f"{badge}/{model}@high x 0"
        for idx in range(len(self.role_keys)):
            inp = self.query_one(f"#in-role-{idx}", Input)
            if f"{badge}/" not in inp.value:
                inp.value = f"{inp.value.strip()}, {suffix}" if inp.value.strip() else suffix

    def switch_all_roles_harness(self, short_h: str) -> None:
        if self.latest_revision is None:
            return
        canon_h = normalize_budget_harness_key(short_h)
        model = DEFAULT_HARNESS_MODELS.get(canon_h, "gpt-5.4")
        badge = display_harness_badge(canon_h)
        sub = self.latest_revision.task_submission
        for idx, role_name in enumerate(self.role_keys):
            inp = self.query_one(f"#in-role-{idx}", Input)
            try:
                cur_allocs = parse_role_allocations_spec(
                    inp.value,
                    default_harness=self.default_harness,
                    prior_allocations=sub.agent_team.roles[role_name],
                )
            except ValueError:
                cur_allocs = sub.agent_team.roles[role_name]
            total_q: int | str = 0
            effort = cur_allocs[0].effort if cur_allocs else "high"
            for item in cur_allocs:
                if item.quota == "unlimited":
                    total_q = "unlimited"
                    break
                total_q = int(total_q) + int(item.quota)
            q_str = "∞" if total_q == "unlimited" else str(max(1, int(total_q)))
            inp.value = f"{badge}/{model}@{effort} x {q_str}"

    def commit_changes(self, *, resume_after: bool) -> None:
        err_widget = self.query_one("#budget-error", Static)
        if self.latest_revision is None:
            self.dismiss(None)
            return
        try:
            new_time = parse_duration_input(self.query_one("#in-time-budget", Input).value)
            new_cost = parse_usd_input(self.query_one("#in-cost-budget", Input).value)
            new_tokens = parse_token_input(self.query_one("#in-token-budget", Input).value)

            new_h_budgets: dict[str, HarnessBudget] = {}
            for hk in ALL_HARNESS_KEYS:
                h_cost = parse_usd_input(self.query_one(f"#in-hcost-{hk}", Input).value)
                h_tok = parse_token_input(self.query_one(f"#in-htok-{hk}", Input).value)
                h_count = self.query_one(f"#chk-hcount-{hk}", Checkbox).value
                if h_cost is not None or h_tok is not None or not h_count:
                    new_h_budgets[display_harness_badge(hk)] = HarnessBudget(
                        token_budget=h_tok,
                        cost_budget=h_cost,
                        count_toward_total_cost=h_count,
                    )

            sub = self.latest_revision.task_submission
            new_roles: dict[str, list[AgentAllocation]] = {}
            for idx, role_name in enumerate(self.role_keys):
                raw_spec = self.query_one(f"#in-role-{idx}", Input).value
                new_roles[role_name] = parse_role_allocations_spec(
                    raw_spec,
                    default_harness=self.default_harness,
                    prior_allocations=sub.agent_team.roles[role_name],
                )

            updated_constraints = sub.constraints.model_copy(
                update={
                    "time_budget": new_time,
                    "cost_budget": new_cost,
                    "token_budget": new_tokens,
                    "harness_budgets": new_h_budgets,
                }
            )
            updated_team = sub.agent_team.model_copy(update={"roles": new_roles})
            updated_sub = sub.model_copy(
                update={
                    "constraints": updated_constraints,
                    "agent_team": updated_team,
                }
            )

            fresh_task = Task(self.session_directory, auto_start_clock=False)
            fresh_task.sync_usage(
                total_tokens=self.usage_summary.total.total_tokens,
                cost_usd=self.usage_summary.total.cost_usd,
                by_harness=self.usage_summary.by_harness,
            )
            rev = fresh_task.publish_task(updated_sub, allow_clear_stop=True)
            self.sync_entry_harness_if_migrated(new_roles)
        except Exception as exc:
            err_widget.update(str(exc))
            return

        msg = (
            f"已保存第 {rev.revision_number} 版配置"
            if self.is_zh
            else f"Saved task revision {rev.revision_number}"
        )
        self.dismiss(BudgetModalOutcome(saved=True, resume_requested=resume_after, message=msg))

    def sync_entry_harness_if_migrated(
        self,
        new_roles: Mapping[str, list[AgentAllocation]],
    ) -> None:
        """Update saved `harness`/`entry_model` on stopped sessions when all active roles migrated."""
        if self.workflow_state == WorkflowState.RUNNING:
            return
        active_pairs = [
            (
                canonical_harness_name(alloc.harness or self.default_harness),
                alloc.model,
            )
            for allocs in new_roles.values()
            for alloc in allocs
            if alloc.quota != 0
        ]
        if not active_pairs:
            return
        cur_canon = canonical_harness_name(self.default_harness)
        if any(h == cur_canon for h, _ in active_pairs):
            return
        next_canon, next_model = active_pairs[0]
        next_h = "agy" if next_canon == "antigravity" else next_canon
        for path in (
            WorkflowRunner.runtime_directory(self.session_directory)
            / WorkflowConfig.SESSION_RECORD_NAME,
            WorkflowRunner.session_record_path(self.output_dir, self.session_directory.name),
        ):
            if not path.is_file():
                continue
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
                if not isinstance(raw, dict):
                    continue
                raw["harness"] = next_h
                raw["entry_model"] = next_model
                write_private_text(path, json.dumps(raw, indent=2, ensure_ascii=False) + "\n")
            except (OSError, ValueError):
                continue
