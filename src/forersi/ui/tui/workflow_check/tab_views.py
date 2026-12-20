# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Pure Rich renderable builders for the three `forersi check` inspector tabs."""

from __future__ import annotations

from collections.abc import Sequence

from rich.console import Group, RenderableType
from rich.syntax import Syntax
from rich.text import Text

from forersi.config import Config, UiLanguage
from forersi.workflow_runtimes.workflow_check import (
    WorkflowCheckBundle,
    WorkflowCognitiveCheckResult,
)

from ..work_progress.detail_widgets import (
    PROSE_MAX_WIDTH,
    CleanMarkdown,
    MaxWidthBlock,
    OverviewNoteBlock,
    ProseText,
    format_action_button,
    section_heading,
    syntax_theme_for_light,
)
from ..work_progress.i18n import (
    COLOR_AMBER,
    COLOR_BLUE,
    COLOR_GREEN,
    COLOR_LAVENDER,
    COLOR_ROSE,
    COLOR_SKY,
)
from .view_models import (
    CheckInspectorEntry,
    WalkthroughPhase,
    apply_click_meta,
    extract_bracket_section_hint,
    shorten_path_middle,
)

__all__ = [
    "build_contracts_renderable",
    "build_sections_renderables",
    "build_walkthrough_renderable",
]


def build_walkthrough_renderable(
    *,
    bundle: WorkflowCheckBundle,
    config: Config,
    phase: WalkthroughPhase,
    elapsed_seconds: float,
    cognitive_result: WorkflowCognitiveCheckResult | None,
    cognitive_error: str | None,
    language: UiLanguage,
    light_theme: bool,
) -> Group:
    """Build Tab 1: Layer-1 static contract verdict + Layer-2 cognitive walkthrough report."""
    zh = language == "zh"
    blocks: list[RenderableType] = []

    if zh:
        static_title = "第 1 层 零 Token 静态契约核验"
        static_sub = (
            f"{bundle.templates_checked} 模板  {bundle.branches_checked} 分支  "
            f"{len(bundle.state_graphs)} 状态图  {bundle.mcp_tools_checked} MCP 工具  "
            f"{len(bundle.cross_sections)} 完整渲染截面"
        )
    else:
        static_title = "Layer 1  Zero-Token Static Contract Check"
        static_sub = (
            f"{bundle.templates_checked} templates  {bundle.branches_checked} branches  "
            f"{len(bundle.state_graphs)} state graphs  {bundle.mcp_tools_checked} MCP tools  "
            f"{len(bundle.cross_sections)} full sections"
        )
    blocks.append(section_heading(static_title, static_sub))

    verdict_prose = ProseText()
    if bundle.violations:
        verdict_prose.append("未通过 " if zh else "FAILED ", style=f"bold {COLOR_ROSE}")
        if zh:
            verdict_prose.append(
                f"发现 {len(bundle.violations)} 项静态契约违规，已跳过第 2 层大模型调用以节省配额。"
            )
        else:
            verdict_prose.append(
                f"Detected {len(bundle.violations)} static contract violation(s); "
                "skipped Layer-2 LLM call so zero quota was spent."
            )
    else:
        verdict_prose.append("通过 " if zh else "PASSED ", style=f"bold {COLOR_GREEN}")
        if zh:
            verdict_prose.append(
                "全部 Jinja2 模板继承链、多分支截面、StateGraph 活性及 FastMCP 工具参数契约均已对齐。"
            )
        else:
            verdict_prose.append(
                "All Jinja2 inheritance chains, conditional branches, StateGraph liveness, "
                "and FastMCP tool parameter schemas match."
            )

    action_row = Text(no_wrap=True)
    action_row.append_text(
        format_action_button(
            "查看状态与工具" if zh else "Open State & Tools",
            action="app.switch_tab('contracts')",
            color=COLOR_BLUE,
        )
    )
    action_row.append("  ")
    action_row.append_text(
        format_action_button(
            "翻阅完整提示词" if zh else "Browse Full Prompts",
            action="app.switch_tab('sections')",
            color=COLOR_SKY,
        )
    )
    blocks.append(
        OverviewNoteBlock(
            Group(verdict_prose, action_row),
            rail_text="  │ ",
            rail_style=None,
        )
    )

    if bundle.violations:
        blocks.append(Text(""))
        for index, item in enumerate(bundle.violations, start=1):
            row = ProseText()
            row.append(f"{index}. ", style=f"bold {COLOR_ROSE}")
            row.append(item)
            target = extract_bracket_section_hint(item)
            if target:
                escaped = target.replace("'", "\\'")
                btn_line = Text(no_wrap=True)
                btn_line.append_text(
                    format_action_button(
                        "定位截面" if zh else "Inspect section",
                        action=f"app.jump_template('{escaped}')",
                        color=COLOR_ROSE,
                    )
                )
                blocks.append(OverviewNoteBlock(Group(row, btn_line), rail_text="  │ "))
            else:
                blocks.append(OverviewNoteBlock(row, rail_text="  │ "))

    if bundle.advisories:
        blocks.append(Text(""))
        if zh:
            adv_title = f"静态提醒 ({len(bundle.advisories)})"
        else:
            adv_title = f"Static Advisories ({len(bundle.advisories)})"
        blocks.append(section_heading(adv_title))
        for index, adv in enumerate(bundle.advisories, start=1):
            row = ProseText()
            row.append(f"{index}. ", style=f"bold {COLOR_AMBER}")
            row.append(adv)
            blocks.append(OverviewNoteBlock(row, rail_text="  │ "))

    blocks.append(Text(""))
    walk_sub = cognitive_result.format_usage_summary() if cognitive_result is not None else ""
    if zh:
        walk_title = "第 2 层 只读单回合认知走查与故障预演"
    else:
        walk_title = "Layer 2  Single-Turn Read-Only Cognitive Walkthrough & Pre-Mortem"
    blocks.append(section_heading(walk_title, walk_sub))

    if phase == "skipped_violations":
        if zh:
            skip_msg = "请先修复上方第 1 层静态契约违规后重新运行 forersi check。"
        else:
            skip_msg = "Fix the Layer-1 static contract violations above and re-run forersi check."
        blocks.append(OverviewNoteBlock(ProseText(skip_msg, style="dim"), rail_text="  │ "))
    elif phase == "running":
        elapsed_int = int(max(0.0, elapsed_seconds))
        harness_hint = config.workflow.harness or "auto"
        model_hint = config.workflow.entry_model or "default"
        running_msg = ProseText()
        if zh:
            running_msg.append(
                f"正在物理只读沙盒中执行单回合认知走查 ({harness_hint} / {model_hint}，已耗时 {elapsed_int}s)。\n",
                style=f"bold {COLOR_AMBER}",
            )
            running_msg.append(
                f"已一次性内联 {len(bundle.cross_sections)} 个未截断提示词截面与 "
                f"{len(bundle.context_documents)} 份任务/引用共享文件，禁用一切磁盘写入与 Shell 命令。"
                "等待期间可随时按 2 或 3 浏览状态图、MCP 工具表与完整提示词。"
            )
        else:
            running_msg.append(
                f"Executing single-turn read-only cognitive walkthrough "
                f"({harness_hint} / {model_hint}, {elapsed_int}s elapsed).\n",
                style=f"bold {COLOR_AMBER}",
            )
            running_msg.append(
                f"Inlined {len(bundle.cross_sections)} untruncated prompt cross-sections and "
                f"{len(bundle.context_documents)} task/reference files with disk writes and shell "
                "commands physically disabled. Press 2 or 3 anytime to inspect state graphs, "
                "MCP schemas, and prompts."
            )
        blocks.append(OverviewNoteBlock(running_msg, rail_text="  │ "))
    elif phase == "error":
        err_msg = ProseText()
        err_msg.append(
            "认知走查未能完成：" if zh else "Cognitive walkthrough failed: ",
            style=f"bold {COLOR_ROSE}",
        )
        err_msg.append(cognitive_error or "Unknown error")
        retry_row = Text(no_wrap=True)
        retry_row.append_text(
            format_action_button(
                "重试 r" if zh else "Retry r",
                action="app.retry_walkthrough()",
                color=COLOR_BLUE,
            )
        )
        blocks.append(OverviewNoteBlock(Group(err_msg, retry_row), rail_text="  │ "))
    elif cognitive_result is not None:
        md = CleanMarkdown(
            cognitive_result.output or "(Empty cognitive check output)",
            code_theme=syntax_theme_for_light(light_theme),
        )
        blocks.append(MaxWidthBlock(md, max_width=PROSE_MAX_WIDTH, indent="  "))

    return Group(*blocks)


def build_contracts_renderable(
    *,
    bundle: WorkflowCheckBundle,
    language: UiLanguage,
) -> Group:
    """Build Tab 2: declarative `StateGraph` topologies + per-role FastMCP tool contracts."""
    zh = language == "zh"
    blocks: list[RenderableType] = []

    if zh:
        graph_heading = "状态机拓扑与监督回合契约 (StateGraph)"
        graph_sub = f"共 {len(bundle.state_graphs)} 张状态图"
    else:
        graph_heading = "StateGraph & Supervisory Turn-Gate Topology"
        graph_sub = f"{len(bundle.state_graphs)} graphs"
    blocks.append(section_heading(graph_heading, graph_sub))

    if not bundle.state_graphs:
        if zh:
            empty_msg = "当前工作流未声明显式 StateGraph，直接通过角色回合驱动运行。"
        else:
            empty_msg = (
                "No declarative StateGraph declared on this workflow; "
                "driven directly by role turn loops."
            )
        blocks.append(OverviewNoteBlock(ProseText(empty_msg, style="dim"), rail_text="  │ "))
    else:
        for graph in bundle.state_graphs:
            blocks.append(Text(""))
            title_line = ProseText()
            title_line.append(f"  {graph.graph_name}", style=f"bold {COLOR_BLUE}")
            role_label = "角色" if zh else "role"
            title_line.append(f"   {role_label}: ", style="dim")
            title_line.append(graph.role_name, style=f"bold {COLOR_SKY}")
            if graph.is_companion:
                badge = " (配套监督 sidecar)" if zh else " (companion sidecar)"
                title_line.append(badge, style=COLOR_LAVENDER)
            origins = ", ".join(graph.reset_origins) if graph.reset_origins else "entry"
            origin_label = "   重置锚点: " if zh else "   reset_origins: "
            title_line.append(origin_label, style="dim")
            title_line.append(origins, style=COLOR_GREEN)
            blocks.append(title_line)

            for step in graph.steps:
                step_header = Text(no_wrap=True)
                origin_mark = "● " if step.is_reset_origin else "○ "
                origin_style = f"bold {COLOR_GREEN}" if step.is_reset_origin else "dim"
                step_header.append(origin_mark, style=origin_style)
                step_header.append(step.state, style="bold")
                if step.template:
                    step_header.append(f"  ({step.template})  ", style="dim")
                    escaped_state = step.state.replace("'", "\\'")
                    step_header.append_text(
                        format_action_button(
                            "查看提示词" if zh else "View prompt",
                            action=f"app.jump_template('{escaped_state}')",
                            color=COLOR_SKY,
                        )
                    )

                exits_line = ProseText()
                exits_line.append("出口工具: " if zh else "Exit tools: ", style="dim")
                exits_line.append(
                    ", ".join(step.exit_tools) if step.exit_tools else "none",
                    style=f"bold {COLOR_AMBER}",
                )
                exits_line.append("   合法下游: " if zh else "   Allowed next: ", style="dim")
                exits_line.append(
                    ", ".join(step.allowed_next) if step.allowed_next else "terminal",
                    style=COLOR_GREEN,
                )

                purpose_line = ProseText(step.purpose, style="dim")
                blocks.append(
                    OverviewNoteBlock(
                        Group(step_header, exits_line, purpose_line),
                        max_width=PROSE_MAX_WIDTH + 16,
                        rail_text="    │ ",
                    )
                )

    blocks.append(Text(""))
    if zh:
        tools_heading = "各角色 FastMCP 工具签名与必填契约"
        tools_sub = "* 表示必填参数"
    else:
        tools_heading = "Live Role FastMCP Tool Signatures & Required Schemas"
        tools_sub = "* marks required parameters"
    blocks.append(section_heading(tools_heading, tools_sub))

    for role_name, tools_map in bundle.mcp_schemas.items():
        blocks.append(Text(""))
        role_header = Text()
        role_header.append(f"  {role_name}", style=f"bold {COLOR_BLUE}")
        count_tag = f"  ({len(tools_map)} 个工具)" if zh else f"  ({len(tools_map)} tools)"
        role_header.append(count_tag, style="dim")
        blocks.append(role_header)

        for tool_name, tool_meta in sorted(tools_map.items()):
            required_set = set(tool_meta.get("required", ()))
            sig = ProseText()
            sig.append(tool_name, style=f"bold {COLOR_SKY}")
            sig.append("(")
            props = list(tool_meta.get("properties", ()))
            for idx, prop in enumerate(props):
                if idx > 0:
                    sig.append(", ", style="dim")
                if prop in required_set:
                    sig.append(f"{prop}*", style=f"bold {COLOR_AMBER}")
                else:
                    sig.append(prop)
            sig.append(")")
            desc = str(tool_meta.get("description") or "").strip()
            if desc:
                item_group: RenderableType = Group(sig, ProseText(desc, style="dim"))
            else:
                item_group = sig
            blocks.append(
                OverviewNoteBlock(
                    item_group,
                    max_width=PROSE_MAX_WIDTH + 16,
                    rail_text="    │ ",
                )
            )

    return Group(*blocks)


def build_sections_renderables(
    *,
    entries: Sequence[CheckInspectorEntry],
    selected_index: int,
    language: UiLanguage,
    light_theme: bool,
    terminal_width: int,
) -> tuple[RenderableType, RenderableType, RenderableType]:
    """Build `(narrow_selector, catalog_renderable, reader_renderable)` for Tab 3."""
    if not entries:
        empty = Text("No rendered cross-sections available.", style="dim")
        return empty, empty, empty

    zh = language == "zh"
    current = entries[selected_index]

    narrow_line1 = Text(no_wrap=True)
    narrow_line1.append_text(
        format_action_button(
            "上 p" if zh else "Prev p",
            action="app.step_entry(-1)",
            color=COLOR_BLUE,
        )
    )
    narrow_line1.append(f" {selected_index + 1}/{len(entries)} ", style="dim")
    narrow_title = shorten_path_middle(
        current.catalog_label,
        max(24, (terminal_width or 90) - 32),
    )
    narrow_line1.append(narrow_title, style=f"bold {COLOR_SKY}")
    narrow_line1.append(" ")
    narrow_line1.append_text(
        format_action_button(
            "下 n" if zh else "Next n",
            action="app.step_entry(1)",
            color=COLOR_BLUE,
        )
    )
    narrow_line2 = Text(no_wrap=True)
    if zh:
        narrow_stats = f"{current.line_count} 行  {current.byte_size:,} B  (100% 未截断)"
    else:
        narrow_stats = f"{current.line_count} lines  {current.byte_size:,} B  (100% untruncated)"
    narrow_line2.append(narrow_stats, style="dim")
    narrow_selector = Group(narrow_line1, narrow_line2)

    catalog_lines: list[RenderableType] = []
    prompt_count = sum(1 for item in entries if item.kind == "prompt")
    doc_count = len(entries) - prompt_count
    seen_groups: set[str] = set()

    for idx, item in enumerate(entries):
        group_key = "prompt" if item.kind == "prompt" else "context"
        if group_key not in seen_groups:
            if seen_groups:
                catalog_lines.append(Text(""))
            seen_groups.add(group_key)
            if group_key == "prompt":
                if zh:
                    heading_text = f"渲染提示词截面 ({prompt_count})"
                else:
                    heading_text = f"Rendered Prompts ({prompt_count})"
            else:
                if zh:
                    heading_text = f"任务书与引用脚本 ({doc_count})"
                else:
                    heading_text = f"Task & Reference Files ({doc_count})"
            hdr = Text()
            hdr.append("▍ ", style=f"bold {COLOR_BLUE}")
            hdr.append(heading_text, style="bold")
            catalog_lines.append(hdr)

        is_selected = idx == selected_index
        row = Text(no_wrap=True)
        marker = "▸ " if is_selected else "  "
        row.append(marker, style=f"bold {COLOR_BLUE}" if is_selected else "dim")
        short_title = shorten_path_middle(item.catalog_label, 37)
        row.append(short_title, style=f"bold {COLOR_BLUE}" if is_selected else "")
        catalog_lines.append(apply_click_meta(row, f"app.select_entry({idx})"))

    if zh:
        kind_badge = {
            "prompt": "渲染后提示词全文 (100% 未截断)",
            "task": "任务规格全文",
            "reference": "引用会话 shared/ 脚本全文",
        }[current.kind]
        stats_sub = f"{kind_badge}  |  {current.line_count} 行  {current.byte_size:,} B"
    else:
        kind_badge = {
            "prompt": "Full Rendered Prompt Cross-Section (100% untruncated)",
            "task": "Task Specification",
            "reference": "Referenced Session shared/ File",
        }[current.kind]
        stats_sub = f"{kind_badge}  |  {current.line_count} lines  {current.byte_size:,} B"

    reader_blocks: list[RenderableType] = [section_heading(current.title, stats_sub)]
    if current.path is not None:
        path_line = Text()
        path_line.append("  路径: " if zh else "  Path: ", style="dim")
        path_line.append(str(current.path), style=COLOR_SKY)
        reader_blocks.append(path_line)
    reader_blocks.append(Text(""))
    reader_blocks.append(
        Syntax(
            current.content,
            current.lexer,
            theme=syntax_theme_for_light(light_theme),
            line_numbers=(current.kind != "prompt"),
            word_wrap=True,
            background_color="default",
        )
    )
    return narrow_selector, Group(*catalog_lines), Group(*reader_blocks)
