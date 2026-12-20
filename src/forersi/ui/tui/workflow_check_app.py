# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Self-contained Textual inspector for `forersi check` static contracts and cognitive walkthroughs."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar, Literal

from rich.console import Group, RenderableType
from rich.syntax import Syntax
from rich.text import Text
from textual import events, on
from textual.app import App, ComposeResult
from textual.binding import Binding, BindingType
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.widgets import ContentSwitcher, Static, Tab, Tabs

from forersi.agent_runtimes.usage import format_token_count, format_usd
from forersi.config import Config, UiLanguage, read_ui_language, ui_language_path
from forersi.utils.paths import write_private_text
from forersi.workflow_runtimes.workflow_check import (
    WorkflowCheckBundle,
    WorkflowCognitiveCheckResult,
    run_workflow_cognitive_check,
)

from .work_progress.app import MARKDOWN_CONSOLE_THEME
from .work_progress.detail_widgets import (
    FORERSI_ANSI_LIGHT_THEME,
    PROSE_MAX_WIDTH,
    CleanMarkdown,
    MaxWidthBlock,
    OverviewNoteBlock,
    ProseText,
    SelectableBody,
    display_cell_len,
    format_action_button,
    install_forersi_ansi_themes,
    resolve_tui_theme_config,
    section_heading,
    set_active_syntax_light_theme,
    syntax_theme_for_light,
)
from .work_progress.i18n import (
    COLOR_AMBER,
    COLOR_BLUE,
    COLOR_GREEN,
    COLOR_LAVENDER,
    COLOR_ROSE,
    COLOR_SKY,
)
from .work_progress.scrollbar import install_thin_scrollbar

__all__ = [
    "CheckInspectorEntry",
    "CognitiveWalkthroughRunner",
    "WorkflowCheckApp",
]

type CheckTabId = Literal["walkthrough-tab", "contracts-tab", "sections-tab"]
type WalkthroughPhase = Literal["skipped_violations", "running", "completed", "error"]
type CognitiveWalkthroughRunner = Callable[
    [WorkflowCheckBundle, Config, Sequence[Path]],
    Awaitable[WorkflowCognitiveCheckResult],
]

WIDE_CATALOG_MIN_COLUMNS = 112


@dataclass(frozen=True, slots=True)
class CheckInspectorEntry:
    """One 100% untruncated rendered prompt section or task/reference file in Tab 3."""

    kind: Literal["prompt", "task", "reference"]
    title: str
    catalog_label: str
    subtitle: str
    content: str
    lexer: str
    line_count: int
    byte_size: int
    path: Path | None = None


async def default_cognitive_runner(
    bundle: WorkflowCheckBundle,
    config: Config,
    reference_directories: Sequence[Path],
) -> WorkflowCognitiveCheckResult:
    """Invoke the standard single-turn read-only Layer-2 cognitive walkthrough."""
    return await run_workflow_cognitive_check(
        bundle,
        config=config,
        reference_directories=reference_directories,
    )


class WorkflowCheckApp(App[int], inherit_bindings=False):
    """Interactive zero-side-effect TUI for `forersi check`.

    Mounts immediately (`< 0.4s`) after Layer-1 static contract verification so operators can
    browse `StateGraph` topologies, live FastMCP tool signatures, 100% untruncated `M0..M3`
    rendered prompts, and `--reference/shared/` evaluation scripts while Layer-2 single-turn
    cognitive walkthrough executes asynchronously in the background.

    Lifecycle flow:
        mount Layer-1 bundle (< 0.4s) --> render tabs (1 Walkthrough, 2 State & Tools, 3 Prompts & Files)
          +-- bundle.violations non-empty --> highlight violations & jump links (0 LLM tokens spent)
          +-- Layer-1 clean               --> launch background `cognitive_runner` + 1s stopwatch
                                          --> update masthead token/USD badge & Markdown report on finish
        operator presses `q` / `Ctrl+C`   --> cancel in-flight task cleanly --> return exit status
    """

    ENABLE_COMMAND_PALETTE = False
    BINDINGS: ClassVar[list[BindingType]] = [
        Binding("q", "quit_inspector", show=False),
        Binding("ctrl+c", "quit_inspector", show=False),
        Binding("1", "switch_tab('walkthrough-tab')", show=False),
        Binding("2", "switch_tab('contracts-tab')", show=False),
        Binding("3", "switch_tab('sections-tab')", show=False),
        Binding("j,down,n,right_square_bracket", "step_entry(1)", show=False),
        Binding("k,up,p,left_square_bracket", "step_entry(-1)", show=False),
        Binding("l,L", "toggle_language", show=False),
        Binding("r", "retry_walkthrough", show=False),
    ]

    CSS = """
    Screen { background: $background; color: $text; }
    Screen > .screen--selection { background: #dbeafe; color: #1e3a8a; }
    Screen * {
        scrollbar-size: 1 1;
        scrollbar-background: $background;
        scrollbar-background-hover: $background;
        scrollbar-background-active: $background;
        scrollbar-color: $text-muted;
        scrollbar-color-hover: #2f6fed;
        scrollbar-color-active: #2f6fed;
        link-style: none;
        link-background: transparent;
        link-background-hover: transparent;
        link-color-hover: #2f6fed;
        link-style-hover: underline;
    }
    #masthead { height: 2; padding: 0 2; }
    #view-tabs { height: 2; width: auto; }
    #view-tabs > #tabs-scroll,
    #view-tabs #tabs-list-bar,
    #view-tabs #tabs-list { width: auto; min-width: 0; }
    #view-tabs Underline { width: 100%; }
    #masthead-status {
        width: 1fr;
        height: 1;
        padding: 0 1;
        content-align: right top;
        text-wrap: nowrap;
        text-overflow: ellipsis;
    }
    #masthead-cost {
        width: auto;
        height: 1;
        padding: 0 0 0 1;
        text-wrap: nowrap;
    }
    #context-bar {
        height: 2;
        margin: 0 2 1 2;
        padding: 0 1;
        background: $surface;
        color: $text;
    }
    #view-switcher { height: 1fr; }
    .check-scroll-pane { height: 1fr; padding: 0 2 1 2; }
    #sections-pane { height: 1fr; padding: 0 2 1 2; }
    #narrow-selector {
        height: 2;
        margin: 0 0 1 0;
        padding: 0 1;
        background: $surface;
    }
    #sections-split { height: 1fr; }
    #catalog-scroll {
        width: 42;
        height: 1fr;
        padding: 0 1 0 0;
        border-right: tall $panel;
    }
    #reader-scroll {
        width: 1fr;
        height: 1fr;
        padding: 0 0 0 2;
    }
    #reader-scroll.-full-width {
        padding: 0;
    }
    Tab { height: 1; padding: 0 1; background: $background; }
    Tab:hover { color: #2f6fed; background: $background; }
    Tab.-active, #view-tabs:focus .-active {
        color: #2f6fed;
        background: $background;
        text-style: bold;
    }
    #view-tabs .underline--bar, #view-tabs:focus .underline--bar {
        color: #2f6fed;
        background: $background;
    }
    """

    def __init__(
        self,
        *,
        bundle: WorkflowCheckBundle,
        config: Config,
        reference_directories: Sequence[Path] = (),
        cognitive_runner: CognitiveWalkthroughRunner = default_cognitive_runner,
        persist_language: bool = True,
    ) -> None:
        """Bind verified `bundle`, CLI `config`, inspector entries, and async walkthrough runner."""
        install_thin_scrollbar()
        ansi_color, initial_theme = resolve_tui_theme_config(None)
        super().__init__(ansi_color=ansi_color)
        self.console.push_theme(MARKDOWN_CONSOLE_THEME)
        install_forersi_ansi_themes(self)
        self.theme = initial_theme
        set_active_syntax_light_theme(initial_theme == FORERSI_ANSI_LIGHT_THEME)

        self.bundle = bundle
        self.config = config
        self.reference_directories = tuple(reference_directories)
        self.cognitive_runner = cognitive_runner
        self.persist_language = persist_language
        self.language: UiLanguage = read_ui_language(ui_language_path())

        self.active_tab: CheckTabId = "walkthrough-tab"
        self.entries: tuple[CheckInspectorEntry, ...] = build_inspector_entries(bundle)
        self.selected_index: int = 0
        self.compact_layout: bool = False

        self.phase: WalkthroughPhase = "skipped_violations" if bundle.violations else "running"
        self.started_monotonic: float = time.monotonic()
        self.cognitive_task: asyncio.Task[None] | None = None
        self.cognitive_result: WorkflowCognitiveCheckResult | None = None
        self.cognitive_error: str | None = None
        self.cancelled_by_user: bool = False

    def compose(self) -> ComposeResult:
        """Compose the top masthead, workflow context strip, and three switchable views."""
        with Horizontal(id="masthead"):
            yield Tabs(
                Tab(self.tab_title("walkthrough-tab"), id="walkthrough-tab"),
                Tab(self.tab_title("contracts-tab"), id="contracts-tab"),
                Tab(self.tab_title("sections-tab"), id="sections-tab"),
                id="view-tabs",
            )
            yield Static("", id="masthead-status", markup=False)
            yield Static("", id="masthead-cost", markup=False)
        yield Static("", id="context-bar", markup=False)
        with ContentSwitcher(initial="walkthrough-tab", id="view-switcher"):
            with VerticalScroll(id="walkthrough-tab", classes="check-scroll-pane"):
                yield SelectableBody(id="walkthrough-body")
            with VerticalScroll(id="contracts-tab", classes="check-scroll-pane"):
                yield SelectableBody(id="contracts-body")
            with Vertical(id="sections-tab"):
                yield Static("", id="narrow-selector", markup=False)
                with Horizontal(id="sections-split"):
                    with VerticalScroll(id="catalog-scroll"):
                        yield SelectableBody(id="catalog-body")
                    with VerticalScroll(id="reader-scroll"):
                        yield SelectableBody(id="reader-body")

    def on_mount(self) -> None:
        """Render initial static views immediately and start background cognitive walkthrough."""
        self.sync_responsive_mode(self.size.width)
        self.refresh_all_surfaces()
        self.set_interval(1.0, self.tick_stopwatch)
        if not self.bundle.violations:
            self.start_walkthrough_task()

    def on_resize(self, event: events.Resize) -> None:
        """Adapt Tab 3 master-detail vs compact top-selector layout and re-render banners."""
        changed = self.sync_responsive_mode(event.size.width)
        self.refresh_header_and_context()
        if changed:
            self.refresh_sections_surface()

    @on(events.TextSelected)
    def copy_selected_text(self) -> None:
        """Copy mouse-selected text directly to the terminal/OS clipboard via OSC 52."""
        if selected := self.screen.get_selected_text():
            self.copy_to_clipboard(selected)

    @on(Tabs.TabActivated, "#view-tabs")
    def handle_tab_activated(self, event: Tabs.TabActivated) -> None:
        """Switch the active inspector pane when a masthead tab is clicked or activated."""
        if event.tab is None or not event.tab.id:
            return
        tab_id = event.tab.id
        if tab_id in ("walkthrough-tab", "contracts-tab", "sections-tab"):
            self.active_tab = tab_id
            self.query_one("#view-switcher", ContentSwitcher).current = tab_id

    def start_walkthrough_task(self) -> None:
        """Launch or restart the background Layer-2 single-turn cognitive walkthrough."""
        if self.cognitive_task is not None and not self.cognitive_task.done():
            return
        self.phase = "running"
        self.cognitive_error = None
        self.cognitive_result = None
        self.started_monotonic = time.monotonic()
        self.refresh_header_and_context()
        self.refresh_walkthrough_surface()
        self.cognitive_task = asyncio.create_task(self.execute_walkthrough())

    async def execute_walkthrough(self) -> None:
        """Run `cognitive_runner` in background and refresh UI badges and report upon completion."""
        try:
            result = await self.cognitive_runner(
                self.bundle,
                self.config,
                self.reference_directories,
            )
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self.cognitive_error = str(error)
            self.phase = "error"
        else:
            self.cognitive_result = result
            self.phase = "completed"
        self.refresh_header_and_context()
        self.refresh_walkthrough_surface()

    def tick_stopwatch(self) -> None:
        """Refresh the live elapsed-seconds counter while Layer-2 is running."""
        if self.phase == "running":
            self.refresh_header_and_context()
            if self.active_tab == "walkthrough-tab":
                self.refresh_walkthrough_surface()

    # ------------------------------------------------------------------
    # Interactive actions & navigation hooks
    # ------------------------------------------------------------------

    def action_switch_tab(self, tab_id: str) -> None:
        """Activate `tab_id` (`walkthrough-tab`, `contracts-tab`, or `sections-tab`)."""
        if tab_id not in ("walkthrough-tab", "contracts-tab", "sections-tab"):
            return
        self.active_tab = tab_id
        self.query_one("#view-tabs", Tabs).active = tab_id
        self.query_one("#view-switcher", ContentSwitcher).current = tab_id

    def action_select_entry(self, index: int) -> None:
        """Select prompt/file entry `index` in Tab 3 and scroll its reader back to top."""
        if not self.entries:
            return
        clamped = max(0, min(int(index), len(self.entries) - 1))
        self.selected_index = clamped
        if self.active_tab != "sections-tab":
            self.action_switch_tab("sections-tab")
        self.refresh_sections_surface()
        with suppress(Exception):
            self.query_one("#reader-scroll", VerticalScroll).scroll_home(animate=False)

    def action_step_entry(self, delta: int) -> None:
        """Step forward or backward through Tab 3 rendered prompts and context files."""
        if not self.entries:
            return
        if self.active_tab != "sections-tab":
            return
        next_idx = (self.selected_index + int(delta)) % len(self.entries)
        self.action_select_entry(next_idx)

    def action_jump_template(self, template_or_state: str) -> None:
        """Jump from Tab 1/2 straight to the matching rendered cross-section in Tab 3."""
        needle = template_or_state.strip().lower()
        stem = Path(needle).stem.lower()
        for idx, entry in enumerate(self.entries):
            haystack = f"{entry.title} {entry.subtitle}".lower()
            if needle in haystack or (stem and stem in haystack):
                self.action_select_entry(idx)
                return
        self.action_switch_tab("sections-tab")

    def action_toggle_language(self) -> None:
        """Switch UI chrome between English (`en`) and Chinese (`zh`)."""
        self.language = "zh" if self.language == "en" else "en"
        if self.persist_language:
            with suppress(OSError):
                write_private_text(ui_language_path(), f"{self.language}\n")
        for tab_id in ("walkthrough-tab", "contracts-tab", "sections-tab"):
            with suppress(Exception):
                self.query_one(f"#{tab_id}", Tab).label = self.tab_title(tab_id)
        self.refresh_all_surfaces()

    def action_retry_walkthrough(self) -> None:
        """Retry Layer-2 cognitive walkthrough after a transient harness or network error."""
        if self.phase == "error" and not self.bundle.violations:
            self.start_walkthrough_task()

    async def action_quit_inspector(self) -> None:
        """Cancel any in-flight walkthrough subprocess cleanly and close the TUI."""
        if self.cognitive_task is not None and not self.cognitive_task.done():
            self.cancelled_by_user = True
            self.cognitive_task.cancel()
            with suppress(asyncio.CancelledError):
                await self.cognitive_task
        exit_code = 1 if (self.bundle.violations or self.cognitive_error) else 0
        self.exit(exit_code)

    # ------------------------------------------------------------------
    # Rendering helpers for masthead, walkthrough, contracts, & prompts
    # ------------------------------------------------------------------

    def is_zh(self) -> bool:
        """Return `True` when Chinese UI labels are active."""
        return self.language == "zh"

    def tab_title(self, tab_id: CheckTabId) -> str:
        """Return localized masthead tab title sized for wide or compact viewports."""
        if self.compact_layout:
            if self.is_zh():
                return {
                    "walkthrough-tab": "1 走查",
                    "contracts-tab": f"2 工具 ({self.bundle.mcp_tools_checked})",
                    "sections-tab": f"3 截面 ({len(self.entries)})",
                }[tab_id]
            return {
                "walkthrough-tab": "1 Report",
                "contracts-tab": f"2 Tools ({self.bundle.mcp_tools_checked})",
                "sections-tab": f"3 Prompts ({len(self.entries)})",
            }[tab_id]
        if self.is_zh():
            return {
                "walkthrough-tab": "1 认知走查",
                "contracts-tab": f"2 状态与工具 ({self.bundle.mcp_tools_checked})",
                "sections-tab": f"3 提示词与文件 ({len(self.entries)})",
            }[tab_id]
        return {
            "walkthrough-tab": "1 Walkthrough",
            "contracts-tab": f"2 State & Tools ({self.bundle.mcp_tools_checked})",
            "sections-tab": f"3 Prompts & Files ({len(self.entries)})",
        }[tab_id]

    def sync_responsive_mode(self, width: int) -> bool:
        """Switch Tab 3 between two-column master-detail and compact full-width mode."""
        effective_width = width if width > 0 else 144
        want_compact = effective_width < WIDE_CATALOG_MIN_COLUMNS
        changed = want_compact != self.compact_layout
        self.compact_layout = want_compact
        if changed:
            for tab_id in ("walkthrough-tab", "contracts-tab", "sections-tab"):
                with suppress(Exception):
                    self.query_one(f"#{tab_id}", Tab).label = self.tab_title(tab_id)
        with suppress(Exception):
            catalog = self.query_one("#catalog-scroll", VerticalScroll)
            narrow_bar = self.query_one("#narrow-selector", Static)
            reader = self.query_one("#reader-scroll", VerticalScroll)
            catalog.display = not want_compact
            narrow_bar.display = want_compact
            if want_compact:
                reader.add_class("-full-width")
            else:
                reader.remove_class("-full-width")
        return changed

    def refresh_all_surfaces(self) -> None:
        """Re-render masthead, context bar, and all three inspector panes."""
        self.refresh_header_and_context()
        self.refresh_walkthrough_surface()
        self.refresh_contracts_surface()
        self.refresh_sections_surface()

    def refresh_header_and_context(self) -> None:
        """Update top-right live stopwatch, honest token/USD badge, and context strip."""
        elapsed = max(0.0, time.monotonic() - self.started_monotonic)
        status_text = Text(no_wrap=True)
        if self.phase == "skipped_violations":
            count = len(self.bundle.violations)
            if self.compact_layout:
                label = f"未通过({count})" if self.is_zh() else f"Failed({count})"
            else:
                label = f"静态未通过 ({count})" if self.is_zh() else f"Static failed ({count})"
            status_text.append(label, style=f"bold {COLOR_ROSE}")
        elif self.phase == "running":
            if self.compact_layout:
                label = f"走查 {int(elapsed)}s" if self.is_zh() else f"Run {int(elapsed)}s"
            else:
                label = (
                    f"只读走查 {int(elapsed)}s" if self.is_zh() else f"Walkthrough {int(elapsed)}s"
                )
            status_text.append(label, style=f"bold {COLOR_AMBER}")
        elif self.phase == "completed" and self.cognitive_result is not None:
            secs = self.cognitive_result.elapsed_seconds or elapsed
            if self.compact_layout:
                label = f"{secs:.1f}s"
            else:
                label = f"完成 {secs:.1f}s" if self.is_zh() else f"Ready {secs:.1f}s"
            status_text.append(label, style=f"bold {COLOR_GREEN}")
        else:
            label = "异常" if self.is_zh() else "Error"
            status_text.append(label, style=f"bold {COLOR_ROSE}")

        cost_text = Text(no_wrap=True)
        if self.cognitive_result is not None:
            res = self.cognitive_result
            short_h = short_harness_badge(res.harness)
            model_tag = f"{short_h}/{res.model}" if res.model else short_h
            if not self.compact_layout:
                cost_text.append(f"{model_tag}  ", style=f"bold {COLOR_SKY}")
                cost_text.append(
                    f"{format_token_count(res.input_tokens)} in / "
                    f"{format_token_count(res.output_tokens)} out  ",
                    style="dim",
                )
            else:
                cost_text.append(
                    f"{format_token_count(res.input_tokens)}/"
                    f"{format_token_count(res.output_tokens)} ",
                    style="dim",
                )
            cost_text.append(
                format_usd(res.cost_usd, partial=not res.is_priced),
                style=f"bold {COLOR_GREEN}",
            )
        else:
            target_harness = short_harness_badge(self.config.workflow.harness or "auto")
            target_model = self.config.workflow.entry_model
            target_label = f"{target_harness}/{target_model}" if target_model else target_harness
            if not self.compact_layout:
                cost_text.append(f"{target_label}  ", style="dim")
                cost_text.append("0 tok  $0.00", style="dim")
            else:
                cost_text.append("$0.00", style="dim")

        cost_text.append(" " if self.compact_layout else "  ")
        cost_text.append_text(
            format_action_button(
                "EN" if self.is_zh() else "中文",
                action="app.toggle_language()",
                color=COLOR_BLUE,
            )
        )
        cost_text.append(" ")
        quit_label = "q" if self.compact_layout else ("退出 q" if self.is_zh() else "Quit q")
        cost_text.append_text(
            format_action_button(
                quit_label,
                action="app.quit_inspector()",
                color=COLOR_LAVENDER,
            )
        )

        self.query_one("#masthead-status", Static).update(status_text)
        self.query_one("#masthead-cost", Static).update(cost_text)

        max_cols = max(50, (self.size.width or 144) - 6)
        wf_prefix = "工作流 " if self.is_zh() else "Workflow "
        companions_str = ""
        companion_prefix = ""
        if self.bundle.companion_workflows and not self.compact_layout:
            companions_str = ", ".join(self.bundle.companion_workflows)
            companion_prefix = "  |  监督角色 " if self.is_zh() else "  |  Companions "
        reserved_line1 = (
            display_cell_len(wf_prefix)
            + display_cell_len(self.bundle.workflow_name)
            + 2
            + display_cell_len(companion_prefix)
            + display_cell_len(companions_str)
        )
        pkg_display = shorten_path_middle(
            str(self.bundle.package_dir) if self.bundle.package_dir else self.bundle.workflow_spec,
            max(18, max_cols - reserved_line1),
        )
        line1 = Text(no_wrap=True)
        line1.append(wf_prefix, style="dim")
        line1.append(self.bundle.workflow_name, style=f"bold {COLOR_BLUE}")
        line1.append(f"  {pkg_display}", style="dim")
        if companions_str:
            line1.append(companion_prefix, style="dim")
            line1.append(companions_str, style=COLOR_SKY)

        raw_task_name = (
            self.config.workflow.task.name
            if self.config.workflow.task is not None
            else ("(默认探针任务)" if self.is_zh() else "(default probe task)")
        )
        task_label = shorten_path_middle(raw_task_name, 30 if self.compact_layout else 42)
        ref_docs_count = sum(1 for d in self.bundle.context_documents if d.category == "reference")
        if self.reference_directories:
            ref_names = ", ".join(p.name for p in self.reference_directories)
            short_refs = shorten_path_middle(ref_names, 20 if self.compact_layout else 32)
            ref_summary = (
                f"{short_refs} ({ref_docs_count} 文件)"
                if self.is_zh()
                else f"{short_refs} ({ref_docs_count} files)"
            )
        else:
            ref_summary = "无" if self.is_zh() else "none"

        line2 = Text(no_wrap=True)
        line2.append("任务 " if self.is_zh() else "Task ", style="dim")
        line2.append(task_label, style="bold")
        line2.append("  |  引用 " if self.is_zh() else "  |  Reference ", style="dim")
        line2.append(ref_summary, style=COLOR_SKY if self.reference_directories else "dim")
        if not self.compact_layout:
            hint = (
                "  |  1/2/3 切页  j/k 翻阅  L 中英  q 退出"
                if self.is_zh()
                else "  |  1/2/3 views  j/k step  L lang  q quit"
            )
            if display_cell_len(line2.plain) + display_cell_len(hint) <= max_cols:
                line2.append(hint, style="dim")

        self.query_one("#context-bar", Static).update(Group(line1, line2))

    def refresh_walkthrough_surface(self) -> None:
        """Render Tab 1: Layer-1 static contract verdict + Layer-2 cognitive walkthrough report."""
        blocks: list[RenderableType] = []

        static_title = (
            "第 1 层 零 Token 静态契约核验"
            if self.is_zh()
            else "Layer 1  Zero-Token Static Contract Check"
        )
        static_sub = (
            f"{self.bundle.templates_checked} 模板  {self.bundle.branches_checked} 分支  "
            f"{len(self.bundle.state_graphs)} 状态图  {self.bundle.mcp_tools_checked} MCP 工具  "
            f"{len(self.bundle.cross_sections)} 完整渲染截面"
            if self.is_zh()
            else f"{self.bundle.templates_checked} templates  {self.bundle.branches_checked} branches  "
            f"{len(self.bundle.state_graphs)} state graphs  {self.bundle.mcp_tools_checked} MCP tools  "
            f"{len(self.bundle.cross_sections)} full sections"
        )
        blocks.append(section_heading(static_title, static_sub))

        verdict_line = ProseText()
        if self.bundle.violations:
            verdict_line.append(
                "未通过 " if self.is_zh() else "FAILED ",
                style=f"bold {COLOR_ROSE}",
            )
            verdict_line.append(
                f"发现 {len(self.bundle.violations)} 项静态契约违规，已跳过第 2 层大模型调用以节省配额。"
                if self.is_zh()
                else f"Detected {len(self.bundle.violations)} static contract violation(s); "
                "skipped Layer-2 LLM call so zero quota was spent.",
            )
        else:
            verdict_line.append(
                "通过 " if self.is_zh() else "PASSED ",
                style=f"bold {COLOR_GREEN}",
            )
            verdict_line.append(
                "全部 Jinja2 模板继承链、多分支截面、StateGraph 活性及 FastMCP 工具参数契约均已对齐。"
                if self.is_zh()
                else "All Jinja2 inheritance chains, conditional branches, StateGraph liveness, "
                "and FastMCP tool parameter schemas match.",
            )
        verdict_line.append("  ")
        verdict_line.append_text(
            format_action_button(
                "查看状态与工具" if self.is_zh() else "Open State & Tools",
                action="app.switch_tab('contracts-tab')",
                color=COLOR_BLUE,
            )
        )
        verdict_line.append(" ")
        verdict_line.append_text(
            format_action_button(
                "翻阅完整提示词" if self.is_zh() else "Browse Full Prompts",
                action="app.switch_tab('sections-tab')",
                color=COLOR_SKY,
            )
        )
        blocks.append(
            OverviewNoteBlock(
                verdict_line,
                rail_text="  │ ",
                rail_style=None,
            )
        )

        if self.bundle.violations:
            blocks.append(Text(""))
            for index, item in enumerate(self.bundle.violations, start=1):
                row = ProseText()
                row.append(f"{index}. ", style=f"bold {COLOR_ROSE}")
                row.append(item)
                target = extract_bracket_section_hint(item)
                if target:
                    row.append("  ")
                    escaped = target.replace("'", "\\'")
                    row.append_text(
                        format_action_button(
                            "定位截面" if self.is_zh() else "Inspect section",
                            action=f"app.jump_template('{escaped}')",
                            color=COLOR_ROSE,
                        )
                    )
                blocks.append(OverviewNoteBlock(row, rail_text="  │ "))

        if self.bundle.advisories:
            blocks.append(Text(""))
            adv_title = (
                f"静态提醒 ({len(self.bundle.advisories)})"
                if self.is_zh()
                else f"Static Advisories ({len(self.bundle.advisories)})"
            )
            blocks.append(section_heading(adv_title))
            for index, adv in enumerate(self.bundle.advisories, start=1):
                row = ProseText()
                row.append(f"{index}. ", style=f"bold {COLOR_AMBER}")
                row.append(adv)
                blocks.append(OverviewNoteBlock(row, rail_text="  │ "))

        blocks.append(Text(""))
        walk_sub = ""
        if self.cognitive_result is not None:
            walk_sub = self.cognitive_result.format_usage_summary()
        walk_title = (
            "第 2 层 只读单回合认知走查与故障预演"
            if self.is_zh()
            else "Layer 2  Single-Turn Read-Only Cognitive Walkthrough & Pre-Mortem"
        )
        blocks.append(section_heading(walk_title, walk_sub))

        if self.phase == "skipped_violations":
            note = ProseText(
                "请先修复上方第 1 层静态契约违规后重新运行 forersi check。"
                if self.is_zh()
                else "Fix the Layer-1 static contract violations above and re-run forersi check.",
                style="dim",
            )
            blocks.append(OverviewNoteBlock(note, rail_text="  │ "))
        elif self.phase == "running":
            elapsed = int(max(0.0, time.monotonic() - self.started_monotonic))
            harness_hint = self.config.workflow.harness or "auto"
            model_hint = self.config.workflow.entry_model or "default"
            running_msg = ProseText()
            running_msg.append(
                f"正在物理只读沙盒中执行单回合认知走查 ({harness_hint} / {model_hint}，已耗时 {elapsed}s)。\n"
                if self.is_zh()
                else f"Executing single-turn read-only cognitive walkthrough ({harness_hint} / {model_hint}, {elapsed}s elapsed).\n",
                style=f"bold {COLOR_AMBER}",
            )
            running_msg.append(
                f"已一次性内联 {len(self.bundle.cross_sections)} 个未截断提示词截面与 "
                f"{len(self.bundle.context_documents)} 份任务/引用共享文件，禁用一切磁盘写入与 Shell 命令。"
                "等待期间可随时按 2 或 3 浏览状态图、MCP 工具表与完整提示词。"
                if self.is_zh()
                else f"Inlined {len(self.bundle.cross_sections)} untruncated prompt cross-sections and "
                f"{len(self.bundle.context_documents)} task/reference files with disk writes and shell "
                "commands physically disabled. Press 2 or 3 anytime to inspect state graphs, MCP schemas, and prompts."
            )
            blocks.append(OverviewNoteBlock(running_msg, rail_text="  │ "))
        elif self.phase == "error":
            err_msg = ProseText()
            err_msg.append(
                "认知走查未能完成：" if self.is_zh() else "Cognitive walkthrough failed: ",
                style=f"bold {COLOR_ROSE}",
            )
            err_msg.append(self.cognitive_error or "Unknown error")
            err_msg.append("  ")
            err_msg.append_text(
                format_action_button(
                    "重试 r" if self.is_zh() else "Retry r",
                    action="app.retry_walkthrough()",
                    color=COLOR_BLUE,
                )
            )
            blocks.append(OverviewNoteBlock(err_msg, rail_text="  │ "))
        elif self.cognitive_result is not None:
            light_active = self.theme == FORERSI_ANSI_LIGHT_THEME
            md = CleanMarkdown(
                self.cognitive_result.output or "(Empty cognitive check output)",
                code_theme=syntax_theme_for_light(light_active),
            )
            blocks.append(MaxWidthBlock(md, max_width=PROSE_MAX_WIDTH, indent="  "))

        self.query_one("#walkthrough-body", SelectableBody).set_renderable(Group(*blocks))

    def refresh_contracts_surface(self) -> None:
        """Render Tab 2: declarative `StateGraph` topologies + per-role FastMCP tool contracts."""
        blocks: list[RenderableType] = []

        graph_heading = (
            "状态机拓扑与监督回合契约 (StateGraph)"
            if self.is_zh()
            else "StateGraph & Supervisory Turn-Gate Topology"
        )
        blocks.append(
            section_heading(
                graph_heading,
                f"{len(self.bundle.state_graphs)} graphs"
                if not self.is_zh()
                else f"共 {len(self.bundle.state_graphs)} 张状态图",
            )
        )

        if not self.bundle.state_graphs:
            empty_graph = ProseText(
                "当前工作流未声明显式 StateGraph，直接通过角色回合驱动运行。"
                if self.is_zh()
                else "No declarative StateGraph declared on this workflow; driven directly by role turn loops.",
                style="dim",
            )
            blocks.append(OverviewNoteBlock(empty_graph, rail_text="  │ "))
        else:
            for graph in self.bundle.state_graphs:
                blocks.append(Text(""))
                title_line = ProseText()
                title_line.append(f"  {graph.graph_name}", style=f"bold {COLOR_BLUE}")
                role_label = "角色" if self.is_zh() else "role"
                title_line.append(f"   {role_label}: ", style="dim")
                title_line.append(graph.role_name, style=f"bold {COLOR_SKY}")
                if graph.is_companion:
                    badge = " (配套监督 sidecar)" if self.is_zh() else " (companion sidecar)"
                    title_line.append(badge, style=COLOR_LAVENDER)
                origins = ", ".join(graph.reset_origins) if graph.reset_origins else "entry"
                origin_label = "   重置锚点: " if self.is_zh() else "   reset_origins: "
                title_line.append(origin_label, style="dim")
                title_line.append(origins, style=COLOR_GREEN)
                blocks.append(title_line)

                for step in graph.steps:
                    step_header = ProseText()
                    origin_mark = "● " if step.is_reset_origin else "○ "
                    origin_style = f"bold {COLOR_GREEN}" if step.is_reset_origin else "dim"
                    step_header.append(origin_mark, style=origin_style)
                    step_header.append(step.state, style="bold")
                    if step.template:
                        step_header.append(f"  ({step.template})  ", style="dim")
                        escaped_state = step.state.replace("'", "\\'")
                        step_header.append_text(
                            format_action_button(
                                "查看提示词" if self.is_zh() else "View prompt",
                                action=f"app.jump_template('{escaped_state}')",
                                color=COLOR_SKY,
                            )
                        )

                    exits_line = ProseText()
                    exits_line.append(
                        "出口工具: " if self.is_zh() else "Exit tools: ",
                        style="dim",
                    )
                    exits_line.append(
                        ", ".join(step.exit_tools) if step.exit_tools else "none",
                        style=f"bold {COLOR_AMBER}",
                    )
                    exits_line.append(
                        "   合法下游: " if self.is_zh() else "   Allowed next: ",
                        style="dim",
                    )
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
        tools_heading = (
            "各角色 FastMCP 工具签名与必填契约"
            if self.is_zh()
            else "Live Role FastMCP Tool Signatures & Required Schemas"
        )
        blocks.append(
            section_heading(
                tools_heading,
                "* 表示必填参数" if self.is_zh() else "* marks required parameters",
            )
        )

        for role_name, tools_map in self.bundle.mcp_schemas.items():
            blocks.append(Text(""))
            role_header = Text()
            role_header.append(f"  {role_name}", style=f"bold {COLOR_BLUE}")
            count_tag = (
                f"  ({len(tools_map)} 个工具)" if self.is_zh() else f"  ({len(tools_map)} tools)"
            )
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
                desc_line = ProseText(desc, style="dim") if desc else ProseText("")
                item_group: RenderableType = Group(sig, desc_line) if desc else sig
                blocks.append(
                    OverviewNoteBlock(
                        item_group,
                        max_width=PROSE_MAX_WIDTH + 16,
                        rail_text="    │ ",
                    )
                )

        self.query_one("#contracts-body", SelectableBody).set_renderable(Group(*blocks))

    def refresh_sections_surface(self) -> None:
        """Render Tab 3: master catalog / narrow selector + 100% untruncated prompt/script reader."""
        if not self.entries:
            empty = Text("No rendered cross-sections available.", style="dim")
            self.query_one("#catalog-body", SelectableBody).set_renderable(empty)
            self.query_one("#reader-body", SelectableBody).set_renderable(empty)
            return

        current = self.entries[self.selected_index]

        # Narrow top selector bar (displayed when terminal width < 112 cols).
        narrow_line1 = Text(no_wrap=True)
        narrow_line1.append_text(
            format_action_button(
                "上 p" if self.is_zh() else "Prev p",
                action="app.step_entry(-1)",
                color=COLOR_BLUE,
            )
        )
        narrow_line1.append(f" {self.selected_index + 1}/{len(self.entries)} ", style="dim")
        narrow_title = shorten_path_middle(
            current.catalog_label,
            max(24, (self.size.width or 90) - 32),
        )
        narrow_line1.append(narrow_title, style=f"bold {COLOR_SKY}")
        narrow_line1.append(" ")
        narrow_line1.append_text(
            format_action_button(
                "下 n" if self.is_zh() else "Next n",
                action="app.step_entry(1)",
                color=COLOR_BLUE,
            )
        )
        narrow_line2 = Text(no_wrap=True)
        narrow_line2.append(
            f"{current.line_count} 行  {current.byte_size:,} B  (100% 未截断)"
            if self.is_zh()
            else f"{current.line_count} lines  {current.byte_size:,} B  (100% untruncated)",
            style="dim",
        )
        self.query_one("#narrow-selector", Static).update(Group(narrow_line1, narrow_line2))

        # Wide left master catalog.
        catalog_lines: list[RenderableType] = []
        prompt_count = sum(1 for item in self.entries if item.kind == "prompt")
        doc_count = len(self.entries) - prompt_count
        seen_groups: set[str] = set()

        for idx, item in enumerate(self.entries):
            group_key = "prompt" if item.kind == "prompt" else "context"
            if group_key not in seen_groups:
                if seen_groups:
                    catalog_lines.append(Text(""))
                seen_groups.add(group_key)
                heading_text = (
                    (
                        f"渲染提示词截面 ({prompt_count})"
                        if self.is_zh()
                        else f"Rendered Prompts ({prompt_count})"
                    )
                    if group_key == "prompt"
                    else (
                        f"任务书与引用脚本 ({doc_count})"
                        if self.is_zh()
                        else f"Task & Reference Files ({doc_count})"
                    )
                )
                hdr = Text()
                hdr.append("▍ ", style=f"bold {COLOR_BLUE}")
                hdr.append(heading_text, style="bold")
                catalog_lines.append(hdr)

            is_selected = idx == self.selected_index
            row = Text(no_wrap=True)
            marker = "▸ " if is_selected else "  "
            row.append(
                marker,
                style=f"bold {COLOR_BLUE}" if is_selected else "dim",
            )
            short_title = shorten_path_middle(item.catalog_label, 37)
            row.append(
                short_title,
                style=f"bold {COLOR_BLUE}" if is_selected else "",
            )
            clickable_row = apply_click_meta(row, f"app.select_entry({idx})")
            catalog_lines.append(clickable_row)

        self.query_one("#catalog-body", SelectableBody).set_renderable(Group(*catalog_lines))

        # Right / main full-content reader (100% untruncated).
        kind_badge = {
            "prompt": (
                "渲染后提示词全文 (100% 未截断)"
                if self.is_zh()
                else "Full Rendered Prompt Cross-Section (100% untruncated)"
            ),
            "task": ("任务规格全文" if self.is_zh() else "Task Specification"),
            "reference": (
                "引用会话 shared/ 脚本全文" if self.is_zh() else "Referenced Session shared/ File"
            ),
        }[current.kind]
        stats_sub = (
            f"{kind_badge}  |  {current.line_count} 行  {current.byte_size:,} B"
            if self.is_zh()
            else f"{kind_badge}  |  {current.line_count} lines  {current.byte_size:,} B"
        )
        reader_blocks: list[RenderableType] = [section_heading(current.title, stats_sub)]
        if current.path is not None:
            path_line = Text()
            path_line.append("  Path: " if not self.is_zh() else "  路径: ", style="dim")
            path_line.append(str(current.path), style=COLOR_SKY)
            reader_blocks.append(path_line)
        reader_blocks.append(Text(""))

        light_active = self.theme == FORERSI_ANSI_LIGHT_THEME
        syntax_block = Syntax(
            current.content,
            current.lexer,
            theme=syntax_theme_for_light(light_active),
            line_numbers=(current.kind != "prompt"),
            word_wrap=True,
            background_color="default",
        )
        reader_blocks.append(syntax_block)
        self.query_one("#reader-body", SelectableBody).set_renderable(Group(*reader_blocks))


# ------------------------------------------------------------------
# Pure inspector entry builders & text-width helpers
# ------------------------------------------------------------------


def build_inspector_entries(bundle: WorkflowCheckBundle) -> tuple[CheckInspectorEntry, ...]:
    """Assemble ordered Tab 3 entries across all rendered `M0..M3` prompts and context files."""
    entries: list[CheckInspectorEntry] = []
    for title, body in bundle.cross_sections.items():
        byte_size = len(body.encode("utf-8", errors="replace"))
        line_count = len(body.splitlines()) or 1
        compact_prompt = title.replace(" [menu_mode=true]", " [menu]")
        entries.append(
            CheckInspectorEntry(
                kind="prompt",
                title=title,
                catalog_label=compact_prompt,
                subtitle="Rendered prompt",
                content=body,
                lexer="markdown",
                line_count=line_count,
                byte_size=byte_size,
            )
        )

    ref_prefixes = {
        doc.title.split(" :: ", 1)[0]
        for doc in bundle.context_documents
        if doc.category == "reference" and " :: " in doc.title
    }
    multi_ref = len(ref_prefixes) > 1

    for doc in bundle.context_documents:
        lexer = lexer_for_suffix(doc.path.suffix.lower())
        kind: Literal["task", "reference"] = "task" if doc.category == "task" else "reference"
        if kind == "task":
            catalog_label = f"task/{doc.path.name}"
        elif " :: " in doc.title:
            lhs, rhs = doc.title.split(" :: ", 1)
            ref_tag = lhs.removeprefix("Ref (").removesuffix(")")
            catalog_label = f"{ref_tag}/{rhs}" if multi_ref else rhs
        else:
            catalog_label = doc.title
        entries.append(
            CheckInspectorEntry(
                kind=kind,
                title=doc.title,
                catalog_label=catalog_label,
                subtitle=str(doc.path),
                content=doc.content,
                lexer=lexer,
                line_count=doc.line_count or 1,
                byte_size=doc.byte_size,
                path=doc.path,
            )
        )
    return tuple(entries)


def short_harness_badge(harness: str) -> str:
    """Normalize verbose runtime identifiers (`antigravity`) to compact CLI badges (`agy`)."""
    cleaned = harness.strip().lower()
    if cleaned == "antigravity":
        return "agy"
    if cleaned == "claude_code":
        return "claude"
    return harness.strip()


def lexer_for_suffix(suffix: str) -> str:
    """Map file extension to a Rich/Pygments lexer name."""
    return {
        ".c": "c",
        ".cc": "cpp",
        ".cpp": "cpp",
        ".cu": "cpp",
        ".h": "c",
        ".hpp": "cpp",
        ".j2": "jinja2",
        ".json": "json",
        ".md": "markdown",
        ".py": "python",
        ".rs": "rust",
        ".sh": "bash",
        ".sql": "sql",
        ".toml": "toml",
        ".yaml": "yaml",
        ".yml": "yaml",
    }.get(suffix, "text")


def apply_click_meta(text: Text, action: str) -> Text:
    """Attach `@click` metadata across the full span of `text`."""
    from rich.style import Style

    clickable = text.copy()
    clickable.stylize(Style(meta={"@click": action}), 0, len(clickable))
    return clickable


def shorten_path_middle(path_text: str, max_cells: int) -> str:
    """Shorten a long filesystem path from the middle while keeping root and leaf directory."""
    if display_cell_len(path_text) <= max_cells or max_cells < 16:
        return path_text
    tail_budget = max(10, (max_cells * 2) // 3)
    head_budget = max(4, max_cells - tail_budget - 1)
    return f"{path_text[:head_budget]}…{path_text[-tail_budget:]}"


def extract_bracket_section_hint(violation_text: str) -> str:
    """Extract a cross-section or template name from `[workflow::target]` violation prefixes."""
    if not violation_text.startswith("[") or "]" not in violation_text:
        return ""
    header = violation_text[1 : violation_text.index("]")]
    if "::" not in header:
        return ""
    rhs = header.split("::", 1)[1].strip()
    if rhs == "hygiene":
        return ""
    if rhs.startswith("AST(") and rhs.endswith(")"):
        return rhs[4:-1]
    return rhs
