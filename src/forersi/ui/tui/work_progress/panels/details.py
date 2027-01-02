# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Lower detail pane controller, off-thread file caches, and shared/knowledge views."""

from __future__ import annotations

import asyncio
import re
import subprocess
import time
from collections import OrderedDict, defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal, cast

from rich.console import Group, RenderableType
from rich.markdown import Markdown
from rich.style import Style
from rich.syntax import Syntax
from rich.text import Text
from textual import events, on
from textual.app import ComposeResult
from textual.containers import Vertical, VerticalScroll
from textual.reactive import reactive
from textual.widgets import TabbedContent, TabPane, Tabs

from forersi.ui.tui.work_progress.graphs.dag_layout import ProvisionalNode
from forersi.ui.tui.work_progress.graphs.sidecar_graphs import (
    CheckerVerdictNode,
    KnowledgeCardNode,
    WatchdogAuditNode,
    extract_watchdog_review_number,
)
from forersi.ui.tui.work_progress.i18n import (
    COLOR_AMBER,
    COLOR_BLUE,
    COLOR_ROSE,
    localize_knowledge_category,
    localize_workgroup_name,
)
from forersi.ui.tui.work_progress.panels.cost_tab import render_cost_view
from forersi.ui.tui.work_progress.panels.detail_widgets import (
    PROSE_MAX_WIDTH,
    TABLE_MAX_WIDTH,
    CleanMarkdown,
    DisclosureBody,
    MaxWidthBlock,
    OverviewNoteBlock,
    ProseText,
    SelectableBody,
    clean_inline_latex,
    format_inline_code_title,
    format_inline_disclosure_button,
    normalize_prose_markdown,
    read_companion_preview,
    read_document,
    section_heading,
    split_markdown_h2_sections,
    strip_markdown_inline,
    summarize_lead_text,
    syntax_theme_for_light,
)
from forersi.ui.tui.work_progress.panels.node_tabs import (
    clean_inline_record_markdown,
    render_experiments_view,
    render_proposal_view,
    render_provisional_proposal_view,
)
from forersi.ui.tui.work_progress.panels.overview_tab import (
    OVERVIEW_NOTE_CELLS,
    render_overview_view,
)
from forersi.ui.tui.work_progress.session.node_timing import provisional_timing_signature
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS
from forersi.workflow_runtimes.exploration_pool import ExplorationItem
from forersi.workflow_runtimes.knowledge.shared_docs import MESSAGE_HEADER_RE
from forersi.workflow_runtimes.knowledge.store import HTML_COMMENT_RE

if TYPE_CHECKING:
    from forersi.ui.tui.work_progress.app import WorkProgressApp
    from forersi.workflow_runtimes.knowledge.shared_docs import SharedDocEntry
    from forersi.workflow_runtimes.knowledge.store import CompanionAsset, KnowledgeEntry

type DetailTabId = Literal[
    "overview-tab",
    "cost-tab",
    "shared-tab",
    "knowledge-tab",
    "proposal-tab",
    "experiment",
    "watchdog-tab",
]
type NodeTabId = Literal["proposal-tab", "experiment", "watchdog-tab"]

__all__ = ["SESSION_TABS", "TAB_PANES", "DetailTabId", "NodeTabId", "ProgressDetails"]

_LIVE_PROGRESS_STATUSES = frozenset({"exploring", "queued_for_experiment", "pending_confirmation"})
_WORKSPACE_PROGRESS_TTL_SECONDS = 5.0
_MAX_FILE_CACHE = 128
_MAX_WORKSPACE_PROGRESS_CACHE = 128


@dataclass(frozen=True, slots=True)
class LiveWorkspaceProgress:
    """Zero-token read-only snapshot of live edits inside an in-progress node workspace."""

    tracked_files: int
    insertions: int
    deletions: int
    untracked_files: int
    preview_lines: tuple[str, ...]


def _probe_live_workspace_progress(ws_path: Path) -> LiveWorkspaceProgress | None:
    """Inspect git working-tree edits off-thread with a strict timeout and zero mutations."""
    if not ws_path.is_dir() or not (ws_path / ".git").exists():
        return None
    try:
        st = subprocess.run(
            ["git", "-C", str(ws_path), "status", "--porcelain=v1", "--untracked-files=normal"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            creationflags=BACKGROUND_PROCESS_FLAGS,
            timeout=1.5,
            check=False,
        )
        if st.returncode != 0:
            return None
        diff = subprocess.run(
            ["git", "-C", str(ws_path), "diff", "--numstat", "HEAD"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            creationflags=BACKGROUND_PROCESS_FLAGS,
            timeout=1.5,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None

    numstat: dict[str, tuple[int, int]] = {}
    total_ins = 0
    total_del = 0
    if diff.returncode == 0:
        for raw in diff.stdout.splitlines():
            parts = raw.split("\t", 2)
            if len(parts) != 3:
                continue
            ins = int(parts[0]) if parts[0].isdigit() else 0
            dels = int(parts[1]) if parts[1].isdigit() else 0
            total_ins += ins
            total_del += dels
            numstat[parts[2].strip()] = (ins, dels)

    tracked: list[tuple[str, str]] = []
    untracked: list[str] = []
    for line in st.stdout.splitlines():
        if len(line) < 4:
            continue
        code = line[:2]
        rel = line[3:].strip()
        if not rel:
            continue
        if code == "??":
            untracked.append(rel)
        else:
            tracked.append((code.strip() or "M", rel))

    preview: list[str] = []
    for code, rel in tracked[:6]:
        if rel in numstat:
            ins, dels = numstat[rel]
            preview.append(f"{code} {rel} (+{ins} / -{dels})")
        else:
            preview.append(f"{code} {rel}")
    rem_slots = max(0, 6 - len(preview))
    for rel in untracked[:rem_slots]:
        preview.append(f"+ {rel}")
    return LiveWorkspaceProgress(
        tracked_files=len(tracked),
        insertions=total_ins,
        deletions=total_del,
        untracked_files=len(untracked),
        preview_lines=tuple(preview),
    )


SESSION_TABS: tuple[DetailTabId, ...] = (
    "overview-tab",
    "cost-tab",
    "shared-tab",
    "knowledge-tab",
)
_TAB_META: tuple[tuple[DetailTabId, str, str, str], ...] = (
    ("overview-tab", "overview-pane", "overview-body", "Overview"),
    ("cost-tab", "cost-pane", "cost-body", "Cost & usage"),
    ("shared-tab", "shared-pane", "shared-body", "Message space"),
    ("knowledge-tab", "knowledge-pane", "knowledge-body", "Knowledge"),
    ("proposal-tab", "proposal-pane", "proposal-body", "Proposal"),
    ("experiment", "experiment-pane", "experiment-body", "Experiments"),
    ("watchdog-tab", "watchdog-pane", "watchdog-body", "Watchdog report"),
)
TAB_PANES: dict[DetailTabId, tuple[str, str]] = {t: (p, b) for t, p, b, _ in _TAB_META}


def _file_kind_and_lexer(suffix: str) -> tuple[str, str]:
    s = suffix.lower()
    if s in (".md", ".markdown"):
        return ("Doc", "markdown")
    if s == ".py":
        return ("Python", "python")
    if s in (".cu", ".cuh"):
        return ("CUDA", "cpp")
    if s in (".cc", ".cpp", ".cxx", ".hpp"):
        return ("C++", "cpp")
    if s in (".c", ".h"):
        return ("C" if s == ".c" else "C/C++", "c")
    if s in (".sh", ".bash", ".zsh"):
        return ("Shell", "bash")
    if s in (".json", ".toml", ".yaml", ".yml"):
        return ("Config", "yaml" if s == ".yml" else s[1:])
    if s in (".j2", ".jinja", ".jinja2"):
        return ("", "jinja")
    if s in (".patch", ".diff"):
        return ("", "diff")
    return (
        {"rs": "Rust", "sql": "SQL", "lua": "Lua", "csv": "Data"}.get(s[1:], ""),
        {"rs": "rust", "sql": "sql"}.get(s[1:], "text"),
    )


class ProgressDetails(Vertical):
    """Declarative `TabbedContent` detail panel with off-thread file and workspace I/O caches."""

    active_tab: reactive[DetailTabId] = reactive("overview-tab", init=False)

    def __init__(self) -> None:
        super().__init__(id="details")
        self.node_tab: NodeTabId = "proposal-tab"
        self.pinned_session_tab = True
        self.section_states: dict[str, bool] = {}
        self.expanded_knowledge_keys: set[str] = set()
        self.expanded_knowledge_asset_keys: set[str] = set()
        self.expanded_shared_keys: set[str] = set()
        self.toggled_shared_keys: set[str] = set()
        self.file_cache: OrderedDict[Path, tuple[int, int, str, RenderableType | None]] = (
            OrderedDict()
        )
        self.file_errors: OrderedDict[Path, str] = OrderedDict()
        self.mailbox_channel_cache: OrderedDict[
            str, tuple[tuple[Path, str, int, str], RenderableType]
        ] = OrderedDict()
        self.workspace_progress_cache: OrderedDict[
            Path, tuple[float, LiveWorkspaceProgress | None]
        ] = OrderedDict()
        self.last_resize_width, self.read_error = -1, ""
        self._render_epoch = 0
        self._last_rendered_sig: dict[DetailTabId, object] = {}

    def mark_dirty(self) -> None:
        """Invalidate cached tab render signatures so the next `show_selection` repaints."""
        self._render_epoch += 1
        self._last_rendered_sig.clear()

    @property
    def tab(self) -> DetailTabId:
        return self.active_tab

    @tab.setter
    def tab(self, value: DetailTabId) -> None:
        self.active_tab = value

    @property
    def app(self) -> WorkProgressApp:
        return cast("WorkProgressApp", super().app)

    def compose(self) -> ComposeResult:
        with TabbedContent(initial="overview-tab", id="detail-tabs-content"):
            for tid, pane_id, body_id, lbl in _TAB_META:
                with TabPane(self.app.tr(lbl), id=tid):
                    pane = DetailScroll(id=pane_id, classes="detail-pane")
                    pane.can_focus = False
                    with pane:
                        yield SelectableBody(id=body_id)

    def on_mount(self) -> None:
        tc = self.query_one("#detail-tabs-content", TabbedContent)
        tc.query_one(Tabs).can_focus = False

    def reset_node_state(self) -> None:
        for k in [k for k in self.section_states if k.startswith("node:")]:
            self.section_states.pop(k, None)
        self.read_error = ""
        self._render_epoch += 1

    def is_section_expanded(self, section_key: str, *, default: bool = True) -> bool:
        return self.section_states.get(section_key, default)

    def set_section_expanded(self, section_key: str, expanded: bool) -> None:
        if self.section_states.get(section_key) is not expanded:
            self.section_states[section_key] = expanded
            self._render_epoch += 1

    def toggle_section(self, section_key: str, *, default: bool = True) -> None:
        self.section_states[section_key] = not self.section_states.get(section_key, default)
        self._render_epoch += 1

    def discard_entry_companion_keys(self, entry_key: str) -> None:
        pfx = f"{entry_key}::asset::"
        self.expanded_knowledge_asset_keys = {
            k for k in self.expanded_knowledge_asset_keys if not k.startswith(pfx)
        }
        self._render_epoch += 1

    def scroll_active_home(self) -> None:
        pane_id = TAB_PANES.get(self.tab, ("overview-pane", "overview-body"))[0]
        self.query_one(f"#{pane_id}", VerticalScroll).scroll_home(animate=False)

    def on_mouse_scroll_up(self, event: events.MouseScrollUp) -> None:
        event.stop()

    def on_mouse_scroll_down(self, event: events.MouseScrollDown) -> None:
        event.stop()

    def on_mouse_scroll_left(self, event: events.MouseScrollLeft) -> None:
        event.stop()

    def on_mouse_scroll_right(self, event: events.MouseScrollRight) -> None:
        event.stop()

    def sync_tabs_for_selection(self, *, node_clicked: bool = False) -> None:
        app, sel = self.app, self.app.selected
        is_wd, is_prov = app.selected_watchdog_report is not None, isinstance(sel, ProvisionalNode)
        has_item = app.selected_exploration_item is not None
        has_prop = has_item or is_prov
        is_kb = isinstance(sel, KnowledgeCardNode)
        has_sh, has_kb = bool(app.shared_entries), bool(app.knowledge_entries)
        valid_sess = (
            self.tab in ("overview-tab", "cost-tab")
            or (self.tab == "shared-tab" and has_sh)
            or (self.tab == "knowledge-tab" and has_kb)
        )
        if node_clicked:
            if is_kb and has_kb:
                self.pinned_session_tab, self.tab = True, "knowledge-tab"
            elif is_wd and not has_item:
                self.pinned_session_tab, self.tab = False, "watchdog-tab"
            elif has_item and is_wd:
                self.pinned_session_tab = False
                if self.tab not in ("proposal-tab", "experiment", "watchdog-tab"):
                    self.tab = "watchdog-tab"
            elif is_prov:
                self.pinned_session_tab, self.tab = False, "proposal-tab"
            elif has_item:
                self.pinned_session_tab, self.tab = False, self.node_tab
            else:
                self.pinned_session_tab, self.tab = True, "overview-tab"
        elif self.pinned_session_tab and valid_sess and self.tab != "overview-tab":
            pass
        elif (not is_wd and not has_prop) or (
            self.pinned_session_tab and (bool(app.task_goal) or app.has_task_report or not has_prop)
        ):
            if not valid_sess:
                self.tab = "overview-tab"
        elif has_item and is_wd:
            if self.tab not in ("proposal-tab", "experiment", "watchdog-tab"):
                self.tab = "watchdog-tab"
        elif is_wd:
            self.tab = "watchdog-tab"
        else:
            self.tab = "proposal-tab" if is_prov else self.node_tab

        tab_visibility = (
            ("overview-tab", True),
            ("cost-tab", True),
            ("shared-tab", has_sh),
            ("knowledge-tab", has_kb),
            ("proposal-tab", has_prop),
            ("experiment", has_item),
            ("watchdog-tab", is_wd),
        )
        tc = self.query_one("#detail-tabs-content", TabbedContent)
        inner_tabs = tc.query_one(Tabs)
        with tc.prevent(TabbedContent.TabActivated), inner_tabs.prevent(Tabs.TabActivated):
            # Show visible tabs and activate `self.tab` BEFORE hiding inactive tabs so
            # `Tabs.hide()` never auto-switches away from a still-active tab on the next tick.
            for tid, vis in tab_visibility:
                if vis or tid == self.tab:
                    tc.show_tab(tid)
            if tc.active != self.tab:
                tc.active = self.tab
            for tid, vis in tab_visibility:
                if not vis and tid != self.tab:
                    tc.hide_tab(tid)

    def on_resize(self, event: events.Resize) -> None:
        if event.size.width > 0 and event.size.width != self.last_resize_width:
            self.last_resize_width = event.size.width
            if self.is_mounted and self.tab in (
                "overview-tab",
                "cost-tab",
                "proposal-tab",
                "experiment",
            ):
                self.show_selection()

    def available_content_width(self) -> int:
        return max(32, (self.size.width or self.app.size.width or TABLE_MAX_WIDTH) - 5)

    def _selected_identity(self) -> object:
        sel = self.app.selected
        if isinstance(sel, ExplorationItem):
            return (
                "item",
                sel.exploration_id,
                sel.status,
                sel.branch_stop_reason,
                sel.cleanup_pending,
            )
        if isinstance(sel, ProvisionalNode):
            return ("prov", sel.workgroup, sel.agent, sel.step, sel.state)
        if isinstance(sel, CheckerVerdictNode):
            return ("chk", sel.node_key, sel.verdict, sel.report_path)
        if isinstance(sel, KnowledgeCardNode):
            return ("kb", sel.node_key)
        if isinstance(sel, WatchdogAuditNode):
            return ("wd", sel.review_number, sel.report_path)
        if isinstance(sel, Path):
            return ("path", sel)
        return None

    def _active_tab_render_signature(self) -> tuple[object, ...]:
        app = self.app
        tab = self.tab
        base: tuple[object, ...] = (
            tab,
            self.available_content_width(),
            app.language,
            app.current_theme.dark,
            app.show_live_progress,
            app.last_data_signature,
            self._render_epoch,
        )
        if tab == "overview-tab":
            cv = getattr(app, "charts_view", None)
            return (
                *base,
                cv.chart_kind if cv is not None else "milestones",
                cv.y_mode if cv is not None else "raw",
                app.active_nodes_timing_signature(include_minutes=True),
                app.pause_alerts.active_bar_target,
                app.pause_diagnostic,
                app.root_inner_sessions if app.is_root_view else (),
            )
        if tab == "cost-tab":
            eff = getattr(getattr(app, "read_model", None), "effective_budget", None)
            eff_elapsed = (
                float(eff.effective_elapsed_seconds)
                if (eff is not None and getattr(eff, "is_coupled", False))
                else float(app.usage_summary.active_seconds or 0.0)
            )
            rt_bucket = round(eff_elapsed) // 60 if eff_elapsed >= 3600.0 else round(eff_elapsed)
            return (
                *base,
                rt_bucket,
                app.active_nodes_timing_signature(include_minutes=True),
                app.pause_diagnostic,
            )
        if tab == "shared-tab":
            return (
                *base,
                frozenset(self.expanded_shared_keys),
                frozenset(self.toggled_shared_keys),
            )
        if tab == "knowledge-tab":
            return (
                *base,
                self._selected_identity(),
                frozenset(self.expanded_knowledge_keys),
                frozenset(self.expanded_knowledge_asset_keys),
            )
        if tab == "watchdog-tab":
            rep = app.selected_watchdog_report
            cached = self.file_cache.get(rep) if rep is not None else None
            return (
                *base,
                self._selected_identity(),
                rep,
                cached[:2] if cached is not None else None,
                self.read_error,
            )
        sel = app.selected
        if isinstance(sel, ProvisionalNode):
            el_s, has_e = app.resolve_provisional_timing(sel)
            return (
                *base,
                self._selected_identity(),
                provisional_timing_signature(el_s, has_elapsed=has_e),
            )
        it = app.selected_exploration_item
        timing_sig = (
            app.resolve_item_phase_timings(it).display_signature() if it is not None else None
        )
        rec = app.resolve_item_record_path(it) if it is not None else None
        rec_sig = (
            self.file_cache[rec[0]][:2] if (rec is not None and rec[0] in self.file_cache) else None
        )
        ws_prog = self.cached_workspace_progress(it) if it is not None else None
        return (*base, self._selected_identity(), timing_sig, rec_sig, ws_prog)

    def show_selection(self, *, force: bool = False) -> None:
        """Synchronize `TabbedContent` visibility and render the active tab body when dirty."""
        if not self.app.details_visible:
            return
        self.sync_tabs_for_selection()
        sig = self._active_tab_render_signature()
        if not force and self._last_rendered_sig.get(self.tab) == sig:
            return
        _, body_id = TAB_PANES[self.tab]
        body_widget = self.query_one(f"#{body_id}", SelectableBody)
        if self.tab == "overview-tab":
            body_widget.set_renderable(render_overview_view(self))
        elif self.tab == "cost-tab":
            body_widget.set_renderable(render_cost_view(self, self.app.usage_summary))
        elif self.tab == "shared-tab":
            body_widget.set_renderable(self.render_shared_view())
        elif self.tab == "knowledge-tab":
            body_widget.set_renderable(self.render_knowledge_view())
        else:
            body_widget.set_renderable(self._render_node_tab_content())
        self._last_rendered_sig[self.tab] = sig

    def _render_node_tab_content(self) -> RenderableType:
        app, sel = self.app, self.app.selected
        if (rep := app.selected_watchdog_report) is not None and (
            self.tab == "watchdog-tab" or app.selected_exploration_item is None
        ):
            fb = app.report_paths.index(rep) + 1 if rep in app.report_paths else 1
            if isinstance(sel, WatchdogAuditNode) or (
                isinstance(sel, CheckerVerdictNode) and sel.review_number is not None
            ):
                num = sel.review_number
            else:
                num = extract_watchdog_review_number(rep, fallback=fb)
            tkey = "Review report" if app.is_checker_report_view else "Watchdog report"
            cached, stamp = self.file_cache.get(rep), app.report_timestamps.get(rep, "")
            if self.read_error:
                body: RenderableType = Text(f"{app.tr('Cannot read file')}: {self.read_error}")
            elif cached is not None and cached[3] is not None:
                body = self.render_watchdog_markdown_sections(
                    number=num if num is not None else 0,
                    raw_text=cached[2],
                    fallback_markdown=cached[3],
                )
            else:
                body = Text(f"  {app.tr('Loading report…')}", style="dim")
            return Group(section_heading(f"{app.tr(tkey)} #{num}", stamp), Text(""), body)

        if isinstance(sel, ProvisionalNode):
            el_s, has_e = app.resolve_provisional_timing(sel)
            return render_provisional_proposal_view(
                self, sel, elapsed_seconds=el_s, has_elapsed=has_e
            )

        if (item := app.selected_exploration_item) is None:
            return Text("")

        if self.tab == "experiment":
            return render_experiments_view(self, item)
        return render_proposal_view(self, item)

    @on(TabbedContent.TabActivated, "#detail-tabs-content")
    async def on_tabbed_content_tab_activated(self, event: TabbedContent.TabActivated) -> None:
        pane_id = event.pane.id if event.pane is not None else None
        if pane_id is None or pane_id not in TAB_PANES:
            return
        tab_id = cast("DetailTabId", pane_id)
        self.tab = tab_id
        self.pinned_session_tab = self.tab in SESSION_TABS
        if tab_id in ("proposal-tab", "experiment"):
            self.node_tab = cast("NodeTabId", tab_id)
        self.read_error = ""
        self.show_selection()
        await self.refresh_file()

    def render_knowledge_view(self) -> RenderableType:
        entries: list[KnowledgeEntry] = self.app.knowledge_entries
        if not entries:
            return Text(self.app.tr("No knowledge entries yet"), style="dim")
        sess, mnt = (
            [e for e in entries if e.source == "session"],
            [e for e in entries if e.source != "session"],
        )
        active = [
            (k, lbl, es)
            for k, lbl, es in (
                ("kb:session", "Session knowledge", sess),
                ("kb:mounted", "Mounted knowledge", mnt),
            )
            if es
        ]
        if len(active) == 1:
            active = [("kb:all", "Knowledge", active[0][2])]
        parts: list[RenderableType] = []
        for sk, lk, es in active:
            if parts:
                parts.append(Text(""))
            sh, se = self.collapsible_section_heading(
                self.app.tr(lk), section_key=sk, subtitle=str(len(es))
            )
            parts.append(sh)
            if not se:
                continue
            by_cat: dict[str, list[KnowledgeEntry]] = defaultdict(list)
            for e in es:
                by_cat[localize_knowledge_category(e.category_title, self.app.language)].append(e)
            if len(by_cat) >= 2 and len(es) >= 4:
                for ci, (ct, ces) in enumerate(by_cat.items()):
                    if ci:
                        parts.append(Text(""))
                    ch, ce = self.collapsible_section_heading(
                        ct, section_key=f"{sk}:cat:{ct}", subtitle=str(len(ces)), indent="  "
                    )
                    parts.append(ch)
                    if ce:
                        self._append_kb_rows(parts, ces, "    ", False)
            else:
                self._append_kb_rows(parts, es, "  ", True)
        return Group(*parts)

    def _append_kb_rows(
        self,
        parts: list[RenderableType],
        entries: list[KnowledgeEntry],
        indent: str,
        show_cat: bool,
    ) -> None:
        tr = self.app.tr
        for idx, e in enumerate(entries):
            if idx:
                parts.append(Text(""))
            ek, exp, assets = (
                e.unique_key,
                e.unique_key in self.expanded_knowledge_keys,
                e.companion_assets,
            )
            loc_n = sum(1 for a in assets if a.origin == "local")
            ftag = ""
            if assets:
                if e.package_origin not in ("local", "user", "session") and loc_n:
                    ftag = tr("{count} files ({local_count} local)").format(
                        count=len(assets), local_count=loc_n
                    )
                else:
                    ftag = (
                        tr("1 file")
                        if len(assets) == 1
                        else tr("{count} files").format(count=len(assets))
                    )
            if e.source == "session":
                ptag = tr("Session entry")
            elif e.package_origin in ("local", "user"):
                ptag = f"{e.package_name} ({tr('local')})" if e.package_name else tr("local")
            else:
                ptag = e.package_name
            ctag = (
                localize_knowledge_category(e.category_title, self.app.language) if show_cat else ""
            )
            badge = "  ".join(b for b in (ptag, ctag, ftag) if b)
            parts.append(
                self.collapsible_header(
                    e.title,
                    expanded=exp,
                    action=f"app.toggle_knowledge_entry({ek!r})",
                    badge=badge,
                    indent=indent,
                )
            )
            if exp:
                parts.append(self._kb_disclosure(e, ek))
            elif e.summary:
                lead = summarize_lead_text(strip_markdown_inline(e.summary), OVERVIEW_NOTE_CELLS)[0]
                parts.append(
                    MaxWidthBlock(
                        ProseText(lead, style="dim"),
                        max_width=PROSE_MAX_WIDTH,
                        indent=f"{indent}  ",
                    )
                )

    def _kb_disclosure(self, e: KnowledgeEntry, ek: str) -> DisclosureBody:
        tr = self.app.tr
        eb: list[RenderableType] = [
            MaxWidthBlock(
                self.render_disclosed_document(e.path, fallback=e.summary, title=e.title),
                max_width=PROSE_MAX_WIDTH,
            )
        ]
        if e.companion_assets:
            eb.extend(
                (
                    Text(""),
                    Text(
                        tr("Companion files ({count})").format(count=len(e.companion_assets)),
                        style="bold",
                    ),
                )
            )
            for a in e.companion_assets:
                ak = _asset_key(ek, a.relative_path)
                aexp = ak in self.expanded_knowledge_asset_keys
                ol, sl = _asset_badge(tr, a)
                ck = {"@click": f"app.toggle_knowledge_asset({ak!r})"}
                hd = ProseText(justify="left")
                hd.append(
                    f"{'▾' if aexp else '▸'}\u00a0{a.relative_path}",
                    style=Style(color=COLOR_BLUE, bold=aexp, meta=ck),
                )
                hd.append(
                    f"  {ol}",
                    style=Style(color=COLOR_AMBER, bold=True, meta=ck)
                    if a.origin == "local"
                    else Style(dim=True, meta=ck),
                )
                hd.append(f"  {sl}", style=Style(dim=True, meta=ck))
                eb.append(hd)
                if aexp:
                    ca = self.file_cache.get(a.path)
                    aerr = self.file_errors.get(a.path, "")
                    prev: RenderableType = (
                        Text(f"{tr('Cannot read file')}: {aerr}", style=COLOR_ROSE)
                        if aerr
                        else (
                            Text(tr("Loading file…"), style="dim")
                            if ca is None
                            else (
                                Text(f"({tr('Empty file')})", style="dim")
                                if ca[3] is None
                                else ca[3]
                            )
                        )
                    )
                    cbtn = format_inline_disclosure_button(
                        expanded=True,
                        expand_label=tr("Expand"),
                        collapse_label=tr("Collapse file"),
                        action=f"app.collapse_knowledge_asset({ak!r})",
                    )
                    mw = (
                        PROSE_MAX_WIDTH
                        if a.path.suffix.lower() in (".md", ".markdown")
                        else TABLE_MAX_WIDTH
                    )
                    eb.append(
                        OverviewNoteBlock(
                            Group(prev, Text(""), cbtn), max_width=mw, rail_text="  │ "
                        )
                    )
        eb.extend(
            (
                Text(""),
                format_inline_disclosure_button(
                    expanded=True,
                    expand_label=tr("Expand"),
                    collapse_label=tr("Collapse entry"),
                    action=f"app.collapse_knowledge_entry({ek!r})",
                ),
            )
        )
        return DisclosureBody(Group(*eb))

    def scroll_anchor_if_above(
        self, pane_id: str, body_id: str, header_action: str, *, before_scroll_y: float
    ) -> None:
        pane = self.query_one(f"#{pane_id}", VerticalScroll)
        t_line = self.query_one(f"#{body_id}", SelectableBody).find_action_line(header_action)
        if t_line is not None and before_scroll_y > t_line:
            dy = max(0, t_line - 1)
            pane.scroll_to(y=dy, animate=False)
            self.app.call_after_refresh(lambda: pane.scroll_to(y=dy, animate=False))

    def is_shared_entry_expanded(self, entry: SharedDocEntry) -> bool:
        if entry.key in self.toggled_shared_keys:
            return entry.key in self.expanded_shared_keys
        return entry.key in self.expanded_shared_keys or (
            entry.key in ("mailbox:global", "runtime/messages/global.md")
            and entry.message_count > 0
        )

    def render_shared_view(self) -> RenderableType:
        entries, tr = self.app.shared_entries, self.app.tr
        if not entries:
            return Text(tr("No messages in message space yet"), style="dim")
        by_grp: dict[str, list[SharedDocEntry]] = defaultdict(list)
        for e in entries:
            by_grp[e.group].append(e)

        def _rank(g: str) -> tuple[int, str]:
            if g == "messages (global)":
                return (0, "")
            if g.startswith("workgroup:"):
                return (1, g)
            if g == "messages (direct)":
                return (2, "")
            return (3, g)

        parts: list[RenderableType] = []
        for grp in sorted(by_grp, key=_rank):
            ges = by_grp[grp]
            if not ges:
                continue
            if parts:
                parts.append(Text(""))
            if grp == "messages (global)":
                hd_t = tr("Global messages")
            elif grp.startswith("workgroup:"):
                hd_t = tr("Workgroup {name}").format(
                    name=localize_workgroup_name(grp.removeprefix("workgroup:"), self.app.language)
                )
            elif grp == "messages (direct)":
                hd_t = tr("Direct messages")
            else:
                hd_t = grp or tr("Global messages")
            gh, ge = self.collapsible_section_heading(
                hd_t, section_key=f"shared:group:{grp or 'global'}", subtitle=str(len(ges))
            )
            parts.append(gh)
            if not ge:
                continue
            for idx, e in enumerate(ges):
                if idx:
                    parts.append(Text(""))
                exp = self.is_shared_entry_expanded(e)
                parts.append(
                    self.collapsible_header(
                        _shared_title(self, e),
                        expanded=exp,
                        action=f"app.toggle_shared_entry({e.key!r})",
                        badge=_shared_badge(self, e),
                        indent="  ",
                    )
                )
                if exp:
                    fb = tr("Loading file…")
                    if e.key.startswith("mailbox:"):
                        cached_mb = self.mailbox_channel_cache.get(e.key)
                        mb_valid = cached_mb is not None and cached_mb[0][:2] == (
                            self.app.session_directory,
                            self.app.language,
                        )
                        body = cached_mb[1] if mb_valid else Text(fb, style="dim")
                    else:
                        body = self.render_disclosed_message_channel(e.path, fallback=fb)
                    parts.append(DisclosureBody(body, max_width=PROSE_MAX_WIDTH))
                elif e.summary:
                    lead = summarize_lead_text(
                        strip_markdown_inline(e.summary), OVERVIEW_NOTE_CELLS
                    )[0]
                    parts.append(
                        MaxWidthBlock(
                            ProseText(lead, style="dim"), max_width=PROSE_MAX_WIDTH, indent="    "
                        )
                    )
        return Group(*parts)

    def render_disclosed_message_channel(self, path: Path, *, fallback: str) -> RenderableType:
        if err := self.file_errors.get(path):
            return Text(f"{self.app.tr('Cannot read file')}: {err}", style=COLOR_ROSE)
        c = self.file_cache.get(path)
        raw = c[2] if (c is not None and c[3] is not None) else ""
        if not raw.strip():
            return Text(fallback, style="dim")
        src = raw.lstrip("\ufeff").strip()
        lines = src.splitlines()
        if lines and lines[0].lstrip().startswith("# "):
            src = "\n".join(lines[1:]).strip()
        matches = list(MESSAGE_HEADER_RE.finditer(src))
        if not matches:
            return self.cached_markdown(src) if src else Text(fallback, style="dim")
        lead_notice = src[: matches[0].start()].strip()
        msgs = []
        for i, m in enumerate(matches):
            body = src[
                m.end() : (matches[i + 1].start() if i + 1 < len(matches) else len(src))
            ].strip()
            hd = f"#### {_msg_endpoint(m.group(3), self.app.language, self.app.tr)} → {_msg_endpoint(m.group(4), self.app.language, self.app.tr)}   {m.group(2).strip()}"
            msgs.append(f"{hd}\n\n{body}" if body else hd)
        ordered = list(reversed(msgs))
        if lead_notice.startswith("*… ("):
            ordered.append(lead_notice)
        comb = "\n\n---\n\n".join(ordered).strip()
        return self.cached_markdown(comb) if comb else Text(fallback, style="dim")

    def render_disclosed_document(
        self, path: Path, *, fallback: str, title: str | None
    ) -> RenderableType:
        if err := self.file_errors.get(path):
            return Text(f"{self.app.tr('Cannot read file')}: {err}", style=COLOR_ROSE)
        c = self.file_cache.get(path)
        if c is None:
            return Text(fallback, style="dim")
        if c[3] is None:
            return (
                Text(fallback, style="dim")
                if (fallback and fallback != self.app.tr("Loading file…"))
                else Text(f"({self.app.tr('Empty file')})", style="dim")
            )
        if title is None:
            return c[3]
        src = c[2].lstrip("\ufeff").lstrip()
        while cm := HTML_COMMENT_RE.match(src):
            src = src[cm.end() :].lstrip()
        head, _, body = src.partition("\n")
        if (pm := re.match(r"#{1,6}[ \t]+", head)) and HTML_COMMENT_RE.sub(
            "", head[pm.end() :]
        ).strip() == title:
            return (
                self.cached_markdown(body.strip()) if body.strip() else Text(fallback, style="dim")
            )
        return c[3]

    def render_watchdog_markdown_sections(
        self, *, number: int, raw_text: str, fallback_markdown: RenderableType
    ) -> RenderableType:
        pre, secs = split_markdown_h2_sections(raw_text)
        if len(secs) < 2:
            return MaxWidthBlock(fallback_markdown, max_width=PROSE_MAX_WIDTH, indent="  ")
        blocks: list[RenderableType] = []
        if pre:
            ls = pre.splitlines()
            if ls and re.match(r"^#[ \t]+", ls[0].strip()):
                pre = "\n".join(ls[1:]).strip()
            if pre:
                blocks.append(
                    MaxWidthBlock(self.cached_markdown(pre), max_width=PROSE_MAX_WIDTH, indent="  ")
                )
        for idx, (st, sb) in enumerate(secs):
            if blocks:
                blocks.append(Text(""))
            sh, se = self.collapsible_section_heading(
                st, section_key=f"watchdog:{number}:{idx}", indent="  "
            )
            blocks.append(sh)
            if se and sb:
                blocks.append(
                    DisclosureBody(
                        MaxWidthBlock(self.cached_markdown(sb), max_width=PROSE_MAX_WIDTH)
                    )
                )
        return Group(*blocks)

    def collapsible_section_heading(
        self,
        title: str,
        *,
        section_key: str,
        subtitle: str = "",
        default_expanded: bool = True,
        indent: str = "",
        action: str | None = None,
    ) -> tuple[ProseText, bool]:
        exp = self.is_section_expanded(section_key, default=default_expanded)
        act = (
            action
            if action is not None
            else f"app.toggle_section({section_key!r}, {default_expanded!r})"
        )
        icon, ct, ck = (
            ("▾" if exp else "▸"),
            clean_inline_latex(title.replace("`", "")),
            {"@click": act},
        )
        hd = ProseText(indent, justify="left")
        if not indent:
            hd.append("▍\u00a0", style=Style(color=COLOR_BLUE, bold=True, meta=ck))
            hd.append(f"{icon}\u00a0", style=Style(color=COLOR_BLUE, meta=ck))
            hd.append(ct, style=Style(bold=True, meta=ck))
        else:
            hd.append(f"{icon}\u00a0{ct}", style=Style(color=COLOR_BLUE, bold=exp, meta=ck))
        if subtitle:
            hd.append(f"   {subtitle}", style="dim")
        return hd, exp

    def collapsible_header(
        self, title: str, *, expanded: bool, action: str, badge: str = "", indent: str = ""
    ) -> ProseText:
        ck = {"@click": action}
        ls = Style(color=COLOR_BLUE, bold=expanded, meta=ck)
        hd = ProseText(indent, justify="left")
        hd.append(f"{'▾' if expanded else '▸'}\u00a0", style=ls)
        hd.append_text(
            format_inline_code_title(
                title, base_style=ls, code_style=Style(color=COLOR_BLUE, bold=True, meta=ck)
            )
        )
        if badge:
            hd.append(f"  {badge}", style="dim")
        return hd

    def item_record_path(self, item: ExplorationItem) -> Path | None:
        return res[0] if (res := self.app.resolve_item_record_path(item)) is not None else None

    def cached_markdown(self, source: str) -> Markdown:
        return CleanMarkdown(normalize_prose_markdown(source))

    async def cache_markdown_file(
        self,
        path: Path,
        root: Path | None,
        *,
        allow_binary: bool = False,
        record_item: ExplorationItem | None = None,
        resolve_root_parent_depth: int = 0,
    ) -> tuple[bool, str]:
        """Stat, read, and parse `path` off-thread when `(mtime_ns, size)` changes."""
        prev_sig = self.file_cache[path][:2] if path in self.file_cache else None
        is_light = not self.app.current_theme.dark

        def _work() -> tuple[
            Literal["missing", "unchanged", "loaded"],
            tuple[int, int] | None,
            str,
            RenderableType | None,
        ]:
            try:
                st = path.stat()
                sig = (st.st_mtime_ns, st.st_size)
            except OSError:
                return ("missing", None, "", None)
            if prev_sig is not None and sig == prev_sig:
                return ("unchanged", sig, "", None)
            eff = root
            if (
                eff is None
                and resolve_root_parent_depth > 0
                and len(path.parents) >= resolve_root_parent_depth
            ):
                eff = path.parents[resolve_root_parent_depth - 1].resolve()
            if allow_binary:
                raw, is_bin = read_companion_preview(path, eff)
                if is_bin:
                    return (
                        "loaded",
                        sig,
                        "",
                        CleanMarkdown(f"*({st.st_size:,} bytes binary file)*"),
                    )
            else:
                raw = read_document(path, eff)
            stripped = raw.strip()
            if not stripped:
                return ("loaded", sig, raw, None)
            if record_item is not None:
                norm_r = normalize_prose_markdown(
                    clean_inline_record_markdown(raw, item=record_item)
                )
                return (
                    "loaded",
                    sig,
                    raw,
                    CleanMarkdown(norm_r) if norm_r.strip() else None,
                )
            if path.suffix.lower() in (".md", ".markdown"):
                return ("loaded", sig, raw, CleanMarkdown(stripped))
            ls = stripped.splitlines()
            prev = (
                "\n".join(ls[:240]) + f"\n\n# … ({len(ls) - 240} more lines in {path.name})"
                if len(ls) > 240
                else stripped
            )
            _, lex = _file_kind_and_lexer(path.suffix)
            return (
                "loaded",
                sig,
                raw,
                Syntax(
                    prev,
                    lex,
                    theme=syntax_theme_for_light(is_light),
                    word_wrap=True,
                    background_color="default",
                ),
            )

        try:
            outcome, sig, txt, doc = await asyncio.to_thread(_work)
            had_err = bool(self.file_errors.pop(path, ""))
            if outcome == "missing" or sig is None:
                return (self.file_cache.pop(path, None) is not None or had_err, "")
            if outcome == "unchanged":
                if path in self.file_cache:
                    self.file_cache.move_to_end(path)
                return (False, "")
            self.file_cache[path] = (sig[0], sig[1], txt, doc)
            self.file_cache.move_to_end(path)
            while len(self.file_cache) > _MAX_FILE_CACHE:
                self.file_cache.popitem(last=False)
            return (True, "")
        except (OSError, UnicodeError) as exc:
            err = str(exc)
            prev_err = self.file_errors.get(path, "")
            self.file_errors[path] = err
            self.file_errors.move_to_end(path)
            while len(self.file_errors) > _MAX_FILE_CACHE:
                self.file_errors.popitem(last=False)
            popped = self.file_cache.pop(path, None) is not None
            return (popped or err != prev_err, err)

    async def _cache_mailbox_channel(self, entry: SharedDocEntry) -> bool:
        """Load and format one `mailbox.sqlite3` channel off-thread when its session/lang/count/timestamp changed."""
        session_dir = self.app.session_directory
        language = self.app.language
        sig = (session_dir, language, entry.message_count, entry.latest_timestamp)
        prev = self.mailbox_channel_cache.get(entry.key)
        if prev is not None and prev[0] == sig:
            self.mailbox_channel_cache.move_to_end(entry.key)
            return False
        tr = self.app.tr

        def _load() -> str:
            import sqlite3
            from datetime import UTC, datetime

            from forersi.workflow_runtimes.mailbox import open_readonly_mailbox

            mb = open_readonly_mailbox(session_dir)
            if mb is None:
                return ""
            try:
                rows = mb.read_channel_messages(entry.audience, scope=entry.scope, limit=200)
            except (sqlite3.Error, OSError):
                return ""
            finally:
                mb.close()
            if not rows:
                return ""
            blocks: list[str] = []
            for msg in rows:
                try:
                    stamp = datetime.fromtimestamp(msg.updated_at, tz=UTC).strftime("%m-%d %H:%M")
                except (OSError, OverflowError, ValueError):
                    stamp = ""
                hd = (
                    f"#### {_msg_endpoint(msg.sender, language, tr)} → "
                    f"{_msg_endpoint(msg.recipient, language, tr)}   {stamp}"
                )
                body_txt = msg.body.strip()
                blocks.append(f"{hd}\n\n{body_txt}" if body_txt else hd)
            return "\n\n---\n\n".join(blocks)

        rendered_md = await asyncio.to_thread(_load)
        rend: RenderableType = (
            self.cached_markdown(rendered_md)
            if rendered_md
            else Text(self.app.tr("No messages in message space yet"), style="dim")
        )
        self.mailbox_channel_cache[entry.key] = (sig, rend)
        self.mailbox_channel_cache.move_to_end(entry.key)
        while len(self.mailbox_channel_cache) > _MAX_FILE_CACHE:
            self.mailbox_channel_cache.popitem(last=False)
        return True

    async def refresh_file(self) -> None:
        if self.tab == "shared-tab":
            updated = False
            for e in self.app.shared_entries:
                if self.is_shared_entry_expanded(e):
                    if e.key.startswith("mailbox:"):
                        updated = (await self._cache_mailbox_channel(e)) or updated
                    else:
                        updated = (await self.cache_markdown_file(e.path, e.root))[0] or updated
            if updated:
                self.mark_dirty()
                if self.tab == "shared-tab":
                    self.show_selection()
        elif self.tab == "knowledge-tab":
            updated = False
            for e in self.app.knowledge_entries:
                if (ek := e.unique_key) not in self.expanded_knowledge_keys:
                    continue
                updated = (
                    await self.cache_markdown_file(
                        e.path,
                        None,
                        resolve_root_parent_depth=3 if e.is_bundle else 2,
                    )
                )[0] or updated
                for a in e.companion_assets:
                    if _asset_key(ek, a.relative_path) in self.expanded_knowledge_asset_keys:
                        updated = (
                            await self.cache_markdown_file(
                                a.path, a.containment_root, allow_binary=True
                            )
                        )[0] or updated
            if updated:
                self.mark_dirty()
                if self.tab == "knowledge-tab":
                    self.show_selection()
        elif (rep := self.app.selected_watchdog_report) is not None and (
            self.tab == "watchdog-tab" or self.app.selected_exploration_item is None
        ):
            wdir = self.app.watchdog_reports.directory if self.app.watchdog_reports else rep.parent
            changed, err = await self.cache_markdown_file(rep, wdir)
            if changed or err != self.read_error:
                self.mark_dirty()
                if self.app.selected_watchdog_report == rep:
                    self.read_error = err
                    self.show_selection()
        elif (it := self.app.selected_exploration_item) is not None and self.tab == "proposal-tab":
            changed = False
            if (rec := self.app.resolve_item_record_path(it)) is not None:
                changed = (await self.cache_markdown_file(rec[0], rec[1], record_item=it))[0]
            if it.status in _LIVE_PROGRESS_STATUSES and it.code_workspace_path:
                changed = (
                    await self.cache_workspace_progress(Path(it.code_workspace_path))
                ) or changed
            if changed:
                self.mark_dirty()
                if self.app.selected_exploration_item == it and self.tab == "proposal-tab":
                    self.show_selection()

    def cached_workspace_progress(self, item: ExplorationItem) -> LiveWorkspaceProgress | None:
        """Return cached zero-token live workspace diff summary for an active node, if any."""
        if item.status not in _LIVE_PROGRESS_STATUSES or not item.code_workspace_path:
            return None
        ws_path = Path(item.code_workspace_path).expanduser()
        entry = self.workspace_progress_cache.get(ws_path)
        if entry is None:
            return None
        self.workspace_progress_cache.move_to_end(ws_path)
        return entry[1]

    async def cache_workspace_progress(self, ws_path: Path) -> bool:
        """Refresh `workspace_progress_cache[ws_path]` off-thread with a short TTL."""
        resolved = ws_path.expanduser()
        now = time.monotonic()
        prev = self.workspace_progress_cache.get(resolved)
        if prev is not None and (now - prev[0]) < _WORKSPACE_PROGRESS_TTL_SECONDS:
            self.workspace_progress_cache.move_to_end(resolved)
            return False
        latest = await asyncio.to_thread(_probe_live_workspace_progress, resolved)
        self.workspace_progress_cache[resolved] = (now, latest)
        self.workspace_progress_cache.move_to_end(resolved)
        while len(self.workspace_progress_cache) > _MAX_WORKSPACE_PROGRESS_CACHE:
            self.workspace_progress_cache.popitem(last=False)
        return prev is None or prev[1] != latest


class DetailScroll(VerticalScroll):
    def on_mouse_scroll_left(self, event: events.MouseScrollLeft) -> None:
        event.stop()

    def on_mouse_scroll_right(self, event: events.MouseScrollRight) -> None:
        event.stop()


def _asset_key(entry_key: str, relative_path: str) -> str:
    return f"{entry_key}::asset::{relative_path}"


def _asset_badge(tr: object, asset: CompanionAsset) -> tuple[str, str]:
    tfn = tr if callable(tr) else (lambda s: s)
    b = asset.size_bytes
    sz = (
        f"{b}\u00a0B"
        if b < 1024
        else (f"{b / 1024:.1f}\u00a0KB" if b < 1048576 else f"{b / 1048576:.1f}\u00a0MB")
    )
    if asset.line_count is None:
        st = str(tfn("binary ({size})")).format(size=sz)
    elif asset.line_count == 1:
        st = str(tfn("1 line ({size})")).format(size=sz).replace("1 ", "1\u00a0", 1)
    else:
        st = (
            str(tfn("{count} lines ({size})"))
            .format(count=asset.line_count, size=sz)
            .replace(f"{asset.line_count} ", f"{asset.line_count}\u00a0", 1)
        )
    return (str(tfn(asset.origin)), st)


def _msg_endpoint(raw: str, language: str, tr: object) -> str:
    c = raw.strip()
    if c == "global":
        return str(tr("Team broadcast")) if callable(tr) else "Team broadcast"
    lang: Literal["zh", "en"] = "zh" if language == "zh" else "en"
    if c.startswith("workgroup:"):
        return localize_workgroup_name(c.removeprefix("workgroup:").strip(), lang)
    c = c.removeprefix("member:").strip()
    if "/" in c:
        wg, ag = c.split("/", 1)
        return f"{localize_workgroup_name(wg, lang)} / `{ag}`"
    return f"`{c}`" if c else "—"


def _shared_title(details: ProgressDetails, entry: SharedDocEntry) -> str:
    app = details.app
    if entry.scope in ("global", "workgroup"):
        return app.tr("Team broadcast" if entry.scope == "global" else "Group channel")
    if "/" in entry.audience:
        wg, ag = entry.audience.split("/", 1)
        return f"{localize_workgroup_name(wg, app.language)} / {ag}"
    return entry.audience


def _shared_badge(details: ProgressDetails, entry: SharedDocEntry) -> str:
    tr = details.app.tr
    size_part = entry.badge.rpartition("  ")[2].strip() or entry.badge
    bits: list[str] = []
    if entry.message_count > 0:
        bits.append(tr("{count} msgs").format(count=entry.message_count))
    if entry.latest_timestamp:
        bits.append(tr("latest {time}").format(time=entry.latest_timestamp))
    if size_part:
        bits.append(size_part)
    return "  ".join(bits)
