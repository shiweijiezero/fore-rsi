# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Standalone Textual archive reader. No terminal RPC, agent controls or session cleanup."""

from __future__ import annotations

import json
from pathlib import Path
from typing import ClassVar

from rich.text import Text
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal
from textual.widgets import Footer, OptionList, Static, TextArea

from forersi.config import read_ui_language, ui_language_path
from forersi.workflow_runtimes.exploration_pool import ExplorationPool
from forersi.workflow_runtimes.session_access import (
    CHECKPOINT,
    DATABASE,
    READ_ERRORS,
    RECORD,
    SessionAccess,
    public_snapshot,
)
from forersi.workflow_runtimes.watchdog_reports import WatchdogReports


class ArchiveApp(App[None], inherit_bindings=False):
    """Display independent sections from a session, with only navigation and exit actions."""

    ENABLE_COMMAND_PALETTE = False
    BINDINGS: ClassVar = [
        Binding("q,escape,ctrl+c", "quit", "Exit / 退出", priority=True),
        Binding("tab", "focus_next", "Focus / 切换", priority=True),
    ]
    CSS = """
    #notice { height: auto; max-height: 7; background: $primary; padding: 0 1; }
    OptionList { width: 34%; }
    TextArea { width: 1fr; }
    """

    def __init__(self, directory: Path, access: SessionAccess) -> None:
        """Collect navigation entries without following recorded external workspace paths."""
        super().__init__()
        self.directory = directory.resolve()
        self.access = access
        self.pages: list[tuple[str, str | Path]] = []
        self.chinese = read_ui_language(ui_language_path()) == "zh"

    def compose(self) -> ComposeResult:
        """Keep the recorded state and reason for read-only access visible on every page."""
        mode = "只读归档" if self.chinese else "Read-only archive"
        reason = self.access.resume_error or "Custom workflow. Only resume code you trust."
        if self.chinese:
            if self.access.format == "legacy":
                reason = "旧版角色池断点无法直接续跑。原始会话保持不变。"
            elif self.access.custom and not self.access.resume_error:
                reason = "自定义工作流。仅在确认信任该实现后显式续跑。"
            else:
                reason = "无法直接续跑 · " + reason
        yield Static(
            f"{mode} · {self.directory.name} · {self.access.workflow} · {self.access.state}\n{reason}",
            markup=False,
            id="notice",
        )
        with Horizontal():
            yield OptionList(*(Text(title) for title, _ in self.pages))
            yield TextArea(read_only=True, show_line_numbers=False)
        yield Footer()

    def load_pages(self) -> None:
        """Load Work progress stores independently. Keep large reports and patches lazy."""
        root = self.directory
        zh = self.chinese
        info = [self.access.details()]
        self.pages = [("概览" if zh else "Overview", "")]
        files = [
            ("报告" if zh else "Report", root / "report.md"),
            ("用量" if zh else "Usage", root / "runtime/usage.json"),
            ("会话" if zh else "Session", root / RECORD),
            ("断点" if zh else "Checkpoint", root / CHECKPOINT),
        ]
        for title, path in files:
            if path.is_file():
                self.pages.append((title, path))
            else:
                info.append(f"{path.relative_to(root)}: " + ("不可用" if zh else "unavailable"))
        for task in sorted((root / "runtime/task").glob("*.json")):
            self.pages.append((("任务 " if zh else "Task ") + task.stem, task))

        try:
            if not (root / DATABASE).is_file():
                raise FileNotFoundError(DATABASE)
            with public_snapshot(root, lineage_only=True) as snapshot:
                pool = ExplorationPool(snapshot, read_only=True)
                items, progress = pool.read_progress(preserve_paths=True)
                info.append(
                    (f"节点数 {len(items)}" if zh else f"Nodes {len(items)}") + f" · {progress}"
                )
                for item in items:
                    parents = ", ".join(f"#{parent}" for parent in item.parent_exploration_ids)
                    label = f"#{item.exploration_id} {item.name}"
                    if parents:
                        label += f" ← {parents}"
                    info.append(f"{label} · {item.status}")
                    self.pages.append((label, item.model_dump_json(indent=2)))
                    if item.exploration_id is None:
                        continue
                    folder = pool.item_directory(item.exploration_id, item.name)
                    node = root / folder.relative_to(snapshot)
                    for filename in ("record.md", "experiment_report.md", "workspace.patch"):
                        if (node / filename).is_file():
                            self.pages.append(
                                (f"  #{item.exploration_id} {filename}", node / filename)
                            )
        except READ_ERRORS as error:
            info.append(f"{DATABASE}: {error}")

        try:
            reports = WatchdogReports(root).list()
            info.append(f"巡检报告 {len(reports)}" if zh else f"Watchdog reports {len(reports)}")
            self.pages.extend((path.stem, path) for path in reports)
        except READ_ERRORS as error:
            info.append(f"watchdog/published.json: {error}")
        for folder in ("knowledge_base", "shared"):
            for path in sorted((root / folder).rglob("*.md")):
                self.pages.append((path.relative_to(root).as_posix(), path))
        for child in sorted((root / "subworkflows").glob("*")):
            if child.is_dir() and child.resolve() == child:
                for path in (child / RECORD, child / "report.md"):
                    if path.is_file():
                        self.pages.append((f"{child.name} · {path.name}", path))
        self.pages[0] = (self.pages[0][0], "\n\n".join(info))

    def on_option_list_option_highlighted(self, event: OptionList.OptionHighlighted) -> None:
        """Show plain text only. Invalid JSON and inaccessible files affect one page at a time."""
        _, value = self.pages[event.option_index]
        if isinstance(value, Path):
            try:
                if (
                    not value.is_relative_to(self.directory)
                    or value.resolve() != value
                    or not value.is_file()
                ):
                    raise ValueError(f"Unavailable or linked file: {value.name}")
                content = value.read_text(encoding="utf-8", errors="replace")
                if value.suffix == ".json":
                    content = json.dumps(json.loads(content), indent=2, ensure_ascii=False)
            except READ_ERRORS as error:
                content = f"{value.name}: {error}"
        else:
            content = value
        self.query_one(TextArea).load_text(content)
