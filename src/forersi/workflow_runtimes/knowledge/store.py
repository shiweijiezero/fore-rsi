# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Recursive arbitrary-depth Markdown knowledge store and dual-form layout/link safety validator.

Layout for every knowledge package (`knowledge/<pkg>/`, `local/knowledge/<pkg>/`, `<session>/knowledge/`):

    <root>/
    ├── index.md                     # Lists direct subdirs (recursive card counts + overviews) & direct cards
    └── <domain>/
        ├── index.md                 # Compact index for `<domain>/`
        └── <topic>/
            ├── index.md             # Compact index for `<domain>/<topic>/`
            ├── <text-slug>.md       # Text-only card (single Markdown file, frontmatter-free)
            └── <bundle-slug>/       # Page-bundle card (contains `<bundle-slug>.md`; never gets `index.md`)
                ├── <bundle-slug>.md # Main card article
                └── examples/        # Optional real companion assets (`.py`, `.cu`, `.sh`, `.j2`, configs, charts, etc.)

Reads accept single-file `<topic>/<slug>.md`, page-bundle `<topic>/<slug>/<slug>.md`, legacy
parallel `<topic>/<slug>.md` + `<topic>/<slug>/`, arbitrary-depth recursive trees, and legacy flat
`<root>/index.md` packages. `rebuild_knowledge_index()` writes compact per-directory `index.md`
files atomically via `replace_path` (extracting each card's opening `TL;DR` or lead paragraph) and
supports $O(\\text{depth})$ incremental rebuilds via `dirty_paths`. Validation guards path safety
(no symlinks, no root escape, no public local-path leaks) and link existence across full trees or
`dirty_paths`.
"""

from __future__ import annotations

import difflib
import hashlib
import json
import os
import re
import threading
from collections import OrderedDict
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from forersi.utils.math_text import contains_cjk
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    exclusive_file_lock,
    remove_directory_tree,
    write_private_bytes,
    write_private_text,
)

__all__ = [
    "FENCE_RE",
    "HTML_COMMENT_RE",
    "IGNORED_KNOWLEDGE_ASSET_NAMES",
    "INDEX_FILENAME",
    "KNOWLEDGE_DIR_NAME",
    "LOCAL_OVERLAY_SNAPSHOT_PREFIX",
    "MAX_KNOWLEDGE_CARD_CHARS",
    "CompanionAsset",
    "KnowledgeEntry",
    "KnowledgeStore",
    "KnowledgeTurnDiff",
    "card_bundle_dir_rel",
    "cleanup_knowledge_bytecode_artifacts",
    "diff_knowledge_snapshots",
    "discover_effective_session_knowledge_roots",
    "discover_persisted_session_knowledge_roots",
    "drop_rejected_knowledge_cards",
    "extract_lead_summary",
    "find_enclosing_companion_card",
    "find_oversized_knowledge_cards",
    "infer_knowledge_tree_visibility",
    "initialize_empty_knowledge_tree",
    "is_bundle_card_rel",
    "is_companion_overlay_only_dir",
    "is_multi_package_collection_dir",
    "knowledge_template_path",
    "locate_public_knowledge_anchor",
    "parse_knowledge_markdown",
    "prune_orphan_companion_overlays",
    "read_snapshot_package_provenance",
    "rebuild_knowledge_index",
    "resolve_owning_card_rel",
    "resolve_session_knowledge_directory",
    "resolve_sibling_local_overlay_dir",
    "resolve_sibling_local_overlay_path",
    "restore_knowledge_files",
    "restore_subtree_from_snapshot",
    "sanitize_broken_relative_links_in_tree",
    "snapshot_knowledge_files",
    "stat_knowledge_files",
    "validate_companion_overlay_tree",
    "validate_knowledge_markdown",
    "validate_knowledge_tree",
]

KNOWLEDGE_DIR_NAME = "knowledge"
INDEX_FILENAME = "index.md"
LOCAL_OVERLAY_SNAPSHOT_PREFIX = "__local_overlay__/"
MAX_KNOWLEDGE_CARD_CHARS = 32_000
_TEMPLATES_DIR = (Path(__file__).resolve().parent / "templates").resolve()

IGNORED_KNOWLEDGE_ASSET_NAMES: frozenset[str] = frozenset(
    {".DS_Store", "__pycache__", ".mypy_cache", ".pytest_cache", ".ruff_cache"}
)
_GENERIC_INDEX_TITLES: frozenset[str] = frozenset({"Knowledge Index", "知识索引"})
_COLLECTION_INDEX_TITLES: frozenset[str] = frozenset({"Knowledge Packages", "知识包总览"})

_SLUG_SEGMENT_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
_INDEX_TOP_HEADING_RE = re.compile(r"^#\s+(.+?)\s*$")
_INDEX_CATEGORY_HEADING_RE = re.compile(r"^##\s+(.+?)\s*$")
_HIERARCHICAL_INDEX_BULLET_RE = re.compile(
    r"^[-*]\s+\[(.+?)\]\((?:\./)?([a-z0-9][a-z0-9-]*/index\.md)\)"
    r"(?:\s*[（(](\d+)\s*(?:cards?|articles?|张卡|篇)[^)）]*[)）])?"
    r"(?:\s*[:：]\s*(.+?))?\s*$"
)
_COLLECTION_INDEX_BULLET_RE = re.compile(
    r"^[-*]\s+\[.+?\]\((?:\./)?[a-z0-9][a-z0-9-]*/index\.md\)"
    r"\s*[（(]\d+\s*(?:cards?|articles?)\s*,\s*\d+\s*categor(?:y|ies)|"
    r"^[-*]\s+\[.+?\]\((?:\./)?[a-z0-9][a-z0-9-]*/index\.md\)"
    r"\s*[（(]\d+\s*张卡[，,]\s*\d+\s*个大类"
)
_CATEGORY_INDEX_BULLET_RE = re.compile(
    r"^[-*]\s+\[(.+?)\]\((?:\./)?([a-z0-9][a-z0-9-]*\.md)\)(?:\s*[:：]\s*(.+?))?\s*$"
)
_BUNDLE_INDEX_BULLET_RE = re.compile(
    r"^[-*]\s+\[(.+?)\]\((?:\./)?([a-z0-9][a-z0-9-]*)/([a-z0-9][a-z0-9-]*\.md)\)"
    r"(?:\s*[:：]\s*(.+?))?\s*$"
)
_LEGACY_FLAT_BULLET_RE = re.compile(
    r"^[-*]\s+\[(.+?)\]\((?:\./)?([a-z0-9][a-z0-9-]*(?:/[a-z0-9][a-z0-9-]*)+\.md)\)"
    r"(?:\s*[:：]\s*(.+?))?\s*$"
)
FENCE_RE = re.compile(r"^(`{3,}|~{3,})")
_HTML_COMMENT_RE = re.compile(r"<!--(?:[^<-]++|<(?!!--)|-(?!->))*+-->", re.DOTALL)
_LEADING_HTML_COMMENT_RE = re.compile(
    rf"^\ufeff?({_HTML_COMMENT_RE.pattern})[ \t]*\r?\n",
    re.DOTALL,
)
HTML_COMMENT_RE = _HTML_COMMENT_RE
_YAML_FRONTMATTER_RE = re.compile(r"^---[ \t]*\r?\n")
_TLDR_PREFIX_RE = re.compile(
    r"^(?:>\s*)?(?:\*\*\s*)?tl;dr\s*(?:\*\*)?\s*[:：]?\s*(?:\*\*)?\s*",
    re.IGNORECASE,
)
_INLINE_CODE_RE = re.compile(r"`[^`\n]+`")
_INLINE_MATH_RE = re.compile(r"(?<!\\)\$[^$\n]+(?<!\\)\$")
_DISPLAY_MATH_INLINE_RE = re.compile(r"\$\$[^$\n]*\$\$")
_MARKDOWN_LINK_RE = re.compile(r"!?\[[^\[\]\n]*\]\(([^()\s]+)(?:\s+[\"'][^\"']*[\"'])?\)")
_INLINE_REL_LINK_RE = re.compile(
    r"`((?:(?:\.\./)+[a-z0-9][a-z0-9-]*/[a-z0-9][a-z0-9_.-]*(?:/[A-Za-z0-9_.-]+)*)"
    r"|(?:\./[a-z0-9][a-z0-9-]*/[A-Za-z0-9_./-]+))`"
)
_PUBLIC_LOCAL_PATH_LEAK_RE = re.compile(
    r"(?:"
    r"(?<![A-Za-z0-9_])(?:/Users/[A-Za-z0-9._-]+/|/home/[A-Za-z0-9._-]+/|/private/var/folders/|/var/folders/|/export/[A-Za-z0-9._-]+/|/mnt/[A-Za-z0-9._-]+/|/data/[A-Za-z0-9._-]+/|/scratch/[A-Za-z0-9._-]+/)"
    r"|(?<![A-Za-z0-9_.-])outputs/[A-Za-z0-9._-]+/"
    r"|(?<![A-Za-z0-9_.-])local/(?:knowledge|skills)/[a-z0-9_-]+/"
    r"|(?<![A-Za-z0-9_.-])cache/(?:repos|literature)/[A-Za-z0-9._-]+"
    r")"
)
_PUBLIC_WINDOWS_DRIVE_LEAK_RE = re.compile(
    r"(?<![A-Za-z0-9_:$\\])[A-Za-z]:(?:"
    r"\\(?![ntr0bfvaxuU](?:\\|$))[A-Za-z0-9._-]+\\"
    r"|/(?!/)[A-Za-z0-9._-]+/"
    r")"
)

_MAX_ASSET_FILE_BYTES = 2 * 1024 * 1024
_MAX_ENTRY_ASSETS_BYTES = 16 * 1024 * 1024

type _CompanionAssetOrigin = Literal["public", "local", "session"]
type _KnowledgePackageOrigin = Literal["session", "local", "project", "user", "builtin", "explicit"]
type _KnowledgeTreeVisibility = Literal["auto", "public", "private", "session"]


@dataclass(frozen=True, slots=True)
class CompanionAsset:
    """Metadata, off-thread file stats, and containment root for one `<category>/<slug>/` file."""

    relative_path: str
    path: Path
    containment_root: Path
    origin: _CompanionAssetOrigin
    mtime_ns: int = 0
    size_bytes: int = 0
    line_count: int | None = 0


@dataclass(frozen=True, slots=True)
class KnowledgeEntry:
    """Metadata, resolved path, and pre-scanned companion assets for one knowledge article."""

    category: str
    category_title: str
    slug: str
    title: str
    summary: str
    path: Path
    source: Literal["session", "builtin"]
    package_name: str = ""
    package_origin: _KnowledgePackageOrigin = "builtin"
    companion_assets: tuple[CompanionAsset, ...] = ()
    is_bundle: bool = False

    @property
    def relative_path(self) -> str:
        """Return `<category>/<slug>/<slug>.md` (bundle) or `<category>/<slug>.md` (single file)."""
        if self.is_bundle:
            return f"{self.category}/{self.slug}/{self.slug}.md"
        return f"{self.category}/{self.slug}.md"

    @property
    def unique_key(self) -> str:
        """Return a collision-free disclosure key across session and multi-package entries."""
        scope = f"{self.source}:{self.package_name}" if self.package_name else self.source
        return f"{scope}:{self.relative_path}"

    @property
    def assets_directory(self) -> Path:
        """Return the `<category>/<slug>/` companion directory for bundle or legacy parallel cards."""
        if self.is_bundle:
            return self.path.parent
        return self.path.with_suffix("")


@dataclass(frozen=True, slots=True)
class KnowledgeTurnDiff:
    """In-memory snapshot comparison produced after a `Knowledge` turn settles."""

    added: tuple[str, ...]
    modified: tuple[str, ...]
    removed: tuple[str, ...]
    cards_before: int
    cards_after: int
    added_lines: int
    removed_lines: int
    unified_diff: str

    @property
    def has_changes(self) -> bool:
        """Return whether any card or companion file changed relative to `before_files`."""
        return bool(self.added or self.modified or self.removed)

    @property
    def net_lines_delta(self) -> int:
        """Return net line-count delta (`added_lines - removed_lines`)."""
        return self.added_lines - self.removed_lines


class KnowledgeStore:
    """Read-only view over `<session>/knowledge/` and mounted `<session>/runtime/knowledge/*` packages."""

    def __init__(
        self,
        session_directory: Path,
        *,
        directory: Path | None = None,
        package_roots: Sequence[Path] | None = None,
        on_update: Callable[[], None] | None = None,
    ) -> None:
        self.session_directory = session_directory.expanduser().resolve()
        self.directory = (
            directory.expanduser().resolve()
            if directory is not None
            else (self.session_directory / KNOWLEDGE_DIR_NAME)
        )
        resolved_roots = (
            discover_persisted_session_knowledge_roots(self.session_directory)
            if package_roots is None
            else package_roots
        )
        self.package_roots: tuple[Path, ...] = tuple(
            dict.fromkeys(Path(root).expanduser().resolve() for root in resolved_roots)
        )
        self.on_update = on_update

    @property
    def session_index_path(self) -> Path:
        """Return `<session>/knowledge/index.md`."""
        return self.directory / INDEX_FILENAME

    def active_package_index_paths(self) -> list[Path]:
        """Return mounted `<package_root>/index.md` paths containing at least one indexed article."""
        return [
            root / INDEX_FILENAME
            for root in self.package_roots
            if _read_indexed_entries(root, source="builtin", include_companions=False)
        ]

    def session_signature(self) -> tuple[tuple[str, int, int], ...]:
        """Return a deterministic `(rel_path, mtime_ns, size)` signature for `<session>/knowledge/`."""
        return _tree_signature(self.directory, prefix="session")

    def combined_signature(self) -> tuple[tuple[str, int, int], ...]:
        """Return a deterministic signature covering `<session>/knowledge/`, mounted packages, and overlays."""
        rows: list[tuple[str, int, int]] = list(self.session_signature())
        seen_manifests: set[Path] = set()
        for root in self.package_roots:
            pkg = root.expanduser().resolve().name
            rows.extend(_tree_signature(root, prefix=f"pkg:{pkg}"))
            manifest_file = root.parent / "manifest.json"
            if manifest_file not in seen_manifests:
                seen_manifests.add(manifest_file)
                with suppress(OSError):
                    if not manifest_file.is_symlink() and manifest_file.is_file():
                        st = manifest_file.stat()
                        rows.append((f"manifest:{root.parent.name}", st.st_mtime_ns, st.st_size))
            if overlay_dir := resolve_sibling_local_overlay_dir(root):
                rows.extend(_tree_signature(overlay_dir, prefix=f"overlay:{pkg}"))
        return tuple(rows)

    def list_session(self, *, include_companions: bool = True) -> list[KnowledgeEntry]:
        """Return published session `KnowledgeEntry` items from `<session>/knowledge/`."""
        return _read_indexed_entries(
            self.directory,
            source="session",
            include_companions=include_companions,
        )

    def list_packages(self, *, include_companions: bool = True) -> list[KnowledgeEntry]:
        """Return mounted package `KnowledgeEntry` items across `self.package_roots`."""
        seen: set[tuple[str, str]] = set()
        entries: list[KnowledgeEntry] = []
        for root in self.package_roots:
            for entry in _read_indexed_entries(
                root,
                source="builtin",
                include_companions=include_companions,
            ):
                key = (entry.package_name, entry.relative_path)
                if key not in seen:
                    seen.add(key)
                    entries.append(entry)
        return entries

    def list_all(self, *, include_companions: bool = True) -> list[KnowledgeEntry]:
        """Return session entries followed by mounted package entries.

        Session entries shadow mounted entries sharing the same logical `(category, slug)` across
        single-file and page-bundle layouts, while distinct mounted packages keep their own cards
        deduplicated by `(package_name, category, slug)` and resolved `path`.
        """
        session_entries = self.list_session(include_companions=include_companions)
        session_logical: frozenset[tuple[str, str]] = frozenset(
            (entry.category, entry.slug) for entry in session_entries
        )
        seen_packages: set[tuple[str, str, str]] = set()
        seen_paths: set[Path] = {entry.path for entry in session_entries}
        merged: list[KnowledgeEntry] = list(session_entries)
        for entry in self.list_packages(include_companions=include_companions):
            if (entry.category, entry.slug) in session_logical:
                continue
            pkg_logical = (entry.package_name, entry.category, entry.slug)
            if pkg_logical in seen_packages or entry.path in seen_paths:
                continue
            seen_packages.add(pkg_logical)
            seen_paths.add(entry.path)
            merged.append(entry)
        return merged


# ------------------------------------------------------------------
# Markdown parsing, two-level index rebuild, and path/link safety
# ------------------------------------------------------------------


def knowledge_template_path(*, language: Literal["en", "zh"] = "en") -> Path:
    """Return the packaged structured Markdown card template path in `'en'` or `'zh'`."""
    if language not in ("en", "zh"):
        raise ValueError(f"Invalid template language {language!r}; expected 'en' or 'zh'.")
    return _TEMPLATES_DIR / f"article{'_zh' if language == 'zh' else ''}.md"


def parse_knowledge_markdown(
    markdown_text: str,
    *,
    source_label: str = "<markdown>",
) -> tuple[str, str, list[tuple[str, str]]]:
    """Parse `(title, lead_paragraph, [(h2_heading, body), ...])` while rejecting YAML frontmatter."""
    without_bom = markdown_text.lstrip("\ufeff")
    stripped_leading = _HTML_COMMENT_RE.sub("", without_bom).lstrip("\r\n ")
    if not stripped_leading:
        raise ValueError(f"{source_label}: knowledge article is empty.")
    if _YAML_FRONTMATTER_RE.match(stripped_leading):
        raise ValueError(
            f"{source_label}: YAML frontmatter (`---`) is not allowed; start directly with `# <Title>`."
        )

    cleaned = _HTML_COMMENT_RE.sub("", without_bom).strip()
    title: str | None = None
    lead_lines: list[str] = []
    sections: list[tuple[str, list[str]]] = []
    active_fence: str | None = None

    for raw_line in cleaned.splitlines():
        stripped = raw_line.strip()
        if m_fence := FENCE_RE.match(stripped):
            marker = m_fence.group(1)
            if active_fence is None:
                active_fence = marker[0] * len(marker)
            elif stripped.startswith(active_fence[0]) and len(marker) >= len(active_fence):
                active_fence = None
            if sections:
                sections[-1][1].append(raw_line)
            continue
        if active_fence is None:
            if raw_line.startswith("# ") and not raw_line.startswith("## ") and title is None:
                title = raw_line[2:].strip()
                continue
            if raw_line.startswith("## ") and not raw_line.startswith("### ") and title is not None:
                sections.append((raw_line[3:].strip(), []))
                continue
        if title is not None:
            (sections[-1][1] if sections else lead_lines).append(raw_line)

    if not title:
        raise ValueError(f"{source_label}: missing top-level `# <Title>` heading.")
    return (
        title,
        "\n".join(lead_lines).strip(),
        [(heading, "\n".join(lines).strip()) for heading, lines in sections],
    )


def extract_lead_summary(lead_paragraph: str) -> str:
    """Extract the opening `TL;DR` or lead paragraph below `# <Title>` as a single-line summary."""
    paragraph_lines: list[str] = []
    in_tldr_quote = False
    active_fence: str | None = None
    for raw_line in lead_paragraph.splitlines():
        stripped = raw_line.strip()
        if m_fence := FENCE_RE.match(stripped):
            marker = m_fence.group(1)
            if active_fence is None:
                active_fence = marker[0] * len(marker)
            elif stripped.startswith(active_fence[0]) and len(marker) >= len(active_fence):
                active_fence = None
            continue
        if active_fence is not None:
            continue
        if not stripped:
            if paragraph_lines:
                break
            continue
        if stripped.startswith("<!--"):
            continue
        if stripped.startswith(">"):
            if not paragraph_lines:
                if _TLDR_PREFIX_RE.match(stripped):
                    in_tldr_quote = True
                    paragraph_lines.append(stripped.lstrip(">").strip())
                continue
            if in_tldr_quote:
                paragraph_lines.append(stripped.lstrip(">").strip())
                continue
            break
        if in_tldr_quote:
            break
        paragraph_lines.append(stripped)

    collapsed = " ".join(" ".join(paragraph_lines).split())
    if m_tldr := _TLDR_PREFIX_RE.match(collapsed):
        prefix_text = m_tldr.group(0)
        collapsed = collapsed[m_tldr.end() :].strip()
        if prefix_text.count("**") % 2 == 1 and collapsed.endswith("**"):
            collapsed = collapsed[:-2].strip()
    return collapsed


def validate_knowledge_markdown(
    markdown_text: str,
    *,
    source_label: str = "<markdown>",
) -> tuple[str, str]:
    """Parse `# <Title>` and opening `TL;DR`/lead summary without brittle prose-style regexes."""
    title, lead, sections = parse_knowledge_markdown(markdown_text, source_label=source_label)
    if not lead and not any(body for _, body in sections):
        raise ValueError(
            f"{source_label}: knowledge article has no body content below `# <Title>`."
        )
    lead_summary = extract_lead_summary(lead) or (
        extract_lead_summary(sections[0][1]) if sections else ""
    )
    return " ".join(title.split()), lead_summary


@dataclass(frozen=True, slots=True)
class _DirIndexSummary:
    """Compact summary returned bottom-up when building per-directory `index.md` files."""

    slug: str
    heading: str
    card_count: int
    overview: str
    has_cjk: bool


def is_multi_package_collection_dir(directory: Path) -> bool:
    """Return `True` when `directory` is a collection of standalone child knowledge packages."""
    if not directory.is_dir() or directory.is_symlink():
        return False
    index_file = directory / INDEX_FILENAME
    if index_file.is_file() and not index_file.is_symlink():
        with suppress(OSError, UnicodeError):
            raw = _HTML_COMMENT_RE.sub("", index_file.read_text(encoding="utf-8").lstrip("\ufeff"))
            checked = 0
            for raw_line in raw.splitlines():
                stripped = raw_line.strip()
                if not stripped:
                    continue
                checked += 1
                if (
                    (m_top := _INDEX_TOP_HEADING_RE.match(raw_line))
                    and not raw_line.startswith("## ")
                    and m_top.group(1).strip() in _COLLECTION_INDEX_TITLES
                ):
                    return True
                if _COLLECTION_INDEX_BULLET_RE.match(raw_line):
                    return True
                if checked >= 40:
                    break
        return False

    # Without a root `index.md`, only treat explicit collection roots (top-level `knowledge/`
    # container outside session/workflow leaf packages, or a directory carrying a collection
    # `README.md`) as multi-package collections so a 3+-level single package missing its root
    # `index.md` is never misclassified as a collection.
    is_collection_container = (
        directory.name == KNOWLEDGE_DIR_NAME
        and not (directory.parent / "workflow.py").is_file()
        and not (directory.parent / "runtime").is_dir()
    ) or (directory / "README.md").is_file()
    if not is_collection_container:
        return False

    has_child_packages = False
    with suppress(OSError):
        with os.scandir(directory) as it:
            entries = list(it)
        for entry in entries:
            if entry.name.startswith(".") or entry.name in IGNORED_KNOWLEDGE_ASSET_NAMES:
                continue
            if entry.is_symlink():
                continue
            if entry.is_file(follow_symlinks=False):
                if (
                    entry.name.endswith(".md")
                    and entry.name != INDEX_FILENAME
                    and not entry.name.upper().startswith("README")
                ):
                    return False
                continue
            if not entry.is_dir(follow_symlinks=False):
                continue
            child = Path(entry.path)
            has_direct_cards = False
            child_has_index = False
            with suppress(OSError), os.scandir(child) as child_it:
                for sub in child_it:
                    if sub.is_symlink():
                        continue
                    if sub.is_file(follow_symlinks=False) and sub.name.endswith(".md"):
                        if sub.name == INDEX_FILENAME:
                            child_has_index = True
                        else:
                            has_direct_cards = True
                            break
            if has_direct_cards:
                return False
            if child_has_index:
                has_child_packages = True
    return has_child_packages


def _bundle_card_path(directory: Path) -> Path | None:
    """Return `<dir>/<dir.name>.md` when `directory` is a page-bundle card folder."""
    candidate = directory / f"{directory.name}.md"
    if candidate.is_file() and not candidate.is_symlink():
        return candidate
    return None


def _is_bundle_card_path(card_path: Path, resolved_root: Path) -> bool:
    """Return `True` when `card_path` is a `<topic/...>/<slug>/<slug>.md` page-bundle card."""
    parent = card_path.parent
    idx = parent / INDEX_FILENAME
    return (
        parent != resolved_root
        and parent.parent != resolved_root
        and card_path.suffix == ".md"
        and card_path.stem == parent.name
        and card_path.name != INDEX_FILENAME
        and not idx.exists()
        and not idx.is_symlink()
    )


def _card_topic_dir(card_path: Path, resolved_root: Path) -> Path:
    """Return the enclosing topic directory that owns `index.md` for `card_path`."""
    return (
        card_path.parent.parent
        if _is_bundle_card_path(card_path, resolved_root)
        else card_path.parent
    )


def find_enclosing_companion_card(path: Path, resolved_root: Path) -> Path | None:
    """Return the owning card if `path` sits inside a legacy `<slug>/` or bundle `<slug>/` companion subtree."""
    if not path.is_relative_to(resolved_root) or path == resolved_root:
        return None
    resolved_path = path.resolve(strict=False)
    cur = path if (path.is_dir() and not path.is_symlink()) else path.parent
    enclosing_card: Path | None = None
    while cur != resolved_root and cur.is_relative_to(resolved_root):
        if cur.parent != resolved_root:
            sibling_card = cur.parent / f"{cur.name}.md"
            if sibling_card.is_file() and not sibling_card.is_symlink():
                enclosing_card = sibling_card.resolve(strict=False)
            cur_index = cur / INDEX_FILENAME
            bundle_card = (
                None if (cur_index.exists() or cur_index.is_symlink()) else _bundle_card_path(cur)
            )
            if (
                bundle_card is not None
                and resolved_path != cur.resolve(strict=False)
                and resolved_path != bundle_card.resolve(strict=False)
            ):
                enclosing_card = bundle_card.resolve(strict=False)
        cur = cur.parent
    return enclosing_card


def _scan_dir_direct(
    directory: Path,
    *,
    is_root: bool = False,
) -> tuple[list[tuple[str, Path, bool]], list[Path]]:
    """Scan one directory via `os.scandir`, separating direct cards (single + bundle) from topic subdirs.

    Inside non-root topic directories:
    - `<slug>.md` is a single-file card (optional sibling `<slug>/` is a legacy companion dir).
    - `<slug>/<slug>.md` is a page-bundle card (the `<slug>/` dir holds companions and never gets `index.md`).
    - Collisions (both `<slug>.md` and `<slug>/<slug>.md`, or a companion/bundle dir containing `index.md`)
      raise `ValueError` immediately rather than swallowing a topic subtree.
    At `is_root=True`, root-level `.md` files are never treated as cards or allowed to shadow topic subdirs.
    """
    single_files: list[Path] = []
    candidate_dirs: list[Path] = []
    with suppress(OSError), os.scandir(directory) as it:
        for entry in it:
            name = entry.name
            if name.startswith(".") or name in IGNORED_KNOWLEDGE_ASSET_NAMES:
                continue
            if entry.is_symlink():
                continue
            if entry.is_file(follow_symlinks=False):
                if not is_root and name.endswith(".md") and name != INDEX_FILENAME:
                    single_files.append(Path(entry.path))
            elif entry.is_dir(follow_symlinks=False):
                candidate_dirs.append(Path(entry.path))
    single_files.sort(key=lambda p: p.name)
    single_stems = {p.stem for p in single_files}

    direct_cards: list[tuple[str, Path, bool]] = [(p.name, p, False) for p in single_files]
    topic_subdirs: list[Path] = []
    for cand_dir in sorted(candidate_dirs, key=lambda p: p.name):
        bundle_card = None if is_root else _bundle_card_path(cand_dir)
        has_dir_index = (cand_dir / INDEX_FILENAME).exists() or (
            cand_dir / INDEX_FILENAME
        ).is_symlink()
        if not is_root and cand_dir.name in single_stems:
            if bundle_card is not None:
                raise ValueError(
                    f"Ambiguous dual card layout for `{cand_dir.name}` in {directory}: "
                    f"both `{cand_dir.name}.md` and `{cand_dir.name}/{cand_dir.name}.md` exist; keep only one."
                )
            if has_dir_index:
                raise ValueError(
                    f"Card `{directory / (cand_dir.name + '.md')}` collides with topic directory "
                    f"`{cand_dir}` containing `{INDEX_FILENAME}`."
                )
            continue
        if bundle_card is not None:
            if has_dir_index:
                raise ValueError(
                    f"Card bundle directory `{cand_dir}` contains `{bundle_card.name}` and must "
                    f"not also contain `{INDEX_FILENAME}`."
                )
            direct_cards.append((f"{cand_dir.name}/{bundle_card.name}", bundle_card, True))
            continue
        topic_subdirs.append(cand_dir)

    direct_cards.sort(key=lambda item: (item[1].stem, item[0]))
    return direct_cards, topic_subdirs


def _lexical_path_under_root(raw_path: Path, resolved_root: Path) -> Path | None:
    """Normalize `raw_path` lexically under `resolved_root` without dereferencing in-root symlinks."""
    if not raw_path.is_absolute():
        cand = Path(os.path.normpath(str(resolved_root / raw_path)))
        return cand if cand.is_relative_to(resolved_root) else None
    lex = Path(os.path.abspath(str(raw_path.expanduser())))
    if lex.is_relative_to(resolved_root):
        return lex
    # Resolve OS path aliases strictly ABOVE `resolved_root` (e.g. macOS `/var` -> `/private/var`)
    # while keeping every path segment at or below `resolved_root` untouched for symlink checks.
    for anc in (lex, *lex.parents):
        if anc.resolve(strict=False) == resolved_root:
            rel = lex.relative_to(anc)
            return Path(os.path.normpath(str(resolved_root / rel)))
    return None


def _find_symlink_component(candidate: Path, resolved_root: Path) -> Path | None:
    """Return the first symlink segment along `resolved_root -> ... -> candidate`, or `None`."""
    if not candidate.is_relative_to(resolved_root):
        return None
    cur = resolved_root
    for part in candidate.relative_to(resolved_root).parts:
        cur = cur / part
        if cur.is_symlink():
            return cur
    return None


def _normalize_dirty_paths(
    resolved_root: Path,
    dirty_paths: Iterable[Path | str],
) -> tuple[set[Path], set[Path]]:
    """Return `(affected_topic_dirs, normalized_dirty_paths)` strictly inside `resolved_root`."""
    affected_dirs: set[Path] = set()
    normalized_targets: set[Path] = set()
    for raw in dirty_paths:
        candidate = _lexical_path_under_root(Path(raw), resolved_root)
        if candidate is None:
            continue
        normalized_targets.add(candidate)
        if candidate == resolved_root:
            affected_dirs.add(resolved_root)
            continue
        if _find_symlink_component(candidate, resolved_root) is not None:
            walk = candidate.parent
            while walk.is_relative_to(resolved_root):
                if _find_symlink_component(walk, resolved_root) is None:
                    affected_dirs.add(walk)
                if walk == resolved_root:
                    break
                walk = walk.parent
            continue
        owner_card = find_enclosing_companion_card(candidate, resolved_root)
        if owner_card is not None:
            cur = _card_topic_dir(owner_card, resolved_root)
        elif candidate.is_dir() and not candidate.is_symlink():
            if candidate.parent != resolved_root and _bundle_card_path(candidate) is not None:
                cur = candidate.parent
            else:
                cur = candidate
        elif _is_bundle_card_path(candidate, resolved_root):
            cur = candidate.parent.parent
        else:
            cur = candidate.parent
        walk = cur
        while walk.is_relative_to(resolved_root):
            affected_dirs.add(walk)
            if walk == resolved_root:
                break
            walk = walk.parent
    return affected_dirs, normalized_targets


def _render_and_write_dir_index(
    directory: Path,
    *,
    is_root: bool,
    subdir_summaries: Sequence[_DirIndexSummary],
    direct_cards: Sequence[tuple[str, str, str]],
    leading_comment: str,
    heading: str,
    lead_line: str,
    has_cjk: bool,
) -> _DirIndexSummary:
    """Atomically write `directory/index.md` listing direct subdirs and direct cards."""
    lines: list[str] = [leading_comment, ""] if leading_comment else []
    lines.append(f"# {heading}")
    if lead_line:
        lines.extend(("", lead_line))
    if subdir_summaries or direct_cards:
        lines.append("")
    for sub in subdir_summaries:
        count_label = (
            f"{sub.card_count} 张卡"
            if has_cjk
            else ("1 card" if sub.card_count == 1 else f"{sub.card_count} cards")
        )
        lines.append(
            f"- [{sub.heading}]({sub.slug}/{INDEX_FILENAME}) ({count_label})"
            f"{f': {sub.overview}' if sub.overview else ''}"
        )
    lines.extend(
        f"- [{art_title}]({filename}){f': {art_summary}' if art_summary else ''}"
        for filename, art_title, art_summary in direct_cards
    )
    index_path = directory / INDEX_FILENAME
    write_private_text(
        index_path,
        "\n".join(lines).rstrip() + "\n",
        dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
    )
    with suppress(OSError):
        index_path.chmod(0o644)

    total_cards = sum(sub.card_count for sub in subdir_summaries) + len(direct_cards)
    overview = lead_line or _synthesize_directory_overview(subdir_summaries, direct_cards)
    return _DirIndexSummary(
        slug="" if is_root else directory.name,
        heading=heading,
        card_count=total_cards,
        overview=overview,
        has_cjk=has_cjk,
    )


def _rebuild_single_dir(
    directory: Path,
    *,
    resolved_root: Path,
    is_root: bool,
    title_override: str | None = None,
    leading_comment_fallback: str = "",
    parent_heading_hint: str | None = None,
    parent_overview_hint: str = "",
    legacy_cat_titles: Mapping[str, str] | None = None,
    rebuilt_summaries: Mapping[Path, _DirIndexSummary | None] | None = None,
) -> _DirIndexSummary | None:
    """Build `directory/index.md` using either full recursion or $O(1)$ cached sibling reuse."""
    if not directory.is_dir() or directory.is_symlink():
        return None
    dir_index = directory / INDEX_FILENAME
    existing_comment, existing_heading, existing_lead, existing_subdirs, existing_legacy_cats = (
        _read_existing_dir_index_metadata(dir_index)
    )
    eff_comment = existing_comment or leading_comment_fallback
    merged_legacy_cats = dict(legacy_cat_titles or {})
    merged_legacy_cats.update(existing_legacy_cats)

    card_items, topic_subdirs = _scan_dir_direct(directory, is_root=is_root)
    subdir_summaries: list[_DirIndexSummary] = []
    empty_subdirs: list[Path] = []
    for sub_dir in topic_subdirs:
        if rebuilt_summaries is not None:
            if sub_dir in rebuilt_summaries:
                if (sub_sum := rebuilt_summaries[sub_dir]) is not None:
                    subdir_summaries.append(sub_sum)
                else:
                    empty_subdirs.append(sub_dir)
                continue
            cached = existing_subdirs.get(sub_dir.name)
            sub_idx = sub_dir / INDEX_FILENAME
            if (
                cached is not None
                and cached[1] is not None
                and sub_idx.is_file()
                and not sub_idx.is_symlink()
            ):
                s_title, s_count, s_overview = cached
                assert s_count is not None
                subdir_summaries.append(
                    _DirIndexSummary(
                        slug=sub_dir.name,
                        heading=s_title,
                        card_count=s_count,
                        overview=s_overview,
                        has_cjk=contains_cjk(s_title) or contains_cjk(s_overview),
                    )
                )
                continue

        sub_hint_title, _, sub_hint_overview = existing_subdirs.get(sub_dir.name, (None, None, ""))
        if not sub_hint_title and merged_legacy_cats:
            rel_sub = sub_dir.relative_to(resolved_root).as_posix()
            sub_hint_title = merged_legacy_cats.get(rel_sub)
        sub_summary = _rebuild_single_dir(
            sub_dir,
            resolved_root=resolved_root,
            is_root=False,
            leading_comment_fallback=eff_comment,
            parent_heading_hint=sub_hint_title,
            parent_overview_hint=sub_hint_overview,
            legacy_cat_titles=merged_legacy_cats,
            rebuilt_summaries=None,
        )
        if sub_summary is not None:
            subdir_summaries.append(sub_summary)
        else:
            empty_subdirs.append(sub_dir)

    direct_cards: list[tuple[str, str, str]] = []
    dir_has_cjk = any(s.has_cjk for s in subdir_summaries)
    if not is_root and card_items:
        rel_cat = directory.relative_to(resolved_root).as_posix()
        for rel_link, md_file, _ in card_items:
            _validate_category_and_slug(rel_cat, md_file.stem, root=resolved_root)
            art_title, art_summary = validate_knowledge_markdown(
                md_file.read_text(encoding="utf-8"),
                source_label=str(md_file),
            )
            if contains_cjk(art_title) or contains_cjk(art_summary):
                dir_has_cjk = True
            direct_cards.append((rel_link, art_title, art_summary))

    if not is_root and not subdir_summaries and not direct_cards:
        for empty_sub in empty_subdirs:
            _prune_empty_index_dir(empty_sub)
        return None

    if is_root:
        heading = (
            title_override.strip()
            if title_override and title_override.strip()
            else (existing_heading or ("知识索引" if dir_has_cjk else "Knowledge Index"))
        )
    else:
        heading = existing_heading or parent_heading_hint or _humanize_category_slug(directory.name)
    if contains_cjk(heading):
        dir_has_cjk = True

    summary = _render_and_write_dir_index(
        directory,
        is_root=is_root,
        subdir_summaries=subdir_summaries,
        direct_cards=direct_cards,
        leading_comment=eff_comment,
        heading=heading,
        lead_line=existing_lead,
        has_cjk=dir_has_cjk,
    )
    # Only prune empty child directories after parent `index.md` no longer references them.
    for empty_sub in empty_subdirs:
        _prune_empty_index_dir(empty_sub)
    if not is_root and not existing_lead and parent_overview_hint and not direct_cards:
        return _DirIndexSummary(
            slug=summary.slug,
            heading=summary.heading,
            card_count=summary.card_count,
            overview=parent_overview_hint,
            has_cjk=summary.has_cjk,
        )
    return summary


def _prune_empty_index_dir(directory: Path) -> None:
    """Remove an empty topic directory's stale `index.md` and directory after parent unlinks it."""
    if directory.is_symlink() or not directory.is_dir():
        return
    dir_index = directory / INDEX_FILENAME
    if dir_index.is_file() and not dir_index.is_symlink():
        dir_index.unlink(missing_ok=True)
    with suppress(OSError):
        if not any(directory.iterdir()):
            directory.rmdir()


def _knowledge_index_lock_path(resolved_root: Path) -> Path:
    """Return a deterministic cross-process lock path strictly outside `resolved_root`."""
    digest = hashlib.sha256(str(resolved_root).encode("utf-8")).hexdigest()[:24]
    xdg_cache = os.environ.get("XDG_CACHE_HOME", "").strip()
    if xdg_cache:
        cache_base = Path(xdg_cache).expanduser()
    elif os.name == "nt":
        local_app = os.environ.get("LOCALAPPDATA", "").strip()
        cache_base = Path(local_app) / "cache" if local_app else Path.home() / ".cache"
    else:
        cache_base = Path.home() / ".cache"
    return (cache_base / "forersi" / "knowledge-locks" / f"{digest}.lock").resolve()


def rebuild_knowledge_index(
    root: Path,
    *,
    title: str | None = None,
    dirty_paths: Iterable[Path | str] | None = None,
) -> Path:
    """Build compact per-directory recursive `index.md` files (full or $O(\\text{depth})$ incremental).

    Serialized across processes and threads via an external `exclusive_file_lock` (strictly
    outside `root` so knowledge Git trees and `validate_knowledge_tree()` stay spotless), with
    every `index.md` published atomically via `write_private_text` (`replace_path`).

    When `dirty_paths` is supplied and `<root>/index.md` already exists, only the touched
    directories and their ancestor chain up to `root` are rebuilt, reusing untouched sibling
    subdirectories' cached `(title, card_count, overview)` entries directly from each parent
    `index.md` in $O(1)$.
    """
    expanded_root = root.expanduser()
    if expanded_root.is_symlink():
        raise ValueError(f"Knowledge root {expanded_root} must not be a symlink.")
    resolved_root = expanded_root.resolve()
    resolved_root.mkdir(mode=0o755, parents=True, exist_ok=True)
    index_path = resolved_root / INDEX_FILENAME
    lock_path = _knowledge_index_lock_path(resolved_root)

    with exclusive_file_lock(lock_path, dir_mode=AGENT_ACCESSIBLE_DIR_MODE):
        root_comment, existing_top_title, _, _, _ = _read_existing_dir_index_metadata(index_path)

        if is_multi_package_collection_dir(resolved_root):
            return _rebuild_multi_package_collection_index(
                resolved_root,
                title=title,
                leading_comment=root_comment,
                existing_top_title=existing_top_title,
            )

        if dirty_paths is None or not index_path.is_file() or index_path.is_symlink():
            _rebuild_single_dir(
                resolved_root,
                resolved_root=resolved_root,
                is_root=True,
                title_override=title,
                leading_comment_fallback=root_comment,
            )
            return index_path

        affected_dirs, _ = _normalize_dirty_paths(resolved_root, dirty_paths)
        if not affected_dirs:
            return index_path

        rebuilt_summaries: dict[Path, _DirIndexSummary | None] = {}
        for directory in sorted(affected_dirs, key=lambda p: (-len(p.parts), str(p))):
            is_root = directory == resolved_root
            parent_hint_title: str | None = None
            parent_hint_overview = ""
            if not is_root:
                _, _, _, p_subdirs, _ = _read_existing_dir_index_metadata(
                    directory.parent / INDEX_FILENAME
                )
                parent_hint_title, _, parent_hint_overview = p_subdirs.get(
                    directory.name, (None, None, "")
                )
            rebuilt_summaries[directory] = _rebuild_single_dir(
                directory,
                resolved_root=resolved_root,
                is_root=is_root,
                title_override=title if is_root else None,
                leading_comment_fallback=root_comment,
                parent_heading_hint=parent_hint_title,
                parent_overview_hint=parent_hint_overview,
                rebuilt_summaries=rebuilt_summaries,
            )
        return index_path


def locate_public_knowledge_anchor(root: Path) -> tuple[Path, tuple[str, ...]] | None:
    """Return `(enclosing_base, rel_package_parts)` when `root` sits under a public `knowledge/` tree."""
    resolved = Path(root).expanduser().resolve()
    with suppress(ImportError, OSError):
        from forersi.config import user_config_dir

        user_kb_root = (user_config_dir() / KNOWLEDGE_DIR_NAME).resolve()
        if resolved == user_kb_root or resolved.is_relative_to(user_kb_root):
            return None

    parts = resolved.parts
    for idx in range(len(parts) - 1):
        if (parts[idx], parts[idx + 1]) in (
            ("local", KNOWLEDGE_DIR_NAME),
            ("runtime", KNOWLEDGE_DIR_NAME),
            ("outputs", KNOWLEDGE_DIR_NAME),
        ):
            return None
    for idx in range(len(parts) - 1, -1, -1):
        if parts[idx] != KNOWLEDGE_DIR_NAME:
            continue
        if idx > 0 and parts[idx - 1] in ("local", "runtime", "outputs"):
            return None
        prefix_parts = parts[:idx]
        if "outputs" in prefix_parts or "remote_sessions" in prefix_parts:
            return None
        rel_parts = parts[idx + 1 :]
        if not rel_parts or any(
            seg in ("local", "runtime", "outputs", "templates") for seg in rel_parts
        ):
            return None
        base_dir = (Path(*prefix_parts) if prefix_parts else Path("/")).resolve()
        is_known_public_base = (
            (base_dir / ".git").exists()
            or (base_dir / "pyproject.toml").is_file()
            or (base_dir / "local").is_dir()
            or (base_dir / KNOWLEDGE_DIR_NAME / "README.md").is_file()
            or (base_dir.name == "forersi" and base_dir.parent.name == "share")
        )
        if not is_known_public_base:
            continue
        return (base_dir, tuple(rel_parts))
    return None


def infer_knowledge_tree_visibility(
    root: Path,
    *,
    source: Literal["session", "builtin"] = "builtin",
) -> Literal["public", "private", "session"]:
    """Classify a knowledge tree as `'public'`, `'private'`, or `'session'` for leak-guard checks."""
    if source == "session":
        return "session"
    resolved = Path(root).expanduser().resolve()
    parts = resolved.parts
    for idx in range(len(parts) - 1):
        pair = (parts[idx], parts[idx + 1])
        if pair == ("local", KNOWLEDGE_DIR_NAME):
            return "private"
        if pair == ("runtime", KNOWLEDGE_DIR_NAME):
            _, snap_origin, _ = read_snapshot_package_provenance(resolved)
            if snap_origin in ("local", "user"):
                return "private"
            return "public" if snap_origin in ("project", "builtin") else "session"
        if pair == ("outputs", KNOWLEDGE_DIR_NAME):
            return "session"
    with suppress(ImportError, OSError):
        from forersi.config import user_config_dir

        user_kb_root = (user_config_dir() / KNOWLEDGE_DIR_NAME).resolve()
        if resolved == user_kb_root or resolved.is_relative_to(user_kb_root):
            return "private"
    if locate_public_knowledge_anchor(resolved) is not None:
        return "public"
    if resolved.name == KNOWLEDGE_DIR_NAME:
        if (
            (resolved.parent / "workflow.py").is_file()
            and "outputs" not in parts
            and "local" not in parts
        ):
            return "public"
        return "session"
    return "private"


def is_companion_overlay_only_dir(directory: Path) -> bool:
    """Return `True` when `directory` is a non-symlink companion overlay tree with zero `index.md` files."""
    with suppress(OSError):
        if (
            directory.is_symlink()
            or not directory.is_dir()
            or directory.parent.name == "templates"
            or (directory / INDEX_FILENAME).exists()
            or (directory / INDEX_FILENAME).is_symlink()
        ):
            return False
        stack = [directory.resolve()]
        while stack:
            current = stack.pop()
            for child in current.iterdir():
                if (
                    child.name.startswith(".")
                    or child.name in IGNORED_KNOWLEDGE_ASSET_NAMES
                    or child.name in ("templates", "node_modules")
                    or child.is_symlink()
                    or not child.is_dir()
                ):
                    continue
                if (child / INDEX_FILENAME).exists() or (child / INDEX_FILENAME).is_symlink():
                    return False
                stack.append(child)
        return True
    return False


def resolve_sibling_local_overlay_path(package_root: Path) -> Path | None:
    """Return `<base>/local/knowledge/[<group>/]<pkg>` candidate path for a writable public package."""
    anchor = locate_public_knowledge_anchor(package_root)
    if anchor is None:
        return None
    base_dir, rel_parts = anchor
    if base_dir.name == "forersi" and base_dir.parent.name == "share":
        return None
    return base_dir / "local" / KNOWLEDGE_DIR_NAME / Path(*rel_parts)


def resolve_sibling_local_overlay_dir(package_root: Path) -> Path | None:
    """Return `<base>/local/knowledge/[<group>/]<pkg>` when present on disk as a pure companion overlay."""
    candidate = resolve_sibling_local_overlay_path(package_root)
    if candidate is not None and is_companion_overlay_only_dir(candidate):
        return candidate.resolve()
    return None


def _build_overlay_prefix_sets(
    valid_pairs: set[tuple[str, str]],
) -> tuple[set[str], set[str]]:
    """Return `(valid_card_dirs, valid_intermediate_dirs)` as POSIX relative paths."""
    valid_card_dirs = {f"{cat}/{slug}".strip("/") for cat, slug in valid_pairs}
    valid_prefixes: set[str] = set()
    for card_rel in valid_card_dirs:
        parts = card_rel.split("/")
        for depth in range(1, len(parts)):
            valid_prefixes.add("/".join(parts[:depth]))
    return valid_card_dirs, valid_prefixes


def prune_orphan_companion_overlays(
    overlay_root: Path,
    valid_pairs: set[tuple[str, str]],
) -> bool:
    """Remove `<dir/...>/<slug>/` overlay folders not in `valid_pairs` (or empty); return `True` if files remain."""
    if overlay_root.is_symlink() or not overlay_root.is_dir():
        return False
    resolved_overlay = overlay_root.resolve()
    valid_card_dirs, valid_prefixes = _build_overlay_prefix_sets(valid_pairs)

    def _prune_dir(current: Path, rel_prefix: str) -> bool:
        has_files = False
        for child in list(current.iterdir()):
            if child.name in IGNORED_KNOWLEDGE_ASSET_NAMES or child.name.startswith("."):
                continue
            if child.is_symlink() or not child.is_dir():
                continue
            rel = f"{rel_prefix}/{child.name}" if rel_prefix else child.name
            if rel in valid_card_dirs:
                if any(
                    p.is_file()
                    and not p.is_symlink()
                    and not _is_ignored_asset_parts(p.relative_to(child).parts)
                    for p in _iter_tree_paths(child)
                ):
                    has_files = True
                else:
                    remove_directory_tree(child, ignore_errors=True)
            elif rel in valid_prefixes:
                if _prune_dir(child, rel):
                    has_files = True
                else:
                    with suppress(OSError):
                        if not any(child.iterdir()):
                            child.rmdir()
            else:
                remove_directory_tree(child, ignore_errors=True)
        return has_files

    return _prune_dir(resolved_overlay, "")


def validate_companion_overlay_tree(
    overlay_root: Path,
    *,
    base_package_root: Path,
    allow_orphans: bool = False,
) -> dict[str, tuple[Path, ...]]:
    """Validate a zero-fork `local/knowledge/<pkg>/<dir/...>/<slug>/` companion overlay against `base_package_root`."""
    candidate_overlay = Path(overlay_root)
    if candidate_overlay.is_symlink():
        raise ValueError(f"Local companion overlay {candidate_overlay} must not be a symlink.")
    resolved_overlay = candidate_overlay.resolve(strict=True)
    if not resolved_overlay.is_dir():
        raise ValueError(f"Local companion overlay {resolved_overlay} is not a directory.")
    if (resolved_overlay / INDEX_FILENAME).exists():
        raise ValueError(
            f"Overlay directory {resolved_overlay} contains `{INDEX_FILENAME}`; remove it for a "
            f"companion-only overlay on `{base_package_root}`."
        )

    base_entries = validate_knowledge_tree(base_package_root, source="builtin")
    valid_pairs = {(e.category, e.slug) for e in base_entries}
    bundle_card_filenames = {
        f"{e.category}/{e.slug}".strip("/"): e.path.name for e in base_entries if e.is_bundle
    }
    valid_card_dirs, valid_prefixes = _build_overlay_prefix_sets(valid_pairs)
    overlay_files_by_card: dict[str, tuple[Path, ...]] = {}

    def _walk_overlay(current: Path, rel_prefix: str) -> None:
        for child in sorted(current.iterdir(), key=lambda p: p.name):
            if child.name in IGNORED_KNOWLEDGE_ASSET_NAMES or child.name.startswith("."):
                continue
            if child.is_symlink() or not child.is_dir():
                raise ValueError(
                    f"Invalid entry {child} in companion overlay {resolved_overlay}; place "
                    "private companion files inside `<category>/<slug>/`."
                )
            rel = f"{rel_prefix}/{child.name}" if rel_prefix else child.name
            if rel in valid_card_dirs:
                validated_files = _validate_entry_assets_directory(child)
                if (bundle_fname := bundle_card_filenames.get(rel)) is not None:
                    for asset_file in validated_files:
                        if asset_file.parent == child.resolve() and asset_file.name == bundle_fname:
                            raise ValueError(
                                f"Local companion overlay file {asset_file} collides with public "
                                f"bundle card `{bundle_fname}`; use a distinct companion filename."
                            )
                overlay_files_by_card[rel] = tuple(validated_files)
            elif rel in valid_prefixes:
                _walk_overlay(child, rel)
            elif not allow_orphans:
                raise ValueError(
                    f"Local overlay `{rel}/` under {resolved_overlay} "
                    f"has no matching indexed card in `{base_package_root}`."
                )

    _walk_overlay(resolved_overlay, "")
    return overlay_files_by_card


def _validate_single_dir_index_strict(
    directory: Path,
    *,
    resolved_root: Path,
) -> tuple[str, set[str], dict[str, tuple[str, str]]]:
    """Validate one directory's `index.md` and direct entries without recursing into sibling subdirs."""
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError(f"Knowledge directory {directory} must be a non-symlink directory.")
    resolved_dir = directory.resolve(strict=True)
    if not resolved_dir.is_relative_to(resolved_root):
        raise ValueError(f"Knowledge directory {directory} escapes {resolved_root}.")
    idx_path = resolved_dir / INDEX_FILENAME
    if idx_path.is_symlink() or not idx_path.is_file():
        raise ValueError(f"Missing required knowledge index {idx_path}.")
    resolved_idx = idx_path.resolve(strict=True)
    if not resolved_idx.is_relative_to(resolved_root):
        raise ValueError(f"Knowledge index {idx_path} escapes {resolved_root}.")

    raw_index = _HTML_COMMENT_RE.sub("", resolved_idx.read_text(encoding="utf-8").lstrip("\ufeff"))
    top_heading: str | None = None
    indexed_subdirs: set[str] = set()
    indexed_cards: dict[str, tuple[str, str]] = {}
    is_root = resolved_dir == resolved_root

    for line_no, raw_line in enumerate(raw_index.splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped:
            continue
        if top_heading is None:
            m_top = _INDEX_TOP_HEADING_RE.match(raw_line)
            if m_top is None or raw_line.startswith("## "):
                raise ValueError(
                    f"{resolved_idx}:{line_no}: start index.md with a top-level `# <Title>` heading."
                )
            top_heading = m_top.group(1).strip()
            continue
        if m_hier := _HIERARCHICAL_INDEX_BULLET_RE.match(raw_line):
            _, rel_sub_idx, _, _ = m_hier.groups()
            sub_slug = rel_sub_idx.split("/", 1)[0]
            if not _SLUG_SEGMENT_RE.match(sub_slug):
                raise ValueError(
                    f"{resolved_idx}:{line_no}: invalid directory segment `{sub_slug}`."
                )
            if sub_slug in indexed_subdirs:
                raise ValueError(
                    f"{resolved_idx}:{line_no}: duplicate directory entry `{sub_slug}`."
                )
            sub_idx = resolved_dir / sub_slug / INDEX_FILENAME
            if sub_idx.is_symlink() or not sub_idx.is_file():
                raise ValueError(
                    f"{resolved_idx}:{line_no}: indexed directory `{rel_sub_idx}` does not exist."
                )
            if not sub_idx.resolve(strict=True).is_relative_to(resolved_root):
                raise ValueError(
                    f"{resolved_idx}:{line_no}: directory index `{rel_sub_idx}` escapes `{resolved_root}`."
                )
            indexed_subdirs.add(sub_slug)
            continue
        if m_bundle := _BUNDLE_INDEX_BULLET_RE.match(raw_line):
            c_title, dir_slug, fname, c_sum = m_bundle.groups()
            if fname != INDEX_FILENAME and dir_slug == fname.removesuffix(".md"):
                if is_root:
                    raise ValueError(
                        f"{resolved_idx}:{line_no}: place articles inside a category directory, not at package root."
                    )
                rel_key = f"{dir_slug}/{fname}"
                if rel_key in indexed_cards or fname in indexed_cards:
                    raise ValueError(
                        f"{resolved_idx}:{line_no}: duplicate index entry `{rel_key}`."
                    )
                bundle_dir = resolved_dir / dir_slug
                card_path = bundle_dir / fname
                if bundle_dir.is_symlink() or card_path.is_symlink() or not card_path.is_file():
                    raise ValueError(
                        f"{resolved_idx}:{line_no}: indexed bundle article `{rel_key}` does not exist as a regular file."
                    )
                if not card_path.resolve(strict=True).is_relative_to(resolved_root):
                    raise ValueError(
                        f"{resolved_idx}:{line_no}: indexed article `{rel_key}` escapes `{resolved_root}`."
                    )
                if (bundle_dir / INDEX_FILENAME).exists() or (
                    bundle_dir / INDEX_FILENAME
                ).is_symlink():
                    raise ValueError(
                        f"{resolved_idx}:{line_no}: card bundle directory `{bundle_dir}` must not contain `{INDEX_FILENAME}`."
                    )
                indexed_cards[rel_key] = (c_title.strip(), (c_sum or "").strip())
                continue
        if m_card := _CATEGORY_INDEX_BULLET_RE.match(raw_line):
            c_title, fname, c_sum = m_card.groups()
            if is_root:
                raise ValueError(
                    f"{resolved_idx}:{line_no}: place articles inside a category directory, not at package root."
                )
            stem = fname.removesuffix(".md")
            if fname in indexed_cards or f"{stem}/{fname}" in indexed_cards:
                raise ValueError(f"{resolved_idx}:{line_no}: duplicate index entry `{fname}`.")
            card_path = resolved_dir / fname
            if card_path.is_symlink() or not card_path.is_file():
                raise ValueError(
                    f"{resolved_idx}:{line_no}: indexed article `{fname}` does not exist as a regular file."
                )
            if not card_path.resolve(strict=True).is_relative_to(resolved_root):
                raise ValueError(
                    f"{resolved_idx}:{line_no}: indexed article `{fname}` escapes `{resolved_root}`."
                )
            indexed_cards[fname] = (c_title.strip(), (c_sum or "").strip())

    if top_heading is None:
        raise ValueError(f"{resolved_idx} is empty; include a top-level `# <Title>` heading.")

    single_stems = {k.removesuffix(".md") for k in indexed_cards if "/" not in k}
    bundle_stems = {k.split("/", 1)[0] for k in indexed_cards if "/" in k}
    card_stems = single_stems | bundle_stems
    with os.scandir(resolved_dir) as it:
        for entry in it:
            name = entry.name
            if name in IGNORED_KNOWLEDGE_ASSET_NAMES or name.endswith((".pyc", ".pyo")):
                continue
            cand = Path(entry.path)
            if entry.is_symlink():
                raise ValueError(f"Symlink {cand} is not permitted inside {resolved_root}.")
            if name == INDEX_FILENAME:
                continue
            if entry.is_dir(follow_symlinks=False):
                if name in indexed_subdirs or name in card_stems:
                    if name in single_stems and _bundle_card_path(cand) is not None:
                        raise ValueError(
                            f"Ambiguous dual card layout for `{name}` in {resolved_dir}: "
                            f"both `{name}.md` and `{name}/{name}.md` exist."
                        )
                    continue
                raise ValueError(
                    f"Orphan directory {cand} under {resolved_root}; companion or bundle directories "
                    "must match an indexed `<category>/<slug>.md` or `<category>/<slug>/<slug>.md` article."
                )
            if name not in indexed_cards:
                raise ValueError(
                    f"Unindexed file {cand} under {resolved_root}; rebuild `{INDEX_FILENAME}` or place "
                    "companion files inside a `<category>/<slug>/` card bundle."
                )
    return top_heading, indexed_subdirs, indexed_cards


def validate_knowledge_tree(
    root: Path,
    *,
    source: Literal["session", "builtin"] = "builtin",
    visibility: _KnowledgeTreeVisibility = "auto",
    dirty_paths: Iterable[Path | str] | None = None,
) -> list[KnowledgeEntry]:
    """Validate path safety and link existence across a recursive (or legacy flat) knowledge tree.

    When `dirty_paths` is supplied, validates only the affected directories along each dirty path's
    ancestor chain and the dirty cards/companions themselves in $O(\\text{depth} + |\\text{dirty}|)$.
    """
    candidate_root = Path(root)
    if candidate_root.is_symlink():
        raise ValueError(f"Knowledge root {candidate_root} must not be a symlink.")
    resolved_root = candidate_root.resolve(strict=True)
    if not resolved_root.is_dir():
        raise ValueError(f"Knowledge root {resolved_root} is not a directory.")

    index_path = resolved_root / INDEX_FILENAME
    if index_path.is_symlink() or not index_path.is_file():
        raise ValueError(f"Missing required knowledge index {index_path}.")

    manifest_name, manifest_origin, manifest_overlays = (
        read_snapshot_package_provenance(resolved_root)
        if source == "builtin"
        else (None, None, frozenset())
    )
    effective_visibility = (
        infer_knowledge_tree_visibility(resolved_root, source=source)
        if visibility == "auto"
        else visibility
    )
    pkg_origin: _KnowledgePackageOrigin = (
        manifest_origin
        if manifest_origin is not None
        else (
            "session"
            if effective_visibility == "session"
            else ("local" if effective_visibility == "private" else "builtin")
        )
    )
    pkg_name = (manifest_name or resolved_root.name) if source == "builtin" else ""

    if dirty_paths is not None:
        raw_root_index = _HTML_COMMENT_RE.sub(
            "",
            index_path.read_text(encoding="utf-8").lstrip("\ufeff"),
        )
        is_legacy_flat = any(
            _LEGACY_FLAT_BULLET_RE.match(raw_line) for raw_line in raw_root_index.splitlines()
        )
        if not is_legacy_flat:
            affected_dirs, normalized_dirty = _normalize_dirty_paths(resolved_root, dirty_paths)
            affected_dirs.add(resolved_root)
            dir_headings: dict[Path, str] = {}
            dir_cards: dict[Path, dict[str, tuple[str, str]]] = {}
            for directory in sorted(affected_dirs, key=lambda p: (len(p.parts), str(p))):
                if not directory.exists():
                    continue
                heading, _, indexed_cards = _validate_single_dir_index_strict(
                    directory,
                    resolved_root=resolved_root,
                )
                dir_headings[directory] = heading
                dir_cards[directory] = indexed_cards

            dirty_cards: set[Path] = set()
            deleted_rels: set[str] = set()
            for cand in normalized_dirty:
                if (sym := _find_symlink_component(cand, resolved_root)) is not None:
                    raise ValueError(f"Symlink {sym} is not permitted inside {resolved_root}.")
                owner_card = find_enclosing_companion_card(cand, resolved_root)
                if owner_card is not None:
                    dirty_cards.add(owner_card)
                    if not cand.exists():
                        rel = cand.relative_to(resolved_root).as_posix()
                        if not _is_auto_index_rel(rel):
                            deleted_rels.add(rel)
                    continue
                if not cand.exists():
                    rel = cand.relative_to(resolved_root).as_posix()
                    if rel and rel != "." and not _is_auto_index_rel(rel):
                        deleted_rels.add(rel)
                    continue
                if cand.is_dir():
                    for walk_root_str, walk_dirs, walk_files in os.walk(cand, followlinks=False):
                        walk_root = Path(walk_root_str)
                        walk_dirs[:] = [
                            d
                            for d in sorted(walk_dirs)
                            if d not in IGNORED_KNOWLEDGE_ASSET_NAMES
                            and not (walk_root / d).is_symlink()
                        ]
                        for fname in sorted(walk_files):
                            if not fname.endswith(".md") or fname == INDEX_FILENAME:
                                continue
                            child_path = walk_root / fname
                            if child_path.is_symlink():
                                raise ValueError(
                                    f"Symlink {child_path} is not permitted inside {resolved_root}."
                                )
                            enclosing_card = find_enclosing_companion_card(
                                child_path,
                                resolved_root,
                            )
                            if enclosing_card is not None:
                                dirty_cards.add(enclosing_card)
                            elif child_path.is_file():
                                dirty_cards.add(child_path.resolve(strict=True))
                elif cand.is_file() and cand.suffix == ".md" and cand.name != INDEX_FILENAME:
                    dirty_cards.add(cand.resolve(strict=True))

            validated_entries: list[KnowledgeEntry] = []
            for card_path in sorted(dirty_cards):
                if card_path.is_symlink() or not card_path.is_file():
                    continue
                is_bundle = _is_bundle_card_path(card_path, resolved_root)
                topic_dir = card_path.parent.parent if is_bundle else card_path.parent
                rel_dir = topic_dir.relative_to(resolved_root).as_posix()
                slug = card_path.stem
                _validate_category_and_slug(rel_dir, slug, root=resolved_root)
                raw_article = card_path.read_text(encoding="utf-8")
                actual_title, extracted_summary = validate_knowledge_markdown(
                    raw_article,
                    source_label=str(card_path),
                )
                _validate_article_relative_links(
                    card_path, raw_article, resolved_root=resolved_root
                )
                if effective_visibility == "public":
                    _validate_public_no_local_path_leaks(card_path, raw_article)
                assets_dir = card_path.parent if is_bundle else card_path.with_suffix("")
                validated_assets = _validate_entry_assets_directory(
                    assets_dir,
                    main_article_path=card_path if is_bundle else None,
                )
                if effective_visibility == "public":
                    for asset_path in validated_assets:
                        if (
                            asset_path.relative_to(resolved_root).as_posix()
                            not in manifest_overlays
                        ):
                            _validate_public_companion_file_no_leaks(asset_path)
                card_prefix = f"{rel_dir}/{slug}/"
                card_overlay_rels = frozenset(
                    ov[len(card_prefix) :] for ov in manifest_overlays if ov.startswith(card_prefix)
                )
                card_key_in_dir = f"{slug}/{card_path.name}" if is_bundle else card_path.name
                indexed_meta = dir_cards.get(topic_dir, {}).get(card_key_in_dir)
                raw_summary = indexed_meta[1] if indexed_meta is not None else ""
                cat_title = dir_headings.get(topic_dir) or _humanize_category_slug(topic_dir.name)
                validated_entries.append(
                    KnowledgeEntry(
                        category=rel_dir,
                        category_title=cat_title,
                        slug=slug,
                        title=actual_title,
                        summary=" ".join(raw_summary.split()) or extracted_summary,
                        path=card_path,
                        source=source,
                        package_name=pkg_name,
                        package_origin=pkg_origin,
                        companion_assets=_collect_companion_assets(
                            article_path=card_path,
                            containment_root=resolved_root,
                            source=source,
                            package_origin=pkg_origin,
                            overlay_assets_directory=None,
                            local_overlay_relpaths=card_overlay_rels,
                            is_bundle=is_bundle,
                        ),
                        is_bundle=is_bundle,
                    )
                )

            if deleted_rels:
                _validate_reverse_links_for_deletions(
                    resolved_root,
                    deleted_rels,
                    already_validated=dirty_cards,
                )
            return validated_entries

    allowed_index_files: set[Path] = {index_path.resolve(strict=True)}
    entries: list[KnowledgeEntry] = []
    seen_relpaths: set[str] = set()
    seen_card_keys: set[tuple[str, str]] = set()
    article_texts: list[tuple[Path, str]] = []

    for cat, cat_title, card_rel_in_dir, _, raw_summary, src_idx, line_no in _iter_index_rows(
        resolved_root,
        strict=True,
        allowed_index_files=allowed_index_files,
    ):
        is_bundle = "/" in card_rel_in_dir
        slug = (
            card_rel_in_dir.split("/", 1)[0] if is_bundle else card_rel_in_dir.removesuffix(".md")
        )
        rel_posix = f"{cat}/{card_rel_in_dir}"
        if rel_posix in seen_relpaths or (cat, slug) in seen_card_keys:
            raise ValueError(f"{src_idx}:{line_no}: duplicate index entry {rel_posix!r}.")
        _validate_category_and_slug(cat, slug, root=resolved_root)
        target_path = resolved_root / cat / card_rel_in_dir
        if target_path.is_symlink() or not target_path.is_file():
            raise ValueError(
                f"{src_idx}:{line_no}: indexed article `{rel_posix}` does not exist as a regular file."
            )
        resolved_article = target_path.resolve(strict=True)
        if not resolved_article.is_relative_to(resolved_root):
            raise ValueError(
                f"{src_idx}:{line_no}: indexed article `{rel_posix}` escapes `{resolved_root}`."
            )
        raw_article = resolved_article.read_text(encoding="utf-8")
        actual_title, extracted_summary = validate_knowledge_markdown(
            raw_article,
            source_label=str(resolved_article),
        )
        seen_relpaths.add(rel_posix)
        seen_card_keys.add((cat, slug))
        article_texts.append((resolved_article, raw_article))
        card_prefix = f"{cat}/{slug}/"
        card_overlay_rels = frozenset(
            ov[len(card_prefix) :] for ov in manifest_overlays if ov.startswith(card_prefix)
        )
        entries.append(
            KnowledgeEntry(
                category=cat,
                category_title=cat_title or _humanize_category_slug(cat.rsplit("/", 1)[-1]),
                slug=slug,
                title=actual_title,
                summary=" ".join(raw_summary.split()) or extracted_summary,
                path=resolved_article,
                source=source,
                package_name=pkg_name,
                package_origin=pkg_origin,
                companion_assets=_collect_companion_assets(
                    article_path=resolved_article,
                    containment_root=resolved_root,
                    source=source,
                    package_origin=pkg_origin,
                    overlay_assets_directory=None,
                    local_overlay_relpaths=card_overlay_rels,
                    is_bundle=is_bundle,
                ),
                is_bundle=is_bundle,
            )
        )

    valid_asset_dirs: set[Path] = set()
    public_companion_files: list[Path] = []
    for entry in entries:
        validated_assets = _validate_entry_assets_directory(
            entry.assets_directory,
            main_article_path=entry.path if entry.is_bundle else None,
        )
        if entry.assets_directory.is_dir():
            valid_asset_dirs.add(entry.assets_directory.resolve(strict=True))
            if effective_visibility == "public":
                public_companion_files.extend(
                    f
                    for f in validated_assets
                    if f.relative_to(resolved_root).as_posix() not in manifest_overlays
                )

    valid_topic_dirs: set[Path] = {idx.parent for idx in allowed_index_files}
    for entry in entries:
        topic_dir = entry.path.parent.parent if entry.is_bundle else entry.path.parent
        cur = topic_dir.resolve(strict=True)
        while cur != resolved_root and cur.is_relative_to(resolved_root):
            valid_topic_dirs.add(cur)
            cur = cur.parent

    stack = [resolved_root]
    while stack:
        current = stack.pop()
        with os.scandir(current) as it:
            for dir_entry in it:
                name = dir_entry.name
                if name in IGNORED_KNOWLEDGE_ASSET_NAMES or name.endswith((".pyc", ".pyo")):
                    continue
                path = Path(dir_entry.path)
                if dir_entry.is_symlink():
                    raise ValueError(f"Symlink {path} is not permitted inside {resolved_root}.")
                resolved_candidate = path.resolve(strict=True)
                if not resolved_candidate.is_relative_to(resolved_root):
                    raise ValueError(f"Path {path} escapes knowledge root {resolved_root}.")
                if resolved_candidate in allowed_index_files:
                    continue
                if dir_entry.is_dir(follow_symlinks=False):
                    if resolved_candidate in valid_asset_dirs:
                        continue
                    if resolved_candidate not in valid_topic_dirs:
                        raise ValueError(
                            f"Orphan directory {path} under {resolved_root}; companion or bundle "
                            "directories must match an indexed `<category>/<slug>.md` or "
                            "`<category>/<slug>/<slug>.md` article."
                        )
                    stack.append(resolved_candidate)
                    continue
                if resolved_candidate.relative_to(resolved_root).as_posix() not in seen_relpaths:
                    raise ValueError(
                        f"Unindexed file {path} under {resolved_root}; rebuild `{INDEX_FILENAME}` or place "
                        "companion files inside a `<category>/<slug>/` card bundle."
                    )

    for article_path, raw_article in article_texts:
        _validate_article_relative_links(article_path, raw_article, resolved_root=resolved_root)
        if effective_visibility == "public":
            _validate_public_no_local_path_leaks(article_path, raw_article)
    if effective_visibility == "public":
        for asset_path in public_companion_files:
            _validate_public_companion_file_no_leaks(asset_path)

    return entries


def _validate_reverse_links_for_deletions(
    resolved_root: Path,
    deleted_rels: set[str],
    *,
    already_validated: set[Path],
) -> None:
    """Reject any surviving card that still links to a deleted or moved relative target."""
    needles: set[bytes] = set()
    for rel in deleted_rels:
        clean_rel = rel.strip("/")
        if not clean_rel:
            continue
        parts = clean_rel.split("/")
        base_name = parts[-1]
        if base_name:
            needles.add(base_name.encode("utf-8"))
            if base_name.endswith(".md"):
                needles.add(f"{base_name[:-3]}/".encode())
            else:
                needles.add(f"{base_name}/".encode())
        # Also catch surviving references to a removed parent topic's `index.md` or `<slug>/`.
        for segment in parts[:-1]:
            if segment:
                needles.add(f"{segment}/{INDEX_FILENAME}".encode())
                needles.add(f"{segment}/".encode())
    if not needles:
        return
    needle_tuple = tuple(needles)

    stack: list[tuple[str, bool]] = [(str(resolved_root), True)]
    while stack:
        cur_dir, is_root = stack.pop()
        md_paths: list[str] = []
        subdirs: list[tuple[str, str]] = []
        try:
            with os.scandir(cur_dir) as it:
                for entry in it:
                    name = entry.name
                    if name.startswith(".") or name in IGNORED_KNOWLEDGE_ASSET_NAMES:
                        continue
                    if entry.is_symlink():
                        continue
                    if entry.is_file(follow_symlinks=False):
                        if not is_root and name.endswith(".md") and name != INDEX_FILENAME:
                            md_paths.append(entry.path)
                    elif entry.is_dir(follow_symlinks=False):
                        subdirs.append((name, entry.path))
        except OSError:
            continue

        card_stems = {os.path.basename(p)[:-3] for p in md_paths}
        for name, sub_path in subdirs:
            if name in card_stems:
                continue
            if not is_root:
                bundle_card = _bundle_card_path(Path(sub_path))
                if bundle_card is not None:
                    md_paths.append(str(bundle_card))
                    continue
            stack.append((sub_path, False))

        for md_path_str in md_paths:
            card_p = Path(md_path_str)
            if card_p in already_validated:
                continue
            try:
                raw_bytes = card_p.read_bytes()
            except OSError:
                continue
            if any(needle in raw_bytes for needle in needle_tuple):
                _validate_article_relative_links(
                    card_p,
                    raw_bytes.decode("utf-8"),
                    resolved_root=resolved_root,
                )


def stat_knowledge_files(
    root: Path,
    *,
    reject_symlinks: bool = False,
) -> dict[str, tuple[int, int, int]]:
    """Collect lightweight `{rel_posix: (size_bytes, mtime_ns, inode)}` metadata via `os.scandir`."""
    stats: dict[str, tuple[int, int, int]] = {}
    base_path = root.expanduser()
    if base_path.is_symlink():
        if reject_symlinks:
            raise ValueError(f"Symlink {base_path} is not permitted inside knowledge root.")
        return stats
    if not base_path.is_dir():
        return stats
    resolved = base_path.resolve()
    stack: list[tuple[str, str]] = [(str(resolved), "")]
    while stack:
        cur_dir, rel_dir = stack.pop()
        try:
            with os.scandir(cur_dir) as it:
                for entry in it:
                    name = entry.name
                    if name in IGNORED_KNOWLEDGE_ASSET_NAMES or name.endswith((".pyc", ".pyo")):
                        continue
                    if entry.is_symlink():
                        if reject_symlinks:
                            raise ValueError(
                                f"Symlink {entry.path} is not permitted inside {resolved}."
                            )
                        continue
                    rel = f"{rel_dir}/{name}" if rel_dir else name
                    if entry.is_dir(follow_symlinks=False):
                        stack.append((entry.path, rel))
                    elif entry.is_file(follow_symlinks=False):
                        st = entry.stat(follow_symlinks=False)
                        stats[rel] = (st.st_size, st.st_mtime_ns, st.st_ino)
        except OSError:
            continue
    return stats


def snapshot_knowledge_files(root: Path) -> dict[str, bytes]:
    """Read `{rel_posix: raw_bytes}` across `root` in `<0.5ms`."""
    snapshot: dict[str, bytes] = {}
    base_path = root.expanduser()
    if not base_path.is_dir() or base_path.is_symlink():
        return snapshot
    resolved = base_path.resolve()
    for candidate in _iter_tree_paths(resolved):
        if (
            _is_ignored_asset_parts(candidate.relative_to(resolved).parts)
            or candidate.is_symlink()
            or not candidate.is_file()
        ):
            continue
        snapshot[candidate.relative_to(resolved).as_posix()] = candidate.read_bytes()
    return snapshot


def _restore_single_tree_files(
    target_root: Path,
    snapshot: Mapping[str, bytes],
) -> None:
    if target_root.is_symlink():
        target_root.unlink(missing_ok=True)
    if not snapshot:
        if target_root.is_file():
            target_root.unlink(missing_ok=True)
        elif target_root.is_dir():
            remove_directory_tree(target_root)
        return

    target_root.mkdir(mode=0o755, parents=True, exist_ok=True)
    resolved = target_root.resolve()
    for existing in reversed(_iter_tree_paths(resolved)):
        if existing == resolved:
            continue
        rel = existing.relative_to(resolved).as_posix()
        if existing.is_symlink() or (existing.is_file() and rel not in snapshot):
            existing.unlink(missing_ok=True)
    for rel_posix, payload in sorted(snapshot.items()):
        target = resolved / rel_posix
        target.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
        if not target.is_file() or target.read_bytes() != payload:
            write_private_bytes(target, payload)
            with suppress(OSError):
                target.chmod(0o644)
    for directory in sorted(
        (p for p in _iter_tree_paths(resolved) if p.is_dir() and not p.is_symlink()),
        key=lambda p: len(p.parts),
        reverse=True,
    ):
        with suppress(OSError):
            if not any(directory.iterdir()):
                directory.rmdir()


def restore_knowledge_files(root: Path, snapshot: Mapping[str, bytes]) -> None:
    """Losslessly restore `root` to `snapshot` in `<1ms`."""
    _restore_single_tree_files(Path(os.path.abspath(root.expanduser())), snapshot)


def _is_auto_index_rel(rel_posix: str) -> bool:
    return rel_posix == INDEX_FILENAME or rel_posix.endswith(f"/{INDEX_FILENAME}")


def _is_card_rel(rel_posix: str, all_paths: Mapping[str, object] | set[str]) -> bool:
    if not rel_posix.endswith(".md") or _is_auto_index_rel(rel_posix) or "/" not in rel_posix:
        return False
    parts = rel_posix.split("/")
    for depth in range(2, len(parts)):
        prefix = "/".join(parts[:depth])
        ancestor_card = f"{prefix}.md"
        if ancestor_card in all_paths:
            return False
        bundle_card = f"{prefix}/{parts[depth - 1]}.md"
        if (
            f"{prefix}/{INDEX_FILENAME}" not in all_paths
            and bundle_card in all_paths
            and bundle_card != rel_posix
        ):
            return False
    return True


def diff_knowledge_snapshots(
    before_files: Mapping[str, bytes],
    after_files: Mapping[str, bytes],
) -> KnowledgeTurnDiff:
    """Compute card counts, added/modified/removed paths, and `difflib` unified diff across snapshots."""
    added = tuple(
        sorted(k for k in after_files if k not in before_files and not _is_auto_index_rel(k))
    )
    removed = tuple(
        sorted(k for k in before_files if k not in after_files and not _is_auto_index_rel(k))
    )
    modified = tuple(
        sorted(
            k
            for k in after_files
            if k in before_files and not _is_auto_index_rel(k) and after_files[k] != before_files[k]
        )
    )
    diff_chunks: list[str] = []
    added_lines = 0
    removed_lines = 0
    for rel_key in sorted(
        k for k in (set(before_files) | set(after_files)) if not _is_auto_index_rel(k)
    ):
        old_b, new_b = before_files.get(rel_key), after_files.get(rel_key)
        if old_b == new_b:
            continue
        try:
            old_l = old_b.decode("utf-8").splitlines() if old_b is not None else []
            new_l = new_b.decode("utf-8").splitlines() if new_b is not None else []
        except UnicodeDecodeError:
            diff_chunks.append(
                f"Binary file {rel_key} changed ({len(old_b or b'')} -> {len(new_b or b'')} bytes)"
            )
            continue
        hunk = list(
            difflib.unified_diff(
                old_l,
                new_l,
                fromfile=f"a/{rel_key}" if old_b is not None else "/dev/null",
                tofile=f"b/{rel_key}" if new_b is not None else "/dev/null",
                lineterm="",
            )
        )
        added_lines += sum(1 for ln in hunk if ln.startswith("+") and not ln.startswith("+++"))
        removed_lines += sum(1 for ln in hunk if ln.startswith("-") and not ln.startswith("---"))
        if hunk:
            diff_chunks.append("\n".join(hunk))

    return KnowledgeTurnDiff(
        added=added,
        modified=modified,
        removed=removed,
        cards_before=sum(1 for k in before_files if _is_card_rel(k, before_files)),
        cards_after=sum(1 for k in after_files if _is_card_rel(k, after_files)),
        added_lines=added_lines,
        removed_lines=removed_lines,
        unified_diff="\n\n".join(diff_chunks),
    )


def initialize_empty_knowledge_tree(
    destination_dir: Path,
    *,
    title: str = "Knowledge Index",
) -> Path:
    """Create a schema-valid empty knowledge directory with `<destination_dir>/index.md`."""
    resolved = destination_dir.expanduser().resolve()
    resolved.mkdir(mode=0o755, parents=True, exist_ok=True)
    index_file = resolved / INDEX_FILENAME
    if not index_file.is_file():
        write_private_text(index_file, f"# {title.strip() or 'Knowledge Index'}\n")
        with suppress(OSError):
            index_file.chmod(0o644)
    validate_knowledge_tree(resolved, source="builtin")
    return resolved


def cleanup_knowledge_bytecode_artifacts(root: Path) -> int:
    """Remove Python `__pycache__` directories and `.pyc`/`.pyo` files under `root`."""
    expanded = root.expanduser()
    try:
        if expanded.is_symlink() or not expanded.is_dir():
            return 0
        resolved_root = expanded.resolve(strict=True)
    except OSError:
        return 0
    removed = 0
    for candidate in reversed(_iter_tree_paths(resolved_root)):
        if candidate == resolved_root or candidate.is_symlink():
            continue
        with suppress(OSError):
            if candidate.is_file() and candidate.name.endswith((".pyc", ".pyo")):
                candidate.unlink(missing_ok=True)
                removed += 1
            elif candidate.is_dir() and candidate.name == "__pycache__":
                remove_directory_tree(candidate, ignore_errors=True)
                removed += 1
    return removed


def discover_persisted_session_knowledge_roots(session_directory: Path) -> tuple[Path, ...]:
    """Return snapshotted `<session>/runtime/knowledge/<slug>/` package roots on disk."""
    runtime_kb_root = session_directory.expanduser().resolve() / "runtime" / KNOWLEDGE_DIR_NAME
    if not runtime_kb_root.is_dir() or runtime_kb_root.is_symlink():
        return ()
    ordered: list[Path] = []
    seen: set[Path] = set()
    manifest_file = runtime_kb_root / "manifest.json"
    if manifest_file.is_file() and not manifest_file.is_symlink():
        with suppress(OSError, UnicodeError, json.JSONDecodeError):
            payload = json.loads(manifest_file.read_text(encoding="utf-8"))
            for item in payload.get("knowledge", ()) if isinstance(payload, dict) else ():
                if not isinstance(item, dict):
                    continue
                slug = str(item.get("slug") or "").strip()
                if not slug or slug in (".", "..") or "/" in slug or "\\" in slug:
                    continue
                raw_cand = runtime_kb_root / slug
                if raw_cand.is_symlink():
                    continue
                cand = raw_cand.resolve()
                if (
                    cand != runtime_kb_root
                    and cand.is_relative_to(runtime_kb_root)
                    and cand not in seen
                    and (cand / INDEX_FILENAME).is_file()
                ):
                    seen.add(cand)
                    ordered.append(cand)
    with suppress(OSError):
        for child in sorted(runtime_kb_root.iterdir(), key=lambda p: p.name):
            if child.is_dir() and not child.is_symlink() and (child / INDEX_FILENAME).is_file():
                resolved_child = child.resolve()
                if resolved_child not in seen:
                    seen.add(resolved_child)
                    ordered.append(resolved_child)
    return tuple(ordered)


def resolve_session_knowledge_directory(
    session_directory: Path,
    raw_checkpoint: Mapping[str, object] | None = None,
) -> Path:
    """Resolve the output `knowledge/` directory owned or curated by `session_directory`."""
    resolved = session_directory.expanduser().resolve()
    own_kb = (resolved / KNOWLEDGE_DIR_NAME).resolve()
    shares_parent_kb = resolved.parent.name == "subworkflows" and resolved.name.startswith(
        "sidecar-knowledge"
    )
    parent_kb = (
        (resolved.parent.parent / KNOWLEDGE_DIR_NAME).resolve() if shares_parent_kb else None
    )
    ckpt = raw_checkpoint
    if ckpt is None:
        ckpt_path = resolved / "runtime" / "workflow" / "checkpoint.json"
        if ckpt_path.is_file():
            with suppress(OSError, UnicodeError, json.JSONDecodeError):
                parsed = json.loads(ckpt_path.read_text(encoding="utf-8"))
                if isinstance(parsed, Mapping):
                    ckpt = parsed
    if (
        isinstance(ckpt, Mapping)
        and isinstance(raw_out := ckpt.get("output_target_dir"), str)
        and raw_out.strip()
    ):
        cand = Path(raw_out.strip()).expanduser()
        if cand.exists():
            return cand.resolve()
        if (own_kb / INDEX_FILENAME).is_file():
            return own_kb
        if parent_kb is not None and (parent_kb / INDEX_FILENAME).is_file():
            return parent_kb
        return cand.resolve()
    if (own_kb / INDEX_FILENAME).is_file():
        return own_kb
    if parent_kb is not None and ((parent_kb / INDEX_FILENAME).is_file() or not own_kb.is_dir()):
        return parent_kb
    return own_kb


def discover_effective_session_knowledge_roots(session_directory: Path) -> tuple[Path, ...]:
    """Return snapshotted `runtime/knowledge/*` package roots, merging parent roots on sidecars."""
    resolved = session_directory.expanduser().resolve()
    roots = list(discover_persisted_session_knowledge_roots(resolved))
    if resolved.parent.name == "subworkflows":
        seen_names = {root.name.lower() for root in roots}
        for parent_root in discover_persisted_session_knowledge_roots(resolved.parent.parent):
            if parent_root.name.lower() not in seen_names:
                seen_names.add(parent_root.name.lower())
                roots.append(parent_root)
    return tuple(roots)


# ------------------------------------------------------------------
# Shared index parser, path/link checks, and low-level helpers
# ------------------------------------------------------------------


def _iter_index_rows(
    resolved_root: Path,
    *,
    strict: bool,
    allowed_index_files: set[Path] | None = None,
) -> Iterator[tuple[str, str, str, str, str, Path, int]]:
    """Yield `(category_path, dir_title, filename, card_title, summary, index_file, line_no)` recursively."""
    visited: set[Path] = set()

    def _walk(
        index_path: Path,
        rel_prefix: str,
        dir_title_hint: str,
    ) -> Iterator[tuple[str, str, str, str, str, Path, int]]:
        resolved_idx = index_path.resolve(strict=True)
        if resolved_idx in visited:
            return
        visited.add(resolved_idx)
        if allowed_index_files is not None:
            allowed_index_files.add(resolved_idx)

        raw_index = _HTML_COMMENT_RE.sub(
            "", resolved_idx.read_text(encoding="utf-8").lstrip("\ufeff")
        )
        top_heading: str | None = None
        current_cat_title = ""
        dir_title = dir_title_hint
        is_root = rel_prefix == ""

        for line_no, raw_line in enumerate(raw_index.splitlines(), start=1):
            stripped = raw_line.strip()
            if not stripped:
                continue
            if top_heading is None:
                m_top = _INDEX_TOP_HEADING_RE.match(raw_line)
                if m_top is None or raw_line.startswith("## "):
                    if strict:
                        raise ValueError(
                            f"{resolved_idx}:{line_no}: start index.md with a top-level `# <Title>` heading."
                        )
                    continue
                top_heading = m_top.group(1).strip()
                if not is_root and top_heading:
                    dir_title = top_heading
                continue

            if m_hier := _HIERARCHICAL_INDEX_BULLET_RE.match(raw_line):
                sub_title, rel_sub_idx, _, _ = m_hier.groups()
                sub_slug = rel_sub_idx.split("/", 1)[0]
                if strict and not _SLUG_SEGMENT_RE.match(sub_slug):
                    raise ValueError(
                        f"{resolved_idx}:{line_no}: invalid directory segment `{sub_slug}`."
                    )
                sub_idx_path = resolved_idx.parent / sub_slug / INDEX_FILENAME
                if sub_idx_path.is_symlink() or not sub_idx_path.is_file():
                    if strict:
                        raise ValueError(
                            f"{resolved_idx}:{line_no}: indexed directory `{rel_sub_idx}` does not exist."
                        )
                    continue
                resolved_sub_idx = sub_idx_path.resolve(strict=True)
                if not resolved_sub_idx.is_relative_to(resolved_root):
                    if strict:
                        raise ValueError(
                            f"{resolved_idx}:{line_no}: directory index `{rel_sub_idx}` escapes `{resolved_root}`."
                        )
                    continue
                next_prefix = f"{rel_prefix}/{sub_slug}" if rel_prefix else sub_slug
                try:
                    yield from _walk(resolved_sub_idx, next_prefix, sub_title.strip())
                except (OSError, UnicodeError):
                    if strict:
                        raise
                continue

            if m_bundle := _BUNDLE_INDEX_BULLET_RE.match(raw_line):
                c_title, dir_slug, fname, c_sum = m_bundle.groups()
                if fname != INDEX_FILENAME and dir_slug == fname.removesuffix(".md"):
                    if is_root:
                        if strict:
                            raise ValueError(
                                f"{resolved_idx}:{line_no}: place articles inside a category directory, not at package root."
                            )
                        continue
                    yield (
                        rel_prefix,
                        dir_title,
                        f"{dir_slug}/{fname}",
                        c_title,
                        c_sum or "",
                        resolved_idx,
                        line_no,
                    )
                    continue

            if m_card := _CATEGORY_INDEX_BULLET_RE.match(raw_line):
                c_title, fname, c_sum = m_card.groups()
                if is_root:
                    if strict:
                        raise ValueError(
                            f"{resolved_idx}:{line_no}: place articles inside a category directory, not at package root."
                        )
                    continue
                yield (
                    rel_prefix,
                    dir_title,
                    fname,
                    c_title,
                    c_sum or "",
                    resolved_idx,
                    line_no,
                )
                continue

            if is_root:
                if m_cat := _INDEX_CATEGORY_HEADING_RE.match(raw_line):
                    if not raw_line.startswith("### "):
                        current_cat_title = m_cat.group(1).strip()
                    continue
                if m_flat := _LEGACY_FLAT_BULLET_RE.match(raw_line):
                    card_title, rel_posix, raw_sum = m_flat.groups()
                    flat_parts = rel_posix.split("/")
                    if (
                        len(flat_parts) >= 3
                        and flat_parts[-1].endswith(".md")
                        and flat_parts[-2] == flat_parts[-1].removesuffix(".md")
                    ):
                        cat_path = "/".join(flat_parts[:-2])
                        card_rel = f"{flat_parts[-2]}/{flat_parts[-1]}"
                    else:
                        cat_path, card_rel = rel_posix.rsplit("/", 1)
                    yield (
                        cat_path,
                        current_cat_title,
                        card_rel,
                        card_title,
                        raw_sum or "",
                        resolved_idx,
                        line_no,
                    )

        if strict and top_heading is None:
            raise ValueError(f"{resolved_idx} is empty; include a top-level `# <Title>` heading.")

    yield from _walk(resolved_root / INDEX_FILENAME, "", "")


def _validate_category_and_slug(category: str, slug: str, *, root: Path) -> None:
    if slug == "index" or slug.endswith("_zh"):
        raise ValueError(f"Reserved entry filename `{category}/{slug}.md` under {root}.")
    segments = category.split("/") if category else []
    if (
        not segments
        or not all(_SLUG_SEGMENT_RE.match(seg) for seg in segments)
        or not _SLUG_SEGMENT_RE.match(slug)
    ):
        raise ValueError(
            f"Use lowercase kebab-case ASCII `<category/...>/<slug>.md`; got `{category}/{slug}.md` under {root}."
        )


def _read_existing_dir_index_metadata(
    index_path: Path,
) -> tuple[str, str | None, str, dict[str, tuple[str, int | None, str]], dict[str, str]]:
    """Read `(leading_comment, heading, lead_line, subdir_entries, legacy_cat_titles)` from one `index.md`."""
    leading_comment = ""
    top_title: str | None = None
    lead_lines: list[str] = []
    subdir_entries: dict[str, tuple[str, int | None, str]] = {}
    legacy_cat_titles: dict[str, str] = {}
    if not index_path.is_file() or index_path.is_symlink():
        return leading_comment, top_title, "", subdir_entries, legacy_cat_titles
    with suppress(OSError, UnicodeError):
        full_text = index_path.read_text(encoding="utf-8")
        if m_comment := _LEADING_HTML_COMMENT_RE.match(full_text):
            leading_comment = m_comment.group(1).strip()
        seen_body_list = False
        last_cat_heading: str | None = None
        for raw_line in _HTML_COMMENT_RE.sub("", full_text).splitlines():
            stripped = raw_line.strip()
            if not stripped:
                continue
            if top_title is None and (m_top := _INDEX_TOP_HEADING_RE.match(raw_line)):
                if not raw_line.startswith("## "):
                    top_title = m_top.group(1).strip()
                continue
            if m_hier := _HIERARCHICAL_INDEX_BULLET_RE.match(raw_line):
                seen_body_list = True
                s_title, rel_idx, raw_cnt, s_overview = m_hier.groups()
                sub_slug = rel_idx.split("/", 1)[0]
                parsed_cnt = int(raw_cnt) if raw_cnt is not None else None
                subdir_entries.setdefault(
                    sub_slug,
                    (s_title.strip(), parsed_cnt, (s_overview or "").strip()),
                )
            elif m_cat := _INDEX_CATEGORY_HEADING_RE.match(raw_line):
                seen_body_list = True
                if not raw_line.startswith("### "):
                    last_cat_heading = m_cat.group(1).strip()
            elif m_flat := _LEGACY_FLAT_BULLET_RE.match(raw_line):
                seen_body_list = True
                if last_cat_heading:
                    legacy_cat_titles.setdefault(
                        m_flat.group(2).rsplit("/", 1)[0], last_cat_heading
                    )
            elif stripped.startswith(("- ", "* ")):
                seen_body_list = True
            elif top_title is not None and not seen_body_list:
                lead_lines.append(stripped)
    lead_text = " ".join(" ".join(lead_lines).split())
    return leading_comment, top_title, lead_text, subdir_entries, legacy_cat_titles


def _synthesize_directory_overview(
    subdirs: Sequence[_DirIndexSummary],
    cards: Sequence[tuple[str, str, str]],
) -> str:
    labels = [s.heading.strip() for s in subdirs if s.heading.strip()]
    if not labels:
        labels = [art_title.strip() for _, art_title, _ in cards if art_title.strip()]
    if not labels:
        return ""
    return "; ".join(labels[:3]) + (f" (+{len(labels) - 3} more)" if len(labels) > 3 else "")


def _dir_contains_any_card(directory: Path) -> bool:
    stack = [directory]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    name = entry.name
                    if name.startswith(".") or name in IGNORED_KNOWLEDGE_ASSET_NAMES:
                        continue
                    if entry.is_symlink():
                        continue
                    if entry.is_file(follow_symlinks=False):
                        if name.endswith(".md") and name != INDEX_FILENAME:
                            return True
                    elif entry.is_dir(follow_symlinks=False):
                        stack.append(Path(entry.path))
        except OSError:
            continue
    return False


def _rebuild_multi_package_collection_index(
    resolved_root: Path,
    *,
    title: str | None,
    leading_comment: str,
    existing_top_title: str | None,
) -> Path:
    """Rebuild each child package under `resolved_root` using its package name and write a collection index."""
    index_path = resolved_root / INDEX_FILENAME
    pkg_rows: list[tuple[str, str, int, int, str]] = []
    all_cjk = False
    for child in sorted(resolved_root.iterdir(), key=lambda p: p.name):
        if (
            not child.is_dir()
            or child.is_symlink()
            or child.name.startswith(".")
            or child.name in IGNORED_KNOWLEDGE_ASSET_NAMES
            or not _SLUG_SEGMENT_RE.match(child.name)
        ):
            continue
        if not _dir_contains_any_card(child):
            continue
        _, existing_pkg_title, _, _, _ = _read_existing_dir_index_metadata(child / INDEX_FILENAME)
        effective_pkg_title = (
            existing_pkg_title
            if existing_pkg_title and existing_pkg_title not in _GENERIC_INDEX_TITLES
            else _humanize_category_slug(child.name)
        )
        rebuild_knowledge_index(child, title=effective_pkg_title)
        pkg_entries = _read_indexed_entries(child, source="builtin", include_companions=False)
        if not pkg_entries:
            continue
        categories = list(dict.fromkeys(e.category_title for e in pkg_entries))
        if any(contains_cjk(c) for c in categories) or contains_cjk(effective_pkg_title):
            all_cjk = True
        cat_preview = ", ".join(categories[:5]) + (
            f" (+{len(categories) - 5} more)" if len(categories) > 5 else ""
        )
        pkg_rows.append(
            (child.name, effective_pkg_title, len(pkg_entries), len(categories), cat_preview)
        )

    lines: list[str] = [leading_comment, ""] if leading_comment else []
    top_heading = (
        title.strip()
        if title and title.strip()
        else (existing_top_title or ("知识包总览" if all_cjk else "Knowledge Packages"))
    )
    lines.append(f"# {top_heading}")
    if pkg_rows:
        lines.append("")
    for pkg_slug, display_title, card_n, cat_n, cat_preview in pkg_rows:
        count_label = (
            f"{card_n} 张卡，{cat_n} 个大类"
            if all_cjk
            else f"{card_n} {'card' if card_n == 1 else 'cards'}, {cat_n} {'category' if cat_n == 1 else 'categories'}"
        )
        lines.append(
            f"- [{display_title}]({pkg_slug}/{INDEX_FILENAME}) ({count_label}): {cat_preview}"
        )
    write_private_text(
        index_path,
        "\n".join(lines).rstrip() + "\n",
        dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
    )
    with suppress(OSError):
        index_path.chmod(0o644)
    return index_path


def _validate_article_relative_links(
    article_path: Path,
    markdown_text: str,
    *,
    resolved_root: Path,
) -> None:
    without_comments = _HTML_COMMENT_RE.sub(
        lambda m: "\n" * m.group(0).count("\n"),
        markdown_text.lstrip("\ufeff"),
    )
    active_fence: str | None = None
    article_dir = article_path.parent.resolve(strict=True)
    for line_no, raw_line in enumerate(without_comments.splitlines(), start=1):
        stripped = raw_line.strip()
        if m_fence := FENCE_RE.match(stripped):
            marker = m_fence.group(1)
            if active_fence is None:
                active_fence = marker[0] * len(marker)
            elif stripped.startswith(active_fence[0]) and len(marker) >= len(active_fence):
                active_fence = None
            continue
        if active_fence is not None or not stripped:
            continue
        targets = [
            m.group(1).strip()
            for m in _MARKDOWN_LINK_RE.finditer(_INLINE_CODE_RE.sub(" ", raw_line))
        ]
        companion_prefix = f"./{article_path.stem}/"
        for m in _INLINE_REL_LINK_RE.finditer(raw_line):
            inline_target = m.group(1).strip()
            clean_target = inline_target.split("#", 1)[0].split("?", 1)[0]
            if inline_target.startswith(companion_prefix) or (
                inline_target.startswith("../") and clean_target.endswith(".md")
            ):
                targets.append(inline_target)
        for raw_target in targets:
            if not raw_target or raw_target.startswith(
                ("http://", "https://", "mailto:", "#", "file://")
            ):
                continue
            path_part = raw_target.split("#", 1)[0].split("?", 1)[0].strip()
            if not path_part or any(ch in path_part for ch in "<>{"):
                continue
            resolved_target = (article_dir / path_part).resolve(strict=False)
            if not resolved_target.is_relative_to(resolved_root):
                raise ValueError(
                    f"{article_path}:{line_no}: relative link `{raw_target}` escapes knowledge root `{resolved_root}`."
                )
            exists = (
                resolved_target.is_dir() if path_part.endswith("/") else resolved_target.is_file()
            ) and not resolved_target.is_symlink()
            if not exists:
                raise ValueError(
                    f"{article_path}:{line_no}: broken relative knowledge link `{raw_target}` "
                    f"(missing `{resolved_target.relative_to(resolved_root).as_posix()}`)."
                )


def _validate_entry_assets_directory(
    assets_directory: Path,
    *,
    main_article_path: Path | None = None,
) -> list[Path]:
    if assets_directory.is_symlink():
        raise ValueError(f"Companion asset directory {assets_directory} must not be a symlink.")
    if not assets_directory.exists():
        return []
    if not assets_directory.is_dir():
        raise ValueError(f"Companion asset path {assets_directory} must be a directory.")
    resolved_assets = assets_directory.resolve(strict=True)
    if (resolved_assets / INDEX_FILENAME).exists() or (
        resolved_assets / INDEX_FILENAME
    ).is_symlink():
        raise ValueError(
            f"Card companion/bundle directory {resolved_assets} must not contain `{INDEX_FILENAME}`."
        )
    if main_article_path is None and (bundle_dup := _bundle_card_path(resolved_assets)) is not None:
        raise ValueError(
            f"Ambiguous dual card layout for `{resolved_assets.name}` in {resolved_assets.parent}: "
            f"both `{resolved_assets.name}.md` and `{resolved_assets.name}/{bundle_dup.name}` exist; keep only one."
        )
    resolved_main = (
        main_article_path.resolve(strict=False) if main_article_path is not None else None
    )
    total_bytes = 0
    files: list[Path] = []
    for candidate in _iter_tree_paths(resolved_assets):
        if _is_ignored_asset_parts(candidate.relative_to(resolved_assets).parts):
            continue
        if candidate.is_symlink():
            raise ValueError(f"Symlink {candidate} is not permitted inside {resolved_assets}.")
        if candidate.is_dir():
            continue
        if not candidate.is_file():
            raise ValueError(f"Companion asset {candidate} must be a regular file.")
        if resolved_main is not None and candidate.resolve(strict=False) == resolved_main:
            continue
        size = candidate.stat().st_size
        if size > _MAX_ASSET_FILE_BYTES:
            raise ValueError(f"Companion asset {candidate} ({size:,} bytes) exceeds 2 MiB limit.")
        total_bytes += size
        if total_bytes > _MAX_ENTRY_ASSETS_BYTES:
            raise ValueError(
                f"Companion assets under {resolved_assets} ({total_bytes:,} bytes) exceed 16 MiB limit."
            )
        files.append(candidate)
    if main_article_path is None and not files:
        raise ValueError(f"Empty companion directory {resolved_assets}; remove it or add files.")
    return files


def _validate_public_no_local_path_leaks(file_path: Path, text: str) -> None:
    is_markdown = file_path.suffix.lower() in (".md", ".markdown")
    in_display_math = False
    for line_no, raw_line in enumerate(text.splitlines(), start=1):
        if match := _PUBLIC_LOCAL_PATH_LEAK_RE.search(raw_line):
            raise ValueError(
                f"{file_path}:{line_no}: public knowledge package contains machine-local or private "
                f"path `{match.group(0)}`; place local files under `local/knowledge/<pkg>/<cat>/<slug>/`."
            )
        scan_line = raw_line
        if is_markdown:
            if in_display_math:
                close_idx = scan_line.find("$$")
                if close_idx == -1:
                    continue
                in_display_math = False
                scan_line = scan_line[close_idx + 2 :]
            scan_line = _DISPLAY_MATH_INLINE_RE.sub(" ", scan_line)
            if (open_idx := scan_line.find("$$")) != -1:
                scan_line = scan_line[:open_idx]
                in_display_math = True
            scan_line = _INLINE_MATH_RE.sub(" ", scan_line)
        if match := _PUBLIC_WINDOWS_DRIVE_LEAK_RE.search(scan_line):
            raise ValueError(
                f"{file_path}:{line_no}: public knowledge package contains machine-local or private "
                f"path `{match.group(0)}`; place local files under `local/knowledge/<pkg>/<cat>/<slug>/`."
            )


def _validate_public_companion_file_no_leaks(asset_path: Path) -> None:
    try:
        raw_bytes = asset_path.read_bytes()
    except OSError:
        return
    if b"\x00" in raw_bytes[:8192]:
        return
    with suppress(UnicodeDecodeError):
        _validate_public_no_local_path_leaks(asset_path, raw_bytes.decode("utf-8"))


def read_snapshot_package_provenance(
    package_root: Path,
) -> tuple[str | None, _KnowledgePackageOrigin | None, frozenset[str]]:
    """Read `(name, origin, local_overlay_files)` from `<session>/runtime/knowledge/manifest.json`."""
    resolved_root = Path(package_root).expanduser().resolve()
    manifest_file = resolved_root.parent / "manifest.json"
    if not manifest_file.is_file() or manifest_file.is_symlink():
        return (None, None, frozenset())
    with suppress(OSError, UnicodeError, json.JSONDecodeError):
        payload = json.loads(manifest_file.read_text(encoding="utf-8"))
        for item in payload.get("knowledge", ()) if isinstance(payload, dict) else ():
            if (
                not isinstance(item, dict)
                or str(item.get("slug") or "").strip() != resolved_root.name
            ):
                continue
            raw_origin = str(item.get("origin") or "").strip()
            origin: _KnowledgePackageOrigin | None = (
                raw_origin  # type: ignore[assignment]
                if raw_origin in ("local", "project", "user", "builtin", "explicit")
                else None
            )
            raw_ov = item.get("local_overlay_files")
            overlays = (
                frozenset(
                    str(r).strip().strip("/") for r in raw_ov if isinstance(r, str) and r.strip()
                )
                if isinstance(raw_ov, list)
                else frozenset()
            )
            return (str(item.get("name") or "").strip() or None, origin, overlays)
    return (None, None, frozenset())


_COMPANION_LINE_COUNT_LOCK = threading.Lock()
_COMPANION_LINE_COUNT_CACHE: OrderedDict[tuple[Path, int, int], int | None] = OrderedDict()


def _stat_companion_asset(
    candidate: Path,
    *,
    relative_path: str,
    containment_root: Path,
    origin: _CompanionAssetOrigin,
) -> CompanionAsset:
    try:
        st = candidate.stat()
        mtime_ns, size_bytes = st.st_mtime_ns, st.st_size
    except OSError:
        return CompanionAsset(relative_path, candidate, containment_root, origin)

    cache_key = (candidate, mtime_ns, size_bytes)
    with _COMPANION_LINE_COUNT_LOCK:
        if cache_key in _COMPANION_LINE_COUNT_CACHE:
            _COMPANION_LINE_COUNT_CACHE.move_to_end(cache_key)
            return CompanionAsset(
                relative_path,
                candidate,
                containment_root,
                origin,
                mtime_ns,
                size_bytes,
                _COMPANION_LINE_COUNT_CACHE[cache_key],
            )

    line_count: int | None = 0
    if size_bytes > 0:
        try:
            with candidate.open("rb") as stream:
                sample = stream.read(min(size_bytes, _MAX_ASSET_FILE_BYTES))
            line_count = None if b"\x00" in sample[:8192] else len(sample.splitlines())
        except OSError:
            line_count = 0

    with _COMPANION_LINE_COUNT_LOCK:
        _COMPANION_LINE_COUNT_CACHE[cache_key] = line_count
        _COMPANION_LINE_COUNT_CACHE.move_to_end(cache_key)
        while len(_COMPANION_LINE_COUNT_CACHE) > 2048:
            _COMPANION_LINE_COUNT_CACHE.popitem(last=False)
    return CompanionAsset(
        relative_path, candidate, containment_root, origin, mtime_ns, size_bytes, line_count
    )


def _collect_companion_assets(
    *,
    article_path: Path,
    containment_root: Path | None = None,
    source: Literal["session", "builtin"],
    package_origin: _KnowledgePackageOrigin,
    overlay_assets_directory: Path | None,
    overlay_containment_root: Path | None = None,
    local_overlay_relpaths: frozenset[str],
    is_bundle: bool = False,
) -> tuple[CompanionAsset, ...]:
    by_rel: dict[str, CompanionAsset] = {}
    default_origin: _CompanionAssetOrigin = (
        "session"
        if (source == "session" or package_origin == "session")
        else ("local" if package_origin in ("local", "user") else "public")
    )
    resolved_article = article_path.resolve(strict=False)
    primary_assets_dir = article_path.parent if is_bundle else article_path.with_suffix("")
    scan_roots: list[tuple[Path, bool, Path | None]] = [
        (primary_assets_dir, False, containment_root)
    ]
    if overlay_assets_directory is not None:
        scan_roots.append((overlay_assets_directory, True, overlay_containment_root))
    for scan_dir, force_local, explicit_root in scan_roots:
        with suppress(OSError):
            if scan_dir.is_symlink() or not scan_dir.is_dir():
                continue
            resolved_dir = scan_dir.resolve(strict=True)
            containment = (
                explicit_root.resolve()
                if explicit_root is not None
                else resolved_dir.parent.parent.resolve()
            )
            for candidate in _iter_tree_paths(resolved_dir):
                if (
                    _is_ignored_asset_parts(candidate.relative_to(resolved_dir).parts)
                    or candidate.is_symlink()
                    or not candidate.is_file()
                ):
                    continue
                if (
                    is_bundle
                    and not force_local
                    and candidate.resolve(strict=False) == resolved_article
                ):
                    continue
                rel_posix = candidate.relative_to(resolved_dir).as_posix()
                origin: _CompanionAssetOrigin = (
                    "local"
                    if (force_local or rel_posix in local_overlay_relpaths)
                    else default_origin
                )
                by_rel[rel_posix] = _stat_companion_asset(
                    candidate,
                    relative_path=rel_posix,
                    containment_root=containment,
                    origin=origin,
                )
    return tuple(by_rel[k] for k in sorted(by_rel))


def _read_indexed_entries(
    root: Path,
    *,
    source: Literal["session", "builtin"],
    include_companions: bool = True,
) -> list[KnowledgeEntry]:
    index_path = root / INDEX_FILENAME
    if (
        not root.is_dir()
        or root.is_symlink()
        or not index_path.is_file()
        or index_path.is_symlink()
    ):
        return []
    try:
        resolved_root = root.resolve(strict=True)
        rows = list(_iter_index_rows(resolved_root, strict=False))
    except (OSError, UnicodeError):
        return []

    manifest_name, manifest_origin, manifest_overlays = (
        read_snapshot_package_provenance(resolved_root)
        if source == "builtin"
        else (None, None, frozenset())
    )
    pkg_name = (manifest_name or resolved_root.name) if source == "builtin" else ""
    if source == "session":
        pkg_origin: _KnowledgePackageOrigin = "session"
        live_sibling_overlay: Path | None = None
    elif manifest_origin is not None:
        pkg_origin = manifest_origin
        live_sibling_overlay = None
    else:
        vis = infer_knowledge_tree_visibility(resolved_root, source="builtin")
        pkg_origin = "local" if vis == "private" else "builtin"
        live_sibling_overlay = (
            resolve_sibling_local_overlay_dir(resolved_root) if vis == "public" else None
        )

    entries: list[KnowledgeEntry] = []
    seen: set[str] = set()
    for cat, cat_title, card_rel_in_dir, card_title, raw_summary, _, _ in rows:
        rel_posix = f"{cat}/{card_rel_in_dir}"
        if rel_posix in seen:
            continue
        target_path = resolved_root / cat / card_rel_in_dir
        if target_path.is_symlink() or not target_path.is_file():
            continue
        resolved_target = target_path.resolve()
        if not resolved_target.is_relative_to(resolved_root):
            continue
        seen.add(rel_posix)
        is_bundle = "/" in card_rel_in_dir
        slug = (
            card_rel_in_dir.split("/", 1)[0] if is_bundle else card_rel_in_dir.removesuffix(".md")
        )
        companions: tuple[CompanionAsset, ...] = ()
        if include_companions:
            card_prefix = f"{cat}/{slug}/"
            card_overlay_rels = frozenset(
                ov[len(card_prefix) :] for ov in manifest_overlays if ov.startswith(card_prefix)
            )
            ov_dir: Path | None = None
            if live_sibling_overlay is not None:
                cand_ov = live_sibling_overlay / cat / slug
                with suppress(OSError):
                    if cand_ov.is_dir() and not cand_ov.is_symlink():
                        ov_dir = cand_ov.resolve()
            companions = _collect_companion_assets(
                article_path=resolved_target,
                containment_root=resolved_root,
                source=source,
                package_origin=pkg_origin,
                overlay_assets_directory=ov_dir,
                overlay_containment_root=live_sibling_overlay,
                local_overlay_relpaths=card_overlay_rels,
                is_bundle=is_bundle,
            )
        entries.append(
            KnowledgeEntry(
                category=cat,
                category_title=cat_title or _humanize_category_slug(cat.rsplit("/", 1)[-1]),
                slug=slug,
                title=" ".join(card_title.split()),
                summary=" ".join(raw_summary.split()),
                path=resolved_target,
                source=source,
                package_name=pkg_name,
                package_origin=pkg_origin,
                companion_assets=companions,
                is_bundle=is_bundle,
            )
        )
    return entries


def _tree_signature(directory: Path, *, prefix: str) -> tuple[tuple[str, int, int], ...]:
    if not directory.is_dir() or directory.is_symlink():
        return ()
    rows: list[tuple[str, int, int]] = []
    with suppress(OSError):
        resolved = directory.resolve()
        for candidate in _iter_tree_paths(resolved):
            if (
                _is_ignored_asset_parts(candidate.relative_to(resolved).parts)
                or candidate.is_symlink()
                or not candidate.is_file()
            ):
                continue
            st = candidate.stat()
            rows.append(
                (
                    f"{prefix}:{candidate.relative_to(resolved).as_posix()}",
                    st.st_mtime_ns,
                    st.st_size,
                )
            )
    return tuple(rows)


def _iter_tree_paths(root: Path) -> list[Path]:
    found: list[Path] = []
    stack = [root]
    while stack:
        current = stack.pop()
        try:
            children = sorted(current.iterdir())
        except OSError:
            continue
        for child in children:
            found.append(child)
            if not child.is_symlink() and child.is_dir():
                stack.append(child)
    found.sort()
    return found


def _humanize_category_slug(category: str) -> str:
    return category.replace("-", " ").replace("_", " ").strip().capitalize() or "General"


def _is_ignored_asset_parts(parts: Sequence[str]) -> bool:
    return any(
        part in IGNORED_KNOWLEDGE_ASSET_NAMES or part.endswith((".pyc", ".pyo")) for part in parts
    )


# ------------------------------------------------------------------
# Single-owner dual-form card ownership, rollback, link repair, and size checks
# ------------------------------------------------------------------


def is_bundle_card_rel(rel_posix: str) -> bool:
    """Return `True` when `rel_posix` is a `<topic/...>/<slug>/<slug>.md` page-bundle card."""
    parts = rel_posix.split("/")
    return (
        len(parts) >= 3
        and parts[-1].endswith(".md")
        and parts[-1] != INDEX_FILENAME
        and parts[-2] == parts[-1].removesuffix(".md")
    )


def card_bundle_dir_rel(rel_posix: str, *, is_bundle: bool | None = None) -> str:
    """Return `<topic/...>/<slug>` directory relpath for either a bundle or single-file card."""
    effective_bundle = is_bundle_card_rel(rel_posix) if is_bundle is None else is_bundle
    if effective_bundle:
        return "/".join(rel_posix.split("/")[:-1])
    return rel_posix.removesuffix(".md")


def find_oversized_knowledge_cards(
    kb_dir: Path,
    dirty_kb_rels: Sequence[str],
    *,
    max_chars: int = MAX_KNOWLEDGE_CARD_CHARS,
) -> list[tuple[str, int]]:
    """Return `(rel_path, char_count)` for any touched main card `.md` exceeding `max_chars` (companions exempt)."""
    resolved_root = kb_dir.expanduser().resolve()
    oversized: list[tuple[str, int]] = []
    for rel in dirty_kb_rels:
        if not rel.endswith(".md") or _is_auto_index_rel(rel):
            continue
        candidate = (resolved_root / rel).resolve(strict=False)
        if not candidate.is_file():
            continue
        if find_enclosing_companion_card(candidate, resolved_root) is not None:
            continue
        try:
            char_count = len(candidate.read_text(encoding="utf-8", errors="replace"))
        except OSError:
            continue
        if char_count > max_chars:
            oversized.append((rel, char_count))
    return oversized


def resolve_owning_card_rel(
    rel_posix: str,
    *,
    all_known_paths: set[str],
    topic_dir_prefixes: set[str] | None = None,
) -> str | None:
    """Map any single-file card, bundle card, companion file, or overlay path to its owning card relpath."""
    if not rel_posix or _is_auto_index_rel(rel_posix):
        return None
    topic_dirs = topic_dir_prefixes or set()
    if rel_posix.startswith(LOCAL_OVERLAY_SNAPSHOT_PREFIX):
        inner = rel_posix.removeprefix(LOCAL_OVERLAY_SNAPSHOT_PREFIX).strip("/")
        if not inner or "/" not in inner:
            return None
        parts = inner.split("/")
        for depth in range(2, len(parts) + 1):
            prefix = "/".join(parts[:depth])
            single_cand = f"{prefix}.md"
            if single_cand in all_known_paths:
                return single_cand
            bundle_cand = f"{prefix}/{parts[depth - 1]}.md"
            if prefix not in topic_dirs and bundle_cand in all_known_paths:
                return bundle_cand
        return None
    paths_with_topics = (
        all_known_paths | {f"{pfx}/{INDEX_FILENAME}" for pfx in topic_dirs}
        if topic_dirs
        else all_known_paths
    )
    if _is_card_rel(rel_posix, paths_with_topics):
        return rel_posix
    if "/" in rel_posix:
        parts = rel_posix.split("/")
        for depth in range(2, len(parts)):
            prefix = "/".join(parts[:depth])
            single_cand = f"{prefix}.md"
            if single_cand in all_known_paths:
                return single_cand
            bundle_cand = f"{prefix}/{parts[depth - 1]}.md"
            if prefix not in topic_dirs and bundle_cand in all_known_paths:
                return bundle_cand
    return None


def restore_subtree_from_snapshot(
    root_dir: Path,
    subtree_rel_prefix: str,
    expected_files: Mapping[str, bytes],
) -> None:
    """Synchronize `root_dir / subtree_rel_prefix` atomically to `expected_files`."""
    resolved_root = root_dir.expanduser().resolve()
    sub_dir = (resolved_root / subtree_rel_prefix.rstrip("/")).resolve(strict=False)
    if not sub_dir.is_relative_to(resolved_root):
        return
    if sub_dir.is_symlink():
        sub_dir.unlink(missing_ok=True)
    elif sub_dir.is_dir():
        for dirpath, _dirnames, filenames in os.walk(sub_dir, topdown=False, followlinks=False):
            cur = Path(dirpath)
            for fname in filenames:
                fpath = cur / fname
                with suppress(ValueError):
                    rel = fpath.relative_to(resolved_root).as_posix()
                    if fpath.is_symlink() or rel not in expected_files:
                        fpath.unlink(missing_ok=True)
            with suppress(OSError):
                if cur != resolved_root and not any(cur.iterdir()):
                    cur.rmdir()
    for rel, raw_bytes in sorted(expected_files.items()):
        dest = (resolved_root / rel).resolve(strict=False)
        if not dest.is_relative_to(resolved_root):
            continue
        write_private_bytes(
            dest,
            raw_bytes,
            mode=0o644,
            dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
        )
    if not expected_files and sub_dir.is_dir() and not sub_dir.is_symlink():
        remove_directory_tree(sub_dir, ignore_errors=True)
    cur_parent = sub_dir.parent
    while cur_parent != resolved_root and cur_parent.is_relative_to(resolved_root):
        try:
            if any(cur_parent.iterdir()):
                break
            cur_parent.rmdir()
        except OSError:
            break
        cur_parent = cur_parent.parent


def sanitize_broken_relative_links_in_tree(resolved_root: Path) -> list[str]:
    """Neutralize relative links in surviving cards that broke after dropping rejected cards."""
    md_link_re = re.compile(r"(!?)\[([^\[\]\n]*)\]\(([^()\s]+)(?:\s+[\"'][^\"']*[\"'])?\)")

    def _is_broken_relative_target(raw_target: str, article_dir: Path) -> bool:
        if not raw_target or raw_target.startswith(
            ("http://", "https://", "mailto:", "#", "file://")
        ):
            return False
        path_part = raw_target.split("#", 1)[0].split("?", 1)[0].strip()
        if not path_part or any(ch in path_part for ch in "<>{"):
            return False
        resolved_target = (article_dir / path_part).resolve(strict=False)
        if not resolved_target.is_relative_to(resolved_root):
            return False
        exists = (
            resolved_target.is_dir() if path_part.endswith("/") else resolved_target.is_file()
        ) and not resolved_target.is_symlink()
        return not exists

    all_stats = stat_knowledge_files(resolved_root)
    updated_rels: list[str] = []
    for rel in sorted(all_stats):
        if not _is_card_rel(rel, all_stats):
            continue
        card_path = resolved_root / rel
        if not card_path.is_file() or card_path.is_symlink():
            continue
        try:
            original = card_path.read_text(encoding="utf-8")
        except (OSError, UnicodeError):
            continue
        article_dir = card_path.parent.resolve()
        companion_prefix = f"./{card_path.stem}/"
        out_lines: list[str] = []
        active_fence: str | None = None
        changed = False

        def _replace_md_link(
            match: re.Match[str],
            *,
            _article_dir: Path = article_dir,
        ) -> str:
            nonlocal changed
            _bang, label, target = match.group(1), match.group(2), match.group(3).strip()
            if _is_broken_relative_target(target, _article_dir):
                changed = True
                return label or Path(target.split("#", 1)[0]).stem
            return match.group(0)

        def _replace_inline_rel(
            match: re.Match[str],
            *,
            _article_dir: Path = article_dir,
            _companion_prefix: str = companion_prefix,
        ) -> str:
            nonlocal changed
            inline_target = match.group(1).strip()
            clean_target = inline_target.split("#", 1)[0].split("?", 1)[0]
            is_checked = inline_target.startswith(_companion_prefix) or (
                inline_target.startswith("../") and clean_target.endswith(".md")
            )
            if is_checked and _is_broken_relative_target(inline_target, _article_dir):
                changed = True
                return Path(clean_target).name
            return match.group(0)

        for raw_line in original.splitlines(keepends=True):
            stripped = raw_line.strip()
            if m_fence := FENCE_RE.match(stripped):
                marker = m_fence.group(1)
                if active_fence is None:
                    active_fence = marker[0] * len(marker)
                elif stripped.startswith(active_fence[0]) and len(marker) >= len(active_fence):
                    active_fence = None
                out_lines.append(raw_line)
                continue
            if active_fence is not None:
                out_lines.append(raw_line)
                continue

            new_line = md_link_re.sub(_replace_md_link, raw_line)
            new_line = _INLINE_REL_LINK_RE.sub(_replace_inline_rel, new_line)
            out_lines.append(new_line)

        if changed:
            write_private_text(card_path, "".join(out_lines))
            updated_rels.append(rel)
    return updated_rels


def drop_rejected_knowledge_cards(
    *,
    target_kb_dir: Path,
    paired_overlay_dir: Path | None,
    cards_to_drop: Sequence[str],
    pre_run_bytes: Mapping[str, bytes],
) -> tuple[list[str], list[str]]:
    """Roll back or delete rejected single/bundle cards, repair links, and rebuild indexes.

    Returns `(dropped_card_rels, dirty_search_paths)`.
    """
    dropped: list[str] = []
    dirty_fts_paths: list[str] = []
    resolved_target = target_kb_dir.expanduser().resolve()
    for rel in cards_to_drop:
        if not rel or _is_auto_index_rel(rel):
            continue
        card_path = (resolved_target / rel).resolve(strict=False)
        if not card_path.is_relative_to(resolved_target):
            continue
        parent_index = card_path.parent / INDEX_FILENAME
        is_bundle = (
            is_bundle_card_rel(rel) and not parent_index.exists() and not parent_index.is_symlink()
        )
        comp_dir_rel = card_bundle_dir_rel(rel, is_bundle=is_bundle)
        comp_prefix = f"{comp_dir_rel}/"
        overlay_prefix = f"{LOCAL_OVERLAY_SNAPSHOT_PREFIX}{comp_dir_rel}/"
        prior_comp_files = {k: v for k, v in pre_run_bytes.items() if k.startswith(comp_prefix)}
        prior_overlay_files = {
            k.removeprefix(LOCAL_OVERLAY_SNAPSHOT_PREFIX): v
            for k, v in pre_run_bytes.items()
            if k.startswith(overlay_prefix)
        }
        if is_bundle:
            bundle_dir = (resolved_target / comp_dir_rel).resolve(strict=False)
            existed_now = bundle_dir.exists() or bundle_dir.is_symlink() or card_path.is_file()
            restore_subtree_from_snapshot(resolved_target, comp_prefix, prior_comp_files)
            prior_legacy_single_rel = f"{comp_dir_rel}.md"
            if (prior_single := pre_run_bytes.get(prior_legacy_single_rel)) is not None:
                single_dest = (resolved_target / prior_legacy_single_rel).resolve(strict=False)
                if single_dest.is_relative_to(resolved_target):
                    write_private_bytes(
                        single_dest,
                        prior_single,
                        mode=0o644,
                        dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
                    )
                    dirty_fts_paths.append(prior_legacy_single_rel)
            if paired_overlay_dir is not None and (
                paired_overlay_dir.is_dir() or prior_overlay_files
            ):
                restore_subtree_from_snapshot(paired_overlay_dir, comp_prefix, prior_overlay_files)
            if existed_now or rel in pre_run_bytes:
                dropped.append(rel)
                dirty_fts_paths.extend((rel, comp_dir_rel))
            continue

        prior_content = pre_run_bytes.get(rel)
        if prior_content is not None:
            write_private_bytes(
                card_path,
                prior_content,
                mode=0o644,
                dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
            )
            restore_subtree_from_snapshot(resolved_target, comp_prefix, prior_comp_files)
            if paired_overlay_dir is not None and (
                paired_overlay_dir.is_dir() or prior_overlay_files
            ):
                restore_subtree_from_snapshot(paired_overlay_dir, comp_prefix, prior_overlay_files)
            dropped.append(rel)
            dirty_fts_paths.extend((rel, comp_dir_rel))
        else:
            if card_path.is_file() or card_path.is_symlink():
                card_path.unlink(missing_ok=True)
                dropped.append(rel)
                dirty_fts_paths.extend((rel, comp_dir_rel))
            restore_subtree_from_snapshot(resolved_target, comp_prefix, prior_comp_files)
            if paired_overlay_dir is not None and (
                paired_overlay_dir.is_dir() or prior_overlay_files
            ):
                restore_subtree_from_snapshot(paired_overlay_dir, comp_prefix, prior_overlay_files)
            cur_parent = card_path.parent
            while cur_parent != resolved_target and cur_parent.is_relative_to(resolved_target):
                try:
                    if any(cur_parent.iterdir()):
                        break
                    cur_parent.rmdir()
                except OSError:
                    break
                cur_parent = cur_parent.parent
    sanitized_rels: list[str] = []
    if dropped:
        sanitized_rels = sanitize_broken_relative_links_in_tree(resolved_target)
        rebuild_knowledge_index(resolved_target)
    return dropped, list(dict.fromkeys((*dirty_fts_paths, *sanitized_rels)))
