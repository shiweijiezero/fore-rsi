# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Local derived SQLite FTS5 + BM25 full-text search index over pure-Markdown knowledge trees.

The derived `.sqlite3` index is stored strictly outside knowledge Git trees (under
`<session>/runtime/cache/knowledge_fts.sqlite3` or `<XDG_CACHE_HOME>/forersi/knowledge-fts/`),
may be deleted at any time without data loss, syncs incrementally by `(rel_path, mtime_ns, size,
companions_sig)` with all disk I/O and tokenization performed outside SQLite write locks, and
ranks session and mounted cards equally by BM25 relevance while exposing objective scope metadata.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import sqlite3
import threading
from collections.abc import Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Literal

from pydantic import Field

from forersi.workflow_runtimes.knowledge.resolver import packaged_builtin_knowledge_roots
from forersi.workflow_runtimes.knowledge.store import (
    _BUNDLE_INDEX_BULLET_RE,
    _CATEGORY_INDEX_BULLET_RE,
    FENCE_RE,
    HTML_COMMENT_RE,
    IGNORED_KNOWLEDGE_ASSET_NAMES,
    INDEX_FILENAME,
    KNOWLEDGE_DIR_NAME,
    _bundle_card_path,
    extract_lead_summary,
    is_multi_package_collection_dir,
)
from forersi.workflow_runtimes.subworkflows import resolve_enclosing_parent_session_dir

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_agent import BaseAgent

__all__ = [
    "KnowledgeSearchHit",
    "KnowledgeSearchSyncStats",
    "default_knowledge_search_db_path",
    "resolve_knowledge_search_session_dir",
    "search_agent_knowledge",
    "search_knowledge",
    "sync_knowledge_search_index",
    "tokenize_bilingual",
]

_SCHEMA_VERSION = "6"
_SQLITE_BUSY_TIMEOUT_MS = 30_000
_AUTO_FAST_SYNC_DOC_THRESHOLD = 2000
_WRITE_BATCH_SIZE = 500
_MAX_CORE_CHARS = 12000
_MAX_BODY_EXCERPT_CHARS = 18000
_MAX_PITFALLS_CHARS = 6000
_MAX_COMPANION_DOC_CHARS = 6000
_MAX_SNIPPET_CHARS = 260
_MAX_QUERY_TOKENS = 24

_DB_SYNC_STATE_LOCK = threading.Lock()
_DB_SYNC_LOCKS: dict[Path, threading.Lock] = {}
# Maps resolved `db_path` -> `{root_str: (index_mtime_ns, index_size, is_immutable)}`.
_DB_ROOT_FRESHNESS: dict[Path, dict[str, tuple[int, int, bool]]] = {}
_INITIALIZED_DBS: set[Path] = set()

_SQLITE_BUSY = 5
_SQLITE_LOCKED = 6
_SQLITE_CORRUPT = 11
_SQLITE_NOTADB = 26

_TOKEN_EXTRACT_RE = re.compile(r"[a-z0-9]+|[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]+")

_CORE_HEADINGS: frozenset[str] = frozenset(
    {
        "verdict & trigger",
        "verdict and trigger",
        "applicability",
        "适用场景",
        "applicability and boundaries",
        "适用场景与边界",
        "principles and analysis",
        "原理与分析",
        "method and implementation",
        "方法与实现",
        "mechanism & invariants",
        "mechanism and invariants",
    }
)
_PITFALL_HEADINGS: frozenset[str] = frozenset(
    {
        "pitfalls and troubleshooting",
        "常见坑与排查",
    }
)

type _SyncMode = Literal["auto", "always", "never"]


@dataclass(frozen=True, slots=True)
class KnowledgeSearchHit:
    """One ranked BM25 hit returned by `search_knowledge()`."""

    root: Path
    relative_path: str
    path: Path
    title: str
    summary: str
    score: float
    snippet: str
    scope: str = "mounted"
    package: str = ""
    companions: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class KnowledgeSearchSyncStats:
    """Counters reported by `sync_knowledge_search_index()`."""

    db_path: Path
    added: int = 0
    updated: int = 0
    removed: int = 0
    unchanged: int = 0


@dataclass(frozen=True, slots=True)
class _PreparedCardRow:
    """Pre-tokenized card record prepared outside SQLite write transactions."""

    rel_posix: str
    mtime_ns: int
    size_bytes: int
    companions_sig: str
    companions_json: str
    title: str
    summary: str
    snippet: str
    title_tok: str
    summary_tok: str
    core_tok: str
    body_tok: str
    pitfalls_tok: str
    rel_tok: str


def tokenize_bilingual(text: str) -> str:
    """Tokenize English/ASCII words and CJK character bigrams into space-separated FTS5 terms."""
    if not text:
        return ""
    tokens: list[str] = []
    for match in _TOKEN_EXTRACT_RE.finditer(text.lower()):
        chunk = match.group(0)
        if chunk[0].isascii() or len(chunk) == 1:
            tokens.append(chunk)
        else:
            tokens.extend(chunk[idx : idx + 2] for idx in range(len(chunk) - 1))
    return " ".join(tokens)


def resolve_knowledge_search_session_dir(workflow: object) -> Path:
    """Return the enclosing parent session directory for attached sidecars so all seats share one FTS DB."""
    attached_parent = getattr(workflow, "attached_parent", None)
    if attached_parent is not None:
        parent_dir = getattr(attached_parent, "session_directory", None)
        if isinstance(parent_dir, Path):
            return parent_dir.expanduser().resolve()
    own_dir = getattr(workflow, "session_directory", None)
    if not isinstance(own_dir, Path):
        raise ValueError("Workflow object has no `session_directory` Path.")
    enclosing = resolve_enclosing_parent_session_dir(own_dir)
    if enclosing is not None:
        return enclosing.expanduser().resolve()
    return own_dir.expanduser().resolve()


def default_knowledge_search_db_path(
    roots: Sequence[Path | str] | Path | str,
    *,
    session_directory: Path | None = None,
) -> Path:
    """Return a local cache `.sqlite3` path strictly outside any knowledge package root."""
    if session_directory is not None:
        return (
            session_directory.expanduser().resolve() / "runtime" / "cache" / "knowledge_fts.sqlite3"
        )
    normalized = _normalize_roots(roots)
    digest = hashlib.sha256(
        "\n".join(str(r) for r in sorted(normalized)).encode("utf-8")
    ).hexdigest()[:24]
    xdg_cache = os.environ.get("XDG_CACHE_HOME", "").strip()
    if xdg_cache:
        cache_base = Path(xdg_cache).expanduser()
    elif os.name == "nt":
        local_app = os.environ.get("LOCALAPPDATA", "").strip()
        cache_base = Path(local_app) / "cache" if local_app else Path.home() / ".cache"
    else:
        cache_base = Path.home() / ".cache"
    return (cache_base / "forersi" / "knowledge-fts" / f"{digest}.sqlite3").resolve()


def _root_key_token(root_str: str) -> str:
    return "rk" + hashlib.sha256(root_str.encode("utf-8")).hexdigest()[:16]


def _normalize_roots(roots: Sequence[Path | str] | Path | str) -> tuple[Path, ...]:
    raw_items: Sequence[Path | str] = (roots,) if isinstance(roots, (Path, str)) else roots
    ordered: list[Path] = []
    seen: set[Path] = set()
    for item in raw_items:
        cand = Path(item).expanduser().resolve()
        if cand not in seen and cand.is_dir() and not cand.is_symlink():
            seen.add(cand)
            ordered.append(cand)
    return tuple(ordered)


def _infer_root_scope_and_package(
    root: Path,
    *,
    session_directory: Path | None,
    root_labels: Mapping[Path, tuple[str, str]] | None,
) -> tuple[str, str]:
    """Return `(scope, package_label)` for `root` (`scope` in `{'session', 'mounted'}`)."""
    if root_labels is not None:
        if (explicit := root_labels.get(root)) is not None:
            return explicit
        for k, val in root_labels.items():
            with suppress(OSError):
                if k.expanduser().resolve() == root:
                    return val
    if session_directory is not None:
        session_kb = (session_directory.expanduser().resolve() / KNOWLEDGE_DIR_NAME).resolve()
        if root == session_kb:
            return ("session", "session")
        snap_root = (
            session_directory.expanduser().resolve() / "runtime" / KNOWLEDGE_DIR_NAME
        ).resolve()
        if root.is_relative_to(snap_root) and root != snap_root:
            return ("mounted", root.relative_to(snap_root).as_posix())
    if root.name == KNOWLEDGE_DIR_NAME and (root.parent / "runtime").is_dir():
        return ("session", "session")
    return ("mounted", root.name)


def _ensure_db_outside_roots(db_path: Path, roots: Sequence[Path]) -> Path:
    resolved_db = db_path.expanduser().resolve()
    for root in roots:
        if resolved_db == root or resolved_db.is_relative_to(root):
            raise ValueError(
                f"Derived FTS5 database {resolved_db} must not live inside knowledge root {root}."
            )
    return resolved_db


def _is_corrupt_sqlite_error(error: sqlite3.DatabaseError) -> bool:
    """Return `True` strictly for real on-disk database corruption, never for lock/busy contention."""
    code = getattr(error, "sqlite_errorcode", None)
    if isinstance(code, int):
        primary = code & 0xFF
        if primary in (_SQLITE_BUSY, _SQLITE_LOCKED):
            return False
        if primary in (_SQLITE_CORRUPT, _SQLITE_NOTADB):
            return True
    msg = str(error).lower()
    if "locked" in msg or "busy" in msg:
        return False
    return (
        "database disk image is malformed" in msg
        or "file is not a database" in msg
        or "malformed" in msg
    )


def _db_sync_lock(db_path: Path) -> threading.Lock:
    """Return the per-DB single-flight lock serializing WAL/schema bootstrap and FTS5 sync."""
    with _DB_SYNC_STATE_LOCK:
        lock = _DB_SYNC_LOCKS.get(db_path)
        if lock is None:
            lock = threading.Lock()
            _DB_SYNC_LOCKS[db_path] = lock
        return lock


def _invalidate_db_sync_state(db_path: Path) -> None:
    """Clear in-process initialization and freshness markers for `db_path`."""
    with _DB_SYNC_STATE_LOCK:
        _INITIALIZED_DBS.discard(db_path)
        _DB_ROOT_FRESHNESS.pop(db_path, None)


def _is_immutable_mounted_root(
    root: Path,
    *,
    session_directory: Path | None,
) -> bool:
    """Return `True` for read-only mounted session snapshots or installed wheel built-in knowledge dirs."""
    if session_directory is not None:
        snap_root = (
            session_directory.expanduser().resolve() / "runtime" / KNOWLEDGE_DIR_NAME
        ).resolve()
        if root.is_relative_to(snap_root) and root != snap_root:
            return True
    parts = root.parts
    for idx in range(len(parts) - 2):
        if parts[idx] == "runtime" and parts[idx + 1] == KNOWLEDGE_DIR_NAME:
            return True
    for builtin_root in packaged_builtin_knowledge_roots():
        resolved_builtin = builtin_root.expanduser().resolve()
        if (resolved_builtin.parent / "pyproject.toml").is_file():
            continue
        if root == resolved_builtin or root.is_relative_to(resolved_builtin):
            return True
    return False


def _root_is_fresh_in_memory(db_path: Path, root: Path) -> bool:
    """Return `True` strictly for an already-indexed immutable root whose `index.md` stat is unchanged."""
    with _DB_SYNC_STATE_LOCK:
        cached = _DB_ROOT_FRESHNESS.get(db_path, {}).get(str(root))
    if cached is None:
        return False
    prev_mtime, prev_size, is_immutable = cached
    if not is_immutable:
        return False
    idx_mtime, idx_size = _stat_root_index(root)
    return idx_mtime == prev_mtime and idx_size == prev_size


def _record_root_freshness(
    db_path: Path,
    root: Path,
    *,
    idx_mtime: int,
    idx_size: int,
    is_immutable: bool,
) -> None:
    with _DB_SYNC_STATE_LOCK:
        _DB_ROOT_FRESHNESS.setdefault(db_path, {})[str(root)] = (
            idx_mtime,
            idx_size,
            is_immutable,
        )


def _remove_sqlite_files(db_path: Path) -> None:
    _invalidate_db_sync_state(db_path)
    for suffix in ("", "-wal", "-shm"):
        with suppress(OSError):
            Path(f"{db_path}{suffix}").unlink(missing_ok=True)


def _open_query_db(db_path: Path) -> sqlite3.Connection:
    """Open an already-initialized WAL search DB for concurrent read-only FTS5 queries."""
    conn = sqlite3.connect(str(db_path), timeout=30.0, isolation_level=None)
    try:
        conn.execute(f"PRAGMA busy_timeout = {_SQLITE_BUSY_TIMEOUT_MS};")
        conn.execute("PRAGMA temp_store = MEMORY;")
        return conn
    except BaseException:
        conn.close()
        raise


@contextmanager
def _write_tx(conn: sqlite3.Connection) -> Generator[None]:
    """Run one explicit `BEGIN IMMEDIATE` write transaction to avoid WAL DEFERRED upgrade deadlocks."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield
        conn.execute("COMMIT")
    except BaseException:
        with suppress(sqlite3.Error):
            if conn.in_transaction:
                conn.execute("ROLLBACK")
        raise


def _open_search_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    for attempt in range(2):
        conn = sqlite3.connect(str(db_path), timeout=30.0, isolation_level=None)
        try:
            conn.execute(f"PRAGMA busy_timeout = {_SQLITE_BUSY_TIMEOUT_MS};")
            mode_row = conn.execute("PRAGMA journal_mode;").fetchone()
            if not mode_row or str(mode_row[0]).lower() != "wal":
                conn.execute("PRAGMA journal_mode = WAL;")
            conn.execute("PRAGMA synchronous = NORMAL;")
            conn.execute("PRAGMA temp_store = MEMORY;")
            _ensure_schema(conn)
            return conn
        except sqlite3.DatabaseError as error:
            conn.close()
            if attempt == 0 and _is_corrupt_sqlite_error(error):
                _remove_sqlite_files(db_path)
                continue
            raise
        except BaseException:
            conn.close()
            raise
    raise RuntimeError(f"Unable to open knowledge search database at {db_path}.")


def _ensure_schema(conn: sqlite3.Connection) -> None:
    # Fast read-only check: zero write locks and zero DDL on every healthy query.
    with suppress(sqlite3.OperationalError):
        row = conn.execute("SELECT value FROM kb_meta WHERE key = 'schema_version'").fetchone()
        if row is not None and row[0] == _SCHEMA_VERSION:
            return

    with _write_tx(conn):
        row = None
        with suppress(sqlite3.OperationalError):
            row = conn.execute("SELECT value FROM kb_meta WHERE key = 'schema_version'").fetchone()
        if row is not None and row[0] == _SCHEMA_VERSION:
            return
        if row is not None and row[0] != _SCHEMA_VERSION:
            conn.execute("DROP TABLE IF EXISTS kb_fts")
            conn.execute("DROP TABLE IF EXISTS kb_docs")
            conn.execute("DROP TABLE IF EXISTS kb_roots")
            conn.execute("DROP TABLE IF EXISTS kb_meta")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS kb_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS kb_roots (
                root_path TEXT PRIMARY KEY,
                index_mtime_ns INTEGER NOT NULL,
                index_size INTEGER NOT NULL,
                doc_count INTEGER NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS kb_docs (
                doc_id INTEGER PRIMARY KEY AUTOINCREMENT,
                root_path TEXT NOT NULL,
                rel_path TEXT NOT NULL,
                mtime_ns INTEGER NOT NULL,
                size_bytes INTEGER NOT NULL,
                companions_sig TEXT NOT NULL DEFAULT '',
                companions_json TEXT NOT NULL DEFAULT '[]',
                title TEXT NOT NULL,
                summary TEXT NOT NULL,
                snippet TEXT NOT NULL,
                UNIQUE(root_path, rel_path)
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_kb_docs_root_rel ON kb_docs(root_path, rel_path)"
        )
        conn.execute(
            """
            CREATE VIRTUAL TABLE IF NOT EXISTS kb_fts USING fts5(
                title_tok,
                summary_tok,
                core_tok,
                body_tok,
                pitfalls_tok,
                rel_path_tok,
                root_key_tok,
                tokenize='unicode61 remove_diacritics 2'
            )
            """
        )
        # Weight hierarchy: Title (6.0) > TL;DR (4.0) > Principles/Method/Applicability (3.5)
        # > rel_path (2.0) > Body/Results/companions (1.5) > Pitfalls (1.0) > root_key (0.0).
        conn.execute(
            "INSERT INTO kb_fts(kb_fts, rank) VALUES ('rank', 'bm25(6.0, 4.0, 3.5, 1.5, 1.0, 2.0, 0.0)')"
        )
        conn.execute(
            "INSERT OR REPLACE INTO kb_meta(key, value) VALUES ('schema_version', ?)",
            (_SCHEMA_VERSION,),
        )


def _extract_card_search_fields(
    markdown_text: str,
    *,
    fallback_stem: str,
    companion_docs_text: str = "",
) -> tuple[str, str, str, str, str, str]:
    """Extract `(title, summary, core, body_excerpt, pitfalls, snippet)` in one pass."""
    cleaned = HTML_COMMENT_RE.sub("", markdown_text.lstrip("\ufeff"))
    title = ""
    lead_lines: list[str] = []
    core_lines: list[str] = []
    body_lines: list[str] = []
    pitfall_lines: list[str] = []
    current_bucket: list[str] | None = None
    active_fence: str | None = None

    for raw_line in cleaned.splitlines():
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
        if not title and raw_line.startswith("# ") and not raw_line.startswith("## "):
            title = raw_line[2:].strip()
            continue
        if title and raw_line.startswith("## ") and not raw_line.startswith("### "):
            heading_norm = raw_line[3:].strip().lower()
            if heading_norm in _CORE_HEADINGS:
                current_bucket = core_lines
            elif heading_norm in _PITFALL_HEADINGS:
                current_bucket = pitfall_lines
            else:
                current_bucket = body_lines
            continue
        if not stripped or not title:
            if current_bucket is None and title and not stripped:
                lead_lines.append("")
            continue
        if current_bucket is None:
            lead_lines.append(stripped)
        else:
            current_bucket.append(stripped)

    if companion_docs_text:
        body_lines.append(companion_docs_text)

    clean_title = " ".join(title.split()) or fallback_stem.replace("-", " ").capitalize()
    summary = extract_lead_summary("\n".join(lead_lines))
    core = " ".join(" ".join(core_lines).split())[:_MAX_CORE_CHARS]
    body_excerpt = " ".join(" ".join(body_lines).split())[:_MAX_BODY_EXCERPT_CHARS]
    pitfalls = " ".join(" ".join(pitfall_lines).split())[:_MAX_PITFALLS_CHARS]
    snippet_source = summary or core or body_excerpt or pitfalls
    snippet = (
        snippet_source
        if len(snippet_source) <= _MAX_SNIPPET_CHARS
        else snippet_source[: _MAX_SNIPPET_CHARS - 1].rstrip() + "…"
    )
    return clean_title, summary, core, body_excerpt, pitfalls, snippet


def _is_bundle_card_dir(directory: Path) -> Path | None:
    """Return `<dir>/<dir.name>.md` when `directory` is a page-bundle card folder (never a topic dir with `index.md`)."""
    idx = directory / INDEX_FILENAME
    if idx.exists() or idx.is_symlink():
        return None
    return _bundle_card_path(directory)


def _is_subtopic_slice_root(root: Path) -> bool:
    """Return `True` when `root` is a focused subtopic slice where cards or bundles live directly under `root`."""
    if is_multi_package_collection_dir(root):
        return False
    parent_idx = root.parent / INDEX_FILENAME
    if (
        root.parent != root
        and parent_idx.is_file()
        and not parent_idx.is_symlink()
        and not is_multi_package_collection_dir(root.parent)
    ):
        return True
    root_idx = root / INDEX_FILENAME
    if root_idx.is_file() and not root_idx.is_symlink():
        with suppress(OSError, UnicodeError):
            raw = HTML_COMMENT_RE.sub("", root_idx.read_text(encoding="utf-8").lstrip("\ufeff"))
            for raw_line in raw.splitlines():
                if m_bundle := _BUNDLE_INDEX_BULLET_RE.match(raw_line):
                    _, dir_slug, fname, _ = m_bundle.groups()
                    if fname != INDEX_FILENAME and dir_slug == fname.removesuffix(".md"):
                        return True
                elif m_cat := _CATEGORY_INDEX_BULLET_RE.match(raw_line):
                    _, fname, _ = m_cat.groups()
                    if fname != INDEX_FILENAME:
                        return True
        return False
    with suppress(OSError), os.scandir(root) as it:
        for entry in it:
            if (
                entry.is_file(follow_symlinks=False)
                and entry.name.endswith(".md")
                and entry.name != INDEX_FILENAME
                and not entry.name.upper().startswith("README")
                and not entry.name.startswith(".")
            ):
                return True
    return False


def _is_bundle_card_in_root(
    card_file: Path,
    root: Path,
    *,
    allow_root_bundles: bool = False,
) -> bool:
    """Return `True` when `card_file` is a `<slug>/<slug>.md` page-bundle main article under `root`."""
    parent = card_file.parent
    if (
        parent == root
        or (not allow_root_bundles and parent.parent == root)
        or card_file.suffix != ".md"
        or card_file.name == INDEX_FILENAME
        or card_file.stem != parent.name
    ):
        return False
    idx = parent / INDEX_FILENAME
    return not idx.exists() and not idx.is_symlink()


def _find_enclosing_card_in_root(
    path: Path,
    root: Path,
    *,
    allow_root_bundles: bool = False,
) -> Path | None:
    """Return the owning card if `path` sits inside a single-file `<slug>/` or page-bundle `<slug>/` subtree."""
    resolved_root = root.expanduser().resolve(strict=False)
    resolved_path = path.expanduser().resolve(strict=False)
    if not resolved_path.is_relative_to(resolved_root) or resolved_path == resolved_root:
        return None
    cur = (
        resolved_path
        if (resolved_path.is_dir() and not resolved_path.is_symlink())
        else resolved_path.parent
    )
    enclosing_card: Path | None = None
    while cur != resolved_root and cur.is_relative_to(resolved_root):
        if allow_root_bundles or cur.parent != resolved_root:
            sibling_card = cur.parent / f"{cur.name}.md"
            if sibling_card.is_file() and not sibling_card.is_symlink():
                enclosing_card = sibling_card.resolve(strict=False)
            bundle_card = _is_bundle_card_dir(cur)
            if (
                bundle_card is not None
                and resolved_path != cur.resolve(strict=False)
                and resolved_path != bundle_card.resolve(strict=False)
            ):
                enclosing_card = bundle_card.resolve(strict=False)
        cur = cur.parent
    return enclosing_card


def _scan_card_companions(
    card_file: Path,
    *,
    is_bundle: bool | None = None,
) -> tuple[tuple[str, ...], str, tuple[Path, ...]]:
    """Inspect `<card_dir>/<slug>/` (single-file) or `<slug>/` (page-bundle) companions."""
    if is_bundle is None:
        parent_idx = card_file.parent / INDEX_FILENAME
        effective_bundle = (
            card_file.parent.name == card_file.stem
            and not parent_idx.exists()
            and not parent_idx.is_symlink()
        )
    else:
        effective_bundle = is_bundle
    comp_dir = card_file.parent if effective_bundle else (card_file.parent / card_file.stem)
    if not comp_dir.is_dir() or comp_dir.is_symlink():
        return (), "", ()
    rel_names: list[str] = []
    md_files: list[tuple[str, Path]] = []
    sig_parts: list[str] = []
    stack: list[tuple[str, str]] = [(str(comp_dir), "")]
    while stack:
        cur_dir, rel_prefix = stack.pop()
        try:
            with os.scandir(cur_dir) as it:
                entries = sorted(it, key=lambda e: e.name)
        except OSError:
            continue
        for entry in entries:
            name = entry.name
            if name.startswith(".") or name in IGNORED_KNOWLEDGE_ASSET_NAMES:
                continue
            if effective_bundle and not rel_prefix and name in (card_file.name, INDEX_FILENAME):
                continue
            if entry.is_symlink():
                continue
            rel = f"{rel_prefix}/{name}" if rel_prefix else name
            if entry.is_dir(follow_symlinks=False):
                stack.append((entry.path, rel))
            elif entry.is_file(follow_symlinks=False):
                with suppress(OSError):
                    st = entry.stat(follow_symlinks=False)
                    rel_names.append(rel)
                    sig_parts.append(f"{rel}:{st.st_mtime_ns}:{st.st_size}")
                    if name.endswith(".md"):
                        md_files.append((rel, Path(entry.path)))
    if not rel_names:
        return (), "", ()
    rel_names.sort()
    md_files.sort(key=lambda item: item[0])
    sig_parts.sort()
    sig = hashlib.sha256("\n".join(sig_parts).encode("utf-8")).hexdigest()[:16]
    return tuple(rel_names), sig, tuple(path for _, path in md_files)


def _read_companion_markdown_excerpt(md_files: Sequence[Path]) -> str:
    """Read bounded searchable text from companion Markdown files under `<slug>/`."""
    if not md_files:
        return ""
    chunks: list[str] = []
    remaining = _MAX_COMPANION_DOC_CHARS
    for md_path in md_files:
        if remaining <= 0:
            break
        with suppress(OSError):
            raw = md_path.read_text(encoding="utf-8", errors="replace")
            cleaned = " ".join(HTML_COMMENT_RE.sub("", raw).split())
            if cleaned:
                chunks.append(cleaned[:remaining])
                remaining -= len(chunks[-1])
    return " ".join(chunks)


def _scan_card_files(
    root: Path, *, start_dir: Path | None = None
) -> dict[str, tuple[int, int, str, str]]:
    """Scan all single-file and page-bundle cards under `root` -> `{rel: (mtime, size, full_path, comp_sig)}`."""
    found: dict[str, tuple[int, int, str, str]] = {}
    raw_root = root.expanduser()
    if not raw_root.is_dir() or raw_root.is_symlink():
        return found
    resolved_root = raw_root.resolve()
    raw_base = start_dir.expanduser() if start_dir is not None else resolved_root
    if not raw_base.is_dir() or raw_base.is_symlink():
        return found
    base = raw_base.resolve()
    if not base.is_relative_to(resolved_root):
        return found
    allow_root_bundles = _is_subtopic_slice_root(resolved_root)
    if base != resolved_root:
        if (
            enclosing := _find_enclosing_card_in_root(
                base, resolved_root, allow_root_bundles=allow_root_bundles
            )
        ) is not None:
            with suppress(OSError):
                st = enclosing.stat(follow_symlinks=False)
                enc_bundle = _is_bundle_card_in_root(
                    enclosing, resolved_root, allow_root_bundles=allow_root_bundles
                )
                _, comp_sig, _ = _scan_card_companions(enclosing, is_bundle=enc_bundle)
                rel_posix = enclosing.relative_to(resolved_root).as_posix()
                found[rel_posix] = (st.st_mtime_ns, st.st_size, str(enclosing), comp_sig)
            return found
        if allow_root_bundles or base.parent != resolved_root:
            bundle_card = _is_bundle_card_dir(base)
            if bundle_card is not None:
                with suppress(OSError):
                    st = bundle_card.stat(follow_symlinks=False)
                    _, comp_sig, _ = _scan_card_companions(bundle_card, is_bundle=True)
                    rel_posix = bundle_card.relative_to(resolved_root).as_posix()
                    found[rel_posix] = (st.st_mtime_ns, st.st_size, str(bundle_card), comp_sig)
                return found

    init_rel = "" if base == resolved_root else base.relative_to(resolved_root).as_posix()
    stack: list[tuple[str, str]] = [(str(base), init_rel)]
    while stack:
        cur_dir, rel_dir = stack.pop()
        is_root = rel_dir == ""
        can_have_direct_cards = (not is_root) or allow_root_bundles
        md_entries: list[tuple[str, str, os.stat_result]] = []
        subdir_entries: list[tuple[str, str]] = []
        try:
            with os.scandir(cur_dir) as it:
                for entry in it:
                    name = entry.name
                    if name.startswith(".") or name in IGNORED_KNOWLEDGE_ASSET_NAMES:
                        continue
                    if entry.is_symlink():
                        continue
                    if entry.is_file(follow_symlinks=False):
                        if (
                            can_have_direct_cards
                            and name.endswith(".md")
                            and name != INDEX_FILENAME
                            and not (is_root and name.upper().startswith("README"))
                        ):
                            st = entry.stat(follow_symlinks=False)
                            md_entries.append((name, entry.path, st))
                    elif entry.is_dir(follow_symlinks=False):
                        subdir_entries.append((name, entry.path))
        except OSError:
            continue

        card_stems = {name[:-3] for name, _, _ in md_entries}
        subdir_names = {name for name, _ in subdir_entries}
        for name, full_path, st in md_entries:
            rel_posix = f"{rel_dir}/{name}" if rel_dir else name
            stem = name[:-3]
            comp_sig = ""
            if stem in subdir_names:
                _, comp_sig, _ = _scan_card_companions(Path(full_path), is_bundle=False)
            found[rel_posix] = (st.st_mtime_ns, st.st_size, full_path, comp_sig)
        for name, full_path in subdir_entries:
            if can_have_direct_cards and name in card_stems:
                continue
            if can_have_direct_cards:
                bundle_card = _is_bundle_card_dir(Path(full_path))
                if bundle_card is not None:
                    with suppress(OSError):
                        st = bundle_card.stat(follow_symlinks=False)
                        _, comp_sig, _ = _scan_card_companions(bundle_card, is_bundle=True)
                        rel_posix = (
                            f"{rel_dir}/{name}/{bundle_card.name}"
                            if rel_dir
                            else f"{name}/{bundle_card.name}"
                        )
                        found[rel_posix] = (st.st_mtime_ns, st.st_size, str(bundle_card), comp_sig)
                    continue
            next_rel = f"{rel_dir}/{name}" if rel_dir else name
            stack.append((full_path, next_rel))
    return found


def _stat_root_index(root: Path) -> tuple[int, int]:
    idx = root / INDEX_FILENAME
    with suppress(OSError):
        if idx.is_file() and not idx.is_symlink():
            st = idx.stat(follow_symlinks=False)
            return st.st_mtime_ns, st.st_size
    return 0, 0


def _prepare_card_row(
    *,
    rel_posix: str,
    full_path: Path,
    mtime_ns: int,
    size_bytes: int,
    is_bundle: bool | None = None,
) -> _PreparedCardRow | None:
    """Read card + companion docs and tokenize entirely outside any SQLite write lock."""
    try:
        raw_text = full_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None
    comp_names, comp_sig, comp_md_files = _scan_card_companions(full_path, is_bundle=is_bundle)
    comp_excerpt = _read_companion_markdown_excerpt(comp_md_files)
    title, summary, core, body_excerpt, pitfalls, snippet = _extract_card_search_fields(
        raw_text,
        fallback_stem=full_path.stem,
        companion_docs_text=comp_excerpt,
    )
    return _PreparedCardRow(
        rel_posix=rel_posix,
        mtime_ns=mtime_ns,
        size_bytes=size_bytes,
        companions_sig=comp_sig,
        companions_json=json.dumps(list(comp_names), ensure_ascii=False),
        title=title,
        summary=summary,
        snippet=snippet,
        title_tok=tokenize_bilingual(title),
        summary_tok=tokenize_bilingual(summary),
        core_tok=tokenize_bilingual(core),
        body_tok=tokenize_bilingual(body_excerpt),
        pitfalls_tok=tokenize_bilingual(pitfalls),
        rel_tok=tokenize_bilingual(rel_posix.removesuffix(".md")),
    )


def _apply_prepared_row(
    conn: sqlite3.Connection,
    *,
    root_str: str,
    root_tok: str,
    row: _PreparedCardRow,
) -> bool:
    """Write one pre-tokenized `_PreparedCardRow` inside an active SQLite write transaction.

    Resolves the live `doc_id` inside the write lock so concurrent indexers never collide on
    `(root_path, rel_path)` or leave orphaned FTS5 rows. Returns `True` on insert, `False` on update.
    """
    existing = conn.execute(
        "SELECT doc_id FROM kb_docs WHERE root_path = ? AND rel_path = ?",
        (root_str, row.rel_posix),
    ).fetchone()
    if existing is not None:
        doc_id = int(existing[0])
        conn.execute(
            """
            UPDATE kb_docs
            SET mtime_ns = ?, size_bytes = ?, companions_sig = ?, companions_json = ?,
                title = ?, summary = ?, snippet = ?
            WHERE doc_id = ?
            """,
            (
                row.mtime_ns,
                row.size_bytes,
                row.companions_sig,
                row.companions_json,
                row.title,
                row.summary,
                row.snippet,
                doc_id,
            ),
        )
        conn.execute("DELETE FROM kb_fts WHERE rowid = ?", (doc_id,))
        inserted = False
    else:
        cursor = conn.execute(
            """
            INSERT INTO kb_docs(
                root_path, rel_path, mtime_ns, size_bytes, companions_sig, companions_json,
                title, summary, snippet
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                root_str,
                row.rel_posix,
                row.mtime_ns,
                row.size_bytes,
                row.companions_sig,
                row.companions_json,
                row.title,
                row.summary,
                row.snippet,
            ),
        )
        doc_id = int(cursor.lastrowid or 0)
        inserted = True

    conn.execute(
        """
        INSERT INTO kb_fts(
            rowid, title_tok, summary_tok, core_tok, body_tok,
            pitfalls_tok, rel_path_tok, root_key_tok
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            doc_id,
            row.title_tok,
            row.summary_tok,
            row.core_tok,
            row.body_tok,
            row.pitfalls_tok,
            row.rel_tok,
            root_tok,
        ),
    )
    return inserted


def _prune_orphan_roots(conn: sqlite3.Connection) -> int:
    """Remove `kb_roots` / `kb_docs` / `kb_fts` rows whose on-disk root directory no longer exists."""
    rows = conn.execute("SELECT root_path FROM kb_roots").fetchall()
    orphan_roots = [str(r[0]) for r in rows if not Path(str(r[0])).is_dir()]
    if not orphan_roots:
        return 0
    removed = 0
    with _write_tx(conn):
        for root_str in orphan_roots:
            doc_ids = [
                int(r[0])
                for r in conn.execute(
                    "SELECT doc_id FROM kb_docs WHERE root_path = ?",
                    (root_str,),
                ).fetchall()
            ]
            for doc_id in doc_ids:
                conn.execute("DELETE FROM kb_fts WHERE rowid = ?", (doc_id,))
            conn.execute("DELETE FROM kb_docs WHERE root_path = ?", (root_str,))
            conn.execute("DELETE FROM kb_roots WHERE root_path = ?", (root_str,))
            removed += 1
    return removed


def _prefix_range_bounds(prefix: str) -> tuple[str, str]:
    """Return `(lower_inclusive, upper_exclusive)` B-tree bounds for `rel_path` under `prefix/`."""
    low = f"{prefix}/"
    # ASCII `'/'` is 47; `'0'` is 48, so `[prefix + '/', prefix + '0')` matches every `prefix/...`.
    high = f"{prefix}0"
    return low, high


def _sync_single_root(
    conn: sqlite3.Connection,
    root: Path,
    *,
    dirty_paths: Iterable[Path | str] | None = None,
) -> tuple[int, int, int, int]:
    root_str = str(root)
    root_tok = _root_key_token(root_str)
    allow_root_bundles = _is_subtopic_slice_root(root)
    added = updated = removed = unchanged = 0

    if dirty_paths is not None:
        # Cold-root guard: never run an incremental `dirty_paths` write on an unindexed root,
        # otherwise `kb_roots.doc_count` would be written as 1 and silently drop all other cards.
        root_row = conn.execute(
            "SELECT index_mtime_ns, index_size FROM kb_roots WHERE root_path = ?",
            (root_str,),
        ).fetchone()
        if root_row is not None:
            candidate_card_rels: set[str] = set()
            deleted_dir_prefixes: set[str] = set()
            for raw in dirty_paths:
                raw_p = Path(raw)
                cand = (
                    raw_p.expanduser().resolve(strict=False)
                    if raw_p.is_absolute()
                    else (root / raw_p).resolve(strict=False)
                )
                if not cand.is_relative_to(root) or cand == root:
                    continue
                if (
                    enclosing_card := _find_enclosing_card_in_root(
                        cand, root, allow_root_bundles=allow_root_bundles
                    )
                ) is not None:
                    candidate_card_rels.add(enclosing_card.relative_to(root).as_posix())
                    continue
                rel = cand.relative_to(root).as_posix()
                if (
                    not rel
                    or rel == "."
                    or rel == INDEX_FILENAME
                    or rel.endswith(f"/{INDEX_FILENAME}")
                ):
                    continue
                if cand.is_dir() and not cand.is_symlink():
                    for sub_rel in _scan_card_files(root, start_dir=cand):
                        candidate_card_rels.add(sub_rel)
                    continue
                if rel.endswith(".md"):
                    if (allow_root_bundles or "/" in rel) and not (
                        "/" not in rel and cand.name.upper().startswith("README")
                    ):
                        candidate_card_rels.add(rel)
                elif not cand.exists():
                    deleted_dir_prefixes.add(rel.strip("/"))

            idx_mtime, idx_size = _stat_root_index(root)
            sorted_dir_prefixes = sorted(deleted_dir_prefixes)
            sorted_candidate_rels = sorted(candidate_card_rels)

            # Prepare all disk reads & tokenization OUTSIDE `_write_tx(conn)`.
            to_prepare: list[tuple[str, Path, int, int, bool]] = []
            to_delete_rels: list[str] = []
            ghost_delete_prefixes: list[tuple[str, str | None]] = []
            needs_write = int(root_row[0]) != idx_mtime or int(root_row[1]) != idx_size

            for dir_prefix in sorted_dir_prefixes:
                lo, hi = _prefix_range_bounds(dir_prefix)
                if conn.execute(
                    "SELECT 1 FROM kb_docs WHERE root_path = ? AND rel_path >= ? AND rel_path < ? LIMIT 1",
                    (root_str, lo, hi),
                ).fetchone():
                    needs_write = True

            for rel in sorted_candidate_rels:
                row = conn.execute(
                    "SELECT mtime_ns, size_bytes, companions_sig FROM kb_docs WHERE root_path = ? AND rel_path = ?",
                    (root_str, rel),
                ).fetchone()
                card_file = root / rel
                if card_file.is_file() and not card_file.is_symlink():
                    card_is_bundle = _is_bundle_card_in_root(
                        card_file, root, allow_root_bundles=allow_root_bundles
                    )
                    if card_is_bundle:
                        bundle_prefix = rel.rsplit("/", 1)[0]
                        lo, hi = _prefix_range_bounds(bundle_prefix)
                        if conn.execute(
                            "SELECT 1 FROM kb_docs WHERE root_path = ? AND rel_path >= ? AND rel_path < ? AND rel_path != ? LIMIT 1",
                            (root_str, lo, hi, rel),
                        ).fetchone():
                            ghost_delete_prefixes.append((bundle_prefix, rel))
                            needs_write = True
                    else:
                        stem_prefix = rel.removesuffix(".md")
                        lo, hi = _prefix_range_bounds(stem_prefix)
                        if conn.execute(
                            "SELECT 1 FROM kb_docs WHERE root_path = ? AND rel_path >= ? AND rel_path < ? LIMIT 1",
                            (root_str, lo, hi),
                        ).fetchone():
                            ghost_delete_prefixes.append((stem_prefix, None))
                            needs_write = True
                    st = card_file.stat(follow_symlinks=False)
                    _, comp_sig, _ = _scan_card_companions(card_file, is_bundle=card_is_bundle)
                    if (
                        row is not None
                        and int(row[0]) == st.st_mtime_ns
                        and int(row[1]) == st.st_size
                        and str(row[2]) == comp_sig
                    ):
                        unchanged += 1
                        continue
                    needs_write = True
                    to_prepare.append((rel, card_file, st.st_mtime_ns, st.st_size, card_is_bundle))
                elif row is not None:
                    needs_write = True
                    to_delete_rels.append(rel)

            if not needs_write:
                return 0, 0, 0, unchanged

            prepared_rows: list[_PreparedCardRow] = []
            for rel, card_file, mtime_ns, size_bytes, card_is_bundle in to_prepare:
                if (
                    prep := _prepare_card_row(
                        rel_posix=rel,
                        full_path=card_file,
                        mtime_ns=mtime_ns,
                        size_bytes=size_bytes,
                        is_bundle=card_is_bundle,
                    )
                ) is not None:
                    prepared_rows.append(prep)

            with _write_tx(conn):
                for dir_prefix in sorted_dir_prefixes:
                    lo, hi = _prefix_range_bounds(dir_prefix)
                    stale_rows = conn.execute(
                        "SELECT doc_id FROM kb_docs WHERE root_path = ? AND rel_path >= ? AND rel_path < ?",
                        (root_str, lo, hi),
                    ).fetchall()
                    for (doc_id,) in stale_rows:
                        conn.execute("DELETE FROM kb_fts WHERE rowid = ?", (int(doc_id),))
                        conn.execute("DELETE FROM kb_docs WHERE doc_id = ?", (int(doc_id),))
                        removed += 1

                for ghost_prefix, keep_rel in ghost_delete_prefixes:
                    lo, hi = _prefix_range_bounds(ghost_prefix)
                    if keep_rel is not None:
                        stale_rows = conn.execute(
                            "SELECT doc_id FROM kb_docs WHERE root_path = ? AND rel_path >= ? AND rel_path < ? AND rel_path != ?",
                            (root_str, lo, hi, keep_rel),
                        ).fetchall()
                    else:
                        stale_rows = conn.execute(
                            "SELECT doc_id FROM kb_docs WHERE root_path = ? AND rel_path >= ? AND rel_path < ?",
                            (root_str, lo, hi),
                        ).fetchall()
                    for (doc_id,) in stale_rows:
                        conn.execute("DELETE FROM kb_fts WHERE rowid = ?", (int(doc_id),))
                        conn.execute("DELETE FROM kb_docs WHERE doc_id = ?", (int(doc_id),))
                        removed += 1

                for rel in to_delete_rels:
                    existing = conn.execute(
                        "SELECT doc_id FROM kb_docs WHERE root_path = ? AND rel_path = ?",
                        (root_str, rel),
                    ).fetchone()
                    if existing is not None:
                        doc_id = int(existing[0])
                        conn.execute("DELETE FROM kb_fts WHERE rowid = ?", (doc_id,))
                        conn.execute("DELETE FROM kb_docs WHERE doc_id = ?", (doc_id,))
                        removed += 1

                for prep in prepared_rows:
                    if _apply_prepared_row(conn, root_str=root_str, root_tok=root_tok, row=prep):
                        added += 1
                    else:
                        updated += 1

                doc_count = int(
                    conn.execute(
                        "SELECT COUNT(*) FROM kb_docs WHERE root_path = ?",
                        (root_str,),
                    ).fetchone()[0]
                )
                conn.execute(
                    """
                    INSERT OR REPLACE INTO kb_roots(root_path, index_mtime_ns, index_size, doc_count)
                    VALUES (?, ?, ?, ?)
                    """,
                    (root_str, idx_mtime, idx_size, doc_count),
                )
            return added, updated, removed, unchanged

    # Full-root incremental diff: scan disk and prepare tokenized records strictly OUTSIDE SQLite write locks.
    live_cards = _scan_card_files(root)
    idx_mtime, idx_size = _stat_root_index(root)
    ro_existing = conn.execute(
        "SELECT rel_path, mtime_ns, size_bytes, companions_sig FROM kb_docs WHERE root_path = ?",
        (root_str,),
    ).fetchall()
    ro_root = conn.execute(
        "SELECT index_mtime_ns, index_size, doc_count FROM kb_roots WHERE root_path = ?",
        (root_str,),
    ).fetchone()
    existing_map: dict[str, tuple[int, int, str]] = {
        str(rel): (int(mtime), int(size), str(comp_sig))
        for rel, mtime, size, comp_sig in ro_existing
    }
    if (
        ro_root is not None
        and int(ro_root[0]) == idx_mtime
        and int(ro_root[1]) == idx_size
        and int(ro_root[2]) == len(live_cards)
        and len(existing_map) == len(live_cards)
        and all(
            (live := live_cards.get(rel)) is not None
            and live[0] == mtime
            and live[1] == size
            and live[3] == comp_sig
            for rel, (mtime, size, comp_sig) in existing_map.items()
        )
    ):
        return 0, 0, 0, len(live_cards)

    to_delete_rels = [rel for rel in existing_map if rel not in live_cards]
    to_upsert: list[tuple[str, int, int, Path]] = []
    for rel, (mtime_ns, size_bytes, full_path_str, comp_sig) in live_cards.items():
        prev = existing_map.get(rel)
        if (
            prev is not None
            and prev[0] == mtime_ns
            and prev[1] == size_bytes
            and prev[2] == comp_sig
        ):
            unchanged += 1
            continue
        to_upsert.append((rel, mtime_ns, size_bytes, Path(full_path_str)))

    # Delete removed rows in bounded transactions, resolving live `doc_id` inside the write lock.
    for start in range(0, len(to_delete_rels), _WRITE_BATCH_SIZE):
        batch_rels = to_delete_rels[start : start + _WRITE_BATCH_SIZE]
        with _write_tx(conn):
            for rel in batch_rels:
                existing = conn.execute(
                    "SELECT doc_id FROM kb_docs WHERE root_path = ? AND rel_path = ?",
                    (root_str, rel),
                ).fetchone()
                if existing is not None:
                    doc_id = int(existing[0])
                    conn.execute("DELETE FROM kb_fts WHERE rowid = ?", (doc_id,))
                    conn.execute("DELETE FROM kb_docs WHERE doc_id = ?", (doc_id,))
                    removed += 1

    # Read files and tokenize outside the write lock in bounded chunks so 100k-card rebuilds
    # never hold `BEGIN IMMEDIATE` across disk I/O.
    for start in range(0, len(to_upsert), _WRITE_BATCH_SIZE):
        chunk = to_upsert[start : start + _WRITE_BATCH_SIZE]
        prepared_chunk: list[_PreparedCardRow] = []
        for rel, mtime_ns, size_bytes, full_path in chunk:
            card_is_bundle = _is_bundle_card_in_root(
                full_path, root, allow_root_bundles=allow_root_bundles
            )
            if (
                prep := _prepare_card_row(
                    rel_posix=rel,
                    full_path=full_path,
                    mtime_ns=mtime_ns,
                    size_bytes=size_bytes,
                    is_bundle=card_is_bundle,
                )
            ) is not None:
                prepared_chunk.append(prep)
        if not prepared_chunk:
            continue
        with _write_tx(conn):
            for prep in prepared_chunk:
                if _apply_prepared_row(conn, root_str=root_str, root_tok=root_tok, row=prep):
                    added += 1
                else:
                    updated += 1

    with _write_tx(conn):
        doc_count = int(
            conn.execute(
                "SELECT COUNT(*) FROM kb_docs WHERE root_path = ?",
                (root_str,),
            ).fetchone()[0]
        )
        conn.execute(
            """
            INSERT OR REPLACE INTO kb_roots(root_path, index_mtime_ns, index_size, doc_count)
            VALUES (?, ?, ?, ?)
            """,
            (root_str, idx_mtime, idx_size, doc_count),
        )
    return added, updated, removed, unchanged


def _ensure_roots_synced(
    target_db: Path,
    roots: Sequence[Path],
    *,
    sync: _SyncMode,
    session_directory: Path | None,
) -> None:
    """Single-flight DB init and incremental sync so 30+ `t=0` readers never race WAL/FTS5 writes."""
    with _DB_SYNC_STATE_LOCK:
        is_init = target_db in _INITIALIZED_DBS
        known_roots = set(_DB_ROOT_FRESHNESS.get(target_db, ()))
    if is_init and target_db.is_file():
        if sync == "never" and all(str(r) in known_roots for r in roots):
            return
        if sync == "auto" and all(_root_is_fresh_in_memory(target_db, r) for r in roots):
            return

    with _db_sync_lock(target_db):
        with _DB_SYNC_STATE_LOCK:
            is_init = target_db in _INITIALIZED_DBS
            known_roots = set(_DB_ROOT_FRESHNESS.get(target_db, ()))
        if is_init and not target_db.is_file():
            _invalidate_db_sync_state(target_db)
            is_init = False
            known_roots = set()
        if is_init and sync == "never" and all(str(r) in known_roots for r in roots):
            return
        if (
            is_init
            and sync == "auto"
            and all(_root_is_fresh_in_memory(target_db, r) for r in roots)
        ):
            return

        conn = _open_search_db(target_db)
        try:
            with _DB_SYNC_STATE_LOCK:
                _INITIALIZED_DBS.add(target_db)
            mutated = False
            for root in roots:
                root_str = str(root)
                immutable = _is_immutable_mounted_root(root, session_directory=session_directory)
                idx_mtime, idx_size = _stat_root_index(root)
                row = conn.execute(
                    "SELECT index_mtime_ns, index_size, doc_count FROM kb_roots WHERE root_path = ?",
                    (root_str,),
                ).fetchone()
                needs_sync = False
                if row is None or sync == "always":
                    needs_sync = True
                elif sync == "auto":
                    prev_mtime, prev_size, prev_count = int(row[0]), int(row[1]), int(row[2])
                    if (
                        idx_mtime != prev_mtime
                        or idx_size != prev_size
                        or (not immutable and prev_count <= _AUTO_FAST_SYNC_DOC_THRESHOLD)
                    ):
                        needs_sync = True
                if needs_sync:
                    added, updated, removed, _ = _sync_single_root(conn, root)
                    if row is None or added > 0 or updated > 0 or removed > 0:
                        mutated = True
                    idx_mtime, idx_size = _stat_root_index(root)
                if row is not None or needs_sync:
                    _record_root_freshness(
                        target_db,
                        root,
                        idx_mtime=idx_mtime,
                        idx_size=idx_size,
                        is_immutable=immutable,
                    )
            if mutated:
                _prune_orphan_roots(conn)
        finally:
            conn.close()


def sync_knowledge_search_index(
    roots: Sequence[Path | str] | Path | str,
    *,
    db_path: Path | None = None,
    session_directory: Path | None = None,
    dirty_paths: Iterable[Path | str] | None = None,
) -> KnowledgeSearchSyncStats:
    """Incrementally synchronize one or more pure-Markdown knowledge roots into the local FTS5 cache."""
    resolved_roots = _normalize_roots(roots)
    target_db = _ensure_db_outside_roots(
        db_path
        if db_path is not None
        else default_knowledge_search_db_path(resolved_roots, session_directory=session_directory),
        resolved_roots,
    )
    if not resolved_roots:
        return KnowledgeSearchSyncStats(db_path=target_db)

    with _db_sync_lock(target_db):
        conn = _open_search_db(target_db)
        total_added = total_updated = total_removed = total_unchanged = 0
        try:
            with _DB_SYNC_STATE_LOCK:
                _INITIALIZED_DBS.add(target_db)
            for root in resolved_roots:
                a, u, r, un = _sync_single_root(conn, root, dirty_paths=dirty_paths)
                total_added += a
                total_updated += u
                total_removed += r
                total_unchanged += un
                idx_mtime, idx_size = _stat_root_index(root)
                _record_root_freshness(
                    target_db,
                    root,
                    idx_mtime=idx_mtime,
                    idx_size=idx_size,
                    is_immutable=_is_immutable_mounted_root(
                        root, session_directory=session_directory
                    ),
                )
            if dirty_paths is None or total_added > 0 or total_updated > 0 or total_removed > 0:
                _prune_orphan_roots(conn)
        finally:
            conn.close()
    return KnowledgeSearchSyncStats(
        db_path=target_db,
        added=total_added,
        updated=total_updated,
        removed=total_removed,
        unchanged=total_unchanged,
    )


def _build_fts_queries(query: str) -> tuple[str | None, str | None]:
    raw_tokens = tokenize_bilingual(query).split()
    unique_tokens: list[str] = []
    seen: set[str] = set()
    for tok in raw_tokens:
        if tok not in seen:
            seen.add(tok)
            unique_tokens.append(tok)
            if len(unique_tokens) >= _MAX_QUERY_TOKENS:
                break
    if not unique_tokens:
        return None, None
    quoted = [f'"{tok}"' for tok in unique_tokens]
    and_expr = " ".join(quoted)
    or_expr = " OR ".join(quoted) if len(quoted) > 1 else None
    return and_expr, or_expr


def _resolve_root_prefix_filters(
    resolved_roots: Sequence[Path],
    root_meta: Mapping[Path, tuple[str, str]],
    clean_prefix_stem: str,
) -> list[tuple[Path, str | None]]:
    """Map `path_prefix` onto `(root, rel_prefix_or_none)` honoring `<pkg>/<subtopic>` and bare prefixes."""
    if not clean_prefix_stem:
        return [(root, None) for root in resolved_roots]

    low_prefix = clean_prefix_stem.lower()
    pkg_matched: list[tuple[Path, str | None]] = []
    known_top_packages: set[str] = set()
    for root in resolved_roots:
        _, pkg_label = root_meta[root]
        norm_pkg = pkg_label.strip("/").lower()
        if norm_pkg:
            known_top_packages.add(norm_pkg.split("/", 1)[0])
        if not norm_pkg:
            continue
        if low_prefix == norm_pkg or norm_pkg.startswith(f"{low_prefix}/"):
            pkg_matched.append((root, None))
        elif low_prefix.startswith(f"{norm_pkg}/"):
            tail = clean_prefix_stem[len(norm_pkg) + 1 :].strip("/")
            pkg_matched.append((root, tail or None))
    if pkg_matched:
        return pkg_matched

    # If caller explicitly named a mounted package prefix (e.g. `inference/nonexistent`) that
    # matches a top-level mounted package name, do not bleed into other packages.
    first_seg = low_prefix.split("/", 1)[0]
    if first_seg in known_top_packages:
        return []

    return [(root, clean_prefix_stem) for root in resolved_roots]


def search_knowledge(
    roots: Sequence[Path | str] | Path | str,
    query: str,
    *,
    limit: int = 10,
    path_prefix: str | None = None,
    db_path: Path | None = None,
    session_directory: Path | None = None,
    sync: _SyncMode = "auto",
    root_labels: Mapping[Path, tuple[str, str]] | None = None,
) -> list[KnowledgeSearchHit]:
    """Search pure-Markdown knowledge trees with bilingual EN+ZH SQLite FTS5 + BM25 ranking."""
    resolved_roots = _normalize_roots(roots)
    if not resolved_roots:
        return []
    bounded_limit = max(1, min(int(limit), 50))
    and_expr, or_expr = _build_fts_queries(query)
    if and_expr is None:
        return []

    clean_prefix = (path_prefix or "").strip().replace("\\", "/").strip("/")
    if clean_prefix and ".." in clean_prefix.split("/"):
        raise ValueError(f"Invalid path_prefix {path_prefix!r}: parent traversal is not allowed.")
    clean_prefix_stem = clean_prefix.removesuffix(".md") if clean_prefix else ""

    root_meta: dict[Path, tuple[str, str]] = {
        root: _infer_root_scope_and_package(
            root,
            session_directory=session_directory,
            root_labels=root_labels,
        )
        for root in resolved_roots
    }
    filtered_roots = _resolve_root_prefix_filters(resolved_roots, root_meta, clean_prefix_stem)
    if not filtered_roots:
        return []

    target_db = _ensure_db_outside_roots(
        db_path
        if db_path is not None
        else default_knowledge_search_db_path(resolved_roots, session_directory=session_directory),
        resolved_roots,
    )

    def _run_query(conn: sqlite3.Connection) -> list[KnowledgeSearchHit]:
        active_root_strs = [str(r) for r, _ in filtered_roots]
        root_tokens = [_root_key_token(r) for r in active_root_strs]
        # Only filter `root_key_tok` (BM25 weight 0.0) in FTS5; apply `path_prefix` purely via
        # B-tree range predicates on `kb_docs` so `path_prefix` never distorts BM25 scores.
        root_fts_clause = (
            "root_key_tok : (" + " OR ".join(f'"{tok}"' for tok in root_tokens) + ") AND "
        )

        filter_clauses: list[str] = []
        filter_params: list[object] = []
        has_rel_prefix = False
        for root, rel_pfx in filtered_roots:
            root_str = str(root)
            if rel_pfx is None:
                filter_clauses.append("d.root_path = ?")
                filter_params.append(root_str)
            else:
                has_rel_prefix = True
                lo, hi = _prefix_range_bounds(rel_pfx)
                filter_clauses.append(
                    "(d.root_path = ? AND ((d.rel_path >= ? AND d.rel_path < ?) OR d.rel_path = ?))"
                )
                filter_params.extend((root_str, lo, hi, f"{rel_pfx}.md"))
        where_sql = " OR ".join(filter_clauses)

        sql = (
            "SELECT d.root_path, d.rel_path, d.title, d.summary, d.snippet, d.companions_json, "
            "f.rank AS rank_score "
            "FROM ("
            "  SELECT rowid, rank FROM kb_fts WHERE kb_fts MATCH ? ORDER BY rank LIMIT ?"
            ") AS f "
            "JOIN kb_docs AS d ON d.doc_id = f.rowid "
            f"WHERE ({where_sql}) "
            "ORDER BY f.rank ASC "
            "LIMIT ?"
        )

        # Fetch extra candidates so B-tree prefix filtering never starves Top-K.
        inner_limits = (
            (max(bounded_limit * 8, 256), 4096) if has_rel_prefix else (max(bounded_limit * 4, 64),)
        )
        raw_hits: list[KnowledgeSearchHit] = []
        seen_keys: set[tuple[str, str]] = set()
        for expr in (and_expr, or_expr):
            if expr is None or raw_hits:
                break
            match_expr = f"{root_fts_clause}({expr})"
            for inner_limit in inner_limits:
                rows = conn.execute(
                    sql,
                    [match_expr, inner_limit, *filter_params, max(bounded_limit * 2, 20)],
                ).fetchall()
                for r_root, r_rel, r_title, r_summary, r_snippet, r_comp_json, r_score in rows:
                    key = (str(r_root), str(r_rel))
                    if key in seen_keys:
                        continue
                    root_path = Path(str(r_root))
                    card_path = root_path / str(r_rel)
                    if not card_path.is_file() or card_path.is_symlink():
                        continue
                    seen_keys.add(key)
                    scope, pkg_label = root_meta.get(root_path, ("mounted", root_path.name))
                    companions: tuple[str, ...] = ()
                    if isinstance(r_comp_json, str) and r_comp_json:
                        with suppress(json.JSONDecodeError, TypeError):
                            parsed_c = json.loads(r_comp_json)
                            if isinstance(parsed_c, list):
                                companions = tuple(str(x) for x in parsed_c if str(x).strip())
                    base_score = -float(r_score)
                    raw_hits.append(
                        KnowledgeSearchHit(
                            root=root_path,
                            relative_path=str(r_rel),
                            path=card_path,
                            title=str(r_title),
                            summary=str(r_summary),
                            score=round(base_score, 6),
                            snippet=str(r_snippet),
                            scope=scope,
                            package=pkg_label,
                            companions=companions,
                        )
                    )
                    if len(raw_hits) >= bounded_limit:
                        break
                if len(raw_hits) >= bounded_limit:
                    break

        return raw_hits[:bounded_limit]

    query_roots = [root for root, _ in filtered_roots]
    for attempt in range(2):
        conn: sqlite3.Connection | None = None
        try:
            _ensure_roots_synced(
                target_db,
                query_roots,
                sync=sync,
                session_directory=session_directory,
            )
            conn = _open_query_db(target_db)
            return _run_query(conn)
        except sqlite3.DatabaseError as error:
            if conn is not None:
                conn.close()
                conn = None
            is_corrupt = _is_corrupt_sqlite_error(error)
            is_missing_table = "no such table" in str(error).lower()
            if attempt == 0 and (is_corrupt or is_missing_table):
                with _db_sync_lock(target_db):
                    if is_corrupt:
                        _remove_sqlite_files(target_db)
                    else:
                        _invalidate_db_sync_state(target_db)
                continue
            raise
        finally:
            if conn is not None:
                with suppress(Exception):
                    conn.close()
    return []


async def search_agent_knowledge(
    query: Annotated[
        str,
        Field(description="Search keywords or phrase in English or Chinese."),
    ],
    limit: Annotated[
        int,
        Field(default=10, ge=1, le=30, description="Maximum number of ranked cards to return."),
    ] = 10,
    path_prefix: Annotated[
        str | None,
        Field(
            default=None,
            description=(
                "Optional `<package>/<subtopic>`, `<package>`, `session`, or relative directory "
                "prefix filter (for example `inference/kernels`, `gpu/sm90`, or `kernels`)."
            ),
        ),
    ] = None,
    *,
    caller: BaseAgent,
) -> dict[str, object]:
    """Search session and mounted knowledge cards (plus companion Markdown docs) via FTS5 + BM25."""
    if hasattr(caller, "knowledge_search_specs"):
        specs = caller.knowledge_search_specs()
        roots = tuple(root for root, _, _ in specs)
        root_labels = {root: (scope, pkg) for root, scope, pkg in specs}
    else:
        roots = caller.knowledge_search_roots()
        root_labels = None
    if not roots:
        return {"query": query, "total_returned": 0, "hits": []}
    search_session_dir = resolve_knowledge_search_session_dir(caller.base_workflow)
    hits = await asyncio.to_thread(
        search_knowledge,
        roots,
        query,
        limit=limit,
        path_prefix=path_prefix,
        session_directory=search_session_dir,
        root_labels=root_labels,
    )
    compact_hits: list[dict[str, object]] = []
    for hit in hits:
        rel_display = (
            f"{hit.package}/{hit.relative_path}"
            if hit.package and hit.scope != "session"
            else hit.relative_path
        )
        entry: dict[str, object] = {
            "scope": hit.scope,
            "package": hit.package,
            "relative_path": rel_display,
            "path": str(hit.path),
            "title": hit.title,
            "snippet": hit.snippet,
            "score": hit.score,
        }
        if hit.companions:
            entry["companions"] = list(hit.companions)
        compact_hits.append(entry)
    return {
        "query": query,
        "total_returned": len(compact_hits),
        "hits": compact_hits,
    }


search_agent_knowledge.__name__ = "search_knowledge"
