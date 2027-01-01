# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Pure generic Jinja2 template rendering, in-memory snapshot caching, and extension hooks."""

from __future__ import annotations

import dataclasses
import os
import threading
from collections import OrderedDict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any

from jinja2 import (
    BaseLoader,
    ChoiceLoader,
    Environment,
    PrefixLoader,
    StrictUndefined,
    TemplateNotFound,
    Undefined,
)
from jinja2.loaders import split_template_path
from loguru import logger
from pydantic import BaseModel

from forersi.utils.paths import safe_expanduser

__all__ = [
    "build_prompt_environment",
    "invalidate_prompt_template_snapshots",
    "merge_prompts",
    "prompt_json_default",
    "register_prompt_filters",
    "register_prompt_prefix_resolver",
    "render_prompt",
    "render_prompt_from_dirs",
]

_MAX_SNAPSHOT_TEMPLATE_BYTES = 2 * 1024 * 1024
_MAX_SNAPSHOT_STORE_ENTRIES = 128
_FORERSI_PACKAGE_ROOT = Path(__file__).resolve().parent.parent
_SNAPSHOT_SKIPPED_DIR_NAMES: frozenset[str] = frozenset(
    {"__pycache__", ".git", ".mypy_cache", ".pytest_cache", ".ruff_cache"}
)

_EXTENSION_LOCK = threading.RLock()
_REGISTERED_FILTERS: dict[str, Callable[..., Any]] = {}
_DISCOVER_PREFIXES_FN: Callable[[], Mapping[str, Path]] | None = None
_SCAN_DECLARED_NAME_FN: Callable[[Path], str | None] | None = None
_SHARED_FALLBACK_DIRS: tuple[Path, ...] = ()


def register_prompt_filters(filters: Mapping[str, Callable[..., Any]]) -> None:
    """Register domain-layer Jinja2 filters applied to every created prompt `Environment`."""
    with _EXTENSION_LOCK:
        _REGISTERED_FILTERS.update(filters)


def register_prompt_prefix_resolver(
    *,
    discover_prefixes: Callable[[], Mapping[str, Path]] | None = None,
    scan_declared_name: Callable[[Path], str | None] | None = None,
    shared_fallback_dirs: Sequence[Path] = (),
) -> None:
    """Register domain-layer template prefix discovery and shared fallback prompt roots."""
    global _DISCOVER_PREFIXES_FN, _SCAN_DECLARED_NAME_FN, _SHARED_FALLBACK_DIRS
    with _EXTENSION_LOCK:
        if discover_prefixes is not None:
            _DISCOVER_PREFIXES_FN = discover_prefixes
        if scan_declared_name is not None:
            _SCAN_DECLARED_NAME_FN = scan_declared_name
        if shared_fallback_dirs:
            _SHARED_FALLBACK_DIRS = tuple(
                safe_expanduser(path).resolve() for path in shared_fallback_dirs
            )


@dataclass(frozen=True, slots=True)
class _DirectoryTemplateSnapshot:
    """Immutable in-memory snapshot of all template files under one resolved directory root."""

    root: Path
    generation: int
    templates: Mapping[str, str]
    declared_workflow_name: str | None = None


class _TemplateSnapshotStore:
    """Thread-safe in-memory snapshot cache protecting editable-install sessions from disk drift.

    First-access snapshotting captures the entire template tree under each mounted directory root
    so late-rendered templates (including transitive `{% include %}` and `{% extends %}` targets)
    stay consistent with the in-memory Python classes even if `git pull` or branch switches mutate
    the source checkout mid-run. Only explicit `runtime/active_workflow.json` switch or dynamic reload calls invoke
    `invalidate(...)` for the reloaded package paths.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._generation = 0
        self._snapshots: OrderedDict[Path, _DirectoryTemplateSnapshot] = OrderedDict()

    def snapshot_directory(self, directory: Path) -> _DirectoryTemplateSnapshot:
        """Return the cached snapshot for `directory`, capturing it from disk on first access."""
        resolved = safe_expanduser(directory).resolve()
        with self._lock:
            cached = self._snapshots.get(resolved)
            if cached is not None:
                self._snapshots.move_to_end(resolved)
                return cached

        templates: dict[str, str] = {}
        if resolved.is_dir():
            for walk_root, dirnames, filenames in os.walk(resolved, followlinks=False):
                root_path = Path(walk_root)
                dirnames[:] = sorted(
                    d
                    for d in dirnames
                    if not d.startswith(".")
                    and d not in _SNAPSHOT_SKIPPED_DIR_NAMES
                    and not (root_path / d).is_symlink()
                )
                for filename in sorted(filenames):
                    if filename.startswith("."):
                        continue
                    file_path = root_path / filename
                    try:
                        if file_path.is_symlink():
                            target = file_path.resolve(strict=True)
                            if not target.is_relative_to(resolved) or not target.is_file():
                                continue
                            read_target = target
                        else:
                            if not file_path.is_file():
                                continue
                            read_target = file_path
                        if read_target.stat().st_size > _MAX_SNAPSHOT_TEMPLATE_BYTES:
                            continue
                        source = read_target.read_text(encoding="utf-8-sig")
                    except (OSError, RuntimeError, UnicodeDecodeError) as error:
                        logger.debug("Skipping unreadable prompt asset {}: {}", file_path, error)
                        continue
                    rel_parts = file_path.relative_to(resolved).parts
                    templates["/".join(rel_parts)] = source
        with _EXTENSION_LOCK:
            scan_fn = _SCAN_DECLARED_NAME_FN
        declared_name = scan_fn(resolved) if scan_fn is not None else None

        with self._lock:
            existing = self._snapshots.get(resolved)
            if existing is not None:
                self._snapshots.move_to_end(resolved)
                return existing
            self._generation += 1
            snapshot = _DirectoryTemplateSnapshot(
                root=resolved,
                generation=self._generation,
                templates=templates,
                declared_workflow_name=declared_name,
            )
            self._snapshots[resolved] = snapshot
            self._snapshots.move_to_end(resolved)
            while len(self._snapshots) > _MAX_SNAPSHOT_STORE_ENTRIES:
                self._snapshots.popitem(last=False)
            return snapshot

    def has_snapshot(self, directory: Path) -> bool:
        """Return `True` when `directory` already has an active in-memory template snapshot."""
        resolved = safe_expanduser(directory).resolve()
        with self._lock:
            return resolved in self._snapshots

    def is_current(self, directory: Path, generation: int) -> bool:
        """Return `True` when `directory`'s active snapshot still matches `generation`."""
        with self._lock:
            snap = self._snapshots.get(directory)
            return snap is not None and snap.generation == generation

    def invalidate(self, paths: Sequence[str | Path] | None = None) -> int:
        """Evict cached directory snapshots globally (`paths=None`) or overlapping `paths`."""
        with self._lock:
            if paths is None:
                evicted = len(self._snapshots)
                self._snapshots.clear()
                if evicted > 0:
                    self._generation += 1
                return evicted
            targets = [safe_expanduser(p).resolve() for p in paths]
            if not targets:
                return 0
            to_drop = [
                root
                for root in self._snapshots
                if any(
                    root == target or root.is_relative_to(target) or target.is_relative_to(root)
                    for target in targets
                )
            ]
            for root in to_drop:
                self._snapshots.pop(root, None)
            if to_drop:
                self._generation += 1
            return len(to_drop)


_TEMPLATE_SNAPSHOT_STORE = _TemplateSnapshotStore()


def invalidate_prompt_template_snapshots(paths: Sequence[str | Path] | None = None) -> int:
    """Invalidate in-memory `.j2` template snapshots for reloaded workflow paths (or all when `None`)."""
    return _TEMPLATE_SNAPSHOT_STORE.invalidate(paths)


def _is_snapshotted_template_dir(directory: Path) -> bool:
    """Return `True` when `directory` belongs to a workflow/package template tree worth snapshotting."""
    resolved = safe_expanduser(directory).resolve()
    if _TEMPLATE_SNAPSHOT_STORE.has_snapshot(resolved):
        return True
    if resolved.is_relative_to(_FORERSI_PACKAGE_ROOT):
        return True
    return (resolved.parent / "workflow.py").is_file() or (
        resolved.parent.parent / "workflow.py"
    ).is_file()


def render_prompt(
    template_path: str | Path,
    context: Mapping[str, object] | None = None,
) -> str:
    """Render Jinja2 template `template_path` as plain text with `StrictUndefined` checking.

    Called by workflow role agents and `reporting.task_report.write_task_report`. Resolves
    `{% include %}` and `{% extends %}` relative to `template_path`'s parent directory, disables
    HTML autoescaping for Markdown/code prompts, and raises `jinja2.UndefinedError` immediately if
    any template variable is missing.
    """
    raw_path = safe_expanduser(template_path)
    if not raw_path.is_symlink() and _is_snapshotted_template_dir(raw_path.parent):
        return render_prompt_from_dirs(raw_path.name, (raw_path.parent,), context)
    try:
        resolved_file = raw_path.resolve(strict=True)
    except (OSError, RuntimeError) as error:
        raise TemplateNotFound(raw_path.name) from error
    if not resolved_file.is_file():
        raise TemplateNotFound(raw_path.name)
    try:
        entry_source = resolved_file.read_text(encoding="utf-8-sig")
    except (OSError, UnicodeDecodeError) as error:
        raise TemplateNotFound(raw_path.name) from error
    search_roots = [resolved_file.parent]
    raw_parent = raw_path.parent.resolve()
    if raw_parent != resolved_file.parent and raw_parent.is_dir():
        search_roots.append(raw_parent)
    environment = _build_environment_with_loaders(
        primary_loaders=(
            _SingleTemplateLoader(
                raw_path.name,
                entry_source,
                str(resolved_file),
                tuple(search_roots),
            ),
        ),
        prefixed={},
        fallback_paths=[],
    )
    return environment.get_template(raw_path.name).render(context or {})


def render_prompt_from_dirs(
    template_name: str,
    search_dirs: Sequence[str | Path],
    context: Mapping[str, object] | None = None,
) -> str:
    """Render `template_name` from `search_dirs` with registered `<prefix>/...` template inheritance."""
    environment = build_prompt_environment(search_dirs)
    return environment.get_template(template_name).render(context or {})


class _SingleTemplateLoader(BaseLoader):
    """On-demand loader for standalone `render_prompt(path)` without snapshotting unbounded parent dirs."""

    def __init__(
        self,
        entry_name: str,
        entry_source: str,
        entry_filename: str,
        search_roots: tuple[Path, ...],
    ) -> None:
        self._entry_name = entry_name
        self._entry_source = entry_source
        self._entry_filename = entry_filename
        self._search_roots = search_roots

    def get_source(self, environment: Environment, template: str):
        _ = environment
        pieces = split_template_path(template)
        rel_posix = "/".join(pieces)
        if rel_posix == self._entry_name:
            return (self._entry_source, self._entry_filename, lambda: True)
        for root in self._search_roots:
            candidate = root.joinpath(*pieces)
            try:
                target = candidate.resolve(strict=True)
                if (
                    not target.is_relative_to(root)
                    or not target.is_file()
                    or target.stat().st_size > _MAX_SNAPSHOT_TEMPLATE_BYTES
                ):
                    continue
                source = target.read_text(encoding="utf-8-sig")
            except (OSError, RuntimeError, UnicodeDecodeError):
                continue
            return (source, str(target), lambda: True)
        raise TemplateNotFound(template)


class _SnapshotFileSystemLoader(BaseLoader):
    """Jinja2 loader serving all templates exclusively from `_TEMPLATE_SNAPSHOT_STORE`."""

    def __init__(self, search_paths: Sequence[Path]) -> None:
        self.searchpath = tuple(safe_expanduser(path).resolve() for path in search_paths)

    def get_source(self, environment: Environment, template: str):
        _ = environment
        pieces = split_template_path(template)
        rel_posix = "/".join(pieces)
        for root in self.searchpath:
            snapshot = _TEMPLATE_SNAPSHOT_STORE.snapshot_directory(root)
            source = snapshot.templates.get(rel_posix)
            if source is not None:
                filename = str(root.joinpath(*pieces))
                gen = snapshot.generation
                return (
                    source,
                    filename,
                    lambda r=root, g=gen: _TEMPLATE_SNAPSHOT_STORE.is_current(r, g),
                )
        raise TemplateNotFound(template)

    def list_templates(self) -> list[str]:
        found: set[str] = set()
        for root in self.searchpath:
            found.update(_TEMPLATE_SNAPSHOT_STORE.snapshot_directory(root).templates)
        return sorted(found)


def _build_environment_with_loaders(
    *,
    primary_loaders: Sequence[BaseLoader],
    prefixed: dict[str, BaseLoader],
    fallback_paths: list[Path],
    extra_filters: Mapping[str, Callable[..., Any]] | None = None,
) -> Environment:
    """Attach registered domain prefixes, shared fallbacks, JSON policy, and registered filters."""
    with _EXTENSION_LOCK:
        discover_fn = _DISCOVER_PREFIXES_FN
        shared_dirs = _SHARED_FALLBACK_DIRS
        registered_filters = dict(_REGISTERED_FILTERS)

    if discover_fn is not None:
        for prefix_name, prefix_dir in discover_fn().items():
            if prefix_dir.is_dir() or _TEMPLATE_SNAPSHOT_STORE.has_snapshot(prefix_dir):
                _TEMPLATE_SNAPSHOT_STORE.snapshot_directory(prefix_dir)
                prefixed[prefix_name] = _SnapshotFileSystemLoader((prefix_dir,))
    for shared_dir in shared_dirs:
        if (
            shared_dir.is_dir() or _TEMPLATE_SNAPSHOT_STORE.has_snapshot(shared_dir)
        ) and shared_dir not in fallback_paths:
            _TEMPLATE_SNAPSHOT_STORE.snapshot_directory(shared_dir)
            fallback_paths.append(shared_dir)

    loaders: list[BaseLoader] = [*primary_loaders]
    if fallback_paths:
        loaders.append(_SnapshotFileSystemLoader(fallback_paths))
    if prefixed:
        loaders.append(PrefixLoader(prefixed))
    environment = Environment(
        loader=ChoiceLoader(loaders),
        undefined=StrictUndefined,
        autoescape=False,
        keep_trailing_newline=True,
    )
    environment.policies["json.dumps_kwargs"] = {
        "default": prompt_json_default,
        "ensure_ascii": False,
    }
    environment.filters.update(registered_filters)
    if extra_filters:
        environment.filters.update(extra_filters)
    return environment


def build_prompt_environment(
    search_dirs: Sequence[str | Path],
    *,
    extra_filters: Mapping[str, Callable[..., Any]] | None = None,
) -> Environment:
    """Build a `StrictUndefined` Jinja2 `Environment` backed solely by in-memory template snapshots."""
    paths = [
        safe_expanduser(directory).resolve()
        for directory in search_dirs
        if safe_expanduser(directory).is_dir()
        or _TEMPLATE_SNAPSHOT_STORE.has_snapshot(safe_expanduser(directory))
    ]
    prefixed: dict[str, BaseLoader] = {}
    for path in paths:
        snapshot = _TEMPLATE_SNAPSHOT_STORE.snapshot_directory(path)
        loader = _SnapshotFileSystemLoader((path,))
        if path.parent.name:
            prefixed[path.parent.name] = loader
            prefixed[path.parent.name.replace("_", "-")] = loader
        if snapshot.declared_workflow_name:
            prefixed[snapshot.declared_workflow_name] = loader

    return _build_environment_with_loaders(
        primary_loaders=(),
        prefixed=prefixed,
        fallback_paths=list(paths),
        extra_filters=extra_filters,
    )


def merge_prompts(prompts: Iterable[str]) -> str:
    """Join non-empty rendered prompt blocks with `\\n\\n`, trimming surrounding whitespace."""
    return "\n\n".join(prompt.strip() for prompt in prompts if prompt.strip())


def prompt_json_default(value: object) -> object:
    """Serialize Pydantic models, dataclasses, `Path`s, `Enum`s, and sets safely in Jinja `tojson`."""
    if isinstance(value, Undefined):
        value._fail_with_undefined_error()
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return dataclasses.asdict(value)
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, (set, frozenset)):
        return sorted(value, key=str)
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")
