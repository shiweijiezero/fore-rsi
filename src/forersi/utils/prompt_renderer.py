# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Pure generic Jinja2 template rendering, in-memory snapshot caching, generic filters, and extension hooks."""

from __future__ import annotations

import dataclasses
import importlib.metadata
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
    "format_human_kv",
    "format_human_list",
    "format_human_scalar",
    "invalidate_prompt_template_snapshots",
    "merge_prompts",
    "normalize_prompt_value",
    "prompt_json_default",
    "register_prompt_filters",
    "register_prompt_prefix_resolver",
    "render_prompt",
    "render_prompt_from_dirs",
]

_MAX_SNAPSHOT_TEMPLATE_BYTES = 2 * 1024 * 1024
_MAX_SNAPSHOT_STORE_ENTRIES = 128
_MAX_ENVIRONMENT_CACHE_ENTRIES = 64
_FORERSI_PACKAGE_ROOT = Path(__file__).resolve().parent.parent
_SNAPSHOT_SKIPPED_DIR_NAMES: frozenset[str] = frozenset(
    {"__pycache__", ".git", ".mypy_cache", ".pytest_cache", ".ruff_cache"}
)
_PROMPT_EXTENSIONS_ENTRY_POINT_GROUP = "forersi.prompt_extensions"

_EXTENSION_LOCK = threading.RLock()
_ENTRY_POINTS_LOADED = False
_REGISTERED_FILTERS: dict[str, Callable[..., Any]] = {}
_DISCOVER_PREFIXES_FN: Callable[[], Mapping[str, Path]] | None = None
_SCAN_DECLARED_NAME_FN: Callable[[Path], str | None] | None = None
_SHARED_FALLBACK_DIRS: tuple[Path, ...] = ()


def normalize_prompt_value(value: object) -> Any:
    """Unwrap Pydantic models, dataclasses, `Path`s, `Enum`s, and sets into plain Python containers."""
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
        return sorted((normalize_prompt_value(item) for item in value), key=str)
    if isinstance(value, Mapping):
        return {
            str(key): normalize_prompt_value(val) for key, val in value.items() if not callable(val)
        }
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return [normalize_prompt_value(item) for item in value]
    return value


def format_human_scalar(value: object, *, code: bool = False) -> str:
    """Format one scalar value cleanly in everyday English without JSON `true`/`false`/`null` noise."""
    val = normalize_prompt_value(value)
    if val is None:
        return "none"
    if isinstance(val, bool):
        return "yes" if val else "no"
    if isinstance(val, float):
        text = f"{val:,.4f}".rstrip("0").rstrip(".") if abs(val) < 1000 else f"{val:,.2f}"
        return f"`{text}`" if code else text
    if isinstance(val, int):
        text = f"{val:,}"
        return f"`{text}`" if code else text
    text = str(val).strip()
    if not text:
        return "none"
    return f"`{text}`" if code and not (text.startswith("`") and text.endswith("`")) else text


def format_human_list(
    value: object,
    empty: str = "none",
    *,
    code: bool = False,
    conjunction: str = "and",
    prefix: str = "",
) -> str:
    """Render a sequence of items as natural prose (`a, b, and c`) rather than `["a", "b", "c"]`."""
    val = normalize_prompt_value(value)
    if val is None:
        return empty
    if isinstance(val, str):
        cleaned = val.strip()
        if not cleaned:
            return empty
        rendered = f"{prefix}{cleaned}"
        return f"`{rendered}`" if code and not rendered.startswith("`") else rendered
    if isinstance(val, Mapping):
        return format_human_kv(val, empty=empty)
    if not isinstance(val, Sequence):
        return format_human_scalar(val, code=code)

    parts: list[str] = []
    for item in val:
        if isinstance(item, Mapping):
            item_txt = format_human_kv(item, empty="")
        elif isinstance(item, Sequence) and not isinstance(item, (str, bytes)):
            item_txt = format_human_list(item, empty="", code=code, conjunction=conjunction)
        else:
            raw_txt = str(item).strip() if item is not None else ""
            if not raw_txt:
                continue
            prefixed = (
                f"{prefix}{raw_txt}" if prefix and not raw_txt.startswith(prefix) else raw_txt
            )
            item_txt = (
                f"`{prefixed}`"
                if code and not (prefixed.startswith("`") and prefixed.endswith("`"))
                else prefixed
            )
        if item_txt:
            parts.append(item_txt)

    if not parts:
        return empty
    if len(parts) == 1:
        return parts[0]
    if not conjunction:
        return ", ".join(parts)
    if len(parts) == 2:
        return f"{parts[0]} {conjunction} {parts[1]}"
    return f"{', '.join(parts[:-1])}, {conjunction} {parts[-1]}"


def format_human_kv(value: object, empty: str = "none") -> str:
    """Format an arbitrary mapping into natural readable `key=value` prose without JSON braces."""
    val = normalize_prompt_value(value)
    if val is None or val == {} or val == []:
        return empty
    if isinstance(val, str):
        return val.strip() or empty
    if isinstance(val, Sequence):
        return format_human_list(val, empty=empty)
    if not isinstance(val, Mapping):
        return format_human_scalar(val)

    parts: list[str] = []
    for raw_k, raw_v in val.items():
        if raw_v in (None, "", [], {}):
            continue
        label = str(raw_k).replace("_", " ")
        if isinstance(raw_v, Mapping):
            v_txt = "(" + format_human_kv(raw_v, empty="") + ")"
        elif isinstance(raw_v, Sequence) and not isinstance(raw_v, (str, bytes)):
            v_txt = format_human_list(raw_v, empty="none", conjunction="")
        else:
            v_txt = format_human_scalar(raw_v)
        if v_txt and v_txt != "()":
            parts.append(f"{label}: {v_txt}")
    return ", ".join(parts) if parts else empty


_DEFAULT_GENERIC_FILTERS: Mapping[str, Callable[..., Any]] = {
    "human_list": format_human_list,
    "human_kv": format_human_kv,
}


def _ensure_prompt_extensions_loaded() -> None:
    """Lazily invoke registered `forersi.prompt_extensions` entry points once without upward imports."""
    global _ENTRY_POINTS_LOADED
    with _EXTENSION_LOCK:
        if _ENTRY_POINTS_LOADED:
            return
        _ENTRY_POINTS_LOADED = True
    for ep in importlib.metadata.entry_points(group=_PROMPT_EXTENSIONS_ENTRY_POINT_GROUP):
        try:
            hook = ep.load()
            if callable(hook):
                hook()
        except Exception as error:
            logger.debug("Skipping prompt extension entry point {}: {}", ep.name, error)


def register_prompt_filters(filters: Mapping[str, Callable[..., Any]]) -> None:
    """Register domain-layer Jinja2 filters applied to every created prompt `Environment`."""
    with _EXTENSION_LOCK:
        _REGISTERED_FILTERS.update(filters)
    _TEMPLATE_SNAPSHOT_STORE.clear_environment_cache()


def register_prompt_prefix_resolver(
    *,
    discover_prefixes: Callable[[], Mapping[str, Path]] | None = None,
    scan_declared_name: Callable[[Path], str | None] | None = None,
    shared_fallback_dirs: Sequence[Path] = (),
) -> None:
    """Register domain-layer template prefix discovery and shared fallback prompt roots."""
    global _DISCOVER_PREFIXES_FN, _SCAN_DECLARED_NAME_FN, _SHARED_FALLBACK_DIRS
    should_invalidate = False
    with _EXTENSION_LOCK:
        if discover_prefixes is not None:
            _DISCOVER_PREFIXES_FN = discover_prefixes
        if scan_declared_name is not None:
            if scan_declared_name is not _SCAN_DECLARED_NAME_FN:
                should_invalidate = True
            _SCAN_DECLARED_NAME_FN = scan_declared_name
        if shared_fallback_dirs:
            _SHARED_FALLBACK_DIRS = tuple(
                safe_expanduser(path).resolve() for path in shared_fallback_dirs
            )
    if should_invalidate:
        _TEMPLATE_SNAPSHOT_STORE.invalidate()
    else:
        _TEMPLATE_SNAPSHOT_STORE.clear_environment_cache()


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
        self._invalidation_generation = 0
        self._snapshots: OrderedDict[Path, _DirectoryTemplateSnapshot] = OrderedDict()
        self._env_cache: OrderedDict[tuple[tuple[Path, ...], int], Environment] = OrderedDict()

    def clear_environment_cache(self) -> None:
        """Clear cached Jinja2 environments and bump invalidation generation."""
        with self._lock:
            self._invalidation_generation += 1
            self._env_cache.clear()

    def get_cached_environment(self, paths_key: tuple[Path, ...]) -> tuple[Environment | None, int]:
        """Return `(cached_env, invalidation_generation)` atomically under the store lock."""
        with self._lock:
            gen = self._invalidation_generation
            cache_key = (paths_key, gen)
            cached = self._env_cache.get(cache_key)
            if cached is not None:
                self._env_cache.move_to_end(cache_key)
            return (cached, gen)

    def put_cached_environment(
        self,
        paths_key: tuple[Path, ...],
        expected_gen: int,
        environment: Environment,
    ) -> None:
        """Store `environment` when no invalidation/eviction occurred since `expected_gen`."""
        with self._lock:
            if self._invalidation_generation != expected_gen:
                return
            cache_key = (paths_key, expected_gen)
            self._env_cache[cache_key] = environment
            self._env_cache.move_to_end(cache_key)
            while len(self._env_cache) > _MAX_ENVIRONMENT_CACHE_ENTRIES:
                self._env_cache.popitem(last=False)

    def _evict_oldest_non_package(self) -> bool:
        """Evict the oldest non-builtin snapshot first so package roots stay drift-protected."""
        for candidate in self._snapshots:
            if not candidate.is_relative_to(_FORERSI_PACKAGE_ROOT):
                self._snapshots.pop(candidate, None)
                return True
        if self._snapshots:
            self._snapshots.popitem(last=False)
            return True
        return False

    def snapshot_directory(self, directory: Path) -> _DirectoryTemplateSnapshot:
        """Return the cached snapshot for `directory`, capturing it from disk on first access."""
        _ensure_prompt_extensions_loaded()
        resolved = safe_expanduser(directory).resolve()
        for attempt in range(4):
            with self._lock:
                cached = self._snapshots.get(resolved)
                if cached is not None:
                    self._snapshots.move_to_end(resolved)
                    return cached
                start_inv_gen = self._invalidation_generation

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
                            logger.debug(
                                "Skipping unreadable prompt asset {}: {}", file_path, error
                            )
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
                if self._invalidation_generation != start_inv_gen:
                    if attempt < 3:
                        continue
                    return _DirectoryTemplateSnapshot(
                        root=resolved,
                        generation=self._generation + 1,
                        templates=templates,
                        declared_workflow_name=declared_name,
                    )
                self._generation += 1
                snapshot = _DirectoryTemplateSnapshot(
                    root=resolved,
                    generation=self._generation,
                    templates=templates,
                    declared_workflow_name=declared_name,
                )
                self._snapshots[resolved] = snapshot
                self._snapshots.move_to_end(resolved)
                evicted_any = False
                while len(self._snapshots) > _MAX_SNAPSHOT_STORE_ENTRIES:
                    if not self._evict_oldest_non_package():
                        break
                    evicted_any = True
                if evicted_any:
                    self._invalidation_generation += 1
                    self._env_cache.clear()
                return snapshot
        raise AssertionError("unreachable")  # pragma: no cover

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
                self._invalidation_generation += 1
                if evicted > 0:
                    self._generation += 1
                self._env_cache.clear()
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
            self._invalidation_generation += 1
            if to_drop:
                self._generation += 1
            self._env_cache.clear()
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
    _ensure_prompt_extensions_loaded()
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
    environment.filters.update(_DEFAULT_GENERIC_FILTERS)
    environment.filters.update(registered_filters)
    if extra_filters:
        environment.filters.update(extra_filters)
    return environment


def build_prompt_environment(
    search_dirs: Sequence[str | Path],
    *,
    extra_filters: Mapping[str, Callable[..., Any]] | None = None,
) -> Environment:
    """Build or reuse a `StrictUndefined` Jinja2 `Environment` backed by in-memory template snapshots."""
    _ensure_prompt_extensions_loaded()
    paths: list[Path] = []
    for directory in search_dirs:
        expanded = safe_expanduser(directory)
        resolved = expanded.resolve()
        if (resolved.is_dir() or _TEMPLATE_SNAPSHOT_STORE.has_snapshot(resolved)) and (
            resolved not in paths
        ):
            paths.append(resolved)
    paths_key = tuple(paths)
    store_gen: int | None = None
    if extra_filters is None:
        cached_env, store_gen = _TEMPLATE_SNAPSHOT_STORE.get_cached_environment(paths_key)
        if cached_env is not None:
            return cached_env
    prefixed: dict[str, BaseLoader] = {}
    for path in paths_key:
        snapshot = _TEMPLATE_SNAPSHOT_STORE.snapshot_directory(path)
        loader = _SnapshotFileSystemLoader((path,))
        if path.parent.name:
            prefixed[path.parent.name] = loader
            prefixed[path.parent.name.replace("_", "-")] = loader
        if snapshot.declared_workflow_name:
            prefixed[snapshot.declared_workflow_name] = loader

    environment = _build_environment_with_loaders(
        primary_loaders=(),
        prefixed=prefixed,
        fallback_paths=list(paths_key),
        extra_filters=extra_filters,
    )
    if extra_filters is None and store_gen is not None:
        _TEMPLATE_SNAPSHOT_STORE.put_cached_environment(paths_key, store_gen, environment)
    return environment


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
