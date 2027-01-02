# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Workflow-neutral mechanical hygiene checks (orphan dirs, build debris, syntax, `__all__`)."""

from __future__ import annotations

import ast
import os
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

__all__ = [
    "EXCLUDED_WALK_DIRECTORIES",
    "WorkflowHygieneReport",
    "check_workflow_hygiene",
    "find_stray_build_artifacts",
    "has_excluded_directory",
]

EXCLUDED_WALK_DIRECTORIES: frozenset[str] = frozenset(
    {
        ".git",
        ".mypy_cache",
        ".nox",
        ".pytest_cache",
        ".ruff_cache",
        ".tox",
        ".venv",
        ".zig-cache",
        "_site",
        "__pycache__",
        "build",
        "cache",
        "dist",
        "local",
        "node_modules",
        "outputs",
        "target",
        "tmp",
        "vendor",
        "venv",
    }
)


@dataclass(frozen=True, slots=True)
class WorkflowHygieneReport:
    """Result of workflow-neutral mechanical hygiene checks under `root_directory`."""

    root_directory: str
    inspected_paths: tuple[str, ...]
    violations: tuple[str, ...]


def has_excluded_directory(path: Path, *, relative_to: Path) -> bool:
    """Return `True` when any segment below `relative_to` matches `EXCLUDED_WALK_DIRECTORIES`."""
    parts = path.relative_to(relative_to).parts if path.is_relative_to(relative_to) else path.parts
    return any(part in EXCLUDED_WALK_DIRECTORIES for part in parts)


def find_stray_build_artifacts(worktree_root: Path) -> list[str]:
    """Return relative names of leftover build/packaging directories in `worktree_root`."""
    root = worktree_root.expanduser().resolve()
    if not root.is_dir():
        return []
    candidates = ["dist", "build", "_site", "terminal/vendor/libghostty-vt/.zig-cache"]
    if not (os.environ.get("CI") or os.environ.get("GITHUB_ACTIONS") == "true"):
        candidates.append("terminal/target")
    stray = [name for name in candidates if (root / name).exists()]
    stray.extend(path.name for path in sorted(root.glob("*.egg-info")))
    src_dir = root / "src"
    if src_dir.is_dir():
        stray.extend(f"src/{path.name}" for path in sorted(src_dir.glob("*.egg-info")))
    return stray


def check_workflow_hygiene(
    root_directory: Path,
    *,
    target_paths: Sequence[str | Path] | None = None,
    expected_deleted_paths: Sequence[str | Path] = (),
    knowledge_source: Literal["builtin", "session"] = "builtin",
) -> WorkflowHygieneReport:
    """Check orphan `__pycache__` dirs, deletions, knowledge trees, `.py`/`.j2` syntax, and `__all__`."""
    import jinja2

    root = root_directory.expanduser().resolve()
    entries = [
        expanded.resolve()
        if (expanded := Path(entry).expanduser()).is_absolute()
        else (root / expanded).resolve()
        for entry in (target_paths or (root,))
    ]
    violations: list[str] = []

    for raw_deleted in (str(entry).strip() for entry in expected_deleted_paths):
        if not raw_deleted or (" " in raw_deleted and "/" not in raw_deleted):
            continue
        expanded_deleted = Path(raw_deleted).expanduser()
        candidate = (
            expanded_deleted.resolve()
            if expanded_deleted.is_absolute()
            else (root / expanded_deleted).resolve()
        )
        if candidate.exists() and candidate.is_relative_to(root):
            relative = candidate.relative_to(root).as_posix()
            violations.append(f"`{relative}` was listed for deletion but still exists.")

    if target_paths is None:
        src_package_dir = root / "src" / "forersi"
        ghost_bases: Sequence[Path] = (
            tuple(
                candidate
                for candidate in (src_package_dir, root / "scripts", root / "tests")
                if candidate.is_dir()
            )
            if src_package_dir.is_dir()
            else (root,)
        )
    else:
        ghost_bases = tuple(entry for entry in entries if entry.is_dir())
    for ghost_base in ghost_bases:
        for current_root, dirnames, _filenames in os.walk(ghost_base, followlinks=False):
            dirnames.sort()
            directory = Path(current_root)
            has_pycache_child = "__pycache__" in dirnames and (directory / "__pycache__").is_dir()
            dirnames[:] = [name for name in dirnames if name not in EXCLUDED_WALK_DIRECTORIES]
            if (
                directory == ghost_base
                or not has_pycache_child
                or has_excluded_directory(directory, relative_to=ghost_base)
            ):
                continue
            if not _directory_has_real_file(directory):
                relative_ghost = (
                    directory.relative_to(root).as_posix()
                    if directory.is_relative_to(root)
                    else str(directory)
                )
                violations.append(
                    f"`{relative_ghost}` is an empty/__pycache__-only ghost directory."
                )

    knowledge_roots: set[Path] = set()
    source_files: list[Path] = []
    for entry_path in entries:
        if entry_path.is_file():
            source_files.append(entry_path)
            if outer_kb := _find_enclosing_knowledge_package_root(
                entry_path.parent, relative_base=root
            ):
                knowledge_roots.add(outer_kb)
            if entry_path.name == "workflow.py":
                sibling_knowledge = entry_path.parent / "knowledge"
                if _is_knowledge_root(sibling_knowledge, relative_base=root):
                    knowledge_roots.add(sibling_knowledge.resolve())
        elif entry_path.is_dir():
            relative_base = root if entry_path.is_relative_to(root) else entry_path
            if outer_kb := _find_enclosing_knowledge_package_root(
                entry_path, relative_base=relative_base
            ):
                knowledge_roots.add(outer_kb)
            elif _is_knowledge_root(entry_path, relative_base=relative_base):
                knowledge_roots.add(entry_path.resolve())
            if has_excluded_directory(entry_path, relative_to=relative_base):
                continue
            for current_root, dirnames, filenames in os.walk(entry_path, followlinks=False):
                dirnames[:] = sorted(
                    name for name in dirnames if name not in EXCLUDED_WALK_DIRECTORIES
                )
                current_dir = Path(current_root)
                for filename in sorted(filenames):
                    if filename == "index.md":
                        if _is_knowledge_root(current_dir, relative_base=relative_base):
                            knowledge_roots.add(current_dir.resolve())
                    elif filename == "workflow.py":
                        candidate_kb = current_dir / "knowledge"
                        if _is_knowledge_root(candidate_kb, relative_base=relative_base):
                            knowledge_roots.add(candidate_kb.resolve())
                    if filename.endswith((".py", ".j2")):
                        candidate_file = current_dir / filename
                        if candidate_file.is_file() and not has_excluded_directory(
                            candidate_file, relative_to=relative_base
                        ):
                            source_files.append(candidate_file.resolve())

    if knowledge_roots:
        from forersi.workflow_runtimes.knowledge.store import (
            is_multi_package_collection_dir,
            validate_knowledge_tree,
        )

        # Keep only outermost package roots (drop nested recursive `<topic>/index.md` subdirs).
        outer_roots = [
            kb
            for kb in sorted(knowledge_roots)
            if not is_multi_package_collection_dir(kb)
            and not any(
                other != kb
                and not is_multi_package_collection_dir(other)
                and kb.is_relative_to(other)
                for other in knowledge_roots
            )
        ]
        for knowledge_root in outer_roots:
            try:
                validate_knowledge_tree(knowledge_root, source=knowledge_source)
            except (OSError, UnicodeError, ValueError) as error:
                relative_kb = (
                    knowledge_root.relative_to(root).as_posix()
                    if knowledge_root.is_relative_to(root)
                    else str(knowledge_root)
                )
                violations.append(f"Invalid knowledge tree `{relative_kb}`: {error}")

    jinja_env = jinja2.Environment()
    inspected: list[str] = []
    for file_path in dict.fromkeys(source_files):
        relative_path = (
            file_path.relative_to(root).as_posix()
            if file_path.is_relative_to(root)
            else str(file_path)
        )
        if "/vendor/" in f"/{relative_path}" or relative_path.startswith("terminal/vendor/"):
            continue
        inspected.append(relative_path)
        try:
            source_text = file_path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as error:
            violations.append(f"`{relative_path}` could not be read as UTF-8: {error}")
            continue
        if file_path.suffix == ".j2":
            try:
                jinja_env.parse(source_text)
            except jinja2.TemplateSyntaxError as error:
                violations.append(
                    f"`{relative_path}:{error.lineno}` invalid Jinja2 syntax: {error.message}"
                )
        elif file_path.suffix == ".py":
            try:
                tree = ast.parse(source_text)
            except SyntaxError as error:
                violations.append(
                    f"`{relative_path}:{error.lineno}` Python SyntaxError: {error.msg}"
                )
                continue
            if not any(file_path.is_relative_to(kb_root) for kb_root in knowledge_roots):
                _check_dunder_all_exports(relative_path, tree, violations)

    return WorkflowHygieneReport(str(root), tuple(inspected), tuple(violations))


def _directory_has_real_file(directory: Path) -> bool:
    """Return `True` when `directory` holds any non-bytecode file outside `__pycache__`."""
    for current_root, dirnames, filenames in os.walk(directory, followlinks=False):
        dirnames[:] = [name for name in dirnames if name != "__pycache__"]
        current_dir = Path(current_root)
        for filename in filenames:
            if (
                not filename.endswith((".pyc", ".pyo", ".DS_Store"))
                and (current_dir / filename).is_file()
            ):
                return True
    return False


def _find_enclosing_knowledge_package_root(
    directory: Path,
    *,
    relative_base: Path,
) -> Path | None:
    """Climb from `directory` to the outermost non-collection knowledge package root inside `relative_base`."""
    from forersi.workflow_runtimes.knowledge.store import is_multi_package_collection_dir

    outer: Path | None = None
    cur = directory.resolve()
    while cur.is_relative_to(relative_base):
        if is_multi_package_collection_dir(cur):
            break
        if _is_knowledge_root(cur, relative_base=relative_base):
            outer = cur
        if cur == relative_base or cur.parent == cur:
            break
        cur = cur.parent
    return outer


def _is_knowledge_root(directory: Path, *, relative_base: Path) -> bool:
    if (
        not directory.is_dir()
        or directory.is_symlink()
        or "templates" in (directory.name, directory.parent.name)
        or has_excluded_directory(directory, relative_to=relative_base)
    ):
        return False
    return (directory / "index.md").is_file() or (
        directory.name == "knowledge" and (directory.parent / "workflow.py").is_file()
    )


def _collect_assigned_names(target: ast.expr | None, defined: set[str]) -> None:
    """Recursively collect bound variable names from assignments, tuple/list unpacking, and `with`."""
    if isinstance(target, ast.Name):
        defined.add(target.id)
    elif isinstance(target, (ast.Tuple, ast.List)):
        for element in target.elts:
            _collect_assigned_names(element, defined)
    elif isinstance(target, ast.Starred):
        _collect_assigned_names(target.value, defined)


def _extract_dunder_all_elements(expr: ast.expr | None) -> list[tuple[int, str]]:
    """Extract literal string entries from `__all__` list/tuple expressions (including `+`)."""
    if isinstance(expr, (ast.List, ast.Tuple)):
        return [
            (element.lineno, element.value)
            for element in expr.elts
            if isinstance(element, ast.Constant) and isinstance(element.value, str)
        ]
    if isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.Add):
        return [
            *_extract_dunder_all_elements(expr.left),
            *_extract_dunder_all_elements(expr.right),
        ]
    return []


def _is_type_checking_expr(expr: ast.expr) -> bool:
    """Return `True` when `expr` is `TYPE_CHECKING` or `<mod>.TYPE_CHECKING`."""
    return (isinstance(expr, ast.Name) and expr.id == "TYPE_CHECKING") or (
        isinstance(expr, ast.Attribute) and expr.attr == "TYPE_CHECKING"
    )


def _is_valid_lazy_export_target(target_spec: str) -> bool:
    """Return `True` when `target_spec` has valid `pkg.module:Attr` dotted identifier syntax."""
    module_part, sep, attr_part = target_spec.partition(":")
    if not sep or ":" in attr_part or not module_part or not attr_part:
        return False
    return all(part.isidentifier() for part in module_part.split(".")) and all(
        part.isidentifier() for part in attr_part.split(".")
    )


def _extract_lazy_exports_mapping(
    relative_path: str,
    expr: ast.expr | None,
    violations: list[str],
) -> dict[str, int] | None:
    """Extract string keys from a top-level `LAZY_EXPORTS` dict literal and validate target syntax."""
    if not isinstance(expr, ast.Dict):
        return None
    mapping: dict[str, int] = {}
    for key_node, value_node in zip(expr.keys, expr.values, strict=True):
        if not (isinstance(key_node, ast.Constant) and isinstance(key_node.value, str)):
            lineno = getattr(key_node or value_node, "lineno", expr.lineno)
            violations.append(
                f"`{relative_path}:{lineno}` `LAZY_EXPORTS` must use string literal keys."
            )
            continue
        key = key_node.value
        mapping[key] = key_node.lineno
        if not (isinstance(value_node, ast.Constant) and isinstance(value_node.value, str)):
            violations.append(
                f"`{relative_path}:{value_node.lineno}` `LAZY_EXPORTS[{key!r}]` must map to a string target."
            )
            continue
        if not _is_valid_lazy_export_target(value_node.value):
            violations.append(
                f"`{relative_path}:{value_node.lineno}` `LAZY_EXPORTS[{key!r}]` has invalid target `{value_node.value}`."
            )
    return mapping


def _check_dunder_all_exports(
    relative_path: str,
    tree: ast.Module,
    violations: list[str],
) -> None:
    declared: list[tuple[int, str]] = []
    defined: set[str] = set()
    has_module_getattr = False
    lazy_exports: dict[str, int] | None = None
    statement_stack: list[Sequence[ast.stmt]] = [tree.body]
    while statement_stack:
        for node in statement_stack.pop():
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                if node.name == "__getattr__":
                    has_module_getattr = True
                defined.add(node.name)
            elif isinstance(node, ast.TypeAlias):
                defined.add(node.name.id)
            elif isinstance(node, (ast.Import, ast.ImportFrom)):
                if isinstance(node, ast.ImportFrom) and any(
                    alias.name == "*" for alias in node.names
                ):
                    return
                defined.update(alias.asname or alias.name.split(".", 1)[0] for alias in node.names)
            elif isinstance(node, ast.Assign):
                for target in node.targets:
                    _collect_assigned_names(target, defined)
                    if isinstance(target, ast.Name) and target.id == "__all__":
                        declared.extend(_extract_dunder_all_elements(node.value))
                    elif isinstance(target, ast.Name) and target.id == "LAZY_EXPORTS":
                        extracted = _extract_lazy_exports_mapping(
                            relative_path, node.value, violations
                        )
                        if extracted is not None:
                            lazy_exports = extracted
            elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                if node.value is not None:
                    defined.add(node.target.id)
                if node.target.id == "__all__":
                    declared.extend(_extract_dunder_all_elements(node.value))
                elif node.target.id == "LAZY_EXPORTS":
                    extracted = _extract_lazy_exports_mapping(relative_path, node.value, violations)
                    if extracted is not None:
                        lazy_exports = extracted
            elif isinstance(node, ast.AugAssign) and isinstance(node.target, ast.Name):
                defined.add(node.target.id)
                if node.target.id == "__all__" and isinstance(node.op, ast.Add):
                    declared.extend(_extract_dunder_all_elements(node.value))
            elif isinstance(node, ast.If):
                if _is_type_checking_expr(node.test):
                    if node.orelse:
                        statement_stack.append(node.orelse)
                elif (
                    isinstance(node.test, ast.UnaryOp)
                    and isinstance(node.test.op, ast.Not)
                    and _is_type_checking_expr(node.test.operand)
                ):
                    if node.body:
                        statement_stack.append(node.body)
                else:
                    if node.body:
                        statement_stack.append(node.body)
                    if node.orelse:
                        statement_stack.append(node.orelse)
            elif isinstance(node, (ast.Try, ast.TryStar, ast.With, ast.AsyncWith)):
                statement_stack.extend(
                    branch
                    for attr in ("body", "orelse", "finalbody")
                    if (branch := getattr(node, attr, None))
                )
                for handler in getattr(node, "handlers", ()):
                    if handler.name:
                        defined.add(handler.name)
                    statement_stack.append(handler.body)
                for item in getattr(node, "items", ()):
                    _collect_assigned_names(item.optional_vars, defined)

    if lazy_exports is not None:
        declared_names = {symbol for _, symbol in declared}
        violations.extend(
            f"`{relative_path}:{lineno}` exports `{symbol}` in `__all__` without a matching `LAZY_EXPORTS` entry."
            for lineno, symbol in declared
            if symbol not in lazy_exports
        )
        violations.extend(
            f"`{relative_path}:{lineno}` defines `{symbol}` in `LAZY_EXPORTS` without exporting it in `__all__`."
            for symbol, lineno in lazy_exports.items()
            if symbol not in declared_names
        )
        return

    if has_module_getattr:
        return

    violations.extend(
        f"`{relative_path}:{lineno}` exports `{symbol}` in `__all__` without a top-level definition or import."
        for lineno, symbol in declared
        if symbol not in defined
    )
