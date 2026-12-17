# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Deterministic repository format and hygiene verifier for `pre-commit`, Layer 2, and Layer 3.

Enforces only exact, zero-false-positive format and hygiene invariants (SPDX headers, `_foo`
private-function bans, embedded multi-line Python script string bans, Jinja2 syntax,
`validate_knowledge_tree`, empty `__pycache__` ghost directories, `AGENTS.md` Turn-1 `<user_rules>`
byte ceiling, bold-free & buzzword-free docs/UI copy, and bilingual doc counterparts). Module
boundaries, end-to-end code necessity, and dead-code cleanup require reading complete modules and
tracing callers rather than AST heuristics.
"""

from __future__ import annotations

import argparse
import ast
import json
import re
import subprocess
import sys
import textwrap
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path

import jinja2

from forersi.utils.process import BACKGROUND_PROCESS_FLAGS
from forersi.workflow_runtimes.knowledge_base import KNOWLEDGE_BASE_DIR_NAME
from forersi.workflow_runtimes.knowledge_trees import validate_knowledge_tree

__all__ = [
    "BANNED_DOC_BUZZWORD_RE",
    "INLINE_CODE_SPAN_RE",
    "CraftAuditReport",
    "audit_fore_rsi_craft",
    "missing_cited_surface_tokens",
    "resolve_candidate_git_base",
]

ALLOWED_FRAMEWORK_PRIVATE_METHODS: frozenset[str] = frozenset(
    {
        "_broker_event",
        "_on_app_blur",
        "_on_app_focus",
        "_on_click",
        "_on_compose",
        "_on_key",
        "_on_mount",
        "_on_mouse_down",
        "_on_mouse_move",
        "_on_mouse_scroll_down",
        "_on_mouse_scroll_up",
        "_on_mouse_up",
        "_on_resize",
        "_on_unmount",
        "_set_pointer_shape",
    }
)
INLINE_CODE_SPAN_RE = re.compile(r"`[^`]*`")
BANNED_DOC_BUZZWORD_RE = re.compile(
    r"标尺|三标尺|口径|底座|抓手|实测|失真|沉淀|审计|考场|壁钟时间|原语|探索谱系|耦合重配平"
)
EXCLUDED_WALK_DIRECTORIES: frozenset[str] = frozenset(
    {
        ".git",
        ".venv",
        "_site",
        "__pycache__",
        "build",
        "dist",
        "target",
        "node_modules",
        "vendor",
        "outputs",
        "cache",
    }
)
MAX_AGENTS_MD_BYTES = 23_500
MIN_EMBEDDED_PYTHON_SCRIPT_LINES = 25
NUMERIC_CAP_NAME_RE = re.compile(
    r"(?i)(?:^|_)(?:max|min|limit|cap|ceiling|timeout|ttl|retention|retry|retries|rounds|days|weeks)(?:_|$)"
    r"|(?:^|_)(?:wait|cooldown|backoff|window|duration)_(?:seconds|ms|minutes|hours|days)$"
)


@dataclass(frozen=True, slots=True)
class CraftAuditReport:
    """Deterministic format/hygiene violations and AST-extracted diff review surfaces."""

    root_directory: str
    inspected_paths: tuple[str, ...]
    hard_violations: tuple[str, ...]
    added_cli_surfaces: tuple[str, ...] = ()
    added_numeric_cap_constants: tuple[str, ...] = ()

    def format_markdown_summary(self) -> str:
        """Render a concise summary of deterministic hygiene violations and diff surfaces."""
        lines: list[str] = [
            f"Inspected files: {len(self.inspected_paths)} | "
            f"Hard violations: {len(self.hard_violations)}"
        ]
        for violation in self.hard_violations[:30]:
            lines.append(f"  - [VIOLATION] {violation}")
        if self.added_cli_surfaces:
            lines.append(
                f"  - [SURFACE AUDIT] Added CLI surfaces requiring zero-ceremony & crash-safe "
                f"live-state justification ({len(self.added_cli_surfaces)}): "
                f"{', '.join(self.added_cli_surfaces[:20])}"
            )
        if self.added_numeric_cap_constants:
            lines.append(
                f"  - [SURFACE AUDIT] Added numeric cap/duration constants requiring causal-bound "
                f"(non-heuristic) justification ({len(self.added_numeric_cap_constants)}): "
                f"{', '.join(self.added_numeric_cap_constants[:20])}"
            )
        return "\n".join(lines)


def audit_fore_rsi_craft(
    root_directory: Path,
    *,
    target_paths: Sequence[str | Path] | None = None,
    expected_deleted_paths: Sequence[str | Path] = (),
    git_base: str | None = None,
) -> CraftAuditReport:
    """Verify deterministic format and hygiene invariants under `root_directory`.

    Audit flow:
        resolve `target_paths` (explicit list, `git diff` vs `git_base`, or directory walk)
          --> verify `expected_deleted_paths` no longer exist & scan `__pycache__`-only ghost dirs
          --> check `AGENTS.md` byte budget (`<= 23,500` bytes) & missing `docs/*_zh.md` pairs
          --> validate `knowledge_base/` trees (`validate_knowledge_tree`) & `.j2` template syntax
          --> check `.py`, `.rs`, and `.md` files for SPDX headers, `_foo` bans, embedded Python
              script string literals, bold-free Markdown docs, and banned insider buzzwords
          --> return `CraftAuditReport(root_directory, inspected_paths, hard_violations)`
    """
    resolved_root = root_directory.expanduser().resolve()
    is_fore_rsi_repo = (resolved_root / "src" / "forersi").is_dir()

    candidate_files = resolve_audit_targets(
        resolved_root,
        target_paths=target_paths,
        git_base=git_base,
    )
    hard_violations: list[str] = []

    for deleted_entry in expected_deleted_paths:
        raw_deleted = str(deleted_entry).strip()
        if not raw_deleted or (" " in raw_deleted and "/" not in raw_deleted):
            continue
        deleted_candidate = Path(raw_deleted).expanduser()
        if not deleted_candidate.is_absolute():
            deleted_candidate = (resolved_root / deleted_candidate).resolve()
        if deleted_candidate.exists() and deleted_candidate.is_relative_to(resolved_root):
            rel_deleted = deleted_candidate.relative_to(resolved_root).as_posix()
            hard_violations.append(
                f"`{rel_deleted}` was listed for deletion but still exists on disk."
            )

    for ghost_dir in find_pycache_ghost_directories(
        resolved_root, is_fore_rsi_repo=is_fore_rsi_repo
    ):
        hard_violations.append(
            f"`{ghost_dir}` is an empty/__pycache__-only ghost directory left behind after move/delete."
        )

    if is_fore_rsi_repo:
        agents_guide = resolved_root / "AGENTS.md"
        if agents_guide.is_file():
            agents_bytes = agents_guide.stat().st_size
            if agents_bytes > MAX_AGENTS_MD_BYTES:
                hard_violations.append(
                    f"`AGENTS.md` is {agents_bytes} bytes (>{MAX_AGENTS_MD_BYTES}-byte harness "
                    "rule-injection ceiling, causing silent Turn-1 tail truncation in new "
                    "conversations); state each rule once so 100% of norms load on Turn 1."
                )

    if is_fore_rsi_repo:
        hard_violations.extend(
            check_bilingual_markdown_counterparts(resolved_root, candidate_files)
        )

    checked_kb_roots: set[Path] = set()
    if not is_fore_rsi_repo:
        direct_kb = resolved_root / KNOWLEDGE_BASE_DIR_NAME
        if direct_kb.is_dir() and direct_kb.parent.name != "templates":
            checked_kb_roots.add(direct_kb.resolve())
    for file_path in candidate_files:
        for ancestor in (file_path, *file_path.parents):
            if (
                ancestor.name == KNOWLEDGE_BASE_DIR_NAME
                and ancestor.is_dir()
                and ancestor.parent.name != "templates"
            ):
                if ancestor.is_relative_to(resolved_root):
                    checked_kb_roots.add(ancestor.resolve())
                break
    for kb_root in sorted(checked_kb_roots):
        rel_kb = kb_root.relative_to(resolved_root).as_posix()
        try:
            validate_knowledge_tree(kb_root, source="builtin")
        except Exception as error:
            hard_violations.append(f"Invalid knowledge tree `{rel_kb}`: {error}")

    jinja_environment = jinja2.Environment()
    inspected_rel_paths: list[str] = []
    for file_path in candidate_files:
        if not file_path.is_file():
            continue
        rel_path = (
            file_path.relative_to(resolved_root).as_posix()
            if file_path.is_relative_to(resolved_root)
            else str(file_path)
        )
        if "/vendor/" in f"/{rel_path}" or rel_path.startswith("terminal/vendor/"):
            continue
        inspected_rel_paths.append(rel_path)

        try:
            source_text = file_path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            continue

        if file_path.suffix == ".j2":
            try:
                jinja_environment.parse(source_text)
            except jinja2.TemplateSyntaxError as error:
                hard_violations.append(
                    f"`{rel_path}:{error.lineno}` invalid Jinja2 syntax: {error.message}"
                )
            if is_fore_rsi_repo and rel_path.startswith("src/forersi/reporting/"):
                check_source_banned_buzzwords(
                    rel_path, source_text, hard_violations=hard_violations
                )
            continue

        if file_path.suffix == ".md":
            audit_markdown_document(
                rel_path,
                source_text,
                is_fore_rsi_repo=is_fore_rsi_repo,
                hard_violations=hard_violations,
            )
            continue

        if file_path.suffix == ".py":
            audit_python_hygiene(
                rel_path,
                source_text,
                enforce_spdx=is_fore_rsi_repo and rel_path.startswith(("src/forersi/", "scripts/")),
                hard_violations=hard_violations,
            )
            if is_fore_rsi_repo and rel_path.startswith(
                ("src/forersi/ui/", "src/forersi/reporting/")
            ):
                check_source_banned_buzzwords(
                    rel_path, source_text, hard_violations=hard_violations
                )
            continue

        if (
            file_path.suffix == ".rs"
            and is_fore_rsi_repo
            and rel_path.startswith("terminal/src/client/shell/sidebar_fore_rsi/")
            and "SPDX-License-Identifier: Apache-2.0" not in "\n".join(source_text.splitlines()[:8])
        ):
            hard_violations.append(
                f"`{rel_path}` is missing `// SPDX-License-Identifier: Apache-2.0` header."
            )

    added_cli_surfaces, added_numeric_cap_constants = (
        extract_added_review_surfaces(resolved_root, git_base=git_base)
        if is_fore_rsi_repo
        else ((), ())
    )
    return CraftAuditReport(
        root_directory=str(resolved_root),
        inspected_paths=tuple(inspected_rel_paths),
        hard_violations=tuple(hard_violations),
        added_cli_surfaces=added_cli_surfaces,
        added_numeric_cap_constants=added_numeric_cap_constants,
    )


def resolve_candidate_git_base(
    worktree_root: Path,
    repository_root: Path | None = None,
) -> str | None:
    """Return the Git base commit comparing `worktree_root` against `#0` (`repository_root`)."""
    resolved_worktree = worktree_root.expanduser().resolve()
    if not (resolved_worktree / ".git").exists():
        return None
    if repository_root is not None:
        resolved_repo = repository_root.expanduser().resolve()
        if resolved_repo != resolved_worktree and (resolved_repo / ".git").exists():
            repo_head = subprocess.run(
                ["git", "-C", str(resolved_repo), "rev-parse", "--verify", "HEAD"],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                check=False,
                creationflags=BACKGROUND_PROCESS_FLAGS,
            )
            if repo_head.returncode == 0 and repo_head.stdout.strip():
                base_ref = repo_head.stdout.strip()
                merge_base = subprocess.run(
                    ["git", "-C", str(resolved_worktree), "merge-base", "HEAD", base_ref],
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    check=False,
                    creationflags=BACKGROUND_PROCESS_FLAGS,
                )
                if merge_base.returncode == 0 and merge_base.stdout.strip():
                    return merge_base.stdout.strip()
                return base_ref
    return "HEAD"


def missing_cited_surface_tokens(
    surface_entries: Sequence[str],
    review_text: str,
) -> list[str]:
    """Return entries from `surface_entries` whose surface token is absent from `review_text`."""
    missing: list[str] = []
    for entry in surface_entries:
        parts = entry.split(":", 2)
        if len(parts) < 3:
            continue
        token = parts[2].split("=", 1)[0].strip()
        if token and token not in review_text:
            missing.append(entry)
    return missing


def extract_added_review_surfaces(
    root_directory: Path,
    *,
    git_base: str | None,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Extract newly added CLI subcommands/flags and numeric cap/duration constants vs `git_base`."""
    if not (root_directory / ".git").exists():
        return (), ()
    base_ref = git_base or "HEAD"
    changed_python_files = [
        path
        for path in discover_git_changed_paths(root_directory, git_base=base_ref)
        if path.suffix == ".py"
        and path.is_relative_to(root_directory)
        and path.relative_to(root_directory).as_posix().startswith("src/forersi/")
    ]
    if not changed_python_files:
        return (), ()

    added_cli: list[str] = []
    added_caps: list[str] = []
    for file_path in changed_python_files:
        rel_path = file_path.relative_to(root_directory).as_posix()
        try:
            current_source = file_path.read_text(encoding="utf-8")
            current_tree = ast.parse(current_source)
        except (OSError, UnicodeDecodeError, SyntaxError):
            continue

        baseline_source = read_git_file_at_ref(root_directory, base_ref, rel_path)
        baseline_tree: ast.Module | None = None
        if baseline_source is not None:
            try:
                baseline_tree = ast.parse(baseline_source)
            except SyntaxError:
                baseline_tree = None

        current_cli = collect_module_cli_surfaces(rel_path, current_tree)
        baseline_cli = (
            set(collect_module_cli_surfaces(rel_path, baseline_tree).keys())
            if baseline_tree is not None
            else set()
        )
        for cli_token, lineno in current_cli.items():
            if cli_token not in baseline_cli:
                added_cli.append(f"{rel_path}:{lineno}:{cli_token}")

        current_caps = collect_module_numeric_caps(current_tree)
        baseline_caps = (
            collect_module_numeric_caps(baseline_tree) if baseline_tree is not None else {}
        )
        for cap_name, (rendered_value, lineno) in current_caps.items():
            prior_entry = baseline_caps.get(cap_name)
            if prior_entry is None or prior_entry[0] != rendered_value:
                added_caps.append(f"{rel_path}:{lineno}:{cap_name}={rendered_value}")

    return tuple(dict.fromkeys(added_cli)), tuple(dict.fromkeys(added_caps))


def read_git_file_at_ref(
    root_directory: Path,
    base_ref: str,
    rel_path: str,
) -> str | None:
    """Read `rel_path` from Git object `<base_ref>:<rel_path>`, returning `None` when new."""
    completed = subprocess.run(
        ["git", "-C", str(root_directory), "show", f"{base_ref}:{rel_path}"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
        creationflags=BACKGROUND_PROCESS_FLAGS,
    )
    if completed.returncode != 0:
        return None
    return completed.stdout


def collect_module_cli_surfaces(
    rel_path: str,
    tree: ast.Module,
) -> dict[str, int]:
    """Return `{surface_token: lineno}` for CLI subcommands and `--flags` declared in `tree`."""
    surfaces: dict[str, int] = {}
    if rel_path == "src/forersi/config.py":
        for top_node in tree.body:
            if isinstance(top_node, ast.ClassDef) and top_node.name in {
                "Config",
                "WorkflowConfig",
            }:
                for statement in top_node.body:
                    if (
                        isinstance(statement, ast.AnnAssign)
                        and isinstance(statement.target, ast.Name)
                        and not statement.target.id.isupper()
                        and statement.target.id not in {"session_action", "workflow"}
                        and not statement.target.id.startswith("model_")
                        and "ClassVar" not in ast.unparse(statement.annotation)
                    ):
                        flag_name = extract_tyro_flag_name(
                            statement.target.id, statement.annotation
                        )
                        surfaces.setdefault(flag_name, statement.lineno)
    if rel_path.startswith("src/forersi/cli/"):
        for statement in tree.body:
            for target_name, value_node, lineno in iter_named_assignments(statement):
                if target_name == "SESSION_ACTIONS" and value_node is not None:
                    collection_node = (
                        value_node.args[0]
                        if isinstance(value_node, ast.Call)
                        and isinstance(value_node.func, ast.Name)
                        and value_node.func.id in {"frozenset", "set", "tuple", "list"}
                        and value_node.args
                        else value_node
                    )
                    if isinstance(collection_node, (ast.Set, ast.Tuple, ast.List)):
                        for element in collection_node.elts:
                            if isinstance(element, ast.Constant) and isinstance(element.value, str):
                                surfaces.setdefault(element.value, element.lineno or lineno)
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "add_argument"
            ):
                for arg in node.args:
                    if (
                        isinstance(arg, ast.Constant)
                        and isinstance(arg.value, str)
                        and arg.value.startswith("--")
                    ):
                        surfaces.setdefault(arg.value, arg.lineno)
    return surfaces


def extract_tyro_flag_name(field_name: str, annotation: ast.expr) -> str:
    """Resolve `--<flag>` for a `Config` / `WorkflowConfig` `tyro` field annotation."""
    for child in ast.walk(annotation):
        if (
            isinstance(child, ast.Call)
            and isinstance(child.func, ast.Name)
            and child.func.id == "arg"
        ):
            for keyword in child.keywords:
                if (
                    keyword.arg == "name"
                    and isinstance(keyword.value, ast.Constant)
                    and isinstance(keyword.value.value, str)
                    and keyword.value.value.strip()
                ):
                    return f"--{keyword.value.value.strip().lstrip('-')}"
    return f"--{field_name.replace('_', '-')}"


def collect_module_numeric_caps(
    tree: ast.Module,
) -> dict[str, tuple[str, int]]:
    """Return `{constant_name: (unparsed_value, lineno)}` for module/class numeric bounds in `tree`."""
    caps: dict[str, tuple[str, int]] = {}
    scope_prefixes: list[tuple[str, list[ast.stmt]]] = [("", tree.body)]
    for top_node in tree.body:
        if isinstance(top_node, ast.ClassDef):
            scope_prefixes.append((f"{top_node.name}.", top_node.body))
    for prefix, body in scope_prefixes:
        for statement in body:
            for target_name, value_node, lineno in iter_named_assignments(statement):
                if value_node is None or not is_numeric_limit_expression(value_node):
                    continue
                if NUMERIC_CAP_NAME_RE.search(
                    target_name
                ) or expression_uses_calendar_day_multiplier(value_node):
                    rendered_value = " ".join(ast.unparse(value_node).split())
                    qualified_name = (
                        f"{prefix}{target_name}" if not target_name.isupper() else target_name
                    )
                    caps[qualified_name] = (rendered_value, lineno)
    return caps


def iter_named_assignments(
    statement: ast.stmt,
) -> list[tuple[str, ast.expr | None, int]]:
    """Yield `(identifier, value_expr, lineno)` pairs for simple module/class assignments."""
    if isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
        return [(statement.target.id, statement.value, statement.lineno)]
    if isinstance(statement, ast.Assign):
        return [
            (target.id, statement.value, statement.lineno)
            for target in statement.targets
            if isinstance(target, ast.Name)
        ]
    return []


def is_numeric_limit_expression(value_node: ast.expr) -> bool:
    """Return `True` when `value_node` evaluates a numeric scalar/timedelta bound (not str/bool/collection)."""
    if isinstance(value_node, (ast.Dict, ast.List, ast.Set, ast.Tuple)):
        return False
    if isinstance(value_node, ast.Constant):
        return isinstance(value_node.value, (int, float)) and not isinstance(value_node.value, bool)
    has_number = any(
        isinstance(child, ast.Constant)
        and isinstance(child.value, (int, float))
        and not isinstance(child.value, bool)
        for child in ast.walk(value_node)
    )
    if not has_number:
        return False
    if isinstance(value_node, (ast.BinOp, ast.UnaryOp)):
        return True
    if isinstance(value_node, ast.Call):
        func_name = (
            value_node.func.id
            if isinstance(value_node.func, ast.Name)
            else value_node.func.attr
            if isinstance(value_node.func, ast.Attribute)
            else ""
        )
        return func_name in {"timedelta", "int", "float", "max", "min"}
    return False


def expression_uses_calendar_day_multiplier(value_node: ast.expr) -> bool:
    """Return `True` when `value_node` multiplies by `86400` or constructs `timedelta(days=/weeks=)`."""
    for child in ast.walk(value_node):
        if (
            isinstance(child, ast.Constant)
            and isinstance(child.value, (int, float))
            and not isinstance(child.value, bool)
            and child.value in (86400, 86400.0)
        ):
            return True
        if isinstance(child, ast.Call):
            func_name = (
                child.func.id
                if isinstance(child.func, ast.Name)
                else child.func.attr
                if isinstance(child.func, ast.Attribute)
                else ""
            )
            if func_name == "timedelta" and any(
                keyword.arg in {"days", "weeks"} for keyword in child.keywords
            ):
                return True
    return False


def discover_git_changed_paths(root_directory: Path, git_base: str | None = None) -> list[Path]:
    """Return existing modified/added/untracked files inside `root_directory` via `git`."""
    discovered: set[Path] = set()
    diff_commands: list[list[str]] = []
    if git_base:
        diff_commands.append(["git", "-C", str(root_directory), "diff", "--name-only", git_base])
    diff_commands.extend(
        [
            ["git", "-C", str(root_directory), "diff", "--name-only", "HEAD"],
            ["git", "-C", str(root_directory), "ls-files", "--others", "--exclude-standard"],
        ]
    )
    for command in diff_commands:
        completed = subprocess.run(
            command,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
        if completed.returncode != 0:
            continue
        for raw_line in completed.stdout.splitlines():
            cleaned = raw_line.strip()
            if cleaned:
                candidate = (root_directory / cleaned).resolve()
                if candidate.is_file():
                    discovered.add(candidate)
    return sorted(discovered)


def resolve_audit_targets(
    root_directory: Path,
    *,
    target_paths: Sequence[str | Path] | None,
    git_base: str | None,
) -> list[Path]:
    """Resolve explicit `target_paths`, Git diff paths, or directory tree files for auditing."""
    if target_paths:
        resolved_targets: list[Path] = []
        for entry in target_paths:
            candidate = Path(entry).expanduser()
            candidate = (
                candidate.resolve()
                if candidate.is_absolute()
                else (root_directory / candidate).resolve()
            )
            if candidate.is_file():
                resolved_targets.append(candidate)
            elif candidate.is_dir():
                for child in sorted(candidate.rglob("*")):
                    if is_auditable_repo_file(child, root_directory):
                        resolved_targets.append(child.resolve())
        return list(dict.fromkeys(resolved_targets))

    if (root_directory / ".git").exists():
        git_paths = discover_git_changed_paths(root_directory, git_base=git_base)
        if git_paths or git_base:
            return git_paths

    return [
        child.resolve()
        for child in sorted(root_directory.rglob("*"))
        if is_auditable_repo_file(child, root_directory)
    ]


def is_auditable_repo_file(file_path: Path, root_directory: Path) -> bool:
    """Return `True` when `file_path` is a non-excluded `.py`, `.rs`, `.j2`, or `.md` file."""
    if not file_path.is_file() or file_path.suffix not in {".py", ".rs", ".j2", ".md"}:
        return False
    if file_path.name.endswith(".local.md"):
        return False
    if file_path.is_relative_to(root_directory) and (
        file_path.relative_to(root_directory).as_posix().startswith("tasks/local/")
    ):
        return False
    return not any(part in EXCLUDED_WALK_DIRECTORIES for part in file_path.parts)


def audit_python_hygiene(
    rel_path: str,
    source_text: str,
    *,
    enforce_spdx: bool,
    hard_violations: list[str],
) -> None:
    """Check one Python module for SPDX header, syntax, `_foo` bans, and embedded script strings."""
    header_window = "\n".join(source_text.splitlines()[:8])
    if enforce_spdx and "SPDX-License-Identifier: Apache-2.0" not in header_window:
        hard_violations.append(
            f"`{rel_path}` is missing `# SPDX-License-Identifier: Apache-2.0` header."
        )

    in_knowledge_base = f"/{KNOWLEDGE_BASE_DIR_NAME}/" in f"/{rel_path}"
    in_standalone_script = rel_path.startswith("scripts/") or in_knowledge_base
    try:
        tree = ast.parse(source_text)
    except SyntaxError as error:
        hard_violations.append(f"`{rel_path}:{error.lineno}` Python SyntaxError: {error.msg}")
        return

    docstring_nodes = collect_docstring_constant_nodes(tree)
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            name = node.name
            if (
                name.startswith("_")
                and not (name.startswith("__") and name.endswith("__"))
                and name not in ALLOWED_FRAMEWORK_PRIVATE_METHODS
                and not in_knowledge_base
            ):
                hard_violations.append(
                    f"`{rel_path}:{node.lineno}` defines leading-underscore function/method "
                    f"`{name}` (use direct domain names and `__all__`)."
                )
        elif (
            not in_standalone_script
            and isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and id(node) not in docstring_nodes
            and is_embedded_python_script_literal(node.value)
        ):
            line_count = len(node.value.splitlines())
            hard_violations.append(
                f"`{rel_path}:{node.lineno}` embeds a {line_count}-line Python script inside a "
                "string literal (invisible to Ruff, `ty`, and dead-code checks); extract a "
                "standalone typed `.py` module."
            )


def check_source_banned_buzzwords(
    rel_path: str,
    source_text: str,
    *,
    hard_violations: list[str],
) -> None:
    """Flag banned insider buzzwords inside user-facing UI or reporting modules and templates."""
    for lineno, raw_line in enumerate(source_text.splitlines(), 1):
        if raw_line.lstrip().startswith("#"):
            continue
        if matched := BANNED_DOC_BUZZWORD_RE.search(raw_line):
            hard_violations.append(
                f"`{rel_path}:{lineno}` uses banned buzzword `{matched.group(0)}` in UI/reporting "
                "copy (use plain everyday language; `实验` instead of `实测`)."
            )
            return


def audit_markdown_document(
    rel_path: str,
    source_text: str,
    *,
    is_fore_rsi_repo: bool,
    hard_violations: list[str],
) -> None:
    """Check repository Markdown documentation for SPDX headers, `**` bold, and banned buzzwords."""
    if (
        not is_fore_rsi_repo
        or rel_path.startswith("tasks/local/")
        or rel_path.endswith(".local.md")
    ):
        return
    is_repo_doc = rel_path in {
        "AGENTS.md",
        "CONTRIBUTING.md",
        "CONTRIBUTING_zh.md",
        "README.md",
        "README_zh.md",
    } or rel_path.startswith(("docs/", "tasks/", ".agents/skills/forersi-maintain/"))
    if not is_repo_doc:
        return
    if rel_path.startswith("docs/") and "SPDX-License-Identifier: Apache-2.0" not in "\n".join(
        source_text.splitlines()[:8]
    ):
        hard_violations.append(
            f"`{rel_path}` is missing `<!-- SPDX-License-Identifier: Apache-2.0 -->` header."
        )

    check_buzzwords = rel_path in {
        "CONTRIBUTING.md",
        "CONTRIBUTING_zh.md",
        "README.md",
        "README_zh.md",
    } or rel_path.startswith(("docs/", "tasks/"))
    bold_flagged = False
    buzzword_flagged = False
    in_code_fence = False
    for lineno, raw_line in enumerate(source_text.splitlines(), 1):
        if raw_line.lstrip().startswith("```"):
            in_code_fence = not in_code_fence
            continue
        if in_code_fence:
            continue
        without_code_spans = INLINE_CODE_SPAN_RE.sub("", raw_line)
        if not bold_flagged and "**" in without_code_spans:
            hard_violations.append(
                f"`{rel_path}:{lineno}` uses `**` bold emphasis in repository documentation."
            )
            bold_flagged = True
        if (
            check_buzzwords
            and not buzzword_flagged
            and (matched := BANNED_DOC_BUZZWORD_RE.search(without_code_spans))
        ):
            hard_violations.append(
                f"`{rel_path}:{lineno}` uses banned buzzword `{matched.group(0)}` in "
                "repository documentation (use plain technical prose; `实验` instead of `实测`)."
            )
            buzzword_flagged = True
        if bold_flagged and (buzzword_flagged or not check_buzzwords):
            break


def check_bilingual_markdown_counterparts(
    root_directory: Path,
    changed_files: Sequence[Path],
) -> list[str]:
    """Verify every `docs/*.md` or tracked `tasks/**/*.md` file has its bilingual counterpart."""
    violations: list[str] = []
    for file_path in changed_files:
        if (
            file_path.suffix != ".md"
            or file_path.name.endswith(".local.md")
            or not file_path.is_relative_to(root_directory)
        ):
            continue
        rel_path = file_path.relative_to(root_directory).as_posix()
        if rel_path.startswith("tasks/local/") or not rel_path.startswith(("docs/", "tasks/")):
            continue
        if file_path.name.endswith("_zh.md"):
            counterpart = file_path.with_name(f"{file_path.name.removesuffix('_zh.md')}.md")
        else:
            counterpart = file_path.with_name(f"{file_path.stem}_zh.md")
        if not counterpart.is_file():
            rel_counterpart = counterpart.relative_to(root_directory).as_posix()
            violations.append(
                f"`{rel_path}` is missing its bilingual counterpart file `{rel_counterpart}`."
            )
    return list(dict.fromkeys(violations))


def find_pycache_ghost_directories(
    root_directory: Path,
    *,
    is_fore_rsi_repo: bool,
) -> list[str]:
    """Return relative paths of directories that contain only `__pycache__` / `.pyc` artifacts."""
    scan_root = root_directory / "src" / "forersi" if is_fore_rsi_repo else root_directory
    if not scan_root.is_dir():
        return []
    ghosts: list[str] = []
    for directory in sorted(scan_root.rglob("*")):
        if (
            not directory.is_dir()
            or directory.name == "__pycache__"
            or "__pycache__" in directory.parts
        ):
            continue
        non_cache_entries = [
            entry
            for entry in directory.rglob("*")
            if entry.is_file()
            and "__pycache__" not in entry.parts
            and not entry.name.endswith((".pyc", ".pyo", ".DS_Store"))
        ]
        has_cache = any(entry.name == "__pycache__" for entry in directory.iterdir())
        if has_cache and not non_cache_entries:
            ghosts.append(directory.relative_to(root_directory).as_posix())
    return ghosts


def collect_docstring_constant_nodes(tree: ast.AST) -> set[int]:
    """Return `id(expr.value)` for module, class, and function docstring AST `Constant` nodes."""
    docstring_ids: set[int] = set()
    for node in ast.walk(tree):
        if (
            isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
            and node.body
            and isinstance(node.body[0], ast.Expr)
            and isinstance(node.body[0].value, ast.Constant)
            and isinstance(node.body[0].value.value, str)
        ):
            docstring_ids.add(id(node.body[0].value))
    return docstring_ids


def is_embedded_python_script_literal(literal_text: str) -> bool:
    """Return `True` when `literal_text` hides a multi-function/import Python script inside a `str`."""
    lines = literal_text.splitlines()
    if len(lines) < MIN_EMBEDDED_PYTHON_SCRIPT_LINES:
        return False
    if "import " not in literal_text or "def " not in literal_text:
        return False
    dedented = textwrap.dedent(literal_text).strip()
    try:
        embedded_tree = ast.parse(dedented)
    except SyntaxError:
        return False
    has_import = any(isinstance(item, (ast.Import, ast.ImportFrom)) for item in embedded_tree.body)
    has_def = any(
        isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
        for item in embedded_tree.body
    )
    return has_import and has_def


def run_craft_audit_cli(argv: Sequence[str] | None = None) -> int:
    """Execute `audit_fore_rsi_craft` from the command line for `pre-commit` and Layer-3 checks.

    CLI flow:
        parse `--root` / `--base` / `--json` / `--strict` / `paths`
          --> `audit_fore_rsi_craft(...)` --> write JSON or summary --> exit 1 on `--strict` violations
    """
    parser = argparse.ArgumentParser(
        prog="python -m forersi.workflows.maintain.craft_audit",
        description="Run ForeRSI deterministic format and repository-hygiene checks.",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path.cwd(),
        help="Root repository or candidate workflow directory (default: cwd).",
    )
    parser.add_argument(
        "--base",
        type=str,
        default=None,
        help="Optional Git base ref (for example `origin/main`) to scope changed files.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit JSON report instead of text summary.",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Exit with code 1 when any hard violation is detected.",
    )
    parser.add_argument(
        "paths",
        nargs="*",
        help="Optional explicit relative or absolute file/directory paths to audit.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)
    report = audit_fore_rsi_craft(
        args.root,
        target_paths=args.paths or None,
        git_base=args.base,
    )
    if args.json:
        sys.stdout.write(json.dumps(asdict(report), indent=2, ensure_ascii=False) + "\n")
    else:
        sys.stdout.write(report.format_markdown_summary() + "\n")
    if args.strict and report.hard_violations:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(run_craft_audit_cli())
