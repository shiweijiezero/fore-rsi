# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Audit immutable candidate workflow packages for import isolation, prefixed templates, and rollback.

Verification flow:
    workflow.py source + templates --> audit_workflow_package (import & Jinja2 prefix checks)
                                   --> WorkflowSwitchSimulator.switch_to
                                         +-- boot succeeds --> status="active" in active_workflow.json
                                         +-> boot defect ----> automatic rollback to previous/v0
"""

from __future__ import annotations

import ast
import re
import textwrap
from collections.abc import Callable, Mapping, Set
from dataclasses import dataclass

__all__ = [
    "BUILTIN_TEMPLATE_PREFIXES",
    "ActiveWorkflowRecord",
    "PackageAuditReport",
    "WorkflowSwitchSimulator",
    "audit_workflow_package",
]

BUILTIN_TEMPLATE_PREFIXES: frozenset[str] = frozenset(
    {
        "task-default/",
        "task-inference/",
        "rsi-default/",
        "sidecar-checker/",
        "sidecar-watchdog/",
        "sidecar-knowledge-live/",
        "sidecar-knowledge-distill/",
        "sidecar-knowledge-survey/",
    }
)
_EXTENDS_RE = re.compile(r"""\{%-?\s*extends\s+["']([^"']+)["']""")


@dataclass(frozen=True, slots=True)
class PackageAuditReport:
    """Static import-isolation and template-prefix diagnosis for an immutable candidate workflow."""

    defined_members: tuple[str, ...]
    unportable_imports: tuple[str, ...]
    unprefixed_extends: tuple[str, ...]

    @property
    def is_switch_ready(self) -> bool:
        """Return `True` when zero leaky imports or recursive unprefixed `extends` exist."""
        return not self.unportable_imports and not self.unprefixed_extends


@dataclass(frozen=True, slots=True)
class ActiveWorkflowRecord:
    """Minimal `runtime/active_workflow.json` state written by `reload_inner_session_with_workflow`."""

    status: str
    workflow_dir: str
    previous_workflow_dir: str | None
    fallback_dir: str | None
    error: str | None = None


def audit_workflow_package(
    source_text: str,
    *,
    package_local_modules: Set[str] = frozenset(),
    prompt_templates: Mapping[str, str] | None = None,
) -> PackageAuditReport:
    """Inspect `workflow.py` AST and optional Jinja2 templates before calling `switch_inner_workflow`.

    Flow:
        parse AST --> allow installed third-party packages while flagging bare unprefixed
                      imports of `package_local_modules` and parent-escaping `level > 1` imports
                  --> scan candidate Jinja2 templates for unprefixed `extends` tags that would
                      self-recurse under `PrefixLoader`

    Mirrors `validate_candidate_workflow_directory` in `src/forersi/workflows/rsi/default/tools.py`.
    """
    tree = ast.parse(textwrap.dedent(source_text))
    defined: list[str] = []
    bad_imports: list[str] = []
    bad_extends: list[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top_pkg = alias.name.split(".", 1)[0]
                if top_pkg in package_local_modules:
                    bad_imports.append(alias.name)
        elif isinstance(node, ast.ImportFrom):
            if node.level > 1:
                rel_target = "." * node.level + (node.module or "")
                bad_imports.append(rel_target)
            elif node.level == 0 and node.module is not None:
                top_pkg = node.module.split(".", 1)[0]
                if top_pkg in package_local_modules:
                    bad_imports.append(node.module)

    for node in tree.body:
        if not isinstance(node, ast.ClassDef):
            continue
        for member in node.body:
            symbol = _extract_member_name(member)
            if symbol is not None:
                defined.append(symbol)

    for rel_name, template_text in (prompt_templates or {}).items():
        for match in _EXTENDS_RE.finditer(template_text):
            target = match.group(1).strip()
            if not any(target.startswith(prefix) for prefix in BUILTIN_TEMPLATE_PREFIXES):
                bad_extends.append(f"{rel_name} -> {target}")

    return PackageAuditReport(
        defined_members=tuple(defined),
        unportable_imports=tuple(sorted(set(bad_imports))),
        unprefixed_extends=tuple(sorted(set(bad_extends))),
    )


class WorkflowSwitchSimulator:
    """Simulates `switch_inner_workflow` activation and automatic `previous`/`v0` rollback."""

    __slots__ = ("active_dir", "record")

    def __init__(self, initial_dir: str) -> None:
        self.active_dir = initial_dir
        self.record = ActiveWorkflowRecord("active", initial_dir, None, None)

    def switch_to(
        self,
        candidate_dir: str,
        boot_fn: Callable[[str], None],
    ) -> ActiveWorkflowRecord:
        """Activate `candidate_dir` or roll back automatically to `previous_workflow_dir`."""
        previous = self.active_dir
        try:
            boot_fn(candidate_dir)
        except Exception as exc:
            self.active_dir = previous
            self.record = ActiveWorkflowRecord(
                status="rolled_back",
                workflow_dir=candidate_dir,
                previous_workflow_dir=previous,
                fallback_dir=previous,
                error=f"{type(exc).__name__}: {exc}",
            )
            return self.record
        self.active_dir = candidate_dir
        self.record = ActiveWorkflowRecord(
            status="active",
            workflow_dir=candidate_dir,
            previous_workflow_dir=previous,
            fallback_dir=None,
            error=None,
        )
        return self.record


def _extract_member_name(statement: ast.stmt) -> str | None:
    if isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return statement.name
    if isinstance(statement, ast.Assign):
        for target in statement.targets:
            if isinstance(target, ast.Name):
                return target.id
    if isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
        return statement.target.id
    return None
