# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Discover, validate, and instantiate built-in, plugin, directory, and file workflows.

`cli/validation.py` and `sessions/host.py` resolve `--workflow` values through the static built-in
manifest (`discover_builtin_workflows()`) and `load_workflow_class()` before allocating terminal or
session resources, then call `create_workflow_runner()` inside the detached workflow host process.
Candidate workflow directories are validated inside an ephemeral subprocess so untrusted workflow
code never pollutes the host process `sys.modules`.
"""

from __future__ import annotations

import ast
import importlib.util
import inspect
import itertools
import json
import os
import re
import shutil
import subprocess
import sys
import types
from collections.abc import Generator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib.machinery import ModuleSpec
from importlib.metadata import entry_points
from pathlib import Path
from pkgutil import resolve_name
from typing import TYPE_CHECKING

from forersi.config import Config, WorkflowConfig
from forersi.sessions.location import (
    looks_like_workflow_path_spec,
    split_workflow_spec_class_suffix,
)
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    exclusive_file_lock,
    read_json_object,
    read_jsonl_objects,
    resolve_project_path,
    write_private_text,
)
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS
from forersi.workflow_runtimes.knowledge.store import KNOWLEDGE_DIR_NAME

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

__all__ = [
    "BUILTIN_WORKFLOWS_ROOT",
    "append_workflow_transition_history",
    "archive_prior_session_workflow",
    "canonicalize_workflow_spec",
    "collect_workflow_files",
    "companion_sidecar_workflow_name",
    "copy_workflow_tree",
    "create_workflow_runner",
    "discover_builtin_workflows",
    "load_workflow_class",
    "load_workflow_class_from_directory",
    "read_active_workflow_state",
    "scan_workflow_file_name",
    "validate_candidate_workflow_subprocess",
    "validate_saved_workflow_session",
    "validate_workflow_spec",
    "workflow_requires_agent_runtime",
]

WORKFLOW_ENTRY_POINT_GROUP = "forersi.workflows"
DYNAMIC_MODULE_SEQ = itertools.count(1)
DYNAMIC_WORKFLOW_PACKAGE_PREFIX = "forersi_workflow_pkg_"
MAX_RETAINED_WORKFLOW_ARCHIVES = 5
SLUG_CLEAN_RE = re.compile(r"[^A-Za-z0-9_]+")
ARCHIVE_SEQ_PREFIX_RE = re.compile(r"^(\d+)(?:-|$)")

BUILTIN_WORKFLOWS_ROOT = (Path(__file__).resolve().parents[1] / "workflows").resolve()

SKIPPED_WORKFLOW_COPY_NAMES: frozenset[str] = frozenset(
    {
        ".git",
        ".DS_Store",
        "__pycache__",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        ".venv",
        "venv",
        "build",
        "dist",
    }
)


@dataclass(frozen=True, slots=True)
class BuiltinWorkflowDeclaration:
    """Static manifest entry for one built-in `src/forersi/workflows/**/workflow.py` package."""

    workflow_name: str
    class_name: str
    target: str
    package_dir: Path
    checkpoint_module: str | None
    requires_agent_runtime: bool = True


_BUILTIN_WORKFLOW_SPECS: tuple[tuple[str, str, str, str, str | None], ...] = (
    (
        "task-default",
        "TaskDefaultWorkflow",
        "forersi.workflows.task.default.workflow:TaskDefaultWorkflow",
        "task/default",
        "forersi.workflows.task.default.checkpoint:load_checkpoint",
    ),
    (
        "task-inference",
        "TaskInferenceWorkflow",
        "forersi.workflows.task.inference.workflow:TaskInferenceWorkflow",
        "task/inference",
        "forersi.workflows.task.default.checkpoint:load_checkpoint",
    ),
    (
        "rsi-default",
        "RsiDefaultWorkflow",
        "forersi.workflows.rsi.default.workflow:RsiDefaultWorkflow",
        "rsi/default",
        None,
    ),
    (
        "sidecar-checker",
        "SidecarCheckerWorkflow",
        "forersi.workflows.sidecar.checker.workflow:SidecarCheckerWorkflow",
        "sidecar/checker",
        None,
    ),
    (
        "sidecar-watchdog",
        "SidecarWatchdogWorkflow",
        "forersi.workflows.sidecar.watchdog.workflow:SidecarWatchdogWorkflow",
        "sidecar/watchdog",
        None,
    ),
    (
        "sidecar-knowledge-live",
        "SidecarKnowledgeLiveWorkflow",
        "forersi.workflows.sidecar.knowledge.live.workflow:SidecarKnowledgeLiveWorkflow",
        "sidecar/knowledge/live",
        None,
    ),
    (
        "sidecar-knowledge-distill",
        "SidecarKnowledgeDistillWorkflow",
        "forersi.workflows.sidecar.knowledge.distill.workflow:SidecarKnowledgeDistillWorkflow",
        "sidecar/knowledge/distill",
        None,
    ),
    (
        "sidecar-knowledge-survey",
        "SidecarKnowledgeSurveyWorkflow",
        "forersi.workflows.sidecar.knowledge.survey.workflow:SidecarKnowledgeSurveyWorkflow",
        "sidecar/knowledge/survey",
        None,
    ),
)


def discover_builtin_workflows(
    root: Path | None = None,
) -> dict[str, BuiltinWorkflowDeclaration]:
    """Return built-in workflow declarations from the static manifest (verified by `verify_all_builtin_workflows`)."""
    resolved_root = root.expanduser().resolve() if root is not None else BUILTIN_WORKFLOWS_ROOT
    if not resolved_root.is_dir():
        return {}
    discovered: dict[str, BuiltinWorkflowDeclaration] = {}
    for wf_name, class_name, target, rel_dir, checkpoint_module in _BUILTIN_WORKFLOW_SPECS:
        pkg_dir = (resolved_root / rel_dir).resolve()
        if (pkg_dir / "workflow.py").is_file():
            discovered[wf_name] = BuiltinWorkflowDeclaration(
                workflow_name=wf_name,
                class_name=class_name,
                target=target,
                package_dir=pkg_dir,
                checkpoint_module=checkpoint_module,
            )
    return discovered


def scan_workflow_file_name(workflow_file: Path) -> str | None:
    """Extract the self-declared `workflow_name` string literal from `workflow_file`, if present."""
    if not workflow_file.is_file():
        return None
    try:
        tree = ast.parse(workflow_file.read_text(encoding="utf-8"), filename=str(workflow_file))
    except (OSError, UnicodeError, SyntaxError):
        return None
    declared: str | None = None
    for stmt in tree.body:
        if not isinstance(stmt, ast.ClassDef):
            continue
        for member in stmt.body:
            value_node: ast.expr | None = None
            if (
                isinstance(member, ast.Assign)
                and len(member.targets) == 1
                and isinstance(member.targets[0], ast.Name)
                and member.targets[0].id == "workflow_name"
            ) or (
                isinstance(member, ast.AnnAssign)
                and isinstance(member.target, ast.Name)
                and member.target.id == "workflow_name"
            ):
                value_node = member.value
            if (
                isinstance(value_node, ast.Constant)
                and isinstance(value_node.value, str)
                and value_node.value.strip()
            ):
                declared = value_node.value.strip()
    return declared


_CANDIDATE_VALIDATION_SCRIPT = """
import json, sys
from pathlib import Path
from forersi.workflow_runtimes.loader import load_workflow_class_from_directory
from forersi.workflow_runtimes.workflow_check.static_contracts import verify_workflow_templates
from forersi.workflows.rsi.default.workflow import RsiDefaultWorkflow

cand_dir = Path(sys.argv[1]).resolve()
require_task_layer = sys.argv[2] == "1"
try:
    loaded_cls = load_workflow_class_from_directory(cand_dir)
except Exception as error:
    print(json.dumps({"stage": "import", "error": str(error)}))
    raise SystemExit(1)

wf_name = str(getattr(loaded_cls, "workflow_name", "") or "").strip()
if require_task_layer:
    low = wf_name.lower()
    if low == "rsi-default" or low.startswith("sidecar-") or issubclass(loaded_cls, RsiDefaultWorkflow):
        print(json.dumps({"stage": "layer", "error": f"must be a Task-layer workflow, not `{wf_name}`."}))
        raise SystemExit(1)

prompts_root = cand_dir / "prompts"
if prompts_root.is_dir():
    prompt_dirs = tuple(
        dict.fromkeys(
            [
                prompts_root.resolve(),
                *(Path(p).resolve() for p in getattr(loaded_cls, "prompts_dirs", ())),
            ]
        )
    )
    _, violations = verify_workflow_templates(wf_name, prompt_dirs)
    if violations:
        print(json.dumps({"stage": "templates", "error": repr(violations)}))
        raise SystemExit(1)
"""


def validate_candidate_workflow_subprocess(
    candidate_dir: Path,
    *,
    label: str,
    require_task_layer: bool = True,
    timeout_seconds: float = 30.0,
) -> None:
    """Validate `<candidate_dir>/workflow.py` and `.j2` templates in an isolated Python subprocess.

    Provides OS process isolation so untrusted or candidate workflow code never imports into or
    pollutes the host process `sys.modules`. Raises `ValueError` with a descriptive message on failure.
    """
    resolved = candidate_dir.expanduser().resolve()
    try:
        proc = subprocess.run(
            [
                sys.executable,
                "-B",
                "-c",
                _CANDIDATE_VALIDATION_SCRIPT,
                str(resolved),
                "1" if require_task_layer else "0",
            ],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
            check=False,
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
    except subprocess.TimeoutExpired as error:
        raise ValueError(
            f"{label} validation timed out after {timeout_seconds:g}s in isolated subprocess."
        ) from error
    except OSError as error:
        raise ValueError(
            f"{label} failed to start isolated validation subprocess: {error}"
        ) from error

    if proc.returncode == 0:
        return

    detail = (proc.stderr or proc.stdout or "").strip()
    for line in reversed((proc.stdout or "").splitlines()):
        with suppress(json.JSONDecodeError, TypeError, ValueError):
            payload = json.loads(line)
            if isinstance(payload, dict) and "stage" in payload and "error" in payload:
                stage = str(payload["stage"])
                err = str(payload["error"])
                if stage == "import":
                    raise ValueError(f"{label} failed syntax/import load: {err}")
                if stage == "layer":
                    raise ValueError(f"{label} {err}")
                if stage == "templates":
                    raise ValueError(f"{label} failed template checks: {err}")
                raise ValueError(f"{label} failed validation ({stage}): {err}")
    raise ValueError(
        f"{label} failed syntax/import load: {detail or f'exit code {proc.returncode}'}"
    )


def create_workflow_runner(
    config: Config,
    *,
    resume: bool = False,
    elastic_slots_configured: bool = False,
    drain_on_budget_configured: bool = False,
) -> WorkflowRunner:
    """Resolve `config.workflow.workflow_name` and build the session's `WorkflowRunner`."""
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    canonical = canonicalize_workflow_spec(config.workflow.workflow_name)
    config.workflow.workflow_name = canonical
    return WorkflowRunner(
        workflow_class=load_workflow_class(canonical),
        workflow_config=config.workflow,
        session_name=config.session,
        output_dir=config.output_dir,
        cache_dir=config.cache_dir,
        resume=resume,
        workflow_spec=canonical,
        elastic_slots_configured=elastic_slots_configured,
        drain_on_budget_configured=drain_on_budget_configured,
        cli_cost_budget=config.budget,
        cli_time_budget=config.timeout,
    )


def canonicalize_workflow_spec(workflow_spec: str) -> str:
    """Normalize built-in names, workflow directories, `.py` files, and `module:ClassName` specs."""
    spec = workflow_spec.strip()
    if spec in discover_builtin_workflows():
        return spec

    raw_path, class_suffix = split_workflow_spec_class_suffix(spec)
    candidate = Path(raw_path).expanduser()
    if looks_like_workflow_path_spec(raw_path) or (
        candidate.is_dir() and (candidate / "workflow.py").is_file()
    ):
        resolved_file = resolve_workflow_source_file(candidate, original_spec=workflow_spec)
        return f"{resolved_file}{class_suffix}"
    return spec


def validate_workflow_spec(workflow_spec: str) -> None:
    """Verify `workflow_spec` names a built-in, plugin, directory, `.py`, or `module:ClassName` workflow."""
    spec = canonicalize_workflow_spec(workflow_spec)
    if spec in discover_builtin_workflows():
        return
    prior_dont_write_bytecode = sys.dont_write_bytecode
    prior_dynamic_keys = {
        key for key in sys.modules if key.startswith(DYNAMIC_WORKFLOW_PACKAGE_PREFIX)
    }
    sys.dont_write_bytecode = True
    try:
        load_workflow_class(spec)
    finally:
        sys.dont_write_bytecode = prior_dont_write_bytecode
        for key in [
            k
            for k in list(sys.modules)
            if k.startswith(DYNAMIC_WORKFLOW_PACKAGE_PREFIX) and k not in prior_dynamic_keys
        ]:
            sys.modules.pop(key, None)


def workflow_requires_agent_runtime(workflow_spec: str) -> bool:
    """Return True when `workflow_spec` registers at least one native CLI agent role."""
    spec = canonicalize_workflow_spec(workflow_spec)
    builtins = discover_builtin_workflows()
    if (decl := builtins.get(spec)) is not None:
        return decl.requires_agent_runtime
    return bool(load_workflow_class(spec).agent_roles)


def validate_saved_workflow_session(workflow_spec: str, session_directory: Path) -> None:
    """Validate persisted stores for `session_directory` without unnecessary runtime imports."""
    spec = canonicalize_workflow_spec(workflow_spec)
    decl = discover_builtin_workflows().get(spec)
    if decl is not None and decl.checkpoint_module is not None:
        from forersi.workflow_runtimes.base_workflow import BaseWorkflow

        BaseWorkflow.validate_saved_session(session_directory)
        load_ckpt = resolve_name(decl.checkpoint_module)
        try:
            load_ckpt(session_directory)
        except (OSError, ValueError, KeyError, TypeError) as error:
            raise ValueError(
                f"Session {session_directory.name!r} uses an incompatible or corrupted saved format "
                f"and cannot be opened ({error}); delete it with "
                f"'forersi delete --session {session_directory.name}' or choose a new session name."
            ) from error
        return
    load_workflow_class(spec).validate_saved_session(session_directory)


def load_workflow_class(workflow_spec: str) -> type[BaseWorkflow]:
    """Resolve `workflow_spec` by built-in name, directory, `.py` file, `module:ClassName`, or plugin.

    Resolution order:
        workflow dir / `.py`    --> `canonicalize_workflow_spec` -> `load_workflow_class_from_file`
        `<file.py>:ClassName`   --> `load_workflow_class_from_file`
        `module:ClassName`      --> add cwd & project root to `sys.path` --> `pkgutil.resolve_name`
        built-in name           --> `discover_builtin_workflows()[spec]` --> `pkgutil.resolve_name`
        plugin name             --> `entry_points(group="forersi.workflows")` --> `plugin.load()`
            --> verify concrete `BaseWorkflow` subclass with non-empty `workflow_name`
    """
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow

    spec = canonicalize_workflow_spec(workflow_spec)
    builtins = discover_builtin_workflows()
    target: object
    module_or_path, class_suffix = split_workflow_spec_class_suffix(spec)
    class_name = class_suffix.removeprefix(":")
    has_class_suffix = bool(class_suffix)
    if has_class_suffix and module_or_path.endswith(".py"):
        target = load_workflow_class_from_file(Path(module_or_path), class_name)
    elif spec.endswith(".py"):
        target = load_workflow_class_from_file(Path(spec))
    elif has_class_suffix:
        with _temporary_project_import_paths():
            try:
                target = resolve_name(spec)
            except (ImportError, AttributeError, ValueError) as error:
                raise ValueError(f"Cannot load workflow {workflow_spec!r}: {error}") from error
    elif (decl := builtins.get(spec)) is not None:
        target = resolve_name(decl.target)
    else:
        plugins = {item.name: item for item in entry_points(group=WORKFLOW_ENTRY_POINT_GROUP)}
        plugin = plugins.get(spec)
        if plugin is not None:
            target = plugin.load()
        else:
            available = ", ".join(available_workflow_names())
            raise ValueError(
                f"Unknown workflow {workflow_spec!r}. "
                f"Available workflows: {available} (or pass a workflow directory, path/workflow.py, or module:ClassName)."
            )

    if (
        not inspect.isclass(target)
        or not issubclass(target, BaseWorkflow)
        or inspect.isabstract(target)
    ):
        raise ValueError(
            f"Workflow {workflow_spec!r} must resolve to a concrete BaseWorkflow subclass."
        )
    if not target.workflow_name or not target.workflow_name.strip():
        raise ValueError(f"Workflow {target.__name__} must define a non-empty workflow_name.")
    return target


def load_workflow_class_from_directory(
    directory: Path,
    class_name: str = "",
) -> type[BaseWorkflow]:
    """Load `<directory>/workflow.py` in an isolated package namespace and bind sibling assets."""
    resolved_dir = directory.expanduser().resolve()
    workflow_file = resolved_dir / "workflow.py"
    if not workflow_file.is_file():
        raise ValueError(f"Workflow directory {resolved_dir} does not contain workflow.py.")
    return load_workflow_class_from_file(workflow_file, class_name)


def _remove_package_from_sys_modules(pkg_name: str) -> int:
    """Remove `pkg_name` and all `pkg_name.*` entries from `sys.modules`."""
    keys = [key for key in list(sys.modules) if key == pkg_name or key.startswith(f"{pkg_name}.")]
    for key in keys:
        sys.modules.pop(key, None)
    return len(keys)


def load_workflow_class_from_file(
    workflow_file: Path,
    class_name: str = "",
) -> type[BaseWorkflow]:
    """Import `workflow_file` under a fresh synthetic package namespace and return its workflow class."""
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow

    resolved_file = workflow_file.expanduser().resolve()
    if not resolved_file.is_file():
        raise ValueError(f"Workflow file does not exist: {resolved_file}")

    package_dir = resolved_file.parent
    slug = SLUG_CLEAN_RE.sub("_", package_dir.name).strip("_") or "custom"
    seq = next(DYNAMIC_MODULE_SEQ)
    pkg_name = f"{DYNAMIC_WORKFLOW_PACKAGE_PREFIX}{slug}_{seq}"
    mod_name = f"{pkg_name}.{resolved_file.stem}"

    init_py = package_dir / "__init__.py"
    try:
        if init_py.is_file() and resolved_file != init_py:
            pkg_spec = importlib.util.spec_from_file_location(
                pkg_name,
                init_py,
                submodule_search_locations=[str(package_dir)],
            )
            if pkg_spec is None or pkg_spec.loader is None:
                raise ValueError(f"Cannot load package __init__.py from {init_py}.")
            pkg_module = importlib.util.module_from_spec(pkg_spec)
            pkg_module.__path__ = [str(package_dir)]
            pkg_module.__package__ = pkg_name
            sys.modules[pkg_name] = pkg_module
            try:
                pkg_spec.loader.exec_module(pkg_module)
            except Exception as error:
                raise ValueError(f"Cannot import workflow package {init_py}: {error}") from error
        else:
            pkg_spec = ModuleSpec(pkg_name, None, is_package=True)
            pkg_spec.submodule_search_locations = [str(package_dir)]
            pkg_module = types.ModuleType(pkg_name)
            pkg_module.__path__ = [str(package_dir)]
            pkg_module.__package__ = pkg_name
            pkg_module.__spec__ = pkg_spec
            sys.modules[pkg_name] = pkg_module

        existing_mod = sys.modules.get(mod_name)
        if existing_mod is not None:
            module = existing_mod
        else:
            file_spec = importlib.util.spec_from_file_location(mod_name, resolved_file)
            if file_spec is None or file_spec.loader is None:
                raise ValueError(f"Cannot load Python module from {resolved_file}.")
            module = importlib.util.module_from_spec(file_spec)
            module.__package__ = pkg_name
            sys.modules[mod_name] = module
            try:
                file_spec.loader.exec_module(module)
            except Exception as error:
                raise ValueError(f"Cannot import workflow file {resolved_file}: {error}") from error

        if class_name:
            target = getattr(module, class_name, None)
            if target is None:
                raise ValueError(
                    f"Workflow file {resolved_file} does not define class {class_name!r}."
                )
        else:
            candidates = [
                obj
                for _, obj in inspect.getmembers(module, inspect.isclass)
                if issubclass(obj, BaseWorkflow)
                and not inspect.isabstract(obj)
                and obj is not BaseWorkflow
                and obj.__module__ == module.__name__
            ]
            if not candidates:
                raise ValueError(
                    f"Workflow file {resolved_file} does not define a concrete BaseWorkflow subclass."
                )
            leaf_candidates = [
                cls
                for cls in candidates
                if not any(other is not cls and issubclass(other, cls) for other in candidates)
            ]
            if len(leaf_candidates) > 1:
                names = ", ".join(cls.__name__ for cls in leaf_candidates)
                raise ValueError(
                    f"Workflow file {resolved_file} defines multiple workflow classes ({names}); "
                    f"specify `{resolved_file}:ClassName`."
                )
            target = leaf_candidates[0]

        if (
            not inspect.isclass(target)
            or not issubclass(target, BaseWorkflow)
            or inspect.isabstract(target)
        ):
            raise ValueError(
                f"Workflow {resolved_file}:{class_name or getattr(target, '__name__', '')} "
                "must be a concrete BaseWorkflow subclass."
            )
        if not target.workflow_name or not target.workflow_name.strip():
            raise ValueError(f"Workflow {target.__name__} must define a non-empty workflow_name.")

        target_module = getattr(target, "__module__", "")
        if target_module != module.__name__ and not target_module.startswith(f"{pkg_name}."):
            target = type(
                target.__name__,
                (target,),
                {"__module__": module.__name__, "__doc__": target.__doc__},
            )
            setattr(module, target.__name__, target)

        if resolved_file.name == "workflow.py":
            bind_directory_workflow_assets(target, package_dir)
        dynamic_snapshot_dirs = tuple(
            dict.fromkeys(
                candidate_dir
                for candidate_dir in (
                    package_dir,
                    *(Path(p).expanduser().resolve() for p in getattr(target, "prompts_dirs", ())),
                )
                if not candidate_dir.is_relative_to(BUILTIN_WORKFLOWS_ROOT)
            )
        )
        if dynamic_snapshot_dirs:
            from forersi.utils.prompt_renderer import invalidate_prompt_template_snapshots

            invalidate_prompt_template_snapshots(dynamic_snapshot_dirs)
        return target
    except BaseException:
        _remove_package_from_sys_modules(pkg_name)
        raise


COMPANION_ROLE_WORKFLOW_NAMES: dict[str, str] = {
    "Checker": "sidecar-checker",
    "Watchdog": "sidecar-watchdog",
    "Knowledge": "sidecar-knowledge-live",
}


def companion_sidecar_workflow_name(role_name: str) -> str:
    """Resolve the built-in sidecar workflow name owning `companion_role_names` entry `role_name`."""
    cleaned = role_name.strip()
    if cleaned in COMPANION_ROLE_WORKFLOW_NAMES:
        return COMPANION_ROLE_WORKFLOW_NAMES[cleaned]
    return f"sidecar-{cleaned.lower()}"


def bind_directory_workflow_assets(
    workflow_cls: type[BaseWorkflow],
    package_dir: Path,
) -> None:
    """Attach `<package_dir>/prompts` and `<package_dir>/knowledge` onto `workflow_cls`."""
    workflow_cls.workflow_package_dir = package_dir
    prompts_dir = (package_dir / "prompts").resolve()
    if prompts_dir.is_dir():
        inherited_prompts = tuple(
            Path(p).resolve() for p in getattr(workflow_cls, "prompts_dirs", ())
        )
        if prompts_dir not in inherited_prompts:
            workflow_cls.prompts_dirs = (prompts_dir, *inherited_prompts)

    kb_dir = (package_dir / KNOWLEDGE_DIR_NAME).resolve()
    if kb_dir.is_dir():
        inherited_kb = tuple(Path(p).resolve() for p in getattr(workflow_cls, "knowledge_dirs", ()))
        if kb_dir not in inherited_kb:
            workflow_cls.knowledge_dirs = (kb_dir, *inherited_kb)


def resolve_workflow_source_file(candidate: Path, *, original_spec: str) -> Path:
    """Resolve `candidate` as either `<dir>/workflow.py` or a direct `.py` file path."""
    resolved = candidate.resolve()
    if resolved.is_dir():
        workflow_py = resolved / "workflow.py"
        if workflow_py.is_file():
            return workflow_py.resolve()
        raise ValueError(
            f"Workflow directory {original_spec!r} ({resolved}) does not contain workflow.py."
        )
    if resolved.is_file() and resolved.suffix == ".py":
        return resolved
    raise ValueError(
        f"Workflow path {original_spec!r} ({resolved}) does not exist as a workflow directory or .py file."
    )


def available_workflow_names() -> list[str]:
    """Return sorted built-in and entry-point workflow names for CLI error messages."""
    plugins = {item.name for item in entry_points(group=WORKFLOW_ENTRY_POINT_GROUP)}
    return sorted({*discover_builtin_workflows(), *plugins})


@contextmanager
def _temporary_project_import_paths() -> Generator[None]:
    """Temporarily append cwd and the ForeRSI checkout root to `sys.path` for `module:ClassName` specs."""
    added: list[str] = []
    for raw_path in (str(Path.cwd()), str(resolve_project_path(Path(".")))):
        if raw_path not in sys.path:
            sys.path.append(raw_path)
            added.append(raw_path)
    try:
        yield
    finally:
        for raw_path in reversed(added):
            for index in range(len(sys.path) - 1, -1, -1):
                if sys.path[index] == raw_path:
                    sys.path.pop(index)
                    break


def _workflow_transition_target_key(
    spec: str | Path,
    *,
    base_dir: Path,
) -> str:
    resolved_dir = resolve_local_workflow_directory(spec, base_dir=base_dir)
    if resolved_dir is not None:
        return str(resolved_dir)
    cleaned = str(spec).strip()
    if cleaned:
        with suppress(OSError, ValueError):
            return canonicalize_workflow_spec(cleaned)
    return cleaned


def archive_prior_session_workflow(
    session_dir: Path,
    next_workflow_spec: str | Path,
    *,
    action: str,
    switched_at_elapsed_seconds: float | None = None,
) -> dict[str, object] | None:
    """Archive `session_dir`'s previously active local workflow directory before switching or reloading."""
    if not session_dir.is_dir():
        return None
    next_spec_str = str(next_workflow_spec).strip()
    if not next_spec_str:
        return None

    runtime_dir = session_dir / WorkflowConfig.RUNTIME_DIR_NAME
    archive_root = runtime_dir / "workflow_archive"
    archive_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with exclusive_file_lock(archive_root / ".workflow-archive.lock"):
        prev_spec = detect_active_session_workflow_spec(session_dir)
        if not prev_spec:
            return None

        prev_dir = resolve_local_workflow_directory(prev_spec, base_dir=session_dir)
        next_dir = resolve_local_workflow_directory(next_workflow_spec, base_dir=session_dir)
        prev_key = _workflow_transition_target_key(prev_spec, base_dir=session_dir)
        next_key = _workflow_transition_target_key(next_workflow_spec, base_dir=session_dir)
        if prev_key == next_key:
            return None

        history_path = archive_root / "history.jsonl"
        history_entries = read_jsonl_objects(history_path)
        if history_entries:
            last = history_entries[-1]
            last_prev = str(last.get("previous_workflow_spec") or "").strip()
            last_next = str(last.get("next_workflow_dir") or "").strip()
            if (
                last_prev
                and last_next
                and _workflow_transition_target_key(last_prev, base_dir=session_dir) == prev_key
                and _workflow_transition_target_key(last_next, base_dir=session_dir) == next_key
            ):
                return None

        existing_archives = sorted(
            (
                entry
                for entry in archive_root.iterdir()
                if entry.is_dir() and not entry.is_symlink()
            ),
            key=lambda entry: (parse_archive_sequence(entry.name), entry.name),
        )
        max_seq = max(
            (parse_archive_sequence(entry.name) for entry in existing_archives), default=0
        )
        for parsed in history_entries:
            raw_seq = parsed.get("sequence")
            if isinstance(raw_seq, int) and not isinstance(raw_seq, bool):
                max_seq = max(max_seq, raw_seq)
        seq = max_seq + 1
        archived_dir_str: str | None = None
        if prev_dir is not None:
            if existing_archives and workflow_trees_equal(existing_archives[-1], prev_dir):
                archived_dir_str = str(existing_archives[-1])
            else:
                slug = sanitize_archive_slug(prev_dir.name)
                dest_dir = archive_root / f"{seq:03d}-{slug}"
                copy_workflow_tree(prev_dir, dest_dir)
                archived_dir_str = str(dest_dir)
                existing_archives.append(dest_dir)
                prune_workflow_archive_directories(existing_archives)

        switched_at_elapsed: float | None = (
            round(float(switched_at_elapsed_seconds), 3)
            if switched_at_elapsed_seconds is not None and switched_at_elapsed_seconds >= 0
            else None
        )
        if switched_at_elapsed is None:
            parsed_elapsed = read_json_object(runtime_dir / "task" / "elapsed.json")
            if parsed_elapsed is not None:
                raw_elapsed = parsed_elapsed.get("elapsed_seconds")
                if (
                    isinstance(raw_elapsed, int | float)
                    and not isinstance(raw_elapsed, bool)
                    and raw_elapsed >= 0
                ):
                    switched_at_elapsed = round(float(raw_elapsed), 3)

        entry: dict[str, object] = {
            "sequence": seq,
            "timestamp_utc": datetime.now(UTC).isoformat(),
            "action": action,
            "previous_workflow_spec": prev_spec,
            "archived_workflow_dir": archived_dir_str,
            "next_workflow_dir": str(next_dir) if next_dir is not None else next_spec_str,
            "switched_at_elapsed_seconds": switched_at_elapsed,
        }
        line = json.dumps(entry, ensure_ascii=False)
        prior = ""
        if history_path.is_file():
            with suppress(OSError, UnicodeError):
                prior = history_path.read_text(encoding="utf-8")
        merged = f"{prior.rstrip()}\n{line}\n" if prior.strip() else f"{line}\n"
        write_private_text(history_path, merged, newline="\n")
        return entry


def append_workflow_transition_history(
    session_dir: Path,
    *,
    action: str,
    previous_workflow_spec: str,
    next_workflow_spec: str,
    switched_at_elapsed_seconds: float | None = None,
) -> None:
    """Append a lightweight transition boundary (such as `"rollback"`) to `workflow_archive/history.jsonl`."""
    if not session_dir.is_dir() or not previous_workflow_spec.strip():
        return
    archive_root = session_dir / WorkflowConfig.RUNTIME_DIR_NAME / "workflow_archive"
    archive_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with exclusive_file_lock(archive_root / ".workflow-archive.lock"):
        history_path = archive_root / "history.jsonl"
        prior = ""
        if history_path.is_file():
            with suppress(OSError, UnicodeError):
                prior = history_path.read_text(encoding="utf-8")
        entry: dict[str, object] = {
            "sequence": None,
            "timestamp_utc": datetime.now(UTC).isoformat(),
            "action": action,
            "previous_workflow_spec": previous_workflow_spec.strip(),
            "archived_workflow_dir": None,
            "next_workflow_dir": next_workflow_spec.strip(),
            "switched_at_elapsed_seconds": (
                round(float(switched_at_elapsed_seconds), 3)
                if switched_at_elapsed_seconds is not None and switched_at_elapsed_seconds >= 0
                else None
            ),
        }
        line = json.dumps(entry, ensure_ascii=False)
        merged = f"{prior.rstrip()}\n{line}\n" if prior.strip() else f"{line}\n"
        write_private_text(history_path, merged, newline="\n")


def read_active_workflow_state(
    session_dir: Path,
) -> tuple[str | None, str | None, str | None]:
    """Read `<session>/runtime/active_workflow.json` as `(status, effective_dir, error)`."""
    from forersi.sessions.location import resolve_session_path

    parsed_active = read_json_object(
        session_dir / WorkflowConfig.RUNTIME_DIR_NAME / "active_workflow.json"
    )
    if parsed_active is None:
        return None, None, None
    status = str(parsed_active.get("status") or "").strip() or None
    raw_dir = (
        parsed_active.get("workflow_dir")
        if status == "active"
        else parsed_active.get("fallback_dir")
    )
    effective_dir: str | None = None
    if isinstance(raw_dir, str) and raw_dir.strip():
        resolved = resolve_session_path(session_dir, raw_dir.strip())
        effective_dir = str(resolved) if resolved is not None else raw_dir.strip()
    raw_err = parsed_active.get("error")
    error = raw_err.strip() if isinstance(raw_err, str) and raw_err.strip() else None
    return status, effective_dir, error


def detect_active_session_workflow_spec(session_dir: Path) -> str | None:
    """Return the currently active overlay directory or workflow spec recorded in `session_dir`."""
    _, effective_dir, _ = read_active_workflow_state(session_dir)
    if effective_dir is not None:
        return effective_dir
    runtime_dir = session_dir / WorkflowConfig.RUNTIME_DIR_NAME
    parsed_record = read_json_object(runtime_dir / WorkflowConfig.SESSION_RECORD_NAME)
    if parsed_record is not None:
        for key in ("workflow_spec", "workflow_name"):
            val = parsed_record.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    return None


def resolve_local_workflow_directory(
    spec: str | Path,
    *,
    base_dir: Path | None = None,
) -> Path | None:
    """Resolve `spec` (`<dir>`, `<dir>/workflow.py`, or `<dir>/workflow.py:Class`) to `<dir>` when local."""
    if isinstance(spec, Path):
        expanded = spec.expanduser()
        if expanded.is_dir():
            return expanded.resolve()
        if expanded.is_file() and expanded.name == "workflow.py":
            return expanded.resolve().parent
        return None
    cleaned = spec.strip()
    if not cleaned or cleaned in discover_builtin_workflows():
        return None
    raw_path, _ = split_workflow_spec_class_suffix(cleaned)
    candidate = Path(raw_path).expanduser()
    if not candidate.is_absolute() and base_dir is not None and (base_dir / candidate).exists():
        candidate = base_dir / candidate
    if candidate.is_dir() and (candidate / "workflow.py").is_file():
        return candidate.resolve()
    if candidate.is_file() and candidate.name == "workflow.py":
        return candidate.resolve().parent
    return None


def workflow_trees_equal(left_dir: Path, right_dir: Path) -> bool:
    """Return `True` when `left_dir` and `right_dir` contain identical non-skipped workflow files."""
    if not left_dir.is_dir() or not right_dir.is_dir():
        return False
    return collect_workflow_files(left_dir) == collect_workflow_files(right_dir)


def collect_workflow_files(root_dir: Path) -> dict[str, bytes]:
    """Read all regular non-skipped workflow files under `root_dir` keyed by relative POSIX path."""
    resolved_root = root_dir.resolve()
    collected: dict[str, bytes] = {}
    if not resolved_root.is_dir():
        return collected
    for dirpath, dirnames, filenames in os.walk(resolved_root, followlinks=False):
        current = Path(dirpath)
        dirnames[:] = sorted(
            name
            for name in dirnames
            if name not in SKIPPED_WORKFLOW_COPY_NAMES
            and not name.endswith((".pyc", ".pyo"))
            and not (current / name).is_symlink()
        )
        for filename in sorted(filenames):
            if filename in SKIPPED_WORKFLOW_COPY_NAMES or filename.endswith((".pyc", ".pyo")):
                continue
            candidate = current / filename
            if candidate.is_symlink() or not candidate.is_file():
                continue
            rel_posix = candidate.relative_to(resolved_root).as_posix()
            with suppress(OSError):
                collected[rel_posix] = candidate.read_bytes()
    return collected


def copy_workflow_tree(source_dir: Path, destination_dir: Path) -> None:
    """Copy a clean workflow directory tree into `destination_dir`, skipping caches and VCS metadata."""
    destination_dir.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    for entry in sorted(source_dir.iterdir()):
        if entry.name in SKIPPED_WORKFLOW_COPY_NAMES or entry.name.endswith((".pyc", ".pyo")):
            continue
        if entry.is_symlink():
            continue
        target = destination_dir / entry.name
        if entry.is_dir():
            shutil.copytree(
                entry,
                target,
                symlinks=False,
                dirs_exist_ok=True,
                ignore=shutil.ignore_patterns(
                    *SKIPPED_WORKFLOW_COPY_NAMES,
                    "*.pyc",
                    "*.pyo",
                ),
            )
        elif entry.is_file():
            shutil.copy2(entry, target)


def parse_archive_sequence(directory_name: str) -> int:
    """Extract the leading monotonic integer prefix from an archive directory name, or `0`."""
    matched = ARCHIVE_SEQ_PREFIX_RE.match(directory_name)
    return int(matched.group(1)) if matched else 0


def prune_workflow_archive_directories(ordered_archives: list[Path]) -> None:
    """Retain the initial `#0` baseline archive plus the latest `MAX_RETAINED_WORKFLOW_ARCHIVES` snapshots."""
    max_total = MAX_RETAINED_WORKFLOW_ARCHIVES + 1
    if len(ordered_archives) <= max_total:
        return
    keep: set[Path] = {ordered_archives[0], *ordered_archives[-MAX_RETAINED_WORKFLOW_ARCHIVES:]}
    for archive_dir in ordered_archives:
        if archive_dir not in keep:
            shutil.rmtree(archive_dir, ignore_errors=True)


def sanitize_archive_slug(raw_name: str) -> str:
    """Convert `raw_name` into a compact filesystem-safe archive directory slug."""
    chars = [ch if ch.isalnum() or ch in ("-", "_") else "-" for ch in raw_name.strip()]
    collapsed = "".join(chars).strip("-")
    return collapsed[:40] or "workflow"
