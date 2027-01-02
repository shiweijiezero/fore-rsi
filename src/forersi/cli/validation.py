# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Pure semantic CLI validation and single-pass launch target resolution."""

from __future__ import annotations

import math
import sys
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, NoReturn

from forersi.config import Config
from forersi.utils.paths import safe_expanduser

if TYPE_CHECKING:
    from forersi.sessions.portability import ResolvedSessionTarget

RESUME_OVERRIDE_OPTIONS: frozenset[str] = frozenset(
    {
        "--workflow",
        "--skill",
        "--knowledge",
        "--account-profile",
        "--account-pool",
        "--account-concurrency-cap",
        "--cache-dir",
        "--model",
        "--effort",
        "--max-attempts",
        "--elastic-slots",
        "--no-elastic-slots",
        "--drain-on-budget",
        "--no-drain-on-budget",
        "--timeout",
        "--budget",
        "--pause-after-cost",
    }
)

_SSH_REJECTED_OPTIONS: frozenset[str] = RESUME_OVERRIDE_OPTIONS | frozenset(
    {
        "--task",
        "--harness",
        "--reference",
        "--attach-inner",
    }
)


__all__ = [
    "RESUME_OVERRIDE_OPTIONS",
    "CliUsageError",
    "ResolvedCliContext",
    "resolve_cli_context",
    "usage_error",
    "validate_config",
]


class CliUsageError(ValueError):
    """CLI syntax or cross-option usage error that must exit with status 2."""


@dataclass(frozen=True, slots=True)
class ResolvedCliContext:
    """Single-pass filesystem and workflow resolution derived from a validated `Config`."""

    config: Config
    bindings: Mapping[str, Path] = field(default_factory=dict)
    target: ResolvedSessionTarget | None = None
    references: tuple[ResolvedSessionTarget, ...] = ()
    workflow_validated: bool = False
    account_specs_validated_harness: str | None = None


def usage_error(message: str) -> NoReturn:
    """Print a CLI usage error to stderr and exit with status 2."""
    print(f"forersi: {message}", file=sys.stderr)
    raise SystemExit(2)


def _is_valid_terminal_session_name(name: str) -> bool:
    """Pure mirror of `forersi-terminal`'s `1..64` ASCII `[A-Za-z0-9._-]` session name rule."""
    if not name or len(name.encode("utf-8")) > 64 or name in {".", "..", "help", "-h", "--help"}:
        return False
    return all(ch.isascii() and (ch.isalnum() or ch in "._-") for ch in name)


def _ends_with_dot_segment(raw_target: str) -> bool:
    """Return True when `raw_target`'s final path component is `.` or `..` (requires `.resolve()`)."""
    normalized = raw_target.replace("\\", "/").rstrip("/")
    if not normalized:
        return False
    return normalized.rsplit("/", 1)[-1] in {".", ".."}


def _pure_leaf_name(raw_target: str) -> str:
    """Extract the final path component purely without filesystem calls."""
    normalized = raw_target.replace("\\", "/").rstrip("/")
    if not normalized or normalized in {".", ".."}:
        return ""
    leaf = normalized.rsplit("/", 1)[-1]
    return "" if leaf in {"", ".", ".."} else leaf


def _is_explicit_path_token(cleaned: str) -> bool:
    """Return True when `cleaned` uses path separators, `.`/`..`, `~`, or a drive prefix."""
    return (
        "/" in cleaned
        or "\\" in cleaned
        or cleaned in {".", ".."}
        or cleaned.startswith("~")
        or (len(cleaned) >= 2 and cleaned[0].isalpha() and cleaned[1] == ":")
    )


def validate_config(config: Config) -> None:
    """Validate pure semantic and cross-option invariants on a parsed `Config`.

    Strictly pure and side-effect-free: performs zero mutations on `config`, zero filesystem or
    SQLite I/O, and zero workflow class imports. Raises `CliUsageError` on any violation.
    """
    explicit = config.explicit_fields

    # Stage 1: numeric bounds and required target checks.
    if config.timeout is not None and (not math.isfinite(config.timeout) or config.timeout <= 0):
        raise CliUsageError("--timeout must be a positive number of seconds.")
    if config.budget is not None and (not math.isfinite(config.budget) or config.budget <= 0):
        raise CliUsageError("--budget must be a positive USD amount.")
    if config.pause_after_cost is not None and (
        not math.isfinite(config.pause_after_cost) or config.pause_after_cost <= 0
    ):
        raise CliUsageError("--pause-after-cost must be a positive USD amount.")
    if type(config.workflow.max_attempts) is not int or config.workflow.max_attempts < 1:
        raise CliUsageError("--max-attempts must be at least 1.")
    if (
        type(config.workflow.account_concurrency_cap) is not int
        or config.workflow.account_concurrency_cap < 1
    ):
        raise CliUsageError("--account-concurrency-cap must be at least 1.")

    if config.session_action in {"stop", "delete"} and config.session is None:
        target_hint = "NAME" if config.ssh is not None else "NAME | DIR"
        raise CliUsageError(f"{config.session_action} requires --session {target_hint}.")

    # Stage 2: `--ssh` and `--session` pure syntax checks.
    if config.ssh is not None:
        cleaned_ssh = config.ssh.strip()
        if not cleaned_ssh or cleaned_ssh.startswith("-"):
            raise CliUsageError("--ssh requires a valid host target.")
        if disallowed_ssh := sorted(explicit & _SSH_REJECTED_OPTIONS):
            raise CliUsageError(f"--ssh does not accept {', '.join(disallowed_ssh)}.")
        if config.detach and config.session_action != "resume":
            raise CliUsageError("--ssh only accepts --detach with 'resume'.")
        if config.session is not None:
            trimmed_remote_session = config.session.strip().rstrip("/\\")
            if (
                trimmed_remote_session in {"", ".", ".."}
                or Path(trimmed_remote_session).name != trimmed_remote_session
                or not _is_valid_terminal_session_name(trimmed_remote_session)
            ):
                raise CliUsageError(
                    "--session with --ssh must be a valid single remote session name "
                    "(1-64 ASCII letters, numbers, '.', '_', or '-')."
                )

    if config.ssh is None and config.session is not None:
        cleaned_session = config.session.strip()
        if not cleaned_session:
            raise CliUsageError("--session cannot be empty.")
        is_explicit_session_path = _is_explicit_path_token(cleaned_session)
        if not is_explicit_session_path:
            if not _is_valid_terminal_session_name(cleaned_session):
                raise CliUsageError(
                    f"Session name {cleaned_session!r} may only contain ASCII letters, "
                    "numbers, '.', '_', and '-' (1-64 characters, excluding 'help')."
                )
        elif not _ends_with_dot_segment(cleaned_session):
            leaf_session_name = _pure_leaf_name(cleaned_session)
            if not leaf_session_name:
                raise CliUsageError(f"Invalid --session path: {config.session!r}.")
            if config.session_action in (None, "run", "resume") and not (
                _is_valid_terminal_session_name(leaf_session_name)
            ):
                raise CliUsageError(
                    f"Directory name {leaf_session_name!r} is not a valid ForeRSI session name "
                    "(use 1-64 ASCII letters, numbers, '.', '_', or '-', excluding 'help'; "
                    f"rename {safe_expanduser(cleaned_session)} first)."
                )

    # Stage 3: pure target/model/harness/account syntax checks.
    effective_session = (
        config.session.strip() if config.session is not None else Config.DEFAULT_SESSION_NAME
    )
    for reference_name in config.workflow.references:
        cleaned_reference = reference_name.strip()
        if not cleaned_reference:
            raise CliUsageError(f"Invalid --reference session target {reference_name!r}.")
        if (
            config.session_action != "check"
            and cleaned_reference == effective_session
            and not _is_explicit_path_token(cleaned_reference)
        ):
            raise CliUsageError(
                f"--reference cannot point to the current session {reference_name!r}."
            )

    if "--attach-inner" in explicit or config.workflow.attach_inner is not None:
        cleaned_attach_inner = (config.workflow.attach_inner or "").strip()
        if not cleaned_attach_inner:
            raise CliUsageError("--attach-inner cannot be empty.")
        if cleaned_attach_inner == effective_session and not _is_explicit_path_token(
            cleaned_attach_inner
        ):
            raise CliUsageError(
                f"--attach-inner cannot point to the current session {cleaned_attach_inner!r}."
            )
        if any(
            ref.strip() == cleaned_attach_inner and not _is_explicit_path_token(ref.strip())
            for ref in config.workflow.references
        ):
            raise CliUsageError(
                f"--attach-inner target {cleaned_attach_inner!r} cannot "
                "also be passed as a read-only --reference."
            )

    if ("--model" in explicit or config.workflow.entry_model is not None) and not (
        config.workflow.entry_model or ""
    ).strip():
        raise CliUsageError("--model cannot be empty.")

    if config.workflow.harness is not None:
        from forersi.agent_runtimes import canonical_harness_name

        try:
            resolved_harness = canonical_harness_name(config.workflow.harness)
        except ValueError as error:
            raise CliUsageError(str(error)) from error
        if config.workflow.entry_effort is not None:
            from forersi.agent_runtimes.authentication import HARNESS_SUPPORTED_EFFORTS

            supported = HARNESS_SUPPORTED_EFFORTS[resolved_harness]
            if config.workflow.entry_effort not in supported:
                supported_list = ", ".join(sorted(supported))
                raise CliUsageError(
                    f"Harness {resolved_harness!r} does not support --effort "
                    f"{config.workflow.entry_effort!r} (supported: {supported_list})."
                )

    if "--account-profile" in explicit and not config.workflow.account_profiles:
        raise CliUsageError("--account-profile requires at least one value.")

    if config.workflow.account_pools:
        from forersi.agent_runtimes.account_profiles import parse_cli_account_pool_specs

        try:
            parse_cli_account_pool_specs(
                config.workflow.account_pools,
                default_harness=config.workflow.harness_or_default,
            )
        except ValueError as error:
            raise CliUsageError(str(error)) from error

    if config.workflow.account_profiles:
        from forersi.agent_runtimes.account_profiles import parse_cli_account_profile_specs

        try:
            parse_cli_account_profile_specs(
                config.workflow.account_profiles,
                default_harness=config.workflow.harness_or_default,
            )
        except ValueError as error:
            raise CliUsageError(str(error)) from error


def resolve_cli_context(config: Config) -> ResolvedCliContext:
    """Resolve CLI session, reference, workflow, task, skill, knowledge, and account targets once.

    Centralizes all read-only startup filesystem/SQLite/workflow lookups into a single pass so
    CLI parsing, validation, `main.py`, and `sessions/host.py` never re-read bindings or re-load
    workflows across layers. Raises `CliUsageError` on invalid user-supplied targets.
    """
    if config.ssh is not None or config.session_action == "list":
        return ResolvedCliContext(config=config)

    explicit = config.explicit_fields
    explicit_output_dir = "--output-dir" in explicit
    from forersi.utils.paths import resolve_project_path

    resolved_output_dir = resolve_project_path(config.output_dir)

    # Validate relative `.` / `..` trailing session path leaf names via filesystem `.resolve()`.
    if config.session is not None and _ends_with_dot_segment(config.session):
        try:
            leaf_session_name = safe_expanduser(config.session).resolve().name
        except (OSError, ValueError) as error:
            raise CliUsageError(f"Invalid --session path {config.session!r}: {error}") from error
        if not leaf_session_name:
            raise CliUsageError(f"Invalid --session path: {config.session!r}.")
        if config.session_action in (None, "run", "resume") and not (
            _is_valid_terminal_session_name(leaf_session_name)
        ):
            raise CliUsageError(
                f"Directory name {leaf_session_name!r} is not a valid ForeRSI session name "
                "(use 1-64 ASCII letters, numbers, '.', '_', or '-', excluding 'help'; "
                f"rename {safe_expanduser(config.session)} first)."
            )

    # Stage 1: read `sessions.sqlite3` once and inspect session/reference targets once.
    needs_session_lookup = (
        config.session_action in (None, "run", "resume", "stop", "delete")
        or bool(config.workflow.references)
        or config.workflow.attach_inner is not None
    )
    bindings: Mapping[str, Path] = {}
    inspected_target: ResolvedSessionTarget | None = None
    inspected_references: list[ResolvedSessionTarget] = []

    if needs_session_lookup:
        from forersi.sessions.manager import read_session_bindings
        from forersi.sessions.portability import inspect_cli_session_target

        bindings = read_session_bindings()
        if config.session_action in ("stop", "delete"):
            try:
                inspected_target = inspect_cli_session_target(
                    config.session,
                    resolved_output_dir,
                    bindings=bindings,
                    explicit_output_dir=explicit_output_dir,
                    bind_storage=False,
                )
            except (OSError, ValueError) as error:
                raise CliUsageError(str(error)) from error
        elif config.session_action != "check":
            try:
                inspected_target = inspect_cli_session_target(
                    config.session,
                    resolved_output_dir,
                    bindings=bindings,
                    explicit_output_dir=explicit_output_dir,
                    allow_new_directory=config.session_action in (None, "run"),
                )
            except (OSError, ValueError) as error:
                raise CliUsageError(str(error)) from error

        for reference_name in config.workflow.references:
            cleaned_reference = reference_name.strip()
            try:
                ref_leaf_name = safe_expanduser(cleaned_reference).resolve().name
            except (OSError, ValueError) as error:
                raise CliUsageError(
                    f"Invalid --reference session target {reference_name!r}: {error}"
                ) from error
            if not ref_leaf_name:
                raise CliUsageError(f"Invalid --reference session target {reference_name!r}.")
            try:
                inspected_ref = inspect_cli_session_target(
                    cleaned_reference,
                    resolved_output_dir,
                    bindings=bindings,
                    explicit_output_dir=explicit_output_dir,
                    allow_new_directory=False,
                    bind_storage=False,
                    allow_bound_fallback=True,
                )
            except (OSError, ValueError) as error:
                raise CliUsageError(str(error)) from error
            if (
                inspected_target is not None
                and inspected_ref.session_directory == inspected_target.session_directory
            ):
                raise CliUsageError(
                    f"--reference cannot point to the current session {reference_name!r}."
                )
            inspected_references.append(inspected_ref)

    # Stage 2: resolve `--task`, `--workflow`, and `--attach-inner` once.
    if config.workflow.task is not None:
        from forersi.workflow_runtimes.exploration_pool.starter_tasks import (
            available_builtin_task_names,
            resolve_task_path,
        )

        resolved_task = resolve_task_path(config.workflow.task)
        if resolved_task is None:
            builtin_names = available_builtin_task_names()
            builtin_hint = (
                f" (built-in starter tasks: {', '.join(builtin_names)})" if builtin_names else ""
            )
            raise CliUsageError(f"Task file not found: {config.workflow.task}{builtin_hint}")
        config.workflow.task = resolved_task

    workflow_validated = False
    outer_cls: type[object] | None = None
    has_attach_inner = "--attach-inner" in explicit or config.workflow.attach_inner is not None
    if "--workflow" in explicit:
        from forersi.workflow_runtimes.loader import (
            canonicalize_workflow_spec,
            validate_workflow_spec,
        )

        try:
            config.workflow.workflow_name = canonicalize_workflow_spec(
                config.workflow.workflow_name
            )
            if config.session_action != "check" and not has_attach_inner:
                validate_workflow_spec(config.workflow.workflow_name)
                workflow_validated = True
        except ValueError as error:
            raise CliUsageError(str(error)) from error

    if has_attach_inner:
        cleaned_attach_inner = (config.workflow.attach_inner or "").strip()
        from forersi.sessions.portability import inspect_cli_session_target
        from forersi.workflow_runtimes.loader import load_workflow_class
        from forersi.workflow_runtimes.monitoring.budget_pacing import (
            ensure_inner_session_attachable,
        )
        from forersi.workflow_runtimes.workflow_runner import WorkflowRunner
        from forersi.workflows.rsi.default.tools import (
            is_disallowed_inner_workflow_class,
            is_disallowed_inner_workflow_name,
        )
        from forersi.workflows.rsi.default.workflow import RsiDefaultWorkflow

        try:
            outer_cls = load_workflow_class(config.workflow.workflow_name)
        except ValueError as error:
            raise CliUsageError(str(error)) from error
        workflow_validated = True
        if not issubclass(outer_cls, RsiDefaultWorkflow):
            raise CliUsageError(
                f"--attach-inner requires 'rsi-default' (or a subclass), "
                f"not {config.workflow.workflow_name!r}."
            )
        assert inspected_target is not None
        try:
            inspected_inner = inspect_cli_session_target(
                cleaned_attach_inner,
                resolved_output_dir,
                bindings=bindings,
                explicit_output_dir=explicit_output_dir,
                allow_new_directory=False,
                bind_storage=False,
                allow_bound_fallback=True,
            )
            inner_dir = inspected_inner.session_directory.resolve()
            target_dir = inspected_target.session_directory.resolve()
        except (OSError, ValueError) as error:
            raise CliUsageError(str(error).replace("--session", "--attach-inner")) from error
        if inner_dir == target_dir:
            raise CliUsageError(
                f"--attach-inner cannot point to the current session {cleaned_attach_inner!r}."
            )
        if not inspected_inner.saved_record_exists:
            raise CliUsageError(
                f"--attach-inner target {cleaned_attach_inner!r} has no "
                "saved session record (runtime/workflow.json)."
            )
        if any(ref.session_directory.resolve() == inner_dir for ref in inspected_references):
            raise CliUsageError(
                f"--attach-inner target {cleaned_attach_inner!r} cannot "
                "also be passed as a read-only --reference."
            )
        inner_rec = WorkflowRunner.read_workflow_session(inner_dir)
        inner_wf_name = (
            WorkflowRunner.infer_saved_workflow_name(inner_dir, inner_rec) if inner_rec else ""
        )
        inner_spec = str((inner_rec or {}).get("workflow_spec") or "").strip()
        disallowed_inner = (
            is_disallowed_inner_workflow_name(inner_wf_name)
            or is_disallowed_inner_workflow_name(inner_spec)
            or inner_wf_name == outer_cls.workflow_name
            or inner_spec == outer_cls.workflow_name
        )
        disallowed_cls_name = ""
        if inner_rec is not None and not disallowed_inner:
            with suppress(Exception):
                saved_cls = WorkflowRunner.resolve_saved_workflow_class(inner_dir, inner_rec)
                if is_disallowed_inner_workflow_class(saved_cls):
                    disallowed_inner = True
                    disallowed_cls_name = str(getattr(saved_cls, "workflow_name", "") or "").strip()
        if disallowed_inner:
            bad_wf = disallowed_cls_name or inner_wf_name or inner_spec or "rsi-default"
            raise CliUsageError(
                f"--attach-inner target {inner_dir.name!r} uses workflow "
                f"{bad_wf!r}; attach a Task-layer session instead."
            )
        try:
            ensure_inner_session_attachable(inner_dir, target_dir)
        except ValueError as error:
            raise CliUsageError(str(error)) from error
        config.workflow.attach_inner = str(inner_dir)
        if config.workflow.task is None and config.detach:
            inherited_task = inner_dir / "runtime" / "task" / "source_task.md"
            if inherited_task.is_file():
                config.workflow.task = inherited_task.resolve()

    # Stage 3: resolve `--skill`, `--knowledge`, and disk-backed account specs once.
    if config.workflow.skills:
        from forersi.workflow_runtimes.knowledge.skills import resolve_skill_specs

        try:
            resolved_skills = resolve_skill_specs(
                config.workflow.skills,
                working_directory=Path.cwd(),
            )
            config.workflow.skills = tuple(str(skill.source_directory) for skill in resolved_skills)
        except (OSError, ValueError) as error:
            raise CliUsageError(str(error)) from error

    if config.workflow.knowledge:
        from forersi.workflow_runtimes.knowledge.resolver import resolve_knowledge_specs

        try:
            resolved_kbs = resolve_knowledge_specs(
                config.workflow.knowledge,
                working_directory=Path.cwd(),
            )
            config.workflow.knowledge = tuple(
                f"{kb.source_directory}/{kb.subtopic}" if kb.subtopic else str(kb.source_directory)
                for kb in resolved_kbs
            )
        except (OSError, ValueError) as error:
            raise CliUsageError(str(error)) from error

    validated_harness: str | None = None
    if config.workflow.account_pools:
        from forersi.agent_runtimes.account_profiles import validate_cli_account_pool_specs

        try:
            if config.workflow.harness is not None:
                validate_cli_account_pool_specs(
                    config.workflow.account_pools,
                    default_harness=config.workflow.harness_or_default,
                )
                validated_harness = config.workflow.harness_or_default
            elif prefixed_pool_specs := _extract_prefixed_spec_groups(
                config.workflow.account_pools
            ):
                validate_cli_account_pool_specs(
                    prefixed_pool_specs,
                    default_harness=config.workflow.harness_or_default,
                )
        except ValueError as error:
            raise CliUsageError(str(error)) from error

    if config.workflow.account_profiles:
        from forersi.agent_runtimes.account_profiles import validate_cli_account_profile_specs

        try:
            if config.workflow.harness is not None:
                validate_cli_account_profile_specs(
                    config.workflow.account_profiles,
                    default_harness=config.workflow.harness_or_default,
                )
                validated_harness = config.workflow.harness_or_default
            elif prefixed_specs := _extract_prefixed_spec_groups(config.workflow.account_profiles):
                validate_cli_account_profile_specs(
                    prefixed_specs,
                    default_harness=config.workflow.harness_or_default,
                )
        except ValueError as error:
            raise CliUsageError(str(error)) from error

    return ResolvedCliContext(
        config=config,
        bindings=bindings,
        target=inspected_target,
        references=tuple(inspected_references),
        workflow_validated=workflow_validated,
        account_specs_validated_harness=validated_harness,
    )


def _extract_prefixed_spec_groups(specs: Sequence[str]) -> tuple[str, ...]:
    """Extract only harness-prefixed spec groups (carrying harness across commas within each group)."""
    prefixed: list[str] = []
    for raw in specs:
        for group in raw.split(";"):
            cleaned = group.strip()
            if not cleaned:
                continue
            first_token = cleaned.split(",", 1)[0].strip()
            if ":" in first_token:
                prefixed.append(cleaned)
            else:
                for token in cleaned.split(","):
                    stripped = token.strip()
                    if ":" in stripped:
                        prefixed.append(stripped)
    return tuple(prefixed)
