# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Top-level command dispatch for the `forersi` CLI."""

from __future__ import annotations

import asyncio
import subprocess
import sys
from collections.abc import Sequence
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING, NoReturn

from forersi.cli.parser import parse_cli_request
from forersi.cli.validation import CliUsageError, usage_error
from forersi.config import Config
from forersi.utils.paths import resolve_project_path

if TYPE_CHECKING:
    from forersi.sessions.portability import ResolvedSessionTarget

__all__ = [
    "main",
]


def _exit_for_subprocess_error(error: subprocess.CalledProcessError) -> NoReturn:
    """Print captured subprocess output cleanly to stderr and exit with its non-zero status."""
    detail = ""
    for stream in (error.stderr, error.stdout):
        if isinstance(stream, bytes):
            text = stream.decode("utf-8", errors="replace").strip()
        elif isinstance(stream, str):
            text = stream.strip()
        else:
            text = ""
        if text:
            detail = text
            break
    if detail:
        print(detail, file=sys.stderr)
    else:
        print(f"forersi: {error}", file=sys.stderr)
    code = error.returncode
    if code == 0:
        code = 1
    elif code < 0:
        code = 128 - code
    raise SystemExit(code) from None


async def main(args: Sequence[str] | None = None) -> None:
    """Parse CLI arguments and dispatch session management or interactive workspace startup.

    Called by `forersi.__main__.cli`.

    Execution flow:
        parse_cli_request --> config.ssh is set                --> stream remote deltas & render locally --> END
                          +-> session_action == "check"        --> dispatch_workflow_check --> END
                          +-> non-interactive session_action   --> dispatch_local_session_action --> END
                          +-> session route (`--detach` skips TTY & nested-pane checks)
                                  +-- session_action == "resume"      --> resume_existing_workflow(activate=True)
                                  +-- saved workflow record exists    --> resume_existing_workflow(activate=False)
                                  +-- new session name                --> run_new_workflow (detached host)
                              +-- config.detach                       --> print session directory --> END
                              +-> attach terminal client
                                  +-- user detaches (Ctrl+B, q)       --> keep RUNNING host alive; stop idle terminal if stopped --> END
                                  +-- user interrupts (Ctrl+C)        --> stop_session --> END
    """
    arguments = args if args is not None else sys.argv[1:]
    if arguments and arguments[0] == "_remote-bridge":
        from forersi.sessions._remote_bridge import cli_main

        cli_main(arguments[1:])
        return
    resolved = parse_cli_request(arguments)
    config = resolved.config

    # Defer heavy runtime/TUI/SQLite imports until after `parse_cli_request` so `--help` and `--version` exit immediately.
    if config.ssh is not None:
        from forersi.sessions.remote_ssh import dispatch_remote_ssh_command

        try:
            await dispatch_remote_ssh_command(config, arguments)
        except subprocess.CalledProcessError as error:
            _exit_for_subprocess_error(error)
        except (OSError, ValueError, RuntimeError) as error:
            raise SystemExit(f"forersi: {error}") from None
        return

    config.output_dir = resolve_project_path(config.output_dir)
    config.cache_dir = resolve_project_path(config.cache_dir)
    explicit_output_dir = "--output-dir" in config.explicit_fields
    explicit_cache_dir = config.cache_dir if "--cache-dir" in config.explicit_fields else None

    if config.session_action == "check":
        await dispatch_workflow_check(
            config,
            resolved_references=resolved.references,
            explicit_output_dir=explicit_output_dir,
        )
        return

    if config.session_action in ("list", "stop", "delete"):
        await dispatch_local_session_action(
            config,
            inspected_target=resolved.target,
            explicit_output_dir=explicit_output_dir,
        )
        return

    # Import session host and TUI modules only on the interactive/detached workflow launch route.
    from forersi.sessions.host import (
        resume_existing_workflow,
        run_new_workflow,
        strip_pause_after_cost_args,
        validate_saved_session_budget_limits,
    )
    from forersi.ui.tui.work_progress.runtime import (
        consume_staged_runtime_pythonpath,
    )

    consume_staged_runtime_pythonpath()
    from forersi.sessions.manager import (
        SessionLockedError,
        resolve_session_storage,
        session_startup,
        stop_session,
    )
    from forersi.sessions.portability import (
        inspect_cli_session_target,
        materialize_cli_session_target,
        rebase_relocated_session_directory,
    )
    from forersi.ui.tui.host_terminal import (
        can_handoff_to_gpu_terminal,
        maybe_handoff_to_gpu_terminal,
    )
    from forersi.ui.tui.tui_runner import (
        TuiRunner,
        nested_forersi_blocked,
    )
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    if not config.detach:
        if not (sys.stdin.isatty() and sys.stdout.isatty()):
            usage_error("Starting or opening a ForeRSI session requires an interactive terminal.")
        if nested_forersi_blocked():
            raise SystemExit("forersi: Nested ForeRSI sessions are disabled by default.")

    project_output_dir = config.output_dir
    inspected_target = resolved.target
    if inspected_target is None:
        try:
            inspected_target = await asyncio.to_thread(
                inspect_cli_session_target,
                config.session,
                project_output_dir,
                explicit_output_dir=explicit_output_dir,
                allow_new_directory=config.session_action in (None, "run"),
            )
        except (OSError, ValueError, RuntimeError) as error:
            usage_error(str(error))

    if not inspected_target.saved_record_exists and config.workflow.harness is None:
        from forersi.agent_runtimes.authentication import detect_default_harness

        if (detected_harness := await asyncio.to_thread(detect_default_harness)) is not None:
            config.workflow.harness = detected_harness

    validate_session_launch_state(
        config,
        name=inspected_target.session_name,
        record=WorkflowRunner.session_record_path(
            inspected_target.output_dir,
            inspected_target.session_name,
        ),
        saved=inspected_target.saved_record_exists,
        reference_output_dir=project_output_dir,
        explicit_output_dir=explicit_output_dir,
        account_specs_validated_harness=resolved.account_specs_validated_harness,
    )

    try:
        if not config.detach and can_handoff_to_gpu_terminal():
            handoff_args = tuple(strip_pause_after_cost_args(arguments))
            needs_prearm = config.pause_after_cost is not None and (
                not inspected_target.saved_record_exists or config.session_action == "resume"
            )
            if needs_prearm:
                assert config.pause_after_cost is not None
                from forersi.utils.paths import write_private_bytes
                from forersi.workflow_runtimes.monitoring.budget_pacing import (
                    arm_operator_pause_after_cost,
                    collect_richer_session_usage,
                    operator_pause_state_path,
                )

                with session_startup(inspected_target.session_name):
                    target_session_dir = WorkflowRunner.session_directory(
                        inspected_target.output_dir,
                        inspected_target.session_name,
                    )
                    target_record = WorkflowRunner.session_record_path(
                        inspected_target.output_dir,
                        inspected_target.session_name,
                    )
                    if not inspected_target.saved_record_exists and target_record.exists():
                        raise ValueError(
                            f"Session {inspected_target.session_name!r} already exists; "
                            "use 'forersi resume' or choose a new session name."
                        )
                    if inspected_target.saved_record_exists:
                        if not target_record.is_file():
                            raise ValueError(
                                f"Session {inspected_target.session_name!r} does not exist."
                            )
                        # Invariant: rebase relocated session paths before budget checks or pause writes.
                        await asyncio.to_thread(
                            rebase_relocated_session_directory,
                            target_session_dir,
                            output_dir=inspected_target.output_dir,
                            cache_dir=explicit_cache_dir,
                        )
                        await asyncio.to_thread(
                            validate_saved_session_budget_limits,
                            config,
                            target_session_dir,
                        )
                    prearmed_pause_path = operator_pause_state_path(target_session_dir)
                    prior_pause_bytes = (
                        prearmed_pause_path.read_bytes() if prearmed_pause_path.is_file() else None
                    )
                    initial_cost: float | None = None
                    if not inspected_target.saved_record_exists:
                        if (
                            config.workflow.attach_inner
                            and Path(config.workflow.attach_inner).is_dir()
                        ):
                            initial_cost = collect_richer_session_usage(
                                Path(config.workflow.attach_inner)
                            ).total.cost_usd
                        else:
                            initial_cost = 0.0
                    arm_operator_pause_after_cost(
                        target_session_dir,
                        config.pause_after_cost,
                        current_cost_usd=initial_cost,
                    )
                    written_pause_bytes = (
                        prearmed_pause_path.read_bytes() if prearmed_pause_path.is_file() else None
                    )

                def _restore_prearmed_pause() -> None:
                    with suppress(OSError):
                        current_bytes = (
                            prearmed_pause_path.read_bytes()
                            if prearmed_pause_path.is_file()
                            else None
                        )
                        if current_bytes != written_pause_bytes:
                            return
                        if prior_pause_bytes is not None:
                            write_private_bytes(prearmed_pause_path, prior_pause_bytes)
                        else:
                            prearmed_pause_path.unlink(missing_ok=True)

                try:
                    handed_off = maybe_handoff_to_gpu_terminal(
                        inspected_target.session_name,
                        handoff_args,
                    )
                except BaseException:
                    _restore_prearmed_pause()
                    raise
                if handed_off:
                    print(handed_off)
                    return
                _restore_prearmed_pause()
            elif handed_off := maybe_handoff_to_gpu_terminal(
                inspected_target.session_name,
                handoff_args,
            ):
                print(handed_off)
                return

        with session_startup(inspected_target.session_name):
            name, config.output_dir = await asyncio.to_thread(
                materialize_cli_session_target,
                inspected_target,
                cache_dir=explicit_cache_dir,
            )
            prevalidated_references = False
            if not inspected_target.saved_record_exists and config.workflow.references:
                config.workflow.references = await asyncio.to_thread(
                    _validate_resolved_reference_directories,
                    config.workflow.references,
                    resolved.references,
                    project_output_dir,
                    explicit_output_dir=explicit_output_dir,
                )
                prevalidated_references = True
            config.session = name
            config.output_dir = resolve_session_storage(name, config.output_dir)
            record = WorkflowRunner.session_record_path(config.output_dir, name)
            saved = record.is_file()
            terminal = TuiRunner(name)
            if config.session_action == "resume":
                await resume_existing_workflow(
                    config, terminal, arguments, activate=True, lock_held=True
                )
                focus_progress = False
            elif saved:
                await resume_existing_workflow(
                    config, terminal, arguments, activate=False, lock_held=True
                )
                focus_progress = True
            else:
                await run_new_workflow(
                    config,
                    terminal,
                    arguments,
                    lock_held=True,
                    prevalidated_workflow=resolved.workflow_validated,
                    prevalidated_references=prevalidated_references,
                )
                focus_progress = False
    except SessionLockedError as error:
        raise SystemExit(f"forersi: {error}") from None
    except subprocess.CalledProcessError as error:
        _exit_for_subprocess_error(error)
    except (CliUsageError, ValueError) as error:
        usage_error(str(error))
    except (OSError, RuntimeError) as error:
        raise SystemExit(f"forersi: {error}") from None

    if config.detach:
        session_dir = WorkflowRunner.session_directory(config.output_dir, name)
        verb = "Resumed" if config.session_action == "resume" else "Started"
        print(f"{verb} detached session {name!r} ({session_dir}).")
        return

    stop_requested = False
    try:
        # Local sessions always attach with `live=True` so double-Ctrl+C confirmation activates
        # dynamically whenever the session runs (including after clicking Resume from paused state).
        stop_requested = await terminal.run(progress=focus_progress, live=True)
    except subprocess.CalledProcessError as error:
        _exit_for_subprocess_error(error)
    finally:
        try:
            with session_startup(name):
                stopping = asyncio.create_task(
                    stop_session(name, config.output_dir)
                    if stop_requested
                    else _cleanup_detached_idle_terminal(name, config.output_dir)
                )
                try:
                    await asyncio.shield(stopping)
                except asyncio.CancelledError:
                    await stopping
                    raise
        except SessionLockedError as error:
            if stop_requested:
                raise SystemExit(f"forersi: {error}") from None
        except subprocess.CalledProcessError as error:
            if stop_requested:
                _exit_for_subprocess_error(error)


def _validate_resolved_reference_directories(
    raw_names: Sequence[str],
    resolved_references: Sequence[ResolvedSessionTarget],
    project_output_dir: Path,
    *,
    explicit_output_dir: bool,
) -> tuple[str, ...]:
    """Validate pre-inspected `--reference` sessions once without re-reading `sessions.sqlite3`."""
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    if len(resolved_references) != len(raw_names):
        resolved_sessions = WorkflowRunner.resolve_reference_sessions(
            raw_names,
            project_output_dir,
            explicit_output_dir=explicit_output_dir,
        )
        return tuple(str(reference.directory) for reference in resolved_sessions)

    validated_dirs: list[str] = []
    seen_dirs: set[Path] = set()
    for raw_name, inspected in zip(raw_names, resolved_references, strict=True):
        if not inspected.saved_record_exists:
            raise ValueError(f"Referenced session {raw_name!r} does not exist.")
        ref_dir = inspected.session_directory.resolve()
        if ref_dir in seen_dirs:
            continue
        seen_dirs.add(ref_dir)
        try:
            WorkflowRunner.validate_reference_session_directory(ref_dir)
        except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
            raise ValueError(
                f"Referenced session {raw_name!r} uses an incompatible or corrupted format "
                f"({error}); delete it with 'forersi delete --session {inspected.session_name}' "
                f"or omit '--reference {raw_name}'."
            ) from error
        validated_dirs.append(str(ref_dir))
    return tuple(validated_dirs)


async def _cleanup_detached_idle_terminal(name: str, output_dir: Path) -> None:
    """Stop an unattached terminal server after detaching from a non-running session."""
    from forersi.sessions.manager import resolve_session_storage
    from forersi.utils.terminal import run_terminal, terminal_attached_clients
    from forersi.workflow_runtimes.types import WorkflowState
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    resolved_output = await asyncio.to_thread(resolve_session_storage, name, output_dir)
    session_dir = WorkflowRunner.session_directory(resolved_output, name)
    record = await asyncio.to_thread(WorkflowRunner.read_workflow_session, session_dir)
    if record is not None and str(record.get("state") or "") == WorkflowState.RUNNING.value:
        return
    if await terminal_attached_clients(name) == 0:
        with suppress(OSError, subprocess.CalledProcessError):
            await run_terminal(["session", "stop", "--", name], capture_output=True)


async def dispatch_workflow_check(
    config: Config,
    *,
    resolved_references: Sequence[ResolvedSessionTarget] = (),
    explicit_output_dir: bool = False,
) -> None:
    """Execute `forersi check`: Layer-1 physical static check followed by read-only LLM walkthrough.

    Dispatch flow:
        resolve `--reference` dirs --> run Layer-1 `verify_workflow_contracts` (0 tokens)
          +-- violations present       --> print static report to stderr (exit 1)
          +-- `--static-only`          --> print static report (exit 0)
          +-- full pre-flight check    --> print static report --> run zero-history read-only
                                           source walkthrough --> print report + usage
                                           (exit 0 READY, 3 RISK or 0 with `--allow-risk`, 1 BLOCKED)
    """
    from forersi.logging import setup_logging
    from forersi.sessions.manager import read_session_bindings
    from forersi.sessions.portability import inspect_cli_session_target
    from forersi.workflow_runtimes.loader import detect_active_session_workflow_spec
    from forersi.workflow_runtimes.workflow_check import (
        format_walkthrough_terminal_report,
        run_workflow_cognitive_check,
        verify_workflow_contracts,
    )

    try:
        setup_logging(config.logging)
    except ValueError as error:
        usage_error(str(error))
    except OSError as error:
        raise SystemExit(f"forersi: {error}") from None
    reference_dirs: tuple[Path, ...] = ()
    if config.workflow.references:
        try:
            resolved_list: list[Path] = []
            if len(resolved_references) == len(config.workflow.references):
                inspected_refs = list(resolved_references)
            else:
                bindings = await asyncio.to_thread(read_session_bindings)
                inspected_refs = [
                    await asyncio.to_thread(
                        inspect_cli_session_target,
                        ref_name,
                        config.output_dir,
                        bindings=bindings,
                        explicit_output_dir=explicit_output_dir,
                        allow_new_directory=False,
                        bind_storage=False,
                        allow_bound_fallback=True,
                    )
                    for ref_name in config.workflow.references
                ]
            for ref_name, inspected_ref in zip(
                config.workflow.references, inspected_refs, strict=True
            ):
                if not inspected_ref.saved_record_exists:
                    raise ValueError(f"Referenced session {ref_name!r} does not exist.")
                ref_path = inspected_ref.session_directory.resolve()
                if ref_path not in resolved_list:
                    resolved_list.append(ref_path)
            reference_dirs = tuple(resolved_list)
        except (OSError, ValueError, RuntimeError) as error:
            usage_error(str(error))

    reference_workflow_specs = tuple(
        dict.fromkeys(
            spec
            for ref_dir in reference_dirs
            if (spec := detect_active_session_workflow_spec(ref_dir))
        )
    )
    try:
        bundle = await asyncio.to_thread(
            verify_workflow_contracts,
            config.workflow.workflow_name,
            task_file=config.workflow.task,
            skills=config.workflow.skills,
            knowledge=config.workflow.knowledge,
            reference_workflow_specs=reference_workflow_specs,
        )
    except subprocess.CalledProcessError as error:
        _exit_for_subprocess_error(error)
    except (ValueError, OSError, RuntimeError) as error:
        raise SystemExit(f"forersi: {error}") from None

    static_report = bundle.format_static_report()
    if bundle.violations:
        print(static_report, file=sys.stderr)
        raise SystemExit(1)

    print(static_report)
    if config.static_only:
        return

    try:
        cognitive = await run_workflow_cognitive_check(
            bundle,
            config=config,
            reference_directories=reference_dirs,
        )
    except subprocess.CalledProcessError as error:
        _exit_for_subprocess_error(error)
    except ValueError as error:
        usage_error(str(error))
    except (OSError, RuntimeError) as error:
        raise SystemExit(f"forersi: {error}") from None

    print(format_walkthrough_terminal_report(cognitive))
    gate_code = cognitive.exit_code(allow_risk=config.allow_risk)
    if gate_code:
        raise SystemExit(gate_code)


async def dispatch_local_session_action(
    config: Config,
    *,
    inspected_target: ResolvedSessionTarget | None = None,
    explicit_output_dir: bool = False,
) -> None:
    """Execute non-interactive local `list`, `stop`, or `delete` commands."""
    # Lazy-import session storage modules so non-session flags avoid loading SQLite.
    from forersi.logging import setup_logging
    from forersi.sessions.manager import (
        delete_session,
        list_sessions,
        session_startup,
        stop_session,
        unbind_session_storage,
    )
    from forersi.sessions.portability import inspect_cli_session_target

    try:
        setup_logging(config.logging)
    except ValueError as error:
        usage_error(str(error))
    except OSError as error:
        raise SystemExit(f"forersi: {error}") from None
    if config.session_action == "list":
        try:
            await list_sessions(config.output_dir)
        except subprocess.CalledProcessError as error:
            _exit_for_subprocess_error(error)
        except (OSError, RuntimeError, ValueError) as error:
            raise SystemExit(f"forersi: {error}") from None
        return

    inspected_action_target = inspected_target
    if inspected_action_target is None:
        try:
            inspected_action_target = await asyncio.to_thread(
                inspect_cli_session_target,
                config.session,
                config.output_dir,
                explicit_output_dir=explicit_output_dir,
                bind_storage=False,
            )
        except ValueError as error:
            usage_error(str(error))
        except (OSError, RuntimeError) as error:
            raise SystemExit(f"forersi: {error}") from None

    try:
        name = inspected_action_target.session_name
        config.output_dir = inspected_action_target.output_dir
        config.session = name
        honor_binding = (
            not explicit_output_dir
            and not inspected_action_target.explicit_directory
            and not (
                inspected_action_target.saved_record_exists
                and inspected_action_target.stale_bound_output is not None
            )
        )
        with session_startup(name):
            command = stop_session if config.session_action == "stop" else delete_session
            await command(name, config.output_dir, honor_binding=honor_binding)
            if (
                config.session_action == "delete"
                and not explicit_output_dir
                and inspected_action_target.stale_bound_output is not None
            ):
                unbind_session_storage(name, inspected_action_target.stale_bound_output)
    except subprocess.CalledProcessError as error:
        _exit_for_subprocess_error(error)
    except CliUsageError as error:
        usage_error(str(error))
    except (ValueError, OSError, RuntimeError) as error:
        raise SystemExit(f"forersi: {error}") from None


def validate_session_launch_state(
    config: Config,
    *,
    name: str,
    record: Path,
    saved: bool,
    reference_output_dir: Path | None = None,
    explicit_output_dir: bool = False,
    account_specs_validated_harness: str | None = None,
) -> None:
    """Verify existing vs new session invariants before allocating terminal or host processes."""
    # Lazy-import `WorkflowRunner` after `parse_cli_request` fast-exit paths.
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    if saved and (
        config.session_action == "run" or (config.detach and config.session_action is None)
    ):
        resume_hint = (
            f"forersi resume --detach --session {name}"
            if config.detach
            else f"forersi resume --session {name}"
        )
        usage_error(
            f"Session {name!r} already exists; use '{resume_hint}' or choose a new session name."
        )
    if not saved and config.session_action == "resume":
        usage_error(f"Session {name!r} does not exist.")
    if (
        config.workflow.account_profiles
        or config.workflow.account_pools
        or config.workflow.entry_effort is not None
    ):
        import json

        effective_harness = config.workflow.harness_or_default
        if saved and config.workflow.harness is None:
            try:
                raw_record = json.loads(record.read_text(encoding="utf-8"))
            except (OSError, ValueError) as error:
                raise SystemExit(f"forersi: {error}") from None
            if isinstance(raw_record, dict) and isinstance(
                saved_harness := raw_record.get("harness"), str
            ):
                cleaned_harness = saved_harness.strip()
                if cleaned_harness:
                    effective_harness = cleaned_harness
        if config.workflow.entry_effort is not None:
            from forersi.agent_runtimes import canonical_harness_name
            from forersi.agent_runtimes.authentication import HARNESS_SUPPORTED_EFFORTS

            try:
                resolved_harness = canonical_harness_name(effective_harness)
            except ValueError as error:
                usage_error(str(error))
            supported_efforts = HARNESS_SUPPORTED_EFFORTS[resolved_harness]
            if config.workflow.entry_effort not in supported_efforts:
                supported_list = ", ".join(sorted(supported_efforts))
                usage_error(
                    f"Harness {resolved_harness!r} does not support --effort "
                    f"{config.workflow.entry_effort!r} (supported: {supported_list})."
                )
        if account_specs_validated_harness != effective_harness:
            if config.workflow.account_pools:
                from forersi.agent_runtimes.account_profiles import (
                    validate_cli_account_pool_specs,
                )

                try:
                    validate_cli_account_pool_specs(
                        config.workflow.account_pools,
                        default_harness=effective_harness,
                    )
                except ValueError as error:
                    usage_error(str(error))
            if config.workflow.account_profiles:
                from forersi.agent_runtimes.account_profiles import (
                    validate_cli_account_profile_specs,
                )

                try:
                    validate_cli_account_profile_specs(
                        config.workflow.account_profiles,
                        default_harness=effective_harness,
                    )
                except ValueError as error:
                    usage_error(str(error))
    if saved and config.session_action is None:
        from forersi.cli.validation import RESUME_OVERRIDE_OPTIONS

        try:
            conflicts = WorkflowRunner.conflicting_new_session_options(
                record,
                config.workflow,
                config.explicit_fields,
                reference_output_dir=reference_output_dir,
                explicit_output_dir=explicit_output_dir,
            )
        except (OSError, ValueError, KeyError, TypeError) as error:
            raise SystemExit(f"forersi: {error}") from None
        if conflicts:
            flags = ", ".join(conflicts)
            usage_error(
                f"Session {name!r} already exists with different {flags}; "
                f"omit {flags} to open it or choose a new session name."
            )
        if ignored_resume_flags := sorted(
            (config.explicit_fields & RESUME_OVERRIDE_OPTIONS) - {"--workflow"}
        ):
            flags = ", ".join(ignored_resume_flags)
            usage_error(
                f"Session {name!r} already exists; opening it directly ignores {flags}. "
                f"Use 'forersi resume --session {name}' to apply overrides, or omit {flags}."
            )
