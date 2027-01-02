# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Parse `forersi` command-line arguments into a validated `Config` using stdlib `argparse`."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any, Literal, cast

from forersi.cli.validation import (
    CliUsageError,
    ResolvedCliContext,
    resolve_cli_context,
    usage_error,
    validate_config,
)
from forersi.config import Config, LoggingConfig, ReasoningEffort, SessionAction, WorkflowConfig
from forersi.utils.paths import safe_expanduser

__all__ = [
    "parse_args",
    "parse_cli_request",
]

_LOG_LEVELS: tuple[str, ...] = (
    "TRACE",
    "DEBUG",
    "INFO",
    "SUCCESS",
    "WARNING",
    "ERROR",
    "CRITICAL",
)
_LOG_FORMATS: tuple[str, ...] = ("text", "json")
_REASONING_EFFORTS: tuple[str, ...] = ("off", "minimal", "low", "medium", "high", "xhigh", "max")

_SINGLE_ARG_OPTIONS: frozenset[str] = frozenset(
    {
        "--session",
        "--ssh",
        "--output-dir",
        "--cache-dir",
        "--timeout",
        "--budget",
        "--pause-after-cost",
        "--workflow",
        "--task",
        "--attach-inner",
        "--account-concurrency-cap",
        "--harness",
        "--model",
        "--effort",
        "--max-attempts",
        "--log-level",
        "--log-file",
        "--log-format",
    }
)
_MULTI_ARG_OPTIONS: frozenset[str] = frozenset(
    {
        "--reference",
        "--skill",
        "--knowledge",
        "--account-profile",
        "--account-pool",
    }
)


@dataclass(frozen=True, slots=True)
class _CommandSpec:
    """Declarative specification for one CLI subcommand and its legal option groups."""

    name: SessionAction
    usage: str
    help: str
    description: str
    features: frozenset[str]


_BARE_FEATURES: frozenset[str] = frozenset(
    {
        "session",
        "ssh",
        "detach",
        "cache_and_budget",
        "pause_after_cost",
        "workflow_core",
        "new_only",
        "attach_inner",
        "execution_controls",
    }
)

_SUBCOMMAND_SPECS: tuple[_CommandSpec, ...] = (
    _CommandSpec(
        name="run",
        usage="forersi run [OPTIONS]",
        help="Start a new workflow session (fails if the session already exists).",
        description="Start a brand-new local workflow session.",
        features=_BARE_FEATURES - {"ssh"},
    ),
    _CommandSpec(
        name="resume",
        usage="forersi resume [OPTIONS]",
        help="Continue a saved session from its latest checkpoint.",
        description="Resume an existing local or remote SSH workflow session.",
        features=frozenset(
            {
                "session",
                "ssh",
                "detach",
                "cache_and_budget",
                "pause_after_cost",
                "workflow_core",
                "execution_controls",
            }
        ),
    ),
    _CommandSpec(
        name="check",
        usage="forersi check [OPTIONS]",
        help="Verify workflow contracts, templates, and prompts without creating a session.",
        description="Run Layer-1 static contract checks and optional Layer-2 read-only walkthrough.",
        features=frozenset(
            {
                "check_only",
                "detach",
                "cache_and_budget",
                "workflow_core",
                "new_only",
            }
        ),
    ),
    _CommandSpec(
        name="list",
        usage="forersi list [OPTIONS]",
        help="List local or remote sessions and their status.",
        description="Print known local or remote SSH sessions and status columns.",
        features=frozenset({"ssh"}),
    ),
    _CommandSpec(
        name="stop",
        usage="forersi stop --session NAME|DIR [OPTIONS]",
        help="Stop a running session and save checkpoints.",
        description="Stop a running local or remote SSH workflow session.",
        features=frozenset({"session", "session_required", "ssh"}),
    ),
    _CommandSpec(
        name="delete",
        usage="forersi delete --session NAME|DIR [OPTIONS]",
        help="Stop and delete a local session folder and transcripts.",
        description="Stop any active host and delete a local session directory.",
        features=frozenset({"session", "session_required"}),
    ),
)

_SUBCOMMANDS: frozenset[str] = frozenset(spec.name for spec in _SUBCOMMAND_SPECS)


def parse_args(args: Sequence[str] | None = None) -> Config:
    """Parse CLI tokens via stdlib `argparse` subparsers and return a validated `Config`.

    Exits with status 0 for `--help` or `--version`, and status 2 for syntax or usage errors.
    """
    return parse_cli_request(args).config


def parse_cli_request(args: Sequence[str] | None = None) -> ResolvedCliContext:
    """Parse CLI tokens, run pure `validate_config`, and resolve startup targets in one pass.

    Called by `forersi.main.main`. Exits with status 0 for `--help`/`--version` and status 2
    for syntax or semantic usage errors.
    """
    raw_arguments = list(args) if args is not None else sys.argv[1:]
    hoisted_arguments = _hoist_subcommand(raw_arguments)
    explicit_sink: set[str] = set()
    parser = _build_parser(explicit_sink)
    namespace = parser.parse_args(hoisted_arguments)

    try:
        config = _namespace_to_config(namespace, frozenset(explicit_sink))
        validate_config(config)
        return resolve_cli_context(config)
    except CliUsageError as error:
        usage_error(str(error))
    except (OSError, RuntimeError) as error:
        raise SystemExit(f"forersi: {error}") from None


def _hoist_subcommand(arguments: list[str]) -> list[str]:
    """Hoist a trailing or mid-argv subcommand ahead of option flags before `argparse` runs.

    Skips tokens after `--` and leaves invocations containing `-h`/`--help` unchanged.
    Preserves option values matching subcommand names (`--session run`, `--reference run`),
    while hoisting a subcommand that follows a zero-arg flag (`--static-only check`),
    a completed single-arg flag, or a multi-arg flag that already consumed at least one value
    (`--reference s1 run`).
    """
    cutoff = arguments.index("--") if "--" in arguments else len(arguments)
    prefix = arguments[:cutoff]
    if any(token in ("-h", "--help") for token in prefix):
        return arguments

    expect_single_value = False
    in_multi_option = False
    multi_values_seen = 0
    hoist_index: int | None = None

    for idx, token in enumerate(prefix):
        if expect_single_value:
            expect_single_value = False
            continue
        if token.startswith("-"):
            in_multi_option = False
            multi_values_seen = 0
            opt, has_eq, _ = token.partition("=")
            if not has_eq:
                if opt in _SINGLE_ARG_OPTIONS:
                    expect_single_value = True
                elif opt in _MULTI_ARG_OPTIONS:
                    in_multi_option = True
                    multi_values_seen = 0
            continue
        if in_multi_option:
            if multi_values_seen == 0:
                multi_values_seen = 1
                continue
            if token in _SUBCOMMANDS:
                hoist_index = idx
                break
            multi_values_seen += 1
            continue
        if token in _SUBCOMMANDS:
            hoist_index = idx
        break

    if hoist_index is None or hoist_index == 0:
        return arguments
    return [arguments[hoist_index], *arguments[:hoist_index], *arguments[hoist_index + 1 :]]


def _forersi_version() -> str:
    """Return the installed `forersi` package version, or `'unknown'` when metadata is absent."""
    try:
        return version("forersi")
    except PackageNotFoundError:
        return "unknown"


class _StoreExplicitAction(argparse.Action):
    """Store a value (or `True` for 0-arg flags) and record the canonical flag in `explicit_sink`."""

    def __init__(
        self,
        option_strings: Sequence[str],
        dest: str,
        *,
        explicit_sink: set[str],
        store_true: bool = False,
        **kwargs: Any,
    ) -> None:
        self._explicit_sink = explicit_sink
        self._store_true = store_true
        if store_true:
            kwargs.setdefault("nargs", 0)
        super().__init__(option_strings=option_strings, dest=dest, **kwargs)

    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: Any,
        option_string: str | None = None,
    ) -> None:
        setattr(namespace, self.dest, True if self._store_true else values)
        self._explicit_sink.add(self.option_strings[0])


class _BooleanOptionalExplicitAction(argparse.BooleanOptionalAction):
    """Support `--flag` / `--no-flag` pairs while recording the supplied flag in `explicit_sink`."""

    def __init__(
        self,
        option_strings: Sequence[str],
        dest: str,
        *,
        explicit_sink: set[str],
        **kwargs: Any,
    ) -> None:
        self._explicit_sink = explicit_sink
        super().__init__(option_strings=option_strings, dest=dest, **kwargs)

    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: Any,
        option_string: str | None = None,
    ) -> None:
        super().__call__(parser, namespace, values, option_string)
        if option_string is not None:
            self._explicit_sink.add(option_string)


class _ExtendExplicitAction(argparse.Action):
    """Accumulate repeated or multi-value options natively without joining across occurrences."""

    def __init__(
        self,
        option_strings: Sequence[str],
        dest: str,
        *,
        explicit_sink: set[str],
        split_separator: str = ",",
        check_existing_path: bool = True,
        target_noun: str = "value",
        **kwargs: Any,
    ) -> None:
        self._explicit_sink = explicit_sink
        self._split_separator = split_separator
        self._check_existing_path = check_existing_path
        self._target_noun = target_noun
        kwargs.setdefault("nargs", "+")
        super().__init__(option_strings=option_strings, dest=dest, **kwargs)

    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: Any,
        option_string: str | None = None,
    ) -> None:
        raw_values = [values] if isinstance(values, str) else list(values)
        parsed_items: list[str] = []
        for raw in raw_values:
            if self._check_existing_path and (
                self._split_separator not in raw or safe_expanduser(raw).exists()
            ):
                parts: Sequence[str] = (raw,)
            else:
                parts = raw.split(self._split_separator)
            for part in parts:
                if cleaned := part.strip():
                    parsed_items.append(cleaned)
        if not parsed_items:
            parser.error(f"{self.option_strings[0]} requires at least one {self._target_noun}.")
        existing: list[str] = list(getattr(namespace, self.dest, None) or ())
        for item in parsed_items:
            if item not in existing:
                existing.append(item)
        setattr(namespace, self.dest, existing)
        self._explicit_sink.add(self.option_strings[0])


def _populate_parser(
    parser: argparse.ArgumentParser,
    features: frozenset[str],
    explicit_sink: set[str],
) -> None:
    """Attach all option groups enabled by `features` onto `parser`."""
    check_mode = "check_only" in features

    def add(
        group: argparse._ArgumentGroup,
        flag: str,
        *,
        default: Any = None,
        action: type[argparse.Action] = _StoreExplicitAction,
        **kwargs: Any,
    ) -> None:
        group.add_argument(
            flag,
            action=action,
            explicit_sink=explicit_sink,
            default=default,
            **kwargs,
        )

    if check_mode:
        check_group = parser.add_argument_group("check options")
        add(
            check_group,
            "--static-only",
            dest="static_only",
            default=False,
            store_true=True,
            help="Run 0-token deterministic workflow contract checks and exit without invoking an LLM.",
        )
        add(
            check_group,
            "--allow-risk",
            dest="allow_risk",
            default=False,
            store_true=True,
            help="Exit 0 instead of 3 when Layer-2 walkthrough reports RISK without BLOCKED.",
        )

    session_group = parser.add_argument_group("session options")
    if "session" in features:
        add(
            session_group,
            "--session",
            metavar="NAME|DIR",
            help=(
                "Session name or local session directory path (required)."
                if "session_required" in features
                else "Session name or local session directory path (default: default)."
            ),
        )
    if "ssh" in features:
        add(
            session_group,
            "--ssh",
            metavar="HOST",
            help="Remote SSH host ([user@]host or SSH config alias) rendered locally via delta sync.",
        )
    add(
        session_group,
        "--output-dir",
        dest="output_dir",
        type=Path,
        default=Path("./outputs"),
        metavar="PATH",
        help="Parent directory storing <output-dir>/<session>/ (default: ./outputs).",
    )
    if "cache_and_budget" in features and not check_mode:
        add(
            session_group,
            "--cache-dir",
            dest="cache_dir",
            type=Path,
            default=Path("./cache"),
            metavar="PATH",
            help="Shared cache directory across branches and sessions (default: ./cache).",
        )
    if "detach" in features:
        add(
            session_group,
            "--detach",
            default=False,
            store_true=True,
            help=(
                "Accepted as a no-op; `forersi check` always prints reports to stdout."
                if check_mode
                else "Start or resume the session in the background."
            ),
        )
    if "cache_and_budget" in features:
        add(
            session_group,
            "--timeout",
            type=float,
            metavar="SECONDS",
            help=(
                "Wall-clock timeout in seconds for the Layer-2 source walkthrough."
                if check_mode
                else "Active runtime budget in seconds."
            ),
        )
        add(
            session_group,
            "--budget",
            type=float,
            metavar="USD",
            help=(
                "Maximum estimated USD spend for the Layer-2 walkthrough."
                if check_mode
                else "Maximum estimated cumulative model spend in USD."
            ),
        )
    if "pause_after_cost" in features:
        add(
            session_group,
            "--pause-after-cost",
            dest="pause_after_cost",
            type=float,
            metavar="USD",
            help="Operator-only spend pause threshold in USD (invisible to agents).",
        )

    if "workflow_core" in features:
        wf_group = parser.add_argument_group("workflow & agent options")
        add(
            wf_group,
            "--workflow",
            dest="workflow_name",
            default=WorkflowConfig.DEFAULT_WORKFLOW_NAME,
            metavar="TARGET",
            help=(
                "Built-in workflow, directory, .py file, plugin, or module:ClassName "
                f"(default: {WorkflowConfig.DEFAULT_WORKFLOW_NAME})."
            ),
        )
        if "new_only" in features:
            add(
                wf_group,
                "--task",
                type=Path,
                metavar="PATH|NAME",
                help="Markdown task file or built-in starter task (house-prices-cpu, house-prices-cpu_zh).",
            )
            add(
                wf_group,
                "--reference",
                dest="references",
                action=_ExtendExplicitAction,
                default=[],
                split_separator=",",
                check_existing_path=True,
                target_noun="session name",
                metavar="SESSION",
                help="Prior session name(s) or directory path(s) mounted read-only (repeatable).",
            )
        if "attach_inner" in features:
            add(
                wf_group,
                "--attach-inner",
                dest="attach_inner",
                metavar="SESSION",
                help="Existing Task-layer session to adopt and supervise under rsi-default.",
            )
        add(
            wf_group,
            "--skill",
            dest="skills",
            action=_ExtendExplicitAction,
            default=[],
            split_separator=",",
            check_existing_path=True,
            target_noun="value",
            metavar="TARGET",
            help="Agent Skill name(s), category folder(s), or directory path(s) (repeatable).",
        )
        add(
            wf_group,
            "--knowledge",
            dest="knowledge",
            action=_ExtendExplicitAction,
            default=[],
            split_separator=",",
            check_existing_path=True,
            target_noun="value",
            metavar="TARGET",
            help="Read-only knowledge package(s), <pkg>/<category> slice(s), or path(s) (repeatable).",
        )
        if "execution_controls" in features:
            add(
                wf_group,
                "--account-profile",
                dest="account_profiles",
                action=_ExtendExplicitAction,
                default=[],
                split_separator=";",
                check_existing_path=False,
                target_noun="value",
                metavar="SPEC",
                help="OAuth account profile subset or <seat>=<profile> binding(s) (repeatable).",
            )
            add(
                wf_group,
                "--account-pool",
                dest="account_pools",
                action=_ExtendExplicitAction,
                default=[],
                split_separator=";",
                check_existing_path=False,
                target_noun="value",
                metavar="SPEC",
                help="Named ordered OAuth account pool(s) from saved account pools (repeatable).",
            )
            add(
                wf_group,
                "--account-concurrency-cap",
                dest="account_concurrency_cap",
                type=int,
                default=WorkflowConfig.DEFAULT_ACCOUNT_CONCURRENCY_CAP,
                metavar="INT",
                help=(
                    "Soft weighted concurrency cap per account before spilling to the next "
                    f"healthy account (default: {WorkflowConfig.DEFAULT_ACCOUNT_CONCURRENCY_CAP})."
                ),
            )
        if "new_only" in features:
            add(
                wf_group,
                "--harness",
                metavar="HARNESS",
                help="Agent CLI backend: pi, codex, claude, or agy (auto-detected when omitted).",
            )
        add(
            wf_group,
            "--model",
            dest="entry_model",
            metavar="MODEL",
            help="Model identifier for the entry agent (or walkthrough reviewer on check).",
        )
        add(
            wf_group,
            "--effort",
            dest="entry_effort",
            choices=_REASONING_EFFORTS,
            metavar="LEVEL",
            help=f"Reasoning effort level: {', '.join(_REASONING_EFFORTS)}.",
        )
        if "execution_controls" in features:
            add(
                wf_group,
                "--max-attempts",
                dest="max_attempts",
                type=int,
                default=3,
                metavar="INT",
                help="Maximum retry attempts per required tool call or review round (default: 3).",
            )
            add(
                wf_group,
                "--elastic-slots",
                dest="elastic_slots",
                action=_BooleanOptionalExplicitAction,
                default=False,
                help="Allow opening up to 2x role slots while earlier members await downstream work (default: false).",
            )
            add(
                wf_group,
                "--drain-on-budget",
                dest="drain_on_budget",
                action=_BooleanOptionalExplicitAction,
                default=False,
                help="Let active in-flight worker turns finish gracefully when a budget cap is reached (default: false).",
            )

    log_group = parser.add_argument_group("logging options")
    add(
        log_group,
        "--log-level",
        dest="log_level",
        choices=_LOG_LEVELS,
        default="INFO",
        metavar="LEVEL",
        help=f"Minimum diagnostic log level: {', '.join(_LOG_LEVELS)} (default: INFO).",
    )
    add(
        log_group,
        "--log-file",
        dest="log_file",
        type=Path,
        metavar="PATH",
        help="Optional file path for diagnostic logs.",
    )
    add(
        log_group,
        "--log-format",
        dest="log_format",
        choices=_LOG_FORMATS,
        default="text",
        metavar="FORMAT",
        help="Output format for diagnostic logs: text or json (default: text).",
    )


def _build_parser(explicit_sink: set[str]) -> argparse.ArgumentParser:
    """Construct the top-level parser and per-subcommand parsers from `_SUBCOMMAND_SPECS`."""
    parser = argparse.ArgumentParser(
        prog="forersi",
        usage="forersi [COMMAND] [OPTIONS]",
        description="Run agent teams with feedback-driven workflows.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"forersi {_forersi_version()}",
        help="Show the installed ForeRSI version and exit.",
    )
    subparsers = parser.add_subparsers(
        prog="forersi",
        title="commands",
        dest="session_action",
        metavar="{run,resume,check,list,stop,delete}",
    )
    _populate_parser(parser, _BARE_FEATURES, explicit_sink)

    for spec in _SUBCOMMAND_SPECS:
        sub = subparsers.add_parser(
            spec.name,
            usage=spec.usage,
            help=spec.help,
            description=spec.description,
            allow_abbrev=False,
        )
        _populate_parser(sub, spec.features, explicit_sink)
    return parser


def _namespace_to_config(
    namespace: argparse.Namespace,
    explicit_fields: frozenset[str],
) -> Config:
    """Convert an `argparse.Namespace` into a typed `Config` instance."""
    max_attempts: int = getattr(namespace, "max_attempts", 3)
    if max_attempts < 1:
        raise CliUsageError("--max-attempts must be at least 1.")
    account_concurrency_cap: int = getattr(
        namespace,
        "account_concurrency_cap",
        WorkflowConfig.DEFAULT_ACCOUNT_CONCURRENCY_CAP,
    )
    if account_concurrency_cap < 1:
        raise CliUsageError("--account-concurrency-cap must be at least 1.")

    raw_ssh = getattr(namespace, "ssh", None)
    cleaned_ssh = raw_ssh.strip() if isinstance(raw_ssh, str) else None
    raw_session = getattr(namespace, "session", None)
    if isinstance(raw_session, str):
        cleaned_session: str | None = (
            raw_session.strip().rstrip("/\\") if cleaned_ssh is not None else raw_session.strip()
        )
    else:
        cleaned_session = None
    raw_model = getattr(namespace, "entry_model", None)
    cleaned_model = raw_model.strip() if isinstance(raw_model, str) else None
    raw_attach_inner = getattr(namespace, "attach_inner", None)
    cleaned_attach_inner = raw_attach_inner.strip() if isinstance(raw_attach_inner, str) else None

    workflow = WorkflowConfig(
        workflow_name=getattr(namespace, "workflow_name", WorkflowConfig.DEFAULT_WORKFLOW_NAME),
        task=getattr(namespace, "task", None),
        references=tuple(getattr(namespace, "references", ())),
        attach_inner=cleaned_attach_inner,
        skills=tuple(getattr(namespace, "skills", ())),
        knowledge=tuple(getattr(namespace, "knowledge", ())),
        account_profiles=tuple(getattr(namespace, "account_profiles", ())),
        account_pools=tuple(getattr(namespace, "account_pools", ())),
        account_concurrency_cap=account_concurrency_cap,
        harness=getattr(namespace, "harness", None),
        entry_model=cleaned_model,
        entry_effort=cast(ReasoningEffort | None, getattr(namespace, "entry_effort", None)),
        max_attempts=max_attempts,
        elastic_slots=bool(getattr(namespace, "elastic_slots", False)),
        drain_on_budget=bool(getattr(namespace, "drain_on_budget", False)),
    )
    logging = LoggingConfig(
        level=cast(
            Literal["TRACE", "DEBUG", "INFO", "SUCCESS", "WARNING", "ERROR", "CRITICAL"],
            getattr(namespace, "log_level", "INFO"),
        ),
        file=getattr(namespace, "log_file", None),
        format=cast(Literal["text", "json"], getattr(namespace, "log_format", "text")),
    )
    return Config(
        session_action=cast(SessionAction | None, namespace.session_action),
        session=cleaned_session,
        ssh=cleaned_ssh,
        output_dir=getattr(namespace, "output_dir", Path("./outputs")),
        cache_dir=getattr(namespace, "cache_dir", Path("./cache")),
        detach=bool(getattr(namespace, "detach", False)),
        static_only=bool(getattr(namespace, "static_only", False)),
        allow_risk=bool(getattr(namespace, "allow_risk", False)),
        timeout=getattr(namespace, "timeout", None),
        budget=getattr(namespace, "budget", None),
        pause_after_cost=getattr(namespace, "pause_after_cost", None),
        workflow=workflow,
        logging=logging,
        explicit_fields=explicit_fields,
    )
