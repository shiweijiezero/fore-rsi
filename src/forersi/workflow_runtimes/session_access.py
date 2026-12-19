# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Preflight saved sessions without binding storage, rebasing paths or loading user workflows."""

from __future__ import annotations

import json
import shutil
import sqlite3
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from importlib.metadata import entry_points
from pathlib import Path
from tempfile import TemporaryDirectory

from forersi.workflow_runtimes.loader import (
    WORKFLOW_ENTRY_POINT_GROUP,
    discover_builtin_workflows,
    validate_saved_workflow_session,
)
from forersi.workflow_runtimes.run_state import WorkflowState

SESSION_SCHEMA_VERSION = 1
CHECKPOINT = "runtime/workflow/checkpoint.json"
RECORD = "runtime/workflow.json"
DATABASE = "explorations/lineage.sqlite3"
READ_ERRORS = (OSError, sqlite3.Error, ValueError, TypeError, KeyError, IndexError, AttributeError)


@dataclass(frozen=True)
class SessionAccess:
    """Independent saved metadata, public store and execution checks, before backend checks."""

    workflow: str
    state: str
    format: str
    reference_error: str
    resume_error: str
    custom: bool = False

    def details(self) -> str:
        """Describe recorded state separately from the operations supported by this installation."""
        reference = self.reference_error or "stores valid"
        resume = self.resume_error or (
            "requires custom workflow validation" if self.custom else "preflight passed"
        )
        view = "archive" if self.resume_error or self.custom else "workspace"
        return f"recorded={self.state} format={self.format} view={view} reference={reference} resume={resume}"


@contextmanager
def public_snapshot(directory: Path, *, lineage_only: bool = False) -> Generator[Path]:
    """Stage only the public readers' inputs in private scratch space for a single inspection.

    Source files + committed WAL --> private copy (SQLite rebuilds its own SHM)
        --> reject concurrent changes --> public readers --> remove scratch on exit.
    Even a mode=ro connection can create sidecars. Never open the source database here.
    """
    with TemporaryDirectory(prefix="forersi-view-") as temp:
        dest = Path(temp) / directory.name
        dest.mkdir()
        inputs = [directory / name for name in (DATABASE, DATABASE + "-wal", DATABASE + "-journal")]
        if not lineage_only:
            inputs.extend(
                directory / name
                for name in (RECORD, "runtime/usage.json", "watchdog/published.json")
            )
            inputs.extend((directory / "runtime/task").glob("*.json"))
        signatures: dict[Path, tuple[int, int, int] | None] = {}
        for source in inputs:
            if source.resolve() != source:
                raise ValueError(f"Linked session data: {source.name}")
            try:
                stat = source.stat()
            except FileNotFoundError:
                signatures[source] = None
                continue
            signatures[source] = (stat.st_ino, stat.st_size, stat.st_mtime_ns)
            if not source.is_file():
                raise ValueError(f"Expected a file: {source.name}")
            target = dest / source.relative_to(directory)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
        for source, signature in signatures.items():
            try:
                stat = source.stat()
            except FileNotFoundError:
                current = None
            else:
                current = (stat.st_ino, stat.st_size, stat.st_mtime_ns)
            if current != signature:
                raise ValueError(f"{source.name} changed while reading. Retry when stable.")
        if (dest / (DATABASE + "-wal")).exists() and not (dest / DATABASE).exists():
            raise ValueError(f"Missing {DATABASE} for saved WAL.")
        yield dest


def read_metadata(directory: Path) -> dict[str, object]:
    """Require a recognisable workflow record without inferring a schema from the package version."""
    path = directory / RECORD
    if path.resolve() != path:
        raise ValueError("Linked workflow record.")
    record = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(record, dict):
        raise ValueError("Expected a JSON object.")
    for field in ("session_name", "workflow_name"):
        if not isinstance(record.get(field), str) or not record[field].strip():
            raise ValueError(f"Missing or invalid {field}.")
    return record


def check_session_version(record: dict[str, object]) -> None:
    """Accept unversioned records for structural validation and reject unknown explicit versions."""
    version = record.get("session_schema_version", SESSION_SCHEMA_VERSION)
    if type(version) is not int or version != SESSION_SCHEMA_VERSION:
        raise ValueError(f"Unsupported session_schema_version {version!r}.")


def is_custom_spec(spec: str) -> bool:
    """Recognize an installed plugin or explicit custom spec without importing it."""
    return (
        spec in {ep.name for ep in entry_points(group=WORKFLOW_ENTRY_POINT_GROUP)}
        or ":" in spec
        or "/" in spec
        or "\\" in spec
        or spec.endswith(".py")
        or (Path(spec) / "workflow.py").is_file()
    )


def validate_builtin_snapshot(directory: Path, spec: str, snapshot: Path) -> None:
    """Run built-in validation on staged files only, never on the archive itself."""
    source = directory / CHECKPOINT
    if source.resolve() != source:
        raise ValueError("Linked checkpoint.")
    if source.exists() and not source.is_file():
        raise ValueError("Expected a regular checkpoint file.")
    if source.is_file():
        (snapshot / CHECKPOINT).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, snapshot / CHECKPOINT)
    validate_saved_workflow_session(spec, snapshot)


def listed_session(directory: Path) -> tuple[str, str]:
    """Summarize a local record without staging its public stores or claiming resume readiness."""
    from forersi.agent_runtimes import canonical_harness_name
    from forersi.config import AgentConfig
    from forersi.workflow_runtimes.session_location import is_relocated_session_directory
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    workflow = "?"
    try:
        directory = directory.resolve()
        record = read_metadata(directory)
        workflow = str(record["workflow_name"])
        state = WorkflowState(record.get("state"))
        if state == WorkflowState.RUNNING:
            # A live or uncertain host takes precedence over a format mismatch.
            if record.get("remote_ssh_target"):
                return workflow, state.value
            if is_relocated_session_directory(directory, record, markers_only=True):
                state = WorkflowState.STOPPED
            else:
                state = WorkflowRunner.observe_workflow_state(
                    state, record.get("pid"), record.get("process_created_at")
                )
            if state in (WorkflowState.RUNNING, WorkflowState.UNKNOWN):
                return workflow, state.value
        check_session_version(record)
        if state == WorkflowState.UNKNOWN or record.get("remote_ssh_target"):
            return workflow, "incompatible"
        spec = str(record.get("workflow_spec") or workflow).strip()
        canonical_harness_name(str(record.get("harness") or AgentConfig.harness))
        if spec in discover_builtin_workflows():
            # Preserve the list contract for incompatible private checkpoints. Only the
            # checkpoint is staged, so the validator cannot touch source SQLite sidecars.
            if (directory / CHECKPOINT).exists():
                with TemporaryDirectory(prefix="forersi-list-") as temp:
                    validate_builtin_snapshot(directory, spec, Path(temp))
        elif not is_custom_spec(spec):
            return workflow, "incompatible"
        return workflow, state.value
    except READ_ERRORS:
        return workflow, "incompatible"


def inspect_session(directory: Path, *, remote_view: bool = False) -> SessionAccess:
    """Decide whether to enter the host lifecycle. Never import a saved custom spec.

    Metadata --> public store validation (independent of checkpoint)
             --> built-in checkpoint validation or deferred explicit custom resume.
    A failed check affects only the corresponding capabilities. Views read sections separately.
    """
    from forersi.workflow_runtimes.exploration_pool import (
        ACTIVE_EXPLORATION_STATUSES,
        ExplorationPool,
    )
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    directory = directory.resolve()
    try:
        record = read_metadata(directory)
    except READ_ERRORS as error:
        reason = f"{RECORD}: {error}"
        return SessionAccess("?", "unknown", "unreadable", reason, reason)
    workflow = str(record["workflow_name"])
    state = str(record.get("state", "unknown"))
    try:
        check_session_version(record)
    except ValueError as error:
        return SessionAccess(workflow, state, "unsupported", str(error), str(error))

    spec = str(record.get("workflow_spec") or workflow).strip()
    schema = "v1" if "session_schema_version" in record else "unversioned"
    reference_error = ""
    builtin = spec in discover_builtin_workflows()
    custom = False
    reason = ""
    try:
        with public_snapshot(directory) as snapshot:
            WorkflowRunner.validate_reference_session_directory(snapshot)
            if builtin and (snapshot / DATABASE).is_file():
                with ExplorationPool(snapshot, read_only=True).connection() as database:
                    custom = (
                        any(
                            status in ACTIVE_EXPLORATION_STATUSES and source not in (spec, workflow)
                            for status, source in database.execute(
                                "SELECT status, workflow_source FROM explorations WHERE exploration_id != '0' AND workflow_source IS NOT NULL"
                            )
                        )
                        if any(
                            row[1] == "workflow_source"
                            for row in database.execute("PRAGMA table_info(explorations)")
                        )
                        else False
                    )
            if builtin:
                try:
                    validate_builtin_snapshot(directory, spec, snapshot)
                except READ_ERRORS as error:
                    reason = f"{CHECKPOINT}: " + " ".join(
                        str(error.__cause__ or error).splitlines()[:2]
                    )
    except READ_ERRORS as error:
        cause = error.__cause__ or error
        reference_error = "public data: " + str(cause).partition("\n")[0]
    try:
        if record.get("remote_ssh_target") and not remote_view:
            reason = "SSH mirror. Manage execution on the remote host."
        elif builtin:
            custom = custom or (directory / "runtime/active_workflow.json").is_file()
        elif is_custom_spec(spec):
            custom = True
            schema = "custom"
        else:
            reason = f"Workflow {spec!r} is unavailable. Check the original installation."
            if spec == workflow and spec in ("default", "inference"):
                checkpoint = directory / CHECKPOINT
                if checkpoint.is_file() and checkpoint.resolve() == checkpoint:
                    data = json.loads(checkpoint.read_text(encoding="utf-8"))
                    if (
                        isinstance(data, dict)
                        and isinstance(data.get("watchdog_pool_agents"), dict)
                        and isinstance(data.get("checker_pool_agents"), list)
                    ):
                        schema = "legacy"
                        reason = (
                            f"Legacy workflow {spec!r} uses unsupported role pools in {CHECKPOINT}."
                        )
        if not reason and state == WorkflowState.RUNNING and not record.get("remote_ssh_target"):
            observed = WorkflowRunner.observe_workflow_state(
                WorkflowState.RUNNING, record.get("pid"), record.get("process_created_at")
            )
            if observed == WorkflowState.UNKNOWN:
                reason = "Cannot verify the saved host identity."
        if state not in WorkflowState or state == WorkflowState.UNKNOWN:
            reason = f"Unknown saved state {state!r}."
    except READ_ERRORS as error:
        cause = error.__cause__ or error
        reason = f"{CHECKPOINT}: " + " ".join(str(cause).splitlines()[:2])
    return SessionAccess(
        workflow, state, schema, reference_error, reason or reference_error, custom
    )
