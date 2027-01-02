# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Role agents, schemas, subprocess contract checks, and atomic workflow switching for `RsiDefaultWorkflow`."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import sqlite3
import stat
import subprocess
import sys
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING, Any, ClassVar, Literal
from uuid import uuid4

from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from forersi.agent_runtimes import canonical_harness_name
from forersi.agent_runtimes.account_profiles import seed_child_session_oauth_profiles
from forersi.agent_runtimes.authentication import (
    default_effort_for_harness_model,
    default_harness_allocation_model,
)
from forersi.agent_runtimes.tools.tool_mcp import register_agent_tool
from forersi.config import AgentConfig, WorkflowConfig, user_pricing_path
from forersi.reporting import BASELINE_ID
from forersi.sessions.host import HOST_STARTUP_TIMEOUT_SECONDS, detached_session_process_env
from forersi.sessions.manager import stop_session
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    prune_covered_directories,
    read_jsonl_objects,
    remove_directory_tree,
    write_private_text,
)
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes.base_agent import BaseAgent
from forersi.workflow_runtimes.coordinator_agent import (
    BaseCoordinatorAgent,
    SubmissionFileInput,
    TaskSubmissionInput,
    normalize_and_validate_team_allocations,
    operator_intent_file_path,
    record_task_submission_intent,
    resolve_coordinator_task_submission,
)
from forersi.workflow_runtimes.evaluation.report import (
    ExperimentMetricResult,
    MetricTarget,
    contains_private_eval_reference,
    resolve_existing_private_eval_directory,
)
from forersi.workflow_runtimes.exploration_pool import (
    ACTIVE_EXPLORATION_STATUSES,
    EXPLORATION_DB_FILENAME,
    EXPLORATIONS_DIR_NAME,
    SETTLED_EXPLORATION_STATUSES,
    ExplorationItem,
    ExplorationNameInput,
    ExplorationPool,
    ExplorationSubmission,
    validate_and_select_parent_anchors,
)
from forersi.workflow_runtimes.exploration_pool.task import (
    AgentAllocation,
    Task,
    TaskSubmission,
    check_team_backends_ready,
    find_unpriced_budget_models,
    read_task_active_windows,
    write_discovered_landmarks,
)
from forersi.workflow_runtimes.knowledge.resolver import (
    candidate_knowledge_roots,
    resolve_builtin_knowledge_dir,
    resolve_knowledge_specs,
    snapshot_session_knowledge,
)
from forersi.workflow_runtimes.lead_checker_workflow import (
    steer_lead_member_tool,
    submit_lead_checker_task,
)
from forersi.workflow_runtimes.loader import (
    append_workflow_transition_history,
    archive_prior_session_workflow,
    collect_workflow_files,
    copy_workflow_tree,
    detect_active_session_workflow_spec,
    discover_builtin_workflows,
    resolve_local_workflow_directory,
    scan_workflow_file_name,
)
from forersi.workflow_runtimes.monitoring.budget_pacing import (
    ensure_inner_session_attachable,
    write_parent_outer_session_pointer,
)
from forersi.workflow_runtimes.monitoring.session_snapshot import (
    collect_target_accessible_directories,
    resolve_monitored_session_target,
)
from forersi.workflow_runtimes.standards import PRINCIPLES_DIR, resolve_principle_paths
from forersi.workflow_runtimes.types import RequiredText, WorkflowState
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner
from forersi.workflow_runtimes.workgroup import Workgroup
from forersi.workflow_runtimes.workspaces.provisioning import same_directory

from .checkpoint import DEFAULT_OUTER_WAKE_EVENTS, MIN_OUTER_WAKE_EVENTS, FirstLapHypothesis

if TYPE_CHECKING:
    from .workflow import RsiDefaultWorkflow

type SupervisionAction = Literal["observe", "retire_candidate", "promote_candidate", "finish"]
type RsiRejectionKind = Literal["premise_or_bloat", "local_defect"]

RSI_CHECKER_TURN_TIMEOUT_SECONDS = 1800.0
RSI_CHECKER_SOFT_WRAPUP_RATIO = 0.75

__all__ = [
    "RSI_CHECKER_SOFT_WRAPUP_RATIO",
    "RSI_CHECKER_TURN_TIMEOUT_SECONDS",
    "CheckerAgent",
    "CoordinatorAgent",
    "InnerRoleAllocation",
    "ReadonlyReviewSnapshot",
    "RsiRejectionKind",
    "SupervisionAction",
    "SupervisionTurnDecision",
    "SupervisorAgent",
    "WorkflowCheckDecision",
    "WorkflowSwitchResult",
    "allocate_workflow_candidate",
    "build_rollback_chain",
    "cleanup_readonly_review_snapshot",
    "commit_supervision_turn",
    "is_disallowed_inner_workflow_class",
    "is_disallowed_inner_workflow_name",
    "is_outer_workflows_knowledge_spec",
    "normalize_candidate_id",
    "observe_inner_session_state",
    "pause_inner_session",
    "provision_readonly_review_snapshot",
    "read_inner_previous_workflow_dir",
    "read_inner_workflow_dir",
    "resolve_inner_builtin_fallback",
    "run_detached_inner_cli",
    "same_workflow_dir",
    "same_workflow_target",
    "snapshot_inner_non_baseline_ids",
    "stage_managed_inner_session_files",
    "supervisor_principle_file_paths",
    "switch_inner_session_workflow_atomic",
    "validate_candidate_workflow_directory",
    "validate_non_recursive_inner_session",
    "validate_workflow_check",
]

_ACTIVE_WORKFLOW_FILE = "active_workflow.json"
_DISALLOWED_INNER_WORKFLOW_NAMES: frozenset[str] = frozenset({"rsi-default"})
_CANDIDATE_CONTRACT_TIMEOUT_SECONDS = 45.0

_VERIFY_CANDIDATE_CONTRACTS_SCRIPT = """
import json
import sys
from pathlib import Path

from forersi.workflow_runtimes import loader
from forersi.workflow_runtimes.workflow_check import verify_workflow_contracts
from forersi.workflows.rsi.default.workflow import RsiDefaultWorkflow

cand_dir = Path(sys.argv[1]).resolve()
require_task_layer = sys.argv[2] == "1"
check_contracts = sys.argv[3] == "1"


def _cleanup_dynamic_modules() -> None:
    prefix = loader.DYNAMIC_WORKFLOW_PACKAGE_PREFIX
    for key in [k for k in list(sys.modules) if k.startswith(prefix)]:
        sys.modules.pop(key, None)


try:
    loaded_cls = None
    try:
        loaded_cls = loader.load_workflow_class_from_directory(cand_dir)
    except Exception as error:
        print(json.dumps({"stage": "import", "error": str(error)}))
        raise SystemExit(1)

    wf_name = str(getattr(loaded_cls, "workflow_name", "") or "").strip()
    if require_task_layer:
        low = wf_name.lower()
        if (
            low == "rsi-default"
            or low.startswith("sidecar-")
            or issubclass(loaded_cls, RsiDefaultWorkflow)
        ):
            print(
                json.dumps(
                    {
                        "stage": "layer",
                        "error": f"must be a Task-layer workflow, never `{wf_name}`.",
                    }
                )
            )
            raise SystemExit(1)
    _cleanup_dynamic_modules()

    if check_contracts:
        try:
            bundle = verify_workflow_contracts(cand_dir)
        except Exception as error:
            print(json.dumps({"stage": "import", "error": str(error)}))
            raise SystemExit(1)
        if bundle.violations:
            print(
                json.dumps(
                    {
                        "stage": "contracts",
                        "violations": list(bundle.violations),
                    }
                )
            )
            raise SystemExit(1)
finally:
    _cleanup_dynamic_modules()
"""


@dataclass(frozen=True, slots=True)
class WorkflowSwitchResult:
    """Outcome of one atomic inner-workflow switch or rollback attempt."""

    ok: bool
    active_target: str | None
    rolled_back: bool = False
    rollback_target: str | None = None
    error: str = ""
    switched_at_elapsed: float | None = None
    pre_switch_node_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ReadonlyReviewSnapshot:
    """Immutable read-only directory snapshot provisioned for one blind `Checker` turn."""

    root_dir: Path
    candidate_dir: Path | None
    baseline_dir: Path | None
    operator_intent_path: Path | None


def is_disallowed_inner_workflow_name(name: str) -> bool:
    """Return `True` when `name` targets Layer-2 `rsi-default` or a sidecar."""
    cleaned = name.strip().lower()
    return cleaned in _DISALLOWED_INNER_WORKFLOW_NAMES or cleaned.startswith("sidecar-")


def is_disallowed_inner_workflow_class(workflow_cls: type[object]) -> bool:
    """Return `True` when `workflow_cls` is not a valid Layer-1 Task workflow target."""
    from .workflow import RsiDefaultWorkflow

    wf_name = str(getattr(workflow_cls, "workflow_name", "") or "").strip()
    return is_disallowed_inner_workflow_name(wf_name) or issubclass(
        workflow_cls, RsiDefaultWorkflow
    )


def normalize_candidate_id(raw: str | None) -> str | None:
    """Normalize an optional candidate exploration ID, stripping whitespace and leading `#`."""
    cleaned = (raw or "").strip().lstrip("#").strip()
    return cleaned or None


def same_workflow_dir(left: str | Path | None, right: str | Path | None) -> bool:
    """Return `True` when two workflow directory paths refer to the same directory across OS/symlinks."""
    if left is None or right is None:
        return False
    left_text, right_text = str(left).strip(), str(right).strip()
    if not left_text or not right_text:
        return False
    left_path = Path(left_text).expanduser()
    right_path = Path(right_text).expanduser()
    with suppress(OSError, ValueError):
        left_res = left_path.resolve()
        right_res = right_path.resolve()
        if os.path.normcase(str(left_res)) == os.path.normcase(str(right_res)):
            return True
        return same_directory(left_res, right_res)
    return os.path.normcase(left_text) == os.path.normcase(right_text)


def same_workflow_target(left: str | Path | None, right: str | Path | None) -> bool:
    """Return `True` when two workflow targets (built-in names or local directories) are equivalent."""
    if left is None or right is None:
        return False
    left_norm = _normalize_workflow_target(left)
    right_norm = _normalize_workflow_target(right)
    if not left_norm or not right_norm:
        return False
    builtins = discover_builtin_workflows()
    if left_norm in builtins or right_norm in builtins:
        return left_norm == right_norm
    return same_workflow_dir(left_norm, right_norm)


def _contract_subprocess_env() -> dict[str, str]:
    """Build subprocess env prepending this worktree's `forersi` source root onto `PYTHONPATH`."""
    env = dict(detached_session_process_env() or os.environ)
    src_root = Path(__file__).resolve().parents[4]
    if (src_root / "forersi").is_dir():
        src_str = str(src_root)
        existing = env.get("PYTHONPATH", "")
        parts = [p for p in existing.split(os.pathsep) if p] if existing else []
        if not any(os.path.normcase(p) == os.path.normcase(src_str) for p in parts):
            env["PYTHONPATH"] = os.pathsep.join([src_str, *parts])
    return env


def _run_candidate_contract_subprocess(
    cand_dir: Path,
    *,
    label: str,
    require_task_layer: bool = True,
    check_contracts: bool = True,
    timeout_seconds: float = _CANDIDATE_CONTRACT_TIMEOUT_SECONDS,
) -> None:
    """Run `verify_workflow_contracts` in an isolated Python subprocess without polluting `sys.modules`."""
    resolved = cand_dir.expanduser().resolve()
    try:
        proc = subprocess.run(
            [
                sys.executable,
                "-B",
                "-c",
                _VERIFY_CANDIDATE_CONTRACTS_SCRIPT,
                str(resolved),
                "1" if require_task_layer else "0",
                "1" if check_contracts else "0",
            ],
            env=_contract_subprocess_env(),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout_seconds,
            check=False,
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
    except subprocess.TimeoutExpired as error:
        raise ToolError(
            f"{label} contract validation timed out after {timeout_seconds:g}s in isolated subprocess."
        ) from error
    except OSError as error:
        raise ToolError(
            f"{label} failed to start isolated validation subprocess: {error}"
        ) from error

    if proc.returncode == 0:
        return

    detail = (proc.stderr or proc.stdout or "").strip()
    for line in reversed((proc.stdout or "").splitlines()):
        with suppress(json.JSONDecodeError, TypeError, ValueError):
            payload = json.loads(line)
            if isinstance(payload, dict) and "stage" in payload:
                stage = str(payload["stage"])
                if stage == "import":
                    raise ToolError(f"{label} failed syntax/import load: {payload.get('error')}")
                if stage == "layer":
                    raise ToolError(f"{label} {payload.get('error')}")
                if stage == "contracts":
                    violations = payload.get("violations")
                    raise ToolError(f"{label} failed workflow contract checks: {violations!r}")
                raise ToolError(
                    f"{label} failed validation ({stage}): {payload.get('error') or detail}"
                )
    raise ToolError(
        f"{label} failed syntax/import load: {detail or f'exit code {proc.returncode}'}"
    )


def validate_candidate_workflow_directory(cand_dir: Path, *, label: str) -> None:
    """Validate candidate directory via `verify_workflow_contracts(cand_dir)` in an isolated subprocess."""
    _run_candidate_contract_subprocess(
        cand_dir,
        label=label,
        require_task_layer=True,
        check_contracts=True,
    )


def _reject_disallowed_inner_workflow_spec(spec: str, *, field_name: str) -> None:
    if is_disallowed_inner_workflow_name(spec):
        raise ToolError(f"`{field_name}` must be a Task-layer workflow, never `{spec}`.")
    candidate_path = Path(spec).expanduser()
    if (
        candidate_path.is_dir()
        and (workflow_py := candidate_path.resolve() / "workflow.py").is_file()
    ):
        scanned_name = scan_workflow_file_name(workflow_py)
        if scanned_name and is_disallowed_inner_workflow_name(scanned_name):
            raise ToolError(
                f"`{field_name}` must be a Task-layer workflow, never `{scanned_name}`."
            )
        try:
            _run_candidate_contract_subprocess(
                candidate_path.resolve(),
                label=f"`{field_name}`",
                require_task_layer=True,
                check_contracts=False,
            )
        except ToolError as error:
            if "must be a Task-layer workflow" in str(error):
                raise


class InnerRoleAllocation(BaseModel):
    """Structured inner Task-layer role entry avoiding free-key JSON maps under MCP schemas."""

    model_config = ConfigDict(extra="forbid")
    role: Literal["Explorer", "Experimenter", "Checker", "Watchdog", "Knowledge"]
    allocations: list[AgentAllocation] = Field(min_length=1)


class SupervisionTurnDecision(BaseModel):
    """Single-turn supervision settlement: observe, retire, promote, or finish."""

    model_config = ConfigDict(extra="forbid")
    tool_name: ClassVar[str] = "submit_supervision_turn"
    action: SupervisionAction
    active_inner_session: str | None = None
    candidate_id: str | None = None
    observing_candidate_id: str | None = None
    analysis_summary: str | None = None
    experiment_summary: str | None = None
    measurements: list[ExperimentMetricResult] = Field(default_factory=list)
    confirmed_stop_condition: str | None = None
    finalize_session: bool = False
    continue_immediately: bool = False
    wake_after_inner_events: int = Field(
        default=DEFAULT_OUTER_WAKE_EVENTS,
        ge=MIN_OUTER_WAKE_EVENTS,
        description="Number of clean settled post-switch inner nodes born under `vN/` before waking Supervisor.",
    )
    first_lap_hypothesis: FirstLapHypothesis | None = None


class WorkflowCheckDecision(BaseModel):
    """Zero-history read-only blind `Checker` verdict comparing candidate against clean `v0`."""

    model_config = ConfigDict(extra="forbid")
    tool_name: ClassVar[str] = "submit_workflow_check"
    inspected_files: list[str] = Field(min_length=1)
    approved: bool
    rejection_kind: RsiRejectionKind | None = None
    reason: RequiredText
    followup_notes: list[str] = Field(default_factory=list)
    confirmed_stop_condition: str | None = None


class CoordinatorAgent(BaseCoordinatorAgent):
    """Entry `Coordinator` publishing combined outer + inner task declarations."""

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: RsiDefaultWorkflow,
    ) -> None:
        super().__init__(
            agent_name,
            workgroup,
            agent_config,
            workflow=workflow,
            coordinator_tools=(self.submit_task, self.steer_supervisor),
        )

    async def submit_task(
        self,
        task_submission: TaskSubmissionInput = None,
        submission_file: SubmissionFileInput = None,
        *,
        attach_inner_session: str | None = None,
        inner_workflow: str | None = None,
        inner_roles: list[InnerRoleAllocation] | None = None,
        inner_task_file: str | None = None,
        auto_launch_inner_session: bool | None = None,
        workflow: RsiDefaultWorkflow,
    ) -> dict[str, object]:
        """Submit or revise the combined outer + managed inner task declaration."""
        clean_wf = inner_workflow.strip() if inner_workflow and inner_workflow.strip() else None
        if clean_wf is not None:
            _reject_disallowed_inner_workflow_spec(clean_wf, field_name="inner_workflow")
        clean_inner_task_file = (
            inner_task_file.strip() if inner_task_file and inner_task_file.strip() else None
        )
        if inner_roles and clean_inner_task_file is not None:
            raise ToolError(
                "`inner_roles` cannot be combined with `inner_task_file` in `submit_task`: "
                "`inner_roles` pre-builds `<inner>/runtime/task/revision_1.json` directly from "
                "`task_submission` for 0-token launch (which would bypass `inner_task_file`), "
                "whereas `inner_task_file` is parsed by the inner session's own Coordinator. "
                "Omit `inner_task_file` to pre-stage `inner_roles` at 0 tokens, or omit "
                "`inner_roles` so the inner Coordinator parses `inner_task_file` directly."
            )
        raw_attach = (
            attach_inner_session.strip()
            if attach_inner_session and attach_inner_session.strip()
            else (workflow.config.attach_inner or "").strip()
        )
        attached_inner_dir: Path | None = None
        if raw_attach:
            attached_inner_dir, _ = await validate_non_recursive_inner_session(
                workflow, raw_attach, require_existing_record=True
            )
            if attached_inner_dir.resolve() in workflow.reference_session_directories():
                raise ToolError(
                    f"Cannot attach read-only `--reference` session `{raw_attach}` as managed inner."
                )
            try:
                ensure_inner_session_attachable(attached_inner_dir, workflow.session_directory)
            except ValueError as error:
                raise ToolError(str(error)) from error
        parsed = resolve_coordinator_task_submission(
            task_submission, submission_file, session_directory=workflow.session_directory
        )
        normalized_roles: dict[str, list[dict[str, object]]] = {}
        if inner_roles:
            role_map: dict[str, list[AgentAllocation]] = {}
            for raw_entry in inner_roles:
                entry = (
                    raw_entry
                    if isinstance(raw_entry, InnerRoleAllocation)
                    else InnerRoleAllocation.model_validate(raw_entry)
                )
                role_map[entry.role] = list(entry.allocations)
            inner_watchdog = [
                alloc
                for alloc in role_map.get("Watchdog", ())
                if alloc.quota == "unlimited" or (isinstance(alloc.quota, int) and alloc.quota > 0)
            ]
            has_outer_watchdog = any(
                alloc.quota == "unlimited" or (isinstance(alloc.quota, int) and alloc.quota > 0)
                for alloc in parsed.agent_team.roles.get("Watchdog", ())
            )
            if inner_watchdog and not has_outer_watchdog:
                updated_outer_roles = dict(parsed.agent_team.roles)
                updated_outer_roles["Watchdog"] = inner_watchdog
                parsed = parsed.model_copy(
                    update={
                        "agent_team": parsed.agent_team.model_copy(
                            update={"roles": updated_outer_roles}
                        )
                    }
                )
            _, scrubbed = await _validate_inner_submission(
                workflow,
                parsed.model_copy(
                    update={"agent_team": parsed.agent_team.model_copy(update={"roles": role_map})}
                ),
            )
            normalized_roles = {
                role: [alloc.model_dump(mode="json") for alloc in allocs]
                for role, allocs in scrubbed.items()
            }
        ckpt = workflow.checkpoint
        prev_staged = (
            ckpt.staged_inner_session,
            ckpt.staged_inner_workflow,
            dict(ckpt.staged_inner_roles),
            ckpt.staged_inner_task_file,
            ckpt.auto_launch_inner_session,
        )
        if attached_inner_dir is not None:
            ckpt.staged_inner_session = str(attached_inner_dir)
        if clean_wf is not None:
            ckpt.staged_inner_workflow = clean_wf
        if normalized_roles:
            ckpt.staged_inner_roles = normalized_roles
            ckpt.staged_inner_task_file = None
        if clean_inner_task_file is not None:
            ckpt.staged_inner_task_file = clean_inner_task_file
            ckpt.staged_inner_roles = {}
        if auto_launch_inner_session is not None:
            ckpt.auto_launch_inner_session = bool(auto_launch_inner_session)
        try:
            result = await submit_lead_checker_task(
                parsed,
                None,
                workflow=workflow,
                role_guidance="Allocate `Supervisor` and `Checker` >= 1.",
            )
        except BaseException:
            (
                ckpt.staged_inner_session,
                ckpt.staged_inner_workflow,
                ckpt.staged_inner_roles,
                ckpt.staged_inner_task_file,
                ckpt.auto_launch_inner_session,
            ) = prev_staged
            raise
        workflow.save_checkpoint()
        for existing_inner in workflow.list_existing_managed_inner_directories():
            with suppress(OSError, ValueError):
                workflow.clear_coupled_inner_local_budgets(existing_inner)
        workflow.sync_outer_operator_intent_to_inner()
        return dict(result)

    async def steer_supervisor(
        self,
        note: RequiredText,
        interpreted_intent: str | None = None,
        expanded_checks: list[str] | None = None,
        *,
        workflow: RsiDefaultWorkflow,
    ) -> dict[str, str]:
        """Deliver an operator steering note to `Supervisor`."""
        return await steer_lead_member_tool(
            note,
            interpreted_intent=interpreted_intent,
            expanded_checks=expanded_checks,
            workflow=workflow,
        )


class SupervisorAgent(BaseAgent):
    """Workflow-layer `Supervisor` diagnosing inner runs and evolving immutable workflow directories."""

    role_name = "Supervisor"
    activity_kind = "supervising"
    enables_knowledge_search = True
    step_models = (SupervisionTurnDecision,)

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: RsiDefaultWorkflow,
    ) -> None:
        self.workflow = workflow
        self.active_candidate_id: str | None = None
        self.awaiting_blind_check = False
        self.blind_check_candidate_id: str | None = None
        tools = [
            register_agent_tool(self.prepare_managed_inner_session),
            register_agent_tool(self.attach_inner_session),
            register_agent_tool(self.create_workflow_candidate),
            register_agent_tool(self.switch_inner_workflow),
            register_agent_tool(self.record_upstream_issue),
        ]
        super().__init__(agent_name, workgroup, agent_config, workflow=workflow, tools=tools)
        self.refresh_system_prompt()

    def extra_system_prompt_context(self) -> dict[str, object]:
        return {
            "principle_paths": supervisor_principle_file_paths(),
            "upstream_issues_path": self.workflow.upstream_issues_path(),
        }

    def active_usage_node_ids(self) -> tuple[str, ...]:
        if self.awaiting_blind_check and self.blind_check_candidate_id:
            return (self.blind_check_candidate_id,)
        if self.active_candidate_id:
            with suppress(FileNotFoundError, OSError, sqlite3.Error, ValueError):
                item = self.workflow.exploration_pool.get(self.active_candidate_id)
                if item.status not in ACTIVE_EXPLORATION_STATUSES or item.branch_stop_reason:
                    self.active_candidate_id = None
                    return ()
            return (self.active_candidate_id,)
        return ()

    def has_inflight_external_wait(self) -> bool:
        return self.awaiting_blind_check or self.workflow.has_live_running_inner_session()

    async def prepare_managed_inner_session(
        self,
        target_inner_session: str,
        *,
        candidate_id: str | None = None,
        inner_task_file: str | None = None,
        submission_file: SubmissionFileInput = None,
    ) -> dict[str, object]:
        """Pre-stage `<inner>` with `parent_outer_session.json`, delegated budgets, and single-Watchdog defaults."""
        cfg = self.agent_runtime.agent_config
        return await stage_managed_inner_session_files(
            self.workflow,
            target_inner_session,
            candidate_id=candidate_id or self.active_candidate_id,
            inner_task_file=inner_task_file,
            submission_file=submission_file,
            fallback_cfg=cfg,
        )

    async def attach_inner_session(
        self, target_inner_session: str, *, candidate_id: str | None = None, managed: bool = True
    ) -> dict[str, object]:
        """Validate and bind a non-recursive inner Task-layer session."""
        inner_dir, inner_wf_name = await validate_non_recursive_inner_session(
            self.workflow, target_inner_session, require_existing_record=True
        )
        cleaned = target_inner_session.strip()
        if managed:
            try:
                ensure_inner_session_attachable(inner_dir, self.workflow.session_directory)
                self.workflow.register_managed_inner_session(cleaned, make_active=True)
            except ValueError as error:
                raise ToolError(str(error)) from error
        else:
            self.workflow.checkpoint.active_inner_session = cleaned
        if cid := (candidate_id or self.active_candidate_id or "").strip().lstrip("#"):
            self.workflow.record_candidate_inner_session(cid, cleaned, register_managed=managed)
        if managed:
            self.workflow.reanchor_operator_pause_for_attached_inner()
        self.workflow.save_checkpoint()
        return {
            "attached_inner_session": inner_dir.name,
            "session_directory": str(inner_dir),
            "workflow_name": inner_wf_name,
        }

    async def create_workflow_candidate(
        self,
        name: ExplorationNameInput,
        description: str,
        source_workflow: str | None = None,
        parent_exploration_ids: list[str] | None = None,
        primary_parent_id: str | None = None,
        target_inner_session: str | None = None,
        target_metrics: list[MetricTarget] | None = None,
        measurements: list[ExperimentMetricResult] | None = None,
    ) -> dict[str, object]:
        """Allocate `#0` (`v0`) baseline or a new immutable workflow directory under `workspaces/<id>/`."""
        result = await allocate_workflow_candidate(
            self.workflow,
            name=name,
            description=description,
            source_workflow=source_workflow,
            parent_exploration_ids=parent_exploration_ids,
            primary_parent_id=primary_parent_id,
            target_inner_session=target_inner_session,
            target_metrics=target_metrics,
            measurements=measurements,
            workgroup_name=self.workgroup.workgroup_name,
            actor_name=self.agent_name,
            actor_model=self.agent_runtime.agent_config.model,
        )
        self.active_candidate_id = (
            str(result["candidate_id"])
            if str(result.get("status") or "") in ACTIVE_EXPLORATION_STATUSES
            else None
        )
        return result

    async def switch_inner_workflow(
        self,
        candidate_id: str,
        target_inner_session: str | None = None,
        target_mechanism: str = "",
        expected_observable_delta: str = "",
        falsification_signal: str = "",
    ) -> dict[str, object]:
        """Validate candidate via `verify_workflow_contracts` and atomically switch `<inner>` (`0` restores `v0`)."""
        cid = candidate_id.strip().lstrip("#")
        try:
            item = self.workflow.exploration_pool.get(cid)
        except FileNotFoundError as error:
            raise ToolError(f"Candidate `#{cid}` not found in exploration pool.") from error
        if not item.code_workspace_path or not Path(item.code_workspace_path).is_dir():
            raise ToolError(f"Candidate `#{cid}` has no workflow directory on disk.")
        cand_dir = Path(item.code_workspace_path).resolve()
        await asyncio.to_thread(
            validate_candidate_workflow_directory, cand_dir, label=f"Candidate `#{cid}`"
        )
        inner_ref = (
            target_inner_session or self.workflow.checkpoint.active_inner_session or ""
        ).strip()
        if not inner_ref:
            raise ToolError("Specify `target_inner_session` or bind `active_inner_session` first.")
        inner_dir, _ = await validate_non_recursive_inner_session(self.workflow, inner_ref)
        try:
            ensure_inner_session_attachable(inner_dir, self.workflow.session_directory)
        except ValueError as error:
            raise ToolError(str(error)) from error
        base_dir = self.workflow.baseline_workspace_path()
        live_dir = await asyncio.to_thread(read_inner_workflow_dir, inner_dir)
        persisted_prev = await asyncio.to_thread(read_inner_previous_workflow_dir, inner_dir)
        prev_dir: str | None = None
        for raw_prev in (live_dir, persisted_prev, base_dir):
            if raw_prev is not None and not same_workflow_dir(raw_prev, cand_dir):
                prev_dir = str(Path(raw_prev).expanduser().resolve())
                break
        rollback_chain = await asyncio.to_thread(
            build_rollback_chain,
            inner_dir,
            disallowed_target=cand_dir,
            previous_hints=(prev_dir,),
            baseline_dir=base_dir,
            builtin_fallback=resolve_inner_builtin_fallback(self.workflow, inner_dir),
        )
        switch_res = await switch_inner_session_workflow_atomic(
            inner_dir,
            target_workflow=cand_dir,
            rollback_chain=rollback_chain,
            previous_workflow_dir=Path(prev_dir) if prev_dir else None,
            action="rollback" if cid == BASELINE_ID else "switch",
        )
        if not switch_res.ok:
            if switch_res.rolled_back:
                await self._reconcile_checkpoint_after_switch_rollback(
                    inner_dir=inner_dir,
                    restored_target=switch_res.active_target,
                    baseline_dir=base_dir,
                    fallback_switched_at_elapsed=switch_res.switched_at_elapsed,
                    fallback_pre_switch_node_ids=switch_res.pre_switch_node_ids,
                )
            raise ToolError(f"Switch to `{cand_dir}` failed: {switch_res.error}")
        self.workflow.register_managed_inner_session(inner_ref, make_active=True)
        self.workflow.record_candidate_inner_session(cid, inner_ref, register_managed=True)
        elapsed = (
            round(max(0.0, float(switch_res.switched_at_elapsed)), 3)
            if switch_res.switched_at_elapsed is not None
            else 0.0
        )
        pre_switch_ids = list(switch_res.pre_switch_node_ids) if cid != BASELINE_ID else []
        if cid == BASELINE_ID:
            self.workflow.checkpoint.observing_candidate_id = None
            self.workflow.checkpoint.first_lap_hypothesis = None
        else:
            hyp = FirstLapHypothesis(
                switched_workflow_dir=str(cand_dir),
                previous_workflow_dir=prev_dir,
                target_mechanism=target_mechanism.strip() or item.name,
                expected_observable_delta=expected_observable_delta.strip()
                or (item.description or "")[:240],
                falsification_signal=falsification_signal.strip()
                or "Expected behavioral delta absent in inner trajectories.",
                switched_at_elapsed=elapsed,
                pre_switch_node_ids=pre_switch_ids,
                reviewed_sample_ids=[],
            )
            self.workflow.checkpoint.observing_candidate_id = cid
            self.workflow.checkpoint.first_lap_hypothesis = hyp
        self.workflow.save_checkpoint()
        return {
            "switched_inner_session": inner_dir.name,
            "candidate_id": cid,
            "candidate_dir": str(cand_dir),
            "rolled_back_to_v0": cid == BASELINE_ID,
            "switched_at_elapsed_seconds": elapsed,
        }

    async def _reconcile_checkpoint_after_switch_rollback(
        self,
        *,
        inner_dir: Path,
        restored_target: str | None,
        baseline_dir: Path | None,
        fallback_switched_at_elapsed: float | None = None,
        fallback_pre_switch_node_ids: Sequence[str] = (),
    ) -> None:
        """Align `observing_candidate_id` / `first_lap_hypothesis` off-loop while preserving prior windows."""
        ckpt = self.workflow.checkpoint
        hyp = ckpt.first_lap_hypothesis
        if hyp is None and ckpt.observing_candidate_id is None:
            return
        if (
            hyp is not None
            and restored_target is not None
            and same_workflow_target(restored_target, hyp.switched_workflow_dir)
        ):
            return

        def _resolve_rollback_candidate() -> tuple[str | None, str | None, float | None, list[str]]:
            matched_id: str | None = None
            matched_dir: str | None = None
            if (
                restored_target is not None
                and restored_target not in discover_builtin_workflows()
                and not same_workflow_dir(restored_target, baseline_dir)
            ):
                with suppress(OSError, sqlite3.Error, ValueError):
                    for item in self.workflow.exploration_pool.list():
                        if (
                            item.exploration_id
                            and item.exploration_id != BASELINE_ID
                            and item.status in ACTIVE_EXPLORATION_STATUSES
                            and item.code_workspace_path
                            and same_workflow_dir(item.code_workspace_path, restored_target)
                        ):
                            matched_id = item.exploration_id
                            matched_dir = str(Path(item.code_workspace_path).resolve())
                            break
            if matched_id is None or matched_dir is None:
                return None, None, None, []

            prior_window = _recover_prior_candidate_window(inner_dir, matched_dir)
            if prior_window is not None:
                return matched_id, matched_dir, prior_window[0], prior_window[1]

            if fallback_switched_at_elapsed is not None:
                resolved_elapsed = round(max(0.0, float(fallback_switched_at_elapsed)), 3)
                resolved_pre_ids = list(fallback_pre_switch_node_ids)
            else:
                elapsed_val, _ = read_task_active_windows(inner_dir)
                resolved_elapsed = round(max(0.0, float(elapsed_val or 0.0)), 3)
                resolved_pre_ids = snapshot_inner_non_baseline_ids(inner_dir)
            return matched_id, matched_dir, resolved_elapsed, resolved_pre_ids

        (
            matched_candidate_id,
            matched_candidate_dir,
            resolved_elapsed,
            resolved_pre_ids,
        ) = await asyncio.to_thread(_resolve_rollback_candidate)
        if matched_candidate_id is not None and matched_candidate_dir is not None:
            ckpt.observing_candidate_id = matched_candidate_id
            ckpt.first_lap_hypothesis = FirstLapHypothesis(
                switched_workflow_dir=matched_candidate_dir,
                previous_workflow_dir=str(baseline_dir) if baseline_dir else None,
                target_mechanism=hyp.target_mechanism if hyp else "",
                expected_observable_delta=hyp.expected_observable_delta if hyp else "",
                falsification_signal=hyp.falsification_signal if hyp else "",
                switched_at_elapsed=resolved_elapsed or 0.0,
                pre_switch_node_ids=resolved_pre_ids,
                reviewed_sample_ids=[],
            )
        else:
            ckpt.observing_candidate_id = None
            ckpt.first_lap_hypothesis = None
        await asyncio.to_thread(self.workflow.save_checkpoint)

    async def record_upstream_issue(
        self, location: RequiredText, summary: RequiredText, evidence_path: str = ""
    ) -> dict[str, str]:
        """Log a verified platform/runtime bug into plain Markdown `<session>/upstream_issues.md`."""
        return {
            "upstream_issues_path": str(
                await asyncio.to_thread(
                    self.workflow.record_upstream_issue,
                    location,
                    summary,
                    evidence_path=evidence_path,
                )
            ),
            "recorded": "true",
        }


def snapshot_inner_non_baseline_ids(inner_dir: Path | None) -> list[str]:
    """Return sorted non-baseline exploration IDs currently present in `inner_dir`."""
    if (
        inner_dir is None
        or not (inner_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME).is_file()
    ):
        return []
    with suppress(OSError, sqlite3.Error, ValueError):
        return sorted(
            it.exploration_id
            for it in ExplorationPool(inner_dir, read_only=True).list()
            if it.exploration_id and it.exploration_id != BASELINE_ID
        )
    return []


def _parse_history_elapsed(entry: Mapping[str, object]) -> float | None:
    raw = entry.get("switched_at_elapsed_seconds")
    if isinstance(raw, int | float) and not isinstance(raw, bool) and raw >= 0:
        return round(float(raw), 3)
    return None


def _recover_prior_candidate_window(
    inner_dir: Path,
    candidate_dir: str,
) -> tuple[float, list[str]] | None:
    """Recover `(switched_at_elapsed, pre_switch_node_ids)` for a previously active candidate.

    Skips only zero-elapsed aborted-launch pairs (`sequence is None` rollback immediately paired
    with the preceding `switch` to the same target at the same elapsed clock). Any real runtime
    transition (`sequence is not None` or advanced elapsed clock) is a hard window boundary.
    """
    history_path = (
        WorkflowRunner.runtime_directory(inner_dir) / "workflow_archive" / "history.jsonl"
    )
    entries = read_jsonl_objects(history_path)
    prior_elapsed: float | None = None
    # Pending `(action, failed_target, restored_target, rollback_elapsed)` awaiting its matching
    # immediately-preceding aborted `switch` entry at the exact same elapsed clock.
    pending_abort: tuple[str, str, str, float] | None = None
    for entry in reversed(entries):
        action = str(entry.get("action") or "").strip().lower()
        prev_spec = str(entry.get("previous_workflow_spec") or "").strip()
        next_dir = str(entry.get("next_workflow_dir") or "").strip()
        seq = entry.get("sequence")
        entry_elapsed = _parse_history_elapsed(entry)

        if pending_abort is not None:
            abort_action, failed_target, restored_target, abort_elapsed = pending_abort
            if (
                action == "switch"
                and next_dir
                and same_workflow_target(next_dir, failed_target)
                and entry_elapsed is not None
                and abs(entry_elapsed - abort_elapsed) <= 1e-6
            ):
                pending_abort = None
                continue
            # Elapsed advanced or no matching aborted switch: the rollback itself is a hard boundary.
            if abort_action == "rollback" and same_workflow_dir(restored_target, candidate_dir):
                prior_elapsed = abort_elapsed
            pending_abort = None
            break

        if seq is None and action in ("rollback", "rollback_failed"):
            if prev_spec and entry_elapsed is not None:
                pending_abort = (action, prev_spec, next_dir, entry_elapsed)
                continue
            if action == "rollback" and same_workflow_dir(next_dir, candidate_dir):
                prior_elapsed = entry_elapsed
            break

        # Real transition (`sequence is not None` or non-rollback entry): hard window boundary.
        if next_dir and same_workflow_dir(next_dir, candidate_dir):
            prior_elapsed = entry_elapsed
        break

    if pending_abort is not None:
        abort_action, _, restored_target, abort_elapsed = pending_abort
        if abort_action == "rollback" and same_workflow_dir(restored_target, candidate_dir):
            prior_elapsed = abort_elapsed

    if prior_elapsed is None:
        return None
    pre_ids: list[str] = []
    if (inner_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME).is_file():
        with suppress(OSError, sqlite3.Error, ValueError):
            pre_ids = sorted(
                it.exploration_id
                for it in ExplorationPool(inner_dir, read_only=True).list()
                if it.exploration_id
                and it.exploration_id != BASELINE_ID
                and (it.started_at_seconds is None or float(it.started_at_seconds) < prior_elapsed)
            )
    return prior_elapsed, pre_ids


class CheckerAgent(BaseAgent):
    """Fresh zero-history read-only blind `Checker` reviewing isolated candidate snapshots."""

    role_name = "Checker"
    writable = False
    read_only_subagents = True
    mounts_session_skills = False
    mounts_session_knowledge = False
    allows_team_messaging = False
    turn_timeout_seconds = RSI_CHECKER_TURN_TIMEOUT_SECONDS
    turn_timeout_retry_limit = 0
    turn_soft_wrapup_ratio = RSI_CHECKER_SOFT_WRAPUP_RATIO
    activity_kind = "reviewing"
    step_models = (WorkflowCheckDecision,)

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: RsiDefaultWorkflow,
    ) -> None:
        self.workflow = workflow
        self.active_candidate_id: str | None = None
        self.active_review_snapshot_dir: Path | None = None
        super().__init__(agent_name, workgroup, agent_config, workflow=workflow)
        self.system_prompt = merge_prompts(
            [
                workflow.render_role_prompt("common/system.j2", {"role_name": self.role_name}),
                workflow.render_role_prompt("checker/system.j2", {"role_name": self.role_name}),
            ]
        )

    def active_usage_node_ids(self) -> tuple[str, ...]:
        return (self.active_candidate_id,) if self.active_candidate_id else ()

    def extra_accessible_directories(self) -> tuple[Path, ...]:
        """Expose only the isolated read-only snapshot, review metadata, and private-eval-stripped inner dirs."""
        dirs: list[Path] = []
        if self.active_review_snapshot_dir is not None and self.active_review_snapshot_dir.is_dir():
            dirs.append(self.active_review_snapshot_dir.resolve())
        for safe_sub in (
            self.workflow.workflow_runtime_directory / "checker_claims",
            self.workflow.session_directory / WorkflowConfig.RUNTIME_DIR_NAME / "task",
        ):
            if safe_sub.is_dir():
                dirs.append(safe_sub.resolve())
        for principle_path in resolve_principle_paths(("code_review", "code_style")):
            if principle_path.parent.is_dir():
                dirs.append(principle_path.parent.resolve())
        if self.workflow.cache_directory.is_dir():
            dirs.append(self.workflow.cache_directory.expanduser().resolve())
        for inner_dir in self.workflow.list_existing_managed_inner_directories(
            exclude_references=False
        ):
            dirs.extend(
                collect_target_accessible_directories(
                    inner_dir,
                    exclude_private_eval=True,
                )
            )
        for reference in self.workflow.reference_sessions:
            dirs.extend(
                collect_target_accessible_directories(
                    reference.directory,
                    exclude_private_eval=True,
                )
            )
        if not dirs:
            dirs.append(self.workflow.workflow_runtime_directory.resolve())
        return prune_covered_directories(dirs)

    def build_soft_timeout_wrapup_message(
        self,
        *,
        step: str,
        elapsed_seconds: float,
        timeout_seconds: float,
    ) -> str | None:
        """Compose a direct wrap-up notice near the hard blind-review wall-clock limit."""
        _ = step
        remaining = max(0, round(timeout_seconds - elapsed_seconds))
        elapsed_int = max(0, round(elapsed_seconds))
        timeout_int = max(1, round(timeout_seconds))
        cid = self.active_candidate_id
        target_clause = f" for workflow candidate #{cid}" if cid else ""
        return (
            f"You have ~{remaining}s left ({elapsed_int}s/{timeout_int}s used): "
            f"wrap up new reads{target_clause} and converge on the candidate files, `v0` "
            f"baseline, and raw inner evidence you already verified. If a critical check did not "
            f"finish, state that gap honestly with approved=false and rejection_kind='local_defect' "
            f"and call {WorkflowCheckDecision.tool_name} now."
        )


def _set_tree_readonly(root: Path) -> None:
    """Remove write permission bits recursively on `root` (files first, directories bottom-up)."""
    for dirpath, dirnames, filenames in os.walk(root, topdown=False, followlinks=False):
        cur = Path(dirpath)
        for name in filenames:
            target = cur / name
            if target.is_symlink():
                continue
            with suppress(OSError):
                mode = stat.S_IMODE(target.stat().st_mode)
                target.chmod(mode & ~0o222)
        for name in dirnames:
            target = cur / name
            if target.is_symlink():
                continue
            with suppress(OSError):
                mode = stat.S_IMODE(target.stat().st_mode)
                target.chmod(mode & ~0o222)
    with suppress(OSError):
        mode = stat.S_IMODE(root.stat().st_mode)
        root.chmod(mode & ~0o222)


def _set_tree_writable(root: Path) -> None:
    """Restore owner write/traverse bits recursively on `root` so cleanup works across POSIX/Windows."""
    if not root.exists():
        return
    with suppress(OSError):
        mode = stat.S_IMODE(root.stat().st_mode)
        root.chmod(mode | 0o700)
    for dirpath, dirnames, filenames in os.walk(root, topdown=True, followlinks=False):
        cur = Path(dirpath)
        for name in dirnames:
            target = cur / name
            if target.is_symlink():
                continue
            with suppress(OSError):
                mode = stat.S_IMODE(target.stat().st_mode)
                target.chmod(mode | 0o700)
        for name in filenames:
            target = cur / name
            if target.is_symlink():
                continue
            with suppress(OSError):
                mode = stat.S_IMODE(target.stat().st_mode)
                target.chmod(mode | 0o600)


def provision_readonly_review_snapshot(
    workflow: RsiDefaultWorkflow,
    *,
    candidate_id: str | None,
    candidate_dir: Path | None,
    baseline_dir: Path | None,
) -> ReadonlyReviewSnapshot:
    """Materialize an immutable read-only copy of candidate, `v0`, and task charter for blind review."""
    snapshots_root = workflow.workflow_runtime_directory / "checker_snapshots"
    snapshots_root.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    slug = (candidate_id or "finish").strip().lstrip("#") or "finish"
    root_dir = (snapshots_root / f"review-{slug}-{uuid4().hex[:8]}").resolve()
    root_dir.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)

    snap_cand: Path | None = None
    snap_base: Path | None = None
    snap_intent: Path | None = None
    try:
        if candidate_dir is not None and candidate_dir.is_dir():
            snap_cand = (root_dir / "candidate").resolve()
            copy_workflow_tree(candidate_dir.resolve(), snap_cand)
        if baseline_dir is not None and baseline_dir.is_dir():
            if (
                candidate_dir is not None
                and candidate_dir.is_dir()
                and baseline_dir.resolve() == candidate_dir.resolve()
                and snap_cand is not None
            ):
                snap_base = snap_cand
            else:
                snap_base = (root_dir / "v0").resolve()
                copy_workflow_tree(baseline_dir.resolve(), snap_base)
        outer_intent = operator_intent_file_path(workflow.session_directory)
        if outer_intent.is_file():
            snap_intent = (root_dir / "operator_intent.md").resolve()
            shutil.copy2(outer_intent, snap_intent)
        _set_tree_readonly(root_dir)
    except Exception:
        cleanup_readonly_review_snapshot(root_dir)
        raise
    return ReadonlyReviewSnapshot(
        root_dir=root_dir,
        candidate_dir=snap_cand,
        baseline_dir=snap_base,
        operator_intent_path=snap_intent,
    )


def cleanup_readonly_review_snapshot(snapshot_root: Path | None) -> None:
    """Restore write bits and remove an ephemeral blind-review snapshot directory cleanly."""
    if snapshot_root is None or not snapshot_root.exists():
        return
    _set_tree_writable(snapshot_root)
    remove_directory_tree(snapshot_root, ignore_errors=True)


async def commit_supervision_turn(
    supervisor: SupervisorAgent, decision: SupervisionTurnDecision
) -> SupervisionTurnDecision:
    """Validate `Supervisor` turn submission against pool state and candidate static contracts."""
    wf = supervisor.workflow
    if wf.exploration_pool.is_empty():
        raise ToolError("Register `#0` via `create_workflow_candidate` before submitting.")
    if decision.active_inner_session:
        await validate_non_recursive_inner_session(wf, decision.active_inner_session)
        wf.register_managed_inner_session(decision.active_inner_session, make_active=True)
    cid = (
        (
            decision.candidate_id
            or supervisor.active_candidate_id
            or wf.checkpoint.observing_candidate_id
            or ""
        )
        .strip()
        .lstrip("#")
    )
    if decision.action in ("retire_candidate", "promote_candidate"):
        if not cid:
            raise ToolError(f"`action={decision.action!r}` requires `candidate_id`.")
        if cid == BASELINE_ID:
            raise ToolError(
                f"`action={decision.action!r}` cannot target baseline `#{BASELINE_ID}`."
            )
        try:
            cand = wf.exploration_pool.get(cid)
        except FileNotFoundError as error:
            raise ToolError(
                f"Candidate `#{cid}` does not exist in the exploration pool."
            ) from error
        if cand.status in SETTLED_EXPLORATION_STATUSES:
            raise ToolError(
                f"Candidate `#{cid}` is already settled (`{cand.status}`) and cannot be {decision.action}."
            )
        if (
            decision.action == "promote_candidate"
            and cand.code_workspace_path
            and Path(cand.code_workspace_path).is_dir()
        ):
            await asyncio.to_thread(
                validate_candidate_workflow_directory,
                Path(cand.code_workspace_path).resolve(),
                label=f"Candidate `#{cid}`",
            )
        decision = decision.model_copy(update={"candidate_id": cid})
    elif decision.action == "finish" and cid:
        try:
            wf.exploration_pool.get(cid)
        except FileNotFoundError as error:
            raise ToolError(
                f"Candidate `#{cid}` does not exist in the exploration pool."
            ) from error
        decision = decision.model_copy(update={"candidate_id": cid})
    return decision


def _resolve_inspected_file(raw_entry: str, search_bases: Sequence[Path]) -> Path | None:
    cleaned = raw_entry.strip()
    if not cleaned:
        return None
    cand_path = Path(cleaned).expanduser()
    if cand_path.is_absolute():
        return cand_path if cand_path.exists() else None
    for base in search_bases:
        with suppress(OSError, ValueError):
            joined = (base / cand_path).resolve()
            if joined.exists():
                return joined
    return None


def validate_workflow_check(
    workflow: RsiDefaultWorkflow,
    decision: WorkflowCheckDecision,
    *,
    audit_candidate_dir: Path | None,
    audit_snapshot_dir: Path | None = None,
    baseline_snapshot_dir: Path | None = None,
    baseline_dir: Path | None = None,
    inner_session_dir: Path | None = None,
) -> WorkflowCheckDecision:
    """Validate blind `Checker` verdict files (including relative candidate paths), privacy, and contracts."""
    private_eval_dir = (
        resolve_existing_private_eval_directory(inner_session_dir)
        if inner_session_dir is not None and inner_session_dir.is_dir()
        else None
    )
    if contains_private_eval_reference(decision.reason, private_eval_dir=private_eval_dir):
        raise ToolError("`reason` must not reference `.private_eval` or private holdout paths.")
    for note in decision.followup_notes:
        if contains_private_eval_reference(note, private_eval_dir=private_eval_dir):
            raise ToolError(
                "`followup_notes` must not reference `.private_eval` or private holdout paths."
            )

    search_bases: list[Path] = []
    for base in (
        audit_snapshot_dir,
        audit_candidate_dir,
        baseline_snapshot_dir,
        baseline_dir,
        inner_session_dir,
        workflow.session_directory,
        workflow.working_directory,
    ):
        if base is not None and base.is_dir():
            resolved = base.resolve()
            if resolved not in search_bases:
                search_bases.append(resolved)

    for raw in decision.inspected_files:
        if contains_private_eval_reference(raw, private_eval_dir=private_eval_dir):
            raise ToolError(
                f"`inspected_files` entry `{raw}` must not reference `.private_eval` paths."
            )
        resolved_file = _resolve_inspected_file(raw, search_bases)
        if resolved_file is None:
            raise ToolError(f"`inspected_files` entry `{raw}` does not exist on disk.")
        with suppress(OSError, ValueError):
            if contains_private_eval_reference(
                str(resolved_file.resolve()),
                private_eval_dir=private_eval_dir,
            ):
                raise ToolError(f"`inspected_files` entry `{raw}` resolves inside `.private_eval`.")

    if not decision.approved and decision.rejection_kind not in (
        "premise_or_bloat",
        "local_defect",
    ):
        raise ToolError(
            "When `approved=False`, set `rejection_kind` to `'premise_or_bloat'` (auto-rolls back "
            "the inner workflow and retires the candidate) or `'local_defect'` (keeps the candidate "
            "live for rework)."
        )

    if decision.approved:
        effective_dir = (
            audit_snapshot_dir
            if (audit_snapshot_dir is not None and audit_snapshot_dir.is_dir())
            else audit_candidate_dir
        )
        if effective_dir is not None and effective_dir.is_dir():
            validate_candidate_workflow_directory(effective_dir, label="Audited workflow candidate")
        if (
            audit_snapshot_dir is not None
            and audit_snapshot_dir.is_dir()
            and audit_candidate_dir is not None
        ):
            if not audit_candidate_dir.is_dir():
                raise ToolError(
                    "Candidate workflow directory disappeared while blind review was in progress; "
                    "re-submit for a fresh blind check."
                )
            if collect_workflow_files(audit_snapshot_dir) != collect_workflow_files(
                audit_candidate_dir
            ):
                raise ToolError(
                    "Candidate workflow directory changed while blind review was in progress; "
                    "re-submit for a fresh blind check."
                )

    if decision.confirmed_stop_condition:
        rev = workflow.task.current_task
        allowed = list(rev.task_submission.constraints.stop_conditions) if rev else []
        if allowed and decision.confirmed_stop_condition not in allowed:
            raise ToolError(f"`confirmed_stop_condition` must be in {allowed!r}.")
    return decision


async def allocate_workflow_candidate(
    workflow: RsiDefaultWorkflow,
    *,
    name: str | None = None,
    description: str | None = None,
    source_workflow: str | None = None,
    parent_exploration_ids: list[str] | None = None,
    primary_parent_id: str | None = None,
    target_inner_session: str | None = None,
    target_metrics: list[MetricTarget] | None = None,
    measurements: list[ExperimentMetricResult] | None = None,
    workgroup_name: str = "supervisors",
    actor_name: str = "host-bootstrap",
    actor_model: str | None = None,
) -> dict[str, object]:
    """Allocate `#0` (`v0`) baseline or a derived immutable workflow directory."""
    if (rev := workflow.task.current_task) is None:
        raise ToolError("No active TaskRevision.")
    clean_source = source_workflow.strip() if source_workflow and source_workflow.strip() else None
    is_empty = workflow.exploration_pool.is_empty()
    if is_empty and clean_source is None:
        clean_source = (
            (workflow.checkpoint.staged_inner_workflow or "").strip()
            or workflow.resolve_live_coupled_inner_workflow_spec()
            or WorkflowConfig.LEGACY_SAVED_WORKFLOW_FALLBACK
        )
    seeding_v0 = is_empty and clean_source is not None
    builtins: Mapping[str, Any] = {}
    resolved_source_dir: Path | None = None
    if seeding_v0 and clean_source is not None:
        _reject_disallowed_inner_workflow_spec(clean_source, field_name="source_workflow")
        builtins = await asyncio.to_thread(discover_builtin_workflows)
        if clean_source not in builtins:
            src_cand = Path(clean_source).expanduser().resolve()
            if not src_cand.is_dir():
                raise ToolError(f"`source_workflow` directory not found: {src_cand}")
            resolved_source_dir = src_cand
    clean_target_inner = (
        target_inner_session.strip()
        if target_inner_session and target_inner_session.strip()
        else None
    )
    if clean_target_inner is not None:
        inner_dir, _ = await validate_non_recursive_inner_session(workflow, clean_target_inner)
        if inner_dir.resolve() in workflow.reference_session_directories():
            raise ToolError(
                f"Refusing to bind read-only `--reference` session `{clean_target_inner}`."
            )
        if inner_dir.is_dir():
            try:
                ensure_inner_session_attachable(inner_dir, workflow.session_directory)
            except ValueError as error:
                raise ToolError(str(error)) from error
    try:
        parent_ids, chosen_parent = (
            ([], None)
            if is_empty
            else validate_and_select_parent_anchors(
                workflow.exploration_pool,
                parent_exploration_ids or [BASELINE_ID],
                primary_parent_id=primary_parent_id,
                require_mature_anchor=True,
            )
        )
        sub = ExplorationSubmission(
            name=name.strip() if name and name.strip() else f"Baseline v0 ({clean_source})",
            description=description.strip()
            if description and description.strip()
            else f"Clean immutable v0 workflow baseline derived from `{clean_source}`.",
            parent_exploration_ids=parent_ids,
            target_metrics=target_metrics or [],
        )
    except (ValidationError, ValueError) as error:
        raise ToolError(str(error)) from error

    item = ExplorationItem(
        **sub.model_dump(),
        provisioned_from_parent_id=chosen_parent,
        status="mature" if seeding_v0 else "exploring",
        experiment_result="succeeded" if seeding_v0 else None,
        experiment_summary=f"Clean v0 baseline ({clean_source})." if seeding_v0 else None,
        analysis_summary="Registered starting workflow baseline #0 (v0)." if seeding_v0 else None,
        measurements=list(measurements or ()),
        workgroup_name=workgroup_name,
        explorer_name=actor_name,
        explorer_model=actor_model,
        checker_name=actor_name if seeding_v0 else None,
        checker_model=actor_model if seeding_v0 else None,
        workflow_source=clean_source or str(workflow.config.workflow_name),
    )
    workflow.workspaces_directory.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    cid = workflow.exploration_pool.add(
        item,
        task_revision_number=rev.revision_number,
        record_entry=f"# Candidate: {sub.name}\n\n{sub.description}\n",
        workspace_root=workflow.workspaces_directory,
    )
    created = workflow.exploration_pool.get(cid)
    assert created.code_workspace_path is not None
    ws_dir = Path(created.code_workspace_path).resolve()
    if seeding_v0 and clean_source is not None:
        if clean_source in builtins:
            await asyncio.to_thread(
                _scaffold_v0_dir, ws_dir, clean_source, builtins[clean_source].target
            )
        else:
            assert resolved_source_dir is not None
            await asyncio.to_thread(copy_workflow_tree, resolved_source_dir, ws_dir)
    elif (
        chosen_parent is not None
        and (pws := workflow.exploration_pool.get(chosen_parent).code_workspace_path)
        and Path(pws).is_dir()
    ):
        await asyncio.to_thread(copy_workflow_tree, Path(pws).resolve(), ws_dir)
    else:
        ws_dir.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    if clean_target_inner is not None:
        workflow.register_managed_inner_session(clean_target_inner, make_active=True)
        workflow.record_candidate_inner_session(cid, clean_target_inner, register_managed=True)
    workflow.save_checkpoint()
    return {
        "candidate_id": cid,
        "status": created.status,
        "workspace_path": str(ws_dir),
        "record_path": str(
            workflow.exploration_pool.item_directory(cid) / created.exploration_record_path
        ),
    }


def _scaffold_v0_dir(target_dir: Path, builtin_name: str, builtin_target: str) -> None:
    module_path, _, cls_name = builtin_target.partition(":")
    derived = f"Evolved{cls_name}"
    target_dir.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    write_private_text(
        target_dir / "README.md",
        f"# `{derived}`\n\nImmutable workflow derived from `{builtin_name}`.\n",
    )
    write_private_text(
        target_dir / "workflow.py",
        "# SPDX-License-Identifier: Apache-2.0\n# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project\n\n"
        f'"""Immutable workflow directory derived from `{builtin_name}`."""\n\nfrom pathlib import Path\nfrom typing import ClassVar\n\n'
        f'from {module_path} import {cls_name}\n\n__all__ = ["{derived}"]\n\nWORKFLOW_DIR = Path(__file__).resolve().parent\n\n\n'
        f'class {derived}({cls_name}):\n    workflow_name = "{builtin_name}"\n'
        f'    prompts_dirs: ClassVar[tuple[Path, ...]] = (WORKFLOW_DIR / "prompts", *{cls_name}.prompts_dirs)\n',
    )


def observe_inner_session_state(
    inner_dir: Path | None,
) -> tuple[WorkflowState, dict[str, object] | None]:
    """Read `<inner>/runtime/workflow.json` reconciled through `WorkflowRunner.observe_workflow_state`."""
    if inner_dir is None or not inner_dir.is_dir():
        return WorkflowState.UNKNOWN, None
    with suppress(OSError, ValueError, TypeError, KeyError):
        rec = WorkflowRunner.read_workflow_session(inner_dir)
        if isinstance(rec, dict):
            raw_state = str(rec.get("state") or "").strip().lower()
            try:
                return WorkflowState(raw_state), rec
            except ValueError:
                return WorkflowState.UNKNOWN, rec
    return WorkflowState.UNKNOWN, None


def read_inner_workflow_dir(inner_dir: Path) -> str | None:
    """Read the active immutable workflow directory path for `inner_dir`, if recorded."""
    spec = detect_active_session_workflow_spec(inner_dir)
    if not spec:
        return None
    resolved = resolve_local_workflow_directory(spec, base_dir=inner_dir)
    return str(resolved) if resolved is not None else None


def read_inner_previous_workflow_dir(inner_dir: Path) -> Path | None:
    """Read `previous_workflow_dir` from `<inner>/runtime/active_workflow.json` when present on disk."""
    active_file = WorkflowRunner.runtime_directory(inner_dir) / _ACTIVE_WORKFLOW_FILE
    if not active_file.is_file():
        return None
    with suppress(OSError, UnicodeError, json.JSONDecodeError, ValueError):
        payload = json.loads(active_file.read_text(encoding="utf-8"))
        if isinstance(payload, Mapping):
            raw_prev = payload.get("previous_workflow_dir")
            if isinstance(raw_prev, str) and raw_prev.strip():
                candidate = Path(raw_prev.strip()).expanduser().resolve()
                if candidate.is_dir():
                    return candidate
    return None


def resolve_inner_builtin_fallback(workflow: RsiDefaultWorkflow, inner_dir: Path) -> str:
    """Resolve the safest installed Task-layer built-in fallback name (`task-inference` / `task-default`)."""
    builtins = discover_builtin_workflows()
    candidates: list[str] = []
    _, rec = observe_inner_session_state(inner_dir)
    if rec is not None:
        inferred = WorkflowRunner.infer_saved_workflow_name(inner_dir, rec)
        if inferred:
            candidates.append(inferred)
    if workflow.checkpoint.staged_inner_workflow:
        candidates.append(workflow.checkpoint.staged_inner_workflow)
    candidates.append(workflow.resolve_live_coupled_inner_workflow_spec())
    candidates.append(WorkflowConfig.LEGACY_SAVED_WORKFLOW_FALLBACK)
    for raw in candidates:
        cleaned = raw.strip()
        if cleaned in builtins and not is_disallowed_inner_workflow_name(cleaned):
            return cleaned
    return WorkflowConfig.LEGACY_SAVED_WORKFLOW_FALLBACK


def _normalize_workflow_target(raw: str | Path) -> str:
    if isinstance(raw, Path):
        return str(raw.expanduser().resolve())
    cleaned = raw.strip()
    if not cleaned:
        return ""
    if cleaned in discover_builtin_workflows():
        return cleaned
    cand = Path(cleaned).expanduser()
    if cand.exists():
        return str(cand.resolve())
    return cleaned


def build_rollback_chain(
    inner_dir: Path,
    *,
    disallowed_target: str | Path | None = None,
    previous_hints: Sequence[str | Path | None] = (),
    baseline_dir: Path | None = None,
    builtin_fallback: str | None = None,
) -> tuple[str, ...]:
    """Build ordered deduplicated `[prev, v0, builtin]` rollback targets excluding `disallowed_target`."""
    builtins = discover_builtin_workflows()
    ordered: list[str] = []

    def _already_present(candidate: str | Path) -> bool:
        return any(same_workflow_target(candidate, existing) for existing in ordered)

    def _append_dir(raw_dir: str | Path | None) -> None:
        if raw_dir is None:
            return
        text = str(raw_dir).strip()
        if not text:
            return
        with suppress(OSError, ValueError):
            resolved = Path(text).expanduser().resolve()
            if (
                resolved.is_dir()
                and not same_workflow_target(resolved, disallowed_target)
                and not _already_present(resolved)
            ):
                ordered.append(str(resolved))

    for hint in previous_hints:
        _append_dir(hint)
    _append_dir(read_inner_previous_workflow_dir(inner_dir))
    _append_dir(baseline_dir)

    for raw_builtin in (
        builtin_fallback or "",
        WorkflowRunner.infer_saved_workflow_name(inner_dir),
        WorkflowConfig.LEGACY_SAVED_WORKFLOW_FALLBACK,
    ):
        cleaned = raw_builtin.strip()
        if (
            cleaned
            and cleaned in builtins
            and not is_disallowed_inner_workflow_name(cleaned)
            and not same_workflow_target(cleaned, disallowed_target)
            and not _already_present(cleaned)
        ):
            ordered.append(cleaned)
            break
    return tuple(ordered)


async def pause_inner_session(
    inner_dir: Path,
    *,
    timeout_seconds: float = 90.0,
    silent: bool = False,
) -> bool:
    """Request cooperative clean-boundary pause over `herdr.sock` without killing experiments."""
    from forersi.utils.terminal import send_forersi_command

    state, _ = await asyncio.to_thread(observe_inner_session_state, inner_dir)
    if state != WorkflowState.RUNNING:
        return True
    cmd = "silent_pause" if silent else "pause"
    await send_forersi_command(inner_dir.name, cmd, session_dir=inner_dir)
    deadline = monotonic() + timeout_seconds
    next_resend_at = monotonic() + 1.5
    while monotonic() < deadline:
        cur_state, cur_rec = await asyncio.to_thread(observe_inner_session_state, inner_dir)
        if cur_state != WorkflowState.RUNNING:
            return True
        now = monotonic()
        if cur_rec is not None and not cur_rec.get("stopping_mode") and now >= next_resend_at:
            next_resend_at = now + 1.5
            await send_forersi_command(inner_dir.name, cmd, session_dir=inner_dir)
        await asyncio.sleep(0.5)
    final_state, _ = await asyncio.to_thread(observe_inner_session_state, inner_dir)
    return final_state != WorkflowState.RUNNING


def _read_launch_log_tail(log_path: Path, *, max_bytes: int = 4096) -> str:
    if not log_path.is_file():
        return ""
    with suppress(OSError):
        data = log_path.read_bytes()
        if len(data) > max_bytes:
            data = data[-max_bytes:]
        return data.decode("utf-8", errors="replace").strip()
    return ""


async def run_detached_inner_cli(
    inner_dir: Path,
    cmd: Sequence[str],
    *,
    cwd: Path,
    expected_workflow_spec: str | Path | None = None,
) -> tuple[bool, str]:
    """Spawn detached `forersi run/resume` and wait for observed `workflow.json` state to reach `RUNNING`."""

    def _launch_identity(
        state: WorkflowState, record: Mapping[str, object] | None
    ) -> tuple[WorkflowState, object, object, object, str]:
        if not isinstance(record, Mapping):
            return (state, None, None, None, "")
        return (
            state,
            record.get("pid"),
            record.get("process_created_at"),
            record.get("pause_seq"),
            str(record.get("workflow_spec") or "").strip(),
        )

    pre_state, pre_rec = await asyncio.to_thread(observe_inner_session_state, inner_dir)
    pre_identity = _launch_identity(pre_state, pre_rec)
    rt_dir = WorkflowRunner.runtime_directory(inner_dir)
    launch_log_path = rt_dir / "inner_launch.log"
    proc: asyncio.subprocess.Process | None = None
    succeeded = False
    try:
        log_handle = None
        try:
            rt_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            log_fd = os.open(
                launch_log_path,
                os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
                0o600,
            )
            log_handle = os.fdopen(log_fd, "wb")
            stdio_target: int | object = log_handle
        except OSError:
            if log_handle is not None:
                with suppress(OSError):
                    log_handle.close()
                log_handle = None
            stdio_target = subprocess.DEVNULL
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                cwd=str(cwd),
                env=detached_session_process_env(),
                stdin=subprocess.DEVNULL,
                stdout=stdio_target,  # type: ignore[arg-type]
                stderr=stdio_target,  # type: ignore[arg-type]
                start_new_session=(os.name != "nt"),
                creationflags=BACKGROUND_PROCESS_FLAGS,
            )
        finally:
            if log_handle is not None:
                with suppress(OSError):
                    log_handle.close()

        deadline = monotonic() + HOST_STARTUP_TIMEOUT_SECONDS
        while monotonic() < deadline:
            cur_state, rec = await asyncio.to_thread(observe_inner_session_state, inner_dir)
            spec_matches = expected_workflow_spec is None or (
                isinstance(rec, Mapping)
                and same_workflow_target(
                    str(rec.get("workflow_spec") or "").strip(),
                    expected_workflow_spec,
                )
            )
            if (
                cur_state == WorkflowState.RUNNING
                and spec_matches
                and (
                    pre_state != WorkflowState.RUNNING
                    or _launch_identity(cur_state, rec) != pre_identity
                    or proc.returncode == 0
                )
            ):
                succeeded = True
                return True, ""
            if (
                cur_state
                in (WorkflowState.STOPPED, WorkflowState.INTERRUPTED, WorkflowState.FAILED)
                and proc.returncode is not None
            ):
                break
            if proc.returncode is not None and proc.returncode != 0:
                break
            await asyncio.sleep(1.0)
        if proc.returncode is None:
            with suppress(TimeoutError, ProcessLookupError, OSError):
                await asyncio.wait_for(proc.wait(), timeout=1.0)
        err_text = await asyncio.to_thread(_read_launch_log_tail, launch_log_path)
        return False, err_text or "Inner session failed to reach RUNNING."
    except Exception as error:
        return False, str(error)
    finally:
        if not succeeded and proc is not None and proc.returncode is None:
            with suppress(ProcessLookupError, OSError):
                proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), timeout=2.0)
            except TimeoutError:
                with suppress(ProcessLookupError, OSError):
                    proc.kill()
                with suppress(TimeoutError, OSError):
                    await asyncio.wait_for(proc.wait(), timeout=1.0)


async def _ensure_inner_stopped_before_rollback(inner_dir: Path) -> tuple[bool, str]:
    """Pause or force-stop a lingering RUNNING inner process before rolling back."""
    cur_state, _ = await asyncio.to_thread(observe_inner_session_state, inner_dir)
    if cur_state != WorkflowState.RUNNING:
        return True, ""
    if await pause_inner_session(inner_dir, timeout_seconds=30.0):
        return True, ""
    with suppress(OSError, ValueError, RuntimeError):
        await stop_session(inner_dir.name, inner_dir.parent, honor_binding=False)
    final_state, _ = await asyncio.to_thread(observe_inner_session_state, inner_dir)
    if final_state != WorkflowState.RUNNING:
        return True, ""
    return (
        False,
        f"Inner session `{inner_dir.name}` remained RUNNING after pause and stop_session escalation.",
    )


async def switch_inner_session_workflow_atomic(
    inner_dir: Path,
    *,
    target_workflow: str | Path,
    rollback_chain: Sequence[str | Path] = (),
    previous_workflow_dir: Path | None = None,
    action: Literal["switch", "rollback"] = "switch",
) -> WorkflowSwitchResult:
    """Atomically switch `inner_dir` at a clean step boundary, falling back through `[prev, v0, builtin]`.

    Switch & rollback flow:
        pause inner cleanly --> clear PEER inbox --> archive prior workflow
            --> launch detached inner with `target_workflow`
                +-- RUNNING   --> write active_workflow.json (`active`) --> return ok=True
                +-- fault     --> pause/stop orphan if live --> walk `[prev, v0, builtin]` chain
                                  +-- target RUNNING --> write `rolled_back` --> return rolled_back=True
                                  +-- all failed     --> write `rollback_failed` --> return ok=False
    """
    target_spec = _normalize_workflow_target(target_workflow)
    prev_resolved = (
        previous_workflow_dir.expanduser().resolve()
        if previous_workflow_dir is not None and previous_workflow_dir.expanduser().is_dir()
        else None
    )
    rt = WorkflowRunner.runtime_directory(inner_dir)

    async def read_elapsed_seconds() -> float:
        elapsed_val, _ = await asyncio.to_thread(read_task_active_windows, inner_dir)
        return round(max(0.0, float(elapsed_val or 0.0)), 3)

    def write_rec(
        status: str,
        *,
        elapsed_seconds: float,
        err: str | None = None,
        fb: str | None = None,
        recorded_prev: str | None = None,
    ) -> None:
        rt.mkdir(mode=0o700, parents=True, exist_ok=True)
        write_private_text(
            rt / _ACTIVE_WORKFLOW_FILE,
            json.dumps(
                {
                    "status": status,
                    "workflow_dir": target_spec,
                    "previous_workflow_dir": (
                        recorded_prev
                        if recorded_prev is not None
                        else (str(prev_resolved) if prev_resolved else None)
                    ),
                    "fallback_dir": fb,
                    "switched_at_elapsed_seconds": round(elapsed_seconds, 3),
                    "error": err,
                },
                indent=2,
            )
            + "\n",
        )

    if not (rt / WorkflowConfig.SESSION_RECORD_NAME).is_file():
        return WorkflowSwitchResult(
            ok=False,
            active_target=None,
            error=(
                f"Inner session `{inner_dir.name}` has not started yet "
                "(no `runtime/workflow.json`); launch or attach it before switching."
            ),
        )

    if not await pause_inner_session(inner_dir):
        post_state, _ = await asyncio.to_thread(observe_inner_session_state, inner_dir)
        if post_state == WorkflowState.RUNNING:
            return WorkflowSwitchResult(
                ok=False,
                active_target=None,
                error=(
                    "Timed out waiting for inner session to pause at clean step boundary "
                    "(check inner session status before retrying)."
                ),
            )

    from forersi.workflow_runtimes.mailbox import MessagePriority, SessionMailbox

    inner_mb = SessionMailbox(inner_dir)
    try:
        await asyncio.to_thread(inner_mb.clear_pending, None, max_priority=MessagePriority.PEER)
    finally:
        inner_mb.close()

    elapsed = await read_elapsed_seconds()
    pre_switch_node_ids = tuple(await asyncio.to_thread(snapshot_inner_non_baseline_ids, inner_dir))
    with suppress(OSError):
        await asyncio.to_thread(
            archive_prior_session_workflow,
            inner_dir,
            target_spec,
            action=action,
            switched_at_elapsed_seconds=elapsed,
        )

    base_cmd = [
        sys.executable,
        "-m",
        "forersi",
        "resume",
        "--detach",
        "--session",
        inner_dir.name,
        "--output-dir",
        str(inner_dir.parent.resolve()),
        "--workflow",
    ]
    ok, err = await run_detached_inner_cli(
        inner_dir,
        [*base_cmd, target_spec],
        cwd=inner_dir.parent.resolve(),
        expected_workflow_spec=target_spec,
    )
    if ok:
        await asyncio.to_thread(write_rec, "active", elapsed_seconds=elapsed)
        return WorkflowSwitchResult(
            ok=True,
            active_target=target_spec,
            switched_at_elapsed=elapsed,
            pre_switch_node_ids=pre_switch_node_ids,
        )

    # Ensure no late-starting orphan from the failed launch stays alive before rollback.
    stopped_ok, stop_err = await _ensure_inner_stopped_before_rollback(inner_dir)
    if not stopped_ok:
        full_err = f"{err} (rollback aborted: {stop_err})"
        with suppress(OSError):
            await asyncio.to_thread(
                append_workflow_transition_history,
                inner_dir,
                action="rollback_failed",
                previous_workflow_spec=target_spec,
                next_workflow_spec=target_spec,
                switched_at_elapsed_seconds=elapsed,
            )
        await asyncio.to_thread(
            write_rec,
            "rollback_failed",
            elapsed_seconds=elapsed,
            err=full_err,
            fb=None,
        )
        return WorkflowSwitchResult(
            ok=False,
            active_target=None,
            rolled_back=False,
            rollback_target=None,
            error=full_err,
            switched_at_elapsed=elapsed,
            pre_switch_node_ids=pre_switch_node_ids,
        )

    normalized_chain: list[str] = []
    builtins = discover_builtin_workflows()
    for raw_fb in rollback_chain:
        fb_spec = _normalize_workflow_target(raw_fb)
        if (
            not fb_spec
            or same_workflow_target(fb_spec, target_spec)
            or any(same_workflow_target(fb_spec, existing) for existing in normalized_chain)
        ):
            continue
        if fb_spec not in builtins and not Path(fb_spec).is_dir():
            continue
        normalized_chain.append(fb_spec)

    attempt_errors: list[str] = []
    last_attempted: str | None = None
    for fb_spec in normalized_chain:
        last_attempted = fb_spec
        rb_ok, rb_err = await run_detached_inner_cli(
            inner_dir,
            [*base_cmd, fb_spec],
            cwd=inner_dir.parent.resolve(),
            expected_workflow_spec=fb_spec,
        )
        if rb_ok:
            with suppress(OSError):
                await asyncio.to_thread(
                    append_workflow_transition_history,
                    inner_dir,
                    action="rollback",
                    previous_workflow_spec=target_spec,
                    next_workflow_spec=fb_spec,
                    switched_at_elapsed_seconds=elapsed,
                )
            await asyncio.to_thread(
                write_rec,
                "rolled_back",
                elapsed_seconds=elapsed,
                err=err,
                fb=fb_spec,
                recorded_prev=fb_spec,
            )
            return WorkflowSwitchResult(
                ok=False,
                active_target=fb_spec,
                rolled_back=True,
                rollback_target=fb_spec,
                error=f"{err} (rolled back to `{fb_spec}`)",
                switched_at_elapsed=elapsed,
                pre_switch_node_ids=pre_switch_node_ids,
            )
        attempt_errors.append(f"`{fb_spec}`: {rb_err}")
        orphan_stopped, orphan_err = await _ensure_inner_stopped_before_rollback(inner_dir)
        if not orphan_stopped:
            attempt_errors.append(orphan_err)
            break

    rollback_summary = (
        "; ".join(attempt_errors)
        if attempt_errors
        else "No fallback workflow target available for rollback."
    )
    with suppress(OSError):
        await asyncio.to_thread(
            append_workflow_transition_history,
            inner_dir,
            action="rollback_failed",
            previous_workflow_spec=target_spec,
            next_workflow_spec=last_attempted or WorkflowConfig.LEGACY_SAVED_WORKFLOW_FALLBACK,
            switched_at_elapsed_seconds=elapsed,
        )
    full_err = f"{err} (rollback_failed across chain: {rollback_summary})"
    await asyncio.to_thread(
        write_rec,
        "rollback_failed",
        elapsed_seconds=elapsed,
        err=full_err,
        fb=None,
    )
    return WorkflowSwitchResult(
        ok=False,
        active_target=None,
        rolled_back=False,
        rollback_target=None,
        error=full_err,
        switched_at_elapsed=elapsed,
        pre_switch_node_ids=pre_switch_node_ids,
    )


def _zero_inner_watchdog_roles(
    roles: Mapping[str, Sequence[AgentAllocation]],
    fallback_alloc: AgentAllocation | None = None,
) -> dict[str, list[AgentAllocation]]:
    """Force inner `Watchdog` quota to `0` so outer `rsi-default` runs the sole unified `Watchdog`."""
    cleaned: dict[str, list[AgentAllocation]] = {k: list(v) for k, v in roles.items()}
    existing_wd = cleaned.get("Watchdog")
    if existing_wd:
        cleaned["Watchdog"] = [alloc.model_copy(update={"quota": 0}) for alloc in existing_wd]
    else:
        donor = fallback_alloc or next((a for allocs in cleaned.values() for a in allocs), None)
        if donor is not None:
            cleaned["Watchdog"] = [donor.model_copy(update={"quota": 0})]
    return cleaned


async def _validate_inner_submission(
    workflow: RsiDefaultWorkflow, inner_submission: TaskSubmission
) -> tuple[TaskSubmission, dict[str, list[AgentAllocation]]]:
    raw_roles = _zero_inner_watchdog_roles(inner_submission.agent_team.roles)
    scrubbed = await asyncio.to_thread(
        normalize_and_validate_team_allocations,
        workflow,
        raw_roles,
        error_prefix="Inner task declaration was not accepted",
    )
    scrubbed = _zero_inner_watchdog_roles(scrubbed)
    outer_rev = workflow.task.current_task
    if (
        (outer_rev is not None and outer_rev.task_submission.constraints.cost_budget is not None)
        or inner_submission.constraints.cost_budget is not None
    ) and (
        unpriced := find_unpriced_budget_models(
            workflow,
            scrubbed,
            workflow.cached_usage_summary or await asyncio.to_thread(workflow.collect_usage),
        )
    ):
        raise ToolError(
            f"Inner task requires USD pricing for {unpriced!r}; configure {user_pricing_path()}."
        )
    if problem := await check_team_backends_ready(workflow, scrubbed):
        raise ToolError(f"Inner task declaration was not accepted: {problem}")
    return inner_submission, scrubbed


def is_outer_workflows_knowledge_spec(
    raw_spec: str,
    *,
    working_directory: Path | None = None,
) -> bool:
    """Return `True` when `raw_spec` targets the outer `workflows` knowledge package."""
    cleaned = raw_spec.strip()
    if not cleaned:
        return False
    norm_posix = cleaned.replace("\\", "/").strip("/")
    low = norm_posix.lower()
    if (
        low == "workflows"
        or low.startswith("workflows/")
        or low.endswith("/knowledge/workflows")
        or "/knowledge/workflows/" in low
    ):
        return True
    base_cwd = (working_directory or Path.cwd()).expanduser().resolve()
    cand_path = Path(cleaned).expanduser()
    resolved_cand = (
        cand_path.resolve() if cand_path.is_absolute() else (base_cwd / cand_path).resolve()
    )
    workflows_roots: list[Path] = [resolve_builtin_knowledge_dir("workflows").resolve()]
    for _, root in candidate_knowledge_roots(base_cwd):
        wf_root = (root / "workflows").resolve()
        if wf_root not in workflows_roots:
            workflows_roots.append(wf_root)
    return any(
        resolved_cand == wf_root or resolved_cand.is_relative_to(wf_root)
        for wf_root in workflows_roots
    )


async def stage_managed_inner_session_files(
    workflow: RsiDefaultWorkflow,
    target_inner_session: str,
    *,
    candidate_id: str | None = None,
    inner_task_file: str | None = None,
    submission_file: SubmissionFileInput = None,
    fallback_cfg: AgentConfig | None = None,
    register_managed: bool = True,
) -> dict[str, object]:
    """Pre-stage `<inner>` with `parent_outer_session.json`, delegated budgets, and single-Watchdog defaults."""
    if (outer_rev := workflow.task.current_task) is None:
        raise ToolError("No active outer `TaskRevision` exists yet.")
    inner_dir, _ = await validate_non_recursive_inner_session(workflow, target_inner_session)
    if inner_dir.resolve() in workflow.reference_session_directories():
        raise ToolError(f"`{target_inner_session}` is a read-only `--reference` session.")
    if (WorkflowRunner.runtime_directory(inner_dir) / WorkflowConfig.SESSION_RECORD_NAME).is_file():
        raise ToolError(
            f"Inner session `{inner_dir.name}` already exists; use `attach_inner_session`."
        )
    explicit_task: Path | None = None
    if inner_task_file and inner_task_file.strip():
        raw = Path(inner_task_file.strip()).expanduser()
        explicit_task = (
            raw.resolve() if raw.is_absolute() else (workflow.working_directory / raw).resolve()
        )
        if not explicit_task.is_file():
            raise ToolError(f"`inner_task_file` does not exist: {explicit_task}")
    has_explicit_submission = bool(submission_file and submission_file.strip())
    if (
        explicit_task is not None
        and not has_explicit_submission
        and workflow.checkpoint.staged_inner_roles
    ):
        raise ToolError(
            "`inner_task_file` cannot be staged alongside `staged_inner_roles` without "
            "`submission_file`: pre-staged `inner_roles` would either be dropped or overwrite "
            "`inner_task_file`. Pass `submission_file` alongside `inner_task_file`, or omit "
            "`inner_task_file`."
        )
    inner_dir.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    pointer = write_parent_outer_session_pointer(inner_dir, workflow.session_directory)
    with suppress(OSError, ValueError):
        await asyncio.to_thread(
            seed_child_session_oauth_profiles,
            workflow.session_directory,
            inner_dir,
            fallback_specs=workflow.config.account_profiles,
            fallback_pool_specs=workflow.config.account_pools,
            default_harness=workflow.config.harness_or_default,
            account_concurrency_cap=None,
        )

    base_sub: TaskSubmission | None = None
    if has_explicit_submission:
        base_sub = resolve_coordinator_task_submission(
            None, submission_file, session_directory=workflow.session_directory
        )
    elif explicit_task is None:
        outer_sub = outer_rev.task_submission
        harness = canonical_harness_name(
            (fallback_cfg.harness if fallback_cfg else None)
            or workflow.config.harness
            or workflow.default_agent_config.harness
        )
        model = (
            (fallback_cfg.model if fallback_cfg else None)
            or workflow.config.entry_model
            or default_harness_allocation_model(
                harness, session_directory=workflow.session_directory
            )
        )
        alloc = AgentAllocation(
            harness=harness,
            model=model,
            effort=(fallback_cfg.effort if fallback_cfg else None)
            or workflow.config.entry_effort
            or default_effort_for_harness_model(
                harness, model, session_directory=workflow.session_directory
            ),
            quota=1,
        )
        roles: dict[str, list[AgentAllocation]] = {}
        for role_name, raw_allocs in workflow.checkpoint.staged_inner_roles.items():
            with suppress(ValidationError):
                if parsed_allocs := [
                    AgentAllocation.model_validate(a, strict=False) for a in raw_allocs
                ]:
                    roles[role_name] = parsed_allocs
        roles.setdefault("Explorer", [alloc.model_copy()])
        chk = (outer_sub.agent_team.roles.get("Checker") or [alloc])[0].model_copy(
            update={"quota": 1, "specialty": "", "skills": (), "knowledge": ()}
        )
        roles.setdefault("Checker", [chk])
        roles.setdefault("Experimenter", [alloc.model_copy()])
        roles = _zero_inner_watchdog_roles(roles, fallback_alloc=alloc)
        base_sub = outer_sub.model_copy(
            update={"agent_team": outer_sub.agent_team.model_copy(update={"roles": roles})}
        )

    inner_rev_path: str | None = None
    inner_knowledge_specs: list[str] = []
    if base_sub is not None:
        sub, scrubbed = await _validate_inner_submission(workflow, base_sub)
        filtered_extra_kb = [
            spec.strip()
            for spec in sub.extra_knowledge
            if spec.strip()
            and not is_outer_workflows_knowledge_spec(
                spec, working_directory=workflow.working_directory
            )
        ]
        clean_scrubbed: dict[str, list[AgentAllocation]] = {}
        for rname, allocs in scrubbed.items():
            clean_scrubbed[rname] = [
                alloc.model_copy(
                    update={
                        "knowledge": tuple(
                            kb
                            for kb in alloc.knowledge
                            if not is_outer_workflows_knowledge_spec(
                                kb, working_directory=workflow.working_directory
                            )
                        )
                    }
                )
                for alloc in allocs
            ]
        prepared = sub.model_copy(
            update={
                "agent_team": sub.agent_team.model_copy(update={"roles": clean_scrubbed}),
                "extra_knowledge": filtered_extra_kb,
                "constraints": sub.constraints.model_copy(
                    update={
                        "cost_budget": None,
                        "token_budget": None,
                        "time_budget": None,
                        "harness_budgets": {},
                    }
                ),
            }
        )
        inner_rev = Task(inner_dir, auto_start_clock=False).publish_task(prepared)
        inner_rev_path = str(inner_rev.revision_file_path)
        record_task_submission_intent(
            inner_dir, None, inner_rev, task_file=explicit_task or workflow.config.task
        )
        if prepared.reference_benchmarks:
            with suppress(OSError):
                write_discovered_landmarks(inner_dir, prepared.reference_benchmarks)
        inner_knowledge_specs.extend(filtered_extra_kb)

    for raw_cli_kb in workflow.config.knowledge:
        cleaned_kb = raw_cli_kb.strip()
        if (
            cleaned_kb
            and not is_outer_workflows_knowledge_spec(
                cleaned_kb, working_directory=workflow.working_directory
            )
            and cleaned_kb not in inner_knowledge_specs
        ):
            inner_knowledge_specs.append(cleaned_kb)
    if inner_knowledge_specs:
        with suppress(OSError, ValueError):
            resolved_kbs = await asyncio.to_thread(
                resolve_knowledge_specs,
                inner_knowledge_specs,
                working_directory=workflow.working_directory,
            )
            if resolved_kbs:
                await asyncio.to_thread(
                    snapshot_session_knowledge,
                    inner_dir,
                    resolved_kbs,
                    additive=True,
                )

    if register_managed:
        workflow.register_managed_inner_session(target_inner_session.strip(), make_active=True)
        if cid := (candidate_id or "").strip().lstrip("#"):
            workflow.record_candidate_inner_session(
                cid, target_inner_session.strip(), register_managed=True
            )
    workflow.sync_outer_operator_intent_to_inner(inner_dir)
    workflow.save_checkpoint()
    return {
        "prepared_inner_session": inner_dir.name,
        "session_directory": str(inner_dir),
        "parent_outer_session_file": str(pointer),
        "inner_task_file": str(explicit_task) if explicit_task else None,
        "inner_references": [str(ref.directory.resolve()) for ref in workflow.reference_sessions],
        "inner_knowledge": inner_knowledge_specs,
        "revision_file": inner_rev_path,
        "budget_owner": str(workflow.session_directory),
    }


def supervisor_principle_file_paths() -> tuple[Path, ...]:
    repo_root = next(
        (
            c.resolve()
            for c in (PRINCIPLES_DIR.parents[3], Path.cwd())
            if (c / "docs" / "code-style.md").is_file()
        ),
        None,
    )
    return resolve_principle_paths(("code_style", "code_review"), repository_root=repo_root)


async def validate_non_recursive_inner_session(
    workflow: RsiDefaultWorkflow, inner_ref: str, *, require_existing_record: bool = False
) -> tuple[Path, str]:
    """Reject self-reference or recursive `rsi-default` inner sessions."""
    if not inner_ref.strip():
        raise ToolError("`target_inner_session` cannot be empty.")
    try:
        resolved = resolve_monitored_session_target(
            workflow.session_directory.parent.resolve(), inner_ref.strip()
        )[2].resolve()
    except ValueError as error:
        raise ToolError(str(error)) from error
    if resolved == workflow.session_directory.resolve():
        raise ToolError("Inner session cannot be the outer `rsi-default` session itself.")
    rec_file = WorkflowRunner.runtime_directory(resolved) / WorkflowConfig.SESSION_RECORD_NAME
    _, raw_rec = observe_inner_session_state(resolved) if rec_file.is_file() else (None, None)
    if require_existing_record and not rec_file.is_file():
        raise ToolError(
            f"Inner session `{inner_ref.strip()}` has no `runtime/workflow.json` on disk."
        )
    inferred = WorkflowRunner.infer_saved_workflow_name(resolved, raw_rec) if raw_rec else ""
    raw_spec = str((raw_rec or {}).get("workflow_spec") or "").strip()
    if inferred.startswith("sidecar-") or raw_spec.startswith("sidecar-"):
        raise ToolError(
            f"Inner session `{resolved.name}` uses sidecar workflow `{inferred or raw_spec}`; "
            "attach a Task-layer session instead."
        )
    if inferred == workflow.workflow_name or raw_spec == workflow.workflow_name:
        raise ToolError(
            f"Inner session `{resolved.name}` uses recursive `{workflow.workflow_name}`; "
            "attach a Task-layer session instead."
        )
    if raw_rec is not None:
        saved_cls: type[object] | None = None
        with suppress(Exception):
            saved_cls = WorkflowRunner.resolve_saved_workflow_class(resolved, raw_rec)
        if saved_cls is not None and is_disallowed_inner_workflow_class(saved_cls):
            saved_name = str(getattr(saved_cls, "workflow_name", "") or inferred or raw_spec)
            raise ToolError(
                f"Inner session `{resolved.name}` uses non-Task workflow `{saved_name}`; "
                "attach a Task-layer session instead."
            )
    return resolved, (inferred or WorkflowConfig.LEGACY_SAVED_WORKFLOW_FALLBACK)
