# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Fresh-context cross-family blind `CheckerAgent`, Screen-1 inversion prompts, and 4-field verdicts."""

from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
import threading
from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from loguru import logger
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from forersi.agent_runtimes import canonical_harness_name
from forersi.agent_runtimes.tools.tool_mcp import register_agent_tool
from forersi.agent_runtimes.usage.saved_transcript import (
    collect_seat_lineage_transcripts,
    iter_transcript_tool_calls,
)
from forersi.agent_runtimes.usage.transcript_heritage import materialize_transcript_text_view
from forersi.config import AgentConfig, WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.utils.paths import AGENT_ACCESSIBLE_DIR_MODE, exclusive_file_lock, write_private_text
from forersi.workflow_runtimes.agent_scheduler import infer_model_family
from forersi.workflow_runtimes.base_agent import AgentState, BaseAgent, ExpectedToolCalls
from forersi.workflow_runtimes.coordinator_agent import (
    BaseCoordinatorAgent,
    SubmissionFileInput,
    TaskSubmissionInput,
    operator_intent_file_path,
)
from forersi.workflow_runtimes.evaluation.report import (
    classify_experiment_result_metric_status,
    contains_private_eval_reference,
    read_private_eval_hidden_detail_paths,
    resolve_existing_private_eval_directory,
)
from forersi.workflow_runtimes.exploration_pool import (
    ExplorationItem,
    ExplorationPool,
)
from forersi.workflow_runtimes.exploration_pool.git_lineage import resolve_node_snapshot_ref
from forersi.workflow_runtimes.handoffs.history import session_transcript_text_views_directory
from forersi.workflow_runtimes.handoffs.prompt_filters import format_human_list
from forersi.workflow_runtimes.handoffs.turn_errors import AgentStepSubmissionError
from forersi.workflow_runtimes.knowledge.shared_docs import REFERENCE_LANDMARKS_FILENAME
from forersi.workflow_runtimes.lead_checker_workflow import (
    steer_lead_member_tool,
    submit_lead_checker_task,
)
from forersi.workflow_runtimes.monitoring.session_snapshot import READ_TOOL_TOKENS
from forersi.workflow_runtimes.standards import resolve_principle_paths
from forersi.workflow_runtimes.types import RequiredText
from forersi.workflow_runtimes.workgroup import Workgroup
from forersi.workflow_runtimes.workspaces.change_summary import (
    is_git_workspace_zero_diff,
    resolve_clean_parent_git_commit,
    summarize_artifacts_inventory,
)
from forersi.workflow_runtimes.workspaces.git_repo import SessionGitStore
from forersi.workflow_runtimes.workspaces.provisioning import (
    FINGERPRINT_IGNORED_SUFFIXES,
    FINGERPRINT_SKIPPED_DIRS,
    compute_workspace_fingerprint,
    init_standalone_git_from_fetch,
    is_populated_checkout_directory,
    list_non_ignored_workspace_files,
    preserve_gitignored_symlinks,
    provision_workspace_checkout_readonly,
    remove_provisioned_workspace,
)
from forersi.workflow_runtimes.workspaces.reclamation import acquire_live_clone_source

if TYPE_CHECKING:
    from .workflow import SidecarCheckerWorkflow

type CheckerNextStep = Literal["study", "work", "reflect"]
type CheckerOutcome = Literal["mature", "reference", "retire", "revise"]
type SpotCheckAction = Literal["pass", "revise", "retire"]
type ConclusionValidator = Callable[[ExplorationItem, CheckerOutcome, str], None]

__all__ = [
    "CHECKER_SOFT_WRAPUP_RATIO",
    "REVIEW_HISTORY_DIR_NAME",
    "SPOT_CHECKS_DIR_NAME",
    "SPOT_CHECK_TURN_TIMEOUT_SECONDS",
    "TIMEOUT_DIAGNOSTICS_DIR_NAME",
    "UNATTENDED_CHECKER_TURN_TIMEOUT_SECONDS",
    "WATCHDOG_WAKE_QUEUE_FILENAME",
    "CheckerAgent",
    "CheckerNextStep",
    "CheckerOutcome",
    "ConclusionValidator",
    "CoordinatorAgent",
    "PublicationCandidateSpec",
    "PublicationCheck",
    "PublicationVerdict",
    "SpotCheckAction",
    "SpotCheckVerdict",
    "TaskStopConfirmation",
    "append_watchdog_wake_event",
    "extract_inspected_file_clues",
    "find_persisted_checker_verdict",
    "is_verified_zero_code_diff_candidate",
    "load_prior_checker_verdicts",
    "load_prior_spot_checks",
    "notify_watchdog_review",
    "persist_checker_verdict",
    "persist_spot_check_verdict",
    "provision_verification_workspace",
    "verification_workspace_path",
]

UNATTENDED_CHECKER_TURN_TIMEOUT_SECONDS = 1800.0
SPOT_CHECK_TURN_TIMEOUT_SECONDS = 600.0
CHECKER_SOFT_WRAPUP_RATIO = 0.75
TIMEOUT_DIAGNOSTICS_DIR_NAME = "timeout_diagnostics"
REVIEW_HISTORY_DIR_NAME = "review_history"
SPOT_CHECKS_DIR_NAME = "spot_checks"
WATCHDOG_WAKE_QUEUE_FILENAME = "watchdog_wake_queue.jsonl"
_MAX_TIMEOUT_FILE_CLUES = 64
_DERIVED_SUMMARY_BASENAMES: frozenset[str] = frozenset(
    {"record.md", "exploration_map.md", "report.md"}
)
_LINE_ANCHOR_SUFFIX_RE = re.compile(r"(?:#L\d+(?:-L?\d+)?|:\d+(?:-\d+)?(?::\d+)?)$", re.IGNORECASE)
_VERDICT_APPEND_LOCK = threading.Lock()
_SPOT_CHECK_APPEND_LOCK = threading.Lock()


@dataclass(frozen=True, slots=True)
class PublicationCandidateSpec:
    """Immutable inputs describing one candidate submitted for blind `Checker` review."""

    exploration_id: str
    is_baseline: bool = False
    author_claim_headline: str = ""
    verification_workspace: Path | None = None
    previous_checker_feedback: tuple[str, ...] = ()
    submission_token: str = ""
    is_zero_code_diff: bool = False
    author_family: str | None = None
    reusable_contributions: tuple[str, ...] = ()


class PublicationVerdict(BaseModel):
    """Blind verification verdict for one candidate in `submit_publication_check`."""

    model_config = ConfigDict(extra="forbid")

    exploration_item_id: RequiredText
    next_step: CheckerNextStep = Field(
        description="'study', 'reflect', or 'work' (revise only).",
    )

    @field_validator("next_step", mode="before")
    @classmethod
    def _normalize_legacy_next_step(cls, value: object) -> object:
        if value == "select_direction":
            return "study"
        return value

    outcome: CheckerOutcome = Field(
        description="'mature', 'reference', 'retire', or 'revise' (#0: mature/revise only; 0-diff/pre-commit: never mature).",
    )
    feedback: RequiredText = Field(
        description="Actionable guidance for the Explorer (zero hidden holdout or `.private_eval` paths).",
    )
    reason: RequiredText = Field(
        description="Official node recap, causal evidence, and expectation reconciliation for `record.md` (zero `.private_eval` leakage).",
    )
    inspected_files: list[RequiredText] = Field(
        default_factory=list,
        description=(
            "Primary workspace files, artifacts, or experiment logs read firsthand before deciding "
            "(required non-empty for non-`0-diff` nodes; excludes derived summaries like `record.md` "
            "or `exploration_map.md`)."
        ),
    )
    verified_reusable_contributions: list[RequiredText] = Field(
        default_factory=list,
        description="Reusable assets declared by the Explorer or spotted firsthand that Checker confirmed on disk.",
    )
    falsified_landmark_labels: list[str] = Field(
        default_factory=list,
        description="Disproved `reference_landmarks.json` labels verified firsthand.",
    )
    recalibration_targets: list[str] = Field(
        default_factory=list,
        description="Ancestor node IDs exposed as bug-inflated by a `fix bug` repair (wakes `Watchdog`).",
    )
    watchdog_escalation: str | None = Field(
        default=None,
        description="Optional urgent alert escalating a systemic anomaly, suspected cheating, or harness flaw to `Watchdog`.",
    )

    @property
    def approved(self) -> bool:
        """Return `True` when this candidate settled into the tree (`mature` or `reference`)."""
        return self.outcome in ("mature", "reference")


class TaskStopConfirmation(BaseModel):
    """Independent blind confirmation that a whole-task `stop_conditions` criterion is met."""

    model_config = ConfigDict(extra="forbid")

    stop_condition: RequiredText
    reason: RequiredText


class PublicationCheck(BaseModel):
    """Batch blind verification payload submitted via `submit_publication_check`."""

    model_config = ConfigDict(extra="forbid")

    verdicts: list[PublicationVerdict] = Field(min_length=1)
    stop_confirmation: TaskStopConfirmation | None = None


class SpotCheckVerdict(BaseModel):
    """Clean 3-choice verdict for non-blocking per-node mid-flight spot-checks."""

    model_config = ConfigDict(extra="forbid")

    action: SpotCheckAction = Field(
        description=(
            "One of 3 actions: `'pass'` (healthy hypothesis-driven progress; let Explorer continue), "
            "`'revise'` (deliver direct factual guidance to the node's Explorer; `urgent=false` "
            "sends a non-preemptive mid-turn advisory and `urgent=true` preempts immediately), "
            "or `'retire'` (retire a genuinely poor, dead-loop spinning, or cheating non-`#0` branch)."
        ),
    )
    urgent: bool = Field(
        default=False,
        description=(
            "When `action='revise'`, `true` preempts immediately; `false` sends a non-preemptive "
            "mid-turn advisory steer."
        ),
    )
    inspected_paths: list[RequiredText] = Field(
        default_factory=list,
        description="Firsthand workspace, artifact, or transcript paths inspected before deciding.",
    )
    message: str = Field(
        default="",
        description="Direct plain-language note to the Explorer when `action='revise'` (zero `.private_eval` leaks).",
    )
    reason: RequiredText = Field(
        description="Concise factual observation persisted to `spot_checks/node-<id>.jsonl` (zero `.private_eval` leaks).",
    )
    watchdog_escalation: str | None = Field(
        default=None,
        description="Optional urgent alert escalating a session-wide anomaly or cheating pattern to `Watchdog`.",
    )


@dataclass(slots=True)
class _PublicationReviewRequest:
    """Request-scoped immutable candidate specs and verdict sink for one `verify_publication_batch` call."""

    specs: dict[str, PublicationCandidateSpec]
    conclusion_validator: ConclusionValidator | None
    verdict: PublicationCheck | None = None
    cancelled: bool = False


@dataclass(slots=True)
class _SpotCheckRequest:
    """Request-scoped target node ID and verdict sink for one `spot_check_node` call."""

    exploration_id: str
    checkout_path: Path | None = None
    verdict: SpotCheckVerdict | None = None
    cancelled: bool = False


class CoordinatorAgent(BaseCoordinatorAgent):
    """Entry `Coordinator` for standalone `sidecar-checker` sessions."""

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: SidecarCheckerWorkflow,
    ) -> None:
        super().__init__(
            agent_name,
            workgroup,
            agent_config,
            workflow=workflow,
            coordinator_tools=(
                self.submit_task,
                self.steer_checker,
            ),
        )

    async def submit_task(
        self,
        task_submission: TaskSubmissionInput = None,
        submission_file: SubmissionFileInput = None,
        target_session: str | None = None,
        *,
        workflow: SidecarCheckerWorkflow,
    ) -> dict[str, object]:
        """Submit or update the standalone blind-verification task and validate `target_session`."""
        resolved_target = workflow.validate_standalone_target_session(
            explicit_target=target_session,
            task_submission=task_submission,
            submission_file=submission_file,
        )
        if resolved_target is not None:
            workflow.checkpoint.target_session = str(resolved_target)
        result = await submit_lead_checker_task(
            task_submission,
            submission_file,
            workflow=workflow,
            role_guidance="Allocate `Checker` quota >= 1.",
        )
        if resolved_target is not None:
            return {**result, "target_session": str(resolved_target)}
        return dict(result)

    async def steer_checker(
        self,
        note: RequiredText,
        interpreted_intent: str | None = None,
        expanded_checks: list[str] | None = None,
        *,
        workflow: SidecarCheckerWorkflow,
    ) -> dict[str, str]:
        """Deliver an operator verification focus note to `Checker`."""
        return await steer_lead_member_tool(
            note,
            interpreted_intent=interpreted_intent,
            expanded_checks=expanded_checks,
            workflow=workflow,
        )


class CheckerAgent(BaseAgent):
    """Fresh-context cross-family blind reviewer settling candidates into `mature`, `reference`, `retire`, or `revise`."""

    role_name = "Checker"
    writable = False
    mounts_session_skills = False
    mounts_session_knowledge = False
    allows_team_messaging = False
    turn_timeout_seconds = UNATTENDED_CHECKER_TURN_TIMEOUT_SECONDS
    turn_timeout_retry_limit = 0
    turn_soft_wrapup_ratio = CHECKER_SOFT_WRAPUP_RATIO
    activity_kind = "reviewing"
    publication_tools = ExpectedToolCalls(
        step="check_publication",
        tools=frozenset({"submit_publication_check"}),
    )
    spot_check_tools = ExpectedToolCalls(
        step="spot_check_node",
        tools=frozenset({"submit_spot_check"}),
    )

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: SidecarCheckerWorkflow,
    ) -> None:
        self.workflow = workflow
        self._review_lock = asyncio.Lock()
        self._active_publication_request: _PublicationReviewRequest | None = None
        self._active_spot_check_request: _SpotCheckRequest | None = None
        pub_tool = register_agent_tool(self.submit_publication_check)
        spot_tool = register_agent_tool(self.submit_spot_check)
        super().__init__(
            agent_name,
            workgroup,
            agent_config,
            workflow=workflow,
            tools=[pub_tool, spot_tool],
        )
        self.refresh_system_prompt()

    def _cancel_active_requests(self) -> None:
        """Invalidate and detach any active review or spot-check request before aborting a turn."""
        pub_req = self._active_publication_request
        if pub_req is not None:
            pub_req.cancelled = True
            self._active_publication_request = None
        spot_req = self._active_spot_check_request
        if spot_req is not None:
            spot_req.cancelled = True
            self._active_spot_check_request = None

    async def _abort_timed_out_turn(
        self,
        *,
        timeout_seconds: float,
        step_label: str = "unscoped",
        reason: str | None = None,
    ) -> None:
        """Cancel active request state before killing a timed-out subprocess so late tool calls cannot commit."""
        self._cancel_active_requests()
        await super()._abort_timed_out_turn(
            timeout_seconds=timeout_seconds,
            step_label=step_label,
            reason=reason,
        )

    def active_usage_node_ids(self) -> tuple[str, ...]:
        """Expose candidate exploration ID(s) under blind review or spot-check in the active turn."""
        if self._active_spot_check_request is not None:
            return (self._active_spot_check_request.exploration_id,)
        active_req = self._active_publication_request
        return tuple(active_req.specs) if active_req is not None else ()

    def build_soft_timeout_wrapup_message(
        self,
        *,
        step: str,
        elapsed_seconds: float,
        timeout_seconds: float,
    ) -> str | None:
        """Compose a direct 75% wrap-up notice near the hard blind-review or spot-check wall-clock limit."""
        remaining = max(0, round(timeout_seconds - elapsed_seconds))
        elapsed_int = max(0, round(elapsed_seconds))
        timeout_int = max(1, round(timeout_seconds))
        if self._active_spot_check_request is not None or step == self.spot_check_tools.step:
            eid = (
                self._active_spot_check_request.exploration_id
                if self._active_spot_check_request is not None
                else ""
            )
            target_clause = f" on #{eid}" if eid else ""
            return (
                f"You have ~{remaining}s left ({elapsed_int}s/{timeout_int}s used): "
                f"wrap up new reads{target_clause} and call `submit_spot_check` now "
                f"with your verified firsthand findings (`pass`, `revise`, or `retire`)."
            )
        if self._active_publication_request is None and step != self.publication_tools.step:
            return None
        ids = (
            sorted(self._active_publication_request.specs)
            if self._active_publication_request
            else []
        )
        target_clause = f" for {', '.join(f'#{cid}' for cid in ids)}" if ids else ""
        return (
            f"You have ~{remaining}s left ({elapsed_int}s/{timeout_int}s used): "
            f"wrap up new reads{target_clause} and converge on the primary code and raw "
            f"artifacts you already verified. If a critical check did not finish, state that gap "
            f"honestly with outcome='revise' and call submit_publication_check now."
        )

    def record_turn_timeout_diagnostic(
        self,
        *,
        step: str,
        elapsed_seconds: float,
        timeout_seconds: float,
        soft_wrapup_sent: bool,
    ) -> Path | None:
        """Mark active requests cancelled and persist a structured JSON diagnostic on hard timeout."""
        now_utc = datetime.now(UTC)
        pub_req = self._active_publication_request
        spot_req = self._active_spot_check_request
        if pub_req is not None:
            pub_req.cancelled = True
        if spot_req is not None:
            spot_req.cancelled = True
        calls = self.active_step_calls
        submitted_tools = sorted(calls.successful_tools) if calls is not None else []
        transcript_paths: list[Path] = []
        seen_paths: set[Path] = set()
        for raw_path in self.agent_runtime.conversation_files():
            resolved = raw_path.expanduser().resolve()
            if resolved not in seen_paths and resolved.is_file():
                seen_paths.add(resolved)
                transcript_paths.append(resolved)

        tool_calls_total, non_mcp_tool_calls = _count_active_conversation_tool_calls(
            transcript_paths
        )

        inspected_clues = extract_inspected_file_clues(transcript_paths)
        target_summary: dict[str, object] = {
            "target_session_directory": str(self.workflow.resolve_target_session_dir()),
            "candidate_ids": (
                list(pub_req.specs)
                if pub_req is not None
                else ([spot_req.exploration_id] if spot_req is not None else [])
            ),
        }
        payload: dict[str, object] = {
            "timestamp_utc": now_utc.isoformat(),
            "checker": self.get_full_name(),
            "harness": self.agent_runtime.harness_name,
            "model": self.agent_runtime.agent_config.model,
            "step": step,
            "elapsed_seconds": round(max(0.0, float(elapsed_seconds)), 3),
            "timeout_seconds": round(max(0.0, float(timeout_seconds)), 3),
            "soft_wrapup_sent": bool(soft_wrapup_sent),
            "tool_calls_total": tool_calls_total,
            "non_mcp_tool_calls": non_mcp_tool_calls,
            "submitted_tools": submitted_tools,
            "target": target_summary,
            "inspected_file_clues": list(inspected_clues),
            "transcript_paths": [str(p) for p in transcript_paths],
        }

        diag_dir = self.workflow.workflow_runtime_directory / TIMEOUT_DIAGNOSTICS_DIR_NAME
        safe_agent = (
            "".join(ch if ch.isalnum() or ch in "-_." else "-" for ch in self.agent_name)
            or "checker"
        )
        stamp = now_utc.strftime("%Y%m%dT%H%M%SZ")
        diag_path = (diag_dir / f"{stamp}-{safe_agent}.json").resolve()
        latest_path = (diag_dir / "latest.json").resolve()
        serialized = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
        try:
            diag_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            write_private_text(diag_path, serialized)
            write_private_text(latest_path, serialized)
        except OSError as error:
            logger.warning("Failed to persist Checker timeout diagnostic: {}", error)
            return None
        return diag_path

    def on_turn_timeout_diagnostic_recorded(
        self,
        *,
        step: str,
        elapsed_seconds: float,
        timeout_seconds: float,
        diagnostic_path: Path | None,
    ) -> None:
        """Cancel active request refs on the event loop and signal Watchdog on timeout."""
        _ = timeout_seconds
        self._cancel_active_requests()
        if diagnostic_path is None:
            return
        notify_watchdog_review(
            self.workflow.resolve_target_session_dir(),
            attached_parent=self.workflow.attached_parent,
            reason=(
                f"Checker {self.get_full_name()} timed out on {step} after "
                f"{round(elapsed_seconds)}s (diagnostic: {diagnostic_path})."
            ),
            urgent=True,
            source=self.get_full_name(),
        )

    async def _prepare_fresh_blind_conversation(self) -> None:
        """Archive any prior transcript and guarantee a brand-new zero-history conversation without dropping steers."""
        prior_id = str(self.agent_runtime.native_session_id() or "")
        await self.reset_conversation()
        current_id = str(self.agent_runtime.native_session_id() or "")
        if (prior_id and current_id == prior_id) or self.observed_call_count != 0:
            await self.reset_conversation()

    def build_publication_verification_prompt(
        self,
        specs: Sequence[PublicationCandidateSpec],
        *,
        local_operator_intent_path: Path | None = None,
        steering_feedback: str | None = None,
    ) -> str:
        """Assemble Screen-1 inverted blind-check prompt with clean firsthand paths only."""
        target_dir = self.workflow.resolve_target_session_dir()
        pool = self.workflow.effective_target_pool() or ExplorationPool(target_dir, read_only=True)
        rev = (
            self.workflow.attached_parent.task.current_task
            if self.workflow.attached_parent is not None
            else self.workflow.task.current_task
        )
        stop_conditions = (
            list(rev.task_submission.constraints.stop_conditions) if rev is not None else []
        )
        standards = ", ".join(
            f"`{p}`" for p in resolve_principle_paths(("code_review", "code_style", "ui_copy"))
        )
        task_file_line = (
            f"Task revision file: `{rev.revision_file_path.resolve()}`"
            if rev is not None
            else "No task revision file persisted yet"
        )
        stops_txt = format_human_list(stop_conditions, empty="none declared", code=True)

        eval_workers_cand = target_dir / WorkflowConfig.RUNTIME_DIR_NAME / "eval" / "workers"
        eval_workers_dir = eval_workers_cand.resolve() if eval_workers_cand.is_dir() else None
        private_eval_dir = resolve_existing_private_eval_directory(target_dir)
        landmarks_cand = target_dir / REFERENCE_LANDMARKS_FILENAME
        reference_landmarks_path = landmarks_cand.resolve() if landmarks_cand.is_file() else None

        claims_dir = self.workflow.workflow_runtime_directory / "author_claims"
        claims_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        history_dir = self.workflow.workflow_runtime_directory / REVIEW_HISTORY_DIR_NAME
        history_dir.mkdir(mode=0o700, parents=True, exist_ok=True)

        candidate_entries: list[dict[str, object]] = []
        for spec in specs:
            item = pool.get(spec.exploration_id)
            item_dir = pool.item_directory(spec.exploration_id)
            checkout = (
                spec.verification_workspace
                if spec.verification_workspace is not None
                else (Path(item.code_workspace_path) if item.code_workspace_path else item_dir)
            )
            artifacts_dir = item_dir / "artifacts"
            review_kind_label = (
                "baseline #0 reality calibration"
                if spec.is_baseline
                else "blind candidate settlement (decide mature / reference / retire / revise)"
            )

            claim_file = _write_candidate_author_claim_file(
                claims_dir,
                spec=spec,
                item=item,
                agent_name=self.agent_name,
            )
            prior_file = _write_prior_checker_feedback_file(
                history_dir,
                exploration_id=spec.exploration_id,
                extra_feedback=spec.previous_checker_feedback,
            )
            parent_coordinates = _collect_parent_and_baseline_coordinates(
                pool,
                item,
                is_baseline=spec.is_baseline,
            )
            artifacts_inventory = summarize_artifacts_inventory(artifacts_dir)
            experiment_result_paths: list[str] = [
                f"`{match_p.resolve()}`"
                for match_p in sorted(item_dir.glob("experiment_results.attempt-*.json"))
                if match_p.is_file()
            ]
            hidden_detail_paths = [
                f"`{hp}`"
                for hp in read_private_eval_hidden_detail_paths(target_dir, spec.exploration_id)
            ]

            candidate_entries.append(
                {
                    "exploration_id": spec.exploration_id,
                    "name": item.name,
                    "is_baseline": bool(spec.is_baseline),
                    "review_kind_label": review_kind_label,
                    "checkout_path": checkout,
                    "is_isolated_checkout": spec.verification_workspace is not None,
                    "is_zero_code_diff": bool(spec.is_zero_code_diff and not spec.is_baseline),
                    "parent_coordinates": parent_coordinates,
                    "experiment_result_paths": experiment_result_paths,
                    "hidden_detail_paths": hidden_detail_paths,
                    "artifacts_dir": artifacts_dir,
                    "artifacts_inventory_text": (
                        ", ".join(artifacts_inventory) if artifacts_inventory else "empty"
                    ),
                    "claim_file_path": claim_file,
                    "prior_checker_feedback_path": prior_file,
                    "exploration_record_path": item_dir / item.exploration_record_path,
                }
            )

        primary_eid = specs[0].exploration_id if len(specs) == 1 else None
        all_zero_code_diff = bool(candidate_entries) and all(
            bool(entry["is_zero_code_diff"]) for entry in candidate_entries
        )
        concurrent_reviews = self.workflow.describe_other_inflight_reviews(
            exclude_ids={s.exploration_id for s in specs}
        )
        return self.workflow.render_role_prompt(
            "checker/verify_publication.j2",
            {
                "target_session_directory": target_dir,
                "task_file_line": task_file_line,
                "operator_intent_path": operator_intent_file_path(target_dir),
                "local_operator_intent_path": local_operator_intent_path,
                "steering_feedback": steering_feedback,
                "stop_conditions_text": stops_txt,
                "standards_text": standards,
                "exploration_map_path": (
                    target_dir / "explorations" / "exploration_map.md"
                ).resolve(),
                "reference_landmarks_path": reference_landmarks_path,
                "concurrent_reviews": concurrent_reviews,
                "eval_workers_dir": eval_workers_dir,
                "private_eval_dir": private_eval_dir,
                "candidate_entries": candidate_entries,
                "all_zero_code_diff": all_zero_code_diff,
                "tool": "submit_publication_check",
            },
            exploration_id=primary_eid,
        )

    async def _abort_cancelled_spot_check_turn(self) -> None:
        """Abort an active CLI turn on spot-check cancellation and reset Checker state to idle."""
        await self.abort_cancelled_turn(reason="spot_check_cancelled")

    def build_spot_check_prompt(
        self,
        exploration_id: str,
        *,
        checkout_path: Path,
        active_work_seconds: float,
        local_operator_intent_path: Path | None = None,
        steering_feedback: str | None = None,
    ) -> str:
        """Assemble clean firsthand paths + `text=`/`full=` transcript views for a 30m spot-check."""
        target_dir = self.workflow.resolve_target_session_dir()
        pool = self.workflow.effective_target_pool() or ExplorationPool(target_dir, read_only=True)
        item = pool.get(exploration_id)
        item_dir = pool.item_directory(exploration_id)
        artifacts_dir = item_dir / "artifacts"
        artifacts_inventory = summarize_artifacts_inventory(artifacts_dir)
        hidden_detail_paths = [
            f"`{hp}`" for hp in read_private_eval_hidden_detail_paths(target_dir, exploration_id)
        ]
        text_views_dir = session_transcript_text_views_directory(self.workflow.session_directory)

        transcript_views: list[dict[str, str]] = []
        seat_pairs: list[tuple[str, str]] = []
        if item.workgroup_name and item.explorer_name:
            seat_pairs.append((item.workgroup_name, item.explorer_name))
        if item.experimenter_name:
            seat_pairs.append(("experimenters", item.experimenter_name))
        seen_full: set[Path] = set()
        for wg_name, ag_name in dict.fromkeys(seat_pairs):
            lineage = collect_seat_lineage_transcripts(target_dir, wg_name, ag_name)
            for gen_label, files in lineage[-3:]:
                for raw_file in files:
                    resolved_raw = raw_file.expanduser().resolve()
                    if resolved_raw in seen_full or not resolved_raw.is_file():
                        continue
                    seen_full.add(resolved_raw)
                    text_path, full_path = materialize_transcript_text_view(
                        resolved_raw,
                        output_dir=text_views_dir,
                        stem_hint=f"{wg_name}-{gen_label}-{resolved_raw.stem}",
                    )
                    transcript_views.append(
                        {
                            "seat": f"{wg_name}/{gen_label}",
                            "text_path": str(text_path) if text_path is not None else "",
                            "full_path": str(full_path),
                        }
                    )

        spot_dir = self.workflow.workflow_runtime_directory / SPOT_CHECKS_DIR_NAME
        prior_spot_file = spot_dir / f"node-{_safe_node_token(exploration_id)}.jsonl"
        return self.workflow.render_role_prompt(
            "checker/spot_check_node.j2",
            {
                "target_session_directory": target_dir,
                "operator_intent_path": operator_intent_file_path(target_dir),
                "local_operator_intent_path": local_operator_intent_path,
                "steering_feedback": steering_feedback,
                "exploration_id": exploration_id,
                "node_name": item.name,
                "node_status": item.status,
                "active_work_minutes": max(1, round(active_work_seconds / 60.0)),
                "checkout_path": checkout_path,
                "artifacts_dir": artifacts_dir,
                "artifacts_inventory_text": (
                    ", ".join(artifacts_inventory) if artifacts_inventory else "empty"
                ),
                "hidden_detail_paths": hidden_detail_paths,
                "exploration_map_path": (
                    target_dir / "explorations" / "exploration_map.md"
                ).resolve(),
                "exploration_record_path": item_dir / item.exploration_record_path,
                "transcript_views": transcript_views,
                "prior_spot_checks_path": (
                    str(prior_spot_file.resolve()) if prior_spot_file.is_file() else ""
                ),
                "tool": "submit_spot_check",
            },
            exploration_id=exploration_id,
        )

    async def spot_check_node(
        self,
        exploration_id: str,
        *,
        checkout_path: Path,
        active_work_seconds: float,
    ) -> SpotCheckVerdict:
        """Run a fresh zero-context non-blocking mid-flight spot-check on one active node."""
        async with self._review_lock:
            target_dir = self.workflow.resolve_target_session_dir()
            await self._prepare_fresh_blind_conversation()
            local_intent_path, steering_feedback = await self.workflow.acquire_steering_context(
                self,
                target_dir,
            )
            self.sync_accessible_directories()
            request = _SpotCheckRequest(
                exploration_id=exploration_id,
                checkout_path=checkout_path,
            )
            self._active_spot_check_request = request
            prior_bound = self.temporary_bound_node_ids
            self.temporary_bound_node_ids = (exploration_id,)
            try:
                prompt = await asyncio.to_thread(
                    self.build_spot_check_prompt,
                    exploration_id,
                    checkout_path=checkout_path,
                    active_work_seconds=active_work_seconds,
                    local_operator_intent_path=local_intent_path,
                    steering_feedback=steering_feedback,
                )

                def _spot_retry_prompt() -> str:
                    _, non_mcp_reads = _count_active_conversation_tool_calls(
                        self.agent_runtime.conversation_files()
                    )
                    if non_mcp_reads <= 0:
                        return (
                            "Inspect the node's workspace, artifacts, or transcript timeline "
                            "firsthand before calling `submit_spot_check`."
                        )
                    return "Call `submit_spot_check` now with your verified findings."

                ok = await self.request_submission(
                    prompt,
                    self.spot_check_tools,
                    retry_prompt=_spot_retry_prompt,
                    turn_timeout_seconds=SPOT_CHECK_TURN_TIMEOUT_SECONDS,
                )
                if not ok or request.verdict is None:
                    raise AgentStepSubmissionError(
                        f"{self.get_full_name()} did not call `submit_spot_check`.",
                        agent=self,
                        step=self.spot_check_tools.step,
                    )
                await self.workflow.commit_consumed_steering_feedback(
                    steering_feedback,
                    checker=self,
                )
                return request.verdict
            except asyncio.CancelledError:
                request.cancelled = True
                if self._active_spot_check_request is request:
                    self._active_spot_check_request = None
                if self.state == AgentState.RUNNING or self.agent_runtime.turn_active:
                    await asyncio.shield(self._abort_cancelled_spot_check_turn())
                raise
            finally:
                self.temporary_bound_node_ids = prior_bound
                if self._active_spot_check_request is request:
                    self._active_spot_check_request = None

    async def submit_spot_check(
        self,
        action: SpotCheckAction,
        reason: RequiredText,
        *,
        urgent: bool = False,
        message: str = "",
        inspected_paths: list[RequiredText] | None = None,
        watchdog_escalation: str | None = None,
    ) -> dict[str, object]:
        """Validate and persist a 3-choice (`pass` | `revise` | `retire`) mid-flight spot-check verdict."""
        if self._active_publication_request is not None:
            raise ToolError(
                "This Checker turn is a final `BLIND_CHECK`, not a mid-flight spot-check; "
                "call `submit_publication_check` instead."
            )
        active_req = self._active_spot_check_request
        if active_req is None or active_req.cancelled:
            raise ToolError("No active spot-check is bound on this Checker.")
        self.require_tool_submission("submit_spot_check")
        cleaned_escalation = (watchdog_escalation or "").strip() or None
        try:
            verdict = SpotCheckVerdict(
                action=action,
                urgent=bool(urgent),
                inspected_paths=list(inspected_paths or ()),
                message=message.strip(),
                reason=reason.strip(),
                watchdog_escalation=cleaned_escalation,
            )
        except ValidationError as error:
            raise ToolError(str(error)) from error

        target_dir = self.workflow.resolve_target_session_dir()
        private_eval_dir = resolve_existing_private_eval_directory(target_dir)
        for field_name, text_val in (("message", verdict.message), ("reason", verdict.reason)):
            if contains_private_eval_reference(text_val, private_eval_dir=private_eval_dir):
                raise ToolError(
                    f"Spot-check `{field_name}` must not reference `.private_eval` or private holdout paths."
                )
        if active_req.exploration_id == BASELINE_ID and verdict.action == "retire":
            raise ToolError(
                "Baseline #0 cannot be retired via `retire`; use `action='revise'` "
                "with `urgent=true` for critical `#0` defects."
            )
        if verdict.action == "revise" and not verdict.message:
            raise ToolError("`action='revise'` requires a non-empty plain-language `message`.")

        if verdict.action == "retire":
            conv_files = self.agent_runtime.conversation_files()
            if conv_files:
                total_calls, non_mcp_reads = await asyncio.to_thread(
                    _count_active_conversation_tool_calls,
                    conv_files,
                )
                if total_calls > 0 and non_mcp_reads < 2:
                    raise ToolError(
                        "Retiring an active branch via `submit_spot_check(action='retire')` "
                        "requires at least 2 firsthand inspection reads before deciding "
                        f"(observed {non_mcp_reads} non-submission tool call(s) in this turn)."
                    )
            cleaned_inspected = [
                stripped
                for raw_p in verdict.inspected_paths
                if raw_p and (stripped := _strip_inspected_line_anchor(raw_p))
            ]
            if not cleaned_inspected:
                raise ToolError(
                    "`action='retire'` requires non-empty `inspected_paths` citing actual "
                    "workspace, artifact, or transcript files inspected firsthand."
                )
            pool = self.workflow.effective_target_pool() or ExplorationPool(
                target_dir, read_only=True
            )
            item_dir = pool.item_directory(active_req.exploration_id)
            item_ws: Path | None = None
            with suppress(FileNotFoundError, KeyError):
                live_item = pool.get(active_req.exploration_id)
                if live_item.code_workspace_path:
                    item_ws = Path(live_item.code_workspace_path)
            allowed_roots = [
                root_p
                for root_p in (
                    active_req.checkout_path,
                    item_ws,
                    item_dir,
                    item_dir / "artifacts",
                    target_dir,
                    self.workflow.session_directory,
                    private_eval_dir,
                )
                if root_p is not None and root_p.is_dir()
            ]
            unverified_paths = await asyncio.to_thread(
                _find_unverified_spot_check_paths,
                cleaned_inspected,
                allowed_roots,
            )
            if unverified_paths:
                raise ToolError(
                    "`action='retire'` `inspected_paths` contains path(s) not found inside "
                    f"the session or workspace: {unverified_paths!r}."
                )

        if active_req.cancelled or self._active_spot_check_request is not active_req:
            raise ToolError("Spot-check was cancelled or timed out before verdict commit.")

        spot_dir = self.workflow.workflow_runtime_directory / SPOT_CHECKS_DIR_NAME
        resolved_model = (
            self.agent_runtime.model_selection()[0] or self.agent_runtime.agent_config.model or ""
        )
        path = await asyncio.to_thread(
            persist_spot_check_verdict,
            spot_dir,
            active_req.exploration_id,
            verdict,
            checker_name=self.get_full_name(),
            checker_model=resolved_model,
        )
        if active_req.cancelled or self._active_spot_check_request is not active_req:
            raise ToolError("Spot-check was cancelled or timed out before verdict commit.")
        if verdict.watchdog_escalation:
            await asyncio.to_thread(
                notify_watchdog_review,
                target_dir,
                attached_parent=self.workflow.attached_parent,
                reason=f"Spot-check #{active_req.exploration_id} escalation: {verdict.watchdog_escalation}",
                urgent=True,
                source=self.get_full_name(),
            )
        active_req.verdict = verdict
        return {
            "accepted": True,
            "exploration_id": active_req.exploration_id,
            "action": verdict.action,
            "persisted_to": str(path),
        }

    async def verify_publication_batch(
        self,
        specs: Sequence[PublicationCandidateSpec],
        *,
        validate_conclusion_fn: ConclusionValidator | None = None,
    ) -> PublicationCheck:
        """Run a fresh zero-context blind check on one or more candidate submissions."""
        async with self._review_lock:
            target_dir = self.workflow.resolve_target_session_dir()
            await self._prepare_fresh_blind_conversation()
            local_intent_path, steering_feedback = await self.workflow.acquire_steering_context(
                self,
                target_dir,
            )
            self.sync_accessible_directories()
            request = _PublicationReviewRequest(
                specs={s.exploration_id: s for s in specs},
                conclusion_validator=validate_conclusion_fn,
            )
            self._active_publication_request = request
            prior_bound = self.temporary_bound_node_ids
            self.temporary_bound_node_ids = tuple(
                s.exploration_id for s in specs if s.exploration_id != BASELINE_ID
            )
            pool_for_names = self.workflow.effective_target_pool() or ExplorationPool(
                target_dir, read_only=True
            )
            inflight_entries: list[tuple[str, str, bool, str]] = []
            for spec in specs:
                node_name = ""
                with suppress(FileNotFoundError, OSError):
                    node_name = pool_for_names.get(spec.exploration_id).name
                inflight_entries.append(
                    (
                        spec.exploration_id,
                        self.get_full_name(),
                        spec.is_baseline,
                        node_name,
                    )
                )
            self.workflow.register_inflight_reviews(inflight_entries)
            try:
                prompt = await asyncio.to_thread(
                    self.build_publication_verification_prompt,
                    specs,
                    local_operator_intent_path=local_intent_path,
                    steering_feedback=steering_feedback,
                )

                def _checker_retry_prompt() -> str:
                    _, non_mcp_reads = _count_active_conversation_tool_calls(
                        self.agent_runtime.conversation_files()
                    )
                    if non_mcp_reads <= 0:
                        return (
                            "You have not inspected any raw artifacts or workspace files yet. "
                            "Do not submit a verdict before reading primary evidence firsthand: "
                            "inspect the raw artifacts and changed code now, then call "
                            "`submit_publication_check`."
                        )
                    return (
                        "Call `submit_publication_check` directly now with your verified "
                        "firsthand findings."
                    )

                ok = await self.request_submission(
                    prompt,
                    self.publication_tools,
                    retry_prompt=_checker_retry_prompt,
                )
                if not ok or request.verdict is None:
                    raise AgentStepSubmissionError(
                        f"{self.get_full_name()} did not call `submit_publication_check`.",
                        agent=self,
                        step=self.publication_tools.step,
                    )
                await self.workflow.commit_consumed_steering_feedback(
                    steering_feedback,
                    checker=self,
                )
                return request.verdict
            except asyncio.CancelledError:
                request.cancelled = True
                if self._active_publication_request is request:
                    self._active_publication_request = None
                if self.state == AgentState.RUNNING or self.agent_runtime.turn_active:
                    await asyncio.shield(
                        self.abort_cancelled_turn(reason="publication_review_cancelled")
                    )
                raise
            finally:
                self.workflow.unregister_inflight_reviews([s.exploration_id for s in specs])
                self.temporary_bound_node_ids = prior_bound
                if self._active_publication_request is request:
                    self._active_publication_request = None

    async def submit_publication_check(
        self,
        verdicts: list[PublicationVerdict],
        stop_confirmation: TaskStopConfirmation | None = None,
    ) -> dict[str, object]:
        """Validate, persist `feedback` to disk, and record blind verification verdicts."""
        if self._active_spot_check_request is not None:
            raise ToolError(
                "This Checker turn is a mid-flight spot-check, not a final `BLIND_CHECK`; "
                "call `submit_spot_check` instead."
            )
        active_req = self._active_publication_request
        if active_req is None or active_req.cancelled:
            raise ToolError("No active verification batch is bound on this Checker.")
        self.require_tool_submission("submit_publication_check")
        try:
            check = PublicationCheck(verdicts=verdicts, stop_confirmation=stop_confirmation)
        except ValidationError as error:
            raise ToolError(str(error)) from error

        by_id: dict[str, PublicationVerdict] = {}
        for verdict in check.verdicts:
            normalized_id = verdict.exploration_item_id.strip().lstrip("#")
            if normalized_id in by_id:
                raise ToolError(
                    f"`verdicts` contains duplicate entry for candidate ID `#{normalized_id}`."
                )
            by_id[normalized_id] = verdict
        expected_ids = set(active_req.specs)
        if set(by_id) != expected_ids:
            raise ToolError(
                f"`verdicts` must cover exact candidate IDs {sorted(expected_ids)}, got {sorted(by_id)}."
            )

        target_dir = self.workflow.resolve_target_session_dir()
        pool = self.workflow.effective_target_pool() or ExplorationPool(target_dir, read_only=True)
        has_non_zero_diff = any(
            not (spec.is_zero_code_diff and not spec.is_baseline)
            for spec in active_req.specs.values()
        )
        if has_non_zero_diff:
            conv_files = self.agent_runtime.conversation_files()
            if conv_files:
                total_calls, non_mcp_reads = await asyncio.to_thread(
                    _count_active_conversation_tool_calls,
                    conv_files,
                )
                if total_calls > 0 and non_mcp_reads <= 0:
                    raise ToolError(
                        "Blind verification requires inspecting primary code, raw artifacts, or "
                        "experiment logs firsthand before calling `submit_publication_check` "
                        "(0 non-submission inspection tool reads observed in this review)."
                    )

        private_eval_dir = resolve_existing_private_eval_directory(target_dir)
        normalized_verdicts: list[PublicationVerdict] = []
        for cid, spec in active_req.specs.items():
            verdict = by_id[cid]
            for field_name, text_val in (
                ("feedback", verdict.feedback),
                ("reason", verdict.reason),
            ):
                if contains_private_eval_reference(text_val, private_eval_dir=private_eval_dir):
                    raise ToolError(
                        f"Candidate #{cid} `{field_name}` must not reference `.private_eval` or "
                        "private holdout paths (both `feedback` and `reason` are visible to Explorers)."
                    )
            if spec.is_baseline and verdict.outcome in ("reference", "retire"):
                raise ToolError(
                    "Baseline #0 cannot settle as 'reference' or 'retire'; use outcome='mature' "
                    "once verified or outcome='revise' to send it back."
                )
            if spec.is_zero_code_diff and not spec.is_baseline and verdict.outcome == "mature":
                raise ToolError(
                    f"Candidate #{cid} has host-verified zero code diff against its base snapshot "
                    "and cannot promote to `mature`; settle as `reference` (reusable assets only), "
                    "`revise`, or `retire`."
                )
            item = pool.get(cid)
            if not (spec.is_zero_code_diff and not spec.is_baseline) and verdict.inspected_files:
                cleaned_cited = [
                    stripped
                    for p in verdict.inspected_files
                    if p and (stripped := _strip_inspected_line_anchor(p))
                ]
                primary_inspected = [p for p in cleaned_cited if not _is_derived_summary_path(p)]
                if not primary_inspected:
                    raise ToolError(
                        f"Candidate #{cid} `inspected_files` must include primary files "
                        "(workspace code, raw `artifacts/`, or experiment JSON logs — pure "
                        "derived summaries like `record.md` or `exploration_map.md` do not count)."
                    )
                item_dir = pool.item_directory(cid)
                search_roots = [
                    root_p
                    for root_p in (
                        spec.verification_workspace,
                        Path(item.code_workspace_path) if item.code_workspace_path else None,
                        item_dir,
                        item_dir / "artifacts",
                        target_dir,
                        private_eval_dir,
                    )
                    if root_p is not None and root_p.is_dir()
                ]
                missing_paths = await asyncio.to_thread(
                    _find_missing_inspected_paths,
                    primary_inspected,
                    search_roots,
                )
                if missing_paths:
                    raise ToolError(
                        f"Candidate #{cid} `inspected_files` contains path(s) not found on disk: "
                        f"{missing_paths!r}."
                    )
            if verdict.outcome in ("mature", "reference", "retire") and verdict.next_step not in (
                "study",
                "reflect",
            ):
                raise ToolError(
                    f"Candidate #{cid} has outcome={verdict.outcome!r}; route next_step to "
                    "'study' or 'reflect' (use outcome='revise' to keep working on it)."
                )
            if verdict.outcome == "revise" and verdict.next_step not in (
                "work",
                "reflect",
                "study",
            ):
                raise ToolError(
                    f"Candidate #{cid} has outcome='revise'; route next_step to one of ('work', 'reflect', 'study')."
                )
            if (
                verdict.outcome in ("mature", "reference")
                and active_req.conclusion_validator is not None
            ):
                try:
                    await asyncio.to_thread(
                        active_req.conclusion_validator,
                        item,
                        verdict.outcome,
                        verdict.reason,
                    )
                except ValueError as error:
                    raise ToolError(str(error)) from error
            cleaned_escalation = (
                verdict.watchdog_escalation.strip()
                if verdict.watchdog_escalation and verdict.watchdog_escalation.strip()
                else None
            )
            normalized_verdicts.append(
                verdict.model_copy(
                    update={
                        "exploration_item_id": cid,
                        "watchdog_escalation": cleaned_escalation,
                    }
                )
            )

        rev = (
            self.workflow.attached_parent.task.current_task
            if self.workflow.attached_parent is not None
            else self.workflow.task.current_task
        )
        allowed_stops = (
            list(rev.task_submission.constraints.stop_conditions) if rev is not None else []
        )
        if check.stop_confirmation is not None:
            if not any(v.outcome == "mature" for v in normalized_verdicts):
                raise ToolError(
                    "Cannot confirm `stop_confirmation` without a `mature` candidate verdict."
                )
            if allowed_stops and check.stop_confirmation.stop_condition not in allowed_stops:
                raise ToolError(
                    f"`stop_confirmation.stop_condition` must match one of {allowed_stops!r}."
                )

        # Serialize final verdict persistence cleanly across parallel Checkers.
        history_dir = self.workflow.workflow_runtime_directory / REVIEW_HISTORY_DIR_NAME
        resolved_model = (
            self.agent_runtime.model_selection()[0] or self.agent_runtime.agent_config.model or ""
        )
        checker_harness = canonical_harness_name(self.agent_runtime.agent_config.harness)
        checker_family = infer_model_family(checker_harness, resolved_model)
        async with self.workflow._verdict_commit_lock:
            if active_req.cancelled or self._active_publication_request is not active_req:
                raise ToolError(
                    "Verification batch was cancelled or timed out before verdict commit."
                )
            for verdict in normalized_verdicts:
                spec_for_verdict = active_req.specs.get(verdict.exploration_item_id)
                author_family = (
                    spec_for_verdict.author_family if spec_for_verdict is not None else None
                )
                await asyncio.to_thread(
                    persist_checker_verdict,
                    history_dir,
                    verdict,
                    checker_name=self.get_full_name(),
                    checker_model=resolved_model,
                    author_family=author_family,
                    checker_family=checker_family,
                    submission_token=(
                        spec_for_verdict.submission_token if spec_for_verdict is not None else ""
                    ),
                    stop_confirmation=check.stop_confirmation,
                )
                if verdict.watchdog_escalation:
                    await asyncio.to_thread(
                        notify_watchdog_review,
                        target_dir,
                        attached_parent=self.workflow.attached_parent,
                        reason=(
                            f"Checker #{verdict.exploration_item_id} ({verdict.outcome}) "
                            f"escalation: {verdict.watchdog_escalation}"
                        ),
                        urgent=True,
                        source=self.get_full_name(),
                    )
                if verdict.recalibration_targets:
                    targets_str = ", ".join(
                        f"#{t.strip().lstrip('#')}"
                        for t in verdict.recalibration_targets
                        if t.strip().lstrip("#")
                    )
                    if targets_str:
                        await asyncio.to_thread(
                            notify_watchdog_review,
                            target_dir,
                            attached_parent=self.workflow.attached_parent,
                            reason=(
                                f"Checker #{verdict.exploration_item_id} ({verdict.outcome}) "
                                f"flagged recalibration targets: {targets_str}"
                            ),
                            urgent=True,
                            source=self.get_full_name(),
                        )

            active_req.verdict = PublicationCheck(
                verdicts=normalized_verdicts,
                stop_confirmation=check.stop_confirmation,
            )
        return {
            "recorded": True,
            "count": len(normalized_verdicts),
            "next": "Verdict persisted; conclude immediately in one brief sentence.",
        }


def _strip_inspected_line_anchor(raw_path: str) -> str:
    """Strip quotes and trailing `:line`, `:start-end`, or `#Lstart-Lend` suffixes from a cited path."""
    cleaned = raw_path.strip().strip("`'\"")
    if not cleaned:
        return ""
    return _LINE_ANCHOR_SUFFIX_RE.sub("", cleaned).strip()


def _is_derived_summary_path(raw_path: str) -> bool:
    """Return `True` when `raw_path` refers only to a derived summary file rather than primary evidence."""
    cleaned = _strip_inspected_line_anchor(raw_path)
    if not cleaned:
        return True
    name = Path(cleaned).name.lower()
    if name in _DERIVED_SUMMARY_BASENAMES:
        return True
    if name.startswith("candidate-") and name.endswith(".md"):
        return True
    return name.startswith("node-") and name.endswith("-prior.md")


def _find_missing_inspected_paths(
    raw_paths: Sequence[str],
    search_roots: Sequence[Path],
) -> list[str]:
    """Return cited `inspected_files` paths that do not exist under any allowed root on disk."""
    missing: list[str] = []
    for raw in raw_paths:
        cleaned = _strip_inspected_line_anchor(raw)
        if not cleaned:
            continue
        candidate = Path(cleaned).expanduser()
        if candidate.is_absolute():
            if not candidate.exists():
                missing.append(raw)
            continue
        if not any((root / candidate).exists() for root in search_roots):
            missing.append(raw)
    return missing


def _find_unverified_spot_check_paths(
    raw_paths: Sequence[str],
    allowed_roots: Sequence[Path],
) -> list[str]:
    """Return cited `inspected_paths` that do not exist inside any allowed session or workspace root."""
    resolved_roots = tuple(root.expanduser().resolve() for root in allowed_roots)
    invalid: list[str] = []
    for raw in raw_paths:
        cleaned = _strip_inspected_line_anchor(raw)
        if not cleaned:
            continue
        candidate = Path(cleaned).expanduser()
        if candidate.is_absolute():
            try:
                resolved_cand = candidate.resolve()
            except OSError:
                invalid.append(raw)
                continue
            if not resolved_cand.exists() or not any(
                resolved_cand.is_relative_to(root) for root in resolved_roots
            ):
                invalid.append(raw)
            continue
        matched = False
        for root in resolved_roots:
            try:
                resolved_cand = (root / candidate).resolve()
            except OSError:
                continue
            if resolved_cand.exists() and resolved_cand.is_relative_to(root):
                matched = True
                break
        if not matched:
            invalid.append(raw)
    return invalid


def append_watchdog_wake_event(
    target_session_directory: Path,
    *,
    reason: str,
    urgent: bool = False,
    source: str = "sidecar-checker",
) -> Path | None:
    """Atomically persist one wake signal into `<target>/runtime/workflow/watchdog_wake_queue.jsonl`."""
    cleaned = reason.strip()
    if not cleaned:
        return None
    queue_path = (
        target_session_directory.expanduser().resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / WATCHDOG_WAKE_QUEUE_FILENAME
    )
    row = {
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "source": source.strip() or "sidecar-checker",
        "urgent": bool(urgent),
        "reason": cleaned,
    }
    encoded = (json.dumps(row, ensure_ascii=False) + "\n").encode("utf-8")
    try:
        queue_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with exclusive_file_lock(queue_path.with_suffix(".jsonl.lock")):
            fd = os.open(queue_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            try:
                os.write(fd, encoded)
            finally:
                os.close(fd)
        return queue_path
    except OSError as error:
        logger.warning("Failed to append Watchdog wake event to {}: {}", queue_path, error)
        return None


def notify_watchdog_review(
    target_session_directory: Path,
    *,
    attached_parent: Any | None = None,
    reason: str,
    urgent: bool = False,
    source: str = "sidecar-checker",
) -> Path | None:
    """Trigger in-process parent Watchdog wakeup when attached, or persist to `watchdog_wake_queue.jsonl`."""
    cleaned = reason.strip()
    if not cleaned:
        return None
    notify_fn = (
        getattr(attached_parent, "request_watchdog_review", None)
        if attached_parent is not None
        else None
    )
    if callable(notify_fn):
        notify_fn(cleaned, urgent=urgent)
        return None
    return append_watchdog_wake_event(
        target_session_directory,
        reason=cleaned,
        urgent=urgent,
        source=source,
    )


def is_verified_zero_code_diff_candidate(
    pool: ExplorationPool,
    item: ExplorationItem,
    *,
    is_baseline: bool = False,
) -> bool:
    """Return `True` when host evidence unambiguously confirms zero code diff vs any declared base snapshot.

    Never returns `True` for `#0` baseline. Falls back to `False` (full blind review) whenever
    base resolution, fingerprints, or host diffs are ambiguous.
    """
    eid = (item.exploration_id or "").strip()
    if is_baseline or eid == BASELINE_ID:
        return False

    unique_parents = tuple(
        dict.fromkeys(
            clean_pid
            for raw_pid in item.parent_exploration_ids
            if raw_pid and (clean_pid := raw_pid.strip().lstrip("#"))
        )
    )
    prov_pid = (item.provisioned_from_parent_id or "").strip().lstrip("#")
    anchor_ids = tuple(dict.fromkeys((*unique_parents, *((prov_pid,) if prov_pid else ()))))
    raw_ws = (item.code_workspace_path or "").strip()
    if not raw_ws:
        return False
    ws_path = Path(raw_ws)

    if not ws_path.is_dir():
        return False

    if not is_populated_checkout_directory(ws_path):
        return True

    if not (ws_path / ".git").exists() and not list_non_ignored_workspace_files(
        ws_path,
        skipped_dirs=FINGERPRINT_SKIPPED_DIRS,
        ignored_suffixes=FINGERPRINT_IGNORED_SUFFIXES,
        skip_egg_info=True,
    ):
        return True

    cand_fp = compute_workspace_fingerprint(ws_path)
    git_store = SessionGitStore(pool.workspace)
    if git_store.exists() and cand_fp is not None:
        if not anchor_ids:
            if (
                start_tree := git_store.resolve_tree(git_store.START_REF)
            ) is not None and cand_fp == f"git-tree:{start_tree}":
                return True
        else:
            for anchor_id in anchor_ids:
                with suppress(ValueError):
                    if (
                        anchor_tree := git_store.resolve_tree(git_store.node_ref(anchor_id))
                    ) is not None and cand_fp == f"git-tree:{anchor_tree}":
                        return True
    if not anchor_ids:
        # Independent roots (`parent=[]`) are 0-diff ONLY when unpopulated (checked above),
        # unchanged relative to an explicit `reused_from` source, or identical in fingerprint to `#0`.
        reused_id = (item.reused_from or "").strip().lstrip("#")
        if reused_id:
            with suppress(FileNotFoundError, KeyError):
                reused_item = pool.get(reused_id)
                reused_ws = (
                    Path(reused_item.code_workspace_path)
                    if reused_item.code_workspace_path
                    and is_populated_checkout_directory(reused_item.code_workspace_path)
                    else None
                )
                reused_fp = (
                    reused_item.verified_workspace_fingerprint
                    or (compute_workspace_fingerprint(reused_ws) if reused_ws is not None else None)
                    or reused_item.submitted_workspace_fingerprint
                )
                if cand_fp is not None and reused_fp is not None and cand_fp == reused_fp:
                    return True
                clean_reused_commit = resolve_clean_parent_git_commit(
                    ws_path,
                    baseline_workspace_path=reused_ws,
                    baseline_fingerprint=reused_fp,
                )
                if (
                    clean_reused_commit is not None
                    and is_git_workspace_zero_diff(ws_path, diff_ref=clean_reused_commit) is True
                ):
                    return True
        with suppress(FileNotFoundError, KeyError):
            base_item = pool.get(BASELINE_ID)
            base_ws = (
                Path(base_item.code_workspace_path)
                if base_item.code_workspace_path
                and is_populated_checkout_directory(base_item.code_workspace_path)
                else None
            )
            base_fp = (
                base_item.verified_workspace_fingerprint
                or (compute_workspace_fingerprint(base_ws) if base_ws is not None else None)
                or base_item.submitted_workspace_fingerprint
            )
            if cand_fp is not None and base_fp is not None and cand_fp == base_fp:
                return True
        return False

    for anchor_id in anchor_ids:
        try:
            parent_item = pool.get(anchor_id)
        except (FileNotFoundError, KeyError):
            continue
        parent_ws = (
            Path(parent_item.code_workspace_path)
            if parent_item.code_workspace_path
            and is_populated_checkout_directory(parent_item.code_workspace_path)
            else None
        )
        parent_fp = (
            parent_item.verified_workspace_fingerprint
            or (compute_workspace_fingerprint(parent_ws) if parent_ws is not None else None)
            or parent_item.submitted_workspace_fingerprint
        )
        if cand_fp is not None and parent_fp is not None and cand_fp == parent_fp:
            return True
        clean_parent_commit = resolve_clean_parent_git_commit(
            ws_path,
            baseline_workspace_path=parent_ws,
            baseline_fingerprint=parent_fp,
        )
        if clean_parent_commit is not None:
            if is_git_workspace_zero_diff(ws_path, diff_ref=clean_parent_commit) is True:
                return True
        elif (
            (snap := resolve_node_snapshot_ref(pool, anchor_id)) is not None
            and snap.commit_sha
            and is_git_workspace_zero_diff(ws_path, diff_ref=snap.commit_sha) is True
        ):
            return True

    return False


def _is_internal_checker_submission_tool(name: str, args: object) -> bool:
    """Return `True` when `(name, args)` is an internal ForeRSI submission tool rather than inspection."""
    low = name.strip().lower()
    if low == "call_mcp_tool":
        payload = args
        if isinstance(payload, str):
            with suppress(ValueError):
                payload = json.loads(payload)
        if isinstance(payload, dict):
            tool_name = (
                str(
                    payload.get("ToolName") or payload.get("tool_name") or payload.get("name") or ""
                )
                .strip()
                .lower()
            )
            server_name = (
                str(payload.get("ServerName") or payload.get("server_name") or "").strip().lower()
            )
            if (
                tool_name.startswith("submit_")
                or "submit_publication_check" in tool_name
                or "submit_spot_check" in tool_name
                or server_name == "forersi"
            ):
                return True
        return False
    return (
        low.startswith(("submit_", "mcp__forersi__", "mcp_frsi_", "forersi"))
        or "submit_publication_check" in low
        or "submit_spot_check" in low
    )


def _count_active_conversation_tool_calls(
    transcript_paths: Sequence[Path],
) -> tuple[int, int]:
    """Count `(total_tool_calls, inspection_tool_calls)` strictly within the active review's transcripts."""
    total = 0
    inspection_reads = 0
    for name, args in iter_transcript_tool_calls(transcript_paths):
        total += 1
        if not _is_internal_checker_submission_tool(name, args):
            inspection_reads += 1
    return total, inspection_reads


def _collect_parent_and_baseline_coordinates(
    pool: ExplorationPool,
    item: ExplorationItem,
    *,
    is_baseline: bool,
) -> list[str]:
    """Return clean read-only workspace paths / native Git snapshot refs for parent(s) and `#0`."""
    if is_baseline:
        return []
    coords: list[str] = []
    ordered_ids = list(
        dict.fromkeys(
            [
                *([item.provisioned_from_parent_id] if item.provisioned_from_parent_id else []),
                *item.parent_exploration_ids,
                BASELINE_ID,
            ]
        )
    )
    for aid in ordered_ids:
        if not aid or aid == item.exploration_id:
            continue
        with suppress(FileNotFoundError, KeyError):
            anc = pool.get(aid)
            role_tag = "baseline #0" if aid == BASELINE_ID else f"parent #{aid}"
            if anc.code_workspace_path and Path(anc.code_workspace_path).is_dir():
                coords.append(f"{role_tag}: `{Path(anc.code_workspace_path).resolve()}`")
            elif (snap := resolve_node_snapshot_ref(pool, aid)) is not None:
                coords.append(f"{role_tag}: git ref `{snap.ref_name}` ({snap.commit_sha[:12]})")
    return coords


def persist_spot_check_verdict(
    spot_checks_dir: Path,
    exploration_id: str,
    verdict: SpotCheckVerdict,
    *,
    checker_name: str,
    checker_model: str = "",
) -> Path:
    """Atomically append one spot-check verdict to `<spot_checks_dir>/node-<id>.jsonl`."""
    spot_checks_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = (spot_checks_dir / f"node-{_safe_node_token(exploration_id)}.jsonl").resolve()
    with _SPOT_CHECK_APPEND_LOCK:
        prior = load_prior_spot_checks(spot_checks_dir, exploration_id)
        row: dict[str, object] = {
            "round": len(prior) + 1,
            "timestamp_utc": datetime.now(UTC).isoformat(),
            "checker": checker_name,
            "model": checker_model,
            "action": verdict.action,
            "urgent": verdict.urgent,
            "inspected_paths": list(verdict.inspected_paths),
            "message": verdict.message,
            "reason": verdict.reason,
        }
        if verdict.watchdog_escalation:
            row["watchdog_escalation"] = verdict.watchdog_escalation
        encoded = (json.dumps(row, ensure_ascii=False) + "\n").encode("utf-8")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.write(fd, encoded)
        finally:
            os.close(fd)
    return path


def load_prior_spot_checks(
    spot_checks_dir: Path,
    exploration_id: str,
) -> list[dict[str, object]]:
    """Load persisted mid-flight spot-check records for `exploration_id` in chronological order."""
    path = spot_checks_dir / f"node-{_safe_node_token(exploration_id)}.jsonl"
    if not path.is_file():
        return []
    rows: list[dict[str, object]] = []
    with suppress(OSError, UnicodeError):
        for raw_line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            stripped = raw_line.strip()
            if not stripped:
                continue
            with suppress(ValueError):
                parsed = json.loads(stripped)
                if isinstance(parsed, dict):
                    rows.append(parsed)
    return rows


def _safe_node_token(exploration_id: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "-_." else "-" for ch in exploration_id) or "item"


def persist_checker_verdict(
    history_dir: Path,
    verdict: PublicationVerdict,
    *,
    checker_name: str,
    checker_model: str = "",
    author_family: str | None = None,
    checker_family: str | None = None,
    submission_token: str = "",
    stop_confirmation: TaskStopConfirmation | None = None,
) -> Path:
    """Atomically append one durable verdict record to `<history_dir>/node-<id>.jsonl`."""
    history_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = (history_dir / f"node-{_safe_node_token(verdict.exploration_item_id)}.jsonl").resolve()
    with _VERDICT_APPEND_LOCK:
        prior = load_prior_checker_verdicts(history_dir, verdict.exploration_item_id)
        norm_author_family = (author_family or "").strip() or None
        norm_checker_family = (checker_family or "").strip() or None
        cross_family = (
            norm_author_family != norm_checker_family
            if (norm_author_family is not None and norm_checker_family is not None)
            else None
        )
        row: dict[str, object] = {
            "round": len(prior) + 1,
            "timestamp_utc": datetime.now(UTC).isoformat(),
            "checker": checker_name,
            "model": checker_model,
            "author_family": norm_author_family,
            "checker_family": norm_checker_family,
            "cross_family": cross_family,
            "outcome": verdict.outcome,
            "next_step": verdict.next_step,
            "feedback": verdict.feedback,
            "reason": verdict.reason,
        }
        if verdict.inspected_files:
            row["inspected_files"] = list(verdict.inspected_files)
        if verdict.verified_reusable_contributions:
            row["verified_reusable_contributions"] = list(verdict.verified_reusable_contributions)
        if verdict.falsified_landmark_labels:
            row["falsified_landmark_labels"] = list(verdict.falsified_landmark_labels)
        if verdict.recalibration_targets:
            row["recalibration_targets"] = list(verdict.recalibration_targets)
        if verdict.watchdog_escalation:
            row["watchdog_escalation"] = verdict.watchdog_escalation
        if submission_token.strip():
            row["submission_token"] = submission_token.strip()
        if stop_confirmation is not None:
            row["stop_confirmation"] = stop_confirmation.model_dump(mode="json")
        encoded = (json.dumps(row, ensure_ascii=False) + "\n").encode("utf-8")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.write(fd, encoded)
        finally:
            os.close(fd)
    return path


def find_persisted_checker_verdict(
    history_dir: Path,
    exploration_id: str,
    submission_token: str,
) -> tuple[PublicationVerdict, TaskStopConfirmation | None, str, str | None] | None:
    """Look up a previously persisted verdict matching `(exploration_id, submission_token)`."""
    cleaned_token = submission_token.strip()
    if not cleaned_token:
        return None
    for row in reversed(load_prior_checker_verdicts(history_dir, exploration_id)):
        if str(row.get("submission_token") or "").strip() != cleaned_token:
            continue
        with suppress(ValidationError, TypeError, ValueError):
            raw_inspected = row.get("inspected_files")
            raw_reusable = row.get("verified_reusable_contributions")
            raw_falsified = row.get("falsified_landmark_labels")
            raw_recal = row.get("recalibration_targets")
            raw_esc = row.get("watchdog_escalation")
            verdict = PublicationVerdict.model_validate(
                {
                    "exploration_item_id": exploration_id,
                    "next_step": row.get("next_step"),
                    "outcome": row.get("outcome"),
                    "feedback": row.get("feedback"),
                    "reason": row.get("reason"),
                    "inspected_files": (
                        list(raw_inspected) if isinstance(raw_inspected, list) else []
                    ),
                    "verified_reusable_contributions": (
                        list(raw_reusable) if isinstance(raw_reusable, list) else []
                    ),
                    "falsified_landmark_labels": (
                        list(raw_falsified) if isinstance(raw_falsified, list) else []
                    ),
                    "recalibration_targets": (
                        list(raw_recal) if isinstance(raw_recal, list) else []
                    ),
                    "watchdog_escalation": (
                        str(raw_esc).strip()
                        if isinstance(raw_esc, str) and raw_esc.strip()
                        else None
                    ),
                }
            )
            raw_stop = row.get("stop_confirmation")
            stop_conf = (
                TaskStopConfirmation.model_validate(raw_stop)
                if isinstance(raw_stop, dict)
                else None
            )
            checker_name = (
                str(row.get("checker") or "checkers/checker-replay").strip()
                or "checkers/checker-replay"
            )
            raw_model = str(row.get("model") or "").strip() or None
            return verdict, stop_conf, checker_name, raw_model
    return None


def load_prior_checker_verdicts(
    history_dir: Path,
    exploration_id: str,
) -> list[dict[str, object]]:
    """Load persisted prior Checker rounds for `exploration_id` in chronological order."""
    path = history_dir / f"node-{_safe_node_token(exploration_id)}.jsonl"
    if not path.is_file():
        return []
    rows: list[dict[str, object]] = []
    with suppress(OSError, UnicodeError):
        for raw_line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            stripped = raw_line.strip()
            if not stripped:
                continue
            with suppress(ValueError):
                parsed = json.loads(stripped)
                if isinstance(parsed, dict):
                    rows.append(parsed)
    return rows


def _write_prior_checker_feedback_file(
    history_dir: Path,
    *,
    exploration_id: str,
    extra_feedback: Sequence[str] = (),
) -> Path | None:
    """Write a post-inspection Markdown summary of prior Checker rounds when re-reviewing a node."""
    prior_rows = load_prior_checker_verdicts(history_dir, exploration_id)
    extra_clean = [note.strip() for note in extra_feedback if note and note.strip()]
    if not prior_rows and not extra_clean:
        return None
    lines = [
        f"# Prior Checker Review History for Candidate #{exploration_id}",
        "",
        "Open this file only after inspecting the current code and raw artifacts directly.",
        "Use it to keep standards consistent across review rounds and avoid ping-ponging the Explorer.",
    ]
    for row in prior_rows:
        lines.extend(
            [
                "",
                f"## Round {row.get('round', '?')} ({row.get('outcome', '')} -> {row.get('next_step', '')})",
                f"- Feedback given to Explorer: {row.get('feedback', '')}",
                f"- Firsthand basis: {row.get('reason', '')}",
            ]
        )
    if extra_clean:
        lines.extend(["", "## Additional Prior Review Notes", *[f"- {n}" for n in extra_clean]])
    out_path = (history_dir / f"node-{_safe_node_token(exploration_id)}-prior.md").resolve()
    write_private_text(out_path, "\n".join(lines).rstrip() + "\n")
    return out_path


def _write_candidate_author_claim_file(
    claims_dir: Path,
    *,
    spec: PublicationCandidateSpec,
    item: ExplorationItem,
    agent_name: str = "checker",
) -> Path:
    """Persist untrusted author plan, expectation, and claim text outside Screen-1."""
    safe_agent = (
        "".join(ch if ch.isalnum() or ch in "-_." else "-" for ch in agent_name) or "checker"
    )
    claim_path = (
        claims_dir / f"candidate-{safe_agent}-{_safe_node_token(spec.exploration_id)}.md"
    ).resolve()
    sections = [
        f"# Untrusted Author Plan, Expectation & Claims to Reconcile: Candidate #{spec.exploration_id} ({item.name})",
        "",
        "## Author Original Plan & Expectation",
        item.description.strip() or "(none supplied)",
        *(
            ["", "## Stated Expected Outcome", item.expected_outcome.strip()]
            if (getattr(item, "expected_outcome", None) or "").strip()
            else []
        ),
        "",
        "## Author Claim Summary",
        spec.author_claim_headline.strip() or "(none supplied)",
    ]
    if item.target_metrics:
        achieved_by_key: dict[tuple[str, str], float] = {}
        for m in item.measurements:
            if m.status in ("valid", "reference") and m.value is not None:
                achieved_by_key[m.condition.strip().lower(), m.metric.strip().lower()] = float(
                    m.value
                )
        for rec in item.experiment_results:
            if classify_experiment_result_metric_status(rec) not in ("valid", "reference"):
                continue
            lbl_low = rec.label.strip().lower()
            for k, v in rec.metrics.items():
                achieved_by_key[lbl_low, k.strip().lower()] = float(v)
        target_rows: list[str] = []
        for tm in item.target_metrics:
            if tm.expected_value is None:
                continue
            val = achieved_by_key.get((tm.condition.strip().lower(), tm.metric.strip().lower()))
            u_s = f" {tm.unit}" if tm.unit else ""
            ach_s = f"{val:g}{u_s}" if val is not None else "not measured"
            target_rows.append(
                f"- `{tm.condition} / {tm.metric}`: expected {tm.expected_value:g}{u_s}, achieved {ach_s}"
            )
        if target_rows:
            sections.extend(["", "## Declared Target vs Achieved", *target_rows])
    if item.causal_notes.strip():
        sections.extend(["", "## Author Causal Notes", item.causal_notes.strip()])
    declared_reusable = list(
        dict.fromkeys(
            entry.strip()
            for entry in (*spec.reusable_contributions, *item.reusable_contributions)
            if isinstance(entry, str) and entry.strip()
        )
    )
    if declared_reusable:
        sections.extend(
            [
                "",
                "## Declared Reusable Contributions (Verify Firsthand & Confirm via `verified_reusable_contributions`)",
                *(f"- {entry}" for entry in declared_reusable),
            ]
        )
    write_private_text(claim_path, "\n".join(sections).rstrip() + "\n")
    return claim_path


def verification_workspace_path(
    sidecar_workspaces_dir: Path,
    *,
    sequence_number: int,
    exploration_id: str,
) -> Path:
    """Return the deterministic verification checkout path `<sidecar>/workspaces/<n>-verify-node-<id>`."""
    workspaces_root = sidecar_workspaces_dir.resolve()
    safe_id = _safe_node_token(exploration_id)
    target = (workspaces_root / f"{sequence_number}-verify-node-{safe_id}").resolve()
    if not target.is_relative_to(workspaces_root) or target == workspaces_root:
        raise ValueError(
            f"Refusing verification workspace outside {workspaces_root} for exploration {exploration_id!r}."
        )
    return target


def provision_verification_workspace(
    sidecar_workspaces_dir: Path,
    source_workspace: Path,
    *,
    sequence_number: int,
    exploration_id: str,
    target_session_dir: Path | None = None,
    allow_transient_snapshot: bool = False,
) -> Path | None:
    """Create a write-isolated verification worktree `<sidecar>/workspaces/<n>-verify-node-<id>/`."""
    target = verification_workspace_path(
        sidecar_workspaces_dir,
        sequence_number=sequence_number,
        exploration_id=exploration_id,
    )
    remove_provisioned_workspace(target)
    target.parent.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)

    if target_session_dir is not None:
        store = SessionGitStore(target_session_dir)
        if store.exists():
            chosen_ref: str | None = None
            with suppress(ValueError):
                pend = store.pending_ref(exploration_id)
                node = store.node_ref(exploration_id)
                if source_workspace.is_dir():
                    live_fp = compute_workspace_fingerprint(source_workspace)
                    for cand in (pend, node):
                        if (
                            cand_tree := store.resolve_tree(cand)
                        ) is not None and live_fp == f"git-tree:{cand_tree}":
                            chosen_ref = cand
                            break
                    if chosen_ref is None and allow_transient_snapshot:
                        with suppress(OSError, ValueError, subprocess.SubprocessError):
                            store.commit_node_ref(
                                source_workspace,
                                pend,
                                message=f"ForeRSI transient review #{exploration_id}",
                            )
                            chosen_ref = pend
                else:
                    for cand in (pend, node):
                        if store.resolve_ref(cand) is not None:
                            chosen_ref = cand
                            break
            if chosen_ref is not None:
                if allow_transient_snapshot:
                    try:
                        store.open_isolated_review_worktree(chosen_ref, target)
                        if source_workspace.is_dir():
                            preserve_gitignored_symlinks(source_workspace, target)
                        return target
                    except (OSError, ValueError, subprocess.SubprocessError) as error:
                        logger.warning(
                            "Falling back from SessionGitStore review worktree for #{}: {}",
                            exploration_id,
                            error,
                        )
                        with suppress(OSError, subprocess.SubprocessError):
                            store.remove_worktree(target)
                elif not source_workspace.is_dir():
                    # Standalone `--reference` mode: zero writes to target `<session>/runtime/repo.git`.
                    commit_sha = store.resolve_ref(chosen_ref)
                    if (
                        commit_sha is not None
                        and init_standalone_git_from_fetch(
                            target,
                            store.repo_dir,
                            chosen_ref,
                            target_ref=commit_sha,
                            fallback_fetch_head=True,
                            overwrite_non_empty=True,
                        )
                        is not None
                    ):
                        return target

    if not source_workspace.is_dir():
        return None
    with acquire_live_clone_source(source_workspace) as pinned:
        if not pinned:
            return None
        provision_workspace_checkout_readonly(source_workspace, target, allow_alternates=True)
    return target


def _extract_path_candidates_from_mapping(payload: dict[str, object]) -> list[str]:
    found: list[str] = []
    for key in (
        "path",
        "Path",
        "file_path",
        "filePath",
        "filename",
        "target_file",
        "TargetFile",
        "AbsolutePath",
        "directory",
        "DirectoryPath",
    ):
        raw = payload.get(key)
        if isinstance(raw, str) and (cleaned := raw.strip()):
            found.append(cleaned)
    return found


def extract_inspected_file_clues(
    transcript_paths: Sequence[Path],
    *,
    limit: int = _MAX_TIMEOUT_FILE_CLUES,
) -> tuple[str, ...]:
    """Scan active Checker JSONL transcripts for read/inspect file path clues."""
    clues: list[str] = []
    seen: set[str] = set()
    for name, args in iter_transcript_tool_calls(transcript_paths):
        if len(clues) >= limit:
            break
        low_name = name.strip().lower().rsplit(".", 1)[-1].rsplit(":", 1)[-1]
        if low_name not in READ_TOOL_TOKENS:
            continue
        if isinstance(args, str):
            try:
                args = json.loads(args)
            except ValueError:
                continue
        if isinstance(args, dict):
            for candidate in _extract_path_candidates_from_mapping(args):
                cleaned = candidate.strip()
                if cleaned and cleaned not in seen and len(clues) < limit:
                    seen.add(cleaned)
                    clues.append(cleaned)
    return tuple(clues)
