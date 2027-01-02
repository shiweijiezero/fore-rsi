# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Built-in `sidecar-checker` workflow for fresh-context cross-family blind verification."""

from __future__ import annotations

import asyncio
import json
import re
import subprocess
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from enum import IntEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from loguru import logger
from mcp.server.mcpserver.exceptions import ToolError

from forersi.agent_runtimes import canonical_harness_name
from forersi.agent_runtimes.usage.saved_transcript import discover_saved_members
from forersi.config import WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    prune_covered_directories,
    write_private_text,
)
from forersi.workflow_runtimes._supervision import OneForOneSupervisor, RestartPolicy
from forersi.workflow_runtimes.agent_scheduler import (
    AgentQuotaExhaustedError,
    ModelSettings,
    infer_model_family,
)
from forersi.workflow_runtimes.base_agent import AgentState, BaseAgent
from forersi.workflow_runtimes.coordinator_agent import (
    SubmissionFileInput,
    TaskSubmissionInput,
    format_operator_steering_directive,
    operator_intent_file_path,
    record_operator_intent,
    stop_pool_workflow,
)
from forersi.workflow_runtimes.exploration_pool import (
    ACTIVE_EXPLORATION_STATUSES,
    EXPLORATION_DB_FILENAME,
    EXPLORATIONS_DIR_NAME,
    ExplorationItem,
    ExplorationPool,
)
from forersi.workflow_runtimes.exploration_pool.task_state import read_latest_task_revision
from forersi.workflow_runtimes.handoffs.briefing import (
    archive_unspawned_member_retirement,
    retire_agent_onto_successor_seat,
)
from forersi.workflow_runtimes.lead_checker_workflow import LeadCheckerPoolWorkflow
from forersi.workflow_runtimes.monitoring.session_snapshot import (
    collect_target_accessible_directories,
    resolve_monitored_session_target,
)
from forersi.workflow_runtimes.subworkflows import (
    resolve_enclosing_parent_session_dir,
    resolve_sidecar_target_session_dir,
)
from forersi.workflow_runtimes.workspaces.provisioning import remove_provisioned_workspace

from . import PROMPTS_DIR
from .checker import (
    CheckerAgent,
    CoordinatorAgent,
    PublicationCandidateSpec,
    PublicationVerdict,
    TaskStopConfirmation,
    is_verified_zero_code_diff_candidate,
    provision_verification_workspace,
    verification_workspace_path,
)
from .checkpoint import (
    CHECKERS_WORKGROUP_NAME,
    CHECKPOINT_FILENAME,
    SidecarCheckerCheckpoint,
)

if TYPE_CHECKING:
    from forersi.agent_runtimes.tools.tool_mcp import AgentTool

__all__ = [
    "CHECKERS_WORKGROUP_NAME",
    "CHECKPOINT_FILENAME",
    "STANDALONE_REPORTS_DIR_NAME",
    "CheckerSeatPriority",
    "SidecarCheckerCheckpoint",
    "SidecarCheckerWorkflow",
]

_EXPLICIT_CANDIDATE_ID_RE = re.compile(r"(?<![A-Za-z0-9_/&])#([A-Za-z0-9][A-Za-z0-9._-]*)")
_PATH_TOKEN_RE = re.compile(r"(?:~|/|\.\.?/)[A-Za-z0-9._/@:-]+|[A-Za-z0-9][A-Za-z0-9._-]{2,}")
_STANDALONE_VERIFICATION_BATCH_SIZE = 4
STANDALONE_REPORTS_DIR_NAME = "checker_reports"


class CheckerSeatPriority(IntEnum):
    """Explicit priority tiers for `_pool_condition` (lower value = higher priority, FIFO within tier)."""

    BASELINE = 0
    FAST_OR_HIGH_VALUE = 1
    RESUBMISSION = 2
    STANDARD = 3


@dataclass(frozen=True, slots=True)
class _CheckerSeatWaiter:
    """Queued seat request ordered by `(priority, seq)` under `_pool_condition`."""

    priority: CheckerSeatPriority
    seq: int
    author_family: str | None


def _coerce_checker_priority(
    priority: CheckerSeatPriority | Literal["baseline", "fast", "resubmission", "final"] | None,
    *,
    is_baseline: bool,
) -> CheckerSeatPriority:
    if isinstance(priority, CheckerSeatPriority):
        return priority
    if priority == "baseline" or (priority is None and is_baseline):
        return CheckerSeatPriority.BASELINE
    if priority == "fast":
        return CheckerSeatPriority.FAST_OR_HIGH_VALUE
    if priority == "resubmission":
        return CheckerSeatPriority.RESUBMISSION
    return CheckerSeatPriority.STANDARD


class SidecarCheckerWorkflow(
    LeadCheckerPoolWorkflow[SidecarCheckerCheckpoint, CheckerAgent, CheckerAgent]
):
    """Orchestrate fresh-context cross-family blind `Checker` verification (attached or standalone)."""

    workflow_name = "sidecar-checker"
    prompts_dirs: ClassVar[tuple[Path, ...]] = (PROMPTS_DIR,)
    agent_roles: ClassVar[Mapping[str, type[BaseAgent]]] = {
        CoordinatorAgent.role_name: CoordinatorAgent,
        CheckerAgent.role_name: CheckerAgent,
    }
    checkpoint_cls = SidecarCheckerCheckpoint
    coordinator_role_cls = CoordinatorAgent
    lead_role_cls = CheckerAgent
    checker_role_cls = CheckerAgent
    lead_workgroup_name = CHECKERS_WORKGROUP_NAME
    checker_workgroup_name = CHECKERS_WORKGROUP_NAME
    lead_checkpoint_field = "checker_name"
    session_concluded_reason = "Checker sidecar session concluded."
    owns_exploration_pool: ClassVar[bool] = False

    def __init__(
        self,
        config: WorkflowConfig,
        session_directory: Path,
        *,
        cache_directory: Path | None = None,
    ) -> None:
        super().__init__(config, session_directory, cache_directory=cache_directory)
        self.active_workspace_id: str = ""
        self.attached_ready = asyncio.Event()
        self.attached_close_event = asyncio.Event()
        self._steering_lock = asyncio.Lock()
        self._verdict_commit_lock = asyncio.Lock()
        self._pool_condition = asyncio.Condition()
        self._pool_wakeup_tasks: set[asyncio.Task[None]] = set()
        self._busy_checkers: set[CheckerAgent] = set()
        self._seat_waiters: list[_CheckerSeatWaiter] = []
        self._seat_waiter_seq: int = 0
        self._inflight_reviews: dict[str, tuple[str, bool, str]] = {}

    def _cleanup_orphan_verify_workspaces(self) -> int:
        """Sweep leftover `*-verify-node-*` checkouts under `workspaces_directory`."""
        workspaces_root = self.workspaces_directory
        if not workspaces_root.is_dir():
            return 0
        removed = 0
        for entry in sorted(workspaces_root.glob("*-verify-node-*")):
            if not entry.is_dir():
                continue
            with suppress(OSError, subprocess.SubprocessError):
                remove_provisioned_workspace(entry)
                removed += 1
        return removed

    async def run_lead_subflow(self, workspace_id: str) -> None:
        """Serve resident attached parent reviews, or run standalone `--reference` blind verification."""
        self.active_workspace_id = workspace_id
        await asyncio.to_thread(self._cleanup_orphan_verify_workspaces)
        if self.attached_parent is not None:
            self.attached_ready.set()
            await self.wait_for_first_signal(
                self.attached_close_event.wait(),
                self.stop_requested.wait(),
                self.task.wait_for_stop(),
            )
            return

        target_dir = self.resolve_target_session_dir()
        db_path = target_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
        if target_dir == self.session_directory.resolve() or not db_path.is_file():
            await self._pause_on_missing_standalone_target(
                f"Standalone `sidecar-checker` target `{target_dir}` has no "
                f"`{EXPLORATIONS_DIR_NAME}/{EXPLORATION_DB_FILENAME}`. Supply `--reference <session>` "
                "or pass `target_session` via `submit_task`, then resume."
            )
            return
        target_pool = ExplorationPool(target_dir, read_only=True)
        inferred_author_family = self.preferred_peer_family(
            self.lead_workgroup_name,
            self.lead_role_cls,
        )

        while not self.shutting_down and not self.task.should_stop:
            completed = await self._run_standalone_verification_pass(
                workspace_id,
                target_dir=target_dir,
                target_pool=target_pool,
                inferred_author_family=inferred_author_family,
            )
            if completed:
                return

    async def _run_standalone_verification_pass(
        self,
        workspace_id: str,
        *,
        target_dir: Path,
        target_pool: ExplorationPool,
        inferred_author_family: str | None,
    ) -> bool:
        """Execute one standalone verification pass; return `False` if `steering_revision` advanced mid-run."""
        async with self._steering_lock:
            run_steering_rev = self.checkpoint.steering_revision
        settled_by_id: dict[str, PublicationVerdict] = {}
        stop_confirmations: list[TaskStopConfirmation] = []

        pool_items = await asyncio.to_thread(target_pool.list)
        directive_texts = await self._collect_standalone_directive_texts(target_dir)
        candidates = _select_standalone_verification_candidates(pool_items, directive_texts)
        if not candidates:
            await self._pause_on_missing_standalone_target(
                f"Standalone `sidecar-checker` target `{target_dir}` contains zero verifiable "
                "`ExplorationPool` candidates."
            )
            return True

        reports_dir = (self.session_directory / STANDALONE_REPORTS_DIR_NAME).resolve()
        existing_nums = [
            int(m.group(1))
            for p in (sorted(reports_dir.glob("verification-*.md")) if reports_dir.is_dir() else ())
            if (m := re.fullmatch(r"verification-(\d+)\.md", p.name)) is not None
        ]
        base_review_number = max(
            self.checkpoint.verification_number + 1,
            (max(existing_nums) + 1) if existing_nums else 1,
        )

        batches: list[tuple[int, list[ExplorationItem]]] = [
            (
                batch_start,
                candidates[batch_start : batch_start + _STANDALONE_VERIFICATION_BATCH_SIZE],
            )
            for batch_start in range(0, len(candidates), _STANDALONE_VERIFICATION_BATCH_SIZE)
        ]

        last_checker_holder: list[CheckerAgent] = []
        if batches:
            raw_cap = self.agent_scheduler.max_concurrent_role(CheckerAgent)
            worker_count = (
                len(batches) if raw_cap == "unlimited" else min(len(batches), max(1, int(raw_cap)))
            )
            batch_queue: asyncio.Queue[tuple[int, list[ExplorationItem]]] = asyncio.Queue()
            for entry in batches:
                batch_queue.put_nowait(entry)

            async def _run_batch_worker() -> None:
                while (
                    not self.shutting_down
                    and not self.task.should_stop
                    and self.checkpoint.steering_revision == run_steering_rev
                ):
                    try:
                        batch_start, batch_items = batch_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    provisioned_dirs: list[Path] = []
                    specs: list[PublicationCandidateSpec] = []
                    try:
                        for offset, item in enumerate(batch_items, start=1):
                            assert item.exploration_id is not None
                            seq_idx = batch_start + offset
                            is_base = item.exploration_id == BASELINE_ID
                            zero_diff = await asyncio.to_thread(
                                is_verified_zero_code_diff_candidate,
                                target_pool,
                                item,
                                is_baseline=is_base,
                            )
                            verify_ws: Path | None = None
                            if (
                                not zero_diff
                                and item.code_workspace_path
                                and Path(item.code_workspace_path).is_dir()
                            ):
                                seq_num = base_review_number * 100 + seq_idx
                                planned_ws = verification_workspace_path(
                                    self.workspaces_directory,
                                    sequence_number=seq_num,
                                    exploration_id=item.exploration_id,
                                )
                                provisioned_dirs.append(planned_ws)
                                provision_task = asyncio.create_task(
                                    asyncio.to_thread(
                                        provision_verification_workspace,
                                        self.workspaces_directory,
                                        Path(item.code_workspace_path),
                                        sequence_number=seq_num,
                                        exploration_id=item.exploration_id,
                                        target_session_dir=target_dir,
                                        allow_transient_snapshot=False,
                                    )
                                )
                                try:
                                    verify_ws = await asyncio.shield(provision_task)
                                except asyncio.CancelledError:
                                    with suppress(Exception):
                                        await provision_task
                                    raise
                            specs.append(
                                PublicationCandidateSpec(
                                    exploration_id=item.exploration_id,
                                    is_baseline=is_base,
                                    author_claim_headline=item.description,
                                    verification_workspace=verify_ws,
                                    is_zero_code_diff=zero_diff,
                                    author_family=inferred_author_family,
                                    reusable_contributions=tuple(item.reusable_contributions),
                                )
                            )
                        batch_priority = (
                            CheckerSeatPriority.BASELINE
                            if any(s.is_baseline for s in specs)
                            else (
                                CheckerSeatPriority.FAST_OR_HIGH_VALUE
                                if all(s.is_zero_code_diff for s in specs)
                                else CheckerSeatPriority.STANDARD
                            )
                        )
                        checker, result = await self.run_resilient_checker_turn(
                            workspace_id,
                            lambda c, batch_specs=specs: c.verify_publication_batch(batch_specs),
                            acquire_checker=lambda prio=batch_priority: self.acquire_checker_seat(
                                workspace_id=workspace_id,
                                infer_default_author_family=True,
                                allow_quota_failover=True,
                                priority=prio,
                            ),
                            release_checker=self.release_checker_seat,
                            retire_faulted_checker=lambda c, reason: (
                                self.retire_faulted_checker_seat(
                                    c,
                                    allow_busy=True,
                                    reason=reason,
                                )
                            ),
                        )
                        async with self._steering_lock:
                            if self.checkpoint.steering_revision != run_steering_rev:
                                return
                            last_checker_holder.append(checker)
                            if result.stop_confirmation is not None:
                                stop_confirmations.append(result.stop_confirmation)
                            for verdict in result.verdicts:
                                settled_by_id[verdict.exploration_item_id] = verdict
                            snapshot = self.snapshot_checkpoint_for_save()
                            if snapshot is not None:
                                await asyncio.to_thread(self.flush_checkpoint_snapshot, snapshot)
                    finally:
                        for verify_dir in provisioned_dirs:
                            with suppress(OSError, subprocess.SubprocessError):
                                await asyncio.shield(
                                    asyncio.to_thread(remove_provisioned_workspace, verify_dir)
                                )

            batch_stop = asyncio.Event()
            async with OneForOneSupervisor(
                name="sidecar-checker:standalone-batch",
                stop_event=batch_stop,
            ) as batch_sup:
                for worker_idx in range(worker_count):
                    batch_sup.spawn(
                        f"checker-batch-{worker_idx + 1}",
                        _run_batch_worker,
                        policy=RestartPolicy.TRANSIENT,
                    )

        if self.shutting_down or self.task.should_stop:
            return True
        if self.checkpoint.steering_revision != run_steering_rev:
            logger.info(
                "Standalone Checker steering revision advanced ({} -> {}); recomputing verification pass.",
                run_steering_rev,
                self.checkpoint.steering_revision,
            )
            return False

        all_verdicts = [
            settled_by_id[item.exploration_id]
            for item in candidates
            if item.exploration_id and item.exploration_id in settled_by_id
        ]
        if not all_verdicts:
            return True
        checker_name = (
            last_checker_holder[-1].get_full_name()
            if last_checker_holder
            else f"{self.checker_workgroup_name}/{self.checkpoint.checker_name or 'checker-1'}"
        )

        def _publish_standalone_report() -> tuple[int, Path]:
            reports_dir.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
            review_num = base_review_number
            report_path = (reports_dir / f"verification-{review_num}.md").resolve()
            while report_path.exists():
                review_num += 1
                report_path = (reports_dir / f"verification-{review_num}.md").resolve()
            lines = [
                f"# Standalone Blind Checker Verification #{review_num} (`{target_dir.name}`)",
                "",
                f"- Target session: `{target_dir}`",
                f"- Checker: `{checker_name}`",
                f"- Steering revision: `{run_steering_rev}`",
                f"- Candidates verified: `{len(all_verdicts)}`",
                "",
            ]
            for stop_conf in stop_confirmations:
                lines.extend(
                    [
                        "## Stop Confirmation",
                        f"- Condition: `{stop_conf.stop_condition}`",
                        f"- Reason: {stop_conf.reason}",
                        "",
                    ]
                )
            for v in all_verdicts:
                lines.append(f"## Node #{v.exploration_item_id} (`{v.outcome}` -> `{v.next_step}`)")
                if v.watchdog_alert:
                    lines.append(f"- Watchdog alert: {v.watchdog_alert}")
                if v.feedback:
                    lines.append(f"- Feedback: {v.feedback}")
                lines.append(f"- Report: {v.report}")
                lines.append("")
            write_private_text(report_path, "\n".join(lines).rstrip() + "\n")
            return review_num, report_path

        published_review_number, report_path = await asyncio.to_thread(_publish_standalone_report)
        async with self._steering_lock:
            self.checkpoint.verification_number = max(
                self.checkpoint.verification_number,
                published_review_number,
            )
            self.checkpoint.last_standalone_report_path = str(report_path)
            snapshot = self.snapshot_checkpoint_for_save()
            if snapshot is not None:
                await asyncio.to_thread(self.flush_checkpoint_snapshot, snapshot)
        if self.coordinator is not None and not self.coordinator.agent_runtime.closed:
            with suppress(Exception):
                await self.coordinator.send_message(
                    f"Standalone blind verification #{published_review_number} finished "
                    f"for `{target_dir.name}` ({len(all_verdicts)} candidate(s)). "
                    f"Full report: `{report_path}`",
                    mode="queue",
                )
        return True

    # ------------------------------------------------------------------
    # Read-only target pool, directory access, and prompt context queries
    # ------------------------------------------------------------------

    def effective_target_pool(self) -> ExplorationPool | None:
        """Return attached parent's live `ExplorationPool` when mounted in-process."""
        if (
            self.attached_parent is not None
            and not self.storage_abandoned
            and not self.attached_parent.storage_abandoned
        ):
            return self.attached_parent.exploration_pool
        return None

    def active_work_pool(self) -> ExplorationPool | None:
        """Return the attached parent's live `ExplorationPool` for status and clock lookups when mounted."""
        return self.effective_target_pool()

    def extra_role_tools(self, agent: BaseAgent) -> Sequence[AgentTool]:
        """Forward custom inspection tools from `attached_parent.extra_role_tools` onto `Checker`."""
        if self.attached_parent is not None and isinstance(agent, CheckerAgent):
            return self.attached_parent.extra_role_tools(agent)
        return super().extra_role_tools(agent)

    def workflow_accessible_directories(self) -> tuple[Path, ...]:
        """Grant read access to `<session>`, attached parent roots, `<target_session>`, checkouts, and isolated `private_eval`."""
        dirs: list[Path] = [*super().workflow_accessible_directories()]
        if self.attached_parent is not None:
            dirs.extend(self.attached_parent.workflow_accessible_directories())
            parent_priv = getattr(self.attached_parent, "private_eval_directory", None)
            if isinstance(parent_priv, Path) and parent_priv.is_dir():
                dirs.append(parent_priv.resolve())
        dirs.extend(
            collect_target_accessible_directories(
                self.resolve_target_session_dir(),
                pool=self.effective_target_pool(),
                include_private_eval=True,
            )
        )
        return prune_covered_directories(dirs)

    def extra_prompt_context(self) -> dict[str, Any]:
        """Expose target-session paths and inherited parent overlay prompt variables."""
        parent = self.attached_parent
        inherited: dict[str, Any] = {}
        if parent is not None:
            raw = parent.extra_prompt_context()
            if isinstance(raw, Mapping):
                inherited.update(raw)
        target_root = self.resolve_target_session_dir()
        return {
            **inherited,
            "session_directory": self.session_directory,
            "workspaces_directory": self.workspaces_directory,
            "target_session_directory": target_root,
            "infra_dir": inherited.get(
                "infra_dir",
                (target_root / WorkflowConfig.RUNTIME_DIR_NAME / "infra").resolve(),
            ),
            "profiling_dir": inherited.get(
                "profiling_dir",
                (target_root / WorkflowConfig.RUNTIME_DIR_NAME / "profiling").resolve(),
            ),
            "resources_dir": inherited.get(
                "resources_dir",
                (target_root / WorkflowConfig.RUNTIME_DIR_NAME / "resources").resolve(),
            ),
            "exploration_map_path": (target_root / "explorations" / "exploration_map.md").resolve(),
        }

    def preferred_peer_family(
        self,
        peer_group_name: str,
        peer_cls: type[BaseAgent],
    ) -> str | None:
        """Infer the `--reference` target session's primary author model family in standalone mode."""
        if self.attached_parent is not None:
            return super().preferred_peer_family(peer_group_name, peer_cls)
        target_dir = self.resolve_target_session_dir()
        if target_dir == self.session_directory.resolve() or not target_dir.is_dir():
            return None
        target_rev = read_latest_task_revision(target_dir)
        if isinstance(target_rev, Mapping):
            sub_map = target_rev.get("task_submission", target_rev)
            team_map = sub_map.get("agent_team") if isinstance(sub_map, Mapping) else None
            roles_map = team_map.get("roles") if isinstance(team_map, Mapping) else None
            if isinstance(roles_map, Mapping):
                for author_role in ("Explorer", "Supervisor", "Maintainer", "Knowledge"):
                    raw_allocs = roles_map.get(author_role)
                    if not isinstance(raw_allocs, Sequence) or isinstance(raw_allocs, str | bytes):
                        continue
                    for alloc in raw_allocs:
                        if not isinstance(alloc, Mapping) or alloc.get("quota", 1) == 0:
                            continue
                        raw_model = str(alloc.get("model") or "").strip()
                        raw_harness = str(
                            alloc.get("harness") or self.config.harness_or_default
                        ).strip()
                        if raw_model:
                            return infer_model_family(
                                canonical_harness_name(raw_harness),
                                raw_model,
                            )
        usage_file = target_dir / WorkflowConfig.RUNTIME_DIR_NAME / "usage.json"
        if usage_file.is_file():
            with suppress(OSError, UnicodeError, json.JSONDecodeError):
                payload = json.loads(usage_file.read_text(encoding="utf-8"))
                members = payload.get("members") if isinstance(payload, dict) else None
                if isinstance(members, dict):
                    for key, rec in members.items():
                        if not isinstance(rec, dict) or str(key).startswith(
                            ("checkers/", "watchdogs/", "global/")
                        ):
                            continue
                        raw_model = str(rec.get("model") or "").strip()
                        raw_harness = str(
                            rec.get("harness") or self.config.harness_or_default
                        ).strip()
                        if raw_model:
                            return infer_model_family(
                                canonical_harness_name(raw_harness),
                                raw_model,
                            )
        return None

    def validate_standalone_target_session(
        self,
        *,
        explicit_target: str | None = None,
        task_submission: TaskSubmissionInput = None,
        submission_file: SubmissionFileInput = None,
    ) -> Path | None:
        """Resolve and validate standalone `target_session` at `submit_task` time."""
        if self.attached_parent is not None:
            return None
        enclosing = resolve_enclosing_parent_session_dir(self.session_directory)
        sibling_root = enclosing.parent if enclosing is not None else self.session_directory.parent
        extra_texts: list[str] = []
        if explicit_target and explicit_target.strip():
            _, _, candidate = resolve_monitored_session_target(
                sibling_root,
                explicit_target.strip(),
            )
            db_file = candidate / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
            if candidate == self.session_directory.resolve() or not db_file.is_file():
                raise ToolError(
                    f"`target_session` `{explicit_target}` resolved to `{candidate}`, which has no "
                    f"`{EXPLORATIONS_DIR_NAME}/{EXPLORATION_DB_FILENAME}`."
                )
            self.checkpoint.target_session = str(candidate)
            return candidate
        if task_submission is not None:
            raw_goal = (
                task_submission.get("goal")
                if isinstance(task_submission, Mapping)
                else getattr(task_submission, "goal", None)
            )
            if isinstance(raw_goal, str) and raw_goal.strip():
                extra_texts.append(raw_goal)
            raw_comments = (
                task_submission.get("task_comments")
                if isinstance(task_submission, Mapping)
                else getattr(task_submission, "task_comments", None)
            )
            if isinstance(raw_comments, Sequence) and not isinstance(raw_comments, str):
                extra_texts.extend(str(c) for c in raw_comments if c)
        if submission_file:
            raw_file = Path(submission_file.strip()).expanduser()
            file_path = (
                raw_file.resolve()
                if raw_file.is_absolute()
                else (self.session_directory.resolve() / raw_file).resolve()
            )
            if file_path.is_file():
                with suppress(OSError, UnicodeError, json.JSONDecodeError):
                    parsed = json.loads(file_path.read_text(encoding="utf-8"))
                    if isinstance(parsed, Mapping):
                        if isinstance(parsed.get("goal"), str):
                            extra_texts.append(parsed["goal"])
                        comments = parsed.get("task_comments")
                        if isinstance(comments, Sequence) and not isinstance(comments, str):
                            extra_texts.extend(str(c) for c in comments if c)
        resolved = self.resolve_target_session_dir(extra_texts=extra_texts)
        db_file = resolved / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
        if resolved == self.session_directory.resolve() or not db_file.is_file():
            raise ToolError(
                "Standalone `sidecar-checker` requires a valid target session containing "
                f"`{EXPLORATIONS_DIR_NAME}/{EXPLORATION_DB_FILENAME}`. Pass "
                "`target_session='<session-name-or-path>'` to `submit_task` (or ask the user "
                "which session directory to verify before submitting)."
            )
        self.checkpoint.target_session = str(resolved)
        return resolved

    async def _pause_on_missing_standalone_target(self, reason: str) -> None:
        """Pause resumably and notify `Coordinator` instead of silently concluding 0 Checker turns."""
        logger.warning("{}", reason)
        if self.coordinator is not None and not self.coordinator.agent_runtime.closed:
            with suppress(Exception):
                await self.coordinator.send_message(reason, mode="queue")
        stop_pool_workflow(self, reason, finish_task=False)

    def register_inflight_reviews(
        self,
        entries: Sequence[tuple[str, str, bool, str]],
    ) -> None:
        """Record active `(exploration_id, checker_name, is_baseline, node_name)` entries for sibling Checkers."""
        for eid, checker_name, is_baseline, node_name in entries:
            self._inflight_reviews[eid] = (checker_name, is_baseline, node_name)

    def unregister_inflight_reviews(self, exploration_ids: Sequence[str]) -> None:
        """Remove finished `exploration_ids` from the concurrent in-flight review registry."""
        for eid in exploration_ids:
            self._inflight_reviews.pop(eid, None)

    def describe_other_inflight_reviews(self, *, exclude_ids: set[str]) -> list[str]:
        """Return concise lines describing sibling Checker reviews currently running in parallel."""
        lines: list[str] = []
        for eid, (checker_name, is_baseline, node_name) in sorted(self._inflight_reviews.items()):
            if eid in exclude_ids:
                continue
            label = f" (`{node_name}`)" if node_name else ""
            scope_prefix = "baseline, " if is_baseline else ""
            lines.append(f"#{eid}{label} [{scope_prefix}reviewer={checker_name}]")
        return lines

    def has_active_checker_leases(self) -> bool:
        """Return `True` when any `CheckerAgent` is currently leased or mid-spawn."""
        return bool(
            self._busy_checkers or self.agent_scheduler.reserved_role_slot_count(CheckerAgent) > 0
        )

    async def notify_checker_pool_waiters(self) -> None:
        """Wake all waiters blocked on `_pool_condition` during shutdown or quota sync."""
        async with self._pool_condition:
            self._pool_condition.notify_all()

    def _schedule_pool_wakeup(self) -> None:
        with suppress(RuntimeError):
            loop = asyncio.get_running_loop()
            task = loop.create_task(self.notify_checker_pool_waiters())
            self._pool_wakeup_tasks.add(task)
            task.add_done_callback(self._pool_wakeup_tasks.discard)

    def notify_operator_interrupt(self) -> None:
        super().notify_operator_interrupt()
        self._schedule_pool_wakeup()

    def after_operator_stop(self, *, finish_task: bool) -> None:
        super().after_operator_stop(finish_task=finish_task)
        self._schedule_pool_wakeup()

    async def close_workflow(self) -> None:
        """Wake any blocked `_pool_condition` waiters and sweep orphan verify dirs before closing."""
        await self.notify_checker_pool_waiters()
        await super().close_workflow()
        await asyncio.to_thread(self._cleanup_orphan_verify_workspaces)

    async def retire_over_quota_idle_checkers(self, *, sync_tools: bool = False) -> bool:
        """Retire over-quota idle/unspawned `CheckerAgent` seats without touching leased checkers."""
        if self.workgroups.workgroups_by_name.get(self.checker_workgroup_name) is None:
            return False
        async with self._pool_condition:
            busy_snapshot = frozenset(self._busy_checkers)
        mutated = await self.retire_over_quota_workgroup_seats(
            self.checker_workgroup_name,
            CheckerAgent,
            exclude_members=busy_snapshot,
            sync_extra_tools=sync_tools,
            persist_checkpoint=False,
        )
        if mutated:
            await self.record_active_checker_seats()
        return mutated

    async def retire_faulted_checker_seat(
        self,
        checker: CheckerAgent,
        *,
        allow_busy: bool = False,
        reason: str = "Faulted Checker seat retired",
    ) -> None:
        """Archive `checker`'s usage/transcript via `retire_agent_onto_successor_seat` and rotate seat."""
        async with self._pool_condition:
            if not allow_busy and checker in self._busy_checkers:
                logger.info(
                    "Skipping fault retirement for {} because a sibling review already leased it.",
                    checker.get_full_name(),
                )
                return
            self._busy_checkers.add(checker)
        try:
            with suppress(OSError, ValueError):
                self.record_member_turn_usage(checker)
            prior_name = checker.agent_name
            checker_group = checker.workgroup
            if prior_name in checker_group.agents and not checker.state.is_terminal:
                next_name = await retire_agent_onto_successor_seat(
                    checker,
                    reason=reason,
                    planned=False,
                )
            else:
                if prior_name in checker_group.agents:
                    checker_group.consume_saved_member_name(prior_name)
                    await checker_group.discard_member(checker, forget_saved_name=True)
                else:
                    await asyncio.to_thread(
                        archive_unspawned_member_retirement,
                        self,
                        checker_group,
                        prior_name,
                        explicit_files=checker.agent_runtime.conversation_files() or None,
                    )
                discovered = await asyncio.to_thread(discover_saved_members, self.session_directory)
                historical_wg_names = tuple(
                    ag_name
                    for wg_name, ag_name in discovered
                    if wg_name == checker_group.workgroup_name
                )
                next_name = checker_group.allocate_successor_member_name(
                    prior_name,
                    historical_names=historical_wg_names,
                )
            if next_name not in checker_group.saved_member_names:
                checker_group.saved_member_names.append(next_name)
            if self.checkpoint.checker_name in (None, prior_name):
                self.checkpoint.checker_name = next_name
            if checker_group.saved_agent_names.get(CheckerAgent.role_name) in (None, prior_name):
                checker_group.saved_agent_names[CheckerAgent.role_name] = next_name
            await self.record_active_checker_seats()
        finally:
            async with self._pool_condition:
                self._busy_checkers.discard(checker)
                self._pool_condition.notify_all()

    def _should_yield_to_earlier_waiter(
        self,
        waiter: _CheckerSeatWaiter,
        *,
        available_capacity: int,
        idle_families: Sequence[str] = (),
    ) -> bool:
        """Enforce explicit priority + FIFO ordering without head-of-line blocking across model families."""
        higher_waiters: list[_CheckerSeatWaiter] = []
        earlier_same_tier: list[_CheckerSeatWaiter] = []
        for other in self._seat_waiters:
            if other is waiter:
                continue
            if other.priority < waiter.priority:
                higher_waiters.append(other)
            elif (
                other.priority == waiter.priority
                and other.seq < waiter.seq
                and (other.author_family is None or other.author_family == waiter.author_family)
            ):
                earlier_same_tier.append(other)

        blocking_peers = (*higher_waiters, *earlier_same_tier)
        if blocking_peers and idle_families:
            for seat_family in idle_families:
                if waiter.author_family is not None and seat_family == waiter.author_family:
                    continue
                if all(
                    other.author_family is not None and other.author_family == seat_family
                    for other in blocking_peers
                ):
                    return False

        higher_count = len(higher_waiters)
        earlier_same_tier_count = len(earlier_same_tier)
        if higher_count > 0 and available_capacity <= higher_count:
            return True
        return earlier_same_tier_count > 0 and available_capacity <= (
            higher_count + earlier_same_tier_count
        )

    async def acquire_checker_seat(
        self,
        *,
        workspace_id: str | None = None,
        author_family: str | None = None,
        infer_default_author_family: bool = False,
        allow_quota_failover: bool = False,
        is_baseline: bool = False,
        priority: CheckerSeatPriority
        | Literal["baseline", "fast", "resubmission", "final"]
        | None = None,
        is_stopping: Callable[[], bool] | None = None,
    ) -> CheckerAgent:
        """Priority+FIFO Checker pool delegating concrete cross-family slot reservation to `AgentScheduler`."""
        effective_priority = _coerce_checker_priority(priority, is_baseline=is_baseline)
        group = self.workgroups.ensure(self.checker_workgroup_name)
        eff_author_family = (
            self.preferred_peer_family(self.lead_workgroup_name, self.lead_role_cls)
            if author_family is None and infer_default_author_family
            else author_family
        )
        eff_workspace = self.active_workspace_id if workspace_id is None else workspace_id

        def _seat_stopping() -> bool:
            return (
                bool(is_stopping and is_stopping())
                or self.shutting_down
                or self.stop_requested.is_set()
                or self.attached_close_event.is_set()
                or self.is_operator_host_stopping()
            )

        async with self._pool_condition:
            self._seat_waiter_seq += 1
            waiter = _CheckerSeatWaiter(
                priority=effective_priority,
                seq=self._seat_waiter_seq,
                author_family=eff_author_family,
            )
            self._seat_waiters.append(waiter)
        try:
            return await self._acquire_checker_seat_once(
                group=group,
                waiter=waiter,
                eff_workspace=eff_workspace,
                eff_author_family=eff_author_family,
                allow_quota_failover=allow_quota_failover,
                seat_stopping=_seat_stopping,
            )
        finally:
            async with self._pool_condition:
                with suppress(ValueError):
                    self._seat_waiters.remove(waiter)
                self._pool_condition.notify_all()

    async def _acquire_checker_seat_once(
        self,
        *,
        group: Any,
        waiter: _CheckerSeatWaiter,
        eff_workspace: str,
        eff_author_family: str | None,
        allow_quota_failover: bool,
        seat_stopping: Callable[[], bool],
    ) -> CheckerAgent:
        sched = self.agent_scheduler
        while True:
            if seat_stopping():
                raise asyncio.CancelledError(
                    "`sidecar-checker` is stopping while acquiring a Checker seat."
                )
            await group.reactivate_members(self)
            await self.retire_over_quota_idle_checkers()

            evict_same_family: CheckerAgent | None = None
            stale_quota_seats: list[CheckerAgent] = []
            reserved_slot: ModelSettings | None = None

            async with self._pool_condition:
                if seat_stopping():
                    raise asyncio.CancelledError(
                        "`sidecar-checker` is stopping while acquiring a Checker seat."
                    )
                if sched.has_healthy_role_quota(CheckerAgent):
                    stale_quota_seats = [
                        m
                        for m in group.members_of_role(CheckerAgent)
                        if m not in self._busy_checkers
                        and not m.agent_runtime.closed
                        and m.state == AgentState.QUOTA_EXHAUSTED
                    ]
                    for stale_seat in stale_quota_seats:
                        self._busy_checkers.add(stale_seat)
            if stale_quota_seats:
                try:
                    for stale_seat in stale_quota_seats:
                        await self.retire_faulted_checker_seat(
                            stale_seat,
                            allow_busy=True,
                            reason="Retiring idle QUOTA_EXHAUSTED Checker seat for healthy alternative quota",
                        )
                finally:
                    async with self._pool_condition:
                        for stale_seat in stale_quota_seats:
                            self._busy_checkers.discard(stale_seat)
                        self._pool_condition.notify_all()
                continue

            async with self._pool_condition:
                if seat_stopping():
                    raise asyncio.CancelledError(
                        "`sidecar-checker` is stopping while acquiring a Checker seat."
                    )
                raw_cap = sched.max_concurrent_role(CheckerAgent)
                live_members = [
                    m
                    for m in group.members_of_role(CheckerAgent)
                    if not m.agent_runtime.closed and not m.state.is_terminal
                ]
                reserved_count = sched.reserved_role_slot_count(CheckerAgent)
                has_zero_cap = raw_cap != "unlimited" and int(raw_cap) <= 0
                eff_cap_int = None if raw_cap == "unlimited" else max(0, int(raw_cap))
                can_spawn = (
                    eff_cap_int is None or (len(live_members) + reserved_count) < eff_cap_int
                )

                idle = sorted(
                    (
                        m
                        for m in group.members_of_role(CheckerAgent)
                        if m not in self._busy_checkers
                        and not m.is_starting
                        and not m.agent_runtime.closed
                        and m.state.is_dispatchable_idle
                    ),
                    key=lambda m: m.agent_name,
                )
                remaining_spawn_slots = (
                    (eff_cap_int - (len(live_members) + reserved_count))
                    if eff_cap_int is not None
                    else 99
                )
                available_capacity = len(idle) + max(0, remaining_spawn_slots)
                idle_families = tuple(
                    infer_model_family(
                        canonical_harness_name(m.agent_runtime.agent_config.harness),
                        m.agent_runtime.agent_config.model,
                    )
                    for m in idle
                )
                if self._should_yield_to_earlier_waiter(
                    waiter,
                    available_capacity=available_capacity,
                    idle_families=idle_families,
                ):
                    await self._pool_condition.wait()
                    continue

                chosen = (
                    next(
                        (
                            m
                            for m in idle
                            if infer_model_family(
                                canonical_harness_name(m.agent_runtime.agent_config.harness),
                                m.agent_runtime.agent_config.model,
                            )
                            != eff_author_family
                        ),
                        None,
                    )
                    if eff_author_family is not None
                    else (idle[0] if idle else None)
                )
                if chosen is not None:
                    self._busy_checkers.add(chosen)
                    return chosen

                def _raise_if_starved(
                    *,
                    _reserved: int = reserved_count,
                    _zero_cap: bool = has_zero_cap,
                    _has_idle: bool = bool(idle),
                ) -> None:
                    if self._busy_checkers or _reserved > 0:
                        return
                    if _zero_cap or not sched.has_healthy_role_quota(CheckerAgent) or not _has_idle:
                        raise AgentQuotaExhaustedError(
                            "No dispatchable Checker seat or healthy Checker quota available "
                            "(all seats are auth-blocked, waiting, or exhausted).",
                            quota_reported=True,
                        )

                if eff_author_family is not None:
                    has_cross_slot = sched.has_healthy_cross_family_slot(
                        CheckerAgent,
                        eff_author_family,
                    )
                    if can_spawn:
                        reserved_slot = await sched.reserve_cross_family_slot(
                            CheckerAgent,
                            excluded_family=eff_author_family,
                            require_cross_family=True,
                        )
                    if reserved_slot is not None:
                        with suppress(ValueError):
                            self._seat_waiters.remove(waiter)
                    else:
                        has_live_cross = any(
                            (m in self._busy_checkers or m.state.is_dispatchable_idle)
                            and infer_model_family(
                                canonical_harness_name(m.agent_runtime.agent_config.harness),
                                m.agent_runtime.agent_config.model,
                            )
                            != eff_author_family
                            for m in live_members
                        )
                        if has_live_cross or (reserved_count > 0 and has_cross_slot):
                            await self._pool_condition.wait()
                            continue
                        if (
                            not can_spawn
                            and idle
                            and has_cross_slot
                            and sched.can_free_cross_family_slot_by_evicting(
                                CheckerAgent,
                                eff_author_family,
                                idle[0],
                            )
                        ):
                            evict_same_family = idle[0]
                            self._busy_checkers.add(evict_same_family)
                        elif idle:
                            self._busy_checkers.add(idle[0])
                            return idle[0]
                        elif not can_spawn:
                            _raise_if_starved()
                            await self._pool_condition.wait()
                            continue
                        else:
                            reserved_slot = await sched.reserve_cross_family_slot(
                                CheckerAgent,
                                excluded_family=eff_author_family,
                                require_cross_family=False,
                            )
                            if reserved_slot is None:
                                _raise_if_starved()
                                await self._pool_condition.wait()
                                continue
                            with suppress(ValueError):
                                self._seat_waiters.remove(waiter)
                else:
                    if not can_spawn:
                        if idle:
                            self._busy_checkers.add(idle[0])
                            return idle[0]
                        _raise_if_starved()
                        await self._pool_condition.wait()
                        continue
                    reserved_slot = await sched.reserve_cross_family_slot(
                        CheckerAgent,
                        excluded_family=None,
                        require_cross_family=False,
                    )
                    if reserved_slot is None:
                        _raise_if_starved()
                        await self._pool_condition.wait()
                        continue
                    with suppress(ValueError):
                        self._seat_waiters.remove(waiter)

            if evict_same_family is not None:
                try:
                    await self.retire_faulted_checker_seat(
                        evict_same_family,
                        allow_busy=True,
                        reason="Evicting same-family idle Checker seat for cross-family slot",
                    )
                finally:
                    async with self._pool_condition:
                        self._busy_checkers.discard(evict_same_family)
                        self._pool_condition.notify_all()
                continue

            constructed_holder: list[CheckerAgent] = []

            def _claim_constructed(
                member: CheckerAgent,
                holder: list[CheckerAgent] = constructed_holder,
            ) -> None:
                holder.append(member)
                self._busy_checkers.add(member)

            spawned: CheckerAgent | None = None
            active_reservation = reserved_slot
            try:
                while spawned is None:
                    res_to_use = active_reservation
                    active_reservation = None
                    try:
                        spawned = await sched.create_agent(
                            agent_class=CheckerAgent,
                            workgroup=group,
                            workflow=self,
                            workspace_id=eff_workspace,
                            is_entry_agent=False,
                            preferred_exclude_family=eff_author_family,
                            reserved_settings=res_to_use,
                            on_constructed=_claim_constructed,
                        )
                    except AgentQuotaExhaustedError as quota_error:
                        if not allow_quota_failover:
                            raise
                        async with self._pool_condition:
                            for stale_member in constructed_holder:
                                self._busy_checkers.discard(stale_member)
                            constructed_holder.clear()
                        if await self.failover_exhausted_agent(
                            quota_error,
                            required_roles=(CheckerAgent,),
                        ):
                            continue
                        raise
            except BaseException:
                if active_reservation is not None:
                    await asyncio.shield(
                        sched.release_reserved_slot(CheckerAgent, active_reservation)
                    )
                async with self._pool_condition:
                    for stale_member in constructed_holder:
                        self._busy_checkers.discard(stale_member)
                    self._pool_condition.notify_all()
                raise
            finally:
                async with self._pool_condition:
                    if spawned is not None:
                        self._busy_checkers.add(spawned)
                        self.checkpoint.checker_name = spawned.agent_name
                    self._pool_condition.notify_all()

            assert spawned is not None
            if self.attached_parent is not None:
                try:
                    await self.record_active_checker_seats()
                except BaseException:
                    await asyncio.shield(self.release_checker_seat(spawned))
                    raise
            return spawned

    async def release_checker_seat(self, checker: CheckerAgent) -> bool:
        """Release a leased `CheckerAgent` seat; returns `True` when the pool becomes completely idle."""
        async with self._pool_condition:
            self._busy_checkers.discard(checker)
            became_idle = (
                not self._busy_checkers
                and self.agent_scheduler.reserved_role_slot_count(CheckerAgent) == 0
            )
            self._pool_condition.notify_all()
        return became_idle

    # ------------------------------------------------------------------
    # Target-session binding and `<1ms` fault-rollback prompt rendering
    # ------------------------------------------------------------------

    def resolve_target_session_dir(self, *, extra_texts: Sequence[str] = ()) -> Path:
        """Resolve attached parent, `--reference` target, directive session path, or `session_directory`."""
        direct = resolve_sidecar_target_session_dir(
            self,
            persist_checkpoint=True,
            fallback_own_session=False,
        )
        if direct is not None:
            return direct
        enclosing = resolve_enclosing_parent_session_dir(self.session_directory)
        sibling_root = enclosing.parent if enclosing is not None else self.session_directory.parent
        search_texts = list(extra_texts)
        if self.task.current_task is not None:
            sub = self.task.current_task.task_submission
            if sub.goal:
                search_texts.append(sub.goal)
            if sub.task_comments:
                search_texts.extend(sub.task_comments)
        own_resolved = self.session_directory.resolve()
        for text in search_texts:
            for token in _PATH_TOKEN_RE.findall(text or ""):
                cleaned_tok = token.strip("`'\".,;:()[]{}")
                if not cleaned_tok:
                    continue
                _, _, cand = resolve_monitored_session_target(sibling_root, cleaned_tok)
                if (
                    cand != own_resolved
                    and (cand / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME).is_file()
                ):
                    self.checkpoint.target_session = str(cand)
                    return cand
        return own_resolved

    def render_role_prompt(
        self,
        template: str,
        context: Mapping[str, Any] | None = None,
        *,
        exploration_id: str | None = None,
    ) -> str:
        """Render `template`, propagating parent/overlay `checker/system.j2` overrides with `<1ms` rollback."""
        return self.render_attached_sidecar_prompt(
            template,
            context,
            allowed_prefixes=("checker/",),
            exploration_id=exploration_id,
            shared_docs=self.target_shared_docs(),
            inherit_parent_node_context=True,
        )

    # ------------------------------------------------------------------
    # Event-loop steering & checkpoint synchronization
    # ------------------------------------------------------------------

    async def wake_lead_member(
        self,
        wake_reason: str,
        message: str | None = None,
        *,
        steer: bool = False,
        preempt: bool | None = None,
        sender: BaseAgent | str | None = None,
    ) -> None:
        """Stage shared `Checker` notices under `_steering_lock` and steer running `Checker` slots."""
        eff_preempt = bool(steer if preempt is None else preempt)
        async with self._steering_lock:
            if message:
                cleaned_msg = message.strip()
                checker_group = self.workgroups.workgroups_by_name.get(self.checker_workgroup_name)
                checkers = (
                    checker_group.members_of_role(CheckerAgent) if checker_group is not None else []
                )
                effective_sender = sender if sender is not None else self.coordinator
                steered_any = False
                if steer or eff_preempt:
                    for member in checkers:
                        if member.state == AgentState.RUNNING and await member.preempt_and_steer(
                            cleaned_msg,
                            sender=effective_sender,
                            queue_if_idle=False,
                            preempt_background_wait=eff_preempt,
                        ):
                            steered_any = True
                if cleaned_msg and not steered_any:
                    sender_label = (
                        effective_sender.get_full_name()
                        if isinstance(effective_sender, BaseAgent)
                        else str(effective_sender or "workflow")
                    )
                    self.mailbox.enqueue_message(
                        f"{self.checker_workgroup_name}/checker-1",
                        sender=sender_label,
                        body=cleaned_msg,
                        coalesce_key=f"checker_steer:{wake_reason}",
                    )
            snapshot = self.snapshot_checkpoint_for_save()
            if snapshot is not None:
                await asyncio.to_thread(self.flush_checkpoint_snapshot, snapshot)
        self.notify_operator_interrupt()

    async def deliver_lead_steering(
        self,
        note: str,
        *,
        interpreted_intent: str | None = None,
        expanded_checks: list[str] | None = None,
    ) -> None:
        """Persist `steer_checker` intent into `operator_intent.md` and wake active slots."""
        cleaned = note.strip()
        merged_directive = format_operator_steering_directive(
            cleaned,
            interpreted_intent=interpreted_intent,
            expanded_checks=expanded_checks,
        )
        async with self._steering_lock:
            self.checkpoint.steering_revision += 1
            await asyncio.to_thread(
                record_operator_intent,
                self.session_directory,
                source="User note (`Coordinator`)",
                note=cleaned,
                interpreted_intent=interpreted_intent,
                expanded_checks=expanded_checks,
            )
        await self.wake_lead_member("operator_steering", merged_directive, steer=True)

    async def record_active_checker_seats(self) -> None:
        """Persist all active and reserved `checkers` workgroup seats atomically under `_steering_lock`."""
        async with self._steering_lock:
            snapshot = self.snapshot_checkpoint_for_save()
            if snapshot is not None:
                await asyncio.to_thread(self.flush_checkpoint_snapshot, snapshot)
        self.publish_agent_states()

    async def acquire_steering_context(
        self,
        checker: CheckerAgent,
        target_dir: Path,
    ) -> tuple[Path | None, str | None]:
        """Claim durable steering messages from `mailbox.sqlite3` without checkpoint string splitting."""
        async with self._steering_lock:
            feedback_parts: list[str] = []
            seat_targets = list(
                dict.fromkeys(
                    (checker.logical_seat_full_name, f"{self.checker_workgroup_name}/checker-1")
                )
            )
            for seat_key in seat_targets:
                with checker.mailbox.lease_messages(
                    seat_key,
                    max_messages=checker.MAX_INBOX_MESSAGES,
                ) as leased_msgs:
                    for msg_row in leased_msgs:
                        msg = msg_row.body.strip()
                        if msg and msg not in feedback_parts:
                            feedback_parts.append(msg)
            transient_feedback = "\n\n".join(feedback_parts) if feedback_parts else None

        local_intent = operator_intent_file_path(self.session_directory)
        has_local_intent = (
            self.session_directory.resolve() != target_dir.resolve()
            and await asyncio.to_thread(local_intent.is_file)
        )
        return (local_intent if has_local_intent else None), transient_feedback

    async def commit_consumed_steering_feedback(
        self,
        consumed_feedback: str | None,
    ) -> None:
        """No-op hook retained for caller symmetry; `mailbox.sqlite3` leases commit on clean turn."""
        _ = consumed_feedback

    async def _collect_standalone_directive_texts(self, target_dir: Path) -> tuple[str, ...]:
        """Gather standalone `--task`, local `operator_intent.md`, and pending mailbox notes."""
        texts: list[str] = []
        revision = self.task.current_task
        if revision is not None:
            sub = revision.task_submission
            if sub.goal:
                texts.append(sub.goal)
            if sub.task_comments:
                texts.extend(sub.task_comments)
        async with self._steering_lock:
            for msg_row in self.mailbox.peek_pending(f"{self.checker_workgroup_name}/checker-1"):
                if msg_row.body.strip():
                    texts.append(msg_row.body.strip())
        if self.session_directory.resolve() != target_dir.resolve():
            local_intent = operator_intent_file_path(self.session_directory)
            intent_text = await asyncio.to_thread(_read_optional_utf8, local_intent)
            if intent_text:
                texts.append(intent_text)
        return tuple(texts)


def _read_optional_utf8(path: Path) -> str:
    if not path.is_file():
        return ""
    with suppress(OSError, UnicodeError):
        return path.read_text(encoding="utf-8")
    return ""


def _select_standalone_verification_candidates(
    pool_items: Sequence[ExplorationItem],
    directive_texts: Sequence[str],
) -> list[ExplorationItem]:
    """Resolve target candidates for standalone `--reference` blind verification."""
    valid_items = [it for it in pool_items if it.exploration_id]
    if not valid_items:
        return []
    items_by_id = {it.exploration_id: it for it in valid_items if it.exploration_id}

    default_candidates = [
        it
        for it in valid_items
        if it.exploration_id != BASELINE_ID
        and it.status in ("pending_confirmation", "mature", "reference")
    ]
    if not default_candidates:
        default_candidates = [
            it
            for it in valid_items
            if it.exploration_id != BASELINE_ID and it.status in ACTIVE_EXPLORATION_STATUSES
        ]
    if not default_candidates:
        default_candidates = valid_items[-1:]

    explicit_ids: list[str] = []
    for raw_text in directive_texts:
        if not raw_text:
            continue
        for match in _EXPLICIT_CANDIDATE_ID_RE.finditer(raw_text):
            cid = match.group(1)
            if cid in items_by_id and cid not in explicit_ids:
                explicit_ids.append(cid)

    if not explicit_ids:
        return default_candidates
    if explicit_ids == [BASELINE_ID] and any(
        it.exploration_id != BASELINE_ID for it in default_candidates
    ):
        return [items_by_id[BASELINE_ID], *default_candidates]
    return [items_by_id[cid] for cid in explicit_ids]
