# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Resident `AttachedCheckerSidecar` mounting `SidecarCheckerWorkflow` with 100% fault isolation."""

from __future__ import annotations

import asyncio
import json
import subprocess
from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING, Any, Literal

from loguru import logger

from forersi.agent_runtimes import canonical_harness_name
from forersi.config import WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.utils.paths import exclusive_file_lock, write_private_text
from forersi.workflow_runtimes.agent_scheduler import AgentAllocation, infer_model_family
from forersi.workflow_runtimes.base_agent import AgentState, BaseAgent
from forersi.workflow_runtimes.exploration_pool.models import SETTLED_EXPLORATION_STATUSES
from forersi.workflow_runtimes.exploration_pool.task import TaskRevision, TaskSubmission
from forersi.workflow_runtimes.handoffs.roster import (
    MAX_ON_DEMAND_PARALLEL_CHECKERS,
    derive_checker_sidecar_allocations,
)
from forersi.workflow_runtimes.handoffs.turn_errors import (
    AgentQuotaExhaustedError,
    AgentTurnError,
)
from forersi.workflow_runtimes.monitoring.sidebar_panes import sync_workflow_sidebar_panes
from forersi.workflow_runtimes.subworkflows import (
    await_attached_subworkflow_startup,
    clear_local_budget_constraints,
    is_attached_parent_stopping,
    publish_attached_sidecar_submission,
    stop_and_reclaim_attached_sidecar,
    stop_attached_subworkflow_task,
    subworkflows_directory,
)
from forersi.workflow_runtimes.workspaces.git_repo import SessionGitStore
from forersi.workflow_runtimes.workspaces.provisioning import remove_provisioned_workspace

from .checker import (
    REVIEW_HISTORY_DIR_NAME,
    CheckerAgent,
    CheckerOutcome,
    ConclusionValidator,
    PublicationCandidateSpec,
    PublicationCheck,
    PublicationVerdict,
    SpotCheckVerdict,
    TaskStopConfirmation,
    find_persisted_checker_verdict,
    is_verified_zero_code_diff_candidate,
    load_prior_checker_verdicts,
    notify_watchdog_review,
    provision_verification_workspace,
    verification_workspace_path,
)
from .workflow import CheckerSeatPriority, SidecarCheckerWorkflow

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow
    from forersi.workflow_runtimes.exploration_pool import ExplorationItem
    from forersi.workflow_runtimes.subworkflows import SubworkflowResult
    from forersi.workflow_runtimes.task_pool_workflow import TaskPoolWorkflow

__all__ = [
    "ATTACHED_SIDECAR_NAME",
    "AttachedCheckerSidecar",
    "build_checker_sidecar_submission",
]

ATTACHED_SIDECAR_NAME = "sidecar-checker"
REVIEW_DURATIONS_FILENAME = "review_durations.jsonl"
_PENDING_WATCHDOG_NOTES_FILENAME = "pending_watchdog_notes.jsonl"
_NON_EXPLORING_AGENT_STATES: frozenset[AgentState] = frozenset(
    {
        AgentState.QUOTA_EXHAUSTED,
        AgentState.PAUSED,
        AgentState.FAILED,
        AgentState.RETIRED,
    }
)


class AttachedCheckerSidecar:
    """Mount and drive concurrent cross-family blind `Checker` turns with full fault isolation."""

    def __init__(
        self,
        parent: TaskPoolWorkflow,
        *,
        parent_prompts_getter: Callable[[], Sequence[Path]] | None = None,
        validate_conclusion_fn: ConclusionValidator | None = None,
    ) -> None:
        self.parent = parent
        self.parent_prompts_getter = parent_prompts_getter
        self.validate_conclusion_fn = validate_conclusion_fn

        self.subworkflow: SidecarCheckerWorkflow | None = None
        self.runner_task: asyncio.Task[SubworkflowResult] | None = None
        self.start_lock = asyncio.Lock()
        self.sync_lock = asyncio.Lock()
        self.synced_revision_number = -1
        self.synced_checker_allocations: tuple[AgentAllocation, ...] = ()
        self.synced_prompts_dirs: tuple[Path, ...] = ()
        self._synced_exhaustion_signature: (
            tuple[frozenset[tuple[str, str | None]], tuple[tuple[str, str], ...]] | None
        ) = None
        self._initial_sync_done = False
        self.verification_seq = 0
        self._active_reviews = 0
        self._active_review_ids: set[str] = set()
        self._inflight_spot_checks: dict[str, asyncio.Task[None]] = {}
        self._spot_check_retry_after: dict[str, float] = {}
        self._spot_check_fault_streaks: dict[str, int] = {}
        self._spot_check_revise_messages: dict[str, str] = {}
        self._local_exploring_seconds: dict[str, float] = {}
        self._spot_check_wake = asyncio.Event()
        self.closing = False
        self._closing_event = asyncio.Event()

    def active_review_node_ids(self) -> set[str]:
        """Return all exploration IDs currently under final blind review or mid-flight spot-check."""
        return set(self._active_review_ids) | set(self._inflight_spot_checks)

    async def cancel_spot_check_for_nodes(self, exploration_ids: Sequence[str]) -> None:
        """Cancel and await any in-flight spot-check(s) immediately when nodes enter `BLIND_CHECK`."""
        to_cancel: list[asyncio.Task[None]] = []
        for eid in exploration_ids:
            task = self._inflight_spot_checks.pop(eid, None)
            if task is not None and not task.done():
                task.cancel()
                to_cancel.append(task)
        if to_cancel:
            await asyncio.gather(*to_cancel, return_exceptions=True)

    def _pending_watchdog_notes_path(self) -> Path:
        runtime_dir = (
            self.subworkflow.workflow_runtime_directory
            if self.subworkflow is not None
            else (
                subworkflows_directory(self.parent.session_directory)
                / ATTACHED_SIDECAR_NAME
                / WorkflowConfig.RUNTIME_DIR_NAME
                / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
            )
        )
        return runtime_dir / _PENDING_WATCHDOG_NOTES_FILENAME

    async def _flush_pending_watchdog_notes(self, sub_wf: SidecarCheckerWorkflow) -> None:
        """Drain buffered pre-startup Watchdog notes into the unified sidecar steering channel."""
        notes_path = self._pending_watchdog_notes_path()
        if not notes_path.is_file():
            return

        def _consume_notes() -> list[tuple[str, bool, str]]:
            with exclusive_file_lock(notes_path.with_suffix(".lock")):
                if not notes_path.is_file():
                    return []
                rows: list[tuple[str, bool, str]] = []
                for line in notes_path.read_text(encoding="utf-8", errors="replace").splitlines():
                    stripped = line.strip()
                    if not stripped:
                        continue
                    with suppress(ValueError):
                        parsed = json.loads(stripped)
                        if isinstance(parsed, dict):
                            msg = str(parsed.get("message") or "").strip()
                            if msg:
                                rows.append(
                                    (
                                        msg,
                                        bool(parsed.get("urgent")),
                                        str(parsed.get("sender") or "watchdogs/watchdog-1"),
                                    )
                                )
                with suppress(OSError):
                    notes_path.unlink(missing_ok=True)
                return rows

        buffered = await asyncio.to_thread(_consume_notes)
        for msg, is_urgent, note_sender in buffered:
            await sub_wf.wake_lead_member(
                "watchdog_guidance",
                msg,
                steer=is_urgent,
                sender=note_sender,
            )

    async def enqueue_watchdog_note(
        self,
        message: str,
        *,
        urgent: bool = False,
        sender: str = "watchdogs/watchdog-1",
    ) -> bool:
        """Deliver a Watchdog note immediately to running Checkers, or buffer durably until start."""
        cleaned = message.strip()
        if not cleaned:
            return False
        sub_wf = self.subworkflow
        if sub_wf is not None and not sub_wf.shutting_down:
            await sub_wf.wake_lead_member(
                "watchdog_guidance",
                cleaned,
                steer=urgent,
                sender=sender,
            )
            return True
        notes_path = self._pending_watchdog_notes_path()

        def _append_note() -> None:
            notes_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with exclusive_file_lock(notes_path.with_suffix(".lock")):
                existing = (
                    notes_path.read_text(encoding="utf-8", errors="replace")
                    if notes_path.is_file()
                    else ""
                )
                row = json.dumps(
                    {"message": cleaned, "urgent": bool(urgent), "sender": sender},
                    ensure_ascii=False,
                )
                write_private_text(notes_path, f"{existing}{row}\n")

        await asyncio.to_thread(_append_note)
        return True

    def _is_stopping(self, *, allow_natural_completion: bool = False) -> bool:
        return (
            self.closing
            or self._closing_event.is_set()
            or is_attached_parent_stopping(
                self.parent,
                allow_natural_completion=allow_natural_completion,
            )
        )

    # ------------------------------------------------------------------
    # Primary public review and shutdown entry points
    # ------------------------------------------------------------------

    async def review_publication(
        self,
        specs: Sequence[PublicationCandidateSpec],
        *,
        author: BaseAgent | None = None,
    ) -> tuple[PublicationCheck, str, str | None]:
        """Run fresh blind `Checker` verification with isolated checkouts and fault isolation.

        Review lifecycle:
            ensure_started() + sync_with_parent()
                --> provision isolated read-only checkout(s)
                --> execute cross-family Checker turn (parallel across backlog)
                +-- [AgentQuotaExhaustedError / AgentTurnError] --> propagate directly so caller
                |   handles quota failover and `_checker_fault_streaks`
                +-- [sidecar infra fault] --> reset sidecar only when no sibling reviews are active
                |   (else retire only the faulted seat) and retry once; if the retry still fails,
                |   notify Watchdog and propagate the infrastructure error (never fabricating `revise`)
                +-> record_review_duration() --> remove temporary checkout(s) in finally
        """
        # Block new spot-checks on these nodes BEFORE cancelling any in-flight spot-check.
        spec_ids = [s.exploration_id for s in specs]
        self._active_review_ids.update(spec_ids)
        last_error: Exception | None = None
        try:
            await self.cancel_spot_check_for_nodes(spec_ids)
            for attempt in range(2):
                acquired_checkers: list[CheckerAgent] = []
                try:
                    self._active_reviews += 1
                    try:
                        check, checker_name, resolved_model = await self._review_publication_once(
                            specs,
                            author=author,
                            acquired_sink=acquired_checkers,
                        )
                        await self._advance_spot_check_watermarks_after_review(check)
                        return check, checker_name, resolved_model
                    finally:
                        self._active_reviews = max(0, self._active_reviews - 1)
                except (asyncio.CancelledError, AgentQuotaExhaustedError, AgentTurnError):
                    raise
                except Exception as exc:
                    last_error = exc
                    if self._is_stopping():
                        raise
                    logger.warning(
                        "Attached sidecar-checker fault on attempt {} ({}); recovering without affecting siblings.",
                        attempt + 1,
                        exc,
                    )
                    sub_wf = self.subworkflow
                    reset_done = await self._reset_faulted_sidecar(reason=f"checker fault: {exc}")
                    if not reset_done and sub_wf is not None and acquired_checkers:
                        with suppress(Exception):
                            await sub_wf.retire_faulted_checker_seat(acquired_checkers[-1])
        finally:
            for sid in spec_ids:
                self._active_review_ids.discard(sid)

        # Only non-turn sidecar infrastructure failures reach here; wake Watchdog and propagate
        # the real infrastructure fault instead of fabricating a fake `revise` verdict.
        assert last_error is not None
        await asyncio.to_thread(
            notify_watchdog_review,
            self.parent.session_directory,
            attached_parent=self.parent,
            reason=f"Checker sidecar failed twice ({last_error}); surfacing infrastructure fault.",
            urgent=True,
            source=ATTACHED_SIDECAR_NAME,
        )
        raise last_error

    def _review_history_directory(self) -> Path:
        """Resolve `<sidecar-checker>/runtime/workflow/review_history` even before sidecar startup."""
        runtime_dir = (
            self.subworkflow.workflow_runtime_directory
            if self.subworkflow is not None
            else (
                subworkflows_directory(self.parent.session_directory)
                / ATTACHED_SIDECAR_NAME
                / WorkflowConfig.RUNTIME_DIR_NAME
                / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
            )
        )
        return runtime_dir / REVIEW_HISTORY_DIR_NAME

    async def _review_publication_once(
        self,
        specs: Sequence[PublicationCandidateSpec],
        *,
        author: BaseAgent | None = None,
        acquired_sink: list[CheckerAgent] | None = None,
    ) -> tuple[PublicationCheck, str, str | None]:
        if specs and all(spec.submission_token.strip() for spec in specs):
            history_dir = self._review_history_directory()
            replayed_verdicts: list[PublicationVerdict] = []
            replayed_stop: TaskStopConfirmation | None = None
            replayed_checker_name = ""
            replayed_checker_model: str | None = None
            all_replayed = True
            for spec in specs:
                matched = await asyncio.to_thread(
                    find_persisted_checker_verdict,
                    history_dir,
                    spec.exploration_id,
                    spec.submission_token,
                )
                if matched is None:
                    all_replayed = False
                    break
                verdict, stop_conf, c_name, c_model = matched
                replayed_verdicts.append(verdict)
                if stop_conf is not None and replayed_stop is None:
                    replayed_stop = stop_conf
                if not replayed_checker_name:
                    replayed_checker_name = c_name
                    replayed_checker_model = c_model
            if all_replayed and replayed_verdicts:
                logger.info(
                    "Replayed persisted Checker verdict(s) for {} with 0 LLM calls.",
                    ", ".join(f"#{s.exploration_id}" for s in specs),
                )
                return (
                    PublicationCheck(
                        verdicts=replayed_verdicts,
                        stop_confirmation=replayed_stop,
                    ),
                    replayed_checker_name or "checkers/checker-replay",
                    replayed_checker_model,
                )

        sub_wf = await self.ensure_started()

        provisioned_dirs: list[Path] = []
        enriched_specs: list[PublicationCandidateSpec] = []
        pool = self.parent.exploration_pool
        author_family = (
            infer_model_family(
                canonical_harness_name(author.agent_runtime.agent_config.harness),
                author.agent_runtime.agent_config.model,
            )
            if author is not None
            else None
        )
        history_dir = self._review_history_directory()
        try:
            spec_items: list[tuple[PublicationCandidateSpec, ExplorationItem, bool]] = []
            has_prior_review = False
            for spec in specs:
                item = pool.get(spec.exploration_id)
                zero_diff = await asyncio.to_thread(
                    is_verified_zero_code_diff_candidate,
                    pool,
                    item,
                    is_baseline=spec.is_baseline,
                )
                if spec.previous_checker_feedback or await asyncio.to_thread(
                    load_prior_checker_verdicts,
                    history_dir,
                    spec.exploration_id,
                ):
                    has_prior_review = True
                spec_items.append((spec, item, zero_diff))

            review_priority = self._classify_publication_priority(
                spec_items,
                has_prior_review=has_prior_review,
            )

            short_circuited_check: PublicationCheck | None = None

            async def _run_with_deferred_provision(c: CheckerAgent) -> PublicationCheck:
                nonlocal short_circuited_check
                # Re-verify pool status AFTER acquiring the seat so items settled externally while
                # waiting in the Checker queue short-circuit at 0 LLM tokens.
                live_statuses: list[tuple[PublicationCandidateSpec, ExplorationItem | None]] = []
                for spec, _, _ in spec_items:
                    live_item: ExplorationItem | None = None
                    with suppress(FileNotFoundError):
                        live_item = pool.get(spec.exploration_id)
                    live_statuses.append((spec, live_item))
                if live_statuses and all(
                    live_it is None or live_it.status != "pending_confirmation"
                    for _, live_it in live_statuses
                ):
                    synthetic_verdicts: list[PublicationVerdict] = []
                    for spec, live_it in live_statuses:
                        live_status = live_it.status if live_it is not None else "retired"
                        mapped_outcome: CheckerOutcome
                        if live_status == "mature":
                            mapped_outcome = "mature"
                        elif live_status == "reference":
                            mapped_outcome = "reference"
                        elif live_status == "exploring":
                            mapped_outcome = "revise"
                        else:
                            mapped_outcome = "retire"
                        synthetic_verdicts.append(
                            PublicationVerdict(
                                exploration_item_id=spec.exploration_id,
                                next_step="study",
                                outcome=mapped_outcome,
                                feedback=(
                                    f"Skipped blind review for #{spec.exploration_id}: "
                                    f"node status is already `{live_status}`."
                                ),
                                reason=(
                                    f"Zero-token short-circuit: candidate #{spec.exploration_id} "
                                    f"was already `{live_status}` before Checker review began."
                                ),
                            )
                        )
                    short_circuited_check = PublicationCheck(verdicts=synthetic_verdicts)
                    logger.info(
                        "Short-circuited stale Checker review for {} at 0 LLM tokens.",
                        ", ".join(f"#{s.exploration_id}" for s in specs),
                    )
                    return short_circuited_check

                if not enriched_specs:
                    prepared: list[PublicationCandidateSpec] = []
                    for spec, item, zero_diff in spec_items:
                        verify_ws: Path | None = None
                        if (
                            not zero_diff
                            and item.code_workspace_path
                            and Path(item.code_workspace_path).is_dir()
                        ):
                            self.verification_seq += 1
                            seq_num = self.verification_seq
                            planned_ws = verification_workspace_path(
                                sub_wf.workspaces_directory,
                                sequence_number=seq_num,
                                exploration_id=spec.exploration_id,
                            )
                            provisioned_dirs.append(planned_ws)
                            provision_task = asyncio.create_task(
                                asyncio.to_thread(
                                    provision_verification_workspace,
                                    sub_wf.workspaces_directory,
                                    Path(item.code_workspace_path),
                                    sequence_number=seq_num,
                                    exploration_id=spec.exploration_id,
                                    target_session_dir=self.parent.session_directory,
                                    allow_transient_snapshot=True,
                                )
                            )
                            try:
                                verify_ws = await asyncio.shield(provision_task)
                            except asyncio.CancelledError:
                                with suppress(Exception):
                                    await provision_task
                                raise
                        prepared.append(
                            replace(
                                spec,
                                verification_workspace=verify_ws,
                                is_zero_code_diff=zero_diff,
                                author_family=spec.author_family or author_family,
                                reusable_contributions=(
                                    spec.reusable_contributions
                                    or tuple(item.reusable_contributions)
                                ),
                            )
                        )
                    enriched_specs[:] = prepared
                return await c.verify_publication_batch(
                    enriched_specs,
                    validate_conclusion_fn=self.validate_conclusion_fn,
                )

            queue_started_clock = self.parent.sample_active_work_clock()
            checker, check, active_review_s, queue_wait_s = await self.execute_with_failover_timed(
                author=author,
                queue_started_clock=queue_started_clock,
                candidate_ids=tuple(s.exploration_id for s in specs),
                is_baseline=any(s.is_baseline for s in specs),
                priority=review_priority,
                run_fn=_run_with_deferred_provision,
                acquired_sink=acquired_sink,
                sync_parent=False,
            )
            if short_circuited_check is None:
                self.record_review_duration(
                    checker,
                    enriched_specs,
                    check,
                    active_review_s,
                    queue_wait_seconds=queue_wait_s,
                )
            resolved_model = (
                checker.agent_runtime.model_selection()[0]
                or checker.agent_runtime.agent_config.model
            )
            return check, checker.get_full_name(), resolved_model
        finally:
            git_store = SessionGitStore(self.parent.session_directory)
            use_git_store = git_store.exists()
            for verify_dir in provisioned_dirs:
                with suppress(OSError, subprocess.SubprocessError):
                    if use_git_store:
                        await asyncio.shield(
                            asyncio.to_thread(git_store.remove_worktree, verify_dir)
                        )
                    else:
                        await asyncio.shield(
                            asyncio.to_thread(remove_provisioned_workspace, verify_dir)
                        )

    def _classify_publication_priority(
        self,
        spec_items: Sequence[tuple[PublicationCandidateSpec, ExplorationItem, bool]],
        *,
        has_prior_review: bool,
    ) -> CheckerSeatPriority:
        """Rank final review requests: `#0 > 0-diff/closeout/trunk win > resubmission > standard`."""
        if any(s.is_baseline or s.exploration_id == BASELINE_ID for s, _, _ in spec_items):
            return CheckerSeatPriority.BASELINE
        if spec_items and all(zero_diff for _, _, zero_diff in spec_items):
            return CheckerSeatPriority.FAST_OR_HIGH_VALUE
        rev = self.parent.task.current_task
        has_stop_conditions = bool(
            rev is not None and rev.task_submission.constraints.stop_conditions
        )
        for _, item, _ in spec_items:
            if item.has_clean_experiment_result():
                if has_stop_conditions:
                    return CheckerSeatPriority.FAST_OR_HIGH_VALUE
                if any(
                    m.status in ("valid", "reference") and m.value is not None
                    for m in item.measurements
                ):
                    return CheckerSeatPriority.FAST_OR_HIGH_VALUE
        if has_prior_review:
            return CheckerSeatPriority.RESUBMISSION
        return CheckerSeatPriority.STANDARD

    async def _reset_faulted_sidecar(self, *, reason: str) -> bool:
        """Tear down a faulted `SidecarCheckerWorkflow` only when no sibling reviews are in flight."""
        async with self.start_lock:
            if self._active_reviews > 0 or (
                self.subworkflow is not None
                and (
                    self.subworkflow.has_active_checker_leases()
                    or bool(self.subworkflow._inflight_reviews)
                )
            ):
                logger.warning(
                    "Deferring sidecar-checker reset ({}) while sibling Checker review(s) remain active.",
                    reason,
                )
                return False
            with suppress(Exception):
                await stop_attached_subworkflow_task(
                    self.subworkflow,
                    self.runner_task,
                    reason=reason,
                    completed=False,
                    timeout_seconds=5.0,
                )
            self.runner_task = None
            self.subworkflow = None
            self.synced_revision_number = -1
            self.synced_checker_allocations = ()
            self.synced_prompts_dirs = ()
            self._synced_exhaustion_signature = None
            self._initial_sync_done = False
            return True

    def _clear_spot_check_node_state(
        self,
        eid: str,
        sub_wf: SidecarCheckerWorkflow | None,
    ) -> bool:
        """Remove all persisted and local spot-check cadence state for `eid`."""
        mutated = False
        if self._local_exploring_seconds.pop(eid, None) is not None:
            mutated = True
        self._spot_check_retry_after.pop(eid, None)
        self._spot_check_fault_streaks.pop(eid, None)
        self._spot_check_revise_messages.pop(eid, None)
        if sub_wf is not None:
            cp = sub_wf.checkpoint
            for mapping in (
                cp.spot_check_watermarks,
                cp.spot_check_exploring_seconds,
                cp.spot_check_next_due_seconds,
                cp.spot_check_pass_streaks,
                cp.spot_check_unread_revise,
            ):
                if mapping.pop(eid, None) is not None:
                    mutated = True
        return mutated

    def _effective_spot_check_concurrency_limit(
        self,
        submission: TaskSubmission,
        sub_wf: SidecarCheckerWorkflow | None,
    ) -> int:
        """Return max concurrent in-flight spot-checks (<= `checker_slots - 1` when `checker_slots >= 2`)."""
        checker_slots: int | None
        if sub_wf is not None:
            raw_cap = sub_wf.agent_scheduler.max_concurrent_role(CheckerAgent)
            checker_slots = None if raw_cap == "unlimited" else max(0, int(raw_cap))
        else:
            allocs = submission.agent_team.roles.get(CheckerAgent.role_name, ())
            if any(a.quota == "unlimited" for a in allocs):
                checker_slots = None
            else:
                checker_slots = sum(max(0, int(a.quota)) for a in allocs)
        if checker_slots is None:
            return max(1, MAX_ON_DEMAND_PARALLEL_CHECKERS - 1)
        if checker_slots <= 0:
            return 0
        if checker_slots >= 2:
            return checker_slots - 1
        return 1

    def _is_spot_check_revise_unconsumed(
        self,
        eid: str,
        *,
        author_agent: BaseAgent | None,
        active_s: float,
        unread_mark: float,
    ) -> bool:
        """Return `True` when a prior `revise` steer has not yet been consumed or progressed past."""
        if active_s <= unread_mark:
            return True
        if author_agent is None:
            return False
        revise_key = f"spot_check_revise:{eid}"
        revise_msg = self._spot_check_revise_messages.get(eid, "")
        with suppress(Exception):
            pending_msgs = self.parent.mailbox.peek_pending(author_agent.logical_seat_full_name)
            if any(msg.coalesce_key == revise_key for msg in pending_msgs):
                return True
        for steer_entry in tuple(getattr(author_agent.agent_runtime, "steers", ()) or ()):
            if not isinstance(steer_entry, dict):
                continue
            entry_msg = str(steer_entry.get("message") or "")
            entry_sender = str(steer_entry.get("sender") or "")
            if (revise_msg and revise_msg in entry_msg) or entry_sender.startswith("checkers/"):
                return True
        for inbox_entry in author_agent.pending_inbox():
            if not isinstance(inbox_entry, str):
                continue
            if (revise_msg and revise_msg in inbox_entry) or "checkers/" in inbox_entry:
                return True
        return False

    async def _advance_spot_check_watermarks_after_review(self, check: PublicationCheck) -> None:
        """Reset spot-check cadence on nodes returned for `revise`, and clean up settled nodes."""
        sub_wf = self.subworkflow
        if sub_wf is None:
            return
        dirty = False
        interval_s = self._effective_spot_check_interval_seconds()
        effective_interval = float(interval_s if interval_s > 0 else 1800)
        for verdict in check.verdicts:
            eid = verdict.exploration_item_id.strip().lstrip("#")
            if not eid:
                continue
            if verdict.outcome == "revise":
                exploring_s = float(
                    sub_wf.checkpoint.spot_check_exploring_seconds.get(
                        eid,
                        self._local_exploring_seconds.get(eid, 0.0),
                    )
                )
                sub_wf.checkpoint.spot_check_watermarks[eid] = round(exploring_s, 3)
                sub_wf.checkpoint.spot_check_next_due_seconds[eid] = round(
                    exploring_s + effective_interval, 3
                )
                sub_wf.checkpoint.spot_check_pass_streaks[eid] = 0
                sub_wf.checkpoint.spot_check_unread_revise.pop(eid, None)
                self._spot_check_revise_messages.pop(eid, None)
                dirty = True
            else:
                if self._clear_spot_check_node_state(eid, sub_wf):
                    dirty = True
        if dirty:
            await sub_wf.record_active_checker_seats()

    def _effective_spot_check_interval_seconds(self) -> int:
        """Return configured pure-exploring active seconds between per-node spot-checks (`0` disables)."""
        rev = self.parent.task.current_task
        if rev is None:
            return 1800
        return max(0, int(rev.task_submission.constraints.checker_spot_check_interval_seconds))

    async def run_spot_check_scheduler(self) -> None:
        """Event-driven background loop accumulating pure `exploring` active time for outcome-aware spot-checks."""
        last_tick_elapsed: float | None = None
        last_persist_mono = monotonic()
        while not self._is_stopping():
            interval_s = self._effective_spot_check_interval_seconds()
            if interval_s <= 0:
                last_tick_elapsed = None
                await self._sleep_spot_check(30.0)
                continue
            rev = self.parent.task.current_task
            if rev is None:
                last_tick_elapsed = None
                await self._sleep_spot_check(10.0)
                continue
            submission = build_checker_sidecar_submission(self.parent, rev)
            checker_enabled = any(
                alloc.quota != 0
                for alloc in submission.agent_team.roles.get(CheckerAgent.role_name, ())
            )
            if not checker_enabled:
                last_tick_elapsed = None
                await self._sleep_spot_check(30.0)
                continue

            sub_wf = self.subworkflow
            watermarks = sub_wf.checkpoint.spot_check_watermarks if sub_wf is not None else {}
            next_due_map = (
                sub_wf.checkpoint.spot_check_next_due_seconds if sub_wf is not None else {}
            )
            pass_streaks_map = (
                sub_wf.checkpoint.spot_check_pass_streaks if sub_wf is not None else {}
            )
            unread_revise_map = (
                sub_wf.checkpoint.spot_check_unread_revise if sub_wf is not None else {}
            )
            store_mutated = False
            if sub_wf is not None:
                exploring_store = sub_wf.checkpoint.spot_check_exploring_seconds
                for local_eid, local_val in list(self._local_exploring_seconds.items()):
                    if local_val > 0.0:
                        exploring_store[local_eid] = round(
                            exploring_store.get(local_eid, 0.0) + local_val, 3
                        )
                        store_mutated = True
                self._local_exploring_seconds.clear()
            else:
                exploring_store = self._local_exploring_seconds

            now_elapsed = float(self.parent.task.elapsed_seconds)
            delta = (
                max(0.0, now_elapsed - last_tick_elapsed) if last_tick_elapsed is not None else 0.0
            )
            last_tick_elapsed = now_elapsed
            now_mono = monotonic()
            items = await asyncio.to_thread(self.parent.exploration_pool.list)
            next_due_delta = float(interval_s)
            exploring_eids: set[str] = set()
            all_pool_eids: set[str] = set()
            max_spot_checks = self._effective_spot_check_concurrency_limit(submission, sub_wf)
            for item in items:
                eid = (item.exploration_id or "").strip()
                if not eid:
                    continue
                all_pool_eids.add(eid)
                if item.status in SETTLED_EXPLORATION_STATUSES:
                    # Clean up cadence state once a node settles or retires.
                    if self._clear_spot_check_node_state(eid, sub_wf):
                        store_mutated = True
                    continue
                if item.status != "exploring":
                    # Pause accumulation while queued/experimenting/in BLIND_CHECK without wiping cadence.
                    continue
                if eid in self._active_review_ids:
                    continue
                exploring_eids.add(eid)
                # Accumulate and trigger ONLY during pure active `exploring` (never queue/eval/pause/quota).
                author_agent = self._resolve_active_explorer_for_node(eid)
                if getattr(self.parent, "explorers", None) is not None and author_agent is None:
                    continue
                if author_agent is not None and (
                    author_agent.state in _NON_EXPLORING_AGENT_STATES
                    or canonical_harness_name(author_agent.agent_runtime.harness_name)
                    in self.parent.auth_required_harnesses
                ):
                    continue
                if delta > 0.0:
                    exploring_store[eid] = round(exploring_store.get(eid, 0.0) + delta, 3)
                    store_mutated = True
                if int(pass_streaks_map.get(eid, 0)) >= 2:
                    # Two clean passes (30m + 45m = 75m) complete periodic spot-checks on this node.
                    continue
                if eid in self._inflight_spot_checks:
                    continue
                retry_at = self._spot_check_retry_after.get(eid)
                if retry_at is not None and now_mono < retry_at:
                    next_due_delta = min(next_due_delta, retry_at - now_mono)
                    continue
                active_s = float(exploring_store.get(eid, 0.0))
                if eid in next_due_map:
                    next_due_s = float(next_due_map[eid])
                else:
                    last_wm = float(watermarks.get(eid, 0.0))
                    next_due_s = last_wm + float(interval_s)
                due_in = next_due_s - active_s
                if due_in <= 0.0:
                    unread_mark = unread_revise_map.get(eid)
                    if unread_mark is not None:
                        if self._is_spot_check_revise_unconsumed(
                            eid,
                            author_agent=author_agent,
                            active_s=active_s,
                            unread_mark=float(unread_mark),
                        ):
                            next_due_delta = min(next_due_delta, 15.0)
                            continue
                        if sub_wf is not None:
                            sub_wf.checkpoint.spot_check_unread_revise.pop(eid, None)
                            store_mutated = True
                        self._spot_check_revise_messages.pop(eid, None)
                    if len(self._inflight_spot_checks) < max_spot_checks:
                        task = asyncio.create_task(
                            self._execute_node_spot_check(eid, active_work_seconds=active_s),
                            name=f"spot-check-node-{eid}",
                        )
                        self._inflight_spot_checks[eid] = task
                    else:
                        next_due_delta = min(next_due_delta, 5.0)
                else:
                    next_due_delta = min(next_due_delta, due_in)

            # Immediately cancel any in-flight spot-check whose node entered queued/experimenting/BLIND_CHECK or settled.
            stale_inflight = [
                eid for eid in tuple(self._inflight_spot_checks) if eid not in exploring_eids
            ]
            if stale_inflight:
                await self.cancel_spot_check_for_nodes(stale_inflight)

            for stale_eid in tuple(self._spot_check_retry_after):
                if stale_eid not in exploring_eids:
                    self._spot_check_retry_after.pop(stale_eid, None)
                    self._spot_check_fault_streaks.pop(stale_eid, None)
            if sub_wf is not None:
                cp = sub_wf.checkpoint
                tracked_eids = (
                    set(cp.spot_check_watermarks)
                    | set(cp.spot_check_exploring_seconds)
                    | set(cp.spot_check_next_due_seconds)
                    | set(cp.spot_check_pass_streaks)
                    | set(cp.spot_check_unread_revise)
                )
                for orphan_eid in tracked_eids - all_pool_eids - self._active_review_ids:
                    if self._clear_spot_check_node_state(orphan_eid, sub_wf):
                        store_mutated = True
            if sub_wf is not None and store_mutated and (now_mono - last_persist_mono) >= 60.0:
                await sub_wf.record_active_checker_seats()
                last_persist_mono = now_mono

            sleep_for = 2.0 if self._inflight_spot_checks else max(5.0, min(15.0, next_due_delta))
            await self._sleep_spot_check(sleep_for)

    async def _sleep_spot_check(self, timeout: float) -> None:
        self._spot_check_wake.clear()
        with suppress(TimeoutError):
            await asyncio.wait_for(
                self.parent.wait_for_first_signal(
                    self._spot_check_wake.wait(),
                    self._closing_event.wait(),
                    self.parent.stop_requested.wait(),
                ),
                timeout=timeout,
            )

    async def _execute_node_spot_check(
        self,
        exploration_id: str,
        *,
        active_work_seconds: float,
    ) -> None:
        """Run one zero-clone read-only spot-check on `exploration_id` and apply its 3-choice verdict."""
        retired_node = False
        sub_wf: SidecarCheckerWorkflow | None = None
        checker: CheckerAgent | None = None
        try:
            if self._is_stopping() or exploration_id in self._active_review_ids:
                return
            pool = self.parent.exploration_pool
            try:
                item = pool.get(exploration_id)
            except FileNotFoundError:
                return
            if item.status != "exploring":
                return
            sub_wf = await self.ensure_started()
            author_agent = self._resolve_active_explorer_for_node(exploration_id)
            author_family = (
                infer_model_family(
                    canonical_harness_name(author_agent.agent_runtime.agent_config.harness),
                    author_agent.agent_runtime.agent_config.model,
                )
                if author_agent is not None
                else None
            )
            checker = await sub_wf.acquire_checker_seat(
                workspace_id=sub_wf.active_workspace_id or "",
                author_family=author_family,
                priority="spot_check",
                is_stopping=lambda: (
                    self._is_stopping() or exploration_id in self._active_review_ids
                ),
            )
            try:
                live_item = pool.get(exploration_id)
                if live_item.status != "exploring" or exploration_id in self._active_review_ids:
                    return
                source_ws = (
                    Path(live_item.code_workspace_path)
                    if live_item.code_workspace_path
                    and Path(live_item.code_workspace_path).is_dir()
                    else pool.item_directory(exploration_id)
                )
                verdict = await checker.spot_check_node(
                    exploration_id,
                    checkout_path=source_ws,
                    active_work_seconds=active_work_seconds,
                )
                # Re-verify the node is still actively exploring before applying any verdict.
                try:
                    post_item = pool.get(exploration_id)
                except FileNotFoundError:
                    return
                if post_item.status != "exploring" or exploration_id in self._active_review_ids:
                    return
                retired_node = await self._apply_spot_check_verdict(
                    exploration_id,
                    verdict,
                    checker_name=checker.get_full_name(),
                )
                local_val = self._local_exploring_seconds.pop(exploration_id, 0.0)
                if local_val > 0.0:
                    sub_wf.checkpoint.spot_check_exploring_seconds[exploration_id] = round(
                        sub_wf.checkpoint.spot_check_exploring_seconds.get(exploration_id, 0.0)
                        + local_val,
                        3,
                    )
                exploring_s = max(
                    active_work_seconds,
                    float(sub_wf.checkpoint.spot_check_exploring_seconds.get(exploration_id, 0.0)),
                )
                interval_s = self._effective_spot_check_interval_seconds()
                effective_interval = float(interval_s if interval_s > 0 else 1800)
                if retired_node:
                    self._clear_spot_check_node_state(exploration_id, sub_wf)
                else:
                    sub_wf.checkpoint.spot_check_exploring_seconds[exploration_id] = round(
                        exploring_s, 3
                    )
                    sub_wf.checkpoint.spot_check_watermarks[exploration_id] = round(exploring_s, 3)
                    if verdict.action == "pass":
                        streak = (
                            sub_wf.checkpoint.spot_check_pass_streaks.get(exploration_id, 0) + 1
                        )
                        sub_wf.checkpoint.spot_check_pass_streaks[exploration_id] = streak
                        if streak == 1:
                            sub_wf.checkpoint.spot_check_next_due_seconds[exploration_id] = round(
                                exploring_s + 1.5 * effective_interval, 3
                            )
                        else:
                            sub_wf.checkpoint.spot_check_next_due_seconds.pop(exploration_id, None)
                        sub_wf.checkpoint.spot_check_unread_revise.pop(exploration_id, None)
                        self._spot_check_revise_messages.pop(exploration_id, None)
                    else:
                        sub_wf.checkpoint.spot_check_pass_streaks[exploration_id] = 0
                        sub_wf.checkpoint.spot_check_next_due_seconds[exploration_id] = round(
                            exploring_s + effective_interval, 3
                        )
                        sub_wf.checkpoint.spot_check_unread_revise[exploration_id] = round(
                            exploring_s, 3
                        )
                        self._spot_check_revise_messages[exploration_id] = (
                            verdict.message or verdict.reason
                        )
                self._spot_check_retry_after.pop(exploration_id, None)
                self._spot_check_fault_streaks.pop(exploration_id, None)
                await sub_wf.record_active_checker_seats()
            except AgentQuotaExhaustedError as error:
                with suppress(Exception):
                    if await sub_wf.failover_exhausted_agent(
                        error,
                        required_roles=(CheckerAgent,),
                        fallback_agent=checker,
                        sync_target_scheduler=self.parent.agent_scheduler,
                    ):
                        await sub_wf.record_active_checker_seats()
                raise
            except Exception as error:
                if (
                    "timed out" in str(error).lower()
                    or checker.agent_runtime.closed
                    or checker.state.is_terminal
                ):
                    with suppress(Exception):
                        await asyncio.shield(
                            sub_wf.retire_faulted_checker_seat(
                                checker,
                                allow_busy=True,
                                reason=(
                                    f"Spot-check fault on #{exploration_id} "
                                    f"({checker.get_full_name()}): {error}"
                                ),
                            )
                        )
                raise
            finally:
                await asyncio.shield(self.release_checker(checker))
        except asyncio.CancelledError:
            raise
        except AgentQuotaExhaustedError as error:
            if checker is None and sub_wf is not None:
                with suppress(Exception):
                    if await sub_wf.failover_exhausted_agent(
                        error,
                        required_roles=(CheckerAgent,),
                        sync_target_scheduler=self.parent.agent_scheduler,
                    ):
                        await sub_wf.record_active_checker_seats()
            streak = self._spot_check_fault_streaks.get(exploration_id, 0) + 1
            self._spot_check_fault_streaks[exploration_id] = streak
            backoff_s = min(900.0, 60.0 * (2 ** min(streak - 1, 4)))
            self._spot_check_retry_after[exploration_id] = monotonic() + backoff_s
            logger.info(
                "Skipping spot-check on #{} (backing off {:.0f}s): {}",
                exploration_id,
                backoff_s,
                error,
            )
        except Exception as error:
            streak = self._spot_check_fault_streaks.get(exploration_id, 0) + 1
            self._spot_check_fault_streaks[exploration_id] = streak
            backoff_s = min(900.0, 60.0 * (2 ** min(streak - 1, 4)))
            self._spot_check_retry_after[exploration_id] = monotonic() + backoff_s
            logger.warning(
                "Spot-check on #{} skipped after fault (backing off {:.0f}s): {}",
                exploration_id,
                backoff_s,
                error,
            )
        finally:
            cur_task = asyncio.current_task()
            if self._inflight_spot_checks.get(exploration_id) is cur_task:
                self._inflight_spot_checks.pop(exploration_id, None)
            if retired_node:
                self.parent.request_workspace_reclamation()

    def _resolve_active_explorer_for_node(self, exploration_id: str) -> BaseAgent | None:
        explorers = getattr(self.parent, "explorers", None)
        slots = getattr(explorers, "slots", ()) if explorers is not None else ()
        for slot in tuple(slots):
            if slot.active_item_id == exploration_id and slot.agent is not None:
                return slot.agent
        return None

    async def _unbind_retired_explorer_slot(
        self,
        explorers: Any,
        slot: Any,
        *,
        exploration_id: str,
        notice: str,
        checker_name: str,
    ) -> None:
        """Preempt a mid-turn Explorer and synchronously unbind `slot.active_item_id` with zero races."""
        slot_agent = getattr(slot, "agent", None)
        mid_turn = (
            slot_agent is not None
            and not slot_agent.agent_runtime.closed
            and (
                slot_agent.state == AgentState.RUNNING
                or slot_agent.foreground_turn_lock.locked()
                or bool(getattr(slot_agent.agent_runtime, "turn_active", False))
            )
        )
        if mid_turn and slot_agent is not None:
            await self.parent.deliver_agent_notice(
                slot_agent,
                notice,
                sender=checker_name,
                steer=True,
                preempt=True,
            )
            # Synchronously unbind `slot.active_item_id` on the event loop so the preempted
            # turn cannot continue operating on the retired node ID.
            if getattr(slot, "active_item_id", None) == exploration_id:
                release_fn = getattr(explorers, "_release_slot_if_active_item_settled", None)
                if callable(release_fn):
                    release_fn(slot, default_feedback=notice)
                else:
                    slot.active_item_id = None
                    if hasattr(slot, "pending_check"):
                        slot.pending_check = None
                    if hasattr(slot, "feedback"):
                        slot.feedback = notice
            return

        lock_fn = getattr(explorers, "_slot_lock", None)
        release_fn = getattr(explorers, "_release_slot_if_active_item_settled", None)
        if callable(lock_fn) and callable(release_fn):
            async with lock_fn(slot.slot_index):
                release_fn(slot, default_feedback=notice)
        elif callable(release_fn):
            release_fn(slot, default_feedback=notice)
        elif getattr(slot, "active_item_id", None) == exploration_id:
            slot.active_item_id = None
        if slot_agent is not None and not slot_agent.agent_runtime.closed:
            await self.parent.deliver_agent_notice(
                slot_agent,
                notice,
                sender=checker_name,
                steer=False,
            )

    async def _apply_spot_check_verdict(
        self,
        exploration_id: str,
        verdict: SpotCheckVerdict,
        *,
        checker_name: str,
    ) -> bool:
        """Apply the 3-choice spot-check verdict (`pass` | `revise` | `retire`) aligned with blind check."""
        if verdict.action == "pass":
            return False
        if verdict.action == "revise":
            target_agent = self._resolve_active_explorer_for_node(exploration_id)
            if target_agent is not None and not target_agent.agent_runtime.closed:
                await self.parent.deliver_agent_notice(
                    target_agent,
                    verdict.message,
                    sender=checker_name,
                    steer=True,
                    preempt=verdict.urgent,
                    coalesce_key=f"spot_check_revise:{exploration_id}",
                )
            return False
        if verdict.action == "retire":
            if exploration_id == BASELINE_ID:
                target_agent = self._resolve_active_explorer_for_node(exploration_id)
                if target_agent is not None and not target_agent.agent_runtime.closed:
                    await self.parent.deliver_agent_notice(
                        target_agent,
                        f"Spot-check flagged critical defect on #0: {verdict.reason}",
                        sender=checker_name,
                        steer=True,
                        preempt=True,
                    )
                return False
            notice = (
                f"Node #{exploration_id} was retired by independent Checker spot-check: "
                f"{verdict.reason}. Move on to a fresh direction."
            )
            retired = False
            delegated_retire = False
            retire_fn = getattr(self.parent, "retire_active_node", None)
            if callable(retire_fn):
                delegated_retire = True
                retired = bool(
                    await retire_fn(
                        exploration_id,
                        reason=verdict.reason,
                        sender=checker_name,
                    )
                )
            else:
                explorers_drv = getattr(self.parent, "explorers", None)
                driver_retire_fn = (
                    getattr(explorers_drv, "retire_active_node", None)
                    if explorers_drv is not None
                    else None
                )
                if callable(driver_retire_fn):
                    delegated_retire = True
                    retired = bool(
                        await driver_retire_fn(
                            exploration_id,
                            reason=verdict.reason,
                            sender=checker_name,
                        )
                    )
                else:
                    pool = self.parent.exploration_pool
                    with suppress(FileNotFoundError):
                        live_item = pool.get(exploration_id)
                        if live_item.status in (
                            "exploring",
                            "queued_for_experiment",
                            "experimenting",
                        ):
                            pool.update(
                                exploration_id,
                                status="retired",
                                branch_stop_reason=(
                                    f"Spot-check retirement ({checker_name}): {verdict.reason}"
                                ),
                                checker_conclusion=f"Spot-check retired: {verdict.reason}",
                                checker_name=checker_name,
                            )
                            retired = True
                            notify_exp = getattr(
                                self.parent, "notify_experimenters_of_node_retirement", None
                            )
                            if callable(notify_exp):
                                await notify_exp(
                                    exploration_id,
                                    reason=verdict.reason,
                                    sender=checker_name,
                                )
                            experiments = getattr(self.parent, "experiments", None)
                            if experiments is not None:
                                experiments.remove_from_queue(exploration_id)
                            self.parent.notify_knowledge_curation_progress()
                            self.parent.request_report_refresh()

            # Only run local fallback slot unbinding when parent has no `retire_active_node`
            # and this fallback actually retired the node.
            if retired and not delegated_retire:
                explorers = getattr(self.parent, "explorers", None)
                matched_slots = [
                    slot
                    for slot in tuple(getattr(explorers, "slots", ()) or ())
                    if getattr(slot, "active_item_id", None) == exploration_id
                ]
                if matched_slots and explorers is not None:
                    for slot in matched_slots:
                        await self._unbind_retired_explorer_slot(
                            explorers,
                            slot,
                            exploration_id=exploration_id,
                            notice=notice,
                            checker_name=checker_name,
                        )
                    if callable(wake_fn := getattr(explorers, "wake_all", None)):
                        wake_fn()
                else:
                    target_agent = self._resolve_active_explorer_for_node(exploration_id)
                    if target_agent is not None and not target_agent.agent_runtime.closed:
                        await self.parent.deliver_agent_notice(
                            target_agent,
                            notice,
                            sender=checker_name,
                            steer=True,
                            preempt=True,
                        )
            return retired
        return False

    async def close(self, *, completed: bool = False) -> None:
        """Shut down the resident `SidecarCheckerWorkflow` and any in-flight spot-checks cleanly."""
        self.closing = True
        self._closing_event.set()
        self._spot_check_wake.set()
        pending_spots = list(self._inflight_spot_checks.values())
        self._inflight_spot_checks.clear()
        for task in pending_spots:
            if not task.done():
                task.cancel()
        if pending_spots:
            await asyncio.gather(*pending_spots, return_exceptions=True)
        sub_wf = self.subworkflow
        if sub_wf is not None:
            await sub_wf.notify_checker_pool_waiters()
        try:
            await stop_attached_subworkflow_task(
                self.subworkflow,
                self.runner_task,
                reason="Parent session closing",
                completed=completed,
            )
        finally:
            self.runner_task = None
            self.subworkflow = None

    # ------------------------------------------------------------------
    # Sidecar startup, parent sync, cross-family leasing, and telemetry
    # ------------------------------------------------------------------

    def resolve_parent_prompts(self) -> tuple[Path, ...]:
        raw = (
            self.parent_prompts_getter()
            if self.parent_prompts_getter is not None
            else self.parent.prompts_dirs
        )
        return tuple(Path(p).resolve() for p in raw)

    async def ensure_ready_if_enabled(
        self,
        revision: TaskRevision | None = None,
    ) -> SidecarCheckerWorkflow | None:
        """Initialize `<session>/subworkflows/sidecar-checker/` at 0 LLM tokens when enabled."""
        active_rev = revision or self.parent.task.current_task
        if active_rev is None or self._is_stopping():
            return None
        submission = build_checker_sidecar_submission(self.parent, active_rev)
        if not any(
            alloc.quota != 0
            for alloc in submission.agent_team.roles.get(CheckerAgent.role_name, ())
        ):
            if self.subworkflow is not None or self.runner_task is not None:
                await self.sync_with_parent(active_rev)
                await self._stop_and_reclaim_if_disabled(
                    reason="Checker role disabled on parent session"
                )
            return None
        try:
            return await self.ensure_started()
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current is not None and current.cancelling() == 0 and self._is_stopping():
                return None
            raise

    async def _stop_and_reclaim_if_disabled(self, *, reason: str) -> None:
        async with self.start_lock:
            if self.subworkflow is not None and self.subworkflow.has_active_checker_leases():
                return
            await stop_and_reclaim_attached_sidecar(
                parent=self.parent,
                subworkflow=self.subworkflow,
                runner_task=self.runner_task,
                subworkflow_name=ATTACHED_SIDECAR_NAME,
                reason=reason,
            )
            self.runner_task = None
            self.subworkflow = None
            self.synced_revision_number = -1
            self.synced_checker_allocations = ()
            self.synced_prompts_dirs = ()
            self._synced_exhaustion_signature = None
            self._initial_sync_done = False

    async def ensure_started(
        self,
        *,
        allow_natural_completion: bool = False,
        sync_parent: bool = True,
    ) -> SidecarCheckerWorkflow:
        """Start or reuse `<session>/subworkflows/sidecar-checker/` at 0 idle LLM tokens."""
        async with self.start_lock:
            if self._is_stopping(allow_natural_completion=allow_natural_completion):
                raise asyncio.CancelledError(
                    "Aborted `sidecar-checker` startup because parent session is stopping."
                )
            revision = self.parent.task.current_task
            if revision is None:
                raise RuntimeError("Cannot start `sidecar-checker` before a TaskRevision exists.")
            if (
                self.subworkflow is not None
                and self.runner_task is not None
                and not self.runner_task.done()
                and not self.subworkflow.shutting_down
            ):
                if sync_parent:
                    await self.sync_with_parent(revision)
                return self.subworkflow

            submission = build_checker_sidecar_submission(self.parent, revision)
            prompts_dirs = self.resolve_parent_prompts()
            ready_event = asyncio.Event()

            def configure(sub_base: BaseWorkflow) -> None:
                assert isinstance(sub_base, SidecarCheckerWorkflow)
                sub_base.attached_parent = self.parent
                sub_base.attached_ready = ready_event
                sub_base.parent_prompts_dirs = prompts_dirs
                self.subworkflow = sub_base

            existing_record = (
                subworkflows_directory(self.parent.session_directory)
                / ATTACHED_SIDECAR_NAME
                / WorkflowConfig.RUNTIME_DIR_NAME
                / WorkflowConfig.SESSION_RECORD_NAME
            )
            runner_task = asyncio.create_task(
                self.parent.run_subworkflow(
                    SidecarCheckerWorkflow,
                    task=submission,
                    name=ATTACHED_SIDECAR_NAME,
                    skills=(),
                    resume=True if existing_record.is_file() else None,
                    configure_workflow=configure,
                )
            )
            self.runner_task = runner_task
            try:
                started_subworkflow = await await_attached_subworkflow_startup(
                    sidecar_name=ATTACHED_SIDECAR_NAME,
                    parent=self.parent,
                    runner_task=runner_task,
                    ready_event=ready_event,
                    closing_event=self._closing_event,
                    subworkflow_getter=lambda: self.subworkflow,
                    allow_natural_completion=allow_natural_completion,
                )
            except BaseException:
                if self.runner_task is runner_task:
                    self.runner_task = None
                    self.subworkflow = None
                raise

            self.synced_revision_number = revision.revision_number
            self.synced_checker_allocations = tuple(
                submission.agent_team.roles.get(CheckerAgent.role_name, ())
            )
            self.synced_prompts_dirs = prompts_dirs
            await self.sync_with_parent(revision)
            await self._flush_pending_watchdog_notes(started_subworkflow)
            return started_subworkflow

    async def sync_with_parent(self, revision: TaskRevision | None = None) -> None:
        """Synchronize `TaskRevision`, role quotas, model exhaustion, and overlay prompts."""
        async with self.sync_lock:
            sub_wf = self.subworkflow
            if sub_wf is None or sub_wf.shutting_down or self.closing:
                return
            prompts_changed = False
            submission_changed = False
            active_rev = revision or self.parent.task.current_task
            if active_rev is not None:
                prompts_dirs = self.resolve_parent_prompts()
                if prompts_dirs != self.synced_prompts_dirs:
                    sub_wf.parent_prompts_dirs = prompts_dirs
                    self.synced_prompts_dirs = prompts_dirs
                    prompts_changed = True
                new_sub = build_checker_sidecar_submission(self.parent, active_rev)
                next_checker_allocs = tuple(
                    new_sub.agent_team.roles.get(CheckerAgent.role_name, ())
                )
                if (
                    active_rev.revision_number != self.synced_revision_number
                    or next_checker_allocs != self.synced_checker_allocations
                ):
                    await publish_attached_sidecar_submission(
                        self.parent,
                        sub_wf,
                        new_submission=new_sub,
                        constraints=active_rev.task_submission.constraints,
                    )
                    self.synced_revision_number = active_rev.revision_number
                    self.synced_checker_allocations = next_checker_allocs
                    submission_changed = True
            exhaustion_changed = await sub_wf.agent_scheduler.sync_exhaustion_from(
                self.parent.agent_scheduler
            )
            exhaustion_sig = (
                frozenset(sub_wf.agent_scheduler.exhausted_models),
                tuple(sorted(sub_wf.agent_scheduler.exhausted_harnesses.items())),
            )
            exhaustion_updated = exhaustion_changed or (
                exhaustion_sig != self._synced_exhaustion_signature
            )
            if (
                not prompts_changed
                and not submission_changed
                and not exhaustion_updated
                and self._initial_sync_done
            ):
                return
            self._synced_exhaustion_signature = exhaustion_sig
            retired = await sub_wf.retire_over_quota_idle_checkers(sync_tools=True)
            if submission_changed or exhaustion_updated or retired:
                await sub_wf.notify_checker_pool_waiters()
            sub_wf.publish_agent_states()
            await sync_workflow_sidebar_panes(sub_wf)
            self._initial_sync_done = True

    async def acquire_checker(
        self,
        *,
        author: BaseAgent | None = None,
        allow_natural_completion: bool = False,
        is_baseline: bool = False,
        priority: CheckerSeatPriority
        | Literal["baseline", "fast", "resubmission", "final", "spot_check"]
        | None = None,
        sync_parent: bool = True,
    ) -> CheckerAgent:
        """Lease a cross-family `CheckerAgent` from `SidecarCheckerWorkflow`'s single-owner pool."""
        sub_wf = await self.ensure_started(
            allow_natural_completion=allow_natural_completion,
            sync_parent=sync_parent,
        )
        author_family = (
            infer_model_family(
                canonical_harness_name(author.agent_runtime.agent_config.harness),
                author.agent_runtime.agent_config.model,
            )
            if author is not None
            else None
        )
        return await sub_wf.acquire_checker_seat(
            workspace_id=sub_wf.active_workspace_id or "",
            author_family=author_family,
            is_baseline=is_baseline,
            priority=priority,
            is_stopping=lambda: self._is_stopping(
                allow_natural_completion=allow_natural_completion
            ),
        )

    async def release_checker(self, checker: CheckerAgent) -> None:
        """Release a leased `CheckerAgent` and reclaim the sidecar if disabled."""
        sub_wf = self.subworkflow
        became_idle = await sub_wf.release_checker_seat(checker) if sub_wf is not None else True
        if (
            became_idle
            and not self.closing
            and self.subworkflow is not None
            and not any(a.quota != 0 for a in self.synced_checker_allocations)
        ):
            await self.ensure_ready_if_enabled()

    async def execute_with_failover_timed[T](
        self,
        *,
        author: BaseAgent | None,
        queue_started_clock: float,
        candidate_ids: Sequence[str],
        run_fn: Callable[[CheckerAgent], Any],
        allow_natural_completion: bool = False,
        is_baseline: bool = False,
        priority: CheckerSeatPriority
        | Literal["baseline", "fast", "resubmission", "final", "spot_check"]
        | None = None,
        acquired_sink: list[CheckerAgent] | None = None,
        sync_parent: bool = True,
    ) -> tuple[CheckerAgent, T, float, float]:
        """Run `run_fn(checker)` while tracking queue wait separately from active review time."""
        sub_wf = await self.ensure_started(
            allow_natural_completion=allow_natural_completion,
            sync_parent=sync_parent,
        )
        credited_queue_s = 0.0
        wait_cursor = queue_started_clock
        active_review_s = 0.0

        def _on_acquired(checker: CheckerAgent) -> None:
            nonlocal credited_queue_s
            if acquired_sink is not None:
                acquired_sink.append(checker)
            wait_delta = max(0.0, self.parent.sample_active_work_clock() - wait_cursor)
            if wait_delta > 0.0:
                credited_queue_s = round(credited_queue_s + wait_delta, 3)
                for cid in candidate_ids:
                    if cid and cid != BASELINE_ID:
                        self.parent.record_node_queued_wait(cid, wait_delta)

        def _on_attempt_end() -> None:
            nonlocal wait_cursor
            wait_cursor = self.parent.sample_active_work_clock()

        async def _timed_invoke(checker: CheckerAgent) -> T:
            nonlocal active_review_s
            active_t0 = monotonic()
            result: T = await run_fn(checker)
            active_review_s = round(max(0.0, monotonic() - active_t0), 3)
            return result

        checker, result = await sub_wf.run_resilient_checker_turn(
            self.parent.active_workspace_id or "",
            _timed_invoke,
            acquire_checker=lambda: self.acquire_checker(
                author=author,
                allow_natural_completion=allow_natural_completion,
                is_baseline=is_baseline,
                priority=priority,
                sync_parent=False,
            ),
            release_checker=self.release_checker,
            retire_faulted_checker=lambda c, reason: sub_wf.retire_faulted_checker_seat(
                c,
                allow_busy=True,
                reason=reason,
            ),
            on_acquired=_on_acquired,
            on_attempt_end=_on_attempt_end,
            after_quota_failover=sub_wf.record_active_checker_seats,
            sync_target_scheduler=self.parent.agent_scheduler,
            is_stopping=lambda: self._is_stopping(
                allow_natural_completion=allow_natural_completion
            ),
            retry_delay_seconds=2.0,
        )
        return checker, result, active_review_s, credited_queue_s

    def record_review_duration(
        self,
        checker: CheckerAgent,
        specs: Sequence[PublicationCandidateSpec],
        check: PublicationCheck,
        elapsed_seconds: float,
        *,
        queue_wait_seconds: float = 0.0,
    ) -> None:
        """Append `review_durations.jsonl` telemetry for completed blind Checker reviews."""
        sub_wf = self.subworkflow
        if sub_wf is None:
            return
        non_base = [v for v in check.verdicts if v.exploration_item_id != BASELINE_ID]
        if not non_base:
            return
        log_path = sub_wf.workflow_runtime_directory / REVIEW_DURATIONS_FILENAME
        row = {
            "timestamp": datetime.now(UTC).isoformat(),
            "checker": checker.get_full_name(),
            "model": (
                checker.agent_runtime.model_selection()[0]
                or checker.agent_runtime.agent_config.model
            ),
            "candidates": [s.exploration_id for s in specs],
            "elapsed_seconds": elapsed_seconds,
            "queue_wait_seconds": round(max(0.0, queue_wait_seconds), 3),
            "outcomes": {v.exploration_item_id: v.outcome for v in non_base},
        }
        try:
            log_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with log_path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(row) + "\n")
        except OSError as error:
            logger.warning("Failed to append Checker review duration to {}: {}", log_path, error)


def build_checker_sidecar_submission(
    parent: TaskPoolWorkflow,
    revision: TaskRevision,
) -> TaskSubmission:
    """Derive a budget-neutral `TaskSubmission` for `SidecarCheckerWorkflow`."""
    parent_sub = revision.task_submission
    effective_roles = parent.effective_revision_team_roles(revision)
    required_roles = set(getattr(parent, "required_team_role_names", ()))
    default_harness = canonical_harness_name(parent.default_agent_config.harness)
    checker_allocs = derive_checker_sidecar_allocations(
        effective_roles,
        default_harness=default_harness,
        checker_required=("Checker" in required_roles),
        max_parallel_checkers=MAX_ON_DEMAND_PARALLEL_CHECKERS,
    )
    sidecar_team = parent_sub.agent_team.model_copy(
        update={"roles": {CheckerAgent.role_name: checker_allocs}}
    )
    sidecar_constraints = clear_local_budget_constraints(parent_sub.constraints)
    return parent_sub.model_copy(
        update={"agent_team": sidecar_team, "constraints": sidecar_constraints}
    )
