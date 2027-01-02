# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Resident `AttachedCheckerSidecar` mounting `SidecarCheckerWorkflow` with 100% fault isolation."""

from __future__ import annotations

import asyncio
import subprocess
from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING, Any, Literal

from loguru import logger

from forersi.agent_runtimes import canonical_harness_name
from forersi.config import WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.workflow_runtimes.agent_scheduler import AgentAllocation, infer_model_family
from forersi.workflow_runtimes.base_agent import BaseAgent
from forersi.workflow_runtimes.exploration_pool.task import TaskRevision, TaskSubmission
from forersi.workflow_runtimes.handoffs.roster import derive_checker_sidecar_allocations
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


def _synthesize_stale_verdict(
    spec: PublicationCandidateSpec,
    live_item: ExplorationItem | None,
) -> PublicationVerdict:
    """Build a 0-token synthetic verdict for a candidate already settled before Checker review began."""
    live_status = live_item.status if live_item is not None else "retired"
    mapped_outcome: CheckerOutcome
    if live_status == "mature":
        mapped_outcome = "mature"
    elif live_status == "reference":
        mapped_outcome = "reference"
    elif live_status == "exploring":
        mapped_outcome = "revise"
    else:
        mapped_outcome = "retire"
    return PublicationVerdict(
        exploration_item_id=spec.exploration_id,
        outcome=mapped_outcome,
        report=(
            f"Zero-token short-circuit: candidate #{spec.exploration_id} "
            f"was already `{live_status}` before Checker review began."
        ),
        feedback=(
            f"Skipped blind review for #{spec.exploration_id}: "
            f"node status is already `{live_status}`."
        ),
        next_step="explore",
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
        self.closing = False
        self._closing_event = asyncio.Event()

    def active_review_node_ids(self) -> set[str]:
        """Return all exploration IDs currently under final blind review."""
        return set(self._active_review_ids)

    async def enqueue_watchdog_note(
        self,
        message: str,
        *,
        urgent: bool = False,
        sender: str = "watchdogs/watchdog-1",
    ) -> bool:
        """Deliver a Watchdog note immediately to running Checkers, or write directly to `mailbox.sqlite3`."""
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
        from forersi.workflow_runtimes.mailbox import MessageDelivery, MessagePriority

        self.parent.mailbox.enqueue_message(
            "checkers/checker-1",
            sender=sender,
            body=cleaned,
            priority=MessagePriority.WATCHDOG,
            delivery=(MessageDelivery.PREEMPT_STEER if urgent else MessageDelivery.NEXT_STEP),
            coalesce_key="checker_steer:watchdog_guidance",
        )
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
        """Run fresh blind `Checker` verification with isolated checkouts and fault isolation."""
        spec_ids = [s.exploration_id for s in specs]
        self._active_review_ids.update(spec_ids)
        last_error: Exception | None = None
        try:
            for attempt in range(2):
                acquired_checkers: list[CheckerAgent] = []
                try:
                    self._active_reviews += 1
                    try:
                        return await self._review_publication_once(
                            specs,
                            author=author,
                            acquired_sink=acquired_checkers,
                        )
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
        enriched_by_id: dict[str, PublicationCandidateSpec] = {}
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
            all_short_circuited = False

            async def _run_with_deferred_provision(c: CheckerAgent) -> PublicationCheck:
                nonlocal all_short_circuited
                # Filter stale / non-`pending_confirmation` items PER-CANDIDATE after acquiring
                # the seat so already-settled/retired nodes never burn Checker tokens.
                stale_verdicts: dict[str, PublicationVerdict] = {}
                active_entries: list[tuple[PublicationCandidateSpec, ExplorationItem, bool]] = []
                for spec, _item, zero_diff in spec_items:
                    live_item: ExplorationItem | None = None
                    with suppress(FileNotFoundError):
                        live_item = pool.get(spec.exploration_id)
                    if live_item is None or live_item.status != "pending_confirmation":
                        stale_verdicts[spec.exploration_id] = _synthesize_stale_verdict(
                            spec, live_item
                        )
                    else:
                        active_entries.append((spec, live_item, zero_diff))

                if stale_verdicts:
                    logger.info(
                        "Filtered {} stale non-pending candidate(s) at 0 LLM tokens: {}",
                        len(stale_verdicts),
                        ", ".join(f"#{cid}" for cid in stale_verdicts),
                    )
                if not active_entries:
                    all_short_circuited = True
                    return PublicationCheck(
                        verdicts=[stale_verdicts[s.exploration_id] for s in specs]
                    )

                active_specs: list[PublicationCandidateSpec] = []
                for spec, live_item, zero_diff in active_entries:
                    cached = enriched_by_id.get(spec.exploration_id)
                    if cached is not None:
                        active_specs.append(cached)
                        continue
                    verify_ws: Path | None = None
                    if (
                        not zero_diff
                        and live_item.code_workspace_path
                        and Path(live_item.code_workspace_path).is_dir()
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
                                Path(live_item.code_workspace_path),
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
                    enriched = replace(
                        spec,
                        verification_workspace=verify_ws,
                        is_zero_code_diff=zero_diff,
                        author_family=spec.author_family or author_family,
                        reusable_contributions=(
                            spec.reusable_contributions or tuple(live_item.reusable_contributions)
                        ),
                    )
                    enriched_by_id[spec.exploration_id] = enriched
                    active_specs.append(enriched)

                live_check = await c.verify_publication_batch(
                    active_specs,
                    validate_conclusion_fn=self.validate_conclusion_fn,
                )
                if not stale_verdicts:
                    return live_check
                merged_by_id = {v.exploration_item_id: v for v in live_check.verdicts}
                merged_by_id.update(stale_verdicts)
                return PublicationCheck(
                    verdicts=[merged_by_id[s.exploration_id] for s in specs],
                    stop_confirmation=live_check.stop_confirmation,
                )

            queue_started_clock = self.parent.sample_active_work_clock()
            (
                checker,
                check,
                _active_review_s,
                _queue_wait_s,
            ) = await self.execute_with_failover_timed(
                author=author,
                queue_started_clock=queue_started_clock,
                candidate_ids=tuple(s.exploration_id for s in specs),
                is_baseline=any(s.is_baseline for s in specs),
                priority=review_priority,
                run_fn=_run_with_deferred_provision,
                acquired_sink=acquired_sink,
                sync_parent=False,
            )
            _ = all_short_circuited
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
            if item.has_clean_experiment_result() and (
                has_stop_conditions
                or any(
                    m.status in ("valid", "reference") and m.value is not None
                    for m in item.measurements
                )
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

    async def close(self, *, completed: bool = False) -> None:
        """Shut down the resident `SidecarCheckerWorkflow` cleanly."""
        self.closing = True
        self._closing_event.set()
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
        | Literal["baseline", "fast", "resubmission", "final"]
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
        | Literal["baseline", "fast", "resubmission", "final"]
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
    )
    sidecar_team = parent_sub.agent_team.model_copy(
        update={"roles": {CheckerAgent.role_name: checker_allocs}}
    )
    sidecar_constraints = clear_local_budget_constraints(parent_sub.constraints)
    return parent_sub.model_copy(
        update={"agent_team": sidecar_team, "constraints": sidecar_constraints}
    )
