# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single-owner 0-token deterministic affinity-wave runner and inline fast-screen coordinator.

Owns `DeterministicEvalContract`, `ReadonlyIntegrityManifest`, `Experimenter` authorized `shared/`
unlock/reseal scopes, `<0.1s` off-lease batch pre-checks, warm/topology affinity wave reordering
(`hot_reload` and `warm_reuse` on resident topology ahead of topology-clustered `cold_start`
launches), dynamic mid-wave splicing, `<5ms` zero-gap hardware handoffs paired with asynchronous
single-node `experiment_report.json` settlement, and in-process `Explorer` read-only fast-screen
pass-through (`t_screen <= 60s` when `exclusive_service=False` and units are free).
"""

from __future__ import annotations

import asyncio
import shutil
import time
from collections.abc import AsyncGenerator, Coroutine, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import TYPE_CHECKING, Any

from loguru import logger

from forersi.reporting import (
    BASELINE_ID,
    comparable_groups,
    comparison_baseline,
    group_measurements,
)
from forersi.utils.paths import write_private_text
from forersi.workflow_runtimes.activity_log import ActivityRecord, append_activity_record
from forersi.workflow_runtimes.deterministic_evaluator import (
    DETERMINISTIC_EVAL_LOG_RELPATH,
    MAX_AFFINITY_BYPASS_COUNT,
    MAX_INLINE_FAST_SCREEN_SECONDS,
    CandidatePrecheckOutcome,
    DeterministicEvalContract,
    DeterministicEvalResult,
    PlannedWaveRun,
    ReadonlyIntegrityManifest,
    WaveCandidateDescriptor,
    execute_deterministic_evaluation,
    order_wave_candidates_by_affinity,
    relock_shared_readonly_paths,
    run_candidate_wave_precheck,
    seal_readonly_integrity_manifest,
    unlock_shared_readonly_paths,
)
from forersi.workflow_runtimes.experiment_report import (
    EXPERIMENT_REPORT_FILENAME,
    ExecutionMode,
    ExperimentMetricResult,
    ExperimentReportSubmission,
    ParentMetricValue,
)
from forersi.workflow_runtimes.exploration_pool import ExplorationItem
from forersi.workflow_runtimes.metric_comparisons import format_recorded_measurement_comparisons
from forersi.workflow_runtimes.task_state import read_reference_landmarks

from .checkpoint import EXPERIMENTERS_WORKGROUP_NAME, EvaluationMode
from .experiment_timing import (
    calibrate_experiment_duration_estimate,
    pop_active_lease_and_advance_standby,
    settle_lease_standby_wait,
)
from .lease_teardown import (
    find_units_requiring_cleanup_command,
    is_pid_alive,
    run_lease_cleanup_command,
)
from .promotion_hooks import publish_runtime_hook_alert
from .state_machine import ActiveExperimentLease

if TYPE_CHECKING:
    from .experimenter_driver import ExperimentLeaseTable

__all__ = [
    "DETERMINISTIC_INLINE_OWNER_PREFIX",
    "DETERMINISTIC_WAVE_OWNER_PREFIX",
    "DeterministicWaveRunner",
]

ARTIFACTS_DIR_NAME = "artifacts"
DETERMINISTIC_WAVE_OWNER_PREFIX = "deterministic-wave-"
DETERMINISTIC_INLINE_OWNER_PREFIX = "deterministic-inline-"


class DeterministicWaveRunner:
    """0-token batch co-lease affinity-wave runner and read-only fast-screen pass-through owner."""

    def __init__(self, table: ExperimentLeaseTable) -> None:
        self.table = table
        self.contract: DeterministicEvalContract | None = None
        self.readonly_manifest: ReadonlyIntegrityManifest | None = None
        self.fault_reason: str | None = None
        self.resident_topology_by_group: dict[str, str] = {}
        self._consecutive_unknown_crashes: int = 0
        self._supervisor_task: asyncio.Task[None] | None = None
        self._wave_runners: dict[tuple[str, ...], asyncio.Task[None]] = {}
        self._planned_modes: dict[str, tuple[ExecutionMode, str]] = {}
        self._standby_meta: dict[str, tuple[str, CandidatePrecheckOutcome]] = {}
        self._affinity_bypasses: dict[str, int] = {}
        self._recorded_bypass_pairs: set[tuple[str, str]] = set()
        self._arrival_seq: dict[str, int] = {}
        self._arrival_counter: int = 0
        self._aborted_items: set[str] = set()
        self._settlement_tasks: set[asyncio.Task[None]] = set()
        self._unlocked_depth: int = 0
        self._active_runs: int = 0
        self._dispatch_lock: asyncio.Lock = asyncio.Lock()

    # ------------------------------------------------------------------
    # Read-only eligibility, fast-screen latency, and lease-owner queries
    # ------------------------------------------------------------------

    @staticmethod
    def is_deterministic_owner(owner: str | None) -> bool:
        """Return `True` when `owner` belongs to a 0-token deterministic wave or inline screen."""
        clean = (owner or "").strip()
        return clean.startswith((DETERMINISTIC_WAVE_OWNER_PREFIX, DETERMINISTIC_INLINE_OWNER_PREFIX))

    def can_evaluate(
        self,
        exploration_id: str,
        *,
        evaluation_mode: EvaluationMode | None = None,
    ) -> bool:
        """Return `True` when `exploration_id` is covered by an active, healthy 0-token contract."""
        table = self.table
        if not (table.runbook_ready or table.workflow.runbook_path.is_file()):
            return False
        if self.contract is None or self.fault_reason is not None:
            return False
        eid = exploration_id.strip()
        mode: EvaluationMode = (
            evaluation_mode if evaluation_mode is not None else table.queued_modes.get(eid, "full")
        )
        if not self.contract.command_for(mode):
            return False
        try:
            item = table.workflow.exploration_pool.get(eid)
        except FileNotFoundError:
            return False
        total_units = max(1, len(table.resource_units))
        needed = int(item.required_units or 1)
        if needed > total_units:
            return False
        dirty_units = {
            u for other in table.active_leases.values() if other.interrupted for u in other.units
        }
        return (total_units - len(dirty_units)) >= max(1, needed)

    def estimated_fast_screen_seconds(self) -> float | None:
        """Return empirical median `screen` seconds or `contract.declared_screen_seconds`."""
        if self.contract is None or not self.contract.command_for("screen"):
            return None
        pool_items = self.table.workflow.exploration_pool.list()
        calibrated, has_screen_history = calibrate_experiment_duration_estimate(
            pool_items,
            "screen",
        )
        if has_screen_history:
            return float(calibrated)
        if self.contract.declared_screen_seconds is not None:
            return float(self.contract.declared_screen_seconds)
        return None

    def can_run_inline_fast_screen(
        self,
        exploration_id: str,
        *,
        required_units: int = 1,
    ) -> bool:
        """Return `True` when non-exclusive `t_screen <= 60s` fast-screen can execute in-process."""
        eid = exploration_id.strip()
        if eid == BASELINE_ID or not self.can_evaluate(eid, evaluation_mode="screen"):
            return False
        if self.contract is None or self.contract.exclusive_service:
            return False
        screen_sec = self.estimated_fast_screen_seconds()
        if screen_sec is None or screen_sec > MAX_INLINE_FAST_SCREEN_SECONDS:
            return False
        table = self.table
        needed = max(1, min(int(required_units or 1), max(1, len(table.resource_units))))
        free_now = table.free_units()
        if len(free_now) < needed:
            return False
        higher_priority_units = 0
        for qid in table._ordered_queued_ids(exclude_deferred=True):
            if qid == eid:
                continue
            with suppress(FileNotFoundError):
                q_item = table.workflow.exploration_pool.get(qid)
                if table._queue_priority_tier(qid, q_item) < 2:
                    higher_priority_units += max(1, int(q_item.required_units or 1))
        return (len(free_now) - needed) >= higher_priority_units

    # ------------------------------------------------------------------
    # Contract lifecycle, `shared/` sealing, checkpointing, and wave supervision
    # ------------------------------------------------------------------

    @asynccontextmanager
    async def authorized_shared_edit_scope(self) -> AsyncGenerator[None]:
        """Temporarily unlock `shared/` read-only bits during authorized `Experimenter` turns."""
        wf = self.table.workflow
        self._unlocked_depth += 1
        if (
            self._unlocked_depth == 1
            and self.readonly_manifest is not None
            and self._active_runs == 0
        ):
            await asyncio.to_thread(
                unlock_shared_readonly_paths,
                wf.session_directory,
                self.readonly_manifest,
            )
        try:
            yield
        finally:
            self._unlocked_depth = max(0, self._unlocked_depth - 1)
            if self._unlocked_depth == 0 and self.contract is not None:
                try:
                    manifest = await asyncio.to_thread(
                        seal_readonly_integrity_manifest,
                        wf.session_directory,
                        self.contract,
                    )
                    self.readonly_manifest = manifest
                    wf.checkpoint.readonly_integrity_manifest = manifest
                    wf.save_checkpoint()
                except ValueError as seal_err:
                    self._trip_fault(
                        f"Failed to re-seal read-only evaluation paths after maintenance: {seal_err}"
                    )

    async def register_contract(
        self,
        contract: DeterministicEvalContract,
    ) -> ReadonlyIntegrityManifest:
        """Validate remote cleanup rules, seal read-only paths, and arm 0-token wave execution."""
        table = self.table
        wf = table.workflow
        commands = [cmd for cmd in (contract.screen_command, contract.full_command) if cmd]
        remote_units = find_units_requiring_cleanup_command(
            table.resource_units.keys(),
            table.resource_units,
            experiment_commands=commands,
        )
        if remote_units and not contract.cleanup_command:
            raise ValueError(
                f"Remote or off-box evaluation unit(s) {remote_units} require a non-empty "
                "`cleanup_command` in `evaluation_contract` so timeouts, kicks, or early stops "
                "reclaim remote compute cleanly."
            )
        manifest = await asyncio.to_thread(
            seal_readonly_integrity_manifest,
            wf.session_directory,
            contract,
        )
        if self._unlocked_depth > 0:
            await asyncio.to_thread(
                unlock_shared_readonly_paths,
                wf.session_directory,
                manifest,
            )
        self.contract = contract
        self.readonly_manifest = manifest
        self.fault_reason = None
        self._consecutive_unknown_crashes = 0
        wf.checkpoint.deterministic_eval_contract = contract
        wf.checkpoint.readonly_integrity_manifest = manifest
        wf.checkpoint.deterministic_fault_reason = None
        wf.save_checkpoint()
        self.ensure_supervisor()
        table.notify_queue()
        wf.explorers.wake_all()
        return manifest

    async def clear_contract(self) -> None:
        """Disarm 0-token deterministic execution and restore `Experimenter` LLM measurement turns."""
        table = self.table
        wf = table.workflow
        prior_manifest = self.readonly_manifest
        self.contract = None
        self.readonly_manifest = None
        self.fault_reason = None
        self._consecutive_unknown_crashes = 0
        wf.checkpoint.deterministic_eval_contract = None
        wf.checkpoint.readonly_integrity_manifest = None
        wf.checkpoint.deterministic_fault_reason = None
        if prior_manifest is not None:
            await asyncio.to_thread(
                unlock_shared_readonly_paths,
                wf.session_directory,
                prior_manifest,
            )
        wf.save_checkpoint()
        table.notify_queue()
        wf.explorers.wake_all()

    def note_arrival(self, exploration_id: str) -> None:
        """Record monotonic arrival sequence for anti-starvation affinity ordering."""
        eid = exploration_id.strip()
        if eid:
            self._arrival_counter += 1
            self._arrival_seq.setdefault(eid, self._arrival_counter)

    def mark_aborted(self, exploration_id: str) -> None:
        """Signal any running deterministic evaluation on `exploration_id` to terminate immediately."""
        eid = exploration_id.strip()
        if not eid:
            return
        if (
            self._active_runs > 0
            or eid in self.table.active_leases
            or bool(self._wave_runners)
        ):
            self._aborted_items.add(eid)
        self._purge_item_metadata(eid)

    def restore_from_checkpoint(self) -> None:
        """Rehydrate contract, sealed manifest, fault state, and across-pause deterministic leases."""
        table = self.table
        wf = table.workflow
        ckpt = wf.checkpoint
        self.contract = ckpt.deterministic_eval_contract
        self.readonly_manifest = ckpt.readonly_integrity_manifest
        self.fault_reason = ckpt.deterministic_fault_reason
        self.resident_topology_by_group = dict(ckpt.unit_group_resident_topology)
        for eid, lease in list(table.active_leases.items()):
            if not self.is_deterministic_owner(lease.owner) or lease.interrupted:
                continue
            if lease.pid is not None and is_pid_alive(lease.pid):
                lease.owner = ""
            else:
                pop_active_lease_and_advance_standby(table, eid)
                with suppress(FileNotFoundError):
                    item = wf.exploration_pool.get(eid)
                    if item.status == "experimenting":
                        wf.exploration_pool.update(
                            eid,
                            status="queued_for_experiment",
                            estimated_seconds=None,
                        )
                    table.open_queue_wait(eid)
                    if eid not in table.fifo_queue:
                        table.fifo_queue.appendleft(eid)
        if self.readonly_manifest is not None:
            relock_shared_readonly_paths(wf.session_directory, self.readonly_manifest)

    def stop_tasks(self) -> None:
        """Cancel background wave supervisor and unit-group runner tasks on pool teardown."""
        if self._supervisor_task is not None and not self._supervisor_task.done():
            self._supervisor_task.cancel()
        self._supervisor_task = None
        for runner in tuple(self._wave_runners.values()):
            if not runner.done():
                runner.cancel()
        self._wave_runners.clear()

    async def drain_settlements(self) -> None:
        """Await any in-flight asynchronous single-node report commits before workflow exit."""
        pending = [t for t in tuple(self._settlement_tasks) if not t.done()]
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self._settlement_tasks.clear()

    def ensure_supervisor(self) -> None:
        """Start the 0-token wave supervisor task when a deterministic contract is active."""
        if (
            self.contract is None
            or self.fault_reason is not None
            or self.table.workflow.should_stop_execution()
        ):
            return
        if self._supervisor_task is not None and not self._supervisor_task.done():
            return
        with suppress(RuntimeError):
            asyncio.get_running_loop()
            self._supervisor_task = self._spawn_runtime_task(self._run_wave_supervisor())

    # ------------------------------------------------------------------
    # Batch co-lease admission, `<0.1s` pre-check, affinity waves, & inline fast-screen
    # ------------------------------------------------------------------

    async def dispatch_waves(self) -> None:
        """Admit queued batches, run `<0.1s` off-lease pre-checks, and co-lease affinity waves.

        Purpose:
            Saturate evaluation units at 0 LLM tokens without degrading into 1-by-1 FIFO execution:
              1. Run `<0.1s` AST/conflict/topology pre-checks (plus optional `precheck_command`)
                 off-lease in parallel across queued deterministic candidates, bouncing broken
                 builds immediately in milliseconds.
              2. Claim free unit groups first so parallel hardware groups run concurrently, then
                 co-lease surplus candidates onto active wave unit groups (preferring groups whose
                 resident or active topology matches the candidate's `topology_key`).
              3. Order each unit group's co-leased batch via `order_wave_candidates_by_affinity`,
                 keeping 1 active runner (`co_lease_standby=False`) and freezing standby siblings
                 (`co_lease_standby=True`) in exact planned execution sequence.
        Caller:
            `_run_wave_supervisor` and `_run_unit_group_wave`.
        Output and side effects:
            Updates `table.active_leases`, `table.fifo_queue`, `_wave_runners`, and `checkpoint.json`.
        Failure invariants:
            Serialized by `self._dispatch_lock` so concurrent arrivals never double-claim units.

        Execution flow:
            parallel `<0.1s` off-lease precheck --> instant `bounce` on syntax/precheck errors
                --> pack surviving candidates across free units & matching active wave groups
                --> co-lease batch -> `order_wave_candidates_by_affinity` -> sync `active_leases`
                --> spawn `_run_unit_group_wave` per active unit group
        """
        table = self.table
        wf = table.workflow
        async with self._dispatch_lock:
            for finished_group in [
                grp for grp, task in list(self._wave_runners.items()) if task.done()
            ]:
                self._wave_runners.pop(finished_group, None)

            contract = self.contract
            if (
                contract is None
                or self.fault_reason is not None
                or not (table.runbook_ready or wf.runbook_path.is_file())
            ):
                return

            candidate_ids = [
                eid
                for eid in table._ordered_queued_ids(exclude_deferred=True)
                if self.can_evaluate(eid)
            ]
            if not candidate_ids:
                return

            # Stage 1: Off-lease parallel `<0.1s` pre-check across uninspected queued candidates.
            pool_items = wf.exploration_pool.list()
            items_by_id = {it.exploration_id: it for it in pool_items if it.exploration_id}
            need_precheck: list[tuple[str, ExplorationItem, str]] = []
            for eid in candidate_ids:
                item = items_by_id.get(eid)
                if item is None or item.status != "queued_for_experiment":
                    continue
                self.note_arrival(eid)
                fp = item.submitted_workspace_fingerprint or ""
                cached = self._standby_meta.get(eid)
                if cached is None or cached[0] != fp:
                    need_precheck.append((eid, item, fp))

            if need_precheck:
                any_res_topo = next(iter(self.resident_topology_by_group.values()), None)
                outcomes = await asyncio.gather(
                    *(
                        self._precheck_single_candidate(
                            contract=contract,
                            eid=eid,
                            item=item,
                            items_by_id=items_by_id,
                            resident_topology=any_res_topo,
                        )
                        for eid, item, _ in need_precheck
                    )
                )
                bounced_any = False
                for (eid, _, fp), outcome in zip(need_precheck, outcomes, strict=True):
                    if not outcome.ok and eid != BASELINE_ID:
                        self._purge_item_metadata(eid)
                        table.return_queued_item(
                            eid,
                            reason=outcome.bounce_reason or "Rejected by pre-check.",
                            retire=False,
                        )
                        bounced_any = True
                    else:
                        self._standby_meta[eid] = (fp, outcome)
                if bounced_any:
                    wf.explorers.wake_all()
                    wf.save_checkpoint()

            # Stage 2: Pack surviving candidates onto free unit groups first, then co-lease by affinity.
            surviving: list[tuple[str, ExplorationItem, CandidatePrecheckOutcome]] = []
            for eid in table._ordered_queued_ids(exclude_deferred=True):
                if not self.can_evaluate(eid):
                    continue
                with suppress(FileNotFoundError):
                    live_item = wf.exploration_pool.get(eid)
                    if live_item.status != "queued_for_experiment":
                        continue
                    cached = self._standby_meta.get(eid)
                    outcome = (
                        cached[1]
                        if cached is not None
                        else CandidatePrecheckOutcome(
                            ok=True,
                            warm_reuse_compatible=contract.supports_warm_reuse,
                        )
                    )
                    surviving.append((eid, live_item, outcome))

            if not surviving:
                return

            total_units = max(1, len(table.resource_units))
            available_free = list(table.free_units())
            target_groups_by_size: dict[int, list[tuple[str, ...]]] = {}
            for active_grp, runner_task in self._wave_runners.items():
                if not runner_task.done():
                    target_groups_by_size.setdefault(len(active_grp), []).append(active_grp)

            assigned_by_group: dict[tuple[str, ...], list[str]] = {}
            round_robin_cursor: dict[int, int] = {}
            for eid, item, outcome in surviving:
                needed = max(1, min(int(item.required_units or 1), total_units))
                if len(available_free) >= needed:
                    new_grp = tuple(available_free[:needed])
                    del available_free[:needed]
                    target_groups_by_size.setdefault(needed, []).append(new_grp)
                    assigned_by_group.setdefault(new_grp, []).append(eid)
                    continue

                matching_groups = target_groups_by_size.get(needed, [])
                if not matching_groups:
                    continue
                preferred_grp = next(
                    (
                        grp
                        for grp in matching_groups
                        if self._unit_group_effective_topology(grp) == outcome.topology_key
                    ),
                    None,
                )
                if preferred_grp is None:
                    idx = round_robin_cursor.get(needed, 0) % len(matching_groups)
                    round_robin_cursor[needed] = idx + 1
                    preferred_grp = matching_groups[idx]
                assigned_by_group.setdefault(preferred_grp, []).append(eid)

            if not assigned_by_group:
                return

            # Stage 3: Co-lease batches, reorder waves by affinity, and ensure wave runners.
            claimed_any = False
            for unit_group, batch_eids in assigned_by_group.items():
                wave_owner = self._wave_owner_for_units(unit_group)
                for eid in batch_eids:
                    with suppress(ValueError):
                        table.claim_units(
                            eid,
                            owner=wave_owner,
                            resource_ids=list(unit_group),
                            note="0-token deterministic affinity wave",
                            experimenter_model="deterministic-0token",
                        )
                        self._aborted_items.discard(eid)
                        claimed_any = True
                self._replan_unit_group_wave_order(unit_group)
                existing_runner = self._wave_runners.get(unit_group)
                if (existing_runner is None or existing_runner.done()) and any(
                    lease.owner == wave_owner and lease.units == unit_group and not lease.interrupted
                    for lease in table.active_leases.values()
                ):
                    self._wave_runners[unit_group] = self._spawn_runtime_task(
                        self._run_unit_group_wave(unit_group)
                    )

            if claimed_any:
                wf.save_checkpoint()
                wf.publish_agent_states()

    async def execute_inline_fast_screen(
        self,
        exploration_id: str,
        *,
        explorer_name: str,
        required_units: int = 1,
    ) -> dict[str, object] | None:
        """Execute a non-exclusive `t_screen <= 60s` read-only fast screen in-process for `Explorer`.

        Purpose:
            Run `evaluation_mode='screen'` inside a single `submit_exploration_update` MCP call
            with real unit leasing, OS read-only + SHA-256 tamper protection, and 0 `Experimenter`
            or `Checker` LLM wakeups.
        Caller:
            `ExplorerAgent.submit_exploration_update`.
        Output and side effects:
            Returns structured `ExperimentReport` + parent/`#0` comparison summary dict on inline
            completion/bounce/crash; returns `None` when units became busy or an infra fault needs
            formal queue fallback; raises `ValueError` on `tamper_detected`.
        Failure invariants:
            Always releases the temporary `deterministic-inline-*` unit lease before returning.
        """
        table = self.table
        wf = table.workflow
        eid = exploration_id.strip()
        contract = self.contract
        if contract is None or not self.can_run_inline_fast_screen(
            eid,
            required_units=required_units,
        ):
            return None

        inline_owner = f"{DETERMINISTIC_INLINE_OWNER_PREFIX}{explorer_name}"
        needed = max(1, min(int(required_units or 1), max(1, len(table.resource_units))))
        async with self._dispatch_lock:
            if not self.can_run_inline_fast_screen(eid, required_units=needed):
                return None
            chosen_units = list(table.free_units()[:needed])
            table.queued_modes[eid] = "screen"
            try:
                lease = table.claim_units(
                    eid,
                    owner=inline_owner,
                    resource_ids=chosen_units,
                    note="0-token inline read-only fast-screen",
                    experimenter_model="deterministic-inline-0token",
                )
            except ValueError:
                return None
            self._aborted_items.discard(eid)

        item = wf.exploration_pool.get(eid)
        item_dir = wf.exploration_pool.item_directory(eid, item.name)
        ws_path = (
            Path(item.code_workspace_path).resolve()
            if item.code_workspace_path and Path(item.code_workspace_path).is_dir()
            else None
        )
        parent_ws = self._resolve_primary_parent_workspace(item)
        ancestors_baselines = self._build_ancestor_baselines_map(eid)

        precheck = await run_candidate_wave_precheck(
            contract=contract,
            session_directory=wf.session_directory,
            shared_directory=wf.shared_directory,
            item_directory=item_dir,
            workspace_path=ws_path,
            parent_workspace_path=parent_ws,
            exploration_id=eid,
            evaluation_mode="screen",
            experiment_spec=item.experiment_spec,
            resident_topology=None,
        )
        if not precheck.ok:
            table.return_queued_item(
                eid,
                reason=precheck.bounce_reason or "Rejected by pre-check.",
                retire=False,
            )
            wf.save_checkpoint()
            return {
                "exploration_id": eid,
                "status": "exploring",
                "inline_fast_screen": True,
                "evaluation_mode": "screen",
                "bounced": True,
                "bounce_reason": precheck.bounce_reason or "Rejected by pre-check.",
                "next_guidance": (
                    "Fix the reported issue in your checkout and call `submit_exploration_update` "
                    "again in this turn, or retire cleanly with `has_experiment=False`."
                ),
            }

        planned_exec = precheck.explicit_execution_mode or "cold_start"
        self._apply_lease_planned_execution_mode(lease, planned_exec)
        if contract.cleanup_command:
            lease.cleanup_command = contract.cleanup_command
        if contract.screen_command:
            lease.experiment_commands = (contract.screen_command,)
        wf.publish_agent_states()

        started_clock = wf.sample_active_work_clock()
        started_mono = time.monotonic()

        def _bind_inline_pid(pid: int) -> None:
            lease.pid = pid
            wf.publish_agent_states()

        async def _run_inline_cleanup(
            rendered_cleanup_cmd: str,
            cleanup_reason: str,
        ) -> tuple[bool, str]:
            ok, summary, _ = await run_lease_cleanup_command(
                wf.session_directory,
                wf.runtime_directory,
                eid,
                rendered_cleanup_cmd,
                reason=cleanup_reason,
            )
            return ok, summary

        self._active_runs += 1
        try:
            result = await execute_deterministic_evaluation(
                contract=contract,
                manifest=self.readonly_manifest,
                session_directory=wf.session_directory,
                shared_directory=wf.shared_directory,
                runtime_directory=wf.runtime_directory,
                item_directory=item_dir,
                workspace_path=ws_path,
                parent_workspace_path=parent_ws,
                exploration_id=eid,
                evaluation_mode="screen",
                leased_units=lease.units,
                planned_execution_mode=planned_exec,
                resident_topology=None,
                topology_key=precheck.topology_key,
                target_metrics=item.target_metrics,
                ancestor_baselines=ancestors_baselines,
                inline=True,
                check_shared_mode_bits=(self._unlocked_depth == 0),
                on_pid_started=_bind_inline_pid,
                should_abort=lambda: (
                    eid in self._aborted_items or wf.should_stop_execution()
                ),
                run_cleanup_fn=_run_inline_cleanup,
            )
        except BaseException:
            if eid in table.active_leases:
                table.release_item_lease(eid, requeue=False)
                with suppress(FileNotFoundError):
                    wf.exploration_pool.update(eid, status="exploring", estimated_seconds=None)
            raise
        finally:
            self._active_runs = max(0, self._active_runs - 1)
            lease.pid = None

        ended_clock = wf.sample_active_work_clock()
        self._record_activity_span(
            member=inline_owner,
            step="inline_fast_screen",
            exploration_id=eid,
            started_clock=started_clock,
            ended_clock=ended_clock,
        )
        self._aborted_items.discard(eid)

        if result.kind == "tamper_detected":
            table.return_queued_item(
                eid,
                reason=f"Read-only evaluation integrity violation: {result.reason}",
                retire=False,
            )
            self._trip_fault(
                f"Inline fast-screen tamper_detected on `#{eid}`: {result.reason}",
                urgent_watchdog=True,
            )
            raise ValueError(
                f"Read-only evaluation integrity check failed ({result.reason}). "
                "Candidate measurement was discarded and `shared/` read-only locks were restored."
            )

        if result.kind in ("infra_fault", "cancelled"):
            table.release_item_lease(eid, requeue=True)
            if result.kind == "infra_fault":
                self._trip_fault(
                    f"Inline fast-screen infra_fault on `#{eid}`: {result.reason}"
                )
            return None

        if result.kind == "candidate_bounced":
            table.return_queued_item(eid, reason=result.reason, retire=False)
            wf.save_checkpoint()
            return {
                "exploration_id": eid,
                "status": "exploring",
                "inline_fast_screen": True,
                "evaluation_mode": "screen",
                "bounced": True,
                "bounce_reason": result.reason,
                "artifacts_log": str(item_dir / DETERMINISTIC_EVAL_LOG_RELPATH),
                "next_guidance": (
                    "Inspect the log and fix your checkout to re-screen in this turn, or retire "
                    "cleanly via `submit_exploration_update(..., has_experiment=False, disproof_summary=...)`."
                ),
            }

        if result.kind == "candidate_crashed":
            await asyncio.to_thread(
                self._write_candidate_crash_report,
                item=item,
                item_dir=item_dir,
                result=result,
                planned_execution_mode=planned_exec,
                ancestor_baselines=ancestors_baselines,
            )
            self._consecutive_unknown_crashes += 1
            if self._consecutive_unknown_crashes >= 2:
                self._trip_fault(
                    f"{self._consecutive_unknown_crashes} consecutive candidate crashes without "
                    f"`{EXPERIMENT_REPORT_FILENAME}` (latest inline screen on `#{eid}`: {result.reason})."
                )
        else:
            self._consecutive_unknown_crashes = 0

        try:
            submission = await table.publish_report_from_disk_async(
                eid,
                experimenter_name=inline_owner,
                experimenter_model="deterministic-inline-0token",
                fallback_started_monotonic=started_mono,
            )
        except (ValueError, OSError, RuntimeError) as val_err:
            table.release_item_lease(eid, requeue=True)
            self._trip_fault(
                f"Inline fast-screen report validation failed on `#{eid}`: {val_err}"
            )
            return None

        wf.save_checkpoint()
        comparison_lines = await asyncio.to_thread(self._format_settled_item_comparisons, eid)
        return {
            "exploration_id": eid,
            "status": "exploring",
            "inline_fast_screen": True,
            "evaluation_mode": "screen",
            "early_stopped": result.early_stopped,
            "wall_seconds": round(result.wall_seconds, 2),
            "experiment_summary": submission.experiment_summary,
            "measurements": [m.model_dump(mode="json") for m in submission.measurements],
            "comparisons_vs_parent_and_baseline": comparison_lines,
            "report_json_path": str(item_dir / EXPERIMENT_REPORT_FILENAME),
            "artifacts_directory": str(item_dir / ARTIFACTS_DIR_NAME),
            "next_guidance": (
                "Inspect `artifacts/` and the comparison deltas above: you may refine code and "
                "call `submit_exploration_update(evaluation_mode='screen')` again in this turn, "
                "retire immediately in 1 step with `submit_exploration_update(has_experiment=False, "
                "disproof_summary=...)`, submit `evaluation_mode='full'` directly, or end your "
                "turn now to enter `CONCLUDE_EXPLORATION` (where zero-edit winners can fast-track "
                "to `full` via `queue_full_directly=True` before cross-family `Checker` blind review)."
            ),
        }

    # ------------------------------------------------------------------
    # Internal wave loop, affinity replanning, and async single-node settlement
    # ------------------------------------------------------------------

    @staticmethod
    def _wave_owner_for_units(unit_group: Sequence[str]) -> str:
        joined = "-".join(str(u).strip() for u in unit_group if str(u).strip()) or "default"
        return f"{DETERMINISTIC_WAVE_OWNER_PREFIX}{joined}"

    def _spawn_runtime_task(self, coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        wf = self.table.workflow
        if wf.active_pool_workspace_id is not None:
            return wf.spawn_pool_worker_task(coro)
        return asyncio.create_task(coro)

    def _spawn_settlement_task(self, coro: Coroutine[Any, Any, None]) -> None:
        task: asyncio.Task[None] = asyncio.create_task(coro)
        self._settlement_tasks.add(task)
        task.add_done_callback(self._settlement_tasks.discard)

    def _purge_item_metadata(self, exploration_id: str) -> None:
        eid = exploration_id.strip()
        self._planned_modes.pop(eid, None)
        self._standby_meta.pop(eid, None)
        self._affinity_bypasses.pop(eid, None)
        self._arrival_seq.pop(eid, None)
        if self._recorded_bypass_pairs:
            self._recorded_bypass_pairs = {
                pair for pair in self._recorded_bypass_pairs if eid not in pair
            }

    async def _run_wave_supervisor(self) -> None:
        table = self.table
        wf = table.workflow
        while not wf.should_stop_execution():
            wake_signal = table.queue_wake
            if (
                self.contract is not None
                and self.fault_reason is None
                and (table.runbook_ready or wf.runbook_path.is_file())
                and not (table.study_in_progress and table._proactive_infra_agent is None)
            ):
                await self.dispatch_waves()
            await wf.wait_for_first_signal(
                wake_signal.wait(),
                wf.stop_requested.wait(),
                wf.task.wait_for_stop(),
            )

    async def _precheck_single_candidate(
        self,
        *,
        contract: DeterministicEvalContract,
        eid: str,
        item: ExplorationItem,
        items_by_id: Mapping[str, ExplorationItem],
        resident_topology: str | None,
    ) -> CandidatePrecheckOutcome:
        wf = self.table.workflow
        item_dir = wf.exploration_pool.item_directory(eid, item.name)
        ws_path = (
            Path(item.code_workspace_path).resolve()
            if item.code_workspace_path and Path(item.code_workspace_path).is_dir()
            else None
        )
        parent_id = item.provisioned_from_parent_id or (
            item.parent_exploration_ids[0] if item.parent_exploration_ids else None
        )
        parent_item = items_by_id.get(parent_id) if parent_id else None
        parent_ws = (
            Path(parent_item.code_workspace_path).resolve()
            if (
                parent_item is not None
                and parent_item.code_workspace_path
                and Path(parent_item.code_workspace_path).is_dir()
            )
            else None
        )
        mode = self.table.queued_modes.get(eid, "full")
        return await run_candidate_wave_precheck(
            contract=contract,
            session_directory=wf.session_directory,
            shared_directory=wf.shared_directory,
            item_directory=item_dir,
            workspace_path=ws_path,
            parent_workspace_path=parent_ws,
            exploration_id=eid,
            evaluation_mode=mode,
            experiment_spec=item.experiment_spec,
            resident_topology=resident_topology,
        )

    def _unit_group_effective_topology(self, unit_group: tuple[str, ...]) -> str | None:
        wave_owner = self._wave_owner_for_units(unit_group)
        for eid, lease in self.table.active_leases.items():
            if (
                lease.owner == wave_owner
                and lease.units == unit_group
                and not lease.co_lease_standby
            ) and (planned := self._planned_modes.get(eid)):
                return planned[1]
        return self.resident_topology_by_group.get(",".join(unit_group))

    def _apply_lease_planned_execution_mode(
        self,
        lease: ActiveExperimentLease,
        planned_mode: ExecutionMode,
    ) -> None:
        """Sync planned `ExecutionMode` onto `lease` for stratified live duration calibration."""
        if lease.execution_mode != planned_mode:
            with suppress(ValueError):
                self.table.claim_units(
                    lease.item_id,
                    owner=lease.owner,
                    resource_ids=list(lease.units),
                    note=lease.note,
                    experimenter_model="deterministic-0token",
                    execution_mode=planned_mode,
                )

    def _replan_unit_group_wave_order(self, unit_group: tuple[str, ...]) -> None:
        table = self.table
        wf = table.workflow
        contract = self.contract
        if contract is None:
            return
        wave_owner = self._wave_owner_for_units(unit_group)
        group_label = ",".join(unit_group)
        group_leases = [
            lease
            for lease in table.active_leases.values()
            if lease.owner == wave_owner and lease.units == unit_group and not lease.interrupted
        ]
        if not group_leases:
            return

        has_live_runner = (
            unit_group in self._wave_runners and not self._wave_runners[unit_group].done()
        )
        pinned_active = next(
            (
                lease
                for lease in group_leases
                if not lease.co_lease_standby
                and (has_live_runner or lease.pid is not None or bool(lease.experiment_commands))
            ),
            None,
        )
        reorder_targets = [
            lease for lease in group_leases if pinned_active is None or lease is not pinned_active
        ]
        if pinned_active is not None:
            pinned_plan = self._planned_modes.get(pinned_active.item_id)
            anchor_topology = (
                pinned_plan[1]
                if pinned_plan is not None
                else self.resident_topology_by_group.get(group_label)
            )
        else:
            anchor_topology = self.resident_topology_by_group.get(group_label)

        descriptors: list[WaveCandidateDescriptor] = []
        for idx, lease in enumerate(reorder_targets):
            eid = lease.item_id
            try:
                item = wf.exploration_pool.get(eid)
            except FileNotFoundError:
                continue
            tier = table._queue_priority_tier(eid, item, evaluation_mode=lease.evaluation_mode)
            cached = self._standby_meta.get(eid)
            meta = (
                cached[1]
                if cached is not None
                else CandidatePrecheckOutcome(
                    ok=True,
                    warm_reuse_compatible=contract.supports_warm_reuse,
                )
            )
            descriptors.append(
                WaveCandidateDescriptor(
                    exploration_id=eid,
                    priority_tier=tier,
                    estimated_seconds=max(1, int(lease.estimated_seconds or 60)),
                    topology_key=meta.topology_key,
                    hot_reload_compatible=meta.hot_reload_compatible,
                    warm_reuse_compatible=meta.warm_reuse_compatible,
                    explicit_execution_mode=meta.explicit_execution_mode,
                    affinity_bypasses=self._affinity_bypasses.get(eid, 0),
                    arrival_order=self._arrival_seq.get(eid, idx),
                )
            )

        planned_runs: list[PlannedWaveRun] = order_wave_candidates_by_affinity(
            descriptors,
            resident_topology=anchor_topology,
            max_affinity_bypasses=MAX_AFFINITY_BYPASS_COUNT,
        )
        if not planned_runs and pinned_active is None:
            return

        for run_slot in planned_runs:
            self._planned_modes[run_slot.exploration_id] = (
                run_slot.planned_execution_mode,
                run_slot.topology_key,
            )
            if target_lease := table.active_leases.get(run_slot.exploration_id):
                self._apply_lease_planned_execution_mode(
                    target_lease,
                    run_slot.planned_execution_mode,
                )
            for bypassed_eid in run_slot.bypassed_ids:
                pair = (run_slot.exploration_id, bypassed_eid)
                if pair not in self._recorded_bypass_pairs:
                    self._recorded_bypass_pairs.add(pair)
                    self._affinity_bypasses[bypassed_eid] = (
                        self._affinity_bypasses.get(bypassed_eid, 0) + 1
                    )

        ordered_group_ids: list[str] = []
        if pinned_active is not None:
            ordered_group_ids.append(pinned_active.item_id)
        ordered_group_ids.extend(r.exploration_id for r in planned_runs)

        if len(ordered_group_ids) > 1:
            for gid in ordered_group_ids:
                if g_lease := table.active_leases.get(gid):
                    g_lease.shared_pipeline = True

        now_elapsed = round(wf.sample_active_work_clock(), 3)
        now_epoch = time.time()
        now_mono = time.monotonic()
        lead_eid = ordered_group_ids[0]
        for gid in ordered_group_ids:
            g_lease = table.active_leases.get(gid)
            if g_lease is None:
                continue
            if gid == lead_eid:
                if g_lease.co_lease_standby:
                    settle_lease_standby_wait(
                        table,
                        g_lease,
                        now_elapsed=now_elapsed,
                        now_epoch=now_epoch,
                        now_monotonic=now_mono,
                    )
            elif not g_lease.co_lease_standby:
                g_lease.co_lease_standby = True
                g_lease.started_at_elapsed = now_elapsed
                g_lease.started_at_epoch = now_epoch
                g_lease.started_at_monotonic = now_mono

        group_id_set = set(ordered_group_ids)
        reordered_leases: dict[str, ActiveExperimentLease] = {}
        inserted = False
        for existing_eid, existing_lease in list(table.active_leases.items()):
            if existing_eid in group_id_set:
                if not inserted:
                    for gid in ordered_group_ids:
                        if (target_lease := table.active_leases.get(gid)) is not None:
                            reordered_leases[gid] = target_lease
                    inserted = True
            else:
                reordered_leases[existing_eid] = existing_lease
        if not inserted:
            for gid in ordered_group_ids:
                if (target_lease := table.active_leases.get(gid)) is not None:
                    reordered_leases[gid] = target_lease
        table.active_leases = reordered_leases

    async def _run_unit_group_wave(self, unit_group: tuple[str, ...]) -> None:
        table = self.table
        wf = table.workflow
        wave_owner = self._wave_owner_for_units(unit_group)
        group_label = ",".join(unit_group)
        try:
            while (
                not wf.should_stop_execution()
                and self.contract is not None
                and self.fault_reason is None
            ):
                active_lease: ActiveExperimentLease | None = None
                async with self._dispatch_lock:
                    group_leases = [
                        lease
                        for lease in table.active_leases.values()
                        if lease.owner == wave_owner
                        and lease.units == unit_group
                        and not lease.interrupted
                    ]
                    if group_leases:
                        active_lease = next(
                            (
                                candidate_lease
                                for candidate_lease in group_leases
                                if not candidate_lease.co_lease_standby
                            ),
                            None,
                        )
                        if active_lease is None:
                            settle_lease_standby_wait(table, group_leases[0])
                            active_lease = group_leases[0]
                            self._replan_unit_group_wave_order(unit_group)

                if active_lease is None:
                    await self.dispatch_waves()
                    async with self._dispatch_lock:
                        active_lease = next(
                            (
                                lease
                                for lease in table.active_leases.values()
                                if lease.owner == wave_owner
                                and lease.units == unit_group
                                and not lease.interrupted
                                and not lease.co_lease_standby
                            ),
                            None,
                        )
                    if active_lease is None:
                        return

                contract = self.contract
                if contract is None:
                    return
                eid = active_lease.item_id
                eval_mode = active_lease.evaluation_mode
                planned_mode, topo_key = self._planned_modes.get(
                    eid,
                    ("cold_start", "default"),
                )
                self._apply_lease_planned_execution_mode(active_lease, planned_mode)
                resident_topo = self.resident_topology_by_group.get(group_label)

                try:
                    item = wf.exploration_pool.get(eid)
                except FileNotFoundError:
                    table.release_item_lease(eid, requeue=False)
                    self._purge_item_metadata(eid)
                    continue

                item_dir = wf.exploration_pool.item_directory(eid, item.name)
                ws_path = (
                    Path(item.code_workspace_path).resolve()
                    if item.code_workspace_path and Path(item.code_workspace_path).is_dir()
                    else None
                )
                parent_ws = self._resolve_primary_parent_workspace(item)
                ancestors_baselines = self._build_ancestor_baselines_map(eid)

                if contract.cleanup_command:
                    active_lease.cleanup_command = contract.cleanup_command
                if cmd_tmpl := (contract.command_for(eval_mode) or ""):
                    active_lease.experiment_commands = (cmd_tmpl,)
                wf.publish_agent_states()

                started_clock = wf.sample_active_work_clock()
                started_mono = time.monotonic()

                def _bind_pid(pid: int, bound_lease: ActiveExperimentLease = active_lease) -> None:
                    bound_lease.pid = pid
                    wf.publish_agent_states()

                async def _run_cleanup(
                    rendered_cleanup_cmd: str,
                    cleanup_reason: str,
                    bound_eid: str = eid,
                ) -> tuple[bool, str]:
                    ok, summary, _ = await run_lease_cleanup_command(
                        wf.session_directory,
                        wf.runtime_directory,
                        bound_eid,
                        rendered_cleanup_cmd,
                        reason=cleanup_reason,
                    )
                    return ok, summary

                self._active_runs += 1
                try:
                    result = await execute_deterministic_evaluation(
                        contract=contract,
                        manifest=self.readonly_manifest,
                        session_directory=wf.session_directory,
                        shared_directory=wf.shared_directory,
                        runtime_directory=wf.runtime_directory,
                        item_directory=item_dir,
                        workspace_path=ws_path,
                        parent_workspace_path=parent_ws,
                        exploration_id=eid,
                        evaluation_mode=eval_mode,
                        leased_units=unit_group,
                        planned_execution_mode=planned_mode,
                        resident_topology=resident_topo,
                        topology_key=topo_key,
                        target_metrics=item.target_metrics,
                        ancestor_baselines=ancestors_baselines,
                        inline=False,
                        check_shared_mode_bits=(self._unlocked_depth == 0),
                        on_pid_started=_bind_pid,
                        should_abort=lambda bound_eid=eid: (
                            bound_eid in self._aborted_items or wf.should_stop_execution()
                        ),
                        preserve_process_on_cancel=self._should_preserve_process_on_cancel,
                        run_cleanup_fn=_run_cleanup,
                    )
                finally:
                    self._active_runs = max(0, self._active_runs - 1)
                    active_lease.pid = None

                ended_clock = wf.sample_active_work_clock()
                self._record_activity_span(
                    member=wave_owner,
                    step=f"deterministic_{eval_mode}",
                    exploration_id=eid,
                    started_clock=started_clock,
                    ended_clock=ended_clock,
                )
                self._purge_item_metadata(eid)

                if eid in self._aborted_items or result.kind == "cancelled":
                    self._aborted_items.discard(eid)
                    if wf.should_stop_execution():
                        return
                    continue

                if result.kind == "settled":
                    self._consecutive_unknown_crashes = 0
                    if result.settled_topology_key:
                        self.resident_topology_by_group[group_label] = result.settled_topology_key
                    else:
                        self.resident_topology_by_group.pop(group_label, None)
                    wf.checkpoint.unit_group_resident_topology = dict(
                        self.resident_topology_by_group
                    )

                    if (
                        eid == BASELINE_ID
                        and eval_mode == "full"
                        and contract.screen_command
                        and (
                            contract.screen_command != contract.full_command
                            or contract.declared_screen_seconds is not None
                            or "FRSI_EVALUATION_MODE" in contract.screen_command
                            or "{evaluation_mode}" in contract.screen_command
                        )
                    ):
                        await self._auto_calibrate_baseline_screen_on_leased_units(
                            contract=contract,
                            unit_group=unit_group,
                        )

                    # Stage: <1ms hardware handoff to wave sibling `i+1`, paired with background
                    # asynchronous single-node `experiment_report.json` settlement for `eid`.
                    with suppress(ValueError):
                        table.finish_hardware_run_and_release_units(eid, owner=wave_owner)
                    async with self._dispatch_lock:
                        self._replan_unit_group_wave_order(unit_group)
                    self._spawn_settlement_task(
                        self._settle_completed_report(
                            eid,
                            owner=wave_owner,
                            started_monotonic=started_mono,
                        )
                    )
                    continue

                if result.kind == "candidate_bounced":
                    table.return_queued_item(eid, reason=result.reason, retire=False)
                    wf.explorers.wake_all()
                    wf.save_checkpoint()
                    continue

                if result.kind == "candidate_crashed":
                    self.resident_topology_by_group.pop(group_label, None)
                    wf.checkpoint.unit_group_resident_topology = dict(
                        self.resident_topology_by_group
                    )
                    await asyncio.to_thread(
                        self._write_candidate_crash_report,
                        item=item,
                        item_dir=item_dir,
                        result=result,
                        planned_execution_mode=planned_mode,
                        ancestor_baselines=ancestors_baselines,
                    )
                    with suppress(ValueError):
                        table.finish_hardware_run_and_release_units(eid, owner=wave_owner)
                    async with self._dispatch_lock:
                        self._replan_unit_group_wave_order(unit_group)
                    self._spawn_settlement_task(
                        self._settle_completed_report(
                            eid,
                            owner=wave_owner,
                            started_monotonic=started_mono,
                        )
                    )
                    self._consecutive_unknown_crashes += 1
                    if self._consecutive_unknown_crashes >= 2:
                        self._release_wave_standby_leases(wave_owner, unit_group)
                        self._trip_fault(
                            f"{self._consecutive_unknown_crashes} consecutive candidate crashes "
                            f"without `{EXPERIMENT_REPORT_FILENAME}` (latest on `#{eid}`: "
                            f"{result.reason}). Verify shared host/harness health."
                        )
                        return
                    continue

                self.resident_topology_by_group.pop(group_label, None)
                wf.checkpoint.unit_group_resident_topology = dict(self.resident_topology_by_group)
                table.release_item_lease(eid, requeue=(result.kind != "tamper_detected"))
                if result.kind == "tamper_detected":
                    table.return_queued_item(
                        eid,
                        reason=f"Read-only evaluation integrity violation: {result.reason}",
                        retire=False,
                    )
                    wf.explorers.wake_all()
                self._release_wave_standby_leases(wave_owner, unit_group)
                self._trip_fault(
                    f"Deterministic evaluator {result.kind} on `#{eid}`: {result.reason}",
                    urgent_watchdog=(result.kind == "tamper_detected"),
                )
                return
        finally:
            if self._wave_runners.get(unit_group) is asyncio.current_task():
                self._wave_runners.pop(unit_group, None)
            table.notify_queue()

    async def _settle_completed_report(
        self,
        exploration_id: str,
        *,
        owner: str,
        started_monotonic: float,
    ) -> None:
        table = self.table
        wf = table.workflow
        eid = exploration_id.strip()
        try:
            await table.publish_report_from_disk_async(
                eid,
                experimenter_name=owner,
                experimenter_model="deterministic-0token",
                fallback_started_monotonic=started_monotonic,
            )
            wf.save_checkpoint()
            wf.explorers.wake_all()
        except (ValueError, OSError, RuntimeError) as err:
            self._requeue_single_unreported_run(eid)
            self._trip_fault(f"Deterministic report validation failed on `#{eid}`: {err}")

    def _requeue_single_unreported_run(self, exploration_id: str) -> None:
        table = self.table
        wf = table.workflow
        eid = exploration_id.strip()
        unreported = table._completed_unreported_runs.pop(eid, None)
        if unreported is not None and unreported.unsettled_standby_window > 0.0:
            table.node_queued_seconds[eid] = round(
                table.node_queued_seconds.get(eid, 0.0) + unreported.unsettled_standby_window,
                3,
            )
        with suppress(FileNotFoundError):
            item = wf.exploration_pool.get(eid)
            if item.status == "experimenting" and eid not in table.active_leases:
                wf.exploration_pool.update(
                    eid,
                    status="queued_for_experiment",
                    estimated_seconds=None,
                )
                table.open_queue_wait(eid)
                if eid not in table.fifo_queue:
                    table.fifo_queue.appendleft(eid)
        wf.publish_agent_states()
        table.notify_queue()

    def _release_wave_standby_leases(
        self,
        wave_owner: str,
        unit_group: tuple[str, ...],
    ) -> None:
        for other_eid, other_lease in list(self.table.active_leases.items()):
            if (
                other_lease.owner == wave_owner
                and other_lease.units == unit_group
                and not other_lease.interrupted
            ):
                self._purge_item_metadata(other_eid)
                self.table.release_item_lease(other_eid, requeue=True)

    def _trip_fault(
        self,
        reason: str,
        *,
        urgent_watchdog: bool = False,
    ) -> None:
        wf = self.table.workflow
        cleaned = " ".join(reason.split())
        logger.warning("Deterministic evaluator escalated to Experimenter LLM: {}", cleaned)
        self.fault_reason = cleaned
        wf.checkpoint.deterministic_fault_reason = cleaned
        wf.save_checkpoint()
        publish_runtime_hook_alert(wf, f"Deterministic evaluator alert: {cleaned}")
        if urgent_watchdog and wf.watchdog_sidecar_running:
            wf.request_watchdog_review(
                f"deterministic_eval_tamper_or_fault: {cleaned}",
                urgent=True,
            )
        self.table.notify_queue()

    async def _auto_calibrate_baseline_screen_on_leased_units(
        self,
        *,
        contract: DeterministicEvalContract,
        unit_group: tuple[str, ...],
    ) -> None:
        wf = self.table.workflow
        try:
            base_item = wf.exploration_pool.get(BASELINE_ID)
        except FileNotFoundError:
            return
        base_dir = wf.exploration_pool.item_directory(BASELINE_ID, base_item.name)
        base_rep_file = base_dir / EXPERIMENT_REPORT_FILENAME
        if not base_rep_file.is_file():
            return
        calib_dir = (wf.runtime_directory / "eval_tmp" / "baseline_screen_cal").resolve()
        ws_path = (
            Path(base_item.code_workspace_path).resolve()
            if base_item.code_workspace_path and Path(base_item.code_workspace_path).is_dir()
            else None
        )
        await asyncio.to_thread(calib_dir.mkdir, 0o700, True, True)
        try:
            screen_res = await execute_deterministic_evaluation(
                contract=contract,
                manifest=self.readonly_manifest,
                session_directory=wf.session_directory,
                shared_directory=wf.shared_directory,
                runtime_directory=wf.runtime_directory,
                item_directory=calib_dir,
                workspace_path=ws_path,
                exploration_id=BASELINE_ID,
                evaluation_mode="screen",
                leased_units=unit_group,
                planned_execution_mode=(
                    "warm_reuse" if contract.supports_warm_reuse else "cold_start"
                ),
                inline=False,
                check_shared_mode_bits=(self._unlocked_depth == 0),
            )
            if screen_res.kind != "settled":
                return
            rep_file = calib_dir / EXPERIMENT_REPORT_FILENAME
            if not rep_file.is_file():
                return
            screen_sub = ExperimentReportSubmission.model_validate_json(
                await asyncio.to_thread(rep_file.read_text, "utf-8")
            )
            full_sub = ExperimentReportSubmission.model_validate_json(
                await asyncio.to_thread(base_rep_file.read_text, "utf-8")
            )
            valid_conditions = {m.condition for m in full_sub.measurements if m.status == "valid"}
            covered_pairs = {
                (m.condition, m.metric)
                for m in full_sub.measurements
                if m.status in ("valid", "reference") and m.value is not None
            }
            cal_artifacts_dst = base_dir / ARTIFACTS_DIR_NAME / "baseline_screen_calibration"
            cal_src = calib_dir / ARTIFACTS_DIR_NAME
            if cal_src.is_dir():
                await asyncio.to_thread(
                    self._copy_calibration_artifacts,
                    cal_src,
                    cal_artifacts_dst,
                )
            extra_rows: list[ExperimentMetricResult] = []
            for row in screen_sub.measurements:
                if row.value is None or row.status == "failed":
                    continue
                if (row.condition, row.metric) in covered_pairs or row.condition in valid_conditions:
                    continue
                ev = row.evidence.strip()
                if ev.startswith("artifacts/"):
                    ev = f"artifacts/baseline_screen_calibration/{ev.removeprefix('artifacts/')}"
                extra_rows.append(
                    row.model_copy(
                        update={
                            "status": "reference",
                            "evidence": (
                                ev
                                or "artifacts/baseline_screen_calibration/deterministic_eval.log"
                            ),
                        }
                    )
                )
            if extra_rows:
                merged_cmds = list(full_sub.experiment_commands)
                if screen_res.executed_command and screen_res.executed_command not in merged_cmds:
                    merged_cmds.append(screen_res.executed_command)
                merged_sub = full_sub.model_copy(
                    update={
                        "measurements": [*full_sub.measurements, *extra_rows],
                        "experiment_commands": merged_cmds,
                    }
                )
                await asyncio.to_thread(
                    write_private_text,
                    base_rep_file,
                    merged_sub.model_dump_json(indent=2) + "\n",
                )
        except (OSError, ValueError, RuntimeError) as cal_err:
            logger.debug("Skipped optional #0 fast-screen auto-calibration: {}", cal_err)

    @staticmethod
    def _copy_calibration_artifacts(src_dir: Path, dst_dir: Path) -> None:
        shutil.rmtree(dst_dir, ignore_errors=True)
        shutil.copytree(src_dir, dst_dir)

    def _resolve_primary_parent_workspace(self, item: ExplorationItem) -> Path | None:
        parent_id = item.provisioned_from_parent_id or (
            item.parent_exploration_ids[0] if item.parent_exploration_ids else None
        )
        if not parent_id:
            return None
        with suppress(FileNotFoundError):
            parent_item = self.table.workflow.exploration_pool.get(parent_id)
            if parent_item.code_workspace_path and Path(parent_item.code_workspace_path).is_dir():
                return Path(parent_item.code_workspace_path).resolve()
        return None

    def _build_ancestor_baselines_map(
        self,
        exploration_id: str,
    ) -> dict[tuple[str, str, str], tuple[ParentMetricValue, ...]]:
        wf = self.table.workflow
        pool_items = wf.exploration_pool.list()
        items_by_id = {it.exploration_id: it for it in pool_items if it.exploration_id}
        cand = items_by_id.get(exploration_id)
        if cand is None or exploration_id == BASELINE_ID:
            return {}
        ref_ids = list(dict.fromkeys([BASELINE_ID, *cand.parent_exploration_ids]))
        mapping: dict[tuple[str, str, str], list[ParentMetricValue]] = {}
        for ref_id in ref_ids:
            ref_item = items_by_id.get(ref_id)
            if ref_item is None:
                continue
            ref_dir = wf.exploration_pool.item_directory(ref_id, ref_item.name)
            seen_for_ref: set[tuple[str, str, str]] = set()
            for row in (
                *ref_item.measurements,
                *(m for st in ref_item.prior_stage_evaluations for m in st.measurements),
            ):
                if row.status in ("valid", "reference") and row.value is not None:
                    key = (row.condition, row.metric, row.unit)
                    if key not in seen_for_ref:
                        seen_for_ref.add(key)
                        raw_ev = row.evidence.strip()
                        ev_base = raw_ev.partition("#")[0].strip()
                        ev_frag = f"#{raw_ev.partition('#')[2]}" if "#" in raw_ev else ""
                        resolved_ev = raw_ev
                        if ev_base and not Path(ev_base).is_absolute():
                            cand_ev = (ref_dir / ev_base).resolve()
                            if cand_ev.exists():
                                resolved_ev = f"{cand_ev}{ev_frag}"
                            elif (ref_dir / EXPERIMENT_REPORT_FILENAME).is_file():
                                resolved_ev = str((ref_dir / EXPERIMENT_REPORT_FILENAME).resolve())
                            else:
                                resolved_ev = f"exploration #{ref_id} recorded measurement"
                        mapping.setdefault(key, []).append(
                            ParentMetricValue(
                                exploration_id=ref_id,
                                value=float(row.value),
                                evidence=resolved_ev or f"exploration #{ref_id}",
                            )
                        )
        return {k: tuple(v) for k, v in mapping.items()}

    @staticmethod
    def _write_candidate_crash_report(
        *,
        item: ExplorationItem,
        item_dir: Path,
        result: DeterministicEvalResult,
        planned_execution_mode: ExecutionMode,
        ancestor_baselines: Mapping[tuple[str, str, str], tuple[ParentMetricValue, ...]],
    ) -> None:
        failed_rows = [
            ExperimentMetricResult(
                condition=t.condition,
                metric=t.metric,
                unit=t.unit,
                direction=t.direction,
                status="failed",
                value=None,
                evidence=DETERMINISTIC_EVAL_LOG_RELPATH,
                parents=list(ancestor_baselines.get((t.condition, t.metric, t.unit), ())),
            )
            for t in item.target_metrics
        ]
        summary_txt = " ".join(f"Candidate evaluation failed: {result.reason}".split())[:240]
        submission = ExperimentReportSubmission(
            exploration_id=item.exploration_id or "",
            experiment_commands=[result.executed_command] if result.executed_command else [],
            execution_mode=planned_execution_mode,
            startup_load_seconds=0.0,
            active_eval_seconds=round(result.wall_seconds, 2),
            experiment_summary=summary_txt,
            resources_released=True,
            measurements=failed_rows,
        )
        write_private_text(
            item_dir / EXPERIMENT_REPORT_FILENAME,
            submission.model_dump_json(indent=2) + "\n",
        )

    def _format_settled_item_comparisons(self, exploration_id: str) -> list[str]:
        wf = self.table.workflow
        pool_items = wf.exploration_pool.list()
        items_by_id = {it.exploration_id: it for it in pool_items if it.exploration_id}
        item = items_by_id.get(exploration_id)
        if item is None or not item.measurements:
            return []
        base_idx, m_groups = group_measurements(pool_items)
        baselines_by_key = {
            k: comparison_baseline(obs, base_idx)
            for k, obs in comparable_groups(pool_items, m_groups).items()
        }
        rows, notes = format_recorded_measurement_comparisons(
            item,
            items_by_id,
            baselines_by_key,
            read_reference_landmarks(wf.session_directory),
        )
        return [*rows, *notes]

    def _should_preserve_process_on_cancel(self) -> bool:
        wf = self.table.workflow
        task_stop = wf.task.recorded_stop
        if task_stop is not None and not task_stop.is_budget_limit:
            return False
        return bool(
            wf.pausing_on_shutdown
            or wf.standby
            or bool(wf.stop_reason)
            or (task_stop is not None and task_stop.is_budget_limit)
        )

    def _record_activity_span(
        self,
        *,
        member: str,
        step: str,
        exploration_id: str,
        started_clock: float,
        ended_clock: float,
    ) -> None:
        wf = self.table.workflow
        if wf.storage_abandoned or ended_clock <= started_clock:
            return
        with suppress(OSError):
            append_activity_record(
                wf.runtime_directory,
                ActivityRecord(
                    workgroup=EXPERIMENTERS_WORKGROUP_NAME,
                    agent=member,
                    role="Experimenter",
                    kind="measuring",
                    step=step,
                    node_ids=(exploration_id,),
                    start_seconds=round(started_clock, 3),
                    end_seconds=round(ended_clock, 3),
                ),
            )
