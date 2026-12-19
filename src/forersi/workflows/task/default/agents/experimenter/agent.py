# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Experimenter role owning solver environments, shared harnesses, and measurements under pool leases.

During Wave 0 (when `shared/experiment_runbook.md` is absent or inherited from `--reference`),
the lead `ExperimenterAgent` provisions multi-host solver toolchains, shared reference assets,
and `experiment_runbook.md`, aligns with `target_profile.md`, and joins the resident pool to run
candidate waves, status checks, targeted infrastructure requests, and 1x/epoch idle hardening.
"""

from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager, suppress
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING

from forersi.agent_runtimes.tool_mcp import register_agent_tool
from forersi.config import AgentConfig
from forersi.reporting import BASELINE_ID
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes.base_agent import (
    BaseAgent,
    ExpectedToolCalls,
)
from forersi.workflow_runtimes.experiment_report import (
    EXPERIMENT_REPORT_FILENAME,
    EXPERIMENT_REPORT_MARKDOWN_FILENAME,
    ExperimentReport,
)
from forersi.workflow_runtimes.exploration_pool import ExplorationItem
from forersi.workflow_runtimes.workgroup import Workgroup

from ...reference_adoption import REFERENCE_RUNBOOK_NOTE_RE
from .tools import (
    assess_queued_experiment,
    claim_experiment,
    confirm_experiment_cleanup,
    list_experiments,
    return_queued_experiment,
    set_experiment_capacity,
    set_experiment_resources,
    submit_experiment_report,
    track_experiment,
)

if TYPE_CHECKING:
    from ...checkpoint import ExperimentQueueHint
    from ...workflow import TaskDefaultWorkflow

__all__ = ["ExperimenterAgent", "is_actionable_experimenter_notice"]

ACTIONABLE_INBOX_PREFIXES = (
    "[Watchdog #",
    "[Team message · workgroup:experimenters ",
    "[Team message · direct ",
)


def is_actionable_experimenter_notice(entry: Mapping[str, object]) -> bool:
    """Return True when `entry` is a non-peer Watchdog nudge or targeted `experimenters` request."""
    message = str(entry.get("message", ""))
    sender = str(entry.get("sender", ""))
    return not sender.startswith(("workflow", "experimenters/")) and message.startswith(
        ACTIONABLE_INBOX_PREFIXES
    )


class ExperimenterAgent(BaseAgent):
    """Own solver/evaluation infrastructure and execute measurements under dynamic pool leases.

    Lifecycle managed by `ExperimentSubflow`:
        [Wave 0 / `--reference`] `study_framework` + `profile_alignment` --> joins resident pool
        [resident Experimenter]  [loop: `run_experiments` | `check_experiments` | `study_framework(maintenance_mode)`]
    """

    role_name = "Experimenter"
    settlement_tool_names = frozenset(
        {
            track_experiment.__name__,
            submit_experiment_report.__name__,
            return_queued_experiment.__name__,
        }
    )
    dispatch_tools = ExpectedToolCalls(
        step="run_experiment",
        tools=settlement_tool_names,
        require_all=False,
    )
    triage_tools = ExpectedToolCalls(
        step="triage_queue",
        tools=frozenset(
            {
                assess_queued_experiment.__name__,
                return_queued_experiment.__name__,
            }
        ),
        require_all=False,
    )
    check_tools = ExpectedToolCalls(
        step="check_experiments",
        tools=settlement_tool_names,
        require_all=False,
    )
    settle_tools = ExpectedToolCalls(
        step="settle_experiments",
        tools=settlement_tool_names,
        require_all=False,
    )
    cleanup_tools = ExpectedToolCalls(
        step="confirm_cleanup",
        tools=frozenset({confirm_experiment_cleanup.__name__}),
        require_all=False,
    )

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: "TaskDefaultWorkflow",
    ) -> None:
        """Bind menu-claim, queue-return, lease, tracking, cleanup, query, and report MCP tools to `self`."""
        self.workflow = workflow
        self.turn_settled_ids: set[str] = set()
        self.turn_claimed_ids: set[str] = set()
        self.turn_assessed_ids: set[str] = set()
        self.triage_only_turn: bool = False
        self.tracking_experiment_turn: bool = False
        self.turn_initial_target_ids: tuple[str, ...] = ()
        self.current_usage_node_ids: tuple[str, ...] = ()
        tools = [
            register_agent_tool(tool, experimenter=self)
            for tool in (
                assess_queued_experiment,
                claim_experiment,
                return_queued_experiment,
                set_experiment_resources,
                set_experiment_capacity,
                track_experiment,
                list_experiments,
                confirm_experiment_cleanup,
                submit_experiment_report,
            )
        ]
        super().__init__(agent_name, workgroup, agent_config, workflow=workflow, tools=tools)
        self.system_prompt = merge_prompts(
            [
                workflow.render_role_prompt("common/system.j2"),
                workflow.render_role_prompt("experimenter/system.j2"),
            ]
        )

    # ------------------------------------------------------------------
    # Bring-up / infrastructure maintenance, menu launch, and check turns
    # ------------------------------------------------------------------

    async def study_framework(self, task_file: Path, *, maintenance_mode: str = "") -> None:
        """Bring up or upgrade solver toolchains, shared open-source assets, probes, and `experiment_runbook.md`.

        Modes:
            `""`                  --> Wave-0 bring-up (+ `--reference` refresh & Phase-0b `target_profile.md` sync)
            `"profile_alignment"` --> Converge solver toolchains & reference repos with finalized `target_profile.md`
            `"idle_hardening"`    --> 1x/frontier-epoch per-bucket loss/latency breakdown & fast-screen probes
            `"inbox_request"`     --> Fulfill targeted teammate or Watchdog infrastructure request across hosts
        """
        self.turn_settled_ids.clear()
        self.turn_claimed_ids.clear()
        self.turn_assessed_ids.clear()
        self.turn_initial_target_ids = ()
        self.current_usage_node_ids = ()
        from ...subflows.experiment_leases import free_units, resource_assignments

        team = self.workflow.experiments
        refresh_existing = not maintenance_mode and self.workflow.has_experiment_runbook()
        had_pending_profile = not maintenance_mode and self.workflow.needs_target_profile_study()
        if had_pending_profile:
            team.needs_profile_alignment = True
        base_item: ExplorationItem | None = None
        with suppress(FileNotFoundError, KeyError):
            base_item = self.workflow.exploration_pool.get(BASELINE_ID)
        pool_items = self.workflow.exploration_pool.list() if maintenance_mode else ()
        active_items = [
            {"id": item.exploration_id, "name": item.name, "description": item.description}
            for item in pool_items
            if item.exploration_id not in (None, BASELINE_ID) and item.status == "exploring"
        ]
        prompt = self.prepend_compaction_reanchor(
            self.render_turn_prompt(
                "experimenter/study_framework.j2",
                {
                    "task_file": task_file,
                    "runbook_path": self.workflow.runbook_path,
                    "shared_cache": self.workflow.shared_cache,
                    "maintenance_mode": maintenance_mode,
                    "refresh_existing": refresh_existing,
                    "baseline_registered": base_item is not None,
                    "baseline_workspace_path": base_item.code_workspace_path if base_item else None,
                    "baseline_experiment_spec": base_item.experiment_spec if base_item else None,
                    "baseline_experiment_commands": (
                        list(base_item.experiment_commands) if base_item else []
                    ),
                    "active_items": active_items,
                    "selecting_focuses": list(self.workflow.live_selecting_focuses()),
                    "resource_units": dict(team.resource_units),
                    "free_units": list(free_units(team)),
                    "allocations": resource_assignments(team),
                },
            )
        )
        await self.run_unstructured_turn(prompt, step="study_framework")
        if maintenance_mode == "profile_alignment" and not self.is_workflow_stopping():
            team.needs_profile_alignment = False
        stale_ref = refresh_existing and bool(
            self.workflow.has_experiment_runbook()
            and REFERENCE_RUNBOOK_NOTE_RE.search(
                self.workflow.runbook_path.read_text(encoding="utf-8", errors="replace")
            )
        )
        if (
            not self.is_workflow_stopping()
            and not maintenance_mode
            and (not self.workflow.has_experiment_runbook() or stale_ref)
        ):
            await self.run_unstructured_turn(
                f"Write the updated current-session experiment runbook directly to `{self.workflow.runbook_path}` "
                "(removing any inherited reference banner and stale prior-session paths) now.",
                step="study_framework",
            )
        # Stage: When `target_profile.md` was studied in parallel during Wave 0 (including `--reference`
        # refreshes where `target_profile.done` remains set), wait on `state_changed` and converge once.
        exploration = getattr(self.workflow, "exploration", None)
        while (
            had_pending_profile
            and exploration is not None
            and not self.is_workflow_stopping()
            and self.workflow.needs_target_profile_study()
            and any(slot.studying_target_profile for slot in exploration.slots.values())
        ):
            state_changed = exploration.state_changed
            if any(slot.studying_target_profile for slot in exploration.slots.values()):
                await self.workflow.wait_for_first_signal(
                    state_changed.wait(), self.workflow.stop_requested.wait()
                )
        if (
            had_pending_profile
            and not self.is_workflow_stopping()
            and self.workflow.has_target_profile()
            and not self.workflow.needs_target_profile_study()
        ):
            await self.study_framework(task_file, maintenance_mode="profile_alignment")
            return
        if not self.is_workflow_stopping():
            self.workflow.request_report_refresh()

    async def run_experiments(
        self,
        assignments: Sequence[tuple[str, str]] = (),
        *,
        menu_item_ids: Sequence[str] = (),
        wave_index: int = 1,
        wave_size: int = 1,
        wave_peers: Sequence[str] = (),
    ) -> str | None:
        """Execute mandatory `#0`/resumed assignments or self-select candidates from `menu_item_ids`.

        Submission flow (`measure_exploration_items` / `select_and_measure_menu`):
            `run_experiment.j2` --> `claim_experiment` + (`submit_experiment_report` | `track_experiment`)
                                +-- `return_queued_experiment` | `assess_queued_experiment`
                                +-- [unsettled claim] retry settles claimed items ONLY (never reruns)
        """
        if not assignments and not menu_item_ids:
            return None
        from forersi.workflow_runtimes.workspace_provisioning import (
            frontier_leader_exploration_ids,
        )

        from ...subflows.experiment_leases import (
            describe_member_runs,
            describe_member_warm_state,
            describe_peer_runs,
            describe_warm_units,
            free_units,
            queued_experiment_summaries,
            resource_assignments,
            retired_non_leader_ancestors,
            unit_warm_level,
        )

        team = self.workflow.experiments
        self.turn_settled_ids = set()
        self.turn_claimed_ids = set()
        self.turn_assessed_ids = set()
        # Stage: Wait for any in-flight reactive background-task wakeup on this member before
        # snapshotting free leases, active runs, pending menu, and comparison catalog.
        await self.agent_runtime.wait_for_operator_turn()
        report_tool = submit_experiment_report.__name__
        track_tool = track_experiment.__name__
        claim_tool = claim_experiment.__name__
        return_tool = return_queued_experiment.__name__
        assess_tool = assess_queued_experiment.__name__
        exploration_pool = self.workflow.exploration_pool
        assigned_id_set = {eid for eid, _ in assignments}

        def build_item_paths(item_id: str, item: ExplorationItem) -> dict[str, object]:
            return {
                "exploration_item": item,
                "exploration_record_path": exploration_pool.exploration_record_path(
                    item_id, name=item.name
                ),
                "artifacts_directory": (
                    exploration_pool.item_directory(item_id, item.name) / "artifacts"
                ).resolve(),
                "report_path": exploration_pool.item_file(
                    item_id, EXPERIMENT_REPORT_FILENAME, name=item.name
                ),
                "report_markdown_path": exploration_pool.item_file(
                    item_id, EXPERIMENT_REPORT_MARKDOWN_FILENAME, name=item.name
                ),
                "node_spend": self.workflow.node_spend_telemetry(item_id),
            }

        batch_entries: list[dict[str, object]] = []
        for exploration_item_id, resource_grant in assignments:
            exploration_item = exploration_pool.get(exploration_item_id)
            entry = team.entries.get(exploration_item_id)
            ancestors = sorted(
                exploration_pool.ancestor_ids(exploration_item_id),
                key=lambda key: (0, int(key)) if key.isdecimal() else (1, key),
            )
            resume_pin = entry.resume_pin if entry is not None else None
            batch_entries.append(
                {
                    **build_item_paths(exploration_item_id, exploration_item),
                    "ancestor_ids": ancestors,
                    "resource_grant": resource_grant,
                    "leased_units": list(entry.leased_units) if entry is not None else [],
                    "resumed_interrupted": resume_pin is not None,
                    "interrupted_note": (
                        resume_pin.note if resume_pin is not None and resume_pin.note else None
                    ),
                }
            )

        now = monotonic()
        free_now = free_units(team)
        free_set = set(free_now)
        all_items_by_id = (
            {
                it.exploration_id: it
                for it in exploration_pool.list()
                if it.exploration_id is not None
            }
            if menu_item_ids
            else {}
        )
        leader_ids = frontier_leader_exploration_ids(exploration_pool) if menu_item_ids else set()
        calibration_ledger = build_experimenter_calibration_ledger(self.workflow)
        ranked_menu: list[tuple[tuple[int, int, float, int], dict[str, object]]] = []
        for arrival_idx, candidate_id in enumerate(menu_item_ids):
            if candidate_id in assigned_id_set:
                continue
            entry = team.entries.get(candidate_id)
            if entry is None or not entry.is_team_waiting:
                continue
            cand_item = all_items_by_id.get(candidate_id) or exploration_pool.get(candidate_id)
            retired_ancs = retired_non_leader_ancestors(
                exploration_pool,
                candidate_id,
                items_by_id=all_items_by_id,
                leader_ids=leader_ids,
            )
            warm_units = sorted(
                (
                    -lvl,
                    unit,
                    st.last_item_id
                    if (st := team.unit_warm_states.get(unit)) is not None
                    else None,
                )
                for unit in free_now
                if (lvl := unit_warm_level(team, cand_item, unit, free_set, now)) >= 1
            )
            is_requested = entry.hint.priority == "high"
            assess_bucket, neg_assessed_gain = experimenter_assessment_sort_key(entry.hint)
            sort_key = (0 if is_requested else 1, assess_bucket, neg_assessed_gain, arrival_idx)
            ranked_menu.append(
                (
                    sort_key,
                    {
                        **build_item_paths(candidate_id, cand_item),
                        "retired_ancestors": retired_ancs,
                        "evaluation_mode": entry.hint.evaluation_mode,
                        "requested_direction": is_requested,
                        "deferred": entry.hint.deferred,
                        "coalescing_capacity": bool(entry.deferred_by),
                        "assessed_gain_pct": entry.hint.assessed_gain_pct,
                        "assessed_rationale": entry.hint.assessed_rationale,
                        "assessed_by": entry.hint.assessed_by,
                        "warm_free_units": [
                            {"unit": u, "warm_level": -neg_lvl, "last_exploration_id": last_id}
                            for neg_lvl, u, last_id in warm_units
                        ],
                    },
                )
            )
        ranked_menu.sort(key=lambda pair: pair[0])
        menu_entries: list[dict[str, object]] = [item_dict for _, item_dict in ranked_menu]

        menu_mode = not bool(batch_entries)
        triage_only = menu_mode and self.triage_only_turn
        if menu_mode and (
            not menu_entries or (not triage_only and not team.has_actionable_menu_capacity(self))
        ):
            return None
        triage_target_ids = tuple(
            str(item.exploration_id)
            for m in menu_entries
            if isinstance(item := m["exploration_item"], ExplorationItem)
            and item.exploration_id is not None
            and m.get("assessed_gain_pct") is None
            and not m.get("deferred")
        )
        if triage_only and not triage_target_ids:
            return None

        primary = batch_entries[0] if batch_entries else menu_entries[0]
        menu_id_set = {
            str(item.exploration_id)
            for m in menu_entries
            if isinstance(item := m["exploration_item"], ExplorationItem)
        }
        current_prompt = self.prepend_compaction_reanchor(
            self.render_turn_prompt(
                "experimenter/run_experiment.j2",
                {
                    "task_file": self.workflow.task.current_revision_file,
                    "runbook_path": self.workflow.runbook_path,
                    "shared_cache": self.workflow.shared_cache,
                    "menu_mode": menu_mode,
                    "triage_only": triage_only,
                    "menu_entries": menu_entries,
                    "calibration_ledger": calibration_ledger,
                    "wave_index": wave_index,
                    "wave_size": wave_size,
                    "wave_peers": list(wave_peers),
                    "artifacts_directory": primary["artifacts_directory"],
                    "exploration_item": primary["exploration_item"],
                    "ancestor_ids": primary.get("ancestor_ids", []),
                    "exploration_record_path": primary["exploration_record_path"],
                    "report_path": primary["report_path"],
                    "report_markdown_path": primary["report_markdown_path"],
                    "resource_grant": primary.get("resource_grant", ""),
                    "leased_units": primary.get("leased_units", []),
                    "node_spend": primary.get("node_spend"),
                    "resumed_interrupted": primary.get("resumed_interrupted", False),
                    "interrupted_note": primary.get("interrupted_note"),
                    "batch_assignments": batch_entries if len(batch_entries) > 1 else [],
                    "inventory": team.resource_units,
                    "free_units": list(free_now),
                    "allocations": resource_assignments(team),
                    "warm_context": describe_member_warm_state(team, self),
                    "warm_resources": describe_warm_units(team),
                    "active_experiments": [
                        run
                        for run in describe_member_runs(team, self)
                        if str(run["exploration_id"]) not in assigned_id_set
                    ],
                    "peer_active_experiments": describe_peer_runs(team, self),
                    "queued_experiments": [
                        q
                        for q in queued_experiment_summaries(team, self)
                        if str(q["exploration_id"]) not in (assigned_id_set | menu_id_set)
                    ],
                    "comparison_catalog": exploration_pool.comparison_catalog(),
                    "tool": report_tool,
                    "track_tool": track_tool,
                    "claim_tool": claim_tool,
                    "return_tool": return_tool,
                    "assess_tool": assess_tool,
                },
            ),
            primary.get("exploration_record_path"),
        )

        def unsettled_ids() -> list[str]:
            owned_targets = [
                *dict.fromkeys((*(eid for eid, _ in assignments), *self.turn_claimed_ids))
            ]
            return [
                eid
                for eid in owned_targets
                if (entry := team.entries.get(eid)) is not None
                and entry.is_active_assignment
                and entry.owner is self
                and eid not in self.turn_settled_ids
            ]

        def pending_triage_ids() -> list[str]:
            return [
                cid
                for cid in triage_target_ids
                if (entry := team.entries.get(cid)) is not None
                and entry.is_team_waiting
                and entry.hint.assessed_gain_pct is None
                and not entry.hint.deferred
            ]

        def is_turn_complete() -> bool:
            if unsettled_ids():
                return False
            if not menu_mode:
                return True
            if triage_only:
                return not pending_triage_ids()
            return bool(self.turn_settled_ids) or not team.has_actionable_menu_capacity(self)

        def build_settle_prompt(remaining_ids: list[str]) -> str:
            if not remaining_ids and triage_only:
                unassessed = pending_triage_ids()
                return (
                    f"Finish pre-experiment queue triage for remaining unassessed candidate(s) {unassessed}: "
                    f"inspect each candidate's workspace diff, `record.md` probe evidence, and bottleneck ceiling "
                    f"(never trusting an Explorer's unverified self-claim blindly), then retire duplicates/low-ceiling ideas via "
                    f"`{return_tool}(exploration_id=..., reason=..., retire=True)`, fast-bounce fixable pre-measurement "
                    f"defects via `{return_tool}(exploration_id=..., reason=..., retire=False)`, or record your "
                    f"independent expected frontier gain via `{assess_tool}(exploration_id=..., expected_gain_pct=..., rationale=...)`."
                )
            if not remaining_ids and menu_mode:
                return (
                    f"Act on the pending experiment menu now: call `{claim_tool}(exploration_id=..., resource_ids=[...], reason=...)` "
                    f"on your chosen high-value candidate(s) and settle each claimed item via `{track_tool}` or `{report_tool}`, "
                    f"return duplicate or already-falsified queued items via `{return_tool}(exploration_id=..., reason=..., retire=...)` "
                    f"(recording pre-run expectations on unlaunched survivors via `{assess_tool}` when helpful), "
                    f"or defer on occupied/multi-unit capacity via `{track_tool}(exploration_id=..., state='waiting_for_capacity', required_units=..., note=...)`."
                )
            return (
                f"Settle remaining claimed/assigned item(s) {remaining_ids} without starting duplicate commands: "
                f"for each unsettled item, if its job is running in the background, register it with "
                f"`{track_tool}(exploration_id=..., state='running', experiment_commands=[...], estimated_seconds=..., note=..., pid=...)`; "
                f"if not started and active team runs occupy the needed capacity, defer it with "
                f"`{track_tool}(exploration_id=..., state='waiting_for_capacity', required_units=..., note=...)`; "
                f"if not started and pre-launch inspection found a duplicate or fixable defect, call `{return_tool}(exploration_id=..., reason=..., retire=...)`; "
                f"otherwise write its `experiment_report.md` and `experiment_report.json` from existing artifacts only and call "
                f"`{report_tool}(exploration_id=...)`. Set resources_released only if reuse is confirmed safe."
            )

        with self.track_turn_targets((eid for eid, _ in assignments), preserve_claims=True):
            settled = await self.submit_until_settled(
                current_prompt,
                unsettled_ids,
                build_settle_prompt,
                select_expected=lambda first, rem: (
                    self.triage_tools
                    if (triage_only and not rem)
                    else (
                        self.dispatch_tools
                        if (first or (menu_mode and not rem))
                        else self.settle_tools
                    )
                ),
                is_complete=is_turn_complete,
                extra_progress=lambda prev_s, prev_a: (
                    len(self.turn_settled_ids) > prev_s
                    or (triage_only and len(self.turn_assessed_ids) > prev_a)
                ),
            )
        return None if settled else "Report or tracking submission attempts exhausted."

    async def check_experiments(self, due_ids: tuple[str, ...]) -> str | None:
        """Inspect due or exited background experiments (`check_member_experiments`) and settle or refresh each:
        wait for reactive wakeup --> skip settled runs --> `check_experiments.j2` --> report | track | bounce.
        """
        from ...subflows.experiment_leases import (
            describe_member_runs,
            describe_peer_runs,
            free_units,
            member_leased_units,
            queued_experiment_summaries,
            resource_assignments,
        )

        team = self.workflow.experiments
        self.turn_settled_ids = set()
        self.turn_claimed_ids = set()
        # Stage: Let any concurrent reactive wakeup finish first so runs reported or rescheduled
        # out of band are skipped without firing a duplicate `check_experiments` prompt.
        await self.agent_runtime.wait_for_operator_turn()
        now = monotonic()
        for item_id in due_ids:
            entry = team.entries.get(item_id)
            run = entry.running if entry is not None and entry.phase == "running" else None
            backed_off = (
                entry is not None and entry.retry_not_before > 0.0 and now < entry.retry_not_before
            )
            if run is None or backed_off or (not run.pid_exited and now < run.next_check_at):
                self.turn_settled_ids.add(item_id)
        all_runs = describe_member_runs(team, self)
        due_set = {item_id for item_id in due_ids if item_id not in self.turn_settled_ids}
        due_runs = [entry for entry in all_runs if str(entry["exploration_id"]) in due_set]
        if not due_runs:
            return None
        other_active_runs = [
            entry for entry in all_runs if str(entry["exploration_id"]) not in due_set
        ]
        report_tool = submit_experiment_report.__name__
        track_tool = track_experiment.__name__
        return_tool = return_queued_experiment.__name__
        current_prompt = self.workflow.render_role_prompt(
            "experimenter/check_experiments.j2",
            {
                "task_file": self.workflow.task.current_revision_file,
                "due_runs": due_runs,
                "other_active_runs": other_active_runs,
                "peer_active_experiments": describe_peer_runs(team, self),
                "your_resources": list(member_leased_units(team, self)),
                "free_units": list(free_units(team)),
                "allocations": resource_assignments(team),
                "queued_experiments": queued_experiment_summaries(team, self),
                # Omit full pool catalog on routine status polls (keep empty tuple for StrictUndefined).
                "comparison_catalog": (),
                "tool": report_tool,
                "track_tool": track_tool,
                "return_tool": return_tool,
            },
        )
        current_prompt = self.prepend_compaction_reanchor(current_prompt)

        def unsettled_due_ids() -> list[str]:
            return [
                item_id
                for item_id in due_ids
                if (entry := team.entries.get(item_id)) is not None
                and entry.phase == "running"
                and item_id not in self.turn_settled_ids
            ]

        with self.track_turn_targets(due_ids, preserve_claims=True):
            settled = await self.submit_until_settled(
                current_prompt,
                unsettled_due_ids,
                lambda remaining: (
                    f"Account for due experiment(s) {remaining} without starting duplicate jobs: "
                    f"for each item, if it crashed during pre-measurement build/import/startup preflight after processes exited cleanly, "
                    f"fast-bounce it to its Explorer via `{return_tool}(exploration_id=..., reason=..., retire=False, resources_released=True)`; "
                    f"otherwise either write its `experiment_report.md` and `experiment_report.json` after verifying cleanup and call "
                    f"`{report_tool}(exploration_id=...)`, or refresh its live progress and next reminder with "
                    f"`{track_tool}(exploration_id=..., state='running', note=..., pid=..., check_after_seconds=...)`."
                ),
                select_expected=lambda first, _rem: (
                    self.check_tools if first else self.settle_tools
                ),
            )
        return None if settled else "Experiment status-check attempts exhausted."

    async def reclaim_cleanup_holds(self, cleanup_ids: tuple[str, ...]) -> None:
        """Verify host resource cleanup and call `confirm_experiment_cleanup` for `cleanup_pending` holds."""
        team = self.workflow.experiments
        await self.agent_runtime.wait_for_operator_turn()

        def remaining_holds() -> list[str]:
            return [
                item_id
                for item_id in cleanup_ids
                if (entry := team.entries.get(item_id)) is not None
                and entry.mode == "team"
                and entry.phase == "cleanup_pending"
            ]

        pending = remaining_holds()
        if not pending:
            return
        cleanup_tool = confirm_experiment_cleanup.__name__
        lines = [
            (
                "Re-anchor on whole-session iteration velocity and clean resource hygiene: "
                "interrupted experiment(s) are holding shared resource leases in `cleanup_pending` state. "
                "Do NOT touch active peer runs; for each item below, verify its prior processes/locks "
                "are stopped and cleaned up cleanly, then call "
                f"`{cleanup_tool}(exploration_id=..., evidence=...)` immediately so free capacity returns to the team:"
            ),
            f"Runbook: `{self.workflow.runbook_path}`",
        ]
        for item_id in pending:
            entry = team.entries[item_id]
            item = self.workflow.exploration_pool.get(item_id)
            record_path = self.workflow.exploration_pool.exploration_record_path(
                item_id, name=item.name
            )
            lines.append(
                f"- Item {item_id} ({item.name}): held_units={list(entry.leased_units)}, "
                f"commands={list(item.experiment_commands)}, record=`{record_path}`"
            )
        with self.track_turn_targets(pending):
            await self.submit_until_settled(
                "\n".join(lines),
                remaining_holds,
                lambda still_pending: (
                    f"Call `{cleanup_tool}(exploration_id=..., evidence=...)` for each verified clean item "
                    f"among {still_pending} after confirming its processes and resources are released."
                ),
                select_expected=lambda _first, _rem: self.cleanup_tools,
            )

    # ------------------------------------------------------------------
    # Turn tracking, inbox wakeup, prompt rendering, and fallback helpers
    # ------------------------------------------------------------------

    def is_workflow_stopping(self) -> bool:
        """Return True when the parent task stopped or a resumable pause was requested."""
        return self.workflow.task.should_stop or self.workflow.stop_requested.is_set()

    def active_usage_node_ids(self) -> tuple[str, ...]:
        """Attribute Experimenter turns to the exploration item(s) being claimed, dispatched, or checked."""
        return self.current_usage_node_ids

    def active_work_node_ids(self) -> tuple[str, ...]:
        """Return currently unsettled exploration ID(s) actively being worked on in this turn."""
        if not self.tracking_experiment_turn:
            return ()
        candidates = dict.fromkeys((*self.turn_initial_target_ids, *self.turn_claimed_ids))
        return tuple(eid for eid in candidates if eid and eid not in self.turn_settled_ids)

    def record_turn_node_id(self, exploration_id: str) -> None:
        """Append `exploration_id` onto `current_usage_node_ids` when claimed or settled mid-turn."""
        if exploration_id and exploration_id not in self.current_usage_node_ids:
            self.current_usage_node_ids = (*self.current_usage_node_ids, exploration_id)

    def has_actionable_inbox_request(self) -> bool:
        """Return True when unread `self.inbox` holds a non-peer Watchdog or targeted request."""
        return any(is_actionable_experimenter_notice(entry) for entry in self.inbox)

    def on_inbox_message(self, *, sender: BaseAgent | None) -> None:
        """Wake `ExperimentSubflow` on targeted requests or newly settled frontier milestones."""
        latest = str(self.inbox[-1].get("message", "")) if self.inbox else ""
        if self.has_actionable_inbox_request() or latest.startswith(
            ("[Baseline #", "[Mature node #")
        ):
            self.workflow.experiments.dispatch_requested.set()

    def render_turn_prompt(self, template_name: str, context: Mapping[str, object]) -> str:
        """Render `common/user.j2` followed by `template_name` for this Experimenter member."""
        user_header = self.workflow.render_role_prompt(
            "common/user.j2",
            {
                "viewer_workgroup": self.workgroup.workgroup_name,
                "viewer_member": self.get_full_name(),
            },
        )
        return merge_prompts(
            [user_header, self.workflow.render_role_prompt(template_name, context)]
        )

    def prepend_compaction_reanchor(self, prompt: str, extra_path: object = None) -> str:
        """Prepend a primary-file re-read notice onto `prompt` when context compaction occurred."""
        if not self.consume_compaction_notice():
            return prompt
        candidates = (self.workflow.runbook_path, self.workflow.frontier_brief_path, extra_path)
        paths = [f"`{path}`" for path in candidates if isinstance(path, Path) and path.is_file()]
        if not paths:
            return prompt
        lead = "Context compaction detected in your active conversation. Re-read primary state directly before acting: "
        return merge_prompts([f"{lead}{', '.join(paths)}.", prompt])

    @contextmanager
    def track_turn_targets(
        self, target_ids: Iterable[str], *, preserve_claims: bool = False
    ) -> Generator[None]:
        """Bind `turn_initial_target_ids` and `tracking_experiment_turn` for the duration of a turn."""
        if not preserve_claims:
            self.turn_settled_ids = set()
            self.turn_claimed_ids = set()
        initial_targets = tuple(dict.fromkeys(target_ids))
        self.turn_initial_target_ids = initial_targets
        self.current_usage_node_ids = initial_targets
        self.tracking_experiment_turn = True
        try:
            yield
        finally:
            self.tracking_experiment_turn = False
            self.turn_initial_target_ids = ()
            self.current_usage_node_ids = ()

    async def submit_until_settled(
        self,
        initial_prompt: str,
        remaining_ids: Callable[[], list[str]],
        build_retry_prompt: Callable[[list[str]], str],
        *,
        select_expected: Callable[[bool, list[str]], ExpectedToolCalls],
        is_complete: Callable[[], bool] | None = None,
        extra_progress: Callable[[int, int], bool] | None = None,
    ) -> bool:
        """Drive bounded retry submissions until `is_complete()` holds or attempts exhaust."""
        done = is_complete or (lambda: not remaining_ids())
        limit = max(1, self.workflow_config.max_attempts)
        attempts_used, first_turn, current_prompt = 0, True, initial_prompt
        while attempts_used < limit:
            if done():
                return True
            remaining = remaining_ids()
            prev_settled, prev_assessed = len(self.turn_settled_ids), len(self.turn_assessed_ids)
            expected = select_expected(first_turn, remaining)
            first_turn = False
            retry_prompt = build_retry_prompt(remaining)
            submitted = await self.request_submission(
                current_prompt,
                expected,
                max_attempts=limit - attempts_used,
                retry_prompt=retry_prompt,
                is_step_complete=done,
            )
            if done():
                return True
            after = remaining_ids()
            made_progress = (bool(remaining) and len(after) < len(remaining)) or (
                extra_progress is not None and extra_progress(prev_settled, prev_assessed)
            )
            if made_progress:
                attempts_used = 0
            else:
                attempts_used += self.step_tool_calls.attempt_number if self.step_tool_calls else 1
                if not submitted:
                    break
            current_prompt = build_retry_prompt(after)
        return done()

    def unsettled_report(self, reason: str) -> ExperimentReport:
        """Return an `ExperimentReport` with `resources_released=False` for an unsettled measurement."""
        return ExperimentReport(
            f"No experiment report was received.\n\n{reason}\nResource cleanup is unconfirmed.",
            "No report",
            resources_released=False,
        )


def experimenter_assessment_sort_key(hint: "ExperimentQueueHint") -> tuple[int, float]:
    """Order candidates strictly by Experimenter `assessed_gain_pct` (never Explorer self-claims).

    Returns `(rank_bucket, neg_assessed_gain_pct)`:
        - bucket `0`: Experimenter-verified positive expected gain (`assessed_gain_pct > 0`, descending)
        - bucket `1`: unassessed new arrivals (`assessed_gain_pct is None`, arrival FIFO preserved)
        - bucket `2`: Experimenter-assessed dominated items (`assessed_gain_pct <= 0`, descending)
        - bucket `3`: explicitly deferred low-priority items (`deferred=True`)
    """
    if hint.deferred:
        return 3, -(hint.assessed_gain_pct or 0.0)
    gain = hint.assessed_gain_pct
    if gain is None:
        return 1, 0.0
    if gain > 0.0:
        return 0, -gain
    return 2, -gain


def build_experimenter_calibration_ledger(
    workflow: "TaskDefaultWorkflow",
    *,
    limit: int = 8,
) -> list[dict[str, object]]:
    """Return recent `(predicted_pct vs actual_vs_frontier_pct)` calibration rows to curb estimate inflation."""
    team = workflow.experiments
    history = getattr(team, "calibration_history", ())
    if not history:
        return []
    return [dict(entry) for entry in history[-limit:]]
