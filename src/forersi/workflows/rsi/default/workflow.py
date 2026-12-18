# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Built-in `rsi-default` workflow for creating, supervising, and improving ForeRSI workflows.

`RsiDefaultWorkflow` (`--workflow rsi-default`) runs on `LeadCheckerPoolWorkflow` (`Task`,
`ExplorationPool`, `WatchdogReports`, `KnowledgeBase`, `SharedDocs`) with a cohesive 3-role team
(`Coordinator`, `Supervisor`, `Checker`):
- `Supervisor` maintains one persistent warm architect conversation to diagnose primary inner
  agent conversation transcripts and raw artifacts, excavate deeper sibling issues whenever any
  problem is discovered, design blank-slate workflow upgrades, edit candidate workflow directories
  directly under `workspaces/<id>-<name>/`, and operate detached inner sessions directly via Bash
  (`forersi` CLI and `runtime/.workflow-switch`) while sleeping at zero LLM cost on
  `SessionMonitor`.
- `Checker` (preferentially a distinct flagship model family, waking lazily in a fresh reset
  conversation) independently audits complete candidate files, untouched callers/consumers,
  symmetric paths, and raw inner `ExplorationPool` + `artifacts/` evidence before any `mature`
  promotion (`promote_candidate`) or session completion (`finish`) lands.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from contextlib import suppress
from pathlib import Path
from time import monotonic
from typing import ClassVar, cast

import psutil

from forersi.agent_runtimes.usage import (
    SessionUsageSummary,
    TokenUsage,
    collect_session_usage,
    read_saved_session_usage,
)
from forersi.config import WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.sessions.manager import stop_session
from forersi.utils.paths import prune_covered_directories, write_private_text
from forersi.utils.process import process_create_time
from forersi.workflow_runtimes.base_agent import BaseAgent
from forersi.workflow_runtimes.exploration_pool import ExplorationItem
from forersi.workflow_runtimes.lead_checker_workflow import LeadCheckerPoolWorkflow
from forersi.workflow_runtimes.quota_recovery import (
    is_quota_auto_resume_enabled,
    quota_auto_resume_due_signature,
    spawn_detached_session_resume,
)
from forersi.workflow_runtimes.run_state import WorkflowState
from forersi.workflow_runtimes.session_monitor import (
    RSI_OWNER_MARKER_FILENAME,
    SessionMonitor,
    collect_target_accessible_directories,
    resolve_monitored_session_target,
)
from forersi.workflow_runtimes.subworkflows import discover_session_subworkflows
from forersi.workflow_runtimes.task_pool_workflow import decision_ledger_file_path

from . import KNOWLEDGE_BASE_DIR, PROMPTS_DIR
from .agents import CheckerAgent, CoordinatorAgent, SupervisorAgent
from .checkpoint import (
    CHECKERS_WORKGROUP_NAME,
    CHECKPOINT_FILENAME,
    SUPERVISORS_WORKGROUP_NAME,
    RsiCheckpoint,
    load_rsi_checkpoint,
    rsi_checkpoint_path,
    save_rsi_checkpoint,
)
from .subflows import run_supervision_subflow

__all__ = [
    "CHECKERS_WORKGROUP_NAME",
    "CHECKPOINT_FILENAME",
    "SUPERVISORS_WORKGROUP_NAME",
    "RsiCheckpoint",
    "RsiDefaultWorkflow",
    "load_rsi_checkpoint",
    "rsi_checkpoint_path",
    "save_rsi_checkpoint",
]


class RsiDefaultWorkflow(LeadCheckerPoolWorkflow[RsiCheckpoint]):
    """Orchestrate unified workflow authoring/supervision (`Supervisor`) and independent verification (`Checker`).

    End-to-end 3-role RSI workflow flow:
        Coordinator (`global`)     --> `submit_task` (`Supervisor` + `Checker`)
            --> [Unified Supervision & Workflow Authoring Loop (`Supervisor`)]
                  turn 1 (bootstrap):
                    - existing workflow: `create_workflow_candidate(source_workflow=...)` (`#0` `mature`)
                      + attach/start inner session via Bash (`forersi run --detach ...`)
                    - no initial workflow (cold start): `create_workflow_candidate(parent_exploration_ids=[])`
                      + author `workspaces/0-<name>/` directly on disk
                  reactive loop (0 idle tokens via `SessionMonitor`):
                    - Step 1 `PrimaryEvidenceCheck` + Step 2 `ResearchDynamicsDiagnosis`
                    - any issue spotted --> `DeepIssueExcavation` (sweep untouched sibling roles & earlier nodes)
                    - workflow change required --> `WorkflowDesignPlan` -> `WorkflowChangeExecution`
                    - `retire_candidate` (archives & reclaims falsified drafts directly)
                    - `promote_candidate` / `finish` ----------------------------------+
                                                                                       v
            <-- [Three-Pass Blind Audit (`Checker`, fresh context, cross-family)] <----+
                  - Pass 1 `WorkflowCodeAndCraftAudit` (full `.py`/`.j2` reads, Bash load/lint, task-agnostic craft)
                  - Pass 2 `InnerEvidenceAndDynamicsAudit` (raw inner transcripts/`artifacts/`, 100% workload parity, velocity)
                  - Pass 3 `WorkflowCheckDecision` (`submit_workflow_check`, zero-defect cross-pass gate):
                      +-- `approved=True`  --> settle `mature` / confirm stop (`COMPLETED`)
                      +-- `approved=False` --> wake `Supervisor` immediately (`0s`) with rework findings
    """

    workflow_name = "rsi-default"
    prompts_dirs: ClassVar[tuple[Path, ...]] = (PROMPTS_DIR,)
    knowledge_base_dirs: ClassVar[tuple[Path, ...]] = (KNOWLEDGE_BASE_DIR,)
    agent_roles: ClassVar[Mapping[str, type[BaseAgent]]] = {
        CoordinatorAgent.role_name: CoordinatorAgent,
        SupervisorAgent.role_name: SupervisorAgent,
        CheckerAgent.role_name: CheckerAgent,
    }
    checkpoint_cls = RsiCheckpoint
    coordinator_role_cls = CoordinatorAgent
    lead_role_cls = SupervisorAgent
    checker_role_cls = CheckerAgent
    lead_workgroup_name = SUPERVISORS_WORKGROUP_NAME
    checker_workgroup_name = CHECKERS_WORKGROUP_NAME
    lead_checkpoint_field = "supervisor_name"
    session_concluded_reason = "RSI workflow session concluded."

    def __init__(
        self,
        config: WorkflowConfig,
        session_directory: Path,
        *,
        cache_directory: Path | None = None,
    ) -> None:
        """Initialize shared session stores and reactive `SessionMonitor`."""
        super().__init__(config, session_directory, cache_directory=cache_directory)
        self.inner_monitor = SessionMonitor(self.session_directory.parent.resolve())
        self.lead_subflow_concluded = False
        self.last_combined_budget_refresh_at = 0.0
        self.auto_resumed_inner_quota_signatures: set[tuple[str, tuple[int, int]]] = set()

    async def run_lead_subflow(self, workspace_id: str) -> None:
        """Drive the reactive `Supervisor` + blind `Checker` workflow evolution loop."""
        self.lead_subflow_concluded = False
        self.lead_subflow_concluded = await run_supervision_subflow(self, workspace_id)

    def workflow_accessible_directories(self) -> tuple[Path, ...]:
        """Include managed and active inner sessions so outer roles can inspect external inner roots."""
        base_dirs = list(super().workflow_accessible_directories())
        output_root = self.session_directory.parent.resolve()
        inner_refs = (
            self.checkpoint.active_inner_session or "",
            *self.checkpoint.managed_inner_sessions,
        )
        for raw_inner in inner_refs:
            cleaned = raw_inner.strip()
            if not cleaned:
                continue
            _, _, inner_directory = resolve_monitored_session_target(output_root, cleaned)
            if inner_directory.is_dir():
                for inner_dir in collect_target_accessible_directories(inner_directory):
                    if inner_dir not in base_dirs:
                        base_dirs.append(inner_dir)
        return prune_covered_directories(base_dirs)

    async def after_lead_subflow(self) -> None:
        """Stop still-running detached inner sessions when the outer RSI session stops or concludes.

        When the outer RSI session pauses temporarily on a rolling provider/model quota window
        (`lead_subflow_concluded=False`, `task.should_stop=False`, `stop_requested=False`), leave
        managed detached inner sessions running uninterrupted on their own quotas.
        """
        if self.lead_subflow_concluded or self.task.should_stop or self.stop_requested.is_set():
            await self.stop_managed_inner_sessions()

    @classmethod
    def extra_paused_checkpoint_reset(cls) -> dict[str, object]:
        """Clear `observing_candidate_id` when a paused RSI session is finalized offline."""
        return {"observing_candidate_id": None}

    def recover_interrupted_confirmation_status(self, item: ExplorationItem) -> str:
        """Restore `observing_candidate_id` back to `'experimenting'`, otherwise `'exploring'`."""
        return (
            "experimenting"
            if self.checkpoint.observing_candidate_id == item.exploration_id
            else "exploring"
        )

    def after_checkpoint_restored(self) -> None:
        """Re-bind managed inner sessions, restore `.rsi-owner.json`, and enforce combined usage budgets."""
        self.refresh_managed_rsi_owner_markers()
        self.sync_inner_session_candidate_bindings()
        self.refresh_combined_budget_usage()

    def refresh_managed_rsi_owner_markers(self) -> None:
        """Restore `.rsi-owner.json` for active and managed inner sessions regardless of current workflow."""
        active_ref = self.checkpoint.active_inner_session
        seen: set[str] = set()
        for session_ref in (active_ref or "", *tuple(self.checkpoint.managed_inner_sessions)):
            cleaned = session_ref.strip()
            if not cleaned or cleaned in seen:
                continue
            seen.add(cleaned)
            self.register_managed_inner_session(
                cleaned,
                make_active=(cleaned == active_ref),
            )

    def extra_retire_cleanup(self) -> None:
        """Clear `observing_candidate_id` when retiring unfinished workflow candidates."""
        self.checkpoint.observing_candidate_id = None

    def active_workflow_source(self) -> str:
        """Return the canonical workflow spec governing this RSI workflow session."""
        return str(self.config.workflow_name)

    def baseline_workspace_path(self) -> Path | None:
        """Return `#0`'s resolved workflow snapshot directory when registered, else `None`."""
        try:
            baseline_item = self.exploration_pool.get(BASELINE_ID)
        except FileNotFoundError:
            return None
        if baseline_item.code_workspace_path and Path(baseline_item.code_workspace_path).is_dir():
            return Path(baseline_item.code_workspace_path).resolve()
        return None

    # ------------------------------------------------------------------
    # Managed detached inner-session tracking and combined budget accounting
    # ------------------------------------------------------------------

    def normalize_inner_session_ref(self, session_ref: str | None) -> tuple[str, str] | None:
        """Validate `session_ref` (rejecting empty or self-pointing refs) into `(raw_ref, session_name)`."""
        cleaned = (session_ref or "").strip()
        if not cleaned:
            return None
        resolved_name = cleaned
        with suppress(ValueError):
            resolved_name, _, target_directory = resolve_monitored_session_target(
                self.session_directory.parent.resolve(), cleaned
            )
            if target_directory == self.session_directory.resolve():
                return None
        return cleaned, resolved_name

    def bind_active_inner_session(self, session_ref: str) -> None:
        """Set `active_inner_session` in memory so `SessionMonitor` tracks it."""
        if (normalized := self.normalize_inner_session_ref(session_ref)) is not None:
            self.checkpoint.active_inner_session = normalized[0]

    def register_managed_inner_session(self, session_ref: str, *, make_active: bool = True) -> None:
        """Record a detached inner session started or switched by this outer evolution session."""
        if (normalized := self.normalize_inner_session_ref(session_ref)) is None:
            return
        cleaned, _resolved_name = normalized
        if cleaned not in self.checkpoint.managed_inner_sessions:
            self.checkpoint.managed_inner_sessions.append(cleaned)
        if make_active:
            self.checkpoint.active_inner_session = cleaned
        # Mark inner runtime ownership so Layer-1 Watchdog automatically yields `.workflow-switch`
        # exclusively to Layer-2 `Supervisor`, preventing L1/L2 double-write collisions.
        with suppress(ValueError, OSError):
            _, _, target_directory = resolve_monitored_session_target(
                self.session_directory.parent.resolve(),
                cleaned,
            )
            if target_directory.is_dir():
                owner_marker = (
                    target_directory / WorkflowConfig.RUNTIME_DIR_NAME / RSI_OWNER_MARKER_FILENAME
                )
                owner_marker.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                pid_created_at: float | None = None
                with suppress(psutil.Error, OSError):
                    pid_created_at = process_create_time(psutil.Process(os.getpid()))
                write_private_text(
                    owner_marker,
                    json.dumps(
                        {
                            "supervisor_session": str(self.session_directory.resolve()),
                            "host_pid": os.getpid(),
                            "host_pid_created_at": pid_created_at,
                        },
                        ensure_ascii=False,
                    )
                    + "\n",
                )

    def write_upstream_graduation_handoff(self) -> Path:
        """Publish `<session>/shared/upstream_graduation.md` for Layer-3 `--reference` absorption."""
        handoff_path = (self.session_directory / "shared" / "upstream_graduation.md").resolve()
        handoff_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        mature_derived = [
            item
            for item in self.exploration_pool.list()
            if item.exploration_id != BASELINE_ID and item.status == "mature"
        ]
        ledger_path = decision_ledger_file_path(self.session_directory)
        lines = [
            "# Upstream Graduation Handoff",
            "",
            f"- Outer RSI session: `{self.session_directory.resolve()}`",
            f"- Decision rationale ledger: `{ledger_path}`",
            "",
            "## Verified Mature Workflow Candidates",
            "",
        ]
        if not mature_derived:
            lines.append("- None promoted yet.")
        else:
            for item in mature_derived:
                patch_path = (
                    self.exploration_pool.item_directory(item.exploration_id or "", item.name)
                    / "workspace.patch"
                )
                lines.append(
                    f"- `#{item.exploration_id}` {item.name}: dir=`{item.code_workspace_path}`"
                    + (f", patch=`{patch_path}`" if patch_path.is_file() else "")
                )
                if item.analysis_summary:
                    lines.append(f"  - Summary: {' '.join(item.analysis_summary.split())[:260]}")
        write_private_text(handoff_path, "\n".join(lines).rstrip() + "\n")
        return handoff_path

    def record_candidate_inner_session(
        self,
        candidate_id: str | None,
        session_ref: str | None,
        *,
        register_managed: bool = False,
    ) -> None:
        """Associate `session_ref` with workflow node `candidate_id` in `checkpoint.candidate_inner_sessions`."""
        clean_candidate_id = (candidate_id or "").strip()
        normalized = self.normalize_inner_session_ref(session_ref)
        if not clean_candidate_id or normalized is None:
            return
        cleaned, _ = normalized
        if register_managed:
            self.register_managed_inner_session(cleaned, make_active=False)
        existing = self.checkpoint.candidate_inner_sessions.setdefault(clean_candidate_id, [])
        if cleaned not in existing:
            existing.append(cleaned)

    def match_candidate_id_for_workflow_path(self, raw_path: str | None) -> str | None:
        """Return the exploration `#ID` whose `workspaces/<id>-<name>` contains `raw_path`, or `None`."""
        if not raw_path or not raw_path.strip():
            return None
        candidate_path = Path(raw_path.strip()).expanduser()
        if candidate_path.name == "workflow.py":
            candidate_path = candidate_path.parent
        with suppress(OSError):
            resolved = candidate_path.resolve()
            workspaces_root = self.workspaces_directory
            if resolved.parent == workspaces_root:
                prefix, separator, _ = resolved.name.partition("-")
                if separator and prefix.isdigit():
                    return prefix
            for pool_item in self.exploration_pool.list():
                if (
                    pool_item.exploration_id
                    and pool_item.code_workspace_path
                    and Path(pool_item.code_workspace_path).resolve() == resolved
                ):
                    return pool_item.exploration_id
        return None

    def sync_inner_session_candidate_bindings(self) -> None:
        """Bind active, managed, or sibling inner sessions running `<session>/workspaces/<id>-*` to `#ID`."""
        session_refs: list[str] = []
        if self.checkpoint.active_inner_session:
            session_refs.append(self.checkpoint.active_inner_session)
        for managed_ref in self.checkpoint.managed_inner_sessions:
            if managed_ref not in session_refs:
                session_refs.append(managed_ref)
        output_root = self.session_directory.parent.resolve()
        self_resolved = self.session_directory.resolve()
        with suppress(OSError):
            for child in sorted(output_root.iterdir()):
                if not child.is_dir() or child.resolve() == self_resolved:
                    continue
                if (
                    child / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
                ).is_file() and child.name not in session_refs:
                    session_refs.append(child.name)
        for session_ref in session_refs:
            snapshot = self.inner_monitor.snapshot(session_ref)
            if snapshot is None or not snapshot.exists:
                continue
            resolved_snapshot_dir = Path(snapshot.session_directory).resolve()
            canonical_ref = (
                str(resolved_snapshot_dir)
                if resolved_snapshot_dir.parent != output_root
                else snapshot.session_name
            )
            matched_candidate_id: str | None = None
            for workflow_path in (snapshot.active_workflow_dir, snapshot.workflow_spec):
                if (
                    candidate_id := self.match_candidate_id_for_workflow_path(workflow_path)
                ) is not None:
                    matched_candidate_id = candidate_id
                    self.record_candidate_inner_session(
                        candidate_id,
                        canonical_ref,
                        register_managed=True,
                    )
            if matched_candidate_id is not None and not self.checkpoint.active_inner_session:
                self.checkpoint.active_inner_session = canonical_ref

    def managed_inner_usage_totals(self) -> tuple[int, float, dict[str, TokenUsage]]:
        """Sum token, USD spend, and per-harness usage across detached inner sessions."""
        if not self.checkpoint.managed_inner_sessions:
            return 0, 0.0, {}
        subworkflow_directories = {
            binding.directory.resolve()
            for binding in discover_session_subworkflows(self.session_directory)
        }
        seen_directories: set[Path] = set()
        extra_tokens = 0
        extra_cost = 0.0
        extra_by_harness: dict[str, TokenUsage] = {}
        output_root = self.session_directory.parent.resolve()
        for session_ref in self.checkpoint.managed_inner_sessions:
            with suppress(OSError, ValueError):
                _, _, target_directory = resolve_monitored_session_target(output_root, session_ref)
                resolved = target_directory.resolve()
                if (
                    resolved == self.session_directory.resolve()
                    or resolved in subworkflow_directories
                    or resolved in seen_directories
                ):
                    continue
                seen_directories.add(resolved)
                live_usage = collect_session_usage(resolved)
                saved_usage = read_saved_session_usage(resolved)
                chosen_usage = (
                    saved_usage
                    if saved_usage is not None
                    and saved_usage.total.total_tokens > live_usage.total.total_tokens
                    else live_usage
                )
                extra_tokens += chosen_usage.total.total_tokens
                extra_cost += chosen_usage.total.cost_usd
                for harness_key, harness_usage in chosen_usage.by_harness.items():
                    extra_by_harness[harness_key] = extra_by_harness.get(
                        harness_key, TokenUsage()
                    ).add(harness_usage)
        return extra_tokens, extra_cost, extra_by_harness

    def combined_spend_telemetry(self) -> dict[str, object]:
        """Return outer, managed-inner, and combined token/cost/turn telemetry for prompts."""
        outer_usage = self.cached_usage_summary or self.collect_usage()
        inner_tokens, inner_cost, _ = self.managed_inner_usage_totals()
        return {
            "outer_active_seconds": round(self.task.elapsed_seconds, 1),
            "outer_turns": outer_usage.total.turns,
            "outer_tokens": outer_usage.total.total_tokens,
            "outer_cost_usd": round(outer_usage.total.cost_usd, 4),
            "managed_inner_tokens": inner_tokens,
            "managed_inner_cost_usd": round(inner_cost, 4),
            "combined_tokens": outer_usage.total.total_tokens + inner_tokens,
            "combined_cost_usd": round(outer_usage.total.cost_usd + inner_cost, 4),
        }

    def on_usage_updated(self, summary: SessionUsageSummary) -> None:
        """Enforce outer `token_budget` and `cost_budget` against outer plus managed inner spend."""
        if not self.shutting_down:
            inner_tokens, inner_cost, inner_by_harness = self.managed_inner_usage_totals()
            merged_by_harness = dict(summary.by_harness)
            for harness_key, harness_usage in inner_by_harness.items():
                merged_by_harness[harness_key] = merged_by_harness.get(
                    harness_key, TokenUsage()
                ).add(harness_usage)
            self.task.record_usage(
                total_tokens=summary.total.total_tokens + inner_tokens,
                cost_usd=summary.total.cost_usd + inner_cost,
                by_harness=merged_by_harness,
            )
            for harness_key, reason in self.task.exhausted_harness_budgets().items():
                if harness_key not in self.agent_scheduler.exhausted_harnesses:
                    self.subflow_tasks.create_task(
                        self.handle_harness_budget_exhausted(harness_key, reason)
                    )

    def refresh_combined_budget_usage(self) -> None:
        """Poll managed inner `usage.json` updates during zero-token monitor waits to enforce budgets."""
        if self.shutting_down or not self.checkpoint.managed_inner_sessions:
            return
        now = monotonic()
        if (now - self.last_combined_budget_refresh_at) < 2.5:
            return
        self.last_combined_budget_refresh_at = now
        summary = self.cached_usage_summary or self.collect_usage()
        self.on_usage_updated(summary)
        if self.task.should_stop:
            self.operator_interrupt.set()
            return

        outer_auto_resume = bool(
            self.config.auto_resume_on_quota_reset
            or is_quota_auto_resume_enabled(self.session_directory)
        )
        for session_ref in tuple(self.checkpoint.managed_inner_sessions):
            with suppress(Exception):
                snapshot = self.inner_monitor.snapshot(session_ref)
                if (
                    snapshot is None
                    or not snapshot.exists
                    or snapshot.state != WorkflowState.STOPPED.value
                ):
                    continue
                inner_directory = Path(snapshot.session_directory).resolve()
                due_signature = quota_auto_resume_due_signature(
                    inner_directory,
                    fallback_enabled=outer_auto_resume,
                )
                if (
                    due_signature is not None
                    and (snapshot.session_name, due_signature)
                    not in self.auto_resumed_inner_quota_signatures
                ):
                    self.auto_resumed_inner_quota_signatures.add(
                        (snapshot.session_name, due_signature)
                    )
                    spawn_detached_session_resume(snapshot.session_name, inner_directory.parent)

    def clear_rsi_owner_markers(self) -> None:
        """Remove `.rsi-owner.json` from managed inner sessions owned by this outer RSI session."""
        own_session_str = str(self.session_directory.resolve())
        inner_refs = (
            self.checkpoint.active_inner_session or "",
            *self.checkpoint.managed_inner_sessions,
        )
        for session_ref in inner_refs:
            cleaned = session_ref.strip()
            if not cleaned:
                continue
            with suppress(ValueError, OSError):
                _, _, target_directory = resolve_monitored_session_target(
                    self.session_directory.parent.resolve(),
                    cleaned,
                )
                marker = (
                    target_directory / WorkflowConfig.RUNTIME_DIR_NAME / RSI_OWNER_MARKER_FILENAME
                )
                if not marker.is_file():
                    continue
                owner = None
                with suppress(OSError, UnicodeError, json.JSONDecodeError):
                    parsed = json.loads(marker.read_text(encoding="utf-8"))
                    if isinstance(parsed, dict):
                        owner = str(parsed.get("supervisor_session") or "").strip()
                if owner is None or owner == own_session_str:
                    marker.unlink(missing_ok=True)

    async def close_workflow(self) -> None:
        """Release `.rsi-owner.json` markers on managed inner sessions before closing."""
        self.clear_rsi_owner_markers()
        await super().close_workflow()

    async def stop_managed_inner_sessions(self) -> None:
        """Stop still-running detached inner sessions when the outer RSI session stops or concludes."""
        self.clear_rsi_owner_markers()
        if not self.checkpoint.managed_inner_sessions:
            return

        for session_ref in tuple(self.checkpoint.managed_inner_sessions):
            with suppress(Exception):
                snapshot = self.inner_monitor.snapshot(session_ref)
                if (
                    snapshot is not None
                    and snapshot.exists
                    and snapshot.state == WorkflowState.RUNNING.value
                ):
                    target_output_root = Path(snapshot.session_directory).resolve().parent
                    await stop_session(snapshot.session_name, target_output_root)

    # ------------------------------------------------------------------
    # Role-typed member and steering accessors
    # ------------------------------------------------------------------

    async def ensure_supervisor_member(self, workspace_id: str) -> SupervisorAgent:
        """Ensure one live quota-eligible `SupervisorAgent` in `supervisors` (preferring cross-family)."""
        return cast("SupervisorAgent", await self.ensure_lead_member(workspace_id))

    async def ensure_checker_member(self, workspace_id: str) -> CheckerAgent:
        """Ensure one live quota-eligible `CheckerAgent` in `checkers` (preferring cross-family)."""
        return cast("CheckerAgent", await super().ensure_checker_member(workspace_id))
