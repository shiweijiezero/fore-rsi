# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Role agents (`CoordinatorAgent`, `ExplorerAgent`, `ExperimenterAgent`) and 5-step MCP tools."""

from __future__ import annotations

import asyncio
import re
import subprocess
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from uuid import uuid4

from mcp.server.mcpserver.exceptions import ToolError
from pydantic import ConfigDict, Field, ValidationError

from forersi.agent_runtimes import canonical_harness_name
from forersi.agent_runtimes.tools.tool_mcp import register_agent_tool
from forersi.config import AgentConfig
from forersi.reporting import BASELINE_ID
from forersi.utils.paths import prune_covered_directories
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS
from forersi.workflow_runtimes.base_agent import AgentState, BaseAgent
from forersi.workflow_runtimes.coordinator_agent import (
    BaseCoordinatorAgent,
    SubmissionFileInput,
    TaskSubmissionInput,
    build_default_healthy_role_skeleton,
    commit_coordinator_task_submission,
    default_role_skeleton_quotas,
    record_operator_intent,
    resolve_coordinator_task_submission,
)
from forersi.workflow_runtimes.evaluation.report import (
    ExperimentResultRecord,
    MetricTarget,
)
from forersi.workflow_runtimes.exploration_pool import (
    ACTIVE_EXPLORATION_STATUSES,
    SETTLED_EXPLORATION_STATUSES,
    ExplorationItem,
    ExplorationNameInput,
    ExplorationSubmission,
    is_multi_parent_synthesis,
    normalize_external_ref_entry,
    record_markdown,
    summarize_synthesis_cadence,
    validate_and_select_parent_anchors,
)
from forersi.workflow_runtimes.exploration_pool.task import ReferenceBenchmark
from forersi.workflow_runtimes.exploration_pool.task_state import (
    ReferenceLandmark,
    read_reference_landmarks,
    write_discovered_landmarks,
)
from forersi.workflow_runtimes.knowledge.shared_docs import (
    NATIVE_SEARCH_HARNESSES,
    probe_network_reachability,
)
from forersi.workflow_runtimes.workgroup import Workgroup
from forersi.workflow_runtimes.workspaces.git_repo import (
    SessionGitStore,
    WorktreeCheckoutResult,
)
from forersi.workflow_runtimes.workspaces.provisioning import (
    compute_workspace_fingerprint,
    ensure_git_repo_initialized,
    inside_directory,
    is_populated_checkout_directory,
    preserve_gitignored_symlinks,
    remove_provisioned_workspace,
    resolve_git_head,
)
from forersi.workflow_runtimes.workspaces.reclamation import (
    ensure_pool_item_workspace_git_metadata,
    provision_workspace_from_parent,
    resolve_parent_checkout_source,
    session_store_parent_refs,
)

from .checkpoint import EvaluationMode
from .state_machine import (
    ExplorerSlot,
    ExplorerStep,
    PendingCheckSubmission,
)

if TYPE_CHECKING:
    from .workflow import TaskDefaultWorkflow

__all__ = [
    "CoordinatorAgent",
    "DiscoveredReferenceLandmark",
    "ExperimenterAgent",
    "ExplorerAgent",
    "ReferenceLandmarkKind",
    "persist_discovered_reference_landmarks",
]

DOMAIN_TOOL_ERRORS = (ValidationError, ValueError, FileNotFoundError)
_SINGLE_ANCHOR_BRANCH_GUIDANCE = (
    "Branch from a single settled anchor (a mature branch, an earlier branch, or `#0`) "
    "and submit a fresh-mechanism exploration instead."
)
_INFRA_GUARD_SUFFIXES = frozenset({".py", ".sh", ".bash", ".zsh"})
_INFRA_GUARD_SKIP_DIRS = frozenset(
    {
        ".git",
        "__pycache__",
        ".venv",
        "venv",
        "node_modules",
        "target",
        "dist",
        "build",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        "artifacts",
        "cache",
    }
)
_RUNTIME_INFRA_REF_RE = re.compile(
    r"(?:runtime[/\\]infra(?:\b|/|$)"
    r"|\b(?:from|import)\s+runtime\.infra\b"
    r"|['\"]runtime['\"]\s*(?:/|,)\s*['\"]infra['\"])"
)


def _find_runtime_infra_references(
    workspace: Path,
    *,
    parent_commit: str | None = None,
) -> list[str]:
    """Scan changed Python/shell files in `workspace` for direct imports or references to `runtime/infra`."""
    resolved_ws = workspace.resolve()
    if not resolved_ws.is_dir():
        return []

    candidate_paths: list[Path] = []
    seen_paths: set[Path] = set()

    def _add_rel(rel_str: str) -> None:
        cleaned = rel_str.strip()
        if not cleaned:
            return
        cand = (resolved_ws / cleaned).resolve(strict=False)
        if (
            cand in seen_paths
            or cand.is_symlink()
            or not cand.is_file()
            or not inside_directory(cand, resolved_ws)
            or cand.suffix.lower() not in _INFRA_GUARD_SUFFIXES
        ):
            return
        seen_paths.add(cand)
        candidate_paths.append(cand)

    has_git = (resolved_ws / ".git").exists()
    if has_git:
        status_proc = subprocess.run(
            ["git", "status", "--porcelain", "-z", "-uall"],
            cwd=str(resolved_ws),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=False,
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
        if status_proc.returncode == 0 and status_proc.stdout:
            tokens = status_proc.stdout.decode("utf-8", errors="replace").split("\x00")
            idx = 0
            while idx < len(tokens):
                entry = tokens[idx]
                idx += 1
                if len(entry) < 4:
                    continue
                status_xy, rel_path = entry[:2], entry[3:]
                if status_xy[0] in ("R", "C") and idx < len(tokens):
                    idx += 1
                if "D" not in status_xy:
                    _add_rel(rel_path)

        diff_base = (parent_commit or "").strip()
        diff_ok = False
        if diff_base:
            diff_proc = subprocess.run(
                ["git", "diff", "--name-only", "-z", f"{diff_base}..HEAD"],
                cwd=str(resolved_ws),
                stdin=subprocess.DEVNULL,
                capture_output=True,
                check=False,
                creationflags=BACKGROUND_PROCESS_FLAGS,
            )
            if diff_proc.returncode == 0:
                diff_ok = True
                if diff_proc.stdout:
                    for rel_path in diff_proc.stdout.decode("utf-8", errors="replace").split(
                        "\x00"
                    ):
                        _add_rel(rel_path)
        if not diff_ok:
            prev_proc = subprocess.run(
                ["git", "rev-parse", "--verify", "HEAD~1"],
                cwd=str(resolved_ws),
                stdin=subprocess.DEVNULL,
                capture_output=True,
                check=False,
                creationflags=BACKGROUND_PROCESS_FLAGS,
            )
            if prev_proc.returncode == 0:
                diff_proc = subprocess.run(
                    ["git", "diff", "--name-only", "-z", "HEAD~1..HEAD"],
                    cwd=str(resolved_ws),
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    check=False,
                    creationflags=BACKGROUND_PROCESS_FLAGS,
                )
                if diff_proc.returncode == 0 and diff_proc.stdout:
                    for rel_path in diff_proc.stdout.decode("utf-8", errors="replace").split(
                        "\x00"
                    ):
                        _add_rel(rel_path)
            elif not candidate_paths:
                ls_proc = subprocess.run(
                    ["git", "ls-files", "-z"],
                    cwd=str(resolved_ws),
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    check=False,
                    creationflags=BACKGROUND_PROCESS_FLAGS,
                )
                if ls_proc.returncode == 0 and ls_proc.stdout:
                    for rel_path in ls_proc.stdout.decode("utf-8", errors="replace").split("\x00"):
                        _add_rel(rel_path)
                        if len(candidate_paths) >= 400:
                            break
    else:
        stack = [resolved_ws]
        while stack and len(candidate_paths) < 400:
            cur = stack.pop()
            try:
                entries = sorted(cur.iterdir(), key=lambda p: p.name)
            except OSError:
                continue
            for entry in entries:
                if entry.name.startswith(".") or entry.is_symlink():
                    continue
                if entry.is_dir():
                    if entry.name.lower() not in _INFRA_GUARD_SKIP_DIRS:
                        stack.append(entry)
                elif entry.is_file() and entry.suffix.lower() in _INFRA_GUARD_SUFFIXES:
                    seen_paths.add(entry)
                    candidate_paths.append(entry)

    hits: list[str] = []
    for file_path in candidate_paths:
        with suppress(OSError):
            if file_path.stat().st_size > 1024 * 1024:
                continue
            rel_label = file_path.relative_to(resolved_ws).as_posix()
            for line_no, raw_line in enumerate(
                file_path.read_text(encoding="utf-8", errors="replace").splitlines(),
                start=1,
            ):
                stripped = raw_line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                if _RUNTIME_INFRA_REF_RE.search(raw_line):
                    hits.append(f"`{rel_label}:{line_no}`: {stripped[:120]}")
                    if len(hits) >= 5:
                        return hits
    return hits


type ReferenceLandmarkKind = Literal[
    "oss_floor",
    "official_reference",
    "leaderboard_target",
    "theoretical_bound",
]


class DiscoveredReferenceLandmark(ReferenceBenchmark):
    """Calibrated external reference anchor persisted to `<session>/reference_landmarks.json`."""

    model_config = ConfigDict(extra="forbid")
    condition: str = Field(
        default="default",
        description="Evaluation condition matching `#0`.",
    )


def _normalize_external_refs(external_refs: Sequence[str] | None) -> list[str]:
    """Deduplicate and normalize `external_refs` with lightweight relative `cache/...` paths."""
    return list(
        dict.fromkeys(
            norm for raw in (external_refs or ()) if (norm := normalize_external_ref_entry(raw))
        )
    )


class CoordinatorAgent(BaseCoordinatorAgent):
    """Task-requirements author and zero-blocking read-only `GlobalSituationSnapshot` interface."""

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: TaskDefaultWorkflow,
    ) -> None:
        super().__init__(
            agent_name,
            workgroup,
            agent_config,
            workflow=workflow,
            coordinator_tools=(
                self.submit_task,
                self.request_exploration_direction,
                self.relay_experiment_result,
            ),
        )

    async def submit_task(
        self,
        task_submission: TaskSubmissionInput = None,
        submission_file: SubmissionFileInput = None,
        *,
        flush_knowledge_curation: bool = False,
        knowledge_scout_focus: str | None = None,
        workflow: TaskDefaultWorkflow,
    ) -> dict[str, object]:
        """Publish or revise the task declaration via `task_submission` or `submission_file`."""
        resolved_submission = await asyncio.to_thread(
            resolve_coordinator_task_submission,
            task_submission,
            submission_file,
            session_directory=workflow.session_directory,
        )
        roles = dict(resolved_submission.agent_team.roles)
        if CoordinatorAgent.role_name in roles:
            raise ToolError(
                "Omit `Coordinator` from `agent_team.roles` (Coordinator uses the entry `--harness`/`--model`)."
            )
        allowed = {*workflow.agent_roles, *workflow.companion_role_names} - {
            CoordinatorAgent.role_name
        }
        unknown = sorted(set(roles) - allowed)
        if unknown:
            raise ToolError(f"Unknown role(s) {unknown}; allowed roles: {sorted(allowed)}.")
        prior_task = workflow.task.current_task
        prior_roles = prior_task.task_submission.agent_team.roles if prior_task is not None else {}
        if not roles or set(roles) <= workflow.companion_role_names:
            if prior_roles:
                inherited_roles = {
                    role_name: [alloc.model_copy() for alloc in role_allocs]
                    for role_name, role_allocs in prior_roles.items()
                }
            else:
                inherited_roles = await asyncio.to_thread(
                    build_default_healthy_role_skeleton,
                    workflow,
                    role_quotas=default_role_skeleton_quotas(workflow),
                )
            roles = {**inherited_roles, **roles}
            resolved_submission = resolved_submission.model_copy(
                update={
                    "agent_team": resolved_submission.agent_team.model_copy(update={"roles": roles})
                }
            )
        elif prior_roles:
            preserved_companions = {
                role_name: [alloc.model_copy() for alloc in prior_allocs]
                for role_name, prior_allocs in prior_roles.items()
                if role_name in workflow.companion_role_names
                and role_name not in roles
                and prior_allocs
            }
            if preserved_companions:
                roles = {**roles, **preserved_companions}
                resolved_submission = resolved_submission.model_copy(
                    update={
                        "agent_team": resolved_submission.agent_team.model_copy(
                            update={"roles": roles}
                        )
                    }
                )
        effective_roles = workflow.effective_team_roles(roles)
        for req_role in workflow.required_team_role_names:
            if not any(a.quota != 0 for a in effective_roles.get(req_role, ())):
                raise ToolError(f"`agent_team.roles.{req_role}` must allocate quota >= 1.")

        previous, revision = await commit_coordinator_task_submission(
            workflow,
            resolved_submission,
            effective_roles,
        )
        await workflow.activate_from_coordinator()
        if previous is not None:
            await workflow.on_coordinator_task_revised(previous, revision)
        return {
            "revision_number": revision.revision_number,
            "operator_intent_path": str(workflow.operator_intent_path),
            **workflow.apply_coordinator_knowledge_curation_directive(
                reason=f"coordinator_revision_{revision.revision_number}",
                flush_knowledge_curation=flush_knowledge_curation,
                knowledge_scout_focus=knowledge_scout_focus,
            ),
        }

    async def request_exploration_direction(
        self,
        direction: str,
        *,
        workflow: TaskDefaultWorkflow,
    ) -> dict[str, object]:
        """Queue an explicit user/Coordinator strategic direction for autonomous Explorer pickup."""
        cleaned = direction.strip()
        if not cleaned:
            raise ToolError("`direction` must be non-empty.")
        already_claimed = any(
            s.active_item_id is None and s.suggested_direction == cleaned
            for s in workflow.explorers.slots
        )
        if not already_claimed and cleaned not in workflow.checkpoint.requested_directions:
            workflow.checkpoint.requested_directions.append(cleaned)
        await asyncio.to_thread(
            record_operator_intent,
            workflow.session_directory,
            source="User direction request (`Coordinator`)",
            note=cleaned,
        )
        relayed = workflow.notify_operator_direction_queued(
            f"New direction recorded in `{workflow.operator_intent_path}`: {cleaned}",
            sender=self.get_full_name(),
        )
        return {
            "queued_direction": cleaned,
            "pending_count": len(workflow.checkpoint.requested_directions),
            "relayed_to": relayed,
        }

    async def relay_experiment_result(
        self,
        result: ExperimentResultRecord,
        *,
        workflow: TaskDefaultWorkflow,
    ) -> dict[str, object]:
        """Relay an externally executed `ExperimentResultRecord` when `Experimenter` is omitted."""
        try:
            return await asyncio.to_thread(
                workflow.experiments.record_result,
                result,
                experimenter_name="coordinator",
                experimenter_model=self.agent_runtime.agent_config.model,
            )
        except DOMAIN_TOOL_ERRORS as error:
            raise ToolError(str(error)) from error


class ExplorerAgent(BaseAgent):
    """Stateful research and engineering worker driven by the 5-step `EXPLORER_STATE_GRAPH`."""

    role_name = "Explorer"
    mounts_playwright_mcp = True
    enables_knowledge_search = True

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: TaskDefaultWorkflow,
    ) -> None:
        self.workflow = workflow
        self.bound_slot: ExplorerSlot | None = None
        self.step_next_state: ExplorerStep | None = None
        self._step_exit_in_flight: str | None = None

        tools = [
            register_agent_tool(self.complete_study),
            register_agent_tool(self.enter_study),
            register_agent_tool(self.enter_reflect),
            register_agent_tool(self.complete_reflection),
            register_agent_tool(self.set_parents),
            register_agent_tool(self.open_node),
            register_agent_tool(self.submit_for_check),
        ]
        super().__init__(agent_name, workgroup, agent_config, workflow=workflow, tools=tools)
        self.refresh_system_prompt()

    @staticmethod
    def _apply_parent_metadata_updates(
        updates: dict[str, Any],
        *,
        item: ExplorationItem,
        parents: list[str],
        chosen_primary: str | None,
    ) -> None:
        """Keep `provisioned_from_parent_id` consistent whenever `parent_exploration_ids` changes."""
        updates["parent_exploration_ids"] = parents
        if (
            item.provisioned_from_parent_id is None
            or item.provisioned_from_parent_id not in parents
        ):
            updates["provisioned_from_parent_id"] = chosen_primary if parents else None

    def handoff_state_lines(self) -> tuple[str, ...]:
        """Surface active slot step, node checkout, record, and artifacts on Turn-1 rotation."""
        slot = self.bound_slot
        if slot is None:
            return ()
        active_desc = (
            f"working on `#{slot.active_item_id}`" if slot.active_item_id else "no active node yet"
        )
        lines = [f"- Explorer slot #{slot.slot_index} at step `{slot.state}` ({active_desc})."]
        if slot.active_item_id:
            with suppress(FileNotFoundError):
                item = self.workflow.exploration_pool.get(slot.active_item_id)
                item_dir = self.workflow.exploration_pool.item_directory(slot.active_item_id)
                parents_txt = (
                    ", ".join(f"`#{pid}`" for pid in item.parent_exploration_ids)
                    if item.parent_exploration_ids
                    else "root"
                )
                lines.append(
                    f"- Active node `#{slot.active_item_id}` (`{item.name}`, {item.status}, "
                    f"parents: {parents_txt}): workspace `{item.code_workspace_path}`, "
                    f"record `{item_dir / item.exploration_record_path}`, "
                    f"artifacts `{item_dir / 'artifacts'}`"
                )
        if slot.feedback:
            lines.append(f"- Step feedback: {slot.feedback}")
        return tuple(lines)

    def active_usage_node_ids(self) -> tuple[str, ...]:
        """Expose the active node ID bound to this Explorer for usage attribution."""
        if self.bound_slot is not None and self.bound_slot.active_item_id:
            return (self.bound_slot.active_item_id,)
        return ()

    def has_inflight_external_wait(self) -> bool:
        """Return `True` while waiting at zero tokens on `Experimenter` or blind `Checker`."""
        return self.bound_slot is not None and self.bound_slot.is_waiting_externally_at(
            self.step_next_state
        )

    def on_inbox_message(self, *, sender: BaseAgent | None) -> None:
        """Wake `ExplorerPoolDriver` when a direct peer or oversight message arrives."""
        _ = sender
        self.workflow.explorers.wake_all()

    def soft_timeout_wrapup_ratio(self, *, step: str) -> float | None:
        """Return the soft wrap-up reminder ratio (`0.25` in `study`/`reflect`, `0.75` in `work`)."""
        if step in (ExplorerStep.STUDY, ExplorerStep.REFLECT):
            return 0.25
        if step == ExplorerStep.WORK:
            return 0.75
        return None

    def build_soft_timeout_wrapup_message(
        self,
        *,
        step: str,
        elapsed_seconds: float,
        timeout_seconds: float,
    ) -> str | None:
        """Compose a plain, non-destructive wrap-up reminder for long `study`, `reflect`, or `work` turns."""
        elapsed_min = max(1, round(elapsed_seconds / 60.0))
        remaining_min = max(1, round(max(0.0, timeout_seconds - elapsed_seconds) / 60.0))
        slot = self.bound_slot
        active_id = slot.active_item_id if slot is not None else None
        if step in (ExplorerStep.STUDY, ExplorerStep.REFLECT):
            exit_cmd = (
                "`complete_reflection(next_step='work')`"
                if step == ExplorerStep.REFLECT
                else "`complete_study(next_step='work')`"
            )
            step_noun = "reflection" if step == ExplorerStep.REFLECT else "study"
            if active_id is not None:
                return (
                    f"Quick check-in: this {step_noun} turn on #{active_id} has run for "
                    f"~{elapsed_min}m. Deep reading or planning is fine if you still need it; "
                    f"when you are ready to implement or run multi-minute scripts or experiments, "
                    f"return to work via {exit_cmd}. Share any general reusable profiler or "
                    "bottleneck note in `runtime/infra/` so teammates can reuse it."
                )
            return (
                f"Quick check-in: this {step_noun} turn has run for ~{elapsed_min}m without an "
                "open node. Deep reading or reasoning is fine if you still need it; if you are "
                "ready to code or planning multi-minute scripts or experiments, call "
                "`open_node(...)` to move into `work`. Share any general reusable profiler or "
                "bottleneck note in `runtime/infra/` so teammates can reuse it."
            )
        if step == ExplorerStep.WORK:
            target_clause = f" on #{active_id}" if active_id else ""
            if self.workflow.has_team_experimenter():
                next_action = (
                    "stabilize your changes and either queue evaluation via `submit_experiment` "
                    "or settle the node via `submit_for_check`"
                )
            else:
                next_action = "stabilize your changes and settle the node via `submit_for_check`"
            return (
                f"Time check{target_clause}: ~{elapsed_min}m elapsed with ~{remaining_min}m left "
                f"before the turn cap. Please {next_action} cleanly before the limit. If you "
                "wrote a general reusable profiler or bottleneck note, share it in "
                "`runtime/infra/` (keeping your candidate workspace self-contained)."
            )
        return None

    @asynccontextmanager
    async def _claim_step_exit(self, tool_name: str) -> AsyncGenerator[None]:
        """Reject concurrent or re-entrant step-exit tool calls within the same turn."""
        self.require_tool_submission(tool_name)
        if self.step_next_state is not None or self._step_exit_in_flight is not None:
            active = self._step_exit_in_flight or str(self.step_next_state)
            raise ToolError(
                f"Another step exit ({active}) is already claimed in this turn; "
                f"do not call `{tool_name}` concurrently or after an exit tool succeeded."
            )
        self._step_exit_in_flight = tool_name
        try:
            yield
        finally:
            if self._step_exit_in_flight == tool_name:
                self._step_exit_in_flight = None

    # ------------------------------------------------------------------
    # Step 1: STUDY (lock-free primary research & direction framing)
    # ------------------------------------------------------------------

    async def complete_study(
        self,
        summary: str,
        next_step: Literal["work", "study", "reflect"] | None = None,
        primary_sources: list[str] | None = None,
        discovered_landmarks: list[DiscoveredReferenceLandmark] | None = None,
        superseded_landmark_labels: list[str] | None = None,
        *,
        no_external_benchmarks: bool = False,
    ) -> dict[str, object]:
        """Complete or continue a lock-free `STUDY` turn and transition to `WORK`, `STUDY`, or `REFLECT`."""
        async with self._claim_step_exit("complete_study"):
            slot = self.bound_slot
            assert slot is not None
            cleaned_summary = summary.strip()
            if not cleaned_summary:
                raise ToolError(
                    "Record the firsthand sources inspected and concrete mechanism insights in `summary`."
                )
            if discovered_landmarks and no_external_benchmarks:
                raise ToolError(
                    "Pass either `discovered_landmarks=[...]` or `no_external_benchmarks=True`, not both."
                )
            has_open_node = slot.active_item_id is not None
            resolved_next = next_step or ("work" if has_open_node else "study")
            if not has_open_node and resolved_next == "work":
                raise ToolError(
                    "No exploration node is open yet; call `open_node(...)` to open a node and "
                    "enter `work`, or pass `next_step='study'` / `'reflect'`."
                )

            has_native_search = (
                canonical_harness_name(self.agent_runtime.agent_config.harness)
                in NATIVE_SEARCH_HARNESSES
            )
            net_state = await asyncio.to_thread(
                probe_network_reachability,
                has_native_search=has_native_search,
            )
            if net_state != "offline":
                self.workflow.checkpoint.network_reachability = net_state
            elif self.workflow.checkpoint.network_reachability == "offline":
                self.workflow.checkpoint.network_reachability = ""
            landmarks_count: int | None = None
            if (
                discovered_landmarks is not None
                or superseded_landmark_labels
                or no_external_benchmarks
            ):
                seed_landmarks = discovered_landmarks if discovered_landmarks is not None else ()
                _, landmarks_count = persist_discovered_reference_landmarks(
                    self.workflow.session_directory,
                    seed_landmarks,
                    superseded_landmark_labels,
                    no_external_benchmarks=no_external_benchmarks,
                )
                self.workflow.request_report_refresh()

            self.workflow.checkpoint.study_rounds += 1

            clean_sources = _normalize_external_refs(primary_sources)
            if clean_sources:
                from forersi.workflow_runtimes.knowledge.research_corpus import (
                    append_research_manifest_entry,
                )

                research_root = self.workflow.research_directory.resolve()
                for src in clean_sources:
                    local_path = ""
                    kind = "other"
                    cand = Path(src).expanduser()
                    with suppress(OSError):
                        resolved_cand = (
                            cand.resolve()
                            if cand.is_absolute()
                            else (self.workflow.session_directory / cand).resolve()
                        )
                        if resolved_cand.is_relative_to(research_root):
                            local_path = resolved_cand.relative_to(
                                self.workflow.session_directory.resolve()
                            ).as_posix()
                            if "repos" in resolved_cand.parts:
                                kind = "repo"
                            elif "literature" in resolved_cand.parts:
                                kind = "paper"
                    if local_path or src.startswith(("http://", "https://", "arXiv:", "arxiv:")):
                        with suppress(OSError):
                            append_research_manifest_entry(
                                self.workflow.session_directory,
                                source=src,
                                local_path=local_path,
                                kind=kind,
                                added_by=self.get_full_name(),
                            )
            slot.feedback = None
            self.step_next_state = ExplorerStep(resolved_next)
            self.workflow.save_checkpoint()
            if resolved_next != "study":
                self.workflow.notify_knowledge_curation_progress()
                self.workflow.explorers.wake_all()
            out: dict[str, object] = {
                "study_rounds": self.workflow.checkpoint.study_rounds,
                "next_step": resolved_next,
                "summary": cleaned_summary,
            }
            if landmarks_count is not None:
                out["reference_landmarks_path"] = str(self.workflow.reference_landmarks_path)
                out["landmarks_recorded"] = landmarks_count
            return out

    async def enter_study(self, focus: str) -> dict[str, object]:
        """Enter lock-free `STUDY` from `WORK` (preserving the open node and workspace)."""
        async with self._claim_step_exit("enter_study"):
            cleaned = focus.strip()
            if not cleaned:
                raise ToolError(
                    "State what primary papers, source code, or bottleneck gap to study in `focus`."
                )
            if self.bound_slot is not None:
                self.bound_slot.feedback = cleaned
            self.step_next_state = ExplorerStep.STUDY
            return {
                "next_step": str(ExplorerStep.STUDY),
                "active_item_id": self.bound_slot.active_item_id if self.bound_slot else None,
                "focus": cleaned,
            }

    async def enter_reflect(self, focus: str) -> dict[str, object]:
        """Enter lock-free `REFLECT` on demand from `STUDY` or `WORK`."""
        async with self._claim_step_exit("enter_reflect"):
            cleaned = focus.strip()
            if not cleaned:
                raise ToolError(
                    "State concisely what expectation gap, surprise, or assumption to reflect on in `focus`."
                )
            if self.bound_slot is not None:
                self.bound_slot.feedback = cleaned
            self.step_next_state = ExplorerStep.REFLECT
            return {
                "next_step": str(ExplorerStep.REFLECT),
                "active_item_id": self.bound_slot.active_item_id if self.bound_slot else None,
                "focus": cleaned,
            }

    async def complete_reflection(
        self,
        summary: str,
        next_step: Literal["work", "study"],
    ) -> dict[str, object]:
        """Conclude a lock-free `REFLECT` turn and carry the updated takeaway into `WORK` or `STUDY`."""
        async with self._claim_step_exit("complete_reflection"):
            slot = self.bound_slot
            assert slot is not None
            cleaned_summary = summary.strip()
            if not cleaned_summary:
                raise ToolError(
                    "Provide a concise plain-language reflection `summary` (what changed in your understanding and what you will do differently next)."
                )
            if next_step == "work" and slot.active_item_id is None:
                raise ToolError(
                    "No exploration node is open yet; call `open_node(...)` to open a node and "
                    "enter `work`, or pass `next_step='study'`."
                )
            slot.feedback = f"Reflection takeaway: {cleaned_summary}"
            self.step_next_state = ExplorerStep(next_step)
            self.workflow.save_checkpoint()
            return {
                "next_step": next_step,
                "active_item_id": slot.active_item_id,
                "summary": cleaned_summary,
            }

    # ------------------------------------------------------------------
    # Step 2: Node creation (`open_node`) and metadata-only `set_parents`
    # ------------------------------------------------------------------

    async def set_parents(
        self,
        parent_exploration_ids: list[str],
        name: ExplorationNameInput | None = None,
        description: str | None = None,
        expected_outcome: str | None = None,
    ) -> dict[str, object]:
        """Update parent metadata (and optional `name`, `description`, `expected_outcome`) atomically without copying files."""
        slot = self.bound_slot
        if slot is None or slot.active_item_id is None:
            raise ToolError("No active exploration node is bound to this slot yet.")
        eid = slot.active_item_id
        try:
            item = self.workflow.exploration_pool.get(eid)
        except FileNotFoundError as error:
            raise ToolError(str(error)) from error
        if item.status in SETTLED_EXPLORATION_STATUSES or item.status == "pending_confirmation":
            raise ToolError(
                f"Parents of `#{eid}` cannot be updated while `status={item.status!r}`."
            )
        if eid == BASELINE_ID and parent_exploration_ids:
            raise ToolError("Baseline `#0` has no parents; pass `parent_exploration_ids=[]`.")

        cleaned_raw = [
            cleaned
            for raw in parent_exploration_ids
            if isinstance(raw, str) and (cleaned := raw.strip().lstrip("#"))
        ]
        if eid in cleaned_raw:
            raise ToolError(f"Exploration `#{eid}` cannot list itself as a parent.")

        if not parent_exploration_ids:
            parents: list[str] = []
            chosen_primary: str | None = None
        else:
            try:
                parents, chosen_primary = validate_and_select_parent_anchors(
                    self.workflow.exploration_pool,
                    parent_exploration_ids,
                )
            except ValueError as error:
                raise ToolError(str(error)) from error
            if eid in parents:
                raise ToolError(f"Exploration `#{eid}` cannot list itself as a parent.")

        old_parents = {
            p.strip().lstrip("#") for p in item.parent_exploration_ids if p and p.strip()
        }
        new_parents = set(parents)
        is_disjoint_pivot = (
            bool(old_parents) and (old_parents != new_parents) and not (old_parents & new_parents)
        )
        if is_disjoint_pivot and (name is None or description is None or expected_outcome is None):
            raise ToolError(
                f"Pivoting node `#{eid}` from parents {sorted(old_parents)} to "
                f"disjoint parents {parents} requires passing updated `name`, `description`, "
                "and `expected_outcome` so `exploration_map.md` and SQLite never retain stale "
                "lineage titles or cross-topic expectations."
            )

        updates: dict[str, Any] = {}
        self._apply_parent_metadata_updates(
            updates,
            item=item,
            parents=parents,
            chosen_primary=chosen_primary,
        )
        if name is not None:
            clean_name = name.strip()
            if not clean_name:
                raise ToolError("`name` must be non-empty when provided to `set_parents`.")
            updates["name"] = clean_name
        if description is not None:
            clean_description = description.strip()
            if not clean_description:
                raise ToolError("`description` must be non-empty when provided to `set_parents`.")
            updates["description"] = clean_description
        if expected_outcome is not None:
            clean_expected = expected_outcome.strip()
            if not clean_expected:
                raise ToolError(
                    "`expected_outcome` must be non-empty when provided to `set_parents`."
                )
            updates["expected_outcome"] = clean_expected

        if parents:
            pool_items_now = self.workflow.exploration_pool.list()
            items_by_id = {
                item_id: existing
                for existing in pool_items_now
                if (item_id := (existing.exploration_id or "").strip())
            }
            was_merge = is_multi_parent_synthesis(item.parent_exploration_ids, items_by_id)
            if is_multi_parent_synthesis(parents, items_by_id) and (
                not was_merge or set(parents) != set(item.parent_exploration_ids)
            ):
                self._enforce_synthesis_cadence_guard(
                    parents,
                    pool_items=pool_items_now,
                    items_by_id=items_by_id,
                    exclude_exploration_id=eid,
                    check_cadence_limits=not was_merge,
                )
        try:
            updated = self.workflow.exploration_pool.update(eid, updates)
        except DOMAIN_TOOL_ERRORS as error:
            raise ToolError(str(error)) from error
        return {
            "exploration_id": eid,
            "name": updated.name,
            "description": updated.description,
            "expected_outcome": updated.expected_outcome,
            "parent_exploration_ids": list(updated.parent_exploration_ids),
            "provisioned_from_parent_id": updated.provisioned_from_parent_id,
            "code_workspace_path": updated.code_workspace_path,
            "metadata_only": True,
            "note": (
                "Metadata updated only; workspace files were not modified. Re-run "
                "`submit_experiment` after updating workspace code."
            ),
        }

    async def open_node(
        self,
        name: ExplorationNameInput,
        description: str,
        parent_exploration_ids: list[str] | None = None,
        expected_outcome: str = "",
        code_workspace_path: str | None = None,
        expected_duration_seconds: int | None = None,
        target_metrics: list[MetricTarget] | None = None,
        primary_parent_id: str | None = None,
        external_refs: list[str] | None = None,
        knowledge_refs: list[str] | None = None,
        experiment_spec: str | None = None,
        queue_experiment: bool = False,
    ) -> dict[str, object]:
        """Open a new exploring node `#N` directly from `STUDY`/`REFLECT` and enter `WORK` (or `AWAIT_EXPERIMENT` if `queue_experiment=True`)."""
        async with self._claim_step_exit("open_node"):
            return await self._execute_open_node(
                name=name,
                description=description,
                parent_exploration_ids=parent_exploration_ids,
                expected_outcome=expected_outcome,
                code_workspace_path=code_workspace_path,
                expected_duration_seconds=expected_duration_seconds,
                target_metrics=target_metrics,
                primary_parent_id=primary_parent_id,
                external_refs=external_refs,
                knowledge_refs=knowledge_refs,
                experiment_spec=experiment_spec,
                queue_experiment=queue_experiment,
            )

    def _format_baseline_already_opened_guidance(self) -> str:
        """Build a live exploration-map summary when a cold-start peer arrives after `#0` was claimed."""
        items = self.workflow.exploration_pool.list()
        base = next((it for it in items if it.exploration_id == BASELINE_ID), None)
        base_desc = ""
        if base is not None:
            owner = base.explorer_name or "a peer"
            base_desc = f"`#0` (`{base.name}`, status `{base.status}`, opened by `{owner}`)"
        else:
            base_desc = "`#0`"
        active_lines = [
            f"- `#{it.exploration_id}` ({it.status}, by `{it.explorer_name or 'peer'}`): {it.name}"
            for it in items
            if it.exploration_id and it.status in ACTIVE_EXPLORATION_STATUSES
        ][:6]
        active_block = (
            "\nActive nodes right now:\n" + "\n".join(active_lines) if active_lines else ""
        )
        return (
            f"Baseline {base_desc} was already opened by a peer; do not open a duplicate baseline. "
            f"Inspect `{self.workflow.exploration_map_path}` and active peer directions below, then "
            "either open a genuinely distinct independent root (`parent_exploration_ids=[]`), "
            "branch from `#0` (`parent_exploration_ids=['0']`), or continue researching with "
            f"`complete_study`.{active_block}"
        )

    async def _execute_open_node(
        self,
        *,
        name: ExplorationNameInput,
        description: str,
        parent_exploration_ids: list[str] | None,
        expected_outcome: str,
        code_workspace_path: str | None,
        expected_duration_seconds: int | None,
        target_metrics: list[MetricTarget] | None,
        primary_parent_id: str | None,
        external_refs: list[str] | None,
        knowledge_refs: list[str] | None,
        experiment_spec: str | None,
        queue_experiment: bool,
    ) -> dict[str, object]:
        slot = self.bound_slot
        assert slot is not None
        if slot.active_item_id is not None:
            raise ToolError(
                f"Active node `#{slot.active_item_id}` is already open on this slot; "
                "return to `work` (via `complete_study(next_step='work')` or "
                "`complete_reflection(next_step='work')`) or settle it via `submit_for_check` "
                "before opening a new node."
            )

        has_base_now = self.workflow.has_baseline_item()
        if not slot.turn_saw_baseline and has_base_now:
            slot.turn_saw_baseline = True
            raise ToolError(self._format_baseline_already_opened_guidance())
        is_baseline = not has_base_now
        chosen_parent: str | None = None
        explicit_ws = (
            Path(code_workspace_path).expanduser().resolve()
            if (code_workspace_path and Path(code_workspace_path).expanduser().is_dir())
            else None
        )
        try:
            if is_baseline:
                parents: list[str] = []
            elif parent_exploration_ids is not None and len(parent_exploration_ids) == 0:
                parents = []
            else:
                parents, chosen_parent = validate_and_select_parent_anchors(
                    self.workflow.exploration_pool,
                    parent_exploration_ids or [BASELINE_ID],
                    primary_parent_id=primary_parent_id,
                )

            spec_md = (
                experiment_spec.strip() if (experiment_spec and experiment_spec.strip()) else None
            )
            sub = ExplorationSubmission(
                name=name.strip(),
                description=description.strip(),
                expected_outcome=expected_outcome.strip(),
                parent_exploration_ids=parents,
                code_workspace_path=code_workspace_path,
                experiment_spec=spec_md,
                expected_duration_seconds=(
                    int(expected_duration_seconds)
                    if (
                        expected_duration_seconds is not None and int(expected_duration_seconds) > 0
                    )
                    else None
                ),
                target_metrics=target_metrics or [],
                external_refs=_normalize_external_refs(external_refs),
                knowledge_refs=[
                    " ".join(r.split()) for r in (knowledge_refs or []) if str(r).strip()
                ],
            )
            if queue_experiment and not ((sub.experiment_spec or "").strip() or sub.target_metrics):
                raise ValueError(
                    "`queue_experiment=True` requires a non-empty `experiment_spec` or `target_metrics`."
                )
            precheck_ws: Path | None = None
            if queue_experiment and self.workflow.has_team_experimenter():
                precheck_ws = (
                    explicit_ws
                    if (is_baseline and explicit_ws is not None)
                    else (
                        (self.workflow.workspaces_directory / BASELINE_ID).resolve()
                        if is_baseline
                        else None
                    )
                )
                has_runnable_code = (
                    precheck_ws is not None
                    and precheck_ws.is_dir()
                    and any(entry.name != ".git" for entry in precheck_ws.iterdir())
                )
                if not has_runnable_code:
                    raise ValueError(
                        "Cannot pass `queue_experiment=True` to `open_node` before runnable code "
                        "exists in the target workspace. Call `open_node(...)` without "
                        "`queue_experiment=True` to enter `work`, prepare or copy code into your "
                        "workspace, and then call `submit_experiment`."
                    )
            preview_data = sub.model_dump()
            if precheck_ws is not None:
                preview_data["code_workspace_path"] = str(precheck_ws)
            preview_item = ExplorationItem(
                **preview_data,
                status="exploring",
            )
            if not is_baseline:
                self.workflow.validate_direction_submission(sub, record_markdown(preview_item))
            if queue_experiment and self.workflow.has_team_experimenter():
                self.workflow.validate_exploration_submission(
                    preview_item,
                    record_markdown=record_markdown(preview_item),
                    experiment_spec=sub.experiment_spec,
                    evaluation_mode="full",
                )
        except DOMAIN_TOOL_ERRORS as error:
            raise ToolError(str(error)) from error

        if not is_baseline and parents:
            pool_items_now = self.workflow.exploration_pool.list()
            items_by_id = {
                item_id: existing
                for existing in pool_items_now
                if (item_id := (existing.exploration_id or "").strip())
            }
            if is_multi_parent_synthesis(parents, items_by_id):
                self._enforce_synthesis_cadence_guard(
                    parents,
                    pool_items=pool_items_now,
                    items_by_id=items_by_id,
                )

        rev = self.workflow.task.current_task
        rev_num = rev.revision_number if rev is not None else 1

        async with AsyncExitStack() as alloc_stack:
            await alloc_stack.enter_async_context(self.workflow.explorers.node_allocation_lock)
            if (is_baseline or not slot.turn_saw_baseline) and self.workflow.has_baseline_item():
                slot.turn_saw_baseline = True
                raise ToolError(self._format_baseline_already_opened_guidance())
            if not is_baseline and not self.workflow.has_baseline_item():
                raise ToolError(
                    "Baseline `#0` has not been opened yet; open `#0` first with `parent_exploration_ids=[]`."
                )
            eid = self.workflow.exploration_pool.add(
                ExplorationItem(
                    exploration_id=BASELINE_ID if is_baseline else None,
                    name=sub.name,
                    description=sub.description,
                    expected_outcome=sub.expected_outcome,
                    parent_exploration_ids=parents,
                    provisioned_from_parent_id=chosen_parent,
                    experiment_spec=sub.experiment_spec,
                    expected_duration_seconds=sub.expected_duration_seconds,
                    target_metrics=sub.target_metrics,
                    external_refs=sub.external_refs,
                    knowledge_refs=sub.knowledge_refs,
                    status="exploring",
                    workgroup_name=self.workgroup.workgroup_name,
                    explorer_name=self.agent_name,
                    explorer_model=self.agent_runtime.agent_config.model,
                    workflow_source=self.workflow.active_workflow_source(),
                ),
                task_revision_number=rev_num,
            )
            if not is_baseline:
                await alloc_stack.aclose()

            created_workspace_dir = False
            target_ws: Path | None = None
            restored_reclaimed_parent = False
            merge_result: WorktreeCheckoutResult | None = None
            ordered_parent_ids: list[str] = (
                list(dict.fromkeys([chosen_parent, *parents])) if chosen_parent is not None else []
            )
            git_store = SessionGitStore(self.workflow.session_directory)
            should_queue = bool(queue_experiment and self.workflow.has_team_experimenter())
            try:
                if is_baseline and explicit_ws is not None:
                    target_ws = explicit_ws
                    await asyncio.to_thread(git_store.ensure_start_ref, target_ws)
                elif chosen_parent is None:
                    target_ws = (self.workflow.workspaces_directory / str(eid)).resolve()
                    created_workspace_dir = not target_ws.exists()
                    resolved_target_ws = target_ws

                    def _provision_root_workspace() -> None:
                        if is_populated_checkout_directory(resolved_target_ws):
                            git_store.ensure_start_ref(resolved_target_ws)
                            return
                        git_store.ensure_start_ref(None)
                        git_store.checkout_node_worktree(resolved_target_ws, [git_store.START_REF])

                    await asyncio.to_thread(_provision_root_workspace)
                else:
                    target_ws = (self.workflow.workspaces_directory / str(eid)).resolve()
                    created_workspace_dir = not target_ws.exists()
                    primary_parent_id_resolved = chosen_parent
                    resolved_target_ws = target_ws

                    def _provision_child_workspace() -> tuple[bool, WorktreeCheckoutResult | None]:
                        if resolved_target_ws.is_dir() and any(resolved_target_ws.iterdir()):
                            if resolve_git_head(resolved_target_ws) is None:
                                ensure_git_repo_initialized(resolved_target_ws)
                            return False, None
                        try:
                            primary_item = self.workflow.exploration_pool.get(
                                primary_parent_id_resolved
                            )
                        except FileNotFoundError as error:
                            raise ToolError(str(error)) from error
                        primary_ws_path = (
                            Path(primary_item.code_workspace_path).resolve()
                            if primary_item.code_workspace_path
                            else None
                        )
                        primary_had_live_dir = bool(
                            primary_ws_path is not None and primary_ws_path.is_dir()
                        )

                        # Seed/resolve every requested parent ref inside `<session>/runtime/repo.git`.
                        parent_refs: list[str] = []
                        all_parents_in_store = True
                        for pid in ordered_parent_ids:
                            try:
                                p_item = self.workflow.exploration_pool.get(pid)
                            except FileNotFoundError as error:
                                raise ToolError(str(error)) from error
                            p_ref = git_store.node_ref(pid)
                            if git_store.resolve_ref(p_ref) is not None:
                                parent_refs.append(p_ref)
                                continue
                            p_ws = (
                                Path(p_item.code_workspace_path).resolve()
                                if p_item.code_workspace_path
                                else None
                            )
                            if p_ws is not None and is_populated_checkout_directory(p_ws):
                                if pid == BASELINE_ID and not git_store.exists():
                                    git_store.ensure_start_ref(p_ws)
                                elif not git_store.exists():
                                    git_store.ensure_start_ref(None)
                                target_ref = (
                                    git_store.pending_ref(pid)
                                    if p_item.status not in SETTLED_EXPLORATION_STATUSES
                                    else p_ref
                                )
                                git_store.commit_node_ref(
                                    p_ws,
                                    target_ref,
                                    parent_refs=session_store_parent_refs(git_store, p_item),
                                    message=f"ForeRSI parent #{pid}: {p_item.name or 'snapshot'}",
                                )
                                parent_refs.append(target_ref)
                            else:
                                all_parents_in_store = False
                                break

                        if all_parents_in_store and parent_refs:
                            checkout_res = git_store.checkout_node_worktree(
                                resolved_target_ws,
                                parent_refs,
                            )
                            if primary_ws_path is not None and primary_ws_path.is_dir():
                                preserve_gitignored_symlinks(primary_ws_path, resolved_target_ws)
                            return (not primary_had_live_dir), checkout_res

                        # Historical pre-`repo.git` fallback (e.g., reclaimed legacy bundle parent).
                        parent_is_external = bool(
                            primary_ws_path is not None
                            and not inside_directory(
                                primary_ws_path, self.workflow.session_directory
                            )
                        )
                        parent_source = resolve_parent_checkout_source(
                            self.workflow.exploration_pool,
                            primary_parent_id_resolved,
                            exclude_workspace=resolved_target_ws,
                        )
                        if parent_source is None:
                            git_store.ensure_start_ref(None)
                            checkout_res = git_store.checkout_node_worktree(
                                resolved_target_ws, [git_store.START_REF]
                            )
                            return False, checkout_res
                        provisioned = provision_workspace_from_parent(
                            self.workflow.exploration_pool,
                            primary_parent_id_resolved,
                            resolved_target_ws,
                            overwrite_non_empty=False,
                            read_only_source=parent_is_external,
                        )
                        if not provisioned:
                            remove_provisioned_workspace(resolved_target_ws)
                            raise ToolError(
                                f"Failed to provision workspace `{resolved_target_ws}` from "
                                f"parent `#{primary_parent_id_resolved}`."
                            )
                        if resolve_git_head(resolved_target_ws) is None:
                            ensure_git_repo_initialized(resolved_target_ws)
                        return (not primary_had_live_dir), None

                    restored_reclaimed_parent, merge_result = await asyncio.to_thread(
                        _provision_child_workspace
                    )

                self.workflow.exploration_pool.update(eid, code_workspace_path=str(target_ws))

                if should_queue:
                    committed_item = self.workflow.exploration_pool.get(eid)
                    queue_updates: dict[str, Any] = {}
                    _, matches_verified = await self._prepare_experiment_queue_updates(
                        committed_item,
                        queue_updates,
                        spec_md=committed_item.experiment_spec,
                        evaluation_mode="full",
                    )
                    self._enqueue_prepared_experiment(
                        eid,
                        item=committed_item,
                        updates=queue_updates,
                        matches_verified=matches_verified,
                        evaluation_mode="full",
                        return_step=ExplorerStep.WORK,
                    )
            except BaseException:
                self.step_next_state = None
                slot.experiment_return_step = None
                with suppress(OSError, ValueError):
                    self.workflow.exploration_pool.delete_orphan_item(eid)
                if (
                    created_workspace_dir
                    and target_ws is not None
                    and inside_directory(target_ws, self.workflow.workspaces_directory)
                ):
                    with suppress(OSError, subprocess.SubprocessError):
                        if git_store.exists():
                            await asyncio.to_thread(git_store.remove_worktree, target_ws)
                        else:
                            remove_provisioned_workspace(target_ws)
                raise

        study_started_at, prenode_work_s = self.workflow.explorers.consume_slot_prenode_timing(slot)
        timing_updates: dict[str, Any] = {}
        if study_started_at is not None:
            timing_updates["study_started_at_seconds"] = study_started_at
        if prenode_work_s > 0:
            timing_updates["active_work_seconds"] = round(prenode_work_s, 3)
        if timing_updates:
            self.workflow.exploration_pool.update(eid, timing_updates)
        self.workflow.flush_explorer_prenode_usage(
            self.workgroup.workgroup_name,
            self.agent_name,
            eid,
        )

        slot.active_item_id = eid
        slot.turn_saw_baseline = True
        opened_from_study = slot.state == ExplorerStep.STUDY
        if opened_from_study:
            self.workflow.checkpoint.study_rounds += 1
        consumed_direction = False
        if (
            slot.suggested_direction
            and slot.suggested_direction in self.workflow.checkpoint.requested_directions
        ):
            self.workflow.checkpoint.requested_directions.remove(slot.suggested_direction)
            consumed_direction = True
        merge_status: str | None = None
        if (
            merge_result is not None
            and (merge_result.merged_refs or not merge_result.merged_cleanly)
            and len(ordered_parent_ids) > 1
        ):
            base_pid = ordered_parent_ids[0]
            if merge_result.merged_cleanly:
                merged_labels = ", ".join(
                    f"#{pid}" for pid in ordered_parent_ids[1 : 1 + len(merge_result.merged_refs)]
                )
                merge_status = f"Base #{base_pid} checked out and merged {merged_labels} cleanly."
            else:
                clean_count = len(merge_result.merged_refs)
                clean_labels = ", ".join(
                    f"#{pid}" for pid in ordered_parent_ids[1 : 1 + clean_count]
                )
                conflict_pid = (
                    ordered_parent_ids[1 + clean_count]
                    if 1 + clean_count < len(ordered_parent_ids)
                    else ordered_parent_ids[-1]
                )
                conflicts_list = list(merge_result.conflict_files)
                prefix = (
                    f"Base #{base_pid} merged {clean_labels} cleanly, then hit conflicts merging "
                    f"#{conflict_pid}"
                    if clean_labels
                    else f"Base #{base_pid} merged #{conflict_pid} with conflicts"
                )
                merge_status = (
                    f"{prefix} in {conflicts_list} — resolve conflicts, adapt compatibility, "
                    "and keep building."
                )
        slot.suggested_direction = None
        slot.feedback = merge_status if (merge_result and not merge_result.merged_cleanly) else None

        recent_siblings: list[str] = []
        if not is_baseline:
            target_parent_set = set(parents)
            for peer_it in reversed(self.workflow.exploration_pool.list()):
                peer_id = (peer_it.exploration_id or "").strip()
                if not peer_id or peer_id == eid or peer_it.status == "rejected":
                    continue
                peer_parent_set = {
                    p.strip().lstrip("#")
                    for p in peer_it.parent_exploration_ids
                    if isinstance(p, str) and p.strip().lstrip("#")
                }
                if peer_parent_set != target_parent_set:
                    continue
                opened_during_study = (
                    study_started_at is not None
                    and peer_it.started_at_seconds is not None
                    and float(peer_it.started_at_seconds) >= float(study_started_at)
                )
                if peer_it.status in ACTIVE_EXPLORATION_STATUSES or opened_during_study:
                    owner = peer_it.explorer_name or "peer"
                    recent_siblings.append(
                        f"#{peer_id} ({peer_it.status}, by {owner}): {peer_it.name}"
                    )
                    if len(recent_siblings) >= 6:
                        break

        if should_queue:
            if consumed_direction or opened_from_study:
                self.workflow.save_checkpoint()
            self.workflow.explorers.wake_all()
            out_queued: dict[str, object] = {
                "exploration_id": eid,
                "provisioned_from_parent_id": chosen_parent,
                "code_workspace_path": str(target_ws),
                "queued_for_experiment": True,
                "next_step": str(ExplorerStep.AWAIT_EXPERIMENT),
            }
            if restored_reclaimed_parent:
                out_queued["restored_reclaimed_parent_workspace"] = True
            if merge_status:
                out_queued["git_merge_status"] = merge_status
            if merge_result is not None and merge_result.conflict_files:
                out_queued["git_merge_conflicts"] = list(merge_result.conflict_files)
            if recent_siblings:
                out_queued["recent_siblings"] = recent_siblings
            return out_queued

        self.step_next_state = ExplorerStep.WORK
        if consumed_direction or opened_from_study:
            self.workflow.save_checkpoint()
        self.workflow.explorers.wake_all()
        out_work: dict[str, object] = {
            "exploration_id": eid,
            "provisioned_from_parent_id": chosen_parent,
            "code_workspace_path": str(target_ws),
            "next_step": str(ExplorerStep.WORK),
        }
        if restored_reclaimed_parent:
            out_work["restored_reclaimed_parent_workspace"] = True
        if merge_status:
            out_work["git_merge_status"] = merge_status
        if merge_result is not None and merge_result.conflict_files:
            out_work["git_merge_conflicts"] = list(merge_result.conflict_files)
        if recent_siblings:
            out_work["recent_siblings"] = recent_siblings
        return out_work

    # ------------------------------------------------------------------
    # Step 3: WORK, evaluation, and blind check
    # ------------------------------------------------------------------

    async def submit_experiment(
        self,
        *,
        evaluation_mode: EvaluationMode = "full",
        experiment_spec: str | None = None,
        expected_duration_seconds: int | None = None,
        target_metrics: list[MetricTarget] | None = None,
        probe_command: str | None = None,
        probe_summary: str | None = None,
        parent_exploration_ids: list[str] | None = None,
        causal_notes: str | None = None,
        external_refs: list[str] | None = None,
        knowledge_refs: list[str] | None = None,
        reusable_contributions: list[str] | None = None,
    ) -> dict[str, object]:
        """Queue your active node `#N` to `Experimenter` and enter `$0` wait in `AWAIT_EXPERIMENT`."""
        async with self._claim_step_exit("submit_experiment"):
            return await self._execute_submit_experiment(
                evaluation_mode=evaluation_mode,
                experiment_spec=experiment_spec,
                expected_duration_seconds=expected_duration_seconds,
                target_metrics=target_metrics,
                probe_command=probe_command,
                probe_summary=probe_summary,
                parent_exploration_ids=parent_exploration_ids,
                causal_notes=causal_notes,
                external_refs=external_refs,
                knowledge_refs=knowledge_refs,
                reusable_contributions=reusable_contributions,
            )

    async def _execute_submit_experiment(
        self,
        *,
        evaluation_mode: EvaluationMode,
        experiment_spec: str | None,
        expected_duration_seconds: int | None,
        target_metrics: list[MetricTarget] | None,
        probe_command: str | None,
        probe_summary: str | None,
        parent_exploration_ids: list[str] | None,
        causal_notes: str | None,
        external_refs: list[str] | None,
        knowledge_refs: list[str] | None,
        reusable_contributions: list[str] | None,
    ) -> dict[str, object]:
        if not self.workflow.has_team_experimenter():
            raise ToolError(
                "No `Experimenter` is configured on this team; evaluate locally and call `submit_for_check`."
            )
        slot = self.bound_slot
        if slot is None or slot.active_item_id is None:
            raise ToolError("No active exploration node is bound to this slot.")
        eid = slot.active_item_id.strip().lstrip("#")
        try:
            item = self.workflow.exploration_pool.get(eid)
        except FileNotFoundError as error:
            raise ToolError(str(error)) from error
        if item.status != "exploring":
            raise ToolError(
                f"Exploration `#{eid}` has status `{item.status}`; only `exploring` nodes can be submitted for experiment."
            )
        spec_md = (
            (experiment_spec.strip() or None)
            if experiment_spec is not None
            else item.experiment_spec
        )
        updates = await self._build_work_updates(
            eid,
            item,
            expected_duration_seconds=expected_duration_seconds,
            experiment_spec=spec_md,
            target_metrics=target_metrics,
            probe_command=probe_command,
            probe_summary=probe_summary,
            parent_exploration_ids=parent_exploration_ids,
            causal_notes=causal_notes,
            external_refs=external_refs,
            knowledge_refs=knowledge_refs,
            reusable_contributions=reusable_contributions,
        )
        item_preview, matches_verified = await self._prepare_experiment_queue_updates(
            item,
            updates,
            spec_md=spec_md,
            evaluation_mode=evaluation_mode,
        )

        if (
            parent_exploration_ids is not None
            and eid != BASELINE_ID
            and item_preview.parent_exploration_ids
        ):
            pool_items_now = self.workflow.exploration_pool.list()
            items_by_id = {
                item_id: existing
                for existing in pool_items_now
                if (item_id := (existing.exploration_id or "").strip())
            }
            was_merge = is_multi_parent_synthesis(item.parent_exploration_ids, items_by_id)
            new_parents = item_preview.parent_exploration_ids
            if is_multi_parent_synthesis(new_parents, items_by_id) and (
                not was_merge or set(new_parents) != set(item.parent_exploration_ids)
            ):
                self._enforce_synthesis_cadence_guard(
                    new_parents,
                    pool_items=pool_items_now,
                    items_by_id=items_by_id,
                    exclude_exploration_id=eid,
                    check_cadence_limits=not was_merge,
                )

        try:
            latest_item = self.workflow.exploration_pool.get(eid)
        except FileNotFoundError as error:
            raise ToolError(str(error)) from error
        if latest_item.status in SETTLED_EXPLORATION_STATUSES:
            raise ToolError(
                f"Exploration `#{eid}` became `{latest_item.status}` while preparing submission; "
                "cannot queue a settled node for experiment."
            )
        if latest_item.status != "exploring":
            raise ToolError(
                f"Exploration `#{eid}` has status `{latest_item.status}`; only `exploring` nodes "
                "can be submitted for experiment."
            )

        self._enqueue_prepared_experiment(
            eid,
            item=latest_item,
            updates=updates,
            matches_verified=matches_verified,
            evaluation_mode=evaluation_mode,
            return_step=slot.state,
        )
        return {
            "exploration_id": eid,
            "status": "queued_for_experiment",
            "evaluation_mode": evaluation_mode,
            "next_step": str(ExplorerStep.AWAIT_EXPERIMENT),
        }

    async def _prepare_experiment_queue_updates(
        self,
        item: ExplorationItem,
        updates: dict[str, Any],
        *,
        spec_md: str | None,
        evaluation_mode: EvaluationMode,
    ) -> tuple[ExplorationItem, bool]:
        """Run shared workspace git-hygiene, fingerprinting, and submission validation before queueing."""
        if item.code_workspace_path and Path(item.code_workspace_path).is_dir():
            await asyncio.to_thread(
                ensure_pool_item_workspace_git_metadata,
                self.workflow.exploration_pool,
                item,
            )
            current_fp = await asyncio.to_thread(
                compute_workspace_fingerprint,
                Path(item.code_workspace_path),
            )
            updates["submitted_workspace_fingerprint"] = current_fp
            updates["eval_start_fingerprint"] = current_fp
            if (
                item.verified_workspace_fingerprint
                and current_fp == item.verified_workspace_fingerprint
            ):
                updates["verified_workspace_fingerprint"] = current_fp
            elif item.verified_workspace_fingerprint is not None:
                updates["verified_workspace_fingerprint"] = None
        current_fp_val = updates.get("submitted_workspace_fingerprint")
        matches_clean_diagnostic = bool(
            item.experiment_results
            and any(
                r.kind == "diagnostic"
                and not r.workspace_drifted
                and (not r.checks or all(r.checks.values()))
                and (
                    (
                        current_fp_val is not None
                        and (
                            r.workspace_fingerprint == current_fp_val
                            or (
                                r.workspace_fingerprint is None
                                and item.eval_start_fingerprint == current_fp_val
                            )
                        )
                    )
                    if item.code_workspace_path
                    else True
                )
                for r in item.experiment_results
            )
        )
        matches_verified = bool(
            (
                item.verified_workspace_fingerprint
                and (
                    current_fp_val == item.verified_workspace_fingerprint
                    if item.code_workspace_path
                    else True
                )
            )
            or matches_clean_diagnostic
        )
        item_preview = item.model_copy(
            update={k: v for k, v in updates.items() if k in ExplorationItem.model_fields}
        )
        try:
            self.workflow.validate_exploration_submission(
                item_preview,
                record_markdown=record_markdown(item_preview),
                experiment_spec=spec_md,
                evaluation_mode=evaluation_mode,
            )
        except ValueError as error:
            raise ToolError(str(error)) from error
        return item_preview, matches_verified

    def _enqueue_prepared_experiment(
        self,
        eid: str,
        *,
        item: ExplorationItem,
        updates: dict[str, Any],
        matches_verified: bool,
        evaluation_mode: EvaluationMode,
        return_step: ExplorerStep,
    ) -> None:
        """Archive or reset prior unarchived rounds, persist `queued_for_experiment`, and enqueue `#eid`."""
        slot = self.bound_slot
        assert slot is not None
        has_unarchived = bool(
            item.status == "exploring"
            and not item.cleanup_pending
            and (item.experiment_result is not None or item.measurements or item.experiment_results)
        )
        has_verified_screen = bool(
            has_unarchived
            and matches_verified
            and (
                any(m.status != "failed" and m.value is not None for m in item.measurements)
                or any(
                    not r.workspace_drifted and (not r.checks or all(r.checks.values()))
                    for r in item.experiment_results
                )
            )
        )
        archive_mode: Literal["retry", "advance"] | None = (
            ("advance" if has_verified_screen else "retry") if has_unarchived else None
        )
        try:
            self.workflow.exploration_pool.enqueue_experiment_item(
                eid,
                requested_label=(evaluation_mode or "").strip(),
                min_run_seq=self.workflow.experiments.existing_disk_run_seq(eid),
                updates=updates,
                reset_experiment=archive_mode,
            )
        except DOMAIN_TOOL_ERRORS as error:
            raise ToolError(str(error)) from error
        slot.experiment_return_step = return_step
        slot.feedback = None
        self.step_next_state = ExplorerStep.AWAIT_EXPERIMENT
        self.workflow.experiments.notify_experiment_enqueued(eid)

    async def submit_for_check(
        self,
        summary: str = "",
        *,
        causal_notes: str = "",
        probe_command: str | None = None,
        probe_summary: str | None = None,
        external_refs: list[str] | None = None,
        knowledge_refs: list[str] | None = None,
        reusable_contributions: list[str] | None = None,
        for_retirement: bool = False,
    ) -> dict[str, object]:
        """Submit your active node `#N` to independent `BLIND_CHECK` for `mature`, `reference`, `retire`, or `revise`."""
        async with self._claim_step_exit("submit_for_check"):
            return await self._execute_submit_for_check(
                summary=summary,
                causal_notes=causal_notes,
                probe_command=probe_command,
                probe_summary=probe_summary,
                external_refs=external_refs,
                knowledge_refs=knowledge_refs,
                reusable_contributions=reusable_contributions,
                for_retirement=for_retirement,
            )

    async def _execute_submit_for_check(
        self,
        *,
        summary: str,
        causal_notes: str,
        probe_command: str | None,
        probe_summary: str | None,
        external_refs: list[str] | None,
        knowledge_refs: list[str] | None,
        reusable_contributions: list[str] | None,
        for_retirement: bool = False,
    ) -> dict[str, object]:
        slot = self.bound_slot
        if slot is None or slot.active_item_id is None:
            raise ToolError("No active exploration node is bound to this slot.")
        eid = slot.active_item_id.strip().lstrip("#")
        try:
            item = self.workflow.exploration_pool.get(eid)
        except FileNotFoundError as error:
            raise ToolError(str(error)) from error
        if item.status != "exploring":
            raise ToolError(
                f"Exploration `#{eid}` has status `{item.status}`; only `exploring` nodes can be submitted for check."
            )
        cleaned_summary = summary.strip()
        clean_reusable = (
            tuple(" ".join(entry.split()) for entry in reusable_contributions if str(entry).strip())
            if reusable_contributions is not None
            else None
        )

        updates: dict[str, Any] = {}
        if cleaned_summary:
            updates["analysis_summary"] = cleaned_summary
        if causal_notes.strip():
            clean_causal = causal_notes.strip()
            if item.causal_notes and clean_causal not in item.causal_notes:
                updates["causal_notes"] = f"{item.causal_notes}\n\n{clean_causal}"
            else:
                updates["causal_notes"] = clean_causal
        if probe_command is not None:
            updates["probe_command"] = probe_command.strip()
        if probe_summary is not None:
            updates["probe_summary"] = probe_summary.strip()
        if external_refs is not None:
            updates["external_refs"] = list(
                dict.fromkeys([*item.external_refs, *_normalize_external_refs(external_refs)])
            )
        if knowledge_refs is not None:
            updates["knowledge_refs"] = list(
                dict.fromkeys(
                    [
                        *item.knowledge_refs,
                        *(" ".join(r.split()) for r in knowledge_refs if str(r).strip()),
                    ]
                )
            )
        ws_path: Path | None = (
            Path(item.code_workspace_path).resolve()
            if item.code_workspace_path and Path(item.code_workspace_path).is_dir()
            else None
        )
        live_fp: str | None = None
        if ws_path is not None:
            if not for_retirement:
                parent_commit: str | None = None
                if item.provisioned_from_parent_id:
                    with suppress(FileNotFoundError):
                        p_item = self.workflow.exploration_pool.get(item.provisioned_from_parent_id)
                        if p_item.code_workspace_path and Path(p_item.code_workspace_path).is_dir():
                            parent_commit = await asyncio.to_thread(
                                resolve_git_head,
                                Path(p_item.code_workspace_path),
                            )
                infra_refs = await asyncio.to_thread(
                    _find_runtime_infra_references,
                    ws_path,
                    parent_commit=parent_commit,
                )
                if infra_refs:
                    refs_txt = "; ".join(infra_refs)
                    raise ToolError(
                        f"Candidate deliverable in `workspaces/{eid}/` must stay 100% "
                        "self-contained and must not import or reference `runtime/infra/`. "
                        "Copy any needed helper code directly into your candidate workspace "
                        f"instead. Found reference(s): {refs_txt}"
                    )
            await asyncio.to_thread(
                ensure_pool_item_workspace_git_metadata,
                self.workflow.exploration_pool,
                item,
            )
            live_fp = await asyncio.to_thread(
                compute_workspace_fingerprint,
                ws_path,
            )

        has_recorded_eval = bool(
            item.measurements or item.experiment_results or item.verified_workspace_fingerprint
        )
        if not has_recorded_eval:
            if item.eval_start_fingerprint is not None:
                updates["eval_start_fingerprint"] = None
            if live_fp is not None:
                updates["submitted_workspace_fingerprint"] = live_fp

        # Pre-check against the UNMODIFIED recorded fingerprints/drift state whenever real
        # measurements/results exist so `submit_for_check` never masks a recorded drift fact.
        preview_item = item.model_copy(
            update={k: v for k, v in updates.items() if k in ExplorationItem.model_fields}
        )
        try:
            await asyncio.to_thread(
                self.workflow.validate_conclusion_submission,
                preview_item,
                analysis_summary=cleaned_summary,
                conclusion_markdown=record_markdown(preview_item),
                allow_drifted_retirement=for_retirement,
            )
        except ValueError as error:
            raise ToolError(str(error)) from error

        if live_fp is not None and item.submitted_workspace_fingerprint is None:
            updates["submitted_workspace_fingerprint"] = live_fp

        try:
            latest_item = self.workflow.exploration_pool.get(eid)
        except FileNotFoundError as error:
            raise ToolError(str(error)) from error
        if latest_item.status in SETTLED_EXPLORATION_STATUSES:
            raise ToolError(
                f"Exploration `#{eid}` became `{latest_item.status}` while preparing submission; "
                "cannot submit a settled node for blind check."
            )
        if latest_item.status != "exploring":
            raise ToolError(
                f"Exploration `#{eid}` has status `{latest_item.status}`; only `exploring` nodes "
                "can be submitted for check."
            )

        git_store = SessionGitStore(self.workflow.session_directory)

        # Strict 5-condition $0 / <50ms host fast-retire:
        # 1) non-#0, 2) for_retirement=True, 3) empty reusable_contributions,
        # 4) exact 0-byte tree diff vs immutable parent ref in SessionGitStore,
        # 5) zero passing canonical measurements or results on the node.
        no_reusable = not clean_reusable and (
            reusable_contributions is not None or not latest_item.reusable_contributions
        )
        no_passing_canonical = not any(
            m.status == "valid" and m.value is not None for m in latest_item.measurements
        ) and not any(
            r.kind == "canonical"
            and not r.workspace_drifted
            and (not r.checks or all(r.checks.values()))
            for r in latest_item.experiment_results
        )
        if eid != BASELINE_ID and for_retirement and no_reusable and no_passing_canonical:
            fast_parent_ref: str | None = None
            if git_store.exists():
                if latest_item.provisioned_from_parent_id:
                    cand_ref = git_store.node_ref(latest_item.provisioned_from_parent_id)
                    if git_store.resolve_ref(cand_ref) is not None:
                        fast_parent_ref = cand_ref
                    elif latest_item.provisioned_from_parent_id == BASELINE_ID:
                        pend_base = git_store.pending_ref(BASELINE_ID)
                        if git_store.resolve_ref(pend_base) is not None:
                            fast_parent_ref = pend_base
                elif len(latest_item.parent_exploration_ids) == 1:
                    cand_ref = git_store.node_ref(latest_item.parent_exploration_ids[0])
                    if git_store.resolve_ref(cand_ref) is not None:
                        fast_parent_ref = cand_ref
                elif not latest_item.parent_exploration_ids:
                    if git_store.resolve_ref(git_store.START_REF) is not None:
                        fast_parent_ref = git_store.START_REF
            if (
                ws_path is not None
                and fast_parent_ref is not None
                and await asyncio.to_thread(git_store.is_exact_zero_diff, ws_path, fast_parent_ref)
            ):
                fast_reason = (
                    cleaned_summary
                    or "Retired at zero code diff with no reusable contributions or passing canonical results."
                )
                updates.update(
                    {
                        "status": "retired",
                        "reusable_contributions": [],
                        "branch_stop_reason": fast_reason,
                        "checker_conclusion": f"Host fast-retired (zero code diff): {fast_reason}",
                        "checker_name": "host/fast-retire",
                    }
                )
                try:
                    self.workflow.exploration_pool.update(eid, updates)
                except DOMAIN_TOOL_ERRORS as error:
                    raise ToolError(str(error)) from error
                await self.workflow.checker_sidecar.cancel_spot_check_for_nodes((eid,))
                self.workflow.experiments.remove_from_queue(eid)
                if inside_directory(ws_path, self.workflow.workspaces_directory):
                    await asyncio.to_thread(git_store.remove_worktree, ws_path)
                with suppress(OSError, ValueError, subprocess.SubprocessError):
                    await asyncio.to_thread(git_store.delete_ref, git_store.pending_ref(eid))
                reset_step = self.workflow.explorers.default_reset_origin()
                slot.active_item_id = None
                slot.pending_check = None
                slot.experiment_return_step = None
                slot.consecutive_local_isolations = 0
                slot.state = reset_step
                slot.feedback = f"Node #{eid} fast-retired (zero code diff): {fast_reason}"
                self.step_next_state = reset_step
                self.workflow.notify_knowledge_curation_progress()
                self.workflow.request_report_refresh()
                self.workflow.save_checkpoint()
                self.workflow.explorers.wake_all()
                return {
                    "exploration_id": eid,
                    "status": "retired",
                    "fast_retired": True,
                    "next_step": str(reset_step),
                }

        # Freeze candidate snapshot into `refs/forersi/pending/<id>` for isolated BLIND_CHECK review.
        if ws_path is not None and git_store.exists():
            with suppress(OSError, ValueError, subprocess.SubprocessError):
                await asyncio.to_thread(
                    git_store.commit_node_ref,
                    ws_path,
                    git_store.pending_ref(eid),
                    session_store_parent_refs(git_store, latest_item),
                    f"ForeRSI pending #{eid}: {latest_item.name or 'submission'}",
                )

        updates["status"] = "pending_confirmation"
        try:
            self.workflow.exploration_pool.update(eid, updates)
        except DOMAIN_TOOL_ERRORS as error:
            raise ToolError(str(error)) from error

        slot.pending_check = PendingCheckSubmission(
            exploration_id=eid,
            summary=cleaned_summary,
            reusable_contributions=clean_reusable,
            submission_token=uuid4().hex[:16],
        )
        slot.feedback = None
        self.step_next_state = ExplorerStep.BLIND_CHECK
        self.workflow.save_checkpoint()
        return {
            "exploration_id": eid,
            "next_step": str(ExplorerStep.BLIND_CHECK),
        }

    # ------------------------------------------------------------------
    # Internal validation helpers
    # ------------------------------------------------------------------

    async def _build_work_updates(
        self,
        eid: str,
        item: ExplorationItem,
        *,
        expected_duration_seconds: int | None,
        experiment_spec: str | None,
        target_metrics: list[MetricTarget] | None,
        probe_command: str | None,
        probe_summary: str | None,
        parent_exploration_ids: list[str] | None,
        causal_notes: str | None,
        external_refs: list[str] | None,
        knowledge_refs: list[str] | None,
        reusable_contributions: list[str] | None,
    ) -> dict[str, Any]:
        updates: dict[str, Any] = {}
        if expected_duration_seconds is not None and int(expected_duration_seconds) > 0:
            updates["expected_duration_seconds"] = int(expected_duration_seconds)
        if experiment_spec is not None:
            updates["experiment_spec"] = experiment_spec
        if target_metrics is not None:
            updates["target_metrics"] = target_metrics
        if probe_command is not None:
            updates["probe_command"] = probe_command.strip()
        if probe_summary is not None:
            updates["probe_summary"] = probe_summary.strip()
        if causal_notes is not None and causal_notes.strip():
            updates["causal_notes"] = causal_notes.strip()
        if external_refs is not None:
            updates["external_refs"] = list(
                dict.fromkeys([*item.external_refs, *_normalize_external_refs(external_refs)])
            )
        if knowledge_refs is not None:
            updates["knowledge_refs"] = list(
                dict.fromkeys(
                    [
                        *item.knowledge_refs,
                        *(" ".join(r.split()) for r in knowledge_refs if str(r).strip()),
                    ]
                )
            )
        if reusable_contributions is not None:
            updates["reusable_contributions"] = [
                " ".join(e.split()) for e in reusable_contributions if str(e).strip()
            ]
        if parent_exploration_ids is not None:
            if eid == BASELINE_ID:
                if parent_exploration_ids:
                    raise ToolError(
                        "Baseline `#0` has no parents; pass `parent_exploration_ids=[]`."
                    )
            else:
                if (
                    item.status in SETTLED_EXPLORATION_STATUSES
                    or item.status == "pending_confirmation"
                ):
                    raise ToolError(
                        f"Parents of `#{eid}` cannot be updated while `status={item.status!r}`."
                    )
                cleaned_raw = [
                    cleaned
                    for raw in parent_exploration_ids
                    if isinstance(raw, str) and (cleaned := raw.strip().lstrip("#"))
                ]
                if eid in cleaned_raw:
                    raise ToolError(f"Exploration `#{eid}` cannot list itself as a parent.")
                if len(parent_exploration_ids) == 0:
                    updated_parents: list[str] = []
                    chosen_primary: str | None = None
                else:
                    try:
                        updated_parents, chosen_primary = validate_and_select_parent_anchors(
                            self.workflow.exploration_pool,
                            parent_exploration_ids,
                        )
                    except ValueError as error:
                        raise ToolError(str(error)) from error
                if eid in updated_parents:
                    raise ToolError(f"Exploration `#{eid}` cannot list itself as a parent.")
                old_parents = {
                    p.strip().lstrip("#") for p in item.parent_exploration_ids if p and p.strip()
                }
                new_parents = set(updated_parents)
                is_disjoint_pivot = (
                    bool(old_parents)
                    and (old_parents != new_parents)
                    and not (old_parents & new_parents)
                )
                if is_disjoint_pivot:
                    raise ToolError(
                        f"Pivoting node `#{eid}` from parents {sorted(old_parents)} to "
                        f"disjoint parents {updated_parents} requires updating its title and "
                        "expectations first; call "
                        "`set_parents(parent_exploration_ids=..., name=..., description=..., "
                        "expected_outcome=...)` before `submit_experiment`."
                    )
                self._apply_parent_metadata_updates(
                    updates,
                    item=item,
                    parents=updated_parents,
                    chosen_primary=chosen_primary,
                )
        return updates

    def _enforce_synthesis_cadence_guard(
        self,
        parents: Sequence[str],
        *,
        pool_items: Sequence[ExplorationItem],
        items_by_id: Mapping[str, ExplorationItem],
        exclude_exploration_id: str | None = None,
        check_cadence_limits: bool = True,
    ) -> None:
        excluded_ids: set[str] = set()
        if exclude_exploration_id:
            excluded_ids.add(exclude_exploration_id.strip().lstrip("#"))
        filtered = [
            it for it in pool_items if (it.exploration_id or "").strip() not in excluded_ids
        ]
        cand_set = set(parents)
        for existing in filtered:
            ex_id = (existing.exploration_id or "").strip()
            if (
                not ex_id
                or ex_id == BASELINE_ID
                or existing.status not in ACTIVE_EXPLORATION_STATUSES
            ):
                continue
            ex_parents = tuple(
                dict.fromkeys(
                    clean_p
                    for raw_p in existing.parent_exploration_ids
                    if isinstance(raw_p, str) and (clean_p := raw_p.strip().lstrip("#"))
                )
            )
            if is_multi_parent_synthesis(ex_parents, items_by_id) and cand_set <= set(ex_parents):
                raise ToolError(
                    f"Multi-parent synthesis is already covered by `#{ex_id}` (`{existing.status}`). "
                    f"{_SINGLE_ANCHOR_BRANCH_GUIDANCE}"
                )
        if not check_cadence_limits:
            return
        policy = self.workflow.effective_exploration_policy()
        cadence = summarize_synthesis_cadence(
            filtered,
            max_inflight_merges=policy.max_inflight_syntheses,
            min_non_merge_spacing=policy.min_non_merge_nodes_between_syntheses,
        )
        if policy.max_inflight_syntheses == 0:
            raise ToolError(
                f"Multi-parent synthesis is currently paused (`max_inflight_syntheses=0`). {_SINGLE_ANCHOR_BRANCH_GUIDANCE}"
            )
        if cadence.active_merge_count >= policy.max_inflight_syntheses:
            raise ToolError(
                f"Synthesis cap reached ({cadence.active_merge_count}/{policy.max_inflight_syntheses}). "
                f"{_SINGLE_ANCHOR_BRANCH_GUIDANCE}"
            )
        if (
            policy.min_non_merge_nodes_between_syntheses > 0
            and cadence.last_merge_id is not None
            and cadence.non_merge_nodes_since_last_merge
            < policy.min_non_merge_nodes_between_syntheses
        ):
            raise ToolError(
                f"Synthesis spacing requires {policy.min_non_merge_nodes_between_syntheses} non-merge "
                f"nodes since `#{cadence.last_merge_id}` (have {cadence.non_merge_nodes_since_last_merge}). "
                f"{_SINGLE_ANCHOR_BRANCH_GUIDANCE}"
            )


class ExperimenterAgent(BaseAgent):
    """Evaluation environment, experiment execution, and objective result reporting owner."""

    role_name = "Experimenter"
    activity_kind = "measuring"
    enables_knowledge_search = True

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: TaskDefaultWorkflow,
    ) -> None:
        self.workflow = workflow
        self.made_progress_in_turn: bool = False
        self._turn_candidate_ids: list[str] = []
        self._turn_fallback_candidate_ids: tuple[str, ...] = ()

        tools = [
            register_agent_tool(self.complete_environment_study),
            register_agent_tool(self.list_experiment_queue),
            register_agent_tool(self.claim_experiment),
            register_agent_tool(self.submit_result),
            register_agent_tool(self.schedule_checkin),
            register_agent_tool(self.return_experiment),
        ]
        super().__init__(agent_name, workgroup, agent_config, workflow=workflow, tools=tools)
        self.refresh_system_prompt()

    def reset_turn_tracking(self, fallback_candidate_ids: Sequence[str] = ()) -> None:
        """Reset per-turn progress flags and candidate usage attribution before a turn."""
        self.made_progress_in_turn = False
        self._turn_candidate_ids.clear()
        self._turn_fallback_candidate_ids = tuple(
            dict.fromkeys(
                clean for raw in fallback_candidate_ids if (clean := str(raw).strip().lstrip("#"))
            )
        )

    def extra_accessible_directories(self) -> tuple[Path, ...]:
        """Grant `Experimenter` direct access to the isolated `private_eval` directory outside `<session>`."""
        private_dir = self.workflow.experiments.private_eval_dir()
        return prune_covered_directories((*super().extra_accessible_directories(), private_dir))

    def _record_turn_candidate_id(self, candidate_id: str) -> None:
        clean = candidate_id.strip().lstrip("#")
        if clean and clean not in self._turn_candidate_ids:
            self._turn_candidate_ids.append(clean)

    def active_usage_node_ids(self) -> tuple[str, ...]:
        """Expose active candidate IDs for this seat (`claimed` while waiting; per-turn handled IDs while running)."""
        if self.state == AgentState.SLEEPING:
            return ()
        if self.state != AgentState.RUNNING:
            return self.workflow.experiments.claimed_candidate_ids_for_seat(self.agent_name)
        if self._turn_candidate_ids:
            return tuple(self._turn_candidate_ids)
        if self._turn_fallback_candidate_ids:
            return self._turn_fallback_candidate_ids
        if claimed := self.workflow.experiments.claimed_candidate_ids_for_seat(self.agent_name):
            return claimed
        return ()

    def has_inflight_external_wait(self) -> bool:
        """Return `True` when this seat has a self-scheduled background check-in timer."""
        return self.workflow.experiments.has_pending_checkin(self.agent_name)

    def handoff_state_lines(self) -> tuple[str, ...]:
        """Surface this seat's worker directory, peer dirs, check-in note, and queue on rotation."""
        driver = self.workflow.experiments
        worker_path = driver.worker_dir(self.agent_name)
        checkin_note = driver.checkin_note(self.agent_name)
        queued_ids = driver.queued_candidate_ids()
        queued_txt = ", ".join(f"`#{cid}`" for cid in queued_ids) if queued_ids else "none"
        lines = [
            f"- Experimenter `{self.agent_name}` working directory: `{worker_path}` "
            f"(queued candidates: {queued_txt})",
        ]
        if checkin_note:
            lines.append(f"- Active background check-in note: {checkin_note}")
        return tuple(lines)

    def on_inbox_message(self, *, sender: BaseAgent | None) -> None:
        """Wake `ExperimenterDriver` immediately when a peer or oversight message arrives."""
        _ = sender
        self.workflow.experiments.notify_queue()

    async def complete_environment_study(self, summary: str = "") -> dict[str, object]:
        """Mark initial evaluation environment ready in `runtime/eval/workers/<seat>/`."""
        self.require_tool_submission("complete_environment_study")
        worker_path = self.workflow.experiments.worker_dir(self.agent_name)
        self.workflow.experiments.env_ready = True
        self.workflow.experiments.notify_queue()
        self.workflow.explorers.wake_all()
        self.workflow.save_checkpoint()
        return {
            "env_ready": True,
            "worker_dir": str(worker_path),
            "summary": summary.strip(),
        }

    async def list_experiment_queue(self) -> dict[str, object]:
        """Return pending and active evaluation queue entries (`experiment_spec` commands are advisory)."""
        entries = await asyncio.to_thread(self.workflow.experiments.list_queue)
        return {
            "count": len(entries),
            "queue": entries,
            "worker_dir": str(self.workflow.experiments.worker_dir(self.agent_name)),
            "peers": self.workflow.experiments.peer_worker_dirs(self.agent_name),
        }

    async def claim_experiment(self, candidate_ids: list[str]) -> dict[str, object]:
        """Atomically claim queued `candidate_ids` before launching runs (skip any `already_claimed_by`)."""
        if not candidate_ids:
            raise ToolError("Pass at least one candidate ID to `claim_experiment`.")
        result = await asyncio.to_thread(
            self.workflow.experiments.claim_candidates,
            self.agent_name,
            candidate_ids,
        )
        claimed_raw = result.get("claimed")
        if isinstance(claimed_raw, list):
            for cid in claimed_raw:
                self._record_turn_candidate_id(str(cid))
        return result

    async def submit_result(
        self,
        result: ExperimentResultRecord | None = None,
        results: list[ExperimentResultRecord] | None = None,
        *,
        keep_queued: bool = False,
    ) -> dict[str, object]:
        """Submit single (`result`) or batch (`results`) objective measurements (`keep_queued=True` chains fast screen into full eval)."""
        self.require_tool_submission("submit_result")
        batch: list[ExperimentResultRecord] = []
        if result is not None:
            batch.append(result)
        if results:
            batch.extend(results)
        if not batch:
            raise ToolError("Pass `result={...}` or non-empty `results=[...]` to `submit_result`.")
        if any(entry.kind == "crashed" for entry in batch):
            raise ToolError(
                "`kind='crashed'` is reserved for host-recorded `return_experiment` failures; "
                "use `return_experiment` for crashed runs or submit `canonical`/`diagnostic`."
            )

        for entry in batch:
            self._record_turn_candidate_id(entry.candidate_id)

        try:
            settled, skipped_retired = await asyncio.to_thread(
                self.workflow.experiments.record_results,
                batch,
                experimenter_name=self.agent_name,
                experimenter_model=self.agent_runtime.agent_config.model,
                keep_queued=keep_queued,
            )
        except DOMAIN_TOOL_ERRORS as error:
            raise ToolError(str(error)) from error
        self.made_progress_in_turn = True
        response: dict[str, object] = {
            "submitted": len(settled),
            "keep_queued": keep_queued,
            "results": settled,
        }
        if skipped_retired:
            response["skipped_retired"] = skipped_retired
        return response

    async def schedule_checkin(
        self,
        wake_after_seconds: float,
        note: str = "",
        estimated_seconds_by_candidate: dict[str, int] | None = None,
        watch_pids: list[int] | None = None,
        watch_done_paths: list[str] | None = None,
    ) -> dict[str, object]:
        """Sleep at `$0` (`<= 0` sleeps until work arrives) with optional `watch_pids`/`watch_done_paths` wakeups and total-duration ETAs."""
        self.require_tool_submission("schedule_checkin")
        try:
            result = await asyncio.to_thread(
                self.workflow.experiments.schedule_checkin,
                self.agent_name,
                wake_after_seconds=wake_after_seconds,
                note=note,
                estimated_seconds_by_candidate=estimated_seconds_by_candidate,
                watch_pids=watch_pids,
                watch_done_paths=watch_done_paths,
            )
        except DOMAIN_TOOL_ERRORS as error:
            raise ToolError(str(error)) from error
        for cid in await asyncio.to_thread(
            self.workflow.experiments.claimed_candidate_ids_for_seat,
            self.agent_name,
        ):
            self._record_turn_candidate_id(cid)
        return result

    async def return_experiment(
        self,
        exploration_id: str,
        reason: str,
    ) -> dict[str, object]:
        """Return a crashing or unrunnable candidate (including greenfield `#0`) to its Explorer for fixing."""
        self.require_tool_submission("return_experiment")
        self._record_turn_candidate_id(exploration_id)
        try:
            outcome = await asyncio.to_thread(
                self.workflow.experiments.return_experiment,
                exploration_id,
                reason=reason,
                experimenter_name=self.agent_name,
            )
        except DOMAIN_TOOL_ERRORS as error:
            raise ToolError(str(error)) from error
        self.made_progress_in_turn = True
        return outcome


def persist_discovered_reference_landmarks(
    session_directory: Path,
    landmarks: Sequence[DiscoveredReferenceLandmark | ReferenceLandmark] | None,
    superseded_labels: Sequence[str] | None = None,
    *,
    no_external_benchmarks: bool | None = None,
) -> tuple[Path, int]:
    """Atomically merge and persist discovered landmarks via single-owner `write_discovered_landmarks`."""
    normalized: list[ReferenceLandmark | dict[str, object]] = [
        item if isinstance(item, ReferenceLandmark) else item.model_dump(mode="json")
        for item in (landmarks or ())
    ]
    target_path = write_discovered_landmarks(
        session_directory,
        normalized,
        tuple(superseded_labels or ()),
        no_external_benchmarks=no_external_benchmarks,
    )
    return target_path, len(read_reference_landmarks(session_directory))
