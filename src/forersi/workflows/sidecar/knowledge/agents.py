# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Shared `Knowledge` role agents, 5-tier output resolution, and `<1ms` snapshot-rollback blind review."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar

from loguru import logger
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from forersi.agent_runtimes.tool_mcp import register_agent_tool
from forersi.config import AgentConfig, WorkflowConfig
from forersi.utils.paths import prune_covered_directories
from forersi.utils.prompt_renderer import merge_prompts, render_prompt_from_dirs
from forersi.workflow_runtimes.base_agent import BaseAgent, ExpectedToolCalls
from forersi.workflow_runtimes.base_workflow import ReferenceSession
from forersi.workflow_runtimes.knowledge import (
    KnowledgeOutputScope,
    resolve_knowledge_output_target,
)
from forersi.workflow_runtimes.knowledge_store import (
    KNOWLEDGE_DIR_NAME,
    KnowledgeTurnDiff,
    diff_knowledge_snapshots,
    initialize_empty_knowledge_tree,
    knowledge_template_path,
    rebuild_knowledge_index,
    restore_knowledge_files,
    snapshot_knowledge_files,
    validate_knowledge_tree,
)
from forersi.workflow_runtimes.lead_checker_workflow import (
    LeadCheckerCheckpoint,
    LeadCheckerPoolWorkflow,
    steer_lead_member_tool,
    submit_lead_checker_task,
)
from forersi.workflow_runtimes.session_monitor import (
    collect_target_accessible_directories,
    resolve_monitored_session_target,
)
from forersi.workflow_runtimes.shared_docs import SharedDocs
from forersi.workflow_runtimes.subworkflows import (
    read_persisted_session_references,
    resolve_enclosing_parent_session_dir,
)
from forersi.workflow_runtimes.task_pool_workflow import (
    BaseCoordinatorAgent,
    SubmissionFileInput,
    TaskSubmissionInput,
    operator_intent_file_path,
    record_operator_intent,
    resume_pool_workflow,
    stop_pool_workflow,
)
from forersi.workflow_runtimes.turn_errors import AgentStepSubmissionError
from forersi.workflow_runtimes.types import RequiredText
from forersi.workflow_runtimes.workgroup import Workgroup
from forersi.workflow_runtimes.working_register import (
    append_working_register_reminder,
    should_replenish_full_principles,
)
from forersi.workflows.principles import resolve_principle_paths
from forersi.workflows.sidecar.checker.attach import AttachedCheckerSidecar
from forersi.workflows.sidecar.checker.checker import KnowledgeReviewMode, KnowledgeReviewSpec

if TYPE_CHECKING:
    from forersi.workflow_runtimes.task_pool_workflow import TaskPoolWorkflow

KNOWLEDGE_WORKGROUP_NAME = "knowledge"
KNOWLEDGE_OUTPUT_ENV_VAR = "FORERSI_KNOWLEDGE_OUTPUT"
_MAX_BLIND_REWORK_ROUNDS = 1
_EXPLICIT_PATH_DIRECTIVE_RE = re.compile(
    r"(?:output[ _-]?(?:dir|directory|path|target)|target[ _-]?knowledge[ _-]?(?:dir|path)|"
    r"write[ _-]?to|save[ _-]?to|输出(?:目录|路径)|目标(?:知识)?(?:目录|路径))\s*[:=]\s*`?([^\s`'\";,]+)`?",
    re.IGNORECASE,
)
_EXPLICIT_TIER_PATH_RE = re.compile(
    r"(?:^|[\s`'\"=])((?:~|\.|/[A-Za-z0-9_.-]+)?(?:/[A-Za-z0-9_.-]+)*/"
    r"(?:local/knowledge|\.config/forersi/knowledge|knowledge)/[a-z0-9][a-z0-9_-]*)/?(?:$|[\s`'\",;)])"
)

__all__ = [
    "KNOWLEDGE_OUTPUT_ENV_VAR",
    "KNOWLEDGE_WORKGROUP_NAME",
    "KnowledgeAgent",
    "KnowledgeCheckpointBase",
    "KnowledgeCoordinatorAgent",
    "KnowledgeTurnOutcome",
    "KnowledgeTurnSubmission",
    "KnowledgeWorkflowBase",
    "SurveyKnowledgeAgent",
    "SurveyScreeningSubmission",
]


class KnowledgeCheckpointBase(LeadCheckerCheckpoint):
    """Shared durable checkpoint fields for `live`, `distill`, and `survey` knowledge workflows."""

    model_config = ConfigDict(extra="ignore")

    knowledge_name: str | None = None
    target_session: str | None = None
    output_target_dir: str | None = None
    curation_turn_number: int = 0


class KnowledgeTurnSubmission(BaseModel):
    """Structured turn exit payload submitted via `submit_knowledge_turn`."""

    model_config = ConfigDict(extra="forbid")

    summary: RequiredText = Field(
        description=(
            "Concise factual summary of 9-section articles added, revised, merged, or deleted "
            "(or why zero durable cards warranted change), including exact experimental setup "
            "boundaries and any prior cards updated or removed due to primary counter-evidence."
        )
    )
    inspected_primary_paths: list[RequiredText] = Field(
        min_length=1,
        description=(
            "Primary on-disk evidence files inspected firsthand during this turn (raw `artifacts/`, "
            "workspace diffs/sources, transcripts, or unpacked papers and cloned repos in `cache/`)."
        ),
    )


class SurveyScreeningSubmission(BaseModel):
    """Structured Phase-1 screening exit payload submitted via `complete_survey_screening`."""

    model_config = ConfigDict(extra="forbid")

    topics: list[RequiredText] = Field(
        min_length=1,
        description="Concrete sub-topics selected for 9-section multi-source knowledge synthesis.",
    )
    cached_repos: list[RequiredText] = Field(
        default_factory=list,
        description="On-disk cloned repository directories under `cache/repos/` inspected firsthand.",
    )
    cached_literature: list[RequiredText] = Field(
        default_factory=list,
        description="On-disk unpacked full-text papers, manuals, or writeups under `cache/literature/`.",
    )
    credibility_and_probe_plan: RequiredText = Field(
        description=(
            "Two-layer credibility & migration feasibility assessment: baseline strength vs "
            "weak-baseline inflation, cross-source discrepancies resolved in code/Issues/PRs, "
            "and `<15s` local probes planned or executed for each card."
        ),
    )


class KnowledgeTurnOutcome(BaseModel):
    """Outcome of one `execute_knowledge_turn_with_review` cycle."""

    model_config = ConfigDict(extra="forbid", arbitrary_types_allowed=True)

    submission: KnowledgeTurnSubmission
    turn_diff: KnowledgeTurnDiff
    approved: bool
    checker_reason: str


# ------------------------------------------------------------------
# Entry `Coordinator` and `Knowledge` role agents
# ------------------------------------------------------------------


class KnowledgeCoordinatorAgent(BaseCoordinatorAgent):
    """Entry `Coordinator` for standalone `sidecar-knowledge-{live,distill,survey}` sessions."""

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: KnowledgeWorkflowBase[Any, Any],
    ) -> None:
        super().__init__(
            agent_name,
            workgroup,
            agent_config,
            workflow=workflow,
            coordinator_tools=(
                self.submit_task,
                self.steer_knowledge,
                self.resume_workflow,
                self.stop_workflow,
            ),
        )

    async def submit_task(
        self,
        task_submission: TaskSubmissionInput = None,
        submission_file: SubmissionFileInput = None,
        output_target: str | None = None,
        output_scope: KnowledgeOutputScope | None = None,
        *,
        workflow: KnowledgeWorkflowBase[Any, Any],
    ) -> dict[str, object]:
        """Publish or update the knowledge task declaration and optional 5-tier `output_target`."""
        if output_target is not None or output_scope is not None:
            raw_spec = (output_target or "").strip()
            if output_scope == "session" and not raw_spec:
                target_spec: str | None = "session"
            elif (
                output_scope in ("local", "project", "user")
                and raw_spec
                and ":" not in raw_spec
                and not raw_spec.startswith((".", "/", "~", "\\"))
            ):
                target_spec = f"{output_scope}:{raw_spec}"
            else:
                target_spec = raw_spec or None
            try:
                _, resolved_out = resolve_knowledge_output_target(
                    target_spec,
                    working_directory=workflow.repository_root_or_cwd(),
                    session_directory=workflow.session_directory,
                )
            except ValueError as error:
                raise ToolError(str(error)) from error
            workflow.checkpoint.output_target_dir = str(resolved_out)
            workflow.save_checkpoint()
        result = await submit_lead_checker_task(
            task_submission,
            submission_file,
            workflow=workflow,
            role_guidance="Allocate `Knowledge` quota >= 1 (blind verification reuses `Checker`).",
        )
        return {
            **result,
            "target_knowledge_dir": str(workflow.resolve_target_knowledge_dir()),
        }

    async def steer_knowledge(
        self,
        note: RequiredText,
        interpreted_intent: str | None = None,
        expanded_checks: list[str] | None = None,
        *,
        workflow: KnowledgeWorkflowBase[Any, Any],
    ) -> dict[str, str]:
        """Deliver an operator topic focus or boundary correction note to `Knowledge`."""
        return await steer_lead_member_tool(
            note,
            interpreted_intent=interpreted_intent,
            expanded_checks=expanded_checks,
            workflow=workflow,
        )

    async def resume_workflow(
        self,
        *,
        workflow: KnowledgeWorkflowBase[Any, Any],
    ) -> dict[str, int]:
        """Resume a paused knowledge session."""
        rev = await resume_pool_workflow(workflow)
        await workflow.activate_from_coordinator()
        workflow.notify_operator_interrupt()
        return {"resumed_revision_number": rev.revision_number}

    async def stop_workflow(
        self,
        reason: RequiredText,
        *,
        finish_task: bool = False,
        workflow: KnowledgeWorkflowBase[Any, Any],
    ) -> dict[str, object]:
        """Pause resumably (`finish_task=false`) or terminate (`finish_task=true`) this session."""
        return stop_pool_workflow(workflow, reason, finish_task=finish_task)


class KnowledgeAgent(BaseAgent):
    """Stateful `Knowledge` architect authoring and revising 9-section Markdown cards in place."""

    role_name = "Knowledge"
    curation_tools = ExpectedToolCalls(
        step="curate_knowledge",
        tools=frozenset({"submit_knowledge_turn"}),
    )

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: KnowledgeWorkflowBase[Any, Any],
        extra_tools: Sequence[Any] = (),
    ) -> None:
        self.workflow = workflow
        self.active_target_knowledge_dir: Path | None = None
        self.pending_turn_submission: KnowledgeTurnSubmission | None = None
        tools = [
            register_agent_tool(self.submit_knowledge_turn),
            *extra_tools,
        ]
        super().__init__(agent_name, workgroup, agent_config, workflow=workflow, tools=tools)
        self.refresh_system_prompt()

    def refresh_system_prompt(self) -> None:
        """Render `common/system.j2` + `knowledge/system.j2` for the active knowledge workflow."""
        target_dir = self.workflow.resolve_target_knowledge_dir()
        prompt = merge_prompts(
            [
                self.workflow.render_role_prompt("common/system.j2", {"role_name": self.role_name}),
                self.workflow.render_role_prompt(
                    "knowledge/system.j2",
                    {
                        "role_name": self.role_name,
                        "target_knowledge_dir": target_dir,
                        "article_template_path": knowledge_template_path(language="en"),
                        "article_zh_template_path": knowledge_template_path(language="zh"),
                    },
                ),
            ]
        )
        self.update_system_prompt(prompt)

    async def submit_knowledge_turn(
        self,
        summary: str,
        inspected_primary_paths: list[str],
    ) -> dict[str, object]:
        """Rebuild `index.md`, run `<3ms` 9-section + full-tree link validation, and submit turn."""
        self.require_tool_submission("submit_knowledge_turn")
        try:
            submission = KnowledgeTurnSubmission(
                summary=summary,
                inspected_primary_paths=inspected_primary_paths,
            )
        except ValidationError as error:
            raise ToolError(str(error)) from error

        for raw_path in submission.inspected_primary_paths:
            if not Path(raw_path).expanduser().exists():
                raise ToolError(
                    f"`inspected_primary_paths` entry `{raw_path}` does not exist on disk."
                )

        target_dir = self.active_target_knowledge_dir or self.workflow.resolve_target_knowledge_dir()
        if not target_dir.is_dir():
            await asyncio.to_thread(initialize_empty_knowledge_tree, target_dir)
        try:
            await asyncio.to_thread(rebuild_knowledge_index, target_dir)
            articles = await asyncio.to_thread(validate_knowledge_tree, target_dir)
        except ValueError as error:
            raise ToolError(
                f"9-section knowledge validation failed in `{target_dir}`: {error}. "
                "Fix the file or broken relative link directly in place with your native tools "
                "and call `submit_knowledge_turn` again."
            ) from error

        self.pending_turn_submission = submission
        return {
            "recorded": True,
            "target_knowledge_dir": str(target_dir),
            "validated_articles": len(articles),
        }


class SurveyKnowledgeAgent(KnowledgeAgent):
    """Two-step `Knowledge` researcher for `sidecar-knowledge-survey` (`SURVEY_AND_SCREEN` -> `AUTHOR_KNOWLEDGE`)."""

    screening_tools = ExpectedToolCalls(
        step="survey_and_screen",
        tools=frozenset({"complete_survey_screening"}),
    )
    curation_tools = ExpectedToolCalls(
        step="author_knowledge",
        tools=frozenset({"submit_knowledge_turn"}),
    )

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: KnowledgeWorkflowBase[Any, Any],
    ) -> None:
        self.pending_screening: SurveyScreeningSubmission | None = None
        super().__init__(
            agent_name,
            workgroup,
            agent_config,
            workflow=workflow,
            extra_tools=(register_agent_tool(self.complete_survey_screening),),
        )

    async def complete_survey_screening(
        self,
        topics: list[str],
        credibility_and_probe_plan: str,
        cached_repos: list[str] | None = None,
        cached_literature: list[str] | None = None,
    ) -> dict[str, object]:
        """Record multi-source screening (`cache/{repos,literature}/`) and credibility/probe plan."""
        self.require_tool_submission("complete_survey_screening")
        try:
            screening = SurveyScreeningSubmission(
                topics=topics,
                cached_repos=cached_repos or [],
                cached_literature=cached_literature or [],
                credibility_and_probe_plan=credibility_and_probe_plan,
            )
        except ValidationError as error:
            raise ToolError(str(error)) from error

        for field_label, raw_list in (
            ("cached_repos", screening.cached_repos),
            ("cached_literature", screening.cached_literature),
        ):
            for raw_path in raw_list:
                if not Path(raw_path).expanduser().exists():
                    raise ToolError(
                        f"`{field_label}` entry `{raw_path}` does not exist on disk."
                    )

        self.pending_screening = screening
        return {
            "recorded": True,
            "topics": len(screening.topics),
            "cached_repos": len(screening.cached_repos),
            "cached_literature": len(screening.cached_literature),
        }


# ------------------------------------------------------------------
# Shared `KnowledgeWorkflowBase` with single-owner `sidecar-checker` reuse
# ------------------------------------------------------------------


class KnowledgeWorkflowBase[
    CheckpointT: KnowledgeCheckpointBase,
    LeadT: KnowledgeAgent,
](LeadCheckerPoolWorkflow[CheckpointT, LeadT, LeadT]):
    """Shared base for `sidecar-knowledge-live`, `sidecar-knowledge-distill`, and `sidecar-knowledge-survey`.

    In-place memory-snapshot turn flow:
        `snapshot_knowledge_files(target_dir)` (< 0.5 ms `before_files`)
            --> `knowledge-1` edits `target_dir` directly via native CLI tools
            --> `submit_knowledge_turn` rebuilds `index.md` + validates 9 sections & links (< 3 ms)
            --> `diff_knowledge_snapshots(before_files, after_files)`
                +-- [no changes] --> return immediately (0 Checker tokens)
                +-> [has changes] --> `sidecar-checker` blind diff review
                                        +-- [approved] --> refresh knowledge index & commit
                                        +-> [rejected] --> at most 1 rework round, else `<1ms`
                                                           `restore_knowledge_files(before_files)`
    """

    coordinator_role_cls = KnowledgeCoordinatorAgent
    lead_workgroup_name = KNOWLEDGE_WORKGROUP_NAME
    checker_workgroup_name = KNOWLEDGE_WORKGROUP_NAME
    lead_checkpoint_field = "knowledge_name"
    owns_exploration_pool: ClassVar[bool] = False
    companion_role_names: ClassVar[frozenset[str]] = frozenset({"Checker"})
    knowledge_review_mode: ClassVar[KnowledgeReviewMode] = "live"
    default_target_is_reference_session: ClassVar[bool] = False

    def __init__(
        self,
        config: WorkflowConfig,
        session_directory: Path,
        *,
        cache_directory: Path | None = None,
    ) -> None:
        super().__init__(config, session_directory, cache_directory=cache_directory)
        self.attached_parent: TaskPoolWorkflow | None = None
        self.parent_checker_sidecar: AttachedCheckerSidecar | None = None
        self.parent_prompts_dirs: tuple[Path, ...] = ()
        self._owned_checker_sidecar: AttachedCheckerSidecar | None = None
        self._cached_target_shared_docs: tuple[Path, SharedDocs] | None = None
        self.bind_reference_sessions(())

    def bind_reference_sessions(self, reference_sessions: Sequence[ReferenceSession]) -> None:
        """Bind `--reference` sessions, defaulting to the enclosing parent session under `subworkflows/`."""
        if not reference_sessions:
            enclosing_parent = resolve_enclosing_parent_session_dir(self.session_directory)
            if enclosing_parent is not None and not read_persisted_session_references(
                self.session_directory
            ):
                super().bind_reference_sessions(
                    (ReferenceSession(name=enclosing_parent.name, directory=enclosing_parent),)
                )
                return
        super().bind_reference_sessions(reference_sessions)

    async def after_lead_subflow(self) -> None:
        """Shut down standalone `AttachedCheckerSidecar` cleanly when owned by this session."""
        if self._owned_checker_sidecar is not None:
            await self._owned_checker_sidecar.close()
            self._owned_checker_sidecar = None

    def active_checker_sidecar(self) -> AttachedCheckerSidecar:
        """Return parent's single `sidecar-checker` when attached, else lazy-mount one standalone."""
        if self.parent_checker_sidecar is not None:
            return self.parent_checker_sidecar
        parent_sidecar = getattr(self.attached_parent, "checker_sidecar", None)
        if isinstance(parent_sidecar, AttachedCheckerSidecar):
            return parent_sidecar
        if self._owned_checker_sidecar is None:
            self._owned_checker_sidecar = AttachedCheckerSidecar(self)
        return self._owned_checker_sidecar

    def repository_root_or_cwd(self) -> Path:
        """Return enclosing repository root when detectable, else `Path.cwd()`."""
        for anchor in (self.session_directory, Path.cwd()):
            cur = anchor.expanduser().resolve()
            for candidate in (cur, *cur.parents):
                if (candidate / "pyproject.toml").is_file() or (candidate / ".git").exists():
                    return candidate
        return Path.cwd().resolve()

    def resolve_target_session_dir(self) -> Path:
        """Resolve attached parent, `--reference` session, enclosing parent, or own session."""
        if self.attached_parent is not None:
            return self.attached_parent.session_directory.resolve()
        enclosing = resolve_enclosing_parent_session_dir(self.session_directory)
        sibling_root = enclosing.parent if enclosing is not None else self.session_directory.parent
        persisted_refs = read_persisted_session_references(self.session_directory)
        if self.reference_sessions:
            _, _, resolved = resolve_monitored_session_target(
                sibling_root, str(self.reference_sessions[0].directory)
            )
            self.checkpoint.target_session = str(resolved)
            return resolved
        if enclosing is not None and not persisted_refs:
            self.checkpoint.target_session = str(enclosing)
            return enclosing
        raw_target = (self.checkpoint.target_session or "").strip()
        if raw_target:
            _, _, candidate = resolve_monitored_session_target(sibling_root, raw_target)
            if candidate.is_dir() or not persisted_refs:
                self.checkpoint.target_session = str(candidate)
                return candidate
        if persisted_refs:
            _, _, resolved = resolve_monitored_session_target(sibling_root, persisted_refs[0])
            self.checkpoint.target_session = str(resolved)
            return resolved
        return self.session_directory.resolve()

    def resolve_all_reference_session_dirs(self) -> tuple[Path, ...]:
        """Return all bound `--reference` session directories (or `resolve_target_session_dir()`)."""
        if self.attached_parent is not None:
            return (self.attached_parent.session_directory.resolve(),)
        if self.reference_sessions:
            enclosing = resolve_enclosing_parent_session_dir(self.session_directory)
            sibling_root = (
                enclosing.parent if enclosing is not None else self.session_directory.parent
            )
            dirs: list[Path] = []
            for ref in self.reference_sessions:
                _, _, resolved = resolve_monitored_session_target(sibling_root, str(ref.directory))
                if resolved not in dirs:
                    dirs.append(resolved)
            if dirs:
                return tuple(dirs)
        target = self.resolve_target_session_dir()
        return (target,) if target.is_dir() else ()

    def resolve_target_knowledge_dir(self) -> Path:
        """Resolve the 5-tier target knowledge directory for in-place authoring and revision."""
        if self.attached_parent is not None:
            return self.attached_parent.knowledge_store.directory.resolve()
        if (saved_out := (self.checkpoint.output_target_dir or "").strip()):
            return Path(saved_out).expanduser().resolve()

        rev = self.task.current_task
        if rev is not None:
            sub = rev.task_submission
            env_out = (sub.environment_variables.get(KNOWLEDGE_OUTPUT_ENV_VAR) or "").strip()
            if env_out:
                _, resolved = resolve_knowledge_output_target(
                    env_out,
                    working_directory=self.repository_root_or_cwd(),
                    session_directory=self.session_directory,
                )
                self.checkpoint.output_target_dir = str(resolved)
                return resolved
            inferred = _infer_output_target_from_texts(
                (sub.goal, *sub.task_comments),
                session_directory=self.session_directory,
                cwd=self.repository_root_or_cwd(),
            )
            if inferred is not None:
                self.checkpoint.output_target_dir = str(inferred)
                return inferred

        if self.default_target_is_reference_session:
            target_session = self.resolve_target_session_dir()
            if target_session != self.session_directory.resolve():
                return (target_session / KNOWLEDGE_DIR_NAME).resolve()
        return (self.session_directory / KNOWLEDGE_DIR_NAME).resolve()

    def workflow_accessible_directories(self) -> tuple[Path, ...]:
        """Grant native tool access to `<session>`, `<target_knowledge_dir>`, `--reference`, and `cache/`."""
        dirs: list[Path] = [*super().workflow_accessible_directories()]
        if self.attached_parent is not None:
            dirs.extend(self.attached_parent.workflow_accessible_directories())
        for ref_dir in self.resolve_all_reference_session_dirs():
            if ref_dir.is_dir():
                dirs.extend(
                    collect_target_accessible_directories(
                        ref_dir,
                        pool=(
                            self.attached_parent.exploration_pool
                            if self.attached_parent is not None
                            else None
                        ),
                    )
                )
        target_kb = self.resolve_target_knowledge_dir()
        dirs.append(target_kb if target_kb.is_dir() else target_kb.parent)
        return prune_covered_directories(dirs)

    def target_shared_docs(self) -> SharedDocs:
        """Return `SharedDocs` bound to the primary target session."""
        if self.attached_parent is not None:
            return self.attached_parent.shared_docs
        target_dir = self.resolve_target_session_dir()
        if target_dir == self.session_directory.resolve():
            return self.shared_docs
        if (
            self._cached_target_shared_docs is None
            or self._cached_target_shared_docs[0] != target_dir
        ):
            self._cached_target_shared_docs = (target_dir, SharedDocs(target_dir))
        return self._cached_target_shared_docs[1]

    def extra_prompt_context(self) -> dict[str, Any]:
        """Expose target knowledge path, reference sessions, and principle guides to `.j2` prompts."""
        target_session = self.resolve_target_session_dir()
        target_kb = self.resolve_target_knowledge_dir()
        standards = [
            str(p) for p in resolve_principle_paths(("ui_copy", "code_style", "eval", "code_review"))
        ]
        return {
            "session_directory": self.session_directory,
            "workspaces_directory": self.workspaces_directory,
            "target_session_directory": target_session,
            "target_knowledge_dir": target_kb,
            "target_index_path": (target_kb / "index.md").resolve(),
            "shared_directory": (target_session / "shared").resolve(),
            "shared_docs": self.target_shared_docs(),
            "operator_intent_path": operator_intent_file_path(target_session),
            "article_template_path": knowledge_template_path(language="en"),
            "article_zh_template_path": knowledge_template_path(language="zh"),
            "principle_paths": standards,
            "principle_reanchor_paths": standards,
        }

    def render_role_prompt(
        self,
        template: str,
        context: Mapping[str, Any] | None = None,
        *,
        exploration_id: str | None = None,
    ) -> str:
        """Render `template` across optional parent overlay roots and own `prompts_dirs`."""
        if self.parent_prompts_dirs and template.startswith(("common/", "knowledge/")):
            merged: dict[str, Any] = {
                "session_directory": self.session_directory,
                "workspaces_directory": self.workspaces_directory,
                "shared_directory": self.shared_directory,
                "shared_docs": self.target_shared_docs(),
                "shared_cache": self.shared_cache,
                "knowledge_store": self.knowledge_store,
                "overview_report_path": self.overview_report_path,
                "frontier_brief_path": self.frontier_brief_path,
                "reference_sessions": self.reference_sessions,
                **self.extra_prompt_context(),
            }
            if context:
                merged.update(context)
            search_dirs = tuple(dict.fromkeys((*self.parent_prompts_dirs, *self.prompts_dirs)))
            with suppress(Exception):
                return render_prompt_from_dirs(template, search_dirs, merged)
        return super().render_role_prompt(template, context, exploration_id=exploration_id)

    async def deliver_lead_steering(
        self,
        note: str,
        *,
        interpreted_intent: str | None = None,
        expanded_checks: list[str] | None = None,
    ) -> None:
        """Persist `steer_knowledge` intent and queue or preempt-steer `knowledge-1`."""
        cleaned = note.strip()
        parts = [cleaned]
        if interpreted_intent and interpreted_intent.strip():
            parts.append(interpreted_intent.strip())
        if expanded_checks:
            checks = [c.strip() for c in expanded_checks if c and c.strip()]
            if checks:
                parts.append("Make sure we cover: " + "; ".join(checks))
        self.checkpoint.steering_revision += 1
        await asyncio.to_thread(
            record_operator_intent,
            self.session_directory,
            source="User note (`Coordinator`)",
            note=cleaned,
            interpreted_intent=interpreted_intent,
            expanded_checks=expanded_checks,
        )
        existing = (self.checkpoint.pending_feedback or "").strip()
        merged_msg = "\n".join(parts)
        self.checkpoint.pending_feedback = (
            f"{existing}\n\n{merged_msg}".strip() if existing else merged_msg
        )
        if "operator_steering" not in self.checkpoint.pending_wake_reasons:
            self.checkpoint.pending_wake_reasons.append("operator_steering")
        self.save_checkpoint()
        self.notify_operator_interrupt()

    async def execute_knowledge_turn_with_review(
        self,
        agent: LeadT,
        *,
        template_name: str,
        prompt_context: Mapping[str, Any],
        expected_tools: ExpectedToolCalls | None = None,
        dossier_path: Path | None = None,
        evidence_paths: Sequence[Path] = (),
        register_lines: Sequence[str] = (),
    ) -> KnowledgeTurnOutcome:
        """Run one in-place `knowledge-1` turn with `<0.5ms` memory snapshot, blind review, and `<1ms` rollback."""
        target_dir = self.resolve_target_knowledge_dir()
        if not target_dir.is_dir():
            await asyncio.to_thread(initialize_empty_knowledge_tree, target_dir)
        before_files = await asyncio.to_thread(snapshot_knowledge_files, target_dir)

        turn_num = self.checkpoint.curation_turn_number + 1
        compacted_now = agent.reanchor_due
        feedback = (self.checkpoint.pending_feedback or "").strip() or None
        if feedback:
            agent.add_to_inbox(
                feedback,
                sender="coordinator",
                coalesce_key="operator_steering",
            )
        standards = [
            str(p) for p in resolve_principle_paths(("ui_copy", "code_style", "eval", "code_review"))
        ]
        merged_ctx = {
            **prompt_context,
            "target_knowledge_dir": target_dir,
            "target_index_path": (target_dir / "index.md").resolve(),
            "curation_turn_number": turn_num,
            "steering_feedback": feedback,
            "compaction_reanchor_due": compacted_now,
            "replenish_full_principles": should_replenish_full_principles(
                turn_index=turn_num,
                compacted=compacted_now,
                stage_inflection=bool(feedback),
            ),
            "principle_paths": standards,
            "principle_reanchor_paths": standards,
            "tool": "submit_knowledge_turn",
        }
        rendered_body = self.render_role_prompt(template_name, merged_ctx)
        user_hdr = self.render_role_prompt(
            "common/user.j2",
            {
                "viewer_workgroup": agent.workgroup.workgroup_name,
                "viewer_member": agent.get_full_name(),
            },
        )
        active_gate = expected_tools or agent.curation_tools
        outbound_prompt = await asyncio.to_thread(
            append_working_register_reminder,
            merge_prompts([user_hdr, rendered_body]),
            self.session_directory,
            active_step=active_gate.step,
            active_member=agent.get_full_name(),
            compaction_events=agent.observed_compaction_events,
            compaction_reanchor_due=compacted_now,
            latest_steers=[feedback] if feedback else (),
            dynamic_sections=(
                (
                    "Active Knowledge Directory & Turn Context",
                    [
                        f"- Target knowledge directory: `{target_dir}`",
                        f"- Auto-rebuilt index file: `{target_dir / 'index.md'}`",
                        *register_lines,
                    ],
                ),
            ),
            default_topics=("ui_copy", "code_style", "eval"),
        )

        agent.active_target_knowledge_dir = target_dir
        agent.pending_turn_submission = None
        committed_cleanly = False
        try:
            ok = await agent.request_submission(
                outbound_prompt,
                active_gate,
                retry_prompt=(
                    "Your analysis and in-place edits are already in context: ensure any validation "
                    "message is resolved and call `submit_knowledge_turn` directly now."
                ),
            )
            if not ok or agent.pending_turn_submission is None:
                raise AgentStepSubmissionError(
                    f"{agent.get_full_name()} did not call `submit_knowledge_turn`.",
                    agent=agent,
                    step=active_gate.step,
                )
            submission = agent.pending_turn_submission
            after_files = await asyncio.to_thread(snapshot_knowledge_files, target_dir)
            turn_diff = diff_knowledge_snapshots(before_files, after_files)

            if not turn_diff.has_changes:
                committed_cleanly = True
                self._consume_feedback_and_bump_turn(feedback, turn_num)
                return KnowledgeTurnOutcome(
                    submission=submission,
                    turn_diff=turn_diff,
                    approved=True,
                    checker_reason="No durable knowledge card changes required on this turn.",
                )

            checker_sidecar = self.active_checker_sidecar()
            verdict, _, _ = await checker_sidecar.review_knowledge_turn(
                KnowledgeReviewSpec(
                    mode=self.knowledge_review_mode,
                    target_knowledge_dir=target_dir,
                    turn_diff=turn_diff,
                    author_summary=submission.summary,
                    evidence_paths=tuple(evidence_paths),
                    dossier_path=dossier_path,
                ),
                author=agent,
            )
            if verdict.approved:
                committed_cleanly = True
                self._refresh_mounted_knowledge_stores()
                self._consume_feedback_and_bump_turn(feedback, turn_num)
                return KnowledgeTurnOutcome(
                    submission=submission,
                    turn_diff=turn_diff,
                    approved=True,
                    checker_reason=verdict.reason,
                )

            # Stage: allow at most 1 in-place rework round before `<1ms` lossless memory rollback.
            for _ in range(_MAX_BLIND_REWORK_ROUNDS):
                rework_prompt = (
                    f"Blind `Checker` rejected your knowledge turn on `{target_dir}`.\n\n"
                    f"- Independent reconstruction: {verdict.independent_reconstruction}\n"
                    f"- Required fixes: {verdict.reason}\n\n"
                    "Repair or remove the flagged sections/cards directly in place inside "
                    f"`{target_dir}` (verifying primary `artifacts/` or `cache/` sources, `<15s` "
                    "runnable Section-4 code per `code_quality.md`, mental-model-first prose with "
                    "at most 1-2 inline backtick landmarks per sentence per `ui_and_copy.md`, and "
                    "valid relative links), then call `submit_knowledge_turn` at the end of this turn."
                )
                agent.pending_turn_submission = None
                rework_ok = await agent.request_submission(
                    rework_prompt,
                    active_gate,
                    retry_prompt=(
                        "Call `submit_knowledge_turn` directly now after completing your in-place fixes."
                    ),
                )
                if not rework_ok or agent.pending_turn_submission is None:
                    break
                submission = agent.pending_turn_submission
                rework_after = await asyncio.to_thread(snapshot_knowledge_files, target_dir)
                turn_diff = diff_knowledge_snapshots(before_files, rework_after)
                if not turn_diff.has_changes:
                    committed_cleanly = True
                    self._consume_feedback_and_bump_turn(feedback, turn_num)
                    return KnowledgeTurnOutcome(
                        submission=submission,
                        turn_diff=turn_diff,
                        approved=True,
                        checker_reason="Rework reverted unverified card additions cleanly.",
                    )
                verdict, _, _ = await checker_sidecar.review_knowledge_turn(
                    KnowledgeReviewSpec(
                        mode=self.knowledge_review_mode,
                        target_knowledge_dir=target_dir,
                        turn_diff=turn_diff,
                        author_summary=submission.summary,
                        evidence_paths=tuple(evidence_paths),
                        dossier_path=dossier_path,
                    ),
                    author=agent,
                )
                if verdict.approved:
                    committed_cleanly = True
                    self._refresh_mounted_knowledge_stores()
                    self._consume_feedback_and_bump_turn(feedback, turn_num)
                    return KnowledgeTurnOutcome(
                        submission=submission,
                        turn_diff=turn_diff,
                        approved=True,
                        checker_reason=verdict.reason,
                    )

            await asyncio.to_thread(restore_knowledge_files, target_dir, before_files)
            committed_cleanly = True
            logger.warning(
                "Rolled back unapproved knowledge turn on {} in <1ms from memory snapshot: {}",
                target_dir,
                verdict.reason,
            )
            self._consume_feedback_and_bump_turn(feedback, turn_num)
            return KnowledgeTurnOutcome(
                submission=submission,
                turn_diff=turn_diff,
                approved=False,
                checker_reason=verdict.reason,
            )
        finally:
            agent.active_target_knowledge_dir = None
            if not committed_cleanly:
                with suppress(OSError):
                    await asyncio.to_thread(restore_knowledge_files, target_dir, before_files)

    def _refresh_mounted_knowledge_stores(self) -> None:
        """Refresh session `KnowledgeStore` views after an approved knowledge turn."""
        self.refresh_session_knowledge()
        if self.attached_parent is not None:
            self.attached_parent.refresh_session_knowledge()

    def _consume_feedback_and_bump_turn(
        self,
        consumed_feedback: str | None,
        turn_num: int,
    ) -> None:
        """Advance `curation_turn_number` and clear consumed steering notes cleanly."""
        self.checkpoint.curation_turn_number = max(self.checkpoint.curation_turn_number, turn_num)
        if consumed_feedback and self.checkpoint.pending_feedback:
            cur = self.checkpoint.pending_feedback.strip()
            if cur == consumed_feedback:
                self.checkpoint.pending_feedback = None
            elif cur.startswith(consumed_feedback):
                self.checkpoint.pending_feedback = cur[len(consumed_feedback) :].strip() or None
        self.save_checkpoint()


def _infer_output_target_from_texts(
    texts: Sequence[str],
    *,
    session_directory: Path,
    cwd: Path,
) -> Path | None:
    """Detect explicit 5-tier knowledge output path directives in `--task` goal or comments."""
    for raw_text in texts:
        if not raw_text:
            continue
        if match := _EXPLICIT_PATH_DIRECTIVE_RE.search(raw_text):
            token = match.group(1).strip().rstrip(".,;)")
            if token:
                with suppress(ValueError):
                    _, resolved = resolve_knowledge_output_target(
                        token,
                        working_directory=cwd,
                        session_directory=session_directory,
                    )
                    return resolved
        if tier_match := _EXPLICIT_TIER_PATH_RE.search(raw_text):
            tier_path = tier_match.group(1).strip()
            if tier_path:
                with suppress(ValueError):
                    _, resolved = resolve_knowledge_output_target(
                        tier_path,
                        working_directory=cwd,
                        session_directory=session_directory,
                    )
                    return resolved
    return None
