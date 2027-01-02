# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Thin shared `Knowledge` role agents, 5-tier output resolution, and direct atomic wiki curation."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import threading
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import Annotated, Any, ClassVar, Literal

from loguru import logger
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from forersi.agent_runtimes.tools.tool_mcp import register_agent_tool
from forersi.config import AgentConfig, WorkflowConfig
from forersi.reporting import BASELINE_ID
from forersi.utils.paths import prune_covered_directories, remove_directory_tree
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes.base_agent import BaseAgent, ExpectedToolCalls
from forersi.workflow_runtimes.base_workflow import ReferenceSession
from forersi.workflow_runtimes.coordinator_agent import (
    BaseCoordinatorAgent,
    SubmissionFileInput,
    format_operator_steering_directive,
    operator_intent_file_path,
    record_operator_intent,
)
from forersi.workflow_runtimes.exploration_pool import (
    EXPLORATION_DB_FILENAME,
    EXPLORATIONS_DIR_NAME,
    ExplorationItem,
    ExplorationPool,
    is_unprobed_draft_retirement,
)
from forersi.workflow_runtimes.exploration_pool.record_markdown import (
    resolve_item_knowledge_refs,
)
from forersi.workflow_runtimes.exploration_pool.task import TaskSubmission
from forersi.workflow_runtimes.handoffs.turn_errors import (
    AgentQuotaExhaustedError,
    AgentStepSubmissionError,
)
from forersi.workflow_runtimes.knowledge.resolver import (
    KnowledgeOutputScope,
    SnapshottedKnowledge,
    load_snapshotted_session_knowledge,
    parse_knowledge_slice_spec,
    resolve_knowledge_output_target,
)
from forersi.workflow_runtimes.knowledge.store import (
    INDEX_FILENAME,
    KNOWLEDGE_DIR_NAME,
    LOCAL_OVERLAY_SNAPSHOT_PREFIX,
    MAX_KNOWLEDGE_CARD_CHARS,
    KnowledgeTurnDiff,
    _is_auto_index_rel,
    _is_card_rel,
    cleanup_knowledge_bytecode_artifacts,
    find_oversized_knowledge_cards,
    initialize_empty_knowledge_tree,
    is_companion_overlay_only_dir,
    knowledge_template_path,
    locate_public_knowledge_anchor,
    prune_orphan_companion_overlays,
    rebuild_knowledge_index,
    resolve_sibling_local_overlay_path,
    restore_knowledge_files,
    snapshot_knowledge_files,
    stat_knowledge_files,
    validate_companion_overlay_tree,
    validate_knowledge_tree,
)
from forersi.workflow_runtimes.lead_checker_workflow import (
    LeadCheckerCheckpoint,
    LeadCheckerPoolWorkflow,
    steer_lead_member_tool,
    submit_lead_checker_task,
)
from forersi.workflow_runtimes.monitoring.session_snapshot import (
    collect_target_accessible_directories,
    resolve_monitored_session_target,
)
from forersi.workflow_runtimes.standards import resolve_principle_paths
from forersi.workflow_runtimes.subworkflows import (
    read_persisted_session_references,
    resolve_enclosing_parent_session_dir,
    resolve_sidecar_target_session_dir,
)
from forersi.workflow_runtimes.types import RequiredText
from forersi.workflow_runtimes.workgroup import Workgroup
from forersi.workflow_runtimes.workspaces.git_repo import SessionGitStore

from .batch_review import (
    BATCH_REVIEW_BASELINE_DIRNAME,
    BATCH_REVIEW_STATE_FILENAME,
    BatchKnowledgeReviewSubmission,
    KnowledgeCheckerAgent,
    run_reviewed_batch_curation,
    write_batch_curation_report,
)

KNOWLEDGE_WORKGROUP_NAME = "knowledge"
KNOWLEDGE_OUTPUT_ENV_VAR = "FORERSI_KNOWLEDGE_OUTPUT"
DEFAULT_META_KNOWLEDGE_PACKAGE = "general"
DEFAULT_META_KNOWLEDGE_SUBTOPIC = "research-and-learning"
DEFAULT_META_KNOWLEDGE_SLICE = f"{DEFAULT_META_KNOWLEDGE_PACKAGE}/{DEFAULT_META_KNOWLEDGE_SUBTOPIC}"

__all__ = [
    "BATCH_REVIEW_BASELINE_DIRNAME",
    "BATCH_REVIEW_STATE_FILENAME",
    "DEFAULT_META_KNOWLEDGE_SLICE",
    "KNOWLEDGE_OUTPUT_ENV_VAR",
    "KNOWLEDGE_WORKGROUP_NAME",
    "LOCAL_OVERLAY_SNAPSHOT_PREFIX",
    "MAX_KNOWLEDGE_CARD_CHARS",
    "BatchKnowledgeReviewSubmission",
    "KnowledgeAgent",
    "KnowledgeCheckerAgent",
    "KnowledgeCheckpointBase",
    "KnowledgeCoordinatorAgent",
    "KnowledgeTaskSubmission",
    "KnowledgeTurnOutcome",
    "KnowledgeTurnSubmission",
    "KnowledgeWorkflowBase",
    "collect_primary_node_coordinates",
]


class KnowledgeTaskSubmission(TaskSubmission):
    """Structured task declaration for `sidecar-knowledge-{live,distill,survey}` with optional `output_dir`."""

    output_dir: str | None = Field(
        default=None,
        description=(
            "Optional 5-tier target knowledge package directory or scope specification "
            "(`local/knowledge/<pkg>`, `knowledge/<pkg>`, `~/.config/forersi/knowledge/<pkg>`, "
            "`local:<pkg>`, `project:<pkg>`, `user:<pkg>`, `/abs/path/to/pkg`, or `'session'`)."
        ),
    )


class BatchReviewState(BaseModel):
    """Typed crash/resume batch-review state folded directly into Knowledge's checkpoint."""

    model_config = ConfigDict(extra="ignore")

    version: int = 1
    target_knowledge_dir: str
    paired_overlay_dir: str | None = None
    stage: Literal["author_round_1", "review_1", "revise_round", "review_2"] = "author_round_1"
    batch_added: list[str] = Field(default_factory=list)
    batch_modified: list[str] = Field(default_factory=list)
    batch_removed: list[str] = Field(default_factory=list)
    review_1: dict[str, Any] | None = None


class KnowledgeCheckpointBase(LeadCheckerCheckpoint):
    """Shared durable checkpoint fields for `live`, `distill`, and `survey` knowledge workflows."""

    model_config = ConfigDict(extra="ignore")

    knowledge_name: str | None = None
    target_session: str | None = None
    output_target_dir: str | None = None
    curation_turn_number: int = 0
    review_rounds_completed: int = 0
    last_turn_added: list[str] = Field(default_factory=list)
    last_turn_modified: list[str] = Field(default_factory=list)
    last_turn_removed: list[str] = Field(default_factory=list)
    batch_review_state: BatchReviewState | None = None


class KnowledgeTurnSubmission(BaseModel):
    """Minimal 1-field turn exit payload submitted via `submit_knowledge_turn`."""

    model_config = ConfigDict(extra="forbid")

    report: RequiredText = Field(
        description=(
            "Concise factual report of articles merged, split, rewritten, added, or retired "
            "(or why zero durable cards warranted change), noting conditioned premise boundaries "
            "and any teammates notified via direct message."
        )
    )


class KnowledgeTurnOutcome(BaseModel):
    """Outcome of one `execute_knowledge_turn` direct curation and atomic index rebuild cycle."""

    model_config = ConfigDict(extra="forbid", arbitrary_types_allowed=True)

    submission: KnowledgeTurnSubmission
    turn_diff: KnowledgeTurnDiff
    published: bool
    active_agent: Any | None = None


type _FileStatMap = Mapping[str, tuple[int, int, int]]


def _diff_stat_maps(
    before_stats: _FileStatMap,
    after_stats: _FileStatMap,
    *,
    include_auto_index: bool = False,
) -> tuple[list[str], list[str], list[str]]:
    """Return sorted `(added, modified, removed)` relative paths across two stat maps."""
    added: list[str] = []
    modified: list[str] = []
    removed: list[str] = []
    for rel, after_meta in after_stats.items():
        if not include_auto_index and _is_auto_index_rel(rel):
            continue
        before_meta = before_stats.get(rel)
        if before_meta is None:
            added.append(rel)
        elif after_meta != before_meta:
            modified.append(rel)
    for rel in before_stats:
        if (include_auto_index or not _is_auto_index_rel(rel)) and rel not in after_stats:
            removed.append(rel)
    added.sort()
    modified.sort()
    removed.sort()
    return added, modified, removed


def collect_primary_node_coordinates(
    session_dir: Path,
    *,
    max_recent: int = 12,
) -> tuple[list[str], list[str]]:
    """Return `(primary_lines, record_lines)` putting raw code/artifacts first and `record.md` last."""
    resolved = session_dir.expanduser().resolve()
    db_file = resolved / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
    if not db_file.is_file():
        return [], []
    try:
        pool = ExplorationPool(resolved, read_only=True)
        items = pool.list()
    except (OSError, sqlite3.Error, ValueError):
        return [], []

    settled: list[ExplorationItem] = [
        it
        for it in items
        if (
            (it.exploration_id or "").strip() == BASELINE_ID
            or (
                it.status in ("mature", "reference", "retired")
                and it.reused_from is None
                and not is_unprobed_draft_retirement(it)
            )
        )
    ]
    baseline = [it for it in settled if (it.exploration_id or "").strip() == BASELINE_ID]
    others = [
        it
        for _, it in sorted(
            enumerate(it for it in settled if (it.exploration_id or "").strip() != BASELINE_ID),
            key=lambda pair: (
                pair[1].completed_at_seconds if pair[1].completed_at_seconds is not None else -1.0,
                pair[0],
            ),
        )
    ]
    if len(others) <= max_recent:
        selected_others = others
    else:
        disproved_indices = [
            idx
            for idx, it in enumerate(others)
            if any(is_disproved for _, is_disproved in resolve_item_knowledge_refs(it))
        ]
        positive_quota = max(1, max_recent // 2)
        positive_indices = [
            idx for idx, it in enumerate(others) if it.status in ("mature", "reference")
        ][-positive_quota:]
        chosen_indices = set(disproved_indices) | set(positive_indices)
        for idx in range(len(others) - 1, -1, -1):
            if len(chosen_indices) >= max_recent:
                break
            chosen_indices.add(idx)
        selected_others = [others[idx] for idx in sorted(chosen_indices)]

    primary_lines: list[str] = []
    record_lines: list[str] = []
    for item in [*baseline, *selected_others]:
        eid = (item.exploration_id or "?").strip()
        item_dir = pool.item_directory(eid)
        coords: list[str] = []
        if item.code_workspace_path and Path(item.code_workspace_path).is_dir():
            coords.append(f"workspace `{Path(item.code_workspace_path).resolve()}`")
        elif snap := SessionGitStore(pool.workspace).resolve_node_ref(eid):
            coords.append(f"git_ref `{snap[0]}`")
        artifacts_path = item_dir / "artifacts"
        if artifacts_path.exists():
            coords.append(f"artifacts `{artifacts_path.resolve()}`")
        disproved_cards = [
            card_path
            for card_path, is_disproved in resolve_item_knowledge_refs(item)
            if is_disproved
        ]
        if coords or disproved_cards:
            verdict_clause = ""
            if item.checker_conclusion and item.checker_conclusion.strip():
                conc = " ".join(item.checker_conclusion.split())
                verdict_clause = f"; verified Checker conclusion: {conc}"
            disproof_clause = (
                "; author claimed disproved knowledge card(s) (verify firsthand before narrowing): "
                + ", ".join(f"`{path}`" for path in disproved_cards)
                if disproved_cards
                else ""
            )
            primary_lines.append(
                f"- `#{eid}` `{item.name}` ({item.status}): "
                + (", ".join(coords) if coords else "recorded node")
                + verdict_clause
                + disproof_clause
            )
        rec_path = item_dir / item.exploration_record_path
        if rec_path.is_file():
            record_lines.append(f"- `#{eid}` `{item.name}` claim note: `{rec_path.resolve()}`")
    omitted_settled = max(0, len(others) - len(selected_others))
    if omitted_settled > 0:
        primary_lines.append(
            f"- (+{omitted_settled} earlier settled node(s) omitted here; inspect "
            f"`{(resolved / EXPLORATIONS_DIR_NAME / 'exploration_map.md')}` and "
            f"`{(resolved / EXPLORATIONS_DIR_NAME)}` for full history)"
        )
    return primary_lines, record_lines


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
            coordinator_tools=(self.submit_task, self.steer_knowledge),
        )

    async def submit_task(
        self,
        task_submission: Annotated[
            KnowledgeTaskSubmission | None,
            Field(
                description="Inline `KnowledgeTaskSubmission` payload (omit when passing `submission_file`)."
            ),
        ] = None,
        submission_file: SubmissionFileInput = None,
        output_dir: str | None = None,
        output_scope: KnowledgeOutputScope | None = None,
        *,
        workflow: KnowledgeWorkflowBase[Any, Any],
    ) -> dict[str, object]:
        """Publish or update the knowledge task declaration and explicit 5-tier `output_dir`."""
        parsed_submission, file_output_dir = _extract_knowledge_task_submission(
            task_submission,
            submission_file,
            session_directory=workflow.session_directory,
        )
        effective_output_dir = output_dir if output_dir is not None else file_output_dir
        env_output_dir = (
            parsed_submission.environment_variables.get(KNOWLEDGE_OUTPUT_ENV_VAR) or ""
        ).strip()
        resolved_out: Path | None = None
        if effective_output_dir is not None or output_scope is not None or env_output_dir:
            raw_spec = (effective_output_dir or "").strip() or env_output_dir
            try:
                _, resolved_out = resolve_knowledge_output_target(
                    raw_spec or None,
                    output_scope=output_scope,
                    working_directory=workflow.repository_root_or_cwd(),
                    session_directory=workflow.session_directory,
                )
            except ValueError as error:
                raise ToolError(str(error)) from error
        if (
            workflow.checker_role_cls is not workflow.lead_role_cls
            and workflow.lead_role_cls.role_name in parsed_submission.agent_team.roles
            and workflow.checker_role_cls.role_name not in parsed_submission.agent_team.roles
        ):
            donor_allocs = parsed_submission.agent_team.roles.get(
                workflow.lead_role_cls.role_name, ()
            )
            active_donor = next((a for a in donor_allocs if a.quota != 0), None)
            if active_donor is not None:
                seeded_roles = {
                    **parsed_submission.agent_team.roles,
                    workflow.checker_role_cls.role_name: [
                        active_donor.model_copy(
                            update={"quota": 1, "specialty": "", "skills": (), "knowledge": ()}
                        )
                    ],
                }
                parsed_submission = parsed_submission.model_copy(
                    update={
                        "agent_team": parsed_submission.agent_team.model_copy(
                            update={"roles": seeded_roles}
                        )
                    }
                )
        role_hint = (
            "Allocate `Knowledge` quota >= 1 (and optional `Checker` quota >= 1 for batch blind review)."
            if workflow.checker_role_cls is not workflow.lead_role_cls
            else "Allocate `Knowledge` quota >= 1."
        )
        result = await submit_lead_checker_task(
            parsed_submission,
            None,
            workflow=workflow,
            role_guidance=role_hint,
        )
        workflow.checkpoint.target_session = str(workflow.resolve_target_session_dir())
        if resolved_out is not None:
            workflow.checkpoint.output_target_dir = str(resolved_out)
        workflow.save_checkpoint()
        return {**result, "target_knowledge_dir": str(workflow.resolve_target_knowledge_dir())}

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


class KnowledgeAgent(BaseAgent):
    """Sole `Knowledge` writer editing target `knowledge/` directly with atomic index rebuilds."""

    role_name = "Knowledge"
    mounts_playwright_mcp = True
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
        self.active_paired_overlay_dir: Path | None = None
        self.active_before_kb_stats: dict[str, tuple[int, int, int]] | None = None
        self.active_before_overlay_stats: dict[str, tuple[int, int, int]] | None = None
        self.active_force_full_validation: bool = False
        self.pending_turn_submission: KnowledgeTurnSubmission | None = None
        self.pending_turn_diff: KnowledgeTurnDiff | None = None
        super().__init__(
            agent_name,
            workgroup,
            agent_config,
            workflow=workflow,
            tools=[register_agent_tool(self.submit_knowledge_turn), *extra_tools],
        )
        self.refresh_system_prompt()

    def mounted_knowledge_slices(
        self,
    ) -> tuple[tuple[SnapshottedKnowledge, str | None, Path], ...]:
        """Mount built-in `general/research-and-learning` meta-knowledge alongside domain packages."""
        if not self.mounts_session_knowledge:
            return ()
        all_kbs = tuple(
            dict.fromkeys(
                (*self.workflow.session_knowledge, *self.workflow.inherited_domain_knowledge())
            )
        )
        if not all_kbs:
            return ()

        slices: list[tuple[SnapshottedKnowledge, str | None, Path]] = []
        seen: set[tuple[str, str | None]] = set()

        def add_slice(kb: SnapshottedKnowledge, subtopic: str | None) -> None:
            if (kb.slug, subtopic) in seen:
                return
            seen.add((kb.slug, subtopic))
            slices.append(
                (kb, subtopic, kb.resolve_focus_directory(subtopic) if subtopic else kb.directory)
            )

        meta_kb = next(
            (kb for kb in all_kbs if DEFAULT_META_KNOWLEDGE_PACKAGE in (kb.slug, kb.name)),
            None,
        )
        if (
            meta_kb is not None
            and DEFAULT_META_KNOWLEDGE_SUBTOPIC in meta_kb.available_categories()
        ):
            add_slice(meta_kb, DEFAULT_META_KNOWLEDGE_SUBTOPIC)

        requested = (
            self.agent_runtime.agent_config.knowledge
            if hasattr(self, "agent_runtime")
            else self._allocated_knowledge_names
        )
        if requested:
            for raw_spec in requested:
                pkg_tok, subtopic = parse_knowledge_slice_spec(raw_spec)
                pkg_low = pkg_tok.lower()
                matched = next(
                    (
                        kb
                        for kb in all_kbs
                        if pkg_tok in (kb.slug, kb.name)
                        or pkg_low in (kb.slug.lower(), kb.name.lower())
                    ),
                    None,
                )
                if matched is not None:
                    if subtopic is None and matched.subtopics:
                        for sub in matched.subtopics:
                            add_slice(matched, sub)
                    else:
                        add_slice(matched, subtopic)
        else:
            explicit_general = self.workflow.explicitly_mounted_full_general_knowledge()
            for kb in all_kbs:
                if meta_kb is not None and kb.slug == meta_kb.slug and not explicit_general:
                    continue
                if kb.subtopics:
                    for sub in kb.subtopics:
                        add_slice(kb, sub)
                else:
                    add_slice(kb, None)
        return tuple(slices)

    def extra_system_prompt_context(self) -> dict[str, Any]:
        kb_ctx = self.seat_prompt_knowledge_context(self.workflow.knowledge_store)
        meta_dir = next(
            (
                entry["focus_directory"]
                for entry in kb_ctx.get("mounted_knowledge_slices", ())
                if entry.get("slug") == DEFAULT_META_KNOWLEDGE_PACKAGE
                and entry.get("subtopic") == DEFAULT_META_KNOWLEDGE_SUBTOPIC
            ),
            None,
        )
        return {"meta_knowledge_dir": meta_dir}

    async def submit_knowledge_turn(
        self,
        report: Annotated[
            str,
            Field(
                min_length=1,
                description=(
                    "Concise factual report of articles merged, split, rewritten, added, or "
                    "retired (or why zero durable cards warranted change)."
                ),
            ),
        ],
    ) -> dict[str, object]:
        """Validate symlinks/links/32k-char cap directly on target  and rebuild recursive  atomically."""
        self.require_tool_submission("submit_knowledge_turn")
        try:
            submission = KnowledgeTurnSubmission(report=report)
        except ValidationError as error:
            raise ToolError(str(error)) from error

        target_dir = (
            self.active_target_knowledge_dir or self.workflow.resolve_target_knowledge_dir()
        )
        paired_overlay = self.active_paired_overlay_dir

        if not target_dir.is_dir():
            await asyncio.to_thread(initialize_empty_knowledge_tree, target_dir)
        await asyncio.to_thread(cleanup_knowledge_bytecode_artifacts, target_dir)
        if paired_overlay is not None and paired_overlay.is_dir():
            await asyncio.to_thread(cleanup_knowledge_bytecode_artifacts, paired_overlay)

        before_kb_stats = self.active_before_kb_stats or {}
        before_overlay_stats = self.active_before_overlay_stats or {}
        try:
            after_kb_stats = await asyncio.to_thread(
                stat_knowledge_files,
                target_dir,
                reject_symlinks=True,
            )
            after_overlay_stats = (
                await asyncio.to_thread(
                    stat_knowledge_files,
                    paired_overlay,
                    reject_symlinks=True,
                )
                if paired_overlay is not None
                and (paired_overlay.exists() or paired_overlay.is_symlink())
                else {}
            )
        except ValueError as error:
            raise ToolError(
                f"Knowledge path/link validation failed in `{target_dir}`: {error}. "
                "Remove the symlink and call `submit_knowledge_turn` again."
            ) from error

        added_kb, modified_kb, removed_kb = _diff_stat_maps(
            before_kb_stats, after_kb_stats, include_auto_index=False
        )
        idx_add, idx_mod, idx_rem = _diff_stat_maps(
            before_kb_stats, after_kb_stats, include_auto_index=True
        )
        hand_edited_indexes = [
            rel for rel in (*idx_add, *idx_mod, *idx_rem) if _is_auto_index_rel(rel)
        ]
        dirty_kb_rels = sorted({*added_kb, *modified_kb, *removed_kb, *hand_edited_indexes})
        added_ov, modified_ov, removed_ov = _diff_stat_maps(
            before_overlay_stats, after_overlay_stats, include_auto_index=True
        )
        dirty_overlay_rels = sorted({*added_ov, *modified_ov, *removed_ov})

        has_card_changes = bool(
            added_kb or modified_kb or removed_kb or added_ov or modified_ov or removed_ov
        )
        # Host verifies firsthand non-MCP inspection calls whenever cards changed (0-edit clean turns pass freely).
        if has_card_changes:
            total_calls, non_mcp_reads = await self.observe_turn_tool_calls()
            if total_calls > 0 and non_mcp_reads < 1:
                raise ToolError(
                    "Editing knowledge cards requires firsthand non-MCP inspection of primary "
                    "source files, artifacts, or research materials during this turn."
                )

        force_full = bool(self.active_force_full_validation)
        if oversized_cards := await asyncio.to_thread(
            find_oversized_knowledge_cards,
            target_dir,
            sorted(after_kb_stats) if force_full else dirty_kb_rels,
        ):
            details = ", ".join(f"`{rel}` ({chars:,} chars)" for rel, chars in oversized_cards)
            raise ToolError(
                f"Knowledge card size limit ({MAX_KNOWLEDGE_CARD_CHARS:,} characters on main card "
                f"`.md`; companions exempt) exceeded by: {details}. Split distinct sub-mechanisms "
                "into focused single-topic sibling cards cross-linked via `Related Work` and call "
                "`submit_knowledge_turn` again."
            )

        is_workflow_embedded_public = (
            target_dir.name == KNOWLEDGE_DIR_NAME
            and (target_dir.parent / "workflow.py").is_file()
            and "outputs" not in target_dir.parts
            and "local" not in target_dir.parts
        )
        visibility: Literal["auto", "public", "private", "session"] = (
            "public"
            if (
                locate_public_knowledge_anchor(target_dir) is not None
                or is_workflow_embedded_public
            )
            else (
                "session"
                if self.workflow.attached_parent is not None
                or target_dir == (self.workflow.session_directory / KNOWLEDGE_DIR_NAME).resolve()
                else "private"
            )
        )
        source_kind: Literal["session", "builtin"] = (
            "session" if visibility == "session" else "builtin"
        )
        try:
            validated_count = await asyncio.to_thread(
                self._validate_and_rebuild_target_sync,
                target_dir=target_dir,
                paired_overlay_dir=paired_overlay,
                source_kind=source_kind,
                visibility=visibility,
                dirty_kb_rels=dirty_kb_rels,
                removed_kb_rels=removed_kb,
                dirty_overlay_rels=dirty_overlay_rels,
                force_full_validation=force_full,
            )
        except ValueError as error:
            raise ToolError(
                f"Knowledge path/link validation failed in `{target_dir}`: {error}. "
                "Fix the broken relative link (note: bundle cards `<topic>/<slug>/<slug>.md` link "
                "same-bundle files via `./<file>` and sibling cards via `../<other>.md` or "
                "`../../<other-topic>/<other>.md`), symlink, or path issue and call "
                "`submit_knowledge_turn` again."
            ) from error

        cards_before = sum(1 for rel in before_kb_stats if _is_card_rel(rel, before_kb_stats))
        cards_after = sum(1 for rel in after_kb_stats if _is_card_rel(rel, after_kb_stats))
        turn_diff = KnowledgeTurnDiff(
            added=tuple(sorted((*added_kb, *added_ov))),
            modified=tuple(sorted((*modified_kb, *modified_ov))),
            removed=tuple(sorted((*removed_kb, *removed_ov))),
            cards_before=cards_before,
            cards_after=cards_after,
            added_lines=0,
            removed_lines=0,
            unified_diff="",
        )

        self.workflow.refresh_mounted_knowledge_stores()

        self.pending_turn_submission = submission
        self.pending_turn_diff = turn_diff
        return {
            "recorded": True,
            "published": turn_diff.has_changes,
            "target_knowledge_dir": str(target_dir),
            "validated_articles": validated_count,
            "added": list(turn_diff.added),
            "modified": list(turn_diff.modified),
            "removed": list(turn_diff.removed),
        }

    @staticmethod
    def _validate_and_rebuild_target_sync(
        *,
        target_dir: Path,
        paired_overlay_dir: Path | None,
        source_kind: Literal["session", "builtin"],
        visibility: Literal["auto", "public", "private", "session"],
        dirty_kb_rels: Sequence[str] = (),
        removed_kb_rels: Sequence[str] = (),
        dirty_overlay_rels: Sequence[str] = (),
        force_full_validation: bool = False,
    ) -> int:
        has_root_index = (target_dir / INDEX_FILENAME).is_file()
        effective_dirty: Sequence[str] | None = (
            None
            if (force_full_validation or not has_root_index)
            else (dirty_kb_rels if dirty_kb_rels else None)
        )
        validated_count = 0
        if force_full_validation or dirty_kb_rels or not has_root_index:
            rebuild_knowledge_index(target_dir, dirty_paths=effective_dirty)
            entries = validate_knowledge_tree(
                target_dir,
                source=source_kind,
                visibility=visibility,
                dirty_paths=effective_dirty,
            )
            validated_count = len(entries)

        if paired_overlay_dir is not None and paired_overlay_dir.is_dir():
            has_overlay_files = any(paired_overlay_dir.iterdir())
            has_removed_cards = any(
                rel.endswith(".md") and not _is_auto_index_rel(rel) for rel in removed_kb_rels
            )
            if dirty_overlay_rels or (has_removed_cards and has_overlay_files):
                if has_removed_cards:
                    validate_companion_overlay_tree(
                        paired_overlay_dir, base_package_root=target_dir, allow_orphans=True
                    )
                    all_entries = validate_knowledge_tree(
                        target_dir, source=source_kind, visibility=visibility
                    )
                    valid_pairs = {(entry.category, entry.slug) for entry in all_entries}
                    if prune_orphan_companion_overlays(paired_overlay_dir, valid_pairs):
                        validate_companion_overlay_tree(
                            paired_overlay_dir, base_package_root=target_dir
                        )
                    else:
                        remove_directory_tree(paired_overlay_dir, ignore_errors=True)
                else:
                    validate_companion_overlay_tree(
                        paired_overlay_dir, base_package_root=target_dir
                    )
        return validated_count


class KnowledgeWorkflowBase[
    CheckpointT: KnowledgeCheckpointBase,
    LeadT: KnowledgeAgent,
](LeadCheckerPoolWorkflow[CheckpointT, LeadT, LeadT]):
    """Shared base for `sidecar-knowledge-live`, `sidecar-knowledge-distill`, and `sidecar-knowledge-survey`."""

    coordinator_role_cls = KnowledgeCoordinatorAgent
    lead_role_cls: ClassVar[type[BaseAgent]] = KnowledgeAgent
    checker_role_cls: ClassVar[type[BaseAgent]] = KnowledgeAgent
    agent_roles: ClassVar[Mapping[str, type[BaseAgent]]] = {
        KnowledgeCoordinatorAgent.role_name: KnowledgeCoordinatorAgent,
        KnowledgeAgent.role_name: KnowledgeAgent,
    }
    lead_workgroup_name = KNOWLEDGE_WORKGROUP_NAME
    checker_workgroup_name = KNOWLEDGE_WORKGROUP_NAME
    lead_checkpoint_field = "knowledge_name"
    owns_exploration_pool: ClassVar[bool] = False
    companion_role_names: ClassVar[frozenset[str]] = frozenset()
    knowledge: ClassVar[tuple[str | Path, ...]] = (DEFAULT_META_KNOWLEDGE_SLICE,)

    def __init__(
        self,
        config: WorkflowConfig,
        session_directory: Path,
        *,
        cache_directory: Path | None = None,
    ) -> None:
        self._steering_lock = asyncio.Lock()
        self._batch_curation_report_state: dict[str, Any] | None = None
        super().__init__(config, session_directory, cache_directory=cache_directory)
        self.bind_reference_sessions(())
        self.on_session_knowledge_refreshed()

    async def after_run_teardown(self) -> None:
        if (
            not self.storage_abandoned
            and getattr(self, "attached_parent", None) is None
            and self._batch_curation_report_state is not None
        ):
            write_batch_curation_report(self, self._batch_curation_report_state)
        await super().after_run_teardown()

    def bind_reference_sessions(self, reference_sessions: Sequence[ReferenceSession]) -> None:
        if not reference_sessions:
            enclosing = resolve_enclosing_parent_session_dir(self.session_directory)
            if enclosing is not None and not read_persisted_session_references(
                self.session_directory
            ):
                reference_sessions = (ReferenceSession(name=enclosing.name, directory=enclosing),)
        super().bind_reference_sessions(reference_sessions)
        if hasattr(self, "knowledge_store"):
            self.knowledge_store.package_roots = (
                self.effective_knowledge_roots() or self.knowledge_dirs
            )

    def repository_root_or_cwd(self) -> Path:
        for anchor in (self.session_directory, Path.cwd()):
            cur = anchor.expanduser().resolve()
            for candidate in (cur, *cur.parents):
                if (candidate / "pyproject.toml").is_file() or (candidate / ".git").exists():
                    return candidate
        return Path.cwd().resolve()

    def resolve_target_session_dir(self) -> Path:
        resolved = resolve_sidecar_target_session_dir(
            self,
            persist_checkpoint=False,
            fallback_own_session=True,
        )
        assert resolved is not None
        return resolved

    def resolve_all_reference_session_dirs(self) -> tuple[Path, ...]:
        if self.attached_parent is not None:
            return (self.attached_parent.session_directory.resolve(),)
        enclosing = resolve_enclosing_parent_session_dir(self.session_directory)
        sibling_root = enclosing.parent if enclosing is not None else self.session_directory.parent
        raw_refs = (
            [str(ref.directory) for ref in self.reference_sessions]
            or list(read_persisted_session_references(self.session_directory))
            or [r.strip() for r in self.config.references if r and r.strip()]
        )
        dirs: list[Path] = []
        for raw_ref in raw_refs:
            _, _, resolved = resolve_monitored_session_target(sibling_root, raw_ref)
            if resolved.is_dir() and resolved not in dirs:
                dirs.append(resolved)
        if dirs:
            return tuple(dirs)
        target = self.resolve_target_session_dir()
        return (target,) if target.is_dir() else ()

    def resolve_target_knowledge_dir(self) -> Path:
        if self.attached_parent is not None:
            return self.attached_parent.knowledge_store.directory.resolve()
        if saved_out := (self.checkpoint.output_target_dir or "").strip():
            return Path(saved_out).expanduser().resolve()
        rev = self.task.current_task
        env_out = (
            (rev.task_submission.environment_variables.get(KNOWLEDGE_OUTPUT_ENV_VAR) or "").strip()
            if rev is not None
            else ""
        ) or os.environ.get(KNOWLEDGE_OUTPUT_ENV_VAR, "").strip()
        if env_out:
            _, resolved = resolve_knowledge_output_target(
                env_out,
                working_directory=self.repository_root_or_cwd(),
                session_directory=self.session_directory,
            )
            return resolved
        return (self.session_directory / KNOWLEDGE_DIR_NAME).resolve()

    def resolve_paired_overlay_dir(self, target_dir: Path | None = None) -> Path | None:
        effective_target = (
            target_dir.expanduser().resolve()
            if target_dir is not None
            else self.resolve_target_knowledge_dir()
        )
        cand = resolve_sibling_local_overlay_path(effective_target)
        if cand is None:
            return None
        resolved_cand = Path(os.path.abspath(cand.expanduser()))
        if resolved_cand.exists() or resolved_cand.is_symlink():
            return resolved_cand.resolve() if is_companion_overlay_only_dir(resolved_cand) else None
        cur = resolved_cand.parent
        while cur.parent != cur:
            if cur.is_symlink() or cur.is_file():
                return None
            if cur.is_dir() and (
                (cur / INDEX_FILENAME).exists() or (cur / INDEX_FILENAME).is_symlink()
            ):
                return None
            if cur.name == KNOWLEDGE_DIR_NAME and cur.parent.name == "local":
                break
            cur = cur.parent
        return resolved_cand

    def explicitly_mounted_full_general_knowledge(self) -> bool:
        owners = (self, self.attached_parent) if self.attached_parent is not None else (self,)
        raw_specs: list[str] = []
        for wf in owners:
            raw_specs.extend(str(s) for s in wf.config.knowledge)
            if wf.task.current_task is not None:
                raw_specs.extend(wf.task.current_task.task_submission.extra_knowledge)
        return any(
            (tok := piece.strip().strip("/\\").lower()) == DEFAULT_META_KNOWLEDGE_PACKAGE
            or tok.endswith(f"/{DEFAULT_META_KNOWLEDGE_PACKAGE}")
            for raw in raw_specs
            for piece in raw.split(",")
        )

    def inherited_domain_knowledge(self) -> tuple[SnapshottedKnowledge, ...]:
        own_slugs = {kb.slug.lower() for kb in self.session_knowledge}
        candidates = (
            self.attached_parent.session_knowledge
            if self.attached_parent is not None
            else tuple(
                kb
                for ref_dir in self.resolve_all_reference_session_dirs()
                if ref_dir != self.session_directory.resolve() and ref_dir.is_dir()
                for kb in load_snapshotted_session_knowledge(ref_dir)
            )
        )
        by_slug: dict[str, SnapshottedKnowledge] = {}
        order: list[str] = []
        for kb in candidates:
            key = kb.slug.lower()
            if key in own_slugs or not kb.directory.is_dir():
                continue
            existing = by_slug.get(key)
            if existing is None:
                by_slug[key] = kb
                order.append(key)
                continue
            if not existing.subtopics:
                continue
            if not kb.subtopics:
                by_slug[key] = SnapshottedKnowledge(
                    slug=existing.slug,
                    name=existing.name,
                    description=existing.description,
                    entry_count=existing.entry_count,
                    directory=existing.directory,
                    origin=existing.origin,
                    source_directory=existing.source_directory,
                    local_overlay_files=existing.local_overlay_files,
                    subtopics=(),
                )
            else:
                merged_subs = tuple(
                    dict.fromkeys(
                        sub
                        for sub in (*existing.subtopics, *kb.subtopics)
                        if (existing.directory / sub).is_dir()
                    )
                )
                if merged_subs != existing.subtopics:
                    by_slug[key] = SnapshottedKnowledge(
                        slug=existing.slug,
                        name=existing.name,
                        description=existing.description,
                        entry_count=existing.entry_count,
                        directory=existing.directory,
                        origin=existing.origin,
                        source_directory=existing.source_directory,
                        local_overlay_files=existing.local_overlay_files,
                        subtopics=merged_subs,
                    )
        return tuple(by_slug[key] for key in order)

    def effective_knowledge_roots(self) -> tuple[Path, ...]:
        return tuple(
            dict.fromkeys(
                (
                    *super().effective_knowledge_roots(),
                    *(kb.directory for kb in self.inherited_domain_knowledge()),
                )
            )
        )

    def workflow_accessible_directories(self) -> tuple[Path, ...]:
        dirs: list[Path] = [
            *super().workflow_accessible_directories(),
            *(kb.directory for kb in self.inherited_domain_knowledge()),
        ]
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
                        exclude_private_eval=True,
                    )
                )
        target_kb = self.resolve_target_knowledge_dir()
        dirs.append(target_kb if target_kb.is_dir() else target_kb.parent)
        if anchor := locate_public_knowledge_anchor(target_kb):
            base_dir, _ = anchor
            paired_local_root = base_dir / "local"
            if (
                (base_dir / ".git").exists()
                or (base_dir / "pyproject.toml").is_file()
                or paired_local_root.is_dir()
            ):
                dirs.append(paired_local_root)
        return prune_covered_directories(dirs)

    def active_teammate_names(self) -> list[str]:
        """Return active parent `Explorer`/`ResourceManager` member targets (`<wg>/<agent>`) for direct tips."""
        parent = self.attached_parent
        if parent is None:
            return []
        return sorted(
            {
                ag.get_full_name()
                for wg in tuple(parent.workgroups.values())
                if wg.workgroup_name not in (parent.config.GLOBAL_WORKGROUP_NAME, "checkers")
                for ag in tuple(wg.agents.values())
                if ag.role_name
                in ("Explorer", "ResourceManager", "Experimenter", "Maintainer", "Supervisor")
            }
        )

    def extra_prompt_context(self) -> dict[str, Any]:
        parent = self.attached_parent
        inherited: dict[str, Any] = {}
        if parent is not None:
            raw = parent.extra_prompt_context()
            if isinstance(raw, Mapping):
                inherited.update(raw)
        local_session = self.session_directory.expanduser().resolve()
        target_session = self.resolve_target_session_dir()
        effective_owner = parent or self
        research_dir = effective_owner.research_directory.resolve()
        research_repos_dir = effective_owner.research_repos_dir.resolve()
        research_literature_dir = effective_owner.research_literature_dir.resolve()
        target_kb = self.resolve_target_knowledge_dir()
        paired_overlay_dir = self.resolve_paired_overlay_dir(target_kb)
        if parent is not None:
            primary_intent_path = operator_intent_file_path(target_session)
            local_intent: Path | None = None
            ref_intent_paths: list[Path] = []
        else:
            primary_intent_path = operator_intent_file_path(local_session)
            local_intent = None
            ref_intent_paths = [
                cand
                for ref_dir in self.resolve_all_reference_session_dirs()
                if ref_dir != local_session
                and (cand := operator_intent_file_path(ref_dir)).is_file()
            ]
        standards = [
            str(p) for p in resolve_principle_paths(("ui_copy", "code_style", "code_review"))
        ]
        return {
            **inherited,
            "session_directory": self.session_directory,
            "workspaces_directory": self.workspaces_directory,
            "target_session_directory": target_session,
            "target_knowledge_dir": target_kb,
            "target_index_path": (target_kb / INDEX_FILENAME).resolve(),
            "paired_overlay_dir": paired_overlay_dir,
            "shared_docs": self.target_shared_docs(),
            "research_dir": research_dir,
            "research_repos_dir": research_repos_dir,
            "research_literature_dir": research_literature_dir,
            "repos_cache_dir": research_repos_dir,
            "literature_cache_dir": research_literature_dir,
            "infra_dir": (target_session / WorkflowConfig.RUNTIME_DIR_NAME / "infra").resolve(),
            "profiling_dir": (
                target_session / WorkflowConfig.RUNTIME_DIR_NAME / "profiling"
            ).resolve(),
            "resources_dir": (
                target_session / WorkflowConfig.RUNTIME_DIR_NAME / "resources"
            ).resolve(),
            "exploration_map_path": (
                target_session / "explorations" / "exploration_map.md"
            ).resolve(),
            "operator_intent_path": primary_intent_path,
            "local_operator_intent_path": local_intent,
            "reference_operator_intent_paths": ref_intent_paths,
            "article_template_path": knowledge_template_path(language="en"),
            "article_zh_template_path": knowledge_template_path(language="zh"),
            "principle_paths": standards,
        }

    def render_role_prompt(
        self,
        template: str,
        context: Mapping[str, Any] | None = None,
        *,
        exploration_id: str | None = None,
    ) -> str:
        return self.render_attached_sidecar_prompt(
            template,
            context,
            allowed_prefixes=("knowledge/",),
            exploration_id=exploration_id,
            shared_docs=self.target_shared_docs(),
        )

    async def deliver_lead_steering(
        self,
        note: str,
        *,
        interpreted_intent: str | None = None,
        expanded_checks: list[str] | None = None,
    ) -> None:
        from forersi.workflow_runtimes.base_agent import AgentState
        from forersi.workflow_runtimes.handoffs.turn_errors import TURN_RUNTIME_EXCEPTIONS

        cleaned = note.strip()
        merged_msg = format_operator_steering_directive(
            cleaned,
            interpreted_intent=interpreted_intent,
            expanded_checks=expanded_checks,
        )
        steered_in_place = False
        lead_group = self.workgroups.workgroups_by_name.get(self.lead_workgroup_name)
        leads = lead_group.members_of_role(self.lead_role_cls) if lead_group is not None else []
        if merged_msg and leads and leads[0].state == AgentState.RUNNING:
            try:
                steered_in_place = await leads[0].preempt_and_steer(
                    merged_msg,
                    sender=self.coordinator,
                    queue_if_idle=False,
                    preempt_background_wait=True,
                )
            except (TimeoutError, *TURN_RUNTIME_EXCEPTIONS) as error:
                logger.warning("Could not steer {} in place: {}", leads[0].get_full_name(), error)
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
            if merged_msg and not steered_in_place:
                seat = self._lead_logical_seat()
                self.mailbox.enqueue_message(
                    seat,
                    sender="global/coordinator",
                    body=merged_msg,
                    recipient=seat,
                    coalesce_key="operator_steering",
                )
            self.enqueue_lead_wake_reason("operator_steering")
            self.save_checkpoint()
        self.notify_operator_interrupt()

    async def _build_knowledge_step_prompt(
        self,
        agent: LeadT,
        *,
        template_name: str,
        tool_name: str,
        target_dir: Path,
        paired_overlay_dir: Path | None,
        prompt_context: Mapping[str, Any],
    ) -> tuple[str, str | None]:
        agent.refresh_system_prompt()
        agent.sync_accessible_directories()
        pending_steers = [
            msg.body.strip()
            for msg in self.mailbox.peek_pending(self._lead_logical_seat())
            if msg.coalesce_key == "operator_steering" and msg.body.strip()
        ]
        feedback = "\n\n".join(pending_steers) if pending_steers else None
        rendered_body = self.render_role_prompt(
            template_name,
            {
                **prompt_context,
                "target_knowledge_dir": target_dir,
                "target_index_path": (target_dir / INDEX_FILENAME).resolve(),
                "paired_overlay_dir": paired_overlay_dir,
                "steering_feedback": feedback,
                "tool": tool_name,
            },
        )
        user_hdr = self.render_role_prompt(
            "common/user.j2",
            {
                "viewer_workgroup": agent.workgroup.workgroup_name,
                "viewer_member": agent.get_full_name(),
            },
        )
        return merge_prompts([user_hdr, rendered_body]), feedback

    async def execute_knowledge_turn(
        self,
        agent: LeadT,
        *,
        template_name: str,
        prompt_context: Mapping[str, Any],
        expected_tools: ExpectedToolCalls | None = None,
        force_full_validation: bool = False,
    ) -> KnowledgeTurnOutcome:
        """Run one `knowledge-1` turn editing `target_dir` directly with atomic index rebuilds and safe rollback."""
        target_dir = self.resolve_target_knowledge_dir()
        paired_overlay_dir = self.resolve_paired_overlay_dir(target_dir)

        def _stat_target() -> tuple[
            dict[str, tuple[int, int, int]],
            dict[str, tuple[int, int, int]],
        ]:
            kb_stats = stat_knowledge_files(target_dir)
            ov_stats = (
                stat_knowledge_files(paired_overlay_dir)
                if paired_overlay_dir is not None and paired_overlay_dir.is_dir()
                else {}
            )
            return kb_stats, ov_stats

        def _prepare_target() -> tuple[
            dict[str, tuple[int, int, int]],
            dict[str, tuple[int, int, int]],
            dict[str, bytes],
            dict[str, bytes],
        ]:
            if not target_dir.is_dir():
                initialize_empty_knowledge_tree(target_dir)
            kb_stats, ov_stats = _stat_target()
            kb_snapshot = snapshot_knowledge_files(target_dir)
            ov_snapshot = (
                snapshot_knowledge_files(paired_overlay_dir)
                if paired_overlay_dir is not None and paired_overlay_dir.is_dir()
                else {}
            )
            return kb_stats, ov_stats, kb_snapshot, ov_snapshot

        (
            before_kb_stats,
            before_overlay_stats,
            before_kb_snapshot,
            before_overlay_snapshot,
        ) = await asyncio.to_thread(_prepare_target)

        rollback_lock = threading.Lock()
        turn_attempt = 1
        last_rolled_back_attempt = 0

        def _rollback_uncommitted_sync(attempt_id: int) -> None:
            nonlocal last_rolled_back_attempt
            with rollback_lock:
                if last_rolled_back_attempt >= attempt_id:
                    return
                restore_knowledge_files(target_dir, before_kb_snapshot)
                if paired_overlay_dir is not None and (
                    paired_overlay_dir.exists()
                    or paired_overlay_dir.is_symlink()
                    or before_overlay_snapshot
                ):
                    restore_knowledge_files(paired_overlay_dir, before_overlay_snapshot)
                last_rolled_back_attempt = attempt_id

        async def _rollback_uncommitted_async(attempt_id: int) -> None:
            rollback_task = asyncio.create_task(
                asyncio.to_thread(_rollback_uncommitted_sync, attempt_id)
            )
            try:
                await asyncio.shield(rollback_task)
            except BaseException:
                if not rollback_task.done():
                    with suppress(BaseException):
                        await rollback_task
                if not rollback_task.done():
                    with suppress(OSError, ValueError):
                        _rollback_uncommitted_sync(attempt_id)
                raise

        turn_num = self.checkpoint.curation_turn_number + 1
        active_gate = expected_tools or agent.curation_tools
        outbound_prompt, feedback = await self._build_knowledge_step_prompt(
            agent,
            template_name=template_name,
            tool_name="submit_knowledge_turn",
            target_dir=target_dir,
            paired_overlay_dir=paired_overlay_dir,
            prompt_context={**prompt_context, "curation_turn_number": turn_num},
        )

        def _bind_turn_state(target_agent: LeadT) -> None:
            target_agent.active_target_knowledge_dir = target_dir
            target_agent.active_paired_overlay_dir = paired_overlay_dir
            target_agent.active_before_kb_stats = before_kb_stats
            target_agent.active_before_overlay_stats = before_overlay_stats
            target_agent.active_force_full_validation = force_full_validation
            target_agent.pending_turn_submission = None
            target_agent.pending_turn_diff = None

        _bind_turn_state(agent)
        committed = False
        try:
            current_agent = agent
            while True:
                try:
                    ok = await current_agent.request_submission(
                        outbound_prompt,
                        active_gate,
                        retry_prompt=(
                            "Your analysis and edits are already in context: ensure any link/path "
                            "issue is resolved in the target knowledge directory and call "
                            "`submit_knowledge_turn` now."
                        ),
                    )
                    break
                except AgentQuotaExhaustedError as quota_error:
                    failed_over = await self.failover_exhausted_agent(
                        quota_error,
                        required_roles=(type(current_agent),),
                    )
                    if self.attached_parent is not None:
                        await self.attached_parent.agent_scheduler.sync_exhaustion_from(
                            self.agent_scheduler
                        )
                    if not failed_over:
                        raise
                    await _rollback_uncommitted_async(turn_attempt)
                    before_kb_stats, before_overlay_stats = await asyncio.to_thread(_stat_target)
                    turn_attempt += 1
                    ws_id = getattr(self, "active_workspace_id", "")
                    current_agent = await self.ensure_lead_member(ws_id)
                    _bind_turn_state(current_agent)
                    active_gate = expected_tools or current_agent.curation_tools
                    outbound_prompt, feedback = await self._build_knowledge_step_prompt(
                        current_agent,
                        template_name=template_name,
                        tool_name="submit_knowledge_turn",
                        target_dir=target_dir,
                        paired_overlay_dir=paired_overlay_dir,
                        prompt_context={**prompt_context, "curation_turn_number": turn_num},
                    )
            if not ok or current_agent.pending_turn_submission is None:
                raise AgentStepSubmissionError(
                    f"{current_agent.get_full_name()} did not call `submit_knowledge_turn`.",
                    agent=current_agent,
                    step=active_gate.step,
                )
            committed = True
            submission = current_agent.pending_turn_submission
            turn_diff = current_agent.pending_turn_diff or KnowledgeTurnDiff(
                (), (), (), 0, 0, 0, 0, ""
            )
            await self._consume_feedback_and_bump_turn(feedback, turn_num)
            return KnowledgeTurnOutcome(
                submission=submission,
                turn_diff=turn_diff,
                published=turn_diff.has_changes,
                active_agent=current_agent,
            )
        except BaseException:
            if not committed:
                with suppress(BaseException):
                    await _rollback_uncommitted_async(turn_attempt)
                with suppress(OSError, ValueError):
                    _rollback_uncommitted_sync(turn_attempt)
            raise
        finally:
            for target_agent in dict.fromkeys((agent, locals().get("current_agent", agent))):
                target_agent.active_target_knowledge_dir = None
                target_agent.active_paired_overlay_dir = None
                target_agent.active_before_kb_stats = None
                target_agent.active_before_overlay_stats = None
                target_agent.active_force_full_validation = False

    def refresh_mounted_knowledge_stores(self) -> None:
        self.refresh_session_knowledge()
        self.on_session_knowledge_refreshed()
        if self.attached_parent is not None:
            self.attached_parent.refresh_session_knowledge()
            self.attached_parent.on_session_knowledge_refreshed()
            if callable(
                refresh_hook := getattr(self.attached_parent, "request_report_refresh", None)
            ):
                refresh_hook()

    async def _consume_feedback_and_bump_turn(
        self,
        consumed_feedback: str | None,
        turn_num: int,
    ) -> None:
        _ = consumed_feedback
        async with self._steering_lock:
            self.checkpoint.curation_turn_number = max(
                self.checkpoint.curation_turn_number, turn_num
            )
            self.mailbox.ack_pending_by_coalesce_key(
                self._lead_logical_seat(),
                "operator_steering",
            )
            self.save_checkpoint()

    async def run_reviewed_batch_curation(
        self,
        workspace_id: str,
        *,
        template_name: str,
        prompt_context: Mapping[str, Any],
        mode_label: str = "Knowledge curation",
    ) -> list[str]:
        """Delegate crash-safe 2-round blind batch review to `batch_review.py`."""
        return await run_reviewed_batch_curation(
            self,
            workspace_id,
            template_name=template_name,
            prompt_context=prompt_context,
            mode_label=mode_label,
        )


def _extract_knowledge_task_submission(
    task_submission: KnowledgeTaskSubmission | TaskSubmission | Mapping[str, Any] | None,
    submission_file: str | None,
    *,
    session_directory: Path,
) -> tuple[TaskSubmission, str | None]:
    if task_submission is not None and submission_file is not None:
        raise ToolError("Pass either `task_submission` or `submission_file`, not both.")
    if task_submission is None and not submission_file:
        raise ToolError("Provide `task_submission` or `submission_file` to `submit_task`.")

    if submission_file:
        raw_path = Path(submission_file.strip()).expanduser()
        target_path = (
            raw_path.resolve()
            if raw_path.is_absolute()
            else (session_directory.resolve() / raw_path).resolve()
        )
        if not target_path.is_file():
            raise ToolError(f"`submission_file` does not exist on disk: `{target_path}`.")
        try:
            parsed = KnowledgeTaskSubmission.model_validate(
                json.loads(target_path.read_text(encoding="utf-8"))
            )
        except (OSError, UnicodeError, json.JSONDecodeError, ValidationError) as error:
            raise ToolError(f"Invalid `submission_file` `{target_path}`: {error}") from error
    elif isinstance(task_submission, KnowledgeTaskSubmission):
        parsed = task_submission
    elif isinstance(task_submission, TaskSubmission):
        parsed = KnowledgeTaskSubmission.model_validate(task_submission.model_dump())
    else:
        try:
            parsed = KnowledgeTaskSubmission.model_validate(task_submission)
        except ValidationError as error:
            raise ToolError(str(error)) from error

    return TaskSubmission.model_validate(
        parsed.model_dump(exclude={"output_dir"})
    ), parsed.output_dir
