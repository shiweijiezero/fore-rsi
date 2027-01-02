# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Shared `Knowledge` role agents, 5-tier output resolution, and direct atomic wiki curation."""

from __future__ import annotations

import asyncio
import json
import os
import re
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
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    prune_covered_directories,
    read_json_object,
    remove_directory_tree,
    write_private_bytes,
    write_private_json,
    write_private_text,
)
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
from forersi.workflow_runtimes.exploration_pool.git_lineage import resolve_node_snapshot_ref
from forersi.workflow_runtimes.exploration_pool.record_markdown import (
    resolve_item_knowledge_refs,
)
from forersi.workflow_runtimes.exploration_pool.task import TaskSubmission
from forersi.workflow_runtimes.handoffs.turn_errors import (
    AgentQuotaExhaustedError,
    AgentStepSubmissionError,
)
from forersi.workflow_runtimes.knowledge.research_corpus import research_manifest_path
from forersi.workflow_runtimes.knowledge.resolver import (
    KnowledgeOutputScope,
    SnapshottedKnowledge,
    load_snapshotted_session_knowledge,
    parse_knowledge_slice_spec,
    resolve_knowledge_output_target,
)
from forersi.workflow_runtimes.knowledge.search import (
    resolve_knowledge_search_session_dir,
    sync_knowledge_search_index,
)
from forersi.workflow_runtimes.knowledge.session_briefs import (
    TARGET_PROFILE_FILENAME,
    resolve_session_brief_path,
)
from forersi.workflow_runtimes.knowledge.store import (
    FENCE_RE,
    INDEX_FILENAME,
    KNOWLEDGE_DIR_NAME,
    KnowledgeTurnDiff,
    _is_auto_index_rel,
    _is_card_rel,
    cleanup_knowledge_bytecode_artifacts,
    find_enclosing_companion_card,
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

KNOWLEDGE_WORKGROUP_NAME = "knowledge"
LOCAL_OVERLAY_SNAPSHOT_PREFIX = "__local_overlay__/"
KNOWLEDGE_OUTPUT_ENV_VAR = "FORERSI_KNOWLEDGE_OUTPUT"
BATCH_REVIEW_STATE_FILENAME = "batch_review_state.json"
BATCH_REVIEW_BASELINE_DIRNAME = "batch_review_baseline"
DEFAULT_META_KNOWLEDGE_PACKAGE = "general"
DEFAULT_META_KNOWLEDGE_SUBTOPIC = "research-and-learning"
DEFAULT_META_KNOWLEDGE_SLICE = f"{DEFAULT_META_KNOWLEDGE_PACKAGE}/{DEFAULT_META_KNOWLEDGE_SUBTOPIC}"

__all__ = [
    "DEFAULT_META_KNOWLEDGE_SLICE",
    "KNOWLEDGE_OUTPUT_ENV_VAR",
    "KNOWLEDGE_WORKGROUP_NAME",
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


class KnowledgeTurnSubmission(BaseModel):
    """Structured turn exit payload submitted via `submit_knowledge_turn`."""

    model_config = ConfigDict(extra="forbid")

    summary: RequiredText = Field(
        description=(
            "Concise factual summary of articles merged, split, rewritten, added, or retired "
            "(or why zero durable cards warranted change), noting conditioned premise boundaries "
            "and any teammates notified via direct message."
        )
    )
    inspected_primary_paths: list[RequiredText] = Field(
        min_length=1,
        description=(
            "Primary on-disk evidence files inspected firsthand during this turn (workspace source "
            "modules, raw `artifacts/`, raw transcripts, or unpacked papers/cloned repos in "
            "`<session>/runtime/research/{literature,repos}/`)."
        ),
    )


class BatchKnowledgeReviewSubmission(BaseModel):
    """Structured batch blind-review verdict submitted via `submit_batch_knowledge_review`."""

    model_config = ConfigDict(extra="forbid")

    verdict: Literal["approve", "revise", "reject"] = Field(
        description=(
            "Batch review verdict: `approve` retains all cards in the batch; `revise` (round 1 only) "
            "returns the whole issue list to `knowledge-1` for one single revision pass; `reject` "
            "(or any non-approve on final round 2) drops the listed `rejected_cards` cleanly."
        )
    )
    summary: RequiredText = Field(
        description="Concise factual verdict summarizing what passed primary-source and card-quality checks."
    )
    issues: list[RequiredText] = Field(
        default_factory=list,
        description=(
            "Concrete factual, math/code, or standalone-quality defects found across the batch "
            "(required when `verdict` is `revise` or `reject`)."
        ),
    )
    rejected_cards: list[RequiredText] = Field(
        default_factory=list,
        description=(
            "Relative card paths under `target_knowledge_dir` (for example `kernels/flash-attn.md`) "
            "that failed review and should be fixed (round 1) or dropped cleanly (round 2)."
        ),
    )


class KnowledgeTurnOutcome(BaseModel):
    """Outcome of one `execute_knowledge_turn` direct curation and atomic index rebuild cycle."""

    model_config = ConfigDict(extra="forbid", arbitrary_types_allowed=True)

    submission: KnowledgeTurnSubmission
    turn_diff: KnowledgeTurnDiff
    published: bool
    active_agent: Any | None = None


type _FileStatMap = Mapping[str, tuple[int, int, int]]

MAX_KNOWLEDGE_CARD_UTF8_BYTES = 25 * 1024


def _is_bundle_card_rel(rel_posix: str) -> bool:
    """Return `True` when `rel_posix` is a `<topic/...>/<slug>/<slug>.md` page-bundle card."""
    parts = rel_posix.split("/")
    return (
        len(parts) >= 3
        and parts[-1].endswith(".md")
        and parts[-1] != INDEX_FILENAME
        and parts[-2] == parts[-1].removesuffix(".md")
    )


def _card_bundle_dir_rel(rel_posix: str, *, is_bundle: bool | None = None) -> str:
    """Return `<topic/...>/<slug>` directory relpath for either a bundle or single-file card."""
    effective_bundle = _is_bundle_card_rel(rel_posix) if is_bundle is None else is_bundle
    if effective_bundle:
        return "/".join(rel_posix.split("/")[:-1])
    return rel_posix.removesuffix(".md")


def _find_oversized_knowledge_cards(
    kb_dir: Path,
    dirty_kb_rels: Sequence[str],
    *,
    max_bytes: int = MAX_KNOWLEDGE_CARD_UTF8_BYTES,
) -> list[tuple[str, int]]:
    """Return `(rel_path, utf8_bytes)` for any touched main card `.md` exceeding `max_bytes`."""
    resolved_root = kb_dir.expanduser().resolve()
    oversized: list[tuple[str, int]] = []
    for rel in dirty_kb_rels:
        if not rel.endswith(".md") or _is_auto_index_rel(rel):
            continue
        candidate = (resolved_root / rel).resolve(strict=False)
        if not candidate.is_file():
            continue
        # Companion Markdown docs inside `<topic>/<slug>/` (both `<slug>/<slug>.md` bundles and
        # legacy `<slug>.md` + `<slug>/` layouts, at any nesting depth) are exempt from the 25 KiB card cap.
        if find_enclosing_companion_card(candidate, resolved_root) is not None:
            continue
        size = candidate.stat().st_size
        if size > max_bytes:
            oversized.append((rel, size))
    return oversized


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


def _resolve_existing_primary_path(raw_path: str, search_roots: Sequence[Path]) -> Path | None:
    """Resolve `raw_path` directly or relative to `search_roots`."""
    cand = Path(raw_path).expanduser()
    if cand.is_absolute():
        return cand if cand.exists() else None
    for root in search_roots:
        resolved = (root / cand).resolve()
        if resolved.exists():
            return resolved
    cwd_resolved = cand.resolve()
    return cwd_resolved if cwd_resolved.exists() else None


def _research_search_roots(workflow: KnowledgeWorkflowBase[Any, Any]) -> tuple[Path, ...]:
    """Return ordered session-scoped `runtime/research/` roots ahead of `shared_cache.root`."""
    effective_owner = workflow.attached_parent or workflow
    target_session = workflow.resolve_target_session_dir()
    target_research = (target_session / WorkflowConfig.RUNTIME_DIR_NAME / "research").resolve()
    return tuple(
        dict.fromkeys(
            (
                effective_owner.research_repos_dir.resolve(),
                effective_owner.research_literature_dir.resolve(),
                effective_owner.research_directory.resolve(),
                workflow.research_repos_dir.resolve(),
                workflow.research_literature_dir.resolve(),
                workflow.research_directory.resolve(),
                (target_research / "repos").resolve(),
                (target_research / "literature").resolve(),
                target_research,
                workflow.shared_cache.root.resolve(),
            )
        )
    )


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
        elif snap := resolve_node_snapshot_ref(pool, eid):
            coords.append(f"git_ref `{snap.ref_name}`")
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
                "; author claimed disproved knowledge card(s) (verify firsthand in raw code and "
                "artifacts before narrowing or repairing): "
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
    enables_knowledge_search = True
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

    def knowledge_search_specs(self) -> tuple[tuple[Path, str, str], ...]:
        """Search published target wiki (`session`) plus mounted reference slices (`mounted`)."""
        specs: list[tuple[Path, str, str]] = []
        seen: set[Path] = set()
        primary = (
            (self.active_target_knowledge_dir or self.workflow.resolve_target_knowledge_dir())
            .expanduser()
            .resolve()
        )
        if primary.is_dir() and not primary.is_symlink():
            seen.add(primary)
            specs.append((primary, "session", "session"))
        for kb, sub, focus_dir in self.mounted_knowledge_slices():
            resolved = focus_dir.expanduser().resolve()
            if resolved.is_dir() and not resolved.is_symlink() and resolved not in seen:
                seen.add(resolved)
                pkg_label = f"{kb.slug}/{sub}" if sub else kb.slug
                specs.append((resolved, "mounted", pkg_label))
        return tuple(specs)

    def knowledge_search_roots(self) -> tuple[Path, ...]:
        """Search target wiki plus mounted reference packages."""
        return tuple(root for root, _, _ in self.knowledge_search_specs())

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
        """Inject `meta_knowledge_dir` on top of `BaseAgent.refresh_system_prompt`."""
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
        summary: Annotated[
            str,
            Field(
                min_length=1,
                description=(
                    "Concise factual summary of 9-section articles merged, rewritten, added, or "
                    "deleted (or why zero durable cards warranted change)."
                ),
            ),
        ],
        inspected_primary_paths: Annotated[
            list[str],
            Field(
                min_length=1,
                description=(
                    "Existing primary on-disk evidence files inspected firsthand during this turn "
                    "(workspace source modules, raw `artifacts/`, raw transcripts, or cloned repos "
                    "/ unpacked literature in `runtime/research/`)."
                ),
            ),
        ],
    ) -> dict[str, object]:
        """Validate symlinks/links/25KB cap directly on target `knowledge/`, rebuild indexes, and sync FTS5."""
        self.require_tool_submission("submit_knowledge_turn")
        try:
            submission = KnowledgeTurnSubmission(
                summary=summary,
                inspected_primary_paths=inspected_primary_paths,
            )
        except ValidationError as error:
            raise ToolError(str(error)) from error

        target_dir = (
            self.active_target_knowledge_dir or self.workflow.resolve_target_knowledge_dir()
        )
        paired_overlay = self.active_paired_overlay_dir
        search_roots = tuple(
            dict.fromkeys(
                (
                    self.workflow.resolve_target_session_dir(),
                    *_research_search_roots(self.workflow),
                    target_dir,
                    self.workflow.session_directory,
                    Path.cwd(),
                )
            )
        )
        for raw_path in submission.inspected_primary_paths:
            if _resolve_existing_primary_path(raw_path, search_roots) is None:
                raise ToolError(
                    f"`inspected_primary_paths` entry `{raw_path}` does not exist on disk."
                )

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
            before_kb_stats,
            after_kb_stats,
            include_auto_index=False,
        )
        idx_add, idx_mod, idx_rem = _diff_stat_maps(
            before_kb_stats,
            after_kb_stats,
            include_auto_index=True,
        )
        hand_edited_indexes = [
            rel for rel in (*idx_add, *idx_mod, *idx_rem) if _is_auto_index_rel(rel)
        ]
        dirty_kb_rels = sorted({*added_kb, *modified_kb, *removed_kb, *hand_edited_indexes})
        added_ov, modified_ov, removed_ov = _diff_stat_maps(
            before_overlay_stats,
            after_overlay_stats,
            include_auto_index=True,
        )
        dirty_overlay_rels = sorted({*added_ov, *modified_ov, *removed_ov})

        force_full = bool(self.active_force_full_validation)
        if oversized_cards := await asyncio.to_thread(
            _find_oversized_knowledge_cards,
            target_dir,
            sorted(after_kb_stats) if force_full else dirty_kb_rels,
        ):
            details = ", ".join(f"`{rel}` ({sz:,} UTF-8 bytes)" for rel, sz in oversized_cards)
            raise ToolError(
                f"Knowledge card size limit ({MAX_KNOWLEDGE_CARD_UTF8_BYTES:,} UTF-8 bytes / 25 KB) "
                f"exceeded by: {details}. Measure UTF-8 bytes (`len(text.encode('utf-8'))`, not "
                "character count). Split distinct sub-mechanisms, paradigms, or failure families "
                "into focused single-topic sibling cards cross-linked via `Related Work` (and prune "
                "superseded trial chronicles) rather than compressing unrelated topics into one dense "
                "card, then call `submit_knowledge_turn` again."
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

        if dirty_kb_rels or force_full:
            with suppress(OSError, sqlite3.Error, ValueError):
                await asyncio.to_thread(
                    sync_knowledge_search_index,
                    target_dir,
                    session_directory=resolve_knowledge_search_session_dir(self.workflow),
                    dirty_paths=None if force_full else dirty_kb_rels,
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
        """Atomically rebuild recursive `index.md` files and enforce symlink/link/Markdown bounds directly."""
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
                        paired_overlay_dir,
                        base_package_root=target_dir,
                        allow_orphans=True,
                    )
                    all_entries = validate_knowledge_tree(
                        target_dir,
                        source=source_kind,
                        visibility=visibility,
                    )
                    valid_pairs = {(entry.category, entry.slug) for entry in all_entries}
                    if prune_orphan_companion_overlays(paired_overlay_dir, valid_pairs):
                        validate_companion_overlay_tree(
                            paired_overlay_dir,
                            base_package_root=target_dir,
                        )
                    else:
                        remove_directory_tree(paired_overlay_dir, ignore_errors=True)
                else:
                    validate_companion_overlay_tree(
                        paired_overlay_dir,
                        base_package_root=target_dir,
                    )
        return validated_count


class KnowledgeCheckerAgent(BaseAgent):
    """Independent zero-context read-only `Checker` performing whole-batch review for `distill` & `survey`."""

    role_name = "Checker"
    mounts_session_skills = False
    mounts_session_knowledge = False
    enables_knowledge_search = False
    allows_team_messaging = False
    review_tools = ExpectedToolCalls(
        step="batch_blind_review",
        tools=frozenset({"submit_batch_knowledge_review"}),
    )

    def __init__(
        self,
        agent_name: str,
        workgroup: Workgroup,
        agent_config: AgentConfig,
        *,
        workflow: KnowledgeWorkflowBase[Any, Any],
    ) -> None:
        self.workflow = workflow
        self.pending_review: BatchKnowledgeReviewSubmission | None = None
        self.active_review_target_dir: Path | None = None
        self.active_reviewable_cards: tuple[str, ...] = ()
        self.active_review_known_paths: frozenset[str] = frozenset()
        self.active_review_topic_dirs: frozenset[str] = frozenset()
        super().__init__(
            agent_name,
            workgroup,
            agent_config,
            workflow=workflow,
            tools=(register_agent_tool(self.submit_batch_knowledge_review),),
        )
        self.refresh_system_prompt()

    async def submit_batch_knowledge_review(
        self,
        verdict: Literal["approve", "revise", "reject"],
        summary: str,
        issues: list[str] | None = None,
        rejected_cards: list[str] | None = None,
    ) -> dict[str, object]:
        """Submit one whole-batch blind review verdict for all newly added, modified, or removed cards."""
        self.require_tool_submission("submit_batch_knowledge_review")
        try:
            parsed = BatchKnowledgeReviewSubmission(
                verdict=verdict,
                summary=summary,
                issues=issues or [],
                rejected_cards=rejected_cards or [],
            )
        except ValidationError as error:
            raise ToolError(str(error)) from error
        if parsed.verdict in ("revise", "reject") and not parsed.issues:
            raise ToolError(
                f"Verdict `{parsed.verdict}` requires at least one concrete item in `issues`."
            )
        if parsed.rejected_cards and self.active_review_target_dir is not None:
            normalized_rejected, unmatched = self.workflow._resolve_and_validate_rejected_cards(
                parsed.rejected_cards,
                target_kb_dir=self.active_review_target_dir,
                reviewable_cards=self.active_reviewable_cards,
                known_paths=self.active_review_known_paths,
                topic_dir_prefixes=self.active_review_topic_dirs,
            )
            if unmatched:
                raise ToolError(
                    f"`rejected_cards` contains path(s) that do not match any card changed in this "
                    f"batch: {unmatched!r} (valid reviewable cards: {list(self.active_reviewable_cards)!r})."
                )
            parsed = parsed.model_copy(update={"rejected_cards": normalized_rejected})
        self.pending_review = parsed
        return {
            "recorded": True,
            "verdict": parsed.verdict,
            "issues": len(parsed.issues),
            "rejected_cards": list(parsed.rejected_cards),
        }


# ------------------------------------------------------------------
# Shared `KnowledgeWorkflowBase` with direct atomic index rebuilds
# ------------------------------------------------------------------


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
        """Write a concise user-facing `<session>/report.md` for standalone batch curation runs."""
        if (
            not self.storage_abandoned
            and getattr(self, "attached_parent", None) is None
            and self._batch_curation_report_state is not None
        ):
            self._write_batch_curation_report(self._batch_curation_report_state)
        await super().after_run_teardown()

    def _write_batch_curation_report(self, state: Mapping[str, Any]) -> None:
        """Atomically write `<session>/report.md` summarizing retained and dropped batch cards."""
        mode_label = str(state.get("mode_label") or "Knowledge curation")
        target_dir = str(state.get("target_knowledge_dir") or self.resolve_target_knowledge_dir())
        review_rounds = int(state.get("review_rounds") or 0)
        retained_added = [str(x) for x in state.get("retained_added", ())]
        retained_modified = [str(x) for x in state.get("retained_modified", ())]
        retained_removed = [str(x) for x in state.get("retained_removed", ())]
        dropped_cards = [str(x) for x in state.get("dropped_cards", ())]
        drop_reasons = [str(x) for x in state.get("drop_reasons", ())]
        review_summary = str(state.get("review_summary") or "").strip()

        goal_text = ""
        if self.task.current_task is not None:
            goal_text = (self.task.current_task.task_submission.goal or "").strip()

        lines: list[str] = [f"# {mode_label} Summary", ""]
        if goal_text:
            lines.append(f"- Goal: {goal_text}")
        lines.append(f"- Target knowledge directory: `{target_dir}`")
        if review_rounds > 0:
            lines.append(f"- Blind review rounds completed: {review_rounds}")
        else:
            lines.append("- Blind review: skipped (no independent Checker quota allocated)")
        if review_summary:
            lines.append(f"- Review summary: {review_summary}")
        lines.append("")

        lines.append("## Retained Knowledge Changes")
        lines.append("")
        if retained_added:
            lines.append(f"- Added ({len(retained_added)}):")
            lines.extend(f"  - `{rel}`" for rel in retained_added)
        if retained_modified:
            lines.append(f"- Modified ({len(retained_modified)}):")
            lines.extend(f"  - `{rel}`" for rel in retained_modified)
        if retained_removed:
            lines.append(f"- Removed ({len(retained_removed)}):")
            lines.extend(f"  - `{rel}`" for rel in retained_removed)
        if not (retained_added or retained_modified or retained_removed):
            lines.append("- No net retained card changes in this run.")
        lines.append("")

        if dropped_cards:
            lines.append("## Dropped Cards (Failed Final Blind Review)")
            lines.append("")
            lines.append(
                "These cards failed the final independent blind review and were removed or "
                "rolled back cleanly so the target knowledge tree and `index.md` remain clean:"
            )
            lines.append("")
            lines.extend(f"- `{rel}`" for rel in dropped_cards)
            if drop_reasons:
                lines.append("")
                lines.append("Review issues cited:")
                lines.extend(f"- {reason}" for reason in drop_reasons)
            lines.append("")

        write_private_text(self.overview_report_path, "\n".join(lines).rstrip() + "\n")

    def bind_reference_sessions(self, reference_sessions: Sequence[ReferenceSession]) -> None:
        """Bind `--reference` sessions, defaulting to the enclosing parent session under `subworkflows/`."""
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
        """Return enclosing repository root when detectable, else `Path.cwd()`."""
        for anchor in (self.session_directory, Path.cwd()):
            cur = anchor.expanduser().resolve()
            for candidate in (cur, *cur.parents):
                if (candidate / "pyproject.toml").is_file() or (candidate / ".git").exists():
                    return candidate
        return Path.cwd().resolve()

    def resolve_target_session_dir(self) -> Path:
        """Resolve attached parent, `--reference` session, enclosing parent, or own session."""
        resolved = resolve_sidecar_target_session_dir(
            self,
            persist_checkpoint=False,
            fallback_own_session=True,
        )
        assert resolved is not None
        return resolved

    def resolve_all_reference_session_dirs(self) -> tuple[Path, ...]:
        """Return all bound `--reference` session directories (or `resolve_target_session_dir()`)."""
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
        """Resolve the 5-tier target knowledge directory purely read-only."""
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
        """Return `<base>/local/knowledge/[<group>/]<pkg>` companion overlay path for public `target_dir`."""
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
        """Return `True` when CLI `--knowledge`, parent session, or `extra_knowledge` mounted full `general`."""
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
        """Return read-only domain packages from `runtime/knowledge/` (merging same-slug `subtopics`)."""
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
        """Include built-in meta-knowledge snapshot plus any `attached_parent` / `--reference` domain snapshots."""
        return tuple(
            dict.fromkeys(
                (
                    *super().effective_knowledge_roots(),
                    *(kb.directory for kb in self.inherited_domain_knowledge()),
                )
            )
        )

    def workflow_accessible_directories(self) -> tuple[Path, ...]:
        """Grant native tool access to `<session>`, `<target_knowledge_dir>`, and session research."""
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
        """Expose target knowledge paths, reference sessions, and principle guides to `.j2` prompts."""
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
        # Standalone `distill`/`survey`/`live` always own their own user charter; never let a
        # `--reference` session's old charter override the current session's user intent.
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
            "research_manifest_path": research_manifest_path(effective_owner.session_directory),
            "repos_cache_dir": research_repos_dir,
            "literature_cache_dir": research_literature_dir,
            "target_profile_path": resolve_session_brief_path(
                target_session, TARGET_PROFILE_FILENAME
            ),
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
        """Render `template` across optional parent overlay roots and own `prompts_dirs`."""
        return self.render_attached_sidecar_prompt(
            template,
            context,
            allowed_prefixes=("common/", "knowledge/", "checker/"),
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
        """Persist `steer_knowledge` intent, preempt an active `knowledge-1` turn, or queue once."""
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
                existing = (self.checkpoint.pending_feedback or "").strip()
                blocks = {blk.strip() for blk in existing.split("\n\n") if blk.strip()}
                if merged_msg not in blocks:
                    self.checkpoint.pending_feedback = (
                        f"{existing}\n\n{merged_msg}".strip() if existing else merged_msg
                    )
            if "operator_steering" not in self.checkpoint.pending_wake_reasons:
                self.checkpoint.pending_wake_reasons.append("operator_steering")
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
        feedback = (self.checkpoint.pending_feedback or "").strip() or None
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
        search_session_dir = resolve_knowledge_search_session_dir(self)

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
                with suppress(OSError, sqlite3.Error, ValueError):
                    sync_knowledge_search_index(
                        target_dir,
                        session_directory=search_session_dir,
                    )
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
        """Refresh session `KnowledgeStore` views and trigger `report.md` / `exploration_map.md` republish."""
        self.refresh_session_knowledge()
        self.on_session_knowledge_refreshed()
        if self.attached_parent is not None:
            self.attached_parent.refresh_session_knowledge()
            self.attached_parent.on_session_knowledge_refreshed()
            if callable(
                refresh_hook := getattr(self.attached_parent, "request_report_refresh", None)
            ):
                refresh_hook()

    def consume_pending_feedback_blocks(self, consumed_feedback: str | None) -> bool:
        """Subtract `consumed_feedback` paragraph blocks in place without clobbering mid-turn steers."""
        if not consumed_feedback or not self.checkpoint.pending_feedback:
            return False
        consumed_blocks = {blk.strip() for blk in consumed_feedback.split("\n\n") if blk.strip()}
        if not consumed_blocks:
            return False
        remaining = [
            blk.strip()
            for blk in self.checkpoint.pending_feedback.strip().split("\n\n")
            if blk.strip() and blk.strip() not in consumed_blocks
        ]
        next_feedback = "\n\n".join(remaining) or None
        if next_feedback == self.checkpoint.pending_feedback:
            return False
        self.checkpoint.pending_feedback = next_feedback
        return True

    async def _consume_feedback_and_bump_turn(
        self,
        consumed_feedback: str | None,
        turn_num: int,
    ) -> None:
        async with self._steering_lock:
            self.checkpoint.curation_turn_number = max(
                self.checkpoint.curation_turn_number,
                turn_num,
            )
            self.consume_pending_feedback_blocks(consumed_feedback)
            self.save_checkpoint()

    async def _close_checker_members(self) -> None:
        """Close any resident Checker conversation so every batch blind review starts at zero history."""
        group = self.workgroups.workgroups_by_name.get(self.checker_workgroup_name)
        if group is not None and group.agents:
            await group.close_members()

    def _has_declared_checker_quota(self) -> bool:
        """Return `True` when an independent `Checker` role was configured with positive quota."""
        if self.checker_role_cls is self.lead_role_cls:
            return False
        declared = self.agent_scheduler.declared_role_quotas_snapshot().get(
            self.checker_role_cls, {}
        )
        return any(q == "unlimited" or int(q) > 0 for q in declared.values())

    async def _execute_batch_blind_review(
        self,
        workspace_id: str,
        *,
        round_number: int,
        is_final_review: bool,
        target_kb_dir: Path,
        batch_added_cards: Sequence[str],
        batch_modified_cards: Sequence[str],
        batch_removed_cards: Sequence[str],
        evidence_context: Mapping[str, Any],
        known_paths: frozenset[str] = frozenset(),
        topic_dir_prefixes: frozenset[str] = frozenset(),
    ) -> BatchKnowledgeReviewSubmission | None:
        """Run one fresh zero-context whole-batch blind review via `KnowledgeCheckerAgent`."""
        if self.checker_role_cls is self.lead_role_cls:
            return None
        if not self.agent_scheduler.has_healthy_role_quota(self.checker_role_cls):
            if self._has_declared_checker_quota():
                raise AgentQuotaExhaustedError(
                    f"Checker quota exhausted before batch knowledge blind review #{round_number}; "
                    "pausing cleanly for quota recovery without approving unreviewed cards.",
                    quota_reported=True,
                )
            return None

        reviewable_cards = tuple(
            sorted({*batch_added_cards, *batch_modified_cards, *batch_removed_cards})
        )

        def _bind_checker_review_context(target_checker: KnowledgeCheckerAgent) -> None:
            target_checker.active_review_target_dir = target_kb_dir
            target_checker.active_reviewable_cards = reviewable_cards
            target_checker.active_review_known_paths = known_paths
            target_checker.active_review_topic_dirs = topic_dir_prefixes
            target_checker.pending_review = None

        # Zero-context invariant: every batch review starts in a brand-new Checker conversation.
        await self._close_checker_members()
        checker = await self.ensure_role_member(
            workspace_id,
            workgroup_name=self.checker_workgroup_name,
            role_cls=self.checker_role_cls,
            peer_workgroup_name=self.lead_workgroup_name,
            peer_cls=self.lead_role_cls,
            saved_name=None,
        )
        assert isinstance(checker, KnowledgeCheckerAgent)
        checker.refresh_system_prompt()
        checker.sync_accessible_directories()
        _bind_checker_review_context(checker)

        prompt_body = self.render_role_prompt(
            "checker/review_batch.j2",
            {
                **evidence_context,
                "review_round": round_number,
                "is_final_review": is_final_review,
                "target_knowledge_dir": target_kb_dir,
                "target_index_path": (target_kb_dir / INDEX_FILENAME).resolve(),
                "batch_added_cards": list(batch_added_cards),
                "batch_modified_cards": list(batch_modified_cards),
                "batch_removed_cards": list(batch_removed_cards),
                "tool": "submit_batch_knowledge_review",
            },
        )
        user_hdr = self.render_role_prompt(
            "common/user.j2",
            {
                "viewer_workgroup": checker.workgroup.workgroup_name,
                "viewer_member": checker.get_full_name(),
            },
        )
        outbound = merge_prompts([user_hdr, prompt_body])
        current_checker: KnowledgeCheckerAgent = checker
        try:
            while True:
                try:
                    ok = await current_checker.request_submission(
                        outbound,
                        current_checker.review_tools,
                        retry_prompt=(
                            "Your whole-batch audit findings are already in context: call "
                            "`submit_batch_knowledge_review` now with your verdict and concrete issues."
                        ),
                    )
                    break
                except AgentQuotaExhaustedError as quota_error:
                    failed_over = await self.failover_exhausted_agent(
                        quota_error,
                        required_roles=(KnowledgeCheckerAgent,),
                    )
                    if not failed_over:
                        logger.warning(
                            "Checker quota exhausted during batch knowledge review #{} on {}; "
                            "pausing cleanly instead of approving unreviewed cards.",
                            round_number,
                            self.session_directory,
                        )
                        raise
                    await self._close_checker_members()
                    next_checker = await self.ensure_role_member(
                        workspace_id,
                        workgroup_name=self.checker_workgroup_name,
                        role_cls=self.checker_role_cls,
                        peer_workgroup_name=self.lead_workgroup_name,
                        peer_cls=self.lead_role_cls,
                        saved_name=None,
                    )
                    assert isinstance(next_checker, KnowledgeCheckerAgent)
                    current_checker = next_checker
                    current_checker.refresh_system_prompt()
                    current_checker.sync_accessible_directories()
                    _bind_checker_review_context(current_checker)
            if not ok or current_checker.pending_review is None:
                raise AgentStepSubmissionError(
                    f"{current_checker.get_full_name()} did not call `submit_batch_knowledge_review`.",
                    agent=current_checker,
                    step="batch_blind_review",
                )
            return current_checker.pending_review
        finally:
            current_checker.active_review_target_dir = None
            current_checker.active_reviewable_cards = ()
            current_checker.active_review_known_paths = frozenset()
            current_checker.active_review_topic_dirs = frozenset()
            await self._close_checker_members()

    @staticmethod
    def _capture_target_snapshot_sync(
        target_kb_dir: Path,
        paired_overlay_dir: Path | None,
    ) -> dict[str, bytes]:
        """Snapshot pre-run file bytes so final-review rejections roll back modified cards cleanly."""
        if not target_kb_dir.is_dir():
            return {}
        out: dict[str, bytes] = {
            rel: data
            for rel, data in snapshot_knowledge_files(target_kb_dir).items()
            if not _is_auto_index_rel(rel)
        }
        if paired_overlay_dir is not None and paired_overlay_dir.is_dir():
            for rel, data in snapshot_knowledge_files(paired_overlay_dir).items():
                if not _is_auto_index_rel(rel):
                    out[f"{LOCAL_OVERLAY_SNAPSHOT_PREFIX}{rel}"] = data
        return out

    @classmethod
    def _resolve_and_validate_rejected_cards(
        cls,
        raw_rejected: Sequence[str],
        *,
        target_kb_dir: Path,
        reviewable_cards: Sequence[str],
        known_paths: frozenset[str] = frozenset(),
        topic_dir_prefixes: frozenset[str] = frozenset(),
    ) -> tuple[list[str], list[str]]:
        """Normalize reviewer `rejected_cards` (stripping backticks/`./`, mapping companions) and collect misses."""
        resolved_target = target_kb_dir.expanduser().resolve()
        reviewable_set = set(reviewable_cards)
        all_known = set(known_paths) | reviewable_set
        topic_dirs = set(topic_dir_prefixes)
        normalized: list[str] = []
        unmatched: list[str] = []
        for raw in raw_rejected:
            cleaned = str(raw or "").strip().strip("`'\"").strip().replace("\\", "/")
            if not cleaned:
                continue
            cand_path = Path(cleaned)
            if cand_path.is_absolute():
                with suppress(ValueError):
                    cleaned = (
                        cand_path.resolve(strict=False).relative_to(resolved_target).as_posix()
                    )
            while cleaned.startswith("./"):
                cleaned = cleaned[2:]
            cleaned = cleaned.strip("/")
            if cleaned.startswith(f"{resolved_target.name}/"):
                maybe = cleaned.removeprefix(f"{resolved_target.name}/")
                if (
                    maybe in reviewable_set
                    or maybe in all_known
                    or (resolved_target / maybe).exists()
                ):
                    cleaned = maybe
            resolved_card: str | None = None
            if cleaned in reviewable_set:
                resolved_card = cleaned
            else:
                if not cleaned.endswith(".md"):
                    slug = cleaned.rsplit("/", 1)[-1]
                    bundle_cand = f"{cleaned}/{slug}.md"
                    if bundle_cand in reviewable_set:
                        resolved_card = bundle_cand
                    elif f"{cleaned}.md" in reviewable_set:
                        resolved_card = f"{cleaned}.md"
                else:
                    base = cleaned.removesuffix(".md")
                    slug = base.rsplit("/", 1)[-1]
                    bundle_cand = f"{base}/{slug}.md"
                    if bundle_cand in reviewable_set:
                        resolved_card = bundle_cand
                if resolved_card is None:
                    owner = cls._resolve_owning_card_rel(
                        cleaned,
                        all_known_paths=all_known,
                        topic_dir_prefixes=topic_dirs,
                    )
                    if owner is not None and owner in reviewable_set:
                        resolved_card = owner
            if resolved_card is not None:
                if resolved_card not in normalized:
                    normalized.append(resolved_card)
            else:
                unmatched.append(raw)
        return normalized, unmatched

    @classmethod
    def _normalize_rejected_card_rels(
        cls,
        raw_rejected: Sequence[str],
        *,
        target_kb_dir: Path,
        touched_cards: Sequence[str],
        known_paths: frozenset[str] = frozenset(),
        topic_dir_prefixes: frozenset[str] = frozenset(),
    ) -> list[str]:
        """Normalize reviewer `rejected_cards` onto relative paths inside `target_kb_dir` (single or bundle)."""
        normalized, _ = cls._resolve_and_validate_rejected_cards(
            raw_rejected,
            target_kb_dir=target_kb_dir,
            reviewable_cards=touched_cards,
            known_paths=known_paths,
            topic_dir_prefixes=topic_dir_prefixes,
        )
        return normalized

    @staticmethod
    def _resolve_owning_card_rel(
        rel_posix: str,
        *,
        all_known_paths: set[str],
        topic_dir_prefixes: set[str] | None = None,
    ) -> str | None:
        """Map any single-file card, bundle card, companion file, or overlay path to its owning card relpath."""
        if not rel_posix or _is_auto_index_rel(rel_posix):
            return None
        topic_dirs = topic_dir_prefixes or set()
        if rel_posix.startswith(LOCAL_OVERLAY_SNAPSHOT_PREFIX):
            inner = rel_posix.removeprefix(LOCAL_OVERLAY_SNAPSHOT_PREFIX).strip("/")
            if not inner or "/" not in inner:
                return None
            parts = inner.split("/")
            for depth in range(2, len(parts) + 1):
                prefix = "/".join(parts[:depth])
                single_cand = f"{prefix}.md"
                if single_cand in all_known_paths:
                    return single_cand
                bundle_cand = f"{prefix}/{parts[depth - 1]}.md"
                if prefix not in topic_dirs and bundle_cand in all_known_paths:
                    return bundle_cand
            return None
        paths_with_topics = (
            all_known_paths | {f"{pfx}/{INDEX_FILENAME}" for pfx in topic_dirs}
            if topic_dirs
            else all_known_paths
        )
        if _is_card_rel(rel_posix, paths_with_topics):
            return rel_posix
        if "/" in rel_posix:
            parts = rel_posix.split("/")
            for depth in range(2, len(parts)):
                prefix = "/".join(parts[:depth])
                single_cand = f"{prefix}.md"
                if single_cand in all_known_paths:
                    return single_cand
                bundle_cand = f"{prefix}/{parts[depth - 1]}.md"
                if prefix not in topic_dirs and bundle_cand in all_known_paths:
                    return bundle_cand
        return None

    @staticmethod
    def _restore_subtree_from_snapshot(
        root_dir: Path,
        subtree_rel_prefix: str,
        expected_files: Mapping[str, bytes],
    ) -> None:
        """Synchronize `root_dir / subtree_rel_prefix` atomically to `expected_files`."""
        resolved_root = root_dir.expanduser().resolve()
        sub_dir = (resolved_root / subtree_rel_prefix.rstrip("/")).resolve(strict=False)
        if not sub_dir.is_relative_to(resolved_root):
            return
        if sub_dir.is_symlink():
            sub_dir.unlink(missing_ok=True)
        elif sub_dir.is_dir():
            for dirpath, _dirnames, filenames in os.walk(sub_dir, topdown=False, followlinks=False):
                cur = Path(dirpath)
                for fname in filenames:
                    fpath = cur / fname
                    with suppress(ValueError):
                        rel = fpath.relative_to(resolved_root).as_posix()
                        if fpath.is_symlink() or rel not in expected_files:
                            fpath.unlink(missing_ok=True)
                with suppress(OSError):
                    if cur != resolved_root and not any(cur.iterdir()):
                        cur.rmdir()
        for rel, raw_bytes in sorted(expected_files.items()):
            dest = (resolved_root / rel).resolve(strict=False)
            if not dest.is_relative_to(resolved_root):
                continue
            write_private_bytes(
                dest,
                raw_bytes,
                mode=0o644,
                dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
            )
        if not expected_files and sub_dir.is_dir() and not sub_dir.is_symlink():
            remove_directory_tree(sub_dir, ignore_errors=True)
        # Prune empty ancestor directories up to `resolved_root`.
        cur_parent = sub_dir.parent
        while cur_parent != resolved_root and cur_parent.is_relative_to(resolved_root):
            try:
                if any(cur_parent.iterdir()):
                    break
                cur_parent.rmdir()
            except OSError:
                break
            cur_parent = cur_parent.parent

    @staticmethod
    def _sanitize_broken_relative_links_in_tree(resolved_root: Path) -> list[str]:
        """Neutralize relative links in surviving cards that broke after dropping rejected cards."""
        md_link_re = re.compile(r"(!?)\[([^\[\]\n]*)\]\(([^()\s]+)(?:\s+[\"'][^\"']*[\"'])?\)")
        inline_rel_re = re.compile(
            r"`((?:(?:\.\./)+[a-z0-9][a-z0-9-]*/[a-z0-9][a-z0-9_.-]*(?:/[A-Za-z0-9_.-]+)*)"
            r"|(?:\./[a-z0-9][a-z0-9-]*/[A-Za-z0-9_./-]+))`"
        )

        def _is_broken_relative_target(raw_target: str, article_dir: Path) -> bool:
            if not raw_target or raw_target.startswith(
                ("http://", "https://", "mailto:", "#", "file://")
            ):
                return False
            path_part = raw_target.split("#", 1)[0].split("?", 1)[0].strip()
            if not path_part or any(ch in path_part for ch in "<>{"):
                return False
            resolved_target = (article_dir / path_part).resolve(strict=False)
            if not resolved_target.is_relative_to(resolved_root):
                return False
            exists = (
                resolved_target.is_dir() if path_part.endswith("/") else resolved_target.is_file()
            ) and not resolved_target.is_symlink()
            return not exists

        all_stats = stat_knowledge_files(resolved_root)
        updated_rels: list[str] = []
        for rel in sorted(all_stats):
            if not _is_card_rel(rel, all_stats):
                continue
            card_path = resolved_root / rel
            if not card_path.is_file() or card_path.is_symlink():
                continue
            try:
                original = card_path.read_text(encoding="utf-8")
            except (OSError, UnicodeError):
                continue
            article_dir = card_path.parent.resolve()
            companion_prefix = f"./{card_path.stem}/"
            out_lines: list[str] = []
            active_fence: str | None = None
            changed = False

            def _replace_md_link(
                match: re.Match[str],
                *,
                _article_dir: Path = article_dir,
            ) -> str:
                nonlocal changed
                _bang, label, target = match.group(1), match.group(2), match.group(3).strip()
                if _is_broken_relative_target(target, _article_dir):
                    changed = True
                    return label or Path(target.split("#", 1)[0]).stem
                return match.group(0)

            def _replace_inline_rel(
                match: re.Match[str],
                *,
                _article_dir: Path = article_dir,
                _companion_prefix: str = companion_prefix,
            ) -> str:
                nonlocal changed
                inline_target = match.group(1).strip()
                clean_target = inline_target.split("#", 1)[0].split("?", 1)[0]
                is_checked = inline_target.startswith(_companion_prefix) or (
                    inline_target.startswith("../") and clean_target.endswith(".md")
                )
                if is_checked and _is_broken_relative_target(inline_target, _article_dir):
                    changed = True
                    return Path(clean_target).name
                return match.group(0)

            for raw_line in original.splitlines(keepends=True):
                stripped = raw_line.strip()
                if m_fence := FENCE_RE.match(stripped):
                    marker = m_fence.group(1)
                    if active_fence is None:
                        active_fence = marker[0] * len(marker)
                    elif stripped.startswith(active_fence[0]) and len(marker) >= len(active_fence):
                        active_fence = None
                    out_lines.append(raw_line)
                    continue
                if active_fence is not None:
                    out_lines.append(raw_line)
                    continue

                new_line = md_link_re.sub(_replace_md_link, raw_line)
                new_line = inline_rel_re.sub(_replace_inline_rel, new_line)
                out_lines.append(new_line)

            if changed:
                write_private_text(card_path, "".join(out_lines))
                updated_rels.append(rel)
        return updated_rels

    def _drop_rejected_cards_sync(
        self,
        *,
        target_kb_dir: Path,
        paired_overlay_dir: Path | None,
        cards_to_drop: Sequence[str],
        pre_run_bytes: Mapping[str, bytes],
    ) -> list[str]:
        """Delete newly added rejected cards (single or full page-bundle) or restore pre-run bytes atomically."""
        dropped: list[str] = []
        dirty_fts_paths: list[str] = []
        resolved_target = target_kb_dir.expanduser().resolve()
        for rel in cards_to_drop:
            if not rel or _is_auto_index_rel(rel):
                continue
            card_path = (resolved_target / rel).resolve(strict=False)
            if not card_path.is_relative_to(resolved_target):
                continue
            parent_index = card_path.parent / INDEX_FILENAME
            is_bundle = (
                _is_bundle_card_rel(rel)
                and not parent_index.exists()
                and not parent_index.is_symlink()
            )
            comp_dir_rel = _card_bundle_dir_rel(rel, is_bundle=is_bundle)
            comp_prefix = f"{comp_dir_rel}/"
            overlay_prefix = f"{LOCAL_OVERLAY_SNAPSHOT_PREFIX}{comp_dir_rel}/"
            prior_comp_files = {k: v for k, v in pre_run_bytes.items() if k.startswith(comp_prefix)}
            prior_overlay_files = {
                k.removeprefix(LOCAL_OVERLAY_SNAPSHOT_PREFIX): v
                for k, v in pre_run_bytes.items()
                if k.startswith(overlay_prefix)
            }
            if is_bundle:
                bundle_dir = (resolved_target / comp_dir_rel).resolve(strict=False)
                existed_now = bundle_dir.exists() or bundle_dir.is_symlink() or card_path.is_file()
                self._restore_subtree_from_snapshot(resolved_target, comp_prefix, prior_comp_files)
                prior_legacy_single_rel = f"{comp_dir_rel}.md"
                if (prior_single := pre_run_bytes.get(prior_legacy_single_rel)) is not None:
                    single_dest = (resolved_target / prior_legacy_single_rel).resolve(strict=False)
                    if single_dest.is_relative_to(resolved_target):
                        write_private_bytes(
                            single_dest,
                            prior_single,
                            mode=0o644,
                            dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
                        )
                        dirty_fts_paths.append(prior_legacy_single_rel)
                if paired_overlay_dir is not None and (
                    paired_overlay_dir.is_dir() or prior_overlay_files
                ):
                    self._restore_subtree_from_snapshot(
                        paired_overlay_dir, comp_prefix, prior_overlay_files
                    )
                if existed_now or rel in pre_run_bytes:
                    dropped.append(rel)
                    dirty_fts_paths.extend((rel, comp_dir_rel))
                continue

            prior_content = pre_run_bytes.get(rel)
            if prior_content is not None:
                # Pre-existing single-file card modified in this batch: restore exact pre-run card + companions atomically.
                write_private_bytes(
                    card_path,
                    prior_content,
                    mode=0o644,
                    dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
                )
                self._restore_subtree_from_snapshot(resolved_target, comp_prefix, prior_comp_files)
                if paired_overlay_dir is not None and (
                    paired_overlay_dir.is_dir() or prior_overlay_files
                ):
                    self._restore_subtree_from_snapshot(
                        paired_overlay_dir, comp_prefix, prior_overlay_files
                    )
                dropped.append(rel)
                dirty_fts_paths.extend((rel, comp_dir_rel))
            else:
                # Newly added single-file card in this batch: remove card file and restore/remove companion + overlay dirs.
                if card_path.is_file() or card_path.is_symlink():
                    card_path.unlink(missing_ok=True)
                    dropped.append(rel)
                    dirty_fts_paths.extend((rel, comp_dir_rel))
                self._restore_subtree_from_snapshot(resolved_target, comp_prefix, prior_comp_files)
                if paired_overlay_dir is not None and (
                    paired_overlay_dir.is_dir() or prior_overlay_files
                ):
                    self._restore_subtree_from_snapshot(
                        paired_overlay_dir, comp_prefix, prior_overlay_files
                    )
                # Prune empty category ancestor directories up to `resolved_target`.
                cur_parent = card_path.parent
                while cur_parent != resolved_target and cur_parent.is_relative_to(resolved_target):
                    try:
                        if any(cur_parent.iterdir()):
                            break
                        cur_parent.rmdir()
                    except OSError:
                        break
                    cur_parent = cur_parent.parent
        if dropped:
            sanitized_rels = self._sanitize_broken_relative_links_in_tree(resolved_target)
            rebuild_knowledge_index(resolved_target)
            with suppress(OSError, sqlite3.Error, ValueError):
                sync_knowledge_search_index(
                    resolved_target,
                    session_directory=resolve_knowledge_search_session_dir(self),
                    dirty_paths=[*dict.fromkeys((*dirty_fts_paths, *sanitized_rels))],
                )
        return dropped

    def _batch_review_state_path(self) -> Path:
        return (
            self.session_directory
            / WorkflowConfig.RUNTIME_DIR_NAME
            / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
            / BATCH_REVIEW_STATE_FILENAME
        )

    def _batch_review_baseline_dir(self) -> Path:
        return (
            self.session_directory
            / WorkflowConfig.RUNTIME_DIR_NAME
            / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
            / BATCH_REVIEW_BASELINE_DIRNAME
        )

    def _persist_batch_baseline_sync(
        self,
        pre_run_bytes: Mapping[str, bytes],
        pre_run_indexes: Mapping[str, bytes] | None = None,
    ) -> None:
        """Persist pre-run baseline bytes and `index.md` headers atomically under `batch_review_baseline/`."""
        base_dir = self._batch_review_baseline_dir()
        remove_directory_tree(base_dir, ignore_errors=True)
        kb_dir = base_dir / "kb"
        ov_dir = base_dir / "overlay"
        idx_dir = base_dir / "indexes"
        kb_dir.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
        for rel, payload in sorted(pre_run_bytes.items()):
            if rel.startswith(LOCAL_OVERLAY_SNAPSHOT_PREFIX):
                inner_rel = rel.removeprefix(LOCAL_OVERLAY_SNAPSHOT_PREFIX)
                dest = (ov_dir / inner_rel).resolve(strict=False)
                if dest.is_relative_to(ov_dir.resolve(strict=False)):
                    write_private_bytes(
                        dest,
                        payload,
                        mode=0o600,
                        dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
                    )
            else:
                dest = (kb_dir / rel).resolve(strict=False)
                if dest.is_relative_to(kb_dir.resolve(strict=False)):
                    write_private_bytes(
                        dest,
                        payload,
                        mode=0o600,
                        dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
                    )
        for rel, payload in sorted((pre_run_indexes or {}).items()):
            dest = (idx_dir / rel).resolve(strict=False)
            if dest.is_relative_to(idx_dir.resolve(strict=False)):
                write_private_bytes(
                    dest,
                    payload,
                    mode=0o600,
                    dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
                )

    def _load_batch_baseline_sync(self) -> tuple[dict[str, bytes], dict[str, bytes]]:
        """Load persisted `(pre_run_bytes, pre_run_indexes)` from `runtime/workflow/batch_review_baseline/`."""
        base_dir = self._batch_review_baseline_dir()
        out: dict[str, bytes] = {}
        indexes: dict[str, bytes] = {}
        kb_dir = base_dir / "kb"
        if kb_dir.is_dir():
            for rel, data in snapshot_knowledge_files(kb_dir).items():
                if not _is_auto_index_rel(rel):
                    out[rel] = data
        ov_dir = base_dir / "overlay"
        if ov_dir.is_dir():
            for rel, data in snapshot_knowledge_files(ov_dir).items():
                if not _is_auto_index_rel(rel):
                    out[f"{LOCAL_OVERLAY_SNAPSHOT_PREFIX}{rel}"] = data
        idx_dir = base_dir / "indexes"
        if idx_dir.is_dir():
            for rel, data in snapshot_knowledge_files(idx_dir).items():
                if _is_auto_index_rel(rel):
                    indexes[rel] = data
        return out, indexes

    @staticmethod
    def _capture_target_indexes_sync(target_kb_dir: Path) -> dict[str, bytes]:
        """Snapshot pre-run `index.md` files so crash recovery preserves custom titles and leads."""
        if not target_kb_dir.is_dir():
            return {}
        return {
            rel: data
            for rel, data in snapshot_knowledge_files(target_kb_dir).items()
            if _is_auto_index_rel(rel)
        }

    def _save_batch_review_state_sync(
        self,
        *,
        target_kb_dir: Path,
        paired_overlay_dir: Path | None,
        stage: Literal["author_round_1", "review_1", "revise_round", "review_2"],
        batch_added: Sequence[str],
        batch_modified: Sequence[str],
        batch_removed: Sequence[str],
        review_1: BatchKnowledgeReviewSubmission | None = None,
    ) -> None:
        write_private_json(
            self._batch_review_state_path(),
            {
                "version": 1,
                "target_knowledge_dir": str(target_kb_dir.expanduser().resolve()),
                "paired_overlay_dir": (
                    str(paired_overlay_dir.expanduser().resolve())
                    if paired_overlay_dir is not None
                    else None
                ),
                "stage": stage,
                "batch_added": sorted(set(batch_added)),
                "batch_modified": sorted(set(batch_modified)),
                "batch_removed": sorted(set(batch_removed)),
                "review_1": review_1.model_dump(mode="json") if review_1 is not None else None,
            },
            dir_mode=AGENT_ACCESSIBLE_DIR_MODE,
        )

    def _clear_batch_review_state_sync(self) -> None:
        with suppress(OSError):
            self._batch_review_state_path().unlink(missing_ok=True)
        remove_directory_tree(self._batch_review_baseline_dir(), ignore_errors=True)

    @classmethod
    def _recompute_batch_changes_sync(
        cls,
        pre_run_bytes: Mapping[str, bytes],
        target_kb_dir: Path,
        paired_overlay_dir: Path | None,
        *,
        pre_run_indexes: Mapping[str, bytes] | None = None,
    ) -> tuple[set[str], set[str], set[str], int]:
        """Compute exact `(added_cards, modified_cards, removed_cards, live_card_count)` vs `pre_run_bytes`.

        Resolves live paths strictly against `live_paths` (never mixing deleted pre-run paths into
        the live ownership map so single-file -> page-bundle upgrades are always attributed to the
        new bundle card) and resolves deleted paths against `live_paths` first (for companion
        deletions on surviving cards) before falling back to `pre_paths`.
        """
        live_bytes = cls._capture_target_snapshot_sync(target_kb_dir, paired_overlay_dir)
        live_indexes = cls._capture_target_indexes_sync(target_kb_dir)
        live_paths = set(live_bytes)
        pre_paths = set(pre_run_bytes)
        live_topic_dirs = {
            rel[: -(len(INDEX_FILENAME) + 1)]
            for rel in live_indexes
            if rel.endswith(f"/{INDEX_FILENAME}")
        }
        pre_topic_dirs = {
            rel[: -(len(INDEX_FILENAME) + 1)]
            for rel in (pre_run_indexes or {})
            if rel.endswith(f"/{INDEX_FILENAME}")
        }
        batch_added: set[str] = set()
        batch_modified: set[str] = set()
        batch_removed: set[str] = set()

        for rel in sorted(pre_paths | live_paths):
            old_b = pre_run_bytes.get(rel)
            new_b = live_bytes.get(rel)
            if old_b == new_b:
                continue
            if rel in live_paths:
                owner = cls._resolve_owning_card_rel(
                    rel,
                    all_known_paths=live_paths,
                    topic_dir_prefixes=live_topic_dirs,
                )
                if owner is None or owner not in live_paths:
                    continue
                if owner in pre_paths:
                    if owner not in batch_added:
                        batch_modified.add(owner)
                    batch_removed.discard(owner)
                else:
                    batch_added.add(owner)
                    batch_modified.discard(owner)
                    batch_removed.discard(owner)
            else:
                live_owner = cls._resolve_owning_card_rel(
                    rel,
                    all_known_paths=live_paths,
                    topic_dir_prefixes=live_topic_dirs,
                )
                if live_owner is not None and live_owner in live_paths:
                    if live_owner in pre_paths and live_owner not in batch_added:
                        batch_modified.add(live_owner)
                    continue
                pre_owner = cls._resolve_owning_card_rel(
                    rel,
                    all_known_paths=pre_paths,
                    topic_dir_prefixes=pre_topic_dirs,
                )
                if pre_owner is not None and pre_owner in pre_paths and pre_owner not in live_paths:
                    batch_added.discard(pre_owner)
                    batch_modified.discard(pre_owner)
                    batch_removed.add(pre_owner)

        live_kb_paths_with_idx = {
            rel for rel in live_bytes if not rel.startswith(LOCAL_OVERLAY_SNAPSHOT_PREFIX)
        } | set(live_indexes)
        cards_after = sum(
            1
            for rel in live_bytes
            if not rel.startswith(LOCAL_OVERLAY_SNAPSHOT_PREFIX)
            and _is_card_rel(rel, live_kb_paths_with_idx)
        )
        return batch_added, batch_modified, batch_removed, cards_after

    async def run_reviewed_batch_curation(
        self,
        workspace_id: str,
        *,
        template_name: str,
        prompt_context: Mapping[str, Any],
        mode_label: str = "Knowledge curation",
    ) -> list[str]:
        """Run crash/resume-safe Author -> Batch Blind Review (max 1 revise; reject drops dirty cards cleanly).

        Persists the original pre-run baseline and active review stage to
        `runtime/workflow/batch_review_state.json` + `batch_review_baseline/` so pause/resume never
        treats unapproved Round 1 cards as a new baseline or bypasses blind review, and Review #2
        exhaustion/unavailability never silently approves a Review #1-rejected batch.
        """
        target_kb_dir = self.resolve_target_knowledge_dir()
        paired_overlay_dir = self.resolve_paired_overlay_dir(target_kb_dir)
        resolved_target_str = str(target_kb_dir.expanduser().resolve())

        def _load_or_init_batch_state() -> tuple[
            Literal["author_round_1", "review_1", "revise_round", "review_2"],
            dict[str, bytes],
            dict[str, bytes],
            BatchKnowledgeReviewSubmission | None,
        ]:
            saved = read_json_object(self._batch_review_state_path())
            if (
                isinstance(saved, Mapping)
                and str(saved.get("target_knowledge_dir") or "") == resolved_target_str
                and saved.get("stage") in ("author_round_1", "review_1", "revise_round", "review_2")
                and self._batch_review_baseline_dir().is_dir()
            ):
                stage: Literal["author_round_1", "review_1", "revise_round", "review_2"] = saved[
                    "stage"
                ]
                restored_baseline, restored_indexes = self._load_batch_baseline_sync()
                restored_r1: BatchKnowledgeReviewSubmission | None = None
                raw_r1 = saved.get("review_1")
                if isinstance(raw_r1, Mapping):
                    with suppress(ValidationError):
                        restored_r1 = BatchKnowledgeReviewSubmission.model_validate(raw_r1)
                if stage == "author_round_1":
                    # Hard-crash recovery: restore target tree cleanly to pre-run baseline while
                    # preserving custom `index.md` titles and lead lines.
                    kb_only = {
                        k: v
                        for k, v in restored_baseline.items()
                        if not k.startswith(LOCAL_OVERLAY_SNAPSHOT_PREFIX)
                    }
                    ov_only = {
                        k.removeprefix(LOCAL_OVERLAY_SNAPSHOT_PREFIX): v
                        for k, v in restored_baseline.items()
                        if k.startswith(LOCAL_OVERLAY_SNAPSHOT_PREFIX)
                    }
                    preserved_indexes = (
                        restored_indexes
                        if restored_indexes
                        else self._capture_target_indexes_sync(target_kb_dir)
                    )
                    if kb_only:
                        restore_knowledge_files(target_kb_dir, {**preserved_indexes, **kb_only})
                        rebuild_knowledge_index(target_kb_dir)
                    elif preserved_indexes:
                        restore_knowledge_files(target_kb_dir, preserved_indexes)
                    elif target_kb_dir.is_dir():
                        restore_knowledge_files(target_kb_dir, {})
                        initialize_empty_knowledge_tree(target_kb_dir)
                    if paired_overlay_dir is not None and (
                        paired_overlay_dir.exists() or paired_overlay_dir.is_symlink() or ov_only
                    ):
                        restore_knowledge_files(paired_overlay_dir, ov_only)
                return stage, restored_baseline, restored_indexes, restored_r1

            baseline = self._capture_target_snapshot_sync(target_kb_dir, paired_overlay_dir)
            baseline_indexes = self._capture_target_indexes_sync(target_kb_dir)
            self._persist_batch_baseline_sync(baseline, baseline_indexes)
            self._save_batch_review_state_sync(
                target_kb_dir=target_kb_dir,
                paired_overlay_dir=paired_overlay_dir,
                stage="author_round_1",
                batch_added=(),
                batch_modified=(),
                batch_removed=(),
                review_1=None,
            )
            return "author_round_1", baseline, baseline_indexes, None

        (
            stage,
            pre_run_bytes,
            pre_run_indexes,
            review_1,
        ) = await asyncio.to_thread(_load_or_init_batch_state)

        batch_added: set[str] = set()
        batch_modified: set[str] = set()
        batch_removed: set[str] = set()
        cards_after = 0

        async def _sync_batch_diff() -> tuple[list[str], int]:
            nonlocal batch_added, batch_modified, batch_removed, cards_after
            a, m, r, c_after = await asyncio.to_thread(
                self._recompute_batch_changes_sync,
                pre_run_bytes,
                target_kb_dir,
                paired_overlay_dir,
                pre_run_indexes=pre_run_indexes,
            )
            batch_added, batch_modified, batch_removed, cards_after = a, m, r, c_after
            return sorted(batch_added | batch_modified | batch_removed), cards_after

        def _collect_review_path_context_sync() -> tuple[frozenset[str], frozenset[str]]:
            live_bytes = self._capture_target_snapshot_sync(target_kb_dir, paired_overlay_dir)
            live_indexes = self._capture_target_indexes_sync(target_kb_dir)
            known = frozenset(set(pre_run_bytes) | set(live_bytes))
            topic_dirs = frozenset(
                rel[: -(len(INDEX_FILENAME) + 1)]
                for rel in (*pre_run_indexes, *live_indexes)
                if rel.endswith(f"/{INDEX_FILENAME}")
            )
            return known, topic_dirs

        def _store_report_state(
            *,
            review_rounds: int,
            dropped: Sequence[str] = (),
            drop_reasons: Sequence[str] = (),
            review_summary: str = "",
        ) -> None:
            dropped_set = set(dropped)
            self._batch_curation_report_state = {
                "mode_label": mode_label,
                "target_knowledge_dir": str(target_kb_dir),
                "review_rounds": review_rounds,
                "retained_added": sorted(batch_added - dropped_set),
                "retained_modified": sorted(batch_modified - dropped_set),
                "retained_removed": sorted(batch_removed - dropped_set),
                "dropped_cards": list(dropped),
                "drop_reasons": list(drop_reasons),
                "review_summary": review_summary,
            }

        live_agent: LeadT | None = None

        if stage == "author_round_1":
            agent = await self.ensure_lead_member(workspace_id)
            outcome = await self.execute_knowledge_turn(
                agent,
                template_name=template_name,
                prompt_context={**prompt_context, "batch_review_feedback": None},
            )
            live_agent = (
                outcome.active_agent if isinstance(outcome.active_agent, KnowledgeAgent) else agent
            )

            # Honor any mid-round `steer_knowledge` that arrived while Author Round 1 was running.
            steer_followups = 0
            while (
                steer_followups < 2
                and not (
                    self.shutting_down or self.stop_requested.is_set() or self.task.should_stop
                )
                and bool((self.checkpoint.pending_feedback or "").strip())
            ):
                steer_followups += 1
                if await self.rotate_lead_if_needed(live_agent):
                    live_agent = await self.ensure_lead_member(workspace_id)
                outcome = await self.execute_knowledge_turn(
                    live_agent,
                    template_name=template_name,
                    prompt_context={**prompt_context, "batch_review_feedback": None},
                )
                live_agent = (
                    outcome.active_agent
                    if isinstance(outcome.active_agent, KnowledgeAgent)
                    else live_agent
                )

            reviewable_cards, cards_after = await _sync_batch_diff()
            if not reviewable_cards and cards_after == 0:
                await asyncio.to_thread(self._clear_batch_review_state_sync)
                raise RuntimeError(
                    f"{mode_label} produced zero cards in `{target_kb_dir}`; "
                    "refusing to mark an empty knowledge package as completed."
                )
            stage = "review_1"
            await asyncio.to_thread(
                self._save_batch_review_state_sync,
                target_kb_dir=target_kb_dir,
                paired_overlay_dir=paired_overlay_dir,
                stage="review_1",
                batch_added=sorted(batch_added),
                batch_modified=sorted(batch_modified),
                batch_removed=sorted(batch_removed),
                review_1=None,
            )
        else:
            reviewable_cards, cards_after = await _sync_batch_diff()

        if not reviewable_cards:
            await asyncio.to_thread(self._clear_batch_review_state_sync)
            _store_report_state(
                review_rounds=self.checkpoint.review_rounds_completed,
                review_summary=review_1.summary if review_1 is not None else "",
            )
            return []

        if self.shutting_down or self.stop_requested.is_set() or self.task.should_stop:
            # Keep `batch_review_state.json` intact so `resume` continues blind review on the original baseline.
            _store_report_state(
                review_rounds=self.checkpoint.review_rounds_completed,
                review_summary=review_1.summary if review_1 is not None else "",
            )
            return []

        if stage == "review_1":
            # Batch Blind Review #1 (fresh zero-context Checker).
            r1_known, r1_topics = await asyncio.to_thread(_collect_review_path_context_sync)
            review_1 = await self._execute_batch_blind_review(
                workspace_id,
                round_number=1,
                is_final_review=False,
                target_kb_dir=target_kb_dir,
                batch_added_cards=sorted(batch_added),
                batch_modified_cards=sorted(batch_modified),
                batch_removed_cards=sorted(batch_removed),
                evidence_context=prompt_context,
                known_paths=r1_known,
                topic_dir_prefixes=r1_topics,
            )
            if review_1 is None:
                await asyncio.to_thread(self._clear_batch_review_state_sync)
                _store_report_state(review_rounds=0)
                return []
            async with self._steering_lock:
                self.checkpoint.review_rounds_completed = 1
                self.save_checkpoint()
            if review_1.verdict == "approve":
                await asyncio.to_thread(self._clear_batch_review_state_sync)
                _store_report_state(review_rounds=1, review_summary=review_1.summary)
                return []
            if review_1.verdict == "reject":
                cards_to_drop = self._normalize_rejected_card_rels(
                    review_1.rejected_cards,
                    target_kb_dir=target_kb_dir,
                    touched_cards=reviewable_cards,
                    known_paths=r1_known,
                    topic_dir_prefixes=r1_topics,
                )
                if not cards_to_drop:
                    cards_to_drop = list(reviewable_cards)
                dropped = await asyncio.to_thread(
                    self._drop_rejected_cards_sync,
                    target_kb_dir=target_kb_dir,
                    paired_overlay_dir=paired_overlay_dir,
                    cards_to_drop=cards_to_drop,
                    pre_run_bytes=pre_run_bytes,
                )
                if dropped:
                    self.refresh_mounted_knowledge_stores()
                    await _sync_batch_diff()
                    reasons_txt = "; ".join(review_1.issues[:6]) or review_1.summary
                    logger.warning(
                        "{} dropped {} unapproved card(s) after review #1 reject: {} ({})",
                        mode_label,
                        len(dropped),
                        dropped,
                        reasons_txt,
                    )
                await asyncio.to_thread(self._clear_batch_review_state_sync)
                _store_report_state(
                    review_rounds=1,
                    dropped=dropped,
                    drop_reasons=review_1.issues[:10]
                    if review_1.issues
                    else ([review_1.summary] if review_1.summary else ()),
                    review_summary=review_1.summary,
                )
                return dropped
            stage = "revise_round"
            await asyncio.to_thread(
                self._save_batch_review_state_sync,
                target_kb_dir=target_kb_dir,
                paired_overlay_dir=paired_overlay_dir,
                stage="revise_round",
                batch_added=sorted(batch_added),
                batch_modified=sorted(batch_modified),
                batch_removed=sorted(batch_removed),
                review_1=review_1,
            )

        if self.shutting_down or self.stop_requested.is_set() or self.task.should_stop:
            _store_report_state(
                review_rounds=1,
                review_summary=review_1.summary if review_1 is not None else "",
            )
            return []

        if stage == "revise_round":
            # Author Revise Round (STRICTLY ONCE — max 1 revise allowed!).
            if live_agent is None:
                live_agent = await self.ensure_lead_member(workspace_id)
            if await self.rotate_lead_if_needed(live_agent):
                live_agent = await self.ensure_lead_member(workspace_id)
            review_feedback_payload = (
                {
                    "summary": review_1.summary,
                    "issues": list(review_1.issues),
                    "rejected_cards": list(review_1.rejected_cards),
                }
                if review_1 is not None
                else None
            )
            await self.execute_knowledge_turn(
                live_agent,
                template_name=template_name,
                prompt_context={**prompt_context, "batch_review_feedback": review_feedback_payload},
                force_full_validation=True,
            )
            reviewable_cards, _ = await _sync_batch_diff()
            if not reviewable_cards:
                await asyncio.to_thread(self._clear_batch_review_state_sync)
                _store_report_state(
                    review_rounds=1,
                    review_summary=review_1.summary if review_1 is not None else "",
                )
                return []
            stage = "review_2"
            await asyncio.to_thread(
                self._save_batch_review_state_sync,
                target_kb_dir=target_kb_dir,
                paired_overlay_dir=paired_overlay_dir,
                stage="review_2",
                batch_added=sorted(batch_added),
                batch_modified=sorted(batch_modified),
                batch_removed=sorted(batch_removed),
                review_1=review_1,
            )

        if self.shutting_down or self.stop_requested.is_set() or self.task.should_stop:
            _store_report_state(
                review_rounds=1,
                review_summary=review_1.summary if review_1 is not None else "",
            )
            return []

        # Batch Blind Review #2 (final verdict — NO 2nd revise loop; drop rejected cards cleanly!).
        r2_known, r2_topics = await asyncio.to_thread(_collect_review_path_context_sync)
        review_2 = await self._execute_batch_blind_review(
            workspace_id,
            round_number=2,
            is_final_review=True,
            target_kb_dir=target_kb_dir,
            batch_added_cards=sorted(batch_added),
            batch_modified_cards=sorted(batch_modified),
            batch_removed_cards=sorted(batch_removed),
            evidence_context=prompt_context,
            known_paths=r2_known,
            topic_dir_prefixes=r2_topics,
        )
        if review_2 is None:
            # NEVER approve a batch that Review #1 already rejected/revised when Review #2 could not run.
            if self.shutting_down or self.stop_requested.is_set() or self.task.should_stop:
                _store_report_state(
                    review_rounds=1,
                    review_summary=review_1.summary if review_1 is not None else "",
                )
                return []
            cards_to_drop = (
                self._normalize_rejected_card_rels(
                    review_1.rejected_cards,
                    target_kb_dir=target_kb_dir,
                    touched_cards=reviewable_cards,
                    known_paths=r2_known,
                    topic_dir_prefixes=r2_topics,
                )
                if review_1 is not None
                else []
            )
            if not cards_to_drop:
                cards_to_drop = list(reviewable_cards)
            dropped = await asyncio.to_thread(
                self._drop_rejected_cards_sync,
                target_kb_dir=target_kb_dir,
                paired_overlay_dir=paired_overlay_dir,
                cards_to_drop=cards_to_drop,
                pre_run_bytes=pre_run_bytes,
            )
            if dropped:
                self.refresh_mounted_knowledge_stores()
                await _sync_batch_diff()
            await asyncio.to_thread(self._clear_batch_review_state_sync)
            fallback_summary = (
                "Final blind review #2 unavailable; conservatively rolled back cards flagged in review #1."
                if review_1 is None
                else f"Final blind review #2 unavailable; conservatively rolled back cards flagged in review #1 ({review_1.summary})."
            )
            _store_report_state(
                review_rounds=1,
                dropped=dropped,
                drop_reasons=(
                    list(review_1.issues[:10])
                    if (review_1 is not None and review_1.issues)
                    else [fallback_summary]
                ),
                review_summary=fallback_summary,
            )
            return dropped

        async with self._steering_lock:
            self.checkpoint.review_rounds_completed = 2
            self.save_checkpoint()
        if review_2.verdict == "approve":
            await asyncio.to_thread(self._clear_batch_review_state_sync)
            _store_report_state(review_rounds=2, review_summary=review_2.summary)
            return []

        cards_to_drop = self._normalize_rejected_card_rels(
            review_2.rejected_cards,
            target_kb_dir=target_kb_dir,
            touched_cards=reviewable_cards,
            known_paths=r2_known,
            topic_dir_prefixes=r2_topics,
        )
        if not cards_to_drop:
            cards_to_drop = list(reviewable_cards)
        dropped = await asyncio.to_thread(
            self._drop_rejected_cards_sync,
            target_kb_dir=target_kb_dir,
            paired_overlay_dir=paired_overlay_dir,
            cards_to_drop=cards_to_drop,
            pre_run_bytes=pre_run_bytes,
        )
        if dropped:
            self.refresh_mounted_knowledge_stores()
            await _sync_batch_diff()
            reasons_txt = "; ".join(review_2.issues[:6]) or review_2.summary
            logger.warning(
                "{} dropped {} unapproved card(s) after final review: {} ({})",
                mode_label,
                len(dropped),
                dropped,
                reasons_txt,
            )
        await asyncio.to_thread(self._clear_batch_review_state_sync)
        _store_report_state(
            review_rounds=2,
            dropped=dropped,
            drop_reasons=review_2.issues[:10]
            if review_2.issues
            else ([review_2.summary] if review_2.summary else ()),
            review_summary=review_2.summary,
        )
        return dropped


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
