# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Crash-safe 2-round blind review (`KnowledgeCheckerAgent`) for offline `distill` and `survey` batches."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from loguru import logger
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from forersi.agent_runtimes.tools.tool_mcp import register_agent_tool
from forersi.config import AgentConfig, WorkflowConfig
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    read_json_object,
    remove_directory_tree,
    write_private_bytes,
    write_private_json,
    write_private_text,
)
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes.base_agent import BaseAgent, ExpectedToolCalls
from forersi.workflow_runtimes.handoffs.turn_errors import (
    AgentQuotaExhaustedError,
    AgentStepSubmissionError,
)
from forersi.workflow_runtimes.knowledge.store import (
    INDEX_FILENAME,
    LOCAL_OVERLAY_SNAPSHOT_PREFIX,
    _is_auto_index_rel,
    _is_card_rel,
    drop_rejected_knowledge_cards,
    initialize_empty_knowledge_tree,
    rebuild_knowledge_index,
    resolve_owning_card_rel,
    restore_knowledge_files,
    snapshot_knowledge_files,
)
from forersi.workflow_runtimes.types import RequiredText
from forersi.workflow_runtimes.workgroup import Workgroup

if TYPE_CHECKING:
    from .agents import KnowledgeAgent, KnowledgeWorkflowBase

BATCH_REVIEW_STATE_FILENAME = "batch_review_state.json"
BATCH_REVIEW_BASELINE_DIRNAME = "batch_review_baseline"

__all__ = [
    "BATCH_REVIEW_BASELINE_DIRNAME",
    "BATCH_REVIEW_STATE_FILENAME",
    "BatchKnowledgeReviewSubmission",
    "KnowledgeCheckerAgent",
    "recompute_batch_changes_sync",
    "resolve_and_validate_rejected_cards",
    "run_reviewed_batch_curation",
    "write_batch_curation_report",
]


class BatchKnowledgeReviewSubmission(BaseModel):
    """Structured whole-batch blind-review verdict submitted via `submit_batch_knowledge_review`."""

    model_config = ConfigDict(extra="forbid")

    verdict: Literal["approve", "revise", "reject"] = Field(
        description=(
            "Batch review verdict: `approve` retains all cards in the batch; `revise` (round 1 only) "
            "returns the issue list to `knowledge-1` for one single revision pass; `reject` "
            "(or any non-approve on final round 2) drops the listed `rejected_cards` cleanly."
        )
    )
    report: RequiredText = Field(
        description="Concise factual blind-review report summarizing what passed primary-source and card-quality checks."
    )
    issues: list[RequiredText] = Field(
        default_factory=list,
        description="Concrete factual, math/code, or standalone-quality defects found (required when `verdict` is `revise` or `reject`).",
    )
    rejected_cards: list[RequiredText] = Field(
        default_factory=list,
        description="Relative card paths under `target_knowledge_dir` that failed review.",
    )

    @model_validator(mode="before")
    @classmethod
    def _accept_legacy_summary_key(cls, value: object) -> object:
        if isinstance(value, Mapping) and "report" not in value and "summary" in value:
            migrated = dict(value)
            migrated["report"] = migrated.pop("summary")
            return migrated
        return value


class KnowledgeCheckerAgent(BaseAgent):
    """Independent zero-context strictly read-only `Checker` auditing offline `distill` & `survey` batches."""

    role_name = "Checker"
    writable = False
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
        report: str,
        issues: list[str] | None = None,
        rejected_cards: list[str] | None = None,
    ) -> dict[str, object]:
        """Submit one whole-batch blind review verdict for all added, modified, or removed cards."""
        self.require_tool_submission("submit_batch_knowledge_review")
        try:
            parsed = BatchKnowledgeReviewSubmission(
                verdict=verdict,
                report=report,
                issues=issues or [],
                rejected_cards=rejected_cards or [],
            )
        except ValidationError as error:
            raise ToolError(str(error)) from error
        if parsed.verdict in ("revise", "reject") and not parsed.issues:
            raise ToolError(
                f"Verdict `{parsed.verdict}` requires at least one concrete item in `issues`."
            )
        total_calls, non_mcp_reads = await self.observe_turn_tool_calls()
        if total_calls > 0 and non_mcp_reads < 1:
            raise ToolError(
                "Batch blind review requires inspecting the touched cards and primary evidence "
                "firsthand before calling `submit_batch_knowledge_review`."
            )
        if parsed.rejected_cards and self.active_review_target_dir is not None:
            normalized_rejected, unmatched = resolve_and_validate_rejected_cards(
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


def resolve_and_validate_rejected_cards(
    raw_rejected: Sequence[str],
    *,
    target_kb_dir: Path,
    reviewable_cards: Sequence[str],
    known_paths: frozenset[str] = frozenset(),
    topic_dir_prefixes: frozenset[str] = frozenset(),
) -> tuple[list[str], list[str]]:
    """Normalize reviewer `rejected_cards` onto owning card relpaths and return `(normalized, unmatched)`."""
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
                cleaned = cand_path.resolve(strict=False).relative_to(resolved_target).as_posix()
        while cleaned.startswith("./"):
            cleaned = cleaned[2:]
        cleaned = cleaned.strip("/")
        if cleaned.startswith(f"{resolved_target.name}/"):
            maybe = cleaned.removeprefix(f"{resolved_target.name}/")
            if maybe in reviewable_set or maybe in all_known or (resolved_target / maybe).exists():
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
                owner = resolve_owning_card_rel(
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


def _capture_target_snapshot_sync(
    target_kb_dir: Path,
    paired_overlay_dir: Path | None,
) -> dict[str, bytes]:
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


def _capture_target_indexes_sync(target_kb_dir: Path) -> dict[str, bytes]:
    if not target_kb_dir.is_dir():
        return {}
    return {
        rel: data
        for rel, data in snapshot_knowledge_files(target_kb_dir).items()
        if _is_auto_index_rel(rel)
    }


def recompute_batch_changes_sync(
    pre_run_bytes: Mapping[str, bytes],
    target_kb_dir: Path,
    paired_overlay_dir: Path | None,
    *,
    pre_run_indexes: Mapping[str, bytes] | None = None,
) -> tuple[set[str], set[str], set[str], int]:
    """Compute exact `(added_cards, modified_cards, removed_cards, live_card_count)` vs `pre_run_bytes`."""
    live_bytes = _capture_target_snapshot_sync(target_kb_dir, paired_overlay_dir)
    live_indexes = _capture_target_indexes_sync(target_kb_dir)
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
        if pre_run_bytes.get(rel) == live_bytes.get(rel):
            continue
        if rel in live_paths:
            owner = resolve_owning_card_rel(
                rel, all_known_paths=live_paths, topic_dir_prefixes=live_topic_dirs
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
            live_owner = resolve_owning_card_rel(
                rel, all_known_paths=live_paths, topic_dir_prefixes=live_topic_dirs
            )
            if live_owner is not None and live_owner in live_paths:
                if live_owner in pre_paths and live_owner not in batch_added:
                    batch_modified.add(live_owner)
                continue
            pre_owner = resolve_owning_card_rel(
                rel, all_known_paths=pre_paths, topic_dir_prefixes=pre_topic_dirs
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


def write_batch_curation_report(
    workflow: KnowledgeWorkflowBase[Any, Any],
    state: Mapping[str, Any],
) -> None:
    """Atomically write `<session>/report.md` summarizing retained and dropped batch cards."""
    mode_label = str(state.get("mode_label") or "Knowledge curation")
    target_dir = str(state.get("target_knowledge_dir") or workflow.resolve_target_knowledge_dir())
    review_rounds = int(state.get("review_rounds") or 0)
    retained_added = [str(x) for x in state.get("retained_added", ())]
    retained_modified = [str(x) for x in state.get("retained_modified", ())]
    retained_removed = [str(x) for x in state.get("retained_removed", ())]
    dropped_cards = [str(x) for x in state.get("dropped_cards", ())]
    drop_reasons = [str(x) for x in state.get("drop_reasons", ())]
    review_report = str(state.get("review_report") or "").strip()

    goal_text = ""
    if workflow.task.current_task is not None:
        goal_text = (workflow.task.current_task.task_submission.goal or "").strip()

    lines: list[str] = [f"# {mode_label} Summary", ""]
    if goal_text:
        lines.append(f"- Goal: {goal_text}")
    lines.append(f"- Target knowledge directory: `{target_dir}`")
    if review_rounds > 0:
        lines.append(f"- Blind review rounds completed: {review_rounds}")
    else:
        lines.append("- Blind review: skipped (no independent Checker quota allocated)")
    if review_report:
        lines.append(f"- Review report: {review_report}")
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

    write_private_text(workflow.overview_report_path, "\n".join(lines).rstrip() + "\n")


def _state_path(workflow: KnowledgeWorkflowBase[Any, Any]) -> Path:
    return (
        workflow.session_directory
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / BATCH_REVIEW_STATE_FILENAME
    )


def _baseline_dir(workflow: KnowledgeWorkflowBase[Any, Any]) -> Path:
    return (
        workflow.session_directory
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / BATCH_REVIEW_BASELINE_DIRNAME
    )


def _persist_baseline_sync(
    workflow: KnowledgeWorkflowBase[Any, Any],
    pre_run_bytes: Mapping[str, bytes],
    pre_run_indexes: Mapping[str, bytes] | None = None,
) -> None:
    base_dir = _baseline_dir(workflow)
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
                write_private_bytes(dest, payload, mode=0o600, dir_mode=AGENT_ACCESSIBLE_DIR_MODE)
        else:
            dest = (kb_dir / rel).resolve(strict=False)
            if dest.is_relative_to(kb_dir.resolve(strict=False)):
                write_private_bytes(dest, payload, mode=0o600, dir_mode=AGENT_ACCESSIBLE_DIR_MODE)
    for rel, payload in sorted((pre_run_indexes or {}).items()):
        dest = (idx_dir / rel).resolve(strict=False)
        if dest.is_relative_to(idx_dir.resolve(strict=False)):
            write_private_bytes(dest, payload, mode=0o600, dir_mode=AGENT_ACCESSIBLE_DIR_MODE)


def _load_baseline_sync(
    workflow: KnowledgeWorkflowBase[Any, Any],
) -> tuple[dict[str, bytes], dict[str, bytes]]:
    base_dir = _baseline_dir(workflow)
    out: dict[str, bytes] = {}
    indexes: dict[str, bytes] = {}
    if (kb_dir := base_dir / "kb").is_dir():
        for rel, data in snapshot_knowledge_files(kb_dir).items():
            if not _is_auto_index_rel(rel):
                out[rel] = data
    if (ov_dir := base_dir / "overlay").is_dir():
        for rel, data in snapshot_knowledge_files(ov_dir).items():
            if not _is_auto_index_rel(rel):
                out[f"{LOCAL_OVERLAY_SNAPSHOT_PREFIX}{rel}"] = data
    if (idx_dir := base_dir / "indexes").is_dir():
        for rel, data in snapshot_knowledge_files(idx_dir).items():
            if _is_auto_index_rel(rel):
                indexes[rel] = data
    return out, indexes


def _save_state_sync(
    workflow: KnowledgeWorkflowBase[Any, Any],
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
        _state_path(workflow),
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


def _clear_state_sync(workflow: KnowledgeWorkflowBase[Any, Any]) -> None:
    with suppress(OSError):
        _state_path(workflow).unlink(missing_ok=True)
    remove_directory_tree(_baseline_dir(workflow), ignore_errors=True)


async def _close_checker_members(workflow: KnowledgeWorkflowBase[Any, Any]) -> None:
    group = workflow.workgroups.workgroups_by_name.get(workflow.checker_workgroup_name)
    if group is not None and group.agents:
        await group.close_members()


def _has_declared_checker_quota(workflow: KnowledgeWorkflowBase[Any, Any]) -> bool:
    if workflow.checker_role_cls is workflow.lead_role_cls:
        return False
    declared = workflow.agent_scheduler.declared_role_quotas_snapshot().get(
        workflow.checker_role_cls, {}
    )
    return any(q == "unlimited" or int(q) > 0 for q in declared.values())


async def _execute_batch_blind_review(
    workflow: KnowledgeWorkflowBase[Any, Any],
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
    """Run one fresh zero-context whole-batch blind review via read-only `KnowledgeCheckerAgent`."""
    if workflow.checker_role_cls is workflow.lead_role_cls:
        return None
    if not workflow.agent_scheduler.has_healthy_role_quota(workflow.checker_role_cls):
        if _has_declared_checker_quota(workflow):
            raise AgentQuotaExhaustedError(
                f"Checker quota exhausted before batch knowledge blind review #{round_number}; "
                "pausing cleanly for quota recovery without approving unreviewed cards.",
                quota_reported=True,
            )
        return None

    reviewable_cards = tuple(
        sorted({*batch_added_cards, *batch_modified_cards, *batch_removed_cards})
    )

    def _bind_checker_context(target_checker: KnowledgeCheckerAgent) -> None:
        target_checker.active_review_target_dir = target_kb_dir
        target_checker.active_reviewable_cards = reviewable_cards
        target_checker.active_review_known_paths = known_paths
        target_checker.active_review_topic_dirs = topic_dir_prefixes
        target_checker.pending_review = None

    await _close_checker_members(workflow)
    checker = await workflow.ensure_role_member(
        workspace_id,
        workgroup_name=workflow.checker_workgroup_name,
        role_cls=workflow.checker_role_cls,
        peer_workgroup_name=workflow.lead_workgroup_name,
        peer_cls=workflow.lead_role_cls,
        saved_name=None,
    )
    assert isinstance(checker, KnowledgeCheckerAgent)
    checker.refresh_system_prompt()
    checker.sync_accessible_directories()
    _bind_checker_context(checker)

    prompt_body = workflow.render_role_prompt(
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
    user_hdr = workflow.render_role_prompt(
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
                failed_over = await workflow.failover_exhausted_agent(
                    quota_error,
                    required_roles=(KnowledgeCheckerAgent,),
                )
                if not failed_over:
                    logger.warning(
                        "Checker quota exhausted during batch knowledge review #{} on {}; "
                        "pausing cleanly instead of approving unreviewed cards.",
                        round_number,
                        workflow.session_directory,
                    )
                    raise
                await _close_checker_members(workflow)
                next_checker = await workflow.ensure_role_member(
                    workspace_id,
                    workgroup_name=workflow.checker_workgroup_name,
                    role_cls=workflow.checker_role_cls,
                    peer_workgroup_name=workflow.lead_workgroup_name,
                    peer_cls=workflow.lead_role_cls,
                    saved_name=None,
                )
                assert isinstance(next_checker, KnowledgeCheckerAgent)
                current_checker = next_checker
                current_checker.refresh_system_prompt()
                current_checker.sync_accessible_directories()
                _bind_checker_context(current_checker)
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
        await _close_checker_members(workflow)


async def run_reviewed_batch_curation(
    workflow: KnowledgeWorkflowBase[Any, Any],
    workspace_id: str,
    *,
    template_name: str,
    prompt_context: Mapping[str, Any],
    mode_label: str = "Knowledge curation",
) -> list[str]:
    """Run crash/resume-safe Author -> 2-Round Blind Review (max 1 revise; reject drops dirty cards cleanly)."""
    from .agents import KnowledgeAgent

    target_kb_dir = workflow.resolve_target_knowledge_dir()
    paired_overlay_dir = workflow.resolve_paired_overlay_dir(target_kb_dir)
    resolved_target_str = str(target_kb_dir.expanduser().resolve())

    def _load_or_init_state() -> tuple[
        Literal["author_round_1", "review_1", "revise_round", "review_2"],
        dict[str, bytes],
        dict[str, bytes],
        BatchKnowledgeReviewSubmission | None,
    ]:
        saved = read_json_object(_state_path(workflow))
        if (
            isinstance(saved, Mapping)
            and str(saved.get("target_knowledge_dir") or "") == resolved_target_str
            and saved.get("stage") in ("author_round_1", "review_1", "revise_round", "review_2")
            and _baseline_dir(workflow).is_dir()
        ):
            stage: Literal["author_round_1", "review_1", "revise_round", "review_2"] = saved[
                "stage"
            ]
            restored_baseline, restored_indexes = _load_baseline_sync(workflow)
            restored_r1: BatchKnowledgeReviewSubmission | None = None
            raw_r1 = saved.get("review_1")
            if isinstance(raw_r1, Mapping):
                with suppress(ValidationError):
                    restored_r1 = BatchKnowledgeReviewSubmission.model_validate(raw_r1)
            if stage == "author_round_1":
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
                    else _capture_target_indexes_sync(target_kb_dir)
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

        baseline = _capture_target_snapshot_sync(target_kb_dir, paired_overlay_dir)
        baseline_indexes = _capture_target_indexes_sync(target_kb_dir)
        _persist_baseline_sync(workflow, baseline, baseline_indexes)
        _save_state_sync(
            workflow,
            target_kb_dir=target_kb_dir,
            paired_overlay_dir=paired_overlay_dir,
            stage="author_round_1",
            batch_added=(),
            batch_modified=(),
            batch_removed=(),
            review_1=None,
        )
        return "author_round_1", baseline, baseline_indexes, None

    stage, pre_run_bytes, pre_run_indexes, review_1 = await asyncio.to_thread(_load_or_init_state)

    batch_added: set[str] = set()
    batch_modified: set[str] = set()
    batch_removed: set[str] = set()
    cards_after = 0

    async def _sync_batch_diff() -> tuple[list[str], int]:
        nonlocal batch_added, batch_modified, batch_removed, cards_after
        a, m, r, c_after = await asyncio.to_thread(
            recompute_batch_changes_sync,
            pre_run_bytes,
            target_kb_dir,
            paired_overlay_dir,
            pre_run_indexes=pre_run_indexes,
        )
        batch_added, batch_modified, batch_removed, cards_after = a, m, r, c_after
        return sorted(batch_added | batch_modified | batch_removed), cards_after

    def _collect_review_path_context_sync() -> tuple[frozenset[str], frozenset[str]]:
        live_bytes = _capture_target_snapshot_sync(target_kb_dir, paired_overlay_dir)
        live_indexes = _capture_target_indexes_sync(target_kb_dir)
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
        review_report: str = "",
    ) -> None:
        dropped_set = set(dropped)
        workflow._batch_curation_report_state = {
            "mode_label": mode_label,
            "target_knowledge_dir": str(target_kb_dir),
            "review_rounds": review_rounds,
            "retained_added": sorted(batch_added - dropped_set),
            "retained_modified": sorted(batch_modified - dropped_set),
            "retained_removed": sorted(batch_removed - dropped_set),
            "dropped_cards": list(dropped),
            "drop_reasons": list(drop_reasons),
            "review_report": review_report,
        }

    async def _drop_and_sync(cards_to_drop: Sequence[str]) -> list[str]:
        dropped, _ = await asyncio.to_thread(
            drop_rejected_knowledge_cards,
            target_kb_dir=target_kb_dir,
            paired_overlay_dir=paired_overlay_dir,
            cards_to_drop=cards_to_drop,
            pre_run_bytes=pre_run_bytes,
        )
        if dropped:
            workflow.refresh_mounted_knowledge_stores()
            await _sync_batch_diff()
        return dropped

    live_agent: KnowledgeAgent | None = None

    if stage == "author_round_1":
        agent = await workflow.ensure_lead_member(workspace_id)
        outcome = await workflow.execute_knowledge_turn(
            agent,
            template_name=template_name,
            prompt_context={**prompt_context, "batch_review_feedback": None},
        )
        live_agent = (
            outcome.active_agent if isinstance(outcome.active_agent, KnowledgeAgent) else agent
        )

        steer_followups = 0
        while (
            steer_followups < 2
            and not (
                workflow.shutting_down
                or workflow.stop_requested.is_set()
                or workflow.task.should_stop
            )
            and bool(workflow.mailbox.peek_pending(workflow._lead_logical_seat()))
        ):
            steer_followups += 1
            if await workflow.rotate_lead_if_needed(live_agent):
                live_agent = await workflow.ensure_lead_member(workspace_id)
            outcome = await workflow.execute_knowledge_turn(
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
            await asyncio.to_thread(_clear_state_sync, workflow)
            raise RuntimeError(
                f"{mode_label} produced zero cards in `{target_kb_dir}`; "
                "refusing to mark an empty knowledge package as completed."
            )
        stage = "review_1"
        await asyncio.to_thread(
            _save_state_sync,
            workflow,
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
        await asyncio.to_thread(_clear_state_sync, workflow)
        _store_report_state(
            review_rounds=workflow.checkpoint.review_rounds_completed,
            review_report=review_1.report if review_1 is not None else "",
        )
        return []

    if workflow.shutting_down or workflow.stop_requested.is_set() or workflow.task.should_stop:
        _store_report_state(
            review_rounds=workflow.checkpoint.review_rounds_completed,
            review_report=review_1.report if review_1 is not None else "",
        )
        return []

    if stage == "review_1":
        r1_known, r1_topics = await asyncio.to_thread(_collect_review_path_context_sync)
        review_1 = await _execute_batch_blind_review(
            workflow,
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
            await asyncio.to_thread(_clear_state_sync, workflow)
            _store_report_state(review_rounds=0)
            return []
        async with workflow._steering_lock:
            workflow.checkpoint.review_rounds_completed = 1
            workflow.save_checkpoint()
        if review_1.verdict == "approve":
            await asyncio.to_thread(_clear_state_sync, workflow)
            _store_report_state(review_rounds=1, review_report=review_1.report)
            return []
        if review_1.verdict == "reject":
            cards_to_drop, _ = resolve_and_validate_rejected_cards(
                review_1.rejected_cards,
                target_kb_dir=target_kb_dir,
                reviewable_cards=reviewable_cards,
                known_paths=r1_known,
                topic_dir_prefixes=r1_topics,
            )
            dropped = await _drop_and_sync(cards_to_drop or list(reviewable_cards))
            if dropped:
                logger.warning(
                    "{} dropped {} unapproved card(s) after review #1 reject: {} ({})",
                    mode_label,
                    len(dropped),
                    dropped,
                    "; ".join(review_1.issues[:6]) or review_1.report,
                )
            await asyncio.to_thread(_clear_state_sync, workflow)
            _store_report_state(
                review_rounds=1,
                dropped=dropped,
                drop_reasons=review_1.issues[:10]
                if review_1.issues
                else ([review_1.report] if review_1.report else ()),
                review_report=review_1.report,
            )
            return dropped
        stage = "revise_round"
        await asyncio.to_thread(
            _save_state_sync,
            workflow,
            target_kb_dir=target_kb_dir,
            paired_overlay_dir=paired_overlay_dir,
            stage="revise_round",
            batch_added=sorted(batch_added),
            batch_modified=sorted(batch_modified),
            batch_removed=sorted(batch_removed),
            review_1=review_1,
        )

    if workflow.shutting_down or workflow.stop_requested.is_set() or workflow.task.should_stop:
        _store_report_state(
            review_rounds=1,
            review_report=review_1.report if review_1 is not None else "",
        )
        return []

    if stage == "revise_round":
        if live_agent is None:
            live_agent = await workflow.ensure_lead_member(workspace_id)
        if await workflow.rotate_lead_if_needed(live_agent):
            live_agent = await workflow.ensure_lead_member(workspace_id)
        review_feedback_payload = (
            {
                "report": review_1.report,
                "issues": list(review_1.issues),
                "rejected_cards": list(review_1.rejected_cards),
            }
            if review_1 is not None
            else None
        )
        await workflow.execute_knowledge_turn(
            live_agent,
            template_name=template_name,
            prompt_context={**prompt_context, "batch_review_feedback": review_feedback_payload},
            force_full_validation=True,
        )
        reviewable_cards, _ = await _sync_batch_diff()
        if not reviewable_cards:
            await asyncio.to_thread(_clear_state_sync, workflow)
            _store_report_state(
                review_rounds=1,
                review_report=review_1.report if review_1 is not None else "",
            )
            return []
        stage = "review_2"
        await asyncio.to_thread(
            _save_state_sync,
            workflow,
            target_kb_dir=target_kb_dir,
            paired_overlay_dir=paired_overlay_dir,
            stage="review_2",
            batch_added=sorted(batch_added),
            batch_modified=sorted(batch_modified),
            batch_removed=sorted(batch_removed),
            review_1=review_1,
        )

    if workflow.shutting_down or workflow.stop_requested.is_set() or workflow.task.should_stop:
        _store_report_state(
            review_rounds=1,
            review_report=review_1.report if review_1 is not None else "",
        )
        return []

    r2_known, r2_topics = await asyncio.to_thread(_collect_review_path_context_sync)
    review_2 = await _execute_batch_blind_review(
        workflow,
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
        if workflow.shutting_down or workflow.stop_requested.is_set() or workflow.task.should_stop:
            _store_report_state(
                review_rounds=1,
                review_report=review_1.report if review_1 is not None else "",
            )
            return []
        cards_to_drop, _ = (
            resolve_and_validate_rejected_cards(
                review_1.rejected_cards,
                target_kb_dir=target_kb_dir,
                reviewable_cards=reviewable_cards,
                known_paths=r2_known,
                topic_dir_prefixes=r2_topics,
            )
            if review_1 is not None
            else ([], [])
        )
        dropped = await _drop_and_sync(cards_to_drop or list(reviewable_cards))
        await asyncio.to_thread(_clear_state_sync, workflow)
        fallback_report = (
            "Final blind review #2 unavailable; conservatively rolled back cards flagged in review #1."
            if review_1 is None
            else f"Final blind review #2 unavailable; conservatively rolled back cards flagged in review #1 ({review_1.report})."
        )
        _store_report_state(
            review_rounds=1,
            dropped=dropped,
            drop_reasons=(
                list(review_1.issues[:10])
                if (review_1 is not None and review_1.issues)
                else [fallback_report]
            ),
            review_report=fallback_report,
        )
        return dropped

    async with workflow._steering_lock:
        workflow.checkpoint.review_rounds_completed = 2
        workflow.save_checkpoint()
    if review_2.verdict == "approve":
        await asyncio.to_thread(_clear_state_sync, workflow)
        _store_report_state(review_rounds=2, review_report=review_2.report)
        return []

    cards_to_drop, _ = resolve_and_validate_rejected_cards(
        review_2.rejected_cards,
        target_kb_dir=target_kb_dir,
        reviewable_cards=reviewable_cards,
        known_paths=r2_known,
        topic_dir_prefixes=r2_topics,
    )
    dropped = await _drop_and_sync(cards_to_drop or list(reviewable_cards))
    if dropped:
        logger.warning(
            "{} dropped {} unapproved card(s) after final review: {} ({})",
            mode_label,
            len(dropped),
            dropped,
            "; ".join(review_2.issues[:6]) or review_2.report,
        )
    await asyncio.to_thread(_clear_state_sync, workflow)
    _store_report_state(
        review_rounds=2,
        dropped=dropped,
        drop_reasons=review_2.issues[:10]
        if review_2.issues
        else ([review_2.report] if review_2.report else ()),
        review_report=review_2.report,
    )
    return dropped
