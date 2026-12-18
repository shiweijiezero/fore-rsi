# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Attached standby host and standalone audit loop for `SidecarCheckerWorkflow`."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import TYPE_CHECKING

from forersi.reporting import BASELINE_ID
from forersi.utils.prompt_renderer import merge_prompts
from forersi.workflow_runtimes.exploration_pool import ExplorationItem, ExplorationPool
from forersi.workflow_runtimes.session_monitor import summarize_session_agent_conversations
from forersi.workflow_runtimes.task import Task, TaskRevision
from forersi.workflow_runtimes.workspace_provisioning import (
    provision_workspace_checkout,
    remove_provisioned_workspace,
)
from forersi.workflows.principles import resolve_principle_paths

from ..agents.checker import (
    CheckerAgent,
    PublicationCandidateSpec,
    describe_workspace_verification,
    resolve_parent_workspaces,
)
from ..agents.checker.tools import PublicationCheck, validate_publication_check

if TYPE_CHECKING:
    from ..workflow import SidecarCheckerWorkflow

__all__ = [
    "provision_verification_workspace",
    "run_checker_subflow",
]


async def run_checker_subflow(workflow: SidecarCheckerWorkflow, workspace_id: str) -> None:
    """Host resident companion reviews when attached, or audit `--reference` nodes standalone."""
    if workflow.attached_parent is not None:
        workflow.attached_ready.set()
        await workflow.wait_for_first_signal(
            workflow.attached_close_event.wait(),
            workflow.stop_requested.wait(),
        )
        return

    revision = workflow.task.current_task
    if revision is None:
        return

    target_dir = workflow.resolve_target_session_dir()
    if (
        target_dir == workflow.session_directory.resolve()
        or not (target_dir / "explorations" / "lineage.sqlite3").is_file()
    ):
        workflow.report_outcome = "Attach a target session via `--reference <session>` to run standalone `sidecar-checker` audits."
        return

    workflow.checkpoint.target_session = str(target_dir)
    target_pool = ExplorationPool(target_dir, read_only=True)
    target_task = Task(target_dir, auto_start_clock=False)
    target_revision = target_task.current_task or revision
    conv_records = summarize_session_agent_conversations(target_dir)
    mapped_convs: dict[str, tuple[str, tuple[Path, ...]]] = {}
    for entry in conv_records:
        if not isinstance(entry, dict) or not entry.get("member"):
            continue
        raw_paths = entry.get("all_transcript_paths")
        paths = (
            tuple(Path(p) for p in raw_paths if isinstance(p, str))
            if isinstance(raw_paths, (list, tuple))
            else ()
        )
        mapped_convs[str(entry["member"])] = (str(entry.get("state") or "saved"), paths)

    candidates = [
        item
        for item in target_pool.list()
        if item.exploration_id
        and item.exploration_id != BASELINE_ID
        and item.status in ("mature", "pending_confirmation")
    ]
    if not candidates:
        candidates = [item for item in target_pool.list() if item.exploration_id == BASELINE_ID]
    if not candidates:
        workflow.report_outcome = (
            f"Target session `{target_dir.name}` has no candidate nodes to verify."
        )
        return

    if workflow.exploration_pool.is_empty():
        workflow.exploration_pool.add(
            ExplorationItem(
                exploration_id=BASELINE_ID,
                name=f"Target session `{target_dir.name}` audit baseline",
                description=f"Read-only verification baseline for `{target_dir}`.",
                status="mature",
                parent_exploration_ids=[],
                analysis_summary=f"Auditing {len(candidates)} node(s) in `{target_dir.name}`.",
            ),
            task_revision_number=revision.revision_number,
        )

    approved_count = 0
    rejected_count = 0
    for idx, cand in enumerate(candidates, start=1):
        if workflow.shutting_down or workflow.task.should_stop:
            break
        assert cand.exploration_id is not None
        audit_id = str(idx)
        spec = PublicationCandidateSpec(
            item_id=cand.exploration_id,
            publish=True,
            is_finish=False,
            is_baseline=cand.exploration_id == BASELINE_ID,
            conclusion=cand.analysis_summary or cand.description,
        )

        pending_feedback = workflow.checkpoint.pending_feedback
        if pending_feedback is not None:
            workflow.checkpoint.pending_feedback = None
            workflow.save_checkpoint()

        async def run_isolated_standalone_attempt(
            active_checker: CheckerAgent,
            *,
            bound_cand: ExplorationItem = cand,
            bound_spec: PublicationCandidateSpec = spec,
            bound_feedback: str | None = pending_feedback,
        ):
            verify_dir = (
                await provision_verification_workspace(workflow, bound_cand)
                if bound_cand.exploration_id != BASELINE_ID
                else None
            )
            try:
                return await run_readonly_publication_audit(
                    active_checker,
                    target_dir=target_dir,
                    target_pool=target_pool,
                    target_revision=target_revision,
                    spec=bound_spec,
                    verification_workspace=verify_dir,
                    conversation_records=mapped_convs,
                    operator_feedback=bound_feedback,
                )
            finally:
                if verify_dir is not None:
                    await asyncio.to_thread(remove_provisioned_workspace, verify_dir)

        try:
            checker, submission = await workflow.run_resilient_checker_turn(
                workspace_id,
                run_isolated_standalone_attempt,
                retry_delay_seconds=15.0,
            )
        except BaseException:
            if pending_feedback:
                existing = workflow.checkpoint.pending_feedback
                workflow.checkpoint.pending_feedback = (
                    f"{pending_feedback}\n\n{existing}" if existing else pending_feedback
                )
                workflow.save_checkpoint()
            raise
        verdict = submission.verdicts[0]
        checker_model, _ = checker.agent_runtime.model_selection()
        if verdict.approved:
            approved_count += 1
        else:
            rejected_count += 1
        record_standalone_audit_item(
            workflow,
            revision_number=revision.revision_number,
            audit_id=audit_id,
            candidate=cand,
            approved=verdict.approved,
            summary=verdict.reason,
            checker_name=checker.agent_name,
            checker_model=checker_model,
        )

    workflow.report_outcome = (
        f"Standalone verification of `{target_dir.name}` completed: "
        f"{approved_count} verified clean, {rejected_count} flagged for rework."
    )


async def provision_verification_workspace(
    workflow: SidecarCheckerWorkflow,
    candidate: ExplorationItem,
) -> Path | None:
    """Clone `candidate.code_workspace_path` into `<sidecar>/workspaces/<n>-verify-node-<id>/`."""
    if not candidate.code_workspace_path:
        return None
    source_workspace = Path(candidate.code_workspace_path).expanduser()
    if not source_workspace.is_dir() or source_workspace.is_symlink():
        return None
    workflow.checkpoint.verification_count += 1
    verification_index = workflow.checkpoint.verification_count
    candidate_id = candidate.exploration_id or "node"
    destination_workspace = (
        workflow.workspaces_directory / f"{verification_index}-verify-node-{candidate_id}"
    ).resolve()
    if destination_workspace.exists():
        await asyncio.to_thread(remove_provisioned_workspace, destination_workspace)
    provisioned = await asyncio.to_thread(
        provision_workspace_checkout, source_workspace.resolve(), destination_workspace
    )
    if not provisioned:
        await asyncio.to_thread(remove_provisioned_workspace, destination_workspace)
        return None
    return destination_workspace


async def run_readonly_publication_audit(
    checker: CheckerAgent,
    *,
    target_dir: Path,
    target_pool: ExplorationPool,
    target_revision: object,
    spec: PublicationCandidateSpec,
    verification_workspace: Path | None = None,
    conversation_records: dict[str, tuple[str, tuple[Path, ...]]],
    operator_feedback: str | None = None,
):
    """Run blind `Checker` publication verification without mutating a read-only `--reference` DB."""
    assert isinstance(target_revision, TaskRevision)
    await checker.reset_conversation()
    item = target_pool.get(spec.item_id)
    item_dir = target_pool.item_directory(spec.item_id, item.name)
    record_path = (item_dir / item.exploration_record_path).resolve()
    artifacts_dir = (item_dir / "artifacts").resolve()
    target_shared = (target_dir / "shared").resolve()
    target_profile = target_shared / "target_profile.md"
    runbook_path = target_shared / "experiment_runbook.md"
    intent_candidates = (
        (target_dir / "shared" / "operator_intent.md").resolve(),
        (checker.workflow.session_directory / "shared" / "operator_intent.md").resolve(),
    )
    operator_intent_paths = list(dict.fromkeys(p for p in intent_candidates if p.is_file()))
    context = {
        "revision": target_revision.revision_number,
        "task_file": target_revision.revision_file_path.resolve(),
        "target_session_dir": target_dir.resolve(),
        "exploration_database": target_pool.database_path.resolve(),
        "candidates": [
            {
                "spec": spec,
                "item": item,
                "record_path": record_path,
                "artifacts_dir": artifacts_dir if artifacts_dir.is_dir() else None,
                "verification_workspace": (
                    verification_workspace.resolve() if verification_workspace is not None else None
                ),
                "parent_workspaces": resolve_parent_workspaces(target_pool, item),
                "workspace_verification": await asyncio.to_thread(
                    describe_workspace_verification, item
                ),
                "comparison_catalog": target_pool.comparison_catalog(),
            }
        ],
        "stop_conditions": tuple(target_revision.task_submission.constraints.stop_conditions),
        "has_finish_claim": spec.is_finish,
        "target_profile_path": target_profile if target_profile.is_file() else None,
        "runbook_path": runbook_path if runbook_path.is_file() else None,
        "operator_intent_path": operator_intent_paths[0] if operator_intent_paths else None,
        "operator_intent_paths": operator_intent_paths,
        "operator_feedback": operator_feedback.strip()
        if operator_feedback and operator_feedback.strip()
        else None,
        "principle_paths": [
            str(path) for path in resolve_principle_paths(("eval", "ui_copy", "code_style"))
        ],
        "conversation_records": conversation_records,
        "pool_items": target_pool.list(),
        "tool": PublicationCheck.tool_name,
    }
    prompt = merge_prompts(
        [
            checker.workflow.render_role_prompt(
                "common/user.j2",
                {
                    "viewer_workgroup": checker.workgroup.workgroup_name,
                    "viewer_member": checker.get_full_name(),
                    "include_shared_messages": False,
                },
            ),
            checker.workflow.render_role_prompt("checker/check_publication.j2", context),
        ]
    )
    return await checker.ask(
        prompt,
        PublicationCheck,
        step="check_publication",
        validate=lambda submission: validate_publication_check(
            target_pool=target_pool,
            target_revision=target_revision,
            active_specs=(spec,),
            submission=submission,
            enforce_workspace_fingerprint=False,
        ),
        retry_prompt=f"Complete your audit and submit via `{PublicationCheck.tool_name}`.",
    )


def record_standalone_audit_item(
    workflow: SidecarCheckerWorkflow,
    *,
    revision_number: int,
    audit_id: str,
    candidate: ExplorationItem,
    approved: bool,
    summary: str,
    checker_name: str,
    checker_model: str | None,
) -> None:
    """Record one standalone verification verdict in `SidecarCheckerWorkflow.exploration_pool`."""
    pool = workflow.exploration_pool
    pool.add(
        ExplorationItem(
            exploration_id=audit_id,
            name=f"Audit target #{candidate.exploration_id}: {candidate.name}",
            description=candidate.description,
            status="mature" if approved else "retired",
            parent_exploration_ids=[BASELINE_ID],
            analysis_summary=summary,
            checker_name=checker_name,
            checker_model=checker_model,
        ),
        task_revision_number=revision_number,
    )
    pool.append_record(audit_id, f"## Verification Verdict (`approved={approved}`)\n\n{summary}")
    workflow.save_checkpoint()
    workflow.request_report_refresh()
