# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single-writer session control mutations delegated by UI surfaces and CLI helpers.

Centralizes operator pause threshold persistence, root/child resume and stop requests,
Coordinator conversation rotation requests, and live budget/task revision writes so
read-only viewers (`ui/tui/`, `ui/web/`) never mutate session stores directly.
"""

from __future__ import annotations

import asyncio
import base64
import math
import os
import sys
from contextlib import suppress
from pathlib import Path

from forersi.agent_runtimes.usage.summary import (
    SessionUsageSummary,
    normalize_harness_usage_map,
)
from forersi.sessions._remote_bridge import enqueue_remote_control
from forersi.sessions.host import spawn_detached_session_resume
from forersi.sessions.location import is_remote_ssh_mirror_directory
from forersi.ui.tui.tui_runner import active_terminal_session_name
from forersi.utils.terminal import send_forersi_command
from forersi.workflow_runtimes.coordinator_agent import record_operator_intent
from forersi.workflow_runtimes.coordinator_loop import enqueue_coordinator_event
from forersi.workflow_runtimes.exploration_pool.task import (
    HarnessBudget,
    Task,
    TaskRevision,
    TaskSubmission,
)
from forersi.workflow_runtimes.exploration_pool.task_state import TaskStop, read_task_stop
from forersi.workflow_runtimes.monitoring import budget_pacing as _bp
from forersi.workflow_runtimes.subworkflows import resolve_enclosing_parent_session_dir
from forersi.workflow_runtimes.types import WorkflowState
from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

__all__ = [
    "apply_session_budget_and_pause_overrides",
    "extend_paused_session_budget",
    "persist_session_budget_revision",
    "request_coordinator_rotation",
    "resume_child_session",
    "resume_root_session",
    "sync_task_store_usage",
    "terminate_root_session",
    "write_operator_pause_state",
]


def _parse_positive_usd(raw: object) -> float | None:
    if isinstance(raw, bool) or not isinstance(raw, int | float):
        return None
    value = float(raw)
    return round(value, 6) if math.isfinite(value) and value > 0.0 else None


def _enqueue_operator_pause_if_remote(session_directory: Path) -> None:
    """Enqueue an explicit `set_operator_pause` command when mutating a `--ssh` mirror."""
    if not is_remote_ssh_mirror_directory(session_directory):
        return
    op_path = _bp.operator_pause_state_path(session_directory)
    content_b64: str | None = None
    if op_path.is_file():
        with suppress(OSError):
            content_b64 = base64.b64encode(op_path.read_bytes()).decode("ascii")
    enqueue_remote_control(
        session_directory,
        kind="set_operator_pause",
        payload={"content_b64": content_b64},
    )


def _enqueue_task_revision_if_remote(
    session_directory: Path,
    revision: TaskRevision,
    *,
    cleared_stop: TaskStop | None = None,
) -> None:
    """Enqueue explicit `push_task_revision` (and optional `clear_task_stop`) for a `--ssh` mirror."""
    if not is_remote_ssh_mirror_directory(session_directory):
        return
    filename = f"revision_{revision.revision_number}.json"
    rev_path = session_directory / "runtime" / "task" / filename
    if rev_path.is_file():
        enqueue_remote_control(
            session_directory,
            kind="push_task_revision",
            payload={
                "filename": filename,
                "content_b64": base64.b64encode(rev_path.read_bytes()).decode("ascii"),
            },
        )
    if cleared_stop is not None:
        enqueue_remote_control(
            session_directory,
            kind="clear_task_stop",
            payload={
                "cause": cleared_stop.cause,
                "revision_number": cleared_stop.revision_number,
            },
        )


def write_operator_pause_state(
    session_directory: Path,
    *,
    pause_at_cost_usd: float | None,
) -> _bp.OperatorPauseState | None:
    """Persist or clear the operator-only `--pause-after-cost` threshold under `<user_state_dir>`."""
    target = _parse_positive_usd(pause_at_cost_usd)
    if target is None:
        existed = _bp.operator_pause_state_path(session_directory).is_file()
        with suppress(OSError):
            _bp.operator_pause_state_path(session_directory).unlink(missing_ok=True)
        if existed:
            _enqueue_operator_pause_if_remote(session_directory)
        return None
    existing = _bp.read_operator_pause_state(session_directory)
    if (
        existing is not None
        and existing.active_target_cost_usd is not None
        and math.isclose(existing.active_target_cost_usd, target, rel_tol=1e-6, abs_tol=1e-4)
    ):
        return existing
    resolved = session_directory.resolve()
    spent = (
        _bp.resolve_effective_session_budget_and_usage(resolved).combined_usage.total.cost_usd
        if resolved.is_dir()
        else 0.0
    )
    if target > spent:
        armed = _bp.arm_operator_pause_after_cost(
            session_directory,
            target - spent,
            current_cost_usd=spent,
        )
    else:
        armed = _bp.arm_operator_pause_after_cost(
            session_directory,
            target,
            current_cost_usd=0.0,
        )
    _enqueue_operator_pause_if_remote(session_directory)
    return armed


async def resume_child_session(
    target_directory: Path,
    *,
    wake_running_host: bool = False,
) -> bool:
    """Resume an independently actionable inner session via `herdr.sock` or detached spawn."""
    resolved_target = target_directory.resolve()
    if resolve_enclosing_parent_session_dir(resolved_target) is not None:
        return False
    rec = await asyncio.to_thread(WorkflowRunner.read_workflow_session, resolved_target)
    if rec is not None and rec.get("remote_ssh_target"):
        term_session = active_terminal_session_name(resolved_target.name)
        await send_forersi_command(term_session, "resume", session_dir=resolved_target)
        return True
    if rec is not None and rec.get("state") == WorkflowState.RUNNING.value:
        stop = (
            None if wake_running_host else await asyncio.to_thread(read_task_stop, resolved_target)
        )
        if wake_running_host or (stop is not None and stop.is_budget_limit):
            await send_forersi_command(resolved_target.name, "resume", session_dir=resolved_target)
            return True
        return False
    await asyncio.to_thread(
        spawn_detached_session_resume,
        resolved_target.name,
        resolved_target.parent,
    )
    return True


async def resume_root_session(
    root_session_directory: Path,
    *,
    wake_running_host: bool = False,
) -> float:
    """Resume a paused root workflow session under `session_startup` lock and return UI delay."""
    existing = await asyncio.to_thread(WorkflowRunner.read_workflow_session, root_session_directory)
    existing_running = existing is not None and existing.get("state") == WorkflowState.RUNNING.value
    existing_task_stop = (
        await asyncio.to_thread(read_task_stop, root_session_directory)
        if existing_running and not wake_running_host
        else None
    )
    term_session = active_terminal_session_name(root_session_directory.name)
    if (existing is not None and bool(existing.get("remote_ssh_target"))) or (
        existing_running
        and (
            wake_running_host
            or (existing_task_stop is not None and existing_task_stop.is_budget_limit)
        )
    ):
        await send_forersi_command(term_session, "resume", session_dir=root_session_directory)
        return 0.3

    from forersi.config import Config
    from forersi.sessions.host import start_interactive_host
    from forersi.sessions.manager import SessionLockedError, session_startup
    from forersi.sessions.portability import rebase_relocated_session_directory

    session_name = root_session_directory.name
    workspace_id = os.environ.get("HERDR_WORKSPACE_ID") or "w1"
    output_dir = root_session_directory.parent
    host_args = ["--session", session_name, "--output-dir", str(output_dir)]
    record_path = WorkflowRunner.session_record_path(output_dir, session_name)
    cfg = Config(
        session=session_name,
        session_action="resume",
        output_dir=output_dir,
    )

    def _prepare_resume() -> tuple[str, Config]:
        rebase_relocated_session_directory(
            root_session_directory,
            output_dir=output_dir,
        )
        current = WorkflowRunner.read_workflow_session(root_session_directory)
        if current is not None and current.get("state") == WorkflowState.RUNNING.value:
            return ("already_running", cfg)
        if current is not None and current.get("remote_ssh_target"):
            return ("remote_signal", cfg)
        _, _, merged_workflow, resolved_cache = WorkflowRunner.resolve_saved_config(
            record_path,
            cfg.workflow,
            frozenset(),
        )
        cfg.workflow = merged_workflow
        cfg.cache_dir = resolved_cache
        return ("spawn", cfg)

    # Hold `session_startup(session_name, timeout_seconds=0.0)` non-blocking on the UI event loop
    # across the entire check + `start_interactive_host` so concurrent resume clicks never race.
    try:
        with session_startup(session_name, timeout_seconds=0.0):
            outcome, resolved_cfg = await asyncio.to_thread(_prepare_resume)
            if outcome == "already_running":
                return 0.1
            if outcome == "remote_signal":
                await send_forersi_command(
                    term_session, "resume", session_dir=root_session_directory
                )
                return 0.3
            await start_interactive_host(
                resolved_cfg, record_path, workspace_id, host_args, mode="resume"
            )
    except SessionLockedError:
        return 0.1
    return 0.3


async def terminate_root_session(
    root_session_directory: Path,
    *,
    root_workflow_state: WorkflowState | None,
) -> None:
    """Request terminal completion on a live root session or finalize a paused root session offline."""
    existing = await asyncio.to_thread(WorkflowRunner.read_workflow_session, root_session_directory)
    is_live = root_workflow_state == WorkflowState.RUNNING or (
        existing is not None
        and (
            existing.get("state") == WorkflowState.RUNNING.value
            or bool(existing.get("remote_ssh_target"))
        )
    )
    if is_live:
        term_session = active_terminal_session_name(root_session_directory.name)
        await send_forersi_command(term_session, "finish", session_dir=root_session_directory)
        return
    workflow_cls = await asyncio.to_thread(
        WorkflowRunner.resolve_saved_workflow_class, root_session_directory
    )
    await workflow_cls.finalize_paused_session_stop(root_session_directory, "Stopped from UI")


async def request_coordinator_rotation(session_directory: Path, agent_name: str) -> bool:
    """Request an in-place Coordinator conversation refresh over `herdr.sock` (falling back to control queue/mailbox)."""
    resolved = session_directory.resolve()
    owner_dir = resolved
    while (enclosing := resolve_enclosing_parent_session_dir(owner_dir)) is not None:
        owner_dir = enclosing
    is_remote = is_remote_ssh_mirror_directory(resolved)
    term_session = active_terminal_session_name(owner_dir.name) if is_remote else owner_dir.name
    if await send_forersi_command(
        term_session,
        "rotate_coordinator",
        target=agent_name,
        session_dir=resolved,
    ):
        return True
    if is_remote:
        enqueue_remote_control(
            resolved,
            kind="rotate_coordinator",
            payload={"agent": agent_name},
        )
        return True
    write_coordinator_rotate_request(resolved, agent_name)
    return True


def write_coordinator_rotate_request(session_directory: Path, agent_name: str) -> None:
    """Enqueue a one-shot Coordinator conversation refresh command in `mailbox.sqlite3`."""
    from forersi.workflow_runtimes.mailbox import CONTROL_CHANNEL_SESSION, SessionMailbox

    mb = SessionMailbox(session_directory)
    try:
        mb.enqueue_command(
            CONTROL_CHANNEL_SESSION,
            "coordinator_rotate",
            source="operator",
            payload={"agent_name": agent_name},
            coalesce_key="coordinator_rotate",
        )
    finally:
        mb.close()


def sync_task_store_usage(task_store: Task, usage: SessionUsageSummary) -> None:
    """Mirror live `SessionUsageSummary` totals and per-harness counters onto `task_store`."""
    total = usage.total
    task_store.sync_usage(
        total_tokens=total.total_tokens,
        cost_usd=total.cost_usd,
        by_harness=usage.by_harness,
        priced_tokens=total.priced_tokens,
        unpriced_tokens=total.unpriced_tokens,
    )


def _clear_managed_inner_budget_stops(
    eff: _bp.EffectiveSessionBudgetSnapshot,
    *,
    exclude_dir: Path,
) -> None:
    """Clear budget/deadline `stop.json` on coupled managed inner sessions after outer cap relief."""
    candidates: list[Path] = list(eff.managed_inner_directories)
    if eff.session_directory != exclude_dir and eff.session_directory not in candidates:
        candidates.append(eff.session_directory)
    for inner_dir in candidates:
        if inner_dir != exclude_dir and inner_dir.is_dir():
            inner_task = Task(inner_dir, auto_start_clock=False)
            if (prior_inner_stop := inner_task.recorded_stop) and prior_inner_stop.is_budget_limit:
                inner_task.clear_stop()
                if is_remote_ssh_mirror_directory(inner_dir):
                    enqueue_remote_control(
                        inner_dir,
                        kind="clear_task_stop",
                        payload={
                            "cause": prior_inner_stop.cause,
                            "revision_number": prior_inner_stop.revision_number,
                        },
                    )


def apply_session_budget_and_pause_overrides(
    session_directory: Path,
    *,
    budget: float | None = None,
    timeout: float | None = None,
    pause_after_cost: float | None = None,
    clear_triggered_pause: bool = False,
) -> None:
    """Apply CLI/UI `--budget`, `--timeout`, and `--pause-after-cost` overrides consistently.

    Writes updated global budget/time caps to the authoritative session (outer `rsi-default`
    session when coupled), syncs combined usage before publishing, and clears budget `stop.json`
    files across managed inner sessions so `forersi resume --budget` matches UI `controls.py`.
    """
    resolved_session = session_directory.resolve()
    if budget is not None or timeout is not None:
        eff = _bp.resolve_effective_session_budget_and_usage(resolved_session)
        authoritative_dir = eff.authoritative_session_directory
        auth_task = Task(authoritative_dir, auto_start_clock=False)
        if auth_task.current_task is None and authoritative_dir != resolved_session:
            authoritative_dir = resolved_session
            auth_task = Task(resolved_session, auto_start_clock=False)

        used_cost = max(auth_task.used_cost_usd, eff.combined_usage.total.cost_usd)
        used_elapsed = max(auth_task.elapsed_seconds, eff.effective_elapsed_seconds)
        if budget is not None and budget <= used_cost:
            raise ValueError(
                f"--budget (${budget:g}) must exceed current session spend (${used_cost:.2f})."
            )
        if timeout is not None and timeout <= used_elapsed:
            raise ValueError(
                f"--timeout ({timeout:g}s) must exceed active runtime ({used_elapsed:.1f}s)."
            )
        sync_task_store_usage(auth_task, eff.combined_usage)
        if (current_rev := auth_task.current_task) is not None and (
            auth_task.recorded_stop is None or auth_task.recorded_stop.is_budget_limit
        ):
            updates: dict[str, object] = {}
            if budget is not None:
                updates["cost_budget"] = budget
            if timeout is not None:
                updates["time_budget"] = timeout
            sub = current_rev.task_submission
            prior_auth_stop = auth_task.recorded_stop
            published_rev = auth_task.publish_task(
                sub.model_copy(update={"constraints": sub.constraints.model_copy(update=updates)}),
                allow_clear_stop=True,
            )
            _enqueue_task_revision_if_remote(
                authoritative_dir,
                published_rev,
                cleared_stop=(prior_auth_stop if auth_task.recorded_stop is None else None),
            )
            if auth_task.recorded_stop is None:
                _clear_managed_inner_budget_stops(eff, exclude_dir=authoritative_dir)

    if pause_after_cost is not None:
        _bp.arm_operator_pause_after_cost(resolved_session, pause_after_cost)
        _enqueue_operator_pause_if_remote(resolved_session)
    elif clear_triggered_pause:
        had_pause = _bp.operator_pause_state_path(resolved_session).is_file()
        _bp.clear_triggered_operator_pause_state(resolved_session)
        if had_pause and not _bp.operator_pause_state_path(resolved_session).is_file():
            _enqueue_operator_pause_if_remote(resolved_session)


def _extend_budget_sync(
    target_dir: Path,
    diagnostic_kind: str,
    viewed_dir: Path,
    viewed_usage: SessionUsageSummary,
) -> str | None:
    resolved_target = target_dir.resolve()
    eff = _bp.resolve_effective_session_budget_and_usage(
        resolved_target,
        own_usage=viewed_usage if resolved_target == viewed_dir.resolve() else None,
    )
    authoritative_dir = eff.authoritative_session_directory
    store = Task(authoritative_dir, auto_start_clock=False)
    rev = store.current_task
    if rev is None and authoritative_dir != resolved_target:
        authoritative_dir = resolved_target
        store = Task(resolved_target, auto_start_clock=False)
        rev = store.current_task
    if rev is None:
        return None
    constraints = rev.task_submission.constraints
    usage = eff.combined_usage
    step = _bp.DEFAULT_COMBINED_COST_BUDGET_USD
    if diagnostic_kind == "deadline":
        new_time = round(
            max(
                constraints.time_budget or 0.0,
                store.elapsed_seconds,
                eff.effective_elapsed_seconds,
            )
            + 7200.0,
            1,
        )
        updated_constraints = constraints.model_copy(update={"time_budget": new_time})
    else:
        total_cost = usage.total.cost_usd
        total_tokens = usage.total.total_tokens
        cost_exhausted, token_exhausted = _bp.exhausted_budget_axes(eff.budgets, usage)
        updates: dict[str, object] = {}
        if constraints.cost_budget is not None and (
            total_cost >= constraints.cost_budget or cost_exhausted
        ):
            updates["cost_budget"] = round(max(constraints.cost_budget, total_cost) + step, 2)
        if constraints.token_budget is not None and (
            total_tokens >= constraints.token_budget or token_exhausted
        ):
            updates["token_budget"] = max(constraints.token_budget, total_tokens) + 500_000_000
        normalized_usage = normalize_harness_usage_map(usage.by_harness)
        harness_budgets: dict[str, HarnessBudget] = {}
        mutated_harness = False
        for harness_key, cap in constraints.normalized_harness_budgets().items():
            harness_usage = normalized_usage.get(harness_key)
            used_cost = harness_usage.cost_usd if harness_usage else 0.0
            used_tokens = harness_usage.total_tokens if harness_usage else 0
            new_cost_cap, new_token_cap = cap.cost_budget, cap.token_budget
            if new_cost_cap is not None and used_cost >= new_cost_cap:
                mutated_harness = True
                new_cost_cap = round(max(new_cost_cap, used_cost) + step, 2)
            if new_token_cap is not None and used_tokens >= new_token_cap:
                mutated_harness = True
                new_token_cap = max(new_token_cap, used_tokens) + 500_000_000
            harness_budgets[harness_key] = HarnessBudget(
                token_budget=new_token_cap,
                cost_budget=new_cost_cap,
            )
        if mutated_harness:
            updates["harness_budgets"] = harness_budgets
        if not updates:
            if constraints.token_budget is not None and constraints.cost_budget is None:
                updates["token_budget"] = max(constraints.token_budget, total_tokens) + 500_000_000
            else:
                updates["cost_budget"] = round(
                    max(constraints.cost_budget or 0.0, total_cost) + step, 2
                )
        updated_constraints = constraints.model_copy(update=updates)
    sync_task_store_usage(store, usage)
    prior_store_stop = store.recorded_stop
    try:
        published_rev = store.publish_task(
            rev.task_submission.model_copy(update={"constraints": updated_constraints}),
            allow_clear_stop=True,
        )
    except ValueError as err:
        return str(err)
    _enqueue_task_revision_if_remote(
        authoritative_dir,
        published_rev,
        cleared_stop=(prior_store_stop if store.recorded_stop is None else None),
    )
    if store.recorded_stop is None:
        _clear_managed_inner_budget_stops(eff, exclude_dir=authoritative_dir)
    return None


async def extend_paused_session_budget(
    target_directory: Path,
    *,
    diagnostic_kind: str,
    viewed_directory: Path,
    viewed_usage: SessionUsageSummary,
) -> str | None:
    """Extend an exhausted deadline/budget cap on `target_directory` and clear budget stops."""
    return await asyncio.to_thread(
        _extend_budget_sync,
        target_directory,
        diagnostic_kind,
        viewed_directory,
        viewed_usage,
    )


def persist_session_budget_revision(
    *,
    session_directory: Path,
    output_dir: Path,
    updated_submission: TaskSubmission,
    record_updates: dict[str, object],
    workflow_state: WorkflowState | None,
    resume_after: bool,
    pause_at_cost_usd: float | None = None,
    intent_note: str = "",
) -> TaskRevision:
    """Sync usage, publish `updated_submission`, update `workflow.json`, `--pause-after-cost`, and intent."""
    resolved_session = session_directory.resolve()
    eff = _bp.resolve_effective_session_budget_and_usage(resolved_session)
    authoritative_dir = eff.authoritative_session_directory
    fresh_task = Task(resolved_session, auto_start_clock=False)
    sync_task_store_usage(fresh_task, eff.combined_usage)
    allow_clear_stop = bool(
        resume_after
        or (
            workflow_state != WorkflowState.RUNNING
            and fresh_task.recorded_stop is not None
            and fresh_task.recorded_stop.is_budget_limit
        )
    )
    target_submission = updated_submission
    auth_stop_cleared = True
    if eff.is_coupled and authoritative_dir != resolved_session:
        auth_task = Task(authoritative_dir, auto_start_clock=False)
        sync_task_store_usage(auth_task, eff.combined_usage)
        if (auth_rev := auth_task.current_task) is not None:
            cap_updates = {
                "cost_budget": updated_submission.constraints.cost_budget,
                "token_budget": updated_submission.constraints.token_budget,
                "time_budget": updated_submission.constraints.time_budget,
                "harness_budgets": dict(updated_submission.constraints.harness_budgets),
            }
            auth_sub = auth_rev.task_submission.model_copy(
                update={
                    "constraints": auth_rev.task_submission.constraints.model_copy(
                        update=cap_updates
                    )
                }
            )
            auth_clear_stop = bool(
                allow_clear_stop
                or (auth_task.recorded_stop is not None and auth_task.recorded_stop.is_budget_limit)
            )
            prior_auth_stop = auth_task.recorded_stop
            auth_published = auth_task.publish_task(auth_sub, allow_clear_stop=auth_clear_stop)
            auth_stop_cleared = auth_task.recorded_stop is None
            _enqueue_task_revision_if_remote(
                authoritative_dir,
                auth_published,
                cleared_stop=(prior_auth_stop if auth_stop_cleared else None),
            )
            target_submission = updated_submission.model_copy(
                update={
                    "constraints": updated_submission.constraints.model_copy(
                        update={
                            "cost_budget": None,
                            "token_budget": None,
                            "time_budget": None,
                            "harness_budgets": {},
                        }
                    )
                }
            )
    prior_fresh_stop = fresh_task.recorded_stop
    revision = fresh_task.publish_task(target_submission, allow_clear_stop=allow_clear_stop)
    _enqueue_task_revision_if_remote(
        resolved_session,
        revision,
        cleared_stop=(prior_fresh_stop if fresh_task.recorded_stop is None else None),
    )
    if auth_stop_cleared and fresh_task.recorded_stop is None:
        _clear_managed_inner_budget_stops(eff, exclude_dir=resolved_session)
    WorkflowRunner.update_session_record_fields(
        session_directory, record_updates, output_dir=output_dir
    )
    if is_remote_ssh_mirror_directory(resolved_session):
        pref_payload = {
            k: record_updates[k]
            for k in ("harness", "entry_model", "entry_effort")
            if k in record_updates
        }
        if pref_payload:
            enqueue_remote_control(
                resolved_session,
                kind="update_workflow_preferences",
                payload=pref_payload,
            )
    write_operator_pause_state(
        session_directory,
        pause_at_cost_usd=pause_at_cost_usd,
    )
    if cleaned_intent := intent_note.strip():
        record_operator_intent(
            session_directory,
            source="Operator intent update (TUI)",
            note=cleaned_intent,
        )
        if is_remote_ssh_mirror_directory(resolved_session):
            enqueue_remote_control(
                resolved_session,
                kind="set_operator_intent",
                payload={
                    "source": "Operator intent update (TUI)",
                    "summary": cleaned_intent,
                },
            )
        else:
            enqueue_coordinator_event(
                session_directory,
                kind="intent_notice",
                summary=cleaned_intent,
                source="Operator intent update (TUI)",
                relay_to_team=True,
            )
    return revision


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--finalize-paused-stop":
        target_directory = Path(sys.argv[2]).resolve()
        workflow_class = WorkflowRunner.resolve_saved_workflow_class(target_directory)
        asyncio.run(
            workflow_class.finalize_paused_session_stop(target_directory, "Stopped from UI")
        )
        raise SystemExit(0)
    raise SystemExit(2)
