# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Minimal durable checkpointing and seat identity recovery for `TaskDefaultWorkflow`.

Active node ownership, lifecycle status, and the experiment queue/claims live solely in
`explorations/lineage.sqlite3`; `checkpoint.json` persists only seat name counters/identities,
active Explorer steps, inboxes, retired transcript pointers, and closeout coordination flags.
Tolerates retired fields from older releases via `extra="ignore"`.
"""

from __future__ import annotations

import re
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, model_validator

from forersi.agent_runtimes.usage.store import (
    decode_member_entry,
    parse_member_seat_and_generation,
)
from forersi.config import WorkflowConfig
from forersi.utils.paths import exclusive_file_lock, write_private_text
from forersi.workflow_runtimes.workgroup import InboxNoticeCheckpoint

__all__ = [
    "CHECKPOINT_FILENAME",
    "EXPERIMENTERS_WORKGROUP_NAME",
    "EXPLORERS_WORKGROUP_NAME",
    "EvaluationMode",
    "InboxNoticeCheckpoint",
    "PendingCheckCheckpoint",
    "TaskDefaultWorkflowCheckpoint",
    "checkpoint_file_path",
    "load_checkpoint",
    "save_checkpoint",
]

CHECKPOINT_FILENAME = "checkpoint.json"
EXPLORERS_WORKGROUP_NAME = "explorers"
EXPERIMENTERS_WORKGROUP_NAME = "experimenters"

type EvaluationMode = str


class PendingCheckCheckpoint(BaseModel):
    """Serializable in-flight `BLIND_CHECK` submission preserved across pause/resume."""

    model_config = ConfigDict(extra="ignore")

    exploration_id: str
    summary: str = ""
    reusable_contributions: list[str] | None = None
    submission_token: str = ""


class TaskDefaultWorkflowCheckpoint(BaseModel):
    """Serializable orchestration checkpoint at `<session>/runtime/workflow/checkpoint.json`."""

    model_config = ConfigDict(extra="ignore")

    agent_name_counters: dict[str, int] = Field(default_factory=dict)
    coordinator_name: str | None = None
    baseline_settled: bool = False
    study_rounds: int = 0
    network_reachability: str = ""
    max_inflight_syntheses_override: int | None = None
    min_non_merge_nodes_between_syntheses_override: int | None = None
    knowledge_curation_interval_override: int | None = None
    requested_directions: list[str] = Field(default_factory=list)
    experimenter_env_ready: bool = False
    explorer_pool_agents: list[str] = Field(default_factory=list)
    experimenter_pool_agents: list[str] = Field(default_factory=list)
    explorer_active_steps: dict[str, str] = Field(default_factory=dict)
    unbound_slot_steps: dict[str, str] = Field(default_factory=dict)
    slot_feedbacks: dict[str, str] = Field(default_factory=dict)
    experiment_return_steps: dict[str, str] = Field(default_factory=dict)
    pending_checks: dict[str, PendingCheckCheckpoint] = Field(default_factory=dict)
    pending_agent_inboxes: dict[str, list[InboxNoticeCheckpoint]] = Field(default_factory=dict)
    retired_records: dict[str, list[str]] = Field(default_factory=dict)
    pending_closeout_candidate_id: str | None = None
    pending_closeout_due: bool = False
    pending_stop_condition: str | None = None
    pending_stop_evidence: str | None = None
    coordinator_settled_event_ids: list[str] = Field(default_factory=list)
    coordinator_decision_log: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _sync_pending_closeout_due(self) -> TaskDefaultWorkflowCheckpoint:
        if self.pending_closeout_candidate_id and not self.pending_closeout_due:
            self.pending_closeout_due = True
        return self


def checkpoint_file_path(session_directory: Path) -> Path:
    """Return `<session>/runtime/workflow/checkpoint.json`."""
    return (
        session_directory
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / CHECKPOINT_FILENAME
    )


def load_checkpoint(session_directory: Path) -> TaskDefaultWorkflowCheckpoint:
    """Load `<session>/runtime/workflow/checkpoint.json` and reconcile agent sequence floors."""
    path = checkpoint_file_path(session_directory)
    has_file = path.is_file()
    checkpoint = (
        TaskDefaultWorkflowCheckpoint.model_validate_json(path.read_text(encoding="utf-8"))
        if has_file
        else TaskDefaultWorkflowCheckpoint()
    )

    harnesses_root = (
        session_directory / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.HARNESSES_DIR_NAME
    )
    discovered: set[tuple[str, str]] = set()
    if harnesses_root.is_dir():
        for subdir in harnesses_root.iterdir():
            if subdir.is_dir():
                discovered |= _scan_harness_members(subdir)

    latest_by_role_seat: dict[tuple[str, str, int], tuple[int, str]] = {}
    for workgroup_name, agent_name in sorted(discovered):
        if agent_name == "coordinator":
            checkpoint.agent_name_counters["coordinator"] = max(
                checkpoint.agent_name_counters.get("coordinator", 0), 1
            )
        elif match := re.fullmatch(r"([a-z0-9_]+)-(\d+)(?:-\d+)?", agent_name):
            role_prefix, index = match[1], int(match[2])
            checkpoint.agent_name_counters[role_prefix] = max(
                checkpoint.agent_name_counters.get(role_prefix, 0), index
            )
        if (
            workgroup_name == WorkflowConfig.GLOBAL_WORKGROUP_NAME
            and (agent_name == "coordinator" or agent_name.startswith("coordinator-"))
            and checkpoint.coordinator_name is None
        ):
            checkpoint.coordinator_name = agent_name
        elif not has_file and f"{workgroup_name}/{agent_name}" not in checkpoint.retired_records:
            role_prefix, seat_num, gen_num = parse_member_seat_and_generation(agent_name)
            if seat_num >= 1:
                seat_key = (workgroup_name, role_prefix, seat_num)
                prior = latest_by_role_seat.get(seat_key)
                if prior is None or (gen_num, agent_name) > prior:
                    latest_by_role_seat[seat_key] = (gen_num, agent_name)

    if not has_file:
        for (workgroup_name, role_prefix, _), (_, agent_name) in sorted(
            latest_by_role_seat.items()
        ):
            if (
                workgroup_name == EXPERIMENTERS_WORKGROUP_NAME
                and role_prefix == "experimenter"
                and agent_name not in checkpoint.experimenter_pool_agents
            ):
                checkpoint.experimenter_pool_agents.append(agent_name)
            elif (
                workgroup_name == EXPLORERS_WORKGROUP_NAME
                and role_prefix == "explorer"
                and agent_name not in checkpoint.explorer_pool_agents
            ):
                checkpoint.explorer_pool_agents.append(agent_name)
    return checkpoint


def save_checkpoint(session_directory: Path, checkpoint: TaskDefaultWorkflowCheckpoint) -> None:
    """Atomically write `<session>/runtime/workflow/checkpoint.json` under a file lock."""
    path = checkpoint_file_path(session_directory)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with exclusive_file_lock(path.with_suffix(".lock")):
        write_private_text(
            path,
            checkpoint.model_dump_json(indent=2, exclude_none=True) + "\n",
        )


def _scan_harness_members(harness_directory: Path) -> set[tuple[str, str]]:
    """Decode `(workgroup_name, agent_name)` pairs from `member-<group_hex>-<agent_hex>*` entries."""
    if not harness_directory.is_dir():
        return set()
    members: set[tuple[str, str]] = set()
    for entry in harness_directory.iterdir():
        if (parsed := decode_member_entry(entry.name)) is not None:
            members.add((parsed[0], parsed[1]))
    return members
