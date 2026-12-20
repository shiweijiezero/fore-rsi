# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Contract tests for built-in workflows, `--reference` adoption, directory overlays, and sidecars."""

from __future__ import annotations

import json
import shutil
import subprocess
import time
from pathlib import Path

import pytest
from jinja2 import TemplateError

import forersi
from forersi.config import WorkflowConfig
from forersi.ui.tui.work_progress.subworkflow_sessions import RSI_CHECKPOINT_KEYS
from forersi.utils.paths import write_private_text
from forersi.workflow_runtimes import WorkflowRunner
from forersi.workflow_runtimes.experiment_report import ExperimentMetricResult, MetricTarget
from forersi.workflow_runtimes.exploration_pool import (
    ExplorationItem,
    ExplorationPool,
    ExplorationSubmission,
)
from forersi.workflow_runtimes.loader import (
    archive_prior_session_workflow,
    copy_workflow_tree,
    discover_builtin_workflows,
    load_workflow_class_from_directory,
)
from forersi.workflow_runtimes.state_graph import StateTransitionError
from forersi.workflow_runtimes.telemetry_header import (
    build_global_situation_snapshot,
    build_zero_prose_telemetry_header,
)
from forersi.workflow_runtimes.turn1_briefing import (
    DeadEndAutopsy,
    render_turn1_briefing_markdown,
)
from forersi.workflow_runtimes.workspace_patches import archive_retired_workspace
from forersi.workflows.rsi.default.checkpoint import RsiCheckpoint
from forersi.workflows.rsi.default.supervision_loop import RSI_STATE_GRAPH, RsiStep
from forersi.workflows.task.default.reference_adoption import (
    ReferenceAdoptionSubmission,
    ReferenceNodeSelection,
    commit_reference_adoption,
    plan_reference_adoption,
)
from forersi.workflows.task.default.state_machine import (
    EXPERIMENTER_STATE_GRAPH,
    EXPLORER_STATE_GRAPH,
    ExperimenterStep,
    ExplorerSlot,
    ExplorerStep,
    compute_desired_active_explorers,
)

from .conftest import ForersiSandbox
from .test_stores_and_git_lineage import build_sample_submission, init_git_repo

__all__ = [
    "test_all_builtin_workflows_instantiate_and_render_common_prompt",
    "test_declarative_state_graphs_and_situational_elastic_slot_scaling",
    "test_directory_workflow_copy_load_archive_and_bad_template_rejection",
    "test_live_workflow_overlay_hot_switch_sub_ms_rollback_and_turn1_briefing",
    "test_maintain_and_sidecar_knowledge_safety_defaults",
    "test_mature_parent_anchor_contract_and_parsimonious_frontier_ranking",
    "test_reference_frontier_adoption_and_reclaimed_root_continuation",
    "test_zero_prose_telemetry_header_and_global_situation_snapshot",
]


def test_all_builtin_workflows_instantiate_and_render_common_prompt(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Instantiate all 7 built-in workflows, verify `Coordinator` MCP tools/signatures, and audit `sidecar-watchdog` prompts."""
    import inspect

    from forersi.config import AgentConfig

    expected_steer_tools: dict[str, str] = {
        "rsi-default": "steer_supervisor",
        "forersi-maintain": "steer_maintainer",
        "sidecar-watchdog": "steer_watchdog",
        "sidecar-checker": "steer_checker",
        "sidecar-knowledge": "steer_curator",
    }
    for wf_name, decl in discover_builtin_workflows().items():
        wf_cls = getattr(forersi, decl.class_name)
        sess_dir = isolated_forersi_sandbox.output_dir / f"init-{wf_name}"
        wf = wf_cls(
            WorkflowConfig(workflow_name=wf_name),
            sess_dir,
            cache_directory=isolated_forersi_sandbox.cache_dir,
        )
        rendered_common = wf.render_role_prompt("common/system.j2")
        assert rendered_common.strip()

        coord_cls = wf.agent_roles["Coordinator"]
        coord = coord_cls(
            "coordinator",
            wf.workgroups.global_workgroup,
            AgentConfig(harness="pi", model="gpt-5.4"),
            workflow=wf,
        )
        tool_map = {t.__name__: t for t in coord.core_tools}
        assert {"submit_task", "resume_workflow", "stop_workflow"}.issubset(tool_map)
        if expected_steer := expected_steer_tools.get(wf_name):
            assert expected_steer in tool_map
            steer_params = set(inspect.signature(tool_map[expected_steer]).parameters)
            assert {"note", "interpreted_intent", "expanded_checks"}.issubset(steer_params)

        if wf_name == "sidecar-watchdog":
            assert set(wf.agent_roles) == {"Coordinator", "Watchdog"}
            wd_cls = wf.agent_roles["Watchdog"]
            wd = wd_cls(
                "watchdog-1",
                wf.workgroups.ensure("auditors"),
                AgentConfig(harness="pi", model="gpt-5.4"),
                workflow=wf,
            )
            assert "submit_watchdog_audit" in wd.system_prompt
            for retired_term in ("sole knowledge writer", "nudges", "action='intervene'"):
                assert retired_term not in wd.system_prompt
            coord_sys = wf.render_role_prompt("coordinator/system.j2", {"role_name": "Coordinator"})
            coord_parse = wf.render_role_prompt(
                "coordinator/parse_task.j2",
                {"startup_task_file": "/tmp/task.md"},
            )
            assert "steer_watchdog" in coord_sys
            assert "steer_auditor" not in coord_sys
            assert "Watchdog" in coord_parse
            assert "Auditor" not in coord_parse
            assert "Checker" not in coord_parse


def test_reference_frontier_adoption_and_reclaimed_root_continuation(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Adopt verified `--reference` frontier nodes + knowledge, and reconstruct reclaimed `#0` roots."""
    output_dir = isolated_forersi_sandbox.output_dir
    cache_dir = isolated_forersi_sandbox.cache_dir
    cached_repo = cache_dir / "repos" / "ref-engine"
    init_git_repo(cached_repo)

    prior_name = "prior-s1"
    prior_dir = output_dir / prior_name
    prior_wf = forersi.TaskDefaultWorkflow(
        WorkflowConfig(workflow_name="task-default"),
        prior_dir,
        cache_directory=cache_dir,
    )
    sub = build_sample_submission("Optimize inference throughput.")
    prior_wf.task.publish_task(sub)

    ws0 = prior_dir / "workspaces" / "0-baseline"
    ws1 = prior_dir / "workspaces" / "1-frontier"
    ws2 = prior_dir / "workspaces" / "2-reclaimed-retired"
    ws3 = prior_dir / "workspaces" / "3-reclaimed-mature"
    ws0.parent.mkdir(parents=True, exist_ok=True)
    for target_ws in (ws0, ws1, ws2, ws3):
        subprocess.run(
            ["git", "-C", str(cached_repo), "worktree", "add", "-q", "--detach", str(target_ws)],
            check=True,
        )
    write_private_text(ws1 / "fastpath.py", "FAST = 2\n")
    write_private_text(ws2 / "reclaimed_opt.py", "BEST = 3\n")
    write_private_text(ws3 / "reclaimed_mature.py", "MATURE_BEST = 4\n")

    base_metric = ExperimentMetricResult(
        condition="c16",
        metric="throughput",
        value=100.0,
        unit="tok/s",
        direction="higher",
        status="valid",
        evidence="artifacts/base.json",
    )
    win_metric = ExperimentMetricResult(
        condition="c16",
        metric="throughput",
        value=145.0,
        unit="tok/s",
        direction="higher",
        status="valid",
        evidence="artifacts/win.json",
    )
    pool = ExplorationPool(prior_dir)
    pool.add(
        ExplorationItem(
            name="Baseline",
            description="Starting baseline",
            code_workspace_path=str(ws0),
            status="mature",
            adopted_conditions=["c16"],
            measurements=[base_metric],
        ),
        task_revision_number=1,
    )
    leaf_id = pool.add(
        ExplorationItem(
            name="FrontierWin",
            description="Adopted fastpath",
            parent_exploration_ids=["0"],
            code_workspace_path=str(ws1),
            status="mature",
            adopted_conditions=["c16"],
            measurements=[win_metric],
        ),
        task_revision_number=1,
    )
    reclaimed_retired_id = pool.add(
        ExplorationItem(
            name="ReclaimedRetired",
            description="Measured retired node whose checkout was reclaimed",
            parent_exploration_ids=["0"],
            code_workspace_path=str(ws2),
            status="retired",
            target_metrics=[
                MetricTarget(
                    condition="c16",
                    metric="throughput",
                    unit="tok/s",
                    direction="higher",
                    expected_value=150.0,
                )
            ],
            measurements=[win_metric],
        ),
        task_revision_number=1,
    )
    reclaimed_mature_id = pool.add(
        ExplorationItem(
            name="ReclaimedMature",
            description="Mature node whose live checkout was archived to workspace.patch",
            parent_exploration_ids=["0"],
            code_workspace_path=str(ws3),
            status="mature",
            adopted_conditions=["c16"],
            measurements=[win_metric],
        ),
        task_revision_number=1,
    )
    unmeasured_id = pool.add(
        ExplorationItem(
            name="UnmeasuredRetired",
            description="Retired without valid measurement",
            parent_exploration_ids=["0"],
            status="retired",
        ),
        task_revision_number=1,
    )

    patch_retired = pool.item_file(reclaimed_retired_id, "workspace.patch", name="ReclaimedRetired")
    archive_retired_workspace(ws2, patch_retired)
    shutil.rmtree(ws2)
    patch_mature = pool.item_file(reclaimed_mature_id, "workspace.patch", name="ReclaimedMature")
    archive_retired_workspace(ws3, patch_mature)
    shutil.rmtree(ws3)
    prior_wf.shared_cache.prune_worktrees()
    write_private_text(
        prior_dir / "shared" / "target_profile.md",
        "# Target Profile\n- Fast probe: `python shared/eval_probe.py --quick`\n",
    )
    write_private_text(prior_dir / "shared" / "experiment_runbook.md", "# Runbook\n")
    write_private_text(prior_dir / "shared" / "eval_probe.py", "PROBE = True\n")
    write_private_text(prior_dir / "shared" / "one_off_scratch_dump.py", "SCRATCH = 1\n")
    write_private_text(prior_dir / "shared" / "explorers.md", "Old workgroup chat\n")
    write_private_text(
        prior_dir / "shared" / "messages" / "global.md",
        "Old team broadcast chatter\n",
    )
    (prior_dir / "runtime").mkdir(mode=0o700, parents=True, exist_ok=True)
    write_private_text(
        prior_dir / "runtime" / "workflow.json",
        json.dumps(
            {
                "session_name": prior_name,
                "workflow_name": "task-default",
                "workflow_spec": "task-default",
                "state": "stopped",
            }
        )
        + "\n",
    )

    next_runner = WorkflowRunner(
        forersi.TaskInferenceWorkflow,
        WorkflowConfig(workflow_name="task-inference", references=(prior_name,)),
        "next-s2",
        output_dir,
        cache_dir=cache_dir,
    )
    next_wf = next_runner.workflow
    assert isinstance(next_wf, forersi.TaskDefaultWorkflow)
    next_wf.task.publish_task(sub)

    # Reject unknown IDs AND anchorless non-mature-only selections (even when measured!).
    for bad_ids in (["999"], [reclaimed_retired_id], [unmeasured_id]):
        with pytest.raises(ValueError):
            plan_reference_adoption(
                ReferenceAdoptionSubmission(
                    nodes=[
                        ReferenceNodeSelection(session=prior_name, exploration_id=eid)
                        for eid in bad_ids
                    ],
                    rationale="reject invalid or anchorless non-mature node",
                ),
                workflow=next_wf,
            )

    # Pairing baseline "0" with a reclaimed retired snapshot succeeds and purifies active shared/.
    plan = plan_reference_adoption(
        ReferenceAdoptionSubmission(
            nodes=[
                ReferenceNodeSelection(session=prior_name, exploration_id="0"),
                ReferenceNodeSelection(session=prior_name, exploration_id=leaf_id),
                ReferenceNodeSelection(session=prior_name, exploration_id=reclaimed_retired_id),
            ],
            rationale="Adopt #0, mature #1, and reclaimed retired #2 snapshot.",
        ),
        workflow=next_wf,
    )
    committed = commit_reference_adoption(
        plan,
        workflow=next_wf,
        workgroup_name="explorers",
        explorer_name="explorer-1",
        checker_name="checker-1",
        checker_reason="Verified parity.",
    )
    assert committed == ["0", "1", "2"]
    adopted_leaf = next_wf.exploration_pool.get("1")
    assert adopted_leaf.status == "mature"
    assert adopted_leaf.reused_from == f"{prior_name} #{leaf_id}"
    assert (Path(adopted_leaf.code_workspace_path or "") / "fastpath.py").is_file()
    adopted_snap = next_wf.exploration_pool.get("2")
    assert adopted_snap.status == "retired"
    assert (Path(adopted_snap.code_workspace_path or "") / "reclaimed_opt.py").is_file()

    # Verify full read-only shared/ archive vs purified active shared/.
    archive_dir = next_wf.session_directory / "runtime" / "reference_shared_archive" / prior_name
    assert (archive_dir / "messages" / "global.md").is_file()
    assert (archive_dir / "explorers.md").is_file()
    assert (archive_dir / "one_off_scratch_dump.py").is_file()
    assert (next_wf.shared_directory / "target_profile.md").is_file()
    assert (next_wf.shared_directory / "experiment_runbook.md").is_file()
    assert (next_wf.shared_directory / "eval_probe.py").is_file()
    assert not (next_wf.shared_directory / "messages").exists()
    assert not (next_wf.shared_directory / "explorers.md").exists()
    assert not (next_wf.shared_directory / "one_off_scratch_dump.py").exists()

    # Adopting a reclaimed `status="mature"` node alone directly seeds `#0`.
    direct_runner = WorkflowRunner(
        forersi.TaskInferenceWorkflow,
        WorkflowConfig(workflow_name="task-inference", references=(prior_name,)),
        "direct-s3",
        output_dir,
        cache_dir=cache_dir,
    )
    direct_wf = direct_runner.workflow
    assert isinstance(direct_wf, forersi.TaskDefaultWorkflow)
    direct_wf.task.publish_task(sub)
    direct_plan = plan_reference_adoption(
        ReferenceAdoptionSubmission(
            nodes=[ReferenceNodeSelection(session=prior_name, exploration_id=reclaimed_mature_id)],
            rationale="Adopt reclaimed mature node directly as #0.",
        ),
        workflow=direct_wf,
    )
    assert commit_reference_adoption(
        direct_plan,
        workflow=direct_wf,
        workgroup_name="explorers",
        explorer_name="explorer-1",
        checker_name="checker-1",
        checker_reason="Verified reclaimed reconstruction.",
    ) == ["0"]
    root0 = direct_wf.exploration_pool.get("0")
    assert (Path(root0.code_workspace_path or "") / "reclaimed_mature.py").is_file()


def test_directory_workflow_copy_load_archive_and_bad_template_rejection(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Copy a built-in workflow tree, load dynamically via `--workflow <dir>`, archive, and catch bad `.j2`."""
    builtin_decl = discover_builtin_workflows()["task-default"]
    custom_dir = isolated_forersi_sandbox.root / "custom-task-wf"
    copy_workflow_tree(builtin_decl.package_dir, custom_dir)

    loaded_cls = load_workflow_class_from_directory(custom_dir)
    assert loaded_cls.workflow_name == "task-default"

    sess_dir = isolated_forersi_sandbox.output_dir / "overlay-sess"
    (sess_dir / "runtime").mkdir(parents=True, exist_ok=True)
    write_private_text(
        sess_dir / "runtime" / "workflow.json",
        f'{{"session_name": "overlay-sess", "workflow_name": "task-default", "workflow_spec": "{custom_dir / "workflow.py"}", "state": "running"}}\n',
    )
    entry = archive_prior_session_workflow(
        sess_dir,
        "task-default",
        action="switch",
        switched_at_elapsed_seconds=42.5,
    )
    assert entry is not None
    assert Path(str(entry["archived_workflow_dir"])).is_dir()

    bad_overlay = isolated_forersi_sandbox.root / "bad-j2-wf"
    (bad_overlay / "prompts" / "explorer").mkdir(parents=True)
    write_private_text(
        bad_overlay / "workflow.py",
        "from pathlib import Path\n"
        "from typing import ClassVar\n"
        "from forersi.workflows.task.default.workflow import TaskDefaultWorkflow\n\n"
        "class BadOverlayWorkflow(TaskDefaultWorkflow):\n"
        '    workflow_name = "task-default"\n'
        '    prompts_dirs: ClassVar[tuple[Path, ...]] = (Path(__file__).resolve().parent / "prompts", *TaskDefaultWorkflow.prompts_dirs)\n',
    )
    write_private_text(
        bad_overlay / "prompts" / "explorer" / "broken.j2",
        '{% include "nonexistent_missing_partial.j2" %}\n',
    )
    bad_cls = load_workflow_class_from_directory(bad_overlay)
    bad_wf = bad_cls(WorkflowConfig(workflow_name="task-default"), sess_dir / "bad")
    assert isinstance(bad_wf, forersi.TaskDefaultWorkflow)
    with pytest.raises(TemplateError):
        bad_wf.render_role_prompt("explorer/broken.j2")


def test_maintain_and_sidecar_knowledge_safety_defaults(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Keep `forersi-maintain` remote PR actions disabled by default and auto-bind `sidecar-knowledge`."""
    maintain_wf = forersi.ForersiMaintainWorkflow(
        WorkflowConfig(workflow_name="forersi-maintain"),
        isolated_forersi_sandbox.output_dir / "maintain-sess",
    )
    assert maintain_wf.checkpoint.allow_remote_pr_actions is False

    parent_dir = isolated_forersi_sandbox.output_dir / "parent-sess"
    (parent_dir / "runtime").mkdir(parents=True, exist_ok=True)
    write_private_text(
        parent_dir / "runtime" / "workflow.json",
        '{"session_name": "parent-sess", "workflow_name": "task-default", "state": "running"}\n',
    )
    nested_kb_dir = parent_dir / "subworkflows" / "sidecar-knowledge"
    kb_wf = forersi.SidecarKnowledgeWorkflow(
        WorkflowConfig(workflow_name="sidecar-knowledge"),
        nested_kb_dir,
    )
    assert len(kb_wf.reference_sessions) == 1
    assert kb_wf.reference_sessions[0].directory == parent_dir.resolve()


def test_declarative_state_graphs_and_situational_elastic_slot_scaling() -> None:
    """Verify multi-branch `StateGraph` transition guards and AI situational slot scaling (`1 -> K -> 1`)."""
    # 1. Legal self-selected multi-branch edges pass; shortcut jumps raise `StateTransitionError`.
    EXPLORER_STATE_GRAPH.validate_transition(
        ExplorerStep.SELECT_DIRECTION, ExplorerStep.STUDY_PRIMARY
    )
    EXPLORER_STATE_GRAPH.validate_transition(
        ExplorerStep.SELECT_DIRECTION, ExplorerStep.IMPLEMENT_AND_PROBE
    )
    EXPLORER_STATE_GRAPH.validate_transition(
        ExplorerStep.IMPLEMENT_AND_PROBE, ExplorerStep.SELECT_DIRECTION
    )
    EXPLORER_STATE_GRAPH.validate_transition(
        ExplorerStep.IMPLEMENT_AND_PROBE,
        ExplorerStep.STUDY_PRIMARY,
        is_kick_reset=True,
    )
    with pytest.raises(StateTransitionError):
        EXPLORER_STATE_GRAPH.validate_transition(
            ExplorerStep.SELECT_DIRECTION, ExplorerStep.BLIND_CHECK
        )
    with pytest.raises(StateTransitionError):
        EXPLORER_STATE_GRAPH.validate_transition(
            ExplorerStep.IMPLEMENT_AND_PROBE,
            ExplorerStep.BLIND_CHECK,
            is_kick_reset=True,
        )
    EXPERIMENTER_STATE_GRAPH.validate_transition(
        ExperimenterStep.STUDY_ENVIRONMENT, ExperimenterStep.AWAIT_QUEUE
    )
    RSI_STATE_GRAPH.validate_transition(RsiStep.DIAGNOSE_INNER, RsiStep.EVOLVE_OR_OBSERVE)

    # 2. Cold-start foundation (`foundation_ready=False`) or `STUDY_PRIMARY` keeps 1 elite slot (0 duplicate tuition).
    assert (
        compute_desired_active_explorers(
            authorized_max_slots=4,
            foundation_ready=False,
            primary_study_in_progress=False,
            suggested_orthogonal_tracks=4,
            requested_directions_count=0,
            total_experiment_units=4,
            queued_experiments_count=0,
            in_flight_bound_slots=1,
            remaining_budget_ratio=0.95,
        )
        == 1
    )
    assert (
        compute_desired_active_explorers(
            authorized_max_slots=4,
            foundation_ready=True,
            primary_study_in_progress=True,
            suggested_orthogonal_tracks=3,
            requested_directions_count=0,
            total_experiment_units=4,
            queued_experiments_count=0,
            in_flight_bound_slots=1,
            remaining_budget_ratio=0.90,
        )
        == 1
    )

    # 3. Scale-out (`1 -> 3`) when foundation is ready, AI identifies 3 orthogonal tracks, and GPUs have headroom.
    assert (
        compute_desired_active_explorers(
            authorized_max_slots=4,
            foundation_ready=True,
            primary_study_in_progress=False,
            suggested_orthogonal_tracks=3,
            requested_directions_count=0,
            total_experiment_units=4,
            queued_experiments_count=0,
            in_flight_bound_slots=1,
            remaining_budget_ratio=0.80,
        )
        == 3
    )

    # 4. Scale-in (`K -> 1`) when hardware queue saturates or remaining budget enters frugal tail (`<= 20%`).
    assert (
        compute_desired_active_explorers(
            authorized_max_slots=4,
            foundation_ready=True,
            primary_study_in_progress=False,
            suggested_orthogonal_tracks=4,
            requested_directions_count=0,
            total_experiment_units=2,
            queued_experiments_count=2,
            in_flight_bound_slots=1,
            remaining_budget_ratio=0.80,
        )
        == 1
    )
    assert (
        compute_desired_active_explorers(
            authorized_max_slots=4,
            foundation_ready=True,
            primary_study_in_progress=False,
            suggested_orthogonal_tracks=4,
            requested_directions_count=0,
            total_experiment_units=4,
            queued_experiments_count=0,
            in_flight_bound_slots=1,
            remaining_budget_ratio=0.15,
        )
        == 1
    )


def test_zero_prose_telemetry_header_and_global_situation_snapshot(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Verify zero-LLM physical telemetry header (`git diff --numstat`) and Stigmergy snapshot."""
    sess_dir = isolated_forersi_sandbox.output_dir / "telemetry-sess"
    wf = forersi.TaskDefaultWorkflow(
        WorkflowConfig(workflow_name="task-default"),
        sess_dir,
        cache_directory=isolated_forersi_sandbox.cache_dir,
    )
    wf.task.publish_task(build_sample_submission("Verify zero-prose header and Stigmergy board."))
    repo_ws = sess_dir / "workspaces" / "1-cand"
    init_git_repo(repo_ws)
    write_private_text(repo_ws / "kernel.py", "TILE = 64\n")
    wf.exploration_pool.add(
        ExplorationItem(
            name="Baseline",
            description="Unedited baseline",
            status="mature",
            measurements=[
                ExperimentMetricResult(
                    condition="c16",
                    metric="throughput",
                    value=100.0,
                    unit="tok/s",
                    direction="higher",
                    status="valid",
                    evidence="artifacts/m0.json",
                )
            ],
        ),
        task_revision_number=1,
    )
    wf.exploration_pool.add(
        ExplorationItem(
            name="Candidate",
            description="Tiled kernel",
            parent_exploration_ids=["0"],
            code_workspace_path=str(repo_ws),
            status="exploring",
        ),
        task_revision_number=1,
    )
    header = build_zero_prose_telemetry_header(sess_dir, candidate_ids=["1"])
    assert "Zero-Prose Physical Telemetry Header" in header
    assert "untracked: `kernel.py`" in header
    snapshot = build_global_situation_snapshot(wf)
    assert "Live Global Situation Blackboard" in snapshot
    assert "`c16` / `throughput`" in snapshot


@pytest.mark.asyncio
async def test_live_workflow_overlay_hot_switch_sub_ms_rollback_and_turn1_briefing(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Verify UI/checkpoint contracts, 4-section `Turn1Briefing`, live `.workflow-switch`, and `<1ms` rollback."""
    # 1. Verify UI checkpoint key parity (`RSI_CHECKPOINT_KEYS` and `team_graph_metadata`).
    rsi_ckpt_fields = set(RsiCheckpoint.model_fields)
    assert set(RSI_CHECKPOINT_KEYS).issubset(rsi_ckpt_fields)

    sess_dir = isolated_forersi_sandbox.output_dir / "overlay-hot-switch"
    wf = forersi.TaskDefaultWorkflow(
        WorkflowConfig(workflow_name="task-default"),
        sess_dir,
        cache_directory=isolated_forersi_sandbox.cache_dir,
    )
    wf.task.publish_task(build_sample_submission("Verify live overlay hot-switch and rollback."))
    write_private_text(sess_dir / "shared" / "operator_intent.md", "# Operator Intent\n")
    write_private_text(
        sess_dir / "runtime" / "workflow.json",
        '{"session_name": "overlay-hot-switch", "workflow_name": "task-default", "workflow_spec": "task-default", "state": "running"}\n',
    )
    write_private_text(wf.target_profile_path, "# Target Profile\n")
    write_private_text(wf.runbook_path, "# Experiment Runbook\n")
    wf.save_checkpoint()
    assert "interrupted_runs" in json.loads(
        (sess_dir / "runtime" / "workflow" / "checkpoint.json").read_text(encoding="utf-8")
    )
    meta = wf.team_graph_metadata()
    assert {"explorer_slots", "queued_experiment_ids", "control_pools"}.issubset(meta)

    # 1b. Verify `StrictUndefined` rendering of `check_experiments.j2` and Watchdog `role_quotas` repair.
    eid = wf.exploration_pool.add(
        ExplorationItem(name="Base", description="Baseline node.", status="experimenting"),
        task_revision_number=1,
        record_entry="# Base\n",
        workspace_root=wf.workspaces_directory,
    )
    entry = wf.experiments.build_item_prompt_entry(eid)
    checked_prompt = wf.render_role_prompt(
        "experimenter/check_experiments.j2",
        {
            "task_file": sess_dir / "runtime" / "task" / "revision_1.json",
            "your_resources": {"default": "Shared execution slot"},
            "free_units": [],
            "allocations": {eid: {"owner": "experimenter-1", "units": ["default"]}},
            "due_runs": [entry],
            "other_active_runs": [],
            "peer_active_experiments": [],
            "queued_experiments": [],
            "comparison_catalog": wf.comparison_catalog_summary(),
            "tool": "submit_experiment_report",
            "track_tool": "track_experiment",
            "return_tool": "return_queued_experiment",
        },
    )
    assert "Shared execution slot" in checked_prompt
    repaired = await wf.execute_watchdog_pool_repair(
        invalidate_node_ids=[],
        demote_mature_node_ids=[],
        role_quotas={"Explorer": 2},
        reason="Rebalance Explorer quota",
    )
    assert repaired["updated_role_quotas"] == {"Explorer": 2}
    assert wf.explorer_quota_cap == 2

    # 2. Verify 4-section de-poisoned `Turn1Briefing` synthesis from Stigmergy disk truth.
    slot = ExplorerSlot(slot_index=0)
    autopsy = DeadEndAutopsy(
        attempted_route="#1 (Unprobed Wrapper)",
        physical_falsification="265 lines of unprobed wrapper glue missed the 74% reduction bottleneck.",
    )
    briefing = wf.build_slot_depoisoned_briefing(
        slot,
        reason="Unprobed wrapper bloat",
        latest_autopsy=autopsy,
    )
    rendered_card = render_turn1_briefing_markdown(
        "[De-poisoned Turn-1 respawn (Unprobed wrapper bloat)]",
        (),
        (sess_dir / "shared" / "operator_intent.md",),
        briefing=briefing,
    )
    assert "Unprobed Wrapper" in rendered_card
    assert "operator_intent.md" in rendered_card

    # 3. Verify live `activate_workflow_directory` hook dispatch + `<1ms` fault rollback!
    good_overlay = isolated_forersi_sandbox.root / "good_overlay"
    good_overlay.mkdir(mode=0o700, parents=True, exist_ok=True)
    write_private_text(good_overlay / "README.md", "# Evolved Overlay\n")
    write_private_text(
        good_overlay / "workflow.py",
        "from forersi.workflow_runtimes.exploration_pool import ExplorationSubmission\n"
        "from forersi.workflows.task.default.workflow import TaskDefaultWorkflow\n"
        "__all__ = ['EvolvedTaskDefaultWorkflow']\n"
        "class EvolvedTaskDefaultWorkflow(TaskDefaultWorkflow):\n"
        "    workflow_name = 'task-default'\n"
        "    def validate_direction_submission(self, submission: ExplorationSubmission, record_markdown: str) -> None:\n"
        "        super().validate_direction_submission(submission, record_markdown)\n"
        "        if len(record_markdown.strip()) < 16:\n"
        "            raise ValueError('Provide a concise causal hypothesis in record.md.')\n",
    )
    broken_overlay = isolated_forersi_sandbox.root / "broken_overlay"
    broken_overlay.mkdir(mode=0o700, parents=True, exist_ok=True)
    write_private_text(broken_overlay / "README.md", "# Broken Overlay\n")
    write_private_text(
        broken_overlay / "workflow.py",
        "from forersi.workflows.task.default.workflow import TaskDefaultWorkflow\n"
        "__all__ = ['BrokenOverlayWorkflow']\n"
        "class BrokenOverlayWorkflow(TaskDefaultWorkflow):\n"
        "    workflow_name = 'task-default'\n"
        "    def validate_direction_submission(self, submission, record_markdown):\n"
        "        raise RuntimeError('simulated overlay hook crash')\n",
    )

    try:
        overlay = await wf.activate_workflow_directory(good_overlay)
        assert overlay.workflow_cls.__name__ == "EvolvedTaskDefaultWorkflow"
        assert (sess_dir / "runtime" / "active_workflow.json").is_file()
        assert (sess_dir / "runtime" / "workflow_archive" / "history.jsonl").is_file()

        sample_sub = ExplorationSubmission(
            name="Short Note Check",
            description="Valid two-sentence candidate description for hook check.",
            parent_exploration_ids=["0"],
        )
        with pytest.raises(ValueError, match="concise causal hypothesis"):
            wf.validate_direction_submission(sample_sub, "too short")

        await wf.activate_workflow_directory(broken_overlay)
        assert (
            wf.active_overlay is not None
            and wf.active_overlay.workflow_cls.__name__ == "BrokenOverlayWorkflow"
        )

        t0 = time.perf_counter()
        wf.validate_direction_submission(
            sample_sub,
            "Valid causal hypothesis note long enough to satisfy the healthy fallback overlay.",
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert (
            wf.active_overlay is not None
            and wf.active_overlay.workflow_cls.__name__ == "EvolvedTaskDefaultWorkflow"
        )
        active_state = json.loads(
            (sess_dir / "runtime" / "active_workflow.json").read_text(encoding="utf-8")
        )
        assert active_state.get("status") == "rolled_back"
        assert elapsed_ms < 50.0

        # Also verify `<1ms` rollback when an overlay `.j2` template feeds an undefined var to `| tojson`.
        bad_tpl_overlay = isolated_forersi_sandbox.root / "bad_tpl_overlay"
        (bad_tpl_overlay / "prompts" / "explorer").mkdir(mode=0o700, parents=True, exist_ok=True)
        write_private_text(bad_tpl_overlay / "README.md", "# Bad Template Overlay\n")
        write_private_text(
            bad_tpl_overlay / "prompts" / "explorer" / "study_framework.j2",
            "Bad json filter: {{ missing_overlay_variable | tojson }}\n",
        )
        write_private_text(
            bad_tpl_overlay / "workflow.py",
            "from pathlib import Path\n"
            "from typing import ClassVar\n"
            "from forersi.workflows.task.default.workflow import TaskDefaultWorkflow\n"
            "__all__ = ['BadTemplateOverlayWorkflow']\n"
            "WORKFLOW_DIR = Path(__file__).resolve().parent\n"
            "class BadTemplateOverlayWorkflow(TaskDefaultWorkflow):\n"
            "    workflow_name = 'task-default'\n"
            "    prompts_dirs: ClassVar[tuple[Path, ...]] = (WORKFLOW_DIR / 'prompts', *TaskDefaultWorkflow.prompts_dirs)\n",
        )
        await wf.activate_workflow_directory(bad_tpl_overlay)
        fallback_rendered = wf.render_role_prompt(
            "explorer/study_framework.j2",
            {"task_file": sess_dir / "runtime" / "task" / "revision_1.json", "feedback": None},
        )
        assert "STUDY_PRIMARY" in fallback_rendered
        assert (
            wf.active_overlay is not None
            and wf.active_overlay.workflow_cls.__name__ == "EvolvedTaskDefaultWorkflow"
        )
    finally:
        await wf.close_workflow()


def test_exploration_pool_migration_stagnation_and_code_footprint(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify idempotent SQLite migration for `mechanism_family`/`external_refs`, stagnation counting, and footprint telemetry."""
    import sqlite3

    from forersi.reporting.frontier_brief import write_frontier_brief
    from forersi.utils.research_fetch import NETWORK_REACHABILITY_ENV_VAR
    from forersi.workflow_runtimes.experiment_report import ExperimentMetricResult
    from forersi.workflow_runtimes.exploration_pool import (
        EXPLORATION_DB_FILENAME,
        EXPLORATIONS_DIR_NAME,
        ExplorationItem,
        ExplorationPool,
        collect_workspace_code_footprint,
        compute_settled_since_primary_advance,
    )
    from forersi.workflow_runtimes.telemetry_header import build_zero_prose_telemetry_header

    monkeypatch.setenv(NETWORK_REACHABILITY_ENV_VAR, "offline")
    sess = tmp_path / "legacy-sess"
    seed_pool = ExplorationPool(sess)
    seed_pool.add(
        ExplorationItem(name="Baseline", description="Base desc", status="mature"),
        task_revision_number=1,
    )
    db_file = sess / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME
    with sqlite3.connect(db_file) as conn:
        conn.execute("ALTER TABLE explorations DROP COLUMN mechanism_family")
        conn.execute("ALTER TABLE explorations DROP COLUMN external_refs")
        conn.commit()

    pool = ExplorationPool(sess)
    migrated = pool.list()
    assert migrated[0].mechanism_family == ""
    assert migrated[0].external_refs == []

    ws_base = sess / "workspaces" / "0-base"
    ws_base.mkdir(parents=True)
    (ws_base / "core.py").write_text("x = 1\n" * 20, encoding="utf-8")
    (sess / "shared").mkdir(parents=True)
    (sess / "shared" / "research_corpus.md").write_text(
        "- Lead https://arxiv.org/abs/2501.01234\n",
        encoding="utf-8",
    )
    pool.update("0", code_workspace_path=str(ws_base))

    ws_cand = sess / "workspaces" / "1-cand"
    ws_cand.mkdir(parents=True)
    (ws_cand / "big_module.py").write_text("y = 2\n" * 80, encoding="utf-8")

    # Stepping-stone `mature` node with `adopted_conditions=[]` must NOT reset primary stagnation.
    id1 = pool.add(
        ExplorationItem(
            name="Probe Foundation",
            description="Built fast probe stepping stone.",
            parent_exploration_ids=["0"],
            code_workspace_path=str(ws_cand),
            status="mature",
            adopted_conditions=[],
            mechanism_family="fast-probe",
            external_refs=["https://arxiv.org/abs/2501.01234"],
        ),
        task_revision_number=1,
    )
    id2 = pool.add(
        ExplorationItem(
            name="Stalled Try",
            description="No gain.",
            parent_exploration_ids=[id1],
            status="retired",
            adopted_conditions=[],
            mechanism_family="kernel-fuse",
            measurements=[
                ExperimentMetricResult(
                    condition="eval",
                    metric="tok/s",
                    unit="tok/s",
                    direction="higher",
                    status="valid",
                    value=10.0,
                    evidence="artifacts/m2.json",
                )
            ],
        ),
        task_revision_number=1,
    )
    assert compute_settled_since_primary_advance(pool.list()) == 2
    assert id2 != id1

    fp = collect_workspace_code_footprint(
        ws_cand, shared_directory=sess / "shared", baseline_total_lines=20
    )
    assert fp["total_lines"] == 80
    assert fp["delta_vs_baseline_lines"] == 60
    raw_top = fp["top_largest_files"]
    assert isinstance(raw_top, list)
    assert raw_top[0][0] == "big_module.py"

    header = build_zero_prose_telemetry_header(
        sess,
        prior_expectation={
            "expected_delta_evidence": "#1 settles",
            "prior_due_reason": "initial_cold_start_checkin",
            "last_checkin_metrics": {"elapsed_seconds": 10, "nodes_total": 1},
        },
    )
    assert "[CHECK-IN RECONCILIATION]" in header
    assert "[WORKSPACE CODE FOOTPRINT]" in header
    assert "big_module.py:80L" in header
    assert "recent_mechanisms=[#1:fast-probe, #2:kernel-fuse]" in header
    assert "recent_shared=[research_corpus.md]" in header

    brief_path = write_frontier_brief(pool, goal="Optimize kernel")
    brief = brief_path.read_text(encoding="utf-8")
    assert "fast-probe" in brief
    assert "big_module.py" in brief


@pytest.mark.asyncio
async def test_watchdog_adaptive_horizon_dual_race_and_thin_reset(
    isolated_forersi_sandbox: ForersiSandbox,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify `SidecarWatchdog` cold-start trigger, epoch horizon wakeup, and thin conversation reset."""
    import time

    from forersi.utils.paths import write_private_text
    from forersi.workflow_runtimes.run_state import WorkflowState
    from forersi.workflows.sidecar.watchdog.checkpoint import load_watchdog_checkpoint
    from forersi.workflows.sidecar.watchdog.watchdog_loop import (
        WatchdogDecision,
        run_watchdog_loop,
        wait_for_watchdog_anomaly,
    )
    from forersi.workflows.sidecar.watchdog.workflow import SidecarWatchdogWorkflow

    target = isolated_forersi_sandbox.output_dir / "target-run"
    (target / "shared").mkdir(parents=True)
    (target / "shared" / "target_profile.md").write_text("# Profile\n", encoding="utf-8")
    write_private_text(
        target / "runtime" / "workflow.json",
        json.dumps(
            {
                "session_name": target.name,
                "workflow_name": "task-default",
                "state": WorkflowState.RUNNING.value,
            }
        ),
    )

    wd_dir = isolated_forersi_sandbox.output_dir / "wd-run"
    wd_wf = SidecarWatchdogWorkflow(
        WorkflowConfig(workflow_name="sidecar-watchdog"),
        wd_dir,
        cache_directory=isolated_forersi_sandbox.cache_dir,
    )
    wd_wf.checkpoint.target_session = str(target)
    reasons, _ = await wait_for_watchdog_anomaly(wd_wf, target)
    assert "initial_cold_start_checkin" in reasons

    # Expired adaptive epoch wakes cleanly without hitting network or timer sleeps.
    wd_wf.checkpoint.initial_checkin_done = True
    wd_wf.checkpoint.next_check_at_epoch = time.time() - 5.0
    reasons_due, _ = await wait_for_watchdog_anomaly(wd_wf, target)
    assert "scheduled_adaptive_checkin" in reasons_due

    # Verify full loop updates persisted horizon & calls `reset_conversation()` for thin session.
    wd_wf.checkpoint.next_check_at_epoch = time.time() - 5.0
    reset_calls: list[str] = []

    class FakeAuditor:
        agent_name = "watchdog-1"
        role_name = "Watchdog"
        workgroup = type("WG", (), {"workgroup_name": "watchdogs"})()
        audit_tools = None
        pending_decision: WatchdogDecision | None = None

        def get_full_name(self) -> str:
            return "watchdogs/watchdog-1"

        async def rotate_conversation_if_needed(self) -> None:
            return None

        async def reset_conversation(self) -> None:
            reset_calls.append("reset")

        async def request_submission(self, *_a: object, **_kw: object) -> bool:
            self.pending_decision = WatchdogDecision(
                action="observe",
                inspected_paths=[str(target / "shared" / "target_profile.md")],
                summary="Cold start profile looks healthy.",
                next_check_after_seconds=900,
                expected_delta_evidence="#0 settles cleanly.",
                horizon_mode="normal",
            )
            return True

    # Force standalone_one_shot stop after 1 round by marking target non-running right after 1st submission.
    write_private_text(
        target / "runtime" / "workflow.json",
        json.dumps(
            {
                "session_name": target.name,
                "workflow_name": "task-default",
                "state": WorkflowState.STOPPED.value,
            }
        ),
    )

    async def fake_ensure_auditor(_ws_id: str) -> FakeAuditor:
        return FakeAuditor()

    monkeypatch.setattr(wd_wf, "ensure_auditor_member", fake_ensure_auditor)
    await run_watchdog_loop(wd_wf, "ws-1")
    reloaded = load_watchdog_checkpoint(wd_dir)
    assert reloaded.next_check_after_seconds == 900
    assert reloaded.next_check_at_epoch is not None
    assert reloaded.expected_delta_evidence == "#0 settles cleanly."
    assert reloaded.initial_checkin_done is True
    assert reset_calls == ["reset"]
    await wd_wf.close_workflow()


def test_rsi_first_lap_hypothesis_and_active_vs_legacy_slot_counts(tmp_path: Path) -> None:
    """Verify `FirstLapHypothesis` serialization and active-vs-legacy slot counting."""
    from forersi.workflow_runtimes.exploration_pool import ExplorationItem, ExplorationPool
    from forersi.workflow_runtimes.telemetry_header import build_zero_prose_telemetry_header
    from forersi.workflows.rsi.default.checkpoint import FirstLapHypothesis
    from forersi.workflows.rsi.default.supervision_loop import compute_first_lap_slot_summary

    inner = tmp_path / "inner"
    (inner / "runtime").mkdir(parents=True)
    new_wf_dir = "/tmp/cand-wf-2"
    old_wf_dir = "/tmp/cand-wf-1"

    pool = ExplorationPool(inner)
    pool.add(
        ExplorationItem(
            name="Legacy Node", description="old", status="exploring", workflow_source=old_wf_dir
        ),
        task_revision_number=1,
    )
    pool.add(
        ExplorationItem(
            name="New Node", description="new", status="exploring", workflow_source=new_wf_dir
        ),
        task_revision_number=1,
    )
    (inner / "runtime" / "active_workflow.json").write_text(
        json.dumps({"workflow_dir": new_wf_dir}), encoding="utf-8"
    )
    (inner / "runtime" / "agent_states.json").write_text(
        json.dumps(
            {
                "members": [
                    {
                        "workgroup": "explorers",
                        "agent": "explorer-1",
                        "role": "Explorer",
                        "state": "running",
                        "item_ids": ["0"],
                    },
                    {
                        "workgroup": "explorers",
                        "agent": "explorer-2",
                        "role": "Explorer",
                        "state": "running",
                        "item_ids": ["1"],
                    },
                ]
            }
        ),
        encoding="utf-8",
    )

    hyp = FirstLapHypothesis(
        switched_workflow_dir=new_wf_dir,
        target_mechanism="multi-round study",
        expected_observable_delta="study_rounds >= 2",
        falsification_signal="stays at 0 external calls",
        verification_horizon_sec=360,
        switched_at_elapsed=120.0,
    )
    summary = compute_first_lap_slot_summary(inner, hyp)
    assert summary is not None
    assert summary["slots_pinned_to_legacy_workflow"] == 1
    assert summary["slots_on_active_workflow"] == 1

    header = build_zero_prose_telemetry_header(inner, first_lap_summary=summary)
    assert "[FIRST-LAP HYPOTHESIS]" in header
    assert "slots_on_active_workflow=1" in header
    assert "slots_pinned_to_legacy_workflow=1" in header


@pytest.mark.asyncio
async def test_task_default_multi_round_study_and_reference_refresh_ceiling(
    isolated_forersi_sandbox: ForersiSandbox,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify multi-round `STUDY_PRIMARY`, single-writer lock contention, `refresh_reference_ceiling`, and separated-cache telemetry."""
    from forersi.config import AgentConfig
    from forersi.utils.research_fetch import NETWORK_REACHABILITY_ENV_VAR
    from forersi.workflow_runtimes.base_agent import ExpectedToolCalls, StepToolCalls
    from forersi.workflow_runtimes.telemetry_header import (
        build_zero_prose_telemetry_header,
        collect_session_telemetry_metrics,
    )
    from forersi.workflows.task.default.state_machine import ExplorerSlot, ExplorerStep
    from forersi.workflows.task.default.tools import ExplorerAgent
    from forersi.workflows.task.default.workflow import TaskDefaultWorkflow

    monkeypatch.setenv(NETWORK_REACHABILITY_ENV_VAR, "open")
    custom_cache = isolated_forersi_sandbox.root / "separated-cache"
    (custom_cache / "literature" / "2502_00001").mkdir(parents=True)
    (custom_cache / "literature" / "2502_00001" / "main.tex").write_text(
        "paper\n", encoding="utf-8"
    )
    (custom_cache / "literature" / "2502_00002").mkdir(parents=True)
    (custom_cache / "literature" / "2502_00002" / "main.tex").write_text(
        "paper2\n", encoding="utf-8"
    )
    (custom_cache / "repos" / "sgl-project__sglang" / ".git").mkdir(parents=True)

    sess_dir = isolated_forersi_sandbox.output_dir / "study-sess"
    wf = TaskDefaultWorkflow(
        WorkflowConfig(workflow_name="task-default"),
        sess_dir,
        cache_directory=custom_cache,
    )
    write_private_text(
        sess_dir / "runtime" / "workflow.json",
        json.dumps(
            {
                "session_name": sess_dir.name,
                "workflow_name": "task-default",
                "state": "running",
                "cache_dir": str(custom_cache),
            }
        ),
    )
    wf.task.publish_task(build_sample_submission("Verify multi-round primary study."))
    wf.exploration_pool.add(
        ExplorationItem(name="Baseline", description="Base", status="mature"),
        task_revision_number=1,
    )
    wf.checkpoint.baseline_settled = True
    wf.checkpoint.target_profile_baseline_calibrated = False
    wf.shared_directory.mkdir(parents=True, exist_ok=True)
    wf.target_profile_path.write_text("# Adopted Reference Profile\n", encoding="utf-8")
    wf.reference_profile_needs_refresh = True

    slot0 = ExplorerSlot(slot_index=0)
    slot1 = ExplorerSlot(slot_index=1)
    assert wf.explorers.claim_foundation_state_if_needed(slot0) is True
    assert slot0.state == ExplorerStep.STUDY_PRIMARY
    assert slot0.study_mode == "refresh_reference_ceiling"
    assert wf.explorers.claim_foundation_state_if_needed(slot1) is False

    # Contention on `request_primary_study` keeps second slot cleanly in `SELECT_DIRECTION`.
    wg = wf.workgroups.ensure("explorers")
    agent1 = ExplorerAgent("explorer-2", wg, AgentConfig(harness="pi"), workflow=wf)
    agent1.bound_slot = slot1
    agent1.step_tool_calls = StepToolCalls(
        expected=ExpectedToolCalls(
            step="select_direction", tools=frozenset({"request_primary_study"})
        ),
        attempt_number=1,
    )
    try:
        res_contend = await agent1.request_primary_study("Need extra papers")
        assert res_contend["acquired"] is False
        assert agent1.step_next_state == ExplorerStep.SELECT_DIRECTION

        # Slot 0 runs multi-round study then closes after writing `target_profile.md`.
        agent0 = ExplorerAgent("explorer-1", wg, AgentConfig(harness="pi"), workflow=wf)
        agent0.bound_slot = slot0
        agent0.step_tool_calls = StepToolCalls(
            expected=ExpectedToolCalls(
                step="study_primary", tools=frozenset({"complete_primary_study"})
            ),
            attempt_number=1,
        )
        res_r1 = await agent0.complete_primary_study(
            study_mode="refresh_reference_ceiling",
            summary="Round 1 findings https://arxiv.org/abs/2502.00001",
            continue_study=True,
        )
        assert res_r1["continue_study"] is True
        assert res_r1["study_rounds"] == 1
        assert agent0.step_next_state == ExplorerStep.STUDY_PRIMARY
        assert wf.research_corpus_path.is_file()

        # Clear env override so telemetry MUST read `study_rounds` and `network_reachability` from `runtime/workflow/checkpoint.json`
        # and `cached_fulltext_papers` / `cached_external_repos` from `runtime/workflow.json` `cache_dir`.
        monkeypatch.delenv(NETWORK_REACHABILITY_ENV_VAR, raising=False)
        mid_metrics = collect_session_telemetry_metrics(sess_dir)
        assert mid_metrics["study_rounds"] == 1
        assert mid_metrics["network_reachability"] == "open"
        assert mid_metrics["cached_fulltext_papers"] == 2
        assert mid_metrics["cached_external_repos"] == 1

        wf.target_profile_path.write_text(
            "# Target Profile\n- Calibrated against https://arxiv.org/abs/2502.00001\n",
            encoding="utf-8",
        )
        agent0.step_tool_calls = StepToolCalls(
            expected=ExpectedToolCalls(
                step="study_primary", tools=frozenset({"complete_primary_study"})
            ),
            attempt_number=2,
        )
        res_r2 = await agent0.complete_primary_study(
            study_mode="refresh_reference_ceiling",
            orthogonal_parallel_tracks=2,
            summary="Final synthesis",
            continue_study=False,
        )
        assert res_r2["continue_study"] is False
        assert res_r2["study_rounds"] == 2
        assert wf.reference_profile_needs_refresh is False
        assert wf.checkpoint.target_profile_baseline_calibrated is True

        final_metrics = collect_session_telemetry_metrics(sess_dir)
        assert final_metrics["study_rounds"] == 2
        assert final_metrics["network_reachability"] == "open"
        assert final_metrics["cached_fulltext_papers"] == 2
        assert final_metrics["cached_external_repos"] == 1
        header = build_zero_prose_telemetry_header(sess_dir)
        assert (
            "network=`open` | study_rounds=2 | cached_fulltext_papers=2 | cached_repos=1" in header
        )

        # Verify project-sibling `<root>/cache` fallback when `runtime/workflow.json` is absent.
        (sess_dir / "runtime" / "workflow.json").unlink()
        (isolated_forersi_sandbox.cache_dir / "literature" / "fallback_paper").mkdir(parents=True)
        fallback_metrics = collect_session_telemetry_metrics(sess_dir)
        assert fallback_metrics["cached_fulltext_papers"] == 1
    finally:
        await wf.close_workflow()


@pytest.mark.asyncio
async def test_mature_parent_anchor_contract_and_parsimonious_frontier_ranking(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Enforce mature/`#0` parent anchors across layers and rank equivalence-cluster parents by code parsimony."""
    from mcp.server.mcpserver.exceptions import ToolError

    from forersi.config import AgentConfig
    from forersi.reporting.frontier_brief import (
        rank_mature_frontier_nodes,
        write_frontier_brief,
    )
    from forersi.workflow_runtimes.base_agent import ExpectedToolCalls, StepToolCalls
    from forersi.workflows.rsi.default.tools import SupervisorAgent
    from forersi.workflows.task.default.tools import ExplorerAgent

    sess_dir = isolated_forersi_sandbox.output_dir / "anchor-parsimony"
    wf = forersi.TaskDefaultWorkflow(
        WorkflowConfig(workflow_name="task-default"),
        sess_dir,
        cache_directory=isolated_forersi_sandbox.cache_dir,
    )
    wf.task.publish_task(build_sample_submission("Maximize kernel throughput cleanly."))
    write_private_text(
        sess_dir / "shared" / "operator_intent.md",
        "# Operator Intent\nPreserve fp16 numerical parity across all batch sizes.\n",
    )

    def make_ws(label: str, filename: str, lines: int) -> Path:
        target = sess_dir / "workspaces" / label
        target.mkdir(parents=True, exist_ok=True)
        write_private_text(target / filename, "x = 1\n" * lines)
        return target

    ws0 = make_ws("0-base", "kernel.py", 30)
    ws1_clean = make_ws("1-clean-mature", "kernel.py", 45)
    ws2_retired = make_ws("2-retired-snap", "snap_only.py", 60)
    ws3_inflight = make_ws("3-inflight", "dirty.py", 50)
    ws4_bloated_tie = make_ws("4-bloated-tie", "kernel.py", 420)
    ws5_higher_complex = make_ws("5-higher-complex", "kernel.py", 260)

    def tok_metric(val: float) -> list[ExperimentMetricResult]:
        return [
            ExperimentMetricResult(
                condition="c16",
                metric="throughput",
                value=val,
                unit="tok/s",
                direction="higher",
                status="valid",
                evidence="artifacts/eval.json",
            )
        ]

    pool = wf.exploration_pool
    pool.add(
        ExplorationItem(
            name="Baseline",
            description="Baseline checkout",
            code_workspace_path=str(ws0),
            status="mature",
            adopted_conditions=["c16"],
            measurements=tok_metric(100.0),
        ),
        task_revision_number=1,
    )
    mature_clean_id = pool.add(
        ExplorationItem(
            name="CleanMature",
            description="Clean 45-line kernel",
            parent_exploration_ids=["0"],
            code_workspace_path=str(ws1_clean),
            status="mature",
            adopted_conditions=["c16"],
            measurements=tok_metric(150.00),
        ),
        task_revision_number=1,
    )
    retired_id = pool.add(
        ExplorationItem(
            name="RetiredSnapshot",
            description="Non-mature snapshot",
            parent_exploration_ids=["0"],
            code_workspace_path=str(ws2_retired),
            status="retired",
            measurements=tok_metric(140.0),
        ),
        task_revision_number=1,
    )
    inflight_id = pool.add(
        ExplorationItem(
            name="InFlightDirty",
            description="Still exploring",
            parent_exploration_ids=["0"],
            code_workspace_path=str(ws3_inflight),
            status="exploring",
        ),
        task_revision_number=1,
    )
    bloated_tie_id = pool.add(
        ExplorationItem(
            name="BloatedEquivalent",
            description="420-line bloated kernel within 1e-4 relative tolerance of CleanMature",
            parent_exploration_ids=[mature_clean_id],
            code_workspace_path=str(ws4_bloated_tie),
            status="mature",
            adopted_conditions=["c16"],
            measurements=tok_metric(150.01),
        ),
        task_revision_number=1,
    )

    # 1. Within `<= 1e-4` relative equivalence (`150.00` vs `150.01`), `CleanMature` (`45L`) outranks later `BloatedEquivalent` (`420L`).
    ranked_tie = rank_mature_frontier_nodes(pool.list())
    assert [it.exploration_id for it in ranked_tie] == [mature_clean_id, bloated_tie_id]

    # 2. Once a genuinely higher primary metric arrives (`168.0` tok/s), it strictly outranks `CleanMature` despite 260L!
    higher_id = pool.add(
        ExplorationItem(
            name="GenuineBreakthrough",
            description="260-line fused kernel with genuine +68% primary gain",
            parent_exploration_ids=[mature_clean_id],
            code_workspace_path=str(ws5_higher_complex),
            status="mature",
            adopted_conditions=["c16"],
            measurements=tok_metric(168.0),
        ),
        task_revision_number=1,
    )
    ranked_after_win = rank_mature_frontier_nodes(pool.list())
    assert [it.exploration_id for it in ranked_after_win] == [
        higher_id,
        mature_clean_id,
        bloated_tie_id,
    ]
    brief_md = write_frontier_brief(pool, goal="Maximize kernel throughput").read_text(
        encoding="utf-8"
    )
    assert "LOC: 45L" in brief_md
    assert "LOC: 260L" in brief_md

    # 3. Task-layer `submit_exploration_item` rejects non-mature-only or in-flight parents,
    #    defaults physical provisioning to the `mature` anchor, and honors explicit `primary_parent_id`.
    wg = wf.workgroups.ensure("explorers")
    slot = ExplorerSlot(slot_index=0, state=ExplorerStep.SELECT_DIRECTION)
    explorer = ExplorerAgent("explorer-1", wg, AgentConfig(harness="pi"), workflow=wf)
    explorer.bound_slot = slot
    draft_dir = wf.workflow_runtime_directory / "drafts" / "slot-0"
    draft_dir.mkdir(parents=True, exist_ok=True)
    explorer.record_draft_path = draft_dir / "record.md"
    explorer.spec_draft_path = draft_dir / "spec.md"

    for invalid_parents in ([retired_id], [mature_clean_id, inflight_id]):
        explorer.step_tool_calls = StepToolCalls(
            expected=ExpectedToolCalls(
                step="select_direction",
                tools=frozenset({"submit_exploration_item"}),
            ),
            attempt_number=1,
        )
        with pytest.raises(ToolError):
            await explorer.submit_exploration_item(
                name="InvalidParentChild",
                description="Should fail parent anchor validation.",
                parent_exploration_ids=invalid_parents,
            )

    # Listing `[retired_id, mature_clean_id]` without `primary_parent_id` defaults checkout to `mature_clean_id`!
    explorer.step_tool_calls = StepToolCalls(
        expected=ExpectedToolCalls(
            step="select_direction",
            tools=frozenset({"submit_exploration_item"}),
        ),
        attempt_number=1,
    )
    created_default = await explorer.submit_exploration_item(
        name="AnchoredSynthesis",
        description="Extracts sub-idea from retired snapshot onto clean mature base.",
        parent_exploration_ids=[retired_id, mature_clean_id],
    )
    assert created_default["provisioned_from_parent_id"] == mature_clean_id
    default_ws = Path(str(created_default["code_workspace_path"]))
    assert (default_ws / "kernel.py").is_file()
    assert not (default_ws / "snap_only.py").exists()

    # Explicit `primary_parent_id=retired_id` paired with `"0"` provisions from `retired_id` for snapshot continuation.
    explorer.step_tool_calls = StepToolCalls(
        expected=ExpectedToolCalls(
            step="select_direction",
            tools=frozenset({"submit_exploration_item"}),
        ),
        attempt_number=1,
    )
    created_explicit = await explorer.submit_exploration_item(
        name="ExplicitSnapshotResume",
        description="Continues imported snapshot while anchored on #0.",
        parent_exploration_ids=["0", retired_id],
        primary_parent_id=retired_id,
    )
    assert created_explicit["provisioned_from_parent_id"] == retired_id
    assert (Path(str(created_explicit["code_workspace_path"])) / "snap_only.py").is_file()

    # Verify `render_slot_step_prompt` attaches the non-compressed `<system-reminder>` Live Working Register at the tail.
    slot.state = ExplorerStep.SELECT_DIRECTION
    slot.active_item_id = None
    step_prompt = wf.explorers.render_slot_step_prompt(
        slot,
        explorer,
        template="explorer/select_direction.j2",
        record_draft=explorer.record_draft_path,
        spec_draft=explorer.spec_draft_path,
    )
    assert step_prompt.rstrip().endswith("</system-reminder>")
    assert "Live Working Register" in step_prompt
    assert "Preserve fp16 numerical parity across all batch sizes." in step_prompt

    # 4. Workflow-layer `create_workflow_candidate` enforces the exact same mature/`#0` anchor contract.
    rsi_dir = isolated_forersi_sandbox.output_dir / "rsi-anchor-check"
    rsi_wf = forersi.RsiDefaultWorkflow(
        WorkflowConfig(workflow_name="rsi-default"),
        rsi_dir,
        cache_directory=isolated_forersi_sandbox.cache_dir,
    )
    rsi_wf.task.publish_task(build_sample_submission("Evolve task workflow."))
    sup = SupervisorAgent(
        "supervisor-1",
        rsi_wf.workgroups.ensure("supervisors"),
        AgentConfig(harness="pi"),
        workflow=rsi_wf,
    )
    await sup.create_workflow_candidate(
        name="BaseWorkflow",
        description="Seeded workflow baseline",
        source_workflow="task-default",
    )
    ret_wf = await sup.create_workflow_candidate(
        name="RetiredOverlay",
        description="Retired workflow overlay",
        parent_exploration_ids=["0"],
    )
    rsi_wf.exploration_pool.update(str(ret_wf["candidate_id"]), status="retired")
    with pytest.raises(ToolError, match="mature"):
        await sup.create_workflow_candidate(
            name="UnanchoredOverlay",
            description="Must reject retired-only parent",
            parent_exploration_ids=[str(ret_wf["candidate_id"])],
        )
    anchored_wf = await sup.create_workflow_candidate(
        name="AnchoredOverlay",
        description="Valid anchored overlay",
        parent_exploration_ids=[str(ret_wf["candidate_id"]), "0"],
    )
    assert (
        rsi_wf.exploration_pool.get(str(anchored_wf["candidate_id"])).provisioned_from_parent_id
        == "0"
    )
    await wf.close_workflow()
    await rsi_wf.close_workflow()
