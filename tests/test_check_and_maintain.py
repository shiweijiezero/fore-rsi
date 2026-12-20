# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Contract tests for zero-execution `workflow_check` and declarative `forersi-maintain` slice relay."""

from __future__ import annotations

import subprocess
import sys
import time
from enum import StrEnum
from pathlib import Path

import pytest
from mcp.server.mcpserver.exceptions import ToolError

import forersi
from forersi.config import AgentConfig, WorkflowConfig
from forersi.utils.paths import write_private_text
from forersi.workflow_runtimes.base_agent import ExpectedToolCalls
from forersi.workflow_runtimes.exploration_pool import ExplorationItem
from forersi.workflow_runtimes.loader import discover_builtin_workflows
from forersi.workflow_runtimes.state_graph import StateGraph, StepSpec
from forersi.workflow_runtimes.turn1_briefing import consume_pending_turn1_briefing
from forersi.workflow_runtimes.workflow_check import (
    audit_rendered_prompt_tool_drift,
    verify_all_builtin_workflows,
    verify_state_graph,
    verify_workflow_contracts,
    verify_workflow_templates_ast,
)
from forersi.workflow_runtimes.working_register import (
    append_working_register_reminder,
    read_working_register_text,
    working_register_path,
)
from forersi.workflows.maintain.default.state_machine import (
    MAINTAIN_STATE_GRAPH,
    MaintainStep,
    build_maintain_blind_check_header,
    build_slice_relay_turn1_briefing,
    scan_orphan_new_files,
)
from forersi.workflows.maintain.default.tools import (
    CandidateRouteTradeoff,
    CausalAndAssetAudit,
    MaintainerAgent,
    PlannedMaintenanceSlice,
    ScopeAndDesignPlan,
    SliceExecutionReport,
    create_maintenance_candidate,
    validate_scope_and_design_plan,
    validate_slice_execution,
)
from forersi.workflows.task.default.workflow import TaskDefaultWorkflow

from .conftest import ForersiSandbox
from .test_stores_and_git_lineage import build_sample_submission, init_git_repo

__all__ = [
    "test_all_builtin_workflows_pass_zero_token_contract_check",
    "test_maintain_state_graph_slice_relay_and_orphan_scan",
    "test_workflow_check_non_vacuity_fault_injections",
    "test_working_register_non_compressed_overwrite_and_verify_pulse",
]


def test_all_builtin_workflows_pass_zero_token_contract_check() -> None:
    """Verify every built-in workflow passes Layer-1 WF-net, AST, FastMCP schema, and `M0..M3` checks."""
    bundles = verify_all_builtin_workflows()
    expected_names = set(discover_builtin_workflows())
    assert set(bundles) == expected_names
    for wf_name, bundle in bundles.items():
        assert not bundle.violations, f"{wf_name} violations: {bundle.violations}"
        assert bundle.templates_checked > 0
        assert bundle.mcp_tools_checked > 0
        assert bundle.cross_sections


def test_workflow_check_non_vacuity_fault_injections(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Confirm Layer-1 checks catch phantom tools, bad kwargs, livelock traps, and dead extends blocks."""
    task_bundle = verify_workflow_contracts("task-default")
    experimenter_schemas = task_bundle.mcp_schemas["Experimenter"]
    explorer_schemas = task_bundle.mcp_schemas["Explorer"]

    # 1. Phantom tool call with arguments
    phantom_v, _ = audit_rendered_prompt_tool_drift(
        "mut-phantom",
        "Call `set_experiment_resources(exploration_id='1')`.",
        experimenter_schemas,
        workflow_all_role_schemas=task_bundle.mcp_schemas,
    )
    assert any("set_experiment_resources" in msg for msg in phantom_v)

    # 2. Undeclared kwarg on a real MCP tool
    kwarg_v, _ = audit_rendered_prompt_tool_drift(
        "mut-kwarg",
        "Call `track_experiment(exploration_id='1', ghost_kwarg=42)`.",
        experimenter_schemas,
    )
    assert any("ghost_kwarg" in msg for msg in kwarg_v)

    # 3. Hot state trapped with no path back to cold reset_origins
    class MutStep(StrEnum):
        START = "start"
        TRAP = "trap"

    trapped_graph = StateGraph(
        "mut/trap",
        (
            StepSpec(
                state=MutStep.START,
                purpose="start",
                template="s.j2",
                exit_tools=frozenset({"t1"}),
                allowed_next=frozenset({MutStep.START, MutStep.TRAP}),
            ),
            StepSpec(
                state=MutStep.TRAP,
                purpose="trap",
                template="t.j2",
                exit_tools=frozenset({"t1"}),
                allowed_next=frozenset({MutStep.TRAP}),
            ),
        ),
        reset_origins=frozenset({MutStep.START}),
    )
    trap_findings = verify_state_graph(trapped_graph, {"t1"})
    assert any("Livelock trap" in msg for msg in trap_findings)

    # 4. Dead `{% block %}` override in child workflow extending `task-default`
    mut_prompts = isolated_forersi_sandbox.root / "mut_prompts"
    (mut_prompts / "explorer").mkdir(parents=True)
    write_private_text(
        mut_prompts / "explorer" / "exploration.j2",
        '{% extends "task-default/explorer/exploration.j2" %}\n'
        "{% block typo_nonexistent_hook %}Dead{% endblock %}\n",
    )
    _, _, ast_violations, _ = verify_workflow_templates_ast(
        "mut-child",
        (mut_prompts, *TaskDefaultWorkflow.prompts_dirs),
        {"explorer": explorer_schemas},
    )
    assert any(
        "Dead block override" in msg and "typo_nonexistent_hook" in msg for msg in ast_violations
    )


@pytest.mark.asyncio
async def test_maintain_state_graph_slice_relay_and_orphan_scan(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Verify `MAINTAIN_STATE_GRAPH`, bidirectional plan gating, orphan scan, and same-worktree relay."""
    repo_root = isolated_forersi_sandbox.root / "repo"
    init_git_repo(repo_root)
    write_private_text(repo_root / "core.py", "def run() -> int:\n    return 1\n")

    sess_dir = isolated_forersi_sandbox.output_dir / "maintain-relay"
    wf = forersi.ForersiMaintainWorkflow(
        WorkflowConfig(workflow_name="forersi-maintain"),
        sess_dir,
        cache_directory=isolated_forersi_sandbox.cache_dir,
    )
    wf.task.publish_task(build_sample_submission("Consolidate core runtime cleanly."))
    assert "Watchdog" in wf.companion_role_names

    maintainer_cls = wf.agent_roles["Maintainer"]
    maintainer = maintainer_cls(
        "maintainer-1",
        wf.workgroups.ensure("maintainers"),
        AgentConfig(harness="pi", model="gpt-5.4"),
        workflow=wf,
    )
    assert isinstance(maintainer, MaintainerAgent)

    # 1. Stage-1 requires external refs & >=2 bidirectional route tradeoffs on major_structural evolve.
    bad_plan = ScopeAndDesignPlan(
        mode="evolve",
        scope="major_structural",
        repository_root=str(repo_root),
        inspected_primary_paths=[str(repo_root / "core.py")],
        causal_and_asset_audit=CausalAndAssetAudit(
            blocks_primary_failure_mode=True,
            upstream_dissolution_checked=True,
            maintenance_liability_risk="Low risk; replaces two helpers with one.",
            rationale="Blocks root cause cleanly.",
        ),
        historical_invariants="Preserve return type.",
        symmetric_surfaces=["CLI", "runtime"],
        external_primary_references=[],
        route_tradeoffs=[],
        design_and_routes="Single route only.",
        planned_slices=[
            PlannedMaintenanceSlice(
                slice_id="slice-1",
                target_modules=["core.py"],
                fast_probe_command="uv run --no-sync pytest tests/test_check_and_maintain.py",
                expected_net_direction="neutral_refactor",
            )
        ],
        verification_plan=["uv run --no-sync python scripts/verify_local.py"],
    )
    with pytest.raises(ToolError, match="external_primary_references"):
        validate_scope_and_design_plan(maintainer, bad_plan)

    good_plan = bad_plan.model_copy(
        update={
            "external_primary_references": ["docs/code-style.md"],
            "route_tradeoffs": [
                CandidateRouteTradeoff(
                    route_name="Route A (upstream simplification)",
                    benefits="Removes wrapper layer.",
                    inherent_drawbacks="Touches two callers.",
                    failure_boundary="Missing caller migration.",
                    hedging_design="Sweep callers with rg.",
                ),
                CandidateRouteTradeoff(
                    route_name="Route B (autonomous boundary)",
                    benefits="Minimal diff.",
                    inherent_drawbacks="Keeps wrapper.",
                    failure_boundary="Long-run drift.",
                    hedging_design="Contract test.",
                ),
            ],
            "planned_slices": [
                PlannedMaintenanceSlice(
                    slice_id="slice-1-core",
                    target_modules=["core.py"],
                    fast_probe_command="uv run --no-sync pytest tests/test_check_and_maintain.py -k static",
                    expected_net_direction="neutral_refactor",
                ),
                PlannedMaintenanceSlice(
                    slice_id="slice-2-follow",
                    target_modules=["core.py"],
                    fast_probe_command="uv run --no-sync pytest tests/test_check_and_maintain.py -k relay",
                    expected_net_direction="net_subtraction",
                ),
            ],
        }
    )
    validated_plan = validate_scope_and_design_plan(maintainer, good_plan)
    assert len(validated_plan.planned_slices) == 2

    # 2. Register candidate worktree #1 with an unreferenced new module to verify orphan scan.
    worktree_dir = wf.workspaces_directory / "1-cand"
    init_git_repo(worktree_dir)
    write_private_text(worktree_dir / "src" / "app.py", "from core import run\n")
    write_private_text(worktree_dir / "src" / "core.py", "def run() -> int:\n    return 2\n")
    subprocess.run(["git", "-C", str(worktree_dir), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(worktree_dir), "commit", "-m", "base"], check=True)
    write_private_text(worktree_dir / "src" / "unused_helper.py", "VALUE = 1\n")
    assert scan_orphan_new_files(worktree_dir) == ["src/unused_helper.py"]
    (worktree_dir / "src" / "unused_helper.py").unlink()

    wf.exploration_pool.add(
        ExplorationItem(name="Baseline", description="Base", status="mature"),
        task_revision_number=1,
    )
    cid = wf.exploration_pool.add(
        ExplorationItem(
            name="Candidate",
            description="Slice candidate",
            parent_exploration_ids=["0"],
            code_workspace_path=str(worktree_dir),
            status="exploring",
        ),
        task_revision_number=1,
    )
    maintainer.active_candidate_id = cid
    wf.checkpoint.active_candidate_id = cid

    # 3. Clean-slice checkpoint relay keeps #1 exploring intact and arms a 4-section Turn1Briefing.
    relay_report = SliceExecutionReport(
        action="checkpoint_slice_and_relay",
        candidate_id=cid,
        completed_slice_ids=["slice-1-core"],
        fast_probe_commands_executed=[
            "uv run --no-sync pytest tests/test_check_and_maintain.py -k static"
        ],
        touched_or_reviewed_files=["src/core.py"],
        complete_modules_read=["src/core.py"],
        commands_executed=["uv run --no-sync pytest tests/test_check_and_maintain.py -k static"],
        local_verification_passed=False,
        summary_of_evidence="Completed slice-1-core and passed fast probe.",
    )
    validated_relay = validate_slice_execution(maintainer, relay_report)
    assert validated_relay.action == "checkpoint_slice_and_relay"
    assert wf.checkpoint.completed_slice_ids == ["slice-1-core"]

    # Reject premature ready_to_settle while slice-2-follow remains uncompleted.
    premature_settle = relay_report.model_copy(
        update={
            "action": "ready_to_settle",
            "completed_slice_ids": [],
            "local_verification_passed": True,
        }
    )
    with pytest.raises(ToolError, match="slice-2-follow"):
        validate_slice_execution(maintainer, premature_settle)

    briefing = build_slice_relay_turn1_briefing(
        wf,
        candidate_id=cid,
        worktree_path=worktree_dir,
        summary_of_evidence=validated_relay.summary_of_evidence,
    )
    rotated = await wf.rotate_lead_if_needed(
        maintainer,
        next_reasons=("slice_checkpoint_relay",),
        allow_active_worktree_relay=True,
        force_relay=True,
        relay_reason="clean_slice_relay",
        relay_briefing=briefing,
    )
    assert rotated is True
    assert wf.exploration_pool.get(cid).status == "exploring"
    assert (worktree_dir / "src" / "core.py").read_text(encoding="utf-8") == (
        "def run() -> int:\n    return 2\n"
    )

    maintainer.active_step_name = MaintainStep.IMPLEMENT_SLICE_AND_VERIFY.value
    rendered_handoff = consume_pending_turn1_briefing(maintainer)
    assert rendered_handoff is not None
    assert "slice-1-core" in rendered_handoff
    assert "slice-2-follow" in rendered_handoff

    header = build_maintain_blind_check_header(
        wf,
        change_ledger_headline="Objective change ledger: 1 file (+1/-1)",
        candidate=wf.exploration_pool.get(cid),
        orphan_new_files=[],
    )
    assert "Frozen slices: completed=1/2" in header
    assert MAINTAIN_STATE_GRAPH.get(MaintainStep.BLIND_CHECK).template is None
    assert isinstance(
        MAINTAIN_STATE_GRAPH.get(MaintainStep.IMPLEMENT_SLICE_AND_VERIFY).expected_tool_calls(),
        ExpectedToolCalls,
    )

    # 4. Verify `create_maintenance_candidate` enforces the mature/`#0` parent anchor contract.
    retired_mid = wf.exploration_pool.add(
        ExplorationItem(
            name="RetiredMaintainTry",
            description="Retired worktree",
            parent_exploration_ids=["0"],
            status="retired",
        ),
        task_revision_number=1,
    )
    with pytest.raises(ToolError, match="mature"):
        await create_maintenance_candidate(
            name="AnchorlessChild",
            description="Reject retired-only parent in forersi-maintain.",
            repository_path=str(repo_root),
            parent_exploration_ids=[retired_mid],
            maintainer=maintainer,
        )
    anchored_res = await create_maintenance_candidate(
        name="AnchoredChild",
        description="Branch cleanly from #0 while referencing retired attempt.",
        repository_path=str(repo_root),
        parent_exploration_ids=[retired_mid, "0"],
        maintainer=maintainer,
    )
    assert anchored_res["provisioned_from_parent_id"] == "0"


def test_working_register_non_compressed_overwrite_and_verify_pulse(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Verify in-place non-compressed `working_register.md` updates and `<2s` `verify_local.py --pulse`."""
    repo_root = Path(__file__).resolve().parents[1]
    sess_dir = isolated_forersi_sandbox.output_dir / "register-pulse-sess"
    (sess_dir / "shared").mkdir(parents=True, exist_ok=True)
    detailed_intent = "\n".join(
        f"- Constraint {idx}: preserve exact cross-platform invariant and full mathematical boundary details without telegraphic truncation."
        for idx in range(1, 45)
    )
    write_private_text(
        sess_dir / "shared" / "operator_intent.md",
        f"# Operator Charter\n{detailed_intent}\n",
    )
    write_private_text(
        sess_dir / "shared" / "target_profile.md",
        "# Target Profile\n- Fast probe: `pytest tests/test_check_and_maintain.py -k pulse`\n",
    )

    first_prompt = append_working_register_reminder(
        "Step 1 instructions.",
        sess_dir,
        active_step="implement_slice_and_verify",
        active_member="maintainers/maintainer-1",
        compaction_events=0,
        dynamic_sections=(("Pending Slices", ["- [PENDING] slice-old: legacy draft"]),),
        touched_paths=["src/forersi/workflows/task/default/prompts/explorer/exploration.j2"],
        repository_root=repo_root,
    )
    assert first_prompt.rstrip().endswith("</system-reminder>")
    assert "[SELF-READ REQUIRED BEFORE SETTLING]" in first_prompt
    assert "Constraint 44:" in first_prompt

    # Overwrite in place on next step: stale `slice-old` disappears while all 44 constraints remain intact!
    second_prompt = append_working_register_reminder(
        "Step 2 instructions.",
        sess_dir,
        active_step="settle_turn",
        active_member="maintainers/maintainer-1",
        compaction_events=1,
        compaction_reanchor_due=True,
        dynamic_sections=(
            ("Pending Slices", ["- [DONE] slice-1", "- [PENDING] slice-2: verify pulse"]),
        ),
        repository_root=repo_root,
    )
    disk_register = read_working_register_text(sess_dir)
    assert "slice-old" not in disk_register
    assert "slice-2: verify pulse" in disk_register
    assert "Constraint 44:" in disk_register
    assert len(disk_register.splitlines()) > 45
    assert "compactions=1" in second_prompt

    # Execute `scripts/verify_local.py --pulse` against an isolated git repo in `< 2.0s`.
    pulse_repo = isolated_forersi_sandbox.root / "pulse-repo"
    init_git_repo(pulse_repo)
    write_private_text(pulse_repo / "src" / "pkg.py", "X = 1\n")
    reg_file = working_register_path(sess_dir)
    started = time.perf_counter()
    completed = subprocess.run(
        [
            sys.executable,
            str(repo_root / "scripts" / "verify_local.py"),
            "--root",
            str(pulse_repo),
            "--pulse",
            "--register-file",
            str(reg_file),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    elapsed = time.perf_counter() - started
    assert completed.returncode == 0, completed.stderr
    assert elapsed < 2.0
    assert "ForeRSI Fast Pulse" in completed.stdout
    assert "slice-2: verify pulse" in completed.stdout
    assert "Constraint 44:" in completed.stdout
    assert "Zero-Caller Orphan New Python Files" in completed.stdout
