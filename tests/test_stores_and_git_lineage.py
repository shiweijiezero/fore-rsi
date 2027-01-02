# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""End-to-end closed-loop tests for session stores (`Task`, `ExplorationPool`, `SharedDocs`, `KnowledgeStore`) and Git lineage."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

from forersi.sessions.git_repair import repair_relocated_git_workspaces
from forersi.utils.paths import write_private_text
from forersi.workflow_runtimes.agent_scheduler import AgentAllocation
from forersi.workflow_runtimes.coordinator_agent import default_checker_quota_for_explorers
from forersi.workflow_runtimes.evaluation.report import ExperimentMetricResult, MetricTarget
from forersi.workflow_runtimes.exploration_pool import ExplorationItem, ExplorationPool
from forersi.workflow_runtimes.exploration_pool.git_lineage import (
    materialize_snapshot_ref_readonly,
    resolve_node_snapshot_ref,
    snapshot_portable_git_lineage,
)
from forersi.workflow_runtimes.exploration_pool.task import (
    AgentTeam,
    ExperimentResources,
    Resource,
    Task,
    TaskConstraints,
    TaskSubmission,
)
from forersi.workflow_runtimes.knowledge.shared_docs import SharedDocs
from forersi.workflow_runtimes.workspaces.git_repo import EMPTY_TREE_OID, START_REF, SessionGitStore
from forersi.workflow_runtimes.workspaces.provisioning import (
    compute_workspace_fingerprint,
    provision_workspace_checkout,
)
from forersi.workflow_runtimes.workspaces.reclamation import (
    reclaim_retired_workspaces,
)

from .conftest import ForersiSandbox

__all__ = [
    "build_sample_submission",
    "init_git_repo",
    "test_session_stores_and_git_lineage_lifecycle",
]


def build_sample_submission(goal: str) -> TaskSubmission:
    """Create a minimal valid `TaskSubmission` for store and workflow lifecycle tests."""
    return TaskSubmission(
        goal=goal,
        constraints=TaskConstraints(
            common_constraints={},
            resources=Resource(
                deployment_resources={},
                experiment_resources=ExperimentResources(units={}),
            ),
            stop_conditions=["Confirmed benchmark target."],
            time_budget=7200.0,
            cost_budget=50.0,
        ),
        agent_team=AgentTeam(
            roles={
                "Explorer": [
                    AgentAllocation(harness="pi", model="gpt-5.4", effort="high", quota=1)
                ],
                "ResourceManager": [
                    AgentAllocation(harness="pi", model="gpt-5.4", effort="high", quota=1)
                ],
                "Checker": [
                    AgentAllocation(harness="pi", model="claude-sonnet-4-6", effort="high", quota=1)
                ],
            },
        ),
        environment_variables={},
        task_comments=[],
    )


def init_git_repo(repo_dir: Path) -> None:
    """Initialize a minimal deterministic Git repository with one initial commit."""
    repo_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(repo_dir), "init", "-q"], check=True)
    subprocess.run(
        ["git", "-C", str(repo_dir), "config", "user.email", "test@forersi.dev"], check=True
    )
    subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "ForeRSI Test"], check=True)
    write_private_text(repo_dir / "engine.py", "THROUGHPUT = 100\n")
    subprocess.run(["git", "-C", str(repo_dir), "add", "engine.py"], check=True)
    subprocess.run(["git", "-C", str(repo_dir), "commit", "-q", "-m", "initial"], check=True)


def test_session_stores_and_git_lineage_lifecycle(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Exercise `Task`, `SharedDocs`, `ExplorationPool` SQLite DAG, Git bundle reclamation, and switch rollback."""
    repo_dir = isolated_forersi_sandbox.cache_dir / "repos" / "engine-repo"
    init_git_repo(repo_dir)

    session_dir = isolated_forersi_sandbox.output_dir / "lineage-session"
    task = Task(session_dir)
    rev1 = task.publish_task(build_sample_submission("Optimize kernel throughput."))
    rev2 = task.publish_task(build_sample_submission("Optimize kernel throughput and latency."))
    assert (rev1.revision_number, rev2.revision_number) == (1, 2)
    assert task.current_task is not None and task.current_task.revision_number == 2
    assert (session_dir / "runtime" / "task" / "revision_2.json").is_file()

    docs = SharedDocs(session_dir)
    docs.append_message(
        sender="explorers/explorer-1",
        scope="global",
        audience="global",
        message="Baseline #0 verified.",
    )
    docs.append_message(
        sender="explorers/explorer-1",
        scope="workgroup",
        audience="resource_managers",
        message="Warm server harness ready.",
    )
    docs.append_message(
        sender="watchdogs/watchdog-1",
        scope="member",
        audience="explorers/explorer-2",
        message="Avoid duplicating #1.",
    )
    assert len(docs.list_entries()) == 3
    assert {
        entry.scope
        for entry in docs.list_entries(
            viewer_workgroup="resource_managers",
            viewer_member="resource_managers/resource-manager-1",
        )
    } == {"global", "workgroup"}
    assert {
        entry.scope
        for entry in docs.list_entries(
            viewer_workgroup="explorers",
            viewer_member="explorers/explorer-2",
        )
    } == {"global", "member"}

    pool = ExplorationPool(session_dir)
    ws0 = session_dir / "workspaces" / "0-baseline"
    ws1 = session_dir / "workspaces" / "1-retired-child"
    provision_workspace_checkout(repo_dir, ws0)
    provision_workspace_checkout(ws0, ws1)
    write_private_text(ws1 / "engine.py", "THROUGHPUT = 180\n")
    write_private_text(ws1 / "new_probe.py", "PROBE = True\n")
    fp_before = compute_workspace_fingerprint(ws1)
    assert fp_before is not None and fp_before.startswith("git-tree:")

    id0 = pool.add(
        ExplorationItem(
            name="Baseline",
            description="Unmodified starting baseline",
            code_workspace_path=str(ws0),
            status="mature",
            measurements=[
                ExperimentMetricResult(
                    condition="c16",
                    metric="throughput",
                    value=100.0,
                    unit="tok/s",
                    direction="higher",
                    status="valid",
                    evidence="artifacts/metrics.json",
                )
            ],
        ),
        task_revision_number=2,
    )
    id1 = pool.add(
        ExplorationItem(
            name="RetiredChild",
            description="Retired branch with untracked probe",
            parent_exploration_ids=[id0],
            code_workspace_path=str(ws1),
            status="retired",
        ),
        task_revision_number=2,
    )
    ws_ref = session_dir / "workspaces" / "2-reference-tool"
    provision_workspace_checkout(ws0, ws_ref)
    write_private_text(ws_ref / "fast_verifier.py", "VERIFIER = True\n")
    id_ref = pool.add(
        ExplorationItem(
            name="ReferenceVerifier",
            description="Verified reusable fast verifier preserved as reference node",
            parent_exploration_ids=[id0],
            code_workspace_path=str(ws_ref),
            status="reference",
        ),
        task_revision_number=2,
    )
    id2 = pool.add(
        ExplorationItem(
            name="MatureBranch",
            description="Kernel tiling optimization",
            parent_exploration_ids=[id0],
            status="mature",
            active_work_seconds=120.0,
            target_metrics=[
                MetricTarget(
                    condition="c16",
                    metric="throughput",
                    unit="tok/s",
                    direction="higher",
                    expected_value=125.0,
                )
            ],
        ),
        task_revision_number=2,
    )
    id3 = pool.add(
        ExplorationItem(
            name="Synthesis",
            description="Combine retired probe insight with kernel tiling and reference verifier",
            parent_exploration_ids=[id1, id_ref, id2],
            status="exploring",
            active_work_seconds=120.0,
        ),
        task_revision_number=2,
    )
    assert pool.ancestor_ids(id3) == {id0, id1, id_ref, id2}
    # Legacy settled rows keep their stored `active_work_seconds`, whereas active rows advance with elapsed time.
    assert pool.get(id2).node_duration_seconds(500.0) == 120
    assert pool.get(id3).node_duration_seconds(80.0) == 120
    assert pool.get(id3).node_duration_seconds(500.0) == 500

    assert snapshot_portable_git_lineage(session_dir) is True
    assert (session_dir / "runtime" / "git_lineage" / "lineage.bundle").is_file()

    # In-flight child `id3` (`status="exploring"`) keeps parent checkout `ws1` pinned until settled.
    reclaim_retired_workspaces(pool, session_dir / "workspaces", recent_mature_retention=1)
    assert ws1.is_dir()
    assert ws_ref.is_dir()

    pool.update(id3, status="mature")
    reclaim_retired_workspaces(pool, session_dir / "workspaces", recent_mature_retention=1)
    assert not ws1.exists()
    # Reference node workspace must remain preserved intact across reclamation!
    assert ws_ref.is_dir()
    assert (ws_ref / "fast_verifier.py").read_text(encoding="utf-8") == "VERIFIER = True\n"
    assert resolve_node_snapshot_ref(pool, id_ref) is not None

    snap_ref = resolve_node_snapshot_ref(pool, id1)
    assert snap_ref is not None
    restored = isolated_forersi_sandbox.root / "restored-node-1"
    assert materialize_snapshot_ref_readonly(snap_ref, restored)
    assert (restored / "new_probe.py").read_text(encoding="utf-8") == "PROBE = True\n"
    assert compute_workspace_fingerprint(restored) == fp_before

    # Exercise native SessionGitStore (<session>/runtime/repo.git) end-to-end:
    # empty start ref, initial repo start ref, single & multi-parent clean/conflict merges,
    # isolated BLIND_CHECK review worktree, zero-diff check, relocation repair, and reclamation.
    greenfield_store = SessionGitStore(isolated_forersi_sandbox.output_dir / "greenfield-git")
    greenfield_store.ensure_start_ref(None)
    assert greenfield_store.resolve_tree(START_REF) == EMPTY_TREE_OID

    native_sess = isolated_forersi_sandbox.output_dir / "native-git-session"
    native_store = SessionGitStore(native_sess)
    native_store.ensure_start_ref(repo_dir)
    n_ws0 = native_sess / "workspaces" / "0"
    native_store.checkout_node_worktree(n_ws0, [START_REF])
    assert native_store.is_exact_zero_diff(n_ws0, START_REF) is True
    native_store.commit_node_ref(n_ws0, native_store.node_ref("0"), [START_REF], "node 0")

    n_ws1 = native_sess / "workspaces" / "1"
    native_store.checkout_node_worktree(n_ws1, [native_store.node_ref("0")])
    write_private_text(n_ws1 / "engine.py", "THROUGHPUT = 200\n")
    assert native_store.is_exact_zero_diff(n_ws1, native_store.node_ref("0")) is False
    n1_sha = native_store.commit_node_ref(
        n_ws1, native_store.node_ref("1"), [native_store.node_ref("0")], "node 1"
    )

    n_ws2 = native_sess / "workspaces" / "2"
    native_store.checkout_node_worktree(n_ws2, [native_store.node_ref("0")])
    write_private_text(n_ws2 / "helper.py", "HELPER = 1\n")
    n2_sha = native_store.commit_node_ref(
        n_ws2, native_store.node_ref("2"), [native_store.node_ref("0")], "node 2"
    )

    n_ws4 = native_sess / "workspaces" / "4"
    native_store.checkout_node_worktree(n_ws4, [native_store.node_ref("0")])
    write_private_text(n_ws4 / "extra.py", "EXTRA = 1\n")
    n4_sha = native_store.commit_node_ref(
        n_ws4, native_store.node_ref("4"), [native_store.node_ref("0")], "node 4"
    )

    n_ws3 = native_sess / "workspaces" / "3"
    merged = native_store.checkout_node_worktree(
        n_ws3,
        [native_store.node_ref("1"), native_store.node_ref("2"), native_store.node_ref("4")],
    )
    assert merged.merged_cleanly is True and merged.conflict_files == ()
    assert merged.merged_refs == (native_store.node_ref("2"), native_store.node_ref("4"))
    assert (n_ws3 / "engine.py").read_text(encoding="utf-8") == "THROUGHPUT = 200\n"
    assert (n_ws3 / "helper.py").read_text(encoding="utf-8") == "HELPER = 1\n"
    assert (n_ws3 / "extra.py").read_text(encoding="utf-8") == "EXTRA = 1\n"
    n3_sha = native_store.commit_node_ref(
        n_ws3,
        native_store.node_ref("3"),
        [native_store.node_ref("1"), native_store.node_ref("2"), native_store.node_ref("4")],
        "merge 1+2+4",
    )
    rev_parents = (
        subprocess.run(
            ["git", "-C", str(native_store.repo_dir), "rev-list", "--parents", "-n", "1", n3_sha],
            capture_output=True,
            text=True,
            check=True,
        )
        .stdout.strip()
        .split()
    )
    assert rev_parents == [n3_sha, n1_sha, n2_sha, n4_sha]

    review_dir = native_sess / "subworkflows" / "sidecar-checker" / "workspaces" / "1-verify-node-3"
    native_store.open_isolated_review_worktree(native_store.node_ref("3"), review_dir)
    write_private_text(review_dir / "probe.tmp", "isolated\n")
    assert not (n_ws3 / "probe.tmp").exists()
    native_store.remove_worktree(review_dir)
    assert not review_dir.exists()

    moved_native = isolated_forersi_sandbox.output_dir / "native-git-session-moved"
    shutil.move(str(native_sess), str(moved_native))
    assert (
        repair_relocated_git_workspaces(
            moved_native,
            cache_dir=isolated_forersi_sandbox.cache_dir,
            isolate_external_worktrees=True,
        )
        is True
    )
    assert (moved_native / "workspaces" / "3" / ".git").is_file()
    moved_store = SessionGitStore(moved_native)
    assert moved_store.is_exact_zero_diff(
        moved_native / "workspaces" / "3", moved_store.node_ref("3")
    )

    assert [default_checker_quota_for_explorers(q) for q in (1, 6, 7, 12, 13, 18, 19, 30)] == [
        1,
        1,
        2,
        2,
        3,
        3,
        4,
        4,
    ]
