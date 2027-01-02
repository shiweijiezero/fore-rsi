# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""End-to-end contract checks for `forersi check` static verification and read-only walkthrough."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path

import pytest

from forersi.utils.paths import write_private_text
from forersi.workflow_runtimes.exploration_pool import ExplorationItem, ExplorationPool
from forersi.workflow_runtimes.loader import discover_builtin_workflows
from forersi.workflow_runtimes.workflow_check import (
    build_source_walkthrough_prompt,
    check_workflow_hygiene,
    verify_all_builtin_workflows,
    verify_workflow_contracts,
)

from .conftest import ForersiSandbox, write_cli_launcher

__all__ = [
    "test_all_builtin_workflows_and_broken_overlay_static_contract_check",
    "test_workflow_check_cli_readonly_source_walkthrough",
]


def snapshot_tree_stats(root: Path) -> dict[str, tuple[int, int]]:
    """Capture `(size, mtime_ns)` across every file under `root` for zero-mutation assertions."""
    if not root.exists():
        return {}
    return {
        path.relative_to(root).as_posix(): (path.stat().st_size, path.stat().st_mtime_ns)
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def stage_zero_api_check_clis(bin_dir: Path, invocations_log: Path) -> dict[str, str]:
    """Create local zero-API `agy` and `pi` CLI executables verifying read-only `forersi check`."""
    bin_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    agy_script = bin_dir / "agy_check_driver.py"
    write_private_text(
        agy_script,
        "import json, pathlib, sys\n"
        "from forersi.utils.paths import write_private_text\n"
        "args = sys.argv[1:]\n"
        "if args == ['login', '--status']:\n"
        "    print('Signed in')\n"
        "    raise SystemExit(0)\n"
        "if args == ['models']:\n"
        "    print('gemini-4-carbon\\tGemini 4 Carbon')\n"
        "    raise SystemExit(0)\n"
        "prompt = next((a.split('=', 1)[1] for a in args if a.startswith('--print=')), '')\n"
        "if not prompt and '--input-format' in args:\n"
        "    raw_line = sys.stdin.read().strip()\n"
        "    frame = json.loads(raw_line)\n"
        "    assert frame.get('event') == 'user', f'unexpected input frame: {frame}'\n"
        "    prompt = frame['message']['content']\n"
        "assert '--sandbox' in args, f'missing --sandbox in {args}'\n"
        "add_dirs = [pathlib.Path(args[i + 1]) for i, a in enumerate(args[:-1]) if a == '--add-dir']\n"
        "assert any((d / 'workflow.py').is_file() for d in add_dirs), f'missing real workflow dir in {add_dirs}'\n"
        "assert any((d / 'operator_intent.md').is_file() for d in add_dirs), f'missing real --reference dir in {add_dirs}'\n"
        "assert 'workflows/task/default/workflow.py' in prompt.replace('\\\\', '/'), 'missing real workflow.py path in prompt'\n"
        "assert 'readonly_mount' not in prompt and 'cross_sections' not in prompt\n"
        f"log_p = pathlib.Path({json.dumps(str(invocations_log))})\n"
        "records = json.loads(log_p.read_text(encoding='utf-8')) if log_p.is_file() else []\n"
        "records.append('agy')\n"
        "write_private_text(log_p, json.dumps(records))\n"
        "verdict_json = json.dumps({'pillars': [\n"
        "    {'number': 1, 'label': 'Goal & Deliverable Integrity', 'status': 'READY', 'summary': 'Verified real workflow.py:1.'},\n"
        "    {'number': 2, 'label': 'Concurrency, State Machine & Rollback Safety', 'status': 'READY', 'summary': 'Verified real explorer_driver.py:1.'},\n"
        "    {'number': 3, 'label': 'Prompt, Tool Contract & Principle Alignment', 'status': 'READY', 'summary': 'Verified real .j2 prompts.'},\n"
        "]})\n"
        "result_obj = {\n"
        "    'model': 'gemini-4-carbon',\n"
        "    'status': 'SUCCESS',\n"
        "    'response': (\n"
        "        '## Findings\\n- Checked Pillar 2: BLOCKED criteria does not apply because lock releases cleanly.\\n'\n"
        "        '- Verified clean read-only source walkthrough.\\n\\n'\n"
        "        f'```json\\n{verdict_json}\\n```\\n'\n"
        "    ),\n"
        "    'usage': {\n"
        "        'input_tokens': 50000,\n"
        "        'cache_read_tokens': 10000,\n"
        "        'cache_write_tokens': 0,\n"
        "        'output_tokens': 2000,\n"
        "    },\n"
        "}\n"
        "if '--output-format' in args and 'stream-json' in args:\n"
        "    print(json.dumps({'event': 'init', 'init': {'model': 'gemini-4-carbon'}}))\n"
        "    print(json.dumps({'event': 'result', 'result': result_obj}))\n"
        "else:\n"
        "    print(json.dumps(result_obj))\n",
    )
    write_cli_launcher(bin_dir / "agy", agy_script)

    pi_script = bin_dir / "pi_check_driver.py"
    write_private_text(
        pi_script,
        "import json, pathlib, sys\n"
        "from forersi.utils.paths import write_private_text\n"
        "args = sys.argv[1:]\n"
        "if '--list-models' in args:\n"
        "    print('openai/gpt-5.4')\n"
        "    raise SystemExit(0)\n"
        "if args[:2] == ['auth', 'check']:\n"
        "    print(json.dumps({'status': 'ready'}))\n"
        "    raise SystemExit(0)\n"
        "assert '--tools' in args and 'read,grep,find,ls' in args, f'expected read-only tools in {args}'\n"
        "pi_prompt = sys.stdin.read()\n"
        "assert 'workflows/task/default/workflow.py' in pi_prompt.replace('\\\\', '/'), 'missing real workflow.py path on stdin'\n"
        "assert 'readonly_mount' not in pi_prompt and 'cross_sections' not in pi_prompt\n"
        "cwd = pathlib.Path.cwd()\n"
        "assert not list(cwd.iterdir()), f'expected empty isolated cwd, got {list(cwd.iterdir())}'\n"
        f"log_p = pathlib.Path({json.dumps(str(invocations_log))})\n"
        "records = json.loads(log_p.read_text(encoding='utf-8')) if log_p.is_file() else []\n"
        "records.append('pi')\n"
        "write_private_text(log_p, json.dumps(records))\n"
        "verdict_mode = 'RISK' if len(records) >= 3 else 'BLOCKED'\n"
        "verdict_json = json.dumps({'pillars': [\n"
        "    {'number': 1, 'label': 'Goal & Deliverable Integrity', 'status': 'READY', 'summary': 'Verified real workflow.py:1.'},\n"
        "    {'number': 2, 'label': 'Concurrency, State Machine & Rollback Safety', 'status': verdict_mode, 'summary': 'Pacing finding in explorer_driver.py:1.'},\n"
        "    {'number': 3, 'label': 'Prompt, Tool Contract & Principle Alignment', 'status': 'READY', 'summary': 'Prompt contract verified in state_machine.py:1.'},\n"
        "]})\n"
        "print(json.dumps({\n"
        "    'type': 'message',\n"
        "    'message': {\n"
        "        'role': 'assistant',\n"
        "        'provider': 'openai',\n"
        "        'model': 'gpt-5.4',\n"
        "        'content': (\n"
        "            '## Actionable Fixes\\n- Default pi walkthrough verified (`explorer_driver.py:1`).\\n\\n'\n"
        "            f'```json\\n{verdict_json}\\n```\\n'\n"
        "        ),\n"
        "        'usage': {'input': 40000, 'cacheRead': 0, 'cacheWrite': 0, 'output': 1000},\n"
        "    },\n"
        "}))\n",
    )
    write_cli_launcher(bin_dir / "pi", pi_script)
    return {
        "PATH": f"{bin_dir}{os.pathsep}{Path(sys.executable).parent}",
        "GEMINI_API_KEY": "",
        "AGY_ADC_AUTH": "",
    }


def test_all_builtin_workflows_and_broken_overlay_static_contract_check(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Verify all 8 built-in workflows pass Layer-1 checks and broken custom packages fail."""
    unrelated_cwd = isolated_forersi_sandbox.root / "unrelated_cwd"
    unrelated_cwd.mkdir(parents=True, exist_ok=True)
    write_private_text(unrelated_cwd / "AGENTS.md", "# Unrelated directory\n")

    cli_ok = isolated_forersi_sandbox.run_cli(
        ["check", "--workflow", "task-default", "--static-only"],
        cwd=unrelated_cwd,
    )
    assert cli_ok.returncode == 0, cli_ok.stderr
    assert "PASSED: task-default" in cli_ok.stdout

    bundles = verify_all_builtin_workflows()
    expected_names = set(discover_builtin_workflows())
    assert set(bundles) == expected_names
    assert "forersi-maintain" not in bundles
    assert len(bundles) == 8
    for wf_name, bundle in bundles.items():
        assert not bundle.violations, f"{wf_name} violations: {bundle.violations}"
        assert bundle.templates_checked > 0
        assert bundle.mcp_tools_checked > 0
        assert bundle.package_dir is not None and bundle.package_dir.is_dir()
        assert bundle.package_dir != unrelated_cwd.resolve()
        assert bundle.source_dirs
        prompt = build_source_walkthrough_prompt(bundle)
        assert str(bundle.package_dir) in prompt
        assert "readonly_mount" not in prompt and "cross_sections" not in prompt

    # `rsi-default` exposes its coupled inner Task-layer workflow directory directly in `source_dirs`.
    rsi_bundle = bundles["rsi-default"]
    assert any(
        path.as_posix().endswith("/workflows/task/default") for path in rsi_bundle.source_dirs
    )

    # `task-inference` prompt includes all discovered `.j2` templates without silent truncation.
    ti_bundle = bundles["task-inference"]
    ti_prompt = build_source_walkthrough_prompt(ti_bundle)
    assert "more `.j2` templates" not in ti_prompt

    # Build a real broken custom workflow directory on disk and run `forersi check --static-only`:
    # verifies livelock traps, zero-in-degree unreachable states, dead block overrides,
    # Jinja2 syntax errors, and missing `index.md` inside a sibling `knowledge/` directory.
    broken_dir = isolated_forersi_sandbox.root / "broken-custom-wf"
    (broken_dir / "prompts" / "explorer").mkdir(parents=True, exist_ok=True)
    (broken_dir / "prompts" / "resource_manager").mkdir(parents=True, exist_ok=True)
    (broken_dir / "knowledge").mkdir(parents=True, exist_ok=True)
    write_private_text(broken_dir / "README.md", "# Broken Custom Workflow\n")
    write_private_text(
        broken_dir / "workflow.py",
        "from enum import StrEnum\n"
        "from pathlib import Path\n"
        "from typing import ClassVar\n"
        "from forersi.workflow_runtimes.state_graph import StateGraph, StepSpec\n"
        "from forersi.workflows.task.default.workflow import TaskDefaultWorkflow\n\n"
        "__all__ = ['BROKEN_GRAPH', 'BrokenCustomWorkflow']\n\n"
        "class BrokenStep(StrEnum):\n"
        "    START = 'start'\n"
        "    TRAP = 'trap'\n"
        "    DEAD = 'dead'\n\n"
        "BROKEN_GRAPH = StateGraph(\n"
        "    'explorer/broken_trap',\n"
        "    (\n"
        "        StepSpec(\n"
        "            state=BrokenStep.START,\n"
        "            purpose='start',\n"
        "            template='explorer/explore.j2',\n"
        "            exit_tools=frozenset({'submit_for_check'}),\n"
        "            allowed_next=frozenset({BrokenStep.START, BrokenStep.TRAP}),\n"
        "        ),\n"
        "        StepSpec(\n"
        "            state=BrokenStep.TRAP,\n"
        "            purpose='trapped state',\n"
        "            template='explorer/explore.j2',\n"
        "            exit_tools=frozenset({'submit_for_check'}),\n"
        "            allowed_next=frozenset({BrokenStep.TRAP}),\n"
        "        ),\n"
        "        StepSpec(\n"
        "            state=BrokenStep.DEAD,\n"
        "            purpose='unreachable zero-in-degree state',\n"
        "            template='explorer/explore.j2',\n"
        "            exit_tools=frozenset({'submit_for_check'}),\n"
        "            allowed_next=frozenset({BrokenStep.START}),\n"
        "        ),\n"
        "    ),\n"
        "    reset_origins=frozenset({BrokenStep.START}),\n"
        ")\n\n"
        "class BrokenCustomWorkflow(TaskDefaultWorkflow):\n"
        "    workflow_name = 'broken-custom'\n"
        "    prompts_dirs: ClassVar[tuple[Path, ...]] = (\n"
        "        Path(__file__).resolve().parent / 'prompts',\n"
        "        *TaskDefaultWorkflow.prompts_dirs,\n"
        "    )\n",
    )
    write_private_text(
        broken_dir / "prompts" / "explorer" / "explore.j2",
        '{% extends "task-default/explorer/explore.j2" %}\n'
        "{% block typo_nonexistent_hook %}Dead override{% endblock %}\n",
    )
    write_private_text(
        broken_dir / "prompts" / "resource_manager" / "manage_resources.j2",
        "{% if missing_endif %}Broken template syntax\n",
    )

    hygiene_report = check_workflow_hygiene(broken_dir)
    assert any("Invalid knowledge tree" in item for item in hygiene_report.violations)

    cli_broken = isolated_forersi_sandbox.run_cli(
        ["check", "--workflow", str(broken_dir), "--static-only"],
        cwd=unrelated_cwd,
    )
    assert cli_broken.returncode == 1
    combined = f"{cli_broken.stdout}\n{cli_broken.stderr}"
    assert "Livelock trap" in combined
    assert "Unreachable state(s)" in combined and "dead" in combined
    assert "Dead block override" in combined and "typo_nonexistent_hook" in combined
    assert "Jinja2 AST syntax error" in combined
    assert "Invalid knowledge tree" in combined


@pytest.mark.asyncio
async def test_workflow_check_cli_readonly_source_walkthrough(
    isolated_forersi_sandbox: ForersiSandbox,
) -> None:
    """Verify `forersi check` harness routing, real-source read-only walkthrough, pricing, and exit codes."""
    async with asyncio.timeout(90.0):
        ref_dir = isolated_forersi_sandbox.output_dir / "ref-quantum"
        (ref_dir / "runtime").mkdir(parents=True, exist_ok=True)
        write_private_text(
            ref_dir / "runtime" / "workflow.json",
            json.dumps(
                {"session_name": "ref-quantum", "workflow_name": "task-default", "state": "stopped"}
            ),
        )
        write_private_text(
            ref_dir / "operator_intent.md", "# Operator Intent\n- Reference eval anchor.\n"
        )
        seed_pool = ExplorationPool(ref_dir)
        seed_pool.add(
            ExplorationItem(
                exploration_id="0",
                name="RefBaseline",
                description="Reference baseline node",
                status="mature",
            ),
            task_revision_number=1,
        )
        del seed_pool

        task_file = isolated_forersi_sandbox.root / "quantum_task.md"
        write_private_text(
            task_file,
            "# Quantum Task\nOptimize circuit synthesis.\n",
        )

        invocations_log = isolated_forersi_sandbox.root / "check_cli_invocations.json"
        check_env = stage_zero_api_check_clis(
            isolated_forersi_sandbox.root / "check_bin",
            invocations_log,
        )

        before_ref = snapshot_tree_stats(ref_dir)
        before_ref_exp_mtime = (ref_dir / "explorations").stat().st_mtime_ns
        before_out = snapshot_tree_stats(isolated_forersi_sandbox.output_dir)

        # 1. Explicit `--harness agy` exposes real workflow & `--reference` directories read-only
        #    with zero copying, parses trailing JSON verdict, reports USD cost, and mutates 0 bytes.
        agy_res = isolated_forersi_sandbox.run_cli(
            [
                "check",
                "--detach",
                "--harness",
                "agy",
                "--workflow",
                "task-default",
                "--task",
                str(task_file),
                "--reference",
                str(ref_dir),
                "--output-dir",
                str(isolated_forersi_sandbox.output_dir),
            ],
            extra_env=check_env,
        )
        assert agy_res.returncode == 0, agy_res.stderr
        assert json.loads(invocations_log.read_text(encoding="utf-8")) == ["agy"]
        assert "Workflow check READY" in agy_res.stdout
        assert "Full report:" in agy_res.stdout
        assert "Verified clean read-only source walkthrough." in agy_res.stdout
        assert "$0.242" in agy_res.stdout
        assert snapshot_tree_stats(ref_dir) == before_ref
        assert (ref_dir / "explorations").stat().st_mtime_ns == before_ref_exp_mtime
        assert snapshot_tree_stats(isolated_forersi_sandbox.output_dir) == before_out

        # 2. Explicit `--harness pi` runs in an empty isolated cwd with `--tools read,grep,find,ls`,
        #    and `BLOCKED` exits with code 1.
        pi_res = isolated_forersi_sandbox.run_cli(
            [
                "check",
                "--detach",
                "--harness",
                "pi",
                "--workflow",
                "task-default",
                "--output-dir",
                str(isolated_forersi_sandbox.output_dir),
            ],
            extra_env=check_env,
        )
        assert pi_res.returncode == 1, pi_res.stderr
        assert json.loads(invocations_log.read_text(encoding="utf-8")) == ["agy", "pi"]
        assert pi_res.stdout.count("Workflow check BLOCKED") == 2
        assert "Full report:" in pi_res.stdout
        assert "Default pi walkthrough verified" in pi_res.stdout
        assert snapshot_tree_stats(isolated_forersi_sandbox.output_dir) == before_out

        # 3. `RISK` exits with code 3 by default and code 0 when `--allow-risk` is passed.
        risk_res = isolated_forersi_sandbox.run_cli(
            [
                "check",
                "--detach",
                "--harness",
                "pi",
                "--workflow",
                "task-default",
                "--output-dir",
                str(isolated_forersi_sandbox.output_dir),
            ],
            extra_env=check_env,
        )
        assert risk_res.returncode == 3, risk_res.stderr
        assert "Workflow check RISK" in risk_res.stdout

        allow_risk_res = isolated_forersi_sandbox.run_cli(
            [
                "check",
                "--detach",
                "--allow-risk",
                "--harness",
                "pi",
                "--workflow",
                "task-default",
                "--output-dir",
                str(isolated_forersi_sandbox.output_dir),
            ],
            extra_env=check_env,
        )
        assert allow_risk_res.returncode == 0, allow_risk_res.stderr
        assert snapshot_tree_stats(isolated_forersi_sandbox.output_dir) == before_out

        # 4. Direct Python API `verify_workflow_contracts` stays deterministic across calls.
        bundle_a = verify_workflow_contracts("task-default")
        bundle_b = verify_workflow_contracts("task-default")
        assert bundle_a.source_dirs == bundle_b.source_dirs
