<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Custom Workflows

English | [简体中文](workflows_zh.md)

ForeRSI workflows are written in plain Python. You can run a built-in workflow directly from the CLI, or write a custom `BaseWorkflow` subclass to define your own roles and handoff loop.

For everyday session commands, see the [User Guide](guide.md) and [CLI Reference](cli.md).

## Built-in workflows

Omitting `--workflow` starts `rsi-default`, which launches a managed inner task session (or adopts an existing mid-run Layer-1 session via `--attach-inner <session>`). Its outer supervisor evolves workflow code and prompts when recurring process bottlenecks appear. Pass `--workflow task-default` or `--workflow task-inference` for a direct single-layer run.

Each built-in workflow documents its roles, directory conventions, and extension points in a `README.md` next to its `workflow.py` source:

| Layer | `--workflow` value | What it does | Guide |
| --- | --- | --- | --- |
| Workflow | `rsi-default` | Default entry workflow that supervises inner task runs and evolves a workflow directory live | [rsi/default/README.md](../src/forersi/workflows/rsi/default/README.md) |
| Task | `task-default` | Direct single-layer workflow for parallel exploration, benchmark runs, and blind verification | [task/default/README.md](../src/forersi/workflows/task/default/README.md) |
| Task | `task-inference` | Direct single-layer workflow that profiles GPU limits and optimizes LLM serving engines | [task/inference/README.md](../src/forersi/workflows/task/inference/README.md) |
| Sidecar | `sidecar-checker` | Reviews baselines, imports, and candidate promotions in a fresh session | [sidecar/checker/README.md](../src/forersi/workflows/sidecar/checker/README.md) |
| Sidecar | `sidecar-watchdog` | Runs self-scheduled circuit-breaker patrols and periodic strategic reviews to steer drifted seats, repair invalid pool records, and adjust quotas | [sidecar/watchdog/README.md](../src/forersi/workflows/sidecar/watchdog/README.md) |
| Sidecar | `sidecar-knowledge-live` | Curates settled empirical trajectories and scouts uncovered primary blind spots into `<session>/knowledge/` | [sidecar/knowledge/live/README.md](../src/forersi/workflows/sidecar/knowledge/live/README.md) |
| Sidecar | `sidecar-knowledge-distill` | Distills transferable mechanisms and boundaries from `--reference` sessions into a knowledge package | [sidecar/knowledge/distill/README.md](../src/forersi/workflows/sidecar/knowledge/distill/README.md) |
| Sidecar | `sidecar-knowledge-survey` | Cross-verifies upstream repositories, full papers, and issues into a domain knowledge package | [sidecar/knowledge/survey/README.md](../src/forersi/workflows/sidecar/knowledge/survey/README.md) |

Infrastructure-layer repository maintenance runs through the `.agents/skills/forersi-maintain/SKILL.md` skill rather than a built-in Python workflow.

## How a workflow runs

Every workflow coordinates native CLI agents through three building blocks:

```text
BaseWorkflow (async Python loop)
  |-- agent.ask(prompt, DraftSubmission) --> BaseAgent in a Workgroup (shell & files)
  |<-- validated Pydantic object ----------- calls submit_draft MCP tool to end turn
```

- `BaseWorkflow`: Controls the loop in async Python, deciding when to start roles, what prompt to send next, and when the run finishes.
- `Workgroup`: Groups collaborating agent instances with terminal panes, `runtime/mailbox.sqlite3` team mailbox, point-to-point `scope="member"` inbox delivery, saved identities, and shared teardown. Isolate code branches on disk with separate directories or `ExplorationPool` checkouts as needed.
- `step_models`: Pydantic schemas attached to a `BaseAgent`. ForeRSI exposes the active schema as a loopback MCP tool for that turn, validates the submission, and returns the typed object to `await agent.ask(...)`.

## Write and run a workflow

Save the file below as `review_workflow.py`. It pairs an `Author` agent that edits code with a `Reviewer` agent that checks the workspace diff until the change is approved:

```python
from typing import ClassVar, Literal
from pydantic import BaseModel
from forersi import AgentConfig, BaseAgent, BaseWorkflow, Workgroup, WorkflowState


class DraftSubmission(BaseModel):
    tool_name: ClassVar[str] = "submit_draft"
    summary: str


class VerdictDecision(BaseModel):
    tool_name: ClassVar[str] = "submit_verdict"
    approved: bool
    summary: str


class AuthorAgent(BaseAgent):
    role_name = "Author"
    step_models = (DraftSubmission,)

    def __init__(
        self,
        name: str,
        workgroup: Workgroup,
        config: AgentConfig,
        *,
        workflow: "ReviewWorkflow",
    ) -> None:
        super().__init__(name, workgroup, config, workflow=workflow)
        self.system_prompt = (
            "Implement the request or review feedback, then call submit_draft."
        )


class ReviewerAgent(BaseAgent):
    role_name = "Reviewer"
    activity_kind = "reviewing"
    step_models = (VerdictDecision,)

    def __init__(
        self,
        name: str,
        workgroup: Workgroup,
        config: AgentConfig,
        *,
        workflow: "ReviewWorkflow",
    ) -> None:
        super().__init__(name, workgroup, config, workflow=workflow)
        self.system_prompt = (
            "Inspect the workspace diff and tests, then call submit_verdict."
        )


class ReviewWorkflow(BaseWorkflow):
    workflow_name = "code-review"
    agent_roles = {
        AuthorAgent.role_name: AuthorAgent,
        ReviewerAgent.role_name: ReviewerAgent,
    }

    async def run_workflow(
        self, workspace_id: str
    ) -> Literal[WorkflowState.STOPPED] | None:
        author = await self.start_entry_agent(AuthorAgent, workspace_id)
        review_group = self.workgroups.ensure("reviewers")
        reviewer = await self.agent_scheduler.create_agent(
            agent_class=ReviewerAgent,
            workgroup=review_group,
            workflow=self,
            workspace_id=workspace_id,
            is_entry_agent=False,
        )
        task_target = self.config.task or "the user request"
        prompt = f"Implement {task_target} and call submit_draft."
        review_log = self.session_directory / "latest_review.md"

        for _ in range(self.config.max_attempts):
            draft = await author.ask(prompt, DraftSubmission, allow_incomplete=True)
            if draft is None:
                return WorkflowState.STOPPED
            verdict = await reviewer.ask(
                f"Review the workspace changes.\n\nAuthor summary:\n{draft.summary}",
                VerdictDecision,
                allow_incomplete=True,
            )
            if verdict is None:
                return WorkflowState.STOPPED
            review_log.write_text(verdict.summary + "\n", encoding="utf-8")
            if verdict.approved:
                return None
            prompt = (
                "Address this review feedback and call submit_draft:\n\n"
                f"{verdict.summary}"
            )
        return WorkflowState.STOPPED
```

Launch it from the same directory by passing `module:ClassName` (or a file path) to `--workflow`:

```bash
forersi --session review-1 --workflow review_workflow:ReviewWorkflow --task task.md
```

ForeRSI opens the terminal workspace focused on Author, runs the implementation turn, and wakes Reviewer in the background with the draft summary. Once Reviewer approves, `run_workflow` returns `None` and the session completes. Returning `WorkflowState.STOPPED` saves the checkpoint so you can continue later with `forersi resume`.

Each `BaseAgent` subclass can set `activity_kind` (default `"working"`) so active-runtime progress charts order and color member lanes without hardcoding role names:

| `activity_kind` | Typical role responsibility |
| --- | --- |
| `coordinating` | Task intake, team setup, and final wrap-up |
| `supervising` | Outer workflow diagnosis and live overlay evolution |
| `working` | Implementation, exploration, and drafting (default) |
| `measuring` | Benchmark execution and evaluation windows |
| `reviewing` | Blind verification and promotion checks |
| `oversight` | Anomaly-triggered health checks and circuit-breaker interventions |

## Add custom MCP tools

Agents already have native shell and file tools for editing code and running tests. Add MCP tools only when an agent needs to submit structured decisions or update shared workflow state during a turn.

While `step_models` handle single turn-ending submissions, `register_agent_tool` binds an async Python handler that an agent can call one or more times within a turn:

```python
from forersi import register_agent_tool
from mcp.server.mcpserver.exceptions import ToolError


async def record_note(note: str, *, author: AuthorAgent) -> dict[str, object]:
    if not note.strip():
        raise ToolError("Provide a non-empty note.")
    author.notes.append(note.strip())
    return {"recorded": True, "count": len(author.notes)}


# Inside AuthorAgent.__init__:
self.notes: list[str] = []
super().__init__(
    name,
    workgroup,
    config,
    workflow=workflow,
    tools=[register_agent_tool(record_note, author=self)],
)
```

Keyword-only parameters bound in `register_agent_tool` (`author=self`) stay in Python, so the model sees only `note: str` in the MCP tool schema. Raising `ToolError` asks the agent to fix its arguments and retry in the same turn. Standard validation, lookup, or OS errors raised inside the handler convert automatically with their exception class and message intact.

## Where to write files

`BaseWorkflow` exposes three directories with distinct cleanup lifetimes:

- `self.session_directory`: User-facing deliverables and reports under `<output-dir>/<session>/`.
- `self.workflow_runtime_directory`: Internal workflow checkpoints under `<session>/runtime/workflow/` (paired with session-scoped `self.research_directory` under `<session>/runtime/research/{literature,repos}` for ephemeral downloaded papers and cloned reference repos, cleaned up automatically with the session).
- `self.shared_cache`: Heavy cross-session host infrastructure (`SharedCache.envs_dir`, model weights, datasets, and `SharedCache.workflow_dir(name)` compiler/JIT caches, plus optional offline pre-staged `repos/` or `literature/`). Running `forersi delete` removes the session and isolated working directories while keeping `self.shared_cache`.

Agent panes start in an isolated `self.agent_working_directory` inside the ForeRSI state directory so parent repositories' `AGENTS.md` or `CLAUDE.md` rules do not leak into task runs, while `self.working_directory` stays at the host launch directory.

Set `binds_launch_repository_cwd = True` on a subclass only when agents work directly inside the launch repo and inherit its instructions, such as custom repository-maintenance workflows.

Write large artifacts or evaluation logs to disk and pass their path between workgroups instead of pasting transcripts into chat. Loopback MCP tools, `delegate_subagent`, and Pi's native hook fold outputs over 16 KB inline and save full logs under `<session>/runtime/tool_outputs/` (retaining up to 128 files or 64 MB). Codex, Claude Code, and Antigravity pair loopback MCP folding with their native CLI shell caps.

### Context compaction and seat rotation

At clean step boundaries, check `check_boundary_rotation_due(agent)` and retire onto a successor seat with `await retire_agent_onto_successor_seat(agent, reason=reason)` (imported from `forersi.workflow_runtimes.handoffs.briefing`). ForeRSI auto-compacts at 512,000 tokens and keeps conversations warm across initial compactions, never cutting mid-window on TTL expiry.

`Explorer` rotates cleanly onto a `-2` or `-3` successor seat when entering `REFLECT` after 3 compactions. Other stateful roles (`Coordinator`, `ResourceManager`, `Supervisor`, `Watchdog`, `Knowledge`) rotate at a clean boundary once 4 auto-compactions rebound to 55% context usage (forced at 5 compactions). Rotation is decoupled from candidate non-adoption, keeping active nodes, worktrees, and resource infrastructure bound to the logical seat.

Anchor turns (Turn 1, boundary rotation, model-quota failover, and task updates) deliver a single deduplicated handoff block under 12 KB with stable prefix bytes. In-place credential switches and `preempt_steer` preserve the live session without re-injecting a Turn-1 handoff, and `Checker` reviews stay zero-context:

| Lifecycle transition | Persisted files under `<session>/runtime/` | What carries forward |
| --- | --- | --- |
| Same-window auto-compaction (below rotation threshold) | Active raw transcript under `harnesses/` + `workflow/heritage/<workgroup>--<seat_base>_index.md` | System KV prefix stays untouched; a single plain-language tail note points to the filtered text transcript, full raw transcript, active `operator_intent.md`, and live workspace anchors so the agent re-reads firsthand context |
| Boundary rotation (3-compaction `REFLECT` for `Explorer`, 4-compaction 55% / force-5 for other stateful roles) or model-quota failover | Latest 3 shifts' raw transcripts under `harnesses/` + `workflow/heritage/<workgroup>--<seat_base>_index.md` | Direct full-read paths to the latest 3 shifts' filtered and lossless raw transcripts, a chronological index for earlier shifts on demand, and one deduplicated `< 12 KB` handoff block of live disk anchors |

## Extend `TaskDefaultWorkflow`

If your domain fits parallel exploration, benchmark evaluation, and blind promotion, subclass `TaskDefaultWorkflow` instead of building worker pools from scratch. Subclasses inherit the full exploration and evaluation runtime while letting you layer domain prompts, knowledge packages, and validation hooks:

- 3-step `Explorer` StateGraph: Connects `EXPLORE`, `REFLECT`, and `BLIND_CHECK` with immediate `t = 0` full concurrency. Inside `EXPLORE`, branches open isolated checkouts in-turn via `open_node` from any settled parent (`#0`, a frontier mature node, a historical node, a multi-parent merge, or virtual `start` root `parent_exploration_ids=[]`) and reclaim checkouts after exporting `workspace.patch`.
- Dual-engine primary research: Combines mounted `knowledge/` cards (single-file `<topic>/<slug>.md` or folder bundles `<topic>/<slug>/<slug>.md` with companions) with newly fetched external repos and papers in session-scoped `runtime/research/{repos,literature}` (falling back to `SharedCache` when offline pre-staged copies exist). Every role treats cards, skills, papers, vendor libraries, and prior records as conditioned hypotheses; whenever a settled node disproves a cited card, `sidecar-knowledge-live` wakes immediately to narrow, revise, or retire it in place.
- First-principles modeling, self-run evaluation, and clean rebuilds: Combines active external primary research, domain-natural bottleneck analysis, clean modular code craft, and cross-branch synthesis. Inside `EXPLORE`, explorers lease shared hardware via `request_resource`/`release_resource` when `ResourceManager` is enabled, run diagnostics and canonical evaluations directly, record objective metrics in-turn via `submit_result`, and route all acceptances or retirements through independent `Checker`.
- Single-source SQLite lineage: `ExplorationPool` renders a structured `record.md` under 8 KB directly from `lineage.sqlite3` and projects the whole-tree overview into `explorations/exploration_map.md`.

```python
from pathlib import Path
from typing import ClassVar
from forersi import TaskDefaultWorkflow, WorkflowValidationError
from forersi.workflow_runtimes import ExplorationItem

PACKAGE_DIR = Path(__file__).resolve().parent


class KernelTaskWorkflow(TaskDefaultWorkflow):
    workflow_name = "task-kernel"
    prompts_dirs: ClassVar[tuple[Path, ...]] = (
        PACKAGE_DIR / "prompts",
        *TaskDefaultWorkflow.prompts_dirs,
    )
    knowledge: ClassVar[tuple[str | Path, ...]] = (
        *TaskDefaultWorkflow.knowledge,
    )
    knowledge_dirs: ClassVar[tuple[Path, ...]] = (
        PACKAGE_DIR / "knowledge",
        *TaskDefaultWorkflow.knowledge_dirs,
    )
    skills: ClassVar[tuple[str | Path, ...]] = ()

    def extra_prompt_context(self) -> dict[str, object]:
        return {
            **super().extra_prompt_context(),
            "kernel_cache_dir": str(self.shared_cache.root),
        }

    def validate_conclusion_submission(
        self,
        item: ExplorationItem,
        *,
        analysis_summary: str,
        conclusion_markdown: str | None = None,
        allow_drifted_retirement: bool = False,
    ) -> None:
        super().validate_conclusion_submission(
            item,
            analysis_summary=analysis_summary,
            conclusion_markdown=conclusion_markdown,
            allow_drifted_retirement=allow_drifted_retirement,
        )
        if not allow_drifted_retirement and not (item.experiment_spec or "").strip():
            raise WorkflowValidationError(
                "Specify concrete kernel benchmark conditions in `experiment_spec`."
            )
```

Templates in `PACKAGE_DIR / "prompts"` override named blocks from `task-default` via `{% extends "task-default/explorer/explore.j2" %}` (or `reflect.j2` / `resource_manager/manage_resources.j2`).

Live read-only SQLite search-shape summaries injected into Explorer and Watchdog turns report four objective portfolio facts: active mix (`roots_d1`, `trunk_deepening`, `reference_deepening`, `multi_parent`), per-lineage recent marginal return slopes alongside zero-child starved `reference` bases, recent multi-parent merge share and settlement win rate, and recent settlement efficiency. `explorations/exploration_map.md` stays focused on a single responsibility as the pure derived lineage tree and metrics index.

### Evaluation orchestration and stepping stones

Each `Explorer` slot launches immediately at `t = 0` in `EXPLORE`, opens a real `#N` and isolated numeric workspace `workspaces/<N>/` in-turn via `open_node` (Slot 0 establishing `#0` while sibling slots open independent roots off virtual `start`), copies or merges files from settled parents, updates parent metadata anytime before settlement via `set_parents(parent_exploration_ids=[...])`, records objective self-run measurements in-turn via `submit_result`, and submits completed work or disproofs via `submit_for_check` for blind `Checker` settlement.

When a task declares shared compute, benchmarks, or hidden holdouts, `ResourceManager` runs a single-step event-driven loop (`MANAGE_RESOURCES` <-> `AWAIT_EVENT`) maintaining `<session>/runtime/resources/catalog.json` with a `<1s` live hardware probe script, versioned shared tools in `runtime/infra/<name>_vN/`, profiling outputs in `runtime/profiling/`, shared warm daemons, and contended lease arbitration via `publish_resource_catalog`, `list_resource_leases`, `manage_resource_lease`, and `schedule_checkin`. Host `ResourceBroker` grants physically free units in `<1s / $0` with `FORERSI_RESOURCE_LEASE` cookie isolation and reaps only verified self-owned UID + cookie processes on release or exit.

For tasks with a blind holdout set, raw holdout items and per-item logs live outside `<session>` under `<output-dir>/.private_eval/<session>/` (`private_eval_dir`, visible only to `ResourceManager`, `Checker`, and `Watchdog`), while `ResourceManager` exposes an aggregate-only wrapper inside `runtime/infra/private_eval_vN/`.

Pausing a session (including `--pause-after-cost`) leaves running background experiments and warm services untouched; only explicit stop or deletion runs `ResourceManager`'s optional stop-only `cleanup_script` and reaps session lease/seat cookies. Adopting global `mature` conditions requires aligned canonical evaluation and cross-family blind review.

Stepping-stone assets, verified reusable kernels, profilers, and diagnostic tools, orthogonal sub-module wins on older parents, verified bug or eval-fidelity fixes, and clean higher-ceiling prototypes settle as `reference` nodes with their workspaces and `git_lineage` preserved intact (never folded by default) without overwriting the top canonical `mature` frontier. Pure negative-result disproof runs with no reusable code or tooling settle as `retire` with the disproof recorded cleanly in `reason`.

`explorations/exploration_map.md` indexes the full lineage tree, metric progress, and `mature`, `reference`, live in-flight, and retired nodes without arbitrary truncation, while live SQLite search-shape summaries highlight zero-child starved `reference` bases so Explorers can build on or combine them cleanly.

Base submission hooks check parent anchors, released hardware resources, non-empty `artifacts/` on valid measurements, and workspace integrity before calling your overrides. Call `super()` first and raise `WorkflowValidationError` for same-turn retries; unexpected runtime exceptions roll back a live-switched workflow overlay to its previous verified snapshot in under 1 ms.

### Bundle skills and knowledge packages

Declare optional skills and read-only knowledge packages on any `BaseWorkflow` subclass, or pass `--skill` and `--knowledge` on the CLI.

Knowledge packages under `knowledge/` and `local/knowledge/` pair recursive `index.md` files with pure-Markdown cards in either single-file (`<topic>/<slug>.md`, placing source/paper links directly in `## References`) or folder-bundle (`<topic>/<slug>/<slug>.md` plus real reusable code, scripts, templates, configs, charts, or `examples/...`) layout, alongside `local/knowledge/<pkg>/<topic>/<slug>/` overlays (see the [Knowledge Guide](../knowledge/README.md)).

Across live curation, distillation, and external surveys, `sidecar-knowledge-*` mounts `general/research-and-learning` meta-knowledge by default. `knowledge-1` edits target `knowledge/` directly (opening cards with `# Title` and a `TL;DR` summary while skipping empty sections) and calls `submit_knowledge_turn` to validate paths and relative links and rebuild recursive `index.md` files atomically.

ForeRSI snapshots mounted packages and merged local overlays into `<session>/runtime/knowledge/`, keeping them separate from the live `<session>/knowledge/` folder curated by `sidecar-knowledge-live`:

| Capability | Class attribute or hook | Runtime behavior |
| --- | --- | --- |
| Domain skills and knowledge | `skills`, `knowledge`, `knowledge_dirs` | Resolves explicit paths, `local/`, project, user config, and packaged built-ins; Coordinator can shard slices per seat across rotations while `Checker` stays unmounted |
| Attached sidecar tools | `extra_role_tools(agent)` | Exposes read-only inspection tools to attached Watchdog, Checker, and Knowledge sidecars alongside cross-subworkflow `send_team_message` |

See `TaskDefaultWorkflow` in `src/forersi/workflows/task/default/workflow.py` for all overridable hooks.

## Run a subworkflow

Any workflow can invoke a built-in sidecar or another workflow inside `<session>/subworkflows/<name>/` with `self.run_subworkflow(...)`:

```python
result = await self.run_subworkflow(
    "sidecar-knowledge-distill",
    task="Distill verified kernel mechanisms from this session into local/knowledge/inference.",
    node_id="3",
)
```

Token usage and cost roll up into the parent session automatically, and the child run appears on node `#3` in `Work progress`.

## Check workflow contracts

Before starting a multi-hour session, verify your workflow package, task file, and `--reference` sessions with `forersi check`. Layer 1 finishes in under a second at zero LLM tokens, validating `StateGraph` reachability and reset-origin liveness, `.j2` template syntax and block overrides, live FastMCP schemas, and package hygiene (`__all__`, orphan `__pycache__`, and knowledge trees).

Layer 2 starts a zero-history read-only reviewer with direct access to on-disk workflow Python modules, `.j2` templates, inherited bases, companion sidecars, coupled inner workflows (`rsi-default`), `--task`, and `--reference`.

Nothing is copied or modified under `--output-dir` or `--reference`. The reviewer reads complete source files to catch concurrency races, deadlocks, rollback or isolation gaps, prompt-to-code contradictions, and principle violations.

Run a static check in CI with `--static-only`, or run the full walkthrough with optional `--timeout`, `--budget` (on `claude` and `pi`), or `--allow-risk` after reviewing conditional `RISK` findings:

```bash
forersi check --workflow ./my_workflow --static-only
forersi check --workflow ./my_workflow --task task.md --timeout 600 --budget 0.50
forersi check --workflow ./my_workflow --task task.md --allow-risk
```

Layer 2 prints a three-pillar verdict table with token and USD estimates to stdout and saves the full report under `check-reports/` in the ForeRSI state directory:

| Outcome | Exit code | Meaning |
| --- | --- | --- |
| All three pillars `READY` | `0` | Static contracts and read-only source walkthrough passed |
| Conditional `RISK` (no `BLOCKED`) | `3` (`0` with `--allow-risk`) | Core path works, with non-blocking risks noted for review |
| Any `BLOCKED`, incomplete table, or budget/timeout stop | `1` | Prints `Workflow check BLOCKED` and halts before launch |

## Package as a plugin

To make a custom workflow runnable by short name across projects, register an entry point under `forersi.workflows` in `pyproject.toml`:

```toml
[project.entry-points."forersi.workflows"]
code-review = "my_package.review_workflow:ReviewWorkflow"
```

Install the plugin alongside `forersi` and invoke it by name:

```bash
uv tool install --python 3.13 --with ./my-package forersi
forersi --session review-1 --workflow code-review
```
