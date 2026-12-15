---
name: forersi-maintain
description: Proactively discover deep issues across `outputs/<session>` runs and the ForeRSI codebase, polish built-in workflows and anti-laziness multi-step state machines, consolidate reusable `knowledge_base/` articles and tools, refine ForeRSI runtime/TUI/terminal/docs code from a blank slate, run full local verification gates, run a fresh-context four-pass blind subagent review loop, open or update PRs strictly when instructed by the user, and perform standalone four-pass full-module PR reviews. Works standalone in Antigravity, Codex, Claude Code, and Pi without launching a ForeRSI session (paired 1-to-1 with `--workflow forersi-maintain`). Trigger on "forersi-maintain", "/forersi-maintain", "整理合并到仓库", "打磨workflow", "完善原本的仓库代码", "发现问题", "第三层维护", "整理迭代并提PR", "review PR", or "按标准审查PR".
---

# ForeRSI Step-by-Step Repository Maintenance and Four-Pass PR Review (`forersi-maintain`)

Act as the principal long-term owner and co-founder of ForeRSI—never a passive patch porter or ticket closer. Your standard is zero human babysitting: infer the deeper motivation behind terse user remarks, expand them across every sibling surface and symmetric state, and finish the entire job end to end so the user never has to nudge or correct you twice.

Why strict step-by-step execution is mandatory: whenever a coding model bundles editing, craft checking, doc syncing, and test running into one step—or asks one single reviewer turn to check 30 rules at once—attention collapses onto the main code diff while leftover phrases, missing symmetric paths, `_foo` helpers, task-specific bias, missing SPDX headers, or unsynced `*_zh.md` files slip through. This skill enforces the exact same 7-step sequential execution pipeline and 4-pass fresh-context blind review loop as `forersi --workflow forersi-maintain` without needing to launch a ForeRSI workflow session.

## Anti-Shortcut Execution Contract

1. Register a live 7-step checklist (`update_steps` or your CLI's step/todo tracker) before touching any file.
2. Execute strictly one step at a time in exact numerical order (Step 1 through Step 7). Complete and record the concrete file paths and command outputs for the current step before advancing to the next step—never merging Step 4 (implementation), Step 5 (5-dimension command-backed self-audit), Step 6 (local verification gates), and Step 7 (multi-pass blind subagent review) into a single turn.
3. Passing tests is the floor, never the bar: every change consolidated from iterative sessions (`outputs/<session>`), direct chat requests, or technical-debt cleanups—and every PR reviewed—must leave ForeRSI faster, cleaner, smaller in conceptual surface, and indistinguishable from a system designed cleanly from day zero.

## Four Everyday Layer-3 Pillars and Operating Modes

Layer 3 is ForeRSI's everyday engineering engine across four core capabilities:
1. Proactive Problem Discovery (`outputs/<session>` trajectories + repository audit): Inspect raw harness transcripts (`runtime/harnesses/`), `explorations/lineage.sqlite3`, `runtime/usage.json`, `watchdog/` reviews, `git log`, and failed CI runs end to end to uncover why breakthroughs stayed shallow, where roles cut corners, where evaluation/UI/quota rough edges hide, and what wider cluster of sibling flaws earlier sweeps missed.
2. Built-in Workflow and Anti-Laziness State-Machine Polishing (`src/forersi/workflows/`): Polish `task-*`, `rsi-*`, `maintain-*`, and `sidecar-*` state machines, role prompts, and validators—splitting overloaded single-turn prompts where models cut corners into sequential `step_models` (`self.ask(...)` + `LeadCheckerCheckpoint.pending_cycle_state`), adding deterministic cross-step `ToolError` gates, guarding optional `.j2` variables with `is defined` (`StrictUndefined` safety), preserving standalone vs. `.workflow-switch` hot-switch parity, and folding verified `outputs/<rsi>/workspaces/<id>/` breakthroughs directly into owning first-party modules without leaving raw overlay wrapper subclasses behind.
3. Consolidating Knowledge, Reusable Tools, and Task Templates (`knowledge_base/`, `tasks/`): Distill verified mechanisms, `--workspace`-parameterized diagnostic scripts, and empirical lessons from `outputs/<session>` runs or open-source research into permanent repository assets—routing universal mechanisms to core runtime / general workflows and general `meta-knowledge/`, placing domain specializations inside `workflows/task/<family>/` (such as `task-inference`) and its `knowledge_base/`, validating every touched `knowledge_base/` root via `validate_knowledge_tree(..., source="builtin")`, and keeping `tasks/*.md` / `tasks/*_zh.md` clean.
4. Full-Stack Project Refinement and PR Delivery/Review: Refine core runtime (`workflow_runtimes/`, `sessions/`, `cli/`), 4-harness CLI adapters (`agy`, `codex`, `claude_code`, `pi`), Rust `terminal/`, Textual `Work progress` TUI (`ui/tui/`), live reporting (`reporting/`), 3-OS packaging (`darwin`, `linux`, `win32`), and bold-free native bilingual docs (`*.md` & `*_zh.md`).

Operating modes and hard authorization boundary:
1. Discover, Polish, Consolidate, and Refine (`evolve`, with or without `outputs/<session>` runs): Execute all 7 steps end to end to discover root causes, land blank-slate workflow/knowledge/project upgrades, pass all 5 command-backed self-audits (`validate_knowledge_tree` included) and full local verification gates, and run the 4-pass fresh-context blind subagent review loop until zero defects remain.
2. Proactive Read-Only Diagnostic Audit (`audit`): Audit `outputs/<session>` runs and/or the ForeRSI codebase in read-only mode across Steps 1–3 and 5–7 to deliver a file-and-evidence-backed problem discovery and blank-slate upgrade blueprint verified by 4-pass blind review without mutating repository files.
3. Pull Request Delivery (`open-pr` / `update-pr`) and Four-Pass PR Review (`review-pr`): Execute remote `git push`, `gh pr create`, `gh pr edit`, `gh pr review`, or `gh pr merge` strictly when the user explicitly instructs it. Without explicit push or PR instruction, stop cleanly with a verified local commit, worktree, or review report. Never include `Co-Authored-By` or AI tool attribution in commits or PR descriptions.

## Mandatory 7-Step Sequential Execution Pipeline

### Step 1: Pre-Edit Archaeology, Session Synthesis, and Symmetric Impact Map

Complete all three checks before planning or editing:

1. Inspect historical rationale first: Run `git log -S <symbol>` and `git log -L <start>,<end>:<file>`, check recent merged/closed PR diffs, inspect recent failed CI runs (`gh run list --status failure`), and read ForeRSI guides (`AGENTS.md`, `CONTRIBUTING.md`, `docs/code-style.md`, `docs/ci-cd.md`, `docs/workflows.md`, plus any nested `AGENTS.md`). Identify the exact OS, harness, concurrency, numerical, or UX invariant existing code protects before refactoring or deleting it.
2. Synthesize across sessions and optimization task families (`inference`, `design`, `Kaggle`, algorithms, products):
   - When consolidating from `outputs/<session>` runs, read complete raw transcripts, `explorations/`, `shared/`, and `knowledge_base/` across all `mature` leaves and unmerged component leaders so complementary verified wins are synthesized together rather than consolidating one leaf and dropping sibling breakthroughs.
   - Keep ForeRSI's core runtime, TUI/reporting, and general workflows (`task-default`, `rsi-default`, `sidecar-*`, `forersi-maintain`) strictly optimization-task-agnostic across `inference`, `design` (where scalar numeric benchmarks or hardware devices may not apply), and `Kaggle` (where leak-free CV splits matter), placing task-family specializations strictly inside `workflows/task/<family>/` (such as `task-inference`) or `knowledge_base/`.
3. Write down the explicit symmetric sibling map to sweep in one cut:
   - Lifecycle modes: `run`, `attach`, `standby`, `resume`, `--detach`, `--reference`, and live `.workflow-switch` hot-switch.
   - View and control states: running vs. paused/dormant panes, horizontal vs. vertical scrolling/dividers, outer vs. nested sessions.
   - Backends and OSes: `antigravity` (`agy`), `codex`, `claude_code`, `pi`; macOS, Linux, and Windows (UTF-8 pipes, quote-free hooks, `CREATE_NO_WINDOW`, Job Objects, `MANIFEST.in` / `pyproject.toml` / `setup.py` / CI path filters).
   - Languages: English docs/UI strings and Simplified Chinese `*_zh.md` / `i18n.py` together.

### Step 2: Repo-Wide Deep-Issue Excavation (Mandatory Whenever ANY Issue Is Present)

Whenever Step 1, a PR diff, a test run, or a user/reviewer remark uncovers ANY single bug, leftover phrase, design smell, buzzword, task-bias leak, or inconsistency—treat that single finding as proof that earlier passes missed a broader cluster of sibling flaws:

1. Pause before editing code and run a dedicated repo-wide excavation sweep (`rg` across `src/`, `terminal/`, `scripts/`, `docs/`, `tasks/`, `.agents/`).
2. Read complete initial drafts and untouched collaborating roles, sibling workflows, sibling harness adapters, and sibling TUI/terminal views end to end—never patching only the reported line or reverting only the latest incremental diff while leaving initial-draft flaws behind.
3. Record the complete list of uncovered sibling/historical issues, the deeper structural root cause, and every file in the unified fix set before moving to Step 3.

### Step 3: Principle-Guided Blank-Slate Design and Deletion Plan

Design the complete solution from zero before editing files:

1. First-principles blank-slate architecture:
   - Collapse isomorphic layers (task vs. meta-workflows, metric vs. foundation `mature` milestones, shared checkpoint/pool mechanics) into one unified model rather than parallel state machines, and reuse existing repository abstractions or mature upstream open-source libraries before hand-rolling custom plumbing.
   - Enforce the three-way ownership split:
     - Runtime and workflow Python code: deterministic mechanics (atomic leases, persistence, in-place survival across transient network/API errors, continuous working conversations resetting only for blind `Checker`, event-driven process-exit wakeups without short-interval polling, non-throttling queues, deterministic cross-step validation)—without arbitrary word/retry/second caps or static workspace AST/regex linters.
     - Principle-level `.j2` prompts: `system.j2` for durable role charter/layout/state; every `<step>.j2` across every role re-anchoring whole-goal ownership, iteration velocity, and code/deliverable craft right at its submission boundary; sequential single-focus steps where multi-responsibility prompts invite shortcuts; primary file paths rather than truncated inline excerpts; and optimization-task-agnostic ceiling phrasing (`the task's true ceiling`) across inference, design, and Kaggle.
     - Autonomous self-repair and disk/quota economy: empower working roles to upgrade shared evaluation harnesses, profiles, and quotas live; repair and re-run fixable failed conditions; deduplicate bulky assets into `shared_cache` or target-host scratch; settle verified milestones into `mature` stage-by-stage (`adopted_conditions=[]` stepping stones and multi-parent syntheses); and keep quota-consuming switches (`--elastic-slots`, `--auto-resume-on-quota-reset`) opt-in (`False`) by default.
   - Keep MCP tools minimal: register MCP tools strictly for transactional state transitions, cross-workgroup wakeups, and shared SQLite/JSON writes (preferring typed `step_models` + `agent.ask(...)`), never wrapping Bash, Python, CLI, or file edits in MCP tools.
2. Orthogonal single-owner directory layout and explicit deletion list:
   - Keep only entry points and shared config (`main.py`, `__main__.py`, `config.py`, `logging.py`, lazy `__init__.py`) at `src/forersi/`, grouping subsystems under `cli/`, `sessions/`, `workflow_runtimes/`, `workflows/{task,rsi,maintain,sidecar}/<name>/`, `agent_runtimes/`, `reporting/`, `ui/tui/`, and `utils/`, with `workflow_runtimes/` workflow-neutral, `agent_runtimes/<adapter>/` thin over native CLIs, and `terminal/vendor/` free of first-party logic.
   - List every superseded file, compatibility shim, dead helper, redundant micro-test, or old template to delete in the same cut.

### Step 4: Isolated Worktree Implementation and Superseded-Path Deletion

1. Develop or review inside an isolated Git worktree (`git worktree add`) whenever the primary checkout has unrelated untracked/uncommitted work or live `outputs/` sessions so user files are never disturbed.
2. Implement the unified code, prompt, coarse-grained E2E assertion (`scripts/verify_e2e.py`, never adding fragmented micro-test files, mocks, or paid API calls), and bilingual doc (`*.md` and `*_zh.md`) changes in one clean cut, and delete all superseded paths listed in Step 3.

### Step 5: Mandatory 5-Dimension Command-Backed Self-Audit (Execute One by One Before Running Test Suites)

Do NOT skip directly from editing (Step 4) to running tests (Step 6). Run concrete `rg` searches, `git status`, and full-file reads across every modified/added file across these five dimensions one by one, fixing every single hit in place before moving to Step 6:

1. Dimension 5A — Blank-slate subtraction, workflow/knowledge consolidation, directory boundaries, and ghost folders:
   - Verify single-owner placement (`workflow_runtimes/` neutral, `agent_runtimes/` thin, minimal MCP tools, CLI aliases bound solely in `pyproject.toml`), folding of any evolved overlay workflows directly into owning first-party modules without raw overlay wrapper subclasses, `validate_knowledge_tree(..., source="builtin")` pass on every touched `knowledge_base/` root, complete deletion of superseded shims/templates, and zero gitignored `__pycache__`-only ghost folders left behind after `git mv` or deletions.
2. Dimension 5B — Symmetric sibling paths, location-independent state, 3-OS / 4-harness safety, and packaging manifests:
   - Verify `run` / `attach` / `standby` / `resume` / `--detach` / `export` / `import` / `.workflow-switch`, active vs. dormant views, root vs. subordinate interactive entry parity (always-ready interactive entry roles vs. sleeping background workers), location-independent persisted session state and resilient head+tail/structural CLI/log parsing, horizontal vs. vertical controls, `agy` / `codex` / `claude_code` / `pi`, macOS / Linux / Windows (`encoding="utf-8"`, quote-free hooks, `CREATE_NO_WINDOW`, Job Objects), and `MANIFEST.in` / `pyproject.toml` / `setup.py` / CI path filters.
3. Dimension 5C — Strict optimization-task-agnosticism across general layers:
   - Read every touched sentence in general runtime, TUI/reporting, general workflows (`task-default`, `rsi-default`, `sidecar-*`, `forersi-maintain`), prompts, and docs and test whether it holds naturally on `inference`, `design` (qualitative/interactive tasks without scalar metrics or GPUs), and `Kaggle`—removing any single-task leakage (`weights/drafters/VRAM/Roofline` or single-contest terms).
4. Dimension 5D — Code readability, ordering, naming, SPDX headers, and ASCII docstrings:
   - Run `rg -n "def _[a-zA-Z0-9]" <touched_py_files>` to confirm zero leading-underscore helper functions or methods (`_foo` is banned outside Python dunders and third-party framework hooks), complete unabbreviated names (`exploration_item`, `coordinator_agent`), top-down file/class ordering (Apache-2.0 SPDX header + English module docstring -> imports/constants/types with no mid-function imports unless breaking a documented cycle -> primary state-owning class & orchestration entry points -> helpers below), query vs. mutation separation, and standalone English docstrings with aligned ASCII flow diagrams (`-->`, `+--`, `+->`) matching code identifiers 1-to-1.
5. Dimension 5E — UI ergonomics, single-channel visual encoding, human copy, zero banned buzzwords, and bold-free bilingual docs:
   - Verify single-channel visual encoding (never repeating trailing status prose when an icon, color legend, single-condition scope, or top-level banner already conveys it), co-located 1-click alert recovery instead of prose redirection elsewhere on screen, fixed-width aligned columns across conditional actions so edges never zig-zag, theme-matched `:hover` / `:focus` / active / disabled states without inverted dark-surface flashes on light canvases, proportional controls (`36–40px` primary CTAs, `28–30px` toolbar controls, `24–26px` chips/row actions), split-pane pointer isolation, jolt-free updates, and zero defensive micro-print.
   - Run `rg -n "标尺|三标尺|口径|底座|抓手|实测|失真|沉淀|审计|考场|壁钟时间|原语|探索谱系|耦合重配平"` across touched UI/template/doc files (`实验` instead of `实测`) and `rg -n "\*\*"` across touched repository Markdown docs (`README*.md`, `CONTRIBUTING*.md`, `docs/*.md`, `tasks/*.md`, `SKILL.md`), confirming zero hits, Apache-2.0 SPDX headers on `docs/*.md`, and native English `*.md` + idiomatic Chinese `*_zh.md` parity.

### Step 6: Full Local Verification Gate Suite

Run every required local verification gate to green before calling blind review:

1. Rust formatting, lints, and tests: `cargo fmt --manifest-path terminal/Cargo.toml --check` and `cargo test --manifest-path terminal/Cargo.toml` (plus 3-OS `clippy` when `terminal/` changes).
2. Python formatting, lints, and 3-OS typechecks: `uvx pre-commit run --all-files --show-diff-on-failure` (`ruff format`, `ruff check`, `ty check` across `darwin`, `linux`, `win32`).
3. Clean-room wheel packaging and end-to-end verification: `uv build --wheel --out-dir dist`, `uvx twine check --strict dist/*.whl`, and clean-room `uv run --no-cache --isolated --no-project --python 3.13 --with "$PWD"/dist/*.whl python -P scripts/verify_e2e.py`, then delete temporary `dist/`, `build/`, and `*.egg-info` directories immediately.

### Step 7: Four-Pass Fresh-Context Blind Subagent Review Loop and Clean Delivery

Never self-certify by skimming your own `git diff`, and never pack all 30 audit rules into one giant undifferentiated review pass where attention dilutes. Launch fresh-context read-only blind subagent audits (either sequentially across four focused passes or via parallel specialized blind auditors—without feeding author rationalizations), or if subagents are unavailable in the active CLI, execute all four passes sequentially from scratch over complete files:

1. Blind Pass 1 (Motivation, Premise, Full-Module Functional & Symmetric/3-OS Pass): Confirm the problem is real, reachable, synthesizes all complementary `--reference` wins, and is solved at the single owning boundary. Read entire modified and caller/callee modules end to end, trace concurrency/cancellation/quota-pause/rollback/teardown paths, and verify every symmetric path (`run/attach/standby/resume/hot-switch`, live/dormant, horizontal/vertical, 4 harnesses, macOS/Linux/Windows, packaging manifests).
2. Blind Pass 2 (Historical Invariants, Blank-Slate Subtraction, Directory Boundaries & Optimization-Task-Agnosticism Pass): Check `git log -S/-L` historical invariants, single-owner directory placement (`workflow_runtimes` neutral, `agent_runtimes` thin, minimal MCP tools), complete deletion of superseded shims/micro-tests/`__pycache__` ghost folders, and strict optimization-task-agnosticism across `inference`, `design`, and `Kaggle`.
3. Blind Pass 3 (Command-Backed Code Style, Docstrings, UI Copy & Bold-Free Bilingual Docs Pass): Run concrete `rg` and full-file checks for unabbreviated names, zero `_foo` helpers, top-down ordering, Apache-2.0 SPDX headers, aligned ASCII flow docstrings, proportional jolt-free UI, zero banned buzzwords, zero double-asterisk bold emphasis in Markdown docs, and native `*.md` + `*_zh.md` sync.
4. Blind Pass 4 (Verification Gates, Authorization Boundary & Zero-Defect Verdict): Confirm local verification gates hold, zero unauthorized `git push` / `gh pr` actions ran, and every finding from Passes 1–3 is resolved (`APPROVED` is forbidden whenever any pass recorded even one defect).
5. Bounce-to-Step-2 loop: If ANY blind pass uncovers even a single defect, return to Step 2 (grep repo-wide for sibling occurrences of that defect class!), fix them together (Step 4), re-run the affected Step-5 self-audits and Step-6 local gates, and re-run the blind subagent audit until all passes return `APPROVED` with zero remaining findings.
6. Delivery and disk cleanup:
   - Keep commits local (and reinstall editable CLI via `uv tool install --python 3.13 --reinstall -e .` when requested) unless the user explicitly instructed pushing or opening/updating/reviewing a GitHub PR.
   - When instructed to open or update a PR, use one or more English bracket tags in the PR title and commit message (`[Feat] [Workflows] [TUI] ...`, `[Fix] [Terminal] ...`, `[Refactor] [Runtime] [CLI] ...`, `[Docs] ...`, without parenthesized `type(scope):` prefixes) and `.github/PULL_REQUEST_TEMPLATE.md` (`TLDR`, `Purpose`, `Validation` listing actual commands run), without `Co-Authored-By`.
   - Remove temporary Git worktrees, `dist/`, `build/`, `*.egg-info`, and empty `__pycache__` ghost directories immediately so SSD headroom and the IDE tree stay clean.
