---
name: forersi-maintain
description: Default interactive Infrastructure-layer maintenance skill for coding agents in fore-rsi (agy, codex, claude, pi), paired with scripts/verify_local.py and Pass-0-to-4 review. Activate on Turn 1 for ForeRSI runtime, workflow, prompt, TUI, terminal, CI, doc, or PR tasks; skip inside outputs/<session> runs on external tasks.
---

# ForeRSI Infrastructure-Layer Maintenance

Root `AGENTS.md` is already loaded in every `fore-rsi` session; do not duplicate its architecture or principle rules in new prose. Pair this runbook with only the topic standard matching your task:

- Python, Rust, and `.j2` prompts: [docs/code-style.md](../../../docs/code-style.md)
- Reader-facing docs (load matching language; check both on bilingual edits): [docs/doc-style.md](../../../docs/doc-style.md) or [docs/doc-style_zh.md](../../../docs/doc-style_zh.md)
- Pass 0 to Pass 4 self-review and PR review: [docs/code-review.md](../../../docs/code-review.md)
- Per-role expected behavior and blind-check guides: [docs/role-expectations/](../../../docs/role-expectations/README.md)
- Cross-layer workflow principles: [src/forersi/workflow_runtimes/standards/](../../../src/forersi/workflow_runtimes/standards/)

## 3-Step Maintenance Loop

### 1. Trace `git log -S/-L`, verify upstream issues firsthand, and lock net subtraction

1. Inspect `git log -S/-L`, recent Issues/PRs, complete target modules (`<= 800` lines read in full in parallel, never micro-sliced), and all `rg` callers/consumers before diagnosing or editing so deliberate physical safeguards stay intact while inherited wrappers and dead paths are deleted in one cut.
2. When triaging an `upstream_issues.md` ledger from Task or RSI runs, verify every item firsthand against current `main` and `git log -S/-L` before writing any code. Prune already-fixed or disproved entries only on writable target files; treat `--reference` session directories and their `upstream_issues.md` files as strictly read-only.
3. Consult the current major version's official tutorial and native idioms for the touched stack (Python 3.13, Textual 8 `.tcss`/`reactive`/`@work`, Pydantic v2, Jinja2 inheritance/macros, SQLite WAL, Matplotlib, Tokio, Serde), and test external model or CLI assumptions with a minimal live request rather than trusting stale comments.
4. Explain your causal diagnosis and blank-slate design plainly in visible chat (matching the task language) before editing files, testing any generic runtime or workflow change against a counterfactual domain (such as a pure CPU compiler, database, or Web task) so single-task terms or magic thresholds never leak in.

### 2. Develop in an isolated worktree, probe in `<3 s`, and run targeted verification

1. Work inside an isolated Git worktree branched from `main` (`git worktree add ../<slug> -b <branch> main`) rather than dirtying the main checkout. Store any in-place live working register at `$(git rev-parse --git-dir)/forersi_register.md` (which resolves cleanly in both regular checkouts and linked worktrees where `.git` is a file), updating stale state without dropping active user intents or pitfalls. After merging or landing the branch, remove the finished worktree (`git worktree remove` and `git worktree prune`) so stale worktrees do not accumulate on disk.
2. Follow PEP 8 `_name` for module-private internals paired with explicit `__all__` public contracts, guide roles via positive causal expectations over negative ban walls, and update paired EN/ZH reader docs in the same turn.
3. Whenever edits touch `pyproject.toml`, `setup.py`, or `terminal/`, reinstall the editable CLI before testing installed entry points:

```bash
uv tool install --python 3.13 --reinstall -e .
```

4. Verify behavior with `<3 s` real-data probes under `./tmp/` (mounting real session stores, transcripts, subprocesses, or `1440px`/`375px` rendered screenshots) and delete `./tmp/` probes before committing. Never add isolated unit tests, fake fixtures, `read_text()` regex assertions, or mocks to `tests/`.
5. Use the matching `scripts/verify_local.py` mode at each milestone. On small-disk or low-spec local machines, keep local runs lightweight (`--pulse`, `--hygiene-only`, `--skip-wheel-e2e`) and offload Rust `cargo` builds and full wheel E2E verification to `--remote <ssh-host>` or GitHub CI:

```bash
uv run --no-sync python scripts/verify_local.py --pulse
uv run --no-sync python scripts/verify_local.py --hygiene-only
uv run --no-sync python scripts/verify_local.py --skip-wheel-e2e
uv run --no-sync python scripts/verify_local.py --remote <ssh-host>
```

### 3. Run Pass 0 to Pass 4 self-review outside `git diff`

1. Use `git diff` strictly to list touched paths, then read complete post-edit modules, callers, rendered prompts, full doc chapters, and raw `1440px`/`375px` visual outputs from top to bottom against [docs/code-review.md](../../../docs/code-review.md).
2. Confirm 100% of user goals are closed (zero "future work" deferrals), active E2E baseline checks in `tests/` remain unweakened with zero added unit-test bloat, and temporary build artifacts (`dist/`, `build/`, `_site/`, `*.egg-info`, `./tmp/`) are clean.
3. Never run `git push` or `gh pr` unless explicitly instructed. When authorized, follow `.github/PULL_REQUEST_TEMPLATE.md` (`TLDR`, `Purpose`, `Design`, `Validation`) with bracket titles (`[Feat] [Workflows] ...`) and zero `Co-Authored-By` trailers, stating the upstream root cause, single state owner, core flow and trade-offs, and deleted legacy paths under `Design`. Skip spawning a duplicate blind-review subagent when opening a PR; run one fresh read-only blind reviewer only before delivering a major cross-module refactor directly without PR review.
