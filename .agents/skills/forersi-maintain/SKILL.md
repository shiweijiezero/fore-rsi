---
name: forersi-maintain
description: Default interactive Infrastructure-layer skill for coding agents in `fore-rsi` (`agy`, `codex`, `claude`, `pi`), sharing `scripts/verify_local.py` and standards with `--workflow forersi-maintain`. Activate on Turn 1 for ForeRSI code, workflow, prompt, TUI, terminal, CI, doc, or PR tasks (skip inside `outputs/<session>` runs on external tasks).
---

# ForeRSI Infrastructure-Layer Maintenance Skill

Work fast, accurately, and steadily as ForeRSI's owner. Batch independent reads (`<=800` lines in parallel, never micro-slicing), `rg` searches, and disjoint edits in one turn. Interactive sessions (`agy`/`codex`/`claude`/`pi`) and `--workflow forersi-maintain` share the same 3-step flow and `scripts/verify_local.py` checks.

## Three Layers and Reusable Sidecars

- Task layer (`task-default`, `task-inference`, `--workflow <dir>`) solves tasks; Workflow layer (`rsi-default`) evolves workflow `.py`/`.j2` packages and owns `.workflow-switch`; Infrastructure layer (this skill + `forersi-maintain`) evolves core runtimes, terminal, built-in workflows, and docs.
- Reusable `sidecar-*` (`sidecar-checker`, `sidecar-watchdog`, `sidecar-knowledge`): `Watchdog` is an anomaly-triggered Level-0 circuit breaker (`kick_and_respawn`, `preempt_and_steer`, pool repairs) without editing workflow source or ghostwriting `shared/` / `knowledge_base/`.

## References (Read When Relevant)

- Architecture & style: [AGENTS.md](../../../AGENTS.md), [docs/code-style.md](../../../docs/code-style.md)
- Doc style (read matching language only): [docs/doc-style.md](../../../docs/doc-style.md) or [docs/doc-style_zh.md](../../../docs/doc-style_zh.md)
- Review & UI copy: [docs/code-review.md](../../../docs/code-review.md), [ui_and_copy.md](../../../src/forersi/workflows/principles/ui_and_copy.md)

## Shared 3-Step Flow

1. Audit causality, external sources, and freeze slices first: verify the real causal failure mode and maintenance liability (zero-code closure or pure subtraction when upstream simplification dissolves it). Read full modules, callers, and `git log -S/-L`. For `major_structural` changes, study external authoritative specs/papers/open-source repos, write bidirectional route tradeoffs (benefits, inherent drawbacks, boundary, hedging) plus an optional `<100`-line read-only prototype, and freeze module slices with `<3s` probes. When taking over a `--reference` worktree or oversized multi-responsibility module, audit the whole module rather than just the single-step delta so bloat splits and dead-branch removals enter the slice plan upfront.
2. Implement slice-by-slice, fight context rot, and verify: work in an isolated Git worktree, iterate with `<3s` targeted `pytest -k` probes, delete dead code and stale prose repo-wide instead of appending patches to crowded files, and subtract tests equally (zero `read_text()` source/prompt regex tests, zero fake CLI/LLM stream puppets). After the first compaction, between slice milestones, and before settling, re-read primary standards (`docs/code-style.md`, `docs/code-review.md`, `workflows/principles/*.md`, `operator_intent.md`) directly from disk against current `git diff` to catch local patching; at `>= 2` compactions with heavy slices remaining, hand off cleanly on a verified slice boundary. Run `uv run --no-sync python scripts/verify_local.py` once all slices finish.
3. Self-review across Pass 0 to Pass 4 ([docs/code-review.md](../../../docs/code-review.md)): verify 100% goal reconciliation (zero "future work" deferrals), zero orphan new files, and clean tree (`dist/`, `build/`, `_site/`, `*.egg-info` removed). Skip spawning a duplicate blind-review subagent when submitting via a PR for independent review; run one fresh read-only blind reviewer only before delivering a major cross-module refactor directly without PR review.

## Remote Authorization

- Never run `git push` or `gh pr` unless explicitly instructed. Use `.github/PULL_REQUEST_TEMPLATE.md` (`TLDR`, `Purpose`, `Validation`), bracket titles (`[Feat] [Workflows] ...`), and zero `Co-Authored-By`.
