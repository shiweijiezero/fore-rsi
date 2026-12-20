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
2. Implement slice-by-slice, maintain a live working register, and verify: work in an isolated Git worktree, maintain an in-place non-compressed live working register (`.git/forersi_register.md` in interactive runs or `runtime/working_register.md` in `forersi-maintain`, overwriting stale chronological chatter while keeping all active user intents, frozen slice status, invariants, `<3s` probes, and pitfalls unpacked in full with zero arbitrary line-count caps), iterate with `<3s` targeted probes, delete your own trial remnants and superseded code/prose repo-wide (never code-golfing multiple logic statements onto one line), and never add isolated unit tests or mocks to `tests/` (use ephemeral `<2s` probes on real on-disk data/processes during debugging and delete them before commit; keep `tests/` strictly as the simple real wheel E2E closed loop with zero `read_text()` source/prompt regex tests and zero fake CLI/LLM stream puppets while verifying deep correctness via full-module causal logic inspection, pruning obsolete test assertions alongside deleted code). Between slice milestones, after any context compaction, and before settling, run `uv run --no-sync python scripts/verify_local.py --pulse` (`<2s`) and re-read the matched primary standards (`docs/code-style.md`, `docs/code-review.md`, `workflows/principles/*.md`, `operator_intent.md`) in full via `read_file` against your live `git diff`; at `>= 2` compactions with heavy slices remaining, hand off cleanly on a verified slice boundary. Run `uv run --no-sync python scripts/verify_local.py` once all slices finish.
3. Self-review across Pass 0 to Pass 4 ([docs/code-review.md](../../../docs/code-review.md)): verify 100% goal reconciliation (zero "future work" deferrals), zero orphan new files, and clean tree (`dist/`, `build/`, `_site/`, `*.egg-info` removed). Skip spawning a duplicate blind-review subagent when submitting via a PR for independent review; run one fresh read-only blind reviewer only before delivering a major cross-module refactor directly without PR review.

## Remote Authorization

- Never run `git push` or `gh pr` unless explicitly instructed. Use `.github/PULL_REQUEST_TEMPLATE.md` (`TLDR`, `Purpose`, `Validation`), bracket titles (`[Feat] [Workflows] ...`), and zero `Co-Authored-By`.
