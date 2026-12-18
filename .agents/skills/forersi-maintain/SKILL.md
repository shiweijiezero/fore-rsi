---
name: forersi-maintain
description: Default Layer-3 interactive skill (Mode 3A) for coding agents working directly in the `fore-rsi` repository (`agy`, `codex`, `claude`, `pi`), sharing `scripts/maintain_gate.py` and standalone topic standards with `--workflow forersi-maintain` (Mode 3B). Activate on Turn 1 for ForeRSI code, workflow, prompt, TUI, terminal, CI, doc, or PR tasks (skip inside `outputs/<session>` runs on external tasks).
---

# ForeRSI Layer-3 Maintenance Skill (Mode 3A)

Work fast, accurately, and steadily as ForeRSI's long-term owner. Batch independent reads, `rg` searches, and disjoint edits in parallel. Match process weight to real blast radius using `scripts/maintain_gate.py` so Mode 3A and Mode 3B (`--workflow forersi-maintain`) hold one consistent bar.

## Standing References (Read Only What Applies)

- Core architecture and principles: [AGENTS.md](../../../AGENTS.md)
- Code quality, module boundaries, naming, docstrings, bilingual docs: [docs/code-style.md](../../../docs/code-style.md)
- Pass-0 premise gate, 4-pass self-review, and PR review workflow: [docs/code-review.md](../../../docs/code-review.md)
- Historical architecture decisions and why past fixes exist: [docs/architecture-decisions.md](../../../docs/architecture-decisions.md)
- UI craft, visual benchmarking, and natural copy: [ui_and_copy.md](../../../src/forersi/workflows/principles/ui_and_copy.md)

## Execution Flow

1. Inspect primary evidence and historical WHY first: read complete owning modules, callers/readers, `docs/architecture-decisions.md`, `maintain_gate.py history <paths>` (`git log -S/-L`), and (when consolidating sessions) raw transcripts, `shared/operator_intent.md`, `shared/decision_ledger.md`, `upstream_graduation.md`, and `artifacts/`. Expand terse prompts across all implied symmetric surfaces (`run`/`attach`/`standby`/`resume`, 4 harnesses, 3 OSes, packaging manifests, EN/ZH docs).
2. Classify scope early: run `uv run --no-sync python scripts/maintain_gate.py classify` (or apply the rule directly: `>2` files or touching `workflow_runtimes/`, `workflows/`, `agent_runtimes/`, `sessions/`, `cli/`, `terminal/`, `.j2`, or packaging = `major_structural`).
3. Pre-edit Socratic check on `major_structural` tasks (or after 2 stalled attempts):
   - Derive the minimal blank-slate design (Route A/B over Route C) and list superseded paths to delete.
   - Generate a file-paths-only challenge bundle via `uv run --no-sync python scripts/maintain_gate.py challenge-bundle --goal "<verbatim request>" --stage pre_edit` and pass those paths to a fresh read-only subagent for a brief `0-3` question sanity check before editing.
4. Implement and subtract in one cut: edit inside an isolated Git worktree if the main checkout has unrelated work; delete dead helpers, write-only fields, stale prose, and superseded paths; run repo-wide `rg` for sibling occurrences whenever any defect appears.
5. Verify with real tree-hash proof: run `uv run --no-sync python scripts/maintain_gate.py verify --receipt <tmp-receipt.json>` (runs `craft_audit --strict`, `pre-commit` across 3 OSes, wheel build + `twine check --strict`, isolated `verify_e2e.py`, and deletes `dist/`, `build/`, `*.egg-info`).
6. Zero-poisoning blind review on `major_structural` changes or PR delivery:
   - Run `uv run --no-sync python scripts/maintain_gate.py blind-bundle --goal "<verbatim request>" --base origin/main --receipt <tmp-receipt.json>`.
   - Launch a fresh read-only reviewer passing ONLY that bundle (verbatim goal, repo path, `git_base`, principle paths, receipt path; zero author rationale). Resolve every blocking defect and re-verify cleanly.
7. Remote authorization boundary: never run `git push` or `gh pr` unless explicitly instructed. Use `.github/PULL_REQUEST_TEMPLATE.md` (`TLDR`, `Purpose`, `Validation`), bracket titles (`[Feat] [Workflows] ...`), and zero `Co-Authored-By` trailers.
