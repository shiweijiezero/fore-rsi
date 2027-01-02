<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `rsi-default`

`RsiDefaultWorkflow` (`--workflow rsi-default`) is ForeRSI's default Layer-2 workflow. It supervises a managed inner Task-layer session (`task-default`, `task-inference`, or a custom workflow directory) and evolves immutable workflow versions when recurring cross-node workflow defects appear.

## Quick start

Start a fresh two-layer run (seeds `#0` `v0` and launches `<inner>/` at 0 outer tokens):

```bash
forersi --session my-run --task path/to/task.md
```

Attach a fresh Layer-2 supervisor onto an existing mid-run Layer-1 session without restarting it:

```bash
forersi run --workflow rsi-default \
  --session my-outer-v2 \
  --attach-inner existing-inner-session
```

## How it works

1. Pure event-driven 0-token supervision: `Supervisor` sleeps at zero tokens while `<inner>/` runs healthy (zero fixed short-timer wakeups) and wakes strictly on three semantic events:
   - Unified `Watchdog` escalates recurring cross-node workflow defects to `Supervisor`.
   - A switched candidate `vN/` completes a full batch of clean settled inner nodes genuinely born under `vN/` (`started_at_seconds >= switched_at_elapsed`).
   - `<inner>/` crashes or stops (reconciled strictly from `<inner>/runtime/workflow.json` via `observe_workflow_state`), or the human operator intervenes.
2. Contract verification, atomic switching, and `[prev, v0, builtin]` rollback:
   - Before switching, the host runs `verify_workflow_contracts` in an isolated Python subprocess (sharing `forersi check`'s exact static contract truth without polluting host `sys.modules`).
   - One atomic switch/rollback primitive pauses `<inner>/` cleanly at a step boundary without killing running evaluations, archives the prior version to `<inner>/runtime/workflow_archive/history.jsonl`, and falls back automatically through `[prev, v0, builtin]` if startup fails or a live candidate crashes.
   - `<inner>/runtime/active_workflow.json` records `status="active"`, `status="rolled_back"` (with `fallback_dir` pointing to the live restored workflow), or `status="rollback_failed"`. Active and rollback target workflow directories (including `#0` `v0`) are protected in `live_protected_workspace_ids()` so background workspace reclamation never deletes a live inner workflow.
3. Read-only isolated blind verification: `Checker` runs read-only (`writable=False`) with wall-clock timeout wrap-up against an immutable copy of the candidate and `v0` (`private_eval` excluded) before promotion or closeout.

## Ownership and budgets

- Single-owner handoff: `<inner>/runtime/parent_outer_session.json` owns outer attachment. Adopting an existing inner session from a stopped prior outer session cleanly transfers ownership; live outer sessions cannot be hijacked.
- Unbounded default & unified oversight: Budgets default to `cost_budget=None` (unbounded unless explicitly declared). When configured, outer and managed inner sessions share one combined budget, symmetric `--pause-after-cost` ledger, and one unified `Watchdog`.
- Three-layer boundary: Single-seat hiccups belong to `Watchdog`, recurring workflow flaws belong to `rsi-default`, and verified platform bugs go to root `upstream_issues.md` for Layer-3 maintenance via `.agents/skills/forersi-maintain/SKILL.md`.
