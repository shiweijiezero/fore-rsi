<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `forersi-maintain`

`ForersiMaintainWorkflow` (`--workflow forersi-maintain`) evolves ForeRSI's own runtimes, CLI, TUI, Rust terminal, built-in workflows, and documentation inside isolated Git worktrees using the declarative `MAINTAIN_STATE_GRAPH`, optional `sidecar-watchdog` supervision, clean-slice fresh-session relay, and 2-pass blind `Checker` verification.

## Run it

```bash
forersi --session consolidate-runtime \
  --workflow forersi-maintain \
  --reference rsi-inference
```

## Roles

| Role | What it owns |
| --- | --- |
| `Coordinator` | Configures the run mode (`audit`, `evolve`, or `review_pr`), optional `Watchdog` (`quota: 1` for long `major_structural` runs; omit or `quota: 0` for `small_local` and `review_pr`), and target Git refs. Remote push and PR creation stay disabled by default. |
| `Maintainer` | Executes `MAINTAIN_STATE_GRAPH`: audits causality and maintenance liability, studies external primary sources, hedges routes bidirectionally, freezes `PlannedMaintenanceSlice` items, works in `workspaces/<id>-<slug>/` with `<3s` probes (with automatic host session relay at clean slice boundaries), deletes dead code and bloated tests, and runs `scripts/verify_local.py` once at settlement. |
| `Checker` | Reviews the first-screen `Zero-Prose Telemetry Header`, `git diff --numstat`, orphan-file scan, worktree files, and 100% goal reconciliation in a fresh blind session without author persuasion (`premise_or_bloat` reset vs `local_defect` rework). |
| `Watchdog` | Optional attached `sidecar-watchdog` for `major_structural` runs watching pace, micro-reads, and compaction relay boundaries. |

## Interactive parity

Coding agents working directly in a checkout of the ForeRSI repository load `.agents/skills/forersi-maintain/SKILL.md` on Turn 1 and run the exact same `scripts/verify_local.py` suite before opening a pull request.
