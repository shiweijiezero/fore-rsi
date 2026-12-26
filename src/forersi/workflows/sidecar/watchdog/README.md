<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-watchdog`

`SidecarWatchdogWorkflow` (`--workflow sidecar-watchdog`) is ForeRSI's anomaly-triggered Priority-0 technical architect and return-on-compute circuit breaker for live or saved sessions across algorithms, model training, systems and compiler engineering, and Web or interactive product development. During healthy runs, `Watchdog` sleeps at zero idle tokens, skips writing routine `observe` status essays, and programs its own routine wakeup contract via `WatchdogWakePolicy` (`wake_policy` on `submit_watchdog_audit`) above a non-bypassable host safety floor.

Parent workflows (`task-default`, `task-inference`, `rsi-default`, and `forersi-maintain`) initialize `<session>/subworkflows/sidecar-watchdog/` at zero tokens as soon as a task is published with active `Watchdog` quota. `watchdog-1` appears as sleeping in the left sidebar without starting any LLM CLI process until an anomaly or scheduled check-in wakes it. Setting `Watchdog` quota to 0 stops the attached sidecar and reclaims any unused subworkflow directory. Run `--workflow sidecar-watchdog` standalone with `--reference` to inspect any live or saved session externally in read-only forensic mode.

## Launch and embedding

Inspect a live or saved session externally:

```bash
forersi --session watchdog-forensics \
  --workflow sidecar-watchdog \
  --reference my-session
```

When attached in-process, `sidecar-watchdog` inherits the parent's `Watchdog` role quota, prompt overlays (such as `auditor/system.j2` domain blocks), read-only custom inspection tools from `extra_role_tools`, and exhaustion state automatically, and participates in cross-subworkflow `send_team_message` (`watchdogs/watchdog-*`). `Watchdog` keeps one continuous KV-cached conversation across wakeups (maintaining a seat-persistent working register under `runtime/registers/` and rotating at context watermarks with uncapped `<seat>_shift_heritage.md` and cumulative `<seat_base>_lineage_heritage.md` across `-1..-k` shifts, or resetting cleanly on causal missed-interception accountability and outer replacements).

## Inputs, visibility, and actions

`Watchdog` reads `shared/operator_intent.md`, seat working registers under `runtime/registers/`, candidate workspaces, `explorations/lineage.sqlite3`, raw `artifacts/`, and live transcripts. Its Screen-1 physical telemetry header surfaces mounted skills and knowledge slices alongside actual transcript reads of `cache/` sources and `shared/` diagnostics, evaluation-queue backlog and unit saturation, `t_screen / t_full` turnaround ratios, candidate expected net gains over their strongest parent, unabsorbed stepping stones, and per-node spend since the latest promotion.

| Action or policy surface | Mechanism on `submit_watchdog_audit` | Effect on the target session |
| --- | --- | --- |
| Healthy check-in | `observe` with empty `summary` | Updates heartbeat watermarks and `wake_policy` without writing redundant status files to `watchdog/` |
| Course correction | `queue_steer` or `preempt_steer` | Delivers step-boundary guidance or interrupts an active turn in under 1.5 s when immediate waste is imminent |
| Clean context reset | `kick_respawn` | Terminates a drifted turn, archives spend, and relaunches a clean Turn-1 briefing (`preserve_node` or `reset_and_retire`) |
| Pool and cadence repair | `repair_pool` and cadence fields | Invalidates flawed measurements, demotes bug-inflated `mature` nodes, adjusts role quotas, or tunes synthesis, restudy, and knowledge intervals (including `flush_knowledge_curation`) |
| Upstream escalation | `intent_ambiguity_notice` or `upstream_graduation_note` | Alerts `Coordinator` on charter ambiguities or records recurring workflow bottlenecks to `shared/upstream_graduation.md` |

On each check-in, `Watchdog` programs its own `wake_policy` (defaulting to a 180-second minimum quiet window, 3-node frontier stall threshold, and 90,000-token zero-probe threshold, with per-member step snoozes and churn watermarks), while the host zero-token monitor enforces non-bypassable circuit-breaker wakes on hard tool-error loops, idle hardware units with runnable queued runs, sustained queue backlog pressure, held leases without active processes, and pool blockers.

## Operating boundaries

- Oversight without ghostwriting: `Watchdog` never modifies workflow `.py`/`.j2` source files, never ghostwrites `shared/` runbooks or `knowledge/` articles, and never prescribes line-by-line code patch snippets inside steer or kick briefings.
- Causal accountability: If `Watchdog` passes a flawed node via `observe` that `Checker` subsequently rejects on `premise_or_bloat`, the host triggers a causal accountability reset so a fresh zero-corruption `Watchdog` takes over.
