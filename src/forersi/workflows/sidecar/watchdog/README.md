<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-watchdog`

`SidecarWatchdogWorkflow` (`--workflow sidecar-watchdog`) is ForeRSI's resident full-authority technical architect supervising every seat and active node in a session, including explorers, resource managers, checkers, coordinators, knowledge writers, and outer supervisors on two-layer runs.

## Quick start

Inspect a live or saved session standalone with `--reference`:

```bash
forersi --session watchdog-forensics \
  --workflow sidecar-watchdog \
  --reference my-session
```

## Patrol and active-node supervision lifecycle

- Opening check after `#0`: Sleeps at zero token cost until `#0` finishes its first run, then verifies baseline authenticity, `runtime/infra/`, `runtime/resources/`, and `.private_eval/<session>/` holdout isolation.
- Event-driven overdue active-node alerts: Whenever any active `exploring` node crosses 30m (and each +30m milestone thereafter) without settling, wakes `Watchdog` immediately to audit the branch firsthand (fanning out parallel read-only subagents when multiple nodes are overdue), leaving healthy monotone work undisturbed, steering recoverable drift, or retiring spinning/looping/cheating non-`#0` branches directly via `retire_active_nodes`.
- Adaptive quiet patrol: Resets its 20–30m patrol timer on every event wake, attaches 1-line spend and hit-rate self-telemetry to every check-in, and skips publishing reports when healthy (`report=""`).
- Full authority: `Watchdog` runs with `writable = True` so it can directly repair broken `runtime/`, `infra/`, or workspace files when rescuing a broken run, while preferring principle-guided delegation in normal operation.

## Nine-field `submit_watchdog_audit` contract

| Field | Behavior |
| --- | --- |
| `report` | Published Watchdog report (leave `""` on healthy observe turns) |
| `messages` | Sends direct 1-to-1 human notes to any seat (`urgent=false` queues cleanly; `urgent=true` preempts strictly for emergencies) |
| `retire_active_nodes` | Immediately retires spinning, looping, or cheating active non-`#0` nodes and frees compute |
| `invalidate_nodes` / `restore_node_ids` | Reversibly invalidates cheating, fake-artifact, or bug-inflated nodes (or specific `labels` on `#0`), or restores false positives |
| `role_quotas` | Scales any role's concurrency up or down (`quota=0` halts a sidecar) |
| `pause_session_reason` | Pauses the session cleanly without killing running background experiments and alerts the operator |
| `upstream_issue` | Logs verified ForeRSI platform/runtime bugs to `upstream_issues.md` |
| `next_check_after_seconds` | Sets the next calm patrol interval (`60–3600s`) |
