<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-watchdog`

`SidecarWatchdogWorkflow` (`--workflow sidecar-watchdog`) is a zero-idle-token oversight circuit breaker for live or saved sessions. `Watchdog` sleeps between adaptive check-in horizons and wakes immediately on physical progress anomalies to inspect raw workspace diffs and exit codes, steer healthy in-flight turns with new facts, terminate and respawn drifted turns with clean four-section Turn-1 briefings, or repair invalid pool measurements without editing workflow source or ghostwriting `knowledge_base/`. After each published verdict it resets to a thin conversation reconciled against its prior expectation ledger.

## Run it

```bash
forersi --session watchdog-forensics \
  --workflow sidecar-watchdog \
  --reference sglang-round1
```

## Package layout

| Path | Responsibility |
| --- | --- |
| `workflow.py` | `SidecarWatchdogWorkflow` binding target-session directories, access scopes, and inherited parent prompt overlays |
| `attach.py` | In-process attachment helper mounting `<session>/subworkflows/sidecar-watchdog/` whenever `Watchdog` quota is active |
| `watchdog_loop.py` | `Watchdog` and `Coordinator` roles, dual-race anomaly and horizon wakeups, sub-second steer/kick execution, causal Watchdog rotation, and report publishing |
| `checkpoint.py` | Durable checkpoint schema storing adaptive check-in timestamps, expected physical deltas, and observed node watermarks |
| `prompts/` | Jinja2 templates for Priority-0 work-logic diagnosis and expectation reconciliation |
