<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-watchdog`

`SidecarWatchdogWorkflow` (`--workflow sidecar-watchdog`) acts as an expectation-driven Priority-0 work-logic circuit-breaker over live or saved sessions using adaptive breathing check-ins and thin session resets.

## Package layout

- `workflow.py`: `SidecarWatchdogWorkflow` binding target-session directories and overlay prompts.
- `attach.py`: `run_attached_watchdog_sidecar` mounting `<session>/subworkflows/sidecar-watchdog/` whenever `Watchdog` quota is active.
- `watchdog_loop.py`: `AuditorAgent`, dual-race `next_check_at_epoch` breathing horizons vs `InFlightPulseMonitor` anomalies, side-by-side `[CHECK-IN RECONCILIATION]` headers, `<1s` `kick_and_respawn` / `preempt_and_steer`, and post-verdict thin session resets.
- `checkpoint.py` and `prompts/`: durable checkpointing and overridable Jinja2 templates.

## Standalone usage

```bash
forersi --session watchdog-forensics \
  --workflow sidecar-watchdog \
  --reference sglang-round1
```
