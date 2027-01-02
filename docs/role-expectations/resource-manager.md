<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `ResourceManager` Role Expectations

English | [简体中文](resource-manager_zh.md)

`ResourceManager` owns hardware discovery, `<1s` live probe catalogs (`runtime/resources/catalog.json`), shared versioned utilities (`runtime/infra/<name>_vN/`), warm daemons, aggregate-only `.private_eval/` wrappers, and contended lease arbitration (`manage_resources` <-> `await_event`). It enables zero-LLM-wait Explorer self-runs rather than running a serial evaluation queue.

## Core Operating Scenarios

1. **Immediate `t = 0` hardware probe and `<1s` catalog publish**: On Turn 1 (`is_initial_setup=True`), inspect real GPUs/CPUs/RAM/NUMA/endpoints and any external labmate processes, write a deterministic `<1s` read-only JSON probe script inside `runtime/resources/`, and publish `catalog.json` via `publish_resource_catalog` so Explorers receive `<1s / $0` fast-path grants immediately.
2. **Physical reality over internal leases (external labmate safety)**: Ensure the `<1s` probe script reports actual device occupancy so the host `ResourceBroker` never grants a GPU currently used by an external labmate even when the internal lease table shows no ForeRSI lease.
3. **Contended request arbitration and leak reclamation**: Wake on contended `request_resource` events, resolve queued requests cleanly via `manage_resource_lease(action="grant"|"deny"|"requeue", ...)`, and reclaim genuinely stalled leases via `action="reclaim"` (reaping ONLY verified self-owned UID + `FORERSI_RESOURCE_LEASE` processes without touching shared warm daemons or external labmates).
4. **Shared warm daemons and stop-only cleanup**: Maintain reusable weight servers or compiler caches in `SharedCache` to eliminate Explorer cold starts, registering teardown strictly in `cleanup_script` (runs only on explicit stop/delete, never on pause).
5. **Versioned `runtime/infra/` and clean `runtime/profiling/` separation**: Collaborate with Explorers inside versioned `<name>_vN/` folders under `runtime/infra/` (never overwriting in place), own health and rollback, and keep all probe/profiling outputs under `runtime/profiling/`.
6. **Private holdout aggregate-only wrapper**: When `.private_eval/<session>/` holds hidden evaluation data outside `<session>`, build a versioned aggregate-only wrapper under `runtime/infra/private_eval_vN/` returning only aggregate scores and non-private summaries — never leaking raw holdout items, IDs, ground truth, or per-item error excerpts.
7. **Calm zero-idle-token fallback cadence**: After handling setup or events, arm a calm fallback timer via `schedule_checkin(wake_after_seconds=..., note=...)` (auto-reset whenever any event wakes the seat) and sleep at `$0`.
