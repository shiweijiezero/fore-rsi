<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-knowledge-live`

`sidecar-knowledge-live` maintains `<session>/knowledge/` in the background during an active task or workflow-evolution session without blocking `Explorer` or `ResourceManager`. You can also run it standalone against a read-only `--reference` session.

## Quick start

Monitor a saved or running session standalone:

```bash
forersi run --workflow sidecar-knowledge-live \
  --reference my-task-run \
  --task path/to/task.md
```

Omit `--task` to describe curation priorities directly in Coordinator chat.

## How it works

`knowledge-1` is the sole writer for `<session>/knowledge/` and sleeps at zero token cost between pure event-driven wakes (zero wall-clock timers):

```text
Wake (direct message | `#0` first real result | every N=2 new mature/reference settlements or 30m auto-reset progress batch)
  --> inspect raw workspaces, `artifacts/`, transcripts, and `runtime/research/`
  --> edit target `knowledge/` directly (merge, revise, or retire cards first)
  --> `submit_knowledge_turn` updates recursive `index.md` atomically and checks links
```

1. Opening pass on `#0` first real result: As soon as baseline `#0` records real measurements, `knowledge-1` inspects its code and `artifacts/`, checks `runtime/research/` to avoid duplicating external pulls with Explorers, and publishes 1 to 3 high-value cards.
2. Event-driven wakes with 30m auto-reset cadence: Afterward, `knowledge-1` wakes on (a) a direct message from teammates, `Watchdog`, `Coordinator`, or the operator (including disproof reports and focus requests), (b) every `N` newly settled positive outcomes (`mature`/`reference`, default `knowledge_curation_interval=2`; set `0` for message/flush-only mode), or (c) once 30 minutes elapse with new settlements or research entries. Each completed pass resets the 30-minute timer. When it finds a strong external technique or shared pitfall, it sends a brief 1-to-1 tip to the relevant explorer.
3. Gardener-style write-time maintenance and standalone cards: Each turn keeps cards focused on one topic and readable outside the session, labels objective verification status (verified in this session vs unverified external lead) without creating a separate "failure mode" category, merges duplicates, splits bloated cards, retires invalidated cards, and bounds counterexamples strictly to their tested premises. Text-only cards use `<topic>/<slug>.md` (with source/paper links in `## References`), while cards carrying real reusable code, scripts, templates, configs, charts, or `examples/...` use folder bundles `<topic>/<slug>/<slug>.md`.
