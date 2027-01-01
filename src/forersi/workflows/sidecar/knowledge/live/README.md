<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-knowledge-live`

`sidecar-knowledge-live` maintains `<session>/knowledge/` in the background during an active task, workflow-evolution, or maintenance session without blocking `Explorer` or `Experimenter`. You can also run it standalone against a read-only `--reference` session.

## Quick start

Monitor a saved or running session standalone:

```bash
forersi run --workflow sidecar-knowledge-live \
  --reference my-task-run \
  --task path/to/task.md
```

Omit `--task` to describe curation priorities directly in Coordinator chat.

## How it works

`knowledge-1` is the sole writer for `<session>/knowledge/` and rotates cleanly at the repository-wide two-compaction 55% context watermark. It sleeps at zero token cost until an event wakes it:

```text
Wake (`#0` baseline ready | periodic timer with new progress | teammate or Watchdog message)
  --> inspect raw workspaces, `artifacts/`, transcripts, and `runtime/research/` before `record.md`
  --> edit target `knowledge/` directly (merge, revise, or retire cards first)
  --> `submit_knowledge_turn` updates recursive `index.md`, checks links, and publishes atomically
```

1. Opening pass after `#0` settles: Once baseline `#0` produces results, `knowledge-1` inspects its code and `artifacts/`, fetches external primary sources into session-scoped `runtime/research/{repos,literature}` (reusing optional offline pre-staged `SharedCache` copies when present), and publishes 1 to 3 high-value cards.
2. Calm 3-way semantic wakes: Afterward, `knowledge-1` sleeps at zero token cost and wakes only on direct messages or focus requests from teammates, `Watchdog`, or `Coordinator` (including disproof reports), or on the calm periodic digest once at least `1800s` have elapsed and at least one new `mature` or `reference` node has settled (set `knowledge_curation_interval=0` or `Knowledge` quota to `0` to disable automatic live curation). When it finds a strong external technique or shared pitfall, it sends a brief 1-to-1 tip to the relevant explorer.
3. Gardener-style write-time maintenance and standalone cards: Each turn keeps cards focused on one topic and readable outside the session, labels objective verification status (verified in this session vs unverified external lead) without creating a separate "failure mode" category, merges duplicates, splits bloated cards, retires invalidated cards, and bounds counterexamples strictly to their tested premises. Text-only cards use `<topic>/<slug>.md` (with source/paper links in `## References`), while cards carrying real reusable code, scripts, templates, configs, charts, or `examples/...` use folder bundles `<topic>/<slug>/<slug>.md`.
