<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar/knowledge`

ForeRSI's three knowledge sidecars share one sole writer (`knowledge-1`) and pure-Markdown packages in dual-form layout (single-file `<topic>/<slug>.md` or folder-bundle `<topic>/<slug>/<slug>.md` with companions) without YAML frontmatter or OS symlinks.

## Modes

| Workflow | Guide | Purpose |
| --- | --- | --- |
| `sidecar-knowledge-live` | [live/README.md](live/README.md) | Background living-wiki sidecar for active runs or read-only `--reference` sessions; runs an opening pass after `#0` settles, then wakes on a gentle timer or direct messages |
| `sidecar-knowledge-distill` | [distill/README.md](distill/README.md) | One-shot post-session distillation consolidating reusable mechanisms and conditioned failure boundaries from `--reference` sessions into a target package |
| `sidecar-knowledge-survey` | [survey/README.md](survey/README.md) | One-shot two-stage survey synthesizing official specifications, cloned repositories, and full-text papers into a target package |

## Shared storage and publishing

- Recursive dual-form directory tree: Packages store text-only cards at `<topic>/<slug>.md` (with source and paper links in `## References`) and cards carrying real reusable companion assets (`.py`, `.cu`, `.sh`, `.j2`, configs, charts, `examples/...`) as folder bundles `<topic>/<slug>/<slug>.md` (plus legacy `<topic>/<slug>.md` + `<topic>/<slug>/` compatibility). `rebuild_knowledge_index()` extracts each card's `TL;DR` or lead paragraph to maintain compact `index.md` files in every topic directory.
- Public and private isolation: Public `knowledge/<pkg>/` packages and private `local/knowledge/<pkg>/` overlays stay cleanly separated. Session outputs under `<session>/knowledge/` never auto-inject into new tasks.
- Direct atomic index publishing: `knowledge-1` edits the target `knowledge/` directory directly and calls `submit_knowledge_turn` to enforce symlink/link/25 KB bounds, rebuild affected `index.md` files atomically via `replace_path`, and sync SQLite FTS5.
- Local search and oversight: A derived SQLite FTS5 cache outside Git powers the read-only `search_knowledge` tool for fast deduplication and lookup. `Watchdog` spot-checks published cards asynchronously against primary evidence.
