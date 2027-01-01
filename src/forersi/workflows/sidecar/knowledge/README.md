<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar/knowledge`

ForeRSI's three knowledge sidecars share one sole writer (`knowledge-1`) and pure-Markdown packages in dual-form layout (single-file `<topic>/<slug>.md` or folder-bundle `<topic>/<slug>/<slug>.md` with companions) without YAML frontmatter or OS symlinks.

## Modes

| Workflow | Guide | Purpose |
| --- | --- | --- |
| `sidecar-knowledge-live` | [live/README.md](live/README.md) | Background living-wiki sidecar for active runs or read-only `--reference` sessions; wakes purely on direct messages, `#0` first real results, or every `N=5` newly settled `mature`/`reference` outcomes (zero wall-clock timers) |
| `sidecar-knowledge-distill` | [distill/README.md](distill/README.md) | Post-session batch distillation from `--reference` sessions paired with whole-batch zero-context `Checker` blind review (max 1 revision; unapproved cards dropped cleanly) |
| `sidecar-knowledge-survey` | [survey/README.md](survey/README.md) | Multi-source external survey synthesizing specs, cloned repos, and full-text papers paired with whole-batch zero-context `Checker` blind review (max 1 revision; unapproved cards dropped cleanly) |

## Shared storage and publishing

- Recursive dual-form directory tree: Packages store text-only cards at `<topic>/<slug>.md` (with source and paper links in `## References`) and cards carrying real reusable companion assets (`.py`, `.cu`, `.sh`, `.j2`, configs, charts, `examples/...`) as folder bundles `<topic>/<slug>/<slug>.md` (plus legacy `<topic>/<slug>.md` + `<topic>/<slug>/` compatibility). `rebuild_knowledge_index()` extracts each card's `TL;DR` or lead paragraph to maintain compact `index.md` files in every topic directory.
- Public and private isolation: Public `knowledge/<pkg>/` packages and private `local/knowledge/<pkg>/` overlays stay cleanly separated. Session outputs under `<session>/knowledge/` never auto-inject into new tasks.
- Direct atomic index publishing: `knowledge-1` edits the target `knowledge/` directory directly and calls `submit_knowledge_turn` to enforce symlink/link/25 KB bounds, rebuild affected `index.md` files atomically via `replace_path`, and sync SQLite FTS5.
- Local search and oversight: A derived SQLite FTS5 cache outside Git powers the read-only `search_knowledge` tool (indexing cards plus companion Markdown docs under `<slug>/`) for fast deduplication and lookup. `Watchdog` spot-checks published live cards asynchronously across both primary-evidence fidelity and card self-quality.
