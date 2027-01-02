<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Knowledge Packages

English | [简体中文](README_zh.md)

ForeRSI stores reusable domain knowledge under `knowledge/` and Git-ignored `local/knowledge/`. Passing `--knowledge` snapshots mounted packages or topic slices into `<session>/runtime/knowledge/`, while `sidecar-knowledge-live` writes single-session findings to `<output-dir>/<session>/knowledge/`.

Every card focuses on one topic and stands completely on its own outside the originating session. Agents treat mounted cards as conditioned hypotheses, check local premises against live code and measurements, and report counter-evidence so `knowledge-1` narrows, updates, or retires outdated cards.

## Public and private locations

ForeRSI checks five locations in priority order when resolving `--knowledge`, workflow defaults, or dynamic `Coordinator` requests:

1. Explicit filesystem path (`./my-kb` or `/abs/path/to/my-kb`)
2. Repository private packages under `local/knowledge/<pkg>/` (Git-ignored; overrides a public package when `index.md` exists, or overlays private companion files when `index.md` is omitted)
3. Repository public packages under `knowledge/<pkg>/`
4. User-level private packages under `~/.config/forersi/knowledge/<pkg>/` (or `%APPDATA%\forersi\knowledge` on Windows)
5. Built-in packages bundled with ForeRSI under `knowledge/<pkg>/` (installed into `share/forersi/knowledge/`)

When authoring persistent packages with `sidecar-knowledge-distill` or `sidecar-knowledge-survey`, pass `submit_task(output_dir=...)` to write into any writable location above or into session `knowledge/`.

## Dual-form pure Markdown layout

Knowledge packages and session trees use pure Markdown without YAML frontmatter or OS symlinks, which break across `--ssh` mirrors and workspace cleanup. Each tree organizes cards at any topic depth with compact per-directory `index.md` files and supports two native card forms side by side:

- Text-only card: `<topic>/<slug>.md` (single Markdown file, no wrapper folder; put ordinary source and paper links directly in `## References`).
- Folder card with companion files: `<topic>/<slug>/<slug>.md` plus real reusable companion assets (`.py`, `.cu`, `.sh`, `.j2`, `.yaml`, charts, or example subdirectories such as `examples/...`) in the same folder. Any directory containing a `<slug>.md` file matching its directory name is recognized automatically as a card folder and never receives `index.md`, leaving zero ambiguity with topic subdirectories.
- Legacy compatibility: existing parallel `<topic>/<slug>.md` + `<topic>/<slug>/` cards and `local/knowledge/<pkg>/<topic>/<slug>/` private overlays remain fully supported.

```text
knowledge/inference/
├── index.md
└── kernel-design/
    ├── index.md
    ├── kv-cache-alignment.md              # Text-only card
    └── wgmma-register-bounds/             # Folder card with companions
        ├── wgmma-register-bounds.md
        ├── tile_layout.py
        └── examples/
            └── bench_hopper.sh

local/knowledge/inference/
└── kernel-design/
    └── wgmma-register-bounds/
        └── cluster_bench.sh
```

Every article begins with `# Propositional Title` on line 1, followed by a one-to-two-sentence `TL;DR` summary before the first `##` heading (`rebuild_knowledge_index()` extracts either a `TL;DR:` line or a plain opening paragraph to maintain per-directory `index.md` files automatically).

Below the `TL;DR`, follow this recommended section order in one uniform language (English or Simplified Chinese) — include a section only when there is real content, and skip empty sections cleanly without padding:

| Order | English heading | Chinese heading | Guidance |
| --- | --- | --- | --- |
| 1 | `## Background and Motivation` | `## 背景与动机` | Required: problem, inputs, constraints; for optimization tasks, state metric unit and optimization direction |
| 2 | `## Principles and Analysis` | `## 原理与分析` | Optional: mental model, symbolic invariants, equations, or bottleneck analysis |
| 3 | `## Method and Implementation` | `## 方法与实现` | Optional: architecture boundaries, contracts, and design choices; put real reusable code, scripts, templates, configs, or example subdirectories beside `<slug>.md` in `<slug>/` |
| 4 | `## Experimental Setup` | `## 实验环境与任务设定` | Optional: task objective, dataset/load, scale, hardware/software versions, and comparison baseline |
| 5 | `## Results` | `## 效果` | Optional: objective quantitative comparisons and extra costs (no ceiling-closing claims or boilerplate) |
| 6 | `## Applicability and Boundaries` | `## 适用场景与边界` | Optional: holding premises, parameters needing recalibration on transfer, decay/invalidation premises, and when re-testing is worthwhile |
| 7 | `## Pitfalls and Troubleshooting` | `## 常见坑与排查` | Optional: subtle engineering failure modes, diagnostic signals, and verified fixes |
| 8 | `## Related Work` | `## 相关工作与知识关联` | Optional: competing approaches and intra-package relative links |
| 9 | `## References` | `## 参考资料` | Optional: hyphenated `- [1] ...` numbered list paired with `[1]` body citations |

Inside a folder card `<topic>/<slug>/<slug>.md`, link same-bundle files via `./<file>` and sibling cards via `../<other>.md` or `../../<other-topic>/<other>.md`. Companion files are capped at 2 MiB per file and 16 MiB total per card.

In the `Work progress` Knowledge tab, opening either a single-file card or a folder card `<slug>/<slug>.md` displays the main article first while companion files stay collapsed to clickable single-line headers showing origin, line count, and byte size. Expanded companion files and the bottom of each card include a one-click collapse control that resets the viewport smoothly.

### Visibility and overlay layouts

The same layout covers five visibility scenarios without duplicating public cards or leaking private paths:

| Scenario | Card and companion locations | Provenance and validation rules |
| --- | --- | --- |
| Public card + public companions | `knowledge/<pkg>/<topic>/<slug>/<slug>.md` (or `<slug>.md`) | `## References` cites pinned upstream commits, relative paths, and symbols; public scripts carry Apache-2.0 headers; validator rejects machine-local paths |
| Private card + private companions | `local/knowledge/<pkg>/<topic>/<slug>/<slug>.md` (or `<slug>.md`) | Protected by `.gitignore`; `## References` accepts local or private repo paths, digests, and symbols without public URLs |
| Private card + public references | `local/knowledge/<pkg>/<topic>/<slug>.md` | Cites pinned upstream `https://...` commits or `knowledge/<public_pkg>/...` coordinates in `## References` without copying public code |
| Public card + local private overlay | Public card + `local/knowledge/<pkg>/<topic>/<slug>/` | Add private scripts, configs, or examples without creating `index.md` or forking the public card; merged into `runtime/knowledge/` while keeping Git clean |
| In-session live knowledge | `<session>/knowledge/<topic>/<slug>.md` or `<slug>/<slug>.md` | `sidecar-knowledge-live` marks verified-in-session vs external leads plainly; `sidecar-knowledge-distill` refines cards to the target scope |

### Validation and publishing

`validate_knowledge_tree` and `validate_companion_overlay_tree` verify path safety, reject symlinks, layout collisions, and unindexed files, check intra-package relative links, and confirm every companion or overlay folder matches an indexed card.

During live, distill, and survey turns, `knowledge-1` edits the target `knowledge/` directory directly and calls `submit_knowledge_turn` to clean bytecode, enforce symlink/link/25 KB bounds, and rebuild affected recursive `index.md` files atomically. Agents navigate `knowledge/` on demand using recursive `index.md` files, `rg`, and direct reads, while `Watchdog` spot-checks published cards asynchronously for both primary-evidence fidelity and card quality.

## Mount packages and subtopic slices

Mount whole packages or `<pkg>/<category>` subtopic slices from the command line with repeatable `--knowledge` flags:

```bash
forersi --session sglang-opt \
  --workflow task-inference \
  --task tasks/inference/sglang-throughput.md \
  --knowledge inference/kernel-design \
  --knowledge ./project-kb
```

Declare default packages and lookup directories on a custom `BaseWorkflow` subclass:

```python
class CustomServingWorkflow(TaskDefaultWorkflow):
    workflow_name = "task-custom-serving"
    knowledge = ("general", "inference/kernel-design")
    knowledge_dirs = (PACKAGE_DIR / "knowledge", *TaskDefaultWorkflow.knowledge_dirs)
```

Active sessions snapshot mounted packages into `<session>/runtime/knowledge/` alongside `manifest.json`. Leaving `AgentAllocation.knowledge` empty exposes all mounted indexes plus `<session>/knowledge/`, while listing slices narrows that seat's briefing (blind `Checker` stays unmounted).

## Built-in domain knowledge packages

ForeRSI ships curated domain knowledge packages under `knowledge/` using the single-file and folder-bundle Markdown layout:

| Package | Mounted by default on | Focus |
| --- | --- | --- |
| `general` | `task-default`, `task-inference` (`general/research-and-learning` on `sidecar-knowledge-*`) | Research meta-knowledge, Roofline/Amdahl bounds, sequential screening, single-owner deep modules, structured concurrency, leakage-free validation, proper scoring, and plain technical prose |
| `inference` | `task-inference` | Absorbed MLA and quantized KV layouts, CUDA Graph bucketing, chunked prefill and host overlap, operator fusion, MoE grouped GEMM and load balancing, block quantization, tiered KV prefetch, speculative decoding, cache-aware routing, PD disaggregation, and KL parity |
| `quantum` | Mount on demand (`--knowledge quantum`) | ZX phase teleportation and Clifford extraction, Cartan KAK and Quantum Shannon synthesis, SABRE routing and commutation-DAG cancellation, e-graph and TODD `T`-reduction, temporary-AND adders, catalytic phase gradients, SelectSwap QROAM, and tower-field `GF(2^m)` multiplication |
| `workflows` | `rsi-default` | Workflow directory contracts and step-boundary inner switching, exploration lineage with blind verification and Watchdog governance, and Stigmergy coordination with knowledge curation and context rotation |
