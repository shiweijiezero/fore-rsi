<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Knowledge Packages

English | [简体中文](README_zh.md)

ForeRSI stores reusable domain knowledge packages under `knowledge/` and Git-ignored `local/knowledge/`. Passing `--knowledge` snapshots mounted packages or `<pkg>/<category>` subtopic slices into `<session>/runtime/knowledge/`. During a live run, `sidecar-knowledge-live` writes newly verified empirical findings and bounded primary-source blind-spot scouts to `<output-dir>/<session>/knowledge/` (labeling unbenchmarked scouted cards explicitly in Sections 5 and 6 until measured on the full benchmark), keeping reusable inputs separate from single-session outputs until you distill transferable lessons with `sidecar-knowledge-distill`.

Every knowledge article separates bounded empirical provenance in Section 5 (recording the exact hardware, versions, and load where figures were measured) from parameterized cross-platform mechanisms in the title and Sections 3-4 plus three-tier applicability bounds in Sections 2 and 6 (universal invariant core, recalibrated hardware or scale parameters, and true vendor-specific quirks). Execution roles treat every article as a conditioned falsifiable hypothesis: they transfer cross-platform invariants across vendors and frameworks by plugging local parameters into a sub-15-second probe on current source code, re-probe prior dead ends whenever their blocking premise changes, and record counter-evidence so `Knowledge` (`knowledge-1`) updates or removes disproved articles in place.

## Public and private knowledge locations

ForeRSI checks five locations in priority order when resolving `--knowledge`, workflow defaults, or dynamic `Coordinator` requests:

1. Explicit filesystem directory path (`./my-kb` or `/abs/path/to/my-kb`)
2. Workspace or repository private packages under `local/knowledge/<pkg>/` (ignored by Git, overriding same-named public or built-in packages)
3. Workspace or repository public packages under `knowledge/<pkg>/`
4. User-level private packages under `~/.config/forersi/knowledge/<pkg>/` (or `%APPDATA%\forersi\knowledge` on Windows)
5. Packaged built-in knowledge packages bundled with ForeRSI under `knowledge/<pkg>/` (installed into `share/forersi/knowledge/`)

When authoring persistent packages through `sidecar-knowledge-distill` or `sidecar-knowledge-survey`, `Coordinator` passes the target scope explicitly via `submit_task(output_dir=...)` across explicit paths, `local/knowledge/<pkg>/`, `knowledge/<pkg>/`, `~/.config/forersi/knowledge/<pkg>/`, or `<session>/knowledge/`.

## Flat nine-section Markdown layout

Each knowledge package or session `knowledge/` directory uses a flat layout without YAML frontmatter: `<root>/index.md` at the root, `<category>/<slug>.md` articles one level below, and optional `<category>/<slug>/` companion directories (supporting nested subdirectories) for complete runnable modules, kernels, test vectors, and `< 15 s` verification scripts:

```text
local/knowledge/
└── inference/
    ├── index.md
    ├── kernels/
    │   ├── wgmma-register-bounds.md
    │   └── wgmma-register-bounds/
    │       ├── verify_probe.py
    │       └── kernels/
    │           └── epilogue_wgmma.cu
    └── scheduling/
        └── chunked-prefill-tail-bounds.md
```

Every article begins with `# Propositional Title` on line 1, followed by a one-to-two-sentence plain summary before the first `##` heading. `rebuild_knowledge_index` extracts that opening summary in under 1 ms to regenerate `<root>/index.md` automatically. Below the summary, each article contains nine ordered level-2 sections in one uniform language (English or Simplified Chinese):

| Order | English heading | Chinese heading | Required content |
| --- | --- | --- | --- |
| 1 | `## Motivation` | `## 动机` | Concrete bottleneck or failure mode and why standard defaults fall short |
| 2 | `## Applicability` | `## 适用场景` | Three-tier scope: cross-platform/cross-framework invariant core, parameters requiring `< 15 s` probe recalibration across hardware or scales, and true vendor/version-specific constraints |
| 3 | `## Principles and Analysis` | `## 原理与分析` | Mental model first, followed by host-parameterized invariants, equations, or complexity bounds |
| 4 | `## Method and Implementation` | `## 方法与实现` | Host-parameterized mechanism (`<= 60-80` lines + `< 15 s` probe inline), or architectural boundaries + public API skeleton linking `./<slug>/<file>` companion modules/kernels and `< 15 s` probe |
| 5 | `## Experimental Setup` | `## 实验环境与任务设定` | Bounded empirical provenance where numbers were actually measured (task, load distribution, scale, exact hardware/software versions, strong baseline; zero unmeasured platform claims) |
| 6 | `## Results and Boundaries` | `## 效果与边界` | Measured net gains over strong baselines, cross-platform parameter recalibration rules, and explicit degradation or breakdown boundaries |
| 7 | `## Pitfalls and Troubleshooting` | `## 常见坑与排查` | Silent failure modes, diagnostic signals, and concrete fixes |
| 8 | `## Related Work` | `## 相关工作与知识关联` | External alternatives plus live relative links (`../<category>/<slug>.md`) across the package |
| 9 | `## References` | `## 参考资料` | Hyphenated `- [1] ...` numbered list with full provenance and clickable `https://...` links (`[arXiv:XXXX.XXXXX](https://arxiv.org/abs/...)`, `[org/repo@commit (path)](https://github.com/...)`, or official docs), paired with natural `[1]` inline citations in body prose |

Organize Section 4 by implementation scale so articles stay readable while keeping code 100% reproducible:

- Compact single-snippet mechanisms (core logic and `< 15 s` probe runnable within roughly 60 to 80 lines) sit directly inside Section 4 of `<category>/<slug>.md`.
- Complete multi-module implementations, custom operators or kernels (Python, CUDA, Triton, Rust, C++, Bash), reusable diagnostic scripts, and test-vector sets (up to 2 MiB per file so `--ssh` session mirrors sync every asset intact, with Apache-2.0 SPDX headers on public package source files) live inside the sibling `<category>/<slug>/` directory. Section 4 then focuses on architectural boundaries, the core public interface skeleton, and hard invariants while linking to `./<slug>/<file>` and `./<slug>/verify_probe.py`, allowing explorers to import modules or run `python3 <knowledge_dir>/<category>/<slug>/verify_probe.py` directly without scraping code blocks out of Markdown.

`validate_knowledge_tree` verifies the entire tree in under 3 ms: all nine sections must be non-empty, prose must avoid double-asterisk bold markup and inline backtick walls, every `../<category>/<slug>.md` and `./<slug>/...` relative link must resolve to a real file on disk, and every companion directory must pair with an existing `<slug>.md` article.

## Mount packages and subtopic slices

Mount whole packages or `<pkg>/<category>` subtopic slices from the command line with repeatable `--knowledge` flags:

```bash
forersi --session sglang-opt \
  --workflow task-inference \
  --task tasks/inference/sglang-throughput.md \
  --knowledge inference/kernel-design \
  --knowledge ./project-kb
```

Custom workflows declare default packages and lookup directories on their `BaseWorkflow` subclass, while the Coordinator can mount extra packages or assign focused slices per seat at runtime:

```python
class CustomServingWorkflow(TaskDefaultWorkflow):
    workflow_name = "task-custom-serving"
    knowledge = ("general", "inference/kernel-design")
    knowledge_dirs = (PACKAGE_DIR / "knowledge", *TaskDefaultWorkflow.knowledge_dirs)
```

Active sessions snapshot mounted packages into `<session>/runtime/knowledge/` alongside `manifest.json`. When a seat's `AgentAllocation.knowledge` list is empty, that seat sees all session-mounted package indexes plus `<session>/knowledge/`; listing specific packages or `<pkg>/<category>` slices narrows that seat's Turn-1 briefing and step views to only those assigned slices plus `<session>/knowledge/` (blind `Checker` reviews stay unmounted).

## Built-in domain knowledge packages

ForeRSI ships four domain-named knowledge packages under `knowledge/`:

| Package | Mounted by default on | Focus |
| --- | --- | --- |
| `general` | `task-default`, `task-inference` (`general/research-and-learning` on `sidecar-knowledge-*`) | Three-pillar meta-knowledge (conservation-law domain mastery and cross-disciplinary foraging, atomic mechanism synthesis and write-time belief revision, falsifiable priors and `< 15 s` severe probes), single-owner deep modules, structured concurrency, leakage-free validation, and plain technical prose |
| `inference` | `task-inference` | In-process binding-radius hot reload, CUDA Graph bucketing, absorbed MLA and chunked linear attention, MoE and block quantization, KV prefetch, speculative decoding, and PD disaggregation |
| `quantum` | Mount on demand (`--knowledge quantum`) | ZX-calculus phase teleportation and Clifford extraction, Cartan KAK and Quantum Shannon synthesis, SABRE and commutation-DAG routing, and e-graph plus phase-polynomial `T`-count reduction |
| `workflows` | `rsi-default`, `forersi-maintain` | Self-contained candidate workflow packaging, `WorkflowOverlay` hook delegation and `< 1 ms` fault rollback, and live overlay versus stop-resume versus clean relaunch boundaries |
