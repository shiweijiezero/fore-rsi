<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Atomic Mechanism Factorization and Write-Time Belief Revision Prevent Knowledge Rot

TL;DR: Distilling empirical work into single-mechanism, self-contained notes parameterized by hardware or scale variables prevents chronological diary bloat, while adjudicating conflicts at write time keeps invalidated assumptions from poisoning future runs.

## Background and Motivation

Long-running engineering and research campaigns accumulate knowledge bases that rot in two predictable ways. First, append-only session logs dump raw trial histories, single-machine tuning numbers, and five unrelated workarounds into one sprawling file that future readers cannot parse without reconstructing the original run. Second, when a later experiment disproves an earlier claim, appending a footnote without revising or invalidating the contradicted card leaves stale advice active in search results [4, 6].

Empirical evaluations of agent memory consolidation (`AWM` [2], `ExpeL` [3], `Zep` [5], and `MemoryAgentBench` [6]) show that abstracting reusable mechanisms and performing explicit conflict resolution at write time substantially outperforms raw trajectory replay.

## Principles and Analysis

Three principles separate durable technical knowledge from decaying logs:

1. Atomic mechanism boundaries: Each card owns one distinct mechanism, invariant, or trade-off [1]. If two techniques have independent preconditions and failure modes, give them separate cards connected by explicit cross-links rather than merging them into one multi-topic survey.
2. Separate mechanism from provenance: Express core equations, crossovers, and complexity bounds in terms of measurable system parameters (such as cache capacity, bandwidth ridge point, or sequence length) rather than hardcoding one machine's magic constants. Keep exact hardware SKUs, software versions, and benchmark scores strictly inside experimental provenance.
3. Write-time belief revision: Treat every stored claim as a conditioned hypothesis (`Mechanism` holds under `Premises`) [7]. When new firsthand evidence contradicts an existing card, adjudicate immediately at write time [4, 5]:
    - Narrow the scope if the mechanism still holds outside the failed regime.
    - Replace or delete the card in place if the core claim itself is refuted.
    - Never leave an unrevised claim standing alongside a buried contradiction in a separate note.

## Method and Implementation

When authoring or updating a knowledge base:

1. Search existing cards before creating a new file so overlapping mechanisms are consolidated rather than duplicated across parallel slugs.
2. Require every card to stand completely on its own outside the originating session: define all baselines, units, and symbols explicitly, and remove internal node IDs or run-specific shorthand.
3. Keep pure-concept articles as flat single files (`<topic>/<slug>.md`) without empty folders, and use a bundle folder (`<topic>/<slug>/<slug>.md` plus companion files) only when the card ships genuine standalone reusable code or runnable scaffolds.
4. Record architectural trade-offs and superseded decisions cleanly (as in MADR [8]) so future readers know why an approach was narrowed or retired.

## Experimental Setup

Wang et al. (`AWM` [2]) evaluated reusable workflow abstraction against raw trajectory histories on Mind2Web and WebArena. Zhao et al. (`ExpeL` [3]) tested explicit `ADD`/`EDIT`/`REMOVE` rule consolidation across multi-task agent benchmarks. Hu et al. (`MemoryAgentBench` [6]) and the `STALE` benchmark [4] measured multi-hop conflict adjudication and selective forgetting under incremental updates.

## Results

Across agent memory benchmarks, abstracting atomic reusable rules and resolving contradictions at write time improves cross-task generalization while avoiding the sharp accuracy drop observed when append-only stores accumulate stale facts [2, 3, 4, 6].

## Applicability and Boundaries

Apply atomic factorization and write-time revision to curated domain knowledge packages, engineering design guides, and post-session distillation workflows.

During rapid mid-session exploration where hypotheses are still shifting minute by minute, prefer short status-tagged working notes and defer heavy cross-session synthesis until empirical evidence has settled.

## Pitfalls and Troubleshooting

### Collector's Fallacy and Unverified Summaries

Copying paper abstracts or unverified code comments into a knowledge card creates an illusion of authority that misleads teammates [1]. Verify equations, units, and code paths against primary sources before publishing, or mark unverified hypotheses explicitly.

### Appending Caveats Instead of Rewriting

Tacking three contradictory "Note:" paragraphs onto an outdated card forces readers to parse historical archaeology to discover the current truth. Rewrite the affected section cleanly from scratch and delete refuted claims.

### Over-Bundling Unrelated Hacks Into One File

Combining six session-specific optimizations into a single 25 KB card destroys search precision and makes partial invalidation impossible. Split by independent mechanism and delete session-specific tuning trivia.

## Related Work

- Pair write-time belief revision with pre-implementation falsification checks in [conditional-priors-and-falsification-probes](conditional-priors-and-falsification-probes.md).
- Pair atomic note structure with single-job documentation design in [diataxis-page-jobs-and-mental-models](../technical-writing/diataxis-page-jobs-and-mental-models.md).

## References

- [1] Andy Matuschak, "Evergreen notes," "Evergreen notes should be atomic," "Evergreen notes should be concept-oriented," and "Evergreen notes should be densely linked," public working notes on atomic API-like note boundaries and Collector's Fallacy avoidance. [notes.andymatuschak.org/Evergreen_notes](https://notes.andymatuschak.org/z5E5QawiXCMbtNtupvxeoEX)
- [2] Zora Zhiruo Wang, Jiayuan Mao, Daniel Fried, and Graham Neubig, "Agent Workflow Memory," International Conference on Learning Representations (ICLR 2025), Section 3 and Section 6 ablations on abstract sub-routines versus raw trajectories. [arXiv:2409.07429](https://arxiv.org/abs/2409.07429); [zorazrw/agent-workflow-memory@8c0ff8c (mind2web/memory.py)](https://github.com/zorazrw/agent-workflow-memory/blob/8c0ff8c/mind2web/memory.py)
- [3] Andrew Zhao et al., "ExpeL: LLM Agents Are Experiential Learners," Proceedings of AAAI (2024), contrastive trajectory reflection and `ADD/EDIT/AGREE/REMOVE` rule consolidation. [arXiv:2308.10144](https://arxiv.org/abs/2308.10144); [LeapLabTHU/ExpeL@e41ec9a (agent/expel.py)](https://github.com/LeapLabTHU/ExpeL/blob/e41ec9a/agent/expel.py)
- [4] "STALE: Can LLM Agents Know When Their Memories Are No Longer Valid?" (2026), Section 2 Type-I/Type-II implicit conflict axioms and Table 2 current-state adjudication gap diagnostics. [arXiv:2605.06527](https://arxiv.org/abs/2605.06527)
- [5] Preston Rasmussen, Pavlo Paliychuk, Travis Beauvais, Jack Ryan, and Daniel Chalef, "Zep: A Temporal Knowledge Graph Architecture for Agent Memory" (2025), Section 2.2.3 bi-temporal edge invalidation [arXiv:2501.13956](https://arxiv.org/abs/2501.13956); [getzep/graphiti@6a2a9da (graphiti_core/prompts/dedupe_edges.py)](https://github.com/getzep/graphiti/blob/6a2a9da/graphiti_core/prompts/dedupe_edges.py)
- [6] Yuanzhe Hu, Yu Wang, and Julian McAuley, "Evaluating Memory in LLM Agents via Incremental Multi-Turn Interactions" (MemoryAgentBench, ICLR 2026), Section 3.1 selective forgetting and multi-hop `FactConsolidation`. [arXiv:2507.05257](https://arxiv.org/abs/2507.05257)
- [7] Alan Musgrave and Charles Pigden, "Imre Lakatos," The Stanford Encyclopedia of Philosophy, Methodology of Scientific Research Programmes (hard core versus protective belt of auxiliary hypotheses). [plato.stanford.edu/entries/lakatos](https://plato.stanford.edu/entries/lakatos/)
- [8] Michael Nygard, "Documenting Architecture Decisions" (2011) [cognitect.com/blog/2011/11/15/documenting-architecture-decisions](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions); Markdown Architectural Decision Records [adr/madr@0aeec91 (template/adr-template.md)](https://github.com/adr/madr/blob/0aeec91/template/adr-template.md)
