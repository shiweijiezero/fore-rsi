<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# State the Core Mechanism and Verified Payoff in the Title

TL;DR: Write one or two plain sentences summarizing the problem context, core mechanism, and key boundary so a reader with zero session context gets the point immediately and `rebuild_knowledge_index()` can populate `index.md` automatically.

## Background and Motivation

Required section. Ground the problem setting, key inputs, outputs, and constraints clearly so any reader outside the session can follow end to end. When optimization is involved, define the primary metric with its exact unit and optimization direction (higher or lower is better), then explain why standard baselines stall. Define every abbreviation, internal module name, and mathematical symbol on first use, and use mechanism names rather than bare session node IDs as narrative subjects.

## Principles and Analysis

Optional: include when mathematical derivation, systems invariants, or bottleneck modeling adds real insight; skip cleanly otherwise. Open with a brief mental model before introducing equations, factor universal invariants away from single-host constants via explicit symbolic parameters, define every symbol and tensor shape in surrounding prose on first appearance, and cite numbered sources inline such as [1].

## Method and Implementation

Optional: include when concrete architecture, interfaces, or implementation details matter; skip cleanly otherwise. Explain module integration boundaries, interface contracts, and key design choices clearly. Keep text-only cards as a single `<topic>/<slug>.md` file (putting ordinary source or paper links in `## References`); upgrade to a folder card `<topic>/<slug>/<slug>.md` only when the card carries real reusable code, scripts, templates, configs, charts, or example subdirectories (`.py`, `.cu`, `.sh`, `.j2`, `.yaml`, `examples/...`), linking them via `./<file>` with Apache-2.0 SPDX headers on public source files and zero symlinks. Place private local companions for a public card under Git-ignored `local/knowledge/<pkg>/<topic>/<slug>/`.

## Experimental Setup

Optional: include when reporting empirical numbers; skip cleanly otherwise. Record the exact task objective, dataset or workload profile, problem scale, hardware and software versions, and comparison baseline [1, 2]. If a card summarizes an unbenchmarked external lead, state that plainly here.

## Results

Optional: include when quantitative comparisons exist; skip cleanly otherwise. Report objective quantitative deltas against strong baselines (distinguishing in-session measurements from upstream paper or benchmark numbers [1], with units and direction explicit) alongside memory, latency, or complexity overhead. State measurements factually without claiming an approach is "optimal" or has "hit the ceiling", and without padding boilerplate about remaining headroom.

## Applicability and Boundaries

Optional: include when operating conditions or transfer limits matter; skip cleanly otherwise. Explain the premises under which the mechanism holds, the hardware or workload parameters (such as wavefront width, compute units, cache size, or batch scale) that require recalibration on transfer, and the exact premises under which gains decay or invert so future work knows when re-testing is worthwhile. Keep counterexamples strictly scoped to their measured environment and configuration rather than over-generalizing one negative case into a blanket dismissal.

## Pitfalls and Troubleshooting

Optional: include when subtle implementation traps or diagnostic signals add real value; skip cleanly otherwise. Document concrete failure modes [2], observable symptoms, and verified fixes.

## Related Work

Optional: include when comparing alternatives or linking sibling cards; skip cleanly otherwise. Compare competing approaches [1, 2] and link sibling cards inside the same package via relative Markdown links (`../<other-topic>/<slug>.md` or `../../<other-topic>/<slug>/<slug>.md`).

## References

Optional: include when citing papers, specifications, or upstream repositories; skip cleanly otherwise.
- [1] Author Names, "Paper or Specification Title," Venue Year, Section 3.2, Equation 4, [arXiv:2401.00001](https://arxiv.org/abs/2401.00001).
- [2] Upstream Implementation (`compute_step` in `src/module.py`), [org/repo@abc1234 (src/module.py)](https://github.com/org/repo/blob/abc1234/src/module.py).
