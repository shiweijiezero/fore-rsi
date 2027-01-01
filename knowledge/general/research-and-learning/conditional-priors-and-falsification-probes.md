<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Treat External Papers, Comments, and Cards as Conditional Priors Tested by Fast Probes

TL;DR: Deflating external speedup claims by local baseline strength and accounting for integration tax inside the Amdahl runtime denominator prevents wasted work on weak-baseline illusions while keeping previously failed ideas open for re-testing when premises change.

## Background and Motivation

Engineering teams lose days to two symmetric errors. First, treating published speedups or repository comments as unconditional truths leads to investing hours integrating a method whose claimed 45% gain was measured against an untuned baseline [3] or vanishes under integration overhead. Second, treating a past negative experiment as a permanent ban prevents revisiting a high-ceiling technique after a refactor removes the original bottleneck or hardware changes shift the crossover.

Platt's strong inference [1], Ioannidis's analysis of selection bias [2], and Box's iterative model criticism [5] establish a disciplined middle ground: treat every prior claim as a conditioned hypothesis and design the fastest falsification probe that can settle its decisive premise.

## Principles and Analysis

### Baseline Deflation and Exact Amdahl Breakeven With Integration Tax

Suppose an external source claims a local speedup factor $s_{\text{paper}} > 1$ on a sub-component relative to its baseline $B_{\text{paper}}$, while your current frontier baseline $B_{\text{frontier}}$ is already faster on that sub-component by a factor:

$$
g_{\text{base}} = \frac{T_{\text{sub}}(B_{\text{paper}})}{T_{\text{sub}}(B_{\text{frontier}})}
$$

The transferable local speedup over $B_{\text{frontier}}$ is $s_{\text{eff}} = s_{\text{paper}} / g_{\text{base}}$. Let $f_{\text{sink}} \in (0, 1]$ be the target sub-component's exclusive share of end-to-end wall time on $B_{\text{frontier}}$, and let $c_{\text{tax}} \ge 0$ be the fractional wall-clock integration overhead (such as layout transposes, extra synchronization, or cache contention) added by the new mechanism relative to $T_{\text{old}}$. The new end-to-end runtime ratio is:

$$
\frac{T_{\text{new}}}{T_{\text{old}}} = (1 - f_{\text{sink}}) + \frac{f_{\text{sink}}}{s_{\text{eff}}} + c_{\text{tax}}
$$

Therefore, the net relative throughput gain $\Delta G_{\text{net}} = T_{\text{old}} / T_{\text{new}} - 1$ is:

$$
\Delta G_{\text{net}} = \frac{1}{(1 - f_{\text{sink}}) + f_{\text{sink}} \cdot \frac{g_{\text{base}}}{s_{\text{paper}}} + c_{\text{tax}}} - 1
$$

Notice that $c_{\text{tax}}$ belongs inside the runtime denominator, not subtracted outside it. Net end-to-end gain is positive ($\Delta G_{\text{net}} > 0$) if and only if:

$$
f_{\text{sink}}\!\left(1 - \frac{g_{\text{base}}}{s_{\text{paper}}}\right) > c_{\text{tax}}
$$

Two sharp boundaries follow immediately:

- Even with infinite local speedup ($s_{\text{eff}} \to \infty$), net gain is impossible whenever $f_{\text{sink}} \le c_{\text{tax}}$.
- For finite $s_{\text{eff}} > 1$, the sub-component must exceed $f_{\text{sink}} > c_{\text{tax}} / (1 - 1 / s_{\text{eff}})$, and equivalently $s_{\text{eff}} > f_{\text{sink}} / (f_{\text{sink}} - c_{\text{tax}})$.

### Premise-Scoped Dead Ends

A negative result falsifies a mechanism only under the tested premises (hardware SKU, batch regime, baseline architecture, and implementation quality). Separate physical refutations (violating a Roofline or memory-bandwidth bound) from shell-scoped regressions (coupling friction inside a legacy wrapper) so a clean rewrite or regime shift triggers a fresh probe rather than repeating an obsolete ban.

## Method and Implementation

Before committing full engineering time to an external technique:

1. Measure $f_{\text{sink}}$ and the paired measurement noise floor $\epsilon_{\text{noise}}$ on the live frontier baseline.
2. Inspect the source paper's baseline setup and upstream code to estimate $g_{\text{base}}$ and $c_{\text{tax}}$. Drop the idea immediately if $f_{\text{sink}}(1 - g_{\text{base}} / s_{\text{paper}}) \le c_{\text{tax}} + \epsilon_{\text{noise}}$.
3. Run a minimal real-data falsification probe targeting the single riskiest assumption (kernel throughput at actual production tensor shapes, numerical parity, or memory footprint) before wiring full integration.
4. Record explicit crossover conditions for both wins and losses so future teams know exactly when to re-test.

## Experimental Setup

Armstrong et al. [3] audited a decade of published ad-hoc information retrieval papers on TREC benchmarks against strong tuned baselines. Kissinger and van de Wetering [4] re-verified published quantum $T$-count claims directly against primary circuit outputs and discovered misreported baselines.

## Results

Armstrong et al. [3] showed that dozens of peer-reviewed papers claiming statistically significant improvements over weak baselines scored below properly tuned standard BM25 baselines ($g_{\text{base}} > s_{\text{paper}}$). Similarly, direct primary verification in quantum circuit optimization exposed overstated prior claims before downstream compilers inherited false targets [4].

## Applicability and Boundaries

Use baseline-deflated Amdahl screening and fast falsification probes across kernel optimization, algorithmic research, systems refactoring, and model training.

Keep one boundary in mind: do not abort a higher-ceiling paradigm early just because its unoptimized first prototype carries a temporary implementation tax; distinguish irreducible physical tax (extra HBM round-trips or network barriers) from removable prototype overhead.

## Pitfalls and Troubleshooting

### Subtracting Integration Tax Outside the Amdahl Denominator

Writing $(1 / ((1 - f) + f / s) - 1) - c_{\text{tax}}$ overstates net gain whenever $f$ and $c_{\text{tax}}$ are moderate. For example, at $f = 0.5$, $s_{\text{eff}} = 2$, and $c_{\text{tax}} = 0.30$, true runtime rises to $0.5 + 0.25 + 0.30 = 1.05$ (a 4.8% slowdown), whereas subtracting $0.30$ outside produces a fake $+3.3\%$ speedup. Always add $c_{\text{tax}}$ into the normalized runtime denominator.

### Benchmarking Against an Outdated Ancestor Instead of the Frontier

Reporting a 30% gain over an initial unoptimized baseline when the current frontier already sits at 29.8% hides a 0.2% noise-band stall. Always compute $g_{\text{base}}$ and net delta against the strongest active parent.

### Running Syntax Smoke Tests Instead of Capacity Probes

A probe that imports a library or runs on a tiny toy array tests syntax without testing whether the mechanism clears $g_{\text{base}}$ and $c_{\text{tax}}$. Feed real production shapes and workloads into the probe.

## Related Work

- Measure true exclusive critical-path share $f_{\text{sink}}$ using [roofline-and-amdahl-bottleneck-decomposition](roofline-and-amdahl-bottleneck-decomposition.md).
- Verify upstream baseline claims directly via [primary-source-triangulation-and-git-archaeology](primary-source-triangulation-and-git-archaeology.md) and update disproved beliefs using [atomic-knowledge-synthesis-and-dependency-aware-belief-revision](atomic-knowledge-synthesis-and-dependency-aware-belief-revision.md).

## References

- [1] John R. Platt, "Strong Inference," Science, Vol. 146, No. 3642, pp. 347-353 (1964), Steps 1-4 on alternative hypothesis exclusion. [DOI: 10.1126/science.146.3642.347](https://doi.org/10.1126/science.146.3642.347)
- [2] John P. A. Ioannidis, "Why Most Published Research Findings Are False," PLoS Medicine, Vol. 2, No. 8, e124 (2005), Tables 1-2 deriving positive predictive value under pre-study odds $R$ and selection bias $u$. [DOI: 10.1371/journal.pmed.0020124](https://doi.org/10.1371/journal.pmed.0020124)
- [3] Timothy G. Armstrong, Alistair Moffat, William Webber, and Justin Zobel, "Improvements That Don't Add Up: Ad-Hoc Retrieval Results Since 1998," Proceedings of ACM CIKM, pp. 601-610 (2009), Figures 1-4 longitudinal baseline study. [DOI: 10.1145/1645953.1646031](https://doi.org/10.1145/1645953.1646031)
- [4] Aleks Kissinger and John van de Wetering, "Reducing the number of non-Clifford gates in quantum circuits," Physical Review A 102, 022406 (2020), Table 1 footnote falsifying the 235 T-count claim on the 26-qubit modular adder. [arXiv:1903.10477](https://arxiv.org/abs/1903.10477); [Quantomatic/pyzx@ded8379b (pyzx/simplify.py)](https://github.com/Quantomatic/pyzx/blob/ded8379b/pyzx/simplify.py)
- [5] George E. P. Box, "Science and Statistics," Journal of the American Statistical Association, Vol. 71, No. 356, pp. 791-799 (1976), Section 2 on iterative model criticism. [DOI: 10.1080/01621459.1976.10480949](https://doi.org/10.1080/01621459.1976.10480949)
