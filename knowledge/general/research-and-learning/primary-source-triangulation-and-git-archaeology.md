<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Primary-Source Triangulation and Git Archaeology Separate Safeguards From Debt

TL;DR: Reading complete upstream implementations alongside `git log -S` and `git log -L` history reveals whether an unusual guard protects against a real production outage or is obsolete scaffolding left behind by an already-deleted code path.

## Background and Motivation

Paper abstracts, inline docstrings, and static snapshots routinely omit sign conventions, numerical epsilon guards, and the historical incident that motivated an unusual conditional. Deleting unfamiliar checks blindly reintroduces subtle production failures, while treating every legacy check as sacred preserves dead workarounds forever.

Raff's reproducibility audit of machine learning papers [3] showed that prose descriptions alone frequently omit implementation details essential for reproducing reported behavior, while software-archaeology research [1, 2, 4] demonstrates that commit history provides causal context missing from the current HEAD snapshot.

## Principles and Analysis

Combine two primary-evidence lenses before refactoring or re-implementing a non-trivial mechanism:

1. Cross-source triangulation: Compare at least two primary artifacts whenever implementing a mathematical or systems algorithm (for example, the original paper's theorem plus a battle-tested upstream implementation such as Qiskit or PyZX [6]). Discrepancies in matrix ordering, normalization constants, or degenerate edge-case handling surface immediately when equations are checked line by line against real code.
2. Git pickaxe and line-history archaeology: Use `git log -S <symbol>` (changes adding or removing a token), `git log -L <start>,<end>:<file>` (full evolution of a function), and `git blame -C -C` (tracking code moved across files) [5] to locate the exact commit and PR rationale that introduced a guard. Classify the guard into one of two buckets:
    - Physical safeguard: Prevents a real race, crash, or numerical edge case whose underlying mechanism still exists; preserve it cleanly when refactoring.
    - Obsolete debt: Worked around a bug, version quirk, or sibling module that has since been removed; delete it in one cut rather than wrapping it.

## Method and Implementation

Run targeted Git archaeology before touching unfamiliar defensive code:

```bash
git log -S "guard_symbol" --oneline -n 10
git log -L 40,90:path/to/module.py --stat
git blame -C -C -L 40,90 path/to/module.py
```

Pair the history trace with a complete module read and `rg` consumer search across the repository so you see every caller and downstream invariant before deciding whether to simplify or delete.

## Experimental Setup

Raff [3] attempted independent re-implementation of 255 machine learning papers strictly from published text without author code. Bird et al. [1] and Spinellis [4] analyzed Git mining workflows and pitfalls (such as history rewrites, squashed commits, and file renames) across large software repositories.

## Results

Raff [3] found that roughly 37% of papers could not be independently reproduced from text alone, with missing implementation details and silent hyperparameter choices accounting for a large share of failures. Consulting primary upstream code and commit history closes those specification gaps before implementation begins [1, 2, 6].

## Applicability and Boundaries

Use primary-source triangulation and Git archaeology before refactoring mature systems code, deleting mysterious edge-case checks, or porting algorithms from academic papers.

Remember two limits of Git history [1]:

- Squashed mega-commits and re-imported repositories obscure fine-grained intent; when `git log` collapses into one commit, rely on issue trackers, upstream tests, and controlled falsification experiments instead.
- Shallow clones (`--depth 1`) hide commit history entirely; unshallow or query upstream commit logs when investigating historical guards.

## Pitfalls and Troubleshooting

### Trusting `git blame` Without `-C -C` After Refactors

Plain `git blame` attributes every line to the most recent formatting or file-move commit rather than the commit that authored the logic. Pass `-w -C -C` (or use `git log -S` / `git log -G`) to trace past reformatting and file splits.

### Copying Paper Equations Without Checking Matrix Order or Sign Conventions

Papers and codebases frequently disagree on row-major vs column-major conventions, left-to-right circuit order vs right-to-left matrix order, or log base ($e$ vs $2$). Verify every convention with an explicit small numerical example before scaling up.

## Related Work

- Pair historical triage with clean module simplification in [single-owner-deep-modules](../architecture-and-code/single-owner-deep-modules.md).
- Test whether an old guard's premise still holds using [conditional-priors-and-falsification-probes](conditional-priors-and-falsification-probes.md).

## References

- [1] Christian Bird, Peter C. Rigby, Earl T. Barr, David J. Hamilton, Daniel M. German, and Premkumar Devanbu, "The Promises and Perils of Mining Git," Proceedings of IEEE MSR, pp. 1-10 (2009). [DOI: 10.1109/MSR.2009.5069475](https://doi.org/10.1109/MSR.2009.5069475)
- [2] Andreas Zeller, "Why Programs Fail: A Guide to Systematic Debugging," 2nd ed., Morgan Kaufmann (2009), Chapters 5 and 14 on delta debugging across revisions. [whyprogramsfail.com](https://www.whyprogramsfail.com/)
- [3] Edward Raff, "A Step Toward Quantifying Independently Reproducible Machine Learning Research," Advances in Neural Information Processing Systems 32 (NeurIPS 2019). [arXiv:1909.06674](https://arxiv.org/abs/1909.06674)
- [4] Diomidis Spinellis, "Git," IEEE Software, Vol. 29, No. 3, pp. 100-101 (2012), repository history mining practices. [DOI: 10.1109/MS.2012.61](https://doi.org/10.1109/MS.2012.61)
- [5] Git Official Reference Manual, pickaxe history search (`git log -S` and `-L`) and copy-or-move blame tracking. [git-scm.com/docs/git-log](https://git-scm.com/docs/git-log); [git-scm.com/docs/git-blame](https://git-scm.com/docs/git-blame)
- [6] Farrokh Vatan and Colin Williams, "Optimal Quantum Circuits for General Two-Qubit Gates," Physical Review A 69, 032315 (2004) [arXiv:quant-ph/0308006](https://arxiv.org/abs/quant-ph/0308006); [Qiskit/qiskit@941bd1a3 (two_qubit_decompose.py)](https://github.com/Qiskit/qiskit/blob/941bd1a3/qiskit/synthesis/two_qubit/two_qubit_decompose.py); [Quantomatic/pyzx@ded8379b (pyzx/simplify.py)](https://github.com/Quantomatic/pyzx/blob/ded8379b/pyzx/simplify.py)
