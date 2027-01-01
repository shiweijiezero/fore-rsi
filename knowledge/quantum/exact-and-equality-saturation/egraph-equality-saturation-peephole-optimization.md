<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Equality Saturation Over Circuit E-Graphs Escapes Peephole Phase-Ordering Local Minima

TL;DR: Representing quantum subcircuits in an equality graph (`e-graph`) lets algebraic rewrites apply non-destructively across neutral or temporarily gate-inflating bridges (such as Hadamard CNOT flips and three-wire CNOT commutators) before extracting the lowest-cost equivalent circuit.

## Background and Motivation

Greedy peephole compilers apply rewrite rules destructively one by one. Whenever reaching a smaller circuit requires first applying a gate-count-neutral rule or temporarily expanding 2 CNOTs to 3 CNOTs (for example, commuting past a Hadamard-conjugated CNOT or unlocking a three-wire cancellation), greedy passes stall in local minima.

Equality saturation (`egg` [1]) and verified quantum circuit superoptimizers (`Quartz` [2], `QUESO` [3]) solve phase ordering by storing all reachable equivalent subcircuits compactly in one e-graph and extracting the global minimum over the explored equivalence classes.

## Principles and Analysis

### Non-Destructive E-Graph Rewriting and Deferred Congruence

An e-graph partitions circuit terms into equivalence classes (e-classes) of e-nodes linked by union-find congruence closure [1]. Applying a verified rewrite rule $L \leftrightarrow R$ adds $R$ to the e-class of $L$ without deleting $L$, allowing later rules to match any combination of old and new subterms simultaneously. Deferred rebuilding (`EGraph::rebuild` [1]) batches congruence maintenance once per saturation iteration.

A small verified rule set over `{I, H, X, Z, S, T, CNOT}` illustrates how non-greedy bridges unlock cancellations (written in left-to-right circuit execution order):

- Self-inverse and phase merging: $H_q H_q \to I$, $\mathrm{CNOT}_{c,t}\,\mathrm{CNOT}_{c,t} \to I$, $T_q T_q \to S_q$, $S_q S_q \to Z_q$, $Z_q Z_q \to I$.
- Hadamard basis flip: $(H_c \otimes H_t)\,\mathrm{CNOT}_{c,t}\,(H_c \otimes H_t) \leftrightarrow \mathrm{CNOT}_{t,c}$, $H_q Z_q H_q \leftrightarrow X_q$.
- Three-wire CNOT commutator: $\mathrm{CNOT}_{a,b}\,\mathrm{CNOT}_{b,c} \leftrightarrow \mathrm{CNOT}_{b,c}\,\mathrm{CNOT}_{a,c}\,\mathrm{CNOT}_{a,b}$. Checking left-to-right on $|x_a, x_b, x_c\rangle$: both sides map to $|x_a, x_b \oplus x_a, x_c \oplus x_b \oplus x_a\rangle$. Expanding 2 CNOTs into 3 lets $\mathrm{CNOT}_{a,b}$ cancel a downstream twin, collapsing $\mathrm{CNOT}_{a,b}\,\mathrm{CNOT}_{b,c}\,\mathrm{CNOT}_{a,b}$ down to $\mathrm{CNOT}_{b,c}\,\mathrm{CNOT}_{a,c}$.

### Cycle-Safe Cost Extraction

Because symmetric identities (`A <-> Seq(A, I)` and associativity) create cycles inside e-classes, naive top-down memoized extraction recurses infinitely. Bottom-up Bellman-Ford / Dijkstra fixed-point relaxation assigns additive weights $w(f) \ge 0$ (for example, weighting CNOT and $T$ above single-qubit Cliffords) and updates an e-class cost only on strict improvement ($> 10^{-12}$ margin), guaranteeing finite termination and an acyclic extracted circuit [1].

## Method and Implementation

1. Run linear-time global passes first (ZX phase teleportation and Pauli commutation cancellation) so e-graph search spends its node budget only on irreducible local windows of 15 to 80 gates.
2. Canonicalize rational phase angles as exact `Fraction(p, q)` modulo 2 inside e-node hashcons keys so IEEE-754 rounding drift never splits equivalent rotations into separate e-classes.
3. Bound saturation iterations and e-node count explicitly (e.g., 5,000 to 50,000 e-nodes per window), and verify every newly synthesized rewrite rule set via SMT or decision-diagram equivalence checking (`MQT QCEC` [4]) before deploying it in production (`Quartz` [2]).

## Experimental Setup

Willsey et al. [1] evaluated deferred congruence rebuilding in `egg`. Xu et al. (`Quartz` [2]) evaluated SMT-verified e-graph/equivalence-class superoptimization across 26 benchmark circuits on IBM, Rigetti, and Nam gate sets against Qiskit, PyZX, Nam's NRSCM, and TKET.

## Results

`Quartz` reduced gate counts by up to 28% to 35% beyond standard greedy peephole passes on IBM and Rigetti native gate sets by automatically discovering multi-step cross-basis identities and temporarily gate-inflating bridges [2].

## Applicability and Boundaries

Apply e-graph equality saturation to bounded local circuit windows (15 to 80 gates) or custom hardware native gate sets (`{RZ, SX, X, CX}`, `{RXX, RY, RZ}`) where algebraic phase-ordering traps defeat greedy peephole rules.

Respect two scaling limits:

- E-graph blowup on whole circuits: Applying associative monoid rules globally across a 10,000-gate circuit explodes e-node counts exponentially; always slice circuits into sliding windows or combine with linear global passes.
- Continuous 2-qubit synthesis: For arbitrary continuous 2-qubit blocks, analytical Cartan KAK decomposition finds the exact 0–3 CNOT optimum in under 0.1 ms; do not waste e-graph search on unstructured 2-qubit unitaries.

## Pitfalls and Troubleshooting

### Hashing Raw IEEE-754 Floating-Point Angles

Storing raw floats in e-node payloads causes `0.1 + 0.2` and `0.3` to hash into distinct e-classes, silently preventing phase cancellations. Represent discrete/rational angles as exact reduced fractions modulo $2\pi$ (or quantized fixed-point integers).

### Infinite Loops During Extraction Over Zero-Cost Identity Cycles

When identity rules ($A \leftrightarrow \mathrm{Seq}(A, I)$ with $w(\mathrm{Seq}) = w(I) = 0$) exist in the e-graph, top-down extraction without visited-cost strict improvement loops forever. Always extract bottom-up with strict cost improvement thresholds [1].

## Related Work

- Run global linear passes before e-graph windows using [zx-phase-teleportation-t-reduction](../zx-calculus/zx-phase-teleportation-t-reduction.md) and [commutation-dag-cnot-cancellation-and-two-qubit-resynthesis](../qubit-routing/commutation-dag-cnot-cancellation-and-two-qubit-resynthesis.md).
- Delegate dense 2-qubit continuous blocks directly to [kak-su4-optimal-cnot-decomposition](../unitary-synthesis/kak-su4-optimal-cnot-decomposition/kak-su4-optimal-cnot-decomposition.md).

## References

- [1] Max Willsey, Chandrakana Nandi, Yisu Remy Wang, Oliver Flatt, Zachary Tatlock, and Pavel Panchekha, "egg: Fast and Extensible Equality Saturation," Proceedings of the ACM on Programming Languages, Vol. 5, No. POPL, Article 23 (2021), Section 2 deferred congruence rebuilding and Section 4 e-class analyses. [arXiv:2004.03082](https://arxiv.org/abs/2004.03082); [egraphs-good/egg@f42b74f4](https://github.com/egraphs-good/egg/tree/f42b74f4)
- [2] Mingkuan Xu, Zikun Li, Oded Padon, Sina Lin, Jessica Pointing, Auguste Hirth, Henry Ma, Jens Palsberg, Alex Aiken, Umut A. Acar, and Zhihao Jia, "Quartz: Superoptimization of Quantum Circuits," Proceedings of ACM PLDI, pp. 625-640 (2022), Section 4 ECC rule synthesis and Section 6 Figures 7-8 and Table 2 benchmarks. [arXiv:2204.09033](https://arxiv.org/abs/2204.09033); [quantum-compiler/quartz@f2a5b6bc](https://github.com/quantum-compiler/quartz/tree/f2a5b6bc)
- [3] Amanda Xu, Abtin Molavi, Lauren Pick, Swamit Tannu, and Aws Albarghouthi, "Synthesizing Quantum-Circuit Optimizers," Proceedings of ACM PLDI (2023), QUESO symbolic parameterized rule synthesis. [arXiv:2211.09691](https://arxiv.org/abs/2211.09691)
- [4] Lukas Burgholzer and Robert Wille, "Advanced Equivalence Checking for Quantum Circuits," IEEE Transactions on Computer-Aided Design of Integrated Circuits and Systems, Vol. 40, No. 9, pp. 1810-1824 (2021), decision-diagram equivalence checking. [arXiv:2004.08420](https://arxiv.org/abs/2004.08420); [cda-tum/mqt-qcec@1d45b2b8](https://github.com/cda-tum/mqt-qcec/tree/1d45b2b8)
