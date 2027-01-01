<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Pauli-Axis Commutation DAGs Cancel Non-Adjacent CNOTs and Expose Two-Qubit KAK Superblocks

TL;DR: Tagging each gate-wire incidence by its local Pauli diagonalization axis ($Z$, $X$, or barrier $\perp$) lets linear-time sweeps cancel non-adjacent inverse gates across commuting intermediates and collect maximal two-qubit superblocks for optimal 0-to-3-CNOT Cartan KAK resynthesis.

## Background and Motivation

Adjacent peephole passes miss inverse gate cancellations and mergeable rotations whenever commuting gates sit in between on shared qubits. Computing exact matrix commutators between all gate pairs is too slow on large circuits, yet a simple local Pauli-axis algebra captures nearly all practical commutation opportunities in $O(N)$ time [1, 2, 3].

Combining fixed-point Pauli commutation cancellation with maximal two-qubit block consolidation (`CommutationAnalysis`, `CommutativeInverseCancellation`, and `ConsolidateBlocks` in Qiskit [3], `commute_through_multis` in TKET [4], and Nam et al.'s NRSCM compiler [1]) forms the backbone of modern quantum circuit optimization loops.

## Principles and Analysis

### Wire-Local Pauli Commutation Algebra

Two gates $G_1$ and $G_2$ commute ($G_1 G_2 = G_2 G_1$) whenever, on every wire $q$ in their shared support $\mathrm{supp}(G_1) \cap \mathrm{supp}(G_2)$, both induce operators diagonal in the same single-qubit Pauli basis. Assign each incidence $(G, q)$ a local axis tag $\tau(G, q) \in \{Z, X, \perp\}$:

| Gate Operation | Wire Incidence | Axis Tag $\tau(G, q)$ | Basis Property |
| --- | --- | --- | --- |
| `RZ(theta)`, `S`, `T`, `Z` | Target wire $q$ | $Z$ | Diagonal in $\{|0\rangle, |1\rangle\}$ |
| `RX(theta)`, `SX`, `X` | Target wire $q$ | $X$ | Diagonal in $\{|+\rangle, |-\rangle\}$ |
| `CNOT(c, t)` | Control wire $c$ | $Z$ | Diagonal on control wire |
| `CNOT(c, t)` | Target wire $t$ | $X$ | Bit-flip $X_t$ commutes with $R_x$ and $X$ |
| `CZ(a, b)`, `RZZ(theta)` | Both wires $a, b$ | $Z$ | Purely diagonal in $Z \otimes Z$ |
| `H`, `RY(theta)` ($\theta \notin 2\pi\mathbb{Z}$) | Target wire $q$ | $\perp$ | Mixes $X$ and $Z$; barrier |

Sufficient pairwise commutation holds whenever $\forall q \in \mathrm{supp}(G_1) \cap \mathrm{supp}(G_2),\; \tau(G_1, q) = \tau(G_2, q) \ne \perp$. Thus $\mathrm{CNOT}(0, 1)$ and $\mathrm{CNOT}(0, 2)$ commute (both $Z$ on wire 0), $\mathrm{CNOT}(0, 2)$ and $\mathrm{CNOT}(1, 2)$ commute (both $X$ on wire 2), while $\mathrm{CNOT}(0, 1)$ ($\tau(1) = X$) and $\mathrm{CNOT}(1, 2)$ ($\tau(1) = Z$) do not commute and stay strictly ordered.

### Fixed-Point Commuting Epochs and Two-Qubit Consolidation

Tracking one open commuting epoch per wire cancels non-adjacent twin gates in linear time:

1. Single-qubit $R_a(\theta)$ ($a \in \{Z, X\}$) folds directly into any open $R_a(\phi)$ in wire $q$'s active $a$-epoch ($\phi \leftarrow (\phi + \theta) \bmod 4\pi$, deleting the gate when $|\phi| < \epsilon$).
2. Two-qubit $\mathrm{CNOT}(c, t)$ checks whether an earlier live $\mathrm{CNOT}(c, t)$ sits in both wire $c$'s active $Z$-epoch and wire $t$'s active $X$-epoch with no non-commuting intervening gate on $\{c, t\}$; if so, both annihilate via $\mathrm{CNOT}_{c, t}^2 = I_4$.
3. Removing a cancelled CNOT can merge previously separated epochs across an earlier barrier, so repeating the linear sweep to a fixed point (typically 2 to 3 passes) cascades additional cancellations [1, 3].
4. Afterwards, `ConsolidateBlocks` [3] greedily groups connected two-qubit regions on wire pairs $\{q_a, q_b\}$ and contracts any block containing $\ge 2$ CNOTs into a $4 \times 4$ unitary resynthesized by exact Cartan KAK decomposition (`0` to `3` CNOTs).

## Method and Implementation

1. Run Pauli-axis commuting cancellation to a fixed point before collecting two-qubit superblocks so trivial inverse CNOT pairs disappear before KAK synthesis.
2. When collecting a $\{q_a, q_b\}$ superblock, commute single-axis gates touching an outside wire $q_c$ past the block boundary whenever $\tau$ matches so disjoint two-qubit chains merge into larger KAK blocks [3].
3. Guard every KAK block replacement with `new_cnot_count <= old_cnot_count` (or strict improvement on weighted gate cost) so already-minimal single-CNOT blocks are not expanded into extra single-qubit gates.

## Experimental Setup

Nam et al. [1] benchmarked alternating commutation cancellation and block merging (`NRSCM`) across arithmetic and chemistry circuits. Qiskit's `-O2` and `-O3` pipelines [3] and TKET [4] deploy the same alternating commutation-DAG and two-qubit KAK consolidation loop across standard hardware benchmarks.

## Results

Alternating Pauli-axis commutation sweeps with two-qubit KAK superblock resynthesis routinely eliminate 15% to 40% of redundant CNOTs and single-qubit rotations in linear-to-near-linear compile time, especially right after topology `SWAP` routing inserts alternating CNOT chains [1, 3, 4].

## Applicability and Boundaries

Run Pauli commutation cancellation and two-qubit KAK consolidation both before and immediately after qubit routing (`SABRE`) on all NISQ and fault-tolerant circuits.

Keep two boundaries in mind:

- Cross-basis non-commuting traps: Pauli-axis commutation alone cannot cross a Hadamard barrier (`H CNOT H`); combine with e-graph saturation or ZX phase teleportation when Hadamard conjugations hide cancellations.
- Preserving hardware coupling constraints post-routing: Running two-qubit KAK resynthesis on a pair `{q_a, q_b}` after routing is safe because every gate inside the block acts solely on that physical edge; never commute gates across non-adjacent physical wires after routing.

## Pitfalls and Troubleshooting

### Treating Two-Qubit Gates as Commuting Because One Wire Matches

Checking only wire 0 when comparing $\mathrm{CNOT}(0, 1)$ and $\mathrm{CNOT}(1, 0)$ (or a `CZ` followed by a `CNOT`) misses the mismatched axis on wire 1 and silently corrupts the unitary. Every wire in $\mathrm{supp}(G_1) \cap \mathrm{supp}(G_2)$ must match with $\tau \ne \perp$.

### Dropping Global Phase or Using Truncated KAK Base Cases

When consolidating a two-qubit block, ensure the KAK resynthesizer handles all four exact Weyl strata (`0, 1, 2, 3` CNOTs); a 3-CNOT-only template inflates 1-CNOT and 2-CNOT blocks instead of compressing them.

## Related Work

- Delegate collected two-qubit superblocks directly to [kak-su4-optimal-cnot-decomposition](../unitary-synthesis/kak-su4-optimal-cnot-decomposition/kak-su4-optimal-cnot-decomposition.md).
- Run commutation cleanup right after routing with [sabre-bidirectional-swap-routing](sabre-bidirectional-swap-routing.md), and bridge Hadamard barriers with [egraph-equality-saturation-peephole-optimization](../exact-and-equality-saturation/egraph-equality-saturation-peephole-optimization.md).

## References

- [1] Yunseong Nam, Neil J. Ross, Yuan Su, Andrew M. Childs, and Dmitri Maslov, "Automated optimization of large quantum circuits with continuous parameters," npj Quantum Information 4, 23 (2018), Routines 1-4 alternating commutation and two-qubit block merging. [arXiv:1710.07345](https://arxiv.org/abs/1710.07345); [DOI: 10.1038/s41534-018-0072-4](https://doi.org/10.1038/s41534-018-0072-4)
- [2] Raban Iten, Raymond Moyard, Tony Metger, David Sutter, and Stefan Woerner, "Exact and practical pattern matching for quantum circuit optimization," ACM Transactions on Quantum Computing, Vol. 3, No. 1, pp. 1-41 (2022), Section 3 commutation DAG formalism. [arXiv:1909.05270](https://arxiv.org/abs/1909.05270)
- [3] Qiskit Commutation Analysis, Non-Adjacent Inverse Cancellation, and Two-Qubit Block Consolidation Passes. [Qiskit/qiskit@941bd1a3 (commutation_analysis.py)](https://github.com/Qiskit/qiskit/blob/941bd1a3/qiskit/transpiler/passes/optimization/commutation_analysis.py); [commutative_inverse_cancellation.py](https://github.com/Qiskit/qiskit/blob/941bd1a3/qiskit/transpiler/passes/optimization/commutative_inverse_cancellation.py); [consolidate_blocks.py](https://github.com/Qiskit/qiskit/blob/941bd1a3/qiskit/transpiler/passes/optimization/consolidate_blocks.py)
- [4] Quantinuum TKET Multi-Qubit Commutation and Peephole Squash (`BasicOptimisation.cpp` and `RedundancyRemoval.cpp`). [Quantinuum/tket@45f7d779 (BasicOptimisation.cpp)](https://github.com/Quantinuum/tket/blob/45f7d779/tket/src/Transformations/BasicOptimisation.cpp); [zxcalc/quizx@cf0e9a18 (optimize_circuit.rs)](https://github.com/zxcalc/quizx/blob/cf0e9a18/quizx/src/optimize_circuit.rs)
