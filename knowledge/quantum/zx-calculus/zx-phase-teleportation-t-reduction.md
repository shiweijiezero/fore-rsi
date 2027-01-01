<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Reduce Non-Clifford T-Count at Zero CNOT Inflation via ZX-Calculus Phase Teleportation

TL;DR: Simplifying a scratch ZX-diagram symbolically via local complementation, pivoting, and phase-gadget fusion while tracking each original $R_z(\alpha)$ gate's symbolic phase slot lets matched non-Clifford angles fuse directly back onto the original circuit, cutting $T$-count by 30% to 71% with strictly zero CNOT inflation.

## Background and Motivation

Non-Clifford $T$ and continuous $R_z(\alpha)$ gates dominate fault-tolerant compilation costs, yet Hadamard layers block purely phase-polynomial passes (`Tpar` [5], `TODD` [4]) from cancelling distant phases separated by basis changes. Full ZX-diagram simplification (`full_reduce`) eliminates non-Clifford spiders across Hadamards, but extracting the simplified graph back into a circuit often inflates CNOT count significantly [1].

Kissinger and van de Wetering's phase teleportation (`teleport_reduce` [1, 2]) keeps the global cross-Hadamard cancellation power of ZX-calculus while bypassing circuit extraction completely.

## Principles and Analysis

### Graph-Like ZX Reduction Rules

Convert the input circuit into a graph-like ZX-diagram of green $Z$-spiders $Z_m^k(\alpha) = |0\rangle^{\otimes k}\langle 0|^{\otimes m} + e^{i\alpha}|1\rangle^{\otimes k}\langle 1|^{\otimes m}$ linked strictly by Hadamard edges [1, 3]. Three rewrite rules eliminate interior Clifford spiders while exposing non-Clifford phase collisions across Hadamard walls:

1. Local complementation (`lcomp`): Deletes an interior proper Clifford spider $s$ ($\alpha_s = \pm\frac{\pi}{2}$) by toggling all edges inside its neighborhood $N(s)$ and adding $\mp\frac{\pi}{2}$ to every neighbor's phase.
2. Pauli pivoting (`pivot`): Deletes two connected interior Pauli spiders $u, w$ ($\alpha_u, \alpha_w \in \{0, \pi\}$) by toggling edges across their exclusive and shared neighbor partitions $(N_L, N_R, N_{LR})$ and updating neighbor phases accordingly.
3. Gadget pivoting and fusion: Converts non-Pauli spiders adjacent to interior Paulis into phase gadgets; whenever two phase gadgets share identical legs (representing identical Pauli-product exponentials across intervening Cliffords), their phases add directly [1, 3].

### Symbolic Phase-Slot Teleportation Back to the Original Circuit

Assign every non-Clifford gate $i \in \{1, \dots, M\}$ in the untouched input circuit $C$ a symbolic angle slot $\tau(i)$ and sign multiplier $m_i = +1$ inside the scratch ZX-diagram (note that pivoting can flip a spider's sign $m_i \mapsto -m_i$) [1, 2]. Whenever simplification merges two symbolic non-Clifford spiders carrying slots $(i, m_i)$ and $(j, m_j)$, teleport the angle directly onto slot $i$ in the master table:

$$
\tau'(i) = \big(\tau(i) + m_i m_j \tau(j)\big) \bmod 2\pi, \qquad \tau'(j) = 0
$$

Because every rule preserves the unitary semantics of the symbolic diagram for arbitrary values of $\tau$, substituting the updated master table $\tau'$ directly back into the original untouched circuit $C$ produces a strictly equivalent circuit (up to global phase) with zero new CNOTs, zero extra ancillae, and zero extraction overhead [1, 2]. Gates whose angle collapses to $0$ (or to a Clifford multiple of $\pi / 2$) disappear from the $T$-count immediately.

## Method and Implementation

1. Run `pyzx.simplify.teleport_reduce(circuit)` [2] (or Rust `quizx` [7] for circuits exceeding $5 \times 10^4$ spiders for 20x to 80x faster reduction) ahead of local commutation and Hadamard-free `TODD` passes.
2. Follow teleportation with a fast Clifford-peephole cleanup pass to remove newly exposed identity `RZ(0)` slots and cancelled CNOT pairs.
3. Partition circuits explicitly at any mid-circuit measurement, reset, or classically controlled gate (`HMR`), running phase teleportation strictly within pure unitary segments.

## Experimental Setup

Kissinger and van de Wetering [1] benchmarked phase teleportation across 36 ancilla-free Clifford+$T$ circuits spanning 5 to 191 qubits and 21 to 6,671 initial $T$ gates against `Tpar` [5], `TODD` [4], and Pauli-exponential optimization [6].

## Results

Phase teleportation reduced $T$-counts by 30% to 71% across macro-expanded arithmetic, Grover, QFT, and chemistry Trotter benchmarks (matching or beating `full_reduce` on $T$-count while adding strictly 0 CNOTs and running in milliseconds to seconds) [1]. Combining phase teleportation with `TODD` pushed ancilla-free $T$-counts even lower [1].

## Applicability and Boundaries

Use ZX phase teleportation as the default first-line non-Clifford optimizer for Clifford+$T$, Clifford+$R_z(\alpha)$, VQE, and QAOA circuits containing internal Hadamard layers.

Keep two boundaries in mind:

- Hadamard-free circuits with distinct parities: When a Hadamard-free block has no duplicate phase parities, pairwise gadget fusion achieves 0% reduction; follow up with third-order `TODD` destruction to harvest cubic Reed-Muller cancellations.
- Mid-circuit measurement barriers: Non-unitary measurements and classical feed-forward gates cannot be crossed by unitary ZX rewrites; optimize each unitary slice independently between measurement barriers.

## Pitfalls and Troubleshooting

### Losing Track of Sign Flips $m_i \in \{+1, -1\}$ During Pivoting

Pivoting across a $\pi$-phase Pauli spider negates attached phase-gadget signs. Teleporting $\tau(i) + \tau(j)$ without multiplying by $m_i m_j$ silently flips rotation signs and breaks unitary equivalence. Always track exact sign parity per symbolic phase slot [1, 2].

### Confusing `full_reduce` Extraction With `teleport_reduce`

Calling `full_reduce` + `extract_circuit` on a NISQ or CNOT-weighted target often doubles CNOT count even while cutting $T$ gates. Call `teleport_reduce` whenever preserving the input CNOT skeleton matters [1].

## Related Work

- Follow phase teleportation with cubic Hadamard-free reduction in [phase-polynomial-todd-third-order-t-reduction](../exact-and-equality-saturation/phase-polynomial-todd-third-order-t-reduction.md).
- When full ZX extraction is needed on Clifford-heavy blocks, minimize extracted CNOTs using [clifford-graph-state-extraction-and-cnot-parity-synthesis](clifford-graph-state-extraction-and-cnot-parity-synthesis.md).

## References

- [1] Aleks Kissinger and John van de Wetering, "Reducing the number of non-Clifford gates in quantum circuits," Physical Review A 102, 022406 (2020), Section 4 Algorithms ZX-simplify and Phase teleportation and Table 1 benchmark comparison. [arXiv:1903.10477](https://arxiv.org/abs/1903.10477); [DOI: 10.1103/PhysRevA.102.022406](https://doi.org/10.1103/PhysRevA.102.022406)
- [2] PyZX Phase Teleportation Driver (`teleport_reduce` and `Simplifier.fuse_phases`, lines 418-484). [Quantomatic/pyzx@ded8379b (pyzx/simplify.py)](https://github.com/Quantomatic/pyzx/blob/ded8379b/pyzx/simplify.py)
- [3] PyZX Clifford Elimination and Phase-Gadget Fusion Rules (`unsafe_lcomp`, interior/gadget/boundary pivot, and `match_phase_gadgets`). [lcomp_rule.py](https://github.com/Quantomatic/pyzx/blob/ded8379b/pyzx/rewrite_rules/lcomp_rule.py); [pivot_rule.py](https://github.com/Quantomatic/pyzx/blob/ded8379b/pyzx/rewrite_rules/pivot_rule.py); [merge_phase_gadget_rule.py](https://github.com/Quantomatic/pyzx/blob/ded8379b/pyzx/rewrite_rules/merge_phase_gadget_rule.py)
- [4] Luke E. Heyfron and Earl T. Campbell, "An efficient quantum compiler that reduces T count," Quantum Science and Technology 4, 015004 (2019), Section 3 TODD third-order symmetric tensor decomposition. [arXiv:1712.01557](https://arxiv.org/abs/1712.01557)
- [5] Matthew Amy, Dmitri Maslov, and Michele Mosca, "Polynomial-time T-depth optimization of Clifford+T circuits via matroid partitioning," IEEE Transactions on Computer-Aided Design of Integrated Circuits and Systems, Vol. 33, No. 10, pp. 1476-1489 (2014), Section III Tpar phase-polynomial partitioning. [arXiv:1303.2042](https://arxiv.org/abs/1303.2042)
- [6] Fang Zhang and Jianxin Chen, "Optimizing T gates in Clifford+T circuit as $\pi/4$ rotations around Paulis" (2019), Section 3 Pauli-exponential commutation across Clifford prefixes. [arXiv:1903.12456](https://arxiv.org/abs/1903.12456)
- [7] QuiZX Rust ZX-Calculus Simplifier and Conservative Gate Commutation Optimizer. [zxcalc/quizx@cf0e9a18 (quizx/src/simplify.rs)](https://github.com/zxcalc/quizx/blob/cf0e9a18/quizx/src/simplify.rs); [optimize_circuit.rs](https://github.com/zxcalc/quizx/blob/cf0e9a18/quizx/src/optimize_circuit.rs); [Quantinuum/tket@45f7d779 (GreedyPauliOptimisation.cpp)](https://github.com/Quantinuum/tket/blob/45f7d779/tket/src/Transformations/GreedyPauliOptimisation.cpp)
