<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Phase-Polynomial Parity Factorization and Third-Order Reed-Muller Destruction Reduce T-Count

TL;DR: Representing Hadamard-free `{CNOT, CZ, S, T}` subcircuits as $\mathbb{Z}_8$ phase polynomials and applying Third-Order Duplicate and Destroy (`TODD`) reduces non-Clifford $T$-count beyond pairwise ZX fusion by exploiting 15-term punctured Reed-Muller Clifford identities.

## Background and Motivation

In fault-tolerant surface-code execution, magic-state distillation makes non-Clifford $T$ gates orders of magnitude more expensive in spacetime volume than Clifford gates (`CNOT`, `H`, `S`). Pairwise phase cancellation and ZX phase teleportation [5] merge matching single-parity rotations, yet miss multi-term cubic identities where 7 or 15 distinct odd-weight parities sum to a pure Clifford operation modulo 8.

Amy and Mosca [2] proved that optimal $T$-count minimization on Hadamard-free `{CNOT, T}` circuits is equivalent to minimum-distance decoding of the punctured Reed-Muller code $\mathcal{RM}(n - 4, n)^*$, and Heyfron and Campbell (`TODD` [1]) provided a practical polynomial-time symmetric 3-tensor destructor that reaches near-optimal $T$-counts on reversible arithmetic blocks.

## Principles and Analysis

### Phase-Polynomial Representation Over $\mathbb{Z}_8$

Any Hadamard-free `{CNOT, S, T}` circuit on $n$ qubits implements a unitary action on computational basis states $|x\rangle$ ($x \in \mathbb{F}_2^n$):

$$
|x\rangle \mapsto e^{i \frac{\pi}{4} f(x)} |A x\rangle, \qquad f(x) = \sum_{p \in \mathbb{F}_2^n \setminus \{0\}} w_p \,(p^\top x \bmod 2) \pmod 8
$$

where $A \in GL(n, \mathbb{F}_2)$ is the invertible output parity matrix and $w_p \in \mathbb{Z}_8$ counts odd/even multiples of $\pi / 4$ on linear parity $p$. Expanding binary XOR into integer arithmetic yields a degree-3 multilinear polynomial modulo 8:

$$
(a \oplus b) = a + b - 2 a b, \qquad (a \oplus b \oplus c) = a + b + c - 2(a b + a c + b c) + 4 a b c
$$

Because degree-1 and degree-2 terms modulo 8 correspond solely to Clifford gates ($S$, $Z$, `CZ`), two phase polynomials differ by a pure Clifford circuit if and only if their degree-3 symmetric signature tensors $S_{i, j, k} = \sum_{p \mid w_p \text{ odd}} p_i p_j p_k \pmod 2$ are identical [1, 2].

### TODD Third-Order Destruction and GraySynth Re-Synthesis

Every nonzero vector in the nullspace of the odd-parity signature tensor corresponds to a 15-term $\mathcal{RM}(n - 4, n)^*$ Clifford congruence (for example, the 4-qubit identity collapsing 8 $T$-gates into 7 $T$-gates plus Cliffords, or 15 $T$-gates into pure Cliffords). `TODD` [1, 4] iteratively searches for pairs of odd-weight parities and nullspace shift vectors $z$ that collapse two or more odd weights into even (Clifford) weights, strictly decreasing $T$-count per step at $O(m^3 + n^3 m^2)$ time per removed $T$ gate.

After `TODD` simplifies the parity multiset, `GraySynth` [3, 4] synthesizes the reduced phase polynomial back into a low-CNOT circuit using recursive co-factoring, followed by linear reversible synthesis of the final basis map $A$.

## Method and Implementation

1. Run ZX phase teleportation (`teleport_reduce` [5]) across the whole circuit first to eliminate easy cross-Hadamard cancellations at zero CNOT inflation.
2. Partition the circuit into maximal Hadamard-free `{CNOT, CZ, S, T}` phase-polynomial boxes (`PhaseOptimisation` in TKET [8] or PyZX `todd.py` [4]).
3. Apply `TODD` to each box's odd-parity matrix, synthesize back via `GraySynth` plus block-LU parity fixup, and accept the replacement whenever the weighted cost $J = w_T N_T + w_{\text{2q}} N_{\text{CNOT}}$ strictly improves.

## Experimental Setup

Heyfron and Campbell [1] and Kissinger and van de Wetering [5] benchmarked `TODD` (standalone and combined with ZX phase teleportation) across standard ancilla-free reversible arithmetic and Clifford+$T$ benchmarks (`tof_n`, `mod5_4`, `gf2^m_mult`, `csla_mux_3`, `qcla_adder`).

## Results

Combined ZX phase teleportation plus `TODD` reduced ancilla-free $T$-counts by 35% to 75% across standard arithmetic benchmarks (for example, collapsing `mod5_4` from 28 $T$ down to 8 $T$ and improving multiple `gf2^m_mult` and adder circuits over `Tpar` [6] alone) [1, 5].

## Applicability and Boundaries

Use phase-polynomial `TODD` optimization on fault-tolerant Clifford+$T$ circuits containing dense Hadamard-free arithmetic or oracle blocks where $T$-count dominates cost.

Watch two practical boundaries:

- CNOT count trade-off: Re-synthesizing a phase polynomial via `GraySynth` can occasionally increase CNOT count relative to the input skeleton; on NISQ or CNOT-weighted targets, gate acceptance strictly on your combined objective $J = w_T N_T + w_{\text{2q}} N_{\text{CNOT}}$.
- Large blocks ($m > 500$ odd parities): Because `TODD` solves linear systems over $\mathbb{F}_2$ per reduction step ($O(m^3)$), slice massive Hadamard-free blocks into bounded windows or use faster matroid partitioning (`Tpar` [6]) when compile time is tight.

## Pitfalls and Troubleshooting

### Forgetting Final Basis Matrix Fixup $A$

`GraySynth` computes all required phase parities but generally leaves qubits in a permuted linear basis $B x$ rather than the original block's output basis $A x$. Always append a linear reversible CNOT network synthesizing $A B^{-1}$ at the end of the block, and verify $2^n \times 2^n$ (or stabilizer/phase-polynomial) equivalence.

### Applying `TODD` Across Mid-Circuit Measurements or Hadamard Gates

Phase polynomials are strictly valid only inside Hadamard-free unitary subcircuits. Mid-circuit measurements, resets, and internal Hadamards break diagonalization in the computational basis and must partition the circuit into separate phase-polynomial boxes.

## Related Work

- Reinforcement-learning symmetric tensor decomposition (`AlphaTensor-Quantum` [7]) complements algebraic `TODD` search on small-to-medium signature tensors where deeper low-rank decompositions exist.
- Run zero-CNOT-inflation global reduction ahead of `TODD` with [zx-phase-teleportation-t-reduction](../zx-calculus/zx-phase-teleportation-t-reduction.md).
- Synthesize the final linear parity matrix $A B^{-1}$ efficiently with [clifford-graph-state-extraction-and-cnot-parity-synthesis](../zx-calculus/clifford-graph-state-extraction-and-cnot-parity-synthesis.md).

## References

- [1] Luke E. Heyfron and Earl T. Campbell, "An efficient quantum compiler that reduces T count," Quantum Science and Technology, Vol. 4, No. 1, 015004 (2019), Section 3 Equation 10 multilinear $\mathbb{Z}_8$ formalism and Table 1 TODD benchmarks. [arXiv:1712.01557](https://arxiv.org/abs/1712.01557)
- [2] Matthew Amy and Michele Mosca, "T-count optimization and Reed-Muller codes," IEEE Transactions on Information Theory, Vol. 65, No. 8, pp. 4771-4784 (2019), punctured Reed-Muller $\mathcal{RM}(n-4, n)^*$ decoding equivalence. [arXiv:1601.07363](https://arxiv.org/abs/1601.07363)
- [3] Matthew Amy, Parsa Azimzadeh, and Michele Mosca, "On the controlled-NOT complexity of controlled-NOT-phase circuits," Quantum Science and Technology, Vol. 4, No. 1, 015002 (2019), GraySynth recursive parity-network ordering. [arXiv:1712.01859](https://arxiv.org/abs/1712.01859)
- [4] PyZX Third-Order TODD Optimizer and GraySynth Parity Network (`ParityPolynomial` and `MultiLinearPoly`). [Quantomatic/pyzx@ded8379b (pyzx/todd.py)](https://github.com/Quantomatic/pyzx/blob/ded8379b/pyzx/todd.py); [pyzx/parity_network.py](https://github.com/Quantomatic/pyzx/blob/ded8379b/pyzx/parity_network.py)
- [5] Aleks Kissinger and John van de Wetering, "Reducing the number of non-Clifford gates in quantum circuits," Physical Review A 102, 022406 (2020), Section 5 and Table 1 combined `teleport_reduce` and TODD evaluation. [arXiv:1903.10477](https://arxiv.org/abs/1903.10477)
- [6] Matthew Amy, Dmitri Maslov, and Michele Mosca, "Polynomial-time T-depth optimization of Clifford+T circuits via matroid partitioning," IEEE Transactions on Computer-Aided Design of Integrated Circuits and Systems, Vol. 33, No. 10, pp. 1476-1489 (2014). [arXiv:1303.2042](https://arxiv.org/abs/1303.2042)
- [7] Francisco J. R. Ruiz et al., "Quantum Circuit Optimization with AlphaTensor" (2024). [arXiv:2402.14396](https://arxiv.org/abs/2402.14396)
- [8] Quantinuum TKET Phase-Polynomial Box Extraction and Synthesis (`PhaseOptimisation.cpp`). [Quantinuum/tket@45f7d779 (PhaseOptimisation.cpp)](https://github.com/Quantinuum/tket/blob/45f7d779/tket/src/Transformations/PhaseOptimisation.cpp)
