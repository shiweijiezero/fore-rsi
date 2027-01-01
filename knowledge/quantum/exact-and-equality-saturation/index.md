<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Exact And Equality Saturation
- [Equality Saturation Over Circuit E-Graphs Escapes Peephole Phase-Ordering Local Minima](egraph-equality-saturation-peephole-optimization.md): Representing quantum subcircuits in an equality graph (`e-graph`) lets algebraic rewrites apply non-destructively across neutral or temporarily gate-inflating bridges (such as Hadamard CNOT flips and three-wire CNOT commutators) before extracting the lowest-cost equivalent circuit.
- [Phase-Polynomial Parity Factorization and Third-Order Reed-Muller Destruction Reduce T-Count](phase-polynomial-todd-third-order-t-reduction.md): Representing Hadamard-free `{CNOT, CZ, S, T}` subcircuits as $\mathbb{Z}_8$ phase polynomials and applying Third-Order Duplicate and Destroy (`TODD`) reduces non-Clifford $T$-count beyond pairwise ZX fusion by exploiting 15-term punctured Reed-Muller Clifford identities.
