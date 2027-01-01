<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Zx Calculus
- [Block-LU Boolean Elimination and Graph-State Extraction Compress Dense Clifford Parity Networks](clifford-graph-state-extraction-and-cnot-parity-synthesis.md): Synthesizing invertible linear reversible circuits $A \in GL(n, \mathbb{F}_2)$ via Patel-Markov-Hayes block-LU elimination cuts CNOT count from $O(n^2)$ to $O(n^2 / \log_2 n)$ asymptotically, while Paar and Boyar-Peralta XOR straight-line heuristics compress structured small-width ($n \le 24$) matrices and ZX-diagram frontier biadjacency tables.
- [Reduce Non-Clifford T-Count at Zero CNOT Inflation via ZX-Calculus Phase Teleportation](zx-phase-teleportation-t-reduction.md): Simplifying a scratch ZX-diagram symbolically via local complementation, pivoting, and phase-gadget fusion while tracking each original $R_z(\alpha)$ gate's symbolic phase slot lets matched non-Clifford angles fuse directly back onto the original circuit, cutting $T$-count by 30% to 71% with strictly zero CNOT inflation.
