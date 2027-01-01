<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Unitary Synthesis
- [Cartan KAK Decomposition Synthesizes Arbitrary Two-Qubit Unitaries in Minimal 0 to 3 CNOTs](kak-su4-optimal-cnot-decomposition/kak-su4-optimal-cnot-decomposition.md): Factoring any two-qubit unitary $U \in U(4)$ through the Bell magic basis into four single-qubit rotations surrounding a canonical Weyl chamber core $\exp(i(a X \otimes X + b Y \otimes Y + c Z \otimes Z))$ classifies exact optimal CNOT counts (`0, 1, 2, or 3`) and synthesizes any two-qubit block in closed form in under 0.1 ms.
- [Quantum Shannon Decomposition and Block-ZXZ Synthesize Multi-Qubit Unitaries Within 2x of the Counting Bound](quantum-shannon-and-zyz-multi-qubit-synthesis.md): Factoring an $n$-qubit unitary recursively via Cosine-Sine Decomposition, unitary demultiplexing, Walsh-Gray multiplexers, and 2-qubit KAK leaves reaches $\frac{23}{48} 4^n - \frac{3}{2} 2^n + \frac{4}{3}$ CNOTs (diagonal-merged QSD) or $\frac{22}{48} 4^n - \frac{3}{2} 2^n + \frac{5}{3}$ CNOTs (Block-ZXZ), staying within 2x of the universal $\lceil \frac{1}{4}(4^n - 3n - 1) \rceil$ lower bound.
