<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Cartan KAK Decomposition Synthesizes Arbitrary Two-Qubit Unitaries in Minimal 0 to 3 CNOTs

TL;DR: Factoring any two-qubit unitary $U \in U(4)$ through the Bell magic basis into four single-qubit rotations surrounding a canonical Weyl chamber core $\exp(i(a X \otimes X + b Y \otimes Y + c Z \otimes Z))$ classifies exact optimal CNOT counts (`0, 1, 2, or 3`) and synthesizes any two-qubit block in closed form in under 0.1 ms.

## Background and Motivation

Any two-qubit subcircuit accumulated during compilation or routing can contain 4 to 20 CNOTs even though the Lie group $SU(4)$ has only 15 real parameters. Vatan and Williams [1] and Shende, Bullock, and Markov [2] proved that every operator in $U(4)$ requires at most 3 CNOTs and 15 elementary single-qubit rotations, and gave closed-form algebraic conditions separating 0-, 1-, 2-, and 3-CNOT gates.

## Principles and Analysis

### Magic-Basis Factorization and Weyl Chamber Coordinates

Define the Bell magic-basis unitary $M$ mapping $SU(2) \otimes SU(2)$ onto $SO(4)$ [1, 4, 5]. Transforming a normalized $U \in SU(4)$ into $U_B = M^\dagger U M$ and forming the symmetric unitary matrix $W = U_B^\top U_B$ separates local rotations from non-local entanglement:

$$
U = (A_1 \otimes A_2)\,\exp\!\big(i(a\, X \otimes X + b\, Y \otimes Y + c\, Z \otimes Z)\big)\,(B_1 \otimes B_2)
$$

Diagonalizing the commuting real and imaginary parts of $W$ yields an orthogonal matrix $Q_R \in SO(4)$ and eigenphases $\lambda_k = e^{2i\theta_k}$, from which the Weyl chamber coordinates $(a, b, c)$ are canonicalized into the tetrahedron $\frac{\pi}{4} \ge a \ge b \ge |c| \ge 0$ (with $c \ge 0$ when $a = \frac{\pi}{4}$) [1, 2, 3].

### Exact 0 / 1 / 2 / 3 CNOT Stratification

The canonical coordinates $(a, b, c)$ determine the provably minimal CNOT count immediately [1, 2]:

| Minimal CNOT Count | Exact Weyl Chamber Condition | Canonical Examples |
| --- | --- | --- |
| 0 CNOTs | $a = b = c = 0$ | Local tensor product $A_1 \otimes A_2$ |
| 1 CNOT | $a = \frac{\pi}{4},\; b = c = 0$ | `CNOT`, `CZ`, `CY` (up to local gates) |
| 2 CNOTs | $c = 0$ (and not 0- or 1-CNOT) | `iSWAP`, `B`-gate, controlled-$R_z(\theta)$, `XX(a) YY(b)` |
| 3 CNOTs | Generic interior ($c \ne 0$, or `SWAP` at $a = b = c = \frac{\pi}{4}$) | `SWAP`, arbitrary Haar-random $U \in SU(4)$ |

## Method and Implementation

1. Use production magic-basis Weyl decomposers (`TwoQubitWeylDecomposition` / `TwoQubitBasisDecomposer` in Qiskit [3] or `KAKDecomposition` in TKET [7]) rather than writing ad-hoc numerical optimizers for 2-qubit blocks.
2. When diagonalizing $W = U_B^\top U_B$, use a real-symmetric eigensolver on a generic real combination $\mathrm{Re}(W) + \gamma\,\mathrm{Im}(W)$ (or Qiskit's degenerate-subspace `SO(4)` alignment [3]) so degenerate eigenvalues (such as on `SWAP`, `CNOT`, and `Identity`) still produce a strictly real orthogonal $Q_R \in SO(4)$.
3. Check the exact 0/1/2/3-CNOT branches using a tolerance $\epsilon \approx 10^{-10}$ (or fidelity-weighted truncation for noisy NISQ hardware [3, 7]).

A standalone pure-NumPy magic-basis Cartan KAK and canonical Weyl-chamber decomposer is bundled in [kak_decompose.py](./kak_decompose.py).

## Experimental Setup

Vatan and Williams [1] proved the universal 3-CNOT and 15-rotation bound for $SU(4)$. Shende, Bullock, and Markov [2] established the exact 0/1/2/3-CNOT stratification, deployed as the standard two-qubit synthesizer in Qiskit [3] and TKET [7].

## Results

Exact KAK decomposition guarantees at most 3 CNOTs for any two-qubit unitary, compressing arbitrary dense two-qubit chains in under 0.1 ms per block and serving as the minimal 0-to-3-CNOT base case for both peephole consolidation and recursive multi-qubit Quantum Shannon Decomposition [1, 2, 3].

## Applicability and Boundaries

Apply Cartan KAK decomposition to every consolidated two-qubit subcircuit and as the $n = 2$ leaf synthesizer inside multi-qubit unitary decomposition.

Watch one hardware boundary:

- Native non-CNOT entanglers (such as `iSWAP`, $\sqrt{\text{iSWAP}}$, or fractional `RZZ`): The 0/1/2/3 table above assumes `CNOT`/`CZ` as the native 2-qubit gate; for `iSWAP` or fractional interactions, re-index the Weyl chamber polytope using `TwoQubitBasisDecomposer` with the hardware's native entangler [3, 6].

## Pitfalls and Troubleshooting

### Complex Eigenvectors at Degenerate Eigenvalues of $W = U_B^\top U_B$

Standard complex `eig(W)` returns arbitrary complex combinations inside degenerate eigenspaces (such as `Identity` or `SWAP`), violating $Q_R \in SO(4)$ and failing to factor $A_1 \otimes A_2$. Always diagonalize real symmetric combinations of $\mathrm{Re}(W)$ and $\mathrm{Im}(W)$ with `eigh` and enforce $\det(Q_R) = +1$ [3].

### Emitting the Generic 3-CNOT Template for 1- or 2-CNOT Gates

Skipping the explicit `c = 0` and `(pi/4, 0, 0)` Weyl checks turns a single `CZ` or `CRZ` into 3 CNOTs. Always branch on the four exact Weyl strata [2, 3].

## Related Work

- Collect maximal two-qubit blocks ahead of KAK synthesis with [commutation-dag-cnot-cancellation-and-two-qubit-resynthesis](../../qubit-routing/commutation-dag-cnot-cancellation-and-two-qubit-resynthesis.md).
- Use 2-qubit KAK leaves to terminate $n$-qubit recursion in [quantum-shannon-and-zyz-multi-qubit-synthesis](../quantum-shannon-and-zyz-multi-qubit-synthesis.md).

## References

- [1] Farrokh Vatan and Colin Williams, "Optimal Quantum Circuits for General Two-Qubit Gates," Physical Review A 69, 032315 (2004), Equation 2, Theorems 1-3, and Figure 5 minimal 3-CNOT circuit. [arXiv:quant-ph/0308006](https://arxiv.org/abs/quant-ph/0308006); [DOI: 10.1103/PhysRevA.69.032315](https://doi.org/10.1103/PhysRevA.69.032315)
- [2] Vivek V. Shende, Stephen S. Bullock, and Igor L. Markov, "Recognizing Small-Circuit Structure in Two-Qubit Operators," Physical Review A 70, 012310 (2004), 0/1/2/3-CNOT Weyl chamber stratification. [arXiv:quant-ph/0308045](https://arxiv.org/abs/quant-ph/0308045)
- [3] Qiskit Two-Qubit Weyl Decomposition and Magic-Basis Local Invariants (`TwoQubitWeylDecomposition` in `two_qubit_decompose.py`). [Qiskit/qiskit@941bd1a3 (two_qubit_decompose.py)](https://github.com/Qiskit/qiskit/blob/941bd1a3/qiskit/synthesis/two_qubit/two_qubit_decompose.py)
- [4] Yuri Makhlin, "Nonlocal properties of two-qubit gates and mixed states, and the optimization of quantum computations," Quantum Information Processing, Vol. 1, No. 4, pp. 243-252 (2002). [arXiv:quant-ph/0002045](https://arxiv.org/abs/quant-ph/0002045)
- [5] Barbara Kraus and J. Ignacio Cirac, "Optimal creation of entanglement using a two-qubit gate," Physical Review A 63, 062309 (2001). [arXiv:quant-ph/0011050](https://arxiv.org/abs/quant-ph/0011050)
- [6] Robert R. Tucci, "An Introduction to Cartan's KAK Decomposition for QC Programmers" (2005), fractional two-qubit interaction generalization. [arXiv:quant-ph/0507171](https://arxiv.org/abs/quant-ph/0507171)
- [7] Quantinuum TKET Two-Qubit KAK Squash and Fidelity Decomposition (`Decomposition.cpp`). [Quantinuum/tket@45f7d779 (Decomposition.cpp)](https://github.com/Quantinuum/tket/blob/45f7d779/tket/src/Transformations/Decomposition.cpp)
