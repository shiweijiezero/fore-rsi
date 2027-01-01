<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Quantum Shannon Decomposition and Block-ZXZ Synthesize Multi-Qubit Unitaries Within 2x of the Counting Bound

TL;DR: Factoring an $n$-qubit unitary recursively via Cosine-Sine Decomposition, unitary demultiplexing, Walsh-Gray multiplexers, and 2-qubit KAK leaves reaches $\frac{23}{48} 4^n - \frac{3}{2} 2^n + \frac{4}{3}$ CNOTs (diagonal-merged QSD) or $\frac{22}{48} 4^n - \frac{3}{2} 2^n + \frac{5}{3}$ CNOTs (Block-ZXZ), staying within 2x of the universal $\lceil \frac{1}{4}(4^n - 3n - 1) \rceil$ lower bound.

## Background and Motivation

Every CNOT plus adjacent single-qubit rotations contributes at most 4 continuous degrees of freedom, while $SU(2^n)$ has $4^n - 1$ real parameters, imposing a universal parameter-counting lower bound of $\lceil \frac{1}{4}(4^n - 3n - 1) \rceil$ CNOTs for arbitrary $n$-qubit unitaries [6]. Naive Givens-rotation decomposition spends $O(n^2 4^n)$ CNOTs, whereas Quantum Shannon Decomposition (`QSD` [1]) and Block-ZXZ decomposition [3] achieve $\Theta(4^n)$ CNOTs within a factor of 2 of the theoretical floor.

## Principles and Analysis

### Cosine-Sine Decomposition and Unitary Demultiplexing

One recursive QSD step factors $U \in U(2^n)$ into four $(n - 1)$-qubit unitaries interleaved with three uniformly controlled single-qubit rotations (multiplexers) on the top qubit $q_0$ [1]:

1. Cosine-Sine Decomposition (CSD) factors $U = \begin{pmatrix} L_0 & 0 \\ 0 & L_1 \end{pmatrix} \begin{pmatrix} C & -S \\ S & C \end{pmatrix} \begin{pmatrix} R_0^\dagger & 0 \\ 0 & R_1^\dagger \end{pmatrix}$, where the central factor is a uniformly controlled $R_y$ multiplexer. Computing CSD via a single coupled SVD (such as LAPACK `zuncsd` / `scipy.linalg.cossin`) avoids basis misalignment at repeated or degenerate singular values (such as on `Toffoli` or block-diagonal unitaries $I_2 \otimes Q$).
2. Unitary demultiplexing [1] factors each block-diagonal operator $\mathrm{diag}(U_0, U_1) = (I_2 \otimes V)\,\mathrm{diag}(D, D^\dagger)\,(I_2 \otimes W)$ via spectral decomposition of $U_0 U_1^\dagger = V D^2 V^\dagger$, producing one uniformly controlled $R_z$ multiplexer and two $(n - 1)$-qubit unitaries.
3. Each $(n - 1)$-controlled multiplexer expands into $2^{n-1}$ single-qubit rotations and $2^{n-1}$ CNOTs ordered by the reflected binary Gray code using the Walsh-Hadamard transform $\vec{\alpha} = 2^{-(n-1)} H_{\text{Gray}}^\top \vec{\theta}$ [2].

### Exact CNOT Scaling: Diagonal-Merged QSD vs Block-ZXZ

Plain QSD satisfies $C(n) = 4 C(n - 1) + 3 \cdot 2^{n-1}$. Terminating at 2-qubit KAK leaves ($C(2) \le 3$) gives $C(3) = 24$ and $C(4) = 120$. Absorbing trailing multiplexer CNOTs and commuting two-qubit diagonals across leaves (`opt_a1` and `opt_a2` in Qiskit [1, 5]) reduces the exact upper bound to:

$$
C_{\text{QSD-merged}}(n) = \frac{23}{48} 4^n - \frac{3}{2} 2^n + \frac{4}{3}
$$

Krol and Al-Ars's Block-ZXZ decomposition (`BlockZXZPass` in BQSKit [3, 4]) replaces the central $R_y$ step with an algebraic ZXZ block factorization that eliminates one extra multiplexer CNOT per recursive block, tightening the upper bound to:

$$
C_{\text{Block-ZXZ}}(n) = \frac{22}{48} 4^n - \frac{3}{2} 2^n + \frac{5}{3}
$$

which saves $\frac{1}{48} 4^n - \frac{1}{3}$ CNOTs over diagonal-merged QSD (about 4.3% asymptotically for $n \ge 4$).

## Method and Implementation

1. Use battle-tested LAPACK-backed CSD implementations (`scipy.linalg.cossin`, Qiskit `qs_decomposition` [5], BQSKit `FullQSDPass` / `BlockZXZPass` [4], or TKET `three_qubit_squash` [7]) rather than naive independent-block SVDs that fail on degenerate singular values.
2. Always terminate recursion at $n = 2$ with exact 0/1/2/3-CNOT Cartan KAK leaves and enable diagonal absorption (`opt_a1`/`opt_a2`).
3. Guard every peephole resynthesis strictly with `candidate.cnot_count < original.cnot_count` so analytical QSD never inflates sparse structured blocks.

## Experimental Setup

Shende, Bullock, and Markov [1] and Krol and Al-Ars [3] proved exact analytical CNOT counts across $n = 2$ to $n = 7$ qubits, validated in Qiskit [5] and BQSKit [4] against the universal parameter-counting lower bound [6].

## Results

| Qubit Width $n$ | Universal Lower Bound $\lceil \frac{4^n - 3n - 1}{4} \rceil$ [6] | 2q-KAK Leaf QSD [1] | Diagonal-Merged QSD [1, 5] | Block-ZXZ [3, 4] |
| --- | --- | --- | --- | --- |
| $n = 2$ | 3 CNOTs | 3 CNOTs | 3 CNOTs | 3 CNOTs |
| $n = 3$ | 14 CNOTs | 24 CNOTs | 20 CNOTs | 19 CNOTs |
| $n = 4$ | 61 CNOTs | 120 CNOTs | 100 CNOTs | 95 CNOTs |
| $n = 5$ | 252 CNOTs | 528 CNOTs | 444 CNOTs | 423 CNOTs |
| $n = 6$ | 1,020 CNOTs | 2,208 CNOTs | 1,868 CNOTs | 1,783 CNOTs |

## Applicability and Boundaries

Use QSD or Block-ZXZ for dense unstructured 3-qubit ($> 20$ CNOTs) and 4-qubit ($> 100$ CNOTs) subcircuits where peephole rules stall.

Keep two firm boundaries in mind:

- Sparse structured blocks: A 3-qubit Toffoli takes 6 CNOTs and many 3-qubit Trotter blocks take 8 to 16 CNOTs; analytical QSD cannot compress below 19–20 CNOTs and will inflate sparse blocks unless guarded by `candidate_cnots < original_cnots`.
- Large widths ($n \ge 5$): Because $4^n$ quadruples with every qubit, never contract whole $\ge 5$-qubit sparse circuits into dense $2^n \times 2^n$ matrices; use structural passes (ZX calculus, commutation, phase polynomials) instead.

## Pitfalls and Troubleshooting

### Running Separate Independent SVDs on $U_{00}$ and $U_{01}$

Independent SVDs choose incompatible singular bases whenever $U$ has repeated singular values (such as `Identity`, `Toffoli`, or block-diagonal $I_2 \otimes Q$), producing a non-unitary garbage reconstruction. Always use coupled CSD (`scipy.linalg.cossin`) and verify $\|U_{\text{synth}} - U\|_F < 10^{-10}$ on degenerate test cases.

### Applying QSD Without Checking Original CNOT Count

Replacing an unoptimized 12-CNOT 3-qubit subblock with a 20-CNOT QSD decomposition silently degrades the circuit by 67%. Always enforce strict improvement checks on resynthesis passes.

## Related Work

- Use exact 0–3 CNOT base leaves from [kak-su4-optimal-cnot-decomposition](kak-su4-optimal-cnot-decomposition/kak-su4-optimal-cnot-decomposition.md).
- Optimize sparse multi-qubit circuits structurally instead of densely via [zx-phase-teleportation-t-reduction](../zx-calculus/zx-phase-teleportation-t-reduction.md) and [commutation-dag-cnot-cancellation-and-two-qubit-resynthesis](../qubit-routing/commutation-dag-cnot-cancellation-and-two-qubit-resynthesis.md).

## References

- [1] Vivek V. Shende, Stephen S. Bullock, and Igor L. Markov, "Synthesis of Quantum Logic Circuits," IEEE Transactions on Computer-Aided Design of Integrated Circuits and Systems, Vol. 25, No. 6, pp. 1000-1010 (2006), Theorems 9-13 and Table 1 QSD CNOT bounds. [arXiv:quant-ph/0406176](https://arxiv.org/abs/quant-ph/0406176)
- [2] Mikko Möttönen, Juha J. Vartiainen, Ville Bergholm, and Martti M. Salomaa, "Quantum Circuits for General Multiqubit Gates," Physical Review Letters 93, 130502 (2004), reflected Gray-code uniformly controlled rotations. [arXiv:quant-ph/0404089](https://arxiv.org/abs/quant-ph/0404089)
- [3] Anna M. Krol and Zaid Al-Ars, "Highly Efficient Decomposition of n-Qubit Quantum Gates Based on Block-ZXZ Decomposition" (2024), Table 1 $\frac{22}{48}4^n$ diagonal-commuted bound. [arXiv:2403.13692](https://arxiv.org/abs/2403.13692)
- [4] BQSKit Quantum Shannon and Block-ZXZ Synthesis Passes (`FullQSDPass` and `BlockZXZPass`). [BQSKit/bqskit@9324d64a (qsd.py)](https://github.com/BQSKit/bqskit/blob/9324d64a/bqskit/passes/synthesis/qsd.py); [bzxz.py](https://github.com/BQSKit/bqskit/blob/9324d64a/bqskit/passes/synthesis/bzxz.py)
- [5] Qiskit Recursive Quantum Shannon Decomposer (`qs_decomposition` with two-qubit diagonal absorption). [Qiskit/qiskit@941bd1a3 (qsd.py)](https://github.com/Qiskit/qiskit/blob/941bd1a3/qiskit/synthesis/unitary/qsd.py)
- [6] Vivek V. Shende, Stephen S. Bullock, and Igor L. Markov, "Recognizing Small-Circuit Structure in Two-Qubit Operators," Physical Review A 70, 012310 (2004), Proposition III.1 universal parameter-counting lower bound. [arXiv:quant-ph/0308045](https://arxiv.org/abs/quant-ph/0308045)
- [7] Quantinuum TKET Three-Qubit Shannon Squash Transformation (`ThreeQubitSquash.cpp`). [Quantinuum/tket@45f7d779 (ThreeQubitSquash.cpp)](https://github.com/Quantinuum/tket/blob/45f7d779/tket/src/Transformations/ThreeQubitSquash.cpp)
