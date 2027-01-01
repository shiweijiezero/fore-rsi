<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Block-LU Boolean Elimination and Graph-State Extraction Compress Dense Clifford Parity Networks

TL;DR: Synthesizing invertible linear reversible circuits $A \in GL(n, \mathbb{F}_2)$ via Patel-Markov-Hayes block-LU elimination cuts CNOT count from $O(n^2)$ to $O(n^2 / \log_2 n)$ asymptotically, while Paar and Boyar-Peralta XOR straight-line heuristics compress structured small-width ($n \le 24$) matrices and ZX-diagram frontier biadjacency tables.

## Background and Motivation

Any CNOT-only circuit on $n$ qubits computes an invertible linear parity transform $|x\rangle \mapsto |A x \bmod 2\rangle$ with $A \in GL(n, \mathbb{F}_2)$, forming the linear core of stabilizer tableau synthesis [6] and Hadamard-free Clifford normal forms [7], while extracting a circuit from a simplified graph-like ZX-diagram reduces at every frontier step to row-reducing a binary biadjacency matrix to expose weight-1 rows [2, 3]. Standard Gaussian elimination emits $O(n^2)$ CNOTs, inflating both standalone linear networks and ZX-extracted circuits.

Patel, Markov, and Hayes (`PMH` [1]) achieved the asymptotically optimal $O(n^2 / \log_2 n)$ CNOT bound via block sub-row deduplication, while Boyar-Peralta [8] and Paar heuristics compress structured finite-field and MDS linear layers even further at small widths.

## Principles and Analysis

### Patel-Markov-Hayes Block-LU Elimination (`O(n^2 / log_2 n)`)

Partition columns of $A \in GL(n, \mathbb{F}_2)$ into vertical strips of width $m \ge 1$ [1]:

1. Within each $m$-column strip, scan rows below the current diagonal for identical nonzero $m$-bit sub-row patterns. Adding the first occurrence into every duplicate cancels all $m$ bits simultaneously with a single row operation (a single CNOT), leaving at most $2^m - 1$ distinct nonzero patterns in the strip.
2. Eliminate the remaining $\le 2^m - 1$ patterns via ordinary pivoting, then transpose and repeat to clear the upper triangle.

Total CNOTs are bounded by:

$$
N_{\text{CNOT}}(n, m) \le \frac{2 n^2}{m} + 2 n \cdot 2^m + O(n + m 2^m)
$$

Choosing $m = \max(1, \lfloor \frac{1}{2} \log_2 n \rfloor)$ gives $2^m \le \sqrt{n}$, reducing the leading term to $O(n^2 / \log_2 n)$ and matching the Shannon counting lower bound up to a constant factor [1].

### Row-Operation Direction and ZX Frontier Extraction

Carefully track elimination vs synthesis direction: if elementary row operations $E_L \cdots E_1 A = I_n$ reduce $A$ to the identity (where $E_k$ adds row $r_0$ into row $r_1$), then $A = E_1^{-1} \cdots E_L^{-1} = E_1 \cdots E_L$ (since each elementary XOR matrix is self-inverse over $\mathbb{F}_2$). Therefore, in left-to-right circuit execution order, the CNOT gates implementing $A$ must be emitted in reverse order ($E_L$ first, down to $E_1$ last) with control $r_0$ and target $r_1$.

In ZX-diagram extraction (`extract_circuit` in PyZX [2, 3] and QuiZX), eliminating the frontier biadjacency matrix $M$ with block-LU and greedy row-sum reduction exposes weight-1 frontier rows (`greedy_reduction`), allowing spiders to pop out as Hadamards and phases while minimizing extracted CNOTs.

## Method and Implementation

1. For general dense parity matrices ($n \ge 16$), sweep block width $m \in \{1, 2, \dots, \lfloor \log_2 n \rfloor\}$ (`Mat2.gauss` in PyZX [3] or QuiZX) and keep the shortest CNOT list.
2. For small structured linear layers ($n \le 24$, such as $\mathbb{F}_{2^m}$ tower-basis conversion or PLU constant shifts), compare Paar / Boyar-Peralta XOR straight-line programs [8] against swept PMH and pick the smaller circuit.
3. For topologically constrained physical chips, replace unconstrained Gaussian row sums with Steiner-tree Gaussian elimination [5] so every emitted CNOT lands directly on a physical hardware edge.

## Experimental Setup

Patel, Markov, and Hayes [1] benchmarked block-LU synthesis across random invertible $GL(n, \mathbb{F}_2)$ matrices from $n = 4$ to $n = 128$. Backens et al. [2] and PyZX [3] evaluated block-deduplicated biadjacency extraction on simplified Clifford+$T$ ZX-diagrams.

## Results

On dense random $GL(n, \mathbb{F}_2)$ matrices, swept PMH block-LU cuts CNOT count by 25% to 55% over standard Gaussian elimination ($m = 1$) across $n = 16$ to $n = 128$ [1]. On structured small-width cryptography and finite-field matrices ($n \le 24$), Boyar-Peralta minimum-distance XOR SLPs reduce gate count further below generic Gaussian/PMH bounds [8].

## Applicability and Boundaries

Use PMH block-LU and Boyar-Peralta SLP synthesis for dense CNOT parity blocks, phase-polynomial final basis fixups, finite-field linear maps, and ZX circuit extraction.

Watch one critical boundary:

- Sparse input circuits: If a CNOT network is already sparse (for example, $O(n)$ gates on $n = 32$ qubits), full matrix re-synthesis via PMH can occasionally emit more CNOTs than the original circuit; guard replacement with `len(new_cnots) < len(old_cnots)`. Also note that full ZX extraction can inflate CNOT count on circuits where ZX phase teleportation [4] preserves the original CNOT skeleton untouched.

## Pitfalls and Troubleshooting

### Replaying Elimination Operations Forward Instead of Reversed

Emitting forward elimination steps $E_1, \dots, E_L$ left-to-right synthesizes $A^{-1}$ rather than $A$. This bug silently passes symmetric involutions ($A = A^{-1}$) while failing on any non-involutory parity matrix. Always verify the synthesized CNOT chain against $A$ on the standard basis $e_1, \dots, e_n$.

### Running Unconstrained PMH on Sparse Hardware Topologies

PMH assumes all-to-all CNOT connectivity; emitting long-range CNOTs before routing onto a heavy-hex chip can inflate post-SABRE SWAP overhead. Either run Steiner-tree constrained elimination [5] or verify post-routing CNOT totals end to end.

## Related Work

- Prefer zero-CNOT-inflation $T$-count reduction ahead of full ZX extraction using [zx-phase-teleportation-t-reduction](zx-phase-teleportation-t-reduction.md).
- Apply linear reversible synthesis to finite-field basis transforms in [tower-field-bilinear-rank-and-karatsuba-gf2m-multiplication](../finite-field-and-decoder-synthesis/tower-field-bilinear-rank-and-karatsuba-gf2m-multiplication.md) and phase-polynomial fixups in [phase-polynomial-todd-third-order-t-reduction](../exact-and-equality-saturation/phase-polynomial-todd-third-order-t-reduction.md).

## References

- [1] Ketan N. Patel, Igor L. Markov, and John P. Hayes, "Optimal Synthesis of Linear Reversible Circuits," Quantum Information and Computation, Vol. 8, No. 3-4, pp. 282-294 (2008), Sections 3-4 and Table 1 block-LU CNOT bounds. [arXiv:quant-ph/0302002](https://arxiv.org/abs/quant-ph/0302002)
- [2] Miriam Backens, Hector Miller-Bakewell, Giovanni de Felice, Leo Lobski, and John van de Wetering, "There and back again: A circuit extraction tale," Quantum 5, 421 (2021), Section 3 frontier extraction via biadjacency row sums. [arXiv:1902.03178](https://arxiv.org/abs/1902.03178); [DOI: 10.22331/q-2021-03-25-421](https://doi.org/10.22331/q-2021-03-25-421)
- [3] PyZX Block-Gaussian Elimination and Graph-State Circuit Extraction (`Mat2.gauss` on lines 151-256 and `extract_circuit`). [Quantomatic/pyzx@ded8379b (pyzx/linalg.py)](https://github.com/Quantomatic/pyzx/blob/ded8379b/pyzx/linalg.py); [pyzx/extract.py](https://github.com/Quantomatic/pyzx/blob/ded8379b/pyzx/extract.py); [zxcalc/quizx@cf0e9a18 (extract.rs)](https://github.com/zxcalc/quizx/blob/cf0e9a18/quizx/src/extract.rs); [quantumlib/Qualtran@f559b12a (gf2_multiplication.py)](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/gf_arithmetic/gf2_multiplication.py)
- [4] Aleks Kissinger and John van de Wetering, "Reducing the number of non-Clifford gates in quantum circuits," Physical Review A 102, 022406 (2020), Section 4 comparing circuit extraction CNOT inflation against phase teleportation. [arXiv:1903.10477](https://arxiv.org/abs/1903.10477)
- [5] Aleks Kissinger and Arianne Meijer-van de Griend, "CNOT circuit extraction for topologically-constrained quantum memories," Quantum Information and Computation, Vol. 20, No. 7-8, pp. 581-596 (2020), Steiner-tree parity synthesis. [arXiv:1904.00633](https://arxiv.org/abs/1904.00633)
- [6] Scott Aaronson and Daniel Gottesman, "Improved Simulation of Stabilizer Circuits," Physical Review A 70, 052328 (2004). [arXiv:quant-ph/0406196](https://arxiv.org/abs/quant-ph/0406196)
- [7] Sergey Bravyi and Dmitri Maslov, "Hadamard-free circuits expose the structure of the Clifford group," IEEE Transactions on Information Theory, Vol. 67, No. 7, pp. 4546-4563 (2021). [arXiv:2003.09412](https://arxiv.org/abs/2003.09412)
- [8] Joan Boyar and Rene Peralta, "A New Combinational Logic Minimization Technique with Applications to Cryptology," Proceedings of SEA, LNCS Vol. 6049, pp. 178-189 (2010), minimum-distance linear straight-line program heuristic. [rub-hgi/shorter_linear_slps_for_mds_matrices@1de21b4e (slp_heuristic.cpp)](https://github.com/rub-hgi/shorter_linear_slps_for_mds_matrices/blob/1de21b4e/slp_heuristic.cpp)
