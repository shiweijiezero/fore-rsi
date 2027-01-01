<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# SelectSwap QROAM, Sublinear Measurement Unlookup, and Multi-Output XAG Synthesis Break Linear Lookup Walls

TL;DR: Splitting a classical $L$-entry, $b$-bit quantum lookup table by block factor $\lambda$ via `SelectSwapQROM` lowers forward Toffoli cost from $L - 1$ to $\approx 2\sqrt{L b}$ (leaving $(\lambda - 1)b$ staging copies that must be cleaned via adjoint or measurement), while $X$-basis measurement `unlookup` uncomputes any number of tables sharing an address in $\approx 2\sqrt{L}$ Toffolis independent of word width.

## Background and Motivation

Standard unary-iteration Quantum Read-Only Memory (`QROM` [7]) spends $L - 1$ temporary-AND Toffolis regardless of word width $b$, and uncomputing loaded registers with the unitary adjoint doubles non-Clifford cost. In quantum chemistry block encodings [2, 3, 4], parallel piecewise arithmetic tables [5], and windowed arithmetic [6], data-loading lookups dominate total $T$-count unless space-time trade-offs (`SelectSwap` [1]) and width-independent measurement uncomputation (`QROAMCleanAdjoint` [2, 8]) are applied.

## Principles and Analysis

### Clean vs Dirty `SelectSwapQROM` Scaling and the Garbage-Qubit Premise

Split the address $a = q \lambda + r$ with block factor $\lambda \ge 1$ ($r \in \{0, \dots, \lambda - 1\}$):

- Clean `SelectSwapQROM` (leaving garbage staging copies): Allocating $(\lambda - 1) b$ clean $|0\rangle$ staging qubits alongside the $b$-bit target loads $\lambda$ words simultaneously via $\lceil L / \lambda \rceil - 1$ unary Toffolis and routes word $r$ into slot 0 via $b(\lambda - 1)$ controlled-SWAP Toffolis [1, 2, 8]:
  $$
  T_{\text{clean-fwd}}(L, b, \lambda) = \left\lceil \frac{L}{\lambda} \right\rceil - 1 + b(\lambda - 1) \approx 2\sqrt{L b} - b
  $$
  Crucial premise: this forward cost leaves the remaining $(\lambda - 1) b$ staging qubits holding garbage copies of the other $\lambda - 1$ block entries! If clean zeroed staging wires are required immediately (without waiting for joint measurement unlookup), you must uncompute those $(\lambda - 1)b$ garbage registers (either by running the `CSWAP` + select uncomputation pass, doubling the clean cost, or by clearing them via $X$-basis measurement unlookup [2, 8]).
- Dirty-ancilla `SelectSwapQROM` (`use_dirty_ancilla=True` [1, 8]): Borrowing $(\lambda - 1) b$ arbitrary live data wires $|\psi_{\text{dirty}}\rangle$ restores them untouched by toggling the select and swap passes twice:
  $$
  T_{\text{dirty-fwd}}(L, b, \lambda) = 2\left\lceil \frac{L}{\lambda} \right\rceil + 4 b(\lambda - 1)
  $$
  Optimizing continuously at $\lambda^\star = \sqrt{L / (2b)}$ gives $4\sqrt{2 L b} - 4b$, which beats plain unary `QROM` ($L - 1$) strictly only when $L > (12 + 8\sqrt{2}) b \approx 23.31 b$ (and at power-of-two $\lambda = 4$, strictly when $L > 24 b + 2$).

### Width-Independent $2\sqrt{L}$ Measurement Unlookup (`QROAMCleanAdjoint`)

Suppose $K \ge 1$ tables of widths $b_1, \dots, b_K$ (plus any clean staging garbage registers) were loaded from the same unmutated address $|a\rangle$. Measuring all output qubits in the $X$ basis yields classical bitstrings $m^{(1)}, \dots, m^{(K)}$ and resets every output qubit to $|0\rangle$ while imparting a single combined phase sign $\Phi(a) = \bigoplus_{j=1}^K \big(\mathrm{popcount}(m^{(j)} \wedge T^{(j)}[a]) \bmod 2\big) \in \{0, 1\}$ [2, 8]. Repaying that 1-bit phase table via a $\lambda_u \approx \sqrt{L}$ one-hot `CZ` sweep costs strictly:

$$
T_{\text{joint-unlookup}}(L, \lambda_u) = \left\lceil \frac{L}{\lambda_u} \right\rceil + \lambda_u - 2 \approx 2\sqrt{L} - 2
$$

completely independent of word width $\sum_j b_j$ and table count $K$ [2, 8].

### Quadratic Basis Pool Rank Bound Under Strict Qubit Caps

When qubit caps prohibit `SelectSwap` staging wires and a synthesis routine attempts to span arbitrary $2^k$-row Boolean tables using degree-$\le 2$ monomials over a $d$-wire basis pool (with `XAG` algebraic factoring in `mockturtle` [9]), the quadratic basis dimension must cover the full table:

$$
\dim_{\mathbb{F}_2}\!\big(\mathcal{P}_{\le 2}(d)\big) = 1 + d + \frac{d(d - 1)}{2} \ge 2^k
$$

Check the threshold carefully: at $k = 8$ ($256$ rows), $d = 22$ yields only $1 + 22 + 231 = 254 < 256$ (still rank-deficient), so $d \ge 23$ ($1 + 23 + 253 = 277 \ge 256$) is required. At $k = 6$ ($64$ rows) and $k = 7$ ($128$ rows), the exact minimums are $d \ge 11$ ($67 \ge 64$) and $d \ge 16$ ($137 \ge 128$).

## Method and Implementation

1. Select clean `QROAMClean` (`lambda* ~= sqrt(L / b)` capped by free clean ancillae) when clean scratch qubits are available and the staging garbage wires can be cleared via deferred measurement unlookup (`QROAMCleanAdjoint` [8]).
2. Enable dirty-ancilla `SelectSwapQROM` strictly when $L > 23.31 b$ and sufficient live idle wires can be borrowed without blocking parallel operations [1, 8].
3. Coalesce all read-only tables sharing an unmutated address $|a\rangle$ into a single deferred $2\sqrt{L} - 2$ joint measurement unlookup rather than paying $K$ separate unlookups [2, 8].

## Experimental Setup

Low, Kliuchnikov, and Schaeffer [1] proved exact clean and dirty `SelectSwap` Toffoli bounds. Berry et al. [2] derived $2\sqrt{L}$ measurement-based `QROAM` unlookup, implemented alongside `SelectSwapQROM` in Qualtran [8] and applied to large-scale quantum chemistry block encodings by Lee et al. [3] and Low et al. [4].

## Results

| Lookup Scenario | Unary QROM + Adjoint | SelectSwap QROAM + MBUC Unlookup | Key Requirement |
| --- | --- | --- | --- |
| $L = 1024, b = 32$ (clean) [1, 2, 8] | $1023 + 1023 = 2046$ Toffolis | $351$ fwd ($\lambda = 4$) + $62$ rev ($\lambda_u = 32$) = $413$ Toffolis ($-79.8\%$) | $96$ clean staging wires (uncomputed via MBUC) |
| $L = 1024, b = 8$ (dirty) [1, 8] | $1023$ fwd Toffolis | $480$ fwd Toffolis ($\lambda = 8$, $-53.1\%$) | $56$ borrowed dirty wires ($L > 23.31 b$) |
| $K = 3$ tables, $L = 256, b = 16$ rev [2] | $3 \times 255 = 765$ rev Toffolis | $30$ rev Toffolis ($\lambda_u = 16$, $-96.1\%$) | Shared unmutated address $|a\rangle$ |

## Applicability and Boundaries

Use `SelectSwapQROM` and measurement `unlookup` across chemistry Hamiltonians, windowed modular arithmetic, and piecewise polynomial coefficient tables whenever $L \gg b$.

Keep two crossover boundaries in mind:

- Short wide tables ($L \le 23.31 b$): Dirty-ancilla `SelectSwap` is strictly worse than plain unary `QROM` at every $\lambda \ge 2$; stay on unary `QROM` or clean `SelectSwap` when $L$ is small relative to $b$.
- Unitary-only oracles without mid-circuit measurement: Measurement `unlookup` requires $X$-basis measurement and classical feed-forward `CZ`; without it, uncomputing clean `SelectSwap` requires unitary adjoint gates.

## Pitfalls and Troubleshooting

### Forgetting to Account for Clean `SelectSwap` Garbage Qubits

Quoting $\lceil L / \lambda \rceil - 1 + b(\lambda - 1)$ as a zero-garbage unitary lookup ignores the $(\lambda - 1) b$ entangled staging registers left behind. Always include either the MBUC unlookup of staging wires or the full unitary uncompute pass in resource accounting [1, 2].

### Enabling Dirty `SelectSwap` Below $L \approx 23.31 b$

At $L = 128, b = 8$ ($L = 16b$), dirty `SelectSwap` costs at least $2(64) + 32 = 160$ Toffolis at $\lambda = 2$ (worse than $127$ for unary `QROM`). Gate dirty `SelectSwap` strictly on $L > 23.31 b$ [1].

## Related Work

- Pair `QROAM` tables with windowed arithmetic in [gidney-temporary-and-mbuc-and-bipolar-adders](gidney-temporary-and-mbuc-and-bipolar-adders.md) and piecewise polynomial phasing in [catalytic-phase-gradients-and-piecewise-polynomial-phasing](catalytic-phase-gradients-and-piecewise-polynomial-phasing.md).

## References

- [1] Guang Hao Low, Vadym Kliuchnikov, and Luke Schaeffer, "Trading T-gates for dirty qubits in state preparation and unitary synthesis," Quantum 8, 1375 (2024), `SelectSwap` clean and dirty ancilla QROM bounds. [arXiv:1812.00954](https://arxiv.org/abs/1812.00954)
- [2] Dominic W. Berry, Craig Gidney, Mario Motta, Jarrod R. McClean, and Ryan Babbush, "Qubitization of Arbitrary Basis Quantum Chemistry Leveraging Sparsity and Low Rank Factorization," Quantum 3, 208 (2019), Appendix C measurement-based `QROAM` uncomputation. [arXiv:1902.02134](https://arxiv.org/abs/1902.02134)
- [3] Joonho Lee, Dominic W. Berry, Craig Gidney, William J. Huggins, Jarrod R. McClean, Nathan Wiebe, and Ryan Babbush, "Even More Efficient Quantum Computations of Chemistry Through Tensor Hypercontraction," PRX Quantum 2, 030305 (2021). [arXiv:2011.03494](https://arxiv.org/abs/2011.03494)
- [4] Guang Hao Low, Robbie King, Dominic W. Berry, Qiushi Han, A. Eugene DePrince III, Alec White, Ryan Babbush, Rolando D. Somma, and Nicholas C. Rubin, "Fast quantum simulation of electronic structure by spectrum amplification," Physical Review X 15, 041016 (2025), Sum-of-Squares Spectrum Amplification (SOSSA) with double-factorized (DF) and tensor hypercontraction (THC) block-encoding `QROAM` resource models. [arXiv:2502.15882](https://arxiv.org/abs/2502.15882)
- [5] Thomas Haner, Martin Roetteler, and Krysta M. Svore, "Optimizing Quantum Circuits for Arithmetic" (2018), parallel piecewise table lookup. [arXiv:1805.12445](https://arxiv.org/abs/1805.12445)
- [6] Craig Gidney, "Windowed quantum arithmetic" (2019), windowed table lookup and measurement unlookup. [arXiv:1905.07682](https://arxiv.org/abs/1905.07682)
- [7] Ryan Babbush, Craig Gidney, Dominic W. Berry, Nathan Wiebe, Jarrod McClean, Alexandru Paler, Austin Fowler, and Hartmut Neven, "Encoding Electronic Spectra in Quantum Circuits with Linear T Complexity," Physical Review X 8, 041015 (2018), unary-iteration `QROM`. [arXiv:1805.03662](https://arxiv.org/abs/1805.03662)
- [8] Google Qualtran `SelectSwapQROM` and `QROAMCleanAdjoint` Data-Loading Bloqs. [quantumlib/Qualtran@f559b12a (select_swap_qrom.py)](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/data_loading/select_swap_qrom.py); [qroam_clean.py](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/data_loading/qroam_clean.py); [qrom.py](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/data_loading/qrom.py)
- [9] Mathias Soeken, Heinz Riener, Winston Haaswijk, Eleonora Testa, Bruno Schmitt, Giulia Meuli, Fereshte Mozafari, and Giovanni De Micheli, "The EPFL Logic Synthesis Libraries" (2022), `mockturtle` multiplicative-complexity `XAG` optimization. [arXiv:1805.05121](https://arxiv.org/abs/1805.05121); [lsils/mockturtle@a113aa44 (xag_optimization.hpp)](https://github.com/lsils/mockturtle/blob/a113aa44/include/mockturtle/algorithms/xag_optimization.hpp)
