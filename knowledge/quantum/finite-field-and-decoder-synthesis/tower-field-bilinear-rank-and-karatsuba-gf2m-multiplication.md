<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Composite Tower-Field Bilinear Rank and Zero-Ancilla Modular Karatsuba Cut GF(2^m) Toffolis

TL;DR: Binary extension-field multiplication over $\mathbb{F}_{2^m}$ has no integer carry chains, so zero-work-ancilla modular Karatsuba (`QMKMBP`) drops schoolbook $m^2$ Toffolis to $O(m^{\log_2 3})$ in strictly $3m$ wires, composite tower factorizations cut $\mathbb{F}_{2^{12}}$ to 54 Toffolis via recursive quadratic Karatsuba or 42 bilinear ANDs via 7-point Lagrange interpolation over $\mathbb{F}_8$, and Itoh-Tsujii inversion uses zero-Toffoli Frobenius squarings.

## Background and Motivation

Binary finite-field arithmetic over $\mathbb{F}_{2^m}$ underpins quantum cryptographic resource estimates (binary ECC, AES) and algebraic decoders. Unlike integer multiplication, addition in $\mathbb{F}_{2^m}$ is bitwise `XOR` (`CX` gates) with zero carry propagation, so non-Clifford cost is determined solely by the number of bilinear `AND` (Toffoli) gates required.

Schoolbook multiplication costs $m^2$ Toffolis (144 for $\mathbb{F}_{2^{12}}$). Naive recursive Karatsuba requires $O(m)$ scratch ancillae for unreduced $2m - 1$ intermediate products, whereas van Hoof's modular Karatsuba [1], composite tower-field bilinear-rank constructions [2, 3], Itoh-Tsujii Frobenius inversion [5, 7], and measurement-based bilinear uncomputation (`GF2MulMBUC` [6]) cut both Toffoli count and qubit width substantially.

## Principles and Analysis

### Zero-Work-Ancilla Modular Karatsuba (`QMKMBP`)

Van Hoof [1] implements $|a\rangle_m |b\rangle_m |c\rangle_m \mapsto |a\rangle_m |b\rangle_m |c \oplus (a b \bmod m(x))\rangle_m$ using strictly $3m$ wires and zero extra work ancillae by alternating in-place `CX`-only PLU constant multiplications with recursive sub-products:

1. Pre-scale $|c\rangle$ in place by $x^{-k} \bmod m(x)$ via zero-ancilla `CX` PLU gates so later modular shifts preserve any nonzero initial value in $c$.
2. Compute $a_{\text{lo}} \leftarrow a_{\text{lo}} \oplus a_{\text{hi}}$ and $b_{\text{lo}} \leftarrow b_{\text{lo}} \oplus b_{\text{hi}}$, accumulate $(a_{\text{lo}} \oplus a_{\text{hi}})(b_{\text{lo}} \oplus b_{\text{hi}})$ directly into $|c\rangle$, and restore $a_{\text{lo}}, b_{\text{lo}}$.
3. Scale $|c\rangle$ by $(1 + x^k)^{-1} \bmod m(x)$, accumulate $a_{\text{hi}} b_{\text{hi}}$, apply $k$ reversible modular shifts, accumulate $a_{\text{lo}} b_{\text{lo}}$, and scale $|c\rangle$ by $(1 + x^k) \bmod m(x)$ [1].

For $\mathbb{F}_{2^{12}}$, van Hoof's general zero-ancilla modular Karatsuba uses 63 Toffolis (down from 144 schoolbook) with 0 extra work qubits [1].

### Composite Tower Factorization: Recursive Karatsuba vs Bilinear Evaluation Rank

For composite degrees such as $m = 12$, factoring $\mathbb{F}_{2^{12}}$ over $\mathbb{F}_{2^3}$ (whose optimal bilinear rank over $\mathbb{F}_2$ is $R(\mathbb{F}_{2^3} / \mathbb{F}_2) = 6$ via Toom-Cook / Winograd [2, 3]) exposes two distinct operating points:

- Recursive quadratic tower $\mathbb{F}_{((2^3)^2)^2}$: Two layers of 3-product Karatsuba over $\mathbb{F}_{2^3}$ cost $3 \times 3 \times 6 = 54$ Toffolis.
- Quartic-over-cubic bilinear rank $\mathbb{F}_{(2^3)^4} = \mathbb{F}_8[y] / (y^4 + y + 1)$ [2]: Multiplying two degree-3 polynomials over $\mathbb{F}_8$ produces a degree-6 polynomial determined by 7 evaluations in $\mathbb{F}_8$ (possible because $|\mathbb{F}_8| = 8 \ge 7$). That achieves bilinear tensor rank $7 \times 6 = 42$ bilinear ANDs over $\mathbb{F}_2$. Keep the ancilla premise explicit: unlike van Hoof's zero-ancilla modular Karatsuba, implementing 7-point Lagrange evaluation-interpolation reversibly requires linear basis transformations plus scratch/temporary-AND handling (cleared via MBUC [6] or uncomputation) rather than zero-ancilla in-place accumulation. When one field element multiplies a batch of targets simultaneously, Boyar and Find's linear-code quadratic broadcast bounds [4] can amortize shared `AND` products further across the batch.

### Itoh-Tsujii Frobenius Inversion and Bilinear MBUC

By Fermat's little theorem in $\mathbb{F}_{2^m}$, $a^{-1} = a^{2^m - 2} = (a^{2^{m-1} - 1})^2$ (mapping $0 \mapsto 0$). Because squaring $a \mapsto a^{2^s}$ is $\mathbb{F}_2$-linear, every Frobenius power costs 0 Toffolis (pure `CX` PLU network) [5, 7]. An addition chain for $m - 1$ (`GF2Inverse` [7]) reduces inversion to $\lfloor \log_2(m - 1) \rfloor + w_H(m - 1) - 1$ multiplications (only 5 multiplications for $m = 12$). When both factors $|a\rangle, |b\rangle$ remain live at cleanup time, out-of-place products $|a, b, a \cdot b\rangle$ uncompute at 0 Toffolis via $X$-basis measurement plus conditioned bilinear `CZ` gates (`GF2MulMBUC` [6]).

## Method and Implementation

1. Precompute the invertible $m \times m$ $\mathbb{F}_2$ basis-change matrix $T_{\text{poly} \leftrightarrow \text{tower}}$ once offline, synthesize it into minimal `CX` gates via Paar/Boyar-Peralta XOR SLPs, and stay inside the tower basis across multi-stage pipelines to amortize conversion to one entry and one exit pass.
2. Choose van Hoof's zero-work-ancilla modular Karatsuba (`QMKMBP` [1]) when strict qubit ceilings forbid scratch ancillae; choose composite bilinear-rank evaluation-interpolation with MBUC cleanup when minimizing total Toffoli count under moderate temporary scratch budgets [2, 6].
3. Recycle intermediate Itoh-Tsujii inversion registers via `GF2MulMBUC` as soon as their successor product is formed instead of holding all $\lfloor \log_2(m - 1) \rfloor + w_H(m - 1) - 2$ intermediates until the end of the block [5, 6, 7].

## Experimental Setup

Van Hoof [1] benchmarked zero-work-ancilla modular Karatsuba from $\mathbb{F}_{2^8}$ to $\mathbb{F}_{2^{1024}}$. Ballet et al. [2] and Find and Peralta [3] proved bilinear rank and minimum-AND polynomial multiplier bounds. Amento et al. [5] and Qualtran [7] implemented Itoh-Tsujii inversion, and Khattar et al. [6] analyzed `GF2MulMBUC` zero-Toffoli bilinear uncomputation.

## Results

| $\mathbb{F}_{2^{12}}$ Operation | Forward Toffoli Count | Work Ancilla / Premise |
| --- | --- | --- |
| Schoolbook multiplication | 144 Toffolis | 0 extra work ancillae |
| Van Hoof modular Karatsuba (`QMKMBP` [1]) | 63 Toffolis ($-56.3\%$) | 0 extra work ancillae ($3m$ wires total) |
| Recursive quadratic tower $\mathbb{F}_{((2^3)^2)^2}$ | 54 Toffolis ($-62.5\%$) | Tower basis (`CX` conversion amortized) |
| Quartic-cubic bilinear rank $\mathbb{F}_{(2^3)^4}$ [2] | 42 bilinear ANDs ($-70.8\%$) | Out-of-place evaluation-interpolation + scratch/MBUC |
| Reverse uncompute of `|a, b, a*b>` (`GF2MulMBUC` [6]) | 0 Toffolis ($-100\%$ rev) | Requires $|a\rangle, |b\rangle$ unmutated + mid-circuit $X$-meas |

## Applicability and Boundaries

Use modular Karatsuba, composite towers, and Itoh-Tsujii inversion for binary extension fields $\mathbb{F}_{2^m}$ ($m \ge 6$) in fault-tolerant cryptography and coherent algebraic decoders.

Keep two boundaries in mind:

- Prime fields $\mathbb{F}_p$ ($p > 2$): Integer modular arithmetic carries carry-propagation chains; use Montgomery windowed adders instead of binary polynomial Karatsuba.
- Irreducible prime degrees $m$ (such as $m = 7, 11, 13$): Prime extension degrees have no nontrivial subfields, so composite tower lifts do not apply; use van Hoof modular Karatsuba [1] or minimum-AND binary polynomial circuits [3].

## Pitfalls and Troubleshooting

### Mixing Polynomial-Basis Inputs With Tower-Basis Kernels

Feeding standard polynomial-basis wires directly into a composite tower multiplier without applying $T_{\text{poly} \to \text{tower}}$ produces an algebraically inconsistent ring product. Verify $T(a \cdot_{\text{poly}} b) = T(a) \cdot_{\text{tower}} T(b)$ across random pairs before wiring a pipeline.

### Applying `GF2MulMBUC` After Overwriting One Factor

Zero-Toffoli bilinear MBUC requires both $|a\rangle$ and $|b\rangle$ to still hold the exact operands that generated $|a \cdot b\rangle$ so the conditioned `CZ` sweep cancels the measured phase cleanly. If either input was overwritten in place, mirror unitary uncomputation is required [6].

## Related Work

- Synthesize $\mathbb{F}_2$ basis-change and PLU constant-multiplication matrices into low-CNOT circuits via [clifford-graph-state-extraction-and-cnot-parity-synthesis](../zx-calculus/clifford-graph-state-extraction-and-cnot-parity-synthesis.md).
- Compare binary-field MBUC cleanup against integer temporary-AND MBUC in [gidney-temporary-and-mbuc-and-bipolar-adders](../fault-tolerant-arithmetic/gidney-temporary-and-mbuc-and-bipolar-adders.md).

## References

- [1] Iggy van Hoof, "Space-efficient quantum multiplication of polynomials for binary finite fields with sub-quadratic Toffoli gate count," Quantum Information and Computation, Vol. 20, No. 9-10 (2020), zero-work-ancilla modular Karatsuba multiplication. [arXiv:1910.02849](https://arxiv.org/abs/1910.02849); [ikbenbeter/QMKMBP@7defab94 (ModKaratsuba.java)](https://github.com/ikbenbeter/QMKMBP/blob/7defab94/ModKaratsuba.java)
- [2] Stephane Ballet, Jean Chaumine, Julia Pieltant, Matthieu Rambaud, Hugues Randriambololona, and Robert Rolland, "On the tensor rank of multiplication in finite extensions of finite fields and related issues in algebraic geometry," Moscow Mathematical Journal, Vol. 21, No. 4, pp. 653-702 (2021), composite tower and rank-99 $\mathbb{F}_{2^{24}}$ interpolation bounds. [arXiv:1906.07456](https://arxiv.org/abs/1906.07456)
- [3] Magnus Gausdal Find and Rene Peralta, "Better Circuits for Binary Polynomial Multiplication," IEEE Transactions on Computers, Vol. 68, No. 4, pp. 624-630 (2019), minimum-AND `XAG` polynomial multipliers. [usnistgov/Circuits@12030e31](https://github.com/usnistgov/Circuits/tree/12030e31)
- [4] Joan Boyar and Magnus Gausdal Find, "The Multiplicative Complexity of Vector Valued Boolean Functions," Theoretical Computer Science, Vol. 720, pp. 36-46 (2018), Theorem 1 linear-code quadratic broadcast bounds and symplectic rank. [arXiv:1407.6169](https://arxiv.org/abs/1407.6169)
- [5] Brittanney Amento, Martin Roetteler, and Rainer Steinwandt, "Efficient quantum circuits for binary elliptic curve arithmetic: reducing T-gate complexity," Quantum Information and Computation, Vol. 13, No. 7-8 (2013), Section 2.3 Itoh-Tsujii Frobenius inversion. [arXiv:1209.6348](https://arxiv.org/abs/1209.6348)
- [6] Tanuj Khattar, Noah Shutty, Craig Gidney, Adam Zalcman, Noureldin Yosri, Dmitri Maslov, Ryan Babbush, and Stephen P. Jordan, "Verifiable Quantum Advantage via Optimized DQI Circuits" (2025), `GF2MulMBUC` zero-Toffoli measurement uncomputation. [arXiv:2510.10967](https://arxiv.org/abs/2510.10967)
- [7] Google Qualtran Binary Extension-Field Multiplication, Squaring, and Itoh-Tsujii Inversion Bloqs (`GF2Multiplication` and `GF2Inverse`). [quantumlib/Qualtran@f559b12a (gf2_multiplication.py)](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/gf_arithmetic/gf2_multiplication.py); [gf2_inverse.py](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/gf_arithmetic/gf2_inverse.py)
