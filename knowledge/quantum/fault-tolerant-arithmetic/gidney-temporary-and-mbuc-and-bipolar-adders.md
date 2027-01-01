<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Temporary Logical-AND Measurement Uncomputation, Bipolar Adders, and Spooky-Pebble Bounds Cut Arithmetic T-Count

TL;DR: Replacing 7-$T$ symmetric Toffoli pairs with Gidney's 4-$T$ temporary logical-AND plus 0-$T$ $X$-basis measurement uncomputation cuts ripple-carry addition from $14n - 7$ to $4n - 4$ $T$ gates, target-CX conjugation halves controlled add-subtract cost to $n - 1$ Toffolis, and Kornerup et al.'s spooky-pebble recurrence quantifies exact width-versus-gate cliffs when carry ancillae are scarce.

## Background and Motivation

Classic Cuccaro in-place ripple-carry adders spend $2n - 1$ unitary Toffolis ($14n - 7$ $T$ gates) because every forward carry computation is uncomputed by a mirror 7-$T$ Toffoli. Controlled adders (`CAdd`) double that cost to $2n - 1$ temporary-ANDs per step, inflating schoolbook multiplication and Horner evaluation. Meanwhile, squeezing peak qubit width blindly on in-place arithmetic starves carry scratch registers and triggers quadratic carry recomputation.

Gidney [1, 4], Sanders et al. [2], Litinski [3], and Kornerup et al. [5] provide exact non-Clifford and spacetime trade-offs for fault-tolerant integer arithmetic.

## Principles and Analysis

### Temporary Logical-AND and Zero-$T$ Measurement Uncomputation (`MBUC`)

Computing $|x, y, 0\rangle \mapsto |x, y, x \wedge y\rangle$ onto a known $|0\rangle$ ancilla needs only 4 $T$ gates (`And` in Qualtran [1, 6, 7]). Whenever the parent wires $|x\rangle, |y\rangle$ remain unmutated at cleanup time, applying $H$ to the ancilla and measuring $m \in \{0, 1\}$ yields:

$$
(I \otimes I \otimes H)\sum_{x, y} \psi_{x, y} |x, y, x \wedge y\rangle = \frac{1}{\sqrt{2}}\sum_{m \in \{0, 1\}} |m\rangle \otimes \sum_{x, y} (-1)^{m(x \wedge y)} \psi_{x, y} |x, y\rangle
$$

Applying a classically conditioned Clifford $\mathrm{CZ}(x, y)$ when $m = 1$ cancels the phase $(-1)^{x \wedge y}$ at 0 $T$ gates, halving $n$-bit ripple-carry addition to $n - 1$ Toffolis ($4n - 4$ $T$ gates) using $n - 1$ temporary carry ancillae [1].

### Bipolar Controlled Add-or-Subtract in $n - 1$ Toffolis

Using two's-complement bitwise inversion $\neg(\neg b + a) \equiv b - a \pmod{2^n}$, toggling target register $b$ with controlled-`CX` gates before and after an uncontrolled $(n - 1)$-Toffoli adder implements $|s, a, b\rangle \mapsto |s, a, (b + (-1)^s a) \bmod 2^n\rangle$ in strictly $n - 1$ Toffolis (`ControlledAddOrSubtract` [2, 3, 7]), saving 50% over `CAdd`.

### Spooky-Pebble Carry Bounds and Spacetime Break-Even

When an in-place carry line of length $L = n - 1$ must be uncomputed under a tight budget of $C < L$ scratch qubits, measuring intermediate carries leaves Pauli-$Z$ "ghosts" that cannot be cleared once earlier carries are gone [5]. Minimum pebble steps obey Kornerup et al.'s Bellman recurrence [5]:

$$
T_{\text{spooky}}(0, C) = 0, \qquad T_{\text{spooky}}(1, C) = 1, \qquad T_{\text{spooky}}(L > 1, 1) = \infty
$$

$$
T_{\text{spooky}}(L, C) = \min_{1 \le k < L} \Big( k + T_{\text{spooky}}(L - k, C - 1) + T_{\text{spooky}}(k - 1, C) \Big) \qquad (2 \le C < L)
$$

At $C \ge L$, $T_{\text{spooky}}(L, C) = L$; at $C = 3$, cost grows as $\Theta(L^{3/2})$; at $C = 2$, $T_{\text{spooky}}(L, 2) = \lfloor (L + 1)^2 / 4 \rfloor = \Theta(L^2)$; and at $C = 1$, $T_{\text{spooky}}(L > 1, 1) = \infty$. Under composite spacetime cost $\mathcal{C} = Q^\alpha C_{\text{gate}}$, keeping $\Delta Q$ extra qubits across a stage to unlock MBUC lowers $\mathcal{C}$ if and only if $(Q + \Delta Q)^\alpha (C_{\text{gate}} - \Delta C_{\text{saved}}) < Q^\alpha C_{\text{gate}}$, equivalently:

$$
\frac{\Delta C_{\text{saved}}}{C_{\text{gate}}} > 1 - \left(\frac{Q}{Q + \Delta Q}\right)^\alpha \approx \alpha \frac{\Delta Q}{Q}
$$

## Method and Implementation

1. Use `Add` (`n - 1` Toffolis) and `OutOfPlaceAdder` (`n - 1` forward + `0` reverse Toffolis via MBUC) from Qualtran [7] whenever mid-circuit $X$-basis measurement and classical feed-forward `CZ` are supported.
2. Encode multiplier bits in bipolar $\pm 1$ centered representation (`ControlledAddOrSubtract` [2, 3, 7]) to halve controlled-addition Toffolis, and slice fixed-modulus multiplication into $w$-bit windowed QROM lookups ($w^\star \approx \lfloor \log_2 n \rfloor$ [4]).
3. Evaluate `T_spooky(L, C)` before reducing scratch qubit count $C$ below $L$, never starving an in-place carry line down to $C \le 2$.

## Experimental Setup

Gidney [1, 4], Sanders et al. [2], and Litinski [3] derived exact non-Clifford gate counts for temporary-AND adders, bipolar controlled add-subtract blocks, and windowed arithmetic (implemented in Qualtran [7]). Kornerup et al. [5] proved tight asymptotic and exact DP bounds for the spooky pebble game.

## Results

| 20-Bit Arithmetic Operation ($n = 20, L = 19$) | Cuccaro / Standard `CAdd` Baseline | Temporary-AND / Bipolar / Spooky-Pebble | Net Difference |
| --- | --- | --- | --- |
| Uncontrolled in-place `Add(a, b)` [1, 7] | 39 Toffolis ($273\,T$) | 19 Toffolis ($76\,T$) | $-51.3\%$ Toffolis ($-72.2\%$ $T$) |
| `OutOfPlaceAdder` + reverse cleanup [1, 7] | 39 Toffolis ($273\,T$) | 19 fwd + 0 rev = 19 Toffolis | $0$-Toffoli reverse (inputs live) |
| `ControlledAddOrSubtract(s, a, b)` [2, 3, 7] | 39 Toffolis (`CAdd`) | 19 Toffolis (target-`CX` + `Add`) | $-51.3\%$ Toffolis |
| Reverse carry uncompute ($L = 19$) [5] | 19 Toffolis ($C = 19$) | 40 ($C=4$), 50 ($C=3$), 100 ($C=2$), $\infty$ ($C=1$) | $+163\%$ to $+426\%$ cliff below $C=4$ |

## Applicability and Boundaries

Apply temporary-AND adders, bipolar controlled add-subtract, and windowed arithmetic across all fault-tolerant arithmetic circuits supporting mid-circuit measurement and classical feed-forward Clifford corrections.

Keep two hard constraints in mind:

- Strictly unitary backends: If a simulator or hardware target prohibits mid-circuit measurement and classical feed-forward `CZ`, MBUC cannot be used; fall back to unitary Cuccaro/Draper adders.
- Overwritten in-place inputs: Zero-$T$ MBUC applies ONLY to out-of-place temporary wires whose parent inputs remain intact at measurement time, never directly to an overwritten in-place sum register.

## Pitfalls and Troubleshooting

### Measuring an Overwritten In-Place Sum Register

Applying $X$-basis measurement directly to an in-place sum $|(a + b) \bmod 2^n\rangle$ collapses and destroys the overwritten input $b$ rather than uncomputing carries. Apply MBUC strictly to clean out-of-place carry or sum ancillae whose parents are still live.

### Starving Carry Scratch Space Down to $C \le 2$

Trimming 2 or 3 qubits off a large arithmetic pipeline to lower peak width $Q$ can drop carry pebbles from $C = 5$ to $C = 2$, exploding reverse carry gates by 4x to 5x and worsening total spacetime volume $Q^\alpha C_{\text{gate}}$ [5].

## Related Work

- Feed bipolar accumulators directly into [catalytic-phase-gradients-and-piecewise-polynomial-phasing](catalytic-phase-gradients-and-piecewise-polynomial-phasing.md).
- Pair windowed modular arithmetic with [qrom-select-swap-and-measurement-unlookup](qrom-select-swap-and-measurement-unlookup.md).

## References

- [1] Craig Gidney, "Halving the cost of quantum addition," Quantum 2, 74 (2018), temporary logical-AND carry unit and zero-T $X$-basis measurement uncomputation. [arXiv:1709.06648](https://arxiv.org/abs/1709.06648)
- [2] Yuval R. Sanders, Dominic W. Berry, Pedro C. S. Costa, Louis W. Tessler, Nathan Wiebe, Craig Gidney, Hartmut Neven, and Ryan Babbush, "Compilation of Fault-Tolerant Quantum Heuristics for Combinatorial Optimization," PRX Quantum 1, 020312 (2020), Section II.A.1 Algorithm 1 target-conjugated controlled add-or-subtract. [arXiv:2007.07391](https://arxiv.org/abs/2007.07391)
- [3] Daniel Litinski, "Quantum schoolbook multiplication with fewer Toffoli gates" (2024), $(w - 1)$-Toffoli bipolar controlled add-subtract multiplication. [arXiv:2410.00899](https://arxiv.org/abs/2410.00899)
- [4] Craig Gidney, "Windowed quantum arithmetic" (2019), table-lookup windowed modular addition and multiplication. [arXiv:1905.07682](https://arxiv.org/abs/1905.07682)
- [5] Niels Kornerup, Jonathan Sadun, and David Soloveichik, "Tight Bounds on the Spooky Pebble Game: Recycling Qubits with Measurements," Quantum 9, 1636 (2025), Bellman recurrence for ghost-free measurement uncomputation. [arXiv:2110.08973](https://arxiv.org/abs/2110.08973)
- [6] Ryan Babbush, Craig Gidney, Dominic W. Berry, Nathan Wiebe, Jarrod McClean, Alexandru Paler, Austin Fowler, and Hartmut Neven, "Encoding Electronic Spectra in Quantum Circuits with Linear T Complexity," Physical Review X 8, 041015 (2018), Section III.A Figure 4 4-$T$ logical AND. [arXiv:1805.03662](https://arxiv.org/abs/1805.03662)
- [7] Google Qualtran Temporary-AND, Ripple-Carry Adder, and Controlled Add-or-Subtract Bloqs (`And` and `ControlledAddOrSubtract`). [quantumlib/Qualtran@f559b12a (and_bloq.py)](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/mcmt/and_bloq.py); [addition.py](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/arithmetic/addition.py); [controlled_add_or_subtract.py](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/arithmetic/controlled_add_or_subtract.py); [rsa_mod_exp.py](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/cryptography/rsa/rsa_mod_exp.py)
