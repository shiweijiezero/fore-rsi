<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Catalytic Phase-Gradient Registers, Hamming-Weight Coalescing, and Piecewise Polynomials Compress Rotation Synthesis

TL;DR: Replacing repeated arbitrary-angle $R_z(\theta)$ Clifford+$T$ synthesis with modular additions into a reusable catalytic phase-gradient state $|\mathrm{grad}_b\rangle$, coalescing $m$ equal-angle rotations into $\lfloor \log_2 m \rfloor + 1$ rotations via Hamming-weight addition, and evaluating smooth diagonal phases via piecewise minimax polynomials cut fault-tolerant $T$-count by 3x to 10x.

## Background and Motivation

Synthesizing an arbitrary continuous $R_z(\theta)$ gate to precision $\epsilon$ in Clifford+$T$ costs roughly $3 \log_2(1/\epsilon)$ $T$ gates via Ross-Selinger gridsynth (or $0.56 \log_2(1/\epsilon) + 5.3$ $T$ gates via mixed diagonal fallback [4]). In quantum chemistry (Givens rotations [3]), QAOA, QFT, and real-space Coulomb simulation [5], executing hundreds of rotations independently burns tens of thousands of $T$ gates.

Gidney [1], Sanders et al. [2], and Google Qualtran [7] replace direct single-qubit synthesis with three reusable phase-kickback primitives.

## Principles and Analysis

### Catalytic Phase-Gradient Kickback

Prepare once a reusable $b$-qubit phase-gradient catalyst state [1, 2]:

$$
|\mathrm{grad}_b\rangle = \frac{1}{\sqrt{2^b}} \sum_{k=0}^{2^b - 1} e^{-2\pi i k / 2^b} |k\rangle
$$

Because $|\mathrm{grad}_b\rangle$ is an eigenstate of modular addition $|k\rangle \mapsto |(k + w) \bmod 2^b\rangle$ with eigenvalue $e^{+2\pi i w / 2^b}$, adding any coherent $b$-bit integer register $|w\rangle$ into $|\mathrm{grad}_b\rangle$ kicks back the exact phase $e^{2\pi i w / 2^b}$ while leaving $|\mathrm{grad}_b\rangle$ completely unentangled and reusable across the entire algorithm:

- One unconditional $b$-bit rotation costs $b - 1$ Toffolis ($4(b - 1)$ $T$ gates via temporary-AND `Add`) instead of full $R_z$ synthesis.
- One controlled rotation (`ControlledAddOrSubtract` [2, 3]) costs $b - 1$ Toffolis via bipolar target-CX conjugation, or $2b - 1$ Toffolis for standard controlled addition.

### Hamming-Weight Coalescing for Equal-Angle Rotations

When $m$ qubits simultaneously receive the same angle $R_z(\theta)$ (for example, QAOA mixer or uniform Trotter layers [1]), compute their binary Hamming weight $h = \sum_{j=0}^{m-1} q_j$ into a $(\lfloor \log_2 m \rfloor + 1)$-bit register using $m - w_H(m)$ temporary-AND adders, apply only $\lfloor \log_2 m \rfloor + 1$ rotations $R_z(2^r \theta)$ to the binary weight bits, and uncompute the weight register at $0$ $T$ gates via $X$-basis measurement (`HammingWeightPhasing` [1, 7]). For $m = 15$ ($w_H(15) = 4$), 15 rotations collapse to $11$ temp-ANDs ($44\,T$) plus $4$ rotations instead of $15$ full rotations.

### Piecewise Minimax Polynomial Phasing

For smooth scalar functions such as $1 / \sqrt{x}$ or $\arcsin(x)$ over domain $[a, b]$, partition the domain into $2^p$ intervals, load low-degree Remez minimax polynomial coefficients via `SelectSwapQROM`, evaluate the polynomial via fixed-point Horner multiply-accumulate, and add the result into $|\mathrm{grad}_b\rangle$ [5, 6, 7]. This replaces deep iterative Newton-Raphson division circuits with a handful of coherent multiplications.

## Method and Implementation

1. Allocate one $b$-qubit `PhaseGradientState` [7] sized to the worst-case phase precision $b = \lceil \log_2(2\pi / \epsilon_{\text{rot}}) \rceil$ once at the start of the algorithm, and thread it read-only through every rotation stage (`AddIntoPhaseGrad`, `QFTPhaseGradient` [7]).
2. Whenever $m \ge 4$ simultaneous qubits share one angle $\theta$, dispatch `HammingWeightPhasing` [7] to coalesce them before synthesizing the $\lfloor \log_2 m \rfloor + 1$ power-of-two angles.
3. For smooth diagonal oracles, fit Remez polynomials offline (`build_qrom_data_for_poly_fit` [7]) sized just tightly enough to meet the target algorithm error budget rather than over-allocating mantissa bits.

## Experimental Setup

Gidney [1], Sanders et al. [2], and Lee et al. [3] analyzed catalytic phase-gradient addition and Hamming-weight phasing (implemented in Qualtran [7]); Rubin et al. [5] and Haner et al. [6] evaluated piecewise polynomial approximations for $1 / \sqrt{x}$ and transcendental arithmetic.

## Results

| Rotation Workload | Direct $R_z$ Synthesis | Catalytic Gradient / Coalescing | Net $T$-Gate Reduction |
| --- | --- | --- | --- |
| $m = 15$ equal-angle $R_z(\theta)$ ($28\,T$/rot) [1] | $15 \times 28 = 420\,T$ | $11$ temp-ANDs ($44\,T$) + $4$ rots ($112\,T$) = $156\,T$ | $-62.9\%$ |
| 150 controlled 7-bit Givens rotations [3] | $150 \times 7$ controlled $R_z$ ($\sim 31,500\,T$) | 1 $|\mathrm{grad}_7\rangle$ + $150 \times 13$ Toffolis ($7,800\,T$) | $-75.2\%$ |

## Applicability and Boundaries

Use catalytic phase-gradient addition when an algorithm executes many arbitrary-angle rotations ($M \gtrsim 10$) at precision $b \in [6, 32]$ bits and can spare $b$ persistent catalyst qubits.

Keep two crossover boundaries in mind:

- Isolated rotations ($M \le 3$): Preparing $|\mathrm{grad}_b\rangle$ itself requires $b$ qubits and one-time QFT/rotation preparation; for just one or two isolated $R_z(\theta)$ gates, direct gridsynth or fallback synthesis [4] is cheaper.
- Precision over-budgeting: Every extra bit of $b$ adds one Toffoli to every phase addition; calibrate $b$ directly from total circuit error budget $\epsilon_{\text{total}} / M$ rather than defaulting to 32 or 64 bits.

## Pitfalls and Troubleshooting

### Corrupting the Catalyst State With Non-Modular Overflow

Adding into $|\mathrm{grad}_b\rangle$ must wrap strictly modulo $2^b$ (dropping the top carry out). Letting an overflow carry entangle an external qubit with $|\mathrm{grad}_b\rangle$ destroys the eigenstate property and corrupts every subsequent rotation using the catalyst.

### Ignoring Uncomputation Cost of Temporary Hamming-Weight Carries

Hamming-weight coalescing achieves its 4-$T$-per-AND cost only when intermediate adder carries are uncomputed via zero-$T$ $X$-basis measurement (`MBUC`). Using unitary adjoint Toffolis instead doubles the non-Clifford cost of the weight tree.

## Related Work

- Pair phase-gradient additions with $(b - 1)$-Toffoli temporary-AND and bipolar controlled adders in [gidney-temporary-and-mbuc-and-bipolar-adders](gidney-temporary-and-mbuc-and-bipolar-adders.md).
- Load piecewise polynomial coefficient tables efficiently using [qrom-select-swap-and-measurement-unlookup](qrom-select-swap-and-measurement-unlookup.md).

## References

- [1] Craig Gidney, "Halving the cost of quantum addition," Quantum 2, 74 (2018), catalytic phase-gradient addition and Hamming-weight phasing. [arXiv:1709.06648](https://arxiv.org/abs/1709.06648)
- [2] Yuval R. Sanders, Dominic W. Berry, Pedro C. S. Costa, Louis W. Tessler, Nathan Wiebe, Craig Gidney, Hartmut Neven, and Ryan Babbush, "Compilation of Fault-Tolerant Quantum Heuristics for Combinatorial Optimization," PRX Quantum 1, 020312 (2020), Appendix A addition into phase-gradient registers. [arXiv:2007.07391](https://arxiv.org/abs/2007.07391)
- [3] Joonho Lee, Dominic W. Berry, Craig Gidney, William J. Huggins, Jarrod R. McClean, Nathan Wiebe, and Ryan Babbush, "Even More Efficient Quantum Computations of Chemistry Through Tensor Hypercontraction," PRX Quantum 2, 030305 (2021), phase-gradient Givens rotation synthesis $(2\beta - 1)$ Toffolis. [arXiv:2011.03494](https://arxiv.org/abs/2011.03494)
- [4] Vadym Kliuchnikov, Kristin Lauter, Romy Minko, Adam Paetznick, and Christophe Petit, "Shorter quantum circuits via single-qubit gate approximation," Quantum 7, 1208 (2023), mixed diagonal-fallback rotation cost $0.56 \log_2(1/\epsilon) + 5.3$ $T$. [arXiv:2203.10064](https://arxiv.org/abs/2203.10064)
- [5] Nicholas C. Rubin, Dominic W. Berry, Alina Kononov, Fionn D. Malone, Tanuj Khattar, Alec White, Joonho Lee, Hartmut Neven, Ryan Babbush, and Andrew D. Baczewski, "Quantum computation of stopping power for inertial fusion target design," PNAS Vol. 121, No. 23 (2024), inverse-square-root Coulomb phasing and piecewise polynomial approximations. [arXiv:2308.12352](https://arxiv.org/abs/2308.12352)
- [6] Thomas Haner, Martin Roetteler, and Krysta M. Svore, "Optimizing Quantum Circuits for Arithmetic" (2018), piecewise polynomial approximation and Remez coefficient tables. [arXiv:1805.12445](https://arxiv.org/abs/1805.12445)
- [7] Google Qualtran Phase-Gradient, QFT-Gradient, Hamming-Weight Phasing, and Piecewise Inverse-Sqrt Bloqs. [quantumlib/Qualtran@f559b12a (phase_gradient.py)](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/rotations/phase_gradient.py); [hamming_weight_phasing.py](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/rotations/hamming_weight_phasing.py); [qft_phase_gradient.py](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/qft/qft_phase_gradient.py); [inverse_sqrt.py](https://github.com/quantumlib/Qualtran/blob/f559b12a/qualtran/bloqs/chemistry/trotter/grid_ham/inverse_sqrt.py)
