<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Finite Field And Decoder Synthesis
- [Composite Tower-Field Bilinear Rank and Zero-Ancilla Modular Karatsuba Cut GF(2^m) Toffolis](tower-field-bilinear-rank-and-karatsuba-gf2m-multiplication.md): Binary extension-field multiplication over $\mathbb{F}_{2^m}$ has no integer carry chains, so zero-work-ancilla modular Karatsuba (`QMKMBP`) drops schoolbook $m^2$ Toffolis to $O(m^{\log_2 3})$ in strictly $3m$ wires, composite tower factorizations cut $\mathbb{F}_{2^{12}}$ to 54 Toffolis via recursive quadratic Karatsuba or 42 bilinear ANDs via 7-point Lagrange interpolation over $\mathbb{F}_8$, and Itoh-Tsujii inversion uses zero-Toffoli Frobenius squarings.
