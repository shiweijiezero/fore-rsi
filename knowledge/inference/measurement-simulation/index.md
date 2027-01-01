<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Measurement Simulation
- [Teacher-Forced Forward KL Divergence and Tail-Spike Gating Certify Lossless Serving Optimizations](teacher-forced-kl-parity-verification.md): Auditing optimized inference kernels with teacher-forced full-vocabulary forward KL divergence (or Schulman's unbiased non-negative `k3` estimator when only sampled log-probabilities are available) and gating on both `mean_kl` and `max_kl` catches localized silent corruption while ignoring benign greedy tie-flips.
