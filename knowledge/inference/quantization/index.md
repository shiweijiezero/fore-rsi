<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Quantization
- [Orthogonal Hadamard Rotations and Hessian-Weighted Block Quantization Suppress Activation Outliers](outlier-rotation-and-hessian-aware-block-quantization.md): Fusing randomized orthogonal Hadamard rotations offline into RMSNorm-adjacent weight matrices spreads systematic channel outliers across all dimensions at near-zero runtime cost, while damped Cholesky-GPTQ and fine-grained 128-element block scaling preserve 4-bit and 8-bit LLM accuracy.
