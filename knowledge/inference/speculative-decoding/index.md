<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Speculative Decoding
- [Confidence-Pruned Draft Trees and Width-Scaled Verification Maximize Speculative Speedup](expected-speedup-adaptive-draft-trees-and-fused-rejection.md): Dynamically shaping speculative draft trees from cumulative draft-model confidence (`EAGLE-2`), verifying packed tree branches in one lossless multi-round rejection kernel (`SpecInfer`), and tapering draft width as batch concurrency approaches the GPU compute ridge prevent speculative decoding from turning into a net slowdown at high batch sizes.
