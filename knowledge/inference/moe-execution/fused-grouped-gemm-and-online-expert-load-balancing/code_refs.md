<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Code References: Tile-Aligned Grouped GEMMs, Roofline-Gated EPLB, and BF16-Parity Fused Quantization

## Upstream Repository Coordinates

| Component | Repository & Pinned Commit | Relative Module Path | Primary Symbols |
| --- | --- | --- | --- |
| Contiguous & masked Grouped GEMM | [deepseek-ai/DeepGEMM@09e7d8e7](https://github.com/deepseek-ai/DeepGEMM/blob/09e7d8e7/deep_gemm/include/deep_gemm/impls/sm90_fp8_gemm_1d2d.cuh) | `deep_gemm/include/deep_gemm/impls/sm90_fp8_gemm_1d2d.cuh` | `sm90_fp8_gemm_1d2d` |
| Triton masked / fused MoE runner & router gate | [sgl-project/sglang@75fada63](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/kernels/ops/moe/fused_moe_triton_kernels.py) | `python/sglang/kernels/ops/moe/fused_moe_triton_kernels.py`, `python/sglang/kernels/ops/moe/moe_fused_gate.py` | `fused_moe_kernel`, `moe_fused_gate` |
| Online `EPLB` greedy max-quotient & LPT packing | [deepseek-ai/EPLB@d52c72d5](https://github.com/deepseek-ai/EPLB/blob/d52c72d5/eplb.py) | `eplb.py`, `python/sglang/srt/eplb/expert_location_dispatch.py` | `rebalance_experts` |
| BF16-parity fused clamped SwiGLU + dynamic INT8 quant | [sgl-project/sglang@75fada63](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/layers/quantization/int8_kernel.py) | `python/sglang/kernels/ops/quantization/int8_kernel.py` | `per_token_quant_int8`, `fused_silu_mul_clamp_quant_int8` |
| Approximate C++ `nopack` kernel counterexample | [MetaX-MACA/mcoplib@39511c53](https://github.com/MetaX-MACA/mcoplib/blob/39511c53/op/sglang/csrc/quantization/int8_quant_kernels.cu) | `op/sglang/csrc/quantization/int8_quant_kernels.cu` | `fused_silu_mul_dq_nomask_quant_nopack` |
