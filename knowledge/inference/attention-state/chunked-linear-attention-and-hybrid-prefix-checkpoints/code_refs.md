<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Code References: Chunked WY Linear-Attention Updates and Asymmetric Mixed-Precision Verification

## Upstream Repository Coordinates

| Component | Repository & Pinned Commit / PR | Relative Module Path | Primary Symbols |
| --- | --- | --- | --- |
| Chunkwise WY gated delta prefill | [fla-org/flash-linear-attention@68faca89](https://github.com/fla-org/flash-linear-attention/blob/68faca89/fla/ops/gated_delta_rule/chunk.py) | `fla/ops/gated_delta_rule/chunk.py` | `chunk_gated_delta_rule_fwd` |
| Inter-chunk recurrent state propagation | [fla-org/flash-linear-attention@68faca89](https://github.com/fla-org/flash-linear-attention/blob/68faca89/fla/ops/common/chunk_delta_h.py) | `fla/ops/common/chunk_delta_h.py` | `chunk_gated_delta_rule_fwd_h` |
| Fused KDA / GatedDelta speculative chain verify | [sgl-project/sglang#55489](https://github.com/sgl-project/sglang/pull/55489) | `python/sglang/kernels/ops/attention/linear/fused_kda_conv_recurrent_verify.py` | `fused_kda_conv_gating_verify_kernel`, `_maca_kda_conv_wy6_precompute_kernel`, `_maca_kda_wy6_state_decoupled_mc_kernel` |
| Compact rank-1 post-verification state commit & conv scatter | [sgl-project/sglang@75fada63](https://github.com/sgl-project/sglang/tree/75fada63/python/sglang/srt/distributed/device_communicators) | `python/sglang/srt/distributed/device_communicators/mx1_p2p_island.cuh`, `python/sglang/kernels/ops/mamba/mamba_state_scatter_triton.py` | `apply_remote_verify_commits_4way_bf16_kernel`, `fused_conv_window_scatter_multi` |
| Hybrid strided prefix state pool & radix tree | [sgl-project/sglang@75fada63](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/mem_cache/radix_cache.py) | `python/sglang/srt/mem_cache/radix_cache.py`, `python/sglang/srt/mem_cache/memory_pool.py` | `RadixCache`, `HybridLinearKVPool` |
