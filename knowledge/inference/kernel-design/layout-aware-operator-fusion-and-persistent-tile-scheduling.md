<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Single-Pass Epilogue Fusion, Occupancy Bounds, and Stream-K Scheduling Eliminate HBM and Wave Cliffs

TL;DR: Fusing memory-bound elementwise chains (residual-add, RMSNorm, RoPE, and dynamic quantization) into single HBM passes, respecting per-SM register and shared-memory occupancy cliffs, and using persistent Stream-K work decomposition eliminate wasted memory round-trips and tail-wave GPU idle time.

## Background and Motivation

Modern LLM layers interleave heavy matrix multiplications with memory-bound operations (residual additions, RMSNorm, SiLU-gating, RoPE, and FP8/INT8 group quantization). Launching each elementwise operator separately writes and re-reads the exact same activation tensor across HBM multiple times, wasting bandwidth and kernel-launch overhead. Meanwhile, data-parallel GEMM tiling suffers severe wave quantization whenever the number of output tiles $T_{\text{out}}$ is slightly above a multiple of the GPU's Streaming Multiprocessor count $N_{\text{SM}}$, leaving most SMs idle during the final wave [3].

## Principles and Analysis

### Single-Pass Fusion and Online Normalization

An unfused chain of $K$ memory-bound operators on an $M$-byte activation tensor transfers $2 K M$ bytes across HBM. Fusing the chain into one register-resident kernel reduces traffic to $2 M$ bytes (a $K\times$ bandwidth reduction) provided intermediate state fits in registers or on-chip SRAM [4, 5]. For reduction-dependent kernels such as attention, Milakov and Gimelshein's single-pass online softmax [2] and FlashAttention-2's SRAM tiling [1] maintain running row maxima $m_i$ and rescaled denominators $\ell_i$ in registers, avoiding materialization of $O(N^2)$ attention matrices in HBM.

### Dual-Constraint Occupancy Cliffs

On any GPU architecture with per-SM register file $R_{\text{SM}}$ (for example, 65,536 32-bit registers per SM on NVIDIA Hopper) and configurable shared memory $S_{\text{SM}}$, the maximum resident thread blocks (CTAs) per SM is bounded jointly by both budgets:

$$
N_{\text{CTA/SM}} = \min\!\left(\left\lfloor \frac{R_{\text{SM}}}{R_{\text{CTA}}} \right\rfloor,\; \left\lfloor \frac{S_{\text{SM}}}{S_{\text{CTA}}} \right\rfloor,\; N_{\text{CTA,hw}}\right)
$$

Crossing $0.5\,S_{\text{SM}}$ or $0.5\,R_{\text{SM}}$ by even one kilobyte or a handful of registers drops resident CTAs per SM from 2 to 1 (a discrete 50% occupancy cliff), exposing latency stalls on memory-bound kernels.

### Persistent Stream-K Wave Elimination

When a classic output-stationary GEMM splits $T_{\text{out}}$ tiles across $N_{\text{SM}}$ processors, wave efficiency is:

$$
\eta_{\text{wave}} = \frac{T_{\text{out}}}{N_{\text{SM}} \cdot \lceil T_{\text{out}} / N_{\text{SM}} \rceil}
$$

For $T_{\text{out}} = N_{\text{SM}} + 1$, efficiency collapses near 50%. Persistent Stream-K [3] treats all $T_{\text{out}} \times K_{\text{tiles}}$ inner-loop MAC tiles as one flat work queue divided evenly across the $N_{\text{SM}}$ persistent CTAs, combining partial accumulators only at tile boundaries and pushing wave efficiency near 100%.

## Method and Implementation

1. Fuse contiguous memory-bound epilogues (such as `residual_add + RMSNorm + per_token_group_quant_fp8` [4] or `norm + RoPE + KV scatter` [5]) so each activation tensor crosses HBM once.
2. Check compiled register usage (`ptxas --verbose` / Triton compiler metadata) and shared-memory footprint against $R_{\text{SM}}$ and $S_{\text{SM}}$ on the target GPU to avoid accidental 2-to-1 CTA occupancy cliffs.
3. For tall/skinny or medium-batch decode GEMMs where $T_{\text{out}} \in [0.5 N_{\text{SM}}, 4 N_{\text{SM}}]$, use CUTLASS Stream-K [3] or Split-K persistent scheduling rather than fixed data-parallel output tiling.

## Experimental Setup

FlashAttention-2 [1] benchmarked tiled single-pass online-softmax attention across 512 to 16K sequence lengths on NVIDIA A100 and H100 SXM5 GPUs. Stream-K [3] evaluated persistent MAC decomposition across diverse GEMM aspect ratios in CUTLASS on NVIDIA GPUs.

## Results

FlashAttention-2 reached 50% to 73% of theoretical peak FP16/BF16 Tensor-Core FLOP/s (roughly 2x faster than FlashAttention-1) by removing HBM attention-matrix round-trips and reducing non-matmul FLOPs [1]. Stream-K eliminated tail-wave cliffs on awkward GEMM shapes, achieving 1.1x to 6x speedups over data-parallel and fixed Split-K schedules when output tiles did not divide $N_{\text{SM}}$ cleanly [3].

## Applicability and Boundaries

Apply epilogue fusion, occupancy budgeting, and Stream-K scheduling across custom CUDA, HIP, and Triton LLM inference kernels.

Respect two physical boundaries:

- Register spilling under aggressive over-fusion: Fusing too many independent branches or large weight tiles into one kernel spills registers to slow local HBM (`lmem`), running slower than two clean kernels. Verify zero register spills in compiler output.
- Large compute-saturated GEMMs ($T_{\text{out}} \gg 8 N_{\text{SM}}$): When many full waves already saturate every SM, Stream-K's partial-sum reduction epilogue adds small overhead over plain data-parallel tiling; route by $(M, N, K)$ shape.

## Pitfalls and Troubleshooting

### Crossing the Half-SM Shared Memory Limit by a Few Bytes

Adding a small staging array that nudges shared memory from 49% to 52% of $S_{\text{SM}}$ cuts resident CTAs per SM in half silently. Always inspect static + dynamic shared memory bytes per block against the target GPU's exact $S_{\text{SM}}$.

### Non-Deterministic Reduction Order Under Split-K / Stream-K

Combining partial $K$-dimension tiles via unstructured floating-point `atomicAdd` makes outputs vary slightly across runs. Use deterministic ordered fixup reductions across fixed CTA peer slots when bit-level reproducibility is required.

## Related Work

- Measure whether a kernel is memory-bound or compute-bound before fusing using [roofline-and-amdahl-bottleneck-decomposition](../../general/research-and-learning/roofline-and-amdahl-bottleneck-decomposition.md).
- Apply tile-aligned kernel design to MoE experts in [fused-grouped-gemm-and-online-expert-load-balancing](../moe-execution/fused-grouped-gemm-and-online-expert-load-balancing.md).

## References

- [1] Tri Dao, "FlashAttention-2: Faster Attention with Better Parallelism and Work Partitioning," Proceedings of ICLR (2024), Sections 2-3. [arXiv:2307.08691](https://arxiv.org/abs/2307.08691); [Dao-AILab/flash-attention@1b5785c5](https://github.com/Dao-AILab/flash-attention/tree/1b5785c5)
- [2] Maxim Milakov and Natalia Gimelshein, "Online normalizer calculation for softmax" (2018), Section 3 single-pass recurrence. [arXiv:1805.02867](https://arxiv.org/abs/1805.02867)
- [3] Muhammad Osama, Duane Merrill, Cris Cecka, Michael Garland, and John D. Owens, "Stream-K: Work-centric Parallel Decomposition for Dense Matrix-Matrix Multiplication on the GPU," Proceedings of ACM SIGPLAN PPoPP, pp. 429-431 (2023), Sections 3-5. [arXiv:2301.03598](https://arxiv.org/abs/2301.03598); [NVIDIA/cutlass@9c47f15a (gemm_universal_streamk.h)](https://github.com/NVIDIA/cutlass/blob/9c47f15a/include/cutlass/gemm/kernel/gemm_universal_streamk.h)
- [4] SGLang Per-Token Group Quantization and Fused Epilogue Kernels (`per_token_group_quant_fp8`). [sgl-project/sglang@75fada63 (fp8_kernel.py)](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/kernels/ops/quantization/fp8_kernel.py)
- [5] DeepSeek-AI FlashMLA Fused Norm-RoPE-Cast Scatter and Persistent Tile Scheduler. [deepseek-ai/FlashMLA@98cea922 (fused_norm_rope_attn_rope_cast.py)](https://github.com/deepseek-ai/FlashMLA/blob/98cea922/flash_mla/fused_norm_rope_attn_rope_cast.py); [fmha_tile_scheduler.hpp](https://github.com/deepseek-ai/FlashMLA/blob/98cea922/csrc/cuda_kernels/sm100/prefill/dense/kernel/fmha_tile_scheduler.hpp)
