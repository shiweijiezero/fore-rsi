<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Tile-Aligned Grouped GEMMs and Redundant Expert Load Balancing Optimize Sparse MoE Serving

TL;DR: Pairing contiguous or masked tile-aligned Grouped GEMMs (`DeepGEMM` / `MegaBlocks`) with periodic redundant-expert replication and LPT bin packing (`EPLB`) eliminates both launch-fragmentation overhead and hot-expert straggler stalls across Expert-Parallel GPUs.

## Background and Motivation

Sparse Mixture-of-Experts (MoE) models route each token to top-$k$ of $E$ experts (for example, $k = 8$ out of $E = 256$ routed experts in DeepSeek-V3 [1]). Executing each local expert as an independent small GEMM launches dozens of tiny kernels with heavy Tensor-Core tile padding waste. At multi-GPU Expert Parallelism (EP) scale, skewed token routing piles traffic onto a small subset of hot experts, causing every rank to wait at the combine barrier for the slowest overloaded GPU.

MegaBlocks [4], DeepGEMM [3], SGLang's fused MoE kernels [5], and DeepSeek-V3's Expert Parallelism Load Balancer (`EPLB` [1, 2]) address both kernel efficiency and distributed skew.

## Principles and Analysis

### Contiguous vs Masked Grouped GEMM Layouts

Grouped GEMM fuses all local experts into one persistent kernel launch in two complementary memory layouts [3, 4]:

- Contiguous layout (prefill and large batches): Tokens are permuted by expert ID and padded to the GEMM $M$-tile multiple $B_M$ (typically 64 or 128 on Hopper FP8 Tensor Cores). This layout maximizes Tensor-Core utilization when average tokens per local expert exceed $B_M$.
- Masked layout (CUDA-Graphed low-batch decode): Each expert owns a fixed-capacity slot array plus a device-side token count array `masked_m[e]`. The persistent kernel skips empty tiles dynamically on device without host synchronization, making Grouped GEMM 100% compatible with static CUDA Graph capture [3].

### Redundant-Expert Replication and LPT Packing (`EPLB`)

Let logical expert $e \in \{1, \dots, E\}$ receive empirical token load $w_e$ over a sliding window, and allocate $P > E$ physical expert slots across $G$ EP GPUs ($P - E$ redundant slots) [1, 2]:

1. Greedy replication: Start with $r_e = 1$ replica per logical expert; repeat $P - E$ times adding one replica to $\arg\max_e (w_e / r_e)$, equalizing per-replica load $\tilde{w}_e = w_e / r_e$.
2. Longest-Processing-Time (LPT) packing: Sort the $P$ physical replicas in descending order of $\tilde{w}_e$ and assign each replica to the GPU (respecting node-group locality in hierarchical EP) that currently holds the lowest total load and has remaining slot capacity [2].
3. At runtime, map each logical expert ID evenly across its $r_e$ physical replicas (`topk_ids_logical_to_physical` [2]).

## Method and Implementation

1. Route prefill batches through contiguous Grouped GEMM (`DeepGEMM` contiguous mode [3] or `fused_moe_kernel` [5]) and low-batch graphed decode through masked Grouped GEMM so no host-device sync breaks CUDA Graph replay.
2. Collect exponentially smoothed per-expert token counts asynchronously on device, run `rebalance_experts` [2] periodically in the background, and swap physical expert placements cleanly at step boundaries.
3. Gate `EPLB` replication by the active Roofline regime: at very low batch sizes where every active local expert receives only 1 to 4 tokens and latency is dominated by reading expert weights from HBM, replicating hot experts adds extra weight bytes to HBM without reducing the critical-path weight read; enable redundant slots once concurrency is high enough that hot-expert compute or dispatch skew actually bottlenecks the step.

## Experimental Setup

DeepSeek-V3 [1] deployed 256 routed experts (plus 1 shared expert, top-8 routing) across prefill (EP32 with 32 redundant experts) and decode (EP320 with 64 redundant experts) clusters using `DeepGEMM` [3] and `EPLB` [2]. MegaBlocks [4] benchmarked block-sparse Grouped GEMMs against drop-token MoE implementations on NVIDIA A100 GPUs.

## Results

Block-sparse Grouped GEMMs in MegaBlocks achieved 1.4x to 4x speedups over padded or token-dropping MoE baselines without dropping tokens [4]. Combining `DeepGEMM` FP8 Grouped GEMMs with redundant-expert `EPLB` balanced cross-GPU expert loads and reduced straggler stalls across large-scale DeepSeek-V3 deployments [1, 2, 3].

## Applicability and Boundaries

Apply Grouped GEMM to every sparse MoE serving deployment, and apply `EPLB` redundant placement on multi-GPU EP clusters serving medium-to-high concurrency workloads with skewed domain routing.

Two physical boundaries apply:

- HBM capacity budget: Each redundant physical expert replica consumes full FFN weight memory on its host GPU, directly shrinking available KV cache capacity; verify net goodput gain after accounting for reduced KV headroom.
- Low-batch decode weight-bandwidth regime: When $B \cdot k / E_{\text{local}} \ll B_M$, wide $M$-tiles waste zero-padded compute and extra replicas inflate weight reads; use narrow masked decode tiles ($B_M = 16$ or $32$) and disable unnecessary replication.

## Pitfalls and Troubleshooting

### Over-Widening Decode MoE Tiles

Using prefill-tuned $B_M = 64$ or $128$ tiles during low-batch decode pads 5-token experts up to 64 rows, wasting over 90% of Tensor-Core work. Dispatch separate tile configurations for low-batch masked decode versus high-batch contiguous prefill.

### Rebalancing Too Frequently

Triggering `EPLB` weight migrations every few seconds stalls serving traffic and chases short-term batch noise. Smooth expert load counts over minutes (or thousands of steps) and migrate weights asynchronously only when max-to-mean GPU load imbalance crosses a clear threshold.

## Related Work

- Pair Grouped GEMM tile choices with general Roofline and Stream-K principles in [layout-aware-operator-fusion-and-persistent-tile-scheduling](../kernel-design/layout-aware-operator-fusion-and-persistent-tile-scheduling.md).
- Pair masked decode MoE execution with shared-pool CUDA Graphs in [workload-aligned-cuda-graph-bucketing-and-pool-lifetimes](../compiler-runtime/workload-aligned-cuda-graph-bucketing-and-pool-lifetimes.md).

## References

- [1] DeepSeek-AI, "DeepSeek-V3 Technical Report" (2024), Sections 2.1.2 and 3.2.2 redundant expert deployment. [arXiv:2412.19437](https://arxiv.org/abs/2412.19437)
- [2] DeepSeek-AI Expert Parallelism Load Balancer (`rebalance_experts` global and hierarchical LPT packing). [deepseek-ai/EPLB@d52c72d5 (eplb.py)](https://github.com/deepseek-ai/EPLB/blob/d52c72d5/eplb.py); [sgl-project/sglang@75fada63 (expert_location_dispatch.py)](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/eplb/expert_location_dispatch.py)
- [3] DeepSeek-AI Contiguous and Masked FP8 Grouped GEMM Kernels. [deepseek-ai/DeepGEMM@09e7d8e7 (sm90_fp8_gemm_1d2d.cuh)](https://github.com/deepseek-ai/DeepGEMM/blob/09e7d8e7/deep_gemm/include/deep_gemm/impls/sm90_fp8_gemm_1d2d.cuh)
- [4] Trevor Gale, Deepak Narayanan, Cliff Young, and Matei Zaharia, "MegaBlocks: Efficient Sparse Training with Mixture-of-Experts," Proceedings of MLSys (2023). [arXiv:2211.15841](https://arxiv.org/abs/2211.15841)
- [5] SGLang Fused Triton MoE Grouped GEMM and Biased Top-K Router Kernels (`fused_moe_kernel`, `moe_fused_gate`). [sgl-project/sglang@75fada63 (fused_moe_triton_kernels.py)](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/kernels/ops/moe/fused_moe_triton_kernels.py)
