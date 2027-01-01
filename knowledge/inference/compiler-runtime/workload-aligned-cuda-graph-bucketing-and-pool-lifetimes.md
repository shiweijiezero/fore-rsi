<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Align Static Device-Graph Batch Buckets to Traffic Quantiles and Share Pool Lifetimes

TL;DR: Capturing CUDA Graphs in strictly descending batch-size order onto one shared `graph_pool_handle`, spacing buckets tightly around active traffic quantiles, and precapturing metadata glue graphs eliminates kernel-launch CPU bottlenecks without wasting gigabytes of HBM or triggering mid-traffic capture stalls.

## Background and Motivation

Autoregressive LLM decode steps launch hundreds of tiny kernels per token, so Python dispatch and driver launch overhead easily dominates short-batch latency. Static device graphs (`torch.cuda.CUDAGraph`) replay an entire forward pass in a single driver submission, but naive capture strategies fail in two ways: capturing dense linear ladders with private memory pools consumes gigabytes of HBM (starving the KV cache), whereas coarse power-of-two ladders pad a 35-request batch up to 64 and waste 45% of compute and bandwidth.

SGLang [1], vLLM V1 [2], and PyTorch's graph memory pool specification [3] solve this trade-off with descending shared-pool capture and workload-aligned bucket schedules.

## Principles and Analysis

### Descending Shared-Pool Memory Aliasing

A CUDA Graph freezes virtual memory addresses allocated during capture. When graphs $G_{B_1}, G_{B_2}, \dots, G_{B_m}$ share one `torch.cuda.graph_pool_handle` [3] and are captured in strictly descending batch order $B_1 > B_2 > \dots > B_m$:

1. Capturing the largest bucket $B_1$ first allocates the peak activation arena once.
2. Each smaller bucket $B_k < B_1$ reuses existing slabs inside that same pool instead of fragmenting or extending HBM reservations.
3. Total activation pool memory stays bounded by $O(M(B_1))$ rather than $\sum_{k=1}^m M(B_k)$.

### Quantile-Aligned Bucket Spacing

Given an empirical batch-size distribution $P(B)$ during steady-state serving, padding a real batch of size $b$ up to the next captured bucket $B_k \ge b$ incurs expected padding fraction $\mathbb{E}[(B_k - b) / b]$. Placing dense steps at low concurrency (for example, `1, 2, 4, 8, 12, 16, 24, 32`) where single-request TPOT is most sensitive, moderate steps across the active concurrency band (`40, 48, 56, 64, 80, 96, 128`), and dropping unused upper buckets above the per-rank concurrency cap cuts both startup time and expected padding waste simultaneously [1, 2].

## Method and Implementation

1. Allocate static input, position, slot-mapping, and output buffers sized to $B_{\max}$ once at engine startup; replay smaller bucket $B_k$ using tensor slices `buf[:B_k]` backed by identical base pointers.
2. Create one `pool = torch.cuda.graph_pool_handle()` and iterate `for bs in sorted(buckets, reverse=True):` during warmup and capture [1, 2, 3].
3. Keep dynamic attention metadata (such as paged KV block tables and sequence lengths) in fixed-address device buffers updated asynchronously before `graph.replay()`, or split around variable-shape attention using piecewise CUDA Graphs (`PrefillCudaGraphRunner` [1], vLLM V1 piecewise compilation [2]).
4. Precapture all auxiliary glue or speculative-step graphs at boot so live traffic never triggers synchronous lazy graph capture mid-request.

## Experimental Setup

Descending shared-pool ladders and piecewise prefill graphs are implemented in SGLang (`DecodeCudaGraphRunner`, `PrefillCudaGraphRunner` [1]) and vLLM V1 (`GPUModelRunner.capture_model` [2]) on top of PyTorch's `torch.cuda.graph_pool_handle` memory allocator [3].

## Results

Sharing one memory pool across descending batch buckets eliminates per-bucket activation duplication (saving gigabytes of HBM for KV cache capacity), while pruning unreachable upper buckets cuts server startup capture time linearly with bucket count and avoids mid-traffic capture stalls [1, 2].

## Applicability and Boundaries

Use shared-pool descending CUDA Graphs for all latency-sensitive autoregressive decode loops and fixed-shape speculative verification steps.

Two boundaries govern graph capture:

- Memory reclamation on deletion: Because PyTorch's graph pool retains underlying allocations until every graph referencing that pool is destroyed and `torch.cuda.empty_cache()` runs, freeing one bucket out of a shared pool reclaims 0 bytes until the entire pool is released [3].
- Dynamic control flow: Operations with data-dependent shapes or host synchronization (`tensor.item()`, `.cpu()`, dynamic Python branches) fail graph capture and must either run outside piecewise graph boundaries or be rewritten as branchless masked device kernels.

## Pitfalls and Troubleshooting

### Capturing in Ascending Order

Capturing `bs = 1` first and `bs = 256` last forces the allocator to split small blocks early and reserve additional segments for larger buckets, inflating peak HBM usage compared to strictly descending capture.

### Overwriting Static Graph Buffers Before Prior Replay Completes

If the host writes next-step metadata into shared graph input buffers on a different stream without an event dependency, it races with the in-flight graph replay and silently corrupts attention outputs. Use double-buffered input slots or record a lightweight stream event before mutating static graph inputs.

### Leaving Padded Dummy Slots Pointing at Live KV Pages

When padding a batch of size $b$ up to bucket $B_k$, padded rows must point to a dedicated scratch/sentinel KV slot (never slot 0 of a real active request) so padded stores do not overwrite valid cached tokens.

## Related Work

- Pair CUDA Graph replay with host-device step overlap in [zero-overhead-host-overlap-and-incremental-detokenization](../host-streaming/zero-overhead-host-overlap-and-incremental-detokenization.md).
- Pair decode graph buckets with absorbed MLA kernels in [absorbed-mla-and-quantized-kv-layout-matching](../attention-state/absorbed-mla-and-quantized-kv-layout-matching/absorbed-mla-and-quantized-kv-layout-matching.md).

## References

- [1] SGLang Descending Shared-Pool Decode, Metadata Glue, and Piecewise Prefill CUDA Graph Runners (`DecodeCudaGraphRunner` and `PrefillCudaGraphRunner`). [sgl-project/sglang@75fada63 (decode_cuda_graph_runner.py)](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/model_executor/runner/decode_cuda_graph_runner.py); [prefill_cuda_graph_runner.py](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/model_executor/runner/prefill_cuda_graph_runner.py)
- [2] vLLM V1 CUDA Graph Bucketing and Piecewise Compilation Architecture. [vllm-project/vllm@a29e776c](https://github.com/vllm-project/vllm/tree/a29e776c)
- [3] PyTorch CUDA Graph Memory Pool Lifetime Specification (`torch.cuda.graph_pool_handle`). [PyTorch CUDA Graphs Documentation](https://pytorch.org/docs/stable/notes/cuda.html#graph-memory-management)
