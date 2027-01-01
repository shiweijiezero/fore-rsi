<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Radix Prefix Caching, Layer-Pipelined Prefetch, and Query-Aware Page Selection Scale Long-Context KV Caches

TL;DR: Sharing immutable prompt prefixes in a reference-counted radix tree eliminates redundant prefill compute, while layer-pipelined host-to-device KV prefetching and Quest bounding-box page selection cut long-context decode bandwidth without discarding mid-context needles.

## Background and Motivation

Multi-turn chats, agent tool-use trajectories, and few-shot prompts reuse the same thousands of prefix tokens across consecutive requests. Recomputing KV caches from scratch burns prefill FLOPs and balloons TTFT [1]. Once contexts reach 32K to 128K tokens, streaming every cached KV page from HBM (or offloading to host DRAM) bottlenecks decode latency, whereas naive static eviction (keeping only initial attention sinks plus a recent local window [5]) permanently drops mid-context facts.

RadixAttention [1, 2], InfiniGen [4], and Quest [3] combine exact prefix reuse, asynchronous prefetching, and query-aware dynamic page selection to scale both TTFT and long-context decode.

## Principles and Analysis

### Reference-Counted LRU Radix Prefix Tree (`RadixAttention`)

Represent cached KV sequences as edges in a compressed radix tree (`RadixCache` [1, 2]) where each edge holds a contiguous token slice and its paged KV indices:

1. Incoming requests match their longest cached prefix in $O(L_{\text{match}})$ time and lock reference counts along the ancestor chain from the matched node to the root so active prefixes cannot be evicted mid-request.
2. When HBM pressure rises, an LRU heap evicts only unlocked leaf nodes (`ref_count == 0`), automatically freeing parent nodes once their last child is evicted.
3. Because cached prefixes remain intact across requests, shared system prompts and multi-turn histories skip prefill completely.

### Query-Aware Bounding-Box Page Selection (`Quest`)

Static eviction fails because critical tokens shift dynamically depending on the current decode query $q_t$. Quest [3] groups keys into fixed pages of size $P$ (for example, $P = 16$ tokens) and stores two compact summary vectors per page: elementwise minimum $m_p = \min_{s \in p} k_s$ and maximum $M_p = \max_{s \in p} k_s$. For any query $q_t$, the exact upper bound on the dot product inside page $p$ is:

$$
u_p(q_t) = \sum_{j=1}^{d_h} \max\!\big(q_{t, j} m_{p, j},\; q_{t, j} M_{p, j}\big) \ge \max_{s \in p} (q_t^\top k_s)
$$

Attention scores $u_p(q_t)$ across all pages using only $2 / P$ of the key metadata, then loads full KV tensors strictly for the top-$K$ highest-bound pages (plus initial sink and recent window pages), preserving mid-context retrieval accuracy while reading a small fraction of KV bytes [3].

### Layer-Pipelined Offload Prefetch

When warm KV pages reside in pinned host DRAM, transferring all layers synchronously stalls decode. Prefetching layer $\ell + 1$'s selected KV pages over PCIe/C2C on a dedicated DMA copy stream while the GPU computes layer $\ell$ hides host transfer latency whenever $T_{\text{DMA}}(\ell + 1) \le T_{\text{compute}}(\ell)$ [4].

## Method and Implementation

1. Enable `RadixCache` [2] by default for any multi-turn or shared-prefix workload, and lock all ancestor nodes of active requests before allocating new KV pages.
2. When offloaded KV caching is enabled, allocate pinned host buffers (`cudaHostAlloc`) and pipeline per-layer asynchronous `cudaMemcpyAsync` transfers ahead of attention compute.
3. For ultra-long contexts (>32K tokens) where exact dense decode exceeds latency budgets, maintain per-page `(min_k, max_k)` metadata during prefill/append and apply Quest top-$K$ page filtering only on deeper layers where attention is genuinely sparse (keeping initial dense layers exact [3]).

## Experimental Setup

SGLang [1] benchmarked `RadixAttention` on multi-turn chat, few-shot, and agentic workloads on NVIDIA A10G and A100 GPUs. Quest [3] evaluated query-aware page selection across LongBench and Needle-in-a-Haystack up to 32K–128K contexts on LongChat-7B and Yarn-Llama-2-7B. InfiniGen [4] evaluated speculative layer-pipelined KV prefetching from host DRAM.

## Results

`RadixAttention` delivered up to 5x higher throughput and 65% to 85% lower TTFT on shared-prefix workloads with zero numerical change (bit-exact prefix reuse) [1]. Quest reduced long-context self-attention latency by up to 7x (and end-to-end decode latency by over 2x at 32K context) while preserving Needle-in-a-Haystack accuracy where static sink-plus-window eviction collapsed [3].

## Applicability and Boundaries

Apply `RadixAttention` unconditionally to shared-prefix serving workloads. Apply Quest page selection and host prefetching specifically to long-context decode (>16K tokens) where KV reads dominate TPOT.

Watch two boundaries:

- Lossy approximation in Quest: Query-aware page selection is an approximate attention mechanism; early transformer layers (layers 0 to 2) exhibit dense, uniform attention patterns and degrade sharply if pruned, so keep early layers dense and verify task accuracy (needle retrieval and KL parity) on your target model [3].
- Single-turn unique prompts: If every prompt is completely unique with no shared system prompt, radix-tree matching adds minor bookkeeping with zero hit rate; disable prefix caching only when hit rate stays near 0%.

## Pitfalls and Troubleshooting

### Evicting Parent Nodes While Child Branches Are Locked

Evicting an internal radix-tree node whose reference count was not incremented alongside its active child frees live KV pages mid-generation and silently corrupts attention outputs. Always propagate `inc_lock_ref` and `dec_lock_ref` across the entire root-to-leaf path [2].

### Failing to Keep Initial Attention Sinks and Recent Local Tokens

Pure top-$K$ bounding-box selection can occasionally drop position 0 (attention sink [5]) or the most recent local window on noisy queries, destabilizing softmax normalization. Always pin the first sink page and the active local window inside the selected set [3, 5].

## Related Work

- Combine local radix caches with prefix-aware cluster routing in [cache-queue-aware-routing-and-deadline-admission](../routing-admission/cache-queue-aware-routing-and-deadline-admission.md).
- Compress KV footprint directly at the architecture level with [absorbed-mla-and-quantized-kv-layout-matching](../attention-state/absorbed-mla-and-quantized-kv-layout-matching/absorbed-mla-and-quantized-kv-layout-matching.md).

## References

- [1] Lianmin Zheng et al., "SGLang: Efficient Execution of Structured Language Model Programs," Advances in Neural Information Processing Systems 37 (NeurIPS 2024), Section 4 RadixAttention. [arXiv:2312.07104](https://arxiv.org/abs/2312.07104)
- [2] SGLang Reference-Counted LRU Radix Prefix Tree (`RadixCache`). [sgl-project/sglang@75fada63 (radix_cache.py)](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/mem_cache/radix_cache.py)
- [3] Jiaming Tang, Yilong Zhao, Kan Zhu, Guangxuan Xiao, Baris Kasikci, and Song Han, "Quest: Query-Aware Sparsity for Efficient Long-Context LLM Inference," Proceedings of ICML (2024), Sections 3-4. [arXiv:2406.10774](https://arxiv.org/abs/2406.10774)
- [4] Wonbeom Lee, Jungi Lee, Junghwan Seo, and Jaewoong Sim, "InfiniGen: Efficient Generative Inference of Large Language Models with Dynamic KV Cache Management," Proceedings of USENIX OSDI, pp. 155-172 (2024). [arXiv:2406.19707](https://arxiv.org/abs/2406.19707)
- [5] Guangxuan Xiao, Yuandong Tian, Beidi Chen, Song Han, and Mike Lewis, "Efficient Streaming Language Models with Attention Sinks," Proceedings of ICLR (2024). [arXiv:2309.17453](https://arxiv.org/abs/2309.17453)
