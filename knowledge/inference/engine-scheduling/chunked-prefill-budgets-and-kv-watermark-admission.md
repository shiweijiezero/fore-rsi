<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Chunked-Prefill Token Budgets and KV Watermark Admission Bound Latency Without Thrashing

TL;DR: Slicing long prompts into fixed token-budget chunks piggybacked onto active decode steps eliminates generation stalls while keeping GEMMs compute-bound, and reserving future decode KV headroom via a dynamic watermark prevents mid-generation preemption thrashing.

## Background and Motivation

Continuous iteration-level batching (Orca [5]) and PagedAttention [2] removed static padding waste, yet two scheduling failures still collapse tail latency on colocated LLM engines. Running a newly arrived 8,192-token prompt as one monolithic prefill stalls every active decode request for hundreds of milliseconds (generation stall). Conversely, admitting waiting requests whenever a single KV page is free exhausts memory mid-generation, forcing repeated preemption and recomputation thrashing.

Sarathi-Serve [1] and DeepSpeed-FastGen [4] solve generation stalls via stall-free chunked prefill, while SGLang [3] and vLLM [2] pair chunking with forward-looking KV admission watermarks.

## Principles and Analysis

### Stall-Free Chunked Prefill Token Budgeting

Linear projections during pure decode read all model weights $W_{\text{model}}$ from HBM for just $B_{\text{dec}}$ tokens, sitting far below the GPU Roofline ridge point $I_{\text{ridge}}$. Packing a prefill chunk of size $C_{\text{prefill}}$ tokens alongside $B_{\text{dec}}$ decode tokens into one hybrid batch of $T_{\text{budget}} = B_{\text{dec}} + C_{\text{prefill}}$ tokens amortizes weight reads across $T_{\text{budget}}$ tokens while capping single-step latency [1]:

1. Pick $T_{\text{budget}}$ right above the GPU compute ridge (commonly 512 to 2,048 tokens depending on model size and GPU) so linear layers run near compute saturation without exceeding the target TPOT ceiling.
2. Give active decode tokens priority inside $T_{\text{budget}}$, then fill the remaining $T_{\text{budget}} - B_{\text{dec}}$ budget with slices of queued prompts.
3. Because every prefill chunk still reads the historical KV prefix of earlier chunks in the same prompt, avoid tiny chunks (such as 64 tokens on 32K prompts), which trigger quadratic KV re-read amplification [1].

### Forward KV Watermark Admission (`new_token_ratio`)

Admitting a new request requires not only its prompt KV pages $L_p$, but also headroom for the decode tokens that currently running requests will generate before finishing. Estimating reserved future KV pages as:

$$
M_{\text{needed}} = L_p + \sum_{r \in \text{running}} \rho_{\text{new}} \cdot \text{remaining\_cap}(r)
$$

and adapting the conservative ratio $\rho_{\text{new}}$ (`new_token_ratio` in SGLang [3]) upward upon any preemption event and decaying it smoothly during preemption-free intervals keeps KV utilization high without triggering sawtooth eviction storms.

## Method and Implementation

1. Configure `chunked_prefill_size` near the compute-bound knee measured on the target model and GPU (typically 1,024 to 4,096 tokens for 7B–70B models on H100/A100).
2. Inside the scheduler's batch-formation loop (`get_next_batch_to_run` [3]), admit running decode requests first, check available paged KV blocks against the watermark reservation (`KVCacheManager` [2]), and slice queued prefill prompts to fit the remaining token budget.
3. Monitor preemption rate continuously: any nonzero preemption rate signals that $\rho_{\text{new}}$ is too optimistic or max concurrency exceeds KV pool capacity.

## Experimental Setup

Sarathi-Serve [1] evaluated stall-free chunked prefill across Yi-34B, Llama-2-70B, and Falcon-180B on NVIDIA A100-80GB GPUs against unchunked vLLM [2] and Orca [5] under strict TPOT SLOs.

## Results

Sarathi-Serve delivered 2.6x to 5.6x higher throughput capacity under tight TPOT latency SLOs than unchunked serving engines by eliminating prefill-induced decode stalls while preserving high linear-layer compute utilization [1].

## Applicability and Boundaries

Apply chunked prefill and KV watermark admission to all colocated LLM serving engines handling mixed prompt lengths and interactive decode SLOs.

Watch two operational limits:

- Ultra-long prompts (64K+ tokens): Very small chunk sizes cause $O(L_p^2 / C_{\text{prefill}})$ repeated KV reads during prefill attention, increasing TTFT; increase chunk budget or move long-prompt traffic onto a disaggregated prefill pool.
- Pure offline batch throughput with no TPOT SLO: When interactive latency does not matter, larger chunks maximize prefill efficiency and minimize repeated KV reads.

## Pitfalls and Troubleshooting

### Setting Chunk Budget Too Small on Long Contexts

A 128-token chunk budget on a 32K prompt runs 256 prefill chunks, re-reading the growing KV cache 256 times and inflating TTFT drastically. Size chunks to balance TPOT bounds against KV re-read cost (typically $\ge 512$–$2,048$ tokens) [1].

### Admitting Requests Until 100% KV Occupancy

Running KV utilization to 99.5% leaves zero pages for the next decode step of active requests, forcing immediate eviction and recomputation that collapses effective throughput. Maintain an explicit dynamic watermark reserve [3].

## Related Work

- Compare colocated chunked prefill against phase separation in [prefill-decode-separation-and-balanced-kv-handoff](../disaggregated-serving/prefill-decode-separation-and-balanced-kv-handoff.md).
- Pair local admission watermarks with cluster-level deadline admission in [cache-queue-aware-routing-and-deadline-admission](../routing-admission/cache-queue-aware-routing-and-deadline-admission.md).

## References

- [1] Amey Agrawal, Nitin Kedia, Ashish Panwar, Jayashree Mohan, Nipun Kwatra, Bhargav S. Gulavani, Alexey Tumanov, and Ramachandran Ramjee, "Taming Throughput-Latency Tradeoff in LLM Inference with Sarathi-Serve," Proceedings of USENIX OSDI, pp. 117-134 (2024), Sections 3-5. [arXiv:2403.02310](https://arxiv.org/abs/2403.02310)
- [2] Woosuk Kwon, Zhuohan Li, Siyuan Zhuang, Ying Sheng, Lianmin Zheng, Cody Hao Yu, Joseph E. Gonzalez, Hao Zhang, and Ion Stoica, "Efficient Memory Management for Large Language Model Serving with PagedAttention," Proceedings of ACM SOSP, pp. 611-626 (2023). [arXiv:2309.06180](https://arxiv.org/abs/2309.06180)
- [3] SGLang Chunked Prefill Budget and `new_token_ratio` KV Watermark Scheduler (`Scheduler` and DP controller). [sgl-project/sglang@75fada63 (scheduler.py)](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/managers/scheduler.py); [data_parallel_controller.py](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/managers/data_parallel_controller.py); [vllm-project/vllm@a29e776c](https://github.com/vllm-project/vllm/tree/a29e776c)
- [4] Connor Holmes et al., "DeepSpeed-FastGen: High-Throughput Text Generation for LLMs via MII and DeepSpeed-Inference" (2024), Dynamic SplitFuse scheduling. [arXiv:2401.08671](https://arxiv.org/abs/2401.08671)
- [5] Gyeong-In Yu, Joo Seong Jeong, Geon-Woo Kim, Soojeong Kim, and Byung-Gon Chun, "Orca: A Distributed Serving System for Transformer-Based Generative Models," Proceedings of USENIX OSDI, pp. 521-538 (2022). [USENIX OSDI 22 Paper](https://www.usenix.org/conference/osdi22/presentation/yu)
