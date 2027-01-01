<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Matrix-Absorbed Multi-Head Latent Attention Cuts Decode Bandwidth Without Hurting Prefill

TL;DR: Absorbing MLA up-projection weights $W_{UK}$ and $W_{UV}$ into queries and outputs turns 128-head autoregressive decode into 128:1 Multi-Query Attention over a 576-element latent KV entry (1,152 B in BF16 or 656 B in tile-FP8), while routing long fresh prefills ($s_q > s_q^\star \approx 171$ tokens at $d_c = 512, d_{\text{nope}} = d_v = 128$) to unabsorbed FlashAttention avoids 3.4x quadratic attention FLOP inflation.

## Background and Motivation

During long-context autoregressive decode, streaming cached Key-Value (KV) tensors from HBM dominates latency. Standard 128-head Multi-Head Attention (MHA) with head dimension $d_h = 128$ stores $2 \times 128 \times 128 \times 2 = 65,536$ B per token in BF16. DeepSeek-V2 [1] and DeepSeek-V3 [2] compress keys and values jointly into a single latent vector $c_t^{KV} \in \mathbb{R}^{d_c}$ ($d_c = 512$) plus one shared decoupled RoPE key $k_t^R \in \mathbb{R}^{d_r}$ ($d_r = 64$), storing only 576 elements per token (`1,152` B in BF16, a 98.24% footprint reduction versus 128-head MHA).

Two execution mistakes destroy MLA's advantage: decompressing $K_t = c_t^{KV} W_{UK}$ and $V_t = c_t^{KV} W_{UV}$ back into HBM on every decode step restores full MHA bandwidth traffic, whereas forcing matrix absorption onto long fresh prefills expands the inner attention width from $d_{\text{nope}} + d_r = 192$ to $d_c + d_r = 576$ and triples quadratic attention FLOPs.

## Principles and Analysis

### Associative Matrix Absorption and Arithmetic Intensity

For each attention head $i \in \{1, \dots, H\}$ with non-positional query $q_{t,i}^C \in \mathbb{R}^{d_{\text{nope}}}$ ($d_{\text{nope}} = 128$), value head dimension $d_v = 128$, and RoPE query $q_{t,i}^R \in \mathbb{R}^{d_r}$ ($d_r = 64$), the attention score against cached token $s$ factors associatively [1, 2]:

$$
(q_{t,i}^C)(c_s^{KV} W_{UK}^{(i)})^\top + (q_{t,i}^R)(k_s^R)^\top = \underbrace{\big(q_{t,i}^C W_{UK}^{(i)\top}\big)}_{\tilde{q}_{t,i}^C \in \mathbb{R}^{d_c}} (c_s^{KV})^\top + (q_{t,i}^R)(k_s^R)^\top
$$

Similarly, the weighted sum over values pulls $W_{UV}^{(i)}$ outside the attention loop: $\sum_s P_{t,s}^{(i)} (c_s^{KV} W_{UV}^{(i)}) = \big(\sum_s P_{t,s}^{(i)} c_s^{KV}\big) W_{UV}^{(i)}$. Every cached 576-element latent entry is therefore read from HBM once and shared across all $H_{\text{local}}$ query heads (turning 128-head MHA into 128:1 MQA).

In BF16 ($b_{\text{KV}} = 2$ bytes/element), each token occupies $576 \times 2 = 1,152$ B. In FlashMLA tile-FP8 [3], the 512-element latent vector uses 512 B (1 B/element) plus four FP32 block-128 scale factors (16 B), while the 64-element RoPE key stays in unquantized BF16 (128 B) to preserve positional phase precision, totaling $512 + 16 + 128 = 656$ B per token.

### Exact Prefill-vs-Decode FLOP Crossover

Comparing total FLOPs for $s_q$ query tokens attending to $L_{\text{ctx}}$ cached tokens across $H$ heads:

- Absorbed path: $\mathrm{FLOPs}_{\text{abs}}(s_q, L_{\text{ctx}}) = 2 s_q H d_c (d_{\text{nope}} + d_v) + 2 s_q L_{\text{ctx}} H (2 d_c + d_r)$.
- Unabsorbed path: $\mathrm{FLOPs}_{\text{unabs}}(s_q, L_{\text{ctx}}) = 2 L_{\text{ctx}} H d_c (d_{\text{nope}} + d_v) + 2 s_q L_{\text{ctx}} H (d_{\text{nope}} + d_r + d_v)$.

Setting $\mathrm{FLOPs}_{\text{abs}} = \mathrm{FLOPs}_{\text{unabs}}$ yields the exact query-length crossover:

$$
s_q^\star = \frac{d_c (d_{\text{nope}} + d_v)}{(2 d_c - d_{\text{nope}} - d_v) + \frac{d_c (d_{\text{nope}} + d_v)}{L_{\text{ctx}}}}
$$

Substituting DeepSeek-V2/V3 dimensions ($d_c = 512, d_{\text{nope}} = 128, d_v = 128, d_r = 64$) gives numerator $512 \times 256 = 131,072$ and asymptotic denominator $1,024 - 256 = 768$, so $s_q^\star \to 170.7$ query tokens as $L_{\text{ctx}} \gg d_c$. On fresh prefill ($s_q = L_{\text{ctx}} = L$), up-projection FLOPs match identically while unabsorbed attention performs $3.4\times$ fewer quadratic attention FLOPs ($640 H L^2$ vs $2,176 H L^2$).

## Method and Implementation

Route attention dynamically per batch phase (`FlashMLABackend` in SGLang [4]):

1. Fresh prefill (`forward_extend` with $s_q > s_q^\star$): decompress $K$ and $V$ for the chunk and run standard FlashAttention with head dimensions $d_{qk} = 192, d_v = 128$.
2. Decode and short speculative verification (`forward_decode` with $s_q \le s_q^\star$): project queries via $W_{UK}^\top$, run absorbed 576-dim paged MQA (`flash_mla_with_kvcache` [3] or FlashInfer `BatchMLAPagedAttentionWrapper` [5]), and expand the absorbed output through $W_{UV}$.
3. Pack the 512-dim latent vector and 64-dim RoPE key contiguously inside a single paged latent buffer (`MLATokenToKVPool` [4]) so decode fetches one coalesced cache line per token.
4. Prefer Data-Parallel Attention (DP-Attention) over Tensor-Parallel Attention (TP-Attention) for decode when serving MLA at scale: because the compressed 1,152 B latent KV entry is identical across all heads, TP=8 replicates the same KV reads across 8 GPUs, whereas DP-Attention keeps all $H_{\text{local}} = 128$ heads on one GPU and raises decode arithmetic intensity into the compute-bound regime.

A self-contained NumPy reference contrasting standard unabsorbed MLA against associative matrix-absorbed MLA tensor contractions, together with exact BF16/tile-FP8 KV footprint and $s_q^\star$ crossover calculators, is provided in [absorbed_mla_reference.py](./absorbed_mla_reference.py).

## Experimental Setup

Associative MLA absorption was introduced in DeepSeek-V2 [1] and scaled in DeepSeek-V3 [2] ($H = 128, d_c = 512, d_{\text{nope}} = 128, d_v = 128, d_r = 64$). FlashMLA [3] benchmarked Hopper Tensor-Core absorbed 576-dim MQA decode kernels with Split-KV scheduling on NVIDIA H800 SXM5 GPUs (132 SMs).

## Results

| Execution Mode ($H = 128, d_{\text{nope}} = d_v = 128, d_c = 512, d_r = 64$) | KV Cache Bytes / Token | Dominant Behavior |
| --- | --- | --- |
| Standard 128-head BF16 MHA | 65,536 B | HBM capacity and bandwidth bound |
| Absorbed MLA (BF16 KV) [1, 3] | 1,152 B (-98.24% vs MHA) | 56.9x smaller KV footprint; high decode arithmetic intensity |
| Absorbed MLA (FlashMLA tile-FP8 KV) [3] | 656 B (-99.00% vs MHA) | Preserves BF16 RoPE keys with per-128-element FP32 latent scales |
| Unabsorbed MLA Prefill ($s_q = L_{\text{ctx}}$) [4] | 1,152 B stored | 3.4x fewer quadratic attention FLOPs than absorbed prefill |

## Applicability and Boundaries

Apply dual-path MLA execution to any transformer using low-rank joint KV compression with decoupled RoPE keys (DeepSeek-V2, DeepSeek-V3, and derived MLA architectures).

Recalibrate two parameters when porting across models or GPUs:

- Query-length crossover $s_q^\star$: recompute $s_q^\star$ from the exact $(d_c, d_{\text{nope}}, d_v)$ dimensions and verify against the target GPU's Roofline ridge point (especially on chunked prefills with long cached prefixes where $L_{\text{ctx}} \gg s_q$).
- Post-attention value-expansion buffer: batched value expansion $[H_{\text{local}}, T, d_v]$ stays L2-resident only while $2 H_{\text{local}} T d_v \lesssim 0.5 C_{\text{L2}}$; guard fused transpose-quantization kernels by checking $T$ against on-chip L2 capacity $C_{\text{L2}}$.

## Pitfalls and Troubleshooting

### Padding 576 Up to 1,024 in Naive Power-of-Two Kernels

Because $576 = 9 \times 64$ is not a power of two, naive Triton kernels that pad head dimension to 1,024 waste 43.75% of register and shared-memory capacity. Partition the inner loop into eight 64-wide latent MMA tiles plus one 64-wide RoPE tile with a 512-wide value accumulator [3].

### Quantizing the 64-Dim RoPE Key to Coarse FP8

Applying aggressive low-bit quantization to $k_t^R$ corrupts high-frequency positional dot products at long context lengths. Keep the 64-element RoPE slice in BF16 (adding only 128 B/token) while quantizing the 512-element latent slice in 128-element FP8 blocks [3].

### Recomputing `get_mla_metadata` Synchronously Inside Decode Loops

FlashMLA's Split-KV scheduler computes per-SM work partitions via `get_mla_metadata`. Calling host-synchronized metadata builders per step outside device graphs adds tens to hundreds of microseconds of launch overhead; pre-compute metadata asynchronously or inside fixed-shape graph buffers [3, 4].

## Related Work

- Pair MLA decode kernels with quantile-aligned CUDA Graphs in [workload-aligned-cuda-graph-bucketing-and-pool-lifetimes](../../compiler-runtime/workload-aligned-cuda-graph-bucketing-and-pool-lifetimes.md).
- Pair long-context MLA KV caches with prefix caching and page selection in [tiered-kv-prefetch-and-query-aware-page-selection](../../kv-cache/tiered-kv-prefetch-and-query-aware-page-selection.md).

## References

- [1] DeepSeek-AI, "DeepSeek-V2: A Strong, Economical, and Efficient Mixture-of-Experts Language Model" (2024), Section 2.1 Multi-Head Latent Attention. [arXiv:2405.04434](https://arxiv.org/abs/2405.04434)
- [2] DeepSeek-AI, "DeepSeek-V3 Technical Report" (2024), Section 2.1 MLA and Multi-Token Prediction architecture. [arXiv:2412.19437](https://arxiv.org/abs/2412.19437)
- [3] DeepSeek-AI FlashMLA Kernel Repository (`get_mla_metadata` and `flash_mla_with_kvcache`). [deepseek-ai/FlashMLA@98cea922 (flash_mla_interface.py)](https://github.com/deepseek-ai/FlashMLA/blob/98cea922/flash_mla/flash_mla_interface.py)
- [4] SGLang FlashMLA and DP-Attention Execution Backend (`FlashMLABackend`). [sgl-project/sglang@75fada63 (flashmla_backend.py)](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/layers/attention/flashmla_backend.py); [deepseek_v2.py](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/models/deepseek_v2.py); [memory_pool.py](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/mem_cache/memory_pool.py)
- [5] FlashInfer Paged MLA Decode and Append Kernels (`flashinfer/mla.py`). [flashinfer-ai/flashinfer@7a651a1f](https://github.com/flashinfer-ai/flashinfer/tree/7a651a1f)
