<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Confidence-Pruned Draft Trees and Width-Scaled Verification Maximize Speculative Speedup

TL;DR: Dynamically shaping speculative draft trees from cumulative draft-model confidence (`EAGLE-2`), verifying packed tree branches in one lossless multi-round rejection kernel (`SpecInfer`), and tapering draft width as batch concurrency approaches the GPU compute ridge prevent speculative decoding from turning into a net slowdown at high batch sizes.

## Background and Motivation

Autoregressive decoding at low batch size is severely memory-bandwidth bound: each step reads billions of model weights to produce a single token. Speculative decoding uses a cheap draft model (or Multi-Token Prediction head) to propose $W$ candidate tokens verified in parallel by one target forward pass, amortizing the weight read across multiple accepted tokens [2, 3].

Fixed-shape draft trees fail in two regimes. On easy, deterministic tokens, fixed narrow trees under-propose; on uncertain tokens or high concurrency $B$, wide trees ($W = 24$ to $64$) push total verified tokens $B \cdot W$ past the GPU's Roofline compute ridge (or touch nearly all MoE experts in HBM), inflating verification time faster than accepted tokens grow.

## Principles and Analysis

### Expected Speedup Equation and Batch-Size Crossover

Let $T_{\text{target}}(B, W)$ be the target model's forward duration when verifying $W$ candidate tokens per request at batch size $B$, let $T_{\text{draft}}(B, W)$ be the draft overhead, and let $\mathbb{E}[\tau(W)] \ge 1$ be the expected number of accepted tokens per step (including the bonus token). Net speculative speedup over plain decode ($W = 1$) is:

$$
S(B, W) = \frac{\mathbb{E}[\tau(W)] \cdot T_{\text{target}}(B, 1)}{T_{\text{draft}}(B, W) + T_{\text{target}}(B, W)}
$$

In the memory-bandwidth regime ($B \cdot W \ll I_{\text{ridge}}$), $T_{\text{target}}(B, W) \approx T_{\text{target}}(B, 1)$ is nearly flat in $W$, so speedup scales almost linearly with $\mathbb{E}[\tau(W)]$. Once $B \cdot W$ crosses the compute ridge (or on sparse MoE models where verifying $W$ extra tokens activates more unique experts per step, increasing HBM weight reads), $T_{\text{target}}(B, W)$ grows linearly with $W$ and $S(B, W)$ drops below $1.0$ unless $W^\star(B)$ tapers down toward $1$ [4].

### Context-Aware Dynamic Draft Trees (`EAGLE-2`) and Lossless Tree Rejection

EAGLE-2 [1] observes that draft-model token probabilities strongly predict target acceptance rates. Instead of expanding a static tree, it performs beam expansion over draft steps using cumulative path confidence $\prod_{j=1}^d p_{\text{draft}}(x_j \mid x_{<j})$, selecting the top-$W$ highest-confidence nodes packed with a custom tree attention mask [1, 3].

During verification, SpecInfer's lossless multi-round tree rejection sampling [2] accepts child token $x$ with probability $\min(1, p_{\text{target}}(x) / p_{\text{draft}}(x))$ and adjusts residual target probabilities cleanly on rejection, guaranteeing the exact target output distribution at any sampling temperature.

## Method and Implementation

1. Pack the dynamically pruned draft tree into a single flat token sequence paired with a bitmask tree-attention matrix (`eagle_utils.py` [5]) so one target forward pass scores all $W$ tree nodes simultaneously.
2. Execute tree rejection sampling in a fused device kernel without per-node host-device synchronization so speculative verification runs cleanly inside static CUDA Graphs [5].
3. Taper the tree budget $W^\star(B)$ (and disable speculation altogether above $B_{\text{cutoff}}$) using an empirical $(B, W)$ latency lookup table calibrated on the target model and GPU, especially on sparse MoE architectures where extra tokens touch additional experts.

## Experimental Setup

EAGLE-2 [1] benchmarked dynamic confidence-pruned draft trees across Vicuna, Llama-2/3-70B, and Mixtral-8x7B on MT-Bench, HumanEval, GSM8K, and Alpaca. SpecInfer [2] proved lossless multi-round tree verification and benchmarked distributed speculative serving, and Medusa [3] formalized tree-attention parallel verification.

## Results

EAGLE-2 achieved 3.0x to 5.0x wall-clock decode speedups at low concurrency (roughly 20% to 40% faster than static draft trees at equal token budget) while remaining mathematically lossless [1]. As batch concurrency rises into the compute-bound regime, tapering $W^\star(B)$ preserves net throughput gains where fixed wide trees regress below plain autoregressive decode [4].

## Applicability and Boundaries

Apply speculative decoding with dynamic draft trees to latency-sensitive interactive decode (low-to-medium concurrency $B$) where target verification sits in the memory-bandwidth regime and draft acceptance rate $\alpha \gtrsim 0.65$.

Disable or shrink speculation in two regimes:

- Compute-bound high-concurrency batches: Once $B$ alone saturates GPU Tensor Cores (or activates all MoE experts), extra verification tokens cost full linear compute while rejected tokens are pure waste; drop smoothly to $W = 1$.
- High-entropy creative sampling or domain shift: When draft acceptance falls below ~0.5 (for example, out-of-domain code or high temperature), $\mathbb{E}[\tau(W)]$ cannot amortize $T_{\text{draft}}$; monitor live acceptance length and bypass drafting automatically when $\mathbb{E}[\tau] - 1$ falls below the breakeven threshold [4].

## Pitfalls and Troubleshooting

### Ignoring MoE Expert-Touch Inflation During Verification

On a dense model, verifying $W = 8$ tokens at $B = 8$ reads the exact same weights as $W = 1$. On a 256-expert sparse MoE model, verifying $8\times$ more tokens activates far more distinct experts per layer, multiplying HBM weight traffic. Always measure $T_{\text{target}}(B, W)$ directly on the MoE target rather than assuming dense-model flat latency.

### Introducing Distribution Bias in Greedy-Only Rejection Shortcuts

Replacing residual rejection sampling (`max(0, p_target - p_draft)`) with naive argmax checks breaks lossless guarantees under nonzero temperature ($T > 0$) and alters model output diversity. Use exact SpecInfer multi-round tree rejection [2] whenever temperature > 0.

## Related Work

- Pair speculative verification steps with shared-pool CUDA Graphs in [workload-aligned-cuda-graph-bucketing-and-pool-lifetimes](../compiler-runtime/workload-aligned-cuda-graph-bucketing-and-pool-lifetimes.md).
- Verify lossless speculative output parity with [teacher-forced-kl-parity-verification](../measurement-simulation/teacher-forced-kl-parity-verification.md).

## References

- [1] Yuhui Li, Fangyun Wei, Chao Zhang, and Hongyang Zhang, "EAGLE-2: Faster Inference of Language Models with Dynamic Draft Trees," Proceedings of EMNLP (2024), Section 3.1 (`Context-Aware Dynamic Draft Tree`), [arXiv:2406.16858](https://arxiv.org/abs/2406.16858).
- [2] Xupeng Miao et al., "SpecInfer: Accelerating Generative Large Language Model Serving with Tree-based Speculative Inference and Verification," Proceedings of ACM ASPLOS (2024), Section 4 and Algorithm 2 (`Multi-Round Tree Verification`), [arXiv:2305.09781](https://arxiv.org/abs/2305.09781).
- [3] Tianle Cai et al., "Medusa: Simple LLM Inference Acceleration Framework with Multiple Decoding Heads," Proceedings of ICML (2024), Section 2 (`Tree Attention`), [arXiv:2401.10774](https://arxiv.org/abs/2401.10774).
- [4] Xiaoxuan Liu et al., "Online Speculative Decoding," Proceedings of ICML (2024), Section 3, [arXiv:2310.07177](https://arxiv.org/abs/2310.07177).
- [5] SGLang packed tree attention mask and multi-round speculative rejection kernels, [sgl-project/sglang@75fada63 (python/sglang/srt/speculative/eagle_utils.py)](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/speculative/eagle_utils.py).
