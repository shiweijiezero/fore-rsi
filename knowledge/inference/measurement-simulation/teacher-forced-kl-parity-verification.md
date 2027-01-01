<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Teacher-Forced Forward KL Divergence and Tail-Spike Gating Certify Lossless Serving Optimizations

TL;DR: Auditing optimized inference kernels with teacher-forced full-vocabulary forward KL divergence (or Schulman's unbiased non-negative `k3` estimator when only sampled log-probabilities are available) and gating on both `mean_kl` and `max_kl` catches localized silent corruption while ignoring benign greedy tie-flips.

## Background and Motivation

Validating kernel fusions, quantized KV layouts, or graph-capture changes by comparing free-running greedy text strings fails in both directions. A benign $10^{-5}$ BF16 rounding difference between two nearly tied top-1 tokens diverges the entire subsequent autoregressive string (false alarm), whereas a severe bug that corrupts non-argmax probabilities or breaks one specific cache boundary can still match greedy output on short prompts while collapsing downstream reasoning accuracy.

Teacher-forced KL divergence (`llama-perplexity --kl-divergence` [1]) evaluates both reference and candidate distributions on the exact same prefix trajectory, decoupling numerical fidelity from autoregressive butterfly effects.

## Principles and Analysis

### Exact Forward KL Divergence and Pinsker's Bound

Given a fixed token sequence $x_{1:T}$, run both the reference engine $P$ and candidate engine $Q$ under teacher forcing to obtain next-token probability distributions $P_t, Q_t$ over vocabulary $V$ at every position $t = 1, \dots, T$. The exact forward KL divergence at position $t$ is:

$$
D_{\mathrm{KL}}(P_t \| Q_t) = \sum_{v \in V} P_t(v) \log \frac{P_t(v)}{Q_t(v)} \ge 0
$$

By Pinsker's inequality [2], forward KL strictly upper-bounds total variation distance $\|P_t - Q_t\|_{\text{TV}} \le \sqrt{\frac{1}{2} D_{\mathrm{KL}}(P_t \| Q_t)}$, guaranteeing that any shift in sampling probabilities is directly controlled by $D_{\mathrm{KL}}$.

### Schulman's `k3` Estimator (When Full Logits Are Unavailable)

When an API or serving stack exposes only log-probabilities for sampled tokens $y_t \sim P_t$ rather than the full vocabulary vector, let $r_t = Q_t(y_t) / P_t(y_t) = \exp(\log Q_t(y_t) - \log P_t(y_t))$. John Schulman's third KL estimator (`k3` [3]) is:

$$
\hat{D}_{k3}(y_t) = (r_t - 1) - \log r_t \ge 0
$$

Note the terminology carefully: `k3` is the name of the third estimator in Schulman's (`k1`, `k2`, `k3`) taxonomy, not a 3-step cumulative sum. Because $\mathbb{E}_{y \sim P}[r - 1] = 0$, $\hat{D}_{k3}$ is strictly unbiased ($\mathbb{E}_{y \sim P}[\hat{D}_{k3}] = D_{\mathrm{KL}}(P \| Q)$), strictly non-negative for every sample ($r - 1 \ge \log r$ with equality iff $r = 1$), and has dramatically lower variance than the naive `k1 = -log r` estimator [3].

### Mean vs Tail-Spike (`p99_kl`, `max_kl`) Gating

Averaging $D_{\mathrm{KL}}(P_t \| Q_t)$ across 2,048 tokens dilutes a catastrophic single-position bug (such as a wrong slot-0 KV write or a misaligned chunk boundary with $D_{\mathrm{KL}} = 15.0$) down to a benign-looking mean of $0.007$. Always inspect the full distribution (`mean_kl`, `p99_kl`, and `max_kl`) across both cache-flush (cold prefill) and cache-hit (warm prefix + decode) paths, and across multiple batch buckets.

## Method and Implementation

1. Capture reference logits (or top-$k$ log-probabilities in FP32) once from the unmodified baseline across a representative multi-length prompt suite covering cold prefill, prefix-cache hits, and multi-batch CUDA Graph buckets.
2. Compute exact per-token forward KL in FP32 (`F.kl_div(log_q, p, reduction="none").sum(dim=-1)` using `log_softmax` for numerical stability) whenever full logits are accessible; use Schulman's `k3 = (r - 1) - log(r)` on sampled trajectories when only scalar logprobs are available.
3. Require all three metrics (`mean_kl`, `p99_kl`, `max_kl`) to stay within calibrated precision tolerances (for example, near $10^{-5}$ to $10^{-3}$ for lossless BF16 kernel refactors, or calibrated per-quantization thresholds for FP8/INT4).
4. Never short-circuit KL calculation to `0.0` merely because `argmax(P_t) == argmax(Q_t)`: identical greedy tokens can mask massive off-argmax probability distortion that ruins temperature sampling and speculative rejection.

## Experimental Setup

`llama.cpp` [1] standardized teacher-forced KL divergence (`llama-perplexity --kl-divergence`) as a quantitative fidelity metric for comparing quantized and kernel-optimized inference engines against FP16/FP32 references. Schulman [3] derived and empirically compared the variance of `k1`, `k2`, and `k3` Monte Carlo KL estimators.

## Results

Teacher-forced KL divergence separates benign BF16 tie flips ($D_{\mathrm{KL}} < 10^{-4}$ despite differing greedy strings) from genuine numerical bugs ($D_{\mathrm{KL}} > 0.1$ at affected positions), while tail-spike inspection (`max_kl`) exposes single-token boundary corruption missed by sequence-averaged metrics [1, 3].

## Applicability and Boundaries

Use teacher-forced KL verification for every kernel fusion, attention backend swap, graph capture change, KV cache layout change, or quantization pass before running long throughput or downstream accuracy benchmarks.

Keep two limits in mind:

- Teacher forcing does not test stateful autoregressive drift: A bug that mutates KV cache or recurrent state only during decode-time appends (never exercised by a single prefill pass) can pass prefill-only teacher forcing; include step-by-step teacher-forced decode loops (`s_q = 1` and speculative `s_q > 1`) in the parity suite.
- Non-lossless quantization: INT4 or aggressive sparse attention intentionally shifts distributions slightly; calibrate acceptable `(mean_kl, p99_kl)` envelopes against downstream task benchmarks rather than demanding BF16-level $10^{-5}$ parity.

## Pitfalls and Troubleshooting

### Computing Softmax Directly in BF16 or FP16

Evaluating `exp(logits)` and `p * log(p / q)` in 16-bit precision overflows or underflows small tail probabilities into `NaN` or false zero KL. Always cast logits to FP32 and compute `log_softmax` in log-space before forming KL divergence.

### Skipping KL Computation When Greedy Tokens Match

Short-circuiting parity checks whenever greedy `argmax` agrees masks severe calibration errors, broken temperature scaling, and latent bugs on near-tie tokens. Always evaluate KL directly over logits or log-probabilities.

### Testing Only Cold Prefill Without Prefix-Cache Hits

Pointer-offset bugs in radix caches or paged KV appends often leave cold prefill completely clean while corrupting the first decoded token after a prefix-cache hit. Run the exact same KL suite under both cold-cache and warm-prefix-hit modes.

## Related Work

- Pair KL parity checks with hardware Roofline attribution in [roofline-and-amdahl-bottleneck-decomposition](../../general/research-and-learning/roofline-and-amdahl-bottleneck-decomposition.md).
- Apply KL verification to quantization schemes in [outlier-rotation-and-hessian-aware-block-quantization](../quantization/outlier-rotation-and-hessian-aware-block-quantization.md) and speculative decoding in [expected-speedup-adaptive-draft-trees-and-fused-rejection](../speculative-decoding/expected-speedup-adaptive-draft-trees-and-fused-rejection.md).

## References

- [1] llama.cpp Teacher-Forced KL-Divergence Quantization Evaluation Tool (`llama-perplexity --kl-divergence`). [ggml-org/llama.cpp@525dba56](https://github.com/ggml-org/llama.cpp/tree/525dba56)
- [2] Igal Sason and Sergio Verdú, "$f$-Divergence Inequalities," IEEE Transactions on Information Theory, Vol. 62, No. 11, pp. 5973-6006 (2016), Section III Pinsker total-variation bound. [arXiv:1508.00335](https://arxiv.org/abs/1508.00335)
- [3] John Schulman, "Approximating KL Divergence" (2020), derivation of unbiased low-variance non-negative `k3` estimator $(r - 1) - \log r$. [joschu.net/blog/kl-approx.html](http://joschu.net/blog/kl-approx.html)
