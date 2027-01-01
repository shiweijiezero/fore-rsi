<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Orthogonal Hadamard Rotations and Hessian-Weighted Block Quantization Suppress Activation Outliers

TL;DR: Fusing randomized orthogonal Hadamard rotations offline into RMSNorm-adjacent weight matrices spreads systematic channel outliers across all dimensions at near-zero runtime cost, while damped Cholesky-GPTQ and fine-grained 128-element block scaling preserve 4-bit and 8-bit LLM accuracy.

## Background and Motivation

Transformer activations develop persistent channel-wise outlier spikes 20 to 100 times larger than the tensor RMS [5]. Uniform per-tensor or coarse per-token 4-bit and 8-bit quantization stretches the quantization grid to cover those spikes, crushing normal channels into zero and collapsing perplexity.

SmoothQuant [5] migrated scaling difficulty from activations to weights via diagonal rescaling, while QuaRot [1] and SpinQuant [2] introduced full orthogonal rotations that eliminate outliers across weights, activations, and KV caches simultaneously, paired with Hessian-aware GPTQ weight rounding [3] or fine-grained block FP8 scaling [4].

## Principles and Analysis

### Computational Invariance Under Orthogonal Rotation

Because $\mathrm{RMSNorm}(x Q) = \mathrm{RMSNorm}(x)\, Q$ for any orthogonal matrix $Q^\top Q = I$ (since $\|x Q\|_2 = \|x\|_2$), multiplying residual-stream activations on the right by a normalized Hadamard matrix $Q = H_d / \sqrt{d}$ leaves the network mathematically invariant when all adjacent input weights transform as $W_{\text{in}}' = Q^\top W_{\text{in}}$ and output weights transform as $W_{\text{out}}' = W_{\text{out}} Q$ [1].

For a worst-case single-channel outlier $e_k$ with crest factor $\|e_k\|_\infty / \mathrm{RMS}(e_k) = \sqrt{d}$, multiplying by $H_d / \sqrt{d}$ distributes its magnitude uniformly across all $d$ coordinates, collapsing the crest factor from $\sqrt{d}$ all the way down to $1$ [1]. Crucially, all residual-stream rotations fuse offline into weights at zero inference latency; only online Fast Walsh-Hadamard Transforms ($O(d \log d)$ additions) inside attention value-output and FFN down-projections run at inference time [1].

### Damped Cholesky-GPTQ and Fine-Grained Block Scaling

After rotation spreads activation energy evenly, GPTQ [3] quantizes weight columns sequentially using the empirical input Hessian $H = \frac{2}{N} X^\top X + \lambda I$ (damped with $\lambda \approx 0.01 \cdot \mathrm{mean}(\mathrm{diag}(H))$ for Cholesky stability), updating remaining unquantized columns to compensate for each column's rounding error $\delta_q = w_q - \mathrm{quant}(w_q)$:

$$
\Delta W_{:, >q} = -\frac{\delta_q}{[H^{-1}]_{q, q}} [H^{-1}]_{q, >q}
$$

For FP8 serving (`DeepSeek-V3` [4]), pairing `(1, 128)` per-token-group activation scales with `(128, 128)` block weight scales isolates residual spikes to narrow 128-element tiles without offline rotation overhead.

## Method and Implementation

1. Absorb RMSNorm diagonal weights $\gamma$ into downstream projection weights before applying offline Hadamard rotations $Q$ so $x Q$ preserves exact pre-activation outputs [1].
2. Keep non-linear positional layers intact: apply Hadamard rotation strictly AFTER RoPE on keys and queries (never fold an orthogonal rotation across RoPE's 2D rotary pairs) [1].
3. For 4-bit weight quantization, run damped Cholesky-GPTQ (`group_size = 128`) over 128+ diverse calibration sequences [1, 3]; for 8-bit FP8 serving on Hopper/Blackwell, use `(1, 128)` activation / `(128, 128)` weight block scaling (`DeepGEMM` [4]).
4. Verify quantized models using teacher-forced KL divergence across both short and long contexts before deployment.

## Experimental Setup

QuaRot [1] evaluated W4A4KV4 quantization on Llama-2 (7B, 13B, 70B) and Mistral-7B using 128 WikiText-2 calibration sequences of 2,048 tokens. SpinQuant [2] learned optimal Stiefel-manifold rotations on top of QuaRot. GPTQ [3] evaluated 3-bit and 4-bit post-training quantization on OPT and BLOOM up to 175B parameters. DeepSeek-V3 [4] trained and served 671B MoE natively with fine-grained `(1, 128)` / `(128, 128)` FP8 scaling.

## Results

QuaRot quantized Llama-2-70B to 4-bit weights, activations, and KV caches with only ~0.47 WikiText-2 perplexity degradation over FP16 while delivering over 2x prefill speedups and 3.3x memory savings [1]. SpinQuant further narrowed the W4A4 gap on smaller 7B–8B models by learning rotations via Cayley SGD [2]. Fine-grained block FP8 scaling in DeepSeek-V3 matched BF16 training and inference quality within <0.25% relative loss error [4].

## Applicability and Boundaries

Use fine-grained block FP8 (`(1, 128)` / `(128, 128)`) as the default low-risk quantization tier on FP8-capable GPUs, and use Hadamard rotation plus GPTQ (`QuaRot` / `SpinQuant`) when targeting 4-bit weights and activations.

Watch two boundaries:

- Calibration domain mismatch: GPTQ Hessians fit purely on narrow English prose can degrade code, math, or multilingual accuracy; mix representative target domains into the calibration set.
- Small-model 4-bit sensitivity: Models under 7B parameters have lower channel redundancy and suffer larger accuracy drops under W4A4 than 70B+ models; consider W4A8 or learned SpinQuant rotations [2].

## Pitfalls and Troubleshooting

### Folding Rotations Across RoPE Pairs

Rotary Positional Embeddings couple adjacent dimension pairs $(2i, 2i+1)$ with position-dependent $\cos/\sin$ angles. Applying a global orthogonal rotation before RoPE breaks positional equivariance and collapses long-context coherence. Apply online Hadamard transforms only after RoPE [1].

### Zero-Damping Cholesky Failure in GPTQ

Dead or rank-deficient activation channels make $X^\top X$ singular, causing `cholesky` to fail or produce extreme error-compensation blowups. Always apply diagonal damping $\lambda = \alpha \cdot \mathrm{mean}(\mathrm{diag}(H))$ ($\alpha \in [0.01, 0.1]$) before inversion [3].

## Related Work

- Verify quantization fidelity directly with [teacher-forced-kl-parity-verification](../measurement-simulation/teacher-forced-kl-parity-verification.md).
- Execute fine-grained FP8 block-scaled MoE GEMMs with [fused-grouped-gemm-and-online-expert-load-balancing](../moe-execution/fused-grouped-gemm-and-online-expert-load-balancing.md).

## References

- [1] Saleh Ashkboos, Amirkeivan Mohtashami, Maximilian L. Croci, Bo Li, Pashmina Cameron, Martin Jaggi, Dan Alistarh, Torsten Hoefler, and James Hensman, "QuaRot: Outlier-Free 4-Bit Inference in Rotated LLMs," Advances in Neural Information Processing Systems 37 (NeurIPS 2024), Sections 3-4 and Tables 1-2. [arXiv:2404.00456](https://arxiv.org/abs/2404.00456)
- [2] Zechun Liu, Changsheng Zhao, Igor Fedorov, Bilge Soran, Dhruv Choudhary, Raghuraman Krishnamoorthi, Vikas Chandra, Yuandong Tian, and Tijmen Blankevoort, "SpinQuant: LLM Quantization with Learned Rotations," Proceedings of ICLR (2025), Section 3. [arXiv:2405.16406](https://arxiv.org/abs/2405.16406)
- [3] Elias Frantar, Saleh Ashkboos, Torsten Hoefler, and Dan Alistarh, "GPTQ: Accurate Post-Training Quantization for Generative Pre-trained Transformers," Proceedings of ICLR (2023), Section 3.3 Equation 4. [arXiv:2210.17323](https://arxiv.org/abs/2210.17323)
- [4] DeepSeek-AI, "DeepSeek-V3 Technical Report" (2024), Section 3.3 fine-grained `(1, 128)` and `(128, 128)` FP8 quantization, and DeepGEMM kernels. [arXiv:2412.19437](https://arxiv.org/abs/2412.19437); [deepseek-ai/DeepGEMM@09e7d8e7 (sm90_fp8_gemm_1d2d.cuh)](https://github.com/deepseek-ai/DeepGEMM/blob/09e7d8e7/deep_gemm/include/deep_gemm/impls/sm90_fp8_gemm_1d2d.cuh)
- [5] Guangxuan Xiao, Ji Lin, Mickael Seznec, Hao Wu, Julien Demouth, and Song Han, "SmoothQuant: Accurate and Efficient Post-Training Quantization for Large Language Models," Proceedings of ICML, PMLR Vol. 202, pp. 38087-38099 (2023). [arXiv:2211.10438](https://arxiv.org/abs/2211.10438)
