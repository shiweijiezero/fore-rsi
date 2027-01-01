<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Future-Token Host-Device Overlap and Stateful UTF-8 Detokenization Eliminate CPU Bubbles and Mojibake

TL;DR: Submitting decode step $t + 1$ with a device-side placeholder token ID before step $t$ finishes hides multi-millisecond Python scheduling behind GPU execution, while sliding-window stateful UTF-8 detokenization prevents split multi-byte characters and streaming stop-string leaks.

## Background and Motivation

In a naive decode loop, the host calls `cudaStreamSynchronize()` after step $t$, copies sampled token IDs to CPU, updates request metadata, runs Python scheduling, and only then enqueues step $t + 1$. When GPU step latency is 7 to 12 ms and Python scheduling takes 2 to 4 ms, the GPU sits completely idle for 20% to 35% of wall time [1, 4].

Separately, byte-level BPE tokenizers frequently split a single 3- or 4-byte UTF-8 character (CJK ideographs or emoji) across two or three consecutive tokens [3]. Decoding each new token independently emits replacement characters (`U+FFFD`) and corrupts streamed text.

## Principles and Analysis

### One-Step Future-Token Overlap

Let GPU forward duration be $T_{\text{GPU}}$ and CPU scheduling plus metadata preparation duration be $T_{\text{CPU}}$:

- Synchronous loop: $T_{\text{step}} = T_{\text{GPU}} + T_{\text{CPU}}$.
- Overlap loop (SGLang `run_overlap_loop` [1], vLLM V1 async engine [4]): CPU prepares batch $t + 1$ while GPU executes batch $t$, writing a negative or sentinel future-token slot into batch $t + 1$'s input buffer. A lightweight device-side resolution kernel on the compute stream replaces each sentinel with the real token sampled at the end of step $t$ before embedding lookup begins.

Per-step latency collapses to $\max(T_{\text{GPU}}, T_{\text{CPU}})$ (zero CPU bubble whenever $T_{\text{CPU}} \le T_{\text{GPU}}$), trading at most one extra token of termination lag when a request hits EOS on step $t$ (resolved cleanly by discarding the extra generated token on the host) [1].

### Stateful Prefix-Window UTF-8 Detokenization

Under UTF-8 (Unicode Standard Table 3-7 [3]), a leading byte specifies sequence length (1 to 4 bytes) and continuation bytes carry the `10xxxxxx` prefix. Rather than decoding `token[t]` in isolation, maintain a sliding read offset (`read_offset`) and `surr_offset` per stream (`DetokenizerManager` [2]):

1. Decode `tokens[surr_offset : t + 1]` together so tokenizer whitespace rules (such as SentencePiece leading spaces) resolve accurately.
2. Emit only the newly completed prefix up to the last valid non-`U+FFFD` boundary, holding incomplete trailing UTF-8 bytes and potential partial stop-sequence suffixes until subsequent tokens confirm or cancel them [2].

## Method and Implementation

1. Run GPU execution on a dedicated compute stream and transfer sampled token IDs to pinned host memory asynchronously on a copy stream synced by a lightweight `cudaEvent` after step $t + 1$ has already been enqueued [1].
2. Isolate tokenization and incremental detokenization in separate OS processes over IPC (such as ZMQ) so Python GIL contention and regex stop-string scans never stall the GPU scheduler thread [1, 2].
3. When a stream finishes or hits a stop sequence, flush any remaining buffered characters before closing the stream, trimming exact stop-string suffixes cleanly.

## Experimental Setup

SGLang [1, 2] evaluated zero-overhead overlap scheduling and multiprocess ZMQ `DetokenizerManager` pipelines on Llama-3 and DeepSeek models on NVIDIA H100 GPUs. vLLM V1 [4] adopted persistent async input preparation to eliminate per-step host bubbles.

## Results

Overlap scheduling hides 2 to 4 ms of host Python overhead completely behind 7 to 12 ms GPU decode steps, raising active GPU utilization near 100% on fast small-batch models and lifting end-to-end throughput substantially at low concurrency [1, 4]. Stateful prefix-window detokenization eliminates mid-character `U+FFFD` corruption across multilingual BPE vocabularies with negligible CPU cost [2].

## Applicability and Boundaries

Apply one-step overlap scheduling and multiprocess stateful detokenization to all production autoregressive LLM serving engines.

Keep two constraints in mind:

- Constrained/grammar-guided decoding: Structured output masks that depend on the exact token sampled at step $t$ cannot compute step $t + 1$'s vocabulary mask before step $t$ completes unless mask advancement runs asynchronously on device or accepts a fallback to synchronous steps for grammar-constrained requests.
- One-token overshoot accounting: Ensure billing counters, stop-sequence trimming, and KV-cache eviction account for the single extra speculative token executed while EOS from step $t$ was still in flight [1].

## Pitfalls and Troubleshooting

### Calling `.item()` or `.tolist()` Inside the Overlap Loop

A single accidental `tensor.item()` inside a model forward hook or logging call triggers an implicit `cudaStreamSynchronize()`, silently destroying host-device overlap. Audit forward paths with PyTorch profiler traces to confirm zero mid-step CPU waits.

### Flushing Partial Stop Sequences to Clients Early

If a stop sequence is `"\nObservation:"` and the model emits `"\n"` followed by `"Observation"`, flushing `"\n"` immediately leaks half the stop marker to the client. Hold back a suffix window of length `max(len(s) for s in stop_strings) - 1` characters until the next token rules out a match [2].

## Related Work

- Pair host-device overlap with static device graphs in [workload-aligned-cuda-graph-bucketing-and-pool-lifetimes](../compiler-runtime/workload-aligned-cuda-graph-bucketing-and-pool-lifetimes.md).
- Pair overlap scheduling with chunked prefill budgets in [chunked-prefill-budgets-and-kv-watermark-admission](../engine-scheduling/chunked-prefill-budgets-and-kv-watermark-admission.md).

## References

- [1] Lianmin Zheng et al., "SGLang: Efficient Execution of Structured Language Model Programs," Advances in Neural Information Processing Systems 37 (NeurIPS 2024), and Zero-Overhead Batch Scheduler (`run_overlap_loop`). [arXiv:2312.07104](https://arxiv.org/abs/2312.07104); [sgl-project/sglang@75fada63 (scheduler.py)](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/managers/scheduler.py)
- [2] SGLang Incremental UTF-8, Subword Prefix-Window, and Stop-Sequence Streaming Detokenizer (`DetokenizerManager`). [sgl-project/sglang@75fada63 (detokenizer_manager.py)](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/managers/detokenizer_manager.py)
- [3] The Unicode Consortium, "The Unicode Standard, Version 15.1," Chapter 3 Section 3.9 UTF-8 Well-Formed Byte Sequences (Table 3-7). [unicode.org/versions/Unicode15.1.0](https://www.unicode.org/versions/Unicode15.1.0/ch03.pdf)
- [4] vLLM V1 Asynchronous Engine and Persistent Input Preparation Architecture. [vllm-project/vllm@a29e776c](https://github.com/vllm-project/vllm/tree/a29e776c)
