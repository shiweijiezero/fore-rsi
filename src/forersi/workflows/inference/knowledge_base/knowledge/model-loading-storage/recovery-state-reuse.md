<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Reduce Replica Recovery Latency Through Sleep-Wake Offload and State Reuse

Tearing down and cold-starting an entire inference engine process from disk wastes minutes re-initializing CUDA contexts, reparsing `safetensors` shards, and recapturing execution graphs whenever multi-model controllers time-share GPUs or recover idle replicas. Multi-level engine sleep-wake offloading, persistent CUDA inter-process communication (IPC) weight daemons, and token-replay request handoff trade host DRAM or sidecar HBM retention for sub-second to single-digit-second wake times. Upstream vLLM and NVIDIA Dynamo GPU Memory Service (GMS) source analysis alongside ServerlessLLM migration benchmarks define the exact state-survival invariants across each recovery tier.

## Motivation

In serverless inference, reinforcement-learning rollout switching (alternating training and vLLM generation on the same GPUs), and multi-model elastic pools, operators frequently refer to "warm standby" as though warmth were a single binary state. In reality, terminating a container and booting a fresh Python/CUDA process against cached local disk files still pays tens of seconds of runtime initialization, Python import, weight deserialization, and CUDA Graph capture before a single token is served.

Conversely, keeping every standby model permanently resident in GPU high-bandwidth memory (HBM) wastes expensive accelerator capacity on idle models. Practical fast recovery requires matching the restoration mechanism to whichever physical state survived suspension—CPU RAM weight backups, a live on-GPU memory daemon, raw GPU allocation snapshots, or an interrupted request's emitted token IDs—without corrupting virtual memory pointers or serving stale key-value (KV) caches across weight updates.

## Principles and Analysis

Each recovery tier eliminates a specific prefix of cold-start work while imposing its own memory-retention floor:

- Level-1 sleep (CPU weight backup): suspending an already-initialized engine process by offloading `W` bytes of transformed device weights to host DRAM and freeing the GPU KV pool preserves live CUDA contexts and captured graphs. Waking moves `W` bytes back across PCIe or Grace-Hopper C2C at effective host-to-device (H2D) bandwidth `B`, achieving a raw transfer floor of `W / B` plus virtual memory remapping (for instance, `40 GiB` at `25–50 GiB/s` takes `0.8–1.6 s` of DMA), at the ongoing cost of locking `40 GiB` of host RAM per sleeping rank.
- Level-2 sleep (discarded weights, retained process skeleton): freeing both device weights and KV allocations without backing weights up to host RAM reclaims host DRAM pressure alongside GPU HBM, while still keeping the initialized Python process, CUDA context, and small CPU metadata buffers alive. Waking from level 2 must re-map virtual device allocations and explicitly reload/transform weights from an external source before remapping KV pools.
- Persistent GPU memory daemons (CUDA IPC or raw allocation snapshots): keeping weights resident inside a lightweight sidecar daemon on the same physical GPU avoids H2D copies altogether on engine restart, either by sharing zero-copy IPC device pointers (zero extra HBM, coupled to daemon survival) or by cloning device-to-device (`D2D` HBM bandwidth of terabytes per second, doubling peak HBM during copy).

Recovering active or preempted user requests is completely orthogonal to restoring model weights: waking weights leaves the KV pool empty, and loading a modified weight revision (such as updated RL policy weights) mathematically invalidates any previously saved KV blocks.

## Method

Select the recovery mechanism explicitly from surviving state, verify physical GPU identity and tensor layout parity before binding pointers, and delay gateway route advertisement until weights, workspace buffers, and KV block pools have all completed restoration.

Across vLLM's sleep mode, vLLM's IPC weight-cache loader (`ipc_loader.py`), NVIDIA Dynamo's GMS (`weight_artifact.py`), and ServerlessLLM live request handoff, implementation contracts differ sharply:

1. vLLM Level-1 sleep-wake: on sleep, copy finalized GPU parameter slabs into pinned/host backup buffers and unmap physical GPU pages for weights and KV cache; on wake, rematerialize physical GPU pages, DMA host weight backups back into place, and reallocate empty KV blocks.
2. vLLM Level-2 sleep-wake: on sleep, unmap and discard both GPU weights and KV cache without host weight copies; on wake, first rematerialize weight virtual memory (`wake_up(tags=["weights"])`), explicitly run weight reloading (from disk, peer, or RL trainer broadcast) to populate actual values, and finally wake KV cache allocations (`wake_up(tags=["kv_cache"])`)—calling `wake_up` alone without reloading leaves uninitialized weight memory.
3. Daemon-backed IPC and GMS allocation reuse: vLLM's `ipc_loader.py` attaches to a local daemon holding live CUDA tensors when model, parallelism, role, and physical GPU UUID match—either aliasing daemon pointers in zero-copy mode (requiring the daemon to stay alive and mutually exclusive with sleep-mode weight offloading) or cloning into engine-owned HBM. Dynamo GMS (`weight_artifact.py`) snapshots and restores raw aligned GPU memory allocations into a fresh server process on the same physical GPU, requiring matching allocation granularity and external tensor-view metadata (names, shapes, strides, and dtypes) to reconstruct PyTorch parameters over raw bytes.
4. Active request recovery via KV restore or two-phase token replay: if an engine wakes or migrates an in-flight stream without compatible external KV blocks, ServerlessLLM preserves deterministic output continuity without resampling by replaying `[prompt_tokens + snapshot_generated_tokens]` as a fast parallel prefill on the target replica while the source finishes its current step, pausing the source briefly to send the final few delta token IDs for a second micro-replay, and resuming autoregressive sampling seamlessly.

## Results and Boundaries

- Measured outcome: Upstream vLLM sleep-mode documentation and IPC/GMS source analysis alongside ServerlessLLM evaluations show that Level-1 CPU-backed wake and local IPC/GMS restoration cut replica recovery from minute-scale cold process starts down to sub-second (zero-copy/D2D IPC) or low-single-digit-second (PCIe H2D Level-1 wake) latencies by bypassing Python/CUDA initialization, `safetensors` parsing, and graph recapture.
- Trade-offs and boundaries: Level-1 sleep trades idle GPU HBM for persistent host DRAM consumption—packing too many sleeping models onto one host exhausts system RAM and triggers OS swap thrashing that makes wake slower than cold disk reads. Zero-copy IPC ties engine crash isolation to the shared memory daemon and forbids sleep offloading, whereas token-replay request recovery trades zero KV-network traffic for extra prefill FLOPs proportional to accumulated sequence length.

## References

- [vLLM Sleep Mode user and RL-switching guide](https://docs.vllm.ai/en/latest/features/sleep_mode/)
- [vLLM CUDA IPC weight-cache loader implementation (commit 6849ca69)](https://github.com/vllm-project/vllm/blob/6849ca696ac9fbecec29a8a8c47f6ee18aea1ee9/vllm/model_executor/model_loader/weight_cache/ipc_loader.py)
- [NVIDIA Dynamo GPU Memory Service (GMS) weight artifact snapshot implementation (commit 7708f041)](https://github.com/ai-dynamo/dynamo/blob/7708f041a965e35374af976ab8ad610b9537e3bc/lib/gpu_memory_service/v1/snapshot/weight_artifact.py)
- [ServerlessLLM: Low-Latency Serverless Inference for Large Language Models (arXiv:2401.14351v1)](https://arxiv.org/html/2401.14351v1)
