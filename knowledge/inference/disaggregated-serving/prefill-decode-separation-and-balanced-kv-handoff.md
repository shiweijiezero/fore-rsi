<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Prefill-Decode Disaggregation and Layer-Streamed RDMA KV Handoffs Eliminate Phase Interference

TL;DR: Separating compute-bound prefill and bandwidth-bound decode onto independently parallelized GPU pools connected via layer-pipelined RDMA KV transfers decouples TTFT from TPOT jitter and lets each phase choose its optimal parallelism and hardware sizing.

## Background and Motivation

Colocating prefill and decode on the same GPU replica creates two structural compromises [1, 3]. First, a long prompt prefill saturates compute cores and injects tens to hundreds of milliseconds of latency jitter into every co-scheduled decode request. Second, prefill benefits from lower tensor parallelism (minimizing AllReduce communication on compute-heavy GEMMs), whereas high-concurrency decode benefits from larger memory-bandwidth pools and data-parallel attention or expert parallelism.

Disaggregated serving architectures (DistServe [1], Splitwise [3], Mooncake [2], and TetriInfer [5]) split prefill and decode into specialized pools and stream KV caches directly across high-speed RDMA fabrics.

## Principles and Analysis

### Phase Specialization and Handoff Overlap

Let one request of prompt length $L_p$ generate $M_{\text{KV}}(L_p)$ bytes of KV cache across $N_L$ transformer layers, while the cluster interconnect delivers effective RDMA bandwidth $B_{\text{net}}$ per prefill-decode link:

- Monolithic post-prefill transfer adds $T_{\text{xfer}} = M_{\text{KV}}(L_p) / B_{\text{net}}$ directly onto Time-to-First-Token (TTFT).
- Layer-streamed (pipelined) transfer dispatches layer $\ell$'s KV pages asynchronously on a dedicated RDMA engine the instant layer $\ell$'s attention completes, hiding transfer time behind layers $\ell + 1 \dots N_L$. Total added handoff latency drops to $\max(0,\; T_{\text{xfer}} - T_{\text{prefill}}) + T_{\text{layer\_tail}}$ [2, 3].

### Pool Sizing Ratio

To balance prefill and decode without starving either pool under arrival rate $\lambda$, average prompt length $\bar{L}_p$, and average output length $\bar{L}_o$, allocate $N_P$ prefill replicas and $N_D$ decode replicas so their sustainable request rates match:

$$
N_P \cdot R_P(\bar{L}_p) \approx N_D \cdot R_D(\bar{L}_p, \bar{L}_o)
$$

Misbalancing the $N_P : N_D$ ratio leaves one pool idling while the other forms unbounded queues [1].

## Method and Implementation

1. Pre-allocate destination KV pages on the target decode worker before prefill begins (bootstrap handshake in SGLang's `MooncakeKVManager` [4]) so RDMA writes land directly into final paged memory without an intermediate host bounce buffer.
2. Bind each GPU rank strictly to its PCIe-local RDMA NICs so KV transfers never cross host QPI/UPI inter-socket bridges.
3. Transfer KV pages asynchronously layer by layer via a zero-copy RDMA engine (`TransferEngine` in Mooncake [4]) and poll completion non-blockingly (`KVPoll`) on the decode scheduler before admitting the request into active decode batches.

## Experimental Setup

DistServe [1] evaluated prefill-decode disaggregation across 13B to 175B models on 32 NVIDIA A100 GPUs against colocated vLLM under joint TTFT and TPOT SLO constraints. Splitwise [3] analyzed phase-specialized GPU pools on H100/A100 clusters, and Mooncake [2] evaluated KV-centric disaggregated serving in production Kimi workloads over multi-NIC RDMA.

## Results

DistServe achieved 2.0x to 4.48x higher dual-SLO goodput than colocated serving at equal GPU count by matching each phase's parallelism and removing prefill-induced decode stalls [1]. Mooncake demonstrated that KV-centric disaggregated scheduling with RDMA pooling sustains substantially higher long-context throughput under tight TTFT/TPOT budgets [2].

## Applicability and Boundaries

Use prefill-decode disaggregation on multi-node or multi-GPU deployments equipped with high-bandwidth RDMA (InfiniBand or RoCE) or NVLink fabrics serving mixed long-prompt and strict-TPOT workloads.

Keep two crossover boundaries in mind:

- Slow interconnect penalty: When $B_{\text{net}}$ is limited to 10–25 GbE TCP without RDMA, KV transfer latency for long prompts with large MHA/GQA caches can exceed chunked-prefill savings; stay colocated with chunked prefill until fabric bandwidth clears $T_{\text{xfer}} < T_{\text{prefill}}$ (or use compressed MLA caches that shrink $M_{\text{KV}}$ by >50x).
- Single-node small scale: On 1 to 2 GPUs where splitting pools leaves too little memory for model weights on either side, colocated chunked prefill is strictly better.

## Pitfalls and Troubleshooting

### Cross-Socket PCIe/NIC Misalignment

Routing GPU 0's KV transfers through a NIC attached to CPU socket 1 forces every byte across the inter-socket link, halving effective RDMA throughput and adding tail latency. Pin GPU-to-NIC affinity from `nvidia-smi topo -m` (or equivalent PCIe topology map) at startup.

### Blocking the Prefill Pool While Waiting for Decode KV Capacity

If prefill completes a long prompt before checking decode memory availability, completed KV pages sit pinned on prefill GPUs and cause head-of-line deadlock. Reserve decode KV pages during admission bootstrap before executing prefill, or offload overflow KV pages to a shared DRAM/SSD tier [2].

## Related Work

- Compare disaggregation against colocated chunked prefill in [chunked-prefill-budgets-and-kv-watermark-admission](../engine-scheduling/chunked-prefill-budgets-and-kv-watermark-admission.md).
- Pair disaggregated pools with cache- and queue-aware gateway routing in [cache-queue-aware-routing-and-deadline-admission](../routing-admission/cache-queue-aware-routing-and-deadline-admission.md).

## References

- [1] Yinmin Zhong, Shengyu Liu, Junda Chen, Jianbo Hu, Yibo Zhu, Xuanzhe Liu, Xin Jin, and Hao Zhang, "DistServe: Disaggregating Prefill and Decoding for Goodput-optimized Large Language Model Serving," Proceedings of USENIX OSDI, pp. 193-210 (2024). [arXiv:2401.09670](https://arxiv.org/abs/2401.09670)
- [2] Ruoyu Qin, Zheming Li, Weiran He, Mingxing Zhang, Yongwei Wu, Weimin Zheng, and Xinran Xu, "Mooncake: A KVCache-centric Disaggregated Architecture for LLM Serving," Proceedings of USENIX FAST (2025), Sections 3-4. [arXiv:2407.00079](https://arxiv.org/abs/2407.00079)
- [3] Pratyush Patel, Esha Choukse, Chaojie Zhang, Aashaka Shah, Íñigo Goiri, Saeed Maleki, and Ricardo Bianchini, "Splitwise: Efficient Generative LLM Inference Using Phase Splitting," Proceedings of ACM/IEEE ISCA (2024). [arXiv:2311.18677](https://arxiv.org/abs/2311.18677)
- [4] Mooncake Multi-NIC RDMA Transfer Engine and SGLang Mooncake Connector (`TransferEngine` and `MooncakeKVManager`). [kvcache-ai/Mooncake@c5e6d02e (transfer_engine.h)](https://github.com/kvcache-ai/Mooncake/blob/c5e6d02e/mooncake-transfer-engine/include/transfer_engine.h); [sgl-project/sglang@75fada63 (mooncake/conn.py)](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/disaggregation/mooncake/conn.py); [prefill.py](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/disaggregation/prefill.py); [decode.py](https://github.com/sgl-project/sglang/blob/75fada63/python/sglang/srt/disaggregation/decode.py)
- [5] Cunchen Hu et al., "Inference without Interference: Disaggregate LLM Inference for Mixed Downstream Workloads" (2024). [arXiv:2401.11181](https://arxiv.org/abs/2401.11181)
