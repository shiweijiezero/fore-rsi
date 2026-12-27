<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Code References: Payload-Routed P2P Collectives and Non-Cooperative Dual-Stream MoE Overlap

Upstream-relative module and kernel coordinates for three-regime snoop-free P2P island collectives, non-cooperative dual-stream Expert-Parallel AllToAll overlap, immediate and warp-batched IBGDA doorbells, in-place counter zero-fill, and tiered cross-stream CUDA Graph pool management:

| Upstream Module / Kernel Path | Key Symbols & Entry Points | Governing Invariant |
| --- | --- | --- |
| `python/sglang/kernels/aot/csrc/allreduce/custom_all_reduce.cuh` | 1-stage and 2-stage P2P IPC AllReduce kernels | Exact $\alpha$-$\beta$ payload crossover; 1-stage strictly dominates TP=2 |
| `python/sglang/srt/distributed/device_communicators/` | 4-GPU P2P island push/pull kernels, `Mx1LocalSyncState`, extended mailbox | Routes `<= 4 KiB` (1 CTA), `4..192 KiB` (8 CTAs), and `>= 192..384 KiB` (8 remote push + 26/52 local cached pull) with `__threadfence_system()` |
| `python/sglang/srt/layers/moe/token_dispatcher/deepep.py` | Dual-stream `comm_stream` overlap, `join_pending_combine_drain()`, tiered `record_stream` | Splits stage-1/2 shared experts across dispatch/combine, records 0.37 MiB metadata, and holds C++ refs on 91.125 MiB `packed_recv_x` (-3.65 GiB) |
| `csrc/kernels/internode_ll.cu` (DeepEP low-latency IBGDA) | Non-cooperative `37/49/73` send grids, immediate/warp-batched doorbells, `buffers[0]` zero-fill | Keeps `comm_stream <= 0.47 N_CU`, preserves 1-CTA/expert deterministic row order, and removes 94 clean kernels across 47 MoE calls/cycle |
