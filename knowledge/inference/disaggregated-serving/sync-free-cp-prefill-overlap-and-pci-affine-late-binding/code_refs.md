<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Code References: Row-Permutation CP Prefill, Saturation-Gated Replay, and PCIe-Affine Late-Bound Dispatch

Upstream-relative module coordinates for interleaved Context-Parallel (CP) row-permutation bypass, saturation-gated double-buffered piecewise graph replay, BMC-filtered PCIe-root NIC binding, and island-interleaved late-bound decode dispatch:

| Upstream Module Path | Key Symbols & Entry Points | Governing Invariant |
| --- | --- | --- |
| `python/sglang/srt/layers/cp/bcg/bcg.py` | Planar `AllGather` / `ReduceScatter` bypass; main-trunk-first stream capture | Skips 7.65 GB/bucket FFN pack/unpack and overlaps `alt_stream` shared experts with 0 B graph-pool bloat |
| `python/sglang/srt/models/glm5_next.py` | Planar linear-attention projections; pre-`wq_b` short-prefix row shrinking (`seq_pos < 2051`) | Indexes circular 3-row conv buffers at `(t % C) * M_local + (t // C)` (-10.27 GB/bucket) and cuts `wq_b` rows by 66.7% |
| `python/sglang/srt/model_executor/runner/prefill_cuda_graph_runner.py` | Sync-free `load_batch`, `_prefill_static_buffers` slice alignment, 2-slot `_get_ragged_scratch` | Refreshes `req_pool_indices_cpu[:bs]` before `bind_replay` to prevent non-zero request-slot corruption |
| `python/sglang/srt/model_executor/runner_utils/shared_read_event.py` | `SharedReadEnds.POST_REPLAY` vs `SharedReadEnds.UNKNOWN` saturation gate (`>= 15360`) | Hides 6.34 ms host prep on full buckets while preserving partial-bucket arrival coalescing at medium concurrency |
| `python/sglang/srt/layers/attention/dsa/kpool_plan.py` | Per-stream 64-slot H2D pinned ring + `_remap_pd_dsa_seed_slots_kernel` | Admits CPU sparse-attention seeds non-blockingly (100% hit rate) while protecting physical slot `loc == 0` |
| `python/sglang/srt/disaggregation/mooncake/conn.py` | `_resolve_pci_root_affine_ib_devices`, `batch_transfer_sync`, `(r % G_island, r // G_island)` dispatch | Excludes `0x1a03` / `0x102b` BMC VGA devices, paces RDMA per GPU, and eliminates 4x island-head load skew |
