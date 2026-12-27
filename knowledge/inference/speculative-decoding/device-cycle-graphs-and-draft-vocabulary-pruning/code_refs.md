<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Code References: Multi-Step Device-Cycle Draft Graphs, Vocabulary Pruning, and Lockstep LM-Head Gathers

Upstream-relative module coordinates for $K$-step device-cycle draft graph unrolling, FR-Spec frequency-ranked vocabulary pruning, lockstep P2P-island LM-head all-gather and signed 64-bit argmax reduction, read-only sparse-attention seed protection, and metadata glue-graph boot precapture:

| Upstream Module Path | Key Symbols & Entry Points | Governing Invariant |
| --- | --- | --- |
| `python/sglang/srt/speculative/eagle_worker_v2.py` | `EagleWorkerV2`, `MetadataGlueGraph` boot precapture (`90` verify + `24` extend), `empty_cache()` | Unrolls $K$-step drafting on device, translates `vocab_map`, eliminates mid-run capture syncs, and returns unreserved HBM to driver |
| `python/sglang/srt/speculative/eagle_draft_cuda_graph_runner.py` | `EagleDraftCudaGraphRunner`, scalar-bound `n_valid` draft KV location loop | Advances position and KV slots inside one supergraph using uniform scalar `for` bounds safe on 64-lane SIMT wavefronts |
| `python/sglang/srt/layers/attention/dsa/dsa_backend.py` | `_anchor_seedless_draft_rows_kernel` read-only `>= 2048`-token seed guard | Touches column 0 strictly on all-negative seedless rows so rejected draft tokens never perturb target verification MoE batch sizes |
| `python/sglang/srt/layers/logits_processor.py` | `dp_is_equal_padded` lockstep `all_gather_into_tensor`, 4-GPU P2P `all_gather_4way_bf16`, `0x7FFFFFFF` `int64` `topk1` | Zero-pads idle ranks to prevent collective splits, avoids cross-bridge traffic, and switches split tiles at $G m_{\max} > \lfloor N_{\text{CU}} / 10 \rfloor$ |
