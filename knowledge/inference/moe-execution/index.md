<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Moe Execution
- [Tile-Aligned Grouped GEMMs and Redundant Expert Load Balancing Optimize Sparse MoE Serving](fused-grouped-gemm-and-online-expert-load-balancing.md): Pairing contiguous or masked tile-aligned Grouped GEMMs (`DeepGEMM` / `MegaBlocks`) with periodic redundant-expert replication and LPT bin packing (`EPLB`) eliminates both launch-fragmentation overhead and hot-expert straggler stalls across Expert-Parallel GPUs.
