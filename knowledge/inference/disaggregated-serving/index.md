<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Disaggregated Serving
- [Prefill-Decode Disaggregation and Layer-Streamed RDMA KV Handoffs Eliminate Phase Interference](prefill-decode-separation-and-balanced-kv-handoff.md): Separating compute-bound prefill and bandwidth-bound decode onto independently parallelized GPU pools connected via layer-pipelined RDMA KV transfers decouples TTFT from TPOT jitter and lets each phase choose its optimal parallelism and hardware sizing.
