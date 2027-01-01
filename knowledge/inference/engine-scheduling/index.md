<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Engine Scheduling
- [Chunked-Prefill Token Budgets and KV Watermark Admission Bound Latency Without Thrashing](chunked-prefill-budgets-and-kv-watermark-admission.md): Slicing long prompts into fixed token-budget chunks piggybacked onto active decode steps eliminates generation stalls while keeping GEMMs compute-bound, and reserving future decode KV headroom via a dynamic watermark prevents mid-generation preemption thrashing.
