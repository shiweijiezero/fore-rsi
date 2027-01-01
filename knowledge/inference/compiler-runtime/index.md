<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Compiler Runtime
- [Align Static Device-Graph Batch Buckets to Traffic Quantiles and Share Pool Lifetimes](workload-aligned-cuda-graph-bucketing-and-pool-lifetimes.md): Capturing CUDA Graphs in strictly descending batch-size order onto one shared `graph_pool_handle`, spacing buckets tightly around active traffic quantiles, and precapturing metadata glue graphs eliminates kernel-launch CPU bottlenecks without wasting gigabytes of HBM or triggering mid-traffic capture stalls.
