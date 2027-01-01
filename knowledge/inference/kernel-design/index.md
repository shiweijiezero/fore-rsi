<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Kernel Design
- [Single-Pass Epilogue Fusion, Occupancy Bounds, and Stream-K Scheduling Eliminate HBM and Wave Cliffs](layout-aware-operator-fusion-and-persistent-tile-scheduling.md): Fusing memory-bound elementwise chains (residual-add, RMSNorm, RoPE, and dynamic quantization) into single HBM passes, respecting per-SM register and shared-memory occupancy cliffs, and using persistent Stream-K work decomposition eliminate wasted memory round-trips and tail-wave GPU idle time.
