<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Bottleneck Signal-to-Source Routing

Route from measured signals in `stage_summary.json` and `op_inventory.csv` to the owning source code before editing.

## 1. Cross-backend signal routing

| Observed signal | Physical cause | Source pattern to inspect |
| --- | --- | --- |
| High `exposed_host_gap_us`, low `device_duty_cycle_pct` | Python launch overhead, `.item()`/`.cpu()`/`synchronize()` stalls, or graphs disabled | Model runner dispatch loop, sampler syncs, scheduler overlap, graph capture eligibility |
| High `exclusive_us` in `exposed_comm` (`exposed_pct > 50%`) | Collectives serialize the critical path | TP/EP linear layers for fused allreduce+norm, dual-stream overlap, or split-batch overlap |
| High `pair_exclusive_us` in `adjacent_pairs` with small `avg_gap_us` | Consecutive memory-bound ops doing extra HBM round-trips (add+norm+quant, qk-norm+rope+kv, silu+quant) | Open `code_a`/`code_b` in running `site-packages` to check whether a fused path is gated off |
| Large `saveable_us_max` above `roofline_floor_us_avg` | Suboptimal GEMM, MoE, or attention kernel/tiling for `(M, N, K, dtype)` | Linear/quant dispatch at `code_leaf` and `scan_env_gates.py` leads for exact `input_dims` |
| `gpu_us_avg` near `roofline_floor_us_avg` | Kernel saturates HBM bandwidth or tensor cores | Reduce total bytes or step count structurally (precision, KV layout, batching, speculative decoding) |
| High `hidden_us`, low `exclusive_us` | Already overlapped behind another stream | Deprioritize; trimming hidden time barely moves end-to-end latency |

## 2. Backend-specific observation notes

- CUDA-only: Paired `cuda_runtime` + `cuda_driver` share one `correlation`; `trace_core.py` keeps the innermost launch and inherits `External id`. Compare eager (`--disable-cuda-graph` / `--enforce-eager`) for attribution with graph-on runs for real launch gaps.
- ROCm-only: `hip_runtime` / `hip_driver` (`hipModuleLaunchKernel`) pair with `rocblas`, `hipblaslt`, `composable_kernel` (`Cijk_`), and `rccl`.
- MACA-specific: `nsys`/`ncu` are unavailable; `torch 2.10+metax` logs `mtgpu_runtime` and `python_function` (`Python id` / `Python parent id`) instead of `args.stack`, with `mcblas`, `mctlass`, and `mccl` kernels.
- Ascend-NPU-specific: `torch_npu.profiler` emits `AscendCL` / `acl_runtime`, `aclnn*`, and `hccl` / `hcom`, often with `_rank0` filenames (`--rank-tag rank`) and `displayTimeUnit: "ns"`.
