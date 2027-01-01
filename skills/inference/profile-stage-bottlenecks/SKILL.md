---
name: profile-stage-bottlenecks
description: Capture and stream-parse stage-separated prefill and decode PyTorch traces on SGLang, vLLM, or OpenAI-compatible servers across NVIDIA CUDA, AMD ROCm, MetaX MACA, and Huawei Ascend NPU. Use when attributing kernel hotspots, host dispatch gaps, multi-stream overlap, adjacent small-op fusion leads, GEMM Roofline floors, or reachable environment-variable gates.
---

# Stage-Separated Profiler Capture, Streaming Inventory, and Env-Gate Verification

All scripts live under `scripts/` relative to this `SKILL.md` directory and run on Python 3.10+ with zero third-party packages.

| File | Responsibility |
| --- | --- |
| `scripts/trace_core.py` | Streaming `.json`/`.json.gz` reader, `displayTimeUnit` scaling, cross-backend taxonomy, innermost-launch correlation, O(N log N) Kineto/MACA stack recovery, inventory I/O |
| `scripts/stage_trace_inventory.py` | Capture `EXTEND`/`DECODE` traces and parse `op_inventory.{csv,json}` and `stage_summary.json` (duty cycle, overlap, adjacent pairs, exposed comm, GEMM Roofline) |
| `scripts/scan_env_gates.py` | AST-scan active stack functions, owning class `__init__`, and module top-level assignments for reachable `os.getenv`, `os.environ`, and `envs.*` gates |
| `scripts/diff_inventory.py` | Diff baseline vs variant inventories at `family`, `code`, or `row` granularity across calls, `gpu_us`, and critical-path `exclusive_us` |
| `references/bottleneck-routing.md` | Optional signal-to-source routing table and backend notes |

## 1. Prerequisites

1. Split prefill (`EXTEND`) from decode (`DECODE`): prefill is usually compute- or collective-bound; decode is HBM- or launch-gap-bound.
2. Disable device graphs during eager attribution (SGLang `--disable-cuda-graph`, vLLM `--enforce-eager`) so kernels retain Python frames. Pair with a graph-on run to measure real launch gaps or overlap.
3. Warm up with unique prompts (`--warmup-requests`, `--warmup-tokens`) and flush prefix caches before `/start_profile` to strip compile, autotune, and cache-hit noise.

## 2. Capture and stream-parse

```bash
# Capture stage-split traces on SGLang (pass --engine vllm --no-profile-by-stage for vLLM)
python3 scripts/stage_trace_inventory.py capture --engine sglang --url http://127.0.0.1:30000 \
  --out-dir runs/traces/base_eager --num-steps 5 --warmup-requests 2 --warmup-tokens 12 \
  --prompt-words 1024 --max-new-tokens 16

# Stream-parse into op_inventory.{csv,json} and stage_summary.json
python3 scripts/stage_trace_inventory.py parse runs/traces/base_eager \
  --out-dir runs/traces/base_eager/inventory --rank 0 \
  --hardware-json '{"name":"target","hbm_gbs":3350,"peak_tops":{"BF16":989,"FP8":1979,"FP4":3958}}'
```

For vLLM, start `vllm serve` with `--profiler-config '{"profiler":"torch","torch_profiler_dir":"runs/traces/base_eager"}'` and pass that directory as `--out-dir`.

Outputs: `stage_summary.json` (`steady_device_busy_us`, `exposed_host_gap_us`, `device_duty_cycle_pct`, `total_overlap_us`, `max_concurrent_streams`, `adjacent_pairs`, `exposed_comm`) and `op_inventory.{csv,json}` (`gpu_us`, `exclusive_us`, `hidden_us`, `pct_kernel_sum`, `pct_stage_busy`, Roofline bounds, `code_leaf`; `layer_id` is `"all"` unless `--per-layer` is set). Consult `references/bottleneck-routing.md` after `parse` identifies the dominant signal.

## 3. Env gates and A/B diffs

```bash
SRC_ROOT=$(python3 -c "import sglang, pathlib; print(pathlib.Path(sglang.__file__).parent)")
python3 scripts/scan_env_gates.py --inventory runs/traces/base_eager/inventory/op_inventory.json \
  --source-root "$SRC_ROOT" --out runs/traces/env_leads
python3 scripts/diff_inventory.py --baseline runs/traces/base_eager/inventory/op_inventory.csv \
  --variant runs/traces/variant_eager/inventory/op_inventory.csv --level row --out runs/traces/ab_diff
```

## Backend-specific notes

- CUDA: Paired `cuda_runtime` + `cuda_driver` share one `correlation`; `trace_core.py` keeps the innermost launch and inherits `External id`.
- ROCm: Uses `hip_runtime`/`hip_driver` with `rocblas`, `hipblaslt`, `composable_kernel` (`Cijk_`), and `rccl`.
- MetaX MACA: `nsys`/`ncu` are unavailable; `torch 2.10+metax` logs `mtgpu_runtime` and `python_function` (`Python id`/`Python parent id`) instead of `args.stack`, with `mcblas`, `mctlass`, and `mccl`. Export `MACA_PATH` and its runtime libraries in the server environment.
- Ascend NPU: `torch_npu.profiler` emits `AscendCL`/`acl_runtime`, `aclnn*`, and `hccl`/`hcom` (often `displayTimeUnit: "ns"`); pass `--rank-tag rank` for `_rank0` filenames.

## Attribution

Adapted from Apache-2.0 tools in `sgl-project/sglang`, `Truth-Ke/InferRSI-Serving`, and `Aston-zeal/RSInfer-ascend`.
