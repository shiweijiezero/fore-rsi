---
name: replay-layer-in-seconds
description: Capture pure-tensor operator or standalone nn.Module inputs and strides on Rank 0, apply kernel correctness rules, and verify plus benchmark candidate Triton, TileLang, C++, or PyTorch kernels on 1 accelerator in under 5 seconds.
---

# Pure-Tensor Operator Capture, Kernel Correctness Rules, and Single-Device Replay

Resolve `scripts/layer_capture_replay.py` relative to this `SKILL.md` directory. Runs on Python 3.10+ with only the environment's `torch` build (`CUDA`, `ROCm`, `MetaX MACA`, `Huawei Ascend torch_npu`, `MPS`, or `CPU`).

Scope boundary: this harness targets pure-tensor custom operators, fused kernels, and standalone `nn.Module` sublayers. Engine-coupled layers whose `forward` consumes live runtime objects (such as SGLang `ForwardBatch` or vLLM `AttentionMetadata`) serialize those opaque objects as `None`; to replay them offline, extract the pure-tensor core into a standalone callable or construct a minimal context wrapper inside your target callable.

## 1. Route the operator before writing custom kernel code

| Operator Pattern | Decision |
| --- | --- |
| Single elementwise op or standalone dense GEMM | Skip custom kernel; keep vendor BLAS (`cublas`, `hipblaslt`, `mcblas`, `aclnn`) |
| High host launch gap with low device duty cycle | Skip custom kernel; remove host syncs or enable device graph capture |
| Chain of 2+ ops sharing registers (`RMSNorm + quant`, `QK-norm + RoPE + KV write`, `MoE gather + GEMM + SwiGLU`) | Fuse to eliminate intermediate DRAM round-trips |
| Profiled hotspot above Roofline floor (`W8A8` / block `FP8` swizzle, sparse indexer, `KDA`/`GDN` recurrence) | Specialize tile and memory layout in Triton, TileLang, CuTe DSL, C++, or AscendC |

## 2. Low-freedom kernel correctness rules (verify before timing)

| Pitfall | Failure Mode | Required Pattern |
| --- | --- | --- |
| `tl.exp(x)` / `tl.log` / `erf` / `tanh` on FP16 or BF16 | Compile error or severe precision drift | Cast through FP32: `tl.exp(x.to(tl.float32)).to(x.dtype)` |
| `tl.dot(a, b)` without explicit FP32 accumulator | Silent overflow (Triton does not auto-promote) | Initialize `acc = tl.zeros((BM, BN), dtype=tl.float32)` |
| `.item()`, `.cpu()`, `.tolist()`, or `if tensor:` in wrapper | 50-100 us CPU-GPU sync; crashes graph capture | Keep control flow on device (`torch.where`) and accept pre-allocated `out=` buffers |
| Negative integer `//` or `%` in Triton / C++ / NPU DSL | C truncates toward zero (`-7 // 2 == -3`, `-7 % 2 == -1`) | Keep index arithmetic non-negative or normalize via `(idx % BLOCK + BLOCK) % BLOCK` |
| Unmasked loads/stores or contiguous-row assumption | Out-of-bounds corruption on tail tokens or strided views | Mask every load/store (`offsets < n_elements`) and multiply by explicit input `stride()` |

## 3. Capture Rank-0 snapshots and replay in under 5 seconds

Framework notes:
- `install-hook` is SGLang-specific (patches `sglang.srt.model_executor.model_runner.ModelRunner.load_model` on Rank 0 and auto-detaches after `--max-total` snapshots or `--max-calls` forward invocations).
- For vLLM or standalone PyTorch scripts, use `capture --script ...` or import `attach_sublayer_capturer(model, out_dir)` directly in Python.
- Pass `--include-state` when the target callable needs module weights (`nn.Module` targets auto-load `state_dict`; plain functions receive `module_state` or `state_dict` if declared in their signature).

```bash
# 1a) SGLang server capture hook (auto-detaches; skips active graph capture):
python3 scripts/layer_capture_replay.py install-hook \
  --hook-dir runs/capture_hook --out-dir runs/captures \
  --module-regex "attn|mla|indexer|kda|moe|rmsnorm|mtp" \
  --include-state --include-draft --max-per-bucket 1 --max-total 16 --max-calls 256

# Launch SGLang once with the capture hook enabled (in eager mode or with ungraphed warmup traffic):
PYTHONPATH="runs/capture_hook:${PYTHONPATH:-}" FORERSI_LAYER_CAPTURE=1 \
  python3 -m sglang.launch_server --model-path "$MODEL_PATH" --port 30000

# 1b) Standalone Python / vLLM micro-driver capture:
python3 scripts/layer_capture_replay.py capture \
  --script path/to/driver.py --model-var model --run-fn run_once \
  --out-dir runs/captures --module-regex "mlp|norm" --include-state

# Inspect captured snapshots:
python3 scripts/layer_capture_replay.py list --out-dir runs/captures

# 2) Verify DeepGEMM cosine parity + max_abs_diff (and baseline vs snapshot parity), then benchmark:
python3 scripts/layer_capture_replay.py replay \
  --snapshot runs/captures/00_model_layers_0_mlp_decode_n4.pt \
  --target workspace/custom_ops/fused_moe.py:candidate_moe_forward \
  --baseline-target base/custom_ops/fused_moe.py:baseline_moe_forward \
  --rtol-cos 1e-3 --atol 2e-2 --flush-l2-mb 64 \
  --flops 1.2e11 --peak-bw-gbs 3350 --peak-tops 1979
```

Stop and fix the kernel whenever `ok` is `false` (inspect `parity.max_deepgemm_rel_diff`, `parity.max_abs_diff`, and `baseline_vs_snapshot` before trusting `latency.median_us` or `roofline.roofline_efficiency_pct`). Non-contiguous views whose backing storage exceeds 4x tensor elements or 64 MiB are materialized contiguously so KV-cache slices never trigger OOM.

## Platform and tile defaults

- `--device auto` selects `cuda:0` (CUDA / ROCm / MetaX MACA), `npu:0` (Huawei Ascend), `mps`, or `cpu`.
- Starting block sizes: `BLOCK_SIZE = 1024` (Hopper / CDNA3) or `512` (Ampere / MetaX C500) for row-wise kernels; `(128, 256, 64)` or `(64, 128, 32)` for tiled GEMMs; match AI Core UB and Cube alignment on Ascend NPU.

## Attribution

Adapted from Apache-2.0 kernel-writing guides, sync-free PyTorch rules, activation dumpers, and cosine comparators in `NVIDIA/TensorRT-LLM`, `InferMatrixLab/InferRSI`, `sgl-project/sglang`, and `Truth-Ke/InferRSI-Serving`.
