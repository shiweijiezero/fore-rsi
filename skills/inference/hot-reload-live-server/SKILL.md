---
name: hot-reload-live-server
description: Hot-rebind modified Python, Triton, TileLang, and precompiled C++ callables across live SGLang, vLLM, and vLLM-Ascend worker ranks in 2-8 seconds without reloading weights. Use when iterating on scheduler knobs, model layers, speculative decoding, or operator kernels on a resident multi-device server.
---

# Live Multi-Rank Hot-Rebinding and Static Graph Recapture

Resolve `scripts/sglang_hot_hook.py`, `scripts/vllm_hot_extension.py`, and `scripts/ast_hot_rebind.py` relative to this `SKILL.md` directory. All modules run on Python 3.10+ with zero third-party packages across CUDA, ROCm, MetaX MACA, and Huawei Ascend NPU.

## 1. Match edit scope to hardware binding tier

| Binding Tier | Examples | Required Action |
| --- | --- | --- |
| Live host-read (`<0.1 s`) | Continuous-batching thresholds, `chunked_prefill_size`, sampling flags outside device graphs | `sglang_hot_hook.py policy` (zero graph recapture) |
| By-value graphed code (`2-8 s`) | Python `forward` (including `super()` methods), `@triton.jit` / `@tilelang.jit`, speculative `verify`/`draft` methods, module constants, uniquely named C++ `.so` | `apply` (AST diff rebind + JIT cache clear + all-rank graph recapture) |
| By-address / structural | Newly added unimported `.py` modules, `torch.compile` FX-inlined model classes, `TP/DP/EP` resharding, non-resizable static buffers | Raises `cold_restart_required: true`; restart against IPC weight cache |

## 2. SGLang workflow (engine core, external plugins, and speculative graphs)

Scope: SGLang servers on CUDA, ROCm, MetaX MACA, or Ascend NPU. Pre-compile custom C++ `pybind11` extensions on CPU (`CUDA_VISIBLE_DEVICES=""`) under a unique module name on `PYTHONPATH` before calling `apply`.

```bash
SKILL_DIR="/path/to/hot-reload-live-server"
python3 "$SKILL_DIR/scripts/sglang_hot_hook.py" install-hook --hook-dir runs/sglang_hook

# SGLang gates /set_internal_state behind --admin-api-key (HTTP 401/403 without it):
export SGLANG_ADMIN_API_KEY="${SGLANG_ADMIN_API_KEY:-local-hot-admin}"
PYTHONPATH="runs/sglang_hook:/path/to/sglang/python:${PYTHONPATH:-}" \
FORERSI_SGLANG_HOT_HOOK=1 \
  python3 -m sglang.launch_server --model-path "$MODEL_PATH" --tp-size 8 --port 30000 \
  --admin-api-key "$SGLANG_ADMIN_API_KEY"

# 1) Live out-of-graph scheduler policy update (<0.1 s)
python3 "$SKILL_DIR/scripts/sglang_hot_hook.py" policy --url http://127.0.0.1:30000 \
  --updates-json '{"chunked_prefill_size": 8192}'

# 2) Hot-rebind modified .py files (tests/, benchmarks/, scripts/, docs/ are excluded automatically)
python3 "$SKILL_DIR/scripts/sglang_hot_hook.py" apply --url http://127.0.0.1:30000 \
  --base-dir /path/to/base/sglang/python --candidate-dir /path/to/cand/sglang/python

# 3) Send 1 real probe request, then inspect stats or roll back
python3 "$SKILL_DIR/scripts/sglang_hot_hook.py" stats --url http://127.0.0.1:30000
python3 "$SKILL_DIR/scripts/sglang_hot_hook.py" rollback --url http://127.0.0.1:30000
```

## 3. vLLM and vLLM-Ascend workflow

Scope: vLLM (CUDA/ROCm/MACA) and vLLM-Ascend (NPU). Put this skill's `scripts/` directory on `PYTHONPATH` and set `VLLM_SERVER_DEV_MODE=1` (without it `/collective_rpc` returns HTTP 404):

```bash
SKILL_DIR="/path/to/hot-reload-live-server"
PYTHONPATH="$SKILL_DIR/scripts:/path/to/base/vllm:${PYTHONPATH:-}" VLLM_SERVER_DEV_MODE=1 \
  vllm serve "$MODEL_PATH" --tensor-parallel-size 4 \
  --worker-extension-cls vllm_hot_extension.ForeRSIHotWorkerExtension --port 8000

python3 "$SKILL_DIR/scripts/vllm_hot_extension.py" apply --url http://127.0.0.1:8000 \
  --base-dir /path/to/base/vllm/vllm --candidate-dir /path/to/cand/vllm/vllm
# Send 1 real probe request before checking dead_symbols in stats:
python3 "$SKILL_DIR/scripts/vllm_hot_extension.py" stats --url http://127.0.0.1:8000
python3 "$SKILL_DIR/scripts/vllm_hot_extension.py" rollback --url http://127.0.0.1:8000
```

To temporarily free HBM on a resident server without exiting, use SGLang `POST /release_memory_occupation` + `POST /resume_memory_occupation` or vLLM `POST /sleep?level=1` + `POST /wake_up`.

## 4. Verification signals in `apply` / `stats` output

`stats` reports `call_counts`, `dead_symbols` (pure Python functions with 0 calls), `untracked_symbols` (`@triton.jit`, `@lru_cache`, module constants that are not call-counted), `captured_graphs` (SGLang), `state_drift`, and per-rank `ranks` (SGLang) or `workers` (vLLM).

| Signal | Root Cause | Action |
| --- | --- | --- |
| `dead_symbols` non-empty after a probe request | Edit targeted an inactive branch or a `torch.compile` FX-inlined method | Run `rollback`; use cached cold restart for FX-inlined layers |
| `captured_graphs` empty or missing draft runner | Graph capture fell back to eager on OOM or uncapturable op | Inspect worker log, fix uncapturable op, and re-apply |
| `state_drift` non-empty or `cold_restart_required: true` | Candidate mutated `named_parameters()`, `torch` precision flags, `sys.path`, or added an unimported `.py` file | Restart worker process group cleanly |
| `cluster_inconsistent_restart_required: true` | Partial multi-rank failure could not auto-rollback cleanly | Kill and respawn all TP/DP/PP ranks immediately |

## Attribution

Adapted from Apache-2.0 live hot-reload, Custom AllReduce recapture guards, and graph-lifetime checks in `open-agent-infra/RSInfer` (`rsinfer/SKILL.md`) and `sgl-project/sglang` (`examples/plugins/forward_hot_reload`).
