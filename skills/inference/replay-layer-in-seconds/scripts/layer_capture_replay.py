# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
# Adapted from Apache-2.0 activation dumping and cosine parity tools in
# sgl-project/sglang (dumper.py, dump_comparator.py) and Truth-Ke/InferRSI-Serving.

"""Pure-tensor operator / standalone `nn.Module` capturer and `<5s` single-device replay harness."""

from __future__ import annotations

import argparse
import contextlib
import functools
import hashlib
import importlib
import importlib.abc
import importlib.machinery
import importlib.util
import inspect
import json
import math
import os
import re
import runpy
import sys
import threading
import time
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from typing import Any

_fcntl: Any = None
with contextlib.suppress(ImportError):
    import fcntl as _fcntl

_MANIFEST_THREAD_LOCK = threading.Lock()

__all__ = [
    "DEFAULT_MODULE_REGEX",
    "SublayerCaptureSession",
    "attach_sublayer_capturer",
    "compute_deepgemm_rel_diff",
    "install_sglang_capture_hook",
    "main",
    "replay_snapshot",
]

DEFAULT_MODULE_REGEX = r"(?:attn|attention|mla|indexer|kda|moe|mlp|norm|eagle|mtp|draft)"
_MAX_STRIDED_SPAN_RATIO = 4
_MAX_STRIDED_SPAN_BYTES = 64 * 1024 * 1024


def _resolve_device(torch_mod: Any, device: str) -> str:
    if not torch_mod.cuda.is_available() and not hasattr(torch_mod, "npu"):
        with contextlib.suppress(ImportError):
            import torch_npu  # noqa: F401
    if device != "auto":
        return device
    if torch_mod.cuda.is_available():
        return "cuda:0"
    npu = getattr(torch_mod, "npu", None)
    if npu is not None and callable(getattr(npu, "is_available", None)) and npu.is_available():
        return "npu:0"
    mps = getattr(getattr(torch_mod, "backends", None), "mps", None)
    if mps is not None and callable(getattr(mps, "is_available", None)) and mps.is_available():
        return "mps"
    return "cpu"


def _is_capturing(torch_mod: Any) -> bool:
    for name in ("cuda", "npu"):
        be = getattr(torch_mod, name, None)
        with contextlib.suppress(Exception):
            fn = getattr(be, "is_current_stream_capturing", None)
            if be is not None and be.is_available() and callable(fn) and fn():
                return True
    return False


class SublayerCaptureSession:
    """Attach bounded Rank-0 forward hooks and persist `.pt` tensor snapshots."""

    def __init__(
        self,
        out_dir: Path,
        *,
        module_regex: str = DEFAULT_MODULE_REGEX,
        max_per_bucket: int = 1,
        max_total: int = 16,
        max_calls: int = 256,
        rank_filter: int = 0,
        include_module_state: bool = False,
        max_state_mb: float = 128.0,
        worker_prefix: str = "",
    ) -> None:
        self.out_dir, self.pattern = out_dir.resolve(), re.compile(module_regex)
        self.max_per_bucket, self.max_total = max(1, int(max_per_bucket)), max(1, int(max_total))
        self.max_calls, self.rank_filter = max(1, int(max_calls)), int(rank_filter)
        self.include_module_state = bool(include_module_state)
        self.max_state_bytes = int(max_state_mb * 1024 * 1024)
        self.worker_prefix = str(worker_prefix)
        self.bucket_counts: Counter[tuple[str, str]] = Counter()
        self.records: list[dict[str, Any]] = []
        self._seen_calls = 0
        self._handles: list[Any] = []

    def attach(self, model: Any) -> int:
        import torch
        import torch.distributed as dist

        _resolve_device(torch, "auto")
        if dist.is_available() and dist.is_initialized() and dist.get_rank() != self.rank_filter:
            return 0
        self.out_dir.mkdir(parents=True, exist_ok=True)
        match_full, matched = "." in self.pattern.pattern, 0
        for mod_name, module in model.named_modules():
            if not mod_name or not self.pattern.search(
                mod_name if match_full else mod_name.rsplit(".", 1)[-1]
            ):
                continue
            matched += 1
            cb = functools.partial(self._on_forward, mod_name, torch)
            try:
                h = module.register_forward_hook(cb, with_kwargs=True)
            except TypeError:
                h = module.register_forward_hook(lambda m, a, o, fn=cb: fn(m, a, {}, o))
            self._handles.append(h)
        return matched

    def detach(self) -> None:
        while self._handles:
            self._handles.pop().remove()

    def _on_forward(
        self,
        mod_name: str,
        torch_mod: Any,
        module: Any,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        output: Any,
    ) -> None:
        self._seen_calls += 1
        if len(self.records) >= self.max_total or self._seen_calls > self.max_calls:
            self.detach()
            return
        if _is_capturing(torch_mod):
            return
        ntok = next(
            (
                int(t.shape[0])
                for t in _iter_tensors((args, kwargs))
                if t.ndim >= 1 and t.shape[0] > 0
            ),
            0,
        )
        stage = "prefill" if ntok > 64 else "decode"
        rounded = max(1, ntok) if ntok <= 16 else (1 << (ntok - 1).bit_length())
        bucket = f"{stage}_n{rounded}"
        if self.bucket_counts[(mod_name, bucket)] >= self.max_per_bucket:
            return
        self.bucket_counts[(mod_name, bucket)] += 1

        state_blob: dict[str, Any] | None = None
        if self.include_module_state and hasattr(module, "state_dict"):
            raw = module.state_dict()
            if (
                sum(int(t.numel() * t.element_size()) for t in raw.values() if hasattr(t, "numel"))
                <= self.max_state_bytes
            ):
                state_blob = {k: _serialize(v) for k, v in raw.items()}

        seen: set[int] = set()
        io_bytes = sum(
            int(t.numel() * t.element_size())
            for t in _iter_tensors((args, kwargs, output))
            if not (int(t.data_ptr()) in seen or seen.add(int(t.data_ptr())))
        )
        safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", mod_name).strip("_")[-80:]
        payload = {
            "args": _serialize(args),
            "kwargs": _serialize(kwargs),
            "reference_output": _serialize(output),
            "module_state": state_blob,
        }
        tid = threading.get_ident()
        with _manifest_lock(self.out_dir):
            existing = _read_manifest_records(self.out_dir)
            snap_id = f"{len(existing):02d}_{self.worker_prefix}{safe}_{bucket}"
            snap_file = f"{snap_id}.pt"
            meta = {
                "snapshot_id": snap_id,
                "file": snap_file,
                "module_name": mod_name,
                "is_draft_worker": bool(self.worker_prefix),
                "stage": stage,
                "num_tokens": ntok,
                "bucket": bucket,
                "estimated_io_bytes": io_bytes,
                "has_module_state": state_blob is not None,
            }
            tmp = self.out_dir / f".{snap_file}.{os.getpid()}.{tid}.tmp"
            torch_mod.save({"meta": meta, **payload}, tmp)
            os.replace(tmp, self.out_dir / snap_file)

            self.records.append(meta)
            merged_by_id = {str(r.get("snapshot_id")): r for r in existing}
            merged_by_id[snap_id] = meta
            merged = list(merged_by_id.values())
            tmp_mf = self.out_dir / f".manifest.{os.getpid()}.{tid}.json.tmp"
            tmp_mf.write_text(
                json.dumps({"captures": merged, "total": len(merged)}, indent=2),
                encoding="utf-8",
            )
            os.replace(tmp_mf, self.out_dir / "manifest.json")
        if len(self.records) >= self.max_total:
            self.detach()


@contextlib.contextmanager
def _manifest_lock(out_dir: Path) -> Iterator[None]:
    """Serialize manifest read-modify-write across target/draft sessions in same or sibling procs."""
    out_dir.mkdir(parents=True, exist_ok=True)
    with _MANIFEST_THREAD_LOCK, (out_dir / ".manifest.lock").open("a+b") as fh:
        if _fcntl is not None:
            _fcntl.flock(fh.fileno(), _fcntl.LOCK_EX)
        try:
            yield
        finally:
            if _fcntl is not None:
                _fcntl.flock(fh.fileno(), _fcntl.LOCK_UN)


def _read_manifest_records(out_dir: Path) -> list[dict[str, Any]]:
    mf = out_dir / "manifest.json"
    if not mf.is_file():
        return []
    with contextlib.suppress(OSError, ValueError, TypeError):
        parsed = json.loads(mf.read_text(encoding="utf-8"))
        if isinstance(parsed, dict) and isinstance(parsed.get("captures"), list):
            return [x for x in parsed["captures"] if isinstance(x, dict)]
    return []


def attach_sublayer_capturer(
    model: Any, out_dir: str | Path, **kwargs: Any
) -> SublayerCaptureSession:
    """Create and attach a `SublayerCaptureSession` to `model` in one call."""
    sess = SublayerCaptureSession(Path(out_dir), **kwargs)
    sess.attach(model)
    return sess


def compute_deepgemm_rel_diff(candidate: Any, reference: Any) -> float:
    """Compute DeepGEMM cosine relative error `1 - 2*(x*y).sum() / (x^2 + y^2).sum()`."""
    import torch

    x_d, y_d = candidate.detach().to(torch.float64), reference.detach().to(torch.float64)
    denom = (x_d * x_d + y_d * y_d).sum()
    return (
        0.0 if float(denom.item()) == 0.0 else float((1.0 - 2.0 * (x_d * y_d).sum() / denom).item())
    )


def replay_snapshot(
    snapshot_path: Path,
    *,
    target_spec: str,
    baseline_spec: str = "",
    device: str = "auto",
    warmup: int = 10,
    iters: int = 50,
    rtol_cos: float = 1e-3,
    atol: float = 1e-2,
    flush_l2_mb: int = 64,
    hbm_bytes: float = 0.0,
    flops: float = 0.0,
    peak_bw_gbs: float = 0.0,
    peak_tops: float = 0.0,
) -> dict[str, Any]:
    """Replay a `.pt` snapshot on one device with NaN-safe parity and L2-flushed timing."""
    import torch

    dev = _resolve_device(torch, device)
    bundle = torch.load(snapshot_path.resolve(), map_location="cpu", weights_only=False)
    meta = dict(bundle.get("meta") or {})
    args, kwargs = _deserialize(bundle["args"], dev), _deserialize(bundle["kwargs"], dev)
    snap_ref = _deserialize(bundle["reference_output"], dev)
    mod_state = (
        _deserialize(bundle["module_state"], dev)
        if bundle.get("module_state") is not None
        else None
    )

    cand_fn = _load_target(target_spec, mod_state, dev)
    with torch.no_grad():
        cand_out = cand_fn(*_clone_inputs(args), **_clone_inputs(kwargs))

    compare_ref, base_timing, base_vs_snap = snap_ref, None, None
    if baseline_spec:
        base_fn = _load_target(baseline_spec, mod_state, dev)
        with torch.no_grad():
            base_out = base_fn(*_clone_inputs(args), **_clone_inputs(kwargs))
        base_vs_snap = _compare(base_out, snap_ref, rtol_cos=rtol_cos, atol=atol)
        compare_ref = base_out
        base_timing = _benchmark(base_fn, args, kwargs, dev, warmup, iters, flush_l2_mb)

    parity = _compare(cand_out, compare_ref, rtol_cos=rtol_cos, atol=atol)
    cand_timing = _benchmark(cand_fn, args, kwargs, dev, warmup, iters, flush_l2_mb)
    eff_b = float(hbm_bytes) if hbm_bytes > 0 else float(meta.get("estimated_io_bytes") or 0.0)
    med_s = max(1e-12, cand_timing["median_us"] * 1e-6)
    roof: dict[str, Any] = {}
    if eff_b > 0:
        roof["effective_hbm_bytes"], roof["achieved_hbm_gbs"] = (
            int(eff_b),
            round((eff_b / 1e9) / med_s, 2),
        )
    if flops > 0:
        roof["effective_flops"], roof["achieved_tops"] = (
            float(flops),
            round((flops / 1e12) / med_s, 3),
        )
    if eff_b > 0 and flops > 0:
        roof["arithmetic_intensity_flop_per_byte"] = round(flops / eff_b, 3)
    if peak_bw_gbs > 0 and eff_b > 0:
        mem_us = (eff_b / (peak_bw_gbs * 1e9)) * 1e6
        comp_us = ((flops / (peak_tops * 1e12)) * 1e6) if (peak_tops > 0 and flops > 0) else 0.0
        floor_us = max(mem_us, comp_us)
        roof["roofline_floor_us"] = round(floor_us, 3)
        roof["roofline_efficiency_pct"] = round(
            (floor_us / max(1e-9, cand_timing["median_us"])) * 100.0, 2
        )
        roof["bound_regime"] = "HBM-bound" if mem_us >= comp_us else "Compute-bound"

    res: dict[str, Any] = {
        "ok": bool(parity["ok"]) and (base_vs_snap is None or bool(base_vs_snap["ok"])),
        "snapshot": str(snapshot_path.resolve()),
        "module_name": meta.get("module_name", ""),
        "stage": meta.get("stage", ""),
        "bucket": meta.get("bucket", ""),
        "device": dev,
        "parity": parity,
        "latency": cand_timing,
    }
    if base_vs_snap is not None:
        res["baseline_vs_snapshot"] = base_vs_snap
    if base_timing is not None:
        res["baseline_latency"] = base_timing
        res["speedup_vs_baseline"] = round(
            base_timing["median_us"] / max(1e-9, cand_timing["median_us"]), 4
        )
    if roof:
        res["roofline"] = roof
    return res


class _LazySglangCaptureFinder(importlib.abc.MetaPathFinder):
    TARGET = "sglang.srt.model_executor.model_runner"

    def __init__(self) -> None:
        self._active = False

    def find_spec(self, fullname: str, path: Any, target: ModuleType | None = None) -> Any:
        if fullname != self.TARGET or self._active:
            return None
        self._active = True
        try:
            spec = importlib.machinery.PathFinder.find_spec(fullname, path)
        finally:
            self._active = False
        if spec is None or spec.loader is None:
            return spec
        orig = spec.loader

        class _Loader(importlib.abc.Loader):
            def create_module(self, ms: importlib.machinery.ModuleSpec) -> ModuleType | None:
                return orig.create_module(ms) if hasattr(orig, "create_module") else None

            def exec_module(self, mod: ModuleType) -> None:
                orig.exec_module(mod)
                _patch_sglang_runner(mod)

        spec.loader = _Loader()
        return spec


def _patch_sglang_runner(module: ModuleType) -> None:
    cls = getattr(module, "ModelRunner", None)
    if cls is None or getattr(cls, "_forersi_capture_patched", False):
        return
    orig = cls.load_model

    @functools.wraps(orig)
    def _wrapped(self: Any, *args: Any, **kwargs: Any) -> Any:
        res = orig(self, *args, **kwargs)
        is_draft = bool(getattr(self, "is_draft_worker", False))
        if getattr(self, "model", None) is not None and (
            not is_draft or os.environ.get("FORERSI_CAPTURE_INCLUDE_DRAFT") == "1"
        ):
            attach_sublayer_capturer(
                self.model,
                os.environ.get("FORERSI_CAPTURE_DIR", "/tmp/forersi_captures"),
                module_regex=os.environ.get("FORERSI_CAPTURE_REGEX", DEFAULT_MODULE_REGEX),
                max_per_bucket=int(os.environ.get("FORERSI_CAPTURE_PER_BUCKET", "1")),
                max_total=int(os.environ.get("FORERSI_CAPTURE_MAX_TOTAL", "16")),
                max_calls=int(os.environ.get("FORERSI_CAPTURE_MAX_CALLS", "256")),
                include_module_state=os.environ.get("FORERSI_CAPTURE_STATE") == "1",
                worker_prefix="draft_" if is_draft else "",
            )
        return res

    cls.load_model, cls._forersi_capture_patched = _wrapped, True


def install_sglang_capture_hook() -> None:
    """Register SGLang-only Rank-0 capture finder when `FORERSI_LAYER_CAPTURE=1`."""
    if os.environ.get("FORERSI_LAYER_CAPTURE", "0").strip() != "1":
        return
    if (loaded := sys.modules.get(_LazySglangCaptureFinder.TARGET)) is not None:
        _patch_sglang_runner(loaded)
    elif not any(isinstance(f, _LazySglangCaptureFinder) for f in sys.meta_path):
        sys.meta_path.insert(0, _LazySglangCaptureFinder())


def _iter_tensors(obj: Any) -> list[Any]:
    import torch

    if isinstance(obj, torch.Tensor):
        return [obj]
    if isinstance(obj, (tuple, list)):
        return [t for v in obj for t in _iter_tensors(v)]
    return [t for v in obj.values() for t in _iter_tensors(v)] if isinstance(obj, dict) else []


def _extract_strided_flat(t: Any) -> tuple[Any, int] | None:
    import torch

    shape, stride = tuple(int(d) for d in t.shape), tuple(int(s) for s in t.stride())
    max_i = sum((d - 1) * s for d, s in zip(shape, stride, strict=True) if d > 0 and s > 0)
    min_i = sum((d - 1) * s for d, s in zip(shape, stride, strict=True) if d > 0 and s < 0)
    span, elem_sz = max_i - min_i + 1, max(1, int(t.element_size()))
    start = int(t.storage_offset()) + min_i
    storage_elems = int(t.untyped_storage().nbytes()) // elem_sz
    if (
        start < 0
        or start + span > storage_elems
        or span > max(1, int(t.numel())) * _MAX_STRIDED_SPAN_RATIO
        or span * elem_sz > _MAX_STRIDED_SPAN_BYTES
    ):
        return None
    flat = torch.empty(0, dtype=t.dtype, device=t.device)
    flat.set_(t.untyped_storage(), start, (span,), (1,))
    return flat, -min_i


def _serialize(value: Any) -> Any:
    import torch

    if isinstance(value, torch.Tensor):
        t = value.detach()
        sh, st = tuple(int(d) for d in t.shape), tuple(int(s) for s in t.stride())
        if t.is_contiguous() or t.numel() == 0:
            return {
                "__forersi_tensor__": True,
                "data": t.cpu().clone(),
                "shape": sh,
                "stride": st,
                "offset": 0,
            }
        if (ext := _extract_strided_flat(t)) is None:
            c = t.contiguous().cpu().clone()
            return {
                "__forersi_tensor__": True,
                "data": c,
                "shape": tuple(c.shape),
                "stride": tuple(c.stride()),
                "offset": 0,
                "stride_materialized_contiguous": True,
            }
        return {
            "__forersi_tensor__": True,
            "data": ext[0].cpu().clone(),
            "shape": sh,
            "stride": st,
            "offset": ext[1],
        }
    if isinstance(value, tuple):
        return {"__forersi_tuple__": [_serialize(v) for v in value]}
    if isinstance(value, list):
        return [_serialize(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _serialize(v) for k, v in value.items()}
    return (
        value
        if (isinstance(value, (int, float, bool, str)) or value is None)
        else {"__forersi_opaque__": type(value).__qualname__}
    )


def _deserialize(blob: Any, device: str) -> Any:
    import torch

    if isinstance(blob, dict):
        if blob.get("__forersi_tensor__"):
            raw = blob["data"].to(device)
            sh, st, off = tuple(blob["shape"]), tuple(blob["stride"]), int(blob.get("offset", 0))
            return (
                raw
                if (tuple(raw.shape) == sh and tuple(raw.stride()) == st and off == 0)
                else torch.as_strided(raw, sh, st, off)
            )
        if "__forersi_tuple__" in blob:
            return tuple(_deserialize(v, device) for v in blob["__forersi_tuple__"])
        return (
            None
            if "__forersi_opaque__" in blob
            else {k: _deserialize(v, device) for k, v in blob.items()}
        )
    return [_deserialize(v, device) for v in blob] if isinstance(blob, list) else blob


def _load_target(spec: str, mod_state: dict[str, Any] | None, device: str) -> Any:
    import torch

    mod_part, sep, sym = spec.partition(":")
    if not sep or not sym:
        raise ValueError(f"Target spec {spec!r} must use 'file.py:symbol' or 'pkg.mod:symbol'.")
    fp = Path(mod_part)
    if fp.suffix == ".py" or fp.is_file():
        res = fp.resolve()
        key = f"_replay_{res.stem}_{hashlib.sha256(str(res).encode('utf-8')).hexdigest()[:12]}"
        sp = importlib.util.spec_from_file_location(key, res)
        if sp is None or sp.loader is None:
            raise ImportError(f"Cannot load {res}")
        mod = importlib.util.module_from_spec(sp)
        sys.modules[key] = mod
        sp.loader.exec_module(mod)
    else:
        mod = importlib.import_module(mod_part)
    target = getattr(mod, sym)
    if isinstance(target, type) and issubclass(target, torch.nn.Module):
        target = target()
    if isinstance(target, torch.nn.Module):
        if mod_state is not None:
            target.load_state_dict(mod_state, strict=False)
        return target.to(device).eval()
    if mod_state is not None and callable(target):
        with contextlib.suppress(TypeError, ValueError):
            params = inspect.signature(target).parameters
            for pname in ("module_state", "state_dict"):
                if pname in params:
                    return functools.partial(target, **{pname: mod_state})
    return target


def _compare(cand: Any, ref: Any, *, rtol_cos: float, atol: float) -> dict[str, Any]:
    import torch

    c_list, r_list = _iter_tensors(cand), _iter_tensors(ref)
    if len(c_list) != len(r_list):
        return {"ok": False, "reason": f"tensor count {len(c_list)} != {len(r_list)}"}
    worst_cos, worst_abs, details = 0.0, 0.0, []
    for idx, (c_t, r_t) in enumerate(zip(c_list, r_list, strict=True)):
        if tuple(c_t.shape) != tuple(r_t.shape):
            return {
                "ok": False,
                "index": idx,
                "reason": f"shape {tuple(c_t.shape)} != {tuple(r_t.shape)}",
            }
        if c_t.numel() == 0:
            continue
        c_f, r_f = c_t.detach().to(torch.float32), r_t.detach().to(torch.float32)
        if not bool(torch.isfinite(c_f).all().item()):
            return {"ok": False, "index": idx, "reason": "candidate output contains NaN or Inf"}
        if not bool(torch.isfinite(r_f).all().item()):
            return {"ok": False, "index": idx, "reason": "reference output contains NaN or Inf"}
        abs_d = (c_f - r_f).abs()
        max_a, mean_a, cos_d = (
            float(abs_d.max().item()),
            float(abs_d.mean().item()),
            compute_deepgemm_rel_diff(c_f, r_f),
        )
        if not (math.isfinite(cos_d) and math.isfinite(max_a)):
            return {"ok": False, "index": idx, "reason": "non-finite parity metric"}
        worst_cos, worst_abs = max(worst_cos, cos_d), max(worst_abs, max_a)
        details.append(
            {
                "index": idx,
                "shape": list(c_t.shape),
                "deepgemm_rel_diff": round(cos_d, 8),
                "max_abs_diff": round(max_a, 8),
                "mean_abs_diff": round(mean_a, 8),
            }
        )
    return {
        "ok": worst_cos <= rtol_cos and worst_abs <= atol,
        "max_deepgemm_rel_diff": round(worst_cos, 8),
        "max_abs_diff": round(worst_abs, 8),
        "tensors": details,
    }


def _clone_inputs(value: Any) -> Any:
    import torch

    if isinstance(value, torch.Tensor):
        if value.is_contiguous() or value.numel() == 0:
            return value.clone()
        ext = _extract_strided_flat(value)
        return (
            value.contiguous().clone()
            if ext is None
            else torch.as_strided(ext[0].clone(), tuple(value.shape), tuple(value.stride()), ext[1])
        )
    if isinstance(value, tuple):
        return tuple(_clone_inputs(v) for v in value)
    if isinstance(value, list):
        return [_clone_inputs(v) for v in value]
    return {k: _clone_inputs(v) for k, v in value.items()} if isinstance(value, dict) else value


def _benchmark(
    fn: Any, args: Any, kwargs: Any, device: str, warmup: int, iters: int, flush_mb: int
) -> dict[str, float]:
    import torch

    npu, mps = getattr(torch, "npu", None), getattr(torch, "mps", None)
    ev_mod = (
        torch.cuda
        if (device.startswith("cuda") and torch.cuda.is_available())
        else (
            npu
            if (
                device.startswith("npu")
                and npu
                and callable(getattr(npu, "is_available", None))
                and npu.is_available()
            )
            else None
        )
    )
    use_mps = (
        ev_mod is None
        and device.startswith("mps")
        and mps is not None
        and hasattr(mps, "synchronize")
    )
    l2 = (
        torch.empty((max(1, flush_mb) * 256 * 1024,), dtype=torch.int32, device=device)
        if (ev_mod and flush_mb > 0)
        else None
    )

    with torch.no_grad():
        for _ in range(max(1, warmup)):
            fn(*_clone_inputs(args), **_clone_inputs(kwargs))
        if ev_mod is not None:
            ev_mod.synchronize()
        elif use_mps:
            mps.synchronize()
        samples: list[float] = []
        for _ in range(max(1, iters)):
            a, kw = _clone_inputs(args), _clone_inputs(kwargs)
            if l2 is not None:
                l2.zero_()
            if ev_mod is not None:
                s_ev, e_ev = ev_mod.Event(enable_timing=True), ev_mod.Event(enable_timing=True)
                s_ev.record()
                fn(*a, **kw)
                e_ev.record()
                ev_mod.synchronize()
                samples.append(float(s_ev.elapsed_time(e_ev)) * 1000.0)
            else:
                if use_mps:
                    mps.synchronize()
                t0 = time.perf_counter()
                fn(*a, **kw)
                if use_mps:
                    mps.synchronize()
                samples.append((time.perf_counter() - t0) * 1e6)
    samples.sort()
    n = len(samples)
    return {
        "median_us": round(samples[n // 2], 3),
        "mean_us": round(sum(samples) / n, 3),
        "p95_us": round(samples[min(n - 1, math.floor(0.95 * (n - 1)))], 3),
        "min_us": round(samples[0], 3),
    }


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for `install-hook`, `capture`, `list`, and `replay`."""
    p = argparse.ArgumentParser(description="Pure-Tensor Operator Capture & Single-Device Replay")
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("install-hook", "capture"):
        sp = sub.add_parser(name)
        if name == "install-hook":
            sp.add_argument("--hook-dir", type=Path, required=True)
            sp.add_argument("--include-draft", action="store_true")
        else:
            sp.add_argument("--script", type=Path, required=True)
            sp.add_argument("--model-var", default="model")
            sp.add_argument("--run-fn", default="run_once")
        sp.add_argument("--out-dir", type=Path, required=True)
        sp.add_argument("--module-regex", default=DEFAULT_MODULE_REGEX)
        sp.add_argument("--max-per-bucket", type=int, default=1)
        sp.add_argument("--max-total", type=int, default=16)
        sp.add_argument("--max-calls", type=int, default=256)
        sp.add_argument("--include-state", action="store_true")
    sub.add_parser("list").add_argument("--out-dir", type=Path, required=True)
    pr = sub.add_parser("replay")
    pr.add_argument("--snapshot", type=Path, required=True)
    pr.add_argument("--target", required=True)
    pr.add_argument("--baseline-target", default="")
    pr.add_argument("--device", default="auto")
    pr.add_argument("--warmup", type=int, default=10)
    pr.add_argument("--iters", type=int, default=50)
    pr.add_argument("--rtol-cos", type=float, default=1e-3)
    pr.add_argument("--atol", type=float, default=1e-2)
    pr.add_argument("--flush-l2-mb", type=int, default=64)
    pr.add_argument("--hbm-bytes", type=float, default=0.0)
    pr.add_argument("--flops", type=float, default=0.0)
    pr.add_argument("--peak-bw-gbs", type=float, default=0.0)
    pr.add_argument("--peak-tops", type=float, default=0.0)

    a = p.parse_args(argv)
    if a.cmd == "install-hook":
        hdir, odir = a.hook_dir.resolve(), a.out_dir.resolve()
        hdir.mkdir(parents=True, exist_ok=True)
        odir.mkdir(parents=True, exist_ok=True)
        site = hdir / "sitecustomize.py"
        site.write_text(
            f"import os, sys\nsys.path.insert(0, {str(Path(__file__).resolve().parent)!r})\n"
            "if os.environ.get('FORERSI_LAYER_CAPTURE') == '1':\n"
            f"    os.environ.setdefault('FORERSI_CAPTURE_DIR', {str(odir)!r})\n"
            f"    os.environ.setdefault('FORERSI_CAPTURE_REGEX', {a.module_regex!r})\n"
            f"    os.environ.setdefault('FORERSI_CAPTURE_PER_BUCKET', {str(a.max_per_bucket)!r})\n"
            f"    os.environ.setdefault('FORERSI_CAPTURE_MAX_TOTAL', {str(a.max_total)!r})\n"
            f"    os.environ.setdefault('FORERSI_CAPTURE_MAX_CALLS', {str(a.max_calls)!r})\n"
            f"    os.environ.setdefault('FORERSI_CAPTURE_STATE', {'1' if a.include_state else '0'!r})\n"
            f"    os.environ.setdefault('FORERSI_CAPTURE_INCLUDE_DRAFT', {'1' if a.include_draft else '0'!r})\n"
            "    import layer_capture_replay\n    layer_capture_replay.install_sglang_capture_hook()\n",
            encoding="utf-8",
        )
        print(json.dumps({"ok": True, "sitecustomize": str(site), "out_dir": str(odir)}))
        return 0
    if a.cmd == "capture":
        ns = runpy.run_path(str(a.script.resolve()))
        raw_m = ns[a.model_var]
        model = raw_m() if callable(raw_m) and not hasattr(raw_m, "named_modules") else raw_m
        sess = attach_sublayer_capturer(
            model,
            a.out_dir,
            module_regex=a.module_regex,
            max_per_bucket=a.max_per_bucket,
            max_total=a.max_total,
            max_calls=a.max_calls,
            include_module_state=a.include_state,
        )
        try:
            ns[a.run_fn]()
        finally:
            sess.detach()
        print(json.dumps({"ok": True, "captured": len(sess.records)}, indent=2))
        return 0
    if a.cmd == "list":
        mf = a.out_dir.resolve() / "manifest.json"
        print(mf.read_text(encoding="utf-8") if mf.is_file() else '{"captures": [], "total": 0}')
        return 0
    res = replay_snapshot(
        a.snapshot,
        target_spec=a.target,
        baseline_spec=a.baseline_target,
        device=a.device,
        warmup=a.warmup,
        iters=a.iters,
        rtol_cos=a.rtol_cos,
        atol=a.atol,
        flush_l2_mb=a.flush_l2_mb,
        hbm_bytes=a.hbm_bytes,
        flops=a.flops,
        peak_bw_gbs=a.peak_bw_gbs,
        peak_tops=a.peak_tops,
    )
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0 if res.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
