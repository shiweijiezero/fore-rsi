# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Cross-platform (NVIDIA CUDA & MetaX MACA) stage-split Eager trace profiler and Roofline parser.

Eliminates blind guessing across serving backends where Nsight (`nsys`/`ncu`) is unavailable or
where MACA PyTorch `torch.profiler` (`with_stack=True`) emits `python_function` events (`Python id`
and `Python parent id`) instead of per-op `args.stack`:
  1. `capture`: Runs a shape-matched warmup pass on a live SGLang server, flushes prefix caches,
     and drives `/start_profile` (`profile_by_stage=true`, `record_shapes=true`, `with_stack=true`)
     to emit clean, separated `EXTEND` (prefill) and `DECODE` traces.
  2. `parse`: Reconstructs full Python call chains from either Kineto `args.stack` or MACA
     `python_function` time-containment trees, maps every GPU kernel (`mcblas`, `mctlass`, `mccl`,
     `nccl`, FlashInfer, Triton, TileLang) back to `file:line:func`, `layer_id`, and `attn|ffn`,
     strips `autotune`/`compile`/`init` first-use noise, computes union device `busy_us` vs host
     launch gaps, and evaluates GEMM Roofline theoretical floors and maximum saveable microseconds.

Zero third-party dependencies; compatible with Python 3.10+.
"""

from __future__ import annotations

import argparse
import bisect
import collections
import contextlib
import csv
import glob
import gzip
import json
import math
import os
import re
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

__all__ = ["capture_sglang_stage_traces", "main", "parse_stage_traces"]

_DIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
_DROP_FRAME_RE = (
    r"(^<built-in|_get_tracing_state|runtime_context\.py|(^|/)torch/|"
    r"site-packages/torch/|contextlib\.py|typing\.py|enum\.py|/python3\.\d+/|"
    r"dataclasses\.py|functools\.py|inspect\.py|abc\.py|pybind11)"
)
_LAYER_RE = re.compile(r"(?:DecoderLayer|DecoderBlock|Block|Layer)[._](\d+)")
_DYN_SUFFIX_RE = re.compile(r"_\d+(?= <-|$)")
_RUNTIME_CATS = frozenset(
    {"cuda_runtime", "cuda_driver", "hip_runtime", "mtgpu_runtime", "maca_runtime"}
)
_FIRST_USE_MARKERS = {
    "autotune": re.compile(
        r"\bdo_bench(?:_cudagraph)?\b|autotuner\.py.*:\s*(?:_bench|benchmark)\b"
    ),
    "compile": re.compile(
        r"(?:triton/compiler/|tilelang/|torch/_inductor/).*:\s*(?:compile|compile_fx|compile_kernel)\b"
    ),
    "init": re.compile(
        r":\s*(?:_lazy_init|init_process_group|initialize_model_parallel|load_weights)\b"
    ),
}


def capture_sglang_stage_traces(
    *,
    base_url: str,
    out_dir: Path,
    profile_id: str = "",
    num_steps: int = 4,
    prompt_len_words: int = 512,
    max_new_tokens: int = 12,
    warmup_tokens: int = 12,
    admin_api_key: str = "",
    timeout: float = 600.0,
) -> dict[str, Any]:
    """Warm up a live eager SGLang server, flush radix cache, and capture `EXTEND`/`DECODE` traces."""
    resolved_out = out_dir.resolve()
    resolved_out.mkdir(parents=True, exist_ok=True)
    root = base_url.rstrip("/")
    pid_tag = profile_id or f"stage_{int(time.time())}"

    def list_traces() -> set[str]:
        return {
            str(Path(dp, fn).resolve().relative_to(resolved_out))
            for dp, _, fns in os.walk(resolved_out)
            for fn in fns
            if fn.endswith((".trace.json.gz", ".trace.json"))
        }

    before = list_traces()
    prompt_text = " ".join(f"tok{i % 997}" for i in range(max(16, prompt_len_words)))
    if warmup_tokens > 0:
        _http_post_json(
            f"{root}/generate",
            {
                "text": prompt_text,
                "sampling_params": {
                    "temperature": 0.0,
                    "max_new_tokens": max(max_new_tokens, warmup_tokens),
                    "ignore_eos": True,
                },
            },
            admin_api_key=admin_api_key,
            timeout=timeout,
        )
        with contextlib.suppress(urllib.error.HTTPError, OSError):
            _http_post_json(f"{root}/flush_cache", {}, admin_api_key=admin_api_key, timeout=30.0)

    _http_post_json(
        f"{root}/start_profile",
        {
            "output_dir": str(resolved_out),
            "num_steps": int(num_steps),
            "profile_by_stage": True,
            "with_stack": True,
            "record_shapes": True,
            "activities": ["CPU", "GPU"],
            "profile_id": pid_tag,
        },
        admin_api_key=admin_api_key,
        timeout=60.0,
    )
    time.sleep(0.3)
    t0 = time.monotonic()
    gen_reply = _http_post_json(
        f"{root}/generate",
        {
            "text": prompt_text,
            "sampling_params": {
                "temperature": 0.0,
                "max_new_tokens": max(2, int(max_new_tokens)),
                "ignore_eos": True,
            },
        },
        admin_api_key=admin_api_key,
        timeout=timeout,
    )
    gen_seconds = round(time.monotonic() - t0, 3)
    time.sleep(1.5)

    stop_status = 200
    try:
        _http_post_json(f"{root}/stop_profile", {}, admin_api_key=admin_api_key, timeout=60.0)
    except urllib.error.HTTPError as exc:
        stop_status = exc.code

    created = sorted(list_traces() - before)
    meta_info = (gen_reply.get("meta_info") or {}) if isinstance(gen_reply, dict) else {}
    meta = {
        "ok": bool(created),
        "base_url": root,
        "profile_id": pid_tag,
        "generate_seconds": gen_seconds,
        "prompt_tokens": meta_info.get("prompt_tokens"),
        "completion_tokens": meta_info.get("completion_tokens"),
        "stop_status": stop_status,
        "trace_files": [str(resolved_out / rel) for rel in created],
    }
    (resolved_out / f"{pid_tag}.capture_meta.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return meta


class _StackResolver:
    """Resolve CPU op or runtime launch events to Python source frames on CUDA and MACA traces."""

    def __init__(self, events: list[dict[str, Any]], drop_regex: str = _DROP_FRAME_RE) -> None:
        self._drop = re.compile(drop_regex)
        self._by_py_id: dict[tuple[Any, Any], dict[str, Any]] = {}
        self._by_lane: dict[tuple[Any, Any], list[dict[str, Any]]] = collections.defaultdict(list)
        for ev in events:
            if ev.get("cat") != "python_function":
                continue
            py_id = (ev.get("args") or {}).get("Python id")
            if py_id is not None:
                self._by_py_id[(ev.get("pid"), py_id)] = ev
            self._by_lane[(ev.get("pid"), ev.get("tid"))].append(ev)
        self._starts: dict[tuple[Any, Any], list[float]] = {}
        for lane, items in self._by_lane.items():
            items.sort(key=lambda item: float(item.get("ts", 0.0)))
            self._starts[lane] = [float(item.get("ts", 0.0)) for item in items]

    def resolve_chain(self, event: dict[str, Any] | None) -> list[str]:
        if event is None:
            return []
        raw_stack = (event.get("args") or {}).get("stack")
        if raw_stack:
            lines = raw_stack.splitlines() if isinstance(raw_stack, str) else list(raw_stack)
            out: list[str] = []
            for item in lines:
                if isinstance(item, dict):
                    fp = item.get("file") or item.get("filename") or ""
                    ln = item.get("line") or item.get("lineno") or ""
                    fn = item.get("name") or item.get("func") or ""
                    out.append(f"{fp}:{ln}:{fn}" if fp else str(fn))
                else:
                    m = re.match(r'File "(.*)", line (\d+), in (.*)', str(item))
                    out.append(f"{m.group(1)}:{m.group(2)}:{m.group(3)}" if m else str(item))
            return out

        lane = (event.get("pid"), event.get("tid"))
        cands = self._by_lane.get(lane)
        if not cands:
            return []
        ts = float(event.get("ts", 0.0))
        idx = bisect.bisect_right(self._starts[lane], ts) - 1
        leaf = next(
            (
                cands[j]
                for j in range(idx, max(-1, idx - 512), -1)
                if float(cands[j].get("ts", 0.0)) + float(cands[j].get("dur", 0.0)) >= ts
            ),
            None,
        )
        chain, seen, cur = [], set(), leaf
        while cur is not None:
            args = cur.get("args") or {}
            py_id = args.get("Python id")
            if py_id in seen:
                break
            seen.add(py_id)
            chain.append(str(cur.get("name", "")))
            cur = self._by_py_id.get((cur.get("pid"), args.get("Python parent id")))
        return chain

    def summarize_frames(self, chain: list[str], *, limit: int = 8) -> dict[str, Any]:
        noise = next(
            (k for k, pat in _FIRST_USE_MARKERS.items() if any(pat.search(fr) for fr in chain)), ""
        )
        kept = [fr for fr in chain if fr and not self._drop.search(fr)]
        joined = " <- ".join(kept)
        layer_m = _LAYER_RE.search(joined)
        low = joined.lower()
        sublayer = (
            "attn"
            if any(t in low for t in ("attention", "self_attn", "indexer", "kda", "mla", "dsa"))
            else ("ffn" if any(t in low for t in ("mlp", "moe", "experts", "gate_up")) else "")
        )
        return {
            "first_use_kind": noise,
            "code_leaf": kept[0] if kept else "",
            "code_model": next((fr for fr in kept if "/models/" in fr or "_plugin" in fr), ""),
            "code_layer": next((fr for fr in kept if "/layers/" in fr), ""),
            "stack": " <- ".join(kept[:limit]),
            "layer_id": int(layer_m.group(1)) if layer_m else -1,
            "sublayer": sublayer,
        }


def parse_stage_traces(
    trace_paths: list[Path],
    *,
    out_dir: Path,
    rank: int | None = 0,
    rank_tag: str = "TP",
    per_layer: bool = False,
    hardware: dict[str, Any] | None = None,
    top_k: int = 15,
) -> dict[str, Any]:
    """Parse trace JSON/GZ files into source-attributed steady-state inventories and Roofline bounds."""
    rank_re = re.compile(rf"-{re.escape(rank_tag)}-(\d+)")
    unique = sorted({p.resolve() for p in trace_paths if p.is_file()})
    if rank is not None:
        tagged = [p for p in unique if rank_re.search(p.name)]
        if tagged:
            unique = [p for p in tagged if int(rank_re.search(p.name).group(1)) == rank]  # type: ignore[union-attr]
    if not unique:
        raise ValueError("No trace files matched the requested path and rank filter.")

    resolved_out = out_dir.resolve()
    resolved_out.mkdir(parents=True, exist_ok=True)
    hw_norm: dict[str, Any] | None = None
    if hardware:
        hbm_gbs = float(hardware.get("hbm_gbs") or (float(hardware.get("hbm_tb_s", 0.0)) * 1000.0))
        if hbm_gbs > 0:
            hw_norm = {
                "name": str(hardware.get("name", "custom")),
                "hbm_gbs": hbm_gbs,
                "peak_tops": {
                    str(k).upper(): float(v)
                    for k, v in (hardware.get("peak_tops") or {}).items()
                    if float(v) > 0
                },
            }

    rows: list[dict[str, Any]] = []
    stage_summaries: dict[str, Any] = {}
    for trace_fp in unique:
        opener = gzip.open if trace_fp.name.endswith(".gz") else open
        with opener(trace_fp, "rt", encoding="utf-8", errors="replace") as fh:
            raw = json.load(fh)
        events = list(raw.get("traceEvents", []) if isinstance(raw, dict) else raw)
        phase = _detect_trace_phase(trace_fp.name, events)
        rm = rank_re.search(trace_fp.name)
        file_rank = int(rm.group(1)) if rm else -1
        stage_rows, summary = _analyze_single_trace(
            events, phase=phase, rank=file_rank, per_layer=per_layer, hardware=hw_norm
        )
        rows.extend(stage_rows)
        stage_summaries[trace_fp.name] = {"phase": phase, "rank": file_rank, **summary}

    rows.sort(key=lambda r: (str(r["phase"]), int(r["rank"]), -float(r["gpu_us"])))
    for idx, row in enumerate(rows, start=1):
        row["id"] = idx

    fields = [
        "id",
        "phase",
        "rank",
        "work_kind",
        "steady",
        "layer_id",
        "sublayer",
        "cpu_op",
        "gpu_kernel",
        "input_dims",
        "dtype",
        "calls",
        "gpu_us",
        "gpu_us_avg",
        "pct_stage_busy",
        "roofline_floor_us_avg",
        "saveable_us_max",
        "bound_regime",
        "code_leaf",
        "code_model",
        "code_layer",
        "link",
        "stack",
    ]
    with (resolved_out / "op_inventory.csv").open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    (resolved_out / "op_inventory.json").write_text(
        json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    top_by_phase = {
        ph: sorted(
            [r for r in rows if r["phase"] == ph and r["steady"]], key=lambda r: -float(r["gpu_us"])
        )[:top_k]
        for ph in sorted({str(r["phase"]) for r in rows if r["steady"]})
    }
    summary_payload = {
        "traces": stage_summaries,
        "hardware": hw_norm,
        "total_rows": len(rows),
        "steady_rows": sum(1 for r in rows if r["steady"]),
        "top_steady_by_phase": top_by_phase,
    }
    (resolved_out / "stage_summary.json").write_text(
        json.dumps(summary_payload, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return summary_payload


def _analyze_single_trace(
    events: list[dict[str, Any]],
    *,
    phase: str,
    rank: int,
    per_layer: bool,
    hardware: dict[str, Any] | None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    resolver = _StackResolver(events)
    cpu_ops = sorted(
        (e for e in events if e.get("cat") == "cpu_op"), key=lambda e: float(e.get("ts", 0.0))
    )
    by_ext: dict[Any, list[dict[str, Any]]] = collections.defaultdict(list)
    rt_by_corr: dict[Any, dict[str, Any] | None] = {}
    for ev in events:
        cat, args = ev.get("cat"), ev.get("args") or {}
        if cat == "cpu_op" and args.get("External id") is not None:
            by_ext[args["External id"]].append(ev)
        elif cat in _RUNTIME_CATS and args.get("correlation") is not None:
            corr = args["correlation"]
            rt_by_corr[corr] = ev if corr not in rt_by_corr else None

    lanes: dict[tuple[Any, Any], tuple[list[dict[str, Any]], list[float], list[float]]] = (
        collections.defaultdict(lambda: ([], [], []))
    )
    cpu_frames: dict[int, dict[str, Any]] = {}
    for op in cpu_ops:
        cands, starts, max_ends = lanes[(op.get("pid"), op.get("tid"))]
        ts, end = float(op.get("ts", 0.0)), float(op.get("ts", 0.0)) + float(op.get("dur", 0.0))
        cands.append(op)
        starts.append(ts)
        max_ends.append(max(end, max_ends[-1]) if max_ends else end)
        cpu_frames[id(op)] = resolver.summarize_frames(resolver.resolve_chain(op))

    buckets: dict[tuple[Any, ...], dict[str, Any]] = {}
    steady_spans: list[tuple[float, float]] = []
    first_use_us = 0.0
    link_counts: collections.Counter[str] = collections.Counter()

    for kern in (ev for ev in events if ev.get("cat") in {"kernel", "gpu_memcpy", "gpu_memset"}):
        cpu_ev, link_mode, rt_ev = _match_cpu_op(kern, by_ext, rt_by_corr, lanes)
        link_counts[link_mode] += 1
        f_info = (
            cpu_frames[id(cpu_ev)]
            if cpu_ev is not None
            else resolver.summarize_frames(resolver.resolve_chain(rt_ev or kern))
        )
        if cpu_ev is not None and rt_ev is not None and not f_info["first_use_kind"]:
            rt_info = resolver.summarize_frames(resolver.resolve_chain(rt_ev))
            if rt_info["first_use_kind"]:
                f_info = {**f_info, "first_use_kind": rt_info["first_use_kind"]}

        k_name, cat = str(kern.get("name", "")), str(kern.get("cat", ""))
        if f_info["first_use_kind"]:
            w_kind = str(f_info["first_use_kind"])
        elif re.search(
            r"(?:mccl|nccl|rccl|all_reduce|allreduce|all_gather|reducescatter)", k_name, re.I
        ):
            w_kind = "communication"
        elif cat in {"gpu_memcpy", "gpu_memset"} or re.search(
            r"(?:memcpy|memset|copy_kernel)", k_name, re.I
        ):
            w_kind = "copy"
        else:
            w_kind = "compute"

        steady = phase in {"prefill", "decode"} and w_kind in {"compute", "communication", "copy"}
        ts, dur = float(kern.get("ts", 0.0)), float(kern.get("dur", 0.0))
        if steady:
            steady_spans.append((ts, ts + dur))
        else:
            first_use_us += dur

        c_args = (cpu_ev.get("args") or {}) if cpu_ev is not None else {}
        raw_dims, raw_dt = c_args.get("Input Dims") or [], c_args.get("Input type") or []
        dims = "x".join(
            "[" + ",".join(str(v) for v in d) + "]" if isinstance(d, list) else str(d)
            for d in raw_dims
        )[:240]
        dtype_raw = ",".join(str(x) for x in raw_dt if x)[:120]
        key = (
            cpu_ev.get("name", "<unmatched>") if cpu_ev is not None else "<unmatched>",
            k_name,
            dims,
            dtype_raw,
            w_kind,
            steady,
            f_info["code_leaf"],
            f_info["code_model"],
            f_info["code_layer"],
            f_info["layer_id"] if per_layer else -1,
            _DYN_SUFFIX_RE.sub("_#", f_info["stack"]),
        )
        agg = buckets.setdefault(
            key,
            {
                "calls": 0,
                "gpu_us": 0.0,
                "link": link_mode,
                "layer_id": f_info["layer_id"],
                "sublayer": f_info["sublayer"],
                "stack": f_info["stack"],
            },
        )
        agg["calls"] += 1
        agg["gpu_us"] += dur

    busy_us, wall_span_us = _union_interval_busy_us(steady_spans)
    out_rows: list[dict[str, Any]] = []
    for key, agg in buckets.items():
        cpu_op, k_name, dims, dtype_raw, w_kind, steady, leaf, mod_f, lay_f, _lid, _nst = key
        calls, gpu_us = int(agg["calls"]), round(float(agg["gpu_us"]), 2)
        avg_us = round(gpu_us / max(1, calls), 3)
        out_rows.append(
            {
                "phase": phase,
                "rank": rank,
                "work_kind": w_kind,
                "steady": steady,
                "layer_id": agg["layer_id"],
                "sublayer": agg["sublayer"],
                "cpu_op": cpu_op,
                "gpu_kernel": k_name,
                "input_dims": dims,
                "dtype": dtype_raw,
                "calls": calls,
                "gpu_us": gpu_us,
                "gpu_us_avg": avg_us,
                "pct_stage_busy": round((gpu_us / busy_us) * 100.0, 2)
                if (steady and busy_us > 0)
                else 0.0,
                **_estimate_gemm_roofline(
                    cpu_op, k_name, w_kind, dims, dtype_raw, avg_us, calls, hardware
                ),
                "code_leaf": leaf,
                "code_model": mod_f,
                "code_layer": lay_f,
                "link": agg["link"],
                "stack": agg["stack"],
            }
        )

    return out_rows, {
        "steady_device_busy_us": round(busy_us, 2),
        "steady_wall_span_us": round(wall_span_us, 2),
        "exposed_host_or_bubble_gap_us": round(max(0.0, wall_span_us - busy_us), 2),
        "device_duty_cycle_pct": round((busy_us / wall_span_us) * 100.0, 2)
        if wall_span_us > 0
        else 0.0,
        "excluded_first_use_us": round(first_use_us, 2),
        "link_modes": dict(link_counts),
    }


def _match_cpu_op(
    kern: dict[str, Any],
    by_ext: dict[Any, list[dict[str, Any]]],
    rt_by_corr: dict[Any, dict[str, Any] | None],
    lanes: dict[tuple[Any, Any], tuple[list[dict[str, Any]], list[float], list[float]]],
) -> tuple[dict[str, Any] | None, str, dict[str, Any] | None]:
    k_args = kern.get("args") or {}
    rt_ev = (
        rt_by_corr.get(k_args.get("correlation")) if k_args.get("correlation") is not None else None
    )
    ext_direct = k_args.get("External id")
    if ext_direct is not None and len(by_ext.get(ext_direct, ())) == 1:
        return by_ext[ext_direct][0], "direct", rt_ev
    if rt_ev is None:
        return None, "none", None
    ts, lane = float(rt_ev.get("ts", 0.0)), (rt_ev.get("pid"), rt_ev.get("tid"))
    pool = [
        c
        for c in by_ext.get((rt_ev.get("args") or {}).get("External id"), ())
        if (c.get("pid"), c.get("tid")) == lane
    ]
    if pool:
        inside = [
            c
            for c in pool
            if float(c.get("ts", 0.0)) <= ts <= float(c.get("ts", 0.0)) + float(c.get("dur", 0.0))
        ]
        if len(inside) == 1:
            return inside[0], "extid", rt_ev
        if len(pool) == 1:
            return pool[0], "extid_nearest", rt_ev
    cands, starts, max_ends = lanes.get(lane, ([], [], []))
    idx = bisect.bisect_right(starts, ts) - 1
    while idx >= 0 and max_ends[idx] >= ts:
        if float(cands[idx].get("ts", 0.0)) + float(cands[idx].get("dur", 0.0)) >= ts:
            return cands[idx], "contain", rt_ev
        idx -= 1
    return None, "runtime_only", rt_ev


def _union_interval_busy_us(spans: list[tuple[float, float]]) -> tuple[float, float]:
    if not spans:
        return 0.0, 0.0
    ordered = sorted(spans)
    first_start = cur_end = max_end = ordered[0][0]
    busy = 0.0
    for left, right in ordered:
        if right > left:
            busy += max(0.0, right - max(left, cur_end))
            cur_end = max_end = max(cur_end, right)
    return busy, max(0.0, max_end - first_start)


def _estimate_gemm_roofline(
    cpu_op: str,
    kernel_name: str,
    work_kind: str,
    dims_str: str,
    dtype_str: str,
    avg_us: float,
    calls: int,
    hw: dict[str, Any] | None,
) -> dict[str, Any]:
    empty = {"roofline_floor_us_avg": None, "saveable_us_max": None, "bound_regime": ""}
    if hw is None or not dims_str or work_kind != "compute":
        return empty
    if not any(
        t in f"{cpu_op} {kernel_name}".lower()
        for t in (
            "aten::mm",
            "aten::matmul",
            "aten::addmm",
            "aten::bmm",
            "_scaled_mm",
            "gemm",
            "mctlass",
            "mcblas",
            "cublas",
            "cutlass",
            "w8a8",
        )
    ):
        return empty
    shapes = [
        [int(x) for x in g.split(",") if x.strip().isdigit()]
        for g in re.findall(r"\[([0-9,\s]+)\]", dims_str)
    ]
    shapes = [s for s in shapes if len(s) >= 2 and min(s) > 0]
    if len(shapes) < 2:
        return empty
    a_s, b_s = shapes[0], shapes[1]
    if len(a_s) == 3 and len(b_s) == 3 and a_s[0] == b_s[0]:
        batch, m, k = a_s
        n = b_s[2] if b_s[1] == k else (b_s[1] if b_s[2] == k else 0)
    elif len(b_s) == 2:
        batch, m, k = 1, math.prod(a_s[:-1]), a_s[-1]
        n = b_s[1] if b_s[0] == k else (b_s[0] if b_s[1] == k else 0)
    else:
        return empty
    if min(batch, m, n, k) <= 0:
        return empty

    dt_low = f"{dtype_str} {kernel_name}".lower()
    if any(t in dt_low for t in ("int8", "signed char", "char", "w8a8")):
        prec, elem_b = "INT8", 1
    elif any(t in dt_low for t in ("float8", "fp8", "e4m3")):
        prec, elem_b = "FP8", 1
    elif "bfloat16" in dt_low or "bf16" in dt_low:
        prec, elem_b = "BF16", 2
    else:
        prec, elem_b = "FP16", 2

    flops = float(2 * batch * m * n * k)
    traffic = float(batch * (m * k * elem_b + k * n * elem_b + m * n * 2))
    mem_us = (traffic / (hw["hbm_gbs"] * 1e9)) * 1e6
    peak = (
        hw["peak_tops"].get(prec)
        or hw["peak_tops"].get("BF16")
        or hw["peak_tops"].get("FP16")
        or 0.0
    )
    comp_us = ((flops / (peak * 1e12)) * 1e6) if peak > 0 else 0.0
    floor_us = max(mem_us, comp_us)
    return {
        "roofline_floor_us_avg": round(floor_us, 3),
        "saveable_us_max": round(max(0.0, (avg_us - floor_us) * calls), 2),
        "bound_regime": f"{prec}-{'HBM' if mem_us >= comp_us else 'Compute'}",
    }


def _detect_trace_phase(filename: str, events: list[dict[str, Any]]) -> str:
    upper = filename.upper()
    if "EXTEND" in upper or "PREFILL" in upper:
        return "prefill"
    if "DECODE" in upper:
        return "decode"
    seen = {
        "prefill"
        if str(e.get("name", "")).endswith((": forward_extend", ": forward_prefill"))
        else "decode"
        for e in events
        if e.get("cat") == "python_function"
        and str(e.get("name", "")).endswith(
            (": forward_extend", ": forward_prefill", ": forward_decode")
        )
    }
    return next(iter(seen)) if len(seen) == 1 else "unknown"


def _http_post_json(
    url: str, payload: dict[str, Any], *, admin_api_key: str = "", timeout: float = 120.0
) -> Any:
    headers = {"Content-Type": "application/json"}
    if admin_api_key:
        headers["Authorization"] = f"Bearer {admin_api_key}"
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode("utf-8"), headers=headers, method="POST"
    )
    with _DIRECT_OPENER.open(req, timeout=timeout) as resp:
        text = resp.read().decode("utf-8", errors="replace")
        return json.loads(text) if text.strip() else {}


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for `capture` and `parse`."""
    parser = argparse.ArgumentParser(
        description="Stage-Split Eager Trace Capturer & Roofline Parser"
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_cap = sub.add_parser("capture")
    p_cap.add_argument("--url", default="http://127.0.0.1:30000")
    p_cap.add_argument("--out-dir", type=Path, required=True)
    p_cap.add_argument("--profile-id", default="")
    p_cap.add_argument("--num-steps", type=int, default=4)
    p_cap.add_argument("--prompt-words", type=int, default=512)
    p_cap.add_argument("--max-new-tokens", type=int, default=12)
    p_cap.add_argument("--warmup-tokens", type=int, default=12)
    p_cap.add_argument("--admin-key", default=os.environ.get("SGLANG_ADMIN_API_KEY", ""))

    p_par = sub.add_parser("parse")
    p_par.add_argument("traces", nargs="+")
    p_par.add_argument("--out-dir", type=Path, required=True)
    p_par.add_argument("--rank", type=int, default=0)
    p_par.add_argument("--rank-tag", default="TP")
    p_par.add_argument("--per-layer", action="store_true")
    p_par.add_argument("--hardware-json", default="")
    p_par.add_argument("--top", type=int, default=15)

    args = parser.parse_args(argv)
    if args.cmd == "capture":
        res = capture_sglang_stage_traces(
            base_url=args.url,
            out_dir=args.out_dir,
            profile_id=args.profile_id,
            num_steps=args.num_steps,
            prompt_len_words=args.prompt_words,
            max_new_tokens=args.max_new_tokens,
            warmup_tokens=args.warmup_tokens,
            admin_api_key=args.admin_key,
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    expanded = [Path(hit) for pat in args.traces for hit in (glob.glob(pat) or [pat])]
    hw_cfg = None
    if args.hardware_json:
        hw_fp = Path(args.hardware_json)
        hw_cfg = json.loads(
            hw_fp.read_text(encoding="utf-8") if hw_fp.is_file() else args.hardware_json
        )
    summary = parse_stage_traces(
        expanded,
        out_dir=args.out_dir,
        rank=None if args.rank < 0 else args.rank,
        rank_tag=args.rank_tag,
        per_layer=args.per_layer,
        hardware=hw_cfg,
        top_k=args.top,
    )
    for name, info in (summary.get("traces") or {}).items():
        print(
            f"[{name}] phase={info['phase']} busy_us={info['steady_device_busy_us']} "
            f"gap_us={info['exposed_host_or_bubble_gap_us']} duty={info['device_duty_cycle_pct']}% "
            f"excluded_init_us={info['excluded_first_use_us']}"
        )
    for phase, items in (summary.get("top_steady_by_phase") or {}).items():
        print(f"\n=== {phase.upper()} Top Steady GPU Hotspots ===")
        for r in items:
            rf = (
                f" floor={r['roofline_floor_us_avg']}us save<={r['saveable_us_max']}us({r['bound_regime']})"
                if r.get("roofline_floor_us_avg") is not None
                else ""
            )
            print(
                f"{r['gpu_us']:>10.1f}us ({r['pct_stage_busy']:>5.1f}%) {r['calls']:>5}x "
                f"{r['cpu_op'][:26]:<26} -> {r['gpu_kernel'][:46]:<46}{rf} | {r['code_leaf'][:64]}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
