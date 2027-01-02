# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
# Adapted from Apache-2.0 profiler, eager-attribution, and Roofline tools in
# Truth-Ke/InferRSI-Serving, sgl-project/sglang, and Aston-zeal/RSInfer-ascend.

"""Stage-split profiler capture, single-pass streaming parser, overlap, pairs, and Roofline.

Supports CUDA, ROCm/HIP, MetaX MACA, and Ascend NPU traces across SGLang, vLLM, and
OpenAI-compatible HTTP endpoints. Zero third-party dependencies; Python 3.10+.
"""

from __future__ import annotations

import argparse
import bisect
import collections
import contextlib
import csv
import glob
import json
import math
import os
import re
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from trace_core import (
    KERNEL_CATS,
    RUNTIME_CATS,
    PyFrame,
    RuntimeEvent,
    TraceStream,
    classify_sublayer,
    classify_work_kind,
    format_input_dims,
    format_input_dtypes,
    is_gemm_candidate,
    merge_runtime_event,
    parse_inline_stack,
    resolve_lane_stacks,
    summarize_stack,
)

__all__ = ["capture_stage_traces", "main", "parse_stage_traces"]

_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
_DYN_SUFFIX_RE = re.compile(r"_\d+(?= <-|$)")
_SHAPE_RE = re.compile(r"\[([^\]]*)\]")
_SKIP_PH = frozenset({"M", "s", "t", "f", "C"})
_FIELDS = (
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
    "exclusive_us",
    "hidden_us",
    "pct_kernel_sum",
    "pct_stage_busy",
    "roofline_floor_us_avg",
    "saveable_us_max",
    "bound_regime",
    "code_leaf",
    "code_model",
    "code_layer",
    "link",
    "stack",
)
_PEAK_ORDER = {
    "FP4": ("FP4", "FP8", "BF16", "FP16"),
    "INT4": ("INT4", "INT8", "FP8", "BF16", "FP16"),
    "FP8": ("FP8", "BF16", "FP16"),
    "INT8": ("INT8", "FP8", "BF16", "FP16"),
    "FP32": ("FP32", "TF32", "BF16", "FP16"),
    "BF16": ("BF16", "FP16"),
    "FP16": ("FP16", "BF16"),
}
_DTYPE_RULES = (
    (("float4", "fp4", "nvfp4", "mxfp4", "e2m1"), ("FP4", 0.5)),
    (("int4", "uint4", "qint4"), ("INT4", 0.5)),
    (("float8", "fp8", "e4m3", "e5m2"), ("FP8", 1.0)),
    (("int8", "qint8", "signed char"), ("INT8", 1.0)),
    (("bfloat16", "bf16"), ("BF16", 2.0)),
    (("half", "float16", "fp16"), ("FP16", 2.0)),
    (("float32", "fp32"), ("FP32", 4.0)),
)


@dataclass(slots=True)
class _CpuOp:
    pid: Any
    tid: Any
    ts: float
    end: float
    name: str
    ext_id: Any
    dims: str
    dtypes: str
    raw_stack: Any


@dataclass(slots=True)
class _Kernel:
    kid: int
    pid: Any
    tid: Any
    stream: str
    ts: float
    dur: float
    cat_low: str
    name: str
    corr: Any
    ext_id: Any
    dims: str
    dtypes: str
    raw_stack: Any
    exclusive_us: float = 0.0
    hidden_us: float = 0.0


def capture_stage_traces(
    *,
    base_url: str,
    out_dir: Path,
    engine: str = "sglang",
    workload: str = "auto",
    profile_by_stage: bool | None = None,
    profile_id: str = "",
    num_steps: int = 5,
    warmup_requests: int = 2,
    warmup_tokens: int = 12,
    prompt_len_words: int = 1024,
    decode_prompt_words: int = 16,
    max_new_tokens: int = 16,
    model_name: str = "",
    admin_api_key: str = "",
    probe_delay_seconds: float = 0.25,
    flush_wait_seconds: float = 4.0,
    timeout: float = 600.0,
) -> dict[str, Any]:
    """Warm up a live serving endpoint and capture stage-separated `EXTEND` and `DECODE` traces."""
    out = out_dir.resolve()
    out.mkdir(parents=True, exist_ok=True)
    root = base_url.rstrip("/")
    pid_tag = profile_id or f"stage_{int(time.time())}"
    eng = _resolve_engine(engine, root)
    model = model_name or _resolve_model(eng, root)

    split = (
        (eng == "sglang" and workload == "auto")
        if profile_by_stage is None
        else (bool(profile_by_stage) and eng == "sglang")
    )
    wl = (
        "stage_split"
        if (split and workload == "auto")
        else ("both" if workload == "auto" else workload)
    )
    plan = (
        [("stage_split", True, max(16, prompt_len_words), max(2, max_new_tokens))]
        if wl == "stage_split"
        else (
            (
                [("prefill", False, max(32, prompt_len_words), 1)]
                if wl in ("both", "prefill")
                else []
            )
            + (
                [("decode", False, max(4, decode_prompt_words), max(4, max_new_tokens))]
                if wl in ("both", "decode")
                else []
            )
        )
    )

    before = _list_traces(out)
    runs: list[dict[str, Any]] = []
    delay, fwait = max(0.0, probe_delay_seconds), max(0.0, flush_wait_seconds)
    for idx, (stage, by_stage, p_words, g_toks) in enumerate(plan, start=1):
        sub_dir = out if (by_stage or eng == "vllm") else (out / stage)
        sub_dir.mkdir(parents=True, exist_ok=True)
        stage_before = _list_traces(out)
        rec = _run_window(
            eng,
            root,
            model,
            sub_dir,
            pid_tag if by_stage else f"{pid_tag}_{stage}",
            by_stage,
            num_steps,
            warmup_requests,
            warmup_tokens,
            p_words,
            g_toks,
            admin_api_key,
            delay,
            fwait,
            timeout,
            idx * 100,
        )
        if not by_stage and eng == "vllm":
            dest = out / stage
            dest.mkdir(parents=True, exist_ok=True)
            for rel in sorted(_list_traces(out) - stage_before):
                fp = out / rel
                if fp.parent == out:
                    fp.replace(dest / fp.name)
        runs.append({"stage": stage, **rec})

    created = sorted(_list_traces(out) - before)
    meta = {
        "ok": bool(created),
        "engine": eng,
        "workload": wl,
        "base_url": root,
        "profile_id": pid_tag,
        "runs": runs,
        "trace_files": [str(out / rel) for rel in created],
    }
    (out / f"{pid_tag}.capture_meta.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return meta


def parse_stage_traces(
    trace_paths: list[Path],
    *,
    out_dir: Path,
    rank: int | None = 0,
    rank_tag: str = "TP",
    per_layer: bool = False,
    hardware: dict[str, Any] | None = None,
    top_k: int = 15,
    max_pair_gap_us: float = 50.0,
) -> dict[str, Any]:
    """Stream-parse trace files into op inventory, overlap summary, adjacent pairs, and Roofline."""
    rank_re = re.compile(rf"(?:-|_){re.escape(rank_tag)}(?:-|_)?(\d+)", re.IGNORECASE)
    unique = sorted({p.resolve() for p in trace_paths if p.is_file()})
    if rank is not None:
        tagged = [p for p in unique if rank_re.search(p.name)]
        if tagged:
            unique = [p for p in tagged if int(rank_re.search(p.name).group(1)) == rank]  # type: ignore[union-attr]
    if not unique:
        raise ValueError("No trace files matched the requested path and rank filter.")

    out = out_dir.resolve()
    out.mkdir(parents=True, exist_ok=True)
    hw = _norm_hw(hardware)

    rows, pairs, comms = [], [], []
    traces_meta: dict[str, Any] = {}
    for fp in unique:
        rm = rank_re.search(fp.name)
        s_rows, summary, s_pairs, s_comm = _analyze_trace(
            fp, int(rm.group(1)) if rm else -1, per_layer, hw, max_pair_gap_us
        )
        rows.extend(s_rows)
        pairs.extend(s_pairs)
        comms.extend(s_comm)
        lbl = (
            f"{fp.parent.name}/{fp.name}"
            if fp.parent.name.lower() in {"prefill", "extend", "decode"}
            else fp.name
        )
        traces_meta[lbl] = summary

    rows.sort(key=lambda r: (str(r["phase"]), int(r["rank"]), -float(r["gpu_us"])))
    for i, r in enumerate(rows, start=1):
        r["id"] = i
    pairs.sort(key=lambda p: -float(p["pair_exclusive_us"]))
    comms.sort(key=lambda c: -float(c["exclusive_us"]))

    with (out / "op_inventory.csv").open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=_FIELDS, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    (out / "op_inventory.json").write_text(
        json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    top_by_phase = {
        ph: sorted(
            [r for r in rows if r["phase"] == ph and r["steady"]], key=lambda r: -float(r["gpu_us"])
        )[:top_k]
        for ph in sorted({str(r["phase"]) for r in rows if r["steady"]})
    }
    payload = {
        "traces": traces_meta,
        "hardware": hw,
        "total_rows": len(rows),
        "steady_rows": sum(1 for r in rows if r["steady"]),
        "top_steady_by_phase": top_by_phase,
        "adjacent_pairs": pairs[: top_k * 2],
        "exposed_comm": comms[: top_k * 2],
    }
    (out / "stage_summary.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return payload


def _norm_hw(hw: dict[str, Any] | None) -> dict[str, Any] | None:
    if not hw:
        return None
    hbm = float(hw.get("hbm_gbs") or (float(hw.get("hbm_tb_s", 0.0)) * 1000.0))
    if hbm <= 0:
        return None
    return {
        "name": str(hw.get("name", "custom")),
        "hbm_gbs": hbm,
        "peak_tops": {
            str(k).upper(): float(v) for k, v in (hw.get("peak_tops") or {}).items() if float(v) > 0
        },
    }


def _analyze_trace(
    trace_fp: Path, rank: int, per_layer: bool, hw: dict[str, Any] | None, max_pair_gap_us: float
) -> tuple[list[dict[str, Any]], dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]:
    py_frames: list[PyFrame] = []
    cpu_ops: list[_CpuOp] = []
    rt_by_corr: dict[Any, RuntimeEvent] = {}
    kernels: list[_Kernel] = []
    hints: set[str] = set()

    stream = TraceStream(trace_fp, normalize_time=False)
    for ev in stream:
        if ev.get("ph") in _SKIP_PH:
            continue
        cat_low, name = str(ev.get("cat", "")).lower(), str(ev.get("name", ""))
        if cat_low in {"python_function", "user_annotation", "gpu_user_annotation"}:
            if name.endswith((": forward_extend", ": forward_prefill")) or name in {
                "forward_extend",
                "forward_prefill",
            }:
                hints.add("prefill")
            elif name.endswith(": forward_decode") or name == "forward_decode":
                hints.add("decode")

        ts = float(ev.get("ts") or 0.0)
        dur = max(0.0, float(ev.get("dur") or 0.0))
        args, pid, tid = ev.get("args") or {}, ev.get("pid"), ev.get("tid")
        corr = (
            args.get("correlation")
            if args.get("correlation") is not None
            else args.get("correlation_id")
        )

        if cat_low == "python_function":
            py_frames.append(
                PyFrame(
                    pid,
                    tid,
                    ts,
                    ts + dur,
                    name,
                    args.get("Python id"),
                    args.get("Python parent id"),
                )
            )
        elif cat_low == "cpu_op":
            cpu_ops.append(
                _CpuOp(
                    pid,
                    tid,
                    ts,
                    ts + dur,
                    name,
                    args.get("External id"),
                    format_input_dims(args.get("Input Dims")),
                    format_input_dtypes(args.get("Input type")),
                    args.get("stack"),
                )
            )
        elif cat_low in RUNTIME_CATS and corr is not None:
            rt_by_corr[corr] = merge_runtime_event(
                rt_by_corr.get(corr),
                RuntimeEvent(
                    pid,
                    tid,
                    ts,
                    ts + dur,
                    cat_low,
                    name,
                    corr,
                    args.get("External id"),
                    args.get("stack"),
                ),
            )
        elif cat_low in KERNEL_CATS:
            s_val = args.get("stream")
            s_key = f"{pid}:s{s_val}" if s_val is not None else f"{pid}:t{tid}"
            kernels.append(
                _Kernel(
                    len(kernels),
                    pid,
                    tid,
                    s_key,
                    ts,
                    dur,
                    cat_low,
                    name,
                    corr,
                    args.get("External id"),
                    format_input_dims(args.get("Input Dims")),
                    format_input_dtypes(args.get("Input type")),
                    args.get("stack"),
                )
            )

    scale = stream.time_scale_to_us
    if scale != 1.0:
        py_frames = [
            PyFrame(f.pid, f.tid, f.ts * scale, f.end * scale, f.name, f.py_id, f.parent_id)
            for f in py_frames
        ]
        for op in cpu_ops:
            op.ts, op.end = op.ts * scale, op.end * scale
        for rt in rt_by_corr.values():
            rt.ts, rt.end = rt.ts * scale, rt.end * scale
        for k in kernels:
            k.ts, k.dur = k.ts * scale, k.dur * scale

    phase = _detect_phase(trace_fp, hints)
    cpu_ops.sort(key=lambda op: (op.ts, -(op.end - op.ts)))

    by_ext: dict[Any, list[_CpuOp]] = collections.defaultdict(list)
    lanes: dict[tuple[Any, Any], tuple[list[_CpuOp], list[float], list[float]]] = (
        collections.defaultdict(lambda: ([], [], []))
    )
    for op in cpu_ops:
        if op.ext_id is not None:
            by_ext[op.ext_id].append(op)
        cands, starts, max_ends = lanes[(op.pid, op.tid)]
        cands.append(op)
        starts.append(op.ts)
        max_ends.append(max(op.end, max_ends[-1]) if max_ends else op.end)

    matched, link_counts = [], collections.Counter()
    queries: list[tuple[int, Any, Any, float]] = []
    queried: set[int] = set()
    inline: dict[int, list[str]] = {}
    for k in kernels:
        cpu_ev, mode, rt_ev = _match_cpu_op(k, by_ext, rt_by_corr, lanes)
        link_counts[mode] += 1
        matched.append((k, cpu_ev, mode, rt_ev))
        for src in (cpu_ev, rt_ev, k if (cpu_ev is None and rt_ev is None) else None):
            if src is None or id(src) in queried or id(src) in inline:
                continue
            if src.raw_stack:
                inline[id(src)] = parse_inline_stack(src.raw_stack)
            else:
                queried.add(id(src))
                queries.append((id(src), src.pid, src.tid, src.ts))

    swept = resolve_lane_stacks(py_frames, queries)
    scache: dict[int, dict[str, Any]] = {}

    def _sinfo(obj: Any) -> dict[str, Any]:
        oid = id(obj)
        if oid not in scache:
            scache[oid] = summarize_stack(inline.get(oid) or swept.get(oid) or [])
        return scache[oid]

    annotated, steady_kernels, first_use_us = [], [], 0.0
    for k, cpu_ev, mode, rt_ev in matched:
        f_info = _sinfo(cpu_ev if cpu_ev is not None else (rt_ev or k))
        if cpu_ev is not None and rt_ev is not None and not f_info["first_use_kind"]:
            rt_noise = _sinfo(rt_ev)["first_use_kind"]
            if rt_noise:
                f_info = {**f_info, "first_use_kind": rt_noise}
        w_kind = classify_work_kind(k.name, k.cat_low, str(f_info["first_use_kind"]))
        steady = phase in {"prefill", "decode", "mixed"} and w_kind in {
            "compute",
            "communication",
            "copy",
        }
        if steady:
            steady_kernels.append(k)
        else:
            first_use_us += k.dur
        annotated.append((k, cpu_ev, mode, f_info, w_kind, steady))

    ov = _overlap_metrics(steady_kernels)
    busy_us, wall_us = ov["steady_device_busy_us"], ov["steady_wall_span_us"]
    ksum_us = sum(k.dur for k in steady_kernels)

    buckets: dict[tuple[Any, ...], list[Any]] = {}
    steady_recs: list[tuple[_Kernel, str, str, str]] = []
    for k, cpu_ev, mode, f_info, w_kind, steady in annotated:
        dims = cpu_ev.dims if (cpu_ev is not None and cpu_ev.dims) else k.dims
        dt = cpu_ev.dtypes if (cpu_ev is not None and cpu_ev.dtypes) else k.dtypes
        c_name = cpu_ev.name if cpu_ev is not None else "<unmatched>"
        sub = f_info["sublayer"] or classify_sublayer(f"{c_name} {k.name}".lower())
        lid: int | str = f_info["layer_id"] if per_layer else "all"
        key = (
            c_name,
            k.name,
            dims,
            dt,
            w_kind,
            steady,
            f_info["code_leaf"],
            f_info["code_model"],
            f_info["code_layer"],
            lid,
            sub,
            _DYN_SUFFIX_RE.sub("_#", f_info["stack"]),
        )
        agg = buckets.setdefault(key, [0, 0.0, 0.0, 0.0, mode, f_info["stack"]])
        agg[0] += 1
        agg[1] += k.dur
        if steady:
            agg[2] += k.exclusive_us
            agg[3] += k.hidden_us
            steady_recs.append((k, c_name, w_kind, f_info["code_leaf"]))

    out_rows: list[dict[str, Any]] = []
    comm_acc: dict[tuple[str, str, str], list[float]] = {}
    for key, agg in buckets.items():
        c_op, k_name, dims, dt, w_kind, steady, leaf, mod_f, lay_f, lid, sub, _ = key
        calls, gpu_us = int(agg[0]), round(float(agg[1]), 2)
        avg_us = round(gpu_us / max(1, calls), 3)
        out_rows.append(
            {
                "phase": phase,
                "rank": rank,
                "work_kind": w_kind,
                "steady": steady,
                "layer_id": lid,
                "sublayer": sub,
                "cpu_op": c_op,
                "gpu_kernel": k_name,
                "input_dims": dims,
                "dtype": dt,
                "calls": calls,
                "gpu_us": gpu_us,
                "gpu_us_avg": avg_us,
                "exclusive_us": round(float(agg[2]), 2),
                "hidden_us": round(float(agg[3]), 2),
                "pct_kernel_sum": round((gpu_us / ksum_us) * 100.0, 2)
                if (steady and ksum_us > 0)
                else 0.0,
                "pct_stage_busy": round((gpu_us / busy_us) * 100.0, 2)
                if (steady and busy_us > 0)
                else 0.0,
                **_gemm_roofline(c_op, k_name, w_kind, dims, dt, avg_us, calls, hw),
                "code_leaf": leaf,
                "code_model": mod_f,
                "code_layer": lay_f,
                "link": agg[4],
                "stack": agg[5],
            }
        )
        if steady and w_kind == "communication":
            s = comm_acc.setdefault((c_op, k_name, leaf), [0.0, 0.0, 0.0, 0.0])
            s[0], s[1], s[2], s[3] = s[0] + calls, s[1] + agg[1], s[2] + agg[2], s[3] + agg[3]

    adj_pairs = _mine_pairs(steady_recs, phase, rank, max_pair_gap_us)
    exposed_comm = sorted(
        [
            {
                "phase": phase,
                "rank": rank,
                "cpu_op": c_op,
                "gpu_kernel": k_name,
                "code_leaf": leaf,
                "calls": int(v[0]),
                "gpu_us": round(v[1], 2),
                "exclusive_us": round(v[2], 2),
                "hidden_us": round(v[3], 2),
                "exposed_pct": round((v[2] / v[1]) * 100.0, 1) if v[1] > 0 else 0.0,
                "pct_stage_busy": round((v[2] / busy_us) * 100.0, 2) if busy_us > 0 else 0.0,
            }
            for (c_op, k_name, leaf), v in comm_acc.items()
        ],
        key=lambda item: -float(item["exclusive_us"]),
    )
    summary = {
        "phase": phase,
        "rank": rank,
        "display_time_unit": stream.display_time_unit,
        "truncated": stream.truncated,
        "steady_device_busy_us": round(busy_us, 2),
        "steady_wall_span_us": round(wall_us, 2),
        "steady_kernel_sum_us": round(ksum_us, 2),
        "exposed_host_gap_us": round(max(0.0, wall_us - busy_us), 2),
        "device_duty_cycle_pct": round((busy_us / wall_us) * 100.0, 2) if wall_us > 0 else 0.0,
        "total_overlap_us": round(ov["total_overlap_us"], 2),
        "max_concurrent_streams": int(ov["max_concurrent_streams"]),
        "excluded_first_use_us": round(first_use_us, 2),
        "link_modes": dict(link_counts),
        "adjacent_pairs_count": len(adj_pairs),
        "exposed_comm_count": len(exposed_comm),
    }
    return out_rows, summary, adj_pairs, exposed_comm


def _overlap_metrics(kernels: list[_Kernel]) -> dict[str, float]:
    points: list[tuple[float, int, int]] = []
    by_id: dict[int, _Kernel] = {}
    first_ts: float | None = None
    last_end = 0.0
    for k in kernels:
        if k.dur <= 0.0:
            continue
        end = k.ts + k.dur
        by_id[k.kid] = k
        points.extend(((k.ts, 1, k.kid), (end, 0, k.kid)))
        first_ts = k.ts if first_ts is None else min(first_ts, k.ts)
        last_end = max(last_end, end)
    if not points or first_ts is None:
        return {
            "steady_device_busy_us": 0.0,
            "steady_wall_span_us": 0.0,
            "total_overlap_us": 0.0,
            "max_concurrent_streams": 0.0,
        }

    points.sort(key=lambda item: (item[0], item[1]))
    active: dict[int, _Kernel] = {}
    streams: collections.Counter[str] = collections.Counter()
    prev_t: float | None = None
    busy_us = overlap_us = 0.0
    max_s = 0
    for cur_t, is_start, kid in points:
        if prev_t is not None and cur_t > prev_t and active:
            seg, ns = cur_t - prev_t, len(streams)
            busy_us += seg
            max_s = max(max_s, ns)
            if ns >= 2:
                overlap_us += seg
                for ev in active.values():
                    ev.hidden_us += seg
            else:
                for ev in active.values():
                    ev.exclusive_us += seg
        if is_start == 0:
            rem = active.pop(kid, None)
            if rem is not None:
                streams[rem.stream] -= 1
                if streams[rem.stream] <= 0:
                    del streams[rem.stream]
        else:
            ev = by_id[kid]
            active[kid] = ev
            streams[ev.stream] += 1
        prev_t = cur_t
    return {
        "steady_device_busy_us": busy_us,
        "steady_wall_span_us": max(0.0, last_end - first_ts),
        "total_overlap_us": overlap_us,
        "max_concurrent_streams": float(max_s),
    }


def _mine_pairs(
    recs: list[tuple[_Kernel, str, str, str]],
    phase: str,
    rank: int,
    max_gap_us: float,
    small_max_us: float = 100.0,
) -> list[dict[str, Any]]:
    by_stream: dict[str, list[tuple[_Kernel, str, str, str]]] = collections.defaultdict(list)
    for rec in recs:
        by_stream[rec[0].stream].append(rec)
    stats: dict[tuple[str, str, str, str, str, str], list[float]] = {}
    for items in by_stream.values():
        items.sort(key=lambda r: (r[0].ts, r[0].ts + r[0].dur))
        for i in range(len(items) - 1):
            ka, oa, t_a, la = items[i]
            kb, ob, t_b, lb = items[i + 1]
            if t_a == "communication" or t_b == "communication":
                continue
            gap = max(0.0, kb.ts - (ka.ts + ka.dur))
            if gap > max_gap_us:
                continue
            s = stats.setdefault((oa, ka.name, la, ob, kb.name, lb), [0.0, 0.0, 0.0, 0.0, 0.0])
            s[0], s[1], s[2], s[3], s[4] = (
                s[0] + 1,
                s[1] + ka.dur,
                s[2] + kb.dur,
                s[3] + ka.exclusive_us + kb.exclusive_us,
                s[4] + gap,
            )

    leads = [
        {
            "phase": phase,
            "rank": rank,
            "status": "candidate",
            "op_a": oa,
            "op_b": ob,
            "kernel_a": ka,
            "kernel_b": kb,
            "count": int(v[0]),
            "pair_gpu_us": round(v[1] + v[2], 2),
            "pair_exclusive_us": round(v[3], 2),
            "avg_a_us": round(v[1] / v[0], 2),
            "avg_b_us": round(v[2] / v[0], 2),
            "avg_gap_us": round(v[4] / v[0], 2),
            "code_a": la,
            "code_b": lb,
        }
        for (oa, ka, la, ob, kb, lb), v in stats.items()
        if v[0] >= 2 and min(v[1] / v[0], v[2] / v[0]) <= small_max_us
    ]
    leads.sort(key=lambda item: -float(item["pair_exclusive_us"]))
    return leads


def _match_cpu_op(
    k: _Kernel,
    by_ext: dict[Any, list[_CpuOp]],
    rt_by_corr: dict[Any, RuntimeEvent],
    lanes: dict[tuple[Any, Any], tuple[list[_CpuOp], list[float], list[float]]],
) -> tuple[_CpuOp | None, str, RuntimeEvent | None]:
    rt = rt_by_corr.get(k.corr) if k.corr is not None else None
    if k.ext_id is not None and len(by_ext.get(k.ext_id, ())) == 1:
        return by_ext[k.ext_id][0], "direct", rt
    if rt is None:
        return None, "none", None
    ts, lane = rt.ts, (rt.pid, rt.tid)
    if rt.ext_id is not None:
        pool = [c for c in by_ext.get(rt.ext_id, ()) if (c.pid, c.tid) == lane]
        if pool:
            inside = [c for c in pool if c.ts <= ts <= c.end]
            if len(inside) == 1:
                return inside[0], "extid", rt
            if len(pool) == 1:
                return pool[0], "extid_nearest", rt
    cands, starts, max_ends = lanes.get(lane, ([], [], []))
    idx = bisect.bisect_right(starts, ts) - 1
    while idx >= 0 and max_ends[idx] >= ts:
        if cands[idx].end >= ts:
            return cands[idx], "contain", rt
        idx -= 1
    return None, "runtime_only", rt


def _parse_dtype(token: str) -> tuple[str, float] | None:
    low = token.strip().lower()
    if not low:
        return None
    for tags, res in _DTYPE_RULES:
        if any(t in low for t in tags):
            return res
    if low in {"char", "unsigned char", "uint8"}:
        return "INT8", 1.0
    return ("FP32", 4.0) if low == "float" else None


def _resolve_precision(
    dtype_str: str, kernel_name: str, is_addmm: bool
) -> tuple[str, float, float, float]:
    """Resolve `(prec, act_b, wt_b, out_b)` from `Input type`, never matching `'char'` in C++ symbols."""
    parsed = [_parse_dtype(tok) for tok in (dtype_str.split(",") if dtype_str else [])]
    bias_dt = parsed[0] if (is_addmm and len(parsed) >= 3) else None
    if is_addmm and len(parsed) >= 3:
        a_dt, b_dt = parsed[1], parsed[2]
    else:
        valid = [p for p in parsed if p is not None]
        a_dt, b_dt = (
            (valid[0] if valid else None),
            (valid[1] if len(valid) >= 2 else (valid[0] if valid else None)),
        )

    k_low = kernel_name.lower()
    if a_dt is not None or b_dt is not None:
        a_tag, a_b = a_dt if a_dt is not None else b_dt  # type: ignore[misc]
        b_tag, b_b = b_dt if b_dt is not None else (a_tag, a_b)
        prec = b_tag if b_b <= a_b else a_tag
    else:
        prec, a_b, b_b = "FP16", 2.0, 2.0
        for tags, spec in (
            (("w4a16",), ("FP4" if "fp4" in k_low else "INT4", 2.0, 0.5)),
            (("w4a8",), ("FP4" if "fp4" in k_low else "INT4", 1.0, 0.5)),
            (("nvfp4", "mxfp4", "fp4", "e2m1", "w4a4"), ("FP4", 0.5, 0.5)),
            (("int4", "s4_"), ("INT4", 2.0, 0.5)),
            (("float8", "fp8", "e4m3", "e5m2"), ("FP8", 1.0, 1.0)),
            (("int8", "s8_"), ("INT8", 1.0, 1.0)),
            (("bf16", "bfloat16"), ("BF16", 2.0, 2.0)),
            (("fp32", "sgemm"), ("FP32", 4.0, 4.0)),
        ):
            if any(t in k_low for t in tags):
                prec, a_b, b_b = spec
                break

    if "w4a16" in k_low:
        prec, a_b, b_b = ("FP4" if "fp4" in k_low else "INT4"), 2.0, 0.5
    elif "w4a8" in k_low:
        prec, a_b, b_b = ("FP4" if "fp4" in k_low else "INT4"), 1.0, 0.5
    elif any(t in k_low for t in ("nvfp4", "mxfp4", "fp4", "e2m1", "w4a4")):
        prec, a_b, b_b = "FP4", 0.5, 0.5

    if bias_dt is not None:
        out_b = bias_dt[1]
    elif "fp32_out" in k_low or "f32_out" in k_low or prec == "FP32":
        out_b = 4.0
    elif "fp8_out" in k_low or "e4m3_out" in k_low:
        out_b = 1.0
    else:
        out_b = 2.0
    return prec, a_b, b_b, out_b


def _gemm_roofline(
    cpu_op: str,
    k_name: str,
    w_kind: str,
    dims: str,
    dt: str,
    avg_us: float,
    calls: int,
    hw: dict[str, Any] | None,
) -> dict[str, Any]:
    empty = {"roofline_floor_us_avg": None, "saveable_us_max": None, "bound_regime": ""}
    if hw is None or not dims or w_kind != "compute" or not is_gemm_candidate(cpu_op, k_name):
        return empty
    raw = [[int(x) for x in g.split(",") if x.strip().isdigit()] for g in _SHAPE_RE.findall(dims)]
    is_addmm = cpu_op.lower() in {"aten::addmm", "aten::_addmm_activation", "addmm"}
    if is_addmm:
        if (
            len(raw) < 3
            or len(raw[1]) < 2
            or len(raw[2]) < 2
            or min(raw[1]) <= 0
            or min(raw[2]) <= 0
        ):
            return empty
        a_s, b_s = raw[1], raw[2]
    else:
        mats = [s for s in raw if len(s) >= 2 and min(s) > 0]
        if len(mats) < 2:
            return empty
        a_s, b_s = mats[0], mats[1]

    if len(a_s) == 3 and len(b_s) == 3 and a_s[0] == b_s[0]:
        b, m, k = a_s
        n = b_s[2] if b_s[1] == k else (b_s[1] if b_s[2] == k else 0)
        act_e, wt_e, out_e, flops = b * m * k, b * k * n, b * m * n, float(2 * b * m * n * k)
    elif len(a_s) == 2 and len(b_s) == 3:
        m, k, exp = a_s[0], a_s[1], b_s[0]
        n = b_s[2] if b_s[1] == k else (b_s[1] if b_s[2] == k else 0)
        act_e, wt_e, out_e, flops = m * k, exp * k * n, m * n, float(2 * m * n * k)
    elif len(b_s) == 2:
        m, k = math.prod(a_s[:-1]), a_s[-1]
        n = b_s[1] if b_s[0] == k else (b_s[0] if b_s[1] == k else 0)
        act_e, wt_e, out_e, flops = m * k, k * n, m * n, float(2 * m * n * k)
    else:
        return empty
    if n <= 0 or flops <= 0.0:
        return empty

    prec, a_b, w_b, out_b = _resolve_precision(dt, k_name, is_addmm)
    mem_us = ((act_e * a_b + wt_e * w_b + out_e * out_b) / (hw["hbm_gbs"] * 1e9)) * 1e6
    peak = next(
        (
            hw["peak_tops"][k]
            for k in _PEAK_ORDER.get(prec, (prec, "BF16", "FP16"))
            if k in hw["peak_tops"]
        ),
        0.0,
    )
    comp_us = ((flops / (peak * 1e12)) * 1e6) if peak > 0 else 0.0
    floor_us = max(mem_us, comp_us)
    return {
        "roofline_floor_us_avg": round(floor_us, 3),
        "saveable_us_max": round(max(0.0, (avg_us - floor_us) * calls), 2),
        "bound_regime": f"{prec}-{'HBM' if mem_us >= comp_us else 'Compute'}",
    }


def _detect_phase(fp: Path, hints: set[str]) -> str:
    p_up, n_up = fp.parent.name.upper(), fp.name.upper()
    if p_up in {"PREFILL", "EXTEND"} or "EXTEND" in n_up or "PREFILL" in n_up:
        return "prefill"
    if p_up == "DECODE" or "DECODE" in n_up:
        return "decode"
    return next(iter(hints)) if len(hints) == 1 else "mixed"


def _list_traces(root: Path) -> set[str]:
    base = root.resolve()
    return {
        str(Path(dp, fn).relative_to(base))
        for dp, _, fns in os.walk(base)
        for fn in fns
        if fn.endswith((".trace.json.gz", ".trace.json", ".pt.trace.json", ".pt.trace.json.gz"))
    }


def _resolve_engine(engine: str, root: str) -> str:
    c = engine.strip().lower()
    if c in {"sglang", "vllm", "openai"}:
        return c
    with (
        contextlib.suppress(OSError, ValueError),
        _OPENER.open(f"{root}/get_model_info", timeout=3.0) as resp,
    ):
        if resp.status == 200:
            return "sglang"
    return "vllm"


def _resolve_model(engine: str, root: str) -> str:
    if engine == "sglang":
        return "default"
    with (
        contextlib.suppress(OSError, ValueError, KeyError),
        _OPENER.open(f"{root}/v1/models", timeout=5.0) as resp,
    ):
        items = json.loads(resp.read().decode("utf-8")).get("data") or []
        if items and isinstance(items[0], dict) and items[0].get("id"):
            return str(items[0]["id"])
    return "default"


def _prompt(nonce: int, words: int) -> str:
    salt = int(time.time() * 1000) % 100_000 + nonce * 977
    return " ".join(f"w{(salt + i * 31) % 4093}" for i in range(max(4, words)))


def _probe(
    eng: str, root: str, model: str, text: str, max_toks: int, key: str, timeout: float
) -> dict[str, Any]:
    if eng == "sglang":
        rep = _post(
            f"{root}/generate",
            {
                "text": text,
                "sampling_params": {
                    "temperature": 0.0,
                    "max_new_tokens": max(1, max_toks),
                    "ignore_eos": True,
                },
            },
            key,
            timeout,
        )
        info = (rep.get("meta_info") or {}) if isinstance(rep, dict) else {}
    else:
        rep = _post(
            f"{root}/v1/completions",
            {
                "model": model,
                "prompt": text,
                "max_tokens": max(1, max_toks),
                "temperature": 0.0,
                "ignore_eos": True,
            },
            key,
            timeout,
        )
        info = (rep.get("usage") or {}) if isinstance(rep, dict) else {}
    return {
        "prompt_tokens": info.get("prompt_tokens"),
        "completion_tokens": info.get("completion_tokens"),
    }


def _run_window(
    eng: str,
    root: str,
    model: str,
    target_dir: Path,
    profile_id: str,
    by_stage: bool,
    num_steps: int,
    warmup_reqs: int,
    warmup_toks: int,
    p_words: int,
    g_toks: int,
    key: str,
    probe_delay: float,
    flush_wait: float,
    timeout: float,
    nonce: int,
) -> dict[str, Any]:
    before = _list_traces(target_dir)
    if warmup_reqs > 0 and warmup_toks > 0:
        for i in range(warmup_reqs):
            _probe(eng, root, model, _prompt(nonce + i, p_words), warmup_toks, key, timeout)
    with contextlib.suppress(RuntimeError, OSError):
        _post(
            f"{root}{'/flush_cache' if eng == 'sglang' else '/reset_prefix_cache'}", {}, key, 20.0
        )

    payload: dict[str, Any] = {
        "output_dir": str(target_dir),
        "with_stack": True,
        "record_shapes": True,
        "activities": ["CPU", "GPU"],
        "profile_id": profile_id,
    }
    if eng == "sglang":
        payload["num_steps"] = max(2, num_steps) if g_toks <= 1 else max(1, num_steps)
        payload["profile_by_stage"] = bool(by_stage)

    # Surface HTTP 4xx/5xx directly instead of silently retrying with an empty body.
    _post(f"{root}/start_profile", payload, key, 60.0)
    if probe_delay > 0:
        time.sleep(probe_delay)

    t0, usage = time.monotonic(), {}
    for i in range(max(1, num_steps) if g_toks <= 1 else 1):
        usage = _probe(eng, root, model, _prompt(nonce + 50 + i, p_words), g_toks, key, timeout)
    gen_s = round(time.monotonic() - t0, 3)

    stop_status = 200
    try:
        _post(f"{root}/stop_profile", {}, key, 60.0)
    except RuntimeError as exc:
        stop_status = (
            int(str(exc).split("HTTP ", 1)[1].split(":", 1)[0]) if "HTTP " in str(exc) else 500
        )

    deadline = time.monotonic() + flush_wait
    while time.monotonic() < deadline and not (_list_traces(target_dir) - before):
        time.sleep(0.25)
    return {
        "generate_seconds": gen_s,
        "prompt_tokens": usage.get("prompt_tokens"),
        "completion_tokens": usage.get("completion_tokens"),
        "stop_status": stop_status,
    }


def _post(url: str, payload: dict[str, Any], key: str = "", timeout: float = 120.0) -> Any:
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Authorization"] = f"Bearer {key}"
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode("utf-8"), headers=headers, method="POST"
    )
    try:
        with _OPENER.open(req, timeout=timeout) as resp:
            text = resp.read().decode("utf-8", errors="replace").strip()
            if not text:
                return {}
            try:
                return json.loads(text)
            except json.JSONDecodeError:
                return {"raw": text}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")[:400]
        raise RuntimeError(f"POST {url} failed with HTTP {exc.code}: {body}") from exc


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Stage-Split Eager Trace Capturer & Streaming Roofline Parser"
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_cap = sub.add_parser("capture")
    p_cap.add_argument("--url", default="http://127.0.0.1:30000")
    p_cap.add_argument("--out-dir", type=Path, required=True)
    p_cap.add_argument("--engine", choices=("auto", "sglang", "vllm", "openai"), default="sglang")
    p_cap.add_argument(
        "--workload", choices=("auto", "stage_split", "both", "prefill", "decode"), default="auto"
    )
    p_cap.add_argument("--no-profile-by-stage", action="store_true")
    p_cap.add_argument("--profile-id", default="")
    p_cap.add_argument("--num-steps", type=int, default=5)
    p_cap.add_argument("--warmup-requests", type=int, default=2)
    p_cap.add_argument("--warmup-tokens", type=int, default=12)
    p_cap.add_argument("--prompt-words", type=int, default=1024)
    p_cap.add_argument("--decode-prompt-words", type=int, default=16)
    p_cap.add_argument("--max-new-tokens", type=int, default=16)
    p_cap.add_argument("--probe-delay", type=float, default=0.25)
    p_cap.add_argument("--flush-wait", type=float, default=4.0)
    p_cap.add_argument("--model-name", default="")
    p_cap.add_argument("--admin-key", default=os.environ.get("SGLANG_ADMIN_API_KEY", ""))

    p_par = sub.add_parser("parse")
    p_par.add_argument("traces", nargs="+")
    p_par.add_argument("--out-dir", type=Path, required=True)
    p_par.add_argument("--rank", type=int, default=0)
    p_par.add_argument("--rank-tag", default="TP")
    p_par.add_argument("--per-layer", action="store_true")
    p_par.add_argument("--hardware-json", default="")
    p_par.add_argument("--max-pair-gap-us", type=float, default=50.0)
    p_par.add_argument("--top", type=int, default=15)

    args = parser.parse_args(argv)
    if args.cmd == "capture":
        res = capture_stage_traces(
            base_url=args.url,
            out_dir=args.out_dir,
            engine=args.engine,
            workload=args.workload,
            profile_by_stage=(False if args.no_profile_by_stage else None),
            profile_id=args.profile_id,
            num_steps=args.num_steps,
            warmup_requests=args.warmup_requests,
            warmup_tokens=args.warmup_tokens,
            prompt_len_words=args.prompt_words,
            decode_prompt_words=args.decode_prompt_words,
            max_new_tokens=args.max_new_tokens,
            model_name=args.model_name,
            admin_api_key=args.admin_key,
            probe_delay_seconds=args.probe_delay,
            flush_wait_seconds=args.flush_wait,
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    expanded: list[Path] = []
    for pat in args.traces:
        for hit in (Path(h) for h in (glob.glob(pat) or [pat])):
            expanded.extend(
                sorted(hit / rel for rel in _list_traces(hit)) if hit.is_dir() else [hit]
            )

    hw = None
    if args.hardware_json:
        fp = Path(args.hardware_json)
        hw = json.loads(fp.read_text(encoding="utf-8") if fp.is_file() else args.hardware_json)

    summary = parse_stage_traces(
        expanded,
        out_dir=args.out_dir,
        rank=None if args.rank < 0 else args.rank,
        rank_tag=args.rank_tag,
        per_layer=args.per_layer,
        hardware=hw,
        top_k=args.top,
        max_pair_gap_us=args.max_pair_gap_us,
    )
    for name, info in (summary.get("traces") or {}).items():
        print(
            f"[{name}] phase={info['phase']} unit={info['display_time_unit']} "
            f"busy_us={info['steady_device_busy_us']} gap_us={info['exposed_host_gap_us']} "
            f"duty={info['device_duty_cycle_pct']}% overlap_us={info['total_overlap_us']} "
            f"max_streams={info['max_concurrent_streams']} init_us={info['excluded_first_use_us']}"
        )
    for phase, items in (summary.get("top_steady_by_phase") or {}).items():
        print(f"\n=== {phase.upper()} Top Steady Hotspots ===")
        for r in items:
            rf = (
                f" floor={r['roofline_floor_us_avg']}us save<={r['saveable_us_max']}us({r['bound_regime']})"
                if r.get("roofline_floor_us_avg") is not None
                else ""
            )
            print(
                f"{r['gpu_us']:>9.1f}us (excl={r['exclusive_us']:>8.1f}us, "
                f"{r['pct_stage_busy']:>5.1f}%busy/{r['pct_kernel_sum']:>5.1f}%sum) {r['calls']:>4}x "
                f"{r['cpu_op'][:24]:<24} -> {r['gpu_kernel'][:40]:<40}{rf} | {r['code_leaf'][:56]}"
            )
    if summary.get("adjacent_pairs"):
        print("\n=== Top Same-Stream Adjacent Small-Op Pairs (candidates) ===")
        for p in summary["adjacent_pairs"][: min(10, args.top)]:
            print(
                f"{p['phase']:<7} {p['count']:>4}x excl={p['pair_exclusive_us']:>8.1f}us "
                f"gap={p['avg_gap_us']:>4.1f}us  {p['op_a'][:24]} -> {p['op_b'][:24]}"
            )
    if summary.get("exposed_comm"):
        print("\n=== Exposed Communication Windows ===")
        for c in summary["exposed_comm"][: min(10, args.top)]:
            print(
                f"{c['phase']:<7} {c['calls']:>4}x excl={c['exclusive_us']:>8.1f}us "
                f"({c['exposed_pct']:>5.1f}% exposed, {c['pct_stage_busy']:>5.1f}%busy) {c['gpu_kernel'][:48]}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
