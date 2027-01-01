# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Streaming PyTorch trace reader, cross-backend taxonomy, and O(N log N) stack resolver.

Owns constant-memory `.json`/`.json.gz` Chrome Trace streaming, `displayTimeUnit` (`ns`/`us`/`ms`)
scaling to microseconds, multi-backend runtime/kernel taxonomy (CUDA, ROCm, MetaX MACA, Ascend
NPU), innermost-launch correlation, O(N log N) Kineto/MACA stack reconstruction, and inventory I/O.
Zero third-party dependencies; Python 3.10+.
"""

from __future__ import annotations

import codecs
import collections
import csv
import gzip
import heapq
import json
import re
import zlib
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

__all__ = [
    "BACKEND_PROFILES",
    "COPY_CATS",
    "DRIVER_CATS",
    "GEMM_TOKENS",
    "KERNEL_CATS",
    "RUNTIME_CATS",
    "PyFrame",
    "RuntimeEvent",
    "TraceStream",
    "classify_sublayer",
    "classify_work_kind",
    "format_input_dims",
    "format_input_dtypes",
    "is_gemm_candidate",
    "is_launch_runtime_name",
    "is_steady",
    "iter_trace_events",
    "load_inventory",
    "merge_runtime_event",
    "parse_inline_stack",
    "resolve_lane_stacks",
    "summarize_stack",
    "time_unit_to_us_scale",
]

_TIME_SCALE = {"ns": 1e-3, "us": 1.0, "µs": 1.0, "ms": 1e3}
_PEEK_UNIT_RE = re.compile(r'"displayTimeUnit"\s*:\s*"([^"]+)"')
_STACK_LINE_RE = re.compile(r'File "(.*)", line (\d+), in (.*)')
_LAYER_RE = re.compile(r"(?:DecoderLayer|DecoderBlock|Block|Layer)[._](\d+)")
_DROP_FRAME_RE = re.compile(
    r"(^<built-in|_get_tracing_state|runtime_context\.py|(^|/)torch/|"
    r"site-packages/torch/|site-packages/torch_npu/|contextlib\.py|typing\.py|"
    r"enum\.py|/python3\.\d+/|dataclasses\.py|functools\.py|inspect\.py|abc\.py|pybind11)"
)

# Unified cross-backend taxonomy: runtime, driver, copy, kernel, comm, gemm, launch.
BACKEND_PROFILES: dict[str, dict[str, tuple[str, ...]]] = {
    "cuda": {
        "runtime": ("cuda_runtime",),
        "driver": ("cuda_driver",),
        "copy": ("gpu_memcpy", "gpu_memset"),
        "kernel": ("kernel",),
        "comm": ("nccl",),
        "gemm": ("cublas", "cutlass", "deep_gemm", "nvjet"),
        "launch": ("cudalaunch", "culaunch", "cudagraphlaunch", "cudamemcpy", "cudamemset"),
    },
    "rocm": {
        "runtime": ("hip_runtime", "rocm_runtime"),
        "driver": ("hip_driver",),
        "copy": ("hip_memcpy", "hip_memset", "gpu_memcpy", "gpu_memset"),
        "kernel": ("kernel",),
        "comm": ("rccl",),
        "gemm": ("rocblas", "hipblaslt", "composable_kernel", "ck_tile", "cijk_"),
        "launch": ("hiplaunch", "hipmodulelaunch", "hipextmodulelaunch", "hipgraphlaunch"),
    },
    "maca": {
        "runtime": ("mtgpu_runtime", "maca_runtime"),
        "driver": ("mtgpu_driver", "maca_driver"),
        "copy": ("mtgpu_memcpy", "mtgpu_memset", "maca_memcpy", "maca_memset"),
        "kernel": ("kernel",),
        "comm": ("mccl",),
        "gemm": ("mcblas", "mctlass"),
        "launch": ("mclaunch", "mtgpulaunch", "macalaunch", "mcgraphlaunch", "mcmemcpy"),
    },
    "ascend": {
        "runtime": ("acl_runtime", "cann_runtime"),
        "driver": ("ascendcl", "acl_driver"),
        "copy": ("npu_memcpy", "npu_memset"),
        "kernel": ("kernel", "ai_core", "ai_cpu"),
        "comm": ("hccl", "hcom"),
        "gemm": (
            "aclnnmatmul",
            "aclnnquantmatmul",
            "aclnngroupedmatmul",
            "groupedmatmul",
            "quantbatchmatmul",
        ),
        "launch": ("aclrtlaunch", "aclrtmemcpy", "aclrtmemset", "aclnn"),
    },
}


def _union_field(field: str) -> tuple[str, ...]:
    return tuple(dict.fromkeys(t for cfg in BACKEND_PROFILES.values() for t in cfg[field]))


DRIVER_CATS = frozenset(_union_field("driver"))
RUNTIME_CATS = frozenset(_union_field("runtime")) | DRIVER_CATS
COPY_CATS = frozenset(_union_field("copy"))
KERNEL_CATS = frozenset(_union_field("kernel")) | COPY_CATS

_COMM_RE = re.compile(
    "(?:"
    + "|".join(
        re.escape(t)
        for t in (
            *_union_field("comm"),
            "all_reduce",
            "allreduce",
            "all_gather",
            "allgather",
            "reduce_scatter",
            "reducescatter",
            "all_to_all",
            "alltoall",
            "c10d::broadcast",
            "sendrecv",
        )
    )
    + ")",
    re.IGNORECASE,
)
_COPY_RE = re.compile(r"(?:memcpy|memset|copy_kernel|aclnninplacecopy|d2h|h2d|d2d)", re.IGNORECASE)
_LAUNCH_TOKENS = (
    *_union_field("launch"),
    "launchkernel",
    "graphlaunch",
    "memcpyasync",
    "memsetasync",
)
GEMM_TOKENS = (
    "aten::mm",
    "aten::matmul",
    "aten::addmm",
    "aten::_addmm_activation",
    "aten::bmm",
    "aten::linear",
    "_scaled_mm",
    "grouped_mm",
    "gemm",
    "matmul",
    "triton_gemm",
    *_union_field("gemm"),
)
_FIRST_USE_MARKERS = {
    "autotune": re.compile(
        r"\bdo_bench(?:_cudagraph)?\b|autotuner\.py.*:\s*(?:_bench|benchmark)\b"
    ),
    "compile": re.compile(
        r"(?:triton/compiler/|tilelang/|torch/_inductor/|torch_npu/dynamo/).*:\s*"
        r"(?:compile|compile_fx|compile_kernel)\b"
    ),
    "init": re.compile(
        r":\s*(?:_lazy_init|init_process_group|initialize_model_parallel|load_weights)\b"
    ),
}
_SUBLAYER_RULES = (
    ("verify", ("sparse_verify", "spec_verify", "rejection_sampler", "verify_step")),
    ("draft", ("eagle", "mtp", "draft_worker", "draft_model", "spec_decode", "speculative")),
    (
        "attn",
        (
            "attention",
            "self_attn",
            "mla",
            "flashinfer",
            "flash_attn",
            "paged_attention",
            "linear_attn",
        ),
    ),
    ("ffn", ("mlp", "moe", "experts", "fused_moe", "grouped_topk", "gate_up")),
    ("norm", ("rmsnorm", "layernorm")),
)


@dataclass(slots=True)
class RuntimeEvent:
    pid: Any
    tid: Any
    ts: float
    end: float
    cat_low: str
    name: str
    corr: Any
    ext_id: Any
    raw_stack: Any


@dataclass(frozen=True, slots=True)
class PyFrame:
    pid: Any
    tid: Any
    ts: float
    end: float
    name: str
    py_id: Any
    parent_id: Any


class _StreamEOF(Exception):
    pass


_TRUNCATE_ERRORS = (_StreamEOF, json.JSONDecodeError, EOFError, zlib.error, gzip.BadGzipFile)


def time_unit_to_us_scale(unit: str | None) -> float:
    return _TIME_SCALE.get(unit.strip().lower(), 1.0) if unit else 1.0


def _peek_unit(path: Path) -> str | None:
    if path.suffix.lower() == ".gz":
        return None
    try:
        size = path.stat().st_size
        with path.open("rb") as fh:
            m = _PEEK_UNIT_RE.search(fh.read(min(size, 4096)).decode("utf-8", errors="ignore"))
            if m:
                return m.group(1)
            if size > 4096:
                fh.seek(max(0, size - 8192))
                hits = _PEEK_UNIT_RE.findall(fh.read(8192).decode("utf-8", errors="ignore"))
                return hits[-1] if hits else None
    except OSError:
        return None
    return None


class TraceStream:
    """Constant-memory streaming reader for `.json` and `.json.gz` Chrome Trace Event files.

    Flow: peek header/tail displayTimeUnit (.json) --> '[' array or '{' key scan
          --> chunked raw_decode over traceEvents --> trailing metadata scan (tail unit in .gz)
    """

    def __init__(
        self, path: Path, *, normalize_time: bool = True, chunk_size: int = 262_144
    ) -> None:
        self.path, self.normalize_time = path, normalize_time
        self._chunk = max(4096, chunk_size)
        self._compact = max(65_536, self._chunk // 2)
        peeked = _peek_unit(path)
        self.display_time_unit = peeked.strip().lower() if peeked else "us"
        self.time_scale_to_us = time_unit_to_us_scale(self.display_time_unit)
        self.truncated = False
        self._dec = json.JSONDecoder()
        self._fh: Any = None
        self._utf8 = codecs.getincrementaldecoder("utf-8")(errors="replace")
        self._buf, self._idx, self._eof = "", 0, False
        self._applied_scale = self.time_scale_to_us
        self._yielded_any = False

    def __iter__(self) -> Iterator[dict[str, Any]]:
        opener = gzip.open if self.path.suffix.lower() == ".gz" else open
        try:
            with opener(self.path, "rb") as fh:
                self._fh, self._buf, self._idx, self._eof = fh, "", 0, False
                self._utf8 = codecs.getincrementaldecoder("utf-8")(errors="replace")
                self._applied_scale = self.time_scale_to_us
                self._yielded_any = False
                yield from self._stream_root()
        except _TRUNCATE_ERRORS:
            self.truncated = True
        finally:
            self._fh, self._buf = None, ""

    def _fill(self) -> None:
        if self._eof or self._fh is None:
            return
        if self._idx > 0:
            self._buf, self._idx = self._buf[self._idx :], 0
        try:
            # Use read1() so truncated .gz files yield all decompressed prefix bytes before EOFError.
            raw = self._fh.read1(self._chunk)
        except (EOFError, zlib.error, gzip.BadGzipFile):
            self.truncated = True
            self._eof = True
            self._buf += self._utf8.decode(b"", final=True)
            return
        if raw:
            self._buf += self._utf8.decode(raw, final=False)
        else:
            self._eof = True
            self._buf += self._utf8.decode(b"", final=True)

    def _peek(self) -> str:
        while True:
            while self._idx < len(self._buf) and self._buf[self._idx] in " \t\r\n\ufeff":
                self._idx += 1
            if self._idx < len(self._buf):
                return self._buf[self._idx]
            if self._eof:
                raise _StreamEOF
            self._fill()

    def _decode(self) -> Any:
        ch = self._peek()
        # Require a trailing delimiter for primitives so numbers never split across chunk boundaries.
        if ch not in '{["':
            while not self._eof:
                pos = self._idx
                while pos < len(self._buf) and self._buf[pos] not in ",}] \t\r\n":
                    pos += 1
                if pos < len(self._buf):
                    break
                self._fill()
        while True:
            try:
                obj, nxt = self._dec.raw_decode(self._buf, self._idx)
                self._idx = nxt
                if self._idx >= self._compact:
                    self._buf, self._idx = self._buf[self._idx :], 0
                return obj
            except json.JSONDecodeError:
                if self._eof:
                    raise
                self._fill()

    def _stream_array(self) -> Iterator[dict[str, Any]]:
        if self._peek() != "[":
            raise json.JSONDecodeError("Expected '['", self._buf, self._idx)
        self._idx += 1
        if self._peek() == "]":
            self._idx += 1
            return
        while True:
            try:
                item = self._decode()
            except _TRUNCATE_ERRORS:
                self.truncated = True
                return
            if isinstance(item, dict):
                self._yielded_any = True
                if self.normalize_time and self._applied_scale != 1.0:
                    s = self._applied_scale
                    for field in ("ts", "dur"):
                        if isinstance(item.get(field), (int, float)):
                            item[field] = float(item[field]) * s
                yield item
            try:
                sep = self._peek()
            except _TRUNCATE_ERRORS:
                self.truncated = True
                return
            if sep == ",":
                self._idx += 1
            elif sep == "]":
                self._idx += 1
                return
            else:
                self.truncated = True
                return

    def _stream_root(self) -> Iterator[dict[str, Any]]:
        if self._peek() == "[":
            yield from self._stream_array()
            return
        if self._peek() != "{":
            raise json.JSONDecodeError("Expected '{'", self._buf, self._idx)
        self._idx += 1
        if self._peek() == "}":
            self._idx += 1
            return
        while True:
            key = self._decode()
            if self._peek() != ":":
                raise json.JSONDecodeError("Expected ':'", self._buf, self._idx)
            self._idx += 1
            if key == "traceEvents":
                yield from self._stream_array()
            else:
                val = self._decode()
                if key == "displayTimeUnit" and isinstance(val, str):
                    self.display_time_unit = val.strip().lower()
                    new_scale = time_unit_to_us_scale(self.display_time_unit)
                    self.time_scale_to_us = new_scale
                    if not self._yielded_any:
                        self._applied_scale = new_scale
                    elif self.normalize_time and new_scale != self._applied_scale:
                        raise ValueError(
                            f"{self.path}: trailing displayTimeUnit={self.display_time_unit!r} "
                            f"conflicts with already-yielded timestamps (scale {self._applied_scale} "
                            f"!= {new_scale}); stream with TraceStream(path, normalize_time=False) "
                            "and apply stream.time_scale_to_us after iteration."
                        )
            sep = self._peek()
            if sep == ",":
                self._idx += 1
            elif sep == "}":
                self._idx += 1
                return
            else:
                self.truncated = True
                return


def iter_trace_events(path: Path) -> Iterator[dict[str, Any]]:
    """Yield trace events in constant memory (raises ValueError on conflicting trailing `.gz` unit)."""
    yield from TraceStream(path, normalize_time=True)


def is_launch_runtime_name(name: str) -> bool:
    low = name.lower()
    return any(tok in low for tok in _LAUNCH_TOKENS)


def merge_runtime_event(existing: RuntimeEvent | None, candidate: RuntimeEvent) -> RuntimeEvent:
    """Retain the innermost launch for a shared `correlation` and inherit `External id`/`stack`."""
    if existing is None:
        return candidate
    c_rank = (
        int(is_launch_runtime_name(candidate.name)),
        int(candidate.cat_low in DRIVER_CATS),
        -(candidate.end - candidate.ts),
        int(candidate.ext_id is not None),
    )
    e_rank = (
        int(is_launch_runtime_name(existing.name)),
        int(existing.cat_low in DRIVER_CATS),
        -(existing.end - existing.ts),
        int(existing.ext_id is not None),
    )
    win, lose = (candidate, existing) if c_rank > e_rank else (existing, candidate)
    if win.ext_id is None and lose.ext_id is not None:
        win.ext_id = lose.ext_id
    if not win.raw_stack and lose.raw_stack:
        win.raw_stack = lose.raw_stack
    return win


def parse_inline_stack(raw_stack: Any) -> list[str]:
    if not raw_stack:
        return []
    lines = raw_stack.splitlines() if isinstance(raw_stack, str) else list(raw_stack)
    out: list[str] = []
    for item in lines:
        if isinstance(item, dict):
            fp = item.get("file") or item.get("filename") or ""
            ln = item.get("line") or item.get("lineno") or ""
            fn = item.get("name") or item.get("func") or ""
            out.append(f"{fp}:{ln}:{fn}" if fp else str(fn))
        else:
            m = _STACK_LINE_RE.match(str(item).strip())
            out.append(f"{m.group(1)}:{m.group(2)}:{m.group(3)}" if m else str(item).strip())
    return out


def resolve_lane_stacks(
    py_frames: Sequence[PyFrame],
    queries: Sequence[tuple[int, Any, Any, float]],
) -> dict[int, list[str]]:
    """Reconstruct Python call chains in O(N log N) with no 512-frame truncation.

    Supports Kineto `python_function` timeline nesting and MetaX MACA (`torch 2.10+metax`)
    `python_function` trees using `args["Python id"]` and `args["Python parent id"]`.
    """
    if not py_frames or not queries:
        return {}
    by_py_id: dict[tuple[Any, Any], PyFrame] = {}
    by_lane: dict[tuple[Any, Any], list[PyFrame]] = collections.defaultdict(list)
    for fr in py_frames:
        if fr.py_id is not None:
            by_py_id[(fr.pid, fr.py_id)] = fr
        by_lane[(fr.pid, fr.tid)].append(fr)

    q_by_lane: dict[tuple[Any, Any], list[tuple[float, int]]] = collections.defaultdict(list)
    for q_id, pid, tid, ts in queries:
        q_by_lane[(pid, tid)].append((ts, q_id))

    resolved: dict[int, list[str]] = {}
    for lane, l_queries in q_by_lane.items():
        l_frames = by_lane.get(lane)
        if not l_frames:
            continue
        l_frames.sort(key=lambda f: (f.ts, -(f.end - f.ts), _py_id_sort_key(f.py_id)))
        l_queries.sort(key=lambda item: item[0])

        stack: list[int] = []
        active: set[int] = set()
        heap: list[tuple[float, int]] = []
        parent: dict[int, int] = {}
        cache: dict[int, list[str]] = {}
        fi, n = 0, len(l_frames)

        for q_ts, q_id in l_queries:
            while fi < n and l_frames[fi].ts <= q_ts:
                fr = l_frames[fi]
                while heap and (
                    heap[0][0] < fr.ts or (heap[0][0] == fr.ts and heap[0][0] < fr.end)
                ):
                    active.discard(heapq.heappop(heap)[1])
                while stack and stack[-1] not in active:
                    stack.pop()
                if stack:
                    parent[fi] = stack[-1]
                stack.append(fi)
                active.add(fi)
                heapq.heappush(heap, (fr.end, fi))
                fi += 1
            while heap and heap[0][0] < q_ts:
                active.discard(heapq.heappop(heap)[1])
            while stack and stack[-1] not in active:
                stack.pop()
            if not stack:
                continue
            leaf = stack[-1]
            if leaf not in cache:
                cache[leaf] = _build_chain(leaf, l_frames, parent, by_py_id)
            resolved[q_id] = cache[leaf]
    return resolved


def _py_id_sort_key(py_id: Any) -> tuple[int, int, str]:
    if py_id is None:
        return (2, 0, "")
    if isinstance(py_id, int) and not isinstance(py_id, bool):
        return (0, py_id, "")
    text = str(py_id)
    if text.isdigit():
        return (0, int(text), "")
    return (1, 0, text)


def _build_chain(
    leaf_idx: int,
    l_frames: Sequence[PyFrame],
    parent: dict[int, int],
    by_py_id: dict[tuple[Any, Any], PyFrame],
) -> list[str]:
    leaf = l_frames[leaf_idx]
    chain: list[str] = []
    if leaf.py_id is not None:
        # MACA `python_function` tree: walk `Python id` -> `Python parent id` links to root.
        seen: set[Any] = set()
        cur: PyFrame | None = leaf
        while cur is not None:
            if cur.py_id is not None:
                if cur.py_id in seen:
                    break
                seen.add(cur.py_id)
            chain.append(cur.name)
            cur = by_py_id.get((cur.pid, cur.parent_id)) if cur.parent_id is not None else None
        return chain

    cur_i: int | None = leaf_idx
    seen_i: set[int] = set()
    while cur_i is not None and cur_i not in seen_i:
        seen_i.add(cur_i)
        chain.append(l_frames[cur_i].name)
        cur_i = parent.get(cur_i)
    return chain


def classify_sublayer(low_text: str) -> str:
    return next((lbl for lbl, toks in _SUBLAYER_RULES if any(t in low_text for t in toks)), "")


def summarize_stack(chain: Sequence[str], *, limit: int = 8) -> dict[str, Any]:
    noise = next(
        (k for k, pat in _FIRST_USE_MARKERS.items() if any(pat.search(fr) for fr in chain)), ""
    )
    kept = [fr for fr in chain if fr and not _DROP_FRAME_RE.search(fr)]
    joined = " <- ".join(kept)
    layer_m = _LAYER_RE.search(joined)
    return {
        "first_use_kind": noise,
        "code_leaf": kept[0] if kept else "",
        "code_model": next((fr for fr in kept if "/models/" in fr), ""),
        "code_layer": next((fr for fr in kept if "/layers/" in fr or "/speculative/" in fr), ""),
        "stack": " <- ".join(kept[:limit]),
        "layer_id": int(layer_m.group(1)) if layer_m else -1,
        "sublayer": classify_sublayer(joined.lower()),
    }


def classify_work_kind(kernel_name: str, cat_low: str, first_use_kind: str) -> str:
    if first_use_kind:
        return first_use_kind
    if _COMM_RE.search(kernel_name):
        return "communication"
    return "copy" if (cat_low in COPY_CATS or _COPY_RE.search(kernel_name)) else "compute"


def is_gemm_candidate(cpu_op: str, kernel_name: str) -> bool:
    op_low = f"{cpu_op} {kernel_name}".lower()
    return any(tok in op_low for tok in GEMM_TOKENS)


def format_input_dims(raw_dims: Any) -> str:
    if not raw_dims:
        return ""
    return "x".join(
        "[" + ",".join(str(v) for v in d) + "]" if isinstance(d, list) else str(d) for d in raw_dims
    )[:240]


def format_input_dtypes(raw_dtypes: Any) -> str:
    if not raw_dtypes:
        return ""
    return (
        raw_dtypes[:120]
        if isinstance(raw_dtypes, str)
        else ",".join(str(x).strip() for x in raw_dtypes)[:120]
    )


def is_steady(row: dict[str, Any]) -> bool:
    val = row.get("steady", True)
    return val if isinstance(val, bool) else str(val).strip().lower() in {"true", "1", "yes"}


def load_inventory(path: str | Path) -> list[dict[str, Any]]:
    fp = Path(path)
    if fp.suffix.lower() == ".json":
        with fp.open(encoding="utf-8") as fh:
            return list(json.load(fh))
    with fp.open(encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
        for row in rows:
            if "id" in row and str(row["id"]).isdigit():
                row["id"] = int(row["id"])
        return rows
