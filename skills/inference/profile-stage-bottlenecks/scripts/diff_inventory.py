# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the InferRSI-Serving and ForeRSI projects
# Adapted from Truth-Ke/InferRSI-Serving (inferrsi_serving/eager/scripts/diff_inventory.py, Apache-2.0).

"""Diff two operator inventories (`op_inventory.csv` or `op_inventory.json`) across A/B trials.

Compares at `family` (default), `code` (`code_leaf`), or `row` (exact `gpu_kernel` + `input_dims`)
granularity, reporting call, `gpu_us`, and critical-path `exclusive_us` deltas. Python 3.10+.
"""

from __future__ import annotations

import argparse
import collections
import json
import os
import re
from pathlib import Path
from typing import Any

from trace_core import is_steady, load_inventory

__all__ = ["family", "key_of", "load_inventory", "main"]


def family(kernel: str) -> str:
    k = re.sub(r"\(.*$", "", re.sub(r"^void\s+", "", kernel.strip()).split("<")[0])
    for prefix in ("mcblas__", "rocblas_", "hipblaslt_", "cublasLt", "Cijk_"):
        if k.startswith(prefix):
            return prefix.rstrip("_")
    return k


def key_of(row: dict[str, Any], level: str) -> tuple[str, ...]:
    if level == "row":
        return (
            str(row["phase"]),
            str(row["cpu_op"]),
            str(row["gpu_kernel"]),
            str(row.get("input_dims", "")),
        )
    if level == "code":
        return (
            str(row["phase"]),
            str(row["cpu_op"]),
            family(str(row["gpu_kernel"])),
            str(row.get("code_leaf", "")),
        )
    return (str(row["phase"]), str(row["cpu_op"]), family(str(row["gpu_kernel"])))


def _float_or(row: dict[str, Any], key: str, fallback: float) -> float:
    raw = row.get(key)
    return fallback if (raw is None or raw == "") else float(raw)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--baseline", required=True)
    ap.add_argument("--variant", required=True)
    ap.add_argument("--out", default="diff")
    ap.add_argument("--level", choices=["family", "code", "row"], default="family")
    ap.add_argument("--ignore-unmatched", action="store_true")
    ap.add_argument("--min-delta", type=int, default=0)
    args = ap.parse_args(argv)

    agg: dict[str, dict[tuple[str, ...], list[float]]] = {}
    for tag, path in (("baseline", args.baseline), ("variant", args.variant)):
        acc: dict[tuple[str, ...], list[float]] = collections.defaultdict(lambda: [0.0, 0.0, 0.0])
        for row in load_inventory(path):
            if not is_steady(row) or (args.ignore_unmatched and row["cpu_op"] == "<unmatched>"):
                continue
            k = key_of(row, args.level)
            gpu_us = float(row["gpu_us"])
            acc[k][0] += int(float(row["calls"]))
            acc[k][1] += gpu_us
            acc[k][2] += _float_or(row, "exclusive_us", gpu_us)
        agg[tag] = acc

    rows: list[dict[str, Any]] = []
    for k in sorted(set(agg["baseline"]) | set(agg["variant"])):
        b = agg["baseline"].get(k, [0.0, 0.0, 0.0])
        v = agg["variant"].get(k, [0.0, 0.0, 0.0])
        bc, vc = int(b[0]), int(v[0])
        dc = vc - bc
        if abs(dc) < args.min_delta:
            continue
        kind = (
            "same" if dc == 0 else ("added" if bc == 0 else ("removed" if vc == 0 else "changed"))
        )
        rows.append(
            {
                "kind": kind,
                "phase": k[0],
                "cpu_op": k[1],
                "kernel": k[2],
                "input_dims": k[3] if args.level == "row" and len(k) > 3 else "",
                "code": k[3] if args.level == "code" and len(k) > 3 else "",
                "baseline_calls": bc,
                "variant_calls": vc,
                "calls_delta": dc,
                "baseline_gpu_us": round(b[1], 2),
                "variant_gpu_us": round(v[1], 2),
                "gpu_us_delta": round(v[1] - b[1], 2),
                "baseline_exclusive_us": round(b[2], 2),
                "variant_exclusive_us": round(v[2], 2),
                "exclusive_us_delta": round(v[2] - b[2], 2),
            }
        )

    order = {"added": 0, "removed": 1, "changed": 2, "same": 3}
    rows.sort(
        key=lambda r: (
            r["phase"],
            order[r["kind"]],
            -abs(r["exclusive_us_delta"]),
            -abs(r["gpu_us_delta"]),
        )
    )
    os.makedirs(args.out, exist_ok=True)
    Path(args.out, "diff.json").write_text(json.dumps(rows, indent=2), encoding="utf-8")

    extra = {"code": ("code leaf", "code"), "row": ("input dims", "input_dims")}.get(args.level)
    headers = ["phase", "kind", "cpu_op", "gpu kernel" if args.level == "row" else "kernel family"]
    if extra:
        headers.append(extra[0])
    headers += ["base calls", "var calls", "call delta", "gpu_us delta", "excl_us delta"]
    align = ["---"] * (len(headers) - 5) + ["---:"] * 5
    md = [
        f"# Operator inventory diff ({args.level})",
        "",
        f"- baseline: `{args.baseline}`",
        f"- variant: `{args.variant}`",
        "",
        "| " + " | ".join(headers) + " |",
        "|" + "|".join(align) + "|",
    ]
    for r in rows:
        cells = [r["phase"], r["kind"], f"`{r['cpu_op']}`", f"`{r['kernel']}`"]
        if extra:
            cells.append(f"`{r[extra[1]]}`")
        cells += [
            str(r["baseline_calls"]),
            str(r["variant_calls"]),
            f"{r['calls_delta']:+d}",
            f"{r['gpu_us_delta']:+.1f}",
            f"{r['exclusive_us_delta']:+.1f}",
        ]
        md.append("| " + " | ".join(cells) + " |")
    Path(args.out, "diff.md").write_text("\n".join(md) + "\n", encoding="utf-8")

    print(f"wrote {args.out}/diff.json and {args.out}/diff.md ({len(rows)} rows)")
    for kind in ("removed", "added", "changed"):
        sel = [r for r in rows if r["kind"] == kind]
        print(f"\n=== {kind}: {len(sel)} ===")
        for r in sel[:25]:
            suf = (
                f" [{r['input_dims']}]"
                if args.level == "row" and r["input_dims"]
                else (f" @ {r['code']}" if args.level == "code" and r["code"] else "")
            )
            print(
                f"{r['phase']:<8} {r['calls_delta']:+6d} (gpu {r['gpu_us_delta']:+9.1f}us, excl {r['exclusive_us_delta']:+9.1f}us)  {r['cpu_op']:<24} -> {r['kernel'][:48]}{suf}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
