#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Domain-agnostic per-case comparison, Virtual-Best Oracle, and specialist-lead diagnostics."""

from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
import sys
from dataclasses import dataclass
from pathlib import Path

MAX_FILE_BYTES = 20 * 1024 * 1024
MAX_ROWS = 50_000


@dataclass(frozen=True)
class CaseRow:
    metric: float
    pred: float | None = None
    cost: float | None = None


@dataclass(frozen=True)
class RunData:
    label: str
    cases: dict[str, CaseRow]


def _parse_float(raw: object, *, field: str, label: str, case_id: str) -> float:
    if raw is None or isinstance(raw, bool):
        raise ValueError(f"{label}: case {case_id!r} missing `{field}`.")
    try:
        val = float(str(raw).strip())
    except ValueError as err:
        raise ValueError(f"{label}: case {case_id!r} non-numeric `{field}`={raw!r}.") from err
    if not math.isfinite(val):
        raise ValueError(f"{label}: case {case_id!r} non-finite `{field}`={raw!r}.")
    return val


def _read_records(path: Path) -> list[dict[str, object]]:
    size = path.stat().st_size
    if size > MAX_FILE_BYTES:
        raise ValueError(
            f"{path} is {size / (1024 * 1024):.1f} MB (limit {MAX_FILE_BYTES // (1024 * 1024)} MB); "
            "aggregate by fold or slice before running compare_runs.py."
        )
    suffix = path.suffix.lower()
    rows: list[dict[str, object]] = []
    with path.open("r", encoding="utf-8", errors="replace", newline="") as handle:
        if suffix in (".jsonl", ".ndjson"):
            for line_no, raw in enumerate(handle, start=1):
                if not (stripped := raw.strip()):
                    continue
                if len(rows) >= MAX_ROWS:
                    raise ValueError(f"{path} exceeds {MAX_ROWS:,} rows; aggregate by fold/slice.")
                parsed = json.loads(stripped)
                if not isinstance(parsed, dict):
                    raise ValueError(f"{path}:{line_no} is not a JSON object.")
                rows.append(parsed)
        else:
            reader = csv.DictReader(handle, delimiter="\t" if suffix == ".tsv" else ",")
            if not reader.fieldnames:
                raise ValueError(f"{path} has no header row.")
            for rec in reader:
                if len(rows) >= MAX_ROWS:
                    raise ValueError(f"{path} exceeds {MAX_ROWS:,} rows; aggregate by fold/slice.")
                rows.append(dict(rec))
    if not rows:
        raise ValueError(f"{path} contains zero rows.")
    return rows


def load_run(
    spec: str, *, id_col: str, metric_col: str, pred_col: str | None, cost_col: str | None
) -> RunData:
    if "=" in spec and not Path(spec).exists():
        label, raw_path = spec.split("=", 1)
        label = label.strip() or Path(raw_path).stem
    else:
        raw_path, label = spec, Path(spec).stem
    path = Path(raw_path).expanduser().resolve()
    if not path.is_file():
        raise ValueError(f"Run file not found: {path}")
    cases: dict[str, CaseRow] = {}
    for rec in _read_records(path):
        if id_col not in rec or metric_col not in rec:
            raise ValueError(f"{label} ({path.name}) missing `{id_col}` or `{metric_col}`.")
        cid = str(rec[id_col]).strip()
        if not cid or cid in cases:
            raise ValueError(f"{label} ({path.name}) has empty or duplicate `{id_col}`={cid!r}.")
        cases[cid] = CaseRow(
            metric=_parse_float(rec[metric_col], field=metric_col, label=label, case_id=cid),
            pred=_parse_float(rec.get(pred_col), field=pred_col, label=label, case_id=cid)
            if pred_col
            else None,
            cost=_parse_float(rec.get(cost_col), field=cost_col, label=label, case_id=cid)
            if cost_col
            else None,
        )
    return RunData(label=label, cases=cases)


def _pearson(xs: list[float], ys: list[float]) -> float | None:
    n = len(xs)
    if n != len(ys) or n < 2:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    dx = math.sqrt(sum((x - mx) ** 2 for x in xs))
    dy = math.sqrt(sum((y - my) ** 2 for y in ys))
    return (sum((xs[i] - mx) * (ys[i] - my) for i in range(n)) / (dx * dy)) if dx and dy else None


def build_report(
    runs: list[RunData],
    *,
    metric_col: str,
    direction: str,
    pred_col: str | None,
    cost_col: str | None,
    top_k: int,
    cumulative_share: float | None,
) -> str:
    lower = direction == "lower"
    ref_ids = set(runs[0].cases)
    for run in runs[1:]:
        cur_ids = set(run.cases)
        if cur_ids != ref_ids:
            raise ValueError(
                f"Case universe mismatch between `{runs[0].label}` ({len(ref_ids)}) and "
                f"`{run.label}` ({len(cur_ids)}): missing={sorted(ref_ids - cur_ids)[:5]}, "
                f"extra={sorted(cur_ids - ref_ids)[:5]}."
            )

    all_ids = sorted(ref_ids)
    n = len(all_ids)
    ranked = sorted(
        runs, key=lambda r: sum(r.cases[c].metric for c in all_ids) / n, reverse=not lower
    )
    leader = ranked[0]
    lines = [
        f"# Per-Case Diagnostics ({n} matched cases, `{metric_col}` {direction} is better)",
        "",
        "## 1. Run Summary",
        "| Run | Mean | Median | P90 Worst | Worst |"
        + (f" Total `{cost_col}` | Mean `{cost_col}` |" if cost_col else ""),
        "| --- | ---: | ---: | ---: | ---: |" + (" ---: | ---: |" if cost_col else ""),
    ]
    for run in ranked:
        vals = sorted(run.cases[c].metric for c in all_ids)
        p90 = vals[min(n - 1, max(0, math.ceil((0.90 if lower else 0.10) * n) - 1))]
        worst = vals[-1] if lower else vals[0]
        row = f"| `{run.label}` | {sum(vals) / n:.6g} | {statistics.median(vals):.6g} | {p90:.6g} | {worst:.6g} |"
        if cost_col:
            costs = [run.cases[c].cost or 0.0 for c in all_ids]
            row += f" {sum(costs):.6g} | {sum(costs) / n:.6g} |"
        lines.append(row)

    leader_rows = sorted(
        ((c, leader.cases[c]) for c in all_ids), key=lambda p: p[1].metric, reverse=lower
    )
    best_val = max(r.metric for _, r in leader_rows)
    total_err = sum(max(0.0, r.metric if lower else best_val - r.metric) for _, r in leader_rows)
    lines.extend(
        [
            "",
            f"## 2. Dominant Contributors on Leader (`{leader.label}`)",
            f"| Case | `{metric_col}` | Share | Cum Share |"
            + (f" `{cost_col}` |" if cost_col else ""),
            "| --- | ---: | ---: | ---: |" + (" ---: |" if cost_col else ""),
        ]
    )
    cum = 0.0
    for shown, (cid, row) in enumerate(leader_rows, start=1):
        contrib = max(0.0, row.metric if lower else best_val - row.metric)
        share = (contrib / total_err) if total_err > 0 else 0.0
        cum += share
        line = f"| `{cid}` | {row.metric:.6g} | {share * 100:.1f}% | {cum * 100:.1f}% |"
        if cost_col:
            line += f" {row.cost or 0.0:.6g} |"
        lines.append(line)
        if (top_k > 0 and shown >= top_k) or (
            cumulative_share is not None and total_err > 0 and cum >= cumulative_share
        ):
            break

    if len(ranked) == 1:
        return "\n".join(lines) + "\n"

    def gain(cand: float, ref: float) -> float:
        return (ref - cand) if lower else (cand - ref)

    def better(a: float, b: float) -> bool:
        return (a < b) if lower else (a > b)

    leader_mean = sum(leader.cases[c].metric for c in all_ids) / n
    oracle_mean = (
        sum((min if lower else max)(r.cases[c].metric for r in ranked) for c in all_ids) / n
    )
    headroom = gain(oracle_mean, leader_mean)
    rel_pct = (headroom / abs(leader_mean) * 100.0) if leader_mean else 0.0
    lines.extend(
        [
            "",
            "## 3. Virtual-Best Oracle & Pairwise Complementarity",
            f"- Leader `{leader.label}` mean: `{leader_mean:.6g}` | Virtual-Best Oracle: "
            f"`{oracle_mean:.6g}` | Headroom: `{headroom:+.6g}` ({rel_pct:+.2f}%)",
            "",
            "| Challenger vs Leader | Pair Oracle | Oracle Gain | Won / Lost / Tied |"
            + (f" `{pred_col}` Corr |" if pred_col else ""),
            "| --- | ---: | ---: | --- |" + (" ---: |" if pred_col else ""),
        ]
    )
    specialists: list[str] = []
    for other in ranked[1:]:
        pair_mean = (
            sum(
                (min if lower else max)(leader.cases[c].metric, other.cases[c].metric)
                for c in all_ids
            )
            / n
        )
        wins, losses, ties = [], [], 0
        for cid in all_ids:
            lv, ov = leader.cases[cid].metric, other.cases[cid].metric
            if better(ov, lv):
                wins.append(gain(ov, lv))
            elif better(lv, ov):
                losses.append(gain(lv, ov))
            else:
                ties += 1
        corr_cell = ""
        if pred_col:
            corr = _pearson(
                [leader.cases[c].pred or 0.0 for c in all_ids],
                [other.cases[c].pred or 0.0 for c in all_ids],
            )
            corr_cell = f" {corr:.3f} |" if corr is not None else " n/a |"
        lines.append(
            f"| `{other.label}` | {pair_mean:.6g} | {gain(pair_mean, leader_mean):+.6g} | "
            f"{len(wins)} / {len(losses)} / {ties} |{corr_cell}"
        )
        if wins:
            specialists.append(
                f"| `{other.label}` | {len(wins)}/{n} ({len(wins) / n * 100:.1f}%) | "
                f"{sum(wins) / len(wins):+.6g} | {(sum(losses) / len(losses)) if losses else 0.0:.6g} |"
            )

    lines.extend(["", "## 4. Specialist Reference Leads"])
    if specialists:
        lines.extend(
            [
                "| Specialist | Cases Beating Leader | Mean Win Margin | Mean Loss Gap on Other Cases |",
                "| --- | ---: | ---: | ---: |",
                *specialists,
            ]
        )
    else:
        lines.append(f"No challenger beat leader `{leader.label}` on any individual case.")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Compare per-case benchmark artifacts (CSV/TSV/JSONL)."
    )
    parser.add_argument("files", nargs="+", help="Run files as `path` or `label=path`.")
    parser.add_argument("--id-col", required=True)
    parser.add_argument("--metric-col", required=True)
    parser.add_argument("--direction", choices=("lower", "higher"), required=True)
    parser.add_argument("--pred-col", default=None)
    parser.add_argument("--cost-col", default=None)
    parser.add_argument("--top-k", type=int, default=0, help="Max leader contributors (0 = all).")
    parser.add_argument(
        "--cumulative-share", type=float, default=None, help="Cutoff share in (0, 1]."
    )
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args(argv)
    if args.top_k < 0:
        parser.error("--top-k must be >= 0.")
    if args.cumulative_share is not None and not (0.0 < args.cumulative_share <= 1.0):
        parser.error("--cumulative-share must be in (0, 1].")
    try:
        runs = [
            load_run(
                s,
                id_col=args.id_col,
                metric_col=args.metric_col,
                pred_col=args.pred_col,
                cost_col=args.cost_col,
            )
            for s in args.files
        ]
        report = build_report(
            runs,
            metric_col=args.metric_col,
            direction=args.direction,
            pred_col=args.pred_col,
            cost_col=args.cost_col,
            top_k=args.top_k,
            cumulative_share=args.cumulative_share,
        )
    except (OSError, ValueError, json.JSONDecodeError) as error:
        sys.stderr.write(f"compare_runs.py error: {error}\n")
        return 2
    if args.out is not None:
        out_path = args.out.expanduser().resolve()
        out_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = out_path.with_name(f".{out_path.name}.tmp.{out_path.stem}")
        tmp.write_text(report, encoding="utf-8")
        tmp.replace(out_path)
    sys.stdout.write(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
