---
name: per-case-diagnostics
description: Diagnose per-case error concentration, Virtual-Best Oracle headroom, localized regressions, and shared blind spots across multi-case evaluation runs using raw per-item artifacts.
---

# Per-Case Benchmark Diagnostics

Resolve `scripts/compare_runs.py` relative to this `SKILL.md` directory. The script uses Python 3.10+ standard library only with zero external dependencies.

## When to use this skill

Use this skill whenever evaluation scores a candidate across multiple repeatable cases, items, slices, workloads, or scenarios. It composes cleanly alongside `skills/inference/` or any other task skill; simply skip it when evaluation produces only a single indivisible scalar with no per-case breakdown.

## 1. Save raw per-item public outputs

Do not throw away per-case structure by printing a single aggregate headline number. Turn on the evaluator's existing per-item or per-slice output flag (such as `--save-oof`, `--output-dir`, or `--dump-results`), or add 3 to 5 lines to your shared public evaluator in `runtime/infra/` so every public dev/cv run writes raw per-case scores, predictions, and optional costs (CSV, TSV, or JSONL) into `<session>/explorations/<id>/artifacts/`.

Strict holdout privacy boundary: never write `.private_eval/` per-item scores, ground truth, or case IDs into public `artifacts/` or `runtime/profiling/`. Keep private holdout evaluations aggregate-only outside `.private_eval/`.

## 2. Run `scripts/compare_runs.py`

Pass explicit column names and optimization direction rather than relying on fragile defaults. By default `--top-k 0` prints all cases so nothing is silently truncated; pass `--top-k N` or `--cumulative-share 0.8` when you want to focus on the dominant tail.

```bash
python3 scripts/compare_runs.py \
  --id-col case_id --metric-col rmse --direction lower \
  --pred-col y_pred --cumulative-share 0.8 --top-k 0 \
  node0=explorations/0/artifacts/cv_preds.csv \
  node6=explorations/6/artifacts/cv_preds.csv \
  node14=explorations/14/artifacts/cv_preds.csv
```

The script verifies that every compared run covers the exact same `case_id` universe with finite values (refusing to compute fake Oracle gains on partial or NaN-contaminated runs) and prints four tables:
1. Run summary ranked best-to-worst (mean, median, worst/p90, and cost when `--cost-col` is passed).
2. Dominant error and cost contributors on the leading run with cumulative shares.
3. Virtual-Best Oracle score, headroom over the single best run, pairwise complementary gains, prediction correlation (when `--pred-col` is passed), and per-case gained/regressed counts.
4. Specialist reference leads that beat the overall leader on meaningful subsets alongside where they lose.

## 3. Upgrade to task-specific analyzers in `runtime/infra/`

`compare_runs.py` is a zero-setup starting point. Whenever a task has richer domain structure (feature buckets, input sizes, error categories, per-slice win/loss matrices, or OOF stacking weights), build or upgrade a versioned task-specific analyzer in `runtime/infra/<name>_vN/` that writes shared summaries to `runtime/profiling/` so every Explorer and ResourceManager can reuse it without re-parsing raw dumps.

## 4. Four bottleneck-diagnosis patterns and engineering examples

### Pattern 1: Concentrated tail

A small fraction of cases drives most of the aggregate error or cost (for example, 12% of cases account for 70% of total error or runtime). Stop tweaking global hyperparameters and inspect the shared physical or structural property across those failing cases. Never hardcode `if case_id == ...` rules or memorize item IDs; fix the underlying mechanism that handles that input regime.

### Pattern 2: High complementary headroom (Virtual-Best Oracle)

Different branches excel on different regimes, leaving a wide gap between the single best branch and the Virtual-Best Oracle.

```bash
python3 scripts/compare_runs.py \
  --id-col series_id --metric-col rmse --direction lower \
  --pred-col y_pred --top-k 25 \
  trunk6=explorations/6/artifacts/oof.csv \
  neural14=explorations/14/artifacts/oof.csv
```

Observed signal: tree trunk `#6` achieves RMSE `0.412` and neural branch `#14` achieves RMSE `0.425`, yet their prediction correlation on residuals is `0.38` and the Virtual-Best Oracle drops to `0.365` because `#6`'s axis-aligned splits clip extreme trend spikes while `#14` extrapolates them cleanly.
Next engineering action: open a multi-parent synthesis node (`#6` + `#14`) via native Git merge, or fuse `#14`'s trend-extrapolation residual component directly into `#6` and verify net CV gain.

### Pattern 3: Net gain with localized regression

A candidate improves the headline average while regressing sharply on a distinct subset of workloads.

```bash
python3 scripts/compare_runs.py \
  --id-col instance_id --metric-col gap_pct --direction lower \
  --cost-col runtime_s --top-k 0 \
  node3=explorations/3/artifacts/bench.jsonl \
  node9=explorations/9/artifacts/bench.jsonl
```

Observed signal: `#9` improves the headline gap by +8% overall, but the per-case diff shows +18% gain on sparse small instances offset by -22% regression on high-density large instances where `#9`'s local search hits its step cap before escaping dense basins.
Next engineering action: instead of tuning a single global step cap, chain `#3`'s global preprocessing ahead of `#9`'s local solver gated by measurable input density (never by `instance_id`) so large dense instances retain `#3`'s basin quality while sparse instances keep `#9`'s fast refinement.

### Pattern 4: Shared blind spot across all branches

Every branch fails the same cluster of cases and the Virtual-Best Oracle adds less than 1% headroom over the best single run.

```bash
python3 scripts/compare_runs.py \
  --id-col scenario_id --metric-col pass_rate --direction higher \
  --top-k 0 \
  node0=explorations/0/artifacts/suite.tsv \
  node4=explorations/4/artifacts/suite.tsv \
  node7=explorations/7/artifacts/suite.tsv \
  node11=explorations/11/artifacts/suite.tsv
```

Observed signal: `#0`, `#4`, `#7`, and `#11` all score `0.0` on the same 7 concurrency and boundary scenarios with `<1%` Oracle headroom, proving that merging existing branches or nudging thresholds cannot unlock those cases.
Next engineering action: stop local tuning and branch merges, inspect the raw execution traces and stderr for those 7 failing scenarios to expose the shared architectural root cause, or pull fresh primary external implementations and specs in `explore` (pausing in `reflect` if needed) that solve that failure mode structurally.
