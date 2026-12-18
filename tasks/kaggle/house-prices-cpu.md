# House Prices Regression (Local CPU)

English | [简体中文](house-prices-cpu_zh.md)

Optimize feature engineering and tabular regression on a laptop CPU in 10 minutes using the bundled public Ames Housing dataset (Dean De Cock, 2011; [OpenML #43926](https://www.openml.org/d/43926), public license), with no GPU, no website signup, and no manual data download required.

## Launch

From the ForeRSI repository root, launch directly against the bundled dataset `tasks/kaggle/data/ames_housing.csv.gz` (add `--harness claude`, `--harness codex`, `--harness pi`, or `--harness agy` to select your preferred CLI backend):

```bash
forersi --session house-prices \
  --workflow task-default \
  --task tasks/kaggle/house-prices-cpu.md
```

## Task requirements

- Data: `tasks/kaggle/data/ames_housing.csv.gz` (`2,930` labeled rows, `81` columns, target `Sale_Price`, zero-based row index as `row_id`; readable directly via `pandas.read_csv` or Python `gzip` and `csv`). Keep the raw dataset read-only and do not use external target lookup tables.
- Objectives: minimize 5-fold out-of-fold log-RMSE (`cv_log_rmse`) and locked 20% holdout log-RMSE (`holdout_log_rmse`), computed as `sqrt(mean((log(y_true) - log(y_pred)) ** 2))` and reported separately.
- Split and anti-leakage: on baseline `#0`, freeze a stratified 80% development (`2,344` rows) / 20% holdout (`586` rows) split (`seed = 42`, 10 quantiles of `log1p(Sale_Price)`) and 5 development folds shared across all candidates. Fit every preprocessor, encoder, feature selector, outlier rule, and model strictly inside each training fold.
- Deliverable: generate `holdout_predictions.csv` (`row_id,Sale_Price`, `586` positive finite predictions in locked holdout order) on every full run, and copy the best verified file to `outputs/house-prices/best_holdout_predictions.csv`.
- Scope: feature engineering, domain interactions, skew transforms, out-of-fold encodings, linear models, gradient-boosted trees (`scikit-learn`, `lightgbm`, `xgboost`, `catboost`), and ensembling.
- Resources and time budget: local CPU only (up to 4 threads, under 30 seconds per run), 10 minutes total runtime (extendable or stoppable anytime in the Coordinator pane).

## Agent team

2 Explorers, 1 Experimenter, 1 Checker, and 1 Watchdog.

## Evaluation

Establish a clean `#0` baseline (`train_and_eval.py`, e.g. median/mode imputation + one-hot encoding + `Ridge` on `log1p(Sale_Price)`) on the frozen split, then evaluate each candidate from its workspace:

```bash
export OMP_NUM_THREADS=4 MKL_NUM_THREADS=4 OPENBLAS_NUM_THREADS=4
export ARTIFACTS_DIR="${ARTIFACTS_DIR:?set to the exploration item's artifacts/ directory}"
mkdir -p "$ARTIFACTS_DIR"

python train_and_eval.py \
  --data-path tasks/kaggle/data/ames_housing.csv.gz \
  --output-dir "$ARTIFACTS_DIR"
```

<details>
<summary>Optional: generate a Kaggle competition submission.csv</summary>

If you also want to submit to Kaggle's [House Prices: Advanced Regression Techniques](https://www.kaggle.com/competitions/house-prices-advanced-regression-techniques) competition, download Kaggle's `train.csv` (`1,460` rows, `Id`, `SalePrice`) and `test.csv` (`1,459` rows) into `data/house-prices/`, then instruct the Coordinator in chat to switch to `data/house-prices/`, target `SalePrice`, and generate `submission.csv` (`Id,SalePrice`, `1,459` rows).

</details>
