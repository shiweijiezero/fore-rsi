# 房价回归预测（本地 CPU）

[English](house-prices-cpu.md) | 简体中文

在普通笔记本 CPU 上用 10 分钟完成内置公开 Ames 房价数据集（Dean De Cock，2011；[OpenML #43926](https://www.openml.org/d/43926)，公开许可）的特征探索、防泄漏验证与模型融合，无需 GPU、无需注册网页账号，也无需手动下载数据。

## 启动会话

在 ForeRSI 仓库根目录直接启动即可，任务默认读取随仓库内置的 `tasks/kaggle/data/ames_housing.csv.gz`（可按需附加 `--harness claude`、`--harness codex`、`--harness pi` 或 `--harness agy` 指定后端 CLI）：

```bash
forersi --session house-prices \
  --workflow task-default \
  --task tasks/kaggle/house-prices-cpu_zh.md
```

## 任务要求

- 数据集：`tasks/kaggle/data/ames_housing.csv.gz`（`2,930` 行完整标注样本，`81` 列，目标列 `Sale_Price`，以 0 起始行号作为 `row_id`；`pandas.read_csv` 或 Python 标准库 `gzip` 与 `csv` 均可直接读取）。原始数据保持只读，不使用外部真实房价标签表。
- 优化指标：同时降低 5 折折外对数均方根误差（`cv_log_rmse`）与 20% 独立留出集对数均方根误差（`holdout_log_rmse`），公式为 `sqrt(mean((log(y_true) - log(y_pred)) ** 2))`，两项分别报告。
- 防泄漏切分：在基线 `#0` 按 `log1p(Sale_Price)` 的 10 分位桶冻结 80% 开发集（`2,344` 行）与 20% 留出集（`586` 行）切分（`seed = 42`）及开发集 5 折索引，所有候选共用同一索引。缺失值填充、编码、特征筛选、训练折异常点过滤与模型拟合均严格在各训练折内部完成。
- 交付产物：每次完整评测生成 `holdout_predictions.csv`（表头 `row_id,Sale_Price`，按冻结留出集顺序输出 `586` 行正数预测），并将最优结果同步至 `outputs/house-prices/best_holdout_predictions.csv`。
- 可改范围：特征工程、领域交互特征、偏态变换、折内目标编码、线性模型、梯度提升树（`scikit-learn`、`lightgbm`、`xgboost`、`catboost`）及模型融合。
- 资源与时间预算：仅使用本机 CPU（限 4 线程，单次评测控制在 30 秒内），默认运行 10 分钟（可在 Coordinator 窗格随时延长或提前结束）。

## Agent 团队

2 个 Explorer、1 个 Experimenter、1 个 Checker 与 1 个 Watchdog。

## 评测命令

在冻结切分上先建立简洁零泄漏的 `#0` 基线 `train_and_eval.py`（如中位数/众数填充 + One-Hot + `log1p(Sale_Price)` 上的 `Ridge` 回归），随后在各候选工作区运行评测：

```bash
export OMP_NUM_THREADS=4 MKL_NUM_THREADS=4 OPENBLAS_NUM_THREADS=4
export ARTIFACTS_DIR="${ARTIFACTS_DIR:?请设为当前探索条目的 artifacts/ 目录}"
mkdir -p "$ARTIFACTS_DIR"

python train_and_eval.py \
  --data-path tasks/kaggle/data/ames_housing.csv.gz \
  --output-dir "$ARTIFACTS_DIR"
```

<details>
<summary>可选：生成 Kaggle 竞赛提交文件 submission.csv</summary>

如需向 Kaggle [House Prices: Advanced Regression Techniques](https://www.kaggle.com/competitions/house-prices-advanced-regression-techniques) 提交榜单结果，可将 Kaggle 的 `train.csv`（`1,460` 行，主键 `Id`，目标列 `SalePrice`）与 `test.csv`（`1,459` 行）放入 `data/house-prices/`，随后在 Coordinator 对话窗格指示切换至 `data/house-prices/`、以 `SalePrice` 为目标并生成 `submission.csv`（`Id,SalePrice`，共 `1,459` 行）。

</details>
