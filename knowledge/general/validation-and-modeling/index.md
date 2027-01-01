<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Validation And Modeling
- [Common Random Numbers, Control Variates, and Tail-Aligned Metrics Cut Evaluation Variance](paired-variance-reduction-and-tail-sensitive-metrics/paired-variance-reduction-and-tail-sensitive-metrics.md): Evaluating baseline and candidate on identical paired inputs (Common Random Numbers), adjusting with pre-treatment covariates (`CUPED`), summarizing normalized ratios with the geometric mean, and tracking P99 latency detect small real gains cleanly without hiding tail regressions.
- [Fit Preprocessing Inside Entity-Grouped and Time-Purged Splits to Eliminate Validation Leakage](leakage-free-split-first-validation-pipelines.md): Splitting data along true entity and temporal boundaries before fitting any scaler, imputer, encoder, or feature selector, and purging overlapping label horizons across fold boundaries prevents phantom cross-validation gains that collapse on unseen deployment data.
- [Strictly Proper Scoring Rules and Temperature Scaling Align Predicted Probabilities With Reality](proper-scoring-rules-and-post-hoc-calibration.md): Evaluating probabilistic models with strictly proper scoring rules (log-loss and Brier score) instead of accuracy or ROC-AUC alone catches severe overconfidence, and fitting a single convex Temperature Scaling parameter $T > 0$ on held-out logits calibrates neural probabilities without altering argmax accuracy.
