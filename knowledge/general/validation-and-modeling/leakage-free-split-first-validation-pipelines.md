<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Fit Preprocessing Inside Entity-Grouped and Time-Purged Splits to Eliminate Validation Leakage

TL;DR: Splitting data along true entity and temporal boundaries before fitting any scaler, imputer, encoder, or feature selector, and purging overlapping label horizons across fold boundaries prevents phantom cross-validation gains that collapse on unseen deployment data.

## Background and Motivation

Fitting feature selection, scaling, target encoding, or oversampling on the entire dataset before running cross-validation leaks validation label information into training folds. Likewise, random row-level shuffling across multi-row entities (patients, users, documents) or overlapping time windows lets models memorize entity identities or future targets instead of learning generalizable signal [1, 4].

Kapoor and Narayanan [1] documented widespread data leakage invalidating published ML results across 17 scientific fields, while Hastie, Tibshirani, and Friedman [2] demonstrated that pre-split feature selection on pure Gaussian white noise produces apparent cross-validation accuracy well above 85% despite a true generalization rate of 50%.

## Principles and Analysis

Three structural invariants prevent validation leakage:

1. Split before every data-dependent transform [2]: Every stateful step (`StandardScaler`, imputer, TF-IDF vectorizer, target encoder, PCA, feature selector, threshold tuner) must be fit exclusively on the training partition of each fold and applied read-only to the validation partition.
2. Group by independent entity: Whenever multiple rows share an entity (user, patient, session, company, molecule scaffold), place all rows of an entity in the same fold (`GroupKFold` / `StratifiedGroupKFold`) so validation measures out-of-entity generalization rather than entity memorization.
3. Purge overlapping label spans and apply an embargo on time series [3]: When each sample at time $t_i$ carries a forward label computed over horizon $[t_i, t_i^{\text{end}}]$, any training sample whose label interval overlaps a validation sample's $[t_j, t_j^{\text{end}}]$ leaks future information and must be purged from the training fold. Adding a post-validation embargo gap $\Delta_{\text{embargo}}$ further blocks serial-correlation spillover right after the validation block [3].

## Method and Implementation

Structure every training and evaluation pipeline as a strict split-first workflow:

1. Carve out an isolated final holdout partition along the true deployment axis (future time window and/or unseen entities) and never inspect it during feature engineering or hyperparameter search [5].
2. Inside development cross-validation, wrap all preprocessing and modeling steps inside one `Pipeline` so `.fit(X_train, y_train)` never touches `X_val` or `y_val`.
3. On financial, clinical, or telemetry time series, implement purged-and-embargoed splits checking every training row's `[start_time, label_end_time]` against the validation interval `[val_start, val_end]`.

## Experimental Setup

Hastie, Tibshirani, and Friedman [2] analyzed high-dimensional white-noise feature selection ($n = 50$, $p = 5000$ independent Gaussian predictors and random binary labels). Kapoor and Narayanan [1] audited 294 papers across 17 disciplines for train-test leakage, and López de Prado [3] formalized purged and embargoed cross-validation for overlapping financial return horizons.

## Results

Pre-split feature screening on pure random noise manufactures 80% to 97% apparent cross-validation accuracy when true accuracy is strictly 50% [2]. Enforcing fold-isolated pipelines, entity grouping, and purged/embargoed temporal splits eliminates this optimism bias and restores alignment between cross-validation and unseen test performance [1, 3, 4].

## Applicability and Boundaries

Apply split-first preprocessing, entity grouping, and temporal purging across all supervised tabular, time-series, clinical, recommender, and forecasting tasks.

Watch two practical boundaries:

- Adaptive holdout overfitting: Repeatedly querying the same validation split across hundreds of manual or automated model iterations leaks selection noise even when individual folds are clean [5]. Reserve a blind, untouched final holdout to confirm net generalization.
- Very small datasets: Purging wide overlapping label horizons shrinks effective training size; verify that post-purge training counts stay large enough to estimate model parameters reliably.

## Pitfalls and Troubleshooting

### Computing Global Normalization or Target Encodings Before CV

Calling `df["x"] = (df["x"] - df["x"].mean()) / df["x"].std()` or computing global group target means before `KFold.split` leaks future variance and target statistics into every training fold. Move all transformations inside fold-scoped pipelines.

### Using Future-Aware Lag Features or Point-in-Time Violations

Joining a slowly changing dimension table (such as updated credit ratings or corrected labels) by ID without an as-of timestamp lets a model observe revisions made after prediction time [4]. Enforce strict `asof` temporal joins on every feature source.

## Related Work

- Pair clean splits with variance-reduced evaluation in [paired-variance-reduction-and-tail-sensitive-metrics](paired-variance-reduction-and-tail-sensitive-metrics/paired-variance-reduction-and-tail-sensitive-metrics.md).
- Evaluate predicted probabilities honestly on out-of-fold validation predictions using [proper-scoring-rules-and-post-hoc-calibration](proper-scoring-rules-and-post-hoc-calibration.md).

## References

- [1] Sayash Kapoor and Arvind Narayanan, "Leakage and the reproducibility crisis in machine-learning-based science," Patterns, Vol. 4, No. 9, 100804 (2023). [arXiv:2207.07048](https://arxiv.org/abs/2207.07048); [DOI: 10.1016/j.patter.2023.100804](https://doi.org/10.1016/j.patter.2023.100804)
- [2] Trevor Hastie, Robert Tibshirani, and Jerome Friedman, "The Elements of Statistical Learning," 2nd ed., Springer (2009), Section 7.10.2 The Wrong and Right Way to Do Cross-Validation. [hastie.su.domains/ElemStatLearn](https://hastie.su.domains/ElemStatLearn/)
- [3] Marcos López de Prado, "Advances in Financial Machine Learning," Wiley (2018), Chapter 7 Cross-Validation in Finance: Purging and Embargo. [DOI: 10.1002/9781119482109](https://doi.org/10.1002/9781119482109)
- [4] Shachar Kaufman, Saharon Rosset, Claudia Perlich, and Ori Stitelman, "Leakage in Data Mining: Formulation, Detection, and Avoidance," ACM Transactions on Knowledge Discovery from Data, Vol. 6, No. 4, Article 15 (2012). [DOI: 10.1145/2382577.2382579](https://doi.org/10.1145/2382577.2382579)
- [5] Cynthia Dwork, Vitaly Feldman, Moritz Hardt, Toniann Pitassi, Omer Reingold, and Aaron Roth, "The reusable holdout: Preserving validity in adaptive data analysis," Science, Vol. 349, No. 6248, pp. 636-638 (2015). [DOI: 10.1126/science.aaa9375](https://doi.org/10.1126/science.aaa9375)
