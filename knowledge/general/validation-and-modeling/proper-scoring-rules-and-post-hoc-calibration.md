<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Strictly Proper Scoring Rules and Temperature Scaling Align Predicted Probabilities With Reality

TL;DR: Evaluating probabilistic models with strictly proper scoring rules (log-loss and Brier score) instead of accuracy or ROC-AUC alone catches severe overconfidence, and fitting a single convex Temperature Scaling parameter $T > 0$ on held-out logits calibrates neural probabilities without altering argmax accuracy.

## Background and Motivation

Thresholded accuracy and ROC-AUC measure only ranking or hard decisions, so a modern deep network or boosted tree can post high AUC while outputting 0.99 confidence on events that occur 70% of the time [2]. Whenever downstream systems use predicted probabilities for expected-value betting, risk budgeting, selective abstention, or ensemble weighting, miscalibrated probabilities cause severe decision losses.

Gneiting and Raftery [1] proved that strictly proper scoring rules uniquely reward truthful probability forecasts, while Guo et al. [2] showed that one-parameter Temperature Scaling corrects neural network overconfidence reliably on held-out validation logits.

## Principles and Analysis

### Strictly Proper Scoring Rules and Brier Decomposition

A scoring rule $S(p, y)$ is strictly proper if its expected loss $\mathbb{E}_{Y \sim q}[S(p, Y)]$ is uniquely minimized when the predicted distribution equals the true outcome distribution $p = q$ [1]. Two canonical strictly proper rules are negative log-likelihood (log-loss, sensitive to extreme confident errors) and the Brier score $\frac{1}{N}\sum_{i=1}^N (p_i - y_i)^2$.

Murphy [3] decomposed the Brier score across probability bins into three interpretable terms:

$$
\text{Brier} = \underbrace{\text{Reliability}}_{\text{calibration error }(\ge 0)} - \underbrace{\text{Resolution}}_{\text{class separation }(\ge 0)} + \underbrace{\text{Uncertainty}}_{\text{irreducible base rate } \bar{y}(1 - \bar{y})}
$$

Lowering calibration error (Reliability) directly improves expected-value decisions even when ranking accuracy stays fixed.

### Convex One-Parameter Temperature Scaling

Given unnormalized validation logits $z_i \in \mathbb{R}^K$, Temperature Scaling divides logits by a single scalar $T > 0$ before softmax [2]:

$$
\hat{q}_i = \mathrm{softmax}\!\left(\frac{z_i}{T}\right)
$$

Minimizing validation negative log-likelihood with respect to $\beta = 1 / T > 0$ is strictly convex in $\beta$ (with non-degenerate logits), guaranteeing a unique global optimum found in a few Newton or L-BFGS steps. Because dividing by $T > 0$ is strictly monotonic, Temperature Scaling preserves top-1 accuracy and class ranking identically while eliminating logit overconfidence [2].

## Method and Implementation

1. Always fit post-hoc calibrators (Temperature Scaling for multiclass neural logits [2], or Beta calibration [5] / isotonic regression for non-logistic tabular models) strictly on held-out out-of-fold validation predictions, never on training logits.
2. Track log-loss, Brier score, and Expected Calibration Error (ECE) alongside ROC-AUC or accuracy, and plot a reliability diagram to inspect whether miscalibration is uniform temperature drift or asymmetric skew.
3. Re-evaluate calibration under distribution shift rather than assuming in-distribution Temperature Scaling remains calibrated out-of-domain [4].

## Experimental Setup

Guo et al. [2] benchmarked Temperature Scaling, vector/matrix scaling, Platt scaling, and isotonic regression across ResNet, DenseNet, and NLP classifiers on CIFAR-100, ImageNet, and 20 Newsgroups. Ovadia et al. [4] evaluated calibration durability under dataset shift across image, text, and tabular benchmarks.

## Results

Across deep vision and text architectures, single-parameter Temperature Scaling reduced Expected Calibration Error by 50% to 85% (for example, dropping ResNet-110 CIFAR-100 ECE from 16.5% to 1.3%) with zero accuracy loss and far lower overfitting risk than multi-parameter matrix scaling [2]. Under covariate shift, however, post-hoc temperature scaling alone degrades alongside uncalibrated models, requiring ensemble diversity or shift-aware recalibration [4].

## Applicability and Boundaries

Use strictly proper scoring rules whenever decisions depend on probability magnitudes (pricing, triage, routing, abstention, ensembling), and apply Temperature Scaling as the default first-line calibrator for neural classifiers.

Keep two limits in mind:

- Non-monotonic or skewed score distributions: Boosted trees or SVM margins can exhibit asymmetric S-shaped miscalibration that a single scalar $T$ cannot fix; compare Beta calibration [5] or out-of-fold isotonic regression (when validation $N \ge 1000$).
- Distribution shift: Calibration fit on stationary validation data does not transfer automatically across domain or temporal shift [4]; monitor live realized frequencies and recalibrate on recent labeled windows.

## Pitfalls and Troubleshooting

### Fitting Temperature Scaling on Training Logits

Training logits are far sharper than unseen test logits; fitting $T$ on training data underestimates overconfidence and leaves test probabilities miscalibrated. Always fit $T$ on clean out-of-fold or held-out validation logits.

### Treating ECE Alone as a Training Objective

Expected Calibration Error can be driven to zero trivially by predicting the constant base rate $\bar{y}$ on every example (zero Resolution). Always evaluate ECE jointly with strictly proper log-loss or Brier score [1, 3].

## Related Work

- Guarantee clean out-of-fold calibration splits with [leakage-free-split-first-validation-pipelines](leakage-free-split-first-validation-pipelines.md).
- Compare log-loss and Brier improvements with paired variance reduction in [paired-variance-reduction-and-tail-sensitive-metrics](paired-variance-reduction-and-tail-sensitive-metrics/paired-variance-reduction-and-tail-sensitive-metrics.md).

## References

- [1] Tilmann Gneiting and Adrian E. Raftery, "Strictly Proper Scoring Rules, Prediction, and Estimation," Journal of the American Statistical Association, Vol. 102, No. 477, pp. 359-378 (2007). [DOI: 10.1198/016214506000001437](https://doi.org/10.1198/016214506000001437)
- [2] Chuan Guo, Geoff Pleiss, Yu Sun, and Kilian Q. Weinberger, "On Calibration of Modern Neural Networks," Proceedings of ICML, PMLR Vol. 70, pp. 1321-1330 (2017), Section 4.2 Temperature Scaling and Tables 1-2. [arXiv:1706.04599](https://arxiv.org/abs/1706.04599)
- [3] Allan H. Murphy, "A New Vector Partition of the Probability Score," Journal of Applied Meteorology, Vol. 12, No. 4, pp. 595-600 (1973). [DOI: 10.1175/1520-0450(1973)012<0595:ANVPOT>2.0.CO;2](https://doi.org/10.1175/1520-0450%281973%29012%3C0595%3AANVPOT%3E2.0.CO%3B2)
- [4] Yaniv Ovadia et al., "Can You Trust Your Model's Uncertainty? Evaluating Predictive Uncertainty Under Dataset Shift," Advances in Neural Information Processing Systems 32 (NeurIPS 2019). [arXiv:1906.02530](https://arxiv.org/abs/1906.02530)
- [5] Meelis Kull, Telmo Silva Filho, and Peter Flach, "Beta calibration: a well-founded and easily implemented improvement on logistic calibration for binary classifiers," Proceedings of AISTATS, PMLR Vol. 54, pp. 623-631 (2017). [PMLR v54/kull17a](https://proceedings.mlr.press/v54/kull17a.html)
