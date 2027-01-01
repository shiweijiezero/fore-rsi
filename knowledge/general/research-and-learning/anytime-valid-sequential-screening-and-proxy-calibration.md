<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Anytime-Valid Confidence Sequences and Rank-Calibrated Proxies Accelerate Screening

TL;DR: Replacing fixed-horizon $p$-value peeking with time-uniform confidence sequences preserves false-positive control under continuous early stopping, while gating fast proxy screens on measured rank correlation against full evaluations prevents cheap heuristics from discarding true winners.

## Background and Motivation

Running full benchmarks on every candidate wastes compute when many ideas fail early, yet checking fixed-horizon $t$-tests after every batch inflates Type-I error from 5% to 25% or higher [3]. Conversely, screening candidates on a tiny proxy subset without verifying that proxy rankings agree with the full evaluation silently kills real breakthroughs whose gains appear only at full scale or tail workloads.

Time-uniform confidence sequences [1, 2], generalizing Wald's sequential probability ratio test [4], solve optional-stopping bias mathematically, and empirical rank-correlation calibration ensures fast screens are used only when they preserve candidate ordering.

## Principles and Analysis

### Time-Uniform Confidence Sequences

A fixed-sample confidence interval guarantees coverage only at a single pre-committed sample size $N$. A $(1 - \alpha)$ confidence sequence $[L_t, U_t]$ satisfies the simultaneous guarantee across all sample sizes $t \ge 1$ [2]:

$$
\mathbb{P}\!\left(\forall t \ge 1:\; \mu \in [L_t, U_t]\right) \ge 1 - \alpha
$$

For bounded paired differences $X_i \in [a, b]$ (shifted to $[0, 1]$ with scale $R = b - a$), predictable plug-in empirical-Bernstein confidence sequences [1] use predictable weights $\lambda_i \in (0, 1)$ chosen strictly from past observations $X_1, \dots, X_{i-1}$ around the weighted center $\tilde{\mu}_t = \frac{\sum_{i=1}^t \lambda_i X_i}{\sum_{i=1}^t \lambda_i}$:

$$
\tilde{\mu}_t \pm \frac{\log(2 / \alpha) + \sum_{i=1}^t \psi_E(\lambda_i)(X_i - \hat{\mu}_{i-1})^2}{\sum_{i=1}^t \lambda_i}, \qquad \psi_E(\lambda) = -\log(1 - \lambda) - \lambda
$$

Because coverage holds uniformly across all $t \ge 1$, an evaluator may stop a candidate the moment $U_t < 0$ (confident regression) or promote once $L_t > \delta_{\min}$ (confident gain) without inflating false positives [1, 3].

### Proxy Rank Calibration

Before trusting a cheap proxy metric $s_{\text{proxy}}$ to prune candidates ahead of a full metric $s_{\text{full}}$, measure Kendall's rank correlation $\tau_b(s_{\text{proxy}}, s_{\text{full}})$ across a calibration set of diverse historical candidates. When $\tau_b$ drops toward zero or flips sign across architecture families, disable early proxy pruning and run paired reduced-variance full checks instead.

## Method and Implementation

1. Always evaluate candidate and baseline on identical paired inputs $X_i = m_{\text{cand}}(z_i) - m_{\text{base}}(z_i)$ so input-difficulty variance cancels before entering the sequential bound.
2. Check the confidence sequence after each completed batch; stop early only when the upper confidence bound $U_t$ falls strictly below zero (or a pre-declared regression floor).
3. Recompute proxy-to-full Kendall $\tau_b$ whenever the model family, hardware target, or objective changes. Promote a small fraction of borderline proxy candidates periodically so proxy drift is detected rather than hidden.

## Experimental Setup

Waudby-Smith and Ramdas [1] proved tight empirical-Bernstein and betting confidence sequences for bounded sequential means; Howard et al. [2] unified time-uniform concentration bounds via exponential supermartingales; Johari et al. [3] demonstrated always-valid $p$-values across large-scale industrial A/B testing platforms.

## Results

Across sequential A/B and benchmark streams, anytime-valid confidence sequences maintain nominal Type-I error $\le \alpha$ at arbitrary stopping times while paying only a modest width penalty ($\approx \sqrt{\log \log t}$ factor over fixed-horizon bounds) and cutting average sample count substantially when effect sizes are large [1, 2, 3].

## Applicability and Boundaries

Use anytime-valid sequential screening when evaluations decompose cleanly into independent or paired items, batches, or seeds and per-item cost makes early rejection worthwhile.

Two limits apply:

- Dependent or autocorrelated streams: Martingale bounds assume conditional independence given the past; aggregate correlated tokens or time blocks into independent episode/request units before updating the sequence.
- Small fixed budgets ($N < 20$): For very small sample counts with heavy-tailed noise, confidence sequences are wide; use paired exact permutation checks rather than stopping after three samples.

## Pitfalls and Troubleshooting

### Choosing Tuning Parameters From the Current Sample

Setting $\lambda_i$ or the clipping range $[a, b]$ using observations up to step $i$ (instead of $i - 1$) breaks the supermartingale property and invalidates the anytime coverage guarantee. Always compute predictable weights strictly from past observations $1 \dots i - 1$.

### Pruning Structural Paradigms With Local-Tweak Proxies

A short-context or low-concurrency proxy often ranks local kernel tweaks accurately while penalizing mechanisms (such as graph capture or KV prefetch) whose payoff appears only at long context or high concurrency. Verify proxy fidelity on the exact regime where the candidate's physical payoff lives.

## Related Work

- Pair sequential stopping with variance reduction in [paired-variance-reduction-and-tail-sensitive-metrics](../validation-and-modeling/paired-variance-reduction-and-tail-sensitive-metrics/paired-variance-reduction-and-tail-sensitive-metrics.md).
- Combine screening with pre-implementation falsification checks in [conditional-priors-and-falsification-probes](conditional-priors-and-falsification-probes.md).

## References

- [1] Ian Waudby-Smith and Aaditya Ramdas, "Estimating means of bounded random variables by betting," Journal of the Royal Statistical Society Series B, Vol. 86, No. 1, pp. 1-27 (2024), Theorem 2 predictable plug-in empirical-Bernstein confidence sequence. [arXiv:2006.04347](https://arxiv.org/abs/2006.04347); [DOI: 10.1093/jrsssb/qkad009](https://doi.org/10.1093/jrsssb/qkad009)
- [2] Steven R. Howard, Aaditya Ramdas, Jon McAuliffe, and Jasjeet Sekhon, "Time-uniform, nonparametric, nonasymptotic confidence sequences," The Annals of Statistics, Vol. 49, No. 2, pp. 1055-1080 (2021). [arXiv:1810.08240](https://arxiv.org/abs/1810.08240); [DOI: 10.1214/20-AOS1991](https://doi.org/10.1214/20-AOS1991)
- [3] Ramesh Johari, Pete Koomen, Leonid Pekelis, and David Walsh, "Always Valid Inference: Continuous Monitoring of A/B Tests," Operations Research, Vol. 70, No. 3, pp. 1806-1821 (2022). [arXiv:1512.04922](https://arxiv.org/abs/1512.04922); [DOI: 10.1287/opre.2021.2135](https://doi.org/10.1287/opre.2021.2135)
- [4] Abraham Wald, "Sequential Tests of Statistical Hypotheses," The Annals of Mathematical Statistics, Vol. 16, No. 2, pp. 117-186 (1945). [DOI: 10.1214/aoms/1177731118](https://doi.org/10.1214/aoms/1177731118)
