<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Common Random Numbers, Control Variates, and Tail-Aligned Metrics Cut Evaluation Variance

TL;DR: Evaluating baseline and candidate on identical paired inputs (Common Random Numbers), adjusting with pre-treatment covariates (`CUPED`), summarizing normalized ratios with the geometric mean, and tracking P99 latency detect small real gains cleanly without hiding tail regressions.

## Background and Motivation

Comparing two systems or models on independent random samples buries genuine 2% to 5% gains inside cross-input difficulty variance, forcing massive benchmark budgets to reach statistical significance. Worse, summarizing relative speedups with an arithmetic mean produces contradictory rankings depending on which system is chosen as the denominator [4], while reporting only mean latency hides P99 tail blowups that dominate fan-out user requests [3].

## Principles and Analysis

### Paired Differences and Control Variates (`CUPED`)

For candidate score $Y_i$ and baseline score $X_i$ evaluated on the exact same input $z_i$ (Common Random Numbers [1]), the variance of the paired difference $D_i = Y_i - X_i$ is:

$$
\mathrm{Var}(Y - X) = \mathrm{Var}(Y) + \mathrm{Var}(X) - 2\,\rho_{XY}\,\sigma_X \sigma_Y
$$

When item difficulty induces correlation $\rho_{XY} = 0.90$ between candidate and baseline, pairing slashes estimator variance by $1 - \rho_{XY} = 10\times$ compared to unpaired draws. When comparing two randomized arms using a pre-treatment covariate $Z_i$ (such as historical prompt length or baseline latency), linear control variates (`CUPED` [2]) form the adjusted estimator:

$$
Y_{\text{cv}, i} = Y_i - \theta\,(Z_i - \bar{Z}), \qquad \theta^\star = \frac{\mathrm{Cov}(Y, Z)}{\mathrm{Var}(Z)}
$$

which reduces variance by a factor of $(1 - \rho_{YZ}^2)$ while remaining unbiased when $\theta$ is estimated via cross-fitting or strictly from pooled pre-treatment data [1, 2].

### Geometric Mean for Ratios and Tail Latency Accountability

For positive speedup ratios $r_k = T_{\text{base}, k} / T_{\text{cand}, k}$ across $K$ workloads, the arithmetic mean is asymmetric ($\frac{1}{K}\sum r_k$ can exceed 1 simultaneously in both directions), whereas the geometric mean $\left(\prod_{k=1}^K r_k\right)^{1/K}$ is strictly invariant to which baseline normalizes the table [4].

In distributed services where one user request fans out across $M$ parallel backend calls, if each sub-request has probability $p$ of exceeding a latency threshold, the end-to-end probability of hitting a tail stall scales as $1 - (1 - p)^M$ [3]. At $p = 0.01$ and $M = 100$, over 63% of user requests experience a P99 stall, making P95/P99 latency mandatory alongside throughput.

## Method and Implementation

1. Fix deterministic seeds, identical prompt/input sets, and matched arrival schedules across baseline and candidate runs so Common Random Numbers cancels workload variance.
2. Estimate paired confidence intervals (bootstrap or anytime-valid sequential bounds) on the per-item difference $D_i$ rather than comparing two independent margin-of-error bars.
3. Report aggregate throughput alongside P50, P95, and P99 latencies, and summarize multi-benchmark relative speedups via geometric mean (or total weighted wall time when workloads share a real production traffic mix).

A pure standard-library implementation of deterministic paired bootstrap confidence intervals, pooled `CUPED` adjustment, geometric-mean speedup ratios, and tail quantile summaries is bundled in [paired_bootstrap.py](./paired_bootstrap.py).

## Experimental Setup

Owen [1] derived the exact variance-reduction identities for Common Random Numbers and Control Variates; Deng et al. [2] deployed `CUPED` across Microsoft Bing online experiments; Dean and Barroso [3] quantified tail-latency amplification at Google; Fleming and Wallace [4] proved the baseline-invariance theorem for the geometric mean of normalized benchmark ratios.

## Results

Common Random Numbers and `CUPED` routinely reduce evaluation variance by 40% to 90% (cutting required sample sizes by 2x to 10x at equal statistical power) [1, 2], while geometric-mean aggregation and explicit P99 tracking prevent ranking inversions and tail-SLO regressions [3, 4].

## Applicability and Boundaries

Apply paired Common Random Numbers, `CUPED`, and tail metrics to inference benchmarks, A/B experiments, compiler evaluations, and model ablation suites.

Watch two boundaries:

- Non-stationary hardware drift: On shared clusters where thermal throttling or background neighbors shift over time, interleave baseline and candidate runs (A/B/A/B) rather than running all baseline trials first and all candidate trials hours later.
- Post-treatment covariates: Never include a variable affected by the candidate treatment (such as generated output length under a modified decoder) as a `CUPED` covariate $Z$; doing so introduces post-treatment bias.

## Pitfalls and Troubleshooting

### Fitting `CUPED` Slope $\theta$ Separately Per Arm on Small Samples

Estimating different $\theta$ values inside treatment and control on small samples leaks target noise into the adjustment and biases standard errors. Use one pooled $\theta$ or out-of-fold cross-fitting [2].

### Averaging Relative Ratios Instead of Total Time or Geometric Mean

A candidate that runs 2x faster on a 10 ms benchmark and 2x slower on a 10 ms benchmark has an arithmetic mean ratio of $(2.0 + 0.5) / 2 = 1.25\times$ despite taking 25 ms vs 20 ms total (a 25% slowdown). Use geometric mean for dimensionless ratios or total wall time for fixed workload mixes [4].

## Related Work

- Pair variance-reduced differences with continuous stopping bounds in [anytime-valid-sequential-screening-and-proxy-calibration](../../research-and-learning/anytime-valid-sequential-screening-and-proxy-calibration.md).
- Ensure evaluation splits are leakage-free using [leakage-free-split-first-validation-pipelines](../leakage-free-split-first-validation-pipelines.md).

## References

- [1] Art B. Owen, "Monte Carlo Theory, Methods and Examples," Stanford University (2013), Chapter 8 Variance Reduction: Common Random Numbers and Chapter 9 Control Variates. [artowen.su.domains/mc](https://artowen.su.domains/mc/)
- [2] Alex Deng, Ya Xu, Ron Kohavi, and Toby Walker, "Improving the Sensitivity of Online Controlled Experiments by Utilizing Pre-Experiment Data," Proceedings of ACM WSDM, pp. 123-132 (2013). [DOI: 10.1145/2433396.2433413](https://doi.org/10.1145/2433396.2433413)
- [3] Jeffrey Dean and Luiz André Barroso, "The Tail at Scale," Communications of the ACM, Vol. 56, No. 2, pp. 74-80 (2013). [DOI: 10.1145/2408776.2408794](https://doi.org/10.1145/2408776.2408794)
- [4] Philip J. Fleming and John J. Wallace, "How Not to Lie with Statistics: The Correct Way to Summarize Benchmark Results," Communications of the ACM, Vol. 29, No. 3, pp. 218-221 (1986). [DOI: 10.1145/5666.5673](https://doi.org/10.1145/5666.5673)
