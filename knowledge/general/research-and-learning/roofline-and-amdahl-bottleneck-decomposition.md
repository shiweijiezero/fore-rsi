<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Roofline Ceilings and Critical-Path Interval Unions Expose True Optimization Headroom

TL;DR: Combining empirical Roofline floors with asynchronous DAG critical-path slack prevents engineers from optimizing overlapped off-critical-path operators (0% end-to-end gain) or tuning ALU instructions on kernels already saturated on memory bandwidth.

## Background and Motivation

Flat profiler tables mislead performance work in two independent ways. First, in multi-stream GPU or asynchronous server pipelines, summing kernel durations double-counts overlapped work: accelerating an off-critical-path communication stream by 2x yields zero wall-clock gain whenever a parallel compute stream still takes longer [2, 4]. Second, even on the critical path, optimizing instruction count when an operator already saturates sustained HBM bandwidth yields negligible speedup, whereas reducing bytes transferred through fusion or quantization shifts the ceiling itself [1].

## Principles and Analysis

### Empirical Hardware Roofline Floor

Let an execution unit deliver sustained empirical compute throughput $\pi_{\text{peak}}$ (FLOP/s for the active precision) and sustained memory bandwidth $\beta_{\text{mem}}$ (bytes/s). For an operator executing $W$ operations and transferring $Q$ bytes across memory, arithmetic intensity is $I = W / Q$ (ops/byte) and the hardware ridge point is $I_{\text{ridge}} = \pi_{\text{peak}} / \beta_{\text{mem}}$ [1]:

$$
P_{\max}(I) = \min\!\left(\pi_{\text{peak}},\; \beta_{\text{mem}} \cdot I\right)
$$

Including fixed launch or dispatch overhead $T_{\text{launch}}$, the physical execution time floor is symmetric across compute and memory branches:

$$
T_{\text{floor}}(W, Q) = \begin{cases}
T_{\text{launch}} + \max\!\left(\dfrac{W}{\pi_{\text{peak}}},\; \dfrac{Q}{\beta_{\text{mem}}}\right) & \text{(serialized launch)} \\[8pt]
\max\!\left(T_{\text{launch}},\; \dfrac{W}{\pi_{\text{peak}}},\; \dfrac{Q}{\beta_{\text{mem}}}\right) & \text{(overlapped launch)}
\end{cases}
$$

Comparing observed duration $T_{\text{obs}}$ against $T_{\text{floor}}(W, Q)$ gives hardware utilization $u_{\text{hw}} = T_{\text{floor}} / T_{\text{obs}} \in (0, 1]$ and classifies the active lever:

| Regime | Active Bottleneck | Effective Optimization | Ineffective Effort |
| --- | --- | --- | --- |
| Tiny $W, Q$ ($T_{\text{obs}} \approx T_{\text{launch}}$) | Dispatch or barrier latency | Graph capture, batching, persistent loops | Tuning ALU math |
| $I < I_{\text{ridge}}$ | Memory or fabric bandwidth $\beta_{\text{mem}}$ | Fusion, quantization, tiling (cut $Q$) | Cutting FLOPs at fixed $Q$ |
| $I > I_{\text{ridge}}$ | Compute throughput $\pi_{\text{peak}}$ | Lower-precision tensor ops, algorithmic FLOP cuts (cut $W$) | Shrinking bytes alone |

### Asynchronous DAG Critical-Path Slack

Model one request or step as a DAG $G = (V, E)$ of spans with durations $d_v$ and causal dependencies $(u, v) \in E$. End-to-end latency equals the longest path length $T_{\text{e2e}} = \max_{\mathcal{P}} \sum_{v \in \mathcal{P}} d_v \le \sum_{v \in V} d_v$ [4], generalizing Amdahl's serial-fraction speedup ceiling [3] to concurrent execution graphs. Let $L_{\text{with}}(v)$ be the longest path through $v$ and $L_{\text{without}}(v)$ be the longest path bypassing $v$. Speeding up $v$ by factor $\alpha > 1$ reduces end-to-end latency strictly up to the parallel slack $\Delta T_{\text{e2e}}^{\max}(v) = T_{\text{e2e}} - L_{\text{without}}(v)$:

$$
\text{Speedup}_{\text{e2e}}(v, \alpha) = \frac{T_{\text{e2e}}}{\max\!\left(L_{\text{without}}(v),\; L_{\text{with}}(v) - \left(1 - \frac{1}{\alpha}\right) d_v\right)}
$$

Whenever $L_{\text{without}}(v) = T_{\text{e2e}}$, vertex $v$ has zero exclusive critical-path headroom even if it ranks near the top of a flat profiler summary [2].

## Method and Implementation

Before editing kernels or concurrency pipelines:

1. Measure empirical $\pi_{\text{peak}}$, $\beta_{\text{mem}}$, and $T_{\text{launch}}$ with a two-second microbenchmark on the target device rather than relying on marketing datasheet peak numbers.
2. Capture a real multi-stream trace and compute both interval-union busy time and per-span DAG slack $\Delta T_{\text{e2e}}^{\max}(v)$ (or run causal profiling [2] on multithreaded CPU servers).
3. Rank candidates by the product of critical-path headroom and local Roofline headroom (or algorithmic byte/FLOP reduction potential when $u_{\text{hw}} > 0.85$).

## Experimental Setup

Williams, Waterman, and Patterson [1] validated the Roofline model across four multicore and accelerator architectures. Curtsinger and Berger [2] evaluated causal critical-path profiling (`Coz`) across concurrent C and C++ server systems including SQLite, Memcached, and Fluidanimate.

## Results

Causal critical-path profiling in `Coz` uncovered latent lock and synchronization bottlenecks missed by conventional sampling profilers, delivering up to 68% end-to-end speedups on real server benchmarks [2], while Roofline classification separates memory-bound saturation from compute-bound headroom without trial-and-error tuning [1].

## Applicability and Boundaries

Use Roofline plus DAG slack attribution on GPU kernels, distributed serving pipelines, database engines, and multithreaded servers.

Remember that $T_{\text{floor}}(W, Q)$ bounds performance only at fixed $(W, Q)$. Once a critical-path operator reaches $u_{\text{hw}} > 0.85$ on the memory roof, local kernel tuning is near exhaustion; shift to algorithmic changes (fusion, quantization, caching, or low-rank compression) that reduce $Q$ or $W$ directly.

## Pitfalls and Troubleshooting

### Using Datasheet Peak Numbers Instead of Empirical Ceilings

Marketing peak TFLOP/s and pin bandwidth ignore thermal throttling, ECC overhead, and memory-controller efficiency, making a kernel running at 90% of achievable bandwidth look like 65%. Always calibrate $\pi_{\text{peak}}$ and $\beta_{\text{mem}}$ empirically on the actual host.

### Optimizing Fully Overlapped Streams

A communication kernel taking 30% of summed GPU time but hidden completely behind a longer compute stream has $L_{\text{without}}(v) = T_{\text{e2e}}$ and 0 ms end-to-end speedup ceiling. Always inspect timeline overlap and causal dependencies before starting optimization.

## Related Work

- Use measured critical-path share $f_{\text{sink}}$ inside baseline-deflated Amdahl screening in [conditional-priors-and-falsification-probes](conditional-priors-and-falsification-probes.md).
- Compare candidate speedups without noise inflation using [paired-variance-reduction-and-tail-sensitive-metrics](../validation-and-modeling/paired-variance-reduction-and-tail-sensitive-metrics/paired-variance-reduction-and-tail-sensitive-metrics.md).

## References

- [1] Samuel Williams, Andrew Waterman, and David Patterson, "Roofline: An Insightful Visual Performance Model for Multicore Architectures," Communications of the ACM, Vol. 52, No. 4, pp. 65-76 (2009), Equation 1 attainable performance bound. [DOI: 10.1145/1498765.1498785](https://doi.org/10.1145/1498765.1498785)
- [2] Charlie Curtsinger and Emery D. Berger, "Coz: Finding Code that Counts with Causal Profiling," Proceedings of ACM SOSP, pp. 184-197 (2015). [DOI: 10.1145/2815400.2815409](https://doi.org/10.1145/2815400.2815409)
- [3] Gene M. Amdahl, "Validity of the Single Processor Approach to Achieving Large Scale Computing Capabilities," AFIPS Spring Joint Computer Conference, pp. 483-485 (1967). [DOI: 10.1145/1465482.1465560](https://doi.org/10.1145/1465482.1465560)
- [4] Ronald L. Graham, "Bounds on Multiprocessing Timing Anomalies," SIAM Journal on Applied Mathematics, Vol. 17, No. 2, pp. 416-429 (1969). [DOI: 10.1137/0117039](https://doi.org/10.1137/0117039)
