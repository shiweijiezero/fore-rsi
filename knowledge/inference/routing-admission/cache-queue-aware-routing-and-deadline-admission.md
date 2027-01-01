<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Predicted-TTFT Cache-Queue Routing and Deadline Admission Prevent Prefix Thrashing and Overload Collapse

TL;DR: Routing requests across LLM replicas by predicted Time-to-First-Token (combining uncached prefix tokens with synchronously tracked in-flight queue load) preserves prefix-cache locality without hot-replica flash crowds, while early deadline-based rejection protects SLO goodput under sustained overload.

## Background and Motivation

Multi-replica serving gateways fail under three classic load-balancing policies. Round-robin spreads identical multi-turn conversations across all $K$ replicas, driving prefix-cache hit rates down to $1 / K$. Pure sticky prefix hashing sends a sudden flash crowd sharing one popular system prompt onto a single saturated replica while $K - 1$ replicas sit idle. Finally, admitting every request into an unbounded FIFO queue under sustained 2x overload drives every single request past its TTFT SLO, collapsing goodput toward zero [3, 4].

SGLang Router [2], Preble [3], and Mooncake's prediction-based early rejection [4] solve all three failures in one unified gateway policy.

## Principles and Analysis

### Predicted-TTFT Scoring (`Cache + Queue` Trade-Off)

For an incoming request of prompt length $L_p$ and candidate replica $i \in \{1, \dots, K\}$ holding a matched cached prefix of length $L_{\text{hit}, i}$ and current synchronously tracked uncached queued tokens $Q_i$:

$$
\widehat{\text{TTFT}}_i = \frac{Q_i + (L_p - L_{\text{hit}, i})}{R_{\text{prefill}, i}} + T_{\text{overhead}}
$$

Dispatching to $\arg\min_i \widehat{\text{TTFT}}_i$ achieves the right behavior automatically across regimes [2, 3]:

- Under normal load ($Q_i$ small), the replica holding the warm prefix ($L_{\text{hit}, i} \approx L_p$) wins cleanly, maximizing `RadixAttention` hit rate [1].
- Under a hot-prefix burst ($Q_{\text{hot}}$ grows rapidly), once $Q_{\text{hot}}$ exceeds $L_{\text{hit}}$, traffic spills smoothly onto lightly loaded replicas without waiting for manual rebalancing.
- Synchronous router-side accounting (`router_inflight_load.rs` [2]) increments $Q_i$ immediately upon dispatch and decrements upon response completion, avoiding the herd-flapping oscillations caused by 500 ms stale worker heartbeats.

### Deadline-Based Early Rejection Under Overload

When arrival demand exceeds cluster capacity ($\lambda > \mu$), accepting a request whose predicted completion time already violates the TTFT deadline $\widehat{\text{TTFT}}_{\min} > D_{\text{SLO}}$ wastes GPU prefill work on a doomed request and pushes subsequent viable requests past their deadlines too [4]. Rejecting doomed requests early at the gateway (`HTTP 429` or fallback tier) keeps goodput pinned near 100% of physical cluster capacity instead of collapsing to 0% [4].

## Method and Implementation

1. Maintain an approximate per-replica radix tree inside the gateway router (updated optimistically on dispatch and reconciled periodically with workers) alongside synchronous per-replica in-flight token counters [2].
2. Score candidate replicas by predicted TTFT (or power-of-two-choices [5] among top cache-hit replicas when $K$ is very large so routing stays $O(1)$ per request).
3. Enforce explicit TTFT deadline admission at ingress: if $\min_i \widehat{\text{TTFT}}_i > D_{\text{SLO}}$, reject or shed load immediately instead of queuing doomed work [4].

## Experimental Setup

SGLang Router [2] and Preble [3] evaluated cache-plus-load-aware distributed routing across 4 to 16 NVIDIA A100/H100 replicas on multi-turn ShareGPT, coding, and agentic tool-use workloads. Mooncake [4] evaluated prediction-based early rejection under heavy burst overload in production serving traces.

## Results

Preble reduced average and tail TTFT by 1.5x to 14.5x over round-robin and cache-oblivious load balancers on shared-prefix multi-turn workloads while dynamically rebalancing hot prefixes across replicas [3]. Mooncake's early rejection preserved high SLO goodput under sustained overload where FIFO admission collapsed [4].

## Applicability and Boundaries

Apply predicted-TTFT routing and deadline admission to any multi-replica serving cluster (2 to 100+ replicas) running prefix-cached or disaggregated LLM engines.

Watch two boundaries:

- Single-replica clusters: Gateway prefix routing adds nothing with $K = 1$; apply only deadline-based admission control and local KV watermark scheduling.
- Extremely short unique prompts with zero prefix sharing: Skip gateway radix-tree lookups and route directly via synchronous least-outstanding-tokens (or power-of-two-choices [5]) to minimize gateway CPU overhead.

## Pitfalls and Troubleshooting

### Relying on Periodic Worker Heartbeats for Load Balancing

Polling worker queue lengths every 500 ms lets a burst of 200 requests all see "queue = 0" on the same replica and flood it simultaneously (herd flapping). Always track in-flight requests and tokens synchronously inside the router on every dispatch [2].

### Allowing Unbounded Gateway Queues Without Load Shedding

Buffering 10,000 requests in an HTTP proxy queue guarantees every request waits longer than its SLO timeout and causes clients to retry, amplifying the overload storm. Enforce strict predicted-deadline shedding at the edge [4].

## Related Work

- Pair cluster-level prefix routing with worker-level radix trees in [tiered-kv-prefetch-and-query-aware-page-selection](../kv-cache/tiered-kv-prefetch-and-query-aware-page-selection.md).
- Pair edge admission control with local KV watermarks in [chunked-prefill-budgets-and-kv-watermark-admission](../engine-scheduling/chunked-prefill-budgets-and-kv-watermark-admission.md).

## References

- [1] Lianmin Zheng et al., "SGLang: Efficient Execution of Structured Language Model Programs," Advances in Neural Information Processing Systems (NeurIPS, 2024), Section 3 (`RadixAttention`), [arXiv:2312.07104](https://arxiv.org/abs/2312.07104).
- [2] SGLang gateway router in-flight load monitor and cache-aware balancing implementation, [sgl-project/sglang@75fada63 (sgl-router/src/state/load_monitor/router_inflight_load.rs)](https://github.com/sgl-project/sglang/blob/75fada63/sgl-router/src/state/load_monitor/router_inflight_load.rs).
- [3] Vikram Srivatsa, Zijian He, Reyna Abhyankar, Dongming Li, and Yiying Zhang, "Preble: Efficient Distributed Prompt Scheduling for LLM Serving," Proceedings of USENIX OSDI (2024), Section 4 (`E2E Time-Balanced Tree Scheduling`), [arXiv:2407.00234](https://arxiv.org/abs/2407.00234).
- [4] Ruoyu Qin et al., "Mooncake: A KVCache-centric Disaggregated Architecture for LLM Serving," Proceedings of USENIX FAST (2025), Section 4.3 and Figure 11 (`Prediction-based Early Rejection`), [arXiv:2407.00079](https://arxiv.org/abs/2407.00079).
- [5] Michael Mitzenmacher, "The Power of Two Choices in Randomized Load Balancing," IEEE Transactions on Parallel and Distributed Systems 12(10), pp. 1094-1104 (2001), [DOI: 10.1109/71.963420](https://doi.org/10.1109/71.963420).
