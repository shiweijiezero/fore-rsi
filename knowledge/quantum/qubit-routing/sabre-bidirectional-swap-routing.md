<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# SABRE Bidirectional Layout and Decay-Weighted Routing Minimize Topology SWAP Overhead

TL;DR: Running forward-reverse SABRE layout discovery over a hardware coupling graph's shortest-path matrix, scoring candidate SWAPs by front-layer plus lookahead distance multiplied by a qubit-decay penalty, and fusing adjacent `CNOT + SWAP` pairs into 2 CNOTs scales smoothly to hundreds of qubits without exponential $A^*$ search blowup.

## Background and Motivation

Mapping a logical quantum circuit onto a sparse physical coupling graph $G_{\text{chip}} = (V, E)$ (such as heavy-hex lattices or 2D grids) is NP-complete. Exact layer-by-layer $A^*$ search [4] and SMT/ILP solvers [5, 6] exhaust memory past 10 to 15 qubits, whereas myopic greedy routers pick poor initial placements and ping-pong the same SWAP edge repeatedly across deep circuits.

SABRE (SWAP-based Bidirectional Heuristic Search [1]) achieves near-exact SWAP counts in polynomial time and is the default layout and routing engine in Qiskit [3] and BQSKit [2].

## Principles and Analysis

### Two-Tier Lookahead and Decay-Weighted SWAP Energy

Precompute all-pairs shortest-path distances $D \in \mathbb{N}^{|V| \times |V|}$ on the undirected coupling graph $G_{\text{chip}} = (V, E)$. At each routing step, maintain two sets of unexecuted two-qubit DAG gates:

1. The front layer $F$ (gates whose DAG predecessors have all executed). Whenever any gate $(q_u, q_v) \in F$ already maps onto a physical edge $(\pi(q_u), \pi(q_v)) \in E$, execute it immediately and advance $F$.
2. The extended lookahead set $E_{\text{ext}}$ (up to $K \approx 20$ immediate two-qubit DAG successors of $F$).

When no gate in $F$ is executable, evaluate every candidate physical edge $e = (p_a, p_b)$ touching at least one qubit in $F$ under trial mapping $\pi^{(e)}$ with per-physical-qubit decay multipliers $\mathrm{decay}[p] \ge 1$ [1]:

$$
H(e) = \max\!\big(\mathrm{decay}[p_a], \mathrm{decay}[p_b]\big) \left[\frac{1}{|F|}\sum_{(u, v) \in F} D[\pi^{(e)}(u), \pi^{(e)}(v)] + \frac{W_{\text{ext}}}{\max(1, |E_{\text{ext}}|)}\sum_{(u, v) \in E_{\text{ext}}} D[\pi^{(e)}(u), \pi^{(e)}(v)]\right]
$$

Here $W_{\text{ext}} \in [0.3, 0.6]$ (default $0.5$) lets upcoming gates break ties without stalling $F$, while bumping $\mathrm{decay}[p_a]$ and $\mathrm{decay}[p_b]$ by $+\Delta_{\text{decay}}$ (typically $0.001$) after each SWAP prevents ping-pong oscillation and encourages parallel SWAPs across disjoint edges [1].

### Bidirectional Time-Reversal Layout Discovery

Because undirected $G_{\text{chip}}$ is invariant under time reversal, routing forward from a random initial layout $\pi_0$ produces a final mapping $\pi_1$ optimized for late-circuit interactions; routing the reversed circuit $C_{\text{rev}}$ starting from $\pi_1$ propagates early-circuit constraints back into $\pi_2$, which serves as a high-quality initial layout for the final forward routing pass [1]. Running 16 to 64 independent deterministic random seeds across 2 forward-reverse cycles and picking the lowest-SWAP result dramatically cuts variance [2, 3].

### Local `CNOT + SWAP` Peephole Fusion

Expanding an inserted $\mathrm{SWAP}_{p_0, p_1}$ emits three alternating CNOTs: $\mathrm{CNOT}_{p_0, p_1}\,\mathrm{CNOT}_{p_1, p_0}\,\mathrm{CNOT}_{p_0, p_1}$. Whenever a routed $\mathrm{CNOT}_{p_0, p_1}$ lands adjacent to $\mathrm{SWAP}_{p_0, p_1}$, two adjacent $\mathrm{CNOT}_{p_0, p_1}$ gates annihilate: in left-to-right circuit execution order, $\mathrm{CNOT}_{p_0, p_1}$ followed by $\mathrm{SWAP}_{p_0, p_1}$ maps $|x_0, x_1\rangle \mapsto |x_1 \oplus x_0, x_0\rangle$, which equals $\mathrm{CNOT}_{p_1, p_0}$ followed by $\mathrm{CNOT}_{p_0, p_1}$ (saving 2 of 4 CNOTs).

## Method and Implementation

1. Run multi-trial bidirectional SABRE (`SabreLayout` + `SabreSwap` in Qiskit [3] or `GeneralizedSabreAlgorithm` in BQSKit [2]) with deterministic sorted tie-breaking across 16 to 64 seeds.
2. Always run a post-routing commutation and two-qubit KAK consolidation pass to absorb adjacent `CNOT + SWAP` chains automatically.
3. Track the terminal logical-to-physical permutation $\pi_{\text{final}}$ and remap measurement bit indices cleanly rather than appending unnecessary restoration SWAP chains unless an external unitary equivalence test explicitly demands identity wire ordering.

## Experimental Setup

Li, Ding, and Xie [1] benchmarked SABRE on the 20-qubit IBM Q Tokyo topology across QFT, Grover, Bernstein-Vazirani, and RevLib circuits against Zulehner et al.'s layer-by-layer $A^*$ router [4].

## Results

SABRE achieved 10% to 35% fewer inserted SWAP gates than $A^*$ baselines on larger benchmarks while running orders of magnitude faster (milliseconds instead of timing out past 15 qubits) and scaling cleanly past 100 qubits [1, 3].

## Applicability and Boundaries

Use multi-seed bidirectional SABRE as the default layout and routing pass for all physical coupling graphs past ~8 qubits.

Keep two boundaries in mind:

- Tiny circuits ($\le 8$ qubits, $\le 30$ gates): Exact SAT/SMT or ILP routers (`OLSQ` [5], Nannicini et al. [6]) can guarantee global SWAP optimality in seconds where heuristic SABRE may add 1 to 2 extra SWAPs.
- All-to-all hardware (such as trapped-ion or fault-tolerant surface-code logical layouts without nearest-neighbor SWAP routing): Topology routing is unnecessary; skip SABRE and optimize logical gate counts directly.

## Pitfalls and Troubleshooting

### Non-Deterministic Iteration Over Hash Sets During Tie-Breaking

Iterating over an unordered Python `set` when picking the best candidate edge $e$ with equal heuristic score $H(e)$ makes routing outputs vary unpredictably across runs. Always sort candidate edges deterministically before tie-breaking.

### Forgetting Terminal Permutation Remapping

Checking unitary equivalence between the original logical circuit and the routed physical circuit without permuting output wires by $\pi_{\text{final}}$ fails every time even when routing is 100% correct. Apply $\pi_{\text{init}}$ on inputs and $\pi_{\text{final}}^{-1}$ on outputs during verification.

## Related Work

- Clean up inserted SWAP chains immediately after routing with [commutation-dag-cnot-cancellation-and-two-qubit-resynthesis](commutation-dag-cnot-cancellation-and-two-qubit-resynthesis.md).
- Compress dense two-qubit routed blocks to 0–3 CNOTs using [kak-su4-optimal-cnot-decomposition](../unitary-synthesis/kak-su4-optimal-cnot-decomposition/kak-su4-optimal-cnot-decomposition.md).

## References

- [1] Gushu Li, Yufei Ding, and Yuan Xie, "Tackling the Qubit Mapping Problem for NISQ-Era Quantum Devices," Proceedings of ACM ASPLOS, pp. 1001-1014 (2019), Section 3 Equation 3 decay heuristic, Section 4 bidirectional layout, and Table 2 evaluation. [arXiv:1809.02573](https://arxiv.org/abs/1809.02573); [DOI: 10.1145/3297858.3304023](https://doi.org/10.1145/3297858.3304023)
- [2] BQSKit Generalized SABRE Layout and Routing Engine (`GeneralizedSabreAlgorithm.forward_pass`, lines 110-265). [BQSKit/bqskit@9324d64a (sabre.py)](https://github.com/BQSKit/bqskit/blob/9324d64a/bqskit/passes/mapping/sabre.py); [layout/sabre.py](https://github.com/BQSKit/bqskit/blob/9324d64a/bqskit/passes/mapping/layout/sabre.py); [routing/sabre.py](https://github.com/BQSKit/bqskit/blob/9324d64a/bqskit/passes/mapping/routing/sabre.py)
- [3] Qiskit Multi-Trial SABRE Layout and SWAP Passes (`SabreLayout` and `SabreSwap`). [Qiskit/qiskit@941bd1a3 (sabre_layout.py)](https://github.com/Qiskit/qiskit/blob/941bd1a3/qiskit/transpiler/passes/layout/sabre_layout.py); [sabre_swap.py](https://github.com/Qiskit/qiskit/blob/941bd1a3/qiskit/transpiler/passes/routing/sabre_swap.py)
- [4] Alwin Zulehner, Alexandru Paler, and Robert Wille, "An Efficient Methodology for Mapping Quantum Circuits to the IBM QX Architectures," IEEE Transactions on Computer-Aided Design of Integrated Circuits and Systems, Vol. 38, No. 7, pp. 1226-1236 (2019), layer-by-layer $A^*$ search baseline. [arXiv:1712.04722](https://arxiv.org/abs/1712.04722)
- [5] Bochen Tan and Jason Cong, "Optimal Layout Synthesis for Quantum Computing," Proceedings of IEEE/ACM ICCAD (2020), OLSQ SMT/SAT optimal small-circuit router. [arXiv:2007.15671](https://arxiv.org/abs/2007.15671)
- [6] Giacomo Nannicini, Lev S. Bishop, Oktay Günlük, and Petar Jurcevic, "Optimal qubit assignment and routing via integer programming," ACM Transactions on Quantum Computing, Vol. 4, No. 1, Article 7 (2022). [arXiv:2106.06446](https://arxiv.org/abs/2106.06446)
