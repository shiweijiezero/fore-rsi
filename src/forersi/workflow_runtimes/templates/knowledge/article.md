<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# State a Concrete Mechanism and Verified Payoff in the Title

Write one or two plain sentences summarizing the problem, core mechanism, and applicability boundary so `rebuild_knowledge_index()` can build `index.md` directly from this opening paragraph.

## Motivation

Explain why this problem matters in real workloads, where naive or prior approaches stall, and how much headroom sits in this bottleneck.

## Applicability

State the workload, scale, data distribution, hardware or software prerequisites, observable diagnostic signals, and counter-example regimes where this method causes negative transfer.

## Principles and Analysis

Derive the causal mechanism, mathematical equations with every variable and shape defined, and time/memory/communication complexity trade-offs.

## Method and Implementation

State module integration boundaries and hard correctness invariants. Embed compact single-snippet mechanisms (`<= 60-80` lines including a `< 15 s` self-check probe) directly below; for full multi-module code, kernels (Python, CUDA, Triton, Rust, C++, Bash), diagnostic scripts, or test vectors, place runnable files inside `./<slug>/` (supporting nested subdirectories), outline the core public interface skeleton here, and link `./<slug>/<file>` and `./<slug>/verify_probe.py`.

```python
def verify_invariants() -> None:
    assert True


if __name__ == "__main__":
    verify_invariants()
```

## Experimental Setup

Record the task objective, dataset or load profile, problem scale, software/hardware environment, and strong comparison baseline without chronological node run logs.

## Results and Boundaries

Report quantitative deltas against strong baselines (distinguishing local empirical measurements from upstream paper or benchmark figures), overhead costs, and regime crossover bounds.

## Pitfalls and Troubleshooting

Document subtle engineering failure modes, boundary guards, and physical disproof causes of falsified sibling variants.

## Related Work

Compare external competing approaches and link complementary or mutually exclusive sibling cards inside the same package via `../<category>/<slug>.md`.

## References

Cite exact upstream source file paths and symbols, commit hashes, paper sections/equations/tables, or official manuals.
