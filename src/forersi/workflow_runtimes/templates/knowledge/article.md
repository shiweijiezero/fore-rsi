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

Open with a two-to-four-sentence mental model before introducing equations, define every mathematical symbol and tensor shape in surrounding prose on first appearance, and cite numbered sources inline such as [1] where specific theorems, baseline figures, or upstream code mechanisms are used.

## Method and Implementation

State module integration boundaries, hard correctness invariants, and a concise core interface skeleton (up to roughly 60-80 lines) without dumping multi-hundred-line production source files or raw file-path tables into this article. Store structured code coordinates in `./<slug>/code_refs.md` (pinned commit, relative path, and symbols on public packages; project/workspace-relative paths, digests, and symbols on private or session packages), add optional standalone `< 15 s` probes such as `./<slug>/verify_probe.py` or kernels under `./<slug>/` when executable verification adds real value (never forcing filler stubs or OS symlinks), and place private local companion overlays under Git-ignored `local/knowledge/<pkg>/<category>/<slug>/` when pairing local code with a public card.

```python
def tiled_prefix_sum(values: list[float], tile_size: int) -> list[float]:
    if tile_size <= 0:
        raise ValueError("tile_size must be positive")
    running = 0.0
    out: list[float] = []
    for start in range(0, len(values), tile_size):
        for item in values[start : start + tile_size]:
            running += item
            out.append(running)
    return out


def verify_invariants() -> None:
    sample = [1.5, -0.5, 2.25, 0.75, -1.0]
    assert tiled_prefix_sum(sample, tile_size=2) == [1.5, 1.0, 3.25, 4.0, 3.0]
    assert tiled_prefix_sum([], tile_size=4) == []
    try:
        tiled_prefix_sum(sample, tile_size=0)
    except ValueError:
        pass
    else:
        raise AssertionError("Expected ValueError on non-positive tile_size")


if __name__ == "__main__":
    verify_invariants()
```

## Experimental Setup

Record the task objective, dataset or load profile, problem scale, software/hardware environment, and strong comparison baseline [1, 2] without chronological node run logs.

## Results and Boundaries

Report quantitative deltas against strong baselines (distinguishing local empirical measurements from upstream paper or benchmark figures [1]), overhead costs, and regime crossover bounds.

## Pitfalls and Troubleshooting

Document subtle engineering failure modes [2], boundary guards, and physical disproof causes of falsified sibling variants.

## Related Work

Compare external competing approaches [1, 2] and link complementary or mutually exclusive sibling cards inside the same package via `../<category>/<slug>.md`.

## References

- [1] Author Names, "Paper or Specification Title," Venue Year, Section 3.2, Equation 4, [arXiv:2401.00001](https://arxiv.org/abs/2401.00001).
- [2] Upstream Implementation (`compute_step` in `src/module.py`), [org/repo@abc1234 (src/module.py)](https://github.com/org/repo/blob/abc1234/src/module.py).
