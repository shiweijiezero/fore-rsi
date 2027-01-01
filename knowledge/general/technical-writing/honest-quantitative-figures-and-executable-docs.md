<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Perceptually Aligned Quantitative Figures and Schema-Tested Snippets Prevent Distortion and Drift

TL;DR: Encoding primary comparisons on aligned position scales, keeping bar baselines at zero (or switching to dot plots for tight ranges), and validating documented commands against live schemas eliminate visual exaggeration and silent documentation drift.

## Background and Motivation

Truncated bar axes, dual y-axes with arbitrary rescaling, 3D perspective area encodings, and detached multi-color legends distort quantitative comparisons visually [1, 3]. In parallel, hand-typed CLI flags and config snippets embedded in Markdown rot silently whenever code changes, causing newcomers to hit broken commands on their first run.

Cleveland and McGill's graphical perception hierarchy [1, 2], Tufte's Lie Factor [3], and Wilke's proportional-ink principles [4] provide concrete, auditable rules for truthful figures, while lightweight parser checks keep code snippets aligned with live implementations.

## Principles and Analysis

### Cleveland-McGill Perceptual Hierarchy and Exact Tufte Lie Factor

Human accuracy when decoding quantitative values degrades systematically across visual channels [1, 2]:

1. Position along a common scale (dot plots, scatter plots, line plots).
2. Position along identical non-aligned scales (small multiples).
3. Length (bars anchored at zero).
4. Angle and slope (pie charts, uncalibrated slopes).
5. Area and volume (2D bubbles, 3D bars, systematically underestimated).

Tufte [3] defined graphical exaggeration through the Lie Factor:

$$
\text{Lie Factor} = \frac{\text{Relative size of effect shown in graphic}}{\text{Relative size of effect in data}}
$$

Consider a bar chart plotting two positive values $v_2 > v_1 > 0$ from a truncated axis baseline $b \in [0, v_1)$. The relative change in the data is $(v_2 - v_1) / v_1$, while the drawn bar lengths are $(v_1 - b)$ and $(v_2 - b)$, giving a visual relative change of $((v_2 - b) - (v_1 - b)) / (v_1 - b) = (v_2 - v_1) / (v_1 - b)$. Their ratio simplifies cleanly to:

$$
\text{Lie Factor}_{\text{bar}}(b) = \frac{(v_2 - v_1) / (v_1 - b)}{(v_2 - v_1) / v_1} = \frac{v_1}{v_1 - b}
$$

When $b = 0$, $\text{Lie Factor}_{\text{bar}}(0) = 1$ (proportional ink). When $v_1 = 95.0$, $v_2 = 96.5$ (a 1.58% data increase), and the bar baseline is truncated at $b = 94.0$, bar heights jump from 1.0 to 2.5 (a 150% visual jump), yielding $\text{Lie Factor}_{\text{bar}}(94.0) = 95.0 / 1.0 = 95\times$. For narrow high-offset ranges where zero-anchored bars hide genuine differences, replace bars with a Cleveland dot plot or a delta-from-baseline chart rather than truncating bar lengths [4].

### Preventing Documentation Drift

Across $M$ documented commands or schema snippets over $K$ refactors, manual synchronization fails with probability $1 - (1 - p_{\text{miss}})^{M K} \to 1$. Extracting runnable snippets and validating CLI flags against the live argument parser or JSON schema turns drift into an immediate build failure.

## Method and Implementation

1. Keep bar charts anchored at zero; switch to dot plots, line charts, or delta plots whenever the data sits far from zero.
2. Put at most one quantitative metric per panel, direct-label curves and bars instead of forcing eye jumps to detached legends, and include explicit units on every axis.
3. Inspect every rendered PNG or SVG firsthand at actual viewing resolution (desktop and mobile widths) to verify readable labels, zero clipping, and zero missing-glyph boxes.
4. Keep runnable `bash` code blocks free of `$ ` prompts or placeholder brackets so copy-paste and automated CLI parser verification work verbatim.

## Experimental Setup

Cleveland and McGill [1] measured human decoding error across elementary graphical encodings; Heer and Bostock [2] replicated and extended those perceptual accuracy rankings via crowdsourced experiments. Tufte [3] and Wilke [4] catalogued real-world distortion modes across scientific and statistical publications.

## Results

Aligned position encodings consistently exhibit the lowest perceptual error, whereas area, volume, and unaligned angle encodings produce two to three times higher judgment error [1, 2]. Enforcing proportional-ink baselines keeps Lie Factor near 1.0 (Tufte's integrity band: $0.95$ to $1.05$) [3].

## Applicability and Boundaries

Apply these standards to benchmark reports, research papers, dashboards, slide decks, and user documentation.

Note that line charts and dot plots do not encode values by area or bar length, so they may zoom their y-axis cleanly around the data range when the axis ticks and title make the range unmistakable [4].

## Pitfalls and Troubleshooting

### Dual Y-Axes Creating Arbitrary Visual Crossings

Overlaying latency and throughput on two independent y-axes allows any intersection point or apparent correlation to be manufactured simply by shifting axis limits. Use aligned small multiples sharing one x-axis instead.

### Trusting Script Exit Code Zero Without Viewing the Rendered Image

A Matplotlib script can exit cleanly while producing overlapped tick labels, truncated legends, or missing CJK font glyphs. Always inspect the rendered image visually before publishing.

## Related Work

- Pair truthful figures with clear page organization in [diataxis-page-jobs-and-mental-models](diataxis-page-jobs-and-mental-models.md) and plain prose in [topic-stress-flow-and-plain-human-prose](topic-stress-flow-and-plain-human-prose.md).
- Pair quantitative reporting with honest summary statistics in [paired-variance-reduction-and-tail-sensitive-metrics](../validation-and-modeling/paired-variance-reduction-and-tail-sensitive-metrics/paired-variance-reduction-and-tail-sensitive-metrics.md).

## References

- [1] William S. Cleveland and Robert McGill, "Graphical Perception: Theory, Experimentation, and Application to the Development of Graphical Methods," Journal of the American Statistical Association, Vol. 79, No. 387, pp. 531-554 (1984). [DOI: 10.1080/01621459.1984.10478080](https://doi.org/10.1080/01621459.1984.10478080)
- [2] Jeffrey Heer and Michael Bostock, "Crowdsourcing Graphical Perception: Using Mechanical Turk to Assess Visualization Design," Proceedings of ACM CHI, pp. 203-212 (2010). [DOI: 10.1145/1753326.1753357](https://doi.org/10.1145/1753326.1753357)
- [3] Edward R. Tufte, "The Visual Display of Quantitative Information," 2nd ed., Graphics Press (2001), Chapter 2 Graphical Integrity and Lie Factor equation. [edwardtufte.com](https://www.edwardtufte.com/book/the-visual-display-of-quantitative-information/)
- [4] Claus O. Wilke, "Fundamentals of Data Visualization," O'Reilly Media (2019), Chapters 4, 17, and 20 on color scales, proportional ink, and direct labeling. [clauswilke.com/dataviz](https://clauswilke.com/dataviz/)
