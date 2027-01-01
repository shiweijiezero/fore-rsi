<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Single-Job Diátaxis Pages and Upfront Mental Models Enable Rapid Comprehension

TL;DR: Giving each documentation page one Diátaxis job (tutorial, how-to, reference, or explanation) and opening complex subsystems with a short mental model before commands or tables lets readers locate answers in seconds without wading through mixed modes.

## Background and Motivation

Technical pages often combine newcomer installation walks, operational recipes, architectural history, and exhaustive CLI flag tables in one long file. Readers arriving from search with a single goal waste minutes filtering out three irrelevant modes, and maintainers end up duplicating the same flags and defaults across five pages that quickly drift out of sync.

The Diátaxis framework [1], Sweller's cognitive load theory [2], and Carroll's minimalist instruction [3] show that separating learning, task execution, reference lookup, and conceptual explanation cuts extraneous cognitive load dramatically.

## Principles and Analysis

1. Assign one Diátaxis quadrant per page [1]:
    - Tutorial: Guides a newcomer through one concrete, reproducible first success from start to finish.
    - How-to guide: Gives an experienced user direct steps to solve a specific operational goal.
    - Technical reference: Provides an accurate, terse lookup dictionary of flags, schemas, defaults, and exit codes.
    - Explanation: Clarifies design rationale, ownership boundaries, and trade-offs.
2. Stage mental models before syntax [2, 4]: Before presenting a 50-line configuration file or a ten-row API table, open with two to four plain sentences (or a compact three-line ASCII flow) naming who owns what and how data moves. Once the reader holds the structural shelves, individual parameters slot into place immediately.
3. Match the reader's decision order: State the condition or goal first ("In a running session, press Ctrl+B then q to detach"), introduce each command by what it achieves, and show expected output immediately after.

## Method and Implementation

When authoring or reorganizing documentation:

1. Write a one-sentence page contract at the top stating what the reader can do on the page and linking sibling quadrants for everything else.
2. Let prose and structured blocks divide labor: prose carries causality, ownership, and lifetimes, while tables and short commented code blocks carry multi-symbol syntax and flags.
3. Keep each fact in one owning reference page and link to it instead of copying parameter tables across guides.

## Applicability and Boundaries

Apply Diátaxis separation and upfront mental models to software READMEs, CLI manuals, SDK guides, and domain knowledge bases.

Small single-command tools (under ~150 lines of documentation total) can keep quickstart, examples, and a compact flag table on one page, provided headings clearly separate sections so readers can jump directly to what they need.

## Pitfalls and Troubleshooting

### Packing Symbol Dumps Into Prose Paragraphs

Listing twelve method names and file paths inside one parenthetical prose sentence forces readers to parse gray inline-code walls instead of scanning. Summarize the concept in one plain sentence and move three or more related symbols into a small table or commented code block.

### Appending Changelog Caveats Onto Existing Bullets

Tacking long parenthetical exceptions onto old bullets turns clear instructions into unreadably dense prose. Rewrite the affected paragraph subtractively from scratch so it reflects current behavior cleanly.

## Related Work

- Pair page structure with clear sentence flow in [topic-stress-flow-and-plain-human-prose](topic-stress-flow-and-plain-human-prose.md).
- Pair documentation architecture with perceptual chart honesty and executable snippet checks in [honest-quantitative-figures-and-executable-docs](honest-quantitative-figures-and-executable-docs.md).

## References

- [1] Daniele Procida, "Diátaxis Documentation Framework" (Tutorials, How-To Guides, Technical Reference, and Explanation quadrants). [diataxis.fr](https://diataxis.fr/)
- [2] John Sweller, "Cognitive Load During Problem Solving: Effects on Learning," Cognitive Science, Vol. 12, No. 2, pp. 257-285 (1988). [DOI: 10.1207/s15516709cog1202_4](https://doi.org/10.1207/s15516709cog1202_4)
- [3] John M. Carroll, "The Nurnberg Funnel: Designing Minimalist Instruction for Practical Computer Skill," MIT Press (1990). [MIT Press (ISBN 9780262531528)](https://mitpress.mit.edu/9780262531528/the-nurnberg-funnel/)
- [4] Bartosz Ciechanowski, interactive technical monographs staging physical mental models before symbolic equations. [ciechanow.ski](https://ciechanow.ski/)
