<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Given-New Topic-Stress Cohesion and Direct Verbs Eliminate Machine-Template Prose

TL;DR: Placing familiar context in each sentence's opening topic position, landing new information at its closing stress position, and pairing concrete actors with ordinary verbs makes technical prose fast to scan without stripping technical precision.

## Background and Motivation

Technical drafts frequently fail readers even when every fact is accurate: long nominalized openings hide who performs the action, bold-lead bullet walls give every clause identical visual weight, and padded filler ("serves as", "leverages", "ensuring seamless integration") makes documentation sound like marketing copy rather than an engineer explaining a mechanism [1, 3, 4].

Gopen and Swan [1] and Williams and Bizup [2] showed that sentence clarity follows predictable structural expectations rather than simplistic word-length limits.

## Principles and Analysis

Four structural habits turn dense drafts into natural technical prose:

1. Given-to-New topic-stress chaining [1]: Readers look to the start of a sentence (topic position) for familiar context linking back to the previous sentence, and to the end of the sentence (stress position) for the new point they must remember. Linking each sentence's opening to the prior sentence's stress creates effortless flow without mechanical transitions like "Furthermore" or "Additionally".
2. Concrete actors and ordinary verbs [2]: Put the real actor ("you", "the scheduler", "the compiler") in the subject slot paired with a plain verb ("runs", "checks", "deletes", "writes"). Replace abstract nominalizations ("the execution of validation is performed by") with direct action ("the validator checks").
3. Stop when the fact lands [3, 4]: Cut trailing `-ing` commentary (", thereby enhancing robustness"), fake contrasts ("not X, but Y"), empty intensifiers ("crucial", "seamless", "pivotal"), and pressure filler ("simply", "just", "obviously").
4. Clean visual hierarchy without bold walls: Rely on clear headings, short paragraphs, compact tables, and code blocks instead of sprinkling double-asterisk bold leads across every bullet.

## Method and Implementation

Read every technical section aloud before finalizing:

1. Check subject-verb distance: if fifteen words separate the subject from its main verb, split the sentence or move the qualifying clause to the end.
2. Replace synonym rotation with consistent anchored terms: pick one exact name for each subsystem or directory on first mention and reuse it everywhere.
3. Keep sentences crisp (generally 15 to 35 words) while preserving complete causal explanations; never compress active mechanisms into telegraphic fragments that hide why an edge case happens.

## Experimental Setup

Gopen and Swan [1] tested topic-stress structural revisions on biomedical, legal, and physical-science manuscripts with domain readers. Williams and Bizup [2] synthesized reader-comprehension experiments into actionable revision rules, and Wikipedia's editorial audit (`WP:AISIGNS` [4]) catalogued recurring inflated LLM prose patterns.

## Results

Restructuring technical paragraphs around Given-New flow and concrete subjects improves reader comprehension and recall substantially without deleting technical rigor or causal detail [1, 2].

## Applicability and Boundaries

Apply Given-New cohesion and direct active prose across READMEs, API docs, design proposals, knowledge cards, and system prompts.

Do not distort mathematical definitions, legal compliance clauses, or formal specifications just to force casual phrasing; precision always outranks informality when exact terminology is required.

## Pitfalls and Troubleshooting

### Confusing Conciseness With Telegraphic Compression

Deleting causal connectors and boundary conditions to shrink word count forces readers to guess why a rule exists. Remove empty filler and repetition, not explanation.

### Rotating Synonyms for One Concrete Concept

Calling the same object "the pool", "the lineage store", "the ledger", and "the candidate registry" within three paragraphs makes readers wonder whether four separate components exist. Anchor one concrete name and stick to it.

## Related Work

- Pair sentence craft with single-job page architecture in [diataxis-page-jobs-and-mental-models](diataxis-page-jobs-and-mental-models.md).
- Pair prose discipline with truthful figures in [honest-quantitative-figures-and-executable-docs](honest-quantitative-figures-and-executable-docs.md).

## References

- [1] George D. Gopen and Judith A. Swan, "The Science of Scientific Writing," American Scientist, Vol. 78, No. 6, pp. 550-558 (1990). [American Scientist Reprint](https://www.americanscientist.org/blog/the-long-view/the-science-of-scientific-writing)
- [2] Joseph M. Williams and Joseph Bizup, "Style: Lessons in Clarity and Grace," 12th ed., Pearson (2016), Lessons 3-6 on Actions, Characters, Cohesion, and Emphasis. [Pearson Catalog](https://www.pearson.com/en-us/subject-catalog/p/style-lessons-in-clarity-and-grace/P200000006834)
- [3] Paul Graham, "Write Simply" (March 2021), essay on plain spoken technical prose. [paulgraham.com/simply.html](https://paulgraham.com/simply.html)
- [4] Wikipedia Contributors, "Wikipedia:Signs of AI writing" (`WP:AISIGNS`), empirical taxonomy of overrepresented LLM lexical and syntactic patterns. [en.wikipedia.org/wiki/Wikipedia:Signs_of_AI_writing](https://en.wikipedia.org/wiki/Wikipedia:Signs_of_AI_writing)
