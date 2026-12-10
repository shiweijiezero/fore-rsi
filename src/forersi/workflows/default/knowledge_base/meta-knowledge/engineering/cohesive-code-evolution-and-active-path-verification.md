<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Keep Multi-Generation Code Cohesive, Verify Active Execution, and Explain Changes in Plain Words

As parallel branches stack improvements across generations, treat codebase clarity, active-path verification, and human-readable explanations as first-class deliverables alongside raw metric numbers. Read complete owning modules and untouched callers before editing, refactor overlapping logic by subtraction rather than piling on wrappers or silent fallbacks, confirm the new code path actually executes before full runs, and explain every proposal and result in plain language that a reader without specialist background can follow immediately.

## Motivation

Two recurring habits quietly stall multi-hour exploration trees. First, agents read only a small diff hunk, add another flag, parallel dictionary, or outer wrapper around a parent branch's code, and guard uncertain edits with `try/except` blocks that fall back silently to the old path. Over several generations, the owning module turns into tangled spaghetti—or worse, a type or shape mismatch in an untouched caller triggers the silent fallback so the benchmark spends twenty minutes re-measuring the old code at a `0%` hit rate.

Second, node titles, summaries, and `record.md` openings collapse into dense chains of acronyms and internal parameter names. Human collaborators reviewing the run cannot tell what was actually slow, what changed, or why it helped without reverse-engineering source diffs line by line.

## Principles and Judgment

1. Read complete responsibility units before editing. Inspect `git log` and parent `record.md` rationale, the entire target module, and all untouched upstream producers and downstream consumers (data types, wrapper objects, memory layout, and cross-request reset paths).
2. Refactor by subtraction across generations. Whenever a new change overlaps prior branch edits or tempts a second parallel state map, collapse the lifecycle into one clean control flow in its true owning module and delete superseded branches and temporary scratch scripts. Never swallow invariant errors with silent `try/except` fallbacks.
3. Prove active execution before spending full evaluation compute. A fast check must confirm not only that the process exits cleanly, but that the new code path actually fired (`hit_count > 0`, `fallback_count == 0`) with expected outputs on realistic inputs.
4. Separate plain-language explanation from low-level technical detail. Open every title, summary, proposal, and knowledge entry in everyday words stating what is currently limiting performance or quality, what the change does, and why it helps—explaining domain terms briefly on first mention and placing exact function names, flags, and parameter tables in the technical section below.

## Practice

1. Before coding on a child branch, run `git status` and `git diff` against `#0` and the parent checkout, read the full target files and their callers, and remove dead flags, unused helpers, or scratch files left from intermediate debugging.
2. Add a temporary or lightweight counter check during pre-evaluation verification to confirm the modified branch triggers on real caller inputs and produces matching outputs, removing diagnostic noise before final promotion.
3. Whenever a full run underperforms its pre-run quantitative expectation, check active-path hit counts and stage breakdowns first rather than guessing new thresholds blindly.
4. Structure `description`, `analysis_summary`, and the opening paragraph of `record.md` around three plain sentences—problem, change, and verified effect—before listing symbol-level design notes.

## Boundaries and Exceptions

Do not refactor unrelated subsystems outside the active bottleneck scope just for style, and do not strip genuine historical platform, numerical, or boundary guards without checking `git log` to see what failure they prevented. Concise plain language never means omitting exact numbers or file paths; keep the top summary accessible to non-specialists and the technical body exact for engineers.

## Examples and References

On a multi-generation systems branch where a fast path checked `adapter is None` while the untouched caller always passed a default no-op adapter function, local unit tests using `None` passed while full benchmarks ran at a `0%` fast-path hit rate; inspecting the real caller and checking a one-line hit counter exposed the mismatch in ten seconds. Likewise, rewriting a proposal summary from an acronym chain into "Draft token generation previously scored all 248k vocabulary words every step; restricting draft scoring to the most common token prefix cuts memory reads per step by half while keeping target verification exact" lets any reader grasp the idea at a glance.
