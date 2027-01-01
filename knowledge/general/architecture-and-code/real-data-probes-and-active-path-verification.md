<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Real-Data Probes and Active-Path Verification Outperform Mock-Heavy Suites

TL;DR: Exercising real storage engines, real schemas, and real command entry points on realistic inputs catches integration and contract drift that mock-heavy unit tests and source-regex checks pass silently.

## Background and Motivation

Test suites built around `unittest.mock.MagicMock`, two-row synthetic fixtures, or source-text regex assertions frequently report 100% pass rates while the real application fails immediately on column renames, SQL constraint violations, serialization mismatches, or concurrency races.

Empirical studies of large open-source codebases by Spadini et al. [2] and industrial testing practice at Google [1, 4] document that heavy internal mocking tightly couples tests to private call sequences, raises maintenance churn during refactoring, and masks real boundary regressions.

## Principles and Analysis

Martin Fowler [3] and Google's test-double guidelines [1, 4] distinguish state verification on real collaborators from interaction verification on mocks:

- A mock asserts that internal method `foo()` was called with fixed arguments; if `foo()` changes behavior or its underlying database schema drifts, the mock keeps passing while production breaks.
- A real-collaborator active-path check executes the actual production boundary (such as a real temporary SQLite WAL database, real JSON parser, or real CLI subprocess) and verifies observable post-conditions and persisted artifacts.
- Test doubles should be restricted to truly external, non-deterministic, or paid network boundaries, using faithful in-memory fakes verified against the same contract rather than permissive stubs.

## Method and Implementation

When verifying a change or diagnosing a bug, run a fast active-path verification loop against real boundaries:

1. Construct minimal real fixtures (temporary directory, real SQLite schema initialized by production DDL, real config file) rather than patching internal methods with `MagicMock`.
2. Drive the actual public entry point through both the nominal success path and at least one real failure path (malformed input, duplicate key, timeout, or partial crash recovery).
3. Assert on persisted state, exit codes, and output schemas, then delete ephemeral scratch probes once the permanent end-to-end check covers the path.

## Applicability and Boundaries

Use real-data active-path checks for storage layers, CLI pipelines, serialization boundaries, workflow state machines, and compiler/kernel numerical verification.

Reserve lightweight fakes strictly for third-party billed APIs, hardware unavailable in CI, or non-deterministic clock/network faults where running the live external dependency is impossible or unsafe.

## Pitfalls and Troubleshooting

### Testing Source Text Instead of Runtime Behavior

Assertions that open `.py` or `.md` files and grep for a function name or keyword break on harmless refactors while missing runtime import errors, wrong call arguments, and dead branches. Execute the real code path instead.

### Over-Mocking Internal Collaborators

Mocking three helper layers inside the same package turns every internal cleanup into a wall of broken mock expectations, incentivizing engineers to keep bad abstractions alive. Test through the single public interface of the owning module.

### Treating Passing Smoke Tests as Complete Verification

A smoke test that checks only exit code 0 on an empty input proves syntax rather than correctness. Include representative data volume, edge values, and state transitions that mirror real production traffic.

## Related Work

- Pair active-path verification with deep single-owner module boundaries in [single-owner-deep-modules](single-owner-deep-modules.md).
- Pair verification design with boundary parsing in [parse-at-boundary-and-protocol-contracts](parse-at-boundary-and-protocol-contracts.md) and leakage-free data splits in [leakage-free-split-first-validation-pipelines](../validation-and-modeling/leakage-free-split-first-validation-pipelines.md).

## References

- [1] Titus Winters, Tom Manshreck, and Hyrum Wright, "Software Engineering at Google," O'Reilly Media (2020), Chapter 12 Unit Testing and Chapter 13 Test Doubles. [abseil.io/resources/swe-book](https://abseil.io/resources/swe-book/html/toc.html)
- [2] Davide Spadini, Maurício Aniche, Magiel Bruntink, and Alberto Bacchelli, "To Mock or Not To Mock? An Empirical Study on Mocking Practices," Proceedings of IEEE/ACM MSR, pp. 402-412 (2018). [DOI: 10.1145/3196398.3196409](https://doi.org/10.1145/3196398.3196409)
- [3] Martin Fowler, "Mocks Aren't Stubs" (2007), classical state verification versus mockist interaction testing. [martinfowler.com/articles/mocksArentStubs.html](https://martinfowler.com/articles/mocksArentStubs.html)
- [4] Andrew Trenk, "Testing on the Toilet: Know Your Test Doubles," Google Testing Blog (2013). [testing.googleblog.com (Know Your Test Doubles)](https://testing.googleblog.com/2013/07/testing-on-toilet-know-your-test-doubles.html)
