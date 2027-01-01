<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Architecture And Code
- [Boundary Parsing and Structural Protocols Eliminate Defensive Interior Checks](parse-at-boundary-and-protocol-contracts.md): Validating and converting raw external data into frozen, strictly typed domain records at module boundaries removes redundant `isinstance` checks, key lookups, and silent fallback guesses throughout core logic, while Python `Protocol` interfaces break circular imports without abstract base-class hierarchies.
- [Real-Data Probes and Active-Path Verification Outperform Mock-Heavy Suites](real-data-probes-and-active-path-verification.md): Exercising real storage engines, real schemas, and real command entry points on realistic inputs catches integration and contract drift that mock-heavy unit tests and source-regex checks pass silently.
- [Single-Owner Deep Modules Eliminate Parallel-State Drift and Pass-Through Glue](single-owner-deep-modules.md): Giving each piece of mutable state one owning module with a narrow public surface, private `_name` internals, and explicit `__all__` exports prevents parallel-dictionary drift, eliminates one-line forwarding wrappers, and lowers defect density during refactoring.
- [Structured Concurrency and Crash-Atomic Persistence Prevent Orphan Tasks and Torn State](structured-concurrency-and-transactional-persistence.md): Bounding asynchronous task lifetimes inside lexical `asyncio.TaskGroup` scopes, writing files via same-directory temporary files with `fsync` and `os.replace`, and using SQLite WAL `BEGIN IMMEDIATE` transactions with `BaseException`-safe rollback eliminate orphan background work, half-written files, and silent write deadlocks.
