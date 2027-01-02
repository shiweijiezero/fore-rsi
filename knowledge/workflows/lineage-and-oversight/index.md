<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Lineage And Oversight
- [Exploration Lineage, Blind Verification, and Watchdog Governance](exploration-lineage-blind-verification-and-watchdog-governance.md): Separating candidate exploration (`Explorer` running a 3-step `EXPLORE <-> REFLECT + BLIND_CHECK` loop), shared hardware/infra stewardship (`ResourceManager` over `runtime/resources/`, versioned `runtime/infra/`, and `runtime/profiling/`), zero-history cross-family verification (`Checker`), and Level-0 circuit-breaking (`Watchdog`) around one SQLite lineage store and isolated Git worktrees prevents self-grading drift, preserves reusable stepping stones, and stops runaway waste without micromanaging code.
