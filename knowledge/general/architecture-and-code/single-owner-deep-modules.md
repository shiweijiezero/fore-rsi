<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Single-Owner Deep Modules Eliminate Parallel-State Drift and Pass-Through Glue

TL;DR: Giving each piece of mutable state one owning module with a narrow public surface, private `_name` internals, and explicit `__all__` exports prevents parallel-dictionary drift, eliminates one-line forwarding wrappers, and lowers defect density during refactoring.

## Background and Motivation

Software complexity accumulates when one logical entity is split across parallel mutable dictionaries (`status_by_id`, `owner_by_id`, `expires_by_id`), thin one-line forwarding layers, and external callers that mutate internal storage fields directly. Every state transition then requires coordinated updates across multiple call sites, and missing one site leaves silent inconsistency.

Parnas [1] showed that decomposing modules around hidden design decisions rather than execution flowcharts isolates change, while Ousterhout [2] formalized module depth as delivering substantial functionality behind a small, stable interface. Empirical defect studies by Nagappan and Ball [4] and D'Ambros et al. [5] confirm that scattered multi-file churn strongly predicts post-release defects.

## Principles and Analysis

Three structural rules keep modules deep and cohesive:

1. Single source of truth per state domain: Store all coupled attributes of an entity in one record or transactional table owned by a single module [6]. Derive views or summaries from that source instead of maintaining parallel shadow maps that can drift out of sync.
2. Hide representation behind narrow verbs: Expose high-level domain operations (`acquire_lease`, `renew_lease`, `release_lease`) rather than raw setters (`set_status`, `get_internal_dict`). Follow PEP 8 [3] by prefixing module-private helpers and storage internals with a leading underscore (`_name`) and declaring explicit `__all__` exports.
3. Eliminate pass-through glue: A function or class that merely forwards identical arguments to another layer adds cognitive overhead without hiding any design decision [2]. Collapse pass-through wrappers and migrate callers directly to the single owning module.

## Method and Implementation

Design every subsystem top-down:

1. Put the public data structures and primary entry functions at the top of the module, backed by focused `_private` helpers below.
2. Keep every cross-module mutation inside the owning module's public methods so invariants (such as lease expiration, lock ordering, or atomic file replacement) are enforced in exactly one place.
3. When refactoring a tangled subsystem, audit all callers with `rg`, delete obsolete shims in the same change instead of leaving compatibility aliases behind, and verify that no outside module imports `_private` symbols.

## Applicability and Boundaries

Apply single-owner deep modules to stateful services, schedulers, persistence stores, runtime registries, and protocol handlers.

Do not force unrelated domains into one giant god-module just to reduce file count: a module is deep when its interface is much simpler than its internal mechanism, not when it bundles five independent responsibilities into one 2,000-line file.

## Pitfalls and Troubleshooting

### Cross-Module Storage Surgery

Letting a UI controller or worker directly edit another subsystem's JSON file or SQLite table bypasses locking, validation, and cache invalidation. Route every write through one owning mutation function.

### Shallow Helper Explosion

Splitting a 40-line cohesive algorithm into eight single-caller 5-line helpers forces readers to bounce across definitions without reducing complexity. Extract a helper only when it represents a reusable concept or isolates a genuinely independent sub-problem.

### Leaving Dual Aliases After Refactors

Keeping both old and new field names or wrapper functions after migrating callers doubles the surface area that later bugs can hide in. Migrate every caller in one cut and remove the legacy alias.

## Related Work

- Pair deep module ownership with strict boundary parsing in [parse-at-boundary-and-protocol-contracts](parse-at-boundary-and-protocol-contracts.md).
- Pair single-owner state with transactional persistence in [structured-concurrency-and-transactional-persistence](structured-concurrency-and-transactional-persistence.md) and history-aware cleanup in [primary-source-triangulation-and-git-archaeology](../research-and-learning/primary-source-triangulation-and-git-archaeology.md).

## References

- [1] David L. Parnas, "On the Criteria To Be Used in Decomposing Systems into Modules," Communications of the ACM, Vol. 15, No. 12, pp. 1053-1058 (1972). [DOI: 10.1145/361598.361623](https://doi.org/10.1145/361598.361623)
- [2] John Ousterhout, "A Philosophy of Software Design," 2nd ed., Yaknyam Press (2021), Chapter 4 Modules Should Be Deep and Chapter 7 Different Layer, Different Abstraction. [web.stanford.edu/~ouster/cgi-bin/book.php](https://web.stanford.edu/~ouster/cgi-bin/book.php)
- [3] Guido van Rossum, Barry Warsaw, and Alyssa Coghlan, "PEP 8: Style Guide for Python Code," Naming Conventions (`_single_leading_underscore` and `__all__`). [PEP 8](https://peps.python.org/pep-0008/#descriptive-naming-styles)
- [4] Nachiappan Nagappan and Thomas Ball, "Use of Relative Code Churn Measures to Predict System Defect Density," Proceedings of ACM/IEEE ICSE, pp. 284-292 (2005). [DOI: 10.1145/1062455.1062514](https://doi.org/10.1145/1062455.1062514)
- [5] Marco D'Ambros, Michele Lanza, and Romain Robbes, "Evaluating Defect Prediction Approaches: A Benchmark and an Extensive Comparison," Empirical Software Engineering, Vol. 17, No. 4-5, pp. 531-577 (2012). [DOI: 10.1007/s10664-011-9173-9](https://doi.org/10.1007/s10664-011-9173-9)
- [6] Frederick P. Brooks Jr., "The Mythical Man-Month: Essays on Software Engineering," Addison-Wesley (1975), Chapter 9 Representation Is the Essence of Programming. [DOI: 10.1145/800027.808439](https://doi.org/10.1145/800027.808439)
