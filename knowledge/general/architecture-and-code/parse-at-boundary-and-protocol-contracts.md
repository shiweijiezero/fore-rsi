<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Boundary Parsing and Structural Protocols Eliminate Defensive Interior Checks

TL;DR: Validating and converting raw external data into frozen, strictly typed domain records at module boundaries removes redundant `isinstance` checks, key lookups, and silent fallback guesses throughout core logic, while Python `Protocol` interfaces break circular imports without abstract base-class hierarchies.

## Background and Motivation

Passing raw dictionaries, optional bags, or stringly-typed payloads deep into application modules forces every downstream function to re-check missing keys, coerce ambiguous types, or invent defaults. That defensive clutter spreads schema assumptions across dozens of files and lets malformed inputs fail far from the boundary where they entered.

Empirical analyses of production distributed systems by Yuan et al. [3] show that a large share of catastrophic outages arise from unhandled or poorly structured boundary error handling rather than complex algorithmic bugs. Parsing once at the entry boundary turns invalid states into unrepresentable types [1].

## Principles and Analysis

Two complementary principles govern clean module boundaries:

1. Parse, do not validate: A boolean validator inspects a raw dictionary and discards the proof, forcing later callers to re-check the same preconditions [1]. A parser transforms untrusted input (`dict[str, object]`, JSON, CLI flags, environment strings) into a closed, immutable domain type whose construction guarantees every invariant (finite positive bounds, non-empty identifiers, closed `Literal` or `StrEnum` variants).
2. Depend on structural protocols, not concrete siblings: When module A needs two methods from module B while B imports types from A, introducing a small `typing.Protocol` (PEP 544 [2]) lets each module declare only the behavioral contract it consumes. Callers satisfy the protocol structurally without inheriting from a shared base class or triggering runtime import cycles.

## Method and Implementation

Enforce strict parsing at ingress using frozen dataclasses or Pydantic v2 models with `ConfigDict(strict=True, extra="forbid")` [4], explicitly rejecting `NaN`, `Inf`, and unknown fields so typos fail immediately instead of being silently ignored:

```python
import math
from typing import Literal, Protocol
from pydantic import BaseModel, ConfigDict, Field, field_validator


class LeaseRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)
    worker_id: str = Field(min_length=1)
    mode: Literal["read", "write"]
    timeout_seconds: float = Field(gt=0.0)

    @field_validator("timeout_seconds")
    @classmethod
    def _must_be_finite(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("timeout_seconds must be finite")
        return value


class LeaseStore(Protocol):
    def acquire(self, request: LeaseRequest) -> str: ...
```

Inside the functional core [5], functions accept `LeaseRequest` and `LeaseStore` directly without defensive `.get(...)` chains or broad `except Exception` blocks.

## Applicability and Boundaries

Apply strict boundary parsing to every external ingress surface: HTTP/RPC handlers, CLI arguments, JSON/TOML configs, database rows, and cross-process IPC messages.

Avoid adding strict conversion layers between private helper functions inside the same module that already exchange validated domain objects. On tight inner numerical loops, parse batch metadata and tensor shapes once at the entry point rather than allocating validated wrappers per element.

## Pitfalls and Troubleshooting

### Permitting Non-Finite Floats Under Numeric Bounds

In Python and IEEE 754 floating point, `float("nan") > 0.0` evaluates to `False`, while `float("inf") > 0.0` evaluates to `True`. Always pair `gt=0.0` with an explicit `math.isfinite(value)` check so `Inf` never silently turns a bounded timeout into an infinite wait.

### Silent Coercion With Permissive Validators

Default non-strict validators coerce `"123"` to `123` or ignore misspelled optional keys (`extra="ignore"`), turning configuration typos into silent default behavior. Set `extra="forbid"` on user-facing and IPC schemas so unrecognized keys fail loudly at startup.

### Broad `Protocol` Interfaces That Mirror Concrete Classes

Declaring a `Protocol` with twenty methods couples consumers to an entire subsystem. Keep protocols narrow (one to four methods owned by the consumer) so independent implementations and lightweight test fakes remain trivial.

## Related Work

- Pair boundary parsing with single-owner deep modules in [single-owner-deep-modules](single-owner-deep-modules.md).
- Combine typed boundaries with crash-atomic persistence in [structured-concurrency-and-transactional-persistence](structured-concurrency-and-transactional-persistence.md).

## References

- [1] Alexis King, "Parse, don't validate" (2019), type-driven boundary design essay. [lexi-lambda.github.io/blog/2019/11/05/parse-don-t-validate](https://lexi-lambda.github.io/blog/2019/11/05/parse-don-t-validate/)
- [2] Ivan Levkivskyi, Jukka Lehtosalo, and Łukasz Langa, "PEP 544: Protocols: Structural subtyping (static duck typing)," Python Enhancement Proposals (2017). [PEP 544](https://peps.python.org/pep-0544/)
- [3] Ding Yuan, Yu Luo, Xin Zhuang, Guilherme Renna Rodrigues, Xu Zhao, Yongle Zhang, Pranay U. Jain, and Michael Stumm, "Simple Testing Can Prevent Most Critical Failures: An Analysis of Production Failures in Distributed Data-Intensive Systems," Proceedings of USENIX OSDI, pp. 249-265 (2014). [USENIX OSDI 14 Paper](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/yuan)
- [4] Pydantic V2 Strict Mode and Unknown-Field Rejection Documentation (`ConfigDict(strict=True, extra="forbid")`). [Pydantic V2 Strict Mode](https://docs.pydantic.dev/latest/concepts/strict_mode/)
- [5] Gary Bernhardt, "Boundaries," Strange Loop Conference (2012), functional core and imperative shell architecture. [Destroy All Software: Boundaries](https://www.destroyallsoftware.com/talks/boundaries)
