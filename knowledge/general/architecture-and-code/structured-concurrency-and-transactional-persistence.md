<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Structured Concurrency and Crash-Atomic Persistence Prevent Orphan Tasks and Torn State

TL;DR: Bounding asynchronous task lifetimes inside lexical `asyncio.TaskGroup` scopes, writing files via same-directory temporary files with `fsync` and `os.replace`, and using SQLite WAL `BEGIN IMMEDIATE` transactions with `BaseException`-safe rollback eliminate orphan background work, half-written files, and silent write deadlocks.

## Background and Motivation

Fire-and-forget `asyncio.create_task()` calls outlive the scope that spawned them: when an enclosing operation times out or raises an exception, background coroutines keep running, mutate shared state after shutdown, or leak subprocesses. Similarly, truncating and overwriting a JSON state file in place leaves a zero-byte or half-written file whenever a crash, `SIGKILL`, or disk-full error interrupts the write [3].

Structured concurrency [1, 2] and crash-consistent storage protocols [3, 4] replace ad-hoc cleanup with deterministic lifetime and durability invariants.

## Principles and Analysis

Three mechanisms guarantee clean failure behavior across crashes and cancellations:

1. Lexical task lifetimes: Under structured concurrency [1], child tasks spawned inside an `asyncio.TaskGroup` (Python 3.11+, PEP 654 [2]) cannot outlive the `async with` block. If any child raises an unhandled exception, sibling tasks are cancelled and awaited cleanly before control exits the block.
2. Atomic file replacement: POSIX `rename` (`os.replace` in Python) swaps directory entries atomically within the same filesystem [3]. Writing the full payload to a temporary file in the destination directory, flushing Python buffers, calling `os.fsync(fd)`, and then calling `os.replace(tmp_path, target_path)` guarantees readers observe either the complete previous version or the complete new version, never a torn prefix.
3. SQLite WAL and `BEGIN IMMEDIATE` transactions: In Write-Ahead Logging mode (`PRAGMA journal_mode=WAL`), readers do not block writers and writers do not block readers [4]. Starting write transactions with `BEGIN IMMEDIATE` acquires the write lock upfront (respecting `busy_timeout`), preventing the read-then-upgrade deadlock where SQLite throws `SQLITE_BUSY` immediately without waiting. Pairing transactions with idempotency keys makes retries safe after crashes [5].

## Method and Implementation

Use buffered high-level file writes with explicit flush and `os.fsync` (avoiding raw `os.write`, which can perform partial short writes), and roll back SQLite transactions on `BaseException` so `asyncio.CancelledError` and `KeyboardInterrupt` never leave an uncommitted write lock open:

```python
import os
import sqlite3
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path


def atomic_write_text(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


@contextmanager
def immediate_transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Cursor]:
    cur = conn.cursor()
    cur.execute("BEGIN IMMEDIATE")
    try:
        yield cur
    except BaseException:
        conn.rollback()
        raise
    else:
        conn.commit()
```

## Applicability and Boundaries

Apply `asyncio.TaskGroup`, atomic temp-file replacement, and SQLite WAL `BEGIN IMMEDIATE` to any local multi-worker orchestrator, checkpoint writer, or CLI state store.

Keep two filesystem boundaries in mind:

- Same-mount requirement: `os.replace` is atomic only when the temporary file lives in the same directory/filesystem as `target`; placing temporary files in `/tmp` fails with `EXDEV` across mounts.
- Network filesystems (NFS/SMB): SQLite WAL shared-memory locks (`-shm`) do not work reliably across multi-host NFS mounts; use single-host local storage or a client-server database when multiple machines write concurrently.

## Pitfalls and Troubleshooting

### Catching Only `Exception` Around Database Transactions

In Python 3.8+, `asyncio.CancelledError` and `KeyboardInterrupt` inherit from `BaseException`, not `Exception`. Catching only `except Exception` leaves a `BEGIN IMMEDIATE` transaction open after task cancellation, locking out subsequent writers on the connection. Always roll back on `BaseException`.

### Calling Raw `os.write` Without a Loop

`os.write(fd, data)` is allowed by POSIX to write fewer bytes than `len(data)` on large buffers or interrupted calls. Wrap the descriptor with `os.fdopen(fd, ...)` so Python's buffered I/O guarantees complete writes before `flush()` and `os.fsync()`.

### Running Deferred Read-Then-Write Transactions Under Contention

SQLite's default `BEGIN DEFERRED` starts as a read transaction and upgrades to a write lock on the first `INSERT`/`UPDATE`. When two connections attempt to upgrade simultaneously, SQLite immediately returns `SQLITE_BUSY` regardless of `busy_timeout` [4]. Always use `BEGIN IMMEDIATE` for write transactions.

## Related Work

- Pair crash-atomic persistence with single-owner storage modules in [single-owner-deep-modules](single-owner-deep-modules.md) and typed boundaries in [parse-at-boundary-and-protocol-contracts](parse-at-boundary-and-protocol-contracts.md).

## References

- [1] Nathaniel J. Smith, "Notes on structured concurrency, or: Go statement considered harmful" (2018), lexical task lifetime invariant. [vorpus.org/blog (Structured Concurrency)](https://vorpus.org/blog/notes-on-structured-concurrency-or-go-statement-considered-harmful/)
- [2] Irit Katriel, Yury Selivanov, and Guido van Rossum, "PEP 654: Exception Groups and except*," Python Enhancement Proposals (2021), foundation for `asyncio.TaskGroup`. [PEP 654](https://peps.python.org/pep-0654/); [Python asyncio.TaskGroup Documentation](https://docs.python.org/3/library/asyncio-task.html#task-groups)
- [3] Thanumalayan Sankaranarayana Pillai, Vijay Chidambaram, Ramnatthan Alagappan, Samer Al-Kiswany, Andrea C. Arpaci-Dusseau, and Remzi H. Arpaci-Dusseau, "All File Systems Are Not Created Equal: On the Complexity of Crafting Crash-Consistent Applications," Proceedings of USENIX OSDI, pp. 433-448 (2014). [USENIX OSDI 14 Paper](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai)
- [4] SQLite Official Documentation, "Write-Ahead Logging" and "Transaction BEGIN IMMEDIATE Behavior." [sqlite.org/wal.html](https://www.sqlite.org/wal.html); [sqlite.org/lang_transaction.html](https://www.sqlite.org/lang_transaction.html)
- [5] Pat Helland, "Idempotence Is Not a Medical Condition," ACM Queue, Vol. 10, No. 4, pp. 30-46 (2012). [DOI: 10.1145/2187836.2187842](https://doi.org/10.1145/2187836.2187842)
