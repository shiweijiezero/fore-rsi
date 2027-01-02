# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
# Adapted from Apache-2.0 live hot-reload and process-state guard mechanisms in
# sgl-project/sglang (examples/plugins/forward_hot_reload) and open-agent-infra/RSInfer.

"""AST-scoped incremental hot-rebinding engine, shared worker controller, and state guard."""

from __future__ import annotations

import ast
import contextlib
import enum
import functools
import hashlib
import importlib
import inspect
import os
import sys
import time
import traceback
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path
from types import CellType, CodeType, FunctionType, ModuleType
from typing import Any

__all__ = [
    "ColdRestartRequiredError",
    "HotRebindTransaction",
    "HotWorkerController",
    "ProcessStateGuard",
    "aggregate_rank_results",
    "capture_parameter_layout",
    "code_semantics_equal",
    "compile_incremental_diff",
    "device_empty_cache",
    "device_synchronize",
    "diff_python_modules",
]

_SKIPPED_CLS_ATTRS = frozenset(
    {
        "__dict__",
        "__weakref__",
        "__doc__",
        "__module__",
        "__annotations__",
        "__slots__",
        "__firstlineno__",
        "__static_attributes__",
    }
)
_IGNORED_DIRS = frozenset(
    {
        ".git",
        "__pycache__",
        "build",
        "dist",
        ".venv",
        ".mypy_cache",
        ".ruff_cache",
        "tests",
        "test",
        "benchmarks",
        "benchmark",
        "scripts",
        "examples",
        "docs",
    }
)


def _device_op(op: str, torch_mod: Any | None) -> None:
    mod = torch_mod if torch_mod is not None else sys.modules.get("torch")
    for name in ("cuda", "npu"):
        be = getattr(mod, name, None) if mod is not None else None
        if be is not None and callable(getattr(be, "is_available", None)) and be.is_available():
            getattr(be, op)()


def device_synchronize(torch_mod: Any | None = None) -> None:
    """Synchronize active CUDA/ROCm/MACA or Ascend NPU streams when available."""
    _device_op("synchronize", torch_mod)


def device_empty_cache(torch_mod: Any | None = None) -> None:
    """Release cached allocator blocks across CUDA/ROCm/MACA and Ascend NPU runtimes."""
    _device_op("empty_cache", torch_mod)


class ColdRestartRequiredError(RuntimeError):
    """Raised when an edit or state drift cannot be hot-rebound safely in place."""


class HotRebindTransaction:
    """Apply and optionally roll back AST-scoped code updates across loaded worker modules."""

    def __init__(
        self, *, alias_package_prefixes: tuple[str, ...] = ("sglang", "vllm", "vllm_ascend")
    ) -> None:
        self.alias_package_prefixes = _norm_prefixes(alias_package_prefixes)
        self._prefixes = self.alias_package_prefixes
        self.call_counts: dict[str, int] = {}
        self.tracked_callable_symbols: list[str] = []
        self.untracked_symbols: list[str] = []
        self.rebound_symbols: list[str] = []
        self.touched_classes: list[str] = []
        self.restorers: list[Callable[[], None]] = []

    def apply(
        self,
        modules: list[dict[str, str]],
        *,
        registry_guards: list[tuple[Any, str, dict[str, Any]]] | None = None,
        extra_package_prefixes: Iterable[str] = (),
    ) -> dict[str, Any]:
        """Compile and rebind changed definitions across `modules` atomically."""
        t0 = time.monotonic()
        importlib.invalidate_caches()
        env_raw = os.environ.get("SGLANG_EXTERNAL_MODEL_PACKAGE", "").replace(":", ",")
        env_pkgs = [p.strip() for p in env_raw.split(",") if p.strip()]
        roots = [str(e["module_name"]).split(".", 1)[0] for e in modules if e.get("module_name")]
        self._prefixes = _norm_prefixes(
            (*self.alias_package_prefixes, *extra_package_prefixes, *env_pkgs, *roots)
        )

        plan: list[tuple[ModuleType, CodeType]] = []
        for entry in modules:
            mod_name, new_src = str(entry["module_name"]), str(entry["new_source"])
            mod = sys.modules.get(mod_name)
            if mod is None:
                try:
                    mod = importlib.import_module(mod_name)
                except ImportError as exc:
                    raise ColdRestartRequiredError(
                        f"Module {mod_name!r} is not importable in live worker ({exc}); restart required."
                    ) from exc
            fp = getattr(mod, "__file__", mod_name) or mod_name
            orig = entry.get("original_source")
            code = (
                compile_incremental_diff(orig, new_src, fp)
                if orig is not None
                else compile(new_src, fp, "exec", dont_inherit=True)
            )
            plan.append((mod, code))

        reg_restorers = _guard_registries(registry_guards or [])
        try:
            for mod, code in plan:
                self._rebind_module(mod, code)
        except Exception:
            self.rollback()
            raise
        finally:
            for restore in reversed(reg_restorers):
                restore()

        return {
            "rebound_symbols": list(self.rebound_symbols),
            "tracked_callable_symbols": list(self.tracked_callable_symbols),
            "untracked_symbols": list(self.untracked_symbols),
            "touched_classes": list(self.touched_classes),
            "elapsed_seconds": round(time.monotonic() - t0, 4),
        }

    def rollback(self) -> None:
        """Restore every mutated symbol, class method, alias, and JIT cache in LIFO order."""
        while self.restorers:
            with contextlib.suppress(AttributeError, TypeError, RuntimeError):
                self.restorers.pop()()

    def reset_counts(self) -> None:
        for k in list(self.call_counts):
            self.call_counts[k] = 0

    def dead_symbols(self) -> list[str]:
        """Return tracked pure-Python callables with zero calls since apply or reset_counts."""
        return [s for s in self.tracked_callable_symbols if self.call_counts.get(s, 0) == 0]

    def _record(self, tag: str, *, tracked: bool) -> None:
        self.rebound_symbols.append(tag)
        (self.tracked_callable_symbols if tracked else self.untracked_symbols).append(tag)

    def _rebind_module(self, mod: ModuleType, code_obj: CodeType) -> None:
        mod_name, mod_short = mod.__name__, mod.__name__.rsplit(".", 1)[-1]
        old_dict, exec_ns = dict(mod.__dict__), dict(mod.__dict__)
        exec(code_obj, exec_ns)

        for name, new_val in exec_ns.items():
            if name.startswith("__") and name.endswith("__"):
                continue
            old_val = old_dict.get(name, inspect.Parameter.empty)
            if old_val is new_val:
                continue
            if inspect.isclass(old_val) and inspect.isclass(new_val):
                if not issubclass(old_val, enum.Enum):
                    self._rebind_class(mod_name, mod_short, name, old_val, new_val, exec_ns)
                continue
            if code_semantics_equal(old_val, new_val):
                continue

            if _is_foreign_import(new_val, mod_name, exec_ns):
                mod.__dict__[name] = new_val

                def _restore_import(
                    m: ModuleType = mod, k: str = name, prev: Any = old_val
                ) -> None:
                    if prev is inspect.Parameter.empty:
                        m.__dict__.pop(k, None)
                    else:
                        m.__dict__[k] = prev

                self.restorers.append(_restore_import)
                continue

            rebound = _rebind_callable(new_val, mod.__dict__, source_globals=exec_ns)
            tag = f"{mod_short}:{name}"
            bound, tracked = self._wrap_callable(rebound, tag)
            mod.__dict__[name] = bound
            self._record(tag, tracked=tracked)

            # Clear sibling DSL JIT caches when a JIT kernel OR module constant changes.
            clear_jit = (
                _is_dsl_jit(new_val) or _is_dsl_jit(old_val) or not inspect.isfunction(new_val)
            )
            if clear_jit:
                _clear_jit_caches(mod)

            def _restore(
                m: ModuleType = mod, k: str = name, prev: Any = old_val, cj: bool = clear_jit
            ) -> None:
                if prev is inspect.Parameter.empty:
                    m.__dict__.pop(k, None)
                else:
                    m.__dict__[k] = prev
                if cj:
                    _clear_jit_caches(m)

            self.restorers.append(_restore)
            if old_val is not inspect.Parameter.empty and (
                callable(old_val) or _is_dsl_jit(old_val)
            ):
                self._rebind_aliases(mod, name, old_val, bound)

    def _rebind_class(
        self,
        mod_name: str,
        mod_short: str,
        cls_name: str,
        old_cls: type[Any],
        new_cls: type[Any],
        source_globals: dict[str, Any],
    ) -> None:
        m_globals = sys.modules[mod_name].__dict__ if mod_name in sys.modules else None
        touched = False
        for attr, new_attr in new_cls.__dict__.items():
            if attr in _SKIPPED_CLS_ATTRS:
                continue
            had, prev = attr in old_cls.__dict__, old_cls.__dict__.get(attr)
            if prev is new_attr or _desc_equal(prev, new_attr):
                continue
            rebound = (
                _rebind_callable(
                    new_attr,
                    m_globals,
                    source_globals=source_globals,
                    old_cls=old_cls,
                    new_cls=new_cls,
                )
                if m_globals is not None
                else new_attr
            )
            tag = f"{mod_short}:{cls_name}.{attr}"
            wrapped, tracked = self._wrap_descriptor(rebound, tag)
            setattr(old_cls, attr, wrapped)
            self._record(tag, tracked=tracked)
            touched = True

            def _restore(
                c: type[Any] = old_cls, k: str = attr, ex: bool = had, p: Any = prev
            ) -> None:
                if ex:
                    setattr(c, k, p)
                elif hasattr(c, k):
                    delattr(c, k)

            self.restorers.append(_restore)
        if touched:
            self.touched_classes.append(f"{mod_name}.{cls_name}")

    def _rebind_aliases(self, origin: ModuleType, sym: str, old_val: Any, new_val: Any) -> None:
        for name, mod in list(sys.modules.items()):
            if mod is None or mod is origin:
                continue
            if not any(name == p or name.startswith(f"{p}.") for p in self._prefixes):
                continue
            md = getattr(mod, "__dict__", None)
            if isinstance(md, dict) and md.get(sym) is old_val:
                md[sym] = new_val
                if _is_dsl_jit(new_val):
                    _clear_jit_caches(mod)

                def _restore(
                    d: dict[str, Any] = md, m: ModuleType = mod, k: str = sym, p: Any = old_val
                ) -> None:
                    d[k] = p
                    if _is_dsl_jit(p):
                        _clear_jit_caches(m)

                self.restorers.append(_restore)

    def _wrap_descriptor(self, obj: Any, tag: str) -> tuple[Any, bool]:
        if isinstance(obj, (staticmethod, classmethod)):
            w, tracked = self._wrap_callable(obj.__func__, tag)
            return type(obj)(w), tracked
        return self._wrap_callable(obj, tag)

    def _wrap_callable(self, fn: Any, tag: str) -> tuple[Any, bool]:
        if not inspect.isfunction(fn):
            return fn, False
        self.call_counts[tag] = 0
        counts = self.call_counts

        @functools.wraps(fn)
        def _counted(*args: Any, **kwargs: Any) -> Any:
            counts[tag] = counts.get(tag, 0) + 1
            return fn(*args, **kwargs)

        return _counted, True


class HotWorkerController:
    """Shared worker-side hot-reload state machine used by both SGLang and vLLM hooks."""

    def __init__(self, *, alias_prefixes: tuple[str, ...]) -> None:
        self.alias_prefixes = alias_prefixes
        self.transactions: list[tuple[str, HotRebindTransaction, bool]] = []
        self.guard = ProcessStateGuard()

    def stats(self, extra: dict[str, Any] | None = None) -> dict[str, Any]:
        counts: dict[str, int] = {}
        dead, untracked = [], []
        for _, tx, _ in self.transactions:
            for s, c in tx.call_counts.items():
                counts[s] = counts.get(s, 0) + c
            dead.extend(tx.dead_symbols())
            untracked.extend(tx.untracked_symbols)
        out: dict[str, Any] = {
            "ok": self.guard.tainted_reason is None,
            "active_transactions": len(self.transactions),
            "call_counts": counts,
            "dead_symbols": sorted(set(dead)),
            "untracked_symbols": sorted(set(untracked)),
            "state_drift": self.guard.state_drift(),
            **(extra or {}),
        }
        if self.guard.tainted_reason:
            out["cold_restart_required"] = True
            out["tainted_reason"] = self.guard.tainted_reason
        return out

    def dispatch(
        self,
        payload: dict[str, Any],
        *,
        model: Any,
        recapture_fn: Callable[[], bool],
        registry_guards: list[tuple[Any, str, dict[str, Any]]] | None = None,
        extra_stats_fn: Callable[[], dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Handle `ping`, `stats`, `reset_counts`, `commit`, `rollback`, and `hot_code`."""
        action = str(payload.get("action", "ping"))
        extra = lambda: extra_stats_fn() if extra_stats_fn else {}  # noqa: E731
        try:
            if action in ("ping", "stats"):
                return self.stats(extra())
            if action == "reset_counts":
                for _, tx, _ in self.transactions:
                    tx.reset_counts()
                return self.stats(extra())
            if action == "commit":
                self.guard.commit_reference(model)
                self.transactions.clear()
                return {"ok": True, "committed": True, "active_transactions": 0}
            if action == "rollback":
                tx_id = str(payload["tx_id"]) if payload.get("tx_id") else None
                return self._rollback(
                    model, recapture_fn, extra, all_tx=bool(payload.get("all")), tx_id=tx_id
                )
            if action == "hot_code":
                return self._apply_code(payload, model, recapture_fn, registry_guards or [], extra)
            return {"ok": False, "error": f"Unknown hot action {action!r}"}
        except ColdRestartRequiredError as exc:
            out: dict[str, Any] = {
                "ok": False,
                "cold_restart_required": True,
                "error": str(exc),
            }
            if self.guard.tainted_reason:
                out["tainted_reason"] = self.guard.tainted_reason
            return out
        except Exception as exc:
            return {
                "ok": False,
                "error": f"{type(exc).__name__}: {exc}",
                "traceback": traceback.format_exc(),
            }

    def _apply_code(
        self,
        payload: dict[str, Any],
        model: Any,
        recapture_fn: Callable[[], bool],
        guards: list[tuple[Any, str, dict[str, Any]]],
        extra_fn: Callable[[], dict[str, Any]],
    ) -> dict[str, Any]:
        if self.guard.tainted_reason:
            raise ColdRestartRequiredError(self.guard.tainted_reason)
        if not self.transactions:
            self.guard.ensure_reference(model)
        tx_id = str(payload.get("tx_id") or f"tx-{time.time_ns()}")
        extra_p = tuple(
            str(p).strip() for p in (payload.get("extra_package_prefixes") or ()) if str(p).strip()
        )
        tx = HotRebindTransaction(alias_package_prefixes=self.alias_prefixes)
        summary = tx.apply(
            list(payload.get("modules") or []),
            registry_guards=guards,
            extra_package_prefixes=extra_p,
        )
        recap = False
        recapture_entered = False
        try:
            self.guard.verify_parameter_layout(model)
            if bool(payload.get("recapture_graphs", True)) and summary["rebound_symbols"]:
                recapture_entered = True
                recap = recapture_fn()
                self.guard.verify_parameter_layout(model)
            self.guard.verify_process_state()
        except Exception as exc:
            tx.rollback()
            if recapture_entered:
                try:
                    recapture_fn()
                except Exception as restore_exc:
                    reason = (
                        f"Graph recapture failed ({type(exc).__name__}: {exc}) and baseline "
                        f"graph restoration failed ({type(restore_exc).__name__}: {restore_exc}); "
                        "cold restart required."
                    )
                    self.guard.tainted_reason = reason
                    raise ColdRestartRequiredError(reason) from exc
            if isinstance(exc, ColdRestartRequiredError):
                self.guard.tainted_reason = str(exc)
            raise
        self.transactions.append((tx_id, tx, recap))
        return {
            "ok": True,
            "tx_id": tx_id,
            **summary,
            "graph_recaptured": recap,
            **self.stats(extra_fn()),
        }

    def _rollback(
        self,
        model: Any,
        recapture_fn: Callable[[], bool],
        extra_fn: Callable[[], dict[str, Any]],
        *,
        all_tx: bool,
        tx_id: str | None = None,
    ) -> dict[str, Any]:
        if not self.transactions:
            self.guard.verify_parameter_layout(model)
            self.guard.verify_process_state()
            return {
                "ok": True,
                "rolled_back": 0,
                "graph_recaptured": False,
                "active_transactions": 0,
            }
        need_recap, count = False, 0
        if tx_id is not None:
            if self.transactions[-1][0] == tx_id:
                _, tx, dirtied = self.transactions.pop()
                tx.rollback()
                need_recap, count = dirtied, 1
        else:
            while self.transactions:
                _, tx, dirtied = self.transactions.pop()
                tx.rollback()
                need_recap, count = need_recap or dirtied, count + 1
                if not all_tx:
                    break
        recap = recapture_fn() if need_recap else False
        try:
            self.guard.verify_parameter_layout(model)
            if not self.transactions:
                self.guard.verify_process_state()
        except ColdRestartRequiredError as exc:
            self.guard.tainted_reason = str(exc)
            raise
        return {
            "ok": True,
            "rolled_back": count,
            "graph_recaptured": recap,
            "active_transactions": len(self.transactions),
            **extra_fn(),
        }


def compile_incremental_diff(original_source: str, new_source: str, filename: str) -> CodeType:
    """Compile only changed top-level definitions without re-running unchanged module setup."""
    before, after = (
        ast.parse(original_source, filename=filename),
        ast.parse(new_source, filename=filename),
    )
    old_groups: dict[tuple[Any, ...], list[tuple[ast.stmt, str]]] = {}
    for n in before.body:
        old_groups.setdefault(_node_id(n), []).append((n, ast.dump(n, include_attributes=False)))
    new_groups: dict[tuple[Any, ...], list[str]] = {}
    for n in after.body:
        new_groups.setdefault(_node_id(n), []).append(ast.dump(n, include_attributes=False))
    for key, orig_entries in old_groups.items():
        if key not in new_groups and not all(
            _is_benign_header(orig_n) for orig_n, _ in orig_entries
        ):
            raise ColdRestartRequiredError(
                f"Deleted top-level symbol in {filename} requires restart."
            )
    unchanged_keys = {
        key
        for key, new_dumps in new_groups.items()
        if key in old_groups and [dump for _, dump in old_groups[key]] == new_dumps
    }
    allowed = (
        ast.FunctionDef,
        ast.AsyncFunctionDef,
        ast.ClassDef,
        ast.Import,
        ast.ImportFrom,
        ast.Assign,
        ast.AnnAssign,
    )
    changed: list[ast.stmt] = []
    for node in after.body:
        if isinstance(node, ast.ImportFrom) and node.module == "__future__":
            changed.append(node)
            continue
        if _node_id(node) in unchanged_keys:
            continue
        if not (isinstance(node, allowed) or _is_benign_header(node)):
            raise ColdRestartRequiredError(
                f"Modified top-level statement in {filename} requires restart."
            )
        changed.append(node)
    diff_mod = ast.Module(body=changed, type_ignores=[])
    ast.fix_missing_locations(diff_mod)
    return compile(diff_mod, filename, "exec", dont_inherit=True)


def code_semantics_equal(fn_a: Any, fn_b: Any) -> bool:
    """Compare raw Python functions without unwrapping decorators."""
    if not (inspect.isfunction(fn_a) and inspect.isfunction(fn_b)):
        return False
    for fn in (fn_a, fn_b):
        if fn.__code__.co_freevars and fn.__code__.co_freevars != ("__class__",):
            return False
    return (
        _code_sig(fn_a.__code__) == _code_sig(fn_b.__code__)
        and fn_a.__defaults__ == fn_b.__defaults__
        and fn_a.__kwdefaults__ == fn_b.__kwdefaults__
    )


def diff_python_modules(
    base_dir: Path | Sequence[Path],
    candidate_dir: Path | Sequence[Path],
    *,
    subdirs: Sequence[str] = (),
) -> list[dict[str, str]]:
    """Diff `.py` source files across `(base_dir, candidate_dir)` roots, skipping tests/scripts."""
    bases = [base_dir] if isinstance(base_dir, Path) else list(base_dir)
    cands = [candidate_dir] if isinstance(candidate_dir, Path) else list(candidate_dir)
    if len(bases) != len(cands):
        raise ValueError("base_dir and candidate_dir counts must match.")
    clean_sd = tuple(s.strip("/") for s in subdirs if s.strip("/"))
    modules, seen = [], set()
    for b_root, c_root in zip(bases, cands, strict=True):
        b_res, c_res = b_root.resolve(), c_root.resolve()
        b_files, c_files = _list_py(b_res, clean_sd), _list_py(c_res, clean_sd)
        for rel in sorted(set(b_files) - set(c_files)):
            raise ColdRestartRequiredError(f"Deleted Python file {rel} requires a worker restart.")
        for rel, c_fp in sorted(c_files.items()):
            b_fp = b_files.get(rel)
            if b_fp is not None:
                cs, bs = c_fp.stat(), b_fp.stat()
                if (cs.st_dev, cs.st_ino) == (bs.st_dev, bs.st_ino):
                    continue
                if cs.st_size == bs.st_size and c_fp.read_bytes() == b_fp.read_bytes():
                    continue
            mod_name = _infer_mod_name(c_res, rel)
            if mod_name in seen:
                raise ValueError(f"Duplicate modified module {mod_name!r}.")
            seen.add(mod_name)
            item = {"module_name": mod_name, "new_source": c_fp.read_text(encoding="utf-8")}
            if b_fp is not None:
                item["original_source"] = b_fp.read_text(encoding="utf-8")
            modules.append(item)
    return modules


def aggregate_rank_results(
    ranks: list[dict[str, Any]],
    *,
    extra_ok: bool,
    action: str,
    rollback_fn: Callable[[str], dict[str, Any]],
    rank_key: str,
    tx_id: str = "",
) -> dict[str, Any]:
    """Aggregate per-rank results and auto-rollback partial failures by `tx_id`."""
    all_ok = bool(extra_ok and ranks and all(bool(r.get("ok")) for r in ranks))
    any_ok = any(bool(r.get("ok")) for r in ranks)
    counts: dict[str, int] = {}
    dead, untracked = set(), set()
    drift_flags, drift_paths = set(), set()
    for r in ranks:
        for sym, cnt in (r.get("call_counts") or {}).items():
            counts[sym] = max(counts.get(sym, 0), int(cnt))
        dead.update(r.get("dead_symbols") or ())
        untracked.update(r.get("untracked_symbols") or ())
        sd = r.get("state_drift")
        if isinstance(sd, dict):
            drift_flags.update(sd.get("flags") or ())
            drift_paths.update(sd.get("path") or ())
    out: dict[str, Any] = {
        "ok": all_ok,
        "call_counts": counts,
        "dead_symbols": sorted(s for s in dead if counts.get(s, 0) == 0),
        "untracked_symbols": sorted(untracked),
        "state_drift": {"flags": sorted(drift_flags), "path": sorted(drift_paths)},
        rank_key: ranks,
    }
    if any(r.get("cold_restart_required") for r in ranks):
        out["cold_restart_required"] = True
    if not all_ok and any_ok and action in ("hot_code", "hot_policy"):
        rb = rollback_fn(tx_id)
        rb_ranks = rb.get(rank_key) if isinstance(rb.get(rank_key), list) else []
        tx_depths = {
            r.get("active_transactions")
            for r in rb_ranks
            if isinstance(r, dict) and "active_transactions" in r
        }
        consistent = (
            bool(rb.get("ok")) and len(tx_depths) <= 1 and not out.get("cold_restart_required")
        )
        out["partial_failure"] = True
        out["auto_rolled_back"] = consistent
        if not consistent:
            out["cluster_inconsistent_restart_required"] = True
            out["cold_restart_required"] = True
    return out


def capture_parameter_layout(
    model: Any,
) -> tuple[tuple[str, int, tuple[int, ...], tuple[int, ...], str], ...]:
    """Snapshot `(name, data_ptr, shape, stride, dtype)` across `model.named_parameters()`."""
    if model is None or not hasattr(model, "named_parameters"):
        return ()
    return tuple(
        (str(n), int(p.data_ptr()), tuple(p.shape), tuple(p.stride()), str(p.dtype))
        for n, p in model.named_parameters()
    )


class ProcessStateGuard:
    """Guard resident worker `torch` flags, `sys.path`, and model parameter layout."""

    def __init__(self, torch_module: Any | None = None) -> None:
        self._torch_override = torch_module
        self._ref_state: dict[str, Any] | None = None
        self._ref_layout: tuple[Any, ...] | None = None
        self.tainted_reason: str | None = None

    def snapshot_process_state(self) -> dict[str, Any]:
        t = self._torch_override if self._torch_override is not None else sys.modules.get("torch")
        flags: dict[str, Any] = {}
        if t is not None:
            be = getattr(t, "backends", None)
            mm, cudnn = (
                getattr(getattr(be, "cuda", None), "matmul", None),
                getattr(be, "cudnn", None),
            )
            cuda, npu = getattr(t, "cuda", None), getattr(t, "npu", None)
            for name, fn in (
                ("default_dtype", lambda: str(t.get_default_dtype())),
                ("matmul_precision", t.get_float32_matmul_precision),
                ("tf32_matmul", lambda: bool(mm.allow_tf32)),
                ("tf32_cudnn", lambda: bool(cudnn.allow_tf32)),
                ("cudnn_deterministic", lambda: bool(cudnn.deterministic)),
                (
                    "deterministic_algorithms",
                    lambda: bool(t.are_deterministic_algorithms_enabled()),
                ),
                ("grad_enabled", lambda: bool(t.is_grad_enabled())),
                ("inference_mode", lambda: bool(t.is_inference_mode_enabled())),
                (
                    "cuda_stream",
                    lambda: (
                        int(cuda.current_stream().cuda_stream)
                        if cuda and cuda.is_available()
                        else None
                    ),
                ),
                (
                    "npu_stream",
                    lambda: (
                        int(npu.current_stream().npu_stream) if npu and npu.is_available() else None
                    ),
                ),
            ):
                try:
                    flags[name] = fn()
                except Exception as exc:
                    flags[name] = f"unavailable:{type(exc).__name__}"
        return {
            "flags": flags,
            "path": hashlib.sha256(
                "\0".join(sys.path).encode("utf-8", errors="replace")
            ).hexdigest()[:12],
        }

    def ensure_reference(self, model: Any = None) -> None:
        if self._ref_state is None:
            self._ref_state = self.snapshot_process_state()
        if self._ref_layout is None and model is not None:
            self._ref_layout = capture_parameter_layout(model)

    def commit_reference(self, model: Any = None) -> None:
        self.verify_parameter_layout(model)
        self.verify_process_state()
        self._ref_state = self.snapshot_process_state()

    def state_drift(self) -> dict[str, list[str]]:
        if self._ref_state is None:
            return {"flags": [], "path": []}
        b, a = self._ref_state, self.snapshot_process_state()
        fl = [
            f"{k}: {b['flags'].get(k)!r} -> {a['flags'].get(k)!r}"
            for k in sorted(set(b["flags"]) | set(a["flags"]))
            if b["flags"].get(k) != a["flags"].get(k)
        ]
        return {"flags": fl, "path": (["sys.path modified"] if b["path"] != a["path"] else [])}

    def verify_parameter_layout(self, model: Any) -> None:
        if (
            model is not None
            and self._ref_layout is not None
            and capture_parameter_layout(model) != self._ref_layout
        ):
            raise ColdRestartRequiredError("Model parameter layout mutated; cold restart required.")

    def verify_process_state(self) -> None:
        moved = self.state_drift()
        fatal = moved["flags"] + moved["path"]
        if fatal:
            raise ColdRestartRequiredError(
                f"Worker process state drifted ({'; '.join(fatal)}); cold restart required."
            )


def _node_id(n: ast.stmt) -> tuple[Any, ...]:
    if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        return ("def", n.name)
    if isinstance(n, ast.Assign):
        return ("assign", tuple(ast.dump(t, include_attributes=False) for t in n.targets))
    if isinstance(n, ast.AnnAssign):
        return ("assign", (ast.dump(n.target, include_attributes=False),))
    return ("stmt", ast.dump(n, include_attributes=False))


def _is_benign_header(n: ast.stmt) -> bool:
    if isinstance(n, (ast.Import, ast.ImportFrom, ast.Pass)) or (
        isinstance(n, ast.Expr) and isinstance(n.value, ast.Constant)
    ):
        return True
    if isinstance(n, (ast.Try, ast.If)):
        nested = (
            list(n.body)
            + list(n.orelse)
            + (
                [s for h in n.handlers for s in h.body] + list(n.finalbody)
                if isinstance(n, ast.Try)
                else []
            )
        )
        return all(
            isinstance(s, (ast.Import, ast.ImportFrom, ast.Assign, ast.AnnAssign, ast.Pass))
            for s in nested
        )
    return False


def _desc_equal(a: Any, b: Any) -> bool:
    return (
        code_semantics_equal(a.__func__, b.__func__)
        if isinstance(a, (staticmethod, classmethod)) and type(a) is type(b)
        else code_semantics_equal(a, b)
    )


def _code_sig(c: CodeType) -> tuple[Any, ...]:
    def _norm(v: Any) -> Any:
        return (
            _code_sig(v)
            if isinstance(v, CodeType)
            else (tuple(_norm(x) for x in v) if isinstance(v, tuple) else v)
        )

    return (
        c.co_code,
        c.co_names,
        c.co_varnames,
        c.co_freevars,
        c.co_cellvars,
        c.co_argcount,
        c.co_posonlyargcount,
        c.co_kwonlyargcount,
        c.co_flags,
        tuple(_norm(x) for x in c.co_consts),
    )


def _is_dsl_jit(obj: Any) -> bool:
    return (hasattr(obj, "cache") and hasattr(obj, "run")) or hasattr(obj, "_kernel_cache")


def _clear_jit_caches(mod: ModuleType) -> None:
    for v in list(mod.__dict__.values()):
        if _is_dsl_jit(v):
            for attr in ("cache", "device_caches", "_kernel_cache"):
                if isinstance(cache := getattr(v, attr, None), dict):
                    cache.clear()


def _guard_registries(guards: list[tuple[Any, str, dict[str, Any]]]) -> list[Callable[[], None]]:
    restorers: list[Callable[[], None]] = []
    for cls, attr, reg in guards:
        if (raw := cls.__dict__.get(attr)) is None:
            continue
        orig = getattr(cls, attr)
        setattr(
            cls,
            attr,
            staticmethod(lambda name, o=orig, r=reg: (lambda s: s) if name in r else o(name)),
        )
        restorers.append(lambda c=cls, a=attr, d=raw: setattr(c, a, d))
    return restorers


def _norm_prefixes(prefixes: Iterable[str]) -> tuple[str, ...]:
    return tuple(
        dict.fromkeys(str(p).strip().strip(".") for p in prefixes if str(p).strip().strip("."))
    )


def _uses_source_globals(
    obj: Any, source_globals: dict[str, Any], _seen: set[int] | None = None
) -> bool:
    seen = _seen if _seen is not None else set()
    if id(obj) in seen:
        return False
    seen.add(id(obj))
    if inspect.isfunction(obj):
        if obj.__globals__ is source_globals:
            return True
        if obj.__closure__:
            for cell in obj.__closure__:
                try:
                    val = cell.cell_contents
                except ValueError:
                    continue
                if _uses_source_globals(val, source_globals, seen):
                    return True
        wrapped = obj.__dict__.get("__wrapped__")
        return wrapped is not None and _uses_source_globals(wrapped, source_globals, seen)
    if isinstance(obj, (staticmethod, classmethod)):
        return _uses_source_globals(obj.__func__, source_globals, seen)
    if isinstance(obj, property):
        return any(
            fn is not None and _uses_source_globals(fn, source_globals, seen)
            for fn in (obj.fget, obj.fset, obj.fdel)
        )
    if _is_dsl_jit(obj) and inspect.isfunction(getattr(obj, "fn", None)):
        return _uses_source_globals(obj.fn, source_globals, seen)
    wrapped = getattr(obj, "__wrapped__", None)
    return wrapped is not None and _uses_source_globals(wrapped, source_globals, seen)


def _is_foreign_import(val: Any, mod_name: str, source_globals: dict[str, Any]) -> bool:
    """Return True if `val` was imported from another module rather than defined in `mod_name`."""
    if isinstance(val, ModuleType) or inspect.isbuiltin(val):
        return True
    if inspect.isclass(val):
        return getattr(val, "__module__", None) != mod_name
    if _uses_source_globals(val, source_globals):
        return False
    if inspect.isfunction(val) or inspect.ismethod(val):
        return True
    if callable(val) and not _is_dsl_jit(val):
        return getattr(val, "__module__", mod_name) != mod_name
    return False


def _rebind_callable(
    obj: Any,
    target_globals: dict[str, Any],
    *,
    source_globals: dict[str, Any],
    old_cls: type[Any] | None = None,
    new_cls: type[Any] | None = None,
    _seen: dict[int, Any] | None = None,
) -> Any:
    """Rebind only `source_globals`-owned functions and recursively update closures / `__class__`."""
    seen = _seen if _seen is not None else {}
    if id(obj) in seen:
        return seen[id(obj)]
    if inspect.isfunction(obj):
        closure, changed = obj.__closure__, False
        if obj.__closure__:
            cells: list[CellType] = []
            for fv, cell in zip(obj.__code__.co_freevars, obj.__closure__, strict=True):
                try:
                    val = cell.cell_contents
                except ValueError:
                    cells.append(cell)
                    continue
                if old_cls is not None and (
                    fv == "__class__" or (new_cls is not None and val is new_cls)
                ):
                    cells.append(CellType(old_cls))
                    changed = True
                elif (
                    inspect.isfunction(val)
                    or isinstance(val, (staticmethod, classmethod, property))
                    or _is_dsl_jit(val)
                    or type(val).__name__ == "_lru_cache_wrapper"
                ):
                    inner = _rebind_callable(
                        val,
                        target_globals,
                        source_globals=source_globals,
                        old_cls=old_cls,
                        new_cls=new_cls,
                        _seen=seen,
                    )
                    cells.append(CellType(inner) if inner is not val else cell)
                    changed = changed or (inner is not val)
                else:
                    cells.append(cell)
            closure = tuple(cells)
        rebind_globals = obj.__globals__ is source_globals
        orig_wrapped = obj.__dict__.get("__wrapped__")
        rebound_wrapped = (
            _rebind_callable(
                orig_wrapped,
                target_globals,
                source_globals=source_globals,
                old_cls=old_cls,
                new_cls=new_cls,
                _seen=seen,
            )
            if orig_wrapped is not None
            else None
        )
        wrapped_changed = rebound_wrapped is not orig_wrapped
        if not rebind_globals and not changed and not wrapped_changed:
            seen[id(obj)] = obj
            return obj
        fn = FunctionType(
            obj.__code__,
            target_globals if rebind_globals else obj.__globals__,
            name=obj.__name__,
            argdefs=obj.__defaults__,
            closure=closure,
        )
        fn.__kwdefaults__ = obj.__kwdefaults__
        fn.__annotations__ = dict(getattr(obj, "__annotations__", {}))
        fn.__doc__, fn.__qualname__, fn.__module__ = obj.__doc__, obj.__qualname__, obj.__module__
        fn.__dict__.update(obj.__dict__)
        if wrapped_changed:
            fn.__dict__["__wrapped__"] = rebound_wrapped
        seen[id(obj)] = fn
        return fn
    if type(obj).__name__ == "_lru_cache_wrapper" and inspect.isfunction(
        getattr(obj, "__wrapped__", None)
    ):
        inner = _rebind_callable(
            obj.__wrapped__,
            target_globals,
            source_globals=source_globals,
            old_cls=old_cls,
            new_cls=new_cls,
            _seen=seen,
        )
        if inner is obj.__wrapped__:
            return obj
        rebuilt = functools.lru_cache(maxsize=obj.cache_info().maxsize)(inner)
        seen[id(obj)] = rebuilt
        return rebuilt
    if isinstance(obj, (staticmethod, classmethod)):
        return type(obj)(
            _rebind_callable(
                obj.__func__,
                target_globals,
                source_globals=source_globals,
                old_cls=old_cls,
                new_cls=new_cls,
                _seen=seen,
            )
        )
    if isinstance(obj, property):
        return property(
            _rebind_callable(
                obj.fget,
                target_globals,
                source_globals=source_globals,
                old_cls=old_cls,
                new_cls=new_cls,
                _seen=seen,
            )
            if obj.fget
            else None,
            _rebind_callable(
                obj.fset,
                target_globals,
                source_globals=source_globals,
                old_cls=old_cls,
                new_cls=new_cls,
                _seen=seen,
            )
            if obj.fset
            else None,
            _rebind_callable(
                obj.fdel,
                target_globals,
                source_globals=source_globals,
                old_cls=old_cls,
                new_cls=new_cls,
                _seen=seen,
            )
            if obj.fdel
            else None,
            obj.__doc__,
        )
    if _is_dsl_jit(obj) and inspect.isfunction(getattr(obj, "fn", None)):
        obj.fn = _rebind_callable(
            obj.fn,
            target_globals,
            source_globals=source_globals,
            old_cls=old_cls,
            new_cls=new_cls,
            _seen=seen,
        )
    return obj


def _list_py(root: Path, subdirs: tuple[str, ...]) -> dict[str, Path]:
    found: dict[str, Path] = {}
    for dp, dns, fns in os.walk(root):
        dns[:] = [d for d in dns if d not in _IGNORED_DIRS and not d.endswith(".egg-info")]
        rel_dir = Path(dp).relative_to(root)
        for fn in fns:
            if fn.endswith(".py"):
                rel = (rel_dir / fn).as_posix()
                if not subdirs or any(rel == s or rel.startswith(f"{s}/") for s in subdirs):
                    found[rel] = Path(dp) / fn
    return found


def _infer_mod_name(root: Path, rel_posix: str) -> str:
    parts = [s for s in rel_posix.split("/") if s and s != "."]
    if (root / "__init__.py").is_file():
        chain, cur = [], root
        while (cur / "__init__.py").is_file():
            chain.append(cur.name)
            if cur.parent == cur:
                break
            cur = cur.parent
        parts = [*reversed(chain), *parts]
    else:
        low = [s.lower() for s in parts[:-1]]
        if "pythonpath" in low:
            parts = parts[max(i for i, s in enumerate(low) if s == "pythonpath") + 1 :]
        elif len(parts) > 1 and parts[0] in ("python", "src"):
            parts = parts[1:]
    if parts[-1] == "__init__.py":
        return ".".join(parts[:-1]) if len(parts) > 1 else root.name
    parts[-1] = parts[-1][:-3]
    return ".".join(parts)
