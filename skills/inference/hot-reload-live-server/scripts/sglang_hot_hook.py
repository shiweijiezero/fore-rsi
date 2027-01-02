# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
# Adapted from Apache-2.0 live hot-reload and Custom AllReduce recapture guards in
# sgl-project/sglang and open-agent-infra/RSInfer.

"""All-rank SGLang hot-rebinding hook (`sitecustomize.py`) and CLI client."""

from __future__ import annotations

import argparse
import contextlib
import functools
import importlib.abc
import importlib.machinery
import json
import os
import shutil
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from typing import Any

_SCRIPT_DIR = Path(__file__).resolve().parent
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))

from ast_hot_rebind import (
    ColdRestartRequiredError,
    HotRebindTransaction,
    HotWorkerController,
    aggregate_rank_results,
    device_empty_cache,
    device_synchronize,
    diff_python_modules,
)

__all__ = [
    "LazySchedulerHookFinder",
    "install_sglang_worker_hook",
    "main",
    "recapture_sglang_graphs",
]

_CONTROL_KEY = "__forersi_hot_cmd__"
_CUSTOM_AR_ENV = "SGLANG_HOT_HOOK_REGISTERED_CUSTOM_AR"
_PREFILL_GRAPH_ENABLED_ATTR = "_forersi_had_prefill_cuda_graph"
_PREFILL_GRAPH_FALLBACK: dict[int, bool] = {}
_CTRL = HotWorkerController(alias_prefixes=("sglang",))
_SPEC_ATTRS = (
    "aux_graph_runner",
    "cuda_graph_runner",
    "decode_cuda_graph_runner",
    "prefill_cuda_graph_runner",
    "cuda_graph_runner_for_draft_extend",
    "draft_extend_cuda_graph_runner",
    "verify_cuda_graph_runner",
)


class LazySchedulerHookFinder(importlib.abc.MetaPathFinder):
    """Intercept `sglang.srt.managers.scheduler` post-import without early accelerator init."""

    TARGET_MODULE = "sglang.srt.managers.scheduler"

    def __init__(self) -> None:
        self._active = False

    def find_spec(self, fullname: str, path: Any, target: ModuleType | None = None) -> Any:
        if fullname != self.TARGET_MODULE or self._active:
            return None
        self._active = True
        try:
            spec = importlib.machinery.PathFinder.find_spec(fullname, path)
        finally:
            self._active = False
        if spec is None or spec.loader is None:
            return spec
        orig = spec.loader

        class _Loader(importlib.abc.Loader):
            def create_module(self, ms: importlib.machinery.ModuleSpec) -> ModuleType | None:
                return orig.create_module(ms) if hasattr(orig, "create_module") else None

            def exec_module(self, mod: ModuleType) -> None:
                orig.exec_module(mod)
                _patch_scheduler(mod)

        spec.loader = _Loader()
        return spec


def install_sglang_worker_hook() -> None:
    """Register `LazySchedulerHookFinder` when `FORERSI_SGLANG_HOT_HOOK=1`."""
    if os.environ.get("FORERSI_SGLANG_HOT_HOOK", "0").strip() != "1":
        return
    loaded = sys.modules.get(LazySchedulerHookFinder.TARGET_MODULE)
    if loaded is not None:
        _patch_scheduler(loaded)
    elif not any(isinstance(f, LazySchedulerHookFinder) for f in sys.meta_path):
        sys.meta_path.insert(0, LazySchedulerHookFinder())


def _patch_scheduler(module: ModuleType) -> None:
    cls = getattr(module, "Scheduler", None)
    if cls is None or getattr(cls, "_forersi_hot_patched", False):
        return
    orig = cls.set_internal_state

    @functools.wraps(orig)
    def _wrapped(self: Any, recv_req: Any) -> Any:
        s_args = getattr(recv_req, "server_args", None)
        if isinstance(s_args, dict) and _CONTROL_KEY in s_args:
            return _exec_worker_cmd(self, recv_req, Path(str(s_args[_CONTROL_KEY])))
        return orig(self, recv_req)

    cls.set_internal_state = _wrapped
    cls._forersi_hot_patched = True


def _write_rank_status(status_dir: Path, dp: int, pp: int, tp: int, data: dict[str, Any]) -> None:
    status_dir.mkdir(parents=True, exist_ok=True)
    tmp = status_dir / f".dp{dp}_pp{pp}_tp{tp}.{os.getpid()}.tmp"
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, status_dir / f"dp{dp}_pp{pp}_tp{tp}.json")


def _exec_worker_cmd(scheduler: Any, recv_req: Any, cmd_file: Path) -> Any:
    dp = int(getattr(scheduler, "dp_rank", 0) or 0)
    pp = int(getattr(scheduler, "pp_rank", 0) or 0)
    tp = int(getattr(scheduler, "tp_rank", 0) or 0)
    payload = json.loads(cmd_file.read_text(encoding="utf-8"))
    mr = getattr(getattr(scheduler, "tp_worker", None), "model_runner", None)
    if payload.get("action") == "hot_policy":
        res = _apply_policy(scheduler, mr, payload)
    else:
        res = _CTRL.dispatch(
            payload,
            model=getattr(mr, "model", None),
            recapture_fn=lambda: recapture_sglang_graphs(mr, scheduler),
            extra_stats_fn=lambda: {"captured_graphs": _summarize_graphs(mr, scheduler)},
        )
    res["dp_rank"], res["pp_rank"], res["tp_rank"] = dp, pp, tp
    if payload.get("status_dir"):
        with contextlib.suppress(OSError):
            _write_rank_status(Path(str(payload["status_dir"])), dp, pp, tp, res)

    from sglang.srt.managers.io_struct import SetInternalStateReqOutput

    ok = bool(res.get("ok"))
    for kw in ({"updated": ok, "server_args": res}, {"updated": ok}):
        try:
            return SetInternalStateReqOutput(**kw)
        except TypeError:
            continue
    return SetInternalStateReqOutput(updated=ok)


def _apply_policy(scheduler: Any, mr: Any, payload: dict[str, Any]) -> dict[str, Any]:
    tx = HotRebindTransaction()
    recapture_entered = False
    try:
        if _CTRL.guard.tainted_reason:
            raise ColdRestartRequiredError(_CTRL.guard.tainted_reason)
        if not _CTRL.transactions:
            _CTRL.guard.ensure_reference(getattr(mr, "model", None))
        applied: list[str] = []
        for k, v in dict(payload.get("updates") or {}).items():
            for tgt in (scheduler, getattr(scheduler, "server_args", None)):
                if tgt is not None and hasattr(tgt, k):
                    prev = getattr(tgt, k)
                    setattr(tgt, k, v)
                    tx.restorers.append(lambda o=tgt, key=k, val=prev: setattr(o, key, val))
                    applied.append(k)
        recap = False
        if payload.get("recapture_graphs") and mr is not None:
            recapture_entered = True
            recap = bool(recapture_sglang_graphs(mr, scheduler))
        tx_id = str(payload.get("tx_id") or f"tx-{time.time_ns()}")
        _CTRL.guard.verify_process_state()
        _CTRL.transactions.append((tx_id, tx, recap))
        return {
            "ok": True,
            "tx_id": tx_id,
            "active_transactions": len(_CTRL.transactions),
            "applied_keys": sorted(set(applied)),
            "graph_recaptured": recap,
            "captured_graphs": _summarize_graphs(mr, scheduler),
        }
    except Exception as exc:
        tx.rollback()
        if recapture_entered:
            try:
                recapture_sglang_graphs(mr, scheduler)
            except Exception as restore_exc:
                reason = (
                    f"Graph recapture failed ({type(exc).__name__}: {exc}) and baseline "
                    f"graph restoration failed ({type(restore_exc).__name__}: {restore_exc}); "
                    "cold restart required."
                )
                _CTRL.guard.tainted_reason = reason
                return {
                    "ok": False,
                    "cold_restart_required": True,
                    "tainted_reason": reason,
                    "error": reason,
                }
        if isinstance(exc, ColdRestartRequiredError):
            _CTRL.guard.tainted_reason = str(exc)
            return {
                "ok": False,
                "cold_restart_required": True,
                "tainted_reason": _CTRL.guard.tainted_reason,
                "error": str(exc),
            }
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}


def _resolve_had_prefill(model_runner: Any, had_prefill_now: bool) -> bool:
    """Remember whether prefill CUDA graphs were initially active so retries never skip recapture."""
    cached = getattr(model_runner, _PREFILL_GRAPH_ENABLED_ATTR, None)
    if isinstance(cached, bool):
        had_prefill = cached or had_prefill_now
        if had_prefill_now and not cached:
            with contextlib.suppress(AttributeError, TypeError):
                setattr(model_runner, _PREFILL_GRAPH_ENABLED_ATTR, True)
        return had_prefill
    if (fb := _PREFILL_GRAPH_FALLBACK.get(id(model_runner))) is not None:
        had_prefill = fb or had_prefill_now
        if had_prefill_now and not fb:
            _PREFILL_GRAPH_FALLBACK[id(model_runner)] = True
        return had_prefill
    try:
        setattr(model_runner, _PREFILL_GRAPH_ENABLED_ATTR, had_prefill_now)
    except (AttributeError, TypeError):
        _PREFILL_GRAPH_FALLBACK[id(model_runner)] = had_prefill_now
    return had_prefill_now


def recapture_sglang_graphs(model_runner: Any, scheduler: Any) -> bool:
    """Release and recapture target + speculative SGLang device graphs with Custom AllReduce guard."""
    if model_runner is None:
        return False
    import gc

    import torch

    draft = getattr(scheduler, "draft_worker", None)
    eager = getattr(model_runner, "eager_runner", None)
    prefill = getattr(model_runner, "prefill_cuda_graph_runner", None)
    had_prefill = _resolve_had_prefill(model_runner, prefill is not None and prefill is not eager)

    with _guard_custom_ar(model_runner, scheduler):
        if (
            draft is None
            and not had_prefill
            and callable(getattr(model_runner, "recapture_decode_cuda_graph", None))
        ):
            with torch.no_grad():
                model_runner.recapture_decode_cuda_graph()
            return True
        for holder in _spec_holders(draft):
            he = getattr(holder, "eager_runner", None)
            for attr in _SPEC_ATTRS:
                if (old := getattr(holder, attr, None)) is not None and old is not he:
                    _cleanup_runner(old, he)
                    setattr(holder, attr, None)
        for attr, reset_v in (
            ("prefill_cuda_graph_runner", eager if had_prefill else None),
            ("decode_cuda_graph_runner", None),
            ("cuda_graph_runner", None),
        ):
            if (cur := getattr(model_runner, attr, None)) is not None and cur is not eager:
                device_synchronize(torch)
                _cleanup_runner(cur, eager)
                device_synchronize(torch)
                for m_name in (
                    "sglang.srt.model_executor.runner",
                    "sglang.srt.model_executor.runner.base_cuda_graph_runner",
                    "sglang.srt.model_executor.cuda_graph_runner",
                ):
                    if callable(
                        reset_pool := getattr(
                            sys.modules.get(m_name), "set_global_graph_memory_pool", None
                        )
                    ):
                        reset_pool(None)
                        break
                setattr(model_runner, attr, reset_v)
        gc.collect()
        device_empty_cache(torch)
        with torch.no_grad():
            if had_prefill and callable(getattr(model_runner, "init_prefill_cuda_graph", None)):
                model_runner.init_prefill_cuda_graph()
            for fn_name in ("init_decode_cuda_graph", "init_cuda_graphs"):
                if callable(fn := getattr(model_runner, fn_name, None)):
                    fn()
                    break
            if draft is not None:
                for fn_name in ("init_cuda_graphs", "init_device_graphs", "_capture_cuda_graphs"):
                    if callable(fn := getattr(draft, fn_name, None)):
                        fn()
                        break
    return True


def _spec_holders(draft: Any) -> list[Any]:
    if draft is None:
        return []
    inner = getattr(draft, "_draft_worker", None) or getattr(draft, "draft_worker", None) or draft
    dmr = (
        getattr(draft, "draft_model_runner", None)
        or getattr(draft, "draft_runner", None)
        or getattr(inner, "model_runner", None)
    )
    seen, out = set(), []
    for o in (draft, inner, dmr):
        if o is not None and id(o) not in seen:
            seen.add(id(o))
            out.append(o)
    return out


def _cleanup_runner(runner: Any, eager: Any) -> None:
    if runner is None or runner is eager:
        return
    be = getattr(runner, "backend", None)
    for tgt, meth in ((be, "cleanup"), (runner, "cleanup"), (runner, "close")):
        if tgt is not None and callable(fn := getattr(tgt, meth, None)):
            fn()
            break
    for attr in ("graphs", "_graphs"):
        if isinstance(g := getattr(runner, attr, None), dict):
            g.clear()
    if hasattr(runner, "_pool"):
        with contextlib.suppress(AttributeError, TypeError):
            runner._pool = None


@contextlib.contextmanager
def _guard_custom_ar(model_runner: Any, scheduler: Any) -> Iterator[None]:
    if os.environ.get(_CUSTOM_AR_ENV, "0").strip() == "1":
        yield
        return
    comms, seen = [], set()

    def _add(cand: Any) -> None:
        obj = cand() if callable(cand) else cand
        c = obj if hasattr(obj, "enable_register_for_capturing") else getattr(obj, "ca_comm", None)
        if (
            c is not None
            and not getattr(c, "disabled", True)
            and hasattr(c, "enable_register_for_capturing")
            and id(c) not in seen
        ):
            seen.add(id(c))
            comms.append(c)

    if (ps := sys.modules.get("sglang.srt.distributed.parallel_state")) is not None:
        for ref in tuple((getattr(ps, "_groups", None) or {}).values()):
            _add(ref)
        for attr in ("_TP", "_WORLD", "_ATTN_TP"):
            _add(getattr(ps, attr, None))
    for h in (scheduler, model_runner, *_spec_holders(getattr(scheduler, "draft_worker", None))):
        if h is not None:
            _add(getattr(h, "tp_group", None))
            _add(getattr(h, "ca_comm", None))
    prev = [(c, bool(c.enable_register_for_capturing)) for c in comms]
    try:
        for c, _ in prev:
            c.enable_register_for_capturing = False
        yield
    finally:
        for c, fl in prev:
            c.enable_register_for_capturing = fl


def _summarize_graphs(mr: Any, scheduler: Any) -> dict[str, Any]:
    def _desc(r: Any) -> dict[str, Any]:
        g = getattr(r, "graphs", None) or getattr(r, "_graphs", None)
        bs = getattr(r, "capture_bs", None)
        return {
            "class": type(r).__name__,
            "buckets": len(g)
            if isinstance(g, dict)
            else (len(bs) if isinstance(bs, (list, tuple)) else None),
        }

    out: dict[str, Any] = {}
    if mr is not None:
        eager = getattr(mr, "eager_runner", None)
        for a in ("decode_cuda_graph_runner", "prefill_cuda_graph_runner", "cuda_graph_runner"):
            if (r := getattr(mr, a, None)) is not None and r is not eager:
                out[f"target.{a}"] = _desc(r)
    for i, h in enumerate(_spec_holders(getattr(scheduler, "draft_worker", None))):
        he = getattr(h, "eager_runner", None)
        for a in _SPEC_ATTRS:
            if (r := getattr(h, a, None)) is not None and r is not he:
                out[f"spec{i}.{a}"] = _desc(r)
    return out


def _send_command(
    base_url: str,
    payload: dict[str, Any],
    *,
    scratch_dir: Path,
    admin_api_key: str = "",
    timeout: float = 120.0,
) -> dict[str, Any]:
    scratch_dir.mkdir(parents=True, exist_ok=True)
    action = str(payload.get("action", ""))
    tx_id = str(
        payload.get("tx_id")
        or (uuid.uuid4().hex[:12] if action in ("hot_code", "hot_policy") else "")
    )
    enriched = {**payload, **({"tx_id": tx_id} if tx_id else {})}
    nonce = int(time.time_ns() & 0x7FFF_FFFF_FFFF)
    cmd_fp = scratch_dir / f"forersi_hot_cmd_{nonce}.json"
    st_dir = scratch_dir / f"forersi_hot_status_{nonce}"
    st_dir.mkdir(parents=True, exist_ok=True)
    cmd_fp.write_text(
        json.dumps({**enriched, "status_dir": str(st_dir)}, ensure_ascii=False), encoding="utf-8"
    )
    headers = {
        "Content-Type": "application/json",
        **({"Authorization": f"Bearer {admin_api_key}"} if admin_api_key else {}),
    }
    req = urllib.request.Request(
        f"{base_url.rstrip('/')}/set_internal_state",
        data=json.dumps({"server_args": {_CONTROL_KEY: str(cmd_fp)}}).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        try:
            with opener.open(req, timeout=timeout) as resp:
                http_reply = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            detail = err.read().decode("utf-8", errors="replace").strip()[:300]
            hint = (
                "Pass --admin-api-key / SGLANG_ADMIN_API_KEY matching sglang.launch_server."
                if err.code in (401, 403)
                else f"HTTP {err.code}"
            )
            return {
                "ok": False,
                "http_status": err.code,
                "error": f"{hint} ({detail})" if detail else hint,
            }
        ranks = [
            json.loads(fp.read_text(encoding="utf-8"))
            for fp in sorted(st_dir.glob("dp*_pp*_tp*.json"))
        ]
        if not ranks:
            return {
                "ok": False,
                "error": f"No rank wrote status under {st_dir}; check FORERSI_SGLANG_HOT_HOOK=1.",
                "http_reply": http_reply,
            }
        if isinstance(http_reply, list):
            http_ok = all(
                bool(r.get("ok", r.get("updated", True))) if isinstance(r, dict) else bool(r)
                for r in http_reply
            )
        elif isinstance(http_reply, dict):
            http_ok = bool(http_reply.get("ok", http_reply.get("updated", True)))
        else:
            http_ok = bool(http_reply)
        summary = aggregate_rank_results(
            ranks,
            extra_ok=http_ok,
            action=action,
            tx_id=tx_id,
            rollback_fn=lambda tid: _send_command(
                base_url,
                {"action": "rollback", "all": False, **({"tx_id": tid} if tid else {})},
                scratch_dir=scratch_dir,
                admin_api_key=admin_api_key,
            ),
            rank_key="ranks",
        )
        summary["captured_graphs"] = ranks[0].get("captured_graphs", {})
        summary["http_reply"] = http_reply
        return summary
    finally:
        cmd_fp.unlink(missing_ok=True)
        shutil.rmtree(st_dir, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for generating `sitecustomize.py` and driving SGLang hot swaps."""
    p = argparse.ArgumentParser(description="SGLang All-Rank Hot-Rebind Hook & Client")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("install-hook").add_argument("--hook-dir", type=Path, required=True)
    uid = int(getattr(os, "getuid", lambda: 0)())
    def_dir = Path(os.environ.get("FORERSI_SGLANG_HOT_DIR", f"/tmp/forersi-sglang-hot-{uid}"))
    def_key = os.environ.get("SGLANG_ADMIN_API_KEY", "")
    for name in ("ping", "stats", "reset-counts", "rollback", "commit", "policy", "apply"):
        sp = sub.add_parser(name)
        sp.add_argument("--url", default="http://127.0.0.1:30000")
        sp.add_argument("--scratch-dir", type=Path, default=def_dir)
        sp.add_argument("--admin-key", "--admin-api-key", dest="admin_key", default=def_key)
        if name == "rollback":
            sp.add_argument("--all", action="store_true")
        elif name == "policy":
            sp.add_argument("--updates-json", required=True)
            sp.add_argument("--recapture-graphs", action="store_true")
        elif name == "apply":
            sp.add_argument("--base-dir", type=Path, action="append", required=True)
            sp.add_argument("--candidate-dir", type=Path, action="append", required=True)
            sp.add_argument("--extra-package-prefixes", default="")
            sp.add_argument("--no-recapture", action="store_true")

    a = p.parse_args(argv)
    if a.cmd == "install-hook":
        hdir = a.hook_dir.resolve()
        hdir.mkdir(parents=True, exist_ok=True)
        site = hdir / "sitecustomize.py"
        site.write_text(
            f"import os, sys\nsys.path.insert(0, {str(_SCRIPT_DIR)!r})\n"
            "if os.environ.get('FORERSI_SGLANG_HOT_HOOK') == '1':\n"
            "    import sglang_hot_hook\n    sglang_hot_hook.install_sglang_worker_hook()\n",
            encoding="utf-8",
        )
        print(json.dumps({"hook_dir": str(hdir), "sitecustomize": str(site)}))
        return 0
    if a.cmd == "apply":
        if len(a.base_dir) != len(a.candidate_dir):
            p.error("Pass the same number of --base-dir and --candidate-dir arguments.")
        extra = [
            x.strip() for x in a.extra_package_prefixes.replace(":", ",").split(",") if x.strip()
        ]
        try:
            mods = diff_python_modules(
                [x.resolve() for x in a.base_dir], [x.resolve() for x in a.candidate_dir]
            )
        except ColdRestartRequiredError as exc:
            print(
                json.dumps(
                    {"ok": False, "cold_restart_required": True, "error": str(exc)},
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 1
        payload: dict[str, Any] = {
            "action": "hot_code",
            "modules": mods,
            "extra_package_prefixes": extra,
            "recapture_graphs": not a.no_recapture,
        }
    elif a.cmd == "policy":
        payload = {
            "action": "hot_policy",
            "updates": json.loads(a.updates_json),
            "recapture_graphs": a.recapture_graphs,
        }
    elif a.cmd == "rollback":
        payload = {"action": "rollback", "all": bool(a.all)}
    else:
        payload = {"action": a.cmd.replace("-", "_")}
    reply = _send_command(
        a.url, payload, scratch_dir=a.scratch_dir.resolve(), admin_api_key=a.admin_key
    )
    print(json.dumps(reply, ensure_ascii=False, indent=2))
    return 0 if reply.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
