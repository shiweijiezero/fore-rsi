# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
# Adapted from vLLM WorkerExtension collective-RPC patterns and Apache-2.0 hot-reload
# safeguards in open-agent-infra/RSInfer and sgl-project/sglang.

"""Zero-patch vLLM & vLLM-Ascend hot-rebinding worker extension and `/collective_rpc` client."""

from __future__ import annotations

import argparse
import gc
import json
import sys
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

_SCRIPT_DIR = Path(__file__).resolve().parent
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))

from ast_hot_rebind import (  # noqa: E402
    ColdRestartRequiredError,
    HotWorkerController,
    aggregate_rank_results,
    device_empty_cache,
    device_synchronize,
    diff_python_modules,
)

__all__ = ["ForeRSIHotWorkerExtension", "call_vllm_collective_rpc", "main"]

_CTRL = HotWorkerController(alias_prefixes=("vllm", "vllm_ascend"))


class ForeRSIHotWorkerExtension:
    """Mixin inherited dynamically by vLLM workers via `--worker-extension-cls`."""

    def forersi_hot_control(self, raw_command: str) -> dict[str, Any]:
        """Execute `hot_code`, `rollback`, `stats`, `reset_counts`, or `commit` on this rank."""
        payload = json.loads(raw_command) if isinstance(raw_command, str) else dict(raw_command)
        runner = getattr(self, "model_runner", None)
        guards: list[tuple[Any, str, dict[str, Any]]] = []
        if (op_mod := sys.modules.get("vllm.model_executor.custom_op")) is not None:
            for name in ("CustomOp", "PluggableLayer"):
                cls = getattr(op_mod, name, None)
                if cls is not None and isinstance(reg := getattr(cls, "op_registry", None), dict):
                    guards.append((cls, "register", reg))
        res = _CTRL.dispatch(
            payload,
            model=getattr(runner, "model", None),
            recapture_fn=self._recapture_graphs,
            registry_guards=guards,
        )
        res["rank"] = getattr(self, "rank", 0)
        return res

    def _recapture_graphs(self) -> bool:
        if bool(getattr(getattr(self, "model_config", None), "enforce_eager", False)):
            return False
        runner = getattr(self, "model_runner", None)
        if runner is None or not hasattr(runner, "capture_model"):
            return False
        device_synchronize()
        for m_name, c_name in (
            ("vllm.compilation.cuda_graph", "CUDAGraphWrapper"),
            ("vllm_ascend.compilation.acl_graph", "ACLGraphWrapper"),
        ):
            cls = getattr(sys.modules.get(m_name), c_name, None)
            if cls is not None and callable(getattr(cls, "clear_all_graphs", None)):
                cls.clear_all_graphs()
        for mgr_a in (
            "cudagraph_manager",
            "aclgraph_manager",
            "graph_manager",
            "encoder_cudagraph_manager",
        ):
            mgr = getattr(runner, mgr_a, None)
            for d_a in ("graphs", "concrete_cudagraph_entries", "concrete_aclgraph_entries"):
                if isinstance(entries := getattr(mgr, d_a, None), dict):
                    entries.clear()
        gc.collect()
        device_empty_cache()
        runner.capture_model()
        device_synchronize()
        return True


def call_vllm_collective_rpc(
    base_url: str, command: dict[str, Any], *, timeout: float = 120.0
) -> dict[str, Any]:
    """Invoke `forersi_hot_control` on all vLLM workers via `POST /collective_rpc`."""
    action = str(command.get("action", ""))
    tx_id = str(command.get("tx_id") or (uuid.uuid4().hex[:12] if action == "hot_code" else ""))
    enriched = {**command, **({"tx_id": tx_id} if tx_id else {})}
    body = {"method": "forersi_hot_control", "args": [json.dumps(enriched, ensure_ascii=False)]}
    req = urllib.request.Request(
        f"{base_url.rstrip('/')}/collective_rpc",
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=timeout) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        detail = err.read().decode("utf-8", errors="replace").strip()[:300]
        hint = (
            "HTTP 404 on /collective_rpc: launch vLLM with VLLM_SERVER_DEV_MODE=1."
            if err.code == 404
            else f"HTTP {err.code}"
        )
        return {
            "ok": False,
            "http_status": err.code,
            "error": f"{hint} ({detail})" if detail else hint,
        }

    results = raw.get("results", raw) if isinstance(raw, dict) else raw
    workers = [
        w for w in (results if isinstance(results, list) else [results]) if isinstance(w, dict)
    ]
    return aggregate_rank_results(
        workers,
        extra_ok=True,
        action=action,
        tx_id=tx_id,
        rollback_fn=lambda tid: call_vllm_collective_rpc(
            base_url,
            {"action": "rollback", "all": False, **({"tx_id": tid} if tid else {})},
            timeout=timeout,
        ),
        rank_key="workers",
    )


def main(argv: list[str] | None = None) -> int:
    """CLI client for driving vLLM hot-rebinding over `POST /collective_rpc`."""
    p = argparse.ArgumentParser(description="vLLM Collective-RPC Hot-Rebind Client")
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("ping", "stats", "reset-counts", "rollback", "commit", "apply"):
        sp = sub.add_parser(name)
        sp.add_argument("--url", default="http://127.0.0.1:8000")
        if name == "rollback":
            sp.add_argument("--all", action="store_true")
        elif name == "apply":
            sp.add_argument("--base-dir", type=Path, action="append", required=True)
            sp.add_argument("--candidate-dir", type=Path, action="append", required=True)
            sp.add_argument("--extra-package-prefixes", default="")
            sp.add_argument("--no-recapture", action="store_true")

    a = p.parse_args(argv)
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
        cmd: dict[str, Any] = {
            "action": "hot_code",
            "modules": mods,
            "extra_package_prefixes": extra,
            "recapture_graphs": not a.no_recapture,
        }
    elif a.cmd == "rollback":
        cmd = {"action": "rollback", "all": bool(a.all)}
    else:
        cmd = {"action": a.cmd.replace("-", "_")}
    reply = call_vllm_collective_rpc(a.url, cmd)
    print(json.dumps(reply, ensure_ascii=False, indent=2))
    return 0 if reply.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
