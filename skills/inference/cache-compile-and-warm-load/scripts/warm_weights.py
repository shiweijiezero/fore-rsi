# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
# Adapted from InferMatrixLab/InferRSI, foundation-model-stack/fastsafetensors,
# and sgl-project/sglang weight_cache (Apache-2.0).

"""Checkpoint shard verifier, Linux Host-RAM PageCache pre-warmer, and GPU IPC daemon manager."""

from __future__ import annotations

import argparse
import concurrent.futures
import glob
import hashlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

__all__ = [
    "main",
    "manage_sglang_daemon",
    "manage_vllm_daemon",
    "prewarm_checkpoint_pagecache",
    "read_host_meminfo",
    "verify_safetensors_shards",
]

_CHUNK_BYTES = 16 * 1024 * 1024
_WEIGHT_PATS = ("*.safetensors", "*.bin", "*.pt")
_VLLM_READY_RE = re.compile(
    r"(?:^|\b)(?:(?:ipc|preload|weight[\s_-]*cache|daemon|server)\b[^\n]{0,80}"
    r"\b(?:ready|listening)|ready to serve|listening on)\b",
    re.IGNORECASE,
)


def _default_state_dir() -> Path:
    return Path(f"/tmp/forersi-wc-{int(getattr(os, 'getuid', lambda: 0)())}")


def _host_token() -> str:
    raw = socket.gethostname() or "localhost"
    return "".join(c if c.isalnum() or c in "-_." else "_" for c in raw) or "localhost"


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{os.getpid()}.tmp"
    tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def _discover_shards(resolved: Path) -> tuple[dict[str, Any], list[Path]]:
    if not resolved.is_dir():
        return {"ok": False, "reason": f"Model directory not found: {resolved}"}, []
    incomplete = sorted(p.name for p in resolved.rglob("*.incomplete") if p.is_file())
    if indices := sorted(resolved.glob("*.safetensors.index.json")):
        idx_fp = indices[0]
        try:
            raw = json.loads(idx_fp.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            return {"ok": False, "indexed": True, "index_file": idx_fp.name, "reason": str(exc)}, []
        wmap = raw.get("weight_map") if isinstance(raw, dict) else None
        if not isinstance(wmap, dict) or not wmap:
            return {"ok": False, "indexed": True, "reason": "Empty or invalid weight_map"}, []
        expected = sorted({str(v) for v in wmap.values() if v})
        present, missing, zero = [], [], []
        for rel in expected:
            rel_path = Path(rel)
            if rel_path.is_absolute() or ".." in rel_path.parts:
                missing.append(rel)
                continue
            # Lexical containment check without dereferencing symlinks (preserves HF Hub blob links).
            fp = Path(os.path.normpath(resolved / rel_path))
            if not fp.is_relative_to(resolved) or not fp.is_file():
                missing.append(rel)
            elif fp.stat().st_size == 0:
                zero.append(rel)
            else:
                present.append(fp)
        gib = round(sum(p.stat().st_size for p in present) / (1024**3), 3)
        ok = not missing and not zero and not incomplete
        rep = {
            "ok": ok,
            "indexed": True,
            "index_file": idx_fp.name,
            "expected_shards": len(expected),
            "present_shards": len(present),
            "total_gib": gib,
            "missing_shards": missing,
            "zero_byte_shards": zero,
            "in_flight_incomplete": incomplete,
        }
        return rep, present

    files = sorted({p for pat in _WEIGHT_PATS for p in resolved.glob(pat) if p.is_file()})
    zero = [p.name for p in files if p.stat().st_size == 0]
    gib = round(sum(p.stat().st_size for p in files) / (1024**3), 3)
    rep = {
        "ok": bool(files) and not zero and not incomplete,
        "indexed": False,
        "present_shards": len(files),
        "total_gib": gib,
        "zero_byte_shards": zero,
        "in_flight_incomplete": incomplete,
    }
    if not files:
        rep["reason"] = f"No weight files matching {_WEIGHT_PATS} in {resolved}"
    return rep, files


def verify_safetensors_shards(model_path: Path) -> dict[str, Any]:
    """Verify shard completeness against `*.safetensors.index.json` or standalone weight files."""
    return _discover_shards(model_path.resolve())[0]


def read_host_meminfo() -> dict[str, int]:
    """Parse Linux `/proc/meminfo` into bytes (returns `{}` on non-Linux hosts)."""
    fp = Path("/proc/meminfo")
    if not fp.is_file():
        return {}
    out: dict[str, int] = {}
    for line in fp.read_text(encoding="utf-8", errors="ignore").splitlines():
        if ":" in line:
            k, rest = line.split(":", 1)
            parts = rest.strip().split()
            if parts and parts[0].isdigit():
                mult = 1024 if len(parts) > 1 and parts[1].lower() == "kb" else 1
                out[k.strip()] = int(parts[0]) * mult
    return out


def prewarm_checkpoint_pagecache(
    model_path: Path, *, threads: int = 12, min_headroom_ratio: float = 1.30, force: bool = False
) -> dict[str, Any]:
    """Fault verified checkpoint shards into Host-RAM PageCache via parallel sequential reads."""
    check, shards = _discover_shards(model_path.resolve())
    if not check.get("ok"):
        return {"ok": False, "skipped": True, "shard_check": check}
    avail = read_host_meminfo().get("MemAvailable", 0)
    req = int(sum(p.stat().st_size for p in shards) * min_headroom_ratio)
    if not force and avail > 0 and avail < req:
        msg = f"Insufficient Linux MemAvailable ({avail / 1024**3:.1f} < {req / 1024**3:.1f} GiB)"
        return {"ok": True, "skipped": True, "reason": msg}
    t0 = time.monotonic()

    def _read(shard: Path) -> int:
        n, fd = 0, os.open(str(shard), os.O_RDONLY)
        try:
            if hasattr(os, "posix_fadvise") and hasattr(os, "POSIX_FADV_WILLNEED"):
                os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_WILLNEED)
            while chunk := os.read(fd, _CHUNK_BYTES):
                n += len(chunk)
        finally:
            os.close(fd)
        return n

    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, threads)) as pool:
        gib = sum(pool.map(_read, shards)) / (1024**3)
    dt = max(1e-4, time.monotonic() - t0)
    return {
        "ok": True,
        "skipped": False,
        "files": len(shards),
        "gib_warmed": round(gib, 2),
        "elapsed_seconds": round(dt, 2),
        "bandwidth_gib_s": round(gib / dt, 2),
    }


def _prepare_start(
    engine: str,
    action: str,
    state_dir: Path,
    model_path: Path | None,
    base_gpu_id: int | None,
    sig_fields: dict[str, Any],
) -> tuple[dict[str, Any] | None, Path, str, int, Path, str]:
    sdir, host = state_dir.resolve(), _host_token()
    sdir.mkdir(parents=True, exist_ok=True)
    if action in ("stop", "status"):
        return _query_daemons(engine, action, sdir, host, base_gpu_id), sdir, host, 0, sdir, ""
    if model_path is None:
        raise ValueError(f"--model-path is required for {engine}-daemon start")
    gpu0, model = 0 if base_gpu_id is None else int(base_gpu_id), model_path.resolve()
    meta_fp = sdir / f"{engine}_weight_cache_{host}_gpu{gpu0}.json"
    sig = _sig(engine=engine, model=model, gpu0=gpu0, **sig_fields)
    if (cur := _inspect_meta(meta_fp)).get("alive") and cur.get("signature") == sig:
        return {"ok": True, "reused": True, "ready": True, **cur}, sdir, host, gpu0, meta_fp, sig
    _stop_meta(meta_fp)
    return None, sdir, host, gpu0, meta_fp, sig


def _spawn_and_wait(
    cmds_logs: list[tuple[list[str], Path]],
    env: dict[str, str],
    timeout_s: float,
    ready_fn: Callable[[], bool],
) -> tuple[bool, list[int], str]:
    procs = []
    for cmd, log_fp in cmds_logs:
        with log_fp.open("wb") as fh:
            procs.append(
                subprocess.Popen(
                    cmd,
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stdout=fh,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
            )
    pids, deadline = [p.pid for p in procs], time.monotonic() + max(0.5, float(timeout_s))
    while time.monotonic() < deadline:
        if exited := [p.returncode for p in procs if p.poll() is not None]:
            for pid in pids:
                _kill_pg(pid)
            return False, [], f"exited early (rc={exited[0]})"
        if ready_fn():
            return True, pids, ""
        time.sleep(0.25)
    for pid in pids:
        _kill_pg(pid)
    return False, [], f"not ready within {timeout_s}s"


def manage_sglang_daemon(
    action: str,
    *,
    state_dir: Path,
    python_bin: str = sys.executable,
    model_path: Path | None = None,
    tp_size: int = 1,
    dp_size: int = 1,
    pp_size: int = 1,
    ep_size: int = 1,
    dtype: str = "auto",
    quantization: str = "",
    enable_dp_attention: bool = False,
    base_gpu_id: int | None = None,
    timeout_seconds: float = 240.0,
) -> dict[str, Any]:
    """Start, reuse, inspect, or stop SGLang `sglang.srt.weight_cache.daemon`."""
    if action == "start" and model_path is not None:
        ok_q, q_msg = _check_sglang_quant(model_path.resolve(), quantization)
        if not ok_q:
            return {"ok": False, "supported": False, "reason": q_msg}
    early, sdir, host, gpu0, meta_fp, sig = _prepare_start(
        "sglang",
        action,
        state_dir,
        model_path,
        base_gpu_id,
        dict(
            tp=tp_size,
            dp=dp_size,
            pp=pp_size,
            ep=ep_size,
            dt=dtype,
            q=quantization,
            dpa=enable_dp_attention,
        ),
    )
    if early is not None:
        return early
    assert model_path is not None
    model = model_path.resolve()

    # Local short AF_UNIX path under /tmp/forersi-wc-<uid>/ (<108B, off NFS).
    sock_dir = _default_state_dir()
    sock_dir.mkdir(parents=True, exist_ok=True)
    prefix = str(sock_dir / f"sgl_{sig}")
    for p in glob.glob(f"{prefix}_*"):
        Path(p).unlink(missing_ok=True)
    c_env = {
        "SGLANG_WEIGHT_CACHE_SOCKET_TEMPLATE": f"{prefix}_{{device_uuid}}.sock",
        "SGLANG_WEIGHT_CACHE_READY_TEMPLATE": f"{prefix}_{{device_uuid}}.ready",
    }
    groups = 1 if enable_dp_attention else max(1, dp_size)
    daemon_dp = dp_size if enable_dp_attention else 1
    gpus_per = max(1, tp_size) * max(1, pp_size)
    flags = [
        "--model-path",
        str(model),
        "--tp-size",
        str(tp_size),
        "--dp-size",
        str(daemon_dp),
        "--pp-size",
        str(pp_size),
        "--ep-size",
        str(ep_size),
        "--dtype",
        dtype,
        "--trust-remote-code",
        "--force",
    ]
    if quantization:
        flags += ["--quantization", quantization]
    if enable_dp_attention:
        flags.append("--enable-dp-attention")
    cmds = [
        (
            [
                python_bin,
                "-m",
                "sglang.srt.weight_cache.daemon",
                *flags,
                "--base-gpu-id",
                str(gpu0 + i * gpus_per),
            ],
            sdir / f"sglang_wc_{host}_gpu{gpu0}_g{i}.log",
        )
        for i in range(groups)
    ]
    ok, pids, err = _spawn_and_wait(
        cmds,
        {**os.environ, **c_env},
        timeout_seconds,
        lambda: len(glob.glob(f"{prefix}_*.ready")) >= groups * gpus_per,
    )
    if not ok:
        for p in glob.glob(f"{prefix}_*"):
            Path(p).unlink(missing_ok=True)
        return {
            "ok": False,
            "error": f"sglang daemon {err}; inspect {sdir}/sglang_wc_{host}_gpu{gpu0}_g*.log",
        }
    rec = {
        "engine": "sglang",
        "host": host,
        "base_gpu_id": gpu0,
        "signature": sig,
        "pids": pids,
        "socket_prefix": prefix,
        "client_env": c_env,
        "client_flags": ["--weight-cache-mode", "client"],
    }
    _atomic_write_json(meta_fp, rec)
    return {"ok": True, "reused": False, "alive": True, **rec}


def manage_vllm_daemon(
    action: str,
    *,
    state_dir: Path,
    vllm_bin: str = "vllm",
    model_path: Path | None = None,
    tp_size: int = 1,
    pp_size: int = 1,
    dtype: str = "auto",
    quantization: str = "",
    base_gpu_id: int | None = None,
    ready_wait_seconds: float = 60.0,
) -> dict[str, Any]:
    """Start, reuse, inspect, or stop `vllm preload` daemons for `--load-format ipc_cache`."""
    early, sdir, host, gpu0, meta_fp, sig = _prepare_start(
        "vllm",
        action,
        state_dir,
        model_path,
        base_gpu_id,
        dict(tp=tp_size, pp=pp_size, dt=dtype, q=quantization),
    )
    if early is not None:
        return early
    assert model_path is not None
    num_gpus, env = max(1, tp_size) * max(1, pp_size), os.environ.copy()
    visible = [g.strip() for g in env.get("CUDA_VISIBLE_DEVICES", "").split(",") if g.strip()]
    if visible:
        sel = visible[gpu0 : gpu0 + num_gpus]
        if len(sel) < num_gpus:
            return {
                "ok": False,
                "ready": False,
                "error": f"CUDA_VISIBLE_DEVICES has < {num_gpus} GPUs from {gpu0}",
            }
        env["CUDA_VISIBLE_DEVICES"] = ",".join(sel)
    else:
        env["CUDA_VISIBLE_DEVICES"] = ",".join(str(gpu0 + i) for i in range(num_gpus))
    cmd = [
        vllm_bin,
        "preload",
        "--model",
        str(model_path.resolve()),
        "--tensor-parallel-size",
        str(tp_size),
        "--pipeline-parallel-size",
        str(pp_size),
        "--dtype",
        dtype,
    ]
    if quantization:
        cmd += ["--quantization", quantization]
    log_fp = sdir / f"vllm_preload_{host}_gpu{gpu0}.log"
    ok, pids, err = _spawn_and_wait(
        [(cmd, log_fp)],
        env,
        ready_wait_seconds,
        lambda: bool(_VLLM_READY_RE.search(log_fp.read_text(encoding="utf-8", errors="ignore"))),
    )
    if not ok:
        return {"ok": False, "ready": False, "error": f"vllm preload {err}; inspect {log_fp}"}
    rec = {
        "engine": "vllm",
        "host": host,
        "base_gpu_id": gpu0,
        "cuda_visible_devices": env["CUDA_VISIBLE_DEVICES"],
        "signature": sig,
        "pids": pids,
        "log_file": str(log_fp),
        "client_flags": ["--load-format", "ipc_cache"],
    }
    _atomic_write_json(meta_fp, rec)
    return {"ok": True, "reused": False, "alive": True, "ready": True, **rec}


def _check_sglang_quant(model_path: Path, explicit_quant: str) -> tuple[bool, str]:
    cfg_fp = model_path / "config.json"
    if not cfg_fp.is_file():
        return True, "no config.json"
    try:
        cfg = json.loads(cfg_fp.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return False, f"Corrupt config.json: {exc}"
    tcfg = cfg.get("text_config") if isinstance(cfg.get("text_config"), dict) else {}
    qcfg = cfg.get("quantization_config") or tcfg.get("quantization_config")
    qm = (
        explicit_quant.strip().lower()
        or str((qcfg or {}).get("quant_method") or "").strip().lower()
    )
    if (not qm and qcfg is None) or (
        qm == "fp8" and isinstance(qcfg, dict) and qcfg.get("weight_block_size") is not None
    ):
        return True, "supported"
    return False, f"Quantization {qm!r} outside SGLang IPC allowlist; use prewarm-pagecache."


def _sig(**kw: Any) -> str:
    return hashlib.sha256(json.dumps(kw, sort_keys=True, default=str).encode("utf-8")).hexdigest()[
        :12
    ]


def _pg_alive(pid: int) -> bool:
    for fn in (os.killpg, os.kill):
        try:
            fn(pid, 0)
            return True
        except PermissionError:
            return True
        except OSError:
            continue
    return False


def _kill_pg(pid: int) -> None:
    for sig, wait_s in ((signal.SIGTERM, 2.5), (signal.SIGKILL, 0.2)):
        for fn in (os.killpg, os.kill):
            try:
                fn(pid, sig)
                break
            except OSError:
                continue
        end = time.monotonic() + wait_s
        while time.monotonic() < end and _pg_alive(pid):
            time.sleep(0.1)
        if not _pg_alive(pid):
            return


def _inspect_meta(fp: Path) -> dict[str, Any]:
    if not fp.is_file():
        return {"ok": True, "alive": False, "pids": []}
    try:
        data = json.loads(fp.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return {"ok": False, "alive": False, "error": f"Corrupt metadata {fp.name}: {exc}"}
    if data.get("host") and data["host"] != _host_token():
        return {"ok": True, "alive": False, "foreign_host": True, **data}
    pids = [int(p) for p in (data.get("pids") or [])]
    return {"ok": True, "alive": bool(pids) and all(_pg_alive(p) for p in pids), **data}


def _stop_meta(fp: Path) -> dict[str, Any]:
    if not fp.is_file():
        return {"ok": True, "stopped_pids": []}
    try:
        data = json.loads(fp.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        fp.unlink(missing_ok=True)
        return {"ok": True, "stopped_pids": []}
    if data.get("host") and data["host"] != _host_token():
        return {
            "ok": False,
            "foreign_host": True,
            "error": f"Owned by remote host {data['host']!r}",
        }
    pids = [int(p) for p in (data.get("pids") or [])]
    for pid in pids:
        _kill_pg(pid)
    if data.get("socket_prefix"):
        for p in glob.glob(f"{data['socket_prefix']}_*"):
            Path(p).unlink(missing_ok=True)
    fp.unlink(missing_ok=True)
    return {"ok": True, "stopped_pids": pids}


def _query_daemons(
    engine: str, action: str, state_dir: Path, host: str, gpu0: int | None
) -> dict[str, Any]:
    if gpu0 is not None:
        fp = state_dir / f"{engine}_weight_cache_{host}_gpu{gpu0}.json"
        return _stop_meta(fp) if action == "stop" else _inspect_meta(fp)
    matches = sorted(state_dir.glob(f"{engine}_weight_cache_{host}_gpu*.json"))
    if action == "stop":
        stopped = [pid for fp in matches for pid in (_stop_meta(fp).get("stopped_pids") or [])]
        return {"ok": True, "stopped_pids": stopped, "files_cleaned": len(matches)}
    entries = [_inspect_meta(fp) for fp in matches]
    return {"ok": True, "alive": any(e.get("alive") for e in entries), "daemons": entries}


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for shard verification, PageCache pre-warming, and GPU IPC daemons."""
    p = argparse.ArgumentParser(description="Shard Verifier, PageCache Pre-Warmer & IPC Daemon")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("verify-shards").add_argument("--model-path", type=Path, required=True)
    pw = sub.add_parser("prewarm-pagecache")
    pw.add_argument("--model-path", type=Path, required=True)
    pw.add_argument("--threads", type=int, default=12)
    pw.add_argument("--min-headroom-ratio", type=float, default=1.30)
    pw.add_argument("--force", action="store_true")
    for name in ("sglang-daemon", "vllm-daemon"):
        sp = sub.add_parser(name)
        sp.add_argument("action", choices=("start", "status", "stop"))
        sp.add_argument("--state-dir", type=Path, default=_default_state_dir())
        sp.add_argument("--model-path", type=Path)
        sp.add_argument("--tp", type=int, default=1)
        sp.add_argument("--pp", type=int, default=1)
        sp.add_argument("--dtype", default="auto")
        sp.add_argument("--quantization", default="")
        sp.add_argument("--base-gpu-id", type=int, default=None)
        if name == "sglang-daemon":
            sp.add_argument("--python-bin", default=sys.executable)
            sp.add_argument("--dp", type=int, default=1)
            sp.add_argument("--ep", type=int, default=1)
            sp.add_argument("--enable-dp-attention", action="store_true")
            sp.add_argument("--timeout", type=float, default=240.0)
        else:
            sp.add_argument("--vllm-bin", default="vllm")
            sp.add_argument("--ready-wait-seconds", type=float, default=60.0)

    a = p.parse_args(argv)
    if a.cmd == "verify-shards":
        res = verify_safetensors_shards(a.model_path)
    elif a.cmd == "prewarm-pagecache":
        res = prewarm_checkpoint_pagecache(
            a.model_path, threads=a.threads, min_headroom_ratio=a.min_headroom_ratio, force=a.force
        )
    elif a.cmd == "sglang-daemon":
        res = manage_sglang_daemon(
            a.action,
            state_dir=a.state_dir,
            python_bin=a.python_bin,
            model_path=a.model_path,
            tp_size=a.tp,
            dp_size=a.dp,
            pp_size=a.pp,
            ep_size=a.ep,
            dtype=a.dtype,
            quantization=a.quantization,
            enable_dp_attention=a.enable_dp_attention,
            base_gpu_id=a.base_gpu_id,
            timeout_seconds=a.timeout,
        )
    else:
        res = manage_vllm_daemon(
            a.action,
            state_dir=a.state_dir,
            vllm_bin=a.vllm_bin,
            model_path=a.model_path,
            tp_size=a.tp,
            pp_size=a.pp,
            dtype=a.dtype,
            quantization=a.quantization,
            base_gpu_id=a.base_gpu_id,
            ready_wait_seconds=a.ready_wait_seconds,
        )
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0 if res.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
