# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
# Adapted from Apache-2.0 KL-consistency, serving-gate, and anytime-valid confidence-sequence
# protocols in sgl-project/sglang, Truth-Ke/InferRSI-Serving, and InferMatrixLab/InferRSI.

"""HTTP lossless/KL numerical verifier and with-replacement anytime-valid early-stopping gate."""

from __future__ import annotations

import argparse
import concurrent.futures
import contextlib
import json
import math
import re
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

__all__ = [
    "BettingConfidenceSequence",
    "calibrate_golden_reference",
    "evaluate_paired_stream",
    "flush_engine_cache",
    "main",
    "verify_candidate_fidelity",
]

_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
_TOKEN_ID_RE = re.compile(r"token_id:(\d+)")


class BettingConfidenceSequence:
    """With-replacement `(1 - alpha)` confidence sequence for bounded `[0, 1]` streams.

    Predictable empirical-Bernstein betting martingale (Waudby-Smith & Ramdas, 2024) with
    downward ULP rounding; valid for arbitrary stream lengths without zero-width collapse.
    """

    def __init__(self, alpha: float = 0.05) -> None:
        if not (0.0 < alpha < 1.0):
            raise ValueError("Require alpha in (0, 1)")
        self.alpha = float(alpha)
        self.values: list[float] = []
        self._lambdas: list[float] = []
        self._sum = self._var_sum = 0.0
        self.lower, self.upper = 0.0, 1.0

    def append(self, observation: float) -> tuple[float, float]:
        if not math.isfinite(observation) or not (0.0 <= observation <= 1.0):
            raise ValueError(f"Observation {observation!r} must lie in [0, 1]")
        t = len(self.values) + 1
        sigma2 = (0.25 + self._var_sum) / t
        lam = math.sqrt(2.0 * math.log(2.0 / self.alpha) / (sigma2 * t * math.log(t + 1.0)))
        self._lambdas.append(lam)
        obs = float(observation)
        self.values.append(obs)
        self._sum += obs
        self._var_sum += (obs - (0.5 + self._sum) / (t + 1.0)) ** 2
        return self.interval()

    def interval(self) -> tuple[float, float]:
        if not self.values:
            return self.lower, self.upper
        left, right = self.lower, self.upper
        for _ in range(36):
            mid = 0.5 * (left + right)
            left, right = (mid, right) if self._rejects(mid, True) else (left, mid)
        lo, left, right = left, left, self.upper
        for _ in range(36):
            mid = 0.5 * (left + right)
            left, right = (left, mid) if self._rejects(mid, False) else (mid, right)
        self.lower, self.upper = max(self.lower, lo), min(self.upper, right)
        return self.lower, self.upper

    def _rejects(self, null_mean: float, pos: bool) -> bool:
        denom = null_mean if pos else (1.0 - null_mean)
        if denom <= 1e-12:
            return False
        cap, threshold, wealth = 0.90 / denom, 2.0 / self.alpha, 1.0
        for obs, lam in zip(self.values, self._lambdas, strict=True):
            factor = 1.0 + min(lam, cap) * ((obs - null_mean) if pos else (null_mean - obs))
            if factor <= 0.0:
                return False
            wealth = math.nextafter(wealth * factor, 0.0)
            if wealth >= threshold:
                return True
        return wealth >= threshold


def calibrate_golden_reference(
    *,
    engine: str,
    base_url: str,
    out_path: Path,
    model_path: Path | None = None,
    model_name: str = "",
    prompt_lengths: tuple[int, ...] = (128, 1024, 4096),
    gen_tokens: int = 48,
    calibration_batch: int = 8,
    min_dp_floor: float = 1e-5,
    min_k3_floor: float = 1e-6,
) -> dict[str, Any]:
    """Lock golden tokens and calibrate single-vs-batched noise without prefix-cache hits."""
    vcap = _vocab_cap(model_path)
    model = model_name or _resolve_model(engine, base_url, model_path)
    flush_engine_cache(engine, base_url)
    cases: list[dict[str, Any]] = []
    for idx, length in enumerate(prompt_lengths):
        p_ids = _build_tokens(idx, length, vcap)
        out_ids = _infer_greedy(engine, base_url, model, p_ids, gen_tokens)
        if len(out_ids) != gen_tokens:
            raise RuntimeError(f"Prompt #{idx} returned {len(out_ids)}/{gen_tokens} tokens.")
        lps = _score_tf(engine, base_url, model, p_ids, out_ids)
        cases.append(
            {
                "case_id": idx,
                "prompt_ids": p_ids,
                "golden_output_ids": out_ids,
                "golden_tf_logprobs": lps,
            }
        )

    # Send each golden prompt once alongside distinct distractors to avoid prefix-cache hits.
    flush_engine_cache(engine, base_url)
    batch_n = max(len(cases) + 1, calibration_batch)
    jobs: list[tuple[int | None, list[int], list[int]]] = [
        (i, c["prompt_ids"], c["golden_output_ids"]) for i, c in enumerate(cases)
    ]
    for ex in range(len(cases), batch_n):
        ln = prompt_lengths[ex % len(prompt_lengths)]
        jobs.append(
            (None, _build_tokens(1000 + ex, ln, vcap), _build_tokens(2000 + ex, gen_tokens, vcap))
        )
    with concurrent.futures.ThreadPoolExecutor(max_workers=batch_n) as pool:
        results = list(
            pool.map(lambda j: (j[0], _score_tf(engine, base_url, model, j[1], j[2])), jobs)
        )

    dps, k3s, _ = _drift_stats(
        [(cases[cid]["golden_tf_logprobs"], blps) for cid, blps in results if cid is not None]
    )
    eps = {
        "eps_mean_dp": max(min_dp_floor, round(dps[0] * 2.5, 8)),
        "eps_p95_dp": max(min_dp_floor * 2.5, round(dps[1] * 2.5, 8)),
        "eps_k3_kl_mean": max(min_k3_floor, round(k3s[0] * 3.0, 8)),
        "eps_k3_kl_max": max(min_k3_floor, round(k3s[1] * 3.0, 8)),
    }
    bundle = {
        "engine": engine,
        "model_name": model,
        "gen_tokens": gen_tokens,
        **eps,
        "cases": cases,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(bundle, indent=2), encoding="utf-8")
    return {"ok": True, "golden_path": str(out_path), "cases": len(cases), **eps}


def verify_candidate_fidelity(
    *,
    engine: str,
    base_url: str,
    golden_path: Path,
    mode: str = "kernel",
    cache_mode: str = "flush",
    model_name: str = "",
    max_k3_kl_mean: float | None = None,
    max_k3_kl_max: float | None = None,
) -> dict[str, Any]:
    """Verify greedy parity and real teacher-forced probability/KL drift (never fakes 0.0)."""
    b = json.loads(golden_path.read_text(encoding="utf-8"))
    model, gen_n, cases = (
        model_name or str(b.get("model_name") or ""),
        int(b["gen_tokens"]),
        b["cases"],
    )
    eps_m, eps_p95 = float(b["eps_mean_dp"]), float(b["eps_p95_dp"])
    eps_k3_m = float(b.get("eps_k3_kl_mean", 1e-6) if max_k3_kl_mean is None else max_k3_kl_mean)
    eps_k3_x = float(b.get("eps_k3_kl_max", 1e-6) if max_k3_kl_max is None else max_k3_kl_max)
    strict = cache_mode == "flush"

    flush_engine_cache(engine, base_url, strict=strict)
    mismatched: list[int] = []
    for c in cases:
        if cache_mode == "prefill_hit":
            _infer_greedy(engine, base_url, model, c["prompt_ids"], 1)
        got = _infer_greedy(engine, base_url, model, c["prompt_ids"], gen_n)
        if len(got) != len(c["golden_output_ids"]):
            return {
                "ok": False,
                "tier": "length_mismatch",
                "case_id": c["case_id"],
                "got_len": len(got),
            }
        if got != c["golden_output_ids"]:
            mismatched.append(int(c["case_id"]))
    greedy_exact = not mismatched

    flush_engine_cache(engine, base_url, strict=strict)
    pairs: list[tuple[list[float], list[float]]] = []
    for c in cases:
        if cache_mode == "prefill_hit":
            _infer_greedy(engine, base_url, model, c["prompt_ids"], 1)
        cand_lps = _score_tf(engine, base_url, model, c["prompt_ids"], c["golden_output_ids"])
        gold_lps = [float(x) for x in c["golden_tf_logprobs"]]
        if len(cand_lps) != len(gold_lps) or any(not math.isfinite(x) for x in cand_lps):
            return {"ok": False, "tier": "teacher_forced_invalid", "greedy_exact": greedy_exact}
        pairs.append((gold_lps, cand_lps))

    (mean_dp, p95_dp), (k3_m, k3_x), nll = _drift_stats(pairs)
    kl_ok = mean_dp <= eps_m and p95_dp <= eps_p95 and k3_m <= eps_k3_m and k3_x <= eps_k3_x
    return {
        "ok": (greedy_exact and kl_ok) if mode == "exact" else kl_ok,
        "mode": mode,
        "cache_mode": cache_mode,
        "greedy_exact": greedy_exact,
        "mismatched_greedy_cases": mismatched,
        "mean_dp": round(mean_dp, 8),
        "p95_dp": round(p95_dp, 8),
        "k3_kl_mean": round(k3_m, 8),
        "k3_kl_max": round(k3_x, 8),
        "eps_mean_dp": eps_m,
        "eps_p95_dp": eps_p95,
        "eps_k3_kl_mean": eps_k3_m,
        "eps_k3_kl_max": eps_k3_x,
        "ref_weighted_nll_drift": round(nll, 8),
    }


def evaluate_paired_stream(
    candidate_samples: list[float],
    reference_samples: list[float],
    *,
    higher_is_better: bool = True,
    min_gain_ratio: float = 1.0,
    swing_band: float = 0.20,
    min_steps_before_stop: int = 4,
    alpha: float = 0.05,
) -> dict[str, Any]:
    """Compare paired block metrics `(cand_i, ref_i)` via `BettingConfidenceSequence`."""
    if swing_band <= 0:
        raise ValueError("swing_band must be positive")
    cs = BettingConfidenceSequence(alpha=alpha)
    lo, hi, n = 0.0, 1.0, 0
    for c_raw, r_raw in zip(candidate_samples, reference_samples, strict=False):
        c_v, r_v = float(c_raw), float(r_raw)
        if c_v <= 0 or r_v <= 0:
            continue
        ratio = (c_v / r_v) if higher_is_better else (r_v / c_v)
        u = 0.5 + 0.5 * max(-1.0, min(1.0, (ratio - min_gain_ratio) / swing_band))
        lo, hi = cs.append(u)
        n += 1
    verdict = "CONTINUE"
    if n >= min_steps_before_stop:
        verdict = "ABORT_LOSER" if hi < 0.5 else ("CLEAR_WINNER" if lo > 0.5 else "CONTINUE")
    lo_r = round(max(0.0, min_gain_ratio + (2.0 * lo - 1.0) * swing_band), 4)
    hi_r = round(max(0.0, min_gain_ratio + (2.0 * hi - 1.0) * swing_band), 4)
    return {
        "verdict": verdict,
        "observed_pairs": n,
        "alpha": alpha,
        "swing_band": swing_band,
        "target_gain_ratio": min_gain_ratio,
        "ci_u": [round(lo, 5), round(hi, 5)],
        "ci_gain_ratio": [lo_r, hi_r],
    }


def flush_engine_cache(engine: str, base_url: str, *, strict: bool = True) -> None:
    """Flush prefix/KV cache (`/flush_cache` on SGLang, `/reset_prefix_cache` on vLLM)."""
    ep = "/flush_cache" if engine == "sglang" else "/reset_prefix_cache"
    try:
        _post(f"{base_url.rstrip('/')}{ep}", {}, timeout=20.0)
    except urllib.error.HTTPError as err:
        if not strict:
            return
        detail = err.read().decode("utf-8", errors="replace").strip()[:200]
        hint = " (enable VLLM_SERVER_DEV_MODE=1)" if engine == "vllm" else ""
        raise RuntimeError(f"Cache flush {ep} failed HTTP {err.code}{hint}: {detail}") from err


def _drift_stats(
    pairs: list[tuple[list[float], list[float]]],
) -> tuple[tuple[float, float], tuple[float, float], float]:
    dps, k3s, nlls = [], [], []
    for ref_lps, cand_lps in pairs:
        for lp_r, lp_c in zip(ref_lps, cand_lps, strict=True):
            p_r = math.exp(max(-60.0, min(0.0, float(lp_r))))
            p_c = math.exp(max(-60.0, min(0.0, float(lp_c))))
            logr = max(-20.0, min(20.0, float(lp_c) - float(lp_r)))
            dps.append(abs(p_r - p_c))
            k3s.append(max(0.0, math.exp(logr) - 1.0 - logr))
            nlls.append(p_r * max(0.0, float(lp_r) - float(lp_c)))
    if not dps:
        return (0.0, 0.0), (0.0, 0.0), 0.0
    dps.sort()
    pos = 0.95 * (len(dps) - 1)
    lo, hi = math.floor(pos), min(len(dps) - 1, math.floor(pos) + 1)
    p95 = dps[lo] * (1.0 - (pos - lo)) + dps[hi] * (pos - lo)
    return (sum(dps) / len(dps), p95), (sum(k3s) / len(k3s), max(k3s)), sum(nlls) / len(nlls)


def _post(url: str, payload: dict[str, Any], timeout: float = 90.0) -> Any:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    with _OPENER.open(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
        return json.loads(raw) if raw.strip() else {}


def _resolve_model(engine: str, base_url: str, model_path: Path | None) -> str:
    if engine == "sglang":
        return str(model_path or "default")
    url = f"{base_url.rstrip('/')}/v1/models"
    with contextlib.suppress(OSError, ValueError, KeyError), _OPENER.open(url, timeout=5.0) as r:
        items = json.loads(r.read().decode("utf-8")).get("data") or []
        if items and isinstance(items[0], dict) and items[0].get("id"):
            return str(items[0]["id"])
    return str(model_path or "default")


def _vocab_cap(model_path: Path | None) -> int:
    fp = (model_path / "config.json") if model_path is not None else None
    if fp is not None and fp.is_file():
        cfg = json.loads(fp.read_text(encoding="utf-8"))
        tc = cfg.get("text_config") if isinstance(cfg.get("text_config"), dict) else {}
        if (v_sz := int(cfg.get("vocab_size") or tc.get("vocab_size") or 32000)) > 0:
            return min(v_sz, 30000)
    return 16000


def _build_tokens(seed: int, length: int, vocab_cap: int) -> list[int]:
    cap = max(2, int(vocab_cap))
    lo = min(256, cap // 8)
    span = max(1, min(cap, max(lo + 1, cap - lo)) - lo)
    st, out = (seed + 1) * 1103515245 + 12345, []
    for _ in range(length):
        st = (st * 1664525 + 1013904223) & 0xFFFFFFFF
        out.append(lo + (st % span))
    return out


def _infer_greedy(engine: str, url: str, model: str, p_ids: list[int], n: int) -> list[int]:
    root = url.rstrip("/")
    if engine == "sglang":
        sp = {"temperature": 0.0, "max_new_tokens": n, "ignore_eos": True}
        r = _post(
            f"{root}/generate", {"input_ids": p_ids, "sampling_params": sp, "return_logprob": True}
        )
        lps = (r.get("meta_info") or {}).get("output_token_logprobs") or []
        return [int(x[1]) for x in lps if len(x) >= 2 and x[1] is not None]
    req = {
        "model": model,
        "prompt": p_ids,
        "max_tokens": n,
        "temperature": 0.0,
        "ignore_eos": True,
        "logprobs": 1,
        "return_tokens_as_token_ids": True,
    }
    toks = (
        ((_post(f"{root}/v1/completions", req).get("choices") or [{}])[0]).get("logprobs") or {}
    ).get("tokens") or []
    out: list[int] = []
    for tok in toks:
        if isinstance(tok, int):
            out.append(tok)
        elif (m := _TOKEN_ID_RE.search(str(tok))) is not None:
            out.append(int(m.group(1)))
        else:
            raise ValueError(f"Expected token_id:<int> from vLLM (got {tok!r})")
    return out


def _score_tf(engine: str, url: str, model: str, p_ids: list[int], t_ids: list[int]) -> list[float]:
    root, full, start = url.rstrip("/"), [*p_ids, *t_ids], len(p_ids)
    if engine == "sglang":
        sp = {"temperature": 0.0, "max_new_tokens": 1, "ignore_eos": True}
        r = _post(
            f"{root}/generate",
            {
                "input_ids": full,
                "sampling_params": sp,
                "return_logprob": True,
                "logprob_start_len": start - 1,
            },
        )
        raw = ((r.get("meta_info") or {}).get("input_token_logprobs") or [])[-len(t_ids) :]
        lps = [float(x[0]) for x in raw if x[0] is not None]
        if len(lps) != len(t_ids):
            raise RuntimeError(f"SGLang logprob count {len(lps)} != {len(t_ids)}")
        return lps
    req = {
        "model": model,
        "prompt": full,
        "max_tokens": 0,
        "temperature": 0.0,
        "echo": True,
        "logprobs": 1,
        "return_tokens_as_token_ids": True,
    }
    try:
        r = _post(f"{root}/v1/completions", req)
    except urllib.error.HTTPError as err:
        if err.code not in (400, 422):
            raise
        r = _post(f"{root}/v1/completions", {**req, "max_tokens": 1})
    lps = ((((r.get("choices") or [{}])[0]).get("logprobs") or {}).get("token_logprobs") or [])[
        start : start + len(t_ids)
    ]
    if len(lps) != len(t_ids) or any(x is None for x in lps):
        raise RuntimeError(f"vLLM echo logprobs incomplete ({len(lps)}/{len(t_ids)})")
    return [float(x) for x in lps]


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for `calibrate`, `verify`, and `check-stream`."""
    p = argparse.ArgumentParser(description="Fast KL Parity & Sequential Early-Stop Gates")
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("calibrate", "verify"):
        sp = sub.add_parser(name)
        sp.add_argument("--engine", choices=("sglang", "vllm"), required=True)
        sp.add_argument("--url", required=True)
        sp.add_argument("--model-name", default="")
        if name == "calibrate":
            sp.add_argument("--out", type=Path, required=True)
            sp.add_argument("--model-path", type=Path)
            sp.add_argument("--prompt-lengths", default="128,1024,4096")
            sp.add_argument("--gen-tokens", type=int, default=48)
            sp.add_argument("--calibration-batch", type=int, default=8)
        else:
            sp.add_argument("--golden", type=Path, required=True)
            sp.add_argument("--mode", choices=("exact", "kernel"), default="kernel")
            sp.add_argument("--cache-mode", choices=("flush", "prefill_hit"), default="flush")
            sp.add_argument("--max-k3-kl-mean", type=float, default=None)
            sp.add_argument("--max-k3-kl-max", type=float, default=None)
    cs = sub.add_parser("check-stream")
    cs.add_argument("--candidate", required=True)
    cs.add_argument("--reference", required=True)
    cs.add_argument("--lower-is-better", action="store_true")
    cs.add_argument("--min-gain-ratio", type=float, default=1.0)
    cs.add_argument("--swing-band", type=float, default=0.20)
    cs.add_argument("--min-steps", type=int, default=4)
    cs.add_argument("--alpha", type=float, default=0.05)

    a = p.parse_args(argv)
    if a.cmd == "calibrate":
        lens = tuple(int(x) for x in a.prompt_lengths.split(",") if x.strip())
        mp = a.model_path.resolve() if a.model_path else None
        res = calibrate_golden_reference(
            engine=a.engine,
            base_url=a.url,
            out_path=a.out.resolve(),
            model_path=mp,
            model_name=a.model_name,
            prompt_lengths=lens,
            gen_tokens=a.gen_tokens,
            calibration_batch=a.calibration_batch,
        )
        print(json.dumps(res, indent=2))
        return 0
    if a.cmd == "verify":
        res = verify_candidate_fidelity(
            engine=a.engine,
            base_url=a.url,
            golden_path=a.golden.resolve(),
            mode=a.mode,
            cache_mode=a.cache_mode,
            model_name=a.model_name,
            max_k3_kl_mean=a.max_k3_kl_mean,
            max_k3_kl_max=a.max_k3_kl_max,
        )
        print(json.dumps(res, indent=2))
        return 0 if res.get("ok") else 1
    cand = [float(x) for x in a.candidate.split(",") if x.strip()]
    ref = [float(x) for x in a.reference.split(",") if x.strip()]
    res = evaluate_paired_stream(
        cand,
        ref,
        higher_is_better=not a.lower_is_better,
        min_gain_ratio=a.min_gain_ratio,
        swing_band=a.swing_band,
        min_steps_before_stop=a.min_steps,
        alpha=a.alpha,
    )
    print(json.dumps(res, indent=2))
    return 2 if res["verdict"] == "ABORT_LOSER" else 0


if __name__ == "__main__":
    raise SystemExit(main())
