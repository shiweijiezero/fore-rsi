---
name: fast-screen-and-kl-verify
description: Verify SGLang or vLLM numerical fidelity in ~2 seconds across flushed and prefix-cached states using greedy token parity, teacher-forced probability drift, and k3 KL divergence, abort clear benchmark losers early with with-replacement confidence sequences, and run remote SSH sweeps inside detached tmux sessions.
---

# Fast KL Parity Gates, Sequential Early Stopping, and Detached `tmux` Runs

Resolve `scripts/fast_eval_gates.py` relative to this `SKILL.md` directory. All subcommands run on Python 3.10+ with zero third-party packages.

## 1. Two independent parity conditions: batch invariance vs state equivalence

End-to-end QA benchmarks (`GSM8K`, `GPQA`) take minutes and tolerate localized token corruption. Teacher-forced logprobs and `k3` KL divergence (`exp(logr) - 1 - logr`) isolate numerical and state bugs in ~2 seconds across two orthogonal dimensions:

1. Operator batch invariance: outputs drift slightly when GEMM tile sizes, attention splits, or reduction trees switch between `M = N` prefill/verify batches and `M = 1` decode steps. On MoE models, Top-K routing over near-tied gate scores can amplify a `1e-5` tile difference into a flipped expert selection even when every kernel is sound. Self-calibrate tolerances (`calibrate`) against the unmodified baseline's single-vs-batched concurrency noise floor instead of hardcoding loose cutoffs.
2. Functional state equivalence: decode or restored prefix state at position `t` must compute the exact same function as fresh prefill (KV pages, Mamba/KDA/GDN conv and recurrent states, and sliding-window eviction bounds). Floating-point noise never selects a wrong cache block.

| `--cache-mode flush` | `--cache-mode prefill_hit` | Diagnosis |
| --- | --- | --- |
| Pass | Pass | Both kernel arithmetic and prefix/state restoration are consistent |
| Pass | Fail | Prefix cache (`RadixCache`), recurrent/conv state snapshot, or SWA restore bug |
| Fail (`--mode exact`) | Any | Non-lossless drift in host, scheduler, routing, or cache logic |
| `greedy_exact: false`, `verify --mode kernel` Pass | Pass | Benign floating-point or speculative near-tie flip; confirm on reference accuracy task |

When chasing a subtle state bug masked by batch floating-point noise, run a diagnostic pass with SGLang `--enable-deterministic-inference` (expecting `k3_kl_max < 1e-9` on batch-invariant paths), then restore production flags before timing throughput. `verify` always evaluates real teacher-forced probability drift and `k3` KL even when `greedy_exact` is `true`.

## 2. Calibrate baseline once, verify candidates in ~2 s, and stop losers early

Framework notes:
- SGLang uses `POST /flush_cache` and `POST /generate`.
- vLLM uses `POST /reset_prefix_cache` (requires `VLLM_SERVER_DEV_MODE=1` on the server; without it `--cache-mode flush` fails loudly) and `POST /v1/completions` (`echo=true`, `max_tokens=0` with automatic fallback to `max_tokens=1` on servers that reject `max_tokens=0`).

```bash
# 1) Lock golden token IDs and single-vs-batched noise floor on unmodified baseline (~3 s)
python3 scripts/fast_eval_gates.py calibrate --engine sglang --url http://127.0.0.1:30000 \
  --model-path "$MODEL_PATH" --prompt-lengths 128,1024,4096 \
  --out runs/golden_ref.json

# 2) Screen candidate server in ~2 s (--mode exact for scheduler/host/cache; --mode kernel for kernels/speculative)
python3 scripts/fast_eval_gates.py verify --engine sglang --url http://127.0.0.1:30000 \
  --golden runs/golden_ref.json --mode kernel --cache-mode flush

#    Probe prefix/recurrent state restoration whenever touching KV cache, RadixCache, KDA/GDN/Mamba, or draft KV:
python3 scripts/fast_eval_gates.py verify --engine sglang --url http://127.0.0.1:30000 \
  --golden runs/golden_ref.json --mode kernel --cache-mode prefill_hit

# 3) Compare paired steady-state throughput or latency blocks via with-replacement betting confidence sequences:
python3 scripts/fast_eval_gates.py check-stream \
  --candidate "191.2,193.0,190.4,192.1,191.6,191.0" \
  --reference "242.5,243.1,241.8,242.9,242.2,242.7" \
  --swing-band 0.20 --min-gain-ratio 1.0 --alpha 0.05
# Exit code 2 (verdict == "ABORT_LOSER"): stop benchmark traffic early and roll back candidate
```

Pass `--swing-band` larger than `0.20` (for example `0.50`) whenever expected gains or regressions exceed 20%. Before timed sweeps, pre-capture target device-graph batch buckets during warmup and flush prefix caches between concurrency or context points. Cover at least one short and one long input context, and apply TTFT/TPOT SLA gates before ranking output throughput.

## 3. Decouple remote SSH sweeps inside detached `tmux` sessions

Foreground `ssh host "run_bench.sh"` pipes abort with `rc=255` on transient network or multiplex drops. Write a clean remote wrapper script via a single-layer heredoc, launch it inside a uniquely named detached `tmux` session that atomically writes JSON status with `rc` and `pid`, and poll by parsing real JSON:

```bash
RUN_ID="eval-$(date +%s)-$$"
RUN_DIR="/tmp/${RUN_ID}"

ssh -o BatchMode=yes user@gpu-host "RUN_ID='$RUN_ID' RUN_DIR='$RUN_DIR' bash -s" <<'EOF'
set -euo pipefail
mkdir -p "$RUN_DIR"
rm -f "$RUN_DIR/status.json"
cat > "$RUN_DIR/wrapper.sh" <<'SCRIPT'
#!/usr/bin/env bash
set -u
STATUS_FILE="$1"
LOG_FILE="$2"
shift 2
finish() {
  local rc=$?
  printf '{"state":"done","rc":%d,"pid":%d}\n' "$rc" "$$" > "${STATUS_FILE}.tmp"
  mv -f "${STATUS_FILE}.tmp" "$STATUS_FILE"
}
trap finish EXIT
"$@" > "$LOG_FILE" 2>&1
SCRIPT
chmod +x "$RUN_DIR/wrapper.sh"
tmux kill-session -t "$RUN_ID" 2>/dev/null || true
tmux new-session -d -s "$RUN_ID" "$RUN_DIR/wrapper.sh" "$RUN_DIR/status.json" "$RUN_DIR/run.log" /path/to/run_bench.sh
EOF

while true; do
  st="$(ssh -o ConnectTimeout=8 user@gpu-host "cat '$RUN_DIR/status.json' 2>/dev/null" || true)"
  if [ -n "$st" ] && python3 -c 'import json,sys; d=json.loads(sys.argv[1]); sys.exit(0 if d.get("state")=="done" else 1)' "$st" 2>/dev/null; then
    echo "$st"
    break
  fi
  sleep 5
done
```

Scope per-run teardown strictly to the benchmark client session (`tmux kill-session -t "$RUN_ID"`) so healthy resident warm servers stay alive across trials.

## Attribution

Adapted from Apache-2.0 KL consistency diagnostics, multi-regime SLA serving gates, and anytime-valid sequential testing in `sgl-project/sglang` (`kl-consistency-test`), `Truth-Ke/InferRSI-Serving` (`serving-optimization`), and `InferMatrixLab/InferRSI`.
