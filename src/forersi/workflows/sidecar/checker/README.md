<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-checker`

`SidecarCheckerWorkflow` (`--workflow sidecar-checker`) provides zero-history, cross-family blind verification for candidate promotions, branch retirement requests, and task completion checks. Backlog items fan out across concurrent `Checker` seats while idle seats sleep at zero token cost.

## Quick start

Audit candidates from a saved session standalone with `--reference`:

```bash
forersi --session verify-round1 \
  --workflow sidecar-checker \
  --reference my-session
```

When attached to a parent workflow, active prompt overlays pass down automatically with fast template-fault rollback. Sidecar exceptions stay isolated and self-heal so a checker fault never crashes the parent session.

## Verification rules

- Raw evidence before claims: `Checker` defines what healthy work or genuine falsification looks like first. It then inspects raw `artifacts/`, complete post-edit owning modules and call chains, `runtime/infra/`, `runtime/profiling/`, `runtime/resources/`, and isolated `.private_eval/<session>/` holdouts before opening author claims.
- Quality and reproducibility gates: It audits Explorer self-reported `submit_result` entries against raw logs, blocks special-case overfitting, sends noise-band jumps back for targeted re-run confirmation, preserves clean architectural foundations and reusable reference assets with intact workspaces, and requires a clean workspace with one-shot reproducibility before supplying `stop_confirmation`.
- Consistent re-reviews: Prior rounds from `review_history/node-<id>.jsonl` appear only after `Checker` finishes inspecting current raw code and artifacts, keeping review standards consistent across judges.

## Four-field verdict

Every candidate receives a structured `PublicationVerdict`:

| Field | Values and role |
| --- | --- |
| `next_step` | Routes the explorer to `explore` or `reflect` |
| `outcome` | Settles the node as `mature`, `reference`, `retire`, or returns `revise` |
| `feedback` | Persists actionable review notes to disk without leaking hidden holdout items or per-item failure logs |
| `reason` | Records the node's official objective conclusion and expectation check in `record.md` and `exploration_map.md` |

## Mid-flight 30m `spot_check`

Once an active branch accumulates `checker_spot_check_interval_seconds` (default `1800`s = 30m) of pure `exploring` time, `sidecar-checker` runs a non-blocking zero-context `spot_check` using `submit_spot_check` (`SpotCheckVerdict`, persisted to `spot_checks/node-<id>.jsonl`):

- `pass`: Healthy progress; silent pass with no Explorer interruption.
- `revise`: Delivers direct factual guidance to the owning Explorer (`urgent=false` queues non-preemptively; `urgent=true` steers mid-turn) without mutating node status.
- `retire`: Retires a genuinely poor, spinning, or cheating non-`#0` branch early.
