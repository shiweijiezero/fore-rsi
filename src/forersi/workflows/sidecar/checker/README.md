<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `sidecar-checker`

`SidecarCheckerWorkflow` (`--workflow sidecar-checker`) provides zero-history, cross-family read-only blind verification (`BLIND_CHECK`) for submitted candidate promotions, branch retirements, and whole-task stop confirmations. Backlog items fan out dynamically across declared `Checker` quota while idle seats sleep at zero token cost.

## Quick start

Audit candidates from a saved session standalone with `--reference`:

```bash
forersi --session verify-round1 \
  --workflow sidecar-checker \
  --reference my-session
```

When attached to a parent workflow, active prompt overlays pass down automatically with fast template-fault rollback. Sidecar exceptions stay isolated and self-heal so a checker fault never crashes the parent session.

## Verification rules

- Raw evidence before claims: `Checker` defines healthy expectations first, then inspects full source modules, raw logs, `artifacts/`, diffs against `#0` and parent nodes, `runtime/infra/`, `runtime/profiling/`, `runtime/resources/`, and isolated `.private_eval/<session>/` holdouts before opening author claims. Host tool-call tracking verifies firsthand non-MCP inspection reads on non-`0-diff` candidates.
- Quality and reproducibility gates: Audits Explorer self-reported `submit_result` entries against raw logs, blocks special-case overfitting, sends noise-band jumps back for targeted re-run confirmation, preserves clean architectural foundations and reusable reference assets with intact workspaces, enforces the four qualitative code-quality gates before `mature`, and requires a clean workspace with one-shot reproducibility before supplying `stop_confirmation`.
- Consistent re-reviews: Prior rounds from `review_history/node-<id>.jsonl` appear only after `Checker` finishes inspecting current raw code and artifacts, keeping review standards consistent across judges.

## Six-field `PublicationVerdict`

Every candidate receives a structured `PublicationVerdict` via `submit_publication_check`:

| Field | Values and role |
| --- | --- |
| `exploration_item_id` | Target candidate node ID |
| `outcome` | Settles the node as `mature`, `reference`, `retire`, or returns `revise` |
| `report` | Official blind-review report, causal attribution, and expectation check written to `record.md` (zero `.private_eval` leakage) |
| `feedback` | Actionable guidance for the Explorer (required on `revise`, optional otherwise; zero `.private_eval` leakage) |
| `next_step` | Routes the explorer to `explore` or `reflect` |
| `watchdog_alert` | Optional escalation waking `Watchdog` immediately on systemic anomalies, cheating, or bug-inflated ancestors needing recalibration |
