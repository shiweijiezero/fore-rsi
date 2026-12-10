<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Match Workflow Deployment to Change Depth Across Hot-Switch, Resume, and Clean Relaunch

Deploy candidate workflow directories onto inner sessions using the lightest lifecycle transition that preserves evaluation integrity: use zero-downtime `runtime/.workflow-switch` overlays for hook, prompt, and `knowledge_base/` upgrades on a healthy inner pool; use `forersi stop` plus `forersi resume --detach --workflow <dir>` when changing structural class definitions; and stop and relaunch cleanly (seeding `#0` via `--reference` from the last verified clean node when available) whenever a broken `#0` ruler has already polluted the inner `ExplorationPool`.

## Motivation

Restarting an inner session from scratch on every prompt or validator refinement wastes hours redoing baseline setup, repository cloning, and `#0` benchmarking. Conversely, hot-switching a workflow overlay onto an inner session whose `#0` baseline or `best_value` leaderboard was already corrupted by truncated or wrong-provenance metrics leaves every subsequent branch comparing against a poisoned ruler.

## Principles and Judgment

1. Zero-downtime live overlay (`echo "<abs-candidate-dir>" > <inner-session>/runtime/.workflow-switch`) mounts new `DefaultWorkflow` hooks, `.j2` prompts, `extra_role_tools` (reconnecting active agents without wiping conversations), and `knowledge_base/` entries immediately while keeping in-flight nodes pinned to their starting snapshot and rolling back in under `1ms` on unhandled faults.
2. Resumed structural reload (`forersi stop` followed by `forersi resume --detach --session <inner> --workflow <abs-candidate-dir>`) preserves accumulated `ExplorationPool` nodes, `shared/` harnesses, and checkpoints when changes touch `agent_roles` or `run_workflow` outside `WorkflowOverlay` delegation.
3. Clean relaunch (`forersi run --detach --session <new-inner> --workflow <abs-candidate-dir>`, optionally pairing `--reference <prior-clean-session>`) is required whenever `#0` itself was mismeasured or survivorship-biased measurements cannot be cleanly isolated.
4. Judge candidate workflows by causal behavioral and net-efficiency gains: verify that targeted upstream defects disappear in post-deployment transcripts and that verified `mature` gain per unit wall-clock time and USD improves without degrading code cleanliness.

## Practice

1. Before hot-switching, confirm `runtime/workflow.json` is `running` and `#0` measurements in `lineage.sqlite3` completed the full task workload without truncation; after writing `runtime/.workflow-switch`, inspect `runtime/active_workflow.json` to confirm `"status": "active"`.
2. Match `next_check_after_seconds` to the inner evaluation duration so `InnerSessionMonitor` sleeps at zero LLM token spend between meaningful inner node settlements (overlay faults and session stops wake `Supervisor` immediately).
3. Roll back or retire a candidate workflow promptly (`retire_candidate`) if post-switch inner transcripts show prompt confusion, tool-validation loops, or worse net frontier progress.

## Boundaries and Exceptions

Never coach or hand-edit an active inner session's candidate checkouts out-of-band from Layer 2: if a gain depends on manual `Supervisor` edits to inner task code rather than the candidate workflow directory itself, the workflow directory will fail to reproduce the improvement standalone via `forersi --workflow <dir>`.

## Examples and References

When an inner session's `#0` ruler is healthy but `Explorer`s pile up unmerged single-condition wins, hot-switching an updated workflow overlay via `runtime/.workflow-switch` guides the very next `select_direction` round into frontier synthesis without interrupting two 15-minute GPU runs already in flight. Conversely, when `#0` itself dropped 20% of requests under an aggressive timeout, stopping the polluted inner session and launching a fresh inner session on the fixed workflow establishes an honest `#0` ruler from Turn 1.
