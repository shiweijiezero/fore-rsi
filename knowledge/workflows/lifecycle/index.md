<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Lifecycle

- [Match Inner Workflow Deployment to Baseline Integrity Across Step-Boundary Switch and Clean Relaunch](live-overlay-resume-and-clean-relaunch-boundaries.md): Choosing between in-place `switch_inner_workflow` reloads recorded in `runtime/active_workflow.json` and clean `--reference` relaunches by checking node 0 baseline integrity avoids redundant cold-start setup waste while preventing corrupted leaderboard comparisons. A sub-second SQLite lineage and transition-history probe selects the lightest sound deployment path…
