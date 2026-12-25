<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Workflows Knowledge Index

## Lifecycle

- [Match Workflow Deployment to Change Depth Across Hot-Switch, Resume, and Clean Relaunch](lifecycle/live-overlay-resume-and-clean-relaunch-boundaries.md): Deploy candidate workflow packages onto inner sessions using the lightest lifecycle action that preserves baseline measurement integrity and matches hook delegation depth. Use zero-downtime live `.workflow-switch` overlays for policy and prompt updates on a clean pool, stop-and-resume reloads when class topology changes, and a fresh inner launch whenever a…

## Sdk

- [Structure Candidate Workflows as Self-Contained Packages Compatible with Standalone Launch and Live Overlays](sdk/workflow-directory-and-overlay-contracts.md): Every candidate workflow directory packages `workflow.py`, optional sibling Python modules, prompt templates, and local knowledge cards so the same directory runs standalone via `forersi --workflow <dir>` and hot-mounts live onto an active inner session via `runtime/.workflow-switch`. Keeping policy overrides inside delegated `TaskDefaultWorkflow` hooks…
