<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Sdk

- [Package Immutable Workflow Directories for Standalone Launch and Clean Step-Boundary Switches](workflow-directory-and-overlay-contracts.md): Structuring every candidate workflow directory as a self-contained immutable Python package with prefix-inherited Jinja2 templates guarantees identical behavior across standalone CLI launches (`forersi --workflow <dir>`) and `rsi-default` step-boundary switches (`switch_inner_workflow` + `runtime/active_workflow.json`). Pre-switch static validation plus automatic rollback…
