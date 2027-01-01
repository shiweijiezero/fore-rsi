<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Sdk And Evolution
- [Workflow Directory Contracts and Safe Inner Workflow Switching](workflow-directory-contracts-and-safe-inner-switching/workflow-directory-contracts-and-safe-inner-switching.md): Packaging every custom or evolved workflow as a self-contained immutable directory (`workflow.py`, `prompts/`, optional `knowledge/`, and `README.md`) lets `RsiDefaultWorkflow` validate syntax and Jinja2 templates upfront, switch an inner Task-layer session cleanly at step boundaries without killing background experiments, and roll back automatically to the previous working version on fault.
