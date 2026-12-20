<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `task-default`

`TaskDefaultWorkflow` (`--workflow task-default`) solves general software, systems, algorithm, and research tasks through a centralized declarative multi-branch small-step state graph (`state_machine.py`), shared on-disk Stigmergy coordination, dynamic elastic slot scaling, and fresh cross-family blind verification.

## Package layout

- `state_machine.py`: `EXPLORER_STATE_GRAPH`, `EXPERIMENTER_STATE_GRAPH`, `ExplorerSlot`, `ActiveExperimentLease`, and `compute_desired_active_explorers`.
- `workflow.py`: `TaskDefaultWorkflow` public SDK hooks, `team_graph_metadata()`, and live `.workflow-switch` with `<1ms` automatic fault rollback.
- `explorer_driver.py`: `ExplorerPoolDriver` small-step execution, multi-round `STUDY_PRIMARY` (`continue_study=True` & `refresh_reference_ceiling`), `[PRINCIPLE RE-ANCHOR DUE]` self-checks, Option-A respawn, and `KnowledgeNoteProposal` commits.
- `experimenter_driver.py`: `ExperimentLeaseTable` hardware unit leasing and `EXPERIMENTER_STATE_GRAPH` benchmark execution.
- `tools.py`: step-gated MCP tools plus `research_search` / `research_fetch_fulltext`, `mechanism_family`, and `external_refs` tracking.
- `reference_adoption.py`: `--reference` frontier node, reclaimed-patch checkout, and knowledge migration.
- `checkpoint.py`, `prompts/`, and `knowledge_base/`: durable checkpointing, Jinja2 templates with stable `{% block %}` inheritance points, and built-in knowledge articles.
