# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Minimal self-contained ForeRSI custom workflow directory scaffold."""

from __future__ import annotations

from pathlib import Path
from typing import ClassVar

from forersi.workflows.task.default.workflow import TaskDefaultWorkflow

__all__ = ["MinimalDomainWorkflow"]

WORKFLOW_DIR = Path(__file__).resolve().parent


class MinimalDomainWorkflow(TaskDefaultWorkflow):
    """Subclass `TaskDefaultWorkflow` to layer domain prompts and knowledge packages."""

    workflow_name = "task-minimal-domain"
    knowledge: ClassVar[tuple[str | Path, ...]] = ("general",)
    prompts_dirs: ClassVar[tuple[Path, ...]] = (
        WORKFLOW_DIR / "prompts",
        *TaskDefaultWorkflow.prompts_dirs,
    )
    knowledge_dirs: ClassVar[tuple[Path, ...]] = (
        WORKFLOW_DIR / "knowledge",
        *TaskDefaultWorkflow.knowledge_dirs,
    )
