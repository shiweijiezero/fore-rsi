# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Built-in `maintain-default` workflow package for repository maintenance and four-pass PR review."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

PROMPTS_DIR = (Path(__file__).resolve().parent / "prompts").resolve()
KNOWLEDGE_BASE_DIR = (Path(__file__).resolve().parent / "knowledge_base").resolve()

if TYPE_CHECKING:
    from .workflow import MaintainDefaultWorkflow

__all__ = [
    "KNOWLEDGE_BASE_DIR",
    "PROMPTS_DIR",
    "MaintainDefaultWorkflow",
]


def __getattr__(name: str) -> object:
    """Resolve `MaintainDefaultWorkflow` lazily to avoid import cycles across agents and subflows."""
    if name == "MaintainDefaultWorkflow":
        from .workflow import MaintainDefaultWorkflow

        return MaintainDefaultWorkflow
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
