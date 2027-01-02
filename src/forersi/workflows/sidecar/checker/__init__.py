# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Built-in `sidecar-checker` workflow for fresh-context cross-family blind verification."""

from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .attach import ATTACHED_SIDECAR_NAME, AttachedCheckerSidecar
    from .checker import (
        CheckerNextStep,
        CheckerOutcome,
        PublicationCandidateSpec,
        PublicationCheck,
        PublicationVerdict,
        SpotCheckAction,
        SpotCheckVerdict,
        TaskStopConfirmation,
    )
    from .workflow import CheckerSeatPriority, SidecarCheckerWorkflow

PACKAGE_DIR = Path(__file__).resolve().parent
PROMPTS_DIR = (PACKAGE_DIR / "prompts").resolve()

__all__ = [
    "ATTACHED_SIDECAR_NAME",
    "PACKAGE_DIR",
    "PROMPTS_DIR",
    "AttachedCheckerSidecar",
    "CheckerNextStep",
    "CheckerOutcome",
    "CheckerSeatPriority",
    "PublicationCandidateSpec",
    "PublicationCheck",
    "PublicationVerdict",
    "SidecarCheckerWorkflow",
    "SpotCheckAction",
    "SpotCheckVerdict",
    "TaskStopConfirmation",
]


def __getattr__(name: str) -> object:
    """Lazily resolve `SidecarCheckerWorkflow`, `AttachedCheckerSidecar`, and verdict schemas."""
    if name in ("SidecarCheckerWorkflow", "CheckerSeatPriority"):
        from . import workflow

        return getattr(workflow, name)
    if name in ("ATTACHED_SIDECAR_NAME", "AttachedCheckerSidecar"):
        from . import attach

        return getattr(attach, name)
    if name in (
        "CheckerNextStep",
        "CheckerOutcome",
        "PublicationCandidateSpec",
        "PublicationCheck",
        "PublicationVerdict",
        "SpotCheckAction",
        "SpotCheckVerdict",
        "TaskStopConfirmation",
    ):
        from . import checker

        return getattr(checker, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
