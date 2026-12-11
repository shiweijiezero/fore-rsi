# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Built-in ForeRSI workflows (`default`, `inference`, `rsi-default`)."""

from pkgutil import resolve_name
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from forersi.workflows.default.workflow import DefaultWorkflow
    from forersi.workflows.inference.workflow import InferenceWorkflow
    from forersi.workflows.rsi_default.workflow import RsiDefaultWorkflow

LAZY_EXPORTS = {
    "DefaultWorkflow": "forersi.workflows.default.workflow:DefaultWorkflow",
    "InferenceWorkflow": "forersi.workflows.inference.workflow:InferenceWorkflow",
    "RsiDefaultWorkflow": "forersi.workflows.rsi_default.workflow:RsiDefaultWorkflow",
}

__all__ = [
    "DefaultWorkflow",
    "InferenceWorkflow",
    "RsiDefaultWorkflow",
]


def __getattr__(name: str) -> object:
    """Lazily import built-in workflow classes on first attribute access."""
    target = LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = resolve_name(target)
    globals()[name] = value
    return value
