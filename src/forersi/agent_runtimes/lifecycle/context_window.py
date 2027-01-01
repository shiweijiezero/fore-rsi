# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Known-model physical context-window capacities and auto-compaction trigger resolution."""

from forersi.agent_runtimes.model_catalog import (
    infer_model_context_capacity,
    normalize_model_slug,
)
from forersi.config import AgentConfig

DEFAULT_NEAR_LIMIT_RESERVE_TOKENS = 16_384

__all__ = [
    "DEFAULT_NEAR_LIMIT_RESERVE_TOKENS",
    "infer_model_context_capacity",
    "normalize_model_slug",
    "resolve_auto_compact_tokens",
]


def resolve_auto_compact_tokens(
    model: str | None,
    *,
    target: int = AgentConfig.AUTO_COMPACT_TOKENS,
    reserve_tokens: int = DEFAULT_NEAR_LIMIT_RESERVE_TOKENS,
) -> int:
    """Return the token count at which `model` begins auto-compaction.

    Models whose physical window accommodates `target + reserve_tokens` compact at `target`
    (`512,000` by default); smaller-context models compact near their physical ceiling
    (`capacity - min(reserve_tokens, capacity // 5)`).
    """
    capacity = infer_model_context_capacity(model)
    if capacity is None or capacity >= target + reserve_tokens:
        return max(1, target)
    headroom = min(max(0, reserve_tokens), capacity // 5)
    return max(1, min(target, capacity - headroom))
