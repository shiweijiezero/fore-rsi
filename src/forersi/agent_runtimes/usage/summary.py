# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Cross-harness LLM token usage collection and session cost aggregation.

Coordinates read-only transcript usage collection across `pi`, `codex`, `claude`, and
`antigravity` adapter usage modules, prices calls via `pricing.py`, and persists
`<session>/runtime/usage.json` snapshots for live and offline inspection.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from collections import OrderedDict, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING

from forersi.agent_runtimes.antigravity.telemetry.usage import (
    collect_agy_members,
    collect_single_agy_member,
    latest_agy_prompt_tokens,
)
from forersi.agent_runtimes.claude_code.usage import (
    collect_claude_members,
    collect_single_claude_member,
    latest_claude_prompt_tokens,
)
from forersi.agent_runtimes.codex.usage import (
    collect_codex_members,
    collect_single_codex_member,
    latest_codex_prompt_tokens,
)
from forersi.agent_runtimes.pi.usage import (
    collect_pi_members,
    collect_single_pi_member,
    latest_pi_prompt_tokens,
)
from forersi.agent_runtimes.usage.pricing import (
    ModelPricing,
    PricingTier,
    estimate_call_cost,
    format_model_rate,
    int_field,
    load_pricing_overrides,
    resolve_model_pricing,
)
from forersi.agent_runtimes.usage.store import (
    MEMBER_USAGE_CACHE,
    MemberUsage,
    TokenUsage,
    add_member_usage,
    encode_member_stem,
    infer_role_name,
    normalize_harness_usage_map,
    parse_usage_map,
    sort_usage_map,
)
from forersi.config import WorkflowConfig
from forersi.utils.paths import write_private_text
from forersi.workflow_runtimes.exploration_pool.task_state import normalize_budget_harness_key

if TYPE_CHECKING:
    from forersi.workflow_runtimes.exploration_pool import ExplorationItem

__all__ = [
    "MEMBER_USAGE_CACHE",
    "MemberUsage",
    "ModelPricing",
    "PricingTier",
    "SessionUsageSummary",
    "SubworkflowUsageComponent",
    "TokenUsage",
    "build_session_usage_summary",
    "collect_live_session_components",
    "collect_session_usage",
    "collect_single_member_usage",
    "collect_subworkflow_usage_components",
    "encode_member_stem",
    "estimate_call_cost",
    "format_model_rate",
    "format_token_count",
    "format_usd",
    "is_same_pool_node_sidecar",
    "latest_member_prompt_tokens",
    "normalize_harness_usage_map",
    "normalize_short_harness",
    "read_active_elapsed_seconds",
    "read_fast_initial_session_usage",
    "read_saved_session_usage",
    "resolve_model_pricing",
    "save_session_usage",
    "session_overhead_usage",
    "sort_usage_map",
    "usage_record_path",
]


_SAME_POOL_NODE_SIDECAR_WORKFLOWS: frozenset[str] = frozenset({"sidecar-checker"})


def is_same_pool_node_sidecar(name: str, workflow_name: str = "") -> bool:
    """Return whether an attached subworkflow shares the parent's exploration-pool `#ID` namespace."""
    return (
        name.strip().lower() in _SAME_POOL_NODE_SIDECAR_WORKFLOWS
        or workflow_name.strip().lower() in _SAME_POOL_NODE_SIDECAR_WORKFLOWS
    )


def _usage_remainder(total: TokenUsage, deducted: TokenUsage) -> TokenUsage:
    """Return non-negative `total - deducted` preserving `priced_tokens + unpriced_tokens == total_tokens`."""
    rem_in = max(0, total.input_tokens - deducted.input_tokens)
    rem_cr = max(0, total.cache_read_tokens - deducted.cache_read_tokens)
    rem_cw = max(0, total.cache_write_tokens - deducted.cache_write_tokens)
    rem_out = max(0, total.output_tokens - deducted.output_tokens)
    rem_total = rem_in + rem_cr + rem_cw + rem_out
    rem_unpriced = min(rem_total, max(0, total.unpriced_tokens - deducted.unpriced_tokens))
    rem_priced = max(0, rem_total - rem_unpriced)
    return TokenUsage(
        turns=max(0, total.turns - deducted.turns),
        input_tokens=rem_in,
        cache_read_tokens=rem_cr,
        cache_write_tokens=rem_cw,
        output_tokens=rem_out,
        cost_usd=max(0.0, total.cost_usd - deducted.cost_usd),
        priced_tokens=rem_priced,
        unpriced_tokens=rem_unpriced,
    )


@dataclass(frozen=True, slots=True)
class SubworkflowUsageComponent:
    """Raw usage summary collected from one attached child subworkflow directory."""

    name: str
    node_id: str | None
    summary: SessionUsageSummary
    workflow_name: str = ""


@dataclass(frozen=True)
class SessionUsageSummary:
    """Session-wide LLM token/cost breakdown paired with active runtime and experiment compute time."""

    total: TokenUsage = field(default_factory=TokenUsage)
    by_role: dict[str, TokenUsage] = field(default_factory=dict)
    by_model: dict[str, TokenUsage] = field(default_factory=dict)
    by_harness: dict[str, TokenUsage] = field(default_factory=dict)
    by_node: dict[str, TokenUsage] = field(default_factory=dict)
    member_watermarks: dict[str, TokenUsage] = field(default_factory=dict)
    pending_prenode_by_seat: dict[str, TokenUsage] = field(default_factory=dict)
    subworkflow_by_node: dict[str, dict[str, TokenUsage]] = field(default_factory=dict)
    members: tuple[MemberUsage, ...] = ()
    sealed_members: tuple[MemberUsage, ...] = ()
    live_members: tuple[MemberUsage, ...] = ()
    unpriced_models: tuple[str, ...] = ()
    active_seconds: float | None = None
    experiment_seconds: int = 0
    experiment_unit_seconds: int = 0

    @property
    def is_empty(self) -> bool:
        """Return whether neither LLM token usage nor runtime/experiment telemetry has been recorded."""
        return (
            self.total.total_tokens == 0
            and not self.active_seconds
            and self.experiment_seconds == 0
        )

    def to_dict(self) -> dict[str, object]:
        """Serialize the complete session summary for `runtime/usage.json` and Watchdog prompts."""
        payload: dict[str, object] = {
            "total": self.total.to_dict(),
            "by_role": {role: usage.to_dict() for role, usage in self.by_role.items()},
            "by_model": {model: usage.to_dict() for model, usage in self.by_model.items()},
            "by_harness": {h: usage.to_dict() for h, usage in self.by_harness.items()},
            "members": [member.to_dict() for member in self.members],
            "unpriced_models": list(self.unpriced_models),
            "active_seconds": (
                round(self.active_seconds, 3) if self.active_seconds is not None else None
            ),
            "experiment_seconds": self.experiment_seconds,
            "experiment_unit_seconds": self.experiment_unit_seconds,
        }
        if self.by_node:
            payload["by_node"] = {
                node_id: usage.to_dict() for node_id, usage in self.by_node.items()
            }
        if self.member_watermarks:
            payload["member_watermarks"] = {
                key: usage.to_dict() for key, usage in self.member_watermarks.items()
            }
        if self.pending_prenode_by_seat:
            payload["pending_prenode_by_seat"] = {
                seat: usage.to_dict() for seat, usage in self.pending_prenode_by_seat.items()
            }
        if self.subworkflow_by_node:
            payload["subworkflow_by_node"] = {
                sub_name: {nid: usage.to_dict() for nid, usage in node_map.items()}
                for sub_name, node_map in self.subworkflow_by_node.items()
                if node_map
            }
        if self.sealed_members:
            payload["sealed_members"] = [member.to_dict() for member in self.sealed_members]
            if self.live_members:
                payload["live_members"] = [member.to_dict() for member in self.live_members]
        return payload

    @classmethod
    def from_dict(cls, raw: Mapping[str, object]) -> SessionUsageSummary:
        """Deserialize a `SessionUsageSummary` mapping from `runtime/usage.json`."""
        raw_total = raw.get("total")
        total = TokenUsage.from_dict(raw_total) if isinstance(raw_total, Mapping) else TokenUsage()
        raw_members = raw.get("members")
        members = (
            tuple(
                MemberUsage.from_dict(entry) for entry in raw_members if isinstance(entry, Mapping)
            )
            if isinstance(raw_members, list)
            else ()
        )
        raw_sealed = raw.get("sealed_members")
        sealed_members = (
            tuple(
                MemberUsage.from_dict(entry) for entry in raw_sealed if isinstance(entry, Mapping)
            )
            if isinstance(raw_sealed, list)
            else ()
        )
        raw_live = raw.get("live_members")
        live_members = (
            tuple(MemberUsage.from_dict(entry) for entry in raw_live if isinstance(entry, Mapping))
            if isinstance(raw_live, list)
            else ()
        )
        raw_sub_by_node = raw.get("subworkflow_by_node")
        subworkflow_by_node: dict[str, dict[str, TokenUsage]] = {}
        if isinstance(raw_sub_by_node, Mapping):
            for sub_name, raw_node_map in raw_sub_by_node.items():
                if isinstance(sub_name, str) and sub_name:
                    parsed_map = parse_usage_map(raw_node_map)
                    if parsed_map:
                        subworkflow_by_node[sub_name] = parsed_map
        raw_unpriced = raw.get("unpriced_models")
        unpriced = (
            tuple(str(m) for m in raw_unpriced if isinstance(m, str) and m)
            if isinstance(raw_unpriced, list)
            else ()
        )
        raw_active = raw.get("active_seconds")
        active_seconds = (
            float(raw_active) if isinstance(raw_active, (int, float)) and raw_active >= 0 else None
        )
        raw_by_harness = parse_usage_map(raw.get("by_harness"))
        if raw_by_harness:
            parsed_by_harness = normalize_harness_usage_map(raw_by_harness)
        elif members:
            agg_harness: dict[str, TokenUsage] = defaultdict(TokenUsage)
            for m in members:
                harness_key = normalize_budget_harness_key(m.harness.removeprefix("ephemeral:"))
                agg_harness[harness_key] = agg_harness[harness_key].add(m.usage)
            parsed_by_harness = sort_usage_map(agg_harness)
        else:
            parsed_by_harness = {}
        return cls(
            total=total,
            by_role=parse_usage_map(raw.get("by_role")),
            by_model=parse_usage_map(raw.get("by_model")),
            by_harness=parsed_by_harness,
            by_node=parse_usage_map(raw.get("by_node")),
            member_watermarks=parse_usage_map(raw.get("member_watermarks")),
            pending_prenode_by_seat=parse_usage_map(raw.get("pending_prenode_by_seat")),
            subworkflow_by_node=subworkflow_by_node,
            members=members,
            sealed_members=sealed_members,
            live_members=live_members,
            unpriced_models=unpriced,
            active_seconds=active_seconds,
            experiment_seconds=max(0, int_field(raw, "experiment_seconds")),
            experiment_unit_seconds=max(0, int_field(raw, "experiment_unit_seconds")),
        )


def collect_subworkflow_usage_components(
    session_directory: Path,
    *,
    custom_pricing: Mapping[str, ModelPricing] | None = None,
    prefer_saved: bool = True,
) -> tuple[list[SubworkflowUsageComponent], int, int]:
    """Read attached subworkflow usage components without scanning sidecar dirs when `usage.json` exists.

    When `prefer_saved=True`, reads each child subworkflow's `<sub_dir>/runtime/usage.json` via
    `(mtime_ns, size)` caching (`read_saved_session_usage`) and falls back to a full transcript
    scan only when `usage.json` has not been written yet while live harness transcripts exist.
    """
    session_dir = session_directory.resolve()
    from forersi.workflow_runtimes.subworkflows import (
        discover_session_subworkflows,
        subworkflows_directory,
        subworkflows_record_path,
    )

    subworkflows: list[SubworkflowUsageComponent] = []
    exp_seconds = 0
    exp_unit_seconds = 0
    if not (
        subworkflows_directory(session_dir).is_dir()
        or subworkflows_record_path(session_dir).is_file()
    ):
        return subworkflows, 0, 0

    pricing_overrides = load_pricing_overrides() if custom_pricing is None else dict(custom_pricing)
    for binding in discover_session_subworkflows(session_dir):
        if binding.directory == session_dir or not binding.directory.is_dir():
            continue
        sub_summary: SessionUsageSummary | None = None
        if prefer_saved:
            sub_summary = read_saved_session_usage(binding.directory)
            if sub_summary is None:
                sub_harnesses = (
                    binding.directory
                    / WorkflowConfig.RUNTIME_DIR_NAME
                    / WorkflowConfig.HARNESSES_DIR_NAME
                )
                if sub_harnesses.is_dir():
                    sub_summary = collect_session_usage(
                        binding.directory,
                        custom_pricing=pricing_overrides,
                    )
                else:
                    sub_summary = SessionUsageSummary()
        else:
            sub_summary = collect_session_usage(
                binding.directory,
                custom_pricing=pricing_overrides,
            )
        exp_seconds += sub_summary.experiment_seconds
        exp_unit_seconds += sub_summary.experiment_unit_seconds
        subworkflows.append(
            SubworkflowUsageComponent(
                name=binding.name,
                node_id=binding.node_id,
                summary=sub_summary,
                workflow_name=binding.workflow_name,
            )
        )
    return subworkflows, exp_seconds, exp_unit_seconds


def collect_live_session_components(
    session_directory: Path,
    *,
    role_names: Iterable[str] | None = None,
    items: Sequence[ExplorationItem] | None = None,
    custom_pricing: Mapping[str, ModelPricing] | None = None,
    prefer_saved_subworkflows: bool = False,
) -> tuple[list[MemberUsage], list[SubworkflowUsageComponent], int, int]:
    """Scan raw live native member transcripts and nested subworkflows without mutating saved state."""
    session_dir = session_directory.resolve()
    role_lookup = {name.lower(): name for name in (role_names or ())}
    pricing_overrides = load_pricing_overrides() if custom_pricing is None else dict(custom_pricing)
    harnesses_root = (
        session_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.HARNESSES_DIR_NAME
    )
    live_members: list[MemberUsage] = []
    if harnesses_root.is_dir():
        pricing_sig = tuple(sorted(pricing_overrides.items()))
        role_sig = tuple(sorted(role_lookup.items()))
        for collector in (collect_pi_members, collect_claude_members):
            live_members.extend(
                collector(
                    harnesses_root,
                    role_lookup,
                    pricing_overrides,
                    pricing_sig=pricing_sig,
                )
            )
        live_members.extend(
            collect_codex_members(
                session_dir,
                harnesses_root,
                role_lookup,
                pricing_overrides,
                pricing_sig=pricing_sig,
            )
        )
        live_members.extend(
            collect_agy_members(
                harnesses_root,
                role_lookup,
                pricing_overrides,
                role_sig=role_sig,
                pricing_sig=pricing_sig,
            )
        )

    own_items = items
    if own_items is None:
        from forersi.workflow_runtimes.exploration_pool import (
            EXPLORATION_DB_FILENAME,
            EXPLORATIONS_DIR_NAME,
            ExplorationPool,
        )

        if (session_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME).is_file():
            with suppress(OSError, sqlite3.Error, ValueError):
                own_items = ExplorationPool(session_dir, read_only=True).list()
    exp_seconds, exp_unit_seconds = sum_experiment_compute(own_items, None)

    subworkflows, sub_exp_secs, sub_exp_unit_secs = collect_subworkflow_usage_components(
        session_dir,
        custom_pricing=pricing_overrides,
        prefer_saved=prefer_saved_subworkflows,
    )
    exp_seconds += sub_exp_secs
    exp_unit_seconds += sub_exp_unit_secs
    return live_members, subworkflows, exp_seconds, exp_unit_seconds


def collect_session_usage(
    session_directory: Path,
    *,
    role_names: Iterable[str] | None = None,
    active_seconds: float | None = None,
    items: Sequence[ExplorationItem] | None = None,
    custom_pricing: Mapping[str, ModelPricing] | None = None,
    by_node: Mapping[str, TokenUsage] | None = None,
    member_watermarks: Mapping[str, TokenUsage] | None = None,
) -> SessionUsageSummary:
    """Scan all harness member transcripts under `session_directory` and aggregate usage and cost.

    Called by `BaseWorkflow.collect_usage`, `TaskDefaultWorkflow.publish_task_report`, `SidecarWatchdogWorkflow`,
    and `WorkProgressApp` (read-only).

    Collection & deduplication flow:
        load saved `runtime/usage.json` (fallback for archived external transcripts)
            --> delegate per-adapter scans under `runtime/harnesses/{pi,claude,codex,agy}`:
                +-- `pi.usage`:          dedup by `(transcript, entry.id)`
                +-- `claude_code.usage`: dedup streaming chunks by `(transcript, message.id)`
                +-- `codex.usage`:       sum `total_token_usage` deltas across active & rotated rollouts
                +-- `antigravity.usage`: dedup `PLANNER_RESPONSE` by `(step_index, created_at)`
            --> keep richer of (live transcript usage, saved `runtime/usage.json` member entry)
            --> aggregate `total`, `by_role`, `by_model`, `unpriced_models`, & experiment unit-time
    """
    session_dir = session_directory.resolve()
    saved = read_saved_session_usage(session_dir)
    saved_members = (
        {(m.workgroup, m.agent, m.harness): m for m in saved.members} if saved is not None else {}
    )
    saved_sealed = (
        {(m.workgroup, m.agent, m.harness): m for m in saved.sealed_members}
        if saved is not None
        else {}
    )
    role_lookup = {name.lower(): name for name in (role_names or ())}
    pricing_overrides = load_pricing_overrides() if custom_pricing is None else dict(custom_pricing)

    # Stage 1: Collect live per-harness member usage records.
    harnesses_root = (
        session_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.HARNESSES_DIR_NAME
    )
    live_members: dict[tuple[str, str, str], MemberUsage] = {}
    if harnesses_root.is_dir():
        pricing_sig = tuple(sorted(pricing_overrides.items()))
        role_sig = tuple(sorted(role_lookup.items()))
        for collector in (collect_pi_members, collect_claude_members):
            for member in collector(
                harnesses_root,
                role_lookup,
                pricing_overrides,
                pricing_sig=pricing_sig,
            ):
                live_members[(member.workgroup, member.agent, member.harness)] = member
        for member in collect_codex_members(
            session_dir,
            harnesses_root,
            role_lookup,
            pricing_overrides,
            pricing_sig=pricing_sig,
        ):
            live_members[(member.workgroup, member.agent, member.harness)] = member
        for member in collect_agy_members(
            harnesses_root,
            role_lookup,
            pricing_overrides,
            role_sig=role_sig,
            pricing_sig=pricing_sig,
        ):
            live_members[(member.workgroup, member.agent, member.harness)] = member

    # Stage 2: Combine sealed discarded epochs with live transcripts, falling back to saved `usage.json`.
    merged_members: list[MemberUsage] = []
    for key in sorted(saved_members.keys() | live_members.keys() | saved_sealed.keys()):
        live, prior, sealed = (
            live_members.get(key),
            saved_members.get(key),
            saved_sealed.get(key),
        )
        if sealed is not None and live is not None:
            effective_live: MemberUsage | None = add_member_usage(sealed, live)
        else:
            effective_live = live if live is not None else sealed
        chosen = (
            effective_live
            if effective_live is not None
            and (
                prior is None
                or (
                    effective_live.usage.total_tokens,
                    effective_live.usage.priced_tokens,
                    effective_live.usage.cost_usd,
                )
                >= (prior.usage.total_tokens, prior.usage.priced_tokens, prior.usage.cost_usd)
            )
            else prior
        )
        if chosen is None or (chosen.usage.total_tokens <= 0 and chosen.usage.cost_usd <= 0.0):
            continue
        if (
            role_lookup
            and "/" not in chosen.workgroup
            and (resolved_role := infer_role_name(chosen.agent, role_lookup)) != chosen.role
        ):
            chosen = replace(chosen, role=resolved_role)
        merged_members.append(chosen)

    # Stage 3: Fold nested subworkflow transcripts (`<session>/subworkflows/<name>/`) and node spend.
    resolved_active = read_active_elapsed_seconds(session_dir, active_seconds, saved)
    own_items = items
    if own_items is None:
        from forersi.workflow_runtimes.exploration_pool import (
            EXPLORATION_DB_FILENAME,
            EXPLORATIONS_DIR_NAME,
            ExplorationPool,
        )

        if (session_dir / EXPLORATIONS_DIR_NAME / EXPLORATION_DB_FILENAME).is_file():
            with suppress(OSError, sqlite3.Error, ValueError):
                own_items = ExplorationPool(session_dir, read_only=True).list()
    exp_seconds, exp_unit_seconds = sum_experiment_compute(own_items, None)
    resolved_sub_by_node: dict[str, dict[str, TokenUsage]] = (
        {
            sub_name: dict(node_map)
            for sub_name, node_map in saved.subworkflow_by_node.items()
            if node_map
        }
        if saved is not None
        else {}
    )
    if saved is not None and not resolved_sub_by_node and saved.member_watermarks:
        for wm_key, wm_usage in saved.member_watermarks.items():
            if wm_key.startswith("subworkflow_node/") and (
                wm_usage.total_tokens > 0 or wm_usage.cost_usd > 0.0
            ):
                parts = wm_key.split("/", 2)
                if len(parts) == 3 and parts[1] and parts[2]:
                    resolved_sub_by_node.setdefault(parts[1], {})[parts[2]] = wm_usage
    saved_by_node = (
        dict(by_node) if by_node is not None else (dict(saved.by_node) if saved is not None else {})
    )
    prior_sub_totals_by_node: dict[str, TokenUsage] = defaultdict(TokenUsage)
    for node_map in resolved_sub_by_node.values():
        for nid, sub_usage in node_map.items():
            prior_sub_totals_by_node[nid] = prior_sub_totals_by_node[nid].add(sub_usage)
    base_by_node: dict[str, TokenUsage] = {}
    for nid, node_usage in saved_by_node.items():
        deducted = prior_sub_totals_by_node.get(nid)
        rem = _usage_remainder(node_usage, deducted) if deducted is not None else node_usage
        if rem.total_tokens > 0 or rem.cost_usd > 0.0:
            base_by_node[nid] = rem
    resolved_watermarks = (
        dict(member_watermarks)
        if member_watermarks is not None
        else (dict(saved.member_watermarks) if saved is not None else {})
    )
    from forersi.workflow_runtimes.subworkflows import (
        discover_session_subworkflows,
        subworkflows_directory,
        subworkflows_record_path,
    )

    has_subworkflows = (
        subworkflows_directory(session_dir).is_dir()
        or subworkflows_record_path(session_dir).is_file()
    )
    if has_subworkflows:
        merged_by_key = {(m.workgroup, m.agent, m.harness): m for m in merged_members}
        for binding in discover_session_subworkflows(session_dir):
            if binding.directory == session_dir or not binding.directory.is_dir():
                continue
            sub_summary = collect_session_usage(
                binding.directory,
                custom_pricing=pricing_overrides,
            )
            exp_seconds += sub_summary.experiment_seconds
            exp_unit_seconds += sub_summary.experiment_unit_seconds
            for sub_member in sub_summary.members:
                prefixed_wg = f"{binding.name}/{sub_member.workgroup}"
                sub_key = (prefixed_wg, sub_member.agent, sub_member.harness)
                existing_member = merged_by_key.get(sub_key)
                if existing_member is None or (
                    sub_member.usage.total_tokens,
                    sub_member.usage.priced_tokens,
                    sub_member.usage.cost_usd,
                ) >= (
                    existing_member.usage.total_tokens,
                    existing_member.usage.priced_tokens,
                    existing_member.usage.cost_usd,
                ):
                    merged_by_key[sub_key] = replace(sub_member, workgroup=prefixed_wg)
            if binding.node_id and (
                sub_summary.total.total_tokens > 0 or sub_summary.total.cost_usd > 0.0
            ):
                resolved_sub_by_node[binding.name] = {binding.node_id: sub_summary.total}
            elif (
                not binding.node_id
                and sub_summary.by_node
                and is_same_pool_node_sidecar(binding.name, binding.workflow_name)
            ):
                resolved_sub_by_node[binding.name] = {
                    str(nid).strip(): u
                    for nid, u in sub_summary.by_node.items()
                    if str(nid).strip() and (u.total_tokens > 0 or u.cost_usd > 0.0)
                }
        merged_members = list(merged_by_key.values())
    if saved is not None and not has_subworkflows:
        exp_seconds = max(exp_seconds, saved.experiment_seconds)
        exp_unit_seconds = max(exp_unit_seconds, saved.experiment_unit_seconds)

    resolved_by_node: dict[str, TokenUsage] = dict(base_by_node)
    for node_map in resolved_sub_by_node.values():
        for nid, sub_usage in node_map.items():
            resolved_by_node[nid] = resolved_by_node.get(nid, TokenUsage()).add(sub_usage)

    # Stage 4: Aggregate totals by role and model, and resolve runtime/experiment durations.
    return build_session_usage_summary(
        merged_members,
        by_node=resolved_by_node,
        member_watermarks=resolved_watermarks,
        pending_prenode_by_seat=saved.pending_prenode_by_seat if saved is not None else None,
        subworkflow_by_node=resolved_sub_by_node,
        sealed_members=saved.sealed_members if saved is not None else (),
        live_members=saved.live_members if saved is not None else (),
        active_seconds=resolved_active,
        experiment_seconds=exp_seconds,
        experiment_unit_seconds=exp_unit_seconds,
    )


def collect_single_member_usage(
    session_directory: Path,
    *,
    workgroup: str,
    agent: str,
    harness: str,
    role_names: Iterable[str] | None = None,
    custom_pricing: Mapping[str, ModelPricing] | None = None,
) -> MemberUsage | None:
    """Collect cumulative token usage and USD cost for one `(workgroup, agent, harness)` in O(1).

    Called by `BaseWorkflow.record_member_turn_usage` at the end of each agent turn so large
    sessions avoid scanning sibling transcripts on every settled turn while summing active and
    archived transcripts across `reset_conversation()` rotations.
    """
    session_dir = session_directory.resolve()
    harnesses_root = (
        session_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.HARNESSES_DIR_NAME
    )
    if not harnesses_root.is_dir():
        return None
    short_harness = normalize_short_harness(harness)
    role_lookup = {name.lower(): name for name in (role_names or ())}
    pricing_overrides = load_pricing_overrides() if custom_pricing is None else dict(custom_pricing)
    pricing_sig = tuple(sorted(pricing_overrides.items()))
    member_stem = encode_member_stem(workgroup, agent)

    if short_harness == "pi":
        return collect_single_pi_member(
            harnesses_root / "pi" / member_stem,
            workgroup,
            agent,
            role_lookup,
            pricing_overrides,
            pricing_sig=pricing_sig,
        )
    if short_harness == "claude":
        return collect_single_claude_member(
            harnesses_root / "claude",
            member_stem,
            workgroup,
            agent,
            role_lookup,
            pricing_overrides,
            pricing_sig=pricing_sig,
        )
    if short_harness == "codex":
        return collect_single_codex_member(
            session_dir,
            harnesses_root / "codex",
            member_stem,
            workgroup,
            agent,
            role_lookup,
            pricing_overrides,
            pricing_sig=pricing_sig,
        )
    if short_harness == "agy":
        return collect_single_agy_member(
            harnesses_root / "agy",
            member_stem,
            workgroup,
            agent,
            role_lookup,
            pricing_overrides,
            pricing_sig=pricing_sig,
        )
    return None


def build_session_usage_summary(
    members: Sequence[MemberUsage],
    *,
    by_node: Mapping[str, TokenUsage] | None = None,
    member_watermarks: Mapping[str, TokenUsage] | None = None,
    pending_prenode_by_seat: Mapping[str, TokenUsage] | None = None,
    subworkflow_by_node: Mapping[str, Mapping[str, TokenUsage]] | None = None,
    sealed_members: Sequence[MemberUsage] = (),
    live_members: Sequence[MemberUsage] = (),
    active_seconds: float | None = None,
    experiment_seconds: int = 0,
    experiment_unit_seconds: int = 0,
) -> SessionUsageSummary:
    """Aggregate `members` into an immutable `SessionUsageSummary` without touching disk."""
    deduped_by_key: dict[tuple[str, str, str], MemberUsage] = {}
    for candidate in members:
        norm_harness = (
            candidate.harness
            if candidate.harness.startswith("ephemeral:")
            else normalize_short_harness(candidate.harness)
        )
        normalized_candidate = (
            candidate
            if norm_harness == candidate.harness
            else replace(candidate, harness=norm_harness)
        )
        key = (
            normalized_candidate.workgroup,
            normalized_candidate.agent,
            normalized_candidate.harness,
        )
        prior = deduped_by_key.get(key)
        if prior is None or (
            normalized_candidate.usage.total_tokens,
            normalized_candidate.usage.priced_tokens,
            normalized_candidate.usage.cost_usd,
        ) >= (prior.usage.total_tokens, prior.usage.priced_tokens, prior.usage.cost_usd):
            deduped_by_key[key] = normalized_candidate
    ordered_members = sorted(
        deduped_by_key.values(), key=lambda m: (m.workgroup, m.agent, m.harness)
    )
    total = TokenUsage()
    by_role: dict[str, TokenUsage] = defaultdict(TokenUsage)
    by_model: dict[str, TokenUsage] = defaultdict(TokenUsage)
    by_harness: dict[str, TokenUsage] = defaultdict(TokenUsage)
    unpriced_models: set[str] = set()
    for member in ordered_members:
        total = total.add(member.usage)
        by_role[member.role] = by_role[member.role].add(member.usage)
        harness_key = normalize_budget_harness_key(member.harness.removeprefix("ephemeral:"))
        by_harness[harness_key] = by_harness[harness_key].add(member.usage)
        for model_name, model_usage in member.by_model.items():
            by_model[model_name] = by_model[model_name].add(model_usage)
            if model_usage.unpriced_tokens > 0:
                unpriced_models.add(model_name)
    clean_pending_prenode = {
        seat: usage
        for seat, usage in (pending_prenode_by_seat or {}).items()
        if seat and (usage.total_tokens > 0 or usage.cost_usd > 0.0)
    }
    clean_sub_by_node = {
        sub_name: {
            nid: usage
            for nid, usage in node_map.items()
            if nid and (usage.total_tokens > 0 or usage.cost_usd > 0.0)
        }
        for sub_name, node_map in (subworkflow_by_node or {}).items()
        if sub_name
    }
    clean_sub_by_node = {k: v for k, v in clean_sub_by_node.items() if v}
    return SessionUsageSummary(
        total=total,
        by_role=sort_usage_map(by_role),
        by_model=sort_usage_map(by_model),
        by_harness=sort_usage_map(by_harness),
        by_node=sort_usage_map(dict(by_node or {})),
        member_watermarks=dict(member_watermarks or {}),
        pending_prenode_by_seat=clean_pending_prenode,
        subworkflow_by_node=clean_sub_by_node,
        members=tuple(ordered_members),
        sealed_members=tuple(sealed_members),
        live_members=tuple(live_members),
        unpriced_models=tuple(sorted(unpriced_models)),
        active_seconds=active_seconds,
        experiment_seconds=experiment_seconds,
        experiment_unit_seconds=experiment_unit_seconds,
    )


def session_overhead_usage(summary: SessionUsageSummary) -> TokenUsage:
    """Return unattributed session-level usage (`total - sum(by_node)`, e.g. Coordinator/Watchdog/study)."""
    attributed = TokenUsage()
    for node_usage in summary.by_node.values():
        attributed = attributed.add(node_usage)
    return _usage_remainder(summary.total, attributed)


def latest_member_prompt_tokens(
    session_directory: Path,
    workgroup_name: str,
    agent_name: str,
    harness: str,
) -> int:
    """Return the active native conversation's latest single-call prompt size in tokens, or `0`.

    Inspects only the active conversation binding so a freshly reset member immediately reports `0`.
    """
    short = normalize_short_harness(harness)
    session_dir = session_directory.resolve()
    harnesses_root = (
        session_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.HARNESSES_DIR_NAME
    )
    stem = encode_member_stem(workgroup_name, agent_name)
    if short == "pi":
        return latest_pi_prompt_tokens(harnesses_root / "pi" / stem)
    if short == "claude":
        return latest_claude_prompt_tokens(harnesses_root / "claude", stem)
    if short == "codex":
        return latest_codex_prompt_tokens(session_dir, harnesses_root / "codex", stem)
    if short == "agy":
        return latest_agy_prompt_tokens(harnesses_root / "agy", stem)
    return 0


_SAVED_USAGE_CACHE_LOCK = threading.Lock()
_SAVED_USAGE_CACHE: OrderedDict[Path, tuple[tuple[int, int], SessionUsageSummary]] = OrderedDict()


def save_session_usage(session_directory: Path, summary: SessionUsageSummary) -> Path:
    """Persist `summary` atomically to `<session>/runtime/usage.json`."""
    path = usage_record_path(session_directory)
    write_private_text(path, json.dumps(summary.to_dict(), indent=2, ensure_ascii=False) + "\n")
    with suppress(OSError):
        st = path.stat()
        with _SAVED_USAGE_CACHE_LOCK:
            _SAVED_USAGE_CACHE[path] = ((st.st_mtime_ns, st.st_size), summary)
            _SAVED_USAGE_CACHE.move_to_end(path)
            while len(_SAVED_USAGE_CACHE) > 256:
                _SAVED_USAGE_CACHE.popitem(last=False)
    return path


def read_saved_session_usage(session_directory: Path) -> SessionUsageSummary | None:
    """Read `<session>/runtime/usage.json` with `(mtime_ns, size)` caching, or `None` if absent."""
    path = usage_record_path(session_directory)
    try:
        st = path.stat()
    except OSError:
        return None
    sig = (st.st_mtime_ns, st.st_size)
    with _SAVED_USAGE_CACHE_LOCK:
        cached = _SAVED_USAGE_CACHE.get(path)
        if cached is not None and cached[0] == sig:
            _SAVED_USAGE_CACHE.move_to_end(path)
            return cached[1]
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(raw, dict):
        return None
    parsed = SessionUsageSummary.from_dict(raw)
    with _SAVED_USAGE_CACHE_LOCK:
        _SAVED_USAGE_CACHE[path] = (sig, parsed)
        _SAVED_USAGE_CACHE.move_to_end(path)
        while len(_SAVED_USAGE_CACHE) > 256:
            _SAVED_USAGE_CACHE.popitem(last=False)
    return parsed


def read_fast_initial_session_usage(
    session_directory: Path,
    *,
    items: Sequence[ExplorationItem] | None = None,
) -> SessionUsageSummary | None:
    """Return a `<1ms` initial `SessionUsageSummary` from `runtime/usage.json` + live elapsed clock."""
    session_dir = session_directory.resolve()
    saved = read_saved_session_usage(session_dir)
    if saved is None or saved.is_empty:
        return None
    active_secs = read_active_elapsed_seconds(session_dir, None, saved)
    exp_secs, exp_unit_secs = sum_experiment_compute(items, saved)
    return replace(
        saved,
        active_seconds=active_secs,
        experiment_seconds=exp_secs,
        experiment_unit_seconds=exp_unit_secs,
    )


def usage_record_path(session_directory: Path) -> Path:
    """Return `<session>/runtime/usage.json`."""
    return (
        session_directory.resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.USAGE_RECORD_NAME
    )


def format_token_count(tokens: int) -> str:
    """Format `tokens` compactly (`0`, `850`, `42.5K`, `3.18M`, `1.04B`)."""
    if tokens >= 1_000_000_000:
        return f"{tokens / 1_000_000_000:.2f}B"
    if tokens >= 1_000_000:
        return f"{tokens / 1_000_000:.2f}M" if tokens < 10_000_000 else f"{tokens / 1_000_000:.1f}M"
    if tokens >= 1_000:
        return f"{tokens / 1_000:.1f}K" if tokens < 100_000 else f"{tokens / 1_000:.0f}K"
    return str(tokens)


def format_usd(amount: float, *, partial: bool = False) -> str:
    """Format USD cost clearly (`$0.00`, `$0.0042`, `$0.42`, `$1,280.00`), appending `+` if `partial`."""
    suffix = "+" if partial else ""
    if amount <= 0.0:
        return f"$0.00{suffix}"
    if amount < 0.01:
        return f"${amount:.4f}{suffix}" if amount < 0.001 else f"${amount:.3f}{suffix}"
    return f"${amount:,.2f}{suffix}"


def normalize_short_harness(harness: str) -> str:
    """Map canonical/alias harness names onto storage keys (`pi`, `claude`, `codex`, `agy`)."""
    cleaned = harness.strip().lower()
    if cleaned == "antigravity":
        return "agy"
    if cleaned == "claude_code":
        return "claude"
    return cleaned


def read_active_elapsed_seconds(
    session_dir: Path,
    explicit_seconds: float | None,
    saved: SessionUsageSummary | None,
) -> float | None:
    """Resolve active runtime seconds from `explicit_seconds`, `task/elapsed.json`, or `saved`."""
    if explicit_seconds is not None:
        return explicit_seconds
    elapsed_file = session_dir / WorkflowConfig.RUNTIME_DIR_NAME / "task" / "elapsed.json"
    if elapsed_file.is_file():
        try:
            raw_elapsed = json.loads(elapsed_file.read_text(encoding="utf-8")).get(
                "elapsed_seconds"
            )
            if isinstance(raw_elapsed, (int, float)) and raw_elapsed > 0:
                return float(raw_elapsed)
        except (OSError, ValueError):
            pass
    return saved.active_seconds if saved is not None else None


def sum_experiment_compute(
    items: Sequence[ExplorationItem] | None,
    saved: SessionUsageSummary | None,
) -> tuple[int, int]:
    """Return `(wall_seconds, unit_seconds)` across `items`, preserving higher `saved` totals."""
    wall_seconds = 0
    unit_seconds = 0
    if items is not None:
        for item in items:
            item_secs = item.total_experiment_seconds()
            if item_secs > 0:
                wall_seconds += item_secs
                unit_seconds += item.total_experiment_unit_seconds()
    if saved is not None:
        wall_seconds = max(wall_seconds, saved.experiment_seconds)
        unit_seconds = max(unit_seconds, saved.experiment_unit_seconds)
    return (wall_seconds, unit_seconds)
