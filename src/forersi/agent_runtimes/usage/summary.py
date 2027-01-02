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
    encode_member_stem,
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
            "by_role": {k: u.to_dict() for k, u in self.by_role.items()},
            "by_model": {k: u.to_dict() for k, u in self.by_model.items()},
            "by_harness": {k: u.to_dict() for k, u in self.by_harness.items()},
            "members": [m.to_dict() for m in self.members],
            "unpriced_models": list(self.unpriced_models),
            "active_seconds": (
                round(self.active_seconds, 3) if self.active_seconds is not None else None
            ),
            "experiment_seconds": self.experiment_seconds,
            "experiment_unit_seconds": self.experiment_unit_seconds,
        }
        if self.by_node:
            payload["by_node"] = {k: u.to_dict() for k, u in self.by_node.items()}
        if self.pending_prenode_by_seat:
            payload["pending_prenode_by_seat"] = {
                k: u.to_dict() for k, u in self.pending_prenode_by_seat.items()
            }
        if self.subworkflow_by_node:
            payload["subworkflow_by_node"] = {
                sub: {nid: u.to_dict() for nid, u in nmap.items()}
                for sub, nmap in self.subworkflow_by_node.items()
                if nmap
            }
        if self.sealed_members:
            payload["sealed_members"] = [m.to_dict() for m in self.sealed_members]
            if self.live_members:
                payload["live_members"] = [m.to_dict() for m in self.live_members]
        return payload

    @classmethod
    def from_dict(cls, raw: Mapping[str, object]) -> SessionUsageSummary:
        """Deserialize a `SessionUsageSummary` mapping from `runtime/usage.json`."""

        def _parse_members(key: str) -> tuple[MemberUsage, ...]:
            items = raw.get(key)
            return (
                tuple(MemberUsage.from_dict(e) for e in items if isinstance(e, Mapping))
                if isinstance(items, list)
                else ()
            )

        raw_total = raw.get("total")
        members = _parse_members("members")
        subworkflow_by_node: dict[str, dict[str, TokenUsage]] = {}
        if isinstance(raw_sub := raw.get("subworkflow_by_node"), Mapping):
            for sub_name, raw_nmap in raw_sub.items():
                if isinstance(sub_name, str) and sub_name and (parsed := parse_usage_map(raw_nmap)):
                    subworkflow_by_node[sub_name] = parsed
        raw_unpriced = raw.get("unpriced_models")
        raw_active = raw.get("active_seconds")
        raw_by_harness = parse_usage_map(raw.get("by_harness"))
        if raw_by_harness:
            parsed_by_harness = normalize_harness_usage_map(raw_by_harness)
        elif members:
            agg: dict[str, TokenUsage] = defaultdict(TokenUsage)
            for m in members:
                hk = normalize_budget_harness_key(m.harness.removeprefix("ephemeral:"))
                agg[hk] = agg[hk].add(m.usage)
            parsed_by_harness = sort_usage_map(agg)
        else:
            parsed_by_harness = {}
        return cls(
            total=TokenUsage.from_dict(raw_total)
            if isinstance(raw_total, Mapping)
            else TokenUsage(),
            by_role=parse_usage_map(raw.get("by_role")),
            by_model=parse_usage_map(raw.get("by_model")),
            by_harness=parsed_by_harness,
            by_node=parse_usage_map(raw.get("by_node")),
            pending_prenode_by_seat=parse_usage_map(raw.get("pending_prenode_by_seat")),
            subworkflow_by_node=subworkflow_by_node,
            members=members,
            sealed_members=_parse_members("sealed_members"),
            live_members=_parse_members("live_members"),
            unpriced_models=(
                tuple(str(m) for m in raw_unpriced if isinstance(m, str) and m)
                if isinstance(raw_unpriced, list)
                else ()
            ),
            active_seconds=(
                float(raw_active)
                if isinstance(raw_active, (int, float)) and raw_active >= 0
                else None
            ),
            experiment_seconds=max(0, int_field(raw, "experiment_seconds")),
            experiment_unit_seconds=max(0, int_field(raw, "experiment_unit_seconds")),
        )


def collect_subworkflow_usage_components(
    session_directory: Path,
    *,
    custom_pricing: Mapping[str, ModelPricing] | None = None,
    prefer_saved: bool = True,
) -> tuple[list[SubworkflowUsageComponent], int, int]:
    """Read attached subworkflow usage components, preferring `(mtime_ns, size)`-cached `usage.json`."""
    session_dir = session_directory.resolve()
    from forersi.workflow_runtimes.subworkflows import (
        discover_session_subworkflows,
        subworkflows_directory,
        subworkflows_record_path,
    )

    if not (
        subworkflows_directory(session_dir).is_dir()
        or subworkflows_record_path(session_dir).is_file()
    ):
        return [], 0, 0

    pricing_overrides = load_pricing_overrides() if custom_pricing is None else dict(custom_pricing)
    subworkflows: list[SubworkflowUsageComponent] = []
    exp_seconds = 0
    exp_unit_seconds = 0
    for binding in discover_session_subworkflows(session_dir):
        if binding.directory == session_dir or not binding.directory.is_dir():
            continue
        sub_summary = read_saved_session_usage(binding.directory) if prefer_saved else None
        if sub_summary is None:
            sub_harnesses = (
                binding.directory
                / WorkflowConfig.RUNTIME_DIR_NAME
                / WorkflowConfig.HARNESSES_DIR_NAME
            )
            sub_summary = (
                collect_session_usage(binding.directory, custom_pricing=pricing_overrides)
                if (not prefer_saved or sub_harnesses.is_dir())
                else SessionUsageSummary()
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
                collector(harnesses_root, role_lookup, pricing_overrides, pricing_sig=pricing_sig)
            )
        live_members.extend(
            collect_codex_members(
                session_dir, harnesses_root, role_lookup, pricing_overrides, pricing_sig=pricing_sig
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
        session_dir, custom_pricing=pricing_overrides, prefer_saved=prefer_saved_subworkflows
    )
    return (
        live_members,
        subworkflows,
        exp_seconds + sub_exp_secs,
        exp_unit_seconds + sub_exp_unit_secs,
    )


def collect_session_usage(
    session_directory: Path,
    *,
    role_names: Iterable[str] | None = None,
    active_seconds: float | None = None,
    items: Sequence[ExplorationItem] | None = None,
    custom_pricing: Mapping[str, ModelPricing] | None = None,
    by_node: Mapping[str, TokenUsage] | None = None,
) -> SessionUsageSummary:
    """Scan all harness member transcripts under `session_directory` and aggregate usage and cost."""
    from forersi.agent_runtimes.usage.ledger import UsageLedger

    session_dir = session_directory.resolve()
    saved = read_saved_session_usage(session_dir)
    if by_node is not None:
        saved = (
            replace(saved, by_node=dict(by_node))
            if saved is not None
            else SessionUsageSummary(by_node=dict(by_node))
        )
    live_members, subworkflows, exp_seconds, exp_unit_seconds = collect_live_session_components(
        session_dir,
        role_names=role_names,
        items=items,
        custom_pricing=custom_pricing,
        prefer_saved_subworkflows=False,
    )
    ledger = UsageLedger()
    if saved is not None:
        ledger.hydrate_saved(saved)
    return ledger.reconcile_collected_components(
        live_members,
        subworkflows=subworkflows,
        role_lookup={name.lower(): name for name in (role_names or ())},
        active_seconds=read_active_elapsed_seconds(session_dir, active_seconds, saved),
        experiment_seconds=exp_seconds,
        experiment_unit_seconds=exp_unit_seconds,
        commit_native_members=True,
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
    """Collect cumulative token usage and USD cost for one `(workgroup, agent, harness)` in O(1)."""
    session_dir = session_directory.resolve()
    harnesses_root = (
        session_dir / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.HARNESSES_DIR_NAME
    )
    if not harnesses_root.is_dir():
        return None
    short = normalize_short_harness(harness)
    role_lookup = {name.lower(): name for name in (role_names or ())}
    pricing = load_pricing_overrides() if custom_pricing is None else dict(custom_pricing)
    psig = tuple(sorted(pricing.items()))
    stem = encode_member_stem(workgroup, agent)

    if short == "pi":
        return collect_single_pi_member(
            harnesses_root / "pi" / stem, workgroup, agent, role_lookup, pricing, pricing_sig=psig
        )
    if short == "claude":
        return collect_single_claude_member(
            harnesses_root / "claude",
            stem,
            workgroup,
            agent,
            role_lookup,
            pricing,
            pricing_sig=psig,
        )
    if short == "codex":
        return collect_single_codex_member(
            session_dir,
            harnesses_root / "codex",
            stem,
            workgroup,
            agent,
            role_lookup,
            pricing,
            pricing_sig=psig,
        )
    if short == "agy":
        return collect_single_agy_member(
            harnesses_root / "agy", stem, workgroup, agent, role_lookup, pricing, pricing_sig=psig
        )
    return None


def build_session_usage_summary(
    members: Sequence[MemberUsage],
    *,
    by_node: Mapping[str, TokenUsage] | None = None,
    pending_prenode_by_seat: Mapping[str, TokenUsage] | None = None,
    subworkflow_by_node: Mapping[str, Mapping[str, TokenUsage]] | None = None,
    sealed_members: Sequence[MemberUsage] = (),
    live_members: Sequence[MemberUsage] = (),
    active_seconds: float | None = None,
    experiment_seconds: int = 0,
    experiment_unit_seconds: int = 0,
) -> SessionUsageSummary:
    """Aggregate `members` into an immutable `SessionUsageSummary` without touching disk."""
    deduped: dict[tuple[str, str, str], MemberUsage] = {}
    for cand in members:
        nh = (
            cand.harness
            if cand.harness.startswith("ephemeral:")
            else normalize_short_harness(cand.harness)
        )
        norm = cand if nh == cand.harness else replace(cand, harness=nh)
        key = (norm.workgroup, norm.agent, norm.harness)
        prior = deduped.get(key)
        if prior is None or norm.usage.rank >= prior.usage.rank:
            deduped[key] = norm

    ordered_members = sorted(deduped.values(), key=lambda m: (m.workgroup, m.agent, m.harness))
    total = TokenUsage()
    by_role: dict[str, TokenUsage] = defaultdict(TokenUsage)
    by_model: dict[str, TokenUsage] = defaultdict(TokenUsage)
    by_harness: dict[str, TokenUsage] = defaultdict(TokenUsage)
    unpriced_models: set[str] = set()
    for member in ordered_members:
        total = total.add(member.usage)
        by_role[member.role] = by_role[member.role].add(member.usage)
        hk = normalize_budget_harness_key(member.harness.removeprefix("ephemeral:"))
        by_harness[hk] = by_harness[hk].add(member.usage)
        for model_name, model_usage in member.by_model.items():
            by_model[model_name] = by_model[model_name].add(model_usage)
            if model_usage.unpriced_tokens > 0:
                unpriced_models.add(model_name)

    clean_prenode = {s: u for s, u in (pending_prenode_by_seat or {}).items() if s and u.is_nonzero}
    clean_sub = {
        sub: clean_map
        for sub, nmap in (subworkflow_by_node or {}).items()
        if sub and (clean_map := {nid: u for nid, u in nmap.items() if nid and u.is_nonzero})
    }
    return SessionUsageSummary(
        total=total,
        by_role=sort_usage_map(by_role),
        by_model=sort_usage_map(by_model),
        by_harness=sort_usage_map(by_harness),
        by_node=sort_usage_map(dict(by_node or {})),
        pending_prenode_by_seat=clean_prenode,
        subworkflow_by_node=clean_sub,
        members=tuple(ordered_members),
        sealed_members=tuple(sealed_members),
        live_members=tuple(live_members),
        unpriced_models=tuple(sorted(unpriced_models)),
        active_seconds=active_seconds,
        experiment_seconds=experiment_seconds,
        experiment_unit_seconds=experiment_unit_seconds,
    )


def session_overhead_usage(summary: SessionUsageSummary) -> TokenUsage:
    """Return unattributed session-level usage (`total - sum(by_node)`)."""
    attributed = TokenUsage()
    for node_usage in summary.by_node.values():
        attributed = attributed.add(node_usage)
    return summary.total.subtract_clamped(attributed)


def latest_member_prompt_tokens(
    session_directory: Path,
    workgroup_name: str,
    agent_name: str,
    harness: str,
) -> int:
    """Return the active native conversation's latest single-call prompt size in tokens, or `0`."""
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
    exp_secs, exp_unit_secs = sum_experiment_compute(items, saved)
    return replace(
        saved,
        active_seconds=read_active_elapsed_seconds(session_dir, None, saved),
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
    return (
        "agy" if cleaned == "antigravity" else ("claude" if cleaned == "claude_code" else cleaned)
    )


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
        with suppress(OSError, ValueError):
            raw_elapsed = json.loads(elapsed_file.read_text(encoding="utf-8")).get(
                "elapsed_seconds"
            )
            if isinstance(raw_elapsed, (int, float)) and raw_elapsed > 0:
                return float(raw_elapsed)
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
            if (item_secs := item.total_experiment_seconds()) > 0:
                wall_seconds += item_secs
                unit_seconds += item.total_experiment_unit_seconds()
    if saved is not None:
        wall_seconds = max(wall_seconds, saved.experiment_seconds)
        unit_seconds = max(unit_seconds, saved.experiment_unit_seconds)
    return (wall_seconds, unit_seconds)
