# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single replace-by-key immutable-snapshot usage ledger for one workflow session.

Every token and USD figure in a live workflow session is derived purely by summing immutable
`TokenUsage` records stored in one `UsageLedger` (zero mutable delta `subtract()` accounting):
  - Live native member epochs are stored by `(scope="live", workgroup, agent, harness, "active", model)`
    and replaced in full whenever a richer snapshot or retroactive ACP `.cost.json` / `pricing.toml`
    enrichment arrives, eliminating `priced + unpriced == 2T` double-counting by construction.
  - Discarded Turn-1 epochs (`seal_discarded_member`) move active records under `"sealed:<n>"`
    so subsequent turns start fresh at `"active"` and sum monotonically on top of sealed spend.
  - Ephemeral `delegate_subagent` calls record immutable `"call:<n>"` entries directly.
  - Attached subworkflows replace their `scope="subworkflow", epoch=<sub_name>` records and node
    slices atomically from each child's latest `SessionUsageSummary`.
"""

from __future__ import annotations

import threading
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Literal

from forersi.agent_runtimes.usage.store import (
    MemberUsage,
    PromptTokenTrace,
    TokenUsage,
    infer_role_name,
)
from forersi.agent_runtimes.usage.summary import (
    SessionUsageSummary,
    SubworkflowUsageComponent,
    build_session_usage_summary,
    collect_live_session_components,
    is_same_pool_node_sidecar,
    normalize_short_harness,
    read_saved_session_usage,
)
from forersi.agent_runtimes.usage.transcript_heritage import resolve_logical_seat_identity

__all__ = [
    "UsageLedger",
    "UsageRecordKey",
]

LedgerEntryKind = Literal["baseline", "turn", "discarded", "ephemeral", "subworkflow"]
RecordScope = Literal["live", "sealed", "ephemeral", "subworkflow"]
NodeSliceScope = Literal["live", "sealed", "ephemeral", "subworkflow", "subworkflow_node", "legacy"]
NodeTargetKind = Literal["node", "prenode"]


@dataclass(frozen=True, slots=True)
class UsageRecordKey:
    """Natural replace-by-key coordinate for an immutable `TokenUsage` record."""

    scope: RecordScope
    workgroup: str
    agent: str
    harness: str
    epoch: str
    model: str


@dataclass(frozen=True, slots=True)
class _NodeSliceKey:
    """Natural replace-by-key coordinate for a node or pre-node `TokenUsage` attribution slice."""

    scope: NodeSliceScope
    source: str
    epoch: str
    target_kind: NodeTargetKind
    target_id: str


@dataclass(frozen=True, slots=True)
class _MemberMeta:
    """Role, model ordering, and live prompt traces associated with one `(workgroup, agent, harness)`."""

    role: str
    model_order: tuple[str, ...] = ()
    active_prompt_trace: PromptTokenTrace | None = None
    root_prompt_traces: tuple[PromptTokenTrace, ...] = ()


def _norm_harness(harness: str) -> str:
    return harness if harness.startswith("ephemeral:") else normalize_short_harness(harness)


def _member_source_id(workgroup: str, agent: str, harness: str) -> str:
    return f"{workgroup}/{agent}/{harness}"


def _usage_rank(usage: TokenUsage) -> tuple[int, int, float, int]:
    return (usage.total_tokens, usage.priced_tokens, usage.cost_usd, usage.turns)


def _member_model_map(member: MemberUsage, norm_h: str) -> dict[str, TokenUsage]:
    if member.by_model:
        return {
            model: usage
            for model, usage in member.by_model.items()
            if usage.total_tokens > 0 or usage.cost_usd > 0.0
        }
    if member.usage.total_tokens > 0 or member.usage.cost_usd > 0.0:
        fallback_model = member.models[0] if member.models else f"{norm_h}:default"
        return {fallback_model: member.usage}
    return {}


def _sum_usages(usages: Iterable[TokenUsage]) -> TokenUsage:
    total = TokenUsage()
    for item in usages:
        total = total.add(item)
    return total


def _deduct_for_legacy_hydration(total: TokenUsage, deducted: TokenUsage) -> TokenUsage:
    """Compute non-negative remainder once when hydrating legacy pre-redesign `usage.json` files."""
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


class UsageLedger:
    """Thread-safe replace-by-key immutable-snapshot usage ledger for one workflow session."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._load_lock = threading.Lock()
        self._loaded: bool = False
        self._records: dict[UsageRecordKey, TokenUsage] = {}
        self._member_meta: dict[tuple[str, str, str], _MemberMeta] = {}
        self._node_slices: dict[_NodeSliceKey, TokenUsage] = {}
        self._sealed_seq: int = 0
        self._ephemeral_seq: int = 0
        self._active_seconds: float | None = None
        self._experiment_seconds: int = 0
        self._experiment_unit_seconds: int = 0
        self._cached_summary: SessionUsageSummary | None = None

    # ------------------------------------------------------------------
    # Read-only projections
    # ------------------------------------------------------------------

    @property
    def cached_summary(self) -> SessionUsageSummary | None:
        """Return the latest projected `SessionUsageSummary`, or `None` before any usage exists."""
        with self._lock:
            return self._cached_summary

    def member_usage(self, workgroup: str, agent: str, harness: str) -> MemberUsage | None:
        """Return accumulated `MemberUsage` for `(workgroup, agent, harness)`, or `None`."""
        mkey = (workgroup, agent, _norm_harness(harness))
        with self._lock:
            return self._aggregate_single_member_locked(self._records, mkey)

    def iter_member_usages(self) -> tuple[MemberUsage, ...]:
        """Return all member usage projections currently recorded in this ledger."""
        with self._lock:
            return self._aggregate_members_locked(self._records)

    def summary(
        self,
        *,
        active_seconds: float | None = None,
        experiment_seconds: int | None = None,
        experiment_unit_seconds: int | None = None,
    ) -> SessionUsageSummary:
        """Project the current committed ledger into an immutable `SessionUsageSummary`."""
        with self._lock:
            return self._project_locked(
                active_seconds=active_seconds,
                experiment_seconds=experiment_seconds,
                experiment_unit_seconds=experiment_unit_seconds,
            )

    # ------------------------------------------------------------------
    # Initialization and replace-by-key mutations
    # ------------------------------------------------------------------

    def ensure_loaded(
        self,
        session_directory: Path,
        *,
        resume: bool = False,
        role_names: Iterable[str] = (),
    ) -> None:
        """Hydrate persisted `runtime/usage.json` once, seeding pre-crash baselines on resume."""
        with self._lock:
            if self._loaded:
                return
        with self._load_lock:
            with self._lock:
                if self._loaded:
                    return
                saved = read_saved_session_usage(session_directory)
                if saved is not None:
                    self._hydrate_from_saved_locked(saved)
            if resume:
                live_members, subworkflows, exp_secs, exp_unit_secs = (
                    collect_live_session_components(
                        session_directory,
                        role_names=role_names,
                    )
                )
                self.reconcile_collected_components(
                    live_members,
                    subworkflows=subworkflows,
                    experiment_seconds=exp_secs,
                    experiment_unit_seconds=exp_unit_secs,
                    commit_native_members=True,
                    kind="baseline",
                )
            with self._lock:
                self._loaded = True

    def record_member_snapshot(
        self,
        live_member: MemberUsage,
        *,
        node_ids: Sequence[str] = (),
        active_seconds: float | None = None,
        kind: LedgerEntryKind = "turn",
    ) -> tuple[TokenUsage, SessionUsageSummary]:
        """Replace `live_member`'s active-epoch records by key and update node attribution."""
        with self._lock:
            delta = self._replace_live_member_locked(
                live_member,
                node_ids=node_ids,
                track_prenode=kind in ("turn", "discarded", "ephemeral"),
            )
            projected = self._project_locked(active_seconds=active_seconds)
            return delta, projected

    def seal_discarded_member(
        self,
        *,
        workgroup: str,
        agent: str,
        harness: str,
        role: str,
        live_member: MemberUsage | None = None,
        node_ids: Sequence[str] = (),
        active_seconds: float | None = None,
    ) -> tuple[TokenUsage, SessionUsageSummary]:
        """Flush any remaining live snapshot, freeze its records under `sealed:<n>`, and clear `active`."""
        norm_h = _norm_harness(harness)
        mkey = (workgroup, agent, norm_h)
        source_id = _member_source_id(workgroup, agent, norm_h)
        with self._lock:
            delta = TokenUsage()
            if live_member is not None:
                delta = self._replace_live_member_locked(
                    live_member,
                    node_ids=node_ids,
                    track_prenode=True,
                )
            active_keys = [
                k
                for k in self._records
                if k.scope == "live"
                and k.workgroup == workgroup
                and k.agent == agent
                and k.harness == norm_h
                and k.epoch == "active"
            ]
            if active_keys:
                epoch_tag = f"sealed:{self._sealed_seq}"
                self._sealed_seq += 1
                for old_key in active_keys:
                    val = self._records.pop(old_key)
                    if val.total_tokens > 0 or val.cost_usd > 0.0:
                        self._records[
                            UsageRecordKey(
                                scope="sealed",
                                workgroup=workgroup,
                                agent=agent,
                                harness=norm_h,
                                epoch=epoch_tag,
                                model=old_key.model,
                            )
                        ] = val
                active_slice_keys = [
                    sk
                    for sk in self._node_slices
                    if sk.scope == "live" and sk.source == source_id and sk.epoch == "active"
                ]
                for old_sk in active_slice_keys:
                    sval = self._node_slices.pop(old_sk)
                    self._node_slices[
                        _NodeSliceKey(
                            scope="sealed",
                            source=source_id,
                            epoch=epoch_tag,
                            target_kind=old_sk.target_kind,
                            target_id=old_sk.target_id,
                        )
                    ] = sval
                meta = self._member_meta.get(mkey)
                if meta is None:
                    self._member_meta[mkey] = _MemberMeta(role=role)
            projected = self._project_locked(active_seconds=active_seconds)
            return delta, projected

    def record_ephemeral(
        self,
        *,
        workgroup: str,
        agent: str,
        role: str,
        harness: str,
        model_label: str,
        call_usage: TokenUsage,
        node_ids: Sequence[str] = (),
        active_seconds: float | None = None,
    ) -> SessionUsageSummary:
        """Record one immutable headless `delegate_subagent` call entry in the ledger."""
        eph_harness = harness if harness.startswith("ephemeral:") else f"ephemeral:{harness}"
        clean_nodes = tuple(dict.fromkeys(nid for nid in node_ids if nid))
        with self._lock:
            if call_usage.total_tokens > 0 or call_usage.cost_usd > 0.0:
                call_epoch = f"call:{self._ephemeral_seq}"
                self._ephemeral_seq += 1
                mkey = (workgroup, agent, eph_harness)
                self._update_member_meta_locked(
                    mkey,
                    role=role,
                    models=(model_label,),
                    prompt_source=None,
                )
                self._records[
                    UsageRecordKey(
                        scope="ephemeral",
                        workgroup=workgroup,
                        agent=agent,
                        harness=eph_harness,
                        epoch=call_epoch,
                        model=model_label,
                    )
                ] = call_usage
                if clean_nodes:
                    for nid, share in zip(
                        clean_nodes, call_usage.split(len(clean_nodes)), strict=True
                    ):
                        sk = _NodeSliceKey("ephemeral", call_epoch, "", "node", nid)
                        self._node_slices[sk] = self._node_slices.get(sk, TokenUsage()).add(share)
                elif role == "Explorer" and "/" not in workgroup:
                    _, logical_seat, _ = resolve_logical_seat_identity(workgroup, agent)
                    if logical_seat:
                        sk = _NodeSliceKey("ephemeral", call_epoch, "", "prenode", logical_seat)
                        self._node_slices[sk] = self._node_slices.get(sk, TokenUsage()).add(
                            call_usage
                        )
            return self._project_locked(active_seconds=active_seconds)

    def flush_prenode_usage(
        self,
        workgroup: str,
        agent: str,
        exploration_id: str,
        *,
        active_seconds: float | None = None,
    ) -> tuple[TokenUsage, SessionUsageSummary]:
        """Atomically re-key pending pre-node Explorer slices for one seat onto `exploration_id`."""
        clean_eid = exploration_id.strip()
        _, logical_seat, _ = resolve_logical_seat_identity(workgroup, agent)
        with self._lock:
            if not clean_eid or not logical_seat:
                return TokenUsage(), self._project_locked(active_seconds=active_seconds)
            matching = [
                sk
                for sk in self._node_slices
                if sk.target_kind == "prenode" and sk.target_id == logical_seat
            ]
            flushed = TokenUsage()
            for old_sk in matching:
                val = self._node_slices.pop(old_sk)
                flushed = flushed.add(val)
                new_sk = _NodeSliceKey(
                    scope=old_sk.scope,
                    source=old_sk.source,
                    epoch=old_sk.epoch,
                    target_kind="node",
                    target_id=clean_eid,
                )
                self._node_slices[new_sk] = self._node_slices.get(new_sk, TokenUsage()).add(val)
            projected = self._project_locked(active_seconds=active_seconds)
            return flushed, projected

    def discard_prenode_usage(
        self,
        workgroup: str,
        agent: str,
        *,
        active_seconds: float | None = None,
    ) -> tuple[TokenUsage, SessionUsageSummary]:
        """Drop pending pre-node Explorer slices for a trimmed logical seat so they stay overhead."""
        _, logical_seat, _ = resolve_logical_seat_identity(workgroup, agent)
        with self._lock:
            discarded = TokenUsage()
            if logical_seat:
                matching = [
                    sk
                    for sk in self._node_slices
                    if sk.target_kind == "prenode" and sk.target_id == logical_seat
                ]
                for old_sk in matching:
                    discarded = discarded.add(self._node_slices.pop(old_sk))
            projected = self._project_locked(active_seconds=active_seconds)
            return discarded, projected

    def reconcile_collected_components(
        self,
        live_members: Sequence[MemberUsage],
        *,
        subworkflows: Sequence[SubworkflowUsageComponent] = (),
        role_lookup: Mapping[str, str] | None = None,
        active_seconds: float | None = None,
        experiment_seconds: int | None = None,
        experiment_unit_seconds: int | None = None,
        commit_native_members: bool = False,
        kind: LedgerEntryKind = "turn",
    ) -> SessionUsageSummary:
        """Fold collected subworkflows and (optionally) native members via replace-by-key snapshots.

        When `commit_native_members=False` (live mid-turn / report refreshes), native member
        updates are overlaid read-only onto a transient copy of `self._records` without mutating
        committed native records or node slices so `record_member_snapshot` still attributes the
        full turn onto the member's bound `node_ids`.
        """
        _ = kind
        with self._lock:
            # Stage 1: Commit subworkflow snapshots by key (always authoritative from child summary).
            for sub in subworkflows:
                self._replace_subworkflow_locked(sub)

            # Stage 2: Commit or transiently overlay native member snapshots by key.
            records_for_projection: dict[UsageRecordKey, TokenUsage]
            meta_override: dict[tuple[str, str, str], _MemberMeta] | None = None
            if commit_native_members:
                for member in live_members:
                    resolved = self._resolve_member_role(member, role_lookup)
                    self._replace_live_member_locked(
                        resolved,
                        node_ids=(),
                        track_prenode=False,
                    )
                records_for_projection = self._records
            else:
                records_for_projection = dict(self._records)
                if live_members:
                    meta_override = dict(self._member_meta)
                    for member in live_members:
                        resolved = self._resolve_member_role(member, role_lookup)
                        self._overlay_live_member_readonly(
                            resolved,
                            records=records_for_projection,
                            meta_map=meta_override,
                        )

            return self._project_locked(
                active_seconds=active_seconds,
                experiment_seconds=experiment_seconds,
                experiment_unit_seconds=experiment_unit_seconds,
                records_override=records_for_projection,
                meta_override=meta_override,
            )

    # ------------------------------------------------------------------
    # Internal replace-by-key helpers (caller holds `self._lock`)
    # ------------------------------------------------------------------

    @staticmethod
    def _resolve_member_role(
        member: MemberUsage,
        role_lookup: Mapping[str, str] | None,
    ) -> MemberUsage:
        if (
            role_lookup
            and "/" not in member.workgroup
            and (resolved_role := infer_role_name(member.agent, role_lookup)) != member.role
        ):
            return replace(member, role=resolved_role)
        return member

    def _update_member_meta_locked(
        self,
        mkey: tuple[str, str, str],
        *,
        role: str,
        models: Sequence[str],
        prompt_source: MemberUsage | None,
        meta_map: dict[tuple[str, str, str], _MemberMeta] | None = None,
    ) -> None:
        target = self._member_meta if meta_map is None else meta_map
        prior = target.get(mkey)
        ordered = list(prior.model_order) if prior is not None else []
        for model_name in models:
            if model_name and model_name not in ordered:
                ordered.append(model_name)
        target[mkey] = _MemberMeta(
            role=role or (prior.role if prior is not None else ""),
            model_order=tuple(ordered),
            active_prompt_trace=(
                prompt_source.active_prompt_trace
                if (prompt_source is not None and prompt_source.active_prompt_trace is not None)
                else (prior.active_prompt_trace if prior is not None else None)
            ),
            root_prompt_traces=(
                prompt_source.root_prompt_traces
                if (prompt_source is not None and prompt_source.root_prompt_traces)
                else (prior.root_prompt_traces if prior is not None else ())
            ),
        )

    def _active_live_total_locked(
        self,
        records: Mapping[UsageRecordKey, TokenUsage],
        mkey: tuple[str, str, str],
    ) -> TokenUsage:
        wg, ag, norm_h = mkey
        return _sum_usages(
            u
            for k, u in records.items()
            if k.scope == "live"
            and k.workgroup == wg
            and k.agent == ag
            and k.harness == norm_h
            and k.epoch == "active"
        )

    def _overlay_live_member_readonly(
        self,
        live_member: MemberUsage,
        *,
        records: dict[UsageRecordKey, TokenUsage],
        meta_map: dict[tuple[str, str, str], _MemberMeta],
    ) -> None:
        norm_h = _norm_harness(live_member.harness)
        mkey = (live_member.workgroup, live_member.agent, norm_h)
        prev_live = self._active_live_total_locked(records, mkey)
        incoming_models = _member_model_map(live_member, norm_h)
        incoming_total = _sum_usages(incoming_models.values())
        if _usage_rank(incoming_total) < _usage_rank(prev_live):
            return
        self._update_member_meta_locked(
            mkey,
            role=live_member.role,
            models=(*live_member.models, *incoming_models.keys()),
            prompt_source=live_member,
            meta_map=meta_map,
        )
        for old_k in [
            k
            for k in records
            if k.scope == "live"
            and k.workgroup == mkey[0]
            and k.agent == mkey[1]
            and k.harness == mkey[2]
            and k.epoch == "active"
        ]:
            del records[old_k]
        for model_name, model_usage in incoming_models.items():
            records[UsageRecordKey("live", mkey[0], mkey[1], mkey[2], "active", model_name)] = (
                model_usage
            )

    def _replace_live_member_locked(
        self,
        live_member: MemberUsage,
        *,
        node_ids: Sequence[str],
        track_prenode: bool,
    ) -> TokenUsage:
        norm_h = _norm_harness(live_member.harness)
        mkey = (live_member.workgroup, live_member.agent, norm_h)
        source_id = _member_source_id(*mkey)
        prev_live = self._active_live_total_locked(self._records, mkey)
        incoming_models = _member_model_map(live_member, norm_h)
        curr_live = _sum_usages(incoming_models.values())

        # Refresh role / prompt trace metadata even when token counts are unchanged.
        self._update_member_meta_locked(
            mkey,
            role=live_member.role,
            models=(*live_member.models, *incoming_models.keys()),
            prompt_source=live_member,
        )

        # Protect persisted snapshots against missing/deleted external transcripts on relocated runs
        # while always accepting token growth OR retroactive pricing enrichment (`priced_tokens` / `cost_usd`).
        if _usage_rank(curr_live) < _usage_rank(prev_live):
            return TokenUsage()

        # Replace-by-key: drop prior active-epoch model entries and install the immutable snapshot.
        for old_k in [
            k
            for k in self._records
            if k.scope == "live"
            and k.workgroup == mkey[0]
            and k.agent == mkey[1]
            and k.harness == mkey[2]
            and k.epoch == "active"
        ]:
            del self._records[old_k]
        for model_name, model_usage in incoming_models.items():
            self._records[
                UsageRecordKey("live", mkey[0], mkey[1], mkey[2], "active", model_name)
            ] = model_usage

        clean_nodes = tuple(dict.fromkeys(nid for nid in node_ids if nid))
        return self._reconcile_native_node_slices_locked(
            source_id=source_id,
            workgroup=live_member.workgroup,
            agent=live_member.agent,
            role=live_member.role,
            prev_live=prev_live,
            curr_live=curr_live,
            node_ids=clean_nodes,
            track_prenode=track_prenode,
        )

    def _reconcile_native_node_slices_locked(
        self,
        *,
        source_id: str,
        workgroup: str,
        agent: str,
        role: str,
        prev_live: TokenUsage,
        curr_live: TokenUsage,
        node_ids: tuple[str, ...],
        track_prenode: bool,
    ) -> TokenUsage:
        """Attribute new tokens to `node_ids` and retroactively reprice active-epoch slices in place."""
        d_turns = max(0, curr_live.turns - prev_live.turns)
        d_in = max(0, curr_live.input_tokens - prev_live.input_tokens)
        d_cr = max(0, curr_live.cache_read_tokens - prev_live.cache_read_tokens)
        d_cw = max(0, curr_live.cache_write_tokens - prev_live.cache_write_tokens)
        d_out = max(0, curr_live.output_tokens - prev_live.output_tokens)
        d_total = d_in + d_cr + d_cw + d_out
        extra_cost = max(0.0, curr_live.cost_usd - prev_live.cost_usd)
        reclassified = max(0, prev_live.unpriced_tokens - curr_live.unpriced_tokens)

        if d_total == 0 and extra_cost <= 0.0 and reclassified == 0:
            return TokenUsage()

        def _append_to_targets(slice_usage: TokenUsage) -> None:
            if node_ids:
                for nid, share in zip(node_ids, slice_usage.split(len(node_ids)), strict=True):
                    sk = _NodeSliceKey("live", source_id, "active", "node", nid)
                    self._node_slices[sk] = self._node_slices.get(sk, TokenUsage()).add(share)
            elif track_prenode and role == "Explorer" and "/" not in workgroup:
                _, logical_seat, _ = resolve_logical_seat_identity(workgroup, agent)
                if logical_seat:
                    sk = _NodeSliceKey("live", source_id, "active", "prenode", logical_seat)
                    self._node_slices[sk] = self._node_slices.get(sk, TokenUsage()).add(slice_usage)

        def _cost_shares(total_usd: float, weights: Sequence[int]) -> list[float]:
            count = len(weights)
            if count == 0:
                return []
            total_w = sum(weights)
            shares: list[float] = []
            distributed = 0.0
            for idx, weight in enumerate(weights):
                if idx + 1 == count:
                    share = max(0.0, total_usd - distributed)
                elif total_w > 0:
                    share = total_usd * (weight / total_w)
                else:
                    share = total_usd / count
                distributed += share
                shares.append(share)
            return shares

        if reclassified > 0:
            # Retroactive pricing enrichment (ACP `.cost.json` or `pricing.toml`):
            # preserve `priced_tokens + unpriced_tokens == total_tokens` across every slice.
            full_reprice = curr_live.unpriced_tokens == 0
            new_priced = (
                0
                if full_reprice
                else min(
                    d_total,
                    max(0, curr_live.priced_tokens - prev_live.priced_tokens - reclassified),
                )
            )
            # When partial reclassification coincides with newly priced tokens, allocate
            # `new_priced`'s proportional USD share onto the new turn's target slice(s).
            new_priced_cost = (
                extra_cost * (new_priced / (reclassified + new_priced))
                if (not full_reprice and new_priced > 0 and (reclassified + new_priced) > 0)
                else 0.0
            )
            retro_cost_pool = max(0.0, extra_cost - new_priced_cost)
            if d_total > 0:
                _append_to_targets(
                    TokenUsage(
                        turns=d_turns,
                        input_tokens=d_in,
                        cache_read_tokens=d_cr,
                        cache_write_tokens=d_cw,
                        output_tokens=d_out,
                        cost_usd=new_priced_cost,
                        priced_tokens=new_priced,
                        unpriced_tokens=d_total - new_priced,
                    )
                )

            unpriced_slices = [
                (sk, u)
                for sk, u in self._node_slices.items()
                if sk.scope == "live"
                and sk.source == source_id
                and sk.epoch == "active"
                and u.unpriced_tokens > 0
            ]
            total_unpriced_slices = sum(u.unpriced_tokens for _, u in unpriced_slices)
            if unpriced_slices and total_unpriced_slices > 0:
                tokens_to_reprice = (
                    total_unpriced_slices
                    if full_reprice
                    else min(reclassified, total_unpriced_slices)
                )
                denom_tokens = max(
                    tokens_to_reprice,
                    (prev_live.unpriced_tokens + d_total) if full_reprice else reclassified,
                )
                allocated_cost = retro_cost_pool * (tokens_to_reprice / denom_tokens)
                usd_shares = _cost_shares(
                    allocated_cost, [u.unpriced_tokens for _, u in unpriced_slices]
                )
                remaining_tokens = tokens_to_reprice
                for idx, ((sk, u), share_usd) in enumerate(
                    zip(unpriced_slices, usd_shares, strict=True)
                ):
                    if full_reprice:
                        new_unpriced = 0
                    else:
                        move_tok = (
                            min(u.unpriced_tokens, remaining_tokens)
                            if idx + 1 == len(unpriced_slices)
                            else min(
                                u.unpriced_tokens,
                                round(
                                    tokens_to_reprice * (u.unpriced_tokens / total_unpriced_slices)
                                ),
                            )
                        )
                        remaining_tokens = max(0, remaining_tokens - move_tok)
                        new_unpriced = max(0, u.unpriced_tokens - move_tok)
                    self._node_slices[sk] = replace(
                        u,
                        cost_usd=u.cost_usd + share_usd,
                        priced_tokens=u.total_tokens - new_unpriced,
                        unpriced_tokens=new_unpriced,
                    )
            ret_priced = d_total if curr_live.unpriced_tokens == 0 else new_priced
            return TokenUsage(
                turns=d_turns,
                input_tokens=d_in,
                cache_read_tokens=d_cr,
                cache_write_tokens=d_cw,
                output_tokens=d_out,
                cost_usd=extra_cost,
                priced_tokens=ret_priced,
                unpriced_tokens=d_total - ret_priced,
            )

        if d_total > 0:
            d_priced = min(d_total, max(0, curr_live.priced_tokens - prev_live.priced_tokens))
            turn_delta = TokenUsage(
                turns=d_turns,
                input_tokens=d_in,
                cache_read_tokens=d_cr,
                cache_write_tokens=d_cw,
                output_tokens=d_out,
                cost_usd=extra_cost,
                priced_tokens=d_priced,
                unpriced_tokens=d_total - d_priced,
            )
            _append_to_targets(turn_delta)
            return turn_delta

        # Cost-only update (zero new tokens, no unpriced->priced reclassification).
        if extra_cost > 0.0:
            active_slices = [
                (sk, u)
                for sk, u in self._node_slices.items()
                if sk.scope == "live" and sk.source == source_id and sk.epoch == "active"
            ]
            if active_slices:
                slice_tokens = sum(u.total_tokens for _, u in active_slices)
                denom_tokens = max(slice_tokens, curr_live.total_tokens)
                allocated_cost = (
                    extra_cost * (slice_tokens / denom_tokens) if denom_tokens > 0 else extra_cost
                )
                for (sk, u), share_usd in zip(
                    active_slices,
                    _cost_shares(allocated_cost, [u.total_tokens for _, u in active_slices]),
                    strict=True,
                ):
                    self._node_slices[sk] = replace(u, cost_usd=u.cost_usd + share_usd)
            else:
                _append_to_targets(TokenUsage(turns=d_turns, cost_usd=extra_cost))
            return TokenUsage(turns=d_turns, cost_usd=extra_cost)

        return TokenUsage()

    def _replace_subworkflow_locked(self, sub: SubworkflowUsageComponent) -> None:
        sub_name = sub.name
        if sub.summary.members:
            prior_sub_total = _sum_usages(
                u
                for k, u in self._records.items()
                if k.scope == "subworkflow" and k.epoch == sub_name
            )
            if _usage_rank(sub.summary.total) >= _usage_rank(prior_sub_total):
                for old_k in [
                    k for k in self._records if k.scope == "subworkflow" and k.epoch == sub_name
                ]:
                    del self._records[old_k]
                for sub_member in sub.summary.members:
                    prefixed_wg = f"{sub_name}/{sub_member.workgroup}"
                    norm_h = _norm_harness(sub_member.harness)
                    mkey = (prefixed_wg, sub_member.agent, norm_h)
                    model_map = _member_model_map(sub_member, norm_h)
                    if not model_map:
                        continue
                    self._update_member_meta_locked(
                        mkey,
                        role=sub_member.role,
                        models=(*sub_member.models, *model_map.keys()),
                        prompt_source=sub_member,
                    )
                    for model_name, model_usage in model_map.items():
                        self._records[
                            UsageRecordKey(
                                scope="subworkflow",
                                workgroup=prefixed_wg,
                                agent=sub_member.agent,
                                harness=norm_h,
                                epoch=sub_name,
                                model=model_name,
                            )
                        ] = model_usage

        if sub.node_id:
            if sub.summary.total.total_tokens > 0 or sub.summary.total.cost_usd > 0.0:
                sk = _NodeSliceKey("subworkflow", sub_name, "", "node", sub.node_id)
                prior = self._node_slices.get(sk)
                if prior is None or _usage_rank(sub.summary.total) >= _usage_rank(prior):
                    self._node_slices[sk] = sub.summary.total
        elif sub.summary.by_node and is_same_pool_node_sidecar(sub_name, sub.workflow_name):
            for raw_nid, sub_node_usage in sub.summary.by_node.items():
                nid = str(raw_nid).strip()
                if not nid or (sub_node_usage.total_tokens <= 0 and sub_node_usage.cost_usd <= 0.0):
                    continue
                sk = _NodeSliceKey("subworkflow_node", sub_name, "", "node", nid)
                prior = self._node_slices.get(sk)
                if prior is None or _usage_rank(sub_node_usage) >= _usage_rank(prior):
                    self._node_slices[sk] = sub_node_usage

    def _hydrate_from_saved_locked(self, saved: SessionUsageSummary) -> None:
        self._active_seconds = saved.active_seconds
        self._experiment_seconds = saved.experiment_seconds
        self._experiment_unit_seconds = saved.experiment_unit_seconds

        # 1. Hydrate sealed discarded epochs.
        sealed_by_member: dict[tuple[str, str, str], MemberUsage] = {}
        if saved.sealed_members:
            epoch_tag = f"sealed:{self._sealed_seq}"
            self._sealed_seq += 1
            for sealed in saved.sealed_members:
                norm_h = _norm_harness(sealed.harness)
                mkey = (sealed.workgroup, sealed.agent, norm_h)
                sealed_by_member[mkey] = sealed
                model_map = _member_model_map(sealed, norm_h)
                self._update_member_meta_locked(
                    mkey,
                    role=sealed.role,
                    models=(*sealed.models, *model_map.keys()),
                    prompt_source=sealed,
                )
                for model_name, model_usage in model_map.items():
                    self._records[
                        UsageRecordKey("sealed", mkey[0], mkey[1], mkey[2], epoch_tag, model_name)
                    ] = model_usage

        saved_live_by_member: dict[tuple[str, str, str], MemberUsage] = {}
        for live_m in saved.live_members:
            norm_h = _norm_harness(live_m.harness)
            saved_live_by_member[(live_m.workgroup, live_m.agent, norm_h)] = live_m

        # 2. Hydrate live, ephemeral, and subworkflow member records.
        for member in saved.members:
            norm_h = _norm_harness(member.harness)
            mkey = (member.workgroup, member.agent, norm_h)
            self._update_member_meta_locked(
                mkey,
                role=member.role,
                models=(*member.models, *member.by_model.keys()),
                prompt_source=member,
            )
            if "/" in member.workgroup:
                sub_name = member.workgroup.split("/", 1)[0]
                for model_name, model_usage in _member_model_map(member, norm_h).items():
                    self._records[
                        UsageRecordKey(
                            "subworkflow", mkey[0], mkey[1], mkey[2], sub_name, model_name
                        )
                    ] = model_usage
                continue
            if norm_h.startswith("ephemeral:"):
                call_epoch = f"call:{self._ephemeral_seq}"
                self._ephemeral_seq += 1
                for model_name, model_usage in _member_model_map(member, norm_h).items():
                    self._records[
                        UsageRecordKey(
                            "ephemeral", mkey[0], mkey[1], mkey[2], call_epoch, model_name
                        )
                    ] = model_usage
                continue

            explicit_live = saved_live_by_member.get(mkey)
            if explicit_live is not None:
                live_models = _member_model_map(explicit_live, norm_h)
            elif (sealed := sealed_by_member.get(mkey)) is not None:
                # Legacy pre-redesign `usage.json` lacking `live_members`: derive non-negative live slice once.
                sealed_models = _member_model_map(sealed, norm_h)
                live_models = {}
                for model_name, total_u in _member_model_map(member, norm_h).items():
                    sealed_u = sealed_models.get(model_name, TokenUsage())
                    rem = _deduct_for_legacy_hydration(total_u, sealed_u)
                    if rem.total_tokens > 0 or rem.cost_usd > 0.0:
                        live_models[model_name] = rem
            else:
                live_models = _member_model_map(member, norm_h)

            for model_name, model_usage in live_models.items():
                self._records[
                    UsageRecordKey("live", mkey[0], mkey[1], mkey[2], "active", model_name)
                ] = model_usage

        # 3. Hydrate subworkflow node slices and base/legacy `by_node` slices.
        hydrated_sub_totals_by_node: dict[str, TokenUsage] = defaultdict(TokenUsage)
        for sub_name, node_map in saved.subworkflow_by_node.items():
            slice_scope: NodeSliceScope = (
                "subworkflow_node" if is_same_pool_node_sidecar(sub_name) else "subworkflow"
            )
            for nid, sub_usage in node_map.items():
                if sub_usage.total_tokens <= 0 and sub_usage.cost_usd <= 0.0:
                    continue
                self._node_slices[_NodeSliceKey(slice_scope, sub_name, "", "node", nid)] = sub_usage
                hydrated_sub_totals_by_node[nid] = hydrated_sub_totals_by_node[nid].add(sub_usage)

        # Backwards-compat: hydrate legacy `subworkflow_node/<sub_name>/<nid>` watermarks if present.
        if not saved.subworkflow_by_node and saved.member_watermarks:
            for wm_key, wm_usage in saved.member_watermarks.items():
                if wm_key.startswith("subworkflow_node/") and (
                    wm_usage.total_tokens > 0 or wm_usage.cost_usd > 0.0
                ):
                    parts = wm_key.split("/", 2)
                    if len(parts) == 3 and parts[1] and parts[2]:
                        self._node_slices[
                            _NodeSliceKey("subworkflow_node", parts[1], "", "node", parts[2])
                        ] = wm_usage
                        hydrated_sub_totals_by_node[parts[2]] = hydrated_sub_totals_by_node[
                            parts[2]
                        ].add(wm_usage)

        for nid, node_usage in saved.by_node.items():
            sub_covered = hydrated_sub_totals_by_node.get(nid)
            rem = (
                _deduct_for_legacy_hydration(node_usage, sub_covered)
                if sub_covered is not None
                else node_usage
            )
            if rem.total_tokens > 0 or rem.cost_usd > 0.0:
                self._node_slices[_NodeSliceKey("legacy", "saved", "", "node", nid)] = rem

        # 4. Hydrate pending pre-node Explorer usage slices.
        for raw_seat, usage in saved.pending_prenode_by_seat.items():
            if usage.total_tokens <= 0 and usage.cost_usd <= 0.0:
                continue
            _, logical_seat, _ = resolve_logical_seat_identity("", raw_seat)
            if not logical_seat:
                continue
            sk = _NodeSliceKey("legacy", "saved", "", "prenode", logical_seat)
            self._node_slices[sk] = self._node_slices.get(sk, TokenUsage()).add(usage)

        self._cached_summary = self._project_locked()

    def _build_member_usage_locked(
        self,
        mkey: tuple[str, str, str],
        by_model: dict[str, TokenUsage],
        meta_lookup: Mapping[tuple[str, str, str], _MemberMeta],
    ) -> MemberUsage:
        meta = meta_lookup.get(mkey)
        ordered_models: list[str] = []
        if meta is not None:
            for model_name in meta.model_order:
                if model_name in by_model and model_name not in ordered_models:
                    ordered_models.append(model_name)
        for model_name in by_model:
            if model_name not in ordered_models:
                ordered_models.append(model_name)
        return MemberUsage(
            workgroup=mkey[0],
            agent=mkey[1],
            role=meta.role if meta is not None else infer_role_name(mkey[1], {}),
            harness=mkey[2],
            models=tuple(ordered_models),
            usage=_sum_usages(by_model.values()),
            by_model=by_model,
            active_prompt_trace=meta.active_prompt_trace if meta is not None else None,
            root_prompt_traces=meta.root_prompt_traces if meta is not None else (),
        )

    def _aggregate_single_member_locked(
        self,
        records: Mapping[UsageRecordKey, TokenUsage],
        mkey: tuple[str, str, str],
        *,
        scope_filter: RecordScope | None = None,
        meta_map: Mapping[tuple[str, str, str], _MemberMeta] | None = None,
    ) -> MemberUsage | None:
        wg, ag, norm_h = mkey
        by_model: dict[str, TokenUsage] = {}
        for k, u in records.items():
            if k.workgroup != wg or k.agent != ag or k.harness != norm_h:
                continue
            if scope_filter is not None and k.scope != scope_filter:
                continue
            by_model[k.model] = by_model.get(k.model, TokenUsage()).add(u)
        if not by_model:
            return None
        return self._build_member_usage_locked(
            mkey, by_model, self._member_meta if meta_map is None else meta_map
        )

    def _aggregate_members_locked(
        self,
        records: Mapping[UsageRecordKey, TokenUsage],
        *,
        scope_filter: RecordScope | None = None,
        meta_map: Mapping[tuple[str, str, str], _MemberMeta] | None = None,
    ) -> tuple[MemberUsage, ...]:
        grouped: dict[tuple[str, str, str], dict[str, TokenUsage]] = {}
        for k, u in records.items():
            if scope_filter is not None and k.scope != scope_filter:
                continue
            mkey = (k.workgroup, k.agent, k.harness)
            model_map = grouped.setdefault(mkey, {})
            model_map[k.model] = model_map.get(k.model, TokenUsage()).add(u)
        meta_lookup = self._member_meta if meta_map is None else meta_map
        return tuple(
            self._build_member_usage_locked(mkey, grouped[mkey], meta_lookup)
            for mkey in sorted(grouped)
        )

    def _project_locked(
        self,
        *,
        active_seconds: float | None = None,
        experiment_seconds: int | None = None,
        experiment_unit_seconds: int | None = None,
        records_override: Mapping[UsageRecordKey, TokenUsage] | None = None,
        meta_override: Mapping[tuple[str, str, str], _MemberMeta] | None = None,
    ) -> SessionUsageSummary:
        if active_seconds is not None:
            cand_active = float(active_seconds)
            prev_active = float(self._active_seconds) if self._active_seconds else 0.0
            self._active_seconds = max(prev_active, cand_active)
        if experiment_seconds is not None:
            self._experiment_seconds = max(self._experiment_seconds, int(experiment_seconds))
        if experiment_unit_seconds is not None:
            self._experiment_unit_seconds = max(
                self._experiment_unit_seconds, int(experiment_unit_seconds)
            )

        active_records = self._records if records_override is None else records_override
        members = self._aggregate_members_locked(active_records, meta_map=meta_override)
        sealed_members = self._aggregate_members_locked(
            self._records, scope_filter="sealed", meta_map=meta_override
        )
        live_members = (
            self._aggregate_members_locked(
                active_records, scope_filter="live", meta_map=meta_override
            )
            if sealed_members
            else ()
        )

        by_node: dict[str, TokenUsage] = {}
        pending_prenode: dict[str, TokenUsage] = {}
        subworkflow_by_node: dict[str, dict[str, TokenUsage]] = {}
        for sk, u in self._node_slices.items():
            if u.total_tokens <= 0 and u.cost_usd <= 0.0:
                continue
            if sk.target_kind == "node":
                by_node[sk.target_id] = by_node.get(sk.target_id, TokenUsage()).add(u)
                if sk.scope in ("subworkflow", "subworkflow_node"):
                    sub_map = subworkflow_by_node.setdefault(sk.source, {})
                    sub_map[sk.target_id] = sub_map.get(sk.target_id, TokenUsage()).add(u)
            else:
                pending_prenode[sk.target_id] = pending_prenode.get(sk.target_id, TokenUsage()).add(
                    u
                )

        projected = build_session_usage_summary(
            members,
            by_node=by_node,
            pending_prenode_by_seat=pending_prenode,
            subworkflow_by_node=subworkflow_by_node,
            sealed_members=sealed_members,
            live_members=live_members,
            active_seconds=self._active_seconds,
            experiment_seconds=self._experiment_seconds,
            experiment_unit_seconds=self._experiment_unit_seconds,
        )
        self._cached_summary = projected
        return projected
