# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single replace-by-key immutable-snapshot usage ledger for one workflow session.

Every token and USD figure is derived by summing immutable `TokenUsage` epoch maps stored in one
`UsageLedger`:
  - Live native epochs live at `("live", mkey, "active") -> {model: TokenUsage}` and replace in
    full on richer counts or retroactive ACP `.cost.json` / `pricing.toml` pricing (`1T`, zero `2T`).
  - Discarded Turn-1 epochs (`seal_discarded_member`) move active maps under `("sealed", mkey, "sealed:<n>")`.
  - Ephemeral `delegate_subagent` calls record immutable `("ephemeral", mkey, "call:<n>")` entries.
  - Attached subworkflows replace `("subworkflow", mkey, sub_name)` entries and node slices atomically.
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

__all__ = ["UsageLedger"]

LedgerEntryKind = Literal["baseline", "turn", "discarded", "ephemeral", "subworkflow"]
RecordScope = Literal["live", "sealed", "ephemeral", "subworkflow"]
NodeSliceScope = Literal["live", "sealed", "ephemeral", "subworkflow", "subworkflow_node", "saved"]
NodeTargetKind = Literal["node", "prenode"]
type _MemberKey = tuple[str, str, str]
type _EpochKey = tuple[RecordScope, _MemberKey, str]
type _SliceKey = tuple[NodeSliceScope, str, str, NodeTargetKind, str]


@dataclass(frozen=True, slots=True)
class _MemberMeta:
    role: str
    model_order: tuple[str, ...] = ()
    active_prompt_trace: PromptTokenTrace | None = None
    root_prompt_traces: tuple[PromptTokenTrace, ...] = ()


def _norm_harness(harness: str) -> str:
    return harness if harness.startswith("ephemeral:") else normalize_short_harness(harness)


def _member_model_map(member: MemberUsage, norm_h: str) -> dict[str, TokenUsage]:
    if member.by_model:
        return {m: u for m, u in member.by_model.items() if u.is_nonzero}
    if member.usage.is_nonzero:
        return {(member.models[0] if member.models else f"{norm_h}:default"): member.usage}
    return {}


def _sum_usages(usages: Iterable[TokenUsage]) -> TokenUsage:
    total = TokenUsage()
    for item in usages:
        total = total.add(item)
    return total


def _distribute_cost(total_usd: float, weights: Sequence[int]) -> list[float]:
    count = len(weights)
    if count == 0:
        return []
    total_w = sum(weights)
    shares: list[float] = []
    distributed = 0.0
    for idx, weight in enumerate(weights):
        share = (
            max(0.0, total_usd - distributed)
            if idx + 1 == count
            else (total_usd * (weight / total_w) if total_w > 0 else total_usd / count)
        )
        distributed += share
        shares.append(share)
    return shares


class UsageLedger:
    """Thread-safe replace-by-key immutable-snapshot usage ledger for one workflow session."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._load_lock = threading.Lock()
        self._loaded: bool = False
        self._epochs: dict[_EpochKey, dict[str, TokenUsage]] = {}
        self._member_meta: dict[_MemberKey, _MemberMeta] = {}
        self._node_slices: dict[_SliceKey, TokenUsage] = {}
        self._sealed_seq: int = 0
        self._ephemeral_seq: int = 0
        self._active_seconds: float | None = None
        self._experiment_seconds: int = 0
        self._experiment_unit_seconds: int = 0
        self._cached_summary: SessionUsageSummary | None = None

    @property
    def cached_summary(self) -> SessionUsageSummary | None:
        """Return the latest projected `SessionUsageSummary`, or `None` before any usage exists."""
        with self._lock:
            return self._cached_summary

    def member_usage(self, workgroup: str, agent: str, harness: str) -> MemberUsage | None:
        """Return accumulated `MemberUsage` for `(workgroup, agent, harness)`, or `None`."""
        mkey = (workgroup, agent, _norm_harness(harness))
        with self._lock:
            members = self._aggregate_members_locked(self._epochs, member_filter=mkey)
            return members[0] if members else None

    def iter_member_usages(self) -> tuple[MemberUsage, ...]:
        """Return all member usage projections currently recorded in this ledger."""
        with self._lock:
            return self._aggregate_members_locked(self._epochs)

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

    def hydrate_saved(self, saved: SessionUsageSummary) -> None:
        """Hydrate a persisted `SessionUsageSummary` into this ledger."""
        with self._lock:
            self._hydrate_from_saved_locked(saved)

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
                if (saved := read_saved_session_usage(session_directory)) is not None:
                    self._hydrate_from_saved_locked(saved)
            if resume:
                live_members, subworkflows, exp_secs, exp_unit_secs = (
                    collect_live_session_components(session_directory, role_names=role_names)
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
            delta = self._commit_live_member_locked(
                live_member,
                node_ids=node_ids,
                track_prenode=kind in ("turn", "discarded", "ephemeral"),
            )
            return delta, self._project_locked(active_seconds=active_seconds)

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
        """Flush remaining live snapshot, freeze active records under `sealed:<n>`, and clear `active`."""
        norm_h = _norm_harness(harness)
        mkey = (workgroup, agent, norm_h)
        source_id = f"{workgroup}/{agent}/{norm_h}"
        with self._lock:
            delta = (
                self._commit_live_member_locked(live_member, node_ids=node_ids, track_prenode=True)
                if live_member is not None
                else TokenUsage()
            )
            if active := self._epochs.pop(("live", mkey, "active"), None):
                epoch_tag = f"sealed:{self._sealed_seq}"
                self._sealed_seq += 1
                nonzero = {m: u for m, u in active.items() if u.is_nonzero}
                if nonzero:
                    self._epochs[("sealed", mkey, epoch_tag)] = nonzero
                for old_sk in [
                    sk for sk in self._node_slices if sk[:3] == ("live", source_id, "active")
                ]:
                    self._node_slices[("sealed", source_id, epoch_tag, old_sk[3], old_sk[4])] = (
                        self._node_slices.pop(old_sk)
                    )
                self._member_meta.setdefault(mkey, _MemberMeta(role=role))
            return delta, self._project_locked(active_seconds=active_seconds)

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
        eph_h = harness if harness.startswith("ephemeral:") else f"ephemeral:{harness}"
        clean_nodes = tuple(dict.fromkeys(nid for nid in node_ids if nid))
        with self._lock:
            if call_usage.is_nonzero:
                call_epoch = f"call:{self._ephemeral_seq}"
                self._ephemeral_seq += 1
                mkey = (workgroup, agent, eph_h)
                self._update_meta(mkey, role=role, models=(model_label,), prompt_source=None)
                self._epochs[("ephemeral", mkey, call_epoch)] = {model_label: call_usage}
                self._append_slice_locked(
                    "ephemeral",
                    call_epoch,
                    "",
                    workgroup,
                    agent,
                    role,
                    clean_nodes,
                    True,
                    call_usage,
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
            flushed = TokenUsage()
            if clean_eid and logical_seat:
                for old_sk in [
                    sk for sk in self._node_slices if sk[3] == "prenode" and sk[4] == logical_seat
                ]:
                    val = self._node_slices.pop(old_sk)
                    flushed = flushed.add(val)
                    new_sk: _SliceKey = (old_sk[0], old_sk[1], old_sk[2], "node", clean_eid)
                    self._node_slices[new_sk] = self._node_slices.get(new_sk, TokenUsage()).add(val)
            return flushed, self._project_locked(active_seconds=active_seconds)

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
                for old_sk in [
                    sk for sk in self._node_slices if sk[3] == "prenode" and sk[4] == logical_seat
                ]:
                    discarded = discarded.add(self._node_slices.pop(old_sk))
            return discarded, self._project_locked(active_seconds=active_seconds)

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
        """Fold collected subworkflows and (committed or read-only overlaid) native member snapshots."""
        _ = kind
        with self._lock:
            for sub in subworkflows:
                self._replace_subworkflow_locked(sub)

            epochs_view: dict[_EpochKey, dict[str, TokenUsage]] = self._epochs
            meta_view: dict[_MemberKey, _MemberMeta] | None = None
            if commit_native_members:
                for member in live_members:
                    self._commit_live_member_locked(
                        self._resolve_member_role(member, role_lookup),
                        node_ids=(),
                        track_prenode=False,
                    )
            elif live_members:
                epochs_view = dict(self._epochs)
                meta_view = dict(self._member_meta)
                for member in live_members:
                    self._replace_active_epoch(
                        self._resolve_member_role(member, role_lookup),
                        epochs=epochs_view,
                        meta_map=meta_view,
                    )

        if role_lookup:
            for mkey, meta in list((meta_view or self._member_meta).items()):
                if (
                    "/" not in mkey[0]
                    and (resolved := infer_role_name(mkey[1], role_lookup)) != meta.role
                ):
                    target_meta = meta_view if meta_view is not None else self._member_meta
                    target_meta[mkey] = replace(meta, role=resolved)
        return self._project_locked(
            active_seconds=active_seconds,
            experiment_seconds=experiment_seconds,
            experiment_unit_seconds=experiment_unit_seconds,
            epochs_override=epochs_view,
            meta_override=meta_view,
        )

    @staticmethod
    def _resolve_member_role(
        member: MemberUsage, role_lookup: Mapping[str, str] | None
    ) -> MemberUsage:
        if (
            role_lookup
            and "/" not in member.workgroup
            and (resolved := infer_role_name(member.agent, role_lookup)) != member.role
        ):
            return replace(member, role=resolved)
        return member

    def _update_meta(
        self,
        mkey: _MemberKey,
        *,
        role: str,
        models: Sequence[str],
        prompt_source: MemberUsage | None,
        meta_map: dict[_MemberKey, _MemberMeta] | None = None,
    ) -> None:
        target = self._member_meta if meta_map is None else meta_map
        prior = target.get(mkey)
        ordered = tuple(
            dict.fromkeys((*(prior.model_order if prior else ()), *(m for m in models if m)))
        )
        target[mkey] = _MemberMeta(
            role=role or (prior.role if prior else ""),
            model_order=ordered,
            active_prompt_trace=(
                prompt_source.active_prompt_trace
                if (prompt_source and prompt_source.active_prompt_trace is not None)
                else (prior.active_prompt_trace if prior else None)
            ),
            root_prompt_traces=(
                prompt_source.root_prompt_traces
                if (prompt_source and prompt_source.root_prompt_traces)
                else (prior.root_prompt_traces if prior else ())
            ),
        )

    def _replace_active_epoch(
        self,
        live_member: MemberUsage,
        *,
        epochs: dict[_EpochKey, dict[str, TokenUsage]],
        meta_map: dict[_MemberKey, _MemberMeta],
    ) -> tuple[bool, TokenUsage, TokenUsage]:
        norm_h = _norm_harness(live_member.harness)
        mkey = (live_member.workgroup, live_member.agent, norm_h)
        ekey: _EpochKey = ("live", mkey, "active")
        prev_live = _sum_usages(epochs.get(ekey, {}).values())
        incoming_models = _member_model_map(live_member, norm_h)
        curr_live = _sum_usages(incoming_models.values())
        self._update_meta(
            mkey,
            role=live_member.role,
            models=(*live_member.models, *incoming_models.keys()),
            prompt_source=live_member,
            meta_map=meta_map,
        )
        if curr_live.rank < prev_live.rank:
            return False, prev_live, curr_live
        if incoming_models:
            epochs[ekey] = incoming_models
        else:
            epochs.pop(ekey, None)
        return True, prev_live, curr_live

    def _append_slice_locked(
        self,
        scope: NodeSliceScope,
        source: str,
        epoch: str,
        workgroup: str,
        agent: str,
        role: str,
        node_ids: tuple[str, ...],
        track_prenode: bool,
        usage: TokenUsage,
    ) -> None:
        if node_ids:
            for nid, share in zip(node_ids, usage.split(len(node_ids)), strict=True):
                sk: _SliceKey = (scope, source, epoch, "node", nid)
                self._node_slices[sk] = self._node_slices.get(sk, TokenUsage()).add(share)
        elif track_prenode and role == "Explorer" and "/" not in workgroup:
            _, logical_seat, _ = resolve_logical_seat_identity(workgroup, agent)
            if logical_seat:
                sk = (scope, source, epoch, "prenode", logical_seat)
                self._node_slices[sk] = self._node_slices.get(sk, TokenUsage()).add(usage)

    def _commit_live_member_locked(
        self,
        live_member: MemberUsage,
        *,
        node_ids: Sequence[str],
        track_prenode: bool,
    ) -> TokenUsage:
        replaced, prev_live, curr_live = self._replace_active_epoch(
            live_member, epochs=self._epochs, meta_map=self._member_meta
        )
        if not replaced:
            return TokenUsage()
        source_id = (
            f"{live_member.workgroup}/{live_member.agent}/{_norm_harness(live_member.harness)}"
        )
        clean_nodes = tuple(dict.fromkeys(nid for nid in node_ids if nid))
        return self._reconcile_native_node_slices_locked(
            source_id,
            live_member.workgroup,
            live_member.agent,
            live_member.role,
            prev_live,
            curr_live,
            clean_nodes,
            track_prenode,
        )

    def _reconcile_native_node_slices_locked(
        self,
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

        def _delta_usage(cost: float, priced: int) -> TokenUsage:
            return TokenUsage(
                turns=d_turns,
                input_tokens=d_in,
                cache_read_tokens=d_cr,
                cache_write_tokens=d_cw,
                output_tokens=d_out,
                cost_usd=cost,
                priced_tokens=priced,
                unpriced_tokens=d_total - priced,
            )

        def _append(u: TokenUsage) -> None:
            self._append_slice_locked(
                "live", source_id, "active", workgroup, agent, role, node_ids, track_prenode, u
            )

        if reclassified > 0:
            full = curr_live.unpriced_tokens == 0
            new_priced = (
                0
                if full
                else min(
                    d_total,
                    max(0, curr_live.priced_tokens - prev_live.priced_tokens - reclassified),
                )
            )
            new_cost = (
                extra_cost * (new_priced / (reclassified + new_priced))
                if (not full and new_priced > 0)
                else 0.0
            )
            if d_total > 0:
                _append(_delta_usage(new_cost, new_priced))
            unpriced = [
                (sk, u)
                for sk, u in self._node_slices.items()
                if sk[:3] == ("live", source_id, "active") and u.unpriced_tokens > 0
            ]
            tot_unp = sum(u.unpriced_tokens for _, u in unpriced)
            if unpriced and tot_unp > 0:
                to_reprice = tot_unp if full else min(reclassified, tot_unp)
                denom = max(
                    to_reprice, (prev_live.unpriced_tokens + d_total) if full else reclassified
                )
                shares = _distribute_cost(
                    max(0.0, extra_cost - new_cost) * (to_reprice / denom),
                    [u.unpriced_tokens for _, u in unpriced],
                )
                rem = to_reprice
                for idx, ((sk, u), usd) in enumerate(zip(unpriced, shares, strict=True)):
                    if full:
                        new_unp = 0
                    else:
                        move = (
                            min(u.unpriced_tokens, rem)
                            if idx + 1 == len(unpriced)
                            else min(
                                u.unpriced_tokens, round(to_reprice * (u.unpriced_tokens / tot_unp))
                            )
                        )
                        rem = max(0, rem - move)
                        new_unp = max(0, u.unpriced_tokens - move)
                    self._node_slices[sk] = replace(
                        u,
                        cost_usd=u.cost_usd + usd,
                        priced_tokens=u.total_tokens - new_unp,
                        unpriced_tokens=new_unp,
                    )
            return _delta_usage(extra_cost, d_total if full else new_priced)

        if d_total > 0:
            turn_delta = _delta_usage(
                extra_cost, min(d_total, max(0, curr_live.priced_tokens - prev_live.priced_tokens))
            )
            _append(turn_delta)
            return turn_delta

        active_slices = [
            (sk, u)
            for sk, u in self._node_slices.items()
            if sk[:3] == ("live", source_id, "active")
        ]
        if active_slices:
            slice_tok = sum(u.total_tokens for _, u in active_slices)
            denom = max(slice_tok, curr_live.total_tokens)
            alloc = extra_cost * (slice_tok / denom) if denom > 0 else extra_cost
            for (sk, u), usd in zip(
                active_slices,
                _distribute_cost(alloc, [u.total_tokens for _, u in active_slices]),
                strict=True,
            ):
                self._node_slices[sk] = replace(u, cost_usd=u.cost_usd + usd)
        else:
            _append(TokenUsage(turns=d_turns, cost_usd=extra_cost))
        return TokenUsage(turns=d_turns, cost_usd=extra_cost)

    def _replace_subworkflow_locked(self, sub: SubworkflowUsageComponent) -> None:
        sub_name = sub.name
        if sub.summary.members:
            prior_total = _sum_usages(
                u
                for (sc, _, ep), mmap in self._epochs.items()
                if sc == "subworkflow" and ep == sub_name
                for u in mmap.values()
            )
            if sub.summary.total.rank >= prior_total.rank:
                for old_k in [
                    k for k in self._epochs if k[0] == "subworkflow" and k[2] == sub_name
                ]:
                    del self._epochs[old_k]
                for sm in sub.summary.members:
                    norm_h = _norm_harness(sm.harness)
                    if not (model_map := _member_model_map(sm, norm_h)):
                        continue
                    mkey = (f"{sub_name}/{sm.workgroup}", sm.agent, norm_h)
                    self._update_meta(
                        mkey, role=sm.role, models=(*sm.models, *model_map.keys()), prompt_source=sm
                    )
                    self._epochs[("subworkflow", mkey, sub_name)] = model_map

        if sub.node_id and sub.summary.total.is_nonzero:
            sk: _SliceKey = ("subworkflow", sub_name, "", "node", sub.node_id)
            if (prior := self._node_slices.get(sk)) is None or sub.summary.total.rank >= prior.rank:
                self._node_slices[sk] = sub.summary.total
        elif sub.summary.by_node and is_same_pool_node_sidecar(sub_name, sub.workflow_name):
            for raw_nid, sub_u in sub.summary.by_node.items():
                if (nid := str(raw_nid).strip()) and sub_u.is_nonzero:
                    sk = ("subworkflow_node", sub_name, "", "node", nid)
                    if (prior := self._node_slices.get(sk)) is None or sub_u.rank >= prior.rank:
                        self._node_slices[sk] = sub_u

    def _hydrate_from_saved_locked(self, saved: SessionUsageSummary) -> None:
        self._active_seconds = saved.active_seconds
        self._experiment_seconds = saved.experiment_seconds
        self._experiment_unit_seconds = saved.experiment_unit_seconds

        sealed_keys: set[_MemberKey] = set()
        if saved.sealed_members:
            epoch_tag = f"sealed:{self._sealed_seq}"
            self._sealed_seq += 1
            for sealed in saved.sealed_members:
                norm_h = _norm_harness(sealed.harness)
                mkey = (sealed.workgroup, sealed.agent, norm_h)
                sealed_keys.add(mkey)
                if mmap := _member_model_map(sealed, norm_h):
                    self._update_meta(
                        mkey,
                        role=sealed.role,
                        models=(*sealed.models, *mmap.keys()),
                        prompt_source=sealed,
                    )
                    self._epochs[("sealed", mkey, epoch_tag)] = mmap

        saved_live = {
            (m.workgroup, m.agent, _norm_harness(m.harness)): m for m in saved.live_members
        }
        for member in saved.members:
            norm_h = _norm_harness(member.harness)
            mkey = (member.workgroup, member.agent, norm_h)
            self._update_meta(
                mkey,
                role=member.role,
                models=(*member.models, *member.by_model.keys()),
                prompt_source=member,
            )
            if "/" in member.workgroup:
                if mmap := _member_model_map(member, norm_h):
                    self._epochs[("subworkflow", mkey, member.workgroup.split("/", 1)[0])] = mmap
            elif norm_h.startswith("ephemeral:"):
                if mmap := _member_model_map(member, norm_h):
                    self._epochs[("ephemeral", mkey, f"call:{self._ephemeral_seq}")] = mmap
                    self._ephemeral_seq += 1
            elif (
                live_src := saved_live.get(mkey) or (None if mkey in sealed_keys else member)
            ) is not None and (mmap := _member_model_map(live_src, norm_h)):
                self._epochs[("live", mkey, "active")] = mmap

        sub_totals: dict[str, TokenUsage] = defaultdict(TokenUsage)
        for sub_name, nmap in saved.subworkflow_by_node.items():
            scope: NodeSliceScope = (
                "subworkflow_node" if is_same_pool_node_sidecar(sub_name) else "subworkflow"
            )
            for nid, sub_u in nmap.items():
                if sub_u.is_nonzero:
                    self._node_slices[(scope, sub_name, "", "node", nid)] = sub_u
                    sub_totals[nid] = sub_totals[nid].add(sub_u)

        for nid, node_u in saved.by_node.items():
            sub_cov = sub_totals.get(nid)
            rem = node_u.subtract_clamped(sub_cov) if sub_cov is not None else node_u
            if rem.is_nonzero:
                self._node_slices[("saved", "saved", "", "node", nid)] = rem

        for raw_seat, usage in saved.pending_prenode_by_seat.items():
            if usage.is_nonzero:
                _, logical_seat, _ = resolve_logical_seat_identity("", raw_seat)
                if logical_seat:
                    sk: _SliceKey = ("saved", "saved", "", "prenode", logical_seat)
                    self._node_slices[sk] = self._node_slices.get(sk, TokenUsage()).add(usage)

        self._cached_summary = self._project_locked()

    def _aggregate_members_locked(
        self,
        epochs: Mapping[_EpochKey, Mapping[str, TokenUsage]],
        *,
        scope_filter: RecordScope | None = None,
        member_filter: _MemberKey | None = None,
        meta_map: Mapping[_MemberKey, _MemberMeta] | None = None,
    ) -> tuple[MemberUsage, ...]:
        grouped: dict[_MemberKey, dict[str, TokenUsage]] = {}
        for (scope, mkey, _), model_map in epochs.items():
            if (scope_filter is not None and scope != scope_filter) or (
                member_filter is not None and mkey != member_filter
            ):
                continue
            by_m = grouped.setdefault(mkey, {})
            for model, u in model_map.items():
                by_m[model] = by_m.get(model, TokenUsage()).add(u)
        meta_lookup = self._member_meta if meta_map is None else meta_map
        return tuple(
            MemberUsage(
                workgroup=mkey[0],
                agent=mkey[1],
                role=meta.role if meta else infer_role_name(mkey[1], {}),
                harness=mkey[2],
                models=tuple(
                    dict.fromkeys(
                        (
                            *(m for m in (meta.model_order if meta else ()) if m in by_m),
                            *by_m.keys(),
                        )
                    )
                ),
                usage=_sum_usages(by_m.values()),
                by_model=by_m,
                active_prompt_trace=meta.active_prompt_trace if meta else None,
                root_prompt_traces=meta.root_prompt_traces if meta else (),
            )
            for mkey in sorted(grouped)
            for by_m, meta in ((grouped[mkey], meta_lookup.get(mkey)),)
        )

    def _project_locked(
        self,
        *,
        active_seconds: float | None = None,
        experiment_seconds: int | None = None,
        experiment_unit_seconds: int | None = None,
        epochs_override: Mapping[_EpochKey, Mapping[str, TokenUsage]] | None = None,
        meta_override: Mapping[_MemberKey, _MemberMeta] | None = None,
    ) -> SessionUsageSummary:
        if active_seconds is not None:
            self._active_seconds = max(float(self._active_seconds or 0.0), float(active_seconds))
        if experiment_seconds is not None:
            self._experiment_seconds = max(self._experiment_seconds, int(experiment_seconds))
        if experiment_unit_seconds is not None:
            self._experiment_unit_seconds = max(
                self._experiment_unit_seconds, int(experiment_unit_seconds)
            )

        active_epochs = self._epochs if epochs_override is None else epochs_override
        members = self._aggregate_members_locked(active_epochs, meta_map=meta_override)
        sealed = self._aggregate_members_locked(
            self._epochs, scope_filter="sealed", meta_map=meta_override
        )
        live = (
            self._aggregate_members_locked(
                active_epochs, scope_filter="live", meta_map=meta_override
            )
            if sealed
            else ()
        )

        by_node: dict[str, TokenUsage] = {}
        pending_prenode: dict[str, TokenUsage] = {}
        subworkflow_by_node: dict[str, dict[str, TokenUsage]] = {}
        for (scope, source, _, kind, target_id), u in self._node_slices.items():
            if not u.is_nonzero:
                continue
            if kind == "node":
                by_node[target_id] = by_node.get(target_id, TokenUsage()).add(u)
                if scope in ("subworkflow", "subworkflow_node"):
                    smap = subworkflow_by_node.setdefault(source, {})
                    smap[target_id] = smap.get(target_id, TokenUsage()).add(u)
            else:
                pending_prenode[target_id] = pending_prenode.get(target_id, TokenUsage()).add(u)

        projected = build_session_usage_summary(
            members,
            by_node=by_node,
            pending_prenode_by_seat=pending_prenode,
            subworkflow_by_node=subworkflow_by_node,
            sealed_members=sealed,
            live_members=live,
            active_seconds=self._active_seconds,
            experiment_seconds=self._experiment_seconds,
            experiment_unit_seconds=self._experiment_unit_seconds,
        )
        self._cached_summary = projected
        return projected
