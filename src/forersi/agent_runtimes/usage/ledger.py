# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Single append-only session usage ledger eliminating shadow copies and `merge_max` attribution loss.

Every token/USD increment in a live workflow session flows through one `UsageLedger`:
  - Native member turns diff against that member's current-epoch live transcript watermark and
    add that delta monotonically (never overwriting sibling members on the same node).
  - Live report/subworkflow refreshes (`commit_native_members=False`) project in-flight native
    transcript excess read-only without advancing native watermarks, preserving full `by_node`
    attribution when each member turn settles.
  - Unsettled Turn-1 purges (`discard_unsettled_conversation`) flush quiescent Turn-1 usage,
    seal that epoch into `sealed_members`, and reset the live watermark to zero so Turn-2+ deltas
    add monotonically on top of Turn-1 spend instead of overwriting it via `max(live, prior)`.
  - Ephemeral `delegate_subagent` calls and nested subworkflows append independent deltas directly.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Literal

from forersi.agent_runtimes.usage.store import (
    MemberUsage,
    TokenUsage,
    add_member_usage,
    infer_role_name,
)
from forersi.agent_runtimes.usage.summary import (
    SessionUsageSummary,
    SubworkflowUsageComponent,
    build_session_usage_summary,
    collect_live_session_components,
    fold_same_pool_subworkflow_by_node,
    normalize_short_harness,
    read_saved_session_usage,
)
from forersi.agent_runtimes.usage.transcript_heritage import resolve_logical_seat_identity

__all__ = [
    "UsageLedger",
]

LedgerEntryKind = Literal["baseline", "turn", "discarded", "ephemeral", "subworkflow"]


def _member_wm_key(workgroup: str, agent: str, harness: str) -> str:
    return f"{workgroup}/{agent}/{harness}"


def _norm_harness(harness: str) -> str:
    return harness if harness.startswith("ephemeral:") else normalize_short_harness(harness)


def _compute_by_model_delta(
    current: MemberUsage,
    prior_total: TokenUsage,
    prior_by_model: Mapping[str, TokenUsage],
) -> tuple[TokenUsage, dict[str, TokenUsage], TokenUsage, dict[str, TokenUsage]]:
    """Compute positive per-model delta `(delta_total, delta_by_model, new_wm_total, new_wm_by_model)`."""
    if not current.by_model:
        delta_total = current.usage.subtract(prior_total)
        if delta_total.total_tokens <= 0 and delta_total.cost_usd <= 0.0:
            return TokenUsage(), {}, prior_total, dict(prior_by_model)
        new_total = prior_total.add(delta_total)
        return delta_total, {}, new_total, dict(prior_by_model)

    if not prior_by_model and (prior_total.total_tokens > 0 or prior_total.cost_usd > 0.0):
        # Legacy `usage.json` watermark without per-model map: guard against double-counting.
        delta_total = current.usage.subtract(prior_total)
        if delta_total.total_tokens <= 0 and delta_total.cost_usd <= 0.0:
            return (
                TokenUsage(),
                {},
                prior_total,
                dict(current.by_model),
            )
        first_model = current.models[0] if current.models else next(iter(current.by_model))
        new_wm_by_model = dict(current.by_model)
        new_total = TokenUsage()
        for u in new_wm_by_model.values():
            new_total = new_total.add(u)
        return delta_total, {first_model: delta_total}, new_total, new_wm_by_model

    delta_by_model: dict[str, TokenUsage] = {}
    delta_total = TokenUsage()
    new_wm_by_model: dict[str, TokenUsage] = dict(prior_by_model)
    for model_name, live_u in current.by_model.items():
        prev_u = prior_by_model.get(model_name, TokenUsage())
        d = live_u.subtract(prev_u)
        if d.total_tokens > 0 or d.cost_usd > 0.0:
            delta_by_model[model_name] = d
            delta_total = delta_total.add(d)
            new_wm_by_model[model_name] = prev_u.add(d)
    new_total = TokenUsage()
    for u in new_wm_by_model.values():
        new_total = new_total.add(u)
    return delta_total, delta_by_model, new_total, new_wm_by_model


class UsageLedger:
    """Thread-safe single append-only usage ledger for one workflow session."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._loaded: bool = False
        self._member_totals: dict[tuple[str, str, str], MemberUsage] = {}
        self._sealed_members: dict[tuple[str, str, str], MemberUsage] = {}
        self._live_watermarks: dict[str, TokenUsage] = {}
        self._live_watermarks_by_model: dict[str, dict[str, TokenUsage]] = {}
        self._by_node: dict[str, TokenUsage] = {}
        self._pending_prenode_by_seat: dict[str, TokenUsage] = {}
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
        key = (workgroup, agent, _norm_harness(harness))
        with self._lock:
            return self._member_totals.get(key)

    def iter_member_usages(self) -> tuple[MemberUsage, ...]:
        """Return all member usage projections currently recorded in this ledger."""
        with self._lock:
            return tuple(self._member_totals.values())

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
    # Initialization and append-only mutations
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
            saved = read_saved_session_usage(session_directory)
            if saved is not None:
                self._hydrate_from_saved_locked(saved)
            self._loaded = True
        if resume:
            live_members, subworkflows, exp_secs, exp_unit_secs = collect_live_session_components(
                session_directory,
                role_names=role_names,
            )
            self.reconcile_collected_components(
                live_members,
                subworkflows=subworkflows,
                experiment_seconds=exp_secs,
                experiment_unit_seconds=exp_unit_secs,
                commit_native_members=True,
                kind="baseline",
            )

    def record_member_snapshot(
        self,
        live_member: MemberUsage,
        *,
        node_ids: Sequence[str] = (),
        active_seconds: float | None = None,
        kind: LedgerEntryKind = "turn",
    ) -> tuple[TokenUsage, SessionUsageSummary]:
        """Append positive live transcript delta for `live_member` and attribute to `node_ids`."""
        with self._lock:
            delta = self._fold_live_member_locked(
                live_member,
                node_ids=node_ids,
                kind=kind,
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
        """Flush any remaining live delta, seal the discarded epoch, and reset its live watermark to 0."""
        norm_h = _norm_harness(harness)
        mkey = (workgroup, agent, norm_h)
        wm_key = _member_wm_key(workgroup, agent, norm_h)
        with self._lock:
            delta = TokenUsage()
            if live_member is not None:
                delta = self._fold_live_member_locked(
                    live_member,
                    node_ids=node_ids,
                    kind="discarded",
                    track_prenode=True,
                )
            epoch_total = self._live_watermarks.pop(wm_key, TokenUsage())
            epoch_by_model = self._live_watermarks_by_model.pop(wm_key, {})
            if epoch_total.total_tokens > 0 or epoch_total.cost_usd > 0.0:
                existing_member = self._member_totals.get(mkey)
                resolved_role = (
                    live_member.role
                    if live_member is not None
                    else (existing_member.role if existing_member is not None else role)
                )
                sealed_chunk = MemberUsage(
                    workgroup=workgroup,
                    agent=agent,
                    role=resolved_role,
                    harness=norm_h,
                    models=tuple(epoch_by_model.keys()),
                    usage=epoch_total,
                    by_model=dict(epoch_by_model),
                )
                prior_sealed = self._sealed_members.get(mkey)
                self._sealed_members[mkey] = (
                    sealed_chunk
                    if prior_sealed is None
                    else add_member_usage(prior_sealed, sealed_chunk)
                )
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
        """Append one headless `delegate_subagent` call delta directly to the ledger."""
        eph_harness = harness if harness.startswith("ephemeral:") else f"ephemeral:{harness}"
        clean_nodes = tuple(dict.fromkeys(nid for nid in node_ids if nid))
        with self._lock:
            if call_usage.total_tokens > 0 or call_usage.cost_usd > 0.0:
                self._append_delta_locked(
                    workgroup=workgroup,
                    agent=agent,
                    role=role,
                    harness=eph_harness,
                    by_model={model_label: call_usage},
                    usage=call_usage,
                    node_ids=clean_nodes,
                    prompt_source=None,
                    track_prenode=True,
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
        """Atomically move pending pre-node Explorer usage for one logical seat into `by_node[exploration_id]`."""
        clean_eid = exploration_id.strip()
        _, logical_seat, _ = resolve_logical_seat_identity(workgroup, agent)
        with self._lock:
            if not clean_eid or not logical_seat:
                return TokenUsage(), self._project_locked(active_seconds=active_seconds)
            pending = self._pending_prenode_by_seat.pop(logical_seat, None)
            if pending is not None and (pending.total_tokens > 0 or pending.cost_usd > 0.0):
                self._by_node[clean_eid] = self._by_node.get(clean_eid, TokenUsage()).add(pending)
                projected = self._project_locked(active_seconds=active_seconds)
                return pending, projected
            projected = self._project_locked(active_seconds=active_seconds)
            return TokenUsage(), projected

    def discard_prenode_usage(
        self,
        workgroup: str,
        agent: str,
        *,
        active_seconds: float | None = None,
    ) -> tuple[TokenUsage, SessionUsageSummary]:
        """Drop pending pre-node Explorer usage for a trimmed logical seat so it stays in session overhead."""
        _, logical_seat, _ = resolve_logical_seat_identity(workgroup, agent)
        with self._lock:
            discarded = (
                self._pending_prenode_by_seat.pop(logical_seat, None) if logical_seat else None
            )
            projected = self._project_locked(active_seconds=active_seconds)
            if discarded is not None and (discarded.total_tokens > 0 or discarded.cost_usd > 0.0):
                return discarded, projected
            return TokenUsage(), projected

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
        """Fold collected subworkflows and (optionally) native members without clobbering `by_node`.

        When `commit_native_members=False` (live report / subworkflow refreshes), in-flight native
        member excess above current watermarks is projected read-only into the returned summary
        without advancing native watermarks so `record_member_turn_usage` still attributes the full
        turn delta to the member's bound `node_ids`.
        """
        with self._lock:
            projected_members: dict[tuple[str, str, str], MemberUsage] | None = None
            if commit_native_members:
                for member in live_members:
                    resolved = self._resolve_member_role(member, role_lookup)
                    self._fold_live_member_locked(
                        resolved,
                        node_ids=(),
                        kind=kind,
                        track_prenode=False,
                    )
            else:
                projected_members = dict(self._member_totals)
                for member in live_members:
                    resolved = self._resolve_member_role(member, role_lookup)
                    norm_h = _norm_harness(resolved.harness)
                    normalized = (
                        resolved
                        if norm_h == resolved.harness
                        else replace(resolved, harness=norm_h)
                    )
                    mkey = (normalized.workgroup, normalized.agent, norm_h)
                    wm_key = _member_wm_key(normalized.workgroup, normalized.agent, norm_h)
                    prior_total = self._live_watermarks.get(wm_key, TokenUsage())
                    prior_by_model = self._live_watermarks_by_model.get(wm_key, {})
                    delta_total, delta_by_model, _, _ = _compute_by_model_delta(
                        normalized,
                        prior_total,
                        prior_by_model,
                    )
                    if delta_total.total_tokens > 0 or delta_total.cost_usd > 0.0:
                        chunk = MemberUsage(
                            workgroup=normalized.workgroup,
                            agent=normalized.agent,
                            role=normalized.role,
                            harness=norm_h,
                            models=tuple(delta_by_model.keys()),
                            usage=delta_total,
                            by_model=dict(delta_by_model),
                            active_prompt_trace=normalized.active_prompt_trace,
                            root_prompt_traces=normalized.root_prompt_traces,
                        )
                        prior_member = projected_members.get(mkey)
                        projected_members[mkey] = (
                            chunk if prior_member is None else add_member_usage(prior_member, chunk)
                        )

            for sub in subworkflows:
                sub_nodes = (sub.node_id,) if sub.node_id else ()
                legacy_wm_key = f"subworkflow/{sub.name}"
                if sub.summary.members:
                    legacy_prior = self._live_watermarks.pop(legacy_wm_key, None)
                    covered_by_member_wms = TokenUsage()
                    if legacy_prior is not None:
                        for sub_member in sub.summary.members:
                            prefixed_wg = f"{sub.name}/{sub_member.workgroup}"
                            norm_h = _norm_harness(sub_member.harness)
                            covered_by_member_wms = covered_by_member_wms.add(
                                self._live_watermarks.get(
                                    _member_wm_key(prefixed_wg, sub_member.agent, norm_h),
                                    TokenUsage(),
                                )
                            )
                    remaining_legacy = (
                        legacy_prior.subtract(covered_by_member_wms)
                        if legacy_prior is not None
                        else TokenUsage()
                    )
                    has_remaining_legacy = (
                        remaining_legacy.total_tokens > 0 or remaining_legacy.cost_usd > 0.0
                    )
                    sub_delta_total = TokenUsage()
                    for sub_member in sub.summary.members:
                        prefixed_member = replace(
                            sub_member,
                            workgroup=f"{sub.name}/{sub_member.workgroup}",
                        )
                        delta = self._fold_live_member_locked(
                            prefixed_member,
                            node_ids=() if has_remaining_legacy else sub_nodes,
                            kind="subworkflow",
                            track_prenode=False,
                        )
                        if projected_members is not None:
                            norm_h = _norm_harness(prefixed_member.harness)
                            sub_mkey = (prefixed_member.workgroup, prefixed_member.agent, norm_h)
                            if (committed_sub := self._member_totals.get(sub_mkey)) is not None:
                                projected_members[sub_mkey] = committed_sub
                        if has_remaining_legacy and (
                            delta.total_tokens > 0 or delta.cost_usd > 0.0
                        ):
                            sub_delta_total = sub_delta_total.add(delta)
                    if has_remaining_legacy and sub.node_id:
                        net_delta = sub_delta_total.subtract(remaining_legacy)
                        if net_delta.total_tokens > 0 or net_delta.cost_usd > 0.0:
                            self._by_node[sub.node_id] = self._by_node.get(
                                sub.node_id, TokenUsage()
                            ).add(net_delta)
                elif sub.node_id and (
                    sub.summary.total.total_tokens > 0 or sub.summary.total.cost_usd > 0.0
                ):
                    prior_wm = self._live_watermarks.get(legacy_wm_key, TokenUsage())
                    delta = sub.summary.total.subtract(prior_wm)
                    if delta.total_tokens > 0 or delta.cost_usd > 0.0:
                        self._live_watermarks[legacy_wm_key] = prior_wm.add(delta)
                        self._by_node[sub.node_id] = self._by_node.get(
                            sub.node_id, TokenUsage()
                        ).add(delta)
                if not sub.node_id and sub.summary.by_node:
                    fold_same_pool_subworkflow_by_node(
                        sub.name,
                        sub.workflow_name,
                        sub.summary.by_node,
                        by_node=self._by_node,
                        watermarks=self._live_watermarks,
                    )

            return self._project_locked(
                active_seconds=active_seconds,
                experiment_seconds=experiment_seconds,
                experiment_unit_seconds=experiment_unit_seconds,
                members_override=(
                    tuple(projected_members.values()) if projected_members is not None else None
                ),
            )

    # ------------------------------------------------------------------
    # Internal state-transition helpers (caller holds `self._lock`)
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

    def _hydrate_from_saved_locked(self, saved: SessionUsageSummary) -> None:
        self._by_node = dict(saved.by_node)
        self._pending_prenode_by_seat = {}
        for raw_seat, usage in saved.pending_prenode_by_seat.items():
            if usage.total_tokens <= 0 and usage.cost_usd <= 0.0:
                continue
            _, logical_seat, _ = resolve_logical_seat_identity("", raw_seat)
            if not logical_seat:
                continue
            self._pending_prenode_by_seat[logical_seat] = self._pending_prenode_by_seat.get(
                logical_seat, TokenUsage()
            ).add(usage)
        self._active_seconds = saved.active_seconds
        self._experiment_seconds = saved.experiment_seconds
        self._experiment_unit_seconds = saved.experiment_unit_seconds

        for sealed in saved.sealed_members:
            norm_h = _norm_harness(sealed.harness)
            norm_sealed = sealed if norm_h == sealed.harness else replace(sealed, harness=norm_h)
            mkey = (norm_sealed.workgroup, norm_sealed.agent, norm_h)
            prior = self._sealed_members.get(mkey)
            self._sealed_members[mkey] = (
                norm_sealed if prior is None else add_member_usage(prior, norm_sealed)
            )

        for member in saved.members:
            norm_h = _norm_harness(member.harness)
            norm_member = member if norm_h == member.harness else replace(member, harness=norm_h)
            mkey = (norm_member.workgroup, norm_member.agent, norm_h)
            self._member_totals[mkey] = norm_member
            # Only top-level append-only ephemeral calls lack a re-scanned transcript; nested
            # subworkflow ephemeral members (`"<sub_name>/<wg>"`) ARE re-scanned and need watermarks.
            if norm_h.startswith("ephemeral:") and "/" not in norm_member.workgroup:
                continue
            wm_key = _member_wm_key(norm_member.workgroup, norm_member.agent, norm_h)
            sealed = self._sealed_members.get(mkey)
            live_by_model: dict[str, TokenUsage] = {}
            live_total = TokenUsage()
            for model_name, total_u in norm_member.by_model.items():
                sealed_u = sealed.by_model.get(model_name, TokenUsage()) if sealed else TokenUsage()
                rem = total_u.subtract(sealed_u)
                if rem.total_tokens > 0 or rem.cost_usd > 0.0:
                    live_by_model[model_name] = rem
                    live_total = live_total.add(rem)
            if not live_by_model:
                sealed_total = sealed.usage if sealed else TokenUsage()
                live_total = norm_member.usage.subtract(sealed_total)
            if live_total.total_tokens > 0 or live_total.cost_usd > 0.0:
                self._live_watermarks[wm_key] = live_total
                if live_by_model:
                    self._live_watermarks_by_model[wm_key] = live_by_model

        for wm_key, wm_usage in saved.member_watermarks.items():
            if wm_key not in self._live_watermarks and (
                wm_usage.total_tokens > 0 or wm_usage.cost_usd > 0.0
            ):
                self._live_watermarks[wm_key] = wm_usage

        self._cached_summary = self._project_locked()

    def _fold_live_member_locked(
        self,
        live_member: MemberUsage,
        *,
        node_ids: Sequence[str],
        kind: LedgerEntryKind,
        track_prenode: bool = False,
    ) -> TokenUsage:
        _ = kind
        norm_h = _norm_harness(live_member.harness)
        normalized = (
            live_member if norm_h == live_member.harness else replace(live_member, harness=norm_h)
        )
        mkey = (normalized.workgroup, normalized.agent, norm_h)
        wm_key = _member_wm_key(normalized.workgroup, normalized.agent, norm_h)
        prior_total = self._live_watermarks.get(wm_key, TokenUsage())
        prior_by_model = self._live_watermarks_by_model.get(wm_key, {})

        delta_total, delta_by_model, new_wm_total, new_wm_by_model = _compute_by_model_delta(
            normalized,
            prior_total,
            prior_by_model,
        )
        if new_wm_total.total_tokens > 0 or new_wm_total.cost_usd > 0.0:
            self._live_watermarks[wm_key] = new_wm_total
            if new_wm_by_model:
                self._live_watermarks_by_model[wm_key] = new_wm_by_model

        if delta_total.total_tokens <= 0 and delta_total.cost_usd <= 0.0:
            # Refresh live prompt trace / role metadata without double-counting tokens.
            existing = self._member_totals.get(mkey)
            if existing is not None and (
                normalized.active_prompt_trace is not None
                or normalized.root_prompt_traces
                or normalized.role != existing.role
            ):
                self._member_totals[mkey] = replace(
                    existing,
                    role=normalized.role or existing.role,
                    active_prompt_trace=normalized.active_prompt_trace
                    or existing.active_prompt_trace,
                    root_prompt_traces=normalized.root_prompt_traces or existing.root_prompt_traces,
                )
            return TokenUsage()

        clean_nodes = tuple(dict.fromkeys(nid for nid in node_ids if nid))
        self._append_delta_locked(
            workgroup=normalized.workgroup,
            agent=normalized.agent,
            role=normalized.role,
            harness=norm_h,
            by_model=delta_by_model,
            usage=delta_total,
            node_ids=clean_nodes,
            prompt_source=normalized,
            track_prenode=track_prenode,
        )
        return delta_total

    def _append_delta_locked(
        self,
        *,
        workgroup: str,
        agent: str,
        role: str,
        harness: str,
        by_model: Mapping[str, TokenUsage],
        usage: TokenUsage,
        node_ids: tuple[str, ...],
        prompt_source: MemberUsage | None,
        track_prenode: bool = False,
    ) -> None:
        mkey = (workgroup, agent, harness)
        chunk = MemberUsage(
            workgroup=workgroup,
            agent=agent,
            role=role,
            harness=harness,
            models=tuple(by_model.keys()),
            usage=usage,
            by_model=dict(by_model),
            active_prompt_trace=prompt_source.active_prompt_trace if prompt_source else None,
            root_prompt_traces=prompt_source.root_prompt_traces if prompt_source else (),
        )
        prior_member = self._member_totals.get(mkey)
        self._member_totals[mkey] = (
            chunk if prior_member is None else add_member_usage(prior_member, chunk)
        )
        if node_ids:
            for node_id, share in zip(node_ids, usage.split(len(node_ids)), strict=True):
                self._by_node[node_id] = self._by_node.get(node_id, TokenUsage()).add(share)
        elif track_prenode and role == "Explorer" and "/" not in workgroup:
            _, logical_seat, _ = resolve_logical_seat_identity(workgroup, agent)
            if logical_seat:
                self._pending_prenode_by_seat[logical_seat] = self._pending_prenode_by_seat.get(
                    logical_seat, TokenUsage()
                ).add(usage)

    def _project_locked(
        self,
        *,
        active_seconds: float | None = None,
        experiment_seconds: int | None = None,
        experiment_unit_seconds: int | None = None,
        members_override: Sequence[MemberUsage] | None = None,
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
        projected = build_session_usage_summary(
            tuple(members_override)
            if members_override is not None
            else tuple(self._member_totals.values()),
            by_node=dict(self._by_node),
            member_watermarks=dict(self._live_watermarks),
            pending_prenode_by_seat=dict(self._pending_prenode_by_seat),
            sealed_members=tuple(
                sorted(
                    self._sealed_members.values(),
                    key=lambda m: (m.workgroup, m.agent, m.harness),
                )
            ),
            active_seconds=self._active_seconds,
            experiment_seconds=self._experiment_seconds,
            experiment_unit_seconds=self._experiment_unit_seconds,
        )
        self._cached_summary = projected
        return projected
