# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Role, backend harness, model, and reasoning-effort slot scheduler for workflow agents."""

import asyncio
import random
import time
from collections import Counter, deque
from collections.abc import AsyncGenerator, Callable, Collection, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from loguru import logger
from pydantic import BaseModel, Field, NonNegativeInt

from forersi.agent_runtimes import canonical_harness_name, find_saved_member_harnesses
from forersi.agent_runtimes.account_profiles import (
    ISOLATED_PROFILE_HARNESSES,
    SIGNED_OUT_PROFILE_ID,
    failover_member_oauth_profile,
    is_burst_rate_limit_fault,
    is_non_oauth_auth_mode,
    parse_burst_retry_delay_seconds,
    record_profile_burst_cooldown,
    release_member_session_oauth_lease,
)
from forersi.agent_runtimes.authentication import (
    HARNESS_SUPPORTED_EFFORTS,
    default_effort_for_harness_model,
)
from forersi.agent_runtimes.usage.saved_transcript import discover_saved_members
from forersi.agent_runtimes.usage.store import role_seat_prefix
from forersi.config import AgentConfig, AgentHarness, CanonicalHarness, ReasoningEffort
from forersi.workflow_runtimes.base_agent import AgentState, BaseAgent
from forersi.workflow_runtimes.coordinator_loop import enqueue_coordinator_event
from forersi.workflow_runtimes.handoffs.exhaustion import (
    ExhaustionLedger,
    ModelExhaustionEntry,
    ModelPair,
    infer_model_family,
    probe_depleted_sibling_pairs,
    probe_recovered_pairs,
    record_member_turn_quota_healthy,
    resolve_agent_exhaustion_target,
    run_member_account_failover_io,
)
from forersi.workflow_runtimes.handoffs.turn_errors import (
    TURN_RUNTIME_EXCEPTIONS,
    AgentQuotaExhaustedError,
    AgentTransientTurnError,
    AgentTurnError,
    classify_turn_error,
)
from forersi.workflow_runtimes.knowledge.resolver import parse_knowledge_slice_spec
from forersi.workflow_runtimes.types import RequiredText

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow
    from forersi.workflow_runtimes.workgroup import Workgroup

__all__ = [
    "AgentAllocation",
    "AgentQuotaExhaustedError",
    "AgentScheduler",
    "AllocationProfileTuple",
    "ExhaustionLedger",
    "ModelExhaustionEntry",
    "ModelSettings",
    "Quota",
    "Slot",
    "infer_model_family",
]

type Quota = int | Literal["unlimited"]
type ModelSettings = tuple[CanonicalHarness, str | None, ReasoningEffort | None]
type Slot = tuple[type[BaseAgent], ModelSettings]
type AllocationProfileTuple = tuple[str, tuple[str, ...], tuple[str, ...]]

_EFFORT_LADDER: tuple[ReasoningEffort, ...] = (
    "off",
    "minimal",
    "low",
    "medium",
    "high",
    "xhigh",
    "max",
)
_EFFORT_RANK: dict[ReasoningEffort, int] = {eff: idx for idx, eff in enumerate(_EFFORT_LADDER)}
_FRONTLINE_ROLE_NAMES: frozenset[str] = frozenset({"Explorer", "Supervisor", "Maintainer"})
_OVERSIGHT_CROSS_FAMILY_ROLES: frozenset[str] = frozenset({"Checker", "Watchdog"})
_CLOSE_CLEANUP_TIMEOUT_SECONDS = 15.0


class AgentAllocation(BaseModel):
    """Backend harness, model, effort, subagent cap, and concurrency quota for one role."""

    harness: AgentHarness | None = Field(
        default=None,
        description="CLI backend ('pi', 'codex', 'claude', 'agy'); null inherits --harness.",
    )
    model: RequiredText | None = Field(
        default=None,
        description="Model slug; null uses the backend default.",
    )
    effort: ReasoningEffort | None = Field(
        default=None,
        description="Reasoning effort tier; null inherits session/backend default.",
    )
    quota: NonNegativeInt | Literal["unlimited"]
    max_subagents: NonNegativeInt | None = Field(
        default=None,
        description=(
            "Optional maximum number of concurrent subagents each member of this allocation may run "
            "(defaults to 10 when omitted or null; 0 disables subagents)."
        ),
    )
    specialty: str = Field(
        default="",
        description="Optional subsystem focus for this slot allocation.",
    )
    skills: tuple[str, ...] = Field(
        default=(),
        description="Optional skill slug subset for this allocation (empty mounts all).",
    )
    knowledge: tuple[str, ...] = Field(
        default=(),
        description="Optional `<pkg>` or `<pkg>/<category>` knowledge slice subset (empty mounts all).",
    )


@dataclass(frozen=True, slots=True)
class RoleAllocationProfile:
    """Per-allocation `(quota, specialty, skills, knowledge)` shard metadata within a `(role, settings)` slot."""

    quota: Quota
    specialty: str = ""
    skills: tuple[str, ...] = ()
    knowledge: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class _SlotSpec:
    """Single-owner specification for one `(role, ModelSettings)` scheduler slot."""

    quota: Quota
    subagent_limit: int | None = None
    profiles: tuple[RoleAllocationProfile, ...] = ()
    elastic: bool = False
    max_capacity: Quota | None = None


@dataclass(eq=False)
class AgentCreationRequest:
    """Pending request to launch an agent of `role`, optionally pinned or affine to saved seats."""

    role: type[BaseAgent]
    settings: ModelSettings | None
    preferred_settings: ModelSettings | None = None
    preferred_harnesses: tuple[CanonicalHarness, ...] = ()
    preferred_exclude_family: str | None = None
    workgroup: "Workgroup | None" = None
    explicit_saved_name: str | None = None
    allow_role_saved_fallback: bool = True
    harnesses_by_saved_name: Mapping[str, tuple[CanonicalHarness, ...]] = field(
        default_factory=dict
    )


class AgentScheduler:
    """Admit agent startups against configured role, harness, model, and effort quotas.

    Slot lifecycle:
        create_agent() --> enqueue request --> wait under scheduler_condition
                       --> reserve (role, settings) slot --> release lock
                       --> start AgentRuntime
                           +-- startup succeeds --> slot held until release()
                           +-- startup fails    --> close runtime, mark FAILED/QUOTA_EXHAUSTED, release slot
    """

    def __init__(
        self,
        role_classes: Mapping[str, type[BaseAgent]] | None = None,
        *,
        default_harness: str = AgentConfig.harness,
        companion_role_names: Collection[str] = (),
        default_elastic_slots: bool = False,
        session_directory: Path | None = None,
        exhaustion_ledger: ExhaustionLedger | None = None,
    ) -> None:
        self.session_directory: Path | None = session_directory
        self.role_classes = dict(role_classes or {})
        self.companion_role_names: frozenset[str] = frozenset(companion_role_names)
        self.companion_allocations: dict[str, tuple[AgentAllocation, ...]] = {
            name: () for name in self.companion_role_names
        }
        self._companion_donor_settings: tuple[tuple[ModelSettings, bool], ...] = ()
        self._cached_model_efforts: dict[ModelPair, frozenset[str] | None] = {}
        self.default_harness: CanonicalHarness = canonical_harness_name(default_harness)
        self.entry_roles: set[type[BaseAgent]] = {
            r for r in self.role_classes.values() if r.role_name == "Coordinator"
        }
        self.agent_name_counters: Counter[str] = Counter()
        self.default_elastic_slots: bool = default_elastic_slots
        self._slots: dict[type[BaseAgent], dict[ModelSettings, _SlotSpec]] = {
            r: {
                (self.default_harness, None, None): _SlotSpec(
                    quota=1, elastic=default_elastic_slots and r not in self.entry_roles
                )
            }
            for r in self.role_classes.values()
        }
        self._declared_slots: dict[type[BaseAgent], dict[ModelSettings, _SlotSpec]] = {
            r: dict(rs) for r, rs in self._slots.items()
        }
        self.available_session_skill_names: frozenset[str] = frozenset()
        self.available_session_knowledge_names: frozenset[str] = frozenset()
        self.available_session_knowledge_categories: dict[str, frozenset[str]] = {}
        self.auto_compact_tokens: int = AgentConfig.AUTO_COMPACT_TOKENS
        self.exhaustion_ledger: ExhaustionLedger = exhaustion_ledger or ExhaustionLedger()
        self.exhaustion_ledger.bind_scheduler(self)
        self._projected_ledger_version: int = self.exhaustion_ledger.version
        self.quota_epoch: int = 0
        self.waiting_requests: deque[AgentCreationRequest] = deque()
        self.active_agents: dict[BaseAgent, Slot] = {}
        self._reserved_slots: Counter[Slot] = Counter()
        self._starting_agents: set[BaseAgent] = set()
        self._wakeup_tasks: set[asyncio.Task[None]] = set()
        self._quota_update_lock = asyncio.Lock()
        self.scheduler_condition = asyncio.Condition()

    # ------------------------------------------------------------------
    # Ledger binding and pure O(1) in-memory queries (zero disk I/O)
    # ------------------------------------------------------------------

    def attach_exhaustion_ledger(self, ledger: ExhaustionLedger) -> None:
        """Bind this scheduler to a shared `ExhaustionLedger` (preserving any prior local entries)."""
        if self.exhaustion_ledger is ledger:
            return
        old = self.exhaustion_ledger
        old.unbind_scheduler(self)
        ledger.merge_from_ledger(old)
        self.exhaustion_ledger = ledger
        ledger.bind_scheduler(self)
        self._projected_ledger_version = -1

    @property
    def exhausted_models(self) -> frozenset[ModelPair]:
        return self.exhaustion_ledger.exhausted_models_snapshot()

    @property
    def exhausted_harnesses(self) -> dict[CanonicalHarness, str]:
        return self.exhaustion_ledger.exhausted_harnesses_snapshot()

    @property
    def has_depleted_quota_shift(self) -> bool:
        return bool(
            self.exhaustion_ledger.has_any_models()
            or (self._declared_slots and self._slots != self._declared_slots)
        )

    def configured_targets(self) -> tuple[set[ModelPair], set[CanonicalHarness]]:
        """Return configured `(harness, model)` pairs and harnesses across all roles including entry roles."""
        models: set[ModelPair] = {
            (s[0], s[1]) for rs in tuple(self._declared_slots.values()) for s in tuple(rs)
        }
        for allocs in tuple(self.companion_allocations.values()):
            for alloc in allocs:
                h = canonical_harness_name(alloc.harness) if alloc.harness else self.default_harness
                models.add((h, alloc.model))
        return models, {h for h, _ in models}

    def is_agent_starting(self, agent: BaseAgent) -> bool:
        return agent in self._starting_agents

    def is_pair_exhausted(self, harness: CanonicalHarness, model: str | None) -> bool:
        """Return whether `harness` or `(harness, model)` is marked exhausted in memory (pure O(1))."""
        return self.exhaustion_ledger.is_pair_exhausted(harness, model)

    def _slot_spec(self, role: type[BaseAgent], settings: ModelSettings) -> _SlotSpec | None:
        return self._slots.get(role, {}).get(settings)

    def slot_quota(self, role: type[BaseAgent], settings: ModelSettings) -> Quota:
        spec = self._slot_spec(role, settings)
        return spec.quota if spec is not None else 0

    def role_quotas_snapshot(self, role: type[BaseAgent]) -> dict[ModelSettings, Quota]:
        return {s: spec.quota for s, spec in tuple(self._slots.get(role, {}).items())}

    def configured_model_families(self) -> frozenset[str]:
        """Return the set of distinct model families configured across active slots and companions."""
        families: set[str] = set()
        has_concrete_pi_family = False

        def _record(harness: str, model: str | None) -> None:
            nonlocal has_concrete_pi_family
            fam = infer_model_family(harness, model)
            if canonical_harness_name(harness) == "pi" and fam != "pi":
                has_concrete_pi_family = True
            families.add(fam)

        for role_slots in tuple(self._slots.values()):
            for (harness, model, _), spec in tuple(role_slots.items()):
                if spec.quota == 0:
                    continue
                _record(harness, model)
        for allocs in tuple(self.companion_allocations.values()):
            for alloc in allocs:
                if alloc.quota == 0:
                    continue
                harness = (
                    canonical_harness_name(alloc.harness)
                    if alloc.harness is not None
                    else self.default_harness
                )
                _record(harness, alloc.model)
        for member in tuple(self.active_agents):
            cfg = member.agent_runtime.agent_config
            active_model = member.agent_runtime.active_model_identifier()
            _record(cfg.harness, active_model)
        if has_concrete_pi_family:
            families.discard("pi")
        return frozenset(families)

    def has_multiple_model_families(self) -> bool:
        """Return `True` when this session configures 2+ distinct model families."""
        return len(self.configured_model_families()) >= 2

    def active_role_quotas_snapshot(
        self,
    ) -> tuple[tuple[type[BaseAgent], dict[ModelSettings, Quota]], ...]:
        """Return an immutable snapshot of active `{ModelSettings: Quota}` tables across all roles."""
        return tuple(
            (role, {s: spec.quota for s, spec in tuple(rs.items())})
            for role, rs in tuple(self._slots.items())
        )

    def declared_role_quotas_snapshot(
        self,
    ) -> dict[type[BaseAgent], dict[ModelSettings, Quota]]:
        """Return a snapshot of declared `{ModelSettings: Quota}` tables across all roles."""
        return {
            role: {s: spec.quota for s, spec in tuple(rs.items())}
            for role, rs in tuple(self._declared_slots.items())
        }

    def has_healthy_role_quota(self, role: type[BaseAgent]) -> bool:
        return any(
            not self.is_pair_exhausted(s[0], s[1]) and (spec.quota == "unlimited" or spec.quota > 0)
            for s, spec in tuple(self._slots.get(role, {}).items())
        )

    def has_healthy_quota(self, roles: Sequence[type[BaseAgent]]) -> bool:
        return all(self.has_healthy_role_quota(role) for role in Counter(roles))

    def has_healthy_cross_family_slot(self, role: type[BaseAgent], excluded_family: str) -> bool:
        if not self.has_healthy_role_quota(role):
            return False
        allow_zero = role.role_name == "Checker"
        return any(
            not self.is_pair_exhausted(s[0], s[1])
            and (allow_zero or spec.quota == "unlimited" or int(spec.quota) > 0)
            and infer_model_family(s[0], s[1]) != excluded_family
            for s, spec in tuple(self._slots.get(role, {}).items())
        )

    def can_borrow_zero_quota_checker_donor(
        self,
        role: type[BaseAgent],
        settings: ModelSettings,
        *,
        occupied: Counter[Slot],
        excluded_family: str | None = None,
        include_existing_occupancy: bool = False,
    ) -> bool:
        if role.role_name != "Checker" or self.is_pair_exhausted(settings[0], settings[1]):
            return False
        if not self.has_healthy_role_quota(role):
            return False
        slot_family = infer_model_family(settings[0], settings[1])
        if excluded_family is not None and slot_family == excluded_family:
            return False
        role_cap = self.max_role_slots(role)
        role_occ = sum(c for (r, _), c in occupied.items() if r is role)
        if role_cap is not None and (
            role_occ > role_cap if include_existing_occupancy else role_occ >= role_cap
        ):
            return False
        return not any(
            not self.is_pair_exhausted(s[0], s[1])
            and (spec.quota == "unlimited" or int(spec.quota) > 0)
            and infer_model_family(s[0], s[1]) == slot_family
            for s, spec in tuple(self._slots.get(role, {}).items())
        )

    def _effective_occupied_slots(self) -> Counter[Slot]:
        """Return active agent slots plus in-flight pre-spawn slot reservations."""
        occupied = Counter(self.active_agents.values())
        if self._reserved_slots:
            occupied.update(self._reserved_slots)
        return occupied

    def _find_free_slot_for_family_unlocked(
        self,
        role: type[BaseAgent],
        *,
        occupied: Counter[Slot],
        excluded_family: str | None = None,
    ) -> ModelSettings | None:
        """Pick an unexhausted slot with capacity for `role`, preferring cross-family over `excluded_family`."""
        if not self.has_healthy_role_quota(role):
            return None
        role_cap = self.max_role_slots(role)
        if (
            role_cap is not None
            and sum(c for (r, _), c in occupied.items() if r is role) >= role_cap
        ):
            return None
        best_settings: ModelSettings | None = None
        best_key: tuple[int, int, float, int, int] | None = None
        for idx, (settings, spec) in enumerate(tuple(self._slots.get(role, {}).items())):
            if self.is_pair_exhausted(settings[0], settings[1]):
                continue
            slot_family = infer_model_family(settings[0], settings[1])
            if excluded_family is not None and slot_family == excluded_family:
                continue
            cur = occupied[role, settings]
            if spec.quota == 0:
                if not self.can_borrow_zero_quota_checker_donor(
                    role, settings, occupied=occupied, excluded_family=excluded_family
                ):
                    continue
                ratio = float(cur)
            else:
                slot_cap = self.max_role_slots(role, spec.quota, settings=settings)
                if slot_cap is not None and cur >= slot_cap:
                    continue
                ratio = float(cur) if spec.quota == "unlimited" else (cur / max(1, int(spec.quota)))
            key = (1 if spec.quota == 0 else 0, cur, ratio, idx, 0)
            if best_key is None or key < best_key:
                best_key, best_settings = key, settings
        return best_settings

    def has_free_cross_family_slot(self, role: type[BaseAgent], excluded_family: str) -> bool:
        return (
            self._find_free_slot_for_family_unlocked(
                role,
                occupied=self._effective_occupied_slots(),
                excluded_family=excluded_family,
            )
            is not None
        )

    def can_free_cross_family_slot_by_evicting(
        self,
        role: type[BaseAgent],
        excluded_family: str,
        evict_agent: BaseAgent,
    ) -> bool:
        """Return `True` when evicting `evict_agent` opens a free cross-family slot or borrowable donor."""
        occupied = self._effective_occupied_slots()
        evict_slot = self.active_agents.get(evict_agent)
        if evict_slot is not None and occupied[evict_slot] > 0:
            occupied[evict_slot] -= 1
            if occupied[evict_slot] <= 0:
                del occupied[evict_slot]
        return (
            self._find_free_slot_for_family_unlocked(
                role,
                occupied=occupied,
                excluded_family=excluded_family,
            )
            is not None
        )

    async def reserve_cross_family_slot(
        self,
        role: type[BaseAgent],
        *,
        excluded_family: str | None = None,
        require_cross_family: bool = False,
    ) -> ModelSettings | None:
        """Atomically reserve one concrete `(harness, model, effort)` slot before spawning `role`."""
        async with self.scheduler_condition:
            occupied = self._effective_occupied_slots()
            chosen = self._find_free_slot_for_family_unlocked(
                role,
                occupied=occupied,
                excluded_family=excluded_family,
            )
            if chosen is None and not require_cross_family and excluded_family is not None:
                chosen = self._find_free_slot_for_family_unlocked(
                    role,
                    occupied=occupied,
                    excluded_family=None,
                )
            if chosen is not None:
                self._reserved_slots[role, chosen] += 1
            return chosen

    async def release_reserved_slot(
        self,
        role: type[BaseAgent],
        settings: ModelSettings,
    ) -> None:
        """Release a pre-spawn slot reservation that was not consumed by `create_agent`."""
        async with self.scheduler_condition:
            slot = (role, settings)
            if self._reserved_slots.get(slot, 0) > 1:
                self._reserved_slots[slot] -= 1
            else:
                self._reserved_slots.pop(slot, None)
            self.scheduler_condition.notify_all()

    def reserved_role_slot_count(self, role: type[BaseAgent]) -> int:
        """Return total pre-spawn slot reservations currently held for `role`."""
        return sum(c for (r, _), c in tuple(self._reserved_slots.items()) if r is role)

    def is_role_elastic(self, role: type[BaseAgent]) -> bool:
        return any(
            spec.elastic and spec.quota != 0 and not self.is_pair_exhausted(s[0], s[1])
            for s, spec in tuple(self._slots.get(role, {}).items())
        )

    def max_concurrent_role(self, role: type[BaseAgent]) -> Quota:
        total = 0
        for s, spec in tuple(self._slots.get(role, {}).items()):
            if self.is_pair_exhausted(s[0], s[1]):
                continue
            if spec.quota == "unlimited":
                return "unlimited"
            total += spec.quota
        return total

    def max_role_slots(
        self,
        role: type[BaseAgent],
        base_quota: Quota | None = None,
        *,
        settings: ModelSettings | None = None,
    ) -> int | None:
        if settings is not None:
            if self.is_pair_exhausted(settings[0], settings[1]):
                return 0
            spec = self._slot_spec(role, settings)
            if (
                spec is not None
                and spec.max_capacity is not None
                and (base_quota is None or base_quota == spec.quota)
            ):
                return None if spec.max_capacity == "unlimited" else max(0, int(spec.max_capacity))
            q = (spec.quota if spec is not None else 0) if base_quota is None else base_quota
            if q == "unlimited":
                return None
            elastic = spec.elastic if spec is not None else self.is_role_elastic(role)
            return max(0, int(q) * 2) if elastic else max(0, int(q))
        if base_quota is None:
            total = 0
            for slot_settings in tuple(self._slots.get(role, {})):
                if self.is_pair_exhausted(slot_settings[0], slot_settings[1]):
                    continue
                if (cap := self.max_role_slots(role, settings=slot_settings)) is None:
                    return None
                total += cap
            return total
        if base_quota == "unlimited":
            return None
        return (
            max(0, int(base_quota) * 2) if self.is_role_elastic(role) else max(0, int(base_quota))
        )

    def can_reuse_workgroup(self, workgroup: "Workgroup") -> bool:
        return all(
            m.state != AgentState.FAILED and not self.is_agent_over_quota(m)
            for m in tuple(workgroup.agents.values())
        )

    def is_agent_over_quota(self, agent: BaseAgent) -> bool:
        if agent.state == AgentState.PAUSED or agent.state.is_terminal:
            return False
        slot = self.active_agents.get(agent)
        if slot is None:
            return True
        role, settings = slot
        if role in self.entry_roles:
            return False
        limit = self.slot_quota(role, settings)
        if self.is_pair_exhausted(settings[0], settings[1]):
            return limit == 0 or self.has_healthy_role_quota(role)
        if agent.state == AgentState.QUOTA_EXHAUSTED:
            return False
        slot_cap = self.max_role_slots(role, limit, settings=settings)
        if slot_cap is None:
            return False
        occupied = Counter(self.active_agents.values())
        if limit == 0 and self.can_borrow_zero_quota_checker_donor(
            role, settings, occupied=occupied, include_existing_occupancy=True
        ):
            return False
        if slot_cap <= 0 or occupied[slot] > slot_cap:
            return True
        role_cap = self.max_role_slots(role)
        return (
            role_cap is not None
            and sum(c for (r, _), c in occupied.items() if r is role) > role_cap
            and not self._has_individually_over_quota_slot(role, occupied)
        )

    def select_next_agent_to_start(self) -> tuple[AgentCreationRequest, ModelSettings] | None:
        """Return the earliest waiting request whose role/harness/model/effort slot has capacity."""
        occupied = self._effective_occupied_slots()
        for req in self.waiting_requests:
            role_slots = self._slots.get(req.role, {})
            role_cap = self.max_role_slots(req.role)
            if (
                role_cap is not None
                and sum(c for (r, _), c in occupied.items() if r is req.role) >= role_cap
            ):
                continue
            pref_harnesses: tuple[CanonicalHarness, ...] = ()
            if req.settings is None:
                if req.workgroup is not None and req.harnesses_by_saved_name:
                    saved = req.workgroup.resolve_saved_member_name(
                        req.role.role_name,
                        explicit_saved_name=req.explicit_saved_name,
                        allow_role_saved_fallback=req.allow_role_saved_fallback,
                    )
                    pref_harnesses = req.harnesses_by_saved_name.get(saved, ()) if saved else ()
                else:
                    pref_harnesses = req.preferred_harnesses
            pref_rank = {h: i for i, h in enumerate(pref_harnesses)}
            pref = req.preferred_settings
            pref_family = infer_model_family(pref[0], pref[1]) if pref is not None else None
            pref_spec = role_slots.get(pref) if pref is not None else None
            pref_limit: Quota = pref_spec.quota if pref_spec is not None else 0
            pref_cap = self.max_role_slots(req.role, pref_limit, settings=pref) if pref else 0
            pin_pref = (
                pref is not None
                and req.preferred_exclude_family is None
                and pref_limit != 0
                and not self.is_pair_exhausted(pref[0], pref[1])
                and (req.settings is None or req.settings == pref)
                and (pref_cap is None or occupied[req.role, pref] < pref_cap)
            )
            best_settings: ModelSettings | None = None
            best_key: tuple[int, int, int, int, float, int, int] | None = None
            for idx, (settings, spec) in enumerate(tuple(role_slots.items())):
                limit = spec.quota
                if self.is_pair_exhausted(settings[0], settings[1]):
                    continue
                if req.settings is not None and req.settings != settings:
                    continue
                if pin_pref and settings != pref:
                    continue
                cur = occupied[req.role, settings]
                slot_cap = self.max_role_slots(req.role, limit, settings=settings)
                can_borrow = (
                    limit == 0
                    and req.preferred_exclude_family is not None
                    and self.can_borrow_zero_quota_checker_donor(
                        req.role,
                        settings,
                        occupied=occupied,
                        excluded_family=req.preferred_exclude_family,
                    )
                )
                if not can_borrow and slot_cap is not None and cur >= slot_cap:
                    continue
                slot_family = infer_model_family(settings[0], settings[1])
                fam_pen = 1 if req.preferred_exclude_family == slot_family else 0
                if pref is None or settings == pref:
                    set_pen = 0
                elif settings[:2] == pref[:2] or (pref[1] is not None and settings[1] == pref[1]):
                    set_pen = 1
                elif pref_family is not None and slot_family == pref_family:
                    set_pen = 2
                else:
                    set_pen = 3
                key = (
                    fam_pen,
                    1 if limit == 0 else 0,
                    set_pen,
                    pref_rank.get(settings[0], len(pref_rank) + 1),
                    float(cur) if limit == "unlimited" else (cur / max(1, int(limit))),
                    cur,
                    idx,
                )
                if best_key is None or key < best_key:
                    best_key, best_settings = key, settings
            if best_settings is not None:
                return req, best_settings
        return None

    # ------------------------------------------------------------------
    # Quota epoch notifications and agent slot lifecycle
    # ------------------------------------------------------------------

    async def wait_for_quota_change(self, seen_epoch: int) -> int:
        """Suspend until `quota_epoch` advances past `seen_epoch`, eliminating missed pulses."""
        async with self.scheduler_condition:
            await self.scheduler_condition.wait_for(lambda: self.quota_epoch > seen_epoch)
            return self.quota_epoch

    def notify_quota_state_changed(self, *, quota_mutated: bool = True) -> None:
        if quota_mutated:
            self.quota_epoch += 1
        self.scheduler_condition.notify_all()

    async def create_agent[AgentT: BaseAgent](
        self,
        *,
        agent_class: type[AgentT],
        workgroup: "Workgroup",
        agent_config: AgentConfig | None = None,
        workflow: "BaseWorkflow",
        workspace_id: str,
        is_entry_agent: bool,
        focus_pane: bool | None = None,
        dormant: bool = False,
        initial_state: AgentState | None = None,
        saved_agent_name: str | None = None,
        preferred_settings: ModelSettings | None = None,
        preferred_profile: AllocationProfileTuple | None = None,
        preferred_exclude_family: str | None = None,
        reserved_settings: ModelSettings | None = None,
        on_constructed: Callable[[AgentT], None] | None = None,
    ) -> AgentT:
        """Reserve an eligible role slot, construct the agent, and start its native runtime."""
        allow_fallback = not workflow.owns_workgroup_member_names_externally(
            workgroup.workgroup_name
        )
        role_hint = (
            workgroup.saved_agent_names.get(agent_class.role_name) if allow_fallback else None
        )
        cand_names = (
            set()
            if agent_config is not None
            else {
                c
                for c in (
                    (saved_agent_name,)
                    if saved_agent_name is not None
                    else (*workgroup.saved_member_names, role_hint)
                )
                if c and (c == saved_agent_name or not workgroup.is_member_retired(c))
            }
        )

        def _scan() -> tuple[
            ModelSettings | None, tuple[str, ...], dict[str, tuple[CanonicalHarness, ...]]
        ]:
            req_s: ModelSettings | None = None
            if agent_config is not None:
                nh = canonical_harness_name(agent_config.harness)
                ne = agent_config.effort or default_effort_for_harness_model(
                    nh, agent_config.model, session_directory=self.session_directory
                )
                req_s = (nh, agent_config.model, ne)
            hist = tuple(
                ag
                for wg, ag in discover_saved_members(workflow.session_directory)
                if wg == workgroup.workgroup_name
            )
            h_map = {
                c: find_saved_member_harnesses(
                    workflow.session_directory,
                    workgroup.workgroup_name,
                    c,
                    include_seat_lineage=True,
                )
                for c in cand_names
            }
            return req_s, hist, h_map

        requested_settings: ModelSettings | None = None
        historical_names: tuple[str, ...] = ()
        harnesses_by_saved: dict[str, tuple[CanonicalHarness, ...]] = {}
        reservation_consumed = False
        try:
            requested_settings, historical_names, harnesses_by_saved = await asyncio.to_thread(
                _scan
            )
        except BaseException:
            if reserved_settings is not None:
                res_slot = (agent_class, reserved_settings)
                if self._reserved_slots.get(res_slot, 0) > 1:
                    self._reserved_slots[res_slot] -= 1
                else:
                    self._reserved_slots.pop(res_slot, None)
                self._schedule_condition_wakeup()
            raise
        saved_hint = workgroup.resolve_saved_member_name(
            agent_class.role_name,
            explicit_saved_name=saved_agent_name,
            allow_role_saved_fallback=allow_fallback,
        )
        request = AgentCreationRequest(
            agent_class,
            requested_settings,
            preferred_settings=preferred_settings,
            preferred_harnesses=harnesses_by_saved.get(saved_hint, ()) if saved_hint else (),
            preferred_exclude_family=preferred_exclude_family,
            workgroup=workgroup,
            explicit_saved_name=saved_agent_name,
            allow_role_saved_fallback=allow_fallback,
            harnesses_by_saved_name=harnesses_by_saved,
        )

        # Stage 1: reserve an eligible slot and register the agent atomically under the lock.
        try:
            async with self.scheduler_condition:
                enqueued = False
                try:
                    if reserved_settings is not None:
                        res_slot = (agent_class, reserved_settings)
                        if self._reserved_slots.get(res_slot, 0) > 1:
                            self._reserved_slots[res_slot] -= 1
                        else:
                            self._reserved_slots.pop(res_slot, None)
                        reservation_consumed = True
                        request.settings = reserved_settings
                    if agent_class not in self._slots:
                        raise ValueError(
                            f"Agent role {agent_class.role_name!r} is not registered in workflow agent_roles."
                        )
                    self._prepare_request_slots_unlocked(
                        agent_class, request, agent_config, is_entry_agent
                    )
                    if reserved_settings is not None:
                        # Claim ahead of unreserved waiters so a queued waiter cannot steal or deadlock this slot.
                        self.waiting_requests.appendleft(request)
                    else:
                        self.waiting_requests.append(request)
                    enqueued = True
                    while (selected := self.select_next_agent_to_start()) is None or selected[
                        0
                    ] is not request:
                        if (
                            not is_entry_agent
                            and request.settings is None
                            and not self.has_healthy_role_quota(agent_class)
                            and self.transfer_depleted_role_quotas()
                        ):
                            self.notify_quota_state_changed()
                            continue
                        self._raise_if_request_starved_unlocked(
                            agent_class, request, is_entry_agent, workflow
                        )
                        await self.scheduler_condition.wait()

                    _, settings = selected
                    slot_spec = self._slot_spec(agent_class, settings)
                    if slot_spec is not None and slot_spec.subagent_limit is not None:
                        max_sub = slot_spec.subagent_limit
                    elif agent_config is not None and agent_config.max_subagents is not None:
                        max_sub = agent_config.max_subagents
                    else:
                        max_sub = AgentConfig.DEFAULT_MAX_SUBAGENTS
                    specialty, skills, knowledge = self._select_allocation_profile(
                        (agent_class, settings),
                        agent_config=agent_config,
                        preferred_profile=preferred_profile,
                    )
                    config = replace(
                        agent_config or workflow.default_agent_config,
                        harness=settings[0],
                        model=settings[1],
                        effort=settings[2],
                        max_subagents=max_sub,
                        auto_compact_tokens=self.auto_compact_tokens,
                        specialty=specialty,
                        skills=skills,
                        knowledge=knowledge,
                    )
                    active_peers = {
                        ag
                        for pg in tuple(workflow.workgroups.values())
                        for ag, pm in tuple(pg.agents.items())
                        if pm.state != AgentState.FAILED and not pg.is_member_retired(ag)
                    }
                    for wg_name, pg in tuple(workflow.workgroups.items()):
                        active_peers.update(
                            n
                            for n in workflow.bound_unspawned_member_names(wg_name)
                            if not pg.is_member_retired(n)
                        )
                    prior_role_saved = workgroup.saved_agent_names.get(agent_class.role_name)
                    role_prefix = role_seat_prefix(agent_class.role_name)
                    agent_name, wrote_saved, next_counter = workgroup.allocate_member_name_for_role(
                        agent_class.role_name,
                        is_entry_agent=is_entry_agent,
                        role_counter=self.agent_name_counters[role_prefix],
                        active_peer_names=active_peers,
                        historical_names=historical_names,
                        explicit_saved_name=saved_agent_name,
                        allow_role_saved_fallback=allow_fallback,
                    )
                    self.agent_name_counters[role_prefix] = next_counter
                    agent: AgentT | None = None
                    try:
                        agent = agent_class(agent_name, workgroup, config, workflow=workflow)
                        if initial_state is not None:
                            agent.state = initial_state
                        workgroup.agents[agent_name] = agent
                        self.active_agents[agent] = (agent_class, settings)
                        self._starting_agents.add(agent)
                        if on_constructed is not None:
                            on_constructed(agent)
                    except BaseException:
                        if agent is not None:
                            self._starting_agents.discard(agent)
                            self.active_agents.pop(agent, None)
                            if workgroup.agents.get(agent_name) is agent:
                                workgroup.agents.pop(agent_name, None)
                            agent.release_inflight_mailbox_claims()
                        workgroup.restore_saved_role_name(
                            agent_class.role_name,
                            agent_name,
                            prior_role_saved=prior_role_saved,
                            wrote_role_saved_name=wrote_saved,
                        )
                        raise
                finally:
                    if enqueued:
                        with suppress(ValueError):
                            self.waiting_requests.remove(request)
                    self.scheduler_condition.notify_all()
        except BaseException:
            if reserved_settings is not None and not reservation_consumed:
                res_slot = (agent_class, reserved_settings)
                if self._reserved_slots.get(res_slot, 0) > 1:
                    self._reserved_slots[res_slot] -= 1
                else:
                    self._reserved_slots.pop(res_slot, None)
                self._schedule_condition_wakeup()
            raise

        # Publish reserved seat state outside `scheduler_condition`, coalescing 30+ seat bursts.
        workflow.schedule_publish_agent_states(delay_seconds=0.0)

        # Stage 2: start native runtime outside lock; close runtime before release on any error/cancel.
        await self._start_reserved_agent(
            agent,
            agent_name=agent_name,
            workgroup=workgroup,
            workflow=workflow,
            workspace_id=workspace_id,
            is_entry_agent=is_entry_agent,
            focus_pane=focus_pane,
            dormant=dormant,
            prior_role_saved=prior_role_saved,
            wrote_saved=wrote_saved,
            historical_names=historical_names,
        )
        return agent

    async def release(
        self,
        agent: BaseAgent,
        *,
        force_release_oauth_lease: bool = False,
    ) -> bool:
        """Release `agent`'s reserved slot and wake any queued `create_agent` requests."""
        was_active = self.active_agents.pop(agent, None) is not None
        should_release_lease = (
            force_release_oauth_lease or agent.state in (AgentState.RETIRED, AgentState.FAILED)
        ) and not is_non_oauth_auth_mode(
            agent.agent_runtime.session_auth_mode(),
            canonical_harness_name(agent.agent_runtime.harness_name),
        )
        notified = lease_released = False
        lease_args = (
            agent.agent_runtime.harness_name,
            agent.base_workflow.session_directory,
            agent.workgroup.workgroup_name,
            agent.agent_name,
        )
        try:
            if was_active:
                async with self.scheduler_condition:
                    self.scheduler_condition.notify_all()
                    notified = True
            if should_release_lease:
                await asyncio.to_thread(release_member_session_oauth_lease, *lease_args)
                lease_released = True
        finally:
            if was_active and not notified:
                self._schedule_condition_wakeup()
            if should_release_lease and not lease_released:
                with suppress(OSError, ValueError):
                    release_member_session_oauth_lease(*lease_args)
        return was_active

    @asynccontextmanager
    async def role_quota_update(
        self,
        role_allocations: Mapping[str, Sequence[AgentAllocation]],
        *,
        auto_compact_tokens: int | None = None,
        elastic_slots: bool | None = None,
    ) -> AsyncGenerator[None]:
        """Validate and normalize `role_allocations` off-lock, yield, then commit quotas atomically."""
        async with self._quota_update_lock:
            for role_name in role_allocations:
                if (
                    role_name not in self.role_classes
                    and role_name not in self.companion_role_names
                ):
                    available = ", ".join(sorted({*self.role_classes, *self.companion_role_names}))
                    raise ValueError(
                        f"Unknown agent role {role_name!r}. Available roles: {available}."
                    )

            declared_snapshot = {r: dict(rs) for r, rs in self._declared_slots.items()}
            slots_snapshot = {r: dict(rs) for r, rs in self._slots.items()}
            entry_roles_snapshot = frozenset(self.entry_roles)
            (
                updated,
                updated_companions,
                companion_donors,
                supported_efforts,
            ) = await asyncio.to_thread(
                self._build_updated_slot_tables,
                role_allocations,
                elastic_slots,
                declared_snapshot=declared_snapshot,
                slots_snapshot=slots_snapshot,
                entry_roles_snapshot=entry_roles_snapshot,
            )

            yield

            members_to_notify: list[BaseAgent] = []
            async with self.scheduler_condition:
                self._declared_slots = {r: dict(rs) for r, rs in updated.items()}
                next_compact = (
                    auto_compact_tokens
                    if auto_compact_tokens is not None
                    else self.auto_compact_tokens
                )
                context_changed = next_compact != self.auto_compact_tokens
                self.auto_compact_tokens = next_compact
                companions_changed = self.companion_allocations != updated_companions
                self.companion_allocations = updated_companions
                self._companion_donor_settings = companion_donors
                self._cached_model_efforts.update(supported_efforts)
                cfg_models, cfg_harnesses = self.exhaustion_ledger.all_configured_targets()
                ledger_pruned = self.exhaustion_ledger.prune_unconfigured(cfg_models, cfg_harnesses)
                prior_slots = self._slots
                self._slots = {r: dict(rs) for r, rs in updated.items()}
                self.transfer_depleted_role_quotas()
                self._projected_ledger_version = self.exhaustion_ledger.version
                for member, (role_cls, slot_settings) in tuple(self.active_agents.items()):
                    if role_cls not in self.entry_roles or role_cls.role_name in role_allocations:
                        cfg = member.agent_runtime.agent_config
                        spec = self._slot_spec(role_cls, slot_settings)
                        new_cap = (
                            spec.subagent_limit
                            if (spec is not None and spec.subagent_limit is not None)
                            else AgentConfig.DEFAULT_MAX_SUBAGENTS
                        )
                        cap_changed = cfg.max_subagents != new_cap
                        if cap_changed or cfg.auto_compact_tokens != next_compact:
                            cfg.max_subagents = new_cap
                            cfg.auto_compact_tokens = next_compact
                            member.agent_runtime.refresh_agent_config()
                            if cap_changed:
                                members_to_notify.append(member)
                if (
                    self._slots != prior_slots
                    or companions_changed
                    or ledger_pruned
                    or context_changed
                ):
                    self.notify_quota_state_changed()

            for member in members_to_notify:
                async with member.subagent_condition:
                    member.subagent_condition.notify_all()

    # ------------------------------------------------------------------
    # Quota exhaustion, recovery, failover, and pure slot projection
    # ------------------------------------------------------------------

    async def record_turn_quota_healthy(
        self,
        agent: BaseAgent,
        *,
        turn_started_at: float | None = None,
        profile_id: str | None = None,
    ) -> None:
        await record_member_turn_quota_healthy(
            agent, turn_started_at=turn_started_at, profile_id=profile_id
        )

    def transfer_depleted_role_quotas(self) -> bool:
        """Project effective role slots from `_declared_slots` in pure memory (zero disk I/O)."""
        if not self._declared_slots:
            self._declared_slots = {r: dict(rs) for r, rs in self._slots.items()}
        effective_slots = {r: dict(rs) for r, rs in self._declared_slots.items()}
        session_donors = self._healthy_session_donor_settings(effective_slots)
        frontline_families = self._frontline_families(effective_slots)

        for role, role_slots in effective_slots.items():
            if role in self.entry_roles or not any(
                self.is_pair_exhausted(s[0], s[1]) and spec.quota != 0
                for s, spec in role_slots.items()
            ):
                continue
            healthy = [s for s in role_slots if not self.is_pair_exhausted(s[0], s[1])]
            adopted: set[ModelSettings] = set()
            if not healthy and session_donors:
                for donor in session_donors:
                    if donor not in role_slots:
                        role_slots[donor] = _SlotSpec(quota=0)
                        adopted.add(donor)
                healthy = list(session_donors)
            if not healthy:
                continue
            is_oversight = role.role_name in _OVERSIGHT_CROSS_FAMILY_ROLES
            for settings, moved in list(role_slots.items()):
                if not (self.is_pair_exhausted(settings[0], settings[1]) and moved.quota != 0):
                    continue
                fallback = self._choose_transfer_fallback(
                    role_slots,
                    healthy,
                    infer_model_family(settings[0], settings[1]),
                    is_oversight,
                    frontline_families,
                )
                target: ModelSettings = (
                    fallback[0],
                    fallback[1],
                    self._preserve_transfer_effort(settings[2], fallback),
                )
                if target != fallback:
                    role_slots.setdefault(target, _SlotSpec(quota=0))
                    if fallback in adopted and role_slots.get(fallback) == _SlotSpec(quota=0):
                        role_slots.pop(fallback, None)
                        if fallback in healthy:
                            healthy.remove(fallback)
                    if target not in healthy:
                        healthy.append(target)
                if target not in self._slots.get(role, {}):
                    logger.info(
                        "Adopted healthy fallback model {} (effort={}) for depleted role {}",
                        f"{target[0]}/{target[1]}",
                        target[2],
                        role.role_name,
                    )
                fb = role_slots[target]
                new_quota: Quota = (
                    "unlimited"
                    if (fb.quota == "unlimited" or moved.quota == "unlimited")
                    else fb.quota + moved.quota
                )
                if moved.max_capacity is not None or fb.max_capacity is not None:
                    m_cap = self._spec_capacity(moved)
                    f_cap = self._spec_capacity(fb)
                    new_cap: Quota | None = (
                        "unlimited"
                        if (f_cap == "unlimited" or m_cap == "unlimited")
                        else int(f_cap) + int(m_cap)
                    )
                    zero_cap: Quota | None = 0
                else:
                    new_cap, zero_cap = None, None
                sub_limit = (
                    max(fb.subagent_limit, moved.subagent_limit)
                    if fb.subagent_limit is not None and moved.subagent_limit is not None
                    else (
                        fb.subagent_limit if fb.subagent_limit is not None else moved.subagent_limit
                    )
                )
                role_slots[settings] = replace(moved, quota=0, elastic=False, max_capacity=zero_cap)
                role_slots[target] = _SlotSpec(
                    quota=new_quota,
                    subagent_limit=sub_limit,
                    profiles=(*fb.profiles, *moved.profiles),
                    elastic=fb.elastic or moved.elastic,
                    max_capacity=new_cap,
                )

        mutated = effective_slots != self._slots
        self._slots = effective_slots
        return mutated

    async def reconcile_quota_recovery(self) -> bool:
        """Probe tracked exhausted models off-loop, then clear recovered pairs and re-project `_slots`."""
        if not self.has_depleted_quota_shift:
            return False
        tracked_seq = self.exhaustion_ledger.quota_tracked_pairs_with_seq()
        recovered = (
            await asyncio.to_thread(
                probe_recovered_pairs, tuple(tracked_seq), self.session_directory
            )
            if tracked_seq
            else []
        )
        async with self.scheduler_condition:
            cleared = False
            for pair in recovered:
                cleared |= self.exhaustion_ledger.clear_model(
                    pair, expected_seq=tracked_seq.get(pair)
                )
            mutated = self.transfer_depleted_role_quotas()
            self._projected_ledger_version = self.exhaustion_ledger.version
            changed = cleared or mutated
            if changed:
                self.notify_quota_state_changed()
        if changed:
            self._notify_shared_ledger_siblings()
        return changed

    async def report_harness_exhausted(self, harness_name: str, reason: str) -> bool:
        norm = canonical_harness_name(harness_name)
        async with self.scheduler_condition:
            newly = self.exhaustion_ledger.mark_harness(norm, reason)
            mutated = self.transfer_depleted_role_quotas()
            self._projected_ledger_version = self.exhaustion_ledger.version
            changed = newly or mutated
            if changed:
                self.notify_quota_state_changed()
            slot_roles_ok = all(
                self.has_healthy_role_quota(role)
                for role, rs in self._slots.items()
                if role not in self.entry_roles and any(spec.quota != 0 for spec in rs.values())
            )
            has_healthy_donors = bool(self._healthy_session_donor_settings(self._slots))
            companions_ok = has_healthy_donors or all(
                any(
                    not self.is_pair_exhausted(
                        canonical_harness_name(alloc.harness)
                        if alloc.harness is not None
                        else self.default_harness,
                        alloc.model,
                    )
                    for alloc in comp_allocs
                    if alloc.quota != 0
                )
                for comp_allocs in self.companion_allocations.values()
                if any(alloc.quota != 0 for alloc in comp_allocs)
            )
            has_fb = slot_roles_ok and companions_ok
        if changed:
            self._notify_shared_ledger_siblings()
        return has_fb

    async def reconcile_harness_budget_exhaustion(
        self, still_exhausted: Mapping[str, str]
    ) -> list[str]:
        normalized: dict[CanonicalHarness, str] = {}
        for raw_hk, reason in still_exhausted.items():
            cleaned = raw_hk.strip().lower()
            if cleaned in ("claude_code", "claude-code"):
                cleaned = "claude"
            with suppress(ValueError):
                normalized[canonical_harness_name(cleaned)] = reason
        async with self.scheduler_condition:
            cleared = self.exhaustion_ledger.reconcile_harnesses(normalized)
            if not cleared:
                return []
            self.transfer_depleted_role_quotas()
            self._projected_ledger_version = self.exhaustion_ledger.version
            self.notify_quota_state_changed()
        self._notify_shared_ledger_siblings()
        return [str(hk) for hk in cleared]

    async def try_failover_member_account_in_place(
        self,
        agent: BaseAgent,
        *,
        reason: str | None = None,
    ) -> str | None:
        slot = self.active_agents.get(agent)
        pair, cur_pid, target_model, target_pid = await run_member_account_failover_io(
            agent,
            session_directory=self.session_directory,
            active_slot_harness_model=(slot[1][0], slot[1][1]) if slot is not None else None,
            raw_reason=(reason or "").strip(),
        )
        if target_pid is None:
            return None
        async with self.scheduler_condition:
            self.exhaustion_ledger.clear_model(pair)
            self.transfer_depleted_role_quotas()
            self._projected_ledger_version = self.exhaustion_ledger.version
            for member in tuple(self.active_agents):
                if canonical_harness_name(member.agent_runtime.harness_name) == pair[0]:
                    member.agent_runtime.sync_profile_reload_if_needed()
            logger.info(
                "Switched {} seat {} in place from {} to {} after quota exhaustion on {}",
                pair[0],
                agent.get_full_name(),
                cur_pid,
                target_pid,
                target_model or pair[0],
            )
            self.notify_quota_state_changed()
        self._notify_shared_ledger_siblings()
        return target_pid

    async def report_quota_exhausted(
        self,
        agent: BaseAgent,
        *,
        reason: str | None = None,
    ) -> bool:
        raw_reason = (reason or "").strip()
        if await self.try_failover_member_account_in_place(agent, reason=raw_reason) is not None:
            return self.has_healthy_role_quota(type(agent))
        slot = self.active_agents.get(agent)
        harness, model, _, _, cur_pid = resolve_agent_exhaustion_target(
            agent,
            active_slot_harness_model=(slot[1][0], slot[1][1]) if slot is not None else None,
            raw_reason=raw_reason,
        )
        pair: ModelPair = (harness, model)
        session_dir = self.session_directory or agent.agent_runtime.workflow_directory
        siblings: list[ModelPair] = []
        if cur_pid != SIGNED_OUT_PROFILE_ID:
            cands = tuple(
                dict.fromkeys(
                    (sh, sm)
                    for rs in tuple(self._slots.values())
                    for sh, sm, _ in tuple(rs)
                    if sh == harness
                    and (sh, sm) != pair
                    and not (sm is None and sh not in ISOLATED_PROFILE_HARNESSES)
                    and not self.is_pair_exhausted(sh, sm)
                )
            )
            if cands:
                siblings = await asyncio.to_thread(
                    probe_depleted_sibling_pairs,
                    harness,
                    cur_pid,
                    cands,
                    session_dir,
                    now=time.time(),
                )
        async with self.scheduler_condition:
            newly = self.exhaustion_ledger.mark_model(
                pair, reason=raw_reason, quota_tracked=cur_pid != SIGNED_OUT_PROFILE_ID
            )
            for sib in siblings:
                newly |= self.exhaustion_ledger.mark_model(
                    sib, reason=raw_reason, quota_tracked=True, overwrite_reason=False
                )
            mutated = self.transfer_depleted_role_quotas()
            self._projected_ledger_version = self.exhaustion_ledger.version
            changed = newly or mutated
            self.notify_quota_state_changed(quota_mutated=changed)
            has_healthy = self.has_healthy_role_quota(type(agent))
        if changed:
            self._notify_shared_ledger_siblings()
        return has_healthy

    async def sync_exhaustion_from(self, source: "AgentScheduler") -> bool:
        """Reconcile exhausted models/harnesses with `source` and re-project effective role quotas."""
        if self.exhaustion_ledger is source.exhaustion_ledger:
            async with self.scheduler_condition:
                ver = self.exhaustion_ledger.version
                mutated = self.transfer_depleted_role_quotas()
                advanced = ver != self._projected_ledger_version
                self._projected_ledger_version = ver
                if mutated or advanced:
                    self.notify_quota_state_changed()
                    return True
                self.scheduler_condition.notify_all()
                return False
        snap = source.exhaustion_ledger.snapshot_for_sync()
        if (
            not snap[0]
            and not snap[1]
            and not self.has_depleted_quota_shift
            and not self.exhaustion_ledger.has_any()
        ):
            return False
        async with self.scheduler_condition:
            changed = self.exhaustion_ledger.apply_external_sync(id(source.exhaustion_ledger), snap)
            changed |= self.transfer_depleted_role_quotas()
            self._projected_ledger_version = self.exhaustion_ledger.version
            if changed:
                self.notify_quota_state_changed()
            else:
                self.scheduler_condition.notify_all()
            return changed

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _prepare_request_slots_unlocked(
        self,
        agent_class: type[BaseAgent],
        request: AgentCreationRequest,
        agent_config: AgentConfig | None,
        is_entry_agent: bool,
    ) -> None:
        default_slot: ModelSettings = (self.default_harness, None, None)
        if (
            agent_config is not None
            and agent_config.effort is None
            and request.settings is not None
            and request.settings not in self._slots[agent_class]
        ):
            raw_none: ModelSettings = (request.settings[0], request.settings[1], None)
            if raw_none in self._slots[agent_class]:
                request.settings = raw_none
        if is_entry_agent:
            self.entry_roles.add(agent_class)
            ex_s, ex_spec = next(
                iter(self._slots[agent_class].items()), (default_slot, _SlotSpec(quota=1))
            )
            entry_q: Quota = "unlimited" if ex_spec.quota == "unlimited" else max(1, ex_spec.quota)
            req_s = request.settings
            eff_s: ModelSettings = (
                ex_s[0] if ex_s != default_slot else (req_s[0] if req_s else self.default_harness),
                req_s[1] if (req_s and req_s[1] is not None) else ex_s[1],
                req_s[2] if (req_s and req_s[2] is not None) else ex_s[2],
            )
            request.settings = eff_s
            cur = self._slots[agent_class].get(eff_s)
            if cur is None or (cur.quota != "unlimited" and cur.quota < 1):
                spec = _SlotSpec(quota=entry_q)
                self._slots[agent_class] = {eff_s: spec}
                self._declared_slots[agent_class] = {eff_s: spec}
        elif (
            agent_config is not None
            and request.settings is not None
            and request.settings not in self._slots[agent_class]
            and default_slot in self._slots[agent_class]
        ):
            updated = dict(self._slots[agent_class])
            updated[request.settings] = updated.pop(default_slot)
            self._slots[agent_class] = updated
            decl = dict(self._declared_slots.get(agent_class, {}))
            if default_slot in decl:
                decl[request.settings] = decl.pop(default_slot)
                self._declared_slots[agent_class] = decl
            else:
                self._declared_slots[agent_class] = dict(updated)

    def _raise_if_request_starved_unlocked(
        self,
        agent_class: type[BaseAgent],
        request: AgentCreationRequest,
        is_entry_agent: bool,
        workflow: "BaseWorkflow",
    ) -> None:
        pinned_exh = request.settings is not None and self.is_pair_exhausted(
            request.settings[0], request.settings[1]
        )
        pinned_zero = (
            request.settings is not None
            and self.slot_quota(agent_class, request.settings) == 0
            and not (
                request.preferred_exclude_family is not None
                and infer_model_family(request.settings[0], request.settings[1])
                != request.preferred_exclude_family
                and self.can_borrow_zero_quota_checker_donor(
                    agent_class,
                    request.settings,
                    occupied=Counter(),
                    excluded_family=request.preferred_exclude_family,
                )
            )
        )
        role_dep = (
            not is_entry_agent
            and request.settings is None
            and not self.has_healthy_role_quota(agent_class)
        )
        if not (pinned_exh or pinned_zero or role_dep):
            return
        reason = self._describe_role_exhaustion(agent_class, request.settings)
        if pinned_zero and not pinned_exh:
            reason = f"{reason} (allocated quota is 0)"
        if (
            not is_entry_agent
            and not workflow.storage_abandoned
            and any(
                self.has_healthy_role_quota(r)
                for r in self._slots
                if r is not agent_class and r not in self.entry_roles
            )
        ):
            enqueue_coordinator_event(
                workflow.session_directory,
                kind="escalation_request",
                source="scheduler",
                summary=(
                    f"Role `{agent_class.role_name}` exhausted all eligible models ({reason}) "
                    "while sibling roles remain active; reallocate healthy authorized models "
                    "via `submit_task` or pause for quota recovery."
                ),
                coalesce_key=f"role_quota_exhausted:{agent_class.role_name}",
                relay_to_team=False,
            )
        raise AgentQuotaExhaustedError(
            f"Role {agent_class.role_name} has no healthy model quota remaining: {reason}"
        )

    async def _start_reserved_agent(
        self,
        agent: BaseAgent,
        *,
        agent_name: str,
        workgroup: "Workgroup",
        workflow: "BaseWorkflow",
        workspace_id: str,
        is_entry_agent: bool,
        focus_pane: bool | None,
        dormant: bool,
        prior_role_saved: str | None,
        wrote_saved: bool,
        historical_names: tuple[str, ...],
    ) -> None:
        transient_fails = quota_failovers = 0
        retry_limit = min(
            max(1, workflow.config.max_attempts), BaseAgent.TRANSIENT_TURN_RETRY_LIMIT
        )
        started = quota_err = False
        try:
            while True:
                try:
                    await agent.agent_runtime.start(
                        workspace_id,
                        initial_state=workflow.effective_sidebar_state(agent),
                        is_entry=is_entry_agent,
                        focus_pane=focus_pane,
                        dormant=dormant,
                        system_prompt=agent.system_prompt,
                    )
                    workgroup.consume_saved_member_name(agent_name)
                    workflow.schedule_publish_agent_states(delay_seconds=0.05)
                    started = True
                    break
                except BaseException as error:
                    classified: AgentTurnError | None = None
                    retry_delay = 0.0
                    if isinstance(error, AgentQuotaExhaustedError):
                        error.agent = error.agent or agent
                        is_quota = True
                    elif (
                        not workflow.shutting_down
                        and isinstance(error, TURN_RUNTIME_EXCEPTIONS)
                        and not isinstance(error, AgentTurnError)
                    ):
                        m = agent.agent_runtime.agent_config.model
                        lbl = f"{agent.get_full_name()} ({m})" if m else agent.get_full_name()
                        classified, retry_delay = classify_turn_error(
                            lbl,
                            error,
                            model_verified=agent.ensure_model_verified_from_history(),
                            configured_model=m,
                            harness=agent.agent_runtime.harness_name,
                        )
                        is_quota = isinstance(classified, AgentQuotaExhaustedError)
                        if isinstance(classified, AgentQuotaExhaustedError):
                            classified.agent = agent
                    else:
                        is_quota = False
                    if (
                        is_quota
                        and not workflow.shutting_down
                        and quota_failovers < 8
                        and await self.try_failover_member_account_in_place(
                            agent, reason=str(classified or error)
                        )
                        is not None
                    ):
                        quota_failovers += 1
                        agent.agent_runtime.sync_profile_reload_if_needed()
                        if quota_failovers > 1:
                            await asyncio.sleep(min(5.0, 0.5 * quota_failovers))
                        continue
                    if (
                        isinstance(classified, AgentTransientTurnError)
                        and not workflow.shutting_down
                        and transient_fails + 1 < retry_limit
                    ):
                        transient_fails += 1
                        detail_text = str(error)
                        if is_burst_rate_limit_fault(detail_text):
                            burst_harness = canonical_harness_name(
                                agent.agent_runtime.agent_config.harness
                            )
                            burst_auth = agent.agent_runtime.session_auth_mode()
                            if (
                                burst_harness in ISOLATED_PROFILE_HARNESSES
                                and not is_non_oauth_auth_mode(burst_auth, burst_harness)
                            ):
                                burst_launched = agent.agent_runtime.launched_profile_stamp
                                burst_profile = (
                                    burst_launched[0]
                                    if (
                                        burst_launched is not None
                                        and burst_launched[0]
                                        and burst_launched[0] != SIGNED_OUT_PROFILE_ID
                                    )
                                    else agent.agent_runtime.resolve_member_oauth_profile_id()
                                )
                                if burst_profile != SIGNED_OUT_PROFILE_ID:
                                    burst_model = (
                                        agent.agent_runtime.model_selection()[0]
                                        or agent.agent_runtime.agent_config.model
                                    )
                                    await asyncio.to_thread(
                                        record_profile_burst_cooldown,
                                        burst_harness,
                                        burst_profile,
                                        model=burst_model,
                                        reason=detail_text,
                                        retry_after_seconds=parse_burst_retry_delay_seconds(
                                            detail_text
                                        ),
                                    )
                                    backup = await asyncio.to_thread(
                                        failover_member_oauth_profile,
                                        burst_harness,
                                        self.session_directory
                                        or agent.agent_runtime.workflow_directory,
                                        agent.workgroup.workgroup_name,
                                        agent.agent_name,
                                        exhausted_profile_id=burst_profile,
                                        model=burst_model,
                                    )
                                    if backup is not None:
                                        agent.agent_runtime.sync_profile_reload_if_needed()
                                        continue
                        delay = min(
                            45.0, max(1.0, retry_delay) * (2 ** (transient_fails - 1))
                        ) * random.uniform(0.80, 1.25)
                        logger.warning(
                            "Retrying transient startup error on {} (attempt {}/{}, backoff {:.1f}s): {}",
                            agent.get_full_name(),
                            transient_fails,
                            retry_limit - 1,
                            delay,
                            error,
                        )
                        await asyncio.sleep(delay)
                        continue
                    quota_err = is_quota
                    if classified is not None:
                        raise classified from error
                    raise
        except BaseException:
            self._starting_agents.discard(agent)
            if not started:
                if workgroup.agents.get(agent_name) is agent:
                    workgroup.agents.pop(agent_name, None)
                if (
                    not agent.agent_runtime.conversation_files()
                    and agent_name not in historical_names
                ):
                    workgroup.restore_saved_role_name(
                        type(agent).role_name,
                        agent_name,
                        prior_role_saved=prior_role_saved,
                        wrote_role_saved_name=wrote_saved,
                    )
                agent.release_inflight_mailbox_claims()
                target_state = AgentState.QUOTA_EXHAUSTED if quota_err else AgentState.FAILED
                try:
                    await self._close_runtime_uncancelled(agent)
                    agent.state = target_state
                    with suppress(BaseException):
                        await agent.set_state(target_state)
                finally:
                    await self.release(agent, force_release_oauth_lease=True)
            raise
        finally:
            self._starting_agents.discard(agent)

    def _build_updated_slot_tables(
        self,
        role_allocations: Mapping[str, Sequence[AgentAllocation]],
        elastic_slots: bool | None,
        *,
        declared_snapshot: Mapping[type[BaseAgent], Mapping[ModelSettings, _SlotSpec]]
        | None = None,
        slots_snapshot: Mapping[type[BaseAgent], Mapping[ModelSettings, _SlotSpec]] | None = None,
        entry_roles_snapshot: Collection[type[BaseAgent]] | None = None,
    ) -> tuple[
        dict[type[BaseAgent], dict[ModelSettings, _SlotSpec]],
        dict[str, tuple[AgentAllocation, ...]],
        tuple[tuple[ModelSettings, bool], ...],
        dict[ModelPair, frozenset[str] | None],
    ]:
        from forersi.agent_runtimes.antigravity.customizations import agy_model_supported_efforts

        base_declared = declared_snapshot if declared_snapshot is not None else self._declared_slots
        base_slots = slots_snapshot if slots_snapshot is not None else self._slots
        entry_roles = entry_roles_snapshot if entry_roles_snapshot is not None else self.entry_roles
        updated_roles: dict[type[BaseAgent], dict[ModelSettings, _SlotSpec]] = {}
        updated_comps = {
            name: tuple(role_allocations.get(name, ())) for name in self.companion_role_names
        }
        supported_efforts: dict[ModelPair, frozenset[str] | None] = {}
        comp_donors: list[tuple[ModelSettings, bool]] = []
        for allocs in updated_comps.values():
            for alloc in allocs:
                nh = (
                    canonical_harness_name(alloc.harness) if alloc.harness else self.default_harness
                )
                eff = alloc.effort or default_effort_for_harness_model(
                    nh, alloc.model, session_directory=self.session_directory
                )
                if nh == "antigravity" and alloc.model:
                    supported_efforts.setdefault(
                        (nh, alloc.model), agy_model_supported_efforts(alloc.model)
                    )
                comp_donors.append(((nh, alloc.model, eff), alloc.quota != 0))
        available_kbs_lower = {item.lower() for item in self.available_session_knowledge_names}
        for name, role in self.role_classes.items():
            if name not in role_allocations and role in entry_roles:
                updated_roles[role] = dict(base_declared.get(role) or base_slots[role])
                continue
            merged_q: dict[ModelSettings, Quota] = {}
            merged_cap: dict[ModelSettings, Quota] = {}
            merged_el: dict[ModelSettings, bool] = {}
            merged_sub: dict[ModelSettings, int] = {}
            merged_prof: dict[ModelSettings, list[RoleAllocationProfile]] = {}
            for alloc in role_allocations.get(name, ()):
                skills = tuple(dict.fromkeys(s.strip() for s in alloc.skills if s and s.strip()))
                if skills:
                    available_skills_lower = {
                        item.lower() for item in self.available_session_skill_names
                    }
                    if not available_skills_lower:
                        raise ValueError(
                            f"Role {name!r} allocation requested skills {list(skills)}, "
                            "but no session skills are mounted (pass --skill or leave skills empty)."
                        )
                    unknown_skills = [
                        s
                        for s in skills
                        if s not in self.available_session_skill_names
                        and s.lower() not in available_skills_lower
                    ]
                    if unknown_skills:
                        raise ValueError(
                            f"Unknown skill(s) {unknown_skills} in role {name!r} allocation; "
                            f"available session skills: {sorted(self.available_session_skill_names)}."
                        )
                kbs = tuple(dict.fromkeys(k.strip() for k in alloc.knowledge if k and k.strip()))
                if kbs:
                    if not available_kbs_lower:
                        raise ValueError(
                            f"Role {name!r} allocation requested knowledge {list(kbs)}, "
                            "but no session knowledge packages are mounted (pass --knowledge, "
                            "extra_knowledge, or leave knowledge empty)."
                        )
                    unknown_kbs: list[str] = []
                    for kb in kbs:
                        pkg_tok, sub_tok = parse_knowledge_slice_spec(kb)
                        if (
                            pkg_tok not in self.available_session_knowledge_names
                            and pkg_tok.lower() not in available_kbs_lower
                        ):
                            unknown_kbs.append(kb)
                            continue
                        if sub_tok is not None:
                            avail_cats = self.available_session_knowledge_categories.get(
                                pkg_tok.lower(), frozenset()
                            )
                            if sub_tok not in avail_cats:
                                raise ValueError(
                                    f"Unknown knowledge subtopic {kb!r} in role {name!r} allocation; "
                                    f"available categories under {pkg_tok!r}: {sorted(avail_cats)}."
                                )
                    if unknown_kbs:
                        raise ValueError(
                            f"Unknown knowledge package(s) {unknown_kbs} in role {name!r} allocation; "
                            "available session knowledge: "
                            f"{sorted(self.available_session_knowledge_names)}."
                        )
                is_el = (
                    bool(elastic_slots)
                    if elastic_slots is not None
                    else bool(self.default_elastic_slots)
                )
                nh = (
                    canonical_harness_name(alloc.harness) if alloc.harness else self.default_harness
                )
                eff = alloc.effort or default_effort_for_harness_model(
                    nh, alloc.model, session_directory=self.session_directory
                )
                if nh == "antigravity" and alloc.model:
                    supported_efforts.setdefault(
                        (nh, alloc.model), agy_model_supported_efforts(alloc.model)
                    )
                key: ModelSettings = (nh, alloc.model, eff)
                pq = merged_q.get(key, 0)
                merged_q[key] = (
                    "unlimited"
                    if (pq == "unlimited" or alloc.quota == "unlimited")
                    else pq + alloc.quota
                )
                pc = merged_cap.get(key, 0)
                if pc == "unlimited" or alloc.quota == "unlimited":
                    merged_cap[key] = "unlimited"
                else:
                    merged_cap[key] = int(pc) + (
                        int(alloc.quota) * 2 if is_el else int(alloc.quota)
                    )
                if alloc.quota == "unlimited" or alloc.quota > 0:
                    merged_el[key] = merged_el.get(key, False) or is_el
                    merged_prof.setdefault(key, []).append(
                        RoleAllocationProfile(
                            quota=alloc.quota,
                            specialty=alloc.specialty.strip(),
                            skills=skills,
                            knowledge=kbs,
                        )
                    )
                else:
                    merged_el.setdefault(key, False)
                if alloc.max_subagents is not None:
                    prev_sub = merged_sub.get(key)
                    merged_sub[key] = (
                        max(prev_sub, alloc.max_subagents)
                        if prev_sub is not None
                        else alloc.max_subagents
                    )
            updated_roles[role] = (
                {
                    k: _SlotSpec(
                        quota=qv,
                        subagent_limit=merged_sub.get(k),
                        profiles=tuple(merged_prof.get(k, ())),
                        elastic=merged_el.get(k, False) and qv != 0,
                        max_capacity=merged_cap[k],
                    )
                    for k, qv in merged_q.items()
                }
                if merged_q
                else {
                    (self.default_harness, None, None): _SlotSpec(
                        quota=0, elastic=False, max_capacity=0
                    )
                }
            )
        return updated_roles, updated_comps, tuple(comp_donors), supported_efforts

    def _schedule_condition_wakeup(self) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        async def _notify() -> None:
            async with self.scheduler_condition:
                self.scheduler_condition.notify_all()

        task = loop.create_task(_notify())
        self._wakeup_tasks.add(task)
        task.add_done_callback(self._wakeup_tasks.discard)

    def _notify_shared_ledger_siblings(self) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        for sibling in self.exhaustion_ledger.bound_schedulers():
            if sibling is self:
                continue

            async def _reproject(target: AgentScheduler = sibling) -> None:
                async with target.scheduler_condition:
                    ver = target.exhaustion_ledger.version
                    mutated = target.transfer_depleted_role_quotas()
                    advanced = ver != target._projected_ledger_version
                    target._projected_ledger_version = ver
                    if mutated or advanced:
                        target.notify_quota_state_changed()

            task = loop.create_task(_reproject())
            self._wakeup_tasks.add(task)
            task.add_done_callback(self._wakeup_tasks.discard)

    @staticmethod
    async def _close_runtime_uncancelled(agent: BaseAgent) -> None:
        close_task = asyncio.create_task(agent.agent_runtime.close())
        deadline = time.monotonic() + _CLOSE_CLEANUP_TIMEOUT_SECONDS
        while not close_task.done():
            rem = deadline - time.monotonic()
            if rem <= 0.0:
                close_task.cancel()
                with suppress(BaseException):
                    await asyncio.wait((close_task,), timeout=2.0)
                if close_task.done() and not close_task.cancelled():
                    with suppress(BaseException):
                        close_task.exception()
                else:
                    close_task.add_done_callback(lambda t: None if t.cancelled() else t.exception())
                return
            try:
                await asyncio.wait((close_task,), timeout=rem)
            except asyncio.CancelledError:
                continue
        if close_task.done() and not close_task.cancelled():
            with suppress(BaseException):
                close_task.exception()

    def _frontline_families(
        self, effective_slots: Mapping[type[BaseAgent], Mapping[ModelSettings, _SlotSpec]]
    ) -> frozenset[str]:
        families: set[str] = set()

        def _collect(
            slots_map: Mapping[type[BaseAgent], Mapping[ModelSettings, _SlotSpec]],
        ) -> None:
            for role, rs in tuple(slots_map.items()):
                if role.role_name in _FRONTLINE_ROLE_NAMES:
                    for s, spec in tuple(rs.items()):
                        if spec.quota != 0 and not self.is_pair_exhausted(s[0], s[1]):
                            families.add(infer_model_family(s[0], s[1]))

        _collect(effective_slots)
        if not families:
            for sib in self.exhaustion_ledger.bound_schedulers():
                if sib is not self:
                    _collect(sib._slots)
        return frozenset(families)

    @staticmethod
    def _choose_transfer_fallback(
        role_slots: Mapping[ModelSettings, _SlotSpec],
        healthy: Sequence[ModelSettings],
        moved_family: str,
        is_oversight: bool,
        frontline_families: frozenset[str],
    ) -> ModelSettings:
        if is_oversight and frontline_families:
            cross = [c for c in healthy if infer_model_family(c[0], c[1]) not in frontline_families]
            same_cross = [c for c in cross if infer_model_family(c[0], c[1]) == moved_family]
            cands = same_cross or cross or list(healthy)
        else:
            same = [c for c in healthy if infer_model_family(c[0], c[1]) == moved_family]
            cands = same or list(healthy)
        return next(
            (c for c in cands if (spec := role_slots.get(c)) is not None and spec.quota != 0),
            cands[0],
        )

    def _preserve_transfer_effort(
        self, moved_effort: ReasoningEffort | None, fallback: ModelSettings
    ) -> ReasoningEffort | None:
        fb_h, fb_m, fb_eff = fallback
        if moved_effort is None or (fb_eff is None and fb_h == "antigravity"):
            return fb_eff
        moved_rank = _EFFORT_RANK[moved_effort]
        fb_rank = _EFFORT_RANK[fb_eff] if fb_eff is not None else -1
        if moved_rank <= fb_rank:
            return fb_eff
        supported = set(HARNESS_SUPPORTED_EFFORTS.get(fb_h, ()))
        if fb_h == "antigravity":
            supported.discard("xhigh")
            if fb_m and (fb_h, fb_m) in self._cached_model_efforts:
                model_sup = self._cached_model_efforts[(fb_h, fb_m)]
                if not model_sup:
                    return fb_eff
                supported &= set(model_sup)
        eligible = [
            e for e in _EFFORT_LADDER if e in supported and fb_rank <= _EFFORT_RANK[e] <= moved_rank
        ]
        return eligible[-1] if eligible else fb_eff

    @staticmethod
    def _spec_capacity(spec: _SlotSpec) -> Quota:
        if spec.max_capacity is not None:
            return spec.max_capacity
        return (
            "unlimited"
            if spec.quota == "unlimited"
            else (int(spec.quota) * 2 if spec.elastic else int(spec.quota))
        )

    def _healthy_session_donor_settings(
        self,
        source_slots: Mapping[type[BaseAgent], Mapping[ModelSettings, _SlotSpec]] | None = None,
    ) -> list[ModelSettings]:
        active: list[ModelSettings] = []
        standby: list[ModelSettings] = []
        seen: set[ModelSettings] = set()
        for role, rs in tuple((source_slots or self._declared_slots).items()):
            if role in self.entry_roles:
                continue
            for s, spec in tuple(rs.items()):
                if s[1] is None or s in seen or self.is_pair_exhausted(s[0], s[1]):
                    continue
                seen.add(s)
                (active if spec.quota != 0 else standby).append(s)
        for s, is_active in self._companion_donor_settings:
            if s in seen or self.is_pair_exhausted(s[0], s[1]):
                continue
            seen.add(s)
            (active if is_active else standby).append(s)
        return [*active, *standby]

    def _describe_role_exhaustion(
        self, role: type[BaseAgent], pinned: ModelSettings | None = None
    ) -> str:
        base = self._declared_slots.get(role) or self._slots.get(role, {})
        pairs = [(pinned[0], pinned[1])] if pinned is not None else [(s[0], s[1]) for s in base]
        details = []
        for hk, mk in pairs:
            lbl = (
                f"{'agy' if hk == 'antigravity' else hk}/{mk}"
                if mk
                else ("agy" if hk == "antigravity" else hk)
            )
            reason = self.exhaustion_ledger.reason_for(hk, mk)
            details.append(f"{lbl} ({reason})" if reason else lbl)
        return "; ".join(dict.fromkeys(details)) or role.role_name

    def _select_allocation_profile(
        self,
        slot_key: Slot,
        *,
        agent_config: AgentConfig | None,
        preferred_profile: AllocationProfileTuple | None = None,
    ) -> tuple[str, tuple[str, ...], tuple[str, ...]]:
        if agent_config and (
            agent_config.specialty or agent_config.skills or agent_config.knowledge
        ):
            return (agent_config.specialty.strip(), agent_config.skills, agent_config.knowledge)
        spec = self._slot_spec(slot_key[0], slot_key[1])
        profiles = spec.profiles if spec is not None else ()
        if not profiles:
            return "", (), ()
        counts: Counter[AllocationProfileTuple] = Counter()
        for m, occ in tuple(self.active_agents.items()):
            if occ == slot_key:
                cfg = m.agent_runtime.agent_config
                counts[m.specialty, cfg.skills, cfg.knowledge] += 1
        if preferred_profile is not None:
            sig = (
                preferred_profile[0].strip(),
                tuple(preferred_profile[1]),
                tuple(preferred_profile[2]),
            )
            total: Quota = 0
            saw = False
            for p in profiles:
                if (p.specialty, p.skills, p.knowledge) == sig:
                    saw = True
                    total = (
                        "unlimited"
                        if (p.quota == "unlimited" or total == "unlimited")
                        else int(total) + int(p.quota)
                    )
            if saw and (total == "unlimited" or counts.get(sig, 0) < int(total)):
                return sig
        rem = dict(counts)
        for p in profiles:
            sig = (p.specialty, p.skills, p.knowledge)
            used = rem.get(sig, 0)
            if p.quota == "unlimited" or used < p.quota:
                return sig
            rem[sig] = used - p.quota
        return profiles[-1].specialty, profiles[-1].skills, profiles[-1].knowledge

    def _has_individually_over_quota_slot(
        self, role: type[BaseAgent], occupied: Counter[Slot]
    ) -> bool:
        for (occ_role, occ_s), count in occupied.items():
            if occ_role is not role or count <= 0:
                continue
            lim: Quota = (
                0 if self.is_pair_exhausted(occ_s[0], occ_s[1]) else self.slot_quota(role, occ_s)
            )
            if lim == 0 and self.can_borrow_zero_quota_checker_donor(
                role, occ_s, occupied=occupied, include_existing_occupancy=True
            ):
                continue
            if (cap := self.max_role_slots(role, lim, settings=occ_s)) is not None and count > cap:
                return True
        return False
