# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Workgroup containers that manage collaborating agent sessions within a workflow."""

from __future__ import annotations

import asyncio
from collections.abc import Collection, Iterator, Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING

from loguru import logger
from pydantic import BaseModel, ConfigDict

from forersi.agent_runtimes import canonical_harness_name
from forersi.agent_runtimes.usage.store import (
    next_seat_member_name,
    parse_member_seat_and_generation,
    role_seat_prefix,
    split_member_reference,
)
from forersi.workflow_runtimes.base_agent import AgentState, BaseAgent
from forersi.workflow_runtimes.mailbox import (
    MessageDelivery,
    canonicalize_logical_seat,
)
from forersi.workflow_runtimes.state_graph import (
    InboxMessage,
    is_direct_oversight_sender,
    strip_self_speaker_prefix,
)

if TYPE_CHECKING:
    from forersi.workflow_runtimes.base_workflow import BaseWorkflow
    from forersi.workflow_runtimes.mailbox import SessionMailbox

__all__ = [
    "InboxNoticeCheckpoint",
    "Workgroup",
    "Workgroups",
]


class InboxNoticeCheckpoint(BaseModel):
    """Unread workflow, Watchdog, Supervisor, or 1-to-1 peer notice persisted across resume."""

    model_config = ConfigDict(extra="ignore")

    sender: str = "workflow"
    message: str
    coalesce_key: str | None = None
    recipient: str | None = None
    urgent: bool = False


class Workgroup:
    """Own the collaborating agent instances belonging to one logical workgroup."""

    def __init__(
        self,
        workgroup_name: str,
        *,
        saved_agent_names: Mapping[str, str] | None = None,
        saved_member_names: Sequence[str] = (),
        messages_directory: Path | None = None,
        workflow: BaseWorkflow | None = None,
    ) -> None:
        """Bind `workgroup_name`, optional saved resume member names, and owning `workflow`."""
        self.workgroup_name = workgroup_name
        self.saved_agent_names: dict[str, str] = dict(saved_agent_names or {})
        self.saved_member_names: list[str] = list(dict.fromkeys(saved_member_names))
        self.messages_directory: Path | None = messages_directory
        self._workflow: BaseWorkflow | None = workflow
        self.agents: dict[str, BaseAgent] = {}
        self.retired_records: dict[str, tuple[Path, ...]] = {}
        self.saved_inboxes: dict[str, list[InboxMessage]] = {}
        self._lifecycle_lock = asyncio.Lock()
        self._closing_agents: set[int] = set()

    def _mailbox(self) -> SessionMailbox | None:
        if self._workflow is not None:
            return self._workflow.mailbox
        for member in tuple(self.agents.values()):
            return member.mailbox
        return None

    def member[AgentT: BaseAgent](self, role: type[AgentT]) -> AgentT:
        """Return the active member of `role` in a workgroup with one instance per role."""
        (member,) = (agent for agent in tuple(self.agents.values()) if isinstance(agent, role))
        return member

    def members_of_role[AgentT: BaseAgent](self, role: type[AgentT]) -> list[AgentT]:
        """Return active and dormant members of `role` currently registered in this workgroup."""
        return [agent for agent in tuple(self.agents.values()) if isinstance(agent, role)]

    def is_member_retired(self, agent_name: str) -> bool:
        """Return `True` when `agent_name` is already archived in `self.retired_records`."""
        _, bare_name = split_member_reference(agent_name)
        target = bare_name or agent_name.strip()
        if not target:
            return False
        return (
            f"{self.workgroup_name}/{target}" in self.retired_records
            or target in self.retired_records
        )

    def active_member_names(self) -> tuple[str, ...]:
        """Return live and reserved non-retired member names in logical `(seat, generation)` order."""
        candidates: list[str] = [
            name
            for name, agent in tuple(self.agents.items())
            if not agent.state.is_terminal and not self.is_member_retired(name)
        ]
        for saved_name in (*self.saved_member_names, *self.saved_agent_names.values()):
            if saved_name and not self.is_member_retired(saved_name):
                candidates.append(saved_name)
        return tuple(sorted(dict.fromkeys(candidates), key=_member_seat_sort_key))

    def peek_saved_member_name(self, role_prefix: str) -> str | None:
        """Return the earliest unused non-retired saved member name matching `role_prefix`."""
        for candidate in sorted(self.saved_member_names, key=_member_seat_sort_key):
            if candidate in self.agents or self.is_member_retired(candidate):
                continue
            if parse_member_seat_and_generation(candidate)[0] == role_prefix:
                return candidate
        return None

    def resolve_saved_member_name(
        self,
        role_name: str,
        *,
        explicit_saved_name: str | None = None,
        allow_role_saved_fallback: bool = True,
    ) -> str | None:
        """Resolve the saved seat name a new `role_name` member would reuse under current occupancy."""
        if explicit_saved_name is not None:
            return explicit_saved_name if explicit_saved_name not in self.agents else None
        if (pooled := self.peek_saved_member_name(role_seat_prefix(role_name))) is not None:
            return pooled
        if allow_role_saved_fallback:
            role_saved = self.saved_agent_names.get(role_name)
            if (
                role_saved is not None
                and role_saved not in self.agents
                and not self.is_member_retired(role_saved)
            ):
                return role_saved
        return None

    def restore_saved_role_name(
        self,
        role_name: str,
        agent_name: str,
        *,
        prior_role_saved: str | None,
        wrote_role_saved_name: bool,
    ) -> None:
        """Roll back `saved_agent_names[role_name]` when a newly assigned member fails before starting."""
        if not wrote_role_saved_name or self.saved_agent_names.get(role_name) != agent_name:
            return
        if prior_role_saved is not None and not self.is_member_retired(prior_role_saved):
            self.saved_agent_names[role_name] = prior_role_saved
        else:
            self.saved_agent_names.pop(role_name, None)

    def allocate_member_name_for_role(
        self,
        role_name: str,
        *,
        is_entry_agent: bool,
        role_counter: int,
        active_peer_names: Collection[str],
        historical_names: Collection[str],
        explicit_saved_name: str | None = None,
        allow_role_saved_fallback: bool = True,
    ) -> tuple[str, bool, int]:
        """Allocate a member seat name and return `(agent_name, wrote_role_saved, next_counter)`."""
        role_prefix = role_seat_prefix(role_name)
        wrote_saved = False
        if explicit_saved_name is not None and explicit_saved_name not in self.agents:
            saved_name: str | None = (
                self.allocate_successor_member_name(
                    explicit_saved_name, historical_names=historical_names
                )
                if self.is_member_retired(explicit_saved_name)
                else explicit_saved_name
            )
        else:
            saved_name = self.resolve_saved_member_name(
                role_name,
                explicit_saved_name=None,
                allow_role_saved_fallback=allow_role_saved_fallback,
            )

        if saved_name is not None:
            agent_name = saved_name
        elif (
            is_entry_agent
            and role_counter == 0
            and not self.is_member_retired(role_prefix)
            and role_prefix not in historical_names
        ):
            agent_name = role_prefix
            self.saved_agent_names[role_name] = agent_name
            wrote_saved = True
        elif is_entry_agent:
            agent_name = self.allocate_successor_member_name(
                role_prefix, historical_names=historical_names
            )
            self.saved_agent_names[role_name] = agent_name
            wrote_saved = True
        else:
            agent_name = self.allocate_role_member_name(
                role_prefix,
                active_peer_names=active_peer_names,
                historical_names=historical_names,
            )
            if allow_role_saved_fallback:
                cur_saved = self.saved_agent_names.get(role_name)
                if cur_saved is None or self.is_member_retired(cur_saved):
                    self.saved_agent_names[role_name] = agent_name
                    wrote_saved = True

        parsed_prefix, seat_num, _ = parse_member_seat_and_generation(agent_name)
        active_seats = {
            s_num
            for cand in (*active_peer_names, agent_name)
            if (parsed := parse_member_seat_and_generation(cand))[0] == role_prefix
            and (s_num := parsed[1]) >= 1
        }
        if active_seats:
            next_counter = max(active_seats)
        elif agent_name == role_prefix or parsed_prefix == role_prefix:
            next_counter = max(role_counter, seat_num if seat_num > 0 else 1)
        else:
            next_counter = role_counter
        return agent_name, wrote_saved, next_counter

    def allocate_successor_member_name(
        self,
        prior_name: str,
        *,
        historical_names: Collection[str] = (),
    ) -> str:
        """Return the next seat-preserving successor name (`explorer-9` -> `explorer-9-2`)."""
        retired_short = {
            full_key.partition("/")[2] or full_key for full_key in self.retired_records
        }
        historical_clean = {
            split_member_reference(name)[1] or name.strip()
            for name in historical_names
            if name and name.strip()
        }
        occupied = {
            *self.agents.keys(),
            *self.saved_member_names,
            *self.saved_agent_names.values(),
            *retired_short,
            *historical_clean,
        }
        return next_seat_member_name(prior_name, occupied)

    def resolve_logical_seat_member_name(
        self,
        role_prefix: str,
        seat_number: int,
        *,
        historical_names: Collection[str] = (),
    ) -> str:
        """Resolve the active or next non-retired generation name for `(role_prefix, seat_number)`."""
        base_name = f"{role_prefix}-{seat_number}"
        for live_name, member in tuple(self.agents.items()):
            if (
                member.state != AgentState.FAILED
                and not self.is_member_retired(live_name)
                and parse_member_seat_and_generation(live_name)[:2] == (role_prefix, seat_number)
            ):
                return live_name
        for saved_name in (*self.saved_member_names, *self.saved_agent_names.values()):
            if (
                saved_name
                and not self.is_member_retired(saved_name)
                and parse_member_seat_and_generation(saved_name)[:2] == (role_prefix, seat_number)
            ):
                return saved_name
        retired_short = {
            full_key.partition("/")[2] or full_key for full_key in self.retired_records
        }
        historical_clean = {
            split_member_reference(name)[1] or name.strip()
            for name in historical_names
            if name and name.strip()
        }
        seat_retired = any(
            parse_member_seat_and_generation(existing)[:2] == (role_prefix, seat_number)
            for existing in (*retired_short, *historical_clean)
        )
        if not seat_retired:
            return base_name
        return self.allocate_successor_member_name(
            base_name,
            historical_names=historical_clean,
        )

    def allocate_role_member_name(
        self,
        role_prefix: str,
        *,
        active_peer_names: Collection[str] = (),
        historical_names: Collection[str] = (),
    ) -> str:
        """Allocate `<role>-<k>` or `<role>-<k>-<gen>` on the lowest vacant logical seat `k >= 1`."""
        retired_short = {
            full_key.partition("/")[2] or full_key for full_key in self.retired_records
        }
        active_names: set[str] = {
            name
            for name, member in tuple(self.agents.items())
            if member.state != AgentState.FAILED and not self.is_member_retired(name)
        }
        for saved_name in (*self.saved_member_names, *self.saved_agent_names.values()):
            if saved_name and not self.is_member_retired(saved_name):
                active_names.add(saved_name)
        for peer_name in active_peer_names:
            _, bare_peer = split_member_reference(peer_name)
            clean_peer = bare_peer or peer_name.strip()
            if clean_peer:
                active_names.add(clean_peer)

        active_seats: set[int] = set()
        for candidate in active_names:
            cand_prefix, cand_seat, _ = parse_member_seat_and_generation(candidate)
            if cand_prefix == role_prefix and cand_seat >= 1:
                active_seats.add(cand_seat)

        vacant_seat = 1
        while vacant_seat in active_seats:
            vacant_seat += 1

        historical_clean = {
            split_member_reference(name)[1] or name.strip()
            for name in historical_names
            if name and name.strip()
        }
        occupied = {
            *self.agents.keys(),
            *self.saved_member_names,
            *self.saved_agent_names.values(),
            *active_names,
            *retired_short,
            *historical_clean,
        }
        base_seat_name = f"{role_prefix}-{vacant_seat}"
        seat_had_history = any(
            parse_member_seat_and_generation(existing)[:2] == (role_prefix, vacant_seat)
            for existing in occupied
        )
        if not seat_had_history:
            return base_seat_name
        return next_seat_member_name(base_seat_name, occupied)

    def consume_saved_member_name(self, agent_name: str) -> None:
        """Remove `agent_name` from `self.saved_member_names` once member startup succeeds."""
        if agent_name in self.saved_member_names:
            self.saved_member_names.remove(agent_name)

    def _should_keep_saved_notice(
        self,
        agent_name: str,
        entry: Mapping[str, object],
    ) -> bool:
        """Keep oversight/system notices and verified 1-to-1 worker mail while dropping legacy broadcasts."""
        raw_message = str(entry.get("message") or "").strip()
        if not raw_message:
            return False
        raw_key = entry.get("coalesce_key")
        if isinstance(raw_key, str) and raw_key.strip():
            return True
        sender = str(entry.get("sender") or "workflow").strip()
        if is_direct_oversight_sender(sender):
            return True
        raw_recipient = entry.get("recipient")
        return _is_point_to_point_worker_notice_for_seat(
            workgroup_name=self.workgroup_name,
            agent_name=agent_name,
            sender=sender,
            message=raw_message,
            recipient=raw_recipient if isinstance(raw_recipient, str) else None,
        )

    def _logical_seat_for(self, agent_name: str) -> str:
        return canonicalize_logical_seat(
            agent_name,
            default_workgroup=self.workgroup_name,
        )

    def has_saved_inbox_for(
        self,
        agent_name: str,
        *,
        role_prefix: str | None = None,
        extra_reserved_names: Sequence[str] = (),
    ) -> bool:
        """Return whether `mailbox.sqlite3` holds at least one pending message for `agent_name`'s seat."""
        _ = role_prefix, extra_reserved_names
        seat = self._logical_seat_for(agent_name)
        mb = self._mailbox()
        if mb is not None and mb.has_pending(seat):
            return True
        return bool(self.saved_inboxes.get(agent_name))

    def pop_saved_inbox(
        self,
        agent_name: str,
        *,
        role_prefix: str | None = None,
        extra_reserved_names: Sequence[str] = (),
    ) -> list[InboxMessage]:
        """Migrate any legacy `saved_inboxes` buffer into `mailbox.sqlite3` and return empty list."""
        _ = role_prefix, extra_reserved_names
        legacy = self.saved_inboxes.pop(agent_name, None)
        if legacy:
            self.stash_saved_inbox(agent_name, legacy)
        return []

    def drain_saved_inbox_into(
        self,
        agent: BaseAgent,
        *,
        role_prefix: str | None = None,
        extra_reserved_names: Sequence[str] = (),
    ) -> int:
        """Migrate any legacy buffer into `mailbox.sqlite3` and report pending count for `agent`."""
        _ = role_prefix, extra_reserved_names
        legacy = self.saved_inboxes.pop(agent.agent_name, None)
        if legacy:
            self.stash_saved_inbox(agent.agent_name, legacy)
        mb = self._mailbox() or agent.mailbox
        return len(mb.peek_pending(agent.logical_seat_full_name))

    def stash_saved_inbox(
        self,
        agent_name: str,
        messages: Sequence[InboxMessage],
        *,
        prepend: bool = False,
    ) -> None:
        """Durably enqueue unread inbox notices into `mailbox.sqlite3` under `agent_name`'s logical seat."""
        _ = prepend
        seat = self._logical_seat_for(agent_name)
        mb = self._mailbox()
        for entry in messages:
            if not self._should_keep_saved_notice(agent_name, entry):
                continue
            raw_key = entry.get("coalesce_key")
            clean_key = raw_key.strip() if isinstance(raw_key, str) and raw_key.strip() else None
            raw_recipient = entry.get("recipient")
            clean_recipient = (
                raw_recipient.strip()
                if isinstance(raw_recipient, str) and raw_recipient.strip()
                else f"{self.workgroup_name}/{agent_name}"
            )
            delivery = (
                MessageDelivery.PREEMPT_STEER if entry.get("urgent") else MessageDelivery.NEXT_STEP
            )
            if mb is not None:
                mb.enqueue_message(
                    seat,
                    sender=str(entry["sender"]),
                    body=str(entry["message"]),
                    recipient=clean_recipient,
                    delivery=delivery,
                    coalesce_key=clean_key,
                )
            else:
                item: InboxMessage = {
                    "sender": str(entry["sender"]),
                    "message": str(entry["message"]),
                }
                if entry.get("urgent"):
                    item["urgent"] = True
                self.saved_inboxes.setdefault(agent_name, []).append(item)

    def has_active_members(self, roles: Sequence[type[BaseAgent]] = ()) -> bool:
        """Return whether every required role (or existing member) is live and non-dormant."""
        agents_snapshot = tuple(self.agents.values())
        if roles:
            return all(
                any(
                    isinstance(agent, role) and not agent.state.is_terminal
                    for agent in agents_snapshot
                )
                for role in roles
            )
        return bool(agents_snapshot) and all(
            not agent.state.is_terminal for agent in agents_snapshot
        )

    _MEMBER_CLOSE_TIMEOUT_SECONDS = 30.0

    async def reactivate_members(self, workflow: BaseWorkflow) -> bool:
        """Reactivate dormant `RETIRED` or quota-recovered `is_paused_like` members in place."""
        async with self._lifecycle_lock:
            await self._discard_failed_members_unlocked(
                external_slot_ownership=workflow.owns_workgroup_member_names_externally(
                    self.workgroup_name
                )
            )
            for agent in tuple(self.agents.values()):
                if agent.agent_runtime.closed or agent.state == AgentState.RETIRED:
                    await self._discard_member_unlocked(agent)
                elif agent.state.is_paused_like:
                    cfg = agent.agent_runtime.agent_config
                    if not workflow.agent_scheduler.is_pair_exhausted(
                        canonical_harness_name(cfg.harness),
                        cfg.model,
                    ):
                        await agent.set_state(agent.idle_state)
            return self.has_active_members()

    async def close_members(self, *, retire: bool = True) -> None:
        """Close all active members concurrently under `_lifecycle_lock`, recording history only if `retire=True`."""
        async with self._lifecycle_lock:
            members = tuple(self.agents.values())
            if not members:
                return
            results = await asyncio.gather(
                *(self._discard_member_unlocked(agent, record_retired=retire) for agent in members),
                return_exceptions=True,
            )
            for result in results:
                if isinstance(result, BaseException):
                    raise result

    async def discard_member(
        self,
        agent: BaseAgent,
        *,
        forget_saved_name: bool = False,
        record_retired: bool = True,
    ) -> None:
        """Close `agent`, optionally archive its retired transcript paths, and remove it from `self.agents`."""
        async with self._lifecycle_lock:
            await self._discard_member_unlocked(
                agent,
                forget_saved_name=forget_saved_name,
                record_retired=record_retired,
            )

    async def _discard_member_unlocked(
        self,
        agent: BaseAgent,
        *,
        forget_saved_name: bool = False,
        record_retired: bool = True,
    ) -> None:
        """Internal unlocked member teardown guarded by identity checks on `self.agents`."""
        agent_id = id(agent)
        if self.agents.get(agent.agent_name) is not agent or agent_id in self._closing_agents:
            return
        self._closing_agents.add(agent_id)
        if self.agents.get(agent.agent_name) is agent:
            self.agents.pop(agent.agent_name, None)
        if forget_saved_name:
            if self.saved_agent_names.get(agent.role_name) == agent.agent_name:
                self.saved_agent_names.pop(agent.role_name, None)
            if agent.agent_name in self.saved_member_names:
                self.saved_member_names.remove(agent.agent_name)
        prior_files = agent.agent_runtime.conversation_files()
        try:
            try:
                async with asyncio.timeout(self._MEMBER_CLOSE_TIMEOUT_SECONDS):
                    await agent.close(retire=record_retired)
            except TimeoutError:
                logger.warning(
                    "Timed out after {:.1f}s closing member {}; continuing teardown.",
                    self._MEMBER_CLOSE_TIMEOUT_SECONDS,
                    agent.get_full_name(),
                )
        finally:
            try:
                # Pending messages already live durably in `mailbox.sqlite3` by `logical_seat`;
                # simply release any remaining `IN_FLIGHT` claim tokens cleanly without double-copying.
                agent.release_inflight_mailbox_claims()
                if record_retired:
                    key = agent.get_full_name()
                    current_files = agent.agent_runtime.conversation_files() or prior_files
                    self.retired_records[key] = tuple(
                        dict.fromkeys((*self.retired_records.get(key, ()), *current_files))
                    )
            finally:
                if self.agents.get(agent.agent_name) is agent:
                    self.agents.pop(agent.agent_name, None)
                self._closing_agents.discard(agent_id)

    async def discard_failed_members(
        self,
        *,
        external_slot_ownership: bool = False,
    ) -> list[BaseAgent]:
        """Close and remove any `FAILED` members, assigning seat-preserving successor names."""
        async with self._lifecycle_lock:
            return await self._discard_failed_members_unlocked(
                external_slot_ownership=external_slot_ownership,
            )

    async def _discard_failed_members_unlocked(
        self,
        *,
        external_slot_ownership: bool = False,
    ) -> list[BaseAgent]:
        """Internal unlocked scan and teardown for `FAILED` members."""
        failed = [
            agent for agent in tuple(self.agents.values()) if agent.state == AgentState.FAILED
        ]
        if not failed:
            return []
        successor_by_role: dict[str, str] = {}
        successor_members: list[str] = []
        reserved: set[str] = set()
        for agent in failed:
            next_name = self.allocate_successor_member_name(
                agent.agent_name,
                historical_names=reserved,
            )
            reserved.add(next_name)
            if not external_slot_ownership:
                successor_members.append(next_name)
            if self.saved_agent_names.get(agent.role_name) == agent.agent_name:
                successor_by_role[agent.role_name] = next_name
        try:
            results = await asyncio.gather(
                *(self._discard_member_unlocked(agent, forget_saved_name=True) for agent in failed),
                return_exceptions=True,
            )
        finally:
            for next_name in successor_members:
                if next_name not in self.saved_member_names:
                    self.saved_member_names.append(next_name)
            for role_key, next_name in successor_by_role.items():
                self.saved_agent_names.setdefault(role_key, next_name)
        for agent, result in zip(failed, results, strict=True):
            if isinstance(result, asyncio.CancelledError):
                raise result
            if isinstance(result, Exception):
                logger.warning(
                    "Ignoring close error while discarding failed peer {}: {}",
                    agent.get_full_name(),
                    result,
                )
        return failed


class Workgroups(Mapping[str, Workgroup]):
    """Registry of named workgroups owned by a `BaseWorkflow` instance."""

    def __init__(self, workflow: BaseWorkflow) -> None:
        """Create the workflow's `global` workgroup before any agents launch."""
        self.workflow = workflow
        self.workgroup_sequence = 0
        self.global_workgroup = Workgroup(
            workflow.config.GLOBAL_WORKGROUP_NAME,
            messages_directory=self._resolve_messages_directory(),
            workflow=workflow,
        )
        self.workgroups_by_name = {self.global_workgroup.workgroup_name: self.global_workgroup}

    def _resolve_messages_directory(self) -> Path | None:
        """Return `<team_root>/runtime/messages` for 1-to-1 mail provenance."""
        with suppress(Exception):
            root_wf = self.workflow.team_root_workflow()
            shared_docs = getattr(root_wf, "shared_docs", None)
            messages_dir = getattr(shared_docs, "messages_directory", None)
            if isinstance(messages_dir, Path):
                return messages_dir
        return None

    def __getitem__(self, workgroup_name: str) -> Workgroup:
        """Return the registered `Workgroup` named `workgroup_name`."""
        return self.workgroups_by_name[workgroup_name]

    def __iter__(self) -> Iterator[str]:
        """Iterate over registered workgroup names in creation order."""
        return iter(self.workgroups_by_name)

    def __len__(self) -> int:
        """Return the number of registered workgroups."""
        return len(self.workgroups_by_name)

    def ensure(
        self,
        workgroup_name: str,
        *,
        saved_agent_names: Mapping[str, str] | None = None,
        saved_member_names: Sequence[str] = (),
    ) -> Workgroup:
        """Return existing `workgroup_name` or register a named role pool / workgroup container."""
        existing = self.workgroups_by_name.get(workgroup_name)
        if existing is not None:
            if saved_agent_names:
                for role_key, name in saved_agent_names.items():
                    existing.saved_agent_names.setdefault(role_key, name)
            for member_name in saved_member_names:
                if (
                    member_name not in existing.saved_member_names
                    and member_name not in existing.agents
                ):
                    existing.saved_member_names.append(member_name)
            return existing
        created = Workgroup(
            workgroup_name,
            saved_agent_names=saved_agent_names,
            saved_member_names=saved_member_names,
            messages_directory=self._resolve_messages_directory(),
            workflow=self.workflow,
        )
        self.workgroups_by_name[workgroup_name] = created
        return created

    def snapshot_pending_inboxes(self) -> dict[str, list[InboxNoticeCheckpoint]]:
        """Return empty dict because unread notices persist transactionally in `mailbox.sqlite3`."""
        return {}

    def restore_pending_inboxes(
        self,
        pending_inboxes: Mapping[str, Sequence[InboxNoticeCheckpoint]],
    ) -> None:
        """Migrate legacy checkpointed unread notices into `mailbox.sqlite3` on resume."""
        for full_name, notices in pending_inboxes.items():
            group_name, sep, member_name = full_name.partition("/")
            if not sep or not group_name or not member_name or not notices:
                continue
            group = self.ensure(group_name)
            restored: list[InboxMessage] = []
            for notice in notices:
                item: InboxMessage = {"sender": notice.sender, "message": notice.message}
                if notice.coalesce_key:
                    item["coalesce_key"] = notice.coalesce_key
                if notice.recipient:
                    item["recipient"] = notice.recipient
                if notice.urgent:
                    item["urgent"] = True
                restored.append(item)
            group.stash_saved_inbox(member_name, restored)

    def snapshot_member_names(
        self,
        *,
        exclude_workgroups: Collection[str] = (),
    ) -> dict[str, list[str]]:
        """Snapshot live and reserved non-retired member names per workgroup for `checkpoint.json`."""
        excluded = set(exclude_workgroups)
        snapshots: dict[str, list[str]] = {}
        for wg_name, group in tuple(self.workgroups_by_name.items()):
            if wg_name in excluded:
                continue
            names = list(group.active_member_names())
            if names:
                snapshots[wg_name] = names
        return snapshots

    def clear_pending_inboxes(self) -> None:
        """Clear unread inbox entries in `mailbox.sqlite3` scoped to this workflow's seats.

        Root workflows clear the entire session mailbox on conclusion; attached sidecars share the
        parent's `mailbox.sqlite3` and must clear ONLY seats owned by their own workgroups.
        """
        if self.workflow._attached_parent() is None:
            self.workflow.mailbox.clear_pending()
        else:
            owned_seats: set[str] = set()
            for group in tuple(self.values()):
                for agent in tuple(group.agents.values()):
                    owned_seats.add(agent.logical_seat_full_name)
                for saved_name in (*group.saved_member_names, *group.saved_agent_names.values()):
                    if saved_name:
                        owned_seats.add(group._logical_seat_for(saved_name))
            for seat in owned_seats:
                self.workflow.mailbox.clear_pending(seat)
        for group in tuple(self.values()):
            group.saved_inboxes.clear()
            for agent in tuple(group.agents.values()):
                agent.clear_pending_inbox()


def _member_seat_sort_key(agent_name: str) -> tuple[int, int, str]:
    """Order workgroup member names by `(seat_number, generation, role_prefix)`."""
    prefix, seat, generation = parse_member_seat_and_generation(agent_name)
    return (seat, generation, prefix)


def _seat_matches_member_identity(
    *,
    workgroup_name: str,
    agent_name: str,
    candidate_workgroup: str | None,
    candidate_member: str,
) -> bool:
    """Return whether `(candidate_workgroup, candidate_member)` addresses `agent_name`'s seat."""
    if candidate_workgroup is not None and candidate_workgroup != workgroup_name:
        return False
    if candidate_member == agent_name:
        return True
    target_prefix, target_seat, _ = parse_member_seat_and_generation(agent_name)
    cand_prefix, cand_seat, _ = parse_member_seat_and_generation(candidate_member)
    return cand_prefix == target_prefix and cand_seat == target_seat and target_seat >= 1


def _is_point_to_point_worker_notice_for_seat(
    *,
    workgroup_name: str,
    agent_name: str,
    sender: str,
    message: str,
    recipient: str | None = None,
) -> bool:
    """Return whether a persisted worker-sent notice explicitly targets `agent_name`'s seat."""
    body = strip_self_speaker_prefix(sender, message)
    if not body:
        return False

    clean_recipient = (recipient or "").strip()
    if not clean_recipient:
        return False

    rec_wg, sep, rec_member = clean_recipient.partition("/")
    return _seat_matches_member_identity(
        workgroup_name=workgroup_name,
        agent_name=agent_name,
        candidate_workgroup=rec_wg.strip() if sep else None,
        candidate_member=rec_member.strip() if sep else clean_recipient,
    )
