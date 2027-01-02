# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Read-only projections and mtime caches for `sidecar-*` graphs and companion pools."""

from __future__ import annotations

import json
import re
import sqlite3
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from forersi.agent_runtimes.base_runtime import (
    COMPLETED_WORKFLOW_TOKENS,
    PAUSED_PANE_STATES,
    TERMINAL_PANE_STATES,
)
from forersi.agent_runtimes.usage.saved_transcript import discover_saved_members
from forersi.agent_runtimes.usage.store import (
    infer_role_name,
    split_member_reference,
)
from forersi.config import UiLanguage, WorkflowConfig
from forersi.reporting import (
    BASELINE_ID,
    ComparisonKey,
    MeasuredBaseline,
    comparison_baseline,
    group_measurements,
)
from forersi.sessions.location import read_session_workflow_record
from forersi.ui.tui.work_progress.i18n import (
    COLOR_AMBER,
    COLOR_BLUE,
    COLOR_GREEN,
    COLOR_LAVENDER,
    COLOR_SKY,
    COLOR_SLATE,
    clean_model_label,
    translate,
)
from forersi.ui.tui.work_progress.i18n import bilingual_text as _bi
from forersi.ui.tui.work_progress.session.subworkflows import (
    file_stat_signature,
    read_json_object,
    resolve_session_ref_dir,
)
from forersi.ui.tui.work_progress.session.subworkflows import parse_strict_int as _strict_int
from forersi.workflow_runtimes.exploration_pool import (
    ExplorationItem,
    ExplorationPool,
    format_node_status_badge,
    format_seconds,
)
from forersi.workflow_runtimes.exploration_pool.task_state import read_task_stop
from forersi.workflow_runtimes.handoffs.roster import (
    read_saved_role_quota_caps,
    reconcile_checkpoint_seat_rosters,
)
from forersi.workflow_runtimes.knowledge.shared_docs import count_cached_corpus_entries
from forersi.workflow_runtimes.knowledge.store import (
    INDEX_FILENAME,
    KNOWLEDGE_DIR_NAME,
    KnowledgeEntry,
    KnowledgeStore,
    parse_knowledge_markdown,
    resolve_session_knowledge_directory,
)
from forersi.workflow_runtimes.mailbox import mailbox_db_path
from forersi.workflow_runtimes.monitoring.activity_log import read_activity_records
from forersi.workflow_runtimes.monitoring.session_snapshot import resolve_cache_subdirs
from forersi.workflow_runtimes.subworkflows import resolve_enclosing_parent_session_dir

__all__ = [
    "CheckerVerdictNode",
    "CompanionSidecarBundle",
    "KnowledgeCardNode",
    "SidecarGraphPollCache",
    "SidecarViewProjection",
    "TeamContextCard",
    "WatchdogAuditNode",
    "build_own_sidecar_delivery_bundle",
    "companion_sidecar_stat_signature",
    "extract_watchdog_review_number",
    "read_companion_sidecar_bundle",
    "resolve_viewer_knowledge_directory",
]

type _Fam = Literal["knowledge", "checker", "watchdog"]
type _Verdict = Literal["mature", "reference", "rejected", "reviewing"]
type _Pool = tuple[
    tuple[ExplorationItem, ...],
    dict[str, ExplorationItem],
    dict[ComparisonKey, MeasuredBaseline],
    dict[str, tuple[Path, Path]],
]

_REP_RE = re.compile(r"^(?:(.+)-)?review-(\d+)\.md$")
_WD_REFL = re.compile(
    r"strategic\s+reflection|wave-over-wave|supervision\s+spend\s+share|战略反思|全局战略反思|波次迭代|监督花费占比|单节点净突破",
    re.I,
)
_WD_ROUT = re.compile(r"incremental\s+circuit-breaker|routine\s+wakeup|增量熔断|常规增量", re.I)
_CHK_H2 = re.compile(
    r"^##\s+Node\s+`?#([A-Za-z0-9][A-Za-z0-9._-]*)`?\s+\(((?:APPROVED|MATURE|REFERENCE|ACCEPT|RETIRE|REVISE|REJECTED)[^)]*)\)",
    re.I,
)
_REL_MD = re.compile(
    r"(?:\[[^\[\]\n]+\]\(|`)((?:(?:\.\./)+|\./)?[a-z0-9][a-z0-9-]*(?:/[a-z0-9][a-z0-9-]*)*\.md)(?:\)|`)"
)
_NID_RE = re.compile(r"(?<![A-Za-z0-9_/.-])#(\d{1,4})(?![A-Za-z0-9_.-])")
_SEAT_RE = re.compile(
    r"(?<![A-Za-z0-9_/-])(?:[a-z][a-z0-9_-]*+/)?((?:resource[-_]manager|explorer|experimenter|checker|watchdog|knowledge|coordinator|supervisor|maintainer)(?:-\d+){0,2})\b"
)
_CLEAN_RE = re.compile(r"[（(]内部团队已接手[^）)]*[）)][:：]?|^(?:#{1,6}\s+|[-*]\s+|\d+[.)]\s+)+")
_REL_H = frozenset({"Related Work", "相关工作与知识关联"})
_EMP_H = frozenset(
    {
        "Experimental Setup",
        "Results",
        "Results and Boundaries",
        "Applicability and Boundaries",
        "Related Work",
        "实验环境与任务设定",
        "效果",
        "效果与边界",
        "适用场景与边界",
        "相关工作与知识关联",
    }
)
_PREFIXES: tuple[tuple[str, _Fam, str], ...] = (
    ("sidecar-knowledge-distill", "knowledge", "distill"),
    ("sidecar-knowledge-survey", "knowledge", "survey"),
    ("sidecar-knowledge", "knowledge", "live"),
    ("sidecar-checker", "checker", "checker"),
    ("sidecar-watchdog", "watchdog", "watchdog"),
)
_SPOT_CHECK_STEPS = frozenset({"spot_check_node", "spot_check"})


def _as_map(v: object) -> Mapping[str, Any]:
    return v if isinstance(v, Mapping) else {}


def _list(m: Mapping[str, Any], k: str) -> list[Any]:
    return v if isinstance(v := m.get(k), list) else []


def _strs(seq: Sequence[object]) -> tuple[str, ...]:
    return tuple(str(v) for v in seq if v is not None and str(v) != "")


def _members(d: Path) -> list[Mapping[str, Any]]:
    raw = _as_map(read_json_object(d / WorkflowConfig.RUNTIME_DIR_NAME / "agent_states.json"))
    return [m for m in _list(raw, "members") if isinstance(m, Mapping)]


def _ckpt(d: Path) -> Mapping[str, Any]:
    return _as_map(
        read_json_object(d / WorkflowConfig.RUNTIME_DIR_NAME / "workflow" / "checkpoint.json")
    )


def _cached[K, V](
    cache: dict[K, tuple[tuple[int, int], V]], key: K, path: Path, fn: Callable[[], V]
) -> V:
    sig = file_stat_signature(path)
    if sig is not None and (hit := cache.get(key)) and hit[0] == sig:
        return hit[1]
    val = fn()
    if sig is not None:
        cache[key] = (sig, val)
    return val


def _classify(wf: str, d: Path) -> tuple[_Fam, str] | None:
    for tok in (wf.strip().lower(), d.name.strip().lower()):
        for pre, fam, mode in _PREFIXES:
            if tok.startswith(pre):
                return fam, mode
    return None


def _sidecar_dirs(parent: Path) -> list[tuple[Path, _Fam]]:
    root = parent.resolve() / WorkflowConfig.SUBWORKFLOWS_DIR_NAME
    if not root.is_dir():
        return []
    out: list[tuple[Path, _Fam]] = []
    with suppress(OSError):
        for p in sorted(root.iterdir()):
            if p.is_dir() and not p.is_symlink() and (cl := _classify("", p)):
                out.append((p, cl[0]))
    return out


@dataclass(frozen=True, slots=True)
class TeamContextCard:
    column: Literal["upstream", "downstream"]
    group_title: str
    title: str
    header_left: str = ""
    header_right: str = ""
    status_glyph: str = "●"
    status_text: str = ""
    color: str = "default"
    working: bool = False
    muted: bool = False
    item_ids: tuple[str, ...] = ()
    click_action: str = ""


@dataclass(frozen=True, slots=True)
class KnowledgeCardNode:
    entry: KnowledgeEntry
    script_names: tuple[str, ...] = ()
    related_rel_paths: tuple[str, ...] = ()
    empirical_node_ids: tuple[str, ...] = ()
    origin_kind: Literal["live", "distill", "survey"] = "live"
    curation_turn: int = 0

    @property
    def node_key(self) -> str:
        return f"kb:{self.entry.relative_path}"

    @property
    def script_count(self) -> int:
        return len(self.script_names)


@dataclass(frozen=True, slots=True)
class CheckerVerdictNode:
    node_key: str
    verdict: _Verdict
    parent_keys: tuple[str, ...]
    title: str
    item: ExplorationItem | None = None
    report_path: Path | None = None
    review_number: int | None = None
    verdict_reason: str = ""
    author_agent: str = ""
    author_model: str = ""
    checker_agent: str = ""
    checker_model: str = ""
    review_seconds: float | None = None

    @property
    def exploration_id(self) -> str | None:
        return self.item.exploration_id if self.item is not None else None


@dataclass(frozen=True, slots=True)
class WatchdogAuditNode:
    report_path: Path
    review_number: int
    auditor_agent: str
    action: str
    is_intervention: bool
    is_reflection: bool
    reflection_cycle: int | None
    headline: str
    target_nodes: tuple[str, ...] = ()
    target_seats: tuple[str, ...] = ()

    @property
    def node_key(self) -> str:
        return f"wd:{self.report_path.name}"


@dataclass(frozen=True, slots=True)
class CompanionSidecarBundle:
    raw_members: tuple[tuple[str, Mapping[str, Any]], ...] = ()
    workgroup_notes: tuple[tuple[str, str], ...] = ()
    workgroup_deliveries: tuple[tuple[str, int], ...] = ()
    checker_reviews_by_agent: tuple[tuple[str, int], ...] = ()
    active_checker_items_by_agent: tuple[tuple[str, tuple[str, ...]], ...] = ()
    active_spot_check_items_by_agent: tuple[tuple[str, tuple[str, ...]], ...] = ()


@dataclass(frozen=True, slots=True)
class _VerdictRow:
    exploration_id: str
    outcome: Literal["mature", "reference", "rejected"]
    reason: str
    checker_agent: str
    review_number: int
    report_path: Path


@dataclass(frozen=True, slots=True)
class _CheckinMeta:
    is_reflection: bool
    action_kind: str
    had_intervention: bool
    target_nodes: tuple[str, ...]
    target_seats: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class SidecarViewProjection:
    family: _Fam
    mode: str
    target_session_directory: Path | None = None
    target_session_name: str = ""
    knowledge_nodes: tuple[KnowledgeCardNode, ...] = ()
    checker_nodes: tuple[CheckerVerdictNode, ...] = ()
    watchdog_nodes: tuple[WatchdogAuditNode, ...] = ()
    team_context_cards: tuple[TeamContextCard, ...] = ()
    target_items_by_id: Mapping[str, ExplorationItem] = field(default_factory=dict)
    target_baselines: Mapping[ComparisonKey, MeasuredBaseline] = field(default_factory=dict)
    target_record_paths: Mapping[str, tuple[Path, Path]] = field(default_factory=dict)

    def graph_signature(self) -> tuple[object, ...]:
        csig = tuple(
            (
                n.node_key,
                n.verdict,
                n.parent_keys,
                n.title,
                n.report_path,
                n.review_number,
                n.verdict_reason,
                n.author_agent,
                n.author_model,
                n.checker_agent,
                n.checker_model,
                None if n.review_seconds is None else round(n.review_seconds),
            )
            for n in self.checker_nodes
        )
        return (
            self.family,
            self.mode,
            self.target_session_name,
            self.knowledge_nodes,
            csig,
            self.watchdog_nodes,
            self.team_context_cards,
        )


def resolve_viewer_knowledge_directory(
    session_directory: Path,
    raw_checkpoint: Mapping[str, object] | None = None,
    *,
    root_session_directory: Path | None = None,
) -> Path:
    own = resolve_session_knowledge_directory(session_directory, raw_checkpoint)
    if (own / INDEX_FILENAME).is_file():
        return own
    cl = _classify("", session_directory)
    if cl and cl[0] == "checker":
        tgt = _target_dir(
            session_directory, root_session_directory or session_directory, raw_checkpoint
        )
        if tgt and ((b := (tgt / KNOWLEDGE_DIR_NAME).resolve()) / INDEX_FILENAME).is_file():
            return b
    return own


def extract_watchdog_review_number(report_path: Path, *, fallback: int = 1) -> int:
    return int(m.group(2)) if (m := _REP_RE.match(report_path.name)) else fallback


def _is_done(d: Path) -> bool:
    rec = _as_map(read_session_workflow_record(d))
    if (
        str(rec.get("state") or rec.get("status") or "").strip().lower()
        in COMPLETED_WORKFLOW_TOKENS
    ):
        return True
    with suppress(OSError, ValueError):
        return bool((s := read_task_stop(d)) and s.is_natural_completion)
    return False


def read_companion_sidecar_bundle(
    session_directory: Path, *, items: Sequence[ExplorationItem], language: UiLanguage
) -> CompanionSidecarBundle:
    """Collect attached sidecar members, delivery counts, and status notes for a parent session.

    Called by `SessionReadModel._poll_team` off the UI event loop when viewing a non-sidecar
    session so attached `sidecar-{checker,watchdog,knowledge-*}` seats appear in the Agent Team
    canvas alongside their live review/curation progress.
    """
    sidecars = _sidecar_dirs(session_directory)
    if not sidecars:
        return CompanionSidecarBundle()
    resolved_session = session_directory.resolve()
    is_zh = language == "zh"
    idle_states = PAUSED_PANE_STATES | TERMINAL_PANE_STATES
    parent_done = _is_done(resolved_session)
    parent_live = any(
        str(m.get("state") or "ready") not in idle_states for m in _members(resolved_session)
    )
    raw_members: list[tuple[str, Mapping[str, Any]]] = []
    workgroup_notes: dict[str, str] = {}
    workgroup_deliveries: dict[str, int] = {}
    checker_reviews: dict[str, int] = defaultdict(int)
    active_checker_items: dict[str, tuple[str, ...]] = {}
    active_spot_check_items: dict[str, tuple[str, ...]] = {}
    for item in items:
        if (
            item.checker_name
            and item.status in ("mature", "reference", "rejected", "retired")
            and (bare_checker := split_member_reference(item.checker_name)[1])
        ):
            checker_reviews[bare_checker] += 1

    for sidecar_dir, family in sidecars:
        checkpoint, recorded_entries = _ckpt(sidecar_dir), _members(sidecar_dir)
        recorded_pairs = {
            (wg, ag)
            for m in recorded_entries
            if (wg := str(m.get("workgroup") or "").strip())
            and (ag := str(m.get("agent") or "").strip())
        }
        discovered_pairs = discover_saved_members(sidecar_dir)
        active_roster, retired_roster = (
            reconcile_checkpoint_seat_rosters(
                checkpoint,
                discovered_pairs=discovered_pairs,
                recorded_state_pairs=recorded_pairs,
                role_quota_caps=read_saved_role_quota_caps(sidecar_dir),
            )
            if checkpoint
            else (set(), set())
        )
        sidecar_live = parent_live or any(
            str(m.get("state") or "ready") not in idle_states
            for m in recorded_entries
            if m.get("workgroup") and m.get("agent")
        )
        sidecar_done = parent_done or _is_done(sidecar_dir)
        live_seat_set = set() if sidecar_done else active_roster - retired_roster
        seen_pairs: set[tuple[str, str]] = set()
        for raw_member in recorded_entries:
            workgroup = str(raw_member.get("workgroup") or "").strip()
            agent = str(raw_member.get("agent") or "").strip()
            if (
                workgroup == "global"
                or not workgroup
                or not agent
                or (workgroup, agent) in seen_pairs
            ):
                continue
            seen_pairs.add((workgroup, agent))
            state_val, entry = str(raw_member.get("state") or ""), raw_member
            if state_val == "retired" and (workgroup, agent) in live_seat_set:
                entry = {**raw_member, "state": "sleeping" if sidecar_live else "paused"}
            elif (
                not sidecar_live
                and not sidecar_done
                and (workgroup, agent) in retired_roster
                and state_val != "failed"
            ):
                entry = {**raw_member, "state": "retired"}
            raw_members.append((sidecar_dir.name, entry))
            if (
                workgroup == "checkers"
                and str(entry.get("state") or "") in ("running", "queued")
                and (checked_ids := _strs(_list(entry, "item_ids")))
            ):
                step_val = str(entry.get("step") or "").strip().lower()
                if step_val in _SPOT_CHECK_STEPS:
                    active_spot_check_items[agent] = checked_ids
                elif step_val not in ("check_knowledge", "check_reference_adoption"):
                    active_checker_items[agent] = checked_ids
        for workgroup, agent in sorted((discovered_pairs | live_seat_set) - seen_pairs):
            if workgroup != "global" and workgroup and agent:
                fallback_state = (
                    ("sleeping" if sidecar_live else "paused")
                    if (workgroup, agent) in live_seat_set
                    else "retired"
                )
                raw_members.append(
                    (
                        sidecar_dir.name,
                        {
                            "workgroup": workgroup,
                            "agent": agent,
                            "role": infer_role_name(f"{workgroup}/{agent}", {}),
                            "state": fallback_state,
                        },
                    )
                )

        if family == "watchdog":
            published = _md_list(session_directory / "watchdog" / "published.json")
            latest_review = max(
                _strict_int(checkpoint.get("review_number")) or 0,
                extract_watchdog_review_number(Path(published[-1]), fallback=len(published))
                if published
                else 0,
            )
            reflect_interval = 5
            workgroup_deliveries["watchdogs"] = len(published)
            if latest_review > 0:
                workgroup_notes["watchdogs"] = f"#{latest_review}" + (
                    _bi(is_zh, f"  每{reflect_interval}轮反思", f"  reflect/{reflect_interval}")
                    if reflect_interval > 0
                    else ""
                )
        elif family == "knowledge":
            card_count = len(
                KnowledgeStore(session_directory).list_session(include_companions=False)
            )
            settled_count = sum(
                1
                for item in items
                if item.exploration_id
                and item.exploration_id != BASELINE_ID
                and item.status in ("mature", "reference", "retired", "rejected")
            )
            workgroup_deliveries["knowledge"] = card_count
            if settled_count:
                raw_seen = _strict_int(checkpoint.get("last_seen_settled_count"))
                archived = (
                    max(0, raw_seen)
                    if raw_seen is not None
                    else len(_list(checkpoint, "processed_node_ids"))
                )
                done_count = min(settled_count, archived)
                workgroup_notes["knowledge"] = _bi(
                    is_zh,
                    f"已归档 {done_count}/{settled_count}",
                    f"{done_count}/{settled_count} archived",
                )
            elif card_count:
                workgroup_notes["knowledge"] = _bi(
                    is_zh, f"已成卡 {card_count} 篇", f"{card_count} cards"
                )
        elif family == "checker":
            for checker_agent, review_count in _checker_durs(sidecar_dir)[1].items():
                checker_reviews[checker_agent] = max(checker_reviews[checker_agent], review_count)
            if (total_reviews := sum(checker_reviews.values())) > 0:
                workgroup_deliveries["checkers"] = total_reviews
    return CompanionSidecarBundle(
        tuple(raw_members),
        tuple(workgroup_notes.items()),
        tuple(workgroup_deliveries.items()),
        tuple(checker_reviews.items()),
        tuple(active_checker_items.items()),
        tuple(active_spot_check_items.items()),
    )


class SidecarGraphPollCache:
    """Per-session incremental cache computing `SidecarViewProjection` off the UI thread."""

    def __init__(self) -> None:
        self._kb_c: dict[Path, tuple[tuple[int, int], tuple[tuple[str, ...], tuple[str, ...]]]] = {}
        self._wd_c: dict[
            tuple[Path, bool, _CheckinMeta | None, int, UiLanguage],
            tuple[tuple[int, int], WatchdogAuditNode],
        ] = {}
        self._chk_c: dict[
            Path, tuple[tuple[int, int], tuple[str, int, tuple[_VerdictRow, ...], str]]
        ] = {}
        self._pool_c: dict[Path, tuple[tuple[tuple[int, int], tuple[int, int] | None], _Pool]] = {}

    def clear(self) -> None:
        self._pool_c.clear()

    def poll(
        self,
        *,
        session_directory: Path,
        root_session_directory: Path,
        workflow_name: str,
        raw_ckpt: Mapping[str, Any] | None,
        knowledge_entries: Sequence[KnowledgeEntry],
        report_paths: Sequence[Path],
        language: UiLanguage,
    ) -> SidecarViewProjection | None:
        if not (cl := _classify(workflow_name, session_directory)):
            return None
        fam, mode = cl
        ckpt = _as_map(raw_ckpt)
        tdir = _target_dir(session_directory, root_session_directory, ckpt)
        pool = self._read_pool(tdir)
        nested = (
            resolve_enclosing_parent_session_dir(session_directory.resolve()) is not None
            or session_directory.resolve() != root_session_directory.resolve()
        )
        act = "open_parent" if nested else ("open_target" if (tdir and tdir.is_dir()) else "")
        if fam == "knowledge":
            return self._kb_proj(
                mode, session_directory, tdir, pool[0], act, ckpt, knowledge_entries, language
            )
        if fam == "checker":
            return self._chk_proj(session_directory, tdir, pool, act, ckpt, report_paths, language)
        return self._wd_proj(session_directory, tdir, pool[0], act, ckpt, report_paths, language)

    def _read_pool(self, tdir: Path | None) -> _Pool:
        if not tdir or not tdir.is_dir():
            return (), {}, {}, {}
        rd = tdir.resolve()
        db = rd / "explorations" / "lineage.sqlite3"
        if (ms := file_stat_signature(db)) is None:
            return (), {}, {}, {}
        sig = (ms, file_stat_signature(Path(f"{db}-wal")))
        if (hit := self._pool_c.get(rd)) and hit[0] == sig:
            return hit[1]
        loaded, recs = [], {}
        with suppress(OSError, sqlite3.Error, ValueError):
            pool = ExplorationPool(rd, read_only=True)
            loaded, root = pool.list(), pool.directory.resolve()
            recs = {
                it.exploration_id: (
                    pool.exploration_record_path(it.exploration_id),
                    root,
                )
                for it in loaded
                if it.exploration_id is not None
            }
        its = tuple(loaded)
        by_id = {it.exploration_id: it for it in its if it.exploration_id is not None}
        b_idx, grps = group_measurements(loaded)
        bases = {k: b for k, o in grps.items() if (b := comparison_baseline(o, b_idx)) is not None}
        val: _Pool = (its, by_id, bases, recs)
        self._pool_c[rd] = (sig, val)
        return val

    def _kb_proj(
        self,
        mode: str,
        sdir: Path,
        tdir: Path | None,
        items: Sequence[ExplorationItem],
        act: str,
        ckpt: Mapping[str, Any],
        entries: Sequence[KnowledgeEntry],
        lang: UiLanguage,
    ) -> SidecarViewProjection:
        zh, tname = lang == "zh", tdir.name if tdir else ""
        sess = [e for e in entries if e.source == "session"]
        active = sess if sess else list(entries)
        known, turn = (
            {e.relative_path for e in active},
            _strict_int(ckpt.get("curation_turn_number")) or 0,
        )
        orig: Literal["live", "distill", "survey"] = (
            "distill" if mode == "distill" else ("survey" if mode == "survey" else "live")
        )
        nodes = tuple(
            KnowledgeCardNode(
                e,
                tuple(Path(a.relative_path).name for a in e.companion_assets),
                *self._kb_links(e, known),
                orig,
                turn,
            )
            for e in active
        )
        settled = [
            it
            for it in items
            if it.exploration_id
            and it.exploration_id != BASELINE_ID
            and it.status in ("mature", "reference", "retired", "rejected")
        ]
        raw_seen = _strict_int(ckpt.get("last_seen_settled_count"))
        proc = (
            max(0, raw_seen)
            if raw_seen is not None
            else sum(1 for x in _list(ckpt, "processed_node_ids") if x is not None)
        )
        pend = max(0, len(settled) - proc)

        if orig == "live":
            mat, done = sum(1 for it in settled if it.status == "mature"), min(len(settled), proc)
            st, hl = tname or translate("Parent session", lang), translate("Empirical stream", lang)
            hr = (
                f"{mat} {translate('Mature', lang)}"
                if mat
                else f"{len(items)} {translate('nodes', lang)}"
            )
            ss = _bi(
                zh, f"已归档 {done}/{len(settled)} 节点", f"Curated {done}/{len(settled)} nodes"
            ) + (_bi(zh, f"  待整理 {pend}", f"  {pend} new") if pend else "")
        elif orig == "distill":
            refs, names = _resolve_refs(sdir, ckpt)
            pools = [self._read_pool(rd)[0] for rd in (refs or ((tdir,) if tdir else ()))]
            an, am = (
                sum(len(p) for p in pools),
                sum(1 for p in pools for it in p if it.status == "mature"),
            )
            extra = f" +{len(names) - 2}" if len(names) > 2 else ""
            st, hl = (
                (", ".join(names[:2]) + extra)
                if names
                else (tname or translate("Reference sessions", lang)),
                translate("Reference archive", lang),
            )
            hr = _bi(zh, f"{len(names)} 场会话", f"{len(names)} runs") if names else ""
            ss = (
                _bi(zh, f"共 {an} 节点（{am} 已成熟）", f"{an} nodes ({am} mature)")
                if an
                else translate("Completed session distillation", lang)
            )
        else:
            rep_d, lit_d = resolve_cache_subdirs(sdir)
            dl, dr = count_cached_corpus_entries(literature_dir=lit_d, repos_dir=rep_d)
            ln, rn, tn = (
                max(dl, len(_list(ckpt, "cached_literature"))),
                max(dr, len(_list(ckpt, "cached_repos"))),
                len(_list(ckpt, "screened_topics")),
            )
            st, hl = (
                _bi(zh, "多源文献与开源仓库缓存", "Primary literature & source cache"),
                translate("Survey sources", lang),
            )
            hr = (
                _bi(zh, f"{tn} 主题", f"{tn} topics")
                if tn
                else (_bi(zh, f"{ln + rn} 份源", f"{ln + rn} sources") if ln + rn else "")
            )
            ss = (
                _bi(zh, f"文献 {ln} 篇  源码仓 {rn} 个", f"{ln} papers  {rn} repos")
                if (ln or rn)
                else translate("Multi-source literature & code survey", lang)
            )
            act = "detail_tab:shared-tab" if mailbox_db_path(sdir).is_file() else ""

        kd = resolve_session_knowledge_directory(sdir, ckpt)
        kt = f"{kd.parent.name}/knowledge" if kd.name == KNOWLEDGE_DIR_NAME else kd.name
        cn, sn = len({n.entry.category for n in nodes}), sum(n.script_count for n in nodes)
        k_hr = _bi(zh, f"第 {turn} 轮", f"Turn {turn}") if turn else ""
        k_st = _bi(
            zh,
            f"{len(nodes)} 篇九小节卡  {cn} 分类  +{sn} 脚本",
            f"{len(nodes)} cards  {cn} topics  +{sn} scripts",
        )
        orig_label = translate(
            {"live": "Empirical", "distill": "Distilled", "survey": "Survey prior"}[orig], lang
        )
        ctx = (
            TeamContextCard(
                "upstream",
                "Upstream input",
                st,
                hl,
                hr,
                "●" if pend else "✓",
                ss,
                COLOR_SKY if pend else COLOR_BLUE,
                click_action=act,
            ),
            TeamContextCard(
                "downstream",
                "Knowledge",
                kt,
                orig_label if nodes else translate("Knowledge", lang),
                k_hr,
                "◆" if nodes else "◌",
                k_st,
                COLOR_GREEN if nodes else COLOR_SLATE,
                muted=not nodes,
                click_action="detail_tab:knowledge-tab" if nodes else "",
            ),
        )
        return SidecarViewProjection(
            "knowledge", mode, tdir, tname, knowledge_nodes=nodes, team_context_cards=ctx
        )

    def _chk_proj(
        self,
        sdir: Path,
        tdir: Path | None,
        pool: _Pool,
        act: str,
        ckpt: Mapping[str, Any],
        rpaths: Sequence[Path],
        lang: UiLanguage,
    ) -> SidecarViewProjection:
        items, by_id, bases, recs = pool
        zh, tname = lang == "zh", tdir.name if tdir else ""
        att, durs = (
            resolve_enclosing_parent_session_dir(sdir.resolve()) is not None,
            _checker_durs(sdir)[0],
        )
        live_r, chk_m = {}, {}
        for rm in _members(sdir):
            ag, mdl = (
                str(rm.get("agent") or "").strip(),
                clean_model_label(str(rm.get("model") or "")),
            )
            if ag and mdl:
                chk_m[ag] = mdl
            if str(rm.get("state") or "") in ("running", "queued"):
                for rid in _strs(_list(rm, "item_ids")):
                    live_r[rid] = (ag, mdl)

        sa, unm = {}, []
        if not att:
            for i, rp in enumerate(rpaths):
                cag, rn, pvs, rt = self._chk_report(rp, i + 1)
                if pvs:
                    for sv in pvs:
                        sa[sv.exploration_id] = sv
                else:
                    unm.append((rp, cag, rn, rt))

        revs = [
            it
            for it in items
            if (eid := it.exploration_id) is not None
            and (
                eid in live_r
                or (
                    att
                    and (
                        it.status in ("pending_confirmation", "mature", "reference", "rejected")
                        or bool(it.checker_name)
                        or eid in durs
                    )
                )
                or (not att and eid in sa)
            )
        ]
        inc = {it.exploration_id for it in revs if it.exploration_id is not None}

        def _anc(it: ExplorationItem) -> tuple[str, ...]:
            out, q, seen = [], list(it.parent_exploration_ids), set()
            while q:
                if (a := q.pop(0)) not in seen:
                    seen.add(a)
                    if a in inc and (k := f"chk:{a}") not in out:
                        out.append(k)
                    elif a not in inc and (ai := by_id.get(a)):
                        q.extend(ai.parent_exploration_ids)
            return tuple(out)

        vnodes, cnt, pend = [], {"mature": 0, "reference": 0, "rejected": 0, "terminated": 0}, []
        for it in revs:
            eid = it.exploration_id
            assert eid is not None
            lc, de, sv = live_r.get(eid), durs.get(eid), sa.get(eid)
            if lc or (att and it.status == "pending_confirmation"):
                v: _Verdict = "reviewing"
                pend.append(eid)
            elif (not att and sv and sv.outcome == "mature") or (att and it.status == "mature"):
                v = "mature"
                cnt[v] += 1
            elif (not att and sv and sv.outcome == "reference") or (
                att and it.status == "reference"
            ):
                v = "reference"
                cnt[v] += 1
            else:
                v = "rejected"
                if it.status == "retired" and (it.branch_stop_reason or "").strip():
                    cnt["terminated"] += 1
                else:
                    cnt["rejected"] += 1
            c_ag = (
                lc[0]
                if lc
                else (
                    sv.checker_agent
                    if sv
                    else (split_member_reference(it.checker_name)[1] or (de[0] if de else ""))
                )
            )
            c_mdl = (
                (lc[1] or chk_m.get(lc[0], ""))
                if lc
                else (
                    (chk_m.get(sv.checker_agent, "") or (de[1] if de else ""))
                    if sv
                    else (clean_model_label(it.checker_model) or (de[1] if de else ""))
                )
            )
            vnodes.append(
                CheckerVerdictNode(
                    f"chk:{eid}",
                    v,
                    _anc(it),
                    it.name,
                    item=it,
                    report_path=sv.report_path if (not att and sv) else None,
                    review_number=sv.review_number if (not att and sv) else None,
                    verdict_reason=sv.reason if (not att and sv) else "",
                    author_agent=split_member_reference(it.explorer_name)[1]
                    or (it.explorer_name or ""),
                    author_model=clean_model_label(it.explorer_model),
                    checker_agent=c_ag,
                    checker_model=c_mdl,
                    review_seconds=de[2] if de else None,
                )
            )
        for rp, cag, rn, rt in unm:
            vnodes.append(
                CheckerVerdictNode(
                    f"chk-rep:{rp.name}",
                    "mature",
                    (),
                    rt,
                    report_path=rp,
                    review_number=rn,
                    checker_agent=cag,
                    checker_model=chk_m.get(cag, ""),
                )
            )

        mat_n, ref_n, rj, term_n = (
            cnt["mature"],
            cnt["reference"],
            cnt["rejected"],
            cnt["terminated"],
        )
        settled = mat_n + ref_n + rj + term_n
        if pend:
            pt = ", ".join(f"#{p}" for p in pend[:3])
            q_st = _bi(zh, f"在审 {pt}  已裁决 {settled}", f"In review {pt}  {settled} settled")
        elif settled or att:
            ret_lbl = format_node_status_badge("retired", None, is_zh=zh)
            term_lbl = format_node_status_badge("retired", "stopped", is_zh=zh)
            q_st = (
                _bi(zh, f"成熟 {mat_n}  参考 {ref_n}", f"{mat_n} mature  {ref_n} ref")
                + (_bi(zh, f"  {ret_lbl} {rj}", f"  {rj} {ret_lbl.lower()}") if rj else "")
                + (
                    _bi(zh, f"  {term_lbl} {term_n}", f"  {term_n} {term_lbl.lower()}")
                    if term_n
                    else ""
                )
            )
        else:
            q_st = _bi(
                zh,
                f"独立审查目标（共 {len(items)} 节点）",
                f"Standalone audit target ({len(items)} nodes)",
            )
        cards = [
            TeamContextCard(
                "upstream",
                "Pending review queue",
                tname or translate("Candidate queue", lang),
                translate("Node verification", lang),
                _bi(zh, f"待审 {len(pend)}", f"{len(pend)} active") if pend else "",
                "●" if pend else ("✓" if settled else "◌"),
                q_st,
                COLOR_SKY if pend else (COLOR_GREEN if settled else COLOR_BLUE),
                working=bool(pend),
                item_ids=tuple(pend),
                click_action=act,
            )
        ]
        if not att and rpaths:
            rv = _strict_int(ckpt.get("verification_number"))
            lv = rv if rv is not None else len(rpaths)
            cards.append(
                TeamContextCard(
                    "downstream",
                    "Review report",
                    _bi(zh, "独立审查裁决报告", "Blind verification reports"),
                    translate("Review report", lang),
                    f"#{lv}",
                    "✓",
                    _bi(
                        zh,
                        f"已发布 {len(rpaths)} 份报告（核验 {settled} 节点）",
                        f"{len(rpaths)} reports ({settled} nodes audited)",
                    ),
                    COLOR_GREEN,
                    click_action="detail_tab:watchdog-tab",
                )
            )
        return SidecarViewProjection(
            "checker",
            "checker",
            tdir,
            tname,
            checker_nodes=tuple(vnodes),
            team_context_cards=tuple(cards),
            target_items_by_id=by_id,
            target_baselines=bases,
            target_record_paths=recs,
        )

    def _wd_proj(
        self,
        sdir: Path,
        tdir: Path | None,
        items: Sequence[ExplorationItem],
        act: str,
        ckpt: Mapping[str, Any],
        rpaths: Sequence[Path],
        lang: UiLanguage,
    ) -> SidecarViewProjection:
        zh, tname = lang == "zh", tdir.name if tdir else ""
        owner = (
            tdir
            if (
                tdir
                and (tdir / "watchdog").is_dir()
                and not (sdir / "watchdog" / "published.json").is_file()
            )
            else sdir
        )
        intervs, iv = (
            set(_md_list(owner / "watchdog" / "interventions.json")),
            5,
        )
        by_report: dict[str, _CheckinMeta] = {}
        by_rev: dict[int, _CheckinMeta] = {}
        for e in _list(ckpt, "checkin_history"):
            if not isinstance(e, Mapping):
                continue
            meta = _CheckinMeta(
                is_reflection=bool(e.get("is_reflection")),
                action_kind=str(e.get("action_kind") or "").strip(),
                had_intervention=bool(e.get("had_intervention")),
                target_nodes=_strs(_list(e, "target_nodes"))[:3],
                target_seats=_strs(_list(e, "target_seats"))[:2],
            )
            if rname := str(e.get("report_name") or "").strip():
                by_report[rname] = meta
            if (rn := _strict_int(e.get("review_number"))) is not None:
                by_rev[rn] = meta
        nodes, rc = [], 0
        for i, p in enumerate(rpaths):
            en = extract_watchdog_review_number(p, fallback=i + 1)
            nd = self._wd_node(
                p, en, p.name in intervs, iv, by_report.get(p.name) or by_rev.get(en), lang
            )
            if nd.is_reflection:
                rc += 1
                if nd.reflection_cycle != rc:
                    nd = WatchdogAuditNode(
                        nd.report_path,
                        nd.review_number,
                        nd.auditor_agent,
                        nd.action,
                        nd.is_intervention,
                        True,
                        rc,
                        nd.headline,
                        nd.target_nodes,
                        nd.target_seats,
                    )
            nodes.append(nd)

        mat, exp = (
            sum(1 for it in items if it.status == "mature"),
            sum(1 for it in items if it.status == "exploring"),
        )
        runs = [
            it.exploration_id
            for it in items
            if it.exploration_id is not None and it.status == "experimenting"
        ]
        qs = [
            it.exploration_id
            for it in items
            if it.exploration_id is not None and it.status == "queued_for_experiment"
        ]

        latest = max(
            nodes[-1].review_number if nodes else 0,
            _strict_int(ckpt.get("review_number")) or 0,
        )
        next_check_s = _strict_int(ckpt.get("next_check_after_seconds"))
        last_action = (
            str(ckpt.get("last_action_kind") or (nodes[-1].action if nodes else "observe")).strip()
            or "observe"
        )
        iv_n, nxt_r = (
            sum(1 for n in nodes if n.is_intervention),
            ((latest // iv) + 1) * iv if iv > 0 else 0,
        )
        if runs:
            q_st, q_col = (
                _bi(
                    zh,
                    f"实验中 {', '.join(f'#{r}' for r in runs[:2])}",
                    f"Running {', '.join(f'#{r}' for r in runs[:2])}",
                )
                + (_bi(zh, f"  排队 {len(qs)}", f"  {len(qs)} queued") if qs else ""),
                COLOR_SKY,
            )
        elif qs:
            q_st, q_col = (
                _bi(
                    zh,
                    f"排队待测 {', '.join(f'#{q}' for q in qs[:3])}",
                    f"Queued {', '.join(f'#{q}' for q in qs[:3])}",
                ),
                COLOR_AMBER,
            )
        else:
            q_st, q_col = _bi(zh, "评测队列空闲", "Evaluation queue idle"), COLOR_GREEN

        cad_bits: list[str] = []
        if next_check_s is not None and next_check_s > 0:
            cad_bits.append(
                _bi(
                    zh,
                    f"间隔 {format_seconds(next_check_s)}",
                    f"every {format_seconds(next_check_s)}",
                )
            )
        if iv > 0:
            cad_bits.append(_bi(zh, f"每{iv}轮反思  下次 #{nxt_r}", f"reflect/{iv}  next #{nxt_r}"))
        else:
            cad_bits.append(_bi(zh, f"已干预 {iv_n} 次", f"{iv_n} interventions"))
        cad_st = "  ".join(cad_bits)
        cad_r = _bi(zh, f"干预 {iv_n}/{len(nodes)}", f"act {iv_n}/{len(nodes)}")
        action_label = translate(
            {
                "pause_session": "Session paused",
                "repair_pool": "Pool repair",
                "restart_seat": "Seat restart",
                "urgent_message": "Urgent steer",
                "message": "Step steer",
                "policy_update": "Policy update",
                "observe": "Healthy pulse",
            }.get(last_action, "Oversight pulse"),
            lang,
        )
        cad_title = (
            nodes[-1].headline
            if nodes
            else (
                action_label
                if latest > 0
                else _bi(zh, "战略反思与熔断节律", "Reflection & circuit-breaker cadence")
            )
        )
        cards = (
            TeamContextCard(
                "downstream",
                "Monitored target session",
                tname or translate("Monitored target session", lang),
                translate("Frontier & seats", lang),
                f"#{latest}" if latest else "",
                "●" if exp else "✓",
                _bi(
                    zh,
                    f"已成熟 {mat}/{len(items)} 节点  探索中 {exp}",
                    f"{mat}/{len(items)} mature  {exp} exploring",
                ),
                COLOR_BLUE,
                click_action=act,
            ),
            TeamContextCard(
                "downstream",
                "Monitored target session",
                _bi(zh, "实验队列", "Experiment queue"),
                translate("Eval pipeline", lang),
                "",
                "●" if runs else ("◷" if qs else "✓"),
                q_st,
                q_col,
                item_ids=tuple(runs[:2]),
                click_action=act,
            ),
            TeamContextCard(
                "downstream",
                "Monitored target session",
                cad_title,
                translate("Reflection cadence", lang),
                cad_r,
                "★" if (nodes and nodes[-1].is_reflection) else "●",
                cad_st,
                COLOR_LAVENDER,
                click_action="detail_tab:watchdog-tab" if nodes else "",
            ),
        )
        return SidecarViewProjection(
            "watchdog",
            "watchdog",
            tdir,
            tname,
            watchdog_nodes=tuple(nodes),
            team_context_cards=cards,
        )

    def _chk_report(self, path: Path, fb: int) -> tuple[str, int, tuple[_VerdictRow, ...], str]:
        def _load() -> tuple[str, int, tuple[_VerdictRow, ...], str]:
            m = _REP_RE.match(path.name)
            cag, rn = (
                ((m.group(1) or "checker-1") if m else "checker-1"),
                (int(m.group(2)) if m else fb),
            )
            title, vs, cid, out_v, rsn = f"Verification #{rn}", [], None, "rejected", ""
            with suppress(OSError, UnicodeError):
                for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
                    s = raw.strip()
                    if s.startswith("# ") and not s.startswith("## "):
                        title = s[2:].strip().replace("`", "")
                    elif hm := _CHK_H2.match(s):
                        if cid is not None:
                            vs.append(_VerdictRow(cid, out_v, rsn, cag, rn, path))
                        tag_u = hm.group(2).strip().upper()
                        out_v = (
                            "mature"
                            if tag_u.startswith(("APPROVED", "MATURE", "ACCEPT"))
                            else ("reference" if tag_u.startswith("REFERENCE") else "rejected")
                        )
                        cid, rsn = hm.group(1).strip(), ""
                    elif cid is not None and s.startswith(
                        ("- Verdict reason:", "- Firsthand basis:")
                    ):
                        rsn = s.split(":", 1)[1].strip()
                if cid is not None:
                    vs.append(_VerdictRow(cid, out_v, rsn, cag, rn, path))
            return cag, rn, tuple(vs), title

        return _cached(self._chk_c, path, path, _load)

    def _kb_links(
        self, entry: KnowledgeEntry, known: set[str]
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        def _load() -> tuple[tuple[str, ...], tuple[str, ...]]:
            depth = (len(entry.category.split("/")) if entry.category else 1) + (
                1 if entry.is_bundle else 0
            )
            rels, eids = [], []
            root = entry.path.parents[min(depth, len(entry.path.parents) - 1)].resolve()
            with suppress(OSError, UnicodeError, ValueError):
                _, lead, secs = parse_knowledge_markdown(
                    entry.path.read_text(encoding="utf-8"), source_label=str(entry.path)
                )
                for hd, body in secs:
                    if hd in _REL_H:
                        for m in _REL_MD.finditer(body):
                            ct = m.group(1).split("#", 1)[0].strip()
                            if (
                                ct.endswith(".md")
                                and (c := (entry.path.parent / ct).resolve()).is_relative_to(root)
                                and (rp := c.relative_to(root).as_posix()) != INDEX_FILENAME
                                and rp not in rels
                            ):
                                rels.append(rp)
                    if hd in _EMP_H:
                        eids.extend(
                            m.group(1) for m in _NID_RE.finditer(body) if m.group(1) not in eids
                        )
                eids.extend(m.group(1) for m in _NID_RE.finditer(lead) if m.group(1) not in eids)
            return tuple(rels), tuple(eids[:4])

        raw_r, eids = _cached(self._kb_c, entry.path, entry.path, _load)
        return tuple(r for r in raw_r if r in known and r != entry.relative_path), eids

    def _wd_node(
        self,
        path: Path,
        fb: int,
        interv: bool,
        iv: int,
        meta: _CheckinMeta | None,
        lang: UiLanguage,
    ) -> WatchdogAuditNode:
        ck = (path, interv, meta, -1 if meta is not None else iv, lang)

        def _load() -> WatchdogAuditNode:
            m = _REP_RE.match(path.name)
            aud, rn = (
                ((m.group(1) or "watchdog-1") if m else "watchdog-1"),
                (int(m.group(2)) if m else fb),
            )
            act = (meta.action_kind if (meta and meta.action_kind) else "") or (
                "message" if (interv or (meta and meta.had_intervention)) else "observe"
            )
            head, acts, prins, sample = "", [], [], ""
            with suppress(OSError, UnicodeError):
                full = path.read_text(encoding="utf-8", errors="replace")
                sample, lines = full[:4096], full.splitlines()
                in_p = False
                for raw in lines[1:36]:
                    s = raw.strip()
                    if s.startswith("- Applied principles:"):
                        in_p = True
                    elif s.startswith("- Diagnosis:"):
                        in_p, b = False, s.removeprefix("- Diagnosis:").strip()
                        head = head or _clean_wd(b, lang)
                        acts.append(b)
                    elif s.startswith("- "):
                        in_p = False
                        if not s.startswith(("- Inspected primary files:", "- Self & peer check:")):
                            acts.append(s[2:].strip())
                    elif in_p and raw.startswith(("  -", "  *")):
                        prins.append(s.lstrip("-* ").strip())
                    elif (
                        s
                        and not head
                        and not s.startswith(("#", "```", "|", "<!--", "Inspected primary files:"))
                    ):
                        acts.append(s)
            head = head or next(
                (c for x in (*acts, *prins) if (c := _clean_wd(x, lang))), f"Watchdog #{rn}"
            )
            corp = "\n".join((*acts[:4], head))
            tn = (
                meta.target_nodes
                if (meta and meta.target_nodes)
                else tuple(dict.fromkeys(m.group(1) for m in _NID_RE.finditer(corp)))[:3]
            )
            ts = (
                meta.target_seats
                if (meta and meta.target_seats)
                else tuple(
                    dict.fromkeys(m.group(1) for m in _SEAT_RE.finditer(corp) if m.group(1) != aud)
                )[:2]
            )
            refl = (
                meta.is_reflection
                if meta is not None
                else (
                    True
                    if _WD_REFL.search(sample)
                    else (False if _WD_ROUT.search(sample) else (iv > 0 and rn % iv == 0))
                )
            )
            is_interv = (
                interv or (meta.had_intervention if meta is not None else False) or act != "observe"
            )
            return WatchdogAuditNode(
                path,
                rn,
                aud,
                act,
                is_interv,
                refl,
                max(1, rn // iv) if (refl and iv > 0) else (1 if refl else None),
                head,
                tn,
                ts,
            )

        return _cached(self._wd_c, ck, path, _load)


def _resolve_refs(sdir: Path, ckpt: Mapping[str, Any]) -> tuple[tuple[Path, ...], tuple[str, ...]]:
    res, out_r = sdir.resolve(), sdir.resolve().parent
    raws, names = [], []
    for k in ("target_session", "reference_session"):
        if isinstance(v := ckpt.get(k), str) and v.strip():
            raws.append(v.strip())
            if k == "target_session":
                names.append(Path(v.strip()).name)
    wf = _as_map(read_session_workflow_record(res))
    for k in ("references", "reference_sessions"):
        for e in _list(wf, k):
            if isinstance(e, Mapping):
                raws.append(str(e.get("directory") or e.get("name") or ""))
                if nm := str(e.get("name") or Path(str(e.get("directory") or "")).name):
                    names.append(nm)
            elif isinstance(e, str) and e.strip():
                raws.append(e)
                names.append(Path(e.strip()).name)
    dirs = []
    for r in raws:
        if (
            (c := resolve_session_ref_dir(r, session_root=res, output_root=out_r))
            and c.is_dir()
            and (rc := c.resolve()) not in dirs
        ):
            dirs.append(rc)
    return tuple(dirs), tuple(dict.fromkeys(names))


def _target_dir(sdir: Path, rdir: Path, ckpt: Mapping[str, object] | None) -> Path | None:
    res = sdir.resolve()
    if (enc := resolve_enclosing_parent_session_dir(res)) is not None:
        return enc.resolve()
    if res != rdir.resolve() and (rdir / "explorations" / "lineage.sqlite3").is_file():
        return rdir.resolve()
    dirs = _resolve_refs(res, _as_map(ckpt))[0]
    return dirs[0] if dirs else None


def _md_list(path: Path) -> list[str]:
    if not path.is_file():
        return []
    with suppress(OSError, UnicodeError, ValueError):
        if isinstance(p := json.loads(path.read_text(encoding="utf-8")), list):
            return [str(x) for x in p if isinstance(x, str) and x.endswith(".md")]
    return []


def _checker_durs(cdir: Path) -> tuple[dict[str, tuple[str, str, float]], dict[str, int]]:
    """Read structured Checker (`blind_check` + `spot_check`) durations directly from `activity.jsonl`."""
    by_it: dict[str, tuple[str, str, float]] = {}
    cnts: dict[str, int] = defaultdict(int)
    resolved = cdir.resolve()
    parent_dir = resolve_enclosing_parent_session_dir(resolved)
    activity_dirs = (
        (parent_dir, resolved)
        if (parent_dir is not None and parent_dir != resolved)
        else (resolved,)
    )
    seen_records: set[tuple[str, str, str, tuple[str, ...], float, float]] = set()
    for target_dir in activity_dirs:
        for rec in read_activity_records(target_dir):
            if rec.kind != "reviewing" and rec.role.lower() != "checker":
                continue
            dedup_key = (
                rec.workgroup,
                rec.agent,
                rec.step,
                rec.node_ids,
                rec.start_seconds,
                rec.end_seconds,
            )
            if dedup_key in seen_records:
                continue
            seen_records.add(dedup_key)
            dur = max(0.0, rec.end_seconds - rec.start_seconds) + max(0.0, rec.pre_clock_seconds)
            chk = split_member_reference(rec.agent)[1] or rec.agent.strip()
            cids = [cid.strip().lstrip("#") for cid in rec.node_ids if cid and cid.strip()]
            if chk:
                cnts[chk] += max(1, len(cids) or 1)
            if cids and dur > 0.0:
                per_item = dur / len(cids)
                for cid in cids:
                    by_it[cid] = (chk, "", per_item)
    return by_it, cnts


def _clean_wd(raw: str, lang: UiLanguage) -> str:
    txt = re.sub(
        r"^[A-Za-z0-9_.-]+\.md:\s*",
        "",
        _CLEAN_RE.sub("", raw.strip()).replace("**", "").replace("`", ""),
    )
    pmap = (
        (
            ("Preempt-steered ", "即时纠偏 "),
            ("Queued step-boundary note for ", "步界指引 "),
            ("Exploration cadence policy updated:", "动态调整合流与探索节律"),
        )
        if lang == "zh"
        else (
            ("Queued step-boundary note for ", "Step steer "),
            ("Exploration cadence policy updated:", "Cadence updated"),
        )
    )
    for pre, rep in pmap:
        if txt.startswith(pre):
            txt = rep + txt.removeprefix(pre)
            break
    txt = " ".join(
        re.sub(r"(?:/Users|/home|/export|/tmp|[A-Za-z]:\\)[^\s,，；;）)]+", "", txt).split()
    ).strip(" :：;；,-")
    return "" if (len(txt) < 4 or txt.startswith("{")) else txt


def companion_sidecar_stat_signature(session_directory: Path) -> tuple[object, ...]:
    subs = _sidecar_dirs(session_directory)
    if not subs:
        return ()
    sigs: list[object] = [
        file_stat_signature(session_directory / KNOWLEDGE_DIR_NAME / INDEX_FILENAME),
        file_stat_signature(session_directory / "watchdog" / "published.json"),
        file_stat_signature(session_directory / WorkflowConfig.RUNTIME_DIR_NAME / "activity.jsonl"),
    ]
    for sd, _ in subs:
        rt = sd / WorkflowConfig.RUNTIME_DIR_NAME
        sigs.append(
            (
                sd.name,
                file_stat_signature(rt / "agent_states.json"),
                file_stat_signature(rt / "workflow" / "checkpoint.json"),
                file_stat_signature(rt / "activity.jsonl"),
            )
        )
    return tuple(sigs)


def build_own_sidecar_delivery_bundle(
    session_directory: Path, projection: SidecarViewProjection
) -> CompanionSidecarBundle:
    if projection.family == "knowledge":
        return CompanionSidecarBundle(
            workgroup_deliveries=(("knowledge", len(projection.knowledge_nodes)),)
        )
    if projection.family == "checker":
        by_c: dict[str, int] = defaultdict(int)
        for n in projection.checker_nodes:
            if n.checker_agent and n.verdict in ("mature", "reference", "rejected"):
                by_c[n.checker_agent] += 1
        for ag, cnt in _checker_durs(session_directory)[1].items():
            by_c[ag] = max(by_c[ag], cnt)
        return CompanionSidecarBundle(checker_reviews_by_agent=tuple(by_c.items()))
    return CompanionSidecarBundle(
        workgroup_deliveries=(("watchdogs", len(projection.watchdog_nodes)),)
    )
