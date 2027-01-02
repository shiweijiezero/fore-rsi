# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Cross-layer worker vs supervisory LLM spend accounting and existing-session link resolution.

Partitions single-session and two-layer (`rsi-default` outer + managed inner task session) usage
summaries into worker roles (`Explorer`, `Experimenter`, `Maintainer`) vs supervisory and blind
review roles (`outer Supervisor`, `outer Watchdog`, `outer Checker`, `inner Watchdog`,
`inner Checker`), ensuring live subworkflow transcripts are never masked by older saved summaries.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import time
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from forersi.agent_runtimes.usage.summary import (
    SessionUsageSummary,
    TokenUsage,
    collect_session_usage,
    format_token_count,
    format_usd,
    normalize_harness_usage_map,
    read_saved_session_usage,
)
from forersi.config import WorkflowConfig, user_state_dir
from forersi.sessions.location import (
    is_foreign_os_path,
    read_session_workflow_record,
)
from forersi.utils.paths import exclusive_file_lock, write_private_text
from forersi.workflow_runtimes.exploration_pool.task_state import (
    TASK_DIR_NAME,
    TASK_ELAPSED_FILENAME,
    TaskBudgets,
    normalize_budget_harness_key,
    read_task_budgets,
)

if TYPE_CHECKING:
    from forersi.workflow_runtimes.exploration_pool import ExplorationItem

_OVERSIGHT_ROLE_NAMES: frozenset[str] = frozenset(
    {"coordinator", "watchdog", "auditor", "checker", "verifier", "supervisor"}
)
_SIDECAR_KNOWLEDGE_ROLE_NAMES: frozenset[str] = frozenset({"knowledge"})
DEFAULT_COMBINED_COST_BUDGET_USD = 80.0
PARENT_OUTER_SESSION_FILENAME = "parent_outer_session.json"
OPERATOR_PAUSE_STATE_DIR_NAME = "operator_pause"
MAX_SIBLING_OUTER_SESSION_SCAN = 128

__all__ = [
    "AUTH_STOP_KEYWORDS",
    "DEFAULT_COMBINED_COST_BUDGET_USD",
    "PARENT_OUTER_SESSION_FILENAME",
    "ROLLING_QUOTA_KEYWORDS",
    "EffectiveSessionBudgetSnapshot",
    "OperatorPauseState",
    "OversightSpendBreakdown",
    "arm_operator_pause_after_cost",
    "check_and_latch_operator_pause_state",
    "clear_operator_pause_state",
    "clear_triggered_operator_pause_state",
    "collect_richer_session_usage",
    "compute_exhausted_harness_budgets",
    "compute_oversight_spend_breakdown",
    "ensure_inner_session_attachable",
    "exhausted_budget_axes",
    "find_managed_inner_directories",
    "format_oversight_split_clause",
    "is_controlled_operator_stop_reason",
    "is_outer_supervising_session",
    "is_owned_by_outer_session",
    "is_parent_controlled_sidecar_stop_reason",
    "operator_pause_state_path",
    "parent_outer_session_path",
    "parse_quota_stop_actor_and_model",
    "read_operator_pause_state",
    "read_parent_outer_session_dir",
    "read_saved_paused_at_epoch",
    "resolve_effective_session_budget_and_usage",
    "set_operator_pause_target_cost",
    "write_parent_outer_session_pointer",
]

ROLLING_QUOTA_KEYWORDS = (
    "quota",
    "allowance",
    "billing limit",
    "insufficient_quota",
    "rate limit",
    "usage limit",
)
AUTH_STOP_KEYWORDS = (
    "not signed in",
    "credentials",
    "authenticate",
    "authentication",
    "sign in",
    "login",
    "unauthorized",
)
_PARENT_CONTROLLED_SIDECAR_STOP_REASONS = (
    "parent session closing",
    "parent session stopping",
    "watchdog disabled on parent session",
    "live knowledge curation interval set to 0",
    "manual knowledge flush finished while automatic interval is 0",
    "manual knowledge pass finished while automatic interval is 0",
    "checker role disabled on parent session",
    "knowledge role disabled on parent session",
    "checker quota set to 0 on parent session",
    "knowledge quota set to 0 on parent session",
)
_QUOTA_MEMBER_MODEL_RE = re.compile(
    r"(?:Model quota or billing limit reached on\s+([^\s(:.,]+)(?:\s*\(([^)]+)\))?"
    r"|Model quota or billing limit reached for all configured\s+([A-Za-z0-9_-]+)\s+models"
    r"|Per-harness budget reached\s*\(([^)]+)\))",
    flags=re.IGNORECASE,
)


@dataclass(frozen=True, slots=True)
class OperatorPauseState:
    """Operator-only segmented spend pause threshold stored strictly under `<user_state_dir>`."""

    pause_after_cost_usd: float
    baseline_cost_usd: float
    target_cost_usd: float
    triggered: bool = False
    triggered_at_cost_usd: float | None = None
    triggered_at_utc: str | None = None
    armed_seq: int = 0

    @property
    def active_target_cost_usd(self) -> float | None:
        """Return the armed cumulative USD target while untriggered, or `None` once triggered."""
        return None if self.triggered else self.target_cost_usd

    @property
    def triggered_pause(self) -> tuple[float, float] | None:
        """Return `(triggered_at_cost_usd, target_cost_usd)` when latched, else `None`."""
        if self.triggered and self.triggered_at_cost_usd is not None:
            return (self.triggered_at_cost_usd, self.target_cost_usd)
        return None


def exhausted_budget_axes(
    budgets: TaskBudgets,
    usage: SessionUsageSummary,
) -> tuple[bool, bool]:
    """Return `(cost_exhausted, token_exhausted)` across overall and per-harness caps."""
    cost_exhausted = budgets.cost_budget is not None and usage.total.cost_usd >= budgets.cost_budget
    token_exhausted = (
        budgets.token_budget is not None and usage.total.total_tokens >= budgets.token_budget
    )
    normalized_usage = normalize_harness_usage_map(usage.by_harness)
    for raw_key, cap in budgets.harness_budgets.items():
        harness_usage = normalized_usage.get(normalize_budget_harness_key(raw_key))
        cost_exhausted = cost_exhausted or (
            cap.cost_budget is not None
            and (harness_usage.cost_usd if harness_usage else 0.0) >= cap.cost_budget
        )
        token_exhausted = token_exhausted or (
            cap.token_budget is not None
            and (harness_usage.total_tokens if harness_usage else 0) >= cap.token_budget
        )
    if not cost_exhausted and not token_exhausted:
        return (
            (False, True)
            if (budgets.token_budget is not None and budgets.cost_budget is None)
            else (True, False)
        )
    return (cost_exhausted, token_exhausted)


def compute_exhausted_harness_budgets(
    budgets: TaskBudgets,
    usage: SessionUsageSummary,
    *,
    combined: bool = False,
) -> dict[str, str]:
    """Return `{canonical_harness: reason}` for harnesses exceeding `budgets.harness_budgets`."""
    if not budgets.harness_budgets:
        return {}
    normalized_usage = normalize_harness_usage_map(usage.by_harness)
    scope = "combined outer+inner " if combined else ""
    out: dict[str, str] = {}
    for raw_hk, cap in budgets.harness_budgets.items():
        hk = normalize_budget_harness_key(raw_hk)
        harness_usage = normalized_usage.get(hk)
        if harness_usage is None:
            continue
        if cap.cost_budget is not None and harness_usage.cost_usd >= cap.cost_budget:
            out[hk] = (
                f"{hk} {scope}cost budget reached "
                f"({format_usd(harness_usage.cost_usd)} / {format_usd(cap.cost_budget)})"
            )
        elif cap.token_budget is not None and harness_usage.total_tokens >= cap.token_budget:
            out[hk] = (
                f"{hk} {scope}token budget reached "
                f"({format_token_count(harness_usage.total_tokens)} / "
                f"{format_token_count(cap.token_budget)} tokens)"
            )
    return out


def operator_pause_state_path(session_dir: Path) -> Path:
    """Return `<user_state_dir>/operator_pause/<sha256>.json`, physically invisible to session agents."""
    digest = hashlib.sha256(str(session_dir.expanduser().resolve()).encode("utf-8")).hexdigest()[
        :24
    ]
    return user_state_dir() / OPERATOR_PAUSE_STATE_DIR_NAME / f"{digest}.json"


def _operator_pause_lock_path(session_dir: Path) -> Path:
    """Return the per-session lock file serializing all `<user_state_dir>/operator_pause/` I/O."""
    return operator_pause_state_path(session_dir).with_suffix(".lock")


def _read_num(raw: Mapping[str, object], key: str) -> float | None:
    val = raw.get(key)
    return float(val) if isinstance(val, int | float) and not isinstance(val, bool) else None


def _read_operator_pause_state_unlocked(session_dir: Path) -> OperatorPauseState | None:
    state_path = operator_pause_state_path(session_dir)
    if not state_path.is_file():
        return None
    with suppress(OSError, UnicodeError, json.JSONDecodeError, TypeError, ValueError):
        raw = json.loads(state_path.read_text(encoding="utf-8"))
        if not isinstance(raw, Mapping):
            return None
        pause_after = _finite_positive(_read_num(raw, "pause_after_cost_usd"))
        target_cost = _finite_positive(_read_num(raw, "target_cost_usd"))
        if pause_after is None or target_cost is None:
            return None
        trig_cost = _read_num(raw, "triggered_at_cost_usd")
        raw_utc = raw.get("triggered_at_utc")
        raw_seq = raw.get("armed_seq", 0)
        armed_seq = (
            max(0, int(raw_seq))
            if isinstance(raw_seq, int) and not isinstance(raw_seq, bool)
            else 0
        )
        return OperatorPauseState(
            pause_after_cost_usd=pause_after,
            baseline_cost_usd=_finite_non_negative(_read_num(raw, "baseline_cost_usd")),
            target_cost_usd=target_cost,
            triggered=bool(raw.get("triggered", False)),
            triggered_at_cost_usd=_finite_non_negative(trig_cost)
            if trig_cost is not None
            else None,
            triggered_at_utc=raw_utc.strip()
            if isinstance(raw_utc, str) and raw_utc.strip()
            else None,
            armed_seq=armed_seq,
        )
    return None


def read_operator_pause_state(session_dir: Path) -> OperatorPauseState | None:
    """Read the operator-only segmented pause state for `session_dir`, or `None` when absent."""
    return _read_operator_pause_state_unlocked(session_dir)


def _write_operator_pause_state_unlocked(session_dir: Path, state: OperatorPauseState) -> Path:
    """Persist `state` privately (`0o600`) under `<user_state_dir>/operator_pause/` (caller holds lock)."""
    state_path = operator_pause_state_path(session_dir)
    state_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    payload = {
        "pause_after_cost_usd": round(state.pause_after_cost_usd, 6),
        "baseline_cost_usd": round(state.baseline_cost_usd, 6),
        "target_cost_usd": round(state.target_cost_usd, 6),
        "triggered": state.triggered,
        "triggered_at_cost_usd": (
            round(state.triggered_at_cost_usd, 6)
            if state.triggered_at_cost_usd is not None
            else None
        ),
        "triggered_at_utc": state.triggered_at_utc,
        "armed_seq": max(0, int(state.armed_seq)),
    }
    write_private_text(state_path, json.dumps(payload, indent=2) + "\n")
    return state_path


def arm_operator_pause_after_cost(
    session_dir: Path,
    pause_after_cost_usd: float,
    *,
    current_cost_usd: float | None = None,
) -> OperatorPauseState:
    """Arm an operator-only pause segment of `pause_after_cost_usd` above current spend (locked)."""
    delta = _finite_positive(pause_after_cost_usd)
    if delta is None:
        raise ValueError("--pause-after-cost must be a positive USD amount.")
    resolved = session_dir.resolve()
    baseline = (
        _finite_non_negative(current_cost_usd)
        if current_cost_usd is not None
        else (
            resolve_effective_session_budget_and_usage(resolved).combined_usage.total.cost_usd
            if resolved.is_dir()
            else 0.0
        )
    )
    lock_path = _operator_pause_lock_path(session_dir)
    lock_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with exclusive_file_lock(lock_path, timeout_seconds=10.0):
        prior = _read_operator_pause_state_unlocked(session_dir)
        next_seq = (prior.armed_seq + 1) if prior is not None else 1
        state = OperatorPauseState(
            pause_after_cost_usd=delta,
            baseline_cost_usd=baseline,
            target_cost_usd=baseline + delta,
            armed_seq=next_seq,
        )
        _write_operator_pause_state_unlocked(session_dir, state)
        return state


def set_operator_pause_target_cost(
    session_dir: Path,
    target_cost_usd: float,
) -> tuple[OperatorPauseState, bool]:
    """Atomically arm an absolute USD pause target under lock, returning `(state, changed)`."""
    target = _finite_positive(target_cost_usd)
    if target is None:
        raise ValueError("Operator pause target must be a positive USD amount.")
    resolved = session_dir.resolve()
    spent = (
        resolve_effective_session_budget_and_usage(resolved).combined_usage.total.cost_usd
        if resolved.is_dir()
        else 0.0
    )
    lock_path = _operator_pause_lock_path(session_dir)
    lock_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with exclusive_file_lock(lock_path, timeout_seconds=10.0):
        existing = _read_operator_pause_state_unlocked(session_dir)
        if (
            existing is not None
            and existing.active_target_cost_usd is not None
            and math.isclose(existing.active_target_cost_usd, target, rel_tol=1e-6, abs_tol=1e-4)
        ):
            return existing, False
        next_seq = (existing.armed_seq + 1) if existing is not None else 1
        if target > spent:
            baseline = spent
            delta = target - spent
        else:
            baseline = 0.0
            delta = target
        state = OperatorPauseState(
            pause_after_cost_usd=delta,
            baseline_cost_usd=baseline,
            target_cost_usd=baseline + delta,
            armed_seq=next_seq,
        )
        _write_operator_pause_state_unlocked(session_dir, state)
        return state, True


def clear_operator_pause_state(session_dir: Path) -> bool:
    """Atomically clear any armed or triggered operator pause threshold under lock."""
    lock_path = _operator_pause_lock_path(session_dir)
    state_path = operator_pause_state_path(session_dir)
    if not state_path.is_file():
        return False
    lock_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with exclusive_file_lock(lock_path, timeout_seconds=10.0):
        existed = state_path.is_file()
        with suppress(OSError):
            state_path.unlink(missing_ok=True)
        return existed


def clear_triggered_operator_pause_state(session_dir: Path) -> None:
    """Unlink the operator pause state file on resume once its prior segment triggered (locked)."""
    state_path = operator_pause_state_path(session_dir)
    if not state_path.is_file():
        return
    lock_path = _operator_pause_lock_path(session_dir)
    lock_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with exclusive_file_lock(lock_path, timeout_seconds=10.0):
        if (
            existing := _read_operator_pause_state_unlocked(session_dir)
        ) is not None and existing.triggered:
            with suppress(OSError):
                state_path.unlink(missing_ok=True)


def check_and_latch_operator_pause_state(
    session_dir: Path,
    *,
    current_cost_usd: float,
) -> OperatorPauseState | None:
    """Latch `triggered=True` atomically under lock once `current_cost_usd >= target_cost_usd`.

    Re-reads the live file under `exclusive_file_lock` with monotonic `armed_seq` so a concurrent
    UI threshold raise cannot be clobbered by a stale 2-second poll.
    """
    state_path = operator_pause_state_path(session_dir)
    if not state_path.is_file():
        return None
    observed = _finite_non_negative(current_cost_usd)
    # Fast-path unlocked check avoids acquiring lock when clearly below threshold.
    preview = _read_operator_pause_state_unlocked(session_dir)
    if preview is None or preview.triggered or observed < preview.target_cost_usd:
        return None
    lock_path = _operator_pause_lock_path(session_dir)
    lock_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with exclusive_file_lock(lock_path, timeout_seconds=10.0):
        live = _read_operator_pause_state_unlocked(session_dir)
        if live is None or live.triggered or observed < live.target_cost_usd:
            return None
        if live.armed_seq != preview.armed_seq and observed < live.target_cost_usd:
            return None
        latched = OperatorPauseState(
            pause_after_cost_usd=live.pause_after_cost_usd,
            baseline_cost_usd=live.baseline_cost_usd,
            target_cost_usd=live.target_cost_usd,
            triggered=True,
            triggered_at_cost_usd=observed,
            triggered_at_utc=datetime.now(UTC).isoformat(),
            armed_seq=live.armed_seq,
        )
        _write_operator_pause_state_unlocked(session_dir, latched)
        return latched


@dataclass(frozen=True, slots=True)
class OversightSpendBreakdown:
    """Worker-slot vs oversight (`Watchdog` + `Checker` + `Supervisor`) vs knowledge-sidecar spend."""

    outer_session_name: str | None
    outer_total_usage: TokenUsage
    worker_usage: TokenUsage
    oversight_usage: TokenUsage
    oversight_by_role: tuple[tuple[str, TokenUsage], ...]
    worker_share_pct: float
    oversight_share_pct: float
    share_basis: str
    companion_layer_label: str | None = None
    companion_session_name: str | None = None
    companion_total_usage: TokenUsage = field(default_factory=TokenUsage)
    knowledge_usage: TokenUsage = field(default_factory=TokenUsage)
    knowledge_share_pct: float = 0.0
    non_execution_share_pct: float = 0.0

    @property
    def non_execution_usage(self) -> TokenUsage:
        """Combined governance, blind-review, and background knowledge-sidecar usage."""
        return self.oversight_usage.add(self.knowledge_usage)

    @property
    def total_usage(self) -> TokenUsage:
        """Total accounted usage across execution workers, oversight, and knowledge sidecars."""
        return self.worker_usage.add(self.oversight_usage).add(self.knowledge_usage)


def _finite_non_negative(value: float | None, *, default: float = 0.0) -> float:
    """Return a finite non-negative float, falling back to `default` on `None`, `NaN`, or `inf`."""
    if value is None:
        return default
    numeric = float(value)
    if not math.isfinite(numeric):
        return default
    return max(0.0, numeric)


def _finite_positive(value: float | None) -> float | None:
    """Return a finite positive float, or `None` when unset, non-positive, `NaN`, or `inf`."""
    if value is None:
        return None
    numeric = float(value)
    if not math.isfinite(numeric) or numeric <= 0.0:
        return None
    return numeric


def compute_oversight_spend_breakdown(
    session_dir: Path,
    usage: SessionUsageSummary,
    *,
    companion_session_directory: Path | None = None,
) -> OversightSpendBreakdown:
    """Split cumulative session (+ paired outer/inner RSI session) spend into workers vs oversight."""
    outer_session = is_outer_supervising_session(session_dir, usage)
    outer_match = (
        None
        if outer_session
        else find_outer_supervisor_usage(
            session_dir,
            companion_outer_directory=companion_session_directory,
        )
    )
    inner_match = (
        find_managed_inner_usage(
            session_dir,
            companion_inner_directory=companion_session_directory,
        )
        if outer_session
        else None
    )
    is_coupled = outer_session or (outer_match is not None)

    worker_usage = TokenUsage()
    oversight_usage = TokenUsage()
    role_buckets: dict[str, TokenUsage] = {}
    worker_usage, oversight_usage = accumulate_role_spend_buckets(
        usage,
        layer_is_outer=outer_session,
        is_coupled=is_coupled,
        worker_usage=worker_usage,
        oversight_usage=oversight_usage,
        role_buckets=role_buckets,
    )

    outer_name: str | None = None
    outer_total = TokenUsage()
    companion_label: str | None = None
    companion_name: str | None = None
    companion_total = TokenUsage()

    if outer_match is not None:
        outer_name, outer_summary = outer_match
        outer_total = outer_summary.total
        companion_label = "outer"
        companion_name = outer_name
        companion_total = outer_total
        worker_usage, oversight_usage = accumulate_role_spend_buckets(
            outer_summary,
            layer_is_outer=True,
            is_coupled=True,
            worker_usage=worker_usage,
            oversight_usage=oversight_usage,
            role_buckets=role_buckets,
        )
    elif inner_match is not None:
        inner_name, inner_summary = inner_match
        companion_label = "inner"
        companion_name = inner_name
        companion_total = inner_summary.total
        worker_usage, oversight_usage = accumulate_role_spend_buckets(
            inner_summary,
            layer_is_outer=False,
            is_coupled=True,
            worker_usage=worker_usage,
            oversight_usage=oversight_usage,
            role_buckets=role_buckets,
        )

    knowledge_usage = TokenUsage()
    for role_label, bucket in role_buckets.items():
        if role_label.lower().endswith("knowledge"):
            knowledge_usage = knowledge_usage.add(bucket)

    total_cost = worker_usage.cost_usd + oversight_usage.cost_usd + knowledge_usage.cost_usd
    total_tokens = (
        worker_usage.total_tokens + oversight_usage.total_tokens + knowledge_usage.total_tokens
    )
    if total_cost > 0.0:
        worker_pct = worker_usage.cost_usd / total_cost * 100.0
        oversight_pct = oversight_usage.cost_usd / total_cost * 100.0
        knowledge_pct = knowledge_usage.cost_usd / total_cost * 100.0
        basis = "usd"
    elif total_tokens > 0:
        worker_pct = worker_usage.total_tokens / total_tokens * 100.0
        oversight_pct = oversight_usage.total_tokens / total_tokens * 100.0
        knowledge_pct = knowledge_usage.total_tokens / total_tokens * 100.0
        basis = "tokens"
    else:
        worker_pct = 0.0
        oversight_pct = 0.0
        knowledge_pct = 0.0
        basis = "usd"
    non_exec_pct = oversight_pct + knowledge_pct

    ordered_roles = tuple(
        sorted(
            (
                (label, bucket)
                for label, bucket in role_buckets.items()
                if bucket.total_tokens > 0 or bucket.cost_usd > 0.0
            ),
            key=lambda pair: (-pair[1].cost_usd, -pair[1].total_tokens, pair[0]),
        )
    )
    return OversightSpendBreakdown(
        outer_session_name=outer_name,
        outer_total_usage=outer_total,
        worker_usage=worker_usage,
        oversight_usage=oversight_usage,
        oversight_by_role=ordered_roles,
        worker_share_pct=worker_pct,
        oversight_share_pct=oversight_pct,
        share_basis=basis,
        companion_layer_label=companion_label,
        companion_session_name=companion_name,
        companion_total_usage=companion_total,
        knowledge_usage=knowledge_usage,
        knowledge_share_pct=knowledge_pct,
        non_execution_share_pct=non_exec_pct,
    )


def format_oversight_split_clause(spend_split: OversightSpendBreakdown) -> str:
    """Format worker vs oversight (`Watchdog` + `Checker` + `Supervisor`) and knowledge-sidecar share."""
    has_knowledge = (
        spend_split.knowledge_usage.total_tokens > 0 or spend_split.knowledge_usage.cost_usd > 0.0
    )
    if spend_split.share_basis == "tokens" and spend_split.total_usage.cost_usd <= 0.0:
        worker_value = format_token_count(spend_split.worker_usage.total_tokens)
        oversight_value = format_token_count(spend_split.oversight_usage.total_tokens)
        knowledge_value = format_token_count(spend_split.knowledge_usage.total_tokens)
        role_parts = ", ".join(
            f"{role} {format_token_count(bucket.total_tokens)}"
            for role, bucket in spend_split.oversight_by_role
        )
    else:
        worker_value = format_usd(spend_split.worker_usage.cost_usd)
        oversight_value = format_usd(spend_split.oversight_usage.cost_usd)
        knowledge_value = format_usd(spend_split.knowledge_usage.cost_usd)
        role_parts = ", ".join(
            f"{role} {format_usd(bucket.cost_usd)}"
            for role, bucket in spend_split.oversight_by_role
        )
    role_detail = f", broken down into {role_parts}" if role_parts else ""
    if has_knowledge:
        detail_clause = f"; overhead breakdown: {role_parts}" if role_parts else ""
        return (
            f"Work vs overhead spend: workers took {worker_value} ({spend_split.worker_share_pct:.1f}%), "
            f"oversight took {oversight_value} ({spend_split.oversight_share_pct:.1f}%), "
            f"and knowledge sidecar took {knowledge_value} ({spend_split.knowledge_share_pct:.1f}%)"
            f"{detail_clause}"
        )
    return (
        f"Work vs oversight spend: workers took {worker_value} ({spend_split.worker_share_pct:.1f}%) "
        f"and oversight took {oversight_value} ({spend_split.oversight_share_pct:.1f}%{role_detail})"
    )


def collect_richer_session_usage(
    session_dir: Path,
    *,
    items: Sequence[ExplorationItem] | None = None,
) -> SessionUsageSummary:
    """Collect live transcript usage for `session_dir`, preferring saved `usage.json` only if richer."""
    live = collect_session_usage(session_dir, items=items)
    saved = read_saved_session_usage(session_dir)
    if saved is not None and (
        saved.total.total_tokens > live.total.total_tokens
        or (
            saved.total.total_tokens == live.total.total_tokens
            and saved.total.cost_usd > live.total.cost_usd
        )
    ):
        return saved
    return live


def is_outer_supervising_session(session_dir: Path, usage: SessionUsageSummary) -> bool:
    """Return `True` when `session_dir` is a workflow-layer supervising session (`rsi-default`)."""
    if any(role.strip().lower() == "supervisor" for role in usage.by_role):
        return True
    checkpoint_data = read_checkpoint_json(session_dir)
    if "active_inner_session" in checkpoint_data or "managed_inner_sessions" in checkpoint_data:
        return True
    session_record = read_session_workflow_record(session_dir)
    if isinstance(session_record, Mapping):
        workflow_name = str(session_record.get("workflow_name") or "").strip()
        workflow_spec = str(session_record.get("workflow_spec") or "").strip()
        if workflow_name == "rsi-default" or workflow_spec == "rsi-default":
            return True
    return False


def canonicalize_oversight_role_label(role_name: str, *, layer_prefix: str = "") -> str:
    """Normalize supervisory role names (`outer Supervisor`, `inner Coordinator`, `inner Watchdog`)."""
    lower = role_name.strip().lower()
    if lower in ("watchdog", "auditor"):
        base_label = "Watchdog"
    elif lower in ("checker", "verifier"):
        base_label = "Checker"
    elif lower == "supervisor":
        base_label = "Supervisor"
    elif lower == "coordinator":
        base_label = "Coordinator"
    elif lower == "knowledge":
        base_label = "Knowledge"
    else:
        base_label = role_name.strip()
    return f"{layer_prefix} {base_label}".strip()


def accumulate_role_spend_buckets(
    summary: SessionUsageSummary,
    *,
    layer_is_outer: bool,
    is_coupled: bool,
    worker_usage: TokenUsage,
    oversight_usage: TokenUsage,
    role_buckets: dict[str, TokenUsage],
) -> tuple[TokenUsage, TokenUsage]:
    """Partition one session's `SessionUsageSummary` into worker vs oversight vs knowledge-sidecar buckets."""
    layer_prefix = ("outer" if layer_is_outer else "inner") if is_coupled else ""
    if summary.by_role:
        for role_name, role_usage in summary.by_role.items():
            role_low = role_name.strip().lower()
            if role_low in _OVERSIGHT_ROLE_NAMES:
                oversight_usage = oversight_usage.add(role_usage)
                canonical_label = canonicalize_oversight_role_label(
                    role_name,
                    layer_prefix=layer_prefix,
                )
                role_buckets[canonical_label] = role_buckets.get(
                    canonical_label,
                    TokenUsage(),
                ).add(role_usage)
            elif role_low in _SIDECAR_KNOWLEDGE_ROLE_NAMES:
                canonical_label = canonicalize_oversight_role_label(
                    role_name,
                    layer_prefix=layer_prefix,
                )
                role_buckets[canonical_label] = role_buckets.get(
                    canonical_label,
                    TokenUsage(),
                ).add(role_usage)
            else:
                worker_usage = worker_usage.add(role_usage)
    elif layer_is_outer:
        oversight_usage = oversight_usage.add(summary.total)
        fallback_label = canonicalize_oversight_role_label(
            "Supervisor",
            layer_prefix=layer_prefix,
        )
        role_buckets[fallback_label] = role_buckets.get(
            fallback_label,
            TokenUsage(),
        ).add(summary.total)
    else:
        worker_usage = worker_usage.add(summary.total)
    return worker_usage, oversight_usage


@dataclass(frozen=True, slots=True)
class EffectiveSessionBudgetSnapshot:
    """Single-source-of-truth budget and merged real-time spend across coupled outer/inner RSI layers."""

    session_directory: Path
    authoritative_session_directory: Path
    is_coupled: bool
    is_outer_session: bool
    budgets: TaskBudgets
    own_usage: SessionUsageSummary
    combined_usage: SessionUsageSummary
    effective_elapsed_seconds: float
    outer_session_directory: Path | None = None
    managed_inner_directories: tuple[Path, ...] = ()


def parent_outer_session_path(session_dir: Path) -> Path:
    """Return `<session>/runtime/parent_outer_session.json` linking a managed inner session to its outer supervisor."""
    return session_dir / WorkflowConfig.RUNTIME_DIR_NAME / PARENT_OUTER_SESSION_FILENAME


def write_parent_outer_session_pointer(
    inner_session_dir: Path,
    outer_session_dir: Path,
) -> Path:
    """Persist a portable `parent_outer_session` pointer inside `inner_session_dir` without copying static budgets."""
    resolved_inner = inner_session_dir.resolve()
    resolved_outer = outer_session_dir.resolve()
    if resolved_inner == resolved_outer:
        raise ValueError("Managed inner session cannot point to itself as `parent_outer_session`.")
    pointer_path = parent_outer_session_path(resolved_inner)
    pointer_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    payload = {
        "name": resolved_outer.name,
        "directory": str(resolved_outer),
    }
    write_private_text(pointer_path, json.dumps(payload, indent=2, ensure_ascii=False) + "\n")
    return pointer_path


def read_parent_outer_session_dir(
    inner_session_dir: Path,
    *,
    output_dir: Path | None = None,
    prefer_sibling: bool = False,
) -> Path | None:
    """Read and relocate `<inner>/runtime/parent_outer_session.json` when present on disk."""
    resolved_inner = inner_session_dir.resolve()
    pointer_path = parent_outer_session_path(resolved_inner)
    if not pointer_path.is_file():
        return None
    with suppress(OSError, json.JSONDecodeError):
        payload = json.loads(pointer_path.read_text(encoding="utf-8"))
        if not isinstance(payload, Mapping):
            return None
        default_out = (output_dir or resolved_inner.parent).resolve()
        raw_dir = str(payload.get("directory") or "").strip()
        raw_name = str(payload.get("name") or "").strip()
        for candidate_ref in (raw_dir, raw_name):
            if not candidate_ref:
                continue
            resolved_outer = _resolve_session_reference_directory(
                default_out,
                candidate_ref,
                prefer_sibling=prefer_sibling,
            )
            if resolved_outer is not None and resolved_outer != resolved_inner:
                return resolved_outer
    return None


def is_owned_by_outer_session(
    inner_session_dir: Path,
    outer_session_dir: Path,
) -> bool:
    """Return `True` when `inner_session_dir` is unowned or points to `outer_session_dir`."""
    resolved_outer = outer_session_dir.resolve()
    owner = read_parent_outer_session_dir(inner_session_dir)
    return owner is None or owner == resolved_outer


def ensure_inner_session_attachable(
    inner_session_dir: Path,
    requesting_outer_dir: Path,
) -> None:
    """Reject attaching `inner_session_dir` while a different live outer session owns it."""
    from forersi.workflow_runtimes.types import WorkflowState
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner

    resolved_inner = inner_session_dir.resolve()
    resolved_outer = requesting_outer_dir.resolve()
    prev_outer = read_parent_outer_session_dir(resolved_inner)
    if prev_outer is None or prev_outer == resolved_outer:
        return
    rec = WorkflowRunner.read_workflow_session(prev_outer)
    if (
        isinstance(rec, Mapping)
        and str(rec.get("state") or "").strip().lower() == WorkflowState.RUNNING.value
    ):
        raise ValueError(
            f"Inner session {resolved_inner.name!r} is currently managed by running outer "
            f"session {prev_outer.name!r}; stop or pause {prev_outer.name!r} first."
        )


def find_managed_inner_directories(
    outer_session_dir: Path,
    *,
    companion_inner_directory: Path | None = None,
) -> tuple[Path, ...]:
    """Return deduplicated on-disk managed inner session directories currently owned by `outer_session_dir`."""
    raw_refs: list[str] = []
    if companion_inner_directory is not None and companion_inner_directory.is_dir():
        raw_refs.append(str(companion_inner_directory))
    checkpoint_data = read_checkpoint_json(outer_session_dir)
    active_ref = checkpoint_data.get("active_inner_session")
    if isinstance(active_ref, str) and active_ref.strip():
        raw_refs.append(active_ref.strip())
    managed_refs = checkpoint_data.get("managed_inner_sessions")
    if isinstance(managed_refs, list):
        raw_refs.extend(ref.strip() for ref in managed_refs if isinstance(ref, str) and ref.strip())
    if not raw_refs:
        return ()

    parent_dir = outer_session_dir.parent
    outer_resolved = outer_session_dir.resolve()
    resolved_dirs: list[Path] = []
    seen_resolved: set[Path] = set()
    for ref in raw_refs:
        candidate = _resolve_session_reference_directory(parent_dir, ref)
        if (
            candidate is None
            or candidate in seen_resolved
            or candidate == outer_resolved
            or not is_owned_by_outer_session(candidate, outer_resolved)
        ):
            continue
        seen_resolved.add(candidate)
        resolved_dirs.append(candidate)
    return tuple(resolved_dirs)


def _merge_usage_summaries(summaries: Sequence[SessionUsageSummary]) -> SessionUsageSummary:
    """Sum `total`, `by_role`, `by_harness`, and `unpriced_models` across coupled outer and inner sessions."""
    merged_total = TokenUsage()
    merged_by_role: dict[str, TokenUsage] = {}
    merged_by_harness: dict[str, TokenUsage] = {}
    merged_unpriced: set[str] = set()
    max_active_seconds = 0.0
    total_exp_seconds = 0
    total_unit_seconds = 0
    for item in summaries:
        merged_total = merged_total.add(item.total)
        for role_name, role_usage in item.by_role.items():
            merged_by_role[role_name] = merged_by_role.get(role_name, TokenUsage()).add(role_usage)
        for harness_name, harness_usage in item.by_harness.items():
            merged_by_harness[harness_name] = merged_by_harness.get(
                harness_name,
                TokenUsage(),
            ).add(harness_usage)
        merged_unpriced.update(item.unpriced_models)
        max_active_seconds = max(max_active_seconds, float(item.active_seconds or 0.0))
        total_exp_seconds += int(item.experiment_seconds or 0)
        total_unit_seconds += int(item.experiment_unit_seconds or 0)
    return SessionUsageSummary(
        total=merged_total,
        by_role=merged_by_role,
        by_harness=merged_by_harness,
        unpriced_models=tuple(sorted(merged_unpriced)),
        active_seconds=max_active_seconds,
        experiment_seconds=total_exp_seconds,
        experiment_unit_seconds=total_unit_seconds,
    )


def find_managed_inner_usage(
    outer_session_dir: Path,
    *,
    companion_inner_directory: Path | None = None,
) -> tuple[str, SessionUsageSummary] | None:
    """Resolve and aggregate usage across managed inner sessions recorded on an outer RSI session."""
    resolved_dirs = find_managed_inner_directories(
        outer_session_dir,
        companion_inner_directory=companion_inner_directory,
    )
    if not resolved_dirs:
        return None
    summaries = [collect_richer_session_usage(inner_dir) for inner_dir in resolved_dirs]
    label = (
        resolved_dirs[0].name
        if len(resolved_dirs) == 1
        else f"{resolved_dirs[0].name} (+{len(resolved_dirs) - 1})"
    )
    return label, _merge_usage_summaries(summaries)


_OUTER_SUPERVISOR_NEGATIVE_CACHE: dict[Path, float] = {}
_OUTER_SUPERVISOR_NEGATIVE_TTL_SECONDS = 60.0


def find_outer_supervisor_directory(
    inner_session_dir: Path,
    *,
    companion_outer_directory: Path | None = None,
) -> Path | None:
    """Locate the outer `rsi-default` session directory managing `inner_session_dir`, preferring `parent_outer_session.json`."""
    inner_resolved = inner_session_dir.resolve()
    if companion_outer_directory is not None and companion_outer_directory.is_dir():
        outer_resolved = companion_outer_directory.resolve()
        if outer_resolved != inner_resolved:
            return outer_resolved

    pointer_outer = read_parent_outer_session_dir(inner_resolved)
    if pointer_outer is not None:
        _OUTER_SUPERVISOR_NEGATIVE_CACHE.pop(inner_resolved, None)
        return pointer_outer

    now_mono = time.monotonic()
    cached_miss_at = _OUTER_SUPERVISOR_NEGATIVE_CACHE.get(inner_resolved)
    if (
        cached_miss_at is not None
        and (now_mono - cached_miss_at) < _OUTER_SUPERVISOR_NEGATIVE_TTL_SECONDS
    ):
        return None

    search_roots: list[Path] = []
    if inner_resolved.parent.is_dir():
        search_roots.append(inner_resolved.parent)
    if len(inner_resolved.parents) >= 3:
        sandbox_sibling_outputs = inner_resolved.parents[2] / "outputs"
        if sandbox_sibling_outputs.is_dir() and sandbox_sibling_outputs not in search_roots:
            search_roots.append(sandbox_sibling_outputs)

    scanned = 0
    for root_dir in search_roots:
        with suppress(OSError):
            for candidate in sorted(root_dir.iterdir(), key=lambda entry: entry.name):
                if scanned >= MAX_SIBLING_OUTER_SESSION_SCAN:
                    _OUTER_SUPERVISOR_NEGATIVE_CACHE[inner_resolved] = now_mono
                    return None
                if not candidate.is_dir() or candidate.resolve() == inner_resolved:
                    continue
                scanned += 1
                checkpoint_data = read_checkpoint_json(candidate)
                if not checkpoint_data:
                    continue
                refs: list[str] = []
                active_ref = checkpoint_data.get("active_inner_session")
                if isinstance(active_ref, str) and active_ref.strip():
                    refs.append(active_ref.strip())
                managed_refs = checkpoint_data.get("managed_inner_sessions")
                if isinstance(managed_refs, list):
                    refs.extend(
                        ref.strip() for ref in managed_refs if isinstance(ref, str) and ref.strip()
                    )
                if not refs:
                    continue
                candidate_resolved = candidate.resolve()
                for ref in refs:
                    target_dir = _resolve_session_reference_directory(candidate.parent, ref)
                    if (
                        target_dir is not None
                        and target_dir == inner_resolved
                        and is_owned_by_outer_session(inner_resolved, candidate_resolved)
                    ):
                        _OUTER_SUPERVISOR_NEGATIVE_CACHE.pop(inner_resolved, None)
                        return candidate_resolved
    _OUTER_SUPERVISOR_NEGATIVE_CACHE[inner_resolved] = now_mono
    return None


def find_outer_supervisor_usage(
    inner_session_dir: Path,
    *,
    companion_outer_directory: Path | None = None,
) -> tuple[str, SessionUsageSummary] | None:
    """Locate the outer `rsi-default` session managing `inner_session_dir` and return its usage."""
    outer_dir = find_outer_supervisor_directory(
        inner_session_dir,
        companion_outer_directory=companion_outer_directory,
    )
    if outer_dir is None:
        return None
    return outer_dir.name, collect_richer_session_usage(outer_dir)


def _read_persisted_elapsed_seconds(session_dir: Path) -> float:
    """Read `<session>/runtime/task/elapsed.json` without instantiating a mutable `Task` clock."""
    elapsed_path = (
        session_dir / WorkflowConfig.RUNTIME_DIR_NAME / TASK_DIR_NAME / TASK_ELAPSED_FILENAME
    )
    if not elapsed_path.is_file():
        return 0.0
    with suppress(OSError, json.JSONDecodeError, TypeError, ValueError):
        payload = json.loads(elapsed_path.read_text(encoding="utf-8"))
        if isinstance(payload, Mapping):
            raw_val = payload.get("elapsed_seconds")
            if isinstance(raw_val, int | float) and not isinstance(raw_val, bool):
                return max(0.0, float(raw_val))
    return 0.0


def resolve_effective_session_budget_and_usage(
    session_dir: Path,
    *,
    own_usage: SessionUsageSummary | None = None,
    active_seconds: float | None = None,
) -> EffectiveSessionBudgetSnapshot:
    """Resolve authoritative `TaskBudgets` and merged real-time spend across coupled outer/inner RSI sessions.

    When `session_dir` is an outer `rsi-default` session or a managed inner session linked via
    `parent_outer_session.json` (or outer `checkpoint.json`), budget ceilings read directly from the
    outer session's latest `TaskRevision` while usage sums the outer session plus every current and
    historical managed inner session on disk.
    """
    resolved_session = session_dir.resolve()
    local_usage = (
        own_usage if own_usage is not None else collect_richer_session_usage(resolved_session)
    )
    is_outer = is_outer_supervising_session(resolved_session, local_usage)
    outer_dir = resolved_session if is_outer else find_outer_supervisor_directory(resolved_session)

    if outer_dir is None:
        elapsed = (
            float(active_seconds)
            if active_seconds is not None
            else float(
                local_usage.active_seconds or _read_persisted_elapsed_seconds(resolved_session)
            )
        )
        return EffectiveSessionBudgetSnapshot(
            session_directory=resolved_session,
            authoritative_session_directory=resolved_session,
            is_coupled=False,
            is_outer_session=False,
            budgets=read_task_budgets(resolved_session),
            own_usage=local_usage,
            combined_usage=local_usage,
            effective_elapsed_seconds=elapsed,
            outer_session_directory=None,
            managed_inner_directories=(),
        )

    inner_dirs = list(
        find_managed_inner_directories(
            outer_dir,
            companion_inner_directory=None if is_outer else resolved_session,
        )
    )
    if not is_outer and resolved_session not in inner_dirs:
        inner_dirs.append(resolved_session)

    outer_usage = local_usage if is_outer else collect_richer_session_usage(outer_dir)
    component_summaries: list[SessionUsageSummary] = [outer_usage]
    for inner_dir in inner_dirs:
        if inner_dir == resolved_session and not is_outer:
            component_summaries.append(local_usage)
        else:
            component_summaries.append(collect_richer_session_usage(inner_dir))
    combined_usage = _merge_usage_summaries(component_summaries)

    outer_budgets = read_task_budgets(outer_dir)
    if (
        outer_budgets.cost_budget is None
        and outer_budgets.token_budget is None
        and outer_budgets.time_budget is None
        and not outer_budgets.harness_budgets
        and not is_outer
    ):
        outer_budgets = read_task_budgets(resolved_session)

    outer_elapsed = float(outer_usage.active_seconds or _read_persisted_elapsed_seconds(outer_dir))
    local_elapsed = (
        float(active_seconds)
        if active_seconds is not None
        else float(local_usage.active_seconds or _read_persisted_elapsed_seconds(resolved_session))
    )
    effective_elapsed = max(outer_elapsed, local_elapsed)

    return EffectiveSessionBudgetSnapshot(
        session_directory=resolved_session,
        authoritative_session_directory=outer_dir,
        is_coupled=True,
        is_outer_session=is_outer,
        budgets=outer_budgets,
        own_usage=local_usage,
        combined_usage=combined_usage,
        effective_elapsed_seconds=effective_elapsed,
        outer_session_directory=outer_dir,
        managed_inner_directories=tuple(inner_dirs),
    )


def _resolve_session_reference_directory(
    default_output_dir: Path,
    raw_reference: str,
    *,
    prefer_sibling: bool = False,
) -> Path | None:
    """Resolve a session name or path reference to an existing on-disk session directory."""
    cleaned = raw_reference.strip()
    if not cleaned or cleaned in {".", ".."}:
        return None
    normalized = cleaned.replace("\\", "/").rstrip("/")
    foreign_path = is_foreign_os_path(cleaned)
    leaf_name = normalized.rsplit("/", 1)[-1].strip()
    if prefer_sibling and leaf_name and leaf_name not in {".", ".."}:
        sibling_candidate = default_output_dir / leaf_name
        if sibling_candidate.is_dir():
            return sibling_candidate.resolve()
    if not foreign_path:
        direct_candidate = Path(cleaned).expanduser()
        if ("/" in normalized or direct_candidate.is_absolute()) and direct_candidate.is_dir():
            return direct_candidate.resolve()
    if not leaf_name or leaf_name in {".", ".."}:
        return None
    sibling_candidate = default_output_dir / leaf_name
    if sibling_candidate.is_dir():
        return sibling_candidate.resolve()
    coupled_sandbox = default_output_dir.parent / "coupled_inner" / "outputs" / leaf_name
    if coupled_sandbox.is_dir():
        return coupled_sandbox.resolve()
    return None


def read_checkpoint_json(session_dir: Path) -> dict[str, object]:
    """Read `<session>/runtime/workflow/checkpoint.json` if present without mutating state."""
    checkpoint_file = (
        session_dir
        / WorkflowConfig.RUNTIME_DIR_NAME
        / WorkflowConfig.WORKFLOW_RUNTIME_DIR_NAME
        / "checkpoint.json"
    )
    if not checkpoint_file.is_file():
        return {}
    with suppress(OSError, json.JSONDecodeError):
        raw = json.loads(checkpoint_file.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            return {str(k): v for k, v in raw.items()}
    return {}


def is_parent_controlled_sidecar_stop_reason(stop_reason: str | None) -> bool:
    """Return whether `stop_reason` records a parent session disabling or closing a companion sidecar."""
    if not stop_reason:
        return False
    lower = " ".join(stop_reason.split()).strip().lower()
    for prefix in ("paused by user request:", "paused by operator:", "stopped by operator:"):
        if lower.startswith(prefix):
            lower = lower.removeprefix(prefix).strip()
            break
    return lower.rstrip(".") in _PARENT_CONTROLLED_SIDECAR_STOP_REASONS


def is_controlled_operator_stop_reason(stop_reason: str | None) -> bool:
    """Return whether `stop_reason` is a deliberate operator pause/stop or parent-controlled sidecar stop."""
    if stop_reason is None:
        return False
    lower = " ".join(stop_reason.split()).strip().lower()
    if not lower:
        return True
    if is_parent_controlled_sidecar_stop_reason(lower):
        return True
    return lower in (
        "paused from ui",
        "stopped from ui",
        "paused by user",
        "stopped by user",
    ) or lower.startswith(
        (
            "paused by ",
            "stopped by user",
            "paused from ui",
            "stopped from ui",
        )
    )


def parse_quota_stop_actor_and_model(raw_reason: str) -> tuple[str, str]:
    """Extract `(member_label, model_or_harness)` from a canonical quota or harness-cap stop string."""
    match = _QUOTA_MEMBER_MODEL_RE.search(raw_reason)
    if match is None:
        return ("", "")
    member = (match.group(1) or match.group(3) or "").strip()
    model = (match.group(2) or match.group(4) or "").strip()
    return (member, model)


def read_saved_paused_at_epoch(session_directory: Path) -> float | None:
    """Return explicit `paused_at` epoch seconds from `runtime/workflow.json`, or `mtime` fallback."""
    record_path = (
        session_directory / WorkflowConfig.RUNTIME_DIR_NAME / WorkflowConfig.SESSION_RECORD_NAME
    )
    try:
        record_stat = record_path.stat()
        raw_record = json.loads(record_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return None
    if isinstance(raw_record, dict):
        saved_paused_at = raw_record.get("paused_at")
        if (
            isinstance(saved_paused_at, int | float)
            and not isinstance(saved_paused_at, bool)
            and math.isfinite(float(saved_paused_at))
            and float(saved_paused_at) > 0.0
        ):
            return float(saved_paused_at)
    return record_stat.st_mtime_ns / 1_000_000_000.0
