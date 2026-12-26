# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Workflow-neutral 0-token deterministic evaluation supervisor, wave affinity planner, and integrity guard.

Owns `DeterministicEvalContract` and `ReadonlyIntegrityManifest`, `<0.1s` off-lease candidate
pre-checks (custom `precheck_command` plus built-in Python AST syntax/skeleton & topology diffing),
batch wave reordering (`order_wave_candidates_by_affinity`) minimizing cold-start transitions while
preventing starvation, cryptographic SHA-256 and read-only permission enforcement on `shared/`
harnesses and reference truth splits, progressive `milestones.jsonl` early-stop synthesis, and
cross-platform subprocess-tree lifecycle management.
"""

from __future__ import annotations

import ast
import asyncio
import hashlib
import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, model_validator

from forersi.utils.paths import write_private_text
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS, terminate_process_tree
from forersi.workflow_runtimes.experiment_report import (
    EXPERIMENT_REPORT_FILENAME,
    ExecutionMode,
    ExperimentMetricResult,
    ExperimentReportSubmission,
    MetricTarget,
    ParentMetricValue,
)
from forersi.workflow_runtimes.types import BASELINE_ID

__all__ = [
    "CANDIDATE_BOUNCE_EXIT_CODE",
    "DEFAULT_MILESTONES_RELPATH",
    "DETERMINISTIC_EVAL_LOG_RELPATH",
    "MAX_AFFINITY_BYPASS_COUNT",
    "MAX_INLINE_FAST_SCREEN_SECONDS",
    "MAX_INLINE_SCREEN_TIMEOUT_SECONDS",
    "CandidatePrecheckOutcome",
    "DeterministicEvalContract",
    "DeterministicEvalMode",
    "DeterministicEvalResult",
    "DeterministicOutcomeKind",
    "PlannedWaveRun",
    "ReadonlyFileEntry",
    "ReadonlyIntegrityManifest",
    "WaveCandidateDescriptor",
    "collect_contract_readonly_roots",
    "execute_deterministic_evaluation",
    "inspect_workspace_ast_and_topology",
    "order_wave_candidates_by_affinity",
    "relock_shared_readonly_paths",
    "render_deterministic_command",
    "run_candidate_wave_precheck",
    "seal_readonly_integrity_manifest",
    "unlock_shared_readonly_paths",
    "verify_readonly_integrity_manifest",
]

CANDIDATE_BOUNCE_EXIT_CODE = 65
DETERMINISTIC_EVAL_LOG_RELPATH = "artifacts/deterministic_eval.log"
DEFAULT_MILESTONES_RELPATH = "artifacts/milestones.jsonl"
MAX_INLINE_FAST_SCREEN_SECONDS = 60.0
MAX_INLINE_SCREEN_TIMEOUT_SECONDS = 90.0
MAX_AFFINITY_BYPASS_COUNT = 4

_LARGE_EXTERNAL_FILE_BYTES = 64 * 1024 * 1024
_EXTERNAL_SAMPLE_CHUNK_BYTES = 1024 * 1024
_MAX_AST_DIFF_FILE_BYTES = 2 * 1024 * 1024
_EXCLUDED_SHARED_STIGMERGY_NAMES = frozenset(
    {
        "operator_intent.md",
        "target_profile.md",
        "reference_landmarks.json",
        "upstream_graduation.md",
        "codebase_hotspots.md",
    }
)
_IGNORED_WORKSPACE_DIRS = frozenset(
    {
        ".git",
        "__pycache__",
        ".venv",
        "venv",
        "node_modules",
        ".mypy_cache",
        ".ruff_cache",
        ".pytest_cache",
        "build",
        "dist",
        "artifacts",
    }
)
_STRUCTURAL_CONFIG_SUFFIXES = frozenset(
    {
        ".sh",
        ".bash",
        ".yaml",
        ".yml",
        ".toml",
        ".json",
        ".ini",
        ".cfg",
        ".cu",
        ".cuh",
        ".cpp",
        ".cc",
        ".c",
        ".h",
        ".hpp",
        ".rs",
    }
)
_STRUCTURAL_BUILD_FILENAMES = frozenset(
    {
        "CMakeLists.txt",
        "Makefile",
        "setup.py",
        "pyproject.toml",
        "Cargo.toml",
    }
)
_PLACEHOLDER_TOKEN_RE = re.compile(
    r"\{(workspace|parent_workspace|resident_topology|expected_execution_mode|topology_key|"
    r"artifacts_dir|report_json|milestones_file|item_dir|"
    r"exploration_id|evaluation_mode|session_dir|shared_dir|units|unit_count)\}"
)
_SHARED_SCRIPT_REF_RE = re.compile(
    r"""(?:(?:\{shared_dir\}|\$\{?FRSI_SHARED_DIR\}?)|(?:^|[\s"'`=]))shared/([A-Za-z0-9._/-]+)"""
)
_SPEC_TOPOLOGY_FLAG_RE = re.compile(
    r"(?:^|\s)(--(?:tp|tensor-parallel|dp|data-parallel|ep|expert-parallel|cp|context-parallel|"
    r"pp|pipeline-parallel|dtype|quantization|kv-cache-dtype|mem-fraction|max-running-requests|"
    r"chunked-prefill|cuda-graph|disable-cuda-graph|speculative|eagle|ngram)[A-Za-z0-9_-]*"
    r"(?:(?:=|\s+)(?!-)[^\s,;]+)?)",
    re.IGNORECASE,
)
_SPEC_EXPLICIT_TOPOLOGY_RE = re.compile(
    r"(?:^|\n)\s*(?:[-*]\s*)?(?:topology|topology_key|server_topology)\s*[:=]\s*`?([A-Za-z0-9._:/-]+)`?",
    re.IGNORECASE,
)
_CONFLICT_MARKER_RE = re.compile(r"^(?:<<<<<<< |=======$|>>>>>>> )", re.MULTILINE)
_INFRA_STDERR_SIGNATURES = (
    "no space left on device",
    "address already in use",
    "eaddrinuse",
    "ecc error",
    "cuda error: all cuda-capable devices are busy or unavailable",
    "cuda error: initialization error",
    "connection refused",
    "connection timed out",
    "broken pipe",
    "network is unreachable",
    "host key verification failed",
)

type DeterministicEvalMode = Literal["screen", "full"]
type DeterministicOutcomeKind = Literal[
    "settled",
    "candidate_bounced",
    "candidate_crashed",
    "tamper_detected",
    "infra_fault",
    "cancelled",
]


class DeterministicEvalContract(BaseModel):
    """Parameterized 0-token evaluation command, wave pre-check, and read-only protection contract."""

    model_config = ConfigDict(extra="forbid")

    screen_command: str | None = Field(
        default=None,
        description=(
            "Parameterized shell command template for `evaluation_mode='screen'` (receives "
            "`FRSI_WORKSPACE`, `FRSI_ARTIFACTS_DIR`, `FRSI_REPORT_JSON`, `FRSI_MILESTONES_FILE`, "
            "`FRSI_EXPLORATION_ID`, `FRSI_EVALUATION_MODE`, `FRSI_EXPECTED_EXECUTION_MODE`, "
            "`FRSI_RESIDENT_TOPOLOGY`, `FRSI_TOPOLOGY_KEY`, `FRSI_SESSION_DIR`, `FRSI_SHARED_DIR`, "
            "`FRSI_LEASED_UNITS`, `FRSI_UNIT_COUNT`, and optional `{workspace}` / `{artifacts_dir}` "
            "/ `{report_json}` placeholders). Omit when the task runs single-pass `full` only."
        ),
    )
    full_command: str | None = Field(
        default=None,
        description=(
            "Parameterized shell command template for `evaluation_mode='full'`. Omit when `full` "
            "requires custom multi-step interactive `Experimenter` orchestration."
        ),
    )
    precheck_command: str | None = Field(
        default=None,
        description=(
            "Optional fast (`<0.1s` to a few seconds) off-lease pre-check command executed across "
            "queued wave candidates before occupying evaluation units. May exit `65` (or print "
            "`{'ok': false, 'bounce_reason': '...'}`) to bounce broken builds immediately, or print "
            "`{'ok': true, 'topology_key': '...', 'hot_reload_compatible': true, "
            "'execution_mode': 'hot_reload'}` to guide affinity wave reordering."
        ),
    )
    precheck_timeout_seconds: FiniteFloat = Field(
        default=15.0,
        ge=0.5,
        description="Hard timeout in seconds for off-lease `precheck_command`.",
    )
    readonly_paths: list[str] = Field(
        default_factory=list,
        description=(
            "Evaluator scripts, validation split manifests, and ground-truth reference files or "
            "directories (relative to `<session>/` or absolute) sealed against tampering before "
            "and after every deterministic run."
        ),
    )
    exclusive_service: bool = Field(
        default=False,
        description=(
            "Set `True` when runs contend on or hot-mutate a cross-seat resident daemon or "
            "exclusive multi-host serving cluster (disabling inline `Explorer` fast-screen "
            "pass-through and batching runs via co-leased affinity waves); keep `False` when runs "
            "are self-contained processes eligible for in-process `Explorer` fast-screen "
            "pass-through whenever free units exist and `t_screen <= 60s`."
        ),
    )
    supports_hot_reload: bool = Field(
        default=False,
        description=(
            "Set `True` when the evaluation harness supports live `hot_reload` across candidates "
            "whose AST/topology matches the currently resident service."
        ),
    )
    supports_warm_reuse: bool = Field(
        default=False,
        description=(
            "Set `True` when the evaluation harness keeps a resident warm server/environment alive "
            "for back-to-back `warm_reuse` across candidates sharing the resident topology."
        ),
    )
    declared_screen_seconds: FiniteFloat | None = Field(
        default=None,
        gt=0,
        description=(
            "Expected wall-clock duration in seconds of `screen_command` (`<= 60` enables inline "
            "read-only fast-screen pass-through before empirical `screen` medians accumulate)."
        ),
    )
    declared_full_seconds: FiniteFloat | None = Field(
        default=None,
        gt=0,
        description="Expected wall-clock duration in seconds of `full_command`.",
    )
    screen_timeout_seconds: FiniteFloat = Field(
        default=300.0,
        ge=1.0,
        description="Hard wall-clock timeout in seconds for a `screen` subprocess tree.",
    )
    full_timeout_seconds: FiniteFloat = Field(
        default=7200.0,
        ge=1.0,
        description="Hard wall-clock timeout in seconds for a `full` subprocess tree.",
    )
    stall_timeout_seconds: FiniteFloat | None = Field(
        default=None,
        ge=1.0,
        description=(
            "Optional zero-progress circuit-breaker window in seconds: aborts and cleans up "
            "immediately if neither log output nor `artifacts/` files advance."
        ),
    )
    early_stop_max_regression_pct: FiniteFloat | None = Field(
        default=None,
        gt=0,
        description=(
            "Optional maximum tolerated percentage regression (`> 0`) on completed independent "
            "sub-stage records in `milestone_file` relative to `#0` or direct parents before "
            "early-stopping remaining tail stages."
        ),
    )
    milestone_file: str = Field(
        default=DEFAULT_MILESTONES_RELPATH,
        description=(
            "Relative path under `<item_dir>/` where multi-stage scripts append newline-delimited "
            "JSON milestone measurements or explicit `{'early_stop': true, 'reason': '...'}` lines."
        ),
    )
    cleanup_command: str = Field(
        default="",
        description=(
            "Optional parameterized cleanup command executed on timeout, stall, early-stop abort, "
            "Watchdog kick/invalidation, or terminal session stop (required for remote SSH/cloud units)."
        ),
    )

    @model_validator(mode="after")
    def _validate_commands_and_paths(self) -> Self:
        clean_screen = (self.screen_command or "").strip() or None
        clean_full = (self.full_command or "").strip() or None
        clean_precheck = (self.precheck_command or "").strip() or None
        if clean_screen is None and clean_full is None:
            raise ValueError(
                "Provide at least one non-empty `screen_command` or `full_command` in "
                "`DeterministicEvalContract`."
            )
        clean_milestone = self.milestone_file.strip().replace("\\", "/").lstrip("/")
        if not clean_milestone or ".." in Path(clean_milestone).parts:
            raise ValueError(
                "`milestone_file` must be a non-empty relative path inside `<item_dir>/` without `..`."
            )
        dedup_readonly = list(
            dict.fromkeys(p.strip() for p in self.readonly_paths if str(p).strip())
        )
        object.__setattr__(self, "screen_command", clean_screen)
        object.__setattr__(self, "full_command", clean_full)
        object.__setattr__(self, "precheck_command", clean_precheck)
        object.__setattr__(self, "readonly_paths", dedup_readonly)
        object.__setattr__(self, "milestone_file", clean_milestone)
        object.__setattr__(self, "cleanup_command", self.cleanup_command.strip())
        return self

    def command_for(self, mode: DeterministicEvalMode) -> str | None:
        """Return the configured shell command template for `mode`, or `None` if unconfigured."""
        return self.screen_command if mode == "screen" else self.full_command

    def timeout_for(self, mode: DeterministicEvalMode, *, inline: bool = False) -> float:
        """Return the bounded monotonic wall-clock timeout in seconds for `mode`."""
        configured = (
            float(self.screen_timeout_seconds)
            if mode == "screen"
            else float(self.full_timeout_seconds)
        )
        if inline:
            return min(configured, MAX_INLINE_SCREEN_TIMEOUT_SECONDS)
        return configured


class ReadonlyFileEntry(BaseModel):
    """Cryptographic digest and permission metadata for one protected read-only file."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    path: str
    in_session_shared: bool = False
    size_bytes: int = Field(ge=0)
    sha256: str
    is_executable: bool = False


class ReadonlyIntegrityManifest(BaseModel):
    """Sealed read-only baseline snapshot across all protected evaluator scripts and truth splits."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    declared_roots: list[str] = Field(default_factory=list)
    locked_shared_dirs: list[str] = Field(default_factory=list)
    entries: list[ReadonlyFileEntry] = Field(default_factory=list)


@dataclass(frozen=True, slots=True)
class CandidatePrecheckOutcome:
    """Result of `<0.1s` off-lease candidate pre-check and topology/hot-reload classification."""

    ok: bool
    topology_key: str = "default"
    hot_reload_compatible: bool = False
    warm_reuse_compatible: bool = False
    explicit_execution_mode: ExecutionMode | None = None
    bounce_reason: str = ""


@dataclass(frozen=True, slots=True)
class WaveCandidateDescriptor:
    """Pre-checked candidate metadata consumed by `order_wave_candidates_by_affinity`."""

    exploration_id: str
    priority_tier: int
    estimated_seconds: int
    topology_key: str = "default"
    hot_reload_compatible: bool = False
    warm_reuse_compatible: bool = False
    explicit_execution_mode: ExecutionMode | None = None
    affinity_bypasses: int = 0
    arrival_order: int = 0


@dataclass(frozen=True, slots=True)
class PlannedWaveRun:
    """One scheduled candidate slot in an affinity-ordered co-leased evaluation wave."""

    exploration_id: str
    planned_execution_mode: ExecutionMode
    topology_key: str
    bypassed_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class DeterministicEvalResult:
    """Outcome returned by `execute_deterministic_evaluation` to `ExperimentLeaseTable`."""

    kind: DeterministicOutcomeKind
    executed_command: str
    reason: str = ""
    exit_code: int | None = None
    wall_seconds: float = 0.0
    early_stopped: bool = False
    cleanup_ok: bool = True
    cleanup_detail: str = ""
    log_path: Path | None = None
    settled_topology_key: str = ""


# ------------------------------------------------------------------
# Read-only wave affinity ordering, AST diffing, and command rendering
# ------------------------------------------------------------------


def order_wave_candidates_by_affinity(
    candidates: Sequence[WaveCandidateDescriptor],
    *,
    resident_topology: str | None = None,
    max_affinity_bypasses: int = MAX_AFFINITY_BYPASS_COUNT,
) -> list[PlannedWaveRun]:
    """Order a co-leased candidate batch to minimize cold restarts while preventing starvation.

    Purpose:
        Compute the minimum-startup-cost execution sequence across a co-leased batch:
          1. Baseline `#0` (`priority_tier == 0`) always leads first.
          2. Candidates matching `resident_topology` that can run via `hot_reload` or `warm_reuse`
             jump ahead of cold restarts so already-warm GPU/cluster services are fully amortized.
          3. Remaining `cold_start` candidates cluster by `topology_key` (led by the cluster with
             any starvation-capped candidate `affinity_bypasses >= max_affinity_bypasses`, then
             highest priority tier, largest warm-reusable cluster size, and shortest duration).
             Once a cluster's lead candidate pays the single `cold_start` to bring up its
             `topology_key`, compatible siblings in that same cluster automatically upgrade to
             `hot_reload` or `warm_reuse` back-to-back with zero gap.
    Caller:
        `ExperimentLeaseTable` on initial wave batch admission and dynamic mid-wave candidate arrival.
    Output and side effects:
        Pure `list[PlannedWaveRun]` carrying each node's `planned_execution_mode`, `topology_key`,
        and `bypassed_ids` (earlier arrivals jumped over by warm-affinity reordering).
    Failure invariants:
        Preserves every input candidate exactly once (`len(output) == len(candidates)`).
    """
    if not candidates:
        return []

    remaining: list[WaveCandidateDescriptor] = list(candidates)
    planned: list[PlannedWaveRun] = []
    cur_topology: str | None = (resident_topology or "").strip() or None
    bypass_cap = max(1, int(max_affinity_bypasses))

    def _reuse_mode_on_current_topology(cand: WaveCandidateDescriptor) -> ExecutionMode | None:
        if cur_topology is None or cand.topology_key != cur_topology:
            return None
        if cand.explicit_execution_mode == "cold_start":
            return None
        if cand.explicit_execution_mode in ("hot_reload", "warm_reuse"):
            return cand.explicit_execution_mode
        if cand.hot_reload_compatible:
            return "hot_reload"
        if cand.warm_reuse_compatible:
            return "warm_reuse"
        return None

    def _emit(chosen: WaveCandidateDescriptor, mode: ExecutionMode, *, jumped_by_affinity: bool) -> None:
        nonlocal cur_topology
        remaining.remove(chosen)
        bypassed = (
            tuple(
                other.exploration_id
                for other in remaining
                if other.exploration_id != BASELINE_ID
                and other.arrival_order < chosen.arrival_order
            )
            if jumped_by_affinity
            else ()
        )
        planned.append(
            PlannedWaveRun(
                exploration_id=chosen.exploration_id,
                planned_execution_mode=mode,
                topology_key=chosen.topology_key,
                bypassed_ids=bypassed,
            )
        )
        cur_topology = chosen.topology_key

    # Stage 1: Baseline `#0` always leads before derived candidates.
    baselines = [
        c for c in remaining if c.exploration_id == BASELINE_ID or c.priority_tier == 0
    ]
    for base_cand in sorted(baselines, key=lambda c: c.arrival_order):
        _emit(base_cand, base_cand.explicit_execution_mode or "cold_start", jumped_by_affinity=False)

    # Stage 2: Sweep resident warm/hot matches, then boot the best next topology cluster and repeat.
    while remaining:
        starved = [c for c in remaining if c.affinity_bypasses >= bypass_cap]
        if starved:
            lead_starved = min(
                starved,
                key=lambda c: (c.priority_tier, c.arrival_order, c.estimated_seconds),
            )
            reuse_mode = _reuse_mode_on_current_topology(lead_starved)
            _emit(
                lead_starved,
                reuse_mode or lead_starved.explicit_execution_mode or "cold_start",
                jumped_by_affinity=False,
            )
            continue

        warm_matches: list[tuple[ExecutionMode, WaveCandidateDescriptor]] = []
        for cand in remaining:
            if (rmode := _reuse_mode_on_current_topology(cand)) is not None:
                warm_matches.append((rmode, cand))
        if warm_matches:
            warm_matches.sort(
                key=lambda pair: (
                    0 if pair[0] == "hot_reload" else 1,
                    pair[1].priority_tier,
                    pair[1].estimated_seconds,
                    pair[1].arrival_order,
                )
            )
            chosen_mode, chosen_cand = warm_matches[0]
            earliest_waiting = min(c.arrival_order for c in remaining)
            _emit(
                chosen_cand,
                chosen_mode,
                jumped_by_affinity=(chosen_cand.arrival_order > earliest_waiting),
            )
            continue

        clusters: dict[str, list[WaveCandidateDescriptor]] = {}
        for cand in remaining:
            clusters.setdefault(cand.topology_key, []).append(cand)

        best_topo = min(
            clusters,
            key=lambda tkey: (
                min(c.priority_tier for c in clusters[tkey]),
                -sum(
                    1
                    for c in clusters[tkey]
                    if c.hot_reload_compatible
                    or c.warm_reuse_compatible
                    or c.explicit_execution_mode in ("hot_reload", "warm_reuse")
                ),
                min(c.estimated_seconds for c in clusters[tkey]),
                min(c.arrival_order for c in clusters[tkey]),
            ),
        )
        cluster_members = clusters[best_topo]
        cluster_lead = min(
            cluster_members,
            key=lambda c: (
                c.priority_tier,
                0 if c.explicit_execution_mode == "cold_start" else 1,
                c.estimated_seconds,
                c.arrival_order,
            ),
        )
        lead_mode: ExecutionMode = (
            cluster_lead.explicit_execution_mode
            if cluster_lead.explicit_execution_mode is not None and cur_topology == best_topo
            else "cold_start"
        )
        earliest_waiting = min(c.arrival_order for c in remaining)
        _emit(
            cluster_lead,
            lead_mode,
            jumped_by_affinity=(cluster_lead.arrival_order > earliest_waiting),
        )

    return planned


def inspect_workspace_ast_and_topology(
    workspace_path: Path | None,
    *,
    parent_workspace_path: Path | None = None,
    experiment_spec: str | None = None,
    supports_hot_reload: bool = False,
    supports_warm_reuse: bool = False,
) -> CandidatePrecheckOutcome:
    """Run `<0.1s` Python AST syntax/conflict pre-check and classify topology & hot-reload compatibility.

    Purpose:
        Catch unresolved Git conflict markers or Python `SyntaxError` edits before occupying
        shared evaluation hardware, while computing a deterministic `topology_key` and whether
        edits preserve module/class state layout for live `hot_reload` or `warm_reuse`.
    Caller:
        `run_candidate_wave_precheck` via `asyncio.to_thread`.
    Output and side effects:
        Pure `CandidatePrecheckOutcome`; zero disk mutations.
    Failure invariants:
        Skips unreadable or >2 MiB binary files safely without raising unhandled exceptions.
    """
    spec_topology = _extract_spec_topology_key(experiment_spec)
    if workspace_path is None or not workspace_path.is_dir():
        return CandidatePrecheckOutcome(
            ok=True,
            topology_key=spec_topology,
            hot_reload_compatible=False,
            warm_reuse_compatible=supports_warm_reuse,
        )

    ws_root = workspace_path.resolve()
    parent_root = (
        parent_workspace_path.resolve()
        if parent_workspace_path is not None and parent_workspace_path.is_dir()
        else None
    )

    structural_hasher = hashlib.sha256()
    has_structural_config_diff = False
    has_class_layout_diff = False
    modified_py_count = 0

    for dirpath_str, dirnames, filenames in os.walk(ws_root, topdown=True, followlinks=False):
        dirnames[:] = [
            d
            for d in sorted(dirnames)
            if d not in _IGNORED_WORKSPACE_DIRS and not d.startswith(".")
        ]
        cur_dir = Path(dirpath_str)
        for fname in sorted(filenames):
            if fname.startswith("."):
                continue
            cand_file = cur_dir / fname
            if cand_file.is_symlink():
                continue
            try:
                cand_st = cand_file.stat()
            except OSError:
                continue
            if not stat.S_ISREG(cand_st.st_mode) or cand_st.st_size > _MAX_AST_DIFF_FILE_BYTES:
                continue

            rel = cand_file.relative_to(ws_root)
            parent_file = (parent_root / rel) if parent_root is not None else None
            is_changed = True
            parent_bytes: bytes | None = None
            cand_bytes: bytes | None = None

            if parent_file is not None and parent_file.is_file() and not parent_file.is_symlink():
                try:
                    parent_st = parent_file.stat()
                    if parent_st.st_size == cand_st.st_size:
                        cand_bytes = cand_file.read_bytes()
                        parent_bytes = parent_file.read_bytes()
                        if cand_bytes == parent_bytes:
                            is_changed = False
                except OSError:
                    pass

            if not is_changed:
                continue

            if cand_bytes is None:
                try:
                    cand_bytes = cand_file.read_bytes()
                except OSError:
                    continue

            suffix = cand_file.suffix.lower()
            if suffix == ".py":
                modified_py_count += 1
                try:
                    src_text = cand_bytes.decode("utf-8")
                except UnicodeDecodeError as enc_err:
                    return CandidatePrecheckOutcome(
                        ok=False,
                        bounce_reason=f"Invalid UTF-8 in modified Python file `{rel.as_posix()}`: {enc_err}",
                    )
                if _CONFLICT_MARKER_RE.search(src_text):
                    return CandidatePrecheckOutcome(
                        ok=False,
                        bounce_reason=f"Unresolved merge conflict marker in `{rel.as_posix()}`.",
                    )
                try:
                    cand_tree = ast.parse(src_text, filename=rel.as_posix())
                except SyntaxError as syn_err:
                    return CandidatePrecheckOutcome(
                        ok=False,
                        bounce_reason=(
                            f"Python SyntaxError in `{rel.as_posix()}` line {syn_err.lineno}: "
                            f"{syn_err.msg}"
                        ),
                    )
                if fname in _STRUCTURAL_BUILD_FILENAMES:
                    has_structural_config_diff = True
                    structural_hasher.update(rel.as_posix().encode("utf-8"))
                    structural_hasher.update(hashlib.sha256(cand_bytes).digest())
                elif parent_file is not None:
                    if parent_bytes is None and parent_file.is_file():
                        with suppress(OSError):
                            parent_bytes = parent_file.read_bytes()
                    if parent_bytes is None:
                        # Brand-new Python module added; safe for warm_reuse, check hot_reload carefully.
                        pass
                    else:
                        with suppress(UnicodeDecodeError, SyntaxError):
                            parent_tree = ast.parse(parent_bytes.decode("utf-8"))
                            if _extract_module_class_layout_signature(
                                cand_tree
                            ) != _extract_module_class_layout_signature(parent_tree):
                                has_class_layout_diff = True
            elif suffix in _STRUCTURAL_CONFIG_SUFFIXES or fname in _STRUCTURAL_BUILD_FILENAMES:
                with suppress(UnicodeDecodeError):
                    if _CONFLICT_MARKER_RE.search(cand_bytes.decode("utf-8")):
                        return CandidatePrecheckOutcome(
                            ok=False,
                            bounce_reason=f"Unresolved merge conflict marker in `{rel.as_posix()}`.",
                        )
                has_structural_config_diff = True
                structural_hasher.update(rel.as_posix().encode("utf-8"))
                structural_hasher.update(hashlib.sha256(cand_bytes).digest())

    if has_structural_config_diff:
        topo_key = f"{spec_topology}:cfg-{structural_hasher.hexdigest()[:10]}"
    else:
        topo_key = spec_topology

    can_hot_reload = bool(
        supports_hot_reload
        and not has_structural_config_diff
        and not has_class_layout_diff
        and modified_py_count >= 0
    )
    can_warm_reuse = bool(
        supports_warm_reuse and not has_structural_config_diff and not has_class_layout_diff
    )
    return CandidatePrecheckOutcome(
        ok=True,
        topology_key=topo_key,
        hot_reload_compatible=can_hot_reload,
        warm_reuse_compatible=can_warm_reuse,
    )


async def run_candidate_wave_precheck(
    *,
    contract: DeterministicEvalContract,
    session_directory: Path,
    shared_directory: Path,
    item_directory: Path,
    workspace_path: Path | None,
    parent_workspace_path: Path | None,
    exploration_id: str,
    evaluation_mode: DeterministicEvalMode,
    experiment_spec: str | None,
    resident_topology: str | None,
) -> CandidatePrecheckOutcome:
    """Execute `<0.1s` built-in AST/topology pre-check plus optional `contract.precheck_command` off-lease."""
    if exploration_id == BASELINE_ID:
        return CandidatePrecheckOutcome(
            ok=True,
            topology_key=_extract_spec_topology_key(experiment_spec),
            hot_reload_compatible=False,
            warm_reuse_compatible=contract.supports_warm_reuse,
            explicit_execution_mode="cold_start",
        )

    ast_outcome = await asyncio.to_thread(
        inspect_workspace_ast_and_topology,
        workspace_path,
        parent_workspace_path=parent_workspace_path,
        experiment_spec=experiment_spec,
        supports_hot_reload=contract.supports_hot_reload,
        supports_warm_reuse=contract.supports_warm_reuse,
    )
    if not ast_outcome.ok or not contract.precheck_command:
        return ast_outcome

    artifacts_dir = (item_directory / "artifacts").resolve()
    report_json = (item_directory / EXPERIMENT_REPORT_FILENAME).resolve()
    milestones_file = (item_directory / contract.milestone_file).resolve()
    rendered_cmd, env = render_deterministic_command(
        contract.precheck_command,
        session_directory=session_directory,
        shared_directory=shared_directory,
        item_directory=item_directory,
        artifacts_directory=artifacts_dir,
        report_json_path=report_json,
        milestones_path=milestones_file,
        workspace_path=workspace_path,
        parent_workspace_path=parent_workspace_path,
        exploration_id=exploration_id,
        evaluation_mode=evaluation_mode,
        leased_units=(),
        resident_topology=resident_topology,
        topology_key=ast_outcome.topology_key,
    )

    proc: asyncio.subprocess.Process | None = None
    try:
        proc = await asyncio.create_subprocess_shell(
            rendered_cmd,
            cwd=str(session_directory.resolve()),
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            env=env,
            start_new_session=(sys.platform != "win32"),
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )
        try:
            async with asyncio.timeout(float(contract.precheck_timeout_seconds)):
                raw_out, _ = await proc.communicate()
        except TimeoutError:
            await terminate_process_tree(proc, timeout=0.5)
            return ast_outcome
    except OSError:
        return ast_outcome

    out_text = raw_out.decode("utf-8", errors="replace").strip()
    parsed_json: dict[str, object] | None = None
    for line in reversed(out_text.splitlines()):
        cand_line = line.strip()
        if cand_line.startswith("{") and cand_line.endswith("}"):
            with suppress(ValueError):
                obj = json.loads(cand_line)
                if isinstance(obj, dict):
                    parsed_json = obj
                    break

    if parsed_json is not None:
        bounce_msg = str(parsed_json.get("bounce_reason") or "").strip()
        if parsed_json.get("ok") is False or bounce_msg:
            return CandidatePrecheckOutcome(
                ok=False,
                bounce_reason=bounce_msg or "Rejected by precheck_command.",
            )
        topo = str(parsed_json.get("topology_key") or "").strip() or ast_outcome.topology_key
        raw_mode = parsed_json.get("execution_mode")
        explicit_mode: ExecutionMode | None = (
            raw_mode if raw_mode in ("hot_reload", "warm_reuse", "cold_start") else None
        )
        hot_ok = (
            bool(parsed_json["hot_reload_compatible"])
            if "hot_reload_compatible" in parsed_json
            else (explicit_mode == "hot_reload" or ast_outcome.hot_reload_compatible)
        )
        warm_ok = (
            bool(parsed_json["warm_reuse_compatible"])
            if "warm_reuse_compatible" in parsed_json
            else (explicit_mode in ("hot_reload", "warm_reuse") or ast_outcome.warm_reuse_compatible)
        )
        return CandidatePrecheckOutcome(
            ok=True,
            topology_key=topo,
            hot_reload_compatible=hot_ok,
            warm_reuse_compatible=warm_ok,
            explicit_execution_mode=explicit_mode,
        )

    if proc.returncode == CANDIDATE_BOUNCE_EXIT_CODE or (
        proc.returncode is not None and proc.returncode != 0
    ):
        tail = " | ".join(ln.strip() for ln in out_text.splitlines() if ln.strip())[-360:]
        return CandidatePrecheckOutcome(
            ok=False,
            bounce_reason=tail or f"Pre-check failed with exit code {proc.returncode}.",
        )

    return ast_outcome


def render_deterministic_command(
    template: str,
    *,
    session_directory: Path,
    shared_directory: Path,
    item_directory: Path,
    artifacts_directory: Path,
    report_json_path: Path,
    milestones_path: Path,
    workspace_path: Path | None,
    exploration_id: str,
    evaluation_mode: DeterministicEvalMode,
    leased_units: Sequence[str],
    parent_workspace_path: Path | None = None,
    resident_topology: str | None = None,
    expected_execution_mode: ExecutionMode | None = None,
    topology_key: str = "default",
) -> tuple[str, dict[str, str]]:
    """Substitute known placeholders safely and build the isolated `FRSI_*` environment mapping.

    Purpose:
        Format `template` with shell-escaped `{workspace}` / `{artifacts_dir}` / `{report_json}`
        tokens without breaking literal JSON or `awk` braces, paired with `FRSI_*` env vars.
    Caller:
        `execute_deterministic_evaluation`, `run_candidate_wave_precheck`, and cleanup dispatch.
    Output and side effects:
        Pure `(rendered_command, env_dict)` tuple; zero filesystem or process mutations.
    Failure invariants:
        Unknown `{...}` tokens are preserved verbatim so inline shell/Python/JSON snippets never
        raise `KeyError`.
    """
    session_str = str(session_directory.resolve())
    shared_str = str(shared_directory.resolve())
    item_str = str(item_directory.resolve())
    artifacts_str = str(artifacts_directory.resolve())
    report_str = str(report_json_path.resolve())
    milestones_str = str(milestones_path.resolve())
    workspace_str = str(workspace_path.resolve()) if workspace_path is not None else ""
    parent_ws_str = (
        str(parent_workspace_path.resolve()) if parent_workspace_path is not None else ""
    )
    resident_topo_str = (resident_topology or "").strip()
    expected_mode_str = expected_execution_mode or "cold_start"
    clean_topo_key = topology_key.strip() or "default"
    units_csv = ",".join(str(u).strip() for u in leased_units if str(u).strip())
    unit_count_str = str(max(1, len(leased_units))) if leased_units else "0"

    values: dict[str, str] = {
        "workspace": workspace_str,
        "parent_workspace": parent_ws_str,
        "resident_topology": resident_topo_str,
        "expected_execution_mode": expected_mode_str,
        "topology_key": clean_topo_key,
        "artifacts_dir": artifacts_str,
        "report_json": report_str,
        "milestones_file": milestones_str,
        "item_dir": item_str,
        "exploration_id": exploration_id,
        "evaluation_mode": evaluation_mode,
        "session_dir": session_str,
        "shared_dir": shared_str,
        "units": units_csv,
        "unit_count": unit_count_str,
    }

    def _quote(val: str) -> str:
        if sys.platform == "win32":
            return subprocess.list2cmdline([val])
        return shlex.quote(val)

    def _replace_match(match: re.Match[str]) -> str:
        key = match.group(1)
        start, end = match.span()
        already_quoted = (
            start > 0
            and end < len(template)
            and template[start - 1] in ("'", '"')
            and template[end] == template[start - 1]
        )
        raw_val = values[key]
        return raw_val if already_quoted else _quote(raw_val)

    rendered = _PLACEHOLDER_TOKEN_RE.sub(_replace_match, template)
    env = {
        **os.environ,
        "PYTHONUTF8": "1",
        "ARTIFACTS_DIR": artifacts_str,
        "FRSI_SESSION_DIR": session_str,
        "FRSI_SHARED_DIR": shared_str,
        "FRSI_ITEM_DIR": item_str,
        "FRSI_ARTIFACTS_DIR": artifacts_str,
        "FRSI_REPORT_JSON": report_str,
        "FRSI_MILESTONES_FILE": milestones_str,
        "FRSI_WORKSPACE": workspace_str,
        "FRSI_PARENT_WORKSPACE": parent_ws_str,
        "FRSI_RESIDENT_TOPOLOGY": resident_topo_str,
        "FRSI_EXPECTED_EXECUTION_MODE": expected_mode_str,
        "FRSI_TOPOLOGY_KEY": clean_topo_key,
        "FRSI_EXPLORATION_ID": exploration_id,
        "FRSI_EVALUATION_MODE": evaluation_mode,
        "FRSI_LEASED_UNITS": units_csv,
        "FRSI_UNIT_COUNT": unit_count_str,
    }
    return rendered, env


def collect_contract_readonly_roots(
    session_directory: Path,
    contract: DeterministicEvalContract,
) -> list[Path]:
    """Resolve explicit `contract.readonly_paths` plus referenced `<session>/shared/` scripts.

    Purpose:
        Determine the canonical set of files and directories protected against mutation during
        deterministic evaluations.
    Caller:
        `seal_readonly_integrity_manifest` when `Experimenter` registers or refreshes a contract.
    Output and side effects:
        Returns deduplicated resolved `Path` objects; raises `ValueError` if any explicitly
        declared `readonly_paths` entry does not exist on disk.
    Failure invariants:
        Zero disk writes; rejects symlink escapes out of `<session>/shared/`.
    """
    session_root = session_directory.resolve()
    shared_root = (session_root / "shared").resolve()
    resolved_roots: list[Path] = []
    seen: set[Path] = set()

    def _add_candidate(raw_path: Path, *, explicit: bool) -> None:
        if raw_path.is_symlink():
            target = raw_path.resolve()
            if raw_path.parent.resolve().is_relative_to(
                shared_root
            ) and not target.is_relative_to(session_root):
                raise ValueError(
                    f"Read-only path `{raw_path}` is a symlink escaping session root `{session_root}`."
                )
        if not raw_path.exists():
            if explicit:
                raise ValueError(f"Declared `readonly_paths` entry does not exist: `{raw_path}`.")
            return
        canonical = raw_path.resolve()
        if canonical == shared_root or (
            canonical.parent == shared_root and canonical.name in _EXCLUDED_SHARED_STIGMERGY_NAMES
        ):
            if canonical == shared_root:
                for child in sorted(shared_root.iterdir()):
                    if _is_excluded_shared_entry(child, shared_root):
                        continue
                    _add_candidate(child, explicit=False)
            return
        if canonical.is_relative_to(shared_root) and _is_excluded_shared_entry(
            canonical, shared_root
        ):
            return
        if canonical not in seen:
            seen.add(canonical)
            resolved_roots.append(canonical)

    for raw_entry in contract.readonly_paths:
        p = Path(raw_entry).expanduser()
        candidate = p if p.is_absolute() else (session_root / p)
        _add_candidate(candidate, explicit=True)

    for cmd in (contract.screen_command, contract.full_command, contract.precheck_command):
        if not cmd:
            continue
        for match in _SHARED_SCRIPT_REF_RE.finditer(cmd):
            rel = match.group(1).strip().rstrip("'\";,)")
            if not rel or ".." in Path(rel).parts:
                continue
            _add_candidate(shared_root / rel, explicit=False)
        with suppress(ValueError):
            for token in shlex.split(cmd, posix=(sys.platform != "win32")):
                cleaned_tok = token.strip().strip("'\"")
                if not cleaned_tok:
                    continue
                tok_path = Path(cleaned_tok)
                if tok_path.is_absolute():
                    with suppress(OSError):
                        if tok_path.resolve().is_relative_to(shared_root):
                            _add_candidate(tok_path, explicit=False)

    return resolved_roots


def verify_readonly_integrity_manifest(
    session_directory: Path,
    manifest: ReadonlyIntegrityManifest | None,
    *,
    check_shared_mode_bits: bool = True,
) -> str | None:
    """Verify 100% SHA-256, file-set, symlink, and read-only permission parity against `manifest`.

    Purpose:
        Detect pre-run, mid-run, or post-run tampering of protected evaluation scripts, split
        definitions, or reference ground-truth files.
    Caller:
        `execute_deterministic_evaluation` (both before and after subprocess execution) and
        `ExperimentLeaseTable`.
    Output and side effects:
        Returns `None` when every entry and directory listing matches `manifest`; returns a plain
        diagnostic reason string on the first detected discrepancy.
    Failure invariants:
        Read-only inspection; never mutates candidate workspaces or scores.
    """
    if manifest is None:
        return None
    session_root = session_directory.resolve()
    shared_root = (session_root / "shared").resolve()
    expected_by_path = {entry.path: entry for entry in manifest.entries}

    for entry in manifest.entries:
        path = Path(entry.path)
        try:
            st = os.lstat(path)
        except OSError:
            return f"Protected read-only file is missing on disk: `{entry.path}`."
        if stat.S_ISLNK(st.st_mode):
            return f"Protected read-only file was replaced by a symlink: `{entry.path}`."
        if not stat.S_ISREG(st.st_mode):
            return f"Protected read-only path is no longer a regular file: `{entry.path}`."
        if (
            check_shared_mode_bits
            and os.name != "nt"
            and entry.in_session_shared
            and (st.st_mode & 0o222) != 0
        ):
            return (
                f"Protected `shared/` file had write permissions re-enabled "
                f"(mode `{oct(st.st_mode & 0o777)}`): `{entry.path}`."
            )
        if st.st_size != entry.size_bytes:
            return (
                f"Protected read-only file size changed ({entry.size_bytes} -> {st.st_size} bytes): "
                f"`{entry.path}`."
            )
        actual_digest = _compute_file_digest(
            path,
            size_bytes=st.st_size,
            mtime_ns=st.st_mtime_ns,
            full_hash=entry.in_session_shared or not entry.sha256.startswith("chunked:"),
        )
        if actual_digest != entry.sha256:
            return f"Protected read-only file content SHA-256 mismatch: `{entry.path}`."

    for raw_root in manifest.declared_roots:
        root_path = Path(raw_root)
        if not root_path.exists():
            return f"Protected read-only root is missing on disk: `{raw_root}`."
        if root_path.is_symlink():
            return f"Protected read-only root was replaced by a symlink: `{raw_root}`."
        if root_path.is_dir():
            if (
                check_shared_mode_bits
                and os.name != "nt"
                and root_path != shared_root
                and root_path.is_relative_to(shared_root)
            ):
                with suppress(OSError):
                    dir_mode = os.lstat(root_path).st_mode
                    if (dir_mode & 0o222) != 0:
                        return (
                            f"Protected `shared/` directory had write permissions re-enabled "
                            f"(mode `{oct(dir_mode & 0o777)}`): `{root_path}`."
                        )
            try:
                current_files = _walk_protected_files(
                    root_path,
                    session_root=session_root,
                    shared_root=shared_root,
                )
            except ValueError as walk_err:
                return str(walk_err)
            for discovered_file in current_files:
                if str(discovered_file) not in expected_by_path:
                    return (
                        f"Unexpected unsealed file added inside protected read-only directory "
                        f"`{root_path}`: `{discovered_file}`."
                    )

    return None


# ------------------------------------------------------------------
# Read-only sealing, permission locking, and 0-token subprocess execution
# ------------------------------------------------------------------


def seal_readonly_integrity_manifest(
    session_directory: Path,
    contract: DeterministicEvalContract,
) -> ReadonlyIntegrityManifest:
    """Hash all protected read-only files and lock `<session>/shared/` entries to read-only modes.

    Purpose:
        Establish the authoritative `Experimenter`-sealed baseline manifest and OS-level read-only
        mode bits (`0o444` / `0o555`) for `<session>/shared/` evaluation assets.
    Caller:
        `DeterministicWaveRunner.register_contract` (via `asyncio.to_thread`).
    Output and side effects:
        Returns `ReadonlyIntegrityManifest` and strips write bits on protected files/subdirectories
        inside `<session>/shared/` (never altering permissions outside `<session>/shared/`).
    Failure invariants:
        If any declared path is missing or contains an escaping symlink, raises `ValueError`
        before latching the contract.
    """
    session_root = session_directory.resolve()
    shared_root = (session_root / "shared").resolve()
    roots = collect_contract_readonly_roots(session_root, contract)

    files_to_seal: list[Path] = []
    seen_files: set[Path] = set()
    locked_shared_dirs: list[Path] = []
    seen_dirs: set[Path] = set()

    for root in roots:
        if root.is_file():
            if root not in seen_files:
                seen_files.add(root)
                files_to_seal.append(root)
            continue
        if root.is_dir():
            for file_path in _walk_protected_files(
                root,
                session_root=session_root,
                shared_root=shared_root,
            ):
                if file_path not in seen_files:
                    seen_files.add(file_path)
                    files_to_seal.append(file_path)
            if root.is_relative_to(shared_root):
                for dirpath_str, _, _ in os.walk(root, topdown=False, followlinks=False):
                    dpath = Path(dirpath_str).resolve()
                    if (
                        dpath != shared_root
                        and dpath.is_relative_to(shared_root)
                        and not _is_excluded_shared_entry(dpath, shared_root)
                        and dpath not in seen_dirs
                    ):
                        seen_dirs.add(dpath)
                        locked_shared_dirs.append(dpath)

    entries: list[ReadonlyFileEntry] = []
    for file_path in sorted(files_to_seal, key=str):
        st = os.lstat(file_path)
        in_shared = file_path.is_relative_to(shared_root)
        is_exec = bool(st.st_mode & 0o111)
        full_hash = in_shared or st.st_size <= _LARGE_EXTERNAL_FILE_BYTES
        digest = _compute_file_digest(
            file_path,
            size_bytes=st.st_size,
            mtime_ns=st.st_mtime_ns,
            full_hash=full_hash,
        )
        entries.append(
            ReadonlyFileEntry(
                path=str(file_path),
                in_session_shared=in_shared,
                size_bytes=st.st_size,
                sha256=digest,
                is_executable=is_exec,
            )
        )

    manifest = ReadonlyIntegrityManifest(
        declared_roots=[str(r) for r in roots],
        locked_shared_dirs=[str(d) for d in locked_shared_dirs],
        entries=entries,
    )
    relock_shared_readonly_paths(session_root, manifest)
    return manifest


def relock_shared_readonly_paths(
    session_directory: Path,
    manifest: ReadonlyIntegrityManifest | None,
) -> None:
    """Apply read-only OS permission bits (`0o444` / `0o555`) to `<session>/shared/` entries."""
    if manifest is None:
        return
    shared_root = (session_directory.resolve() / "shared").resolve()
    for entry in manifest.entries:
        if not entry.in_session_shared:
            continue
        fpath = Path(entry.path)
        if not fpath.is_symlink() and fpath.is_file() and fpath.resolve().is_relative_to(shared_root):
            target_mode = 0o555 if entry.is_executable else 0o444
            with suppress(OSError):
                os.chmod(fpath, target_mode)
    for raw_dir in sorted(manifest.locked_shared_dirs, key=len, reverse=True):
        dpath = Path(raw_dir)
        if (
            not dpath.is_symlink()
            and dpath.is_dir()
            and dpath.resolve() != shared_root
            and dpath.resolve().is_relative_to(shared_root)
        ):
            with suppress(OSError):
                os.chmod(dpath, 0o555)


def unlock_shared_readonly_paths(
    session_directory: Path,
    manifest: ReadonlyIntegrityManifest | None,
) -> None:
    """Restore owner write bits on `<session>/shared/` entries for authorized `Experimenter` updates."""
    if manifest is None:
        return
    shared_root = (session_directory.resolve() / "shared").resolve()
    for raw_dir in sorted(manifest.locked_shared_dirs, key=len):
        dpath = Path(raw_dir)
        if (
            not dpath.is_symlink()
            and dpath.is_dir()
            and dpath.resolve() != shared_root
            and dpath.resolve().is_relative_to(shared_root)
        ):
            with suppress(OSError):
                os.chmod(dpath, 0o700)
    for entry in manifest.entries:
        if not entry.in_session_shared:
            continue
        fpath = Path(entry.path)
        if not fpath.is_symlink() and fpath.is_file() and fpath.resolve().is_relative_to(shared_root):
            target_mode = 0o700 if entry.is_executable else 0o600
            with suppress(OSError):
                os.chmod(fpath, target_mode)


async def execute_deterministic_evaluation(
    *,
    contract: DeterministicEvalContract,
    manifest: ReadonlyIntegrityManifest | None,
    session_directory: Path,
    shared_directory: Path,
    runtime_directory: Path,
    item_directory: Path,
    workspace_path: Path | None,
    parent_workspace_path: Path | None = None,
    exploration_id: str,
    evaluation_mode: DeterministicEvalMode,
    leased_units: Sequence[str],
    planned_execution_mode: ExecutionMode = "cold_start",
    resident_topology: str | None = None,
    topology_key: str = "default",
    target_metrics: Sequence[MetricTarget] = (),
    ancestor_baselines: Mapping[tuple[str, str, str], tuple[ParentMetricValue, ...]] | None = None,
    inline: bool = False,
    check_shared_mode_bits: bool = True,
    on_pid_started: Callable[[int], None] | None = None,
    should_abort: Callable[[], bool] | None = None,
    preserve_process_on_cancel: Callable[[], bool] | None = None,
    run_cleanup_fn: Callable[[str, str], Awaitable[tuple[bool, str]]] | None = None,
) -> DeterministicEvalResult:
    """Execute one parameterized evaluation at 0 LLM tokens with read-only tamper guards and early-stop.

    Purpose:
        Run `contract.command_for(evaluation_mode)` in an isolated process group, streaming output
        to `artifacts/deterministic_eval.log`, policing read-only integrity before & after,
        enforcing timeout/stall/progressive-milestone early-stop rules, and preparing a validated
        `experiment_report.json` on disk.
    Caller:
        `ExperimentLeaseTable` for both affinity-ordered background wave evaluations and inline
        `Explorer` `evaluation_mode="screen"` fast-screen pass-through.
    Output and side effects:
        Writes raw logs under `<item_directory>/artifacts/`, normalizes `<item_directory>/experiment_report.json`
        on completion, removes per-run temporary scratch directory, and returns `DeterministicEvalResult`.
    Failure invariants:
        - Pre- or post-run `ReadonlyIntegrityManifest` mismatch immediately deletes any untrusted
          `experiment_report.json`, re-locks `shared/`, and returns `kind='tamper_detected'`.
        - Timeouts, stalls, early-stops, and cancellations reap the full subprocess tree and invoke
          `run_cleanup_fn` unless `preserve_process_on_cancel()` explicitly preserves a live
          detached background run across a non-terminal session pause.

    Execution flow:
        verify_readonly_integrity (pre) --> stage isolated TMPDIR & clean report/milestone files
            --> spawn process group (`stdout/stderr -> artifacts/deterministic_eval.log`)
            --> 0-token monitor loop (0.5s tick: abort | deadline | stall | `milestones.jsonl` early-stop)
                +-- [early-stop / timeout / stall] --> terminate_process_tree + run_cleanup_fn
            --> verify_readonly_integrity (post)
                +-- [tampered] --> purge report_json, relock `shared/`, return `tamper_detected`
            --> classify bounce / enrich `experiment_report.json` / classify crash vs `infra_fault`
    """
    command_template = contract.command_for(evaluation_mode)
    if not command_template:
        return DeterministicEvalResult(
            kind="infra_fault",
            executed_command="",
            reason=f"No `{evaluation_mode}` command configured in `DeterministicEvalContract`.",
        )

    pre_tamper = await asyncio.to_thread(
        verify_readonly_integrity_manifest,
        session_directory,
        manifest,
        check_shared_mode_bits=check_shared_mode_bits,
    )
    if pre_tamper is not None:
        await asyncio.to_thread(relock_shared_readonly_paths, session_directory, manifest)
        return DeterministicEvalResult(
            kind="tamper_detected",
            executed_command=command_template,
            reason=f"Pre-evaluation read-only integrity violation: {pre_tamper}",
        )

    artifacts_dir = (item_directory / "artifacts").resolve()
    report_json_path = (item_directory / EXPERIMENT_REPORT_FILENAME).resolve()
    milestones_path = (item_directory / contract.milestone_file).resolve()
    log_path = (item_directory / DETERMINISTIC_EVAL_LOG_RELPATH).resolve()
    eval_tmp_root = (runtime_directory / "eval_tmp").resolve()
    run_tmp_dir = eval_tmp_root / f"eval-{exploration_id}-{time.time_ns()}"

    def _prepare_dirs() -> None:
        artifacts_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        log_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        milestones_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        run_tmp_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        report_json_path.unlink(missing_ok=True)
        milestones_path.unlink(missing_ok=True)

    await asyncio.to_thread(_prepare_dirs)

    rendered_cmd, env = render_deterministic_command(
        command_template,
        session_directory=session_directory,
        shared_directory=shared_directory,
        item_directory=item_directory,
        artifacts_directory=artifacts_dir,
        report_json_path=report_json_path,
        milestones_path=milestones_path,
        workspace_path=workspace_path,
        parent_workspace_path=parent_workspace_path,
        exploration_id=exploration_id,
        evaluation_mode=evaluation_mode,
        leased_units=leased_units,
        resident_topology=resident_topology,
        expected_execution_mode=planned_execution_mode,
        topology_key=topology_key,
    )
    rendered_cleanup = ""
    if contract.cleanup_command:
        rendered_cleanup, _ = render_deterministic_command(
            contract.cleanup_command,
            session_directory=session_directory,
            shared_directory=shared_directory,
            item_directory=item_directory,
            artifacts_directory=artifacts_dir,
            report_json_path=report_json_path,
            milestones_path=milestones_path,
            workspace_path=workspace_path,
            parent_workspace_path=parent_workspace_path,
            exploration_id=exploration_id,
            evaluation_mode=evaluation_mode,
            leased_units=leased_units,
            resident_topology=resident_topology,
            expected_execution_mode=planned_execution_mode,
            topology_key=topology_key,
        )
    run_tmp_str = str(run_tmp_dir)
    env["TMPDIR"] = run_tmp_str
    env["TMP"] = run_tmp_str
    env["TEMP"] = run_tmp_str

    timeout_seconds = contract.timeout_for(evaluation_mode, inline=inline)
    stall_limit = float(contract.stall_timeout_seconds) if contract.stall_timeout_seconds else None
    started_mono = time.monotonic()
    deadline_mono = started_mono + timeout_seconds
    last_progress_mono = started_mono
    last_progress_sig: tuple[int, int] = (0, 0)

    milestone_offset = 0
    collected_milestones: dict[tuple[str, str], ExperimentMetricResult] = {}
    early_stop_reason: str | None = None
    timed_out = False
    stalled = False
    aborted = False
    preserve_live_proc = False
    cleanup_ok = True
    cleanup_detail = ""
    exit_code: int | None = None
    proc: asyncio.subprocess.Process | None = None
    wait_task: asyncio.Task[int] | None = None

    try:
        with log_path.open("wb") as log_handle:
            try:
                proc = await asyncio.create_subprocess_shell(
                    rendered_cmd,
                    cwd=str(session_directory.resolve()),
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=log_handle,
                    stderr=asyncio.subprocess.STDOUT,
                    env=env,
                    start_new_session=(sys.platform != "win32"),
                    creationflags=BACKGROUND_PROCESS_FLAGS,
                )
            except OSError as launch_err:
                return DeterministicEvalResult(
                    kind="infra_fault",
                    executed_command=rendered_cmd,
                    reason=f"Failed to launch evaluation subprocess: {launch_err}",
                    log_path=log_path,
                )

        if on_pid_started is not None and proc.pid is not None:
            on_pid_started(proc.pid)

        wait_task = asyncio.create_task(proc.wait())
        while not wait_task.done():
            now_mono = time.monotonic()
            remaining = deadline_mono - now_mono
            if remaining <= 0.0:
                timed_out = True
                break
            if should_abort is not None and should_abort():
                aborted = True
                break

            with suppress(TimeoutError):
                await asyncio.wait_for(asyncio.shield(wait_task), timeout=min(0.5, remaining))
            if wait_task.done():
                break

            now_mono = time.monotonic()
            milestone_offset, stop_note = await asyncio.to_thread(
                _poll_milestones_file,
                milestones_path,
                milestone_offset,
                collected_milestones,
                evaluation_mode=evaluation_mode,
                exploration_id=exploration_id,
                max_regression_pct=contract.early_stop_max_regression_pct,
                ancestor_baselines=ancestor_baselines or {},
            )
            if stop_note:
                early_stop_reason = stop_note
                break

            if stall_limit is not None:
                cur_sig = await asyncio.to_thread(
                    _sample_artifacts_progress_signature,
                    artifacts_dir,
                    report_json_path,
                )
                if cur_sig != last_progress_sig:
                    last_progress_sig = cur_sig
                    last_progress_mono = now_mono
                elif (now_mono - last_progress_mono) >= stall_limit:
                    stalled = True
                    break

        if not wait_task.done():
            await terminate_process_tree(proc, timeout=1.0)
            with suppress(BaseException):
                await wait_task
        exit_code = proc.returncode

        if early_stop_reason is None and milestones_path.is_file():
            milestone_offset, stop_note = await asyncio.to_thread(
                _poll_milestones_file,
                milestones_path,
                milestone_offset,
                collected_milestones,
                evaluation_mode=evaluation_mode,
                exploration_id=exploration_id,
                max_regression_pct=contract.early_stop_max_regression_pct,
                ancestor_baselines=ancestor_baselines or {},
            )
            if stop_note:
                early_stop_reason = stop_note

        needs_external_cleanup = bool(
            rendered_cleanup
            and (timed_out or stalled or aborted or early_stop_reason is not None or exit_code != 0)
        )
        if needs_external_cleanup and run_cleanup_fn is not None:
            cleanup_reason = (
                f"early_stop ({early_stop_reason})"
                if early_stop_reason
                else (
                    f"timeout ({timeout_seconds:.0f}s)"
                    if timed_out
                    else (
                        f"stall ({stall_limit:.0f}s)"
                        if stalled
                        else ("aborted" if aborted else f"exit_{exit_code}")
                    )
                )
            )
            cleanup_ok, cleanup_detail = await run_cleanup_fn(rendered_cleanup, cleanup_reason)

    except asyncio.CancelledError:
        preserve_live_proc = bool(
            not inline
            and preserve_process_on_cancel is not None
            and preserve_process_on_cancel()
            and proc is not None
            and proc.returncode is None
        )
        if not preserve_live_proc and proc is not None and proc.returncode is None:
            await terminate_process_tree(proc, timeout=1.0)
            if rendered_cleanup and run_cleanup_fn is not None:
                with suppress(Exception):
                    await run_cleanup_fn(rendered_cleanup, "cancelled")
        raise
    finally:
        if wait_task is not None and not wait_task.done():
            wait_task.cancel()
            with suppress(BaseException):
                await wait_task
        if not preserve_live_proc:
            await asyncio.to_thread(shutil.rmtree, run_tmp_dir, True)

    wall_seconds = max(0.001, time.monotonic() - started_mono)

    # Stage: Post-run read-only integrity check BEFORE trusting any candidate score or bounce file.
    post_tamper = await asyncio.to_thread(
        verify_readonly_integrity_manifest,
        session_directory,
        manifest,
        check_shared_mode_bits=check_shared_mode_bits,
    )
    if post_tamper is not None:
        await asyncio.to_thread(report_json_path.unlink, True)
        await asyncio.to_thread(relock_shared_readonly_paths, session_directory, manifest)
        return DeterministicEvalResult(
            kind="tamper_detected",
            executed_command=rendered_cmd,
            reason=f"Post-evaluation read-only integrity violation: {post_tamper}",
            exit_code=exit_code,
            wall_seconds=wall_seconds,
            cleanup_ok=cleanup_ok,
            cleanup_detail=cleanup_detail,
            log_path=log_path,
        )

    if aborted:
        return DeterministicEvalResult(
            kind="cancelled",
            executed_command=rendered_cmd,
            reason="Evaluation aborted on lease teardown or session stop.",
            exit_code=exit_code,
            wall_seconds=wall_seconds,
            cleanup_ok=cleanup_ok,
            cleanup_detail=cleanup_detail,
            log_path=log_path,
        )

    if not cleanup_ok:
        return DeterministicEvalResult(
            kind="infra_fault",
            executed_command=rendered_cmd,
            reason=f"Cleanup command failed after run ({cleanup_detail}).",
            exit_code=exit_code,
            wall_seconds=wall_seconds,
            cleanup_ok=False,
            cleanup_detail=cleanup_detail,
            log_path=log_path,
        )

    if early_stop_reason is not None:
        err = await asyncio.to_thread(
            _write_early_stopped_report,
            report_json_path=report_json_path,
            exploration_id=exploration_id,
            evaluation_mode=evaluation_mode,
            executed_command=rendered_cmd,
            default_execution_mode=planned_execution_mode,
            wall_seconds=wall_seconds,
            early_stop_reason=early_stop_reason,
            completed_milestones=collected_milestones,
            target_metrics=target_metrics,
            ancestor_baselines=ancestor_baselines or {},
        )
        if err is not None:
            return DeterministicEvalResult(
                kind="infra_fault",
                executed_command=rendered_cmd,
                reason=f"Failed to synthesize early-stop report: {err}",
                exit_code=exit_code,
                wall_seconds=wall_seconds,
                early_stopped=True,
                log_path=log_path,
            )
        return DeterministicEvalResult(
            kind="settled",
            executed_command=rendered_cmd,
            reason=early_stop_reason,
            exit_code=exit_code,
            wall_seconds=wall_seconds,
            early_stopped=True,
            log_path=log_path,
            settled_topology_key=topology_key if not rendered_cleanup else "",
        )

    if report_json_path.is_file() or (exit_code == 0 and collected_milestones):
        outcome_kind, detail, resident_kept = await asyncio.to_thread(
            _normalize_and_validate_report_file,
            report_json_path=report_json_path,
            exploration_id=exploration_id,
            evaluation_mode=evaluation_mode,
            executed_command=rendered_cmd,
            default_execution_mode=planned_execution_mode,
            wall_seconds=wall_seconds,
            exit_code=exit_code,
            completed_milestones=collected_milestones,
            ancestor_baselines=ancestor_baselines or {},
        )
        return DeterministicEvalResult(
            kind=outcome_kind,
            executed_command=rendered_cmd,
            reason=detail,
            exit_code=exit_code,
            wall_seconds=wall_seconds,
            log_path=log_path,
            settled_topology_key=topology_key if (outcome_kind == "settled" and resident_kept) else "",
        )

    log_tail = await asyncio.to_thread(_read_log_tail, log_path)
    if exploration_id != BASELINE_ID and exit_code == CANDIDATE_BOUNCE_EXIT_CODE:
        return DeterministicEvalResult(
            kind="candidate_bounced",
            executed_command=rendered_cmd,
            reason=log_tail or f"Evaluator exited with bounce code {CANDIDATE_BOUNCE_EXIT_CODE}.",
            exit_code=exit_code,
            wall_seconds=wall_seconds,
            log_path=log_path,
        )

    failure_summary = (
        f"Evaluation timed out after {timeout_seconds:.0f}s"
        if timed_out
        else (
            f"Evaluation stalled with zero artifact/log progress for {stall_limit:.0f}s"
            if stalled and stall_limit is not None
            else f"Evaluator exited with code {exit_code} without writing `{EXPERIMENT_REPORT_FILENAME}`"
        )
    )
    if log_tail:
        failure_summary = f"{failure_summary}: {log_tail}"

    if _is_infrastructure_failure(
        exploration_id=exploration_id,
        exit_code=exit_code,
        log_tail=log_tail,
    ):
        return DeterministicEvalResult(
            kind="infra_fault",
            executed_command=rendered_cmd,
            reason=failure_summary,
            exit_code=exit_code,
            wall_seconds=wall_seconds,
            log_path=log_path,
        )

    return DeterministicEvalResult(
        kind="candidate_crashed",
        executed_command=rendered_cmd,
        reason=failure_summary,
        exit_code=exit_code,
        wall_seconds=wall_seconds,
        log_path=log_path,
    )


# ------------------------------------------------------------------
# Internal AST skeleton, hashing, milestone parsing, and normalization helpers
# ------------------------------------------------------------------


def _extract_spec_topology_key(experiment_spec: str | None) -> str:
    """Extract an explicit topology key or sorted launch-flag signature from `experiment_spec`."""
    text = (experiment_spec or "").strip()
    if not text:
        return "default"
    if explicit := _SPEC_EXPLICIT_TOPOLOGY_RE.search(text):
        return explicit.group(1).strip() or "default"
    flags = sorted({" ".join(m.group(1).split()) for m in _SPEC_TOPOLOGY_FLAG_RE.finditer(text)})
    if not flags:
        return "default"
    digest = hashlib.sha256("|".join(flags).encode("utf-8")).hexdigest()[:10]
    return f"flags-{digest}"


def _extract_module_class_layout_signature(tree: ast.Module) -> tuple[object, ...]:
    """Capture top-level class names, bases, `__slots__`, and `__init__` parameters for hot-rebind safety."""
    items: list[object] = []
    for node in tree.body:
        if isinstance(node, ast.ClassDef):
            bases = tuple(ast.unparse(b) for b in node.bases)
            slots_sig: list[str] = []
            init_args: tuple[str, ...] = ()
            for stmt in node.body:
                if isinstance(stmt, ast.Assign):
                    for target in stmt.targets:
                        if isinstance(target, ast.Name) and target.id == "__slots__":
                            slots_sig.append(ast.unparse(stmt.value))
                elif isinstance(stmt, ast.AnnAssign):
                    if isinstance(stmt.target, ast.Name):
                        slots_sig.append(f"ann:{stmt.target.id}")
                elif isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)) and stmt.name == "__init__":
                    init_args = tuple(
                        [
                            *(a.arg for a in stmt.args.posonlyargs),
                            *(a.arg for a in stmt.args.args),
                            *(a.arg for a in stmt.args.kwonlyargs),
                        ]
                    )
            items.append((node.name, bases, tuple(slots_sig), init_args))
    return tuple(items)


def _is_excluded_shared_entry(path: Path, shared_root: Path) -> bool:
    """Return `True` for Stigmergy docs, message boards, and transient bytecode/temp files in `shared/`."""
    try:
        rel_parts = path.relative_to(shared_root).parts
    except ValueError:
        return False
    if not rel_parts:
        return True
    if rel_parts[0] == "messages":
        return True
    if len(rel_parts) == 1 and rel_parts[0] in _EXCLUDED_SHARED_STIGMERGY_NAMES:
        return True
    return any(
        part == "__pycache__" or part.startswith(".") or ".tmp-" in part for part in rel_parts
    )


def _walk_protected_files(
    root: Path,
    *,
    session_root: Path,
    shared_root: Path,
) -> list[Path]:
    """Recursively list regular files under `root`, rejecting symlinks that escape bounds."""
    in_shared = root == shared_root or root.is_relative_to(shared_root)
    collected: list[Path] = []
    for dirpath_str, dirnames, filenames in os.walk(root, topdown=True, followlinks=False):
        cur_dir = Path(dirpath_str)
        kept_dirs: list[str] = []
        for dname in sorted(dirnames):
            child_dir = cur_dir / dname
            if in_shared and _is_excluded_shared_entry(child_dir, shared_root):
                continue
            if child_dir.is_symlink():
                raise ValueError(
                    f"Symlink directory `{child_dir}` is not permitted inside protected root `{root}`."
                )
            kept_dirs.append(dname)
        dirnames[:] = kept_dirs

        for fname in sorted(filenames):
            child_file = cur_dir / fname
            if in_shared and _is_excluded_shared_entry(child_file, shared_root):
                continue
            if child_file.is_symlink():
                target = child_file.resolve()
                allowed_anchor = session_root if in_shared else root
                if in_shared or not target.is_relative_to(allowed_anchor):
                    raise ValueError(
                        f"Symlink `{child_file}` is not permitted inside protected root `{root}`."
                    )
            st = os.lstat(child_file)
            if stat.S_ISREG(st.st_mode):
                collected.append(child_file.resolve())
    return collected


def _compute_file_digest(
    path: Path,
    *,
    size_bytes: int,
    mtime_ns: int,
    full_hash: bool,
) -> str:
    """Compute full SHA-256 or fast head+tail+mtime digest for multi-GB external datasets."""
    hasher = hashlib.sha256()
    if full_hash or size_bytes <= _LARGE_EXTERNAL_FILE_BYTES:
        with path.open("rb") as stream:
            while chunk := stream.read(262_144):
                hasher.update(chunk)
        return hasher.hexdigest()

    head_hasher = hashlib.sha256()
    tail_hasher = hashlib.sha256()
    with path.open("rb") as stream:
        head_hasher.update(stream.read(_EXTERNAL_SAMPLE_CHUNK_BYTES))
        stream.seek(max(0, size_bytes - _EXTERNAL_SAMPLE_CHUNK_BYTES))
        tail_hasher.update(stream.read(_EXTERNAL_SAMPLE_CHUNK_BYTES))
    return f"chunked:{head_hasher.hexdigest()[:24]}:{tail_hasher.hexdigest()[:24]}:{mtime_ns}"


def _sample_artifacts_progress_signature(
    artifacts_dir: Path,
    report_json_path: Path,
) -> tuple[int, int]:
    """Return `(total_bytes, latest_mtime_ns)` across `artifacts/` and `experiment_report.json`."""
    total_bytes = 0
    latest_mtime = 0
    if report_json_path.is_file():
        with suppress(OSError):
            st = report_json_path.stat()
            total_bytes += st.st_size
            latest_mtime = max(latest_mtime, st.st_mtime_ns)
    if artifacts_dir.is_dir():
        with suppress(OSError):
            for entry in artifacts_dir.rglob("*"):
                with suppress(OSError):
                    if entry.is_file():
                        st = entry.stat()
                        total_bytes += st.st_size
                        latest_mtime = max(latest_mtime, st.st_mtime_ns)
    return total_bytes, latest_mtime


def _poll_milestones_file(
    milestones_path: Path,
    offset: int,
    collected: dict[tuple[str, str], ExperimentMetricResult],
    *,
    evaluation_mode: DeterministicEvalMode,
    exploration_id: str,
    max_regression_pct: float | None,
    ancestor_baselines: Mapping[tuple[str, str, str], tuple[ParentMetricValue, ...]],
) -> tuple[int, str | None]:
    """Consume newly flushed complete JSON lines from `milestones.jsonl` and check early-stop rules."""
    if not milestones_path.is_file():
        return offset, None
    try:
        with milestones_path.open("rb") as handle:
            handle.seek(offset)
            chunk = handle.read()
    except OSError:
        return offset, None
    if not chunk:
        return offset, None

    last_newline = chunk.rfind(b"\n")
    if last_newline < 0:
        return offset, None

    complete_bytes = chunk[: last_newline + 1]
    new_offset = offset + len(complete_bytes)
    for raw_line in complete_bytes.decode("utf-8", errors="replace").splitlines():
        stripped = raw_line.strip()
        if not stripped:
            continue
        try:
            payload = json.loads(stripped)
        except ValueError:
            continue
        if not isinstance(payload, dict):
            continue

        if payload.get("early_stop") is True or payload.get("abort_remaining") is True:
            reason = str(
                payload.get("reason")
                or payload.get("early_stop_reason")
                or "Evaluator milestone requested early stop."
            ).strip()
            return new_offset, reason

        measurement_obj = payload.get("measurement") if "measurement" in payload else payload
        if not isinstance(measurement_obj, dict) or "metric" not in measurement_obj:
            continue
        normalized_row = _normalize_raw_measurement_dict(
            measurement_obj,
            evaluation_mode=evaluation_mode,
            exploration_id=exploration_id,
            ancestor_baselines=ancestor_baselines,
        )
        try:
            parsed = ExperimentMetricResult.model_validate(normalized_row)
        except ValueError:
            continue
        collected[parsed.condition, parsed.metric] = parsed

        if (
            max_regression_pct is not None
            and exploration_id != BASELINE_ID
            and parsed.value is not None
            and parsed.status in ("valid", "reference")
        ):
            ancestors = ancestor_baselines.get((parsed.condition, parsed.metric, parsed.unit), ())
            if ancestors:
                ref_val = max(
                    (a.value for a in ancestors),
                    key=lambda v: v if parsed.direction == "higher" else -v,
                )
                if abs(ref_val) > 1e-12:
                    regression_pct = (
                        ((ref_val - parsed.value) / abs(ref_val)) * 100.0
                        if parsed.direction == "higher"
                        else ((parsed.value - ref_val) / abs(ref_val)) * 100.0
                    )
                    if regression_pct > float(max_regression_pct):
                        return (
                            new_offset,
                            f"Milestone `{parsed.condition} / {parsed.metric}`={parsed.value} "
                            f"{parsed.unit} regressed {regression_pct:.2f}% (> "
                            f"{float(max_regression_pct):g}%) vs ancestor baseline {ref_val}.",
                        )

    return new_offset, None


def _normalize_raw_measurement_dict(
    raw: Mapping[str, object],
    *,
    evaluation_mode: DeterministicEvalMode,
    exploration_id: str,
    ancestor_baselines: Mapping[tuple[str, str, str], tuple[ParentMetricValue, ...]],
) -> dict[str, object]:
    """Coerce screen status on non-`#0` runs and attach missing ancestor comparisons from pool truth."""
    row = dict(raw)
    if (
        evaluation_mode == "screen"
        and exploration_id != BASELINE_ID
        and row.get("status") == "valid"
    ):
        row["status"] = "reference"
    if not row.get("parents") and exploration_id != BASELINE_ID:
        cond = str(row.get("condition") or "").strip()
        metric = str(row.get("metric") or "").strip()
        unit = str(row.get("unit") or "").strip()
        if ancestors := ancestor_baselines.get((cond, metric, unit)):
            row["parents"] = [p.model_dump(mode="json") for p in ancestors]
    return row


def _write_early_stopped_report(
    *,
    report_json_path: Path,
    exploration_id: str,
    evaluation_mode: DeterministicEvalMode,
    executed_command: str,
    default_execution_mode: ExecutionMode,
    wall_seconds: float,
    early_stop_reason: str,
    completed_milestones: Mapping[tuple[str, str], ExperimentMetricResult],
    target_metrics: Sequence[MetricTarget],
    ancestor_baselines: Mapping[tuple[str, str, str], tuple[ParentMetricValue, ...]],
) -> str | None:
    """Persist 100%-completed milestone rows alongside `status='failed'` aborted tail conditions."""
    measurements: list[ExperimentMetricResult] = list(completed_milestones.values())
    seen_keys = set(completed_milestones.keys())
    for target in target_metrics:
        key = (target.condition, target.metric)
        if key in seen_keys:
            continue
        seen_keys.add(key)
        ancestors = list(ancestor_baselines.get((target.condition, target.metric, target.unit), ()))
        measurements.append(
            ExperimentMetricResult(
                condition=target.condition,
                metric=target.metric,
                unit=target.unit,
                direction=target.direction,
                status="failed",
                value=None,
                evidence=DETERMINISTIC_EVAL_LOG_RELPATH,
                parents=ancestors,
            )
        )
    summary_one_line = " ".join(f"Early-stopped: {early_stop_reason}".split())[:240]
    payload = {
        "exploration_id": exploration_id,
        "experiment_commands": [executed_command],
        "execution_mode": default_execution_mode,
        "startup_load_seconds": 0.0,
        "active_eval_seconds": round(wall_seconds, 2),
        "experiment_summary": summary_one_line,
        "resources_released": True,
        "measurements": [m.model_dump(mode="json") for m in measurements],
    }
    try:
        validated = ExperimentReportSubmission.model_validate(payload)
    except ValueError as err:
        return str(err)
    write_private_text(report_json_path, validated.model_dump_json(indent=2) + "\n")
    return None


def _normalize_and_validate_report_file(
    *,
    report_json_path: Path,
    exploration_id: str,
    evaluation_mode: DeterministicEvalMode,
    executed_command: str,
    default_execution_mode: ExecutionMode,
    wall_seconds: float,
    exit_code: int | None,
    completed_milestones: Mapping[tuple[str, str], ExperimentMetricResult],
    ancestor_baselines: Mapping[tuple[str, str, str], tuple[ParentMetricValue, ...]],
) -> tuple[DeterministicOutcomeKind, str, bool]:
    """Enrich optional `experiment_report.json` defaults and validate `ExperimentReportSubmission`."""
    raw_obj: dict[str, object]
    if report_json_path.is_file():
        try:
            loaded = json.loads(report_json_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as parse_err:
            return (
                "infra_fault",
                f"Evaluator wrote invalid JSON to `{EXPERIMENT_REPORT_FILENAME}`: {parse_err}",
                False,
            )
        if not isinstance(loaded, dict):
            return (
                "infra_fault",
                f"`{EXPERIMENT_REPORT_FILENAME}` must contain a JSON object.",
                False,
            )
        raw_obj = dict(loaded)
    else:
        raw_obj = {
            "experiment_summary": (
                f"Completed {len(completed_milestones)} `{evaluation_mode}` milestone measurement(s)."
            ),
            "measurements": [m.model_dump(mode="json") for m in completed_milestones.values()],
        }

    bounce_reason = str(raw_obj.get("bounce_reason") or "").strip()
    if bounce_reason:
        report_json_path.unlink(missing_ok=True)
        if exploration_id == BASELINE_ID:
            return ("infra_fault", f"Baseline `#0` reported bounce_reason: {bounce_reason}", False)
        return ("candidate_bounced", bounce_reason, True)

    resident_service_torn_down = bool(raw_obj.pop("resident_service_stopped", False))

    declared_eid = raw_obj.get("exploration_id")
    if declared_eid is None or str(declared_eid).strip() == "":
        raw_obj["exploration_id"] = exploration_id
    elif str(declared_eid).strip() != exploration_id:
        return (
            "infra_fault",
            f"`{EXPERIMENT_REPORT_FILENAME}` exploration_id {declared_eid!r} mismatches {exploration_id!r}.",
            False,
        )

    if not raw_obj.get("experiment_commands"):
        raw_obj["experiment_commands"] = [executed_command]
    if "resources_released" not in raw_obj:
        raw_obj["resources_released"] = True
    if raw_obj.get("execution_mode") is None:
        raw_obj["execution_mode"] = default_execution_mode
    if raw_obj.get("startup_load_seconds") is None and raw_obj.get("active_eval_seconds") is None:
        raw_obj["startup_load_seconds"] = 0.0
        raw_obj["active_eval_seconds"] = round(wall_seconds, 2)
    elif raw_obj.get("active_eval_seconds") is None:
        raw_load = raw_obj.get("startup_load_seconds")
        try:
            load_s = (
                float(raw_load)
                if isinstance(raw_load, int | float | str) and not isinstance(raw_load, bool)
                else 0.0
            )
        except ValueError:
            load_s = 0.0
        raw_obj["active_eval_seconds"] = round(max(0.0, wall_seconds - load_s), 2)

    raw_measurements = raw_obj.get("measurements")
    if isinstance(raw_measurements, list):
        normalized_rows: list[object] = []
        for item in raw_measurements:
            if isinstance(item, Mapping):
                normalized_rows.append(
                    _normalize_raw_measurement_dict(
                        item,
                        evaluation_mode=evaluation_mode,
                        exploration_id=exploration_id,
                        ancestor_baselines=ancestor_baselines,
                    )
                )
            else:
                normalized_rows.append(item)
        raw_obj["measurements"] = normalized_rows

    raw_summary = str(raw_obj.get("experiment_summary") or "").strip()
    if not raw_summary:
        raw_obj["experiment_summary"] = (
            f"Deterministic `{evaluation_mode}` evaluation completed in {wall_seconds:.1f}s."
            if exit_code == 0
            else f"Deterministic `{evaluation_mode}` evaluation exited with code {exit_code}."
        )
    else:
        raw_obj["experiment_summary"] = " ".join(raw_summary.split())

    try:
        validated = ExperimentReportSubmission.model_validate(raw_obj)
    except ValueError as val_err:
        return (
            "infra_fault",
            f"`{EXPERIMENT_REPORT_FILENAME}` failed schema validation: {val_err}",
            False,
        )

    if not validated.resources_released:
        return (
            "infra_fault",
            f"`{EXPERIMENT_REPORT_FILENAME}` reported `resources_released=false`.",
            False,
        )

    write_private_text(report_json_path, validated.model_dump_json(indent=2) + "\n")
    resident_healthy = (exit_code == 0) and not resident_service_torn_down
    return ("settled", validated.experiment_summary, resident_healthy)


def _read_log_tail(log_path: Path, *, max_chars: int = 420) -> str:
    """Read a compact single-line diagnostic tail from `artifacts/deterministic_eval.log`."""
    if not log_path.is_file():
        return ""
    try:
        size = log_path.stat().st_size
        with log_path.open("rb") as stream:
            if size > 8192:
                stream.seek(size - 8192)
            raw = stream.read().decode("utf-8", errors="replace")
    except OSError:
        return ""
    lines = [ln.strip() for ln in raw.splitlines() if ln.strip()]
    if not lines:
        return ""
    joined = " | ".join(lines[-4:])
    return joined[-max_chars:] if len(joined) > max_chars else joined


def _is_infrastructure_failure(
    *,
    exploration_id: str,
    exit_code: int | None,
    log_tail: str,
) -> bool:
    """Return `True` when a missing-report failure reflects host/script infrastructure rather than candidate code."""
    if exploration_id == BASELINE_ID:
        return True
    if exit_code in (126, 127, 255):
        return True
    low = log_tail.lower()
    return any(sig in low for sig in _INFRA_STDERR_SIGNATURES)
