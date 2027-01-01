# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Default harness detection, role permission flags, cached auth probes, and interactive sign-in."""

from __future__ import annotations

import asyncio
import getpass
import json
import os
import sys
import threading
import time
import tomllib
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from loguru import logger

from forersi.agent_runtimes.account_profiles import (
    AUTH_PROBE_CACHE_FILENAME,
    ISOLATED_PROFILE_HARNESSES,
    PROFILE_METADATA_FILENAME,
    SIGNED_OUT_PROFILE_ID,
    active_account_profile_id,
    apply_harness_profile_environment,
    clear_profile_quota_exhaustion,
    default_harness_config_dir,
    describe_session_auth,
    finalize_staged_account_profile,
    inspect_local_harness_account,
    prepare_staged_login_directory,
    remove_isolated_profile_storage,
    resolve_profile_config_dir,
    write_active_profile_marker,
)
from forersi.agent_runtimes.ephemeral import spawn_headless_tree, write_headless_stdin
from forersi.config import CanonicalHarness, ReasoningEffort, user_state_dir
from forersi.utils.paths import exclusive_file_lock, read_json_object, write_private_text
from forersi.utils.process import terminate_process_tree
from forersi.workflow_runtimes.exploration_pool.task_state import normalize_budget_harness_key

__all__ = [
    "AUTH_PROBE_CACHE_FILENAME",
    "CANCELLED_SIGN_IN",
    "DEFAULT_HARNESS_DETECTION_ORDER",
    "HARNESS_SUPPORTED_EFFORTS",
    "cached_account_auth_probe",
    "clear_auth_probe_cache",
    "default_effort_for_harness_model",
    "default_harness_allocation_model",
    "default_harness_effort",
    "default_harness_model",
    "detect_default_harness",
    "has_fast_local_harness_credentials",
    "merge_process_environment",
    "normalize_and_validate_harness_model_effort",
    "prompt_login_choice",
    "prompt_secret",
    "resolve_env_home",
    "role_tool_permission_flags",
    "run_auth_probe",
    "run_interactive_login",
    "run_isolated_or_default_sign_in",
]

CANCELLED_SIGN_IN = "forersi: Sign-in was not completed; session was not started."
DEFAULT_HARNESS_DETECTION_ORDER: tuple[CanonicalHarness, ...] = (
    "antigravity",
    "claude",
    "codex",
    "pi",
)
HARNESS_SUPPORTED_EFFORTS: dict[CanonicalHarness, frozenset[ReasoningEffort]] = {
    "antigravity": frozenset({"low", "medium", "high", "xhigh"}),
    "claude": frozenset({"low", "medium", "high", "xhigh", "max"}),
    "codex": frozenset({"minimal", "low", "medium", "high", "xhigh"}),
    "pi": frozenset({"off", "minimal", "low", "medium", "high", "xhigh", "max"}),
}

_AUTH_PROBE_CACHE_TTL_SECONDS = 1800.0
_PROCESS_PROBE_TTL_SECONDS = 15.0
_MAX_PROCESS_PROBE_CACHE_ENTRIES = 64
_CLAUDE_READ_ONLY_TOOLS: tuple[str, ...] = ("Read", "Glob", "Grep", "LS")
_CLAUDE_WRITE_TOOLS: tuple[str, ...] = ("Bash", "Edit", "Write", "MultiEdit", "NotebookEdit")
_CLAUDE_WEB_TOOLS: tuple[str, ...] = ("WebSearch", "WebFetch")
_CLAUDE_SUBAGENT_TOOLS: tuple[str, ...] = ("Task", "Agent")


@dataclass(slots=True)
class _InFlightAuthProbe:
    """Refcounted in-flight subprocess probe shared across concurrent same-key callers."""

    task: asyncio.Task[tuple[int, str, str]]
    waiters: int = 0


_PROCESS_PROBE_CACHE_LOCK = threading.Lock()
_AUTH_PROBE_RESULT_CACHE: OrderedDict[tuple[object, ...], tuple[float, tuple[int, str, str]]] = (
    OrderedDict()
)
_IN_FLIGHT_AUTH_PROBES: dict[tuple[int, tuple[object, ...], float], _InFlightAuthProbe] = {}


# -------------------------------------------------------------------------
# Default harness detection, model/effort resolution, and tool permissions
# -------------------------------------------------------------------------


def detect_default_harness(
    base_env: Mapping[str, str] | None = None,
) -> CanonicalHarness | None:
    """Return the preferred locally available harness when `--harness` is omitted.

    Runs two fast (`<3ms`) passes across `antigravity`, `claude`, `codex`, and `pi` without
    spawning subprocesses:
      1. First harness that is both installed and signed in locally.
      2. First harness whose CLI is installed locally (so an installed-but-unsigned CLI runs
         its own login flow instead of silently downloading another harness).
    Returns `None` only when zero supported CLIs are installed.
    """
    env_home = _resolve_env_home(base_env)
    snapshots = [
        (
            harness,
            inspect_local_harness_account(
                harness,
                home=env_home,
                ambient_env=base_env,
            ),
        )
        for harness in DEFAULT_HARNESS_DETECTION_ORDER
    ]
    for harness, snapshot in snapshots:
        if snapshot.cli_installed and snapshot.signed_in:
            return harness
    for harness, snapshot in snapshots:
        if snapshot.cli_installed:
            return harness
    return None


def default_harness_model(
    harness: str,
    *,
    session_directory: Path | None = None,
) -> str | None:
    """Return `None` when `--model` is omitted so each CLI uses its own native default model."""
    del harness, session_directory
    return None


def default_harness_effort(harness: str) -> ReasoningEffort:
    """Return default reasoning effort (`high` for `antigravity`/`agy`, `medium` elsewhere; never `xhigh`)."""
    return "high" if normalize_budget_harness_key(harness) == "antigravity" else "medium"


def default_effort_for_harness_model(
    harness: str,
    model: str | None,
    *,
    session_directory: Path | None = None,
) -> ReasoningEffort | None:
    """Return default reasoning effort for `(harness, model)`, or `None` when effort is unsupported."""
    norm = normalize_budget_harness_key(harness)
    if norm == "antigravity":
        if _is_agy_api_key_mode(session_directory):
            return None
        if model:
            from forersi.agent_runtimes.antigravity.customizations import (
                agy_model_supported_efforts,
                canonicalize_agy_model_slug,
            )

            supported = agy_model_supported_efforts(model)
            if not supported:
                return None
            _, embedded = canonicalize_agy_model_slug(model)
            if (
                embedded is not None
                and embedded in supported
                and embedded in HARNESS_SUPPORTED_EFFORTS["antigravity"]
            ):
                return embedded
            return "high" if "high" in supported else "medium"
    return default_harness_effort(norm)


def default_harness_allocation_model(
    harness: str,
    *,
    session_directory: Path | None = None,
) -> str | None:
    """Return the user's locally configured CLI default model for `harness`, or `None` for native default."""
    del session_directory
    return _read_configured_cli_model(normalize_budget_harness_key(harness))


def role_tool_permission_flags(
    harness: str,
    *,
    writable: bool,
    extra_allowed: Sequence[str] = (),
    extra_disallowed: Sequence[str] = (),
) -> tuple[str, ...]:
    """Derive native CLI tool permission flags from role capability (`writable` vs read-only).

    Single source of truth across harness adapters:
    - `claude`: pairs `--permission-mode dontAsk` with explicit `--allowedTools` (and
      `--disallowedTools` when needed) so zero-config environments never deadlock on writes
      or shell commands and never use `--dangerously-skip-permissions`, while read-only roles
      keep `Read,Glob,Grep,LS` to inspect firsthand artifacts.
    - `codex`: selects `--sandbox workspace-write` vs `--sandbox read-only`.
    - `pi`: passes `--no-approve`, restricting read-only roles to `--tools read,grep,find,ls`.
    - `antigravity`: enables `--sandbox` for read-only roles and leaves writable defaults clean.
    """
    norm = normalize_budget_harness_key(harness)
    if norm == "claude":
        base_allowed = (
            (
                *_CLAUDE_READ_ONLY_TOOLS,
                *_CLAUDE_WRITE_TOOLS,
                *_CLAUDE_WEB_TOOLS,
                *_CLAUDE_SUBAGENT_TOOLS,
            )
            if writable
            else _CLAUDE_READ_ONLY_TOOLS
        )
        disallowed = tuple(
            dict.fromkeys(
                (
                    *(() if writable else _CLAUDE_WRITE_TOOLS),
                    *(s.strip() for s in extra_disallowed if s and s.strip()),
                )
            )
        )
        disallowed_set = set(disallowed)
        allowed = tuple(
            t
            for t in dict.fromkeys(
                (*base_allowed, *(s.strip() for s in extra_allowed if s and s.strip()))
            )
            if t not in disallowed_set
        )
        return (
            "--permission-mode",
            "dontAsk",
            *([f"--allowedTools={','.join(allowed)}"] if allowed else ()),
            *([f"--disallowedTools={','.join(disallowed)}"] if disallowed else ()),
        )
    if norm == "codex":
        return ("--sandbox", "workspace-write" if writable else "read-only")
    if norm == "pi":
        return ("--no-approve",) if writable else ("--no-approve", "--tools", "read,grep,find,ls")
    return () if (norm != "antigravity" or writable) else ("--sandbox",)


def normalize_and_validate_harness_model_effort(
    harness: str,
    model: str | None,
    effort: ReasoningEffort | None,
    *,
    default_effort: ReasoningEffort | None = None,
    allowed_models: Sequence[str] = (),
    session_directory: Path | None = None,
    home: Path | None = None,
) -> tuple[str | None, ReasoningEffort | None]:
    """Canonicalize and validate `(harness, model, effort)` before admitting a team allocation.

    When `model` is `None` (or omitted), preserves `None` so the native CLI uses its own default
    model while still validating/resolving `effort`.
    """
    norm_harness = normalize_budget_harness_key(harness)
    supported_efforts = HARNESS_SUPPORTED_EFFORTS.get(
        norm_harness,  # type: ignore[arg-type]
        HARNESS_SUPPORTED_EFFORTS["pi"],
    )
    clean_model = " ".join((model or "").strip().split())
    if not clean_model:
        if effort is not None:
            if effort not in supported_efforts:
                supported_text = ", ".join(sorted(supported_efforts))
                raise ValueError(
                    f"Harness {norm_harness!r} does not support effort {effort!r} "
                    f"(supported: {supported_text})."
                )
            return None, effort
        inherited = default_effort if default_effort in supported_efforts else None
        return None, (
            inherited
            or default_effort_for_harness_model(
                norm_harness,
                None,
                session_directory=session_directory,
            )
        )

    if norm_harness == "antigravity":
        from forersi.agent_runtimes.antigravity.customizations import (
            normalize_and_validate_agy_model_effort,
        )

        return normalize_and_validate_agy_model_effort(
            clean_model,
            effort,
            default_effort=default_effort or default_harness_effort("antigravity"),
            api_key_mode=_is_agy_api_key_mode(session_directory),
            allowed_models=allowed_models,
            home=home,
        )

    if any(ch.isspace() for ch in clean_model):
        raise ValueError(
            f"Model {clean_model!r} for harness {norm_harness!r} looks like a display label "
            "rather than an executable model slug; pass a canonical model ID with no spaces."
        )

    lower_model = clean_model.lower()
    if norm_harness == "codex" and lower_model.startswith(
        (
            "gemini-",
            "claude-",
            "google/",
            "google-gemini-cli/",
            "anthropic/",
            "openai-codex/",
        )
    ):
        raise ValueError(
            f"Model {clean_model!r} belongs to another vendor/harness and cannot run on `codex`; "
            "pass a Codex-compatible model slug configured for your account."
        )
    if norm_harness == "claude" and (
        lower_model.startswith(
            (
                "gemini-",
                "gpt-",
                "o1-",
                "o3-",
                "o4-",
                "codex-",
                "openai/",
                "openai-codex/",
                "google/",
                "google-gemini-cli/",
            )
        )
        or lower_model in {"o1", "o3", "o4"}
    ):
        raise ValueError(
            f"Model {clean_model!r} belongs to another vendor/harness and cannot run on `claude`; "
            "pass a Claude model slug configured for your account."
        )

    if norm_harness == "pi" and ":" in clean_model:
        base_candidate, _, suffix = clean_model.rpartition(":")
        norm_suffix = suffix.strip().lower()
        if base_candidate and norm_suffix in supported_efforts:
            if effort is not None and effort != norm_suffix:
                raise ValueError(
                    f"Pi model {clean_model!r} already embeds thinking level {norm_suffix!r}, "
                    f"which conflicts with explicit effort {effort!r}."
                )
            clean_model = base_candidate
            effort = norm_suffix  # type: ignore[assignment]

    if effort is not None:
        if effort not in supported_efforts:
            supported_text = ", ".join(sorted(supported_efforts))
            raise ValueError(
                f"Harness {norm_harness!r} does not support effort {effort!r} "
                f"(supported: {supported_text})."
            )
        return clean_model, effort

    inherited = default_effort if default_effort in supported_efforts else None
    return clean_model, (inherited or default_harness_effort(norm_harness))


# -------------------------------------------------------------------------
# Cached credential probes and interactive sign-in helpers
# -------------------------------------------------------------------------


def has_fast_local_harness_credentials(
    harness_key: str,
    *,
    base_env: Mapping[str, str] | None = None,
) -> tuple[bool, bool]:
    """Return `(cli_installed, has_local_credentials)` in `<3ms` without spawning subprocesses."""
    snapshot = inspect_local_harness_account(
        harness_key,
        home=_resolve_env_home(base_env),
        ambient_env=base_env,
    )
    return (snapshot.cli_installed, snapshot.signed_in)


def clear_auth_probe_cache() -> None:
    """Clear the short-lived in-process probe cache after interactive login or profile mutation."""
    with _PROCESS_PROBE_CACHE_LOCK:
        _AUTH_PROBE_RESULT_CACHE.clear()


def merge_process_environment(environment: Mapping[str, str] | None) -> dict[str, str]:
    """Merge `environment` over `os.environ` without duplicating Windows case-insensitive keys like `PATH`."""
    if environment is None:
        return dict(os.environ)
    if any(key.upper() == "PATH" for key in environment):
        return dict(environment)
    merged = dict(os.environ)
    if os.name == "nt":
        existing_upper = {key.upper(): key for key in merged}
        for key, value in environment.items():
            prior_key = existing_upper.get(key.upper())
            if prior_key is not None and prior_key != key:
                merged.pop(prior_key, None)
            merged[key] = value
            existing_upper[key.upper()] = key
    else:
        merged.update(environment)
    return merged


def resolve_env_home(base_env: Mapping[str, str | None] | None) -> Path | None:
    """Extract an explicit home directory override (`USERPROFILE` before `HOME` on Windows)."""
    if base_env is None:
        return None
    if os.name == "nt":
        raw_home = base_env.get("USERPROFILE") or base_env.get("HOME")
    else:
        raw_home = base_env.get("HOME") or base_env.get("USERPROFILE")
    if raw_home and raw_home.strip():
        return Path(raw_home.strip()).expanduser()
    return None


async def cached_account_auth_probe(
    harness: str,
    executable: Path,
    watched_paths: Sequence[Path],
    probe: Callable[[], Awaitable[bool]],
) -> bool:
    """Reuse a recent verified account-auth result when binary and config file mtimes are unchanged."""
    resolved_exec = executable.resolve()
    exec_mtime_ns = _stat_mtime_ns(resolved_exec)
    if exec_mtime_ns < 0:
        return await probe()
    canonical_watched: list[str] = []
    watched_mtimes: dict[str, int] = {}
    for path in watched_paths:
        expanded = path.expanduser()
        with suppress(OSError):
            expanded = expanded.resolve()
        key_str = str(expanded)
        canonical_watched.append(os.path.normcase(key_str))
        watched_mtimes[key_str] = _stat_mtime_ns(expanded)
    watched_digest = sha256("\0".join(sorted(canonical_watched)).encode("utf-8")).hexdigest()[:16]
    cache_key = f"{harness}:{resolved_exec}:{watched_digest}"
    now = time.time()

    cache_file = user_state_dir() / AUTH_PROBE_CACHE_FILENAME
    entries = read_json_object(cache_file) or {}
    cached = entries.get(cache_key)
    if (
        isinstance(cached, dict)
        and isinstance(verified_at := cached.get("verified_at"), (int, float))
        and 0.0 <= now - float(verified_at) <= _AUTH_PROBE_CACHE_TTL_SECONDS
        and cached.get("executable_mtime_ns") == exec_mtime_ns
        and cached.get("watched_mtimes") == watched_mtimes
    ):
        return True

    ok = await probe()
    if ok:
        await asyncio.to_thread(
            _mutate_auth_probe_cache,
            cache_file,
            cache_key,
            {
                "verified_at": time.time(),
                "executable_mtime_ns": exec_mtime_ns,
                "watched_mtimes": watched_mtimes,
            },
        )
    elif cache_key in entries:
        await asyncio.to_thread(_mutate_auth_probe_cache, cache_file, cache_key, None)
    return ok


async def run_auth_probe(
    command: Sequence[str],
    *,
    environment: Mapping[str, str] | None = None,
    timeout_seconds: float = 15.0,
    use_cache: bool = True,
) -> tuple[int, str, str]:
    """Execute a non-interactive CLI status probe and return `(returncode, stdout, stderr)`.

    Coalesces concurrent identical probes on the same event loop and memoizes successful/offline
    results for `_PROCESS_PROBE_TTL_SECONDS` (cleared on sign-in or profile changes) so startup
    never re-spawns identical CLI status probes back-to-back.
    """
    merged_environment = merge_process_environment(environment)
    if not use_cache or not command:
        return await _execute_auth_probe_subprocess(
            command,
            environment=None if environment is None else merged_environment,
            timeout_seconds=timeout_seconds,
        )

    env_payload = "\0".join(f"{k}={v}" for k, v in sorted(merged_environment.items())).encode(
        "utf-8", errors="surrogateescape"
    )
    cache_key: tuple[object, ...] = (
        tuple(command),
        _stat_mtime_ns(Path(command[0])),
        sha256(env_payload).hexdigest(),
    )
    now_mono = time.monotonic()
    with _PROCESS_PROBE_CACHE_LOCK:
        cached = _AUTH_PROBE_RESULT_CACHE.get(cache_key)
        if cached is not None and (now_mono - cached[0]) <= _PROCESS_PROBE_TTL_SECONDS:
            _AUTH_PROBE_RESULT_CACHE.move_to_end(cache_key)
            return cached[1]
        if cached is not None:
            _AUTH_PROBE_RESULT_CACHE.pop(cache_key, None)

        loop_key = (id(asyncio.get_running_loop()), cache_key, round(float(timeout_seconds), 3))
        in_flight = _IN_FLIGHT_AUTH_PROBES.get(loop_key)
        if in_flight is None:
            task = asyncio.create_task(
                _execute_auth_probe_subprocess(
                    command,
                    environment=None if environment is None else merged_environment,
                    timeout_seconds=timeout_seconds,
                )
            )
            in_flight = _InFlightAuthProbe(task=task)
            _IN_FLIGHT_AUTH_PROBES[loop_key] = in_flight
        in_flight.waiters += 1

    try:
        result = await asyncio.shield(in_flight.task)
    finally:
        should_cancel_task = False
        with _PROCESS_PROBE_CACHE_LOCK:
            in_flight.waiters -= 1
            if in_flight.waiters == 0:
                if _IN_FLIGHT_AUTH_PROBES.get(loop_key) is in_flight:
                    _IN_FLIGHT_AUTH_PROBES.pop(loop_key, None)
                should_cancel_task = not in_flight.task.done()
        if should_cancel_task:
            in_flight.task.cancel()
            with suppress(BaseException):
                await in_flight.task

    if result[0] == 0 or (
        "--offline" in command
        or "--no-refresh" in command
        or merged_environment.get("PI_OFFLINE", "").strip() == "1"
    ):
        with _PROCESS_PROBE_CACHE_LOCK:
            _AUTH_PROBE_RESULT_CACHE[cache_key] = (time.monotonic(), result)
            _AUTH_PROBE_RESULT_CACHE.move_to_end(cache_key)
            while len(_AUTH_PROBE_RESULT_CACHE) > _MAX_PROCESS_PROBE_CACHE_ENTRIES:
                _AUTH_PROBE_RESULT_CACHE.popitem(last=False)
    return result


async def run_interactive_login(
    command: Sequence[str],
    *,
    environment: Mapping[str, str] | None = None,
    stdin_text: str | None = None,
) -> int:
    """Run a backend's native login or trust command attached to the operator's terminal."""
    merged_environment = None if environment is None else merge_process_environment(environment)
    process = await asyncio.create_subprocess_exec(
        *command,
        env=merged_environment,
        stdin=asyncio.subprocess.PIPE if stdin_text is not None else None,
    )
    try:
        if stdin_text is not None:
            await write_headless_stdin(process, stdin_text)
        return await process.wait()
    except BaseException:
        if process.returncode is None:
            await terminate_process_tree(process, timeout=1.0)
        raise
    finally:
        clear_auth_probe_cache()
        with suppress(OSError):
            (user_state_dir() / AUTH_PROBE_CACHE_FILENAME).unlink(missing_ok=True)


async def prompt_login_choice(
    heading: str,
    options: Sequence[str],
    *,
    default_index: int = 0,
) -> int:
    """Display a numbered authentication menu on `stderr` and return the zero-based selection."""
    if not options:
        raise ValueError("At least one login option is required.")
    default_choice = max(0, min(default_index, len(options) - 1))
    print(heading, file=sys.stderr)
    for index, label in enumerate(options, start=1):
        print(f"  {index}. {label}", file=sys.stderr)

    def read_selection() -> int:
        while True:
            sys.stderr.write(f"Select 1-{len(options)} [{default_choice + 1}]: ")
            sys.stderr.flush()
            answer = sys.stdin.readline()
            if not answer:
                raise EOFError
            stripped = answer.strip()
            if not stripped:
                return default_choice
            if stripped.isdigit() and 1 <= (choice := int(stripped)) <= len(options):
                return choice - 1
            print(f"Enter a number from 1 to {len(options)}.", file=sys.stderr)

    try:
        return await asyncio.to_thread(read_selection)
    except (EOFError, KeyboardInterrupt):
        print(file=sys.stderr)
        raise SystemExit(CANCELLED_SIGN_IN) from None


async def prompt_secret(prompt: str) -> str:
    """Read a non-empty API key from the operator's terminal without echoing or writing to disk."""
    try:
        value = (await asyncio.to_thread(getpass.getpass, prompt, sys.stderr)).strip()
    except (EOFError, KeyboardInterrupt):
        print(file=sys.stderr)
        raise SystemExit(CANCELLED_SIGN_IN) from None
    if not value:
        raise SystemExit(CANCELLED_SIGN_IN)
    return value


async def run_isolated_or_default_sign_in(
    harness_key: str,
    sign_in_fn: Callable[[dict[str, str]], Awaitable[bool]],
    *,
    force_staged: bool = False,
    custom_label: str | None = None,
) -> bool:
    """Run `sign_in_fn(child_env)` inside a staged isolated dir or `default`, promoting on success."""
    harness_name = normalize_budget_harness_key(harness_key)
    use_staged = harness_name in ISOLATED_PROFILE_HARNESSES and (
        force_staged
        or active_account_profile_id(harness_name) == SIGNED_OUT_PROFILE_ID
        or inspect_local_harness_account(harness_name, profile_id="default").signed_in
    )
    staging_dir: Path | None = None
    try:
        if use_staged:
            staging_dir = prepare_staged_login_directory(harness_name)
            child_env = apply_harness_profile_environment(harness_name, staging_dir=staging_dir)
        else:
            child_env = apply_harness_profile_environment(harness_name, profile_id="default")
            if harness_name != "claude":
                default_harness_config_dir(harness_name).mkdir(
                    mode=0o700, parents=True, exist_ok=True
                )
        if not await sign_in_fn(child_env):
            return False
        if staging_dir is not None:
            return (
                finalize_staged_account_profile(
                    harness_name,
                    staging_dir,
                    custom_label=custom_label,
                )
                is not None
            )
        clear_profile_quota_exhaustion(harness_name, "default")
        write_active_profile_marker(harness_name, "default")
        return True
    finally:
        clear_auth_probe_cache()
        state_dir = user_state_dir()
        for name in (AUTH_PROBE_CACHE_FILENAME, "agy_headless_auth.json"):
            with suppress(OSError):
                (state_dir / name).unlink(missing_ok=True)
        if (
            staging_dir is not None
            and staging_dir.exists()
            and not (staging_dir / PROFILE_METADATA_FILENAME).is_file()
        ):
            remove_isolated_profile_storage(harness_name, staging_dir)


# -------------------------------------------------------------------------
# Internal helpers (CLI config reading and subprocess execution)
# -------------------------------------------------------------------------


def _is_agy_api_key_mode(session_directory: Path | None = None) -> bool:
    """Return whether Antigravity is running in `GEMINI_API_KEY` mode for `session_directory`."""
    from forersi.agent_runtimes.account_profiles import is_agy_adc_auth_enabled

    if is_agy_adc_auth_enabled():
        return False
    return describe_session_auth("antigravity", session_directory).mode == "api_key"


def _resolve_env_home(base_env: Mapping[str, str] | None) -> Path | None:
    """Extract an explicit home directory override from `base_env`, if present."""
    return resolve_env_home(base_env)


def _read_configured_cli_model(normalized_harness: str) -> str | None:
    """Read an explicitly configured local CLI default model without fabricating static fallbacks."""
    cfg_dir = resolve_profile_config_dir(normalized_harness)
    default_dir = default_harness_config_dir(normalized_harness)
    candidates = (cfg_dir, default_dir) if cfg_dir != default_dir else (cfg_dir,)

    if normalized_harness == "codex":
        for directory in candidates:
            if (cfg_toml := directory / "config.toml").is_file():
                with suppress(OSError, UnicodeError, tomllib.TOMLDecodeError):
                    raw = tomllib.loads(cfg_toml.read_text(encoding="utf-8")).get("model")
                    if isinstance(raw, str) and raw.strip():
                        return raw.strip()
        return None

    if normalized_harness == "claude":
        for env_key in ("ANTHROPIC_MODEL", "ANTHROPIC_DEFAULT_MODEL"):
            if value := os.environ.get(env_key, "").strip():
                return value
        for directory in candidates:
            settings = read_json_object(directory / "settings.json") or {}
            raw_env = settings.get("env")
            env_block = raw_env if isinstance(raw_env, Mapping) else {}
            for raw in (
                settings.get("model"),
                env_block.get("ANTHROPIC_MODEL"),
                env_block.get("ANTHROPIC_DEFAULT_MODEL"),
            ):
                if isinstance(raw, str) and raw.strip():
                    return raw.strip()
        return None

    if normalized_harness == "pi":
        for directory in candidates:
            settings = read_json_object(directory / "settings.json") or {}
            if def_model := str(settings.get("defaultModel") or "").strip():
                def_prov = str(settings.get("defaultProvider") or "").strip()
                return (
                    f"{def_prov}/{def_model}" if (def_prov and "/" not in def_model) else def_model
                )
        return None

    if normalized_harness == "antigravity":
        for directory in candidates:
            settings = read_json_object(directory / "settings.json") or {}
            for raw in (settings.get("model"), settings.get("defaultModel")):
                if isinstance(raw, str) and raw.strip():
                    return raw.strip()
    return None


async def _execute_auth_probe_subprocess(
    command: Sequence[str],
    *,
    environment: Mapping[str, str] | None,
    timeout_seconds: float,
) -> tuple[int, str, str]:
    """Spawn one non-interactive probe subprocess with PGID/Job isolation and guaranteed reaping."""
    process, job = await spawn_headless_tree(
        command,
        cwd=Path.cwd(),
        env=None if environment is None else dict(environment),
        stdin_mode=asyncio.subprocess.DEVNULL,
        stdout_mode=asyncio.subprocess.PIPE,
        stderr_mode=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(timeout_seconds):
            stdout, stderr = await process.communicate()
    except BaseException:
        await terminate_process_tree(process, timeout=1.0, job=job)
        raise
    finally:
        if job is not None:
            with suppress(OSError):
                job.close()
    assert process.returncode is not None
    return (
        process.returncode,
        stdout.decode("utf-8", errors="replace"),
        stderr.decode("utf-8", errors="replace"),
    )


def _stat_mtime_ns(path: Path) -> int:
    """Return `path.stat().st_mtime_ns`, or `-1` when `path` is absent or unreadable."""
    try:
        return path.stat().st_mtime_ns
    except OSError:
        return -1


def _mutate_auth_probe_cache(
    cache_file: Path,
    cache_key: str,
    entry: Mapping[str, object] | None,
) -> None:
    """Atomically update or remove `cache_key` in `auth_probe_cache.json` under an exclusive lock."""
    lock_file = cache_file.parent / f".{cache_file.name}.lock"
    try:
        with exclusive_file_lock(lock_file):
            entries = dict(read_json_object(cache_file) or {})
            if entry is not None:
                entries[cache_key] = dict(entry)
            elif cache_key in entries:
                entries.pop(cache_key, None)
            else:
                return
            write_private_text(cache_file, json.dumps(entries, separators=(",", ":")))
    except (OSError, TimeoutError) as error:
        logger.debug("Failed to persist auth probe cache {}: {}", cache_file, error)
