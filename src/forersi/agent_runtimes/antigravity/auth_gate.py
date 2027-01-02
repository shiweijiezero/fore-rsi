# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Antigravity pre-session authentication probes, model-catalog cache, and reactive 401 detection.

Keeps authentication checks strictly off the per-turn hot path:
  - Pre-session startup (`ensure_agy_cli_authenticated`, `can_open_agy_standby`) probes
    credentials once (cached via credential file mtimes) and caches the `agy models` table.
  - Headless and ephemeral turns launch directly with zero pre-flight CLI spawns or file locks,
    invoking `is_agy_session_auth_error` + `invalidate_agy_headless_auth` reactively only when a
    turn actually fails with a genuine `401` / expired-session error.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path

from loguru import logger

from forersi.agent_runtimes.account_profiles import (
    SIGNED_OUT_PROFILE_ID,
    CredentialMode,
    active_account_profile_id,
    agy_profile_credential_paths,
    apply_harness_profile_environment,
    default_agy_installed_path,
    default_harness_config_dir,
    describe_session_auth,
    invalidate_stat_cached_json,
    is_agy_adc_auth_enabled,
    is_lock_timeout_detail,
    probe_and_configure_session_api_keys,
    probe_session_api_key_pool,
    probe_session_oauth_pool_login,
    read_stat_cached_json,
    resolve_profile_config_dir,
    state_root_for_home,
)
from forersi.agent_runtimes.authentication import (
    AUTH_PROBE_CACHE_FILENAME,
    CANCELLED_SIGN_IN,
    cached_account_auth_probe,
    prompt_login_choice,
    prompt_secret,
    resolve_env_home,
    run_auth_probe,
    run_interactive_login,
    run_isolated_or_default_sign_in,
)
from forersi.agent_runtimes.installation import find_installed_cli, resolve_cli_executable
from forersi.agent_runtimes.isolation import build_isolated_harness_env
from forersi.config import user_state_dir
from forersi.utils.paths import exclusive_file_lock, write_private_text

from .acp import check_auth_method

__all__ = [
    "can_open_agy_standby",
    "default_agy_installed_path",
    "ensure_agy_cli_authenticated",
    "invalidate_agy_headless_auth",
    "is_agy_session_auth_error",
    "read_cached_agy_models",
    "run_agy_interactive_sign_in",
]

AGY_HEADLESS_AUTH_STATE_FILENAME = "agy_headless_auth.json"

_AGY_SESSION_AUTH_ERROR_RE = re.compile(
    r"authentication[_ ](?:error|failed(?:\s+or\s+timed\s+out)?|required|unavailable)"
    r"|\bauth\s+timed\s+out\b|token[_ ]expired|not logged in(?:to)?"
    r"|\b(?:unauthorized|unauthenticated)\b|re-authenticate|please sign in|sign in again",
    re.IGNORECASE,
)
_MODELS_ROW_RE = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._/-]*)(?:\t|\s{2,})(.+?)\s*$")
_ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
_HEADER_TOKENS: frozenset[str] = frozenset({"id", "model", "models", "name", "display"})


def invalidate_agy_headless_auth(
    executable: Path | None = None,
    *,
    environment: Mapping[str, str] | None = None,
) -> None:
    """Clear cached auth-probe readiness after a genuine mid-turn 401 / expired-session failure."""
    _ = executable, environment
    with suppress(OSError):
        (user_state_dir() / AUTH_PROBE_CACHE_FILENAME).unlink(missing_ok=True)


def is_agy_session_auth_error(detail: str | None) -> bool:
    """Return whether `detail` indicates a genuine expired/missing sign-in (never a lock timeout #86)."""
    if not detail or is_lock_timeout_detail(detail):
        return False
    return bool(_AGY_SESSION_AUTH_ERROR_RE.search(detail))


def parse_agy_models_table(stdout: str) -> tuple[tuple[str, str], ...]:
    """Parse `(model_id, display_name)` rows from `agy models` stdout."""
    rows: list[tuple[str, str]] = []
    seen: set[str] = set()
    for raw in stdout.split("\n"):
        cleaned = _ANSI_RE.sub("", raw.rstrip("\r").rsplit("\r", 1)[-1]).strip()
        if not cleaned or (m := _MODELS_ROW_RE.match(cleaned)) is None:
            continue
        mid, disp = m.group(1).strip(), " ".join(m.group(2).split())
        if mid.lower() in _HEADER_TOKENS or not any(ch in mid for ch in "-./0123456789"):
            continue
        if (low := mid.lower()) not in seen:
            seen.add(low)
            rows.append((mid, disp))
    return tuple(rows)


def read_cached_agy_models(
    *, environment: Mapping[str, str] | None = None, home: Path | None = None
) -> tuple[tuple[str, str], ...]:
    """Read the freshest cached `(model_id, display_name)` list from `agy_headless_auth.json`."""
    state = _read_auth_state(home=home)
    if not state:
        return ()
    pref_dir = (
        os.path.normcase(str(_resolve_cli_dir(environment)))
        if environment is not None
        else os.path.normcase(str(resolve_profile_config_dir("antigravity", home=home)))
    )
    cands: list[tuple[int, float, tuple[tuple[str, str], ...]]] = []
    for key, entry in state.items():
        if not isinstance(entry, Mapping) or entry.get("status") != "ok":
            continue
        raw_m = entry.get("models")
        if not isinstance(raw_m, list) or not raw_m:
            continue
        parsed = tuple(
            (it[0].strip(), " ".join(it[1].split()))
            for it in raw_m
            if isinstance(it, list | tuple)
            and len(it) == 2
            and isinstance(it[0], str)
            and isinstance(it[1], str)
            and it[0].strip()
        )
        if parsed:
            va = entry.get("verified_at")
            cands.append(
                (
                    1 if key.endswith(f"::{pref_dir}") else 0,
                    float(va) if isinstance(va, int | float) else 0.0,
                    parsed,
                )
            )
    if not cands:
        return ()
    cands.sort(key=lambda x: (x[0], x[1]), reverse=True)
    return cands[0][2]


def _write_agy_models_cache(
    executable: Path,
    *,
    environment: Mapping[str, str] | None = None,
    models: Sequence[tuple[str, str]] = (),
) -> None:
    """Persist startup-discovered `agy models` rows so slug validation stays offline."""
    if not models:
        return
    sfile = user_state_dir() / AGY_HEADLESS_AUTH_STATE_FILENAME
    key = _auth_key(executable, environment)
    with suppress(OSError):
        sfile.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with exclusive_file_lock(sfile.with_suffix(".state.lock")):
            raw = json.loads(sfile.read_text(encoding="utf-8")) if sfile.is_file() else {}
            state = raw if isinstance(raw, dict) else {}
            state[key] = {
                "status": "ok",
                "verified_at": time.time(),
                "models": [[mid, lbl] for mid, lbl in models],
            }
            write_private_text(sfile, json.dumps(state, separators=(",", ":")) + "\n")
            invalidate_stat_cached_json(sfile)


def configured_agy_model_provider(home: Path | None = None) -> str | None:
    """Read `modelProvider` from the active Antigravity profile's `settings.json` if configured."""
    raw = read_stat_cached_json(
        resolve_profile_config_dir("antigravity", home=home) / "settings.json"
    )
    prov = raw.get("modelProvider") if isinstance(raw, Mapping) else None
    return prov if isinstance(prov, str) else None


async def has_agy_account_login(
    executable: Path, *, environment: Mapping[str, str] | None = None
) -> bool:
    """Return whether `agy login --status` succeeds for the active or supplied Antigravity profile."""
    if environment is None and (
        await asyncio.to_thread(active_account_profile_id, "antigravity") == SIGNED_OUT_PROFILE_ID
    ):
        return False
    clean = (
        build_isolated_harness_env("antigravity", mode="quota_probe", base_env=environment)
        if environment is not None
        else await asyncio.to_thread(
            apply_harness_profile_environment,
            "antigravity",
            os.environ,
            isolation_mode="quota_probe",
        )
    )
    cli_dir = _resolve_cli_dir(clean)
    is_def = True
    with suppress(OSError):
        is_def = cli_dir.resolve() == default_harness_config_dir("antigravity").resolve()
    watched = (*agy_profile_credential_paths(cli_dir, is_default=is_def), cli_dir / "settings.json")

    async def probe() -> bool:
        status_rc, _, _ = await run_auth_probe(
            [str(executable), "login", "--status"], environment=clean
        )
        if status_rc != 0:
            return False
        with suppress(OSError, TimeoutError):
            rc, out, err = await run_auth_probe([str(executable), "models"], environment=clean)
            if rc == 0 and "Error:" not in out and "Error:" not in err:
                await asyncio.to_thread(
                    _write_agy_models_cache,
                    executable,
                    environment=clean,
                    models=parse_agy_models_table(out),
                )
        return True

    return await cached_account_auth_probe(
        "agy:default" if is_def else f"agy:{cli_dir.name}", executable, watched, probe
    )


async def can_open_agy_standby(
    *, model: str | None = None, session_dir: Path | None = None
) -> bool:
    """Return non-interactively whether `agy` is installed and authenticated for standby."""
    if (exe := find_installed_cli("agy", default_agy_installed_path())) is None:
        return False
    try:
        snap = describe_session_auth("antigravity", session_dir, default_model=model)
        if snap.mode == CredentialMode.DEFAULT and is_agy_adc_auth_enabled():
            return await check_auth_method(exe, os.environ, method_id="agent-platform")
        if snap.mode == CredentialMode.API_KEY:
            rep = await probe_session_api_key_pool(
                "antigravity",
                session_dir,
                default_model=model,
                use_cache=True,
                persist_quarantine=True,
            )
            if rep.quarantined_verdicts and rep.healthy_entries:
                logger.warning("{}", rep.format_quarantine_notice(is_zh=False))
            return bool(rep.healthy_entries)
        return await _has_session_agy_login(exe, session_dir=session_dir, model=model)
    except (OSError, TimeoutError, RuntimeError, SystemExit):
        return False


async def ensure_agy_cli_authenticated(
    executable: Path, *, model: str | None = None, session_dir: Path | None = None
) -> None:
    """Verify Antigravity credentials on the foreground TTY before starting or resuming a session."""
    snap = describe_session_auth("antigravity", session_dir, default_model=model)
    if snap.mode == CredentialMode.DEFAULT and is_agy_adc_auth_enabled():
        if not await check_auth_method(executable, os.environ, method_id="agent-platform"):
            if (gcloud := resolve_cli_executable("gcloud")) is None:
                raise SystemExit("forersi: AGY_ADC_AUTH=true requires gcloud ADC login.")
            await prompt_login_choice(
                "Antigravity ADC authentication (AGY_ADC_AUTH=true) is not configured:",
                ("Sign in with gcloud auth application-default login",),
            )
            if await run_interactive_login(
                [str(gcloud), "auth", "application-default", "login"]
            ) != 0 or not await check_auth_method(
                executable, os.environ, method_id="agent-platform"
            ):
                raise SystemExit(CANCELLED_SIGN_IN)
        return
    if snap.mode == CredentialMode.API_KEY:
        rep = await probe_session_api_key_pool(
            "antigravity", session_dir, default_model=model, use_cache=True, persist_quarantine=True
        )
        if not rep.healthy_entries:
            raise SystemExit(f"forersi: {rep.format_failure_summary(is_zh=False)}")
        if rep.quarantined_verdicts:
            logger.warning("{}", rep.format_quarantine_notice(is_zh=False))
        return
    if await _has_session_agy_login(executable, session_dir=session_dir, model=model):
        return
    if configured_agy_model_provider() == "gemini" and snap.mode != "oauth":
        entered = await prompt_secret(
            "Antigravity settings.json selects modelProvider='gemini'. Enter GEMINI_API_KEY: "
        )
        await _verify_and_bind_interactive_key(entered, session_dir=session_dir, model=model)
        return
    choice = await prompt_login_choice(
        "Antigravity is not signed in. Choose how to authenticate:",
        (
            "Sign in with Google / Gemini Enterprise account",
            "Enter GEMINI_API_KEY(s) for this session",
        ),
    )
    if choice == 0:
        if not await run_isolated_or_default_sign_in(
            "antigravity", lambda env: run_agy_interactive_sign_in(executable, environment=env)
        ):
            raise SystemExit(CANCELLED_SIGN_IN)
    else:
        entered = await prompt_secret("GEMINI_API_KEY (comma/space-separated for multiple): ")
        await _verify_and_bind_interactive_key(entered, session_dir=session_dir, model=model)


async def run_agy_interactive_sign_in(executable: Path, *, environment: dict[str, str]) -> bool:
    """Run interactive `agy login` scoped to `environment` and verify file-backed credentials."""
    penv = build_isolated_harness_env("antigravity", mode="quota_probe", base_env=environment)
    login_args = ["login"]
    with suppress(OSError, TimeoutError):
        if (
            await run_auth_probe(
                [str(executable), "login", "--help"], environment=penv, timeout_seconds=5.0
            )
        )[0] != 0:
            login_args = ["acp", "--login"]
    if await run_interactive_login([str(executable), *login_args], environment=penv) != 0:
        return False
    return await has_agy_account_login(executable, environment=penv)


# -------------------------------------------------------------------------
# Internal helpers
# -------------------------------------------------------------------------


async def _has_session_agy_login(
    executable: Path, *, session_dir: Path | None, model: str | None
) -> bool:
    async def _probe_one(profile_id: str | None) -> bool:
        if profile_id is None:
            return await has_agy_account_login(executable)
        env = await asyncio.to_thread(
            apply_harness_profile_environment,
            "antigravity",
            os.environ,
            profile_id=profile_id,
            isolation_mode="quota_probe",
        )
        return await has_agy_account_login(executable, environment=env)

    return await probe_session_oauth_pool_login(
        "antigravity", session_dir, model=model, probe_profile=_probe_one
    )


async def _verify_and_bind_interactive_key(
    raw_keys: str, *, session_dir: Path | None, model: str | None
) -> None:
    if session_dir is not None:
        try:
            rep = await probe_and_configure_session_api_keys(
                "antigravity", session_dir, raw_keys, default_model=model
            )
        except ValueError as err:
            raise SystemExit(f"forersi: {err}") from None
        if rep.quarantined_verdicts:
            logger.warning("{}", rep.format_quarantine_notice(is_zh=False))
        return
    os.environ["GEMINI_API_KEYS"] = raw_keys
    rep = await probe_session_api_key_pool(
        "antigravity", None, default_model=model, use_cache=False, persist_quarantine=False
    )
    if not rep.healthy_entries:
        os.environ.pop("GEMINI_API_KEYS", None)
        raise SystemExit(f"forersi: {rep.format_failure_summary(is_zh=False)}")
    os.environ["GEMINI_API_KEYS"] = ",".join(e.raw_token for e in rep.healthy_entries)


def _read_auth_state(*, home: Path | None = None) -> dict[str, object]:
    base = state_root_for_home(home) if home is not None else user_state_dir()
    raw = read_stat_cached_json(base / AGY_HEADLESS_AUTH_STATE_FILENAME)
    return dict(raw) if isinstance(raw, Mapping) else {}


def _resolve_cli_dir(environment: Mapping[str, str] | None) -> Path:
    if (env_home := resolve_env_home(environment)) is not None:
        cand = env_home / ".gemini" / "antigravity-cli"
        with suppress(OSError):
            return cand.resolve()
        return cand
    res = resolve_profile_config_dir("antigravity")
    with suppress(OSError):
        return res.resolve()
    return res


def _auth_key(executable: Path, environment: Mapping[str, str] | None = None) -> str:
    try:
        enorm = os.path.normcase(str(executable.resolve()))
    except OSError:
        enorm = os.path.normcase(str(executable))
    return f"{enorm}::{os.path.normcase(str(_resolve_cli_dir(environment)))}"
