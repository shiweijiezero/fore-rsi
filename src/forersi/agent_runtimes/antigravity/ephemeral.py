# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Headless `agy --print` ephemeral subagent execution and native conversation cleanup."""

import asyncio
import json
import os
import subprocess
import sys
from collections.abc import Iterable, Mapping, Sequence
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from uuid import UUID

from loguru import logger

from forersi.agent_runtimes.account_profiles import (
    default_agy_installed_path,
    resolve_host_home,
)
from forersi.agent_runtimes.antigravity.telemetry.usage import (
    apply_agy_record,
    discover_agy_descendant_ids,
    find_agy_transcript,
)
from forersi.agent_runtimes.authentication import resolve_env_home
from forersi.agent_runtimes.ephemeral import (
    DEFAULT_EPHEMERAL_TIMEOUT_SECONDS,
    EphemeralSubagentError,
    EphemeralSubagentResult,
    iter_jsonl_dicts,
    run_headless_cli,
)
from forersi.agent_runtimes.installation import find_installed_cli
from forersi.agent_runtimes.isolation import (
    agy_isolated_homes_root,
    build_isolated_harness_env,
    cwd_has_repo_local_skills,
    remove_isolated_agy_home,
    stage_isolated_agy_home,
)
from forersi.agent_runtimes.usage.pricing import (
    float_field,
    int_field,
    load_pricing_overrides,
)
from forersi.agent_runtimes.usage.store import IncrementalFileLedger, TokenUsage
from forersi.agent_runtimes.usage.transcript_heritage import is_synthetic_api_error_record
from forersi.sessions.location import CONTEXT_SCOPE_ROOT_ENV, is_isolated_session_cwd
from forersi.utils.paths import agent_accessible_temp_dir
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS, wrap_windows_batch_command

from .auth_gate import (
    invalidate_agy_headless_auth,
    is_agy_session_auth_error,
)
from .customizations import materialize_agy_ephemeral_workspace
from .native_status import stage_agy_script, stage_windows_runner
from .turn_events import (
    EPHEMERAL_ALLOWED_TOOLS_ENV,
    EPHEMERAL_DENY_REASON_ENV,
    EPHEMERAL_ID_FILE_ENV,
)

__all__ = [
    "READ_ONLY_ALLOWED_TOOLS",
    "delete_agy_conversations",
    "format_agy_stream_user_input",
    "run_agy_ephemeral_subagent",
]


def format_agy_stream_user_input(prompt: str) -> str:
    """Encode a prompt as one Antigravity `stream-json` NDJSON user-turn message."""
    return json.dumps(
        {"event": "user", "message": {"role": "user", "content": prompt}},
        ensure_ascii=False,
    )


READ_ONLY_ALLOWED_TOOLS: frozenset[str] = frozenset(
    {
        "read_file",
        "view_file",
        "view_file_outline",
        "view_code_item",
        "list_dir",
        "list_directory",
        "find_by_name",
        "grep_search",
        "search_files",
        "glob",
        "grep",
        "ls",
        "find",
        "read",
        "ripgrep",
        "update_focus",
        "update_steps",
    }
)


async def run_agy_ephemeral_subagent(
    executable: Path,
    *,
    prompt: str,
    cwd: Path,
    model: str | None,
    model_args: Sequence[str],
    environment: Mapping[str, str],
    timeout_seconds: float | None = DEFAULT_EPHEMERAL_TIMEOUT_SECONDS,
    extra_directories: Sequence[Path] = (),
    skill_directories: Sequence[Path] = (),
    read_only: bool = False,
    max_cost_usd: float | None = None,
    context_scope_root: Path | None = None,
) -> EphemeralSubagentResult:
    """Execute `agy --print --output-format json` and remove transient host conversation files.

    Called by `AntigravityAgentRuntime.run_ephemeral_subagent` for `delegate_subagent(harness="agy")`
    and `forersi check` (`read_only=True`).

    Execution & cleanup flow:
        stage `.agents/hooks.json` (`SessionStart` records `conversationId`; `PreToolUse` denies
            interactive prompt forms, nested subagent/workflow tools, and when `read_only=True`
            denies all shell/write/edit mutations or all tools when `extra_directories` is empty)
            --> `run_headless_cli` (`agy --input-format stream-json --output-format stream-json`)
            --> merge stdout JSON/NDJSON + transient `transcript.jsonl` (`model` & token counts)
            --> `finally`: `delete_agy_conversations` removes `.db`/`.pb`, `brain/<uuid>`, & SQLite rows
    """
    session_ids: set[str] = set()
    host_home = resolve_host_home().resolve()
    ephemeral_homes_parent = agy_isolated_homes_root(home=host_home) / "_ephemeral"
    ephemeral_homes_parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (
        agent_accessible_temp_dir(prefix="forersi-agy-sub-") as tmp_dir,
        agent_accessible_temp_dir(prefix="home-", dir=ephemeral_homes_parent) as home_tmp_dir,
    ):
        isolated_home: Path | None = None
        cid_file = tmp_dir / "conversation.id"
        ephemeral_ws = tmp_dir / "workspace"
        settings_path = tmp_dir / "settings.json"
        staged_hook = stage_agy_script("turn_events.py")
        denied_tools = [
            "ask_question",
            "ask_permission",
            "ask_custom_permission",
            "ask_user",
            "ask_user_question",
            "invoke_subagent",
            "define_subagent",
            "manage_subagents",
            "send_message",
            "browser_subagent",
            "swarm",
            "run_workflow",
            "schedule",
        ]
        raw_extra_dirs = tuple(
            Path(item).expanduser().resolve() for item in extra_directories if Path(item).exists()
        )
        valid_skill_dirs = tuple(
            Path(item).expanduser().resolve()
            for item in skill_directories
            if (Path(item).expanduser() / "SKILL.md").is_file()
        )
        tool_matcher = ".*" if read_only else "|".join(denied_tools)

        from forersi.agent_runtimes.account_profiles import is_agy_adc_auth_enabled

        use_gemini_key = bool(
            environment.get("GEMINI_API_KEY") and not is_agy_adc_auth_enabled(environment)
        )
        has_mounted_skills, skill_access_dirs = materialize_agy_ephemeral_workspace(
            ephemeral_workspace=ephemeral_ws,
            settings_path=settings_path,
            tool_matcher=tool_matcher,
            skill_directories=valid_skill_dirs,
            read_only=read_only,
            use_gemini_api_key=use_gemini_key,
        )
        resolved_extra_dirs = tuple(
            Path(item).expanduser().resolve()
            for item in (*raw_extra_dirs, *skill_access_dirs)
            if Path(item).exists()
        )

        filtered_env = {
            key: value
            for key, value in environment.items()
            if not key.startswith("FORERSI_AGY_") and key != "FORERSI_MCP_ADDRESS_FILE"
        }
        adc_enabled = is_agy_adc_auth_enabled(filtered_env)
        if use_gemini_key:
            env = build_isolated_harness_env(
                "antigravity",
                mode="api_key",
                base_env=filtered_env,
                api_key=filtered_env.get("GEMINI_API_KEY"),
                api_key_env="GEMINI_API_KEY",
            )
            # Keep `agy` on file-backed token storage so macOS never falls back to system Keychain OAuth.
            env["AGY_CLI_FORCE_FILE_TOKEN_STORAGE"] = "true"
        else:
            env = build_isolated_harness_env("antigravity", mode="oauth", base_env=filtered_env)
            if adc_enabled:
                env["AGY_ADC_AUTH"] = filtered_env["AGY_ADC_AUTH"]
        source_home = resolve_env_home(env) or host_home
        try:
            isolated_home = stage_isolated_agy_home(
                source_home,
                home_tmp_dir,
                signed_out=use_gemini_key,
            )
            scope_root = (context_scope_root or cwd).expanduser().resolve()
            env["FORERSI_HOST_HOME"] = str(host_home)
            env[CONTEXT_SCOPE_ROOT_ENV] = str(scope_root)
            env["HOME"] = str(isolated_home)
            if os.name == "nt":
                env["USERPROFILE"] = str(isolated_home)
            env["FORERSI_AGY_PYTHON"] = sys.executable
            env["FORERSI_AGY_TURN_HOOK"] = str(staged_hook)
            env[EPHEMERAL_ID_FILE_ENV] = str(cid_file)
            has_readable_targets = bool(
                resolved_extra_dirs
                or valid_skill_dirs
                or (cwd.exists() and not is_isolated_session_cwd(cwd))
            )
            if read_only:
                env[EPHEMERAL_ALLOWED_TOOLS_ENV] = (
                    ",".join(sorted(READ_ONLY_ALLOWED_TOOLS)) if has_readable_targets else ""
                )
            if read_only and not has_readable_targets:
                env[EPHEMERAL_DENY_REASON_ENV] = (
                    "Read-only single-turn mode: all sections, schemas, and files are already "
                    "provided inline in the prompt; respond directly without calling tools."
                )
            elif read_only:
                env[EPHEMERAL_DENY_REASON_ENV] = (
                    "Read-only ephemeral mode: only read-only file inspection tools are permitted."
                )
            if os.name == "nt":
                runner_dir = str(stage_windows_runner(staged_hook.parent).parent)
                current_path = env.get("PATH", "")
                env["PATH"] = (
                    f"{runner_dir}{os.pathsep}{current_path}" if current_path else runner_dir
                )

            use_ephemeral_ws_cwd = (
                read_only or is_isolated_session_cwd(cwd) or cwd_has_repo_local_skills(cwd)
            )
            add_dir_candidates = (
                (ephemeral_ws.resolve(), cwd.resolve(), *resolved_extra_dirs)
                if (use_ephemeral_ws_cwd and cwd.exists())
                else (ephemeral_ws.resolve(), *resolved_extra_dirs)
            )
            add_dir_args: list[str] = []
            for directory in dict.fromkeys(add_dir_candidates):
                add_dir_args.extend(["--add-dir", str(directory)])
            cmd = [
                str(executable),
                "--no-server",
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--dangerously-skip-permissions",
                *([] if has_mounted_skills else ["--disable-slash-commands"]),
                *(["--sandbox"] if read_only else []),
                *add_dir_args,
                "--settings",
                str(settings_path),
                *model_args,
            ]
            effective_cwd = ephemeral_ws.resolve() if use_ephemeral_ws_cwd else cwd

            remaining_timeout: float | None = (
                float(timeout_seconds) if timeout_seconds is not None else None
            )
            budget_exceeded = False
            live_cost_usd = 0.0
            live_model = model

            def _observe_agy_budget(raw_line: str) -> bool:
                nonlocal budget_exceeded, live_cost_usd, live_model
                if max_cost_usd is None:
                    return False
                stripped = raw_line.strip()
                if not stripped.startswith("{"):
                    return False
                try:
                    event = json.loads(stripped)
                except ValueError:
                    return False
                if not isinstance(event, dict):
                    return False
                kind = event.get("event")
                if (
                    kind == "init"
                    and isinstance(init_obj := event.get("init"), dict)
                    and isinstance(raw_m := init_obj.get("model"), str)
                    and raw_m.strip()
                ):
                    live_model = raw_m.strip()
                    return False
                usage_obj = event.get("usage")
                if kind == "step_update" and isinstance(step_obj := event.get("step_update"), dict):
                    if isinstance(step_m := step_obj.get("model"), str) and step_m.strip():
                        live_model = step_m.strip()
                    if isinstance(step_usage := step_obj.get("usage"), dict):
                        usage_obj = step_usage
                if kind == "result" and isinstance(res_obj := event.get("result"), dict):
                    if isinstance(res_m := res_obj.get("model"), str) and res_m.strip():
                        live_model = res_m.strip()
                    raw_total_usd = float_field(res_obj, "total_cost_usd")
                    if raw_total_usd > 0.0:
                        live_cost_usd = max(live_cost_usd, raw_total_usd)
                        if live_cost_usd > max_cost_usd:
                            budget_exceeded = True
                            return True
                    usage_obj = res_obj.get("usage")
                if isinstance(usage_obj, dict):
                    from forersi.agent_runtimes.usage.pricing import estimate_call_cost

                    inp = max(0, int_field(usage_obj, "input_tokens"))
                    cr = max(0, int_field(usage_obj, "cache_read_tokens"))
                    cw = max(0, int_field(usage_obj, "cache_write_tokens"))
                    out = max(0, int_field(usage_obj, "output_tokens"))
                    if inp + cr + cw + out > 0:
                        step_cost, priced = estimate_call_cost(
                            live_model,
                            input_tokens=inp,
                            cache_read_tokens=cr,
                            cache_write_tokens=cw,
                            output_tokens=out,
                            peak_input_tokens=inp + cr + cw,
                        )
                        if priced:
                            if kind == "result":
                                live_cost_usd = max(live_cost_usd, step_cost)
                            else:
                                live_cost_usd += step_cost
                            if live_cost_usd > max_cost_usd:
                                budget_exceeded = True
                                return True
                return False

            stdout, stderr, code, timed_out = await run_headless_cli(
                cmd,
                cwd=effective_cwd,
                stdin_text=format_agy_stream_user_input(prompt),
                env=env,
                timeout_seconds=remaining_timeout,
                stop_on_stdout_line=_observe_agy_budget if max_cost_usd is not None else None,
            )
            session_ids.update(read_hook_conversation_id(cid_file))
            parsed, json_cid, error_detail = parse_agy_ephemeral_output(
                stdout,
                stderr=stderr,
                returncode=code,
                fallback_model=model,
                hook_conversation_ids=tuple(session_ids),
            )
            if json_cid is not None:
                session_ids.add(json_cid)
        finally:
            # Stage: Remove transient `agy` `.db`, `brain/`, summary rows, and isolated home links.
            session_ids.update(read_hook_conversation_id(cid_file))
            await asyncio.to_thread(delete_agy_conversations, session_ids)
            if isolated_home is not None:
                remove_isolated_agy_home(isolated_home)

    if budget_exceeded:
        return replace(parsed, budget_exceeded=True)
    if timed_out:
        return replace(parsed, timed_out=True)
    if error_detail is not None:
        if is_agy_session_auth_error(error_detail):
            invalidate_agy_headless_auth(executable, environment=env)
        raise EphemeralSubagentError(
            f"Ephemeral `agy -p` returned an error: {error_detail}",
            partial_result=parsed,
        )
    if code != 0:
        detail = (stderr or stdout).strip()[-1200:] or f"exit status {code}"
        if is_agy_session_auth_error(detail):
            invalidate_agy_headless_auth(executable, environment=env)
        raise EphemeralSubagentError(
            f"Ephemeral `agy -p` failed: {detail}",
            partial_result=parsed,
        )
    return parsed


def _run_native_agy_conversations_clean(
    executable: Path,
    session_ids: Sequence[str],
    *,
    home_dir: Path,
) -> None:
    """Invoke native `agy conversations clean --yes <ids...>` scoped to `home_dir`."""
    if not session_ids:
        return
    clean_env = dict(os.environ)
    clean_env["HOME"] = str(home_dir)
    if os.name == "nt":
        clean_env["USERPROFILE"] = str(home_dir)
    with suppress(OSError, subprocess.SubprocessError):
        subprocess.run(
            wrap_windows_batch_command(
                [str(executable), "conversations", "clean", "--yes", *session_ids]
            ),
            env=clean_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=15.0,
            check=False,
            creationflags=BACKGROUND_PROCESS_FLAGS,
        )


def delete_agy_conversations(
    raw_session_ids: Iterable[str],
    *,
    agy_dir: Path | None = None,
) -> None:
    """Delete Antigravity conversations via native `agy conversations clean`, with file fallback for skipped/killed stubs."""
    # Break import cycle with `.record_file` -> `.usage`.
    from forersi.agent_runtimes.antigravity.telemetry.record_file import (
        iter_agy_profile_store_roots,
        remove_agy_brain_entry,
    )

    session_ids: set[str] = set()
    for raw_id in raw_session_ids:
        with suppress(ValueError):
            session_ids.add(str(UUID(str(raw_id).strip())))
    if not session_ids:
        return
    session_ids.update(discover_agy_descendant_ids(tuple(session_ids), agy_dir=agy_dir))

    host_home = resolve_host_home()
    native_root = host_home / ".gemini"
    store_roots: list[Path] = [
        *(native_root / store for store in ("antigravity-cli", "antigravity")),
        *iter_agy_profile_store_roots(),
    ]
    agy_exe = find_installed_cli("agy", default_agy_installed_path())
    if agy_exe is not None:
        # Delegate normal conversation deletion (including `conversation_summaries.db` rows)
        # to native `agy conversations clean --yes` for each home owning matching files.
        native_cli_store = native_root / "antigravity-cli"
        matching_default = [
            sid
            for sid in sorted(session_ids)
            if (native_cli_store / "brain" / sid).exists()
            or any(
                (native_cli_store / "conversations" / f"{sid}{sfx}").is_file()
                for sfx in (".pb", ".db")
            )
        ]
        if matching_default:
            _run_native_agy_conversations_clean(agy_exe, matching_default, home_dir=host_home)

    # Fallback file cleanup for conversations skipped by `agy conversations clean` (e.g. SIGKILLed
    # mid-turn with `CASCADE_RUN_STATUS_RUNNING`), isolated profile stores, or absent `agy` CLI.
    for store_root in store_roots:
        conv_root = store_root / "conversations"
        for session_id in session_ids:
            for suffix in (".pb", ".db", ".db-wal", ".db-shm"):
                conv_file = conv_root / f"{session_id}{suffix}"
                try:
                    conv_file.unlink(missing_ok=True)
                except OSError as error:
                    logger.debug("Failed to unlink agy conversation file {}: {}", conv_file, error)
            remove_agy_brain_entry(store_root / "brain" / session_id)


def parse_agy_ephemeral_output(
    stdout: str,
    *,
    stderr: str = "",
    returncode: int = 0,
    fallback_model: str | None = None,
    hook_conversation_ids: Sequence[str] = (),
) -> tuple[EphemeralSubagentResult, str | None, str | None]:
    """Parse `agy --print --output-format json` stdout and any transient `transcript.jsonl`."""
    import math

    from forersi.agent_runtimes.usage.pricing import estimate_call_cost

    raw_text = stdout.strip()
    parsed: dict[str, object] | None = None
    stream_init_model: str | None = None
    json_cid: str | None = None
    stream_tool_or_step_events = 0
    stream_peak_prompt = 0
    for loaded_line in iter_jsonl_dicts(raw_text):
        if json_cid is None and isinstance(raw_line_cid := loaded_line.get("conversation_id"), str):
            with suppress(ValueError):
                json_cid = str(UUID(raw_line_cid.strip()))
        event_kind = loaded_line.get("event")
        if (
            event_kind == "init"
            and isinstance(init_obj := loaded_line.get("init"), dict)
            and isinstance(raw_model := init_obj.get("model"), str)
            and raw_model.strip()
        ):
            stream_init_model = raw_model.strip()
        elif event_kind in ("tool_use", "tool_call", "tool_result"):
            stream_tool_or_step_events += 1
        elif event_kind in ("message", "assistant", "step", "planner_response") and isinstance(
            step_usage := loaded_line.get("usage"), dict
        ):
            step_prompt = (
                max(0, int_field(step_usage, "input_tokens"))
                + max(0, int_field(step_usage, "cache_read_tokens"))
                + max(0, int_field(step_usage, "cache_write_tokens"))
            )
            stream_peak_prompt = max(stream_peak_prompt, step_prompt)
    for candidate in (raw_text, *(reversed(raw_text.splitlines()))):
        stripped = candidate.strip()
        if not stripped.startswith("{"):
            continue
        try:
            loaded = json.loads(stripped)
        except ValueError:
            continue
        if isinstance(loaded, dict):
            if loaded.get("event") == "result" and isinstance(loaded.get("result"), dict):
                parsed = loaded["result"]
                if json_cid is None and isinstance(
                    raw_outer_cid := loaded.get("conversation_id"), str
                ):
                    with suppress(ValueError):
                        json_cid = str(UUID(raw_outer_cid.strip()))
                break
            if "event" not in loaded:
                parsed = loaded
                break

    if parsed is not None and isinstance(raw_cid := parsed.get("conversation_id"), str):
        with suppress(ValueError):
            json_cid = str(UUID(raw_cid.strip()))

    candidate_cids = tuple(dict.fromkeys(cid for cid in (json_cid, *hook_conversation_ids) if cid))
    tp_model, tp_text, tp_in, tp_cr, tp_cw, tp_out, tp_cost, tp_is_priced, tp_peak, tp_rounds = (
        read_agy_ephemeral_transcripts(
            candidate_cids,
            fallback_model=stream_init_model or fallback_model,
        )
    )

    if parsed is None:
        fallback_out = tp_text or raw_text
        missing_result_error = (
            ((stderr or raw_text).strip()[-1200:] or f"exit status {returncode}")
            if returncode != 0
            else None
        )
        return (
            EphemeralSubagentResult(
                harness="agy",
                model=tp_model or stream_init_model or fallback_model,
                output=fallback_out,
                input_tokens=tp_in,
                cache_read_tokens=tp_cr,
                cache_write_tokens=tp_cw,
                output_tokens=tp_out,
                completed_rounds=tp_rounds,
                accumulated_cost_usd=tp_cost,
                is_priced=tp_is_priced,
                peak_input_tokens=tp_peak if tp_peak > 0 else None,
            ),
            json_cid,
            missing_result_error,
        )

    status_str = str(parsed.get("status") or "").strip().upper()
    error_detail: str | None = None
    if (
        parsed.get("is_error") is True
        or (status_str and status_str != "SUCCESS")
        or parsed.get("error")
    ):
        error_detail = str(
            parsed.get("error") or parsed.get("response") or parsed.get("result") or raw_text
        ).strip()

    detected_model = fallback_model
    if isinstance(parsed.get("model"), str) and str(parsed["model"]).strip():
        detected_model = str(parsed["model"]).strip()
    elif tp_model:
        detected_model = tp_model
    elif stream_init_model:
        detected_model = stream_init_model

    usage = parsed.get("usage") if isinstance(parsed.get("usage"), dict) else {}
    assert isinstance(usage, dict)
    raw_cost = float_field(parsed, "total_cost_usd", float_field(usage, "cost_usd"))
    provider_cost = raw_cost if raw_cost > 0.0 else None
    used_transcript_ledger = (tp_in + tp_cr + tp_cw + tp_out) > 0
    if used_transcript_ledger:
        inp, cr, cw, out = tp_in, tp_cr, tp_cw, tp_out
        acc_cost = tp_cost
        acc_priced = tp_is_priced
        peak_input = tp_peak if tp_peak > 0 else None
        rounds = tp_rounds
    else:
        # Both `transcript.jsonl` and `agy --print` JSON report non-cached `input_tokens`
        # disjoint from `cache_read_tokens` / `cache_write_tokens`, and `output_tokens`
        # already includes `thinking_tokens`.
        inp = max(0, int_field(usage, "input_tokens"))
        cr = max(0, int_field(usage, "cache_read_tokens"))
        cw = max(0, int_field(usage, "cache_write_tokens"))
        out = max(0, int_field(usage, "output_tokens"))
        reported_rounds = max(
            int_field(parsed, "num_turns"),
            int_field(parsed, "turns"),
            int_field(parsed, "steps"),
            int_field(usage, "turns"),
            int_field(usage, "steps"),
            (stream_tool_or_step_events + 1) if stream_tool_or_step_events > 0 else 1,
        )
        rounds = max(1, reported_rounds)
        total_in = inp + cr + cw
        explicit_peak = max(
            stream_peak_prompt,
            int_field(usage, "peak_input_tokens"),
            int_field(usage, "max_input_tokens"),
        )
        if explicit_peak > 0:
            peak_input = min(total_in, explicit_peak) if total_in > 0 else explicit_peak
        elif rounds > 1 and total_in > 0:
            peak_input = math.ceil(total_in / rounds)
        else:
            peak_input = total_in if total_in > 0 else None
        if provider_cost is None and (total_in + out) > 0:
            acc_cost, acc_priced = estimate_call_cost(
                detected_model,
                input_tokens=inp,
                cache_read_tokens=cr,
                cache_write_tokens=cw,
                output_tokens=out,
                peak_input_tokens=peak_input,
            )
        else:
            acc_cost = None
            acc_priced = True

    response_raw = parsed.get("response") if "response" in parsed else parsed.get("result")
    output_text = str(response_raw or "").strip() or tp_text
    return (
        EphemeralSubagentResult(
            harness="agy",
            model=detected_model,
            output=output_text,
            input_tokens=max(0, inp),
            cache_read_tokens=max(0, cr),
            cache_write_tokens=max(0, cw),
            output_tokens=max(0, out),
            provider_cost_usd=provider_cost,
            completed_rounds=rounds,
            accumulated_cost_usd=acc_cost,
            is_priced=acc_priced,
            peak_input_tokens=peak_input,
        ),
        json_cid,
        error_detail,
    )


def read_agy_ephemeral_transcripts(
    conversation_ids: Sequence[str],
    *,
    fallback_model: str | None = None,
) -> tuple[str | None, str, int, int, int, int, float | None, bool, int, int]:
    """Read model, assistant text, and deduplicated ledger usage from transient `agy` transcripts."""
    pricing_overrides = load_pricing_overrides()
    detected_model: str | None = None
    texts: list[str] = []
    total_usage = TokenUsage()
    peak_prompt = 0
    total_rounds = 0
    for cid in conversation_ids:
        tp = find_agy_transcript(cid)
        if tp is None:
            continue
        try:
            raw_content = tp.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        ledger = IncrementalFileLedger(
            "agy",
            pricing_overrides,
            initial_model=fallback_model,
            conversation_key=f"agy:{cid}",
        )
        step_texts: dict[object, str] = {}
        for entry in iter_jsonl_dicts(raw_content):
            ledger.line_index += 1
            apply_agy_record(ledger, entry)
            if (
                entry.get("type") == "PLANNER_RESPONSE"
                and not is_synthetic_api_error_record(entry)
                and isinstance(entry.get("content"), str)
                and (clean_text := str(entry["content"]).strip())
            ):
                step_key = (
                    entry.get("step_index", ledger.line_index),
                    entry.get("created_at", ledger.line_index),
                )
                step_texts[step_key] = clean_text
        if ledger.current_model:
            detected_model = ledger.current_model
        snap = ledger.snapshot()
        peak_prompt = max(peak_prompt, snap.prompt_trace.peak_prompt_tokens)
        total_rounds += snap.prompt_trace.call_count
        texts.extend(step_texts.values())
        for model_usage in ledger.by_model.values():
            total_usage = total_usage.add(model_usage)
    has_ledger_usage = total_usage.total_tokens > 0 or total_usage.cost_usd > 0.0
    return (
        detected_model,
        "\n\n".join(texts),
        total_usage.input_tokens,
        total_usage.cache_read_tokens,
        total_usage.cache_write_tokens,
        total_usage.output_tokens,
        total_usage.cost_usd if has_ledger_usage else None,
        total_usage.unpriced_tokens == 0,
        peak_prompt,
        total_rounds,
    )


def read_hook_conversation_id(cid_file: Path) -> set[str]:
    """Return normalized UUIDs written to `cid_file` by the `SessionStart` hook, if any."""
    if not cid_file.is_file():
        return set()
    with suppress(OSError, ValueError):
        return {str(UUID(cid_file.read_text(encoding="utf-8").strip()))}
    return set()
