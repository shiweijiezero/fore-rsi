# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Cross-platform Kitty-PNG GPU host terminal detection and desktop window handoff."""

from __future__ import annotations

import os
import shlex
import shutil
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path

from forersi.ui.tui.macos_bundle import (
    apple_terminal_font_size,
    calling_terminal_is_light,
    ensure_forersi_ghostty_bundle,
    ghostty_configured_keys,
    resolve_forersi_macos_icon,
)
from forersi.ui.tui.tui_runner import inside_forersi_pane

__all__ = ["can_handoff_to_gpu_terminal", "maybe_handoff_to_gpu_terminal"]

PREFERRED_MACOS_GPU_TERMINALS = (
    ("ghostty", "Ghostty.app"),
    ("kitty", "kitty.app"),
    ("wezterm", "WezTerm.app"),
)
PREFERRED_LINUX_GPU_TERMINALS = (
    ("ghostty", ("ghostty",), "Ghostty"),
    ("kitty", ("kitty",), "Kitty"),
    ("wezterm", ("wezterm-gui", "wezterm"), "WezTerm"),
)
KITTY_GRAPHICS_TERM_PROGRAMS = frozenset({"ghostty", "kitty", "wezterm"})
OUTER_MUX_ENV_KEYS = ("TMUX", "TMUX_PANE", "STY", "ZELLIJ", "ZELLIJ_SESSION_NAME")
OUTER_WRAPPER_ENV_KEYS = frozenset(
    {
        *OUTER_MUX_ENV_KEYS,
        "WT_SESSION",
        "WT_PROFILE_ID",
        "VSCODE_PID",
        "VSCODE_IPC_HOOK_CLI",
        "VSCODE_GIT_IPC_HANDLE",
        "CURSOR_TRACE_ID",
    }
)
CALLING_HOST_ENV_KEYS = frozenset(
    {
        *OUTER_WRAPPER_ENV_KEYS,
        "TERM",
        "TERM_PROGRAM",
        "TERM_PROGRAM_VERSION",
        "TERM_SESSION_ID",
        "TERM_FEATURES",
        "TERMINFO",
        "TERMINFO_DIRS",
        "TERMCAP",
        "COLORFGBG",
        "COLORTERM",
        "LC_TERMINAL",
        "LC_TERMINAL_VERSION",
        "COLUMNS",
        "LINES",
        "ELECTRON_RUN_AS_NODE",
        "__CFBundleIdentifier",
        "__CF_USER_TEXT_ENCODING",
        "XPC_SERVICE_NAME",
        "XPC_FLAGS",
        "SECURITYSESSIONID",
        "Apple_PubSub_Socket_Render",
        "SHLVL",
        "PWD",
        "OLDPWD",
        "_",
    }
)
_CALLING_HOST_ENV_PREFIXES: tuple[str, ...] = (
    "VSCODE_",
    "GHOSTTY_",
    "KITTY_",
    "WEZTERM_",
    "ITERM_",
)
_MACOS_FORWARDED_ENV_KEYS: frozenset[str] = frozenset(
    {
        "PATH",
        "VIRTUAL_ENV",
        "CONDA_PREFIX",
        "CONDA_DEFAULT_ENV",
        "PYTHONPATH",
        "PYTHONUTF8",
        "SSH_AUTH_SOCK",
        "TMPDIR",
        "LANG",
        "TZ",
        "TEXTUAL_THEME",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "NO_PROXY",
        "CURL_CA_BUNDLE",
    }
)
_MACOS_FORWARDED_ENV_PREFIXES: tuple[str, ...] = (
    "FORERSI_",
    "FRSI_",
    "CODEX_",
    "CLAUDE_",
    "PI_",
    "ANTIGRAVITY_",
    "AGY_",
    "OPENAI_",
    "ANTHROPIC_",
    "GEMINI_",
    "GOOGLE_",
    "AZURE_",
    "AWS_",
    "VERTEX_",
    "DEEPSEEK_",
    "OPENROUTER_",
    "MISTRAL_",
    "COHERE_",
    "GROQ_",
    "XAI_",
    "TOGETHER_",
    "FIREWORKS_",
    "BEDROCK_",
    "HF_",
    "HUGGING_FACE_",
    "MODELSCOPE_",
    "WANDB_",
    "LITELLM_",
    "OLLAMA_",
    "XDG_",
    "UV_",
    "LC_",
    "SSL_",
    "REQUESTS_",
    "NODE_",
    "GITHUB_",
    "GH_",
)
_MACOS_FORWARDED_ENV_SUFFIXES: tuple[str, ...] = (
    "_API_KEY",
    "_KEY",
    "_TOKEN",
    "_SECRET",
    "_PASSWORD",
    "_PASSWD",
    "_CREDENTIAL",
    "_CREDENTIALS",
    "_BASE_URL",
    "_API_BASE",
    "_API_URL",
    "_ENDPOINT",
    "_PROXY",
    "_ORG",
    "_ORGANIZATION",
    "_PROJECT",
    "_MODEL",
    "_REGION",
    "_AUTH",
)


def _is_calling_host_env_key(key: str) -> bool:
    """Return `True` for outer terminal, IDE wrapper, LaunchServices, or transient shell vars."""
    return key in CALLING_HOST_ENV_KEYS or key.startswith(_CALLING_HOST_ENV_PREFIXES)


def _should_forward_macos_env_key(key: str) -> bool:
    """Select runtime, provider, proxy, and credential env vars without copying shell bloat into argv."""
    upper_key = key.upper()
    return (
        upper_key in _MACOS_FORWARDED_ENV_KEYS
        or upper_key.startswith(_MACOS_FORWARDED_ENV_PREFIXES)
        or upper_key.endswith(_MACOS_FORWARDED_ENV_SUFFIXES)
        or "_AUTH_" in upper_key
    )


def _macos_preserved_env_assignments(child_env: Mapping[str, str]) -> list[str]:
    """Format valid runtime and credential `KEY=VALUE` pairs for macOS `open -na` / `osascript`."""
    assignments: list[str] = []
    for key in sorted(child_env):
        if (
            not key
            or key.startswith("-")
            or key == "FORERSI_HOST_TERMINAL"
            or _is_calling_host_env_key(key)
            or "=" in key
            or "\x00" in key
            or "\n" in key
            or "\r" in key
        ):
            continue
        if not _should_forward_macos_env_key(key):
            continue
        value = child_env[key]
        if "\x00" in value or "\n" in value or "\r" in value:
            continue
        assignments.append(f"{key}={value}")
    return assignments


def _resolve_gpu_terminal_handoff_context(
    *,
    platform_name: str | None = None,
    allow_non_tty: bool = False,
    environ: Mapping[str, str] | None = None,
    macos_app_roots: Sequence[Path] | None = None,
    search_path: str | None = None,
) -> tuple[str, str, Mapping[str, str], dict[str, str], str | None] | None:
    """Return `(plat, pref, env, child_env, eff_path)` when a target GPU terminal is eligible."""
    env = os.environ if environ is None else environ
    if inside_forersi_pane() or (
        not allow_non_tty and not (sys.stdin.isatty() and sys.stdout.isatty())
    ):
        return None
    if any(env.get(k, "").strip() for k in ("SSH_CONNECTION", "SSH_CLIENT", "SSH_TTY")) or env.get(
        "CI", ""
    ).strip().lower() in ("1", "true", "yes"):
        return None
    plat = sys.platform if platform_name is None else platform_name
    term = env.get("TERM", "").strip().lower()
    if term == "dumb" or (not term and plat != "win32"):
        return None
    pref = env.get("FORERSI_HOST_TERMINAL", "auto").strip().lower() or "auto"
    if pref in ("current", "none", "0", "false", "off"):
        return None
    active = detect_active_host_terminal(env)
    if (pref == "auto" and active in KITTY_GRAPHICS_TERM_PROGRAMS) or (
        active is not None and pref == active
    ):
        return None

    child_env = {k: v for k, v in env.items() if not _is_calling_host_env_key(k)}
    child_env["FORERSI_HOST_TERMINAL"] = "current"
    eff_path = child_env.get("PATH") if search_path is None else search_path

    if plat == "darwin":
        if resolve_macos_gpu_terminal_app(pref, search_roots=macos_app_roots) is None:
            return None
    elif plat.startswith("linux"):
        if not (env.get("WAYLAND_DISPLAY", "").strip() or env.get("DISPLAY", "").strip()):
            return None
        if resolve_linux_gpu_terminal(pref, search_path=eff_path) is None:
            return None
    elif plat == "win32":
        if resolve_windows_gpu_terminal(pref, environ=child_env, search_path=eff_path) is None:
            return None
    else:
        return None
    return plat, pref, env, child_env, eff_path


def can_handoff_to_gpu_terminal(
    *,
    platform_name: str | None = None,
    allow_non_tty: bool = False,
    environ: Mapping[str, str] | None = None,
    macos_app_roots: Sequence[Path] | None = None,
    search_path: str | None = None,
) -> bool:
    """Return without side effects whether `maybe_handoff_to_gpu_terminal` has an eligible target."""
    return (
        _resolve_gpu_terminal_handoff_context(
            platform_name=platform_name,
            allow_non_tty=allow_non_tty,
            environ=environ,
            macos_app_roots=macos_app_roots,
            search_path=search_path,
        )
        is not None
    )


def maybe_handoff_to_gpu_terminal(
    session_name: str,
    arguments: Sequence[str],
    *,
    platform_name: str | None = None,
    allow_non_tty: bool = False,
    environ: Mapping[str, str] | None = None,
    macos_app_roots: Sequence[Path] | None = None,
    search_path: str | None = None,
) -> str | None:
    """Open `forersi` in an installed Kitty-graphics GPU terminal across macOS, Linux, and Windows."""
    resolved = _resolve_gpu_terminal_handoff_context(
        platform_name=platform_name,
        allow_non_tty=allow_non_tty,
        environ=environ,
        macos_app_roots=macos_app_roots,
        search_path=search_path,
    )
    if resolved is None:
        return None
    plat, pref, env, child_env, eff_path = resolved
    cwd = str(Path.cwd().resolve())

    if plat == "darwin":
        return _handoff_macos(session_name, arguments, pref, cwd, env, child_env, macos_app_roots)
    if plat.startswith("linux"):
        return _handoff_linux(session_name, arguments, pref, cwd, child_env, eff_path)
    if plat == "win32":
        return _handoff_windows(session_name, arguments, pref, cwd, child_env, eff_path)
    return None


def detect_active_host_terminal(environ: Mapping[str, str] | None = None) -> str | None:
    env = os.environ if environ is None else environ
    if any(env.get(k, "").strip() for k in OUTER_MUX_ENV_KEYS):
        return None
    if tp := env.get("TERM_PROGRAM", "").strip().lower():
        return (
            tp if tp in KITTY_GRAPHICS_TERM_PROGRAMS else ("iterm" if tp == "iterm.app" else None)
        )
    if any(
        env.get(k, "").strip()
        for k in ("WT_SESSION", "VSCODE_PID", "VSCODE_IPC_HOOK_CLI", "CURSOR_TRACE_ID")
    ):
        return None
    term = env.get("TERM", "").strip().lower()
    if term == "xterm-ghostty":
        return "ghostty"
    if term == "xterm-kitty":
        return "kitty"
    if term in ("wezterm", "xterm-wezterm"):
        return "wezterm"
    if term and term not in ("xterm-256color", "xterm", "xterm-color"):
        return None
    for env_key, kind in (
        ("GHOSTTY_RESOURCES_DIR", "ghostty"),
        ("KITTY_WINDOW_ID", "kitty"),
        ("WEZTERM_PANE", "wezterm"),
        ("WEZTERM_EXECUTABLE", "wezterm"),
        ("ITERM_SESSION_ID", "iterm"),
    ):
        if env.get(env_key, "").strip():
            return kind
    return None


def resolve_macos_gpu_terminal_app(
    preference: str, *, search_roots: Sequence[Path] | None = None
) -> tuple[str, Path] | None:
    roots = (
        tuple(search_roots)
        if search_roots is not None
        else (Path("/Applications"), Path.home() / "Applications")
    )
    cands = (("iterm", "iTerm.app"),) if preference == "iterm" else PREFERRED_MACOS_GPU_TERMINALS
    for key, bundle in cands:
        if preference in ("auto", key):
            for root in roots:
                if (p := root / bundle).is_dir():
                    return key, p
    return None


def resolve_linux_gpu_terminal(
    preference: str, *, search_path: str | None = None
) -> tuple[str, str, str] | None:
    for key, bins, name in PREFERRED_LINUX_GPU_TERMINALS:
        if preference in ("auto", key):
            for b in bins:
                if found := shutil.which(b, path=search_path):
                    return key, found, name
    return None


def _env_value_case_insensitive(env: Mapping[str, str], key: str) -> str:
    """Look up `key` case-insensitively in `env` (handles uppercased Windows `os.environ` copies)."""
    if direct := env.get(key, "").strip():
        return direct
    if upper := env.get(key.upper(), "").strip():
        return upper
    target = key.lower()
    for name, value in env.items():
        if name.lower() == target and value.strip():
            return value.strip()
    return ""


def resolve_windows_gpu_terminal(
    preference: str, *, environ: Mapping[str, str] | None = None, search_path: str | None = None
) -> tuple[str, Path, str] | None:
    if preference not in ("auto", "wezterm"):
        return None
    for b in ("wezterm-gui.exe", "wezterm-gui"):
        if found := shutil.which(b, path=search_path):
            return "wezterm", Path(found), "WezTerm"
    env = os.environ if environ is None else environ
    lad = _env_value_case_insensitive(env, "LOCALAPPDATA")
    for root in (
        _env_value_case_insensitive(env, "ProgramFiles"),
        _env_value_case_insensitive(env, "ProgramW6432"),
        str(Path(lad) / "Programs") if lad else "",
    ):
        if root and (c := Path(root) / "WezTerm" / "wezterm-gui.exe").is_file():
            return "wezterm", c, "WezTerm"
    return None


def _handoff_macos(
    session_name: str,
    arguments: Sequence[str],
    preference: str,
    cwd: str,
    environ: Mapping[str, str],
    child_env: Mapping[str, str],
    app_roots: Sequence[Path] | None,
) -> str | None:
    found = resolve_macos_gpu_terminal_app(preference, search_roots=app_roots)
    if found is None:
        return None
    kind, app_path = found
    tp = environ.get("TERM_PROGRAM", "").strip()
    unset = [arg for k in sorted(OUTER_WRAPPER_ENV_KEYS) if k in environ for arg in ("-u", k)]
    preserved_env = _macos_preserved_env_assignments(child_env)
    inner = [
        "env",
        *unset,
        *preserved_env,
        "FORERSI_HOST_TERMINAL=current",
        sys.executable,
        "-m",
        "forersi",
        *arguments,
    ]
    senv = dict(child_env)
    try:
        if kind == "ghostty":
            cfg = ghostty_configured_keys()
            gargs = [
                f"--working-directory={cwd}",
                "--confirm-close-surface=false",
                "--auto-update=off",
            ]
            if "font-thicken" not in cfg:
                gargs.extend(["--font-thicken=true", "--font-thicken-strength=85"])
            if (
                "font-size" not in cfg
                and tp == "Apple_Terminal"
                and (pt := apple_terminal_font_size()) is not None
            ):
                gargs.append(
                    f"--font-size={int(pt) if abs(pt - round(pt)) < 0.05 else f'{pt:.1f}'}"
                )
            icon = resolve_forersi_macos_icon()
            if icon is not None and "macos-custom-icon" not in cfg:
                gargs.extend(["--macos-icon=custom", f"--macos-custom-icon={icon}"])
            bundle = ensure_forersi_ghostty_bundle(app_path, icon)
            if calling_terminal_is_light(tp, environ=environ) and not (
                {"theme", "background"} & cfg
            ):
                gargs.extend(
                    [
                        "--theme=Apple System Colors Light",
                        "--window-theme=light",
                        "--background=#ffffff",
                        "--foreground=#000000",
                    ]
                )
            subprocess.run(
                [
                    "open",
                    "-na",
                    str(bundle),
                    "--args",
                    *gargs,
                    "-e",
                    "/bin/sh",
                    "-c",
                    _posix_guarded_cmd(inner),
                ],
                env=senv,
                check=True,
                capture_output=True,
            )
            return format_workspace_handoff_notice(
                "ForeRSI" if bundle.name == "ForeRSI.app" else "Ghostty", session_name
            )
        if kind == "kitty":
            subprocess.run(
                ["open", "-na", str(app_path), "--args", "--directory", cwd, *inner],
                env=senv,
                check=True,
                capture_output=True,
            )
            return format_workspace_handoff_notice("Kitty", session_name)
        if kind == "wezterm":
            subprocess.run(
                [
                    "open",
                    "-na",
                    str(app_path),
                    "--args",
                    "start",
                    "--always-new-process",
                    "--cwd",
                    cwd,
                    "--",
                    *inner,
                ],
                env=senv,
                check=True,
                capture_output=True,
            )
            return format_workspace_handoff_notice("WezTerm", session_name)
        if kind == "iterm":
            sline = f"cd {shlex.quote(cwd)} && exec " + " ".join(shlex.quote(p) for p in inner)
            esc = sline.replace("\\", "\\\\").replace('"', '\\"')
            subprocess.run(
                [
                    "osascript",
                    "-e",
                    f'tell application "iTerm" to create window with default profile command "{esc}"',
                    "-e",
                    'tell application "iTerm" to activate',
                ],
                env=senv,
                check=True,
                capture_output=True,
            )
            return format_workspace_handoff_notice("iTerm2", session_name)
    except (OSError, subprocess.SubprocessError):
        return None
    return None


def _handoff_linux(
    session_name: str,
    arguments: Sequence[str],
    preference: str,
    cwd: str,
    child_env: Mapping[str, str],
    search_path: str | None,
) -> str | None:
    found = resolve_linux_gpu_terminal(preference, search_path=search_path)
    if found is None:
        return None
    kind, exe, name = found
    fcmd = [sys.executable, "-m", "forersi", *arguments]
    if kind == "ghostty":
        cmd = [
            exe,
            f"--working-directory={cwd}",
            "--confirm-close-surface=false",
            "-e",
            "/bin/sh",
            "-c",
            _posix_guarded_cmd(fcmd),
        ]
    elif kind == "kitty":
        cmd = [exe, "--directory", cwd, *fcmd]
    else:
        cmd = [exe, "start", "--always-new-process", "--cwd", cwd, "--", *fcmd]
    try:
        subprocess.Popen(
            cmd,
            cwd=cwd,
            env=dict(child_env),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=(os.name != "nt"),
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return format_workspace_handoff_notice(name, session_name)


def _handoff_windows(
    session_name: str,
    arguments: Sequence[str],
    preference: str,
    cwd: str,
    child_env: Mapping[str, str],
    search_path: str | None,
) -> str | None:
    found = resolve_windows_gpu_terminal(preference, environ=child_env, search_path=search_path)
    if found is None:
        return None
    _, exe_path, name = found
    flags = (
        (
            getattr(subprocess, "DETACHED_PROCESS", 0)
            | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        )
        if os.name == "nt"
        else 0
    )
    try:
        subprocess.Popen(
            [
                str(exe_path),
                "start",
                "--always-new-process",
                "--cwd",
                cwd,
                "--",
                sys.executable,
                "-m",
                "forersi",
                *arguments,
            ],
            cwd=cwd,
            env=dict(child_env),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=flags,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return format_workspace_handoff_notice(name, session_name)


def _posix_guarded_cmd(command: Sequence[str]) -> str:
    q = " ".join(shlex.quote(p) for p in command)
    return f'{q}; rc=$?; if [ "$rc" -ne 0 ] && [ "$rc" -ne 130 ]; then printf "\\n[forersi exited with status %s: press Enter to close] " "$rc"; read -r _; fi; exit $rc'


def format_workspace_handoff_notice(display_app: str, session_name: str) -> str:
    return (
        f"Opened ForeRSI workspace ({session_name})"
        if display_app == "ForeRSI"
        else f"Opened ForeRSI workspace in {display_app} ({session_name})"
    )
