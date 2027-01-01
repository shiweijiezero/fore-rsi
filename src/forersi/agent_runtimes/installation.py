# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Locate installed native agent CLIs or bootstrap them via their official user installers."""

import asyncio
import os
import re
import shutil
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from tempfile import TemporaryDirectory

from loguru import logger

from forersi.utils.process import terminate_process_tree

__all__ = [
    "find_installed_cli",
    "get_or_install_cli",
    "prepend_executable_to_path",
    "resolve_cli_executable",
    "user_cli_search_dirs",
]

WINDOWS_LAUNCHABLE_SUFFIXES = (".com", ".exe", ".bat", ".cmd")
INSTALLER_CONNECT_TIMEOUT_SECONDS = 30
INSTALLER_MAX_DOWNLOAD_SECONDS = 180
INSTALLER_EXECUTION_TIMEOUT_SECONDS = 300


async def get_or_install_cli(
    command_name: str,
    installed_path: Path,
    installer_url: str,
    *,
    shell: str = "sh",
    environment: Mapping[str, str] | None = None,
) -> Path:
    """Resolve `command_name` on `PATH` or at `installed_path`, running `installer_url` if absent.

    Called by `AgentRuntime.ensure_installed` across all four native backends. Returns the
    resolved absolute launcher path, or raises `FileNotFoundError` / `RuntimeError` if
    installation fails to materialize an executable.

    Resolution flow:
        find_installed_cli(command_name, installed_path, environment=installer_environment)
            +-- found   --> return absolute Path immediately
            +-- missing --> download installer_url into TemporaryDirectory
                        --> execute via PowerShell (Windows) or `shell` (POSIX)
                        --> re-check PATH / installed_path --> return absolute Path
    """
    installer_environment = dict(os.environ)
    if environment is not None:
        installer_environment.update(environment)
    installer_environment["PATH"] = _augmented_search_path(installer_environment)

    if (
        found := find_installed_cli(
            command_name,
            installed_path,
            environment=installer_environment,
        )
    ) is not None:
        return found

    logger.info("Installing {} with its official installer", command_name)
    env_path = installer_environment.get("PATH")
    if os.name == "nt":
        shell_name = "powershell.exe / pwsh.exe"
        shell_executable = shutil.which("powershell.exe", path=env_path) or shutil.which(
            "pwsh.exe", path=env_path
        )
    else:
        shell_name = shell
        shell_executable = shutil.which(shell_name, path=env_path)
    if shell_executable is None:
        raise FileNotFoundError(
            f"Cannot install {command_name}: required shell {shell_name!r} was not found on PATH. "
            f"Install {shell_name!r} or install {command_name} manually from {installer_url}."
        )
    curl_name = "curl.exe" if os.name == "nt" else "curl"
    curl_executable = shutil.which(curl_name, path=env_path)

    # Download to a private temporary directory before executing so partial network failures
    # never feed truncated script text into the shell interpreter.
    with TemporaryDirectory(prefix=f"forersi-{command_name}-install-") as directory:
        installer = Path(directory) / ("install.ps1" if os.name == "nt" else "install.sh")
        if curl_executable is not None:
            await _run_installation_command(
                [
                    curl_executable,
                    "--fail",
                    "--silent",
                    "--show-error",
                    "--location",
                    "--connect-timeout",
                    str(INSTALLER_CONNECT_TIMEOUT_SECONDS),
                    "--max-time",
                    str(INSTALLER_MAX_DOWNLOAD_SECONDS),
                    "--output",
                    str(installer),
                    installer_url,
                ],
                installer_environment,
                command_name=command_name,
                installer_url=installer_url,
                timeout_seconds=float(INSTALLER_MAX_DOWNLOAD_SECONDS + 30),
            )
        else:
            try:
                async with asyncio.timeout(float(INSTALLER_MAX_DOWNLOAD_SECONDS + 10)):
                    await asyncio.to_thread(_download_installer_urllib, installer_url, installer)
            except TimeoutError:
                raise RuntimeError(
                    f"Downloading {command_name} installer from {installer_url} timed out after "
                    f"{INSTALLER_MAX_DOWNLOAD_SECONDS}s."
                ) from None
        command = (
            [
                shell_executable,
                "-NoProfile",
                "-NonInteractive",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                str(installer),
            ]
            if os.name == "nt"
            else [shell_executable, str(installer)]
        )
        await _run_installation_command(
            command,
            installer_environment,
            command_name=command_name,
            installer_url=installer_url,
            timeout_seconds=float(INSTALLER_EXECUTION_TIMEOUT_SECONDS),
        )

    executable = find_installed_cli(
        command_name,
        installed_path,
        environment=installer_environment,
    )
    if executable is None:
        raise FileNotFoundError(
            f"The {command_name} installer finished without an executable on PATH or at {installed_path}."
        )
    return executable


def _version_sort_key(path: Path) -> tuple[int, ...]:
    nums = [int(part) for part in re.findall(r"\d+", path.name)]
    return tuple(nums) if nums else (0,)


def user_cli_search_dirs(env: Mapping[str, str] | None = None) -> list[Path]:
    """Return cross-OS user CLI bin directories absent from minimal non-login shell `PATH`s."""
    source = env if env is not None else os.environ
    home = Path.home()
    candidates: list[Path] = []
    if os.name == "nt":
        for key, subdir in (
            ("APPDATA", "npm"),
            ("LOCALAPPDATA", "pnpm"),
            ("PNPM_HOME", ""),
            ("NVM_SYMLINK", ""),
            ("NVM_HOME", ""),
            ("VOLTA_HOME", "bin"),
            ("BUN_INSTALL", "bin"),
            ("ProgramFiles", "nodejs"),
        ):
            if raw := (source.get(key) or "").strip():
                base = Path(raw)
                candidates.append(base / subdir if subdir else base)
        candidates.extend(
            [
                home / ".local" / "bin",
                home / ".cargo" / "bin",
                home / ".bun" / "bin",
                home / ".volta" / "bin",
                home / "scoop" / "shims",
            ]
        )
    else:
        for key, subdir in (
            ("PNPM_HOME", ""),
            ("VOLTA_HOME", "bin"),
            ("BUN_INSTALL", "bin"),
        ):
            if raw := (source.get(key) or "").strip():
                base = Path(raw)
                candidates.append(base / subdir if subdir else base)
        nvm_versions = home / ".nvm" / "versions" / "node"
        if nvm_versions.is_dir():
            default_alias = home / ".nvm" / "alias" / "default"
            if default_alias.is_file():
                with suppress(OSError):
                    alias_ver = default_alias.read_text(encoding="utf-8", errors="replace").strip()
                    if alias_ver:
                        candidates.append(nvm_versions / alias_ver / "bin")
                        if not alias_ver.startswith("v"):
                            candidates.append(nvm_versions / f"v{alias_ver}" / "bin")
            with suppress(OSError):
                for entry in sorted(nvm_versions.iterdir(), key=_version_sort_key, reverse=True):
                    if entry.is_dir():
                        candidates.append(entry / "bin")
        for fnm_root in (
            home / ".fnm" / "node-versions",
            home / "Library" / "Application Support" / "fnm" / "node-versions",
        ):
            if fnm_root.is_dir():
                with suppress(OSError):
                    for entry in sorted(fnm_root.iterdir(), key=_version_sort_key, reverse=True):
                        if entry.is_dir():
                            candidates.append(entry / "installation" / "bin")
        candidates.extend(
            [
                home / ".local" / "bin",
                home / ".local" / "share" / "uv" / "tools" / "bin",
                home / ".cargo" / "bin",
                home / ".bun" / "bin",
                home / ".volta" / "bin",
                home / ".npm-global" / "bin",
                home / ".pnpm",
                home / "Library" / "pnpm",
                home / ".local" / "share" / "pnpm",
                home / ".asdf" / "shims",
                home / ".mise" / "shims",
                home / ".local" / "share" / "mise" / "shims",
                Path("/opt/homebrew/bin"),
                Path("/opt/homebrew/sbin"),
                Path("/usr/local/bin"),
            ]
        )
    if sys.executable:
        candidates.append(Path(sys.executable).resolve().parent)

    seen: set[str] = set()
    existing: list[Path] = []
    for cand in candidates:
        norm = os.path.normcase(str(cand))
        if norm in seen:
            continue
        seen.add(norm)
        with suppress(OSError):
            if cand.is_dir():
                existing.append(cand)
    return existing


def _augmented_search_path(env: Mapping[str, str] | None = None) -> str:
    source = env if env is not None else os.environ
    raw_path = source.get("PATH")
    parts = [p for p in (raw_path if raw_path is not None else os.defpath).split(os.pathsep) if p]
    seen = {os.path.normcase(p) for p in parts}
    for extra in user_cli_search_dirs(source):
        s = str(extra)
        norm = os.path.normcase(s)
        if norm not in seen:
            seen.add(norm)
            parts.append(s)
    return os.pathsep.join(parts)


def prepend_executable_to_path(executable: str | Path, current_path: str | None = None) -> str:
    """Prepend `executable.parent` into `PATH` so `#!/usr/bin/env node` succeeds in non-login shells."""
    exe_str = str(executable).strip()
    base_path = current_path if current_path is not None else os.environ.get("PATH", "")
    parts = [p for p in base_path.split(os.pathsep) if p]
    prefixes: list[str] = []
    if exe_str and (os.sep in exe_str or (os.altsep and os.altsep in exe_str)):
        parent = Path(exe_str).expanduser().parent
        if str(parent):
            prefixes.append(str(parent))
    seen: set[str] = set()
    merged: list[str] = []
    for entry in [*prefixes, *parts]:
        norm = os.path.normcase(entry)
        if norm not in seen:
            seen.add(norm)
            merged.append(entry)
    return os.pathsep.join(merged)


def find_installed_cli(
    command_name: str,
    installed_path: Path,
    *,
    env: Mapping[str, str] | None = None,
    environment: Mapping[str, str] | None = None,
) -> Path | None:
    """Return the resolved executable path for `command_name` or `installed_path` if installed."""
    effective_env = env if env is not None else environment
    return resolve_cli_executable(command_name, env=effective_env) or resolve_cli_executable(
        str(installed_path), env=effective_env
    )


def resolve_cli_executable(
    target: str,
    *,
    env: Mapping[str, str] | None = None,
) -> Path | None:
    """Resolve `target` on `PATH`, non-login user CLI dirs, or by path (Windows `CreateProcessW`-safe).

    On Windows, npm/pnpm/Cloud SDK directories place `.ps1` shims alongside `.cmd`/`.exe` launchers.
    When `PATHEXT` lists `.PS1` or `.JS` ahead of `.CMD`/`.EXE`, `shutil.which` returns a script
    that fails `asyncio.create_subprocess_exec` with `WinError 193`; this helper falls back across
    `PATHEXT`-ordered `.com`/`.exe`/`.bat`/`.cmd` candidates without mutating `os.environ`.
    """
    dirname, basename = os.path.split(target)
    if not basename:
        return None
    raw_path = env.get("PATH") if env is not None else os.environ.get("PATH")
    if dirname:
        search_path: str | None = None
    elif raw_path == "":
        return None
    else:
        search_path = _augmented_search_path(env)

    found = shutil.which(target, path=search_path)
    if os.name != "nt":
        return Path(found).absolute() if found is not None else None
    if found is not None and Path(found).suffix.lower() in WINDOWS_LAUNCHABLE_SUFFIXES:
        return Path(found).absolute()

    raw_pathext = (
        env.get("PATHEXT")
        if (env is not None and "PATHEXT" in env)
        else os.environ.get("PATHEXT", "")
    )
    ordered_suffixes: list[str] = []
    for raw_ext in (raw_pathext or "").split(os.pathsep):
        cleaned = raw_ext.strip().rstrip(".").lower()
        if not cleaned:
            continue
        normalized = cleaned if cleaned.startswith(".") else f".{cleaned}"
        if normalized in WINDOWS_LAUNCHABLE_SUFFIXES and normalized not in ordered_suffixes:
            ordered_suffixes.append(normalized)
    for default_ext in WINDOWS_LAUNCHABLE_SUFFIXES:
        if default_ext not in ordered_suffixes:
            ordered_suffixes.append(default_ext)

    if dirname:
        search_dirs = [dirname]
    else:
        search_dirs = (search_path if search_path is not None else os.defpath).split(os.pathsep)

    stem_suffix = Path(basename).suffix.lower()
    candidate_names = [f"{basename}{ext}" for ext in ordered_suffixes]
    if stem_suffix in WINDOWS_LAUNCHABLE_SUFFIXES:
        candidate_names.insert(0, basename)

    seen_dirs: set[str] = set()
    for raw_dir in search_dirs:
        cleaned_dir = raw_dir.strip().strip('"')
        if not cleaned_dir:
            continue
        norm_dir = os.path.normcase(cleaned_dir)
        if norm_dir in seen_dirs:
            continue
        seen_dirs.add(norm_dir)
        dir_path = Path(cleaned_dir)
        for candidate_name in candidate_names:
            candidate = dir_path / candidate_name
            if candidate.is_file():
                return candidate.absolute()
    return None


def _download_installer_urllib(
    installer_url: str,
    destination: Path,
    *,
    max_download_seconds: float = float(INSTALLER_MAX_DOWNLOAD_SECONDS),
) -> None:
    """Download `installer_url` to `destination` via stdlib `urllib.request` with a total deadline."""
    request = urllib.request.Request(
        installer_url,
        headers={"User-Agent": "forersi-installer"},
    )
    deadline = time.monotonic() + max_download_seconds
    try:
        with (
            urllib.request.urlopen(request, timeout=INSTALLER_CONNECT_TIMEOUT_SECONDS) as response,
            destination.open("wb") as handle,
        ):
            while chunk := response.read(65536):
                if time.monotonic() > deadline:
                    raise TimeoutError(
                        f"Timed out downloading {installer_url} after {max_download_seconds:.0f}s."
                    )
                handle.write(chunk)
    except (urllib.error.URLError, OSError, TimeoutError) as error:
        destination.unlink(missing_ok=True)
        raise RuntimeError(
            f"Failed to download installer for {installer_url} (curl is not installed on PATH): {error}"
        ) from error


async def _run_installation_command(
    command: Sequence[str],
    environment: Mapping[str, str],
    *,
    command_name: str = "CLI",
    installer_url: str = "",
    timeout_seconds: float = float(INSTALLER_EXECUTION_TIMEOUT_SECONDS),
) -> None:
    """Run an installer command with `stdin=DEVNULL`, timeout, and stderr streaming."""
    process = await asyncio.create_subprocess_exec(
        *command,
        env=environment,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
    )
    manual_hint = f" Install {command_name} manually from {installer_url}." if installer_url else ""
    try:
        if process.stdout is None:
            raise RuntimeError(
                f"The {command_name} installer process did not expose stdout.{manual_hint}"
            )
        async with asyncio.timeout(timeout_seconds):
            while output := await process.stdout.read(65536):
                if sys.stderr is not None:
                    stderr_buffer = getattr(sys.stderr, "buffer", None)
                    if stderr_buffer is not None:
                        stderr_buffer.write(output)
                        stderr_buffer.flush()
                    else:
                        sys.stderr.write(output.decode("utf-8", errors="replace"))
                        sys.stderr.flush()
            returncode = await process.wait()
    except TimeoutError:
        await terminate_process_tree(process, timeout=1.5)
        raise RuntimeError(
            f"Installing {command_name} timed out after {timeout_seconds:.0f}s.{manual_hint}"
        ) from None
    except BaseException:
        await terminate_process_tree(process, timeout=1.5)
        raise

    if returncode != 0:
        raise RuntimeError(
            f"Failed to install {command_name} (exit status {returncode}).{manual_hint}"
        )
