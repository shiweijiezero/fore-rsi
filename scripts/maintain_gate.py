# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Repository CLI entry point for `forersi.workflows.maintain.gate` (Mode 3A and Mode 3B)."""

from __future__ import annotations

import importlib.util
import os
import shutil
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SRC_DIRECTORY = str((REPO_ROOT / "src").resolve())
REQUIRED_MODULES = ("pydantic", "jinja2", "psutil")


def collect_candidate_venvs() -> list[Path]:
    """Return unresolved `.venv` / tool Python executables from the primary worktree or installed CLI."""
    roots: list[Path] = []
    worktrees = subprocess.run(
        ["git", "-C", str(REPO_ROOT), "worktree", "list", "--porcelain"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=False,
    )
    if worktrees.returncode == 0:
        for line in worktrees.stdout.splitlines():
            if line.startswith("worktree "):
                wt_root = Path(line.removeprefix("worktree ").strip())
                if wt_root.is_dir() and wt_root.resolve() != REPO_ROOT:
                    roots.append(wt_root)
    candidates: list[Path] = []
    for root in roots:
        for rel_py in (".venv/bin/python", ".venv/Scripts/python.exe"):
            py_path = root / rel_py
            if py_path.is_file():
                candidates.append(py_path)
    if (forersi_bin := shutil.which("forersi")) is not None:
        try:
            first_line = (
                Path(forersi_bin).read_text(encoding="utf-8", errors="ignore").splitlines()[0]
            )
            if first_line.startswith("#!"):
                shebang_py = Path(first_line[2:].strip().split()[0])
                if shebang_py.is_file():
                    candidates.append(shebang_py)
        except (OSError, IndexError):
            pass
    return list(dict.fromkeys(candidates))


def reexec_with_shared_venv_if_needed() -> None:
    """Re-exec under a populated ForeRSI `.venv` when run inside a fresh Git worktree without deps."""
    if os.environ.get("FORERSI_MAINTAIN_GATE_REEXEC") == "1":
        return
    if all(importlib.util.find_spec(mod) is not None for mod in REQUIRED_MODULES):
        return
    # Keep candidate venv paths UNRESOLVED so Python reads `<venv>/pyvenv.cfg` via `argv[0]`.
    current_exec = Path(sys.executable)
    for candidate_python in collect_candidate_venvs():
        if candidate_python == current_exec:
            continue
        probe = subprocess.run(
            [
                str(candidate_python),
                "-c",
                "import importlib.util, sys; sys.exit(0 if all(importlib.util.find_spec(m) for m in ('pydantic', 'jinja2', 'psutil')) else 1)",
            ],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=False,
        )
        if probe.returncode != 0:
            continue
        env = os.environ.copy()
        env["FORERSI_MAINTAIN_GATE_REEXEC"] = "1"
        env.pop("VIRTUAL_ENV", None)
        result = subprocess.run(
            [str(candidate_python), str(Path(__file__).resolve()), *sys.argv[1:]],
            env=env,
            check=False,
        )
        raise SystemExit(result.returncode)


reexec_with_shared_venv_if_needed()
if SRC_DIRECTORY not in sys.path:
    sys.path.insert(0, SRC_DIRECTORY)

from forersi.workflows.maintain.gate import run_maintain_gate_cli  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(run_maintain_gate_cli())
