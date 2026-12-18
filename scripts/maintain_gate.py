# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Repository CLI entry point for `forersi.workflows.maintain.gate` (Mode 3A and Mode 3B)."""

from __future__ import annotations

import sys
from pathlib import Path

SRC_DIRECTORY = str((Path(__file__).resolve().parent.parent / "src").resolve())
if SRC_DIRECTORY not in sys.path:
    sys.path.insert(0, SRC_DIRECTORY)

from forersi.workflows.maintain.gate import run_maintain_gate_cli  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(run_maintain_gate_cli())
