# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Shared Layer-3 maintenance gate engine for both Mode 3A (`SKILL.md`) and Mode 3B (`forersi-maintain`).

Provides four deterministic operations so interactive coding agents and autonomous `--workflow
forersi-maintain` runs share one single-owner contract:
1. `classify_maintenance_scope`: classify a worktree diff as `small_local` vs `major_structural`.
2. `run_local_verification_gate` + `verify_receipt_matches_tree`: run full local checks, clean
   stray packaging directories, and issue/verify a receipt cryptographically bound to the current
   Git tree state.
3. `build_challenge_bundle`: emit a strictly file-paths-only Mode-A Socratic challenge handoff.
4. `build_blind_review_bundle`: emit a strictly zero-poisoning file-paths-only Mode-B blind
   review handoff containing zero author rationale or self-praise.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from forersi.utils.paths import write_private_text
from forersi.utils.process import BACKGROUND_PROCESS_FLAGS
from forersi.workflows.maintain.craft_audit import (
    audit_fore_rsi_craft,
    discover_git_changed_paths,
    find_stray_build_artifacts,
)
from forersi.workflows.principles import PrincipleTopic, resolve_principle_paths

__all__ = [
    "MaintenanceScopeClassification",
    "VerificationCommandResult",
    "VerificationReceipt",
    "build_blind_review_bundle",
    "build_challenge_bundle",
    "classify_maintenance_scope",
    "collect_file_git_history",
    "compute_worktree_tree_fingerprint",
    "run_local_verification_gate",
    "run_maintain_gate_cli",
    "verify_receipt_matches_tree",
]

type MaintenanceScope = Literal["small_local", "major_structural"]

MAJOR_STRUCTURAL_PREFIXES: tuple[str, ...] = (
    "src/forersi/workflow_runtimes/",
    "src/forersi/workflows/",
    "src/forersi/agent_runtimes/",
    "src/forersi/sessions/",
    "src/forersi/cli/",
    "terminal/",
    ".github/workflows/",
    "pyproject.toml",
    "MANIFEST.in",
    "setup.py",
)


@dataclass(frozen=True, slots=True)
class MaintenanceScopeClassification:
    """Deterministic blast-radius classification for Layer-3 changes."""

    scope: MaintenanceScope
    changed_paths: tuple[str, ...]
    reasons: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class VerificationCommandResult:
    """Captured outcome of one deterministic verification step."""

    label: str
    command: tuple[str, ...]
    returncode: int
    tail: str


@dataclass(frozen=True, slots=True)
class VerificationReceipt:
    """Tree-hash-bound proof that local verification passed on the exact worktree state."""

    repository_root: str
    head_commit: str
    tree_fingerprint: str
    passed: bool
    timestamp_utc: str
    stray_artifacts: tuple[str, ...]
    commands: tuple[VerificationCommandResult, ...]


def classify_maintenance_scope(
    repository_root: Path,
    *,
    git_base: str | None = None,
    explicit_paths: Sequence[str | Path] = (),
) -> MaintenanceScopeClassification:
    """Classify changed paths as `small_local` or `major_structural` without LLM guesswork."""
    resolved_root = repository_root.expanduser().resolve()
    rel_paths = collect_changed_relative_paths(
        resolved_root,
        git_base=git_base,
        explicit_paths=explicit_paths,
    )
    reasons: list[str] = []
    if len(rel_paths) > 2:
        reasons.append(f"touches {len(rel_paths)} files (>2)")
    if any(path.startswith(MAJOR_STRUCTURAL_PREFIXES) for path in rel_paths):
        reasons.append("touches runtime, workflow, prompt, CLI, packaging, or terminal surfaces")
    if any(path.endswith((".j2", ".rs")) for path in rel_paths):
        reasons.append("modifies workflow prompt templates or Rust terminal code")
    scope: MaintenanceScope = "major_structural" if reasons else "small_local"
    return MaintenanceScopeClassification(
        scope=scope,
        changed_paths=tuple(rel_paths),
        reasons=tuple(reasons) if reasons else ("isolated <=2-file local change",),
    )


def compute_worktree_tree_fingerprint(repository_root: Path) -> tuple[str, str]:
    """Return `(head_commit, sha256_tree_fingerprint)` across tracked diffs and untracked files."""
    resolved_root = repository_root.expanduser().resolve()
    head_proc = run_git_capture(resolved_root, ["rev-parse", "HEAD"])
    head_commit = head_proc.stdout.strip() if head_proc.returncode == 0 else "unknown"
    status_proc = run_git_capture(resolved_root, ["status", "--porcelain=v1", "-z"])
    diff_proc = run_git_capture(resolved_root, ["diff", "HEAD"])
    untracked_proc = run_git_capture(
        resolved_root, ["ls-files", "--others", "--exclude-standard", "-z"]
    )
    digest = hashlib.sha256()
    digest.update(head_commit.encode("utf-8"))
    digest.update(b"\0")
    digest.update(status_proc.stdout.encode("utf-8", errors="replace"))
    digest.update(b"\0")
    digest.update(diff_proc.stdout.encode("utf-8", errors="replace"))
    digest.update(b"\0")
    for raw_name in untracked_proc.stdout.split("\0"):
        cleaned = raw_name.strip()
        if not cleaned:
            continue
        candidate = resolved_root / cleaned
        if candidate.is_file():
            digest.update(cleaned.encode("utf-8"))
            digest.update(b"\0")
            digest.update(candidate.read_bytes())
            digest.update(b"\0")
    return head_commit, digest.hexdigest()


DEFAULT_CRAFT_AUDIT_TARGETS: tuple[str, ...] = (
    "src/forersi",
    "scripts",
    "docs",
    "tasks",
    ".agents",
    "README.md",
    "README_zh.md",
    "CONTRIBUTING.md",
    "CONTRIBUTING_zh.md",
    "AGENTS.md",
    "terminal/src/client/shell/sidebar_fore_rsi",
)


def resolve_craft_audit_targets(repository_root: Path) -> tuple[Path, ...]:
    """Return existing ForeRSI-owned targets matching `.pre-commit-config.yaml` scope."""
    targets = tuple(
        (repository_root / rel).resolve()
        for rel in DEFAULT_CRAFT_AUDIT_TARGETS
        if (repository_root / rel).exists()
    )
    return targets or (repository_root,)


def run_local_verification_gate(
    repository_root: Path,
    *,
    skip_wheel_e2e: bool = False,
    receipt_path: Path | None = None,
) -> VerificationReceipt:
    """Execute ForeRSI local verification gates, clean temporary build outputs, and write receipt.

    Gate flow:
        `craft_audit --strict` --> `uvx pre-commit run --all-files --show-diff-on-failure`
            --> [unless `skip_wheel_e2e`] build wheel -> `twine check --strict`
                -> isolated `/tmp` `verify_e2e.py` -> delete `dist/`, `build/`, `*.egg-info`
            --> compute `tree_fingerprint` --> persist JSON `VerificationReceipt` if requested
    """
    resolved_root = repository_root.expanduser().resolve()
    resolved_receipt: Path | None = None
    if receipt_path is not None:
        resolved_receipt = receipt_path.expanduser().resolve()
        if resolved_receipt.is_relative_to(resolved_root):
            raise ValueError(
                f"Verification receipt path `{resolved_receipt}` must be outside `{resolved_root}` "
                "(writing the receipt inside the Git worktree mutates its tree fingerprint)."
            )
    results: list[VerificationCommandResult] = []
    all_passed = True

    craft_targets = resolve_craft_audit_targets(resolved_root)
    craft_report = audit_fore_rsi_craft(resolved_root, target_paths=craft_targets)
    craft_passed = not craft_report.hard_violations
    results.append(
        VerificationCommandResult(
            label="craft_audit",
            command=("python", "-m", "forersi.workflows.maintain.craft_audit", "--strict"),
            returncode=0 if craft_passed else 1,
            tail=craft_report.format_markdown_summary()[-1500:],
        )
    )
    if not craft_passed:
        all_passed = False

    precommit_res = run_logged_command(
        "pre_commit",
        ("uvx", "pre-commit", "run", "--all-files", "--show-diff-on-failure"),
        cwd=resolved_root,
    )
    results.append(precommit_res)
    if precommit_res.returncode != 0:
        all_passed = False

    if not skip_wheel_e2e and all_passed:
        with tempfile.TemporaryDirectory(prefix="forersi-wheel-gate-") as wheel_out_dir:
            dist_dir = Path(wheel_out_dir).resolve()
            try:
                build_res = run_logged_command(
                    "wheel_build",
                    ("uv", "build", "--wheel", "--out-dir", str(dist_dir)),
                    cwd=resolved_root,
                )
                results.append(build_res)
                if build_res.returncode != 0:
                    all_passed = False
                else:
                    wheels = sorted(dist_dir.glob("*.whl"))
                    twine_cmd = ("uvx", "twine", "check", "--strict", *(str(w) for w in wheels))
                    twine_res = run_logged_command("twine_check", twine_cmd, cwd=resolved_root)
                    results.append(twine_res)
                    if twine_res.returncode != 0 or not wheels:
                        all_passed = False
                    else:
                        e2e_res = run_logged_command(
                            "verify_e2e",
                            (
                                "uv",
                                "run",
                                "--isolated",
                                "--no-project",
                                "--reinstall-package",
                                "forersi",
                                "--python",
                                "3.13",
                                "--with",
                                str(wheels[0].resolve()),
                                "python",
                                "-P",
                                str((resolved_root / "scripts" / "verify_e2e.py").resolve()),
                            ),
                            cwd=Path(tempfile.gettempdir()),
                        )
                        results.append(e2e_res)
                        if e2e_res.returncode != 0:
                            all_passed = False
            finally:
                cleanup_temporary_build_dirs(resolved_root)

    stray = tuple(find_stray_build_artifacts(resolved_root))
    if stray:
        all_passed = False
    head_commit, tree_fingerprint = compute_worktree_tree_fingerprint(resolved_root)
    receipt = VerificationReceipt(
        repository_root=str(resolved_root),
        head_commit=head_commit,
        tree_fingerprint=tree_fingerprint,
        passed=all_passed,
        timestamp_utc=datetime.now(UTC).isoformat(),
        stray_artifacts=stray,
        commands=tuple(results),
    )
    if receipt_path is not None:
        resolved_receipt = receipt_path.expanduser().resolve()
        resolved_receipt.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        write_private_text(
            resolved_receipt,
            json.dumps(asdict(receipt), indent=2, ensure_ascii=False) + "\n",
        )
    return receipt


def verify_receipt_matches_tree(
    repository_root: Path,
    receipt_path: Path,
) -> tuple[bool, str]:
    """Verify `receipt_path` records `passed=True` and matches the current worktree hash."""
    resolved_receipt = receipt_path.expanduser().resolve()
    if not resolved_receipt.is_file():
        return False, f"Verification receipt not found at `{resolved_receipt}`."
    try:
        payload = json.loads(resolved_receipt.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        return False, f"Invalid verification receipt JSON: {error}"
    if not payload.get("passed"):
        return False, "Verification receipt recorded failing checks (`passed=False`)."
    _, current_hash = compute_worktree_tree_fingerprint(repository_root)
    recorded_hash = str(payload.get("tree_fingerprint") or "")
    if not recorded_hash or recorded_hash != current_hash:
        return (
            False,
            "Worktree changed after the verification receipt was issued; re-run `maintain_gate verify`.",
        )
    return True, f"Verified clean tree `{current_hash[:12]}`."


def collect_file_git_history(
    repository_root: Path,
    paths: Sequence[str | Path],
    *,
    limit_per_file: int = 5,
    max_files: int = 12,
) -> dict[str, list[str]]:
    """Return compact recent commit subjects per file so authors and reviewers see WHY code exists."""
    resolved_root = repository_root.expanduser().resolve()
    history: dict[str, list[str]] = {}
    for raw_path in list(paths)[:max_files]:
        cleaned = str(raw_path).strip()
        if not cleaned:
            continue
        completed = run_git_capture(
            resolved_root,
            ["log", f"-n{max(1, limit_per_file)}", "--oneline", "--", cleaned],
        )
        if completed.returncode != 0:
            continue
        entries = [line.strip() for line in completed.stdout.splitlines() if line.strip()]
        if entries:
            history[cleaned] = entries
    return history


def build_challenge_bundle(
    repository_root: Path,
    *,
    goal: str,
    stage: str,
    transcript_paths: Sequence[Path | str] = (),
    artifact_paths: Sequence[Path | str] = (),
    git_base: str | None = None,
    topics: Sequence[PrincipleTopic] = ("core", "code_style", "code_review", "decisions"),
) -> dict[str, object]:
    """Build a strictly file-paths-only Mode-A challenge payload with zero truncated excerpts."""
    resolved_root = repository_root.expanduser().resolve()
    classification = classify_maintenance_scope(resolved_root, git_base=git_base)
    principle_paths = [
        str(path) for path in resolve_principle_paths(topics, repository_root=resolved_root)
    ]
    return {
        "bundle_kind": "socratic_challenge",
        "repository_root": str(resolved_root),
        "stage": stage.strip(),
        "verbatim_goal": goal.strip(),
        "scope": classification.scope,
        "principle_paths": principle_paths,
        "transcript_paths": [
            str(Path(p).expanduser().resolve())
            for p in transcript_paths
            if str(p).strip() and Path(p).expanduser().exists()
        ],
        "artifact_paths": [
            str(Path(p).expanduser().resolve())
            for p in artifact_paths
            if str(p).strip() and Path(p).expanduser().exists()
        ],
        "changed_paths": list(classification.changed_paths),
        "recent_history_by_file": collect_file_git_history(
            resolved_root, classification.changed_paths
        ),
        "instruction": (
            "Read the listed primary files and recent commit history directly. Verify whether the "
            "change preserves WHY past fixes existed. Return 0 questions if premise and scope are "
            "sound; otherwise return 1 to 3 short premise-testing questions without editing files."
        ),
    }


def build_blind_review_bundle(
    repository_root: Path,
    *,
    goal: str,
    git_base: str = "origin/main",
    verify_receipt_path: Path | None = None,
    topics: Sequence[PrincipleTopic] = (
        "core",
        "code_style",
        "code_review",
        "decisions",
        "ui_copy",
    ),
) -> dict[str, object]:
    """Build a zero-poisoning Mode-B blind review bundle omitting all author rationale."""
    resolved_root = repository_root.expanduser().resolve()
    classification = classify_maintenance_scope(resolved_root, git_base=git_base)
    principle_paths = [
        str(path) for path in resolve_principle_paths(topics, repository_root=resolved_root)
    ]
    receipt_str: str | None = None
    if verify_receipt_path is not None and verify_receipt_path.expanduser().is_file():
        receipt_str = str(verify_receipt_path.expanduser().resolve())
    return {
        "bundle_kind": "zero_poisoning_blind_review",
        "repository_root": str(resolved_root),
        "git_base": git_base,
        "verbatim_goal": goal.strip(),
        "scope": classification.scope,
        "principle_paths": principle_paths,
        "verify_receipt_path": receipt_str,
        "changed_paths": list(classification.changed_paths),
        "recent_history_by_file": collect_file_git_history(
            resolved_root, classification.changed_paths
        ),
        "instruction": (
            "Zero-poisoning blind review: inspect `git diff <git_base>`, recent commit history, "
            "and complete modified modules directly against `verbatim_goal` and `principle_paths`. "
            "Verify past historical invariants remain intact, reconstruct the mechanism "
            "independently, run an adversarial edge probe, and separate `blocking_defects` from "
            "`followup_notes`."
        ),
    }


def run_maintain_gate_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entry point shared by Mode 3A (`SKILL.md`) and Mode 3B (`forersi-maintain`)."""
    parser = argparse.ArgumentParser(
        prog="maintain_gate",
        description="ForeRSI shared Layer-3 scope classifier, local verifier, and blind-bundle builder.",
    )
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="Repository/worktree root.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    classify_cmd = subparsers.add_parser("classify", help="Classify diff scope.")
    classify_cmd.add_argument("--base", type=str, default=None, help="Optional Git base ref.")
    classify_cmd.add_argument("paths", nargs="*", help="Optional explicit file paths.")

    verify_cmd = subparsers.add_parser(
        "verify", help="Run full local verification and emit receipt."
    )
    verify_cmd.add_argument("--skip-wheel-e2e", action="store_true", help="Skip wheel + E2E check.")
    verify_cmd.add_argument("--receipt", type=Path, default=None, help="Output JSON receipt path.")

    challenge_cmd = subparsers.add_parser(
        "challenge-bundle", help="Build file-paths-only Socratic challenge handoff."
    )
    challenge_cmd.add_argument("--goal", required=True, help="Verbatim user request.")
    challenge_cmd.add_argument("--stage", default="pre_edit", help="Lifecycle trigger stage.")
    challenge_cmd.add_argument("--base", type=str, default=None, help="Optional Git base ref.")
    challenge_cmd.add_argument("--transcript", action="append", default=[], help="Transcript path.")
    challenge_cmd.add_argument(
        "--artifact", action="append", default=[], help="Draft/artifact path."
    )

    blind_cmd = subparsers.add_parser(
        "blind-bundle", help="Build zero-poisoning blind review handoff."
    )
    blind_cmd.add_argument("--goal", required=True, help="Verbatim user request.")
    blind_cmd.add_argument("--base", type=str, default="origin/main", help="Git base ref.")
    blind_cmd.add_argument("--receipt", type=Path, default=None, help="Verification receipt path.")

    history_cmd = subparsers.add_parser(
        "history", help="Show recent commit rationale per modified or named file."
    )
    history_cmd.add_argument("--base", type=str, default=None, help="Optional Git base ref.")
    history_cmd.add_argument("--limit", type=int, default=6, help="Commits per file.")
    history_cmd.add_argument("paths", nargs="*", help="Optional explicit file paths.")

    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.command == "classify":
        result = classify_maintenance_scope(
            args.root, git_base=args.base, explicit_paths=args.paths
        )
        sys.stdout.write(json.dumps(asdict(result), indent=2, ensure_ascii=False) + "\n")
        return 0
    if args.command == "history":
        resolved_paths = collect_changed_relative_paths(
            args.root.expanduser().resolve(),
            git_base=args.base,
            explicit_paths=args.paths,
        )
        history_map = collect_file_git_history(args.root, resolved_paths, limit_per_file=args.limit)
        sys.stdout.write(json.dumps(history_map, indent=2, ensure_ascii=False) + "\n")
        return 0
    if args.command == "verify":
        receipt = run_local_verification_gate(
            args.root, skip_wheel_e2e=args.skip_wheel_e2e, receipt_path=args.receipt
        )
        sys.stdout.write(json.dumps(asdict(receipt), indent=2, ensure_ascii=False) + "\n")
        return 0 if receipt.passed else 1
    if args.command == "challenge-bundle":
        bundle = build_challenge_bundle(
            args.root,
            goal=args.goal,
            stage=args.stage,
            transcript_paths=args.transcript,
            artifact_paths=args.artifact,
            git_base=args.base,
        )
        sys.stdout.write(json.dumps(bundle, indent=2, ensure_ascii=False) + "\n")
        return 0
    bundle = build_blind_review_bundle(
        args.root,
        goal=args.goal,
        git_base=args.base,
        verify_receipt_path=args.receipt,
    )
    sys.stdout.write(json.dumps(bundle, indent=2, ensure_ascii=False) + "\n")
    return 0


def collect_changed_relative_paths(
    resolved_root: Path,
    *,
    git_base: str | None,
    explicit_paths: Sequence[str | Path],
) -> list[str]:
    """Resolve normalized relative paths from explicit entries or `git diff`."""
    if explicit_paths:
        collected: list[str] = []
        for entry in explicit_paths:
            candidate = Path(entry).expanduser()
            resolved = (
                candidate.resolve()
                if candidate.is_absolute()
                else (resolved_root / candidate).resolve()
            )
            rel = (
                resolved.relative_to(resolved_root).as_posix()
                if resolved.is_relative_to(resolved_root)
                else str(resolved)
            )
            collected.append(rel)
        return sorted(dict.fromkeys(collected))
    changed = discover_git_changed_paths(resolved_root, git_base=git_base)
    return sorted(
        path.relative_to(resolved_root).as_posix()
        for path in changed
        if path.is_relative_to(resolved_root)
    )


def run_git_capture(
    repository_root: Path, git_args: Sequence[str]
) -> subprocess.CompletedProcess[str]:
    """Run one read-only Git command under `repository_root` with UTF-8 decoding."""
    return subprocess.run(
        ["git", "-C", str(repository_root), *git_args],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
        creationflags=BACKGROUND_PROCESS_FLAGS,
    )


def run_logged_command(
    label: str,
    command: Sequence[str],
    *,
    cwd: Path,
) -> VerificationCommandResult:
    """Execute one verification command and capture its exit code and tail output."""
    completed = subprocess.run(
        list(command),
        cwd=str(cwd),
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
        creationflags=BACKGROUND_PROCESS_FLAGS,
    )
    combined = ((completed.stdout or "") + "\n" + (completed.stderr or "")).strip()
    return VerificationCommandResult(
        label=label,
        command=tuple(command),
        returncode=completed.returncode,
        tail=combined[-1500:],
    )


def cleanup_temporary_build_dirs(repository_root: Path) -> None:
    """Remove transient `dist/`, `build/`, and `*.egg-info` directories after verification."""
    for folder_name in ("dist", "build"):
        target = repository_root / folder_name
        if target.exists():
            shutil.rmtree(target, ignore_errors=True)
    for egg_dir in (
        *repository_root.glob("*.egg-info"),
        *(repository_root / "src").glob("*.egg-info"),
    ):
        if egg_dir.exists():
            shutil.rmtree(egg_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(run_maintain_gate_cli())
