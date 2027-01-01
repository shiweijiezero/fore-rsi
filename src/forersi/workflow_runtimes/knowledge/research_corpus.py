# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Network reachability probing and cached literature/repo corpus discovery."""

from __future__ import annotations

import json
import os
import shutil
import socket
import time
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

__all__ = [
    "NATIVE_SEARCH_HARNESSES",
    "NETWORK_REACHABILITY_ENV_VAR",
    "RESEARCH_MANIFEST_FILENAME",
    "NetworkReachability",
    "append_research_manifest_entry",
    "count_cached_corpus_entries",
    "list_cached_corpus_entries",
    "probe_network_reachability",
    "read_research_manifest",
    "research_manifest_path",
]

type NetworkReachability = Literal["open", "search_only", "offline"]

NETWORK_REACHABILITY_ENV_VAR = "FORERSI_NETWORK_REACHABILITY"
RESEARCH_MANIFEST_FILENAME = "manifest.jsonl"
NATIVE_SEARCH_HARNESSES: frozenset[str] = frozenset({"codex", "claude", "antigravity"})
_PROXY_ENV_VARS: tuple[str, ...] = (
    "HTTPS_PROXY",
    "https_proxy",
    "HTTP_PROXY",
    "http_proxy",
    "ALL_PROXY",
    "all_proxy",
)
_REACHABILITY_TTL_SECONDS = 120.0
_CACHED_REACHABILITY: tuple[float, bool, bool] | None = None


def _configured_proxy_endpoints() -> list[tuple[str, int]]:
    """Return unique `(host, port)` endpoints parsed from standard proxy environment variables."""
    endpoints: list[tuple[str, int]] = []
    seen: set[tuple[str, int]] = set()
    for var in _PROXY_ENV_VARS:
        raw = os.environ.get(var, "").strip()
        if not raw:
            continue
        candidate = raw if "://" in raw else f"http://{raw}"
        parsed = urlsplit(candidate)
        host = (parsed.hostname or "").strip()
        if not host:
            continue
        try:
            port = parsed.port
        except ValueError:
            continue
        if port is None:
            scheme = parsed.scheme.lower()
            if scheme == "https":
                port = 443
            elif scheme.startswith("socks"):
                port = 1080
            else:
                port = 8080
        endpoint = (host, port)
        if endpoint not in seen:
            seen.add(endpoint)
            endpoints.append(endpoint)
    return endpoints


def probe_network_reachability(
    timeout_seconds: float = 0.8,
    *,
    force_refresh: bool = False,
    has_native_search: bool = False,
) -> NetworkReachability:
    """Detect current external network reachability (`open`, `search_only`, or `offline`).

    Always respects `FORERSI_NETWORK_REACHABILITY` first, probes configured proxy endpoints before
    falling back to bare TCP 443 checks, and avoids locking out external search as `"offline"`
    when proxy variables are configured or the active harness exposes native web search.
    """
    global _CACHED_REACHABILITY
    env_override = os.environ.get(NETWORK_REACHABILITY_ENV_VAR, "").strip().lower()
    if env_override in ("open", "search_only", "offline"):
        return env_override  # type: ignore[return-value]

    proxy_configured = any(os.environ.get(var, "").strip() for var in _PROXY_ENV_VARS)
    now = time.monotonic()
    if (
        not force_refresh
        and _CACHED_REACHABILITY is not None
        and (now - _CACHED_REACHABILITY[0]) < _REACHABILITY_TTL_SECONDS
        and _CACHED_REACHABILITY[2] == proxy_configured
    ):
        reachable = _CACHED_REACHABILITY[1]
    else:
        bound_timeout = max(0.3, float(timeout_seconds))
        reachable = False
        for proxy_host, proxy_port in _configured_proxy_endpoints():
            try:
                with socket.create_connection((proxy_host, proxy_port), timeout=bound_timeout):
                    reachable = True
                    break
            except OSError:
                continue
        if not reachable:
            for host in ("api.github.com", "arxiv.org", "api.openalex.org"):
                try:
                    with socket.create_connection((host, 443), timeout=bound_timeout):
                        reachable = True
                        break
                except OSError:
                    continue
        _CACHED_REACHABILITY = (now, reachable, proxy_configured)

    if reachable:
        return "open" if shutil.which("git") is not None else "search_only"
    if proxy_configured or has_native_search:
        return "search_only"
    return "offline"


def list_cached_corpus_entries(
    *,
    literature_dir: Path | None,
    repos_dir: Path | None,
) -> tuple[tuple[Path, ...], tuple[Path, ...]]:
    """Return `(cached_literature_entries, cached_git_repo_dirs)` on disk in O(entries)."""
    papers: list[Path] = []
    if literature_dir is not None and literature_dir.is_dir():
        with suppress(OSError):
            for entry in sorted(literature_dir.iterdir(), key=lambda p: p.name):
                if not entry.name.startswith(".") and (entry.is_dir() or entry.is_file()):
                    papers.append(entry)
    repos: list[Path] = []
    if repos_dir is not None and repos_dir.is_dir():
        with suppress(OSError):
            for entry in sorted(repos_dir.iterdir(), key=lambda p: p.name):
                if (
                    not entry.name.startswith(".")
                    and entry.is_dir()
                    and ((entry / ".git").exists() or (entry / "HEAD").is_file())
                ):
                    repos.append(entry)
    return tuple(papers), tuple(repos)


def count_cached_corpus_entries(
    *,
    literature_dir: Path | None,
    repos_dir: Path | None,
) -> tuple[int, int]:
    """Return `(cached_literature_entries, cached_git_repos)` on disk in O(entries)."""
    papers, repos = list_cached_corpus_entries(literature_dir=literature_dir, repos_dir=repos_dir)
    return len(papers), len(repos)


def research_manifest_path(session_directory: Path) -> Path:
    """Return `<session>/runtime/research/manifest.jsonl` shared by Explorer STUDY and `knowledge-1`."""
    return (
        session_directory.expanduser().resolve()
        / "runtime"
        / "research"
        / RESEARCH_MANIFEST_FILENAME
    )


def append_research_manifest_entry(
    session_directory: Path,
    *,
    source: str,
    local_path: str,
    kind: str = "other",
    added_by: str = "",
    notes: str = "",
) -> Path:
    """Atomically append one fetched-resource record to `<session>/runtime/research/manifest.jsonl`."""
    manifest = research_manifest_path(session_directory)
    clean_source = " ".join(source.split())
    clean_local = local_path.strip()
    if not clean_source and not clean_local:
        return manifest
    manifest.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    record: dict[str, str] = {
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "source": clean_source,
        "local_path": clean_local,
        "kind": (kind.strip() or "other"),
    }
    if added_by.strip():
        record["added_by"] = added_by.strip()
    if notes.strip():
        record["notes"] = " ".join(notes.split())[:240]
    encoded = (json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8")
    fd = os.open(manifest, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        os.write(fd, encoded)
    finally:
        os.close(fd)
    return manifest


def read_research_manifest(
    session_directory: Path,
    *,
    limit: int = 200,
) -> list[dict[str, str]]:
    """Read deduplicated entries from `<session>/runtime/research/manifest.jsonl` (newest wins)."""
    manifest = research_manifest_path(session_directory)
    if not manifest.is_file():
        return []
    deduped: dict[tuple[str, str], dict[str, str]] = {}
    with suppress(OSError, UnicodeError):
        for raw_line in manifest.read_text(encoding="utf-8", errors="replace").splitlines():
            stripped = raw_line.strip()
            if not stripped or not stripped.startswith("{"):
                continue
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError:
                continue
            if not isinstance(parsed, dict):
                continue
            src = str(parsed.get("source") or "").strip()
            loc = str(parsed.get("local_path") or "").strip()
            if not src and not loc:
                continue
            deduped[(src, loc)] = {str(k): str(v) for k, v in parsed.items() if v is not None}
    entries = list(deduped.values())
    return entries[-limit:] if limit > 0 else entries
