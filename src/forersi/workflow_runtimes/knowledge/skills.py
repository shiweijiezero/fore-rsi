# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Optional public/private Agent Skill discovery, disambiguation, and session snapshotting.

Resolves `--skill` CLI arguments and `BaseWorkflow.skills` declarations across priority tiers:
    1. Explicit filesystem path (`./my-skill`, `/abs/path/to/my-skill`, or `.../SKILL.md`)
    2. Project or repository private `local/skills/`
    3. Project or repository public `skills/`
    4. User-level private `<user_config_dir>/skills/` (`~/.config/forersi/skills/`)
    5. Packaged public `skills/` (`<prefix>/share/forersi/skills/`)

Any directory containing `SKILL.md` is treated as a leaf skill; targeting a parent category
directory expands deterministically to all leaf skills beneath it, while ambiguous bare names
across categories fail fast at CLI validation (exit code `2`). Active sessions snapshot mounted
skills physically into `<session>/runtime/skills/` (with `.claude-plugin/plugin.json` and
`skills/<slug>/SKILL.md`) so detached hosts, `forersi resume`, relocated sessions, `--ssh`
mirrors, and managed `rsi-default` inner sessions stay self-contained.
"""

from __future__ import annotations

import atexit
import hashlib
import json
import os
import re
import secrets
import shutil
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from tempfile import mkdtemp

from forersi.agent_runtimes.isolation import (
    SKIPPED_SKILL_WALK_DIRS as _SKIPPED_SKILL_WALK_DIRS,
)
from forersi.agent_runtimes.isolation import (
    assign_unique_skill_slugs as _assign_unique_skill_slugs,
)
from forersi.agent_runtimes.isolation import (
    collect_leaf_skill_dirs as _collect_leaf_skill_dirs,
)
from forersi.agent_runtimes.isolation import (
    iter_skill_files as _iter_skill_files,
)
from forersi.agent_runtimes.isolation import (
    link_or_copy_skill_directory as _link_or_copy_skill_directory,
)
from forersi.config import WorkflowConfig, user_config_dir
from forersi.utils.paths import (
    AGENT_ACCESSIBLE_DIR_MODE,
    exclusive_file_lock,
    remove_directory_tree,
    replace_path,
    write_private_text,
)
from forersi.workflow_runtimes.knowledge.resolver import discover_tiered_asset_roots

__all__ = [
    "CLAUDE_PLUGIN_DIR_NAME",
    "SESSION_SKILLS_DIR_NAME",
    "SKILLS_MANIFEST_FILENAME",
    "SKILL_FILENAME",
    "ResolvedSkill",
    "SnapshottedSkill",
    "build_antigravity_skills_manifest",
    "candidate_skill_roots",
    "discover_available_skills",
    "ensure_claude_skill_plugin_dir",
    "load_snapshotted_session_skills",
    "match_snapshotted_skills",
    "parse_skill_frontmatter",
    "resolve_skill_specs",
    "session_skills_root",
    "snapshot_session_skills",
    "validate_skill_directory",
]

SKILL_FILENAME = "SKILL.md"
SESSION_SKILLS_DIR_NAME = "skills"
SKILLS_MANIFEST_FILENAME = "manifest.json"
CLAUDE_PLUGIN_DIR_NAME = ".claude-plugin"
CLAUDE_PLUGIN_JSON_FILENAME = "plugin.json"

_SAFE_SLUG_RE = re.compile(r"[^A-Za-z0-9._-]+")
_PROCESS_CLAUDE_SHARDS_DIR: Path | None = None
_INLINE_YAML_COMMENT_RE = re.compile(r"\s+#")


def _process_claude_skill_shards_root() -> Path:
    """Return a process-scoped temp root for ad-hoc Claude skill shards, removed at process exit."""
    global _PROCESS_CLAUDE_SHARDS_DIR
    if _PROCESS_CLAUDE_SHARDS_DIR is not None and _PROCESS_CLAUDE_SHARDS_DIR.is_dir():
        return _PROCESS_CLAUDE_SHARDS_DIR
    root = Path(mkdtemp(prefix="forersi-claude-skill-shards-")).resolve()
    _PROCESS_CLAUDE_SHARDS_DIR = root
    atexit.register(remove_directory_tree, root, ignore_errors=True)
    return root


@dataclass(frozen=True, slots=True)
class ResolvedSkill:
    """Resolved leaf skill directory validated on disk before session snapshotting."""

    slug: str
    name: str
    description: str
    source_directory: Path
    skill_file: Path
    origin: str


@dataclass(frozen=True, slots=True)
class SnapshottedSkill:
    """Self-contained leaf skill materialized under `<session>/runtime/skills/skills/<slug>/`."""

    slug: str
    name: str
    description: str
    directory: Path
    skill_file: Path
    source_directory: str


def session_skills_root(session_directory: Path) -> Path:
    """Return `<session_directory>/runtime/skills`."""
    return (
        session_directory.expanduser().resolve()
        / WorkflowConfig.RUNTIME_DIR_NAME
        / SESSION_SKILLS_DIR_NAME
    )


def candidate_skill_roots(
    working_directory: Path | None = None,
) -> tuple[tuple[str, Path], ...]:
    """Return existing `(tier, directory)` skill roots in precedence order (`local`, `project`, `user`, `builtin`)."""
    return discover_tiered_asset_roots(
        SESSION_SKILLS_DIR_NAME,
        working_directory=working_directory,
    )


def _extract_yaml_frontmatter(text: str) -> tuple[dict[str, str] | None, int]:
    """Parse leading `---` YAML frontmatter (stripping optional UTF-8 BOM), returning `(fields, body_start)`."""
    lines = text.lstrip("\ufeff").splitlines()
    if not lines or lines[0].strip() != "---":
        return None, 0
    end_idx = next(
        (idx for idx in range(1, len(lines)) if lines[idx].strip() == "---"),
        None,
    )
    if end_idx is None:
        return None, 0
    return _parse_simple_yaml_mapping(lines[1:end_idx]), end_idx + 1


def parse_skill_frontmatter(skill_file: Path) -> tuple[str, str]:
    """Extract `(name, description)` from `SKILL.md` YAML frontmatter or Markdown fallback."""
    default_name = skill_file.parent.name
    try:
        text = skill_file.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return default_name, ""

    cleaned_text = text.lstrip("\ufeff")
    lines = cleaned_text.splitlines()
    frontmatter_fields, body_start = _extract_yaml_frontmatter(cleaned_text)
    name = ""
    description = ""
    if frontmatter_fields is not None:
        name = frontmatter_fields.get("name", "").strip()
        description = " ".join(frontmatter_fields.get("description", "").split())

    if not description:
        for raw_line in lines[body_start:]:
            stripped = raw_line.strip()
            if not stripped or stripped.startswith(("#", "<!--", "```")):
                continue
            description = " ".join(stripped.split())[:280]
            break

    return (name or default_name), description


def resolve_skill_specs(
    specs: Sequence[str | Path],
    *,
    working_directory: Path | None = None,
) -> tuple[ResolvedSkill, ...]:
    """Resolve CLI `--skill` and `BaseWorkflow.skills` entries into deduplicated `ResolvedSkill`s.

    Raises `ValueError` when a skill path or name does not exist, contains zero `SKILL.md` files,
    or matches multiple categories by bare name.
    """
    if not specs:
        return ()

    base_wd = (working_directory or Path.cwd()).expanduser().resolve()
    normalized_specs = _normalize_raw_skill_specs(specs, base_wd=base_wd)
    if not normalized_specs:
        return ()

    roots = candidate_skill_roots(base_wd)
    raw_matches: list[tuple[Path, str]] = []
    seen_dirs: set[Path] = set()

    for spec in normalized_specs:
        matched = _resolve_single_skill_spec(spec, base_wd=base_wd, roots=roots)
        for leaf_dir, origin in matched:
            resolved_dir = leaf_dir.resolve()
            _validate_leaf_skill_directory(resolved_dir)
            if resolved_dir not in seen_dirs:
                seen_dirs.add(resolved_dir)
                raw_matches.append((resolved_dir, origin))

    slugs = _assign_unique_skill_slugs([directory for directory, _ in raw_matches])
    resolved_skills: list[ResolvedSkill] = []
    for (directory, origin), slug in zip(raw_matches, slugs, strict=True):
        skill_file = directory / SKILL_FILENAME
        name, description = parse_skill_frontmatter(skill_file)
        resolved_skills.append(
            ResolvedSkill(
                slug=slug,
                name=name,
                description=description,
                source_directory=directory,
                skill_file=skill_file,
                origin=origin,
            )
        )
    return tuple(resolved_skills)


def discover_available_skills(
    working_directory: Path | None = None,
) -> tuple[ResolvedSkill, ...]:
    """Discover all valid leaf skills across `local/skills/`, `skills/`, user config, and packaged roots.

    Higher-precedence tiers shadow identical names from lower tiers, while distinct categories
    within the same tier (e.g. `cat-a/helper` and `cat-b/helper`) are both preserved and assigned
    disambiguated slugs.
    """
    base_wd = (working_directory or Path.cwd()).expanduser().resolve()
    roots = candidate_skill_roots(base_wd)
    raw_matches: list[tuple[Path, str, str, str, str]] = []
    seen_dirs: set[Path] = set()
    shadowed_names: set[str] = set()
    seen_rel_keys: set[str] = set()

    for tier in ("local", "project", "user", "builtin"):
        tier_roots = [root_dir for root_tier, root_dir in roots if root_tier == tier]
        if not tier_roots:
            continue
        tier_names: set[str] = set()
        for root_dir in tier_roots:
            resolved_root = root_dir.resolve()
            for leaf_dir in _collect_leaf_skill_dirs(root_dir):
                resolved_dir = leaf_dir.resolve()
                if resolved_dir in seen_dirs:
                    continue
                try:
                    _validate_leaf_skill_directory(resolved_dir)
                except (OSError, ValueError):
                    continue
                skill_file = resolved_dir / SKILL_FILENAME
                name, description = parse_skill_frontmatter(skill_file)
                rel_path = resolved_dir.relative_to(resolved_root).as_posix()
                rel_key = rel_path.lower()
                norm_name = _sanitize_skill_slug(name or resolved_dir.name).lower()
                seen_dirs.add(resolved_dir)
                if rel_key in seen_rel_keys or (norm_name and norm_name in shadowed_names):
                    continue
                seen_rel_keys.add(rel_key)
                if norm_name:
                    tier_names.add(norm_name)
                raw_matches.append((resolved_dir, tier, name, description, rel_path))
        shadowed_names.update(tier_names)

    if not raw_matches:
        return ()
    dir_counts: dict[str, int] = {}
    name_counts: dict[str, int] = {}
    for resolved_dir, _, name, _, _ in raw_matches:
        dir_key = _sanitize_skill_slug(resolved_dir.name).lower()
        name_key = _sanitize_skill_slug(name or resolved_dir.name).lower()
        dir_counts[dir_key] = dir_counts.get(dir_key, 0) + 1
        name_counts[name_key] = name_counts.get(name_key, 0) + 1

    results: list[ResolvedSkill] = []
    for resolved_dir, tier, name, description, rel_path in raw_matches:
        leaf_slug = _sanitize_skill_slug(resolved_dir.name)
        dir_key = leaf_slug.lower()
        name_key = _sanitize_skill_slug(name or resolved_dir.name).lower()
        display_slug = (
            rel_path
            if (dir_counts.get(dir_key, 0) > 1 or name_counts.get(name_key, 0) > 1)
            and "/" in rel_path
            else leaf_slug
        )
        results.append(
            ResolvedSkill(
                slug=display_slug,
                name=name,
                description=description,
                source_directory=resolved_dir,
                skill_file=resolved_dir / SKILL_FILENAME,
                origin=tier,
            )
        )
    return tuple(results)


def match_snapshotted_skills(
    all_skills: Sequence[SnapshottedSkill],
    requested: Sequence[str],
) -> tuple[SnapshottedSkill, ...]:
    """Select mounted skills from `all_skills` matching `requested` (case-insensitive slug first, unique name fallback)."""
    if not all_skills:
        return ()
    cleaned_tokens = [item.strip() for item in requested if item and item.strip()]
    if not cleaned_tokens:
        return tuple(all_skills)

    by_slug_low: dict[str, SnapshottedSkill] = {skill.slug.lower(): skill for skill in all_skills}
    by_name_low: dict[str, list[SnapshottedSkill]] = {}
    for skill in all_skills:
        by_name_low.setdefault(skill.name.lower(), []).append(skill)

    matched_slugs: set[str] = set()
    for token in cleaned_tokens:
        token_low = token.lower()
        if (slug_hit := by_slug_low.get(token_low)) is not None:
            matched_slugs.add(slug_hit.slug)
            continue
        name_hits = by_name_low.get(token_low, [])
        if len(name_hits) == 1:
            matched_slugs.add(name_hits[0].slug)

    return tuple(skill for skill in all_skills if skill.slug in matched_slugs)


def load_snapshotted_session_skills(session_directory: Path) -> tuple[SnapshottedSkill, ...]:
    """Read materialized `SnapshottedSkill`s from `<session_directory>/runtime/skills/`."""
    root = session_skills_root(session_directory)
    skills_container = root / "skills"
    if not skills_container.is_dir():
        return ()
    resolved_container = skills_container.resolve()

    manifest_entries: list[dict[str, object]] = []
    manifest_path = root / SKILLS_MANIFEST_FILENAME
    if manifest_path.is_file():
        with suppress(OSError, UnicodeError, json.JSONDecodeError):
            parsed = json.loads(manifest_path.read_text(encoding="utf-8"))
            if isinstance(parsed, dict) and isinstance(parsed.get("skills"), list):
                manifest_entries = [item for item in parsed["skills"] if isinstance(item, dict)]

    loaded: list[SnapshottedSkill] = []
    seen_slugs: set[str] = set()
    for entry in manifest_entries:
        slug = str(entry.get("slug") or "").strip()
        if not slug or slug in seen_slugs or "/" in slug or "\\" in slug or slug in (".", ".."):
            continue
        skill_dir = (skills_container / slug).resolve()
        if skill_dir == resolved_container or not skill_dir.is_relative_to(resolved_container):
            continue
        skill_file = skill_dir / SKILL_FILENAME
        if not skill_file.is_file() or not skill_file.resolve().is_relative_to(skill_dir):
            continue
        seen_slugs.add(slug)
        fallback_name, fallback_desc = parse_skill_frontmatter(skill_file)
        name = str(entry.get("name") or "").strip() or fallback_name
        description = str(entry.get("description") or "").strip() or fallback_desc
        source_dir = str(entry.get("source_directory") or str(skill_dir))
        loaded.append(
            SnapshottedSkill(
                slug=slug,
                name=name,
                description=description,
                directory=skill_dir,
                skill_file=skill_file,
                source_directory=source_dir,
            )
        )

    with suppress(OSError):
        for child in sorted(skills_container.iterdir()):
            if not child.is_dir() or child.is_symlink() or child.name in seen_slugs:
                continue
            skill_file = child / SKILL_FILENAME
            if not skill_file.is_file():
                continue
            resolved_child = child.resolve()
            name, description = parse_skill_frontmatter(skill_file)
            seen_slugs.add(child.name)
            loaded.append(
                SnapshottedSkill(
                    slug=child.name,
                    name=name,
                    description=description,
                    directory=resolved_child,
                    skill_file=resolved_child / SKILL_FILENAME,
                    source_directory=str(resolved_child),
                )
            )
    return tuple(loaded)


def snapshot_session_skills(
    session_directory: Path,
    resolved_skills: Sequence[ResolvedSkill],
    *,
    additive: bool = False,
    overwrite_existing: bool = True,
) -> tuple[SnapshottedSkill, ...]:
    """Materialize `resolved_skills` into `<session>/runtime/skills/` and write plugin metadata."""
    existing = load_snapshotted_session_skills(session_directory) if additive else ()
    if not resolved_skills and not existing:
        return ()

    root = session_skills_root(session_directory)
    skills_container = root / "skills"
    skills_container.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    with exclusive_file_lock(root / ".skills.lock", timeout_seconds=30.0):
        return _snapshot_session_skills_locked(
            session_directory,
            root,
            skills_container,
            resolved_skills,
            additive=additive,
            overwrite_existing=overwrite_existing,
        )


def _snapshot_session_skills_locked(
    session_directory: Path,
    root: Path,
    skills_container: Path,
    resolved_skills: Sequence[ResolvedSkill],
    *,
    additive: bool = False,
    overwrite_existing: bool = True,
) -> tuple[SnapshottedSkill, ...]:
    """Snapshot `resolved_skills` under `root/.skills.lock` with atomic directory swaps and shard sync."""
    existing = load_snapshotted_session_skills(session_directory) if additive else ()
    if not resolved_skills and not existing:
        return ()

    merged_by_slug: dict[str, SnapshottedSkill] = {}
    slug_by_source: dict[str, str] = {}
    existing_slugs: set[str] = set()
    existing_slug_by_name: dict[str, str] = {}
    stale_duplicate_dirs: list[Path] = []
    affected_existing_slugs: set[str] = set()
    for item in existing:
        norm_existing_name = _sanitize_skill_slug(item.name or item.slug).lower()
        canonical_slug = existing_slug_by_name.get(norm_existing_name)
        if canonical_slug is not None and canonical_slug != item.slug:
            base_prefix = f"{canonical_slug}-"
            if item.slug.startswith(base_prefix) and item.slug[len(base_prefix) :].isdecimal():
                canonical_item = merged_by_slug[canonical_slug]
                item_src_raw = item.source_directory.strip()
                canon_src_raw = canonical_item.source_directory.strip()
                item_src_path = Path(item_src_raw).expanduser() if item_src_raw else None
                canon_src_path = Path(canon_src_raw).expanduser() if canon_src_raw else None
                item_src_exists = bool(item_src_path is not None and item_src_path.exists())
                canon_src_exists = bool(canon_src_path is not None and canon_src_path.exists())
                same_source = bool(
                    item_src_raw == canon_src_raw
                    or (
                        item_src_exists
                        and canon_src_exists
                        and item_src_path is not None
                        and canon_src_path is not None
                        and item_src_path.resolve() == canon_src_path.resolve()
                    )
                    or (
                        item_src_exists
                        and item_src_path is not None
                        and item_src_path.resolve() == canonical_item.directory.resolve()
                    )
                )
                invalid_duplicate_source = bool(
                    not item_src_raw or (not item_src_exists and canon_src_exists)
                )
                if same_source or invalid_duplicate_source:
                    stale_duplicate_dirs.append(item.directory)
                    affected_existing_slugs.add(item.slug)
                    continue
        merged_by_slug[item.slug] = item
        existing_slugs.add(item.slug)
        slug_by_source[item.source_directory] = item.slug
        if norm_existing_name:
            existing_slug_by_name.setdefault(norm_existing_name, item.slug)
    for stale_dir in stale_duplicate_dirs:
        if stale_dir.exists() and not stale_dir.is_symlink():
            remove_directory_tree(stale_dir, ignore_errors=True)

    batch_name_counts: dict[str, int] = {}
    for skill in resolved_skills:
        norm_batch_name = _sanitize_skill_slug(skill.name or skill.slug).lower()
        if norm_batch_name:
            batch_name_counts[norm_batch_name] = batch_name_counts.get(norm_batch_name, 0) + 1

    for skill in resolved_skills:
        source_str = str(skill.source_directory.resolve())
        norm_skill_name = _sanitize_skill_slug(skill.name or skill.slug).lower()
        unique_name_in_batch = batch_name_counts.get(norm_skill_name, 0) == 1
        existing_name_slug = existing_slug_by_name.get(norm_skill_name) if norm_skill_name else None
        existing_name_item = merged_by_slug.get(existing_name_slug) if existing_name_slug else None
        existing_name_is_distinct_live_dir = bool(
            existing_name_item is not None
            and existing_name_item.source_directory != source_str
            and existing_name_item.directory.resolve() != skill.source_directory.resolve()
            and Path(existing_name_item.source_directory).exists()
        )
        if source_str in slug_by_source:
            target_slug = slug_by_source[source_str]
        elif (
            unique_name_in_batch
            and existing_name_slug is not None
            and not existing_name_is_distinct_live_dir
        ):
            target_slug = existing_name_slug
        elif skill.slug not in merged_by_slug:
            target_slug = skill.slug
        else:
            existing_item = merged_by_slug[skill.slug]
            norm_existing = _sanitize_skill_slug(existing_item.name or existing_item.slug).lower()
            existing_is_distinct_live_dir = (
                existing_item.source_directory != source_str
                and existing_item.directory.resolve() != skill.source_directory.resolve()
                and Path(existing_item.source_directory).exists()
            )
            if (
                existing_item.source_directory == source_str
                or skill.source_directory.resolve() == existing_item.directory.resolve()
                or (
                    unique_name_in_batch
                    and norm_existing == norm_skill_name
                    and not existing_is_distinct_live_dir
                )
            ):
                target_slug = skill.slug
            else:
                target_slug = _next_available_slug(skill.slug, set(merged_by_slug))

        target_dir = (skills_container / target_slug).resolve()
        if (
            additive
            and not overwrite_existing
            and target_slug in existing_slugs
            and target_dir.is_dir()
        ):
            continue
        if skill.source_directory.resolve() != target_dir:
            _copy_skill_directory(skill.source_directory, target_dir)
            if target_slug in existing_slugs:
                affected_existing_slugs.add(target_slug)

        skill_file = target_dir / SKILL_FILENAME
        name, description = parse_skill_frontmatter(skill_file)
        snapshotted = SnapshottedSkill(
            slug=target_slug,
            name=skill.name or name,
            description=skill.description or description,
            directory=target_dir,
            skill_file=skill_file,
            source_directory=source_str,
        )
        merged_by_slug[target_slug] = snapshotted
        slug_by_source[source_str] = target_slug

    shards_dir = root / "shards"
    if not additive:
        active_slugs = set(merged_by_slug)
        with suppress(OSError):
            for entry in skills_container.iterdir():
                if entry.name not in active_slugs:
                    if entry.is_dir() and not entry.is_symlink():
                        remove_directory_tree(entry, ignore_errors=True)
                    else:
                        entry.unlink(missing_ok=True)
        if shards_dir.exists():
            remove_directory_tree(shards_dir, ignore_errors=True)
    elif affected_existing_slugs and shards_dir.is_dir():
        # Rebuild affected skills inside in-use Claude plugin shards atomically in place instead
        # of deleting active `--plugin-dir` roots out from under running Claude seats.
        with suppress(OSError):
            for shard_entry in list(shards_dir.iterdir()):
                if not shard_entry.is_dir() or shard_entry.is_symlink():
                    continue
                shard_skills_dir = shard_entry / "skills"
                if not shard_skills_dir.is_dir():
                    continue
                for slug in affected_existing_slugs:
                    shard_skill_path = shard_skills_dir / slug
                    if not shard_skill_path.exists() and not shard_skill_path.is_symlink():
                        continue
                    updated_item = merged_by_slug.get(slug)
                    if updated_item is not None and updated_item.directory.is_dir():
                        _copy_skill_directory(updated_item.directory, shard_skill_path)
                    elif shard_skill_path.is_symlink() or shard_skill_path.is_file():
                        shard_skill_path.unlink(missing_ok=True)
                    else:
                        remove_directory_tree(shard_skill_path, ignore_errors=True)

    final_skills = tuple(merged_by_slug.values())
    _write_claude_plugin_manifest(root, plugin_name="forersi-session-skills")
    _write_skills_manifest(root, final_skills)
    return final_skills


def ensure_claude_skill_plugin_dir(
    skill_directories: Sequence[Path],
    *,
    base_root: Path | None = None,
) -> Path | None:
    """Return a Claude `--plugin-dir` root containing `.claude-plugin/plugin.json` and `skills/<slug>/`."""
    resolved_dirs = tuple(
        dict.fromkeys(
            Path(d).expanduser().resolve()
            for d in skill_directories
            if (Path(d).expanduser() / SKILL_FILENAME).is_file()
        )
    )
    if not resolved_dirs:
        return None

    inferred_root = base_root.expanduser().resolve() if base_root is not None else None
    if inferred_root is None:
        first_parent = resolved_dirs[0].parent
        if (
            first_parent.name == "skills"
            and (
                first_parent.parent / CLAUDE_PLUGIN_DIR_NAME / CLAUDE_PLUGIN_JSON_FILENAME
            ).is_file()
        ):
            inferred_root = first_parent.parent.resolve()

    # Always materialize a dedicated per-selection shard (even when all current pool skills match)
    # so hot-mounting a new session skill later never exposes it to existing seats.
    digest_hasher = hashlib.sha256()
    for d in sorted(resolved_dirs):
        digest_hasher.update(f"dir:{d}\n".encode())
        for src_file, rel_path in _iter_skill_files(d):
            with suppress(OSError):
                st = src_file.stat()
                digest_hasher.update(
                    f"{rel_path.as_posix()}:{st.st_ino}:{st.st_size}:{st.st_mtime_ns}\n".encode()
                )
    digest = digest_hasher.hexdigest()[:12]
    shard_parent = (
        inferred_root / "shards"
        if inferred_root is not None
        else _process_claude_skill_shards_root()
    )
    shard_root = (shard_parent / f"plugin-{digest}").resolve()
    shard_skills = shard_root / "skills"
    used_slugs = _assign_unique_skill_slugs(resolved_dirs)

    def _is_shard_ready() -> bool:
        return (
            shard_root / CLAUDE_PLUGIN_DIR_NAME / CLAUDE_PLUGIN_JSON_FILENAME
        ).is_file() and all((shard_skills / slug / SKILL_FILENAME).is_file() for slug in used_slugs)

    if _is_shard_ready():
        return shard_root

    shard_parent.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    lock_path = shard_parent / f".plugin-{digest}.lock"
    with exclusive_file_lock(lock_path, timeout_seconds=30.0):
        if _is_shard_ready():
            return shard_root
        staging_root = shard_parent / f".plugin-{digest}-{os.getpid()}-{secrets.token_hex(4)}"
        staging_skills = staging_root / "skills"
        try:
            staging_skills.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
            for source_dir, slug in zip(resolved_dirs, used_slugs, strict=True):
                _link_or_copy_skill_directory(source_dir, staging_skills / slug)
            _write_claude_plugin_manifest(
                staging_root,
                plugin_name=f"forersi-skills-{digest}",
            )
            if shard_root.exists():
                remove_directory_tree(shard_root, ignore_errors=True)
            replace_path(staging_root, shard_root)
        finally:
            if staging_root.exists():
                remove_directory_tree(staging_root, ignore_errors=True)
    return shard_root


def build_antigravity_skills_manifest(
    skill_directories: Sequence[Path],
) -> dict[str, object] | None:
    """Build `.agents/skills.json` `entries` payload (1-level parent scan + `include_only`) for Antigravity."""
    resolved_dirs = tuple(
        dict.fromkeys(
            Path(d).expanduser().resolve()
            for d in skill_directories
            if (Path(d).expanduser() / SKILL_FILENAME).is_file()
        )
    )
    if not resolved_dirs:
        return None
    grouped: dict[Path, list[str]] = {}
    for directory in resolved_dirs:
        parent = directory.parent.resolve()
        names = grouped.setdefault(parent, [])
        if directory.name not in names:
            names.append(directory.name)
    entries = [
        {"path": str(parent_dir), "include_only": names} for parent_dir, names in grouped.items()
    ]
    return {"entries": entries}


# ------------------------------------------------------------------
# Internal discovery, disambiguation, frontmatter, and file helpers
# ------------------------------------------------------------------


def _normalize_raw_skill_specs(
    specs: Sequence[str | Path],
    *,
    base_wd: Path,
) -> list[str | Path]:
    """Flatten comma-separated string specs while preserving existing paths containing commas."""
    normalized: list[str | Path] = []
    for entry in specs:
        if isinstance(entry, Path):
            normalized.append(entry)
            continue
        raw = str(entry).strip()
        if not raw:
            continue
        expanded = Path(raw).expanduser()
        path_exists = expanded.exists() or (
            not expanded.is_absolute() and (base_wd / expanded).exists()
        )
        parts = (raw,) if ("," not in raw or path_exists) else tuple(raw.split(","))
        for part in parts:
            cleaned = part.strip()
            if cleaned:
                normalized.append(cleaned)
    return normalized


def _is_explicit_filesystem_spec(raw: str) -> bool:
    """Return whether `raw` explicitly uses path anchors (`/`, `./`, `../`, `~`, `.`, `\\`, or drive)."""
    return (
        raw in {".", ".."}
        or raw.startswith(("/", "./", "../", "~"))
        or "\\" in raw
        or (len(raw) >= 2 and raw[0].isalpha() and raw[1] == ":")
    )


def _resolve_single_skill_spec(
    spec: str | Path,
    *,
    base_wd: Path,
    roots: Sequence[tuple[str, Path]],
) -> list[tuple[Path, str]]:
    """Resolve one `spec` into `[(leaf_skill_dir, origin), ...]` or raise `ValueError`."""
    if isinstance(spec, Path):
        return [
            (d, "path")
            for d in _expand_explicit_skill_path(spec, base_wd=base_wd, raw_label=str(spec))
        ]

    raw = spec.strip()
    if _is_explicit_filesystem_spec(raw):
        return [
            (d, "path")
            for d in _expand_explicit_skill_path(Path(raw), base_wd=base_wd, raw_label=raw)
        ]

    # Check relative path in `base_wd` if it exists and contains at least one leaf `SKILL.md`
    # (skipping a top-level `skills/` folder that contains only README files and zero skills).
    local_candidate = (base_wd / raw).expanduser()
    root_paths = {root_dir for _, root_dir in roots}
    if local_candidate.exists() and local_candidate.resolve() not in root_paths:
        if local_candidate.is_file() and local_candidate.name == SKILL_FILENAME:
            return [(local_candidate.parent.resolve(), "path")]
        if local_candidate.is_dir():
            local_leaves = _collect_leaf_skill_dirs(local_candidate)
            if local_leaves:
                return [(d, "path") for d in local_leaves]

    normalized_rel = raw.replace("\\", "/").strip("/")
    if not normalized_rel:
        raise ValueError(f"Invalid empty --skill target: {spec!r}.")

    tiers = ("local", "project", "user", "builtin")
    if "/" in normalized_rel:
        for tier in tiers:
            tier_matches: list[tuple[Path, str]] = []
            for root_tier, root_dir in roots:
                if root_tier != tier:
                    continue
                target = _resolve_relative_path_under_root(root_dir, normalized_rel)
                if target is None:
                    continue
                if target.is_file() and target.name == SKILL_FILENAME:
                    tier_matches.append((target.parent, tier))
                elif target.is_dir():
                    tier_matches.extend((d, tier) for d in _collect_leaf_skill_dirs(target))
            if tier_matches:
                return tier_matches
        raise ValueError(
            f"Skill {raw!r} not found (searched local/skills/, skills/, {user_config_dir() / 'skills'}, and packaged skills/)."
        )

    # Bare name without `/`: check tier-by-tier with strict disambiguation across categories
    # (exact match first, then case-insensitive, then disambiguated `<parent>-<slug>`).
    normalized_low = normalized_rel.lower()
    for tier in tiers:
        tier_roots = [root_dir for root_tier, root_dir in roots if root_tier == tier]
        if not tier_roots:
            continue

        all_tier_leaves: list[tuple[Path, Path, str]] = []
        seen_all_leaves: set[Path] = set()
        for root_dir in tier_roots:
            for leaf_dir in _collect_leaf_skill_dirs(root_dir):
                if leaf_dir in seen_all_leaves:
                    continue
                seen_all_leaves.add(leaf_dir)
                fm_name, _ = parse_skill_frontmatter(leaf_dir / SKILL_FILENAME)
                all_tier_leaves.append((root_dir, leaf_dir, fm_name))

        for case_insensitive in (False, True):
            leaf_candidates: list[tuple[Path, Path]] = []
            seen_leaf_rels: set[str] = set()
            for root_dir, leaf_dir, fm_name in all_tier_leaves:
                matched = (
                    (leaf_dir.name.lower() == normalized_low or fm_name.lower() == normalized_low)
                    if case_insensitive
                    else (leaf_dir.name == normalized_rel or fm_name == normalized_rel)
                )
                if not matched:
                    continue
                rel_label = leaf_dir.relative_to(root_dir).as_posix()
                if rel_label in seen_leaf_rels:
                    continue
                seen_leaf_rels.add(rel_label)
                leaf_candidates.append((root_dir, leaf_dir))
            if len(leaf_candidates) == 1:
                return [(leaf_candidates[0][1], tier)]
            if len(leaf_candidates) > 1:
                labels = [
                    leaf_dir.relative_to(root_dir).as_posix()
                    for root_dir, leaf_dir in leaf_candidates
                ]
                raise ValueError(
                    f"Skill name {raw!r} is ambiguous across multiple categories: "
                    f"{', '.join(labels)}. Pass '<category>/{raw}' or an explicit path."
                )

        for case_insensitive in (False, True):
            category_candidates: list[tuple[Path, Path, list[Path]]] = []
            seen_cat_dirs: set[Path] = set()
            seen_cat_rels: set[str] = set()
            for root_dir in tier_roots:
                for cat_dir in _collect_category_dirs_by_name(
                    root_dir,
                    normalized_rel,
                    case_insensitive=case_insensitive,
                ):
                    if cat_dir in seen_cat_dirs:
                        continue
                    leaves = _collect_leaf_skill_dirs(cat_dir)
                    if leaves:
                        rel_label = cat_dir.relative_to(root_dir).as_posix()
                        seen_cat_dirs.add(cat_dir)
                        if rel_label in seen_cat_rels:
                            continue
                        seen_cat_rels.add(rel_label)
                        category_candidates.append((root_dir, cat_dir, leaves))
            if len(category_candidates) == 1:
                return [(d, tier) for d in category_candidates[0][2]]
            if len(category_candidates) > 1:
                labels = [
                    cat_dir.relative_to(root_dir).as_posix()
                    for root_dir, cat_dir, _ in category_candidates
                ]
                raise ValueError(
                    f"Skill category {raw!r} is ambiguous across multiple paths: "
                    f"{', '.join(labels)}. Pass an explicit relative category path."
                )

        if all_tier_leaves:
            tier_slugs = _assign_unique_skill_slugs([leaf for _, leaf, _ in all_tier_leaves])
            slug_matches = [
                leaf
                for (_, leaf, _), slug in zip(all_tier_leaves, tier_slugs, strict=True)
                if slug.lower() == normalized_low
            ]
            if len(slug_matches) == 1:
                return [(slug_matches[0], tier)]

    # Cross-tier disambiguated slug fallback (matches slugs surfaced by `discover_available_skills`).
    discovered_matches = [
        (item.source_directory, item.origin)
        for item in discover_available_skills(base_wd)
        if item.slug.lower() == normalized_low
    ]
    if len(discovered_matches) == 1:
        return discovered_matches

    raise ValueError(
        f"Skill {raw!r} not found (searched local/skills/, skills/, {user_config_dir() / 'skills'}, and packaged skills/)."
    )


def validate_skill_directory(skill_dir: Path) -> tuple[str, str]:
    """Verify `skill_dir` has valid `SKILL.md` frontmatter (`name`, `description`) and safe symlinks."""
    resolved_root = skill_dir.resolve()
    skill_file = skill_dir / SKILL_FILENAME
    if skill_file.is_symlink():
        try:
            target_skill = skill_file.resolve(strict=True)
        except OSError as error:
            raise ValueError(f"Skill file {skill_file} is a dangling symbolic link.") from error
        if not target_skill.is_relative_to(resolved_root):
            raise ValueError(
                f"Skill file {skill_file} points outside its skill directory ({target_skill})."
            )
    if not skill_file.is_file():
        raise ValueError(f"Missing {SKILL_FILENAME} in skill directory: {skill_dir}")
    try:
        content = skill_file.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        raise ValueError(f"Unreadable UTF-8 {SKILL_FILENAME} in {skill_dir}: {error}") from error
    if not content.strip():
        raise ValueError(f"Skill file {skill_file} must not be empty.")
    frontmatter_fields, _ = _extract_yaml_frontmatter(content)
    if frontmatter_fields is None:
        raise ValueError(
            f"Skill file {skill_file} must begin with a valid `---` YAML frontmatter block."
        )
    name = frontmatter_fields.get("name", "").strip()
    description = " ".join(frontmatter_fields.get("description", "").split())
    if not name:
        raise ValueError(
            f"Skill file {skill_file} YAML frontmatter must define a non-empty `name`."
        )
    if not description:
        raise ValueError(
            f"Skill file {skill_file} YAML frontmatter must define a non-empty `description`."
        )

    def check_symlinks(current: Path) -> None:
        try:
            entries = sorted(current.iterdir(), key=lambda p: p.name)
        except OSError:
            return
        for entry in entries:
            if entry.name in _SKIPPED_SKILL_WALK_DIRS:
                continue
            if entry.is_symlink():
                try:
                    resolved_target = entry.resolve(strict=True)
                except OSError as error:
                    raise ValueError(
                        f"Skill directory {resolved_root} contains a dangling symbolic link: {entry}"
                    ) from error
                if not resolved_target.is_relative_to(resolved_root):
                    raise ValueError(
                        f"Skill directory {resolved_root} contains an out-of-bounds symbolic link: "
                        f"{entry} -> {resolved_target}"
                    )
                continue
            if entry.is_dir():
                check_symlinks(entry)

    check_symlinks(resolved_root)
    return name, description


def _validate_leaf_skill_directory(skill_dir: Path) -> None:
    """Validate `skill_dir` frontmatter and symlinks before resolution or snapshotting."""
    validate_skill_directory(skill_dir)


def _expand_explicit_skill_path(
    path_spec: Path,
    *,
    base_wd: Path,
    raw_label: str,
) -> list[Path]:
    """Validate an explicit filesystem skill path and expand it to 1+ leaf skill directories."""
    expanded = path_spec.expanduser()
    candidate = expanded.resolve() if expanded.is_absolute() else (base_wd / expanded).resolve()
    if not candidate.exists():
        raise ValueError(f"Skill path not found: {raw_label}")
    if candidate.is_file():
        if candidate.name != SKILL_FILENAME:
            raise ValueError(
                f"Skill file path must point to {SKILL_FILENAME} or a skill directory: {raw_label}"
            )
        return [candidate.parent.resolve()]
    if not candidate.is_dir():
        raise ValueError(f"Skill path is not a directory: {raw_label}")
    leaves = _collect_leaf_skill_dirs(candidate)
    if not leaves:
        raise ValueError(f"No {SKILL_FILENAME} found under skill directory: {raw_label}")
    return leaves


def _resolve_relative_path_under_root(root_dir: Path, normalized_rel: str) -> Path | None:
    """Resolve `normalized_rel` strictly inside `root_dir`, preserving canonical on-disk casing across OSes."""
    resolved_root = root_dir.resolve()
    segments = [seg for seg in normalized_rel.split("/") if seg]
    if not segments or any(seg in (".", "..") for seg in segments):
        return None
    current = resolved_root
    for segment in segments:
        if not current.is_dir():
            return None
        try:
            children = list(current.iterdir())
        except OSError:
            return None
        exact_matches = [child for child in children if child.name == segment]
        if len(exact_matches) == 1:
            current = exact_matches[0]
            continue
        seg_low = segment.lower()
        ci_matches = [child for child in children if child.name.lower() == seg_low]
        if len(ci_matches) != 1:
            return None
        current = ci_matches[0]
    resolved_target = current.resolve()
    if not resolved_target.is_relative_to(resolved_root) or not resolved_target.exists():
        return None
    return resolved_target


def _collect_category_dirs_by_name(
    root: Path,
    target_name: str,
    *,
    case_insensitive: bool = False,
) -> list[Path]:
    """Collect non-leaf category directories under `root` whose basename matches `target_name`."""
    resolved_root = root.expanduser().resolve()
    target_low = target_name.lower()
    matches: list[Path] = []

    def walk(current: Path) -> None:
        try:
            children = sorted(current.iterdir(), key=lambda p: p.name)
        except OSError:
            return
        for child in children:
            if (
                not child.is_dir()
                or child.is_symlink()
                or child.name.startswith(".")
                or child.name in _SKIPPED_SKILL_WALK_DIRS
                or (child / SKILL_FILENAME).is_file()
            ):
                continue
            name_matches = (
                child.name.lower() == target_low if case_insensitive else child.name == target_name
            )
            if name_matches:
                matches.append(child.resolve())
            walk(child)

    walk(resolved_root)
    return matches


def _strip_yaml_scalar_value(raw_value: str) -> str:
    """Unquote a single-line YAML scalar or strip an unquoted inline `#` comment."""
    value = raw_value.lstrip("\ufeff").strip()
    if not value:
        return ""
    quote = value[0]
    if quote in {'"', "'"}:
        idx = 1
        while idx < len(value):
            ch = value[idx]
            if quote == '"' and ch == "\\" and idx + 1 < len(value):
                idx += 2
                continue
            if ch == quote:
                if quote == "'" and idx + 1 < len(value) and value[idx + 1] == "'":
                    idx += 2
                    continue
                trailing = value[idx + 1 :].strip()
                if not trailing or trailing.startswith("#"):
                    inner = value[1:idx]
                    return inner.replace("''", "'") if quote == "'" else inner.replace('\\"', '"')
                break
            idx += 1
    if value.startswith("#"):
        return ""
    return _INLINE_YAML_COMMENT_RE.split(value, maxsplit=1)[0].strip()


def _parse_simple_yaml_mapping(lines: Sequence[str]) -> dict[str, str]:
    """Parse flat `key: value` (including folded/block/plain multiline scalars, BOM, and inline `#` comments)."""
    result: dict[str, str] = {}
    idx = 0
    while idx < len(lines):
        raw = lines[idx].lstrip("\ufeff")
        stripped = raw.strip()
        if not stripped or stripped.startswith("#") or ":" not in raw or raw[:1].isspace():
            idx += 1
            continue
        key, _, rest = raw.partition(":")
        clean_key = key.strip()
        raw_val = rest.strip()
        block_indicator = _INLINE_YAML_COMMENT_RE.split(raw_val, maxsplit=1)[0].strip()
        if block_indicator in {"|", ">", "|-", ">-", "|+", ">+"}:
            block_lines: list[str] = []
            idx += 1
            while idx < len(lines):
                cont = lines[idx].lstrip("\ufeff")
                if cont.strip() and not cont[:1].isspace():
                    break
                block_lines.append(cont.strip())
                idx += 1
            result[clean_key] = " ".join(part for part in block_lines if part)
            continue
        first_val = _strip_yaml_scalar_value(raw_val)
        parts: list[str] = [first_val] if first_val else []
        idx += 1
        while idx < len(lines):
            cont = lines[idx].lstrip("\ufeff")
            cont_stripped = cont.strip()
            if cont_stripped and not cont[:1].isspace():
                break
            if cont_stripped and not cont_stripped.startswith("#"):
                cleaned_cont = _strip_yaml_scalar_value(cont_stripped)
                if cleaned_cont:
                    parts.append(cleaned_cont)
            idx += 1
        result[clean_key] = " ".join(parts)
    return result


def _sanitize_skill_slug(raw_name: str) -> str:
    """Normalize `raw_name` to a safe filesystem directory slug."""
    cleaned = _SAFE_SLUG_RE.sub("-", raw_name.strip()).strip("-.")
    return cleaned or "skill"


def _next_available_slug(base_slug: str, occupied: set[str]) -> str:
    """Return `base_slug` or `<base_slug>-2`, `<base_slug>-3`, ... not in `occupied`."""
    if base_slug not in occupied:
        return base_slug
    counter = 2
    while f"{base_slug}-{counter}" in occupied:
        counter += 1
    return f"{base_slug}-{counter}"


def _copy_skill_directory(source_dir: Path, target_dir: Path) -> None:
    """Copy a leaf skill tree into a sibling staging directory and atomically swap into `target_dir`."""
    target_parent = target_dir.parent
    target_parent.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    token = f"{os.getpid()}-{secrets.token_hex(4)}"
    staging_dir = target_parent / f".staging-{target_dir.name}-{token}"
    backup_dir = target_parent / f".backup-{target_dir.name}-{token}"
    moved_existing = False
    try:
        staging_dir.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
        for source_file, rel_path in _iter_skill_files(source_dir):
            destination = staging_dir / rel_path
            destination.parent.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
            shutil.copy2(source_file, destination)
        if target_dir.exists() or target_dir.is_symlink():
            replace_path(target_dir, backup_dir)
            moved_existing = True
        try:
            replace_path(staging_dir, target_dir)
        except BaseException:
            if moved_existing and backup_dir.exists() and not target_dir.exists():
                with suppress(OSError):
                    replace_path(backup_dir, target_dir)
            raise
    finally:
        if staging_dir.exists():
            remove_directory_tree(staging_dir, ignore_errors=True)
        if backup_dir.exists() or backup_dir.is_symlink():
            if backup_dir.is_symlink() or backup_dir.is_file():
                backup_dir.unlink(missing_ok=True)
            else:
                remove_directory_tree(backup_dir, ignore_errors=True)


def _write_claude_plugin_manifest(plugin_root: Path, *, plugin_name: str) -> None:
    """Write `.claude-plugin/plugin.json` inside `plugin_root` for `claude --plugin-dir`."""
    manifest_dir = plugin_root / CLAUDE_PLUGIN_DIR_NAME
    manifest_dir.mkdir(mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True)
    payload = {
        "name": plugin_name,
        "version": "1.0.0",
        "description": "ForeRSI dynamically mounted session skills.",
    }
    write_private_text(
        manifest_dir / CLAUDE_PLUGIN_JSON_FILENAME,
        json.dumps(payload, indent=2, ensure_ascii=False) + "\n",
    )


def _write_skills_manifest(root: Path, skills: Sequence[SnapshottedSkill]) -> None:
    """Persist `<session>/runtime/skills/manifest.json`."""
    payload = {
        "skills": [
            {
                "slug": item.slug,
                "name": item.name,
                "description": item.description,
                "source_directory": item.source_directory,
            }
            for item in skills
        ]
    }
    write_private_text(
        root / SKILLS_MANIFEST_FILENAME,
        json.dumps(payload, indent=2, ensure_ascii=False) + "\n",
    )
