# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the InferRSI-Serving and ForeRSI projects
# Adapted from Truth-Ke/InferRSI-Serving (inferrsi_serving/eager/scripts/scan_env_gates.py, Apache-2.0).

"""Discover environment-variable readers on observed Eager call stacks and verify source `if` gates.

Walks AST scopes for every Python file on observed steady stacks — active function bodies, owning
class `__init__`/`__post_init__`/`__new__`, and module top-level assignments — detecting
`os.getenv`, `os.environ`, `envs.*` (with import aliases), direct `from *.envs import VAR`, and
`get_*_env_var` across SGLang, vLLM, and plugins. Zero third-party dependencies; Python 3.10+.
"""

from __future__ import annotations

import argparse
import ast
import collections
import json
import os
import re
from pathlib import Path
from typing import Any

from trace_core import is_steady, load_inventory

__all__ = ["discover_readers", "is_steady", "load_inventory", "main", "scan"]

SKIP_DIRS = {".git", "__pycache__", "build", "dist", ".mypy_cache", ".pytest_cache", ".ruff_cache"}
_FRAME_RE = re.compile(r"(.+?\.py)(?:\((\d+)\)|:(\d+)):?\s*(.*)")
_ENV_RE = re.compile(r"[A-Z][A-Z0-9_]*")
_INIT_NAMES = frozenset({"__init__", "__post_init__", "__new__"})
_GET_ENV_RE = re.compile(r"(?:^|\.)get_(?:(?:bool|int|str|float)_)?env_var$")


def patterns_for(var: str) -> list[re.Pattern[str]]:
    v = re.escape(var)
    return [
        re.compile(rf"""["']{v}["']"""),
        re.compile(rf"\b\w*envs\w*\.{v}\b"),
        re.compile(rf"get_(?:(?:bool|int|str|float)_)?env_var\(\s*[\"']{v}[\"']"),
        re.compile(rf"(?:os\.)?getenv\(\s*[\"']{v}[\"']"),
        re.compile(rf"(?:os\.)?environ(?:\.get)?[\(\[]\s*[\"']{v}[\"']"),
    ]


def _binding(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "worker": row.get("worker", f"rank-{row.get('rank', 0)}"),
        "phase": row.get("phase"),
        "rank": row.get("rank"),
        "id": row.get("id"),
    }


def _eligible(row: dict[str, Any]) -> bool:
    return is_steady(row) and any(
        row.get(k) for k in ("stack", "code_leaf", "code_layer", "code_model")
    )


def _resolve_path(raw: str, roots: list[str]) -> Path | None:
    cand = Path(raw)
    if cand.is_absolute() and cand.is_file():
        return cand.resolve()
    raw_posix = raw.replace("\\", "/")
    for root in roots:
        base = Path(root).resolve()
        rel = (
            base / Path(*cand.parts[1:])
            if (cand.parts and cand.parts[0] == base.name)
            else (base / cand)
        ).resolve()
        if rel.is_relative_to(base) and rel.is_file():
            return rel
        marker = f"/{base.name}/"
        pos = raw_posix.rfind(marker)
        while pos != -1:
            sub = (base / raw_posix[pos + len(marker) :]).resolve()
            if sub.is_relative_to(base) and sub.is_file():
                return sub
            pos = raw_posix.rfind(marker, 0, pos + len(marker) - 1)
    return None


def _collect_aliases(
    tree: ast.AST,
) -> tuple[set[str], set[str], set[str], set[str], list[tuple[str, int]]]:
    os_a, getenv_a, environ_a, envs_a = {"os"}, {"getenv"}, {"environ"}, {"envs"}
    direct_imports: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                loc = a.asname or a.name.split(".")[-1]
                if a.name == "os":
                    os_a.add(a.asname or "os")
                elif a.name.endswith((".envs", ".environ")) or a.name in {"envs", "environ"}:
                    envs_a.add(loc)
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            for a in node.names:
                loc = a.asname or a.name
                if mod == "os" and a.name == "getenv":
                    getenv_a.add(loc)
                elif mod == "os" and a.name == "environ":
                    environ_a.add(loc)
                elif a.name in {"envs", "environ"}:
                    envs_a.add(loc)
                elif (
                    mod.endswith((".envs", ".environ")) or mod in {"envs", "environ"}
                ) and _ENV_RE.fullmatch(a.name):
                    direct_imports.append((a.name, getattr(node, "lineno", 1)))
    return os_a, getenv_a, environ_a, envs_a, direct_imports


def _env_from_node(
    node: ast.AST, os_a: set[str], getenv_a: set[str], environ_a: set[str], envs_a: set[str]
) -> str | None:
    if isinstance(node, ast.Attribute):
        return (
            node.attr
            if (ast.unparse(node.value) in envs_a and _ENV_RE.fullmatch(node.attr))
            else None
        )
    if isinstance(node, ast.Call):
        if not (
            node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
        ):
            return None
        cand = node.args[0].value
        if not _ENV_RE.fullmatch(cand):
            return None
        fn = ast.unparse(node.func)
        if (
            fn in getenv_a
            or any(fn in {f"{a}.getenv", f"{a}.environ.get"} for a in os_a)
            or any(fn == f"{a}.get" for a in environ_a)
            or _GET_ENV_RE.search(fn)
        ):
            return cand
        return None
    if isinstance(node, ast.Subscript):
        if (
            isinstance(node.slice, ast.Constant)
            and isinstance(node.slice.value, str)
            and _ENV_RE.fullmatch(node.slice.value)
        ):
            tgt = ast.unparse(node.value)
            if tgt in environ_a or any(tgt == f"{a}.environ" for a in os_a):
                return node.slice.value
        return None
    if (
        isinstance(node, ast.Compare)
        and len(node.ops) == 1
        and len(node.comparators) == 1
        and isinstance(node.ops[0], (ast.In, ast.NotIn))
        and isinstance(node.left, ast.Constant)
        and isinstance(node.left.value, str)
        and _ENV_RE.fullmatch(node.left.value)
    ):
        rhs = ast.unparse(node.comparators[0])
        if rhs in environ_a or any(rhs == f"{a}.environ" for a in os_a):
            return node.left.value
    return None


def _dedup(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen, out = set(), []
    for item in items:
        key = (item.get("worker"), item.get("phase"), item.get("rank"), item.get("id"))
        if key not in seen:
            seen.add(key)
            out.append(item)
    return out


def discover_readers(inventories: list[str], roots: list[str]) -> dict[str, Any]:
    """Bind env reads in active stack functions, owning class `__init__`, and module top-level."""
    files: dict[Path, list[tuple[int, str, dict[str, Any]]]] = collections.defaultdict(list)
    missing: set[str] = set()
    for inv in inventories:
        for row in load_inventory(inv):
            if not _eligible(row):
                continue
            frames = set(str(row.get("stack", "")).split(" <- "))
            frames.update(str(row.get(k, "")) for k in ("code_leaf", "code_layer", "code_model"))
            for fr in sorted(frames):
                m = _FRAME_RE.match(fr.strip())
                if not m:
                    continue
                resolved = _resolve_path(m[1], roots)
                if resolved is not None:
                    files[resolved].append((int(m[2] or m[3]), m[4].strip(), _binding(row)))
                else:
                    missing.add(m[1])

    readers: dict[str, list[dict[str, Any]]] = collections.defaultdict(list)
    for path, sites in sorted(files.items()):
        try:
            tree = ast.parse(path.read_text(encoding="utf-8", errors="replace"))
        except (OSError, SyntaxError):
            missing.add(str(path))
            continue

        os_a, getenv_a, environ_a, envs_a, direct_imports = _collect_aliases(tree)
        fns: list[ast.FunctionDef | ast.AsyncFunctionDef] = []
        fn_cls: dict[ast.AST, ast.ClassDef] = {}
        cls_inits: dict[ast.ClassDef, list[ast.FunctionDef | ast.AsyncFunctionDef]] = (
            collections.defaultdict(list)
        )

        def _index(
            node: ast.AST,
            cur_cls: ast.ClassDef | None = None,
            _fns: list[ast.FunctionDef | ast.AsyncFunctionDef] = fns,
            _fcls: dict[ast.AST, ast.ClassDef] = fn_cls,
            _ci: dict[ast.ClassDef, list[ast.FunctionDef | ast.AsyncFunctionDef]] = cls_inits,
        ) -> None:
            for ch in ast.iter_child_nodes(node):
                if isinstance(ch, ast.ClassDef):
                    _index(ch, ch)
                elif isinstance(ch, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    _fns.append(ch)
                    if cur_cls is not None:
                        _fcls[ch] = cur_cls
                        if ch.name in _INIT_NAMES:
                            _ci[cur_cls].append(ch)
                    _index(ch, None)
                else:
                    _index(ch, cur_cls)

        _index(tree)
        fn_scopes: dict[ast.AST, list[dict[str, Any]]] = collections.defaultdict(list)
        cls_scopes: dict[ast.ClassDef, list[dict[str, Any]]] = collections.defaultdict(list)
        file_ev = _dedup([ev for _, _, ev in sites])
        for line, name, ev in sites:
            for fn in fns:
                end_ln = getattr(fn, "end_lineno", fn.lineno) or fn.lineno
                if fn.lineno <= line <= end_ln and fn.name == name:
                    fn_scopes[fn].append(ev)
                    if fn in fn_cls:
                        cls_scopes[fn_cls[fn]].append(ev)

        init_scopes = {
            init_fn: (f"{cls.name}.{init_fn.name}", _dedup(evs))
            for cls, evs in cls_scopes.items()
            for init_fn in cls_inits.get(cls, ())
            if init_fn not in fn_scopes
        }
        seen_hits: set[tuple[str, int, str]] = set()

        for env_name, ln in direct_imports:
            if (env_name, ln, "<module>") not in seen_hits:
                seen_hits.add((env_name, ln, "<module>"))
                readers[env_name].append(
                    {
                        "file": str(path),
                        "line": ln,
                        "scope": "module_top",
                        "function": "<module>",
                        "evidence": file_ev,
                    }
                )

        for node in ast.walk(tree):
            env_name = _env_from_node(node, os_a, getenv_a, environ_a, envs_a)
            if env_name is None:
                continue
            ln = getattr(node, "lineno", -1)
            owner = max(
                (
                    fn
                    for fn in fns
                    if fn.lineno <= ln <= (getattr(fn, "end_lineno", fn.lineno) or fn.lineno)
                ),
                key=lambda fn: fn.lineno,
                default=None,
            )
            if owner is None:
                scope, fn_name, evs = "module_top", "<module>", file_ev
            elif owner in fn_scopes:
                cls = fn_cls.get(owner)
                scope, fn_name, evs = (
                    "function",
                    (f"{cls.name}.{owner.name}" if cls else owner.name),
                    _dedup(fn_scopes[owner]),
                )
            elif owner in init_scopes:
                scope, (fn_name, evs) = "class_init", init_scopes[owner]
            else:
                continue
            if (env_name, ln, fn_name) not in seen_hits:
                seen_hits.add((env_name, ln, fn_name))
                readers[env_name].append(
                    {
                        "file": str(path),
                        "line": ln,
                        "scope": scope,
                        "function": fn_name,
                        "evidence": evs,
                    }
                )

    return {
        "files": sorted(map(str, files)),
        "missing": sorted(missing),
        "leads": dict(sorted(readers.items())),
    }


def scan(root: str, matchers: list[re.Pattern[str]], context: int) -> list[dict[str, Any]]:
    hits: list[dict[str, Any]] = []
    for dp, dns, fns in os.walk(root):
        dns[:] = [d for d in dns if d not in SKIP_DIRS]
        for fn in fns:
            if not fn.endswith((".py", ".cpp", ".cc", ".cu", ".hip", ".h", ".hpp", ".cuh")):
                continue
            path = os.path.join(dp, fn)
            try:
                lines = Path(path).read_text(encoding="utf-8", errors="replace").splitlines()
            except OSError:
                continue
            for idx, line in enumerate(lines):
                if line.lstrip().startswith("#") or not any(p.search(line) for p in matchers):
                    continue
                prev = lines[idx - 1].strip() if idx > 0 else ""
                kind = (
                    "declaration"
                    if re.search(r"^\s*[\w.]+\s*=\s*Env\w+\(", line)
                    else (
                        "gate"
                        if re.search(r"\b(if|elif|while|and|or|not|return)\b", line)
                        or re.search(r"(if|elif|while|and|or)\s*\(?\s*$", prev)
                        else "read"
                    )
                )
                hits.append(
                    {
                        "file": os.path.relpath(path, root),
                        "abs_file": path,
                        "line": idx + 1,
                        "kind": kind,
                        "code": line.strip(),
                        "context": "\n".join(lines[max(0, idx - context) : idx + context + 1]),
                    }
                )
    return hits


def _declared_default(defaults_file: str | None, var: str) -> dict[str, Any] | None:
    if not defaults_file or not os.path.exists(defaults_file):
        return None
    pat = re.compile(rf"^\s*{re.escape(var)}\s*=\s*(Env\w+)\((.*?)\)\s*(?:#.*)?$")
    with open(defaults_file, encoding="utf-8", errors="replace") as fh:
        for idx, line in enumerate(fh, 1):
            m = pat.match(line)
            if m:
                return {"line": idx, "kind": m.group(1), "value": m.group(2).strip()}
    return None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--env-var", action="append", default=[])
    ap.add_argument("--symbol", action="append", default=[])
    ap.add_argument("--inventory", action="append", required=True)
    ap.add_argument("--ids", nargs="+", type=int)
    ap.add_argument("--source-root", action="append", required=True)
    ap.add_argument("--defaults-file", default=None)
    ap.add_argument("--context", type=int, default=2)
    ap.add_argument("--out", default="env_gates")
    args = ap.parse_args(argv)

    if not args.env_var and not args.symbol:
        if args.ids:
            ap.error("--ids is only used with --env-var or --symbol lookups")
        disc = discover_readers(args.inventory, args.source_root)
        os.makedirs(args.out, exist_ok=True)
        Path(args.out, "env_leads.json").write_text(json.dumps(disc, indent=2), encoding="utf-8")
        print(
            f"{len(disc['files'])} files, {len(disc['missing'])} unresolved, {len(disc['leads'])} leads -> {args.out}/env_leads.json"
        )
        return 0

    if len(args.inventory) != 1:
        ap.error("named lookups require a single --inventory file")
    inv_rows = load_inventory(args.inventory[0])
    if args.ids:
        rows = [r for r in inv_rows if int(r.get("id", -1)) in args.ids and _eligible(r)]
        if {int(r["id"]) for r in rows} != set(args.ids):
            ap.error("--ids must identify steady rows with resolved Python call stacks")
    else:
        rows = [r for r in inv_rows if _eligible(r)][:10]
    ev = [_binding(r) for r in rows]

    queries = {v: patterns_for(v) for v in args.env_var}
    queries.update({f"symbol:{s}": [re.compile(rf"\b{re.escape(s)}\b")] for s in args.symbol})
    results: dict[str, dict[str, Any]] = {
        k: {
            "default": _declared_default(args.defaults_file, k) if k in args.env_var else None,
            "evidence": ev,
            "hits": [],
        }
        for k in queries
    }
    matchers = [p for ps in queries.values() for p in ps]
    for root in args.source_root:
        for hit in scan(root, matchers, args.context):
            for key, pats in queries.items():
                if any(p.search(hit["code"]) for p in pats):
                    results[key]["hits"].append(hit)

    os.makedirs(args.out, exist_ok=True)
    Path(args.out, "env_gates.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    md = ["# Named environment and symbol gates", "", f"Observed evidence: `{ev}`", ""]
    for var, data in results.items():
        d = data["default"]
        d_txt = (
            f"`{d['kind']}({d['value']})` at line {d['line']}"
            if d
            else "not found in supplied defaults file"
        )
        md += [
            f"## `{var}`",
            "",
            f"Declared default: {d_txt}.",
            "",
            "| file:line | kind | code |",
            "|---|---|---|",
        ]
        md += [
            f"| `{h['file']}:{h['line']}` | {h['kind']} | `{h['code'][:140]}` |"
            for h in data["hits"]
        ]
        md.append("")
    Path(args.out, "env_gates.md").write_text("\n".join(md), encoding="utf-8")

    for var, data in results.items():
        print(f"=== {var}: {len(data['hits'])} hits, default={data['default']}")
        for h in data["hits"][:40]:
            print(f"  {h['kind']:<11} {h['file']}:{h['line']}: {h['code'][:120]}")
    print(f"wrote {args.out}/env_gates.json and {args.out}/env_gates.md")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
