#!/usr/bin/env python3
"""CI architecture gate for Polyglot Yingzao Rust crates (`yingzao/main`).

Enforces only invariants that can be proven precisely from authoritative
workspace metadata, filesystem module layout, and lexical Rust tokens:
  1. `cargo metadata` reachable dependency DAG (including renamed & transitive
     deps): `yingzao-*` crates must NEVER reach any quarantined legacy `acpd-*`
     crate, and `yingzao-envelope` must NEVER reach `yingzao-acpd`.
  2. Sibling-module privacy boundary: `crates/yingzao-acpd/src/engine/` must
     not exist as a submodule directory (Rust child modules inherit access to
     parent private fields; extracted engine helpers must be sibling modules).
  3. Clean production sources: no inline `#[cfg(...test...)]` or
     `#![cfg(...test...)]` attributes inside `crates/yingzao-*/src/**/*.rs`.
"""

from __future__ import annotations

import json
import pathlib
import subprocess
import sys
from collections import deque


REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


def check_cargo_metadata(violations: list[str]) -> None:
    proc = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--locked"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        violations.append(
            f"cargo metadata failed (exit {proc.returncode}): {proc.stderr.strip()}"
        )
        return

    meta = json.loads(proc.stdout)
    workspace_members = set(meta.get("workspace_members", []))
    pkg_by_id = {pkg["id"]: pkg for pkg in meta.get("packages", [])}

    yingzao_ids: dict[str, str] = {}
    legacy_ids: dict[str, str] = {}
    for pkg_id in workspace_members:
        pkg = pkg_by_id.get(pkg_id)
        if not pkg:
            continue
        name = pkg["name"]
        if name.startswith("yingzao-"):
            yingzao_ids[pkg_id] = name
        elif name.startswith("acpd-"):
            legacy_ids[pkg_id] = name

    if not yingzao_ids:
        violations.append("No workspace `yingzao-*` crates found in cargo metadata.")
        return

    resolve = meta.get("resolve") or {}
    adj: dict[str, set[str]] = {}
    for node in resolve.get("nodes", []):
        deps: set[str] = set(node.get("dependencies", []))
        for dep in node.get("deps", []):
            dep_pkg = dep.get("pkg")
            if dep_pkg:
                deps.add(dep_pkg)
        adj[node["id"]] = deps

    def reachable_paths(start_id: str) -> dict[str, list[str]]:
        paths: dict[str, list[str]] = {start_id: [pkg_by_id[start_id]["name"]]}
        queue: deque[str] = deque([start_id])
        while queue:
            cur = queue.popleft()
            for nxt in sorted(adj.get(cur, ())):
                if nxt not in paths:
                    nxt_name = pkg_by_id.get(nxt, {}).get("name", nxt)
                    paths[nxt] = paths[cur] + [nxt_name]
                    queue.append(nxt)
        return paths

    for start_id, start_name in sorted(yingzao_ids.items(), key=lambda kv: kv[1]):
        reached = reachable_paths(start_id)
        for leg_id, leg_name in sorted(legacy_ids.items(), key=lambda kv: kv[1]):
            if leg_id in reached:
                chain = " -> ".join(reached[leg_id])
                violations.append(
                    f"Crate boundary breach: `{start_name}` transitively depends on "
                    f"quarantined legacy crate `{leg_name}` ({chain})."
                )
        if start_name == "yingzao-envelope":
            for other_id, other_name in sorted(
                yingzao_ids.items(), key=lambda kv: kv[1]
            ):
                if other_name == "yingzao-acpd" and other_id in reached:
                    chain = " -> ".join(reached[other_id])
                    violations.append(
                        f"Crate DAG breach: `yingzao-envelope` must not depend on "
                        f"`yingzao-acpd` ({chain})."
                    )


def check_engine_submodule_boundary(violations: list[str]) -> None:
    engine_sub_dir = REPO_ROOT / "crates" / "yingzao-acpd" / "src" / "engine"
    if engine_sub_dir.exists():
        violations.append(
            "Sibling-module privacy breach: `crates/yingzao-acpd/src/engine/` exists. "
            "Rust child modules inherit access to parent private fields; split engine "
            "responsibilities into sibling `src/*.rs` modules instead."
        )


def tokenize_rust(source: str) -> list[tuple[str, int]]:
    """Minimal Rust lexer returning `(token, line_no)` outside comments & strings."""
    tokens: list[tuple[str, int]] = []
    n = len(source)
    i = 0
    line = 1

    while i < n:
        ch = source[i]

        if ch == "\n":
            line += 1
            i += 1
            continue
        if ch.isspace():
            i += 1
            continue

        # Line comment
        if ch == "/" and i + 1 < n and source[i + 1] == "/":
            i += 2
            while i < n and source[i] != "\n":
                i += 1
            continue

        # Nested block comment
        if ch == "/" and i + 1 < n and source[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if source[i] == "\n":
                    line += 1
                    i += 1
                elif source[i] == "/" and i + 1 < n and source[i + 1] == "*":
                    depth += 1
                    i += 2
                elif source[i] == "*" and i + 1 < n and source[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            continue

        # Raw strings: r"...", r#"..."#, br#"..."#, cr#"..."#
        raw_prefix = 0
        if ch == "r" and i + 1 < n and source[i + 1] in ('"', "#"):
            raw_prefix = 1
        elif (
            ch in ("b", "c")
            and i + 2 < n
            and source[i + 1] == "r"
            and source[i + 2] in ('"', "#")
        ):
            raw_prefix = 2

        if raw_prefix:
            j = i + raw_prefix
            hashes = 0
            while j < n and source[j] == "#":
                hashes += 1
                j += 1
            if j < n and source[j] == '"':
                j += 1
                closing = '"' + ("#" * hashes)
                while j < n:
                    if source.startswith(closing, j):
                        j += len(closing)
                        break
                    if source[j] == "\n":
                        line += 1
                    j += 1
                i = j
                continue

        # Normal / byte / C string literals
        if ch == '"' or (ch in ("b", "c") and i + 1 < n and source[i + 1] == '"'):
            i += 1 if ch == '"' else 2
            while i < n:
                if source[i] == "\\":
                    if i + 1 < n and source[i + 1] == "\n":
                        line += 1
                    i += 2
                    continue
                if source[i] == "\n":
                    line += 1
                if source[i] == '"':
                    i += 1
                    break
                i += 1
            continue

        # Char or byte char literal (avoid confusing lifetimes like `'a`)
        if ch == "'" or (ch == "b" and i + 1 < n and source[i + 1] == "'"):
            start = i + (1 if ch == "'" else 2)
            if start < n and source[start] == "\\":
                end = source.find("'", start + 2)
                if end != -1 and "\n" not in source[start:end]:
                    i = end + 1
                    continue
            elif start + 1 < n and source[start + 1] == "'" and source[start] != "\n":
                i = start + 2
                continue

        if ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] == "_"):
                j += 1
            tokens.append((source[i:j], line))
            i = j
            continue

        if ch in "#![](),":
            tokens.append((ch, line))
            i += 1
            continue

        i += 1

    return tokens


def check_no_inline_cfg_test(violations: list[str]) -> None:
    crates_dir = REPO_ROOT / "crates"
    for crate_dir in sorted(crates_dir.glob("yingzao-*")):
        src_dir = crate_dir / "src"
        if not src_dir.is_dir():
            continue
        for rs_file in sorted(src_dir.rglob("*.rs")):
            tokens = tokenize_rust(rs_file.read_text(encoding="utf-8"))
            idx = 0
            n = len(tokens)
            while idx < n:
                if tokens[idx][0] == "#":
                    line_no = tokens[idx][1]
                    j = idx + 1
                    if j < n and tokens[j][0] == "!":
                        j += 1
                    if (
                        j + 2 < n
                        and tokens[j][0] == "["
                        and tokens[j + 1][0] == "cfg"
                        and tokens[j + 2][0] == "("
                    ):
                        depth = 1
                        k = j + 3
                        found_test = False
                        while k < n and depth > 0:
                            tok = tokens[k][0]
                            if tok == "(":
                                depth += 1
                            elif tok == ")":
                                depth -= 1
                            elif tok == "test":
                                found_test = True
                            k += 1
                        if found_test:
                            rel = rs_file.relative_to(REPO_ROOT).as_posix()
                            violations.append(
                                f"{rel}:{line_no}: inline `#[cfg(...test...)]` is "
                                "forbidden inside `crates/yingzao-*/src/` "
                                "(keep lean wire contracts under `tests/` instead)."
                            )
                        idx = k
                        continue
                idx += 1


def main() -> int:
    violations: list[str] = []
    check_cargo_metadata(violations)
    check_engine_submodule_boundary(violations)
    check_no_inline_cfg_test(violations)

    if violations:
        print(
            f"Yingzao Rust architecture gate FAILED ({len(violations)} violation(s)):",
            file=sys.stderr,
        )
        for v in violations:
            print(f"  - {v}", file=sys.stderr)
        return 1

    print(
        "Yingzao Rust architecture gate PASSED "
        "(crate DAG clean, sibling module privacy intact, zero inline cfg(test))."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
