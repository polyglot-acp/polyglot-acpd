#!/usr/bin/env python3
"""CI architecture gate for Polyglot Yingzao Rust crates (`yingzao/main`).

Enforces only invariants that Cargo and rustc can prove precisely (no
hand-rolled Rust lexer, no package-name blacklists, no regex module fakes):
  1. `cargo metadata` reachable dependency DAG (`resolve.nodes`, including
     renamed and transitive dependencies across ALL resolved packages):
     - No `yingzao-*` workspace crate may reach any `acpd-*` package.
     - `yingzao-envelope` must never reach `yingzao-acpd`.
  2. Authoritative `rustc` unit-test check (`cargo test --lib --bins -- --list`):
     - Zero unit tests or benchmarks may be compiled into `yingzao-*` library
       or binary targets (catches `#[test]`, `#[cfg(test)]`, `#[cfg_attr(...)]`,
       and macro-generated unit tests without false-positiving on
       `#[cfg(not(test))]`). Lean contract tests live under `tests/`.
  3. Low-cost layout guardrail:
     - `crates/yingzao-acpd/src/engine/` directory must not exist. (Inline `mod`
       or `#[path]` privacy leaks and `&mut Engine` exposure remain enforced by
       independent code review.)
"""

from __future__ import annotations

import json
import pathlib
import re
import subprocess
import sys
from collections import deque


REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
SUMMARY_RE = re.compile(r"^(\d+) tests?, (\d+) benchmarks?$")


def check_cargo_metadata(violations: list[str]) -> list[str]:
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
        return []

    meta = json.loads(proc.stdout)
    workspace_members = set(meta.get("workspace_members", []))
    pkg_by_id = {pkg["id"]: pkg for pkg in meta.get("packages", [])}

    yingzao_ids: dict[str, str] = {}
    for pkg_id in workspace_members:
        pkg = pkg_by_id.get(pkg_id)
        if pkg and pkg["name"].startswith("yingzao-"):
            yingzao_ids[pkg_id] = pkg["name"]

    # Check ALL resolved packages (workspace, path, or git) whose name starts with `acpd-`.
    legacy_ids: dict[str, str] = {
        pkg_id: pkg["name"]
        for pkg_id, pkg in pkg_by_id.items()
        if pkg["name"].startswith("acpd-")
    }

    if not yingzao_ids:
        violations.append("No workspace `yingzao-*` crates found in cargo metadata.")
        return []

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
                    f"legacy crate `{leg_name}` ({chain})."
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

    return sorted(yingzao_ids.values())


def check_zero_inline_unit_tests(
    yingzao_crates: list[str], violations: list[str]
) -> None:
    if not yingzao_crates:
        return
    cmd = ["cargo", "test", "--locked"]
    for crate in yingzao_crates:
        cmd.extend(["-p", crate])
    cmd.extend(["--lib", "--bins", "--", "--list"])

    proc = subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        violations.append(
            f"`{' '.join(cmd)}` failed (exit {proc.returncode}): {proc.stderr.strip()}"
        )
        return

    found_entries: list[str] = []
    summaries = 0
    for raw in proc.stdout.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.endswith(": test") or line.endswith(": benchmark"):
            found_entries.append(line)
            continue
        m = SUMMARY_RE.match(line)
        if m:
            summaries += 1
            tests_n, benches_n = int(m.group(1)), int(m.group(2))
            if tests_n != 0 or benches_n != 0:
                found_entries.append(f"non-zero summary: {line}")

    if summaries == 0:
        violations.append(
            "Unable to verify unit-test count: `cargo test --lib --bins -- --list` "
            "produced no test summary lines."
        )
    for entry in found_entries:
        violations.append(
            f"Inline unit test/benchmark found in `yingzao-*` `src/`: {entry} "
            "(keep lean wire contracts under `tests/` instead)."
        )


def check_no_engine_submodule_dir(violations: list[str]) -> None:
    engine_sub_dir = REPO_ROOT / "crates" / "yingzao-acpd" / "src" / "engine"
    if engine_sub_dir.exists():
        violations.append(
            "Layout guardrail breach: `crates/yingzao-acpd/src/engine/` directory "
            "exists. Extract engine helpers as sibling `src/*.rs` modules instead "
            "of child submodules under `engine`."
        )


def main() -> int:
    violations: list[str] = []
    yingzao_crates = check_cargo_metadata(violations)
    check_zero_inline_unit_tests(yingzao_crates, violations)
    check_no_engine_submodule_dir(violations)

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
        "(crate DAG clean via cargo metadata, 0 compiled src/ unit tests via rustc, "
        "no src/engine/ directory)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
