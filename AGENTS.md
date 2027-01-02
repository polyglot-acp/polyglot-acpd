# Agent Guidelines (`polyglot-acpd` · `yingzao/main`)

Mandatory engineering charter for contributors and coding agents working on the **Polyglot Yingzao** rewrite in `polyglot-acpd`.

## 1. Branch & Release Guardrails (CRITICAL)

- **Legacy `main` is frozen**: Never open PRs targeting legacy `main`, and never push `v*` release tags from `yingzao/*` branches (which would trigger legacy release workflows).
- **Yingzao branch convention**: Integration mainline is `yingzao/main`; feature/fix branches use `yingzao/<slice>` (never create a bare `yingzao` branch, which collides with `refs/heads/yingzao/*`).
- **Legacy crates are quarantined**: `crates/acpd-core`, `crates/acpd-ffi`, and `crates/acpd-daemon` are temporary read-only reference until deleted. All new work belongs strictly in `crates/yingzao-*` with zero dependency on legacy crates.

## 2. Isomorphic Engine Boundaries (3:0 Signed Charter)

- **Stateless-Disk Execution Core**: `yingzao-acpd` owns live ACP subprocess lifecycles and wire translation only. It MUST NEVER hold the sole copy of durable history, projects, catalog indexes, MCP product tools, cross-node file sync, or cloud WebSocket/Bearer logic.
- **Non-Blocker Delivery Iron Law**:
  - `ACPd` delivers best-effort and NEVER blocks process teardown or child `stdout` reads waiting on `engine.ack`.
  - All internal queues MUST be bounded: `evt.live` sheds freely when full; non-lifecycle facts record and proactively flush explicit `gap` envelopes; actual `stdout` writes enforce a bounded timeout and tear down the child tree on fatal host stall.
  - Child `stdin` writes (`send_request`, `notify`, `reply_result`) MUST be non-blocking (`try_send`) so a wedged child can never deadlock the main `select!` loop.
- **Single-FIFO Wire Ordering**: One reader thread per child delivers notifications, incoming requests, and RPC responses in exact wire order through a single FIFO channel (never split notifications and prompt completion across competing channels). `AcpEvent::Closed` is emitted once by whichever of reader EOF or writer pipe failure occurs first.
- **Race-Free OS Supervision**:
  - On Windows, spawn with `CREATE_SUSPENDED | CREATE_NO_WINDOW`, assign to a Win32 Job Object (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` + IOCP `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO`), refuse to run if assignment fails, and only then call `ResumeThread`.
  - On ACP child death (`Closed`), take and clear the current session, close any active turn as `unknown`, and call `kill_tree()` while the engine stays alive for subsequent `session.open` commands. On host `stdin` EOF (or fatal stdout write stall), tear down the child tree and exit explicitly so a blocked stdout thread cannot hang runtime drop.
- **Exact First-Party Protocol Parsing**:
  - `yingzao-envelope` MUST parse headers strictly as a JSON object restricted to the `v1` schema fields and string enum values (matching Dart `polyglot-core` 1:1 — no Serde positional arrays or externally-tagged enum objects).
  - Never write speculative fallback parsers (e.g., treating invalid command JSON as raw text or coercing malformed hook JSON to cancel). Reject invalid commands explicitly (`session.open_failed` for `session.open`; `cmd.rejected` for other commands).
  - Mint globally unique UUIDv4 `hook_id` values; never reuse raw CLI JSON-RPC IDs.
  - Zero `base64` in internal envelopes; external ACP edges only may encode/decode on the fly when required by an upstream CLI.

## 3. Architecture Gate & Anti-Inertia Discipline (Seek Truth)

- **CI-Enforced Boundaries (`tools/check_yingzao_arch.py` + `.github/workflows/yingzao-ci.yml`)**:
  - **Transitive crate wall**: `cargo metadata` (`resolve.nodes`) verifies zero `yingzao-*` crate transitively depends on any resolved `acpd-*` package (workspace, path, or git), and `yingzao-envelope` never depends on `yingzao-acpd`.
  - **Zero compiled `src/` unit tests**: `cargo test -p yingzao-* --lib --bins -- --list` verifies via `rustc` that zero unit tests or benchmarks are compiled into production `src/` targets (lean wire contract tests live under `tests/`).
  - **No `src/engine/` submodule directory**: Low-cost CI layout guardrail rejecting `crates/yingzao-acpd/src/engine/`.
  - **Isolated CI**: `.github/workflows/yingzao-ci.yml` triggers automatically on `push`/`pull_request` targeting `yingzao/main` (plus manual `workflow_dispatch`) and checks ONLY `yingzao-*` crates.
- **Review-Enforced Boundaries**:
  - **Star-shaped sibling modules & privacy**: `process`, `acp_peer`, `acp_protocol`, and `delivery` MUST remain independent sibling modules without inline `mod` / `#[path]` backdoors inside `engine.rs`. Keep `Engine` state private and never pass `&mut Engine` or a god-state bundle into sibling modules.
  - **No speculative blacklists or regex dependency fakes**: CI enforces only what Cargo metadata, `rustc`, and directory layout prove precisely; new Cargo dependencies are vetted explicitly in PR review.
- **No "Clean It Up Later" Exemptions**: When an existing module gains a new independent reason to change, land a dedicated structural split PR *first*, then add the feature on top. Do not let god-files accumulate under schedule pressure.
- **Cross-Review First Question**: Every PR must answer which crate/module owns the new logic and why it belongs there. Reviewers check *whether the change belongs here at all* before checking line-level correctness.
- **Who Guards the Guard (Meta-Rule)**: Modifying `tools/check_yingzao_arch.py` or `.github/workflows/yingzao-ci.yml` to relax any architecture boundary or remove a gate MUST be submitted as its own standalone PR with explicit independent review — NEVER bundled with a feature or fix PR that needs the gate relaxed.
- **Proof by Real Execution**: Verify changes with `python tools/check_yingzao_arch.py`, `cargo clippy -p yingzao-envelope -p yingzao-acpd --all-targets -- -D warnings`, lean wire contract tests (`crates/yingzao-envelope/tests/`), and real OS end-to-end probes against `polyglot-core` (including hard-kill zero-orphan checks).
- **Constants & Hygiene**: Every numeric bound (queue cap, timeout, frame cap) MUST state its physical or protocol rationale beside the constant. Never commit real hostnames, tokens, private notes, or local user paths. Never use `--no-verify`.
