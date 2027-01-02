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

## 3. Process & Testing Discipline (Seek Truth)

- **Tests Are Complexity Too**: All 41,634 lines of legacy tests were intentionally wiped. Never reintroduce inline `#[cfg(test)]` blocks inside production `.rs` files or bloated mock unit tests.
- **Proof by Real Execution**: Verify changes with `cargo clippy --all-targets -- -D warnings`, lean wire contract tests (`crates/yingzao-envelope/tests/`), and real OS end-to-end probes against `polyglot-core` (including hard-kill zero-orphan checks).
- **Constants & Hygiene**: Every numeric bound (queue cap, timeout, frame cap) MUST state its physical or protocol rationale beside the constant. Never commit real hostnames, tokens, private notes, or local user paths. Never use `--no-verify`.
