# polyglot-acpd (`yingzao/main`)

Stateless-disk Rust ACP execution engine for **Polyglot Yingzao (*营造*)**.

> **Branch notice (`yingzao/main`)**: This branch is the zero-compatibility ground-up rewrite for Polyglot Yingzao. Legacy `main` remains frozen for existing v1 clients (version isolation — no v1 compatibility shims are carried here).

## Ecosystem Panorama

```mermaid
flowchart TB
    Core["polyglot-core (Pure Dart)\n7-Table SQLite Ledger + LocalEngineClient"]
    Env["crates/yingzao-envelope (Rust)\nv2.1 Binary Framing & 23-Key Strict Header Codec"]
    Eng["crates/yingzao-acpd (Rust · THIS ENGINE)\nSingle-FIFO ACP Peer + OS Process Cage"]
    CLI["ACP Provider CLI\n(claude / codex / agy / future self-built Agent Loop)"]

    Core <-->|"v2.1 Binary Envelopes (stdio / future FFI)"| Eng
    Eng --> Env
    Eng <-->|"ACP NDJSON JSON-RPC 2.0 (inside OS Job/PG)"| CLI
```

## Identity & Hard Boundaries

**Core design principle**: Any ACP provider (third-party CLI or future self-built Agent Loop) driven or displayed by Polyglot is intended to run behind the same isomorphic `ACPd` execution core (real third-party provider verification is still upcoming).

- **Owns**:
  - Supervising ACP child process trees cleanly (`CreateProcessW(CREATE_SUSPENDED)` → Win32 Job Object `KILL_ON_JOB_CLOSE` + IOCP drain → `ResumeThread` on Windows; checked `setpgid` + Linux `PR_SET_PDEATHSIG` on Linux).
  - Adapting ACP NDJSON JSON-RPC 2.0 (`initialize`, `session/new`, `session/load`, `session/prompt`, `session/cancel`, `session/update`, `session/request_permission`) to `v2.1` binary envelopes over a single wire-ordered FIFO channel.
  - Non-blocker bounded delivery: `evt.live` sheds freely when host output lags; non-lifecycle facts emit explicit `gap` ranges on saturation; actual `stdout` writes enforce a bounded timeout and tear down the child tree on permanent host stall.
  - Ephemeral process/turn execution state only (hot `(session_id, req_id)` dedup window, active turn/hook handles, globally unique UUIDv4 `hook_id` minting).
- **Explicitly Excluded**:
  - **Zero durable history or disk database**: The primary ledger host (`polyglot-core` locally or dumb envelope log on Server) owns all durable history and `resume_points`.
  - **Zero product orchestration**: No catalog pagination, no built-in `polyglot_app` MCP server/keyring, no cross-node file transfer/sync rings, no side-branch product semantics, no cloud WebSocket/Bearer auth inside the engine.
  - **Zero internal `base64`**: Only external ACP protocol edges may encode/decode `base64` on the fly when required by an upstream CLI, never persisted or leaked into `v2.1` envelopes.

## Workspace Layout on `yingzao/main`

### Active Yingzao Crates (Zero dependency on legacy crates)
- [`crates/yingzao-envelope`](crates/yingzao-envelope): `v2.1` binary-framed envelope codec (`u32 BE remaining + u32 BE header_len + UTF-8 JSON + raw bytes`), strict JSON object + string-enum + 23-key validation matching Dart `polyglot-core` 1:1.
- [`crates/yingzao-acpd`](crates/yingzao-acpd): Minimal standalone stdio execution engine with race-free Windows Job Object supervision, single-FIFO ACP peer, non-blocking `try_send` child writes, and bounded stdout write timeout.

### Quarantined Legacy Crates (Frozen Reference Only — Scheduled for Removal)
- `crates/acpd-core`, `crates/acpd-ffi`, `crates/acpd-daemon`: All 41,634 lines of legacy tests have been wiped on `yingzao/main`. These directories remain temporarily as read-only reference while real-CLI provider quirks are verified on `yingzao-acpd`, after which they will be removed. Do NOT add new Yingzao code or dependencies to these legacy crates.

## Verification

```bash
cargo clippy -p yingzao-envelope -p yingzao-acpd --all-targets -- -D warnings
cargo test -p yingzao-envelope
cargo build -p yingzao-acpd
```
