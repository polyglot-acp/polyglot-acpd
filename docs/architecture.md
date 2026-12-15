# polyglot-acpd Architecture

## Two Contract Boundaries

```mermaid
flowchart TB
    FFI["polyglot-client Desktop\n(Direct FFI — 0 IPC hop · Owns local polyglot.db)"]
    HUB["polyglot-server (Go)\n(Local UDS / WS · Owns pluggable Store: None / SQLite / Postgres)"]
    TOP["Top Contract: Polyglot Node/Hub Protocol v1\n(Normalized snapshots, 16 ms deltas, approvals, hydrate, queue, sync seq)"]
    CORE["crates/acpd-core (Rust — Pure Stateless-Disk Compute Runtime)\nACP Client · Provider YAML · Session Reducer · 3-Tier Resume · In-Memory Sync Ring"]
    BOT["Bottom Contract: Raw ACP + Extensions + spec/providers/*.yaml"]
    AGENTS["agy acp · codex-acp · grok · Custom ACP"]

    FFI <-->|acpd-ffi| TOP
    HUB <-->|acpd-daemon| TOP
    TOP <--> CORE
    CORE <--> BOT
    BOT <--> AGENTS
```

### Core Architectural Principle: Compute vs. Storage Separation
- **`acpd-core` is a pure, stateless-disk ACP compute and protocol runtime.** It intentionally holds **no database dependency** (no SQLite / `rusqlite`) and **zero desktop-shell concepts** (no browser, computer-use, pet, local shell highlighter, or file editor logic).
- **Persistence belongs to the Control Plane / Host:**
  - **Desktop standalone / C2C Host (`polyglot-client`):** Keeps authoritative local storage in `polyglot.db` (SQLite + FTS5) and hydrates cold sessions into `acpd-core` via `session.hydrate`.
  - **Self-hosted Server & Cloud (`polyglot-server` / Cloud Control Plane):** Pure C2C relay runs database-free (pairing credentials only); headless server hosting and future cloud deployments back `polyglot-server` behind a pluggable `Store` interface (pure-Go SQLite `modernc.org/sqlite` for single-node self-hosting, PostgreSQL / cloud DB for multi-node cloud scaling).
- Because `acpd-core` never owns disk databases, `acpd-daemon` workers can be restarted, replaced, or scaled horizontally in cloud deployments, and `acpd-ffi` binaries stay compact without bundling C `libsqlite3`.

### Bottom Contract (Raw ACP + External Provider Layer)
- Only `acpd-core` speaks raw ACP (`stdin`/`stdout` NDJSON JSON-RPC 2.0) to coding agent CLIs.
- Declarative launch profiles, fallback paths, config-slot mappings (`model`, `thought_level`, `speed`, `mode`, `collaboration_mode`), extension RPC names (`_session/goal`, `_codex/session/goal_control`, steer, question prompts), and auth stderr regexes live in external `spec/providers/*.yaml` manifests (plus runtime `providers.upsert` / `providers.remove` overrides for custom profiles or API keys).
- Standard ACP inputs (`mcpServers`, `systemPrompt`, `envOverrides`, multimodal `ContentBlock[]`) pass transparently through `acpd-core` without coupling core logic to host-specific MCP servers or UI plugins.

### Top Contract (Polyglot Node/Hub Protocol v1 + Application-Layer Sync)
- Normalized, delta-only interface shared identically by `acpd-ffi` (Desktop) and `acpd-daemon` (Server).
- Emits 16 ms coalesced transcript deltas, structured tool/diff updates, single-winner permission/elicitation requests, prompt-queue updates, and provider-affinity updates so neither `polyglot-server` (Go) nor clients (Desktop / Web / Phone) ever deal with raw ACP quirks.
- **Application-Layer Sync Protocol:** Enforces per-session monotonic `seq`, in-memory bounded `DeltaRingBuffer` (`fromSeq` catch-up replay / `up_to_date` / snapshot fallback), and `IdempotencyWindow` (`clientMessageId` dedup) cleanly above raw ACP.
- **Turn & Tool Settlement Boundary:** `acpd-core` never kills live background/daemon tasks while a turn runs; only once `session/prompt` settles (`end_turn`, `cancelled`, error, or unexpected agent disconnect) does the reducer finalize all open streaming entries and unresolved `pending`/`in_progress` tool calls (while keeping `toolCallId` patchable by late updates). Consumers (`polyglot-client`, `polyglot-web`) also enforce `status: idle | error` as a defensive settlement barrier on snapshots, deltas, and inventory updates. See [`spec/README.md`](../spec/README.md#cross-repo-normative-invariants-all-4-repos).

## Scaling & Systems Targets
- **Zero-DB, low deterministic RAM:** Immediately release large tool-output/diff buffers on `Drop`; zero SQLite file-lock contention or duplicate database files.
- **Zero-GC burst handling:** Bounded `tokio` channels + streaming NDJSON parsing so multi-MB tool outputs never stall approvals or heartbeats.
- **Process-tree hygiene:** Windows Job Objects (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`) and Unix process groups (`setpgid`/`killpg`) plus `--exit-on-stdin-eof` watchdog guarantee zero orphan agent subprocesses on exit or crash.
- **Cold resume without DB coupling:** Callers pass saved `providerAffinities`, `initialSeq`, and optional `handoffSummary` via `session.hydrate`; `acpd-core` executes the 3-tier cold resume (`session/resume` → `session/load` with replay dedup → `session/new` + handoff) and reports updated affinities back to the caller for persistence.

## Internal Module Boundaries (`crates/acpd-core/src/engine/`)
To keep the runtime legible and reviewable without introducing unnecessary indirection, `AcpdEngine` is split by domain under `crates/acpd-core/src/engine/`:
- `mod.rs` — engine bootstrap, typed `InboundCommand` routing, shared emit/flush primitives, and shutdown
- `inventory.rs` — `node.register`, `node.inventory`, `node.heartbeat`, project CRUD, and per-model config projection
- `session.rs` — session CRUD, `session.hydrate`, fork, provider switching, subscriptions, snapshots, and handoff summary
- `prompt.rs` — prompt dispatch, strict FIFO queue, Tier-1 `_session/steering` & Tier-2 tool-boundary steering (`steer_buffer`), cancel, cross-session delegation, and turn execution
- `connection.rs` — live ACP connection setup, 3-tier cold resume, preference hydration, and peer event pump (driving `SessionReducer` + synchronous L2 `semantic.rs` aggregator)
- `semantic.rs` (crate root) — synchronous deterministic L1 → L2 semantic event aggregator (`ToolClassifier`, `ToolStarted`, `ToolSettled`, `ToolBatchOpened`, `ToolBoundaryReached`, `BackgroundTaskDetached`/`Settled`; see [ADR-0002](adr/0002-semantic-events-steering-and-fifo-queue.md))
- `approval.rs` — single-winner permission / elicitation / interactive prompt arbitration
- `provider.rs` — runtime provider upsert/remove, capability probe, auth/logout, and provider query

## Engineering Guardrails
1. **Schema-validated golden fixtures instead of multi-language codegen:** `spec/hub-protocol-v1.schema.json` and `spec/fixtures/hub_protocol_v1_golden.json` act as test-time contract gates across Rust, Go, Dart, and TypeScript. Protocol changes update the schema and golden fixtures alongside native structs, verified by unit/contract tests (`cargo test`, `go test`, `flutter test`, `vitest`) rather than generated boilerplate.
2. **Module size discipline:** Keep domain modules focused (~300–1,000 LOC); extract a domain submodule before piling unrelated handlers into an existing file.
