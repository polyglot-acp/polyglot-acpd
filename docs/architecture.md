# polyglot-acpd Architecture

## Two Contract Boundaries

```mermaid
flowchart TB
    FFI["polyglot-client Desktop\n(Direct FFI — 0 IPC hop)"]
    HUB["polyglot-server (Go)\n(Local UDS / WS)"]
    TOP["Top Contract: Polyglot Node/Hub Protocol v1"]
    CORE["crates/acpd-core (Rust)\nACP Client · Provider Adapters · Session Reducer · 3-Tier Resume · SQLite WAL"]
    BOT["Bottom Contract: Raw ACP + Extensions + spec/providers/*.yaml"]
    AGENTS["agy acp · codex-acp · grok · Custom ACP"]

    FFI <-->|acpd-ffi| TOP
    HUB <-->|acpd-daemon| TOP
    TOP <--> CORE
    CORE <--> BOT
    BOT <--> AGENTS
```

### Bottom Contract (Raw ACP + Provider Presets)
- Only `acpd-core` speaks raw ACP (`stdin`/`stdout` NDJSON JSON-RPC 2.0) to coding agent CLIs.
- Declarative launch profiles, fallback paths, config-slot mappings (`model`, `thought_level`, `speed`, `mode`, `collaboration_mode`), extension RPC names (`_session/goal`, `_codex/session/goal_control`, steer, question prompts), and auth stderr regexes live in `spec/providers/*.yaml`.

### Top Contract (Polyglot Node/Hub Protocol v1)
- Normalized, delta-only interface shared by `acpd-ffi` (Desktop) and `acpd-daemon` (Server).
- Emits 16 ms coalesced transcript deltas, structured tool/diff updates, single-winner permission requests, project/worktree inventories, and prompt-queue events so neither `polyglot-server` (Go) nor remote clients (Web / Phone) ever deal with raw ACP quirks.

## Scaling & Systems Targets
- **Low deterministic RAM:** Immediately release large tool-output/diff buffers on `Drop`; keep idle RSS minimal across dozens of warm sessions.
- **Zero-GC burst handling:** Bounded `tokio` channels + streaming NDJSON parsing so multi-MB tool outputs never stall approvals or heartbeats.
- **Process-tree hygiene:** Windows Job Objects and Unix process groups guarantee zero orphan agent subprocesses on exit or disconnect.
- **SQLite WAL + FTS5:** Single-writer batched `O(Δ)` transaction actor to eliminate `SQLITE_BUSY` contention.
