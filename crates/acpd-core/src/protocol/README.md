# `acpd-core::protocol` — Polyglot Node/Hub Protocol v1 Wire Types

## Domain Scope & Admission Boundary

This top-level domain is the **sole authorized home** for Polyglot Node/Hub Protocol v1 wire envelopes, typed RPC commands, and canonical transcript/session/branch schemas (`spec/hub-protocol-v1.schema.json`; see [ADR 0003](../../../../docs/adr/0003-layered-runtime-architecture-and-turn-snapshots.md)).

### Allowed in `protocol/`

- Versioned wire envelopes (`Envelope`, `AckPayload`, `ErrorPayload`, `EngineLaggedEvent`).
- Inbound command parsing (`InboundCommand`, `InboundParseError`) mapping JSON envelopes into typed request structs.
- Canonical data models shared across `polyglot-acpd`, `polyglot-server`, `polyglot-client`, and `polyglot-web`:
  - `node.rs`: Node registration, inventory, provider descriptors, projects, and approval arbitration payloads.
  - `session.rs`: Session headers, hydration, prompt/queue/steer requests, attachments, diffs, and search payloads.
  - `branch.rs`: Mainline reset/undo, side-branch broadcast/fork/send/land/land_batch/prune/peek/dispose payloads.
  - `transcript.rs`: `TranscriptEntry` (including self-contained immutable `landedTrace` snapshots), `SessionDelta`, and `TranscriptDeltaOp`.

### Explicitly Excluded from `protocol/`

- **No async runtime, locks, or I/O:** Strictly pure `serde` data structures and deterministic `InboundCommand::parse`.
- **No mutable state-machine transition logic:** Those belong in `state/`.
- **No external ACP provider dialects or CLI launch parameters:** Those belong in `providers/`.
- **No runtime timeouts or host policy rules:** Those belong in `config/`.

## Submodules

- `mod.rs` — `Envelope`, `AckPayload`, `ErrorPayload`, `EngineLaggedEvent`, and module re-exports.
- `command.rs` — Exhaustive `InboundCommand` parser translating wire message type strings + JSON payloads.
- `node.rs` — Node/agent descriptors, capability summaries, provider upsert/probe/auth/query, projects, and approvals.
- `session.rs` — Session lifecycle, hydration, snapshots, prompt dispatch/attachments, queue/steer control, and search.
- `branch.rs` — Linear mainline reset/undo and parallel side-branch request/result/event schemas (`ADR 0007`).
- `transcript.rs` — Canonical `TranscriptEntry` enum (`UserPrompt`, `LocalShell`, `ProviderHandoff`, `Thought`, `AssistantMessage` + `landedTrace`, `ToolCall`, `Compaction`, `ChildCompletion`), `SubagentRecord` / `SubagentStatus`, and `TranscriptDeltaOp` patch algebra.

## Upstream / Downstream Map

- **Upstream callers:** Every layer inside `acpd-core` (`config/`, `providers/`, `state/`, `runtime/`, `sync/`, `coalescer/`), plus `acpd-ffi`, `acpd-daemon`, and contract tests (`tests/hub_contract.rs`).
- **Downstream callees:** `providers::acp::wire` (embedded ACP primitives such as `ContentBlock`, `TokenUsage`, `ToolCallStatus`, `ConfigOption`) and `serde` / `serde_json`.
