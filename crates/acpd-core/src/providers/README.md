# `acpd-core::providers` — External CLI Launch, ACP Transport & Vendor Adapter Isolation

## Domain Scope & Admission Boundary

This top-level domain is the **sole authorized boundary** between `acpd-core` and external agent CLI binaries / ACP JSON-RPC servers (see [ADR 0003](../../../../docs/adr/0003-layered-runtime-architecture-and-turn-snapshots.md)).

### Allowed in `providers/`

- Generic ACP v1 wire types, NDJSON JSON-RPC framing, typed `AcpClient` RPC wrappers, and OS child process-tree lifecycle management (`providers/acp/`).
- Declarative YAML provider manifest parsing and slot-matching rules (`providers/manifest.rs`).
- Strictly isolated per-vendor ACP dialect quirks, extension RPC adapters, and capability overrides (`providers/agy/`, `providers/codex/`, `providers/grok/`, `providers/deepseek/`).
- Stateless adapter helper functions translating vendor-specific payloads into normalized ACP / Polyglot structures.

### Explicitly Excluded from `providers/`

- **No mutable session transcripts or branch state machines:** Those belong in `state/` (`reducer/`).
- **No multi-session orchestration, queues, steering loops, or Hub Protocol command dispatch:** Those belong in `runtime/` (`engine/`).
- **No host-application product policies (`polyglot_*` MCP allowlists, XML context tags):** Those belong in `config::HostPolicy`.
- **No ungrounded magic timeouts or retry sleeps:** Runtime timeout budgets live in `config::TimeoutBudget` and are enforced by callers in `runtime/`.

## Submodules

- `manifest.rs` — Declarative `spec/providers/*.yaml` schema, loader, and config-slot matcher.
- `acp/` — Generic ACP v1 wire schema, JSON-RPC NDJSON transport, typed `AcpClient`, and OS process-tree manager.
- `agy/` — Antigravity ACP adapter (PascalCase MCP `rawInput` extraction, flat-stream `<uuid>:call_...` subagent normalization, HTTP MCP quirk, empirical capabilities).
- `codex/` — Codex ACP adapter (legacy goal-control RPC fallback, `session/delete` lifecycle notes, HTTP MCP quirk).
- `grok/` — Grok Build adapter (`_x.ai/ask_user_question` bidirectional normalization, `_x.ai/*` notification aliases).
- `deepseek/` — DeepSeek Harness (`dsh --profile acp`) capability profile.

## Upstream / Downstream Map

- **Upstream callers:** `engine/` (`runtime/`) connection, branch, prompt, approval, inventory, and provider-probe flows; `acpd-ffi` and `acpd-daemon` (loading YAML manifests); `reducer/` (`state/`) reading normalized ACP update enums.
- **Downstream callees:** `hub::AgentProviderKind`, `hub::BranchDisposalOutcome`, `error::AcpdError`, `serde` / `serde_json` / `serde_yaml`, and OS subprocess primitives (`tokio::process`, Win32 Job Objects / Unix process groups).
