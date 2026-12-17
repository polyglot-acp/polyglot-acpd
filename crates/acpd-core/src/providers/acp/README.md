# `acpd-core::providers::acp` — Generic ACP v1 Transport & Process Primitives

Secondary responsibility index for vendor-neutral ACP protocol infrastructure (`AGENTS.md §2`).

## Files & Responsibilities

- `mod.rs` — Module root re-exporting `wire`, `client`, `transport`, and `process`.
- `wire.rs` — Vendor-neutral ACP v1 wire structs (`InitializeResult`, `SessionNewResult`, `ContentBlock`, `ConfigOption`, `PermissionRequest`, `ElicitationRequest`, `ParsedSessionUpdate`) and `parse_session_update` normalizer.
- `client.rs` — Typed async `AcpClient` wrapping `JsonRpcPeer` for `initialize`, `session/{new,resume,load,fork,close,delete,prompt,cancel,set_config_option}`, `_session/steering`, and `_session/goal`.
- `transport.rs` — Full-duplex NDJSON JSON-RPC 2.0 `JsonRpcPeer` with request/response correlation, incoming server-to-client request responders, and wire logging.
- `process.rs` — Cross-platform OS subprocess launcher (`ManagedChild`) with Win32 Job Object / Unix process-group tree kill, PATH/npm `.cmd` shim resolution on Windows, and env template expansion.

## Upstream / Downstream Map

- **Upstream callers:** `providers/{mod,agy,codex,grok,deepseek}`, `engine/` (`runtime/`), and `reducer/` (`state/`).
- **Downstream callees:** `providers::codex` (legacy goal control fallback constant), `providers::grok` (re-exporting Grok ask-user types for wire compatibility), `error::AcpdError`, `tokio::io`, and OS process APIs.
