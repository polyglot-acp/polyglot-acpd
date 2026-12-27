# `acpd-core::mcp` — Standard Polyglot MCP Protocol & Host Extension Bridge

## Domain Scope & Admission Boundary

This top-level domain is the **Single Source of Truth (SoT)** for the standard `polyglot_app` Model Context Protocol (MCP) specification, tool schema registry, `initialize.instructions` authoring, argument validation, and transport-agnostic JSON-RPC 2.0 routing across Desktop, Mobile, Web, and Cloud nodes (see [ADR 0005](../../../../docs/adr/0005-unified-polyglot-mcp-protocol.md)).

### Allowed in `mcp/`

- Canonical `polyglot_app` core tool schema registry (`registry.rs`) and `initialize.instructions` guide enforcing Async-First dispatch and session-creation permission symmetry.
- Opt-in standard host extension schema factories (`extensions.rs`) for UI presentation (`polyglot_set_cot_visibility`, `polyglot_set_ui_mode`), ADR 0016 Stage 1 taxonomy curation (`polyglot_taxonomy_*`), and ADR 0016 Stage 2 Wave 4B Knowledge Base capture/retrieval/consolidation (`polyglot_kb_*`) that remain decoupled from headless core orchestration.
- Typed MCP JSON-RPC 2.0 request/response envelopes, error codes, tool definitions, call context, normalized core invocation metadata, and deterministic JSON Schema argument validation (`types.rs`).
- Clean async delegate & pluggable capability bridge traits (`delegate.rs`: `McpCoreDelegate`, `HostExtensionBridge`, `NoopHostExtensionBridge`).
- Transport-agnostic MCP JSON-RPC 2.0 router (`router.rs`: `PolyglotMcpServer`).

### Explicitly Excluded from `mcp/`

- **No platform UI state, Flutter/Desktop widgets, or device automation (Android Accessibility, browser, computer-use):** Platform-specific capabilities MUST be mounted externally via `HostExtensionBridge`.
- **No HTTP/socket listener or transport binding:** Loopback HTTP servers, stdio proxies, FFI C-ABI shims, and Relay Hub `node.mcp.call` relays live in hosts / `acpd-daemon` / `acpd-ffi` and call `PolyglotMcpServer`.
- **No hardcoded operational magic constants:** Timeout clamps, short-probe guidance thresholds, and pagination caps come from `config::McpProtocolConfig`.
- **No disk persistence or SQLite queries:** Core orchestration execution is delegated cleanly through `McpCoreDelegate`.

## Submodules

- `mod.rs` — Top-level module documentation and curated re-exports.
- `types.rs` — JSON-RPC 2.0 wire types, MCP protocol structs, call context, routing metadata, content blocks, and deterministic `inputSchema` argument validator.
- `registry.rs` — Authoritative `polyglot_app` core tool registry (18 cross-platform tools), shared session-creation parameter builder, `initialize.instructions` builder, legacy tool alias resolution, `resolve_session_bypass_permissions` / `resolve_implicit_bypass_permissions`, and `McpToolRegistry` collision guard.
- `extensions.rs` — Opt-in first-party host extension tool schema factories (`polyglot_set_cot_visibility`, `polyglot_set_ui_mode`, ADR 0016 Stage 1 `polyglot_taxonomy_*`, and ADR 0016 Stage 2 `polyglot_kb_*`).
- `delegate.rs` — `McpCoreDelegate`, `HostExtensionBridge`, and `NoopHostExtensionBridge` boundaries.
- `router.rs` — Transport-agnostic `PolyglotMcpServer` implementing `initialize`, `ping`, `tools/list`, `tools/call`, protocol guardrails, and core/extension dispatch.

## Upstream / Downstream Map

- **Upstream callers:** `acpd-ffi` (`acpd_mcp_protocol_spec_json`, `acpd_mcp_validate_tool_call_json`, `acpd_mcp_validate_tool_call_with_extensions_json`), `runtime::prompt`, `acpd-daemon`, Desktop (`polyglot/app`), Mobile (`polyglot-mobile`), Web/Cloud hosts, and contract test suites (`tests/mcp_contract.rs`, `tests/knowledge_contract.rs`).
- **Downstream callees:** `config::McpProtocolConfig`, `serde` / `serde_json`, and host-injected implementations of `McpCoreDelegate` + `HostExtensionBridge`.
