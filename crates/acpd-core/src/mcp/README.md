# `acpd-core::mcp` — Standard Polyglot MCP Protocol & Host Extension Bridge

## Domain Scope & Admission Boundary

This top-level domain is the **Single Source of Truth (SoT)** for the standard `polyglot_app` and independent `polyglot_plan` (`update_plan`) Model Context Protocol (MCP) specifications, tool schema registry, `initialize.instructions` / system-prompt instruction authoring, argument validation, and transport-agnostic JSON-RPC 2.0 routing across Desktop, Mobile, Web, and Cloud nodes (see [ADR 0005](../../../../docs/adr/0005-unified-polyglot-mcp-protocol.md)).

### Allowed in `mcp/`

- Canonical `polyglot_app` core tool schema registry (`registry.rs`, 19 cross-platform tools including `polyglot_set_reasoning_effort`), independent `polyglot_plan` (`update_plan`) server spec, `initialize.instructions` guide enforcing Async-First dispatch and session-creation permission symmetry, and standard plan/branch system instruction templates (`PLAN_PROTOCOL_INSTRUCTION`, `MAINLINE_BRANCH_SYSTEM_INSTRUCTION_TEMPLATE`).
- Opt-in standard host extension schema factories (`extensions.rs`) for UI presentation (`polyglot_set_cot_visibility`, `polyglot_set_ui_mode`), ADR 0016 Stage 1 taxonomy curation (`polyglot_taxonomy_*`), ADR 0016 Stage 2 Wave 4B Knowledge Base capture/retrieval/consolidation (`polyglot_kb_*`), and `PLG-8`/`PLG-9` external MCP gateway discovery/invocation/metadata configuration (`polyglot_external_mcp_search`, `polyglot_external_mcp_call`, `polyglot_external_mcp_configure`) that remain decoupled from headless core orchestration.
- Typed MCP JSON-RPC 2.0 request/response envelopes, error codes, tool definitions, call context, normalized core invocation metadata, and deterministic JSON Schema argument validation (`types.rs`).
- Clean async delegate & pluggable capability bridge traits (`delegate.rs`: `McpCoreDelegate`, `HostExtensionBridge`, `NoopHostExtensionBridge`, `CompositeHostExtensionBridge`).
- Transport-agnostic `keyring-protocol-v1` Data Plane external MCP bridge and optional trusted host Control Plane configure hook (`keyring_bridge.rs`: `KeyringExternalMcpBridge`, `ExternalMcpDataTransport`, `UdsKeyringDataTransport`, `SyncCallbackKeyringDataTransport`, `ExternalMcpApprovalProvider`, `ExternalMcpConfigureHandler`, `ExternalMcpConfigureRequest`).
- Transport-agnostic MCP JSON-RPC 2.0 router (`router.rs`: `PolyglotMcpServer`).

### Explicitly Excluded from `mcp/`

- **No platform UI state, Flutter/Desktop widgets, or device automation (Android Accessibility, browser, computer-use):** Platform-specific capabilities MUST be mounted externally via `HostExtensionBridge`.
- **No inbound HTTP/socket listener or Control Plane credential access:** Loopback HTTP servers, stdio proxies, FFI C-ABI shims, and Relay Hub `node.mcp.call` relays live in hosts / `acpd-daemon` / `acpd-ffi` and call `PolyglotMcpServer`; `keyring_bridge.rs` speaks strictly the outbound `keyring-protocol-v1` Data Plane (`external_mcp.search` / `external_mcp.call`) over `ExternalMcpDataTransport` without depending on `polyglot-keyring` or touching Control Plane sockets, delegating `polyglot_external_mcp_configure` strictly to an optional host-injected `ExternalMcpConfigureHandler`.
- **No hardcoded operational magic constants:** Timeout clamps, short-probe guidance thresholds, external MCP search/frame/timeout caps, and pagination caps come from `config::McpProtocolConfig` / `config::ExternalMcpBridgeConfig`.
- **No disk persistence or SQLite queries:** Core orchestration execution is delegated cleanly through `McpCoreDelegate`.

## Submodules

- `mod.rs` — Top-level module documentation and curated re-exports.
- `types.rs` — JSON-RPC 2.0 wire types, MCP protocol structs (`McpProtocolSpec`, `McpPlanServerSpec`), call context, routing metadata, content blocks, and deterministic `inputSchema` argument validator.
- `registry.rs` — Authoritative `polyglot_app` core tool registry (19 cross-platform tools, including `polyglot_set_reasoning_effort` and `is_disabling_reasoning_effort`), independent `polyglot_plan` (`update_plan`) schema/spec/validator, shared session-creation parameter builder, `initialize.instructions` builder, standard `PLAN_PROTOCOL_INSTRUCTION` / `MAINLINE_BRANCH_SYSTEM_INSTRUCTION_TEMPLATE` templates, legacy tool alias resolution, `resolve_session_bypass_permissions` / `resolve_implicit_bypass_permissions`, and `McpToolRegistry` collision guard.
- `extensions.rs` — Opt-in first-party host extension tool schema factories (`polyglot_set_cot_visibility`, `polyglot_set_ui_mode`, ADR 0016 Stage 1 `polyglot_taxonomy_*`, ADR 0016 Stage 2 `polyglot_kb_*`, and `PLG-8`/`PLG-9` `polyglot_external_mcp_search` / `polyglot_external_mcp_call` / `polyglot_external_mcp_configure`).
- `delegate.rs` — `McpCoreDelegate`, `HostExtensionBridge`, `NoopHostExtensionBridge`, and `CompositeHostExtensionBridge` boundaries.
- `keyring_bridge.rs` — Transport-agnostic `keyring-protocol-v1` Data Plane client (`ExternalMcpDataTransport`, `UdsKeyringDataTransport`, `SyncCallbackKeyringDataTransport`), approval handshake hook (`ExternalMcpApprovalProvider`, `DenyAllApprovalProvider`), trusted host Control Plane configure hook (`ExternalMcpConfigureHandler`, `ExternalMcpConfigureRequest`, `ExternalMcpAuthMode`, `ExternalMcpConnectorPolicy`), and `KeyringExternalMcpBridge`.
- `router.rs` — Transport-agnostic `PolyglotMcpServer` implementing `initialize`, `ping`, `tools/list`, `tools/call`, protocol guardrails, and core/extension dispatch.

## Upstream / Downstream Map

- **Upstream callers:** `acpd-ffi` (`acpd_mcp_protocol_spec_json`, `acpd_mcp_validate_tool_call_json`, `acpd_mcp_validate_tool_call_with_extensions_json`), `runtime::prompt`, `acpd-daemon`, Desktop (`polyglot/app`), Mobile (`polyglot-mobile`), Web/Cloud hosts, and contract test suites (`tests/mcp_contract.rs`, `tests/knowledge_contract.rs`, `tests/external_mcp_bridge.rs`).
- **Downstream callees:** `config::McpProtocolConfig`, `config::ExternalMcpBridgeConfig`, `serde` / `serde_json`, `tokio::net::UnixStream` / `uds_windows::UnixStream` (Data Plane client only), and host-injected implementations of `McpCoreDelegate` + `HostExtensionBridge` + `ExternalMcpApprovalProvider` + `ExternalMcpConfigureHandler`.
