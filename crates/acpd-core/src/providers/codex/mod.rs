//! Codex (`@agentclientprotocol/codex-acp`) provider quirk adapter (`ADR 0003 §1`).
//!
//! - **Upstream callers:** `crate::providers` facade and `crate::providers::acp::client::AcpClient`.
//! - **Downstream callees:** None.

/// Codex ACP accepts HTTP MCP servers in `session/new` even when `initialize` omits the explicit
/// `mcpCapabilities.http` boolean (`spec/providers/codex.yaml`).
pub const FORCE_HTTP_MCP: bool = true;

/// Legacy Codex goal-control RPC method used as a `-32601 Method not found` fallback when
/// `_session/goal` is not implemented (`spec/providers/codex.yaml`).
pub const LEGACY_GOAL_CONTROL_METHOD: &str = "_codex/session/goal_control";
