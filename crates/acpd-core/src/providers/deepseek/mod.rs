//! DeepSeek Harness (`dsh --profile acp`) and generic custom ACP provider adapter (`ADR 0003 §1`).
//!
//! - **Upstream callers:** `crate::providers` facade.
//! - **Downstream callees:** None.

/// DeepSeek Harness and custom ACP providers strictly respect the `mcpCapabilities.http` flag
/// advertised during ACP `initialize` (no forced HTTP MCP override).
pub const FORCE_HTTP_MCP: bool = false;
