//! Core orchestration delegate and pluggable host extension capability bridge (`ADR 0005`).
//!
//! Enforces the architectural boundary between:
//! 1. Cross-platform core orchestration (`McpCoreDelegate`) — projects, worktrees, sessions,
//!    transcript reading/search/diffs, cross-session dispatch, and side-branch coordination.
//! 2. Host-specific UI or device extensions (`HostExtensionBridge`) — Desktop/Mobile UI toggles
//!    (`polyglot_set_cot_visibility`, `polyglot_set_ui_mode`), Mobile Android Phone Use, or future
//!    Web/Cloud host capabilities.
//!
//! - **Upstream callers:** `mcp::router::PolyglotMcpServer`.
//! - **Downstream callees:** Host-provided implementations in Desktop (`polyglot/app`), Mobile
//!   (`polyglot-mobile`), headless `acpd-daemon`, or third-party SDK embedders.

use std::future::Future;
use std::pin::Pin;

use serde_json::{Map, Value};

use super::types::{McpCallContext, McpCoreInvocation, McpToolDefinition, McpToolResult};

/// Boxed `Send` future type used across async MCP delegate trait boundaries.
pub type BoxMcpFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Async execution delegate for the 18 standard `polyglot_app` core orchestration tools (`ADR 0005`).
///
/// Origin: Unified replacement for Desktop `PolyglotLocalApiDelegate` and Mobile `PdaMcpDelegate`
/// core orchestration dispatch.
/// Purpose / invariant: Receives only pre-validated, canonicalized [`McpCoreInvocation`] frames
/// after `PolyglotMcpServer` has enforced schema validation, branch nesting guards, and implicit
/// `bypassPermissions` inheritance.
pub trait McpCoreDelegate: Send + Sync {
    /// Host application or runtime version reported in `initialize.serverInfo.version`.
    fn server_version(&self) -> String;

    /// Executes a validated core orchestration tool (local or routed via `invocation.route`).
    fn invoke_core_tool<'a>(
        &'a self,
        ctx: &'a McpCallContext,
        invocation: McpCoreInvocation,
    ) -> BoxMcpFuture<'a, McpToolResult>;
}

/// Pluggable capability bridge for platform-specific MCP extension tools (`ADR 0005`).
///
/// Origin: Decouples client UI toggles (`polyglot_set_cot_visibility`, `polyglot_set_ui_mode`)
/// and platform automation (e.g. Mobile Phone Use) from Rust core orchestration.
/// Purpose / invariant: Extension tools advertised here are validated against reserved core tool
/// names at registry assembly time and forwarded directly to the host when called.
pub trait HostExtensionBridge: Send + Sync {
    /// Declares platform-specific extension tools exposed alongside core tools in `tools/list`.
    fn extension_tools(&self) -> Vec<McpToolDefinition>;

    /// Optional short host-specific guidance appended to the canonical `initialize.instructions`.
    fn additional_instructions(&self) -> Option<String> {
        None
    }

    /// Executes a registered extension tool call. Returning `None` signals the tool is unknown.
    fn invoke_extension_tool<'a>(
        &'a self,
        ctx: &'a McpCallContext,
        tool_name: &'a str,
        arguments: Map<String, Value>,
    ) -> BoxMcpFuture<'a, Option<McpToolResult>>;
}

/// Default zero-extension host bridge used by headless `acpd-daemon` nodes and neutral SDK hosts (`ADR 0005`).
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopHostExtensionBridge;

impl HostExtensionBridge for NoopHostExtensionBridge {
    fn extension_tools(&self) -> Vec<McpToolDefinition> {
        Vec::new()
    }

    fn invoke_extension_tool<'a>(
        &'a self,
        _ctx: &'a McpCallContext,
        _tool_name: &'a str,
        _arguments: Map<String, Value>,
    ) -> BoxMcpFuture<'a, Option<McpToolResult>> {
        Box::pin(async { None })
    }
}
