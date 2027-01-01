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

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::{Map, Value};

use super::types::{McpCallContext, McpCoreInvocation, McpToolDefinition, McpToolResult};

/// Boxed `Send` future type used across async MCP delegate trait boundaries.
pub type BoxMcpFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Async execution delegate for the 19 standard `polyglot_app` core orchestration tools (`ADR 0005`, `PLG-77`).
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

/// Composes multiple independent [`HostExtensionBridge`] instances into one unified bridge (`PLG-8`).
///
/// Origin: Enables hosts to mount UI/Taxonomy/Knowledge Base extensions alongside the external MCP
/// keyring bridge (`KeyringExternalMcpBridge`) without coupling their implementations.
/// Purpose / invariant: Aggregates all declared extension tool definitions in registration order
/// (allowing [`crate::mcp::McpToolRegistry`] to reject name collisions deterministically) and
/// routes each `tools/call` strictly to the bridge that declared that tool name.
#[derive(Default)]
pub struct CompositeHostExtensionBridge {
    bridges: Vec<Arc<dyn HostExtensionBridge>>,
    routes: BTreeMap<String, usize>,
}

impl CompositeHostExtensionBridge {
    /// Creates a composite bridge from an ordered list of child extension bridges.
    pub fn new(bridges: Vec<Arc<dyn HostExtensionBridge>>) -> Self {
        let mut composite = Self::default();
        for bridge in bridges {
            composite.push(bridge);
        }
        composite
    }

    /// Appends a child [`HostExtensionBridge`] and indexes its declared tool names for routing.
    pub fn push(&mut self, bridge: Arc<dyn HostExtensionBridge>) {
        let idx = self.bridges.len();
        for tool in bridge.extension_tools() {
            let key = tool.name.trim().to_string();
            if !key.is_empty() {
                self.routes.entry(key).or_insert(idx);
            }
        }
        self.bridges.push(bridge);
    }

    /// Builder-style variant of [`Self::push`].
    pub fn with_bridge(mut self, bridge: Arc<dyn HostExtensionBridge>) -> Self {
        self.push(bridge);
        self
    }
}

impl HostExtensionBridge for CompositeHostExtensionBridge {
    fn extension_tools(&self) -> Vec<McpToolDefinition> {
        let mut out = Vec::new();
        for bridge in &self.bridges {
            out.extend(bridge.extension_tools());
        }
        out
    }

    fn additional_instructions(&self) -> Option<String> {
        let mut sections = Vec::new();
        for bridge in &self.bridges {
            if let Some(extra) = bridge.additional_instructions() {
                let trimmed = extra.trim();
                if !trimmed.is_empty() {
                    sections.push(trimmed.to_string());
                }
            }
        }
        if sections.is_empty() {
            None
        } else {
            Some(sections.join("\n\n"))
        }
    }

    fn invoke_extension_tool<'a>(
        &'a self,
        ctx: &'a McpCallContext,
        tool_name: &'a str,
        arguments: Map<String, Value>,
    ) -> BoxMcpFuture<'a, Option<McpToolResult>> {
        let trimmed = tool_name.trim();
        let Some(&idx) = self.routes.get(trimmed) else {
            return Box::pin(async { None });
        };
        let Some(bridge) = self.bridges.get(idx) else {
            return Box::pin(async { None });
        };
        bridge.invoke_extension_tool(ctx, trimmed, arguments)
    }
}
