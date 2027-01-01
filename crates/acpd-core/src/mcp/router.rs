//! Transport-agnostic `polyglot_app` MCP JSON-RPC 2.0 router (`ADR 0005`).
//!
//! Owns `initialize`, `ping`, `tools/list`, and `tools/call` dispatch, schema argument validation,
//! backwards-compatible parameter alias normalization, side-branch/self-dispatch protocol guards,
//! implicit `bypassPermissions` inheritance resolution, and core-vs-host-extension delegation.
//!
//! - **Upstream callers:** Desktop (`polyglot/app`) loopback HTTP listener, Mobile
//!   (`polyglot-mobile`) loopback HTTP listener, Relay Hub `node.mcp.call` handlers, stdio proxies,
//!   and contract tests (`tests/mcp_contract.rs`).
//! - **Downstream callees:** `mcp::registry::McpToolRegistry`, `mcp::delegate::McpCoreDelegate`,
//!   `mcp::delegate::HostExtensionBridge`, and `mcp::types::validate_tool_arguments`.

use std::sync::Arc;

use serde_json::{json, Map, Value};

use crate::config::McpProtocolConfig;

use super::delegate::{HostExtensionBridge, McpCoreDelegate, NoopHostExtensionBridge};
use super::registry::{
    build_initialize_instructions, is_disabling_reasoning_effort, resolve_canonical_core_tool_name,
    resolve_session_bypass_permissions, McpRegistryError, McpToolRegistry,
    TOOL_SET_REASONING_EFFORT,
};
use super::types::{
    validate_tool_arguments, JsonRpcResponse, McpCallContext, McpCoreInvocation,
    McpDispatchOutcome, McpTargetRoute, McpToolDefinition, McpToolResult, JSONRPC_INVALID_PARAMS,
    JSONRPC_INVALID_REQUEST, JSONRPC_METHOD_NOT_FOUND, JSONRPC_PARSE_ERROR,
    POLYGLOT_APP_MCP_SERVER_NAME,
};

/// Transport-agnostic standard `polyglot_app` MCP server router (`ADR 0005`).
///
/// Origin: Unifies previously duplicated Desktop and Mobile JSON-RPC MCP dispatchers into one
/// authoritative Rust router.
/// Purpose / invariant: Guarantees identical `initialize` instructions, tool schema exposure,
/// argument validation, permission inheritance, and error codes across every Polyglot host while
/// isolating platform-specific UI/device tools behind [`HostExtensionBridge`].
pub struct PolyglotMcpServer {
    config: McpProtocolConfig,
    registry: McpToolRegistry,
    core_delegate: Arc<dyn McpCoreDelegate>,
    extension_bridge: Arc<dyn HostExtensionBridge>,
}

impl PolyglotMcpServer {
    /// Creates a new `PolyglotMcpServer` mounting core orchestration only (`NoopHostExtensionBridge`).
    pub fn new(
        config: McpProtocolConfig,
        core_delegate: Arc<dyn McpCoreDelegate>,
    ) -> Result<Self, McpRegistryError> {
        Self::with_extensions(config, core_delegate, Arc::new(NoopHostExtensionBridge))
    }

    /// Creates a new `PolyglotMcpServer` with both a core orchestration delegate and a pluggable
    /// host extension capability bridge.
    pub fn with_extensions(
        config: McpProtocolConfig,
        core_delegate: Arc<dyn McpCoreDelegate>,
        extension_bridge: Arc<dyn HostExtensionBridge>,
    ) -> Result<Self, McpRegistryError> {
        let registry = McpToolRegistry::new(&config, extension_bridge.extension_tools())?;
        Ok(Self {
            config,
            registry,
            core_delegate,
            extension_bridge,
        })
    }

    /// Returns a reference to the assembled [`McpToolRegistry`].
    pub fn registry(&self) -> &McpToolRegistry {
        &self.registry
    }

    /// Returns the active [`McpProtocolConfig`].
    pub fn config(&self) -> &McpProtocolConfig {
        &self.config
    }

    /// Parses and dispatches a raw JSON-RPC 2.0 string payload.
    pub async fn handle_json_str(
        &self,
        raw_body: &str,
        ctx: &McpCallContext,
    ) -> McpDispatchOutcome {
        if raw_body.trim().is_empty() {
            return McpDispatchOutcome::NotificationAccepted;
        }
        let parsed: Value = match serde_json::from_str(raw_body) {
            Ok(v) => v,
            Err(_) => {
                return McpDispatchOutcome::Response(JsonRpcResponse::err(
                    Value::Null,
                    JSONRPC_PARSE_ERROR,
                    "Parse error",
                    None,
                ));
            }
        };
        self.handle_value(parsed, ctx).await
    }

    /// Dispatches an already-parsed JSON-RPC 2.0 value.
    pub async fn handle_value(&self, msg: Value, ctx: &McpCallContext) -> McpDispatchOutcome {
        let Some(obj) = msg.as_object() else {
            return McpDispatchOutcome::Response(JsonRpcResponse::err(
                Value::Null,
                JSONRPC_INVALID_REQUEST,
                "Invalid Request",
                None,
            ));
        };

        if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
            let err_id = valid_request_id(obj.get("id")).unwrap_or(Value::Null);
            return McpDispatchOutcome::Response(JsonRpcResponse::err(
                err_id,
                JSONRPC_INVALID_REQUEST,
                "Invalid Request: \"jsonrpc\" must be \"2.0\"",
                None,
            ));
        }

        // JSON-RPC 2.0 notifications MUST omit `"id"`; MCP 2025-06-18 constrains RequestId to
        // string | number (so `"id": null`, booleans, arrays, or objects are Invalid Request).
        let id = match obj.get("id") {
            None => None,
            Some(raw_id) => match valid_request_id(Some(raw_id)) {
                Some(valid) => Some(valid),
                None => {
                    return McpDispatchOutcome::Response(JsonRpcResponse::err(
                        Value::Null,
                        JSONRPC_INVALID_REQUEST,
                        "Invalid Request: \"id\" must be a string or number",
                        None,
                    ));
                }
            },
        };

        let Some(method) = obj
            .get("method")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|m| !m.is_empty())
        else {
            return McpDispatchOutcome::Response(JsonRpcResponse::err(
                id.unwrap_or(Value::Null),
                JSONRPC_INVALID_REQUEST,
                "Invalid Request: missing non-empty string \"method\"",
                None,
            ));
        };

        let params = match obj.get("params") {
            None | Some(Value::Null) => Map::new(),
            Some(Value::Object(map)) => map.clone(),
            Some(_) => {
                return McpDispatchOutcome::Response(JsonRpcResponse::err(
                    id.unwrap_or(Value::Null),
                    JSONRPC_INVALID_PARAMS,
                    "Invalid params: expected JSON object",
                    None,
                ));
            }
        };

        let Some(request_id) = id else {
            return McpDispatchOutcome::NotificationAccepted;
        };

        let response = self.dispatch_rpc(request_id, method, params, ctx).await;
        McpDispatchOutcome::Response(response)
    }

    async fn dispatch_rpc(
        &self,
        id: Value,
        method: &str,
        params: Map<String, Value>,
        ctx: &McpCallContext,
    ) -> JsonRpcResponse {
        match method {
            "initialize" => self.handle_initialize(id, &params),
            "ping" => JsonRpcResponse::ok(id, json!({})),
            "tools/list" => self.handle_tools_list(id),
            "tools/call" => self.handle_tools_call(id, params, ctx).await,
            other => JsonRpcResponse::err(
                id,
                JSONRPC_METHOD_NOT_FOUND,
                format!("Method not found: {other}"),
                None,
            ),
        }
    }

    fn handle_initialize(&self, id: Value, params: &Map<String, Value>) -> JsonRpcResponse {
        let protocol_version = params
            .get("protocolVersion")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or(self.config.default_protocol_version.as_str());

        let mut instructions = build_initialize_instructions(&self.config);
        if let Some(extra) = self.extension_bridge.additional_instructions() {
            let trimmed = extra.trim();
            if !trimmed.is_empty() {
                instructions.push_str("\n\n");
                instructions.push_str(trimmed);
            }
        }

        JsonRpcResponse::ok(
            id,
            json!({
                "protocolVersion": protocol_version,
                "capabilities": {
                    "tools": {
                        "listChanged": false
                    }
                },
                "serverInfo": {
                    "name": POLYGLOT_APP_MCP_SERVER_NAME,
                    "version": self.core_delegate.server_version()
                },
                "instructions": instructions
            }),
        )
    }

    fn handle_tools_list(&self, id: Value) -> JsonRpcResponse {
        JsonRpcResponse::ok(
            id,
            json!({
                "tools": self.registry.all_tools()
            }),
        )
    }

    async fn handle_tools_call(
        &self,
        id: Value,
        params: Map<String, Value>,
        ctx: &McpCallContext,
    ) -> JsonRpcResponse {
        let Some(raw_name) = params
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return JsonRpcResponse::err(
                id,
                JSONRPC_INVALID_PARAMS,
                "Invalid params: missing non-empty string \"name\"",
                None,
            );
        };

        let mut args = match params.get("arguments") {
            None | Some(Value::Null) => Map::new(),
            Some(Value::Object(map)) => map.clone(),
            Some(_) => {
                return JsonRpcResponse::err(
                    id,
                    JSONRPC_INVALID_PARAMS,
                    format!("Invalid arguments for \"{raw_name}\": expected JSON object"),
                    None,
                );
            }
        };

        // 1. Core orchestration tool path.
        if let Some(canonical_name) = resolve_canonical_core_tool_name(raw_name) {
            normalize_core_arguments(canonical_name, &mut args);

            let Some(tool_def) = self.registry.lookup_core(canonical_name) else {
                return JsonRpcResponse::err(
                    id,
                    JSONRPC_INVALID_PARAMS,
                    format!("Unknown tool: {raw_name}"),
                    None,
                );
            };

            if let Err(err) = validate_tool_arguments(&tool_def.input_schema, &args) {
                return JsonRpcResponse::err(
                    id,
                    JSONRPC_INVALID_PARAMS,
                    format!("Invalid arguments for \"{canonical_name}\": {err}"),
                    Some(json!({
                        "tool": canonical_name,
                        "field": err.field,
                        "reason": err.message
                    })),
                );
            }

            let route = resolve_target_route(canonical_name, &args, ctx);

            // Protocol-level invariant guards enforced identically across every host.
            if let Some(guard_err) =
                enforce_core_protocol_guards(canonical_name, tool_def, &args, &self.config, ctx)
            {
                return JsonRpcResponse::ok(id, guard_err.into_rpc_result());
            }

            let effective_bypass_permissions =
                match resolve_effective_bypass_for_core_tool(canonical_name, &args, ctx) {
                    Ok(resolved) => resolved,
                    Err(guard_err) => {
                        return JsonRpcResponse::ok(id, guard_err.into_rpc_result());
                    }
                };

            // Materialize inherited `bypassPermissions` into arguments when forwarding across nodes
            // so remote peers without access to the caller's local session table preserve policy.
            if matches!(route, McpTargetRoute::RemoteNode { .. }) {
                if let Some(effective) = effective_bypass_permissions {
                    if args
                        .get("bypassPermissions")
                        .and_then(Value::as_bool)
                        .is_none()
                    {
                        args.insert("bypassPermissions".to_string(), Value::Bool(effective));
                    }
                }
            }

            let invocation = McpCoreInvocation {
                tool_name: canonical_name.to_string(),
                arguments: args,
                route,
                effective_bypass_permissions,
            };

            let result = self.core_delegate.invoke_core_tool(ctx, invocation).await;
            return JsonRpcResponse::ok(id, result.into_rpc_result());
        }

        // 2. Host extension capability bridge path.
        if let Some(ext_def) = self.registry.lookup_extension(raw_name) {
            if let Err(err) = validate_tool_arguments(&ext_def.input_schema, &args) {
                return JsonRpcResponse::err(
                    id,
                    JSONRPC_INVALID_PARAMS,
                    format!("Invalid arguments for \"{raw_name}\": {err}"),
                    Some(json!({
                        "tool": raw_name,
                        "field": err.field,
                        "reason": err.message
                    })),
                );
            }

            if ctx.caller_read_only && !ext_def.annotations.read_only_hint {
                return JsonRpcResponse::ok(
                    id,
                    McpToolResult::coded_error(
                        403,
                        "read_only_branch_write_denied",
                        format!(
                            "read-only side branches cannot invoke mutating extension tool \"{}\"",
                            ext_def.name
                        ),
                    )
                    .into_rpc_result(),
                );
            }

            match self
                .extension_bridge
                .invoke_extension_tool(ctx, &ext_def.name, args)
                .await
            {
                Some(result) => return JsonRpcResponse::ok(id, result.into_rpc_result()),
                None => {
                    return JsonRpcResponse::err(
                        id,
                        JSONRPC_INVALID_PARAMS,
                        format!("Unknown tool: {raw_name}"),
                        None,
                    );
                }
            }
        }

        // 3. Unknown tool name.
        JsonRpcResponse::err(
            id,
            JSONRPC_INVALID_PARAMS,
            format!("Unknown tool: {raw_name}"),
            None,
        )
    }
}

/// Normalizes backwards-compatible argument aliases used by legacy Desktop/Mobile clients into
/// canonical schema property names before validation (`ADR 0005`).
pub fn normalize_core_arguments(canonical_tool: &str, args: &mut Map<String, Value>) {
    fn move_alias(args: &mut Map<String, Value>, alias: &str, canonical: &str) {
        let canonical_missing = matches!(args.get(canonical), None | Some(Value::Null));
        if canonical_missing {
            if let Some(val) = args.remove(alias) {
                if !val.is_null() {
                    args.insert(canonical.to_string(), val);
                }
            }
        }
    }

    match canonical_tool {
        "polyglot_add_project" => move_alias(args, "rootPath", "path"),
        "polyglot_update_project" | "polyglot_remove_project" => {
            move_alias(args, "projectId", "id");
            move_alias(args, "path", "id");
        }
        "polyglot_list_worktrees" | "polyglot_create_worktree" => {
            move_alias(args, "id", "projectId");
        }
        "polyglot_list_sessions" | "polyglot_create_session" => {
            move_alias(args, "folderPath", "workspacePath");
        }
        "polyglot_update_session" => {
            move_alias(args, "sessionId", "id");
            move_alias(args, "folderPath", "workspacePath");
        }
        "polyglot_delete_session" | "polyglot_read_session" | "polyglot_read_session_diffs" => {
            move_alias(args, "sessionId", "id");
        }
        "polyglot_search_sessions" => {
            move_alias(args, "q", "query");
        }
        "polyglot_send_to_session" => {
            move_alias(args, "id", "sessionId");
            move_alias(args, "folderPath", "workspacePath");
            move_alias(args, "message", "prompt");
            move_alias(args, "text", "prompt");
        }
        "polyglot_branch_fanout" => {
            move_alias(args, "id", "sessionId");
            move_alias(args, "message", "prompt");
        }
        "polyglot_branch_return" => {
            move_alias(args, "id", "sessionId");
            move_alias(args, "message", "summary");
        }
        "polyglot_branch_peek" | "polyglot_set_reasoning_effort" => {
            move_alias(args, "id", "sessionId");
        }
        _ => {}
    }
}

fn valid_request_id(raw: Option<&Value>) -> Option<Value> {
    match raw {
        Some(v @ Value::String(_)) | Some(v @ Value::Number(_)) => Some(v.clone()),
        _ => None,
    }
}

fn resolve_target_route(
    canonical_tool: &str,
    args: &Map<String, Value>,
    ctx: &McpCallContext,
) -> McpTargetRoute {
    if canonical_tool == "polyglot_list_nodes" {
        return McpTargetRoute::Local;
    }
    let requested = args
        .get("nodeId")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if requested.is_empty() {
        return McpTargetRoute::Local;
    }
    if requested.eq_ignore_ascii_case("all")
        && matches!(
            canonical_tool,
            "polyglot_list_sessions" | "polyglot_search_sessions"
        )
    {
        return McpTargetRoute::AllNodes;
    }
    if ctx
        .local_node_id
        .as_deref()
        .map(str::trim)
        .is_some_and(|local| !local.is_empty() && local == requested)
    {
        return McpTargetRoute::Local;
    }
    McpTargetRoute::RemoteNode {
        node_id: requested.to_string(),
    }
}

fn enforce_core_protocol_guards(
    canonical_tool: &str,
    tool_def: &McpToolDefinition,
    args: &Map<String, Value>,
    config: &McpProtocolConfig,
    ctx: &McpCallContext,
) -> Option<McpToolResult> {
    // 1. Fail-closed read-only side-branch write guard (matches `HostPolicy::polyglot()`).
    if ctx.caller_read_only
        && !tool_def.annotations.read_only_hint
        && canonical_tool != "polyglot_branch_return"
    {
        return Some(McpToolResult::coded_error(
            403,
            "read_only_branch_write_denied",
            format!("read-only side branches cannot invoke mutating tool \"{canonical_tool}\""),
        ));
    }

    // 2. Side-branch fan-out nesting guard.
    let caller_in_branch = ctx
        .caller_branch_id
        .as_deref()
        .map(str::trim)
        .is_some_and(|b| !b.is_empty());
    if canonical_tool == "polyglot_branch_fanout"
        && (config.branch_max_fanout_depth == 0
            || (config.branch_max_fanout_depth <= 1 && caller_in_branch))
    {
        return Some(McpToolResult::coded_error(
            409,
            "max_fanout_depth_exceeded",
            if config.branch_max_fanout_depth == 0 {
                "polyglot_branch_fanout is disabled (max_fanout_depth = 0)".to_string()
            } else {
                format!(
                    "side branches cannot invoke polyglot_branch_fanout (max_fanout_depth = {})",
                    config.branch_max_fanout_depth
                )
            },
        ));
    }

    // 3. No-escalation guard on side-branch targets requesting `bypassPermissions: true`.
    let caller_session_is_scoped = ctx
        .caller_session_id
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    if canonical_tool == "polyglot_branch_fanout" {
        let requests_bypass =
            args.get("targets")
                .and_then(Value::as_array)
                .is_some_and(|targets| {
                    targets.iter().any(|t| {
                        t.as_object()
                            .and_then(|o| o.get("bypassPermissions"))
                            .and_then(Value::as_bool)
                            == Some(true)
                    })
                });
        if requests_bypass
            && resolve_session_bypass_permissions(
                Some(true),
                ctx.caller_bypass_permissions,
                caller_session_is_scoped,
                false,
            )
            .is_err()
        {
            return Some(McpToolResult::coded_error(
                403,
                "permission_escalation_denied",
                "Non-bypass calling session cannot spawn side branches with bypassPermissions=true.",
            ));
        }
    }

    // 4. Cross-session delegation depth, cycle, and self-dispatch guards.
    if canonical_tool == "polyglot_send_to_session" {
        if ctx.delegation_chain.len() >= config.max_delegation_depth {
            return Some(McpToolResult::coded_error(
                409,
                "max_depth_exceeded",
                format!(
                    "maximum delegation depth ({}) exceeded",
                    config.max_delegation_depth
                ),
            ));
        }

        let target_sid = args
            .get("sessionId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());

        if let Some(target) = target_sid {
            if ctx.delegation_chain.iter().any(|hop| hop.trim() == target) {
                return Some(McpToolResult::coded_error(
                    409,
                    "cycle_detected",
                    format!("cross-session cycle detected for \"{target}\""),
                ));
            }
            if ctx
                .caller_session_id
                .as_deref()
                .map(str::trim)
                .is_some_and(|caller| !caller.is_empty() && caller == target)
            {
                return Some(McpToolResult::coded_error(
                    409,
                    "self_dispatch",
                    "Self-dispatch blocked: cannot send a prompt to the calling session itself.",
                ));
            }
        }
    }

    // 5. Reasoning effort safe lower-bound guard: reject disabling / zero-reasoning values.
    if canonical_tool == TOOL_SET_REASONING_EFFORT {
        if let Some(effort) = args.get("effort").and_then(Value::as_str) {
            if is_disabling_reasoning_effort(effort) {
                return Some(McpToolResult::coded_error(
                    400,
                    "lower_bound_rejected",
                    format!(
                        "Disabling reasoning effort (\"{effort}\") is not allowed. Choose \"low\" (or the lowest non-off tier) or above."
                    ),
                ));
            }
        }
    }

    None
}

fn resolve_effective_bypass_for_core_tool(
    canonical_tool: &str,
    args: &Map<String, Value>,
    ctx: &McpCallContext,
) -> Result<Option<bool>, McpToolResult> {
    let explicit = args.get("bypassPermissions").and_then(Value::as_bool);
    let caller_session_is_scoped = ctx
        .caller_session_id
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());

    match canonical_tool {
        "polyglot_create_session" => resolve_session_bypass_permissions(
            explicit,
            ctx.caller_bypass_permissions,
            caller_session_is_scoped,
            false,
        )
        .map(Some)
        .map_err(|err| {
            McpToolResult::coded_error(403, "permission_escalation_denied", err.to_string())
        }),
        "polyglot_send_to_session" => {
            let has_existing_session = args
                .get("sessionId")
                .and_then(Value::as_str)
                .map(str::trim)
                .is_some_and(|s| !s.is_empty());
            if has_existing_session {
                Ok(None)
            } else {
                resolve_session_bypass_permissions(
                    explicit,
                    ctx.caller_bypass_permissions,
                    caller_session_is_scoped,
                    true,
                )
                .map(Some)
                .map_err(|err| {
                    McpToolResult::coded_error(403, "permission_escalation_denied", err.to_string())
                })
            }
        }
        _ => Ok(None),
    }
}
