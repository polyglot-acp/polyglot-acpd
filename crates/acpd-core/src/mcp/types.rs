//! Standard Polyglot MCP JSON-RPC 2.0 wire types, call context, and deterministic schema
//! argument validation (`ADR 0005`).
//!
//! - **Upstream callers:** `mcp::registry`, `mcp::router`, `mcp::delegate`, `acpd-ffi`, and host
//!   transport adapters (Desktop/Mobile loopback HTTP, stdio, Relay Hub `node.mcp.call`).
//! - **Downstream callees:** `serde` and `serde_json`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

/// Standard MCP server name for the unified cross-platform Polyglot application server (`ADR 0005`).
pub const POLYGLOT_APP_MCP_SERVER_NAME: &str = "polyglot_app";
/// Standard MCP server name for the independent Polyglot execution-plan server (`ADR 0005`, `PLG-77`).
pub const POLYGLOT_PLAN_MCP_SERVER_NAME: &str = "polyglot_plan";
/// Canonical tool name exposed by the independent `polyglot_plan` MCP server (`ADR 0005`, `PLG-77`).
pub const TOOL_UPDATE_PLAN: &str = "update_plan";

/// JSON-RPC 2.0 standard error code: invalid JSON received by the server.
pub const JSONRPC_PARSE_ERROR: i64 = -32700;
/// JSON-RPC 2.0 standard error code: JSON is not a valid request object.
pub const JSONRPC_INVALID_REQUEST: i64 = -32600;
/// JSON-RPC 2.0 standard error code: method does not exist or is unavailable.
pub const JSONRPC_METHOD_NOT_FOUND: i64 = -32601;
/// JSON-RPC 2.0 standard error code: invalid method parameters or unknown tool name.
pub const JSONRPC_INVALID_PARAMS: i64 = -32602;
/// JSON-RPC 2.0 standard error code: internal server failure.
pub const JSONRPC_INTERNAL_ERROR: i64 = -32603;

/// Behavioral annotations attached to each MCP tool definition (MCP 2025-06-18, `ADR 0005`).
///
/// Origin: MCP tool specification & Polyglot cross-device safety metadata.
/// Purpose / invariant: Gives host UIs and model clients deterministic hints on read-only,
/// destructive, idempotent, and open-world side effects.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpToolAnnotations {
    /// True when the tool does not mutate local or remote Polyglot state.
    pub read_only_hint: bool,
    /// True when the tool may perform irreversible deletion or destructive mutation.
    pub destructive_hint: bool,
    /// True when repeating the call with identical arguments produces the same end state.
    pub idempotent_hint: bool,
    /// True when the tool may reach external systems or spawn multi-provider executions.
    pub open_world_hint: bool,
}

impl McpToolAnnotations {
    /// Convenience preset for side-effect-free, idempotent local/relay inspection tools.
    pub const fn read_only() -> Self {
        Self {
            read_only_hint: true,
            destructive_hint: false,
            idempotent_hint: true,
            open_world_hint: false,
        }
    }

    /// Convenience preset for idempotent state updates (non-destructive).
    pub const fn idempotent_write() -> Self {
        Self {
            read_only_hint: false,
            destructive_hint: false,
            idempotent_hint: true,
            open_world_hint: false,
        }
    }

    /// Convenience preset for non-idempotent state creation or dispatch (non-destructive).
    pub const fn non_idempotent_write(open_world_hint: bool) -> Self {
        Self {
            read_only_hint: false,
            destructive_hint: false,
            idempotent_hint: false,
            open_world_hint,
        }
    }

    /// Convenience preset for destructive deletion tools.
    pub const fn destructive() -> Self {
        Self {
            read_only_hint: false,
            destructive_hint: true,
            idempotent_hint: true,
            open_world_hint: false,
        }
    }
}

/// Canonical MCP tool descriptor serialized inside `tools/list` responses (`ADR 0005`).
///
/// Origin: MCP 2025-06-18 `Tool` object.
/// Purpose / invariant: Every registered tool MUST expose a non-empty `name`, a non-empty
/// human/agent-readable `description`, and a JSON Schema object `input_schema` whose properties
/// each carry a non-empty `description`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpToolDefinition {
    pub name: String,
    pub description: String,
    pub annotations: McpToolAnnotations,
    /// JSON Schema (`{"type":"object", ...}`) defining accepted `tools/call` arguments.
    pub input_schema: Value,
}

/// Content item returned inside an MCP `tools/call` result (`ADR 0005`).
///
/// Origin: MCP 2025-06-18 `CallToolResult.content`.
/// Purpose / invariant: Supports structured JSON text payloads for core tools as well as inline
/// base64 images for platform extensions (such as Mobile Phone Use screenshots).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum McpContentBlock {
    Text {
        text: String,
    },
    Image {
        /// Base64-encoded image payload.
        data: String,
        #[serde(rename = "mimeType")]
        mime_type: String,
    },
}

/// Normalized result returned by a core orchestration handler or host extension bridge (`ADR 0005`).
///
/// Origin: Unified abstraction replacing separate Desktop `LocalApiResponse` and Mobile
/// `PdaMcpToolResult` wrappers at the MCP protocol boundary.
/// Purpose / invariant: Separates tool-execution outcomes (`is_error: false | true`) from
/// JSON-RPC protocol errors while preserving HTTP-style status metadata for REST/relay diagnostics.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpToolResult {
    /// Whether the tool invocation failed semantically (`CallToolResult.isError`).
    pub is_error: bool,
    /// Ordered MCP content blocks (typically one JSON-encoded text block, plus optional image blocks).
    pub content: Vec<McpContentBlock>,
    /// Optional HTTP-equivalent status code for host diagnostics and Relay Hub status propagation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_code: Option<u16>,
}

impl McpToolResult {
    /// Builds a successful `tools/call` result containing a single JSON-serialized text block.
    pub fn ok_json(payload: &Value) -> Self {
        Self {
            is_error: false,
            content: vec![McpContentBlock::Text {
                text: serde_json::to_string(payload).unwrap_or_else(|_| "{}".to_string()),
            }],
            status_code: Some(200),
        }
    }

    /// Builds a successful `tools/call` result with HTTP 201 Created status metadata.
    pub fn created_json(payload: &Value) -> Self {
        Self {
            is_error: false,
            content: vec![McpContentBlock::Text {
                text: serde_json::to_string(payload).unwrap_or_else(|_| "{}".to_string()),
            }],
            status_code: Some(201),
        }
    }

    /// Builds a semantic tool error (`isError: true`) carrying a canonical `{"ok":false,"error":...}` JSON body.
    pub fn error(status_code: u16, message: impl Into<String>) -> Self {
        let body = json!({
            "ok": false,
            "error": message.into(),
        });
        Self {
            is_error: true,
            content: vec![McpContentBlock::Text {
                text: body.to_string(),
            }],
            status_code: Some(status_code),
        }
    }

    /// Builds a semantic tool error (`isError: true`) with an explicit machine-readable `code`.
    pub fn coded_error(
        status_code: u16,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        let body = json!({
            "ok": false,
            "code": code.into(),
            "error": message.into(),
        });
        Self {
            is_error: true,
            content: vec![McpContentBlock::Text {
                text: body.to_string(),
            }],
            status_code: Some(status_code),
        }
    }

    /// Converts into the wire `result` JSON value for a `tools/call` JSON-RPC response.
    pub fn into_rpc_result(self) -> Value {
        json!({
            "isError": self.is_error,
            "content": self.content,
        })
    }
}

/// Caller identity and ambient execution context verified by the host transport (`ADR 0005`).
///
/// Origin: Session-scoped (`/mcp/<sessionId>`) and branch-scoped (`/mcp/<sessionId>/branches/<branchId>`)
/// MCP endpoints introduced in Desktop & Mobile.
/// Purpose / invariant: Carries server-verified caller provenance so `PolyglotMcpServer` can enforce
/// branch nesting guardrails, cycle/self-dispatch prevention, and implicit `bypassPermissions` inheritance
/// without trusting spoofable tool arguments.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpCallContext {
    /// Local node ID of the host executing this MCP router (e.g. `"desktop-local"` or `"android-local"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_node_id: Option<String>,
    /// Verified calling session ID derived from the scoped MCP endpoint path or header.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_session_id: Option<String>,
    /// Verified calling side-branch ID when invoked from a branch-scoped MCP endpoint (`ADR 0007`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_branch_id: Option<String>,
    /// Calling session's current `bypassPermissions` setting used as the inheritance source and
    /// privilege-escalation ceiling for session creation (`ADR 0005`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_bypass_permissions: Option<bool>,
    /// True when the calling context is a read-only side branch (`ADR 0007`), causing mutating
    /// tools (except `polyglot_branch_return`) to fail closed at the MCP router layer.
    #[serde(default)]
    pub caller_read_only: bool,
    /// Upstream delegation chain propagated across cross-session / cross-device hops.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegation_chain: Vec<String>,
}

/// Resolved target node routing classification derived by `PolyglotMcpServer` (`ADR 0005`).
///
/// Origin: Cross-device `nodeId` parameter shared by Desktop, Mobile, and Cloud Relay Hub.
/// Purpose / invariant: Distinguishes local execution, explicit remote node forwarding, and
/// fan-out across all online nodes (`nodeId: "all"` on `polyglot_list_sessions` / `polyglot_search_sessions`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum McpTargetRoute {
    /// Execute against the host's local node (when `nodeId` is omitted or equals `ctx.local_node_id`).
    Local,
    /// Forward to a specific remote peer node via Relay Hub (`node.mcp.call`).
    RemoteNode { node_id: String },
    /// Aggregate across local + all online remote nodes (`nodeId == "all"`).
    AllNodes,
}

/// Pre-validated, normalized core tool invocation handed to [`crate::mcp::McpCoreDelegate`] (`ADR 0005`).
///
/// Origin: `PolyglotMcpServer::handle_value` core routing pipeline.
/// Purpose / invariant: Guarantees `tool_name` is canonical (legacy aliases resolved), `arguments`
/// passed JSON Schema validation, `route` is pre-classified, `effective_bypass_permissions` is
/// resolved for session creation, and when forwarding to [`McpTargetRoute::RemoteNode`] the
/// resolved `bypassPermissions` value is materialized into `arguments` so remote nodes do not drop
/// caller inheritance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpCoreInvocation {
    /// Canonical core tool name (e.g. `"polyglot_send_to_session"`).
    pub tool_name: String,
    /// Normalized JSON object arguments (`nodeId` preserved as validated).
    pub arguments: Map<String, Value>,
    /// Pre-classified target node route derived from `arguments["nodeId"]` and `ctx.local_node_id`.
    pub route: McpTargetRoute,
    /// For `polyglot_send_to_session` (when `sessionId` is omitted) and `polyglot_create_session`,
    /// the resolved effective `bypassPermissions` boolean after applying explicit override or caller inheritance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_bypass_permissions: Option<bool>,
}

/// JSON-RPC 2.0 error object (`ADR 0005`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcErrorObject {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

/// JSON-RPC 2.0 response frame returned by [`crate::mcp::PolyglotMcpServer`] (`ADR 0005`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcErrorObject>,
}

impl JsonRpcResponse {
    /// Builds a JSON-RPC 2.0 success response.
    pub fn ok(id: Value, result: Value) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            result: Some(result),
            error: None,
        }
    }

    /// Builds a JSON-RPC 2.0 error response.
    pub fn err(id: Value, code: i64, message: impl Into<String>, data: Option<Value>) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            result: None,
            error: Some(JsonRpcErrorObject {
                code,
                message: message.into(),
                data,
            }),
        }
    }
}

/// Outcome of routing a raw JSON-RPC payload through [`crate::mcp::PolyglotMcpServer`] (`ADR 0005`).
///
/// Origin: Streamable HTTP MCP transport contract (notifications return HTTP 202 with empty body).
/// Purpose / invariant: Distinguishes JSON-RPC notifications (no `id`) from request-response turns.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum McpDispatchOutcome {
    /// Input was a valid JSON-RPC notification (no `id` field) or empty keepalive body; return HTTP 202 Accepted.
    NotificationAccepted,
    /// Input produced a JSON-RPC 2.0 response frame to serialize back to the client.
    Response(JsonRpcResponse),
}

/// Independent specification for the built-in `polyglot_plan` MCP server (`update_plan`)
/// (`ADR 0005`, `PLG-77`).
///
/// Origin: Unifies Desktop `PolyglotPlanMcpServer` and Mobile `PdaMcpServer` (`/plan`) schemas
/// under the Rust Single Source of Truth while keeping `polyglot_plan` strictly separate from
/// `polyglot_app` so side branches continue stripping `polyglot_plan` cleanly.
/// Purpose / invariant: Exposes the canonical server name, tool name, plan protocol instruction,
/// and `update_plan` tool schema with zero HTTP listener or persistence coupling.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpPlanServerSpec {
    /// Canonical MCP server name (`"polyglot_plan"`).
    pub server_name: String,
    /// Canonical tool name (`"update_plan"`).
    pub tool_name: String,
    /// Canonical `polyglot_plan` system prompt instruction (`planProtocolInstruction`).
    pub instructions: String,
    /// Canonical tool definitions advertised by `polyglot_plan` `tools/list` (`[update_plan]`).
    pub tools: Vec<McpToolDefinition>,
}

/// Serializable snapshot of the canonical `polyglot_app` and `polyglot_plan` MCP protocol
/// specification (`ADR 0005`, `PLG-77`).
///
/// Origin: FFI/SDK export (`acpd_mcp_protocol_spec_json`) enabling Desktop, Mobile, and Web hosts
/// to consume the Rust Single Source of Truth directly without hand-copying schemas or instructions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpProtocolSpec {
    /// Canonical MCP server name (`"polyglot_app"`).
    pub server_name: String,
    /// Default MCP protocol version advertised during `initialize`.
    pub default_protocol_version: String,
    /// Authoritative `initialize.instructions` document (Async-First dispatch, permission symmetry, JSON examples).
    pub instructions: String,
    /// Canonical cross-platform core tool definitions (19 tools).
    pub core_tools: Vec<McpToolDefinition>,
    /// Opt-in standard host extension tool definitions keyed by canonical tool name.
    pub standard_extension_tools: BTreeMap<String, McpToolDefinition>,
    /// Independent `polyglot_plan` MCP server specification (`update_plan` tool and instructions).
    #[serde(default)]
    pub plan_server: McpPlanServerSpec,
    /// Standard `planProtocolInstruction` system prompt text aligned across Desktop and Mobile.
    #[serde(default)]
    pub plan_protocol_instruction: String,
    /// Standard `mainlineBranchSystemInstruction` template aligned across Desktop and Mobile.
    #[serde(default)]
    pub mainline_branch_system_instruction: String,
}

/// Structured validation failure returned by [`validate_tool_arguments`] (`ADR 0005`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArgumentValidationError {
    /// Dotted or top-level argument field name that failed validation.
    pub field: String,
    /// Human- and agent-readable explanation of the constraint violation.
    pub message: String,
}

impl std::fmt::Display for ArgumentValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "argument \"{}\": {}", self.field, self.message)
    }
}

/// Deterministically validates a `tools/call` arguments object against a tool's JSON Schema (`ADR 0005`).
///
/// Enforces:
/// - `required` properties exist and are non-null (and non-blank when typed as `"string"` with `minLength >= 1`),
/// - `additionalProperties: false` before optional `null` skipping so undeclared keys cannot sneak past with `null`,
/// - JSON primitive & container types (`string`, `boolean`, `integer`, `number`, `array`, `object`),
/// - `enum` membership, `oneOf` / `anyOf` branches, nested `object` properties, and array `items`,
/// - `minLength` / `maxLength`, numeric `minimum` / `maximum` (across `i64`, `u64`, and floating-point JSON numbers),
///   and `minItems` / `maxItems`.
pub fn validate_tool_arguments(
    schema: &Value,
    args: &Map<String, Value>,
) -> Result<(), ArgumentValidationError> {
    validate_object_arguments(None, schema, args)
}

fn validate_object_arguments(
    prefix: Option<&str>,
    schema: &Value,
    args: &Map<String, Value>,
) -> Result<(), ArgumentValidationError> {
    let qualify = |key: &str| match prefix {
        Some(p) => format!("{p}.{key}"),
        None => key.to_string(),
    };

    if let Some(required) = schema.get("required").and_then(Value::as_array) {
        for req_name in required.iter().filter_map(Value::as_str) {
            match args.get(req_name) {
                None | Some(Value::Null) => {
                    return Err(ArgumentValidationError {
                        field: qualify(req_name),
                        message: "missing required argument".to_string(),
                    });
                }
                Some(_) => {}
            }
        }
    }

    let properties = schema.get("properties").and_then(Value::as_object);
    let disallow_additional =
        schema.get("additionalProperties").and_then(Value::as_bool) == Some(false);

    for (key, value) in args {
        let Some(prop_schema) = properties.and_then(|p| p.get(key)) else {
            if disallow_additional {
                return Err(ArgumentValidationError {
                    field: qualify(key),
                    message: "unexpected argument not declared in inputSchema".to_string(),
                });
            }
            continue;
        };
        if value.is_null() {
            continue;
        }
        let qualified = qualify(key);
        validate_property_value(&qualified, prop_schema, value)?;
    }

    Ok(())
}

fn json_number_as_exact_i128(value: &Value) -> Option<i128> {
    value
        .as_i64()
        .map(i128::from)
        .or_else(|| value.as_u64().map(i128::from))
}

fn compare_json_numbers(lhs: &Value, rhs: &Value) -> Option<std::cmp::Ordering> {
    if let (Some(a), Some(b)) = (
        json_number_as_exact_i128(lhs),
        json_number_as_exact_i128(rhs),
    ) {
        return Some(a.cmp(&b));
    }
    let a = lhs.as_f64()?;
    let b = rhs.as_f64()?;
    a.partial_cmp(&b)
}

fn validate_property_value(
    field: &str,
    schema: &Value,
    value: &Value,
) -> Result<(), ArgumentValidationError> {
    if let Some(branches) = schema.get("oneOf").and_then(Value::as_array) {
        let matches = branches
            .iter()
            .filter(|branch| validate_property_value(field, branch, value).is_ok())
            .count();
        if matches != 1 {
            return Err(ArgumentValidationError {
                field: field.to_string(),
                message: "value does not match any allowed schema variant".to_string(),
            });
        }
    }

    if let Some(branches) = schema.get("anyOf").and_then(Value::as_array) {
        if !branches
            .iter()
            .any(|branch| validate_property_value(field, branch, value).is_ok())
        {
            return Err(ArgumentValidationError {
                field: field.to_string(),
                message: "value does not match any allowed schema variant".to_string(),
            });
        }
    }

    if let Some(expected_type) = schema.get("type").and_then(Value::as_str) {
        let valid = match expected_type {
            "string" => value.is_string(),
            "boolean" => value.is_boolean(),
            "integer" => {
                value.is_i64()
                    || value.is_u64()
                    || value
                        .as_f64()
                        .is_some_and(|f| f.is_finite() && f.fract() == 0.0)
            }
            "number" => value.as_f64().is_some_and(f64::is_finite),
            "array" => value.is_array(),
            "object" => value.is_object(),
            _ => true,
        };
        if !valid {
            return Err(ArgumentValidationError {
                field: field.to_string(),
                message: format!("expected type \"{expected_type}\""),
            });
        }
    }

    if let Some(allowed) = schema.get("enum").and_then(Value::as_array) {
        if !allowed.iter().any(|candidate| candidate == value) {
            let formatted: Vec<String> = allowed.iter().map(Value::to_string).collect();
            return Err(ArgumentValidationError {
                field: field.to_string(),
                message: format!("must be one of [{}]", formatted.join(", ")),
            });
        }
    }

    if let Some(s) = value.as_str() {
        if let Some(min_len) = schema.get("minLength").and_then(Value::as_u64) {
            if (s.trim().chars().count() as u64) < min_len {
                return Err(ArgumentValidationError {
                    field: field.to_string(),
                    message: format!("must be a non-empty string (minLength {min_len})"),
                });
            }
        }
        if let Some(max_len) = schema.get("maxLength").and_then(Value::as_u64) {
            if (s.chars().count() as u64) > max_len {
                return Err(ArgumentValidationError {
                    field: field.to_string(),
                    message: format!("exceeds maximum length of {max_len} characters"),
                });
            }
        }
    }

    if value.is_number() {
        if let Some(min_val) = schema.get("minimum") {
            match compare_json_numbers(value, min_val) {
                Some(std::cmp::Ordering::Less) | None => {
                    return Err(ArgumentValidationError {
                        field: field.to_string(),
                        message: format!("value {value} is below minimum {min_val}"),
                    });
                }
                Some(_) => {}
            }
        }
        if let Some(max_val) = schema.get("maximum") {
            match compare_json_numbers(value, max_val) {
                Some(std::cmp::Ordering::Greater) | None => {
                    return Err(ArgumentValidationError {
                        field: field.to_string(),
                        message: format!("value {value} exceeds maximum {max_val}"),
                    });
                }
                Some(_) => {}
            }
        }
    }

    if let Some(arr) = value.as_array() {
        if let Some(min_items) = schema.get("minItems").and_then(Value::as_u64) {
            if (arr.len() as u64) < min_items {
                return Err(ArgumentValidationError {
                    field: field.to_string(),
                    message: format!("expected at least {min_items} item(s), got {}", arr.len()),
                });
            }
        }
        if let Some(max_items) = schema.get("maxItems").and_then(Value::as_u64) {
            if (arr.len() as u64) > max_items {
                return Err(ArgumentValidationError {
                    field: field.to_string(),
                    message: format!("expected at most {max_items} item(s), got {}", arr.len()),
                });
            }
        }
        if let Some(item_schema) = schema.get("items").filter(|s| s.is_object()) {
            for (idx, item) in arr.iter().enumerate() {
                let item_field = format!("{field}[{idx}]");
                validate_property_value(&item_field, item_schema, item)?;
            }
        }
    }

    if let Some(obj) = value.as_object() {
        if schema.get("properties").is_some()
            || schema.get("required").is_some()
            || schema.get("additionalProperties").is_some()
        {
            validate_object_arguments(Some(field), schema, obj)?;
        }
    }

    Ok(())
}
