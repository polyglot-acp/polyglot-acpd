//! Unified standard `polyglot_app` MCP protocol specification, schema registry, argument
//! validator, pluggable host extension capability bridge, and transport-agnostic JSON-RPC 2.0
//! router (`ADR 0005`).
//!
//! - **Upstream callers:** `acpd-ffi`, `acpd-daemon`, Desktop (`polyglot/app`), Mobile
//!   (`polyglot-mobile`), Web/Cloud hosts, `runtime::prompt`, and contract tests.
//! - **Downstream callees:** `config::McpProtocolConfig`, `serde`/`serde_json`, and host-supplied
//!   [`McpCoreDelegate`] / [`HostExtensionBridge`] implementations.

pub mod delegate;
pub mod extensions;
pub mod registry;
pub mod router;
pub mod types;

pub use delegate::{BoxMcpFuture, HostExtensionBridge, McpCoreDelegate, NoopHostExtensionBridge};
pub use extensions::{
    cot_visibility_extension_tool, standard_extension_tool_catalog,
    taxonomy_catalog_extension_tool, taxonomy_compact_extension_tool, taxonomy_extension_tools,
    taxonomy_file_session_extension_tool, taxonomy_list_sessions_extension_tool,
    taxonomy_upsert_folder_extension_tool, ui_mode_extension_tool, TOOL_SET_COT_VISIBILITY,
    TOOL_SET_UI_MODE, TOOL_TAXONOMY_CATALOG, TOOL_TAXONOMY_COMPACT, TOOL_TAXONOMY_FILE_SESSION,
    TOOL_TAXONOMY_LIST_SESSIONS, TOOL_TAXONOMY_UPSERT_FOLDER,
};
pub use registry::{
    build_core_tool_definitions, build_initialize_instructions, build_protocol_spec,
    resolve_canonical_core_tool_name, resolve_implicit_bypass_permissions,
    resolve_session_bypass_permissions, BypassPermissionEscalationError, McpRegistryError,
    McpToolRegistry, CORE_TOOL_NAMES, SHARED_SESSION_CREATION_PARAMS,
};
pub use router::{normalize_core_arguments, PolyglotMcpServer};
pub use types::{
    validate_tool_arguments, ArgumentValidationError, JsonRpcErrorObject, JsonRpcResponse,
    McpCallContext, McpContentBlock, McpCoreInvocation, McpDispatchOutcome, McpProtocolSpec,
    McpTargetRoute, McpToolAnnotations, McpToolDefinition, McpToolResult, JSONRPC_INTERNAL_ERROR,
    JSONRPC_INVALID_PARAMS, JSONRPC_INVALID_REQUEST, JSONRPC_METHOD_NOT_FOUND, JSONRPC_PARSE_ERROR,
    POLYGLOT_APP_MCP_SERVER_NAME,
};
