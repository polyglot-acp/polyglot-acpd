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
pub mod keyring_bridge;
pub mod registry;
pub mod router;
pub mod types;

pub use delegate::{
    BoxMcpFuture, CompositeHostExtensionBridge, HostExtensionBridge, McpCoreDelegate,
    NoopHostExtensionBridge,
};
pub use extensions::{
    cot_visibility_extension_tool, external_mcp_additional_instructions,
    external_mcp_configure_extension_tool, external_mcp_extension_tools,
    external_mcp_extension_tools_with_config, kb_extension_tools, standard_extension_tool_catalog,
    standard_extension_tool_catalog_with_config, taxonomy_extension_tools, ui_mode_extension_tool,
    TOOL_EXTERNAL_MCP_CALL, TOOL_EXTERNAL_MCP_CONFIGURE, TOOL_EXTERNAL_MCP_SEARCH,
    TOOL_KB_CONSOLIDATE, TOOL_KB_CRYSTALLIZE, TOOL_KB_LINK_EDGE, TOOL_KB_READ, TOOL_KB_SEARCH,
    TOOL_SET_COT_VISIBILITY, TOOL_SET_UI_MODE, TOOL_TAXONOMY_CATALOG, TOOL_TAXONOMY_COMPACT,
    TOOL_TAXONOMY_FILE_SESSION, TOOL_TAXONOMY_LIST_SESSIONS, TOOL_TAXONOMY_UPSERT_FOLDER,
};
pub use keyring_bridge::{
    DenyAllApprovalProvider, ExternalMcpApprovalDecision, ExternalMcpApprovalProvider,
    ExternalMcpAuthMode, ExternalMcpConfigureHandler, ExternalMcpConfigureRequest,
    ExternalMcpConnectorPolicy, ExternalMcpDataTransport, KeyringApprovalChallenge,
    KeyringCallerContext, KeyringExternalMcpBridge, SyncCallbackKeyringDataTransport,
    UdsKeyringDataTransport, KEYRING_DATA_PLANE, KEYRING_OP_EXTERNAL_MCP_CALL,
    KEYRING_OP_EXTERNAL_MCP_SEARCH, KEYRING_PROTOCOL_VERSION,
};
pub use registry::{
    build_core_tool_definitions, build_initialize_instructions,
    build_mainline_branch_system_instruction, build_plan_server_spec, build_plan_tool_definition,
    build_protocol_spec, is_disabling_reasoning_effort, resolve_canonical_core_tool_name,
    resolve_implicit_bypass_permissions, resolve_session_bypass_permissions,
    validate_plan_tool_arguments, BypassPermissionEscalationError, McpRegistryError,
    McpToolRegistry, CORE_TOOL_NAMES, MAINLINE_BRANCH_SYSTEM_INSTRUCTION_TEMPLATE,
    PLAN_PROTOCOL_INSTRUCTION, SHARED_SESSION_CREATION_PARAMS, TOOL_SET_REASONING_EFFORT,
};
pub use router::{normalize_core_arguments, PolyglotMcpServer};
pub use types::{
    validate_tool_arguments, ArgumentValidationError, JsonRpcErrorObject, JsonRpcResponse,
    McpCallContext, McpContentBlock, McpCoreInvocation, McpDispatchOutcome, McpPlanServerSpec,
    McpProtocolSpec, McpTargetRoute, McpToolAnnotations, McpToolDefinition, McpToolResult,
    JSONRPC_INTERNAL_ERROR, JSONRPC_INVALID_PARAMS, JSONRPC_INVALID_REQUEST,
    JSONRPC_METHOD_NOT_FOUND, JSONRPC_PARSE_ERROR, POLYGLOT_APP_MCP_SERVER_NAME,
    POLYGLOT_PLAN_MCP_SERVER_NAME, TOOL_UPDATE_PLAN,
};
