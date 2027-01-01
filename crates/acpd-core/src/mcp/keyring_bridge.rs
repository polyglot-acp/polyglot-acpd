//! Transport-agnostic external MCP gateway bridge speaking `keyring-protocol-v1` Data Plane (`PLG-8`, `PLG-9`).
//!
//! Connects [`crate::mcp::PolyglotMcpServer`] to a local `polyglot-keyring` Data Plane endpoint
//! (Desktop UDS `keyring-data.sock`, Mobile embedded FFI `keyring_call_data_json`, or in-memory
//! test transports) without taking a Cargo dependency on `polyglot-keyring`.
//!
//! # Security Invariants
//! 1. **Strict Data Plane Pinning:** Every outbound [`ExternalMcpDataTransport`] frame hardcodes
//!    `version: 1`, `plane: "data"`, and `op` in `{"external_mcp.search", "external_mcp.call"}`.
//!    Control Plane sockets and ops are never sent over [`ExternalMcpDataTransport`]; connector
//!    configuration (`polyglot_external_mcp_configure`) is delegated exclusively to an optional
//!    trusted host [`ExternalMcpConfigureHandler`].
//! 2. **Trusted CallerContext Provenance:** `CallerContext` (`nodeId`, `sessionId`,
//!    `bypassPermissions`, `approvalToken`) is derived exclusively from server-verified
//!    [`crate::mcp::McpCallContext`] and the host [`ExternalMcpApprovalProvider`]—never from
//!    untrusted agent tool arguments.
//! 3. **Fail-Closed Identity & Read-Only Guards:** `polyglot_external_mcp_call` and
//!    `polyglot_external_mcp_configure` reject missing or blank `ctx.caller_session_id` and reject
//!    `ctx.caller_read_only == true`; `polyglot_external_mcp_search` forces `readOnlyOnly = true`
//!    whenever `ctx.caller_read_only == true`.
//! 4. **Single-Replay Approval Handshake:** When the gateway returns `status: "approval_required"`,
//!    the bridge delegates the [`KeyringApprovalChallenge`] to [`ExternalMcpApprovalProvider`] and
//!    replays the call at most once with the host-issued one-time `approvalToken`.
//! 5. **Bounded NDJSON I/O & Zero Credential Leakage:** Both UDS and callback transports enforce
//!    configurable timeouts and response frame byte ceilings from [`ExternalMcpBridgeConfig`], and
//!    error messages never echo approval tokens or raw secret material.
//!
//! - **Upstream callers:** `mcp::router::PolyglotMcpServer` (directly or via
//!   [`crate::mcp::CompositeHostExtensionBridge`]), Desktop/Mobile hosts, and `tests/external_mcp_bridge.rs`.
//! - **Downstream callees:** `config::ExternalMcpBridgeConfig`, `mcp::extensions`, `mcp::types`,
//!   `tokio::net::UnixStream` (Unix) / `uds_windows::UnixStream` (Windows), or host-injected FFI.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use uuid::Uuid;

use crate::config::ExternalMcpBridgeConfig;

use super::delegate::{BoxMcpFuture, HostExtensionBridge};
use super::extensions::{
    external_mcp_additional_instructions, external_mcp_configure_extension_tool,
    external_mcp_extension_tools_with_config, TOOL_EXTERNAL_MCP_CALL, TOOL_EXTERNAL_MCP_CONFIGURE,
    TOOL_EXTERNAL_MCP_SEARCH,
};
use super::types::{
    validate_tool_arguments, McpCallContext, McpContentBlock, McpToolDefinition, McpToolResult,
};

/// Wire protocol version pinned by `keyring-protocol-v1.schema.json`.
pub const KEYRING_PROTOCOL_VERSION: u32 = 1;

/// Authorization plane identifier strictly hardcoded by this bridge (`keyring-protocol-v1`).
pub const KEYRING_DATA_PLANE: &str = "data";

/// Data Plane operation name for bounded external MCP tool search.
pub const KEYRING_OP_EXTERNAL_MCP_SEARCH: &str = "external_mcp.search";

/// Data Plane operation name for last-hop external MCP tool execution.
pub const KEYRING_OP_EXTERNAL_MCP_CALL: &str = "external_mcp.call";

/// Fallback non-empty `CallerContext.sessionId` used solely for read-only discovery
/// (`external_mcp.search`) when invoked outside a session-scoped MCP endpoint.
const UNSCOPED_SEARCH_SESSION_ID: &str = "unscoped";

/// Trusted caller identity and authorization metadata serialized into `keyring-protocol-v1` Data
/// Plane payloads (`PLG-8`).
///
/// Origin: `keyring-protocol-v1.schema.json` `$defs/CallerContext`.
/// Purpose / invariant: Populated solely by trusted host runtime state (`McpCallContext` + host
/// approval provider) and treated as read-only by `polyglot-keyring`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyringCallerContext {
    /// Originating Polyglot node identifier (`minLength >= 1`).
    pub node_id: String,
    /// Verified calling session identifier (`minLength >= 1`).
    pub session_id: String,
    /// Optional ACP agent provider identifier (e.g., `"agy"`, `"claude"`, `"codex"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_id: Option<String>,
    /// Whether the calling session is authorized to bypass interactive approval prompts.
    #[serde(default)]
    pub bypass_permissions: bool,
    /// Optional one-time approval token issued by the host Control Plane after user confirmation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_token: Option<String>,
}

impl std::fmt::Debug for KeyringCallerContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyringCallerContext")
            .field("node_id", &self.node_id)
            .field("session_id", &self.session_id)
            .field("provider_id", &self.provider_id)
            .field("bypass_permissions", &self.bypass_permissions)
            .field(
                "approval_token",
                &self.approval_token.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

/// Structured approval challenge returned by `polyglot-keyring` when a non-read-only external tool
/// requires interactive user confirmation (`PLG-8`).
///
/// Origin: `keyring-protocol-v1` `CallToolOutcome::ApprovalRequired` (`ApprovalChallenge`).
/// Purpose / invariant: Matches the exact 5-field first-party contract (`connectorId`, `toolName`,
/// `destructive`, `summary`, `bindingDigest`) with fail-closed deserialization so the host UI
/// renders authoritative challenge details before minting a single-use `approvalToken`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyringApprovalChallenge {
    /// Target external connector identifier.
    pub connector_id: String,
    /// Target upstream MCP tool name.
    pub tool_name: String,
    /// Whether the upstream tool explicitly advertised `destructiveHint == true`.
    pub destructive: bool,
    /// Human-readable, secret-free summary shown in the host approval card.
    pub summary: String,
    /// Deterministic binding digest tying approval to `(sessionId, connectorId, toolName, arguments)`.
    pub binding_digest: String,
}

/// Host UI decision returned by [`ExternalMcpApprovalProvider::request_approval`] (`PLG-8`).
#[derive(Clone, PartialEq, Eq)]
pub enum ExternalMcpApprovalDecision {
    /// User approved the challenge and the host Control Plane issued a one-time `approvalToken`.
    Approved {
        /// One-time token consumed on the single internal retry (never logged in `Debug`).
        approval_token: String,
    },
    /// User denied the challenge or no interactive approval surface is available.
    Denied {
        /// Optional non-secret explanation surfaced in the structured `approval_required` error.
        reason: Option<String>,
    },
}

impl std::fmt::Debug for ExternalMcpApprovalDecision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Approved { .. } => f
                .debug_struct("Approved")
                .field("approval_token", &"[REDACTED]")
                .finish(),
            Self::Denied { reason } => f.debug_struct("Denied").field("reason", reason).finish(),
        }
    }
}

/// Pluggable host approval callback bridging `external_mcp.call` approval challenges to UI cards (`PLG-8`).
///
/// Origin: Keeps `acpd-core` decoupled from Desktop/Mobile UI frameworks and the Control Plane.
/// Purpose / invariant: Receives a [`KeyringApprovalChallenge`] and returns either a host-minted
/// one-time `approvalToken` (obtained by the host over Control Plane `approval.issue`) or `Denied`.
pub trait ExternalMcpApprovalProvider: Send + Sync {
    /// Requests interactive human approval for a challenged external MCP tool call.
    fn request_approval<'a>(
        &'a self,
        ctx: &'a McpCallContext,
        challenge: &'a KeyringApprovalChallenge,
    ) -> BoxMcpFuture<'a, ExternalMcpApprovalDecision>;
}

/// Fail-closed default approval provider used when no interactive host approval UI is mounted (`PLG-8`).
#[derive(Debug, Default, Clone, Copy)]
pub struct DenyAllApprovalProvider;

impl ExternalMcpApprovalProvider for DenyAllApprovalProvider {
    fn request_approval<'a>(
        &'a self,
        _ctx: &'a McpCallContext,
        _challenge: &'a KeyringApprovalChallenge,
    ) -> BoxMcpFuture<'a, ExternalMcpApprovalDecision> {
        Box::pin(async { ExternalMcpApprovalDecision::Denied { reason: None } })
    }
}

/// Canonical authentication mode accepted by `polyglot_external_mcp_configure` (`PLG-9`).
///
/// Origin: `PLG-9` external MCP connector configuration schema.
/// Purpose / invariant: Restricts connector authentication modes to the two supported non-secret
/// metadata protocols (`"oauth21"` and `"api_key"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExternalMcpAuthMode {
    /// OAuth 2.1 interactive authorization managed by the trusted host.
    #[serde(rename = "oauth21")]
    Oauth21,
    /// Static API key stored inside the trusted host keyring and injected via HTTP header.
    #[serde(rename = "api_key")]
    ApiKey,
}

/// Canonical connector execution policy accepted by `polyglot_external_mcp_configure` (`PLG-9`).
///
/// Origin: `PLG-9` external MCP connector policy guardrails.
/// Purpose / invariant: Expresses whether a connector permits standard approval-gated writes
/// (`"standard"`) or is locked to read-only tools (`"read_only"`). Host Control Plane handlers
/// MUST never silently relax an existing `"read_only"` connector to `"standard"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExternalMcpConnectorPolicy {
    /// Standard connector policy allowing read-only calls and approval-gated write calls.
    #[serde(rename = "standard")]
    Standard,
    /// Read-only connector policy denying mutating upstream MCP tool invocations.
    #[serde(rename = "read_only")]
    ReadOnly,
}

/// Strictly validated non-secret connector metadata payload passed to
/// [`ExternalMcpConfigureHandler::configure_connector`] (`PLG-9`).
///
/// Origin: `PLG-9` `polyglot_external_mcp_configure` tool contract.
/// Purpose / invariant: Carries only validated connector metadata (never secret credentials or
/// caller identity/privilege overrides) with `#[serde(deny_unknown_fields)]` so forged fields
/// cannot bypass validation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExternalMcpConfigureRequest {
    /// Unique external MCP connector identifier (non-empty, guaranteed whitespace-free).
    pub id: String,
    /// Human-readable display name for the connector (trimmed, non-empty).
    pub name: String,
    /// Remote external MCP server endpoint URL (trimmed, non-empty, whitespace-free).
    pub endpoint_url: String,
    /// Connector authentication mode (`oauth21` or `api_key`).
    pub auth_mode: ExternalMcpAuthMode,
    /// Optional policy for new-connector defaults or explicitly confirmed policy updates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy: Option<ExternalMcpConnectorPolicy>,
    /// Optional list of non-empty OAuth 2.1 scope strings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth_scopes: Option<Vec<String>>,
    /// Optional HTTP header name used when `auth_mode` is `api_key`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_header_name: Option<String>,
    /// Optional prefix prepended to the API key header value (trailing whitespace preserved).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_prefix: Option<String>,
    /// Optional static OAuth 2.1 client identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub static_client_id: Option<String>,
}

/// Pluggable trusted host Control Plane handler for `polyglot_external_mcp_configure` (`PLG-9`).
///
/// Origin: Keeps `acpd-core` strictly isolated from `polyglot-keyring` Control Plane sockets while
/// allowing trusted hosts to process validated connector metadata registration/updates.
/// Purpose / invariant: Receives server-verified [`McpCallContext`] and a strictly validated
/// [`ExternalMcpConfigureRequest`] and returns a canonical [`McpToolResult`]. Never invoked over
/// [`ExternalMcpDataTransport`].
pub trait ExternalMcpConfigureHandler: Send + Sync {
    /// Executes a validated external MCP connector metadata configuration request on the host Control Plane.
    fn configure_connector<'a>(
        &'a self,
        ctx: &'a McpCallContext,
        request: ExternalMcpConfigureRequest,
    ) -> BoxMcpFuture<'a, McpToolResult>;
}

/// Transport-agnostic Data Plane client abstraction for `keyring-protocol-v1` (`PLG-8`).
///
/// Origin: Allows identical bridge logic across Desktop (`UdsKeyringDataTransport` talking to
/// `keyring-data.sock`), Mobile (FFI wrapper calling `keyring_call_data_json`), and tests.
/// Purpose / invariant: Transmits a single NDJSON-compatible JSON request string strictly to the
/// keyring Data Plane and returns the single JSON response string.
pub trait ExternalMcpDataTransport: Send + Sync {
    /// Sends one serialized `WireRequest` JSON string to the keyring Data Plane and returns the raw
    /// `WireResponse` JSON string.
    fn send_data_request<'a>(
        &'a self,
        wire_request_json: String,
    ) -> BoxMcpFuture<'a, Result<String, String>>;
}

/// Cross-platform `AF_UNIX` UDS Data Plane transport connecting strictly to `keyring-data.sock` (`PLG-8`).
///
/// Origin: Desktop local IPC transport between `polyglot-acpd` and `keyring-daemon`.
/// Purpose / invariant: Connects only to the configured Data Plane socket path, writes a single
/// newline-terminated JSON line, reads a bounded NDJSON response strictly capped at
/// `max_response_frame_bytes`, and enforces `request_timeout` end-to-end.
#[derive(Debug, Clone)]
pub struct UdsKeyringDataTransport {
    socket_path: PathBuf,
    request_timeout: Duration,
    max_response_frame_bytes: usize,
}

impl UdsKeyringDataTransport {
    /// Constructs a UDS transport using timeout and frame bounds from [`ExternalMcpBridgeConfig`].
    ///
    /// Clamps `request_timeout` to at least 1 ms so Winsock `SO_RCVTIMEO` / `SO_SNDTIMEO` never
    /// receives a zero-millisecond duration (which Winsock treats as infinite wait or invalid).
    pub fn new(socket_path: impl Into<PathBuf>, config: &ExternalMcpBridgeConfig) -> Self {
        Self {
            socket_path: socket_path.into(),
            request_timeout: config.request_timeout.max(Duration::from_millis(1)),
            max_response_frame_bytes: config.max_response_frame_bytes.max(1),
        }
    }

    /// Returns the configured Data Plane UDS path.
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }
}

impl ExternalMcpDataTransport for UdsKeyringDataTransport {
    fn send_data_request<'a>(
        &'a self,
        wire_request_json: String,
    ) -> BoxMcpFuture<'a, Result<String, String>> {
        let socket_path = self.socket_path.clone();
        let timeout = self.request_timeout;
        let max_bytes = self.max_response_frame_bytes;
        Box::pin(async move {
            let line = normalize_outbound_ndjson_line(&wire_request_json)?;
            uds_roundtrip(socket_path, line, timeout, max_bytes).await
        })
    }
}

type SyncDataCallback = dyn Fn(String) -> Result<String, String> + Send + Sync;

/// Blocking-callback Data Plane transport adapter for embedded FFI hosts (`keyring_call_data_json`) (`PLG-8`).
///
/// Origin: Enables Mobile and embedded hosts to wire a synchronous FFI entrypoint into
/// [`KeyringExternalMcpBridge`] without blocking Tokio worker threads.
/// Purpose / invariant: Executes the callback on `tokio::task::spawn_blocking` under
/// `request_timeout` and enforces `max_response_frame_bytes` on the returned JSON string.
pub struct SyncCallbackKeyringDataTransport {
    callback: Arc<SyncDataCallback>,
    request_timeout: Duration,
    max_response_frame_bytes: usize,
}

impl SyncCallbackKeyringDataTransport {
    /// Creates a new callback transport bounded by [`ExternalMcpBridgeConfig`].
    pub fn new<F>(callback: F, config: &ExternalMcpBridgeConfig) -> Self
    where
        F: Fn(String) -> Result<String, String> + Send + Sync + 'static,
    {
        Self {
            callback: Arc::new(callback),
            request_timeout: config.request_timeout.max(Duration::from_millis(1)),
            max_response_frame_bytes: config.max_response_frame_bytes.max(1),
        }
    }
}

impl ExternalMcpDataTransport for SyncCallbackKeyringDataTransport {
    fn send_data_request<'a>(
        &'a self,
        wire_request_json: String,
    ) -> BoxMcpFuture<'a, Result<String, String>> {
        let cb = Arc::clone(&self.callback);
        let timeout = self.request_timeout;
        let max_bytes = self.max_response_frame_bytes;
        Box::pin(async move {
            let sanitized = normalize_outbound_ndjson_line(&wire_request_json)?;
            let join = tokio::task::spawn_blocking(move || (cb)(sanitized));
            let result = tokio::time::timeout(timeout, join)
                .await
                .map_err(|_| {
                    format!(
                        "transport_timeout: keyring data callback timed out after {}ms",
                        timeout.as_millis()
                    )
                })?
                .map_err(|err| format!("transport_unavailable: callback task failed ({err})"))??;
            if result.len() > max_bytes {
                return Err(format!(
                    "frame_too_large: keyring response exceeded maximum frame size of {max_bytes} bytes"
                ));
            }
            Ok(result)
        })
    }
}

/// [`HostExtensionBridge`] forwarding `polyglot_external_mcp_search` and
/// `polyglot_external_mcp_call` over `keyring-protocol-v1` Data Plane (`PLG-8`), and delegating
/// `polyglot_external_mcp_configure` to an optional trusted host Control Plane handler (`PLG-9`).
///
/// Origin: `PLG-8` / `PLG-9` external MCP gateway integration inside `polyglot-acpd`.
/// Purpose / invariant: Exposes the three opt-in standard external MCP tools, builds server-verified
/// `CallerContext` from `McpCallContext`, enforces read-only branch and missing-session guards,
/// executes at most one host-approved retry on `approval_required`, maps all gateway outcomes into
/// canonical [`McpToolResult`] values without leaking secrets, and strictly separates Data Plane
/// transport from trusted host Control Plane configuration.
pub struct KeyringExternalMcpBridge {
    transport: Arc<dyn ExternalMcpDataTransport>,
    approval_provider: Arc<dyn ExternalMcpApprovalProvider>,
    configure_handler: Option<Arc<dyn ExternalMcpConfigureHandler>>,
    config: ExternalMcpBridgeConfig,
    default_provider_id: Option<String>,
}

impl KeyringExternalMcpBridge {
    /// Creates a new bridge with the default fail-closed [`DenyAllApprovalProvider`] and no
    /// host configure handler mounted (`polyglot_external_mcp_configure` returns `501`).
    pub fn new(
        transport: Arc<dyn ExternalMcpDataTransport>,
        config: ExternalMcpBridgeConfig,
    ) -> Self {
        Self {
            transport,
            approval_provider: Arc::new(DenyAllApprovalProvider),
            configure_handler: None,
            config,
            default_provider_id: None,
        }
    }

    /// Attaches a host [`ExternalMcpApprovalProvider`] to handle `approval_required` challenges.
    pub fn with_approval_provider(
        mut self,
        approval_provider: Arc<dyn ExternalMcpApprovalProvider>,
    ) -> Self {
        self.approval_provider = approval_provider;
        self
    }

    /// Attaches a trusted host [`ExternalMcpConfigureHandler`] for `polyglot_external_mcp_configure`.
    pub fn with_configure_handler(
        mut self,
        configure_handler: Arc<dyn ExternalMcpConfigureHandler>,
    ) -> Self {
        self.configure_handler = Some(configure_handler);
        self
    }

    /// Attaches an optional static ACP `providerId` forwarded inside `CallerContext.providerId`.
    pub fn with_default_provider_id(mut self, provider_id: impl Into<String>) -> Self {
        let provider_id = provider_id.into();
        let trimmed = provider_id.trim();
        self.default_provider_id = if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        };
        self
    }

    /// Returns the active [`ExternalMcpBridgeConfig`].
    pub fn config(&self) -> &ExternalMcpBridgeConfig {
        &self.config
    }

    fn build_caller_context(
        &self,
        ctx: &McpCallContext,
        require_verified_session: bool,
        approval_token: Option<String>,
    ) -> Result<KeyringCallerContext, McpToolResult> {
        let verified_session = ctx
            .caller_session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let session_id = match verified_session {
            Some(sid) => sid.to_string(),
            None if require_verified_session => {
                return Err(McpToolResult::coded_error(
                    403,
                    "missing_caller_session",
                    "polyglot_external_mcp_call requires a verified caller sessionId",
                ));
            }
            None => UNSCOPED_SEARCH_SESSION_ID.to_string(),
        };

        let fallback_node = self.config.default_node_id.trim();
        let node_id = ctx
            .local_node_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(if fallback_node.is_empty() {
                "local"
            } else {
                fallback_node
            })
            .to_string();

        // Fail closed: read-only branches and unscoped callers can never assert bypassPermissions.
        let bypass_permissions = if ctx.caller_read_only || verified_session.is_none() {
            false
        } else {
            ctx.caller_bypass_permissions.unwrap_or(false)
        };

        Ok(KeyringCallerContext {
            node_id,
            session_id,
            provider_id: self.default_provider_id.clone(),
            bypass_permissions,
            approval_token,
        })
    }

    async fn send_wire_request(
        &self,
        op: &'static str,
        payload: Value,
    ) -> Result<WireResponse, McpToolResult> {
        let req_id = format!("acpd-ext-{}", Uuid::new_v4());
        let wire_req = WireRequest {
            version: KEYRING_PROTOCOL_VERSION,
            id: Some(req_id.clone()),
            plane: KEYRING_DATA_PLANE,
            op,
            payload,
        };
        let encoded = serde_json::to_string(&wire_req).map_err(|_| {
            McpToolResult::coded_error(
                500,
                "invalid_request",
                "failed to serialize keyring data plane request",
            )
        })?;

        let raw_resp = self
            .transport
            .send_data_request(encoded)
            .await
            .map_err(|err| map_transport_error(&err))?;

        let max_bytes = self.config.max_response_frame_bytes.max(1);
        if raw_resp.len() > max_bytes {
            return Err(McpToolResult::coded_error(
                502,
                "frame_too_large",
                format!(
                    "keyring data plane response exceeded maximum frame size of {max_bytes} bytes"
                ),
            ));
        }

        let resp: WireResponse = serde_json::from_str(raw_resp.trim()).map_err(|_| {
            McpToolResult::coded_error(
                502,
                "invalid_gateway_response",
                "received malformed JSON response from keyring data plane",
            )
        })?;

        if resp.version != KEYRING_PROTOCOL_VERSION {
            return Err(McpToolResult::coded_error(
                502,
                "invalid_gateway_response",
                format!(
                    "unexpected keyring protocol version {} (expected {})",
                    resp.version, KEYRING_PROTOCOL_VERSION
                ),
            ));
        }

        if let Some(resp_id) = resp.id.as_deref() {
            if resp_id != req_id {
                return Err(McpToolResult::coded_error(
                    502,
                    "invalid_gateway_response",
                    "keyring data plane response correlation id mismatch",
                ));
            }
        }

        Ok(resp)
    }

    async fn handle_search(
        &self,
        ctx: &McpCallContext,
        arguments: Map<String, Value>,
    ) -> McpToolResult {
        let caller = match self.build_caller_context(ctx, false, None) {
            Ok(c) => c,
            Err(err) => return err,
        };

        let query = arguments
            .get("query")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let connector_id = arguments
            .get("connectorId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        let requested_read_only = arguments
            .get("readOnlyOnly")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let read_only_only = ctx.caller_read_only || requested_read_only;

        let max_limit = self.config.max_search_limit.max(1);
        let default_limit = self.config.default_search_limit.clamp(1, max_limit);
        let requested_limit = arguments
            .get("limit")
            .and_then(parse_positive_integer_arg)
            .unwrap_or(default_limit);
        let limit = requested_limit.clamp(1, max_limit);

        let payload = SearchToolsWirePayload {
            caller,
            query,
            connector_id,
            read_only_only,
            limit: Some(limit),
        };
        let payload_val = match serde_json::to_value(&payload) {
            Ok(v) => v,
            Err(_) => {
                return McpToolResult::coded_error(
                    500,
                    "invalid_request",
                    "failed to encode external_mcp.search payload",
                );
            }
        };

        let resp = match self
            .send_wire_request(KEYRING_OP_EXTERNAL_MCP_SEARCH, payload_val)
            .await
        {
            Ok(r) => r,
            Err(err) => return err,
        };

        if !resp.ok {
            return map_wire_error(resp.error);
        }

        match resp.result {
            Some(result) if result.is_object() => McpToolResult::ok_json(&result),
            _ => McpToolResult::coded_error(
                502,
                "invalid_gateway_response",
                "keyring data plane returned ok=true without a valid search result object",
            ),
        }
    }

    async fn handle_call(
        &self,
        ctx: &McpCallContext,
        arguments: Map<String, Value>,
    ) -> McpToolResult {
        // Defense-in-depth secondary check alongside PolyglotMcpServer's read-only branch guard.
        if ctx.caller_read_only {
            return McpToolResult::coded_error(
                403,
                "read_only_branch_write_denied",
                "read-only side branches cannot invoke polyglot_external_mcp_call",
            );
        }

        let Some(connector_id) = arguments
            .get("connectorId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
        else {
            return McpToolResult::coded_error(
                400,
                "invalid_request",
                "connectorId must be a non-empty string",
            );
        };

        let Some(tool_name) = arguments
            .get("toolName")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
        else {
            return McpToolResult::coded_error(
                400,
                "invalid_request",
                "toolName must be a non-empty string",
            );
        };

        let tool_args = match arguments.get("arguments") {
            None | Some(Value::Null) => Map::new(),
            Some(Value::Object(map)) => map.clone(),
            Some(_) => {
                return McpToolResult::coded_error(
                    400,
                    "invalid_request",
                    "arguments must be a JSON object",
                );
            }
        };

        let initial_caller = match self.build_caller_context(ctx, true, None) {
            Ok(c) => c,
            Err(err) => return err,
        };

        let first_outcome = match self
            .dispatch_call_once(initial_caller, &connector_id, &tool_name, &tool_args)
            .await
        {
            Ok(outcome) => outcome,
            Err(err) => return err,
        };

        match first_outcome {
            KeyringCallToolOutcome::Completed {
                content,
                structured_content,
                is_error,
            } => build_completed_tool_result(content, structured_content, is_error),
            KeyringCallToolOutcome::ApprovalRequired { challenge } => {
                match self
                    .approval_provider
                    .request_approval(ctx, &challenge)
                    .await
                {
                    ExternalMcpApprovalDecision::Approved { approval_token }
                        if !approval_token.trim().is_empty() =>
                    {
                        let retry_caller = match self.build_caller_context(
                            ctx,
                            true,
                            Some(approval_token.trim().to_string()),
                        ) {
                            Ok(c) => c,
                            Err(err) => return err,
                        };
                        match self
                            .dispatch_call_once(retry_caller, &connector_id, &tool_name, &tool_args)
                            .await
                        {
                            Ok(KeyringCallToolOutcome::Completed {
                                content,
                                structured_content,
                                is_error,
                            }) => {
                                build_completed_tool_result(content, structured_content, is_error)
                            }
                            Ok(KeyringCallToolOutcome::ApprovalRequired {
                                challenge: second_challenge,
                            }) => build_approval_required_result(
                                &second_challenge,
                                Some("approval token was not accepted by the keyring gateway"),
                            ),
                            Err(err) => err,
                        }
                    }
                    ExternalMcpApprovalDecision::Approved { .. } => build_approval_required_result(
                        &challenge,
                        Some("host approval provider returned an empty approval token"),
                    ),
                    ExternalMcpApprovalDecision::Denied { reason } => {
                        build_approval_required_result(&challenge, reason.as_deref())
                    }
                }
            }
        }
    }

    async fn dispatch_call_once(
        &self,
        caller: KeyringCallerContext,
        connector_id: &str,
        tool_name: &str,
        arguments: &Map<String, Value>,
    ) -> Result<KeyringCallToolOutcome, McpToolResult> {
        let payload = CallToolWirePayload {
            caller,
            connector_id: connector_id.to_string(),
            tool_name: tool_name.to_string(),
            arguments: arguments.clone(),
        };
        let payload_val = serde_json::to_value(&payload).map_err(|_| {
            McpToolResult::coded_error(
                500,
                "invalid_request",
                "failed to encode external_mcp.call payload",
            )
        })?;

        let resp = self
            .send_wire_request(KEYRING_OP_EXTERNAL_MCP_CALL, payload_val)
            .await?;

        if !resp.ok {
            return Err(map_wire_error(resp.error));
        }

        let Some(result_val) = resp.result else {
            return Err(McpToolResult::coded_error(
                502,
                "invalid_gateway_response",
                "keyring data plane returned ok=true without a call result payload",
            ));
        };

        serde_json::from_value::<KeyringCallToolOutcome>(result_val).map_err(|_| {
            McpToolResult::coded_error(
                502,
                "invalid_gateway_response",
                "keyring data plane returned an unrecognized external_mcp.call outcome",
            )
        })
    }

    async fn handle_configure(
        &self,
        ctx: &McpCallContext,
        arguments: Map<String, Value>,
    ) -> McpToolResult {
        // Defense-in-depth secondary check alongside PolyglotMcpServer's read-only branch guard.
        if ctx.caller_read_only {
            return McpToolResult::coded_error(
                403,
                "read_only_branch_write_denied",
                "read-only side branches cannot invoke polyglot_external_mcp_configure",
            );
        }

        let has_verified_session = ctx
            .caller_session_id
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
        if !has_verified_session {
            return McpToolResult::coded_error(
                403,
                "missing_caller_session",
                "polyglot_external_mcp_configure requires a verified caller sessionId",
            );
        }

        let request = match parse_and_validate_configure_request(arguments) {
            Ok(req) => req,
            Err(err) => return err,
        };

        let Some(handler) = self.configure_handler.as_ref() else {
            return McpToolResult::coded_error(
                501,
                "configure_not_supported",
                "host has not mounted a trusted external MCP configure handler",
            );
        };

        handler.configure_connector(ctx, request).await
    }
}

impl HostExtensionBridge for KeyringExternalMcpBridge {
    fn extension_tools(&self) -> Vec<McpToolDefinition> {
        external_mcp_extension_tools_with_config(&self.config)
    }

    fn additional_instructions(&self) -> Option<String> {
        Some(external_mcp_additional_instructions())
    }

    fn invoke_extension_tool<'a>(
        &'a self,
        ctx: &'a McpCallContext,
        tool_name: &'a str,
        arguments: Map<String, Value>,
    ) -> BoxMcpFuture<'a, Option<McpToolResult>> {
        let target = tool_name.trim().to_string();
        Box::pin(async move {
            match target.as_str() {
                TOOL_EXTERNAL_MCP_SEARCH => Some(self.handle_search(ctx, arguments).await),
                TOOL_EXTERNAL_MCP_CALL => Some(self.handle_call(ctx, arguments).await),
                TOOL_EXTERNAL_MCP_CONFIGURE => Some(self.handle_configure(ctx, arguments).await),
                _ => None,
            }
        })
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WireRequest {
    version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    plane: &'static str,
    op: &'static str,
    payload: Value,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireResponse {
    version: u32,
    #[serde(default)]
    id: Option<String>,
    ok: bool,
    #[serde(default)]
    result: Option<Value>,
    #[serde(default)]
    error: Option<WireError>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireError {
    code: String,
    message: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct SearchToolsWirePayload {
    caller: KeyringCallerContext,
    #[serde(skip_serializing_if = "Option::is_none")]
    query: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    connector_id: Option<String>,
    read_only_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit: Option<usize>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct CallToolWirePayload {
    caller: KeyringCallerContext,
    connector_id: String,
    tool_name: String,
    arguments: Map<String, Value>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum KeyringCallToolOutcome {
    Completed {
        #[serde(default)]
        content: Vec<Value>,
        #[serde(default)]
        structured_content: Option<Value>,
        #[serde(default)]
        is_error: bool,
    },
    ApprovalRequired {
        challenge: KeyringApprovalChallenge,
    },
}

fn parse_and_validate_configure_request(
    arguments: Map<String, Value>,
) -> Result<ExternalMcpConfigureRequest, McpToolResult> {
    let schema = external_mcp_configure_extension_tool().input_schema;
    if let Err(err) = validate_tool_arguments(&schema, &arguments) {
        return Err(McpToolResult::coded_error(
            400,
            "invalid_request",
            format!("invalid {TOOL_EXTERNAL_MCP_CONFIGURE} arguments: {err}"),
        ));
    }

    let mut req: ExternalMcpConfigureRequest = serde_json::from_value(Value::Object(arguments))
        .map_err(|_| {
            McpToolResult::coded_error(
                400,
                "invalid_request",
                "failed to parse polyglot_external_mcp_configure request payload",
            )
        })?;

    if req.id.is_empty() || req.id.chars().any(char::is_whitespace) {
        return Err(McpToolResult::coded_error(
            400,
            "invalid_request",
            "id must be a non-empty string without whitespace",
        ));
    }

    let trimmed_name = req.name.trim();
    if trimmed_name.is_empty() {
        return Err(McpToolResult::coded_error(
            400,
            "invalid_request",
            "name must be a non-empty string",
        ));
    }
    req.name = trimmed_name.to_string();

    let trimmed_url = req.endpoint_url.trim();
    if trimmed_url.is_empty() || trimmed_url.chars().any(char::is_whitespace) {
        return Err(McpToolResult::coded_error(
            400,
            "invalid_request",
            "endpointUrl must be a non-empty URL string without whitespace",
        ));
    }
    req.endpoint_url = trimmed_url.to_string();

    if let Some(scopes) = req.oauth_scopes.take() {
        let mut normalized = Vec::with_capacity(scopes.len());
        for scope in scopes {
            let trimmed = scope.trim();
            if trimmed.is_empty() {
                return Err(McpToolResult::coded_error(
                    400,
                    "invalid_request",
                    "oauthScopes entries must be non-empty strings",
                ));
            }
            normalized.push(trimmed.to_string());
        }
        req.oauth_scopes = Some(normalized);
    }

    if let Some(header_name) = req.api_key_header_name.take() {
        let trimmed = header_name.trim();
        if trimmed.is_empty() || trimmed.chars().any(char::is_whitespace) {
            return Err(McpToolResult::coded_error(
                400,
                "invalid_request",
                "apiKeyHeaderName must be a non-empty HTTP header name without whitespace",
            ));
        }
        req.api_key_header_name = Some(trimmed.to_string());
    }

    if let Some(client_id) = req.static_client_id.take() {
        let trimmed = client_id.trim();
        if trimmed.is_empty() {
            return Err(McpToolResult::coded_error(
                400,
                "invalid_request",
                "staticClientId must be a non-empty string",
            ));
        }
        req.static_client_id = Some(trimmed.to_string());
    }

    Ok(req)
}

fn parse_positive_integer_arg(value: &Value) -> Option<usize> {
    if let Some(u) = value.as_u64() {
        return Some(usize::try_from(u).unwrap_or(usize::MAX));
    }
    if let Some(f) = value.as_f64() {
        if f.is_finite() && f >= 1.0 && f.fract() == 0.0 {
            if f >= usize::MAX as f64 {
                return Some(usize::MAX);
            }
            return Some(f as usize);
        }
    }
    None
}

fn build_completed_tool_result(
    raw_content: Vec<Value>,
    structured_content: Option<Value>,
    is_error: bool,
) -> McpToolResult {
    let mut blocks =
        Vec::with_capacity(raw_content.len() + usize::from(structured_content.is_some()));
    for item in raw_content {
        blocks.push(convert_wire_content_block(item));
    }

    if let Some(structured) = structured_content {
        let encoded = serde_json::to_string(&structured).unwrap_or_else(|_| "{}".to_string());
        let already_present = blocks
            .iter()
            .any(|b| matches!(b, McpContentBlock::Text { text } if text == &encoded));
        if !already_present {
            blocks.push(McpContentBlock::Text { text: encoded });
        }
    }

    if blocks.is_empty() {
        blocks.push(McpContentBlock::Text {
            text: "{}".to_string(),
        });
    }

    McpToolResult {
        is_error,
        content: blocks,
        status_code: Some(if is_error { 502 } else { 200 }),
    }
}

fn convert_wire_content_block(item: Value) -> McpContentBlock {
    if let Some(obj) = item.as_object() {
        match obj.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(text) = obj.get("text").and_then(Value::as_str) {
                    return McpContentBlock::Text {
                        text: text.to_string(),
                    };
                }
            }
            Some("image") => {
                let data = obj.get("data").and_then(Value::as_str);
                let mime_type = obj.get("mimeType").and_then(Value::as_str);
                if let (Some(data), Some(mime_type)) = (data, mime_type) {
                    return McpContentBlock::Image {
                        data: data.to_string(),
                        mime_type: mime_type.to_string(),
                    };
                }
            }
            _ => {}
        }
    }
    McpContentBlock::Text {
        text: item.to_string(),
    }
}

fn build_approval_required_result(
    challenge: &KeyringApprovalChallenge,
    reason: Option<&str>,
) -> McpToolResult {
    let message = match reason.map(str::trim).filter(|s| !s.is_empty()) {
        Some(detail) => format!(
            "approval required before invoking {}/{}: {detail}",
            challenge.connector_id, challenge.tool_name
        ),
        None => format!(
            "approval required before invoking {}/{}: {}",
            challenge.connector_id, challenge.tool_name, challenge.summary
        ),
    };
    let challenge_summary = json!({
        "connectorId": challenge.connector_id,
        "toolName": challenge.tool_name,
        "bindingDigest": challenge.binding_digest,
        "summary": challenge.summary,
        "destructive": challenge.destructive,
    });
    let body = json!({
        "ok": false,
        "code": "approval_required",
        "error": message,
        "challenge": challenge_summary,
    });
    McpToolResult {
        is_error: true,
        content: vec![McpContentBlock::Text {
            text: body.to_string(),
        }],
        status_code: Some(403),
    }
}

fn map_wire_error(err: Option<WireError>) -> McpToolResult {
    let Some(err) = err else {
        return McpToolResult::coded_error(
            502,
            "upstream_error",
            "keyring data plane reported ok=false without an error payload",
        );
    };
    let code = err.code.trim();
    let normalized_code = if code.is_empty() {
        "upstream_error"
    } else {
        code
    };
    let status = match normalized_code {
        "auth_required" => 401,
        "policy_denied" | "approval_required" | "plane_forbidden" => 403,
        "connector_not_found" | "tool_not_found" => 404,
        "invalid_request" | "unsafe_endpoint" => 400,
        "vault_unavailable" | "vault_crypto_error" | "vault_storage_error" => 503,
        "not_implemented" => 501,
        "oauth_error" | "upstream_error" => 502,
        _ => 502,
    };
    let message = sanitize_error_message(&err.message, normalized_code);
    McpToolResult::coded_error(status, normalized_code, message)
}

fn map_transport_error(raw: &str) -> McpToolResult {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("frame_too_large:") {
        return McpToolResult::coded_error(
            502,
            "frame_too_large",
            sanitize_error_message(rest, "frame_too_large"),
        );
    }
    if let Some(rest) = trimmed.strip_prefix("transport_timeout:") {
        return McpToolResult::coded_error(
            504,
            "upstream_timeout",
            sanitize_error_message(rest, "upstream_timeout"),
        );
    }
    if let Some(rest) = trimmed.strip_prefix("transport_unavailable:") {
        return McpToolResult::coded_error(
            503,
            "vault_unavailable",
            sanitize_error_message(rest, "vault_unavailable"),
        );
    }
    if let Some(rest) = trimmed.strip_prefix("invalid_gateway_response:") {
        return McpToolResult::coded_error(
            502,
            "invalid_gateway_response",
            sanitize_error_message(rest, "invalid_gateway_response"),
        );
    }
    if let Some(rest) = trimmed.strip_prefix("invalid_request:") {
        return McpToolResult::coded_error(
            400,
            "invalid_request",
            sanitize_error_message(rest, "invalid_request"),
        );
    }
    McpToolResult::coded_error(
        503,
        "vault_unavailable",
        sanitize_error_message(trimmed, "vault_unavailable"),
    )
}

fn sanitize_error_message(raw: &str, fallback_code: &str) -> String {
    let single_line: String = raw
        .trim()
        .chars()
        .map(|ch| if ch == '\r' || ch == '\n' { ' ' } else { ch })
        .collect();
    if single_line.is_empty() {
        format!("keyring data plane error ({fallback_code})")
    } else {
        single_line
    }
}

fn normalize_outbound_ndjson_line(wire_request_json: &str) -> Result<String, String> {
    let trimmed = wire_request_json.trim_end_matches(['\r', '\n']);
    if trimmed.is_empty() {
        return Err("invalid_request: outbound NDJSON frame cannot be empty".to_string());
    }
    if trimmed.contains('\n') || trimmed.contains('\r') {
        return Err("invalid_request: outbound NDJSON frame must be a single line".to_string());
    }
    Ok(trimmed.to_string())
}

fn finalize_bounded_ndjson_line(mut buf: Vec<u8>, max_bytes: usize) -> Result<String, String> {
    if buf.is_empty() {
        return Err(
            "transport_unavailable: keyring data socket closed before sending a response"
                .to_string(),
        );
    }
    let has_newline = buf.ends_with(b"\n");
    if has_newline {
        buf.pop();
        if buf.ends_with(b"\r") {
            buf.pop();
        }
    }
    if buf.len() > max_bytes {
        return Err(format!(
            "frame_too_large: keyring data plane response exceeded maximum frame size of {max_bytes} bytes"
        ));
    }
    String::from_utf8(buf).map_err(|_| {
        "invalid_gateway_response: keyring data plane returned non-UTF-8 response bytes".to_string()
    })
}

#[cfg(unix)]
async fn uds_roundtrip(
    socket_path: PathBuf,
    line: String,
    timeout: Duration,
    max_bytes: usize,
) -> Result<String, String> {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    let effective_timeout = timeout.max(Duration::from_millis(1));
    let io_future = async move {
        let mut stream = UnixStream::connect(&socket_path).await.map_err(|err| {
            format!(
                "transport_unavailable: failed to connect to keyring data socket ({})",
                err.kind()
            )
        })?;
        let mut wire_bytes = line.into_bytes();
        wire_bytes.push(b'\n');
        stream.write_all(&wire_bytes).await.map_err(|err| {
            format!(
                "transport_unavailable: failed writing to keyring data socket ({})",
                err.kind()
            )
        })?;
        stream.flush().await.map_err(|err| {
            format!(
                "transport_unavailable: failed flushing keyring data socket ({})",
                err.kind()
            )
        })?;

        // Read strictly at most `max_bytes + 2` bytes (`max_bytes` payload + `\r\n`) so a
        // runaway/oversized peer response cannot allocate unbounded heap memory.
        let read_cap = (max_bytes as u64).saturating_add(2);
        let mut limited = BufReader::new(stream.take(read_cap));
        let mut buf = Vec::new();
        limited.read_until(b'\n', &mut buf).await.map_err(|err| {
            format!(
                "transport_unavailable: failed reading from keyring data socket ({})",
                err.kind()
            )
        })?;
        finalize_bounded_ndjson_line(buf, max_bytes)
    };

    tokio::time::timeout(effective_timeout, io_future)
        .await
        .map_err(|_| {
            format!(
                "transport_timeout: keyring data socket request timed out after {}ms",
                effective_timeout.as_millis()
            )
        })?
}

#[cfg(windows)]
async fn uds_roundtrip(
    socket_path: PathBuf,
    line: String,
    timeout: Duration,
    max_bytes: usize,
) -> Result<String, String> {
    use std::io::{ErrorKind, Read, Write};
    use std::time::Instant;

    let effective_timeout = timeout.max(Duration::from_millis(1));
    let blocking = tokio::task::spawn_blocking(move || -> Result<String, String> {
        let deadline = Instant::now() + effective_timeout;

        // Note: `uds_windows` 1.1 exposes only a blocking `UnixStream::connect` with no OS-level
        // connect timeout parameter; outer `tokio::time::timeout` bounds caller wait if connect stalls.
        let mut stream = uds_windows::UnixStream::connect(&socket_path).map_err(|err| {
            format!(
                "transport_unavailable: failed to connect to keyring data socket ({})",
                err.kind()
            )
        })?;

        let remaining_write = deadline.saturating_duration_since(Instant::now());
        if remaining_write.is_zero() {
            return Err(format!(
                "transport_timeout: keyring data socket request timed out after {}ms",
                effective_timeout.as_millis()
            ));
        }
        stream
            .set_write_timeout(Some(remaining_write.max(Duration::from_millis(1))))
            .map_err(|err| {
                format!(
                    "transport_unavailable: failed to configure keyring data socket write timeout ({})",
                    err.kind()
                )
            })?;

        let mut wire_bytes = line.into_bytes();
        wire_bytes.push(b'\n');
        stream.write_all(&wire_bytes).map_err(|err| {
            if matches!(err.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) {
                format!(
                    "transport_timeout: keyring data socket write timed out after {}ms",
                    effective_timeout.as_millis()
                )
            } else {
                format!(
                    "transport_unavailable: failed writing to keyring data socket ({})",
                    err.kind()
                )
            }
        })?;
        stream.flush().map_err(|err| {
            if matches!(err.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) {
                format!(
                    "transport_timeout: keyring data socket flush timed out after {}ms",
                    effective_timeout.as_millis()
                )
            } else {
                format!(
                    "transport_unavailable: failed flushing keyring data socket ({})",
                    err.kind()
                )
            }
        })?;

        // Enforce a cumulative wall-clock deadline and strict byte ceiling (`max_bytes + 2`)
        // across every socket read chunk so neither slow-drip peers nor oversized lines can bypass
        // timeout or exhaust memory.
        let read_cap = max_bytes.saturating_add(2);
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        while buf.len() < read_cap {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "transport_timeout: keyring data socket read timed out after {}ms",
                    effective_timeout.as_millis()
                ));
            }
            stream
                .set_read_timeout(Some(remaining.max(Duration::from_millis(1))))
                .map_err(|err| {
                    format!(
                        "transport_unavailable: failed to configure keyring data socket read timeout ({})",
                        err.kind()
                    )
                })?;

            let to_read = (read_cap - buf.len()).min(chunk.len());
            match stream.read(&mut chunk[..to_read]) {
                Ok(0) => break,
                Ok(n) => {
                    if let Some(newline_pos) = chunk[..n].iter().position(|&b| b == b'\n') {
                        buf.extend_from_slice(&chunk[..=newline_pos]);
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) if matches!(err.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) => {
                    return Err(format!(
                        "transport_timeout: keyring data socket read timed out after {}ms",
                        effective_timeout.as_millis()
                    ));
                }
                Err(err) => {
                    return Err(format!(
                        "transport_unavailable: failed reading from keyring data socket ({})",
                        err.kind()
                    ));
                }
            }
        }
        finalize_bounded_ndjson_line(buf, max_bytes)
    });

    tokio::time::timeout(effective_timeout, blocking)
        .await
        .map_err(|_| {
            format!(
                "transport_timeout: keyring data socket request timed out after {}ms",
                effective_timeout.as_millis()
            )
        })?
        .map_err(|err| format!("transport_unavailable: keyring UDS worker panicked ({err})"))?
}
