//! Node registration, inventory, provider management, approvals, and file transfer payloads.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::acp::{AvailableCommand, ConfigOption, PermissionOption};

use super::SessionHeader;

/// Kind of node connecting to `polyglot-server`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeKind {
    Desktop,
    AcpdDaemon,
}

/// OS / client runtime platform.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlatformKind {
    Windows,
    Macos,
    Linux,
    Ios,
    Android,
    Web,
}

/// Canonical provider family matching `AgentProviderKind` in `polyglot-client`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentProviderKind {
    Antigravity,
    Codex,
    Grok,
    #[default]
    Custom,
}

/// Local authentication readiness reported by a node for an agent profile.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentAuthStatus {
    SignedIn,
    NotSignedIn,
    #[default]
    Unknown,
}

/// Normalized agent capability descriptor advertised during `node.register` / `node.inventory`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentDescriptor {
    pub id: String,
    pub name: String,
    pub provider_kind: AgentProviderKind,
    #[serde(default)]
    pub is_built_in: bool,
    pub installed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    pub auth_status: AgentAuthStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier_label: Option<String>,
    #[serde(default)]
    pub supports_subscription_quota: bool,
    #[serde(default)]
    pub supports_native_steer: bool,
    /// Optional provider environment variable honoring native auto-compaction budgets (`ADR 0004`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_auto_compact_env_var: Option<String>,
    /// Whether `native_auto_compact_env_var` accepts percentage values (e.g. `"25%"`).
    #[serde(default)]
    pub native_auto_compact_supports_percent: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_options: Vec<ConfigOption>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_commands: Vec<AvailableCommand>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub model_config_options: BTreeMap<String, Vec<ConfigOption>>,
}

/// Capabilities supported by a registered Node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeCapabilities {
    pub supports_worktrees: bool,
    pub supports_local_shell: bool,
    pub supports_cross_session: bool,
    pub supports_fts_search: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_sessions: Option<u32>,
}

impl Default for NodeCapabilities {
    fn default() -> Self {
        Self {
            supports_worktrees: true,
            supports_local_shell: true,
            supports_cross_session: true,
            supports_fts_search: true,
            max_concurrent_sessions: None,
        }
    }
}

/// `node.register` payload sent by a Desktop Node or `acpd-daemon` on connect.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeRegister {
    pub node_id: String,
    pub name: String,
    pub kind: NodeKind,
    pub platform: PlatformKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    pub app_version: String,
    pub protocol_version: u32,
    #[serde(default)]
    pub capabilities: NodeCapabilities,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<AgentDescriptor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub projects: Vec<ProjectRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sessions: Vec<SessionHeader>,
}

/// `node.heartbeat` payload emitted periodically by connected Nodes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeHeartbeat {
    pub node_id: String,
    pub status: NodeStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uptime_seconds: Option<u64>,
    pub active_session_count: u32,
    pub running_session_count: u32,
    pub pending_approval_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rss_bytes: Option<u64>,
}

/// Operational health status of a Node.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeStatus {
    #[default]
    Online,
    Degraded,
    Draining,
}

/// Relationship of a workspace directory to its owning logical Project.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceKind {
    Main,
    Worktree,
    LinkedFolder,
}

/// Concrete workspace checkout or linked folder belonging to a Project.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitWorktreeEntry {
    pub path: String,
    pub kind: WorkspaceKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    pub display_label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_commit: Option<String>,
    pub is_detached: bool,
    pub exists: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_count: Option<u32>,
}

/// Logical Project entry synchronized across nodes and clients.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectRecord {
    pub id: String,
    pub root_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub display_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_common_dir: Option<String>,
    pub is_git_repo: bool,
    pub pinned: bool,
    pub exists: bool,
    pub session_count: u32,
    #[serde(default)]
    pub workspaces: Vec<GitWorktreeEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at_ms: Option<u64>,
}

/// `node.inventory` payload carrying projects, session headers, and agent descriptors.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeInventory {
    pub node_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_session_id: Option<String>,
    pub projects: Vec<ProjectRecord>,
    pub sessions: Vec<SessionHeader>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<AgentDescriptor>,
}

/// Kind of interactive approval arbitrated across attached clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalKind {
    Permission,
    Question,
    CrossSessionDispatch,
}

/// Decision outcome for single-winner approval arbitration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum ApprovalOutcome {
    PermissionSelected {
        option_id: String,
    },
    PermissionCancelled,
    ElicitationAccept {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content: Option<BTreeMap<String, Value>>,
    },
    ElicitationDecline,
    ElicitationCancel,
    CrossSessionDecision {
        decision: CrossSessionApprovalDecision,
    },
}

/// Decision options for cross-session prompt dispatch policy arbitration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CrossSessionApprovalDecision {
    AllowOnce,
    AllowSameProject,
    AllowAll,
    Deny,
}

/// Normalized pending permission payload broadcast in `approval.requested`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingPermissionPayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_preview: Option<String>,
    pub tool_call: Value,
    pub options: Vec<PermissionOption>,
}

/// `approval.decide` message sent by a client attempting to win arbitration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalDecideRequest {
    pub approval_id: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_by_device_id: Option<String>,
    pub outcome: ApprovalOutcome,
}

/// `approval.resolved` broadcast sent by Hub to clear prompts on all clients.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalResolvedEvent {
    pub approval_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub winner_device_id: Option<String>,
    pub resolved_at: String,
    pub outcome: ApprovalOutcome,
    #[serde(default)]
    pub already_resolved: bool,
}

/// `projects.update` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectUpdateRequest {
    pub project_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned: Option<bool>,
}

/// `providers.upsert` runtime provider manifest registration or override.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUpsertRequest {
    pub id: String,
    pub name: String,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub fallback_search_paths: Vec<String>,
    #[serde(default)]
    pub is_built_in: bool,
    #[serde(default)]
    pub provider_kind: AgentProviderKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_timeout_secs: Option<u64>,
}

/// `providers.remove` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderRemoveRequest {
    pub provider_id: String,
}

/// `provider.probe` request payload (runs ACP `initialize` + optional `session/new` probe).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderProbeRequest {
    pub provider_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,
    #[serde(default)]
    pub include_session_probe: bool,
    #[serde(default)]
    pub include_model_config_probe: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `provider.auth` request payload (runs ACP `authenticate`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAuthRequest {
    pub provider_id: String,
    pub method_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
    #[serde(default)]
    pub logout_first: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `provider.auth.cancel` request payload (aborts an in-flight `provider.auth`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAuthCancelRequest {
    pub provider_id: String,
}

/// `provider.logout` request payload (runs ACP `logout`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderLogoutRequest {
    pub provider_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `provider.query` request payload (runs a short-lived ACP provider query such as
/// extension RPCs like `_x.ai/billing` or a one-shot prompt like Codex `/status`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderQueryRequest {
    pub provider_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,
    /// Required ACP extension RPC methods to invoke after `initialize`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extension_methods: Vec<String>,
    /// Optional ACP extension RPC methods whose failures are ignored.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub optional_extension_methods: Vec<String>,
    /// Optional one-shot prompt text executed inside a temporary session (`session/new` + `session/prompt`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_text: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `approval.requested` event payload broadcast by an owning Node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalRequestedEvent {
    pub approval_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
    pub kind: ApprovalKind,
    pub received_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission: Option<PendingPermissionPayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub question: Option<Value>,
}

/// `projects.add` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectAddRequest {
    pub root_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// `projects.remove` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectRemoveRequest {
    pub project_id: String,
}

/// `node.file.transfer.init` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeFileTransferInitRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub transfer_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    pub filename: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    pub byte_size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_transport: Option<String>,
}

/// `node.file.transfer.chunk` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeFileTransferChunkRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub transfer_id: String,
    pub offset: u64,
    pub data_base64: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_last: Option<bool>,
}

/// `node.file.transfer.commit` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeFileTransferCommitRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub transfer_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
}

/// `node.file.transfer.abort` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeFileTransferAbortRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub transfer_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Canonical staged file descriptor returned upon `node.file.transfer.commit`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeFileTransferResultFile {
    pub transfer_id: String,
    pub resolved_path: String,
    pub display_name: String,
    pub sanitized_filename: String,
    pub mime_type: String,
    pub byte_size: u64,
    pub sha256: String,
    pub is_image: bool,
}

/// `projects.list.result` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectsListResult {
    pub projects: Vec<ProjectRecord>,
}

/// `session.list.result` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionListResult {
    pub sessions: Vec<SessionHeader>,
}
