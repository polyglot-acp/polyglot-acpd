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
    /// Engine populates this provider family from the loaded manifest; clients treat it as read-only.
    pub provider_kind: AgentProviderKind,
    /// Engine sets this flag from the provider manifest; clients treat it as read-only.
    #[serde(default)]
    pub is_built_in: bool,
    /// Engine probes local executable resolution to set this flag; clients treat it as read-only.
    pub installed: bool,
    /// Engine populates the detected CLI version after probing; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Engine updates authentication readiness after probing or auth flows; clients treat it as read-only.
    pub auth_status: AgentAuthStatus,
    /// Engine caches the provider subscription tier label observed during probing; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier_label: Option<String>,
    /// Engine sets this capability from the provider manifest; clients treat it as read-only.
    #[serde(default)]
    pub supports_subscription_quota: bool,
    /// Engine updates this flag from live ACP capabilities during probing; clients treat it as read-only.
    #[serde(default)]
    pub supports_native_steer: bool,
    /// Engine declares the provider env var honoring native auto-compaction budgets (`ADR 0004`); clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_auto_compact_env_var: Option<String>,
    /// Engine declares whether `native_auto_compact_env_var` accepts percentage strings (e.g. `"25%"`); clients treat it as read-only.
    #[serde(default)]
    pub native_auto_compact_supports_percent: bool,
    /// Engine caches live ACP config options discovered during probing; clients treat them as read-only defaults.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_options: Vec<ConfigOption>,
    /// Engine caches slash commands advertised by this provider; clients treat them as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_commands: Vec<AvailableCommand>,
    /// Engine caches per-model config overrides discovered during probing; clients treat them as read-only.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub model_config_options: BTreeMap<String, Vec<ConfigOption>>,
}

/// Capabilities supported by a registered Node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeCapabilities {
    /// Node advertises Git worktree support on registration; Hub and clients treat it as read-only.
    pub supports_worktrees: bool,
    /// Node advertises interactive local shell support on registration; Hub and clients treat it as read-only.
    pub supports_local_shell: bool,
    /// Node advertises cross-session orchestration support on registration; Hub and clients treat it as read-only.
    pub supports_cross_session: bool,
    /// Node advertises local FTS5 transcript search support on registration; Hub and clients treat it as read-only.
    pub supports_fts_search: bool,
    /// Node optionally advertises its concurrency ceiling on registration; Hub and clients treat it as read-only.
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
    /// Node reports its OS runtime family on connect; Hub and clients treat it as read-only.
    pub platform: PlatformKind,
    /// Node optionally reports its CPU architecture on connect; Hub and clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arch: Option<String>,
    /// Node optionally reports its machine hostname on connect; Hub and clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    /// Node reports its package version string on connect; Hub and clients treat it as read-only.
    pub app_version: String,
    /// Node reports its Hub Protocol version on connect; Hub validates compatibility read-only.
    pub protocol_version: u32,
    /// Node advertises its supported feature flags on connect; Hub and clients treat them as read-only.
    #[serde(default)]
    pub capabilities: NodeCapabilities,
    /// Node publishes its probed agent descriptors on connect; Hub and clients treat them as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<AgentDescriptor>,
    /// Host optionally reports the currently focused workspace path on connect; Hub treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_workspace_path: Option<String>,
    /// Host optionally reports the currently focused session ID on connect; Hub treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_session_id: Option<String>,
    /// Node publishes its registered project list on connect; Hub and clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub projects: Vec<ProjectRecord>,
    /// Engine publishes deterministically sorted session headers (`updated_at` DESC, `id` ASC) on connect; Hub and clients treat them as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sessions: Vec<SessionHeader>,
}

/// `node.heartbeat` payload emitted periodically by connected Nodes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeHeartbeat {
    pub node_id: String,
    pub status: NodeStatus,
    /// Engine computes elapsed seconds since startup on each heartbeat; Hub and clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uptime_seconds: Option<u64>,
    /// Engine reports the current count of managed in-memory sessions; Hub and clients treat it as read-only.
    pub active_session_count: u32,
    /// Engine reports how many sessions are currently running, connecting, or awaiting permission; Hub treats it as read-only.
    pub running_session_count: u32,
    /// Engine reports how many unresolved approvals are queued on this node; Hub and clients treat it as read-only.
    pub pending_approval_count: u32,
    /// Node optionally reports resident process memory in bytes; Hub and clients treat it as read-only.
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
    /// Host discovers this filesystem checkout path on the owning node; clients treat it as read-only.
    pub path: String,
    pub kind: WorkspaceKind,
    /// Host populates the checked-out Git branch name when attached; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// Host computes a concise UI label for this workspace; clients treat it as read-only.
    pub display_label: String,
    /// Host populates the current HEAD commit hash when available; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_commit: Option<String>,
    /// Host sets this flag when Git HEAD is detached; clients treat it as read-only.
    pub is_detached: bool,
    /// Host checks whether `path` currently exists on disk; clients treat it as read-only.
    pub exists: bool,
    /// Host optionally reports how many sessions belong to this workspace; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_count: Option<u32>,
}

/// Logical Project entry synchronized across nodes and clients.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectRecord {
    pub id: String,
    /// Host or engine stores the canonical filesystem root path from `projects.add`; clients treat it as read-only.
    pub root_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Engine derives this label from explicit `name` or the root directory basename; clients treat it as read-only.
    pub display_name: String,
    /// Host optionally populates the shared Git common directory path; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_common_dir: Option<String>,
    /// Engine checks whether `root_path` contains a Git repository; clients treat it as read-only.
    pub is_git_repo: bool,
    /// User toggles this flag via `projects.update`; engine persists and echoes it read-only.
    pub pinned: bool,
    /// Engine checks whether `root_path` exists on disk; clients treat it as read-only.
    pub exists: bool,
    /// Engine or host reports the number of sessions linked to this project; clients treat it as read-only.
    pub session_count: u32,
    /// Host populates discovered worktrees and linked folders for this project; clients treat them as read-only.
    #[serde(default)]
    pub workspaces: Vec<GitWorktreeEntry>,
    /// Engine stamps project creation time in epoch milliseconds once on `projects.add`; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at_ms: Option<u64>,
}

/// `node.inventory` payload carrying projects, session headers, and agent descriptors.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeInventory {
    pub node_id: String,
    /// Host optionally reports the active workspace path on this node; Hub and clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_workspace_path: Option<String>,
    /// Host optionally reports the active session ID on this node; Hub and clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_session_id: Option<String>,
    /// Engine emits the current project records for this node; Hub and clients treat them as read-only.
    pub projects: Vec<ProjectRecord>,
    /// Engine emits session headers sorted deterministically by `updated_at` DESC then `id` ASC; Hub and clients treat them as read-only.
    pub sessions: Vec<SessionHeader>,
    /// Engine includes agent descriptors on full inventory or capability changes; Hub merges non-empty lists read-only.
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
    /// Engine extracts the upstream ACP tool call ID when present; clients display it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    /// Engine extracts the requested tool name when present; clients display it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Engine builds a bounded shell or argument preview string for user review; clients display it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_preview: Option<String>,
    /// Engine forwards the raw upstream ACP tool call JSON object; clients inspect it read-only.
    pub tool_call: Value,
    /// Engine forwards the provider's selectable permission options; clients pick one option ID in `approval.decide`.
    pub options: Vec<PermissionOption>,
}

/// `approval.decide` message sent by a client attempting to win arbitration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalDecideRequest {
    /// Client echoes the `approval_id` from `approval.requested`; engine resolves it at most once.
    pub approval_id: String,
    pub session_id: String,
    /// Client or Hub stamps the deciding device ID for audit attribution; engine echoes it in `approval.resolved`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_by_device_id: Option<String>,
    /// Client supplies the chosen approval decision; engine translates it to the upstream ACP response.
    pub outcome: ApprovalOutcome,
}

/// `approval.resolved` broadcast sent by Hub to clear prompts on all clients.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalResolvedEvent {
    /// Engine echoes the resolved approval's unique ID; clients dismiss matching prompts read-only.
    pub approval_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
    /// Engine records which device won single-winner arbitration; clients display it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub winner_device_id: Option<String>,
    /// Engine stamps the UTC RFC 3339 resolution timestamp; clients treat it as read-only.
    pub resolved_at: String,
    /// Engine broadcasts the winning decision outcome; clients treat it as read-only.
    pub outcome: ApprovalOutcome,
    /// Engine sets this flag when a duplicate decision arrived after resolution; clients treat it as read-only.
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
    /// Client supplies an updated pin state for the project; engine applies it without touching session timestamps.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned: Option<bool>,
}

/// `providers.upsert` runtime provider manifest registration or override.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderUpsertRequest {
    pub id: String,
    pub name: String,
    /// Host specifies the executable name or path used to spawn this ACP provider; engine stores it read-only until next upsert.
    pub command: String,
    /// Host specifies static CLI arguments passed when spawning this provider; engine uses them on launch.
    #[serde(default)]
    pub args: Vec<String>,
    /// Host specifies base environment variables injected into the provider process; engine merges session overrides on top.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Host supplies fallback executable search paths for PATH-less environments; engine probes them read-only.
    #[serde(default)]
    pub fallback_search_paths: Vec<String>,
    /// Host flags whether this provider originates from built-in presets; engine echoes it read-only.
    #[serde(default)]
    pub is_built_in: bool,
    /// Host classifies the provider adapter dialect; engine selects adapter behavior from it read-only.
    #[serde(default)]
    pub provider_kind: AgentProviderKind,
    /// Host optionally overrides the ACP connection handshake timeout in seconds; engine enforces it on connect.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_timeout_secs: Option<u64>,
}

/// `providers.remove` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderRemoveRequest {
    /// Host identifies the registered provider manifest ID to remove; engine deletes it from runtime manifests.
    pub provider_id: String,
}

/// `provider.probe` request payload (runs ACP `initialize` + optional `session/new` probe).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderProbeRequest {
    /// Client selects the provider manifest ID to probe; engine executes a short-lived probe against it.
    pub provider_id: String,
    /// Client optionally sets the probe process working directory; engine falls back to a default directory when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,
    /// Client enables a temporary `session/new` probe to discover live config options and slash commands; engine runs it read-only.
    #[serde(default)]
    pub include_session_probe: bool,
    /// Client enables per-model config option discovery during probing; engine runs it read-only.
    #[serde(default)]
    pub include_model_config_probe: bool,
    /// Client supplies temporary environment overrides for this probe invocation; engine never persists them globally.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `provider.auth` request payload (runs ACP `authenticate`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAuthRequest {
    /// Client selects the provider manifest ID to authenticate; engine spawns it to run ACP `authenticate`.
    pub provider_id: String,
    /// Client selects the ACP auth method ID advertised by the provider; engine forwards it verbatim.
    pub method_id: String,
    /// Client optionally sets the working directory for the auth process; engine reads it on spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,
    /// Client optionally passes provider-specific auth metadata; engine forwards it verbatim to ACP `authenticate`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
    /// Client requests an ACP `logout` prior to re-authenticating; engine runs it before `authenticate`.
    #[serde(default)]
    pub logout_first: bool,
    /// Client supplies temporary environment overrides for this auth invocation; engine does not persist them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `provider.auth.cancel` request payload (aborts an in-flight `provider.auth`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAuthCancelRequest {
    /// Client identifies the provider whose in-flight auth process should be cancelled; engine terminates that task.
    pub provider_id: String,
}

/// `provider.logout` request payload (runs ACP `logout`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderLogoutRequest {
    /// Client selects the provider manifest ID to log out; engine executes ACP `logout` against it.
    pub provider_id: String,
    /// Client optionally sets the working directory for the logout process; engine reads it on spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,
    /// Client supplies temporary environment overrides for this logout invocation; engine does not persist them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `provider.query` request payload (runs a short-lived ACP provider query such as
/// extension RPCs like `_x.ai/billing` or a one-shot prompt like Codex `/status`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderQueryRequest {
    /// Client selects the provider manifest ID to query; engine spawns a short-lived process for it.
    pub provider_id: String,
    /// Client optionally sets the working directory for the query process; engine reads it on spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,
    /// Client specifies required ACP extension RPC methods to invoke after `initialize`; engine fails the query if any errors.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extension_methods: Vec<String>,
    /// Client specifies optional ACP extension RPC methods whose failures engine ignores.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub optional_extension_methods: Vec<String>,
    /// Client optionally supplies a one-shot prompt executed inside a temporary session; engine returns its collected reply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_text: Option<String>,
    /// Client supplies temporary environment overrides for this query invocation; engine does not persist them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `approval.requested` event payload broadcast by an owning Node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalRequestedEvent {
    /// Engine mints this unique approval correlation ID; clients echo it verbatim in `approval.decide`.
    pub approval_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
    /// Engine sets the originating side-branch ID when a branch requested approval; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
    pub kind: ApprovalKind,
    /// Engine stamps the UTC RFC 3339 time when the approval arrived; clients treat it as read-only.
    pub received_at: String,
    /// Engine optionally stamps the approval expiration time; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    /// Engine populates normalized permission details when `kind` is `Permission`; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission: Option<PendingPermissionPayload>,
    /// Engine populates the interactive question payload when `kind` is `Question`; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub question: Option<Value>,
}

/// `projects.add` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectAddRequest {
    /// Client supplies the absolute filesystem root directory to register; engine stores it verbatim.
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
    /// Client mints a unique transfer ID for chunk correlation; engine tracks staged transfer state under it.
    pub transfer_id: String,
    /// Client optionally declares transfer direction (`upload`/`download`); engine validates it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Client optionally specifies the target workspace directory for staging; engine validates and scopes writes inside it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    /// Client supplies the requested original filename; engine sanitizes it before creating the staged file.
    pub filename: String,
    /// Client optionally supplies the file's MIME type; engine records and echoes it on commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    /// Client declares the expected total file size in bytes; engine enforces size limits and completion checks against it.
    pub byte_size: u64,
    /// Client optionally declares the expected hex SHA-256 digest; engine verifies it before commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// Client optionally selects the staging destination scope; engine resolves the staging root from it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_scope: Option<String>,
    /// Client optionally hints the preferred transfer transport; engine treats it as read-only metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_transport: Option<String>,
}

/// `node.file.transfer.chunk` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeFileTransferChunkRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Client echoes the `transfer_id` from init; engine appends the chunk to that staged transfer.
    pub transfer_id: String,
    /// Client supplies the byte offset for this chunk; engine verifies sequential contiguity against it.
    pub offset: u64,
    /// Client encodes chunk bytes as base64; engine decodes and streams them into the staged file.
    pub data_base64: String,
    /// Client optionally marks the final chunk in the stream; engine treats it as an advisory EOF indicator.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_last: Option<bool>,
}

/// `node.file.transfer.commit` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeFileTransferCommitRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Client echoes the `transfer_id` to finalize; engine validates and commits the staged file.
    pub transfer_id: String,
    /// Client optionally supplies a final hex SHA-256 checksum; engine verifies it before finalizing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
}

/// `node.file.transfer.abort` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeFileTransferAbortRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Client echoes the `transfer_id` to cancel; engine discards the staged transfer and temp file.
    pub transfer_id: String,
    /// Client optionally provides a cancellation reason for diagnostics; engine logs it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Canonical staged file descriptor returned upon `node.file.transfer.commit`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeFileTransferResultFile {
    /// Engine echoes the committed transfer ID; clients correlate it read-only.
    pub transfer_id: String,
    /// Engine returns the final filesystem path of the staged file on the node; clients attach it read-only.
    pub resolved_path: String,
    /// Engine returns the human-readable filename for UI display; clients treat it as read-only.
    pub display_name: String,
    /// Engine returns the filesystem-safe sanitized filename written to disk; clients treat it as read-only.
    pub sanitized_filename: String,
    /// Engine returns the resolved MIME media type; clients treat it as read-only.
    pub mime_type: String,
    /// Engine reports the verified byte length written to disk; clients treat it as read-only.
    pub byte_size: u64,
    /// Engine reports the computed hex SHA-256 digest of the committed file; clients treat it as read-only.
    pub sha256: String,
    /// Engine flags whether the MIME type represents an image; clients treat it as read-only.
    pub is_image: bool,
}

/// `projects.list.result` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectsListResult {
    /// Engine returns the current list of registered project records; clients treat it as read-only.
    pub projects: Vec<ProjectRecord>,
}

/// `session.list.result` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionListResult {
    /// Engine returns session headers sorted deterministically by `updated_at` DESC then `id` ASC; clients treat them as read-only.
    pub sessions: Vec<SessionHeader>,
}
