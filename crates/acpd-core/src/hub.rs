//! Top-contract Polyglot Node/Hub Protocol v1 types (`spec/hub-protocol-v1.schema.json`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::acp::{
    AvailableCommand, ConfigOption, ContentBlock, GoalSnapshot, PermissionOption, PlanEntry,
    StopReason, TokenUsage, ToolCallContent, ToolCallLocation, ToolCallStatus,
};

/// Top-level wire envelope for Polyglot Node/Hub Protocol v1.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Envelope<T = Value> {
    pub version: u32,
    pub id: String,
    #[serde(rename = "type")]
    pub message_type: String,
    pub timestamp: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    pub payload: T,
}

impl<T> Envelope<T> {
    /// Creates a protocol v1 envelope with the given type, id, timestamp, and payload.
    pub fn new(
        id: impl Into<String>,
        message_type: impl Into<String>,
        timestamp: impl Into<String>,
        payload: T,
    ) -> Self {
        Self {
            version: crate::HUB_PROTOCOL_VERSION,
            id: id.into(),
            message_type: message_type.into(),
            timestamp: timestamp.into(),
            node_id: None,
            correlation_id: None,
            payload,
        }
    }
}

impl Envelope<Value> {
    /// Creates a protocol v1 envelope by serializing a strongly typed payload struct.
    pub fn from_typed<T: Serialize>(
        id: impl Into<String>,
        message_type: impl Into<String>,
        timestamp: impl Into<String>,
        payload: &T,
    ) -> serde_json::Result<Self> {
        Ok(Self::new(
            id,
            message_type,
            timestamp,
            serde_json::to_value(payload)?,
        ))
    }
}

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

/// High-level lifecycle status of a chat session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    #[default]
    Idle,
    Connecting,
    Running,
    NeedsPermission,
    Error,
}

/// High-level agent activity state matching `AgentActivityState`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentActivityState {
    #[default]
    Idle,
    Thinking,
    Talking,
    Working,
    NeedsPermission,
    Done,
    Error,
}

/// Reason a session's FIFO prompt queue is paused.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromptQueuePauseReason {
    #[default]
    None,
    Cancelled,
    Error,
    PendingPermission,
    PendingQuestion,
    Restored,
    Manual,
}

/// Attachment category attached to a user prompt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComposerAttachmentKind {
    File,
    Folder,
    Image,
    Session,
    Quote,
}

/// Persisted summary of a prompt attachment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptAttachmentSummary {
    pub kind: ComposerAttachmentKind,
    pub display_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_entry_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_entry_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_turn_index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quoted_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
}

/// Full composer attachment payload accepted on `prompt.send` (aligned with Hub Protocol v1
/// `ComposerAttachment`, including inline base64 image bytes).
///
/// Converted into lightweight [`PromptAttachmentSummary`] before persisting into transcripts
/// or broadcasting deltas so raw base64 payloads never bloat `polyglot.db` or delta rings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptAttachmentInput {
    pub kind: ComposerAttachmentKind,
    pub display_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relative_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub byte_size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_base64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_entry_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_entry_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_turn_index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quoted_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
}

impl PromptAttachmentInput {
    /// Strips binary payload fields and returns the persisted transcript summary.
    pub fn into_summary(self) -> PromptAttachmentSummary {
        PromptAttachmentSummary {
            kind: self.kind,
            display_name: self.display_name,
            path: self.path.or(self.relative_path),
            size_label: self.size_label,
            source_session_id: self.source_session_id,
            source_entry_id: self.source_entry_id,
            source_entry_ids: self.source_entry_ids,
            turn_index: self.turn_index,
            end_turn_index: self.end_turn_index,
            quoted_text: self.quoted_text,
            comment: self.comment,
            project_name: self.project_name,
            workspace_path: self.workspace_path,
        }
    }
}

/// Context window and token usage metrics for a session.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionUsage {
    #[serde(default)]
    pub context_used: u64,
    #[serde(default)]
    pub context_size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_usage: Option<TokenUsage>,
}

/// Lazy header-only session metadata transmitted in `node.inventory` and `session.list`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionHeader {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    pub workspace_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_branch: Option<String>,
    pub has_workspace: bool,
    pub agent_id: String,
    pub pinned: bool,
    pub status: SessionStatus,
    #[serde(default)]
    pub activity_state: AgentActivityState,
    #[serde(default)]
    pub is_active: bool,
    #[serde(default)]
    pub is_connected: bool,
    #[serde(default)]
    pub is_cold_restored: bool,
    pub entry_count: u64,
    #[serde(default)]
    pub queued_prompt_count: u32,
    #[serde(default)]
    pub has_pending_permission: bool,
    #[serde(default)]
    pub has_pending_question: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_tier_label: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub participating_agent_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_model_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_thought_level_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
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

/// Normalized transcript entry aligned 1:1 with `TranscriptEntry` in `polyglot-client`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum TranscriptEntry {
    UserPrompt {
        id: String,
        timestamp: String,
        text: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        attachments: Vec<PromptAttachmentSummary>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        invoked_skill_label: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compat_notice: Option<String>,
        #[serde(default)]
        is_steered: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source_session_title: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delegation_depth: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sender_device_name: Option<String>,
    },
    LocalShell {
        id: String,
        timestamp: String,
        command: String,
        working_directory: String,
        #[serde(default)]
        stdout: String,
        #[serde(default)]
        stderr: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(default)]
        is_running: bool,
        #[serde(default = "default_true")]
        shared_with_agent: bool,
        #[serde(default)]
        context_delivered: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
    },
    ProviderHandoff {
        id: String,
        timestamp: String,
        from_agent_id: String,
        to_agent_id: String,
        to_agent_name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        to_model_label: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary_note: Option<String>,
    },
    Thought {
        id: String,
        timestamp: String,
        text: String,
        started_at: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        completed_at: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model_label: Option<String>,
    },
    AssistantMessage {
        id: String,
        timestamp: String,
        text: String,
        is_streaming: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model_label: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_usage: Option<TokenUsage>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_duration_ms: Option<u64>,
    },
    ToolCall {
        id: String,
        timestamp: String,
        tool_call_id: String,
        title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<String>,
        status: ToolCallStatus,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        locations: Vec<ToolCallLocation>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        content: Vec<ToolCallContent>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_input: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_output: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
    },
}

fn default_true() -> bool {
    true
}

/// 16 ms coalesced transcript/session delta batch (`session.delta`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionDelta {
    pub session_id: String,
    pub seq: u64,
    #[serde(default = "default_coalesce_window_ms")]
    pub coalesce_window_ms: u32,
    pub ops: Vec<TranscriptDeltaOp>,
}

fn default_coalesce_window_ms() -> u32 {
    crate::DEFAULT_DELTA_COALESCE_WINDOW_MS
}

/// Single delta operation inside a [`SessionDelta`] batch.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", rename_all_fields = "camelCase")]
pub enum TranscriptDeltaOp {
    EntryAppend {
        entry: TranscriptEntry,
    },
    TextAppend {
        entry_id: String,
        field: String,
        delta: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        is_streaming: Option<bool>,
    },
    EntryFinalize {
        entry_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        completed_at: Option<String>,
        #[serde(default)]
        is_streaming: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_usage: Option<TokenUsage>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_duration_ms: Option<u64>,
    },
    ToolCallPatch {
        entry_id: String,
        tool_call_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<ToolCallStatus>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        locations: Option<Vec<ToolCallLocation>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content: Option<Vec<ToolCallContent>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_input: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_output: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terminal_output_delta: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terminal_meta_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terminal_exit_code: Option<i32>,
    },
    PlanReplace {
        entries: Vec<PlanEntry>,
    },
    GoalUpdate {
        goal: Option<GoalSnapshot>,
    },
    UsageUpdate {
        usage: SessionUsage,
    },
    ConfigOptionsReplace {
        config_options: Vec<ConfigOption>,
    },
    CommandsReplace {
        commands: Vec<AvailableCommand>,
    },
    StatusUpdate {
        status: SessionStatus,
        activity_state: AgentActivityState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_stop_reason: Option<StopReason>,
    },
    TitleUpdate {
        title: String,
    },
    EntryUpdate {
        entry_id: String,
        entry: TranscriptEntry,
    },
    QueueReplace {
        queued_prompts: Vec<QueuedPromptRecord>,
        #[serde(default)]
        is_paused: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pause_reason: Option<String>,
    },
    AffinitiesReplace {
        provider_affinities: BTreeMap<String, ProviderAffinityRecord>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        acp_session_id: Option<String>,
    },
    SteerStateUpdate {
        phase: SteerPhase,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        buffered_prompts: Vec<QueuedPromptRecord>,
    },
    BackgroundTasksReplace {
        tasks: Vec<BackgroundTaskRecord>,
    },
}

/// Mid-turn steering lifecycle phase for Tier-2 graceful / hard interruption (ADR-0002).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SteerPhase {
    #[default]
    Idle,
    AwaitingToolBoundary,
    Cancelling,
}

impl SteerPhase {
    pub fn is_idle(&self) -> bool {
        *self == Self::Idle
    }
}

/// Kind of detached / long-running background activity tracked independently of foreground turns.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackgroundTaskKind {
    Timer,
    Cron,
    Daemon,
    Monitor,
    Subagent,
    Terminal,
    ToolCall,
    #[default]
    Other,
}

/// Lifecycle status of a detached background task.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackgroundTaskStatus {
    #[default]
    Running,
    Completed,
    Failed,
    Stopped,
}

/// Detached background / scheduled / monitoring task tracked outside foreground turn settlement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundTaskRecord {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    pub title: String,
    #[serde(default)]
    pub kind: BackgroundTaskKind,
    #[serde(default)]
    pub status: BackgroundTaskStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Per-provider native ACP session affinity returned to the Control Plane / Host for storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAffinityRecord {
    pub acp_session_id: String,
    #[serde(default)]
    pub synced_entry_count: u64,
}

/// Serializable queued prompt item synchronized via snapshots and `QueueReplace` deltas.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueuedPromptRecord {
    pub id: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocks: Vec<ContentBlock>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<PromptAttachmentSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_mode_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_device_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_depth: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegation_chain: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub config_overrides: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub restore_config_after_turn: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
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

/// Prompt dispatch mode (`prompt.send`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromptDispatchMode {
    #[default]
    Normal,
    Steer,
    Enqueue,
}

/// `prompt.send` request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptSendRequest {
    pub session_id: String,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocks: Vec<ContentBlock>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<PromptAttachmentInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invoked_skill_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compat_notice: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_mode_name: Option<String>,
    #[serde(default)]
    pub dispatch_mode: PromptDispatchMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_device_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_depth: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegation_chain: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_overrides: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bypass_permissions: Option<bool>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub config_overrides: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub restore_config_after_turn: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub force_interrupt: bool,
}

/// `orchestration.send_to_session` cross-session/cross-device dispatch request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendToSessionRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub prompt: String,
    #[serde(default)]
    pub wait_for_turn: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_sec: Option<u32>,
    #[serde(default = "default_true")]
    pub queue_if_busy: bool,
    #[serde(default)]
    pub select: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegation_chain: Vec<String>,
}

/// `ack` correlated acknowledgement payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AckPayload {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionHeader>,
    #[serde(flatten, default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extra: BTreeMap<String, Value>,
}

/// `error` correlated error payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorPayload {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// `session.create` request payload.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionCreateRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thought_level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_id: Option<String>,
    #[serde(default)]
    pub select: bool,
    #[serde(default)]
    pub create_folder_if_missing: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
    #[serde(default)]
    pub bypass_permissions: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_options: Vec<ConfigOption>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_commands: Vec<AvailableCommand>,
}

/// `session.hydrate` stateless cold-resume hydration payload supplied by the Control Plane / Host.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionHydrateRequest {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default)]
    pub workspace_path: String,
    pub agent_id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_title: Option<String>,
    #[serde(default)]
    pub pinned: bool,
    #[serde(default)]
    pub entries: Vec<TranscriptEntry>,
    #[serde(default)]
    pub plan: Vec<PlanEntry>,
    #[serde(default)]
    pub config_options: Vec<ConfigOption>,
    #[serde(default)]
    pub available_commands: Vec<AvailableCommand>,
    #[serde(default)]
    pub provider_affinities: BTreeMap<String, ProviderAffinityRecord>,
    #[serde(default)]
    pub initial_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
    #[serde(default)]
    pub bypass_permissions: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queued_prompts: Vec<QueuedPromptRecord>,
    #[serde(default)]
    pub is_queue_paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_pause_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub participating_agent_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
}

/// `session.update` request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionUpdateRequest {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_overrides: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bypass_permissions: Option<bool>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub config_overrides: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub restore_config_after_turn: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub force_interrupt: bool,
}

/// `session.delete` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionIdRequest {
    pub session_id: String,
}

/// `session.disconnect` request payload.
///
/// When `evict` is `true`, `acpd-core` also releases the cold in-memory session transcript and
/// delta ring after tearing down the child process (the Host remains the durable source of truth
/// and re-hydrates via `session.hydrate` if the session is later reopened).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionDisconnectRequest {
    pub session_id: String,
    #[serde(default)]
    pub evict: bool,
}

/// `session.fork` request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionForkRequest {
    pub source_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `session.switch_provider` request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSwitchProviderRequest {
    pub session_id: String,
    pub target_agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_agent_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_model_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_overrides: Option<BTreeMap<String, String>>,
}

/// `session.goal.control` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionGoalControlRequest {
    pub session_id: String,
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objective: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_budget: Option<u64>,
}

/// `session.entry.append` generic read-only host ledger request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEntryAppendRequest {
    pub session_id: String,
    pub entry: TranscriptEntry,
    #[serde(default)]
    pub upsert: bool,
}

/// `session.diffs.read` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionDiffsReadRequest {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

/// One diff item returned in `session.diffs.result`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionDiffRecord {
    pub entry_id: String,
    pub tool_call_id: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_text: Option<String>,
    pub new_text: String,
}

/// `session.diffs.result` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionDiffsResult {
    pub session_id: String,
    pub diffs: Vec<SessionDiffRecord>,
}

/// `prompt.queue.control` request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptQueueControlRequest {
    pub session_id: String,
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocks: Option<Vec<ContentBlock>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_mode_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_reason: Option<String>,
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

/// `session.config.set` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionConfigSetRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
    pub config_id: String,
    pub value: String,
}

/// `session.subscribe` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSubscribeRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub include_thoughts: Option<bool>,
}

/// `session.unsubscribe` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionUnsubscribeRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
}

/// `approval.requested` event payload broadcast by an owning Node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalRequestedEvent {
    pub approval_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
    pub kind: ApprovalKind,
    pub received_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission: Option<PendingPermissionPayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub question: Option<Value>,
}

/// `session.snapshot` payload emitted when a client subscribes to a session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSnapshotEvent {
    pub header: SessionHeader,
    pub seq: u64,
    #[serde(default)]
    pub entries: Vec<TranscriptEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub plan: Vec<PlanEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<SessionUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<GoalSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_options: Vec<ConfigOption>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_commands: Vec<AvailableCommand>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_approvals: Vec<ApprovalRequestedEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub provider_affinities: BTreeMap<String, ProviderAffinityRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queued_prompts: Vec<QueuedPromptRecord>,
    #[serde(default)]
    pub is_queue_paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_pause_reason: Option<String>,
    #[serde(default)]
    pub bypass_permissions: bool,
    #[serde(default, skip_serializing_if = "SteerPhase::is_idle")]
    pub steer_phase: SteerPhase,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steer_buffer: Vec<QueuedPromptRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub background_tasks: Vec<BackgroundTaskRecord>,
}

/// `prompt.cancel` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptCancelRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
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

/// `session.search` FTS5 query request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSearchRequest {
    pub query: String,
    #[serde(default = "default_search_limit")]
    pub limit: usize,
}

fn default_search_limit() -> usize {
    25
}

/// Single FTS5 transcript match.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSearchHit {
    pub session_id: String,
    pub entry_id: String,
    pub snippet: String,
}

/// `session.search.result` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSearchResult {
    pub query: String,
    pub hits: Vec<SessionSearchHit>,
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

/// `engine.lagged` payload emitted when a local event consumer lags behind the engine broadcast channel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineLaggedEvent {
    pub skipped: u64,
}

impl EngineLaggedEvent {
    /// Builds a valid Hub Protocol v1 `engine.lagged` envelope.
    pub fn into_envelope(skipped: u64, node_id: Option<String>) -> Envelope<Self> {
        let mut env = Envelope::new(
            format!("lag_{}", uuid::Uuid::new_v4().simple()),
            "engine.lagged",
            crate::now_rfc3339(),
            Self { skipped },
        );
        env.node_id = node_id;
        env
    }
}

/// Failure modes when parsing an incoming [`Envelope`] into a strongly typed [`InboundCommand`].
#[derive(Debug)]
pub enum InboundParseError {
    /// Valid protocol notifications/acks that `AcpdEngine` intentionally ignores.
    Ignored,
    /// Desktop host RPCs defined in Hub Protocol v1 that headless `acpd` does not execute.
    UnsupportedInHeadlessAcpd(String),
    /// Unrecognized message type.
    UnsupportedType(String),
    /// Recognized message type whose JSON payload failed typed deserialization.
    InvalidPayload(serde_json::Error),
}

/// Strongly typed inbound command set handled by [`crate::engine::AcpdEngine`].
#[derive(Debug, Clone)]
pub enum InboundCommand {
    ProjectsList,
    ProjectsAdd(ProjectAddRequest),
    ProjectsUpdate(ProjectUpdateRequest),
    ProjectsRemove(ProjectRemoveRequest),
    SessionList,
    SessionCreate(SessionCreateRequest),
    SessionHydrate(SessionHydrateRequest),
    SessionUpdate(SessionUpdateRequest),
    SessionDelete(SessionIdRequest),
    SessionDisconnect(SessionDisconnectRequest),
    SessionFork(SessionForkRequest),
    SessionSwitchProvider(SessionSwitchProviderRequest),
    SessionGoalControl(SessionGoalControlRequest),
    SessionEntryAppend(SessionEntryAppendRequest),
    SessionDiffsRead(SessionDiffsReadRequest),
    SessionSubscribe(SessionSubscribeRequest),
    SessionUnsubscribe(SessionUnsubscribeRequest),
    SessionConfigSet(SessionConfigSetRequest),
    SessionSearch(SessionSearchRequest),
    PromptSend(PromptSendRequest),
    PromptCancel(PromptCancelRequest),
    PromptQueueControl(PromptQueueControlRequest),
    ApprovalDecide(ApprovalDecideRequest),
    SendToSession(SendToSessionRequest),
    ProvidersUpsert(ProviderUpsertRequest),
    ProvidersRemove(ProviderRemoveRequest),
    ProviderProbe(ProviderProbeRequest),
    ProviderAuth(ProviderAuthRequest),
    ProviderAuthCancel(ProviderAuthCancelRequest),
    ProviderLogout(ProviderLogoutRequest),
    ProviderQuery(ProviderQueryRequest),
    NodeFileTransferInit(NodeFileTransferInitRequest),
    NodeFileTransferChunk(NodeFileTransferChunkRequest),
    NodeFileTransferCommit(NodeFileTransferCommitRequest),
    NodeFileTransferAbort(NodeFileTransferAbortRequest),
}

impl InboundCommand {
    /// Parses a wire `message_type` + `payload` pair into a strongly typed command.
    pub fn parse(message_type: &str, payload: Value) -> Result<Self, InboundParseError> {
        let decode = |err| InboundParseError::InvalidPayload(err);
        match message_type {
            "ack" | "node.presence" | "node.heartbeat" | "approval.resolved" => {
                Err(InboundParseError::Ignored)
            }
            "projects.list" => Ok(Self::ProjectsList),
            "projects.add" => serde_json::from_value(payload)
                .map(Self::ProjectsAdd)
                .map_err(decode),
            "projects.update" => serde_json::from_value(payload)
                .map(Self::ProjectsUpdate)
                .map_err(decode),
            "projects.remove" => serde_json::from_value(payload)
                .map(Self::ProjectsRemove)
                .map_err(decode),
            "session.list" => Ok(Self::SessionList),
            "session.create" => serde_json::from_value(payload)
                .map(Self::SessionCreate)
                .map_err(decode),
            "session.hydrate" => serde_json::from_value(payload)
                .map(Self::SessionHydrate)
                .map_err(decode),
            "session.update" => serde_json::from_value(payload)
                .map(Self::SessionUpdate)
                .map_err(decode),
            "session.delete" => serde_json::from_value(payload)
                .map(Self::SessionDelete)
                .map_err(decode),
            "session.disconnect" => serde_json::from_value(payload)
                .map(Self::SessionDisconnect)
                .map_err(decode),
            "session.fork" => serde_json::from_value(payload)
                .map(Self::SessionFork)
                .map_err(decode),
            "session.switch_provider" => serde_json::from_value(payload)
                .map(Self::SessionSwitchProvider)
                .map_err(decode),
            "session.goal.control" => serde_json::from_value(payload)
                .map(Self::SessionGoalControl)
                .map_err(decode),
            "session.entry.append" => serde_json::from_value(payload)
                .map(Self::SessionEntryAppend)
                .map_err(decode),
            "session.diffs.read" => serde_json::from_value(payload)
                .map(Self::SessionDiffsRead)
                .map_err(decode),
            "session.subscribe" => serde_json::from_value(payload)
                .map(Self::SessionSubscribe)
                .map_err(decode),
            "session.unsubscribe" => serde_json::from_value(payload)
                .map(Self::SessionUnsubscribe)
                .map_err(decode),
            "session.config.set" => serde_json::from_value(payload)
                .map(Self::SessionConfigSet)
                .map_err(decode),
            "session.search" => serde_json::from_value(payload)
                .map(Self::SessionSearch)
                .map_err(decode),
            "prompt.send" | "session.prompt" => serde_json::from_value(payload)
                .map(Self::PromptSend)
                .map_err(decode),
            "prompt.cancel" => serde_json::from_value(payload)
                .map(Self::PromptCancel)
                .map_err(decode),
            "prompt.queue.control" => serde_json::from_value(payload)
                .map(Self::PromptQueueControl)
                .map_err(decode),
            "approval.decide" | "approval.decision" => serde_json::from_value(payload)
                .map(Self::ApprovalDecide)
                .map_err(decode),
            "orchestration.send_to_session" | "session.dispatch" => serde_json::from_value(payload)
                .map(Self::SendToSession)
                .map_err(decode),
            "providers.upsert" => serde_json::from_value(payload)
                .map(Self::ProvidersUpsert)
                .map_err(decode),
            "providers.remove" => serde_json::from_value(payload)
                .map(Self::ProvidersRemove)
                .map_err(decode),
            "provider.probe" => serde_json::from_value(payload)
                .map(Self::ProviderProbe)
                .map_err(decode),
            "provider.auth" => serde_json::from_value(payload)
                .map(Self::ProviderAuth)
                .map_err(decode),
            "provider.auth.cancel" => serde_json::from_value(payload)
                .map(Self::ProviderAuthCancel)
                .map_err(decode),
            "provider.logout" => serde_json::from_value(payload)
                .map(Self::ProviderLogout)
                .map_err(decode),
            "provider.query" => serde_json::from_value(payload)
                .map(Self::ProviderQuery)
                .map_err(decode),
            "node.file.transfer.init" => serde_json::from_value(payload)
                .map(Self::NodeFileTransferInit)
                .map_err(decode),
            "node.file.transfer.chunk" => serde_json::from_value(payload)
                .map(Self::NodeFileTransferChunk)
                .map_err(decode),
            "node.file.transfer.commit" => serde_json::from_value(payload)
                .map(Self::NodeFileTransferCommit)
                .map_err(decode),
            "node.file.transfer.abort" => serde_json::from_value(payload)
                .map(Self::NodeFileTransferAbort)
                .map_err(decode),
            "session.shell" | "shell.highlight" | "shell.complete" | "node.skills.list"
            | "node.file.read" | "node.file.write" | "node.mcp.call" => Err(
                InboundParseError::UnsupportedInHeadlessAcpd(message_type.to_string()),
            ),
            other => Err(InboundParseError::UnsupportedType(other.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_session_delta_envelope() {
        let delta = SessionDelta {
            session_id: "sess-1".to_string(),
            seq: 42,
            coalesce_window_ms: crate::DEFAULT_DELTA_COALESCE_WINDOW_MS,
            ops: vec![
                TranscriptDeltaOp::EntryAppend {
                    entry: TranscriptEntry::AssistantMessage {
                        id: "entry-1".to_string(),
                        timestamp: "2026-12-11T00:00:00Z".to_string(),
                        text: "Hello ".to_string(),
                        is_streaming: true,
                        message_id: Some("msg-1".to_string()),
                        agent_id: Some("agy".to_string()),
                        model_id: Some("gemini-4-neon".to_string()),
                        model_label: Some("Gemini 4 Neon".to_string()),
                        turn_usage: None,
                        turn_duration_ms: None,
                    },
                },
                TranscriptDeltaOp::TextAppend {
                    entry_id: "entry-1".to_string(),
                    field: "text".to_string(),
                    delta: "world!".to_string(),
                    is_streaming: Some(true),
                },
            ],
        };
        let env = Envelope::new("msg-42", "session.delta", "2026-12-11T00:00:00Z", delta);
        let encoded = serde_json::to_string(&env).expect("serialize envelope");
        let decoded: Envelope<SessionDelta> =
            serde_json::from_str(&encoded).expect("deserialize envelope");
        assert_eq!(decoded.version, crate::HUB_PROTOCOL_VERSION);
        assert_eq!(decoded.payload.coalesce_window_ms, 16);
        assert_eq!(decoded.payload.ops.len(), 2);
    }

    #[test]
    fn roundtrips_approval_arbitration() {
        let resolved = ApprovalResolvedEvent {
            approval_id: "apr-1".to_string(),
            node_id: Some("node-desktop-a".to_string()),
            session_id: "sess-1".to_string(),
            winner_device_id: Some("phone-1".to_string()),
            resolved_at: "2026-12-11T00:00:05Z".to_string(),
            outcome: ApprovalOutcome::PermissionSelected {
                option_id: "allow-once".to_string(),
            },
            already_resolved: false,
        };
        let json = serde_json::to_value(&resolved).expect("serialize approval");
        assert_eq!(json["outcome"]["kind"], "permission_selected");
        assert_eq!(json["outcome"]["optionId"], "allow-once");
        let back: ApprovalResolvedEvent =
            serde_json::from_value(json).expect("deserialize approval");
        assert_eq!(back, resolved);
    }
}
