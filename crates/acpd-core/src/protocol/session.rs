//! Session lifecycle, prompt dispatch, search, diff, and snapshot payloads.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::acp::{
    AvailableCommand, CompactionTrigger, ConfigOption, ContentBlock, GoalSnapshot, PlanEntry,
};

use super::{
    default_true, is_false, is_zero_u64, ApprovalRequestedEvent, BackgroundTaskRecord,
    BranchHandleRecord, CompactionPolicy, HookSubscription, PromptAttachmentInput,
    ProviderAffinityRecord, QueuedPromptRecord, SessionHeader, SessionUsage, SideBranchRecord,
    SteerPhase, TranscriptEntry,
};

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
    pub source_node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_depth: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegation_chain: Vec<String>,
    /// Explicit per-turn opt-in authorizing parent LLM auto-wakeup on `orchestration.child_completed`
    /// (`TD-002a`). When `None`, inherits the session default (`false` unless explicitly opted in).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify_parent_on_complete: Option<bool>,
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
///
/// Origin: Hub Protocol v1, `ADR 0005` (permission/session-creation symmetry with
/// `session.create`), and `ADR 0008` (opt-in lifecycle hook subscriptions).
/// Invariant: When `session_id` is omitted (implicit session creation), `bypass_permissions`,
/// `mcp_servers`, and `hook_subscriptions` explicitly override settings when `Some(...)`, or
/// inherit the local calling session's values when `None` (defaulting to safe empty/false when
/// no local caller session exists).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
    /// Explicit permission bypass override when creating a new target session (`ADR 0005`).
    /// When `None`, implicit creation inherits the calling session's `bypass_permissions` flag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bypass_permissions: Option<bool>,
    /// Explicit MCP server definitions for an implicitly created target session (`ADR 0005`).
    /// When `None`, implicit creation inherits the local calling session's `mcp_servers`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<Vec<Value>>,
    /// Explicit opt-in protocol-boundary hook subscriptions for an implicitly created target
    /// session (`ADR 0008`). When `None`, implicit creation inherits the local calling session's
    /// `hook_subscriptions`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_subscriptions: Option<Vec<HookSubscription>>,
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
    /// Explicit opt-in authorizing parent LLM auto-wakeup when the dispatched child turn settles
    /// (`TD-002a`). Defaults to `false` so child completion emits `orchestration.child_completed`
    /// for real-time UI/fleet updates without waking the parent LLM.
    #[serde(default, skip_serializing_if = "is_false")]
    pub notify_parent_on_complete: bool,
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
    /// Optional dual-track auto-compaction policy for this session (`ADR 0004`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_policy: Option<CompactionPolicy>,
    /// Optional opt-in protocol-boundary blocking hook subscriptions (`ADR 0008`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hook_subscriptions: Vec<HookSubscription>,
    /// Optional parent session ID linking this session as a child in orchestration trees (`TD-002a`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    /// Optional owning node ID of the parent session for deterministic cross-node routing (`TD-002a`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_node_id: Option<String>,
    /// Explicit opt-in authorizing parent LLM auto-wakeup on child turn settlement (`TD-002a`).
    /// Defaults to `false`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub notify_parent_on_complete: bool,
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
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub mainline_epoch: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub side_branches: Vec<SideBranchRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub branch_handles: Vec<BranchHandleRecord>,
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
    /// Optional owning node ID of the parent session restored across cold hydration (`TD-002a`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_node_id: Option<String>,
    /// Explicit session-level opt-in authorizing parent LLM auto-wakeup on child completion (`TD-002a`).
    /// Defaults to `false`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub notify_parent_on_complete: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub participating_agent_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    /// Optional dual-track auto-compaction policy restored with the session (`ADR 0004`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_policy: Option<CompactionPolicy>,
    /// Optional persisted session usage snapshot restored with the session so percentage-based
    /// compaction budgets resolve accurately before the next live `usage_update`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Box<crate::hub::SessionUsage>>,
    /// Optional opt-in protocol-boundary blocking hook subscriptions (`ADR 0008`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hook_subscriptions: Vec<HookSubscription>,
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
    /// Optional updated dual-track auto-compaction policy (`ADR 0004`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_policy: Option<CompactionPolicy>,
    /// Optional updated protocol-boundary hook subscriptions (`ADR 0008`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_subscriptions: Option<Vec<HookSubscription>>,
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
    /// Optional updated dual-track auto-compaction policy for the target provider (`ADR 0004`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_policy: Option<CompactionPolicy>,
}

/// `session.compact` request payload invoking unified provider compaction (`ADR 0004`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionCompactRequest {
    pub session_id: String,
    /// Optional focus instructions passed to `/compact <instructions>` or native RPC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// Trigger classification (defaults to `Manual`).
    #[serde(default)]
    pub trigger: Option<CompactionTrigger>,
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
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub mainline_epoch: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub side_branches: Vec<SideBranchRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub branch_handles: Vec<BranchHandleRecord>,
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

/// `session.background_task.cancel` request payload (`TD-002a`).
///
/// Origin: Hub Protocol v1 (`spec/hub-protocol-v1.schema.json`, `TD-002a`).
/// Invariant: Stops a single detached background task (or tracked local child session)
/// without cancelling or tearing down the parent session's foreground turn or connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBackgroundTaskCancelRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
    pub task_id: String,
}

/// Terminal execution outcome carried by an asynchronous `orchestration.child_completed`
/// push event (`TD-002a`).
///
/// Origin: Hub Protocol v1 (`spec/hub-protocol-v1.schema.json`, `TD-002a`).
/// Invariant: Strictly separate from synchronous blocking `ADR 0008` `host.hook.invoke` gates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChildCompletionStatus {
    Completed,
    Failed,
    Cancelled,
}

/// Asynchronous push event emitted when a child session turn settles (`TD-002a`).
///
/// Origin: Hub Protocol v1 (`spec/hub-protocol-v1.schema.json`, `TD-002a`).
/// Invariant: Strictly separate from synchronous `ADR 0008` `host.hook.invoke` gates.
/// Always emitted/forwarded over the Hub so clients update child status / fleet drawers
/// in real time; parent LLM auto-wakeup is strictly opt-in (`notify_parent_on_complete == true`,
/// defaulting to `false`) and never interrupts an active parent turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChildCompletedEvent {
    /// Optional owning node ID of the parent session for deterministic cross-node Hub routing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_node_id: Option<String>,
    /// Parent session ID that spawned or dispatched this child turn.
    pub parent_session_id: String,
    /// Child session ID whose turn settled.
    pub child_session_id: String,
    /// Originating node ID where the child session executed.
    pub source_node_id: String,
    /// Explicit child session ID for cross-node routing parity with `childSessionId`.
    pub source_session_id: String,
    /// Terminal turn settlement status (`completed`, `failed`, or `cancelled`).
    pub status: ChildCompletionStatus,
    /// Bounded compact summary of the child turn output or error detail.
    pub summary: String,
    /// UTC ISO-8601 / RFC 3339 timestamp when the child turn settled.
    pub completed_at: String,
    /// Explicit opt-in authorizing parent LLM auto-wakeup. Defaults to `false`.
    #[serde(default)]
    pub notify_parent_on_complete: bool,
}

/// Transcript scope filter for `session.search` (ADR 0007 §5.2).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionSearchScope {
    #[default]
    Mainline,
    Branch,
    AllActive,
}

/// `session.search` FTS5 query request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSearchRequest {
    pub query: String,
    #[serde(default)]
    pub include_detached: bool,
    #[serde(default)]
    pub scope: SessionSearchScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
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
