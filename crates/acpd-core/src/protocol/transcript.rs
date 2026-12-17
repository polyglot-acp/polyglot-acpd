//! Session header, transcript entries, delta operations, steering, and background tasks.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::acp::{
    AvailableCommand, ConfigOption, ContentBlock, GoalSnapshot, PlanEntry, StopReason, TokenUsage,
    ToolCallContent, ToolCallLocation, ToolCallStatus,
};

use super::{
    default_true, is_false, is_zero_u32, is_zero_u64, BranchHandleRecord, ProviderAffinityRecord,
    SideBranchRecord,
};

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
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub mainline_epoch: u64,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub active_branch_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detached_at_epoch: Option<u64>,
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detached_at_epoch: Option<u64>,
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detached_at_epoch: Option<u64>,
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detached_at_epoch: Option<u64>,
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detached_at_epoch: Option<u64>,
        /// Side-branch ID whose reply or summary was landed into this canonical mainline entry (`ADR 0007`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary_of_branch_id: Option<String>,
        /// Actor (`User`, `Agent`, or `AutoDirect`) that committed this landed mainline entry (`ADR 0007`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        landed_by: Option<super::BranchLandedBy>,
        /// Shared merge-group ID converging 2+ sibling branches landed from the same anchor (`ADR 0007 v2 #1`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        merge_group_id: Option<String>,
        /// Self-contained immutable snapshot of `Thought` and `ToolCall` entries executed in the
        /// landed side branch (`ADR 0003 §2.3`). Ensures mainline rendering remains complete across
        /// Cloud Worker teardown, branch pruning, and branch reopening.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        landed_trace: Vec<TranscriptEntry>,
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detached_at_epoch: Option<u64>,
    },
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
    MainlineReset {
        anchor_entry_id: String,
        previous_epoch: u64,
        mainline_epoch: u64,
        #[serde(default)]
        detached_entry_ids: Vec<String>,
        #[serde(default)]
        detached_branch_ids: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        unlanded_branch_ids: Vec<String>,
    },
    MainlineUndoReset {
        restored_epoch: u64,
        mainline_epoch: u64,
        #[serde(default)]
        restored_entry_ids: Vec<String>,
        #[serde(default)]
        restored_branch_ids: Vec<String>,
    },
    SideBranchesReplace {
        side_branches: Vec<SideBranchRecord>,
    },
    BranchHandlesReplace {
        branch_handles: Vec<BranchHandleRecord>,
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
