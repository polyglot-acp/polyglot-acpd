//! Session header, transcript entries, delta operations, steering, and background tasks.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::acp::{
    AvailableCommand, CompactionStatus, CompactionTrigger, ConfigOption, ContentBlock,
    GoalSnapshot, PlanEntry, StopReason, TokenUsage, ToolCallContent, ToolCallLocation,
    ToolCallStatus,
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
    /// Client sets this user-facing attachment label on send; engine persists and echoes it read-only.
    pub display_name: String,
    /// Client supplies the referenced file or folder path when applicable; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Client supplies a human-readable size badge; engine persists and echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_label: Option<String>,
    /// Client sets the referenced session ID for session/quote attachments; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_id: Option<String>,
    /// Client sets the primary referenced transcript entry ID for quote attachments; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_entry_id: Option<String>,
    /// Client lists all referenced entry IDs for multi-entry quotes; engine echoes them read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_entry_ids: Vec<String>,
    /// Client supplies the 1-based start turn number for quoted context; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_index: Option<u32>,
    /// Client supplies the inclusive end turn number for multi-turn quotes; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_turn_index: Option<u32>,
    /// Client supplies the quoted excerpt displayed in transcript pills; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quoted_text: Option<String>,
    /// Client supplies an optional user annotation attached to a quote; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    /// Client supplies the display name of the quoted session's project; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,
    /// Client supplies the workspace path associated with a session or quote attachment; engine echoes it read-only.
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub kind: ComposerAttachmentKind,
    /// Client supplies the display label for this attachment; engine copies it into `PromptAttachmentSummary`.
    pub display_name: String,
    /// Client supplies the absolute local path on the owning node when available; engine uses it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Client supplies a workspace-relative fallback path; engine uses it read-only when `path` is absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relative_path: Option<String>,
    /// Client supplies a formatted size badge for UI display; engine copies it into the summary read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_label: Option<String>,
    /// Client supplies the MIME media type for inline or image attachments; engine reads it when building blocks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    /// Client supplies the raw attachment byte length; engine treats it as read-only metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub byte_size: Option<u64>,
    /// Client supplies ephemeral base64 image data for the turn; engine strips it before transcript persistence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_base64: Option<String>,
    /// Client supplies the referenced session ID for cross-session quotes; engine copies it into the summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_id: Option<String>,
    /// Client supplies the primary referenced transcript entry ID; engine copies it into the summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_entry_id: Option<String>,
    /// Client supplies all referenced entry IDs for multi-entry quotes; engine copies them into the summary.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_entry_ids: Vec<String>,
    /// Client supplies the 1-based start turn number for quoted context; engine copies it into the summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_index: Option<u32>,
    /// Client supplies the inclusive end turn number for multi-turn quotes; engine copies it into the summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_turn_index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    /// Client supplies the quoted text excerpt for prompt injection and display; engine reads it without mutation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quoted_text: Option<String>,
    /// Client supplies an optional user note accompanying a quote; engine reads it without mutation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    /// Client supplies the display name of the quoted project; engine copies it into the summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,
    /// Client supplies the workspace path associated with the attachment; engine copies it into the summary.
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

/// Host-configurable dual-track auto-compaction policy for a session (`ADR 0004`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionPolicy {
    /// Enables deterministic post-turn auto-compaction in `acpd-core` once `context_used` reaches the resolved budget.
    #[serde(default)]
    pub post_turn_auto_compact: bool,
    /// Optional absolute token budget (e.g. `200_000`); takes precedence over `budget_percent` when set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_tokens: Option<u64>,
    /// Optional percentage (`1..=99`) of reported `context_size` used when `budget_tokens` is unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_percent: Option<u8>,
    /// When `true` (default), forwards the configured budget into the provider's native auto-compact env var if declared.
    #[serde(default = "default_true")]
    pub forward_native_env: bool,
}

impl Default for CompactionPolicy {
    fn default() -> Self {
        Self {
            post_turn_auto_compact: false,
            budget_tokens: None,
            budget_percent: None,
            forward_native_env: true,
        }
    }
}

impl CompactionPolicy {
    /// Resolves the concrete token budget against `context_size` (`None` if no budget is configured).
    pub fn resolve_effective_limit(&self, context_size: u64) -> Option<u64> {
        if let Some(tokens) = self.budget_tokens.filter(|&t| t > 0) {
            return Some(if context_size > 0 {
                tokens.min(context_size)
            } else {
                tokens
            });
        }
        if let Some(pct) = self.budget_percent.filter(|&p| (1..=99).contains(&p)) {
            if context_size > 0 {
                let computed = ((context_size as u128) * (pct as u128) / 100) as u64;
                return (computed > 0).then_some(computed);
            }
        }
        None
    }

    /// Formats this policy for a provider's native auto-compact environment variable (`ADR 0004`).
    pub fn to_provider_env_value(
        &self,
        env_supports_percent: bool,
        context_size: u64,
    ) -> Option<String> {
        if !self.forward_native_env {
            return None;
        }
        if let Some(tokens) = self.budget_tokens.filter(|&t| t > 0) {
            return Some(tokens.to_string());
        }
        if let Some(pct) = self.budget_percent.filter(|&p| (1..=99).contains(&p)) {
            if env_supports_percent {
                return Some(format!("{pct}%"));
            }
            if context_size > 0 {
                let computed = ((context_size as u128) * (pct as u128) / 100) as u64;
                if computed > 0 {
                    return Some(computed.to_string());
                }
            }
        }
        None
    }
}

/// Context window, compaction state, throughput, and cache-hit telemetry for a session (`ADR 0004`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionUsage {
    /// Tokens currently occupying the active session context window.
    #[serde(default)]
    pub context_used: u64,
    /// Raw model context window capacity reported by upstream `usage_update`.
    #[serde(default)]
    pub context_size: u64,
    /// Active auto-compaction ceiling (resolved from `CompactionPolicy` or upstream metadata).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_compact_limit: Option<u64>,
    /// Optional cumulative monetary cost reported by upstream `usage_update.cost.amount`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_amount: Option<f64>,
    /// Optional ISO-4217 currency code reported by upstream `usage_update.cost.currency`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_currency: Option<String>,
    /// True while a manual or automatic compaction pass is actively running.
    #[serde(default, skip_serializing_if = "is_false")]
    pub compaction_in_progress: bool,
    /// True after a compaction completed without a post-compaction `usage_update` (e.g.
    /// `/compact` prompt fallback), until the next turn reports fresh context occupancy.
    #[serde(default, skip_serializing_if = "is_false")]
    pub context_usage_pending_refresh: bool,
    /// Most recent settled turn token usage breakdown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_usage: Option<TokenUsage>,
    /// Time-to-first-token (ms) measured on the most recent turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_ttft_ms: Option<u64>,
    /// Cumulative active LLM generation duration (ms) excluding tool pauses on the most recent turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_generation_ms: Option<u64>,
    /// Smoothed live streaming output throughput estimate (tokens/s) while a turn is actively streaming.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_tps: Option<f64>,
    /// Settled decoding throughput (tokens/s) computed at turn completion from exact output+thought tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_tps: Option<f64>,
    /// Deterministic prompt cache hit ratio (`0.0..=1.0`) for the most recent turn (`None` when unreported).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_cache_hit_ratio: Option<f64>,
    /// Cumulative prompt cache read tokens across all settled turns in this session.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub session_cache_read_tokens: u64,
    /// Cumulative total prompt input tokens across all settled turns with cache reporting.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub session_prompt_tokens: u64,
    /// Cumulative session prompt cache hit ratio (`0.0..=1.0`, `None` when no turns reported cache metrics).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_cache_hit_ratio: Option<f64>,
}

/// Lazy header-only session metadata transmitted in `node.inventory` and `session.list`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionHeader {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub title: String,
    /// Host or user sets this explicit title via `session.create`/`session.update`/`session.hydrate`; engine never overwrites it with auto-titles.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    /// Host sets this working directory on create, hydrate, or update; engine treats it as read-only during turns.
    pub workspace_path: String,
    /// Host or runtime surfaces the Git worktree branch label when applicable; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_branch: Option<String>,
    /// Engine derives this flag from whether `workspace_path` is non-empty; clients treat it as read-only.
    pub has_workspace: bool,
    pub agent_id: String,
    /// Host or user toggles this flag via `session.update` or `session.hydrate`; engine stores and echoes it without advancing `updated_at`.
    pub pinned: bool,
    pub status: SessionStatus,
    /// Engine updates this fine-grained activity indicator during turns; clients treat it as read-only.
    #[serde(default)]
    pub activity_state: AgentActivityState,
    /// Host or Hub marks whether this session is currently selected in UI; engine treats it as read-only.
    #[serde(default)]
    pub is_active: bool,
    /// Engine sets this flag when an upstream ACP child connection is live; clients treat it as read-only.
    #[serde(default)]
    pub is_connected: bool,
    /// Engine sets this true after `session.hydrate` until a live ACP connection attaches; clients treat it as read-only.
    #[serde(default)]
    pub is_cold_restored: bool,
    /// Engine derives this count from active mainline transcript entries; clients treat it as read-only.
    pub entry_count: u64,
    /// Engine updates this count whenever the session's FIFO prompt queue changes; clients treat it as read-only.
    #[serde(default)]
    pub queued_prompt_count: u32,
    /// Engine toggles this flag while at least one permission approval is unresolved; clients treat it as read-only.
    #[serde(default)]
    pub has_pending_permission: bool,
    /// Engine toggles this flag while at least one interactive question is unresolved; clients treat it as read-only.
    #[serde(default)]
    pub has_pending_question: bool,
    /// Engine populates this provider subscription tier label from live ACP metadata; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_tier_label: Option<String>,
    /// Engine records every provider ID that participated in the transcript; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub participating_agent_ids: Vec<String>,
    /// Host sets this parent link on create, fork, or hydrate; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    /// Engine updates this active model ID from config options or provider defaults; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_model_id: Option<String>,
    /// Engine updates this human-readable model label from config options; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_model_label: Option<String>,
    /// Engine updates this active ACP mode ID from config options or mode updates; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_mode_id: Option<String>,
    /// Engine updates this human-readable reasoning effort label from config options; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_thought_level_label: Option<String>,
    /// Engine increments this epoch on mainline reset/undo transitions; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub mainline_epoch: u64,
    /// Engine derives this count from non-detached side branches; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub active_branch_count: u32,
    /// Engine sets this creation timestamp once on creation or preserves `req.created_at` on hydrate; all peers treat it as immutable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    /// Engine advances this timestamp only on initial creation or conversational content activity; control-plane updates and hydration preserve it, and clients treat it as read-only.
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
    /// Session compaction boundary recorded in the mainline transcript (`ADR 0004`).
    Compaction {
        id: String,
        timestamp: String,
        /// Lifecycle status (`in_progress`, `completed`, `failed`, `cancelled`).
        #[serde(default)]
        status: CompactionStatus,
        /// Trigger origin (`manual`, `auto`, `idle`, `unknown`).
        #[serde(default)]
        trigger: CompactionTrigger,
        /// Optional retained summary supplied by the upstream agent.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        /// Context token count observed immediately prior to compaction, when available.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tokens_before: Option<u64>,
        /// Context token count observed after compaction completed, when available.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tokens_after: Option<u64>,
        /// Optional error message if compaction failed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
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
    /// Engine stamps the active coalescing window duration in milliseconds on emission; clients treat it as read-only.
    #[serde(default = "default_coalesce_window_ms")]
    pub coalesce_window_ms: u32,
    /// Engine emits ordered transcript and state mutation ops for this sequence number; clients apply them read-only in order.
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
    /// Engine associates this background task with its originating ACP tool call ID when known; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    pub title: String,
    #[serde(default)]
    pub kind: BackgroundTaskKind,
    #[serde(default)]
    pub status: BackgroundTaskStatus,
    /// Engine records the UTC RFC 3339 timestamp when this task started; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    /// Engine records optional status or termination detail for this background task; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Serializable queued prompt item synchronized via snapshots and `QueueReplace` deltas.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueuedPromptRecord {
    pub id: String,
    pub text: String,
    /// Client supplies optional multimodal blocks on enqueue; engine preserves and dispatches them when dequeued.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocks: Vec<ContentBlock>,
    /// Engine stores stripped attachment summaries for display while queued; clients treat them as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<PromptAttachmentSummary>,
    /// Client supplies an optional workflow mode label for this queued prompt; engine preserves it until execution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_mode_name: Option<String>,
    /// Client supplies the originating device name on enqueue; engine preserves it onto the eventual `UserPrompt` entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_device_name: Option<String>,
    /// Caller sets the delegating session ID for cross-session queued prompts; engine preserves it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_id: Option<String>,
    /// Caller sets the delegating session title for cross-session queued prompts; engine preserves it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_title: Option<String>,
    /// Caller sets the orchestration recursion depth for this queued prompt; engine preserves it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_depth: Option<u32>,
    /// Caller sets the ancestor session ID chain for cycle prevention; engine preserves it read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegation_chain: Vec<String>,
    /// Client supplies temporary config overrides to apply before this queued turn runs; engine consumes them on dispatch.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub config_overrides: BTreeMap<String, String>,
    /// Client supplies config values to restore after this queued turn settles; engine consumes them on settlement.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub restore_config_after_turn: BTreeMap<String, String>,
    /// Engine or host stamps enqueue time in epoch milliseconds; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at_ms: Option<u64>,
    /// Engine stamps enqueue time in UTC RFC 3339 format; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
}

/// Hard ceiling (4 KiB serialized UTF-8 JSON) on `TranscriptEntry::ToolCall.raw_input` and
/// `TranscriptDeltaOp::ToolCallPatch.raw_input` so giant file-write or shell payloads never
/// bloat in-memory session state, delta ring buffers, SQLite, or mobile relay frames (ADR 0006).
pub const MAX_TOOL_RAW_INPUT_BYTES: usize = 4 * 1024;

const RAW_INPUT_COMPACT_DEPTH: usize = 6;
const RAW_INPUT_COMPACT_STR_BYTES: usize = 256;
const RAW_INPUT_COMPACT_ITEMS: usize = 16;
const RAW_INPUT_COMPACT_KEYS: usize = 32;
const RAW_INPUT_TIGHT_DEPTH: usize = 4;
const RAW_INPUT_TIGHT_STR_BYTES: usize = 64;
const RAW_INPUT_TIGHT_ITEMS: usize = 8;
const RAW_INPUT_TIGHT_KEYS: usize = 24;
const RAW_INPUT_MAX_KEY_BYTES: usize = 128;

fn json_byte_len(value: &Value) -> Option<usize> {
    serde_json::to_vec(value).ok().map(|bytes| bytes.len())
}

fn truncate_utf8_with_ellipsis(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    const ELLIPSIS: &str = "…";
    let mut end = max_bytes.saturating_sub(ELLIPSIS.len());
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end + ELLIPSIS.len());
    out.push_str(&s[..end]);
    out.push_str(ELLIPSIS);
    out
}

fn compact_json_value(
    value: &Value,
    depth: usize,
    max_depth: usize,
    max_str_bytes: usize,
    max_items: usize,
    max_keys: usize,
) -> Value {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => value.clone(),
        Value::String(s) => Value::String(truncate_utf8_with_ellipsis(s, max_str_bytes)),
        Value::Array(items) => {
            if depth >= max_depth {
                return Value::String("…".to_string());
            }
            Value::Array(
                items
                    .iter()
                    .take(max_items)
                    .map(|item| {
                        compact_json_value(
                            item,
                            depth + 1,
                            max_depth,
                            max_str_bytes,
                            max_items,
                            max_keys,
                        )
                    })
                    .collect(),
            )
        }
        Value::Object(map) => {
            if depth >= max_depth {
                return Value::String("…".to_string());
            }
            let mut out = serde_json::Map::with_capacity(map.len().min(max_keys));
            for (k, v) in map.iter().take(max_keys) {
                let key = truncate_utf8_with_ellipsis(k, RAW_INPUT_MAX_KEY_BYTES);
                out.insert(
                    key,
                    compact_json_value(v, depth + 1, max_depth, max_str_bytes, max_items, max_keys),
                );
            }
            Value::Object(out)
        }
    }
}

/// Bounds a tool call `rawInput` payload to `<= MAX_TOOL_RAW_INPUT_BYTES` serialized JSON.
///
/// Small payloads (including Polyglot MCP calls and AGY `call_mcp_tool` wrappers) pass through
/// untouched; oversized payloads truncate giant string blobs (`Content`, `Replacement`, `prompt`,
/// etc.) at clean UTF-8 boundaries while keeping metadata keys (`ServerName`, `ToolName`,
/// `Arguments.{id,sessionId,nodeId,title,effort,mode}`, `Path`, etc.) intact.
pub fn bound_tool_raw_input(raw_input: Option<&Value>) -> Option<Value> {
    let value = raw_input?;
    if value.is_null() {
        return None;
    }
    if json_byte_len(value).is_some_and(|len| len <= MAX_TOOL_RAW_INPUT_BYTES) {
        return Some(value.clone());
    }

    let compacted = compact_json_value(
        value,
        0,
        RAW_INPUT_COMPACT_DEPTH,
        RAW_INPUT_COMPACT_STR_BYTES,
        RAW_INPUT_COMPACT_ITEMS,
        RAW_INPUT_COMPACT_KEYS,
    );
    if json_byte_len(&compacted).is_some_and(|len| len <= MAX_TOOL_RAW_INPUT_BYTES) {
        return Some(compacted);
    }

    let tight = compact_json_value(
        value,
        0,
        RAW_INPUT_TIGHT_DEPTH,
        RAW_INPUT_TIGHT_STR_BYTES,
        RAW_INPUT_TIGHT_ITEMS,
        RAW_INPUT_TIGHT_KEYS,
    );
    if json_byte_len(&tight).is_some_and(|len| len <= MAX_TOOL_RAW_INPUT_BYTES) {
        return Some(tight);
    }

    if let Value::Object(map) = tight {
        let mut kept = serde_json::Map::new();
        for (k, v) in map {
            kept.insert(k.clone(), v);
            let probe = Value::Object(kept.clone());
            if !json_byte_len(&probe).is_some_and(|len| len <= MAX_TOOL_RAW_INPUT_BYTES) {
                kept.remove(&k);
            }
        }
        if !kept.is_empty() {
            return Some(Value::Object(kept));
        }
    }

    None
}

/// Enforces [`bound_tool_raw_input`] recursively on a [`TranscriptEntry`] (including frozen
/// `landed_trace` tool calls).
pub fn sanitize_entry_raw_input(entry: &mut TranscriptEntry) {
    match entry {
        TranscriptEntry::ToolCall { raw_input, .. } => {
            *raw_input = bound_tool_raw_input(raw_input.as_ref());
        }
        TranscriptEntry::AssistantMessage { landed_trace, .. } => {
            for item in landed_trace {
                sanitize_entry_raw_input(item);
            }
        }
        _ => {}
    }
}
