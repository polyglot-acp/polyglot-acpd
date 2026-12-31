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
    default_true, is_false, is_zero_u32, is_zero_u64, BranchHandleRecord, ChildCompletionStatus,
    ProviderAffinityRecord, SideBranchRecord,
};

/// Hard UTF-8 byte ceiling on [`HostTurnMeta::host_turn_id`] to protect the 256 KiB catalog wire budget (`ADR 0019`).
pub const MAX_HOST_TURN_ID_BYTES: usize = 128;

/// Hard UTF-8 byte ceiling on [`HostTurnPillMeta::label`] to protect the 256 KiB catalog wire budget (`ADR 0019`).
pub const MAX_HOST_TURN_PILL_LABEL_BYTES: usize = 256;

/// Hard UTF-8 byte ceiling on [`HostTurnPillMeta::icon`] and [`HostTurnPillMeta::undo_token`] to protect the 256 KiB catalog wire budget (`ADR 0019`).
pub const MAX_HOST_TURN_PILL_TOKEN_BYTES: usize = 128;

/// Origin classification of a prompt turn (`ADR 0019`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnOrigin {
    /// Human-authored conversational prompt (default when `turnMeta` is omitted).
    #[default]
    User,
    /// Host-initiated maintenance or automation turn reusing an existing live session.
    Host,
}

/// Client projection mode for entries belonging to a turn (`ADR 0019`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnPresentation {
    /// Standard full conversational prompt/reply bubbles.
    Bubble,
    /// Compact single-line expandable capsule grouped by `hostTurnId`.
    Pill,
    /// Hidden from default timeline, visible only in diagnostic/developer trace views.
    Hidden,
}

/// Host-supplied collapsed pill display and rollback metadata (`ADR 0019`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostTurnPillMeta {
    /// Host supplies the short human-readable summary label for the collapsed pill; engine bounds it for wire safety and clients render it read-only.
    pub label: String,
    /// Host optionally supplies a semantic icon token for the collapsed pill; engine bounds and echoes it read-only while clients map unknown tokens to a neutral fallback.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    /// Host optionally supplies an opaque rollback token; engine bounds and echoes it read-only while clients forward it back to the host on undo.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undo_token: Option<String>,
}

/// Orthogonal host-maintenance turn metadata attached to `prompt.send` and propagated onto all
/// entries emitted during that turn (`ADR 0019`).
///
/// Invariant: Domain-agnostic — never enumerates specific business features (distillation,
/// auto-titling, issue sync, etc.); callers combine orthogonal axes (`origin`, `presentation`,
/// `touch_activity_timestamp`, `host_turn_id`, `pill_meta`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostTurnMeta {
    /// Host or client declares whether this turn originated from a human user or host automation; engine enforces non-preemptive queueing and timestamp isolation for host turns.
    #[serde(default)]
    pub origin: TurnOrigin,
    /// Host selects how clients project entries of this turn (`bubble`, `pill`, or `hidden`); engine resolves omitted values to `pill` for host turns and `bubble` for user turns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<TurnPresentation>,
    /// Host controls whether this turn advances `SessionHeader.updated_at`; engine defaults to `false` for host turns and `true` for user turns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub touch_activity_timestamp: Option<bool>,
    /// Host or engine stamps this grouping key onto every entry of the turn; engine defaults it to the turn's `UserPrompt.id` when omitted, and clients group entries by it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_turn_id: Option<String>,
    /// Host optionally supplies collapsed pill display metadata (`label`, `icon`, `undoToken`); engine sanitizes and echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pill_meta: Option<HostTurnPillMeta>,
}

impl HostTurnMeta {
    /// Returns `true` when this turn originated from host automation rather than a human user.
    pub const fn is_host(&self) -> bool {
        matches!(self.origin, TurnOrigin::Host)
    }

    /// Resolves the effective client presentation mode (`pill` for host turns, `bubble` for user turns).
    pub const fn effective_presentation(&self) -> TurnPresentation {
        match self.presentation {
            Some(p) => p,
            None if self.is_host() => TurnPresentation::Pill,
            None => TurnPresentation::Bubble,
        }
    }

    /// Resolves whether this turn is allowed to advance `SessionHeader.updated_at`.
    pub const fn should_touch_activity_timestamp(&self) -> bool {
        match self.touch_activity_timestamp {
            Some(v) => v,
            None => !self.is_host(),
        }
    }

    /// Returns a wire-bounded copy with `host_turn_id` and `pill_meta` fields clamped to
    /// ADR 0007 wire budgets (and empty-label `pill_meta` dropped) without forcing defaults.
    pub fn sanitize_bounds(&self) -> Self {
        let resolved_host_turn_id =
            bound_subagent_text(self.host_turn_id.as_deref(), MAX_HOST_TURN_ID_BYTES);
        let resolved_pill_meta = self.pill_meta.as_ref().and_then(|pill| {
            let label = bound_subagent_text(Some(&pill.label), MAX_HOST_TURN_PILL_LABEL_BYTES)?;
            Some(HostTurnPillMeta {
                label,
                icon: bound_subagent_text(pill.icon.as_deref(), MAX_HOST_TURN_PILL_TOKEN_BYTES),
                undo_token: bound_subagent_text(
                    pill.undo_token.as_deref(),
                    MAX_HOST_TURN_PILL_TOKEN_BYTES,
                ),
            })
        });
        Self {
            origin: self.origin,
            presentation: self.presentation,
            touch_activity_timestamp: self.touch_activity_timestamp,
            host_turn_id: resolved_host_turn_id,
            pill_meta: resolved_pill_meta,
        }
    }

    /// Returns a normalized, wire-bounded copy with default `presentation`,
    /// `touch_activity_timestamp`, and `host_turn_id` populated from `fallback_host_turn_id`.
    pub fn with_resolved_defaults(&self, fallback_host_turn_id: &str) -> Self {
        let sanitized = self.sanitize_bounds();
        let presentation = sanitized.effective_presentation();
        let touch_activity_timestamp = sanitized.should_touch_activity_timestamp();
        let resolved_host_turn_id = sanitized
            .host_turn_id
            .or_else(|| bound_subagent_text(Some(fallback_host_turn_id), MAX_HOST_TURN_ID_BYTES));
        Self {
            origin: sanitized.origin,
            presentation: Some(presentation),
            touch_activity_timestamp: Some(touch_activity_timestamp),
            host_turn_id: resolved_host_turn_id,
            pill_meta: sanitized.pill_meta,
        }
    }
}

/// High-level lifecycle status of a chat session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    /// Session has no active turn and is ready for new prompts.
    #[default]
    Idle,
    /// Engine is spawning or establishing an upstream ACP provider connection.
    Connecting,
    /// Session is actively executing a prompt turn or compaction pass.
    Running,
    /// Session turn is blocked awaiting user resolution of a pending approval.
    NeedsPermission,
    /// Session encountered an unhandled connection or turn failure.
    Error,
}

/// High-level agent activity state matching `AgentActivityState`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentActivityState {
    /// Agent is idle with no foreground activity in progress.
    #[default]
    Idle,
    /// Agent is streaming internal reasoning or thinking chunks.
    Thinking,
    /// Agent is streaming assistant response prose.
    Talking,
    /// Agent is executing tools or background workspace operations.
    Working,
    /// Agent is paused awaiting user permission or question input.
    NeedsPermission,
    /// Agent completed the most recent turn cleanly.
    Done,
    /// Agent terminated the most recent turn with an error.
    Error,
}

/// Reason a session's FIFO prompt queue is paused.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromptQueuePauseReason {
    /// Prompt queue is not paused and drains normally.
    #[default]
    None,
    /// Queue paused because the active turn was explicitly cancelled.
    Cancelled,
    /// Queue paused because the active turn ended with an error.
    Error,
    /// Queue paused while a permission approval is pending.
    PendingPermission,
    /// Queue paused while an interactive question approval is pending.
    PendingQuestion,
    /// Queue paused automatically after cold-restoring queued items via `session.hydrate`.
    Restored,
    /// Queue was manually paused by the user via `prompt.queue.control`.
    Manual,
}

/// Attachment category attached to a user prompt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComposerAttachmentKind {
    /// Local workspace or staged file attachment.
    File,
    /// Local workspace folder attachment.
    Folder,
    /// Image attachment carried inline or via staged file path.
    Image,
    /// Reference to another Polyglot session.
    Session,
    /// Quoted excerpt referencing specific transcript entries or turns.
    Quote,
}

/// Persisted summary of a prompt attachment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptAttachmentSummary {
    /// Client sets this attachment category on send; engine persists and echoes it read-only.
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
    /// Client optionally assigns an ephemeral attachment ID; engine omits it when converting to `PromptAttachmentSummary`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Client classifies this attachment category on send; engine copies it into `PromptAttachmentSummary`.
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
    /// Client optionally supplies the quoted session's provider ID for prompt context; engine reads it without mutation.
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
    /// Engine or host assigns this stable session identifier on create or hydrate; all peers treat it as immutable.
    pub id: String,
    /// Node or Hub stamps the owning node ID for routing and inventory attribution; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Engine initializes or auto-derives this display title unless `custom_title` is set; clients render it read-only.
    pub title: String,
    /// Host or user sets this explicit title via `session.create`/`session.update`/`session.hydrate`; engine never overwrites it with auto-titles.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_title: Option<String>,
    /// Host or client optionally links this session to a registered project ID; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    /// Host sets this working directory on create, hydrate, or update; engine treats it as read-only during turns.
    pub workspace_path: String,
    /// Host or runtime surfaces the Git worktree branch label when applicable; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_branch: Option<String>,
    /// Engine derives this flag from whether `workspace_path` is non-empty; clients treat it as read-only.
    pub has_workspace: bool,
    /// Host or client selects this active provider manifest ID; engine updates it only on `session.switch_provider`.
    pub agent_id: String,
    /// Host or user toggles this flag via `session.update` or `session.hydrate`; engine stores and echoes it without advancing `updated_at`.
    pub pinned: bool,
    /// Engine updates this lifecycle status across connection, turn, and approval transitions; clients treat it as read-only.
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
    /// User-authored or orchestrated prompt submitted to the session.
    UserPrompt {
        /// Engine mints this unique transcript entry ID; clients index and reference it read-only.
        id: String,
        /// Engine stamps the UTC RFC 3339 emission timestamp; clients treat it as read-only.
        timestamp: String,
        /// Client supplies the prompt text; engine persists and broadcasts it read-only.
        text: String,
        /// Engine stores binary-stripped attachment summaries for UI rendering; clients treat them as read-only.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        attachments: Vec<PromptAttachmentSummary>,
        /// Client supplies an optional slash-skill badge label; engine echoes it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        invoked_skill_label: Option<String>,
        /// Client supplies an optional compatibility notice; engine echoes it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compat_notice: Option<String>,
        /// Engine marks this true when the prompt was delivered as a mid-turn steer; clients render it read-only.
        #[serde(default)]
        is_steered: bool,
        /// Orchestration caller sets the delegating session ID; engine echoes it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source_session_id: Option<String>,
        /// Orchestration caller sets the delegating session title; engine echoes it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source_session_title: Option<String>,
        /// Orchestration caller sets the recursion depth of this delegated prompt; engine echoes it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delegation_depth: Option<u32>,
        /// Client sets the sending device display name; engine persists and echoes it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sender_device_name: Option<String>,
        /// Engine sets the owning side-branch ID when this entry belongs to a branch; clients filter by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// Engine marks this true when a mainline reset detached the entry; clients hide or dim it read-only.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Engine records the mainline epoch at which this entry was detached; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detached_at_epoch: Option<u64>,
        /// Engine propagates resolved host-maintenance turn metadata (`ADR 0019`) from `prompt.send`; clients group and project by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_meta: Option<HostTurnMeta>,
    },
    /// Interactive local shell command executed inside the session workspace.
    LocalShell {
        /// Engine mints this unique transcript entry ID; clients index and reference it read-only.
        id: String,
        /// Engine stamps the UTC RFC 3339 launch timestamp; clients treat it as read-only.
        timestamp: String,
        /// Client supplies the shell command string executed; engine stores it read-only.
        command: String,
        /// Engine records the resolved working directory where the shell command ran; clients display it read-only.
        working_directory: String,
        /// Engine streams and accumulates standard output chunks; clients treat it as read-only.
        #[serde(default)]
        stdout: String,
        /// Engine streams and accumulates standard error chunks; clients treat it as read-only.
        #[serde(default)]
        stderr: String,
        /// Engine records the process exit code once the shell command settles; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        /// Engine keeps this true while the shell process is running and clears it on exit; clients treat it as read-only.
        #[serde(default)]
        is_running: bool,
        /// Client chooses whether shell output is eligible for injection into the next agent turn; engine enforces it read-only.
        #[serde(default = "default_true")]
        shared_with_agent: bool,
        /// Engine sets this true once the shell output has been injected into a prompt turn; clients treat it as read-only.
        #[serde(default)]
        context_delivered: bool,
        /// Engine measures total shell command runtime in milliseconds on exit; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
        /// Engine sets the owning side-branch ID when run inside a branch; clients filter by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// Engine marks this true when a mainline reset detached the entry; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Engine records the mainline epoch at which this entry was detached; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detached_at_epoch: Option<u64>,
    },
    /// Provider switch divider recording a handoff from one agent provider to another.
    ProviderHandoff {
        /// Engine mints this unique transcript entry ID; clients index and reference it read-only.
        id: String,
        /// Engine stamps the UTC RFC 3339 handoff timestamp; clients treat it as read-only.
        timestamp: String,
        /// Engine records the previous provider manifest ID; clients display it read-only.
        from_agent_id: String,
        /// Engine records the destination provider manifest ID; clients display it read-only.
        to_agent_id: String,
        /// Engine records the destination provider display name; clients display it read-only.
        to_agent_name: String,
        /// Engine optionally records the destination model label; clients display it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        to_model_label: Option<String>,
        /// Client optionally supplies a handoff note; engine persists and echoes it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary_note: Option<String>,
        /// Engine sets the owning side-branch ID when recorded inside a branch; clients filter by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// Engine marks this true when a mainline reset detached the entry; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Engine records the mainline epoch at which this entry was detached; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detached_at_epoch: Option<u64>,
    },
    /// Assistant internal reasoning or chain-of-thought block emitted during a turn.
    Thought {
        /// Engine mints this unique transcript entry ID; clients index and reference it read-only.
        id: String,
        /// Engine stamps the UTC RFC 3339 creation timestamp; clients treat it as read-only.
        timestamp: String,
        /// Engine appends streamed reasoning text chunks; clients render it read-only.
        text: String,
        /// Engine stamps the UTC RFC 3339 time when reasoning started; clients treat it as read-only.
        started_at: String,
        /// Engine stamps the UTC RFC 3339 time when reasoning finished; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        completed_at: Option<String>,
        /// Engine records the provider manifest ID that produced this thought; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        /// Engine records the active model ID for this thought when known; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model_id: Option<String>,
        /// Engine records the human-readable model label for this thought when known; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model_label: Option<String>,
        /// Engine sets the owning side-branch ID when emitted inside a branch; clients filter by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// Engine sets the owning in-session subagent ID when emitted by a subagent (`PLG-24`); clients group by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subagent_id: Option<String>,
        /// Engine marks this true when a mainline reset detached the entry; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Engine records the mainline epoch at which this entry was detached; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detached_at_epoch: Option<u64>,
        /// Engine propagates resolved host-maintenance turn metadata (`ADR 0019`) from the active turn; clients group and project by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_meta: Option<HostTurnMeta>,
    },
    /// Assistant response message emitted during a turn or landed from a side branch.
    AssistantMessage {
        /// Engine mints this unique transcript entry ID; clients index and reference it read-only.
        id: String,
        /// Engine stamps the UTC RFC 3339 creation timestamp; clients treat it as read-only.
        timestamp: String,
        /// Engine appends streamed assistant prose chunks; clients render it read-only.
        text: String,
        /// Engine keeps this true while chunks are streaming and clears it on finalization; clients treat it as read-only.
        is_streaming: bool,
        /// Engine stores the upstream ACP message identifier when provided; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_id: Option<String>,
        /// Engine records the provider manifest ID that produced this message; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        /// Engine records the active model ID for this message when known; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model_id: Option<String>,
        /// Engine records the human-readable model label for this message when known; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model_label: Option<String>,
        /// Engine attaches settled token usage metrics for the turn when reported; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_usage: Option<TokenUsage>,
        /// Engine measures total elapsed turn duration in milliseconds on settlement; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_duration_ms: Option<u64>,
        /// Engine sets the owning side-branch ID when emitted inside a branch; clients filter by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// Engine sets the owning in-session subagent ID when emitted by a subagent (`PLG-24`); clients group by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subagent_id: Option<String>,
        /// Engine marks this true when a mainline reset detached the entry; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Engine records the mainline epoch at which this entry was detached; clients treat it as read-only.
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
        /// Engine propagates resolved host-maintenance turn metadata (`ADR 0019`) from the active turn; clients group and project by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_meta: Option<HostTurnMeta>,
    },
    /// Tool invocation card tracking ACP tool execution, diffs, and terminal output.
    ToolCall {
        /// Engine mints this unique transcript entry ID; clients index and reference it read-only.
        id: String,
        /// Engine stamps the UTC RFC 3339 creation timestamp; clients treat it as read-only.
        timestamp: String,
        /// Engine stores the upstream ACP tool call correlation ID; clients match patches against it read-only.
        tool_call_id: String,
        /// Engine stores and patches the human-readable tool title; clients display it read-only.
        title: String,
        /// Engine stores the optional upstream tool kind label; clients display it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<String>,
        /// Engine updates the tool execution status across lifecycle patches; clients treat it as read-only.
        status: ToolCallStatus,
        /// Engine collects touched file paths and line locations reported by the tool; clients treat them as read-only.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        locations: Vec<ToolCallLocation>,
        /// Engine collects structured tool outputs, diffs, and terminal payloads; clients treat them as read-only.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        content: Vec<ToolCallContent>,
        /// Engine stores bounded raw JSON arguments capped at `MAX_TOOL_RAW_INPUT_BYTES`; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_input: Option<Value>,
        /// Engine stores optional structured raw tool output from upstream ACP; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_output: Option<Value>,
        /// Engine records the provider manifest ID that invoked this tool; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        /// Engine sets the owning side-branch ID when invoked inside a branch; clients filter by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// Engine sets the owning in-session subagent ID when invoked by a subagent (`PLG-24`, `PLG-25`); clients group by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subagent_id: Option<String>,
        /// Engine marks this true when a mainline reset detached the entry; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Engine records the mainline epoch at which this entry was detached; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detached_at_epoch: Option<u64>,
        /// Engine propagates resolved host-maintenance turn metadata (`ADR 0019`) from the active turn; clients group and project by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_meta: Option<HostTurnMeta>,
    },
    /// Session compaction boundary recorded in the mainline transcript (`ADR 0004`).
    Compaction {
        /// Engine mints this unique transcript entry ID; clients index and reference it read-only.
        id: String,
        /// Engine stamps the UTC RFC 3339 compaction boundary timestamp; clients treat it as read-only.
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
        /// Engine sets the owning side-branch ID when compaction ran on a branch; clients filter by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// Engine marks this true when a mainline reset detached the entry; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Engine records the mainline epoch at which this entry was detached; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detached_at_epoch: Option<u64>,
    },
    /// Structured asynchronous child-session completion record persisted in the parent transcript (`TD-002a`).
    ///
    /// Origin: Hub Protocol v1 (`spec/hub-protocol-v1.schema.json`, `TD-002a`).
    /// Invariant: Replaces synthetic `UserPrompt` wakeup bubbles with a first-class structured
    /// timeline entry while the parent LLM still receives the compact wakeup prompt text.
    ChildCompletion {
        /// Engine mints this unique transcript entry ID; clients index and reference it read-only.
        id: String,
        /// Engine stamps the UTC RFC 3339 completion timestamp; clients treat it as read-only.
        timestamp: String,
        /// Engine records the settled child session ID; clients use it for navigation read-only.
        child_session_id: String,
        /// Engine records the child session display title when available; clients render it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        child_title: Option<String>,
        /// Engine records the originating node ID where the child session executed; clients render it read-only.
        source_node_id: String,
        /// Engine stamps the terminal settlement status (`completed`, `failed`, or `cancelled`); clients render it read-only.
        status: ChildCompletionStatus,
        /// Engine stores the bounded compact child reply summary (`None` when empty or error-only); clients render it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        /// Engine stores the bounded error detail when the child session failed; clients render it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// Engine sets the owning side-branch ID when recorded inside a branch; clients filter by it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_id: Option<String>,
        /// Engine marks this true when a mainline reset detached the entry; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "is_false")]
        detached: bool,
        /// Engine records the mainline epoch at which this entry was detached; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detached_at_epoch: Option<u64>,
    },
}

/// 16 ms coalesced transcript/session delta batch (`session.delta`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionDelta {
    /// Engine identifies the session owning this delta batch; clients route it to the matching transcript read-only.
    pub session_id: String,
    /// Engine assigns a strictly monotonic per-session sequence number; clients deduplicate and gap-detect against it read-only.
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
    /// Appends a new transcript entry to the session timeline.
    EntryAppend {
        /// Engine emits the full new transcript entry; clients append it read-only.
        entry: TranscriptEntry,
    },
    /// Appends a streamed text fragment onto an existing transcript entry field.
    TextAppend {
        /// Engine identifies the target transcript entry ID; clients locate it read-only.
        entry_id: String,
        /// Engine names the text field to append to (e.g. `text`, `stdout`, `stderr`); clients apply it read-only.
        field: String,
        /// Engine carries the incremental UTF-8 text chunk; clients concatenate it read-only.
        delta: String,
        /// Engine optionally updates the entry's streaming flag alongside the text chunk; clients apply it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        is_streaming: Option<bool>,
    },
    /// Marks a streaming transcript entry as finalized with completion metrics.
    EntryFinalize {
        /// Engine identifies the transcript entry ID being finalized; clients update it read-only.
        entry_id: String,
        /// Engine optionally stamps the UTC RFC 3339 completion time; clients apply it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        completed_at: Option<String>,
        /// Engine sets the finalized streaming flag (typically `false`); clients apply it read-only.
        #[serde(default)]
        is_streaming: bool,
        /// Engine optionally sets the settled exit code for `LocalShell` entries; clients apply it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        /// Engine optionally sets elapsed duration in milliseconds for `LocalShell` entries; clients apply it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
        /// Engine optionally attaches settled turn token usage onto `AssistantMessage`; clients apply it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_usage: Option<TokenUsage>,
        /// Engine optionally attaches settled turn duration in milliseconds onto `AssistantMessage`; clients apply it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_duration_ms: Option<u64>,
    },
    /// Incrementally patches metadata, status, diffs, or terminal output on an existing `ToolCall` entry.
    ToolCallPatch {
        /// Engine identifies the target `ToolCall` transcript entry ID; clients locate it read-only.
        entry_id: String,
        /// Engine echoes the upstream ACP tool call ID; clients verify correlation read-only.
        tool_call_id: String,
        /// Engine optionally updates the tool call title; clients replace it read-only when present.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        /// Engine optionally updates the tool call kind; clients replace it read-only when present.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<String>,
        /// Engine optionally updates the tool call execution status; clients replace it read-only when present.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<ToolCallStatus>,
        /// Engine optionally replaces the tool call's touched locations list; clients apply it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        locations: Option<Vec<ToolCallLocation>>,
        /// Engine optionally replaces the tool call's structured content blocks; clients apply it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content: Option<Vec<ToolCallContent>>,
        /// Engine optionally replaces bounded raw JSON input arguments; clients apply it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_input: Option<Value>,
        /// Engine optionally replaces raw JSON output payload; clients apply it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_output: Option<Value>,
        /// Engine optionally streams incremental terminal stdout/stderr output; clients append it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terminal_output_delta: Option<String>,
        /// Engine optionally carries the terminal metadata ID associated with streamed output; clients apply it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terminal_meta_id: Option<String>,
        /// Engine optionally reports the terminal process exit code on completion; clients apply it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        terminal_exit_code: Option<i32>,
    },
    /// Replaces the session's active agent plan entries.
    PlanReplace {
        /// Engine emits the full updated plan list; clients replace their cached plan read-only.
        entries: Vec<PlanEntry>,
    },
    /// Updates or clears the session's active autonomous goal snapshot.
    GoalUpdate {
        /// Engine emits the current goal snapshot or `None` when cleared; clients apply it read-only.
        goal: Option<GoalSnapshot>,
    },
    /// Replaces the session's context window and throughput telemetry snapshot.
    UsageUpdate {
        /// Engine emits the updated session usage record; clients render it read-only.
        usage: SessionUsage,
    },
    /// Replaces the session's live ACP configuration options.
    ConfigOptionsReplace {
        /// Engine emits the authoritative ACP config option list; clients replace their cached list read-only.
        config_options: Vec<ConfigOption>,
    },
    /// Replaces the session's advertised slash commands.
    CommandsReplace {
        /// Engine emits the authoritative slash command list; clients replace their cached list read-only.
        commands: Vec<AvailableCommand>,
    },
    /// Updates the session's lifecycle status and fine-grained agent activity state.
    StatusUpdate {
        /// Engine emits the updated high-level session status; clients update badges read-only.
        status: SessionStatus,
        /// Engine emits the updated fine-grained agent activity state; clients update indicators read-only.
        activity_state: AgentActivityState,
        /// Engine optionally attaches a concise diagnostic or error message; clients display it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
        /// Engine optionally reports the upstream ACP stop reason when a turn settles; clients treat it as read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_stop_reason: Option<StopReason>,
    },
    /// Updates the session's display title.
    TitleUpdate {
        /// Engine emits the new session display title; clients update header labels read-only.
        title: String,
    },
    /// Replaces an existing transcript entry in place by `entry_id`.
    EntryUpdate {
        /// Engine identifies the existing transcript entry ID to replace; clients locate it read-only.
        entry_id: String,
        /// Engine emits the full replacement transcript entry; clients overwrite the matching entry read-only.
        entry: TranscriptEntry,
    },
    /// Replaces the session's FIFO prompt queue and pause state.
    QueueReplace {
        /// Engine emits the full ordered FIFO queue; clients replace their cached queue read-only.
        queued_prompts: Vec<QueuedPromptRecord>,
        /// Engine reports whether queue draining is paused; clients render it read-only.
        #[serde(default)]
        is_paused: bool,
        /// Engine reports the reason queue draining is paused when applicable; clients render it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pause_reason: Option<String>,
    },
    /// Replaces per-provider native ACP session affinities and active ACP session ID.
    AffinitiesReplace {
        /// Engine emits the full provider affinity map; host persists it verbatim for cold hydration.
        provider_affinities: BTreeMap<String, ProviderAffinityRecord>,
        /// Engine exposes the currently active upstream ACP session ID when connected; host persists it read-only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        acp_session_id: Option<String>,
    },
    /// Updates the session's mid-turn steering lifecycle phase and buffered steer prompts.
    SteerStateUpdate {
        /// Engine emits the active steering lifecycle phase; clients render steering status read-only.
        phase: SteerPhase,
        /// Engine emits buffered mid-turn steer prompts awaiting delivery; clients render them read-only.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        buffered_prompts: Vec<QueuedPromptRecord>,
    },
    /// Replaces the session's tracked detached background tasks.
    BackgroundTasksReplace {
        /// Engine emits the full list of detached background tasks; clients replace their cached list read-only.
        tasks: Vec<BackgroundTaskRecord>,
    },
    /// Replaces the session's tracked in-session subagent records (`PLG-24`).
    SubagentsReplace {
        /// Engine emits the full list of in-session subagent metadata records; clients replace their cached list read-only.
        subagents: Vec<SubagentRecord>,
    },
    /// Records a mainline reset/rewind transition advancing `mainline_epoch`.
    MainlineReset {
        /// Engine identifies the anchor transcript entry preserved as the new mainline tip; clients apply it read-only.
        anchor_entry_id: String,
        /// Engine reports the mainline epoch active before this reset; clients use it for undo correlation read-only.
        previous_epoch: u64,
        /// Engine reports the newly incremented mainline epoch; clients store it read-only.
        mainline_epoch: u64,
        /// Engine lists transcript entry IDs detached by this reset; clients mark them detached read-only.
        #[serde(default)]
        detached_entry_ids: Vec<String>,
        /// Engine lists side-branch IDs detached by this reset; clients mark them detached read-only.
        #[serde(default)]
        detached_branch_ids: Vec<String>,
        /// Engine lists detached side-branch IDs that were never landed onto mainline; clients surface warnings read-only.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        unlanded_branch_ids: Vec<String>,
    },
    /// Restores entries and branches detached by the immediately preceding mainline reset.
    MainlineUndoReset {
        /// Engine reports the previously detached epoch being restored; clients apply it read-only.
        restored_epoch: u64,
        /// Engine reports the newly incremented mainline epoch after undo; clients store it read-only.
        mainline_epoch: u64,
        /// Engine lists transcript entry IDs restored to active mainline; clients unmark them read-only.
        #[serde(default)]
        restored_entry_ids: Vec<String>,
        /// Engine lists side-branch IDs restored to active status; clients unmark them read-only.
        #[serde(default)]
        restored_branch_ids: Vec<String>,
    },
    /// Replaces the session's side-branch metadata list.
    SideBranchesReplace {
        /// Engine emits all side-branch metadata records for the session; clients replace their cached list read-only.
        side_branches: Vec<SideBranchRecord>,
    },
    /// Replaces the session's epoch-scoped side-branch ACP handles.
    BranchHandlesReplace {
        /// Engine emits all side-branch ACP handle records; host persists them verbatim for cold hydration.
        branch_handles: Vec<BranchHandleRecord>,
    },
}

/// Mid-turn steering lifecycle phase for Tier-2 graceful / hard interruption (ADR-0002).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SteerPhase {
    /// No mid-turn steering interruption is pending.
    #[default]
    Idle,
    /// Engine buffered a steer prompt and is waiting for the current tool call boundary before cancelling.
    AwaitingToolBoundary,
    /// Engine issued upstream cancellation to inject buffered steer prompts on the next turn.
    Cancelling,
}

impl SteerPhase {
    /// Returns `true` when no mid-turn steering operation is active.
    pub fn is_idle(&self) -> bool {
        *self == Self::Idle
    }
}

/// Kind of detached / long-running background activity tracked independently of foreground turns.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackgroundTaskKind {
    /// One-shot scheduled timer task.
    Timer,
    /// Recurring cron schedule task.
    Cron,
    /// Long-running background daemon process.
    Daemon,
    /// Background health or progress monitor task.
    Monitor,
    /// Detached child subagent session task.
    Subagent,
    /// Background interactive terminal command task.
    Terminal,
    /// Long-running background tool call task.
    ToolCall,
    /// Unclassified detached background task.
    #[default]
    Other,
}

/// Lifecycle status of a detached background task.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackgroundTaskStatus {
    /// Background task is currently active and running.
    #[default]
    Running,
    /// Background task finished successfully.
    Completed,
    /// Background task terminated with an error.
    Failed,
    /// Background task was explicitly stopped or cancelled.
    Stopped,
}

/// Lifecycle status of an in-session subagent tracked by `acpd-core` (`PLG-24`).
///
/// Origin: Hub Protocol v1 (`spec/hub-protocol-v1.schema.json`, `PLG-24`).
/// Invariant: Normalized across standard ACP Subagent Sessions (`subagent_update`) and
/// provider-adapted subagent streams (`providers/agy`) so clients never parse vendor states.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubagentStatus {
    /// Subagent is actively executing delegated work.
    #[default]
    Running,
    /// Subagent is idle and ready for further inter-session messages.
    Idle,
    /// Subagent finished its delegated work normally.
    Completed,
    /// Subagent terminated with an error.
    Failed,
    /// Subagent was explicitly cancelled or stopped.
    Cancelled,
}

impl SubagentStatus {
    /// Parses an upstream ACP `subagent_update.state` or status string into a canonical [`SubagentStatus`].
    pub fn from_wire(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "idle" | "waiting" | "ready" => Self::Idle,
            "completed" | "complete" | "done" | "finished" | "succeeded" | "success" => {
                Self::Completed
            }
            "failed" | "fail" | "error" | "errored" => Self::Failed,
            "cancelled" | "canceled" | "stopped" | "aborted" => Self::Cancelled,
            _ => Self::Running,
        }
    }

    /// Returns `true` when the subagent has reached a terminal status.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}

/// Normalized metadata record for an in-session subagent tracked by `acpd-core` (`PLG-24`).
///
/// Origin: Hub Protocol v1 (`spec/hub-protocol-v1.schema.json`, `PLG-24`).
/// Invariant: Engine is the sole authoritative writer; clients use `id` to group
/// `TranscriptEntry` / `CatalogEntry` items tagged with `subagentId` without provider awareness.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentRecord {
    /// Engine records the normalized upstream subagent session ID; clients group entries by it read-only.
    pub id: String,
    /// Engine records the human-readable subagent title when advertised; clients display it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Engine records an optional concise task description when advertised; clients display it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Engine updates this lifecycle status across subagent notifications and turn settlement; clients render it read-only.
    #[serde(default)]
    pub status: SubagentStatus,
    /// Engine optionally links the parent `ToolCall.tool_call_id` that spawned this subagent when known; clients read it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_tool_call_id: Option<String>,
    /// Engine optionally records the subagent's working directory when advertised; clients display it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Engine stamps the UTC RFC 3339 timestamp when this subagent was first observed; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    /// Engine stamps the UTC RFC 3339 timestamp when this subagent reached a terminal status; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<String>,
    /// Engine maintains the count of active transcript entries attributed to this subagent; clients render badges read-only.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub entry_count: u32,
}

/// Detached background / scheduled / monitoring task tracked outside foreground turn settlement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundTaskRecord {
    /// Engine assigns this unique background task ID; clients reference it in `session.background_task.cancel`.
    pub id: String,
    /// Engine associates this background task with its originating ACP tool call ID when known; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    /// Engine sets this human-readable task title for background drawers; clients display it read-only.
    pub title: String,
    /// Engine classifies this background task category; clients render matching badges read-only.
    #[serde(default)]
    pub kind: BackgroundTaskKind,
    /// Engine updates this task lifecycle status; clients treat it as read-only.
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
    /// Engine mints this unique queued prompt ID on enqueue; clients reference it in `prompt.queue.control`.
    pub id: String,
    /// Client supplies the queued prompt text; engine preserves or edits it via `prompt.queue.control`.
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
    /// Engine marks this true for synthetic child-completion wakeups so cold hydration restores `suppress_user_entry` and anti-loop guards; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_child_completion_notification: bool,
    /// Host optionally attaches orthogonal maintenance turn metadata (`ADR 0019`); engine preserves it while queued and stamps it onto the turn's entries when dequeued.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_meta: Option<HostTurnMeta>,
}

/// Hard UTF-8 byte ceiling on [`SubagentRecord::title`] to protect the 256 KiB catalog wire budget (`PLG-24`).
pub const MAX_SUBAGENT_TITLE_BYTES: usize = 256;

/// Hard UTF-8 byte ceiling on [`SubagentRecord::description`] to protect the 256 KiB catalog wire budget (`PLG-24`).
pub const MAX_SUBAGENT_DESCRIPTION_BYTES: usize = 512;

/// Hard UTF-8 byte ceiling on [`SubagentRecord::cwd`] to protect the 256 KiB catalog wire budget (`PLG-24`).
pub const MAX_SUBAGENT_CWD_BYTES: usize = 512;

/// Maximum number of [`SubagentRecord`] items serialized into a single catalog snapshot or delta (`PLG-24`).
pub const MAX_CATALOG_SUBAGENTS: usize = 64;

/// Bounds an optional subagent metadata string field to `max_bytes` at a valid UTF-8 boundary (`PLG-24`).
pub fn bound_subagent_text(raw: Option<&str>, max_bytes: usize) -> Option<String> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(truncate_utf8_with_ellipsis(trimmed, max_bytes))
}

/// Bounds a [`SubagentRecord`] metadata fields in place so wire snapshots and deltas stay within budget (`PLG-24`).
pub fn sanitize_subagent_record(rec: &mut SubagentRecord) {
    rec.title = bound_subagent_text(rec.title.as_deref(), MAX_SUBAGENT_TITLE_BYTES);
    rec.description =
        bound_subagent_text(rec.description.as_deref(), MAX_SUBAGENT_DESCRIPTION_BYTES);
    rec.cwd = bound_subagent_text(rec.cwd.as_deref(), MAX_SUBAGENT_CWD_BYTES);
}

/// Bounds a slice of [`SubagentRecord`] items for strict `<= 256 KiB` catalog wire projection (`PLG-24`).
///
/// Retains all currently running/idle subagents first, then the most recent settled records up
/// to `max_items`, sanitizing every string field.
pub fn bound_catalog_subagents(
    records: &[SubagentRecord],
    max_items: usize,
) -> Vec<SubagentRecord> {
    if records.is_empty() || max_items == 0 {
        return Vec::new();
    }
    let mut selected: Vec<SubagentRecord> = if records.len() <= max_items {
        records.to_vec()
    } else {
        let mut active: Vec<SubagentRecord> = records
            .iter()
            .filter(|r| !r.status.is_terminal())
            .cloned()
            .collect();
        if active.len() >= max_items {
            active.truncate(max_items);
            active
        } else {
            let remaining = max_items - active.len();
            let settled: Vec<SubagentRecord> = records
                .iter()
                .filter(|r| r.status.is_terminal())
                .rev()
                .take(remaining)
                .cloned()
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect();
            let mut combined = settled;
            combined.extend(active);
            combined
        }
    };
    for rec in &mut selected {
        sanitize_subagent_record(rec);
    }
    selected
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
