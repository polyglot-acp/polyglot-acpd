//! Linear mainline reset, attached side branches, epoch-scoped handles, and terminal disposal (ADR 0007).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::acp::ContentBlock;

use super::{
    default_true, is_false, is_zero_u32, is_zero_u64, PromptAttachmentInput, TranscriptEntry,
};

/// Lifecycle status of an attached side branch anchored to a mainline entry (ADR 0007).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SideBranchStatus {
    #[default]
    Active,
    Landed,
    Detached,
}

/// Return / landing policy governing how a side branch returns to `main` (ADR 0007).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchReturnPolicy {
    Direct,
    #[default]
    Manual,
    AgentDecided,
}

/// Attribution describing who landed a side branch onto `main`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchLandedBy {
    User,
    Agent,
    Auto,
}

/// Live execution status of a side branch turn.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchTurnStatus {
    #[default]
    Idle,
    Running,
    Error,
}

/// Attached side branch anchored to a mainline entry (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SideBranchRecord {
    pub branch_id: String,
    pub anchor_entry_id: String,
    pub agent_profile_id: String,
    #[serde(default)]
    pub status: SideBranchStatus,
    #[serde(default)]
    pub mainline_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_entry_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_group_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detached_at_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub pinned: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub return_policy: Option<BranchReturnPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landed_by: Option<BranchLandedBy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_status: Option<BranchTurnStatus>,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub suppressed_questions_count: u32,
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_unlanded_updates: bool,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
}

/// Lifecycle status of an epoch-scoped upstream ACP session handle (ADR 0007).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchHandleStatus {
    #[default]
    Active,
    Invalidated,
    Disposed,
}

/// Epoch-scoped upstream ACP session handle bound to `(sessionId, branchId, agentProfileId, mainlineEpoch)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchHandleRecord {
    pub branch_id: String,
    pub agent_profile_id: String,
    #[serde(default)]
    pub mainline_epoch: u64,
    pub acp_session_id: String,
    #[serde(default)]
    pub synced_entry_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub synced_up_to_entry_id: Option<String>,
    #[serde(default)]
    pub status: BranchHandleStatus,
}

/// Reason a side branch entered terminal disposal (`session.branch.dispose`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchDisposalReason {
    Landed,
    Pruned,
    Detached,
    SummaryComplete,
}

/// Outcome of capability-driven upstream `session/delete` during terminal disposal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchDisposalOutcome {
    Deleted,
    ClosedOnly,
    SkippedUnsupported,
    Failed,
}

/// `session.mainline.reset` request payload (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionMainlineResetRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
    pub anchor_entry_id: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_anchor: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// `session.mainline.reset.result` payload (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionMainlineResetResult {
    pub session_id: String,
    pub anchor_entry_id: String,
    pub previous_epoch: u64,
    pub mainline_epoch: u64,
    #[serde(default)]
    pub detached_entry_ids: Vec<String>,
    #[serde(default)]
    pub detached_branch_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unlanded_branch_ids: Vec<String>,
    #[serde(default)]
    pub invalidated_handle_keys: Vec<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub no_op: bool,
}

/// `session.mainline.undo_reset` request payload (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionMainlineUndoResetRequest {
    pub session_id: String,
}

/// `session.branch.dispose` request payload (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchDisposeRequest {
    pub session_id: String,
    pub branch_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_profile_id: Option<String>,
    pub reason: BranchDisposalReason,
}

/// `session.branch.disposed` secondary lifecycle event emitted by `acpd` after terminal disposal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchDisposedEvent {
    pub session_id: String,
    pub branch_id: String,
    pub agent_profile_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_session_id: Option<String>,
    pub reason: BranchDisposalReason,
    pub closed_upstream: bool,
    pub delete_outcome: BranchDisposalOutcome,
}

/// Per-provider native ACP session affinity returned to the Control Plane / Host for storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAffinityRecord {
    pub acp_session_id: String,
    #[serde(default)]
    pub synced_entry_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub mainline_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub synced_up_to_entry_id: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub invalidated: bool,
}

/// Target specification for a single side branch spawned in `session.branch.broadcast` (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchTargetSpec {
    pub agent_profile_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub bypass_permissions: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub config_overrides: BTreeMap<String, String>,
}

/// `session.branch.broadcast` request payload (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchBroadcastRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_entry_id: Option<String>,
    pub targets: Vec<BranchTargetSpec>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub auto_land: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub return_policy: Option<BranchReturnPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rounds: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocks: Vec<ContentBlock>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<PromptAttachmentInput>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub fanout_depth: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direct_insert_max_chars: Option<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

impl SessionBranchBroadcastRequest {
    /// Resolves effective [`BranchReturnPolicy`] from explicit `return_policy` or legacy `auto_land`.
    pub fn resolved_return_policy(&self) -> BranchReturnPolicy {
        self.return_policy.unwrap_or(if self.auto_land {
            BranchReturnPolicy::Direct
        } else {
            BranchReturnPolicy::Manual
        })
    }
}

/// `session.branch.broadcast.result` response payload (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchBroadcastResult {
    pub session_id: String,
    pub anchor_entry_id: String,
    pub mainline_epoch: u64,
    pub branches: Vec<SideBranchRecord>,
}

/// `session.branch.fork` request payload (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchForkRequest {
    pub session_id: String,
    pub anchor_entry_id: String,
    pub agent_profile_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub bypass_permissions: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub auto_land: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub return_policy: Option<BranchReturnPolicy>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub config_overrides: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub fanout_depth: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `session.branch.land` request payload (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchLandRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
    pub branch_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direct_insert_max_chars: Option<usize>,
    #[serde(default = "default_true")]
    pub dispose_upstream: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub switch_adopted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_summary_entry_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landed_by: Option<BranchLandedBy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_group_id: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub skip_summarization: bool,
}

/// `session.branch.land.result` response payload (ADR 0007 M2/M3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchLandResult {
    pub session_id: String,
    pub branch_id: String,
    pub summary_entry_id: String,
    pub direct_inserted: bool,
    pub disposed_upstream: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub disposal_deferred: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub replaced_existing: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mainline_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_group_id: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub summarized: bool,
}

/// `session.branch.land_batch` multi-branch atomic land request payload (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchLandBatchRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
    pub branch_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub switch_adopted: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub summary_texts: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direct_insert_max_chars: Option<usize>,
    #[serde(default = "default_true")]
    pub dispose_upstream: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landed_by: Option<BranchLandedBy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_group_id: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub skip_summarization: bool,
}

/// Per-branch outcome inside `session.branch.land_batch.result`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchLandBatchItem {
    pub branch_id: String,
    pub summary_entry_id: String,
    pub direct_inserted: bool,
    pub disposed_upstream: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub disposal_deferred: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub replaced_existing: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub summarized: bool,
}

/// `session.branch.land_batch.result` response payload (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchLandBatchResult {
    pub session_id: String,
    pub mainline_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_group_id: Option<String>,
    pub items: Vec<SessionBranchLandBatchItem>,
}

/// `session.branch.cancel` request payload canceling an in-flight side branch turn (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchCancelRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub session_id: String,
    pub branch_id: String,
}

/// `session.branch.prune` request payload (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchPruneRequest {
    pub session_id: String,
    pub branch_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<BranchDisposalReason>,
}

/// Compact summary index entry for sibling side branches (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SideBranchSummaryIndex {
    pub branch_id: String,
    pub agent_profile_id: String,
    pub status: SideBranchStatus,
    pub anchor_entry_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_entry_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_status: Option<BranchTurnStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_count: Option<u32>,
}

/// `session.branch.peek` pull-on-demand mainline delta & sibling index request (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchPeekRequest {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since_entry_id: Option<String>,
    #[serde(default = "default_true")]
    pub include_sibling_summaries: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_branch_id: Option<String>,
}

/// `session.branch.peek.result` response payload (ADR 0007 M2/M3).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchPeekResult {
    pub session_id: String,
    pub mainline_epoch: u64,
    #[serde(default)]
    pub mainline_delta: Vec<TranscriptEntry>,
    #[serde(default)]
    pub sibling_summaries: Vec<SideBranchSummaryIndex>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub peer_entries: Vec<TranscriptEntry>,
}

/// `session.branch.send` interactive multi-turn follow-up request payload (ADR 0007 M3).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchSendRequest {
    pub session_id: String,
    pub branch_id: String,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub bypass_permissions: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `session.branch.update` Turn Graph metadata CRUD payload (rename, pin, tags; ADR 0007 M3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchUpdateRequest {
    pub session_id: String,
    pub branch_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
}

/// `session.branch.restore` Undo-prune request payload (ADR 0007 M3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchRestoreRequest {
    pub session_id: String,
    pub branch_id: String,
}
