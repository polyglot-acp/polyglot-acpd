//! Linear mainline reset, attached side branches, epoch-scoped handles, and terminal disposal (ADR 0007).

use serde::{Deserialize, Serialize};

use super::{is_false, is_zero_u64};

/// Lifecycle status of an attached side branch anchored to a mainline entry (ADR 0007).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SideBranchStatus {
    #[default]
    Active,
    Landed,
    Detached,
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
    pub detached_at_epoch: Option<u64>,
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
    pub session_id: String,
    pub anchor_entry_id: String,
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
    #[serde(default)]
    pub invalidated_handle_keys: Vec<String>,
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
