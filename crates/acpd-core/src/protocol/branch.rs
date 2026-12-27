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
    /// Engine marks this side branch active and open for follow-up turns or landing.
    #[default]
    Active,
    /// Engine marks this side branch landed after committing its summary entry to mainline.
    Landed,
    /// Engine marks this side branch detached after pruning or a mainline reset.
    Detached,
}

/// Return / landing policy governing how a side branch returns to `main` (ADR 0007).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchReturnPolicy {
    /// Engine automatically lands the side branch onto mainline as soon as its turn completes.
    Direct,
    /// Engine holds branch output off mainline until the user explicitly lands it.
    #[default]
    Manual,
    /// Engine lets the orchestrating agent decide whether and when to land branch results.
    AgentDecided,
}

/// Attribution describing who landed a side branch onto `main`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchLandedBy {
    /// User explicitly initiated landing via UI or client RPC.
    User,
    /// Orchestrating agent initiated landing via MCP or orchestration RPC.
    Agent,
    /// Engine automatically landed the branch under a `Direct` return policy.
    Auto,
}

/// Live execution status of a side branch turn.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchTurnStatus {
    /// Engine marks the side branch idle with no active turn running.
    #[default]
    Idle,
    /// Engine marks the side branch actively executing a turn.
    Running,
    /// Engine marks the side branch's latest turn terminated in error.
    Error,
}

/// Attached side branch anchored to a mainline entry (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SideBranchRecord {
    /// Engine mints this unique side-branch identifier on creation; clients treat it as immutable.
    pub branch_id: String,
    /// Engine records the mainline entry ID where this branch forked; clients treat it as immutable.
    pub anchor_entry_id: String,
    /// Engine records the provider profile assigned to this side branch; clients treat it as read-only.
    pub agent_profile_id: String,
    /// Engine updates this branch lifecycle state (`active`, `landed`, `detached`); clients treat it as read-only.
    #[serde(default)]
    pub status: SideBranchStatus,
    /// Engine records the mainline epoch active when this branch forked; clients treat it as read-only.
    #[serde(default)]
    pub mainline_epoch: u64,
    /// Caller or user optionally sets a display label for this side branch; engine stores it without advancing `header.updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Caller optionally assigns an isolated worktree directory on fork/broadcast; engine preserves it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    /// Engine links the landed mainline summary entry ID once landed; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_entry_id: Option<String>,
    /// Engine assigns a shared merge-group ID when multiple sibling branches converge; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_group_id: Option<String>,
    /// Engine records the mainline epoch at which this branch was detached; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detached_at_epoch: Option<u64>,
    /// User toggles this curation flag via `session.branch.update`; engine persists it without advancing `header.updated_at`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub pinned: bool,
    /// User curates branch tags via `session.branch.update`; engine persists them without advancing `header.updated_at`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Caller sets how this branch returns to mainline on creation; engine enforces it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub return_policy: Option<BranchReturnPolicy>,
    /// Engine records who landed this branch onto mainline; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landed_by: Option<BranchLandedBy>,
    /// Engine updates live branch turn execution status (`idle`/`running`/`error`); clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_status: Option<BranchTurnStatus>,
    /// Engine counts interactive questions suppressed during autonomous branch execution; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub suppressed_questions_count: u32,
    /// Engine sets this flag when follow-up turns occur after a prior landing; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_unlanded_updates: bool,
    /// Engine stamps branch creation time in UTC RFC 3339 format once; all peers treat it as immutable.
    pub created_at: String,
    /// Engine advances this branch-scoped timestamp on branch lifecycle or curation mutations; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
}

/// Lifecycle status of an epoch-scoped upstream ACP session handle (ADR 0007).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchHandleStatus {
    /// Engine marks this upstream ACP handle active and eligible for native resume.
    #[default]
    Active,
    /// Engine marks this handle invalidated after a mainline reset epoch bump.
    Invalidated,
    /// Engine marks this handle terminally disposed and closed upstream.
    Disposed,
}

/// Epoch-scoped upstream ACP session handle bound to `(sessionId, branchId, agentProfileId, mainlineEpoch)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchHandleRecord {
    /// Engine binds this handle to a specific side-branch ID; host persists and echoes it read-only.
    pub branch_id: String,
    /// Engine binds this handle to a specific provider profile ID; host persists and echoes it read-only.
    pub agent_profile_id: String,
    /// Engine scopes this handle to one mainline epoch to prevent stale resume; host persists it read-only.
    #[serde(default)]
    pub mainline_epoch: u64,
    /// Engine records the native upstream ACP session ID; host persists it verbatim for branch resume.
    pub acp_session_id: String,
    /// Engine tracks how many entries have been synced into this upstream handle; host persists it read-only.
    #[serde(default)]
    pub synced_entry_count: u64,
    /// Engine records the last synced entry ID watermark for delta handoff; host persists it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub synced_up_to_entry_id: Option<String>,
    /// Engine tracks whether this handle is active, invalidated, or disposed; host persists it read-only.
    #[serde(default)]
    pub status: BranchHandleStatus,
}

/// Reason a side branch entered terminal disposal (`session.branch.dispose`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchDisposalReason {
    /// Engine disposed the upstream handle after landing the side branch onto mainline.
    Landed,
    /// Engine disposed the upstream handle after pruning the side branch.
    Pruned,
    /// Engine disposed the upstream handle after a mainline reset detached the branch.
    Detached,
    /// Engine disposed the temporary upstream handle after summarization finished.
    SummaryComplete,
}

/// Outcome of capability-driven upstream `session/delete` during terminal disposal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchDisposalOutcome {
    /// Provider confirmed deletion of the upstream ACP session.
    Deleted,
    /// Engine closed the transport without deleting because only local teardown applied.
    ClosedOnly,
    /// Engine skipped upstream deletion because the provider does not advertise `session/delete`.
    SkippedUnsupported,
    /// Provider returned an error when engine attempted upstream `session/delete`.
    Failed,
}

/// `session.mainline.reset` request payload (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionMainlineResetRequest {
    /// Hub optionally routes this command to the target node ID; engine treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Client identifies the session whose mainline should be rewound; engine validates it read-only.
    pub session_id: String,
    /// Client selects the mainline entry ID to rewind back to; engine detaches entries after it.
    pub anchor_entry_id: String,
    /// Client sets this flag to also detach `anchor_entry_id` itself; engine defaults to keeping the anchor.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_anchor: bool,
    /// Client optionally supplies an audit reason for the reset; engine records it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// `session.mainline.reset.result` payload (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionMainlineResetResult {
    /// Engine echoes the reset session ID; clients treat it as read-only.
    pub session_id: String,
    /// Engine echoes the anchor entry ID used for the reset; clients treat it as read-only.
    pub anchor_entry_id: String,
    /// Engine reports the mainline epoch immediately before reset; clients treat it as read-only.
    pub previous_epoch: u64,
    /// Engine reports the incremented mainline epoch after reset; clients treat it as read-only.
    pub mainline_epoch: u64,
    /// Engine lists all entry IDs detached by this reset; clients hide them read-only.
    #[serde(default)]
    pub detached_entry_ids: Vec<String>,
    /// Engine lists all side-branch IDs detached by this reset; clients treat them as read-only.
    #[serde(default)]
    pub detached_branch_ids: Vec<String>,
    /// Engine lists previously landed sibling branch IDs unlanded by this reset; clients treat them as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unlanded_branch_ids: Vec<String>,
    /// Engine lists upstream ACP handle keys invalidated by the epoch bump; host treats them as read-only.
    #[serde(default)]
    pub invalidated_handle_keys: Vec<String>,
    /// Engine sets this flag when no entries lay after `anchor_entry_id`; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub no_op: bool,
}

/// `session.mainline.undo_reset` request payload (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionMainlineUndoResetRequest {
    /// Client identifies the session whose last mainline reset should be undone; engine validates it read-only.
    pub session_id: String,
}

/// `session.branch.dispose` request payload (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchDisposeRequest {
    /// Caller identifies the owning session ID; engine scopes disposal to it.
    pub session_id: String,
    /// Caller identifies the side-branch ID whose upstream ACP handle should be disposed; engine disposes it.
    pub branch_id: String,
    /// Caller optionally narrows disposal to one provider profile; engine disposes all matching handles when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_profile_id: Option<String>,
    /// Caller supplies the lifecycle reason triggering terminal disposal; engine echoes it in `session.branch.disposed`.
    pub reason: BranchDisposalReason,
}

/// `session.branch.disposed` secondary lifecycle event emitted by `acpd` after terminal disposal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchDisposedEvent {
    /// Engine echoes the owning session ID; clients and host treat it as read-only.
    pub session_id: String,
    /// Engine identifies the disposed side-branch ID; clients and host treat it as read-only.
    pub branch_id: String,
    /// Engine identifies the provider profile whose handle was disposed; clients and host treat it as read-only.
    pub agent_profile_id: String,
    /// Engine reports the upstream ACP session ID that was closed or deleted; host treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_session_id: Option<String>,
    /// Engine echoes the disposal trigger reason; clients and host treat it as read-only.
    pub reason: BranchDisposalReason,
    /// Engine reports whether a live upstream transport connection was torn down; clients treat it as read-only.
    pub closed_upstream: bool,
    /// Engine reports the capability-driven upstream `session/delete` outcome; clients treat it as read-only.
    pub delete_outcome: BranchDisposalOutcome,
}

/// Per-provider native ACP session affinity returned to the Control Plane / Host for storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAffinityRecord {
    /// Engine records the native upstream ACP session ID; host persists and restores it verbatim.
    pub acp_session_id: String,
    /// Engine tracks how many transcript entries this provider session has observed; host persists it read-only.
    #[serde(default)]
    pub synced_entry_count: u64,
    /// Engine optionally scopes this affinity to a side-branch ID; host persists it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
    /// Engine binds this affinity to the mainline epoch when created; engine ignores stale epochs on resume.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub mainline_epoch: u64,
    /// Engine records the last synced entry ID watermark for delta handoff; host persists it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub synced_up_to_entry_id: Option<String>,
    /// Engine sets this flag when mainline reset invalidates native resume; host persists it read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub invalidated: bool,
}

/// Target specification for a single side branch spawned in `session.branch.broadcast` (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchTargetSpec {
    /// Caller selects the provider profile ID to run in this spawned branch; engine validates it read-only.
    pub agent_profile_id: String,
    /// Caller optionally assigns an initial display label for this spawned branch; engine stores it verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Caller optionally assigns an isolated Git worktree directory for this branch; engine uses it on spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    /// Caller enables permission bypass for this branch target; engine enforces it during branch turns.
    #[serde(default, skip_serializing_if = "is_false")]
    pub bypass_permissions: bool,
    /// Caller supplies per-branch ACP config overrides (e.g. `model`, `thought_level`); engine applies them on spawn.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub config_overrides: BTreeMap<String, String>,
}

/// `session.branch.broadcast` request payload (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchBroadcastRequest {
    /// Hub optionally routes this broadcast to the owning node ID; engine treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Caller identifies the parent session to fan out side branches from; engine validates it read-only.
    pub session_id: String,
    /// Caller supplies the prompt broadcast to every spawned branch target; engine dispatches it to each branch.
    pub prompt: String,
    /// Caller optionally selects the mainline anchor entry ID; engine defaults to the latest mainline entry when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_entry_id: Option<String>,
    /// Caller lists one or more provider targets to fan out in parallel; engine creates a `SideBranchRecord` per target.
    pub targets: Vec<BranchTargetSpec>,
    /// Caller sets legacy direct auto-landing when `return_policy` is unset; engine maps it to `BranchReturnPolicy::Direct`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub auto_land: bool,
    /// Caller optionally sets the explicit branch return policy; engine overrides `auto_land` when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub return_policy: Option<BranchReturnPolicy>,
    /// Caller optionally caps autonomous multi-round branch turns; engine enforces it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rounds: Option<u32>,
    /// Caller optionally attaches multimodal blocks to the broadcast prompt; engine forwards them to each target.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocks: Vec<ContentBlock>,
    /// Caller optionally attaches composer attachments to the broadcast prompt; engine strips binary payloads into summaries.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<PromptAttachmentInput>,
    /// Caller tracks nested fan-out recursion depth; engine enforces fan-out depth caps read-only.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub fanout_depth: u64,
    /// Caller optionally sets the character ceiling below which direct landing skips summarization; engine enforces it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direct_insert_max_chars: Option<usize>,
    /// Host optionally supplies MCP servers for spawned branch providers; engine inherits session MCP servers when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<Value>,
    /// Host optionally supplies a system prompt override for spawned branch providers; engine applies it on spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    /// Host optionally supplies environment overrides for spawned branch providers; engine merges them on spawn.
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
    /// Engine echoes the parent session ID; clients treat it as read-only.
    pub session_id: String,
    /// Engine reports the resolved mainline anchor entry ID; clients treat it as read-only.
    pub anchor_entry_id: String,
    /// Engine reports the active mainline epoch when the broadcast launched; clients treat it as read-only.
    pub mainline_epoch: u64,
    /// Engine returns the newly created side-branch metadata records; clients treat them as read-only.
    pub branches: Vec<SideBranchRecord>,
}

/// `session.branch.fork` request payload (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchForkRequest {
    /// Caller identifies the owning session ID; engine validates it read-only.
    pub session_id: String,
    /// Caller selects the mainline entry ID where the new side branch attaches; engine validates it read-only.
    pub anchor_entry_id: String,
    /// Caller selects the provider profile ID for this side branch; engine spawns it using that manifest.
    pub agent_profile_id: String,
    /// Caller optionally supplies an immediate opening prompt for the forked branch; engine runs it if non-empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    /// Caller optionally assigns an initial display label for the forked branch; engine stores it verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Caller optionally assigns an isolated Git worktree directory for this branch; engine uses it on spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    /// Caller enables permission bypass for this branch; engine enforces it during branch turns.
    #[serde(default, skip_serializing_if = "is_false")]
    pub bypass_permissions: bool,
    /// Caller sets legacy direct auto-landing when `return_policy` is unset; engine maps it to `BranchReturnPolicy::Direct`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub auto_land: bool,
    /// Caller optionally sets the explicit branch return policy; engine overrides `auto_land` when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub return_policy: Option<BranchReturnPolicy>,
    /// Caller supplies per-branch ACP config overrides; engine applies them on spawn.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub config_overrides: BTreeMap<String, String>,
    /// Caller tracks nested fan-out recursion depth; engine enforces depth limits read-only.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub fanout_depth: u64,
    /// Host optionally supplies MCP servers for this branch; engine inherits session MCP servers when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<Value>,
    /// Host optionally supplies a system prompt override for this branch; engine applies it on spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    /// Host optionally supplies environment overrides for this branch; engine merges them on spawn.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `session.branch.land` request payload (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchLandRequest {
    /// Hub optionally routes this command to the owning node ID; engine treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Caller identifies the owning session ID; engine validates it read-only.
    pub session_id: String,
    /// Caller selects the side-branch ID to land onto mainline; engine commits its summary entry.
    pub branch_id: String,
    /// Caller optionally supplies explicit summary text; engine derives or summarizes branch output when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_text: Option<String>,
    /// Caller optionally sets the character threshold for direct insertion without summarization; engine enforces it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direct_insert_max_chars: Option<usize>,
    /// Caller controls whether engine disposes the branch's upstream ACP handle after landing; defaults to `true`.
    #[serde(default = "default_true")]
    pub dispose_upstream: bool,
    /// Caller sets this flag to replace an already-adopted sibling branch at the same anchor; engine unlands the prior winner.
    #[serde(default, skip_serializing_if = "is_false")]
    pub switch_adopted: bool,
    /// Caller optionally names a specific prior summary entry ID to replace in place; engine validates it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_summary_entry_id: Option<String>,
    /// Caller attributes who initiated landing (`user`, `agent`, `auto`); engine records it on the landed entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landed_by: Option<BranchLandedBy>,
    /// Caller optionally supplies a merge-group ID for converging sibling landings; engine assigns one when converging.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_group_id: Option<String>,
    /// Caller sets this flag to bypass LLM summarization and land raw branch output directly; engine honors it once.
    #[serde(default, skip_serializing_if = "is_false")]
    pub skip_summarization: bool,
}

/// `session.branch.land.result` response payload (ADR 0007 M2/M3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchLandResult {
    /// Engine echoes the owning session ID; clients treat it as read-only.
    pub session_id: String,
    /// Engine echoes the landed side-branch ID; clients treat it as read-only.
    pub branch_id: String,
    /// Engine returns the mainline transcript entry ID created or replaced by landing; clients treat it as read-only.
    pub summary_entry_id: String,
    /// Engine reports whether branch text was inserted verbatim without summarization; clients treat it as read-only.
    pub direct_inserted: bool,
    /// Engine reports whether the upstream ACP handle was disposed immediately; clients treat it as read-only.
    pub disposed_upstream: bool,
    /// Engine flags that upstream disposal was deferred until an active branch turn settles; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub disposal_deferred: bool,
    /// Engine reports whether landing replaced an existing mainline summary entry; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub replaced_existing: bool,
    /// Engine reports the resulting mainline epoch when landing bumped it; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mainline_epoch: Option<u64>,
    /// Engine reports the shared merge-group ID when sibling branches converged; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_group_id: Option<String>,
    /// Engine reports whether an LLM summarization pass produced the landed text; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub summarized: bool,
}

/// `session.branch.land_batch` multi-branch atomic land request payload (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchLandBatchRequest {
    /// Hub optionally routes this command to the owning node ID; engine treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Caller identifies the owning session ID; engine validates it read-only.
    pub session_id: String,
    /// Caller lists the ordered side-branch IDs to land atomically; engine validates and lands them together.
    pub branch_ids: Vec<String>,
    /// Caller sets this flag to replace previously adopted siblings at the same anchor; engine unlands prior winners.
    #[serde(default, skip_serializing_if = "is_false")]
    pub switch_adopted: bool,
    /// Caller optionally maps `branch_id` to explicit summary text; engine falls back to branch output for omitted entries.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub summary_texts: BTreeMap<String, String>,
    /// Caller optionally sets the character ceiling for direct insertion across the batch; engine enforces it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direct_insert_max_chars: Option<usize>,
    /// Caller controls whether engine disposes upstream ACP handles after batch landing; defaults to `true`.
    #[serde(default = "default_true")]
    pub dispose_upstream: bool,
    /// Caller attributes who initiated the batch landing; engine records it on every landed entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landed_by: Option<BranchLandedBy>,
    /// Caller optionally supplies a shared merge-group ID; engine mints one automatically when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_group_id: Option<String>,
    /// Caller sets this flag to skip LLM summarization for every branch in the batch; engine honors it once.
    #[serde(default, skip_serializing_if = "is_false")]
    pub skip_summarization: bool,
}

/// Per-branch outcome inside `session.branch.land_batch.result`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchLandBatchItem {
    /// Engine identifies which side branch this batch outcome corresponds to; clients treat it as read-only.
    pub branch_id: String,
    /// Engine returns the mainline summary entry ID created or updated for this branch; clients treat it as read-only.
    pub summary_entry_id: String,
    /// Engine reports whether this branch landed verbatim without summarization; clients treat it as read-only.
    pub direct_inserted: bool,
    /// Engine reports whether this branch's upstream ACP handle was disposed immediately; clients treat it as read-only.
    pub disposed_upstream: bool,
    /// Engine flags that upstream disposal was deferred until an active turn finishes; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub disposal_deferred: bool,
    /// Engine reports whether this item replaced an earlier mainline summary entry; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub replaced_existing: bool,
    /// Engine reports whether LLM summarization generated this item's text; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub summarized: bool,
}

/// `session.branch.land_batch.result` response payload (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchLandBatchResult {
    /// Engine echoes the owning session ID; clients treat it as read-only.
    pub session_id: String,
    /// Engine reports the post-batch mainline epoch; clients treat it as read-only.
    pub mainline_epoch: u64,
    /// Engine reports the shared merge-group ID unifying all landed items; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_group_id: Option<String>,
    /// Engine returns per-branch landing outcomes in request order; clients treat them as read-only.
    pub items: Vec<SessionBranchLandBatchItem>,
}

/// `session.branch.cancel` request payload canceling an in-flight side branch turn (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchCancelRequest {
    /// Hub optionally routes this cancel command to the owning node ID; engine treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Caller identifies the owning session ID; engine validates it read-only.
    pub session_id: String,
    /// Caller identifies the side branch whose active turn should be cancelled; engine interrupts only that branch.
    pub branch_id: String,
}

/// `session.branch.prune` request payload (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchPruneRequest {
    /// Caller identifies the owning session ID; engine validates it read-only.
    pub session_id: String,
    /// Caller identifies the side branch to soft-detach and dispose; engine marks it `Detached`.
    pub branch_id: String,
    /// Caller optionally specifies the disposal reason; engine defaults to `BranchDisposalReason::Pruned`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<BranchDisposalReason>,
}

/// Compact summary index entry for sibling side branches (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SideBranchSummaryIndex {
    /// Engine identifies the indexed sibling side branch; callers treat it as read-only.
    pub branch_id: String,
    /// Engine reports the provider profile assigned to this sibling branch; callers treat it as read-only.
    pub agent_profile_id: String,
    /// Engine reports the sibling branch lifecycle state; callers treat it as read-only.
    pub status: SideBranchStatus,
    /// Engine reports the mainline anchor entry ID for this sibling branch; callers treat it as read-only.
    pub anchor_entry_id: String,
    /// Engine reports the landed summary entry ID when landed; callers treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_entry_id: Option<String>,
    /// Engine provides a bounded text preview of the sibling branch's latest assistant output; callers treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_preview: Option<String>,
    /// Engine reports the sibling branch's live turn status; callers treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_status: Option<BranchTurnStatus>,
    /// Engine counts active entries recorded on this sibling branch; callers treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_count: Option<u32>,
}

/// `session.branch.peek` pull-on-demand mainline delta & sibling index request (ADR 0007 M2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchPeekRequest {
    /// Caller identifies the owning session ID to inspect; engine reads it read-only.
    pub session_id: String,
    /// Caller optionally identifies the requesting side branch so it can be excluded from sibling summaries; engine reads it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
    /// Caller optionally sets the last seen mainline entry ID watermark; engine returns only newer mainline entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since_entry_id: Option<String>,
    /// Caller controls whether sibling branch summary metadata is included; defaults to `true`.
    #[serde(default = "default_true")]
    pub include_sibling_summaries: bool,
    /// Caller optionally names one sibling branch whose transcript entries should be returned; engine reads it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_branch_id: Option<String>,
}

/// `session.branch.peek.result` response payload (ADR 0007 M2/M3).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchPeekResult {
    /// Engine echoes the inspected session ID; callers treat it as read-only.
    pub session_id: String,
    /// Engine reports the current mainline epoch at peek time; callers treat it as read-only.
    pub mainline_epoch: u64,
    /// Engine returns active mainline entries appended after `since_entry_id`; callers treat them as read-only.
    #[serde(default)]
    pub mainline_delta: Vec<TranscriptEntry>,
    /// Engine returns compact metadata summaries for sibling side branches; callers treat them as read-only.
    #[serde(default)]
    pub sibling_summaries: Vec<SideBranchSummaryIndex>,
    /// Engine returns transcript entries of `read_branch_id` when requested; callers treat them as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub peer_entries: Vec<TranscriptEntry>,
}

/// `session.branch.send` interactive multi-turn follow-up request payload (ADR 0007 M3).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchSendRequest {
    /// Caller identifies the owning session ID; engine validates it read-only.
    pub session_id: String,
    /// Caller identifies the target side branch to continue; engine appends the follow-up turn to it.
    pub branch_id: String,
    /// Caller supplies the follow-up prompt text; engine appends it and advances both branch and session `updated_at`.
    pub prompt: String,
    /// Caller enables permission bypass for this branch follow-up turn; engine enforces it read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub bypass_permissions: bool,
    /// Host optionally supplies MCP servers for spawning or resuming the branch provider; engine reads them on connect.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<Value>,
    /// Host optionally supplies a system prompt override for the branch provider; engine reads it on connect.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    /// Host optionally supplies environment overrides for the branch provider; engine merges them on connect.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `session.branch.update` Turn Graph metadata CRUD payload (rename, pin, tags; ADR 0007 M3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchUpdateRequest {
    /// Caller identifies the owning session ID; engine validates it read-only.
    pub session_id: String,
    /// Caller identifies the side branch whose curation metadata should be updated; engine mutates it without advancing `header.updated_at`.
    pub branch_id: String,
    /// Caller optionally updates the branch display label; engine stores it while preserving `header.updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Caller optionally updates the branch pin flag; engine stores it while preserving `header.updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned: Option<bool>,
    /// Caller optionally replaces the branch tag list; engine deduplicates and stores it while preserving `header.updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
}

/// `session.branch.restore` Undo-prune request payload (ADR 0007 M3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBranchRestoreRequest {
    /// Caller identifies the owning session ID; engine validates it read-only.
    pub session_id: String,
    /// Caller identifies the detached side branch to restore; engine reactivates the branch and its entries.
    pub branch_id: String,
}
