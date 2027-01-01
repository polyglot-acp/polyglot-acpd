//! Session lifecycle, prompt dispatch, search, diff, and snapshot payloads.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::acp::{
    AvailableCommand, CompactionTrigger, ConfigOption, ContentBlock, GoalSnapshot, PlanEntry,
};

use super::{
    default_true, is_false, is_zero_u64, ApprovalRequestedEvent, BackgroundTaskRecord,
    BranchHandleRecord, CompactionPolicy, HookSubscription, HostTurnMeta, PromptAttachmentInput,
    ProviderAffinityRecord, QueuedPromptRecord, SessionHeader, SessionUsage, SideBranchRecord,
    SteerPhase, SubagentRecord, TranscriptEntry,
};

/// Prompt dispatch mode (`prompt.send`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromptDispatchMode {
    /// Runs the prompt immediately on an idle session or rejects/queues according to caller policy.
    #[default]
    Normal,
    /// Injects mid-turn steering into an active turn via native steer or graceful boundary buffering.
    Steer,
    /// Appends the prompt to the session's FIFO prompt queue without interrupting an active turn.
    Enqueue,
}

/// `prompt.send` request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptSendRequest {
    /// Client identifies the target session ID to receive this prompt; engine routes the turn to it.
    pub session_id: String,
    /// Client supplies the user's prompt text for this turn; engine appends it as a `UserPrompt` entry and advances `updated_at`.
    pub prompt: String,
    /// Client optionally supplies pre-built multimodal ACP content blocks; engine forwards them to the turn without persisting raw binaries.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocks: Vec<ContentBlock>,
    /// Client supplies composer attachments for this turn; engine strips binary bytes into `PromptAttachmentSummary`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<PromptAttachmentInput>,
    /// Client optionally attaches an invoked slash-skill badge label; engine stores and echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invoked_skill_label: Option<String>,
    /// Client optionally supplies a compatibility notice displayed on the user entry; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compat_notice: Option<String>,
    /// Client optionally tags the workflow mode active when sending; engine preserves it on queued prompts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_mode_name: Option<String>,
    /// Client selects `normal`, `steer`, or `enqueue` dispatch behavior; engine routes the prompt accordingly.
    #[serde(default)]
    pub dispatch_mode: PromptDispatchMode,
    /// Client optionally supplies an idempotency key per send; engine echoes it read-only in acks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_message_id: Option<String>,
    /// Client optionally identifies the sending device name; engine persists it on the `UserPrompt` entry read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_device_name: Option<String>,
    /// Orchestration caller sets the originating node ID for cross-session dispatch; engine treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_node_id: Option<String>,
    /// Orchestration caller sets the originating session ID for cross-session dispatch; engine echoes it on the `UserPrompt`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_id: Option<String>,
    /// Orchestration caller sets the originating session title for attribution; engine echoes it on the `UserPrompt`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_title: Option<String>,
    /// Orchestration caller increments recursion depth on delegated prompts; engine enforces depth limits read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_depth: Option<u32>,
    /// Orchestration caller appends ancestor session IDs for cycle detection; engine validates it read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegation_chain: Vec<String>,
    /// Caller optionally authorizes parent LLM auto-wakeup on delegated `orchestration.child_completed` turns (`TD-002a`); engine inherits the session default when `None` on delegated turns and forces `false` on non-delegated turns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify_parent_on_complete: Option<bool>,
    /// Caller optionally supplies a unique per-dispatch ID echoed back on `orchestration.child_completed` for First-Wins dedup (`PLG-44`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_id: Option<String>,
    /// Host optionally refreshes per-session MCP server definitions before this turn; engine applies them on next spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<Vec<Value>>,
    /// Host optionally refreshes the session system prompt before this turn; engine applies it on next spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    /// Host optionally refreshes environment overrides before this turn; engine applies them on next spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_overrides: Option<BTreeMap<String, String>>,
    /// Host optionally updates permission bypass mode for this session before dispatching the turn; engine enforces it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bypass_permissions: Option<bool>,
    /// Client supplies temporary ACP config overrides to apply before this turn; engine applies them transiently.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub config_overrides: BTreeMap<String, String>,
    /// Client supplies ACP config values to restore after this turn settles; engine applies them on settlement.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub restore_config_after_turn: BTreeMap<String, String>,
    /// Client sets this flag to hard-cancel an active turn or compaction before running this prompt; engine honors it once.
    #[serde(default, skip_serializing_if = "is_false")]
    pub force_interrupt: bool,
    /// Host optionally attaches orthogonal maintenance turn metadata (`ADR 0019`); engine enforces non-preemptive queueing, timestamp isolation, and `hostTurnId` propagation across the turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_meta: Option<HostTurnMeta>,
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
    /// Caller supplies its owning node ID for cross-node completion routing; engine treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_node_id: Option<String>,
    /// Caller supplies its session ID for parent attribution and setting inheritance; engine treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_session_id: Option<String>,
    /// Caller optionally targets a specific remote node ID; Hub routes the dispatch read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_node_id: Option<String>,
    /// Caller optionally targets an existing session ID; engine implicitly creates a child session when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Caller optionally links an implicitly created target session to a project ID; engine stores it once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    /// Caller optionally specifies the workspace path when implicitly creating a target session; engine applies it once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    /// Caller optionally selects the provider manifest ID for implicit target creation; engine falls back to the caller's agent when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    /// Caller optionally assigns an initial title on implicit target creation; engine preserves it verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Caller optionally overrides permission bypass on implicit target creation (`ADR 0005`); engine inherits caller settings when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bypass_permissions: Option<bool>,
    /// Caller optionally overrides MCP servers on implicit target creation (`ADR 0005`); engine inherits caller settings when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<Vec<Value>>,
    /// Caller optionally overrides hook subscriptions on implicit target creation (`ADR 0008`); engine inherits caller settings when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_subscriptions: Option<Vec<HookSubscription>>,
    /// Caller supplies the prompt text to dispatch into the target session; engine executes it as a turn.
    pub prompt: String,
    /// Caller sets this flag to await target turn completion before acknowledging; engine streams the final reply when true.
    #[serde(default)]
    pub wait_for_turn: bool,
    /// Caller optionally bounds synchronous `wait_for_turn` wait time in seconds; engine enforces it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_sec: Option<u32>,
    /// Caller controls whether a busy target enqueues the prompt instead of failing; engine enforces it read-only.
    #[serde(default = "default_true")]
    pub queue_if_busy: bool,
    /// Caller hints whether the UI should focus the target session; engine ignores it and hosts act on it read-only.
    #[serde(default)]
    pub select: bool,
    /// Caller carries ancestor session IDs for cycle prevention; engine checks and forwards it read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegation_chain: Vec<String>,
    /// Caller explicitly opts into parent LLM auto-wakeup on child completion (`TD-002a`); engine defaults to `false`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub notify_parent_on_complete: bool,
    /// Caller optionally supplies a unique per-dispatch ID for First-Wins dedup across synchronous `waitForTurn` and asynchronous `orchestration.child_completed` (`PLG-44`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_id: Option<String>,
}

/// `session.create` request payload.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionCreateRequest {
    /// Client optionally targets a specific node ID; Hub routes session creation read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Host optionally pre-assigns the new session ID; engine mints a fresh ID when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Host or client optionally links the new session to a registered project ID; engine stores it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    /// Host or client sets the initial working directory for the new session; engine stores it on `SessionHeader`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    /// Client optionally selects the initial provider manifest ID; engine falls back to the default provider when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    /// Client optionally assigns an initial session title; engine preserves it verbatim and sets `custom_title`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Client optionally sets the preferred initial model ID; engine projects it onto config options.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    /// Client optionally sets the preferred initial reasoning effort; engine projects it onto config options.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thought_level: Option<String>,
    /// Client optionally sets the preferred initial ACP mode ID; engine projects it onto config options.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_id: Option<String>,
    /// Client hints whether the UI should immediately select the created session; engine ignores it.
    #[serde(default)]
    pub select: bool,
    /// Client requests creating `workspace_path` on disk if missing; engine performs it once during creation.
    #[serde(default)]
    pub create_folder_if_missing: bool,
    /// Host supplies initial MCP server definitions for this session; engine passes them to spawned providers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<Value>,
    /// Host optionally supplies the initial system prompt override; engine passes it to spawned providers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    /// Host supplies initial environment variable overrides for this session; engine injects them on spawn.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
    /// Host sets initial auto-approve permission bypass mode; engine enforces it until updated.
    #[serde(default)]
    pub bypass_permissions: bool,
    /// Host optionally pre-populates initial config options; engine falls back to cached agent descriptors when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_options: Vec<ConfigOption>,
    /// Host optionally pre-populates initial slash commands; engine falls back to cached agent descriptors when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_commands: Vec<AvailableCommand>,
    /// Host optionally sets the dual-track auto-compaction policy for this session (`ADR 0004`); engine enforces it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_policy: Option<CompactionPolicy>,
    /// Host optionally sets protocol-boundary blocking hook subscriptions (`ADR 0008`); engine dispatches hooks from them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hook_subscriptions: Vec<HookSubscription>,
    /// Caller optionally links this session as a child of a parent session (`TD-002a`); engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    /// Caller optionally specifies the parent session's owning node ID (`TD-002a`); engine uses it for completion routing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_node_id: Option<String>,
    /// Caller optionally authorizes parent LLM auto-wakeup on child turn settlement (`TD-002a`); engine defaults to `false`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub notify_parent_on_complete: bool,
}

/// `session.hydrate` stateless cold-resume hydration payload supplied by the Control Plane / Host.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionHydrateRequest {
    /// Host supplies the persisted session ID to hydrate; engine loads the cold session under it verbatim.
    pub session_id: String,
    /// Host restores the persisted project ID link when present; engine stores it verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    /// Host restores the persisted working directory path; engine loads it verbatim without advancing `updated_at`.
    #[serde(default)]
    pub workspace_path: String,
    /// Host restores the persisted provider manifest ID; engine binds the hydrated session to it verbatim.
    pub agent_id: String,
    /// Host restores the persisted session display title; engine loads it verbatim without advancing `updated_at`.
    #[serde(default)]
    pub title: String,
    /// Host restores an explicit user-assigned title; engine preserves it verbatim and blocks auto-title overwrites.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_title: Option<String>,
    /// Host restores the persisted pin flag; engine loads it verbatim without advancing `updated_at`.
    #[serde(default)]
    pub pinned: bool,
    /// Host restores persisted transcript entries; engine settles any orphaned streaming entries without advancing `updated_at`.
    #[serde(default)]
    pub entries: Vec<TranscriptEntry>,
    /// Host restores the persisted agent plan entries; engine loads them verbatim.
    #[serde(default)]
    pub plan: Vec<PlanEntry>,
    /// Host restores persisted ACP config options; engine refreshes header config labels from them.
    #[serde(default)]
    pub config_options: Vec<ConfigOption>,
    /// Host restores persisted slash commands; engine loads them verbatim.
    #[serde(default)]
    pub available_commands: Vec<AvailableCommand>,
    /// Host restores per-provider native ACP session affinities; engine uses them for cold resume.
    #[serde(default)]
    pub provider_affinities: BTreeMap<String, ProviderAffinityRecord>,
    /// Host restores the persisted mainline reset epoch; engine continues incrementing from it.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub mainline_epoch: u64,
    /// Host restores persisted side-branch metadata; engine sanitizes orphaned running branches without advancing `updated_at`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub side_branches: Vec<SideBranchRecord>,
    /// Host restores epoch-scoped side-branch ACP handles; engine uses them on branch follow-up.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub branch_handles: Vec<BranchHandleRecord>,
    /// Host restores persisted in-session subagent metadata (`PLG-24`); engine preserves it without advancing `updated_at`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subagents: Vec<SubagentRecord>,
    /// Host supplies the highest persisted delta sequence number; engine continues monotonic numbering above it.
    #[serde(default)]
    pub initial_seq: u64,
    /// Host optionally supplies a fallback conversation summary for providers lacking native session resume; engine consumes it on cold resume.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff_summary: Option<String>,
    /// Host restores configured MCP servers for the hydrated session; engine applies them on next provider spawn.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<Value>,
    /// Host restores the session system prompt override; engine applies it on next provider spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    /// Host restores environment variable overrides; engine applies them on next provider spawn.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
    /// Host restores permission bypass mode; engine enforces it read-only until updated.
    #[serde(default)]
    pub bypass_permissions: bool,
    /// Host restores pending FIFO queued prompts; engine preserves them until resumed or cleared.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queued_prompts: Vec<QueuedPromptRecord>,
    /// Host restores whether the prompt queue is paused; engine honors it until explicitly resumed.
    #[serde(default)]
    pub is_queue_paused: bool,
    /// Host restores the reason the prompt queue was paused; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_pause_reason: Option<String>,
    /// Host restores the parent session link; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    /// Host restores the parent session's owning node ID (`TD-002a`); engine uses it for completion routing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_node_id: Option<String>,
    /// Host restores the parent LLM auto-wakeup opt-in (`TD-002a`); engine defaults to `false`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub notify_parent_on_complete: bool,
    /// Host restores all provider IDs that participated in this session; engine preserves them verbatim.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub participating_agent_ids: Vec<String>,
    /// Host supplies the persisted creation timestamp; engine echoes it verbatim without mutation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    /// Host supplies the persisted last-activity timestamp; engine echoes it verbatim without mutation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    /// Host restores the dual-track auto-compaction policy (`ADR 0004`); engine recomputes `effective_compact_limit` without mutating `updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_policy: Option<CompactionPolicy>,
    /// Host restores persisted context usage telemetry; engine clears transient `compaction_in_progress`/`live_tps` flags on load.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Box<crate::hub::SessionUsage>>,
    /// Host restores opt-in blocking hook subscriptions (`ADR 0008`); engine loads them verbatim without mutating `updated_at`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hook_subscriptions: Vec<HookSubscription>,
}

/// `session.update` request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionUpdateRequest {
    /// Host or client identifies the session ID to update; engine applies metadata changes without advancing `updated_at`.
    pub session_id: String,
    /// Host or client optionally updates the session title; engine sets `title` and `custom_title` while preserving `header.updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Host or client updates the pin flag; engine stores it while preserving `header.updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned: Option<bool>,
    /// Host or client updates the working directory; engine detaches any live provider while preserving `header.updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    /// Host updates MCP server definitions; engine detaches any live provider while preserving `header.updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<Vec<Value>>,
    /// Host updates the system prompt override; engine detaches any live provider while preserving `header.updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    /// Host updates environment overrides; engine detaches any live provider while preserving `header.updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_overrides: Option<BTreeMap<String, String>>,
    /// Host updates permission bypass mode; engine stores it while preserving `header.updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bypass_permissions: Option<bool>,
    /// Host optionally supplies pending config overrides; engine preserves `header.updated_at`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub config_overrides: BTreeMap<String, String>,
    /// Host optionally supplies post-turn restore config overrides; engine preserves `header.updated_at`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub restore_config_after_turn: BTreeMap<String, String>,
    /// Host optionally flags an immediate interrupt alongside control-plane updates; engine preserves `header.updated_at`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub force_interrupt: bool,
    /// Host updates the dual-track auto-compaction policy (`ADR 0004`); engine updates `effective_compact_limit` while preserving `header.updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_policy: Option<CompactionPolicy>,
    /// Host updates protocol-boundary hook subscriptions (`ADR 0008`); engine stores them while preserving `header.updated_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_subscriptions: Option<Vec<HookSubscription>>,
}

/// `session.delete` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionIdRequest {
    /// Client identifies the target session ID to delete; engine tears down and removes it.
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
    /// Host or client identifies the target session ID to disconnect; engine stops its live provider process.
    pub session_id: String,
    /// Host sets this flag to remove the cold session from memory after disconnecting; engine preserves `updated_at` on idle disconnect.
    #[serde(default)]
    pub evict: bool,
}

/// `session.fork` request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionForkRequest {
    /// Client selects the existing session to fork from; engine reads its transcript and settings read-only.
    pub source_session_id: String,
    /// Host optionally pre-assigns the forked session ID; engine mints a fresh ID when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Client optionally overrides the provider manifest ID for the fork; engine inherits the source agent when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    /// Client optionally sets an explicit title for the fork; engine derives a forked title when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Client optionally overrides the forked session's workspace path; engine inherits the source workspace when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    /// Client optionally overrides the forked session's project ID; engine inherits the source project when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    /// Client optionally supplies a pre-built handoff summary; engine derives one from the source transcript when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff_summary: Option<String>,
    /// Host optionally overrides MCP servers for the forked session; engine inherits source MCP servers when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<Value>,
    /// Host optionally overrides the system prompt for the forked session; engine inherits the source prompt when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    /// Host optionally overrides environment variables for the forked session; engine inherits source overrides when empty.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env_overrides: BTreeMap<String, String>,
}

/// `session.switch_provider` request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSwitchProviderRequest {
    /// Client identifies the target session ID to switch providers on; engine updates that session in place.
    pub session_id: String,
    /// Client selects the destination provider ID; engine switches `header.agent_id` and records a `ProviderHandoff` entry.
    pub target_agent_id: String,
    /// Client optionally supplies the destination provider's display name for the handoff banner; engine falls back to `target_agent_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_agent_name: Option<String>,
    /// Client optionally supplies a fallback model label for the handoff banner and header; engine replaces it once live config arrives.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_model_label: Option<String>,
    /// Client optionally attaches a human note to the `ProviderHandoff` entry; engine persists it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_note: Option<String>,
    /// Host optionally updates MCP servers for the destination provider; engine applies them on spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<Vec<Value>>,
    /// Host optionally updates the system prompt for the destination provider; engine applies it on spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<Value>,
    /// Host optionally updates environment overrides for the destination provider; engine applies them on spawn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_overrides: Option<BTreeMap<String, String>>,
    /// Host optionally updates the dual-track auto-compaction policy for the target provider (`ADR 0004`); engine recomputes `effective_compact_limit`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_policy: Option<CompactionPolicy>,
}

/// `session.compact` request payload invoking unified provider compaction (`ADR 0004`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionCompactRequest {
    /// Client identifies the target session ID to compact; engine runs compaction on that session.
    pub session_id: String,
    /// Client optionally supplies focus guidance forwarded to `/compact` or native compaction RPC; engine reads it once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// Caller classifies whether compaction is manual, automatic, or idle; engine defaults to `Manual`.
    #[serde(default)]
    pub trigger: Option<CompactionTrigger>,
}

/// Closed action set for `session.goal.control` (`spec/hub-protocol-v1.schema.json`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalControlAction {
    /// Client sets or updates the autonomous session goal objective and budget.
    Set,
    /// Client pauses the currently active autonomous session goal.
    Pause,
    /// Client resumes a previously paused autonomous session goal.
    Resume,
    /// Client clears the active autonomous session goal.
    Clear,
}

impl GoalControlAction {
    /// Returns the canonical snake_case ACP/Hub wire token for this goal action.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Set => "set",
            Self::Pause => "pause",
            Self::Resume => "resume",
            Self::Clear => "clear",
        }
    }
}

/// `session.goal.control` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionGoalControlRequest {
    /// Client identifies the target session ID for goal control; engine routes the command to it.
    pub session_id: String,
    /// Client selects the closed goal control verb; engine forwards it to the provider.
    pub action: GoalControlAction,
    /// Client optionally supplies the autonomous goal objective text; engine forwards it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objective: Option<String>,
    /// Client optionally bounds the autonomous goal token budget; engine forwards it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_budget: Option<u64>,
}

/// `session.evicted` event payload emitted when the idle reaper evicts a cold session from memory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEvictedEvent {
    /// Engine identifies the session ID evicted from in-memory state; hosts treat it as read-only.
    pub session_id: String,
    /// Engine records the stable machine-readable eviction reason; hosts treat it as read-only.
    pub reason: String,
}

/// `session.entry.append` generic read-only host ledger request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEntryAppendRequest {
    /// Host identifies the target session ID to append or upsert into; engine mutates that session's transcript.
    pub session_id: String,
    /// Host supplies the transcript entry to record; engine appends or upserts it and advances `header.updated_at`.
    pub entry: TranscriptEntry,
    /// Host sets this flag to update an existing entry with the same `id` in place instead of appending a duplicate.
    #[serde(default)]
    pub upsert: bool,
}

/// `session.diffs.read` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionDiffsReadRequest {
    /// Client identifies the target session ID whose tool diffs should be read; engine inspects it read-only.
    pub session_id: String,
    /// Client optionally restricts returned diffs to one file path; engine filters read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

/// One diff item returned in `session.diffs.result`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionDiffRecord {
    /// Engine identifies the transcript `ToolCall` entry owning this diff; clients treat it as read-only.
    pub entry_id: String,
    /// Engine identifies the ACP tool call ID that produced this diff; clients treat it as read-only.
    pub tool_call_id: String,
    /// Engine reports the modified file path from the tool diff; clients treat it as read-only.
    pub path: String,
    /// Engine reports the previous file content when present; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_text: Option<String>,
    /// Engine reports the updated file content from the tool diff; clients treat it as read-only.
    pub new_text: String,
}

/// `session.diffs.result` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionDiffsResult {
    /// Engine echoes the queried session ID; clients correlate it read-only.
    pub session_id: String,
    /// Engine returns ordered active mainline file diffs for the session; clients treat them as read-only.
    pub diffs: Vec<SessionDiffRecord>,
}

/// Closed action set for `prompt.queue.control` (`spec/hub-protocol-v1.schema.json`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromptQueueControlAction {
    /// Client pauses automatic draining of queued prompts on the target session.
    Pause,
    /// Client resumes automatic draining of queued prompts on the target session.
    Resume,
    /// Client removes one queued prompt identified by `item_id`.
    Remove,
    /// Client clears all queued prompts and resets queue pause state.
    Clear,
    /// Client updates text, blocks, or workflow mode on the queued prompt identified by `item_id`.
    Update,
}

/// `prompt.queue.control` request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptQueueControlRequest {
    /// Client identifies the target session ID whose FIFO prompt queue to control; engine mutates that queue.
    pub session_id: String,
    /// Client selects the closed queue operation (`pause`, `resume`, `remove`, `clear`, `update`); engine executes it.
    pub action: PromptQueueControlAction,
    /// Client identifies the target queued item ID for `update` or `remove`; engine validates it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    /// Client optionally supplies replacement prompt text when editing a queued item; engine stores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Client optionally supplies replacement multimodal blocks when editing a queued prompt; engine stores them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocks: Option<Vec<ContentBlock>>,
    /// Client optionally updates the workflow mode label on a queued prompt; engine stores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_mode_name: Option<String>,
    /// Client optionally records a reason when pausing the prompt queue; engine echoes it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_reason: Option<String>,
}

/// `session.config.set` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionConfigSetRequest {
    /// Client optionally targets a specific node ID; Hub routes the config update read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Client identifies the target session ID whose config option to set; engine applies it without advancing `updated_at`.
    pub session_id: String,
    /// Client selects the ACP config option ID (e.g. `model`, `mode`, `thought_level`); engine applies it without advancing `updated_at`.
    pub config_id: String,
    /// Client supplies the target option value ID; engine forwards or stages it without advancing `updated_at`.
    pub value: String,
}

/// Origin classification for `session.subscribe` (`manual` vs `auto`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscribeTrigger {
    /// Explicit user-initiated subscribe or manual resync.
    Manual,
    /// Automatic reconnect, resume, node-online, or resync resubscribe.
    Auto,
}

/// `session.subscribe` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSubscribeRequest {
    /// Client optionally targets a specific node ID; Hub routes the subscription read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Client identifies the session ID to subscribe to; engine replays missed deltas or emits a full snapshot.
    pub session_id: String,
    /// Classifies explicit user-initiated subscribe (`manual`) vs automatic resubscribe (`auto`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<SubscribeTrigger>,
    /// Client optionally supplies its last applied delta sequence number; engine replays missed deltas or emits a full snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_seq: Option<u64>,
    /// Client optionally hints whether thought entries are desired; engine treats it as read-only metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub include_thoughts: Option<bool>,
}

/// `session.unsubscribe` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionUnsubscribeRequest {
    /// Client optionally targets a specific node ID; Hub routes the unsubscription read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Client identifies the session ID to unsubscribe from; engine stops forwarding its deltas to that caller.
    pub session_id: String,
}

/// `session.snapshot` payload emitted when a client subscribes to a session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSnapshotEvent {
    /// Engine snapshots the authoritative session header at `seq`; clients treat it as read-only.
    pub header: SessionHeader,
    /// Engine stamps the exact delta sequence watermark represented by this snapshot; clients apply only deltas with higher `seq`.
    pub seq: u64,
    /// Engine snapshots the ordered transcript entries up to `seq`; clients apply subsequent deltas on top read-only.
    #[serde(default)]
    pub entries: Vec<TranscriptEntry>,
    /// Engine snapshots the current agent plan entries; clients treat them as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub plan: Vec<PlanEntry>,
    /// Engine snapshots current context window and throughput telemetry; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<SessionUsage>,
    /// Engine snapshots the active autonomous goal when present; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<GoalSnapshot>,
    /// Engine snapshots live ACP config options for this session; clients treat them as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_options: Vec<ConfigOption>,
    /// Engine snapshots available slash commands for this session; clients treat them as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_commands: Vec<AvailableCommand>,
    /// Engine snapshots currently unresolved approval requests for this session; clients render them read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_approvals: Vec<ApprovalRequestedEvent>,
    /// Engine exposes the active upstream ACP session ID when connected; host persists it for cold resume and clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_session_id: Option<String>,
    /// Engine exposes per-provider native ACP session affinities; host persists them verbatim for cold hydration.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub provider_affinities: BTreeMap<String, ProviderAffinityRecord>,
    /// Engine snapshots the current mainline reset epoch; clients and host treat it as read-only.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub mainline_epoch: u64,
    /// Engine snapshots all side-branch metadata records; clients treat them as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub side_branches: Vec<SideBranchRecord>,
    /// Engine snapshots epoch-scoped side-branch ACP handles; host persists them verbatim for cold hydration.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub branch_handles: Vec<BranchHandleRecord>,
    /// Engine snapshots the FIFO queued prompts awaiting execution; clients mutate them only via `prompt.queue.control`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queued_prompts: Vec<QueuedPromptRecord>,
    /// Engine reports whether FIFO queue draining is paused; clients treat it as read-only.
    #[serde(default)]
    pub is_queue_paused: bool,
    /// Engine reports why FIFO queue draining is paused when applicable; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_pause_reason: Option<String>,
    /// Engine reports whether permission bypass mode is active for this session; clients treat it as read-only.
    #[serde(default)]
    pub bypass_permissions: bool,
    /// Engine reports the active mid-turn steering lifecycle phase; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "SteerPhase::is_idle")]
    pub steer_phase: SteerPhase,
    /// Engine snapshots buffered mid-turn steer prompts awaiting delivery; clients treat them as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steer_buffer: Vec<QueuedPromptRecord>,
    /// Engine snapshots detached background tasks tracked outside foreground turns; clients treat them as read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub background_tasks: Vec<BackgroundTaskRecord>,
    /// Engine snapshots tracked in-session subagent records (`PLG-24`); clients group entries by `subagentId` read-only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subagents: Vec<SubagentRecord>,
}

/// `prompt.cancel` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptCancelRequest {
    /// Client optionally targets a specific node ID; Hub routes the cancel request read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Client identifies the session ID whose active turn should be cancelled; engine sends ACP `session/cancel`.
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
    /// Client optionally targets a specific node ID; Hub routes the cancel request read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Client identifies the parent session ID owning the background task; engine locates that session read-only.
    pub session_id: String,
    /// Client identifies the detached background task ID to stop; engine cancels only that task.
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
    /// Child session turn finished normally without error or cancellation.
    Completed,
    /// Child session turn terminated with a runtime or provider error.
    Failed,
    /// Child session turn was explicitly cancelled before completion.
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
    /// Engine optionally stamps the child session display title for cross-node attribution; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_title: Option<String>,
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
    /// Optional per-dispatch ID echoed from `send_to_session` / `prompt.send` for caller-host First-Wins dedup (`PLG-44`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_id: Option<String>,
    /// Monotonic 1-based mainline turn count of the child session when this turn settled, used by caller hosts for stale-wakeup watermark filtering (`PLG-44`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_turn_index: Option<u32>,
    /// Child session's `mainline_epoch` when this turn settled, paired lexicographically with `child_turn_index` so mainline resets do not suppress post-reset wakeups (`PLG-44`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_mainline_epoch: Option<u64>,
}

/// Action kind for host-local `orchestration.wakeup.control` synchronization (`PLG-44`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrchestrationWakeupControlAction {
    /// Registers an outbound cross-session `dispatchId` before sending (`wait_for_turn=true` enters `SyncWaiting`, `false` enters `AsyncHandover`).
    Register,
    /// Settles a synchronous `wait_for_turn` dispatch: consumes `dispatchId` when `completed=true`, or hands over to async delivery (flushing any parked event) when `completed=false`.
    CompleteSync,
    /// Advances a parent session's monotonic observed child-turn watermark after `read_session` or synchronous reply inspection.
    Observe,
}

/// Host-local control request synchronizing caller-side First-Wins `dispatchId` and child-turn watermark state (`PLG-44`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrchestrationWakeupControlRequest {
    /// Operation to apply to the parent session's wakeup gate.
    pub action: OrchestrationWakeupControlAction,
    /// Parent session ID owning the wakeup dedup gate.
    pub parent_session_id: String,
    /// Unique dispatch identifier for `register` / `complete_sync`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_id: Option<String>,
    /// Whether `register` should hold incoming `child_completed` in `SyncWaiting` until `complete_sync`.
    #[serde(default)]
    pub wait_for_turn: bool,
    /// Whether `complete_sync` delivered a completed synchronous result (`true` -> consume & suppress async; `false` -> transition to `AsyncHandover`).
    #[serde(default)]
    pub completed: bool,
    /// Originating node ID of the child session (empty/omitted defaults to this engine's `node_id`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_node_id: Option<String>,
    /// Child session ID whose turn watermark is being updated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_session_id: Option<String>,
    /// Monotonic completed mainline turn index observed by the parent session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_turn_index: Option<u32>,
    /// Child session `mainline_epoch` paired with `observed_turn_index` (defaults to `0` when omitted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_mainline_epoch: Option<u64>,
}

/// Transcript scope filter for `session.search` (ADR 0007 §5.2).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionSearchScope {
    /// Searches only active mainline transcript entries outside side branches.
    #[default]
    Mainline,
    /// Searches only transcript entries belonging to side branches.
    Branch,
    /// Searches all active transcript entries across both mainline and side branches.
    AllActive,
}

/// `session.search` FTS5 query request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSearchRequest {
    /// Client supplies the case-insensitive search substring or query; engine executes it read-only.
    pub query: String,
    /// Client optionally includes entries detached by prior mainline resets; engine defaults to `false`.
    #[serde(default)]
    pub include_detached: bool,
    /// Client restricts search to `mainline`, `branch`, or `all_active`; engine filters read-only.
    #[serde(default)]
    pub scope: SessionSearchScope,
    /// Client optionally scopes branch search to one side-branch ID; engine filters read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
    /// Client bounds the maximum number of returned search hits; engine defaults to 25.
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
    /// Engine identifies the session containing this search hit; clients navigate to it read-only.
    pub session_id: String,
    /// Engine identifies the matching transcript entry ID; clients navigate to it read-only.
    pub entry_id: String,
    /// Engine extracts a bounded matching text excerpt; clients display it read-only.
    pub snippet: String,
}

/// `session.search.result` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSearchResult {
    /// Engine echoes the executed search query string; clients correlate it read-only.
    pub query: String,
    /// Engine returns bounded matching transcript hits; clients render them read-only.
    pub hits: Vec<SessionSearchHit>,
}
