//! Pure in-memory session, semantic, and side-branch state machine (`ADR 0003 §1`).
//!
//! Verified 1:1 against golden conformance fixtures:
//! - `spec/fixtures/agy_session.ndjson` -> `agy_session.expected.json`
//! - `spec/fixtures/extensions_stream.ndjson` -> `extensions_stream.expected.json`
//!
//! - **Upstream callers:** `crate::engine` (`runtime`) handlers mutating `ManagedSession.state`.
//! - **Downstream callees:** `crate::hub` (`protocol`), `crate::providers::acp::wire`, `crate::config`.

mod acp_updates;
mod branch_landing;
mod branch_lifecycle;
mod mainline_reset;
pub mod semantic;
mod session;
pub mod telemetry;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::acp::{
    AvailableCommand, ConfigOption, GoalSnapshot, PlanEntry, StopReason, ToolCallContent,
};
use crate::hub::{
    BranchHandleRecord, HostTurnMeta, SessionHeader, SessionUsage, SideBranchRecord,
    SubagentRecord, TranscriptEntry,
};

pub use self::branch_landing::{
    resolve_direct_insert_max_chars, BranchLandBatchItemOutcome, BranchLandBatchOutcome,
    BranchLandError, BranchLandOutcome, BranchSummarizationStats,
    DEFAULT_BRANCH_DIRECT_INSERT_MAX_CHARS, DEFAULT_BRANCH_INLINE_MAX_CHARS,
};
pub use self::branch_lifecycle::{BranchPeekData, BranchPruneOutcome};
pub use self::mainline_reset::{
    MainlineResetError, MainlineResetOutcome, MainlineResetUndoSnapshot, MainlineUndoOutcome,
    UnlandedBranchSnapshot,
};
pub(crate) use self::session::{
    derive_prompt_fallback_title, is_placeholder_title, is_polluted_handoff_title,
};

/// Canonical normalized in-memory state of a single Polyglot session (`ADR 0003`, `ADR 0007`).
///
/// Pure data container with zero I/O or locks; mutated exclusively via deterministic methods that
/// return `Vec<TranscriptDeltaOp>` patches for downstream clients and host persistence stores.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionState {
    /// Summary metadata advertised in `node.inventory` and session headers.
    pub header: SessionHeader,
    /// Active upstream ACP `sessionId` bound to the canonical mainline handle, if connected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_session_id: Option<String>,
    /// Unified append-only transcript ledger holding mainline entries, branch entries, and detached tombstones.
    #[serde(default)]
    pub entries: Vec<TranscriptEntry>,
    /// Monotonic epoch incremented on mainline reset/undo or destructive re-land (`ADR 0007`).
    #[serde(default)]
    pub mainline_epoch: u64,
    /// Side-branch registry tracking active, landed, and detached exploration branches.
    #[serde(default)]
    pub side_branches: Vec<SideBranchRecord>,
    /// Upstream ACP session handles recorded per side branch for resume and terminal disposal.
    #[serde(default)]
    pub branch_handles: Vec<BranchHandleRecord>,
    /// Tracked in-session subagents observed via standard ACP `subagent_update` or provider adapters (`PLG-24`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subagents: Vec<SubagentRecord>,
    /// Active canonical mainline task plan (side branches never mutate this).
    #[serde(default)]
    pub plan: Vec<PlanEntry>,
    /// Cumulative token/cost usage metrics observed on this session.
    #[serde(default)]
    pub usage: SessionUsage,
    /// Active autonomous goal snapshot, when the provider advertises goal control.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<GoalSnapshot>,
    /// Negotiated ACP configuration options (model, thought level, mode, speed).
    #[serde(default)]
    pub config_options: Vec<ConfigOption>,
    /// Slash commands advertised by the active provider session.
    #[serde(default)]
    pub available_commands: Vec<AvailableCommand>,
    /// Monotonic outbound `session.delta` sequence counter.
    #[serde(default)]
    pub seq: u64,
    /// Diagnostic list of unrecognized ACP `sessionUpdate` discriminators ignored safely.
    #[serde(default)]
    pub unknown_updates_ignored: Vec<String>,
    /// Ordered history of ACP turn stop reasons observed on this session.
    #[serde(default)]
    pub turn_stop_reasons: Vec<StopReason>,
    /// Retained single-level undo snapshot for lossless `session.mainline.undo_reset`.
    #[serde(skip)]
    pub last_reset_undo: Option<MainlineResetUndoSnapshot>,
    /// Transient assistant entry ID finalized by an early `TurnCompleted` update so the
    /// subsequent `apply_turn_result_with_background` still stamps `turn_duration_ms` /
    /// `result.usage` even when an async `ChildCompletion` was appended after the assistant.
    #[serde(skip)]
    pub(super) last_turn_completed_assistant_id: Option<String>,
    /// Internal monotonic suffix counter used by `next_entry_id`.
    #[serde(skip)]
    pub(super) entry_counter: u64,
    /// Subagent IDs whose lifecycle is driven explicitly by upstream `subagent_update` or
    /// `subagent_spawned`/`subagent_finished` notifications (vs. provider-inferred flat streams).
    #[serde(skip)]
    pub(super) explicit_subagent_ids: BTreeSet<String>,
    /// Transient resolved [`HostTurnMeta`] for the active foreground turn (`ADR 0019`),
    /// stamped onto every entry emitted during that turn and used to guard `header.updated_at`
    /// and placeholder auto-titling until turn settlement or teardown.
    #[serde(skip)]
    pub(super) active_turn_meta: Option<HostTurnMeta>,
}

/// Returns the canonical entry ID for any [`TranscriptEntry`] variant.
pub fn entry_id_of(entry: &TranscriptEntry) -> &str {
    match entry {
        TranscriptEntry::UserPrompt { id, .. }
        | TranscriptEntry::LocalShell { id, .. }
        | TranscriptEntry::ProviderHandoff { id, .. }
        | TranscriptEntry::Thought { id, .. }
        | TranscriptEntry::AssistantMessage { id, .. }
        | TranscriptEntry::ToolCall { id, .. }
        | TranscriptEntry::Compaction { id, .. }
        | TranscriptEntry::ChildCompletion { id, .. } => id,
    }
}

/// Returns `true` if `entry` has been soft-detached by a mainline reset, branch prune, or switch-adopted land.
pub fn entry_is_detached(entry: &TranscriptEntry) -> bool {
    match entry {
        TranscriptEntry::UserPrompt { detached, .. }
        | TranscriptEntry::LocalShell { detached, .. }
        | TranscriptEntry::ProviderHandoff { detached, .. }
        | TranscriptEntry::Thought { detached, .. }
        | TranscriptEntry::AssistantMessage { detached, .. }
        | TranscriptEntry::ToolCall { detached, .. }
        | TranscriptEntry::Compaction { detached, .. }
        | TranscriptEntry::ChildCompletion { detached, .. } => *detached,
    }
}

/// Returns the owning side-branch ID if `entry` belongs to a side branch (`None` for canonical mainline).
pub fn entry_branch_id(entry: &TranscriptEntry) -> Option<&str> {
    match entry {
        TranscriptEntry::UserPrompt { branch_id, .. }
        | TranscriptEntry::LocalShell { branch_id, .. }
        | TranscriptEntry::ProviderHandoff { branch_id, .. }
        | TranscriptEntry::Thought { branch_id, .. }
        | TranscriptEntry::AssistantMessage { branch_id, .. }
        | TranscriptEntry::ToolCall { branch_id, .. }
        | TranscriptEntry::Compaction { branch_id, .. }
        | TranscriptEntry::ChildCompletion { branch_id, .. } => branch_id.as_deref(),
    }
}

/// Returns the owning in-session subagent ID if `entry` belongs to a subagent (`PLG-24`).
pub fn entry_subagent_id(entry: &TranscriptEntry) -> Option<&str> {
    match entry {
        TranscriptEntry::Thought { subagent_id, .. }
        | TranscriptEntry::AssistantMessage { subagent_id, .. }
        | TranscriptEntry::ToolCall { subagent_id, .. } => subagent_id.as_deref(),
        _ => None,
    }
}

/// Returns the attached [`HostTurnMeta`] if `entry` belongs to a tagged turn (`ADR 0019`).
pub fn entry_turn_meta(entry: &TranscriptEntry) -> Option<&HostTurnMeta> {
    match entry {
        TranscriptEntry::UserPrompt { turn_meta, .. }
        | TranscriptEntry::Thought { turn_meta, .. }
        | TranscriptEntry::AssistantMessage { turn_meta, .. }
        | TranscriptEntry::ToolCall { turn_meta, .. } => turn_meta.as_ref(),
        _ => None,
    }
}

/// Flips the `detached` tombstone and `detached_at_epoch` stamp on any [`TranscriptEntry`] variant.
pub fn set_entry_detached(entry: &mut TranscriptEntry, is_detached: bool, at_epoch: Option<u64>) {
    match entry {
        TranscriptEntry::UserPrompt {
            detached,
            detached_at_epoch,
            ..
        }
        | TranscriptEntry::LocalShell {
            detached,
            detached_at_epoch,
            ..
        }
        | TranscriptEntry::ProviderHandoff {
            detached,
            detached_at_epoch,
            ..
        }
        | TranscriptEntry::Thought {
            detached,
            detached_at_epoch,
            ..
        }
        | TranscriptEntry::AssistantMessage {
            detached,
            detached_at_epoch,
            ..
        }
        | TranscriptEntry::ToolCall {
            detached,
            detached_at_epoch,
            ..
        }
        | TranscriptEntry::Compaction {
            detached,
            detached_at_epoch,
            ..
        }
        | TranscriptEntry::ChildCompletion {
            detached,
            detached_at_epoch,
            ..
        } => {
            *detached = is_detached;
            *detached_at_epoch = at_epoch;
        }
    }
}

/// Extracts plain searchable text from a [`TranscriptEntry`] for in-memory session search.
pub fn entry_searchable_text(entry: &TranscriptEntry) -> String {
    match entry {
        TranscriptEntry::UserPrompt { text, .. }
        | TranscriptEntry::Thought { text, .. }
        | TranscriptEntry::AssistantMessage { text, .. } => text.clone(),
        TranscriptEntry::LocalShell {
            command,
            stdout,
            stderr,
            ..
        } => format!("{command}\n{stdout}\n{stderr}"),
        TranscriptEntry::ProviderHandoff {
            to_agent_name,
            summary_note,
            ..
        } => format!("{to_agent_name} {}", summary_note.as_deref().unwrap_or("")),
        TranscriptEntry::Compaction { summary, error, .. } => format!(
            "{} {}",
            summary.as_deref().unwrap_or(""),
            error.as_deref().unwrap_or("")
        ),
        TranscriptEntry::ChildCompletion {
            child_session_id,
            child_title,
            source_node_id,
            summary,
            error,
            ..
        } => [
            child_title.as_deref(),
            Some(child_session_id.as_str()),
            Some(source_node_id.as_str()),
            summary.as_deref(),
            error.as_deref(),
        ]
        .into_iter()
        .flatten()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" "),
        TranscriptEntry::ToolCall { title, content, .. } => {
            let mut out = title.clone();
            for item in content {
                match item {
                    ToolCallContent::Content { content } => {
                        if let crate::acp::ContentBlock::Text { text } = content {
                            out.push('\n');
                            out.push_str(text);
                        }
                    }
                    ToolCallContent::Diff { path, new_text, .. } => {
                        out.push('\n');
                        out.push_str(path);
                        out.push('\n');
                        out.push_str(new_text);
                    }
                    ToolCallContent::Terminal {
                        command, output, ..
                    } => {
                        if let Some(c) = command {
                            out.push('\n');
                            out.push_str(c);
                        }
                        if let Some(o) = output {
                            out.push('\n');
                            out.push_str(o);
                        }
                    }
                    ToolCallContent::Session { .. } => {}
                }
            }
            out
        }
    }
}
