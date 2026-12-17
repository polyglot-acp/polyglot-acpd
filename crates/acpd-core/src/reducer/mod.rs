//! Deterministic ACP -> Normalized Session State & `TranscriptDeltaOp` reducer.
//!
//! Verified 1:1 against both golden conformance fixtures:
//! - `spec/fixtures/agy_session.ndjson` -> `agy_session.expected.json`
//! - `spec/fixtures/extensions_stream.ndjson` -> `extensions_stream.expected.json`

mod acp_updates;
mod branch;
#[cfg(test)]
mod tests;

use serde::{Deserialize, Serialize};

use crate::acp::{
    AvailableCommand, ConfigOption, GoalSnapshot, PlanEntry, StopReason, ToolCallContent,
};
use crate::hub::{
    AgentActivityState, BranchHandleRecord, PromptAttachmentSummary, SessionDiffRecord,
    SessionHeader, SessionStatus, SessionUsage, SideBranchRecord, TranscriptDeltaOp,
    TranscriptEntry,
};

pub use self::branch::{
    resolve_direct_insert_max_chars, BranchLandBatchItemOutcome, BranchLandBatchOutcome,
    BranchLandError, BranchLandOutcome, BranchPeekData, BranchPruneOutcome,
    BranchSummarizationStats, MainlineResetError, MainlineResetOutcome, MainlineResetUndoSnapshot,
    MainlineUndoOutcome, UnlandedBranchSnapshot, DEFAULT_BRANCH_DIRECT_INSERT_MAX_CHARS,
    DEFAULT_BRANCH_INLINE_MAX_CHARS,
};

/// Normalized in-memory state of a single Polyglot session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionState {
    pub header: SessionHeader,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_session_id: Option<String>,
    #[serde(default)]
    pub entries: Vec<TranscriptEntry>,
    #[serde(default)]
    pub mainline_epoch: u64,
    #[serde(default)]
    pub side_branches: Vec<SideBranchRecord>,
    #[serde(default)]
    pub branch_handles: Vec<BranchHandleRecord>,
    #[serde(default)]
    pub plan: Vec<PlanEntry>,
    #[serde(default)]
    pub usage: SessionUsage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<GoalSnapshot>,
    #[serde(default)]
    pub config_options: Vec<ConfigOption>,
    #[serde(default)]
    pub available_commands: Vec<AvailableCommand>,
    #[serde(default)]
    pub seq: u64,
    #[serde(default)]
    pub unknown_updates_ignored: Vec<String>,
    #[serde(default)]
    pub turn_stop_reasons: Vec<StopReason>,
    #[serde(skip)]
    pub last_reset_undo: Option<MainlineResetUndoSnapshot>,
    #[serde(skip)]
    entry_counter: u64,
}

impl SessionState {
    /// Creates a new idle session state.
    pub fn new(
        id: impl Into<String>,
        node_id: Option<String>,
        project_id: Option<String>,
        workspace_path: impl Into<String>,
        agent_id: impl Into<String>,
        title: impl Into<String>,
        now: &str,
    ) -> Self {
        let workspace_path = workspace_path.into();
        let agent_id = agent_id.into();
        let header = SessionHeader {
            id: id.into(),
            node_id,
            title: title.into(),
            custom_title: None,
            project_id,
            has_workspace: !workspace_path.trim().is_empty(),
            workspace_path,
            worktree_branch: None,
            agent_id: agent_id.clone(),
            pinned: false,
            status: SessionStatus::Idle,
            activity_state: AgentActivityState::Idle,
            is_active: false,
            is_connected: false,
            is_cold_restored: false,
            entry_count: 0,
            queued_prompt_count: 0,
            has_pending_permission: false,
            has_pending_question: false,
            active_tier_label: None,
            participating_agent_ids: vec![agent_id],
            parent_session_id: None,
            current_model_id: None,
            current_model_label: None,
            current_mode_id: None,
            current_thought_level_label: None,
            mainline_epoch: 0,
            active_branch_count: 0,
            created_at: Some(now.to_string()),
            updated_at: Some(now.to_string()),
        };

        Self {
            header,
            acp_session_id: None,
            entries: Vec::new(),
            mainline_epoch: 0,
            side_branches: Vec::new(),
            branch_handles: Vec::new(),
            plan: Vec::new(),
            usage: SessionUsage::default(),
            goal: None,
            config_options: Vec::new(),
            available_commands: Vec::new(),
            seq: 0,
            unknown_updates_ignored: Vec::new(),
            turn_stop_reasons: Vec::new(),
            last_reset_undo: None,
            entry_counter: 0,
        }
    }

    pub fn next_entry_id(&mut self, prefix: &str) -> String {
        self.entry_counter += 1;
        format!("{prefix}_{}", self.entry_counter)
    }

    pub fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    /// Appends a user prompt and transitions the session to `Running` / `Thinking`.
    pub fn apply_user_prompt(
        &mut self,
        text: impl Into<String>,
        now: &str,
        is_steered: bool,
        source_session_id: Option<String>,
        source_session_title: Option<String>,
        delegation_depth: Option<u32>,
    ) -> Vec<TranscriptDeltaOp> {
        self.apply_user_prompt_rich(
            text,
            now,
            is_steered,
            Vec::new(),
            None,
            None,
            source_session_id,
            source_session_title,
            delegation_depth,
            None,
        )
    }

    /// Appends a rich user prompt (including attachment summaries, skill badge, and device attribution).
    #[allow(clippy::too_many_arguments)]
    pub fn apply_user_prompt_rich(
        &mut self,
        text: impl Into<String>,
        now: &str,
        is_steered: bool,
        attachments: Vec<PromptAttachmentSummary>,
        invoked_skill_label: Option<String>,
        compat_notice: Option<String>,
        source_session_id: Option<String>,
        source_session_title: Option<String>,
        delegation_depth: Option<u32>,
        sender_device_name: Option<String>,
    ) -> Vec<TranscriptDeltaOp> {
        let mut ops = self.finalize_streaming_tail(now);
        let prompt_text: String = text.into();
        let id = self.next_entry_id("user");
        let entry = TranscriptEntry::UserPrompt {
            id,
            timestamp: now.to_string(),
            text: prompt_text.clone(),
            attachments,
            invoked_skill_label,
            compat_notice,
            is_steered,
            source_session_id,
            source_session_title,
            delegation_depth,
            sender_device_name,
            branch_id: None,
            detached: false,
            detached_at_epoch: None,
        };
        self.entries.push(entry.clone());
        self.refresh_branch_header_fields();
        self.header.status = SessionStatus::Running;
        self.header.activity_state = AgentActivityState::Thinking;
        self.header.updated_at = Some(now.to_string());

        ops.push(TranscriptDeltaOp::EntryAppend { entry });
        if self.header.custom_title.is_none() && is_placeholder_title(&self.header.title) {
            if let Some(fallback) = derive_prompt_fallback_title(&prompt_text) {
                self.header.title = fallback.clone();
                ops.push(TranscriptDeltaOp::TitleUpdate { title: fallback });
            }
        }
        ops.push(TranscriptDeltaOp::StatusUpdate {
            status: self.header.status,
            activity_state: self.header.activity_state,
            detail: None,
            last_stop_reason: None,
        });
        ops
    }

    /// Appends or upserts an external host-ledger entry (e.g. `LocalShell`, `ProviderHandoff`).
    pub fn append_or_upsert_entry(
        &mut self,
        entry: TranscriptEntry,
        upsert: bool,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        self.header.updated_at = Some(now.to_string());
        if upsert {
            let incoming_id = entry_id_of(&entry).to_string();
            if let Some(existing) = self
                .entries
                .iter_mut()
                .find(|e| entry_id_of(e) == incoming_id)
            {
                *existing = entry.clone();
                return vec![TranscriptDeltaOp::EntryUpdate {
                    entry_id: incoming_id,
                    entry,
                }];
            }
        }
        self.entries.push(entry.clone());
        self.refresh_branch_header_fields();
        vec![TranscriptDeltaOp::EntryAppend { entry }]
    }

    /// Collects all file diffs recorded in active mainline tool calls within this session.
    pub fn collect_diffs(&self, path_filter: Option<&str>) -> Vec<SessionDiffRecord> {
        let mut out = Vec::new();
        for entry in &self.entries {
            if entry_is_detached(entry) || entry_branch_id(entry).is_some() {
                continue;
            }
            if let TranscriptEntry::ToolCall {
                id,
                tool_call_id,
                content,
                ..
            } = entry
            {
                for item in content {
                    if let ToolCallContent::Diff {
                        path,
                        old_text,
                        new_text,
                    } = item
                    {
                        if let Some(filter) = path_filter {
                            if path != filter {
                                continue;
                            }
                        }
                        out.push(SessionDiffRecord {
                            entry_id: id.clone(),
                            tool_call_id: tool_call_id.clone(),
                            path: path.clone(),
                            old_text: old_text.clone(),
                            new_text: new_text.clone(),
                        });
                    }
                }
            }
        }
        out
    }

    /// Synchronizes internal entry ID counter after hydrating historical entries from external storage.
    pub fn sync_entry_counter_from_hydrated(&mut self) {
        self.entry_counter = self.entries.len() as u64;
        self.refresh_branch_header_fields();
    }
}

pub(crate) fn is_placeholder_title(title: &str) -> bool {
    let trimmed = title.trim();
    if trimmed.is_empty() {
        return true;
    }
    let lower = trimmed.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "new session"
            | "new desktop session"
            | "new conversation"
            | "untitled"
            | "untitled session"
            | "session"
            | "新建会话"
    )
}

pub(crate) fn derive_prompt_fallback_title(text: &str) -> Option<String> {
    let first_line = text.lines().map(str::trim).find(|line| !line.is_empty())?;
    if is_polluted_handoff_title(first_line) || is_placeholder_title(first_line) {
        return None;
    }
    let mut chars = first_line.chars();
    let prefix: String = chars.by_ref().take(72).collect();
    if chars.next().is_some() {
        Some(format!("{prefix}…"))
    } else {
        Some(prefix)
    }
}

fn is_polluted_handoff_title(title: &str) -> bool {
    let lower = title.to_ascii_lowercase();
    lower.contains("<polyglot_")
        || lower.contains("previous conversation summary")
        || lower.contains("updates since your last turn")
}

/// Returns the canonical entry ID for any [`TranscriptEntry`] variant.
pub fn entry_id_of(entry: &TranscriptEntry) -> &str {
    match entry {
        TranscriptEntry::UserPrompt { id, .. }
        | TranscriptEntry::LocalShell { id, .. }
        | TranscriptEntry::ProviderHandoff { id, .. }
        | TranscriptEntry::Thought { id, .. }
        | TranscriptEntry::AssistantMessage { id, .. }
        | TranscriptEntry::ToolCall { id, .. } => id,
    }
}

pub fn entry_is_detached(entry: &TranscriptEntry) -> bool {
    match entry {
        TranscriptEntry::UserPrompt { detached, .. }
        | TranscriptEntry::LocalShell { detached, .. }
        | TranscriptEntry::ProviderHandoff { detached, .. }
        | TranscriptEntry::Thought { detached, .. }
        | TranscriptEntry::AssistantMessage { detached, .. }
        | TranscriptEntry::ToolCall { detached, .. } => *detached,
    }
}

pub fn entry_branch_id(entry: &TranscriptEntry) -> Option<&str> {
    match entry {
        TranscriptEntry::UserPrompt { branch_id, .. }
        | TranscriptEntry::LocalShell { branch_id, .. }
        | TranscriptEntry::ProviderHandoff { branch_id, .. }
        | TranscriptEntry::Thought { branch_id, .. }
        | TranscriptEntry::AssistantMessage { branch_id, .. }
        | TranscriptEntry::ToolCall { branch_id, .. } => branch_id.as_deref(),
    }
}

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
                }
            }
            out
        }
    }
}
