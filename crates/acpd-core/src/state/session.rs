//! Core [`SessionState`] lifecycle, mainline prompt appending, diff collection, and title
//! derivation (`ADR 0003 §1`).
//!
//! Pure synchronous state transitions operating solely on [`SessionState`]; zero I/O or async.
//!
//! - **Upstream callers:** `crate::engine::{session,prompt,branch}` (`runtime`), `crate::state::tests`.
//! - **Downstream callees:** `crate::hub` wire types and `crate::state` entry helpers.

use std::collections::BTreeSet;

use crate::acp::ToolCallContent;
use crate::hub::{
    sanitize_entry_raw_input, AgentActivityState, ChildCompletionStatus, HostTurnMeta,
    PromptAttachmentSummary, SessionDiffRecord, SessionHeader, SessionStatus, SessionUsage,
    SubagentRecord, SubagentStatus, TranscriptDeltaOp, TranscriptEntry,
};

use super::{entry_branch_id, entry_id_of, entry_is_detached, entry_subagent_id, SessionState};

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
            subagents: Vec::new(),
            plan: Vec::new(),
            usage: SessionUsage::default(),
            goal: None,
            config_options: Vec::new(),
            available_commands: Vec::new(),
            seq: 0,
            unknown_updates_ignored: Vec::new(),
            turn_stop_reasons: Vec::new(),
            last_reset_undo: None,
            last_turn_completed_assistant_id: None,
            entry_counter: 0,
            explicit_subagent_ids: BTreeSet::new(),
            active_turn_meta: None,
        }
    }

    /// Returns the resolved [`HostTurnMeta`] of the currently executing foreground turn, if any.
    pub fn active_turn_meta(&self) -> Option<&HostTurnMeta> {
        self.active_turn_meta.as_ref()
    }

    /// Returns `true` when the currently active turn is a host-maintenance turn (`ADR 0019`).
    pub fn is_host_maintenance_turn_active(&self) -> bool {
        self.active_turn_meta
            .as_ref()
            .is_some_and(HostTurnMeta::is_host)
    }

    /// Returns `true` when the active turn is allowed to advance `header.updated_at` (`ADR 0019`).
    pub fn should_touch_activity_timestamp(&self) -> bool {
        self.active_turn_meta
            .as_ref()
            .map_or(true, HostTurnMeta::should_touch_activity_timestamp)
    }

    /// Advances `header.updated_at` only if the active turn permits touching the activity timestamp.
    pub fn touch_updated_at_if_allowed(&mut self, now: &str) {
        if self.should_touch_activity_timestamp() {
            self.header.updated_at = Some(now.to_string());
        }
    }

    /// Sets transient host-turn metadata atomically when reserving a turn (before Step 0 hooks)
    /// so early cancel/disconnect/abort paths honor timestamp and title isolation uniformly.
    pub fn set_active_turn_meta(&mut self, turn_meta: Option<HostTurnMeta>) {
        self.active_turn_meta = turn_meta;
    }

    /// Clears transient host-turn metadata once a turn settles, errors, or tears down.
    pub fn clear_active_turn_meta(&mut self) {
        self.active_turn_meta = None;
    }

    /// Allocates the next monotonic entry ID scoped to this session.
    pub fn next_entry_id(&mut self, prefix: &str) -> String {
        self.entry_counter += 1;
        format!("{prefix}_{}", self.entry_counter)
    }

    /// Advances and returns the next monotonic delta sequence number.
    pub fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    /// Clears the transient assistant ID remembered from an early `TurnCompleted` update
    /// when starting a suppressed-user-entry turn or settling a turn error on a live peer.
    pub fn clear_turn_completed_assistant_id(&mut self) {
        self.last_turn_completed_assistant_id = None;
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
        self.apply_user_prompt_with_turn_meta(
            text,
            now,
            is_steered,
            attachments,
            invoked_skill_label,
            compat_notice,
            source_session_id,
            source_session_title,
            delegation_depth,
            sender_device_name,
            None,
        )
    }

    /// Appends a rich user or host-maintenance prompt (`ADR 0019`), resolving `turn_meta`
    /// defaults (`hostTurnId = entry.id` when omitted), guarding `header.updated_at`, and
    /// suppressing auto-title derivation on host maintenance turns.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_user_prompt_with_turn_meta(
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
        turn_meta: Option<HostTurnMeta>,
    ) -> Vec<TranscriptDeltaOp> {
        let mut ops = self.finalize_streaming_tail(now);
        self.last_turn_completed_assistant_id = None;
        let prompt_text: String = text.into();
        let id = self.next_entry_id("user");
        let resolved_turn_meta = turn_meta.map(|meta| meta.with_resolved_defaults(&id));
        self.active_turn_meta = resolved_turn_meta.clone();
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
            turn_meta: resolved_turn_meta,
        };
        self.entries.push(entry.clone());
        self.refresh_branch_header_fields();
        self.header.status = SessionStatus::Running;
        self.header.activity_state = AgentActivityState::Thinking;
        self.touch_updated_at_if_allowed(now);

        ops.push(TranscriptDeltaOp::EntryAppend { entry });
        if !self.is_host_maintenance_turn_active()
            && self.header.custom_title.is_none()
            && is_placeholder_title(&self.header.title)
        {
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
        mut entry: TranscriptEntry,
        upsert: bool,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        sanitize_entry_raw_input(&mut entry);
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

    /// Appends a structured [`TranscriptEntry::ChildCompletion`] onto active canonical mainline,
    /// advances `header.updated_at` and `header.entry_count`, and emits `EntryAppend` (`TD-002a`).
    #[allow(clippy::too_many_arguments)]
    pub fn append_child_completion(
        &mut self,
        child_session_id: String,
        child_title: Option<String>,
        source_node_id: String,
        status: ChildCompletionStatus,
        summary: Option<String>,
        error: Option<String>,
        entry_timestamp: &str,
        updated_at: &str,
    ) -> Vec<TranscriptDeltaOp> {
        let id = self.next_entry_id("child_completion");
        let entry = TranscriptEntry::ChildCompletion {
            id,
            timestamp: entry_timestamp.to_string(),
            child_session_id,
            child_title,
            source_node_id,
            status,
            summary,
            error,
            branch_id: None,
            detached: false,
            detached_at_epoch: None,
        };
        self.entries.push(entry.clone());
        self.header.updated_at = Some(updated_at.to_string());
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

    /// Synchronizes internal entry ID counter and subagent attribution summaries after hydrating
    /// historical entries from external storage.
    pub fn sync_entry_counter_from_hydrated(&mut self) {
        for entry in &mut self.entries {
            sanitize_entry_raw_input(entry);
        }
        self.entry_counter = self.entries.len() as u64;
        self.reconcile_subagents_from_entries(true);
        self.refresh_branch_header_fields();
    }

    /// Recomputes `entry_count` on every tracked [`SubagentRecord`] from active entries, strips
    /// malformed records with empty IDs, bounds string fields, and optionally synthesizes settled
    /// records for hydrated entries carrying a `subagent_id` without a matching metadata record.
    pub(crate) fn reconcile_subagents_from_entries(
        &mut self,
        synthesize_missing_as_completed: bool,
    ) {
        self.subagents.retain(|r| !r.id.trim().is_empty());
        let mut counts: std::collections::BTreeMap<String, u32> = std::collections::BTreeMap::new();
        for entry in &self.entries {
            if entry_is_detached(entry) || entry_branch_id(entry).is_some() {
                continue;
            }
            if let Some(sid) = entry_subagent_id(entry).filter(|s| !s.trim().is_empty()) {
                *counts.entry(sid.to_string()).or_insert(0) += 1;
            }
        }
        for rec in &mut self.subagents {
            crate::hub::sanitize_subagent_record(rec);
            rec.entry_count = counts.get(&rec.id).copied().unwrap_or(0);
        }
        if synthesize_missing_as_completed {
            for (sid, count) in counts {
                if !self.subagents.iter().any(|r| r.id == sid) {
                    self.subagents.push(SubagentRecord {
                        id: sid,
                        title: None,
                        description: None,
                        status: SubagentStatus::Completed,
                        parent_tool_call_id: None,
                        cwd: None,
                        started_at: None,
                        completed_at: None,
                        entry_count: count,
                    });
                }
            }
        }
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

pub(crate) fn is_polluted_handoff_title(title: &str) -> bool {
    let lower = title.to_ascii_lowercase();
    lower.contains("<polyglot_")
        || lower.contains("previous conversation summary")
        || lower.contains("updates since your last turn")
}
