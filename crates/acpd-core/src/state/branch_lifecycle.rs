//! Side-branch creation, streaming turn reduction, telemetry stamping, soft pruning, and
//! pull-on-demand peer/mainline peek (`ADR 0007`).
//!
//! Pure synchronous state transitions operating solely on [`SessionState`]; zero I/O or async.
//!
//! - **Upstream callers:** `crate::engine::branch` (`runtime::branch`), `crate::state::tests`.
//! - **Downstream callees:** `crate::hub` wire types, `crate::acp` update structs, `crate::state::acp_updates`.

use serde_json::Value;

use crate::acp::{TokenUsage, ToolCallContent, ToolCallLocation, ToolCallStatus};
use crate::hub::{
    bound_tool_raw_input, BranchReturnPolicy, BranchTurnStatus, SideBranchRecord, SideBranchStatus,
    SideBranchSummaryIndex, TranscriptDeltaOp, TranscriptEntry,
};

use super::acp_updates::apply_terminal_meta_to_content;
use super::branch_landing::truncate_clean_boundary;
use super::{
    entry_branch_id, entry_id_of, entry_is_detached, entry_searchable_text, set_entry_detached,
    SessionState,
};

/// Summary returned by [`SessionState::prune_side_branch`] (`ADR 0007 M2`).
#[derive(Debug, Clone, PartialEq)]
pub struct BranchPruneOutcome {
    /// Provider profile owning the pruned branch (used by runtime for upstream disposal).
    pub agent_profile_id: String,
    /// Branch-scoped entry IDs flipped to `detached = true`.
    pub detached_entry_ids: Vec<String>,
    /// Delta operations to broadcast to subscribed clients.
    pub ops: Vec<TranscriptDeltaOp>,
}

/// Result returned by [`SessionState::peek_branch`] (`session.branch.peek`, `ADR 0007 M2/M3`).
#[derive(Debug, Clone, PartialEq)]
pub struct BranchPeekData {
    /// Current canonical mainline epoch at peek time.
    pub mainline_epoch: u64,
    /// Active mainline entries appended after the caller's anchor or `since_entry_id` cursor.
    pub mainline_delta: Vec<TranscriptEntry>,
    /// Compact metadata index of sibling side branches at the same or related anchors.
    pub sibling_summaries: Vec<SideBranchSummaryIndex>,
    /// Full transcript entries of a requested peer branch (`read_branch_id`), when specified.
    pub peer_entries: Vec<TranscriptEntry>,
}

impl SessionState {
    /// Registers a new attached side branch anchored at `anchor_entry_id` (ADR 0007 M2).
    pub fn create_side_branch(
        &mut self,
        branch_id: String,
        anchor_entry_id: String,
        agent_profile_id: String,
        title: Option<String>,
        worktree_path: Option<String>,
        now: &str,
    ) -> SideBranchRecord {
        self.create_side_branch_with_policy(
            branch_id,
            anchor_entry_id,
            agent_profile_id,
            title,
            worktree_path,
            None,
            now,
        )
    }

    /// Registers a new attached side branch with an explicit [`BranchReturnPolicy`].
    #[allow(clippy::too_many_arguments)]
    pub fn create_side_branch_with_policy(
        &mut self,
        branch_id: String,
        anchor_entry_id: String,
        agent_profile_id: String,
        title: Option<String>,
        worktree_path: Option<String>,
        return_policy: Option<BranchReturnPolicy>,
        now: &str,
    ) -> SideBranchRecord {
        let record = SideBranchRecord {
            branch_id,
            anchor_entry_id,
            agent_profile_id,
            status: SideBranchStatus::Active,
            mainline_epoch: self.mainline_epoch,
            title,
            worktree_path,
            summary_entry_id: None,
            merge_group_id: None,
            detached_at_epoch: None,
            pinned: false,
            tags: Vec::new(),
            return_policy,
            landed_by: None,
            turn_status: Some(BranchTurnStatus::Idle),
            suppressed_questions_count: 0,
            has_unlanded_updates: false,
            created_at: now.to_string(),
            updated_at: Some(now.to_string()),
        };
        self.side_branches.push(record.clone());
        self.header.updated_at = Some(now.to_string());
        self.refresh_branch_header_fields();
        record
    }

    /// Updates live `turn_status` (`idle` | `running` | `error`) on a side branch.
    pub fn set_branch_turn_status(
        &mut self,
        branch_id: &str,
        turn_status: BranchTurnStatus,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        let Some(branch) = self
            .side_branches
            .iter_mut()
            .find(|b| b.branch_id == branch_id)
        else {
            return Vec::new();
        };
        if branch.turn_status == Some(turn_status) {
            return Vec::new();
        }
        branch.turn_status = Some(turn_status);
        branch.updated_at = Some(now.to_string());
        self.header.updated_at = Some(now.to_string());
        vec![TranscriptDeltaOp::SideBranchesReplace {
            side_branches: self.side_branches.clone(),
        }]
    }

    /// Increments the silent suppressed-questions counter when a side branch attempts an
    /// interactive question/elicitation (`ask_question`) that cannot hijack mainline (ADR 0007 §2.3).
    pub fn increment_branch_suppressed_questions(
        &mut self,
        branch_id: &str,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        let Some(branch) = self
            .side_branches
            .iter_mut()
            .find(|b| b.branch_id == branch_id)
        else {
            return Vec::new();
        };
        branch.suppressed_questions_count = branch.suppressed_questions_count.saturating_add(1);
        branch.updated_at = Some(now.to_string());
        self.header.updated_at = Some(now.to_string());
        vec![TranscriptDeltaOp::SideBranchesReplace {
            side_branches: self.side_branches.clone(),
        }]
    }

    /// Appends a follow-up user prompt inside an existing side branch (ADR 0007 M3).
    /// Reactivates a previously landed branch so it can be refined and re-landed.
    pub fn apply_branch_user_prompt(
        &mut self,
        branch_id: &str,
        text: String,
        now: &str,
    ) -> Option<(SideBranchRecord, Vec<TranscriptDeltaOp>)> {
        let idx = self
            .side_branches
            .iter()
            .position(|b| b.branch_id == branch_id && b.status != SideBranchStatus::Detached)?;
        let entry_id = self.next_entry_id("br_user");
        let entry = TranscriptEntry::UserPrompt {
            id: entry_id,
            timestamp: now.to_string(),
            text,
            attachments: Vec::new(),
            invoked_skill_label: None,
            compat_notice: None,
            is_steered: false,
            source_session_id: None,
            source_session_title: None,
            delegation_depth: None,
            sender_device_name: None,
            branch_id: Some(branch_id.to_string()),
            detached: false,
            detached_at_epoch: None,
            turn_meta: None,
        };
        self.entries.push(entry.clone());
        let mut ops = vec![TranscriptDeltaOp::EntryAppend { entry }];
        let mut metadata_changed = false;
        if self.side_branches[idx].status == SideBranchStatus::Landed {
            self.side_branches[idx].status = SideBranchStatus::Active;
            metadata_changed = true;
        }
        if self.side_branches[idx].summary_entry_id.is_some()
            && !self.side_branches[idx].has_unlanded_updates
        {
            self.side_branches[idx].has_unlanded_updates = true;
            metadata_changed = true;
        }
        if metadata_changed {
            self.side_branches[idx].updated_at = Some(now.to_string());
            self.refresh_branch_header_fields();
            ops.push(TranscriptDeltaOp::SideBranchesReplace {
                side_branches: self.side_branches.clone(),
            });
        }
        self.header.updated_at = Some(now.to_string());
        Some((self.side_branches[idx].clone(), ops))
    }

    /// Updates mutable Turn Graph curation metadata (title, pinned, tags) on a side branch (ADR 0007 M3).
    pub fn update_side_branch(
        &mut self,
        branch_id: &str,
        title: Option<String>,
        pinned: Option<bool>,
        tags: Option<Vec<String>>,
        now: &str,
    ) -> Option<Vec<TranscriptDeltaOp>> {
        let branch = self
            .side_branches
            .iter_mut()
            .find(|b| b.branch_id == branch_id)?;
        if let Some(t) = title {
            let trimmed = t.trim().to_string();
            branch.title = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed)
            };
        }
        if let Some(p) = pinned {
            branch.pinned = p;
        }
        if let Some(raw_tags) = tags {
            let mut clean: Vec<String> = Vec::new();
            for tag in raw_tags {
                let t = tag.trim().to_string();
                if !t.is_empty() && !clean.contains(&t) {
                    clean.push(t);
                }
            }
            branch.tags = clean;
        }
        branch.updated_at = Some(now.to_string());
        Some(vec![TranscriptDeltaOp::SideBranchesReplace {
            side_branches: self.side_branches.clone(),
        }])
    }

    /// Restores a previously pruned (`detached`) side branch and its entries (Undo prune, ADR 0007 M3).
    pub fn restore_side_branch(
        &mut self,
        branch_id: &str,
        now: &str,
    ) -> Option<Vec<TranscriptDeltaOp>> {
        let idx = self
            .side_branches
            .iter()
            .position(|b| b.branch_id == branch_id && b.status == SideBranchStatus::Detached)?;
        self.side_branches[idx].status = SideBranchStatus::Active;
        self.side_branches[idx].detached_at_epoch = None;
        self.side_branches[idx].turn_status = Some(BranchTurnStatus::Idle);
        self.side_branches[idx].updated_at = Some(now.to_string());

        let mut ops = Vec::new();
        for entry in &mut self.entries {
            if entry_is_detached(entry) && entry_branch_id(entry) == Some(branch_id) {
                set_entry_detached(entry, false, None);
                ops.push(TranscriptDeltaOp::EntryUpdate {
                    entry_id: entry_id_of(entry).to_string(),
                    entry: entry.clone(),
                });
            }
        }
        self.header.updated_at = Some(now.to_string());
        self.refresh_branch_header_fields();
        ops.push(TranscriptDeltaOp::SideBranchesReplace {
            side_branches: self.side_branches.clone(),
        });
        Some(ops)
    }

    /// Appends or streams an assistant message text chunk scoped to `branch_id`.
    pub fn apply_branch_message_chunk(
        &mut self,
        branch_id: &str,
        agent_id: &str,
        delta: &str,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        self.apply_branch_message_chunk_with_model(branch_id, agent_id, None, None, delta, now)
    }

    /// Appends or streams an assistant message text chunk scoped to `branch_id` with optional model attribution.
    pub fn apply_branch_message_chunk_with_model(
        &mut self,
        branch_id: &str,
        agent_id: &str,
        model_id: Option<String>,
        model_label: Option<String>,
        delta: &str,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        if delta.is_empty() {
            return Vec::new();
        }
        self.header.updated_at = Some(now.to_string());
        if let Some(TranscriptEntry::AssistantMessage {
            id,
            text,
            is_streaming,
            ..
        }) = self.entries.iter_mut().rev().find(|e| {
            matches!(
                e,
                TranscriptEntry::AssistantMessage {
                    branch_id: Some(bid),
                    is_streaming: true,
                    detached: false,
                    ..
                } if bid == branch_id
            )
        }) {
            text.push_str(delta);
            let entry_id = id.clone();
            return vec![TranscriptDeltaOp::TextAppend {
                entry_id,
                field: "text".to_string(),
                delta: delta.to_string(),
                is_streaming: Some(*is_streaming),
            }];
        }

        let entry_id = self.next_entry_id("br_msg");
        let entry = TranscriptEntry::AssistantMessage {
            id: entry_id,
            timestamp: now.to_string(),
            text: delta.to_string(),
            is_streaming: true,
            message_id: None,
            agent_id: Some(agent_id.to_string()),
            model_id,
            model_label,
            turn_usage: None,
            turn_duration_ms: None,
            branch_id: Some(branch_id.to_string()),
            subagent_id: None,
            detached: false,
            detached_at_epoch: None,
            summary_of_branch_id: None,
            landed_by: None,
            merge_group_id: None,
            landed_trace: Vec::new(),
            turn_meta: None,
        };
        self.entries.push(entry.clone());
        vec![TranscriptDeltaOp::EntryAppend { entry }]
    }

    /// Appends or streams a thought chunk scoped to `branch_id`.
    pub fn apply_branch_thought_chunk(
        &mut self,
        branch_id: &str,
        agent_id: &str,
        delta: &str,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        self.apply_branch_thought_chunk_with_model(branch_id, agent_id, None, None, delta, now)
    }

    /// Appends or streams a thought chunk scoped to `branch_id` with optional model attribution.
    pub fn apply_branch_thought_chunk_with_model(
        &mut self,
        branch_id: &str,
        agent_id: &str,
        model_id: Option<String>,
        model_label: Option<String>,
        delta: &str,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        if delta.is_empty() {
            return Vec::new();
        }
        self.header.updated_at = Some(now.to_string());
        if let Some(TranscriptEntry::Thought { id, text, .. }) =
            self.entries.iter_mut().rev().find(|e| {
                matches!(
                    e,
                    TranscriptEntry::Thought {
                        branch_id: Some(bid),
                        completed_at: None,
                        detached: false,
                        ..
                    } if bid == branch_id
                )
            })
        {
            text.push_str(delta);
            return vec![TranscriptDeltaOp::TextAppend {
                entry_id: id.clone(),
                field: "text".to_string(),
                delta: delta.to_string(),
                is_streaming: Some(true),
            }];
        }

        let entry_id = self.next_entry_id("br_thought");
        let entry = TranscriptEntry::Thought {
            id: entry_id,
            timestamp: now.to_string(),
            text: delta.to_string(),
            started_at: now.to_string(),
            completed_at: None,
            agent_id: Some(agent_id.to_string()),
            model_id,
            model_label,
            branch_id: Some(branch_id.to_string()),
            subagent_id: None,
            detached: false,
            detached_at_epoch: None,
            turn_meta: None,
        };
        self.entries.push(entry.clone());
        vec![TranscriptDeltaOp::EntryAppend { entry }]
    }

    /// Appends or updates a `ToolCall` entry strictly scoped to `branch_id` without
    /// touching canonical mainline `header.entry_count`, `activity_state`, or `plan`.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_branch_tool_call(
        &mut self,
        branch_id: &str,
        agent_id: &str,
        tool_call_id: &str,
        title: &str,
        kind: &Option<String>,
        status: ToolCallStatus,
        locations: &[ToolCallLocation],
        content: &[ToolCallContent],
        raw_input: &Option<Value>,
        raw_output: &Option<Value>,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        self.header.updated_at = Some(now.to_string());
        let bounded_raw_input = bound_tool_raw_input(raw_input.as_ref());
        if let Some(TranscriptEntry::ToolCall {
            id,
            title: cur_title,
            kind: cur_kind,
            status: cur_status,
            locations: cur_locs,
            content: cur_content,
            raw_input: cur_in,
            raw_output: cur_out,
            ..
        }) = self.find_branch_tool_call_mut(branch_id, tool_call_id)
        {
            *cur_title = title.to_string();
            if kind.is_some() {
                *cur_kind = kind.clone();
            }
            *cur_status = status;
            if !locations.is_empty() {
                *cur_locs = locations.to_vec();
            }
            if !content.is_empty() {
                *cur_content = content.to_vec();
            }
            if bounded_raw_input.is_some() {
                *cur_in = bounded_raw_input.clone();
            }
            if raw_output.is_some() {
                *cur_out = raw_output.clone();
            }
            let entry_id = id.clone();
            return vec![TranscriptDeltaOp::ToolCallPatch {
                entry_id,
                tool_call_id: tool_call_id.to_string(),
                title: Some(title.to_string()),
                kind: kind.clone(),
                status: Some(status),
                locations: (!locations.is_empty()).then(|| locations.to_vec()),
                content: (!content.is_empty()).then(|| content.to_vec()),
                raw_input: bounded_raw_input,
                raw_output: raw_output.clone(),
                terminal_output_delta: None,
                terminal_meta_id: None,
                terminal_exit_code: None,
            }];
        }

        let entry_id = self.next_entry_id("br_tool");
        let entry = TranscriptEntry::ToolCall {
            id: entry_id,
            timestamp: now.to_string(),
            tool_call_id: tool_call_id.to_string(),
            title: title.to_string(),
            kind: kind.clone(),
            status,
            locations: locations.to_vec(),
            content: content.to_vec(),
            raw_input: bounded_raw_input,
            raw_output: raw_output.clone(),
            agent_id: Some(agent_id.to_string()),
            branch_id: Some(branch_id.to_string()),
            subagent_id: None,
            detached: false,
            detached_at_epoch: None,
            turn_meta: None,
        };
        self.entries.push(entry.clone());
        vec![TranscriptDeltaOp::EntryAppend { entry }]
    }

    /// Patches or synthesizes a `ToolCallUpdate` strictly scoped to `branch_id`.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_branch_tool_call_update(
        &mut self,
        branch_id: &str,
        agent_id: &str,
        tool_call_id: &str,
        title: &Option<String>,
        kind: &Option<String>,
        status: Option<ToolCallStatus>,
        locations: &Option<Vec<ToolCallLocation>>,
        content: &Option<Vec<ToolCallContent>>,
        raw_input: &Option<Value>,
        raw_output: &Option<Value>,
        terminal_meta_id: &Option<String>,
        terminal_output_delta: &Option<String>,
        terminal_exit_code: Option<i32>,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        self.header.updated_at = Some(now.to_string());
        let bounded_raw_input = bound_tool_raw_input(raw_input.as_ref());
        if let Some(TranscriptEntry::ToolCall {
            id,
            title: cur_title,
            kind: cur_kind,
            status: cur_status,
            locations: cur_locs,
            content: cur_content,
            raw_input: cur_in,
            raw_output: cur_out,
            ..
        }) = self.find_branch_tool_call_mut(branch_id, tool_call_id)
        {
            if let Some(t) = title {
                *cur_title = t.clone();
            }
            if let Some(k) = kind {
                *cur_kind = Some(k.clone());
            }
            if let Some(st) = status {
                *cur_status = st;
            }
            if let Some(locs) = locations {
                *cur_locs = locs.clone();
            }
            if let Some(cnt) = content {
                *cur_content = cnt.clone();
            }
            if let Some(ri) = bounded_raw_input.as_ref() {
                *cur_in = Some(ri.clone());
            }
            if let Some(ro) = raw_output {
                *cur_out = Some(ro.clone());
            }
            if terminal_output_delta.is_some() || terminal_exit_code.is_some() {
                apply_terminal_meta_to_content(
                    cur_content,
                    terminal_meta_id.as_deref().unwrap_or(tool_call_id),
                    terminal_output_delta.as_deref(),
                    terminal_exit_code,
                );
            }
            let entry_id = id.clone();
            return vec![TranscriptDeltaOp::ToolCallPatch {
                entry_id,
                tool_call_id: tool_call_id.to_string(),
                title: title.clone(),
                kind: kind.clone(),
                status,
                locations: locations.clone(),
                content: content.clone(),
                raw_input: bounded_raw_input,
                raw_output: raw_output.clone(),
                terminal_output_delta: terminal_output_delta.clone(),
                terminal_meta_id: terminal_meta_id.clone(),
                terminal_exit_code,
            }];
        }

        let mut initial_content = content.clone().unwrap_or_default();
        if terminal_output_delta.is_some() || terminal_exit_code.is_some() {
            apply_terminal_meta_to_content(
                &mut initial_content,
                terminal_meta_id.as_deref().unwrap_or(tool_call_id),
                terminal_output_delta.as_deref(),
                terminal_exit_code,
            );
        }
        let entry_id = self.next_entry_id("br_tool");
        let entry = TranscriptEntry::ToolCall {
            id: entry_id,
            timestamp: now.to_string(),
            tool_call_id: tool_call_id.to_string(),
            title: title.clone().unwrap_or_else(|| "Tool call".to_string()),
            kind: kind.clone(),
            status: status.unwrap_or(ToolCallStatus::InProgress),
            locations: locations.clone().unwrap_or_default(),
            content: initial_content,
            raw_input: bounded_raw_input,
            raw_output: raw_output.clone(),
            agent_id: Some(agent_id.to_string()),
            branch_id: Some(branch_id.to_string()),
            subagent_id: None,
            detached: false,
            detached_at_epoch: None,
            turn_meta: None,
        };
        self.entries.push(entry.clone());
        vec![TranscriptDeltaOp::EntryAppend { entry }]
    }

    fn find_branch_tool_call_mut(
        &mut self,
        branch_id: &str,
        tool_call_id: &str,
    ) -> Option<&mut TranscriptEntry> {
        self.entries.iter_mut().rev().find(|entry| {
            matches!(
                entry,
                TranscriptEntry::ToolCall {
                    tool_call_id: id,
                    branch_id: Some(bid),
                    detached: false,
                    ..
                } if id == tool_call_id && bid == branch_id
            )
        })
    }

    /// Stamps resolved turn telemetry (`turn_usage`, `turn_duration_ms`, `model_id`, `model_label`)
    /// onto the latest active `AssistantMessage` in `branch_id` and emits `EntryUpdate` matching
    /// mainline telemetry parity (`#13`).
    pub fn stamp_branch_turn_telemetry(
        &mut self,
        branch_id: &str,
        usage: Option<TokenUsage>,
        turn_duration_ms: Option<u64>,
        model_id: Option<String>,
        model_label: Option<String>,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        if usage.is_none()
            && turn_duration_ms.is_none()
            && model_id.is_none()
            && model_label.is_none()
        {
            return Vec::new();
        }
        let Some(entry) = self.entries.iter_mut().rev().find(|e| {
            matches!(
                e,
                TranscriptEntry::AssistantMessage {
                    branch_id: Some(bid),
                    detached: false,
                    ..
                } if bid == branch_id
            )
        }) else {
            return Vec::new();
        };

        let mut changed = false;
        let entry_id = match entry {
            TranscriptEntry::AssistantMessage {
                id,
                turn_usage,
                turn_duration_ms: dur,
                model_id: cur_model_id,
                model_label: cur_model_label,
                ..
            } => {
                if let Some(u) = usage {
                    if turn_usage.as_ref() != Some(&u) {
                        *turn_usage = Some(u);
                        changed = true;
                    }
                }
                if let Some(d) = turn_duration_ms {
                    if *dur != Some(d) {
                        *dur = Some(d);
                        changed = true;
                    }
                }
                if let Some(mid) = model_id.filter(|s| !s.trim().is_empty()) {
                    if cur_model_id.as_deref() != Some(mid.as_str()) {
                        *cur_model_id = Some(mid);
                        changed = true;
                    }
                }
                if let Some(mlabel) = model_label.filter(|s| !s.trim().is_empty()) {
                    if cur_model_label.as_deref() != Some(mlabel.as_str()) {
                        *cur_model_label = Some(mlabel);
                        changed = true;
                    }
                }
                id.clone()
            }
            _ => return Vec::new(),
        };

        if !changed {
            return Vec::new();
        }
        let updated = entry.clone();
        self.header.updated_at = Some(now.to_string());
        vec![TranscriptDeltaOp::EntryUpdate {
            entry_id,
            entry: updated,
        }]
    }

    /// Stamps `turn_usage` / `turn_duration_ms` onto the latest active `AssistantMessage` in `branch_id`.
    pub fn apply_branch_turn_usage(
        &mut self,
        branch_id: &str,
        usage: Option<TokenUsage>,
        turn_duration_ms: Option<u64>,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        if usage.is_none() && turn_duration_ms.is_none() {
            return Vec::new();
        }
        if let Some(TranscriptEntry::AssistantMessage {
            id,
            turn_usage,
            turn_duration_ms: dur,
            is_streaming,
            ..
        }) = self.entries.iter_mut().rev().find(|e| {
            matches!(
                e,
                TranscriptEntry::AssistantMessage {
                    branch_id: Some(bid),
                    detached: false,
                    ..
                } if bid == branch_id
            )
        }) {
            if usage.is_some() {
                *turn_usage = usage.clone();
            }
            if turn_duration_ms.is_some() {
                *dur = turn_duration_ms;
            }
            return vec![TranscriptDeltaOp::EntryFinalize {
                entry_id: id.clone(),
                completed_at: Some(now.to_string()),
                is_streaming: *is_streaming,
                exit_code: None,
                duration_ms: None,
                turn_usage: usage,
                turn_duration_ms,
            }];
        }
        Vec::new()
    }

    /// Finalizes any open streaming assistant/thought/tool entries belonging to `branch_id`.
    pub fn finalize_branch_streaming(
        &mut self,
        branch_id: &str,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        self.finalize_branch_open_entries(branch_id, now, ToolCallStatus::Completed)
    }

    /// Finalizes open streaming assistant/thought entries and unresolved tool calls scoped to `branch_id`.
    pub fn finalize_branch_open_entries(
        &mut self,
        branch_id: &str,
        now: &str,
        tool_terminal_status: ToolCallStatus,
    ) -> Vec<TranscriptDeltaOp> {
        let mut ops = Vec::new();
        for entry in &mut self.entries {
            match entry {
                TranscriptEntry::AssistantMessage {
                    id,
                    is_streaming,
                    branch_id: Some(bid),
                    ..
                } if bid == branch_id && *is_streaming => {
                    *is_streaming = false;
                    ops.push(TranscriptDeltaOp::EntryFinalize {
                        entry_id: id.clone(),
                        completed_at: Some(now.to_string()),
                        is_streaming: false,
                        exit_code: None,
                        duration_ms: None,
                        turn_usage: None,
                        turn_duration_ms: None,
                    });
                }
                TranscriptEntry::Thought {
                    id,
                    completed_at,
                    branch_id: Some(bid),
                    ..
                } if bid == branch_id && completed_at.is_none() => {
                    *completed_at = Some(now.to_string());
                    ops.push(TranscriptDeltaOp::EntryFinalize {
                        entry_id: id.clone(),
                        completed_at: Some(now.to_string()),
                        is_streaming: false,
                        exit_code: None,
                        duration_ms: None,
                        turn_usage: None,
                        turn_duration_ms: None,
                    });
                }
                TranscriptEntry::ToolCall {
                    id,
                    tool_call_id,
                    status,
                    branch_id: Some(bid),
                    ..
                } if bid == branch_id
                    && matches!(status, ToolCallStatus::Pending | ToolCallStatus::InProgress) =>
                {
                    *status = tool_terminal_status;
                    ops.push(TranscriptDeltaOp::ToolCallPatch {
                        entry_id: id.clone(),
                        tool_call_id: tool_call_id.clone(),
                        title: None,
                        kind: None,
                        status: Some(tool_terminal_status),
                        locations: None,
                        content: None,
                        raw_input: None,
                        raw_output: None,
                        terminal_output_delta: None,
                        terminal_meta_id: None,
                        terminal_exit_code: None,
                    });
                }
                _ => {}
            }
        }
        ops
    }

    /// Soft-prunes a side branch by detaching the branch record and cascading `detached = true`
    /// onto its entries (ADR 0007 M2).
    pub fn prune_side_branch(&mut self, branch_id: &str, now: &str) -> Option<BranchPruneOutcome> {
        let branch_idx = self
            .side_branches
            .iter()
            .position(|b| b.branch_id == branch_id)?;
        let agent_profile_id = self.side_branches[branch_idx].agent_profile_id.clone();
        let epoch = self.mainline_epoch;

        self.side_branches[branch_idx].status = SideBranchStatus::Detached;
        self.side_branches[branch_idx].detached_at_epoch = Some(epoch);
        self.side_branches[branch_idx].turn_status = Some(BranchTurnStatus::Idle);
        self.side_branches[branch_idx].updated_at = Some(now.to_string());

        let mut detached_entry_ids = Vec::new();
        let mut ops = Vec::new();
        for entry in &mut self.entries {
            if !entry_is_detached(entry) && entry_branch_id(entry) == Some(branch_id) {
                let eid = entry_id_of(entry).to_string();
                set_entry_detached(entry, true, Some(epoch));
                detached_entry_ids.push(eid.clone());
                ops.push(TranscriptDeltaOp::EntryUpdate {
                    entry_id: eid,
                    entry: entry.clone(),
                });
            }
        }
        self.header.updated_at = Some(now.to_string());
        self.refresh_branch_header_fields();
        ops.push(TranscriptDeltaOp::SideBranchesReplace {
            side_branches: self.side_branches.clone(),
        });

        Some(BranchPruneOutcome {
            agent_profile_id,
            detached_entry_ids,
            ops,
        })
    }

    /// Pull-on-demand mainline delta, sibling summary index, and optional sibling
    /// peer-awareness transcript read (`session.branch.peek`, ADR 0007 M2/M3).
    pub fn peek_branch(
        &self,
        branch_id: Option<&str>,
        since_entry_id: Option<&str>,
        include_sibling_summaries: bool,
        read_branch_id: Option<&str>,
    ) -> BranchPeekData {
        let effective_since = since_entry_id.or_else(|| {
            branch_id.and_then(|bid| {
                self.side_branches
                    .iter()
                    .find(|b| b.branch_id == bid)
                    .map(|b| b.anchor_entry_id.as_str())
            })
        });

        let active_mainline: Vec<&TranscriptEntry> = self
            .entries
            .iter()
            .filter(|e| !entry_is_detached(e) && entry_branch_id(e).is_none())
            .collect();

        let mainline_delta: Vec<TranscriptEntry> = match effective_since {
            Some(since_id) => {
                if let Some(pos) = active_mainline
                    .iter()
                    .position(|e| entry_id_of(e) == since_id)
                {
                    active_mainline[pos + 1..]
                        .iter()
                        .map(|e| (*e).clone())
                        .collect()
                } else {
                    active_mainline.iter().map(|e| (*e).clone()).collect()
                }
            }
            None => active_mainline.iter().map(|e| (*e).clone()).collect(),
        };

        let sibling_summaries = if include_sibling_summaries {
            self.side_branches
                .iter()
                .filter(|b| {
                    b.status != SideBranchStatus::Detached
                        && branch_id.map_or(true, |cur| b.branch_id != cur)
                })
                .map(|b| {
                    let message_count = self
                        .entries
                        .iter()
                        .filter(|e| {
                            !entry_is_detached(e)
                                && entry_branch_id(e) == Some(b.branch_id.as_str())
                        })
                        .count() as u32;

                    let preview_entry = b
                        .summary_entry_id
                        .as_deref()
                        .and_then(|sid| {
                            self.entries
                                .iter()
                                .find(|e| entry_id_of(e) == sid && !entry_is_detached(e))
                        })
                        .or_else(|| {
                            self.entries.iter().rev().find(|e| {
                                matches!(
                                    e,
                                    TranscriptEntry::AssistantMessage {
                                        branch_id: Some(bid),
                                        detached: false,
                                        text,
                                        ..
                                    } if bid == &b.branch_id && !text.trim().is_empty()
                                )
                            })
                        });

                    let preview = preview_entry.map(|e| {
                        let raw = entry_searchable_text(e);
                        let trimmed = raw.trim();
                        if trimmed.chars().count() > 240 {
                            truncate_clean_boundary(trimmed, 240)
                        } else {
                            trimmed.to_string()
                        }
                    });

                    SideBranchSummaryIndex {
                        branch_id: b.branch_id.clone(),
                        agent_profile_id: b.agent_profile_id.clone(),
                        status: b.status,
                        anchor_entry_id: b.anchor_entry_id.clone(),
                        summary_entry_id: b.summary_entry_id.clone(),
                        summary_preview: preview,
                        turn_status: b.turn_status.or(Some(BranchTurnStatus::Idle)),
                        message_count: Some(message_count),
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        let peer_entries = match read_branch_id.filter(|s| !s.trim().is_empty()) {
            Some(target_bid) => self
                .entries
                .iter()
                .filter(|e| !entry_is_detached(e) && entry_branch_id(e) == Some(target_bid))
                .cloned()
                .collect(),
            None => Vec::new(),
        };

        BranchPeekData {
            mainline_epoch: self.mainline_epoch,
            mainline_delta,
            sibling_summaries,
            peer_entries,
        }
    }
}
