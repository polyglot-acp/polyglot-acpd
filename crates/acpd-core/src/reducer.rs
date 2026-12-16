//! Deterministic ACP -> Normalized Session State & `TranscriptDeltaOp` reducer.
//!
//! Verified 1:1 against both golden conformance fixtures:
//! - `spec/fixtures/agy_session.ndjson` -> `agy_session.expected.json`
//! - `spec/fixtures/extensions_stream.ndjson` -> `extensions_stream.expected.json`

use serde::{Deserialize, Serialize};

use crate::acp::{
    AvailableCommand, ConfigOption, GoalSnapshot, ParsedSessionUpdate, PlanEntry, SessionNewResult,
    SessionPromptResult, StopReason, ToolCallContent, ToolCallStatus,
};
use crate::hub::{
    AgentActivityState, PromptAttachmentSummary, SessionDiffRecord, SessionHeader, SessionStatus,
    SessionUsage, TranscriptDeltaOp, TranscriptEntry,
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
            created_at: Some(now.to_string()),
            updated_at: Some(now.to_string()),
        };

        Self {
            header,
            acp_session_id: None,
            entries: Vec::new(),
            plan: Vec::new(),
            usage: SessionUsage::default(),
            goal: None,
            config_options: Vec::new(),
            available_commands: Vec::new(),
            seq: 0,
            unknown_updates_ignored: Vec::new(),
            turn_stop_reasons: Vec::new(),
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

    /// Applies a `session/new`, `session/resume`, or `session/load` result.
    pub fn apply_session_new(
        &mut self,
        result: &SessionNewResult,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        let mut ops = Vec::new();
        if !result.session_id.is_empty() {
            self.acp_session_id = Some(result.session_id.clone());
        }
        self.header.is_connected = true;
        self.header.is_cold_restored = false;
        self.header.updated_at = Some(now.to_string());
        if let Some(tier) = result.tier_name() {
            self.header.active_tier_label = Some(tier);
        }
        let mut has_model_config_option = false;
        if !result.config_options.is_empty() {
            has_model_config_option = result
                .config_options
                .iter()
                .any(|opt| opt.category.as_deref() == Some("model") || opt.id == "model");
            self.merge_config_options(&result.config_options);
            ops.push(TranscriptDeltaOp::ConfigOptionsReplace {
                config_options: self.config_options.clone(),
            });
        }
        if !has_model_config_option {
            if let Some(models) = &result.models {
                if let Some(model_id) = models
                    .get("currentModelId")
                    .or_else(|| models.get("current_model_id"))
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let label = models
                        .get("availableModels")
                        .or_else(|| models.get("available_models"))
                        .and_then(|v| v.as_array())
                        .and_then(|arr| {
                            arr.iter().find_map(|item| {
                                let id = item
                                    .get("modelId")
                                    .or_else(|| item.get("model_id"))
                                    .or_else(|| item.get("id"))
                                    .and_then(|v| v.as_str())?;
                                if id == model_id {
                                    item.get("name")
                                        .and_then(|v| v.as_str())
                                        .map(str::trim)
                                        .filter(|s| !s.is_empty())
                                        .map(str::to_string)
                                } else {
                                    None
                                }
                            })
                        })
                        .unwrap_or_else(|| model_id.to_string());
                    self.header.current_model_id = Some(model_id.to_string());
                    self.header.current_model_label = Some(label);
                }
            }
        }
        if let Some(modes) = &result.modes {
            if let Some(mode_id) = modes.get("currentModeId").and_then(|v| v.as_str()) {
                self.header.current_mode_id = Some(mode_id.to_string());
            }
        }
        ops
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
        };
        self.entries.push(entry.clone());
        self.header.entry_count = self.entries.len() as u64;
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
        self.header.entry_count = self.entries.len() as u64;
        vec![TranscriptDeltaOp::EntryAppend { entry }]
    }

    /// Collects all file diffs recorded in tool calls within this session.
    pub fn collect_diffs(&self, path_filter: Option<&str>) -> Vec<SessionDiffRecord> {
        let mut out = Vec::new();
        for entry in &self.entries {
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
        self.header.entry_count = self.entries.len() as u64;
    }

    /// Applies one parsed ACP update and returns the resulting normalized delta ops.
    pub fn apply_update(
        &mut self,
        update: &ParsedSessionUpdate,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        self.header.updated_at = Some(now.to_string());
        match update {
            ParsedSessionUpdate::AvailableCommandsUpdate { commands } => {
                self.available_commands = commands.clone();
                vec![TranscriptDeltaOp::CommandsReplace {
                    commands: commands.clone(),
                }]
            }
            ParsedSessionUpdate::UsageUpdate { used, size, .. } => {
                self.usage.context_used = *used;
                if *size > 0 {
                    self.usage.context_size = *size;
                }
                vec![TranscriptDeltaOp::UsageUpdate {
                    usage: self.usage.clone(),
                }]
            }
            ParsedSessionUpdate::SessionInfoUpdate {
                title,
                thread_status: _,
                goal,
            } => {
                let mut ops = Vec::new();
                if let Some(t) = title.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    let is_multi_provider = self.header.participating_agent_ids.len() > 1
                        || self
                            .entries
                            .iter()
                            .any(|e| matches!(e, TranscriptEntry::ProviderHandoff { .. }));
                    let user_prompt_count = self
                        .entries
                        .iter()
                        .filter(|e| matches!(e, TranscriptEntry::UserPrompt { .. }))
                        .count();
                    let first_prompt_fallback = self.entries.iter().find_map(|e| match e {
                        TranscriptEntry::UserPrompt { text, .. } => {
                            derive_prompt_fallback_title(text)
                        }
                        _ => None,
                    });
                    let is_fallback_title = first_prompt_fallback
                        .as_deref()
                        .is_some_and(|fb| fb == self.header.title);
                    let can_accept_auto_title = self.header.custom_title.is_none()
                        && !is_multi_provider
                        && !is_polluted_handoff_title(t)
                        && (is_placeholder_title(&self.header.title)
                            || is_fallback_title
                            || user_prompt_count <= 1);
                    if can_accept_auto_title && self.header.title != t {
                        self.header.title = t.to_string();
                        ops.push(TranscriptDeltaOp::TitleUpdate {
                            title: t.to_string(),
                        });
                    }
                }
                if let Some(g) = goal {
                    self.goal = Some(g.clone());
                    ops.push(TranscriptDeltaOp::GoalUpdate {
                        goal: Some(g.clone()),
                    });
                }
                ops
            }
            ParsedSessionUpdate::AgentThoughtChunk { text, .. } => {
                if text.is_empty() {
                    return Vec::new();
                }
                let mut ops = Vec::new();
                if let Some(TranscriptEntry::Thought {
                    id,
                    text: existing,
                    completed_at,
                    ..
                }) = self.entries.last_mut()
                {
                    if completed_at.is_none() {
                        existing.push_str(text);
                        let entry_id = id.clone();
                        ops.push(TranscriptDeltaOp::TextAppend {
                            entry_id,
                            field: "text".to_string(),
                            delta: text.clone(),
                            is_streaming: Some(true),
                        });
                        return ops;
                    }
                }
                ops.extend(self.finalize_streaming_tail(now));
                let entry_id = self.next_entry_id("thought");
                let entry = TranscriptEntry::Thought {
                    id: entry_id,
                    timestamp: now.to_string(),
                    text: text.clone(),
                    started_at: now.to_string(),
                    completed_at: None,
                    agent_id: Some(self.header.agent_id.clone()),
                    model_id: self.header.current_model_id.clone(),
                    model_label: self.header.current_model_label.clone(),
                };
                self.entries.push(entry.clone());
                self.header.entry_count = self.entries.len() as u64;
                self.header.activity_state = AgentActivityState::Thinking;
                ops.push(TranscriptDeltaOp::EntryAppend { entry });
                ops
            }
            ParsedSessionUpdate::AgentMessageChunk {
                text, message_id, ..
            } => {
                if text.is_empty() {
                    return Vec::new();
                }
                let mut ops = Vec::new();
                if let Some(TranscriptEntry::AssistantMessage {
                    id,
                    text: existing,
                    is_streaming,
                    message_id: existing_msg_id,
                    ..
                }) = self.entries.last_mut()
                {
                    let same_msg = match (existing_msg_id.as_deref(), message_id.as_deref()) {
                        (Some(a), Some(b)) => a == b,
                        _ => true,
                    };
                    if *is_streaming && same_msg {
                        existing.push_str(text);
                        if existing_msg_id.is_none() && message_id.is_some() {
                            *existing_msg_id = message_id.clone();
                        }
                        let entry_id = id.clone();
                        ops.push(TranscriptDeltaOp::TextAppend {
                            entry_id,
                            field: "text".to_string(),
                            delta: text.clone(),
                            is_streaming: Some(true),
                        });
                        return ops;
                    }
                }
                ops.extend(self.finalize_streaming_tail(now));
                let entry_id = self.next_entry_id("msg");
                let entry = TranscriptEntry::AssistantMessage {
                    id: entry_id,
                    timestamp: now.to_string(),
                    text: text.clone(),
                    is_streaming: true,
                    message_id: message_id.clone(),
                    agent_id: Some(self.header.agent_id.clone()),
                    model_id: self.header.current_model_id.clone(),
                    model_label: self.header.current_model_label.clone(),
                    turn_usage: None,
                    turn_duration_ms: None,
                };
                self.entries.push(entry.clone());
                self.header.entry_count = self.entries.len() as u64;
                self.header.activity_state = AgentActivityState::Talking;
                ops.push(TranscriptDeltaOp::EntryAppend { entry });
                ops
            }
            ParsedSessionUpdate::ToolCall {
                tool_call_id,
                title,
                kind,
                status,
                locations,
                content,
                raw_input,
                raw_output,
                ..
            } => {
                let mut ops = self.finalize_streaming_tail(now);
                // If a tool call with the same ID already exists, patch it instead of duplicating.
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
                }) = self.find_tool_call_mut(tool_call_id)
                {
                    *cur_title = title.clone();
                    if kind.is_some() {
                        *cur_kind = kind.clone();
                    }
                    *cur_status = *status;
                    if !locations.is_empty() {
                        *cur_locs = locations.clone();
                    }
                    if !content.is_empty() {
                        *cur_content = content.clone();
                    }
                    if raw_input.is_some() {
                        *cur_in = raw_input.clone();
                    }
                    if raw_output.is_some() {
                        *cur_out = raw_output.clone();
                    }
                    let entry_id = id.clone();
                    ops.push(TranscriptDeltaOp::ToolCallPatch {
                        entry_id,
                        tool_call_id: tool_call_id.clone(),
                        title: Some(title.clone()),
                        kind: kind.clone(),
                        status: Some(*status),
                        locations: (!locations.is_empty()).then(|| locations.clone()),
                        content: (!content.is_empty()).then(|| content.clone()),
                        raw_input: raw_input.clone(),
                        raw_output: raw_output.clone(),
                        terminal_output_delta: None,
                        terminal_meta_id: None,
                        terminal_exit_code: None,
                    });
                    return ops;
                }

                let entry_id = self.next_entry_id("tool");
                let entry = TranscriptEntry::ToolCall {
                    id: entry_id,
                    timestamp: now.to_string(),
                    tool_call_id: tool_call_id.clone(),
                    title: title.clone(),
                    kind: kind.clone(),
                    status: *status,
                    locations: locations.clone(),
                    content: content.clone(),
                    raw_input: raw_input.clone(),
                    raw_output: raw_output.clone(),
                    agent_id: Some(self.header.agent_id.clone()),
                };
                self.entries.push(entry.clone());
                self.header.entry_count = self.entries.len() as u64;
                self.header.activity_state = AgentActivityState::Working;
                ops.push(TranscriptDeltaOp::EntryAppend { entry });
                ops
            }
            ParsedSessionUpdate::ToolCallUpdate {
                tool_call_id,
                title,
                kind,
                status,
                locations,
                content,
                raw_input,
                raw_output,
                terminal_meta_id,
                terminal_output_delta,
                terminal_exit_code,
                ..
            } => {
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
                }) = self.find_tool_call_mut(tool_call_id)
                {
                    if let Some(t) = title {
                        *cur_title = t.clone();
                    }
                    if let Some(k) = kind {
                        *cur_kind = Some(k.clone());
                    }
                    if let Some(st) = status {
                        *cur_status = *st;
                    }
                    if let Some(locs) = locations {
                        *cur_locs = locs.clone();
                    }
                    if let Some(cnt) = content {
                        *cur_content = cnt.clone();
                    }
                    if let Some(ri) = raw_input {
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
                            *terminal_exit_code,
                        );
                    }
                    let entry_id = id.clone();
                    return vec![TranscriptDeltaOp::ToolCallPatch {
                        entry_id,
                        tool_call_id: tool_call_id.clone(),
                        title: title.clone(),
                        kind: kind.clone(),
                        status: *status,
                        locations: locations.clone(),
                        content: content.clone(),
                        raw_input: raw_input.clone(),
                        raw_output: raw_output.clone(),
                        terminal_output_delta: terminal_output_delta.clone(),
                        terminal_meta_id: terminal_meta_id.clone(),
                        terminal_exit_code: *terminal_exit_code,
                    }];
                }

                // Synthesize a ToolCall entry if an update arrives before initial `tool_call`.
                let mut ops = self.finalize_streaming_tail(now);
                let mut initial_content = content.clone().unwrap_or_default();
                if terminal_output_delta.is_some() || terminal_exit_code.is_some() {
                    apply_terminal_meta_to_content(
                        &mut initial_content,
                        terminal_meta_id.as_deref().unwrap_or(tool_call_id),
                        terminal_output_delta.as_deref(),
                        *terminal_exit_code,
                    );
                }
                let entry_id = self.next_entry_id("tool");
                let entry = TranscriptEntry::ToolCall {
                    id: entry_id,
                    timestamp: now.to_string(),
                    tool_call_id: tool_call_id.clone(),
                    title: title.clone().unwrap_or_else(|| "Tool call".to_string()),
                    kind: kind.clone(),
                    status: status.unwrap_or(ToolCallStatus::InProgress),
                    locations: locations.clone().unwrap_or_default(),
                    content: initial_content,
                    raw_input: raw_input.clone(),
                    raw_output: raw_output.clone(),
                    agent_id: Some(self.header.agent_id.clone()),
                };
                self.entries.push(entry.clone());
                self.header.entry_count = self.entries.len() as u64;
                ops.push(TranscriptDeltaOp::EntryAppend { entry });
                ops
            }
            ParsedSessionUpdate::Plan { entries } => {
                self.plan = entries.clone();
                vec![TranscriptDeltaOp::PlanReplace {
                    entries: entries.clone(),
                }]
            }
            ParsedSessionUpdate::ConfigOptionUpdate { config_options } => {
                self.merge_config_options(config_options);
                vec![TranscriptDeltaOp::ConfigOptionsReplace {
                    config_options: self.config_options.clone(),
                }]
            }
            ParsedSessionUpdate::CurrentModeUpdate { current_mode_id } => {
                self.header.current_mode_id = Some(current_mode_id.clone());
                for opt in &mut self.config_options {
                    if opt.category.as_deref() == Some("mode") || opt.id == "mode" {
                        opt.current_value = current_mode_id.clone();
                    }
                }
                vec![TranscriptDeltaOp::ConfigOptionsReplace {
                    config_options: self.config_options.clone(),
                }]
            }
            ParsedSessionUpdate::GoalUpdate { goal } => {
                self.goal = Some(goal.clone());
                vec![TranscriptDeltaOp::GoalUpdate {
                    goal: Some(goal.clone()),
                }]
            }
            ParsedSessionUpdate::SubagentActivity {
                description,
                is_active,
                ..
            } => {
                if let Some(goal) = self.goal.as_mut() {
                    goal.active_subagent = if *is_active {
                        description.clone()
                    } else {
                        None
                    };
                    return vec![TranscriptDeltaOp::GoalUpdate {
                        goal: Some(goal.clone()),
                    }];
                }
                Vec::new()
            }
            ParsedSessionUpdate::TurnCompleted {
                stop_reason,
                elapsed_ms,
                usage,
                ..
            } => {
                let mut ops = self.finalize_streaming_tail(now);
                self.turn_stop_reasons.push(*stop_reason);
                if let Some(u) = usage {
                    self.usage.last_turn_usage = Some(u.clone());
                    ops.push(TranscriptDeltaOp::UsageUpdate {
                        usage: self.usage.clone(),
                    });
                }
                if let Some(TranscriptEntry::AssistantMessage {
                    turn_usage,
                    turn_duration_ms,
                    ..
                }) = self.entries.last_mut()
                {
                    if usage.is_some() {
                        *turn_usage = usage.clone();
                    }
                    if elapsed_ms.is_some() {
                        *turn_duration_ms = *elapsed_ms;
                    }
                }
                ops
            }
            ParsedSessionUpdate::StateUpdate { .. } => Vec::new(),
            ParsedSessionUpdate::Unknown { update_type, .. } => {
                self.unknown_updates_ignored.push(update_type.clone());
                Vec::new()
            }
        }
    }

    /// Finalizes a completed `session/prompt` turn, settling all unresolved foreground
    /// entries while preserving detached background tool calls in `background_tool_ids`.
    pub fn apply_turn_result(
        &mut self,
        result: &SessionPromptResult,
        now: &str,
        turn_duration_ms: Option<u64>,
    ) -> Vec<TranscriptDeltaOp> {
        let empty = std::collections::BTreeSet::new();
        self.apply_turn_result_with_background(result, now, turn_duration_ms, &empty)
    }

    pub fn apply_turn_result_with_background(
        &mut self,
        result: &SessionPromptResult,
        now: &str,
        turn_duration_ms: Option<u64>,
        background_tool_ids: &std::collections::BTreeSet<String>,
    ) -> Vec<TranscriptDeltaOp> {
        let tool_terminal_status = if result.stop_reason == StopReason::Cancelled {
            ToolCallStatus::Failed
        } else {
            ToolCallStatus::Completed
        };
        let mut ops =
            self.finalize_open_entries_excluding(now, tool_terminal_status, background_tool_ids);
        self.turn_stop_reasons.push(result.stop_reason);
        if let Some(usage) = &result.usage {
            self.usage.last_turn_usage = Some(usage.clone());
            ops.push(TranscriptDeltaOp::UsageUpdate {
                usage: self.usage.clone(),
            });
        }
        if let Some(TranscriptEntry::AssistantMessage {
            id,
            turn_usage,
            turn_duration_ms: dur,
            ..
        }) = self.entries.last_mut()
        {
            if result.usage.is_some() {
                *turn_usage = result.usage.clone();
            }
            if turn_duration_ms.is_some() {
                *dur = turn_duration_ms;
            }
            if result.usage.is_some() || turn_duration_ms.is_some() {
                ops.push(TranscriptDeltaOp::EntryFinalize {
                    entry_id: id.clone(),
                    completed_at: Some(now.to_string()),
                    is_streaming: false,
                    exit_code: None,
                    duration_ms: None,
                    turn_usage: result.usage.clone(),
                    turn_duration_ms,
                });
            }
        }
        self.header.status = SessionStatus::Idle;
        self.header.activity_state = match result.stop_reason {
            StopReason::Cancelled => AgentActivityState::Idle,
            _ => AgentActivityState::Done,
        };
        self.header.updated_at = Some(now.to_string());
        ops.push(TranscriptDeltaOp::StatusUpdate {
            status: self.header.status,
            activity_state: self.header.activity_state,
            detail: None,
            last_stop_reason: Some(result.stop_reason),
        });
        ops
    }

    /// Marks any open streaming thought or assistant message at the tail of `entries` complete.
    pub fn finalize_streaming_tail(&mut self, now: &str) -> Vec<TranscriptDeltaOp> {
        let mut ops = Vec::new();
        match self.entries.last_mut() {
            Some(TranscriptEntry::Thought {
                id, completed_at, ..
            }) if completed_at.is_none() => {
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
            Some(TranscriptEntry::AssistantMessage {
                id, is_streaming, ..
            }) if *is_streaming => {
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
            _ => {}
        }
        ops
    }

    /// Closes every lingering streaming thought / assistant message and settles
    /// any unresolved `pending` / `in_progress` tool calls to `tool_terminal_status`.
    ///
    /// Called on turn completion, cancellation, error, and unexpected agent disconnect
    /// so async background commands whose ACP provider omits a final `tool_call_update`
    /// never remain permanently stuck in `in_progress` across snapshots.
    pub fn finalize_all_open_entries(
        &mut self,
        now: &str,
        tool_terminal_status: ToolCallStatus,
    ) -> Vec<TranscriptDeltaOp> {
        let empty = std::collections::BTreeSet::new();
        self.finalize_open_entries_excluding(now, tool_terminal_status, &empty)
    }

    /// Closes open streaming thoughts/messages and settles unresolved foreground
    /// `pending`/`in_progress` tool calls while excluding detached `background_tool_ids`.
    pub fn finalize_open_entries_excluding(
        &mut self,
        now: &str,
        tool_terminal_status: ToolCallStatus,
        excluded_tool_ids: &std::collections::BTreeSet<String>,
    ) -> Vec<TranscriptDeltaOp> {
        let mut ops = Vec::new();
        for entry in &mut self.entries {
            match entry {
                TranscriptEntry::Thought {
                    id, completed_at, ..
                } if completed_at.is_none() => {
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
                TranscriptEntry::AssistantMessage {
                    id, is_streaming, ..
                } if *is_streaming => {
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
                TranscriptEntry::ToolCall {
                    id,
                    tool_call_id,
                    status,
                    ..
                } if matches!(status, ToolCallStatus::Pending | ToolCallStatus::InProgress)
                    && !excluded_tool_ids.contains(tool_call_id) =>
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

    fn find_tool_call_mut(&mut self, tool_call_id: &str) -> Option<&mut TranscriptEntry> {
        self.entries.iter_mut().rev().find(|entry| {
            matches!(
                entry,
                TranscriptEntry::ToolCall {
                    tool_call_id: id,
                    ..
                } if id == tool_call_id
            )
        })
    }

    fn merge_config_options(&mut self, incoming: &[ConfigOption]) {
        for opt in incoming {
            if let Some(existing) = self.config_options.iter_mut().find(|o| o.id == opt.id) {
                *existing = opt.clone();
            } else {
                self.config_options.push(opt.clone());
            }
        }
        self.refresh_header_config_fields();
    }

    pub fn refresh_header_config_fields(&mut self) {
        for opt in &self.config_options {
            let cat = opt.category.as_deref().unwrap_or("");
            if cat == "model" || opt.id == "model" {
                self.header.current_model_id = Some(opt.current_value.clone());
                self.header.current_model_label = opt
                    .options
                    .iter()
                    .find(|c| c.value == opt.current_value)
                    .map(|c| c.name.clone())
                    .or_else(|| Some(opt.current_value.clone()));
            } else if cat == "thought_level"
                || matches!(
                    opt.id.as_str(),
                    "thought_level" | "reasoning_effort" | "thinking_level"
                )
            {
                self.header.current_thought_level_label = Some(opt.current_value.clone());
            } else if cat == "mode" || opt.id == "mode" {
                self.header.current_mode_id = Some(opt.current_value.clone());
            }
        }
    }
}

fn apply_terminal_meta_to_content(
    content: &mut Vec<ToolCallContent>,
    terminal_id: &str,
    output_delta: Option<&str>,
    exit_code: Option<i32>,
) {
    if let Some(ToolCallContent::Terminal {
        output,
        exit_code: ec,
        ..
    }) = content.iter_mut().find(|c| {
        matches!(
            c,
            ToolCallContent::Terminal {
                terminal_id: id,
                ..
            } if id == terminal_id
        )
    }) {
        if let Some(delta) = output_delta {
            output.get_or_insert_with(String::new).push_str(delta);
        }
        if exit_code.is_some() {
            *ec = exit_code;
        }
        return;
    }

    content.push(ToolCallContent::Terminal {
        terminal_id: terminal_id.to_string(),
        command: None,
        output: output_delta.map(ToString::to_string),
        exit_code,
    });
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

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use serde_json::Value;

    use super::*;
    use crate::acp::{
        parse_session_update, ContentBlock, GrokAskUserQuestionParams, InitializeResult,
        JsonRpcFrame, SessionUpdateNotification,
    };

    fn fixtures_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("spec")
            .join("fixtures")
    }

    #[test]
    fn golden_conformance_agy_session_fixture() {
        let ndjson = std::fs::read_to_string(fixtures_dir().join("agy_session.ndjson"))
            .expect("read agy_session.ndjson");
        let expected: Value = serde_json::from_str(
            &std::fs::read_to_string(fixtures_dir().join("agy_session.expected.json"))
                .expect("read agy_session.expected.json"),
        )
        .expect("parse expected json");

        let frames: Vec<JsonRpcFrame> = ndjson
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).expect("valid frame"))
            .collect();

        // Frame 0: initialize result.
        let init: InitializeResult =
            serde_json::from_value(frames[0].result.clone().unwrap()).expect("init");
        assert_eq!(
            init.protocol_version,
            expected["initialize"]["protocolVersion"]
        );
        assert_eq!(
            init.agent_info.as_ref().map(|i| i.name.as_str()),
            expected["initialize"]["agentName"].as_str()
        );
        assert_eq!(
            init.resolved_version(),
            expected["initialize"]["agentVersion"].as_str()
        );
        assert_eq!(
            init.supports_load_session(),
            expected["initialize"]["loadSession"]
        );
        assert_eq!(
            init.supports_logout(),
            expected["initialize"]["supportsLogout"]
        );
        let prompt_caps = init.prompt_capabilities();
        assert_eq!(
            prompt_caps.image,
            expected["initialize"]["promptCapabilities"]["image"]
        );
        assert_eq!(
            prompt_caps.audio,
            expected["initialize"]["promptCapabilities"]["audio"]
        );
        assert_eq!(
            prompt_caps.embedded_context,
            expected["initialize"]["promptCapabilities"]["embeddedContext"]
        );
        for cap_key in ["list", "load", "resume", "close", "fork"] {
            assert_eq!(
                init.has_session_capability(cap_key),
                expected["initialize"]["sessionCapabilities"][cap_key]
            );
        }
        let auth_ids: Vec<&str> = init.auth_methods.iter().map(|a| a.id.as_str()).collect();
        assert_eq!(auth_ids, vec!["oauth-personal", "gemini-api-key"]);

        // Frame 1: session/new result.
        let sess_new: SessionNewResult =
            serde_json::from_value(frames[1].result.clone().unwrap()).expect("session/new");
        let now = "2026-12-11T00:00:00Z";
        let mut state = SessionState::new(
            "local-sess-1",
            Some("node-1".to_string()),
            None,
            "/workspace/polyglot",
            "agy",
            "New Session",
            now,
        );
        state.apply_session_new(&sess_new, now);

        // Frames 2..=13: session/update notifications.
        for frame in &frames[2..=13] {
            let notif: SessionUpdateNotification =
                serde_json::from_value(frame.params.clone().unwrap()).expect("notif");
            let parsed = parse_session_update(&notif.update);
            state.apply_update(&parsed, now);
        }

        // Frames 14..=15: session/prompt results.
        for frame in &frames[14..=15] {
            let prompt_res: SessionPromptResult =
                serde_json::from_value(frame.result.clone().unwrap()).expect("prompt result");
            state.apply_turn_result(&prompt_res, now, None);
        }

        let exp_sess = &expected["session"];
        assert_eq!(
            state.acp_session_id.as_deref(),
            exp_sess["acpSessionId"].as_str()
        );
        assert_eq!(state.header.title, exp_sess["title"].as_str().unwrap());
        assert_eq!(
            state.header.active_tier_label.as_deref(),
            exp_sess["activeTierLabel"].as_str()
        );
        assert_eq!(
            state.header.current_model_id.as_deref(),
            exp_sess["currentModelId"].as_str()
        );
        assert_eq!(
            state.header.current_model_label.as_deref(),
            exp_sess["currentModelLabel"].as_str()
        );
        assert_eq!(
            state.header.current_thought_level_label.as_deref(),
            exp_sess["currentThoughtLevel"].as_str()
        );
        assert_eq!(
            state.header.current_mode_id.as_deref(),
            exp_sess["currentModeId"].as_str()
        );

        let cmd_names: Vec<&str> = state
            .available_commands
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(cmd_names, vec!["goal", "compact", "plan"]);

        assert_eq!(state.usage.context_used, exp_sess["usage"]["contextUsed"]);
        assert_eq!(state.usage.context_size, exp_sess["usage"]["contextSize"]);
        let turn_u = state.usage.last_turn_usage.as_ref().expect("turn usage");
        assert_eq!(turn_u.input_tokens, Some(17843));
        assert_eq!(turn_u.output_tokens, Some(117));
        assert_eq!(turn_u.cached_read_tokens, Some(13021));
        assert_eq!(turn_u.cached_write_tokens, Some(0));
        assert_eq!(turn_u.thought_tokens, Some(79));
        assert_eq!(turn_u.total_tokens, Some(30981));

        assert_eq!(state.plan.len(), 2);
        assert_eq!(state.plan[0].content, "Inspect README.md");
        assert_eq!(state.plan[0].status, "completed");
        assert_eq!(state.plan[0].priority.as_deref(), Some("high"));
        assert_eq!(state.plan[1].content, "Reply with heading");
        assert_eq!(state.plan[1].status, "in_progress");

        assert_eq!(state.entries.len(), 3);
        match &state.entries[0] {
            TranscriptEntry::Thought { text, .. } => {
                assert_eq!(text, "Let me read README.md first.");
            }
            other => panic!("expected Thought, got {other:?}"),
        }
        match &state.entries[1] {
            TranscriptEntry::ToolCall {
                tool_call_id,
                title,
                kind,
                status,
                locations,
                content,
                ..
            } => {
                assert_eq!(tool_call_id, "call_57770969653891953");
                assert_eq!(title, "File /workspace/polyglot/README.md");
                assert_eq!(kind.as_deref(), Some("read"));
                assert_eq!(*status, ToolCallStatus::Completed);
                assert_eq!(locations.len(), 1);
                assert_eq!(locations[0].path, "/workspace/polyglot/README.md");
                match &content[0] {
                    ToolCallContent::Content {
                        content: ContentBlock::Text { text },
                    } => assert_eq!(text, "1: # Polyglot"),
                    other => panic!("expected text content block, got {other:?}"),
                }
            }
            other => panic!("expected ToolCall, got {other:?}"),
        }
        match &state.entries[2] {
            TranscriptEntry::AssistantMessage {
                text, is_streaming, ..
            } => {
                assert_eq!(text, "The heading is `# Polyglot`.");
                assert!(!is_streaming);
            }
            other => panic!("expected AssistantMessage, got {other:?}"),
        }

        assert_eq!(state.unknown_updates_ignored, vec!["future_agent_update"]);
        assert_eq!(
            state.turn_stop_reasons,
            vec![StopReason::EndTurn, StopReason::Cancelled]
        );
    }

    #[test]
    fn golden_conformance_extensions_stream_fixture() {
        let ndjson = std::fs::read_to_string(fixtures_dir().join("extensions_stream.ndjson"))
            .expect("read extensions_stream.ndjson");
        let expected: Value = serde_json::from_str(
            &std::fs::read_to_string(fixtures_dir().join("extensions_stream.expected.json"))
                .expect("read extensions_stream.expected.json"),
        )
        .expect("parse expected json");
        let exp_frames = expected["expectedFrames"].as_array().unwrap();

        let frames: Vec<JsonRpcFrame> = ndjson
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).expect("valid frame"))
            .collect();
        assert_eq!(frames.len(), exp_frames.len());

        for (idx, (frame, exp)) in frames.iter().zip(exp_frames.iter()).enumerate() {
            if frame.is_request() {
                assert_eq!(frame.method.as_deref(), Some("_x.ai/ask_user_question"));
                let ask: GrokAskUserQuestionParams =
                    serde_json::from_value(frame.params.clone().unwrap()).unwrap();
                assert_eq!(exp["kind"], "grok_ask_user_question");
                assert_eq!(ask.session_id.as_deref(), exp["sessionId"].as_str());
                assert_eq!(ask.tool_call_id.as_deref(), exp["toolCallId"].as_str());
                assert_eq!(
                    ask.questions.len() as u64,
                    exp["questionCount"].as_u64().unwrap()
                );
                continue;
            }

            let notif: SessionUpdateNotification =
                serde_json::from_value(frame.params.clone().unwrap()).unwrap();
            assert_eq!(
                notif.session_id,
                exp["sessionId"].as_str().unwrap(),
                "frame {idx}"
            );
            let parsed = parse_session_update(&notif.update);
            let serialized = serde_json::to_value(&parsed).unwrap();
            assert_eq!(serialized["updateKind"], exp["kind"], "frame {idx}");

            match parsed {
                ParsedSessionUpdate::GoalUpdate { goal } => {
                    let eg = &exp["goal"];
                    assert_eq!(
                        serde_json::to_value(goal.status).unwrap(),
                        eg["status"],
                        "frame {idx}"
                    );
                    if let Some(obj) = eg["objective"].as_str() {
                        assert_eq!(goal.objective.as_deref(), Some(obj));
                    }
                    if let Some(phase) = eg["phase"].as_str() {
                        assert_eq!(goal.phase.as_deref(), Some(phase));
                    }
                    if let Some(tu) = eg["tokensUsed"].as_u64() {
                        assert_eq!(goal.tokens_used, Some(tu));
                    }
                    if let Some(tb) = eg["tokenBudget"].as_u64() {
                        assert_eq!(goal.token_budget, Some(tb));
                    }
                    if let Some(sec) = eg["timeUsedSeconds"].as_u64() {
                        assert_eq!(goal.time_used_seconds, Some(sec));
                    }
                    if let Some(reason) = eg["reason"].as_str() {
                        assert_eq!(goal.reason.as_deref(), Some(reason));
                    }
                }
                ParsedSessionUpdate::SubagentActivity {
                    subagent_id,
                    description,
                    is_active,
                    status,
                    tokens_used,
                } => {
                    assert_eq!(subagent_id, exp["subagentId"].as_str().unwrap());
                    assert_eq!(is_active, exp["isActive"].as_bool().unwrap());
                    if let Some(d) = exp["description"].as_str() {
                        assert_eq!(description.as_deref(), Some(d));
                    }
                    if let Some(st) = exp["status"].as_str() {
                        assert_eq!(status.as_deref(), Some(st));
                    }
                    if let Some(tu) = exp["tokensUsed"].as_u64() {
                        assert_eq!(tokens_used, Some(tu));
                    }
                }
                ParsedSessionUpdate::TurnCompleted {
                    prompt_id,
                    stop_reason,
                    elapsed_ms,
                    usage,
                } => {
                    assert_eq!(prompt_id.as_deref(), exp["promptId"].as_str());
                    assert_eq!(
                        serde_json::to_value(stop_reason).unwrap(),
                        exp["stopReason"]
                    );
                    assert_eq!(elapsed_ms, exp["elapsedMs"].as_u64());
                    let u = usage.expect("usage");
                    assert_eq!(u.input_tokens, Some(327602));
                    assert_eq!(u.output_tokens, Some(2072));
                    assert_eq!(u.cached_read_tokens, Some(280832));
                    assert_eq!(u.cached_write_tokens, Some(128));
                    assert_eq!(u.thought_tokens, Some(1264));
                    assert_eq!(u.total_tokens, Some(329674));
                }
                ParsedSessionUpdate::AgentMessageChunk {
                    text,
                    message_id,
                    phase,
                } => {
                    assert_eq!(text, exp["text"].as_str().unwrap());
                    assert_eq!(message_id.as_deref(), exp["messageId"].as_str());
                    assert_eq!(phase.as_deref(), exp["phase"].as_str());
                }
                ParsedSessionUpdate::ToolCallUpdate {
                    tool_call_id,
                    status,
                    terminal_meta_id,
                    terminal_output_delta,
                    terminal_exit_code,
                    ..
                } => {
                    assert_eq!(tool_call_id, exp["toolCallId"].as_str().unwrap());
                    assert_eq!(
                        serde_json::to_value(status.unwrap()).unwrap(),
                        exp["status"]
                    );
                    assert_eq!(terminal_meta_id.as_deref(), exp["terminalMetaId"].as_str());
                    if let Some(d) = exp["terminalOutputDelta"].as_str() {
                        assert_eq!(terminal_output_delta.as_deref(), Some(d));
                    }
                    if let Some(ec) = exp["terminalExitCode"].as_i64() {
                        assert_eq!(terminal_exit_code, Some(ec as i32));
                    }
                }
                ParsedSessionUpdate::SessionInfoUpdate {
                    title,
                    thread_status,
                    goal,
                } => {
                    assert_eq!(title.as_deref(), exp["title"].as_str());
                    assert_eq!(thread_status.as_deref(), exp["threadStatus"].as_str());
                    let g = goal.expect("goal");
                    assert_eq!(g.objective.as_deref(), exp["goal"]["objective"].as_str());
                    assert_eq!(g.tokens_used, exp["goal"]["tokensUsed"].as_u64());
                    assert_eq!(g.token_budget, exp["goal"]["tokenBudget"].as_u64());
                }
                other => panic!("unexpected frame {idx}: {other:?}"),
            }
        }
    }

    #[test]
    fn parses_tool_call_status_aliases_and_infers_terminal_exit_status() {
        let done_update = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "tc_alias_1",
            "status": "done"
        }));
        assert!(matches!(
            done_update,
            ParsedSessionUpdate::ToolCallUpdate {
                status: Some(ToolCallStatus::Completed),
                ..
            }
        ));

        let cancelled_update = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "tc_alias_2",
            "status": "cancelled"
        }));
        assert!(matches!(
            cancelled_update,
            ParsedSessionUpdate::ToolCallUpdate {
                status: Some(ToolCallStatus::Failed),
                ..
            }
        ));

        let term_exit_update = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "tc_term_1",
            "_meta": { "terminal_exit": { "terminal_id": "term_1", "exit_code": 0 } }
        }));
        assert!(matches!(
            term_exit_update,
            ParsedSessionUpdate::ToolCallUpdate {
                status: Some(ToolCallStatus::Completed),
                terminal_exit_code: Some(0),
                ..
            }
        ));
    }

    #[test]
    fn apply_turn_result_settles_lingering_in_progress_tool_calls() {
        let now = "2026-12-14T16:50:00Z";
        let mut state = SessionState::new("s_bg", None, None, "/repo", "agy", "Test", now);
        state.apply_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "bg_cmd_1".to_string(),
                title: "hostname".to_string(),
                kind: Some("execute".to_string()),
                status: ToolCallStatus::InProgress,
                locations: vec![],
                content: vec![],
                raw_input: None,
                raw_output: None,
                is_background_meta: false,
            },
            now,
        );
        state.apply_update(
            &ParsedSessionUpdate::AgentMessageChunk {
                text: "All done!".to_string(),
                message_id: None,
                phase: None,
            },
            now,
        );

        let ops = state.apply_turn_result(
            &SessionPromptResult {
                stop_reason: StopReason::EndTurn,
                usage: None,
                meta: None,
            },
            now,
            Some(1200),
        );

        assert!(ops.iter().any(|op| matches!(
            op,
            TranscriptDeltaOp::ToolCallPatch {
                tool_call_id,
                status: Some(ToolCallStatus::Completed),
                ..
            } if tool_call_id == "bg_cmd_1"
        )));
        assert!(ops.iter().any(|op| matches!(
            op,
            TranscriptDeltaOp::EntryFinalize {
                is_streaming: false,
                ..
            }
        )));
        assert!(matches!(
            &state.entries[0],
            TranscriptEntry::ToolCall {
                status: ToolCallStatus::Completed,
                ..
            }
        ));
        assert!(matches!(
            &state.entries[1],
            TranscriptEntry::AssistantMessage {
                is_streaming: false,
                ..
            }
        ));

        // Cancelled turn settles unresolved tool calls as Failed.
        state.apply_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "bg_cmd_2".to_string(),
                title: "sleep 60".to_string(),
                kind: Some("execute".to_string()),
                status: ToolCallStatus::InProgress,
                locations: vec![],
                content: vec![],
                raw_input: None,
                raw_output: None,
                is_background_meta: false,
            },
            now,
        );
        state.apply_turn_result(
            &SessionPromptResult {
                stop_reason: StopReason::Cancelled,
                usage: None,
                meta: None,
            },
            now,
            Some(500),
        );
        assert!(matches!(
            state.entries.last(),
            Some(TranscriptEntry::ToolCall {
                status: ToolCallStatus::Failed,
                ..
            })
        ));
    }

    #[test]
    fn apply_session_new_extracts_model_from_models_field_when_config_options_empty() {
        let now = "2026-12-15T07:00:00Z";
        let mut state = SessionState::new(
            "sess-models-fallback",
            None,
            None,
            "/repo",
            "codex",
            "Test",
            now,
        );
        let res = SessionNewResult {
            session_id: "acp-codex-1".to_string(),
            models: Some(serde_json::json!({
                "currentModelId": "gpt-5-codex",
                "availableModels": [
                    { "modelId": "gpt-5-codex", "name": "6.2 Sol" }
                ]
            })),
            modes: None,
            config_options: vec![],
            meta: None,
        };
        state.apply_session_new(&res, now);
        assert_eq!(
            state.header.current_model_id.as_deref(),
            Some("gpt-5-codex")
        );
        assert_eq!(state.header.current_model_label.as_deref(), Some("6.2 Sol"));
    }

    #[test]
    fn golden_conformance_grouped_config_options_fixture() {
        let dir = fixtures_dir();
        let raw = std::fs::read_to_string(dir.join("grouped_config_options.ndjson"))
            .expect("grouped_config_options.ndjson");
        let expected: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(dir.join("grouped_config_options.expected.json"))
                .expect("grouped_config_options.expected.json"),
        )
        .expect("valid expected JSON");

        let frames: Vec<JsonRpcFrame> = raw
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).expect("valid JSON-RPC frame"))
            .collect();
        assert_eq!(frames.len(), 3);

        let sess_new: SessionNewResult =
            serde_json::from_value(frames[1].result.clone().unwrap()).expect("session/new");
        let now = "2026-12-16T00:00:00Z";
        let mut state = SessionState::new(
            "local-grouped-1",
            None,
            None,
            "/workspace/demo",
            "custom-grouped",
            "Grouped Test",
            now,
        );
        state.apply_session_new(&sess_new, now);

        let exp_new = &expected["afterSessionNew"];
        assert_eq!(
            state.acp_session_id.as_deref(),
            exp_new["acpSessionId"].as_str()
        );
        assert_eq!(
            state.header.current_model_id.as_deref(),
            exp_new["currentModelId"].as_str()
        );
        assert_eq!(
            state.header.current_model_label.as_deref(),
            exp_new["currentModelLabel"].as_str()
        );
        assert_eq!(
            state.header.current_thought_level_label.as_deref(),
            exp_new["currentThoughtLevel"].as_str()
        );
        let exp_opts = exp_new["configOptions"].as_array().unwrap();
        assert_eq!(state.config_options.len(), exp_opts.len());
        for (actual, exp) in state.config_options.iter().zip(exp_opts.iter()) {
            assert_eq!(actual.id, exp["id"].as_str().unwrap());
            let exp_choices = exp["options"].as_array().unwrap();
            assert_eq!(actual.options.len(), exp_choices.len());
            for (ac, ec) in actual.options.iter().zip(exp_choices.iter()) {
                assert_eq!(ac.value, ec["value"].as_str().unwrap());
                assert_eq!(ac.name, ec["name"].as_str().unwrap());
                assert_eq!(ac.group.as_deref(), ec["group"].as_str());
            }
        }

        let notif: SessionUpdateNotification =
            serde_json::from_value(frames[2].params.clone().unwrap()).expect("notif");
        let parsed = parse_session_update(&notif.update);
        state.apply_update(&parsed, now);

        let exp_upd = &expected["afterConfigUpdate"];
        assert_eq!(
            state.header.current_model_id.as_deref(),
            exp_upd["currentModelId"].as_str()
        );
        assert_eq!(
            state.header.current_model_label.as_deref(),
            exp_upd["currentModelLabel"].as_str()
        );
        let model_opt = state
            .config_options
            .iter()
            .find(|o| o.id == "model")
            .expect("model config option");
        let exp_model_choices = exp_upd["modelOptions"].as_array().unwrap();
        assert_eq!(model_opt.options.len(), exp_model_choices.len());
        for (ac, ec) in model_opt.options.iter().zip(exp_model_choices.iter()) {
            assert_eq!(ac.value, ec["value"].as_str().unwrap());
            assert_eq!(ac.name, ec["name"].as_str().unwrap());
            assert_eq!(ac.group.as_deref(), ec["group"].as_str());
        }
    }

    #[test]
    fn placeholder_title_derives_first_prompt_and_upgrades_on_session_info_update() {
        let now = "2026-12-16T08:00:00Z";
        assert!(is_placeholder_title("Untitled session"));
        assert!(is_placeholder_title("New Desktop Session"));
        assert!(is_placeholder_title("新建会话"));

        let mut state = SessionState::new(
            "sess-title-flow",
            None,
            None,
            "/workspace/demo",
            "agy",
            "Untitled session",
            now,
        );

        let ops = state.apply_user_prompt(
            "Investigate relay title sync\nmore details",
            now,
            false,
            None,
            None,
            None,
        );
        assert_eq!(state.header.title, "Investigate relay title sync");
        assert!(state.header.custom_title.is_none());
        assert!(ops.iter().any(|op| matches!(
            op,
            TranscriptDeltaOp::TitleUpdate { title } if title == "Investigate relay title sync"
        )));

        // Even if a second prompt is sent before the delayed AI title arrives,
        // the fallback title still upgrades cleanly while custom_title is None.
        state.apply_user_prompt(
            "Also check placeholder parity",
            now,
            false,
            None,
            None,
            None,
        );
        let title_ops = state.apply_update(
            &ParsedSessionUpdate::SessionInfoUpdate {
                title: Some("Fix Remote Title Sync".to_string()),
                thread_status: None,
                goal: None,
            },
            now,
        );
        assert_eq!(state.header.title, "Fix Remote Title Sync");
        assert!(title_ops.iter().any(|op| matches!(
            op,
            TranscriptDeltaOp::TitleUpdate { title } if title == "Fix Remote Title Sync"
        )));

        // Once upgraded (non-fallback) and >1 prompt, subsequent random updates do not overwrite.
        let ignored = state.apply_update(
            &ParsedSessionUpdate::SessionInfoUpdate {
                title: Some("Unrelated Later Title".to_string()),
                thread_status: None,
                goal: None,
            },
            now,
        );
        assert!(ignored.is_empty());
        assert_eq!(state.header.title, "Fix Remote Title Sync");
    }
}
