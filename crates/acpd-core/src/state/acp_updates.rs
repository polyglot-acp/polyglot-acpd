//! ACP stream update and turn settlement reduction methods for [`SessionState`].

use crate::acp::{
    CompactionStatus, CompactionTrigger, ConfigOption, ParsedSessionUpdate, SessionNewResult,
    SessionPromptResult, StopReason, TokenUsage, ToolCallContent, ToolCallStatus,
};
use crate::hub::{
    bound_tool_raw_input, AgentActivityState, SessionStatus, TranscriptDeltaOp, TranscriptEntry,
};
use crate::provider::{AgentConfigSlot, ConfigSlotsConfig, ProviderManifest};

use super::telemetry::{compute_cache_breakdown, SettledTurnTelemetry};
use super::{
    derive_prompt_fallback_title, entry_branch_id, entry_is_detached, is_placeholder_title,
    is_polluted_handoff_title, SessionState,
};

impl SessionState {
    /// Applies a `session/new`, `session/resume`, or `session/load` result using default slot and
    /// tier lookup rules.
    pub fn apply_session_new(
        &mut self,
        result: &SessionNewResult,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        self.apply_session_new_with_manifest(result, None, now)
    }

    /// Applies a `session/new`, `session/resume`, or `session/load` result using the provider's
    /// [`ProviderManifest`] for tier metadata extraction and config-slot resolution.
    pub fn apply_session_new_with_manifest(
        &mut self,
        result: &SessionNewResult,
        manifest: Option<&ProviderManifest>,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        let slots = manifest
            .map(|m| &m.config_slots)
            .unwrap_or_else(|| ConfigSlotsConfig::standard_defaults());
        let mut ops = Vec::new();
        if !result.session_id.is_empty() {
            self.acp_session_id = Some(result.session_id.clone());
        }
        self.header.is_connected = true;
        self.header.is_cold_restored = false;
        if self.header.updated_at.is_none() {
            self.header.updated_at = Some(now.to_string());
        }
        let tier = manifest.map_or_else(|| result.tier_name(), |m| m.extract_tier_name(result));
        if let Some(tier) = tier {
            self.header.active_tier_label = Some(tier);
        }
        let mut has_model_config_option = false;
        if !result.config_options.is_empty() {
            has_model_config_option = slots
                .find_option(&result.config_options, AgentConfigSlot::Model)
                .is_some();
            self.merge_config_options_with_slots(&result.config_options, slots);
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

    /// Applies one parsed ACP update and returns the resulting normalized delta ops.
    pub fn apply_update(
        &mut self,
        update: &ParsedSessionUpdate,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        self.apply_update_with_slots(update, ConfigSlotsConfig::standard_defaults(), now)
    }

    /// Applies one parsed ACP update using provider-declared config slot matchers.
    // Legacy complexity (41/25); split during follow-up refactor.
    #[allow(clippy::cognitive_complexity)]
    pub fn apply_update_with_slots(
        &mut self,
        update: &ParsedSessionUpdate,
        slots: &ConfigSlotsConfig,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        // Only conversational content updates advance `header.updated_at`; control-plane
        // metadata/config/usage syncs preserve the existing timestamp.
        match update {
            ParsedSessionUpdate::AvailableCommandsUpdate { commands } => {
                self.available_commands = commands.clone();
                vec![TranscriptDeltaOp::CommandsReplace {
                    commands: commands.clone(),
                }]
            }
            ParsedSessionUpdate::UsageUpdate {
                used,
                size,
                cost_amount,
                cost_currency,
                effective_limit,
                ..
            } => {
                self.usage.context_used = *used;
                self.usage.context_usage_pending_refresh = false;
                if *size > 0 {
                    self.usage.context_size = *size;
                }
                if cost_amount.is_some() {
                    self.usage.cost_amount = *cost_amount;
                }
                if cost_currency.is_some() {
                    self.usage.cost_currency = cost_currency.clone();
                }
                if effective_limit.is_some() {
                    self.usage.effective_compact_limit = *effective_limit;
                }
                vec![TranscriptDeltaOp::UsageUpdate {
                    usage: self.usage.clone(),
                }]
            }
            ParsedSessionUpdate::CompactionUpdate {
                compaction_id,
                status,
                trigger,
                summary,
                tokens_before,
                tokens_after,
                error,
            } => {
                self.header.updated_at = Some(now.to_string());
                self.apply_compaction_transition(
                    compaction_id.as_deref(),
                    *status,
                    *trigger,
                    summary.clone(),
                    *tokens_before,
                    *tokens_after,
                    error.clone(),
                    now,
                )
            }
            ParsedSessionUpdate::CompactionSummaryChunk {
                compaction_id,
                text,
            } => {
                if !text.is_empty() {
                    self.header.updated_at = Some(now.to_string());
                }
                self.apply_compaction_summary_chunk(compaction_id.as_deref(), text, now)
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
                self.header.updated_at = Some(now.to_string());
                let mut ops = Vec::new();
                if let Some(TranscriptEntry::Thought {
                    id,
                    text: existing,
                    completed_at,
                    ..
                }) = self.last_active_streaming_entry_mut()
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
                    branch_id: None,
                    detached: false,
                    detached_at_epoch: None,
                };
                self.entries.push(entry.clone());
                self.refresh_branch_header_fields();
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
                self.header.updated_at = Some(now.to_string());
                let mut ops = Vec::new();
                if let Some(TranscriptEntry::AssistantMessage {
                    id,
                    text: existing,
                    is_streaming,
                    message_id: existing_msg_id,
                    ..
                }) = self.last_active_streaming_entry_mut()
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
                    branch_id: None,
                    detached: false,
                    detached_at_epoch: None,
                    summary_of_branch_id: None,
                    landed_by: None,
                    merge_group_id: None,
                    landed_trace: Vec::new(),
                };
                self.entries.push(entry.clone());
                self.refresh_branch_header_fields();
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
                self.header.updated_at = Some(now.to_string());
                let mut ops = self.finalize_streaming_tail(now);
                let bounded_raw_input = bound_tool_raw_input(raw_input.as_ref());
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
                    if bounded_raw_input.is_some() {
                        *cur_in = bounded_raw_input.clone();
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
                        raw_input: bounded_raw_input,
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
                    raw_input: bounded_raw_input,
                    raw_output: raw_output.clone(),
                    agent_id: Some(self.header.agent_id.clone()),
                    branch_id: None,
                    detached: false,
                    detached_at_epoch: None,
                };
                self.entries.push(entry.clone());
                self.refresh_branch_header_fields();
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
                        raw_input: bounded_raw_input,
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
                    raw_input: bounded_raw_input,
                    raw_output: raw_output.clone(),
                    agent_id: Some(self.header.agent_id.clone()),
                    branch_id: None,
                    detached: false,
                    detached_at_epoch: None,
                };
                self.entries.push(entry.clone());
                self.refresh_branch_header_fields();
                ops.push(TranscriptDeltaOp::EntryAppend { entry });
                ops
            }
            ParsedSessionUpdate::Plan { entries } => {
                self.header.updated_at = Some(now.to_string());
                self.plan = entries.clone();
                vec![TranscriptDeltaOp::PlanReplace {
                    entries: entries.clone(),
                }]
            }
            ParsedSessionUpdate::ConfigOptionUpdate { config_options } => {
                self.merge_config_options_with_slots(config_options, slots);
                vec![TranscriptDeltaOp::ConfigOptionsReplace {
                    config_options: self.config_options.clone(),
                }]
            }
            ParsedSessionUpdate::CurrentModeUpdate { current_mode_id } => {
                self.header.current_mode_id = Some(current_mode_id.clone());
                for opt in &mut self.config_options {
                    if slots.matches_option(opt, AgentConfigSlot::Mode) {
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
                self.header.updated_at = Some(now.to_string());
                let mut ops = self.finalize_streaming_tail(now);
                let finalized_assistant_id = self.last_finalized_assistant_id(&ops);
                self.turn_stop_reasons.push(*stop_reason);
                if let Some(u) = usage {
                    self.usage.last_turn_usage = Some(u.clone());
                    self.apply_usage_cache_rollup(u);
                    ops.push(TranscriptDeltaOp::UsageUpdate {
                        usage: self.usage.clone(),
                    });
                }
                let target_assistant = match finalized_assistant_id.as_deref() {
                    Some(eid) => self.find_active_mainline_assistant_by_id_mut(eid),
                    None => self.last_active_mainline_entry_mut(),
                };
                let mut completed_assistant_id = None;
                if let Some(TranscriptEntry::AssistantMessage {
                    id,
                    turn_usage,
                    turn_duration_ms,
                    ..
                }) = target_assistant
                {
                    completed_assistant_id = Some(id.clone());
                    if usage.is_some() {
                        *turn_usage = usage.clone();
                    }
                    if elapsed_ms.is_some() {
                        *turn_duration_ms = *elapsed_ms;
                    }
                }
                if completed_assistant_id.is_some() {
                    self.last_turn_completed_assistant_id = completed_assistant_id;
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
        let finalized_assistant_id = self
            .last_finalized_assistant_id(&ops)
            .or_else(|| self.last_turn_completed_assistant_id.take());
        self.last_turn_completed_assistant_id = None;
        self.turn_stop_reasons.push(result.stop_reason);
        if let Some(usage) = &result.usage {
            self.usage.last_turn_usage = Some(usage.clone());
            self.apply_usage_cache_rollup(usage);
            ops.push(TranscriptDeltaOp::UsageUpdate {
                usage: self.usage.clone(),
            });
        }
        let target_assistant = match finalized_assistant_id.as_deref() {
            Some(eid) => self.find_active_mainline_assistant_by_id_mut(eid),
            None => self.last_active_mainline_entry_mut(),
        };
        if let Some(TranscriptEntry::AssistantMessage {
            id,
            turn_usage,
            turn_duration_ms: dur,
            ..
        }) = target_assistant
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

    /// Marks any open streaming thought or assistant message at the tail of active mainline complete.
    pub fn finalize_streaming_tail(&mut self, now: &str) -> Vec<TranscriptDeltaOp> {
        let mut ops = Vec::new();
        match self.last_active_streaming_entry_mut() {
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
    /// any unresolved `pending` / `in_progress` tool calls on mainline to `tool_terminal_status`.
    ///
    /// Side-branch entries (`branch_id.is_some()`) are strictly isolated and untouched so
    /// parallel branches continue streaming cleanly across mainline turn boundaries.
    pub fn finalize_all_open_entries(
        &mut self,
        now: &str,
        tool_terminal_status: ToolCallStatus,
    ) -> Vec<TranscriptDeltaOp> {
        self.last_turn_completed_assistant_id = None;
        let empty = std::collections::BTreeSet::new();
        self.finalize_open_entries_excluding(now, tool_terminal_status, &empty)
    }

    /// Closes open mainline streaming thoughts/messages and settles unresolved foreground
    /// mainline `pending`/`in_progress` tool calls while excluding detached `background_tool_ids`
    /// and leaving all side-branch entries untouched.
    pub fn finalize_open_entries_excluding(
        &mut self,
        now: &str,
        tool_terminal_status: ToolCallStatus,
        excluded_tool_ids: &std::collections::BTreeSet<String>,
    ) -> Vec<TranscriptDeltaOp> {
        let mut ops = Vec::new();
        for entry in &mut self.entries {
            if entry_is_detached(entry) || entry_branch_id(entry).is_some() {
                continue;
            }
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
                TranscriptEntry::Compaction {
                    id,
                    status,
                    tokens_before,
                    tokens_after,
                    error,
                    ..
                } if *status == CompactionStatus::InProgress => {
                    if tool_terminal_status == ToolCallStatus::Failed {
                        *status = CompactionStatus::Failed;
                        if error.is_none() {
                            *error = Some("Compaction interrupted before completion.".to_string());
                        }
                    } else {
                        *status = CompactionStatus::Completed;
                        if tokens_after.is_none()
                            && self.usage.context_used > 0
                            && tokens_before.map_or(true, |before| self.usage.context_used < before)
                        {
                            *tokens_after = Some(self.usage.context_used);
                        }
                    }
                    let entry_id = id.clone();
                    let updated = entry.clone();
                    ops.push(TranscriptDeltaOp::EntryUpdate {
                        entry_id,
                        entry: updated,
                    });
                }
                _ => {}
            }
        }
        if self.usage.compaction_in_progress {
            self.usage.compaction_in_progress = false;
            ops.push(TranscriptDeltaOp::UsageUpdate {
                usage: self.usage.clone(),
            });
        }
        ops
    }

    fn last_active_mainline_entry_mut(&mut self) -> Option<&mut TranscriptEntry> {
        self.entries
            .iter_mut()
            .rev()
            .find(|e| !entry_is_detached(e) && entry_branch_id(e).is_none())
    }

    /// Returns the most recent active mainline entry excluding asynchronous
    /// [`TranscriptEntry::ChildCompletion`] markers so a child settling mid-turn never
    /// splits or orphans an actively streaming `Thought` or `AssistantMessage`.
    fn last_active_streaming_entry_mut(&mut self) -> Option<&mut TranscriptEntry> {
        self.entries.iter_mut().rev().find(|e| {
            !entry_is_detached(e)
                && entry_branch_id(e).is_none()
                && !matches!(e, TranscriptEntry::ChildCompletion { .. })
        })
    }

    fn find_active_mainline_assistant_by_id_mut(
        &mut self,
        target_id: &str,
    ) -> Option<&mut TranscriptEntry> {
        self.entries.iter_mut().rev().find(|e| {
            !entry_is_detached(e)
                && entry_branch_id(e).is_none()
                && matches!(e, TranscriptEntry::AssistantMessage { id, .. } if id == target_id)
        })
    }

    fn last_finalized_assistant_id(&self, ops: &[TranscriptDeltaOp]) -> Option<String> {
        ops.iter().rev().find_map(|op| match op {
            TranscriptDeltaOp::EntryFinalize { entry_id, .. }
                if self.entries.iter().any(|e| {
                    !entry_is_detached(e)
                        && entry_branch_id(e).is_none()
                        && matches!(e, TranscriptEntry::AssistantMessage { id, .. } if id == entry_id)
                }) =>
            {
                Some(entry_id.clone())
            }
            _ => None,
        })
    }

    fn find_tool_call_mut(&mut self, tool_call_id: &str) -> Option<&mut TranscriptEntry> {
        self.entries.iter_mut().rev().find(|entry| {
            matches!(
                entry,
                TranscriptEntry::ToolCall {
                    tool_call_id: id,
                    branch_id: None,
                    detached: false,
                    ..
                } if id == tool_call_id
            )
        })
    }

    fn merge_config_options_with_slots(
        &mut self,
        incoming: &[ConfigOption],
        slots: &ConfigSlotsConfig,
    ) {
        for opt in incoming {
            if let Some(existing) = self.config_options.iter_mut().find(|o| o.id == opt.id) {
                *existing = opt.clone();
            } else {
                self.config_options.push(opt.clone());
            }
        }
        self.refresh_header_config_fields_with_slots(slots);
    }

    pub fn refresh_header_config_fields(&mut self) {
        self.refresh_header_config_fields_with_slots(ConfigSlotsConfig::standard_defaults());
    }

    pub fn refresh_header_config_fields_with_slots(&mut self, slots: &ConfigSlotsConfig) {
        for opt in &self.config_options {
            if slots.matches_option(opt, AgentConfigSlot::Model) {
                self.header.current_model_id = Some(opt.current_value.clone());
                self.header.current_model_label = opt
                    .options
                    .iter()
                    .find(|c| c.value == opt.current_value)
                    .map(|c| c.name.clone())
                    .or_else(|| Some(opt.current_value.clone()));
            } else if slots.matches_option(opt, AgentConfigSlot::ThoughtLevel) {
                self.header.current_thought_level_label = Some(opt.current_value.clone());
            } else if slots.matches_option(opt, AgentConfigSlot::Mode) {
                self.header.current_mode_id = Some(opt.current_value.clone());
            }
        }
    }

    /// Updates last-turn and cumulative session cache hit ratios from a settled [`TokenUsage`].
    pub fn apply_usage_cache_rollup(&mut self, usage: &TokenUsage) {
        if let Some(breakdown) = compute_cache_breakdown(usage) {
            self.usage.last_turn_cache_hit_ratio = Some(breakdown.hit_ratio);
            self.usage.session_cache_read_tokens = self
                .usage
                .session_cache_read_tokens
                .saturating_add(breakdown.cached_read);
            self.usage.session_prompt_tokens = self
                .usage
                .session_prompt_tokens
                .saturating_add(breakdown.prompt_total);
            if self.usage.session_prompt_tokens > 0 {
                self.usage.session_cache_hit_ratio = Some(
                    (self.usage.session_cache_read_tokens as f64
                        / self.usage.session_prompt_tokens as f64)
                        .clamp(0.0, 1.0),
                );
            }
        } else {
            self.usage.last_turn_cache_hit_ratio = None;
        }
    }

    /// Applies settled segment-level timing & TPS metrics onto `self.usage` and clears `live_tps`.
    pub fn apply_turn_telemetry(&mut self, settled: SettledTurnTelemetry) -> bool {
        let mut changed = self.usage.live_tps.take().is_some();
        if settled.ttft_ms.is_some() {
            self.usage.last_turn_ttft_ms = settled.ttft_ms;
            changed = true;
        }
        if settled.generation_ms.is_some() {
            self.usage.last_turn_generation_ms = settled.generation_ms;
            changed = true;
        }
        if settled.settled_tps.is_some() {
            self.usage.last_turn_tps = settled.settled_tps;
            changed = true;
        }
        changed
    }

    /// Applies a compaction lifecycle transition (upstream `compaction_update` or synthetic
    /// `session.compact` pass), updating the in-progress entry or appending a new boundary entry.
    ///
    /// When `status` is `None` (official ACP incremental patch semantics), an existing entry
    /// retains its current status while new entries default to `CompactionStatus::InProgress`.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_compaction_transition(
        &mut self,
        compaction_id: Option<&str>,
        status: Option<CompactionStatus>,
        trigger: CompactionTrigger,
        summary: Option<String>,
        tokens_before: Option<u64>,
        tokens_after: Option<u64>,
        error: Option<String>,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        let mut ops = self.finalize_streaming_tail(now);
        // Match by explicit ID first; if absent, reconcile onto an active in-progress compaction
        // milestone (so upstream `compactionId` merges cleanly into a synthetic `session.compact` pass).
        let target_idx = compaction_id
            .and_then(|cid| {
                self.entries.iter().rposition(|e| {
                    !entry_is_detached(e)
                        && entry_branch_id(e).is_none()
                        && matches!(e, TranscriptEntry::Compaction { id, .. } if id == cid)
                })
            })
            .or_else(|| {
                self.entries.iter().rposition(|e| {
                    !entry_is_detached(e)
                        && entry_branch_id(e).is_none()
                        && matches!(
                            e,
                            TranscriptEntry::Compaction {
                                status: CompactionStatus::InProgress,
                                ..
                            }
                        )
                })
            });

        let resolved_status = if let Some(idx) = target_idx {
            let existing_status = match self.entries.get(idx) {
                Some(TranscriptEntry::Compaction { status: cur, .. }) => *cur,
                _ => CompactionStatus::InProgress,
            };
            let next_status = status.unwrap_or(existing_status);
            if let Some(TranscriptEntry::Compaction {
                id,
                status: cur_status,
                trigger: cur_trigger,
                summary: cur_summary,
                tokens_before: cur_before,
                tokens_after: cur_after,
                error: cur_error,
                ..
            }) = self.entries.get_mut(idx)
            {
                *cur_status = next_status;
                if trigger != CompactionTrigger::Unknown {
                    *cur_trigger = trigger;
                }
                if summary.is_some() {
                    *cur_summary = summary;
                }
                if tokens_before.is_some() {
                    *cur_before = tokens_before;
                }
                if tokens_after.is_some() {
                    *cur_after = tokens_after;
                }
                if error.is_some() {
                    *cur_error = error;
                }
                let entry_id = id.clone();
                let updated = self.entries[idx].clone();
                ops.push(TranscriptDeltaOp::EntryUpdate {
                    entry_id,
                    entry: updated,
                });
            }
            next_status
        } else {
            let next_status = status.unwrap_or(CompactionStatus::InProgress);
            let entry_id = compaction_id
                .map(ToString::to_string)
                .unwrap_or_else(|| self.next_entry_id("compact"));
            let entry = TranscriptEntry::Compaction {
                id: entry_id,
                timestamp: now.to_string(),
                status: next_status,
                trigger,
                summary,
                tokens_before: tokens_before
                    .or_else(|| (self.usage.context_used > 0).then_some(self.usage.context_used)),
                tokens_after,
                error,
                branch_id: None,
                detached: false,
                detached_at_epoch: None,
            };
            self.entries.push(entry.clone());
            self.refresh_branch_header_fields();
            ops.push(TranscriptDeltaOp::EntryAppend { entry });
            next_status
        };

        let next_in_progress = resolved_status == CompactionStatus::InProgress;
        let usage_changed = self.usage.compaction_in_progress != next_in_progress
            || tokens_after.is_some_and(|after| after != self.usage.context_used);
        self.usage.compaction_in_progress = next_in_progress;
        if let Some(after) = tokens_after {
            self.usage.context_used = after;
            self.usage.context_usage_pending_refresh = false;
        }
        if usage_changed {
            ops.push(TranscriptDeltaOp::UsageUpdate {
                usage: self.usage.clone(),
            });
        }
        ops
    }

    /// Appends incremental summary text from an ACP `compaction_summary_chunk` notification
    /// onto the matching (or latest in-progress) compaction milestone (`ADR 0004 v2`).
    pub fn apply_compaction_summary_chunk(
        &mut self,
        compaction_id: Option<&str>,
        text: &str,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        if text.is_empty() {
            return Vec::new();
        }
        let target_idx = compaction_id
            .and_then(|cid| {
                self.entries.iter().rposition(|e| {
                    !entry_is_detached(e)
                        && entry_branch_id(e).is_none()
                        && matches!(e, TranscriptEntry::Compaction { id, .. } if id == cid)
                })
            })
            .or_else(|| {
                self.entries.iter().rposition(|e| {
                    !entry_is_detached(e)
                        && entry_branch_id(e).is_none()
                        && matches!(
                            e,
                            TranscriptEntry::Compaction {
                                status: CompactionStatus::InProgress,
                                ..
                            }
                        )
                })
            });

        if let Some(idx) = target_idx {
            if let Some(TranscriptEntry::Compaction { id, summary, .. }) = self.entries.get_mut(idx)
            {
                let buf = summary.get_or_insert_with(String::new);
                buf.push_str(text);
                let entry_id = id.clone();
                let updated = self.entries[idx].clone();
                return vec![TranscriptDeltaOp::EntryUpdate {
                    entry_id,
                    entry: updated,
                }];
            }
        }

        let mut ops = self.finalize_streaming_tail(now);
        let entry_id = compaction_id
            .map(ToString::to_string)
            .unwrap_or_else(|| self.next_entry_id("compact"));
        let entry = TranscriptEntry::Compaction {
            id: entry_id,
            timestamp: now.to_string(),
            status: CompactionStatus::InProgress,
            trigger: CompactionTrigger::Unknown,
            summary: Some(text.to_string()),
            tokens_before: (self.usage.context_used > 0).then_some(self.usage.context_used),
            tokens_after: None,
            error: None,
            branch_id: None,
            detached: false,
            detached_at_epoch: None,
        };
        self.entries.push(entry.clone());
        self.refresh_branch_header_fields();
        ops.push(TranscriptDeltaOp::EntryAppend { entry });
        if !self.usage.compaction_in_progress {
            self.usage.compaction_in_progress = true;
            ops.push(TranscriptDeltaOp::UsageUpdate {
                usage: self.usage.clone(),
            });
        }
        ops
    }
}

pub(super) fn apply_terminal_meta_to_content(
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
