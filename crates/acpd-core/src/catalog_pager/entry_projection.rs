//! Pure transcript-entry, landed-trace, branch-peek, and queued-prompt catalog projection
//! (`ADR 0007 §4.2`).

use crate::acp::ToolCallStatus;
use crate::hub::{
    CatalogEntry, CatalogQueuedPromptItem, CatalogSessionBranchPeekResult, LandedTraceCatalogEntry,
    QueuedPromptRecord, TextByteSlice, ToolCallKind, TranscriptEntry,
};

use super::detail_extract::{
    extract_local_shell_parts, extract_thought_parts, extract_tool_call_parts,
};
use super::detail_part::summarize_parts;
use super::diff_summary::extract_changed_files;
use super::portal::{extract_canonical_tool_name, project_session_portal};
use super::tag_tracker::CatalogProjectionState;

impl CatalogProjectionState {
    /// Projects a single [`TranscriptEntry`] at sequence `seq` into its strict [`CatalogEntry`].
    pub fn project_entry(
        &mut self,
        session_id: &str,
        entry: &TranscriptEntry,
        seq: u64,
    ) -> CatalogEntry {
        match entry {
            TranscriptEntry::UserPrompt {
                id,
                timestamp,
                text,
                attachments,
                invoked_skill_label,
                compat_notice,
                is_steered,
                source_session_id,
                source_session_title,
                delegation_depth,
                branch_id,
                detached,
                detached_at_epoch,
                turn_meta,
                ..
            } => CatalogEntry::UserPrompt {
                id: id.clone(),
                seq,
                timestamp: timestamp.clone(),
                text: text.clone(),
                text_slice: TextByteSlice::full(text),
                attachments: attachments.clone(),
                invoked_skill_label: invoked_skill_label.clone(),
                compat_notice: compat_notice.clone(),
                is_steered: *is_steered,
                source_session_id: source_session_id.clone(),
                source_session_title: source_session_title.clone(),
                delegation_depth: *delegation_depth,
                branch_id: branch_id.clone(),
                detached: *detached,
                detached_at_epoch: *detached_at_epoch,
                turn_meta: turn_meta.clone(),
            },
            TranscriptEntry::AssistantMessage {
                id,
                timestamp,
                text,
                is_streaming,
                message_id,
                agent_id,
                model_id,
                model_label,
                turn_usage,
                turn_duration_ms,
                branch_id,
                subagent_id,
                detached,
                detached_at_epoch,
                summary_of_branch_id,
                landed_by,
                merge_group_id,
                landed_trace,
                turn_meta,
            } => {
                let catalog_trace = landed_trace
                    .iter()
                    .enumerate()
                    .filter_map(|(t_idx, trace_item)| {
                        self.project_landed_trace_entry(session_id, id, trace_item, t_idx as u64)
                    })
                    .collect();
                CatalogEntry::AssistantMessage {
                    id: id.clone(),
                    seq,
                    timestamp: timestamp.clone(),
                    text: text.clone(),
                    text_slice: TextByteSlice::full(text),
                    is_streaming: *is_streaming,
                    message_id: message_id.clone(),
                    agent_id: agent_id.clone(),
                    model_id: model_id.clone(),
                    model_label: model_label.clone(),
                    turn_usage: turn_usage.clone(),
                    turn_duration_ms: *turn_duration_ms,
                    branch_id: branch_id.clone(),
                    subagent_id: subagent_id.clone(),
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
                    summary_of_branch_id: summary_of_branch_id.clone(),
                    landed_by: *landed_by,
                    merge_group_id: merge_group_id.clone(),
                    landed_trace: catalog_trace,
                    turn_meta: turn_meta.clone(),
                }
            }
            TranscriptEntry::ToolCall {
                id,
                timestamp,
                tool_call_id,
                title,
                kind,
                status,
                content,
                raw_input,
                raw_output,
                agent_id,
                branch_id,
                subagent_id,
                detached,
                detached_at_epoch,
                turn_meta,
                ..
            } => {
                let key = format!("{session_id}/{id}");
                let is_running =
                    matches!(status, ToolCallStatus::Pending | ToolCallStatus::InProgress);
                let extracted = extract_tool_call_parts(
                    session_id,
                    id,
                    None,
                    raw_input.as_ref(),
                    raw_output.as_ref(),
                    content,
                );
                let (detail_tag, _) = self.resolve_tags(&key, is_running, &extracted);
                let details = summarize_parts(&extracted);
                let changed_files = extract_changed_files(content);
                let tool_name = extract_canonical_tool_name(raw_input.as_ref(), title);
                let portal = project_session_portal(
                    tool_name.as_deref(),
                    *status,
                    raw_input.as_ref(),
                    raw_output.as_ref(),
                );
                CatalogEntry::ToolCall {
                    id: id.clone(),
                    seq,
                    timestamp: timestamp.clone(),
                    tool_call_id: tool_call_id.clone(),
                    title: title.clone(),
                    kind: ToolCallKind::from_raw(kind.as_deref()),
                    status: *status,
                    duration_ms: None,
                    changed_files,
                    details,
                    detail_tag,
                    agent_id: agent_id.clone(),
                    tool_name,
                    portal,
                    branch_id: branch_id.clone(),
                    subagent_id: subagent_id.clone(),
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
                    turn_meta: turn_meta.clone(),
                }
            }
            TranscriptEntry::Thought {
                id,
                timestamp,
                text,
                started_at,
                completed_at,
                agent_id,
                model_id,
                model_label,
                branch_id,
                subagent_id,
                detached,
                detached_at_epoch,
                turn_meta,
            } => {
                let key = format!("{session_id}/{id}");
                let is_running = completed_at.is_none();
                let extracted = extract_thought_parts(text);
                let (detail_tag, _) = self.resolve_tags(&key, is_running, &extracted);
                let details = summarize_parts(&extracted);
                let duration_ms = compute_duration_ms(started_at, completed_at.as_deref());
                CatalogEntry::Thought {
                    id: id.clone(),
                    seq,
                    timestamp: timestamp.clone(),
                    started_at: started_at.clone(),
                    completed_at: completed_at.clone(),
                    duration_ms,
                    details,
                    detail_tag,
                    agent_id: agent_id.clone(),
                    model_id: model_id.clone(),
                    model_label: model_label.clone(),
                    branch_id: branch_id.clone(),
                    subagent_id: subagent_id.clone(),
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
                    turn_meta: turn_meta.clone(),
                }
            }
            TranscriptEntry::LocalShell {
                id,
                timestamp,
                command,
                working_directory,
                stdout,
                stderr,
                exit_code,
                is_running,
                shared_with_agent,
                context_delivered,
                duration_ms,
                branch_id,
                detached,
                detached_at_epoch,
            } => {
                let key = format!("{session_id}/{id}");
                let extracted = extract_local_shell_parts(stdout, stderr);
                let (detail_tag, _) = self.resolve_tags(&key, *is_running, &extracted);
                let details = summarize_parts(&extracted);
                CatalogEntry::LocalShell {
                    id: id.clone(),
                    seq,
                    timestamp: timestamp.clone(),
                    command: command.clone(),
                    working_directory: working_directory.clone(),
                    exit_code: *exit_code,
                    is_running: *is_running,
                    duration_ms: *duration_ms,
                    shared_with_agent: *shared_with_agent,
                    context_delivered: *context_delivered,
                    details,
                    detail_tag,
                    branch_id: branch_id.clone(),
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
                }
            }
            TranscriptEntry::ProviderHandoff {
                id,
                timestamp,
                from_agent_id,
                to_agent_id,
                to_agent_name,
                to_model_label,
                summary_note,
                branch_id,
                detached,
                detached_at_epoch,
            } => CatalogEntry::ProviderHandoff {
                id: id.clone(),
                seq,
                timestamp: timestamp.clone(),
                from_agent_id: from_agent_id.clone(),
                to_agent_id: to_agent_id.clone(),
                to_agent_name: to_agent_name.clone(),
                to_model_label: to_model_label.clone(),
                summary_note: summary_note.clone(),
                branch_id: branch_id.clone(),
                detached: *detached,
                detached_at_epoch: *detached_at_epoch,
            },
            TranscriptEntry::Compaction {
                id,
                timestamp,
                status,
                trigger,
                summary,
                tokens_before,
                tokens_after,
                error,
                branch_id,
                detached,
                detached_at_epoch,
            } => CatalogEntry::Compaction {
                id: id.clone(),
                seq,
                timestamp: timestamp.clone(),
                status: *status,
                trigger: *trigger,
                summary: summary.clone(),
                summary_slice: summary.as_deref().map(TextByteSlice::full),
                tokens_before: *tokens_before,
                tokens_after: *tokens_after,
                error: error.clone(),
                branch_id: branch_id.clone(),
                detached: *detached,
                detached_at_epoch: *detached_at_epoch,
            },
            TranscriptEntry::ChildCompletion {
                id,
                timestamp,
                child_session_id,
                child_title,
                source_node_id,
                status,
                summary,
                error,
                branch_id,
                detached,
                detached_at_epoch,
            } => CatalogEntry::ChildCompletion {
                id: id.clone(),
                seq,
                timestamp: timestamp.clone(),
                child_session_id: child_session_id.clone(),
                child_title: child_title.clone(),
                source_node_id: source_node_id.clone(),
                status: *status,
                summary: summary.clone(),
                summary_slice: summary.as_deref().map(TextByteSlice::full),
                error: error.clone(),
                branch_id: branch_id.clone(),
                detached: *detached,
                detached_at_epoch: *detached_at_epoch,
            },
        }
    }

    fn project_landed_trace_entry(
        &mut self,
        session_id: &str,
        parent_entry_id: &str,
        trace_entry: &TranscriptEntry,
        seq: u64,
    ) -> Option<LandedTraceCatalogEntry> {
        match trace_entry {
            TranscriptEntry::Thought {
                id,
                timestamp,
                text,
                started_at,
                completed_at,
                agent_id,
                model_id,
                model_label,
                branch_id,
                detached,
                detached_at_epoch,
                ..
            } => {
                let key = format!("{session_id}/{parent_entry_id}/{id}");
                let extracted = extract_thought_parts(text);
                let (detail_tag, _) = self.resolve_tags(&key, false, &extracted);
                let details = summarize_parts(&extracted);
                let duration_ms = compute_duration_ms(started_at, completed_at.as_deref());
                Some(LandedTraceCatalogEntry::Thought {
                    id: id.clone(),
                    seq,
                    timestamp: timestamp.clone(),
                    started_at: started_at.clone(),
                    completed_at: completed_at.clone(),
                    duration_ms,
                    details,
                    detail_tag,
                    agent_id: agent_id.clone(),
                    model_id: model_id.clone(),
                    model_label: model_label.clone(),
                    branch_id: branch_id.clone(),
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
                })
            }
            TranscriptEntry::ToolCall {
                id,
                timestamp,
                tool_call_id,
                title,
                kind,
                status,
                content,
                raw_input,
                raw_output,
                agent_id,
                branch_id,
                detached,
                detached_at_epoch,
                ..
            } => {
                let key = format!("{session_id}/{parent_entry_id}/{id}");
                let extracted = extract_tool_call_parts(
                    session_id,
                    parent_entry_id,
                    Some(id),
                    raw_input.as_ref(),
                    raw_output.as_ref(),
                    content,
                );
                let (detail_tag, _) = self.resolve_tags(&key, false, &extracted);
                let details = summarize_parts(&extracted);
                let changed_files = extract_changed_files(content);
                let tool_name = extract_canonical_tool_name(raw_input.as_ref(), title);
                let portal = project_session_portal(
                    tool_name.as_deref(),
                    *status,
                    raw_input.as_ref(),
                    raw_output.as_ref(),
                );
                Some(LandedTraceCatalogEntry::ToolCall {
                    id: id.clone(),
                    seq,
                    timestamp: timestamp.clone(),
                    tool_call_id: tool_call_id.clone(),
                    title: title.clone(),
                    kind: ToolCallKind::from_raw(kind.as_deref()),
                    status: *status,
                    duration_ms: None,
                    changed_files,
                    details,
                    detail_tag,
                    agent_id: agent_id.clone(),
                    tool_name,
                    portal,
                    branch_id: branch_id.clone(),
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
                })
            }
            _ => None,
        }
    }

    /// Projects a `session.branch.peek.result` payload into strict catalog form (`<= 256 KiB`).
    pub fn project_branch_peek_result(
        &mut self,
        session_id: &str,
        mainline_epoch: u64,
        mainline_delta: &[TranscriptEntry],
        sibling_summaries: Vec<crate::hub::SideBranchSummaryIndex>,
        peer_entries: Option<&[TranscriptEntry]>,
    ) -> CatalogSessionBranchPeekResult {
        let catalog_mainline = mainline_delta
            .iter()
            .enumerate()
            .map(|(idx, e)| self.project_entry(session_id, e, idx as u64))
            .collect();
        let catalog_peer = peer_entries.map(|entries| {
            entries
                .iter()
                .enumerate()
                .map(|(idx, e)| self.project_entry(session_id, e, idx as u64))
                .collect()
        });
        CatalogSessionBranchPeekResult {
            session_id: session_id.to_string(),
            mainline_epoch,
            mainline_delta: catalog_mainline,
            sibling_summaries,
            peer_entries: catalog_peer,
        }
    }
}

pub(super) fn project_queued_prompt(rec: &QueuedPromptRecord) -> CatalogQueuedPromptItem {
    let created_at_ms = rec.created_at_ms.unwrap_or_else(|| {
        rec.created_at
            .as_deref()
            .and_then(|ts| chrono::DateTime::parse_from_rfc3339(ts).ok())
            .and_then(|dt| u64::try_from(dt.timestamp_millis()).ok())
            .unwrap_or(0)
    });
    CatalogQueuedPromptItem {
        id: rec.id.clone(),
        text: rec.text.clone(),
        attachments: rec.attachments.clone(),
        workflow_mode_name: rec.workflow_mode_name.clone(),
        source_session_id: rec.source_session_id.clone(),
        source_session_title: rec.source_session_title.clone(),
        delegation_chain: rec.delegation_chain.clone(),
        config_overrides: rec.config_overrides.clone(),
        restore_config_after_turn: rec.restore_config_after_turn.clone(),
        sender_device_name: rec.sender_device_name.clone(),
        created_at: rec.created_at.clone(),
        created_at_ms,
        is_child_completion_notification: rec.is_child_completion_notification,
        turn_meta: rec
            .turn_meta
            .as_ref()
            .map(crate::hub::HostTurnMeta::sanitize_bounds),
    }
}

fn compute_duration_ms(started_at: &str, completed_at: Option<&str>) -> Option<u64> {
    let end = completed_at?;
    let start_dt = chrono::DateTime::parse_from_rfc3339(started_at).ok()?;
    let end_dt = chrono::DateTime::parse_from_rfc3339(end).ok()?;
    let diff = end_dt.signed_duration_since(start_dt).num_milliseconds();
    u64::try_from(diff.max(0)).ok()
}
