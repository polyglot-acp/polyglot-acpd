//! Live `SessionDelta` -> `Vec<CatalogSessionDelta>` projection, running-patch emission,
//! and oversized prose chunking within `<= 256 KiB` frames (`ADR 0007 §4.4`).

use crate::hub::{
    bound_catalog_subagents, CatalogDeltaOp, CatalogEntry, CatalogSessionDelta, SessionDelta,
    TextByteSlice, ToolCallKind, TranscriptDeltaOp, TranscriptEntry, MAX_CATALOG_SUBAGENTS,
    MAX_WIRE_PAGE_BYTES,
};

use super::entry_projection::project_queued_prompt;
use super::tag_tracker::CatalogProjectionState;
use super::wire_budget::{binary_search_forward_end, EnvelopeShell};

impl CatalogProjectionState {
    /// Projects a single live [`TranscriptEntry`] into its catalog patch delta op
    /// (`tool_call_patch`, `thought_patch`, or `local_shell_patch`) when flushing a deferred
    /// running-entry throttle marker (`ADR 0007 §4.4`).
    pub fn project_single_running_patch(
        &mut self,
        session_id: &str,
        entry: &TranscriptEntry,
        seq: u64,
    ) -> Option<CatalogDeltaOp> {
        match self.project_entry(session_id, entry, seq) {
            CatalogEntry::ToolCall {
                id,
                tool_call_id,
                title,
                kind,
                status,
                duration_ms,
                changed_files,
                details,
                detail_tag,
                tool_name,
                portal,
                ..
            } => Some(CatalogDeltaOp::ToolCallPatch {
                entry_id: id,
                tool_call_id,
                title: Some(title),
                kind: Some(kind),
                status: Some(status),
                duration_ms,
                changed_files: Some(changed_files),
                details: Some(details),
                detail_tag,
                tool_name,
                portal,
            }),
            CatalogEntry::Thought {
                id,
                completed_at,
                duration_ms,
                details,
                detail_tag,
                ..
            } => Some(CatalogDeltaOp::ThoughtPatch {
                entry_id: id,
                completed_at,
                duration_ms,
                details,
                detail_tag,
            }),
            CatalogEntry::LocalShell {
                id,
                exit_code,
                is_running,
                duration_ms,
                details,
                detail_tag,
                ..
            } => Some(CatalogDeltaOp::LocalShellPatch {
                entry_id: id,
                exit_code,
                is_running: Some(is_running),
                duration_ms,
                details,
                detail_tag,
            }),
            _ => None,
        }
    }

    /// Projects an internal [`SessionDelta`] into one or more strict `<= 256 KiB`
    /// [`CatalogSessionDelta`] frames, using `lookup_entry` to resolve live entry state for
    /// catalog patches (`tool_call_patch`, `thought_patch`, `local_shell_patch`).
    pub fn project_catalog_delta<F>(
        &mut self,
        delta: &SessionDelta,
        shell: &EnvelopeShell,
        mut lookup_entry: F,
    ) -> Vec<CatalogSessionDelta>
    where
        F: FnMut(&str) -> Option<(TranscriptEntry, u64)>,
    {
        let mut raw_ops: Vec<CatalogDeltaOp> = Vec::with_capacity(delta.ops.len());
        let sid = &delta.session_id;

        for op in &delta.ops {
            match op {
                TranscriptDeltaOp::EntryAppend { entry } => {
                    let seq = lookup_entry(entry_id(entry)).map(|(_, s)| s).unwrap_or(0);
                    let cat = self.project_entry(sid, entry, seq);
                    raw_ops.push(CatalogDeltaOp::EntryAppend { entry: cat });
                }
                TranscriptDeltaOp::EntryUpdate {
                    entry_id: eid,
                    entry,
                } => {
                    let seq = lookup_entry(eid).map(|(_, s)| s).unwrap_or(0);
                    let cat = self.project_entry(sid, entry, seq);
                    raw_ops.push(CatalogDeltaOp::EntryUpdate {
                        entry_id: eid.clone(),
                        entry: cat,
                    });
                }
                TranscriptDeltaOp::TextAppend {
                    entry_id: eid,
                    field,
                    delta: chunk,
                    is_streaming,
                } => {
                    if let Some((live_entry, seq)) = lookup_entry(eid) {
                        match &live_entry {
                            TranscriptEntry::Thought { .. } => {
                                if let CatalogEntry::Thought {
                                    completed_at,
                                    duration_ms,
                                    details,
                                    detail_tag,
                                    ..
                                } = self.project_entry(sid, &live_entry, seq)
                                {
                                    raw_ops.push(CatalogDeltaOp::ThoughtPatch {
                                        entry_id: eid.clone(),
                                        completed_at,
                                        duration_ms,
                                        details,
                                        detail_tag,
                                    });
                                }
                            }
                            TranscriptEntry::LocalShell { .. } => {
                                if let CatalogEntry::LocalShell {
                                    exit_code,
                                    is_running,
                                    duration_ms,
                                    details,
                                    detail_tag,
                                    ..
                                } = self.project_entry(sid, &live_entry, seq)
                                {
                                    raw_ops.push(CatalogDeltaOp::LocalShellPatch {
                                        entry_id: eid.clone(),
                                        exit_code,
                                        is_running: Some(is_running),
                                        duration_ms,
                                        details,
                                        detail_tag,
                                    });
                                }
                            }
                            _ => {
                                if field == "text" {
                                    raw_ops.push(CatalogDeltaOp::TextAppend {
                                        entry_id: eid.clone(),
                                        field: "text".to_string(),
                                        delta: chunk.clone(),
                                        is_streaming: *is_streaming,
                                    });
                                }
                            }
                        }
                    } else if field == "text" {
                        raw_ops.push(CatalogDeltaOp::TextAppend {
                            entry_id: eid.clone(),
                            field: "text".to_string(),
                            delta: chunk.clone(),
                            is_streaming: *is_streaming,
                        });
                    }
                }
                TranscriptDeltaOp::EntryFinalize {
                    entry_id: eid,
                    completed_at,
                    is_streaming,
                    exit_code,
                    duration_ms,
                    turn_usage,
                    turn_duration_ms,
                } => {
                    if let Some((live_entry, seq)) = lookup_entry(eid) {
                        match &live_entry {
                            TranscriptEntry::Thought { .. } => {
                                if let CatalogEntry::Thought {
                                    completed_at: comp,
                                    duration_ms: dur,
                                    details,
                                    detail_tag,
                                    ..
                                } = self.project_entry(sid, &live_entry, seq)
                                {
                                    raw_ops.push(CatalogDeltaOp::ThoughtPatch {
                                        entry_id: eid.clone(),
                                        completed_at: comp.or_else(|| completed_at.clone()),
                                        duration_ms: dur.or(*duration_ms),
                                        details,
                                        detail_tag,
                                    });
                                    continue;
                                }
                            }
                            TranscriptEntry::LocalShell { .. } => {
                                if let CatalogEntry::LocalShell {
                                    exit_code: ec,
                                    is_running,
                                    duration_ms: dur,
                                    details,
                                    detail_tag,
                                    ..
                                } = self.project_entry(sid, &live_entry, seq)
                                {
                                    raw_ops.push(CatalogDeltaOp::LocalShellPatch {
                                        entry_id: eid.clone(),
                                        exit_code: ec.or(*exit_code),
                                        is_running: Some(is_running),
                                        duration_ms: dur.or(*duration_ms),
                                        details,
                                        detail_tag,
                                    });
                                    continue;
                                }
                            }
                            _ => {}
                        }
                    }
                    raw_ops.push(CatalogDeltaOp::EntryFinalize {
                        entry_id: eid.clone(),
                        completed_at: completed_at.clone(),
                        is_streaming: Some(*is_streaming),
                        exit_code: *exit_code,
                        duration_ms: *duration_ms,
                        turn_usage: turn_usage.clone(),
                        turn_duration_ms: *turn_duration_ms,
                    });
                }
                TranscriptDeltaOp::ToolCallPatch {
                    entry_id: eid,
                    tool_call_id,
                    title,
                    kind,
                    status,
                    ..
                } => {
                    if let Some((live_entry, seq)) = lookup_entry(eid) {
                        if let CatalogEntry::ToolCall {
                            title: cur_title,
                            kind: cur_kind,
                            status: cur_status,
                            duration_ms,
                            changed_files,
                            details,
                            detail_tag,
                            tool_name,
                            portal,
                            ..
                        } = self.project_entry(sid, &live_entry, seq)
                        {
                            raw_ops.push(CatalogDeltaOp::ToolCallPatch {
                                entry_id: eid.clone(),
                                tool_call_id: tool_call_id.clone(),
                                title: Some(cur_title),
                                kind: Some(cur_kind),
                                status: Some(cur_status),
                                duration_ms,
                                changed_files: Some(changed_files),
                                details: Some(details),
                                detail_tag,
                                tool_name,
                                portal,
                            });
                            continue;
                        }
                    }
                    let fallback_tag = self.next_live_token();
                    raw_ops.push(CatalogDeltaOp::ToolCallPatch {
                        entry_id: eid.clone(),
                        tool_call_id: tool_call_id.clone(),
                        title: title.clone(),
                        kind: kind.as_deref().map(|k| ToolCallKind::from_raw(Some(k))),
                        status: *status,
                        duration_ms: None,
                        changed_files: None,
                        details: None,
                        detail_tag: fallback_tag,
                        tool_name: None,
                        portal: None,
                    });
                }
                TranscriptDeltaOp::PlanReplace { entries } => {
                    raw_ops.push(CatalogDeltaOp::PlanReplace {
                        entries: entries.clone(),
                    });
                }
                TranscriptDeltaOp::GoalUpdate { goal } => {
                    raw_ops.push(CatalogDeltaOp::GoalUpdate { goal: goal.clone() });
                }
                TranscriptDeltaOp::UsageUpdate { usage } => {
                    raw_ops.push(CatalogDeltaOp::UsageUpdate {
                        usage: usage.clone(),
                    });
                }
                TranscriptDeltaOp::ConfigOptionsReplace { config_options } => {
                    raw_ops.push(CatalogDeltaOp::ConfigOptionsReplace {
                        config_options: config_options.clone(),
                    });
                }
                TranscriptDeltaOp::CommandsReplace { commands } => {
                    raw_ops.push(CatalogDeltaOp::CommandsReplace {
                        commands: commands.clone(),
                    });
                }
                TranscriptDeltaOp::StatusUpdate {
                    status,
                    activity_state,
                    detail,
                    last_stop_reason,
                } => {
                    raw_ops.push(CatalogDeltaOp::StatusUpdate {
                        status: *status,
                        activity_state: *activity_state,
                        detail: detail.clone(),
                        last_stop_reason: *last_stop_reason,
                        error: None,
                        recovery_notice: None,
                    });
                }
                TranscriptDeltaOp::TitleUpdate { title } => {
                    raw_ops.push(CatalogDeltaOp::SessionMetaUpdate {
                        title: Some(title.clone()),
                        updated_at: None,
                        active_tier_label: None,
                        agent_id: None,
                        bypass_permissions: None,
                    });
                }
                TranscriptDeltaOp::QueueReplace {
                    queued_prompts,
                    is_paused,
                    pause_reason,
                } => {
                    raw_ops.push(CatalogDeltaOp::QueueReplace {
                        queued_prompts: queued_prompts.iter().map(project_queued_prompt).collect(),
                        is_paused: *is_paused,
                        pause_reason: pause_reason.clone(),
                    });
                }
                TranscriptDeltaOp::SteerStateUpdate {
                    phase,
                    buffered_prompts,
                } => {
                    raw_ops.push(CatalogDeltaOp::SteerStateUpdate {
                        phase: *phase,
                        buffered_prompts: buffered_prompts
                            .iter()
                            .map(project_queued_prompt)
                            .collect(),
                    });
                }
                TranscriptDeltaOp::BackgroundTasksReplace { tasks } => {
                    raw_ops.push(CatalogDeltaOp::BackgroundTasksReplace {
                        tasks: tasks.clone(),
                    });
                }
                TranscriptDeltaOp::SubagentsReplace { subagents } => {
                    let mut bounded = bound_catalog_subagents(subagents, MAX_CATALOG_SUBAGENTS);
                    while !bounded.is_empty() {
                        let probe = CatalogSessionDelta {
                            session_id: sid.to_string(),
                            seq: delta.seq,
                            coalesce_window_ms: delta.coalesce_window_ms,
                            ops: vec![CatalogDeltaOp::SubagentsReplace {
                                subagents: bounded.clone(),
                            }],
                        };
                        if shell.encoded_len(&probe) <= MAX_WIRE_PAGE_BYTES {
                            break;
                        }
                        let next_cap = bounded.len() / 2;
                        bounded = bound_catalog_subagents(&bounded, next_cap);
                    }
                    raw_ops.push(CatalogDeltaOp::SubagentsReplace { subagents: bounded });
                }
                TranscriptDeltaOp::MainlineReset {
                    anchor_entry_id,
                    previous_epoch,
                    mainline_epoch,
                    detached_entry_ids,
                    detached_branch_ids,
                    unlanded_branch_ids,
                } => {
                    raw_ops.push(CatalogDeltaOp::MainlineReset {
                        anchor_entry_id: anchor_entry_id.clone(),
                        previous_epoch: *previous_epoch,
                        mainline_epoch: *mainline_epoch,
                        detached_entry_ids: detached_entry_ids.clone(),
                        detached_branch_ids: detached_branch_ids.clone(),
                        unlanded_branch_ids: unlanded_branch_ids.clone(),
                    });
                }
                TranscriptDeltaOp::MainlineUndoReset {
                    restored_epoch,
                    mainline_epoch,
                    restored_entry_ids,
                    restored_branch_ids,
                } => {
                    raw_ops.push(CatalogDeltaOp::MainlineUndoReset {
                        restored_epoch: *restored_epoch,
                        mainline_epoch: *mainline_epoch,
                        restored_entry_ids: restored_entry_ids.clone(),
                        restored_branch_ids: restored_branch_ids.clone(),
                    });
                }
                TranscriptDeltaOp::SideBranchesReplace { side_branches } => {
                    raw_ops.push(CatalogDeltaOp::SideBranchesReplace {
                        side_branches: side_branches.clone(),
                    });
                }
                TranscriptDeltaOp::BranchHandlesReplace { branch_handles } => {
                    raw_ops.push(CatalogDeltaOp::BranchHandlesReplace {
                        branch_handles: branch_handles.clone(),
                    });
                }
                // Host-persistence-only affinity maps are not transmitted in catalog deltas.
                TranscriptDeltaOp::AffinitiesReplace { .. } => {}
            }
        }

        if raw_ops.is_empty() {
            return Vec::new();
        }

        // Expand any oversized single prose op (`EntryAppend` / `TextAppend`) into `<= 256 KiB` chunks.
        let mut expanded_ops: Vec<CatalogDeltaOp> = Vec::with_capacity(raw_ops.len());
        for op in raw_ops {
            expand_oversized_delta_op(delta, shell, op, &mut expanded_ops);
        }

        // Pack `expanded_ops` into one or more `<= 256 KiB` `CatalogSessionDelta` frames.
        let mut batches: Vec<CatalogSessionDelta> = Vec::new();
        let mut current: Vec<CatalogDeltaOp> = Vec::new();
        for op in expanded_ops {
            let mut trial = current.clone();
            trial.push(op.clone());
            let probe = CatalogSessionDelta {
                session_id: delta.session_id.clone(),
                seq: delta.seq,
                coalesce_window_ms: delta.coalesce_window_ms,
                ops: trial,
            };
            if shell.encoded_len(&probe) <= MAX_WIRE_PAGE_BYTES || current.is_empty() {
                current.push(op);
            } else {
                batches.push(CatalogSessionDelta {
                    session_id: delta.session_id.clone(),
                    seq: delta.seq,
                    coalesce_window_ms: delta.coalesce_window_ms,
                    ops: std::mem::take(&mut current),
                });
                current.push(op);
            }
        }
        if !current.is_empty() {
            batches.push(CatalogSessionDelta {
                session_id: delta.session_id.clone(),
                seq: delta.seq,
                coalesce_window_ms: delta.coalesce_window_ms,
                ops: current,
            });
        }
        batches
    }
}

fn entry_id(entry: &TranscriptEntry) -> &str {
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

/// Expands a single oversized prose `EntryAppend`, `EntryUpdate`, or `TextAppend` op into `<= 256 KiB` ops.
fn expand_oversized_delta_op(
    delta: &SessionDelta,
    shell: &EnvelopeShell,
    op: CatalogDeltaOp,
    out: &mut Vec<CatalogDeltaOp>,
) {
    let fits_single = |cand_op: &CatalogDeltaOp| -> bool {
        let probe = CatalogSessionDelta {
            session_id: delta.session_id.clone(),
            seq: delta.seq,
            coalesce_window_ms: delta.coalesce_window_ms,
            ops: vec![cand_op.clone()],
        };
        shell.encoded_len(&probe) <= MAX_WIRE_PAGE_BYTES
    };

    if fits_single(&op) {
        out.push(op);
        return;
    }

    let split_entry_prose = |mut entry: CatalogEntry,
                             wrap: &dyn Fn(CatalogEntry) -> CatalogDeltaOp,
                             out: &mut Vec<CatalogDeltaOp>| {
        let (full_text, field_name): (String, &'static str) = match &entry {
            CatalogEntry::UserPrompt { text, .. } | CatalogEntry::AssistantMessage { text, .. } => {
                (text.clone(), "text")
            }
            CatalogEntry::Compaction {
                summary: Some(s), ..
            }
            | CatalogEntry::ChildCompletion {
                summary: Some(s), ..
            } => (s.clone(), "summary"),
            _ => {
                out.push(wrap(entry));
                return;
            }
        };
        let eid = entry.id().to_string();
        let is_streaming = match &entry {
            CatalogEntry::AssistantMessage { is_streaming, .. } => Some(*is_streaming),
            _ => None,
        };
        let set_head = |e: &mut CatalogEntry, head: &str, total_bytes: u64, is_complete: bool| {
            let head_slice = TextByteSlice {
                offset_bytes: 0,
                length_bytes: head.len() as u64,
                total_bytes,
                is_complete,
            };
            match e {
                CatalogEntry::UserPrompt {
                    text, text_slice, ..
                }
                | CatalogEntry::AssistantMessage {
                    text, text_slice, ..
                } => {
                    *text = head.to_string();
                    *text_slice = head_slice;
                }
                CatalogEntry::Compaction {
                    summary,
                    summary_slice,
                    ..
                }
                | CatalogEntry::ChildCompletion {
                    summary,
                    summary_slice,
                    ..
                } => {
                    *summary = Some(head.to_string());
                    *summary_slice = Some(head_slice);
                }
                _ => {}
            }
        };

        let supports_text_append = field_name == "text";
        if let Some((first_end, _)) = binary_search_forward_end(&full_text, 0, |end_idx, _| {
            let mut probe_entry = entry.clone();
            let head = &full_text[..end_idx];
            let total = if supports_text_append {
                head.len() as u64
            } else {
                full_text.len() as u64
            };
            set_head(&mut probe_entry, head, total, supports_text_append);
            fits_single(&wrap(probe_entry))
        }) {
            let head = &full_text[..first_end];
            let total = if supports_text_append {
                head.len() as u64
            } else {
                full_text.len() as u64
            };
            set_head(&mut entry, head, total, supports_text_append);
            out.push(wrap(entry));
            if supports_text_append {
                let mut off = first_end;
                while off < full_text.len() {
                    let Some((next_end, _)) =
                        binary_search_forward_end(&full_text, off, |end_idx, _| {
                            fits_single(&CatalogDeltaOp::TextAppend {
                                entry_id: eid.clone(),
                                field: "text".to_string(),
                                delta: full_text[off..end_idx].to_string(),
                                is_streaming,
                            })
                        })
                    else {
                        break;
                    };
                    out.push(CatalogDeltaOp::TextAppend {
                        entry_id: eid.clone(),
                        field: "text".to_string(),
                        delta: full_text[off..next_end].to_string(),
                        is_streaming,
                    });
                    off = next_end;
                }
            }
        } else {
            out.push(wrap(entry));
        }
    };

    match op {
        CatalogDeltaOp::EntryAppend { entry } => {
            split_entry_prose(entry, &|e| CatalogDeltaOp::EntryAppend { entry: e }, out);
        }
        CatalogDeltaOp::EntryUpdate { entry_id, entry } => {
            split_entry_prose(
                entry,
                &|e| CatalogDeltaOp::EntryUpdate {
                    entry_id: entry_id.clone(),
                    entry: e,
                },
                out,
            );
        }
        CatalogDeltaOp::TextAppend {
            entry_id,
            field,
            delta: full_chunk,
            is_streaming,
        } => {
            let mut off = 0usize;
            while off < full_chunk.len() {
                let Some((next_end, _)) =
                    binary_search_forward_end(&full_chunk, off, |end_idx, _| {
                        fits_single(&CatalogDeltaOp::TextAppend {
                            entry_id: entry_id.clone(),
                            field: field.clone(),
                            delta: full_chunk[off..end_idx].to_string(),
                            is_streaming,
                        })
                    })
                else {
                    break;
                };
                out.push(CatalogDeltaOp::TextAppend {
                    entry_id: entry_id.clone(),
                    field: field.clone(),
                    delta: full_chunk[off..next_end].to_string(),
                    is_streaming,
                });
                off = next_end;
            }
        }
        other => out.push(other),
    }
}
