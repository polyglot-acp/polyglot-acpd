//! Unified 256 KiB envelope-inclusive Catalog/Detail projector and paginator (`ADR 0007`).
//!
//! Used exclusively on the `acpd-daemon` network relay boundary while keeping in-process
//! `acpd-ffi` persistence events (`TranscriptEntry`, `SessionSnapshotEvent`, `SessionDelta`)
//! completely untouched.

mod assets;
mod detail_extract;
mod detail_pack;
mod detail_part;
mod diff_summary;
mod portal;
mod tag_tracker;
mod wire_budget;

pub use assets::{dedup_raw_output_exact_images, resolve_entry_asset, ResolvedEntryAsset};
pub use tag_tracker::CatalogProjectionState;
pub use wire_budget::{
    EnvelopeShell, DEFAULT_CATALOG_PAGE_MAX_ENTRIES, HARD_CATALOG_PAGE_MAX_ENTRIES,
};

use crate::acp::ToolCallStatus;
use crate::hub::{
    ApprovalKind, ApprovalRequestedEvent, CatalogDeltaOp, CatalogEntry, CatalogPageCursor,
    CatalogQueuedPromptItem, CatalogSessionBranchPeekResult, CatalogSessionDelta,
    CatalogSessionSnapshot, DetailKind, DetailPageCursor, DetailPageItem, DetailTarget,
    LandedTraceCatalogEntry, PaginatedApprovalRequestedEvent, PaginatedPendingPermissionPayload,
    QueuedPromptRecord, SessionDelta, SessionEntriesPageResult, SessionEntryDetailResult,
    SessionSnapshotEvent, TextByteSlice, ToolCallKind, TranscriptDeltaOp, TranscriptEntry,
    MAX_WIRE_PAGE_BYTES, SNAPSHOT_MIN_ENTRIES_BUDGET_BYTES,
};

use detail_extract::{
    extract_approval_parts, extract_local_shell_parts, extract_permission_changed_files,
    extract_permission_parts, extract_thought_parts, extract_tool_call_parts,
};
use detail_pack::pack_detail_parts_into_budget;
use detail_part::{summarize_parts, RawDetailPart};
use diff_summary::{aggregate_touched_files, extract_changed_files};
use portal::{extract_canonical_tool_name, project_session_portal};
use wire_budget::{align_char_boundary_up, binary_search_forward_end};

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
                detached,
                detached_at_epoch,
                summary_of_branch_id,
                landed_by,
                merge_group_id,
                landed_trace,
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
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
                    summary_of_branch_id: summary_of_branch_id.clone(),
                    landed_by: *landed_by,
                    merge_group_id: merge_group_id.clone(),
                    landed_trace: catalog_trace,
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
                detached,
                detached_at_epoch,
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
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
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
                detached,
                detached_at_epoch,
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
                    detached: *detached,
                    detached_at_epoch: *detached_at_epoch,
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

    /// Builds a strict `<= 256 KiB` outer-envelope [`CatalogSessionSnapshot`] from an internal
    /// [`SessionSnapshotEvent`] (`ADR 0007 §4.3, §4.4`).
    pub fn build_catalog_snapshot(
        &mut self,
        snapshot: &SessionSnapshotEvent,
        shell: &EnvelopeShell,
    ) -> Result<CatalogSessionSnapshot, crate::hub::CatalogErrorCode> {
        let session_id = &snapshot.header.id;
        let total = snapshot.entries.len() as u64;
        let touched_files = aggregate_touched_files(&snapshot.entries);
        let pending_approval_ids = snapshot
            .pending_approvals
            .iter()
            .map(|a| a.approval_id.clone())
            .collect();

        let mut out = CatalogSessionSnapshot {
            header: snapshot.header.clone(),
            seq: snapshot.seq,
            acp_session_id: snapshot.acp_session_id.clone(),
            provider_sessions: snapshot.provider_affinities.clone(),
            mainline_epoch: snapshot.mainline_epoch,
            side_branches: snapshot.side_branches.clone(),
            branch_handles: snapshot.branch_handles.clone(),
            entries: Vec::new(),
            total_entry_count: total,
            has_more_before: total > 0,
            next_before_cursor: (total > 0).then_some(CatalogPageCursor {
                entry_seq: total,
                text_end_byte: None,
            }),
            pending_approval_ids,
            bypass_permissions: snapshot.bypass_permissions,
            config_options: snapshot.config_options.clone(),
            available_commands: snapshot.available_commands.clone(),
            plan: snapshot.plan.clone(),
            active_goal: snapshot.goal.clone(),
            usage: snapshot.usage.clone(),
            last_stop_reason: None,
            error: None,
            recovery_notice: None,
            deleted_file_paths: Vec::new(),
            queued_prompts: snapshot
                .queued_prompts
                .iter()
                .map(project_queued_prompt)
                .collect(),
            is_queue_paused: snapshot.is_queue_paused,
            queue_pause_reason: snapshot.queue_pause_reason.clone(),
            steer_phase: snapshot.steer_phase,
            steer_buffer: snapshot
                .steer_buffer
                .iter()
                .map(project_queued_prompt)
                .collect(),
            background_tasks: snapshot.background_tasks.clone(),
            touched_files,
        };

        let base_bytes = shell.encoded_len(&out);
        if base_bytes > MAX_WIRE_PAGE_BYTES {
            return Err(crate::hub::CatalogErrorCode::PayloadTooLarge);
        }

        if total == 0 {
            out.has_more_before = false;
            out.next_before_cursor = None;
            return Ok(out);
        }

        // ADR 0007 §4.3: if non-entry metadata leaves < 16 KiB, return empty entries with
        // `hasMoreBefore: true` so the client immediately paginates via `session.entries.page`.
        if MAX_WIRE_PAGE_BYTES.saturating_sub(base_bytes) < SNAPSHOT_MIN_ENTRIES_BUDGET_BYTES {
            return Ok(out);
        }

        let (entries, has_more_before, next_before_cursor) = self
            .pack_catalog_entries_reverse_window(
                session_id,
                total,
                0,
                &snapshot.entries,
                None,
                DEFAULT_CATALOG_PAGE_MAX_ENTRIES,
                |cand_entries, cand_has_more, cand_cursor| {
                    let mut probe = out.clone();
                    probe.entries = cand_entries;
                    probe.has_more_before = cand_has_more;
                    probe.next_before_cursor = cand_cursor;
                    shell.encoded_len(&probe)
                },
            )?;

        out.entries = entries;
        out.has_more_before = has_more_before;
        out.next_before_cursor = next_before_cursor;
        Ok(out)
    }

    /// Builds a strict `<= 256 KiB` outer-envelope [`SessionEntriesPageResult`] paginating
    /// backward from `before_cursor` over a full entry slice (`ADR 0007 §4.3`).
    pub fn build_catalog_entries_page(
        &mut self,
        session_id: &str,
        all_entries: &[TranscriptEntry],
        before_cursor: Option<&CatalogPageCursor>,
        max_entries: Option<u32>,
        shell: &EnvelopeShell,
    ) -> Result<SessionEntriesPageResult, crate::hub::CatalogErrorCode> {
        self.build_catalog_entries_page_from_window(
            session_id,
            all_entries.len() as u64,
            0,
            all_entries,
            before_cursor,
            max_entries,
            shell,
        )
    }

    /// Builds a strict `<= 256 KiB` outer-envelope [`SessionEntriesPageResult`] from a bounded
    /// entry window `[window_base_seq .. window_base_seq + window_entries.len())` without cloning
    /// the entire session history (`ADR 0007 §4.3`).
    #[allow(clippy::too_many_arguments)]
    pub fn build_catalog_entries_page_from_window(
        &mut self,
        session_id: &str,
        total_entry_count: u64,
        window_base_seq: u64,
        window_entries: &[TranscriptEntry],
        before_cursor: Option<&CatalogPageCursor>,
        max_entries: Option<u32>,
        shell: &EnvelopeShell,
    ) -> Result<SessionEntriesPageResult, crate::hub::CatalogErrorCode> {
        let limit = max_entries
            .unwrap_or(DEFAULT_CATALOG_PAGE_MAX_ENTRIES)
            .clamp(1, HARD_CATALOG_PAGE_MAX_ENTRIES);

        // Validate cursor invariants up front against the supplied window.
        if let Some(cur) = before_cursor {
            match cur.text_end_byte {
                None => {
                    if cur.entry_seq > total_entry_count {
                        return Err(crate::hub::CatalogErrorCode::InvalidCursor);
                    }
                }
                Some(end_byte) => {
                    let Some(local_u64) = cur.entry_seq.checked_sub(window_base_seq) else {
                        return Err(crate::hub::CatalogErrorCode::InvalidCursor);
                    };
                    let idx = usize::try_from(local_u64)
                        .map_err(|_| crate::hub::CatalogErrorCode::InvalidCursor)?;
                    let entry = window_entries
                        .get(idx)
                        .ok_or(crate::hub::CatalogErrorCode::InvalidCursor)?;
                    let Some(prose) = entry_sliceable_prose(entry) else {
                        return Err(crate::hub::CatalogErrorCode::InvalidCursor);
                    };
                    let end = usize::try_from(end_byte)
                        .map_err(|_| crate::hub::CatalogErrorCode::InvalidCursor)?;
                    if end == 0 || end > prose.len() || !prose.is_char_boundary(end) {
                        return Err(crate::hub::CatalogErrorCode::InvalidCursor);
                    }
                }
            }
        }

        let (entries, has_more_before, next_before_cursor) = self
            .pack_catalog_entries_reverse_window(
                session_id,
                total_entry_count,
                window_base_seq,
                window_entries,
                before_cursor,
                limit,
                |cand_entries, cand_has_more, cand_cursor| {
                    let probe = SessionEntriesPageResult {
                        session_id: session_id.to_string(),
                        entries: cand_entries,
                        total_entry_count,
                        has_more_before: cand_has_more,
                        next_before_cursor: cand_cursor,
                    };
                    shell.encoded_len(&probe)
                },
            )?;

        Ok(SessionEntriesPageResult {
            session_id: session_id.to_string(),
            entries,
            total_entry_count,
            has_more_before,
            next_before_cursor,
        })
    }

    /// Core reverse catalog packer shared identically by `session.snapshot` and
    /// `session.entries.page.result`, operating on a bounded window `[window_base_seq ..)`.
    #[allow(clippy::too_many_arguments)]
    fn pack_catalog_entries_reverse_window<F>(
        &mut self,
        session_id: &str,
        total_entry_count: u64,
        window_base_seq: u64,
        window_entries: &[TranscriptEntry],
        before_cursor: Option<&CatalogPageCursor>,
        max_entries: u32,
        measure: F,
    ) -> Result<(Vec<CatalogEntry>, bool, Option<CatalogPageCursor>), crate::hub::CatalogErrorCode>
    where
        F: Fn(Vec<CatalogEntry>, bool, Option<CatalogPageCursor>) -> usize,
    {
        if total_entry_count == 0 || window_entries.is_empty() {
            return Ok((Vec::new(), false, None));
        }

        // Handle continuation inside a multi-page sliced prose entry first.
        if let Some(cur) = before_cursor {
            if let Some(end_byte_u64) = cur.text_end_byte {
                let local_idx = cur
                    .entry_seq
                    .checked_sub(window_base_seq)
                    .and_then(|v| usize::try_from(v).ok())
                    .ok_or(crate::hub::CatalogErrorCode::InvalidCursor)?;
                let entry = window_entries
                    .get(local_idx)
                    .ok_or(crate::hub::CatalogErrorCode::InvalidCursor)?;
                let end_byte = end_byte_u64 as usize;
                let full_proj = self.project_entry(session_id, entry, cur.entry_seq);
                let (sliced, next_cursor) =
                    slice_catalog_entry_backward(&full_proj, end_byte, |cand, next_cur| {
                        let has_more = next_cur.is_some();
                        measure(vec![cand], has_more, next_cur) <= MAX_WIRE_PAGE_BYTES
                    })?;
                let has_more = next_cursor.is_some();
                return Ok((vec![sliced], has_more, next_cursor));
            }
        }

        let start_exclusive_global = before_cursor
            .map(|c| c.entry_seq.min(total_entry_count))
            .unwrap_or(total_entry_count);
        if start_exclusive_global == 0 {
            return Ok((Vec::new(), false, None));
        }

        let mut local_idx = start_exclusive_global
            .saturating_sub(window_base_seq)
            .min(window_entries.len() as u64) as usize;
        if local_idx == 0 {
            let next_cur = (window_base_seq > 0).then_some(CatalogPageCursor {
                entry_seq: window_base_seq,
                text_end_byte: None,
            });
            return Ok((Vec::new(), next_cur.is_some(), next_cur));
        }

        let mut packed_rev: Vec<CatalogEntry> = Vec::new();

        while local_idx > 0 && (packed_rev.len() as u32) < max_entries {
            local_idx -= 1;
            let global_seq = window_base_seq + local_idx as u64;
            let candidate = self.project_entry(session_id, &window_entries[local_idx], global_seq);
            let mut trial = Vec::with_capacity(packed_rev.len() + 1);
            trial.push(candidate.clone());
            for existing in packed_rev.iter().rev() {
                trial.push(existing.clone());
            }
            let next_cur_if_stop = (global_seq > 0).then_some(CatalogPageCursor {
                entry_seq: global_seq,
                text_end_byte: None,
            });
            let bytes = measure(trial, next_cur_if_stop.is_some(), next_cur_if_stop);
            if bytes <= MAX_WIRE_PAGE_BYTES {
                packed_rev.push(candidate);
                continue;
            }

            if !packed_rev.is_empty() {
                // Page already has entries; stop before `global_seq` so `global_seq` starts the next page.
                packed_rev.reverse();
                let next_cursor = Some(CatalogPageCursor {
                    entry_seq: global_seq + 1,
                    text_end_byte: None,
                });
                return Ok((packed_rev, true, next_cursor));
            }

            // Single entry alone exceeds MAX_WIRE_PAGE_BYTES -> slice prose backward cleanly.
            if let Some(full_len) = catalog_entry_prose_len(&candidate) {
                let (sliced, next_cursor) =
                    slice_catalog_entry_backward(&candidate, full_len, |cand, next_cur| {
                        measure(vec![cand], next_cur.is_some(), next_cur) <= MAX_WIRE_PAGE_BYTES
                    })?;
                return Ok((vec![sliced], next_cursor.is_some(), next_cursor));
            }

            return Err(crate::hub::CatalogErrorCode::PayloadTooLarge);
        }

        packed_rev.reverse();
        let remaining_global = window_base_seq + local_idx as u64;
        let next_cursor = (remaining_global > 0).then_some(CatalogPageCursor {
            entry_seq: remaining_global,
            text_end_byte: None,
        });
        Ok((packed_rev, next_cursor.is_some(), next_cursor))
    }

    /// Builds a strict `<= 256 KiB` outer-envelope [`SessionEntryDetailResult`] for either a
    /// transcript entry (top-level or `landedTrace`) or an active pending approval (`ADR 0007 §4.5`).
    #[allow(clippy::too_many_arguments)]
    pub fn build_entry_detail_page(
        &mut self,
        session_id: &str,
        target: &DetailTarget,
        source: DetailSourceRef<'_>,
        kinds_filter: Option<&[DetailKind]>,
        cursor: Option<&DetailPageCursor>,
        if_none_match_tag: Option<&str>,
        shell: &EnvelopeShell,
    ) -> Result<SessionEntryDetailResult, crate::hub::CatalogErrorCode> {
        let (tracker_key, is_running, mut parts) = match source {
            DetailSourceRef::Entry {
                entry,
                entry_id,
                trace_entry_id,
            } => {
                let key = match trace_entry_id {
                    Some(tid) => format!("{session_id}/{entry_id}/{tid}"),
                    None => format!("{session_id}/{entry_id}"),
                };
                match entry {
                    TranscriptEntry::ToolCall {
                        status,
                        content,
                        raw_input,
                        raw_output,
                        ..
                    } => {
                        let running = trace_entry_id.is_none()
                            && matches!(
                                status,
                                ToolCallStatus::Pending | ToolCallStatus::InProgress
                            );
                        let p = extract_tool_call_parts(
                            session_id,
                            entry_id,
                            trace_entry_id,
                            raw_input.as_ref(),
                            raw_output.as_ref(),
                            content,
                        );
                        (key, running, p)
                    }
                    TranscriptEntry::Thought {
                        text, completed_at, ..
                    } => {
                        let running = trace_entry_id.is_none() && completed_at.is_none();
                        (key, running, extract_thought_parts(text))
                    }
                    TranscriptEntry::LocalShell {
                        stdout,
                        stderr,
                        is_running,
                        ..
                    } => (key, *is_running, extract_local_shell_parts(stdout, stderr)),
                    _ => (key, false, Vec::new()),
                }
            }
            DetailSourceRef::Approval(approval) => {
                let key = format!("{session_id}/approval/{}", approval.approval_id);
                let p = extract_approval_parts(session_id, approval);
                (key, false, p)
            }
        };

        let prev_gen_kinds = self.prev_gen_kinds(&tracker_key);
        let (detail_tag, all_part_gens) = self.resolve_tags(&tracker_key, is_running, &parts);

        // Apply optional `kinds` filter while preserving per-part generations cleanly.
        let filtered_parts: Vec<(RawDetailPart, String)> = parts
            .drain(..)
            .zip(all_part_gens)
            .filter(|(p, _)| {
                kinds_filter
                    .map(|allow| allow.contains(&p.kind()))
                    .unwrap_or(true)
            })
            .collect();

        if cursor.is_none() && if_none_match_tag == Some(detail_tag.as_str()) {
            return Ok(SessionEntryDetailResult {
                session_id: session_id.to_string(),
                target: target.clone(),
                detail_tag,
                not_modified: true,
                reset_to_start: false,
                items: Vec::new(),
                has_more: false,
                next_cursor: None,
            });
        }

        if filtered_parts.is_empty() {
            return Err(crate::hub::CatalogErrorCode::DetailNotAvailable);
        }

        let mut reset_to_start = false;
        let (cur_part_idx, cur_offset, first_item_replaced) = match cursor {
            None => (0usize, 0usize, false),
            Some(c) => {
                let p_idx = c.part_index as usize;
                if p_idx >= filtered_parts.len() {
                    reset_to_start = true;
                    (0usize, 0usize, false)
                } else {
                    let (ref part, ref gen_token) = filtered_parts[p_idx];
                    if c.part_generation != *gen_token {
                        let kind_changed = prev_gen_kinds
                            .get(&c.part_generation)
                            .is_some_and(|&prev_kind| prev_kind != part.kind());
                        let shifted_elsewhere = filtered_parts
                            .iter()
                            .enumerate()
                            .any(|(j, (_, g))| j != p_idx && *g == c.part_generation);
                        if kind_changed || shifted_elsewhere {
                            // ADR 0007 §4.5 case 3: part list restructured -> reset to (0, 0).
                            reset_to_start = true;
                            (0usize, 0usize, false)
                        } else {
                            // ADR 0007 §4.5 case 2: non-prefix full replacement -> offset 0 with replaced: true.
                            (p_idx, 0usize, true)
                        }
                    } else {
                        let off = usize::try_from(c.byte_offset)
                            .map_err(|_| crate::hub::CatalogErrorCode::InvalidCursor)?;
                        if !part.is_valid_offset(off) {
                            return Err(crate::hub::CatalogErrorCode::InvalidCursor);
                        }
                        (p_idx, off, false)
                    }
                }
            }
        };

        let (items, next_cursor) = pack_detail_parts_into_budget(
            &filtered_parts,
            cur_part_idx,
            cur_offset,
            first_item_replaced,
            true,
            |cand_items, cand_next| {
                let probe = SessionEntryDetailResult {
                    session_id: session_id.to_string(),
                    target: target.clone(),
                    detail_tag: detail_tag.clone(),
                    not_modified: false,
                    reset_to_start,
                    items: cand_items,
                    has_more: cand_next.is_some(),
                    next_cursor: cand_next,
                };
                shell.encoded_len(&probe) <= MAX_WIRE_PAGE_BYTES
            },
        )?;

        Ok(SessionEntryDetailResult {
            session_id: session_id.to_string(),
            target: target.clone(),
            detail_tag,
            not_modified: false,
            reset_to_start,
            items,
            has_more: next_cursor.is_some(),
            next_cursor,
        })
    }

    /// Converts an internal [`ApprovalRequestedEvent`] into a strict `<= 256 KiB` outer-envelope
    /// [`PaginatedApprovalRequestedEvent`] with inline page 1 (`ADR 0007 §4.7`).
    pub fn build_paginated_approval_requested(
        &mut self,
        event: &ApprovalRequestedEvent,
        shell: &EnvelopeShell,
    ) -> Result<PaginatedApprovalRequestedEvent, crate::hub::CatalogErrorCode> {
        match event.kind {
            ApprovalKind::Question => {
                // Convert raw in-process ACP `ElicitationRequest` JSON into the canonical wire
                // `PendingQuestionPayload` strictly at the network relay boundary (`ADR 0007 §2.2, §4.7`).
                let question = match event.question.as_ref() {
                    Some(raw) => {
                        let Some(obj) = raw.as_object() else {
                            return Err(crate::hub::CatalogErrorCode::InvalidPayload);
                        };
                        let has_elicitation_key = [
                            "requestedSchema",
                            "url",
                            "message",
                            "mode",
                            "elicitationId",
                            "toolCallId",
                        ]
                        .iter()
                        .any(|k| obj.contains_key(*k));
                        if !has_elicitation_key {
                            return Err(crate::hub::CatalogErrorCode::InvalidPayload);
                        }
                        let elicit =
                            serde_json::from_value::<crate::acp::ElicitationRequest>(raw.clone())
                                .map_err(|_| crate::hub::CatalogErrorCode::InvalidPayload)?;
                        Some(crate::hub::PendingQuestionPayload::from_elicitation(
                            &elicit,
                            &event.approval_id,
                        ))
                    }
                    None => None,
                };
                let out = PaginatedApprovalRequestedEvent {
                    approval_id: event.approval_id.clone(),
                    node_id: event.node_id.clone(),
                    session_id: event.session_id.clone(),
                    branch_id: event.branch_id.clone(),
                    kind: ApprovalKind::Question,
                    received_at: event.received_at.clone(),
                    expires_at: event.expires_at.clone(),
                    permission: None,
                    question,
                    cross_session_dispatch: None,
                };
                if shell.encoded_len(&out) > MAX_WIRE_PAGE_BYTES {
                    return Err(crate::hub::CatalogErrorCode::PayloadTooLarge);
                }
                Ok(out)
            }
            ApprovalKind::Permission => {
                let perm = event
                    .permission
                    .as_ref()
                    .ok_or(crate::hub::CatalogErrorCode::InvalidPayload)?;
                let parts = extract_permission_parts(&event.session_id, &event.approval_id, perm);
                let tracker_key = format!("{}/approval/{}", event.session_id, event.approval_id);
                let (_, part_gens) = self.resolve_tags(&tracker_key, false, &parts);
                let details = summarize_parts(&parts);
                let total_detail_bytes: u64 = details.iter().map(|d| d.byte_size).sum();
                let changed_files = extract_permission_changed_files(perm);

                let base_perm =
                    |inline_detail: Vec<DetailPageItem>,
                     has_more: bool,
                     next_cur: Option<DetailPageCursor>| {
                        PaginatedApprovalRequestedEvent {
                            approval_id: event.approval_id.clone(),
                            node_id: event.node_id.clone(),
                            session_id: event.session_id.clone(),
                            branch_id: event.branch_id.clone(),
                            kind: ApprovalKind::Permission,
                            received_at: event.received_at.clone(),
                            expires_at: event.expires_at.clone(),
                            permission: Some(PaginatedPendingPermissionPayload {
                                tool_call_id: perm.tool_call_id.clone(),
                                tool_name: perm.tool_name.clone(),
                                title: perm.title.clone(),
                                kind: perm.kind.clone(),
                                command_preview: perm.command_preview.clone(),
                                options: perm.options.clone(),
                                changed_files: changed_files.clone(),
                                details: details.clone(),
                                inline_detail,
                                has_more_detail: has_more,
                                next_detail_cursor: next_cur,
                                total_detail_bytes,
                            }),
                            question: None,
                            cross_session_dispatch: None,
                        }
                    };

                let part_pairs: Vec<(RawDetailPart, String)> =
                    parts.into_iter().zip(part_gens).collect();
                let (inline_items, next_cursor) = pack_detail_parts_into_budget(
                    &part_pairs,
                    0,
                    0,
                    false,
                    false,
                    |cand_items, cand_next| {
                        let probe = base_perm(cand_items, cand_next.is_some(), cand_next);
                        shell.encoded_len(&probe) <= MAX_WIRE_PAGE_BYTES
                    },
                )?;

                let final_event = base_perm(inline_items, next_cursor.is_some(), next_cursor);
                if shell.encoded_len(&final_event) > MAX_WIRE_PAGE_BYTES {
                    return Err(crate::hub::CatalogErrorCode::PayloadTooLarge);
                }
                Ok(final_event)
            }
            ApprovalKind::CrossSessionDispatch => Err(crate::hub::CatalogErrorCode::InvalidPayload),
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

/// Source object supplied to [`CatalogProjectionState::build_entry_detail_page`].
pub enum DetailSourceRef<'a> {
    /// Transcript entry (top-level or nested `landedTrace` item).
    Entry {
        /// Reference to the target [`TranscriptEntry`].
        entry: &'a TranscriptEntry,
        /// Top-level transcript entry ID.
        entry_id: &'a str,
        /// Nested `landedTrace` entry ID when targeting a landed trace item.
        trace_entry_id: Option<&'a str>,
    },
    /// Active pending approval targeted by `DetailTarget::Approval`.
    Approval(&'a ApprovalRequestedEvent),
}

fn project_queued_prompt(rec: &QueuedPromptRecord) -> CatalogQueuedPromptItem {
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
    }
}

fn compute_duration_ms(started_at: &str, completed_at: Option<&str>) -> Option<u64> {
    let end = completed_at?;
    let start_dt = chrono::DateTime::parse_from_rfc3339(started_at).ok()?;
    let end_dt = chrono::DateTime::parse_from_rfc3339(end).ok()?;
    let diff = end_dt.signed_duration_since(start_dt).num_milliseconds();
    u64::try_from(diff.max(0)).ok()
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

fn entry_sliceable_prose(entry: &TranscriptEntry) -> Option<&str> {
    match entry {
        TranscriptEntry::UserPrompt { text, .. }
        | TranscriptEntry::AssistantMessage { text, .. } => Some(text.as_str()),
        TranscriptEntry::Compaction { summary, .. }
        | TranscriptEntry::ChildCompletion { summary, .. } => summary.as_deref(),
        _ => None,
    }
}

fn catalog_entry_prose_len(entry: &CatalogEntry) -> Option<usize> {
    match entry {
        CatalogEntry::UserPrompt { text, .. } | CatalogEntry::AssistantMessage { text, .. } => {
            Some(text.len())
        }
        CatalogEntry::Compaction { summary, .. }
        | CatalogEntry::ChildCompletion { summary, .. } => summary.as_deref().map(str::len),
        _ => None,
    }
}

/// Slices an oversized catalog prose entry backward ending at `end_byte` on a valid UTF-8 scalar
/// boundary so the full outer envelope fits `<= MAX_WIRE_PAGE_BYTES`.
fn slice_catalog_entry_backward<F>(
    entry: &CatalogEntry,
    end_byte: usize,
    fits: F,
) -> Result<(CatalogEntry, Option<CatalogPageCursor>), crate::hub::CatalogErrorCode>
where
    F: Fn(CatalogEntry, Option<CatalogPageCursor>) -> bool,
{
    let seq = entry.seq();
    let full_text = match entry {
        CatalogEntry::UserPrompt { text, .. } | CatalogEntry::AssistantMessage { text, .. } => {
            text.as_str()
        }
        CatalogEntry::Compaction {
            summary: Some(s), ..
        }
        | CatalogEntry::ChildCompletion {
            summary: Some(s), ..
        } => s.as_str(),
        _ => return Err(crate::hub::CatalogErrorCode::PayloadTooLarge),
    };

    let build_with_start = |start_byte: usize| -> (CatalogEntry, Option<CatalogPageCursor>) {
        let chunk = &full_text[start_byte..end_byte];
        let slice = TextByteSlice {
            offset_bytes: start_byte as u64,
            length_bytes: chunk.len() as u64,
            total_bytes: full_text.len() as u64,
            is_complete: start_byte == 0 && end_byte == full_text.len(),
        };
        let next_cursor = if start_byte > 0 {
            Some(CatalogPageCursor {
                entry_seq: seq,
                text_end_byte: Some(start_byte as u64),
            })
        } else if seq > 0 {
            Some(CatalogPageCursor {
                entry_seq: seq,
                text_end_byte: None,
            })
        } else {
            None
        };
        let mut cloned = entry.clone();
        match &mut cloned {
            CatalogEntry::UserPrompt {
                text, text_slice, ..
            }
            | CatalogEntry::AssistantMessage {
                text, text_slice, ..
            } => {
                *text = chunk.to_string();
                *text_slice = slice;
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
                *summary = Some(chunk.to_string());
                *summary_slice = Some(slice);
            }
            _ => {}
        }
        (cloned, next_cursor)
    };

    // Binary search the smallest valid UTF-8 `start_byte < end_byte` that fits within budget.
    let mut lo = 0usize;
    let mut hi = end_byte;
    let mut best: Option<usize> = None;

    // Fast path: check if entire `[0..end_byte)` already fits.
    {
        let (cand, next_cur) = build_with_start(0);
        if fits(cand, next_cur) {
            best = Some(0);
        }
    }

    if best.is_none() {
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let aligned = align_char_boundary_up(full_text, mid, end_byte);
            if aligned >= end_byte {
                break;
            }
            let (cand, next_cur) = build_with_start(aligned);
            if fits(cand, next_cur) {
                best = Some(aligned);
                hi = mid;
            } else {
                lo = aligned.saturating_add(1);
            }
        }
    }

    let start_byte = best.ok_or(crate::hub::CatalogErrorCode::PayloadTooLarge)?;
    Ok(build_with_start(start_byte))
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
