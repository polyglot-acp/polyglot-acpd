//! Reverse catalog pagination for `session.snapshot` and `session.entries.page.result`
//! within the strict `<= 256 KiB` outer-envelope budget (`ADR 0007 §4.3, §4.4`).

use crate::hub::{
    bound_catalog_subagents, CatalogEntry, CatalogPageCursor, CatalogSessionSnapshot,
    SessionEntriesPageResult, SessionSnapshotEvent, TextByteSlice, TranscriptEntry,
    MAX_CATALOG_SUBAGENTS, MAX_WIRE_PAGE_BYTES, SNAPSHOT_MIN_ENTRIES_BUDGET_BYTES,
};

use super::diff_summary::aggregate_touched_files;
use super::entry_projection::project_queued_prompt;
use super::tag_tracker::CatalogProjectionState;
use super::wire_budget::{
    align_char_boundary_up, EnvelopeShell, DEFAULT_CATALOG_PAGE_MAX_ENTRIES,
    HARD_CATALOG_PAGE_MAX_ENTRIES,
};

impl CatalogProjectionState {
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
            subagents: bound_catalog_subagents(&snapshot.subagents, MAX_CATALOG_SUBAGENTS),
            touched_files,
        };

        let mut base_bytes = shell.encoded_len(&out);
        while base_bytes > MAX_WIRE_PAGE_BYTES && !out.subagents.is_empty() {
            let next_cap = out.subagents.len() / 2;
            out.subagents = bound_catalog_subagents(&out.subagents, next_cap);
            base_bytes = shell.encoded_len(&out);
        }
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
