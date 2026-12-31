//! Forward detail-page builder (`session.entry.detail.result`) with ETag short-circuiting,
//! generation mismatch resolution, and strict `<= 256 KiB` packing (`ADR 0007 §4.5`).

use crate::acp::ToolCallStatus;
use crate::hub::{
    ApprovalRequestedEvent, DetailKind, DetailPageCursor, DetailTarget, SessionEntryDetailResult,
    TranscriptEntry, MAX_WIRE_PAGE_BYTES,
};

use super::detail_extract::{
    extract_approval_parts, extract_local_shell_parts, extract_thought_parts,
    extract_tool_call_parts,
};
use super::detail_pack::pack_detail_parts_into_budget;
use super::detail_part::RawDetailPart;
use super::tag_tracker::CatalogProjectionState;
use super::wire_budget::EnvelopeShell;

/// Borrowed detail source that [`CatalogProjectionState::build_entry_detail_page`] extracts parts from (`ADR 0007 §4.5`).
pub enum DetailSourceRef<'a> {
    /// Targets a top-level transcript entry or a nested `landedTrace` entry.
    Entry {
        /// Borrowed target [`TranscriptEntry`] containing raw detail fields.
        entry: &'a TranscriptEntry,
        /// Top-level transcript entry identifier used for tracker and asset keys.
        entry_id: &'a str,
        /// Optional nested `landedTrace` entry identifier when targeting a landed trace item.
        trace_entry_id: Option<&'a str>,
    },
    /// Targets an active pending approval matched by `DetailTarget::Approval`.
    Approval(&'a ApprovalRequestedEvent),
}

impl CatalogProjectionState {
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

        // Snapshot `prev_gen_kinds` strictly BEFORE `resolve_tags`, which removes settled keys
        // from `tracked` on running -> completed transitions (preserves ADR 0007 §4.5 Case 3).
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
}
