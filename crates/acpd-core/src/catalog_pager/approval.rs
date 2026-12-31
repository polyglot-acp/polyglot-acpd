//! Paginated `approval.requested` projection for `Permission` (inline page 1) and `Question`
//! (canonical `ElicitationRequest` conversion) within `<= 256 KiB` (`ADR 0007 §2.2, §4.7`).

use crate::hub::{
    ApprovalKind, ApprovalRequestedEvent, DetailPageCursor, DetailPageItem,
    PaginatedApprovalRequestedEvent, PaginatedPendingPermissionPayload, MAX_WIRE_PAGE_BYTES,
};

use super::detail_extract::{extract_permission_changed_files, extract_permission_parts};
use super::detail_pack::pack_detail_parts_into_budget;
use super::detail_part::{summarize_parts, RawDetailPart};
use super::tag_tracker::CatalogProjectionState;
use super::wire_budget::EnvelopeShell;

impl CatalogProjectionState {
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
}
