//! Linear mainline reset, undo, and terminal side-branch disposal handlers (ADR 0007).

use crate::hub::{
    BranchDisposalOutcome, BranchHandleStatus, SessionBranchDisposeRequest,
    SessionBranchDisposedEvent, SessionMainlineResetRequest, SessionMainlineResetResult,
    SessionMainlineUndoResetRequest, TranscriptDeltaOp,
};
use crate::now_rfc3339;

use super::AcpdEngine;

impl AcpdEngine {
    pub(super) async fn handle_session_mainline_reset(
        &self,
        corr_id: String,
        req: SessionMainlineResetRequest,
    ) {
        let now = now_rfc3339();
        let (result, old_live) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let Some(mut outcome) = sess.state.reset_mainline(&req.anchor_entry_id, &now) else {
                self.emit_error(
                    corr_id,
                    "not_found",
                    format!(
                        "mainline anchor entry \"{}\" not found in session \"{}\"",
                        req.anchor_entry_id, req.session_id
                    ),
                );
                return;
            };

            // Invalidate all provider affinities from prior epochs so rolled-back turns can
            // never leak back via stale upstream session/resume handles (ADR 0007).
            for (agent_id, aff) in &mut sess.provider_affinities {
                if !aff.invalidated && aff.mainline_epoch < outcome.mainline_epoch {
                    aff.invalidated = true;
                    outcome
                        .invalidated_handle_keys
                        .push(format!("main:{agent_id}:{}", aff.mainline_epoch));
                }
            }
            // Disconnect any active live upstream session since its server-side history
            // contains rolled-back turns beyond `anchor_entry_id`.
            let old_live = sess.live.take();
            sess.state.acp_session_id = None;
            sess.state.header.is_connected = false;
            sess.pending_handoff_context = None;

            let ops = vec![
                TranscriptDeltaOp::MainlineReset {
                    anchor_entry_id: req.anchor_entry_id.clone(),
                    previous_epoch: outcome.previous_epoch,
                    mainline_epoch: outcome.mainline_epoch,
                    detached_entry_ids: outcome.detached_entry_ids.clone(),
                    detached_branch_ids: outcome.detached_branch_ids.clone(),
                },
                TranscriptDeltaOp::SideBranchesReplace {
                    side_branches: sess.state.side_branches.clone(),
                },
                TranscriptDeltaOp::BranchHandlesReplace {
                    branch_handles: sess.state.branch_handles.clone(),
                },
                sess.affinities_replace_op(),
            ];
            self.push_ops_and_maybe_flush(sess, ops);

            (
                SessionMainlineResetResult {
                    session_id: req.session_id.clone(),
                    anchor_entry_id: req.anchor_entry_id,
                    previous_epoch: outcome.previous_epoch,
                    mainline_epoch: outcome.mainline_epoch,
                    detached_entry_ids: outcome.detached_entry_ids,
                    detached_branch_ids: outcome.detached_branch_ids,
                    invalidated_handle_keys: outcome.invalidated_handle_keys,
                },
                old_live,
            )
        };

        if let Some(mut live) = old_live {
            live.client.close().await;
            if let Some(mut child) = live.child.take() {
                child.kill_tree().await;
            }
        }

        self.emit_typed("session.mainline.reset.result", Some(corr_id), &result);
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    pub(super) async fn handle_session_mainline_undo_reset(
        &self,
        corr_id: String,
        req: SessionMainlineUndoResetRequest,
    ) {
        let now = now_rfc3339();
        let header = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let Some(outcome) = sess.state.undo_mainline_reset(&now) else {
                self.emit_error(
                    corr_id,
                    "conflict",
                    format!(
                        "no mainline reset available to undo for \"{}\"",
                        req.session_id
                    ),
                );
                return;
            };
            let ops = vec![
                TranscriptDeltaOp::MainlineUndoReset {
                    restored_epoch: outcome.restored_epoch,
                    mainline_epoch: outcome.mainline_epoch,
                    restored_entry_ids: outcome.restored_entry_ids,
                    restored_branch_ids: outcome.restored_branch_ids,
                },
                TranscriptDeltaOp::SideBranchesReplace {
                    side_branches: sess.state.side_branches.clone(),
                },
                sess.affinities_replace_op(),
            ];
            self.push_ops_and_maybe_flush(sess, ops);
            sess.state.header.clone()
        };

        self.emit_ack(
            corr_id,
            Some("mainline_reset_undone".to_string()),
            Some(header),
        );
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    /// Secondary lifecycle primitive for terminal side-branch disposal (ADR 0007):
    /// invokes `session/close` and, when advertised (`sessionCapabilities.delete`),
    /// `session/delete` so Polyglot assumes sole long-term storage custody.
    pub(super) async fn handle_session_branch_dispose(
        &self,
        corr_id: String,
        req: SessionBranchDisposeRequest,
    ) {
        let (target_agent, target_acp_sid, live_client_and_caps) = {
            let map = self.inner.sessions.lock().await;
            let Some(sess) = map.get(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let handle = sess.state.branch_handles.iter().find(|h| {
                h.branch_id == req.branch_id
                    && req
                        .agent_profile_id
                        .as_deref()
                        .map_or(true, |aid| h.agent_profile_id == aid)
            });
            let agent_id = req
                .agent_profile_id
                .clone()
                .or_else(|| handle.map(|h| h.agent_profile_id.clone()))
                .or_else(|| {
                    sess.state
                        .side_branches
                        .iter()
                        .find(|b| b.branch_id == req.branch_id)
                        .map(|b| b.agent_profile_id.clone())
                })
                .unwrap_or_else(|| sess.state.header.agent_id.clone());
            let acp_sid = handle.map(|h| h.acp_session_id.clone());
            let live_pair = sess.live.as_ref().and_then(|live| {
                if !live.client.peer().is_closed() && sess.state.header.agent_id == agent_id {
                    Some((
                        live.client.clone(),
                        live.init_result.supports_close_session(),
                        live.init_result.supports_delete_session(),
                    ))
                } else {
                    None
                }
            });
            (agent_id, acp_sid, live_pair)
        };

        let (closed_upstream, delete_outcome) = match (&target_acp_sid, live_client_and_caps) {
            (Some(acp_sid), Some((client, supports_close, supports_delete))) => {
                client
                    .dispose_session(acp_sid, supports_close, supports_delete)
                    .await
            }
            _ => (false, BranchDisposalOutcome::SkippedUnsupported),
        };

        {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(&req.session_id) {
                let mut changed = false;
                for handle in &mut sess.state.branch_handles {
                    if handle.branch_id == req.branch_id && handle.agent_profile_id == target_agent
                    {
                        handle.status = BranchHandleStatus::Disposed;
                        changed = true;
                    }
                }
                if changed {
                    let ops = vec![TranscriptDeltaOp::BranchHandlesReplace {
                        branch_handles: sess.state.branch_handles.clone(),
                    }];
                    self.push_ops_and_maybe_flush(sess, ops);
                }
            }
        }

        let event = SessionBranchDisposedEvent {
            session_id: req.session_id,
            branch_id: req.branch_id,
            agent_profile_id: target_agent,
            acp_session_id: target_acp_sid,
            reason: req.reason,
            closed_upstream,
            delete_outcome,
        };
        self.emit_typed("session.branch.disposed", Some(corr_id), &event);
    }
}
