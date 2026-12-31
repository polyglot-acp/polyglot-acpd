//! Side-branch cancellation, soft pruning, and capability-driven terminal upstream disposal
//! (`session.branch.cancel`, `session.branch.prune`, `session.branch.dispose`, `ADR 0007`).
//!
//! - **Upstream callers:** `crate::runtime::AcpdEngine::handle_envelope`, `crate::runtime::branch::{mod,dispatch,followup,landing}`.
//! - **Downstream callees:** `crate::providers::acp::client::AcpClient::dispose_session`, `crate::state::branch_lifecycle`.

use crate::acp::ToolCallStatus;
use crate::hub::{
    BranchDisposalOutcome, BranchDisposalReason, BranchHandleStatus, BranchTurnStatus,
    SessionBranchCancelRequest, SessionBranchDisposeRequest, SessionBranchDisposedEvent,
    SessionBranchPruneRequest, TranscriptDeltaOp,
};
use crate::now_rfc3339;

use crate::runtime::AcpdEngine;

impl AcpdEngine {
    /// Cancels an in-flight side branch turn without touching canonical `main` (`session.branch.cancel`).
    pub(in crate::runtime) async fn handle_session_branch_cancel(
        &self,
        corr_id: String,
        req: SessionBranchCancelRequest,
    ) {
        let now = now_rfc3339();
        let (header, cancel_target) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let exists = sess
                .state
                .side_branches
                .iter()
                .any(|b| b.branch_id == req.branch_id);
            if !exists {
                self.emit_error(
                    corr_id,
                    "not_found",
                    format!(
                        "side branch \"{}\" not found in session \"{}\"",
                        req.branch_id, req.session_id
                    ),
                );
                return;
            }
            sess.cancelled_branches.insert(req.branch_id.clone());
            let pair = sess.live_branches.get(&req.branch_id).and_then(|live| {
                if live.client.peer().is_closed() {
                    return None;
                }
                let acp_sid = sess
                    .state
                    .branch_handles
                    .iter()
                    .rev()
                    .find(|h| {
                        h.branch_id == req.branch_id && h.status == BranchHandleStatus::Active
                    })
                    .map(|h| h.acp_session_id.clone())?;
                Some((live.client.clone(), acp_sid))
            });
            let mut ops = sess.state.finalize_branch_open_entries(
                &req.branch_id,
                &now,
                ToolCallStatus::Failed,
            );
            ops.extend(sess.state.set_branch_turn_status(
                &req.branch_id,
                BranchTurnStatus::Idle,
                &now,
            ));
            self.push_ops_and_maybe_flush(sess, ops);
            (sess.state.header.clone(), pair)
        };

        if let Some((client, acp_sid)) = cancel_target {
            let _ = client.cancel(&acp_sid).await;
        }
        self.emit_ack(corr_id, Some("branch_cancelled".to_string()), Some(header));
    }

    /// Soft-prunes a side branch and triggers terminal upstream disposal (`session.branch.prune`).
    pub(in crate::runtime) async fn handle_session_branch_prune(
        &self,
        corr_id: String,
        req: SessionBranchPruneRequest,
    ) {
        let now = now_rfc3339();
        let (agent_profile_id, header) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let Some(pruned) = sess.state.prune_side_branch(&req.branch_id, &now) else {
                self.emit_error(
                    corr_id,
                    "not_found",
                    format!(
                        "side branch \"{}\" not found in session \"{}\"",
                        req.branch_id, req.session_id
                    ),
                );
                return;
            };
            sess.cancelled_branches.insert(req.branch_id.clone());
            sess.active_branch_turns.remove(&req.branch_id);
            sess.pending_branch_disposals.remove(&req.branch_id);
            self.push_ops_and_maybe_flush(sess, pruned.ops);
            (pruned.agent_profile_id, sess.state.header.clone())
        };

        let reason = req.reason.unwrap_or(BranchDisposalReason::Pruned);
        let _ = self
            .dispose_branch_internal(
                &req.session_id,
                &req.branch_id,
                Some(agent_profile_id),
                reason,
                None,
            )
            .await;

        self.emit_ack(corr_id, Some("branch_pruned".to_string()), Some(header));
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    /// Secondary lifecycle primitive for terminal side-branch disposal (ADR 0007):
    /// invokes `session/close` and, when advertised (`sessionCapabilities.delete`),
    /// invokes `session/delete` on the upstream provider before emitting
    /// `session.branch.disposed`.
    pub(in crate::runtime) async fn handle_session_branch_dispose(
        &self,
        corr_id: String,
        req: SessionBranchDisposeRequest,
    ) {
        if self
            .dispose_branch_internal(
                &req.session_id,
                &req.branch_id,
                req.agent_profile_id,
                req.reason,
                Some(corr_id.clone()),
            )
            .await
            .is_none()
        {
            self.emit_error(
                corr_id,
                "session_not_found",
                format!("session \"{}\" not found", req.session_id),
            );
        }
    }

    pub(super) async fn dispose_branch_internal(
        &self,
        session_id: &str,
        branch_id: &str,
        agent_profile_id: Option<String>,
        reason: BranchDisposalReason,
        corr_id: Option<String>,
    ) -> Option<SessionBranchDisposedEvent> {
        let (target_agent, target_acp_sid, branch_live, teardown_guard, fallback_live_caps) = {
            let mut map = self.inner.sessions.lock().await;
            let sess = map.get_mut(session_id)?;
            // Target the LATEST active handle for this branch (cold reconnect pushes a newer
            // handle after an older invalidated/disposed one — P1-06).
            let handle = sess
                .state
                .branch_handles
                .iter()
                .rev()
                .find(|h| {
                    h.branch_id == branch_id
                        && h.status == BranchHandleStatus::Active
                        && agent_profile_id
                            .as_deref()
                            .map_or(true, |aid| h.agent_profile_id == aid)
                })
                .or_else(|| {
                    sess.state.branch_handles.iter().rev().find(|h| {
                        h.branch_id == branch_id
                            && agent_profile_id
                                .as_deref()
                                .map_or(true, |aid| h.agent_profile_id == aid)
                    })
                });
            let agent_id = agent_profile_id
                .or_else(|| handle.map(|h| h.agent_profile_id.clone()))
                .or_else(|| {
                    sess.state
                        .side_branches
                        .iter()
                        .find(|b| b.branch_id == branch_id)
                        .map(|b| b.agent_profile_id.clone())
                })
                .unwrap_or_else(|| sess.state.header.agent_id.clone());
            let acp_sid = handle.map(|h| h.acp_session_id.clone());
            let branch_live = sess.live_branches.remove(branch_id);
            let fallback_pair = if branch_live.is_none() {
                sess.live.as_ref().and_then(|live| {
                    if !live.client.peer().is_closed() && sess.state.header.agent_id == agent_id {
                        Some((
                            live.client.clone(),
                            live.init_result.supports_close_session(),
                            live.init_result.supports_delete_session(),
                        ))
                    } else {
                        None
                    }
                })
            } else {
                None
            };
            let teardown_guard = branch_live
                .as_ref()
                .map(|_| self.begin_in_flight_teardown());
            (
                agent_id,
                acp_sid,
                branch_live,
                teardown_guard,
                fallback_pair,
            )
        };

        let (closed_upstream, delete_outcome) = match (target_acp_sid.as_deref(), branch_live) {
            (Some(acp_sid), Some(live)) => {
                let mut shutdown_rx = self.inner.shutdown_tx.subscribe();
                let res = if *shutdown_rx.borrow() {
                    (false, BranchDisposalOutcome::SkippedUnsupported)
                } else {
                    tokio::select! {
                        r = live.client.dispose_session(
                            acp_sid,
                            live.init_result.supports_close_session(),
                            live.init_result.supports_delete_session(),
                        ) => r,
                        _ = shutdown_rx.changed() => {
                            (false, BranchDisposalOutcome::SkippedUnsupported)
                        }
                    }
                };
                Self::finish_teardown_handles(vec![live], teardown_guard).await;
                res
            }
            (None, Some(live)) => {
                Self::finish_teardown_handles(vec![live], teardown_guard).await;
                (false, BranchDisposalOutcome::SkippedUnsupported)
            }
            (Some(acp_sid), None) => match fallback_live_caps {
                Some((client, supports_close, supports_delete)) => {
                    client
                        .dispose_session(acp_sid, supports_close, supports_delete)
                        .await
                }
                None => (false, BranchDisposalOutcome::SkippedUnsupported),
            },
            (None, None) => (false, BranchDisposalOutcome::SkippedUnsupported),
        };

        {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(session_id) {
                let mut changed = false;
                for handle in &mut sess.state.branch_handles {
                    if handle.branch_id == branch_id
                        && handle.agent_profile_id == target_agent
                        && handle.status != BranchHandleStatus::Disposed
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
            session_id: session_id.to_string(),
            branch_id: branch_id.to_string(),
            agent_profile_id: target_agent,
            acp_session_id: target_acp_sid,
            reason,
            closed_upstream,
            delete_outcome,
        };
        self.emit_typed("session.branch.disposed", corr_id, &event);
        Some(event)
    }
}
