//! Side-branch orchestration, mainline reset/undo, follow-up cold resume, landing, summarization,
//! permission guards, and terminal disposal (`ADR 0003 §1`, `ADR 0007`).
//!
//! - **Upstream callers:** `crate::runtime::AcpdEngine::handle_envelope`.
//! - **Downstream callees:** `crate::state` pure branch transitions, `crate::config::{RuntimeConfig, HostPolicy}`,
//!   `crate::providers` ACP clients & quirk adapters.

mod dispatch;
mod disposal;
mod followup;
mod landing;
mod permission;
mod summarize;

#[cfg(test)]
pub(crate) use self::permission::{
    append_branch_scope_to_url, build_branch_context_directive, decide_side_branch_permission,
    prepare_side_branch_mcp_servers,
};

use std::collections::{BTreeMap, HashSet};
#[cfg(test)]
use std::sync::atomic::Ordering;

use serde_json::Value;

use crate::acp::ContentBlock;
use crate::hub::{
    BranchReturnPolicy, BranchTargetSpec, SessionMainlineResetRequest, SessionMainlineResetResult,
    SessionMainlineUndoResetRequest, SideBranchRecord, TranscriptDeltaOp,
};
use crate::now_rfc3339;
use crate::state::MainlineResetError;

use super::AcpdEngine;

/// Parameters passed to [`AcpdEngine::run_side_branch_turn`] for spawning or resuming an isolated
/// side-branch ACP subprocess (`ADR 0007`, `ADR 0003 §2.2`).
pub(super) struct SideBranchRunParams {
    /// Owning canonical Polyglot session identifier.
    pub(super) session_id: String,
    /// Snapshot of the target side-branch metadata record.
    pub(super) branch: SideBranchRecord,
    /// Target provider profile, worktree binding, bypass flag, and per-branch config overrides.
    pub(super) target: BranchTargetSpec,
    /// Working directory bound to the spawned/resumed ACP subprocess (worktree or session root).
    pub(super) cwd: String,
    /// Prompt content blocks sent on this side-branch turn.
    pub(super) prompt_blocks: Vec<ContentBlock>,
    /// Context summary injected only when native `session/resume` and `session/fork` are unavailable.
    pub(super) handoff_summary: Option<String>,
    /// Upstream ACP session ID to fork natively from canonical mainline (`session/fork`), if eligible.
    pub(super) fork_source_acp_sid: Option<String>,
    /// Existing upstream ACP session ID recorded for this branch, tried first via native
    /// `session/resume` on cold follow-up before falling back to `session/new` (`ADR 0003 §2.2`).
    pub(super) resume_acp_sid: Option<String>,
    /// Raw host MCP servers (sanitized and branch-scoped via `HostPolicy`).
    pub(super) mcp_servers: Vec<Value>,
    /// Optional base system prompt merged with host branch context directives.
    pub(super) system_prompt: Option<Value>,
    /// Merged environment overrides applied to the child provider process.
    pub(super) env_overrides: BTreeMap<String, String>,
    /// Landing / return policy (`Direct`, `Manual`, or `AgentDecided`).
    pub(super) return_policy: BranchReturnPolicy,
    /// When `true`, automatically lands the completed single-turn reply back onto `main`.
    pub(super) auto_land: bool,
    /// Shared merge-group ID used when multiple direct-return siblings auto-land together.
    pub(super) auto_land_merge_group_id: Option<String>,
    /// Optional per-request override for the inline direct-insert character threshold.
    pub(super) direct_insert_max_chars: Option<usize>,
}

impl AcpdEngine {
    #[cfg(test)]
    pub(crate) fn set_summary_timeouts_for_test(&self, fork_ms: u64, ephemeral_ms: u64) {
        self.inner
            .summary_fork_timeout_ms
            .store(fork_ms, Ordering::Relaxed);
        self.inner
            .summary_ephemeral_timeout_ms
            .store(ephemeral_ms, Ordering::Relaxed);
    }

    pub(super) async fn handle_session_mainline_reset(
        &self,
        corr_id: String,
        req: SessionMainlineResetRequest,
    ) {
        let now = now_rfc3339();
        let (result, detached, was_no_op) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let mut outcome = match sess.state.try_reset_mainline(
                &req.anchor_entry_id,
                req.include_anchor,
                &now,
            ) {
                Ok(ok) => ok,
                Err(MainlineResetError::AnchorNotFound(_)) => {
                    self.emit_error(
                        corr_id,
                        "not_found",
                        format!(
                            "mainline anchor entry \"{}\" not found in session \"{}\"",
                            req.anchor_entry_id, req.session_id
                        ),
                    );
                    return;
                }
                Err(MainlineResetError::CannotResetFirstTurn(_)) => {
                    self.emit_error(
                        corr_id,
                        "cannot_reset_first_turn",
                        format!(
                            "cannot reset first active turn \"{}\" with includeAnchor=true; a session cannot become empty",
                            req.anchor_entry_id
                        ),
                    );
                    return;
                }
            };

            if outcome.no_op {
                (
                    SessionMainlineResetResult {
                        session_id: req.session_id.clone(),
                        anchor_entry_id: req.anchor_entry_id,
                        previous_epoch: outcome.previous_epoch,
                        mainline_epoch: outcome.mainline_epoch,
                        detached_entry_ids: Vec::new(),
                        detached_branch_ids: Vec::new(),
                        unlanded_branch_ids: Vec::new(),
                        invalidated_handle_keys: Vec::new(),
                        no_op: true,
                    },
                    super::DetachedTeardown::empty(),
                    true,
                )
            } else {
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
                // Disconnect any active live upstream session and any detached branch handles.
                let old_live = sess.detach_live();
                sess.live_synced_up_to_entry_id = None;
                sess.unseen_mainline_entry_ids.clear();
                let detached_set: HashSet<&str> = outcome
                    .detached_branch_ids
                    .iter()
                    .map(String::as_str)
                    .collect();
                let mut old_branch_lives = Vec::new();
                let keys_to_remove: Vec<String> = sess
                    .live_branches
                    .keys()
                    .filter(|k| detached_set.contains(k.as_str()))
                    .cloned()
                    .collect();
                for k in keys_to_remove {
                    sess.active_branch_turns.remove(&k);
                    sess.pending_branch_disposals.remove(&k);
                    sess.cancelled_branches.insert(k.clone());
                    if let Some(h) = sess.live_branches.remove(&k) {
                        old_branch_lives.push(h);
                    }
                }
                sess.state.acp_session_id = None;
                sess.state.header.is_connected = false;
                sess.pending_handoff_context = None;
                sess.last_auto_compacted_context_used = None;
                sess.auto_compact_halted = false;
                let _ = sess.state.settle_all_running_subagents(
                    crate::hub::SubagentStatus::Cancelled,
                    true,
                    &now,
                );

                let mut ops = vec![
                    TranscriptDeltaOp::MainlineReset {
                        anchor_entry_id: req.anchor_entry_id.clone(),
                        previous_epoch: outcome.previous_epoch,
                        mainline_epoch: outcome.mainline_epoch,
                        detached_entry_ids: outcome.detached_entry_ids.clone(),
                        detached_branch_ids: outcome.detached_branch_ids.clone(),
                        unlanded_branch_ids: outcome.unlanded_branch_ids.clone(),
                    },
                    TranscriptDeltaOp::SideBranchesReplace {
                        side_branches: sess.state.side_branches.clone(),
                    },
                    TranscriptDeltaOp::BranchHandlesReplace {
                        branch_handles: sess.state.branch_handles.clone(),
                    },
                    sess.affinities_replace_op(),
                ];
                if !sess.state.subagents.is_empty() {
                    ops.push(TranscriptDeltaOp::SubagentsReplace {
                        subagents: sess.state.subagents.clone(),
                    });
                }
                if sess.semantic.take_background_dirty() {
                    ops.push(sess.background_tasks_replace_op());
                }
                self.push_ops_and_maybe_flush(sess, ops);

                let mut to_close = old_branch_lives;
                if let Some(live) = old_live {
                    to_close.push(live);
                }
                let detached = self.track_detached_handles(to_close);

                (
                    SessionMainlineResetResult {
                        session_id: req.session_id.clone(),
                        anchor_entry_id: req.anchor_entry_id,
                        previous_epoch: outcome.previous_epoch,
                        mainline_epoch: outcome.mainline_epoch,
                        detached_entry_ids: outcome.detached_entry_ids,
                        detached_branch_ids: outcome.detached_branch_ids,
                        unlanded_branch_ids: outcome.unlanded_branch_ids,
                        invalidated_handle_keys: outcome.invalidated_handle_keys,
                        no_op: false,
                    },
                    detached,
                    false,
                )
            }
        };

        if !was_no_op {
            detached.finish().await;
        }

        self.emit_typed("session.mainline.reset.result", Some(corr_id), &result);
        if !was_no_op {
            self.emit(self.build_incremental_inventory_envelope().await);
        }
    }

    pub(super) async fn handle_session_mainline_undo_reset(
        &self,
        corr_id: String,
        req: SessionMainlineUndoResetRequest,
    ) {
        let now = now_rfc3339();
        let (header, old_live) = {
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
            // Disconnect any post-reset live session and invalidate prior-epoch affinities
            // so the next mainline turn cleanly replays the restored canonical transcript.
            let old_live = sess.detach_live();
            sess.live_synced_up_to_entry_id = None;
            sess.unseen_mainline_entry_ids.clear();
            sess.state.acp_session_id = None;
            sess.state.header.is_connected = false;
            sess.pending_handoff_context = None;
            for aff in sess.provider_affinities.values_mut() {
                if !aff.invalidated && aff.mainline_epoch < outcome.mainline_epoch {
                    aff.invalidated = true;
                }
            }

            let mut ops = vec![
                TranscriptDeltaOp::MainlineUndoReset {
                    restored_epoch: outcome.restored_epoch,
                    mainline_epoch: outcome.mainline_epoch,
                    restored_entry_ids: outcome.restored_entry_ids,
                    restored_branch_ids: outcome.restored_branch_ids,
                },
                TranscriptDeltaOp::SideBranchesReplace {
                    side_branches: sess.state.side_branches.clone(),
                },
                TranscriptDeltaOp::BranchHandlesReplace {
                    branch_handles: sess.state.branch_handles.clone(),
                },
                sess.affinities_replace_op(),
            ];
            if !sess.state.subagents.is_empty() {
                ops.push(TranscriptDeltaOp::SubagentsReplace {
                    subagents: sess.state.subagents.clone(),
                });
            }
            if sess.semantic.take_background_dirty() {
                ops.push(sess.background_tasks_replace_op());
            }
            self.push_ops_and_maybe_flush(sess, ops);
            (
                sess.state.header.clone(),
                self.track_detached_live(old_live),
            )
        };

        old_live.finish().await;

        self.emit_ack(
            corr_id,
            Some("mainline_reset_undone".to_string()),
            Some(header),
        );
        self.emit(self.build_incremental_inventory_envelope().await);
    }
}
