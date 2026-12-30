//! Single and batch side-branch landing onto canonical `main` (`session.branch.land` /
//! `session.branch.land_batch`, `ADR 0007 M2/M3/v2`).
//!
//! - **Upstream callers:** `crate::runtime::AcpdEngine::handle_envelope`.
//! - **Downstream callees:** `crate::state::branch_landing`, `crate::runtime::branch::summarize`,
//!   `crate::runtime::branch::disposal`.

use std::collections::HashSet;

use crate::hub::{
    BranchDisposalOutcome, BranchDisposalReason, BranchLandedBy, SessionBranchLandBatchItem,
    SessionBranchLandBatchRequest, SessionBranchLandBatchResult, SessionBranchLandRequest,
    SessionBranchLandResult, SessionStatus, SideBranchStatus,
};
use crate::now_rfc3339;
use crate::state::BranchLandError;

use super::disposal::close_live_handle;
use super::summarize::{build_branch_summary_context, BranchSummaryContext};
use crate::runtime::AcpdEngine;

impl AcpdEngine {
    /// Lands a side branch back onto canonical `main` (`session.branch.land`, ADR 0007 M2/M3/v2).
    ///
    /// When `summary_text` is omitted, `!skip_summarization`, and the branch has `assistant_turns > 1`
    /// or latest reply length `> inline_max_chars`, runs ADR 0007 §3.4 natural summarization (Path A
    /// native `session/fork` with immediate close+delete, or Path B ephemeral `session/new` fallback,
    /// degrading cleanly to folded verbatim on error/timeout).
    ///
    /// When invoked mid-turn (e.g. autonomous `polyglot_branch_return` MCP tool call), terminal
    /// upstream disposal is cleanly deferred until the active turn completes so the calling
    /// subprocess is never killed mid-tool-call.
    pub(in crate::runtime) async fn handle_session_branch_land(
        &self,
        corr_id: String,
        req: SessionBranchLandRequest,
    ) {
        let has_explicit_summary = req
            .summary_text
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());

        // Pre-validate and snapshot summarization context before dropping the session lock.
        let summary_ctx = {
            let map = self.inner.sessions.lock().await;
            let Some(sess) = map.get(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let Some(branch) =
                sess.state.side_branches.iter().find(|b| {
                    b.branch_id == req.branch_id && b.status != SideBranchStatus::Detached
                })
            else {
                self.emit_error(
                    corr_id,
                    "not_found",
                    format!(
                        "active side branch \"{}\" not found in session \"{}\"",
                        req.branch_id, req.session_id
                    ),
                );
                return;
            };
            if !has_explicit_summary {
                let Some(stats) = sess
                    .state
                    .branch_summarization_stats(&req.branch_id, req.direct_insert_max_chars)
                else {
                    self.emit_error(
                        corr_id,
                        "empty_branch",
                        format!(
                            "side branch \"{}\" has no assistant reply to land; supply summaryText explicitly",
                            req.branch_id
                        ),
                    );
                    return;
                };
                if stats.needs_summarization && !req.skip_summarization {
                    Some(build_branch_summary_context(
                        sess,
                        branch,
                        self.inner
                            .config
                            .runtime
                            .branch_limits
                            .ephemeral_summary_max_transcript_chars,
                    ))
                } else {
                    None
                }
            } else {
                None
            }
        };

        let generated_summary = if let Some(ctx) = summary_ctx {
            self.summarize_branch(ctx).await
        } else {
            None
        };
        let summarized = generated_summary.is_some();
        let effective_summary_text = if has_explicit_summary {
            req.summary_text
        } else {
            generated_summary
        };

        let now = now_rfc3339();
        let landed_by = req.landed_by.or(Some(BranchLandedBy::User));
        let (outcome, old_live, disposal_deferred) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let mut landed = match sess.state.try_land_side_branch(
                &req.branch_id,
                effective_summary_text,
                req.direct_insert_max_chars,
                req.switch_adopted,
                req.replace_summary_entry_id,
                landed_by,
                req.merge_group_id,
                &now,
            ) {
                Ok(ok) => ok,
                Err(BranchLandError::NotFound(_)) => {
                    self.emit_error(
                        corr_id,
                        "not_found",
                        format!(
                            "active side branch \"{}\" not found in session \"{}\"",
                            req.branch_id, req.session_id
                        ),
                    );
                    return;
                }
                Err(BranchLandError::EmptyBranch(_)) => {
                    self.emit_error(
                        corr_id,
                        "empty_branch",
                        format!(
                            "side branch \"{}\" has no assistant reply to land; supply summaryText explicitly",
                            req.branch_id
                        ),
                    );
                    return;
                }
            };

            let old_live = if landed.mutated_existing_mainline {
                let taken = sess.detach_live();
                sess.live_synced_up_to_entry_id = None;
                sess.unseen_mainline_entry_ids.clear();
                sess.state.acp_session_id = None;
                sess.state.header.is_connected = false;
                sess.pending_handoff_context = None;
                for aff in sess.provider_affinities.values_mut() {
                    if !aff.invalidated && aff.mainline_epoch < landed.mainline_epoch {
                        aff.invalidated = true;
                    }
                }
                landed.ops.push(sess.affinities_replace_op());
                if sess.semantic.take_background_dirty() {
                    landed.ops.push(sess.background_tasks_replace_op());
                }
                taken
            } else {
                if matches!(
                    sess.state.header.status,
                    SessionStatus::Running
                        | SessionStatus::Connecting
                        | SessionStatus::NeedsPermission
                ) {
                    sess.unseen_mainline_entry_ids
                        .push(landed.summary_entry_id.clone());
                }
                None
            };

            let deferred =
                if req.dispose_upstream && sess.active_branch_turns.contains(&req.branch_id) {
                    sess.pending_branch_disposals
                        .insert(req.branch_id.clone(), BranchDisposalReason::Landed);
                    true
                } else {
                    false
                };

            self.push_ops_and_maybe_flush(sess, landed.ops.clone());
            (landed, old_live, deferred)
        };

        close_live_handle(old_live).await;

        let mut disposed_upstream = false;
        if req.dispose_upstream && !disposal_deferred {
            let evt = self
                .dispose_branch_internal(
                    &req.session_id,
                    &req.branch_id,
                    Some(outcome.agent_profile_id.clone()),
                    BranchDisposalReason::Landed,
                    None,
                )
                .await;
            if let Some(ev) = evt {
                disposed_upstream =
                    ev.closed_upstream || ev.delete_outcome == BranchDisposalOutcome::Deleted;
            }
        }

        let res = SessionBranchLandResult {
            session_id: req.session_id,
            branch_id: req.branch_id,
            summary_entry_id: outcome.summary_entry_id,
            direct_inserted: outcome.direct_inserted,
            disposed_upstream,
            disposal_deferred,
            replaced_existing: outcome.replaced_existing,
            mainline_epoch: Some(outcome.mainline_epoch),
            merge_group_id: outcome.merge_group_id,
            summarized,
        };
        self.emit_typed("session.branch.land.result", Some(corr_id), &res);
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    /// Atomically lands multiple side branches onto `main` in exact caller-specified order
    /// (`session.branch.land_batch`, ADR 0007).
    // Legacy complexity (28/25); split during follow-up refactor.
    #[allow(clippy::cognitive_complexity)]
    pub(in crate::runtime) async fn handle_session_branch_land_batch(
        &self,
        corr_id: String,
        req: SessionBranchLandBatchRequest,
    ) {
        if req.branch_ids.is_empty() {
            self.emit_error(
                corr_id,
                "invalid_payload",
                "session.branch.land_batch requires at least one branchId".to_string(),
            );
            return;
        }

        let mut ordered_ids: Vec<String> = Vec::new();
        let mut seen_ids: HashSet<String> = HashSet::new();
        for bid in &req.branch_ids {
            let trimmed = bid.trim();
            if !trimmed.is_empty() && seen_ids.insert(trimmed.to_string()) {
                ordered_ids.push(trimmed.to_string());
            }
        }
        if ordered_ids.is_empty() {
            self.emit_error(
                corr_id,
                "invalid_payload",
                "session.branch.land_batch requires at least one non-empty branchId".to_string(),
            );
            return;
        }

        // Pre-validate all target branches and gather any summarization contexts before locking for commit.
        let to_summarize: Vec<(String, BranchSummaryContext)> = {
            let map = self.inner.sessions.lock().await;
            let Some(sess) = map.get(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let mut contexts = Vec::new();
            for bid in &ordered_ids {
                let Some(branch) = sess
                    .state
                    .side_branches
                    .iter()
                    .find(|b| b.branch_id == *bid && b.status != SideBranchStatus::Detached)
                else {
                    self.emit_error(
                        corr_id,
                        "not_found",
                        format!(
                            "active side branch \"{bid}\" not found in session \"{}\"",
                            req.session_id
                        ),
                    );
                    return;
                };
                let has_explicit = req
                    .summary_texts
                    .get(bid)
                    .is_some_and(|s| !s.trim().is_empty());
                if !has_explicit {
                    let Some(stats) = sess
                        .state
                        .branch_summarization_stats(bid, req.direct_insert_max_chars)
                    else {
                        self.emit_error(
                            corr_id,
                            "empty_branch",
                            format!(
                                "side branch \"{bid}\" has no assistant reply to land; supply summaryTexts explicitly"
                            ),
                        );
                        return;
                    };
                    if stats.needs_summarization && !req.skip_summarization {
                        contexts.push((
                            bid.clone(),
                            build_branch_summary_context(
                                sess,
                                branch,
                                self.inner
                                    .config
                                    .runtime
                                    .branch_limits
                                    .ephemeral_summary_max_transcript_chars,
                            ),
                        ));
                    }
                }
            }
            contexts
        };

        let mut effective_summary_texts = req.summary_texts.clone();
        let mut summarized_branch_ids: HashSet<String> = HashSet::new();
        if !to_summarize.is_empty() {
            let mut join_set = tokio::task::JoinSet::new();
            for (bid, ctx) in to_summarize {
                let engine = self.clone();
                join_set.spawn(async move { (bid, engine.summarize_branch(ctx).await) });
            }
            while let Some(joined) = join_set.join_next().await {
                if let Ok((bid, Some(summary))) = joined {
                    effective_summary_texts.insert(bid.clone(), summary);
                    summarized_branch_ids.insert(bid);
                }
            }
        }

        let now = now_rfc3339();
        let landed_by = req.landed_by.or(Some(BranchLandedBy::User));
        let (outcome, old_live, deferred_set) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let mut landed = match sess.state.try_land_side_branches_batch(
                &req.branch_ids,
                &effective_summary_texts,
                req.direct_insert_max_chars,
                req.switch_adopted,
                landed_by,
                req.merge_group_id,
                &now,
            ) {
                Ok(ok) => ok,
                Err(BranchLandError::NotFound(bid)) => {
                    self.emit_error(
                        corr_id,
                        "not_found",
                        format!(
                            "active side branch \"{bid}\" not found in session \"{}\"",
                            req.session_id
                        ),
                    );
                    return;
                }
                Err(BranchLandError::EmptyBranch(bid)) => {
                    self.emit_error(
                        corr_id,
                        "empty_branch",
                        format!(
                            "side branch \"{bid}\" has no assistant reply to land; supply summaryTexts explicitly"
                        ),
                    );
                    return;
                }
            };

            let old_live = if landed.mutated_existing_mainline {
                let taken = sess.detach_live();
                sess.live_synced_up_to_entry_id = None;
                sess.unseen_mainline_entry_ids.clear();
                sess.state.acp_session_id = None;
                sess.state.header.is_connected = false;
                sess.pending_handoff_context = None;
                for aff in sess.provider_affinities.values_mut() {
                    if !aff.invalidated && aff.mainline_epoch < landed.mainline_epoch {
                        aff.invalidated = true;
                    }
                }
                landed.ops.push(sess.affinities_replace_op());
                if sess.semantic.take_background_dirty() {
                    landed.ops.push(sess.background_tasks_replace_op());
                }
                taken
            } else {
                if matches!(
                    sess.state.header.status,
                    SessionStatus::Running
                        | SessionStatus::Connecting
                        | SessionStatus::NeedsPermission
                ) {
                    for item in &landed.items {
                        sess.unseen_mainline_entry_ids
                            .push(item.summary_entry_id.clone());
                    }
                }
                None
            };

            let mut deferred = HashSet::new();
            if req.dispose_upstream {
                for item in &landed.items {
                    if sess.active_branch_turns.contains(&item.branch_id) {
                        sess.pending_branch_disposals
                            .insert(item.branch_id.clone(), BranchDisposalReason::Landed);
                        deferred.insert(item.branch_id.clone());
                    }
                }
            }

            self.push_ops_and_maybe_flush(sess, landed.ops.clone());
            (landed, old_live, deferred)
        };

        close_live_handle(old_live).await;

        let mut result_items = Vec::with_capacity(outcome.items.len());
        for item in outcome.items {
            let is_deferred = deferred_set.contains(&item.branch_id);
            let mut disposed_upstream = false;
            if req.dispose_upstream && !is_deferred {
                let evt = self
                    .dispose_branch_internal(
                        &req.session_id,
                        &item.branch_id,
                        Some(item.agent_profile_id.clone()),
                        BranchDisposalReason::Landed,
                        None,
                    )
                    .await;
                if let Some(ev) = evt {
                    disposed_upstream =
                        ev.closed_upstream || ev.delete_outcome == BranchDisposalOutcome::Deleted;
                }
            }
            let item_summarized = summarized_branch_ids.contains(&item.branch_id);
            result_items.push(SessionBranchLandBatchItem {
                branch_id: item.branch_id,
                summary_entry_id: item.summary_entry_id,
                direct_inserted: item.direct_inserted,
                disposed_upstream,
                disposal_deferred: is_deferred,
                replaced_existing: item.replaced_existing,
                summarized: item_summarized,
            });
        }

        let res = SessionBranchLandBatchResult {
            session_id: req.session_id,
            mainline_epoch: outcome.mainline_epoch,
            merge_group_id: outcome.merge_group_id,
            items: result_items,
        };
        self.emit_typed("session.branch.land_batch.result", Some(corr_id), &res);
        self.emit(self.build_incremental_inventory_envelope().await);
    }
}
