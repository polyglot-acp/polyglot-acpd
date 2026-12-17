//! Interactive multi-turn side-branch follow-ups (hot reuse, cold native `session/resume`, and
//! `session/new` handoff fallback), Turn Graph curation metadata updates, restoration, and
//! pull-on-demand peer/mainline peek (`ADR 0007`, `ADR 0003 §2.2`).
//!
//! - **Upstream callers:** `crate::runtime::AcpdEngine::handle_envelope`.
//! - **Downstream callees:** `crate::runtime::branch::dispatch`, `crate::state::branch_lifecycle`,
//!   `crate::runtime::session::build_handoff_summary_for_branch`.

use std::time::Instant;

use tracing::warn;

use crate::acp::{ContentBlock, ToolCallStatus};
use crate::hub::{
    BranchHandleStatus, BranchReturnPolicy, BranchTargetSpec, BranchTurnStatus,
    SessionBranchPeekRequest, SessionBranchPeekResult, SessionBranchRestoreRequest,
    SessionBranchSendRequest, SessionBranchUpdateRequest, SideBranchStatus,
};
use crate::now_rfc3339;
use crate::state::{entry_branch_id, entry_id_of, entry_is_detached};

use super::SideBranchRunParams;
use crate::runtime::session::build_handoff_summary_for_branch;
use crate::runtime::AcpdEngine;

impl AcpdEngine {
    /// Pull-on-demand mainline delta & sibling summary index query (`session.branch.peek`).
    pub(in crate::runtime) async fn handle_session_branch_peek(
        &self,
        corr_id: String,
        req: SessionBranchPeekRequest,
    ) {
        let result = {
            let map = self.inner.sessions.lock().await;
            let Some(sess) = map.get(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let data = sess.state.peek_branch(
                req.branch_id.as_deref(),
                req.since_entry_id.as_deref(),
                req.include_sibling_summaries,
                req.read_branch_id.as_deref(),
            );
            SessionBranchPeekResult {
                session_id: req.session_id,
                mainline_epoch: data.mainline_epoch,
                mainline_delta: data.mainline_delta,
                sibling_summaries: data.sibling_summaries,
                peer_entries: data.peer_entries,
            }
        };

        self.emit_typed("session.branch.peek.result", Some(corr_id), &result);
    }

    /// Sends an interactive multi-turn follow-up prompt inside an existing side branch
    /// (`session.branch.send`, ADR 0007 M3). Reuses the branch's live ACP session when open
    /// (prepending `[mainline +N turns since fork]` when `N > 0`), or reconnects cleanly with
    /// branch handoff history strictly sliced to `root -> anchor -> branchTip` when cold.
    pub(in crate::runtime) async fn handle_session_branch_send(
        &self,
        corr_id: String,
        req: SessionBranchSendRequest,
    ) {
        if req.prompt.trim().is_empty() {
            self.emit_error(
                corr_id,
                "invalid_payload",
                "session.branch.send requires a non-empty prompt".to_string(),
            );
            return;
        }
        let now = now_rfc3339();
        let (
            branch,
            header,
            existing_live,
            cold_resume_acp_sid,
            cwd,
            handoff_summary,
            stale_mainline_turns,
            mcp_servers,
            system_prompt,
            env_overrides,
            saved_config_overrides,
        ) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let Some(existing_branch) = sess
                .state
                .side_branches
                .iter()
                .find(|b| b.branch_id == req.branch_id && b.status != SideBranchStatus::Detached)
                .cloned()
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
            if existing_branch.worktree_path.is_some() && !req.bypass_permissions {
                self.emit_error(
                    corr_id,
                    "bypass_permissions_required",
                    format!(
                        "worktree-bound side branch \"{}\" requires bypassPermissions=true",
                        req.branch_id
                    ),
                );
                return;
            }
            if sess.active_branch_turns.contains(&req.branch_id) {
                self.emit_error(
                    corr_id,
                    "branch_busy",
                    format!(
                        "side branch \"{}\" already has a turn in progress",
                        req.branch_id
                    ),
                );
                return;
            }

            let Some((branch, mut ops)) =
                sess.state
                    .apply_branch_user_prompt(&req.branch_id, req.prompt.clone(), &now)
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
            sess.active_branch_turns.insert(req.branch_id.clone());
            sess.cancelled_branches.remove(&req.branch_id);
            if let Some(meta) = sess.branch_runtime.get_mut(&req.branch_id) {
                meta.last_turn_usage = None;
            }
            ops.extend(sess.state.set_branch_turn_status(
                &req.branch_id,
                BranchTurnStatus::Running,
                &now,
            ));
            self.push_ops_and_maybe_flush(sess, ops);

            let saved_config_overrides = sess
                .branch_runtime
                .get(&req.branch_id)
                .map(|m| m.config_overrides.clone())
                .unwrap_or_default();

            let live_pair = sess.live_branches.get(&req.branch_id).and_then(|live| {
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

            // When the branch has no live subprocess handle (cold after restart or idle eviction),
            // capture its latest active upstream ACP session ID so `run_side_branch_turn` can try
            // native `session/resume` first before falling back to `session/new` (`ADR 0003 §2.2`).
            let cold_resume_acp_sid = if live_pair.is_none() {
                sess.state
                    .branch_handles
                    .iter()
                    .rev()
                    .find(|h| {
                        h.branch_id == req.branch_id
                            && h.agent_profile_id == branch.agent_profile_id
                            && h.status == BranchHandleStatus::Active
                            && !h.acp_session_id.trim().is_empty()
                    })
                    .map(|h| h.acp_session_id.clone())
            } else {
                None
            };

            // If cold, build context strictly from `root -> anchor (inclusive) -> branchTip`,
            // NEVER leaking mainline entries appended after `branch.anchor_entry_id` (ADR 0007 §5.1).
            let cold_context = if live_pair.is_none() {
                let mut combined = Vec::new();
                let mut reached_anchor = false;
                for e in &sess.state.entries {
                    if entry_is_detached(e) {
                        continue;
                    }
                    let is_main = entry_branch_id(e).is_none();
                    let is_this_branch = entry_branch_id(e) == Some(req.branch_id.as_str());
                    if is_main {
                        if !reached_anchor {
                            combined.push(e.clone());
                            if entry_id_of(e) == branch.anchor_entry_id {
                                reached_anchor = true;
                            }
                        }
                    } else if is_this_branch {
                        combined.push(e.clone());
                    }
                }
                if matches!(
                    combined.last(),
                    Some(crate::hub::TranscriptEntry::UserPrompt {
                        branch_id: Some(bid),
                        ..
                    }) if bid == &req.branch_id
                ) {
                    combined.pop(); // exclude the follow-up prompt just appended
                }
                build_handoff_summary_for_branch(
                    &combined,
                    false,
                    Some(&req.branch_id),
                    &self.inner.config.host_policy,
                )
            } else {
                None
            };

            let stale_turns = sess
                .state
                .mainline_turns_since_anchor(&branch.anchor_entry_id);
            let cwd = branch
                .worktree_path
                .clone()
                .unwrap_or_else(|| sess.state.header.workspace_path.clone());
            let mcp = if req.mcp_servers.is_empty() {
                sess.mcp_servers.clone()
            } else {
                req.mcp_servers.clone()
            };
            let sys_prompt = req
                .system_prompt
                .clone()
                .or_else(|| sess.system_prompt.clone());
            let mut env = sess.env_overrides.clone();
            env.extend(req.env_overrides.clone());
            (
                branch,
                sess.state.header.clone(),
                live_pair,
                cold_resume_acp_sid,
                cwd,
                cold_context,
                stale_turns,
                mcp,
                sys_prompt,
                env,
                saved_config_overrides,
            )
        };

        self.emit_ack(
            corr_id,
            Some("branch_turn_started".to_string()),
            Some(header),
        );

        let engine = self.clone();
        let session_id = req.session_id;
        let branch_id = req.branch_id;
        let prompt = req.prompt;
        let bypass = req.bypass_permissions;
        let return_policy = branch.return_policy.unwrap_or(BranchReturnPolicy::Manual);

        tokio::spawn(async move {
            let effective_prompt = engine
                .inner
                .config
                .host_policy
                .format_stale_mainline_prompt(stale_mainline_turns, &prompt);
            if let Some((client, acp_sid)) = existing_live {
                let blocks = vec![ContentBlock::Text {
                    text: effective_prompt,
                }];
                let turn_start = Instant::now();
                let prompt_res = client.prompt(&acp_sid, blocks).await;
                let duration_ms = turn_start.elapsed().as_millis() as u64;
                let prompt_usage = prompt_res.as_ref().ok().and_then(|r| r.usage.clone());
                let prompt_err = prompt_res.err();
                // Allow the branch event pump one turn to drain buffered session/update chunks.
                tokio::task::yield_now().await;
                let now_done = now_rfc3339();
                let (should_append_err, pending_disposal) = {
                    let mut map = engine.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(&session_id) {
                        sess.active_branch_turns.remove(&branch_id);
                        let was_cancelled = sess.cancelled_branches.remove(&branch_id);
                        let is_still_active = sess
                            .state
                            .side_branches
                            .iter()
                            .find(|b| b.branch_id == branch_id)
                            .is_some_and(|b| b.status == SideBranchStatus::Active);
                        let should_err = prompt_err.is_some() && !was_cancelled && is_still_active;
                        let tool_status = if should_err || was_cancelled {
                            ToolCallStatus::Failed
                        } else {
                            ToolCallStatus::Completed
                        };
                        let mut ops = sess.state.finalize_branch_open_entries(
                            &branch_id,
                            &now_done,
                            tool_status,
                        );
                        let (buffered_usage, model_id, model_label) = sess
                            .branch_runtime
                            .get_mut(&branch_id)
                            .map(|m| {
                                (
                                    m.last_turn_usage.take(),
                                    m.model_id.clone(),
                                    m.model_label.clone(),
                                )
                            })
                            .unwrap_or((None, None, None));
                        let final_usage = prompt_usage.or(buffered_usage);
                        ops.extend(sess.state.stamp_branch_turn_telemetry(
                            &branch_id,
                            final_usage,
                            Some(duration_ms),
                            model_id,
                            model_label,
                            &now_done,
                        ));
                        let next_turn_status = if should_err {
                            BranchTurnStatus::Error
                        } else {
                            BranchTurnStatus::Idle
                        };
                        ops.extend(sess.state.set_branch_turn_status(
                            &branch_id,
                            next_turn_status,
                            &now_done,
                        ));
                        if !ops.is_empty() {
                            engine.push_ops_and_maybe_flush(sess, ops);
                        }
                        let pending = sess.pending_branch_disposals.remove(&branch_id);
                        (should_err, pending)
                    } else {
                        (false, None)
                    }
                };
                if should_append_err {
                    if let Some(err) = prompt_err {
                        warn!("side branch {branch_id} follow-up prompt failed: {err}");
                        engine
                            .append_branch_error_note(
                                &session_id,
                                &branch_id,
                                &branch.agent_profile_id,
                                format!("Branch follow-up error: {err}"),
                            )
                            .await;
                    }
                }
                if let Some(reason) = pending_disposal {
                    let _ = engine
                        .dispose_branch_internal(
                            &session_id,
                            &branch_id,
                            Some(branch.agent_profile_id.clone()),
                            reason,
                            None,
                        )
                        .await;
                    engine.emit(engine.build_incremental_inventory_envelope().await);
                }
            } else {
                let target = BranchTargetSpec {
                    agent_profile_id: branch.agent_profile_id.clone(),
                    title: branch.title.clone(),
                    worktree_path: branch.worktree_path.clone(),
                    bypass_permissions: bypass,
                    config_overrides: saved_config_overrides,
                };
                engine
                    .run_side_branch_turn(SideBranchRunParams {
                        session_id,
                        branch,
                        target,
                        cwd,
                        prompt_blocks: vec![ContentBlock::Text {
                            text: effective_prompt,
                        }],
                        handoff_summary,
                        fork_source_acp_sid: None,
                        resume_acp_sid: cold_resume_acp_sid,
                        mcp_servers,
                        system_prompt,
                        env_overrides,
                        return_policy,
                        auto_land: false,
                        auto_land_merge_group_id: None,
                        direct_insert_max_chars: None,
                    })
                    .await;
            }
        });
    }

    /// Updates curated Turn Graph metadata (title, pinned, tags) on a side branch (`session.branch.update`).
    pub(in crate::runtime) async fn handle_session_branch_update(
        &self,
        corr_id: String,
        req: SessionBranchUpdateRequest,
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
            let Some(ops) = sess.state.update_side_branch(
                &req.branch_id,
                req.title,
                req.pinned,
                req.tags,
                &now,
            ) else {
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
            self.push_ops_and_maybe_flush(sess, ops);
            sess.state.header.clone()
        };
        self.emit_ack(corr_id, Some("branch_updated".to_string()), Some(header));
    }

    /// Restores a previously pruned (`detached`) side branch (`session.branch.restore`, Undo prune).
    pub(in crate::runtime) async fn handle_session_branch_restore(
        &self,
        corr_id: String,
        req: SessionBranchRestoreRequest,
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
            let Some(ops) = sess.state.restore_side_branch(&req.branch_id, &now) else {
                self.emit_error(
                    corr_id,
                    "not_found",
                    format!(
                        "detached side branch \"{}\" not found in session \"{}\"",
                        req.branch_id, req.session_id
                    ),
                );
                return;
            };
            self.push_ops_and_maybe_flush(sess, ops);
            sess.state.header.clone()
        };
        self.emit_ack(corr_id, Some("branch_restored".to_string()), Some(header));
        self.emit(self.build_incremental_inventory_envelope().await);
    }
}
