//! Linear mainline reset, undo, parallel side-branch broadcast/fork, landing, pruning,
//! pull-on-demand peek, and terminal side-branch disposal handlers (ADR 0007 M1 + M2).

use std::collections::BTreeMap;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::mpsc;
use tracing::warn;
use uuid::Uuid;

use crate::acp::{
    parse_session_update, ContentBlock, ParsedSessionUpdate, PermissionRequest,
    SessionUpdateNotification,
};
use crate::client::AcpClient;
use crate::hub::{
    BranchDisposalOutcome, BranchDisposalReason, BranchHandleRecord, BranchHandleStatus,
    BranchTargetSpec, SessionBranchBroadcastRequest, SessionBranchBroadcastResult,
    SessionBranchDisposeRequest, SessionBranchDisposedEvent, SessionBranchForkRequest,
    SessionBranchLandRequest, SessionBranchLandResult, SessionBranchPeekRequest,
    SessionBranchPeekResult, SessionBranchPruneRequest, SessionBranchRestoreRequest,
    SessionBranchSendRequest, SessionBranchUpdateRequest, SessionMainlineResetRequest,
    SessionMainlineResetResult, SessionMainlineUndoResetRequest, SideBranchRecord,
    TranscriptDeltaOp,
};
use crate::now_rfc3339;
use crate::reducer::{entry_branch_id, entry_id_of, entry_is_detached};
use crate::transport::PeerEvent;

use super::session::build_handoff_summary;
use super::{AcpdEngine, LiveAgentHandle};

/// Maximum fan-out depth allowed by ADR 0007 (`main` -> depth 1 side branch only).
const MAX_FANOUT_DEPTH: u64 = 1;

impl AcpdEngine {
    pub(super) async fn handle_session_mainline_reset(
        &self,
        corr_id: String,
        req: SessionMainlineResetRequest,
    ) {
        let now = now_rfc3339();
        let (result, old_live, old_branch_lives) = {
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
            // Disconnect any active live upstream session and any detached branch handles.
            let old_live = sess.live.take();
            let detached_set: std::collections::HashSet<&str> = outcome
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
                if let Some(h) = sess.live_branches.remove(&k) {
                    old_branch_lives.push(h);
                }
            }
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
                old_branch_lives,
            )
        };

        if let Some(mut live) = old_live {
            live.client.close().await;
            if let Some(mut child) = live.child.take() {
                child.kill_tree().await;
            }
        }
        for mut live in old_branch_lives {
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

    /// Fans out a single prompt in parallel across one or more target models as isolated
    /// attached side branches (`session.branch.broadcast`, ADR 0007 M2).
    pub(super) async fn handle_session_branch_broadcast(
        &self,
        corr_id: String,
        req: SessionBranchBroadcastRequest,
    ) {
        if req.fanout_depth >= MAX_FANOUT_DEPTH {
            self.emit_error(
                corr_id,
                "max_fanout_depth_exceeded",
                format!(
                    "fan-out depth {} exceeds maximum allowed depth {}",
                    req.fanout_depth + 1,
                    MAX_FANOUT_DEPTH
                ),
            );
            return;
        }
        if req.targets.is_empty() {
            self.emit_error(
                corr_id,
                "invalid_payload",
                "session.branch.broadcast requires at least one target".to_string(),
            );
            return;
        }
        for target in &req.targets {
            if target.worktree_path.is_some() && !target.bypass_permissions {
                self.emit_error(
                    corr_id,
                    "bypass_permissions_required",
                    format!(
                        "worktree-bound side branch for \"{}\" requires bypassPermissions=true",
                        target.agent_profile_id
                    ),
                );
                return;
            }
        }

        let now = now_rfc3339();
        let (
            anchor_entry_id,
            mainline_epoch,
            workspace_path,
            handoff_summary,
            created_branches,
            base_mcp_servers,
            base_system_prompt,
            base_env_overrides,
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

            let mut ops = Vec::new();
            let anchor_id = if let Some(explicit_anchor) = req
                .anchor_entry_id
                .as_deref()
                .filter(|s| !s.trim().is_empty())
            {
                let exists = sess.state.entries.iter().any(|e| {
                    entry_id_of(e) == explicit_anchor
                        && !entry_is_detached(e)
                        && entry_branch_id(e).is_none()
                });
                if !exists {
                    self.emit_error(
                        corr_id,
                        "not_found",
                        format!("anchor entry \"{explicit_anchor}\" not found on mainline"),
                    );
                    return;
                }
                explicit_anchor.to_string()
            } else {
                let prompt_ops =
                    sess.state
                        .apply_user_prompt(req.prompt.clone(), &now, false, None, None, None);
                let created_id = sess
                    .state
                    .entries
                    .last()
                    .map(|e| entry_id_of(e).to_string())
                    .unwrap_or_else(|| format!("anchor_{}", Uuid::new_v4().simple()));
                ops.extend(prompt_ops);
                created_id
            };

            // Build handoff context strictly from active mainline entries up to the anchor
            // (excluding the newly appended prompt itself so it does not echo twice).
            let anchor_pos = sess
                .state
                .entries
                .iter()
                .position(|e| entry_id_of(e) == anchor_id)
                .unwrap_or(sess.state.entries.len());
            let prior_entries = if req.anchor_entry_id.is_some() {
                &sess.state.entries[..=anchor_pos.min(sess.state.entries.len().saturating_sub(1))]
            } else {
                &sess.state.entries[..anchor_pos]
            };
            let handoff_summary = build_handoff_summary(prior_entries, false);

            let mut created_branches = Vec::with_capacity(req.targets.len());
            for target in &req.targets {
                let branch_id = format!(
                    "br_{}_{}",
                    target.agent_profile_id,
                    &Uuid::new_v4().simple().to_string()[..8]
                );
                let record = sess.state.create_side_branch(
                    branch_id,
                    anchor_id.clone(),
                    target.agent_profile_id.clone(),
                    target.title.clone(),
                    target.worktree_path.clone(),
                    &now,
                );
                created_branches.push(record);
            }

            ops.push(TranscriptDeltaOp::SideBranchesReplace {
                side_branches: sess.state.side_branches.clone(),
            });
            self.push_ops_and_maybe_flush(sess, ops);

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
                anchor_id,
                sess.state.mainline_epoch,
                sess.state.header.workspace_path.clone(),
                handoff_summary,
                created_branches,
                mcp,
                sys_prompt,
                env,
            )
        };

        let result = SessionBranchBroadcastResult {
            session_id: req.session_id.clone(),
            anchor_entry_id,
            mainline_epoch,
            branches: created_branches.clone(),
        };
        self.emit_typed("session.branch.broadcast.result", Some(corr_id), &result);
        self.emit(self.build_incremental_inventory_envelope().await);

        // Spawn one isolated concurrent execution task per target branch.
        for (branch, target) in created_branches.into_iter().zip(req.targets) {
            let engine = self.clone();
            let session_id = req.session_id.clone();
            let prompt = req.prompt.clone();
            let cwd = target
                .worktree_path
                .clone()
                .unwrap_or_else(|| workspace_path.clone());
            let handoff = handoff_summary.clone();
            let mcp = base_mcp_servers.clone();
            let sys_prompt = base_system_prompt.clone();
            let env = base_env_overrides.clone();
            let auto_land = req.auto_land;
            let direct_insert_max_chars = req.direct_insert_max_chars;

            tokio::spawn(async move {
                engine
                    .run_side_branch_turn(SideBranchRunParams {
                        session_id,
                        branch,
                        target,
                        cwd,
                        prompt,
                        handoff_summary: handoff,
                        mcp_servers: mcp,
                        system_prompt: sys_prompt,
                        env_overrides: env,
                        auto_land,
                        direct_insert_max_chars,
                    })
                    .await;
            });
        }
    }

    /// Forks a single attached side branch from any mainline `anchor_entry_id` (`session.branch.fork`).
    pub(super) async fn handle_session_branch_fork(
        &self,
        corr_id: String,
        req: SessionBranchForkRequest,
    ) {
        if let Some(prompt) = req.prompt.filter(|p| !p.trim().is_empty()) {
            let broadcast_req = SessionBranchBroadcastRequest {
                session_id: req.session_id,
                prompt,
                anchor_entry_id: Some(req.anchor_entry_id),
                targets: vec![BranchTargetSpec {
                    agent_profile_id: req.agent_profile_id,
                    title: req.title,
                    worktree_path: req.worktree_path,
                    bypass_permissions: req.bypass_permissions,
                }],
                auto_land: false,
                fanout_depth: req.fanout_depth,
                direct_insert_max_chars: None,
                mcp_servers: req.mcp_servers,
                system_prompt: req.system_prompt,
                env_overrides: req.env_overrides,
            };
            self.handle_session_branch_broadcast(corr_id, broadcast_req)
                .await;
            return;
        }

        if req.fanout_depth >= MAX_FANOUT_DEPTH {
            self.emit_error(
                corr_id,
                "max_fanout_depth_exceeded",
                format!(
                    "fan-out depth {} exceeds maximum allowed depth {}",
                    req.fanout_depth + 1,
                    MAX_FANOUT_DEPTH
                ),
            );
            return;
        }
        if req.worktree_path.is_some() && !req.bypass_permissions {
            self.emit_error(
                corr_id,
                "bypass_permissions_required",
                format!(
                    "worktree-bound side branch for \"{}\" requires bypassPermissions=true",
                    req.agent_profile_id
                ),
            );
            return;
        }

        let now = now_rfc3339();
        let result = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let exists = sess.state.entries.iter().any(|e| {
                entry_id_of(e) == req.anchor_entry_id
                    && !entry_is_detached(e)
                    && entry_branch_id(e).is_none()
            });
            if !exists {
                self.emit_error(
                    corr_id,
                    "not_found",
                    format!(
                        "anchor entry \"{}\" not found on mainline",
                        req.anchor_entry_id
                    ),
                );
                return;
            }
            let branch_id = format!(
                "br_{}_{}",
                req.agent_profile_id,
                &Uuid::new_v4().simple().to_string()[..8]
            );
            let branch = sess.state.create_side_branch(
                branch_id,
                req.anchor_entry_id.clone(),
                req.agent_profile_id,
                req.title,
                req.worktree_path,
                &now,
            );
            let ops = vec![TranscriptDeltaOp::SideBranchesReplace {
                side_branches: sess.state.side_branches.clone(),
            }];
            self.push_ops_and_maybe_flush(sess, ops);

            SessionBranchBroadcastResult {
                session_id: req.session_id,
                anchor_entry_id: req.anchor_entry_id,
                mainline_epoch: sess.state.mainline_epoch,
                branches: vec![branch],
            }
        };

        self.emit_typed("session.branch.broadcast.result", Some(corr_id), &result);
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    /// Lands a side branch back onto canonical `main` (`session.branch.land`, ADR 0007 M2).
    pub(super) async fn handle_session_branch_land(
        &self,
        corr_id: String,
        req: SessionBranchLandRequest,
    ) {
        let now = now_rfc3339();
        let outcome = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            let Some(landed) = sess.state.land_side_branch(
                &req.branch_id,
                req.summary_text,
                req.direct_insert_max_chars,
                req.switch_adopted,
                req.replace_summary_entry_id,
                &now,
            ) else {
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
            self.push_ops_and_maybe_flush(sess, landed.ops.clone());
            landed
        };

        let mut disposed_upstream = false;
        if req.dispose_upstream {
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
            replaced_existing: outcome.replaced_existing,
        };
        self.emit_typed("session.branch.land.result", Some(corr_id), &res);
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    /// Soft-prunes a side branch and triggers terminal upstream disposal (`session.branch.prune`).
    pub(super) async fn handle_session_branch_prune(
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

    /// Pull-on-demand mainline delta & sibling summary index query (`session.branch.peek`).
    pub(super) async fn handle_session_branch_peek(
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
    /// (`session.branch.send`, ADR 0007 M3). Reuses the branch's live ACP session when open,
    /// or reconnects cleanly with branch handoff history when cold.
    pub(super) async fn handle_session_branch_send(
        &self,
        corr_id: String,
        req: SessionBranchSendRequest,
    ) {
        let now = now_rfc3339();
        let (
            branch,
            header,
            existing_live,
            cwd,
            handoff_summary,
            mcp_servers,
            system_prompt,
            env_overrides,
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
            let Some((branch, ops)) =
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
            self.push_ops_and_maybe_flush(sess, ops);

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

            // If cold, build context from active mainline up to anchor + prior entries in this branch.
            let cold_context = if live_pair.is_none() {
                let mut combined = Vec::new();
                for e in &sess.state.entries {
                    if entry_is_detached(e) {
                        continue;
                    }
                    let is_main = entry_branch_id(e).is_none();
                    let is_this_branch = entry_branch_id(e) == Some(req.branch_id.as_str());
                    if is_main || is_this_branch {
                        combined.push(e.clone());
                    }
                }
                if !combined.is_empty() {
                    combined.pop(); // exclude the prompt just appended
                }
                build_handoff_summary(&combined, false)
            } else {
                None
            };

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
                cwd,
                cold_context,
                mcp,
                sys_prompt,
                env,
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

        tokio::spawn(async move {
            if let Some((client, acp_sid)) = existing_live {
                let blocks = vec![ContentBlock::Text { text: prompt }];
                if let Err(err) = client.prompt(&acp_sid, blocks).await {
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
                let now_done = now_rfc3339();
                let mut map = engine.inner.sessions.lock().await;
                if let Some(sess) = map.get_mut(&session_id) {
                    let ops = sess.state.finalize_branch_streaming(&branch_id, &now_done);
                    if !ops.is_empty() {
                        engine.push_ops_and_maybe_flush(sess, ops);
                    }
                }
            } else {
                let target = BranchTargetSpec {
                    agent_profile_id: branch.agent_profile_id.clone(),
                    title: branch.title.clone(),
                    worktree_path: branch.worktree_path.clone(),
                    bypass_permissions: bypass,
                };
                engine
                    .run_side_branch_turn(SideBranchRunParams {
                        session_id,
                        branch,
                        target,
                        cwd,
                        prompt,
                        handoff_summary,
                        mcp_servers,
                        system_prompt,
                        env_overrides,
                        auto_land: false,
                        direct_insert_max_chars: None,
                    })
                    .await;
            }
        });
    }

    /// Updates curated Turn Graph metadata (title, pinned, tags) on a side branch (`session.branch.update`).
    pub(super) async fn handle_session_branch_update(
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
    pub(super) async fn handle_session_branch_restore(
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

    /// Secondary lifecycle primitive for terminal side-branch disposal (ADR 0007):
    /// invokes `session/close` and, when advertised (`sessionCapabilities.delete`),
    /// invokes `session/delete` on the upstream provider before emitting
    /// `session.branch.disposed`.
    pub(super) async fn handle_session_branch_dispose(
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

    async fn dispose_branch_internal(
        &self,
        session_id: &str,
        branch_id: &str,
        agent_profile_id: Option<String>,
        reason: BranchDisposalReason,
        corr_id: Option<String>,
    ) -> Option<SessionBranchDisposedEvent> {
        let (target_agent, target_acp_sid, branch_live, fallback_live_caps) = {
            let mut map = self.inner.sessions.lock().await;
            let sess = map.get_mut(session_id)?;
            let handle = sess.state.branch_handles.iter().find(|h| {
                h.branch_id == branch_id
                    && agent_profile_id
                        .as_deref()
                        .map_or(true, |aid| h.agent_profile_id == aid)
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
            (agent_id, acp_sid, branch_live, fallback_pair)
        };

        let (closed_upstream, delete_outcome) = match (target_acp_sid.as_deref(), branch_live) {
            (Some(acp_sid), Some(mut live)) => {
                let res = live
                    .client
                    .dispose_session(
                        acp_sid,
                        live.init_result.supports_close_session(),
                        live.init_result.supports_delete_session(),
                    )
                    .await;
                live.client.close().await;
                if let Some(mut child) = live.child.take() {
                    child.kill_tree().await;
                }
                res
            }
            (None, Some(mut live)) => {
                live.client.close().await;
                if let Some(mut child) = live.child.take() {
                    child.kill_tree().await;
                }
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
                    if handle.branch_id == branch_id && handle.agent_profile_id == target_agent {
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

    async fn run_side_branch_turn(&self, params: SideBranchRunParams) {
        let SideBranchRunParams {
            session_id,
            branch,
            target,
            cwd,
            prompt,
            handoff_summary,
            mcp_servers,
            system_prompt,
            env_overrides,
            auto_land,
            direct_insert_max_chars,
        } = params;

        let branch_id = branch.branch_id.clone();
        let agent_id = target.agent_profile_id.clone();
        let read_only = target.worktree_path.is_none();

        let Some(manifest) = self.find_manifest(&agent_id).await else {
            self.append_branch_error_note(
                &session_id,
                &branch_id,
                &agent_id,
                format!("Provider manifest \"{agent_id}\" is not loaded."),
            )
            .await;
            return;
        };

        let connected = match self
            .inner
            .transport_factory
            .connect(&manifest, &cwd, &env_overrides)
            .await
        {
            Ok(conn) => conn,
            Err(err) => {
                self.append_branch_error_note(
                    &session_id,
                    &branch_id,
                    &agent_id,
                    format!("Failed to launch provider \"{agent_id}\": {err}"),
                )
                .await;
                return;
            }
        };

        let client = AcpClient::new(connected.peer);
        self.spawn_branch_event_pump(
            session_id.clone(),
            branch_id.clone(),
            agent_id.clone(),
            read_only,
            connected.events,
        );

        let client_meta = if manifest.capabilities.client_initialize_meta.is_null() {
            None
        } else {
            Some(manifest.capabilities.client_initialize_meta.clone())
        };
        let init_timeout = Duration::from_secs(manifest.launch.connect_timeout_secs.max(5));
        let init_result = match tokio::time::timeout(
            init_timeout,
            client.initialize("polyglot-acpd", env!("CARGO_PKG_VERSION"), client_meta),
        )
        .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => {
                client.close().await;
                self.append_branch_error_note(
                    &session_id,
                    &branch_id,
                    &agent_id,
                    format!("ACP initialize failed: {err}"),
                )
                .await;
                return;
            }
            Err(_) => {
                client.close().await;
                self.append_branch_error_note(
                    &session_id,
                    &branch_id,
                    &agent_id,
                    format!("{} initialize timed out", manifest.name),
                )
                .await;
                return;
            }
        };

        let new_res = match tokio::time::timeout(
            init_timeout,
            client.new_session(&cwd, mcp_servers, system_prompt),
        )
        .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => {
                client.close().await;
                self.append_branch_error_note(
                    &session_id,
                    &branch_id,
                    &agent_id,
                    format!("session/new failed: {err}"),
                )
                .await;
                return;
            }
            Err(_) => {
                client.close().await;
                self.append_branch_error_note(
                    &session_id,
                    &branch_id,
                    &agent_id,
                    format!("{} session/new timed out", manifest.name),
                )
                .await;
                return;
            }
        };

        let acp_sid = new_res.session_id.clone();

        // Register the isolated live branch handle + BranchHandleRecord.
        {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(&session_id) {
                sess.live_branches.insert(
                    branch_id.clone(),
                    LiveAgentHandle {
                        client: client.clone(),
                        init_result,
                        child: connected.child,
                    },
                );
                sess.state.branch_handles.push(BranchHandleRecord {
                    branch_id: branch_id.clone(),
                    agent_profile_id: agent_id.clone(),
                    mainline_epoch: branch.mainline_epoch,
                    acp_session_id: acp_sid.clone(),
                    synced_entry_count: 0,
                    synced_up_to_entry_id: Some(branch.anchor_entry_id.clone()),
                    status: BranchHandleStatus::Active,
                });
                let ops = vec![TranscriptDeltaOp::BranchHandlesReplace {
                    branch_handles: sess.state.branch_handles.clone(),
                }];
                self.push_ops_and_maybe_flush(sess, ops);
            }
        }

        let effective_prompt = match handoff_summary {
            Some(ctx) if !ctx.trim().is_empty() => format!("{ctx}\n\n{prompt}"),
            _ => prompt,
        };
        let blocks = vec![ContentBlock::Text {
            text: effective_prompt,
        }];

        if let Err(err) = client.prompt(&acp_sid, blocks).await {
            warn!("side branch {branch_id} ({agent_id}) prompt failed: {err}");
            self.append_branch_error_note(
                &session_id,
                &branch_id,
                &agent_id,
                format!("Branch turn error: {err}"),
            )
            .await;
        }

        // Settle open streaming entries for this branch.
        let now = now_rfc3339();
        {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(&session_id) {
                let ops = sess.state.finalize_branch_streaming(&branch_id, &now);
                if !ops.is_empty() {
                    self.push_ops_and_maybe_flush(sess, ops);
                }
            }
        }

        if auto_land {
            let now_land = now_rfc3339();
            let landed_agent = {
                let mut map = self.inner.sessions.lock().await;
                if let Some(sess) = map.get_mut(&session_id) {
                    if let Some(outcome) = sess.state.land_side_branch(
                        &branch_id,
                        None,
                        direct_insert_max_chars,
                        false,
                        None,
                        &now_land,
                    ) {
                        self.push_ops_and_maybe_flush(sess, outcome.ops);
                        Some(outcome.agent_profile_id)
                    } else {
                        None
                    }
                } else {
                    None
                }
            };
            if let Some(aid) = landed_agent {
                let _ = self
                    .dispose_branch_internal(
                        &session_id,
                        &branch_id,
                        Some(aid),
                        BranchDisposalReason::Landed,
                        None,
                    )
                    .await;
            }
        }
    }

    async fn append_branch_error_note(
        &self,
        session_id: &str,
        branch_id: &str,
        agent_id: &str,
        message: String,
    ) {
        let now = now_rfc3339();
        let mut map = self.inner.sessions.lock().await;
        if let Some(sess) = map.get_mut(session_id) {
            let mut ops = sess
                .state
                .apply_branch_message_chunk(branch_id, agent_id, &message, &now);
            ops.extend(sess.state.finalize_branch_streaming(branch_id, &now));
            self.push_ops_and_maybe_flush(sess, ops);
        }
    }

    fn spawn_branch_event_pump(
        &self,
        session_id: String,
        branch_id: String,
        agent_id: String,
        read_only: bool,
        mut events: mpsc::Receiver<PeerEvent>,
    ) {
        let engine = self.clone();
        tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                match event {
                    PeerEvent::Notification { method, params } => {
                        if method != "session/update" {
                            continue;
                        }
                        let Some(val) = params else { continue };
                        let Ok(notif) = serde_json::from_value::<SessionUpdateNotification>(val)
                        else {
                            continue;
                        };
                        let parsed = parse_session_update(&notif.update);
                        let now = now_rfc3339();
                        match parsed {
                            ParsedSessionUpdate::AgentMessageChunk { text, .. } => {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    let ops = sess.state.apply_branch_message_chunk(
                                        &branch_id, &agent_id, &text, &now,
                                    );
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
                            ParsedSessionUpdate::AgentThoughtChunk { text, .. } => {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    let ops = sess.state.apply_branch_thought_chunk(
                                        &branch_id, &agent_id, &text, &now,
                                    );
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
                            // Side branches never overwrite canonical mainline Plan state (ADR 0007).
                            ParsedSessionUpdate::Plan { .. } => {}
                            _ => {}
                        }
                    }
                    PeerEvent::IncomingRequest(incoming) => {
                        if incoming.method == "session/request_permission" {
                            let decision =
                                decide_side_branch_permission(incoming.params, read_only);
                            let _ = incoming.responder.reply_result(decision).await;
                        } else {
                            // Never let parallel side branches hijack mainline interactive questions.
                            let _ = incoming
                                .responder
                                .reply_result(json!({ "action": "cancel" }))
                                .await;
                        }
                    }
                    PeerEvent::Closed => break,
                    PeerEvent::WireLog(_) | PeerEvent::ProtocolError(_) => {}
                }
            }
        });
    }
}

struct SideBranchRunParams {
    session_id: String,
    branch: SideBranchRecord,
    target: BranchTargetSpec,
    cwd: String,
    prompt: String,
    handoff_summary: Option<String>,
    mcp_servers: Vec<Value>,
    system_prompt: Option<Value>,
    env_overrides: BTreeMap<String, String>,
    auto_land: bool,
    direct_insert_max_chars: Option<usize>,
}

/// Enforces ADR 0007 §2 execution guard on incoming side-branch permission requests:
/// - In read-only mode (`worktree_path == None`), mutating tool kinds (`edit`, `delete`,
///   `move`, `execute`, or unspecified) are strictly cancelled; read-only tool kinds
///   (`read`, `search`, `fetch`, `think`) auto-approve.
/// - In worktree + bypass mode (`read_only == false`), auto-approves using the preferred
///   allow option.
fn decide_side_branch_permission(params: Option<Value>, read_only: bool) -> Value {
    let parsed = params.and_then(|v| serde_json::from_value::<PermissionRequest>(v).ok());
    let Some(req) = parsed else {
        return json!({ "outcome": { "outcome": "cancelled" } });
    };

    if read_only {
        let kind = req
            .tool_call
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let is_safe_read = matches!(kind.as_str(), "read" | "search" | "fetch" | "think");
        if !is_safe_read {
            return json!({ "outcome": { "outcome": "cancelled" } });
        }
    }

    let chosen = req
        .options
        .iter()
        .find(|o| o.kind == "allow_once" || o.kind == "allow_always")
        .or_else(|| req.options.first());
    match chosen {
        Some(opt) => json!({
            "outcome": {
                "outcome": "selected",
                "optionId": opt.option_id,
            }
        }),
        None => json!({ "outcome": { "outcome": "cancelled" } }),
    }
}
