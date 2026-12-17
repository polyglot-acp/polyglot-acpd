//! Linear mainline reset, undo, parallel side-branch broadcast/fork, landing (single & batch),
//! branch cancellation, autonomous MCP scoping, deferred disposal, and pull-on-demand peek
//! (ADR 0007).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::mpsc;
use tracing::warn;
use uuid::Uuid;

use crate::acp::{
    parse_session_update, ConfigOption, ContentBlock, ParsedSessionUpdate, PermissionRequest,
    SessionNewResult, SessionUpdateNotification, ToolCallStatus,
};
use crate::client::AcpClient;
use crate::config::HostPolicy;
use crate::hub::{
    AgentProviderKind, BranchDisposalOutcome, BranchDisposalReason, BranchHandleRecord,
    BranchHandleStatus, BranchLandedBy, BranchReturnPolicy, BranchTargetSpec, BranchTurnStatus,
    SessionBranchBroadcastRequest, SessionBranchBroadcastResult, SessionBranchCancelRequest,
    SessionBranchDisposeRequest, SessionBranchDisposedEvent, SessionBranchForkRequest,
    SessionBranchLandBatchItem, SessionBranchLandBatchRequest, SessionBranchLandBatchResult,
    SessionBranchLandRequest, SessionBranchLandResult, SessionBranchPeekRequest,
    SessionBranchPeekResult, SessionBranchPruneRequest, SessionBranchRestoreRequest,
    SessionBranchSendRequest, SessionBranchUpdateRequest, SessionMainlineResetRequest,
    SessionMainlineResetResult, SessionMainlineUndoResetRequest, SessionStatus, SideBranchRecord,
    SideBranchStatus, TranscriptDeltaOp, TranscriptEntry,
};
use crate::now_rfc3339;
use crate::reducer::{
    entry_branch_id, entry_id_of, entry_is_detached, BranchLandError, MainlineResetError,
};
use crate::transport::PeerEvent;

use super::prompt::build_blocks_from_attachments;
use super::session::{build_handoff_summary, build_handoff_summary_for_branch};
use super::{AcpdEngine, BranchRuntimeMeta, ForkTextSinks, LiveAgentHandle, ManagedSession};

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
        let (result, old_live, old_branch_lives, was_no_op) = {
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
                    None,
                    Vec::new(),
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
                let old_live = sess.live.take();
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

                let ops = vec![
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
                self.push_ops_and_maybe_flush(sess, ops);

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
                    old_live,
                    old_branch_lives,
                    false,
                )
            }
        };

        if !was_no_op {
            close_live_handle(old_live).await;
            for live in old_branch_lives {
                close_live_handle(Some(live)).await;
            }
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
            let old_live = sess.live.take();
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
                TranscriptDeltaOp::BranchHandlesReplace {
                    branch_handles: sess.state.branch_handles.clone(),
                },
                sess.affinities_replace_op(),
            ];
            self.push_ops_and_maybe_flush(sess, ops);
            (sess.state.header.clone(), old_live)
        };

        close_live_handle(old_live).await;

        self.emit_ack(
            corr_id,
            Some("mainline_reset_undone".to_string()),
            Some(header),
        );
        self.emit(self.build_incremental_inventory_envelope().await);
    }

    /// Fans out a single prompt in parallel across 1..=4 target models as isolated
    /// attached side branches (`session.branch.broadcast`, ADR 0007 M2/M3).
    pub(super) async fn handle_session_branch_broadcast(
        &self,
        corr_id: String,
        req: SessionBranchBroadcastRequest,
    ) {
        let branch_limits = &self.inner.config.runtime.branch_limits;
        let max_fanout_depth = branch_limits.max_fanout_depth;
        let max_fanout_targets = branch_limits.max_fanout_targets;
        if req.fanout_depth >= max_fanout_depth {
            self.emit_error(
                corr_id,
                "max_fanout_depth_exceeded",
                format!(
                    "fan-out depth {} exceeds maximum allowed depth {}",
                    req.fanout_depth + 1,
                    max_fanout_depth
                ),
            );
            return;
        }
        if req.targets.is_empty() || req.targets.len() > max_fanout_targets {
            self.emit_error(
                corr_id,
                "invalid_payload",
                format!(
                    "session.branch.broadcast requires between 1 and {max_fanout_targets} targets (got {})",
                    req.targets.len()
                ),
            );
            return;
        }
        if req.prompt.trim().is_empty() && req.blocks.is_empty() && req.attachments.is_empty() {
            self.emit_error(
                corr_id,
                "invalid_payload",
                "session.branch.broadcast requires a non-empty prompt, blocks, or attachments"
                    .to_string(),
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
        // Validate every target provider manifest BEFORE mutating mainline state.
        for target in &req.targets {
            if self.find_manifest(&target.agent_profile_id).await.is_none() {
                self.emit_error(
                    corr_id,
                    "provider_not_found",
                    format!(
                        "provider manifest \"{}\" is not loaded",
                        target.agent_profile_id
                    ),
                );
                return;
            }
        }

        let return_policy = req.resolved_return_policy();
        let auto_land = req.auto_land || return_policy == BranchReturnPolicy::Direct;
        let attachment_summaries = req
            .attachments
            .iter()
            .cloned()
            .map(crate::hub::PromptAttachmentInput::into_summary)
            .collect::<Vec<_>>();
        let resolved_blocks: Vec<ContentBlock> = if !req.blocks.is_empty() {
            req.blocks.clone()
        } else if !req.attachments.is_empty() {
            build_blocks_from_attachments(
                &req.prompt,
                &req.attachments,
                self.inner.config.runtime.limits.max_inline_image_bytes,
                &self.inner.config.host_policy,
            )
        } else {
            vec![ContentBlock::Text {
                text: req.prompt.clone(),
            }]
        };

        let now = now_rfc3339();
        let (
            anchor_entry_id,
            mainline_epoch,
            workspace_path,
            handoff_summary,
            fork_candidate,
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
            let explicit_anchor = req
                .anchor_entry_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let anchor_id = if let Some(explicit_anchor) = explicit_anchor {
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
                let (created_id, prompt_ops) = sess.state.append_broadcast_anchor_prompt_rich(
                    req.prompt.clone(),
                    attachment_summaries,
                    &now,
                );
                if matches!(
                    sess.state.header.status,
                    SessionStatus::Running
                        | SessionStatus::Connecting
                        | SessionStatus::NeedsPermission
                ) {
                    sess.unseen_mainline_entry_ids.push(created_id.clone());
                }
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
            let prior_entries = if explicit_anchor.is_some() {
                &sess.state.entries[..=anchor_pos.min(sess.state.entries.len().saturating_sub(1))]
            } else {
                &sess.state.entries[..anchor_pos]
            };
            let handoff_summary =
                build_handoff_summary(prior_entries, false, &self.inner.config.host_policy);

            // Identify if a same-provider native ACP `session/fork` candidate matches the exact
            // synced mainline prefix prior to this broadcast anchor.
            let fork_prefix_entry_id = prior_entries
                .iter()
                .rev()
                .find(|e| !entry_is_detached(e) && entry_branch_id(e).is_none())
                .map(|e| entry_id_of(e).to_string());
            let current_epoch = sess.state.mainline_epoch;
            let fork_candidate = fork_prefix_entry_id.and_then(|prefix_id| {
                sess.provider_affinities
                    .iter()
                    .find(|(_, aff)| {
                        !aff.invalidated
                            && aff.mainline_epoch == current_epoch
                            && aff.synced_up_to_entry_id.as_deref() == Some(prefix_id.as_str())
                    })
                    .map(|(aid, aff)| (aid.clone(), aff.acp_session_id.clone()))
            });

            let mut created_branches = Vec::with_capacity(req.targets.len());
            for target in &req.targets {
                let branch_id = format!(
                    "br_{}_{}",
                    target.agent_profile_id,
                    &Uuid::new_v4().simple().to_string()[..8]
                );
                let mut record = sess.state.create_side_branch_with_policy(
                    branch_id.clone(),
                    anchor_id.clone(),
                    target.agent_profile_id.clone(),
                    target.title.clone(),
                    target.worktree_path.clone(),
                    Some(return_policy),
                    &now,
                );
                if let Some(stored) = sess
                    .state
                    .side_branches
                    .iter_mut()
                    .find(|b| b.branch_id == branch_id)
                {
                    stored.turn_status = Some(BranchTurnStatus::Running);
                }
                record.turn_status = Some(BranchTurnStatus::Running);
                sess.active_branch_turns.insert(branch_id.clone());
                sess.cancelled_branches.remove(&branch_id);
                if !target.config_overrides.is_empty() {
                    let meta = sess.branch_runtime.entry(branch_id.clone()).or_default();
                    meta.config_overrides = target.config_overrides.clone();
                }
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
                fork_candidate,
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

        // Pre-mint one shared `mergeGroupId` for multi-target `auto_land` broadcasts so all
        // parallel replies converge onto a single Lane 0 merge node on `main` (`#1`).
        let broadcast_merge_group_id = (auto_land && req.targets.len() >= 2)
            .then(|| format!("mg_{}", &Uuid::new_v4().simple().to_string()[..12]));

        // Spawn one isolated concurrent execution task per target branch.
        for (branch, target) in created_branches.into_iter().zip(req.targets) {
            let engine = self.clone();
            let session_id = req.session_id.clone();
            let prompt_blocks = resolved_blocks.clone();
            let cwd = target
                .worktree_path
                .clone()
                .unwrap_or_else(|| workspace_path.clone());
            let handoff = handoff_summary.clone();
            let fork_source_acp_sid = if target.worktree_path.is_none() {
                fork_candidate.as_ref().and_then(|(aid, acp_sid)| {
                    (aid == &target.agent_profile_id).then(|| acp_sid.clone())
                })
            } else {
                None
            };
            let mcp = base_mcp_servers.clone();
            let sys_prompt = base_system_prompt.clone();
            let env = base_env_overrides.clone();
            let direct_insert_max_chars = req.direct_insert_max_chars;
            let auto_land_merge_group_id = broadcast_merge_group_id.clone();

            tokio::spawn(async move {
                engine
                    .run_side_branch_turn(SideBranchRunParams {
                        session_id,
                        branch,
                        target,
                        cwd,
                        prompt_blocks,
                        handoff_summary: handoff,
                        fork_source_acp_sid,
                        mcp_servers: mcp,
                        system_prompt: sys_prompt,
                        env_overrides: env,
                        return_policy,
                        auto_land,
                        auto_land_merge_group_id,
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
                    config_overrides: req.config_overrides,
                }],
                auto_land: req.auto_land,
                return_policy: req.return_policy,
                max_rounds: None,
                blocks: Vec::new(),
                attachments: Vec::new(),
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

        let max_fanout_depth = self.inner.config.runtime.branch_limits.max_fanout_depth;
        if req.fanout_depth >= max_fanout_depth {
            self.emit_error(
                corr_id,
                "max_fanout_depth_exceeded",
                format!(
                    "fan-out depth {} exceeds maximum allowed depth {}",
                    req.fanout_depth + 1,
                    max_fanout_depth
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

        let return_policy = req.return_policy.unwrap_or(if req.auto_land {
            BranchReturnPolicy::Direct
        } else {
            BranchReturnPolicy::Manual
        });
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
            let branch = sess.state.create_side_branch_with_policy(
                branch_id,
                req.anchor_entry_id.clone(),
                req.agent_profile_id,
                req.title,
                req.worktree_path,
                Some(return_policy),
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
    pub(super) async fn handle_session_branch_land(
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
                let taken = sess.live.take();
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
    pub(super) async fn handle_session_branch_land_batch(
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
                let taken = sess.live.take();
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

    /// Cancels an in-flight side branch turn without touching canonical `main` (`session.branch.cancel`).
    pub(super) async fn handle_session_branch_cancel(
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
    /// (`session.branch.send`, ADR 0007 M3). Reuses the branch's live ACP session when open
    /// (prepending `[mainline +N turns since fork]` when `N > 0`), or reconnects cleanly with
    /// branch handoff history strictly sliced to `root -> anchor -> branchTip` when cold.
    pub(super) async fn handle_session_branch_send(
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

    async fn run_side_branch_turn(&self, params: SideBranchRunParams) {
        let SideBranchRunParams {
            session_id,
            branch,
            target,
            cwd,
            mut prompt_blocks,
            handoff_summary,
            fork_source_acp_sid,
            mcp_servers,
            system_prompt,
            env_overrides,
            return_policy,
            auto_land,
            auto_land_merge_group_id,
            direct_insert_max_chars,
        } = params;

        let branch_id = branch.branch_id.clone();
        let agent_id = target.agent_profile_id.clone();
        let read_only = !(target.worktree_path.is_some() && target.bypass_permissions);

        let Some(manifest) = self.find_manifest(&agent_id).await else {
            self.finish_failed_branch_launch(
                &session_id,
                &branch_id,
                &agent_id,
                format!("Provider manifest \"{agent_id}\" is not loaded."),
            )
            .await;
            return;
        };

        let mut connected = match self
            .inner
            .transport_factory
            .connect(&manifest, &cwd, &env_overrides)
            .await
        {
            Ok(conn) => conn,
            Err(err) => {
                self.finish_failed_branch_launch(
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
        let fork_sinks: ForkTextSinks = Arc::new(std::sync::Mutex::new(HashMap::new()));
        self.spawn_branch_event_pump(
            session_id.clone(),
            branch_id.clone(),
            agent_id.clone(),
            read_only,
            Arc::clone(&fork_sinks),
            connected.events,
        );

        let client_meta = if manifest.capabilities.client_initialize_meta.is_null() {
            None
        } else {
            Some(manifest.capabilities.client_initialize_meta.clone())
        };
        let init_timeout = Duration::from_secs(manifest.launch.connect_timeout_secs)
            .max(self.inner.config.runtime.timeouts.min_connect_init);
        let init_result = match tokio::time::timeout(
            init_timeout,
            client.initialize("polyglot-acpd", env!("CARGO_PKG_VERSION"), client_meta),
        )
        .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => {
                client.close().await;
                if let Some(mut child) = connected.child.take() {
                    child.kill_tree().await;
                }
                self.finish_failed_branch_launch(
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
                if let Some(mut child) = connected.child.take() {
                    child.kill_tree().await;
                }
                self.finish_failed_branch_launch(
                    &session_id,
                    &branch_id,
                    &agent_id,
                    format!("{} initialize timed out", manifest.name),
                )
                .await;
                return;
            }
        };

        // Filter & rewrite MCP servers specifically for this side branch (P0-02, P0-07):
        // - Strip `polyglot_plan` always (never hijack global mainline plan)
        // - Strip `polyglot_browser` & `polyglot_computer_use` in read-only branches
        // - Rewrite `polyglot_app` URL to append `/branches/<branchId>`
        // - Filter HTTP/SSE servers by target provider's actual capabilities
        let allow_http_mcp = init_result.supports_http_mcp()
            || manifest.capabilities.force_http_mcp
            || matches!(
                manifest.provider_kind,
                AgentProviderKind::Antigravity | AgentProviderKind::Codex
            );
        let policy = &self.inner.config.host_policy;
        let filtered_mcp_servers = prepare_side_branch_mcp_servers(
            mcp_servers,
            &branch_id,
            read_only,
            allow_http_mcp,
            policy,
        );

        let directive_policy = if auto_land {
            BranchReturnPolicy::Direct
        } else {
            return_policy
        };
        let branch_directive = policy.build_branch_context_directive(
            &session_id,
            &branch_id,
            directive_policy,
            read_only,
        );
        let supports_system_prompt = init_result.has_session_capability("systemPrompt");
        let effective_system_prompt = if supports_system_prompt {
            Some(merge_branch_system_prompt(system_prompt, &branch_directive))
        } else {
            None
        };

        // Attempt native ACP `session/fork` when supported and safe (same provider + exact
        // synced mainline prefix), cleanly falling back to `session/new` + handoff summary.
        let mut used_native_fork = false;
        let session_res = 'open: {
            if init_result.supports_fork_session() {
                if let Some(source_sid) = fork_source_acp_sid.as_deref() {
                    if let Ok(Ok(forked)) = tokio::time::timeout(
                        init_timeout,
                        client.fork_session(source_sid, &cwd, filtered_mcp_servers.clone()),
                    )
                    .await
                    {
                        used_native_fork = true;
                        break 'open Ok(forked);
                    }
                }
            }
            match tokio::time::timeout(
                init_timeout,
                client.new_session(&cwd, filtered_mcp_servers, effective_system_prompt),
            )
            .await
            {
                Ok(res) => res,
                Err(_) => Err(crate::error::AcpdError::Timeout(format!(
                    "{} session/new timed out",
                    manifest.name
                ))),
            }
        };

        let new_res = match session_res {
            Ok(res) => res,
            Err(err) => {
                client.close().await;
                if let Some(mut child) = connected.child.take() {
                    child.kill_tree().await;
                }
                self.finish_failed_branch_launch(
                    &session_id,
                    &branch_id,
                    &agent_id,
                    format!("session/new failed: {err}"),
                )
                .await;
                return;
            }
        };

        let acp_sid = new_res.session_id.clone();
        let mut branch_config_options = new_res.config_options.clone();
        let (mut resolved_model_id, mut resolved_model_label) =
            extract_model_from_session_new(&new_res);

        // Apply per-target `configOverrides` (e.g. `model`, `thought_level`) cleanly before prompting,
        // capturing returned configOptions to resolve exact model telemetry (`#13`).
        for (config_id, value) in &target.config_overrides {
            match client.set_config_option(&acp_sid, config_id, value).await {
                Ok(res) if !res.config_options.is_empty() => {
                    branch_config_options = res.config_options;
                    let (mid, mlabel) = extract_model_from_config_options(&branch_config_options);
                    if mid.is_some() {
                        resolved_model_id = mid;
                    }
                    if mlabel.is_some() {
                        resolved_model_label = mlabel;
                    }
                }
                Err(err) if err.is_method_not_found() && config_id == "model" => {
                    let _ = client.set_model(&acp_sid, value).await;
                }
                Err(err) if err.is_method_not_found() && config_id == "mode" => {
                    let _ = client.set_mode(&acp_sid, value).await;
                }
                _ => {}
            }
        }

        // Resolve human-readable model label from explicit configOverrides["model"], branch
        // configOptions, or cached AgentDescriptor (`#13`).
        let cached_agent_options = {
            let agents = self.inner.agents.lock().await;
            agents
                .iter()
                .find(|a| a.id == agent_id)
                .map(|a| a.config_options.clone())
                .unwrap_or_default()
        };
        if let Some(override_model) = target
            .config_overrides
            .get("model")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            if resolved_model_id.as_deref() != Some(override_model) {
                resolved_model_id = Some(override_model.to_string());
                resolved_model_label =
                    lookup_model_label_in_options(&branch_config_options, override_model)
                        .or_else(|| {
                            lookup_model_label_in_options(&cached_agent_options, override_model)
                        })
                        .or_else(|| Some(override_model.to_string()));
            } else if resolved_model_label.is_none() {
                resolved_model_label =
                    lookup_model_label_in_options(&branch_config_options, override_model)
                        .or_else(|| {
                            lookup_model_label_in_options(&cached_agent_options, override_model)
                        })
                        .or_else(|| Some(override_model.to_string()));
            }
        } else if resolved_model_id.is_none() && resolved_model_label.is_none() {
            let (cached_mid, cached_label) =
                extract_model_from_config_options(&cached_agent_options);
            resolved_model_id = cached_mid;
            resolved_model_label = cached_label;
        }

        // Register the isolated live branch handle + BranchHandleRecord; abort cleanly if the
        // session was deleted or branch was already detached/cancelled during connect (P1-07).
        let should_proceed = {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(&session_id) {
                let branch_still_active = sess
                    .state
                    .side_branches
                    .iter()
                    .find(|b| b.branch_id == branch_id)
                    .is_some_and(|b| b.status != SideBranchStatus::Detached);
                let cancelled = sess.cancelled_branches.contains(&branch_id);
                if branch_still_active && !cancelled {
                    sess.live_branches.insert(
                        branch_id.clone(),
                        LiveAgentHandle {
                            client: client.clone(),
                            init_result,
                            child: connected.child.take(),
                            fork_sinks: Arc::clone(&fork_sinks),
                        },
                    );
                    sess.branch_runtime.insert(
                        branch_id.clone(),
                        BranchRuntimeMeta {
                            config_overrides: target.config_overrides.clone(),
                            model_id: resolved_model_id.clone(),
                            model_label: resolved_model_label.clone(),
                            last_turn_usage: None,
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
                    true
                } else {
                    sess.active_branch_turns.remove(&branch_id);
                    sess.cancelled_branches.remove(&branch_id);
                    false
                }
            } else {
                false
            }
        };

        if !should_proceed {
            client.close().await;
            if let Some(mut child) = connected.child.take() {
                child.kill_tree().await;
            }
            return;
        }

        // Compose prompt prefix:
        // - Include `<polyglot_branch_context>` inline when `systemPrompt` capability is absent
        //   or when native `session/fork` was used (since `session/fork` takes no `systemPrompt`).
        // - Include `handoff_summary` when native `session/fork` was not used.
        let mut prefix_parts: Vec<String> = Vec::new();
        if !supports_system_prompt || used_native_fork {
            prefix_parts.push(branch_directive);
        }
        if !used_native_fork {
            if let Some(ctx) = handoff_summary.filter(|s| !s.trim().is_empty()) {
                prefix_parts.push(ctx);
            }
        }
        if !prefix_parts.is_empty() {
            let prefix = prefix_parts.join("\n\n");
            if let Some(ContentBlock::Text { text }) = prompt_blocks
                .iter_mut()
                .find(|b| matches!(b, ContentBlock::Text { .. }))
            {
                if text.trim().is_empty() {
                    *text = prefix;
                } else {
                    *text = format!("{prefix}\n\n{text}");
                }
            } else {
                prompt_blocks.insert(0, ContentBlock::Text { text: prefix });
            }
        }

        let turn_start = Instant::now();
        let prompt_res = client.prompt(&acp_sid, prompt_blocks).await;
        let duration_ms = turn_start.elapsed().as_millis() as u64;
        let prompt_usage = prompt_res.as_ref().ok().and_then(|r| r.usage.clone());
        let prompt_err = prompt_res.err();
        // Give the branch event pump a chance to flush any buffered session/update frames.
        tokio::task::yield_now().await;

        // Settle open streaming entries, stamp telemetry parity, update turn_status, and check cancelled / pending disposal.
        let now = now_rfc3339();
        let (should_append_err, should_auto_land, pending_disposal) = {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(&session_id) {
                sess.active_branch_turns.remove(&branch_id);
                let was_cancelled = sess.cancelled_branches.remove(&branch_id);
                let branch_status = sess
                    .state
                    .side_branches
                    .iter()
                    .find(|b| b.branch_id == branch_id)
                    .map(|b| b.status);
                let is_still_active = branch_status == Some(SideBranchStatus::Active);
                let should_err = prompt_err.is_some() && !was_cancelled && is_still_active;
                let tool_status = if should_err || was_cancelled {
                    ToolCallStatus::Failed
                } else {
                    ToolCallStatus::Completed
                };
                let mut ops =
                    sess.state
                        .finalize_branch_open_entries(&branch_id, &now, tool_status);
                let (buffered_usage, latest_model_id, latest_model_label) = sess
                    .branch_runtime
                    .get_mut(&branch_id)
                    .map(|m| {
                        (
                            m.last_turn_usage.take(),
                            m.model_id.clone(),
                            m.model_label.clone(),
                        )
                    })
                    .unwrap_or((
                        None,
                        resolved_model_id.clone(),
                        resolved_model_label.clone(),
                    ));
                let final_usage = prompt_usage.or(buffered_usage);
                ops.extend(sess.state.stamp_branch_turn_telemetry(
                    &branch_id,
                    final_usage,
                    Some(duration_ms),
                    latest_model_id,
                    latest_model_label,
                    &now,
                ));
                let next_turn_status = if should_err {
                    BranchTurnStatus::Error
                } else {
                    BranchTurnStatus::Idle
                };
                ops.extend(
                    sess.state
                        .set_branch_turn_status(&branch_id, next_turn_status, &now),
                );
                if !ops.is_empty() {
                    self.push_ops_and_maybe_flush(sess, ops);
                }
                let pending = sess.pending_branch_disposals.remove(&branch_id);
                // Never auto-land on failure/cancel, or if the branch already landed (e.g. via
                // autonomous `polyglot_branch_return`) or was pruned during the turn.
                let can_auto_land = auto_land
                    && prompt_err.is_none()
                    && !was_cancelled
                    && pending.is_none()
                    && is_still_active;
                (should_err, can_auto_land, pending)
            } else {
                (false, false, None)
            }
        };

        if should_append_err {
            if let Some(err) = prompt_err {
                warn!("side branch {branch_id} ({agent_id}) prompt failed: {err}");
                self.append_branch_error_note(
                    &session_id,
                    &branch_id,
                    &agent_id,
                    format!("Branch turn error: {err}"),
                )
                .await;
            }
        }

        if should_auto_land {
            let now_land = now_rfc3339();
            let landed_agent = {
                let mut map = self.inner.sessions.lock().await;
                if let Some(sess) = map.get_mut(&session_id) {
                    if let Ok(outcome) = sess.state.try_land_side_branch(
                        &branch_id,
                        None,
                        direct_insert_max_chars,
                        false,
                        None,
                        Some(BranchLandedBy::Auto),
                        auto_land_merge_group_id,
                        &now_land,
                    ) {
                        if matches!(
                            sess.state.header.status,
                            SessionStatus::Running
                                | SessionStatus::Connecting
                                | SessionStatus::NeedsPermission
                        ) {
                            sess.unseen_mainline_entry_ids
                                .push(outcome.summary_entry_id.clone());
                        }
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
                self.emit(self.build_incremental_inventory_envelope().await);
            }
        } else if let Some(reason) = pending_disposal {
            let _ = self
                .dispose_branch_internal(&session_id, &branch_id, Some(agent_id), reason, None)
                .await;
            self.emit(self.build_incremental_inventory_envelope().await);
        }
    }

    async fn finish_failed_branch_launch(
        &self,
        session_id: &str,
        branch_id: &str,
        agent_id: &str,
        message: String,
    ) {
        let now = now_rfc3339();
        let should_append = {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(session_id) {
                sess.active_branch_turns.remove(branch_id);
                let was_cancelled = sess.cancelled_branches.remove(branch_id);
                sess.pending_branch_disposals.remove(branch_id);
                let is_still_active = sess
                    .state
                    .side_branches
                    .iter()
                    .find(|b| b.branch_id == branch_id)
                    .is_some_and(|b| b.status == SideBranchStatus::Active);
                let status = if was_cancelled {
                    BranchTurnStatus::Idle
                } else {
                    BranchTurnStatus::Error
                };
                let ops = sess.state.set_branch_turn_status(branch_id, status, &now);
                self.push_ops_and_maybe_flush(sess, ops);
                !was_cancelled && is_still_active
            } else {
                false
            }
        };
        if should_append {
            self.append_branch_error_note(session_id, branch_id, agent_id, message)
                .await;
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
            ops.extend(sess.state.finalize_branch_open_entries(
                branch_id,
                &now,
                ToolCallStatus::Failed,
            ));
            self.push_ops_and_maybe_flush(sess, ops);
        }
    }

    /// Generates a concise 1–2 sentence natural summary for multi-turn or oversized side-branch
    /// landing (ADR 0007 §3.4, `#12`).
    ///
    /// - Path A: Native `session/fork` on the branch's live ACP connection (reusing KV cache),
    ///   immediately closing + deleting the temporary forked session so the parent branch stays
    ///   completely unpolluted.
    /// - Path B: Ephemeral `session/new` seeded with the branch's turns + summarization prompt,
    ///   cleanly closed/killed after collecting output.
    /// - Degrades gracefully to `None` (folded verbatim) on any error, timeout, or empty output.
    async fn summarize_branch(&self, ctx: BranchSummaryContext) -> Option<String> {
        if let Some(fork_target) = ctx.live_fork_target {
            match self.summarize_via_native_fork(fork_target, &ctx.cwd).await {
                ForkSummaryOutcome::Summary(text) => return Some(text),
                ForkSummaryOutcome::TimedOut => return None,
                ForkSummaryOutcome::FallbackToEphemeral => {}
            }
        }
        self.summarize_via_ephemeral_session(
            &ctx.agent_profile_id,
            &ctx.cwd,
            &ctx.env_overrides,
            &ctx.config_overrides,
            &ctx.branch_turns_text,
        )
        .await
    }

    async fn summarize_via_native_fork(
        &self,
        target: LiveForkTarget,
        cwd: &str,
    ) -> ForkSummaryOutcome {
        let fork_timeout = Duration::from_millis(
            self.inner
                .summary_fork_timeout_ms
                .load(Ordering::Relaxed)
                .max(50),
        );
        let deadline = Instant::now() + fork_timeout;
        let LiveForkTarget {
            client,
            acp_sid,
            supports_close,
            supports_delete,
            fork_sinks,
        } = target;

        let fork_res = match tokio::time::timeout(
            fork_timeout,
            client.fork_session(&acp_sid, cwd, Vec::new()),
        )
        .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => {
                warn!("branch native session/fork summarization failed to fork: {err}");
                return ForkSummaryOutcome::FallbackToEphemeral;
            }
            Err(_) => {
                warn!("branch native session/fork timed out during fork_session");
                return ForkSummaryOutcome::TimedOut;
            }
        };

        let forked_sid = fork_res.session_id.trim().to_string();
        if forked_sid.is_empty() {
            return ForkSummaryOutcome::FallbackToEphemeral;
        }

        let (tx, mut rx) = mpsc::unbounded_channel::<String>();
        if let Ok(mut sinks) = fork_sinks.lock() {
            sinks.insert(forked_sid.clone(), tx);
        }

        let remaining = deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(10));
        let summary_prompt = self.inner.config.host_policy.branch_summary_prompt.clone();
        let prompt_outcome = tokio::time::timeout(
            remaining,
            client.prompt(
                &forked_sid,
                vec![ContentBlock::Text {
                    text: summary_prompt,
                }],
            ),
        )
        .await;

        let drain_grace = self.inner.config.runtime.timeouts.stream_drain_grace;
        let disposal_timeout = self.inner.config.runtime.timeouts.upstream_disposal;
        let mut collected = String::new();
        let result = match prompt_outcome {
            Ok(Ok(_)) => {
                tokio::task::yield_now().await;
                while let Ok(chunk) = rx.try_recv() {
                    collected.push_str(&chunk);
                }
                if collected.trim().is_empty() {
                    if let Ok(Some(chunk)) = tokio::time::timeout(drain_grace, rx.recv()).await {
                        collected.push_str(&chunk);
                        while let Ok(more) = rx.try_recv() {
                            collected.push_str(&more);
                        }
                    }
                }
                let trimmed = collected.trim().to_string();
                if trimmed.is_empty() {
                    ForkSummaryOutcome::FallbackToEphemeral
                } else {
                    ForkSummaryOutcome::Summary(trimmed)
                }
            }
            Ok(Err(err)) => {
                warn!("branch native fork summarization prompt failed: {err}");
                ForkSummaryOutcome::FallbackToEphemeral
            }
            Err(_) => {
                warn!("branch native fork summarization timed out");
                let _ = client.cancel(&forked_sid).await;
                ForkSummaryOutcome::TimedOut
            }
        };

        // Immediately close + delete the temporary forked session so the original branch stays
        // completely unpolluted (`#12`).
        let _ = tokio::time::timeout(
            disposal_timeout,
            client.dispose_session(&forked_sid, supports_close, supports_delete),
        )
        .await;
        if let Ok(mut sinks) = fork_sinks.lock() {
            sinks.remove(&forked_sid);
        }

        result
    }

    async fn summarize_via_ephemeral_session(
        &self,
        agent_profile_id: &str,
        cwd: &str,
        env_overrides: &BTreeMap<String, String>,
        config_overrides: &BTreeMap<String, String>,
        branch_turns_text: &str,
    ) -> Option<String> {
        if branch_turns_text.trim().is_empty() {
            return None;
        }
        let manifest = self.find_manifest(agent_profile_id).await?;
        let ephemeral_timeout = Duration::from_millis(
            self.inner
                .summary_ephemeral_timeout_ms
                .load(Ordering::Relaxed)
                .max(50),
        );
        let deadline = Instant::now() + ephemeral_timeout;

        let mut connected = match tokio::time::timeout(
            ephemeral_timeout,
            self.inner
                .transport_factory
                .connect(&manifest, cwd, env_overrides),
        )
        .await
        {
            Ok(Ok(conn)) => conn,
            Ok(Err(err)) => {
                warn!("ephemeral summarization connect failed for \"{agent_profile_id}\": {err}");
                return None;
            }
            Err(_) => {
                warn!("ephemeral summarization connect timed out for \"{agent_profile_id}\"");
                return None;
            }
        };

        let client = AcpClient::new(connected.peer);
        let (tx, mut rx) = mpsc::unbounded_channel::<String>();
        let mut events = connected.events;
        let pump_handle = tokio::spawn(async move {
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
                        if let ParsedSessionUpdate::AgentMessageChunk { text, .. } =
                            parse_session_update(&notif.update)
                        {
                            let _ = tx.send(text);
                        }
                    }
                    PeerEvent::IncomingRequest(incoming) => {
                        let reply = if incoming.method == "session/request_permission" {
                            json!({ "outcome": { "outcome": "cancelled" } })
                        } else {
                            json!({ "action": "cancel" })
                        };
                        let _ = incoming.responder.reply_result(reply).await;
                    }
                    PeerEvent::Closed => break,
                    PeerEvent::WireLog(_) | PeerEvent::ProtocolError(_) => {}
                }
            }
        });

        let client_meta = if manifest.capabilities.client_initialize_meta.is_null() {
            None
        } else {
            Some(manifest.capabilities.client_initialize_meta.clone())
        };
        let mut ephemeral_sid: Option<String> = None;
        let mut supports_close = false;
        let mut supports_delete = false;

        let summary_result: Option<String> = 'run: {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break 'run None;
            }
            let init_res = match tokio::time::timeout(
                rem,
                client.initialize("polyglot-acpd", env!("CARGO_PKG_VERSION"), client_meta),
            )
            .await
            {
                Ok(Ok(res)) => res,
                _ => break 'run None,
            };
            supports_close = init_res.supports_close_session();
            supports_delete = init_res.supports_delete_session();

            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break 'run None;
            }
            let new_res =
                match tokio::time::timeout(rem, client.new_session(cwd, Vec::new(), None)).await {
                    Ok(Ok(res)) if !res.session_id.trim().is_empty() => res,
                    _ => break 'run None,
                };
            let sid = new_res.session_id.clone();
            ephemeral_sid = Some(sid.clone());

            let disposal_timeout = self.inner.config.runtime.timeouts.upstream_disposal;
            let drain_grace = self.inner.config.runtime.timeouts.stream_drain_grace;
            if let Some(model_val) = config_overrides.get("model") {
                let rem = deadline.saturating_duration_since(Instant::now());
                if !rem.is_zero() {
                    let _ = tokio::time::timeout(
                        rem.min(disposal_timeout),
                        client.set_config_option(&sid, "model", model_val),
                    )
                    .await;
                }
            }

            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break 'run None;
            }
            let prompt_text = self
                .inner
                .config
                .host_policy
                .format_ephemeral_summary_prompt(branch_turns_text);
            match tokio::time::timeout(
                rem,
                client.prompt(&sid, vec![ContentBlock::Text { text: prompt_text }]),
            )
            .await
            {
                Ok(Ok(_)) => {
                    tokio::task::yield_now().await;
                    let mut collected = String::new();
                    while let Ok(chunk) = rx.try_recv() {
                        collected.push_str(&chunk);
                    }
                    if collected.trim().is_empty() {
                        if let Ok(Some(chunk)) = tokio::time::timeout(drain_grace, rx.recv()).await
                        {
                            collected.push_str(&chunk);
                            while let Ok(more) = rx.try_recv() {
                                collected.push_str(&more);
                            }
                        }
                    }
                    let trimmed = collected.trim().to_string();
                    (!trimmed.is_empty()).then_some(trimmed)
                }
                Ok(Err(err)) => {
                    warn!(
                        "ephemeral summarization prompt failed for \"{agent_profile_id}\": {err}"
                    );
                    None
                }
                Err(_) => {
                    warn!("ephemeral summarization prompt timed out for \"{agent_profile_id}\"");
                    let _ = client.cancel(&sid).await;
                    None
                }
            }
        };

        if let Some(sid) = ephemeral_sid.as_deref() {
            let _ = tokio::time::timeout(
                self.inner.config.runtime.timeouts.upstream_disposal,
                client.dispose_session(sid, supports_close, supports_delete),
            )
            .await;
        }
        client.close().await;
        if let Some(mut child) = connected.child.take() {
            child.kill_tree().await;
        }
        pump_handle.abort();

        summary_result
    }

    fn spawn_branch_event_pump(
        &self,
        session_id: String,
        branch_id: String,
        agent_id: String,
        read_only: bool,
        fork_sinks: ForkTextSinks,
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

                        // Isolate temporary `session/fork` summarization traffic so the parent
                        // side branch transcript is never polluted (`#12`).
                        let fork_sink = fork_sinks
                            .lock()
                            .ok()
                            .and_then(|sinks| sinks.get(&notif.session_id).cloned());
                        if let Some(sink) = fork_sink {
                            if let ParsedSessionUpdate::AgentMessageChunk { text, .. } = parsed {
                                let _ = sink.send(text);
                            }
                            continue;
                        }

                        let now = now_rfc3339();
                        match parsed {
                            ParsedSessionUpdate::AgentMessageChunk { text, .. } => {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    let (model_id, model_label) = sess
                                        .branch_runtime
                                        .get(&branch_id)
                                        .map(|m| (m.model_id.clone(), m.model_label.clone()))
                                        .unwrap_or((None, None));
                                    let ops = sess.state.apply_branch_message_chunk_with_model(
                                        &branch_id,
                                        &agent_id,
                                        model_id,
                                        model_label,
                                        &text,
                                        &now,
                                    );
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
                            ParsedSessionUpdate::AgentThoughtChunk { text, .. } => {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    let (model_id, model_label) = sess
                                        .branch_runtime
                                        .get(&branch_id)
                                        .map(|m| (m.model_id.clone(), m.model_label.clone()))
                                        .unwrap_or((None, None));
                                    let ops = sess.state.apply_branch_thought_chunk_with_model(
                                        &branch_id,
                                        &agent_id,
                                        model_id,
                                        model_label,
                                        &text,
                                        &now,
                                    );
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
                            ParsedSessionUpdate::ToolCall {
                                tool_call_id,
                                title,
                                kind,
                                status,
                                locations,
                                content,
                                raw_input,
                                raw_output,
                                ..
                            } => {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    let ops = sess.state.apply_branch_tool_call(
                                        &branch_id,
                                        &agent_id,
                                        &tool_call_id,
                                        &title,
                                        &kind,
                                        status,
                                        &locations,
                                        &content,
                                        &raw_input,
                                        &raw_output,
                                        &now,
                                    );
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
                            ParsedSessionUpdate::ToolCallUpdate {
                                tool_call_id,
                                title,
                                kind,
                                status,
                                locations,
                                content,
                                raw_input,
                                raw_output,
                                terminal_meta_id,
                                terminal_output_delta,
                                terminal_exit_code,
                                ..
                            } => {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    let ops = sess.state.apply_branch_tool_call_update(
                                        &branch_id,
                                        &agent_id,
                                        &tool_call_id,
                                        &title,
                                        &kind,
                                        status,
                                        &locations,
                                        &content,
                                        &raw_input,
                                        &raw_output,
                                        &terminal_meta_id,
                                        &terminal_output_delta,
                                        terminal_exit_code,
                                        &now,
                                    );
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
                            ParsedSessionUpdate::ConfigOptionUpdate { config_options } => {
                                let (mid, mlabel) =
                                    extract_model_from_config_options(&config_options);
                                if mid.is_some() || mlabel.is_some() {
                                    let mut map = engine.inner.sessions.lock().await;
                                    if let Some(sess) = map.get_mut(&session_id) {
                                        let meta = sess
                                            .branch_runtime
                                            .entry(branch_id.clone())
                                            .or_default();
                                        if mid.is_some() {
                                            meta.model_id = mid;
                                        }
                                        if mlabel.is_some() {
                                            meta.model_label = mlabel;
                                        }
                                    }
                                }
                            }
                            ParsedSessionUpdate::SessionInfoUpdate { .. } => {
                                let (mid, mlabel) =
                                    extract_model_from_session_info_update(&notif.update);
                                if mid.is_some() || mlabel.is_some() {
                                    let mut map = engine.inner.sessions.lock().await;
                                    if let Some(sess) = map.get_mut(&session_id) {
                                        let meta = sess
                                            .branch_runtime
                                            .entry(branch_id.clone())
                                            .or_default();
                                        if mid.is_some() {
                                            meta.model_id = mid;
                                        }
                                        if mlabel.is_some() {
                                            meta.model_label = mlabel;
                                        }
                                    }
                                }
                            }
                            ParsedSessionUpdate::UsageUpdate {
                                turn_usage: Some(u),
                                ..
                            } => {
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    sess.branch_runtime
                                        .entry(branch_id.clone())
                                        .or_default()
                                        .last_turn_usage = Some(u.clone());
                                    let ops = sess.state.apply_branch_turn_usage(
                                        &branch_id,
                                        Some(u),
                                        None,
                                        &now,
                                    );
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
                            ParsedSessionUpdate::TurnCompleted {
                                elapsed_ms, usage, ..
                            } => {
                                if usage.is_some() || elapsed_ms.is_some() {
                                    let mut map = engine.inner.sessions.lock().await;
                                    if let Some(sess) = map.get_mut(&session_id) {
                                        if let Some(u) = usage.clone() {
                                            sess.branch_runtime
                                                .entry(branch_id.clone())
                                                .or_default()
                                                .last_turn_usage = Some(u);
                                        }
                                        let ops = sess.state.apply_branch_turn_usage(
                                            &branch_id, usage, elapsed_ms, &now,
                                        );
                                        if !ops.is_empty() {
                                            engine.push_ops_and_maybe_flush(sess, ops);
                                        }
                                    }
                                }
                            }
                            // Side branches never overwrite canonical mainline Plan state (ADR 0007).
                            ParsedSessionUpdate::Plan { .. } => {}
                            _ => {}
                        }
                    }
                    PeerEvent::IncomingRequest(incoming) => {
                        let is_fork_session_req = incoming
                            .params
                            .as_ref()
                            .and_then(|p| p.get("sessionId").and_then(Value::as_str))
                            .is_some_and(|sid| {
                                fork_sinks
                                    .lock()
                                    .ok()
                                    .is_some_and(|sinks| sinks.contains_key(sid))
                            });
                        if is_fork_session_req {
                            let reply = if incoming.method == "session/request_permission" {
                                json!({ "outcome": { "outcome": "cancelled" } })
                            } else {
                                json!({ "action": "cancel" })
                            };
                            let _ = incoming.responder.reply_result(reply).await;
                        } else if incoming.method == "session/request_permission" {
                            let decision = decide_side_branch_permission(
                                incoming.params,
                                read_only,
                                &engine.inner.config.host_policy,
                            );
                            let _ = incoming.responder.reply_result(decision).await;
                        } else {
                            // Never let parallel side branches hijack mainline interactive questions;
                            // increment the branch's silent suppressed-questions counter (ADR 0007 §2.3).
                            if matches!(
                                incoming.method.as_str(),
                                "elicitation/create" | "_x.ai/ask_user_question"
                            ) {
                                let now = now_rfc3339();
                                let mut map = engine.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&session_id) {
                                    let ops = sess
                                        .state
                                        .increment_branch_suppressed_questions(&branch_id, &now);
                                    if !ops.is_empty() {
                                        engine.push_ops_and_maybe_flush(sess, ops);
                                    }
                                }
                            }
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

async fn close_live_handle(handle: Option<LiveAgentHandle>) {
    if let Some(mut live) = handle {
        live.client.close().await;
        if let Some(mut child) = live.child.take() {
            child.kill_tree().await;
        }
    }
}

struct LiveForkTarget {
    client: AcpClient,
    acp_sid: String,
    supports_close: bool,
    supports_delete: bool,
    fork_sinks: ForkTextSinks,
}

struct BranchSummaryContext {
    agent_profile_id: String,
    cwd: String,
    env_overrides: BTreeMap<String, String>,
    config_overrides: BTreeMap<String, String>,
    live_fork_target: Option<LiveForkTarget>,
    branch_turns_text: String,
}

enum ForkSummaryOutcome {
    Summary(String),
    TimedOut,
    FallbackToEphemeral,
}

fn build_branch_summary_context(
    sess: &ManagedSession,
    branch: &SideBranchRecord,
    max_transcript_chars: usize,
) -> BranchSummaryContext {
    let branch_id = &branch.branch_id;
    let cwd = branch
        .worktree_path
        .clone()
        .unwrap_or_else(|| sess.state.header.workspace_path.clone());
    let config_overrides = sess
        .branch_runtime
        .get(branch_id)
        .map(|m| m.config_overrides.clone())
        .unwrap_or_default();

    // Path A eligibility: live handle exists, peer is open, provider supports `session/fork`,
    // and branch is NOT currently blocked mid-turn (to avoid self-deadlock on MCP return).
    let live_fork_target = if !sess.active_branch_turns.contains(branch_id) {
        sess.live_branches.get(branch_id).and_then(|live| {
            if live.client.peer().is_closed() || !live.init_result.supports_fork_session() {
                return None;
            }
            let acp_sid = sess
                .state
                .branch_handles
                .iter()
                .rev()
                .find(|h| h.branch_id == *branch_id && h.status == BranchHandleStatus::Active)
                .map(|h| h.acp_session_id.clone())?;
            Some(LiveForkTarget {
                client: live.client.clone(),
                acp_sid,
                supports_close: live.init_result.supports_close_session(),
                supports_delete: live.init_result.supports_delete_session(),
                fork_sinks: Arc::clone(&live.fork_sinks),
            })
        })
    } else {
        None
    };

    let branch_turns_text =
        build_branch_transcript_for_summary(&sess.state.entries, branch_id, max_transcript_chars);

    BranchSummaryContext {
        agent_profile_id: branch.agent_profile_id.clone(),
        cwd,
        env_overrides: sess.env_overrides.clone(),
        config_overrides,
        live_fork_target,
        branch_turns_text,
    }
}

fn build_branch_transcript_for_summary(
    entries: &[TranscriptEntry],
    branch_id: &str,
    max_transcript_chars: usize,
) -> String {
    let mut parts: Vec<String> = Vec::new();
    for entry in entries {
        if entry_is_detached(entry) || entry_branch_id(entry) != Some(branch_id) {
            continue;
        }
        match entry {
            TranscriptEntry::UserPrompt { text, .. } if !text.trim().is_empty() => {
                parts.push(format!("User: {}", text.trim()));
            }
            TranscriptEntry::AssistantMessage { text, .. } if !text.trim().is_empty() => {
                parts.push(format!("Assistant: {}", text.trim()));
            }
            _ => {}
        }
    }
    let joined = parts.join("\n\n");
    let total_chars = joined.chars().count();
    if total_chars <= max_transcript_chars {
        joined
    } else {
        let skip = total_chars - max_transcript_chars;
        let tail: String = joined.chars().skip(skip).collect();
        format!("…{tail}")
    }
}

fn extract_model_from_config_options(options: &[ConfigOption]) -> (Option<String>, Option<String>) {
    for opt in options {
        let cat = opt.category.as_deref().unwrap_or("");
        if cat == "model" || opt.id == "model" {
            let cur = opt.current_value.trim();
            if cur.is_empty() {
                continue;
            }
            let label = opt
                .options
                .iter()
                .find(|c| c.value == cur)
                .map(|c| c.name.trim().to_string())
                .filter(|s| !s.is_empty())
                .or_else(|| Some(cur.to_string()));
            return (Some(cur.to_string()), label);
        }
    }
    (None, None)
}

fn lookup_model_label_in_options(options: &[ConfigOption], model_id: &str) -> Option<String> {
    for opt in options {
        let cat = opt.category.as_deref().unwrap_or("");
        if cat == "model" || opt.id == "model" {
            if let Some(choice) = opt.options.iter().find(|c| c.value == model_id) {
                let name = choice.name.trim();
                if !name.is_empty() {
                    return Some(name.to_string());
                }
            }
        }
    }
    None
}

fn extract_model_from_session_new(res: &SessionNewResult) -> (Option<String>, Option<String>) {
    let (mid, mlabel) = extract_model_from_config_options(&res.config_options);
    if mid.is_some() || mlabel.is_some() {
        return (mid, mlabel);
    }
    if let Some(models) = &res.models {
        if let Some(model_id) = models
            .get("currentModelId")
            .or_else(|| models.get("current_model_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let label = models
                .get("availableModels")
                .or_else(|| models.get("available_models"))
                .and_then(Value::as_array)
                .and_then(|arr| {
                    arr.iter().find_map(|item| {
                        let id = item
                            .get("modelId")
                            .or_else(|| item.get("model_id"))
                            .or_else(|| item.get("id"))
                            .and_then(Value::as_str)?;
                        if id == model_id {
                            item.get("name")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_string)
                        } else {
                            None
                        }
                    })
                })
                .unwrap_or_else(|| model_id.to_string());
            return (Some(model_id.to_string()), Some(label));
        }
    }
    (None, None)
}

fn extract_model_from_session_info_update(raw_update: &Value) -> (Option<String>, Option<String>) {
    let meta = raw_update.get("_meta");
    let pick = |keys: &[&str]| -> Option<String> {
        for key in keys {
            if let Some(s) = raw_update
                .get(*key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(s.to_string());
            }
            if let Some(s) = meta
                .and_then(|m| m.get(*key))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(s.to_string());
            }
        }
        None
    };
    let model_id = pick(&["modelId", "model_id", "model"]);
    let model_label = pick(&["modelLabel", "model_label", "modelName", "model_name"])
        .or_else(|| model_id.clone());
    (model_id, model_label)
}

struct SideBranchRunParams {
    session_id: String,
    branch: SideBranchRecord,
    target: BranchTargetSpec,
    cwd: String,
    prompt_blocks: Vec<ContentBlock>,
    handoff_summary: Option<String>,
    fork_source_acp_sid: Option<String>,
    mcp_servers: Vec<Value>,
    system_prompt: Option<Value>,
    env_overrides: BTreeMap<String, String>,
    return_policy: BranchReturnPolicy,
    auto_land: bool,
    auto_land_merge_group_id: Option<String>,
    direct_insert_max_chars: Option<usize>,
}

/// Sanitizes MCP servers for a side branch according to the injected [`HostPolicy`], stripping
/// host-prohibited servers and rewriting host-scoped routes to append `/branches/<branchId>`
/// (`ADR 0003 §2`, `ADR 0007 P0-02 & P0-07`).
pub(crate) fn prepare_side_branch_mcp_servers(
    raw_servers: Vec<Value>,
    branch_id: &str,
    read_only: bool,
    allow_http_mcp: bool,
    policy: &HostPolicy,
) -> Vec<Value> {
    let mut out = Vec::with_capacity(raw_servers.len());
    for mut srv in raw_servers {
        let name_lower = srv
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let kind_lower = srv
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let url_str = srv
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let url_lower = url_str.to_ascii_lowercase();

        if policy.should_strip_branch_mcp(&name_lower, &url_lower) {
            continue;
        }
        if read_only && policy.should_strip_readonly_branch_mcp(&name_lower) {
            continue;
        }
        if matches!(kind_lower.as_str(), "http" | "sse") && !allow_http_mcp {
            continue;
        }

        if policy.should_scope_mcp_to_branch(&name_lower, &url_lower) && !url_str.is_empty() {
            let rewritten = append_branch_scope_to_url(&url_str, branch_id);
            if let Some(obj) = srv.as_object_mut() {
                obj.insert("url".to_string(), Value::String(rewritten));
            }
        }
        out.push(srv);
    }
    out
}

/// Appends `/branches/<branch_id>` to the path component of an HTTP(S) URL (before any `?` or `#`).
pub(crate) fn append_branch_scope_to_url(url: &str, branch_id: &str) -> String {
    let split_idx = url.find(['?', '#']).unwrap_or(url.len());
    let (base, suffix) = url.split_at(split_idx);
    let trimmed_base = base.trim_end_matches('/');
    if trimmed_base.contains("/branches/") {
        return url.to_string();
    }
    format!("{trimmed_base}/branches/{branch_id}{suffix}")
}

/// Builds concise host-configured branch context guidance (`ADR 0003 §2`, `ADR 0007 §2-§4`).
#[cfg(test)]
pub(crate) fn build_branch_context_directive(
    session_id: &str,
    branch_id: &str,
    return_policy: BranchReturnPolicy,
    read_only: bool,
    policy: &HostPolicy,
) -> String {
    policy.build_branch_context_directive(session_id, branch_id, return_policy, read_only)
}

fn merge_branch_system_prompt(existing: Option<Value>, directive: &str) -> Value {
    match existing {
        None | Some(Value::Null) => Value::String(directive.to_string()),
        Some(Value::String(s)) => {
            if s.trim().is_empty() {
                Value::String(directive.to_string())
            } else {
                Value::String(format!("{s}\n\n{directive}"))
            }
        }
        Some(Value::Object(mut obj)) => {
            if let Some(append) = obj.get("append").and_then(Value::as_str) {
                let merged = if append.trim().is_empty() {
                    directive.to_string()
                } else {
                    format!("{append}\n\n{directive}")
                };
                obj.insert("append".to_string(), Value::String(merged));
                Value::Object(obj)
            } else if let Some(text) = obj.get("text").and_then(Value::as_str) {
                let merged = if text.trim().is_empty() {
                    directive.to_string()
                } else {
                    format!("{text}\n\n{directive}")
                };
                obj.insert("text".to_string(), Value::String(merged));
                Value::Object(obj)
            } else {
                obj.insert("append".to_string(), Value::String(directive.to_string()));
                Value::Object(obj)
            }
        }
        Some(_) => Value::String(directive.to_string()),
    }
}

/// Normalizes an ACP tool identifier by stripping MCP server prefixes (e.g.
/// `mcp__polyglot_app__polyglot_branch_return` -> `polyglot_branch_return`).
fn normalize_mcp_tool_name(raw: &str) -> String {
    let trimmed = raw.trim().to_ascii_lowercase();
    let tail = trimmed
        .rsplit("__")
        .next()
        .unwrap_or(&trimmed)
        .rsplit([':', '/', '.'])
        .next()
        .unwrap_or(&trimmed);
    tail.trim().to_string()
}

fn extract_permission_tool_names(tool_call: &Value, policy: &HostPolicy) -> Vec<String> {
    let mut names = Vec::new();
    for key in ["toolName", "name", "title"] {
        if let Some(s) = tool_call.get(key).and_then(Value::as_str) {
            let normalized = normalize_mcp_tool_name(s);
            if !normalized.is_empty() {
                names.push(normalized);
            }
            // Also check whitespace tokens in title (e.g. "Call polyglot_branch_return")
            for tok in s.split(|c: char| c.is_whitespace() || matches!(c, '(' | ')' | '`')) {
                let norm_tok = normalize_mcp_tool_name(tok);
                if policy.is_known_policy_tool(&norm_tok) {
                    names.push(norm_tok);
                }
            }
        }
    }
    if let Some(raw_in) = tool_call.get("rawInput") {
        if let Some(obj) = raw_in.as_object() {
            for (k, v) in obj {
                if matches!(k.to_ascii_lowercase().as_str(), "toolname" | "name") {
                    if let Some(s) = v.as_str() {
                        let normalized = normalize_mcp_tool_name(s);
                        if !normalized.is_empty() {
                            names.push(normalized);
                        }
                    }
                }
            }
        }
    }
    names
}

/// Builds a non-destructive per-tool denial outcome (`reject_once` preferred)
/// so the agent can recover and finish its turn instead of aborting the entire
/// prompt turn via ACP `outcome: "cancelled"`. Falls back to `cancelled` only
/// when the agent provided no reject option.
fn deny_side_branch_permission(req: &PermissionRequest) -> Value {
    let reject = req
        .options
        .iter()
        .find(|o| o.kind == "reject_once")
        .or_else(|| req.options.iter().find(|o| o.kind == "reject_always"))
        .or_else(|| {
            req.options
                .iter()
                .find(|o| o.kind.to_ascii_lowercase().contains("reject"))
        });
    match reject {
        Some(opt) => json!({
            "outcome": {
                "outcome": "selected",
                "optionId": opt.option_id,
            }
        }),
        None => json!({ "outcome": { "outcome": "cancelled" } }),
    }
}

/// Enforces `ADR 0007 §2` execution guard on incoming side-branch permission requests using the
/// injected [`HostPolicy`]:
/// - Always blocks tools in [`HostPolicy::always_forbidden_branch_tools`].
/// - In read-only mode (`worktree_path == None` or `bypass_permissions == false`), explicitly
///   denies [`HostPolicy::readonly_forbidden_mcp_tools`], allows
///   [`HostPolicy::readonly_allowed_mcp_tools`] and read-only ACP tool kinds (`read`, `search`,
///   `fetch`, `think`), and rejects everything else via `reject_once` (falling back to `cancelled`
///   only if no reject option exists).
/// - In worktree + bypass mode (`read_only == false`), auto-approves using the preferred allow
///   option (except tools in `always_forbidden_branch_tools`).
pub(crate) fn decide_side_branch_permission(
    params: Option<Value>,
    read_only: bool,
    policy: &HostPolicy,
) -> Value {
    let parsed = params.and_then(|v| serde_json::from_value::<PermissionRequest>(v).ok());
    let Some(req) = parsed else {
        return json!({ "outcome": { "outcome": "cancelled" } });
    };

    let tool_names = extract_permission_tool_names(&req.tool_call, policy);
    if tool_names
        .iter()
        .any(|n| policy.is_tool_always_forbidden(n))
    {
        return deny_side_branch_permission(&req);
    }

    if read_only {
        if tool_names
            .iter()
            .any(|n| policy.is_tool_forbidden_in_readonly(n))
        {
            return deny_side_branch_permission(&req);
        }

        let is_safe_readonly_mcp = tool_names
            .iter()
            .any(|n| policy.is_tool_allowed_in_readonly(n));

        let kind = req
            .tool_call
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let is_safe_read = matches!(kind.as_str(), "read" | "search" | "fetch" | "think");
        if !is_safe_read && !is_safe_readonly_mcp {
            return deny_side_branch_permission(&req);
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
