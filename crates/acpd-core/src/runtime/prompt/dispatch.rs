//! Inbound Hub Protocol v1 prompt, queue-control, and compaction dispatch handlers (Layer 6).
//!
//! Hosts `handle_session_compact` here so `compaction.rs` remains strictly at Layer 2 with zero
//! reverse dependencies on `turn`, `cancel`, or `dispatch`.
//!
//! # Callers (upstream)
//! - `crate::runtime::AcpdEngine::handle_envelope` (`prompt.send`, `prompt.queue.control`, `session.compact`)
//!
//! # Callees (downstream)
//! - `crate::runtime::prompt::attachments` (`build_blocks_from_attachments`)
//! - `crate::runtime::prompt::reservation` (`try_reserve_compaction`)
//! - `crate::runtime::prompt::compaction` (`CompactionExit`, `execute_session_compaction`, `pop_next_after_compaction`)
//! - `crate::runtime::prompt::turn` (`run_prompt_turn`)
//! - `crate::runtime::prompt::cancel` (`force_settle_cancelled_if_unchanged`)
//! - `crate::runtime::prompt::steer` (`handle_prompt_steer`)
//! - `crate::runtime::{approval, child_completion}`

use std::collections::BTreeMap;

use serde_json::json;
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::acp::ContentBlock;
use crate::hub::{
    ChildCompletionStatus, HostTurnMeta, PromptAttachmentInput, PromptDispatchMode,
    PromptQueueControlRequest, PromptSendRequest, SessionStatus,
};
use crate::now_rfc3339;
use crate::runtime::{
    AcpdEngine, CompactionInterrupt, LiveAgentHandle, PendingBoundaryCompaction, QueuedPrompt,
    TurnInterrupt,
};

use super::attachments::build_blocks_from_attachments;
use super::compaction::CompactionExit;
use super::reservation::try_reserve_compaction;

impl AcpdEngine {
    /// Handles inbound `prompt.send` requests with idempotency, idle MCP detach, attachment
    /// conversion, Tier-1/Tier-2 steer delegation, and atomic turn reservation or FIFO enqueue.
    pub(in crate::runtime) async fn handle_prompt_send(
        &self,
        corr_id: String,
        req: PromptSendRequest,
    ) {
        let cmid = req.client_message_id.clone();
        let mut disconnect_live: Option<LiveAgentHandle> = None;

        let (is_running, staged_config_snapshot, teardown_guard) = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            if let Some(id) = cmid.as_deref() {
                if !sess.idempotency.check_and_record(id) {
                    drop(map);
                    let mut extra = BTreeMap::new();
                    extra.insert("clientMessageId".to_string(), json!(id));
                    self.emit_ack_extra(
                        corr_id,
                        Some("duplicate_ignored".to_string()),
                        None,
                        extra,
                    );
                    return;
                }
            }
            // Apply optional per-turn runtime overrides cleanly.
            if let Some(mcp) = req.mcp_servers {
                if sess.mcp_servers != mcp {
                    sess.mcp_servers = mcp;
                    if !sess.compacting
                        && !matches!(
                            sess.state.header.status,
                            SessionStatus::Running
                                | SessionStatus::Connecting
                                | SessionStatus::NeedsPermission
                        )
                    {
                        disconnect_live = sess.detach_live();
                        if disconnect_live.is_some() {
                            let now = now_rfc3339();
                            let mut ops = sess.state.finalize_all_open_entries(
                                &now,
                                crate::acp::ToolCallStatus::Failed,
                            );
                            if sess.semantic.take_background_dirty() {
                                ops.push(sess.background_tasks_replace_op());
                            }
                            if !ops.is_empty() {
                                self.push_ops_and_maybe_flush(sess, ops);
                            }
                        }
                    }
                }
            }
            if let Some(sp) = req.system_prompt {
                let normalized = if sp.is_null() { None } else { Some(sp) };
                if sess.system_prompt != normalized {
                    sess.system_prompt = normalized;
                }
            }
            if let Some(env_ov) = req.env_overrides {
                if sess.env_overrides != env_ov {
                    sess.env_overrides = env_ov;
                }
            }
            if let Some(bypass) = req.bypass_permissions {
                sess.bypass_permissions = bypass;
            }
            // A fresh user prompt resets the consecutive mid-turn auto-compact streak
            // and marks the session active for the backstop idle reaper.
            let is_host_turn = req.turn_meta.as_ref().is_some_and(HostTurnMeta::is_host);
            if !is_host_turn {
                sess.mid_turn_auto_compact_streak = 0;
            }
            sess.touch_activity();
            let running = sess.compacting
                || (is_host_turn && sess.detached_bg_wait_gen.is_some())
                || matches!(
                    sess.state.header.status,
                    SessionStatus::Running
                        | SessionStatus::Connecting
                        | SessionStatus::NeedsPermission
                );
            // Capture any deferred busy config selections so each queued/steered prompt executes
            // under the exact model/thought/mode active when the user submitted it (ADR-0002).
            let mut merged_overrides = sess.deferred_config_updates.clone();
            for (k, v) in &req.config_overrides {
                merged_overrides.insert(k.clone(), v.clone());
            }
            let teardown_guard = disconnect_live
                .as_ref()
                .map(|_| self.begin_in_flight_teardown());
            (running, merged_overrides, teardown_guard)
        };

        if let Some(live) = disconnect_live {
            Self::finish_teardown_handles(vec![live], teardown_guard).await;
        }

        let blocks = if req.blocks.is_empty() && !req.attachments.is_empty() {
            build_blocks_from_attachments(
                &req.prompt,
                &req.attachments,
                self.inner.config.runtime.limits.max_inline_image_bytes,
                &self.inner.config.host_policy,
            )
        } else {
            req.blocks
        };
        let attachment_summaries = req
            .attachments
            .into_iter()
            .map(PromptAttachmentInput::into_summary)
            .collect();

        let is_host_turn = req.turn_meta.as_ref().is_some_and(HostTurnMeta::is_host);
        let item = QueuedPrompt {
            id: format!("q_{}", Uuid::new_v4().simple()),
            prompt: req.prompt,
            blocks,
            attachments: attachment_summaries,
            invoked_skill_label: req.invoked_skill_label,
            compat_notice: req.compat_notice,
            workflow_mode_name: req.workflow_mode_name,
            sender_device_name: req.sender_device_name,
            source_node_id: req.source_node_id,
            source_session_id: req.source_session_id,
            source_session_title: req.source_session_title,
            delegation_depth: req.delegation_depth,
            delegation_chain: req.delegation_chain,
            notify_parent_on_complete: req.notify_parent_on_complete,
            dispatch_id: req.dispatch_id,
            is_child_completion_notification: false,
            is_compaction_auto_continue: false,
            child_completion_entry_id: None,
            config_overrides: staged_config_snapshot,
            restore_config_after_turn: req.restore_config_after_turn,
            created_at: now_rfc3339(),
            suppress_user_entry: false,
            before_prompt_evaluated: false,
            turn_meta: req.turn_meta.map(|meta| meta.sanitize_bounds()),
        };

        let has_prompt_content = !item.prompt.trim().is_empty()
            || item.blocks.iter().any(|b| match b {
                ContentBlock::Text { text } => !text.trim().is_empty(),
                _ => true,
            })
            || !item.attachments.is_empty();

        if is_running {
            // ADR 0019 §2.4: Host maintenance turns are strictly non-preemptive — they never
            // force-interrupt or mid-turn steer an active foreground turn and always FIFO-queue.
            let effective_dispatch_mode = if is_host_turn {
                PromptDispatchMode::Enqueue
            } else {
                req.dispatch_mode
            };
            match effective_dispatch_mode {
                PromptDispatchMode::Steer => {
                    self.handle_prompt_steer(
                        corr_id,
                        req.session_id,
                        cmid,
                        req.force_interrupt,
                        item,
                        has_prompt_content,
                    )
                    .await;
                    return;
                }
                PromptDispatchMode::Enqueue | PromptDispatchMode::Normal => {
                    if !has_prompt_content {
                        self.emit_ack(corr_id, Some("ignored_empty".to_string()), None);
                        return;
                    }
                    let reserved_gen = {
                        let mut map = self.inner.sessions.lock().await;
                        if let Some(gen) =
                            self.reserve_turn_for_item_locked(&mut map, &req.session_id, &item)
                        {
                            Some(gen)
                        } else {
                            if let Some(sess) = map.get_mut(&req.session_id) {
                                sess.queued_prompts.push_back(item.clone());
                                sess.state.header.queued_prompt_count =
                                    sess.queued_prompts.len() as u32;
                                let qop = sess.queue_replace_op();
                                self.push_ops_and_maybe_flush(sess, vec![qop]);
                            }
                            None
                        }
                    };
                    let mut extra = BTreeMap::new();
                    if let Some(id) = cmid {
                        extra.insert("clientMessageId".to_string(), json!(id));
                    }
                    if let Some(gen) = reserved_gen {
                        self.emit_ack_extra(corr_id, Some("accepted".to_string()), None, extra);
                        let engine = self.clone();
                        let session_id = req.session_id;
                        tokio::spawn(async move {
                            engine.run_prompt_turn(session_id, item, gen).await;
                        });
                    } else {
                        self.emit_ack_extra(corr_id, Some("queued".to_string()), None, extra);
                    }
                    return;
                }
            }
        }

        if !has_prompt_content {
            let mut extra = BTreeMap::new();
            if let Some(id) = cmid {
                extra.insert("clientMessageId".to_string(), json!(id));
            }
            self.emit_ack_extra(corr_id, Some("already_idle".to_string()), None, extra);
            return;
        }

        // Atomically reserve turn execution under the sessions lock before spawning
        // `run_prompt_turn` so concurrent prompts arriving while `before_prompt`
        // awaits a Host RPC are FIFO-queued instead of racing into parallel turns.
        let reserved_gen = {
            let mut map = self.inner.sessions.lock().await;
            if !map.contains_key(&req.session_id) {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            }
            if let Some(gen) = self.reserve_turn_for_item_locked(&mut map, &req.session_id, &item) {
                Some(gen)
            } else {
                let sess = map.get_mut(&req.session_id).expect("checked above");
                sess.queued_prompts.push_back(item.clone());
                sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
                let qop = sess.queue_replace_op();
                self.push_ops_and_maybe_flush(sess, vec![qop]);
                None
            }
        };

        let mut extra = BTreeMap::new();
        if let Some(id) = cmid {
            extra.insert("clientMessageId".to_string(), json!(id));
        }
        let Some(reserved_gen) = reserved_gen else {
            self.emit_ack_extra(corr_id, Some("queued".to_string()), None, extra);
            return;
        };
        self.emit_ack_extra(corr_id, Some("accepted".to_string()), None, extra);
        let engine = self.clone();
        let session_id = req.session_id;
        tokio::spawn(async move {
            engine.run_prompt_turn(session_id, item, reserved_gen).await;
        });
    }

    /// Handles inbound `prompt.queue.control` (`update`, `remove`, `clear`, `pause`, `resume`)
    /// while preserving mixed content blocks and atomic resume reservation.
    pub(in crate::runtime) async fn handle_prompt_queue_control(
        &self,
        corr_id: String,
        req: PromptQueueControlRequest,
    ) {
        let mut drain_now: Option<(QueuedPrompt, u64)> = None;
        {
            let mut map = self.inner.sessions.lock().await;
            let mut resume_fx = None;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            match req.action {
                crate::hub::PromptQueueControlAction::Update => {
                    if let Some(target_id) = req.item_id.as_deref() {
                        if let Some(item) =
                            sess.queued_prompts.iter_mut().find(|q| q.id == target_id)
                        {
                            if let Some(b) = req.blocks {
                                item.blocks = b;
                            } else if let Some(t) = req.text.as_ref() {
                                if item
                                    .blocks
                                    .iter()
                                    .all(|blk| matches!(blk, ContentBlock::Text { .. }))
                                {
                                    item.blocks = vec![ContentBlock::Text { text: t.clone() }];
                                } else if let Some(ContentBlock::Text { text }) = item
                                    .blocks
                                    .iter_mut()
                                    .find(|blk| matches!(blk, ContentBlock::Text { .. }))
                                {
                                    *text = t.clone();
                                }
                            }
                            if let Some(t) = req.text {
                                item.prompt = t;
                            }
                            if req.workflow_mode_name.is_some() {
                                item.workflow_mode_name = req.workflow_mode_name;
                            }
                        }
                    }
                }
                crate::hub::PromptQueueControlAction::Remove => {
                    if let Some(target_id) = req.item_id.as_deref() {
                        sess.queued_prompts.retain(|q| q.id != target_id);
                    }
                    if sess.queued_prompts.is_empty() {
                        sess.is_queue_paused = false;
                        sess.queue_pause_reason = None;
                    }
                }
                crate::hub::PromptQueueControlAction::Clear => {
                    sess.queued_prompts.clear();
                    sess.is_queue_paused = false;
                    sess.queue_pause_reason = None;
                }
                crate::hub::PromptQueueControlAction::Pause => {
                    if !sess.queued_prompts.is_empty() {
                        sess.is_queue_paused = true;
                        sess.queue_pause_reason =
                            req.pause_reason.or_else(|| Some("manual".to_string()));
                    }
                }
                crate::hub::PromptQueueControlAction::Resume => {
                    sess.is_queue_paused = false;
                    sess.queue_pause_reason = None;
                    if let Some(front_item) = sess.queued_prompts.front().cloned() {
                        if let Some((reserved_gen, fx)) =
                            self.reserve_turn_on_session(sess, &front_item)
                        {
                            let item = sess.queued_prompts.pop_front().expect("checked front");
                            drain_now = Some((item, reserved_gen));
                            resume_fx = Some(fx);
                        }
                    }
                }
            }
            sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
            let qop = sess.queue_replace_op();
            self.push_ops_and_maybe_flush(sess, vec![qop]);
            if let Some(fx) = resume_fx {
                self.apply_reserved_turn_effects_locked(&mut map, &req.session_id, fx);
            }
        }

        self.emit_ack(corr_id, Some("queue_updated".to_string()), None);
        if let Some((item, reserved_gen)) = drain_now {
            let engine = self.clone();
            let sid = req.session_id;
            tokio::spawn(async move {
                engine.run_prompt_turn(sid, item, reserved_gen).await;
            });
        }
    }

    /// Handles inbound `session.compact` requests from hosts/clients (`ADR 0004 v2`).
    ///
    /// - When idle, reserves the session-exclusive compaction lock and starts immediately.
    /// - When actively running, reuses the ADR 0002 `ToolBoundaryReached` boundary: if no
    ///   foreground tools are executing, cancels immediately and compacts; otherwise waits
    ///   for active foreground tools to finish before cancelling and compacting cleanly.
    pub(in crate::runtime) async fn handle_session_compact(
        &self,
        corr_id: String,
        req: crate::hub::SessionCompactRequest,
    ) {
        let trigger = req.trigger.unwrap_or(crate::acp::CompactionTrigger::Manual);
        enum CompactDispatch {
            Immediate {
                reservation: (u64, oneshot::Receiver<CompactionInterrupt>),
                superseded_child: Option<crate::hub::ChildCompletedEvent>,
            },
            ScheduledAwaitingBoundary,
            ScheduledCancelNow {
                client: crate::client::AcpClient,
                acp_sid: String,
                turn_cancel_tx: Option<oneshot::Sender<TurnInterrupt>>,
                snap_turn_gen: u64,
                snap_compact_gen: u64,
                drained_approvals: Vec<crate::runtime::PendingApprovalEntry>,
            },
        }

        let dispatch = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            if sess.compacting || sess.pending_compaction.is_some() {
                self.emit_error(
                    corr_id,
                    "already_compacting",
                    "session compaction is already in progress".to_string(),
                );
                return;
            }
            match sess.state.header.status {
                SessionStatus::Connecting => {
                    self.emit_error(
                        corr_id,
                        "session_busy",
                        "cannot compact while session is still connecting".to_string(),
                    );
                    return;
                }
                SessionStatus::Running | SessionStatus::NeedsPermission => {
                    let Some(live) = sess.live.as_ref() else {
                        self.emit_error(
                            corr_id,
                            "session_busy",
                            "cannot compact while session is initializing".to_string(),
                        );
                        return;
                    };
                    let Some(acp_sid) = sess.state.acp_session_id.clone() else {
                        self.emit_error(
                            corr_id,
                            "session_busy",
                            "cannot compact before ACP session is established".to_string(),
                        );
                        return;
                    };
                    if !sess.semantic.has_active_foreground_tools() {
                        let client = live.client.clone();
                        let turn_cancel_tx = sess.active_turn_cancel.take();
                        let snap_turn_gen = sess.active_turn_gen;
                        let snap_compact_gen = sess.compaction_gen;
                        sess.pending_compaction = Some(PendingBoundaryCompaction {
                            instructions: req.instructions.clone(),
                            trigger,
                            auto_continue: false,
                            cancelling: true,
                        });
                        let mut ops = Vec::new();
                        let drained_approvals = self
                            .drain_approvals_for_interrupt_under_sessions_lock(
                                &req.session_id,
                                sess,
                                &mut ops,
                            )
                            .await;
                        if !ops.is_empty() {
                            self.push_ops_and_maybe_flush(sess, ops);
                        }
                        CompactDispatch::ScheduledCancelNow {
                            client,
                            acp_sid,
                            turn_cancel_tx,
                            snap_turn_gen,
                            snap_compact_gen,
                            drained_approvals,
                        }
                    } else {
                        sess.pending_compaction = Some(PendingBoundaryCompaction {
                            instructions: req.instructions.clone(),
                            trigger,
                            auto_continue: false,
                            cancelling: false,
                        });
                        CompactDispatch::ScheduledAwaitingBoundary
                    }
                }
                _ => {
                    // Atomically reserve compaction with a unique monotonic generation and
                    // interrupt channel before releasing lock so concurrent prompts queue,
                    // any lingering detached background waiter is superseded, and a cancelled
                    // pre-reserved task can never ABA-steal a subsequent compaction pass.
                    let had_detached_waiter = sess.detached_bg_wait_gen.is_some();
                    let Some(reservation) = try_reserve_compaction(sess) else {
                        self.emit_error(
                            corr_id,
                            "already_compacting",
                            "session compaction is already in progress".to_string(),
                        );
                        return;
                    };
                    let superseded_child = if had_detached_waiter {
                        let now = now_rfc3339();
                        self.take_child_completed_event(
                            sess,
                            ChildCompletionStatus::Cancelled,
                            Some("Session compaction superseded detached background work."),
                            &now,
                        )
                    } else {
                        None
                    };
                    CompactDispatch::Immediate {
                        reservation,
                        superseded_child,
                    }
                }
            }
        };

        match dispatch {
            CompactDispatch::Immediate {
                reservation,
                superseded_child,
            } => {
                if let Some(ev) = superseded_child {
                    self.emit_and_deliver_child_completed(ev).await;
                }
                let engine = self.clone();
                let sid = req.session_id.clone();
                let instructions = req.instructions.clone();
                self.emit_ack(corr_id, Some("compaction_started".to_string()), None);
                tokio::spawn(async move {
                    if matches!(
                        engine
                            .execute_session_compaction(
                                &sid,
                                instructions,
                                trigger,
                                false,
                                Some(reservation),
                            )
                            .await,
                        CompactionExit::PopNext
                    ) {
                        if let Some((next_item, next_gen)) =
                            engine.pop_next_after_compaction(&sid).await
                        {
                            engine.run_prompt_turn(sid, next_item, next_gen).await;
                        }
                    }
                });
            }
            CompactDispatch::ScheduledCancelNow {
                client,
                acp_sid,
                turn_cancel_tx,
                snap_turn_gen,
                snap_compact_gen,
                drained_approvals,
            } => {
                if !drained_approvals.is_empty() {
                    self.finish_cancelled_approvals(drained_approvals).await;
                }
                let cancel_grace = self.inner.config.runtime.timeouts.cancel_grace;
                let _ = tokio::time::timeout(cancel_grace, client.cancel(&acp_sid)).await;
                let delivered =
                    turn_cancel_tx.is_some_and(|tx| tx.send(TurnInterrupt::ForceSteer).is_ok());
                if !delivered {
                    let engine = self.clone();
                    let sid = req.session_id.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(cancel_grace).await;
                        engine
                            .force_settle_cancelled_if_unchanged(
                                &sid,
                                snap_turn_gen,
                                snap_compact_gen,
                            )
                            .await;
                    });
                }
                self.emit_ack(corr_id, Some("compaction_scheduled".to_string()), None);
            }
            CompactDispatch::ScheduledAwaitingBoundary => {
                self.emit_ack(corr_id, Some("compaction_scheduled".to_string()), None);
            }
        }
    }
}
